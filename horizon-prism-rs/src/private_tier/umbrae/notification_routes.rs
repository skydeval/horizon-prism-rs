//! One notifications surface (Umbrae v0.11.0, app APIs part 2):
//! `tools.umbrae.notification.{listNotifications, getUnreadCount,
//! updateSeen, putPreferences}`, and `tools.umbrae.actor.getProfiles`.
//!
//! - **Sources:** the Umbrae and community notifications
//!   ([`Umbrae::notifications_keyed`]) and the private spaces'
//!   ([`Umbrae::private_notifications_keyed`]), merged newest first by
//!   `indexedAt` (to the microsecond Prism keeps), then key. The cursor holds
//!   each source's own place, sealed for the method, the caller and the
//!   filter.
//! - **Reasons:** Prism's `post` is `subscribed-post`; a community
//!   invitation is `invite`, in any state, naming who invited only when
//!   the inviting moderator asked to be named. An inline poll's are
//!   `poll-vote`, `poll-ending` and `poll-ended`, naming no voter.
//! - **Records** are served with every reference the recipient can't
//!   follow removed.
//! - **Seen:** `updateSeen` moves both sources' seen times; `seenAt` is the
//!   later stored one.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae::notify::NewPosts;
use umbrae_core::uri::SpaceRecordUri;

use super::Umbrae;
use super::app_views::{redacted, sort_at, space_refs};
use super::cursor::Keyset;
use super::routes::{UmbraeState, private_json, private_vary};
use crate::xrpc::auth::Params;
use crate::xrpc::errors::XrpcError;

/// Every method this module serves.
#[cfg(any(test, feature = "testing"))]
pub(crate) const SERVED: [&str; 5] = [
    umbrae_lexicons::NOTIFICATION_LIST,
    umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT,
    umbrae_lexicons::NOTIFICATION_UPDATE_SEEN,
    umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES,
    umbrae_lexicons::ACTOR_GET_PROFILES,
];

/// The actors one `getProfiles` takes at most.
const MAX_PROFILES: usize = 25;
/// The grace after `callAgainBy` before a level lapses.
const RECEIPT_GRACE_MS: i64 = 24 * 3_600_000;
/// `getUnreadCount`'s cap.
const UNREAD_CAP: usize = umbrae::app::UNREAD_CAP;

/// The routes, on the hidden-post side.
pub(crate) fn routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::{get, post};
    let p = |nsid: &str| crate::admin::usage::path("private", nsid);
    router
        .route(&p(umbrae_lexicons::NOTIFICATION_LIST), get(list_notifications))
        .route(&p(umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT), get(get_unread_count))
        .route(&p(umbrae_lexicons::NOTIFICATION_UPDATE_SEEN), post(update_seen))
        .route(&p(umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES), post(put_preferences))
        .route(&p(umbrae_lexicons::ACTOR_GET_PROFILES), get(get_profiles))
}

/// A Prism notification reason as the lexicon names it.
pub(crate) fn lexicon_reason(word: &str) -> &str {
    match word {
        "post" => "subscribed-post",
        "communityInvite" => "invite",
        w => w,
    }
}

/// Where a merged page stopped in each source: its next place, or done.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Places {
    /// The Umbrae and community source: a keyset's text.
    h: Option<String>,
    h_done: bool,
    /// The private source: `ms|key`.
    p: Option<String>,
    p_done: bool,
}

/// One candidate of a merged page: its place, newest first by
/// `(micros, key)`, its source, and the item (none when left out).
struct Cand {
    at: i64,
    key: String,
    hidden: bool,
    item: Option<Value>,
}

fn newer(a: &Cand, b: &Cand) -> std::cmp::Ordering {
    b.at.cmp(&a.at).then_with(|| b.key.as_bytes().cmp(a.key.as_bytes()))
}

/// A community invitation, from its `communityInvite` item `v` at `at`, as
/// the lexicon's `invite`: the community, its name and the role offered;
/// `inviteState` and `updatedAt` once it is answered or withdrawn (absent
/// while pending); the inviter as `author` only when the item names one.
fn invite_item(at: DateTime<Utc>, v: &Value) -> Value {
    let mut out = json!({
        "reason": "invite",
        "community": {"app": v["community"]["app"], "key": v["community"]["key"]},
        "communityName": v["community"]["name"],
        "role": v["invitation"]["role"],
        "isRead": v["isRead"],
        "indexedAt": umbrae::private::datetime_ms(at.timestamp_millis()),
    });
    if let Some(state) = v.pointer("/invitation/state").and_then(Value::as_str).filter(|s| *s != "pending") {
        out["inviteState"] = json!(state);
        if let Some(t) = v.pointer("/invitation/updatedAt").and_then(Value::as_str).and_then(|t| DateTime::parse_from_rfc3339(t).ok()) {
            out["updatedAt"] = json!(umbrae::private::datetime_ms(t.timestamp_millis()));
        }
    }
    if let Some(did) = v.pointer("/author/did") {
        out["author"] = json!({"did": did});
    }
    out
}

impl Umbrae {
    /// A Umbrae or community notification as the lexicon's `#notification`,
    /// `None` when it isn't served there.
    async fn hidden_item(&self, viewer: &str, at: DateTime<Utc>, v: &Value) -> Result<Option<Value>, sqlx::Error> {
        let word = v["reason"].as_str().unwrap_or_default();
        let reason = lexicon_reason(word);
        if word == "communityInvite" {
            return Ok(Some(invite_item(at, v)));
        }
        // An inline poll's, already in its shape.
        if crate::private_tier::poll_notices::REASONS.contains(&word) {
            return Ok(Some(v.clone()));
        }
        let uri = v["uri"].as_str().unwrap_or_default();
        let mut refs = Vec::new();
        space_refs(&v["record"], &mut refs);
        let seen = self.records_seen(viewer, &refs).await?;
        let root = v.pointer("/record/reply/root/uri").and_then(Value::as_str);
        let Some(record) = redacted(&v["record"], root, &seen) else { return Ok(None) };
        let created = v.pointer("/record/createdAt").and_then(Value::as_str);
        let mut out = json!({
            "uri": uri,
            "cid": v["cid"],
            "author": {"did": v["author"]["did"]},
            "reason": reason,
            "record": record,
            "isRead": v["isRead"],
            "indexedAt": sort_at(created, at),
        });
        if let Some(s) = v.get("subject").and_then(Value::as_str) {
            out["reasonSubject"] = json!(s);
        }
        if let Some(c) = SpaceRecordUri::parse(uri).ok().and_then(|u| self.held_space(&u.space().to_string())).and_then(|h| h.state.community.clone()) {
            out["community"] = json!({"app": c.app(), "key": c.key()});
        }
        Ok(Some(out))
    }

    /// `listNotifications`: a merged page after `places`, of the `wanted`
    /// lexicon reasons (all with none), with the next places when the page
    /// is full or a source stopped at its bound, and `seenAt`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn merged_notifications(&self, viewer: &str, wanted: Option<&[String]>, limit: u32, places: Places) -> Result<(Vec<Value>, Option<Places>, Option<i64>), sqlx::Error> {
        let hidden_words: Option<Vec<&str>> = wanted.map(|w| ["reply", "quote", "mention", "like", "repost", "post", "communityInvite", "poll-vote", "poll-ending", "poll-ended"].into_iter().filter(|h| w.iter().any(|x| x == lexicon_reason(h))).collect());
        let private_wanted = wanted.map(|w| super::private_notifications::wanted(w).unwrap_or_default());
        let use_hidden = !places.h_done && hidden_words.as_ref().is_none_or(|w| !w.is_empty());
        let use_private = !places.p_done && private_wanted.as_ref().is_none_or(|w| !w.is_empty());
        let mut cands: Vec<Cand> = Vec::new();
        let (mut h_more, mut p_more) = (false, false);
        if use_hidden {
            let cursor = places.h.as_deref().and_then(Keyset::parse);
            let (items, next, _) = self.notifications_keyed(viewer, limit, cursor).await?;
            h_more = next.is_some();
            for (k, v) in items {
                let keep = hidden_words.as_ref().is_none_or(|w| w.contains(&v["reason"].as_str().unwrap_or_default()));
                let item = if keep { self.hidden_item(viewer, k.at, &v).await? } else { None };
                cands.push(Cand { at: k.at.timestamp_micros(), key: k.uri, hidden: true, item });
            }
        }
        if use_private {
            let after = places.p.as_deref().and_then(super::private_timeline::cursor_place);
            let (items, full, _) = self.private_notifications_keyed(viewer, private_wanted.as_deref(), limit, after).await?;
            p_more = full;
            for ((ms, key), v) in items {
                cands.push(Cand { at: ms.saturating_mul(1000), key, hidden: false, item: Some(v) });
            }
        }
        cands.sort_by(newer);
        let limit = limit as usize;
        let mut out = Vec::new();
        let mut next = places;
        let mut stopped = false;
        for c in &cands {
            if out.len() >= limit {
                stopped = true;
                break;
            }
            if c.hidden {
                next.h = Some(Keyset { at: DateTime::from_timestamp_micros(c.at).unwrap_or_default(), uri: c.key.clone() }.text().unwrap_or_default());
            } else {
                next.p = Some(format!("{}|{}", c.at / 1000, c.key));
            }
            if let Some(i) = &c.item {
                out.push(i.clone());
            }
        }
        // Every candidate taken: a source that had no more is done. A
        // source the filter leaves out is done for this filter.
        if !stopped {
            next.h_done |= use_hidden && !h_more;
            next.p_done |= use_private && !p_more;
        }
        next.h_done |= !use_hidden;
        next.p_done |= !use_private;
        let more = out.len() >= limit || !(next.h_done && next.p_done);
        let seen = self.merged_seen(viewer).await?;
        Ok((out, more.then_some(next), seen))
    }

    /// The caller's stored seen time, the later of the two sources', in
    /// Unix milliseconds; `None` with neither stored.
    async fn merged_seen(&self, viewer: &str) -> Result<Option<i64>, sqlx::Error> {
        let hidden: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(viewer).fetch_optional(&self.pool).await?;
        let private = self.private_seen(viewer).await?;
        Ok(hidden.map(|t| t.timestamp_millis()).max(private).or(private))
    }
}

/// A call's caller: service auth for `method`, an account Prism admits.
async fn caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    super::community_routes::service_caller(s, headers, peer, method).await
}

fn scope_of(wanted: Option<&[String]>) -> String {
    wanted.map(|w| format!("reasons:{}", w.join(","))).unwrap_or_default()
}

/// `GET tools.umbrae.notification.listNotifications?limit&cursor&reasons`.
async fn list_notifications(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::NOTIFICATION_LIST;
    let viewer = caller(&s, &headers, peer, method).await?;
    let params = Params::parse(query.as_deref());
    let raw = params.one("limit").map(|v| v.parse::<i64>().map_err(|_| XrpcError::invalid("Error: limit must be an integer"))).transpose()?;
    let limit = umbrae::app::page_limit(raw).and_then(|v| u32::try_from(v).ok()).ok_or_else(|| XrpcError::invalid("Error: limit must be 1 to 100"))?;
    let mut reasons = params.all("reasons");
    reasons.sort();
    reasons.dedup();
    let wanted = (!reasons.is_empty()).then_some(reasons);
    let scope = scope_of(wanted.as_deref());
    let places = match params.one("cursor").filter(|c| !c.is_empty()) {
        Some(c) => {
            let plain = s.umbrae.open_cursor(method, &viewer, &scope, c).map_err(|_| XrpcError::invalid("Error: cursor is not valid"))?;
            serde_json::from_str(&plain).map_err(|_| XrpcError::invalid("Error: cursor is not valid"))?
        }
        None => Places::default(),
    };
    let (items, next, seen) = s.umbrae.merged_notifications(&viewer, wanted.as_deref(), limit, places).await?;
    let mut body = json!({"notifications": items});
    if let Some(c) = next.and_then(|n| serde_json::to_string(&n).ok()).and_then(|n| s.umbrae.seal_cursor(method, &viewer, &scope, &n)) {
        body["cursor"] = json!(c);
    }
    if let Some(seen) = seen {
        body["seenAt"] = json!(umbrae::private::datetime_ms(seen));
    }
    super::reads(method, "ok");
    Ok(private_vary(&body))
}

/// `GET tools.umbrae.notification.getUnreadCount`: `{count, lowerBound?}`.
async fn get_unread_count(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT;
    let viewer = caller(&s, &headers, peer, method).await?;
    let hidden = s.umbrae.unread_count(&viewer).await?;
    let private = s.umbrae.private_unread_count(&viewer).await?;
    // Each source stops at its own bound: then the count is a lower bound.
    let bound = hidden >= super::notifications::UNREAD_CAP || private >= super::private_notifications::UNREAD_CAP;
    let count = (hidden + private).min(UNREAD_CAP);
    let mut body = json!({"count": count});
    if bound || hidden + private > UNREAD_CAP {
        body["lowerBound"] = json!(true);
    }
    super::reads(method, "ok");
    Ok(private_vary(&body))
}

#[derive(serde::Deserialize)]
struct SeenIn {
    #[serde(rename = "seenAt")]
    seen_at: String,
}

/// `POST tools.umbrae.notification.updateSeen {seenAt}`: both sources'
/// seen times, never later than now, never moved backwards.
async fn update_seen(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::NOTIFICATION_UPDATE_SEEN;
    let viewer = caller(&s, &headers, peer, method).await?;
    let input: SeenIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: seenAt is required"))?;
    let ms = umbrae::private::parse_datetime_ms(&input.seen_at).ok_or_else(|| XrpcError::invalid("Error: seenAt must be a datetime"))?;
    let at = DateTime::from_timestamp_millis(ms).ok_or_else(|| XrpcError::invalid("Error: seenAt must be a datetime"))?;
    s.umbrae.update_seen(&viewer, at).await?;
    s.umbrae.update_private_seen(&viewer, ms).await?;
    super::reads(method, "ok");
    Ok(private_json(StatusCode::OK, &json!({})))
}

#[derive(serde::Deserialize)]
struct PrefsIn {
    #[serde(rename = "newPosts")]
    new_posts: String,
}

/// `POST tools.umbrae.notification.putPreferences {newPosts}`: the level
/// from now, kept as a receipt until `callAgainBy` and a grace;
/// `{callAgainBy}`, at least 7 days ahead.
async fn put_preferences(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES;
    let viewer = caller(&s, &headers, peer, method).await?;
    let input: PrefsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: newPosts is required"))?;
    if input.new_posts.len() > 64 {
        return Err(XrpcError::invalid("Error: newPosts is at most 64 bytes"));
    }
    let level = NewPosts::parse(Some(&input.new_posts));
    let now = Utc::now().timestamp_millis();
    let by = umbrae::notify::call_again_by(now, now);
    super::prefs_history::receive(&s.umbrae.pool, &viewer, level, by + RECEIPT_GRACE_MS).await?;
    super::reads(method, "ok");
    Ok(private_json(StatusCode::OK, &json!({"callAgainBy": umbrae::private::datetime_ms(by)})))
}

/// `GET tools.umbrae.actor.getProfiles?actors`: 1 to 25 DIDs, each as
/// `getProfile` answers it, `#notFound` where it answers `ProfileNotFound`.
async fn get_profiles(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::ACTOR_GET_PROFILES;
    let viewer = caller(&s, &headers, peer, method).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let actors = params.all("actors");
    if actors.is_empty() || actors.len() > MAX_PROFILES || actors.iter().any(|a| !umbrae_core::uri::is_valid_did(a)) {
        return Err(XrpcError::invalid(format!("Error: actors must be 1 to {MAX_PROFILES} DIDs")));
    }
    let mut profiles = Vec::new();
    for actor in actors {
        profiles.push(match s.umbrae.profile_answer(&viewer, &actor).await? {
            Some((profile, status)) => {
                let mut v = json!({"$type": "tools.umbrae.actor.getProfiles#profileView", "did": actor, "profile": profile});
                if let Some(st) = status {
                    v["status"] = st;
                }
                v
            }
            None => json!({"$type": "tools.umbrae.actor.getProfiles#notFound", "did": actor}),
        });
    }
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(method, "ok");
    Ok(private_vary(&json!({"profiles": profiles})))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_as_the_lexicon_names_them() {
        assert_eq!(lexicon_reason("post"), "subscribed-post");
        assert_eq!(lexicon_reason("communityInvite"), "invite");
        assert_eq!(lexicon_reason("reply"), "reply");
    }

    /// Every method is registered as served by the `private` router.
    #[test]
    fn every_method_is_registered() {
        let _ = super::routes(axum::Router::new());
        let registered = crate::admin::usage::registered();
        for nsid in SERVED {
            assert!(registered.iter().any(|(n, r)| n == nsid && *r == "private"), "{nsid}");
        }
    }
}
