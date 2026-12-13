//! Umbrae's HTTP surface, mounted only while it runs: the labeler methods,
//! and with the state key the notify routes, `putDelegations`, and the
//! member and moderation methods.
//!
//! - Every `app.nearhorizon.umbrae.*` method needs the header
//!   `Atproto-Umbrae-Direct: 1` (a call made straight to Prism, never
//!   through a PDS proxy); without it the answer is the non-member answer.
//! - Answers carry `Cache-Control: private, no-store`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::header::CACHE_CONTROL;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::{Value, json};

use super::Umbrae;
use super::delegations::{Entry, MAX_ENTRIES};
use super::notify::{BODY_CAP, Confirmed, PER_SEC, Window};
use super::access::UmbraeAccess;
use crate::xrpc::AppState;
use crate::xrpc::errors::XrpcError;

/// Deprecated, replaced by `tools.umbrae.space.putDelegations` (`super::deprecated`).
pub const PUT_DELEGATIONS: &str = "app.nearhorizon.umbrae.putDelegations";
/// Deprecated, replaced by `tools.umbrae.space.listSpaces` (`super::deprecated`).
pub const GET_SPACES: &str = "app.nearhorizon.umbrae.getSpaces";
/// Deprecated, replaced by `tools.umbrae.space.getTimeline` (`super::deprecated`).
pub const GET_FEED: &str = "app.nearhorizon.umbrae.getFeed";
/// Deprecated, replaced by `tools.umbrae.space.getRecords` (`super::deprecated`).
pub const GET_POSTS: &str = "app.nearhorizon.umbrae.getPosts";
/// Deprecated, replaced by `tools.umbrae.space.getPostThread` (`super::deprecated`).
pub const GET_POST_THREAD: &str = "app.nearhorizon.umbrae.getPostThread";
/// Deprecated, replaced by `tools.umbrae.space.getBlob` (`super::deprecated`).
pub const GET_BLOB: &str = "app.nearhorizon.umbrae.getBlob";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_BOOKMARKS: &str = "app.nearhorizon.umbrae.getBookmarks";
/// Deprecated, replaced by `tools.umbrae.space.getTimeline` (`super::deprecated`).
pub const GET_AUTHOR_FEED: &str = "app.nearhorizon.umbrae.getAuthorFeed";
/// Deprecated, replaced by `tools.umbrae.notification.listNotifications` (`super::deprecated`).
pub const LIST_NOTIFICATIONS: &str = "app.nearhorizon.umbrae.listNotifications";
/// Deprecated, replaced by `tools.umbrae.notification.getUnreadCount` (`super::deprecated`).
pub const GET_UNREAD_COUNT: &str = "app.nearhorizon.umbrae.getUnreadCount";
/// Deprecated, replaced by `tools.umbrae.notification.updateSeen` (`super::deprecated`).
pub const UPDATE_SEEN: &str = "app.nearhorizon.umbrae.updateSeen";
/// Deprecated, replaced by `tools.umbrae.space.getPostThread` (`super::deprecated`).
pub const GET_REPLIES: &str = "app.nearhorizon.umbrae.getReplies";
/// Deprecated, replaced by `tools.umbrae.space.getRecords` (`super::deprecated`).
pub const GET_REPLY_COUNTS: &str = "app.nearhorizon.umbrae.getReplyCounts";
/// `getReplyCounts`' URIs at most.
pub const MAX_REPLY_COUNT_URIS: usize = 50;
/// Deprecated, replaced by `tools.umbrae.space.getRecords` (`super::deprecated`).
pub const GET_POST_GATES: &str = "app.nearhorizon.umbrae.getPostGates";
/// A hidden post's "Edited" history.
pub const GET_POST_VERSIONS: &str = "app.nearhorizon.umbrae.getPostVersions";
/// Polls on hidden posts, by their `at:space` URIs: the
/// direct channel's `getPolls`, since those URIs never go in a GET.
pub const GET_POLLS: &str = "app.nearhorizon.umbrae.getPolls";
/// `getPostGates`' URIs at most.
pub const MAX_POST_GATE_URIS: usize = 25;
/// Deprecated, replaced by `tools.umbrae.actor.getProfiles` (`super::deprecated`).
pub const GET_PROFILES: &str = "app.nearhorizon.umbrae.getProfiles";
/// Deprecated, replaced by `tools.umbrae.actor.getProfileBlob` (`super::deprecated`).
pub const GET_PROFILE_IMAGE: &str = "app.nearhorizon.umbrae.getProfileImage";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_FOLLOWS: &str = "app.nearhorizon.umbrae.getFollows";
/// Deprecated with the rest of `app.nearhorizon.umbrae.*` (`super::deprecated`); served as is, with no `tools.umbrae.*` replacement.
pub const GET_FOLLOWING_TIMELINE: &str = "app.nearhorizon.umbrae.getFollowingTimeline";
/// Deprecated, replaced by `tools.umbrae.actor.getProfile` (`super::deprecated`).
pub const GET_MY_PROFILE_COPIES: &str = "app.nearhorizon.umbrae.getMyProfileCopies";
/// Deprecated with the rest of `app.nearhorizon.umbrae.*` (`super::deprecated`); served as is, with no `tools.umbrae.*` replacement.
pub const GET_HIDDEN_POST: &str = "app.nearhorizon.umbrae.getHiddenPost";
/// Deprecated with the rest of `app.nearhorizon.umbrae.*` (`super::deprecated`); served as is, with no `tools.umbrae.*` replacement.
pub const GET_LABELERS: &str = "app.nearhorizon.umbrae.getLabelers";
/// Deprecated with the rest of `app.nearhorizon.umbrae.*` (`super::deprecated`); served as is, with no `tools.umbrae.*` replacement.
pub const GET_LABELER_IMAGE: &str = "app.nearhorizon.umbrae.getLabelerImage";
/// Deprecated with the rest of `app.nearhorizon.umbrae.*` (`super::deprecated`); served as is, with no `tools.umbrae.*` replacement.
pub const GET_LABELS: &str = "app.nearhorizon.umbrae.getLabels";
/// `getLabels`' subjects at most.
pub const MAX_SUBJECTS: usize = 100;
pub const GET_UMBRAE_BLOB: &str = "tools.cairn.appview.getUmbraeBlob";
pub const CHECK_COMMUNITY_MEMBERSHIP: &str = "tools.cairn.appview.checkCommunityMembership";
/// The header that marks a direct call.
pub const DIRECT_HEADER: &str = "atproto-umbrae-direct";
/// The notify routes' paths.
pub const CONFIRM_PATH: &str = "/xrpc/com.atproto.space.confirmRegistration";
pub const NOTIFY_PATH: &str = "/xrpc/com.atproto.space.notifySpaceUpdate";

static NOTIFY_MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Umbrae's routes are mounted: its direct header is allowed.
pub(crate) fn set_mounted() {
    MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether Umbrae's routes are mounted (it runs).
#[must_use]
pub fn mounted() -> bool {
    MOUNTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The notify routes are mounted: they leave the per-IP backstop.
pub(crate) fn set_notify_mounted() {
    NOTIFY_MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// SQL over every member-held hidden follow edge, `(author, subject,
/// created_at, rkey)`, from held only-me spaces, a deleted account's left
/// out: what the scope rebuild counts beside public follows. `None` while
/// the hidden-post side is not running.
#[must_use]
pub fn hidden_follow_edges_sql() -> Option<&'static str> {
    NOTIFY_MOUNTED.load(std::sync::atomic::Ordering::Relaxed).then_some(
        "SELECT s.authority AS author, r.reply_parent AS subject, r.created_at AS created_at, r.rkey AS rkey \
         FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE s.kind = 'only_me' AND NOT s.deleted AND NOT s.pending AND r.repo = s.authority AND r.checked = 'follow' \
           AND left(r.reply_parent, 4) = 'did:' AND NOT EXISTS (SELECT 1 FROM private_space_gone g WHERE g.did = r.reply_parent)",
    )
}

/// Whether a request is to a mounted route the space hosts call, exempt
/// from the per-IP global backstop as the health path is: one host sends
/// them for every space it keeps. Each matches the verb it is routed by:
/// `confirmRegistration` and `notifySpaceUpdate` by POST, `checkAccess` by
/// GET (and HEAD, which a GET route serves).
#[must_use]
pub fn notify_exempt(method: &axum::http::Method, path: &str) -> bool {
    use axum::http::Method;
    if !NOTIFY_MOUNTED.load(std::sync::atomic::Ordering::Relaxed) {
        return false;
    }
    match *method {
        Method::POST => path == CONFIRM_PATH || path == NOTIFY_PATH,
        Method::GET | Method::HEAD => path == super::community_routes::CHECK_ACCESS_PATH,
        _ => false,
    }
}

/// Handler state.
#[derive(Clone)]
pub(crate) struct UmbraeState {
    pub(crate) app: AppState,
    pub(crate) umbrae: Arc<Umbrae>,
    pub(crate) window: Arc<Window>,
    /// `[private_read.floor_ms]`: the same timing floors as private reads.
    pub(crate) floors: crate::config::PrivateReadFloors,
    /// Blob fetches at once, overall and per viewer.
    pub(crate) blobs: Arc<tokio::sync::Semaphore>,
    pub(crate) blob_viewers: Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    /// Who may read hidden posts.
    pub(crate) readers: super::readers::Readers,
}

/// Whether the request is a direct call.
#[must_use]
pub fn is_direct(headers: &HeaderMap) -> bool {
    headers.get(DIRECT_HEADER).and_then(|v| v.to_str().ok()).is_some_and(|v| v.trim() == "1")
}

/// A JSON answer with `Cache-Control: private, no-store`.
pub(crate) fn private_json(status: StatusCode, body: &Value) -> Response {
    let mut r = (status, Json(body.clone())).into_response();
    r.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    r
}

/// The routes: the labelers' always; the hidden-post side's (notify,
/// `putDelegations`, the member and moderation reads, the client
/// metadata) only with `hidden`, else they answer as off.
pub(crate) fn router(state: UmbraeState, hidden: bool) -> Router {
    let labelers = Router::new()
        .route(&crate::admin::usage::path("private", GET_LABELERS), axum::routing::get(get_labelers))
        .route(&crate::admin::usage::path("private", GET_LABELS), post(get_labels))
        .route(&crate::admin::usage::path("private", GET_LABELER_IMAGE), post(get_labeler_image));
    if !hidden {
        return labelers.with_state(state);
    }
    super::notification_routes::routes(super::app_routes::routes(super::private_routes::routes(super::community_routes::routes(labelers))))
        .route(CONFIRM_PATH, post(confirm))
        .route(NOTIFY_PATH, post(notify))
        .route(&crate::admin::usage::path("private", PUT_DELEGATIONS), post(put_delegations))
        .route(&crate::admin::usage::path("private", GET_SPACES), axum::routing::get(get_spaces))
        .route(&crate::admin::usage::path("private", GET_FEED), post(get_feed))
        .route(&crate::admin::usage::path("private", GET_POSTS), post(get_posts))
        .route(&crate::admin::usage::path("private", GET_POST_GATES), post(get_post_gates))
        .route(&crate::admin::usage::path("private", GET_POST_VERSIONS), post(get_post_versions))
        .route(&crate::admin::usage::path("private", GET_POLLS), post(get_polls))
        .route(&crate::admin::usage::path("private", GET_POST_THREAD), post(get_post_thread))
        .route(&crate::admin::usage::path("private", GET_REPLIES), post(get_replies))
        .route(&crate::admin::usage::path("private", GET_REPLY_COUNTS), post(get_reply_counts))
        .route(&crate::admin::usage::path("private", GET_BLOB), post(get_blob))
        .route(&crate::admin::usage::path("private", GET_PROFILES), post(get_profiles))
        .route(&crate::admin::usage::path("private", GET_PROFILE_IMAGE), post(get_profile_image))
        .route(&crate::admin::usage::path("private", GET_FOLLOWS), post(get_follows))
        .route(&crate::admin::usage::path("private", GET_FOLLOWING_TIMELINE), post(get_following_timeline))
        .route(&crate::admin::usage::path("private", GET_MY_PROFILE_COPIES), post(get_my_profile_copies))
        .route(&crate::admin::usage::path("private", GET_BOOKMARKS), post(get_bookmarks))
        .route(&crate::admin::usage::path("private", GET_AUTHOR_FEED), post(get_author_feed))
        .route(&crate::admin::usage::path("private", LIST_NOTIFICATIONS), post(list_notifications))
        .route(&crate::admin::usage::path("private", GET_UNREAD_COUNT), post(get_unread_count))
        .route(&crate::admin::usage::path("private", UPDATE_SEEN), post(update_seen))
        .route(&crate::admin::usage::path("private", GET_HIDDEN_POST), post(get_hidden_post))
        .route(&crate::admin::usage::path("private", GET_UMBRAE_BLOB), post(get_umbrae_blob))
        .route(&crate::admin::usage::path("private", CHECK_COMMUNITY_MEMBERSHIP), post(check_community_membership))
        .route(super::client::METADATA_PATH, axum::routing::get(client_metadata))
        .with_state(state)
}

/// The same refusal for every confirmation that does not match.
fn refused() -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": "InvalidRequest", "message": "Invalid request"}))).into_response()
}

async fn confirm(State(s): State<UmbraeState>, body: Bytes) -> Response {
    if body.len() > BODY_CAP {
        return refused();
    }
    match s.umbrae.confirm(&body).await {
        Ok(Confirmed::Reply(v)) => (StatusCode::OK, Json(v)).into_response(),
        Ok(Confirmed::Refused) => refused(),
        Err(_) => XrpcError::internal().into_response(),
    }
}

async fn notify(State(s): State<UmbraeState>, body: Bytes) -> Response {
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap_or(0);
    if body.len() <= BODY_CAP && s.window.admit(now, PER_SEC) {
        let _ = s.umbrae.notified(&body).await;
    }
    (StatusCode::OK, Json(json!({}))).into_response()
}

#[derive(Deserialize)]
struct DelegationsIn {
    delegations: Vec<DelegationIn>,
}

#[derive(Deserialize)]
struct DelegationIn {
    space: String,
    token: String,
}

async fn put_delegations(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let caller = member(&s, &headers, peer, PUT_DELEGATIONS).await?;
    let input: DelegationsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: delegations is required"))?;
    if input.delegations.len() > MAX_ENTRIES {
        return Err(XrpcError::invalid(format!("Error: at most {MAX_ENTRIES} delegations")));
    }
    let entries = input.delegations.into_iter().map(|d| Entry { space: d.space, token: d.token }).collect();
    let answer = s.umbrae.put_delegations(&caller, entries).await?;
    let results: Vec<Value> = answer.results.iter().map(|(space, st)| json!({"space": space, "status": st.word()})).collect();
    Ok(private_json(
        StatusCode::OK,
        &json!({"results": results, "wanted": answer.wanted, "callAgainBy": crate::hydration::ts(answer.call_again_by)}),
    ))
}

/// An Umbrae method's caller: authenticated, charged to the `private`
/// bucket by its DID (a banned caller too), then its [`UmbraeAccess`].
pub(super) async fn umbrae_caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<(String, UmbraeAccess), XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate(&s.app, authorization, method).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, headers, peer);
    s.app.limits.charge(method, crate::xrpc::rate_limit::Family::Private, Some(&caller.did), ip)?;
    let access = s.umbrae.access(&caller.did).await?;
    Ok((caller.did, access))
}

/// A member method's gate (`putDelegations` and the direct reads): a
/// signed-in member (ready or not) or, with open access on, an Umbrae
/// user, on a direct call; a banned account gets 403 `Banned`; anyone else
/// the non-member answer.
pub(super) async fn member(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    let (did, access) = umbrae_caller(s, headers, peer, method).await?;
    match access {
        UmbraeAccess::Banned => return Err(super::access::banned()),
        UmbraeAccess::Refused => return Err(XrpcError::not_enrolled()),
        UmbraeAccess::Member | UmbraeAccess::Open => {}
    }
    if !is_direct(headers) {
        return Err(XrpcError::not_enrolled());
    }
    if access == UmbraeAccess::Open {
        s.umbrae.note_open_user(&did).await;
    }
    Ok(did)
}

/// Polls: of `uris`, the Umbrae posts
/// `viewer` may read now, each with its CID: `tools.umbrae.space` posts by
/// their `at:space` URI as `getPosts` reads them (a member, or an Umbrae
/// user under open access, on a direct call), and Private-account posts by
/// their public alias as `tools.umbrae.private.getRecords` reads them.
/// Every other URI is left out alike.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn readable_post_cids(umbrae: &Umbrae, viewer: &str, direct: bool, uris: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
    let mut out = HashMap::new();
    if uris.is_empty() || umbrae.banned(viewer) {
        return Ok(out);
    }
    let (aliases, hidden): (Vec<String>, Vec<String>) = uris.iter().cloned().partition(|u| !umbrae_core::uri::is_space_uri(u));
    if !hidden.is_empty() && direct && matches!(umbrae.access(viewer).await?, UmbraeAccess::Member | UmbraeAccess::Open) {
        let body = umbrae.posts(viewer, &hidden).await?;
        for v in body["posts"].as_array().into_iter().flatten() {
            if let (Some(u), Some(c)) = (v["uri"].as_str(), v["cid"].as_str())
                && hidden.iter().any(|h| h == u)
            {
                out.insert(u.to_string(), c.to_string());
            }
        }
    }
    if !aliases.is_empty() && umbrae.private_on() {
        let body = umbrae.get_private_records(viewer, &aliases).await?;
        // In the order asked: a shown record is under the URI asked for.
        for (given, v) in aliases.iter().zip(body["records"].as_array().into_iter().flatten()) {
            if v["$type"] == super::private_accounts::RECORD_DEF
                && let Some(c) = v["cid"].as_str()
            {
                out.insert(given.clone(), c.to_string());
            }
        }
    }
    Ok(out)
}

/// Polls: whether `voter` may read the Umbrae post `uri` now, by the same
/// reads as [`readable_post_cids`] (a vote's count is rechecked at every
/// read, so a voter is never asked to call directly).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn voter_may_read(umbrae: &Umbrae, voter: &str, uri: &str) -> Result<bool, sqlx::Error> {
    Ok(readable_post_cids(umbrae, voter, true, &[uri.to_string()]).await?.contains_key(uri))
}

/// Wait out a read's timing floor.
pub(super) async fn floor(start: std::time::Instant, ms: u64) {
    kryphocron::equalize_timing(start, std::time::Duration::from_millis(ms)).await;
}

/// A hidden list's cursor that does not open: Horizon reloads
/// from the top.
pub(super) fn invalid_cursor() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "InvalidCursor", "The cursor is not valid; load the list from the top")
}

/// A JSON answer with `private, no-store` and `Vary: Authorization`.
pub(super) fn private_vary(body: &Value) -> Response {
    let mut r = private_json(StatusCode::OK, body);
    r.headers_mut().insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    r
}

/// A request body, `{}` when empty.
pub(super) fn input<T: serde::de::DeserializeOwned + Default>(body: &[u8]) -> Result<T, XrpcError> {
    if body.is_empty() {
        return Ok(T::default());
    }
    super::space_uri::body(body).map_err(|_| XrpcError::invalid("Error: malformed input"))
}

/// A limit in 1 to 100, `default` when absent.
pub(super) fn limit_of(limit: Option<u32>, default: u32) -> Result<u32, XrpcError> {
    let limit = limit.unwrap_or(default);
    if !(1..=super::serve::MAX_LIMIT).contains(&limit) {
        return Err(XrpcError::invalid(format!("Error: limit must be 1 to {}", super::serve::MAX_LIMIT)));
    }
    Ok(limit)
}

/// A non-empty cursor string.
pub(super) fn given(cursor: Option<&String>) -> Option<&str> {
    cursor.map(String::as_str).filter(|c| !c.is_empty())
}

/// A keyset cursor of `nsid` for this viewer and scope.
pub(super) fn keyset_of(s: &UmbraeState, nsid: &str, viewer: &str, scope: &str, cursor: Option<&String>) -> Result<Option<super::cursor::Keyset>, XrpcError> {
    given(cursor).map(|c| s.umbrae.open_keyset(nsid, viewer, scope, c).map_err(|_| invalid_cursor())).transpose()
}

/// A page's body: its items under `key`, and the sealed next cursor.
pub(super) fn page_body(s: &UmbraeState, nsid: &str, viewer: &str, scope: &str, key: &str, page: super::serve::Page<super::cursor::Keyset>) -> Value {
    let mut body = json!({});
    body[key] = Value::Array(page.items);
    if let Some(c) = page.next.as_ref().and_then(|k| s.umbrae.seal_keyset(nsid, viewer, scope, k)) {
        body["cursor"] = json!(c);
    }
    body
}

/// Each post view in a hidden-post answer: `feed[].post`, `posts[]`,
/// `bookmarks[].post`, and a thread's `post`s through `parent` and
/// `replies`. Never a record value.
fn each_post_view(v: &mut Value, f: &mut impl FnMut(&mut Value)) {
    let Some(m) = v.as_object_mut() else { return };
    for (key, child) in m.iter_mut() {
        match key.as_str() {
            "post" => f(child),
            "posts" => child.as_array_mut().into_iter().flatten().for_each(&mut *f),
            "thread" | "parent" => each_post_view(child, f),
            "feed" | "bookmarks" | "replies" => child.as_array_mut().into_iter().flatten().for_each(|c| each_post_view(c, f)),
            _ => {}
        }
    }
}

/// A post view's quoted record slot, when its quote is a public post the
/// views left `viewNotFound` (§29.7).
pub(super) fn public_quote_slot(view: &mut Value) -> Option<&mut Value> {
    let embed = view.get_mut("embed")?;
    let slot = match embed.get("$type").and_then(Value::as_str)? {
        "app.bsky.embed.record#view" => embed.get_mut("record")?,
        "app.bsky.embed.recordWithMedia#view" => embed.get_mut("record")?.get_mut("record")?,
        _ => return None,
    };
    let uri = slot.get("uri").and_then(Value::as_str)?;
    let post = !umbrae_core::uri::is_space_uri(uri) && uri.split('/').nth(3) == Some("app.bsky.feed.post");
    (post && slot.get("$type").and_then(Value::as_str) == Some("app.bsky.embed.record#viewNotFound")).then_some(slot)
}

/// Whether a hydrated public post's author and the viewer block each other,
/// either way, by its `author.viewer`.
fn public_blocked(v: &Value) -> bool {
    let viewer = &v["author"]["viewer"];
    viewer["blockedBy"].as_bool() == Some(true) || ["blocking", "blockingByList"].iter().any(|k| viewer.get(*k).is_some_and(|b| !b.is_null()))
}

/// A blocked public post's author, as the AppView gives it.
fn public_blocked_author(v: &Value) -> Value {
    json!({"did": v["author"]["did"], "viewer": v["author"].get("viewer").cloned().unwrap_or_else(|| json!({}))})
}

/// A public post view as `app.bsky.embed.record#viewRecord`, as the
/// private tier's quotes are; `#viewBlocked` when a block either way
/// stands between the viewer and its author, as the AppView does.
fn public_view_record(v: &Value) -> Value {
    if public_blocked(v) {
        return json!({"$type": "app.bsky.embed.record#viewBlocked", "uri": v["uri"], "blocked": true, "author": public_blocked_author(v)});
    }
    let mut record = json!({
        "$type": "app.bsky.embed.record#viewRecord",
        "uri": v["uri"],
        "cid": v["cid"],
        "author": v["author"],
        "value": v["record"],
        "labels": v.get("labels").cloned().unwrap_or_else(|| json!([])),
        "indexedAt": v["indexedAt"],
    });
    for key in ["replyCount", "repostCount", "likeCount", "quoteCount"] {
        if let Some(n) = v.get(key) {
            record[key] = n.clone();
        }
    }
    if let Some(e) = v.get("embed") {
        record["embeds"] = json!([e]);
    }
    record
}

/// Hydrate the public posts quoted by hidden posts in `body` through the
/// public views, gated as usual, batched (as the thread's public parent
/// is); one that does not hydrate stays `viewNotFound`. A hidden URI never
/// reaches the public views.
pub(super) async fn public_quotes(s: &UmbraeState, viewer: &str, headers: &HeaderMap, peer: SocketAddr, body: &mut Value) -> Result<(), XrpcError> {
    let mut uris: Vec<String> = Vec::new();
    each_post_view(body, &mut |p| {
        if let Some(u) = public_quote_slot(p).and_then(|slot| slot["uri"].as_str().map(str::to_string))
            && !uris.contains(&u)
        {
            uris.push(u);
        }
    });
    if uris.is_empty() {
        return Ok(());
    }
    let v = s.app.hydrator.viewer(Some(viewer)).await?;
    let req = crate::xrpc::auth::request_handle(v.state_did(), crate::xrpc::auth::request_ip(&s.app, headers, peer));
    let mut found: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
    for chunk in uris.chunks(25) {
        if let Ok(Ok(emit)) = s.app.hydrator.get_posts(&v, &req, chunk).await {
            for p in emit.inner().get("posts").and_then(Value::as_array).into_iter().flatten() {
                if let Some(u) = p.get("uri").and_then(Value::as_str) {
                    found.insert(u.to_string(), public_view_record(p));
                }
            }
        }
    }
    each_post_view(body, &mut |p| {
        if let Some(slot) = public_quote_slot(p)
            && let Some(r) = slot["uri"].as_str().and_then(|u| found.get(u))
        {
            *slot = r.clone();
        }
    });
    Ok(())
}

/// The not-found answer, the same bytes for unreadable and missing.
fn not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "NotFound", "Post not found")
}

async fn get_spaces(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_SPACES).await?;
    let body = s.umbrae.spaces_view(&viewer).await?;
    super::reads(GET_SPACES, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

#[derive(Deserialize, Default)]
struct FeedIn {
    space: Option<String>,
    /// One community's timeline, across its members' spaces, by key
    /// (umbrae-communities v2 §10).
    community: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
    /// Without `space`, communities only when true (umbrae-communities §11).
    #[serde(default)]
    communities: bool,
}

async fn feed_for(s: &UmbraeState, viewer: &str, headers: &HeaderMap, peer: SocketAddr, input: FeedIn) -> Result<Response, XrpcError> {
    let start = std::time::Instant::now();
    // The cursor's scope names the community choice, so a page of one
    // never continues the other.
    let scope = match (&input.space, &input.community, input.communities) {
        (Some(s), _, _) => s.clone(),
        (None, Some(k), _) => format!("community\n{k}"),
        (None, None, true) => "communities".to_string(),
        (None, None, false) => String::new(),
    };
    let cursor = keyset_of(s, GET_FEED, viewer, &scope, input.cursor.as_ref())?;
    let page = s.umbrae.feed_with(viewer, input.space.as_deref(), input.community.as_deref(), input.communities, input.limit.unwrap_or(super::serve::DEFAULT_LIMIT), cursor).await?;
    let mut body = page_body(s, GET_FEED, viewer, &scope, "feed", page);
    public_quotes(s, viewer, headers, peer, &mut body).await?;
    floor(start, s.floors.get_timeline).await;
    super::reads(GET_FEED, "ok");
    Ok(private_vary(&body))
}

#[derive(Deserialize, Default)]
struct AuthorFeedIn {
    actor: String,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `getAuthorFeed`'s actor: a DID, or a handle Prism holds locally (no
/// network resolution from a private method).
async fn actor_did(s: &UmbraeState, actor: &str) -> Result<String, XrpcError> {
    if actor.starts_with("did:") {
        return crate::identity::parse_did(actor).map(|_| actor.to_string()).map_err(|_| XrpcError::invalid("Error: actor must be a DID or a known handle"));
    }
    let did: Option<String> = sqlx::query_scalar("SELECT d.did FROM actors a JOIN dids d ON d.id = a.id WHERE a.handle = $1 LIMIT 1")
        .bind(actor.to_ascii_lowercase())
        .fetch_optional(&s.umbrae.pool)
        .await?;
    did.ok_or_else(|| XrpcError::invalid("Error: actor must be a DID or a known handle"))
}

/// `getAuthorFeed`: an actor's hidden posts the caller may see.
async fn get_author_feed(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_AUTHOR_FEED).await?;
    let start = std::time::Instant::now();
    let input: AuthorFeedIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: actor is required"))?;
    let limit = limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let actor = actor_did(&s, &input.actor).await?;
    let cursor = keyset_of(&s, GET_AUTHOR_FEED, &viewer, &actor, input.cursor.as_ref())?;
    let page = s.umbrae.author_feed(&viewer, &actor, limit, cursor).await?;
    let mut body = page_body(&s, GET_AUTHOR_FEED, &viewer, &actor, "feed", page);
    public_quotes(&s, &viewer, &headers, peer, &mut body).await?;
    floor(start, s.floors.get_author_feed).await;
    super::reads(GET_AUTHOR_FEED, "ok");
    Ok(private_vary(&body))
}

#[derive(Deserialize, Default)]
struct NotificationsIn {
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `listNotifications`: hidden replies, likes and mentions.
async fn list_notifications(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, LIST_NOTIFICATIONS).await?;
    let start = std::time::Instant::now();
    let input: NotificationsIn = input(&body)?;
    let limit = limit_of(input.limit, super::notifications::DEFAULT_LIMIT)?;
    let cursor = keyset_of(&s, LIST_NOTIFICATIONS, &viewer, "", input.cursor.as_ref())?;
    let (page, seen) = s.umbrae.notifications(&viewer, limit, cursor).await?;
    let mut body = page_body(&s, LIST_NOTIFICATIONS, &viewer, "", "notifications", page);
    body["seenAt"] = json!(crate::hydration::ts(seen));
    floor(start, s.floors.list_notifications).await;
    super::reads(LIST_NOTIFICATIONS, "ok");
    Ok(private_vary(&body))
}

/// `getUnreadCount`: unread hidden notifications, at most 100.
async fn get_unread_count(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_UNREAD_COUNT).await?;
    let start = std::time::Instant::now();
    let count = s.umbrae.unread_count(&viewer).await?;
    floor(start, s.floors.get_unread_count).await;
    super::reads(GET_UNREAD_COUNT, "ok");
    Ok(private_vary(&json!({"count": count})))
}

#[derive(Deserialize)]
struct SeenIn {
    #[serde(rename = "seenAt")]
    seen_at: String,
}

/// `updateSeen`: the seen time moves forward only, never past now.
async fn update_seen(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, UPDATE_SEEN).await?;
    let input: SeenIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: seenAt is required"))?;
    let at = chrono::DateTime::parse_from_rfc3339(&input.seen_at).map_err(|_| XrpcError::invalid("Error: seenAt must be a datetime"))?.with_timezone(&chrono::Utc);
    s.umbrae.update_seen(&viewer, at).await?;
    super::reads(UPDATE_SEEN, "ok");
    Ok(private_vary(&json!({})))
}

async fn get_feed(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_FEED).await?;
    let input: FeedIn = input(&body)?;
    feed_for(&s, &viewer, &headers, peer, input).await
}

#[derive(Deserialize)]
struct PostsIn {
    uris: Vec<String>,
}

async fn get_posts(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POSTS).await?;
    let start = std::time::Instant::now();
    let input: PostsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uris is required"))?;
    if input.uris.len() > 25 {
        return Err(XrpcError::invalid("Error: at most 25 uris"));
    }
    let mut body = s.umbrae.posts(&viewer, &input.uris).await?;
    public_quotes(&s, &viewer, &headers, peer, &mut body).await?;
    floor(start, s.floors.get_posts).await;
    super::reads(GET_POSTS, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

/// `getPostGates` (POST `{uris}`): the threadgate and postgate of 1 to 25
/// hidden posts the caller may read as `getPosts` reads them, in request
/// order; every other URI is left out, alike.
async fn get_post_gates(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POST_GATES).await?;
    let start = std::time::Instant::now();
    let input: PostsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uris is required"))?;
    if !(1..=MAX_POST_GATE_URIS).contains(&input.uris.len()) {
        return Err(XrpcError::invalid(format!("Error: uris must hold 1 to {MAX_POST_GATE_URIS} at-uris")));
    }
    let body = s.umbrae.post_gates(&viewer, &input.uris).await?;
    floor(start, s.floors.get_posts).await;
    super::reads(GET_POST_GATES, "ok");
    Ok(private_vary(&body))
}

#[derive(Deserialize)]
struct VersionsIn {
    uri: String,
}

/// `getPostVersions` (POST `{uri}`): a hidden post's "Edited" history, as
/// [`Umbrae::post_versions`] reads it for the caller, behind `getPosts`'
/// gate and floor.
async fn get_post_versions(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POST_VERSIONS).await?;
    let start = std::time::Instant::now();
    let input: VersionsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uri is required"))?;
    let body = s.umbrae.post_versions(&viewer, &input.uri).await?;
    floor(start, s.floors.get_posts).await;
    super::reads(GET_POST_VERSIONS, "ok");
    Ok(private_vary(&body))
}

/// `getPolls` (POST `{uris}`): the inline polls of 1 to 25 Umbrae posts,
/// as `app.nearhorizon.poll.getPolls` serves them, behind `getPosts`' gate
/// and floor.
async fn get_polls(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POLLS).await?;
    let start = std::time::Instant::now();
    let input: PostsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uris is required"))?;
    let max = crate::private_tier::polls::MAX_URIS;
    if !(1..=max).contains(&input.uris.len()) {
        return Err(XrpcError::invalid(format!("Error: uris must have between 1 and {max} items")));
    }
    let polls = poll_views(&s.umbrae, &viewer, &input.uris).await?;
    floor(start, s.floors.get_posts).await;
    super::reads(GET_POLLS, "ok");
    Ok(private_vary(&json!({ "polls": polls })))
}

/// The poll views of the Umbrae posts among `uris` that `viewer` may read
/// on a direct call, in order; every other URI is left out alike.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn poll_views(umbrae: &Umbrae, viewer: &str, uris: &[String]) -> Result<Vec<Value>, sqlx::Error> {
    use crate::private_tier::polls::{self, Address, Tier};
    let mut wanted: Vec<String> = Vec::with_capacity(uris.len());
    for u in uris {
        if matches!(polls::address_of(u), Some(Address::Inline(Tier::Umbrae | Tier::UmbraePrivate))) && !wanted.contains(u) {
            wanted.push(u.clone());
        }
    }
    let cids = readable_post_cids(umbrae, viewer, true, &wanted).await?;
    let inline = polls::eligible(&umbrae.pool, viewer, &cids, Some(umbrae), None).await?;
    polls::views(&umbrae.pool, &wanted, Some(viewer), &std::collections::HashSet::new(), &inline, chrono::Utc::now()).await
}

#[derive(Deserialize, Default)]
struct BookmarksIn {
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `getBookmarks`: the caller's own bookmarks of hidden posts they
/// may still see, newest first.
async fn get_bookmarks(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_BOOKMARKS).await?;
    let start = std::time::Instant::now();
    let input: BookmarksIn = input(&body)?;
    let limit = limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let cursor = given(input.cursor.as_ref()).map(|c| s.umbrae.open_cursor(GET_BOOKMARKS, &viewer, "", c).map_err(|_| invalid_cursor())).transpose()?;
    let page = s.umbrae.bookmarks(&viewer, limit, cursor).await?;
    let mut body = json!({"bookmarks": page.items});
    if let Some(c) = page.next.as_deref().and_then(|k| s.umbrae.seal_cursor(GET_BOOKMARKS, &viewer, "", k)) {
        body["cursor"] = json!(c);
    }
    public_quotes(&s, &viewer, &headers, peer, &mut body).await?;
    floor(start, s.floors.get_bookmarks).await;
    super::reads(GET_BOOKMARKS, "ok");
    Ok(private_vary(&body))
}

#[derive(Deserialize)]
struct ThreadIn {
    uri: String,
    depth: Option<u32>,
    #[serde(rename = "parentHeight")]
    parent_height: Option<u32>,
}

async fn get_post_thread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POST_THREAD).await?;
    let start = std::time::Instant::now();
    let input: ThreadIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uri is required"))?;
    let found = s.umbrae.thread(&viewer, &input.uri, input.depth.unwrap_or(6).min(1000), input.parent_height.unwrap_or(80).min(1000)).await?;
    let Some((thread, public_parent)) = found else {
        floor(start, s.floors.get_post_thread).await;
        super::reads(GET_POST_THREAD, "not_found");
        return Err(not_found());
    };
    // Public quotes, then a reply to a public post: its parent, both
    // through the public views, gated as usual.
    let mut wrapped = json!({"thread": thread});
    public_quotes(&s, &viewer, &headers, peer, &mut wrapped).await?;
    let mut thread = wrapped["thread"].take();
    if let Some(parent) = public_parent {
        let v = s.app.hydrator.viewer(Some(&viewer)).await?;
        let req = crate::xrpc::auth::request_handle(v.state_did(), crate::xrpc::auth::request_ip(&s.app, &headers, peer));
        if let Ok(Ok(emit)) = s.app.hydrator.get_posts(&v, &req, std::slice::from_ref(&parent)).await
            && let Some(post) = emit.inner().pointer("/posts/0")
        {
            let mut top = &mut thread;
            while top.get("parent").is_some() {
                top = top.get_mut("parent").expect("checked");
            }
            // A public parent blocked either way: Bluesky's own blockedPost.
            top["parent"] = if public_blocked(post) {
                json!({"$type": "app.bsky.feed.defs#blockedPost", "uri": post["uri"], "blocked": true, "author": public_blocked_author(post)})
            } else {
                json!({"$type": "app.bsky.feed.defs#threadViewPost", "post": post.clone()})
            };
        }
    }
    floor(start, s.floors.get_post_thread).await;
    super::reads(GET_POST_THREAD, "ok");
    Ok(private_json(StatusCode::OK, &json!({"thread": thread})))
}

/// A parent URI given to `getReplies` / `getReplyCounts`: a public
/// or kryphocron record by DID, or a hidden record, as its target's text
/// (the form `reply_parent` holds).
fn parent_target(uri: &str) -> Result<String, XrpcError> {
    match umbrae_lexicons::Target::parse(uri) {
        Ok(umbrae_lexicons::Target::Hidden(u)) => Ok(u.to_string()),
        Ok(umbrae_lexicons::Target::Public(p)) => Ok(p.to_string()),
        _ => Err(XrpcError::invalid("Error: uri must be an at-uri of a record")),
    }
}

#[derive(Deserialize)]
struct RepliesIn {
    uri: String,
    depth: Option<u32>,
}

/// `getReplies` (§30.1): the hidden replies the caller may see to
/// any post, nested as `getPostThread`'s `replies`.
async fn get_replies(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_REPLIES).await?;
    let start = std::time::Instant::now();
    let input: RepliesIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uri is required"))?;
    let depth = input.depth.unwrap_or(6);
    if !(1..=20).contains(&depth) {
        return Err(XrpcError::invalid("Error: depth must be 1 to 20"));
    }
    let parent = parent_target(&input.uri)?;
    let replies = s.umbrae.get_replies(&viewer, &parent, depth).await?;
    let mut body = json!({"replies": replies});
    public_quotes(&s, &viewer, &headers, peer, &mut body).await?;
    floor(start, s.floors.get_replies).await;
    super::reads(GET_REPLIES, "ok");
    Ok(private_vary(&body))
}

#[derive(Deserialize)]
struct ReplyCountsIn {
    uris: Vec<String>,
}

/// `getReplyCounts` (§30.2): per URI, the direct hidden replies the
/// caller may see (at most 100); zeros omitted.
async fn get_reply_counts(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_REPLY_COUNTS).await?;
    let start = std::time::Instant::now();
    let input: ReplyCountsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uris is required"))?;
    if !(1..=MAX_REPLY_COUNT_URIS).contains(&input.uris.len()) {
        return Err(XrpcError::invalid(format!("Error: uris must hold 1 to {MAX_REPLY_COUNT_URIS} at-uris")));
    }
    // (as given, as held)
    let parents: Vec<(String, String)> = input.uris.iter().map(|u| parent_target(u).map(|t| (u.clone(), t))).collect::<Result<_, _>>()?;
    let held: Vec<String> = parents.iter().map(|(_, t)| t.clone()).collect();
    let counts = s.umbrae.reply_counts(&viewer, &held).await?;
    let mut out = serde_json::Map::new();
    for (given, t) in parents {
        if let Some(n) = counts.get(&t).filter(|n| **n > 0) {
            out.insert(given, json!(n));
        }
    }
    floor(start, s.floors.get_replies).await;
    super::reads(GET_REPLY_COUNTS, "ok");
    Ok(private_vary(&json!({"counts": out})))
}

#[derive(Deserialize)]
struct BlobIn {
    uri: String,
    cid: String,
}

/// Holds one of a viewer's two blob fetches.
struct ViewerSlot {
    viewers: Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    did: String,
}

impl Drop for ViewerSlot {
    fn drop(&mut self) {
        let mut v = self.viewers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = v.get_mut(&self.did) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                v.remove(&self.did);
            }
        }
    }
}

async fn get_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_BLOB).await?;
    let start = std::time::Instant::now();
    let input: BlobIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uri and cid are required"))?;
    let Some((space_id, author, mime)) = s.umbrae.member_blob(&viewer, &input.uri, &input.cid).await? else {
        floor(start, s.floors.get_posts).await;
        super::reads(GET_BLOB, "not_found");
        return Err(not_found());
    };
    let _slot = {
        let mut v = s.blob_viewers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let n = v.entry(viewer.clone()).or_insert(0);
        if *n >= 2 {
            return Err(XrpcError::new(StatusCode::TOO_MANY_REQUESTS, "RateLimitExceeded", "Too many blobs at once"));
        }
        *n += 1;
        ViewerSlot { viewers: Arc::clone(&s.blob_viewers), did: viewer.clone() }
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &author, &input.cid, "member").await? {
        Ok(bytes) => {
            super::reads(GET_BLOB, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(super::blob::BlobError::Mismatch) => Err(XrpcError::new(StatusCode::BAD_GATEWAY, "UpstreamFailure", "The blob did not match its CID")),
        Err(super::blob::BlobError::NotFound) => Err(not_found()),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

#[derive(Deserialize)]
struct ProfilesIn {
    actors: Vec<String>,
}

/// `getProfiles` (§32.5): the hidden profiles of 1 to 25 actors
/// (DIDs, or handles held locally) the caller may see, in request order;
/// every other actor is left out, alike.
async fn get_profiles(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_PROFILES).await?;
    let start = std::time::Instant::now();
    let input: ProfilesIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: actors is required"))?;
    let max = super::profiles::MAX_ACTORS;
    if !(1..=max).contains(&input.actors.len()) {
        return Err(XrpcError::invalid(format!("Error: actors must hold 1 to {max} entries")));
    }
    let mut dids: Vec<String> = Vec::new();
    for a in &input.actors {
        let did = actor_did(&s, a).await?;
        if !dids.contains(&did) {
            dids.push(did);
        }
    }
    let mut views = s.umbrae.profiles(&viewer, &dids).await?;
    let profiles: Vec<Value> = dids.iter().filter_map(|d| views.remove(d)).collect();
    floor(start, s.floors.get_posts).await;
    super::reads(GET_PROFILES, "ok");
    Ok(private_vary(&json!({"profiles": profiles})))
}

#[derive(Deserialize)]
struct ProfileImageIn {
    actor: String,
    cid: String,
}

/// The same 404 for a profile the caller can't see, an image it doesn't
/// name, and no profile (§32.5).
fn image_not_found() -> XrpcError {
    XrpcError::new(StatusCode::NOT_FOUND, "NotFound", "Image not found")
}

/// `getProfileImage` (POST `{actor, cid}`: no Umbrae value in a URL): a
/// hidden profile's avatar, banner or link icon, for whoever may see the profile;
/// fetched with the followers space's credential, CID-checked, an image
/// type only, never cached.
async fn get_profile_image(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_PROFILE_IMAGE).await?;
    let start = std::time::Instant::now();
    let input: ProfileImageIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: actor and cid are required"))?;
    let actor = actor_did(&s, &input.actor).await?;
    let Some((space_id, mime)) = s.umbrae.profile_image(&viewer, &actor, &input.cid).await? else {
        floor(start, s.floors.get_posts).await;
        super::reads(GET_PROFILE_IMAGE, "not_found");
        return Err(image_not_found());
    };
    let _slot = {
        let mut v = s.blob_viewers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let n = v.entry(viewer.clone()).or_insert(0);
        if *n >= 2 {
            return Err(XrpcError::new(StatusCode::TOO_MANY_REQUESTS, "RateLimitExceeded", "Too many blobs at once"));
        }
        *n += 1;
        ViewerSlot { viewers: Arc::clone(&s.blob_viewers), did: viewer.clone() }
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    // Images only; anything else is a download.
    let image = mime.as_deref().filter(|m| m.starts_with("image/"));
    match s.umbrae.fetch_blob(space_id, &actor, &input.cid, "member").await? {
        Ok(bytes) => {
            super::reads(GET_PROFILE_IMAGE, "ok");
            Ok(super::blob::blob_response(bytes, image))
        }
        Err(super::blob::BlobError::Mismatch) => Err(XrpcError::new(StatusCode::BAD_GATEWAY, "UpstreamFailure", "The image did not match its CID")),
        Err(super::blob::BlobError::NotFound) => Err(image_not_found()),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

#[derive(Deserialize, Default)]
struct FollowsIn {
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `getFollows` (§32.6): the caller's own hidden follows, newest
/// first, the newest record of each subject.
async fn get_follows(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_FOLLOWS).await?;
    let input: FollowsIn = input(&body)?;
    let limit = limit_of(input.limit, super::profiles::DEFAULT_FOLLOWS)?;
    let cursor = given(input.cursor.as_ref()).map(|c| s.umbrae.open_cursor(GET_FOLLOWS, &viewer, "", c).map_err(|_| invalid_cursor())).transpose()?;
    let page = s.umbrae.follows(&viewer, limit, cursor).await?;
    let mut body = json!({"follows": page.items});
    if let Some(c) = page.next.as_deref().and_then(|k| s.umbrae.seal_cursor(GET_FOLLOWS, &viewer, "", k)) {
        body["cursor"] = json!(c);
    }
    super::reads(GET_FOLLOWS, "ok");
    Ok(private_vary(&body))
}

/// `getMyProfileCopies {}` (umbrae-communities design §11): the caller's
/// own profile copies, one per audience written.
async fn get_my_profile_copies(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_MY_PROFILE_COPIES).await?;
    let body = s.umbrae.my_profile_copies(&viewer).await?;
    super::reads(GET_MY_PROFILE_COPIES, "ok");
    Ok(private_vary(&body))
}

/// `getFollowingTimeline` (hidden-following-feed design §2): the public
/// posts and reposts of the accounts the caller follows hidden, built as
/// `getTimeline` builds its page; an item whose author or reposter is on a
/// hidden block list of the caller's, lists the caller, or is muted by the
/// caller through a subscribed list, is left out too.
/// The cursor is sealed to the method and the caller.
async fn get_following_timeline(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_FOLLOWING_TIMELINE).await?;
    let start = std::time::Instant::now();
    let input: FeedIn = input(&body)?;
    let limit = limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let cursor = given(input.cursor.as_ref()).map(|c| s.umbrae.open_cursor(GET_FOLLOWING_TIMELINE, &viewer, "", c).map_err(|_| invalid_cursor())).transpose()?;
    let subjects = s.umbrae.hidden_follow_subjects(&viewer).await?;
    let v = s.app.hydrator.viewer(Some(&viewer)).await?;
    let req = crate::xrpc::auth::request_handle(v.state_did(), crate::xrpc::auth::request_ip(&s.app, &headers, peer));
    let (mut feed, next) = s.app.hydrator.hidden_following_page(&v, &req, &subjects, limit, cursor.as_deref()).await?;
    let mut others: Vec<String> = Vec::new();
    for item in &feed {
        for pointer in ["/post/author/did", "/reason/by/did"] {
            if let Some(d) = item.pointer(pointer).and_then(Value::as_str)
                && !others.iter().any(|o| o == d)
            {
                others.push(d.to_string());
            }
        }
    }
    let mut listed: std::collections::HashSet<String> =
        super::blocklists::involving(&s.umbrae.pool, &viewer, &others).await?.into_iter().map(|(owner, blocked, _)| if owner == viewer { blocked } else { owner }).collect();
    // And an author or reposter the caller mutes through a subscribed list.
    if !others.is_empty() {
        let muted = super::lists::muted_by(&s.umbrae.pool, &viewer).await?;
        listed.extend(others.iter().filter(|d| muted.contains(*d)).cloned());
    }
    if !listed.is_empty() {
        feed.retain(|item| ["/post/author/did", "/reason/by/did"].iter().all(|p| item.pointer(p).and_then(Value::as_str).is_none_or(|d| !listed.contains(d))));
    }
    let mut body = json!({"feed": feed});
    if let Some(c) = next.as_deref().and_then(|k| s.umbrae.seal_cursor(GET_FOLLOWING_TIMELINE, &viewer, "", k)) {
        body["cursor"] = json!(c);
    }
    floor(start, s.floors.get_timeline).await;
    super::reads(GET_FOLLOWING_TIMELINE, "ok");
    Ok(private_vary(&body))
}

/// `tools.cairn.appview.getUmbraeBlob` (a moderation service only): a
/// held hidden post's blob, CID-checked.
async fn get_umbrae_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate_moderation(&s.app, authorization, GET_UMBRAE_BLOB).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_UMBRAE_BLOB, crate::xrpc::rate_limit::Family::Moderation, Some(&caller.did), ip)?;
    let input: BlobIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: uri and cid are required"))?;
    let record_not_found = || XrpcError::new(StatusCode::BAD_REQUEST, "RecordNotFound", "Could not locate record");
    let Some((space_id, author, mime)) = s.umbrae.duty_blob(&input.uri, &input.cid).await? else {
        return Err(record_not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &author, &input.cid, "cairn").await? {
        Ok(bytes) => {
            let mut r = super::blob::blob_response(bytes, mime.as_deref());
            // The service checks the CID itself: the declared type as given.
            if let Some(m) = mime.as_deref().and_then(|m| HeaderValue::from_str(m).ok()) {
                r.headers_mut().insert(axum::http::header::CONTENT_TYPE, m);
                r.headers_mut().remove(axum::http::header::CONTENT_DISPOSITION);
            }
            Ok(r)
        }
        Err(super::blob::BlobError::NotFound) => Err(record_not_found()),
        Err(super::blob::BlobError::TooLarge) => Err(XrpcError::new(StatusCode::PAYLOAD_TOO_LARGE, "BlobTooLarge", "The blob is over this Prism's limit")),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

#[derive(Deserialize)]
struct MembershipIn {
    labeler: String,
    did: String,
}

/// `tools.cairn.appview.checkCommunityMembership` (a moderation service
/// only): `{labeler, did}` → `{member}`, true when `did` is a member, in
/// any role, of a community kept here whose labeler setting names
/// `labeler` ([`Umbrae::community_labeler_member`]). False while
/// communities are off, and for an unknown labeler or a malformed DID.
/// Neither value is logged.
async fn check_community_membership(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate_moderation(&s.app, authorization, CHECK_COMMUNITY_MEMBERSHIP).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(CHECK_COMMUNITY_MEMBERSHIP, crate::xrpc::rate_limit::Family::Moderation, Some(&caller.did), ip)?;
    let input: MembershipIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: labeler and did are required"))?;
    let member = proto_blue::syntax::Did::is_valid(&input.did) && s.umbrae.community_labeler_member(&input.labeler, &input.did);
    Ok(private_json(StatusCode::OK, &json!({"member": member})))
}

#[derive(Deserialize)]
struct UriIn {
    uri: String,
}

/// The opaque subject of a hidden post in the read log: its local space
/// id and a digest of its path, never its URI.
pub(crate) fn opaque_subject(space_id: i64, repo: &str, collection: &str, rkey: &str) -> String {
    format!("hidden:{space_id}:{}", blake3::hash(format!("{repo}/{collection}/{rkey}").as_bytes()).to_hex())
}

/// `app.nearhorizon.umbrae.getHiddenPost`: any held hidden post, for a
/// holder of the hidden-post read permission. Authentication only (no
/// enrollment), the direct header, the `private` rate class; every call by
/// a holder is logged before the answer, by local ids only
/// ([`super::read_log`]).
async fn get_hidden_post(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    use super::read_log::{Outcome, Read, record};
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate(&s.app, authorization, GET_HIDDEN_POST).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_HIDDEN_POST, crate::xrpc::rate_limit::Family::Private, Some(&caller.did), ip)?;
    if !is_direct(&headers) || !s.readers.allows(&caller.did) {
        return Err(XrpcError::new(StatusCode::FORBIDDEN, "NotPermitted", "This account may not use this method"));
    }
    let viewer = caller.did.as_str();
    let unlogged = || XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again");
    let pool = s.umbrae.pool.clone();
    let given = super::space_uri::body::<UriIn>(&body).map(|i| i.uri).ok();
    let hidden = given.as_deref().and_then(super::duty::hidden_post);
    let Some(uri) = hidden else {
        record(&pool, &Read { viewer, subject: "hidden", author: None, outcome: Outcome::Invalid, cid: None }).await.map_err(|_| unlogged())?;
        return Err(XrpcError::invalid("Error: uri must be an Umbrae post"));
    };
    let text = uri.to_string();
    let Some(row) = s.umbrae.held_post(&text).await? else {
        record(&pool, &Read { viewer, subject: "hidden", author: None, outcome: Outcome::NotFound, cid: None }).await.map_err(|_| unlogged())?;
        return Err(not_found());
    };
    let subject = opaque_subject(row.space_id, uri.author(), uri.collection(), uri.rkey());
    let gate = crate::moderation::gate_hidden(&pool, &[(text.clone(), uri.author().to_string())]).await?;
    if gate.get(&text).is_some_and(|g| g.is_hidden()) {
        record(&pool, &Read { viewer, subject: &subject, author: Some(uri.author()), outcome: Outcome::Withheld, cid: None }).await.map_err(|_| unlogged())?;
        return Err(not_found());
    }
    record(&pool, &Read { viewer, subject: &subject, author: Some(uri.author()), outcome: Outcome::Shown, cid: Some(&row.cid) }).await.map_err(|_| unlogged())?;
    let member = s.umbrae.umbrae_viewer(viewer).await?;
    let view = s.umbrae.moderator_view(&row, uri.author(), member.then_some(viewer)).await?;
    super::reads(GET_HIDDEN_POST, "ok");
    Ok(private_json(StatusCode::OK, &json!({"post": view})))
}

/// The confidential client's metadata, while a client key is set.
async fn client_metadata(State(s): State<UmbraeState>) -> Response {
    let Some(keys) = &s.umbrae.client else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut r = (StatusCode::OK, Json(keys.metadata(&s.umbrae.hostname))).into_response();
    r.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("public, max-age=300"));
    r
}

/// A labeler method's viewer: a ready member or an Umbrae user on a
/// direct call; anyone else, a banned account included, `None` (the same
/// answer as for nobody).
async fn labeler_viewer(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<Option<String>, XrpcError> {
    let caller = umbrae_caller(s, headers, peer, method).await;
    let Ok((did, access)) = caller else {
        return match caller {
            Err(e) if e.status == StatusCode::TOO_MANY_REQUESTS => Err(e),
            _ => Ok(None),
        };
    };
    if !access.passes() || !is_direct(headers) || !s.umbrae.umbrae_viewer(&did).await? {
        return Ok(None);
    }
    Ok(Some(did))
}

/// `getLabelers`: the Umbrae labelers, to ready members only; anyone else
/// gets an empty list with the same headers.
async fn get_labelers(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let body = match labeler_viewer(&s, &headers, peer, GET_LABELERS).await? {
        Some(v) => s.umbrae.labelers_view(&v).await?,
        None => json!({"labelers": []}),
    };
    super::reads(GET_LABELERS, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

#[derive(Deserialize)]
struct LabelerImageIn {
    labeler: String,
    cid: String,
}

/// `getLabelerImage` (POST `{labeler, cid}`: no Umbrae value in a URL): a
/// held labeler profile's avatar or banner, from cairn's `getImage`, to
/// ready members only; CID-checked, never cached.
async fn get_labeler_image(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let Some(viewer) = labeler_viewer(&s, &headers, peer, GET_LABELER_IMAGE).await? else {
        return Err(not_found());
    };
    let input: LabelerImageIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: labeler and cid are required"))?;
    let Some((lab, mime)) = s.umbrae.labeler_image(&viewer, &input.labeler, &input.cid).await? else {
        return Err(not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.labeler_image_bytes(&lab, &input.cid).await {
        Ok(bytes) => {
            super::reads(GET_LABELER_IMAGE, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(super::blob::BlobError::NotFound) => Err(not_found()),
        Err(super::blob::BlobError::Mismatch) => Err(XrpcError::new(StatusCode::BAD_GATEWAY, "UpstreamFailure", "The image did not match its CID")),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

/// The marker layer (design §12.5): while Umbrae runs, every response to
/// a request with an `Authorization` header is `Cache-Control: private,
/// no-store` and `Vary: Authorization`; a direct call by a ready member
/// runs with the Umbrae viewer marker set, so its views carry the Umbrae
/// labels it may see. Anonymous requests pass untouched.
pub(crate) async fn marker(State(s): State<UmbraeState>, request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let Some(authorization) = request.headers().get("authorization").and_then(|v| v.to_str().ok()).map(str::to_string) else {
        return next.run(request).await;
    };
    let mut viewer = None;
    if is_direct(request.headers())
        && let Some(method) = request.uri().path().strip_prefix("/xrpc/").map(str::to_string)
        && let Ok(caller) = crate::xrpc::auth::authenticate(&s.app, Some(&authorization), &method).await
        && s.umbrae.umbrae_viewer(&caller.did).await.unwrap_or(false)
    {
        viewer = Some(caller.did);
    }
    let mut response = match viewer {
        Some(did) => crate::hydration::EXTRA_LABELS_VIEWER.scope(did, next.run(request)).await,
        None => next.run(request).await,
    };
    let h = response.headers_mut();
    h.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    h.insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    response
}

/// The labels of `subjects` a marked request's viewer may see, for the
/// public views (`Hydrator::load_labels`).
pub(crate) struct Attach(pub(crate) Arc<Umbrae>);

#[async_trait::async_trait]
impl crate::hydration::ExtraLabels for Attach {
    async fn labels(&self, viewer: &str, subjects: &[String]) -> std::collections::HashMap<String, Vec<Value>> {
        match self.0.labels_for(viewer, subjects).await {
            Ok(l) => l,
            Err(error) => {
                tracing::warn!(event = "umbrae_labels_read_failed", %error, "reading Umbrae labels failed; views carry none");
                std::collections::HashMap::new()
            }
        }
    }
}

#[derive(Deserialize)]
struct LabelsIn {
    subjects: Vec<String>,
}

/// `getLabels` (design §12.5a): the Umbrae labels on up to 100 subjects
/// (public URIs, DIDs or hidden posts), filtered exactly as the attach
/// is; to ready members on a direct call only, everyone else `[]`.
async fn get_labels(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = labeler_viewer(&s, &headers, peer, GET_LABELS).await?;
    let input: LabelsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: subjects is required"))?;
    if input.subjects.len() > MAX_SUBJECTS {
        return Err(XrpcError::invalid(format!("Error: at most {MAX_SUBJECTS} subjects")));
    }
    // Each subject a public record, an account (either form), a hidden
    // post or a hidden repost; duplicates folded; accounts asked as their
    // bare DID.
    let mut subjects: Vec<String> = Vec::new();
    for s in &input.subjects {
        let asked = match umbrae_lexicons::label_subject(s) {
            Some(umbrae_lexicons::LabelSubject::Account(did)) => did,
            Some(umbrae_lexicons::LabelSubject::Record(_) | umbrae_lexicons::LabelSubject::HiddenPost(_) | umbrae_lexicons::LabelSubject::HiddenRepost(_)) => s.clone(),
            // None, or a subject kind added later (§29.7).
            _ => return Err(XrpcError::invalid("Error: a subject is not a record, an account, an Umbrae post or an Umbrae repost")),
        };
        if !subjects.contains(&asked) {
            subjects.push(asked);
        }
    }
    let labels: Vec<Value> = match viewer {
        Some(v) => s.umbrae.labels_for(&v, &subjects).await?.into_values().flatten().collect(),
        None => Vec::new(),
    };
    let mut r = private_json(StatusCode::OK, &json!({"labels": labels}));
    r.headers_mut().insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    super::reads(GET_LABELS, "ok");
    Ok(r)
}
