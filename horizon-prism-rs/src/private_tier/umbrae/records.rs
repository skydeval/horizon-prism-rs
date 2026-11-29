//! Umbrae v0.10.6's audience records: hidden verifications, feed
//! generators, starter packs and list opt-outs, in groups, followers,
//! everyone and community spaces, and `tools.umbrae.feed.getFeedSkeleton`
//! for generators that name Prism.
//!
//! - Each is served only to a viewer who may see it (`can_view_record`
//!   through `admit`), in a community only by Prism as its app; the lists
//!   are newest first by `(createdAt, uri)`.
//! - **Verifications** are served as vouches: `verified` is never set
//!   here; whether one counts as a verification (a trusted verifier, the
//!   subject's current public handle and display name) is Horizon's call.
//! - **Feed generators** are listed only while `generator_service_ok`
//!   passes; any other is unavailable. Prism answers `getFeedSkeleton` only
//!   for a generator naming its own `#umbrae_app`, with the posts of the
//!   generator's audience the viewer may see, newest first: `UnknownFeed`
//!   alike for missing, unseen and another service's.
//! - **Starter packs** show their list's accounts by
//!   `umbrae::list::starterpack_accounts`: to a viewer who may see the list,
//!   less the reference list's opters who are on it and may see it.
//! - **Opt-outs** are served to their own author only.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use umbrae::access::can_view_record;
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::{LIST, LISTITEM, Record, Target};

use super::context::Ctx;
use super::cursor::Keyset;
use super::serve::{MAX_LIMIT, Page, PostRow, restricted};
use super::{Held, Kind, Umbrae};

/// Opt-outs read for one pack at most.
pub(crate) const MAX_OPT_OUTS: i64 = 200;
/// A pack's accounts shown at most.
pub(crate) const MAX_PACK_ACCOUNTS: usize = 150;

/// One held record row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct RecRow {
    space_id: i64,
    repo: String,
    uri: String,
    cid: String,
    cid_at: DateTime<Utc>,
    created_at: Option<DateTime<Utc>>,
    value: Vec<u8>,
}

impl RecRow {
    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.space_id, repo: self.repo.clone(), uri: self.uri.clone(), cid: self.cid.clone(), cid_at: self.cid_at }
    }
}

const COLUMNS: &str = "r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.created_at, r.value";

/// What a list reads: a space by URI, or a community kept here by key.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Scope<'a> {
    pub space: Option<&'a str>,
    pub community: Option<&'a str>,
}

/// The audience word of a held space, as list views give it.
fn audience_word(held: &Held) -> &'static str {
    match held.kind {
        Kind::Group if held.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY => "followers",
        k => k.word(),
    }
}

fn blob_view(b: &umbrae_lexicons::BlobRef) -> Value {
    json!({"cid": b.cid.to_string(), "mimeType": b.mime_type, "size": b.size})
}

impl Umbrae {
    /// The validated record of a held row.
    fn record_of(row: &RecRow) -> Option<(SpaceRecordUri, Record)> {
        let uri = SpaceRecordUri::parse(&row.uri).ok()?;
        let m = super::space_uri::decode_readable(&row.value)?;
        let r = umbrae_lexicons::validate_record(&uri, &m).ok()??;
        Some((uri, r))
    }

    /// A page of rows held as `word` in the spaces the viewer may see, by
    /// `scope`, newest first; with each row's views the caller builds.
    async fn audience_rows(&self, viewer: &str, word: &str, scope: Scope<'_>, limit: u32, cursor: Option<&Keyset>) -> Result<(Vec<RecRow>, Option<Keyset>), sqlx::Error> {
        let mut vis = self.visible(viewer, scope.space, None).await?;
        let held = self.all_held();
        vis.retain(|id| held.get(&id).is_some_and(|h| matches!(h.kind, Kind::Group | Kind::Community | Kind::Everyone)));
        if let Some(k) = scope.community {
            vis.retain(|id| held.get(&id).is_some_and(|h| h.kind == Kind::Community && h.state.community.as_ref().is_some_and(|c| c.key() == k)));
        }
        if vis.none_allowed() {
            return Ok((Vec::new(), None));
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let (t, u) = cursor.map_or_else(|| ("infinity".to_string(), String::new()), |k| (k.at.to_rfc3339_opts(SecondsFormat::Micros, true), k.uri.clone()));
        let rows: Vec<RecRow> = sqlx::query_as(&format!(
            "SELECT {COLUMNS} FROM private_space_records r WHERE r.checked = $6 AND {} \
               AND (COALESCE(r.created_at, r.cid_at), r.uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
             ORDER BY COALESCE(r.created_at, r.cid_at) DESC, r.uri COLLATE \"C\" DESC LIMIT $4",
            restricted("r.", "$1", "$5", "$7")
        ))
        .bind(&vis.spaces)
        .bind(t)
        .bind(u)
        .bind(i64::from(limit))
        .bind(&vis.pair_s)
        .bind(word)
        .bind(&vis.pair_r)
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        let next = if full { rows.last().map(|r| Keyset { at: r.created_at.unwrap_or(r.cid_at), uri: r.uri.clone() }) } else { None };
        Ok((rows, next))
    }

    /// Of `rows`, those the viewer may see, with their space and record.
    async fn admitted(&self, viewer: &str, rows: Vec<RecRow>) -> Result<Vec<(RecRow, Arc<Held>, SpaceRecordUri, Record)>, sqlx::Error> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let items: Vec<(String, String)> = rows.iter().map(|r| (r.uri.clone(), r.repo.clone())).collect();
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for r in rows {
            if self.admit(viewer, &r.post_row(), &ctx, now).is_none() || gate.get(&r.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let Some(held) = self.held(r.space_id) else { continue };
            let Some((uri, rec)) = Self::record_of(&r) else { continue };
            out.push((r, held, uri, rec));
        }
        Ok(out)
    }

    /// The fields every view carries: URI, CID, space, audience, creator,
    /// community and `indexedAt`.
    fn base_view(r: &RecRow, held: &Held, handles: &HashMap<String, String>) -> Value {
        let mut v = json!({
            "uri": r.uri,
            "cid": r.cid,
            "space": held.space.to_string(),
            "audience": {"kind": audience_word(held)},
            "creator": {"did": r.repo, "handle": handles.get(&r.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
            "indexedAt": crate::hydration::ts(r.cid_at),
        });
        if let Some(c) = &held.state.community {
            v["community"] = json!({"app": c.app(), "key": c.key()});
        }
        v
    }

    /// `getVerifications`: the hidden verifications the viewer may see, by
    /// `subject` when given. Each is a vouch from its creator to the
    /// space's audience, served as stored.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn verifications(&self, viewer: &str, scope: Scope<'_>, subject: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let (rows, next) = self.audience_rows(viewer, "verification", scope, limit, cursor.as_ref()).await?;
        let rows: Vec<RecRow> = rows.into_iter().filter(|r| subject.is_none_or(|s| Self::record_of(r).is_some_and(|(_, rec)| matches!(rec, Record::Verification(v) if v.subject == s)))).collect();
        let shown = self.admitted(viewer, rows).await?;
        let handles = self.handles(&shown.iter().map(|(r, ..)| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut page = Page { items: Vec::new(), next };
        for (r, held, _, rec) in shown {
            let Record::Verification(v) = rec else { continue };
            let mut view = Self::base_view(&r, &held, &handles);
            view["subject"] = json!(v.subject);
            view["handle"] = json!(v.handle);
            view["displayName"] = json!(v.display_name);
            view["createdAt"] = json!(v.created_at);
            page.items.push(view);
        }
        Ok(page)
    }

    /// A generator view, when `generator_service_ok` passes for it.
    fn generator_view(r: &RecRow, held: &Held, g: &umbrae_lexicons::FeedGenerator, handles: &HashMap<String, String>) -> Option<Value> {
        if !umbrae::community::generator_service_ok(g, &held.state) {
            return None;
        }
        let mut view = Self::base_view(r, held, handles);
        view["service"] = json!(g.service);
        view["did"] = json!(g.service.split('#').next().unwrap_or_default());
        view["displayName"] = json!(g.display_name);
        if let Some(d) = &g.description {
            view["description"] = json!(d);
        }
        if let Some(a) = &g.avatar {
            view["avatar"] = blob_view(a);
        }
        if let Some(m) = &g.content_mode {
            view["contentMode"] = json!(m);
        }
        if !g.labels.is_empty() {
            view["labels"] = json!(g.labels);
        }
        view["createdAt"] = json!(g.created_at);
        Some(view)
    }

    /// `getFeedGenerators`: the hidden feed generators the viewer may see
    /// whose service may answer for them (`generator_service_ok`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed_generators(&self, viewer: &str, scope: Scope<'_>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let (rows, next) = self.audience_rows(viewer, "feed_generator", scope, limit, cursor.as_ref()).await?;
        let shown = self.admitted(viewer, rows).await?;
        let handles = self.handles(&shown.iter().map(|(r, ..)| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut page = Page { items: Vec::new(), next };
        for (r, held, _, rec) in shown {
            let Record::FeedGenerator(g) = rec else { continue };
            if let Some(v) = Self::generator_view(&r, &held, &g, &handles) {
                page.items.push(v);
            }
        }
        Ok(page)
    }

    /// The pack view: its fields, its list's URI and its feeds' URIs.
    fn pack_view(r: &RecRow, held: &Held, uri: &SpaceRecordUri, p: &umbrae_lexicons::Starterpack, handles: &HashMap<String, String>) -> Value {
        let mut view = Self::base_view(r, held, handles);
        view["name"] = json!(p.name);
        if let Some(d) = &p.description {
            view["description"] = json!(d);
        }
        if let Ok(list) = uri.space().record(uri.author(), LIST, &p.list) {
            view["list"] = json!(list.to_string());
        }
        let feeds: Vec<String> = p
            .feeds
            .iter()
            .map(|f| match &f.target {
                Target::Hidden(u) => u.to_string(),
                Target::Public(u) => u.to_string(),
            })
            .collect();
        view["feeds"] = json!(feeds);
        view["createdAt"] = json!(p.created_at);
        view
    }

    /// `getStarterPacks`: the hidden starter packs the viewer may see.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn starter_packs(&self, viewer: &str, scope: Scope<'_>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let (rows, next) = self.audience_rows(viewer, "starterpack", scope, limit, cursor.as_ref()).await?;
        let shown = self.admitted(viewer, rows).await?;
        let handles = self.handles(&shown.iter().map(|(r, ..)| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut page = Page { items: Vec::new(), next };
        for (r, held, uri, rec) in shown {
            let Record::Starterpack(p) = rec else { continue };
            page.items.push(Self::pack_view(&r, &held, &uri, &p, &handles));
        }
        Ok(page)
    }

    /// `getStarterPack`: one pack the viewer may see, with the accounts its
    /// list shows them (`starterpack_accounts`, at most
    /// [`MAX_PACK_ACCOUNTS`]); `accounts` is empty when the list shows
    /// none. `None` alike for missing and unseen.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn starter_pack(&self, viewer: &str, pack: &str) -> Result<Option<Value>, sqlx::Error> {
        let rows: Vec<RecRow> = sqlx::query_as(&format!("SELECT {COLUMNS} FROM private_space_records r WHERE r.checked = 'starterpack' AND r.uri = $1")).bind(pack).fetch_all(&self.pool).await?;
        let Some((r, held, uri, Record::Starterpack(p))) = self.admitted(viewer, rows).await?.pop() else { return Ok(None) };
        let handles = self.handles(std::slice::from_ref(&r.repo)).await?;
        let mut view = Self::pack_view(&r, &held, &uri, &p, &handles);
        let accounts = self.pack_accounts(viewer, &r, &held, &uri, &p).await?.unwrap_or_default();
        view["accounts"] = json!(accounts.into_iter().take(MAX_PACK_ACCOUNTS).collect::<Vec<_>>());
        Ok(Some(view))
    }

    /// The accounts a pack shows `viewer`, by `starterpack_accounts`. Each
    /// opter's own sight of the list is checked with its own `Ctx`.
    async fn pack_accounts(&self, viewer: &str, r: &RecRow, held: &Held, uri: &SpaceRecordUri, p: &umbrae_lexicons::Starterpack) -> Result<Option<Vec<String>>, sqlx::Error> {
        let Ok(list_uri) = uri.space().record(uri.author(), LIST, &p.list) else { return Ok(None) };
        let list_rows: Vec<RecRow> =
            sqlx::query_as(&format!("SELECT {COLUMNS} FROM private_space_records r WHERE r.space_id = $1 AND r.checked = 'list' AND r.uri = $2")).bind(r.space_id).bind(list_uri.to_string()).fetch_all(&self.pool).await?;
        let Some(Record::List(list)) = list_rows.first().and_then(Self::record_of).map(|(_, rec)| rec) else { return Ok(None) };
        let items: Vec<(String, Vec<u8>)> = sqlx::query_as("SELECT uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND checked = 'listitem' ORDER BY rkey COLLATE \"C\"")
            .bind(r.space_id)
            .bind(&r.repo)
            .bind(LISTITEM)
            .fetch_all(&self.pool)
            .await?;
        let entries: Vec<umbrae_lexicons::ListItem> = items
            .iter()
            .filter_map(|(u, v)| match umbrae_lexicons::validate_record(&SpaceRecordUri::parse(u).ok()?, &super::space_uri::decode_readable(v)?) {
                Ok(Some(Record::ListItem(i))) => Some(i),
                _ => None,
            })
            .collect();
        // Opt-outs: in the list's own space, or in a community, in any
        // space of the same community.
        let spaces: Vec<i64> = match &held.state.community {
            Some(c) => self.all_held().values().filter(|h| h.kind == Kind::Community && h.state.community.as_ref() == Some(c)).map(|h| h.id).collect(),
            None => vec![r.space_id],
        };
        let opt_rows: Vec<(String, Vec<u8>)> =
            sqlx::query_as("SELECT uri, value FROM private_space_records WHERE space_id = ANY($1) AND checked = 'list_opt_out' AND reply_parent = $2 ORDER BY uri LIMIT $3")
                .bind(&spaces)
                .bind(list_uri.to_string())
                .bind(MAX_OPT_OUTS)
                .fetch_all(&self.pool)
                .await?;
        let opt_outs: Vec<(SpaceRecordUri, umbrae_lexicons::ListOptOut)> = opt_rows
            .iter()
            .filter_map(|(u, v)| {
                let parsed = SpaceRecordUri::parse(u).ok()?;
                match umbrae_lexicons::validate_record(&parsed, &super::space_uri::decode_readable(v)?) {
                    Ok(Some(Record::ListOptOut(o))) => Some((parsed, o)),
                    _ => None,
                }
            })
            .collect();
        // Who may see the list: the viewer by its own snapshot, each opter
        // on the list by its own (a pair outside a snapshot is unknown,
        // which denies).
        let mut sight: HashMap<String, bool> = HashMap::new();
        let mut who: Vec<String> = vec![viewer.to_string()];
        who.extend(opt_outs.iter().map(|(u, _)| u.author().to_string()).filter(|a| entries.iter().any(|e| &e.subject == a)));
        who.sort_unstable();
        who.dedup();
        let now = Utc::now();
        for d in who {
            let ctx = Ctx::load(&self.pool, Some(&d), &[r.repo.clone(), held.space.authority().to_string()], false).await?;
            let state = self.seen_state(&d, held);
            let sees = (held.live(self.cfg.serve_stale_mins, now) || d == held.space.authority()) && can_view_record(Some(&d), &list_uri, &state, &ctx);
            sight.insert(d, sees);
        }
        Ok(umbrae::list::starterpack_accounts(
            Some(viewer),
            uri,
            p,
            &list_uri,
            &list,
            entries.iter(),
            opt_outs.iter().map(|(u, o)| (u, o)),
            |d: &str| sight.get(d).copied().unwrap_or(false),
        ))
    }

    /// `getListOptOuts`: the caller's own opt-outs it may still see,
    /// newest first.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn my_opt_outs(&self, viewer: &str, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let (rows, next) = self.audience_rows(viewer, "list_opt_out", Scope::default(), limit, cursor.as_ref()).await?;
        let mine: Vec<RecRow> = rows.into_iter().filter(|r| r.repo == viewer).collect();
        let shown = self.admitted(viewer, mine).await?;
        let mut page = Page { items: Vec::new(), next };
        for (r, held, _, rec) in shown {
            let Record::ListOptOut(o) = rec else { continue };
            let list = match &o.subject.target {
                Target::Hidden(u) => u.to_string(),
                Target::Public(u) => u.to_string(),
            };
            page.items.push(json!({"uri": r.uri, "cid": r.cid, "space": held.space.to_string(), "list": list, "createdAt": o.created_at}));
        }
        Ok(page)
    }

    /// `tools.umbrae.feed.getFeedSkeleton`: the posts of a generator naming
    /// Prism, for a viewer who may see it: its audience's hidden posts the
    /// viewer may see, newest first. `None` (`UnknownFeed`) alike for a
    /// generator missing, unseen, not passing `generator_service_ok`, or
    /// naming another service.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed_skeleton(&self, viewer: &str, feed: &str, limit: u32, cursor: Option<Keyset>) -> Result<Option<Page<Keyset>>, sqlx::Error> {
        let rows: Vec<RecRow> = sqlx::query_as(&format!("SELECT {COLUMNS} FROM private_space_records r WHERE r.checked = 'feed_generator' AND r.uri = $1")).bind(feed).fetch_all(&self.pool).await?;
        let Some((_, held, _, Record::FeedGenerator(g))) = self.admitted(viewer, rows).await?.pop() else { return Ok(None) };
        if g.service != self.own_ref() || !umbrae::community::generator_service_ok(&g, &held.state) {
            return Ok(None);
        }
        let page = match (held.kind, &held.state.community) {
            (Kind::Community, Some(c)) => self.feed_with(viewer, None, Some(c.key()), true, limit, cursor).await?,
            (Kind::Group | Kind::Everyone, _) => self.feed_with(viewer, Some(&held.space.to_string()), None, false, limit, cursor).await?,
            _ => return Ok(None),
        };
        let mut seen: Vec<String> = Vec::new();
        for item in &page.items {
            if let Some(u) = item.pointer("/post/uri").and_then(Value::as_str)
                && !seen.iter().any(|s| s == u)
            {
                seen.push(u.to_string());
            }
        }
        Ok(Some(Page { items: seen.into_iter().map(|u| json!({"post": u})).collect(), next: page.next }))
    }
}

