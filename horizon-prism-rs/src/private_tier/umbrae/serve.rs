//! Serving hidden posts to members (design §11): who sees what is decided
//! by `umbrae::access` from the synced state and the viewer's context.
//!
//! - A space whose last successful sync is older than `serve_stale_mins`
//!   is served to its authority only.
//! - Lists omit what the viewer cannot see; a single fetch answers not
//!   found, the same as for a missing record.
//! - The moderation gate applies on top, by each post's parsed author
//!   ([`crate::moderation::gate_hidden`]): taken down or an inactive author
//!   hides; `!hide` collapses (omitted from lists, kept on a direct fetch).
//! - The content read takes an [`Admitted`] witness, built only after
//!   `can_view_record` holds.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use umbrae::access::{can_view_bookmark, can_view_record, can_view_space, can_write, visible_members};
use umbrae_core::uri::SpaceRecordUri;

use super::context::Ctx;
use super::{Held, Kind, Umbrae};
use crate::hydration::ts;
use crate::moderation::Gate;

/// A feed page's size at most, and by default.
pub(crate) const MAX_LIMIT: u32 = 100;
pub(crate) const DEFAULT_LIMIT: u32 = 30;
/// Refills when filtering empties a page.
const REFILLS: usize = 3;

/// Proof that the viewer may see one record: built only by
/// [`Umbrae::admit`].
pub(in crate::private_tier) struct Admitted {
    space_id: i64,
    uri: String,
}

/// One stored post.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct PostRow {
    pub space_id: i64,
    pub repo: String,
    pub uri: String,
    pub cid: String,
    pub created_at: Option<DateTime<Utc>>,
    pub cid_at: DateTime<Utc>,
}

const POST_COLUMNS: &str = "space_id, repo, uri, cid, created_at, cid_at";

/// A feed cursor: base64url of `<created_at µs>:<uri>`.
pub(crate) fn encode_cursor(at: DateTime<Utc>, uri: &str) -> String {
    URL_SAFE_NO_PAD.encode(format!("{}:{uri}", at.timestamp_micros()))
}

pub(crate) fn decode_cursor(text: &str) -> Option<(DateTime<Utc>, String)> {
    let bytes = URL_SAFE_NO_PAD.decode(text).ok()?;
    let text = String::from_utf8(bytes).ok()?;
    let (micros, uri) = text.split_once(':')?;
    let at = DateTime::from_timestamp_micros(micros.parse().ok()?)?;
    SpaceRecordUri::parse(uri).ok()?;
    Some((at, uri.to_string()))
}

impl Umbrae {
    /// Whether `viewer` may see `held` now: a hidden-post space, live (or
    /// the viewer is its authority), and `can_view_space`.
    pub(crate) fn may_see(&self, viewer: &str, held: &Held, ctx: &Ctx, now: DateTime<Utc>) -> bool {
        held.kind != Kind::Labeler && (held.live(self.cfg.serve_stale_mins, now) || viewer == held.space.authority()) && can_view_space(Some(viewer), &held.state, ctx)
    }

    /// The witness for one record, when the viewer may see it.
    pub(in crate::private_tier) fn admit(&self, viewer: &str, row: &PostRow, ctx: &Ctx, now: DateTime<Utc>) -> Option<Admitted> {
        let held = self.held(row.space_id)?;
        let uri = SpaceRecordUri::parse(&row.uri).ok()?;
        (self.may_see(viewer, &held, ctx, now) && can_view_record(Some(viewer), &uri, &held.state, ctx)).then(|| Admitted { space_id: row.space_id, uri: row.uri.clone() })
    }

    /// A hidden post's value as JSON: the one content read, given a witness.
    pub(in crate::private_tier) async fn value(&self, admitted: &Admitted) -> Result<Option<Value>, sqlx::Error> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = 'post'")
            .bind(admitted.space_id)
            .bind(&admitted.uri)
            .fetch_optional(&self.pool)
            .await?;
        Ok(bytes.and_then(|b| super::json::block_to_json(&b)))
    }

    /// The spaces whose posts `viewer` may read now.
    pub(crate) fn candidate_spaces(&self, viewer: &str, readable: &HashSet<i64>) -> Vec<Arc<Held>> {
        self.all_held().values().filter(|h| h.kind != Kind::Labeler && (h.space.authority() == viewer || readable.contains(&h.id))).cloned().collect()
    }

    /// The spaces the viewer is a reading member of, by the synced lists.
    pub(crate) async fn member_of(&self, viewer: &str) -> Result<HashSet<i64>, sqlx::Error> {
        Ok(sqlx::query_scalar::<_, i64>("SELECT space_id FROM private_space_members WHERE did = $1 AND can_read").bind(viewer).fetch_all(&self.pool).await?.into_iter().collect())
    }

    /// `getSpaces`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn spaces_view(&self, viewer: &str) -> Result<Value, sqlx::Error> {
        let readable = self.member_of(viewer).await?;
        let spaces = self.candidate_spaces(viewer, &readable);
        let mut dids: Vec<String> = spaces.iter().map(|h| h.space.authority().to_string()).collect();
        for h in &spaces {
            dids.extend(h.state.members.iter().map(|(d, _)| d.to_string()));
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut out = Vec::new();
        for h in spaces.iter().filter(|h| self.may_see(viewer, h, &ctx, now)) {
            let name: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'group'")
                .bind(h.id)
                .bind(h.space.authority())
                .fetch_optional(&self.pool)
                .await?;
            let group = name.and_then(|b| super::json::block_to_json(&b));
            let members: Vec<Value> = visible_members(Some(viewer), &h.state, &ctx)
                .map(|m| m.iter().map(|(did, a)| json!({"did": did, "read": a.read, "write": a.write})).collect())
                .unwrap_or_default();
            let mut v = json!({"uri": h.space.to_string(), "kind": h.kind.word(), "author": h.space.authority(), "members": members, "canWrite": can_write(viewer, &h.state, &ctx)});
            if let Some(g) = group {
                v["name"] = g["name"].clone();
                if let Some(d) = g.get("description") {
                    v["description"] = d.clone();
                }
            }
            out.push(v);
        }
        out.sort_by(|a, b| a["uri"].as_str().cmp(&b["uri"].as_str()));
        Ok(json!({"spaces": out}))
    }

    /// The views of `rows` the viewer may see, in order; `lists` omits a
    /// collapsed post, a direct fetch keeps it.
    pub(crate) async fn views(&self, viewer: &str, rows: Vec<PostRow>, lists: bool) -> Result<Vec<Value>, sqlx::Error> {
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        for r in &rows {
            if let Some(h) = self.held(r.space_id) {
                dids.push(h.space.authority().to_string());
            }
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let admitted: Vec<(PostRow, Admitted)> = rows.into_iter().filter_map(|r| self.admit(viewer, &r, &ctx, now).map(|a| (r, a))).collect();
        let items: Vec<(String, String)> = admitted.iter().map(|(r, _)| (r.uri.clone(), r.repo.clone())).collect();
        let gates = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let uris: Vec<String> = admitted.iter().map(|(r, _)| r.uri.clone()).collect();
        let likes = self.likes(viewer, &uris, now).await?;
        let handles = self.handles(&admitted.iter().map(|(r, _)| r.repo.clone()).collect::<Vec<_>>()).await?;
        let labels = self.hidden_post_labels(Some(viewer), &uris, &ctx).await?;
        let mut out = Vec::new();
        for (row, adm) in admitted {
            match gates.get(&row.uri).copied().unwrap_or(Gate::Visible) {
                Gate::Hidden(_) => continue,
                Gate::Collapsed if lists => continue,
                _ => {}
            }
            let post_labels = labels.get(&row.uri).cloned().unwrap_or_default();
            // A moderation labeler's !hide the viewer sees: omitted from lists.
            if lists && post_labels.iter().any(|l| l["val"] == "!hide") {
                continue;
            }
            let Some(record) = self.value(&adm).await? else { continue };
            let (count, mine) = likes.get(&row.uri).cloned().unwrap_or_default();
            let mut viewer_state = json!({});
            if let Some(m) = mine {
                viewer_state["like"] = json!(m);
            }
            let space = self.held(row.space_id).map(|h| h.space.to_string()).unwrap_or_default();
            out.push(json!({
                "uri": row.uri,
                "cid": row.cid,
                "author": {"did": row.repo, "handle": handles.get(&row.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                "record": record,
                "indexedAt": ts(row.cid_at),
                "likeCount": count,
                "viewer": viewer_state,
                "labels": post_labels,
                "space": space,
            }));
        }
        Ok(out)
    }

    /// Stored handles of `dids`.
    async fn handles(&self, dids: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
        let rows: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT d.did, a.handle FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(dids).fetch_all(&self.pool).await?;
        Ok(rows.into_iter().filter_map(|(d, h)| Some((d, h?))).collect())
    }

    /// Per post: how many likes the viewer may see, and the viewer's own.
    async fn likes(&self, viewer: &str, uris: &[String], now: DateTime<Utc>) -> Result<HashMap<String, (i64, Option<String>)>, sqlx::Error> {
        let rows: Vec<(i64, String, String, String)> =
            sqlx::query_as("SELECT space_id, repo, uri, reply_parent FROM private_space_records WHERE checked = 'like' AND reply_parent = ANY($1)").bind(uris).fetch_all(&self.pool).await?;
        let mut dids: Vec<String> = rows.iter().map(|r| r.1.clone()).collect();
        for (space_id, ..) in &rows {
            if let Some(h) = self.held(*space_id) {
                dids.push(h.space.authority().to_string());
            }
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let mut out: HashMap<String, (i64, Option<String>)> = HashMap::new();
        for (space_id, repo, uri, subject) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Ok(u) = SpaceRecordUri::parse(&uri) else { continue };
            if !(self.may_see(viewer, &held, &ctx, now) && can_view_record(Some(viewer), &u, &held.state, &ctx)) {
                continue;
            }
            let e = out.entry(subject).or_default();
            e.0 += 1;
            if repo == viewer {
                e.1 = Some(uri);
            }
        }
        Ok(out)
    }

    /// `getFeed`: one space's posts, or every space the viewer can see.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed(&self, viewer: &str, space: Option<&str>, limit: u32, cursor: Option<(DateTime<Utc>, String)>) -> Result<Value, sqlx::Error> {
        let readable = self.member_of(viewer).await?;
        let spaces: Vec<i64> = self
            .candidate_spaces(viewer, &readable)
            .into_iter()
            .filter(|h| space.is_none_or(|s| h.space.to_string() == s))
            .map(|h| h.id)
            .collect();
        let limit = limit.clamp(1, MAX_LIMIT);
        let mut at = cursor;
        let mut posts = Vec::new();
        let mut next = None;
        for _ in 0..=REFILLS {
            let (t, u) = at.clone().map_or_else(|| ("infinity".to_string(), String::new()), |(t, u)| (t.to_rfc3339_opts(SecondsFormat::Micros, true), u));
            let rows: Vec<PostRow> = sqlx::query_as(&format!(
                "SELECT {POST_COLUMNS} FROM private_space_records WHERE checked = 'post' AND space_id = ANY($1) \
                   AND (created_at, uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
                 ORDER BY created_at DESC, uri COLLATE \"C\" DESC LIMIT $4"
            ))
            .bind(&spaces)
            .bind(t)
            .bind(u)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
            let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
            let last = rows.last().and_then(|r| Some((r.created_at?, r.uri.clone())));
            let views = self.views(viewer, rows, true).await?;
            posts.extend(views);
            next = if full { last.clone() } else { None };
            if !posts.is_empty() || !full {
                break;
            }
            at = last;
        }
        let mut body = json!({"feed": posts});
        if let Some((t, u)) = next {
            body["cursor"] = json!(encode_cursor(t, &u));
        }
        Ok(body)
    }

    /// The stored posts of `uris`.
    pub(crate) async fn post_rows(&self, uris: &[String]) -> Result<Vec<PostRow>, sqlx::Error> {
        sqlx::query_as(&format!("SELECT {POST_COLUMNS} FROM private_space_records WHERE checked = 'post' AND uri = ANY($1)")).bind(uris).fetch_all(&self.pool).await
    }

    /// `getPosts`: in the order asked, omitting what the viewer cannot see.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn posts(&self, viewer: &str, uris: &[String]) -> Result<Value, sqlx::Error> {
        let rows = self.post_rows(uris).await?;
        let views = self.views(viewer, rows, false).await?;
        let mut by: HashMap<String, Value> = views.into_iter().filter_map(|v| Some((v["uri"].as_str()?.to_string(), v))).collect();
        let posts: Vec<Value> = uris.iter().filter_map(|u| by.remove(u)).collect();
        Ok(json!({"posts": posts}))
    }

    /// `getPostThread`: the post, its parents in its space up to `height`,
    /// and its replies to `depth`. A node the viewer cannot see is the same
    /// `notFound` node as a missing one. `None` when the anchor is not
    /// visible. A public parent is returned by URI, for the caller to
    /// hydrate through the public views.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn thread(&self, viewer: &str, uri: &str, depth: u32, height: u32) -> Result<Option<(Value, Option<String>)>, sqlx::Error> {
        let one = |u: &str| vec![u.to_string()];
        let Some(anchor) = self.views(viewer, self.post_rows(&one(uri)).await?, false).await?.pop() else {
            return Ok(None);
        };
        let not_found = |u: &str| json!({"$type": "app.nearhorizon.umbrae.defs#notFoundPost", "uri": u, "notFound": true});
        let mut node = json!({"$type": "app.nearhorizon.umbrae.defs#threadViewPost", "post": anchor});
        // Parents, within the space.
        let mut public_parent = None;
        let mut chain = Vec::new();
        let mut cursor = parent_of(&node["post"]["record"]);
        for _ in 0..height {
            let Some(p) = cursor.take() else { break };
            if !umbrae_core::uri::is_space_uri(&p) {
                public_parent = Some(p);
                break;
            }
            match self.views(viewer, self.post_rows(&one(&p)).await?, false).await?.pop() {
                Some(v) => {
                    cursor = parent_of(&v["record"]);
                    chain.push(json!({"$type": "app.nearhorizon.umbrae.defs#threadViewPost", "post": v}));
                }
                None => {
                    chain.push(not_found(&p));
                    break;
                }
            }
        }
        let mut parent: Option<Value> = None;
        for p in chain.into_iter().rev() {
            let mut p = p;
            if let Some(prev) = parent.take() {
                p["parent"] = prev;
            }
            parent = Some(p);
        }
        if let Some(p) = parent {
            node["parent"] = p;
        }
        node["replies"] = Value::Array(self.replies(viewer, uri, depth).await?);
        Ok(Some((node, public_parent)))
    }

    /// Replies to `uri` the viewer may see, to `depth`.
    async fn replies(&self, viewer: &str, uri: &str, depth: u32) -> Result<Vec<Value>, sqlx::Error> {
        if depth == 0 {
            return Ok(Vec::new());
        }
        let rows: Vec<PostRow> = sqlx::query_as(&format!(
            "SELECT {POST_COLUMNS} FROM private_space_records WHERE checked = 'post' AND reply_parent = $1 ORDER BY created_at, uri COLLATE \"C\" LIMIT 100"
        ))
        .bind(uri)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for v in self.views(viewer, rows, true).await? {
            let child = v["uri"].as_str().unwrap_or_default().to_string();
            let replies = Box::pin(self.replies(viewer, &child, depth - 1)).await?;
            out.push(json!({"$type": "app.nearhorizon.umbrae.defs#threadViewPost", "post": v, "replies": replies}));
        }
        Ok(out)
    }
}

/// One stored bookmark.
#[derive(Debug, Clone, sqlx::FromRow)]
struct BookmarkRow {
    rkey: String,
    uri: String,
    value: Vec<u8>,
}

impl Umbrae {
    /// The held hidden-post space at `uri`, when held.
    fn held_space(&self, uri: &str) -> Option<Arc<Held>> {
        self.all_held().values().find(|h| h.kind != Kind::Labeler && h.space.to_string() == uri).cloned()
    }

    /// `getBookmarks`: the viewer's own only-me space's bookmarks,
    /// newest first by rkey, each kept only while `can_view_bookmark`
    /// holds with its subject's held space state and the subject is the
    /// same post view `getPosts` gives. The cursor is the last rkey read.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn bookmarks(&self, viewer: &str, limit: u32, cursor: Option<String>) -> Result<Value, sqlx::Error> {
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(json!({"bookmarks": []})) };
        let Some(own) = self.held_space(&only_me.to_string()).filter(|h| h.kind == Kind::OnlyMe) else {
            return Ok(json!({"bookmarks": []}));
        };
        let limit = limit.clamp(1, MAX_LIMIT);
        let mut after = cursor;
        let mut out = Vec::new();
        let mut next = None;
        for _ in 0..=REFILLS {
            let rows: Vec<BookmarkRow> = sqlx::query_as(
                "SELECT rkey, uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'bookmark' \
                   AND ($3::text IS NULL OR rkey COLLATE \"C\" < $3 COLLATE \"C\") \
                 ORDER BY rkey COLLATE \"C\" DESC LIMIT $4",
            )
            .bind(own.id)
            .bind(viewer)
            .bind(after.as_deref())
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
            let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
            let last = rows.last().map(|r| r.rkey.clone());
            out.extend(self.bookmark_views(viewer, &own, rows).await?);
            next = if full { last.clone() } else { None };
            if !out.is_empty() || !full {
                break;
            }
            after = last;
        }
        let mut body = json!({"bookmarks": out});
        if let Some(c) = next {
            body["cursor"] = json!(c);
        }
        Ok(body)
    }

    /// The views of `rows` the viewer may see, in order.
    async fn bookmark_views(&self, viewer: &str, own: &Held, rows: Vec<BookmarkRow>) -> Result<Vec<Value>, sqlx::Error> {
        // Each bookmark parsed: its URI, its subject's URI and CID, createdAt.
        let mut parsed = Vec::new();
        for r in rows {
            let Ok(uri) = SpaceRecordUri::parse(&r.uri) else { continue };
            let Some(v) = super::json::block_to_json(&r.value) else { continue };
            let (Some(s_uri), Some(s_cid), Some(at)) = (v.pointer("/subject/uri").and_then(Value::as_str), v.pointer("/subject/cid").and_then(Value::as_str), v.get("createdAt").and_then(Value::as_str)) else {
                continue;
            };
            let Ok(subject) = SpaceRecordUri::parse(s_uri) else { continue };
            if subject.space().space_type() != umbrae::SPACE_TYPE || subject.collection() != umbrae_lexicons::POST {
                continue;
            }
            parsed.push((uri, subject, s_cid.to_string(), at.to_string()));
        }
        let mut dids: Vec<String> = vec![own.space.authority().to_string()];
        for (_, s, ..) in &parsed {
            dids.push(s.author().to_string());
            dids.push(s.space().authority().to_string());
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let kept: Vec<_> = parsed
            .into_iter()
            .filter(|(uri, subject, ..)| {
                // The subject's space state, from the held spaces; none, hidden.
                let held = self.held_space(&subject.space().to_string()).filter(|h| self.may_see(viewer, h, &ctx, now));
                self.may_see(viewer, own, &ctx, now) && can_view_bookmark(Some(viewer), uri, &own.state, subject, held.as_ref().map(|h| &h.state), &ctx)
            })
            .collect();
        // The posts, as getPosts gives them (held, not withheld, gated).
        let subjects: Vec<String> = kept.iter().map(|(_, s, ..)| s.to_string()).collect();
        let rows = self.post_rows(&subjects).await?;
        let posts: HashMap<String, Value> = self.views(viewer, rows, false).await?.into_iter().filter_map(|v| Some((v["uri"].as_str()?.to_string(), v))).collect();
        Ok(kept
            .into_iter()
            .filter_map(|(uri, subject, cid, at)| {
                let s = subject.to_string();
                let post = posts.get(&s).cloned()?;
                Some(json!({"uri": uri.to_string(), "createdAt": at, "subject": {"uri": s, "cid": cid}, "post": post}))
            })
            .collect())
    }
}

/// A post record's `reply.parent.uri`.
fn parent_of(record: &Value) -> Option<String> {
    record.pointer("/reply/parent/uri").and_then(Value::as_str).map(str::to_string)
}

impl Umbrae {
    /// For a member's `getBlob`: the post's space, its author and the
    /// blob's `mimeType`, when the viewer may see the post (and the gate
    /// passes it) and the post references the blob.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn member_blob(&self, viewer: &str, uri: &str, cid: &str) -> Result<Option<(i64, String, Option<String>)>, sqlx::Error> {
        let Some(row) = self.post_rows(&[uri.to_string()]).await?.pop() else { return Ok(None) };
        let mut dids = vec![row.repo.clone()];
        if let Some(h) = self.held(row.space_id) {
            dids.push(h.space.authority().to_string());
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let Some(admitted) = self.admit(viewer, &row, &ctx, Utc::now()) else { return Ok(None) };
        let gate = crate::moderation::gate_hidden(&self.pool, &[(row.uri.clone(), row.repo.clone())]).await?;
        if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
            return Ok(None);
        }
        Ok(self.referenced_blob(&admitted, cid).await?.map(|mime| (row.space_id, row.repo, mime)))
    }

    /// The `mimeType` of blob `cid` when the admitted post references it.
    pub(in crate::private_tier) async fn referenced_blob(&self, admitted: &Admitted, cid: &str) -> Result<Option<Option<String>>, sqlx::Error> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = 'post'")
            .bind(admitted.space_id)
            .bind(&admitted.uri)
            .fetch_optional(&self.pool)
            .await?;
        let Some(value) = bytes.and_then(|b| umbrae_core::drisl::decode(&b).ok()) else { return Ok(None) };
        Ok(super::json::blob_refs(&value).into_iter().find(|(c, _)| c == cid).map(|(_, m)| m))
    }
}
