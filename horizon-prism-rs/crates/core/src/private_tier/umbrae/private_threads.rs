//! A private account's threads at its serving app (umbrae-private-accounts
//! v1): the owner's native threadgates and postgates in its
//! private space, enforced when serving, and the old public replies, quotes,
//! likes and reposts of its records, read from the public index.
//!
//! - **Threadgates** are read on a thread's root, the owner's post, and only
//!   the owner's count (`validate_private_record`). A reply is gated for a
//!   viewer when `hiddenReplies` names it, or the gate has `allow` and no
//!   rule admits its author; the owner's and the viewer's own replies never
//!   are. A malformed gate held `invalid` admits nobody (as `allow: []`), and
//!   so does a rule this build doesn't know. `checkAccess` never reads them:
//!   a write is decided by the rules alone.
//! - **Postgates** detach a quote they name, or any quote by another account
//!   when `#disableRule` is set, for everyone but the quote's author. A
//!   malformed one disables quoting.
//! - **Public interactions** are the stored public posts replying to or
//!   quoting a record's public alias, and the public likes and reposts of it.
//!   A like's or repost's value is rebuilt from its row, so its `cid` is the
//!   rebuilt value's.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::Value;
use umbrae_core::drisl;
use umbrae_core::uri::SpaceRecordUri;

use super::{Held, Umbrae};
use super::private_accounts as pa;
use super::private_serve::Memo;
use crate::hydration::ts;

const THREADGATE: &str = umbrae_lexicons::BSKY_THREADGATE;
const POSTGATE: &str = umbrae_lexicons::BSKY_POSTGATE;
const MENTION_RULE: &str = "app.bsky.feed.threadgate#mentionRule";
const FOLLOWER_RULE: &str = "app.bsky.feed.threadgate#followerRule";
const FOLLOWING_RULE: &str = "app.bsky.feed.threadgate#followingRule";
const LIST_RULE: &str = "app.bsky.feed.threadgate#listRule";
const DISABLE_RULE: &str = "app.bsky.feed.postgate#disableRule";
const MENTION_FEATURE: &str = "app.bsky.richtext.facet#mention";

/// The owner's threadgate on one of its root posts, as read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PaGate {
    /// The root's author, the private account.
    pub owner: String,
    /// `allow` is given: only its rules admit.
    pub has_allow: bool,
    pub mention: bool,
    pub follower: bool,
    pub following: bool,
    /// The `listRule` lists, as given.
    pub lists: Vec<String>,
    /// `hiddenReplies`, as given.
    pub hidden: Vec<String>,
    /// The accounts the root post mentions.
    pub mentions: HashSet<String>,
}

/// A post's postgate, as read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PaPostgate {
    /// The gated post's author.
    pub author: String,
    /// `#disableRule`: quoting is off.
    pub disabled: bool,
    pub detached: Vec<String>,
}

/// Strings of an array field.
fn strings(v: &Value, field: &str) -> Vec<String> {
    v.get(field).and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default()
}

/// A threadgate value's rules for `owner`'s thread; `None` (malformed or
/// unreadable) admits nobody.
pub(crate) fn threadgate_of(owner: &str, value: Option<&Value>) -> PaGate {
    let closed = PaGate { owner: owner.to_string(), has_allow: true, ..PaGate::default() };
    let Some(v) = value.filter(|v| v.is_object()) else { return closed };
    let mut g = PaGate { owner: owner.to_string(), hidden: strings(v, "hiddenReplies"), ..PaGate::default() };
    match v.get("allow") {
        None | Some(Value::Null) => {}
        Some(Value::Array(rules)) => {
            g.has_allow = true;
            for rule in rules {
                match rule.get("$type").and_then(Value::as_str) {
                    Some(MENTION_RULE) => g.mention = true,
                    Some(FOLLOWER_RULE) => g.follower = true,
                    Some(FOLLOWING_RULE) => g.following = true,
                    Some(LIST_RULE) => g.lists.extend(rule.get("list").and_then(Value::as_str).map(str::to_string)),
                    // A rule added later grants nothing.
                    _ => {}
                }
            }
        }
        Some(_) => return closed,
    }
    g
}

/// A postgate value for `author`'s post; `None` (malformed or unreadable)
/// disables quoting.
pub(crate) fn postgate_of(author: &str, value: Option<&Value>) -> PaPostgate {
    let Some(v) = value.filter(|v| v.is_object()) else { return PaPostgate { author: author.to_string(), disabled: true, detached: Vec::new() } };
    let disabled = v.get("embeddingRules").and_then(Value::as_array).is_some_and(|r| r.iter().any(|x| x.get("$type").and_then(Value::as_str) == Some(DISABLE_RULE)));
    PaPostgate { author: author.to_string(), disabled, detached: strings(v, "detachedEmbeddingUris") }
}

/// The gate on a root post's thread, from the root's stored row (its
/// `reply_root` and value) and the gate's (`checked` and value): none for a
/// root that is itself a reply, or with no gate row.
fn threadgate_from(owner: &str, root: Option<(Option<String>, Vec<u8>)>, gate: Option<(String, Vec<u8>)>) -> Option<Arc<PaGate>> {
    if root.as_ref().is_some_and(|(r, _)| r.is_some()) {
        return None;
    }
    let (checked, value) = gate?;
    let value = if checked == "pa_threadgate" { super::json::block_to_json_exact(&value) } else { None };
    let mut g = threadgate_of(owner, value.as_ref());
    if g.mention {
        g.mentions = root.and_then(|(_, v)| super::json::block_to_json_exact(&v)).map(|v| mentions_of(&v)).unwrap_or_default();
    }
    Some(Arc::new(g))
}

/// A post's postgate from its stored row (`checked` and value).
fn postgate_from(author: &str, gate: Option<(String, Vec<u8>)>) -> Option<Arc<PaPostgate>> {
    let (checked, value) = gate?;
    let value = if checked == "pa_postgate" { super::json::block_to_json_exact(&value) } else { None };
    Some(Arc::new(postgate_of(author, value.as_ref())))
}

/// A stored row a gate is read from: space, repo, collection, rkey,
/// `checked`, `reply_root`, value.
type GateRow = (i64, String, String, String, String, Option<String>, Vec<u8>);

/// The accounts a post's facets mention.
fn mentions_of(post: &Value) -> HashSet<String> {
    let mut out = HashSet::new();
    for facet in post.get("facets").and_then(Value::as_array).into_iter().flatten() {
        for f in facet.get("features").and_then(Value::as_array).into_iter().flatten() {
            if f.get("$type").and_then(Value::as_str) == Some(MENTION_FEATURE)
                && let Some(d) = f.get("did").and_then(Value::as_str)
            {
                out.insert(d.to_string());
            }
        }
    }
    out
}

/// A JSON value of strings and objects as DRISL; `None` for anything else.
fn drisl_of(v: &Value) -> Option<drisl::Value> {
    Some(match v {
        Value::String(s) => drisl::Value::Text(s.clone()),
        Value::Object(m) => drisl::Value::Map(m.iter().map(|(k, x)| Some((k.clone(), drisl_of(x)?))).collect::<Option<_>>()?),
        _ => return None,
    })
}

/// The CID of a rebuilt record value.
fn rebuilt_cid(v: &Value) -> Option<String> {
    let bytes = drisl::encode(&drisl_of(v)?).ok()?;
    drisl::record_cid(&bytes).ok().map(|c| c.to_string())
}

/// One interaction to serve, in-boundary or public, at its place in the
/// merged order `(at, uri)` (newest first, URIs in byte order).
#[derive(Debug, Clone)]
pub(crate) struct Cand {
    pub at: DateTime<Utc>,
    pub uri: String,
    pub author: String,
    pub collection: &'static str,
    pub cid: String,
    /// `None` when the stored value doesn't read: skipped.
    pub value: Option<Value>,
    /// From the public index.
    pub public: bool,
}

impl Cand {
    pub(crate) fn pos(&self) -> (DateTime<Utc>, String) {
        (self.at, self.uri.clone())
    }
}

/// Newest first: `a` before `b` when it is later, or at the same time with
/// a greater URI in byte order.
pub(crate) fn order(a: &(DateTime<Utc>, String), b: &(DateTime<Utc>, String)) -> std::cmp::Ordering {
    b.0.cmp(&a.0).then_with(|| b.1.as_bytes().cmp(a.1.as_bytes()))
}

/// One page from one source: the rows, and the last row's place when the
/// page was full (more may follow it).
pub(crate) type Batch = (Vec<Cand>, Option<(DateTime<Utc>, String)>);

/// The stored row of a public post: URI, author, CID, record, creation time.
type PostRow =(String, String, Vec<u8>, Vec<u8>, DateTime<Utc>);

/// The stored row of a public like or repost: URI, author, subject, its
/// CID, creation time, `via` and its CID.
type SubjectRow =(String, String, Option<String>, Option<Vec<u8>>, DateTime<Utc>, Option<String>, Option<Vec<u8>>);

impl Umbrae {
    /// The owner's threadgate on the thread rooted at `root` (either form):
    /// held at the root's key in its served private space, applying only
    /// while the root isn't itself a reply. `None` for no gate.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn pa_threadgate(&self, root: &str, memo: &mut Memo) -> Result<Option<Arc<PaGate>>, sqlx::Error> {
        let Some(p) = pa::as_private(root) else { return Ok(None) };
        let key = p.to_string();
        if let Some(g) = memo.threadgates.get(&key) {
            return Ok(g.clone());
        }
        let owner = p.space().authority().to_string();
        let mut gate = None;
        if p.author() == owner
            && p.collection() == pa::POST
            && let Some(h) = self.private_held(&owner)
        {
            let root_row: Option<(Option<String>, Vec<u8>)> =
                sqlx::query_as("SELECT reply_root, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked = 'pa_post'")
                    .bind(h.id)
                    .bind(&owner)
                    .bind(pa::POST)
                    .bind(p.rkey())
                    .fetch_optional(&self.pool)
                    .await?;
            let is_reply = root_row.as_ref().is_some_and(|(r, _)| r.is_some());
            if !is_reply {
                let row: Option<(String, Vec<u8>)> = sqlx::query_as(
                    "SELECT checked, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked IN ('pa_threadgate', 'invalid')",
                )
                .bind(h.id)
                .bind(&owner)
                .bind(THREADGATE)
                .bind(p.rkey())
                .fetch_optional(&self.pool)
                .await?;
                gate = threadgate_from(&owner, root_row, row);
            }
        }
        memo.threadgates.insert(key, gate.clone());
        Ok(gate)
    }

    /// The postgate of the post `post` (either form), held at its key by its
    /// author in a served private space. `None` for no gate.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn pa_postgate(&self, post: &str, memo: &mut Memo) -> Result<Option<Arc<PaPostgate>>, sqlx::Error> {
        let Some(p) = pa::as_private(post) else { return Ok(None) };
        let key = p.to_string();
        if let Some(g) = memo.postgates.get(&key) {
            return Ok(g.clone());
        }
        let mut gate = None;
        if p.collection() == pa::POST
            && let Some(h) = self.private_held(p.space().authority())
        {
            let row: Option<(String, Vec<u8>)> = sqlx::query_as(
                "SELECT checked, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked IN ('pa_postgate', 'invalid')",
            )
            .bind(h.id)
            .bind(p.author())
            .bind(POSTGATE)
            .bind(p.rkey())
            .fetch_optional(&self.pool)
            .await?;
            gate = postgate_from(p.author(), row);
        }
        memo.postgates.insert(key, gate.clone());
        Ok(gate)
    }

    /// Read ahead the threadgates of `roots` and the postgates of `quoted`
    /// (either form) into `memo`, in one statement, as
    /// [`Self::pa_threadgate`] and [`Self::pa_postgate`] read one. `held` is
    /// the served private spaces by owner.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn gates_ahead(&self, roots: &[&str], quoted: &[&str], held: &HashMap<String, Arc<Held>>, memo: &mut Memo) -> Result<(), sqlx::Error> {
        let roots: Vec<SpaceRecordUri> = roots.iter().filter_map(|u| pa::as_private(u)).filter(|p| !memo.threadgates.contains_key(&p.to_string())).collect();
        let quoted: Vec<SpaceRecordUri> = quoted.iter().filter_map(|u| pa::as_private(u)).filter(|p| !memo.postgates.contains_key(&p.to_string())).collect();
        // The space a root's gate is read in, and a quoted post's.
        let rooted = |p: &SpaceRecordUri| held.get(p.space().authority()).filter(|_| p.author() == p.space().authority() && p.collection() == pa::POST).cloned();
        let gated = |p: &SpaceRecordUri| held.get(p.space().authority()).filter(|_| p.collection() == pa::POST).cloned();
        let mut keys: Vec<(i64, &str, &str, &str)> = Vec::new();
        for p in &roots {
            if let Some(h) = rooted(p) {
                keys.push((h.id, p.author(), pa::POST, p.rkey()));
                keys.push((h.id, p.author(), THREADGATE, p.rkey()));
            }
        }
        for p in &quoted {
            if let Some(h) = gated(p) {
                keys.push((h.id, p.author(), POSTGATE, p.rkey()));
            }
        }
        let rows: Vec<GateRow> = if keys.is_empty() {
            Vec::new()
        } else {
            sqlx::query_as(
                "SELECT space_id, repo, collection, rkey, checked, reply_root, value FROM private_space_records \
                 WHERE (space_id, repo, collection, rkey) IN (SELECT * FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[])) \
                   AND checked IN ('pa_post', 'pa_threadgate', 'pa_postgate', 'invalid')",
            )
            .bind(keys.iter().map(|k| k.0).collect::<Vec<i64>>())
            .bind(keys.iter().map(|k| k.1).collect::<Vec<&str>>())
            .bind(keys.iter().map(|k| k.2).collect::<Vec<&str>>())
            .bind(keys.iter().map(|k| k.3).collect::<Vec<&str>>())
            .fetch_all(&self.pool)
            .await?
        };
        let find = |id: i64, repo: &str, collection: &str, rkey: &str| rows.iter().find(|r| r.0 == id && r.1 == repo && r.2 == collection && r.3 == rkey);
        for p in &roots {
            let gate = rooted(p).and_then(|h| {
                let root = find(h.id, p.author(), pa::POST, p.rkey()).filter(|r| r.4 == "pa_post").map(|r| (r.5.clone(), r.6.clone()));
                let gate = find(h.id, p.author(), THREADGATE, p.rkey()).map(|r| (r.4.clone(), r.6.clone()));
                threadgate_from(p.author(), root, gate)
            });
            memo.threadgates.insert(p.to_string(), gate);
        }
        for p in &quoted {
            let gate = gated(p).and_then(|h| postgate_from(p.author(), find(h.id, p.author(), POSTGATE, p.rkey()).map(|r| (r.4.clone(), r.6.clone()))));
            memo.postgates.insert(p.to_string(), gate);
        }
        Ok(())
    }

    /// Whether gate `g` lets `r` reply: the owner always; with no `allow`,
    /// anyone; else only an account some rule admits. A list counts only
    /// when it is the owner's own.
    async fn gate_admits(&self, g: &PaGate, r: &str) -> Result<bool, sqlx::Error> {
        if r == g.owner || !g.has_allow {
            return Ok(true);
        }
        if g.mention && g.mentions.contains(r) {
            return Ok(true);
        }
        if g.follower || g.following {
            let (owner_follows, follows_owner) = self.follows_between(&g.owner, r).await?;
            if (g.following && owner_follows) || (g.follower && follows_owner) {
                return Ok(true);
            }
        }
        let own = format!("at://{}/app.bsky.graph.list/", g.owner);
        for list in g.lists.iter().filter(|l| l.starts_with(&own)) {
            if crate::db::lists::on_list(&self.pool, list, r).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the reply `uri` by `repo` (its value `value`) is gated for
    /// `viewer` by its root's threadgate: hidden by it, or not admitted by
    /// its `allow`. Never the owner's or the viewer's own.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn reply_gated(&self, uri: &str, repo: &str, value: &Value, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(root) = value.pointer("/reply/root/uri").and_then(Value::as_str) else { return Ok(false) };
        let Some(g) = self.pa_threadgate(root, memo).await? else { return Ok(false) };
        if repo == g.owner || repo == viewer {
            return Ok(false);
        }
        if g.hidden.iter().any(|h| h == uri) {
            return Ok(true);
        }
        Ok(g.has_allow && !self.gate_admits(&g, repo).await?)
    }

    /// Whether the quote `uri` by `repo` of `target` (either form) is
    /// detached for `viewer` by the quoted post's postgate.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn quote_detached(&self, uri: &str, repo: &str, target: &str, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(pg) = self.pa_postgate(target, memo).await? else { return Ok(false) };
        Ok(repo != viewer && (pg.detached.iter().any(|d| d == uri) || (pg.disabled && repo != pg.author)))
    }

    /// The stored public posts replying to or quoting the record keyed
    /// `key`, after `pos`: up to `n`, newest first by `(created_at, uri)`.
    /// Posts moderation hides are left out.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn public_posts(&self, key: (i32, i16, i64), pos: Option<&(DateTime<Utc>, String)>, n: usize) -> Result<Batch, sqlx::Error> {
        let uri = crate::db::posts::uri_sql("p");
        let (at, after) = pos.map_or((None, String::new()), |(a, k)| (Some(*a), k.clone()));
        let rows: Vec<PostRow> = sqlx::query_as(&format!(
            "SELECT {uri}, {}, p.cid, p.record, p.created_at FROM posts p \
             WHERE ((p.parent_author = $1 AND p.parent_rkey = $3 AND p.parent_coll = $2) OR (p.quote_author = $1 AND p.quote_rkey = $3 AND p.quote_coll = $2)) \
               AND p.created_at <= COALESCE($4::timestamptz, 'infinity') \
               AND ($4::timestamptz IS NULL OR (p.created_at, {uri} COLLATE \"C\") < ($4, $5 COLLATE \"C\")) \
             ORDER BY p.created_at DESC, {uri} COLLATE \"C\" DESC LIMIT $6",
            crate::db::posts::author_sql("p"),
        ))
        .bind(key.0)
        .bind(key.1)
        .bind(key.2)
        .bind(at)
        .bind(&after)
        .bind(i64::try_from(n).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() >= n;
        let last = rows.last().filter(|_| full).map(|(u, _, _, _, t)| (*t, u.clone()));
        let items: Vec<(String, String)> = rows.iter().map(|(u, a, ..)| (u.clone(), a.clone())).collect();
        let moderated = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for (uri, author, cid, record, at) in rows {
            if moderated.get(&uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let value = crate::db::records::decode_value(&self.pool, &record).await.ok();
            out.push(Cand { at, uri, author, collection: pa::POST, cid: crate::db::ids::cid_from_db(&cid), value, public: true });
        }
        Ok((out, last))
    }

    /// The stored public likes (`repost` false) or reposts of the record
    /// keyed `key`, after `pos`, as [`Umbrae::public_posts`], each value
    /// rebuilt from its row.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn public_marks(&self, repost: bool, key: (i32, i16, i64), pos: Option<&(DateTime<Utc>, String)>, n: usize) -> Result<Batch, sqlx::Error> {
        let (table, coll, collection) = if repost { ("reposts", crate::db::ids::COLL_REPOST, pa::REPOST) } else { ("likes", crate::db::ids::COLL_LIKE, pa::LIKE) };
        let uri = format!("at_uri(l.author, {coll}::smallint, l.rkey)");
        let (at, after) = pos.map_or((None, String::new()), |(a, k)| (Some(*a), k.clone()));
        let rows: Vec<SubjectRow> = sqlx::query_as(&format!(
            "SELECT {uri}, (SELECT d.did FROM dids d WHERE d.id = l.author), \
               ref_text(l.subj_author, l.subj_coll, l.subj_rkey, {coll}::smallint, l.author, l.rkey, 4::smallint), l.subj_cid, l.created_at, \
               ref_text(l.via_author, l.via_coll, l.via_rkey, {coll}::smallint, l.author, l.rkey, 5::smallint), l.via_cid \
             FROM {table} l WHERE l.subj_author = $1 AND l.subj_rkey = $3 AND l.subj_coll = $2 \
               AND l.created_at <= COALESCE($4::timestamptz, 'infinity') \
               AND ($4::timestamptz IS NULL OR (l.created_at, {uri} COLLATE \"C\") < ($4, $5 COLLATE \"C\")) \
             ORDER BY l.created_at DESC, {uri} COLLATE \"C\" DESC LIMIT $6"
        ))
        .bind(key.0)
        .bind(key.1)
        .bind(key.2)
        .bind(at)
        .bind(&after)
        .bind(i64::try_from(n).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() >= n;
        let last = rows.last().filter(|_| full).map(|r| (r.4, r.0.clone()));
        let items: Vec<(String, String)> = rows.iter().map(|r| (r.0.clone(), r.1.clone())).collect();
        let moderated = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let cid = |c: Option<Vec<u8>>| c.as_deref().map(crate::db::ids::cid_from_db).unwrap_or_default();
        let mut out = Vec::new();
        for (uri, author, subject, subject_cid, at, via, via_cid) in rows {
            if moderated.get(&uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let mut value = serde_json::json!({"$type": collection, "subject": {"uri": subject.unwrap_or_default(), "cid": cid(subject_cid)}, "createdAt": ts(at)});
            if let Some(via) = via {
                value["via"] = serde_json::json!({"uri": via, "cid": cid(via_cid)});
            }
            let Some(record_cid) = rebuilt_cid(&value) else { continue };
            out.push(Cand { at, uri, author, collection, cid: record_cid, value: Some(value), public: true });
        }
        Ok((out, last))
    }
}

/// The places of the rows each batch held, merged: what a page may take
/// safely before reading again. With a full batch, rows older than its last
/// may still be missing, so the floor is the newest such last row.
pub(crate) fn merge(batches: Vec<Batch>) -> (Vec<Cand>, Option<(DateTime<Utc>, String)>) {
    let mut floor: Option<(DateTime<Utc>, String)> = None;
    let mut all = Vec::new();
    for (rows, last) in batches {
        if let Some(l) = last
            && floor.as_ref().is_none_or(|f| order(&l, f) == std::cmp::Ordering::Less)
        {
            floor = Some(l);
        }
        all.extend(rows);
    }
    all.sort_by(|a, b| order(&a.pos(), &b.pos()));
    if let Some(f) = &floor {
        all.retain(|c| order(&c.pos(), f) != std::cmp::Ordering::Greater);
    }
    (all, floor)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const O: &str = "did:plc:oooooooooooooooooooooooo";

    /// The gate's rules as read: `allow` absent admits anyone, empty or
    /// malformed admits nobody, an unknown rule grants nothing; a postgate's
    /// disable rule and detached URIs.
    #[test]
    fn gates_read_their_rules() {
        let open = threadgate_of(O, Some(&json!({"$type": THREADGATE, "post": "x", "createdAt": "t"})));
        assert!(!open.has_allow);
        let none = threadgate_of(O, Some(&json!({"allow": []})));
        assert!(none.has_allow && !none.mention && none.lists.is_empty());
        assert_eq!(threadgate_of(O, None), PaGate { owner: O.into(), has_allow: true, ..PaGate::default() });
        assert!(threadgate_of(O, Some(&json!({"allow": "all"}))).has_allow);
        let g = threadgate_of(O, Some(&json!({"allow": [{"$type": MENTION_RULE}, {"$type": LIST_RULE, "list": "at://l"}, {"$type": "app.bsky.feed.threadgate#later"}], "hiddenReplies": ["at://h"]})));
        assert!(g.mention && !g.follower && !g.following && g.lists == ["at://l"] && g.hidden == ["at://h"]);
        let pg = postgate_of(O, Some(&json!({"embeddingRules": [{"$type": DISABLE_RULE}], "detachedEmbeddingUris": ["at://q"]})));
        assert!(pg.disabled && pg.detached == ["at://q"]);
        assert!(!postgate_of(O, Some(&json!({}))).disabled);
        assert!(postgate_of(O, None).disabled);
        let post = json!({"facets": [{"features": [{"$type": MENTION_FEATURE, "did": "did:plc:m"}, {"$type": "app.bsky.richtext.facet#tag", "tag": "x"}]}]});
        assert_eq!(mentions_of(&post), HashSet::from(["did:plc:m".to_string()]));
    }

    /// A rebuilt like's CID is its value's.
    #[test]
    fn a_rebuilt_value_has_its_cid() {
        let v = json!({"$type": "app.bsky.feed.like", "subject": {"uri": "at://a/b/c", "cid": "bafy"}, "createdAt": "2026-11-27T10:00:00.000Z"});
        let c = rebuilt_cid(&v).expect("cid");
        assert!(c.starts_with("bafyrei"), "{c}");
        assert_eq!(rebuilt_cid(&v), Some(c));
        assert_eq!(rebuilt_cid(&json!({"n": 1})), None);
    }

    /// Merging: newest first by time then URI bytes, cut at the newest last
    /// row of a full batch.
    #[test]
    fn merging_cuts_at_the_floor() {
        let t = |s: i64| DateTime::from_timestamp(s, 0).expect("t");
        let c = |s: i64, u: &str| Cand { at: t(s), uri: u.into(), author: String::new(), collection: pa::POST, cid: String::new(), value: None, public: false };
        let a = (vec![c(9, "a9"), c(5, "a5")], Some((t(5), "a5".to_string())));
        let b = (vec![c(8, "b8"), c(4, "b4"), c(1, "b1")], None);
        let (rows, floor) = merge(vec![a, b]);
        assert_eq!(rows.iter().map(|r| r.uri.as_str()).collect::<Vec<_>>(), ["a9", "b8", "a5"]);
        assert_eq!(floor, Some((t(5), "a5".to_string())));
        let (rows, floor) = merge(vec![(vec![c(3, "x"), c(3, "y")], None)]);
        assert_eq!(rows.iter().map(|r| r.uri.as_str()).collect::<Vec<_>>(), ["y", "x"]);
        assert!(floor.is_none());
    }
}
