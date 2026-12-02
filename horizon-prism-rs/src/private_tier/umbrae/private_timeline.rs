//! `tools.umbrae.private.getTimeline` (Umbrae v0.10.10): a caller's private
//! Following timeline at this app, newest first.
//!
//! - **Who feeds it** (`umbrae::private::feeds`): the caller itself when it
//!   is private here, and each private account here that admits the caller
//!   now and that the caller follows, as an approved follower (`getAccess`'
//!   `following`) or with a public follow. Another rule admitting the caller
//!   isn't enough, and a hidden follow is never read. A feeding account
//!   must be active.
//! - **What:** the feeding accounts' posts (replies included) and reposts
//!   in any private space served here, each one `getRecords` would show the
//!   caller (`private_read` under its own space's rules) and not taken down.
//! - **Reposts:** a subject held here must be a post, not taken down and
//!   shown to the caller; a public subject is dropped only for a block
//!   either way with its author that Prism knows of; any other subject
//!   leaves the repost out.
//! - **Order:** `(sortAt, uri)` descending. `sortAt` is the earlier of the
//!   record's `createdAt` and Prism's first sighting of it
//!   (`umbrae::private::sort_at`), to the millisecond.
//! - **Extras:** an author the caller mutes through a subscribed list is
//!   left out, and so are a reply its root's threadgate gates for the
//!   caller and a quote the quoted post's postgate detaches, as
//!   `listInteractions` leaves them out.
//! - **Pages:** the cursor is a position only, the last item returned, and
//!   is given exactly when the page is full. Everything is decided again on
//!   every page.
//! - **Bounded:** at most [`MAX_FEEDS`] accounts are considered for one
//!   caller; who feeds is decided in one batch, and each read of rows is a
//!   fixed number of statements. A page reads rows again only while it
//!   isn't full and rows remain.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::private::PrivateRead;
use umbrae::{Tri, ViewContext};
use umbrae_core::uri::SpaceRecordUri;

use super::context::Ctx;
use super::private_accounts as pa;
use super::private_serve::Memo;
use super::{Held, Umbrae};

/// The accounts considered for one caller's timeline, at most: the caller's
/// own, then the accounts that approved it, then its public follows, each
/// group by DID.
pub(crate) const MAX_FEEDS: usize = 1000;
/// The rows one read takes, at most.
const MAX_READ: usize = 400;

/// SQL: a timestamp as Unix milliseconds, rounded down. Immutable, so the
/// index `private_space_records_pa_timeline` holds it.
pub(super) fn ms_sql(t: &str) -> String {
    format!("(floor(extract(epoch from ({t} - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint")
}

/// SQL: a row's place, the earlier of its `createdAt` and first sighting.
pub(super) fn sort_sql() -> String {
    ms_sql("LEAST(r.first_at, COALESCE(r.created_at, r.first_at))")
}

/// One post or repost by a feeding account.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Row {
    space_id: i64,
    repo: String,
    collection: String,
    uri: String,
    cid: String,
    value: Vec<u8>,
    /// Prism's first sighting, Unix milliseconds.
    seen_ms: i64,
    /// The row's place in the order, Unix milliseconds.
    sort_ms: i64,
}

/// A cursor's text for a place: `<sortAt ms>|<uri>`.
fn cursor_text(pos: &(i64, String)) -> String {
    format!("{}|{}", pos.0, pos.1)
}

/// The place a cursor names; `None` for one that doesn't read.
pub(crate) fn cursor_place(text: &str) -> Option<(i64, String)> {
    let (ms, uri) = text.split_once('|')?;
    Some((ms.parse().ok()?, uri.to_string())).filter(|(_, u)| !u.is_empty())
}

/// What a read of rows knows of its reposts' subjects: the held ones that
/// are posts, and the blocks between the caller and the public ones'
/// authors.
struct Subjects {
    posts: HashSet<String>,
    ctx: Ctx,
}

/// The references a served value makes: a post's reply root and parent and
/// its quote, a repost's subject.
fn references<'a>(collection: &str, value: &'a Value) -> Vec<&'a str> {
    let t = |p: &str| value.pointer(p).and_then(Value::as_str);
    match collection {
        pa::POST => [t("/reply/root/uri"), t("/reply/parent/uri"), pa::quoted(value)].into_iter().flatten().collect(),
        pa::REPOST => t("/subject/uri").into_iter().collect(),
        _ => Vec::new(),
    }
}

impl Umbrae {
    /// The accounts that feed `caller`'s timeline: the candidates from
    /// three reads (the approvals naming the caller, the followers spaces
    /// it is in, its public follows of accounts registered here), cut to
    /// [`MAX_FEEDS`], decided in one batch by `umbrae::private::feeds`,
    /// then kept while active and not muted by the caller.
    async fn timeline_feeds(&self, caller: &str, memo: &mut Memo) -> Result<Vec<String>, sqlx::Error> {
        let registered = self.private_owners.load_full();
        let approvals: Vec<(i64, String)> =
            sqlx::query_as("SELECT DISTINCT space_id, repo FROM private_space_records WHERE checked = 'pa_approval' AND reply_parent = $1 AND collection = $2")
                .bind(caller)
                .bind(pa::APPROVAL)
                .fetch_all(&self.pool)
                .await?;
        let mut followed: Vec<String> = approvals.into_iter().filter(|(id, repo)| self.held(*id).is_some_and(|h| pa::is_private_space(&h.space) && h.space.authority() == repo)).map(|(_, repo)| repo).collect();
        let owners: HashSet<&str> = registered.iter().map(String::as_str).collect();
        followed.extend(self.followers_members(&owners, caller).into_iter().filter(|(_, t)| *t == Tri::Yes).map(|(o, _)| o));
        followed.retain(|o| o != caller && registered.contains(o));
        followed.sort_unstable();
        followed.dedup();
        // Public follows only: a hidden follow feeds nothing.
        let sql = format!("SELECT a.did FROM private_umbrae_private_accounts a WHERE a.did <> $1 AND {}", crate::private_tier::schema::follow_edge("$1", "a.did"));
        let mut public: Vec<String> = sqlx::query_scalar::<_, String>(&sql).bind(caller).fetch_all(&self.pool).await?;
        public.retain(|o| registered.contains(o) && followed.binary_search(o).is_err());
        public.sort_unstable();
        let mut candidates: Vec<String> = registered.contains(caller).then(|| caller.to_string()).into_iter().chain(followed).chain(public).collect();
        candidates.truncate(MAX_FEEDS);
        let got = self.admits_many(caller, &candidates, true, memo).await?;
        candidates.retain(|c| got.get(c).is_some_and(|g| g.feeds));
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let active = self.active_many(&candidates).await?;
        let muted = super::lists::muted_by(&self.pool, caller).await?;
        candidates.retain(|c| active.get(c) == Some(&Tri::Yes) && (c == caller || !muted.contains(c)));
        Ok(candidates)
    }

    /// The posts and reposts by `authors` in any private space after `pos`:
    /// up to `n`, newest first by `(sortAt, uri)`. One statement, an index
    /// read per author.
    async fn timeline_rows(&self, authors: &[String], pos: Option<&(i64, String)>, n: usize) -> Result<Vec<Row>, sqlx::Error> {
        let sort = sort_sql();
        let after = if pos.is_some() { format!("AND ({sort}, r.uri COLLATE \"C\") < ($3, $4 COLLATE \"C\")") } else { String::new() };
        let sql = format!(
            "SELECT t.* FROM unnest($1::text[]) AS f (repo) \
             CROSS JOIN LATERAL (SELECT r.space_id, r.repo, r.collection, r.uri, r.cid, r.value, {seen} AS seen_ms, {sort} AS sort_ms FROM private_space_records r \
               WHERE r.repo = f.repo AND r.checked IN ('pa_post', 'pa_repost') {after} \
               ORDER BY {sort} DESC, r.uri COLLATE \"C\" DESC LIMIT $2) t \
             ORDER BY t.sort_ms DESC, t.uri COLLATE \"C\" DESC LIMIT $2",
            seen = ms_sql("r.first_at"),
        );
        let q = sqlx::query_as(&sql).bind(authors).bind(i64::try_from(n).unwrap_or(i64::MAX));
        match pos {
            Some((ms, uri)) => q.bind(ms).bind(uri).fetch_all(&self.pool).await,
            None => q.fetch_all(&self.pool).await,
        }
    }

    /// Read ahead, in one statement, whether each of `refs` is held and not
    /// taken down in its owner's served private space (`served`, by owner),
    /// as `held_row` answers one; remembered in `memo`. Returns the held
    /// ones that are posts.
    pub(super) async fn presence(&self, refs: &[SpaceRecordUri], served: &HashMap<String, Arc<Held>>, memo: &mut Memo) -> Result<HashSet<String>, sqlx::Error> {
        let uris: Vec<String> = refs.iter().map(ToString::to_string).collect();
        if uris.is_empty() {
            return Ok(HashSet::new());
        }
        let rows: Vec<(i64, String, String)> = sqlx::query_as("SELECT space_id, uri, checked FROM private_space_records WHERE uri = ANY($1) AND checked = ANY($2)")
            .bind(&uris)
            .bind(pa::WORDS.map(str::to_string).to_vec())
            .fetch_all(&self.pool)
            .await?;
        let mut posts = HashSet::new();
        for p in refs {
            let uri = p.to_string();
            let row = served.get(p.space().authority()).filter(|h| !h.state.is_taken_down(p)).and_then(|h| rows.iter().find(|r| r.0 == h.id && r.1 == uri));
            if row.is_some_and(|r| r.2 == "pa_post") {
                posts.insert(uri.clone());
            }
            memo.present.insert(uri, row.is_some());
        }
        Ok(posts)
    }

    /// Everything one read of rows needs beyond the rows, read ahead in a
    /// fixed number of statements: which referenced private records are
    /// held, their owners' rules for the caller, the threadgates and
    /// postgates the posts fall under, and the blocks between the caller
    /// and the reposts' subjects' authors.
    async fn timeline_ahead(&self, caller: &str, rows: &[(Row, Option<Value>)], served: &HashMap<String, Arc<Held>>, memo: &mut Memo) -> Result<Subjects, sqlx::Error> {
        let (mut roots, mut quotes, mut subjects, mut private) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (row, value) in rows {
            let Some(value) = value else { continue };
            for uri in references(&row.collection, value) {
                private.extend(pa::as_private(uri).filter(|p| served.contains_key(p.space().authority())));
            }
            if row.collection == pa::POST {
                roots.extend(value.pointer("/reply/root/uri").and_then(Value::as_str));
                quotes.extend(pa::quoted(value));
            } else {
                subjects.extend(value.pointer("/subject/uri").and_then(Value::as_str));
            }
        }
        let posts = self.presence(&private, served, memo).await?;
        // The rules of every space a row sits in or names, for the caller.
        let mut undecided: Vec<String> = private.iter().map(|p| p.space().authority()).chain(rows.iter().filter_map(|(r, _)| self.held(r.space_id)).filter_map(|h| served.get(h.space.authority())).map(|h| h.space.authority())).filter(|o| !memo.decided(o, caller)).map(str::to_string).collect();
        undecided.sort_unstable();
        undecided.dedup();
        if !undecided.is_empty() {
            self.admits_many(caller, &undecided, false, memo).await?;
        }
        self.gates_ahead(&roots, &quotes, served, memo).await?;
        let mut authors: Vec<String> = subjects.iter().filter(|s| s.starts_with("at://")).filter_map(|s| super::blocklists::uri_author(s)).filter(|a| a != caller).collect();
        authors.sort_unstable();
        authors.dedup();
        let ctx = self.ctx(Some(caller), &authors, false).await?;
        Ok(Subjects { posts, ctx })
    }

    /// Whether `caller` is shown the held record `uri` in `h`'s space, as
    /// `getRecords` decides it. The owner's own record shows exactly while
    /// the caller passes the owner's rules, which the page already decided;
    /// another account's goes through `private_read`.
    async fn timeline_shown(&self, h: &Held, uri: &SpaceRecordUri, caller: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let owner = h.space.authority();
        if uri.author() == owner {
            return self.admits(owner, caller, memo).await;
        }
        Ok(self.read_of(h, uri, caller, memo).await? == PrivateRead::Shown)
    }

    /// Whether a repost of `subject` stays in `caller`'s timeline: a subject
    /// held here must be a post, not taken down and shown to the caller; a
    /// public one goes only for a block either way with its author that
    /// Prism knows of; any other subject leaves the repost out.
    async fn subject_shown(&self, subject: &str, caller: &str, known: &Subjects, served: &HashMap<String, Arc<Held>>, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let private = pa::as_private(subject);
        if let Some(p) = &private
            && memo.present.get(&p.to_string()) == Some(&true)
            && let Some(h) = served.get(p.space().authority())
        {
            return Ok(known.posts.contains(&p.to_string()) && self.timeline_shown(h, p, caller, memo).await?);
        }
        if !subject.starts_with("at://") {
            return Ok(false);
        }
        let Some(author) = super::blocklists::uri_author(subject) else { return Ok(false) };
        Ok(author == caller || known.ctx.blocked(caller, &author) != Tri::Yes)
    }

    /// `getTimeline`: a page of `caller`'s timeline after the place `after`,
    /// as `{record, sortAt}` items newest first, and the next page's cursor,
    /// the last item's place, given exactly when the page holds `limit`
    /// items (see the module).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_timeline(&self, caller: &str, limit: u32, after: Option<(i64, String)>) -> Result<(Vec<Value>, Option<String>), sqlx::Error> {
        let mut memo = Memo::default();
        let authors = self.timeline_feeds(caller, &mut memo).await?;
        if authors.is_empty() {
            return Ok((Vec::new(), None));
        }
        let registered = self.private_owners.load_full();
        let served = self.private_held_many(&registered.iter().map(String::as_str).collect());
        let limit = limit as usize;
        let mut n = limit;
        let mut pos = after;
        let mut out = Vec::new();
        loop {
            let rows = self.timeline_rows(&authors, pos.as_ref(), n).await?;
            let more = rows.len() >= n;
            let rows: Vec<(Row, Option<Value>)> = rows
                .into_iter()
                .map(|r| {
                    let value = super::json::block_to_json_exact(&r.value);
                    (r, value)
                })
                .collect();
            let subjects = self.timeline_ahead(caller, &rows, &served, &mut memo).await?;
            for (row, value) in rows {
                pos = Some((row.sort_ms, row.uri.clone()));
                let (Some(value), Ok(uri)) = (value, SpaceRecordUri::parse(&row.uri)) else { continue };
                // Its space served here, the record not taken down and shown.
                let Some(h) = served.get(uri.space().authority()).filter(|h| h.id == row.space_id && !h.state.is_taken_down(&uri)) else { continue };
                if !self.timeline_shown(h, &uri, caller, &mut memo).await? {
                    continue;
                }
                if row.collection == pa::POST {
                    if self.reply_gated(&row.uri, &row.repo, &value, caller, &mut memo).await? {
                        continue;
                    }
                    if let Some(q) = pa::quoted(&value)
                        && self.quote_detached(&row.uri, &row.repo, q, caller, &mut memo).await?
                    {
                        continue;
                    }
                } else {
                    let Some(subject) = value.pointer("/subject/uri").and_then(Value::as_str) else { continue };
                    if !self.subject_shown(subject, caller, &subjects, &served, &mut memo).await? {
                        continue;
                    }
                }
                let created = value.get("createdAt").and_then(Value::as_str).unwrap_or_default();
                let sort_at = umbrae::private::datetime_ms(umbrae::private::sort_at(created, row.seen_ms));
                let Some(item) = self.item_value(&row.uri, &row.cid, &row.repo, &row.collection, value, caller, &mut memo).await? else { continue };
                out.push(json!({"record": item, "sortAt": sort_at}));
                if out.len() >= limit {
                    return Ok((out, pos.as_ref().map(cursor_text)));
                }
            }
            if !more {
                return Ok((out, None));
            }
            n = (n * 2).min(MAX_READ.max(limit));
        }
    }
}
