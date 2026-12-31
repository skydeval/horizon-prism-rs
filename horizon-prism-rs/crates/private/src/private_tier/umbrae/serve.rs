//! Serving hidden posts to members (design §11): who sees what is decided
//! by `umbrae::access` from the synced state and the viewer's context.
//!
//! - A space whose last successful sync is older than `serve_stale_mins`
//!   is served to its authority only; once Prism's credential for it
//!   lapses, to nobody.
//! - Lists omit what the viewer cannot see; a single fetch answers not
//!   found, the same as for a missing record.
//! - The moderation gate applies on top, by each post's parsed author
//!   ([`crate::moderation::gate_hidden`]): taken down or an inactive author
//!   hides; `!hide` collapses (omitted from lists, kept on a direct fetch).
//! - The content read takes an [`Admitted`] witness, built only after
//!   `can_view_record` holds.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use umbrae::access::{can_view_bookmark, can_view_record, can_view_space, can_write, is_writer, visible_members};
use umbrae::{Tri, ViewContext};
use umbrae_core::uri::SpaceRecordUri;

use super::blocklists;
use super::context::Ctx;
use super::cursor::Keyset;
use super::gates;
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
    pub cid_at: DateTime<Utc>,
}

const POST_COLUMNS: &str = "space_id, repo, uri, cid, cid_at";

/// One stored post or repost of a feed: a repost's subject in
/// `reply_parent`.
#[derive(Debug, Clone, sqlx::FromRow)]
struct FeedRow {
    space_id: i64,
    repo: String,
    collection: String,
    uri: String,
    cid: String,
    created_at: Option<DateTime<Utc>>,
    first_at: DateTime<Utc>,
    cid_at: DateTime<Utc>,
    reply_parent: Option<String>,
}

impl FeedRow {
    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.space_id, repo: self.repo.clone(), uri: self.uri.clone(), cid: self.cid.clone(), cid_at: self.cid_at }
    }
}

/// What the views count per post, and the viewer's own.
#[derive(Debug, Clone, Default)]
struct Tally {
    likes: i64,
    like: Option<String>,
    reposts: i64,
    repost: Option<String>,
    quotes: i64,
}

/// `tools.umbrae.community.defs#unavailablePost`: no URI, author, text or
/// reason, so a removal looks like a deletion.
pub(crate) fn unavailable_post() -> Value {
    json!({"$type": umbrae_lexicons::UNAVAILABLE_POST})
}

/// `app.bsky.embed.record#viewNotFound`, the same for missing and unseeable.
pub(crate) fn quote_not_found(uri: &str) -> Value {
    json!({"$type": "app.bsky.embed.record#viewNotFound", "uri": uri, "notFound": true})
}

/// Block notices for one viewer, as Bluesky's for public blocks: a block
/// either way between the viewer and a post's author, of any kind (public,
/// a subscribed list's, a hidden block list's or a block space's), shows
/// the post blocked to the viewer when it is the only thing hiding it.
/// Third parties are never told by this. A hidden post (an `at:space` URI)
/// is `tools.umbrae.community.defs#blockedPost` (Umbrae v0.10.8), its
/// `author.viewer` `blockedBy` and `blocking` booleans; a public one keeps
/// Bluesky's `app.bsky.embed.record#viewBlocked`, whose `blocking` is a
/// block record's URI, which a hidden or list block hasn't, so only
/// `blockedBy` is given.
#[derive(Debug, Default)]
pub(crate) struct Notices {
    viewer: String,
    ctx: Ctx,
    /// The posts shown blocked to the viewer.
    posts: HashSet<String>,
}

impl Notices {
    /// Whether `uri` is shown blocked to the viewer.
    pub(crate) fn blocks(&self, uri: &str) -> bool {
        self.posts.contains(uri)
    }

    /// Whether a block either way stands between the viewer and `did`.
    pub(crate) fn between(&self, did: &str) -> bool {
        self.ctx.blocks(&self.viewer, did) || self.ctx.blocks(did, &self.viewer)
    }

    /// The hidden post at `uri` by `author` blocked to the viewer.
    fn hidden(&self, uri: &str, author: &str) -> Value {
        blocked_post(uri, author, self.ctx.blocks(author, &self.viewer), self.ctx.blocks(&self.viewer, author))
    }

    /// A quoted post: the block notice for a hidden one, Bluesky's
    /// `#viewBlocked` for a public one.
    pub(crate) fn quote(&self, uri: &str, author: &str) -> Value {
        if umbrae_core::uri::is_space_uri(uri) {
            return self.hidden(uri, author);
        }
        json!({"$type": "app.bsky.embed.record#viewBlocked", "uri": uri, "blocked": true, "author": {"did": author, "viewer": {"blockedBy": self.ctx.blocks(author, &self.viewer)}}})
    }

    /// A thread node for a hidden post: the block notice.
    pub(crate) fn post(&self, uri: &str, author: &str) -> Value {
        self.hidden(uri, author)
    }
}

/// `tools.umbrae.community.defs#blockedPost` (Umbrae v0.10.8): `{uri,
/// blocked, author: #blockedAuthor {did, viewer {blockedBy, blocking}}}`,
/// which way the block runs as booleans.
pub(crate) fn blocked_post(uri: &str, author: &str, blocked_by: bool, blocking: bool) -> Value {
    json!({"$type": umbrae_lexicons::BLOCKED_POST, "uri": uri, "blocked": true, "author": {"did": author, "viewer": {"blockedBy": blocked_by, "blocking": blocking}}})
}

/// A post record's quote: the quoted URI, and the media of a
/// `recordWithMedia` as stored.
fn quote_of(record: &Value) -> Option<(String, Option<Value>)> {
    let embed = record.get("embed")?;
    match embed.get("$type").and_then(Value::as_str)? {
        "app.bsky.embed.record" => Some((embed.pointer("/record/uri")?.as_str()?.to_string(), None)),
        "app.bsky.embed.recordWithMedia" => Some((embed.pointer("/record/record/uri")?.as_str()?.to_string(), embed.get("media").cloned())),
        _ => None,
    }
}

/// A post view's quote embed: the quoted record (as `viewRecord`, or
/// `viewNotFound`) in `app.bsky.embed.record#view`, inside
/// `recordWithMedia#view` with its media as stored when it has media.
fn quote_embed(inner: Value, media: Option<Value>) -> Value {
    let record = json!({"$type": "app.bsky.embed.record#view", "record": inner});
    match media {
        Some(media) => json!({"$type": "app.bsky.embed.recordWithMedia#view", "record": record, "media": media}),
        None => record,
    }
}

/// One page of a hidden list: its items and where the next page starts
/// (unsealed; the route seals it). An empty page never has a next.
#[derive(Debug, Clone)]
pub(crate) struct Page<K> {
    pub items: Vec<Value>,
    pub next: Option<K>,
}

impl<K> Default for Page<K> {
    fn default() -> Self {
        Self { items: Vec::new(), next: None }
    }
}

/// The viewer's readable spaces (`$visible`: held, `may_see`) and the
/// allow-list of `(space_id, repo)` pairs whose records the viewer may see
/// by `can_view_record`'s author half (§28.7).
#[derive(Debug, Clone, Default)]
pub(crate) struct Visible {
    pub spaces: Vec<i64>,
    pub pair_s: Vec<i64>,
    pub pair_r: Vec<String>,
}

impl Visible {
    /// No pair allowed: every list is empty.
    pub(crate) fn none_allowed(&self) -> bool {
        self.pair_s.is_empty()
    }

    /// Keep only the spaces `keep` accepts, and their pairs.
    pub(crate) fn retain(&mut self, keep: impl Fn(i64) -> bool) {
        self.spaces.retain(|s| keep(*s));
        let pairs: Vec<(i64, String)> = self.pair_s.iter().copied().zip(self.pair_r.drain(..)).filter(|(s, _)| keep(*s)).collect();
        (self.pair_s, self.pair_r) = pairs.into_iter().unzip();
    }

    /// Whether `(space_id, repo)` is allowed.
    pub(crate) fn allows(&self, space_id: i64, repo: &str) -> bool {
        self.pair_s.iter().zip(&self.pair_r).any(|(s, r)| *s == space_id && r == repo)
    }
}

/// The SQL restriction every hidden list takes: `$visible` and the pairs,
/// with the placeholders given.
pub(crate) fn restricted(alias: &str, spaces: &str, s: &str, r: &str) -> String {
    format!("{alias}space_id = ANY({spaces}) AND ({alias}space_id, {alias}repo) IN (SELECT * FROM unnest({s}::bigint[], {r}::text[]))")
}

/// SQL: a row's `sortAt` in Unix milliseconds, for `alias` (with its dot):
/// the earlier of its `createdAt` and Prism's first sighting of it, as
/// `umbrae::private::sort_at` gives it. Post lists run by it, then by URI,
/// so a future-dated post sits at its first sighting and a back-dated one
/// at its `createdAt`.
pub(crate) fn sort_sql(alias: &str) -> String {
    super::private_timeline::ms_sql(&format!("LEAST({alias}first_at, COALESCE({alias}created_at, {alias}first_at))"))
}

/// A row's place in a post list: `sortAt` by `umbrae::private::sort_at`,
/// then its URI.
pub(crate) fn sort_key(created_at: Option<DateTime<Utc>>, first_at: DateTime<Utc>, uri: &str) -> Keyset {
    let first = first_at.timestamp_millis();
    let ms = created_at.map_or(first, |c| umbrae::private::sort_at(&c.to_rfc3339_opts(SecondsFormat::Micros, true), first));
    Keyset { at: DateTime::from_timestamp_millis(ms).unwrap_or(first_at), uri: uri.to_string() }
}

/// The binds of a position in a [`sort_sql`] list: `sortAt` in Unix
/// milliseconds and the URI; above every row with none.
pub(crate) fn sort_bounds(at: Option<&Keyset>) -> (i64, String) {
    at.map_or_else(|| (i64::MAX, String::new()), |k| (k.at.timestamp_millis(), k.uri.clone()))
}

impl Umbrae {
    /// `$visible` and its allow-list for `viewer`: the spaces of
    /// `candidate_spaces` passing `may_see` (one space when `space` is
    /// given), and in each the authority and the members with write access
    /// (only `actor` when given) that are writers, known active and, unless
    /// the viewer, known unblocked either way. One batched `Ctx` load.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn visible(&self, viewer: &str, space: Option<&str>, actor: Option<&str>) -> Result<Visible, sqlx::Error> {
        let readable = self.member_of(viewer).await?;
        let cands: Vec<Arc<Held>> = self.candidate_spaces(viewer, &readable).into_iter().filter(|h| space.is_none_or(|s| h.space.to_string() == s)).collect();
        let mut out = Visible::default();
        if cands.is_empty() {
            return Ok(out);
        }
        let mut dids: Vec<String> = cands.iter().map(|h| h.space.authority().to_string()).collect();
        match actor {
            Some(a) => dids.push(a.to_string()),
            None => {
                for h in &cands {
                    dids.extend(h.state.members.iter().filter(|(_, a)| a.write).map(|(d, _)| d.to_string()));
                }
            }
        }
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        for h in cands.iter().filter(|h| self.may_see(viewer, h, &ctx, now)) {
            out.spaces.push(h.id);
            let mut repos: Vec<&str> = std::iter::once(h.space.authority()).chain(h.state.members.iter().filter(|(_, a)| a.write).map(|(d, _)| d)).collect();
            repos.sort_unstable();
            repos.dedup();
            for repo in repos {
                if actor.is_some_and(|a| a != repo) {
                    continue;
                }
                if is_writer(repo, &h.state) && ctx.is_active(repo) == Tri::Yes && (repo == viewer || ctx.blocked(viewer, repo) == Tri::No) {
                    out.pair_s.push(h.id);
                    out.pair_r.push(repo.to_string());
                }
            }
        }
        Ok(out)
    }

    /// A page of posts and reposts newest first by `(sortAt, uri)`,
    /// restricted to `vis` (and to `actor`'s repo when given), after `at`:
    /// one query over both (§29.7).
    async fn keyset_posts(&self, viewer: &str, vis: &Visible, actor: Option<&str>, at: Option<&Keyset>, limit: u32) -> Result<Vec<FeedRow>, sqlx::Error> {
        let (t, u) = sort_bounds(at);
        let sort = sort_sql("r.");
        let by_actor = if actor.is_some() { " AND r.repo = $8" } else { "" };
        // In a feed, not an author's: a post, or a repost by or of an
        // account the viewer mutes through a subscribed list, is no item.
        let unmuted = if actor.is_some() {
            String::new()
        } else {
            format!(
                " AND {} AND (r.checked <> 'repost' OR {})",
                super::lists::not_muted_sql("$7", "r.repo"),
                super::lists::not_muted_sql("$7", &blocklists::author_sql("r.reply_parent"))
            )
        };
        let stale = self.cfg.serve_stale_mins;
        // A repost by an account its subject's author lists is no item
        // here, nor is a reply its root's threadgate gates for the
        // viewer, or a repost of one: left out before the limit.
        let sql = format!(
            "SELECT r.space_id, r.repo, r.collection, r.uri, r.cid, r.created_at, r.first_at, r.cid_at, r.reply_parent FROM private_space_records r \
             WHERE r.checked IN ('post', 'repost') AND {}{by_actor}{unmuted} \
               AND (r.checked <> 'repost' OR {}) \
               AND (r.checked <> 'post' OR NOT {}) \
               AND (r.checked <> 'repost' OR NOT EXISTS (SELECT 1 FROM private_space_records rs WHERE rs.uri = r.reply_parent AND rs.checked = 'post' AND {})) \
               AND ({sort}, r.uri COLLATE \"C\") < ($2::bigint, $3 COLLATE \"C\") \
             ORDER BY {sort} DESC, r.uri COLLATE \"C\" DESC LIMIT $4",
            restricted("r.", "$1", "$5", "$6"),
            blocklists::not_listed_by("r.repo", &["r.reply_parent"]),
            gates::gated_sql("r.repo", "r.uri", "r.reply_root", "$7", stale),
            gates::gated_sql("rs.repo", "rs.uri", "rs.reply_root", "$7", stale),
        );
        let mut q = sqlx::query_as::<_, FeedRow>(&sql).bind(&vis.spaces).bind(t).bind(u).bind(i64::from(limit)).bind(&vis.pair_s).bind(&vis.pair_r).bind(viewer);
        if let Some(a) = actor {
            q = q.bind(a);
        }
        q.fetch_all(&self.pool).await
    }

    /// A post list paged with refills: up to 3 more reads when gating
    /// empties a page; no next on an empty answer.
    async fn post_list(&self, viewer: &str, vis: &Visible, actor: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let limit = limit.clamp(1, MAX_LIMIT);
        let mut page = Page::default();
        if vis.none_allowed() {
            return Ok(page);
        }
        let mut at = cursor;
        for _ in 0..=REFILLS {
            let rows = self.keyset_posts(viewer, vis, actor, at.as_ref(), limit).await?;
            let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
            let last = rows.last().map(|r| sort_key(r.created_at, r.first_at, &r.uri));
            page.items.extend(self.feed_items(viewer, rows).await?);
            page.next = if full { last.clone() } else { None };
            if !page.items.is_empty() || !full {
                break;
            }
            at = last;
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok(page)
    }

    /// `getAuthorFeed` (§28.1): `actor`'s posts in the spaces the
    /// viewer can read, newest first. An actor sharing no readable space,
    /// unknown, held or blocked either way gets the empty answer before any
    /// record is read.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn author_feed(&self, viewer: &str, actor: &str, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let vis = self.visible(viewer, None, Some(actor)).await?;
        self.post_list(viewer, &vis, Some(actor), limit, cursor).await
    }

    /// A feed page's items, in row order (§29.4): a post as
    /// `{post}`; a repost as `{post: <its subject's view>, reason}` when the
    /// viewer may see the repost (admitted, not gated) and its subject has
    /// a list view in the repost's own space (so `can_view_repost`), else
    /// dropped.
    async fn feed_items(&self, viewer: &str, rows: Vec<FeedRow>) -> Result<Vec<Value>, sqlx::Error> {
        let is_repost = |r: &FeedRow| r.collection == umbrae_lexicons::REPOST;
        // The reposts the viewer may see.
        let reposts: Vec<&FeedRow> = rows.iter().filter(|r| is_repost(r)).collect();
        let mut seen_reposts: HashSet<String> = HashSet::new();
        if !reposts.is_empty() {
            let mut dids: Vec<String> = reposts.iter().map(|r| r.repo.clone()).collect();
            dids.extend(reposts.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
            let ctx = self.ctx(Some(viewer), &dids, false).await?;
            let now = Utc::now();
            let admitted: Vec<&FeedRow> = reposts.into_iter().filter(|r| self.admit(viewer, &r.post_row(), &ctx, now).is_some()).collect();
            let items: Vec<(String, String)> = admitted.iter().map(|r| (r.uri.clone(), r.repo.clone())).collect();
            let gates = crate::moderation::gate_hidden(&self.pool, &items).await?;
            seen_reposts = admitted.into_iter().filter(|r| matches!(gates.get(&r.uri).copied().unwrap_or(Gate::Visible), Gate::Visible)).map(|r| r.uri.clone()).collect();
        }
        // Every post and every shown repost's subject, viewed once.
        let mut wanted: Vec<String> = Vec::new();
        let mut post_rows: Vec<PostRow> = Vec::new();
        for r in &rows {
            if !is_repost(r) {
                if !wanted.contains(&r.uri) {
                    wanted.push(r.uri.clone());
                    post_rows.push(r.post_row());
                }
            } else if seen_reposts.contains(&r.uri)
                && let Some(s) = &r.reply_parent
                && !wanted.contains(s)
            {
                wanted.push(s.clone());
            }
        }
        let have: HashSet<String> = post_rows.iter().map(|r| r.uri.clone()).collect();
        let missing: Vec<String> = wanted.iter().filter(|u| !have.contains(*u)).cloned().collect();
        if !missing.is_empty() {
            post_rows.extend(self.post_rows(&missing).await?);
        }
        let views: HashMap<String, Value> = self.views(viewer, post_rows, true).await?.into_iter().filter_map(|v| Some((v["uri"].as_str()?.to_string(), v))).collect();
        let reposters: Vec<String> = rows.iter().filter(|r| seen_reposts.contains(&r.uri)).map(|r| r.repo.clone()).collect();
        let handles = if reposters.is_empty() { HashMap::new() } else { self.handles(&reposters).await? };
        let mut out = Vec::new();
        for r in rows {
            if !is_repost(&r) {
                if let Some(v) = views.get(&r.uri) {
                    out.push(json!({"post": v}));
                }
                continue;
            }
            if !seen_reposts.contains(&r.uri) {
                continue;
            }
            // `can_view_repost`: the subject in the repost's own space, or in
            // a community in another member's space of it.
            let space = self.held(r.space_id).map(|h| h.space.to_string());
            let Some(post) = r.reply_parent.as_ref().and_then(|s| views.get(s)).filter(|v| space.as_deref().is_some_and(|sp| v["space"].as_str().is_some_and(|vs| self.linked(sp, vs)))) else { continue };
            let Some(at) = r.created_at else { continue };
            out.push(json!({
                "post": post,
                "reason": {
                    "$type": "app.bsky.feed.defs#reasonRepost",
                    "by": {"did": r.repo, "handle": handles.get(&r.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                    "uri": r.uri,
                    "indexedAt": ts(at),
                },
            }));
        }
        Ok(out)
    }

    /// The witnessed value of an admitted like or repost (`checked`), for a
    /// notification's record.
    pub(in crate::private_tier) async fn record_value(&self, admitted: &Admitted, checked: &str) -> Result<Option<Value>, sqlx::Error> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = $3")
            .bind(admitted.space_id)
            .bind(&admitted.uri)
            .bind(checked)
            .fetch_optional(&self.pool)
            .await?;
        Ok(bytes.and_then(|b| super::json::block_to_json(&b)))
    }

    /// Whether `viewer` may see `held` now: a hidden-post space, served to
    /// the viewer ([`Held::serves_to`]: fresh, with Prism's credential for
    /// it live), and `can_view_space`. A profile space
    /// is no hidden-post space: its profile is served by its audiences; nor
    /// is a block space.
    pub(crate) fn may_see(&self, viewer: &str, held: &Held, ctx: &Ctx, now: DateTime<Utc>) -> bool {
        !matches!(held.kind, Kind::Labeler | Kind::Profile | Kind::Blocks)
            && self.kind_served(held.kind)
            && held.serves_to(viewer, self.cfg.serve_stale_mins, now)
            && can_view_space(Some(viewer), &self.seen_state(viewer, held), ctx)
    }

    /// The space's state as `viewer` is checked against it: an everyone
    /// space reads to every account Prism admits (umbrae-communities design
    /// §6), so a viewer who reached a member method is put in for read
    /// while the everyone switch is on; every other space as held.
    pub(crate) fn seen_state<'a>(&self, viewer: &str, held: &'a Held) -> std::borrow::Cow<'a, umbrae::SpaceState> {
        if held.kind != Kind::Everyone || !self.switches().everyone || held.state.members.get(viewer).is_some_and(|a| a.read) {
            return std::borrow::Cow::Borrowed(&held.state);
        }
        let mut state = held.state.clone();
        state.members.insert(viewer, umbrae_core::policy::MemberAccess { read: true, write: false });
        std::borrow::Cow::Owned(state)
    }

    /// The witness for one record, when the viewer may see it.
    pub(in crate::private_tier) fn admit(&self, viewer: &str, row: &PostRow, ctx: &Ctx, now: DateTime<Utc>) -> Option<Admitted> {
        let held = self.held(row.space_id)?;
        let uri = SpaceRecordUri::parse(&row.uri).ok()?;
        (self.may_see(viewer, &held, ctx, now) && can_view_record(Some(viewer), &uri, &self.seen_state(viewer, &held), ctx)).then(|| Admitted { space_id: row.space_id, uri: row.uri.clone() })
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
        let everyone = self.switches().everyone;
        self.all_held()
            .values()
            .filter(|h| !matches!(h.kind, Kind::Labeler | Kind::Profile | Kind::Private | Kind::Blocks) && (h.space.authority() == viewer || readable.contains(&h.id) || (h.kind == Kind::Everyone && everyone)))
            .cloned()
            .collect()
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
            if !h.kind.managed() {
                dids.extend(h.state.members.iter().map(|(d, _)| d.to_string()));
            }
        }
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut out = Vec::new();
        for h in spaces.iter().filter(|h| self.may_see(viewer, h, &ctx, now)) {
            let name: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'group'")
                .bind(h.id)
                .bind(h.space.authority())
                .fetch_optional(&self.pool)
                .await?;
            let group = name.and_then(|b| super::json::block_to_json(&b));
            // A managed space's members are its managing app's to tell, never
            // listed here (umbrae-communities design §10).
            let members: Vec<Value> = if h.kind.managed() {
                Vec::new()
            } else {
                visible_members(Some(viewer), &h.state, &ctx).map(|m| m.iter().map(|(did, a)| json!({"did": did, "read": a.read, "write": a.write})).collect()).unwrap_or_default()
            };
            let mut v = json!({"uri": h.space.to_string(), "kind": h.kind.word(), "author": h.space.authority(), "members": members, "canWrite": can_write(viewer, &self.seen_state(viewer, h), &ctx)});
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
        self.views_at(viewer, rows, lists, true).await
    }

    /// [`Self::views`]; `quotes` builds each quote embed (§29.3): a
    /// hidden quoted post by direct-fetch views (one level: its own quote
    /// is not built), a public one as `viewNotFound` for the route to
    /// hydrate through the public views.
    async fn views_at(&self, viewer: &str, rows: Vec<PostRow>, lists: bool, quotes: bool) -> Result<Vec<Value>, sqlx::Error> {
        let now = Utc::now();
        let passed = self.gated(viewer, rows, lists, now).await?;
        let uris: Vec<String> = passed.iter().map(|(r, ..)| r.uri.clone()).collect();
        let tallies = self.tallies(viewer, &uris, now).await?;
        // The replies each post's thread would list (not for a view built
        // only to be embedded, which carries no counts).
        let replied = if quotes { self.view_reply_counts(viewer, &passed.iter().map(|(r, ..)| (r.uri.clone(), r.space_id)).collect::<Vec<_>>()).await? } else { HashMap::new() };
        let handles = self.handles(&passed.iter().map(|(r, ..)| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut shown = Vec::new();
        for (row, adm, post_labels) in passed {
            let Some(record) = self.value(&adm).await? else { continue };
            shown.push((row, adm, post_labels, record));
        }
        // Threadgates on the roots shown (§32.7): in a list, a reply
        // its root's gate gates for the viewer is dropped (the backstop of
        // the SQL), and every post of a gated thread carries the viewer's
        // `replyDisabled`. A direct fetch keeps a gated reply.
        let stale = self.cfg.serve_stale_mins;
        let root_of = |row: &PostRow, record: &Value| record.pointer("/reply/root/uri").and_then(Value::as_str).map_or_else(|| row.uri.clone(), str::to_string);
        let mut tgates: HashMap<String, gates::Gate> = HashMap::new();
        let mut inputs = gates::Inputs::default();
        if quotes || lists {
            let roots: Vec<String> =
                shown.iter().map(|(row, _, _, record)| root_of(row, record)).filter(|u| umbrae_core::uri::is_space_uri(u)).collect::<HashSet<_>>().into_iter().collect();
            tgates = gates::gates_for(&self.pool, &roots).await?;
            if !tgates.is_empty() {
                let mut actors = vec![viewer.to_string()];
                if lists {
                    actors.extend(shown.iter().filter(|(row, _, _, record)| tgates.contains_key(&root_of(row, record))).map(|(row, ..)| row.repo.clone()));
                }
                let refs: Vec<&gates::Gate> = tgates.values().collect();
                inputs = gates::Inputs::load(&self.pool, &refs, &actors, stale).await?;
            }
            if lists {
                shown.retain(|(row, _, _, record)| {
                    record.get("reply").is_none() || tgates.get(&root_of(row, record)).is_none_or(|g| !gates::gated(&row.repo, &row.uri, g, viewer, &inputs))
                });
            }
        }
        // Quotes by an account the quoted post's author lists: blocked
        // embeds, for every viewer, by one lookup.
        // A pair only in a block space (Umbrae v0.10.6) is a notice only to
        // the two accounts it is between; to anyone else its quote is
        // `#viewNotFound`.
        let mut listed: HashSet<(String, String)> = HashSet::new();
        let mut hidden_only: HashSet<(String, String)> = HashSet::new();
        if quotes {
            let pairs: Vec<(String, String)> =
                shown.iter().filter_map(|(row, _, _, record)| Some((blocklists::uri_author(&quote_of(record)?.0)?, row.repo.clone()))).collect();
            listed = blocklists::listed(&self.pool, &pairs).await?;
            hidden_only = blocklists::hidden_only(&self.pool, &pairs).await?;
        }
        let blocked_quote = |row: &PostRow, target: &str| blocklists::uri_author(target).filter(|a| listed.contains(&(a.clone(), row.repo.clone())));
        // The hidden posts quoted, as a direct fetch shows them; and those
        // still held and not taken down, told apart from the ones the
        // viewer can't see (§32.E).
        let mut quoted: HashMap<String, Value> = HashMap::new();
        let mut alive: HashSet<String> = HashSet::new();
        // Quoted posts shown blocked to the viewer, by a block either way
        // with their author; and the viewer's side of every quoted author.
        let mut notices = Notices::default();
        let mut targets: Vec<String> = Vec::new();
        if quotes {
            targets = shown
                .iter()
                .filter_map(|(_, _, _, record)| quote_of(record).map(|q| q.0))
                .filter(|u| umbrae_core::uri::is_space_uri(u))
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            let authors: Vec<String> =
                shown.iter().filter_map(|(_, _, _, record)| blocklists::uri_author(&quote_of(record)?.0)).collect::<HashSet<_>>().into_iter().collect();
            let rows = if targets.is_empty() { Vec::new() } else { self.post_rows(&targets).await? };
            if !authors.is_empty() {
                notices = self.notices(viewer, &rows, &authors).await?;
            }
            if !rows.is_empty() {
                let items: Vec<(String, String)> = rows.iter().map(|r| (r.uri.clone(), r.repo.clone())).collect();
                let moderated = crate::moderation::gate_hidden(&self.pool, &items).await?;
                alive = rows.iter().filter(|r| !moderated.get(&r.uri).is_some_and(|g| g.is_hidden())).map(|r| r.uri.clone()).collect();
                quoted = Box::pin(self.views_at(viewer, rows, false, false)).await?.into_iter().filter_map(|v| Some((v["uri"].as_str()?.to_string(), v))).collect();
            }
        }
        // Postgates on the posts shown and the posts they quote (§32.8).
        let mut pgates: HashMap<String, gates::Postgate> = HashMap::new();
        if quotes {
            let mut posts: Vec<String> = shown.iter().map(|(row, ..)| row.uri.clone()).collect();
            posts.extend(targets);
            pgates = gates::postgates_for(&self.pool, &posts).await?;
        }
        // The gate records served: a root's threadgate, and any post's
        // postgate, each by one batched read.
        let tg_posts: Vec<&Admitted> = shown.iter().filter(|(row, _, _, record)| record.get("reply").is_none() && tgates.contains_key(&row.uri)).map(|(_, adm, ..)| adm).collect();
        let mut tg_views = self.gate_views(viewer, &tg_posts, umbrae_lexicons::THREADGATE).await?;
        let pg_posts: Vec<&Admitted> = shown.iter().filter(|(row, ..)| pgates.contains_key(&row.uri)).map(|(_, adm, ..)| adm).collect();
        let mut pg_views = self.gate_views(viewer, &pg_posts, umbrae_lexicons::POSTGATE).await?;
        // The viewer's own hidden bookmarks of the posts shown: one lookup.
        let bookmarked = if quotes { self.bookmarked(viewer, &shown.iter().map(|(row, ..)| row.uri.clone()).collect::<Vec<_>>()).await? } else { HashSet::new() };
        // The hidden profile as the author of its owner's followers-space
        // posts (§32.D), for viewers who may see that space.
        let owners: Vec<String> = shown
            .iter()
            .filter(|(row, ..)| self.held(row.space_id).is_some_and(|h| h.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY && h.space.authority() == row.repo))
            .map(|(row, ..)| row.repo.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let profiles = if owners.is_empty() { HashMap::new() } else { self.profiles(viewer, &owners).await? };
        // The feeds a community post shows in now (umbrae-communities §11),
        // each by a creator who still writes there.
        let community_posts: Vec<String> = shown.iter().filter(|(row, ..)| self.held(row.space_id).is_some_and(|h| h.kind == Kind::Community)).map(|(row, ..)| row.uri.clone()).collect();
        let mut feeds = self.feeds_of(&community_posts).await?;
        // In a community, a parent, root or quoted post the viewer can't see
        // is the placeholder, and its raw reference is not passed on
        // (umbrae-communities v2 §6).
        let referenced: Vec<String> = shown
            .iter()
            .filter(|(row, ..)| community_posts.contains(&row.uri))
            .flat_map(|(_, _, _, record)| {
                let mut v: Vec<String> = ["/reply/parent/uri", "/reply/root/uri"].iter().filter_map(|p| record.pointer(p).and_then(Value::as_str).map(str::to_string)).collect();
                v.extend(quote_of(record).map(|q| q.0));
                v
            })
            .collect();
        let gone = self.unavailable(viewer, &referenced).await?;
        // Edited: Prism's sighting of the latest
        // version that changed each post shown, by one lookup.
        let shown_uris: Vec<String> = shown.iter().map(|(row, ..)| row.uri.clone()).collect();
        let edited: HashMap<String, DateTime<Utc>> =
            sqlx::query_as("SELECT uri, edited_at FROM private_space_records WHERE uri = ANY($1) AND checked = 'post' AND edited_at IS NOT NULL")
                .bind(&shown_uris)
                .fetch_all(&self.pool)
                .await?
                .into_iter()
                .collect();
        let mut out = Vec::new();
        for (row, _, post_labels, mut record) in shown {
            let reply_gone = ["/reply/parent/uri", "/reply/root/uri"].iter().any(|p| record.pointer(p).and_then(Value::as_str).is_some_and(|u| gone.contains(u)));
            if reply_gone && let Some(m) = record.as_object_mut() {
                m.remove("reply");
            }
            let t = tallies.get(&row.uri).cloned().unwrap_or_default();
            let mut viewer_state = json!({});
            if quotes {
                viewer_state["bookmarked"] = json!(bookmarked.contains(&row.uri));
            }
            if let Some(m) = t.like {
                viewer_state["like"] = json!(m);
            }
            if let Some(m) = t.repost {
                viewer_state["repost"] = json!(m);
            }
            let root = root_of(&row, &record);
            let gate = tgates.get(&root);
            if let Some(g) = gate.filter(|g| g.has_allow) {
                viewer_state["replyDisabled"] = json!(!gates::admits(viewer, g, &inputs));
            }
            if let Some(p) = pgates.get(&row.uri) {
                viewer_state["embeddingDisabled"] = json!(p.disabled && viewer != row.repo);
            }
            let threadgate = tg_views.remove(&row.uri);
            let postgate = pg_views.remove(&row.uri);
            let space = self.held(row.space_id).map(|h| h.space.to_string()).unwrap_or_default();
            let quote_gone = quote_of(&record).is_some_and(|q| gone.contains(&q.0));
            let embed = if quote_gone {
                if let Some(m) = record.as_object_mut() {
                    m.remove("embed");
                }
                Some(quote_embed(unavailable_post(), None))
            } else if quotes {
                quote_of(&record).map(|(target, media)| {
                    let inner = if let Some(author) = blocked_quote(&row, &target) {
                        if hidden_only.contains(&(author.clone(), row.repo.clone())) && viewer != author && viewer != row.repo && !notices.between(&author) {
                            quote_not_found(&target)
                        } else {
                            notices.quote(&target, &author)
                        }
                    } else if !umbrae_core::uri::is_space_uri(&target) {
                        // Public: hydrated by the route, this when it fails.
                        quote_not_found(&target)
                    } else if !alive.contains(&target) {
                        // Withheld, taken down or gone: before any detach.
                        quote_not_found(&target)
                    } else if let Some(author) = blocklists::uri_author(&target).filter(|_| notices.blocks(&target)) {
                        notices.quote(&target, &author)
                    } else if pgates.get(&target).is_some_and(|p| gates::detached(&row.repo, &row.uri, p, viewer)) {
                        gates::view_detached(&target)
                    } else {
                        match quoted.get(&target).filter(|q| q["space"].as_str().is_some_and(|qs| self.linked(&space, qs))) {
                            Some(q) => json!({
                                "$type": "app.bsky.embed.record#viewRecord",
                                "uri": q["uri"],
                                "cid": q["cid"],
                                "author": q["author"],
                                "value": q["record"],
                                "indexedAt": q["indexedAt"],
                                "labels": q["labels"],
                                "space": q["space"],
                            }),
                            None => quote_not_found(&target),
                        }
                    };
                    quote_embed(inner, media)
                })
            } else {
                None
            };
            let mut view = json!({
                "uri": row.uri,
                "cid": row.cid,
                "author": {"did": row.repo, "handle": handles.get(&row.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                "record": record,
                "indexedAt": ts(row.cid_at),
                "likeCount": t.likes,
                "repostCount": t.reposts,
                "quoteCount": t.quotes,
                "viewer": viewer_state,
                "labels": post_labels,
                "space": space,
            });
            if quotes {
                view["replyCount"] = json!(replied.get(&row.uri).copied().unwrap_or(0));
            }
            if let Some(at) = edited.get(&row.uri) {
                view["editedAt"] = json!(ts(*at));
            }
            if let Some(e) = embed {
                view["embed"] = e;
            }
            if let Some(h) = self.held(row.space_id).filter(|h| h.kind == Kind::Community) {
                // A feed shows while its creator is still a writer (the
                // authority of its own space).
                let kept = self.kept();
                let c = kept.of_space(&h.space);
                let shown: Vec<Value> = feeds.remove(&row.uri).unwrap_or_default().into_iter().filter(|(creator, _)| c.is_some_and(|c| c.is_writer(creator))).map(|(_, f)| f).collect();
                view["feeds"] = Value::Array(shown);
                if let Some(c) = &h.state.community {
                    view["community"] = json!({"app": c.app(), "key": c.key()});
                }
            }
            if let Some(tg) = threadgate {
                view["threadgate"] = tg;
            }
            if let Some(pg) = postgate {
                view["postgate"] = pg;
            }
            if let Some(p) = profiles.get(&row.repo).filter(|_| self.held(row.space_id).is_some_and(|h| h.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY)) {
                for key in ["displayName", "avatar"] {
                    if let Some(v) = p.get(key) {
                        view["author"][key] = v.clone();
                    }
                }
            }
            out.push(view);
        }
        Ok(out)
    }

    /// The gate views of admitted posts, by post URI, from one witnessed
    /// read of each gate held valid (same space, author and key) in
    /// `collection`: a `threadgate` as `{uri, cid, record, lists: []}`,
    /// every `#listRule` stripped to its `$type` (§32.8); a
    /// `postgate` as `{uri, cid, record}`, its detached URIs the viewer's
    /// own unless the viewer is the post's author. A malformed gate has
    /// none.
    async fn gate_views(&self, viewer: &str, posts: &[&Admitted], collection: &str) -> Result<HashMap<String, Value>, sqlx::Error> {
        let threadgate = collection == umbrae_lexicons::THREADGATE;
        let (mut ids, mut repos, mut rkeys, mut uris) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for a in posts {
            let Ok(post) = SpaceRecordUri::parse(&a.uri) else { continue };
            ids.push(a.space_id);
            repos.push(post.author().to_string());
            rkeys.push(post.rkey().to_string());
            uris.push(a.uri.clone());
        }
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<(String, String, String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT q.post, g.repo, g.uri, g.cid, g.value FROM unnest($1::bigint[], $2::text[], $3::text[], $4::text[]) AS q (space_id, repo, rkey, post) \
             JOIN private_space_records g ON g.space_id = q.space_id AND g.repo = q.repo AND g.collection = $5 AND g.rkey = q.rkey AND g.checked = $6",
        )
        .bind(&ids)
        .bind(&repos)
        .bind(&rkeys)
        .bind(&uris)
        .bind(collection)
        .bind(if threadgate { "threadgate" } else { "postgate" })
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|(post, repo, uri, cid, value)| {
                let value = super::json::block_to_json(&value)?;
                let view = if threadgate {
                    json!({"uri": uri, "cid": cid, "record": gates::served_record(value), "lists": []})
                } else {
                    json!({"uri": uri, "cid": cid, "record": gates::served_postgate(value, &repo, viewer)})
                };
                Some((post, view))
            })
            .collect())
    }

    /// The posts of `uris` the viewer holds a hidden bookmark of, in their
    /// own only-me space: one statement.
    async fn bookmarked(&self, viewer: &str, uris: &[String]) -> Result<HashSet<String>, sqlx::Error> {
        let own = umbrae::space::only_me_space(viewer).ok().and_then(|s| self.held_space(&s.to_string())).filter(|h| h.kind == Kind::OnlyMe);
        let Some(own) = own.filter(|_| !uris.is_empty()) else { return Ok(HashSet::new()) };
        let got: Vec<String> =
            sqlx::query_scalar("SELECT DISTINCT reply_parent FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'bookmark' AND reply_parent = ANY($3)")
                .bind(own.id)
                .bind(viewer)
                .bind(uris)
                .fetch_all(&self.pool)
                .await?;
        Ok(got.into_iter().collect())
    }

    /// `getPostGates`: per hidden post the viewer may read as `getPosts`
    /// does, in the order asked (each once), `{uri, threadgate?,
    /// postgate?}` as the post views carry them; a post the viewer cannot
    /// see is left out, as missing.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn post_gates(&self, viewer: &str, uris: &[String]) -> Result<Value, sqlx::Error> {
        let rows = self.post_rows(uris).await?;
        let passed = self.gated(viewer, rows, false, Utc::now()).await?;
        let seen: Vec<String> = passed.iter().map(|(r, ..)| r.uri.clone()).collect();
        let tgates = gates::gates_for(&self.pool, &seen).await?;
        let pgates = gates::postgates_for(&self.pool, &seen).await?;
        let tg: Vec<&Admitted> = passed.iter().filter(|(r, ..)| tgates.contains_key(&r.uri)).map(|(_, a, _)| a).collect();
        let pg: Vec<&Admitted> = passed.iter().filter(|(r, ..)| pgates.contains_key(&r.uri)).map(|(_, a, _)| a).collect();
        let mut tv = self.gate_views(viewer, &tg, umbrae_lexicons::THREADGATE).await?;
        let mut pv = self.gate_views(viewer, &pg, umbrae_lexicons::POSTGATE).await?;
        let mut done: HashSet<&str> = HashSet::new();
        let mut out = Vec::new();
        for u in uris {
            if !seen.contains(u) || !done.insert(u.as_str()) {
                continue;
            }
            let mut g = json!({"uri": u});
            if let Some(t) = tv.remove(u) {
                g["threadgate"] = t;
            }
            if let Some(p) = pv.remove(u) {
                g["postgate"] = p;
            }
            out.push(g);
        }
        Ok(json!({"gates": out}))
    }

    /// The rows of `rows` the viewer may see, in order, each with its
    /// witness and labels: admitted, not `Gate::Hidden`, and in `lists`
    /// neither collapsed nor under a `!hide` the viewer sees. The one
    /// filter of every post view and of `getReplyCounts`.
    async fn gated(&self, viewer: &str, rows: Vec<PostRow>, lists: bool, now: DateTime<Utc>) -> Result<Vec<(PostRow, Admitted, Vec<Value>)>, sqlx::Error> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        for r in &rows {
            if let Some(h) = self.held(r.space_id) {
                dids.push(h.space.authority().to_string());
            }
        }
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let admitted: Vec<(PostRow, Admitted)> = rows.into_iter().filter_map(|r| self.admit(viewer, &r, &ctx, now).map(|a| (r, a))).collect();
        let items: Vec<(String, String)> = admitted.iter().map(|(r, _)| (r.uri.clone(), r.repo.clone())).collect();
        let gates = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let uris: Vec<String> = admitted.iter().map(|(r, _)| r.uri.clone()).collect();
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
            out.push((row, adm, post_labels));
        }
        Ok(out)
    }

    /// Stored handles of `dids`.
    pub(crate) async fn handles(&self, dids: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
        let rows: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT d.did, a.handle FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(dids).fetch_all(&self.pool).await?;
        Ok(rows.into_iter().filter_map(|(d, h)| Some((d, h?))).collect())
    }

    /// Per post: the likes, reposts and quotes the viewer may see, and the
    /// viewer's own like and repost. Each read is one query on its index,
    /// then `can_view_record` per row; with the subject the post being
    /// viewed, a repost counted is one `can_view_repost` holds for.
    async fn tallies(&self, viewer: &str, uris: &[String], now: DateTime<Utc>) -> Result<HashMap<String, Tally>, sqlx::Error> {
        let mut out: HashMap<String, Tally> = HashMap::new();
        if uris.is_empty() {
            return Ok(out);
        }
        // (kind, space_id, repo, uri, subject)
        let mut rows: Vec<(u8, i64, String, String, String)> = Vec::new();
        for (kind, sql) in [
            (0u8, "SELECT space_id, repo, uri, reply_parent FROM private_space_records WHERE checked = 'like' AND reply_parent = ANY($1)"),
            (1, "SELECT space_id, repo, uri, reply_parent FROM private_space_records WHERE checked = 'repost' AND reply_parent = ANY($1)"),
        ] {
            let got: Vec<(i64, String, String, String)> = sqlx::query_as(sql).bind(uris).fetch_all(&self.pool).await?;
            rows.extend(got.into_iter().map(|(s, r, u, t)| (kind, s, r, u, t)));
        }
        // A quote the quoted post's postgate detaches for the viewer is not
        // counted, left out in SQL.
        let quotes: Vec<(i64, String, String, String)> = sqlx::query_as(&format!(
            "SELECT r.space_id, r.repo, r.uri, r.quote FROM private_space_records r WHERE r.checked = 'post' AND r.quote IS NOT NULL AND r.quote = ANY($1) AND NOT {}",
            gates::detached_sql("r.repo", "r.uri", "r.quote", "$2")
        ))
        .bind(uris)
        .bind(viewer)
        .fetch_all(&self.pool)
        .await?;
        rows.extend(quotes.into_iter().map(|(s, r, u, t)| (2, s, r, u, t)));
        if rows.is_empty() {
            return Ok(out);
        }
        // A like, repost or quote by an account the post's author lists
        // is not counted: one lookup for every pair.
        let pairs: Vec<(String, String)> = rows.iter().filter_map(|(_, _, repo, _, subject)| Some((blocklists::uri_author(subject)?, repo.clone()))).collect();
        let listed = blocklists::listed(&self.pool, &pairs).await?;
        rows.retain(|(_, _, repo, _, subject)| blocklists::uri_author(subject).is_none_or(|a| !listed.contains(&(a, repo.clone()))));
        let mut dids: Vec<String> = rows.iter().map(|r| r.2.clone()).collect();
        for (_, space_id, ..) in &rows {
            if let Some(h) = self.held(*space_id) {
                dids.push(h.space.authority().to_string());
            }
        }
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        for (kind, space_id, repo, uri, subject) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Ok(u) = SpaceRecordUri::parse(&uri) else { continue };
            if !(self.may_see(viewer, &held, &ctx, now) && can_view_record(Some(viewer), &u, &self.seen_state(viewer, &held), &ctx)) {
                continue;
            }
            let e = out.entry(subject).or_default();
            match kind {
                0 => {
                    e.likes += 1;
                    if repo == viewer {
                        e.like = Some(uri);
                    }
                }
                1 => {
                    e.reposts += 1;
                    if repo == viewer {
                        e.repost = Some(uri);
                    }
                }
                _ => e.quotes += 1,
            }
        }
        Ok(out)
    }


    /// `getFeed`: one space's posts, or every space the viewer can see,
    /// each item `{post}`, restricted in SQL to `$visible` and the
    /// allow-list.
    ///
    /// # Errors
    ///
    /// Database errors.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) async fn feed(&self, viewer: &str, space: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        self.feed_with(viewer, space, None, false, limit, cursor).await
    }

    /// `getFeed`: one space, or one community by `key` across its
    /// members' spaces; with neither, communities are left out unless
    /// `communities` (umbrae-communities v2 §10).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed_with(&self, viewer: &str, space: Option<&str>, key: Option<&str>, communities: bool, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let mut vis = self.visible(viewer, space, None).await?;
        let held = self.all_held();
        if let Some(k) = key.filter(|_| space.is_none()) {
            vis.retain(|id| held.get(&id).is_some_and(|h| h.kind == Kind::Community && h.state.community.as_ref().is_some_and(|c| c.key() == k)));
        } else if space.is_none() && !communities {
            vis.retain(|id| held.get(&id).is_none_or(|h| h.kind != Kind::Community));
        }
        self.post_list(viewer, &vis, None, limit, cursor).await
    }

    /// A timeline over the viewer's spaces `keep` accepts, by `actor` when
    /// given: the posts and reposts of [`Self::feed_with`], for the app
    /// methods (Umbrae v0.11.0).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed_where(&self, viewer: &str, keep: impl Fn(&Held) -> bool, actor: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let mut vis = self.visible(viewer, None, actor).await?;
        let held = self.all_held();
        vis.retain(|id| held.get(&id).is_some_and(|h| keep(h)));
        self.post_list(viewer, &vis, actor, limit, cursor).await
    }

    /// The spaces a thread's replies are read from: the post's own space,
    /// or, for a community space, every held space of that community
    /// (`in_same_community`), since each member replies in their own.
    pub(crate) async fn thread_visible(&self, viewer: &str, space: Option<&str>) -> Result<Visible, sqlx::Error> {
        let Some(h) = space.and_then(|s| self.held_space(s)).filter(|h| h.kind == Kind::Community) else {
            return self.visible(viewer, space, None).await;
        };
        let mut vis = self.visible(viewer, None, None).await?;
        let held = self.all_held();
        vis.retain(|id| held.get(&id).is_some_and(|o| o.kind == Kind::Community && umbrae::access::in_same_community(&h.state, &o.state)));
        Ok(vis)
    }

    /// Whether two held spaces' records may refer to each other: the same
    /// space, or two spaces of one community.
    pub(crate) fn linked(&self, a: &str, b: &str) -> bool {
        if a == b {
            return true;
        }
        match (self.held_space(a), self.held_space(b)) {
            (Some(x), Some(y)) => x.kind == Kind::Community && y.kind == Kind::Community && umbrae::access::in_same_community(&x.state, &y.state),
            _ => false,
        }
    }

    /// Of `uris`, the posts in community spaces the viewer gets the
    /// placeholder for (`referenced_post` says `Unavailable`): deleted, not
    /// held, its author no longer a writer, or its space failing the
    /// policy check. A block is never one.
    pub(crate) async fn unavailable(&self, viewer: &str, uris: &[String]) -> Result<HashSet<String>, sqlx::Error> {
        let wanted: Vec<String> = uris.iter().filter(|u| SpaceRecordUri::parse(u).is_ok_and(|p| umbrae::space::is_community_space(p.space()))).cloned().collect::<HashSet<_>>().into_iter().collect();
        let mut out = HashSet::new();
        if wanted.is_empty() {
            return Ok(out);
        }
        let rows = self.post_rows(&wanted).await?;
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let have: HashMap<String, i64> = rows.iter().map(|r| (r.uri.clone(), r.space_id)).collect();
        for u in wanted {
            let Ok(p) = SpaceRecordUri::parse(&u) else { continue };
            let held = have.get(&u).and_then(|id| self.held(*id)).filter(|h| self.kind_served(h.kind) && h.serves_to(viewer, self.cfg.serve_stale_mins, now));
            let state = held.as_ref().map(|h| self.seen_state(viewer, h));
            if umbrae::community::referenced_post(Some(viewer), &p, state.as_deref(), &ctx) == umbrae::community::ReferencedPost::Unavailable {
                out.insert(u);
            }
        }
        Ok(out)
    }

    /// The viewer's block notices for `rows` (Umbrae v0.10.6, as revised,
    /// as Bluesky's public blocks), with the viewer's side of `also` loaded
    /// too: a post is shown blocked when a block either way, of any kind,
    /// stands between the viewer and its author, and the viewer would see
    /// it but for that block; in a community, when `referenced_post` says
    /// `Blocked`. A third party's views never rest on this.
    pub(crate) async fn notices(&self, viewer: &str, rows: &[PostRow], also: &[String]) -> Result<Notices, sqlx::Error> {
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        dids.extend(also.iter().cloned());
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut posts = HashSet::new();
        for r in rows {
            if r.repo == viewer {
                continue;
            }
            let Some(h) = self.held(r.space_id) else { continue };
            let Ok(p) = SpaceRecordUri::parse(&r.uri) else { continue };
            let seen = if h.kind == Kind::Community {
                let live = self.kind_served(h.kind) && h.serves_to(viewer, self.cfg.serve_stale_mins, now);
                let state = live.then(|| self.seen_state(viewer, &h));
                umbrae::community::referenced_post(Some(viewer), &p, state.as_deref(), &ctx) == umbrae::community::ReferencedPost::Blocked
            } else if ctx.blocks(viewer, &r.repo) || ctx.blocks(&r.repo, viewer) {
                let lifted = ctx.lifted(viewer, &r.repo);
                self.may_see(viewer, &h, &lifted, now) && can_view_record(Some(viewer), &p, &self.seen_state(viewer, &h), &lifted)
            } else {
                false
            };
            if seen {
                posts.insert(r.uri.clone());
            }
        }
        Ok(Notices { viewer: viewer.to_string(), ctx, posts })
    }

    /// A post's stored parent (`reply_parent`), whatever the viewer sees.
    async fn stored_parent(&self, uri: &str) -> Result<Option<String>, sqlx::Error> {
        Ok(sqlx::query_scalar::<_, Option<String>>("SELECT reply_parent FROM private_space_records WHERE uri = $1 AND checked = 'post' LIMIT 1").bind(uri).fetch_optional(&self.pool).await?.flatten())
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

    /// `getPostVersions`: a hidden post's "Edited"
    /// history. The post as `getPosts` reads it first; then, only when the
    /// viewer may read it, each earlier version Prism kept, newest first:
    /// `{uri, cid, record, indexedAt, replacedAt}`, `indexedAt` when the
    /// version became current. An earlier version's `reply` and `embed` are
    /// left out: they may name records the viewer can't see now. A post the
    /// viewer can't read is `{posts: []}`, as a missing one.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn post_versions(&self, viewer: &str, uri: &str) -> Result<Value, sqlx::Error> {
        let one = [uri.to_string()];
        let Some(current) = self.views(viewer, self.post_rows(&one).await?, false).await?.pop() else {
            return Ok(json!({"posts": []}));
        };
        /// An earlier version: CID, value, became current, replaced.
        type VersionRow = (String, Vec<u8>, DateTime<Utc>, DateTime<Utc>);
        let rows: Vec<VersionRow> = sqlx::query_as(
            "SELECT v.cid, v.value, v.seen_at, v.replaced_at FROM private_umbrae_post_versions v \
             JOIN private_space_records r ON (r.space_id, r.repo, r.collection, r.rkey) = (v.space_id, v.repo, v.collection, v.rkey) \
             WHERE r.uri = $1 AND r.checked = 'post' ORDER BY v.replaced_at DESC, v.cid",
        )
        .bind(uri)
        .fetch_all(&self.pool)
        .await?;
        let mut posts = vec![current];
        for (cid, value, seen, replaced) in rows {
            let Some(mut record) = super::json::block_to_json(&value) else { continue };
            if let Some(m) = record.as_object_mut() {
                m.remove("reply");
                m.remove("embed");
            }
            posts.push(json!({"uri": uri, "cid": cid, "record": record, "indexedAt": ts(seen), "replacedAt": ts(replaced)}));
        }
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
        // Parents, within the space, or in a community across its members'
        // spaces, where one the viewer can't see is the placeholder and the
        // chain goes on above it (umbrae-communities v2 §6).
        let in_community = |u: &str| SpaceRecordUri::parse(u).is_ok_and(|p| umbrae::space::is_community_space(p.space()));
        let mut public_parent = None;
        let mut chain = Vec::new();
        let mut cursor = if in_community(uri) { self.stored_parent(uri).await? } else { parent_of(&node["post"]["record"]) };
        for _ in 0..height {
            let Some(p) = cursor.take() else { break };
            if !umbrae_core::uri::is_space_uri(&p) {
                public_parent = Some(p);
                break;
            }
            match self.views(viewer, self.post_rows(&one(&p)).await?, false).await?.pop() {
                Some(v) => {
                    cursor = if in_community(&p) { self.stored_parent(&p).await? } else { parent_of(&v["record"]) };
                    chain.push(json!({"$type": "app.nearhorizon.umbrae.defs#threadViewPost", "post": v}));
                }
                None if in_community(&p) && self.unavailable(viewer, &one(&p)).await?.contains(&p) => {
                    cursor = self.stored_parent(&p).await?;
                    chain.push(unavailable_post());
                }
                None => {
                    // A parent hidden only by a block either way with its
                    // author is blocked, to the viewer (as Bluesky's).
                    let notices = self.notices(viewer, &self.post_rows(&one(&p)).await?, &[]).await?;
                    match blocklists::uri_author(&p).filter(|_| notices.blocks(&p)) {
                        Some(author) => chain.push(notices.post(&p, &author)),
                        None => chain.push(not_found(&p)),
                    }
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
        // A hidden post's replies live in its own space (`reply_space`), or
        // in a community in each replier's own space for it.
        let vis = self.thread_visible(viewer, node["post"]["space"].as_str()).await?;
        node["replies"] = Value::Array(self.replies(viewer, &vis, uri, depth).await?);
        Ok(Some((node, public_parent)))
    }

    /// Replies to `uri` the viewer may see, to `depth`, oldest first by
    /// `(sortAt, uri)`: each level at most 100 rows of the allow-list `vis`
    /// (§30.1), then
    /// the list views' gate as the backstop.
    async fn replies(&self, viewer: &str, vis: &Visible, uri: &str, depth: u32) -> Result<Vec<Value>, sqlx::Error> {
        if depth == 0 || vis.none_allowed() {
            return Ok(Vec::new());
        }
        // A reply by an account its parent's or root's author lists is
        // dropped with its subtree, and so is one its root's
        // threadgate gates for the viewer, before the limit; so is
        // one by an account the viewer mutes through a subscribed list,
        // for the viewer only.
        let rows: Vec<PostRow> = sqlx::query_as(&format!(
            "SELECT {POST_COLUMNS} FROM private_space_records r WHERE r.checked = 'post' AND r.reply_parent = $1 AND {} AND {} AND NOT {} AND {} \
             ORDER BY {sort}, r.uri COLLATE \"C\" LIMIT {REPLIES_PER_NODE}",
            restricted("r.", "$2", "$3", "$4"),
            blocklists::not_listed_by("r.repo", &["r.reply_parent", "r.reply_root"]),
            gates::gated_sql("r.repo", "r.uri", "r.reply_root", "$5", self.cfg.serve_stale_mins),
            super::lists::not_muted_sql("$5", "r.repo"),
            sort = sort_sql("r."),
        ))
        .bind(uri)
        .bind(&vis.spaces)
        .bind(&vis.pair_s)
        .bind(&vis.pair_r)
        .bind(viewer)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for v in self.views(viewer, rows, true).await? {
            let child = v["uri"].as_str().unwrap_or_default().to_string();
            let replies = Box::pin(self.replies(viewer, vis, &child, depth - 1)).await?;
            out.push(json!({"$type": "app.nearhorizon.umbrae.defs#threadViewPost", "post": v, "replies": replies}));
        }
        Ok(out)
    }

    /// Whether the viewer may see the hidden post `uri` as a direct fetch
    /// does (`views(.., lists = false)`): admitted and not `Gate::Hidden`.
    async fn sees_hidden(&self, viewer: &str, uri: &str) -> Result<bool, sqlx::Error> {
        let rows = self.post_rows(&[uri.to_string()]).await?;
        Ok(!self.gated(viewer, rows, false, Utc::now()).await?.is_empty())
    }

    /// `getReplies` (§30.1): the hidden replies to `parent` the
    /// viewer may see, nested to `depth`. `parent` is a parsed target's
    /// text. A hidden parent the viewer can't see gives `[]`, as none does;
    /// a public or kryphocron parent is not checked here (Horizon has it).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn get_replies(&self, viewer: &str, parent: &str, depth: u32) -> Result<Vec<Value>, sqlx::Error> {
        let vis = if umbrae_core::uri::is_space_uri(parent) {
            if !self.sees_hidden(viewer, parent).await? {
                return Ok(Vec::new());
            }
            let Ok(p) = SpaceRecordUri::parse(parent) else { return Ok(Vec::new()) };
            self.thread_visible(viewer, Some(&p.space().to_string())).await?
        } else {
            // A hidden reply to a public post follows its group's rules, not
            // the public parent's threadgate or its author's blocks.
            self.visible(viewer, None, None).await?
        };
        self.replies(viewer, &vis, parent, depth).await
    }

    /// `getReplyCounts` (§30.2): per parent (a parsed target's
    /// text), the direct hidden replies the viewer may see, by the same
    /// rows and filter as `getReplies`' top level (at most 100); a hidden
    /// parent the viewer can't see, and a zero, are left out. One statement
    /// over every parent.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn reply_counts(&self, viewer: &str, parents: &[String]) -> Result<HashMap<String, usize>, sqlx::Error> {
        let mut asked: Vec<String> = Vec::new();
        for p in parents {
            if asked.contains(p) {
                continue;
            }
            if umbrae_core::uri::is_space_uri(p) && !self.sees_hidden(viewer, p).await? {
                continue;
            }
            asked.push(p.clone());
        }
        let vis = self.visible(viewer, None, None).await?;
        if asked.is_empty() {
            return Ok(HashMap::new());
        }
        self.count_replies(viewer, &vis, &asked, None).await
    }

    /// A post view's `replyCount` for each of `posts` (`(uri, space_id)`,
    /// posts the viewer is already shown): the direct replies
    /// `getPostThread` and `getReplies` list under it, read from the
    /// spaces `thread_visible` gives for the post's space (its own, or its
    /// community's) and not, as `getReplyCounts` reads, from every space
    /// the viewer sees. A zero is left out. One statement over the page.
    async fn view_reply_counts(&self, viewer: &str, posts: &[(String, i64)]) -> Result<HashMap<String, usize>, sqlx::Error> {
        if posts.is_empty() {
            return Ok(HashMap::new());
        }
        let vis = self.visible(viewer, None, None).await?;
        let held = self.all_held();
        let (mut parents, mut scope_p, mut scope_s) = (Vec::new(), Vec::new(), Vec::new());
        for (uri, space_id) in posts {
            if parents.contains(uri) {
                continue;
            }
            let Some(h) = held.get(space_id) else { continue };
            let before = scope_s.len();
            if h.kind == Kind::Community {
                scope_s.extend(vis.spaces.iter().copied().filter(|id| held.get(id).is_some_and(|o| o.kind == Kind::Community && umbrae::access::in_same_community(&h.state, &o.state))));
            } else if vis.spaces.contains(space_id) {
                scope_s.push(*space_id);
            }
            if scope_s.len() > before {
                scope_p.resize(scope_s.len(), uri.clone());
                parents.push(uri.clone());
            }
        }
        if parents.is_empty() {
            return Ok(HashMap::new());
        }
        self.count_replies(viewer, &vis, &parents, Some((&scope_p, &scope_s))).await
    }

    /// Per parent of `asked`, the direct replies of `vis` the viewer may
    /// see, by `getReplies`' top-level rows and filter (at most 100 each);
    /// with `scope`, only those in a space paired with their parent there.
    async fn count_replies(&self, viewer: &str, vis: &Visible, asked: &[String], scope: Option<(&[String], &[i64])>) -> Result<HashMap<String, usize>, sqlx::Error> {
        let mut out = HashMap::new();
        if vis.none_allowed() {
            return Ok(out);
        }
        let scoped = if scope.is_some() { " AND (p.parent, x.space_id) IN (SELECT * FROM unnest($6::text[], $7::bigint[]))" } else { "" };
        let sql = format!(
            "SELECT p.parent, r.space_id, r.repo, r.uri, r.cid, r.cid_at FROM unnest($1::text[]) AS p(parent) \
             CROSS JOIN LATERAL (SELECT {POST_COLUMNS} FROM private_space_records x \
               WHERE x.checked = 'post' AND x.reply_parent = p.parent AND {} AND {} AND NOT {} AND {}{scoped} \
               ORDER BY {sort}, x.uri COLLATE \"C\" LIMIT {REPLIES_PER_NODE}) AS r",
            restricted("x.", "$2", "$3", "$4"),
            blocklists::not_listed_by("x.repo", &["x.reply_parent", "x.reply_root"]),
            gates::gated_sql("x.repo", "x.uri", "x.reply_root", "$5", self.cfg.serve_stale_mins),
            super::lists::not_muted_sql("$5", "x.repo"),
            sort = sort_sql("x."),
        );
        let mut q = sqlx::query_as::<_, (String, i64, String, String, String, DateTime<Utc>)>(&sql).bind(asked).bind(&vis.spaces).bind(&vis.pair_s).bind(&vis.pair_r).bind(viewer);
        if let Some((p, s)) = scope {
            q = q.bind(p).bind(s);
        }
        let rows = q.fetch_all(&self.pool).await?;
        let parent_of: HashMap<String, String> = rows.iter().map(|(p, _, _, u, ..)| (u.clone(), p.clone())).collect();
        let post_rows: Vec<PostRow> = rows.into_iter().map(|(_, space_id, repo, uri, cid, cid_at)| PostRow { space_id, repo, uri, cid, cid_at }).collect();
        for (row, ..) in self.gated(viewer, post_rows, true, Utc::now()).await? {
            if let Some(p) = parent_of.get(&row.uri) {
                *out.entry(p.clone()).or_insert(0) += 1;
            }
        }
        Ok(out)
    }
}

/// SQL: row `r` (an alias) is its owner's newest of its kind for its
/// subject (`reply_parent`) in its space: no later key holds the same one.
/// A list keyed by rkey stays stable, each subject at its newest key.
pub(crate) fn newest_for_subject(r: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM private_space_records nw WHERE nw.space_id = {r}.space_id AND nw.repo = {r}.repo AND nw.collection = {r}.collection \
           AND nw.checked = {r}.checked AND nw.reply_parent = {r}.reply_parent AND nw.rkey COLLATE \"C\" > {r}.rkey COLLATE \"C\")"
    )
}

/// Replies read per thread node, at most.
pub(crate) const REPLIES_PER_NODE: u32 = 100;

/// One stored bookmark.
#[derive(Debug, Clone, sqlx::FromRow)]
struct BookmarkRow {
    rkey: String,
    uri: String,
    value: Vec<u8>,
}

impl Umbrae {
    /// The held hidden-post space at `uri`, when held.
    pub(crate) fn held_space(&self, uri: &str) -> Option<Arc<Held>> {
        self.all_held().values().find(|h| h.kind != Kind::Labeler && h.space.to_string() == uri).cloned()
    }

    /// `getBookmarks`: the viewer's own only-me space's bookmarks,
    /// newest first by rkey, each kept only while `can_view_bookmark`
    /// holds with its subject's held space state and the subject is the
    /// same post view `getPosts` gives. The rows are restricted in SQL to
    /// the viewer's own space while the allow-list holds it, and to
    /// the newest bookmark of each subject; the next page starts after the
    /// last rkey read; none on an empty answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn bookmarks(&self, viewer: &str, limit: u32, cursor: Option<String>) -> Result<Page<String>, sqlx::Error> {
        let mut page = Page::default();
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(page) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe) else {
            return Ok(page);
        };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let mut after = cursor;
        for _ in 0..=REFILLS {
            let rows: Vec<BookmarkRow> = sqlx::query_as(&format!(
                "SELECT r.rkey, r.uri, r.value FROM private_space_records r WHERE r.space_id = $1 AND r.repo = $2 AND r.checked = 'bookmark' AND {} AND {} \
                   AND ($3::text IS NULL OR r.rkey COLLATE \"C\" < $3 COLLATE \"C\") \
                 ORDER BY r.rkey COLLATE \"C\" DESC LIMIT $4",
                restricted("r.", "$5", "$6", "$7"),
                newest_for_subject("r")
            ))
            .bind(own.id)
            .bind(viewer)
            .bind(after.as_deref())
            .bind(i64::from(limit))
            .bind(&vis.spaces)
            .bind(&vis.pair_s)
            .bind(&vis.pair_r)
            .fetch_all(&self.pool)
            .await?;
            let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
            let last = rows.last().map(|r| r.rkey.clone());
            page.items.extend(self.bookmark_views(viewer, &own, rows).await?);
            page.next = if full { last.clone() } else { None };
            if !page.items.is_empty() || !full {
                break;
            }
            after = last;
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok(page)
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
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let kept: Vec<_> = parsed
            .into_iter()
            .filter(|(uri, subject, ..)| {
                // The subject's space state, from the held spaces; none, hidden.
                let held = self.held_space(&subject.space().to_string()).filter(|h| self.may_see(viewer, h, &ctx, now));
                let state = held.as_ref().map(|h| self.seen_state(viewer, h));
                self.may_see(viewer, own, &ctx, now) && can_view_bookmark(Some(viewer), uri, &own.state, subject, state.as_deref(), &ctx)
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
        // Umbrae v0.10.0: a list's picture, to whoever may see the list.
        let list = SpaceRecordUri::parse(uri).is_ok_and(|u| u.collection() == umbrae_lexicons::LIST);
        let rows = if list {
            sqlx::query_as(&format!("SELECT {POST_COLUMNS} FROM private_space_records WHERE checked = 'list' AND uri = $1")).bind(uri).fetch_all(&self.pool).await?
        } else {
            self.post_rows(&[uri.to_string()]).await?
        };
        let Some(row) = rows.into_iter().next() else { return Ok(None) };
        let mut dids = vec![row.repo.clone()];
        if let Some(h) = self.held(row.space_id) {
            dids.push(h.space.authority().to_string());
        }
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let Some(admitted) = self.admit(viewer, &row, &ctx, Utc::now()) else { return Ok(None) };
        if list {
            return Ok(self.referenced_blob(&admitted, "list", cid).await?.map(|mime| (row.space_id, row.repo, mime)));
        }
        let gate = crate::moderation::gate_hidden(&self.pool, &[(row.uri.clone(), row.repo.clone())]).await?;
        if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
            return Ok(None);
        }
        Ok(self.referenced_blob(&admitted, "post", cid).await?.map(|mime| (row.space_id, row.repo, mime)))
    }

    /// The `mimeType` of blob `cid` when the admitted record, held as
    /// `checked`, references it: anywhere in a post; only as `avatar` or
    /// `banner` in a hidden profile (§32.5).
    pub(in crate::private_tier) async fn referenced_blob(&self, admitted: &Admitted, checked: &str, cid: &str) -> Result<Option<Option<String>>, sqlx::Error> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = $3")
            .bind(admitted.space_id)
            .bind(&admitted.uri)
            .bind(checked)
            .fetch_optional(&self.pool)
            .await?;
        let Some(value) = bytes.and_then(|b| umbrae_core::drisl::decode(&b).ok()) else { return Ok(None) };
        let refs = match (checked, &value) {
            ("profile", umbrae_core::drisl::Value::Map(m)) => ["avatar", "banner"].iter().filter_map(|k| m.get(*k)).flat_map(super::json::blob_refs).collect(),
            ("list", umbrae_core::drisl::Value::Map(m)) => m.get("avatar").map(super::json::blob_refs).unwrap_or_default(),
            ("profile" | "list", _) => Vec::new(),
            _ => super::json::blob_refs(&value),
        };
        Ok(refs.into_iter().find(|(c, _)| c == cid).map(|(_, m)| m))
    }
}
