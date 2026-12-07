//! Post and feed views (design-v2 §7.1, §5.12, §7.3, §9.6): `getPosts`,
//! `getAuthorFeed`, `getTimeline`, `getLikes`, `getRepostedBy`, `getQuotes`.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use serde_json::{Map, Value, json};

use super::actor::{ProfileContext, ProfileKind};
use super::normalize::is_private_uri;
use super::{CountMode, Hydrator, PostRow, PublicEmit, ViewError, ViewResult, Viewer, ts};
use crate::aggregations::counts::Counts;
use crate::config::{BookmarkCount, FullGroup};
use crate::db::ids::{COLL_LIKE, COLL_REPOST, UriParts, uri_parts};
use crate::db::locks::uri_author;
use crate::moderation::Gate;
use crate::hydration::HydrationError;
use crate::xrpc::pools::{Exhausted, Requester};

/// `list_feed_partial_total`: list feeds answered from the in-scope members
/// only, because no upstream answered.
pub const METRIC_LIST_FEED_PARTIAL: &str = "list_feed_partial_total";

pub const NSID_LIKE: &str = "app.bsky.feed.like";
pub const NSID_REPOST: &str = "app.bsky.feed.repost";
pub const NSID_POST: &str = "app.bsky.feed.post";

/// The one media classifier (design-v3 §8.4): `images`, `video`, `gallery`
/// or `None` for a post record, looking at the top-level embed and at
/// `recordWithMedia.media`. The author-feed media filters use it for
/// records that have no `posts` row; the local filter's SQL is the same
/// test.
#[must_use]
pub fn media_type(record: &Value) -> Option<&'static str> {
    media_type_of_embed(record.get("embed")?)
}

/// [`media_type`] of an embed itself, in the stock `$type` form; the
/// private tier's media filters classify a normalized embed with it.
#[must_use]
pub fn media_type_of_embed(embed: &Value) -> Option<&'static str> {
    let kind = match embed.get("$type").and_then(Value::as_str)? {
        "app.bsky.embed.recordWithMedia" => embed.pointer("/media/$type").and_then(Value::as_str)?,
        other => other,
    };
    match kind {
        "app.bsky.embed.images" => Some("images"),
        "app.bsky.embed.video" => Some("video"),
        "app.bsky.embed.gallery" => Some("gallery"),
        _ => None,
    }
}

/// Clamp a lexicon `limit` (1..=100, default 50).
#[must_use]
pub fn clamp_limit(limit: Option<u32>) -> u32 {
    limit.unwrap_or(50).clamp(1, 100)
}

/// The timestamp encoded in a TID rkey (microseconds since the epoch).
#[must_use]
pub fn tid_timestamp(rkey: &str) -> Option<DateTime<Utc>> {
    const ALPHABET: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";
    if rkey.len() != 13 {
        return None;
    }
    let mut v: u64 = 0;
    for c in rkey.bytes() {
        let d = ALPHABET.iter().position(|a| *a == c)?;
        v = (v << 5) | u64::try_from(d).ok()?;
    }
    let micros = i64::try_from(v >> 10).ok()?;
    Utc.timestamp_micros(micros).single()
}

/// A local-source cursor: `L:<sort_at>::<uri>`.
#[must_use]
pub fn local_cursor(at: DateTime<Utc>, uri: &str) -> String {
    format!("L:{}::{uri}", at.to_rfc3339_opts(SecondsFormat::Micros, true))
}

/// Parse a local-source cursor.
#[must_use]
pub fn parse_local_cursor(c: Option<&str>) -> (Option<DateTime<Utc>>, Option<String>) {
    let Some((at, uri)) = c.and_then(|c| c.strip_prefix("L:")).and_then(|c| c.split_once("::")) else {
        return (None, None);
    };
    match DateTime::parse_from_rfc3339(at) {
        Ok(t) => (Some(t.with_timezone(&Utc)), Some(uri.to_string())),
        Err(_) => (None, None),
    }
}

/// Everything needed to render post views.
pub struct PostContext {
    pub posts: HashMap<String, PostRow>,
    pub profiles: ProfileContext,
    pub viewers: HashMap<String, Value>,
    pub labels: HashMap<String, Vec<Value>>,
    pub counts: HashMap<String, Counts>,
    pub gates: HashMap<String, Gate>,
    /// By post: its own valid threadgate, as a `threadgateView`.
    pub threadgates: HashMap<String, Value>,
    /// By post: the `bookmarkCount` to emit. A post with no entry carries
    /// none (`bookmarks.emit_count`).
    pub bookmark_counts: HashMap<String, i64>,
    /// By quoted post: the quoting posts its author detached (its valid
    /// postgate's `detachedEmbeddingUris`).
    pub detached: HashMap<String, HashSet<String>>,
    /// `[video]`: how a video embed's view is built.
    pub video: crate::config::VideoConfig,
}

impl PostContext {
    fn author_blocked(&self, did: &str) -> bool {
        self.profiles.viewer.blocked_either_way(did)
    }

    /// The `indexedAt` a view of `row` carries. A restored author's posts
    /// are mostly backfilled, so the row's `indexed_at` is when Prism wrote
    /// it, long after the post was made, and stock clients show such a post
    /// as archived with the wrong date (#879). A restored view carries the
    /// earlier of `created_at` and `indexed_at`, which also keeps a
    /// future-dated `createdAt` out. The stored row is unchanged.
    fn shown_indexed_at(&self, row: &PostRow) -> DateTime<Utc> {
        if self.profiles.markers.contains_key(&row.author_did) { row.created_at.min(row.indexed_at) } else { row.indexed_at }
    }

    /// `app.bsky.feed.defs#postView`, if the post is local and not hidden.
    #[must_use]
    pub fn post_view(&self, uri: &str) -> Option<Value> {
        self.post_view_depth(uri, 0)
    }

    fn post_view_depth(&self, uri: &str, depth: u8) -> Option<Value> {
        let row = self.posts.get(uri)?;
        if self.gates.get(uri).copied().unwrap_or(Gate::Visible).is_hidden() {
            return None;
        }
        let c = self.counts.get(uri);
        let mut v = Map::new();
        v.insert("$type".into(), json!("app.bsky.feed.defs#postView"));
        v.insert("uri".into(), json!(uri));
        v.insert("cid".into(), json!(row.cid));
        v.insert("author".into(), self.profiles.view(&row.author_did, ProfileKind::Basic));
        v.insert("record".into(), row.record.clone());
        if let Some(embed) = row.embed.as_ref().and_then(|e| self.embed_view(row, e, depth)) {
            v.insert("embed".into(), embed);
        }
        let pick = |remote: Option<i32>, local: Option<i32>| json!(remote.or(local).unwrap_or(0));
        v.insert("replyCount".into(), pick(c.and_then(|c| c.replies), row.reply_count));
        v.insert("repostCount".into(), pick(c.and_then(|c| c.reposts), row.repost_count));
        v.insert("likeCount".into(), pick(c.and_then(|c| c.likes), row.like_count));
        v.insert("quoteCount".into(), pick(c.and_then(|c| c.quotes), row.quote_count));
        if let Some(n) = self.bookmark_counts.get(uri) {
            v.insert("bookmarkCount".into(), json!(n));
        }
        let indexed_at = ts(self.shown_indexed_at(row));
        v.insert("indexedAt".into(), json!(indexed_at));
        v.insert("viewer".into(), self.viewers.get(uri).cloned().unwrap_or_else(|| json!({})));
        let mut labels = self.labels.get(uri).cloned().unwrap_or_default();
        super::normalize::add_missing_labels(
            &mut labels,
            super::normalize::self_labels(Some(&row.record), uri, Some(&row.cid), &row.author_did, Some(&indexed_at)),
        );
        v.insert("labels".into(), Value::Array(labels));
        if let Some(gate) = self.threadgates.get(uri) {
            v.insert("threadgate".into(), gate.clone());
        }
        if let Some(m) = self.profiles.markers.get(&row.author_did) {
            v.insert("restored".into(), m.clone());
        }
        Some(Value::Object(v))
    }

    /// The view of the record that post `quoting` embeds: a local post, or
    /// not-found, blocked, or detached by the quoted post's author
    /// (design-v3 §8.3).
    fn record_view(&self, uri: &str, quoting: &str, depth: u8) -> Value {
        let author = uri_author(uri).unwrap_or_default();
        if is_private_uri(uri) || !uri.contains(&format!("/{}/", super::feed::NSID_POST)) {
            return json!({"$type": "app.bsky.embed.record#viewNotFound", "uri": uri, "notFound": true});
        }
        if self.detached.get(uri).is_some_and(|quotes| quotes.contains(quoting)) {
            return json!({"$type": "app.bsky.embed.record#viewDetached", "uri": uri, "detached": true});
        }
        if self.author_blocked(author) {
            return json!({
                "$type": "app.bsky.embed.record#viewBlocked", "uri": uri, "blocked": true,
                "author": {"did": author, "viewer": self.profiles.viewer.view(author)}
            });
        }
        let Some(row) = self.posts.get(uri).filter(|_| !self.gates.get(uri).copied().unwrap_or(Gate::Visible).is_hidden()) else {
            return json!({"$type": "app.bsky.embed.record#viewNotFound", "uri": uri, "notFound": true});
        };
        let c = self.counts.get(uri);
        let mut v = Map::new();
        v.insert("$type".into(), json!("app.bsky.embed.record#viewRecord"));
        v.insert("uri".into(), json!(uri));
        v.insert("cid".into(), json!(row.cid));
        v.insert("author".into(), self.profiles.view(&row.author_did, ProfileKind::Basic));
        v.insert("value".into(), row.record.clone());
        let mut labels = self.labels.get(uri).cloned().unwrap_or_default();
        super::normalize::add_missing_labels(
            &mut labels,
            super::normalize::self_labels(Some(&row.record), uri, Some(&row.cid), &row.author_did, Some(&ts(self.shown_indexed_at(row)))),
        );
        v.insert("labels".into(), Value::Array(labels));
        v.insert("likeCount".into(), json!(c.and_then(|c| c.likes).or(row.like_count).unwrap_or(0)));
        v.insert("repostCount".into(), json!(c.and_then(|c| c.reposts).or(row.repost_count).unwrap_or(0)));
        v.insert("replyCount".into(), json!(c.and_then(|c| c.replies).or(row.reply_count).unwrap_or(0)));
        v.insert("quoteCount".into(), json!(c.and_then(|c| c.quotes).or(row.quote_count).unwrap_or(0)));
        v.insert("indexedAt".into(), json!(ts(self.shown_indexed_at(row))));
        if depth == 0
            && let Some(embed) = row.embed.as_ref().and_then(|e| self.embed_view(row, e, depth + 1))
        {
            v.insert("embeds".into(), json!([embed]));
        }
        if let Some(m) = self.profiles.markers.get(&row.author_did) {
            v.insert("restored".into(), m.clone());
        }
        Value::Object(v)
    }

    fn media_view(&self, row: &PostRow, embed: &Value) -> Option<Value> {
        let did = &row.author_did;
        let pds = self.profiles.rows.get(did).and_then(|r| r.pds_endpoint.as_deref());
        // A restored author's video plays from its own server (refract
        // design §7.2): Bluesky's video service does not serve it.
        if self.profiles.markers.contains_key(did) {
            let pds_blob = crate::config::VideoConfig { playback: crate::config::VideoPlayback::PdsBlob, ..self.video.clone() };
            return super::embeds::media_view(did, pds, embed, &pds_blob);
        }
        super::embeds::media_view(did, pds, embed, &self.video)
    }

    fn embed_view(&self, row: &PostRow, embed: &Value, depth: u8) -> Option<Value> {
        match embed.get("$type").and_then(Value::as_str)? {
            "app.bsky.embed.record" => {
                if depth > 0 {
                    return None;
                }
                let uri = embed.get("record")?.get("uri")?.as_str()?;
                Some(json!({"$type": "app.bsky.embed.record#view", "record": self.record_view(uri, &row.uri, depth)}))
            }
            "app.bsky.embed.recordWithMedia" => {
                let media = self.media_view(row, embed.get("media")?)?;
                if depth > 0 {
                    return Some(media);
                }
                let uri = embed.get("record")?.get("record")?.get("uri")?.as_str()?;
                Some(json!({
                    "$type": "app.bsky.embed.recordWithMedia#view",
                    "record": {"$type": "app.bsky.embed.record#view", "record": self.record_view(uri, &row.uri, depth)},
                    "media": media,
                }))
            }
            _ => self.media_view(row, embed),
        }
    }

    /// A reply-ref entry: post view, blocked post or not-found post.
    #[must_use]
    pub fn reply_ref_view(&self, uri: &str) -> Value {
        let author = uri_author(uri).unwrap_or_default();
        if self.author_blocked(author) {
            return json!({
                "$type": "app.bsky.feed.defs#blockedPost", "uri": uri, "blocked": true,
                "author": {"did": author, "viewer": self.profiles.viewer.view(author)}
            });
        }
        let listable = self.gates.get(uri).copied().unwrap_or(Gate::Visible).listable();
        match self.post_view(uri).filter(|_| listable) {
            Some(v) => v,
            None => json!({"$type": "app.bsky.feed.defs#notFoundPost", "uri": uri, "notFound": true}),
        }
    }
}

/// One `feed_items` row.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct FeedItem {
    pub uri: String,
    pub originator_did: String,
    pub post_uri: String,
    pub kind: String,
    pub sort_at: DateTime<Utc>,
}

impl Hydrator {
    /// Load posts (plus their quoted, parent and root posts), authors,
    /// viewer state, labels, counts and gates.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn post_context(&self, viewer: &Viewer, req: &Requester, uris: &[String], mode: CountMode) -> Result<PostContext, sqlx::Error> {
        self.post_context_for(Some(viewer), req, uris, mode, &[], &[]).await
    }

    /// [`Hydrator::post_context`] for a thread: `anchor_author`'s profile,
    /// when it is not readable, takes the per-DID path (design-v4 §8.1
    /// single-object views), on a detached exhaustion record.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn thread_post_context(&self, viewer: &Viewer, req: &Requester, uris: &[String], mode: CountMode, anchor_author: &str) -> Result<PostContext, sqlx::Error> {
        self.post_context_for(Some(viewer), req, uris, mode, &[anchor_author.to_string()], &[]).await
    }

    /// [`Hydrator::post_context`]; with `viewer = None` no viewer state is
    /// computed at all (Thread Lens, §10.3: never `actor_viewer` or
    /// `post_viewer`). The authors in `single` take the per-DID profile
    /// path (design-v4 §8.1). The profiles of `also` are loaded with the
    /// authors', so a feed's reposters share its one profile batch.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn post_context_for(
        &self,
        viewer: Option<&Viewer>,
        req: &Requester,
        uris: &[String],
        mode: CountMode,
        single: &[String],
        also: &[String],
    ) -> Result<PostContext, sqlx::Error> {
        let uris: Vec<String> = uris.iter().filter(|u| !is_private_uri(u)).cloned().collect();
        let mut posts = self.load_posts(&uris).await?;
        let mut extra: Vec<String> = Vec::new();
        for row in posts.values() {
            for u in [&row.quote_uri, &row.reply_parent_uri, &row.reply_root_uri].into_iter().flatten() {
                if !posts.contains_key(u) && !is_private_uri(u) && !extra.contains(u) {
                    extra.push(u.clone());
                }
            }
            if let Some(q) = row.embed.as_ref().and_then(|e| e.get("record")).and_then(|r| r.get("record")).and_then(|r| r.get("uri")).and_then(Value::as_str)
                && !posts.contains_key(q)
                && !extra.iter().any(|e| e == q)
            {
                extra.push(q.to_string());
            }
        }
        posts.extend(self.load_posts(&extra).await?);
        let all_uris: Vec<String> = posts.keys().cloned().collect();
        let mut authors: Vec<String> = Self::authors_of(&all_uris);
        for u in &extra {
            if let Some(a) = uri_author(u)
                && !authors.iter().any(|x| x == a)
            {
                authors.push(a.to_string());
            }
        }
        for d in also {
            if !authors.contains(d) {
                authors.push(d.clone());
            }
        }
        let (profiles, viewers) = match viewer {
            Some(v) => (self.profile_context(v, req, &authors, None, super::Tiers::ListAnd { single }).await?, self.post_viewer(v, &all_uris).await?),
            None => (self.anonymous_profile_context(req, &authors).await?, HashMap::new()),
        };
        let labels = self.load_labels(&all_uris).await?;
        let counts = self.constellation_counts(req, &uris, mode).await;
        let gates = self.gate_many(req, &all_uris).await?;
        // A postgate counts only under its post's record key and author.
        let detached: Vec<(String, Vec<String>)> = crate::db::gates::valid(self.pool(), crate::db::gates::Kind::Postgate, &all_uris)
            .await?
            .into_iter()
            .map(|(post, g)| (post, g.detached()))
            .filter(|(_, quotes)| !quotes.is_empty())
            .collect();
        // A post's own valid threadgate, as its view (design-v3 §8.2).
        let gates_stored = crate::db::gates::valid(self.pool(), crate::db::gates::Kind::Threadgate, &all_uris).await?;
        let anonymous = Viewer::anonymous();
        let mut threadgates = HashMap::new();
        for (post, g) in gates_stored {
            let allow = g.allow();
            let view = self.threadgate_view(viewer.unwrap_or(&anonymous), req, &g.uri, &g.cid, g.record, allow.as_ref()).await?;
            threadgates.insert(post, view);
        }
        // `bookmarkCount`, when the operator lets it be shown (§8.2). In a
        // small community a low count points at one member's private
        // bookmark, so by default it is never emitted.
        let emit = self.inner.cfg.bookmarks_emit_count;
        let mut bookmark_counts: HashMap<String, i64> = HashMap::new();
        if emit != BookmarkCount::Never {
            let rows: Vec<(String, i64)> =
                sqlx::query_as("SELECT post_uri, count(*) FROM bookmarks WHERE post_uri = ANY($1) GROUP BY post_uri")
                    .bind(&all_uris)
                    .fetch_all(self.pool())
                    .await?;
            if emit == BookmarkCount::Always {
                bookmark_counts.extend(all_uris.iter().map(|u| (u.clone(), 0)));
                bookmark_counts.extend(rows);
            } else {
                let floor = i64::from(self.inner.cfg.bookmarks_count_floor);
                bookmark_counts.extend(rows.into_iter().filter(|(_, n)| *n >= floor));
            }
        }
        Ok(PostContext {
            posts,
            profiles,
            viewers,
            labels,
            counts,
            gates,
            threadgates,
            bookmark_counts,
            detached: detached.into_iter().map(|(post, quotes)| (post, quotes.into_iter().collect())).collect(),
            video: self.inner.cfg.video.clone(),
        })
    }

    /// One public `postView`, for a private thread's `publicParent`
    /// (§7.2): local and not hidden, else `None`. Reached only through
    /// [`super::HydrationContext::Private`] (design-v4 §8.1).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(super) async fn public_post_view(&self, viewer: &Viewer, req: &Requester, uri: &str) -> Result<Option<PublicEmit<Value>>, sqlx::Error> {
        if is_private_uri(uri) {
            return Ok(None);
        }
        let wanted = [uri.to_string()];
        let ctx = self.post_context(viewer, req, &wanted, CountMode::List).await?;
        Ok(ctx.post_view(uri).map(PublicEmit::new))
    }

    /// The record view (`app.bsky.embed.record#viewRecord`, or blocked,
    /// detached or not found) of a public post that the private post
    /// `quoting` embeds (private-posting design §4.2), built from local rows
    /// only. It answers only in On mode, where public posts are stored, and
    /// only for a stored post: otherwise `None`, and the quoting view
    /// carries no `embed`. Nothing is fetched upstream. Reached only through
    /// [`super::HydrationContext::Private`].
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(super) async fn public_record_view(
        &self,
        viewer: &Viewer,
        req: &Requester,
        uri: &str,
        quoting: &str,
    ) -> Result<Option<PublicEmit<Value>>, sqlx::Error> {
        if is_private_uri(uri) || !self.scope().public_reads_local() {
            return Ok(None);
        }
        let wanted = [uri.to_string()];
        let ctx = self.post_context(viewer, req, &wanted, CountMode::List).await?;
        if !ctx.posts.contains_key(uri) {
            return Ok(None);
        }
        Ok(Some(PublicEmit::new(ctx.record_view(uri, quoting, 0))))
    }

    /// `app.bsky.feed.getPosts` (≤ 25): private-tier, hidden and unknown
    /// URIs are omitted; `!hide` posts are returned with their label (§7.10).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_posts(&self, viewer: &Viewer, req: &Requester, uris: &[String]) -> ViewResult<Value> {
        let started = Instant::now();
        let mut wanted: Vec<String> = Vec::new();
        for u in uris.iter().take(25) {
            if !is_private_uri(u) && !wanted.contains(u) {
                wanted.push(u.clone());
            }
        }
        let ctx = self.post_context(viewer, req, &wanted, CountMode::Sync { started }).await?;
        let mut posts: Vec<Value> = wanted.iter().filter_map(|u| ctx.post_view(u)).collect();
        // `viewer.replyDisabled`, from each stored post's root (§8.2: a
        // single-object view). Decided once per root.
        let mut by_root: HashMap<String, Option<bool>> = HashMap::new();
        for post in &mut posts {
            let Some(uri) = post.get("uri").and_then(Value::as_str) else { continue };
            let Some(row) = ctx.posts.get(uri) else { continue };
            let root = row.reply_root_uri.clone().unwrap_or_else(|| row.uri.clone());
            let disabled = match by_root.get(&root) {
                Some(known) => *known,
                None => {
                    let found = self.reply_disabled_in(viewer, req, &root).await?;
                    by_root.insert(root, found);
                    found
                }
            };
            if let Some(disabled) = disabled {
                post["viewer"]["replyDisabled"] = json!(disabled);
            }
        }
        let missing: Vec<String> = wanted.iter().filter(|u| !ctx.posts.contains_key(*u)).cloned().collect();
        if !missing.is_empty() {
            // §8.3 step 0: the moderation gate before any upstream source.
            let gates = self.gate_many(req, &missing).await?;
            // A post this AppView saw deleted is not fetched from upstream,
            // whose copies (and the read-time cache of them) can outlive the
            // delete.
            let deleted: HashSet<String> = crate::db::tombstones::tombstoned(self.pool(), &missing).await?;
            let allowed: Vec<String> = missing
                .into_iter()
                .filter(|u| !gates.get(u).copied().unwrap_or(Gate::Visible).is_hidden() && !deleted.contains(u))
                .collect();
            let upstream = Value::Array(self.upstream().posts(req, &allowed).await);
            // The gate after the fetch (refract design §7.2): a hidden post
            // is dropped, a collapsed one kept, as on the local path.
            let (normalized, _, gates) = self.normalized(viewer, req, upstream).await?;
            if let Value::Array(views) = normalized {
                posts.extend(views.into_iter().filter(|v| !gates.hidden(v.get("uri").and_then(Value::as_str).unwrap_or_default())));
            }
        }
        Ok(Ok(Self::emit(json!({ "posts": posts }))))
    }

    /// An upstream `getAuthorFeed` answer, normalized, its `feed` filtered
    /// with the gate map (refract design §7.2 "Array callers").
    async fn filtered_feed(&self, viewer: &Viewer, req: &Requester, v: Value) -> Result<Value, sqlx::Error> {
        let (mut v, _, gates) = self.normalized(viewer, req, v).await?;
        if let Some(feed) = v.get_mut("feed").and_then(Value::as_array_mut) {
            feed.retain(|item| gates.keeps_feed_item(item));
        }
        Ok(v)
    }

    /// By post: its place and the length of its thread's contiguous run by
    /// the root's author (design-v3 §5.1 "OP thread", §8.2), for the posts
    /// on such a run of two or more. Stored posts only, at most
    /// `op_thread.max_walk` of them: a post is left out when the run is
    /// longer, when a post above it is not stored, or when its author is out
    /// of scope (whose replies are not all here).
    async fn op_paths(&self, posts: &HashMap<String, PostRow>, uris: &[String]) -> Result<HashMap<String, (i32, i32)>, sqlx::Error> {
        let max = i32::try_from(self.inner.cfg.op_thread_max_walk).unwrap_or(i32::MAX);
        if max < 2 {
            return Ok(HashMap::new());
        }
        let starts: Vec<String> = {
            let scope = self.scope().read_guard().await;
            let mut starts: Vec<String> = Vec::new();
            for uri in uris {
                let Some(row) = posts.get(uri) else { continue };
                let by_root_author = row.reply_root_uri.as_deref().is_none_or(|root| root.split('/').nth(2) == Some(row.author_did.as_str()));
                if by_root_author && scope.in_scope(&row.author_did) && !starts.contains(uri) {
                    starts.push(uri.clone());
                }
            }
            starts
        };
        if starts.is_empty() {
            return Ok(HashMap::new());
        }
        // Up: each step must be the author's earliest reply to a post by the
        // same author. The walk is on the run only when it ends at a root.
        let up: Vec<(String, i32, bool)> = sqlx::query_as(&format!(
            "WITH RECURSIVE up(start, author, rkey, pa, pc, pr, at, n) AS ( \
               SELECT u.uri, p.author, p.rkey, p.parent_author, p.parent_coll, p.parent_rkey, p.created_at, 0 FROM {} \
               UNION ALL \
               SELECT up.start, q.author, q.rkey, q.parent_author, q.parent_coll, q.parent_rkey, q.created_at, up.n + 1 \
               FROM up JOIN posts q ON up.pc = 1 AND q.author = up.pa AND q.rkey = up.pr \
               WHERE up.n < $2 AND q.author = up.author \
                 AND NOT EXISTS (SELECT 1 FROM posts s WHERE s.parent_author = up.pa AND s.parent_rkey = up.pr \
                                 AND s.parent_coll = 1 AND s.author = up.author AND (s.created_at, s.rkey) < (up.at, up.rkey)) \
             ) SELECT DISTINCT ON (start) start, n, pc IS NULL FROM up ORDER BY start, n DESC",
            crate::db::posts::rows_named(1)
        ))
        .bind(&starts)
        .bind(max)
        .fetch_all(self.pool())
        .await?;
        let above: HashMap<String, i32> = up.into_iter().filter(|(_, _, at_root)| *at_root).map(|(start, n, _)| (start, n)).collect();
        if above.is_empty() {
            return Ok(HashMap::new());
        }
        let on_run: Vec<String> = above.keys().cloned().collect();
        // Down: the author's earliest reply to each post in turn.
        let down: Vec<(String, Option<i32>)> = sqlx::query_as(&format!(
            "WITH RECURSIVE down(start, author, rkey, n) AS ( \
               SELECT u.uri, p.author, p.rkey, 0 FROM {} \
               UNION ALL \
               SELECT d.start, nx.author, nx.rkey, d.n + 1 FROM down d \
               CROSS JOIN LATERAL (SELECT s.author, s.rkey FROM posts s WHERE s.parent_author = d.author AND s.parent_rkey = d.rkey \
                                   AND s.parent_coll = 1 AND s.author = d.author ORDER BY s.created_at, s.rkey LIMIT 1) nx \
               WHERE d.n < $2 \
             ) SELECT start, max(n) FROM down GROUP BY start",
            crate::db::posts::rows_named(1)
        ))
        .bind(&on_run)
        .bind(max)
        .fetch_all(self.pool())
        .await?;
        let mut out = HashMap::new();
        for (start, below) in down {
            let Some(n) = above.get(&start) else { continue };
            let count = n + 1 + below.unwrap_or(0);
            if (2..=max).contains(&count) {
                out.insert(start, (n + 1, count));
            }
        }
        Ok(out)
    }

    /// Render feed items as `feedViewPost`s, dropping hidden, collapsed,
    /// muted-or-blocked (timeline) and missing posts.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn feed_views(&self, viewer: &Viewer, req: &Requester, items: &[FeedItem]) -> Result<Vec<Value>, sqlx::Error> {
        let uris: Vec<String> = items.iter().map(|i| i.post_uri.clone()).collect();
        let originators: Vec<String> = items.iter().map(|i| i.originator_did.clone()).collect();
        // The reposters' profiles come with the authors', in one profile
        // context: one batch for the response (design-v4 §8.1).
        let ctx = self.post_context_for(Some(viewer), req, &uris, CountMode::List, &[], &originators).await?;
        let reposters = &ctx.profiles;
        let originator_gates = self.gate_many(req, &originators).await?;
        let op_paths = self.op_paths(&ctx.posts, &uris).await?;
        let mut out = Vec::new();
        for item in items {
            if !ctx.gates.get(&item.post_uri).copied().unwrap_or(Gate::Visible).listable()
                || originator_gates.get(&item.originator_did).copied().unwrap_or(Gate::Visible).is_hidden()
            {
                continue;
            }
            let Some(post) = ctx.post_view(&item.post_uri) else { continue };
            let mut v = json!({ "post": post });
            if item.kind == "repost" {
                v["reason"] = json!({
                    "$type": "app.bsky.feed.defs#reasonRepost",
                    "by": reposters.view(&item.originator_did, ProfileKind::Basic),
                    "indexedAt": ts(item.sort_at),
                });
            }
            if let Some(row) = ctx.posts.get(&item.post_uri)
                && let (Some(parent), Some(root)) = (&row.reply_parent_uri, &row.reply_root_uri)
            {
                v["reply"] = json!({
                    "root": ctx.reply_ref_view(root),
                    "parent": ctx.reply_ref_view(parent),
                });
            }
            if let Some((index, count)) = op_paths.get(&item.post_uri) {
                v["opThreadPostIndex"] = json!(index);
                v["opThreadPostCount"] = json!(count);
            }
            out.push(v);
        }
        Ok(out)
    }

    /// `app.bsky.feed.getAuthorFeed` from local `feed_items` (§5.12 filters).
    ///
    /// # Errors
    ///
    /// Database errors.
    #[allow(clippy::too_many_arguments)]
    pub async fn get_author_feed(
        &self,
        viewer: &Viewer,
        req: &Requester,
        actor: &str,
        limit: u32,
        cursor: Option<&str>,
        filter: &str,
        include_pins: bool,
    ) -> ViewResult<Value> {
        let Some(did) = self.resolve_actor(req, actor).await? else {
            return Ok(Err(ViewError::new("InvalidRequest", "Profile not found")));
        };
        if let Some((error, message)) = self.gate(req, &did).await?.profile_error() {
            return Ok(Err(ViewError::new(error, message)));
        }
        let mut rel = self.actor_viewer(viewer, std::slice::from_ref(&did)).await?;
        if req.blocks_set_aside() {
            rel.set_blocks_aside();
        }
        if rel.blocking.contains_key(&did) {
            return Ok(Err(ViewError::new("BlockedActor", "Requester has blocked actor")));
        }
        if rel.blocked_by.contains(&did) {
            return Ok(Err(ViewError::new("BlockedByActor", "Requester is blocked by actor")));
        }
        if !self.stores_group_of(&did, &[crate::config::FullGroup::Posts, crate::config::FullGroup::Reposts]).await {
            // Out-of-scope subject: the cascade (item 7).
            return Ok(
                match self.upstream().author_feed(req, &did, limit, cursor, filter).await {
                    Some(v) => Ok(Self::emit(self.filtered_feed(viewer, req, v).await?)),
                    None => Err(ViewError::new("InvalidRequest", "Profile not found")),
                },
            );
        }
        // A `P:` cursor continues an in-scope author's feed from the author's
        // PDS, below the records stored here (design-v3 §11 G-3).
        if cursor.is_some_and(|c| c.starts_with("P:")) {
            return match self.upstream().author_feed(req, &did, limit, cursor, filter).await {
                Some(v) => Ok(Ok(Self::emit(self.filtered_feed(viewer, req, v).await?))),
                None => match req.exhausted() {
                    // No budget for the listing: a 429, never an empty page.
                    Some(exhausted) => Err(HydrationError::NoBudget(exhausted)),
                    None => Ok(Ok(Self::emit(json!({ "feed": [] })))),
                },
            };
        }
        let (at, after_uri) = parse_local_cursor(cursor);
        let kinds: &[&str] = match filter {
            "posts_no_replies" => &["post", "repost"],
            _ => &["post", "reply", "repost"],
        };
        let threads = filter == "posts_and_author_threads";
        // The embed kinds a media filter keeps: the same test as
        // `media_type`, on the top-level embed or on recordWithMedia's
        // media. Video is its own filter.
        let media: Option<Vec<i16>> = match filter {
            "posts_with_media" => Some(crate::db::posts::MEDIA_KINDS.to_vec()),
            "posts_with_video" => Some(crate::db::posts::VIDEO_KINDS.to_vec()),
            _ => None,
        };
        let kinds: Vec<i16> = kinds.iter().map(|k| crate::db::posts::feed_kind(k)).collect();
        // The author's id is read first and bound, so the planner sees the
        // one originator it names.
        let originator: Option<i32> = sqlx::query_scalar("SELECT id FROM dids WHERE did = $1").bind(&did).fetch_optional(self.pool()).await?;
        let items: Vec<FeedItem> = sqlx::query_as(&format!(
            "SELECT {} FROM feed_items f \
             LEFT JOIN posts p ON p.author = f.post_author AND p.rkey = f.post_rkey \
             WHERE f.originator = $1 AND f.kind = ANY($2) \
               AND {} \
               AND ($6::smallint[] IS NULL OR (NOT f.is_repost AND p.embed_kind = ANY($6))) \
               AND (NOT $7 OR f.kind <> 2 OR p.root_author = $1) \
             {} LIMIT $5",
            crate::db::posts::FEED_ITEM_COLUMNS,
            crate::db::posts::feed_after(3, 4),
            crate::db::posts::FEED_ORDER,
        ))
        .bind(originator)
        .bind(&kinds)
        .bind(at)
        .bind(after_uri.unwrap_or_default())
        .bind(i64::from(limit))
        .bind(media)
        .bind(threads)
        .fetch_all(self.pool())
        .await?;
        let mut feed = self.feed_views(viewer, req, &items).await?;
        if include_pins && cursor.is_none() {
            let pinned = crate::db::actors::pinned_post(self.pool(), &did).await?;
            if let Some(uri) = pinned.filter(|u| uri_author(u) == Some(did.as_str())) {
                let ctx = self.post_context(viewer, req, std::slice::from_ref(&uri), CountMode::List).await?;
                if let Some(post) = ctx.post_view(&uri) {
                    feed.retain(|f| f["post"]["uri"] != json!(uri));
                    feed.insert(0, json!({"post": post, "reason": {"$type": "app.bsky.feed.defs#reasonPin"}}));
                }
            }
        }
        let mut out = json!({ "feed": feed });
        if items.len() == usize::try_from(limit).unwrap_or(usize::MAX)
            && let Some(last) = items.last()
        {
            out["cursor"] = json!(local_cursor(last.sort_at, &last.uri));
        } else if self.upstream().lists_descending(req, &did).await {
            // The local rows are exhausted. On a PDS that lists newest
            // first, the feed continues there, below the oldest record of
            // each collection stored here (§II-7.1). On any other PDS it
            // ends here. Only TID keys count: a key that is not one sorts
            // nowhere in a PDS listing's order.
            let (posts, reposts): (Option<String>, Option<String>) = sqlx::query_as(
                "SELECT (SELECT bigint_to_rkey(min(rkey)) FROM posts WHERE author = $1 AND rkey >= 0), \
                        (SELECT bigint_to_rkey(min(src_rkey)) FROM feed_items WHERE originator = $1 AND is_repost AND src_rkey >= 0)",
            )
            .bind(originator)
            .fetch_one(self.pool())
            .await?;
            out["cursor"] = json!(format!("P:{}:{}", posts.unwrap_or_default(), reposts.unwrap_or_default()));
        }
        Ok(Ok(Self::emit(out)))
    }

    /// Drop the `feedViewPost`s the viewer's own mutes and blocks exclude
    /// (design-v3 §5.3 "Where mutes apply", "Where blocks apply"), from a
    /// feed that is already hydrated:
    /// - a block in either direction with the post's author or the reposter;
    /// - a full mute of either;
    /// - a repost by an account whose reposts are muted;
    /// - a quote post by an account whose quote posts are muted.
    ///
    /// Anyone but a ready member has no such state, and gets the feed back.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(super) async fn without_excluded(&self, viewer: &Viewer, feed: Vec<Value>) -> Result<Vec<Value>, sqlx::Error> {
        if viewer.state_did().is_none() {
            return Ok(feed);
        }
        let did = |item: &Value, pointer: &str| item.pointer(pointer).and_then(Value::as_str).map(str::to_string);
        let dids: Vec<String> = feed
            .iter()
            .flat_map(|item| [did(item, "/post/author/did"), did(item, "/reason/by/did")])
            .flatten()
            .collect();
        let state = self.actor_viewer(viewer, &dids).await?;
        // A quote post: by its stored row, or, for a post that is not
        // stored, by its record's embed.
        let uris: Vec<String> = feed.iter().filter_map(|item| did(item, "/post/uri")).collect();
        let stored_quotes: HashSet<String> = sqlx::query_scalar(&format!("SELECT u.uri FROM {} WHERE p.quote_coll IS NOT NULL", crate::db::posts::rows_named(1)))
            .bind(&uris)
            .fetch_all(self.pool())
            .await?
            .into_iter()
            .collect();
        Ok(feed
            .into_iter()
            .filter(|item| {
                let author = did(item, "/post/author/did");
                let reposter = did(item, "/reason/by/did");
                let quotes = did(item, "/post/uri").is_some_and(|u| stored_quotes.contains(&u))
                    || item
                        .pointer("/post/record/embed/$type")
                        .and_then(Value::as_str)
                        .is_some_and(|t| matches!(t, "app.bsky.embed.record" | "app.bsky.embed.recordWithMedia"));
                let hidden = |d: &String| state.blocked_either_way(d) || state.muted.contains(d);
                !(author.iter().chain(&reposter).any(hidden)
                    || reposter.as_ref().is_some_and(|d| state.muted_reposts.contains(d))
                    || (quotes && author.as_ref().is_some_and(|d| state.muted_quotes.contains(d))))
            })
            .collect())
    }

    /// `app.bsky.feed.getListFeed` (design-v3 §5.5): the posts and reposts
    /// of a list's members, newest first.
    ///
    /// Local `feed_items` answer only when the list is served locally (its
    /// owner is a ready member) and every member of it is in scope, so the
    /// feed is complete. Otherwise an upstream AppView is asked. When none
    /// answers, a locally served list is answered from the members that are
    /// in scope, and `list_feed_partial_total` counts it.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_list_feed(&self, viewer: &Viewer, req: &Requester, list: &str, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        let unknown = || ViewError::new("UnknownList", "List not found");
        let Some((_, local)) = self.load_list(req, list).await? else {
            return Ok(Err(unknown()));
        };
        let owner = uri_author(list).unwrap_or_default().to_string();
        let gates = self.gate_many(req, &[owner, list.to_string()]).await?;
        if gates.values().any(|g| g.is_hidden()) {
            return Ok(Err(unknown()));
        }
        let members: Vec<String> = if local {
            crate::db::lists::subjects(self.pool(), list).await?
        } else {
            Vec::new()
        };
        let in_scope: Vec<String> = {
            let scope = self.scope().read_guard().await;
            members.iter().filter(|d| scope.in_scope(d)).cloned().collect()
        };
        let complete = local && in_scope.len() == members.len();
        // A `PL:` cursor continues a partial local answer: a local cursor
        // behind a `P`, so it is never sent upstream.
        let partial_cursor = cursor.filter(|c| c.starts_with("PL:")).map(|c| &c[1..]);
        if !complete && partial_cursor.is_none() {
            if let Some(found) = self.upstream().list_feed(req, list, limit, cursor).await {
                let (mut found, _, gates) = self.normalized(viewer, req, found).await?;
                if let Some(feed) = found.get_mut("feed").and_then(Value::as_array_mut) {
                    *feed = self.without_excluded(viewer, std::mem::take(feed)).await?;
                    feed.retain(|item| gates.keeps_feed_item(item));
                }
                return Ok(Ok(Self::emit(found)));
            }
            if !local {
                return Ok(Err(unknown()));
            }
            metrics::counter!(METRIC_LIST_FEED_PARTIAL).increment(1);
        }
        let (at, after_uri) = parse_local_cursor(partial_cursor.or(cursor));
        let items: Vec<FeedItem> = sqlx::query_as(&format!(
            "SELECT {} FROM feed_items f \
             WHERE f.originator = ANY(ARRAY(SELECT d.id FROM dids d WHERE d.did = ANY($1))) AND {} \
             {} LIMIT $4",
            crate::db::posts::FEED_ITEM_COLUMNS,
            crate::db::posts::feed_after(2, 3),
            crate::db::posts::FEED_ORDER,
        ))
        .bind(&in_scope)
        .bind(at)
        .bind(after_uri.unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        let feed = self.without_excluded(viewer, self.feed_views(viewer, req, &items).await?).await?;
        let mut out = json!({ "feed": feed });
        if items.len() == usize::try_from(limit).unwrap_or(usize::MAX)
            && let Some(last) = items.last()
        {
            let next = local_cursor(last.sort_at, &last.uri);
            out["cursor"] = json!(if complete { next } else { format!("P{next}") });
        }
        Ok(Ok(Self::emit(out)))
    }

    /// `app.bsky.feed.getTimeline` for a ready member: `feed_items` of the
    /// viewer's follows and the viewer, excluding muted authors and blocks in
    /// either direction (§7.5), reverse-chronological.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_timeline(&self, viewer: &Viewer, req: &Requester, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        let Some(me) = viewer.state_did() else {
            return Ok(Err(ViewError::not_ready_for(self.pool(), viewer.did.as_deref(), self.reindex_retry_secs()).await?));
        };
        let (at, after_uri) = parse_local_cursor(cursor);
        let items: Vec<FeedItem> = sqlx::query_as(&format!(
            "SELECT {} FROM feed_items f \
             WHERE (f.originator = (SELECT id FROM dids WHERE did = $1) \
                    OR f.originator IN (SELECT fo.subject FROM follows fo WHERE fo.author = (SELECT id FROM dids WHERE did = $1))) \
               AND {} \
             {} LIMIT $4",
            crate::db::posts::FEED_ITEM_COLUMNS,
            crate::db::posts::feed_after(2, 3),
            crate::db::posts::FEED_ORDER,
        ))
        .bind(me)
        .bind(at)
        .bind(after_uri.unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        // Every scanned item is hydrated; the viewer's mutes and blocks drop
        // items afterwards (design-v3 §8.1 "Hydrate before filtering"). A
        // page can be short; the cursor follows the scan.
        let feed = self.without_excluded(viewer, self.feed_views(viewer, req, &items).await?).await?;
        let mut out = json!({ "feed": feed });
        if items.len() == usize::try_from(limit).unwrap_or(usize::MAX)
            && let Some(last) = items.last()
        {
            out["cursor"] = json!(local_cursor(last.sort_at, &last.uri));
        }
        Ok(Ok(Self::emit(out)))
    }

    /// A page of the hidden Following timeline (hidden-following-feed
    /// design §2): the `feed_items` whose originator is one of `subjects`,
    /// in [`crate::db::posts::FEED_ORDER`], built as `get_timeline`'s page
    /// is, so the viewer's mutes, blocks and moderation apply as there.
    /// Returns the feed and the local cursor of the last row scanned when
    /// the page was full. A viewer who is not a ready member gets nothing.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn hidden_following_page(&self, viewer: &Viewer, req: &Requester, subjects: &[String], limit: u32, cursor: Option<&str>) -> Result<(Vec<Value>, Option<String>), sqlx::Error> {
        if viewer.state_did().is_none() || subjects.is_empty() {
            return Ok((Vec::new(), None));
        }
        let (at, after_uri) = parse_local_cursor(cursor);
        let items: Vec<FeedItem> = sqlx::query_as(&format!(
            "SELECT {} FROM feed_items f \
             WHERE f.originator = ANY(ARRAY(SELECT d.id FROM dids d WHERE d.did = ANY($1))) AND {} \
             {} LIMIT $4",
            crate::db::posts::FEED_ITEM_COLUMNS,
            crate::db::posts::feed_after(2, 3),
            crate::db::posts::FEED_ORDER,
        ))
        .bind(subjects)
        .bind(at)
        .bind(after_uri.unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        let feed = self.without_excluded(viewer, self.feed_views(viewer, req, &items).await?).await?;
        let next = if items.len() == usize::try_from(limit).unwrap_or(usize::MAX) { items.last().map(|last| local_cursor(last.sort_at, &last.uri)) } else { None };
        Ok((feed, next))
    }

    /// A Constellation `/links` page through the read-time cache. `Ok(None)`
    /// is Constellation unavailable, where the caller falls back to local
    /// rows.
    ///
    /// # Errors
    ///
    /// [`Exhausted`] when the requester has no budget for the call. That is
    /// no answer, and never the local fallback (design-v3 §II-8.3).
    pub(super) async fn links_page(
        &self,
        req: &Requester,
        target: &str,
        collection: &str,
        path: &str,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Option<crate::microcosm::LinksPage>, Exhausted> {
        let Some(client) = self.backlinks() else {
            return Ok(None);
        };
        let key = format!("links|{target}|{collection}|{path}|{limit}|{}", cursor.unwrap_or_default());
        if let Some(page) = self.cache().get_json(req, &key).await {
            return Ok(Some(page));
        }
        self.draw_constellation(req)?;
        match client.links(target, collection, path, limit, cursor).await {
            Ok(page) => {
                self.cache().put_json(req, &key, &page).await;
                Ok(Some(page))
            }
            Err(error) => {
                tracing::debug!(event = "constellation_links_failed", %error, target, "falling back to local rows");
                Ok(None)
            }
        }
    }

    /// Actors who liked or reposted `uri`: Constellation first, local rows
    /// only when Constellation is unavailable (§7.1), or when full indexing
    /// holds every like or repost (the interaction rule). Entries are
    /// `(did, record uri, createdAt)`.
    async fn interaction_actors(
        &self,
        req: &Requester,
        uri: &str,
        collection: &str,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<(Vec<(String, DateTime<Utc>)>, Option<String>), HydrationError> {
        let remote_cursor = cursor.and_then(|c| c.strip_prefix("C:"));
        let group = if collection == NSID_LIKE { FullGroup::Likes } else { FullGroup::Reposts };
        let remote = if cursor.is_some_and(|c| c.starts_with("L:")) || self.interactions().await.local(group) {
            None
        } else {
            self.links_page(req, uri, collection, ".subject.uri", limit, remote_cursor)
                .await
                .map_err(HydrationError::NoBudget)?
        };
        if let Some(page) = remote {
            let mut seen = HashSet::new();
            let actors = page
                .linking_records
                .iter()
                .filter(|r| seen.insert(r.did.clone()))
                .map(|r| (r.did.clone(), tid_timestamp(&r.rkey).unwrap_or_else(Utc::now)))
                .collect();
            return Ok((actors, page.cursor.map(|c| format!("C:{c}"))));
        }
        // One entry per account, at its newest record of the subject, as
        // the counts count accounts (#727).
        let (table, coll) = if collection == NSID_LIKE { ("likes", COLL_LIKE) } else { ("reposts", COLL_REPOST) };
        // Rows of the subject: by its key when it is whole, else by its text
        // in `odd_refs`. `x` is another row of the same subject.
        // A whole subject's key is read first and written into the query as
        // integers, so the planner sees how many rows it names.
        let (rows_of, same_subject) = if matches!(uri_parts(uri), UriParts::Whole { .. }) {
            let key: Option<(Option<i32>, Option<i16>, Option<i64>)> =
                sqlx::query_as("SELECT author, coll, rkey FROM ref_of($1)").bind(uri).fetch_optional(self.pool()).await?;
            let Some((Some(author), Some(subj_coll), Some(rkey))) = key else {
                return Ok((Vec::new(), None));
            };
            (
                format!(
                    "{table} l WHERE $1::text IS NOT NULL AND l.subj_author = {author} AND l.subj_rkey = {rkey} AND l.subj_coll = {subj_coll}"
                ),
                "x.subj_author = l.subj_author AND x.subj_rkey = l.subj_rkey AND x.subj_coll = l.subj_coll".to_string(),
            )
        } else {
            (
                format!(
                    "odd_refs o JOIN {table} l ON l.author = o.author AND l.rkey = o.rkey \
                     WHERE o.tbl = {coll} AND o.slot = 4 AND o.raw = $1 AND l.subj_coll = 0"
                ),
                format!(
                    "x.subj_coll = 0 AND EXISTS (SELECT 1 FROM odd_refs xo WHERE xo.tbl = {coll} AND xo.author = x.author \
                       AND xo.rkey = x.rkey AND xo.slot = 4 AND xo.raw = $1)"
                ),
            )
        };
        let (at, after) = parse_local_cursor(cursor);
        let rows: Vec<(String, String, DateTime<Utc>)> = sqlx::query_as(&format!(
            "SELECT (SELECT d.did FROM dids d WHERE d.id = l.author), at_uri(l.author, {coll}::smallint, l.rkey), l.created_at \
             FROM {rows_of} \
             AND NOT EXISTS (SELECT 1 FROM {table} x WHERE x.author = l.author AND {same_subject} \
               AND (x.created_at, x.rkey) > (l.created_at, l.rkey)) \
             AND ($2::timestamptz IS NULL OR (l.created_at, l.author, l.rkey) < ($2, \
                  COALESCE((SELECT r.author FROM ref_of($3) r), '-2147483648'::integer), \
                  COALESCE((SELECT r.rkey FROM ref_of($3) r), '-9223372036854775808'::bigint))) \
             ORDER BY l.created_at DESC, l.author DESC, l.rkey DESC LIMIT $4"
        ))
        .bind(uri)
        .bind(at)
        .bind(after.unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        let next = (rows.len() == usize::try_from(limit).unwrap_or(usize::MAX))
            .then(|| rows.last().map(|(_, u, t)| local_cursor(*t, u)))
            .flatten();
        Ok((rows.into_iter().map(|(d, _, t)| (d, t)).collect(), next))
    }

    async fn visible_actors(&self, viewer: &Viewer, req: &Requester, actors: Vec<(String, DateTime<Utc>)>) -> Result<(Vec<(String, DateTime<Utc>)>, ProfileContext), sqlx::Error> {
        let dids: Vec<String> = actors.iter().map(|(d, _)| d.clone()).collect();
        let gates = self.gate_many(req, &dids).await?;
        let ctx = self.profile_context(viewer, req, &dids, None, super::Tiers::List).await?;
        let kept = actors
            .into_iter()
            .filter(|(d, _)| {
                !gates.get(d).copied().unwrap_or(Gate::Visible).is_hidden() && !ctx.viewer.blocked_either_way(d)
            })
            .collect();
        Ok((kept, ctx))
    }

    /// `app.bsky.feed.getLikes`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_likes(&self, viewer: &Viewer, req: &Requester, uri: &str, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        if is_private_uri(uri) || self.gate(req, uri).await?.is_hidden() {
            return Ok(Ok(Self::emit(json!({ "uri": uri, "likes": [] }))));
        }
        let (actors, next) = self.interaction_actors(req, uri, NSID_LIKE, limit, cursor).await?;
        let (actors, ctx) = self.visible_actors(viewer, req, actors).await?;
        let likes: Vec<Value> = actors
            .iter()
            .map(|(d, t)| json!({"indexedAt": ts(*t), "createdAt": ts(*t), "actor": ctx.view(d, ProfileKind::View)}))
            .collect();
        let mut out = json!({ "uri": uri, "likes": likes });
        if let Some(c) = next {
            out["cursor"] = json!(c);
        }
        Ok(Ok(Self::emit(out)))
    }

    /// `app.bsky.feed.getRepostedBy`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_reposted_by(&self, viewer: &Viewer, req: &Requester, uri: &str, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        if is_private_uri(uri) || self.gate(req, uri).await?.is_hidden() {
            return Ok(Ok(Self::emit(json!({ "uri": uri, "repostedBy": [] }))));
        }
        let (actors, next) = self.interaction_actors(req, uri, NSID_REPOST, limit, cursor).await?;
        let (actors, ctx) = self.visible_actors(viewer, req, actors).await?;
        let reposted: Vec<Value> = actors.iter().map(|(d, _)| ctx.view(d, ProfileKind::View)).collect();
        let mut out = json!({ "uri": uri, "repostedBy": reposted });
        if let Some(c) = next {
            out["cursor"] = json!(c);
        }
        Ok(Ok(Self::emit(out)))
    }

    /// `app.bsky.feed.getQuotes`: Constellation first over `.embed.record.uri`
    /// and `.embed.record.record.uri`, merged; local `posts_quote` otherwise.
    /// Quoting posts not stored here come from Slingshot.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_quotes(&self, viewer: &Viewer, req: &Requester, uri: &str, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        if is_private_uri(uri) || self.gate(req, uri).await?.is_hidden() {
            return Ok(Ok(Self::emit(json!({ "uri": uri, "posts": [] }))));
        }
        let (c1, c2) = cursor
            .and_then(|c| c.strip_prefix("C:"))
            .and_then(|c| c.split_once('|'))
            .map_or((None, None), |(a, b)| ((!a.is_empty()).then_some(a), (!b.is_empty()).then_some(b)));
        let mut uris: Vec<String> = Vec::new();
        let mut next: Option<String> = None;
        let remote = if cursor.is_some_and(|c| c.starts_with("L:")) || self.interactions().await.local(FullGroup::Posts) {
            None
        } else {
            // No budget for either listing is a 429 for the page: a partial
            // page would lose the other listing's cursor.
            let a = if cursor.is_none() || c1.is_some() {
                self.links_page(req, uri, NSID_POST, ".embed.record.uri", limit, c1)
                    .await
                    .map_err(HydrationError::NoBudget)?
            } else {
                None
            };
            let b = if cursor.is_none() || c2.is_some() {
                self.links_page(req, uri, NSID_POST, ".embed.record.record.uri", limit, c2)
                    .await
                    .map_err(HydrationError::NoBudget)?
            } else {
                None
            };
            (a.is_some() || b.is_some()).then_some((a, b))
        };
        if let Some((a, b)) = remote {
            for page in [&a, &b].into_iter().flatten() {
                for r in &page.linking_records {
                    let u = format!("at://{}/{}/{}", r.did, r.collection, r.rkey);
                    if !uris.contains(&u) {
                        uris.push(u);
                    }
                }
            }
            let na = a.and_then(|p| p.cursor).unwrap_or_default();
            let nb = b.and_then(|p| p.cursor).unwrap_or_default();
            if !na.is_empty() || !nb.is_empty() {
                next = Some(format!("C:{na}|{nb}"));
            }
        } else {
            let (at, after) = parse_local_cursor(cursor);
            // The quoting posts: by the quoted record's key when it is whole
            // (read first and written into the query as integers, so the
            // planner sees how many rows it names), else by its text in
            // `odd_refs`.
            let rows_of = match self.whole_key(uri).await? {
                Some((author, coll, rkey)) => {
                    format!("posts p WHERE $1::text IS NOT NULL AND p.quote_author = {author} AND p.quote_rkey = {rkey} AND p.quote_coll = {coll}")
                }
                None => "odd_refs o JOIN posts p ON p.author = o.author AND p.rkey = o.rkey \
                         WHERE o.tbl = 1 AND o.slot = 3 AND o.raw = $1 AND p.quote_coll = 0"
                    .to_string(),
            };
            let rows: Vec<(String, DateTime<Utc>)> = sqlx::query_as(&format!(
                "SELECT {}, p.created_at FROM {rows_of} AND {} \
                 ORDER BY p.created_at DESC, p.author DESC, p.rkey DESC LIMIT $4",
                crate::db::posts::uri_sql("p"),
                crate::db::posts::post_beyond("p", "<", 2, 3),
            ))
            .bind(uri)
            .bind(at)
            .bind(after.unwrap_or_default())
            .bind(i64::from(limit))
            .fetch_all(self.pool())
            .await?;
            if rows.len() == usize::try_from(limit).unwrap_or(usize::MAX)
                && let Some((u, t)) = rows.last()
            {
                next = Some(local_cursor(*t, u));
            }
            uris = rows.into_iter().map(|(u, _)| u).collect();
        }
        let ctx = self.post_context(viewer, req, &uris, CountMode::List).await?;
        let listable = |u: &&String| {
            ctx.gates.get(*u).copied().unwrap_or(Gate::Visible).listable() && !ctx.author_blocked(uri_author(u).unwrap_or_default())
        };
        // Quoting posts not stored here are fetched from Slingshot through
        // the read-time cache, at most `limit` per page (design-v3 §11 G-7).
        let missing: Vec<String> = uris
            .iter()
            .filter(listable)
            .filter(|u| ctx.post_view(u).is_none())
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .cloned()
            .collect();
        let mut remote: HashMap<String, Value> = HashMap::new();
        if !missing.is_empty() {
            let fetched = Value::Array(self.upstream().post_records(req, &missing).await);
            let (normalized, _, gates) = self.normalized(viewer, req, fetched).await?;
            if let Value::Array(views) = normalized {
                for v in views {
                    if let Some(u) = v.get("uri").and_then(Value::as_str).map(str::to_string)
                        && gates.listable(&u)
                    {
                        remote.insert(u, v);
                    }
                }
            }
        }
        let posts: Vec<Value> = uris
            .iter()
            .filter(listable)
            .filter_map(|u| ctx.post_view(u).or_else(|| remote.remove(u)))
            .collect();
        let mut out = json!({ "uri": uri, "posts": posts });
        if let Some(c) = next {
            out["cursor"] = json!(c);
        }
        Ok(Ok(Self::emit(out)))
    }

    /// `app.bsky.feed.getActorLikes` (design-v3 §5.4): the posts the caller
    /// liked, newest like first. `actor` must be the caller. A liked post
    /// that is gone, hidden, or by an author with a block is left out.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_actor_likes(&self, viewer: &Viewer, req: &Requester, actor: &str, limit: u32, cursor: Option<&str>) -> ViewResult<Value> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(Err(ViewError::new("AuthRequired", "Authentication required")));
        };
        if self.resolve_actor(req, actor).await?.as_deref() != Some(me) {
            return Ok(Err(ViewError::new("InvalidRequest", "actor must be the requesting account")));
        }
        let (at, after) = parse_local_cursor(cursor);
        let rows: Vec<(String, Option<String>, DateTime<Utc>)> = sqlx::query_as(
            "SELECT at_uri(l.author, 2::smallint, l.rkey), \
               ref_text(l.subj_author, l.subj_coll, l.subj_rkey, 2::smallint, l.author, l.rkey, 4::smallint), l.created_at \
             FROM likes l WHERE l.author = (SELECT id FROM dids WHERE did = $1) \
               AND ($2::timestamptz IS NULL OR (l.created_at, l.rkey) < ($2, \
                    COALESCE((SELECT r.rkey FROM ref_of($3) r), '-9223372036854775808'::bigint))) \
             ORDER BY l.created_at DESC, l.rkey DESC LIMIT $4",
        )
        .bind(me)
        .bind(at)
        .bind(after.unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await?;
        let next = (rows.len() == usize::try_from(limit).unwrap_or(usize::MAX))
            .then(|| rows.last().map(|(like, _, t)| local_cursor(*t, like)))
            .flatten();
        let mut uris: Vec<String> = Vec::new();
        for (_, subject, _) in rows {
            if let Some(subject) = subject
                && !is_private_uri(&subject)
                && !uris.contains(&subject)
            {
                uris.push(subject);
            }
        }
        let ctx = self.post_context(viewer, req, &uris, CountMode::List).await?;
        let listable = |u: &&String| {
            ctx.gates.get(*u).copied().unwrap_or(Gate::Visible).listable() && !ctx.author_blocked(uri_author(u).unwrap_or_default())
        };
        // Liked posts not stored here come from Slingshot through the
        // read-time cache, at most `limit` per page.
        let missing: Vec<String> = uris
            .iter()
            .filter(listable)
            .filter(|u| ctx.post_view(u).is_none())
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .cloned()
            .collect();
        let mut remote: HashMap<String, Value> = HashMap::new();
        if !missing.is_empty() {
            let fetched = Value::Array(self.upstream().post_records(req, &missing).await);
            let (normalized, _, gates) = self.normalized(viewer, req, fetched).await?;
            if let Value::Array(views) = normalized {
                for v in views {
                    if let Some(u) = v.get("uri").and_then(Value::as_str).map(str::to_string)
                        && gates.listable(&u)
                    {
                        remote.insert(u, v);
                    }
                }
            }
        }
        let feed: Vec<Value> = uris
            .iter()
            .filter(listable)
            .filter_map(|u| ctx.post_view(u).or_else(|| remote.remove(u)))
            .map(|post| json!({ "post": post }))
            .collect();
        let mut out = json!({ "feed": feed });
        if let Some(c) = next {
            out["cursor"] = json!(c);
        }
        Ok(Ok(Self::emit(out)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::hydration::testing::{actor, exec, hydrator, post};
    use crate::test_support::fresh_db;

    const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

    #[test]
    fn tids_and_cursors() {
        let t = tid_timestamp("3jzfcijpj2z2a").expect("tid");
        assert!(t.timestamp() > 1_600_000_000 && t.timestamp() < 1_800_000_000, "{t}");
        assert_eq!(tid_timestamp("self"), None);
        let now = Utc::now();
        let c = local_cursor(now, "at://x/y/z");
        let (at, uri) = parse_local_cursor(Some(&c));
        assert_eq!(uri.as_deref(), Some("at://x/y/z"));
        assert_eq!(at.map(|a| a.timestamp_micros()), Some(now.timestamp_micros()));
        assert_eq!(parse_local_cursor(Some("C:abc")), (None, None));
        assert_eq!(clamp_limit(Some(500)), 100);
        assert_eq!(clamp_limit(None), 50);
    }

    fn sets() -> ScopeSets {
        let mut s = ScopeSets::default();
        for d in [ALICE, BOB] {
            s.scope.insert(d.into());
            s.members.insert(d.into());
        }
        s
    }

    /// A Constellation whose `/links` answers `records` for `path`, and an
    /// empty page for any other path.
    async fn fake_links(path: &'static str, records: Value) -> String {
        use axum::extract::Query;
        use axum::routing::get;

        let router = axum::Router::new().route(
            "/links",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let records = if q.get("path").map(String::as_str) == Some(path) { records.clone() } else { json!([]) };
                async move { axum::Json(json!({"total": 0, "linking_records": records})) }
            }),
        );
        crate::test_support::serve_fake(router).await
    }

    /// design-v3 §11 G-3: an in-scope author's feed continues from a PDS
    /// that lists newest first.
    #[tokio::test]
    async fn an_in_scope_author_feed_continues_from_a_descending_pds() {
        use std::sync::Arc;

        use crate::hydration::testing::{FixedUpstream, hydrator_with};

        let Some(db) = fresh_db("hydration_author_feed_handover").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        post(p, ALICE, "3kbbbbbbbbbb2", "newer", None, None).await;
        post(p, ALICE, "3kaaaaaaaaaa2", "oldest stored", None, None).await;
        let anon = Viewer::anonymous();
        let req = Requester::test();

        // A PDS that lists oldest first, or whose order is unknown: the
        // feed ends with the local rows.
        let h = hydrator_with(p, sets(), Arc::new(FixedUpstream::default()));
        let page = h.get_author_feed(&anon, &req, ALICE, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert_eq!(page.inner()["feed"].as_array().map(Vec::len), Some(2));
        assert!(page.inner().get("cursor").is_none());

        // A PDS that lists newest first: the feed hands over below the
        // oldest stored record of each collection.
        let handover = "P:3kaaaaaaaaaa2:".to_string();
        let older = format!("at://{ALICE}/{NSID_POST}/3jzzzzzzzzzz2");
        let mut up = FixedUpstream {
            descending: true,
            ..FixedUpstream::default()
        };
        up.feeds.insert(
            (ALICE.to_string(), Some(handover.clone())),
            json!({"feed": [{"post": {"$type": "app.bsky.feed.defs#postView", "uri": older, "cid": "bafyold",
                "author": {"did": ALICE, "handle": "alice.test", "viewer": {}, "labels": []},
                "record": {"$type": NSID_POST, "text": "older, from the PDS", "createdAt": "2025-01-01T00:00:00Z"},
                "indexedAt": "2025-01-01T00:00:00Z", "viewer": {}, "labels": []}}],
                "cursor": "P:3jzzzzzzzzzz2:"}),
        );
        let h = hydrator_with(p, sets(), Arc::new(up));
        let page = h.get_author_feed(&anon, &req, ALICE, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert_eq!(page.inner()["cursor"], json!(handover));
        let next = h
            .get_author_feed(&anon, &req, ALICE, 50, Some(&handover), "posts_with_replies", false)
            .await
            .expect("db")
            .expect("view");
        assert_eq!(next.inner()["feed"][0]["post"]["uri"], json!(older));
        assert_eq!(next.inner()["cursor"], "P:3jzzzzzzzzzz2:");
        // Past the end of the PDS listing: an empty page and no cursor.
        let end = h
            .get_author_feed(&anon, &req, ALICE, 50, Some("P:3jzzzzzzzzzz2:"), "posts_with_replies", false)
            .await
            .expect("db")
            .expect("view");
        assert_eq!(end.inner(), &json!({"feed": []}));
        // A full local page keeps its local cursor.
        let page = h.get_author_feed(&anon, &req, ALICE, 1, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert!(page.inner()["cursor"].as_str().is_some_and(|c| c.starts_with("L:")));
        db.drop_db().await;
    }

    /// The `P:` handoff's reposts part is the lowest TID key: a repost whose
    /// key is not a TID sorts nowhere in a PDS listing, so it is passed over.
    #[tokio::test]
    async fn the_handoff_takes_tid_keys_only() {
        use std::sync::Arc;

        use crate::hydration::testing::{FixedUpstream, hydrator_with};

        let Some(db) = fresh_db("hydration_handoff_tid_keys").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        post(p, ALICE, "3kbbbbbbbbbb2", "mine", None, None).await;
        let theirs = post(p, BOB, "3kcccccccccc2", "theirs", None, None).await;
        for rkey in ["3kaaaaaaaaaa3", "2aaa"] {
            let repost = crate::test_support::interactions::repost(p, ALICE, rkey, &theirs).await;
            crate::test_support::posts::put_feed_item(p, &repost, &theirs, "repost", Utc::now()).await;
        }
        let up = FixedUpstream { descending: true, ..FixedUpstream::default() };
        let h = hydrator_with(p, sets(), Arc::new(up));
        let page = h.get_author_feed(&Viewer::anonymous(), &Requester::test(), ALICE, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert_eq!(page.inner()["feed"].as_array().map(Vec::len), Some(3));
        assert_eq!(page.inner()["cursor"], json!("P:3kbbbbbbbbbb2:3kaaaaaaaaaa3"));
        db.drop_db().await;
    }

    /// With no Constellation, `getQuotes` finds the posts quoting a record
    /// whole by its key and an odd one by its text; a reply to a post's
    /// threadgate (which shares the post's key) is not one of the post's
    /// replies.
    #[tokio::test]
    async fn local_quotes_and_replies_match_the_collection() {
        let Some(db) = fresh_db("hydration_local_quotes").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let quoted = post(p, ALICE, "3kaaaaaaaaaa2", "quoted", None, None).await;
        let odd = format!("at://{ALICE}/com.example.thing/3kaaaaaaaaaa2");
        let quote = |rkey: &'static str, target: &str| {
            let record = json!({"$type": NSID_POST, "text": "a quote", "createdAt": "2026-09-26T12:00:00.000Z",
                "embed": {"$type": "app.bsky.embed.record", "record": {"uri": target, "cid": "bafyq"}}});
            async move { crate::hydration::testing::post_record(p, BOB, rkey, &record).await }
        };
        let of_post = quote("3kaaaaaaaaaa3", &quoted).await;
        let of_odd = quote("3kaaaaaaaaaa4", &odd).await;
        let gate = format!("at://{ALICE}/app.bsky.feed.threadgate/3kaaaaaaaaaa2");
        let reply = post(p, BOB, "3kaaaaaaaaaa5", "a reply", Some(&quoted), Some(&quoted)).await;
        post(p, BOB, "3kaaaaaaaaaa6", "to the gate", Some(&gate), Some(&quoted)).await;
        let h = hydrator(p, sets());
        let (anon, req) = (Viewer::anonymous(), Requester::test());
        let uris = |v: &Value| -> Vec<String> { v["posts"].as_array().expect("posts").iter().map(|x| x["uri"].as_str().expect("uri").to_string()).collect() };
        let q = h.get_quotes(&anon, &req, &quoted, 50, None).await.expect("db").expect("view");
        assert_eq!(uris(q.inner()), [of_post]);
        let q = h.get_quotes(&anon, &req, &odd, 50, None).await.expect("db").expect("view");
        assert_eq!(uris(q.inner()), [of_odd]);
        let thread = h.get_post_thread(&anon, &req, &quoted, 6, 20).await.expect("db").expect("view");
        let replies: Vec<&str> = thread.inner()["thread"]["replies"].as_array().expect("replies").iter().filter_map(|r| r["post"]["uri"].as_str()).collect();
        assert_eq!(replies, [reply.as_str()]);
        db.drop_db().await;
    }

    /// design-v3 §11 G-7: quoting posts not stored here come from Slingshot.
    #[tokio::test]
    async fn get_quotes_fetches_quoting_posts_it_does_not_store() {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        use crate::hydration::testing::{FixedUpstream, hydrator_full};

        let Some(db) = fresh_db("hydration_quotes_upstream").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let subject = post(p, ALICE, "subject", "the quoted post", None, None).await;
        let local = post(p, BOB, "localquote", "bob quotes", None, None).await;
        let outsider = "did:plc:oooooooooooooooooooooooo";
        let far = format!("at://{outsider}/{NSID_POST}/farquote");
        let gone = format!("at://{outsider}/{NSID_POST}/gone");
        let base = fake_links(
            ".embed.record.uri",
            json!([
                {"did": outsider, "collection": NSID_POST, "rkey": "farquote"},
                {"did": BOB, "collection": NSID_POST, "rkey": "localquote"},
                {"did": outsider, "collection": NSID_POST, "rkey": "gone"},
            ]),
        )
        .await;
        let mut up = FixedUpstream::default();
        up.posts.insert(
            far.clone(),
            json!({"$type": "app.bsky.feed.defs#postView", "uri": far, "cid": "bafyfar",
                   "author": {"did": outsider, "handle": "far.example", "viewer": {}, "labels": []},
                   "record": {"$type": NSID_POST, "text": "a far quote", "createdAt": "2026-09-26T00:00:00Z"},
                   "indexedAt": "2026-09-26T00:00:00Z", "viewer": {}, "labels": []}),
        );
        let up = Arc::new(up);
        let h = hydrator_full(p, sets(), up.clone(), Some(&base));
        let req = Requester::test();
        let out = h.get_quotes(&Viewer::anonymous(), &req, &subject, 50, None).await.expect("db").expect("view");
        let uris: Vec<&str> = out.inner()["posts"].as_array().expect("posts").iter().filter_map(|v| v["uri"].as_str()).collect();
        // Listing order; the record nobody has is left out.
        assert_eq!(uris, [far.as_str(), local.as_str()]);
        assert_eq!(out.inner()["posts"][0]["record"]["text"], "a far quote");
        assert_eq!(up.calls.load(Ordering::SeqCst), 1, "one batch for the posts not stored here");
        let _ = gone;
        db.drop_db().await;
    }

    #[test]
    fn media_classifier() {
        let of = |embed: Value| media_type(&json!({"$type": NSID_POST, "embed": embed}));
        assert_eq!(of(json!({"$type": "app.bsky.embed.images"})), Some("images"));
        assert_eq!(of(json!({"$type": "app.bsky.embed.video"})), Some("video"));
        assert_eq!(of(json!({"$type": "app.bsky.embed.gallery"})), Some("gallery"));
        assert_eq!(of(json!({"$type": "app.bsky.embed.external"})), None);
        assert_eq!(of(json!({"$type": "app.bsky.embed.record"})), None);
        let with = |media: &str| of(json!({"$type": "app.bsky.embed.recordWithMedia", "media": {"$type": media}}));
        assert_eq!(with("app.bsky.embed.gallery"), Some("gallery"));
        assert_eq!(with("app.bsky.embed.video"), Some("video"));
        assert_eq!(with("app.bsky.embed.external"), None);
        assert_eq!(media_type(&json!({"$type": NSID_POST, "text": "plain"})), None);
    }

    /// design-v3 §8.4 and §11 G-2: gallery views, and the media and video
    /// filters of `getAuthorFeed`.
    /// B-42: a quote its target's author detached renders as `viewDetached`.
    #[tokio::test]
    async fn a_detached_quote_shows_no_record() {
        let Some(db) = fresh_db("hydration_detached_quote").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let quoted = post(p, ALICE, "3kaaaaaaaaaa2", "original", None, None).await;
        let detached = post(p, BOB, "3kaaaaaaaaaa3", "detached quote", None, None).await;
        let kept = post(p, BOB, "3kaaaaaaaaaa4", "kept quote", None, None).await;
        for quoting in [&detached, &kept] {
            let embed = json!({"$type": "app.bsky.embed.record", "record": {"uri": quoted, "cid": "bafyq"}});
            crate::test_support::posts::edit(p, quoting, |r| r["embed"] = embed).await;
        }
        // The valid gate detaches one quote. A gate under another record
        // key names the other, and is ignored.
        for (rkey, names) in [("3kaaaaaaaaaa2", &detached), ("3kaaaaaaaaaa7", &kept)] {
            crate::test_support::records::postgate(p, ALICE, rkey, &quoted, None, &[names.as_str()]).await;
        }
        let h = hydrator(p, ScopeSets::default());
        let v = h.get_posts(&Viewer::anonymous(), &Requester::test(), &[detached.clone(), kept.clone()]).await.expect("db").expect("view");
        let posts = v.inner()["posts"].as_array().expect("posts");
        assert_eq!(
            posts[0]["embed"]["record"],
            json!({"$type": "app.bsky.embed.record#viewDetached", "uri": quoted, "detached": true})
        );
        assert_eq!(posts[1]["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
        db.drop_db().await;
    }

    #[tokio::test]
    async fn feed_items_carry_their_place_in_the_authors_thread() {
        let Some(db) = fresh_db("hydration_op_thread").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let one = post(p, BOB, "3kaaaaaaaaaa2", "one", None, None).await;
        let two = post(p, BOB, "3kaaaaaaaaaa3", "two", Some(&one), Some(&one)).await;
        let three = post(p, BOB, "3kaaaaaaaaaa4", "three", Some(&two), Some(&one)).await;
        // Off the run: a later second reply by Bob to the root, and a reply
        // by someone else.
        let aside = post(p, BOB, "3kaaaaaaaaaa5", "aside", Some(&one), Some(&one)).await;
        post(p, ALICE, "3kaaaaaaaaaa6", "hello", Some(&one), Some(&one)).await;
        let alone = post(p, BOB, "3kaaaaaaaaaa7", "alone", None, None).await;
        let h = hydrator(p, sets());
        let place = |v: &Value, uri: &str| -> (Option<Value>, Option<Value>) {
            let item = v["feed"].as_array().expect("feed").iter().find(|i| i["post"]["uri"] == uri).expect("item");
            (item.get("opThreadPostIndex").cloned(), item.get("opThreadPostCount").cloned())
        };
        let feed = h.get_author_feed(&Viewer::anonymous(), &Requester::test(), BOB, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        for (uri, index) in [(&one, 1), (&two, 2), (&three, 3)] {
            assert_eq!(place(feed.inner(), uri), (Some(json!(index)), Some(json!(3))), "{uri}");
        }
        assert_eq!(place(feed.inner(), &aside), (None, None));
        assert_eq!(place(feed.inner(), &alone), (None, None));
        // A run longer than `op_thread.max_walk` (4 here) is not worked out.
        let four = post(p, BOB, "3kaaaaaaaaaa8", "four", Some(&three), Some(&one)).await;
        post(p, BOB, "3kaaaaaaaaaa9", "five", Some(&four), Some(&one)).await;
        let feed = h.get_author_feed(&Viewer::anonymous(), &Requester::test(), BOB, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        for uri in [&one, &three, &four] {
            assert_eq!(place(feed.inner(), uri), (None, None), "{uri}");
        }
        db.drop_db().await;
    }

    /// design-v3 §5.4: a member's own likes, without blocked authors.
    #[tokio::test]
    async fn actor_likes_are_the_callers_own() {
        let Some(db) = fresh_db("hydration_actor_likes").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let first = post(p, BOB, "3kaaaaaaaaaa2", "first", None, None).await;
        let second = post(p, BOB, "3kaaaaaaaaaa3", "second", None, None).await;
        for (n, subject) in [(1, &first), (2, &second)] {
            let rkey = n.to_string();
            crate::test_support::interactions::Interaction::like(ALICE, &rkey, subject)
                .cid("bafy")
                .at(chrono::Utc::now() + chrono::TimeDelta::seconds(n))
                .put(p)
                .await;
        }
        // Alice is a member: her handle resolves locally (§11 G-9).
        let mut members = ScopeSets::default();
        members.members.insert(ALICE.into());
        let h = hydrator(p, members);
        let me = Viewer {
            did: Some(ALICE.into()),
            hydrate: true,
        };
        let req = Requester::test();
        let uris = |v: &Value| -> Vec<String> {
            v["feed"].as_array().expect("feed").iter().map(|i| i["post"]["uri"].as_str().expect("uri").to_string()).collect()
        };
        // Newest like first; by handle too; no per-item cursor.
        let l = h.get_actor_likes(&me, &req, "alice.test", 50, None).await.expect("db").expect("view");
        assert_eq!(uris(l.inner()), [second.clone(), first.clone()]);
        assert!(l.inner()["feed"][0].get("cursor").is_none());
        assert_eq!(l.inner()["feed"][0]["post"]["viewer"]["like"].as_str().map(|s| s.contains("/app.bsky.feed.like/")), Some(true));
        // Someone else's likes are not served.
        let e = h.get_actor_likes(&me, &req, BOB, 50, None).await.expect("db").expect_err("other");
        assert!(e.message.contains("requesting account"));
        // Paging.
        let page = h.get_actor_likes(&me, &req, ALICE, 1, None).await.expect("db").expect("view");
        let cursor = page.inner()["cursor"].as_str().expect("cursor").to_string();
        let rest = h.get_actor_likes(&me, &req, ALICE, 1, Some(&cursor)).await.expect("db").expect("view");
        assert_eq!(uris(rest.inner()), std::slice::from_ref(&first));
        // A block with the author leaves the post out.
        crate::test_support::graph::block(p, BOB, ALICE, "1").await;
        let l = h.get_actor_likes(&me, &req, ALICE, 50, None).await.expect("db").expect("view");
        assert_eq!(l.inner()["feed"], json!([]));
        db.drop_db().await;
    }

    #[tokio::test]
    async fn gallery_views_and_media_filters() {
        let Some(db) = fresh_db("hydration_gallery").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let blob = |cid: &str| json!({"$type": "blob", "ref": {"$link": cid}, "mimeType": "image/png", "size": 1});
        let gallery = json!({"$type": "app.bsky.embed.gallery", "items": [
            {"$type": "app.bsky.embed.gallery#image", "image": blob("bafyg1"), "alt": "one",
             "aspectRatio": {"width": 4, "height": 3}},
            // Missing its required aspectRatio: dropped, not invented.
            {"$type": "app.bsky.embed.gallery#image", "image": blob("bafyg2"), "alt": "no ratio"},
            // Another item type: skipped.
            {"$type": "app.example.other#thing", "image": blob("bafyg3"), "alt": "x",
             "aspectRatio": {"width": 1, "height": 1}},
        ]});
        let plain = post(p, BOB, "3kaaaaaaaaaa2", "plain", None, None).await;
        let images = post(p, BOB, "3kaaaaaaaaaa3", "images", None, None).await;
        let video = post(p, BOB, "3kaaaaaaaaaa4", "video", None, None).await;
        let with_gallery = post(p, BOB, "3kaaaaaaaaaa5", "gallery", None, None).await;
        let quote_gallery = post(p, BOB, "3kaaaaaaaaaa6", "quote with gallery", None, None).await;
        let set = |uri: String, embed: Value| async move {
            crate::test_support::posts::edit(p, &uri, |r| r["embed"] = embed).await;
        };
        set(images.clone(), json!({"$type": "app.bsky.embed.images", "images": [{"image": blob("bafyi1"), "alt": "i"}]})).await;
        set(video.clone(), json!({"$type": "app.bsky.embed.video", "video": blob("bafyv1")})).await;
        set(with_gallery.clone(), gallery.clone()).await;
        set(
            quote_gallery.clone(),
            json!({"$type": "app.bsky.embed.recordWithMedia",
                   "record": {"$type": "app.bsky.embed.record", "record": {"uri": plain, "cid": "bafyplain"}},
                   "media": gallery}),
        )
        .await;
        let h = hydrator(p, sets());
        let anon = Viewer::anonymous();
        let req = Requester::test();

        let v = h.get_posts(&anon, &req,&[with_gallery.clone(), quote_gallery.clone()]).await.expect("db").expect("view");
        let posts = v.inner()["posts"].as_array().expect("posts");
        let view = &posts[0]["embed"];
        assert_eq!(view["$type"], "app.bsky.embed.gallery#view");
        assert_eq!(view["items"].as_array().map(Vec::len), Some(1));
        let item = &view["items"][0];
        assert_eq!(item["$type"], "app.bsky.embed.gallery#viewImage");
        assert_eq!(item["alt"], "one");
        assert_eq!(item["aspectRatio"], json!({"width": 4, "height": 3}));
        let url = format!("https://pds.example.com/xrpc/com.atproto.sync.getBlob?did={BOB}&cid=bafyg1");
        assert_eq!((&item["thumbnail"], &item["fullsize"]), (&json!(url), &json!(url)));
        assert!(item.get("thumb").is_none());
        // recordWithMedia with gallery media keeps the quoted record.
        let rwm = &posts[1]["embed"];
        assert_eq!(rwm["$type"], "app.bsky.embed.recordWithMedia#view");
        assert_eq!(rwm["media"]["$type"], "app.bsky.embed.gallery#view");
        assert_eq!(rwm["record"]["record"]["uri"], json!(plain));
        // A public post's video follows `[video] playback`: the CDN by
        // default (private-video-pds design; a private post's never does).
        let v = h.get_posts(&anon, &req, std::slice::from_ref(&video)).await.expect("db").expect("view");
        let cdn = format!("https://video.bsky.app/watch/did%3Aplc%3A{}/bafyv1", &BOB[8..]);
        assert_eq!(v.inner()["posts"][0]["embed"]["playlist"], format!("{cdn}/playlist.m3u8"));
        assert_eq!(v.inner()["posts"][0]["embed"]["thumbnail"], format!("{cdn}/thumbnail.jpg"));

        let uris = |filter: &'static str| {
            let h = &h;
            let anon = &anon;
            let req = &req;
            async move {
                let feed = h.get_author_feed(anon, req, BOB, 50, None, filter, false).await.expect("db").expect("view");
                let mut uris: Vec<String> = feed.inner()["feed"]
                    .as_array()
                    .expect("feed")
                    .iter()
                    .map(|i| i["post"]["uri"].as_str().expect("uri").to_string())
                    .collect();
                uris.sort();
                uris
            }
        };
        // Gallery counts as media, directly and inside recordWithMedia;
        // video is its own filter.
        assert_eq!(uris("posts_with_media").await, [images, with_gallery, quote_gallery]);
        assert_eq!(uris("posts_with_video").await, [video]);
        assert_eq!(uris("posts_with_replies").await.len(), 5);
        db.drop_db().await;
    }

    /// A post this AppView saw deleted is not fetched from upstream, whose
    /// copy can outlive the delete (Phase B, 2026-10-14); one it holds no
    /// tombstone for still is.
    #[tokio::test]
    async fn get_posts_does_not_fetch_a_deleted_post_upstream() {
        let Some(db) = fresh_db("hydration_get_posts_tombstoned").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        let deleted = format!("at://{ALICE}/{NSID_POST}/3kdeleted222");
        let elsewhere = format!("at://{ALICE}/{NSID_POST}/3kelsewhere2");
        let view = |uri: &str| {
            json!({"$type": "app.bsky.feed.defs#postView", "uri": uri, "cid": "bafyup",
                "author": {"did": ALICE, "handle": "alice.test", "viewer": {}, "labels": []},
                "record": {"$type": NSID_POST, "text": "upstream copy", "createdAt": "2026-10-14T00:00:00Z"},
                "indexedAt": "2026-10-14T00:00:00Z", "viewer": {}, "labels": []})
        };
        let mut up = crate::hydration::testing::FixedUpstream::default();
        up.posts.insert(deleted.clone(), view(&deleted));
        up.posts.insert(elsewhere.clone(), view(&elsewhere));
        crate::test_support::posts::tombstone(p, &deleted, "3kaaaaaaaaaa9").await;
        let h = crate::hydration::testing::hydrator_with(p, sets(), std::sync::Arc::new(up));
        let v = h
            .get_posts(&Viewer::anonymous(), &Requester::test(), &[deleted.clone(), elsewhere.clone()])
            .await
            .expect("db")
            .expect("view");
        let uris: Vec<&str> = v.inner()["posts"].as_array().expect("posts").iter().filter_map(|x| x["uri"].as_str()).collect();
        assert_eq!(uris, [elsewhere.as_str()]);
        db.drop_db().await;
    }

    /// Self-labels: a stored post's record self-labels
    /// show in its view's `labels` (src its author), as on Bluesky's
    /// AppView, on the post and on a quote of it; a post without any has
    /// none.
    #[tokio::test]
    async fn record_self_labels_show_in_the_view() {
        let Some(db) = fresh_db("hydration_self_labels").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let marked = post(p, BOB, "3kself222222", "spicy", None, None).await;
        let plain = post(p, BOB, "3kplain22222", "plain", None, None).await;
        crate::test_support::posts::edit(p, &marked, |r| {
            r["labels"] = json!({"$type": "com.atproto.label.defs#selfLabels", "values": [{"val": "porn"}]});
        })
        .await;
        let h = hydrator(p, sets());
        let v = h.get_posts(&Viewer::anonymous(), &Requester::test(), &[marked.clone(), plain.clone()]).await.expect("db").expect("view");
        let posts = v.inner()["posts"].as_array().expect("posts");
        let by_uri = |u: &str| posts.iter().find(|x| x["uri"] == u).expect("post");
        let labels = by_uri(&marked)["labels"].as_array().expect("labels").clone();
        assert_eq!(labels.len(), 1, "{labels:?}");
        assert_eq!((labels[0]["src"].as_str(), labels[0]["val"].as_str(), labels[0]["uri"].as_str()), (Some(BOB), Some("porn"), Some(marked.as_str())));
        assert!(by_uri(&plain)["labels"].as_array().is_some_and(Vec::is_empty));
        db.drop_db().await;
    }

    #[tokio::test]
    async fn local_labels_are_emitted_and_enforced() {
        let Some(db) = fresh_db("hydration_labels").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let taken = post(p, BOB, "3ktaken22222", "taken down", None, None).await;
        let hidden = post(p, BOB, "3khidden2222", "hidden", None, None).await;
        let nsfw = post(p, BOB, "3knsfw222222", "informational", None, None).await;
        let reply = post(p, ALICE, "3kreply22222", "graphic", Some(&nsfw), Some(&nsfw)).await;
        for (subject, val) in [(&taken, "!takedown"), (&hidden, "!hide"), (&nsfw, "porn"), (&reply, "graphic-media")] {
            exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{subject}', '{val}')")).await;
        }
        exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{BOB}', 'nudity')")).await;
        let h = hydrator(p, sets());
        let anon = Viewer::anonymous();
        let req = Requester::test();
        let label_vals = |v: &Value| -> Vec<String> {
            v["labels"].as_array().into_iter().flatten().filter_map(|l| l["val"].as_str().map(str::to_string)).collect()
        };

        // Direct fetch: !takedown is not found; !hide is returned with its
        // label; informational labels ride along on post and author.
        let v = h.get_posts(&anon, &req,&[taken.clone(), hidden.clone(), nsfw.clone()]).await.expect("db").expect("view");
        let posts = v.inner()["posts"].as_array().expect("posts");
        let uris: Vec<&str> = posts.iter().filter_map(|x| x["uri"].as_str()).collect();
        assert_eq!(uris, [hidden.as_str(), nsfw.as_str()], "!takedown is omitted even from a direct fetch");
        assert_eq!(label_vals(&posts[0]), ["!hide"]);
        assert_eq!(label_vals(&posts[1]), ["porn"]);
        assert_eq!(label_vals(&posts[1]["author"]), ["nudity"]);
        let l = &posts[1]["labels"][0];
        assert_eq!((l["src"].as_str(), l["uri"].as_str()), (Some(crate::hydration::testing::LABELER), Some(nsfw.as_str())));
        assert!(l["cts"].is_string());

        // Lists: both !takedown and !hide are omitted; informational stays.
        let feed = h.get_author_feed(&anon, &req,BOB, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        let listed: Vec<&str> = feed.inner()["feed"].as_array().expect("feed").iter().filter_map(|i| i["post"]["uri"].as_str()).collect();
        assert_eq!(listed, [nsfw.as_str()]);
        assert_eq!(label_vals(&feed.inner()["feed"][0]["post"]), ["porn"]);

        // Profiles and threads carry labels too.
        let profile = h.get_profile(&anon, &req, BOB).await.expect("db").expect("view");
        assert_eq!(label_vals(profile.inner()), ["nudity"]);
        let thread = h.get_post_thread(&anon, &req,&nsfw, 6, 20).await.expect("db").expect("view");
        assert_eq!(label_vals(&thread.inner()["thread"]["post"]), ["porn"]);
        assert_eq!(label_vals(&thread.inner()["thread"]["replies"][0]["post"]), ["graphic-media"]);
        let e = h.get_post_thread(&anon, &req,&taken, 6, 20).await.expect("db").expect_err("taken down");
        assert_eq!(e.error, "NotFound");

        // A takedown on the author hides the profile and every post.
        exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{BOB}', '!takedown')")).await;
        let e = h.get_profile(&anon, &req, BOB).await.expect("db").expect_err("taken down");
        assert_eq!(e.error, "AccountTakedown");
        let v = h.get_posts(&anon, &req,std::slice::from_ref(&nsfw)).await.expect("db").expect("view");
        assert_eq!(v.inner()["posts"], json!([]));
        db.drop_db().await;
    }

    #[tokio::test]
    async fn posts_author_feed_and_timeline() {
        let Some(db) = fresh_db("hydration_feed").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        exec(p, "INSERT INTO members (did, source, ready_at) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'admin', now())").await;
        let root = post(p, BOB, "3kaaaaaaaaaa2", "root", None, None).await;
        let reply = post(p, ALICE, "3kaaaaaaaaaa3", "reply", Some(&root), Some(&root)).await;
        let hidden = post(p, BOB, "3kaaaaaaaaaa4", "hidden", None, None).await;
        exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{hidden}', '!hide')")).await;
        let private = format!("at://{BOB}/tools.kryphocron.feed.postPrivate/3kaaaaaaaaaa5");
        let h = hydrator(p, sets());
        let anon = Viewer::anonymous();
        let req = Requester::test();

        // getPosts: private omitted; !hide returned with its label.
        let v = h.get_posts(&anon, &req,&[root.clone(), private, hidden.clone()]).await.expect("db").expect("view");
        let posts = v.inner()["posts"].as_array().expect("posts");
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[1]["labels"][0]["val"], "!hide");
        assert_eq!(posts[0]["author"]["handle"], "bob.test");
        assert_eq!(posts[0]["$type"], "app.bsky.feed.defs#postView");

        // Author feed: the !hide post is omitted from lists.
        let feed = h.get_author_feed(&anon, &req,"bob.test", 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert_eq!(feed.inner()["feed"].as_array().map(Vec::len), Some(1));

        // Alice's reply carries its reply context.
        let feed = h.get_author_feed(&anon, &req,ALICE, 50, None, "posts_with_replies", false).await.expect("db").expect("view");
        assert_eq!(feed.inner()["feed"][0]["reply"]["parent"]["uri"], json!(root));
        let no_replies = h.get_author_feed(&anon, &req,ALICE, 50, None, "posts_no_replies", false).await.expect("db").expect("view");
        assert_eq!(no_replies.inner()["feed"].as_array().map(Vec::len), Some(0));

        // Timeline for Alice (ready): her reply; Bob's root once she follows him.
        let me = h.viewer(Some(ALICE)).await.expect("viewer");
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        assert_eq!(tl.inner()["feed"].as_array().map(Vec::len), Some(1));
        crate::test_support::graph::follow(p, "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb", "1").await;
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        assert_eq!(tl.inner()["feed"].as_array().map(Vec::len), Some(2));
        // Muting Bob removes his items (and Alice's reply stays).
        exec(p, "INSERT INTO mutes (viewer_did, subject_did) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb')").await;
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        assert_eq!(tl.inner()["feed"].as_array().map(Vec::len), Some(1));
        // Scoped mutes (B-34). Bob reposts Alice's reply and writes a quote
        // post: the timeline holds Alice's reply, Bob's root, his repost and
        // his quote post.
        exec(p, "DELETE FROM mutes").await;
        let quote = post(p, BOB, "3kaaaaaaaaaa6", "quoting", None, None).await;
        let embed = json!({"$type": "app.bsky.embed.record", "record": {"uri": reply, "cid": "bafyreply"}});
        crate::test_support::posts::edit(p, &quote, |r| r["embed"] = embed).await;
        let repost = format!("at://{BOB}/app.bsky.feed.repost/1");
        crate::test_support::posts::put_feed_item(p, &repost, &reply, "repost", chrono::Utc::now()).await;
        let kinds = |v: &Value| -> Vec<(String, bool)> {
            v["feed"]
                .as_array()
                .expect("feed")
                .iter()
                .map(|i| (i["post"]["uri"].as_str().expect("uri").to_string(), i.get("reason").is_some()))
                .collect()
        };
        let all = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        assert_eq!(kinds(all.inner()).len(), 4);
        let mute = |scope: &'static str| async move {
            exec(p, "DELETE FROM mutes").await;
            exec(p, &format!(
                "INSERT INTO mutes (viewer_did, subject_did, scope) VALUES ('{ALICE}', '{BOB}', '{scope}')"
            )).await;
        };
        // reposts: only Bob's repost item goes.
        mute("reposts").await;
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        let k = kinds(tl.inner());
        assert_eq!(k.len(), 3, "{k:?}");
        assert!(k.iter().all(|(_, repost)| !repost));
        assert!(k.iter().any(|(u, _)| *u == root) && k.iter().any(|(u, _)| *u == quote));
        // quotes: only Bob's quote post goes.
        mute("quotes").await;
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        let k = kinds(tl.inner());
        assert_eq!(k.len(), 3, "{k:?}");
        assert!(k.iter().all(|(u, _)| *u != quote) && k.iter().any(|(_, repost)| *repost));
        // both: the repost and the quote post go; Bob's plain post stays.
        mute("reposts_and_quotes").await;
        let tl = h.get_timeline(&me, &req,50, None).await.expect("db").expect("view");
        let k = kinds(tl.inner());
        assert_eq!(k.len(), 2, "{k:?}");
        assert!(k.iter().any(|(u, _)| *u == root) && k.iter().any(|(u, _)| *u == reply));
        crate::test_support::posts::delete_feed_item(p, &repost).await;
        crate::test_support::posts::delete_feed_item(p, &quote).await;
        exec(p, &format!("DELETE FROM posts WHERE {}", crate::test_support::posts::key_is("", &quote))).await;

        // Paging.
        exec(p, "DELETE FROM mutes").await;
        let page = h.get_timeline(&me, &req,1, None).await.expect("db").expect("view");
        let cursor = page.inner()["cursor"].as_str().expect("cursor").to_string();
        let next = h.get_timeline(&me, &req,1, Some(&cursor)).await.expect("db").expect("view");
        assert_ne!(page.inner()["feed"][0]["post"]["uri"], next.inner()["feed"][0]["post"]["uri"]);

        // Local likes fallback (no Constellation in tests).
        crate::test_support::interactions::like(p, ALICE, "1", &root).await;
        let likes = h.get_likes(&anon, &req, &root, 50, None).await.expect("db").expect("view");
        assert_eq!(likes.inner()["likes"][0]["actor"]["did"], ALICE);
        let _ = reply;
        db.drop_db().await;
    }

    /// #727: one account's three likes (reposts) of a post count once, list
    /// once at the newest, and are the viewer's newest; deleting two still
    /// counts 1, the third 0. Multi-row statements, an upsert that keeps
    /// the subject and one that moves it, and the repair agree.
    #[tokio::test]
    async fn an_accounts_duplicate_likes_and_reposts_count_once() {
        let Some(db) = fresh_db("hydration_duplicate_interactions").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        exec(p, "INSERT INTO members (did, source, ready_at) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'admin', now())").await;
        let root = post(p, BOB, "3kaaaaaaaaaa2", "root", None, None).await;
        let other = post(p, BOB, "3kaaaaaaaaaa3", "other", None, None).await;
        let h = hydrator(p, sets());
        let anon = Viewer::anonymous();
        let req = Requester::test();
        let me = h.viewer(Some(ALICE)).await.expect("viewer");
        for (table, collection) in [("likes", NSID_LIKE), ("reposts", NSID_REPOST)] {
            let uri = |n: u32| format!("at://{ALICE}/{collection}/{n}");
            let counts = || async {
                let of = |c: Option<(i32, i32, i32, i32)>| c.map_or(0, |c| if table == "likes" { c.0 } else { c.1 });
                (
                    of(crate::test_support::interactions::post_counts(p, &root).await),
                    of(crate::test_support::interactions::post_counts(p, &other).await),
                )
            };
            crate::test_support::interactions::intern(p, &[&uri(1), &uri(2), &uri(3), &root, &other]).await;
            // The key of a row's URI, and a subject's three columns.
            let key = |u: &str| format!("(SELECT r.author FROM ref_of('{u}') r), (SELECT r.rkey FROM ref_of('{u}') r)");
            let subject = |u: &str| {
                format!("(SELECT r.author FROM ref_of('{u}') r), (SELECT r.coll FROM ref_of('{u}') r), (SELECT r.rkey FROM ref_of('{u}') r)")
            };
            exec(p, &format!(
                "INSERT INTO {table} (author, rkey, subj_author, subj_coll, subj_rkey, rev, created_at) VALUES \
                 ({}, {s}, rev_to_bigint('2222222222223'), now() - interval '3 minutes'), \
                 ({}, {s}, rev_to_bigint('2222222222223'), now() - interval '1 minute'), \
                 ({}, {s}, rev_to_bigint('2222222222223'), now() - interval '2 minutes')",
                key(&uri(1)), key(&uri(2)), key(&uri(3)), s = subject(&root)
            )).await;
            assert_eq!(counts().await, (1, 0), "{table}: three records, one account");
            let v = h.get_posts(&anon, &req, std::slice::from_ref(&root)).await.expect("db").expect("view");
            let count_key = if table == "likes" { "likeCount" } else { "repostCount" };
            assert_eq!(v.inner()["posts"][0][count_key], 1, "{table}");
            let (list, list_key) = if table == "likes" {
                (h.get_likes(&anon, &req, &root, 50, None).await.expect("db").expect("view"), "likes")
            } else {
                (h.get_reposted_by(&anon, &req, &root, 50, None).await.expect("db").expect("view"), "repostedBy")
            };
            let listed = list.inner()[list_key].as_array().expect("list");
            assert_eq!(listed.len(), 1, "{table}: one entry per account: {listed:?}");
            let state = h.post_viewer(&me, std::slice::from_ref(&root)).await.expect("db");
            let viewer_key = if table == "likes" { "like" } else { "repost" };
            assert_eq!(state[&root][viewer_key], uri(2), "{table}: the newest");

            // The LWW upsert keeps the subject: nothing moves.
            exec(p, &format!(
                "INSERT INTO {table} (author, rkey, subj_author, subj_coll, subj_rkey, rev, created_at) VALUES \
                 ({}, {}, rev_to_bigint('2222222222224'), now()) \
                 ON CONFLICT (author, rkey) DO UPDATE SET subj_author = EXCLUDED.subj_author, subj_coll = EXCLUDED.subj_coll, \
                   subj_rkey = EXCLUDED.subj_rkey, rev = EXCLUDED.rev",
                key(&uri(1)), subject(&root)
            )).await;
            assert_eq!(counts().await, (1, 0), "{table}");
            // One record moves to another post, and back.
            let moved = |to: &str| {
                format!(
                    "UPDATE {table} t SET subj_author = s.author, subj_coll = s.coll, subj_rkey = s.rkey \
                     FROM ref_of('{to}') s, ref_of('{}') r WHERE t.author = r.author AND t.rkey = r.rkey",
                    uri(1)
                )
            };
            exec(p, &moved(&other)).await;
            assert_eq!(counts().await, (1, 1), "{table}");
            exec(p, &moved(&root)).await;
            assert_eq!(counts().await, (1, 0), "{table}");

            // Two go in one statement; the third remains.
            let delete = |uris: &[String]| {
                let list = uris.iter().map(|u| format!("'{u}'")).collect::<Vec<_>>().join(", ");
                format!("DELETE FROM {table} WHERE (author, rkey) IN (SELECT r.author, r.rkey FROM unnest(ARRAY[{list}]) u, ref_of(u) r)")
            };
            exec(p, &delete(&[uri(1), uri(2)])).await;
            assert_eq!(counts().await, (1, 0), "{table}: two of three deleted");
            crate::aggregations::rebuild::repair_counts(p).await.expect("repair");
            assert_eq!(counts().await, (1, 0), "{table}: the repair agrees");
            exec(p, &delete(&[uri(3)])).await;
            assert_eq!(counts().await, (0, 0), "{table}: the last deleted");
        }
        db.drop_db().await;
    }
}
