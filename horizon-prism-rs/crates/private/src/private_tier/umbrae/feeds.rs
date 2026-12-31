//! Community feeds (umbrae-communities v2 §6, §10).
//!
//! - A held `tools.umbrae.feed`, in its builder's own community space,
//!   derives its current authors; the rows go with the record (foreign
//!   keys), and are replaced on every change.
//! - A thread's first post derives one row per feed it names (at most 3,
//!   each in any member's space of its own community: the same type and
//!   key); `feeds` on a reply is ignored. Only spaces of communities kept
//!   here are held, and one shows only while its policy passes, so a feed
//!   and a post shown together are one community's.
//! - Serving joins a feed's posts to its current authors in SQL before the
//!   limit, so an author taken off the list leaves the feed at once; each
//!   post then passes the views' own checks. Every member may read every
//!   feed of the community.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae_core::uri::SpaceRecordUri;

use super::cursor::Keyset;
use super::engine::RowOut;
use super::serve::{MAX_LIMIT, Page, PostRow, restricted};
use super::{Kind, Umbrae};

/// Replace the feed rows a synced row derives (inside its apply).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn write_row(conn: &mut PgConnection, space_id: i64, r: &RowOut) -> Result<(), sqlx::Error> {
    for table in ["private_umbrae_feed_authors", "private_umbrae_feed_posts"] {
        sqlx::query(&format!("DELETE FROM {table} WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4"))
            .bind(space_id)
            .bind(&r.repo)
            .bind(&r.collection)
            .bind(&r.rkey)
            .execute(&mut *conn)
            .await?;
    }
    let Some(value) = super::json::block_to_json(&r.value) else { return Ok(()) };
    match r.checked {
        "feed" => {
            let mut authors: Vec<String> = value.get("authors").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).filter(|d| umbrae_core::uri::is_valid_did(d)).map(str::to_string).collect();
            authors.sort();
            authors.dedup();
            authors.truncate(umbrae_lexicons::MAX_FEED_AUTHORS);
            if !authors.is_empty() {
                sqlx::query(
                    "INSERT INTO private_umbrae_feed_authors (space_id, repo, collection, rkey, feed_uri, did) SELECT $1, $2, $3, $4, $5, d FROM unnest($6::text[]) AS u (d) ON CONFLICT DO NOTHING",
                )
                .bind(space_id)
                .bind(&r.repo)
                .bind(&r.collection)
                .bind(&r.rkey)
                .bind(&r.uri)
                .bind(&authors)
                .execute(&mut *conn)
                .await?;
            }
        }
        // A thread's first post only (design §7).
        "post" if r.reply_root.is_none() => {
            let (Ok(post), Some(at)) = (SpaceRecordUri::parse(&r.uri), r.created_at) else { return Ok(()) };
            if !umbrae::space::is_community_space(post.space()) {
                return Ok(());
            }
            let feeds: Vec<String> = value
                .get("feeds")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|f| f.get("uri").and_then(Value::as_str))
                .filter_map(|u| super::space_uri::record(u).ok())
                .filter(|f| f.space().space_type() == post.space().space_type() && f.space().skey() == post.space().skey() && f.collection() == umbrae_lexicons::FEED)
                .map(|f| f.to_string())
                .collect::<HashSet<_>>()
                .into_iter()
                .take(umbrae_lexicons::MAX_FEEDS_PER_POST)
                .collect();
            if !feeds.is_empty() {
                // Kept at its `sortAt`: the earlier of its `createdAt` and
                // the row's first sighting.
                sqlx::query(
                    "INSERT INTO private_umbrae_feed_posts (space_id, repo, collection, rkey, feed_uri, post_uri, author, created_at) \
                     SELECT $1, $2, $3, $4, f, $5, $2, \
                       LEAST($6, COALESCE((SELECT x.first_at FROM private_space_records x WHERE x.space_id = $1 AND x.repo = $2 AND x.collection = $3 AND x.rkey = $4), $6)) \
                     FROM unnest($7::text[]) AS u (f) ON CONFLICT DO NOTHING",
                )
                .bind(space_id)
                .bind(&r.repo)
                .bind(&r.collection)
                .bind(&r.rkey)
                .bind(&r.uri)
                .bind(at)
                .bind(&feeds)
                .execute(&mut *conn)
                .await?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// A feed post's row: space, repo, URI, CID, `cid_at`, its time.
type FeedPost = (i64, String, String, String, DateTime<Utc>, DateTime<Utc>);

/// One held feed row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct FeedRow {
    space_id: i64,
    repo: String,
    uri: String,
    cid: String,
    cid_at: DateTime<Utc>,
    created_at: Option<DateTime<Utc>>,
    value: Vec<u8>,
}

impl FeedRow {
    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.space_id, repo: self.repo.clone(), uri: self.uri.clone(), cid: self.cid.clone(), cid_at: self.cid_at }
    }
}

impl Umbrae {
    /// The `feedView`s of `rows` the viewer may see, in order.
    async fn feed_views(&self, viewer: &str, rows: Vec<FeedRow>) -> Result<Vec<Value>, sqlx::Error> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let items: Vec<(String, String)> = rows.iter().map(|r| (r.uri.clone(), r.repo.clone())).collect();
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let uris: Vec<String> = rows.iter().map(|r| r.uri.clone()).collect();
        let counts: Vec<(String, i64, bool)> = sqlx::query_as(
            "SELECT feed_uri, count(*), bool_or(did = $2) FROM private_umbrae_feed_authors WHERE feed_uri = ANY($1) GROUP BY feed_uri",
        )
        .bind(&uris)
        .bind(viewer)
        .fetch_all(&self.pool)
        .await?;
        let counts: HashMap<String, (i64, bool)> = counts.into_iter().map(|(u, n, me)| (u, (n, me))).collect();
        let handles = self.handles(&rows.iter().map(|r| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut out = Vec::new();
        for r in rows {
            if self.admit(viewer, &r.post_row(), &ctx, now).is_none() || gate.get(&r.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let Some(v) = super::json::block_to_json(&r.value) else { continue };
            let (n, me) = counts.get(&r.uri).copied().unwrap_or((0, false));
            let held = self.held(r.space_id);
            let space = held.as_ref().map(|h| h.space.to_string()).unwrap_or_default();
            let community = held.as_ref().and_then(|h| h.state.community.as_ref()).map(|c| json!({"app": c.app(), "key": c.key()}));
            let mut view = json!({
                "uri": r.uri,
                "cid": r.cid,
                "space": space,
                "creator": {"did": r.repo, "handle": handles.get(&r.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                "name": v.get("name").cloned().unwrap_or(Value::Null),
                "authorCount": n,
                "viewer": {"author": me},
                "indexedAt": crate::hydration::ts(r.cid_at),
            });
            if let Some(d) = v.get("description").filter(|d| d.is_string()) {
                view["description"] = d.clone();
            }
            if let Some(c) = community {
                view["community"] = c;
            }
            if let Some(cid) = v.pointer("/avatar/ref/$link").and_then(Value::as_str) {
                view["avatar"] = json!(cid);
            }
            out.push(view);
        }
        Ok(out)
    }

    /// `getCommunityFeeds` (v2 §10): the feeds of the community at `key`
    /// (across its members' spaces), or of every community the viewer
    /// reads; `as_author` keeps the feeds the viewer is on the author list
    /// of. Newest first by `(createdAt, uri)`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn community_feeds(&self, viewer: &str, key: Option<&str>, as_author: bool, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let mut page = Page::default();
        let mut vis = self.visible(viewer, None, None).await?;
        let held = self.all_held();
        vis.retain(|id| held.get(&id).is_some_and(|h| h.kind == Kind::Community && key.is_none_or(|k| h.state.community.as_ref().is_some_and(|c| c.key() == k))));
        if vis.none_allowed() {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let (t, u) = cursor.as_ref().map_or_else(|| ("infinity".to_string(), String::new()), |k| (k.at.to_rfc3339_opts(SecondsFormat::Micros, true), k.uri.clone()));
        let rows: Vec<FeedRow> = sqlx::query_as(&format!(
            "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.created_at, r.value FROM private_space_records r \
             WHERE r.checked = 'feed' AND {} \
               AND (NOT $6 OR EXISTS (SELECT 1 FROM private_umbrae_feed_authors fa WHERE fa.feed_uri = r.uri AND fa.did = $7)) \
               AND (r.created_at, r.uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
             ORDER BY r.created_at DESC, r.uri COLLATE \"C\" DESC LIMIT $4",
            restricted("r.", "$1", "$5", "$8")
        ))
        .bind(&vis.spaces)
        .bind(t)
        .bind(u)
        .bind(i64::from(limit))
        .bind(&vis.pair_s)
        .bind(as_author)
        .bind(viewer)
        .bind(&vis.pair_r)
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        let last = rows.last().and_then(|r| Some(Keyset { at: r.created_at?, uri: r.uri.clone() }));
        page.items = self.feed_views(viewer, rows).await?;
        page.next = if full { last } else { None };
        Ok(page)
    }

    /// `getCommunityFeed`: one feed's view and its current authors, when
    /// the viewer may see it.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn community_feed(&self, viewer: &str, feed: &str) -> Result<Option<Value>, sqlx::Error> {
        let rows: Vec<FeedRow> =
            sqlx::query_as("SELECT space_id, repo, uri, cid, cid_at, created_at, value FROM private_space_records WHERE checked = 'feed' AND uri = $1").bind(feed).fetch_all(&self.pool).await?;
        let Some(view) = self.feed_views(viewer, rows).await?.pop() else { return Ok(None) };
        let authors: Vec<String> = sqlx::query_scalar("SELECT did FROM private_umbrae_feed_authors WHERE feed_uri = $1 ORDER BY did").bind(feed).fetch_all(&self.pool).await?;
        Ok(Some(json!({"feed": view, "authors": authors})))
    }

    /// `getFeedPosts`: the posts sent to a feed the viewer may see, by its
    /// current authors, newest first by `(sortAt, uri)`; each passes the
    /// views' checks.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feed_posts(&self, viewer: &str, feed: &str, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let mut page = Page::default();
        if self.community_feed(viewer, feed).await?.is_none() {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let (t, u) = super::serve::sort_bounds(cursor.as_ref());
        // The row's time is its `sortAt` (see `write_row`), in milliseconds.
        let sort = super::private_timeline::ms_sql("fp.created_at");
        // A post by an account the viewer mutes through a subscribed list
        // is left out, for the viewer only.
        let rows: Vec<FeedPost> = sqlx::query_as(&format!(
            "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, fp.created_at FROM private_umbrae_feed_posts fp \
             JOIN private_umbrae_feed_authors fa ON fa.feed_uri = fp.feed_uri AND fa.did = fp.author \
             JOIN private_space_records r ON r.space_id = fp.space_id AND r.repo = fp.repo AND r.collection = fp.collection AND r.rkey = fp.rkey AND r.checked = 'post' \
             WHERE fp.feed_uri = $1 AND ({sort}, fp.post_uri COLLATE \"C\") < ($2::bigint, $3 COLLATE \"C\") AND {} \
             ORDER BY {sort} DESC, fp.post_uri COLLATE \"C\" DESC LIMIT $4",
            super::lists::not_muted_sql("$5", "r.repo")
        ))
        .bind(feed)
        .bind(t)
        .bind(u)
        .bind(i64::from(limit))
        .bind(viewer)
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        let last = rows.last().map(|r| super::serve::sort_key(Some(r.5), r.5, &r.2));
        let posts: Vec<PostRow> = rows.into_iter().map(|(space_id, repo, uri, cid, cid_at, _)| PostRow { space_id, repo, uri, cid, cid_at }).collect();
        page.items = self.views(viewer, posts, true).await?.into_iter().map(|v| json!({"post": v})).collect();
        page.next = if full { last } else { None };
        Ok(page)
    }

    /// Per post, the feeds it shows in now (`{uri, name}`, with each feed's
    /// creator), for the post views: a feed the post names whose current
    /// authors hold its author.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn feeds_of(&self, posts: &[String]) -> Result<HashMap<String, Vec<(String, Value)>>, sqlx::Error> {
        let mut out: HashMap<String, Vec<(String, Value)>> = HashMap::new();
        if posts.is_empty() {
            return Ok(out);
        }
        let rows: Vec<(String, String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT fp.post_uri, fp.feed_uri, f.repo, f.value FROM private_umbrae_feed_posts fp \
             JOIN private_umbrae_feed_authors fa ON fa.feed_uri = fp.feed_uri AND fa.did = fp.author \
             JOIN private_space_records f ON f.uri = fp.feed_uri AND f.checked = 'feed' \
             WHERE fp.post_uri = ANY($1) ORDER BY fp.post_uri, fp.feed_uri",
        )
        .bind(posts)
        .fetch_all(&self.pool)
        .await?;
        for (post, feed, creator, value) in rows {
            let name = super::json::block_to_json(&value).and_then(|v| v.get("name").cloned()).unwrap_or(Value::Null);
            out.entry(post).or_default().push((creator, json!({"uri": feed, "name": name})));
        }
        Ok(out)
    }
}
