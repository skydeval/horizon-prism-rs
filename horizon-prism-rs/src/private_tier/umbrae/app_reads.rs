//! The manager-neutral app reads beyond feeds and threads (Umbrae v0.11.0,
//! app APIs): `listInteractions`, `listRecords`, `getRecords`, `getBlob`
//! and `listSpaces` for the community and space families, on the checks
//! Prism's own reads use ([`Umbrae::visible`], [`Umbrae::views`],
//! [`Umbrae::admit`], the gates and block notices).

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae_core::uri::{SpaceRecordUri, SpaceRef, is_space_uri};

use super::app_views::{Family, not_found, record_view, redacted, space_refs};
use super::cursor::Keyset;
use super::serve::{PostRow, Visible, restricted, sort_bounds, sort_key, sort_sql};
use super::{Held, Kind, Umbrae, gates};

/// Rows read per pass, as a multiple of the page.
const OVERREAD: u32 = 2;
/// Passes over the rows before a page stops at its work bound.
const PASSES: usize = 4;
/// Records searched for a blob, newest first, at most.
const BLOB_SCAN: i64 = 500;

/// One interaction row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Row {
    space_id: i64,
    repo: String,
    uri: String,
    cid: String,
    cid_at: DateTime<Utc>,
    first_at: DateTime<Utc>,
    checked: String,
    created_at: Option<DateTime<Utc>>,
    value: Vec<u8>,
    reply_parent: Option<String>,
}

impl Row {
    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.space_id, repo: self.repo.clone(), uri: self.uri.clone(), cid: self.cid.clone(), cid_at: self.cid_at }
    }

    fn key(&self) -> Keyset {
        sort_key(self.created_at, self.first_at, &self.uri)
    }
}

/// The stored `checked` word for a collection a family's `listRecords`
/// serves, and whether only-me alone holds it.
fn record_word(collection: &str) -> Option<(&'static str, bool)> {
    Some(match collection {
        umbrae_lexicons::FEED_GENERATOR => ("feed_generator", false),
        umbrae_lexicons::LIST => ("list", false),
        umbrae_lexicons::LISTITEM => ("listitem", false),
        umbrae_lexicons::STARTERPACK => ("starterpack", false),
        umbrae_lexicons::BSKY_VERIFICATION => ("verification", false),
        umbrae_lexicons::LIST_OPT_OUT => ("list_opt_out", false),
        umbrae_lexicons::FEED => ("feed", false),
        umbrae_lexicons::BOOKMARK => ("bookmark", true),
        umbrae_lexicons::FOLLOW => ("follow", true),
        umbrae_lexicons::EXEMPTION => ("exemption", true),
        umbrae_lexicons::LIST_SUBSCRIPTION => ("list_subscription", true),
        umbrae_lexicons::NOTIFICATION_PREFS => ("notify_prefs", true),
        _ => return None,
    })
}

/// SQL: a row `listRecords` can serve, every [`record_word`] word, spelled
/// as its sort index's predicate is, so the index applies.
const RECORD_WORDS_SQL: &str =
    "r.checked IN ('feed_generator', 'list', 'listitem', 'starterpack', 'verification', 'list_opt_out', 'feed', 'bookmark', 'follow', 'exemption', 'list_subscription', 'notify_prefs')";

/// A page's cursor position: the last item kept on a full page.
pub(crate) type Next = Option<Keyset>;

/// One record of `listRecords`: space id, author, URI, CID, its
/// `createdAt`, first sighting, value.
type RecordRow = (i64, String, String, String, Option<DateTime<Utc>>, DateTime<Utc>, Vec<u8>);

/// One interaction kept for a page, before its view is built.
enum Item {
    Post(Value),
    Record(Value),
}

impl Umbrae {
    /// The held spaces of `family` the viewer reads, as `visible` gives
    /// them, narrowed by `keep`.
    pub(crate) async fn family_visible(&self, viewer: &str, family: Family, actor: Option<&str>, keep: impl Fn(&Held) -> bool) -> Result<Visible, sqlx::Error> {
        let mut vis = self.visible(viewer, None, actor).await?;
        let held = self.all_held();
        vis.retain(|id| held.get(&id).is_some_and(|h| family.holds(h.kind) && keep(h)));
        Ok(vis)
    }

    /// Whether `viewer` is served held space `h` through the family's
    /// methods now.
    pub(crate) async fn serves(&self, viewer: &str, family: Family, h: &Held) -> Result<bool, sqlx::Error> {
        if !family.holds(h.kind) {
            return Ok(false);
        }
        // Only-me to its authority alone.
        if h.kind == Kind::OnlyMe && viewer != h.space.authority() {
            return Ok(false);
        }
        let ctx = self.ctx(Some(viewer), &[h.space.authority().to_string()], false).await?;
        Ok(self.may_see(viewer, h, &ctx, Utc::now()))
    }

    /// `listInteractions`: the replies and quotes (as post views) and likes
    /// and reposts (as records) of `subject`, newest first, with the block
    /// notices of the page's range. `None`: an Umbrae subject the viewer
    /// can't see (`RecordNotFound`). A public subject (the space family)
    /// lists the Umbrae quotes of it the viewer may see, never not found.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_interactions(&self, viewer: &str, family: Family, subject: &str, collection: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Option<(Vec<Value>, Vec<Value>, Next)>, sqlx::Error> {
        let public = !is_space_uri(subject);
        let words: Vec<&str> = match collection {
            None => vec!["post", "like", "repost"],
            Some(umbrae_lexicons::POST) => vec!["post"],
            Some(umbrae_lexicons::LIKE) => vec!["like"],
            Some(umbrae_lexicons::REPOST) => vec!["repost"],
            Some(_) => Vec::new(),
        };
        let vis = if public {
            if family != Family::Space {
                return Ok(None);
            }
            // A public subject: only the Umbrae quotes of it, and none at
            // all while its postgate detaches them.
            let known = crate::db::ids::whole_key(&self.pool, subject).await?.is_some();
            let gate = crate::db::gates::valid_one(&self.pool, crate::db::gates::Kind::Postgate, subject).await?;
            let pg = match (known, gate) {
                (false, _) => umbrae::app::PublicPostgate::Unknown,
                (true, Some(g)) if g.embedding_disabled() => umbrae::app::PublicPostgate::Disabled,
                _ => umbrae::app::PublicPostgate::None,
            };
            if pg.detaches() || !words.contains(&"post") {
                return Ok(Some((Vec::new(), Vec::new(), None)));
            }
            self.family_visible(viewer, family, None, |_| true).await?
        } else {
            let Ok(s) = SpaceRecordUri::parse(subject) else { return Ok(None) };
            let Some(h) = self.held_space(&s.space().to_string()) else { return Ok(None) };
            if !family.holds(h.kind) || !self.serves(viewer, family, &h).await? || self.views(viewer, self.post_rows(&[subject.to_string()]).await?, false).await?.is_empty() {
                return Ok(None);
            }
            self.thread_visible(viewer, Some(&h.space.to_string())).await?
        };
        if words.is_empty() || vis.none_allowed() {
            return Ok(Some((Vec::new(), Vec::new(), None)));
        }
        let postgate = if public { None } else { gates::postgates_for(&self.pool, &[subject.to_string()]).await?.remove(subject) };
        let limit = limit as usize;
        let n = u32::try_from(limit).unwrap_or(100) * OVERREAD;
        let mut at = cursor;
        let mut last_kept: Option<Keyset> = None;
        let (mut items, mut blocked): (Vec<Item>, Vec<Value>) = (Vec::new(), Vec::new());
        for _ in 0..PASSES {
            let rows = self.interaction_rows(viewer, &vis, subject, public, &words, at.as_ref(), n).await?;
            let more = rows.len() >= n as usize;
            let posts: Vec<PostRow> = rows.iter().filter(|r| r.checked == "post").map(Row::post_row).collect();
            let shown: HashMap<String, Value> = self.views(viewer, posts.clone(), true).await?.into_iter().filter_map(|v| Some((v["uri"].as_str()?.to_string(), v))).collect();
            let hidden: Vec<PostRow> = posts.into_iter().filter(|r| !shown.contains_key(&r.uri)).collect();
            let notices = if hidden.is_empty() { None } else { Some(self.notices(viewer, &hidden, &[]).await?) };
            let marks: Vec<String> = rows.iter().filter(|r| r.checked != "post").map(|r| r.uri.clone()).collect();
            let marks_seen = self.records_seen(viewer, &marks).await?;
            for r in &rows {
                if items.len() >= limit {
                    break;
                }
                at = Some(r.key());
                if r.checked == "post" {
                    // A quote its subject's postgate detaches is left out.
                    if r.reply_parent.as_deref() != Some(subject) && postgate.as_ref().is_some_and(|p| gates::detached(&r.repo, &r.uri, p, viewer)) {
                        continue;
                    }
                    match shown.get(&r.uri) {
                        Some(v) => {
                            items.push(Item::Post(v.clone()));
                            last_kept = Some(r.key());
                        }
                        None => {
                            if let Some(n) = notices.as_ref().filter(|n| n.blocks(&r.uri)) {
                                blocked.push(n.post(&r.uri, &r.repo));
                            }
                        }
                    }
                } else if marks_seen.contains(&r.uri)
                    && let Some(value) = super::json::block_to_json(&r.value)
                {
                    let mut refs = Vec::new();
                    space_refs(&value, &mut refs);
                    let seen = self.records_seen(viewer, &refs).await?;
                    if let Some(value) = redacted(&value, None, &seen) {
                        items.push(Item::Record(record_view(&r.uri, &r.cid, &r.repo, value)));
                        last_kept = Some(r.key());
                    }
                }
            }
            if items.len() >= limit {
                // A full page: the last item kept.
                return Ok(Some((self.items_out(viewer, family, items).await?, blocked, last_kept)));
            }
            if !more {
                return Ok(Some((self.items_out(viewer, family, items).await?, blocked, None)));
            }
        }
        // Stopped at the work bound with rows left: the last position
        // examined.
        Ok(Some((self.items_out(viewer, family, items).await?, blocked, at)))
    }

    /// Interaction items as served: post views built in one batch, in order.
    async fn items_out(&self, viewer: &str, family: Family, items: Vec<Item>) -> Result<Vec<Value>, sqlx::Error> {
        let views: Vec<Value> = items.iter().filter_map(|i| if let Item::Post(v) = i { Some(v.clone()) } else { None }).collect();
        let mut posts = self.app_post_views(viewer, family, &views).await?.into_iter();
        Ok(items
            .into_iter()
            .filter_map(|i| match i {
                Item::Post(_) => posts.next(),
                Item::Record(r) => Some(r),
            })
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    async fn interaction_rows(&self, viewer: &str, vis: &Visible, subject: &str, public: bool, words: &[&str], at: Option<&Keyset>, n: u32) -> Result<Vec<Row>, sqlx::Error> {
        let (t, u) = sort_bounds(at);
        let sort = sort_sql("r.");
        let words: Vec<String> = words.iter().map(|w| (*w).to_string()).collect();
        let which = if public {
            "r.checked = 'post' AND r.quote = $5".to_string()
        } else {
            "((r.checked = 'post' AND (r.reply_parent = $5 OR r.quote = $5)) OR (r.checked IN ('like', 'repost') AND r.reply_parent = $5))".to_string()
        };
        let sql = format!(
            "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.first_at, r.checked, r.created_at, r.value, r.reply_parent FROM private_space_records r \
             WHERE {} AND {which} AND r.checked = ANY($6) AND {} \
               AND ({sort}, r.uri COLLATE \"C\") < ($7::bigint, $8 COLLATE \"C\") \
             ORDER BY {sort} DESC, r.uri COLLATE \"C\" DESC LIMIT $9",
            restricted("r.", "$1", "$2", "$3"),
            super::lists::not_muted_sql("$4", "r.repo"),
        );
        sqlx::query_as(&sql)
            .bind(&vis.spaces)
            .bind(&vis.pair_s)
            .bind(&vis.pair_r)
            .bind(viewer)
            .bind(subject)
            .bind(&words)
            .bind(t)
            .bind(u)
            .bind(i64::from(n))
            .fetch_all(&self.pool)
            .await
    }

    /// `listRecords`: one collection's records in `spaces` (held spaces the
    /// viewer is served), newest first by `(sortAt, uri)` (a record with no
    /// `createdAt` at its first sighting), by `actor` when given, redacted;
    /// only-me's own records to its authority alone, unredacted. Posts,
    /// likes, reposts, gates, labels and unknown collections: empty.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_list_records(&self, viewer: &str, vis: &Visible, collection: &str, actor: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<(Vec<Value>, Next), sqlx::Error> {
        let Some((word, only_me)) = record_word(collection) else { return Ok((Vec::new(), None)) };
        let held = self.all_held();
        let own_only_me = |id: i64| held.get(&id).is_some_and(|h| h.kind == Kind::OnlyMe && h.space.authority() == viewer);
        let spaces: Vec<i64> = vis.spaces.iter().copied().filter(|id| !only_me || own_only_me(*id)).collect();
        if spaces.is_empty() {
            return Ok((Vec::new(), None));
        }
        // An older cursor's place was a first sighting: read as a sortAt,
        // it may end the list early, as any lapsed cursor does.
        let (t, u) = sort_bounds(cursor.as_ref());
        let n = i64::from(limit) * 2;
        let rows: Vec<RecordRow> = sqlx::query_as(&format!(
            "SELECT r.space_id, r.repo, r.uri, r.cid, r.created_at, r.first_at, r.value FROM private_space_records r \
             WHERE r.checked = $1 AND {RECORD_WORDS_SQL} AND {} AND ($5::text IS NULL OR r.repo = $5) \
               AND ({sort}, r.uri COLLATE \"C\") < ($6::bigint, $7 COLLATE \"C\") \
             ORDER BY {sort} DESC, r.uri COLLATE \"C\" DESC LIMIT $8",
            restricted("r.", "$2", "$3", "$4"),
            sort = sort_sql("r."),
        ))
        .bind(word)
        .bind(&spaces)
        .bind(&vis.pair_s)
        .bind(&vis.pair_r)
        .bind(actor)
        .bind(t)
        .bind(u)
        .bind(n)
        .fetch_all(&self.pool)
        .await?;
        let more = rows.len() >= usize::try_from(n).unwrap_or(usize::MAX);
        let mut out = Vec::new();
        let mut last = None;
        for (space_id, repo, uri, cid, created, first, value) in rows {
            if out.len() >= limit as usize {
                return Ok((out, last));
            }
            last = Some(sort_key(created, first, &uri));
            let Some(value) = super::json::block_to_json(&value) else { continue };
            let value = if own_only_me(space_id) {
                Some(value)
            } else {
                let mut refs = Vec::new();
                space_refs(&value, &mut refs);
                let seen = self.records_seen(viewer, &refs).await?;
                redacted(&value, None, &seen)
            };
            if let Some(value) = value {
                out.push(record_view(&uri, &cid, &repo, value));
            }
        }
        Ok((out, if more { last } else { None }))
    }

    /// `getRecords`: one item per URI, in order: a post view, a record, the
    /// block notice where a block alone hides a post, or not found.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_get_records(&self, viewer: &str, family: Family, uris: &[String]) -> Result<Vec<Value>, sqlx::Error> {
        let mut out = Vec::new();
        for given in uris {
            out.push(self.app_get_record(viewer, family, given).await?.unwrap_or_else(|| not_found(given)));
        }
        Ok(out)
    }

    async fn app_get_record(&self, viewer: &str, family: Family, given: &str) -> Result<Option<Value>, sqlx::Error> {
        let Ok(uri) = SpaceRecordUri::parse(given) else { return Ok(None) };
        let Some(h) = self.held_space(&uri.space().to_string()) else { return Ok(None) };
        if !family.holds(h.kind) {
            return Ok(None);
        }
        let key = uri.to_string();
        if uri.collection() == umbrae_lexicons::POST {
            let rows = self.post_rows(std::slice::from_ref(&key)).await?;
            if let Some(v) = self.views(viewer, rows.clone(), false).await?.pop() {
                return Ok(self.app_post_views(viewer, family, &[v]).await?.pop());
            }
            let notices = self.notices(viewer, &rows, &[]).await?;
            return Ok(rows.first().filter(|r| notices.blocks(&r.uri)).map(|r| notices.post(&r.uri, &r.repo)));
        }
        if !self.records_seen(viewer, std::slice::from_ref(&key)).await?.contains(&key) {
            return Ok(None);
        }
        let row: Option<(String, String, Vec<u8>)> = sqlx::query_as("SELECT cid, repo, value FROM private_space_records WHERE uri = $1 AND space_id = $2").bind(&key).bind(h.id).fetch_optional(&self.pool).await?;
        let Some((cid, repo, value)) = row else { return Ok(None) };
        let Some(value) = super::json::block_to_json(&value) else { return Ok(None) };
        if h.kind == Kind::OnlyMe {
            return Ok(Some(record_view(&key, &cid, &repo, value)));
        }
        let mut refs = Vec::new();
        space_refs(&value, &mut refs);
        let seen = self.records_seen(viewer, &refs).await?;
        Ok(redacted(&value, None, &seen).map(|v| record_view(&key, &cid, &repo, v)))
    }

    /// `getBlob`: the space and `mimeType` of blob `cid` of `actor`, when a
    /// post or list of theirs the viewer may see in the family's spaces
    /// refers to it (the [`BLOB_SCAN`] newest searched).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_blob(&self, viewer: &str, family: Family, actor: &str, cid: &str) -> Result<Option<(i64, Option<String>)>, sqlx::Error> {
        let vis = self.family_visible(viewer, family, Some(actor), |_| true).await?;
        if vis.none_allowed() {
            return Ok(None);
        }
        let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(&format!(
            "SELECT r.uri, r.value FROM private_space_records r WHERE r.repo = $4 AND r.checked IN ('post', 'list') AND {} ORDER BY r.first_at DESC LIMIT $5",
            restricted("r.", "$1", "$2", "$3")
        ))
        .bind(&vis.spaces)
        .bind(&vis.pair_s)
        .bind(&vis.pair_r)
        .bind(actor)
        .bind(BLOB_SCAN)
        .fetch_all(&self.pool)
        .await?;
        for (uri, value) in rows {
            let refers = umbrae_core::drisl::decode(&value).ok().is_some_and(|v| super::json::blob_refs(&v).iter().any(|(c, _)| c == cid));
            if refers && let Some((space_id, _, mime)) = self.member_blob(viewer, &uri, cid).await? {
                return Ok(Some((space_id, mime)));
            }
        }
        Ok(None)
    }

    /// `listSpaces`: the spaces of the space family Prism serves the caller
    /// now, by URI: groups and followers spaces it reads or holds, and its
    /// own only-me and everyone spaces; `kind` narrows. After `after`, at
    /// most `limit`, and the last URI when more follow.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_spaces(&self, viewer: &str, kind: Option<&str>, limit: u32, after: Option<&str>) -> Result<(Vec<Value>, Option<String>), sqlx::Error> {
        let readable = self.member_of(viewer).await?;
        let mut held: Vec<std::sync::Arc<Held>> = self.candidate_spaces(viewer, &readable).into_iter().filter(|h| Family::Space.holds(h.kind)).collect();
        held.retain(|h| !matches!(h.kind, Kind::OnlyMe | Kind::Everyone) || h.space.authority() == viewer);
        let dids: Vec<String> = held.iter().map(|h| h.space.authority().to_string()).collect();
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut spaces: Vec<(String, Value)> = Vec::new();
        for h in held.iter().filter(|h| self.may_see(viewer, h, &ctx, now)) {
            let Some(served) = umbrae::app::ServedKind::of(&h.space) else { continue };
            if kind.is_some_and(|k| k != served.as_str()) {
                continue;
            }
            let uri = h.space.to_string();
            if after.is_some_and(|a| uri.as_str() <= a) {
                continue;
            }
            let mut v = json!({
                "$type": umbrae_lexicons::SPACE_VIEW,
                "space": uri,
                "kind": served.as_str(),
                "authority": h.space.authority(),
                "viewer": {"authority": h.space.authority() == viewer, "write": umbrae::access::can_write(viewer, &self.seen_state(viewer, h), &ctx)},
            });
            let group: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'group'")
                .bind(h.id)
                .bind(h.space.authority())
                .fetch_optional(&self.pool)
                .await?;
            if let Some(g) = group.and_then(|b| super::json::block_to_json(&b)) {
                for k in ["name", "description"] {
                    if let Some(x) = g.get(k).filter(|x| x.is_string()) {
                        v[k] = x.clone();
                    }
                }
            }
            spaces.push((uri, v));
        }
        spaces.sort_by(|a, b| a.0.cmp(&b.0));
        let more = spaces.len() > limit as usize;
        spaces.truncate(limit as usize);
        let next = if more { spaces.last().map(|(u, _)| u.clone()) } else { None };
        Ok((spaces.into_iter().map(|(_, v)| v).collect(), next))
    }

    /// The held space at `space` when the family serves it to `viewer`.
    pub(crate) async fn served_space(&self, viewer: &str, family: Family, space: &str) -> Result<Option<std::sync::Arc<Held>>, sqlx::Error> {
        let Ok(parsed) = SpaceRef::parse(space) else { return Ok(None) };
        let Some(h) = self.held_space(&parsed.to_string()) else { return Ok(None) };
        Ok(self.serves(viewer, family, &h).await?.then_some(h))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_words() {
        assert_eq!(record_word(umbrae_lexicons::FEED_GENERATOR), Some(("feed_generator", false)));
        assert_eq!(record_word(umbrae_lexicons::BOOKMARK), Some(("bookmark", true)));
        for none in [umbrae_lexicons::POST, umbrae_lexicons::LIKE, umbrae_lexicons::REPOST, umbrae_lexicons::THREADGATE, "app.example.other"] {
            assert_eq!(record_word(none), None, "{none}");
        }
    }

    /// Every word `listRecords` serves is in its predicate, and the sort
    /// index's predicate is the same list in the same order.
    #[test]
    fn record_words_match_the_sort_index() {
        let collections = [
            umbrae_lexicons::FEED_GENERATOR,
            umbrae_lexicons::LIST,
            umbrae_lexicons::LISTITEM,
            umbrae_lexicons::STARTERPACK,
            umbrae_lexicons::BSKY_VERIFICATION,
            umbrae_lexicons::LIST_OPT_OUT,
            umbrae_lexicons::FEED,
            umbrae_lexicons::BOOKMARK,
            umbrae_lexicons::FOLLOW,
            umbrae_lexicons::EXEMPTION,
            umbrae_lexicons::LIST_SUBSCRIPTION,
            umbrae_lexicons::NOTIFICATION_PREFS,
        ];
        let words: Vec<String> = collections.iter().map(|c| format!("'{}'", record_word(c).expect("served").0)).collect();
        assert_eq!(RECORD_WORDS_SQL, format!("r.checked IN ({})", words.join(", ")));
        let migration = crate::test_support::source::migration("0119_umbrae_record_sort.sql");
        assert!(migration.contains(&format!("WHERE {}", RECORD_WORDS_SQL.trim_start_matches("r."))), "the index's predicate");
    }
}
