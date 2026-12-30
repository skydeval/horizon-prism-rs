//! Notification reads (design-v2 §7.7): `listNotifications`,
//! `getUnreadCount`, `updateSeen`, for a member viewer.
//!
//! - Muted authors and authors with an `app.bsky` block in either direction
//!   are excluded, and so is every notification in a thread the viewer
//!   muted (design-v3 §5.3).
//! - `isRead = indexed_at <= notification_seen.seen_at`.
//! - `updateSeen` sets `seen_at = GREATEST(existing, seenAt)`, clamped to
//!   `now()`.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};

use super::actor::ProfileKind;
use super::normalize::is_private_uri;
use super::{Hydrator, ViewError, ViewResult, Viewer, ts};
use crate::xrpc::pools::Requester;

/// Cursor: `<indexed_at>::<id>`.
fn cursor_of(at: DateTime<Utc>, id: i64) -> String {
    format!("{}::{id}", at.to_rfc3339_opts(SecondsFormat::Micros, true))
}

fn parse_cursor(c: Option<&str>) -> (Option<DateTime<Utc>>, i64) {
    c.and_then(|c| c.split_once("::"))
        .and_then(|(t, id)| Some((DateTime::parse_from_rfc3339(t).ok()?.with_timezone(&Utc), id.parse().ok()?)))
        .map_or((None, 0), |(t, id)| (Some(t), id))
}

// What the unread count leaves out; `listNotifications` applies the same
// rules after hydration.
// - Mutes by scope (design-v3 §5.3, "Where mutes apply"): a full mute
//   excludes every reason, a repost mute the repost reasons, a quote mute
//   `quote`.
// - Blocks in either direction.
// - The viewer's own list mutes and list blocks that apply (design-v3
//   §4.3 "List purpose"): as a full mute, and as a direct block.
// - Muted threads: the notification's record or its subject post is the
//   muted root, or a post under it.
// - A row naming a private post (private posting §4.8, #717): its subject
//   is one, by collection, or its record is a like or repost of one. Such
//   rows were written in On or Filling before the writer stopped writing
//   them; they age out with retention.
fn exclusions() -> String {
    format!(
        "NOT COALESCE(n.reason_subject LIKE 'at://%/tools.kryphocron.feed.postPrivate/%', false) \
     AND NOT (n.reason IN ('like', 'like-via-repost') AND EXISTS (SELECT 1 FROM likes l, ref_of(n.record_uri) k \
                     WHERE k.coll = 2 AND l.author = k.author AND l.rkey = k.rkey \
                       AND (l.subj_coll = 27 OR (l.subj_coll = 0 AND ref_text(l.subj_author, l.subj_coll, l.subj_rkey, 2::smallint, \
                            l.author, l.rkey, 4::smallint) LIKE 'at://%/tools.kryphocron.feed.postPrivate/%')))) \
     AND NOT (n.reason IN ('repost', 'repost-via-repost') AND EXISTS (SELECT 1 FROM reposts l, ref_of(n.record_uri) k \
                     WHERE k.coll = 3 AND l.author = k.author AND l.rkey = k.rkey \
                       AND (l.subj_coll = 27 OR (l.subj_coll = 0 AND ref_text(l.subj_author, l.subj_coll, l.subj_rkey, 3::smallint, \
                            l.author, l.rkey, 4::smallint) LIKE 'at://%/tools.kryphocron.feed.postPrivate/%')))) \
     AND NOT EXISTS (SELECT 1 FROM mutes m WHERE m.viewer_did = $1 AND m.subject_did = n.author_did \
       AND (m.scope = 'full' \
         OR (m.scope IN ('reposts', 'reposts_and_quotes') AND n.reason IN ('repost', 'repost-via-repost')) \
         OR (m.scope IN ('quotes', 'reposts_and_quotes') AND n.reason = 'quote'))) \
     AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = $1) \
                     AND b.subject = (SELECT id FROM dids WHERE did = n.author_did)) \
     AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = n.author_did) \
                     AND b.subject = (SELECT id FROM dids WHERE did = $1)) \
     AND NOT EXISTS (SELECT 1 FROM list_references r \
                     JOIN subscribed_lists l ON l.list_uri = r.list_uri \
                     JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
                     WHERE r.member_did = $1 AND i.subject_did = n.author_did \
                       AND r.admitted AND r.effective AND l.state = 'active' AND l.purpose = 'app.bsky.graph.defs#modlist' AND NOT {follows}) \
     AND NOT EXISTS (SELECT 1 FROM thread_mutes t WHERE t.viewer_did = $1 AND t.root_uri IN ( \
                       n.record_uri, n.reason_subject, \
                       (SELECT ref_text(p.root_author, p.root_coll, p.root_rkey, 1::smallint, p.author, p.rkey, 1::smallint) \
                          FROM posts p, ref_of(n.record_uri) k WHERE k.coll = 1 AND p.author = k.author AND p.rkey = k.rkey), \
                       (SELECT ref_text(p.root_author, p.root_coll, p.root_rkey, 1::smallint, p.author, p.rkey, 1::smallint) \
                          FROM posts p, ref_of(n.reason_subject) k WHERE k.coll = 1 AND p.author = k.author AND p.rkey = k.rkey)))",
        follows = crate::private_contract::sql::subscriber_follows("$1", "n.author_did"),
    )
}

/// A row `n` with no enforced `!takedown` on its record or its author. The
/// unread count applies it in SQL; the list drops the same rows after its
/// scan.
const NOT_TAKEN_DOWN: &str = "NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject IN (n.record_uri, n.author_did) AND l.val = '!takedown')";

/// The member's notification preferences as a condition on `n` (design-v3
/// §5.6): `hidden` and `follows` are the placeholders of the reasons with
/// `list: false` and of those kept only from accounts the member follows.
fn preference_clause(hidden: usize, follows: usize) -> String {
    format!(
        "n.reason <> ALL(${hidden}::text[]) AND (n.reason <> ALL(${follows}::text[]) \
           OR EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1) \
                      AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = n.author_did)))"
    )
}

/// The table a notification read reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Table {
    Public,
    /// `refract_notifications` (refract design §5.3).
    Refract,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Public => "notifications",
            Self::Refract => "refract_notifications",
        }
    }
}

/// The most authors a Refract unread count asks Farsight about.
const FARSIGHT_AUTHORS: usize = 100;
/// The most unread authors an unread count checks for inbound list blocks
/// in stored rows.
const LOCAL_LIST_BLOCK_AUTHORS: usize = 10_000;

/// A like or repost row: URI, subject URI and CID, `created_at`, `via` URI
/// and CID.
type SubjectRow = (String, Option<String>, Option<Vec<u8>>, DateTime<Utc>, Option<String>, Option<Vec<u8>>);
/// A follow row: URI, subject, `created_at`, `via` URI and CID.
type FollowRow = (String, String, DateTime<Utc>, Option<String>, Option<Vec<u8>>);

#[derive(Debug, sqlx::FromRow)]
struct NotificationRow {
    id: i64,
    author_did: String,
    reason: String,
    reason_subject: Option<String>,
    record_uri: String,
    record_cid: String,
    indexed_at: DateTime<Utc>,
    /// On a `follow`: the starter pack the follow was made through.
    starter_pack_uri: Option<String>,
}

impl Hydrator {
    async fn seen_at(&self, me: &str) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
        sqlx::query_scalar("SELECT seen_at FROM notification_seen WHERE did = $1")
            .bind(me)
            .fetch_optional(self.pool())
            .await
    }

    /// The notification's record: stored post JSON, or the like / repost /
    /// follow record rebuilt from its row.
    async fn notification_records(&self, rows: &[NotificationRow]) -> Result<std::collections::HashMap<String, Value>, sqlx::Error> {
        let uris: Vec<String> = rows.iter().map(|r| r.record_uri.clone()).collect();
        let mut out = std::collections::HashMap::new();
        let posts: Vec<(String, Vec<u8>)> = sqlx::query_as(&format!("SELECT u.uri, p.record FROM {}", crate::db::posts::rows_named(1)))
            .bind(&uris)
            .fetch_all(self.pool())
            .await?;
        for (uri, record) in posts {
            out.insert(uri, crate::db::records::decode_value(self.pool(), &record).await?);
        }
        // A like's or repost's subject and `via` come back as their text:
        // rebuilt from their keys, or read from `odd_refs` when odd.
        for (table, ty, coll) in [("likes", "app.bsky.feed.like", 2), ("reposts", "app.bsky.feed.repost", 3)] {
            let rows: Vec<SubjectRow> = sqlx::query_as(&format!(
                "SELECT u.uri, ref_text(l.subj_author, l.subj_coll, l.subj_rkey, {coll}::smallint, l.author, l.rkey, 4::smallint), \
                   l.subj_cid, l.created_at, \
                   ref_text(l.via_author, l.via_coll, l.via_rkey, {coll}::smallint, l.author, l.rkey, 5::smallint), l.via_cid \
                 FROM unnest($1::text[]) AS u(uri) \
                 CROSS JOIN LATERAL ref_of(u.uri) r \
                 JOIN {table} l ON l.author = r.author AND l.rkey = r.rkey \
                 WHERE r.coll = {coll}"
            ))
            .bind(&uris)
            .fetch_all(self.pool())
            .await?;
            let cid = |c: Option<Vec<u8>>| c.as_deref().map(crate::db::ids::cid_from_db).unwrap_or_default();
            for (uri, subject, subject_cid, created, via_uri, via_cid) in rows {
                let mut record = json!({"$type": ty, "subject": {"uri": subject.unwrap_or_default(), "cid": cid(subject_cid)}, "createdAt": ts(created)});
                if let Some(via) = via_uri {
                    record["via"] = json!({"uri": via, "cid": cid(via_cid)});
                }
                out.insert(uri, record);
            }
        }
        // A follow's `via` comes back as its text: rebuilt from its key, or
        // read from `odd_refs` when it is odd.
        let follows: Vec<FollowRow> = sqlx::query_as(
            "SELECT u.uri, fs.did, f.created_at, \
               CASE WHEN f.via_coll = 0 THEN (SELECT o.raw FROM odd_refs o \
                      WHERE o.tbl = 4 AND o.author = f.author AND o.rkey = f.rkey AND o.slot = 5) \
                    WHEN f.via_coll IS NOT NULL THEN at_uri(f.via_author, f.via_coll, f.via_rkey) END, \
               f.via_cid \
             FROM unnest($1::text[]) AS u(uri) \
             CROSS JOIN LATERAL ref_of(u.uri) r \
             JOIN follows f ON f.author = r.author AND f.rkey = r.rkey \
             JOIN dids fs ON fs.id = f.subject \
             WHERE r.coll = 4",
        )
        .bind(&uris)
        .fetch_all(self.pool())
        .await?;
        for (uri, subject, created, via_uri, via_cid) in follows {
            let mut record = json!({"$type": "app.bsky.graph.follow", "subject": subject, "createdAt": ts(created)});
            if let Some(via) = via_uri {
                record["via"] = json!({"uri": via, "cid": via_cid.as_deref().map(crate::db::ids::cid_from_db).unwrap_or_default()});
            }
            out.insert(uri, record);
        }
        // `starterpack-joined` points at the joiner's profile record, as it
        // is now.
        let joiners: Vec<String> = uris.iter().filter_map(|u| crate::db::actors::profile_did(u)).map(str::to_string).collect();
        let profiles = crate::db::actors::records(self.pool(), &joiners).await?;
        out.extend(profiles.into_iter().map(|(did, record)| (crate::db::actors::profile_uri(&did), record)));
        Ok(out)
    }

    /// The current CID of each `starterpack-joined` row's profile record, so
    /// that the record and its CID change together when the profile is
    /// edited (design-v3 §8.6).
    async fn profile_cids(&self, rows: &[NotificationRow]) -> Result<std::collections::HashMap<String, String>, sqlx::Error> {
        let joiners: Vec<String> = rows.iter().filter(|r| r.reason == "starterpack-joined").map(|r| r.author_did.clone()).collect();
        if joiners.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        crate::db::actors::profile_cids(self.pool(), &joiners).await
    }

    /// `app.bsky.notification.listNotifications` (limit ≤ 100).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn list_notifications(&self, viewer: &Viewer, req: &Requester, limit: u32, cursor: Option<&str>, reasons: &[String]) -> ViewResult<Value> {
        self.list_notifications_in(viewer, req, limit, cursor, reasons, Table::Public, None).await
    }

    /// `refract.listNotifications` (refract design §5.3, §7.1): the
    /// caller's `refract_notifications`, under the filters of
    /// `listNotifications` plus the moderation gate with the request's
    /// Refract snapshot. A non-member gets an empty list; a member that is
    /// not ready has its tables applied in the scan and its Farsight blocks
    /// judged through `blocks` (a visitor's rounds). No `isRead`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn refract_list_notifications(
        &self,
        viewer: &Viewer,
        req: &Requester,
        member: bool,
        limit: u32,
        cursor: Option<&str>,
        blocks: Option<&mut crate::refract::handlers::Blocks>,
    ) -> ViewResult<Value> {
        if !member {
            return Ok(Ok(Self::emit(json!({ "notifications": [] }))));
        }
        self.list_notifications_in(viewer, req, limit, cursor, &[], Table::Refract, blocks).await
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn list_notifications_in(
        &self,
        viewer: &Viewer,
        req: &Requester,
        limit: u32,
        cursor: Option<&str>,
        reasons: &[String],
        table: Table,
        blocks: Option<&mut crate::refract::handlers::Blocks>,
    ) -> ViewResult<Value> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(Err(ViewError::new("AuthRequired", "Authentication required")));
        };
        let (at, id) = parse_cursor(cursor);
        // The member's preferences are private state too, applied after
        // hydration (and, for a Refract read by a member that is not
        // ready, in the scan with its tables).
        let prefs = self.reason_filter(me).await?;
        let in_scan = table == Table::Refract && !viewer.hydrate;
        // The scan applies none of the viewer's private state: every scanned
        // row is hydrated, and the viewer's mutes, blocks and thread mutes
        // drop rows afterwards (design-v3 §8.1 "Hydrate before filtering").
        // So what a member's read fetches and caches does not depend on what
        // it muted. A page can be short; the cursor follows the scan.
        let sql = format!(
            "SELECT n.id, n.author_did, n.reason, n.reason_subject, n.record_uri, n.record_cid, n.indexed_at, n.starter_pack_uri \
             FROM {} n WHERE n.recipient_did = $1 \
               AND ($2::timestamptz IS NULL OR (n.indexed_at, n.id) < ($2, $3)) \
               AND (cardinality($5::text[]) = 0 OR n.reason = ANY($5)) {} \
             ORDER BY n.indexed_at DESC, n.id DESC LIMIT $4",
            table.name(),
            if in_scan { format!("AND {} AND {}", exclusions(), preference_clause(6, 7)) } else { String::new() },
        );
        let mut scan = sqlx::query_as(&sql).bind(me).bind(at).bind(id).bind(i64::from(limit)).bind(reasons);
        if in_scan {
            scan = scan.bind(&prefs.hidden).bind(&prefs.follows_only);
        }
        let rows: Vec<NotificationRow> = scan.fetch_all(self.pool()).await?;
        let seen = if table == Table::Public { self.seen_at(me).await? } else { None };
        let authors: Vec<String> = rows.iter().map(|r| r.author_did.clone()).collect();
        let ctx = self.profile_context(viewer, req, &authors, None, super::Tiers::List).await?;
        let records = self.notification_records(&rows).await?;
        let profile_cids = self.profile_cids(&rows).await?;
        let labels = self.load_labels(&rows.iter().map(|r| r.record_uri.clone()).collect::<Vec<_>>()).await?;
        let threads: Vec<String> = rows
            .iter()
            .flat_map(|r| std::iter::once(&r.record_uri).chain(&r.reason_subject))
            .cloned()
            .collect();
        let muted_threads = self.in_muted_threads(viewer, &threads).await?;
        // The starter packs follows were made through (§8.6); one that no
        // longer resolves leaves its field out.
        let mut pack_uris: Vec<String> = rows.iter().filter_map(|r| r.starter_pack_uri.clone()).collect();
        pack_uris.sort_unstable();
        pack_uris.dedup();
        let mut packs: std::collections::HashMap<String, Value> = std::collections::HashMap::new();
        for chunk in pack_uris.chunks(25) {
            if let Ok(found) = self.get_starter_packs(viewer, req, chunk).await? {
                for pack in found.inner()["starterPacks"].as_array().into_iter().flatten() {
                    if let Some(uri) = pack.get("uri").and_then(Value::as_str) {
                        packs.insert(uri.to_string(), pack.clone());
                    }
                }
            }
        }
        // Refract: the moderation gate with the request's snapshot over the
        // authors and records (§5.3), and a not-ready member's Farsight
        // blocks, judged as a visitor's.
        let mut hidden_by_gate: std::collections::HashSet<String> = std::collections::HashSet::new();
        if table == Table::Refract {
            let mut subjects: Vec<String> = authors.clone();
            subjects.extend(rows.iter().map(|r| r.record_uri.clone()));
            subjects.sort_unstable();
            subjects.dedup();
            let gates = self.gate_many(req, &subjects).await?;
            hidden_by_gate.extend(gates.into_iter().filter(|(_, g)| g.is_hidden()).map(|(s, _)| s));
            if let Some(b) = blocks {
                b.round(&authors).await;
                hidden_by_gate.extend(authors.iter().filter(|a| b.blocked(a)).cloned());
            }
        } else if !rows.is_empty() {
            // An enforced takedown of the author or the record, as the
            // unread count leaves out ([`NOT_TAKEN_DOWN`]).
            let mut subjects: Vec<String> = authors.clone();
            subjects.extend(rows.iter().map(|r| r.record_uri.clone()));
            let down: Vec<String> = sqlx::query_scalar("SELECT DISTINCT subject FROM enforced_labels WHERE subject = ANY($1) AND val = '!takedown'")
                .bind(&subjects)
                .fetch_all(self.pool())
                .await?;
            hidden_by_gate.extend(down);
        }
        let followed: std::collections::HashSet<String> = if prefs.follows_only.is_empty() {
            std::collections::HashSet::new()
        } else {
            sqlx::query_scalar(
                "SELECT fs.did FROM follows f JOIN dids fs ON fs.id = f.subject \
                 WHERE f.author = (SELECT id FROM dids WHERE did = $1) AND fs.did = ANY($2)",
            )
                .bind(me)
                .bind(&authors)
                .fetch_all(self.pool())
                .await?
                .into_iter()
                .collect()
        };
        let dropped = |r: &NotificationRow| {
            let who = &ctx.viewer;
            hidden_by_gate.contains(&r.author_did)
                || hidden_by_gate.contains(&r.record_uri)
                || who.blocked_either_way(&r.author_did)
                || prefs.hidden.contains(&r.reason)
                || (prefs.follows_only.contains(&r.reason) && !followed.contains(&r.author_did))
                || who.muted.contains(&r.author_did)
                || (who.muted_reposts.contains(&r.author_did) && matches!(r.reason.as_str(), "repost" | "repost-via-repost"))
                || (who.muted_quotes.contains(&r.author_did) && r.reason == "quote")
                || muted_threads.contains(&r.record_uri)
                || r.reason_subject.as_ref().is_some_and(|s| muted_threads.contains(s))
                // A row naming a private post (#717; private posting §4.8),
                // as `exclusions` leaves it out of the count.
                || r.reason_subject.as_deref().is_some_and(is_private_uri)
                || records
                    .get(&r.record_uri)
                    .and_then(|record| record.pointer("/subject/uri"))
                    .and_then(Value::as_str)
                    .is_some_and(is_private_uri)
        };
        let notifications: Vec<Value> = rows
            .iter()
            .filter(|r| !dropped(r))
            .filter_map(|r| {
                let record = records.get(&r.record_uri)?.clone();
                let mut n = json!({
                    "uri": r.record_uri,
                    "cid": profile_cids.get(&r.author_did).filter(|_| r.reason == "starterpack-joined").unwrap_or(&r.record_cid),
                    "author": ctx.view(&r.author_did, ProfileKind::View),
                    "reason": r.reason,
                    "record": record,
                    "isRead": seen.is_some_and(|s| r.indexed_at <= s),
                    "indexedAt": ts(r.indexed_at),
                    "labels": labels.get(&r.record_uri).cloned().unwrap_or_default(),
                });
                if table == Table::Refract
                    && let Some(n) = n.as_object_mut()
                {
                    n.remove("isRead");
                }
                if let Some(s) = &r.reason_subject {
                    n["reasonSubject"] = json!(s);
                }
                if let Some(pack) = r.starter_pack_uri.as_ref().and_then(|u| packs.get(u)) {
                    n["starterPack"] = pack.clone();
                }
                Some(n)
            })
            .collect();
        let mut out = json!({ "notifications": notifications });
        if let Some(s) = seen {
            out["seenAt"] = json!(ts(s));
        }
        if rows.len() == usize::try_from(limit).unwrap_or(usize::MAX)
            && let Some(last) = rows.last()
        {
            out["cursor"] = json!(cursor_of(last.indexed_at, last.id));
        }
        Ok(Ok(Self::emit(out)))
    }

    /// `app.bsky.notification.getUnreadCount`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn unread_count(&self, viewer: &Viewer) -> ViewResult<Value> {
        self.unread_count_since(viewer, None).await
    }

    /// `getUnreadCount` with its `seenAt` parameter (design-v3 §11 G-4):
    /// when present it is the comparison point, in place of the stored
    /// last-seen time.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn unread_count_since(&self, viewer: &Viewer, seen_at: Option<DateTime<Utc>>) -> ViewResult<Value> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(Err(ViewError::new("AuthRequired", "Authentication required")));
        };
        let prefs = self.reason_filter(me).await?;
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM notifications n WHERE n.recipient_did = $1 AND {exclusions} AND {NOT_TAKEN_DOWN} AND {} \
               AND n.indexed_at > COALESCE($2::timestamptz, \
                   (SELECT seen_at FROM notification_seen WHERE did = $1), '-infinity')",
            preference_clause(3, 4),
            exclusions = exclusions(),
        ))
        .bind(me)
        .bind(seen_at)
        .bind(&prefs.hidden)
        .bind(&prefs.follows_only)
        .fetch_one(self.pool())
        .await?;
        // An inbound list block cannot be joined in SQL, so the count is
        // corrected (design-v3 §5.14.7): the unread rows' authors, newest
        // first, as many as the request may ask Farsight about, taken
        // before the viewer's mutes so that what is asked does not depend
        // on them; then the rows of the authors that block the viewer
        // through a list are subtracted, under the count's own exclusions.
        // Once full indexing holds every block and list (the interaction
        // rule), the inbound list blocks come from stored rows instead.
        let mut count = count;
        let local_lists = count > 0 && self.interactions().await.list_blocks();
        let lookup = if local_lists { None } else { crate::xrpc::backstop::farsight() };
        if count > 0 && (local_lists || lookup.is_some()) {
            // A count is not a render: it never starts a fallback call
            // (design-v3 §5.14.17.2 "Which lookups may ask").
            if let Some(lookup) = &lookup {
                lookup.set_no_fallback();
            }
            let cap = lookup.as_ref().map_or(LOCAL_LIST_BLOCK_AUTHORS, |l| l.capacity());
            let authors: Vec<String> = sqlx::query_scalar(
                "SELECT n.author_did FROM notifications n WHERE n.recipient_did = $1 \
                   AND n.indexed_at > COALESCE($2::timestamptz, \
                       (SELECT seen_at FROM notification_seen WHERE did = $1), '-infinity') \
                   AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = $1) \
                                   AND b.subject = (SELECT id FROM dids WHERE did = n.author_did)) \
                   AND NOT EXISTS (SELECT 1 FROM blocks b WHERE b.author = (SELECT id FROM dids WHERE did = n.author_did) \
                                   AND b.subject = (SELECT id FROM dids WHERE did = $1)) \
                 GROUP BY n.author_did ORDER BY max(n.indexed_at) DESC LIMIT $3",
            )
            .bind(me)
            .bind(seen_at)
            .bind(i64::try_from(cap).unwrap_or(i64::MAX))
            .fetch_all(self.pool())
            .await?;
            let blockers: Vec<String> = match &lookup {
                Some(lookup) => {
                    let mut by_list = lookup.inbound_list_blocks(me, &authors, &std::collections::HashSet::new()).await;
                    super::interactions::lift_followed_inbound(self.pool(), me, &mut by_list, super::interactions::Follows::Any).await;
                    by_list.into_keys().collect()
                }
                None => self.local_inbound_list_blocks(me, &authors).await?.into_keys().collect(),
            };
            if !blockers.is_empty() {
                let hidden: i64 = sqlx::query_scalar(&format!(
                    "SELECT count(*) FROM notifications n WHERE n.recipient_did = $1 AND {exclusions} AND {NOT_TAKEN_DOWN} AND {} \
                       AND n.indexed_at > COALESCE($2::timestamptz, \
                           (SELECT seen_at FROM notification_seen WHERE did = $1), '-infinity') \
                       AND n.author_did = ANY($3)",
                    preference_clause(4, 5),
                    exclusions = exclusions(),
                ))
                .bind(me)
                .bind(seen_at)
                .bind(&blockers)
                .bind(&prefs.hidden)
                .bind(&prefs.follows_only)
                .fetch_one(self.pool())
                .await?;
                count = (count - hidden).max(0);
            }
        }
        Ok(Ok(Self::emit(json!({ "count": count }))))
    }

    /// `refract.getUnreadCount` (refract design §5.3, §7.1): the caller's
    /// `refract_notifications` newer than `seen_at` (else the stored
    /// last-seen time), under the count's exclusions and, in SQL, the
    /// request's Refract snapshot, account statuses and local takedowns.
    /// Inbound list blocks are subtracted as `getUnreadCount` does; for a
    /// member that is not ready, through `blocks`. A non-member counts 0.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn refract_unread_count(
        &self,
        viewer: &Viewer,
        req: &Requester,
        member: bool,
        seen_at: Option<DateTime<Utc>>,
        blocks: Option<&mut crate::refract::handlers::Blocks>,
    ) -> ViewResult<Value> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(Err(ViewError::new("AuthRequired", "Authentication required")));
        };
        if !member {
            return Ok(Ok(Self::emit(json!({ "count": 0 }))));
        }
        let prefs = self.reason_filter(me).await?;
        let snapshot = self.refract_snapshot(req).await;
        let mut all_but_kept: Vec<String> = Vec::new();
        let mut posts_only: Vec<String> = Vec::new();
        for (did, rule) in &snapshot.by_collection {
            match rule {
                crate::refract::CollectionRule::AllButKept => all_but_kept.push(did.clone()),
                crate::refract::CollectionRule::PostsOnly => posts_only.push(did.clone()),
            }
        }
        let wholesale: Vec<String> = snapshot.wholesale.iter().cloned().collect();
        let records: Vec<String> = snapshot.records.iter().cloned().collect();
        let mut kept: Vec<String> = vec![crate::refract::snapshot::NSID_PROFILE.to_string(), crate::refract::snapshot::NSID_FOLLOW.to_string()];
        kept.extend(crate::firehose::backfill::OFF_SELF_RECORDS.iter().map(|c| (*c).to_string()));
        let sql = format!(
            "SELECT count(*) FROM refract_notifications n WHERE n.recipient_did = $1 AND {exclusions} AND {} \
               AND n.indexed_at > COALESCE($2::timestamptz, \
                   (SELECT seen_at FROM notification_seen WHERE did = $1), '-infinity') \
               AND n.author_did <> ALL($5) AND n.record_uri <> ALL($6) \
               AND NOT (n.author_did = ANY($7) AND split_part(n.record_uri, '/', 4) <> ALL($9)) \
               AND NOT (n.author_did = ANY($8) AND split_part(n.record_uri, '/', 4) = 'app.bsky.feed.post') \
               AND NOT {} \
               AND {NOT_TAKEN_DOWN} \
               AND ($10::text[] IS NULL OR n.author_did = ANY($10))",
            preference_clause(3, 4),
            crate::moderation::hidden_status_sql(
                "EXISTS (SELECT 1 FROM actors a JOIN dids ad ON ad.id = a.id WHERE ad.did = n.author_did \
                   AND a.account_status IN ('deactivated', 'takendown', 'suspended', 'deleted'))",
                "(SELECT nd.id FROM dids nd WHERE nd.did = n.author_did)",
                "n.author_did",
                "$11",
            ),
            exclusions = exclusions(),
        );
        let relays = self.hidden_relays().await;
        let count = |only: Option<Vec<String>>| {
            sqlx::query_scalar::<_, i64>(&sql)
                .bind(me)
                .bind(seen_at)
                .bind(&prefs.hidden)
                .bind(&prefs.follows_only)
                .bind(&wholesale)
                .bind(&records)
                .bind(&all_but_kept)
                .bind(&posts_only)
                .bind(&kept)
                .bind(only)
                .bind(&relays)
                .fetch_one(self.pool())
        };
        let mut total = count(None).await?;
        if total > 0 {
            // The unread rows' authors, newest first, as many as one
            // request may ask Farsight about.
            // Once full indexing holds every block and list (the
            // interaction rule), a ready member's inbound list blocks come
            // from stored rows instead of Farsight.
            let local_lists = viewer.hydrate && self.interactions().await.list_blocks();
            let ready_lookup = if viewer.hydrate && !local_lists { crate::xrpc::backstop::farsight() } else { None };
            let cap = ready_lookup.as_ref().map_or(FARSIGHT_AUTHORS, |l| l.capacity().min(FARSIGHT_AUTHORS));
            let authors: Vec<String> = sqlx::query_scalar(
                "SELECT n.author_did FROM refract_notifications n WHERE n.recipient_did = $1 \
                   AND n.indexed_at > COALESCE($2::timestamptz, \
                       (SELECT seen_at FROM notification_seen WHERE did = $1), '-infinity') \
                 GROUP BY n.author_did ORDER BY max(n.indexed_at) DESC LIMIT $3",
            )
            .bind(me)
            .bind(seen_at)
            .bind(i64::try_from(cap).unwrap_or(i64::MAX))
            .fetch_all(self.pool())
            .await?;
            let blockers: Vec<String> = if local_lists {
                self.local_inbound_list_blocks(me, &authors).await?.into_keys().collect()
            } else if let Some(lookup) = ready_lookup {
                lookup.set_no_fallback();
                let mut by_list = lookup.inbound_list_blocks(me, &authors, &std::collections::HashSet::new()).await;
                super::interactions::lift_followed_inbound(self.pool(), me, &mut by_list, super::interactions::Follows::Any).await;
                by_list.into_keys().collect()
            } else if let Some(b) = blocks {
                b.round(&authors).await;
                authors.into_iter().filter(|a| b.blocked(a)).collect()
            } else {
                Vec::new()
            };
            if !blockers.is_empty() {
                total = (total - count(Some(blockers)).await?).max(0);
            }
        }
        Ok(Ok(Self::emit(json!({ "count": total }))))
    }

    /// `app.bsky.notification.updateSeen`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn update_seen(&self, viewer: &Viewer, seen_at: &str) -> ViewResult<Value> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(Err(ViewError::new("AuthRequired", "Authentication required")));
        };
        let Ok(t) = DateTime::parse_from_rfc3339(seen_at) else {
            return Ok(Err(ViewError::new("InvalidRequest", "seenAt must be a datetime")));
        };
        sqlx::query(
            "INSERT INTO notification_seen (did, seen_at) VALUES ($1, LEAST($2, now())) \
             ON CONFLICT (did) DO UPDATE SET seen_at = GREATEST(notification_seen.seen_at, LEAST(EXCLUDED.seen_at, now()))",
        )
        .bind(me)
        .bind(t.with_timezone(&Utc))
        .execute(self.pool())
        .await?;
        Ok(Ok(Self::emit(json!({}))))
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

    const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
    const DAVE: &str = "did:plc:dddddddddddddddddddddddd";

    #[tokio::test]
    async fn every_reason_hydrates_its_record_and_blocks_exclude_both_ways() {
        let Some(db) = fresh_db("hydration_notification_reasons").await else {
            return;
        };
        let p = &db.pool;
        for (d, h) in [(ALICE, "alice.test"), (BOB, "bob.test"), (CAROL, "carol.test"), (DAVE, "dave.test")] {
            actor(p, d, h, h).await;
        }
        let root = post(p, ALICE, "3kroot222222", "root", None, None).await;
        let reply = post(p, BOB, "3kreply22222", "reply", Some(&root), Some(&root)).await;
        let mention = post(p, BOB, "3kmention222", "hi @alice.test", None, None).await;
        let quote = post(p, BOB, "3kquote22222", "quoting", None, None).await;
        let (like, repost, follow) = (
            format!("at://{BOB}/app.bsky.feed.like/3klike"),
            format!("at://{BOB}/app.bsky.feed.repost/3krepost"),
            format!("at://{BOB}/app.bsky.graph.follow/3kfollow"),
        );
        crate::test_support::interactions::Interaction::like(BOB, "3klike", &root).cid("bafyroot").put(p).await;
        crate::test_support::interactions::Interaction::repost(BOB, "3krepost", &root).cid("bafyroot").put(p).await;
        crate::test_support::graph::follow(p, BOB, ALICE, "3kfollow").await;
        for (reason, uri, subject) in [
            ("reply", &reply, Some(&root)),
            ("mention", &mention, None),
            ("quote", &quote, Some(&root)),
            ("like", &like, Some(&root)),
            ("repost", &repost, Some(&root)),
            ("follow", &follow, None),
        ] {
            sqlx::query(
                "INSERT INTO notifications (recipient_did, author_did, reason, reason_subject, record_uri, record_cid) \
                 VALUES ($1, $2, $3, $4, $5, 'bafy')",
            )
            .bind(ALICE)
            .bind(BOB)
            .bind(reason)
            .bind(subject)
            .bind(uri)
            .execute(p)
            .await
            .expect("notification");
        }
        // Carol blocks Alice; Alice blocks Dave. Both directions exclude.
        for (i, (author, subject, n)) in [(CAROL, ALICE, "carol"), (ALICE, DAVE, "dave")].into_iter().enumerate() {
            crate::test_support::graph::block(p, author, subject, &i.to_string()).await;
            let other = if author == ALICE { subject } else { author };
            exec(p, &format!("INSERT INTO notifications (recipient_did, author_did, reason, record_uri, record_cid) VALUES ('{ALICE}', '{other}', 'follow', 'at://{other}/app.bsky.graph.follow/{n}', 'bafy')")).await;
        }
        let h = hydrator(p, ScopeSets::default());
        let me = Viewer {
            did: Some(ALICE.into()),
            hydrate: true,
        };
        let req = Requester::test();
        let l = h.list_notifications(&me, &req,100, None, &[]).await.expect("db").expect("view");
        let list = l.inner()["notifications"].as_array().expect("list");
        let by_reason: std::collections::HashMap<&str, &Value> = list.iter().map(|n| (n["reason"].as_str().expect("reason"), n)).collect();
        assert_eq!(list.len(), 6, "blocked authors (both directions) are excluded: {list:?}");
        assert!(list.iter().all(|n| n["author"]["did"] == BOB));
        assert_eq!(by_reason["reply"]["record"]["text"], "reply");
        assert_eq!(by_reason["reply"]["reasonSubject"], json!(root));
        assert_eq!(by_reason["mention"]["record"]["text"], "hi @alice.test");
        assert_eq!(by_reason["quote"]["record"]["text"], "quoting");
        assert_eq!(by_reason["like"]["record"], json!({"$type": "app.bsky.feed.like", "subject": {"uri": root, "cid": "bafyroot"}, "createdAt": by_reason["like"]["record"]["createdAt"]}));
        assert_eq!(by_reason["repost"]["record"]["$type"], "app.bsky.feed.repost");
        assert_eq!(by_reason["repost"]["record"]["subject"]["uri"], json!(root));
        assert_eq!(by_reason["follow"]["record"]["subject"], ALICE);
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 6, "the count uses the same exclusions");

        // Paging with the indexed_at::id cursor. The cursor follows the scan,
        // which includes the two rows the blocks drop: the first page is
        // short, and nothing is lost.
        let first = h.list_notifications(&me, &req,4, None, &[]).await.expect("db").expect("view");
        assert_eq!(first.inner()["notifications"].as_array().map(Vec::len), Some(2));
        let cursor = first.inner()["cursor"].as_str().expect("cursor").to_string();
        assert!(cursor.contains("::"));
        let rest = h.list_notifications(&me, &req,4, Some(&cursor), &[]).await.expect("db").expect("view");
        assert_eq!(rest.inner()["notifications"].as_array().map(Vec::len), Some(4));
        let cursor = rest.inner()["cursor"].as_str().expect("cursor").to_string();
        let end = h.list_notifications(&me, &req,4, Some(&cursor), &[]).await.expect("db").expect("view");
        assert_eq!(end.inner()["notifications"], json!([]));
        assert!(end.inner().get("cursor").is_none());
        db.drop_db().await;
    }

    /// B-77: an author who blocks the viewer through a list sends it no
    /// notifications, in the list and in the unread count.
    #[tokio::test]
    async fn an_inbound_list_blocker_is_left_out_of_the_list_and_the_count() {
        use crate::farsight::lookup::testing::engine;
        use crate::hydration::testing::hydrator_with_farsight;
        use crate::xrpc::backstop::{self, Selected};

        let Some(db) = fresh_db("hydration_notifications_list_block").await else {
            return;
        };
        let p = &db.pool;
        for (d, h) in [(ALICE, "alice.test"), (BOB, "bob.test"), (CAROL, "carol.test")] {
            actor(p, d, h, h).await;
        }
        for (author, n) in [(BOB, 1), (BOB, 2), (CAROL, 3)] {
            crate::test_support::graph::follow(p, author, ALICE, &n.to_string()).await;
            exec(p, &format!(
                "INSERT INTO notifications (recipient_did, author_did, reason, record_uri, record_cid) VALUES \
                 ('{ALICE}', '{author}', 'follow', 'at://{author}/app.bsky.graph.follow/{n}', 'bafy')"
            )).await;
        }
        let (farsight, fake) = engine("").await;
        fake.blockers.lock().expect("blockers").insert(BOB.to_string());
        let h = hydrator_with_farsight(p, ScopeSets::default(), farsight.clone());
        let me = Viewer {
            did: Some(ALICE.into()),
            hydrate: true,
        };
        let req = Requester::test();
        // Without a handle nothing is known of the list block.
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 3);
        // Bob's follows of Alice are taken away first: a blocker that follows
        // the viewer has its list block lifted (the list follow exemption).
        exec(p, &format!("DELETE FROM follows WHERE author = (SELECT id FROM dids WHERE did = '{BOB}')")).await;
        crate::counts::before_read(p).await;
        let selected = Selected::by_ip("203.0.113.9".parse().expect("ip"));
        selected.attach_farsight(farsight.request(&req));
        backstop::scope(selected, async {
            assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 1);
            let l = h.list_notifications(&me, &req, 50, None, &[]).await.expect("db").expect("view");
            let authors: Vec<&str> = l.inner()["notifications"].as_array().expect("list").iter().map(|n| n["author"]["did"].as_str().expect("did")).collect();
            assert_eq!(authors, [CAROL]);
        })
        .await;
        // Bob follows Alice again: his list block is lifted and his
        // notifications count.
        crate::test_support::graph::follow(p, BOB, ALICE, "4").await;
        let selected = Selected::by_ip("203.0.113.9".parse().expect("ip"));
        selected.attach_farsight(farsight.request(&req));
        backstop::scope(selected, async {
            assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 3);
        })
        .await;
        db.drop_db().await;
    }

    #[tokio::test]
    async fn list_count_seen_and_exclusions() {
        let Some(db) = fresh_db("hydration_notifications").await else {
            return;
        };
        let p = &db.pool;
        actor(p, ALICE, "alice.test", "Alice").await;
        actor(p, BOB, "bob.test", "Bob").await;
        let root = post(p, ALICE, "3kaaaaaaaaaa2", "root", None, None).await;
        let reply = post(p, BOB, "3kaaaaaaaaaa3", "reply", Some(&root), Some(&root)).await;
        crate::test_support::interactions::Interaction::like(BOB, "1", &root).cid("bafyroot").put(p).await;
        exec(p, &format!("INSERT INTO notifications (recipient_did, author_did, reason, reason_subject, record_uri, record_cid) VALUES \
                 ('{ALICE}', '{BOB}', 'reply', '{root}', '{reply}', 'bafyr'), \
                 ('{ALICE}', '{BOB}', 'like', '{root}', 'at://{BOB}/app.bsky.feed.like/1', 'bafyl')")).await;
        let h = hydrator(p, ScopeSets::default());
        let me = Viewer {
            did: Some(ALICE.into()),
            hydrate: true,
        };
        let req = Requester::test();
        let l = h.list_notifications(&me, &req,50, None, &[]).await.expect("db").expect("view");
        let n = l.inner()["notifications"].as_array().expect("list");
        assert_eq!(n.len(), 2);
        assert!(n.iter().any(|x| x["reason"] == "like" && x["record"]["$type"] == "app.bsky.feed.like"));
        assert!(n.iter().all(|x| x["isRead"] == false));
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 2);

        // Reason filter.
        let only = h.list_notifications(&me, &req,50, None, &["reply".into()]).await.expect("db").expect("view");
        assert_eq!(only.inner()["notifications"].as_array().map(Vec::len), Some(1));

        // B-42: preferences are consulted. With no row, the defaults.
        let prefs = h.get_notification_preferences(&me).await.expect("db").expect("view");
        assert_eq!(prefs.inner()["preferences"], crate::hydration::notification_prefs::defaults());
        let reasons = |v: &Value| -> Vec<String> {
            v["notifications"].as_array().expect("list").iter().map(|x| x["reason"].as_str().expect("reason").to_string()).collect()
        };
        // `list: false` takes likes out of the list and the count; `chat`
        // in the input is ignored.
        let put = json!({"like": {"include": "all", "list": false, "push": true}, "chat": {"include": "accepted", "push": false}});
        let stored = h.put_notification_preferences(&me, &put).await.expect("db").expect("stored");
        assert_eq!(stored.inner()["preferences"]["like"]["list"], false);
        assert_eq!(stored.inner()["preferences"]["chat"], json!({"include": "all", "push": true}));
        assert_eq!(stored.inner()["preferences"].as_object().map(serde_json::Map::len), Some(13));
        let l = h.list_notifications(&me, &req, 50, None, &[]).await.expect("db").expect("view");
        assert_eq!(reasons(l.inner()), ["reply"]);
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 1);
        // `include: follows` keeps a reason only from accounts the member
        // follows; another key's put leaves the first one stored.
        let put = json!({"reply": {"include": "follows", "list": true, "push": true}});
        let stored = h.put_notification_preferences(&me, &put).await.expect("db").expect("stored");
        assert_eq!(stored.inner()["preferences"]["like"]["list"], false);
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 0);
        let l = h.list_notifications(&me, &req, 50, None, &[]).await.expect("db").expect("view");
        assert_eq!(l.inner()["notifications"], json!([]));
        crate::test_support::graph::follow(p, ALICE, BOB, "9").await;
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 1);
        let l = h.list_notifications(&me, &req, 50, None, &[]).await.expect("db").expect("view");
        assert_eq!(reasons(l.inner()), ["reply"]);
        // A bad value is refused and changes nothing.
        let bad = json!({"quote": {"include": "mutuals", "list": true, "push": true}});
        assert_eq!(h.put_notification_preferences(&me, &bad).await.expect("db").expect_err("bad").error, "InvalidRequest");
        let prefs = h.get_notification_preferences(&me).await.expect("db").expect("view");
        assert_eq!(prefs.inner()["preferences"]["reply"]["include"], "follows");
        exec(p, "DELETE FROM notification_preferences_v2").await;
        exec(p, "DELETE FROM follows").await;

        // B-59: a muted thread sends no notifications (the reply under the
        // root, and the like of the root), and its posts say so.
        h.set_thread_mute(&me, &root, true).await.expect("db").expect("muted");
        h.set_thread_mute(&me, &root, true).await.expect("db").expect("idempotent");
        let l = h.list_notifications(&me, &req,50, None, &[]).await.expect("db").expect("view");
        assert_eq!(l.inner()["notifications"], json!([]));
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 0);
        let state = h.post_viewer(&me, &[root.clone(), reply.clone()]).await.expect("db");
        assert_eq!((&state[&root]["threadMuted"], &state[&reply]["threadMuted"]), (&json!(true), &json!(true)));
        let other = Viewer {
            did: Some(BOB.into()),
            hydrate: true,
        };
        assert!(h.post_viewer(&other, std::slice::from_ref(&root)).await.expect("db")[&root].get("threadMuted").is_none());
        // An upstream view of a reply that is not stored takes its root
        // from its record.
        let far = json!({"uri": "at://did:plc:zzzzzzzzzzzzzzzzzzzzzzzz/app.bsky.feed.post/3kfar", "cid": "bafyfar",
            "author": {"did": "did:plc:zzzzzzzzzzzzzzzzzzzzzzzz", "handle": "far.example"},
            "record": {"text": "far reply", "reply": {"root": {"uri": root, "cid": "bafyroot"}, "parent": {"uri": root, "cid": "bafyroot"}}}});
        let (mine, _, _) = h.normalized(&me, &req, far.clone()).await.expect("db");
        assert_eq!(mine["viewer"]["threadMuted"], true);
        let (theirs, _, _) = h.normalized(&other, &req, far).await.expect("db");
        assert!(theirs["viewer"].get("threadMuted").is_none());
        h.set_thread_mute(&me, &root, false).await.expect("db").expect("unmuted");
        h.set_thread_mute(&me, &root, false).await.expect("db").expect("unmute is idempotent");
        let l = h.list_notifications(&me, &req,50, None, &[]).await.expect("db").expect("view");
        assert_eq!(l.inner()["notifications"].as_array().map(Vec::len), Some(2));
        assert!(h.post_viewer(&me, std::slice::from_ref(&root)).await.expect("db")[&root].get("threadMuted").is_none());

        // The root is not looked up, must be a post's at-uri, public or
        // private (private posting §4.11), and the cap (3 in tests) refuses
        // a new thread but not a repeat.
        let private_root = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/1";
        assert_eq!(h.set_thread_mute(&me, private_root, true).await.expect("db").expect("a private root").inner(), &json!({}));
        h.set_thread_mute(&me, private_root, false).await.expect("db").expect("unmuted");
        for bad in [
            "not a uri",
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.feed.like/1",
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate",
            "at://alice.test/app.bsky.feed.post/1",
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.feed.post/1/extra",
        ] {
            let e = h.set_thread_mute(&me, bad, true).await.expect("db").expect_err(bad);
            assert_eq!(e.error, "InvalidRequest", "{bad}");
        }
        let unknown = |n: u8| format!("at://did:plc:zzzzzzzzzzzzzzzzzzzzzzzz/app.bsky.feed.post/{n}");
        for n in 0..3 {
            h.set_thread_mute(&me, &unknown(n), true).await.expect("db").expect("a post nobody stored");
        }
        let e = h.set_thread_mute(&me, &unknown(3), true).await.expect("db").expect_err("past the cap");
        assert!(e.message.contains("limit"), "{}", e.message);
        h.set_thread_mute(&me, &unknown(0), true).await.expect("db").expect("a repeat at the cap");
        h.set_thread_mute(&other, &unknown(3), true).await.expect("db").expect("another member's own cap");
        exec(p, "DELETE FROM thread_mutes").await;

        // updateSeen clamps to now and never moves back.
        h.update_seen(&me, "2099-01-01T00:00:00Z").await.expect("db").expect("seen");
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 0);
        h.update_seen(&me, "2000-01-01T00:00:00Z").await.expect("db").expect("seen");
        assert_eq!(h.unread_count(&me).await.expect("db").expect("view").inner()["count"], 0);
        // G-4: an explicit seenAt is the comparison point, whatever is stored.
        let since = |t: &str| {
            let t = DateTime::parse_from_rfc3339(t).expect("t").with_timezone(&Utc);
            let h = &h;
            let me = &me;
            async move { h.unread_count_since(me, Some(t)).await.expect("db").expect("view").inner()["count"].clone() }
        };
        assert_eq!(since("2000-01-01T00:00:00Z").await, 2);
        assert_eq!(since("2099-01-01T00:00:00Z").await, 0);
        let l = h.list_notifications(&me, &req,50, None, &[]).await.expect("db").expect("view");
        assert!(l.inner()["notifications"].as_array().expect("list").iter().all(|x| x["isRead"] == true));

        // Muting Bob hides his notifications.
        exec(p, &format!("INSERT INTO mutes (viewer_did, subject_did) VALUES ('{ALICE}', '{BOB}')")).await;
        let l = h.list_notifications(&me, &req,50, None, &[]).await.expect("db").expect("view");
        assert_eq!(l.inner()["notifications"], json!([]));

        // Scoped mutes (B-34): a repost mute excludes only the repost
        // reasons, a quote mute only `quote`.
        exec(p, "DELETE FROM mutes").await;
        exec(p, &format!("INSERT INTO notifications (recipient_did, author_did, reason, reason_subject, record_uri, record_cid) VALUES \
                 ('{ALICE}', '{BOB}', 'repost', '{root}', 'at://{BOB}/app.bsky.feed.repost/1', 'bafyp'), \
                 ('{ALICE}', '{BOB}', 'quote', '{root}', 'at://{BOB}/app.bsky.feed.post/3kaaaaaaaaaa9', 'bafyq')")).await;
        let unread = || async {
            h.unread_count(&me).await.expect("db").expect("view").inner()["count"]
                .as_i64()
                .expect("count")
        };
        let base = unread().await;
        assert!(base >= 2, "{base}");
        for (scope, hidden) in [("reposts", 1), ("quotes", 1), ("reposts_and_quotes", 2)] {
            exec(p, "DELETE FROM mutes").await;
            exec(p, &format!("INSERT INTO mutes (viewer_did, subject_did, scope) VALUES ('{ALICE}', '{BOB}', '{scope}')")).await;
            assert_eq!(unread().await, base - hidden, "{scope}");
        }
        exec(p, &format!("UPDATE mutes SET scope = 'full' WHERE viewer_did = '{ALICE}'")).await;
        assert_eq!(unread().await, 0);
        db.drop_db().await;
    }
}
