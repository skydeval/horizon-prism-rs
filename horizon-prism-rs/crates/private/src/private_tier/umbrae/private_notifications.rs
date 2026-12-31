//! `tools.umbrae.private.listNotifications`, `getUnreadCount` and
//! `updateSeen` (Umbrae v0.10.11): a caller's notifications from the
//! private spaces served here.
//!
//! - **Who a record notifies** is the library's (`notify_targets`): a like
//!   or repost its subject's author; a reply the parent's author and the
//!   root's; a quote of a post its author; each mentioned account. One row
//!   per record and recipient (`reply` over `quote` over `mention`), written
//!   with the record at sync and gone with it.
//! - **The live check,** on every page and every count
//!   (`notification_shown`): `private_read` shows the record to the
//!   recipient under the rules of its own space, its author is active, and
//!   it isn't taken down. A subject held here must be shown to the
//!   recipient too, and `reasonSubject` is where the subject lives now
//!   (`current_subject`). So a mention notifies only accounts the space's
//!   owner admits, and losing access loses the items. Gates are the
//!   client's: a reply or quote they refuse still notifies.
//! - **Follow rows:** one per (owner, account) and reason, at Prism's
//!   clock: `follow-request` when a request is taken, shown to the owner
//!   while it is pending (`follow_request_shown`); `follow-approved` when a
//!   pending request is resolved by an approval, shown to the follower
//!   while it follows (`follow_approved_shown`). An approval nobody asked
//!   for gives none.
//! - **Read state** is Prism's own clock (`is_read`): unread when Prism
//!   first saw the record after `seenAt` and its `createdAt` is less than
//!   an hour before it. `seenAt` only moves forward, never past now
//!   (`advance_seen`).
//! - **Order:** `(indexedAt, key)` descending; `indexedAt` the earlier of
//!   `createdAt` and the first sighting (a follow row's time), the key the
//!   record's URI or `<reason>:<author>`. The cursor is a position only,
//!   given exactly when the page is full.
//! - An author the caller mutes through a subscribed list held here is
//!   left out, as in `getTimeline`.
//! - **Bounded:** a read of rows is a fixed number of statements, then a
//!   bounded number per item; a page reads again only while it isn't full
//!   and rows remain.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae::private::{NOTIFY_READ_GRACE_MS, NotifyReason, PrivateRead, advance_seen, current_subject, datetime_ms, is_read, notify_targets, parse_datetime_ms};
use umbrae_core::drisl;
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::Target;

use super::engine::{RowOut, lock_space};
use super::private_accounts as pa;
use super::private_serve::Memo;
use super::private_timeline::{ms_sql, sort_sql};
use super::{Held, Umbrae};

/// `getUnreadCount`: rows read per source, and the count's cap.
const UNREAD_READ: usize = 300;
pub(crate) const UNREAD_CAP: usize = 100;
/// The rows one read takes from a source, at most.
const MAX_READ: usize = 400;
/// The accounts one record notifies, at most.
const MAX_TARGETS: usize = 53;
/// The backfill's `worker_state` key.
pub(crate) const BACKFILL_KEY: &str = "umbrae_private_notify_backfill";

/// Every reason, for reading a `reasons` filter.
const REASONS: [NotifyReason; 7] =
    [NotifyReason::Mention, NotifyReason::Reply, NotifyReason::Quote, NotifyReason::Like, NotifyReason::Repost, NotifyReason::FollowRequest, NotifyReason::FollowApproved];

/// The reasons a `reasons` filter names, as their words; a word that is no
/// reason names none. `None` for no filter.
pub(crate) fn wanted(words: &[String]) -> Option<Vec<String>> {
    (!words.is_empty()).then(|| REASONS.iter().map(|r| r.as_str()).filter(|r| words.iter().any(|w| w == r)).map(str::to_string).collect())
}

/// Write the follow row of `reason` for `(owner, account)` at Prism's
/// clock, replacing an earlier one.
pub(crate) async fn follow_row(conn: &mut PgConnection, owner: &str, account: &str, reason: NotifyReason) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO private_umbrae_follow_notes (owner_did, account_did, reason, at) VALUES ($1, $2, $3, clock_timestamp()) \
         ON CONFLICT (owner_did, account_did, reason) DO UPDATE SET at = EXCLUDED.at",
    )
    .bind(owner)
    .bind(account)
    .bind(reason.as_str())
    .execute(conn)
    .await?;
    Ok(())
}

/// Whom the held row `r` notifies, from its stored value: nothing unless
/// it is a counted post, like or repost in a private account's space.
fn targets_of(uri: &str, checked: &str, value: &[u8]) -> Vec<(String, &'static str, Option<String>)> {
    if !matches!(checked, "pa_post" | "pa_like" | "pa_repost") {
        return Vec::new();
    }
    let (Ok(uri), Ok(drisl::Value::Map(value))) = (SpaceRecordUri::parse(uri), drisl::decode(value)) else { return Vec::new() };
    notify_targets(&uri, &value).into_iter().take(MAX_TARGETS).map(|t| (t.recipient, t.reason.as_str(), t.reason_subject.as_ref().map(pa::target_text))).collect()
}

/// Insert one record's target rows (existing ones kept), each at the
/// record's place: the earlier of its `createdAt` and first sighting.
async fn insert_targets(conn: &mut PgConnection, space_id: i64, repo: &str, collection: &str, rkey: &str, targets: &[(String, &'static str, Option<String>)]) -> Result<(), sqlx::Error> {
    if targets.is_empty() {
        return Ok(());
    }
    sqlx::query(&format!(
        "INSERT INTO private_umbrae_notify_targets (space_id, repo, collection, rkey, recipient, reason, subject, uri, at_ms) \
         SELECT r.space_id, r.repo, r.collection, r.rkey, t.recipient, t.reason, t.subject, r.uri, {} \
         FROM private_space_records r, unnest($5::text[], $6::text[], $7::text[]) AS t (recipient, reason, subject) \
         WHERE (r.space_id, r.repo, r.collection, r.rkey) = ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        sort_sql()
    ))
    .bind(space_id)
    .bind(repo)
    .bind(collection)
    .bind(rkey)
    .bind(targets.iter().map(|t| t.0.as_str()).collect::<Vec<_>>())
    .bind(targets.iter().map(|t| t.1).collect::<Vec<_>>())
    .bind(targets.iter().map(|t| t.2.clone()).collect::<Vec<_>>())
    .execute(conn)
    .await?;
    Ok(())
}

/// A synced row's notification targets, rewritten after its upsert: always
/// deleted, derived again only from a counted post, like or repost, a
/// deleted account never among them.
pub(crate) async fn write_targets(conn: &mut PgConnection, space_id: i64, r: &RowOut, gone: &HashSet<String>) -> Result<(), sqlx::Error> {
    if !r.uri.contains(&format!("/{}/", pa::PRIVATE_SPACE_TYPE)) {
        return Ok(());
    }
    sqlx::query("DELETE FROM private_umbrae_notify_targets WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .execute(&mut *conn)
        .await?;
    let targets: Vec<_> = targets_of(&r.uri, r.checked, &r.value).into_iter().filter(|t| !gone.contains(&t.0)).collect();
    insert_targets(conn, space_id, &r.repo, &r.collection, &r.rkey, &targets).await
}

/// A held record a notification may come from, for one recipient.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Row {
    reason: String,
    /// What the record acts on, as it names it.
    subject: Option<String>,
    at_ms: i64,
    space_id: i64,
    repo: String,
    uri: String,
    cid: String,
    value: Vec<u8>,
    /// Prism's first sighting, Unix milliseconds.
    seen_ms: i64,
}

/// A follow row for the caller: `author` the requester (`follow-request`)
/// or the owner (`follow-approved`).
#[derive(Debug, Clone, sqlx::FromRow)]
struct Follow {
    reason: String,
    author: String,
    at_ms: i64,
}

enum What {
    Record(Row),
    Follow(Follow),
}

/// A candidate at its place `(at_ms, key)`.
struct Note {
    at_ms: i64,
    key: String,
    what: What,
}

impl Note {
    fn pos(&self) -> (i64, String) {
        (self.at_ms, self.key.clone())
    }
}

/// Newest first: later first, then the greater key in byte order.
fn order(a: &(i64, String), b: &(i64, String)) -> std::cmp::Ordering {
    b.0.cmp(&a.0).then_with(|| b.1.as_bytes().cmp(a.1.as_bytes()))
}

/// What one call's notifications are decided with.
struct Deciding {
    memo: Memo,
    /// The accounts the caller mutes through subscribed lists.
    muted: HashSet<String>,
    /// The served private spaces, by owner.
    served: HashMap<String, Arc<Held>>,
    /// The caller's stored `seenAt`, Unix milliseconds.
    seen: Option<i64>,
}

/// What a read of candidates is bounded by, for the unread count: records
/// placed after `at` and first seen after `seen`, follow rows after `seen`.
#[derive(Clone, Copy)]
struct Newer {
    at: i64,
    seen: i64,
}

impl Umbrae {
    /// The caller's stored `seenAt` for its private notifications, Unix
    /// milliseconds; `None` with none.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_seen(&self, caller: &str) -> Result<Option<i64>, sqlx::Error> {
        sqlx::query_scalar("SELECT seen_ms FROM private_umbrae_private_seen WHERE did = $1").bind(caller).fetch_optional(&self.pool).await
    }

    /// `updateSeen`: the caller's `seenAt` after `asked_ms`, by
    /// `umbrae::private::advance_seen`: never later than Prism's clock,
    /// never earlier than the one stored.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn update_private_seen(&self, caller: &str, asked_ms: i64) -> Result<(), sqlx::Error> {
        let stored = self.private_seen(caller).await?;
        let next = advance_seen(stored, asked_ms, Utc::now().timestamp_millis());
        // Beside another call, the later one stands.
        sqlx::query(
            "INSERT INTO private_umbrae_private_seen (did, seen_ms) VALUES ($1, $2) \
             ON CONFLICT (did) DO UPDATE SET seen_ms = GREATEST(private_umbrae_private_seen.seen_ms, EXCLUDED.seen_ms)",
        )
        .bind(caller)
        .bind(next)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// One read of `caller`'s candidates after `pos`, of the `wanted`
    /// reasons: up to `n` records and `n` follow rows, merged newest first,
    /// cut at the floor (the newest last row of a source that was full,
    /// below which that source may hold more). Two statements.
    async fn note_rows(&self, caller: &str, wanted: Option<&[String]>, pos: Option<&(i64, String)>, newer: Option<Newer>, n: usize) -> Result<(Vec<Note>, Option<(i64, String)>), sqlx::Error> {
        let (at, key) = pos.map_or((None, String::new()), |(a, k)| (Some(*a), k.clone()));
        let limit = i64::try_from(n).unwrap_or(i64::MAX);
        let seen = ms_sql("r.first_at");
        let rows: Vec<Row> = sqlx::query_as(&format!(
            "SELECT t.reason, t.subject, t.at_ms, r.space_id, r.repo, r.uri, r.cid, r.value, {seen} AS seen_ms \
             FROM private_umbrae_notify_targets t JOIN private_space_records r ON (r.space_id, r.repo, r.collection, r.rkey) = (t.space_id, t.repo, t.collection, t.rkey) \
             WHERE t.recipient = $1 AND r.checked IN ('pa_post', 'pa_like', 'pa_repost') AND ($7::text[] IS NULL OR t.reason = ANY($7)) \
               AND ($2::bigint IS NULL OR (t.at_ms, t.uri COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
               AND ($4::bigint IS NULL OR (t.at_ms > $4 AND {seen} > $5)) \
             ORDER BY t.at_ms DESC, t.uri COLLATE \"C\" DESC LIMIT $6"
        ))
        .bind(caller)
        .bind(at)
        .bind(&key)
        .bind(newer.map(|b| b.at))
        .bind(newer.map(|b| b.seen))
        .bind(limit)
        .bind(wanted)
        .fetch_all(&self.pool)
        .await?;
        // A request while it is pending, to its owner; an approval that
        // resolved one, to the follower.
        let at_ms = ms_sql("n.at");
        let follows: Vec<Follow> = sqlx::query_as(&format!(
            "SELECT f.reason, f.author, f.at_ms FROM ( \
               SELECT n.reason, n.account_did AS author, {at_ms} AS at_ms FROM private_umbrae_follow_notes n \
                WHERE n.reason = 'follow-request' AND n.owner_did = $1 \
                  AND EXISTS (SELECT 1 FROM private_umbrae_follow_requests q WHERE q.owner_did = n.owner_did AND q.requester_did = n.account_did) \
               UNION ALL \
               SELECT n.reason, n.owner_did AS author, {at_ms} AS at_ms FROM private_umbrae_follow_notes n \
                WHERE n.reason = 'follow-approved' AND n.account_did = $1) f \
             WHERE ($6::text[] IS NULL OR f.reason = ANY($6)) \
               AND ($2::bigint IS NULL OR (f.at_ms, (f.reason || ':' || f.author) COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
               AND ($4::bigint IS NULL OR f.at_ms > $4) \
             ORDER BY f.at_ms DESC, (f.reason || ':' || f.author) COLLATE \"C\" DESC LIMIT $5"
        ))
        .bind(caller)
        .bind(at)
        .bind(&key)
        .bind(newer.map(|b| b.seen))
        .bind(limit)
        .bind(wanted)
        .fetch_all(&self.pool)
        .await?;
        let mut floor: Option<(i64, String)> = None;
        let mut lower = |full: bool, last: Option<(i64, String)>| {
            if let Some(l) = last.filter(|_| full)
                && floor.as_ref().is_none_or(|f| order(&l, f) == std::cmp::Ordering::Less)
            {
                floor = Some(l);
            }
        };
        lower(rows.len() >= n, rows.last().map(|r| (r.at_ms, r.uri.clone())));
        lower(follows.len() >= n, follows.last().map(|f| (f.at_ms, format!("{}:{}", f.reason, f.author))));
        let mut all: Vec<Note> = rows.into_iter().map(|r| Note { at_ms: r.at_ms, key: r.uri.clone(), what: What::Record(r) }).collect();
        all.extend(follows.into_iter().map(|f| Note { at_ms: f.at_ms, key: format!("{}:{}", f.reason, f.author), what: What::Follow(f) }));
        all.sort_by(|a, b| order(&a.pos(), &b.pos()));
        if let Some(f) = &floor {
            all.retain(|n| order(&n.pos(), f) != std::cmp::Ordering::Greater);
        }
        Ok((all, floor))
    }

    /// What deciding a call's notifications starts from: the caller's
    /// `seenAt` and mutes, and the served private spaces.
    async fn notes_deciding(&self, caller: &str) -> Result<Deciding, sqlx::Error> {
        let seen = self.private_seen(caller).await?;
        let muted = super::lists::muted_by(&self.pool, caller).await?;
        let registered = self.private_owners.load_full();
        let served = self.private_held_many(&registered.iter().map(String::as_str).collect());
        Ok(Deciding { memo: Memo::default(), muted, served, seen })
    }

    /// Read ahead for `notes`, in a fixed number of statements: whether
    /// each record's space admits the caller now, and which subjects are
    /// held here.
    async fn notes_ahead(&self, caller: &str, notes: &[Note], d: &mut Deciding) -> Result<(), sqlx::Error> {
        let (mut owners, mut subjects) = (Vec::new(), Vec::new());
        for n in notes {
            let What::Record(row) = &n.what else { continue };
            let Ok(uri) = SpaceRecordUri::parse(&row.uri) else { continue };
            owners.push(uri.space().authority().to_string());
            // The record a subject may be held as: an `at:space` one as
            // named, the owner's public alias as its `at:space` form.
            subjects.extend(match row.subject.as_deref().map(Target::parse) {
                Some(Ok(Target::Hidden(u))) => Some(u),
                Some(Ok(Target::Public(p))) if p.did == uri.space().authority() => uri.space().record(&p.did, &p.collection, &p.rkey).ok(),
                _ => None,
            });
        }
        subjects.retain(|u| d.served.contains_key(u.space().authority()) && !d.memo.present.contains_key(&u.to_string()));
        self.presence(&subjects, &d.served, &mut d.memo).await?;
        owners.extend(subjects.iter().map(|u| u.space().authority().to_string()));
        owners.retain(|o| !d.memo.decided(o, caller));
        owners.sort_unstable();
        owners.dedup();
        if !owners.is_empty() {
            self.admits_many(caller, &owners, false, &mut d.memo).await?;
        }
        Ok(())
    }

    /// One candidate as the notification `caller` is served now, or
    /// nothing (see the module).
    async fn note_item(&self, caller: &str, note: Note, d: &mut Deciding) -> Result<Option<Value>, sqlx::Error> {
        match note.what {
            What::Follow(f) => {
                if d.muted.contains(&f.author) {
                    return Ok(None);
                }
                let shown = if f.reason == NotifyReason::FollowRequest.as_str() {
                    self.is_private_owner(caller) && self.follow_request_ok(caller, &f.author, &mut d.memo).await?
                } else {
                    self.follow_approved_ok(&f.author, caller, &mut d.memo).await?
                };
                Ok(shown.then(|| json!({"author": {"did": f.author}, "reason": f.reason, "isRead": is_read(Some(f.at_ms), f.at_ms, d.seen), "indexedAt": datetime_ms(f.at_ms)})))
            }
            What::Record(row) => {
                if d.muted.contains(&row.repo) {
                    return Ok(None);
                }
                // Its space served here, the record not taken down, and
                // shown to the caller with its author active.
                let Ok(uri) = SpaceRecordUri::parse(&row.uri) else { return Ok(None) };
                let owner = uri.space().authority();
                let Some(h) = d.served.get(owner).filter(|h| h.id == row.space_id && !h.state.is_taken_down(&uri)).cloned() else { return Ok(None) };
                if !self.admits(owner, caller, &mut d.memo).await? || !self.notify_shown(&h, &uri, caller, &mut d.memo).await? {
                    return Ok(None);
                }
                // The subject where it lives now; one held here must be
                // shown to the caller.
                let subject = match row.subject.as_deref() {
                    None => None,
                    Some(named) => {
                        let Ok(target) = Target::parse(named) else { return Ok(None) };
                        let now = current_subject(&h.space, &target, |u| d.memo.present.get(&u.to_string()) == Some(&true));
                        let Some(now) = now else { return Ok(None) };
                        if let Target::Hidden(u) = &now {
                            let Some(hs) = d.served.get(u.space().authority()).cloned() else { return Ok(None) };
                            if self.read_of(&hs, u, caller, &mut d.memo).await? != PrivateRead::Shown {
                                return Ok(None);
                            }
                        }
                        Some(pa::target_text(&now))
                    }
                };
                let Some(value) = super::json::block_to_json_exact(&row.value) else { return Ok(None) };
                // Served redacted, as every private read (Umbrae v0.11.0).
                let Some(value) = self.redact_private(&row.uri, value, caller, &mut d.memo).await? else { return Ok(None) };
                let created = value.get("createdAt").and_then(Value::as_str).and_then(parse_datetime_ms);
                let mut item = json!({
                    "uri": row.uri,
                    "cid": row.cid,
                    "author": {"did": row.repo},
                    "reason": row.reason,
                    "isRead": is_read(created, row.seen_ms, d.seen),
                    "indexedAt": datetime_ms(row.at_ms),
                });
                item["record"] = value;
                if let Some(s) = subject {
                    item["reasonSubject"] = json!(s);
                }
                Ok(Some(item))
            }
        }
    }

    /// `listNotifications`: a page of `caller`'s notifications after the
    /// place `after`, of the `wanted` reasons (all with none), newest
    /// first; the next page's cursor, the last item's place, given exactly
    /// when the page holds `limit` items; and the caller's stored `seenAt`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_private_notifications(&self, caller: &str, wanted: Option<&[String]>, limit: u32, after: Option<(i64, String)>) -> Result<(Vec<Value>, Option<String>, Option<i64>), sqlx::Error> {
        let (items, full, seen) = self.private_notifications_keyed(caller, wanted, limit, after).await?;
        let next = items.last().filter(|_| full).map(|((at, key), _)| format!("{at}|{key}"));
        Ok((items.into_iter().map(|(_, v)| v).collect(), next, seen))
    }

    /// [`Umbrae::list_private_notifications`] with each item's place
    /// `(indexedAt ms, key)`, whether the page is full, and `seenAt`, for
    /// the merged `tools.umbrae.notification.listNotifications` (Umbrae
    /// v0.11.0).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_notifications_keyed(&self, caller: &str, wanted: Option<&[String]>, limit: u32, after: Option<(i64, String)>) -> Result<(Vec<((i64, String), Value)>, bool, Option<i64>), sqlx::Error> {
        let mut d = self.notes_deciding(caller).await?;
        let limit = limit as usize;
        let mut n = limit;
        let mut pos = after;
        let mut out = Vec::new();
        loop {
            let (notes, floor) = self.note_rows(caller, wanted, pos.as_ref(), None, n).await?;
            self.notes_ahead(caller, &notes, &mut d).await?;
            for note in notes {
                pos = Some(note.pos());
                let place = note.pos();
                if let Some(item) = self.note_item(caller, note, &mut d).await? {
                    out.push((place, item));
                }
                if out.len() >= limit {
                    return Ok((out, true, d.seen));
                }
            }
            if floor.is_none() {
                return Ok((out, false, d.seen));
            }
            n = (n * 2).min(MAX_READ.max(limit));
        }
    }

    /// `getUnreadCount`: how many of the notifications the list would give
    /// are unread, at most [`UNREAD_CAP`]; all of them with no `seenAt`
    /// stored. One read of at most [`UNREAD_READ`] rows per source, of
    /// those that can be unread.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_unread_count(&self, caller: &str) -> Result<usize, sqlx::Error> {
        let mut d = self.notes_deciding(caller).await?;
        // Unread needs a first sighting after `seenAt` and a `createdAt`
        // within the grace before it, so a place after that too.
        let newer = d.seen.map(|seen| Newer { at: seen.saturating_sub(NOTIFY_READ_GRACE_MS), seen });
        let (notes, _) = self.note_rows(caller, None, None, newer, UNREAD_READ).await?;
        self.notes_ahead(caller, &notes, &mut d).await?;
        let mut count = 0;
        for note in notes {
            if self.note_item(caller, note, &mut d).await?.is_some_and(|i| i["isRead"] == false) {
                count += 1;
                if count >= UNREAD_CAP {
                    break;
                }
            }
        }
        Ok(count)
    }

    /// Once, the notification targets of every post, like and repost held
    /// in a private account's space are derived (per space, under its
    /// lock, existing rows kept), as the sync derives them. Returns the
    /// rows written.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn backfill_private_notifications(&self) -> Result<u64, sqlx::Error> {
        let done: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(BACKFILL_KEY).fetch_optional(&self.pool).await?;
        if done.is_some() {
            return Ok(0);
        }
        let ids: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT space_id FROM private_space_records WHERE checked IN ('pa_post', 'pa_like', 'pa_repost') ORDER BY 1").fetch_all(&self.pool).await?;
        let mut written = 0;
        for id in ids {
            let mut tx = self.pool.begin().await?;
            lock_space(&mut tx, id).await?;
            let rows: Vec<(String, String, String, String, String, Vec<u8>)> =
                sqlx::query_as("SELECT repo, collection, rkey, uri, checked, value FROM private_space_records WHERE space_id = $1 AND checked IN ('pa_post', 'pa_like', 'pa_repost')")
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await?;
            let derived: Vec<_> = rows.iter().map(|r| (r, targets_of(&r.3, &r.4, &r.5))).filter(|(_, t)| !t.is_empty()).collect();
            let all: Vec<String> = derived.iter().flat_map(|(_, t)| t.iter().map(|t| t.0.clone())).collect::<HashSet<_>>().into_iter().collect();
            let gone: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&all).fetch_all(&mut *tx).await?.into_iter().collect();
            for (r, targets) in derived {
                let targets: Vec<_> = targets.into_iter().filter(|t| !gone.contains(&t.0)).collect();
                written += targets.len() as u64;
                insert_targets(&mut tx, id, &r.0, &r.1, &r.2, &targets).await?;
            }
            tx.commit().await?;
        }
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
            .bind(BACKFILL_KEY)
            .bind(json!("done"))
            .execute(&self.pool)
            .await?;
        Ok(written)
    }
}
