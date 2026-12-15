//! Poll notifications. No notification says what anyone chose, and none
//! names a voter.
//!
//! - `poll-vote` goes to the poll's author at a voter's first counted vote,
//!   while the poll runs. One item per poll gathers new voters while it is
//!   unread (`voterCount`); a vote after the author has seen it starts a
//!   new group. A changed vote notifies nothing.
//! - `poll-ending` goes to the author and each counted voter an hour before
//!   the effective end (`LEAST(endsAt, closedAt)`), once; never for a poll
//!   whose whole run is under 2 hours, or one already closed or ended.
//! - `poll-ended` goes to them at the effective end, once; on an early
//!   close by the author, to the voters only. A poll found ended more than
//!   a day late sends nothing.
//! - Each carries `reasonSubject` (the post the client opens), `poll` (the
//!   address `getPolls` takes), `isCreator` on the last two, and the
//!   poll's `question` when it has one.
//!
//! Where they go, by the poll's kind:
//! - a kryphocron inline poll's: rows of the private notification feed at
//!   the post's URI (so push wakes come with them), read through the post's
//!   read for the recipient;
//! - an Umbrae inline poll's: `private_umbrae_poll_notifications`, a source
//!   of the Umbrae notification feed, shown while the recipient may read the
//!   post;
//! - a poll record's: `nearhorizon_poll_notifications`, served by
//!   `app.nearhorizon.poll.listNotifications`, `getUnreadCount` and
//!   `updateSeen`. Its post is the first public post by the poll's own
//!   account carrying a strongRef to it under the `app.nearhorizon.poll`
//!   key (`nearhorizon_poll_links`, from the firehose whatever the
//!   scope); with none known, the poll itself.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, PgPool};

use super::polls::{POLL_KEY, PollsState, poll_parts};
use crate::xrpc::auth::{Params, authenticate, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const LIST_NOTIFICATIONS: &str = "app.nearhorizon.poll.listNotifications";
pub const GET_UNREAD_COUNT: &str = "app.nearhorizon.poll.getUnreadCount";
pub const UPDATE_SEEN: &str = "app.nearhorizon.poll.updateSeen";

/// The three reasons.
pub const VOTE: &str = "poll-vote";
pub const ENDING: &str = "poll-ending";
pub const ENDED: &str = "poll-ended";
pub const REASONS: [&str; 3] = [VOTE, ENDING, ENDED];

/// `poll-ending` comes this long before the end, for a poll running at
/// least [`MIN_RUN`].
const ENDING_BEFORE: TimeDelta = TimeDelta::hours(1);
const MIN_RUN: TimeDelta = TimeDelta::hours(2);
/// A poll found ended later than this after its end sends nothing.
const ENDED_LATE: TimeDelta = TimeDelta::days(1);
/// The public feed's page, and the unread count's cap.
const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 100;
const UNREAD_CAP: i64 = 100;
/// The public post type a poll record is linked from.
const NSID_POST: &str = "app.bsky.feed.post";

/// Which feed a poll's notifications go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Feed {
    Public,
    Kryphocron,
    Umbrae,
}

impl Feed {
    /// By the poll's tier (`None`: a poll record).
    fn of(tier: Option<&str>) -> Self {
        match tier {
            None => Self::Public,
            Some("kryphocron") => Self::Kryphocron,
            Some(_) => Self::Umbrae,
        }
    }

    /// The table of a feed with its own (a kryphocron poll's go in the
    /// private notifications).
    fn table(self) -> &'static str {
        match self {
            Self::Umbrae => "private_umbrae_poll_notifications",
            Self::Public | Self::Kryphocron => "nearhorizon_poll_notifications",
        }
    }

    fn seen(self) -> &'static str {
        match self {
            Self::Public => "nearhorizon_poll_notification_seen",
            Self::Kryphocron => "private_notification_seen",
            Self::Umbrae => "private_umbrae_seen",
        }
    }
}

/// A stored poll, as the notifications weigh it.
#[derive(Debug, Clone, sqlx::FromRow)]
struct PollRow {
    author_did: String,
    tier: Option<String>,
    ends_at: DateTime<Utc>,
    closed_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
}

impl PollRow {
    fn end(&self) -> DateTime<Utc> {
        self.closed_at.map_or(self.ends_at, |c| c.min(self.ends_at))
    }

    fn feed(&self) -> Feed {
        Feed::of(self.tier.as_deref())
    }
}

/// The poll at `uri`, a record or an inline one.
async fn poll_row(conn: &mut PgConnection, uri: &str) -> Result<Option<PollRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT author_did, NULL::text AS tier, ends_at, closed_at, created_at FROM nearhorizon_polls WHERE uri = $1 \
         UNION ALL SELECT author_did, tier, ends_at, closed_at, created_at FROM private_inline_polls WHERE uri = $1 LIMIT 1",
    )
    .bind(uri)
    .fetch_optional(conn)
    .await
}

/// Write one notification of `poll` to `recipient`, at `now`. A `poll-vote`
/// joins the recipient's unread group for the poll, or starts a new one; the
/// others are written once.
#[allow(clippy::too_many_arguments)]
async fn write(conn: &mut PgConnection, feed: Feed, recipient: &str, poll: &str, author: &str, reason: &str, is_creator: bool, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let vote = reason == VOTE;
    let seen = feed.seen();
    if feed == Feed::Kryphocron {
        // At the post's URI; nothing while the post is not held.
        let conflict = if vote {
            format!(
                "DO UPDATE SET indexed_at = EXCLUDED.indexed_at, poll_voters = CASE \
                   WHEN n.indexed_at > COALESCE((SELECT s.seen_at FROM {seen} s WHERE s.did = n.recipient_did), '-infinity'::timestamptz) \
                   THEN COALESCE(n.poll_voters, 0) + 1 ELSE 1 END"
            )
        } else {
            "DO NOTHING".to_string()
        };
        let ids: Vec<i64> = sqlx::query_scalar(&format!(
            "INSERT INTO private_notifications AS n (recipient_did, author_did, reason, reason_subject, record_uri, record_cid, record_root, poll_voters, indexed_at) \
             SELECT $1, $2, $3, $4, $4, p.cid, p.reply_root_uri, $5, $6 FROM private_posts p WHERE p.uri = $4 \
             ON CONFLICT (recipient_did, record_uri, reason) {conflict} RETURNING n.id"
        ))
        .bind(recipient)
        .bind(author)
        .bind(reason)
        .bind(poll)
        .bind(vote.then_some(1i32))
        .bind(now)
        .fetch_all(&mut *conn)
        .await?;
        return super::push::mark(conn, &ids).await;
    }
    let table = feed.table();
    let conflict = if vote {
        format!(
            "DO UPDATE SET indexed_at = EXCLUDED.indexed_at, voter_count = CASE \
               WHEN n.indexed_at > COALESCE((SELECT s.seen_at FROM {seen} s WHERE s.did = n.recipient_did), '-infinity'::timestamptz) \
               THEN COALESCE(n.voter_count, 0) + 1 ELSE 1 END"
        )
    } else {
        "DO NOTHING".to_string()
    };
    sqlx::query(&format!(
        "INSERT INTO {table} AS n (recipient_did, poll_uri, reason, is_creator, voter_count, indexed_at) VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (recipient_did, poll_uri, reason) {conflict}"
    ))
    .bind(recipient)
    .bind(poll)
    .bind(reason)
    .bind(is_creator)
    .bind(vote.then_some(1i32))
    .bind(now)
    .execute(conn)
    .await?;
    Ok(())
}

/// `voter`'s first counted vote in `poll` at `now`: `poll-vote` to its
/// author, while the poll runs. Runs in the settling transaction.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn on_first_vote(conn: &mut PgConnection, poll: &str, voter: &str, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let Some(p) = poll_row(conn, poll).await? else { return Ok(()) };
    if voter == p.author_did || now >= p.end() {
        return Ok(());
    }
    write(conn, p.feed(), &p.author_did, poll, &p.author_did, VOTE, true, now).await
}

/// `reason` for `poll` to its counted voters and, with `author`, its author.
async fn to_all(conn: &mut PgConnection, poll: &str, p: &PollRow, reason: &str, author: bool, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let voters: Vec<String> =
        sqlx::query_scalar("SELECT voter FROM private_umbrae_poll_votes WHERE poll_uri = $1 AND voter <> $2 ORDER BY voter").bind(poll).bind(&p.author_did).fetch_all(&mut *conn).await?;
    if author {
        write(conn, p.feed(), &p.author_did, poll, &p.author_did, reason, true, now).await?;
    }
    for v in voters {
        write(conn, p.feed(), &v, poll, &p.author_did, reason, false, now).await?;
    }
    Ok(())
}

/// The two poll tables, each with its tier column.
const TABLES: [(&str, &str); 2] = [("nearhorizon_polls", "NULL::text"), ("private_inline_polls", "tier")];

/// Send what is due at `now`: `poll-ending` for each open poll within an
/// hour of its end, `poll-ended` for each poll past its end, each once.
/// Returns the polls handled. Run every minute with the vote moves
/// ([`super::polls::run_vote_moves`]).
///
/// # Errors
///
/// Database errors.
pub async fn sweep(pool: &PgPool, now: DateTime<Utc>) -> Result<usize, sqlx::Error> {
    let mut done = 0;
    for (table, tier) in TABLES {
        let ending: Vec<String> = sqlx::query_scalar(&format!(
            "SELECT uri FROM {table} WHERE NOT ended_noticed AND NOT ending_noticed AND closed_at IS NULL AND ends_at > $1 AND ends_at <= $2"
        ))
        .bind(now)
        .bind(now + ENDING_BEFORE)
        .fetch_all(pool)
        .await?;
        for uri in ending {
            let mut tx = pool.begin().await?;
            let claimed: Option<PollRow> = sqlx::query_as(&format!(
                "UPDATE {table} SET ending_noticed = true WHERE uri = $1 AND NOT ending_noticed AND closed_at IS NULL AND ends_at > $2 \
                 RETURNING author_did, {tier} AS tier, ends_at, closed_at, created_at"
            ))
            .bind(&uri)
            .bind(now)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(p) = claimed.filter(|p| p.ends_at - p.created_at >= MIN_RUN) {
                to_all(&mut tx, &uri, &p, ENDING, true, now).await?;
            }
            tx.commit().await?;
            done += 1;
        }
        let ended: Vec<String> =
            sqlx::query_scalar(&format!("SELECT uri FROM {table} WHERE NOT ended_noticed AND LEAST(ends_at, COALESCE(closed_at, ends_at)) <= $1")).bind(now).fetch_all(pool).await?;
        for uri in ended {
            let mut tx = pool.begin().await?;
            let claimed: Option<PollRow> = sqlx::query_as(&format!(
                "UPDATE {table} SET ended_noticed = true, ending_noticed = true WHERE uri = $1 AND NOT ended_noticed \
                 RETURNING author_did, {tier} AS tier, ends_at, closed_at, created_at"
            ))
            .bind(&uri)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(p) = claimed.filter(|p| now - p.end() < ENDED_LATE) {
                // Closed early by the author: the author is not told.
                let early = p.closed_at.is_some_and(|c| c < p.ends_at);
                to_all(&mut tx, &uri, &p, ENDED, !early, now).await?;
            }
            tx.commit().await?;
            done += 1;
        }
    }
    Ok(done)
}

/// Keep the poll links among a commit's `ops` by `repo`, whatever the
/// indexing scope: a public post created or updated carrying a strongRef
/// to a poll record of `repo`'s own under the `app.nearhorizon.poll` key is
/// its poll's post, the first such post winning; a deleted post's link
/// goes. Nothing is read or written for a commit with no post op, nor for a
/// post without that key.
///
/// # Errors
///
/// Database errors.
pub async fn observe_links(pool: &PgPool, repo: &str, ops: &[crate::firehose::writer::RawOp]) -> Result<(), sqlx::Error> {
    use crate::firehose::writer::Action;
    let mut gone: Vec<String> = Vec::new();
    let mut linked: Vec<(String, String)> = Vec::new();
    for op in ops.iter().filter(|o| o.collection == NSID_POST) {
        match (op.action, &op.record) {
            (Action::Delete, _) => gone.push(format!("at://{repo}/{NSID_POST}/{}", op.rkey)),
            (_, Some(record)) => {
                let Some(target) = record.get(POLL_KEY).and_then(|r| r.get("uri")).and_then(Value::as_str) else { continue };
                if poll_parts(target).is_some_and(|(did, _)| did == repo) {
                    linked.push((target.to_string(), format!("at://{repo}/{NSID_POST}/{}", op.rkey)));
                }
            }
            _ => {}
        }
    }
    if !gone.is_empty() {
        sqlx::query("DELETE FROM nearhorizon_poll_links WHERE post_uri = ANY($1)").bind(&gone).execute(pool).await?;
    }
    for (poll, post) in linked {
        sqlx::query("INSERT INTO nearhorizon_poll_links (poll_uri, post_uri, did) VALUES ($1, $2, $3) ON CONFLICT (poll_uri) DO NOTHING")
            .bind(&poll)
            .bind(&post)
            .bind(repo)
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// Drop `did`'s poll notifications as recipient, its seen time, its links,
/// and the notifications of its poll records. Returns the rows deleted.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn purge(conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
    let mut n = 0;
    for sql in [
        "DELETE FROM nearhorizon_poll_notifications WHERE recipient_did = $1",
        "DELETE FROM nearhorizon_poll_notifications WHERE poll_uri IN (SELECT uri FROM nearhorizon_polls WHERE author_did = $1)",
        "DELETE FROM private_umbrae_poll_notifications WHERE recipient_did = $1",
        "DELETE FROM private_umbrae_poll_notifications WHERE poll_uri IN (SELECT uri FROM private_inline_polls WHERE author_did = $1)",
        "DELETE FROM nearhorizon_poll_notification_seen WHERE did = $1",
        "DELETE FROM nearhorizon_poll_links WHERE did = $1",
    ] {
        n += sqlx::query(sql).bind(did).execute(&mut *conn).await?.rows_affected();
    }
    Ok(n)
}

/// A deleted poll record's notifications and link.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn forget(conn: &mut PgConnection, poll: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM nearhorizon_poll_notifications WHERE poll_uri = $1").bind(poll).execute(&mut *conn).await?;
    sqlx::query("DELETE FROM nearhorizon_poll_links WHERE poll_uri = $1").bind(poll).execute(conn).await?;
    Ok(())
}

/// The poll fields of a notification, in every feed: `poll`, `question`
/// when it has one, `isCreator` on `poll-ending` and `poll-ended`,
/// `voterCount` on `poll-vote`. Never a voter.
#[must_use]
pub(crate) fn fields(reason: &str, poll: &str, question: Option<&str>, is_creator: bool, voter_count: Option<i32>) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("poll".into(), json!(poll));
    if let Some(q) = question {
        m.insert("question".into(), json!(q));
    }
    if reason == VOTE {
        m.insert("voterCount".into(), json!(voter_count.unwrap_or(1).max(1)));
    } else {
        m.insert("isCreator".into(), json!(is_creator));
    }
    m
}

/// A notification as the public and Umbrae feeds give it: `uri` and
/// `reasonSubject` the post, then [`fields`], `isRead` and `indexedAt`.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub(crate) fn item(reason: &str, subject: &str, poll: &str, question: Option<&str>, is_creator: bool, voter_count: Option<i32>, is_read: bool, at: DateTime<Utc>) -> Value {
    let mut m = Map::new();
    m.insert("uri".into(), json!(subject));
    m.insert("reason".into(), json!(reason));
    m.insert("reasonSubject".into(), json!(subject));
    m.extend(fields(reason, poll, question, is_creator, voter_count));
    m.insert("isRead".into(), json!(is_read));
    m.insert("indexedAt".into(), json!(crate::hydration::ts(at)));
    Value::Object(m)
}

/// The inline polls among `uris`: `(author, question)` by URI.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn inline_polls(pool: &PgPool, uris: &[String]) -> Result<HashMap<String, (String, Option<String>)>, sqlx::Error> {
    if uris.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as("SELECT uri, author_did, question FROM private_inline_polls WHERE uri = ANY($1)").bind(uris).fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(u, a, q)| (u, (a, q))).collect())
}

/// One row of the public feed, with its poll's question and author and
/// its linked post.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct PublicRow {
    pub id: i64,
    pub poll_uri: String,
    pub reason: String,
    pub is_creator: bool,
    pub voter_count: Option<i32>,
    pub indexed_at: DateTime<Utc>,
    pub question: Option<String>,
    pub author_did: String,
    pub post_uri: Option<String>,
}

const PUBLIC_COLS: &str = "n.id, n.poll_uri, n.reason, n.is_creator, n.voter_count, n.indexed_at, p.question, p.author_did, l.post_uri \
     FROM nearhorizon_poll_notifications n JOIN nearhorizon_polls p ON p.uri = n.poll_uri \
     LEFT JOIN nearhorizon_poll_links l ON l.poll_uri = n.poll_uri";

/// Up to `limit` of `recipient`'s public poll notifications, newest first,
/// after the `(indexed_at, id)` cursor; a deleted poll's are left out.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn public_rows(pool: &PgPool, recipient: &str, after: Option<(DateTime<Utc>, i64)>, limit: i64) -> Result<Vec<PublicRow>, sqlx::Error> {
    let (at, id) = after.map_or((None, 0), |(a, i)| (Some(a), i));
    sqlx::query_as(&format!(
        "SELECT {PUBLIC_COLS} WHERE n.recipient_did = $1 AND ($2::timestamptz IS NULL OR (n.indexed_at, n.id) < ($2, $3)) \
         ORDER BY n.indexed_at DESC, n.id DESC LIMIT $4"
    ))
    .bind(recipient)
    .bind(at)
    .bind(id)
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// `recipient`'s unread public poll notifications, at most [`UNREAD_CAP`].
///
/// # Errors
///
/// Database errors.
pub(crate) async fn public_unread_rows(pool: &PgPool, recipient: &str) -> Result<Vec<PublicRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {PUBLIC_COLS} WHERE n.recipient_did = $1 \
           AND n.indexed_at > COALESCE((SELECT s.seen_at FROM nearhorizon_poll_notification_seen s WHERE s.did = $1), '-infinity'::timestamptz) \
         ORDER BY n.indexed_at DESC, n.id DESC LIMIT $2"
    ))
    .bind(recipient)
    .bind(UNREAD_CAP)
    .fetch_all(pool)
    .await
}

/// When `did` last saw its public poll notifications.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn public_seen(pool: &PgPool, did: &str) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    sqlx::query_scalar("SELECT seen_at FROM nearhorizon_poll_notification_seen WHERE did = $1").bind(did).fetch_optional(pool).await
}

/// `updateSeen`: `GREATEST(stored, at)`, never past now.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn update_public_seen(pool: &PgPool, did: &str, at: DateTime<Utc>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO nearhorizon_poll_notification_seen (did, seen_at) VALUES ($1, LEAST($2, now())) \
         ON CONFLICT (did) DO UPDATE SET seen_at = GREATEST(nearhorizon_poll_notification_seen.seen_at, LEAST(EXCLUDED.seen_at, now()))",
    )
    .bind(did)
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

/// The items of `rows` not `hidden` (a poll or its author taken down).
#[must_use]
pub(crate) fn public_items(rows: &[PublicRow], hidden: &HashSet<String>, seen: Option<DateTime<Utc>>) -> Vec<Value> {
    rows.iter()
        .filter(|r| !hidden.contains(&r.poll_uri) && !hidden.contains(&r.author_did))
        .map(|r| {
            let subject = r.post_uri.as_deref().unwrap_or(&r.poll_uri);
            let read = seen.is_some_and(|s| r.indexed_at <= s);
            item(&r.reason, subject, &r.poll_uri, r.question.as_deref(), r.is_creator, r.voter_count, read, r.indexed_at)
        })
        .collect()
}

/// The polls and authors of `rows` the moderation gate hides, as
/// `getPolls` leaves them out.
async fn hidden_of(s: &PollsState, rows: &[PublicRow]) -> Result<HashSet<String>, XrpcError> {
    if rows.is_empty() {
        return Ok(HashSet::new());
    }
    let mut subjects: Vec<String> = Vec::new();
    for r in rows {
        for x in [&r.poll_uri, &r.author_did] {
            if !subjects.contains(x) {
                subjects.push(x.clone());
            }
        }
    }
    let pool = s.app.hydrator.pool();
    let snapshot = s.app.hydrator.refract_snapshot_now().await;
    let check = crate::refract::RefractCheck::default();
    let gates = crate::moderation::gate_many(pool, &subjects, crate::refract::RefractView { snapshot: &snapshot, check: &check }).await?;
    Ok(gates.into_iter().filter(|(_, g)| g.is_hidden()).map(|(s, _)| s).collect())
}

/// The signed-in caller of `method`, charged to its family.
async fn caller(s: &PollsState, headers: &HeaderMap, peer: SocketAddr, method: &str, family: Family) -> Result<String, XrpcError> {
    let ip = request_ip(&s.app, headers, peer);
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(&s.app, authorization, method).await?;
    s.app.limits.charge(method, family, Some(&caller.did), ip)?;
    Ok(caller.did)
}

fn private_json(body: &Value) -> Response {
    let mut r = axum::Json(body).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    r
}

/// The `<unix micros>:<id>` cursor.
fn cursor_of(c: Option<&str>) -> Result<Option<(DateTime<Utc>, i64)>, XrpcError> {
    let Some(c) = c.filter(|c| !c.is_empty()) else { return Ok(None) };
    let bad = || XrpcError::invalid("Error: malformed cursor");
    let (micros, id) = c.split_once(':').ok_or_else(bad)?;
    let at = micros.parse::<i64>().ok().and_then(DateTime::from_timestamp_micros).ok_or_else(bad)?;
    Ok(Some((at, id.parse().map_err(|_| bad())?)))
}

/// `GET listNotifications?limit&cursor` → `{notifications, cursor?, seenAt?}`.
pub async fn list_notifications(State(s): State<PollsState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(q): RawQuery) -> Result<Response, XrpcError> {
    let me = caller(&s, &headers, peer, LIST_NOTIFICATIONS, Family::Read).await?;
    let p = Params::parse(q.as_deref());
    let limit = p.u32("limit")?.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(XrpcError::invalid(format!("Error: limit must be between 1 and {MAX_LIMIT}")));
    }
    let after = cursor_of(p.one("cursor"))?;
    let pool = s.app.hydrator.pool();
    let rows = public_rows(pool, &me, after, i64::from(limit)).await?;
    let hidden = hidden_of(&s, &rows).await?;
    let seen = public_seen(pool, &me).await?;
    let mut body = json!({"notifications": public_items(&rows, &hidden, seen)});
    if rows.len() == usize::try_from(limit).unwrap_or(usize::MAX)
        && let Some(last) = rows.last()
    {
        body["cursor"] = json!(format!("{}:{}", last.indexed_at.timestamp_micros(), last.id));
    }
    if let Some(at) = seen {
        body["seenAt"] = json!(crate::hydration::ts(at));
    }
    Ok(private_json(&body))
}

/// `GET getUnreadCount` → `{count}`, at most 100.
pub async fn get_unread_count(State(s): State<PollsState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let me = caller(&s, &headers, peer, GET_UNREAD_COUNT, Family::Read).await?;
    let rows = public_unread_rows(s.app.hydrator.pool(), &me).await?;
    let hidden = hidden_of(&s, &rows).await?;
    let count = public_items(&rows, &hidden, None).len();
    Ok(private_json(&json!({"count": count})))
}

/// `POST updateSeen {seenAt}` → `{}`.
pub async fn update_seen(State(s): State<PollsState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let me = caller(&s, &headers, peer, UPDATE_SEEN, Family::Write).await?;
    let input = serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null);
    let at = input
        .get("seenAt")
        .and_then(Value::as_str)
        .and_then(|t| DateTime::parse_from_rfc3339(t).ok())
        .ok_or_else(|| XrpcError::invalid("Error: seenAt must be a datetime"))?;
    update_public_seen(s.app.hydrator.pool(), &me, at.with_timezone(&Utc)).await?;
    Ok(private_json(&json!({})))
}
