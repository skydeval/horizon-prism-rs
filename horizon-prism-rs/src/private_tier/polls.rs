//! Polls: public `app.nearhorizon.poll` records read from
//! their authors' PDSes, and `app.nearhorizon.poll.vote` records counted
//! from each voter's own only-me Umbrae space.
//!
//! - A poll is read on demand by `app.nearhorizon.poll.getPolls`, and read
//!   again when it is stale (60 s while open, 1 h once ended).
//! - **Edits**: while it runs, each new valid
//!   version is taken: question, option texts, added options, `removed`
//!   flags, `endsAt`, `closedAt`. A version seen after the end changes
//!   nothing, and an invalid one is ignored. The effective early close,
//!   and an `endsAt` moved earlier, are never before the last time Prism
//!   saw the poll open, so neither can erase votes. A close is final.
//!   `endsAt` stays within 7 days of the first-seen `createdAt`.
//!   `editedAt` is Prism's sighting of the latest version that changed
//!   anything. A vote for a removed option is withdrawn.
//! - A vote is matched to its poll by `subject.uri` only (a close changes
//!   the poll's CID). It counts when it sits in the voter's own only-me
//!   space at the poll's derived record key, names an option in range, and
//!   Prism first saw that version before the end. The latest such version
//!   counts. A delete or an invalid change before the end withdraws the
//!   vote; nothing after the end changes it.
//! - **Options**: 2 to 6 options in all (removed ones count); a vote's
//!   `options` are sorted indexes, each once, exactly one unless the poll
//!   is `multiSelect`. `multiSelect` and `resultVisibility` are fixed at the
//!   first sighting.
//! - `getPolls` gives counts to the poll's author always, and to anyone
//!   else by `resultVisibility`: `afterVote` (a viewer with a counted vote,
//!   or once it ends; the default), `afterEnd` (once it ends),
//!   `creatorOnly` (never; also any value Prism doesn't know), `always`.
//!   `totalVotes` counts people. A viewer's own options are given only to
//!   them. There are no voter lists.
//! - Logs and metrics carry fixed words and counts, never a DID or URI.
//! - **Public votes**: an account without an only-me space votes in a poll
//!   record with the same record in its own repo, read from the firehose
//!   whatever the indexing scope. The voter's only-me space vote, when
//!   there is one, is their vote; else the public one, by the same rules.
//!   A public vote naming an inline poll's post never counts. A public
//!   vote deleted by a voter with an only-me space keeps counting for
//!   [`MOVE_GRACE`] while its copy moves there.
//!
//! **Inline polls**: a kryphocron or Umbrae post may carry its
//! poll inline under the `app.nearhorizon.poll` key. The poll's address,
//! for `getPolls` and as a vote's `subject.uri`, is the post's URI: the
//! kryphocron URI, the `at:space` URI of a `tools.umbrae.space` post, or
//! the public alias (`at://<owner>/app.bsky.feed.post/<rkey>`) of a
//! post in a Private account's space. It is kept in
//! `private_inline_polls`, and edited by the post's later versions by the
//! same rules; Prism holds those as they come, so a closing version's own
//! sighting is the last open one before it.
//! - It is served only to a viewer the post's own read path shows the
//!   post to; to anyone else it is left out exactly as a missing poll is.
//! - Votes are counted by the rules above, and then only those of voters
//!   who may see the post now, rechecked at every read: a voter who loses
//!   access stops counting, and one who never had it never counts.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use unicode_segmentation::UnicodeSegmentation;

use crate::identity::IdentityResolver;
use crate::identity::resolver::extract_info;
use crate::net::{BodyCap, RequestOptions};
use crate::xrpc::AppState;
use crate::xrpc::auth::{Params, authenticate, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::pools::Requester;
use crate::xrpc::rate_limit::Family;

/// The poll record.
pub const NSID_POLL: &str = "app.nearhorizon.poll";
/// The vote record, in the voter's only-me space.
pub const NSID_VOTE: &str = "app.nearhorizon.poll.vote";
pub const GET_POLLS: &str = "app.nearhorizon.poll.getPolls";
/// URIs one call may ask for.
pub const MAX_URIS: usize = 25;
/// `polls_reads_total{outcome}`: reads of a poll from its author's PDS.
pub const METRIC_READS: &str = "polls_reads_total";

/// A poll stays open at least this long, and at most the other.
const MIN_LENGTH: TimeDelta = TimeDelta::minutes(5);
const MAX_LENGTH: TimeDelta = TimeDelta::days(7);
const MAX_OPTIONS: usize = 6;
const MAX_OPTION_GRAPHEMES: usize = 100;
const MAX_QUESTION_GRAPHEMES: usize = 300;
/// A stored poll is read again after this, while open and once ended.
const OPEN_REFRESH: TimeDelta = TimeDelta::seconds(60);
const ENDED_REFRESH: TimeDelta = TimeDelta::hours(1);
/// Reads in flight at once, the time all of one call's may take, and one
/// DID-document fetch or `getRecord`.
const READ_CONCURRENCY: usize = 8;
const READ_ROUND: Duration = Duration::from_millis(2000);
const CALL_TIMEOUT: Duration = Duration::from_millis(1500);

/// The key a post carries an inline poll under.
pub const POLL_KEY: &str = NSID_POLL;

/// Whose read rule decides who may see an inline poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// A kryphocron post: the private pipeline's.
    Kryphocron,
    /// A `tools.umbrae.space` post: Umbrae's hidden-post reads.
    Umbrae,
    /// A post in a Private account's space: Umbrae's private reads.
    UmbraePrivate,
}

impl Tier {
    fn word(self) -> &'static str {
        match self {
            Self::Kryphocron => "kryphocron",
            Self::Umbrae => "umbrae",
            Self::UmbraePrivate => "umbrae_private",
        }
    }

    fn of(word: &str) -> Option<Self> {
        match word {
            "kryphocron" => Some(Self::Kryphocron),
            "umbrae" => Some(Self::Umbrae),
            "umbrae_private" => Some(Self::UmbraePrivate),
            _ => None,
        }
    }
}

/// What a `getPolls` URI names: a poll record, or a post that may carry
/// one inline, by its tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Address {
    Record,
    Inline(Tier),
}

/// The kind of `uri` as a poll address; `None` for anything else.
pub(crate) fn address_of(uri: &str) -> Option<Address> {
    if poll_parts(uri).is_some() {
        return Some(Address::Record);
    }
    if umbrae_core::uri::is_space_uri(uri) {
        // A `tools.umbrae.space` post; a Private account's post goes by
        // its public alias instead.
        let hidden = umbrae_core::uri::SpaceRecordUri::parse(uri).is_ok_and(|u| u.space().space_type() == umbrae::SPACE_TYPE);
        return hidden.then_some(Address::Inline(Tier::Umbrae));
    }
    let mut parts = uri.strip_prefix("at://")?.splitn(3, '/');
    let (did, collection, rkey) = (parts.next()?, parts.next()?, parts.next()?);
    if !proto_blue::syntax::Did::is_valid(did) || rkey.is_empty() || rkey.contains('/') {
        return None;
    }
    match collection {
        crate::firehose::classifier::NSID_POST_PRIVATE => Some(Address::Inline(Tier::Kryphocron)),
        "app.bsky.feed.post" => Some(Address::Inline(Tier::UmbraePrivate)),
        _ => None,
    }
}

/// An inline poll value by the spec, as a poll record's.
#[must_use]
pub fn check_inline(v: &Value) -> Option<Checked> {
    check(v)
}

/// [`check_inline`] as a keep rule.
pub(crate) fn valid_inline(v: &Value) -> bool {
    v.is_object() && check_inline(v).is_some()
}

/// Keep `poll`, the inline poll of the post at `uri` by `author` as just
/// seen: its first sighting as it is, a later version by [`take_version`].
/// Prism holds a post's versions as they come, so the poll was open until
/// this one. Then settle every vote naming it.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn learn_inline(conn: &mut PgConnection, uri: &str, author: &str, tier: Tier, poll: &Checked) -> Result<(), sqlx::Error> {
    let now = Utc::now();
    let closed = first_close(poll, now);
    let added = sqlx::query(
        "INSERT INTO private_inline_polls (uri, author_did, tier, question, options, ends_at, closed_at, created_at, open_seen_at, multi_select, result_visibility) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (uri) DO NOTHING",
    )
    .bind(uri)
    .bind(author)
    .bind(tier.word())
    .bind(&poll.question)
    .bind(poll.options_json())
    .bind(poll.ends_at)
    .bind(closed)
    .bind(poll.created_at)
    .bind(closed.unwrap_or(now))
    .bind(poll.multi_select)
    .bind(poll.result_visibility.word())
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if added > 0 || take_version(conn, Table::Inline, uri, poll, now, now).await? {
        settle_poll(conn, uri, now).await?;
    }
    Ok(())
}

/// An Umbrae post row as an apply leaves it: its inline poll, if any, at
/// the post's poll address. Runs in the apply's transaction.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn observe_post(conn: &mut PgConnection, r: &super::umbrae::engine::RowOut) -> Result<(), sqlx::Error> {
    let tier = match r.checked {
        "post" => Tier::Umbrae,
        "pa_post" => Tier::UmbraePrivate,
        _ => return Ok(()),
    };
    let Some(poll) = super::umbrae::json::block_to_json(&r.value).and_then(|v| v.get(POLL_KEY).and_then(check_inline)) else { return Ok(()) };
    let address = match tier {
        Tier::UmbraePrivate => match umbrae_core::uri::SpaceRecordUri::parse(&r.uri).ok().and_then(|u| umbrae::space::public_uri(&u)) {
            Some(alias) => alias.to_string(),
            None => return Ok(()),
        },
        _ => r.uri.clone(),
    };
    learn_inline(conn, &address, &r.repo, tier, &poll).await
}

/// The record key of a voter's vote in `poll_uri`: base32 (RFC 4648,
/// lowercase, no padding) of the first 20 bytes of SHA-256 of the URI.
#[must_use]
pub fn vote_rkey(poll_uri: &str) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let digest = Sha256::digest(poll_uri.as_bytes());
    let mut out = String::with_capacity(32);
    let (mut buffer, mut bits) = (0u32, 0u32);
    for byte in &digest[..20] {
        buffer = (buffer << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(char::from(ALPHABET[((buffer >> bits) & 31) as usize]));
        }
    }
    out
}

/// A poll record, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    pub question: Option<String>,
    /// Every option in index order, a removed one kept in place.
    pub options: Vec<PollOption>,
    pub ends_at: DateTime<Utc>,
    pub closed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    /// Voters may pick more than one option. Fixed at the first sighting.
    pub multi_select: bool,
    /// Who sees the counts. Fixed at the first sighting.
    pub result_visibility: Visibility,
}

/// `resultVisibility`: who sees a poll's counts besides its
/// author, who always does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Visibility {
    /// Voters, and everyone once it ends (the default).
    #[default]
    AfterVote,
    /// Everyone once it ends.
    AfterEnd,
    /// No one else, ever. Also any value this Prism does not know: the
    /// most a poll could have asked to keep quiet.
    CreatorOnly,
    /// Everyone, live.
    Always,
}

impl Visibility {
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::AfterVote => "afterVote",
            Self::AfterEnd => "afterEnd",
            Self::CreatorOnly => "creatorOnly",
            Self::Always => "always",
        }
    }

    #[must_use]
    pub fn of(word: &str) -> Self {
        match word {
            "afterVote" => Self::AfterVote,
            "afterEnd" => Self::AfterEnd,
            "always" => Self::Always,
            _ => Self::CreatorOnly,
        }
    }

    /// Whether a viewer other than the author sees the counts: `voted` a
    /// counted vote of theirs, `ended` the poll over.
    #[must_use]
    pub fn shows(self, voted: bool, ended: bool) -> bool {
        match self {
            Self::AfterVote => voted || ended,
            Self::AfterEnd => ended,
            Self::CreatorOnly => false,
            Self::Always => true,
        }
    }
}

/// One option: its text, and whether the author removed it (kept in place
/// so later indexes don't move).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollOption {
    pub text: String,
    pub removed: bool,
}

impl PollOption {
    fn json(&self) -> Value {
        if self.removed { json!({"text": self.text, "removed": true}) } else { json!({"text": self.text}) }
    }
}

impl Checked {
    /// The options as stored.
    fn options_json(&self) -> Value {
        Value::Array(self.options.iter().map(PollOption::json).collect())
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn texts(&self) -> Vec<&str> {
        self.options.iter().map(|o| o.text.as_str()).collect()
    }
}

/// Options in all, removed ones included, at most.
const MAX_ALL_OPTIONS: usize = 6;

fn datetime(v: Option<&Value>) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(v?.as_str()?).ok().map(|t| t.with_timezone(&Utc))
}

/// A poll version against the spec: 2 to 6 options in all,
/// removed ones kept in place and counted, at least 2 live; each 1 to 100
/// graphemes, the live ones unique after trimming; a question of at most
/// 300 graphemes; `endsAt` 5 minutes to 7 days after `createdAt`;
/// `multiSelect` a boolean (default false) and `resultVisibility` a string
/// (default `afterVote`). `closedAt` that is not a datetime is ignored.
#[must_use]
pub fn check(v: &Value) -> Option<Checked> {
    let created_at = datetime(v.get("createdAt"))?;
    let ends_at = datetime(v.get("endsAt"))?;
    if ends_at < created_at + MIN_LENGTH || ends_at > created_at + MAX_LENGTH {
        return None;
    }
    let question = match v.get("question") {
        None | Some(Value::Null) => None,
        Some(q) => {
            let q = q.as_str()?;
            if q.graphemes(true).count() > MAX_QUESTION_GRAPHEMES {
                return None;
            }
            Some(q.to_string())
        }
    };
    let list = v.get("options")?.as_array()?;
    if list.len() > MAX_ALL_OPTIONS {
        return None;
    }
    let mut options: Vec<PollOption> = Vec::with_capacity(list.len());
    let mut seen: HashSet<String> = HashSet::new();
    for o in list {
        let text = o.get("text")?.as_str()?;
        let removed = match o.get("removed") {
            None | Some(Value::Null) => false,
            Some(r) => r.as_bool()?,
        };
        let trimmed = text.trim();
        let n = trimmed.graphemes(true).count();
        if n == 0 || n > MAX_OPTION_GRAPHEMES || (!removed && !seen.insert(trimmed.to_string())) {
            return None;
        }
        options.push(PollOption { text: text.to_string(), removed });
    }
    if !(2..=MAX_OPTIONS).contains(&options.iter().filter(|o| !o.removed).count()) {
        return None;
    }
    let multi_select = match v.get("multiSelect") {
        None | Some(Value::Null) => false,
        Some(m) => m.as_bool()?,
    };
    let result_visibility = match v.get("resultVisibility") {
        None | Some(Value::Null) => Visibility::AfterVote,
        Some(r) => Visibility::of(r.as_str()?),
    };
    Some(Checked { question, options, ends_at, closed_at: datetime(v.get("closedAt")), created_at, multi_select, result_visibility })
}

/// `(did, rkey)` of a poll URI; `None` for anything else.
#[must_use]
pub fn poll_parts(uri: &str) -> Option<(&str, &str)> {
    let mut parts = uri.strip_prefix("at://")?.splitn(3, '/');
    let (did, collection, rkey) = (parts.next()?, parts.next()?, parts.next()?);
    let ok = proto_blue::syntax::Did::is_valid(did) && collection == NSID_POLL && !rkey.is_empty() && rkey.len() <= 512 && !rkey.contains('/');
    ok.then_some((did, rkey))
}

/// Where a poll is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Table {
    Records,
    Inline,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Records => "nearhorizon_polls",
            Self::Inline => "private_inline_polls",
        }
    }
}

/// A held poll's fields a new version is weighed against.
#[derive(Debug, sqlx::FromRow)]
struct Held {
    question: Option<String>,
    options: Value,
    ends_at: DateTime<Utc>,
    closed_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    open_seen_at: DateTime<Utc>,
}

/// A first sighting's close: at its claim, within its life.
fn first_close(poll: &Checked, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    poll.closed_at.map(|c| c.max(poll.created_at).min(now))
}

/// Take `poll`, a new valid version of the poll at `uri` held in `table`,
/// seen at `now`; `open_until` is the last time Prism saw the poll open
/// before this version. Returns whether anything changed:
/// - nothing changes once the poll has ended or closed;
/// - `endsAt` past 7 days of the first-seen `createdAt` refuses the
///   version;
/// - `endsAt` and `closedAt` are never before `open_until`;
/// - the poll seen still open moves `open_seen_at` to `now`.
async fn take_version(conn: &mut PgConnection, table: Table, uri: &str, poll: &Checked, open_until: DateTime<Utc>, now: DateTime<Utc>) -> Result<bool, sqlx::Error> {
    let Some(held): Option<Held> =
        sqlx::query_as(&format!("SELECT question, options, ends_at, closed_at, created_at, open_seen_at FROM {} WHERE uri = $1 FOR UPDATE", table.name()))
            .bind(uri)
            .fetch_optional(&mut *conn)
            .await?
    else {
        return Ok(false);
    };
    let end = held.closed_at.map_or(held.ends_at, |c| c.min(held.ends_at));
    if held.closed_at.is_some() || now >= end || poll.ends_at > held.created_at + MAX_LENGTH {
        return Ok(false);
    }
    let open_until = open_until.max(held.open_seen_at);
    let ends_at = poll.ends_at.max(open_until);
    let closed = poll.closed_at.map(|c| c.max(open_until).min(now));
    let options = poll.options_json();
    let changed = poll.question != held.question || options != held.options || ends_at != held.ends_at || closed != held.closed_at;
    if !changed {
        return Ok(false);
    }
    let still_open = closed.is_none() && ends_at > now;
    sqlx::query(&format!(
        "UPDATE {} SET question = $2, options = $3, ends_at = $4, closed_at = $5, edited_at = $6, \
           open_seen_at = CASE WHEN $7 THEN GREATEST(open_seen_at, $6) ELSE open_seen_at END WHERE uri = $1",
        table.name()
    ))
    .bind(uri)
    .bind(&poll.question)
    .bind(&options)
    .bind(ends_at)
    .bind(closed)
    .bind(now)
    .bind(still_open)
    .execute(&mut *conn)
    .await?;
    Ok(true)
}

/// Store a poll record as read at `now`, then settle every vote in it:
/// the first sighting as it is; a later version by [`take_version`], with
/// the read before it as the last open sighting.
///
/// # Errors
///
/// Database errors.
pub async fn store(pool: &PgPool, uri: &str, cid: &str, poll: &Checked, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let Some((author, _)) = poll_parts(uri) else { return Ok(()) };
    let mut tx = pool.begin().await?;
    let held: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT open_seen_at FROM nearhorizon_polls WHERE uri = $1 FOR UPDATE").bind(uri).fetch_optional(&mut *tx).await?;
    match held {
        None => {
            let closed = first_close(poll, now);
            sqlx::query(
                "INSERT INTO nearhorizon_polls (uri, author_did, cid, question, options, ends_at, closed_at, created_at, open_seen_at, fetched_at, multi_select, result_visibility) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(uri)
            .bind(author)
            .bind(cid)
            .bind(&poll.question)
            .bind(poll.options_json())
            .bind(poll.ends_at)
            .bind(closed)
            .bind(poll.created_at)
            .bind(closed.unwrap_or(now))
            .bind(now)
            .bind(poll.multi_select)
            .bind(poll.result_visibility.word())
            .execute(&mut *tx)
            .await?;
        }
        Some(open_seen) => {
            take_version(&mut tx, Table::Records, uri, poll, open_seen, now).await?;
            sqlx::query("UPDATE nearhorizon_polls SET cid = $2, fetched_at = $3 WHERE uri = $1").bind(uri).bind(cid).bind(now).execute(&mut *tx).await?;
            // Seen open again by this read.
            sqlx::query("UPDATE nearhorizon_polls SET open_seen_at = GREATEST(open_seen_at, $2) WHERE uri = $1 AND closed_at IS NULL AND ends_at > $2")
                .bind(uri)
                .bind(now)
                .execute(&mut *tx)
                .await?;
        }
    }
    settle_poll(&mut tx, uri, now).await?;
    tx.commit().await
}

/// Whether Prism holds a poll record at `uri`.
async fn held_record(pool: &PgPool, uri: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM nearhorizon_polls WHERE uri = $1)").bind(uri).fetch_one(pool).await
}

/// Forget a poll its author's PDS no longer holds, with its votes.
///
/// # Errors
///
/// Database errors.
pub async fn forget(pool: &PgPool, uri: &str) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM nearhorizon_polls WHERE uri = $1").bind(uri).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE poll_uri = $1").bind(uri).execute(&mut *tx).await?;
    super::poll_notices::forget(&mut tx, uri).await?;
    tx.commit().await
}

/// What a vote in a poll may name: which options take votes (in range, not
/// removed), and whether more than one may be picked.
#[derive(Debug, Clone)]
struct Ballot {
    votable: Vec<bool>,
    multi: bool,
}

impl Ballot {
    fn of(options: &Value, multi: bool) -> Self {
        let votable = options.as_array().map(|a| a.iter().map(|o| o.get("removed").and_then(Value::as_bool) != Some(true)).collect()).unwrap_or_default();
        Self { votable, multi }
    }
}

/// A stored poll's ballot and end, a record's or an inline one's.
async fn poll_end(conn: &mut PgConnection, uri: &str) -> Result<Option<(Ballot, DateTime<Utc>)>, sqlx::Error> {
    let row: Option<(Value, bool, DateTime<Utc>)> = sqlx::query_as(
        "SELECT options, multi_select, LEAST(ends_at, COALESCE(closed_at, ends_at)) FROM nearhorizon_polls WHERE uri = $1 \
         UNION ALL SELECT options, multi_select, LEAST(ends_at, COALESCE(closed_at, ends_at)) FROM private_inline_polls WHERE uri = $1 LIMIT 1",
    )
    .bind(uri)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|(options, multi, end)| (Ballot::of(&options, multi), end)))
}

/// The options of a vote value for `poll_uri`: it names the
/// poll, and its `options` are 1 to 6 indexes, sorted, each once, every one
/// an option that takes votes; exactly one unless the poll is
/// `multiSelect`. A vote naming a removed option is no vote.
fn vote_options(value: &Value, poll_uri: &str, ballot: &Ballot) -> Option<Vec<i16>> {
    if value.get("subject")?.get("uri")?.as_str()? != poll_uri {
        return None;
    }
    let list = value.get("options")?.as_array()?;
    if list.is_empty() || list.len() > MAX_ALL_OPTIONS || (!ballot.multi && list.len() != 1) {
        return None;
    }
    let mut out: Vec<i16> = Vec::with_capacity(list.len());
    for o in list {
        let i = o.as_i64()?;
        if !usize::try_from(i).ok().and_then(|i| ballot.votable.get(i)).copied().unwrap_or(false) || out.last().is_some_and(|&last| i64::from(last) >= i) {
            return None;
        }
        out.push(i16::try_from(i).ok()?);
    }
    Some(out)
}

/// How long a deleted public vote of a voter with an only-me space keeps
/// counting, so its copy in that space can arrive (a move).
pub const MOVE_GRACE: TimeDelta = TimeDelta::minutes(15);

/// A voter's public vote row in a poll, as [`settle`] weighs it.
enum Public {
    None,
    /// Live: its value and Prism's first sighting of that version.
    Live(Value, DateTime<Utc>),
    /// Deleted, by a voter with an only-me space, within [`MOVE_GRACE`].
    Moving,
    /// Deleted at this sighting, and not moving.
    Deleted(DateTime<Utc>),
}

/// `voter`'s public vote row in the poll record `poll_uri` at `now`.
async fn public_vote(conn: &mut PgConnection, poll_uri: &str, voter: &str, now: DateTime<Utc>) -> Result<Public, sqlx::Error> {
    if poll_parts(poll_uri).is_none() {
        return Ok(Public::None);
    }
    let row: Option<(Value, DateTime<Utc>, Option<DateTime<Utc>>)> =
        sqlx::query_as("SELECT value, seen_at, deleted_at FROM nearhorizon_poll_votes_public WHERE voter = $1 AND rkey = $2 AND poll_uri = $3")
            .bind(voter)
            .bind(vote_rkey(poll_uri))
            .bind(poll_uri)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(match row {
        None => Public::None,
        Some((value, seen, None)) => Public::Live(value, seen),
        Some((_, _, Some(at))) if now < at + MOVE_GRACE && has_only_me(conn, voter).await? => Public::Moving,
        Some((_, _, Some(at))) => Public::Deleted(at),
    })
}

/// Whether Prism holds an only-me space of `voter`.
async fn has_only_me(conn: &mut PgConnection, voter: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_spaces WHERE authority = $1 AND kind = 'only_me' AND NOT deleted)").bind(voter).fetch_one(conn).await
}

/// Decide `voter`'s counted vote in `poll_uri` from their current vote row: the row in their only-me space when there is one,
/// else their public vote record (a poll record's only). A vote for a
/// removed option is withdrawn. A public vote deleted while it moves to the
/// voter's only-me space keeps counting for [`MOVE_GRACE`]; deleted at or
/// after the end, it stands.
async fn settle(conn: &mut PgConnection, poll_uri: &str, voter: &str, options: &Ballot, end: DateTime<Utc>, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let space: Option<(Vec<u8>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT r.value, r.cid_at FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE r.collection = $1 AND r.rkey = $2 AND r.repo = $3 AND r.checked = 'other' \
           AND s.authority = $3 AND s.kind = 'only_me' AND NOT s.deleted \
         ORDER BY r.cid_at DESC LIMIT 1",
    )
    .bind(NSID_VOTE)
    .bind(vote_rkey(poll_uri))
    .bind(voter)
    .fetch_optional(&mut *conn)
    .await?;
    // A public vote deleted before the end withdraws, whenever settled.
    let mut deleted_in_time = false;
    let row: Option<(Option<Value>, DateTime<Utc>)> = match space {
        Some((value, seen)) => Some((super::umbrae::json::block_to_json(&value), seen)),
        None => match public_vote(conn, poll_uri, voter, now).await? {
            Public::Live(value, seen) => Some((Some(value), seen)),
            Public::Moving => return Ok(()),
            Public::Deleted(at) if at >= end => return Ok(()),
            Public::Deleted(_) => {
                deleted_in_time = true;
                None
            }
            Public::None => None,
        },
    };
    let counted = match &row {
        // Seen after the end: the earlier counted vote, if any, stands.
        Some((_, seen)) if *seen >= end => return Ok(()),
        Some((value, seen)) => value.as_ref().and_then(|v| vote_options(v, poll_uri, options)).map(|o| (o, *seen)),
        None if now >= end && !deleted_in_time => return Ok(()),
        None => None,
    };
    match counted {
        Some((chosen, seen)) => {
            let first: bool = sqlx::query_scalar(
                "INSERT INTO private_umbrae_poll_votes (poll_uri, voter, options, counted_at) VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (poll_uri, voter) DO UPDATE SET options = EXCLUDED.options, counted_at = EXCLUDED.counted_at \
                 RETURNING (xmax = 0)",
            )
            .bind(poll_uri)
            .bind(voter)
            .bind(&chosen)
            .bind(seen)
            .fetch_one(&mut *conn)
            .await?;
            // A newly counted vote, while the poll runs, tells its author.
            if first && now < end {
                super::poll_notices::on_first_vote(conn, poll_uri, voter, now).await?;
            }
        }
        None => {
            sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE poll_uri = $1 AND voter = $2").bind(poll_uri).bind(voter).execute(&mut *conn).await?;
        }
    }
    Ok(())
}

/// Settle every vote in `poll_uri`: each voter with a vote row at its key
/// in their own only-me space or a public vote record naming it, and each
/// with a counted vote.
async fn settle_poll(conn: &mut PgConnection, poll_uri: &str, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let Some((options, end)) = poll_end(conn, poll_uri).await? else { return Ok(()) };
    let voters: Vec<String> = sqlx::query_scalar(
        "SELECT r.repo FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE r.collection = $1 AND r.rkey = $2 AND s.authority = r.repo AND s.kind = 'only_me' \
         UNION SELECT voter FROM private_umbrae_poll_votes WHERE poll_uri = $3 \
         UNION SELECT voter FROM nearhorizon_poll_votes_public WHERE poll_uri = $3",
    )
    .bind(NSID_VOTE)
    .bind(vote_rkey(poll_uri))
    .bind(poll_uri)
    .fetch_all(&mut *conn)
    .await?;
    for voter in voters {
        settle(conn, poll_uri, &voter, &options, end, now).await?;
    }
    Ok(())
}

/// Settle `voter`'s votes after their only-me space `space_id` was applied
/// (`None`: the space is gone): every known poll a vote row there names,
/// and every poll they have a counted vote or a public vote record in.
/// Runs inside the apply's transaction.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn observe_votes(conn: &mut PgConnection, voter: &str, space_id: Option<i64>) -> Result<(), sqlx::Error> {
    let mut polls: BTreeSet<String> = sqlx::query_scalar("SELECT poll_uri FROM private_umbrae_poll_votes WHERE voter = $1 UNION SELECT poll_uri FROM nearhorizon_poll_votes_public WHERE voter = $1")
        .bind(voter)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .collect();
    if let Some(id) = space_id {
        let rows: Vec<(String, Vec<u8>)> = sqlx::query_as("SELECT rkey, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND checked = 'other'")
            .bind(id)
            .bind(voter)
            .bind(NSID_VOTE)
            .fetch_all(&mut *conn)
            .await?;
        for (rkey, value) in rows {
            let named = super::umbrae::json::block_to_json(&value).and_then(|v| Some(v.get("subject")?.get("uri")?.as_str()?.to_string()));
            if let Some(uri) = named.filter(|u| vote_rkey(u) == rkey) {
                polls.insert(uri);
            }
        }
    }
    let now = Utc::now();
    for uri in polls {
        if let Some((options, end)) = poll_end(conn, &uri).await? {
            settle(conn, &uri, voter, &options, end, now).await?;
        }
    }
    Ok(())
}

/// Drop every counted vote of a purged account, and its inline polls with
/// their votes.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn purge_account(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    // With its poll notifications (as recipient, and of its polls).
    purge_public_votes(conn, did).await?;
    sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE poll_uri IN (SELECT uri FROM private_inline_polls WHERE author_did = $1)").bind(did).execute(&mut *conn).await?;
    sqlx::query("DELETE FROM private_inline_polls WHERE author_did = $1").bind(did).execute(&mut *conn).await?;
    Ok(())
}

/// Drop a deleted or taken-down account's public vote records, its
/// counted votes, and its poll notifications and links. Returns the rows
/// deleted.
///
/// # Errors
///
/// Database errors.
pub async fn purge_public_votes(conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
    let public = sqlx::query("DELETE FROM nearhorizon_poll_votes_public WHERE voter = $1").bind(did).execute(&mut *conn).await?.rows_affected();
    let counted = sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE voter = $1").bind(did).execute(&mut *conn).await?.rows_affected();
    let notices = super::poll_notices::purge(conn, did).await?;
    Ok(public + counted + notices)
}

/// Keep `repo`'s public vote records among a commit's `ops`, seen at
/// `now`, whatever the indexing scope, and settle each vote they change.
/// A create or update is kept when its key is the derived key of the
/// `app.nearhorizon.poll` record its `subject.uri` names; one naming
/// anything else (an inline poll's post among them) never counts, and
/// replaces a vote held at its key (withdrawing it). A delete marks the
/// row deleted. Idempotent: a version seen again keeps its first sighting.
///
/// # Errors
///
/// Database errors.
pub async fn observe_public_votes(pool: &PgPool, repo: &str, ops: &[crate::firehose::writer::RawOp], now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    use crate::firehose::writer::Action;
    if !ops.iter().any(|o| o.collection == NSID_VOTE) {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    for op in ops.iter().filter(|o| o.collection == NSID_VOTE) {
        let poll: Option<String> = match (op.action, &op.record, &op.cid) {
            (Action::Delete, _, _) => {
                sqlx::query_scalar("UPDATE nearhorizon_poll_votes_public SET deleted_at = COALESCE(deleted_at, $3) WHERE voter = $1 AND rkey = $2 RETURNING poll_uri")
                    .bind(repo)
                    .bind(&op.rkey)
                    .bind(now)
                    .fetch_optional(&mut *tx)
                    .await?
            }
            (_, Some(record), Some(cid)) => {
                let named = record.get("subject").and_then(|s| s.get("uri")).and_then(Value::as_str).filter(|u| poll_parts(u).is_some() && vote_rkey(u) == op.rkey);
                // A version already seen keeps its first sighting. Not a
                // vote in the poll at its key: only a held row is replaced.
                sqlx::query_scalar(
                    "INSERT INTO nearhorizon_poll_votes_public AS t (voter, rkey, poll_uri, value, cid, seen_at) \
                     SELECT $1, $2, COALESCE($3, (SELECT poll_uri FROM nearhorizon_poll_votes_public WHERE voter = $1 AND rkey = $2)), $4, $5, $6 \
                     WHERE $3 IS NOT NULL OR EXISTS (SELECT 1 FROM nearhorizon_poll_votes_public WHERE voter = $1 AND rkey = $2) \
                     ON CONFLICT (voter, rkey) DO UPDATE SET poll_uri = EXCLUDED.poll_uri, value = EXCLUDED.value, cid = EXCLUDED.cid, \
                       seen_at = CASE WHEN t.cid = EXCLUDED.cid AND t.deleted_at IS NULL THEN t.seen_at ELSE EXCLUDED.seen_at END, deleted_at = NULL \
                     RETURNING poll_uri",
                )
                .bind(repo)
                .bind(&op.rkey)
                .bind(named)
                .bind(record)
                .bind(cid)
                .bind(now)
                .fetch_optional(&mut *tx)
                .await?
            }
            _ => None,
        };
        if let Some(uri) = poll
            && let Some((ballot, end)) = poll_end(&mut tx, &uri).await?
        {
            settle(&mut tx, &uri, repo, &ballot, end, now).await?;
        }
    }
    tx.commit().await
}

/// Settle and drop the public votes deleted [`MOVE_GRACE`] before `now`:
/// one whose copy reached the voter's only-me space counts from there, any
/// other deleted before its poll's end is withdrawn. Returns how many.
///
/// # Errors
///
/// Database errors.
pub async fn sweep_moves(pool: &PgPool, now: DateTime<Utc>) -> Result<usize, sqlx::Error> {
    let due: Vec<(String, String, String)> = sqlx::query_as("SELECT voter, rkey, poll_uri FROM nearhorizon_poll_votes_public WHERE deleted_at <= $1")
        .bind(now - MOVE_GRACE)
        .fetch_all(pool)
        .await?;
    for (voter, rkey, poll) in &due {
        let mut tx = pool.begin().await?;
        if let Some((ballot, end)) = poll_end(&mut tx, poll).await? {
            settle(&mut tx, poll, voter, &ballot, end, now).await?;
        }
        sqlx::query("DELETE FROM nearhorizon_poll_votes_public WHERE voter = $1 AND rkey = $2 AND deleted_at <= $3")
            .bind(voter)
            .bind(rkey)
            .bind(now - MOVE_GRACE)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
    }
    Ok(due.len())
}

/// Run [`sweep_moves`] every minute, until aborted.
pub(crate) async fn run_vote_moves(pool: PgPool) {
    loop {
        if let Err(error) = sweep_moves(&pool, Utc::now()).await {
            tracing::warn!(event = "polls_vote_moves_failed", %error, "deleted public poll votes could not be settled; the next sweep tries again");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

/// Run the poll notifications' sweep every minute, until aborted; started
/// by `serve` whether or not Umbrae runs.
pub async fn run_notices(pool: PgPool) {
    loop {
        if let Err(error) = super::poll_notices::sweep(&pool, Utc::now()).await {
            tracing::warn!(event = "poll_notices_sweep_failed", %error, "poll notifications could not be swept; the next sweep tries again");
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

/// A stored poll.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct StoredPoll {
    uri: String,
    author_did: String,
    cid: String,
    question: Option<String>,
    options: Value,
    ends_at: DateTime<Utc>,
    closed_at: Option<DateTime<Utc>>,
    edited_at: Option<DateTime<Utc>>,
    fetched_at: DateTime<Utc>,
    multi_select: bool,
    result_visibility: String,
}

impl StoredPoll {
    fn end(&self) -> DateTime<Utc> {
        self.closed_at.map_or(self.ends_at, |c| c.min(self.ends_at))
    }

    fn stale(&self, now: DateTime<Utc>) -> bool {
        let every = if now >= self.end() { ENDED_REFRESH } else { OPEN_REFRESH };
        now - self.fetched_at >= every
    }
}

/// An inline poll the viewer may see now: the post's CID as its read
/// shows it, and the voters with a counted vote who may see it now (only
/// theirs count).
#[derive(Debug, Clone, Default)]
pub(crate) struct Inline {
    pub cid: String,
    pub voters: HashSet<String>,
}

/// The stored inline polls among `seen`, as [`StoredPoll`]s with the CID
/// the viewer's read showed.
async fn stored_inline(pool: &PgPool, seen: &HashMap<String, Inline>) -> Result<HashMap<String, StoredPoll>, sqlx::Error> {
    let uris: Vec<String> = seen.keys().cloned().collect();
    let rows: Vec<StoredPoll> = sqlx::query_as(
        "SELECT uri, author_did, '' AS cid, question, options, ends_at, closed_at, edited_at, ends_at AS fetched_at, multi_select, result_visibility FROM private_inline_polls WHERE uri = ANY($1)",
    )
    .bind(&uris)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|mut p| {
            p.cid = seen.get(&p.uri)?.cid.clone();
            Some((p.uri.clone(), p))
        })
        .collect())
}

pub(crate) async fn stored_polls(pool: &PgPool, uris: &[String]) -> Result<HashMap<String, StoredPoll>, sqlx::Error> {
    let rows: Vec<StoredPoll> = sqlx::query_as("SELECT uri, author_did, cid, question, options, ends_at, closed_at, edited_at, fetched_at, multi_select, result_visibility FROM nearhorizon_polls WHERE uri = ANY($1)")
        .bind(uris)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|r| (r.uri.clone(), r)).collect())
}

/// What a PDS said of a poll.
#[derive(Debug, Clone, PartialEq)]
pub enum Read {
    /// Its CID and value.
    Found(String, Value),
    /// The record (or the account) does not exist.
    Gone,
    /// It could not be read this time.
    Failed,
}

/// Where polls are read from.
#[async_trait]
pub trait PollSource: Send + Sync {
    async fn read(&self, req: &Requester, uri: &str) -> Read;
}

/// The production source: the author's DID document, then
/// `com.atproto.repo.getRecord` at the PDS it names.
pub struct PdsPolls {
    resolver: IdentityResolver,
}

impl PdsPolls {
    #[must_use]
    pub fn new(resolver: &IdentityResolver) -> Self {
        Self { resolver: resolver.clone() }
    }
}

#[async_trait]
impl PollSource for PdsPolls {
    async fn read(&self, req: &Requester, uri: &str) -> Read {
        let Some((did, rkey)) = poll_parts(uri) else { return Read::Gone };
        let resolver = self.resolver.for_request(req);
        let Ok(doc) = resolver.fetch_document_within(did, CALL_TIMEOUT).await else { return Read::Failed };
        let Some(pds) = extract_info(&doc.doc, did).pds_endpoint else { return Read::Gone };
        let Ok(url) = url::Url::parse_with_params(&format!("{}/xrpc/com.atproto.repo.getRecord", pds.trim_end_matches('/')), &[("repo", did), ("collection", NSID_POLL), ("rkey", rkey)]) else {
            return Read::Failed;
        };
        let Ok(response) = resolver.net().get(url.as_str(), &RequestOptions::new(BodyCap::GET_RECORD).timeout(CALL_TIMEOUT)).await else { return Read::Failed };
        let body: Option<Value> = response.json().ok();
        if !response.is_success() {
            let error = body.as_ref().and_then(|b| b.get("error")).and_then(Value::as_str);
            return if response.status.as_u16() == 400 && matches!(error, Some("RecordNotFound" | "RepoNotFound" | "RepoDeactivated" | "RepoTakendown")) { Read::Gone } else { Read::Failed };
        }
        match body.as_ref().and_then(|b| Some((b.get("cid")?.as_str()?.to_string(), b.get("value")?.clone()))) {
            Some((cid, value)) => Read::Found(cid, value),
            None => Read::Failed,
        }
    }
}

/// Handler state.
#[derive(Clone)]
pub struct PollsState {
    pub app: AppState,
    pub source: Arc<dyn PollSource>,
    /// The private tier, for inline polls on kryphocron and Umbrae posts;
    /// `None` serves poll records only.
    pub private: Option<super::handlers::PrivateState>,
}

/// The inline polls among `uris` that `caller` may see now, each with the
/// voters who may see its post now. Every inline URI's post is read first,
/// whether or not it carries a poll, so the answer for a post the viewer
/// can't see is the same as for one that does not exist.
async fn inline_seen(s: &PollsState, caller: &crate::kryphocron_glue::VerifiedCaller, direct: bool, ip: std::net::IpAddr, uris: &[String]) -> Result<HashMap<String, Inline>, XrpcError> {
    let Some(private) = &s.private else { return Ok(HashMap::new()) };
    let tier_of = |u: &str| match address_of(u) {
        Some(Address::Inline(t)) => Some(t),
        _ => None,
    };
    let kryphocron: Vec<String> = uris.iter().filter(|u| tier_of(u) == Some(Tier::Kryphocron)).cloned().collect();
    let umbrae_uris: Vec<String> = uris.iter().filter(|u| matches!(tier_of(u), Some(Tier::Umbrae | Tier::UmbraePrivate))).cloned().collect();
    let mut cids = super::handlers::readable_posts(private, caller, ip, &kryphocron).await?;
    let umbrae = super::handlers::umbrae(private);
    if let Some(u) = umbrae {
        cids.extend(super::umbrae::routes::readable_post_cids(u, &caller.did, direct, &umbrae_uris).await?);
    }
    Ok(eligible(s.app.hydrator.pool(), &caller.did, &cids, umbrae.map(AsRef::as_ref), Some(private)).await?)
}

/// Of the posts `viewer` was shown (`cids`, by poll address), those
/// carrying an inline poll, each with the voters who may see its post now
/// by its tier's read (the viewer always, being shown it).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn eligible(
    pool: &PgPool,
    viewer: &str,
    cids: &HashMap<String, String>,
    umbrae: Option<&super::umbrae::Umbrae>,
    private: Option<&super::handlers::PrivateState>,
) -> Result<HashMap<String, Inline>, sqlx::Error> {
    if cids.is_empty() {
        return Ok(HashMap::new());
    }
    let seen_uris: Vec<String> = cids.keys().cloned().collect();
    let held: Vec<(String, String)> = sqlx::query_as("SELECT uri, tier FROM private_inline_polls WHERE uri = ANY($1)").bind(&seen_uris).fetch_all(pool).await?;
    let mut out = HashMap::new();
    for (uri, tier) in held {
        let Some(cid) = cids.get(&uri) else { continue };
        let voters: Vec<String> = sqlx::query_scalar("SELECT voter FROM private_umbrae_poll_votes WHERE poll_uri = $1").bind(&uri).fetch_all(pool).await?;
        let mut may = HashSet::new();
        for voter in voters {
            let ok = match Tier::of(&tier) {
                _ if voter == viewer => true,
                Some(Tier::Kryphocron) => match private {
                    Some(p) => super::handlers::voter_may_read(p, &voter, &uri).await?,
                    None => false,
                },
                Some(Tier::Umbrae | Tier::UmbraePrivate) => match umbrae {
                    Some(u) => super::umbrae::routes::voter_may_read(u, &voter, &uri).await?,
                    None => false,
                },
                None => false,
            };
            if ok {
                may.insert(voter);
            }
        }
        out.insert(uri, Inline { cid: cid.clone(), voters: may });
    }
    Ok(out)
}

/// The route, merged into the app by `serve`.
pub fn router(state: PollsState) -> Router {
    use super::poll_notices as notices;
    Router::new()
        .route(&crate::admin::usage::path("polls", GET_POLLS), get(get_polls))
        .route(&crate::admin::usage::path("polls", notices::LIST_NOTIFICATIONS), get(notices::list_notifications))
        .route(&crate::admin::usage::path("polls", notices::GET_UNREAD_COUNT), get(notices::get_unread_count))
        .route(&crate::admin::usage::path("polls", notices::UPDATE_SEEN), axum::routing::post(notices::update_seen))
        .with_state(state)
}

/// The `uris` parameter: 1 to 25 poll URIs, once each, in order.
pub(crate) fn uris_of(p: &Params) -> Result<Vec<String>, XrpcError> {
    let all = p.all("uris");
    if all.is_empty() || all.len() > MAX_URIS {
        return Err(XrpcError::invalid(format!("Error: uris must have between 1 and {MAX_URIS} items")));
    }
    let mut out: Vec<String> = Vec::with_capacity(all.len());
    for uri in all {
        if address_of(&uri).is_none() {
            return Err(XrpcError::invalid(format!("Error: uris must be {NSID_POLL} records or posts that may carry one")));
        }
        if !out.contains(&uri) {
            out.push(uri);
        }
    }
    Ok(out)
}

/// Read the polls that are not stored or are stale, within one round.
pub(crate) async fn refresh(pool: &PgPool, source: &Arc<dyn PollSource>, req: &Requester, uris: &[String], held: &HashMap<String, StoredPoll>, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let wanted: Vec<String> = uris.iter().filter(|u| held.get(*u).is_none_or(|s| s.stale(now))).cloned().collect();
    if wanted.is_empty() {
        return Ok(());
    }
    let deadline = tokio::time::Instant::now() + READ_ROUND;
    let mut reads = futures::stream::iter(wanted)
        .map(|uri| {
            let source = source.clone();
            let req = req.clone();
            async move {
                let read = source.read(&req, &uri).await;
                (uri, read)
            }
        })
        .buffer_unordered(READ_CONCURRENCY);
    while let Ok(Some((uri, read))) = tokio::time::timeout_at(deadline, reads.next()).await {
        let outcome = match read {
            Read::Found(cid, value) => match check(&value) {
                Some(poll) => {
                    store(pool, &uri, &cid, &poll, Utc::now()).await?;
                    "found"
                }
                // Not a poll by the spec: an edit of a held poll is
                // ignored; a poll never held is as if it did not exist.
                None if held_record(pool, &uri).await? => "invalid_edit",
                None => "invalid",
            },
            Read::Gone => {
                forget(pool, &uri).await?;
                "gone"
            }
            Read::Failed => "failed",
        };
        metrics::counter!(METRIC_READS, "outcome" => outcome).increment(1);
    }
    Ok(())
}

/// The polls' views for `viewer` (`None`: signed out), in the order of
/// `uris`; unknown ones left out. A poll record is any stored one; an
/// inline poll only one in `inline` (seen by the viewer's read), counting
/// only the votes of the voters named there.
pub(crate) async fn views(pool: &PgPool, uris: &[String], viewer: Option<&str>, hidden: &HashSet<String>, inline: &HashMap<String, Inline>, now: DateTime<Utc>) -> Result<Vec<Value>, sqlx::Error> {
    let records: Vec<String> = uris.iter().filter(|u| address_of(u) == Some(Address::Record)).cloned().collect();
    let mut held = stored_polls(pool, &records).await?;
    held.extend(stored_inline(pool, inline).await?);
    let rows: Vec<(String, String, Vec<i16>)> =
        sqlx::query_as("SELECT poll_uri, voter, options FROM private_umbrae_poll_votes WHERE poll_uri = ANY($1)").bind(uris).fetch_all(pool).await?;
    // Only votes that count now: every vote in a poll record; in an inline
    // poll, those of voters who may see the post.
    let counts = |uri: &str, voter: &str| match inline.get(uri) {
        Some(seen) => seen.voters.contains(voter),
        None => address_of(uri) == Some(Address::Record),
    };
    // Per poll: each option's votes, and how many people voted (the two differ:
    // on a multi-select poll the option counts add up to more).
    let mut by_poll: HashMap<&str, HashMap<i16, i64>> = HashMap::new();
    let mut people: HashMap<&str, i64> = HashMap::new();
    let mut own: HashMap<&str, &[i16]> = HashMap::new();
    for (uri, voter, chosen) in &rows {
        if !counts(uri, voter) {
            continue;
        }
        for option in chosen {
            *by_poll.entry(uri.as_str()).or_default().entry(*option).or_default() += 1;
        }
        *people.entry(uri.as_str()).or_default() += 1;
        if viewer == Some(voter.as_str()) {
            own.insert(uri.as_str(), chosen.as_slice());
        }
    }
    let mut out = Vec::new();
    for uri in uris {
        let Some(poll) = held.get(uri) else { continue };
        if hidden.contains(uri) || hidden.contains(&poll.author_did) {
            continue;
        }
        let creator = viewer == Some(poll.author_did.as_str());
        let voted = own.get(uri.as_str()).copied();
        let visibility = Visibility::of(&poll.result_visibility);
        // The author always; anyone else by the poll's resultVisibility.
        let shown = creator || visibility.shows(voted.is_some(), now >= poll.end());
        let tally = by_poll.get(uri.as_str());
        let stored: &[Value] = poll.options.as_array().map_or(&[], Vec::as_slice);
        let options: Vec<Value> = stored
            .iter()
            .enumerate()
            .map(|(i, option)| {
                let mut o = json!({"index": i, "text": option.get("text").and_then(Value::as_str).unwrap_or_default()});
                if option.get("removed").and_then(Value::as_bool) == Some(true) {
                    o["removed"] = json!(true);
                }
                if shown {
                    let n = i16::try_from(i).ok().and_then(|i| tally.and_then(|t| t.get(&i))).copied().unwrap_or(0);
                    o["voteCount"] = json!(n);
                }
                o
            })
            .collect();
        let mut view = json!({
            "uri": uri,
            "cid": poll.cid,
            "options": options,
            "endsAt": poll.ends_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            "multiSelect": poll.multi_select,
            "resultVisibility": visibility.word(),
        });
        if let Some(q) = &poll.question {
            view["question"] = json!(q);
        }
        if let Some(c) = poll.closed_at {
            view["closedAt"] = json!(c.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
        if let Some(e) = poll.edited_at {
            view["editedAt"] = json!(e.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
        if shown {
            view["totalVotes"] = json!(people.get(uri.as_str()).copied().unwrap_or(0));
        }
        if viewer.is_some() {
            let mut v = json!({"isCreator": creator});
            if let Some(o) = voted {
                v["votedOptions"] = json!(o);
            }
            view["viewer"] = v;
        }
        out.push(view);
    }
    Ok(out)
}

/// `GET getPolls?uris=…` → `{polls}`.
pub async fn get_polls(State(s): State<PollsState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(q): RawQuery) -> Result<Response, XrpcError> {
    let ip = request_ip(&s.app, &headers, peer);
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = match authorization {
        Some(_) => Some(authenticate(&s.app, authorization, GET_POLLS).await?),
        None => None,
    };
    let viewer = caller.as_ref().map(|c| c.did.clone());
    s.app.limits.charge(GET_POLLS, Family::Read, viewer.as_deref(), ip)?;
    let uris = uris_of(&Params::parse(q.as_deref()))?;
    let (records, inline_uris): (Vec<String>, Vec<String>) = uris.iter().cloned().partition(|u| address_of(u) == Some(Address::Record));
    let pool = s.app.hydrator.pool();
    let now = Utc::now();
    let held = stored_polls(pool, &records).await?;
    let req = Requester::of(viewer.as_deref(), ip);
    refresh(pool, &s.source, &req, &records, &held, now).await?;
    // A taken-down poll record or author is left out. An inline poll's
    // post goes through its own tier's read, takedowns included.
    let mut subjects: Vec<String> = records.clone();
    subjects.extend(records.iter().filter_map(|u| poll_parts(u)).map(|(did, _)| did.to_string()));
    let snapshot = s.app.hydrator.refract_snapshot_now().await;
    let check = crate::refract::RefractCheck::default();
    let gates = crate::moderation::gate_many(pool, &subjects, crate::refract::RefractView { snapshot: &snapshot, check: &check }).await?;
    let hidden: HashSet<String> = gates.into_iter().filter(|(_, g)| g.is_hidden()).map(|(s, _)| s).collect();
    // Inline polls: signed in only; signed out, each is left out as a
    // missing one is.
    let inline = match &caller {
        Some(c) if !inline_uris.is_empty() => inline_seen(&s, c, super::umbrae::routes::is_direct(&headers), ip, &inline_uris).await?,
        _ => HashMap::new(),
    };
    let polls = views(pool, &uris, viewer.as_deref(), &hidden, &inline, Utc::now()).await?;
    let mut r = axum::Json(json!({ "polls": polls })).into_response();
    // Counts depend on who asks.
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    Ok(r)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The derived key is 32 characters of the lowercase base32 alphabet,
    /// a valid record key, and differs between polls.
    #[test]
    fn vote_keys_are_32_base32_characters() {
        let a = vote_rkey("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll/3kpoll2222222");
        let b = vote_rkey("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll/3kpoll2222223");
        assert_eq!(a.len(), 32);
        assert!(a.chars().all(|c| c.is_ascii_lowercase() || ('2'..='7').contains(&c)));
        assert_ne!(a, b);
        // SHA-256("") starts e3b0c442 98fc1c14 9afbf4c8 996fb924 27ae41e4:
        // its base32 is 4oymiquy7qobjgx36tejs35zeqt24qpe (Python's
        // base64.b32encode, lowercased).
        assert_eq!(vote_rkey(""), "4oymiquy7qobjgx36tejs35zeqt24qpe");
    }

    fn poll(options: &[&str]) -> Value {
        json!({"$type": NSID_POLL, "options": options.iter().map(|t| json!({"text": t})).collect::<Vec<_>>(), "createdAt": "2026-12-13T10:00:00.000Z", "endsAt": "2026-12-14T10:00:00.000Z"})
    }

    /// The spec's rules on a poll record.
    #[test]
    fn polls_are_checked_against_the_spec() {
        let good = check(&poll(&["yes", "no"])).expect("good");
        assert_eq!(good.texts(), ["yes", "no"]);
        assert!(good.question.is_none() && good.closed_at.is_none());
        assert!(check(&poll(&["one"])).is_none(), "one option");
        assert!(check(&poll(&["a", "b", "c", "d", "e", "f"])).is_some(), "six options");
        assert!(check(&poll(&["a", "b", "c", "d", "e", "f", "g"])).is_none(), "seven options");
        assert!(check(&poll(&["a", " a "])).is_none(), "the same after trimming");
        assert!(check(&poll(&["a", "  "])).is_none(), "empty after trimming");
        let long: String = "x".repeat(101);
        assert!(check(&poll(&["a", &long])).is_none(), "101 graphemes");
        // A family emoji is one grapheme of many code points.
        let family = "\u{1F468}\u{200D}\u{1F469}\u{200D}\u{1F467}".repeat(100);
        assert!(check(&poll(&["a", &family])).is_some(), "100 graphemes");
        let mut v = poll(&["a", "b"]);
        v["question"] = json!("q".repeat(301));
        assert!(check(&v).is_none(), "a long question");
        v["question"] = json!("Which?");
        assert_eq!(check(&v).expect("q").question.as_deref(), Some("Which?"));
        for ends in ["2026-12-13T10:04:59.000Z", "2026-12-20T10:00:01.000Z", "soon"] {
            let mut v = poll(&["a", "b"]);
            v["endsAt"] = json!(ends);
            assert!(check(&v).is_none(), "{ends}");
        }
        let mut v = poll(&["a", "b"]);
        v["closedAt"] = json!("2026-12-13T11:00:00.000Z");
        assert!(check(&v).expect("closed").closed_at.is_some());
        v["closedAt"] = json!("whenever");
        assert!(check(&v).expect("bad close ignored").closed_at.is_none());
    }

    /// Only a poll URI is asked for.
    #[test]
    fn uris_are_poll_record_uris() {
        assert!(poll_parts("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll/3k").is_some());
        assert!(poll_parts("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll.post/3k").is_none());
        assert!(poll_parts("at://alice.example/app.nearhorizon.poll/3k").is_none());
        assert!(poll_parts("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll/").is_none());
    }

    /// Up to 6 options in all, removed ones counted; the two
    /// settings read with their defaults; a setting of the wrong type is no
    /// poll; an unknown `resultVisibility` keeps the counts to the author.
    #[test]
    fn v2_settings_and_limits() {
        let removed = |n: usize| {
            let mut v = poll(&["a", "b", "c", "d", "e"]);
            v["options"].as_array_mut().expect("options").extend((0..n).map(|i| json!({"text": format!("gone {i}"), "removed": true})));
            v
        };
        assert!(check(&removed(1)).is_some(), "5 live and 1 removed: 6 in all");
        assert!(check(&removed(2)).is_none(), "7 in all");
        let plain = check(&poll(&["a", "b"])).expect("poll");
        assert_eq!((plain.multi_select, plain.result_visibility), (false, Visibility::AfterVote));
        let mut v = poll(&["a", "b"]);
        v["multiSelect"] = json!(true);
        v["resultVisibility"] = json!("always");
        let set = check(&v).expect("poll");
        assert_eq!((set.multi_select, set.result_visibility), (true, Visibility::Always));
        v["resultVisibility"] = json!("whenever");
        assert_eq!(check(&v).expect("poll").result_visibility, Visibility::CreatorOnly);
        v["multiSelect"] = json!("yes");
        assert!(check(&v).is_none());
        // Who besides the author sees counts: (voted, ended).
        for (vis, want) in [
            (Visibility::AfterVote, [false, true, true, true]),
            (Visibility::AfterEnd, [false, false, true, true]),
            (Visibility::CreatorOnly, [false, false, false, false]),
            (Visibility::Always, [true, true, true, true]),
        ] {
            let got = [vis.shows(false, false), vis.shows(true, false), vis.shows(false, true), vis.shows(true, true)];
            assert_eq!(got, want, "{vis:?}");
        }
    }

    /// A vote's `options` are sorted, each once, 1 to 6, every
    /// one an option that takes votes; exactly one unless multi-select.
    #[test]
    fn vote_options_are_checked() {
        const URI: &str = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.nearhorizon.poll/3k";
        let vote = |options: Value| json!({"subject": {"uri": URI, "cid": "bafy"}, "options": options});
        let single = Ballot { votable: vec![true, true, false, true], multi: false };
        let multi = Ballot { multi: true, ..single.clone() };
        assert_eq!(vote_options(&vote(json!([1])), URI, &single), Some(vec![1]));
        assert_eq!(vote_options(&vote(json!([0, 1])), URI, &single), None, "one only");
        assert_eq!(vote_options(&vote(json!([0, 1, 3])), URI, &multi), Some(vec![0, 1, 3]));
        for bad in [json!([]), json!([1, 0]), json!([1, 1]), json!([2]), json!([0, 2]), json!([4]), json!([-1]), json!(["1"]), json!(1)] {
            assert_eq!(vote_options(&vote(bad.clone()), URI, &multi), None, "{bad}");
        }
        assert_eq!(vote_options(&json!({"subject": {"uri": "at://elsewhere"}, "options": [0]}), URI, &multi), None);
        assert_eq!(vote_options(&json!({"subject": {"uri": URI}, "option": 0}), URI, &single), None, "the old `option` is no vote");
    }
}
