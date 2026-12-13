//! Polls: public `app.nearhorizon.poll` records read from
//! their authors' PDSes, and `app.nearhorizon.poll.vote` records counted
//! from each voter's own only-me Umbrae space.
//!
//! - A poll is read on demand by `app.nearhorizon.poll.getPolls`, and read
//!   again when it is stale (60 s while open, 1 h once ended). Its
//!   question, options and `endsAt` are frozen at Prism's first sighting;
//!   a later version gives only `closedAt`. The effective early close is
//!   never before the last time Prism saw the poll open, so a backdated
//!   close cannot erase votes. A close is final.
//! - A vote is matched to its poll by `subject.uri` only (a close changes
//!   the poll's CID). It counts when it sits in the voter's own only-me
//!   space at the poll's derived record key, names an option in range, and
//!   Prism first saw that version before the end. The latest such version
//!   counts. A delete or an invalid change before the end withdraws the
//!   vote; nothing after the end changes it.
//! - `getPolls` gives counts only to the poll's creator, to a viewer with
//!   a counted vote, or once the poll has ended. A viewer's own option is
//!   given only to them. There are no voter lists.
//! - Logs and metrics carry fixed words and counts, never a DID or URI.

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
const MAX_OPTIONS: usize = 4;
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
    pub options: Vec<String>,
    pub ends_at: DateTime<Utc>,
    pub closed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

fn datetime(v: Option<&Value>) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(v?.as_str()?).ok().map(|t| t.with_timezone(&Utc))
}

/// A poll record against the spec: 2 to 4 options of 1 to 100 graphemes,
/// unique after trimming; a question of at most 300 graphemes; `endsAt` 5
/// minutes to 7 days after `createdAt`. `closedAt` that is not a datetime
/// is ignored.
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
    if !(2..=MAX_OPTIONS).contains(&list.len()) {
        return None;
    }
    let mut options: Vec<String> = Vec::with_capacity(list.len());
    let mut seen: HashSet<String> = HashSet::new();
    for o in list {
        let text = o.get("text")?.as_str()?;
        let trimmed = text.trim();
        let n = trimmed.graphemes(true).count();
        if n == 0 || n > MAX_OPTION_GRAPHEMES || !seen.insert(trimmed.to_string()) {
            return None;
        }
        options.push(text.to_string());
    }
    Some(Checked { question, options, ends_at, closed_at: datetime(v.get("closedAt")), created_at })
}

/// `(did, rkey)` of a poll URI; `None` for anything else.
#[must_use]
pub fn poll_parts(uri: &str) -> Option<(&str, &str)> {
    let mut parts = uri.strip_prefix("at://")?.splitn(3, '/');
    let (did, collection, rkey) = (parts.next()?, parts.next()?, parts.next()?);
    let ok = proto_blue::syntax::Did::is_valid(did) && collection == NSID_POLL && !rkey.is_empty() && rkey.len() <= 512 && !rkey.contains('/');
    ok.then_some((did, rkey))
}

/// Store a poll as read at `now`, then settle every vote in it. The first
/// sighting freezes its question, options and `endsAt`; a later one sets
/// only the CID and the close.
///
/// # Errors
///
/// Database errors.
pub async fn store(pool: &PgPool, uri: &str, cid: &str, poll: &Checked, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let Some((author, _)) = poll_parts(uri) else { return Ok(()) };
    let mut tx = pool.begin().await?;
    let held: Option<(Option<DateTime<Utc>>, DateTime<Utc>)> =
        sqlx::query_as("SELECT closed_at, open_seen_at FROM nearhorizon_polls WHERE uri = $1 FOR UPDATE").bind(uri).fetch_optional(&mut *tx).await?;
    match held {
        None => {
            // Closed at its first sighting: at its claim, within its life.
            let closed = poll.closed_at.map(|c| c.max(poll.created_at).min(now));
            let options = Value::Array(poll.options.iter().map(|t| json!(t)).collect());
            sqlx::query(
                "INSERT INTO nearhorizon_polls (uri, author_did, cid, question, options, ends_at, closed_at, created_at, open_seen_at, fetched_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            )
            .bind(uri)
            .bind(author)
            .bind(cid)
            .bind(&poll.question)
            .bind(&options)
            .bind(poll.ends_at)
            .bind(closed)
            .bind(poll.created_at)
            .bind(closed.unwrap_or(now))
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        Some((Some(_), _)) => {
            // A close is final.
            sqlx::query("UPDATE nearhorizon_polls SET cid = $2, fetched_at = $3 WHERE uri = $1").bind(uri).bind(cid).bind(now).execute(&mut *tx).await?;
        }
        Some((None, open_seen)) => match poll.closed_at {
            Some(claimed) => {
                let closed = claimed.max(open_seen).min(now);
                sqlx::query("UPDATE nearhorizon_polls SET cid = $2, fetched_at = $3, closed_at = $4 WHERE uri = $1").bind(uri).bind(cid).bind(now).bind(closed).execute(&mut *tx).await?;
            }
            None => {
                sqlx::query("UPDATE nearhorizon_polls SET cid = $2, fetched_at = $3, open_seen_at = GREATEST(open_seen_at, $3) WHERE uri = $1")
                    .bind(uri)
                    .bind(cid)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
            }
        },
    }
    settle_poll(&mut tx, uri, now).await?;
    tx.commit().await
}

/// Forget a poll its author's PDS no longer holds, with its votes.
///
/// # Errors
///
/// Database errors.
pub async fn forget(pool: &PgPool, uri: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM nearhorizon_polls WHERE uri = $1").bind(uri).execute(pool).await?;
    Ok(())
}

/// A stored poll's option count and end.
async fn poll_end(conn: &mut PgConnection, uri: &str) -> Result<Option<(i64, DateTime<Utc>)>, sqlx::Error> {
    sqlx::query_as("SELECT jsonb_array_length(options)::bigint, LEAST(ends_at, COALESCE(closed_at, ends_at)) FROM nearhorizon_polls WHERE uri = $1")
        .bind(uri)
        .fetch_optional(conn)
        .await
}

/// The option of a vote value for `poll_uri`, when it names the poll and
/// an option below `options`.
fn vote_option(value: &Value, poll_uri: &str, options: i64) -> Option<i16> {
    if value.get("subject")?.get("uri")?.as_str()? != poll_uri {
        return None;
    }
    let option = value.get("option")?.as_i64()?;
    if !(0..options).contains(&option) {
        return None;
    }
    i16::try_from(option).ok()
}

/// Decide `voter`'s counted vote in `poll_uri` from their current vote row.
async fn settle(conn: &mut PgConnection, poll_uri: &str, voter: &str, options: i64, end: DateTime<Utc>, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let row: Option<(Vec<u8>, DateTime<Utc>)> = sqlx::query_as(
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
    let counted = match &row {
        // Seen after the end: the earlier counted vote, if any, stands.
        Some((_, seen)) if *seen >= end => return Ok(()),
        Some((value, seen)) => super::umbrae::json::block_to_json(value).and_then(|v| vote_option(&v, poll_uri, options)).map(|o| (o, *seen)),
        None if now >= end => return Ok(()),
        None => None,
    };
    match counted {
        Some((option, seen)) => {
            sqlx::query(
                "INSERT INTO private_umbrae_poll_votes (poll_uri, voter, option, counted_at) VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (poll_uri, voter) DO UPDATE SET option = EXCLUDED.option, counted_at = EXCLUDED.counted_at",
            )
            .bind(poll_uri)
            .bind(voter)
            .bind(option)
            .bind(seen)
            .execute(&mut *conn)
            .await?;
        }
        None => {
            sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE poll_uri = $1 AND voter = $2").bind(poll_uri).bind(voter).execute(&mut *conn).await?;
        }
    }
    Ok(())
}

/// Settle every vote in `poll_uri`: each voter with a vote row at its key
/// in their own only-me space, and each with a counted vote.
async fn settle_poll(conn: &mut PgConnection, poll_uri: &str, now: DateTime<Utc>) -> Result<(), sqlx::Error> {
    let Some((options, end)) = poll_end(conn, poll_uri).await? else { return Ok(()) };
    let voters: Vec<String> = sqlx::query_scalar(
        "SELECT r.repo FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE r.collection = $1 AND r.rkey = $2 AND s.authority = r.repo AND s.kind = 'only_me' \
         UNION SELECT voter FROM private_umbrae_poll_votes WHERE poll_uri = $3",
    )
    .bind(NSID_VOTE)
    .bind(vote_rkey(poll_uri))
    .bind(poll_uri)
    .fetch_all(&mut *conn)
    .await?;
    for voter in voters {
        settle(conn, poll_uri, &voter, options, end, now).await?;
    }
    Ok(())
}

/// Settle `voter`'s votes after their only-me space `space_id` was applied
/// (`None`: the space is gone): every known poll a vote row there names,
/// and every poll they have a counted vote in. Runs inside the apply's
/// transaction.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn observe_votes(conn: &mut PgConnection, voter: &str, space_id: Option<i64>) -> Result<(), sqlx::Error> {
    let mut polls: BTreeSet<String> = sqlx::query_scalar("SELECT poll_uri FROM private_umbrae_poll_votes WHERE voter = $1").bind(voter).fetch_all(&mut *conn).await?.into_iter().collect();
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
            settle(conn, &uri, voter, options, end, now).await?;
        }
    }
    Ok(())
}

/// Drop every counted vote of a purged account.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn purge_voter(conn: &mut PgConnection, voter: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM private_umbrae_poll_votes WHERE voter = $1").bind(voter).execute(conn).await?;
    Ok(())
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
    fetched_at: DateTime<Utc>,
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

pub(crate) async fn stored_polls(pool: &PgPool, uris: &[String]) -> Result<HashMap<String, StoredPoll>, sqlx::Error> {
    let rows: Vec<StoredPoll> = sqlx::query_as("SELECT uri, author_did, cid, question, options, ends_at, closed_at, fetched_at FROM nearhorizon_polls WHERE uri = ANY($1)")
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
}

/// The route, merged into the app by `serve`.
pub fn router(state: PollsState) -> Router {
    Router::new().route(&crate::admin::usage::path("polls", GET_POLLS), get(get_polls)).with_state(state)
}

/// The `uris` parameter: 1 to 25 poll URIs, once each, in order.
pub(crate) fn uris_of(p: &Params) -> Result<Vec<String>, XrpcError> {
    let all = p.all("uris");
    if all.is_empty() || all.len() > MAX_URIS {
        return Err(XrpcError::invalid(format!("Error: uris must have between 1 and {MAX_URIS} items")));
    }
    let mut out: Vec<String> = Vec::with_capacity(all.len());
    for uri in all {
        if poll_parts(&uri).is_none() {
            return Err(XrpcError::invalid(format!("Error: uris must be {NSID_POLL} record URIs")));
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
                // Not a poll by the spec: as if it did not exist.
                None => {
                    forget(pool, &uri).await?;
                    "invalid"
                }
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
/// `uris`; unknown ones left out.
pub(crate) async fn views(pool: &PgPool, uris: &[String], viewer: Option<&str>, hidden: &HashSet<String>, now: DateTime<Utc>) -> Result<Vec<Value>, sqlx::Error> {
    let held = stored_polls(pool, uris).await?;
    let counts: Vec<(String, i16, i64)> =
        sqlx::query_as("SELECT poll_uri, option, count(*) FROM private_umbrae_poll_votes WHERE poll_uri = ANY($1) GROUP BY poll_uri, option").bind(uris).fetch_all(pool).await?;
    let mut by_poll: HashMap<&str, HashMap<i16, i64>> = HashMap::new();
    for (uri, option, n) in &counts {
        by_poll.entry(uri.as_str()).or_default().insert(*option, *n);
    }
    let own: HashMap<String, i16> = match viewer {
        Some(did) => sqlx::query_as("SELECT poll_uri, option FROM private_umbrae_poll_votes WHERE voter = $1 AND poll_uri = ANY($2)").bind(did).bind(uris).fetch_all(pool).await?.into_iter().collect(),
        None => HashMap::new(),
    };
    let mut out = Vec::new();
    for uri in uris {
        let Some(poll) = held.get(uri) else { continue };
        if hidden.contains(uri) || hidden.contains(&poll.author_did) {
            continue;
        }
        let creator = viewer == Some(poll.author_did.as_str());
        let voted = own.get(uri).copied();
        let shown = creator || voted.is_some() || now >= poll.end();
        let tally = by_poll.get(uri.as_str());
        let texts: Vec<&str> = poll.options.as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
        let mut total = 0i64;
        let options: Vec<Value> = texts
            .iter()
            .enumerate()
            .map(|(i, text)| {
                let mut o = json!({"index": i, "text": text});
                if shown {
                    let n = i16::try_from(i).ok().and_then(|i| tally.and_then(|t| t.get(&i))).copied().unwrap_or(0);
                    total += n;
                    o["voteCount"] = json!(n);
                }
                o
            })
            .collect();
        let mut view = json!({"uri": uri, "cid": poll.cid, "options": options, "endsAt": poll.ends_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)});
        if let Some(q) = &poll.question {
            view["question"] = json!(q);
        }
        if let Some(c) = poll.closed_at {
            view["closedAt"] = json!(c.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
        if shown {
            view["totalVotes"] = json!(total);
        }
        if viewer.is_some() {
            let mut v = json!({"isCreator": creator});
            if let Some(o) = voted {
                v["votedOption"] = json!(o);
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
    let viewer = match authorization {
        Some(_) => Some(authenticate(&s.app, authorization, GET_POLLS).await?.did),
        None => None,
    };
    s.app.limits.charge(GET_POLLS, Family::Read, viewer.as_deref(), ip)?;
    let uris = uris_of(&Params::parse(q.as_deref()))?;
    let pool = s.app.hydrator.pool();
    let now = Utc::now();
    let held = stored_polls(pool, &uris).await?;
    let req = Requester::of(viewer.as_deref(), ip);
    refresh(pool, &s.source, &req, &uris, &held, now).await?;
    // A taken-down poll or author is left out.
    let mut subjects: Vec<String> = uris.clone();
    subjects.extend(uris.iter().filter_map(|u| poll_parts(u)).map(|(did, _)| did.to_string()));
    let snapshot = s.app.hydrator.refract_snapshot_now().await;
    let check = crate::refract::RefractCheck::default();
    let gates = crate::moderation::gate_many(pool, &subjects, crate::refract::RefractView { snapshot: &snapshot, check: &check }).await?;
    let hidden: HashSet<String> = gates.into_iter().filter(|(_, g)| g.is_hidden()).map(|(s, _)| s).collect();
    let polls = views(pool, &uris, viewer.as_deref(), &hidden, Utc::now()).await?;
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
        assert_eq!(good.options, ["yes", "no"]);
        assert!(good.question.is_none() && good.closed_at.is_none());
        assert!(check(&poll(&["one"])).is_none(), "one option");
        assert!(check(&poll(&["a", "b", "c", "d", "e"])).is_none(), "five options");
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
}
