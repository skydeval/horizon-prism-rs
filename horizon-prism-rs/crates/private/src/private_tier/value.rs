//! The lossless current value of each stored kryphocron post: the record
//! exactly as its CID names it, kept beside the row's columns, which cannot
//! be put back together into it.
//!
//! - [`verify`] is the one check, at ingest and in the repair: the value
//!   re-typed to ATProto JSON, parsed strictly, encoded to DAG-CBOR and
//!   hashed. Only a value whose hash is the expected CID is kept, and what
//!   is kept is the parsed value rendered again, so the stored text is the
//!   value that was hashed.
//! - [`ValueRepairs`] fetches the value of each queued post from its
//!   author's PDS, whose answers are ATProto JSON, and keeps it when it
//!   hashes to the row's CID. A post a moderation service took down is
//!   never fetched or written.
//!
//! The value is stored uncompressed: no trained dictionary ever holds
//! kryphocron content.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use proto_blue::lex_data::Cid;
use proto_blue::lex_json::{LexParseOptions, json_to_lex_with, lex_to_json};
use serde_json::Value;
use sqlx::PgPool;

use crate::aggregations::ScopeState;
use crate::db::locks::uri_author;
use crate::firehose::backfill::{BackfillSource, ListedRecord, PrepareError};
use crate::firehose::classifier::NSID_POST_PRIVATE;
use crate::firehose::normalize::normalize_record;
use crate::firehose::writer::WriteSource;

/// The only `bytes` field of a kryphocron post.
const BYTES_FIELD: &str = "encodedContent";

/// Metric: values that did not hash to their op's CID at ingest, by
/// `source` (the write path).
pub(crate) const METRIC_MISMATCH: &str = "private_values_cid_mismatch_total";
/// Metric: repairs by `outcome`: `verified`, `superseded`, `gone`,
/// `failed`, `gave_up`, `skipped` (taken down).
pub(crate) const METRIC_REPAIRS: &str = "private_value_repairs_total";

/// The value of `json` as `cid` names it, as ATProto JSON text: `None`
/// unless it re-encodes to exactly that CID.
#[must_use]
pub(crate) fn verify(json: &Value, cid: &str) -> Option<String> {
    check(json, cid).ok()
}

/// [`verify`], with the CID the value hashed to when it is not `cid`
/// (`None` when it could not be hashed at all).
pub(crate) fn check(json: &Value, cid: &str) -> Result<String, Option<String>> {
    let lex = json_to_lex_with(&retype(json), LexParseOptions::strict()).map_err(|_| None)?;
    let computed = proto_blue::lex_cbor::cid_for_lex(&lex).map_err(|_| None)?;
    if cid.parse::<Cid>().ok().as_ref() != Some(&computed) {
        return Err(Some(computed.to_string()));
    }
    serde_json::to_string(&lex_to_json(&lex)).map_err(|_| None)
}

/// A record in either form as ATProto JSON: `encodedContent`'s hex as
/// `$bytes`, blob refs as `$link`; every other field as received. A value
/// already in ATProto JSON is unchanged.
fn retype(json: &Value) -> Value {
    let mut out = normalize_record(json);
    if let Some(Value::String(hex_text)) = out.get(BYTES_FIELD)
        && let Ok(bytes) = hex::decode(hex_text)
    {
        let encoded = base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes);
        out[BYTES_FIELD] = serde_json::json!({ "$bytes": encoded });
    }
    out
}

/// The `source` label of [`METRIC_MISMATCH`].
#[must_use]
pub(crate) fn source_label(source: WriteSource) -> &'static str {
    match source {
        WriteSource::Firehose => "firehose",
        WriteSource::IndexRequest => "index_request",
        WriteSource::Backfill => "backfill",
        WriteSource::CatchUp => "catch_up",
        WriteSource::Takedown => "takedown",
        WriteSource::Crawl => "crawl",
    }
}

/// A verified value as stored: no dictionary.
#[must_use]
pub(crate) fn stored(text: &str) -> Option<Vec<u8>> {
    crate::db::ids::encode_record(text, None).ok()
}

/// The ingest mismatches of the last day, newest last, at most
/// [`MISMATCHES_KEPT`]: what the Storage page counts. Since this start only.
static MISMATCHES: Mutex<VecDeque<DateTime<Utc>>> = Mutex::new(VecDeque::new());
const MISMATCHES_KEPT: usize = 100_000;

/// Note one ingest mismatch now.
pub(crate) fn note_mismatch() {
    let now = Utc::now();
    let Ok(mut m) = MISMATCHES.lock() else { return };
    m.push_back(now);
    while m.len() > MISMATCHES_KEPT || m.front().is_some_and(|t| now - *t > TimeDelta::hours(24)) {
        m.pop_front();
    }
}

/// Ingest mismatches in the last 24 hours, since this start.
#[must_use]
pub(crate) fn mismatches_last_day() -> usize {
    let since = Utc::now() - TimeDelta::hours(24);
    MISMATCHES.lock().map_or(0, |m| m.iter().filter(|t| **t > since).count())
}

/// How often the worker looks for due repairs.
pub const POLL: Duration = Duration::from_secs(10);
/// Rows taken per pass.
pub const BATCH: i64 = 64;
/// Authors fetched at once: at most this many PDS calls in flight.
pub const IN_FLIGHT: usize = 4;
/// Up to this many rows of one author are fetched one by one; more, by one
/// listing of the author's posts.
pub const GET_MAX: usize = 5;
/// Attempts before a repair is given up.
pub const MAX_ATTEMPTS: i32 = 8;
/// The longest wait between attempts, in minutes.
const MAX_BACKOFF_MINUTES: i32 = 360;

/// One queued repair.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Due {
    uri: String,
    cid: String,
    attempts: i32,
}

/// How one fetch ended.
enum Fetched {
    Record(ListedRecord),
    NotFound,
    Failed(String),
}

/// The value repair worker: one task, at most [`IN_FLIGHT`] fetches at
/// once, through the source's PDS client and its budget.
#[derive(Clone)]
pub struct ValueRepairs {
    pool: PgPool,
    scope: ScopeState,
    source: Arc<dyn BackfillSource>,
}

impl ValueRepairs {
    #[must_use]
    pub fn new(pool: PgPool, scope: ScopeState, source: Arc<dyn BackfillSource>) -> Self {
        Self { pool, scope, source }
    }

    /// Run the worker until the process ends.
    #[must_use]
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                match self.pass().await {
                    // A full batch: there may be more due now.
                    Ok(n) if n >= usize::try_from(BATCH).unwrap_or(usize::MAX) => continue,
                    Ok(_) => {}
                    Err(error) => tracing::warn!(event = "private_value_repair_pass_failed", %error, "a private value repair pass failed"),
                }
                tokio::time::sleep(POLL).await;
            }
        })
    }

    /// One pass: up to [`BATCH`] due rows, grouped by author. Returns the
    /// rows taken.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn pass(&self) -> Result<usize, sqlx::Error> {
        let due: Vec<Due> = sqlx::query_as(
            "SELECT uri, cid, attempts FROM private_value_repairs WHERE gave_up_at IS NULL AND not_before <= now() \
             ORDER BY not_before LIMIT $1",
        )
        .bind(BATCH)
        .fetch_all(&self.pool)
        .await?;
        let taken = due.len();
        let takedowns = self.scope.takedowns();
        let mut by_author: BTreeMap<String, Vec<Due>> = BTreeMap::new();
        for row in due {
            if takedowns.refuses(&row.uri) {
                self.skip(&row).await?;
                continue;
            }
            match uri_author(&row.uri) {
                Some(did) => by_author.entry(did.to_string()).or_default().push(row),
                None => self.give_up(&row, "not an at-uri with an account", "gone").await?,
            }
        }
        let results: Vec<Result<(), sqlx::Error>> =
            futures::stream::iter(by_author).map(|(did, rows)| async move { self.author(&did, &rows).await }).buffer_unordered(IN_FLIGHT).collect().await;
        results.into_iter().collect::<Result<(), _>>()?;
        Ok(taken)
    }

    /// Repair one author's rows.
    async fn author(&self, did: &str, rows: &[Due]) -> Result<(), sqlx::Error> {
        let pds = match self.source.prepare(did).await {
            Ok(pds) => pds,
            Err(PrepareError::Negative { reason, .. }) => {
                for row in rows {
                    self.give_up(row, &reason, "gone").await?;
                }
                return Ok(());
            }
            Err(PrepareError::Failed(error)) => {
                for row in rows {
                    self.failed(row, &error).await?;
                }
                return Ok(());
            }
        };
        if rows.len() <= GET_MAX {
            for row in rows {
                let rkey = row.uri.rsplit('/').next().unwrap_or_default();
                let fetched = match self.source.get_record(&pds, did, NSID_POST_PRIVATE, rkey).await {
                    Ok(Some(record)) => Fetched::Record(record),
                    Ok(None) => Fetched::NotFound,
                    Err(error) => Fetched::Failed(error),
                };
                self.settle(row, fetched).await?;
            }
            return Ok(());
        }
        // One listing of the author's posts, to the end or until every row
        // is found.
        let mut wanted: HashMap<&str, Option<ListedRecord>> = rows.iter().map(|r| (r.uri.as_str(), None)).collect();
        let mut cursor: Option<String> = None;
        let listed = loop {
            match self.source.list_records(&pds, did, NSID_POST_PRIVATE, cursor.as_deref()).await {
                Ok(page) => {
                    for record in page.records {
                        if let Some(slot) = wanted.get_mut(record.uri.as_str()) {
                            *slot = Some(record);
                        }
                    }
                    if wanted.values().all(Option::is_some) || page.cursor.is_none() || page.cursor == cursor {
                        break Ok(());
                    }
                    cursor = page.cursor;
                }
                Err(error) => break Err(error),
            }
        };
        for row in rows {
            let fetched = match (&listed, wanted.remove(row.uri.as_str()).flatten()) {
                (_, Some(record)) => Fetched::Record(record),
                (Ok(()), None) => Fetched::NotFound,
                (Err(error), None) => Fetched::Failed(error.clone()),
            };
            self.settle(row, fetched).await?;
        }
        Ok(())
    }

    /// What one fetch means for its row: a value that hashes to the row's
    /// CID is kept, whatever CID the PDS claims; one that does not, under
    /// another claimed CID, is a version the PDS no longer has.
    async fn settle(&self, row: &Due, fetched: Fetched) -> Result<(), sqlx::Error> {
        match fetched {
            Fetched::Record(record) => match verify(&record.value, &row.cid) {
                Some(text) => self.write(row, &text).await,
                None if record.cid != row.cid => self.give_up(row, "superseded", "superseded").await,
                None => self.failed(row, "the PDS's value does not hash to its CID").await,
            },
            Fetched::NotFound => self.give_up(row, "RecordNotFound", "gone").await,
            Fetched::Failed(error) => self.failed(row, &error).await,
        }
    }

    /// Keep a verified value, unless its post is taken down now: an update
    /// of the row at the CID the value hashed to, which never adds a row.
    async fn write(&self, row: &Due, text: &str) -> Result<(), sqlx::Error> {
        if self.scope.takedowns().refuses(&row.uri) {
            return self.skip(row).await;
        }
        let Some(value) = stored(text) else {
            return self.failed(row, "the value could not be stored").await;
        };
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE private_posts SET record = $3, record_ok = true WHERE uri = $1 AND cid = $2 AND NOT record_ok")
            .bind(&row.uri)
            .bind(&row.cid)
            .bind(&value)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM private_value_repairs WHERE uri = $1 AND cid = $2")
            .bind(&row.uri)
            .bind(&row.cid)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        metrics::counter!(METRIC_REPAIRS, "outcome" => "verified").increment(1);
        Ok(())
    }

    /// Leave a taken-down post's row a minute, fetching nothing: its removal
    /// takes the row with it.
    async fn skip(&self, row: &Due) -> Result<(), sqlx::Error> {
        metrics::counter!(METRIC_REPAIRS, "outcome" => "skipped").increment(1);
        sqlx::query("UPDATE private_value_repairs SET not_before = now() + interval '1 minute' WHERE uri = $1 AND cid = $2")
            .bind(&row.uri)
            .bind(&row.cid)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Try again later, from 1 minute doubling to 6 hours; given up after
    /// [`MAX_ATTEMPTS`].
    async fn failed(&self, row: &Due, error: &str) -> Result<(), sqlx::Error> {
        if row.attempts + 1 >= MAX_ATTEMPTS {
            return self.give_up(row, error, "gave_up").await;
        }
        metrics::counter!(METRIC_REPAIRS, "outcome" => "failed").increment(1);
        tracing::debug!(event = "private_value_repair_failed", uri = row.uri, error, "a private value repair failed; retried later");
        sqlx::query(
            "UPDATE private_value_repairs SET attempts = attempts + 1, last_error = $3, \
               not_before = now() + make_interval(mins => LEAST($4, 1 << LEAST(attempts, 16))) \
             WHERE uri = $1 AND cid = $2",
        )
        .bind(&row.uri)
        .bind(&row.cid)
        .bind(error)
        .bind(MAX_BACKOFF_MINUTES)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Stop trying: the value of this version is never served.
    async fn give_up(&self, row: &Due, error: &str, outcome: &'static str) -> Result<(), sqlx::Error> {
        metrics::counter!(METRIC_REPAIRS, "outcome" => outcome).increment(1);
        tracing::info!(event = "private_value_repair_gave_up", uri = row.uri, error, "a private value repair was given up");
        sqlx::query("UPDATE private_value_repairs SET attempts = attempts + 1, last_error = $3, gave_up_at = now() WHERE uri = $1 AND cid = $2")
            .bind(&row.uri)
            .bind(&row.cid)
            .bind(error)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn cid_of(value: &Value) -> String {
        let lex = json_to_lex_with(value, LexParseOptions::strict()).expect("lex");
        proto_blue::lex_cbor::cid_for_lex(&lex).expect("cid").to_string()
    }

    fn pds_form() -> Value {
        json!({
            "$type": NSID_POST_PRIVATE,
            "encodedContent": {"$bytes": "AP8Q"},
            "encodedContentCodec": "test/1",
            "audienceList": "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.policy.audience/3kaud",
            "createdAt": "2026-09-26T12:00:00.000Z",
            "embed": {"$type": "tools.kryphocron.feed.postPublic#embedImage", "image": {
                "$type": "blob", "ref": {"$link": "bafkreidvmwdqkhkp2hubvkuatokbhnxyuu4fwqdxyhrkpzppl3ayxjzbka"}, "mimeType": "image/png", "size": 3}},
        })
    }

    /// The firehose's form (hex bytes, bare links) and the PDS's both verify,
    /// and the text kept is the PDS's form, which hashes to the CID.
    #[test]
    fn both_forms_verify_to_the_same_text() {
        let pds = pds_form();
        let cid = cid_of(&pds);
        let mut firehose = pds.clone();
        firehose["encodedContent"] = json!("00ff10");
        firehose["embed"]["image"]["ref"] = json!("bafkreidvmwdqkhkp2hubvkuatokbhnxyuu4fwqdxyhrkpzppl3ayxjzbka");
        let a = verify(&firehose, &cid).expect("firehose form");
        let b = verify(&pds, &cid).expect("pds form");
        assert_eq!(a, b);
        let text: Value = serde_json::from_str(&a).expect("json");
        assert_eq!(cid_of(&text), cid);
        assert_eq!(text["encodedContent"], json!({"$bytes": "AP8Q"}));
        let kept = stored(&a).expect("stored");
        assert_eq!(kept[0], 0, "no dictionary");
    }

    /// An unknown bytes field in hex cannot be told from a string; a
    /// `__proto__` key, a fractional number and a malformed `$bytes` are
    /// refused; another CID is a mismatch with the CID it hashed to.
    #[test]
    fn what_does_not_verify() {
        let mut pds = pds_form();
        pds["extra"] = json!({"$bytes": "AP8Q"});
        let cid = cid_of(&pds);
        let mut firehose = pds.clone();
        firehose["extra"] = json!("00ff10");
        assert_eq!(verify(&firehose, &cid), None);
        let other = cid_of(&pds_form());
        assert_eq!(check(&pds, &other), Err(Some(cid.clone())));
        assert_eq!(verify(&pds, "not a cid"), None);
        for (key, bad) in [("__proto__", json!("x")), ("ratio", json!(1.5)), ("blob", json!({"$bytes": "!!"}))] {
            let mut v = pds_form();
            v[key] = bad;
            assert_eq!(check(&v, &cid), Err(None), "{key}");
        }
        // A whole number written `1.0` hashes as the integer 1, and the text
        // kept says 1.
        let mut whole = pds_form();
        whole["n"] = json!(1);
        let cid = cid_of(&whole);
        whole["n"] = json!(1.0);
        let text = verify(&whole, &cid).expect("verifies");
        assert!(text.contains("\"n\":1") && !text.contains("1.0"), "{text}");
    }
}
