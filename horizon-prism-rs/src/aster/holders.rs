//! Aster's moderators when a label service is set
//! (`moderation.label_service`): the service's holders of its Reveal
//! permission, read from `tools.cairn.team.getRevealHolders` on its own
//! origin, and `aster.moderators` is not used. Without a label service,
//! `aster.moderators` decides, as before.
//!
//! - Read every 5 minutes and when the service's label stream connects
//!   (at most once a minute), with Prism's service token (`aud` the
//!   service, `lxm` the method) and no `labeler` parameter.
//! - An answer is checked: `labeler` the service, each holder a DID, at
//!   most 1000, `updatedAt` a time, `twin` a DID when given. One that does
//!   not check, a refusal, a timeout or any other status keeps the copy.
//! - The copy is kept in `worker_state` (`aster_reveal_holders`), written
//!   when what it says changes and at least hourly, and loaded at the
//!   start; a copy of another service is deleted then.
//! - Until the first answer is kept nobody may reveal.

use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;

use crate::moderation::cairn::{Answer, Call, CallError};
use crate::moderation::label_service::LabelService;

/// The method.
pub const GET_REVEAL_HOLDERS: &str = "tools.cairn.team.getRevealHolders";
/// The `worker_state` key of the copy.
pub const KEY: &str = "aster_reveal_holders";
/// The most holders an answer may name.
pub const MAX_HOLDERS: usize = 1000;
const TIMEOUT: Duration = Duration::from_secs(10);
const CAP: usize = 256 * 1024;
/// `aster_reveal_holders_reads_total{outcome}`.
pub const METRIC_READS: &str = "aster_reveal_holders_reads_total";
/// `aster_reveal_holders`: how many the copy names.
pub const METRIC_HOLDERS: &str = "aster_reveal_holders";

/// How a read ended, as the copy keeps it.
pub mod outcome {
    pub const OK: &str = "ok";
    pub const INVALID: &str = "invalid";
    pub const REFUSED: &str = "refused";
    pub const NOT_SERVED: &str = "not_served";
    pub const FAILED: &str = "failed";
}

/// The copy of the label service's holders.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Kept {
    pub service: String,
    #[serde(default)]
    pub holders: Vec<String>,
    /// The service's kryphocron labeler, as its answer names it.
    #[serde(default)]
    pub twin: Option<String>,
    /// The answer's `updatedAt`, as given.
    #[serde(default)]
    pub updated_at: Option<String>,
    /// The last answer kept.
    #[serde(default)]
    pub fetched_at: Option<DateTime<Utc>>,
    /// The last read, whatever it got.
    #[serde(default)]
    pub checked_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub outcome: String,
    /// The first of the reads in a row that did not end `ok`.
    #[serde(default)]
    pub failing_since: Option<DateTime<Utc>>,
}

impl Kept {
    fn empty(service: &str) -> Self {
        Self {
            service: service.to_string(),
            holders: Vec::new(),
            twin: None,
            updated_at: None,
            fetched_at: None,
            checked_at: None,
            outcome: String::new(),
            failing_since: None,
        }
    }

    /// Whether an answer has been kept.
    #[must_use]
    pub fn read(&self) -> bool {
        self.fetched_at.is_some()
    }

    /// What the row says, less the read's times.
    fn same_as(&self, other: &Self) -> bool {
        (&self.holders, &self.twin, &self.updated_at, &self.outcome, self.fetched_at.is_some(), self.failing_since)
            == (&other.holders, &other.twin, &other.updated_at, &other.outcome, other.fetched_at.is_some(), other.failing_since)
    }
}

/// Who may reveal: the label service's holders when one is set, else the
/// accounts `aster.moderators` lists. Shared by the handlers, the admin
/// pages and the reader.
#[derive(Clone, Default)]
pub struct RevealHolders {
    service: Option<Arc<str>>,
    copy: Arc<RwLock<Option<Kept>>>,
    /// Umbrae labelers' lists, by each labeler group's local id: their
    /// holders reveal too.
    extra: Arc<RwLock<std::collections::BTreeMap<i64, Kept>>>,
}

impl std::fmt::Debug for RevealHolders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RevealHolders").field("service", &self.service).finish_non_exhaustive()
    }
}

impl RevealHolders {
    /// For `service` (the label service, when set), with `copy` kept.
    #[must_use]
    pub fn new(service: Option<&str>, copy: Option<Kept>) -> Self {
        Self { service: service.map(Arc::from), copy: Arc::new(RwLock::new(copy)), extra: Arc::default() }
    }

    /// The label service, when it decides.
    #[must_use]
    pub fn service(&self) -> Option<&str> {
        self.service.as_deref()
    }

    /// The copy, when one is kept.
    #[must_use]
    pub fn copy(&self) -> Option<Kept> {
        self.copy.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn set(&self, copy: Kept) {
        *self.copy.write().unwrap_or_else(PoisonError::into_inner) = Some(copy);
    }

    /// Whether `did` may reveal: with a label service, when its kept
    /// answer names `did` (nobody before the first); else when `listed`
    /// (`aster.moderators`) does; or when an Umbrae labeler's kept list
    /// names it.
    #[must_use]
    pub fn allows(&self, did: &str, listed: &[String]) -> bool {
        self.granted_by(did, listed).is_some()
    }

    /// Which list lets `did` reveal: `Some(None)` the label service's (or
    /// the settings'), `Some(Some(id))` the Umbrae labeler group `id`'s.
    #[must_use]
    pub fn granted_by(&self, did: &str, listed: &[String]) -> Option<Option<i64>> {
        let base = match &self.service {
            None => listed.iter().any(|d| d == did),
            Some(_) => self.copy.read().unwrap_or_else(PoisonError::into_inner).as_ref().is_some_and(|c| c.read() && c.holders.iter().any(|d| d == did)),
        };
        if base {
            return Some(None);
        }
        self.extra.read().unwrap_or_else(PoisonError::into_inner).iter().find(|(_, c)| c.read() && c.holders.iter().any(|d| d == did)).map(|(id, _)| Some(*id))
    }

    /// Keep (or, with `None`, drop) Umbrae labeler group `id`'s list.
    pub fn set_extra(&self, id: i64, copy: Option<Kept>) {
        let mut extra = self.extra.write().unwrap_or_else(PoisonError::into_inner);
        match copy {
            Some(c) => {
                extra.insert(id, c);
            }
            None => {
                extra.remove(&id);
            }
        }
    }

    /// Umbrae labeler group `id`'s kept list.
    #[must_use]
    pub fn extra(&self, id: i64) -> Option<Kept> {
        self.extra.read().unwrap_or_else(PoisonError::into_inner).get(&id).cloned()
    }

    /// The moderators now, in order: the holders, or `listed`.
    #[must_use]
    pub fn moderators(&self, listed: &[String]) -> Vec<String> {
        let mut out = match &self.service {
            None => listed.to_vec(),
            Some(_) => self.copy().filter(Kept::read).map(|c| c.holders).unwrap_or_default(),
        };
        for c in self.extra.read().unwrap_or_else(PoisonError::into_inner).values().filter(|c| c.read()) {
            for d in &c.holders {
                if !out.contains(d) {
                    out.push(d.clone());
                }
            }
        }
        out
    }
}

/// At the start: the copy of `service` loaded, any other deleted.
///
/// # Errors
///
/// Database errors.
pub async fn start(pool: &PgPool, service: Option<&str>) -> Result<RevealHolders, sqlx::Error> {
    let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(KEY).fetch_optional(pool).await?;
    let kept: Option<Kept> = v.and_then(|v| serde_json::from_value(v).ok());
    let copy = match (kept, service) {
        (Some(c), Some(s)) if c.service == s => Some(c),
        (None, _) => None,
        _ => {
            sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(KEY).execute(pool).await?;
            None
        }
    };
    if let Some(c) = &copy {
        metrics::gauge!(METRIC_HOLDERS).set(count(&c.holders));
    }
    Ok(RevealHolders::new(service, copy))
}

fn count(holders: &[String]) -> f64 {
    f64::from(u32::try_from(holders.len()).unwrap_or(u32::MAX))
}

async fn save(pool: &PgPool, copy: &Kept) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
    )
    .bind(KEY)
    .bind(sqlx::types::Json(copy))
    .execute(pool)
    .await?;
    Ok(())
}

/// One read's result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read {
    Answer { holders: Vec<String>, twin: Option<String>, updated_at: String },
    /// An answer that did not check, in words.
    Invalid(String),
    /// `401`: the service does not know this Prism as its Prism.
    Refused,
    /// `404` or `501`: the method is not served yet.
    NotServed,
    /// Anything else, in words.
    Failed(String),
}

impl Read {
    #[must_use]
    pub fn word(&self) -> &'static str {
        match self {
            Self::Answer { .. } => outcome::OK,
            Self::Invalid(_) => outcome::INVALID,
            Self::Refused => outcome::REFUSED,
            Self::NotServed => outcome::NOT_SERVED,
            Self::Failed(_) => outcome::FAILED,
        }
    }
}

fn is_did(s: &str) -> bool {
    proto_blue::syntax::Did::is_valid(s)
}

/// A `getRevealHolders` answer read for `service`.
#[must_use]
pub fn read_answer(answer: Result<Answer, CallError>, service: &str) -> Read {
    let a = match answer {
        Ok(a) => a,
        Err(e) => return Read::Failed(e.to_string()),
    };
    match a.status {
        200 => {}
        401 => return Read::Refused,
        404 | 501 => return Read::NotServed,
        s => return Read::Failed(format!("HTTP {s}")),
    }
    let Ok(v) = serde_json::from_slice::<Value>(&a.body) else {
        return Read::Invalid("not JSON".to_string());
    };
    if v.get("labeler").and_then(Value::as_str) != Some(service) {
        return Read::Invalid("it names another labeler".to_string());
    }
    let Some(list) = v.get("holders").and_then(Value::as_array) else {
        return Read::Invalid("no holders".to_string());
    };
    if list.len() > MAX_HOLDERS {
        return Read::Invalid(format!("over {MAX_HOLDERS} holders"));
    }
    let holders: Vec<String> = list.iter().filter_map(Value::as_str).filter(|d| is_did(d)).map(str::to_string).collect();
    if holders.len() != list.len() {
        return Read::Invalid("a holder is not a DID".to_string());
    }
    let Some(updated_at) = v.get("updatedAt").and_then(Value::as_str).filter(|t| DateTime::parse_from_rfc3339(t).is_ok()) else {
        return Read::Invalid("no updatedAt".to_string());
    };
    let twin = match v.get("twin") {
        None | Some(Value::Null) => None,
        Some(Value::String(t)) if is_did(t) => Some(t.clone()),
        Some(_) => return Read::Invalid("its twin is not a DID".to_string()),
    };
    Read::Answer { holders, twin, updated_at: updated_at.to_string() }
}

/// `before` after `read` at `now`.
#[must_use]
pub fn apply(before: Kept, read: &Read, now: DateTime<Utc>) -> Kept {
    let mut c = before;
    c.checked_at = Some(now);
    c.outcome = read.word().to_string();
    match read {
        Read::Answer { holders, twin, updated_at } => {
            // `updatedAt` changes only with the list; the list is compared
            // too, so a copy never keeps an older list under a time it
            // has seen.
            if c.updated_at.as_deref() != Some(updated_at.as_str()) || c.holders != *holders {
                c.holders.clone_from(holders);
                c.updated_at = Some(updated_at.clone());
            }
            c.twin.clone_from(twin);
            c.fetched_at = Some(now);
            c.failing_since = None;
        }
        _ => {
            c.failing_since = c.failing_since.or(Some(now));
        }
    }
    c
}

/// How often the reader reads.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub every: Duration,
    /// A connect reads only when the last read is at least this old.
    pub connect_gap: Duration,
    /// The copy is written at least this often while nothing changes.
    pub write_every: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self { every: Duration::from_secs(300), connect_gap: Duration::from_secs(60), write_every: Duration::from_secs(3600) }
    }
}

/// The reader.
pub struct Reader {
    pool: PgPool,
    holders: RevealHolders,
    service: Arc<LabelService>,
    timing: Timing,
    last: Option<Instant>,
    written: Option<Instant>,
    /// cairn's trusted verifier, read on the same poll (verification
    /// design §2.1) while `verification.enabled` is on.
    verification: Option<crate::verification::cairn::CairnVerifier>,
}

impl Reader {
    #[must_use]
    pub fn new(pool: PgPool, holders: RevealHolders, service: Arc<LabelService>) -> Self {
        Self { pool, holders, service, timing: Timing::default(), last: None, written: None, verification: None }
    }

    /// Read cairn's trusted verifier on every read too.
    #[must_use]
    pub fn with_verification(mut self, verification: Option<crate::verification::cairn::CairnVerifier>) -> Self {
        self.verification = verification;
        self
    }

    #[must_use]
    pub fn with_timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    /// The service's stream connected at `now`: read, unless the last
    /// read is under a minute old. Returns whether it read.
    pub async fn connected(&mut self, now: Instant) -> bool {
        if self.last.is_some_and(|t| now.saturating_duration_since(t) < self.timing.connect_gap) {
            return false;
        }
        self.read(now).await;
        true
    }

    /// Read once now and keep what it says.
    pub async fn read(&mut self, now: Instant) -> Kept {
        self.last = Some(now);
        let did = self.service.did.clone();
        let answer = match self.service.base().await {
            Ok((base, _)) => self.service.calls.call(Call::get(&self.service.key, &did, &base, GET_REVEAL_HOLDERS, &[], TIMEOUT, CAP)).await,
            Err(()) => Err(CallError::Failed("no usable endpoint".to_string())),
        };
        let read = read_answer(answer, &did);
        metrics::counter!(METRIC_READS, "outcome" => read.word()).increment(1);
        let before = self.holders.copy().filter(|c| c.service == did).unwrap_or_else(|| Kept::empty(&did));
        let after = apply(before.clone(), &read, Utc::now());
        if after.holders != before.holders || after.read() != before.read() {
            tracing::info!(event = "aster_reveal_holders_changed", service = %did, holders = after.holders.len(), "the label service's Reveal holders changed");
        }
        if let Read::Invalid(why) | Read::Failed(why) = &read {
            tracing::warn!(event = "aster_reveal_holders_read_failed", service = %did, outcome = read.word(), reason = %why, "reading the label service's Reveal holders failed; the copy is kept");
        }
        metrics::gauge!(METRIC_HOLDERS).set(count(&after.holders));
        let due = self.written.is_none_or(|t| now.saturating_duration_since(t) >= self.timing.write_every);
        if !after.same_as(&before) || due {
            match save(&self.pool, &after).await {
                Ok(()) => self.written = Some(now),
                Err(error) => tracing::warn!(event = "aster_reveal_holders_save_failed", %error, "keeping the Reveal holders failed; the copy in memory is used"),
            }
        }
        self.holders.set(after.clone());
        if let Some(v) = self.verification.as_ref().filter(|v| v.state.enabled()) {
            v.read(&self.service).await;
        }
        after
    }

    /// Read until aborted: at once, every 5 minutes, and when the service's
    /// stream connects.
    pub async fn run(mut self, mut connected: UnboundedReceiver<String>) {
        let did = self.service.did.clone();
        self.read(Instant::now()).await;
        let mut open = true;
        loop {
            let wake = self.last.unwrap_or_else(Instant::now) + self.timing.every;
            tokio::select! {
                got = connected.recv(), if open => match got {
                    Some(d) if d == did => {
                        self.connected(Instant::now()).await;
                    }
                    Some(_) => {}
                    None => open = false,
                },
                () = tokio::time::sleep_until(wake) => {
                    self.read(Instant::now()).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
