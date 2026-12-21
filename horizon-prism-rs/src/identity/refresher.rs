//! The identity refresher (design-v2 §5.6).
//!
//! It consumes `identity_refresh` rows written by the firehose worker for
//! identity, account, handle and tombstone events, `identity.refresher_concurrency`
//! at a time (default 4). Its outbound calls go through `net`; the firehose
//! loop never waits on it.
//!
//! **The queue's bound.** `identity_refresh` holds at most
//! `identity.refresher_queue_max` rows, give or take one claim's worth: each
//! batch first drops the excess, taking only rows whose reasons are handle
//! or identity alone, of accounts that are neither members nor in S. Rows
//! with an account or tombstone reason are never dropped, so a deletion or
//! a status change always reaches the account.
//!
//! Per DID, in order:
//! 1. **Always:** re-resolve the DID document bypassing the cache, then update
//!    `did_cache` and `actors.pds_endpoint`. A PLC tombstone (404 `DID not
//!    available`, or 410) means `deleted` immediately; the refresher reads
//!    plc.directory only, never a mirror. did:web 404/410 records a
//!    suspicion that becomes `deleted`
//!    only if unchanged 24 h later.
//! 2. **`identity`, `handle`:** verify the handle bidirectionally.
//! 3. **`account`, `tombstone`:** `getRepoStatus` on the just-resolved PDS.
//!    `RepoNotFound`/404 records a suspicion against that endpoint; the DID
//!    becomes `deleted` only when a later check names the same endpoint, it
//!    still answers `RepoNotFound`, and 24 h have passed.
//!
//! 4. **The account is back:** when the status check finds the repo active,
//!    or an `identity` event comes with no status check, the DID's sync jobs
//!    that ended `unavailable` are queued again (actionable-warnings design
//!    §3.3).
//!
//! A transition to `deleted` calls [`AccountLifecycle::account_deleted`], which
//! runs the §6.11.7 `account_deleted` purge. Failures retry with backoff
//! (30 s, 2 m, 10 m, 1 h) up to 8 attempts.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use serde::Deserialize;
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::resolver::{DidTarget, IdentityResolver, extract_info, parse_did};
use super::{IdentityError, ResolveIntent};
use crate::net::{BodyCap, RequestOptions};

/// `identity_refresh.reasons` bits (§4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshReason;

impl RefreshReason {
    pub const IDENTITY: i16 = 1;
    pub const ACCOUNT: i16 = 2;
    pub const HANDLE: i16 = 4;
    pub const TOMBSTONE: i16 = 8;
    pub const STALE: i16 = 16;
}

/// Concurrent refreshes by default (`identity.refresher_concurrency`).
pub const CONCURRENCY: usize = 4;
/// The queue's bound by default (`identity.refresher_queue_max`).
pub const QUEUE_MAX: u64 = 100_000;
/// Attempts before a row is dropped (§5.6).
pub const MAX_ATTEMPTS: i32 = 8;
/// Deletion suspicion window (§5.6).
pub const SUSPICION_WINDOW: TimeDelta = TimeDelta::hours(24);
/// Re-check interval while a suspicion is open (§5.6).
pub const SUSPICION_RECHECK: Duration = Duration::from_secs(3600);
/// A claimed row is hidden from other claims for this long.
pub const CLAIM_LEASE: Duration = Duration::from_secs(600);
/// Poll interval when the queue is idle.
pub const IDLE_POLL: Duration = Duration::from_secs(5);
/// Rows claimed per poll.
pub const CLAIM_BATCH: i64 = 32;
/// `deletion_suspect_pds` marker for did:web documents (§5.6).
pub const DID_WEB_SUSPECT: &str = "did:web";

/// Metric: waiting handle and identity checks dropped because the queue was
/// over its bound.
pub const METRIC_DROPPED: &str = "identity_refresher_dropped_total";
/// Metric: refresh outcomes, labelled by outcome.
pub const METRIC_OUTCOMES: &str = "identity_refresh_total";
/// Metric: applied `actors.account_status` changes, labelled by the new
/// status.
pub const METRIC_STATUS_CHANGES: &str = "account_status_changes_total";
/// Metric: sync jobs queued again because their account came back
/// (actionable-warnings design §3.3).
pub const METRIC_REQUEUED_ON_RETURN: &str = "backfill_requeued_on_return_total";

/// Retry delay after the `attempt`-th consecutive failure (1-based): 30 s,
/// 2 m, 10 m, then 1 h.
#[must_use]
pub fn backoff(attempt: i32) -> Duration {
    match attempt {
        i32::MIN..=1 => Duration::from_secs(30),
        2 => Duration::from_secs(120),
        3 => Duration::from_secs(600),
        _ => Duration::from_secs(3600),
    }
}

/// The result of a deletion-suspicion check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Suspicion {
    /// The same source still reports the DID missing after the window.
    Deleted,
    /// Suspected since the given time; re-check later.
    Open { since: DateTime<Utc> },
}

/// Advance a suspicion. `source` is the endpoint that answered "missing"
/// (the PDS endpoint, or [`DID_WEB_SUSPECT`]). A different source than the
/// recorded one restarts the window: an account that moved is never purged.
#[must_use]
pub fn advance_suspicion(
    prev_source: Option<&str>,
    prev_since: Option<DateTime<Utc>>,
    source: &str,
    now: DateTime<Utc>,
) -> Suspicion {
    match (prev_source, prev_since) {
        (Some(p), Some(since)) if p == source => {
            if now - since >= SUSPICION_WINDOW {
                Suspicion::Deleted
            } else {
                Suspicion::Open { since }
            }
        }
        _ => Suspicion::Open { since: now },
    }
}

/// `com.atproto.sync.getRepoStatus` output.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RepoStatus {
    pub active: bool,
    #[serde(default)]
    pub status: Option<String>,
}

/// `actors.account_status` from a `getRepoStatus` answer. An inactive repo
/// with no status is recorded as `deactivated`.
#[must_use]
pub fn account_status(status: &RepoStatus) -> String {
    if status.active {
        "active".to_string()
    } else {
        status
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(|| "deactivated".to_string(), str::to_ascii_lowercase)
    }
}

/// XRPC error body.
#[derive(Debug, Deserialize)]
struct XrpcError {
    #[serde(default)]
    error: Option<String>,
}

/// True for the answers §5.6 treats as "repo not found".
#[must_use]
pub fn is_repo_not_found(status: u16, body: &[u8]) -> bool {
    status == 404
        || (status == 400
            && serde_json::from_slice::<XrpcError>(body)
                .ok()
                .and_then(|e| e.error)
                .is_some_and(|e| e == "RepoNotFound"))
}

/// What one status read says about an account, by the refresher's rule
/// (shared with Umbrae, which keeps no `actors` row for the DIDs it reads).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatusRead {
    /// `getRepoStatus` answered: the `actors.account_status` word.
    Status(String),
    /// Deleted now: a PLC tombstone, or a suspicion confirmed 24 h apart.
    Deleted(&'static str),
    /// A deletion suspected since `since` against `source` (a PDS
    /// endpoint, or [`DID_WEB_SUSPECT`]); look again later.
    Suspect { since: DateTime<Utc>, source: String },
    /// No answer to act on.
    Failure,
}

/// A failed resolution of `did` read by the refresher's rule: a PLC
/// tombstone is a deletion at once; a did:web 404/410 a suspicion against
/// [`DID_WEB_SUSPECT`]; anything else no answer.
#[must_use]
pub fn classify_resolution(target: &DidTarget, error: &IdentityError, prev_source: Option<&str>, prev_since: Option<DateTime<Utc>>, now: DateTime<Utc>) -> StatusRead {
    match error {
        IdentityError::Tombstoned(_) if *target == DidTarget::Plc => StatusRead::Deleted("plc_tombstone"),
        IdentityError::NotFound(_) | IdentityError::Gone(_) if matches!(target, DidTarget::Web { .. }) => {
            match advance_suspicion(prev_source, prev_since, DID_WEB_SUSPECT, now) {
                Suspicion::Deleted => StatusRead::Deleted("did_web_missing_24h"),
                Suspicion::Open { since } => StatusRead::Suspect { since, source: DID_WEB_SUSPECT.to_string() },
            }
        }
        _ => StatusRead::Failure,
    }
}

/// A `getRepoStatus` answer from `endpoint` read by the refresher's rule:
/// a 2xx is the status (`deleted` included); a `RepoNotFound`/404 a
/// suspicion against the endpoint; anything else no answer.
#[must_use]
pub fn classify_repo_status(status: u16, body: &[u8], endpoint: &str, prev_source: Option<&str>, prev_since: Option<DateTime<Utc>>, now: DateTime<Utc>) -> StatusRead {
    if (200..300).contains(&status) {
        return match serde_json::from_slice::<RepoStatus>(body) {
            Ok(repo) => StatusRead::Status(account_status(&repo)),
            Err(_) => StatusRead::Failure,
        };
    }
    if is_repo_not_found(status, body) {
        return match advance_suspicion(prev_source, prev_since, endpoint, now) {
            Suspicion::Deleted => StatusRead::Deleted("repo_not_found_24h"),
            Suspicion::Open { since } => StatusRead::Suspect { since, source: endpoint.to_string() },
        };
    }
    StatusRead::Failure
}

/// Hook run when a DID transitions to `deleted`: the §6.11.7 `account_deleted`
/// purge of every row authored by the DID, in every table. It must be
/// idempotent; a failure is retried with the refresh's backoff.
#[async_trait]
pub trait AccountLifecycle: Send + Sync {
    async fn account_deleted(&self, did: &str) -> Result<(), String>;
}

/// What happened to one claimed row.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Done,
    /// Keep the row and look again after the delay (open suspicion).
    Recheck(Duration),
    Deleted,
}

#[derive(sqlx::FromRow)]
struct Claimed {
    did: String,
    reasons: i16,
    attempts: i32,
}

#[derive(sqlx::FromRow)]
struct ActorState {
    deletion_suspect_at: Option<DateTime<Utc>>,
    deletion_suspect_pds: Option<String>,
}

/// The refresher task.
#[derive(Clone)]
pub struct IdentityRefresher {
    pool: PgPool,
    resolver: IdentityResolver,
    lifecycle: Arc<dyn AccountLifecycle>,
    concurrency: usize,
    queue_max: u64,
}

fn secs(d: Duration) -> f64 {
    d.as_secs_f64()
}

impl IdentityRefresher {
    /// The refresher. Identity refresh is internal work: its fetches go
    /// through the internal intent, whatever `resolver` was built with
    /// (design-v4 §11 G-9).
    #[must_use]
    pub fn new(pool: PgPool, resolver: IdentityResolver, lifecycle: Arc<dyn AccountLifecycle>) -> Self {
        Self {
            pool,
            // The PLC directory only: deletion is decided by its answer
            // (lodestar-reads design §2.2).
            resolver: resolver.with_intent(crate::net::Intent::Internal).directory_only(),
            lifecycle,
            concurrency: CONCURRENCY,
            queue_max: QUEUE_MAX,
        }
    }

    /// With `identity.refresher_concurrency` and `identity.refresher_queue_max`.
    #[must_use]
    pub fn with_bounds(mut self, concurrency: u32, queue_max: u64) -> Self {
        self.concurrency = usize::try_from(concurrency.max(1)).unwrap_or(CONCURRENCY);
        self.queue_max = queue_max.max(1);
        self
    }

    /// Bring the queue back to its bound: drop the excess from the rows that
    /// carry only a handle or identity reason, of accounts that are neither
    /// members nor in S, latest due first. Rows with an account or
    /// tombstone reason are never dropped. Returns how many were dropped.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn trim(&self) -> Result<u64, sqlx::Error> {
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM identity_refresh").fetch_one(&self.pool).await?;
        let excess = u64::try_from(rows).unwrap_or(0).saturating_sub(self.queue_max);
        if excess == 0 {
            return Ok(0);
        }
        let dropped = sqlx::query(
            "DELETE FROM identity_refresh r WHERE r.did IN ( \
               SELECT q.did FROM identity_refresh q \
               WHERE q.reasons & $2 = 0 \
                 AND NOT EXISTS (SELECT 1 FROM members m WHERE m.did = q.did) \
                 AND NOT EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = q.did) \
               ORDER BY q.not_before DESC LIMIT $1 FOR UPDATE SKIP LOCKED) \
             AND r.reasons & $2 = 0",
        )
        .bind(i64::try_from(excess).unwrap_or(i64::MAX))
        .bind(RefreshReason::ACCOUNT | RefreshReason::TOMBSTONE)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if dropped > 0 {
            metrics::counter!(METRIC_DROPPED).increment(dropped);
            tracing::warn!(event = "identity_refresh_dropped", dropped, rows, max = self.queue_max, "the identity refresher's queue was over its bound; waiting handle checks were dropped");
        }
        Ok(dropped)
    }

    /// Spawn the worker loop. Abort the handle to stop it.
    #[must_use]
    pub fn spawn(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                let processed = match self.run_batch().await {
                    Ok(n) => n,
                    Err(error) => {
                        tracing::warn!(event = "identity_refresh_claim_failed", %error, "claiming identity_refresh rows failed");
                        0
                    }
                };
                if processed < usize::try_from(CLAIM_BATCH).unwrap_or(usize::MAX) {
                    tokio::time::sleep(IDLE_POLL).await;
                }
            }
        })
    }

    /// Bring the queue to its bound, then claim due rows and process them,
    /// `identity.refresher_concurrency` at a time.
    ///
    /// # Errors
    ///
    /// Only claim failures; per-row failures are recorded on the row.
    pub async fn run_batch(&self) -> Result<usize, sqlx::Error> {
        if let Err(error) = self.trim().await {
            tracing::warn!(event = "identity_refresh_trim_failed", %error, "bringing the identity refresher's queue to its bound failed");
        }
        let claimed = sqlx::query_as::<_, Claimed>(
            "UPDATE identity_refresh r SET not_before = now() + make_interval(secs => $2) \
             FROM (SELECT did FROM identity_refresh WHERE not_before <= now() \
                   ORDER BY not_before LIMIT $1 FOR UPDATE SKIP LOCKED) due \
             WHERE r.did = due.did \
             RETURNING r.did, r.reasons, r.attempts",
        )
        .bind(CLAIM_BATCH)
        .bind(secs(CLAIM_LEASE))
        .fetch_all(&self.pool)
        .await?;
        let n = claimed.len();
        futures::stream::iter(claimed)
            .for_each_concurrent(self.concurrency, |row| async move { self.handle(row).await })
            .await;
        Ok(n)
    }

    async fn handle(&self, row: Claimed) {
        let result = self.process(&row.did, row.reasons).await;
        let settle = match result {
            Ok(Outcome::Done) => {
                metrics::counter!(METRIC_OUTCOMES, "outcome" => "done").increment(1);
                self.finish(&row.did, row.reasons).await
            }
            Ok(Outcome::Deleted) => {
                metrics::counter!(METRIC_OUTCOMES, "outcome" => "deleted").increment(1);
                self.finish(&row.did, row.reasons).await
            }
            Ok(Outcome::Recheck(delay)) => {
                metrics::counter!(METRIC_OUTCOMES, "outcome" => "recheck").increment(1);
                self.reschedule(&row.did, delay, 0, true).await
            }
            // A host ban is a settled answer: the row is finished and the
            // account's status left as it was; never a deletion suspicion.
            Err(IdentityError::Net(crate::net::NetError::HostBanned { .. })) => {
                metrics::counter!(METRIC_OUTCOMES, "outcome" => "host_banned").increment(1);
                self.finish(&row.did, row.reasons).await
            }
            Err(error) => {
                let attempt = row.attempts.saturating_add(1);
                if attempt >= MAX_ATTEMPTS {
                    metrics::counter!(METRIC_OUTCOMES, "outcome" => "gave_up").increment(1);
                    tracing::warn!(event = "identity_refresh_gave_up", did = %row.did, attempt, %error, "identity refresh failed too often; dropping");
                    self.drop_row(&row.did).await
                } else {
                    metrics::counter!(METRIC_OUTCOMES, "outcome" => "retry").increment(1);
                    tracing::debug!(event = "identity_refresh_retry", did = %row.did, attempt, %error, "identity refresh failed; retrying");
                    self.reschedule(&row.did, backoff(attempt), attempt, false).await
                }
            }
        };
        if let Err(error) = settle {
            tracing::warn!(event = "identity_refresh_settle_failed", did = %row.did, %error, "could not update identity_refresh; the lease expires and the row is retried");
        }
    }

    /// Delete the row if no reason bit arrived while it was processed;
    /// otherwise make it due again so the new bits are handled.
    async fn finish(&self, did: &str, reasons: i16) -> Result<(), sqlx::Error> {
        let deleted = sqlx::query("DELETE FROM identity_refresh WHERE did = $1 AND reasons = $2")
            .bind(did)
            .bind(reasons)
            .execute(&self.pool)
            .await?
            .rows_affected();
        if deleted == 0 {
            sqlx::query("UPDATE identity_refresh SET not_before = now(), attempts = 0 WHERE did = $1")
                .bind(did)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// Put the row back for later. `settled`: the check ran to an answer (a
    /// recheck), so `settled_at` says so; a retry after an error leaves it
    /// (system-accounts amendment 1 R3-1).
    async fn reschedule(&self, did: &str, delay: Duration, attempts: i32, settled: bool) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE identity_refresh SET not_before = now() + make_interval(secs => $2), attempts = $3, \
             settled_at = CASE WHEN $4 THEN now() ELSE settled_at END WHERE did = $1",
        )
        .bind(did)
        .bind(secs(delay))
        .bind(attempts)
        .bind(settled)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn drop_row(&self, did: &str) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM identity_refresh WHERE did = $1")
            .bind(did)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn actor_state(&self, did: &str) -> Result<Option<ActorState>, sqlx::Error> {
        sqlx::query_as::<_, ActorState>(
            "SELECT deletion_suspect_at, deletion_suspect_pds FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)",
        )
        .bind(did)
        .fetch_optional(&self.pool)
        .await
    }

    async fn process(&self, did: &str, reasons: i16) -> Result<Outcome, IdentityError> {
        let target = parse_did(did)?;
        // Refract (refract design §4.4): an event for a DID with a Refract
        // row makes it due now. A DID whose only tie is a candidate or
        // rejected row gets nothing else: no `actors` row is written for it
        // (D-2).
        if crate::refract::make_due_on_event(&self.pool, did).await? {
            return Ok(Outcome::Done);
        }
        let prev = self.actor_state(did).await?;
        let prev_source = prev.as_ref().and_then(|p| p.deletion_suspect_pds.as_deref());
        let prev_since = prev.as_ref().and_then(|p| p.deletion_suspect_at);
        let now = Utc::now();

        // 1. Always: re-resolve, bypassing the cache. The refresher only sees
        //    DIDs already tracked (in scope, members, or with an actors row),
        //    so the document is persisted.
        let fetched = match self.resolver.refresh_now(did, ResolveIntent::AdmittedAuthor).await {
            Ok(f) => f,
            Err(error) => {
                return match classify_resolution(&target, &error, prev_source, prev_since, now) {
                    StatusRead::Deleted(cause) => self.mark_deleted(did, cause).await,
                    StatusRead::Suspect { since, source } => {
                        self.set_suspicion(did, since, &source).await?;
                        Ok(Outcome::Recheck(SUSPICION_RECHECK))
                    }
                    StatusRead::Status(_) | StatusRead::Failure => Err(error),
                };
            }
        };
        let info = extract_info(&fetched.doc, did);
        self.update_endpoint(did, info.pds_endpoint.as_deref(), prev_source == Some(DID_WEB_SUSPECT))
            .await?;

        // 2. Handle verification.
        if reasons & (RefreshReason::IDENTITY | RefreshReason::HANDLE) != 0 {
            let verified = self
                .resolver
                .verify_handle(did, info.claimed_handle.as_deref())
                .await;
            sqlx::query("UPDATE actors SET handle = $2, handle_checked_at = now() WHERE id = (SELECT id FROM dids WHERE did = $1)")
                .bind(did)
                .bind(verified)
                .execute(&self.pool)
                .await?;
        }
        // Host bans follow the account's server and claimed handle: its
        // rows are recomputed from the entries now.
        crate::host_bans::store::recompute_logged(&self.pool, crate::host_bans::HostBans::global(), did, info.claimed_handle.as_deref()).await;

        // 3. Account status from the just-resolved PDS.
        if reasons & (RefreshReason::ACCOUNT | RefreshReason::TOMBSTONE) != 0 {
            let Some(endpoint) = info.pds_endpoint.as_deref() else {
                return Err(IdentityError::MalformedDocument {
                    did: did.to_string(),
                    reason: "no #atproto_pds service to ask for the repo status".to_string(),
                });
            };
            return self.check_repo_status(did, endpoint, prev_source, prev_since, now).await;
        }
        // An `identity` event with no status check: the account may have
        // moved to a new PDS, so its unavailable jobs try again and ask it
        // (actionable-warnings design §3.3).
        if reasons & RefreshReason::IDENTITY != 0 {
            self.requeue_returned(did, false).await?;
        }
        Ok(Outcome::Done)
    }

    /// Queue again the DID's sync jobs that ended `unavailable`, and, when
    /// the account just turned active (`running_too`), a run in flight that
    /// may have read the old status (actionable-warnings design §3.3). A
    /// `scope` or `resync` row only while the DID is in S; a `member`,
    /// `private` or `authz` row only while it is a member; never a
    /// `list_sync` row. Each row moves to a new generation, so a superseded
    /// run settles nothing.
    async fn requeue_returned(&self, did: &str, running_too: bool) -> Result<u64, sqlx::Error> {
        let n = sqlx::query(
            "UPDATE backfill_jobs SET state = 'queued', attempts = 0, generation = generation + 1, not_before = now(), \
               last_error = NULL, updated_at = now() \
             WHERE did = $1 \
               AND (state = 'unavailable' OR (state = 'running' AND $2)) \
               AND CASE WHEN depth IN ('scope', 'resync') THEN EXISTS (SELECT 1 FROM scope_dids WHERE did = $1) \
                        WHEN depth IN ('member', 'private', 'authz') THEN EXISTS (SELECT 1 FROM members WHERE did = $1) \
                        WHEN depth = 'refract' THEN EXISTS (SELECT 1 FROM refract_dids WHERE did = $1 AND state IN ('restored', 'grace')) \
                        ELSE false END",
        )
        .bind(did)
        .bind(running_too)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if n > 0 {
            metrics::counter!(METRIC_REQUEUED_ON_RETURN).increment(n);
            tracing::info!(event = "backfill_requeued_on_return", did, jobs = n, "the account is back; its sync jobs are queued again");
        }
        Ok(n)
    }

    async fn check_repo_status(
        &self,
        did: &str,
        endpoint: &str,
        prev_source: Option<&str>,
        prev_since: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<Outcome, IdentityError> {
        let url = format!("{endpoint}/xrpc/com.atproto.sync.getRepoStatus?did={did}");
        let response = self
            .resolver
            .net()
            .get(&url, &RequestOptions::new(BodyCap::REPO_STATUS))
            .await?;
        let status = response.status.as_u16();
        if response.is_success() {
            let repo: RepoStatus = response.json()?;
            let account = account_status(&repo);
            let before: Option<Option<String>> = sqlx::query_scalar(
                "UPDATE actors a SET account_status = $2, status_checked_at = now(), \
                 deletion_suspect_at = NULL, deletion_suspect_pds = NULL \
                 FROM (SELECT id, account_status FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1) FOR UPDATE) old \
                 WHERE a.id = old.id RETURNING old.account_status",
            )
            .bind(did)
            .bind(&account)
            .fetch_optional(&self.pool)
            .await?;
            // A missing `actors` row counts as a change too
            // (actionable-warnings design §3.3).
            let was_active = matches!(&before, Some(Some(b)) if b == "active");
            // Each applied change is logged, so a PDS operator's status
            // events can be matched to what this AppView did with them.
            if let Some(before) = before
                && before.as_deref() != Some(account.as_str())
            {
                metrics::counter!(METRIC_STATUS_CHANGES, "to" => account.clone()).increment(1);
                tracing::info!(
                    event = "account_status_changed",
                    did,
                    from = before.as_deref().unwrap_or("unknown"),
                    to = %account,
                    "account status changed"
                );
            }
            if account == "deleted" {
                return self.mark_deleted(did, "pds_status_deleted").await;
            }
            if account == "active" {
                self.requeue_returned(did, !was_active).await?;
            }
            return Ok(Outcome::Done);
        }
        match classify_repo_status(status, &response.body, endpoint, prev_source, prev_since, now) {
            StatusRead::Deleted(cause) => return self.mark_deleted(did, cause).await,
            StatusRead::Suspect { since, source } => {
                self.set_suspicion(did, since, &source).await?;
                return Ok(Outcome::Recheck(SUSPICION_RECHECK));
            }
            StatusRead::Status(_) | StatusRead::Failure => {}
        }
        Err(IdentityError::Upstream {
            did: did.to_string(),
            status,
        })
    }

    async fn update_endpoint(
        &self,
        did: &str,
        endpoint: Option<&str>,
        clear_did_web_suspicion: bool,
    ) -> Result<(), sqlx::Error> {
        let Some(id) = crate::db::ids::intern_account(&self.pool, did).await? else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO actors (id, pds_endpoint) VALUES ($1, $2) \
             ON CONFLICT (id) DO UPDATE SET pds_endpoint = EXCLUDED.pds_endpoint",
        )
        .bind(id)
        .bind(endpoint)
        .execute(&self.pool)
        .await?;
        if clear_did_web_suspicion {
            sqlx::query(
                "UPDATE actors SET deletion_suspect_at = NULL, deletion_suspect_pds = NULL \
                 WHERE id = $1 AND deletion_suspect_pds = $2",
            )
            .bind(id)
            .bind(DID_WEB_SUSPECT)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    async fn set_suspicion(&self, did: &str, since: DateTime<Utc>, source: &str) -> Result<(), sqlx::Error> {
        let Some(id) = crate::db::ids::intern_account(&self.pool, did).await? else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO actors (id, deletion_suspect_at, deletion_suspect_pds) VALUES ($1, $2, $3) \
             ON CONFLICT (id) DO UPDATE SET deletion_suspect_at = EXCLUDED.deletion_suspect_at, \
             deletion_suspect_pds = EXCLUDED.deletion_suspect_pds",
        )
        .bind(id)
        .bind(since)
        .bind(source)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn mark_deleted(&self, did: &str, cause: &'static str) -> Result<Outcome, IdentityError> {
        if let Some(id) = crate::db::ids::intern_account(&self.pool, did).await? {
            sqlx::query(
                "INSERT INTO actors (id, account_status, status_checked_at) VALUES ($1, 'deleted', now()) \
                 ON CONFLICT (id) DO UPDATE SET account_status = 'deleted', status_checked_at = now()",
            )
            .bind(id)
            .execute(&self.pool)
            .await?;
        }
        tracing::info!(event = "account_deleted", did, cause, "DID transitioned to deleted; purging");
        self.lifecycle
            .account_deleted(did)
            .await
            .map_err(|reason| IdentityError::Upstream {
                did: format!("{did} (purge failed: {reason})"),
                status: 503,
            })?;
        Ok(Outcome::Deleted)
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn t(day: u32, hour: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 9, day, hour, 0, 0).single().expect("valid")
    }

    #[test]
    fn backoff_schedule() {
        assert_eq!(backoff(1), Duration::from_secs(30));
        assert_eq!(backoff(2), Duration::from_secs(120));
        assert_eq!(backoff(3), Duration::from_secs(600));
        assert_eq!(backoff(4), Duration::from_secs(3600));
        assert_eq!(backoff(7), Duration::from_secs(3600));
        assert_eq!(MAX_ATTEMPTS, 8);
        assert_eq!(CONCURRENCY, 4);
    }

    #[test]
    fn first_missing_answer_opens_a_suspicion() {
        assert_eq!(
            advance_suspicion(None, None, "https://pds.example", t(1, 0)),
            Suspicion::Open { since: t(1, 0) }
        );
    }

    #[test]
    fn same_source_within_24h_stays_open() {
        assert_eq!(
            advance_suspicion(Some("https://pds.example"), Some(t(1, 0)), "https://pds.example", t(1, 23)),
            Suspicion::Open { since: t(1, 0) }
        );
    }

    #[test]
    fn same_source_after_24h_is_deleted() {
        assert_eq!(
            advance_suspicion(Some("https://pds.example"), Some(t(1, 0)), "https://pds.example", t(2, 0)),
            Suspicion::Deleted
        );
        assert_eq!(
            advance_suspicion(Some(DID_WEB_SUSPECT), Some(t(1, 0)), DID_WEB_SUSPECT, t(3, 0)),
            Suspicion::Deleted
        );
    }

    #[test]
    fn a_moved_account_restarts_the_window() {
        assert_eq!(
            advance_suspicion(Some("https://old.example"), Some(t(1, 0)), "https://new.example", t(5, 0)),
            Suspicion::Open { since: t(5, 0) }
        );
    }

    #[test]
    fn account_status_mapping() {
        let s = |active: bool, status: Option<&str>| {
            account_status(&RepoStatus {
                active,
                status: status.map(str::to_string),
            })
        };
        assert_eq!(s(true, None), "active");
        assert_eq!(s(true, Some("takendown")), "active");
        assert_eq!(s(false, Some("takendown")), "takendown");
        assert_eq!(s(false, Some("Suspended")), "suspended");
        assert_eq!(s(false, Some("deleted")), "deleted");
        assert_eq!(s(false, None), "deactivated");
    }

    #[test]
    fn repo_not_found_detection() {
        assert!(is_repo_not_found(404, b""));
        assert!(is_repo_not_found(400, br#"{"error":"RepoNotFound","message":"x"}"#));
        assert!(!is_repo_not_found(400, br#"{"error":"InvalidRequest"}"#));
        assert!(!is_repo_not_found(500, br#"{"error":"RepoNotFound"}"#));
        assert!(!is_repo_not_found(400, b"not json"));
    }

    #[test]
    fn repo_status_parses() {
        let s: RepoStatus = serde_json::from_str(r#"{"did":"did:plc:x","active":false,"status":"deactivated","rev":"3k"}"#)
            .expect("parses");
        assert!(!s.active);
        assert_eq!(s.status.as_deref(), Some("deactivated"));
    }

    struct Recorded(std::sync::Mutex<Vec<String>>);

    #[async_trait]
    impl AccountLifecycle for Recorded {
        async fn account_deleted(&self, did: &str) -> Result<(), String> {
            self.0.lock().expect("recorded").push(did.to_string());
            Ok(())
        }
    }

    struct NeverPersist;

    impl crate::identity::PersistencePolicy for NeverPersist {
        fn in_persistence_set(&self, _did: &str) -> bool {
            false
        }
    }

    /// lodestar-reads T-L2: a tombstone event for a DID the directory
    /// answers with 404 `DID not available` marks it deleted and runs the
    /// purge hook, once.
    #[tokio::test]
    async fn a_tombstoned_did_plc_is_marked_deleted() {
        use axum::extract::Path;
        use axum::http::StatusCode as S;
        use axum::routing::get;

        let Some(db) = crate::test_support::fresh_db("refresher_tombstone").await else {
            return;
        };
        async fn plc(Path(did): Path<String>) -> (S, String) {
            (S::NOT_FOUND, format!(r#"{{"message":"DID not available: {did}"}}"#))
        }
        let base = crate::test_support::serve_fake(axum::Router::new().route("/{did}", get(plc))).await;
        let settings = crate::identity::IdentitySettings {
            plc_url: base,
            fresh: Duration::from_secs(3600),
            stale_max: Duration::from_secs(86_400),
        };
        let resolver = IdentityResolver::new(
            crate::net::Transports::loopback_for_tests(),
            db.pool.clone(),
            settings,
            Arc::new(NeverPersist),
            crate::net::Intent::Internal,
        );
        let did = "did:plc:tttttttttttttttttttttttt";
        sqlx::query("INSERT INTO identity_refresh (did, reasons) VALUES ($1, $2)")
            .bind(did)
            .bind(RefreshReason::TOMBSTONE)
            .execute(&db.pool)
            .await
            .expect("queue");
        let lifecycle = Arc::new(Recorded(std::sync::Mutex::new(Vec::new())));
        let refresher = IdentityRefresher::new(db.pool.clone(), resolver, Arc::clone(&lifecycle) as Arc<dyn AccountLifecycle>);
        assert_eq!(refresher.run_batch().await.expect("batch"), 1);
        let status: Option<String> = sqlx::query_scalar("SELECT a.account_status FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1")
            .bind(did)
            .fetch_one(&db.pool)
            .await
            .expect("actor");
        assert_eq!(status.as_deref(), Some("deleted"));
        assert_eq!(*lifecycle.0.lock().expect("recorded"), vec![did.to_string()]);
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM identity_refresh").fetch_one(&db.pool).await.expect("count");
        assert_eq!(left, 0, "the row is done");
        db.drop_db().await;
    }

    /// Over its bound, the queue drops waiting handle and identity checks of
    /// strangers, latest due first, and never a row with an account or
    /// tombstone reason, nor a member's or an S account's row.
    #[tokio::test]
    async fn the_queue_bound_drops_only_strangers_handle_checks() {
        let Some(db) = crate::test_support::fresh_db("refresher_queue_bound").await else {
            return;
        };
        let p = &db.pool;
        let did = |n: usize| format!("did:plc:example{n:017}");
        // Six strangers' handle checks, due one after another.
        for n in 0..6 {
            sqlx::query("INSERT INTO identity_refresh (did, reasons, not_before) VALUES ($1, $2, now() + make_interval(secs => $3))")
                .bind(did(n))
                .bind(RefreshReason::HANDLE)
                .bind(f64::from(u32::try_from(n).expect("n")))
                .execute(p)
                .await
                .expect("queue");
        }
        // An account and a tombstone check, a member's and an S account's
        // handle checks: never dropped.
        for (n, reasons) in [(6, RefreshReason::ACCOUNT | RefreshReason::HANDLE), (7, RefreshReason::TOMBSTONE), (8, RefreshReason::IDENTITY), (9, RefreshReason::HANDLE)] {
            sqlx::query("INSERT INTO identity_refresh (did, reasons, not_before) VALUES ($1, $2, now() + interval '1 hour')")
                .bind(did(n))
                .bind(reasons)
                .execute(p)
                .await
                .expect("queue");
        }
        sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())").bind(did(8)).execute(p).await.expect("member");
        sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)").bind(did(9)).execute(p).await.expect("scope");
        let resolver = IdentityResolver::new(
            crate::net::Transports::loopback_for_tests(),
            p.clone(),
            crate::identity::IdentitySettings { plc_url: "http://127.0.0.1:1".into(), fresh: Duration::from_secs(3600), stale_max: Duration::from_secs(86_400) },
            Arc::new(NeverPersist),
            crate::net::Intent::Internal,
        );
        let refresher = IdentityRefresher::new(p.clone(), resolver, Arc::new(Recorded(std::sync::Mutex::new(Vec::new()))) as Arc<dyn AccountLifecycle>).with_bounds(4, 7);
        assert_eq!(refresher.trim().await.expect("trim"), 3);
        let left: Vec<String> = sqlx::query_scalar("SELECT did FROM identity_refresh ORDER BY did").fetch_all(p).await.expect("left");
        assert_eq!(left, vec![did(0), did(1), did(2), did(6), did(7), did(8), did(9)], "the latest-due strangers' handle checks went");
        // Past what can be dropped, the rest stay.
        let tight = refresher.clone().with_bounds(4, 1);
        assert_eq!(tight.trim().await.expect("trim"), 3);
        let left: Vec<String> = sqlx::query_scalar("SELECT did FROM identity_refresh ORDER BY did").fetch_all(p).await.expect("left");
        assert_eq!(left, vec![did(6), did(7), did(8), did(9)]);
        assert_eq!(tight.trim().await.expect("trim"), 0);
        db.drop_db().await;
    }

    /// T-AW4 (actionable-warnings design §3.3): an account that comes back
    /// gets its unavailable jobs queued again; a running one only when the
    /// status just changed to active; `member` rows only for a member;
    /// `list_sync` never; nothing for a DID out of S, a handle event, or an
    /// account still inactive.
    #[tokio::test]
    async fn an_account_that_comes_back_requeues_its_unavailable_jobs() {
        use axum::extract::{Path, State};
        use axum::routing::get;

        #[derive(Clone, Default)]
        struct Fake {
            base: Arc<std::sync::Mutex<String>>,
            active: Arc<std::sync::atomic::AtomicBool>,
        }
        async fn plc(State(f): State<Fake>, Path(did): Path<String>) -> axum::Json<serde_json::Value> {
            let base = f.base.lock().expect("base").clone();
            axum::Json(serde_json::json!({
                "id": did,
                "service": [{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": base}]
            }))
        }
        async fn status(State(f): State<Fake>) -> axum::Json<serde_json::Value> {
            if f.active.load(std::sync::atomic::Ordering::SeqCst) {
                axum::Json(serde_json::json!({"did": "x", "active": true}))
            } else {
                axum::Json(serde_json::json!({"did": "x", "active": false, "status": "takendown"}))
            }
        }

        let Some(db) = crate::test_support::fresh_db("refresher_return").await else {
            return;
        };
        let p = &db.pool;
        let fake = Fake::default();
        let router = axum::Router::new()
            .route("/xrpc/com.atproto.sync.getRepoStatus", get(status))
            .route("/{did}", get(plc))
            .with_state(fake.clone());
        let base = crate::test_support::serve_fake(router).await;
        *fake.base.lock().expect("base") = base.clone();
        let settings = crate::identity::IdentitySettings { plc_url: base, fresh: Duration::from_secs(3600), stale_max: Duration::from_secs(86_400) };
        let resolver = IdentityResolver::new(crate::net::Transports::loopback_for_tests(), p.clone(), settings, Arc::new(NeverPersist), crate::net::Intent::Internal);
        let refresher = IdentityRefresher::new(p.clone(), resolver, Arc::new(Recorded(std::sync::Mutex::new(Vec::new()))) as Arc<dyn AccountLifecycle>);

        let did = "did:plc:rrrrrrrrrrrrrrrrrrrrrrrr";
        let member = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
        let away = "did:plc:oooooooooooooooooooooooo";
        let exec = |sql: String| async move { sqlx::query(&sql).execute(p).await.expect("sql") };
        let seed = || async {
            exec("DELETE FROM backfill_jobs".into()).await;
            exec(format!(
                "INSERT INTO backfill_jobs (did, depth, state, attempts, last_error, generation) VALUES \
                 ('{did}', 'scope', 'unavailable', 1, 'repo inactive (takendown)', 3), \
                 ('{did}', 'resync', 'running', 0, NULL, 3), \
                 ('{did}', 'member', 'unavailable', 1, 'repo inactive (takendown)', 3), \
                 ('{did}', 'list_sync', 'unavailable', 1, 'x', 3), \
                 ('{member}', 'member', 'unavailable', 1, 'repo inactive (takendown)', 3), \
                 ('{away}', 'scope', 'unavailable', 1, 'repo inactive (takendown)', 3)"
            ))
            .await;
        };
        let refresh = |who: &'static str, reasons: i16| {
            let refresher = refresher.clone();
            async move {
                sqlx::query("INSERT INTO identity_refresh (did, reasons) VALUES ($1, $2)").bind(who).bind(reasons).execute(p).await.expect("queue");
                assert_eq!(refresher.run_batch().await.expect("batch"), 1);
            }
        };
        let state_of = |who: &'static str, depth: &'static str| async move {
            let row: (String, i32, i64, Option<String>) =
                sqlx::query_as("SELECT state, attempts, generation, last_error FROM backfill_jobs WHERE did = $1 AND depth = $2")
                    .bind(who)
                    .bind(depth)
                    .fetch_one(p)
                    .await
                    .expect("job");
            row
        };
        exec(format!("INSERT INTO scope_dids (did, reasons) VALUES ('{did}', 1), ('{member}', 1)")).await;
        exec(format!("INSERT INTO members (did, source) VALUES ('{member}', 'admin')")).await;
        exec(crate::test_support::actors::put_sql(did, &[("account_status", "'takendown'")])).await;

        // Still taken down: nothing moves.
        seed().await;
        refresh(did, RefreshReason::ACCOUNT).await;
        assert_eq!(state_of(did, "scope").await.0, "unavailable");
        assert_eq!(state_of(did, "resync").await.0, "running");

        // Back, from taken down: the unavailable scope row and the running
        // resync are queued at a new generation; the member row of a
        // non-member and the list_sync row are not.
        fake.active.store(true, std::sync::atomic::Ordering::SeqCst);
        refresh(did, RefreshReason::ACCOUNT).await;
        assert_eq!(state_of(did, "scope").await, ("queued".to_string(), 0, 4, None));
        assert_eq!(state_of(did, "resync").await, ("queued".to_string(), 0, 4, None));
        assert_eq!(state_of(did, "member").await.0, "unavailable");
        assert_eq!(state_of(did, "list_sync").await.0, "unavailable");

        // Already active: the unavailable row is queued, the running one is
        // left alone.
        seed().await;
        refresh(did, RefreshReason::ACCOUNT).await;
        assert_eq!(state_of(did, "scope").await.0, "queued");
        assert_eq!(state_of(did, "resync").await.0, "running");

        // An identity event with no status check queues the unavailable
        // rows only; a handle event nothing.
        seed().await;
        refresh(did, RefreshReason::HANDLE).await;
        assert_eq!(state_of(did, "scope").await.0, "unavailable");
        refresh(did, RefreshReason::IDENTITY).await;
        assert_eq!(state_of(did, "scope").await.0, "queued");
        assert_eq!(state_of(did, "resync").await.0, "running");

        // A member's member row; a DID out of S stays.
        refresh(member, RefreshReason::ACCOUNT).await;
        assert_eq!(state_of(member, "member").await.0, "queued");
        refresh(away, RefreshReason::ACCOUNT).await;
        assert_eq!(state_of(away, "scope").await.0, "unavailable");
        db.drop_db().await;
    }

    #[test]
    fn reason_bits_match_schema() {
        assert_eq!(
            [
                RefreshReason::IDENTITY,
                RefreshReason::ACCOUNT,
                RefreshReason::HANDLE,
                RefreshReason::TOMBSTONE,
                RefreshReason::STALE
            ],
            [1, 2, 4, 8, 16]
        );
    }
}
