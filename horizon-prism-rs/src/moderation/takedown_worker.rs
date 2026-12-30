//! The takedown worker: it removes what a takedown names and fetches it
//! again when the takedown ends, working through `takedowns`.
//!
//! - Two lanes, one task each: at-URI subjects and DID subjects, so a long
//!   account removal holds up no record's. Each takes its due rows one at a
//!   time, oldest change first, and finishes with a write guarded by the
//!   row's `turn`: a row reconciled meanwhile is taken again in its new
//!   state. No row lock is held across the work.
//! - A record goes through the writer's delete with the takedown source,
//!   which leaves no tombstone and no rev mark; an account through the
//!   `taken_down` purge. Then the dead letters that hold the account's
//!   commits are deleted, and the live feed forgets its snippets.
//! - A record comes back through a restore of `requestRecord`'s fetch; an
//!   account through its backfill jobs, its list sync and its plural fill.
//!   What the PDS answers is classified by [`restore_answer`]: a takedown
//!   answer waits up to `moderation.restore_wait_hours`, a plain not-found
//!   up to `moderation.restore_notfound_hours`. A public record's delete
//!   that Prism remembers finishes at once; a kryphocron record's never
//!   reads a tombstone, so it waits as a plain not-found.
//! - A failure backs off from a minute, doubling to an hour; `last_answer`
//!   reads `failed` while Prism's own step is what failed.
//! - Every hour, `restored` and `abandoned` rows older than 7 days go.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use redis::aio::ConnectionManager;
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::restore::{Fetched, RestoreAnswer, Step, Waits, next_step, restore_answer};
use super::subscriber::Role;
use super::takedowns::{Copies, METRIC_DEAD_LETTERS, METRIC_RESTORES, Wake};
use crate::aggregations::{PurgeKind, Purger};
use crate::firehose::backfill::BackfillSource;
use crate::firehose::classifier::{NSID_POST, NSID_POST_PRIVATE};
use crate::firehose::index_request::{restore_fetch, restore_write};
use crate::firehose::jobs::{self, Depth};
use crate::firehose::writer::{Action, ApplyOptions, RawOp, TAKEDOWN_REV, WriteSource, Writer, clear_readiness};
use crate::subscriptions::fetch::{NSID_LIST, NSID_LISTITEM};
use crate::subscriptions::{jobs as list_sync, triggers};

/// Dead letters read per page.
const DEAD_LETTER_PAGE: usize = 500;
/// The longest a lane sleeps with nothing due.
const IDLE: Duration = Duration::from_secs(60);
/// `last_answer` after Prism's own step failed.
pub const FAILED: &str = "failed";

/// The worker's settings.
#[derive(Debug, Clone, Copy)]
pub struct Settings {
    pub waits: Waits,
    /// `firehose.deterministic_attempts`, for each write.
    pub attempts: u32,
    /// `lists.sync_min_interval_secs`, for the list syncs a restore asks.
    pub sync_min_interval_secs: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self { waits: Waits::default(), attempts: 3, sync_min_interval_secs: 600 }
    }
}

/// Who an account is in the scope sets, for a refill.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Standing {
    pub member: bool,
    pub owner: bool,
    pub restored: bool,
}

impl Standing {
    /// `did`'s standing in `sets`.
    #[must_use]
    pub fn of(sets: &crate::aggregations::ScopeSets, did: &str) -> Self {
        Self { member: sets.is_member(did), owner: sets.is_owner(did), restored: sets.is_restored(did) }
    }
}

/// Refill an account whose records were not admitted for a while (a
/// takedown ended, a host ban lifted), in the caller's transaction: its
/// readiness cleared, its jobs queued, its list sync asked. A non-member's
/// jobs are `scope` and `private`, so a caller checks S first.
///
/// # Errors
///
/// Database errors.
pub async fn refill_account(tx: &mut sqlx::PgConnection, private: &dyn crate::private_contract::PrivateTier, did: &str, standing: Standing, sync_min_interval_secs: u32) -> Result<(), sqlx::Error> {
    if standing.member || standing.owner {
        clear_readiness(&mut *tx, private, did).await?;
    }
    if standing.member {
        jobs::enqueue(&mut *tx, did, Depth::Member).await?;
    } else {
        jobs::enqueue(&mut *tx, did, Depth::Scope).await?;
        jobs::enqueue(&mut *tx, did, Depth::Private).await?;
    }
    if standing.restored {
        jobs::enqueue(&mut *tx, did, Depth::Refract).await?;
    }
    triggers::request_if_active(&mut *tx, did, list_sync::HIGH, sync_min_interval_secs).await?;
    Ok(())
}

/// A token only this worker makes, for a subject it is removing.
pub struct Removal(());

/// How a hidden post's restore stands, for the takedown lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restore {
    /// The row is a post again.
    Found,
    /// Not held after the refetch, or its space is gone.
    NotFound,
    /// The space has no live credential (or Umbrae is off): wait.
    Waiting,
    /// A sync was queued; look again.
    Queued,
}

/// What the worker asks of Umbrae's records. The worker takes it as a
/// required argument, and nothing implements it as doing nothing: a
/// takedown withholds them whether or not Umbrae runs.
#[async_trait]
pub trait HiddenTakedowns: Send + Sync {
    /// Withhold the Umbrae record at `uri`, whatever space holds it: how
    /// many rows.
    async fn withhold(&self, removal: Removal, uri: &str) -> Result<u64, sqlx::Error>;

    /// Withhold every post, like, repost and profile by `did`, in every
    /// space: how many rows.
    async fn withhold_author(&self, removal: Removal, did: &str) -> Result<u64, sqlx::Error>;

    /// Whether the Umbrae record at `uri` is held as itself again.
    async fn restore_state(&self, uri: &str) -> Result<Restore, sqlx::Error>;

    /// `did`'s takedown ended: its spaces sync, which restores its rows.
    async fn restore_author(&self, did: &str) -> Result<(), sqlx::Error>;
}

/// After a refill commits: the plural fill made due.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn refill_after(pool: &PgPool, did: &str) -> Result<(), sqlx::Error> {
    let _ = crate::plural::fill::account_event(pool, did).await?;
    Ok(())
}

/// One row in work.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Row {
    pub subject: String,
    pub state: String,
    pub turn: i32,
    pub attempts: i32,
    pub waiting_since: Option<DateTime<Utc>>,
}

/// The worker. Cheap to clone.
#[derive(Clone)]
pub struct TakedownWorker {
    pool: PgPool,
    writer: Writer,
    purger: Purger,
    source: Arc<dyn BackfillSource>,
    /// The dead-letter stream, when Redis is there.
    dead_letters: Option<(ConnectionManager, String)>,
    copies: Arc<Copies>,
    wake: Wake,
    settings: Settings,
    /// Umbrae's records, withheld and restored.
    hidden: Arc<dyn HiddenTakedowns>,
}

/// `last_answer` of a hidden post's restore waiting on Umbrae: a space
/// with no live credential, or Umbrae off. Amber on Health, outside the
/// overdue and failing counts; `transient` to a moderation service.
pub const UMBRAE_WAITING: &str = "umbrae_waiting";

/// The pause after `attempts` failures: a minute, doubling, at most an hour.
#[must_use]
pub fn backoff(attempts: i32) -> TimeDelta {
    let doublings = u32::try_from(attempts.clamp(0, 6)).unwrap_or(0);
    TimeDelta::minutes(1i64 << doublings).min(TimeDelta::hours(1))
}

/// A record URI's parts.
fn parts(uri: &str) -> Option<(&str, &str, &str)> {
    let mut it = uri.strip_prefix("at://")?.split('/');
    match (it.next(), it.next(), it.next(), it.next()) {
        (Some(did), Some(collection), Some(rkey), None) => Some((did, collection, rkey)),
        _ => None,
    }
}

impl TakedownWorker {
    #[must_use]
    pub fn new(pool: PgPool, writer: Writer, purger: Purger, source: Arc<dyn BackfillSource>, reconciler: &super::takedowns::Reconciler, hidden: Arc<dyn HiddenTakedowns>, settings: Settings) -> Self {
        Self {
            pool,
            writer,
            purger,
            source,
            dead_letters: None,
            copies: Arc::clone(reconciler.copies()),
            wake: reconciler.wake().clone(),
            settings,
            hidden,
        }
    }

    /// Delete the dead letters a takedown names from `stream`.
    #[must_use]
    pub fn with_dead_letters(mut self, redis: ConnectionManager, stream: &str) -> Self {
        self.dead_letters = Some((redis, stream.to_string()));
        self
    }

    /// The two lanes and the hourly sweep.
    #[must_use]
    pub fn spawn(self) -> Vec<JoinHandle<()>> {
        let sweep = self.clone();
        vec![
            tokio::spawn(self.clone().lane(true)),
            tokio::spawn(self.lane(false)),
            tokio::spawn(async move {
                loop {
                    if let Err(error) = sweep.sweep().await {
                        tracing::warn!(event = "moderation_takedown_sweep_failed", %error, "old finished takedowns were not removed");
                    }
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                }
            }),
        ]
    }

    async fn lane(self, uris: bool) {
        let notify = if uris { Arc::clone(&self.wake.uri) } else { Arc::clone(&self.wake.did) };
        loop {
            if let Err(error) = self.run_due(uris).await {
                tracing::warn!(event = "moderation_takedown_lane_failed", uris, %error, "the takedown worker could not read its rows");
            }
            let wait = match self.next_due_in(uris).await {
                Ok(Some(d)) => d.min(IDLE),
                Ok(None) | Err(_) => IDLE,
            };
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = notify.notified() => {}
            }
        }
    }

    /// Work every row of the lane that is due now. Returns the rows worked.
    ///
    /// # Errors
    ///
    /// Database errors reading the rows; a row's own failure backs it off.
    pub async fn run_due(&self, uris: bool) -> Result<usize, sqlx::Error> {
        let mut done = 0;
        // A row that keeps failing backs off, so this ends.
        while let Some(row) = self.next(uris).await? {
            if let Err(error) = self.work(&row).await {
                tracing::warn!(event = "moderation_takedown_failed", subject = %super::log_subject(&row.subject), state = %row.state, %error, "a takedown step failed; backing off");
                self.back_off(&row, &error, Some(FAILED), row.waiting_since).await?;
            }
            done += 1;
        }
        Ok(done)
    }

    async fn next(&self, uris: bool) -> Result<Option<Row>, sqlx::Error> {
        sqlx::query_as(
            "SELECT subject, state, turn, attempts, waiting_since FROM takedowns \
             WHERE state IN ('removing', 'restoring') AND not_before <= now() AND (left(subject, 5) = 'at://' OR left(subject, 9) = 'at:space/') = $1 \
             ORDER BY changed_at LIMIT 1",
        )
        .bind(uris)
        .fetch_optional(&self.pool)
        .await
    }

    async fn next_due_in(&self, uris: bool) -> Result<Option<Duration>, sqlx::Error> {
        let at: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT min(not_before) FROM takedowns WHERE state IN ('removing', 'restoring') AND (left(subject, 5) = 'at://' OR left(subject, 9) = 'at:space/') = $1",
        )
        .bind(uris)
        .fetch_one(&self.pool)
        .await?;
        Ok(at.map(|t| (t - Utc::now()).to_std().unwrap_or_default()))
    }

    /// One row's step.
    ///
    /// # Errors
    ///
    /// Why the step failed, for the row's backoff.
    pub async fn work(&self, row: &Row) -> Result<(), String> {
        let uri = super::record_subject(&row.subject);
        match (row.state.as_str(), uri) {
            ("removing", true) => self.remove_uri(row).await,
            ("removing", false) => self.remove_did(row).await,
            ("restoring", true) => self.restore_uri(row).await,
            ("restoring", false) => self.restore_did(row).await,
            _ => Ok(()),
        }
    }

    async fn remove_uri(&self, row: &Row) -> Result<(), String> {
        // A hidden post or repost: its row withheld in the private tier.
        if crate::private_contract::uri::hidden_record(&row.subject).is_some() {
            self.hidden.withhold(Removal(()), &row.subject).await.map_err(|e| e.to_string())?;
            return self.finish_active(row).await;
        }
        let Some((repo, collection, rkey)) = parts(&row.subject) else {
            return self.finish_active(row).await;
        };
        let op = RawOp { action: Action::Delete, collection: collection.to_string(), rkey: rkey.to_string(), cid: None, record: None };
        let options = ApplyOptions {
            advance_applied_rev: false,
            dead_letter_readiness: false,
            attempts: self.settings.attempts,
            live: false,
            subscription_rules: true,
            source: WriteSource::Takedown,
        };
        let report = self.writer.apply(repo, TAKEDOWN_REV, &[op], options).await.map_err(|e| e.to_string())?;
        if let Some(failed) = report.failed.first() {
            return Err(failed.error.clone());
        }
        self.forget_outside(repo).await?;
        self.finish_active(row).await
    }

    async fn remove_did(&self, row: &Row) -> Result<(), String> {
        self.purger.purge_waiting(&row.subject, PurgeKind::TakenDown).await.map_err(|e| e.to_string())?;
        self.hidden.withhold_author(Removal(()), &row.subject).await.map_err(|e| e.to_string())?;
        self.forget_outside(&row.subject).await?;
        self.finish_active(row).await
    }

    /// The copies outside the tables a removal leaves: the dead letters of
    /// the account's commits, and the live feed's snippets, which an
    /// admitted write may have added after the takedown applied.
    async fn forget_outside(&self, did: &str) -> Result<(), String> {
        self.forget_dead_letters(did).await.map_err(|e| format!("dead letters: {e}"))?;
        if let Some(feed) = self.copies.feed() {
            feed.forget(did);
        }
        Ok(())
    }

    /// Delete every dead letter of `did`'s repo, or with no repo whose data
    /// names it. Returns how many went.
    ///
    /// # Errors
    ///
    /// Redis errors.
    pub async fn forget_dead_letters(&self, did: &str) -> Result<u64, redis::RedisError> {
        let Some((redis, stream)) = &self.dead_letters else {
            return Ok(0);
        };
        let mut redis = redis.clone();
        let mut start = "-".to_string();
        let mut removed = 0u64;
        loop {
            let reply: redis::Value = redis::cmd("XRANGE").arg(stream).arg(&start).arg("+").arg("COUNT").arg(DEAD_LETTER_PAGE).query_async(&mut redis).await?;
            let redis::Value::Array(items) = reply else {
                break;
            };
            let entries: Vec<_> = items.into_iter().filter_map(|i| crate::firehose::stream::parse_entry(i).ok()).collect();
            let Some(last) = entries.last().map(|e| e.id.clone()) else {
                break;
            };
            let gone: Vec<String> = entries
                .iter()
                .filter(|e| {
                    let repo = e.field("repo").unwrap_or_default();
                    repo == did || (repo.is_empty() && e.raw("data_prefix").is_some_and(|d| d.windows(did.len()).any(|w| w == did.as_bytes())))
                })
                .map(|e| e.id.clone())
                .collect();
            if !gone.is_empty() {
                let n: u64 = redis::cmd("XDEL").arg(stream).arg(&gone).query_async(&mut redis).await?;
                removed += n;
            }
            if entries.len() < DEAD_LETTER_PAGE {
                break;
            }
            start = format!("({last}");
        }
        if removed > 0 {
            metrics::counter!(METRIC_DEAD_LETTERS).increment(removed);
        }
        Ok(removed)
    }

    async fn restore_uri(&self, row: &Row) -> Result<(), String> {
        if crate::private_contract::uri::hidden_record(&row.subject).is_some() {
            return self.restore_hidden(row).await;
        }
        let Some((repo, collection, rkey)) = parts(&row.subject) else {
            return self.finish(row, "uri", "deleted", RestoreAnswer::Gone, None).await;
        };
        // The URI's account still taken down: its own end fetches it.
        if self.writer.scope().read_guard().await.takedowns.refuses(&row.subject) {
            return self.finish(row, "uri", "refused", RestoreAnswer::Transient, None).await;
        }
        let fetch = restore_fetch(self.source.as_ref(), repo, collection, rkey).await;
        // A kryphocron record's delete is a plain not-found here: whether a
        // tombstone is held would tell its service what Prism held.
        let tombstone = fetch.fetched == Fetched::RecordNotFound
            && !Role::Kryphocron.takes(&row.subject)
            && self.tombstone_held(&row.subject).await.map_err(|e| e.to_string())?;
        let answer = restore_answer(&fetch.fetched, tombstone);
        match next_step(answer, row.waiting_since, Utc::now(), self.settings.waits) {
            Step::Write => {
                let (Some(rev), Some(record)) = (&fetch.rev, &fetch.record) else {
                    return Err("found with no record".to_string());
                };
                restore_write(&self.writer, repo, collection, rkey, rev, record, self.settings.attempts).await.map_err(|e| e.to_string())?;
                // A list's or list item's subscribers' copy comes back with
                // the owner's list sync.
                if collection == NSID_LIST || collection == NSID_LISTITEM {
                    let mut tx = self.pool.begin().await.map_err(|e| e.to_string())?;
                    triggers::request_if_active(&mut tx, repo, list_sync::HIGH, self.settings.sync_min_interval_secs).await.map_err(|e| e.to_string())?;
                    tx.commit().await.map_err(|e| e.to_string())?;
                }
                self.finish(row, "uri", "restored", answer, None).await
            }
            Step::Deleted => self.finish(row, "uri", "deleted", answer, Some(&row.subject)).await,
            Step::Abandon => self.abandon(row, &describe(&fetch.fetched), answer).await,
            Step::Retry { waiting_since } => self.back_off(row, &describe(&fetch.fetched), Some(answer.as_str()), waiting_since).await.map_err(|e| e.to_string()),
        }
    }

    /// A hidden post's or repost's restore: found once its row is held as
    /// itself again; with
    /// no live credential (or Umbrae off) parked an hour, its not-found
    /// window restarted; otherwise the not-found wait applies.
    async fn restore_hidden(&self, row: &Row) -> Result<(), String> {
        if self.writer.scope().read_guard().await.takedowns.refuses(&row.subject) {
            return self.finish(row, "uri", "refused", RestoreAnswer::Transient, None).await;
        }
        let state = self.hidden.restore_state(&row.subject).await.map_err(|e| e.to_string())?;
        let fetched = match state {
            Restore::Found => Fetched::Found,
            Restore::Waiting => {
                sqlx::query(
                    "UPDATE takedowns SET not_before = now() + interval '1 hour', waiting_since = NULL, last_answer = $3, updated_at = now() \
                     WHERE subject = $1 AND turn = $2 AND state = 'restoring'",
                )
                .bind(&row.subject)
                .bind(row.turn)
                .bind(UMBRAE_WAITING)
                .execute(&self.pool)
                .await
                .map_err(|e| e.to_string())?;
                return Ok(());
            }
            Restore::NotFound | Restore::Queued => Fetched::RecordNotFound,
        };
        let answer = restore_answer(&fetched, false);
        match next_step(answer, row.waiting_since, Utc::now(), self.settings.waits) {
            Step::Write => self.finish(row, "uri", "restored", answer, None).await,
            Step::Deleted => self.finish(row, "uri", "deleted", answer, None).await,
            Step::Abandon => self.abandon(row, &describe(&fetched), answer).await,
            Step::Retry { waiting_since } => self.back_off(row, &describe(&fetched), Some(answer.as_str()), waiting_since).await.map_err(|e| e.to_string()),
        }
    }

    /// Whether the author's delete of a public record is remembered.
    async fn tombstone_held(&self, uri: &str) -> Result<bool, sqlx::Error> {
        #[cfg(any(test, feature = "testing"))]
        crate::test_support::noted::note("takedown_tombstone_probe");
        Ok(crate::db::tombstones::tombstoned(&self.pool, &[uri.to_string()]).await?.contains(uri))
    }

    async fn restore_did(&self, row: &Row) -> Result<(), String> {
        let did = row.subject.as_str();
        let fetched = match self.source.prepare(did).await {
            Ok(_) => Fetched::Found,
            Err(crate::firehose::backfill::PrepareError::Negative { account, .. }) => Fetched::Negative { account },
            Err(crate::firehose::backfill::PrepareError::Failed(message)) => Fetched::Failed { call: "getRepoStatus", status: None, error: None, message },
        };
        let answer = restore_answer(&fetched, false);
        match next_step(answer, row.waiting_since, Utc::now(), self.settings.waits) {
            Step::Write => self.requeue_did(row).await,
            Step::Deleted => self.finish(row, "did", "deleted", answer, None).await,
            Step::Abandon => self.abandon(row, &describe(&fetched), answer).await,
            Step::Retry { waiting_since } => self.back_off(row, &describe(&fetched), Some(answer.as_str()), waiting_since).await.map_err(|e| e.to_string()),
        }
    }

    /// An account whose takedown ended: its readiness cleared, its jobs
    /// queued, its list sync asked, and the row finished, in one
    /// transaction; then its plural fill made due.
    async fn requeue_did(&self, row: &Row) -> Result<(), String> {
        let did = row.subject.as_str();
        let standing = {
            let sets = self.writer.scope().read_guard().await;
            Standing::of(&sets, did)
        };
        let run = async {
            let mut tx = self.pool.begin().await?;
            refill_account(&mut tx, self.writer.private().as_ref(), did, standing, self.settings.sync_min_interval_secs).await?;
            let finished = finish_sql(&mut tx, row, "restored", RestoreAnswer::Found).await?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(finished)
        };
        let finished = run.await.map_err(|e| e.to_string())?;
        if finished {
            metrics::counter!(METRIC_RESTORES, "kind" => "did", "outcome" => "restored").increment(1);
            refill_after(&self.pool, did).await.map_err(|e| e.to_string())?;
            self.hidden.restore_author(did).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// `removing` → `active`. When this turned an account's takedown active
    /// (exactly one row, a DID subject), the sanction for the account's
    /// inviter goes in the same transaction.
    async fn finish_active(&self, row: &Row) -> Result<(), String> {
        let run = async {
            let mut tx = self.pool.begin().await?;
            let done = sqlx::query(
                "UPDATE takedowns SET state = 'active', attempts = 0, last_error = NULL, last_answer = NULL, changed_at = now(), updated_at = now() \
                 WHERE subject = $1 AND turn = $2 AND state = 'removing'",
            )
            .bind(&row.subject)
            .bind(row.turn)
            .execute(&mut *tx)
            .await?;
            if done.rows_affected() == 1 && row.subject.starts_with("did:") {
                let auto = self.purger.live().load().invites.auto_disable_after;
                crate::invites::events::sanction(&mut tx, &row.subject, "taken_down", None, auto).await?;
            }
            tx.commit().await
        };
        run.await.map_err(|e| e.to_string())
    }

    /// Finish a restore as `outcome`; for a post finished as deleted, its
    /// gates go in the same transaction.
    async fn finish(&self, row: &Row, kind: &'static str, outcome: &'static str, answer: RestoreAnswer, gates_of: Option<&str>) -> Result<(), String> {
        let run = async {
            let mut tx = self.pool.begin().await?;
            if let Some(post) = gates_of {
                match parts(post).map(|(_, c, _)| c) {
                    Some(NSID_POST) => {
                        if let Some((author, rkey)) = crate::db::ids::record_key(&mut *tx, post, crate::db::ids::COLL_POST).await? {
                            crate::firehose::writer::delete_post_gates(&mut tx, author, rkey).await?;
                        }
                    }
                    Some(NSID_POST_PRIVATE) => self.writer.private().delete_post_gates(&mut tx, post).await?,
                    _ => {}
                }
            }
            let answer = if outcome == "refused" { "refused" } else { answer.as_str() };
            let finished = sqlx::query(
                "UPDATE takedowns SET state = 'restored', last_answer = $3, last_error = NULL, waiting_since = NULL, \
                   changed_at = now(), updated_at = now() WHERE subject = $1 AND turn = $2 AND state = 'restoring'",
            )
            .bind(&row.subject)
            .bind(row.turn)
            .bind(answer)
            .execute(&mut *tx)
            .await?
            .rows_affected()
                > 0;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(finished)
        };
        if run.await.map_err(|e| e.to_string())? {
            metrics::counter!(METRIC_RESTORES, "kind" => kind, "outcome" => outcome).increment(1);
        }
        Ok(())
    }

    async fn abandon(&self, row: &Row, error: &str, answer: RestoreAnswer) -> Result<(), String> {
        let n = sqlx::query(
            "UPDATE takedowns SET state = 'abandoned', last_error = $3, last_answer = $4, changed_at = now(), updated_at = now() \
             WHERE subject = $1 AND turn = $2 AND state = 'restoring'",
        )
        .bind(&row.subject)
        .bind(row.turn)
        .bind(error)
        .bind(answer.as_str())
        .execute(&self.pool)
        .await
        .map_err(|e| e.to_string())?
        .rows_affected();
        if n > 0 {
            let kind = if super::record_subject(&row.subject) { "uri" } else { "did" };
            metrics::counter!(METRIC_RESTORES, "kind" => kind, "outcome" => "abandoned").increment(1);
            tracing::warn!(event = "moderation_takedown_restore_abandoned", subject = %super::log_subject(&row.subject), error, "a restore gave up on the PDS");
        }
        Ok(())
    }

    /// Back a row off, keeping `waiting_since` as given, with `answer` the
    /// word kept in `last_answer`: the PDS's answer, or [`FAILED`].
    async fn back_off(&self, row: &Row, error: &str, answer: Option<&'static str>, waiting_since: Option<DateTime<Utc>>) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE takedowns SET attempts = attempts + 1, not_before = now() + make_interval(secs => $3), last_error = $4, \
               last_answer = COALESCE($5, last_answer), waiting_since = $6, updated_at = now() \
             WHERE subject = $1 AND turn = $2 AND state = $7",
        )
        .bind(&row.subject)
        .bind(row.turn)
        .bind(f64::from(u32::try_from(backoff(row.attempts).num_seconds()).unwrap_or(3600)))
        .bind(error)
        .bind(answer)
        .bind(waiting_since)
        .bind(&row.state)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Delete `restored` and `abandoned` rows older than 7 days.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn sweep(&self) -> Result<u64, sqlx::Error> {
        Ok(sqlx::query("DELETE FROM takedowns WHERE state IN ('restored', 'abandoned') AND changed_at < now() - interval '7 days'")
            .execute(&self.pool)
            .await?
            .rows_affected())
    }
}

async fn finish_sql(conn: &mut sqlx::PgConnection, row: &Row, state: &str, answer: RestoreAnswer) -> Result<bool, sqlx::Error> {
    Ok(sqlx::query(
        "UPDATE takedowns SET state = $3, last_answer = $4, last_error = NULL, waiting_since = NULL, changed_at = now(), updated_at = now() \
         WHERE subject = $1 AND turn = $2 AND state = 'restoring'",
    )
    .bind(&row.subject)
    .bind(row.turn)
    .bind(state)
    .bind(answer.as_str())
    .execute(conn)
    .await?
    .rows_affected()
        > 0)
}

/// An answer in words, for `last_error`.
fn describe(fetched: &Fetched) -> String {
    match fetched {
        Fetched::Found => "found".to_string(),
        Fetched::RecordNotFound => "RecordNotFound".to_string(),
        Fetched::Negative { account: Some(status) } => format!("repo inactive ({status})"),
        Fetched::Negative { account: None } => "repo gone".to_string(),
        Fetched::Failed { message, .. } => message.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_a_minute_to_an_hour() {
        assert_eq!(backoff(0), TimeDelta::minutes(1));
        assert_eq!(backoff(1), TimeDelta::minutes(2));
        assert_eq!(backoff(5), TimeDelta::minutes(32));
        assert_eq!(backoff(6), TimeDelta::hours(1));
        assert_eq!(backoff(40), TimeDelta::hours(1));
    }

    #[test]
    fn uris_split_into_their_parts() {
        assert_eq!(parts("at://did:plc:a/app.bsky.feed.post/3k"), Some(("did:plc:a", "app.bsky.feed.post", "3k")));
        assert_eq!(parts("did:plc:a"), None);
        assert_eq!(parts("at://did:plc:a/app.bsky.feed.post"), None);
    }
}
