//! Two-phase purges (design-v2 §6.11.7).
//!
//! 1. **Marker step**, one short transaction: the `ScopeState` write guard,
//!    then the DID's **exclusive** advisory lock (waiting out in-flight
//!    writers that hold its shared lock); insert `purging_dids`; delete the
//!    membership/scope rows the kind requires; for a removed member, keep
//!    its appearance setting 7 days (private-appearance amendment 1);
//!    clear readiness; cancel the DID's jobs. After commit the in-memory
//!    sets follow.
//! 2. **Batched deletion** of the kind's deletion set, 10 000 rows per
//!    transaction, each under a read guard and the DID's shared lock. Never
//!    per-URI locks, never under the write guard.
//! 3. **Purge end**, one transaction: owner re-evaluation, delete the
//!    `purging_dids` row, reset readiness-capable jobs, and enqueue `authz`
//!    if the DID is still tracked.
//!
//! A purge interrupted by a crash leaves `purging_dids` set; `serve` resumes
//! the batches at startup ([`Purger::resume_all`]).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};

use super::membership::{Denial, upsert_denial};
pub use crate::invites::events::RemovalContext;
use super::scope_state::{PurgeKind, ScopeState};
use crate::db::ids::rev_value;
use crate::db::locks::{lock_did_exclusive, lock_dids_shared};
use crate::farsight::PurgeHook;
use crate::firehose::jobs::{self, Depth};
use crate::firehose::writer::SENTINEL_REV;
use crate::identity::AccountLifecycle;
use crate::private_tier::PrivateTier;
use crate::subscriptions::applier::Applier;
use crate::subscriptions::references::drop_member;
use crate::subscriptions::{jobs as list_sync, triggers};

/// Rows per deletion batch (§6.11.7).
pub const BATCH: i64 = 10_000;
/// The tables of an account's own PDS records and what derives from them
/// alone, with their keys. Keyed by ids; a post's search row and odd
/// references go with it, and so do any row's odd references.
const ACCOUNT_RECORD_TABLES: [(&str, &[&str]); 18] = [
    ("feed_items", &["originator", "is_repost", "src_rkey"]),
    ("posts", &["author", "rkey"]),
    ("member_post_refs", &["author", "rkey"]),
    ("likes", &["author", "rkey"]),
    ("reposts", &["author", "rkey"]),
    ("follows", &["author", "rkey"]),
    ("blocks", &["author", "rkey"]),
    // The newer record tables.
    ("lists", &["author", "rkey"]),
    ("list_items", &["author", "rkey"]),
    ("list_blocks", &["author", "rkey"]),
    ("list_optouts", &["author", "rkey"]),
    ("starter_packs", &["author", "rkey"]),
    ("labeler_services", &["author"]),
    ("actor_self_records", &["author", "coll"]),
    ("threadgates", &["author", "rkey"]),
    ("postgates", &["author", "rkey"]),
    ("nearhorizon_poll_posts", &["author", "rkey"]),
    // Derived counts follow their pack row.
    ("starter_pack_counts", &["author", "rkey"]),
];
/// Whether a member's active activity subscription holds `$1`: the
/// subscriber is a member and follows the subject (scope-recency design
/// §3.6).
const SUBSCRIPTION_HOLDS: &str = "SELECT EXISTS (SELECT 1 FROM activity_subscriptions a \
     JOIN members m ON m.did = a.subscriber_did \
     WHERE a.subject_did = $1 \
       AND EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = a.subscriber_did) \
                   AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = $1)))";
/// Re-attempt interval for a marker step blocked by a running purge.
pub const OVERLAP_RETRY: Duration = Duration::from_secs(10);

/// A purge failure.
#[derive(Debug, thiserror::Error)]
pub enum PurgeError {
    #[error("database: {0}")]
    Db(#[from] sqlx::Error),
    /// Another purge of this DID is running (§6.11.7 overlapping purges).
    #[error("a {0} purge of this DID is already running")]
    Busy(&'static str),
}

/// A condition the marker step checks inside its own transaction, under the
/// write guard and the DID's exclusive lock (membership design §3.2).
/// `Unjustified` is for an `out_of_scope` purge, the others for
/// `member_removed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkerGuard {
    /// None: `member remove`, `account_deleted`, `out_of_scope`.
    None,
    /// The daily scope sweep (scope-recency design §3.4): the DID leaves S
    /// only while nothing holds it: no member's write named it since the
    /// sweep began, it is not a member, its `scope_dids` row was not
    /// justified since `cutoff`, no member's follow inside the follow cap
    /// names it, and no member's active activity subscription does.
    Unjustified { cutoff: DateTime<Utc> },
    /// The never-ready expiry: the member is deleted only while it is
    /// still an `auto_enroll` or `invite` member, never ready, added before
    /// `cutoff`.
    Expiry { cutoff: DateTime<Utc> },
    /// `member deny`: the denial is written first, then the member, if
    /// any, deleted. With no member the denial commits alone.
    Deny(Denial),
}

/// What a guarded marker step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkerOutcome {
    /// The marker committed: the batches and the end must follow.
    Marked,
    /// The guard's condition did not hold: no `purging_dids` row, nothing
    /// cleared, nothing in memory changed, and nothing else runs. Under
    /// `Deny` the denial alone was committed.
    Skipped,
    /// `Unjustified` only: something still holds the DID, named here
    /// (`touched`, `member`, `refreshed`, `followed`, `subscribed`). As
    /// `Skipped`, nothing was written or changed.
    Held(&'static str),
}

/// The purge runner.
#[derive(Clone)]
pub struct Purger {
    pool: PgPool,
    scope: ScopeState,
    private: Arc<dyn PrivateTier>,
    /// `lists.sync_min_interval_secs`, for the list sync a purge end owes.
    sync_min_interval_secs: u32,
    /// Told when a purge removes a member's list references.
    applier: Option<Applier>,
    /// The `farsight` module's hook (§5.14.18.3), shared by every clone
    /// and set once. Empty, no hook runs.
    hook: Arc<OnceLock<PurgeHook>>,
    /// The system-accounts state: an `account_deleted` purge forgets the DID
    /// as an owner always and, on, as a listed account; locked, it keeps it.
    system_accounts: crate::system_accounts::State,
    /// The live settings: `invites.auto_disable_after`, read in a removal's
    /// marker.
    live: crate::admin::settings::LiveSettings,
}

impl Purger {
    #[must_use]
    pub fn new(pool: PgPool, scope: ScopeState, private: Arc<dyn PrivateTier>) -> Self {
        Self {
            pool,
            scope,
            private,
            sync_min_interval_secs: 600,
            applier: None,
            hook: Arc::default(),
            system_accounts: crate::system_accounts::State::Off,
            live: crate::admin::settings::LiveSettings::default(),
        }
    }

    /// Read the invite settings from `live`, the values the admin UI swaps.
    #[must_use]
    pub fn with_live(mut self, live: crate::admin::settings::LiveSettings) -> Self {
        self.live = live;
        self
    }

    /// The live settings it reads.
    #[must_use]
    pub fn live(&self) -> &crate::admin::settings::LiveSettings {
        &self.live
    }

    /// Set the applier to tell when a purge removes a member's list
    /// references.
    #[must_use]
    pub fn with_applier(mut self, applier: Applier) -> Self {
        self.applier = Some(applier);
        self
    }

    /// Set the system-accounts keys (system-accounts design §6).
    #[must_use]
    pub fn with_system_accounts(mut self, state: crate::system_accounts::State) -> Self {
        self.system_accounts = state;
        self
    }

    /// Set the hook the marker step runs at its tail. Only the first
    /// call counts.
    pub fn set_hook(&self, hook: PurgeHook) {
        let _ = self.hook.set(hook);
    }

    /// Set `lists.sync_min_interval_secs`.
    #[must_use]
    pub fn with_sync_min_interval_secs(mut self, secs: u32) -> Self {
        self.sync_min_interval_secs = secs;
        self
    }

    /// Run a whole purge. A purge of the same kind already in progress is
    /// resumed; one of another kind is [`PurgeError::Busy`].
    ///
    /// # Errors
    ///
    /// Database errors (the purge resumes at the next attempt or startup).
    pub async fn purge(&self, did: &str, kind: PurgeKind) -> Result<(), PurgeError> {
        match self.marker(did, kind).await {
            Ok(()) => {}
            Err(PurgeError::Busy(running)) if running == kind.as_str() => {}
            Err(e) => return Err(e),
        }
        self.run_batches(did, kind).await?;
        #[cfg(any(test, feature = "testing"))]
        crate::test_support::hooks::pause(crate::test_support::hooks::PURGE_BEFORE_END, did).await;
        self.end(did).await
    }

    /// Run a whole purge whose marker checks `guard` (membership design
    /// §3.2): the batches and the end run only after [`MarkerOutcome::Marked`].
    /// A running purge of the DID, of any kind, is [`PurgeError::Busy`]: the
    /// guard was not applied, so nothing is resumed.
    ///
    /// # Errors
    ///
    /// Database errors (a marked purge resumes at the next startup).
    pub async fn purge_guarded(&self, did: &str, kind: PurgeKind, guard: &MarkerGuard) -> Result<MarkerOutcome, PurgeError> {
        if *guard == MarkerGuard::None {
            self.purge(did, kind).await?;
            return Ok(MarkerOutcome::Marked);
        }
        let outcome = self.marker_guarded(did, kind, guard).await?;
        if outcome != MarkerOutcome::Marked {
            return Ok(outcome);
        }
        self.run_batches(did, kind).await?;
        self.end(did).await?;
        Ok(MarkerOutcome::Marked)
    }

    /// Run a purge, re-attempting the marker every 10 s while another kind
    /// of purge of the DID runs (§6.11.7).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn purge_waiting(&self, did: &str, kind: PurgeKind) -> Result<(), PurgeError> {
        loop {
            match self.purge(did, kind).await {
                Err(PurgeError::Busy(_)) => tokio::time::sleep(OVERLAP_RETRY).await,
                other => return other,
            }
        }
    }

    /// What still holds `did` in S, read under the write guard and the DID's
    /// exclusive lock (scope-recency design §3.4): `None` when nothing does.
    /// No writer transaction and no subscription write is open while the
    /// write guard is held, so every committed hold is visible here.
    async fn still_held(&self, conn: &mut PgConnection, did: &str, cutoff: DateTime<Utc>) -> Result<Option<&'static str>, sqlx::Error> {
        if self.scope.is_touched(did) {
            return Ok(Some("touched"));
        }
        let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
            .bind(did)
            .fetch_one(&mut *conn)
            .await?;
        if member {
            return Ok(Some("member"));
        }
        let justified: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT justified_at FROM scope_dids WHERE did = $1")
            .bind(did)
            .fetch_optional(&mut *conn)
            .await?;
        if justified.is_none_or(|at| at >= cutoff) {
            return Ok(Some("refreshed"));
        }
        let policy = self.scope.policy();
        if super::policy::grows_on_follow(policy) {
            // Some member follows the DID with fewer than the cap of its
            // follows before that one, in the sweep's order.
            let followed: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM follows f JOIN dids fa ON fa.id = f.author JOIN members m ON m.did = fa.did \
                 WHERE f.subject = (SELECT id FROM dids WHERE did = $1) \
                   AND (SELECT count(*) FROM follows e WHERE e.author = f.author \
                          AND (e.created_at, e.author, e.rkey) < (f.created_at, f.author, f.rkey)) < $2)",
            )
            .bind(did)
            .bind(i64::from(self.scope.max_follow_scope_per_member()))
            .fetch_one(&mut *conn)
            .await?;
            if followed {
                return Ok(Some("followed"));
            }
        }
        if super::policy::holds_on_subscription(policy) {
            let subscribed: bool = sqlx::query_scalar(SUBSCRIPTION_HOLDS)
                .bind(did)
                .fetch_one(&mut *conn)
                .await?;
            if subscribed {
                return Ok(Some("subscribed"));
            }
        }
        Ok(None)
    }

    /// The marker step.
    ///
    /// # Errors
    ///
    /// [`PurgeError::Busy`] when a purge of the DID is running; database errors.
    pub async fn marker(&self, did: &str, kind: PurgeKind) -> Result<(), PurgeError> {
        self.marker_guarded(did, kind, &MarkerGuard::None).await.map(|_| ())
    }

    /// The marker step under `guard` (membership design §3.2). With a guard
    /// the order is: the `Busy` check; the denial (`Deny` only); the
    /// conditional `members` delete; and only when it deleted a row, the
    /// `purging_dids` insert and the rest of the marker. When it deleted
    /// none, `Expiry` rolls back and `Deny` commits the denial alone; both
    /// are [`MarkerOutcome::Skipped`].
    ///
    /// # Errors
    ///
    /// [`PurgeError::Busy`] when a purge of the DID is running; database errors.
    pub async fn marker_guarded(&self, did: &str, kind: PurgeKind, guard: &MarkerGuard) -> Result<MarkerOutcome, PurgeError> {
        let ctx = match (guard, kind) {
            (MarkerGuard::Deny(d), _) => RemovalContext::denied(Some(&d.denied_by)),
            (MarkerGuard::None, PurgeKind::MemberRemoved) => RemovalContext::removed(None),
            _ => RemovalContext::default(),
        };
        self.marker_with(did, kind, guard, &ctx).await
    }

    /// [`Self::marker_guarded`] with the removal's context: whether a
    /// member's leaving is a sanction for their inviter, and who did it.
    ///
    /// # Errors
    ///
    /// [`PurgeError::Busy`] when a purge of the DID is running; database errors.
    pub async fn marker_with(&self, did: &str, kind: PurgeKind, guard: &MarkerGuard, ctx: &RemovalContext) -> Result<MarkerOutcome, PurgeError> {
        debug_assert!(
            match guard {
                MarkerGuard::None => true,
                MarkerGuard::Unjustified { .. } => kind == PurgeKind::OutOfScope,
                MarkerGuard::Expiry { .. } | MarkerGuard::Deny(_) => kind == PurgeKind::MemberRemoved,
            },
            "Unjustified is for out_of_scope, the other guards for member_removed"
        );
        // In full, a deleted account outside every in-memory set is purged
        // without the scope write guard: deletions are network-sized.
        if kind == PurgeKind::AccountDeleted && *guard == MarkerGuard::None {
            let untracked = {
                let sets = self.scope.read_guard().await;
                sets.public.breadth == crate::indexing::Breadth::Full
                    && !sets.is_tracked(did)
                    && !sets.in_scope(did)
                    && !sets.is_restored(did)
                    && !sets.candidates.contains_key(did)
                    && sets.purge_kind(did).is_none()
            };
            if untracked {
                return self.marker_unguarded(did).await;
            }
        }
        let mut sets = self.scope.write_guard().await;
        let mut tx = self.pool.begin().await?;
        lock_did_exclusive(&mut tx, did).await?;
        let running: Option<String> = sqlx::query_scalar("SELECT kind FROM purging_dids WHERE did = $1")
            .bind(did)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(running) = running {
            let running = PurgeKind::parse(&running).map_or("unknown", PurgeKind::as_str);
            return Err(PurgeError::Busy(running));
        }
        // The membership that may end here, read under the exclusive lock
        // and the write guard, so it cannot change before the delete.
        let added_at: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT added_at FROM members WHERE did = $1")
            .bind(did)
            .fetch_optional(&mut *tx)
            .await?;
        // Whether this step deleted a `members` row: the hook's question.
        let mut member_removed = false;
        match guard {
            MarkerGuard::None => {}
            MarkerGuard::Unjustified { cutoff } => {
                if let Some(hold) = self.still_held(&mut tx, did, *cutoff).await? {
                    tx.rollback().await?;
                    return Ok(MarkerOutcome::Held(hold));
                }
            }
            MarkerGuard::Expiry { cutoff } => {
                let gone = sqlx::query(
                    "DELETE FROM members WHERE did = $1 AND source IN ('auto_enroll', 'invite') AND first_ready_at IS NULL AND added_at < $2",
                )
                .bind(did)
                .bind(cutoff)
                .execute(&mut *tx)
                .await?;
                if gone.rows_affected() == 0 {
                    tx.rollback().await?;
                    return Ok(MarkerOutcome::Skipped);
                }
                member_removed = true;
            }
            MarkerGuard::Deny(denial) => {
                upsert_denial(&mut tx, denial).await?;
                let gone = sqlx::query("DELETE FROM members WHERE did = $1").bind(did).execute(&mut *tx).await?;
                if gone.rows_affected() == 0 {
                    crate::invites::events::denied_after_leaving(&mut tx, did, ctx.by.as_deref()).await?;
                    tx.commit().await?;
                    return Ok(MarkerOutcome::Skipped);
                }
                member_removed = true;
            }
        }
        sqlx::query("INSERT INTO purging_dids (did, kind) VALUES ($1, $2)")
            .bind(did)
            .bind(kind.as_str())
            .execute(&mut *tx)
            .await?;
        match kind {
            // Under a guard the row is already gone.
            PurgeKind::MemberRemoved if *guard == MarkerGuard::None => {
                let gone = sqlx::query("DELETE FROM members WHERE did = $1").bind(did).execute(&mut *tx).await?;
                member_removed = gone.rows_affected() > 0;
            }
            PurgeKind::MemberRemoved => {}
            PurgeKind::AccountDeleted => {
                for table in ["members", "scope_dids", "sync_state"] {
                    let gone = sqlx::query(&format!("DELETE FROM {table} WHERE did = $1"))
                        .bind(did)
                        .execute(&mut *tx)
                        .await?;
                    member_removed |= table == "members" && gone.rows_affected() > 0;
                }
                // Every Refract row of the DID (refract design §4.3).
                crate::refract::forget_account(&mut tx, did).await?;
                // Its system-account list, and its place on others' lists
                // (system-accounts design §6), with the marker.
                crate::system_accounts::forget_account(&mut tx, did, &self.system_accounts).await?;
            }
            PurgeKind::OutOfScope => {
                sqlx::query("DELETE FROM scope_dids WHERE did = $1").bind(did).execute(&mut *tx).await?;
            }
            // A taken-down account stays a member, in S, with its sync
            // state and identity.
            PurgeKind::TakenDown => {}
        }
        // Rule 4 (§4.3): someone who stops being a member references no
        // list. The lists it referenced are marked, and the list phase
        // releases those nobody else references.
        let dropped = match kind {
            PurgeKind::MemberRemoved | PurgeKind::AccountDeleted => drop_member(&mut tx, did).await?,
            PurgeKind::OutOfScope | PurgeKind::TakenDown => false,
        };
        // A departed member's client settings go with its `members` row.
        if matches!(kind, PurgeKind::MemberRemoved | PurgeKind::AccountDeleted) {
            crate::xrpc::handlers::settings::forget(&mut tx, did).await?;
            crate::xrpc::handlers::music::forget(&mut tx, did).await?;
        }
        // A deleted account's verification records, issued or received.
        if kind == PurgeKind::AccountDeleted {
            crate::verification::forget(&mut tx, did).await?;
            // Its remembered addresses and returning-account flags, as
            // the flagged account and as the banned one: personal data.
            crate::host_bans::addresses::forget(&mut tx, did).await?;
        }
        // Invites: a member who leaves loses its unused codes and ends its
        // lineage row, its inviter charged for a sanction; a deleted
        // account's handle leaves its lineage rows.
        if let Some(added_at) = added_at.filter(|_| member_removed) {
            let auto = self.live.load().invites.auto_disable_after;
            let ctx = if kind == PurgeKind::AccountDeleted { RemovalContext::default() } else { ctx.clone() };
            crate::invites::events::on_left(&mut tx, did, added_at, &ctx, auto).await?;
        }
        if kind == PurgeKind::AccountDeleted {
            crate::invites::events::scrub_deleted(&mut tx, did).await?;
        }
        // A removed member's own settings kept for it, in the transaction
        // that deleted its `members` row, so no caller sees the row gone
        // with nothing kept (private-appearance amendment 1 §4.1). Account
        // deletion keeps nothing.
        if kind == PurgeKind::MemberRemoved && member_removed {
            self.private.retain_appearance(&mut tx, did).await?;
        }
        // Readiness, for every kind but a takedown: a taken-down member
        // reads as a member until its takedown ends.
        if kind != PurgeKind::TakenDown {
            self.private.clear_owner_readiness(&mut tx, did).await?;
            sqlx::query("UPDATE members SET ready_at = NULL WHERE did = $1")
                .bind(did)
                .execute(&mut *tx)
                .await?;
        }
        // A new generation (§II-5.10): a run cancelled here can settle
        // nothing, even once a later insert has queued its row again.
        sqlx::query(
            "UPDATE backfill_jobs SET state = 'cancelled', generation = generation + 1, updated_at = now() \
             WHERE did = $1 AND state IN ('queued', 'running')",
        )
        .bind(did)
        .execute(&mut *tx)
        .await?;
        // The follow-verification flag, after the jobs as every writer
        // orders them (following-audience design §3.3). For
        // `account_deleted` the row is already gone.
        crate::firehose::writer::clear_follows_verified(&mut tx, did).await?;
        tx.commit().await?;

        sets.purging.insert(did.to_string(), kind);
        match kind {
            PurgeKind::AccountDeleted => {
                sets.members.remove(did);
                sets.scope.remove(did);
                sets.private_owners.remove(did);
                sets.member_follows.remove(did);
                std::sync::Arc::make_mut(&mut sets.restored).remove(did);
                sets.candidates.remove(did);
                std::sync::Arc::make_mut(&mut sets.refract_hidden).forget(did);
            }
            PurgeKind::MemberRemoved => {
                sets.members.remove(did);
                sets.member_follows.remove(did);
            }
            PurgeKind::OutOfScope => {
                sets.scope.remove(did);
                sets.private_owners.remove(did);
            }
            PurgeKind::TakenDown => {}
        }
        drop(sets);
        if let Some(applier) = &self.applier {
            // What waited on a sync for this member waits no longer.
            if matches!(kind, PurgeKind::MemberRemoved | PurgeKind::AccountDeleted) {
                applier.forget_member(did);
            }
            if dropped {
                applier.signal();
            }
        }
        // After the commit and after the guard is dropped: the hook waits
        // on a lock nothing holding the guard may wait on. It returns
        // nothing, so it cannot fail this step.
        if matches!(kind, PurgeKind::MemberRemoved | PurgeKind::AccountDeleted)
            && let Some(hook) = self.hook.get()
        {
            hook.run(did, kind == PurgeKind::AccountDeleted, member_removed).await;
        }
        tracing::info!(event = "purge_marked", did, kind = kind.as_str(), "purge marker committed");
        Ok(MarkerOutcome::Marked)
    }

    /// The `account_deleted` marker of a DID in no in-memory set, in full:
    /// the DID's exclusive lock, then the concurrent marker, then the
    /// marker row's commit. A writer re-reads the marker after its DID locks,
    /// so none past its lock step has missed it; a rollback removes it.
    async fn marker_unguarded(&self, did: &str) -> Result<MarkerOutcome, PurgeError> {
        let markers = std::sync::Arc::clone(&self.scope.read_guard().await.full.purge_markers);
        let mut tx = self.pool.begin().await?;
        lock_did_exclusive(&mut tx, did).await?;
        let running: Option<String> = sqlx::query_scalar("SELECT kind FROM purging_dids WHERE did = $1")
            .bind(did)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(running) = running {
            let running = PurgeKind::parse(&running).map_or("unknown", PurgeKind::as_str);
            return Err(PurgeError::Busy(running));
        }
        markers.insert(did);
        #[cfg(any(test, feature = "testing"))]
        crate::test_support::hooks::pause(crate::test_support::hooks::PURGE_AFTER_MARKER_MAP, did).await;
        let committed = async {
            sqlx::query("INSERT INTO purging_dids (did, kind) VALUES ($1, $2)")
                .bind(did)
                .bind(PurgeKind::AccountDeleted.as_str())
                .execute(&mut *tx)
                .await?;
            crate::refract::forget_account(&mut tx, did).await?;
            crate::system_accounts::forget_account(&mut tx, did, &self.system_accounts).await?;
            crate::invites::events::scrub_deleted(&mut tx, did).await?;
            sqlx::query(
                "UPDATE backfill_jobs SET state = 'cancelled', generation = generation + 1, updated_at = now() \
                 WHERE did = $1 AND state IN ('queued', 'running')",
            )
            .bind(did)
            .execute(&mut *tx)
            .await?;
            tx.commit().await
        }
        .await;
        if let Err(error) = committed {
            markers.remove(did);
            return Err(error.into());
        }
        tracing::debug!(event = "purge_marked", did, kind = "account_deleted", unguarded = true, "purge marker set");
        Ok(MarkerOutcome::Marked)
    }

    /// Delete the kind's deletion set in batches until nothing is left.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn run_batches(&self, did: &str, kind: PurgeKind) -> Result<u64, PurgeError> {
        let mut total = 0;
        loop {
            let guard = self.scope.read_guard().await;
            // Read per batch: a switch between batches decides the rest.
            let off_rule = guard.public.mode.off_rule();
            let mut tx = self.pool.begin().await?;
            lock_dids_shared(&mut tx, &[did.to_string()]).await?;
            let n = self.batch(&mut tx, did, kind, off_rule).await?;
            tx.commit().await?;
            drop(guard);
            total += n;
            if n == 0 {
                break;
            }
        }
        if kind == PurgeKind::AccountDeleted {
            total += self.delete_account_counts(did).await?;
        }
        tracing::info!(event = "purge_batches_done", did, kind = kind.as_str(), rows = total, "purge deletion finished");
        Ok(total)
    }

    /// A deleted account's counts, after its records' deletes committed
    /// their changes to the count log: after a settle, in a short
    /// transaction under the counts lock, the row and its pending log rows.
    async fn delete_account_counts(&self, did: &str) -> Result<u64, sqlx::Error> {
        crate::counts::settle_or_go_on(&self.pool, "a purge's counts").await;
        let guard = self.scope.read_guard().await;
        let mut tx = self.pool.begin().await?;
        lock_dids_shared(&mut tx, &[did.to_string()]).await?;
        crate::counts::lock(&mut tx).await?;
        let n = sqlx::query(
            "WITH k AS (SELECT id FROM dids WHERE did = $1), \
             lg AS (DELETE FROM count_log l USING k WHERE l.kind BETWEEN 5 AND 7 AND l.a = k.id) \
             DELETE FROM actor_counts WHERE id IN (SELECT id FROM k)",
        )
        .bind(did)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        drop(guard);
        Ok(n)
    }

    /// One batch: up to [`BATCH`] rows per statement, returning the rows
    /// deleted by this transaction. `off_rule` is the public-indexing mode's
    /// off rule as this batch's guard read it.
    async fn batch(
        &self,
        conn: &mut PgConnection,
        did: &str,
        kind: PurgeKind,
        off_rule: bool,
    ) -> Result<u64, sqlx::Error> {
        let mut n = 0;
        match kind {
            PurgeKind::AccountDeleted => {
                for (table, keys) in ACCOUNT_RECORD_TABLES {
                    let own = if table == "feed_items" { "t.originator" } else { "t.author" };
                    n += delete_keys_batch(conn, table, keys, &format!("{own} = (SELECT id FROM dids WHERE did = $1)"), did).await?;
                }
                // Pronouns and plural records.
                n += delete_batch(conn, "plural_records", "uri", "did = $1", did).await?;
                n += delete_batch(conn, "notifications", "id", "author_did = $1 OR recipient_did = $1", did).await?;
                n += delete_batch(conn, "mutes", "ctid", "viewer_did = $1", did).await?;
                n += viewer_private_batch(conn, did).await?;
                n += remembered_batch(conn, did, "viewer_did = $1 OR other_did = $1").await?;
                // Subscriptions others hold on the deleted account go too.
                n += delete_batch(conn, "activity_subscriptions", "ctid", "subject_did = $1", did).await?;
                n += sqlx::query("DELETE FROM notification_seen WHERE did = $1")
                    .bind(did)
                    .execute(&mut *conn)
                    .await?
                    .rows_affected();
                // The identity row stays (account_status = 'deleted'); its
                // authored profile goes.
                n += sqlx::query(
                    "UPDATE actors SET display_name = NULL, description = NULL, avatar_cid = NULL, \
                     banner_cid = NULL, profile_record = NULL, profile_rev = NULL, profile_cid = NULL, \
                     pronouns = NULL, website = NULL, joined_via_starter_pack_uri = NULL, \
                     joined_via_starter_pack_cid = NULL, profile_created_at = NULL, self_labels = NULL \
                     WHERE id = (SELECT id FROM dids WHERE did = $1) AND profile_record IS NOT NULL",
                )
                .bind(did)
                .execute(&mut *conn)
                .await?
                .rows_affected();
                // Its public poll votes and counted votes.
                n += crate::private_tier::polls::purge_public_votes(conn, did).await?;
                n += self.private.purge_did_batch(conn, did, BATCH).await?;
            }
            PurgeKind::OutOfScope => {
                n += self.private.purge_out_of_scope_batch(conn, did, BATCH).await?;
            }
            // A moderation service's takedown: the copies of the account's
            // PDS records, and nothing only Prism holds.
            PurgeKind::TakenDown => {
                for (table, keys) in ACCOUNT_RECORD_TABLES {
                    let own = if table == "feed_items" { "t.originator" } else { "t.author" };
                    n += delete_keys_batch(conn, table, keys, &format!("{own} = (SELECT id FROM dids WHERE did = $1)"), did).await?;
                }
                n += delete_batch(conn, "plural_records", "uri", "did = $1", did).await?;
                // The copies of its list items held for subscribers; the
                // lists' rows stay, with no purpose and no rev mark.
                n += delete_batch(conn, "subscribed_list_items", "uri", "owner_did = $1", did).await?;
                n += sqlx::query(
                    "UPDATE subscribed_lists SET purpose = NULL, purpose_rev = NULL \
                     WHERE owner_did = $1 AND (purpose IS NOT NULL OR purpose_rev IS NOT NULL)",
                )
                .bind(did)
                .execute(&mut *conn)
                .await?
                .rows_affected();
                // Its profile, with no rev mark; the identity row stays.
                n += sqlx::query(
                    "UPDATE actors SET display_name = NULL, description = NULL, avatar_cid = NULL, \
                     banner_cid = NULL, profile_record = NULL, profile_rev = NULL, profile_cid = NULL, \
                     pronouns = NULL, website = NULL, joined_via_starter_pack_uri = NULL, \
                     joined_via_starter_pack_cid = NULL, profile_created_at = NULL, self_labels = NULL \
                     WHERE id = (SELECT id FROM dids WHERE did = $1) AND (profile_record IS NOT NULL OR profile_rev IS NOT NULL)",
                )
                .bind(did)
                .execute(&mut *conn)
                .await?
                .rows_affected();
                n += crate::private_tier::polls::purge_public_votes(conn, did).await?;
                n += self.private.purge_taken_down_batch(conn, did, BATCH).await?;
            }
            PurgeKind::MemberRemoved => {
                n += delete_batch(conn, "mutes", "ctid", "viewer_did = $1", did).await?;
                n += viewer_private_batch(conn, did).await?;
                n += remembered_batch(conn, did, "viewer_did = $1").await?;
                n += sqlx::query("DELETE FROM notification_seen WHERE did = $1")
                    .bind(did)
                    .execute(&mut *conn)
                    .await?
                    .rows_affected();
                n += delete_batch(conn, "notifications", "id", "recipient_did = $1", did).await?;
                n += delete_batch(conn, "refract_notifications", "id", "recipient_did = $1", did).await?;
                // A non-member's posts have no references (public-indexing
                // design §4.1).
                n += delete_graph_batch(conn, "member_post_refs", "t.author = (SELECT id FROM dids WHERE did = $1)", did).await?;
                n += member_removed_public_batch(conn, did).await?;
                if off_rule {
                    n += member_removed_off_batch(conn, did).await?;
                }
                n += self.private.purge_member_removed_batch(conn, did, BATCH).await?;
            }
        }
        Ok(n)
    }

    /// Purge end (§6.11.7).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn end(&self, did: &str) -> Result<(), PurgeError> {
        let guard = self.scope.read_guard().await;
        let was_owner = guard.is_owner(did);
        // While a moderation service's takedown of the DID stands, nothing
        // is fetched again: the takedown's end does that.
        let taken_down = guard.takedowns.refuses(did);
        let mut tx = self.pool.begin().await?;
        let applied = self.private.reevaluate_owner(&mut tx, did).await?;
        sqlx::query("DELETE FROM purging_dids WHERE did = $1")
            .bind(did)
            .execute(&mut *tx)
            .await?;
        // Rule 4 (§4.3): while the marker stood nothing the DID did to its
        // lists was copied, so a DID that still owns a subscribed list is
        // owed a list sync, at high priority: a reference may wait on it.
        // Its owner row is taken before any job row.
        let requested = !taken_down && triggers::request_if_active(&mut tx, did, list_sync::HIGH, self.sync_min_interval_secs).await?;
        let owned_lists: Vec<String> = if taken_down {
            sqlx::query_scalar("SELECT list_uri FROM subscribed_lists WHERE owner_did = $1").bind(did).fetch_all(&mut *tx).await?
        } else {
            Vec::new()
        };
        // The pairs of the references owed a run to the DID's active lists,
        // for its waiting set once the enqueue commits (design-v4 §4.3
        // "Fair claims"). The DID is the owner here, not the member.
        let owed: Vec<(String, String)> = if requested && self.applier.is_some() {
            sqlx::query_as(
                "SELECT DISTINCT r.member_did, r.source FROM subscribed_lists l JOIN list_references r ON r.list_uri = l.list_uri \
                 WHERE l.owner_did = $1 AND l.state = 'active' AND r.admitted AND NOT r.effective AND r.unlisted_at IS NULL",
            )
            .bind(did)
            .fetch_all(&mut *tx)
            .await?
        } else {
            Vec::new()
        };
        sqlx::query(
            "UPDATE backfill_jobs SET state = 'queued', generation = generation + 1, not_before = now(), updated_at = now() \
             WHERE did = $1 AND depth IN ('member', 'private', 'authz') AND state IN ('queued', 'running')",
        )
        .bind(did)
        .execute(&mut *tx)
        .await?;
        let is_member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
            .bind(did)
            .fetch_one(&mut *tx)
            .await?;
        let is_owner = (was_owner || applied.owners_joined.iter().any(|d| d == did))
            && !applied.owners_left.iter().any(|d| d == did);
        if (is_member || is_owner) && !taken_down {
            jobs::enqueue(&mut tx, did, Depth::Authz).await?;
        }
        // The marker cancelled every job of the DID, Refract's too
        // (refract design §4.3): a DID in R-live has its history fetched
        // again.
        if guard.is_restored(did) && !taken_down {
            jobs::enqueue(&mut tx, did, Depth::Refract).await?;
        }
        tx.commit().await?;
        // Still under the read guard, so no member's marker step falls
        // between the read and the add; a member being purged is skipped.
        // Each add refreshes the pair's time.
        if let Some(applier) = &self.applier {
            for (member, source) in &owed {
                if guard.purge_kind(member).is_none() {
                    applier.waiting().add(did, member, source);
                }
            }
        }
        let in_memory = guard.purge_kind(did).is_some();
        let markers = std::sync::Arc::clone(&guard.full.purge_markers);
        drop(guard);

        // An unguarded marker ends without the write guard, unless a restart
        // loaded it into the sets or owners changed.
        let unguarded = markers.contains(did);
        markers.remove(did);
        if unguarded && !in_memory && applied.owners_joined.is_empty() && applied.owners_left.is_empty() {
            tracing::info!(event = "purge_ended", did, tracked = is_member || is_owner, "purge finished");
            return Ok(());
        }
        let mut sets = self.scope.write_guard().await;
        sets.purging.remove(did);
        for d in applied.owners_joined {
            sets.private_owners.insert(d);
        }
        for d in &applied.owners_left {
            sets.private_owners.remove(d);
        }
        drop(sets);
        // The copies of a taken-down owner's lists went: their counts are
        // read again, as after the copy rule's commit.
        if let Err(error) = self.scope.refresh_subscribed(&self.pool, &owned_lists).await {
            tracing::warn!(event = "subscribed_counts_refresh_failed", %error, "re-reading subscribed list counts failed");
        }
        tracing::info!(event = "purge_ended", did, tracked = is_member || is_owner, "purge finished");
        Ok(())
    }

    /// Resume every purge left in `purging_dids` (startup).
    ///
    /// # Errors
    ///
    /// Database errors reading the list; individual purges log and continue.
    pub async fn resume_all(&self) -> Result<usize, sqlx::Error> {
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT did, kind FROM purging_dids ORDER BY started_at")
            .fetch_all(&self.pool)
            .await?;
        let mut resumed = 0;
        for (did, kind) in rows {
            let Some(kind) = PurgeKind::parse(&kind) else {
                continue;
            };
            let result = async {
                self.run_batches(&did, kind).await?;
                self.end(&did).await
            }
            .await;
            match result {
                Ok(()) => resumed += 1,
                Err(error) => tracing::warn!(event = "purge_resume_failed", did, %error, "resuming purge failed"),
            }
        }
        Ok(resumed)
    }
}

/// One batch over the AppView-private tables design-v3 added (§3.1): state a
/// member's own calls wrote, deleted by the `member_removed` and
/// `account_deleted` purges.
async fn viewer_private_batch(conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
    let mut n = 0;
    for (table, predicate) in [
        ("list_mutes", "viewer_did = $1"),
        ("thread_mutes", "viewer_did = $1"),
        ("bookmarks", "viewer_did = $1"),
        ("drafts", "owner_did = $1"),
        ("activity_subscriptions", "subscriber_did = $1"),
        ("notification_preferences_v2", "did = $1"),
    ] {
        n += delete_batch(conn, table, "ctid", predicate, did).await?;
    }
    Ok(n)
}

/// One batch over the remembered blocks (§5.14.18.3): the net behind the
/// hook, for a hook whose delete failed and for a crash before it. The
/// table holds DIDs in Farsight's canonical form, which `members.did` may
/// spell otherwise, so that form is bound here.
async fn remembered_batch(conn: &mut PgConnection, did: &str, predicate: &str) -> Result<u64, sqlx::Error> {
    let canonical = crate::farsight::did::canonical(did).unwrap_or_else(|| did.to_string());
    delete_batch(conn, "learned_inbound_blocks", "ctid", predicate, &canonical).await
}

/// `DELETE FROM table WHERE key IN (SELECT key … LIMIT BATCH)`.
async fn delete_batch(
    conn: &mut PgConnection,
    table: &str,
    key: &str,
    predicate: &str,
    did: &str,
) -> Result<u64, sqlx::Error> {
    let sql = format!(
        "DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {table} WHERE {predicate} LIMIT {BATCH})"
    );
    Ok(sqlx::query(&sql).bind(did).execute(conn).await?.rows_affected())
}

/// [`delete_batch`] for a table keyed by `(author, rkey)` (posts, likes,
/// reposts, follows, blocks, the v3 record tables); `predicate` names the
/// table `t`.
async fn delete_graph_batch(conn: &mut PgConnection, table: &str, predicate: &str, did: &str) -> Result<u64, sqlx::Error> {
    delete_keys_batch(conn, table, &["author", "rkey"], predicate, did).await
}

/// [`delete_batch`] for a table keyed by the columns `keys`; `predicate`
/// names the table `t`.
async fn delete_keys_batch(conn: &mut PgConnection, table: &str, keys: &[&str], predicate: &str, did: &str) -> Result<u64, sqlx::Error> {
    let selected: Vec<String> = keys.iter().map(|k| format!("t.{k}")).collect();
    let sql = format!(
        "DELETE FROM {table} WHERE ({}) IN (SELECT {} FROM {table} t WHERE {predicate} LIMIT {BATCH})",
        keys.join(", "),
        selected.join(", ")
    );
    Ok(sqlx::query(&sql).bind(did).execute(conn).await?.rows_affected())
}

/// Class-M public rows admitted only because `did` was a member (§6.11.7):
/// rule-2 interactions on its content by authors outside S, inbound-block
/// sentinel rows, and every block and list block with no member side left
/// (member-blocks-only design §7). A post that also names another current
/// member as parent, root or quote author stays.
async fn member_removed_public_batch(conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
    // A restored DID's interactions with the member stay: the restored rule
    // admits them (refract design §5.4).
    // Every table names its accounts by id; `ta` and `ts` are the author's
    // and subject's DID rows.
    let graph_out_of_scope = "NOT EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = ta.did) \
        AND NOT EXISTS (SELECT 1 FROM refract_dids rf WHERE rf.did = ta.did AND rf.state IN ('restored', 'grace'))";
    let mut n = 0;
    // Reposts of a removed member in R are kept by the restored-subject
    // rule (refract-reposts design §4).
    let subject_in_r = "EXISTS (SELECT 1 FROM refract_dids rf WHERE rf.did = $1 AND rf.state IN ('restored', 'grace'))";
    for table in ["likes", "reposts"] {
        let spare = if table == "reposts" { format!(" AND NOT {subject_in_r}") } else { String::new() };
        let sql = format!(
            "DELETE FROM {table} WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM {table} t JOIN dids ta ON ta.id = t.author \
             WHERE t.subj_author = (SELECT id FROM dids WHERE did = $1) AND {graph_out_of_scope}{spare} LIMIT {BATCH})"
        );
        n += sqlx::query(&sql).bind(did).execute(&mut *conn).await?.rows_affected();
    }
    // A post's references name their authors by id (an odd one too, when
    // its authority is a valid DID).
    let other_member = |col: &str| {
        format!("EXISTS (SELECT 1 FROM dids md JOIN members m ON m.did = md.did WHERE md.id = {col} AND m.did <> $1)")
    };
    let sql = format!(
        "DELETE FROM posts WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM posts t JOIN dids ta ON ta.id = t.author \
         WHERE {graph_out_of_scope} \
         AND (t.parent_author = (SELECT id FROM dids WHERE did = $1) OR t.root_author = (SELECT id FROM dids WHERE did = $1) \
              OR t.quote_author = (SELECT id FROM dids WHERE did = $1)) \
         AND NOT ({op} OR {or} OR {oq}) LIMIT {BATCH})",
        op = other_member("t.parent_author"),
        or = other_member("t.root_author"),
        oq = other_member("t.quote_author"),
    );
    n += sqlx::query(&sql).bind(did).execute(&mut *conn).await?.rows_affected();
    let sql = format!(
        "DELETE FROM follows WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM follows t JOIN dids ta ON ta.id = t.author \
         WHERE t.subject = (SELECT id FROM dids WHERE did = $1) AND {graph_out_of_scope} LIMIT {BATCH})"
    );
    n += sqlx::query(&sql).bind(did).execute(&mut *conn).await?.rows_affected();
    // Blocks, by Rule M (member-blocks-only design §7): blocks of the member
    // by authors that are not members, and every inbound-block sentinel row
    // for it; the member's own blocks of non-members; its list blocks. A
    // block between it and another member stays.
    let non_member = |col: &str| format!("NOT EXISTS (SELECT 1 FROM members m WHERE m.did = {col})");
    let sql = format!(
        "DELETE FROM blocks WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM blocks t JOIN dids ta ON ta.id = t.author \
         WHERE t.subject = (SELECT id FROM dids WHERE did = $1) \
         AND (t.rev = $2 OR {}) LIMIT {BATCH})",
        non_member("ta.did")
    );
    n += sqlx::query(&sql)
        .bind(did)
        .bind(rev_value(SENTINEL_REV))
        .execute(&mut *conn)
        .await?
        .rows_affected();
    let sql = format!(
        "DELETE FROM blocks WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM blocks t JOIN dids ts ON ts.id = t.subject \
         WHERE t.author = (SELECT id FROM dids WHERE did = $1) AND {} LIMIT {BATCH})",
        non_member("ts.did")
    );
    n += sqlx::query(&sql).bind(did).execute(&mut *conn).await?.rows_affected();
    n += delete_graph_batch(conn, "list_blocks", "t.author = (SELECT id FROM dids WHERE did = $1)", did).await?;
    Ok(n)
}

/// Under the off rule only (public-indexing design §5): the rows that were
/// stored only because `did` was a member. Its likes, reposts and list
/// records; its follows of non-members; and non-members' follows of it.
/// In Filling and On these rows are stored for anyone in S, so they stay.
/// Its list blocks go in every mode (`member_removed_public_batch`).
async fn member_removed_off_batch(conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
    // Refract (refract design §5.4): a removed member in R keeps what the
    // restored rule admits; a restored DID's follow of it stays too.
    let in_r = |col: &str| format!("EXISTS (SELECT 1 FROM refract_dids rf WHERE rf.did = {col} AND rf.state IN ('restored', 'grace'))");
    let removed_in_r = in_r("$1");
    let mut n = 0;
    // Its likes and reposts, keyed by id. Its reposts of R authors' posts
    // are kept by the restored-subject rule.
    for table in ["likes", "reposts"] {
        let spare = if table == "reposts" { format!(" AND NOT {}", in_r("(SELECT sd.did FROM dids sd WHERE sd.id = t.subj_author)")) } else { String::new() };
        let predicate = format!("t.author = (SELECT id FROM dids WHERE did = $1) AND NOT {removed_in_r}{spare}");
        n += delete_graph_batch(conn, table, &predicate, did).await?;
    }
    for table in ["lists", "list_items", "list_optouts"] {
        let predicate = format!("t.author = (SELECT id FROM dids WHERE did = $1) AND NOT {removed_in_r}");
        n += delete_graph_batch(conn, table, &predicate, did).await?;
    }
    // Follows name their accounts by id; `ta` and `ts` are the author's and
    // subject's DID rows.
    let non_member = |col: &str| format!("NOT EXISTS (SELECT 1 FROM members m WHERE m.did = {col})");
    for (own, other, spare) in [("ta.did", "ts.did", removed_in_r.clone()), ("ts.did", "ta.did", in_r("ta.did"))] {
        let sql = format!(
            "DELETE FROM follows WHERE (author, rkey) IN (SELECT t.author, t.rkey FROM follows t \
             JOIN dids ta ON ta.id = t.author JOIN dids ts ON ts.id = t.subject \
             WHERE {own} = $1 AND {} AND NOT {spare} LIMIT {BATCH})",
            non_member(other)
        );
        n += sqlx::query(&sql).bind(did).execute(&mut *conn).await?.rows_affected();
    }
    Ok(n)
}

/// The identity refresher's `deleted` hook: the `account_deleted` purge.
pub struct PurgeLifecycle {
    purger: Purger,
}

impl PurgeLifecycle {
    #[must_use]
    pub fn new(purger: Purger) -> Self {
        Self { purger }
    }
}

#[async_trait]
impl AccountLifecycle for PurgeLifecycle {
    async fn account_deleted(&self, did: &str) -> Result<(), String> {
        // Busy (another kind running) is returned as an error so the
        // refresher retries with its backoff instead of blocking.
        self.purger
            .purge(did, PurgeKind::AccountDeleted)
            .await
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::config::ScopePolicy;
    use crate::private_tier::DisabledPrivateTier;
    use crate::test_support::fresh_db;

    const MEMBER: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const OTHER_MEMBER: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const OUTSIDER: &str = "did:plc:cccccccccccccccccccccccc";
    const SCOPED: &str = "did:plc:dddddddddddddddddddddddd";

    async fn exec(pool: &PgPool, sql: &str) {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    fn post_uri(did: &str, rkey: &str) -> String {
        format!("at://{did}/app.bsky.feed.post/{rkey}")
    }

    async fn count(pool: &PgPool, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
    }

    #[tokio::test]
    async fn member_removed_purges_only_what_membership_admitted() {
        let Some(db) = fresh_db("purge_member_removed").await else {
            return;
        };
        let p = &db.pool;
        for (did, member) in [(MEMBER, true), (OTHER_MEMBER, true), (SCOPED, false)] {
            sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)")
                .bind(did)
                .execute(p)
                .await
                .expect("scope");
            if member {
                sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
                    .bind(did)
                    .execute(p)
                    .await
                    .expect("member");
            }
        }
        // An outsider's like of the member's post (class M) goes; an in-scope
        // author's like stays.
        crate::test_support::interactions::like(p, OUTSIDER, "1", &post_uri(MEMBER, "1")).await;
        crate::test_support::interactions::like(p, SCOPED, "1", &post_uri(MEMBER, "1")).await;
        // An outsider reply whose root author is another member stays.
        for (rkey, root) in [("1", MEMBER), ("2", OTHER_MEMBER)] {
            let record = serde_json::json!({"$type": "app.bsky.feed.post", "text": "", "createdAt": "2026-09-26T12:00:00Z",
                "reply": {"parent": {"uri": post_uri(MEMBER, "1"), "cid": "c"}, "root": {"uri": post_uri(root, "1"), "cid": "c"}}});
            crate::test_support::posts::put(p, OUTSIDER, rkey, &record, None).await;
        }
        // A sentinel inbound block by an in-scope author goes; so does a real
        // one, which has no member side left (member-blocks-only design §7).
        for (rkey, rev) in [("1", SENTINEL_REV), ("2", "3kaaaaaaaaaaa")] {
            crate::test_support::graph::Edge::block(SCOPED, MEMBER, rkey).rev(rev).put(p).await;
        }
        exec(p, "INSERT INTO notification_seen (did, seen_at) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', now())").await;
        exec(p, "INSERT INTO backfill_jobs (did, depth, state) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'resync', 'queued')").await;
        // The member's own AppView-private state goes; another member's
        // stays. Its public records (a list) stay too: only membership ends.
        for viewer in [MEMBER, OTHER_MEMBER] {
            for sql in [
                "INSERT INTO list_mutes (viewer_did, list_uri) VALUES ($1, 'at://x/app.bsky.graph.list/1')",
                "INSERT INTO thread_mutes (viewer_did, root_uri) VALUES ($1, 'at://x/app.bsky.feed.post/1')",
                "INSERT INTO bookmarks (viewer_did, post_uri, post_cid) VALUES ($1, 'at://x/app.bsky.feed.post/1', 'c')",
                "INSERT INTO drafts (owner_did, id, draft) VALUES ($1, '3k', '{}')",
                "INSERT INTO activity_subscriptions (subscriber_did, subject_did, post, reply) VALUES ($1, 'did:plc:x', true, false)",
                "INSERT INTO notification_preferences_v2 (did, prefs) VALUES ($1, '{}')",
            ] {
                sqlx::query(sql).bind(viewer).execute(p).await.expect(sql);
            }
            crate::test_support::records::list(p, viewer, "3klist2222222", "n", "p").await;
        }

        let mut sets = ScopeSets::default();
        for d in [MEMBER, OTHER_MEMBER] {
            sets.members.insert(d.into());
        }
        for d in [MEMBER, OTHER_MEMBER, SCOPED] {
            sets.scope.insert(d.into());
        }
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope.clone(), Arc::new(DisabledPrivateTier));

        purger.marker(MEMBER, PurgeKind::MemberRemoved).await.expect("marker");
        assert!(matches!(
            purger.marker(MEMBER, PurgeKind::OutOfScope).await,
            Err(PurgeError::Busy("member_removed"))
        ));
        let snap = scope.snapshot().await;
        assert!(!snap.is_member(MEMBER));
        assert_eq!(snap.purge_kind(MEMBER), Some(PurgeKind::MemberRemoved));
        assert_eq!(
            count(p, "SELECT count(*) FROM backfill_jobs WHERE state = 'cancelled'").await,
            1
        );

        purger.run_batches(MEMBER, PurgeKind::MemberRemoved).await.expect("batches");
        assert_eq!(count(p, "SELECT count(*) FROM likes").await, 1);
        assert_eq!(crate::test_support::interactions::count_by(p, "likes", "did:plc:dddddddddddddddddddddddd").await, 1);
        assert_eq!(count(p, "SELECT count(*) FROM posts").await, 1);
        assert_eq!(count(p, "SELECT count(*) FROM blocks").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM notification_seen").await, 0);
        for table in ["list_mutes", "thread_mutes", "bookmarks", "drafts", "activity_subscriptions", "notification_preferences_v2"] {
            assert_eq!(count(p, &format!("SELECT count(*) FROM {table}")).await, 1, "{table}: only the other member's row is left");
        }
        assert_eq!(count(p, "SELECT count(*) FROM lists").await, 2);

        purger.end(MEMBER).await.expect("end");
        assert_eq!(count(p, "SELECT count(*) FROM purging_dids").await, 0);
        assert_eq!(scope.snapshot().await.purge_kind(MEMBER), None);
        // Not tracked any more: no authz job.
        assert_eq!(
            count(p, "SELECT count(*) FROM backfill_jobs WHERE depth = 'authz'").await,
            0
        );
        db.drop_db().await;
    }

    #[tokio::test]
    async fn account_deleted_removes_everything_authored_and_resumes_after_a_crash() {
        let Some(db) = fresh_db("purge_account_deleted").await else {
            return;
        };
        let p = &db.pool;
        exec(p, "INSERT INTO scope_dids (did, reasons) VALUES ('did:plc:dddddddddddddddddddddddd', 2)").await;
        exec(p, &crate::test_support::actors::put_sql("did:plc:dddddddddddddddddddddddd", &[("display_name", "'D'"), ("profile_record", "'{}'"), ("profile_rev", "'3kaaaaaaaaaaa'")])).await;
        crate::test_support::posts::plain(p, SCOPED, "1", "").await;
        // Every v3 record table, a pack's derived counts, the account's own
        // private state, and a subscription someone else holds on it.
        authored_records(p, SCOPED).await;
        let authored = [
            "INSERT INTO bookmarks (viewer_did, post_uri, post_cid) VALUES ($1, 'at://x/app.bsky.feed.post/1', 'c')",
            "INSERT INTO activity_subscriptions (subscriber_did, subject_did, post, reply) VALUES ('did:plc:x', $1, true, false)",
        ];
        for sql in authored {
            sqlx::query(sql).bind(SCOPED).execute(p).await.expect(sql);
        }
        let mut sets = ScopeSets::default();
        sets.scope.insert(SCOPED.into());
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope.clone(), Arc::new(DisabledPrivateTier));

        // Crash after the marker: resume finishes the purge.
        purger.marker(SCOPED, PurgeKind::AccountDeleted).await.expect("marker");
        assert!(!scope.snapshot().await.in_scope(SCOPED));
        assert_eq!(count(p, "SELECT count(*) FROM scope_dids").await, 0);
        assert_eq!(purger.resume_all().await.expect("resume"), 1);
        assert_eq!(count(p, "SELECT count(*) FROM posts").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM purging_dids").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM actors WHERE profile_record IS NULL").await, 1);
        for table in [
            "lists",
            "list_items",
            "list_blocks",
            "list_optouts",
            "starter_packs",
            "starter_pack_counts",
            "labeler_services",
            "actor_self_records",
            "threadgates",
            "postgates",
            "nearhorizon_poll_posts",
            "bookmarks",
            "activity_subscriptions",
            "odd_refs",
        ] {
            assert_eq!(count(p, &format!("SELECT count(*) FROM {table}")).await, 0, "{table}");
        }

        // Idempotent through the lifecycle hook.
        PurgeLifecycle::new(purger).account_deleted(SCOPED).await.expect("again");
        db.drop_db().await;
    }

    /// One record of every v3 record table by `did`, each odd reference
    /// with its text, and its pack's derived counts.
    async fn authored_records(p: &PgPool, did: &str) {
        use crate::test_support::records;
        let list = records::list(p, did, "3klist2222222", "n", "app.bsky.graph.defs#modlist").await;
        records::list_item(p, did, "3kitem2222222", &list, "did:plc:x").await;
        // Odd subjects, which keep their text.
        records::list_block(p, did, "3kblock222222", "at://x/app.bsky.graph.list/l").await;
        records::optout(p, did, "3koptout22222", "at://x/app.bsky.graph.list/l").await;
        let pack = records::starter_pack(p, did, "3kpack2222222", "n", &list).await;
        records::pack_counts(p, &pack, 1, 1).await;
        records::labeler(p, did, &serde_json::json!({"$type": "app.bsky.labeler.service", "policies": {}})).await;
        records::self_record(p, did, "app.bsky.actor.status", &serde_json::json!({"$type": "app.bsky.actor.status", "status": "x"})).await;
        let post = format!("at://{did}/app.bsky.feed.post/3kpost2222222");
        records::threadgate(p, did, "3kpost2222222", &post, None, &[]).await;
        records::postgate(p, did, "3kpost2222222", &post, None, &[]).await;
        let poll = serde_json::json!({"$type": "app.nearhorizon.poll.post", "text": "t", "options": [], "visibility": "public"});
        records::put(p, did, "app.nearhorizon.poll.post", "3kpoll2222222", &poll).await;
    }

    /// What a removed member left behind, by kind (T-19).
    async fn seed_removed_member(p: &PgPool) {
        for did in [MEMBER, OTHER_MEMBER] {
            sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())").bind(did).execute(p).await.expect("member");
        }
        for did in [MEMBER, OTHER_MEMBER, SCOPED] {
            sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)").bind(did).execute(p).await.expect("scope");
        }
        for (rkey, author, subject) in [
            ("1", OTHER_MEMBER, MEMBER),
            ("2", MEMBER, OTHER_MEMBER),
            ("3", MEMBER, OUTSIDER),
            ("4", OUTSIDER, MEMBER),
            ("5", SCOPED, MEMBER),
        ] {
            crate::test_support::graph::follow(p, author, subject, rkey).await;
        }
        crate::test_support::graph::block(p, MEMBER, "did:plc:x", "1").await;
        let liked = format!("at://{OUTSIDER}/app.bsky.feed.post/1");
        crate::test_support::interactions::like(p, MEMBER, "l1", &liked).await;
        crate::test_support::interactions::repost(p, MEMBER, "r1", &liked).await;
        {
            use crate::test_support::records;
            let list = records::list(p, MEMBER, "3klist2222222", "n", "app.bsky.graph.defs#modlist").await;
            records::list_item(p, MEMBER, "3kitem2222222", &list, "did:plc:x").await;
            records::list_block(p, MEMBER, "3kblock222222", "at://x/app.bsky.graph.list/l").await;
            records::optout(p, MEMBER, "3koptout22222", "at://x/app.bsky.graph.list/l").await;
            records::post_ref(p, &format!("at://{MEMBER}/app.bsky.feed.post/3kpost2222222"), "3kaaaaaaaaaaa", (None, None, None), "now()").await;
        }
        exec(p, &crate::test_support::actors::put_sql(MEMBER, &[("display_name", "'M'"), ("profile_record", "'{}'"), ("profile_rev", "'3kaaaaaaaaaaa'")])).await;
    }

    fn purger_in(p: &PgPool, mode: crate::indexing::PublicMode) -> (ScopeState, Purger) {
        let mut sets = ScopeSets::default();
        for d in [MEMBER, OTHER_MEMBER] {
            sets.members.insert(d.into());
        }
        for d in [MEMBER, OTHER_MEMBER, SCOPED] {
            sets.scope.insert(d.into());
        }
        sets.public.mode = mode;
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope.clone(), Arc::new(DisabledPrivateTier));
        (scope, purger)
    }

    /// The record keys of the rows of `table` (follows or blocks), sorted.
    async fn rkeys_of(p: &PgPool, table: &str) -> Vec<String> {
        let mut keys: Vec<String> = crate::test_support::graph::uris(p, table)
            .await
            .into_iter()
            .map(|u| u.rsplit('/').next().unwrap_or_default().to_string())
            .collect();
        keys.sort();
        keys
    }

    /// The removed member's rows that are left: its likes, reposts, list
    /// rows and references; the follows by `uri` rkey; its blocks and
    /// profile.
    async fn left(p: &PgPool) -> (i64, i64, Vec<String>, i64) {
        let own = count(
            p,
            "SELECT (SELECT count(*) FROM likes) + (SELECT count(*) FROM reposts) + (SELECT count(*) FROM lists) \
             + (SELECT count(*) FROM list_items) + (SELECT count(*) FROM list_blocks) + (SELECT count(*) FROM list_optouts)",
        )
        .await;
        let refs = count(p, "SELECT count(*) FROM member_post_refs").await;
        let follows = rkeys_of(p, "follows").await;
        let kept = count(p, "SELECT (SELECT count(*) FROM blocks) + (SELECT count(*) FROM actors WHERE profile_record IS NOT NULL)").await;
        (own, refs, follows, kept)
    }

    /// T-19 (public-indexing design §5): under the off rule a removed
    /// member's likes, reposts, list rows and references go, with its
    /// follows of non-members and non-members' follows of it.
    #[tokio::test]
    async fn member_removed_under_the_off_rule() {
        use crate::indexing::PublicMode;

        let Some(db) = fresh_db("purge_member_removed_off").await else {
            return;
        };
        let p = &db.pool;
        seed_removed_member(p).await;
        let (_, purger) = purger_in(p, PublicMode::Off);
        purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("purge");
        // Another member's follow of it, and its follow of another member,
        // stay; its profile stays, and its block of a non-member goes
        // (member-blocks-only design §7).
        assert_eq!(left(p).await, (0, 0, vec!["1".to_string(), "2".to_string()], 1));
        db.drop_db().await;
    }

    /// A departed member's client settings go with its purge, its
    /// tombstones too; another member's stay until its own account
    /// deletion.
    #[tokio::test]
    async fn purge_deletes_a_departed_members_client_settings() {
        let Some(db) = fresh_db("purge_client_settings").await else {
            return;
        };
        let p = &db.pool;
        for d in [MEMBER, OTHER_MEMBER] {
            exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{d}', 'admin', now())")).await;
            exec(p, &format!("INSERT INTO client_settings (did, key, value, size, updated_at) VALUES ('{d}', 'labelStyles', '{{\"a\": 1}}', 8, now())")).await;
            exec(p, &format!("INSERT INTO client_settings (did, key, value, size, updated_at, deleted) VALUES ('{d}', 'music.place', NULL, 0, now(), true)")).await;
        }
        let count = |did: &'static str| async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM client_settings WHERE did = $1").bind(did).fetch_one(p).await.expect("n")
        };
        let (_, purger) = purger_in(p, crate::indexing::PublicMode::Off);
        purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("purge");
        assert_eq!((count(MEMBER).await, count(OTHER_MEMBER).await), (0, 2));
        purger.purge(OTHER_MEMBER, PurgeKind::AccountDeleted).await.expect("purge");
        assert_eq!(count(OTHER_MEMBER).await, 0);
        db.drop_db().await;
    }

    /// T-19: in Filling only what `member_removed` always deletes goes, and
    /// the references.
    #[tokio::test]
    async fn member_removed_while_filling() {
        use crate::indexing::PublicMode;

        let Some(db) = fresh_db("purge_member_removed_filling").await else {
            return;
        };
        let p = &db.pool;
        seed_removed_member(p).await;
        let (_, purger) = purger_in(p, PublicMode::Filling);
        purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("purge");
        // Only the outsider's follow of it goes: its author is outside S.
        // Its list block and its block of a non-member go in every mode
        // (member-blocks-only design §7).
        assert_eq!(left(p).await, (5, 0, vec!["1".to_string(), "2".to_string(), "3".to_string(), "5".to_string()], 1));
        db.drop_db().await;
    }

    /// T-19: the mode is read per batch. A switch to Filling after the
    /// marker, before the batches, skips the off-only steps.
    #[tokio::test]
    async fn member_removed_reads_the_mode_per_batch() {
        use crate::indexing::{PublicMode, PublicState};

        let Some(db) = fresh_db("purge_member_removed_switch").await else {
            return;
        };
        let p = &db.pool;
        seed_removed_member(p).await;
        let (scope, purger) = purger_in(p, PublicMode::Off);
        purger.marker(MEMBER, PurgeKind::MemberRemoved).await.expect("marker");
        {
            let mut sets = scope.write_guard().await;
            scope.set_public(&mut sets, PublicState { mode: PublicMode::Filling, generation: 2, last_fill_since: None, ..PublicState::default() });
        }
        purger.run_batches(MEMBER, PurgeKind::MemberRemoved).await.expect("batches");
        purger.end(MEMBER).await.expect("end");
        assert_eq!(left(p).await, (5, 0, vec!["1".to_string(), "2".to_string(), "3".to_string(), "5".to_string()], 1));
        db.drop_db().await;
    }

    /// T-MB5 (member-blocks-only design §7): after a `member_removed`
    /// purge, every block with no member side left is gone, in every mode;
    /// a block between the removed member and another member stays.
    #[tokio::test]
    async fn member_removed_keeps_only_blocks_with_a_member_side() {
        use crate::indexing::PublicMode;

        for (mode, name) in [(PublicMode::On, "purge_mb_on"), (PublicMode::Off, "purge_mb_off")] {
            let Some(db) = fresh_db(name).await else {
                return;
            };
            let p = &db.pool;
            for did in [MEMBER, OTHER_MEMBER] {
                exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{did}', 'admin', now())")).await;
            }
            for did in [MEMBER, OTHER_MEMBER, SCOPED] {
                exec(p, &format!("INSERT INTO scope_dids (did, reasons) VALUES ('{did}', 1)")).await;
            }
            for (rkey, author, subject) in [("mn", MEMBER, OTHER_MEMBER), ("mx", MEMBER, OUTSIDER), ("ym", SCOPED, MEMBER), ("nm", OTHER_MEMBER, MEMBER)] {
                crate::test_support::graph::block(p, author, subject, rkey).await;
            }
            crate::test_support::records::list_block(p, MEMBER, "3kblock222222", "at://x/app.bsky.graph.list/l").await;
            let (_, purger) = purger_in(p, mode);
            purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("purge");
            let left = rkeys_of(p, "blocks").await;
            assert_eq!(left, ["mn", "nm"], "{mode:?}");
            assert_eq!(count(p, "SELECT count(*) FROM list_blocks").await, 0, "{mode:?}");
            db.drop_db().await;
        }
    }

    /// `account_deleted` deletes the account's references in every mode.
    #[tokio::test]
    async fn account_deleted_deletes_references() {
        let Some(db) = fresh_db("purge_account_deleted_refs").await else {
            return;
        };
        let p = &db.pool;
        for did in ["did:plc:dddddddddddddddddddddddd", "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"] {
            let uri = format!("at://{did}/app.bsky.feed.post/3kpost2222222");
            crate::test_support::records::post_ref(p, &uri, "3kaaaaaaaaaaa", (None, None, None), "now()").await;
        }
        let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope, Arc::new(DisabledPrivateTier));
        purger.purge(SCOPED, PurgeKind::AccountDeleted).await.expect("purge");
        assert_eq!(count(p, "SELECT count(*) FROM member_post_refs").await, 1);
        db.drop_db().await;
    }

    /// Rule 4: the purge cancels the owner's list sync, and its end
    /// requests one when the owner still has a subscribed list.
    #[tokio::test]
    async fn purge_end_requests_a_list_sync_for_an_owner_with_a_subscribed_list() {
        use crate::subscriptions::list_phase;
        use crate::subscriptions::references::{Budget, mute_list};

        let Some(db) = fresh_db("purge_list_sync").await else {
            return;
        };
        let p = &db.pool;
        let list = format!("at://{SCOPED}/app.bsky.graph.list/3klist1");
        mute_list(p, MEMBER, &list, Budget { max_references: 5, max_owners: 5 }).await.expect("mute");
        list_phase::apply(p, &list, 600).await.expect("apply");
        let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope, Arc::new(DisabledPrivateTier));

        purger.marker(SCOPED, PurgeKind::AccountDeleted).await.expect("marker");
        assert_eq!(count(p, "SELECT count(*) FROM backfill_jobs WHERE depth = 'list_sync' AND state = 'cancelled'").await, 1);
        assert_eq!(purger.resume_all().await.expect("resume"), 1);
        assert_eq!(
            count(p, &format!("SELECT count(*) FROM backfill_jobs WHERE depth = 'list_sync' AND state = 'queued' AND priority = {}", list_sync::HIGH)).await,
            1
        );
        assert_eq!(count(p, "SELECT count(*) FROM subscribed_owners WHERE owner_did = 'did:plc:dddddddddddddddddddddddd' AND resync_requested_at IS NOT NULL").await, 1);

        // An account with no subscribed list is owed nothing.
        purger.purge(OUTSIDER, PurgeKind::AccountDeleted).await.expect("purge");
        assert_eq!(count(p, "SELECT count(*) FROM backfill_jobs WHERE did = 'did:plc:cccccccccccccccccccccccc'").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM subscribed_owners").await, 1);

        // A removed member references no list any more; the list it
        // referenced is marked for the list phase.
        exec(p, "DELETE FROM list_reference_changes").await;
        purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("purge");
        assert_eq!(count(p, "SELECT count(*) FROM list_references").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM list_reference_changes").await, 1);
        db.drop_db().await;
    }

    /// Purge end of an owner (design-v4 §4.3 "Fair claims"): the
    /// high-priority run it requests puts the pair of every reference owed
    /// a run to the owner's active list in its waiting set, except a member
    /// being purged.
    #[tokio::test]
    async fn purge_end_adds_the_owners_owed_pairs_to_its_waiting_set() {
        use crate::subscriptions::list_phase;
        use crate::subscriptions::references::{Budget, mute_list};

        let Some(db) = fresh_db("purge_end_waiting").await else {
            return;
        };
        let p = &db.pool;
        let list = format!("at://{SCOPED}/app.bsky.graph.list/3klist1");
        let budget = Budget { max_references: 5, max_owners: 5 };
        for member in [MEMBER, OTHER_MEMBER] {
            mute_list(p, member, &list, budget).await.expect("mute");
        }
        list_phase::apply(p, &list, 600).await.expect("apply");
        exec(p, "DELETE FROM backfill_jobs").await;
        let mut sets = ScopeSets::default();
        sets.purging.insert(OTHER_MEMBER.into(), PurgeKind::MemberRemoved);
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
        let applier = Applier::new(p.clone(), scope.clone(), 600);
        let purger = Purger::new(p.clone(), scope, Arc::new(DisabledPrivateTier)).with_applier(applier.clone());

        purger.purge(SCOPED, PurgeKind::OutOfScope).await.expect("purge");
        let job: (String, i16) = sqlx::query_as("SELECT state, priority FROM backfill_jobs WHERE did = $1 AND depth = 'list_sync'")
            .bind(SCOPED)
            .fetch_one(p)
            .await
            .expect("job");
        assert_eq!(job, ("queued".to_string(), list_sync::HIGH));
        assert_eq!(count(p, "SELECT count(*) FROM subscribed_owners WHERE owner_did = 'did:plc:dddddddddddddddddddddddd' AND resync_requested_at IS NOT NULL").await, 1);
        assert_eq!(applier.waiting().of(SCOPED), [(MEMBER.to_string(), "mute".to_string())]);
        db.drop_db().await;
    }

    /// B-75: a removed member stays in S with its authored rows, so its
    /// "backfilled once" fact (`last_resync_at`, which `subscribed-post`
    /// needs) stays; only the repo-head state of a tracked DID goes. Once
    /// it leaves S the whole row goes.
    #[tokio::test]
    async fn a_removed_member_in_scope_keeps_last_resync_at() {
        use crate::private_tier::KryphocronPrivateTier;

        let Some(db) = fresh_db("purge_member_removed_sync_state").await else {
            return;
        };
        let p = &db.pool;
        exec(p, "INSERT INTO scope_dids (did, reasons) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 1)").await;
        exec(p, "INSERT INTO members (did, source, ready_at) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'admin', now())").await;
        exec(
            p,
            "INSERT INTO sync_state (did, applied_rev, head_rev, head_checked_at, last_resync_at) \
             VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', '3kaaaaaaaaaaa', '3kaaaaaaaaaaa', now(), now())",
        )
        .await;
        let mut sets = ScopeSets::default();
        sets.members.insert(MEMBER.into());
        sets.scope.insert(MEMBER.into());
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
        let purger = Purger::new(p.clone(), scope, Arc::new(KryphocronPrivateTier));

        purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("member removed");
        assert_eq!(
            count(
                p,
                "SELECT count(*) FROM sync_state WHERE last_resync_at IS NOT NULL AND applied_rev IS NULL \
                 AND head_rev IS NULL AND head_checked_at IS NULL",
            )
            .await,
            1
        );

        purger.purge(MEMBER, PurgeKind::OutOfScope).await.expect("out of scope");
        assert_eq!(count(p, "SELECT count(*) FROM sync_state").await, 0);
        db.drop_db().await;
    }
}
