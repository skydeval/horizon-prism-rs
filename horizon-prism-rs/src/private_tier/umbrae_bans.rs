//! Umbrae bans (umbrae open access): accounts that may not use Umbrae
//! through this Prism, members included. The `umbrae_bans` rows, and the
//! set every gate reads, kept in memory and reloaded at every ban and lift,
//! so both apply at once. Shared by Umbrae and the admin executor, whose
//! `umbrae ban` and `umbrae unban` commands are the audit.
//!
//! A ban keeps the account's Umbrae records for moderators only, frozen,
//! for `umbrae.bans.mod_retention_days`, then Umbrae purges them; a reload
//! wakes that round, so 0 purges at once. A lift takes the account's repo
//! out of every space's cursor, so each space's next sync fetches it in
//! full and catches up what was skipped while frozen.

use std::collections::HashSet;
use std::sync::Arc;

use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use sqlx::PgPool;

/// The banned accounts, by DID. Cheap to clone; clones share the set.
#[derive(Clone, Default)]
pub struct Bans {
    set: Arc<ArcSwap<HashSet<String>>>,
    /// Told at every reload: the purge round looks again.
    changed: Arc<tokio::sync::Notify>,
}

impl std::fmt::Debug for Bans {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Bans").field("count", &self.set.load().len()).finish()
    }
}

/// One ban as the admin page shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BanRow {
    pub did: String,
    pub banned_at: DateTime<Utc>,
    /// The moderation-only copy is gone.
    pub purged_at: Option<DateTime<Utc>>,
}

impl Bans {
    /// Whether `did` is banned.
    #[must_use]
    pub fn contains(&self, did: &str) -> bool {
        self.set.load().contains(did)
    }

    /// How many accounts are banned.
    #[must_use]
    pub fn len(&self) -> usize {
        self.set.load().len()
    }

    /// Whether nobody is banned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set.load().is_empty()
    }

    /// Read the set again from the rows.
    ///
    /// # Errors
    ///
    /// Database errors; the set in force is kept.
    pub async fn reload(&self, pool: &PgPool) -> Result<(), sqlx::Error> {
        let dids: Vec<String> = sqlx::query_scalar("SELECT did FROM umbrae_bans").fetch_all(pool).await?;
        self.set.store(Arc::new(dids.into_iter().collect()));
        self.changed.notify_one();
        Ok(())
    }

    /// Resolves after the next reload (or at once, after one nobody waited
    /// for).
    pub async fn changed(&self) {
        self.changed.notified().await;
    }
}

/// Ban `did`, recorded as by `by`, in the caller's transaction: whether it
/// was not banned already (a second ban changes nothing).
///
/// # Errors
///
/// Database errors.
pub async fn ban(conn: &mut sqlx::PgConnection, did: &str, by: &str) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("INSERT INTO umbrae_bans (did, banned_by) VALUES ($1, $2) ON CONFLICT (did) DO NOTHING").bind(did).bind(by).execute(conn).await?;
    Ok(done.rows_affected() == 1)
}

/// Lift `did`'s ban: whether it was banned. Its repo leaves every
/// space's cursor in the same transaction, so the next syncs fetch it in
/// full.
///
/// # Errors
///
/// Database errors.
pub async fn unban(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query("DELETE FROM umbrae_bans WHERE did = $1").bind(did).execute(&mut *tx).await?;
    if done.rows_affected() == 1 {
        sqlx::query("UPDATE private_spaces SET cursor = cursor #- ARRAY['repos', $1] WHERE cursor IS NOT NULL").bind(did).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(done.rows_affected() == 1)
}

/// The bans whose moderation-only copy is due for its purge: banned at
/// least `days` ago and not purged yet.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn due(pool: &PgPool, days: u32) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT did FROM umbrae_bans WHERE purged_at IS NULL AND banned_at <= now() - make_interval(days => $1) ORDER BY banned_at")
        .bind(i32::try_from(days).unwrap_or(i32::MAX))
        .fetch_all(pool)
        .await
}

/// Every ban, oldest first.
///
/// # Errors
///
/// Database errors.
pub async fn list(pool: &PgPool) -> Result<Vec<BanRow>, sqlx::Error> {
    let rows: Vec<(String, DateTime<Utc>, Option<DateTime<Utc>>)> = sqlx::query_as("SELECT did, banned_at, purged_at FROM umbrae_bans ORDER BY banned_at, did").fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(did, banned_at, purged_at)| BanRow { did, banned_at, purged_at }).collect())
}
