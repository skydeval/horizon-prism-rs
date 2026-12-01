//! Umbrae bans (umbrae open access): accounts that may not use Umbrae
//! through this Prism, members included. The `umbrae_bans` rows, and the
//! set every gate reads, kept in memory and reloaded at every ban and lift,
//! so both apply at once. Shared by Umbrae and the admin executor, whose
//! `umbrae ban` and `umbrae unban` commands are the audit.

use std::collections::HashSet;
use std::sync::Arc;

use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use sqlx::PgPool;

/// The banned accounts, by DID. Cheap to clone; clones share the set.
#[derive(Clone, Default)]
pub struct Bans {
    set: Arc<ArcSwap<HashSet<String>>>,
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
        Ok(())
    }
}

/// Ban `did`, recorded as by `by`: whether it was not banned already (a
/// second ban changes nothing).
///
/// # Errors
///
/// Database errors.
pub async fn ban(pool: &PgPool, did: &str, by: &str) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("INSERT INTO umbrae_bans (did, banned_by) VALUES ($1, $2) ON CONFLICT (did) DO NOTHING").bind(did).bind(by).execute(pool).await?;
    Ok(done.rows_affected() == 1)
}

/// Lift `did`'s ban: whether it was banned.
///
/// # Errors
///
/// Database errors.
pub async fn unban(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    let done = sqlx::query("DELETE FROM umbrae_bans WHERE did = $1").bind(did).execute(pool).await?;
    Ok(done.rows_affected() == 1)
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
