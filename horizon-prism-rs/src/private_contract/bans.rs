//! The Umbrae bans as every gate reads them: the set of banned accounts,
//! kept in memory. `private_tier::umbrae_bans` writes the rows.

use std::collections::HashSet;
use std::sync::Arc;

use arc_swap::ArcSwap;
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
