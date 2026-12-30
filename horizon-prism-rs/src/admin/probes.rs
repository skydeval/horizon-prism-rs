//! Whether the database and Redis answer, and whether the audit guard has
//! latched: `_health`, the admin UI's Health and the public page read them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use redis::aio::ConnectionManager;
use sqlx::PgPool;

/// Per-probe timeout.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The audit latch (§6.5): shared with `GlueContext::audit_latched`, set when
/// the user audit sink panicked. `audit_ok = !latched`.
#[derive(Debug, Clone, Default)]
pub struct AuditLatch(Arc<AtomicBool>);

impl AuditLatch {
    /// Report the glue's latch flag.
    #[must_use]
    pub fn from_flag(flag: Arc<AtomicBool>) -> Self {
        Self(flag)
    }

    #[must_use]
    pub fn latched(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    pub fn latch(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// `SELECT 1` within `within`; the admin UI's Health reads it too.
pub(crate) async fn probe_db(pool: &PgPool, within: Duration) -> bool {
    matches!(
        tokio::time::timeout(within, sqlx::query("SELECT 1").execute(pool)).await,
        Ok(Ok(_))
    )
}

/// `PING` within `within`; the admin UI's Health reads it too.
pub(crate) async fn probe_redis(redis: &ConnectionManager, within: Duration) -> bool {
    let mut conn = redis.clone();
    let ping = redis::cmd("PING");
    matches!(
        tokio::time::timeout(within, ping.query_async::<String>(&mut conn)).await,
        Ok(Ok(_))
    )
}
