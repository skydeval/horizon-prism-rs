//! Host moves from the firehose (Umbrae v0.9.0's move handling, sooner):
//! an `#identity` event for a held space's authority or writer re-resolves
//! that DID past the caches, and each held space whose stored host for it
//! differs is synced now, so `hosts_changed` drops its cursor (a writer)
//! or clears the credential (the authority) as a timer sync would. The
//! resolve-cache check at every sync stays the fallback.
//!
//! - The firehose only hands a DID over ([`notice`]); nothing is resolved
//!   on its lane. Notices queue unbounded but are cheap: a DID Prism holds
//!   no space for costs one indexed lookup.
//! - A resolve that fails changes nothing; the next sync's check decides.

use std::sync::{Arc, OnceLock};

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use super::Umbrae;

static NOTICES: OnceLock<UnboundedSender<String>> = OnceLock::new();

/// Hand an `#identity` event's DID to Umbrae, when it runs.
pub fn notice(did: &str) {
    if let Some(tx) = NOTICES.get() {
        let _ = tx.send(did.to_string());
    }
}

/// The receiver of [`notice`]'s DIDs; `None` when already taken.
pub(crate) fn listen() -> Option<UnboundedReceiver<String>> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    NOTICES.set(tx).ok()?;
    Some(rx)
}

impl Umbrae {
    /// One `#identity` event's DID: each held space whose stored host for
    /// it is not its host now is queued for a sync. Returns the spaces
    /// queued.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn identity_changed(&self, did: &str) -> Result<usize, sqlx::Error> {
        use umbrae_sync::Directory as _;
        let stored: Vec<(i64, String)> = sqlx::query_as("SELECT space_id, pds FROM private_umbrae_hosts WHERE did = $1").bind(did).fetch_all(&self.pool).await?;
        if stored.is_empty() {
            return Ok(0);
        }
        let Ok(identity) = self.dir.resolve(did, true).await else { return Ok(0) };
        let mut n = 0;
        for (space_id, pds) in stored {
            if pds != identity.pds && self.held(space_id).is_some() {
                self.queue_sync(space_id);
                n += 1;
            }
        }
        if n > 0 {
            tracing::info!(event = "umbrae_host_moved", spaces = n, "an account holding Umbrae spaces moved hosts; its spaces sync now");
        }
        Ok(n)
    }

    /// The notices, one at a time, until the firehose side goes away.
    pub(crate) async fn run_identity(self: Arc<Self>, mut rx: UnboundedReceiver<String>) {
        while let Some(did) = rx.recv().await {
            if let Err(error) = self.identity_changed(&did).await {
                tracing::warn!(event = "umbrae_host_move_failed", %error, "a host move from the firehose could not be checked; the next sync checks it");
            }
        }
    }
}
