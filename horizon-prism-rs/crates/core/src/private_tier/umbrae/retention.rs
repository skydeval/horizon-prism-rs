//! Retention (design §17): the hourly sweep.
//!
//! - A space with no successful sync for `stale_days` (0: never) is
//!   dropped, unless its authority is held by its host: the authority's
//!   status is checked first, by the refresher's rule. Suspended, taken
//!   down or deactivated keeps it (its records are kept, shown to nobody);
//!   active drops it; deleted purges the account; an open suspicion keeps
//!   it; no answer keeps it for a further `stale_days`, counted from
//!   `refresh_failing_since`.
//! - Pending rows with no success for a day go, as do expired asks and
//!   writer rows nothing names.
//! - A space unserved since a `SpaceNotFound` after its authority moved
//!   (Umbrae v0.9.0) goes 72 hours later.
//! - Open Umbrae's close sweep ([`Umbrae::close_sweep`]); a banned
//!   authority's spaces are kept for its purge.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use super::Umbrae;
use crate::identity::refresher::StatusRead;

/// What the sweep did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Swept {
    pub dropped: usize,
    pub kept_held: usize,
    pub pending: u64,
}

impl Umbrae {
    /// One sweep.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn sweep(&self) -> Result<Swept, sqlx::Error> {
        let pending = sqlx::query("DELETE FROM private_spaces WHERE pending AND first_seen < now() - interval '1 day'").execute(&self.pool).await?.rows_affected();
        let mut out = Swept { pending, ..Swept::default() };
        sqlx::query("DELETE FROM private_space_asks WHERE until_at < now()").execute(&self.pool).await?;
        // Mentions of deleted accounts a purge raced.
        self.drop_gone_mentions().await?;
        sqlx::query(
            "DELETE FROM private_space_writers w WHERE NOT EXISTS (SELECT 1 FROM private_space_records r WHERE r.repo = w.did) \
             AND NOT EXISTS (SELECT 1 FROM private_spaces s WHERE s.authority = w.did)",
        )
        .execute(&self.pool)
        .await?;
        // Umbrae v0.9.0: missing since its authority moved, and not back
        // within `MISSING_AFTER_MOVE` (72 hours): its copy goes.
        let missing: Vec<i64> = sqlx::query_scalar("SELECT id FROM private_spaces WHERE unserved_since < now() - make_interval(secs => $1)")
            .bind(f64::from(u32::try_from(umbrae_sync::MISSING_AFTER_MOVE).unwrap_or(u32::MAX)))
            .fetch_all(&self.pool)
            .await?;
        for id in missing {
            // A banned authority's copy is kept for moderators.
            if self.held(id).is_some_and(|h| self.banned(h.space.authority())) {
                continue;
            }
            self.delete_space(id).await?;
            out.dropped += 1;
        }
        // Open Umbrae turned off: the spaces only Umbrae users kept, past
        // `umbrae.open_access.retention_days`.
        out.dropped += self.close_sweep().await?;
        if self.cfg.stale_days == 0 {
            return Ok(out);
        }
        let days = TimeDelta::days(i64::from(self.cfg.stale_days));
        let stale: Vec<(i64, String, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT id, authority, refresh_failing_since FROM private_spaces \
             WHERE NOT pending AND kind <> 'labeler' AND COALESCE(synced_at, first_seen) < now() - make_interval(days => $1)",
        )
        .bind(i32::try_from(self.cfg.stale_days).unwrap_or(i32::MAX))
        .fetch_all(&self.pool)
        .await?;
        for (id, authority, failing_since) in stale {
            // A banned authority's copy is kept for moderators until its
            // purge.
            if self.banned(&authority) {
                continue;
            }
            match self.check_status(&authority).await? {
                StatusRead::Status(s) if s == "active" => {
                    self.delete_space(id).await?;
                    out.dropped += 1;
                }
                StatusRead::Status(_) | StatusRead::Suspect { .. } => {
                    sqlx::query("UPDATE private_spaces SET refresh_failing_since = NULL WHERE id = $1").bind(id).execute(&self.pool).await?;
                    out.kept_held += 1;
                }
                // The purge took the space with it.
                StatusRead::Deleted(_) => out.dropped += 1,
                StatusRead::Failure => match failing_since {
                    Some(t) if Utc::now() - t > days => {
                        self.delete_space(id).await?;
                        out.dropped += 1;
                    }
                    Some(_) => {}
                    None => {
                        sqlx::query("UPDATE private_spaces SET refresh_failing_since = now() WHERE id = $1").bind(id).execute(&self.pool).await?;
                    }
                },
            }
        }
        Ok(out)
    }

    /// Sweep every hour until aborted.
    pub(crate) async fn run_sweeps(self: Arc<Self>) {
        loop {
            match self.sweep().await {
                Ok(s) if s.dropped > 0 => tracing::info!(event = "umbrae_spaces_dropped", dropped = s.dropped, "stale Umbrae spaces were dropped"),
                Ok(_) => {}
                Err(error) => tracing::warn!(event = "umbrae_sweep_failed", %error, "the Umbrae retention sweep failed"),
            }
            if let Err(error) = self.refresh_open_counts().await {
                tracing::warn!(event = "umbrae_open_counts_failed", %error, "open Umbrae's counts could not be read; Health shows the last ones");
            }
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    }
}
