//! Turning open access off (umbrae open access): Umbrae users are refused
//! at once by the gate; the close time is kept (`worker_state`
//! `umbrae_open_closed_at`, written when the switch goes off and deleted
//! when it goes on); once `umbrae.open_access.retention_days` have passed
//! since it (0: never; the usual stale drop applies), the hourly sweep
//! drops every held space only Umbrae users kept: its authority an Umbrae
//! user, not a member, and no member reading it. Their records in members'
//! spaces stay, being part of those spaces. A banned authority's copy is
//! left to the ban's purge.

use std::sync::Arc;

use super::Umbrae;

/// The close time's `worker_state` key.
pub(crate) const CLOSED_KEY: &str = "umbrae_open_closed_at";

impl Umbrae {
    /// The switch is `open` now: the close time deleted when on, written
    /// when off (an earlier close time is kept).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn open_switched(&self, open: bool) -> Result<(), sqlx::Error> {
        if open {
            sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(CLOSED_KEY).execute(&self.pool).await?;
        } else {
            sqlx::query("INSERT INTO worker_state (key, value) VALUES ($1, to_jsonb(now())) ON CONFLICT (key) DO NOTHING").bind(CLOSED_KEY).execute(&self.pool).await?;
        }
        Ok(())
    }

    /// The close sweep: how many spaces it dropped.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn close_sweep(&self) -> Result<usize, sqlx::Error> {
        let days = self.live.get().map_or(0, |l| l.load().umbrae_open_retention_days);
        if self.open_access() || days == 0 {
            return Ok(0);
        }
        let due: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM worker_state WHERE key = $1 AND (value #>> '{}')::timestamptz <= now() - make_interval(days => $2))")
            .bind(CLOSED_KEY)
            .bind(i32::try_from(days).unwrap_or(i32::MAX))
            .fetch_one(&self.pool)
            .await?;
        if !due {
            return Ok(0);
        }
        let spaces: Vec<(i64, String)> = sqlx::query_as(
            "SELECT s.id, s.authority FROM private_spaces s JOIN umbrae_open_users o ON o.did = s.authority \
             WHERE NOT EXISTS (SELECT 1 FROM members m WHERE m.did = s.authority) \
               AND NOT EXISTS (SELECT 1 FROM private_space_members pm JOIN members m ON m.did = pm.did WHERE pm.space_id = s.id AND pm.can_read)",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut dropped = 0;
        for (id, authority) in spaces {
            if self.banned(&authority) {
                continue;
            }
            self.delete_space(id).await?;
            dropped += 1;
        }
        sqlx::query("DELETE FROM umbrae_open_users o WHERE NOT EXISTS (SELECT 1 FROM members m WHERE m.did = o.did)").execute(&self.pool).await?;
        if dropped > 0 {
            tracing::info!(event = "umbrae_open_spaces_dropped", dropped, "spaces only Umbrae users kept were dropped after open Umbrae was turned off");
        }
        Ok(dropped)
    }

    /// Keep the close time with the switch: now, and at every change of
    /// the live settings, until aborted.
    pub(crate) async fn run_open_watch(self: Arc<Self>) {
        let Some(live) = self.live.get().cloned() else { return };
        let mut rx = live.subscribe();
        let mut last = None;
        loop {
            let open = self.open_access();
            if last != Some(open) {
                match self.open_switched(open).await {
                    Ok(()) => last = Some(open),
                    Err(error) => tracing::warn!(event = "umbrae_open_close_time_failed", %error, "the open Umbrae close time could not be kept; it is tried at the next change"),
                }
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }
}
