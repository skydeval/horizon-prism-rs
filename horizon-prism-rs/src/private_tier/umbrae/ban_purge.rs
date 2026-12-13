//! Umbrae bans' purge (umbrae open access): after
//! `umbrae.bans.mod_retention_days` (0: at once), a banned account's
//! moderation-only copy goes, as a deleted account's does
//! ([`Umbrae::purge_account`]), except that nothing marks it gone (a ban is
//! lifted), labels on it stay (moderation history), and other owners'
//! follows and list items naming it stay. `umbrae_bans.purged_at` is set.

use std::sync::Arc;
use std::time::Duration;

use super::Umbrae;

impl Umbrae {
    /// Purge `did`'s Umbrae records, its spaces and its derived rows, in one
    /// transaction, and mark its ban purged.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn ban_purge(&self, did: &str) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        // The spaces it is the authority of, every kind: records and blob
        // rows cascade.
        let authored: Vec<i64> = sqlx::query_scalar("DELETE FROM private_spaces WHERE authority = $1 RETURNING id").bind(did).fetch_all(&mut *tx).await?;
        // Its records in every other space, and its repo from every cursor.
        sqlx::query("DELETE FROM private_space_records WHERE repo = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("UPDATE private_spaces SET cursor = cursor #- ARRAY['repos', $1] WHERE cursor IS NOT NULL").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_asks WHERE asked = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_seen WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_private_seen WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_notify_targets WHERE recipient = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_follow_notes WHERE owner_did = $1 OR account_did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_prefs_history WHERE did = $1").bind(did).execute(&mut *tx).await?;
        crate::private_tier::polls::purge_account(&mut tx, did).await?;
        sqlx::query("DELETE FROM private_umbrae_community_invites WHERE did = $1 OR by_did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_mentions WHERE mentioned_did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_blocks WHERE owner = $1 OR blocked = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_mutes WHERE owner = $1 OR muted = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_list_items WHERE owner = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_profile_owners WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("UPDATE private_spaces SET pending_by = NULL WHERE pending_by = $1").bind(did).execute(&mut *tx).await?;
        // Its private-account registration, and follow requests to and from
        // it.
        sqlx::query("DELETE FROM private_umbrae_private_accounts WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 OR requester_did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("UPDATE umbrae_bans SET purged_at = now() WHERE did = $1").bind(did).execute(&mut *tx).await?;
        tx.commit().await?;
        for id in authored {
            self.drop_held(id);
        }
        self.load_private().await?;
        tracing::info!(event = "umbrae_ban_purged", "a banned account's Umbrae records were purged");
        Ok(())
    }

    /// Purge every ban due now. The retention is read live.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn purge_due_bans(&self) -> Result<usize, sqlx::Error> {
        let days = self.live.get().map_or(30, |l| l.load().umbrae_ban_retention_days);
        let due = crate::private_tier::umbrae_bans::due(&self.pool, days).await?;
        for did in &due {
            self.ban_purge(did).await?;
        }
        Ok(due.len())
    }

    /// Purge due bans every hour, and at once after each ban or lift,
    /// until aborted.
    pub(crate) async fn run_ban_purges(self: Arc<Self>) {
        loop {
            match self.purge_due_bans().await {
                Ok(n) if n > 0 => tracing::info!(event = "umbrae_bans_purged", purged = n, "banned accounts' Umbrae records were purged"),
                Ok(_) => {}
                Err(error) => tracing::warn!(event = "umbrae_ban_purge_failed", %error, "the Umbrae ban purge failed; it runs again within the hour"),
            }
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(3600)) => {}
                () = self.bans().changed() => {}
            }
        }
    }
}
