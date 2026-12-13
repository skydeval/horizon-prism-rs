//! Writers' and authorities' account status (design §7.6), for
//! `ViewContext::is_active`, and account deletion (§17.1).
//!
//! - A DID Prism indexes (an `actors` row) is the refresher's: Umbrae
//!   queues an `identity_refresh` (reason `account`) and copies the
//!   `actors` answer once it is newer than the refresh it queued, its age
//!   the `status_checked_at`.
//! - Any other DID: `getRepoStatus` on its PDS, read by the refresher's
//!   rule ([`crate::identity::refresher::classify_repo_status`]). A
//!   non-active answer counts only when the document, re-resolved past
//!   every cache, still names the endpoint that gave it. Suspicions are
//!   kept beside the status, never in `actors`.
//! - A `deleted` result purges the account's records in every space and
//!   its spaces, and keeps its DID so nothing of it is stored again.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};

use super::Umbrae;
use crate::identity::refresher::{RefreshReason, StatusRead, classify_repo_status, classify_resolution};
use crate::identity::{IdentityResolver, ResolveIntent, parse_did};
use crate::net::client::{BodyCap, NetClient, RequestOptions};

/// A status is checked again after this long.
pub(crate) const RECHECK: TimeDelta = TimeDelta::hours(1);
/// At most this many DIDs per round.
const ROUND: usize = 100;

/// The checker's parts and its memory of what it queued.
pub(crate) struct Writers {
    resolver: Option<IdentityResolver>,
    client: Option<NetClient>,
    noted: Mutex<HashSet<String>>,
    queued: Mutex<HashMap<String, DateTime<Utc>>>,
}

impl Writers {
    /// Over `resolver` (made quiet) and `client` (the no-redirect one).
    pub(crate) fn new(resolver: Option<&IdentityResolver>, client: Option<NetClient>) -> Self {
        Self {
            resolver: resolver.map(|r| r.with_intent(crate::net::Intent::Internal).directory_only().quiet()),
            client,
            noted: Mutex::new(HashSet::new()),
            queued: Mutex::new(HashMap::new()),
        }
    }

    /// Look at these DIDs' status at the next round.
    pub(crate) fn note(&self, dids: &[String]) {
        self.noted.lock().unwrap_or_else(PoisonError::into_inner).extend(dids.iter().cloned());
    }

    fn take_noted(&self) -> Vec<String> {
        std::mem::take(&mut *self.noted.lock().unwrap_or_else(PoisonError::into_inner)).into_iter().collect()
    }
}

/// A writer's stored status.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct WriterRow {
    pub deletion_suspect_at: Option<DateTime<Utc>>,
    pub deletion_suspect_src: Option<String>,
}

impl Umbrae {
    /// Store `did`'s status as of `at`.
    pub(crate) async fn put_status(&self, did: &str, status: &str, at: DateTime<Utc>, clear_suspicion: bool) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_space_writers (did, status, checked_at) VALUES ($1, $2, $3) \
             ON CONFLICT (did) DO UPDATE SET status = EXCLUDED.status, checked_at = EXCLUDED.checked_at, \
               deletion_suspect_at = CASE WHEN $4 THEN NULL ELSE private_space_writers.deletion_suspect_at END, \
               deletion_suspect_src = CASE WHEN $4 THEN NULL ELSE private_space_writers.deletion_suspect_src END",
        )
        .bind(did)
        .bind(status)
        .bind(at)
        .bind(clear_suspicion)
        .execute(&self.pool)
        .await?;
        if status == "active" {
            sqlx::query("DELETE FROM private_space_gone WHERE did = $1").bind(did).execute(&self.pool).await?;
        }
        Ok(())
    }

    async fn put_suspicion(&self, did: &str, since: DateTime<Utc>, source: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_space_writers (did, status, checked_at, deletion_suspect_at, deletion_suspect_src) \
             VALUES ($1, 'unknown', 'epoch', $2, $3) \
             ON CONFLICT (did) DO UPDATE SET deletion_suspect_at = EXCLUDED.deletion_suspect_at, deletion_suspect_src = EXCLUDED.deletion_suspect_src",
        )
        .bind(did)
        .bind(since)
        .bind(source)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// `did`'s stored status row.
    pub(crate) async fn writer_row(&self, did: &str) -> Result<Option<WriterRow>, sqlx::Error> {
        sqlx::query_as("SELECT deletion_suspect_at, deletion_suspect_src FROM private_space_writers WHERE did = $1")
            .bind(did)
            .fetch_optional(&self.pool)
            .await
    }

    /// Check one DID's status now, whatever its age. Returns what was read.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn check_status(&self, did: &str) -> Result<StatusRead, sqlx::Error> {
        let actor: Option<(String, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT a.account_status, a.status_checked_at FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = $1)",
        )
        .bind(did)
        .fetch_optional(&self.pool)
        .await?;
        let now = Utc::now();
        if let Some((status, checked)) = actor {
            let queued = self.writers.queued.lock().unwrap_or_else(PoisonError::into_inner).get(did).copied();
            let counts = checked.is_some_and(|t| queued.map_or(now - t <= RECHECK, |q| t > q));
            if let (true, Some(at)) = (counts, checked) {
                self.writers.queued.lock().unwrap_or_else(PoisonError::into_inner).remove(did);
                if status == "deleted" {
                    self.purge_account(did).await?;
                    return Ok(StatusRead::Deleted("actors_deleted"));
                }
                self.put_status(did, &status, at, true).await?;
                return Ok(StatusRead::Status(status));
            }
            if queued.is_none_or(|q| now - q > RECHECK) {
                sqlx::query(
                    "INSERT INTO identity_refresh (did, reasons, not_before) VALUES ($1, $2, now()) \
                     ON CONFLICT (did) DO UPDATE SET reasons = identity_refresh.reasons | EXCLUDED.reasons",
                )
                .bind(did)
                .bind(RefreshReason::ACCOUNT)
                .execute(&self.pool)
                .await?;
                self.writers.queued.lock().unwrap_or_else(PoisonError::into_inner).insert(did.to_string(), now);
            }
            return Ok(StatusRead::Failure);
        }
        let read = self.read_unindexed(did).await?;
        match &read {
            StatusRead::Status(s) if s == "deleted" => self.purge_account(did).await?,
            StatusRead::Status(s) => self.put_status(did, s, now, true).await?,
            StatusRead::Deleted(_) => self.purge_account(did).await?,
            StatusRead::Suspect { since, source } => self.put_suspicion(did, *since, source).await?,
            StatusRead::Failure => {}
        }
        Ok(read)
    }

    /// The refresher's rule for a DID with no `actors` row.
    async fn read_unindexed(&self, did: &str) -> Result<StatusRead, sqlx::Error> {
        let (Some(resolver), Some(client)) = (&self.writers.resolver, &self.writers.client) else {
            return Ok(StatusRead::Failure);
        };
        let Ok(target) = parse_did(did) else {
            return Ok(StatusRead::Failure);
        };
        let prev = self.writer_row(did).await?;
        let (prev_src, prev_since) = (prev.as_ref().and_then(|p| p.deletion_suspect_src.clone()), prev.as_ref().and_then(|p| p.deletion_suspect_at));
        let now = Utc::now();
        let cached = match resolver.resolve(did, ResolveIntent::AdmittedAuthor).await {
            Ok(doc) => doc,
            Err(_) => match resolver.refresh_now(did, ResolveIntent::AdmittedAuthor).await {
                Ok(f) => f.doc,
                Err(e) => return Ok(classify_resolution(&target, &e, prev_src.as_deref(), prev_since, now)),
            },
        };
        let Some(endpoint) = crate::identity::keys::extract(&cached, did).pds else {
            return Ok(StatusRead::Failure);
        };
        let ask = |endpoint: String| {
            let prev_src = prev_src.clone();
            async move {
            let url = format!("{endpoint}/xrpc/com.atproto.sync.getRepoStatus?did={}", url::form_urlencoded::byte_serialize(did.as_bytes()).collect::<String>());
            match client.get(&url, &RequestOptions::new(BodyCap::REPO_STATUS).timeout(Duration::from_secs(15))).await {
                Ok(r) => classify_repo_status(r.status.as_u16(), &r.body, &endpoint, prev_src.as_deref(), prev_since, now),
                Err(_) => StatusRead::Failure,
            }
            }
        };
        let first = ask(endpoint.clone()).await;
        if first == StatusRead::Status("active".to_string()) {
            return Ok(first);
        }
        // Anything but active: re-resolve past every cache, and act only on
        // the current endpoint's answer.
        let fresh = match resolver.refresh_now(did, ResolveIntent::AdmittedAuthor).await {
            Ok(f) => f.doc,
            Err(e) => return Ok(classify_resolution(&target, &e, prev_src.as_deref(), prev_since, now)),
        };
        match crate::identity::keys::extract(&fresh, did).pds {
            Some(current) if current == endpoint => Ok(first),
            Some(current) => Ok(ask(current).await),
            None => Ok(StatusRead::Failure),
        }
    }

    /// Delete everything of a deleted account (§17.1): its records in
    /// every space, its repo from every cursor, the spaces it is the
    /// authority of, and its derived rows; its DID is kept so nothing of it
    /// is stored again.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn purge_account(&self, did: &str) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let authored: Vec<i64> = sqlx::query_scalar("DELETE FROM private_spaces WHERE authority = $1 RETURNING id").bind(did).fetch_all(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_records WHERE repo = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("UPDATE private_spaces SET cursor = cursor #- ARRAY['repos', $1] WHERE cursor IS NOT NULL").bind(did).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO private_space_gone (did) VALUES ($1) ON CONFLICT DO NOTHING").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_writers WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_asks WHERE asked = $1").bind(did).execute(&mut *tx).await?;
        // Its seen row, and every mention of it (its own posts'
        // mentions went with the records).
        sqlx::query("DELETE FROM private_umbrae_seen WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_private_seen WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_notify_targets WHERE recipient = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_umbrae_follow_notes WHERE owner_did = $1 OR account_did = $1").bind(did).execute(&mut *tx).await?;
        // Umbrae v0.10.13: its notification preference history.
        sqlx::query("DELETE FROM private_umbrae_prefs_history WHERE did = $1").bind(did).execute(&mut *tx).await?;
        // Its counted votes.
        crate::private_tier::polls::purge_account(&mut tx, did).await?;
        // Umbrae v0.11.0: the posts kept from before the rule on replies
        // under public posts, theirs and those in the spaces they held.
        sqlx::query("DELETE FROM private_umbrae_grandfathered WHERE repo = $1 OR space_id = ANY($2)").bind(did).bind(&authored).execute(&mut *tx).await?;
        // Invitations to it, and those it made.
        sqlx::query("DELETE FROM private_umbrae_community_invites WHERE did = $1 OR by_did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_mentions WHERE mentioned_did = $1").bind(did).execute(&mut *tx).await?;
        // Its hidden block lists' pairs (its only-me space went
        // above), and every pair listing it.
        sqlx::query("DELETE FROM private_umbrae_blocks WHERE owner = $1 OR blocked = $1").bind(did).execute(&mut *tx).await?;
        // Its subscribed lists' mutes, and every mute of it.
        sqlx::query("DELETE FROM private_umbrae_mutes WHERE owner = $1 OR muted = $1").bind(did).execute(&mut *tx).await?;
        // Its own list items (its only-me space went above). Other
        // owners' follows and list items naming it stay, under their own
        // space's lock: the gone set keeps them out of every read and of
        // the next recompute (§32.E).
        sqlx::query("DELETE FROM private_umbrae_list_items WHERE owner = $1").bind(did).execute(&mut *tx).await?;
        // Umbrae v0.7.4: whether it had a profile space.
        sqlx::query("DELETE FROM private_umbrae_profile_owners WHERE did = $1").bind(did).execute(&mut *tx).await?;
        sqlx::query("UPDATE private_spaces SET pending_by = NULL WHERE pending_by = $1").bind(did).execute(&mut *tx).await?;
        // Labels on its account or its hidden posts: told apart here, not in SQL.
        let labels: Vec<(i64, String, String)> = sqlx::query_as("SELECT space_id, rkey, uri FROM private_space_labels").fetch_all(&mut *tx).await?;
        let (mut ids, mut rkeys) = (Vec::new(), Vec::new());
        for (space_id, rkey, uri) in labels {
            if super::labels::subject_of(&uri).as_deref() == Some(did) {
                ids.push(space_id);
                rkeys.push(rkey);
            }
        }
        if !ids.is_empty() {
            sqlx::query("DELETE FROM private_space_labels WHERE (space_id, rkey) IN (SELECT i, k FROM unnest($1::bigint[], $2::text[]) AS u (i, k))")
                .bind(&ids)
                .bind(&rkeys)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        for id in authored {
            self.drop_held(id);
        }
        tracing::info!(event = "umbrae_account_purged", "a deleted account's Umbrae records were removed");
        Ok(())
    }

    /// The writers to look at now: those noted since the last round, and
    /// every stored one whose status is over an hour old.
    async fn due_writers(&self) -> Result<Vec<String>, sqlx::Error> {
        let mut dids: Vec<String> = self.writers.take_noted();
        let old: Vec<String> = sqlx::query_scalar("SELECT did FROM private_space_writers WHERE checked_at < now() - interval '1 hour' ORDER BY checked_at LIMIT $1")
            .bind(i64::try_from(ROUND).unwrap_or(100))
            .fetch_all(&self.pool)
            .await?;
        let fresh: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_writers WHERE did = ANY($1) AND checked_at >= now() - interval '1 hour'")
            .bind(&dids)
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .collect();
        dids.retain(|d| !fresh.contains(d));
        dids.extend(old);
        dids.sort();
        dids.dedup();
        dids.truncate(ROUND);
        Ok(dids)
    }

    /// Check statuses until aborted, every 30 seconds.
    pub(crate) async fn run_writers(self: Arc<Self>) {
        loop {
            match self.due_writers().await {
                Ok(dids) => {
                    for did in dids {
                        if let Err(error) = self.check_status(&did).await {
                            tracing::warn!(event = "umbrae_status_check_failed", %error, "an Umbrae writer's status could not be stored");
                        }
                    }
                }
                Err(error) => tracing::warn!(event = "umbrae_status_round_failed", %error, "the Umbrae status checks could not read their rows"),
            }
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    }
}
