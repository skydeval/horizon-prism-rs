//! Twin labels and takedowns on hidden posts (design §13).
//!
//! - A twin's `!takedown` on a hidden post or repost withholds its row: `checked =
//!   'withheld'`, CID kept, value emptied, in one statement under the
//!   space's lock. The row stays so `held` is exact and op logs reconcile.
//! - On an author's DID: every post, like and repost of theirs, and their
//!   hidden profile, in every space.
//!   Policy, member, group and labeler records are never withheld.
//! - A restore queues the space's sync; the apply leaves the repo out of
//!   the cursor once nothing refuses its withheld rows, and the next sync
//!   fetches it in full.
//! - At every start with Umbrae on, before any route is mounted, rows the
//!   takedown set refuses now are withheld.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use serde_json::Value;
use sqlx::PgPool;

use super::Umbrae;
use super::engine::lock_space;
use crate::moderation::takedown_worker::{HiddenTakedowns, Removal, Restore};

/// Umbrae posts as the takedown worker removes and restores them. Works
/// whether or not Umbrae runs: `umbrae` is filled once it does, and only
/// the two restore calls read it.
#[derive(Clone)]
pub(crate) struct Takedowns {
    pool: PgPool,
    umbrae: Arc<OnceLock<Arc<Umbrae>>>,
}

impl Takedowns {
    #[must_use]
    pub(crate) fn new(pool: PgPool, umbrae: Arc<OnceLock<Arc<Umbrae>>>) -> Self {
        Self { pool, umbrae }
    }
}

#[async_trait]
impl HiddenTakedowns for Takedowns {
    async fn withhold(&self, _removal: Removal, uri: &str) -> Result<u64, sqlx::Error> {
        withhold(&self.pool, uri).await
    }

    async fn withhold_author(&self, _removal: Removal, did: &str) -> Result<u64, sqlx::Error> {
        withhold_author(&self.pool, did).await
    }

    async fn restore_state(&self, uri: &str) -> Result<Restore, sqlx::Error> {
        restore_state(&self.pool, self.umbrae.get().map(AsRef::as_ref), uri).await
    }

    async fn restore_author(&self, did: &str) -> Result<(), sqlx::Error> {
        restore_author(&self.pool, self.umbrae.get().map(AsRef::as_ref), did).await
    }
}

/// Withhold the posts, likes and reposts of space `$1` matching `filter`, deleting
/// their mentions and notification targets (content) in the same statement;
/// counts the rows.
fn withhold_statement(filter: &str) -> String {
    format!(
        "WITH w AS (UPDATE private_space_records SET checked = 'withheld', value = '\\x'::bytea, created_at = NULL, reply_root = NULL, reply_parent = NULL, quote = NULL \
                    WHERE space_id = $1 AND {filter} AND checked IN ('post', 'like', 'repost', 'profile', 'feed', 'pa_post', 'pa_like', 'pa_repost') RETURNING space_id, repo, collection, rkey), \
              d AS (DELETE FROM private_space_mentions m USING w \
                    WHERE (m.space_id, m.repo, m.collection, m.rkey) = (w.space_id, w.repo, w.collection, w.rkey)), \
              n AS (DELETE FROM private_umbrae_notify_targets t USING w \
                    WHERE (t.space_id, t.repo, t.collection, t.rkey) = (w.space_id, w.repo, w.collection, w.rkey)) \
         SELECT count(*) FROM w"
    )
}

/// Withhold a hidden post's row(s) by URI, whatever space holds it. Works
/// whether or not Umbrae runs: one statement, no sync.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn withhold(pool: &PgPool, uri: &str) -> Result<u64, sqlx::Error> {
    let spaces: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT space_id FROM private_space_records WHERE uri = $1").bind(uri).fetch_all(pool).await?;
    let mut n = 0;
    for id in spaces {
        let mut tx = pool.begin().await?;
        lock_space(&mut tx, id).await?;
        let w: i64 = sqlx::query_scalar(&withhold_statement("uri = $2"))
        .bind(id)
        .bind(uri)
        .fetch_one(&mut *tx)
        .await?;
        n += u64::try_from(w).unwrap_or(0);
        tx.commit().await?;
    }
    Ok(n)
}

/// Withhold every post, like and repost by `did`, in every space.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn withhold_author(pool: &PgPool, did: &str) -> Result<u64, sqlx::Error> {
    let spaces: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT space_id FROM private_space_records WHERE repo = $1 AND checked IN ('post', 'like', 'repost', 'profile', 'feed', 'pa_post', 'pa_like', 'pa_repost')").bind(did).fetch_all(pool).await?;
    let mut n = 0;
    for id in spaces {
        let mut tx = pool.begin().await?;
        lock_space(&mut tx, id).await?;
        let w: i64 = sqlx::query_scalar(&withhold_statement("repo = $2"))
        .bind(id)
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
        n += u64::try_from(w).unwrap_or(0);
        tx.commit().await?;
    }
    Ok(n)
}

/// Whether the hidden post or repost at `uri` is held as itself again.
/// Off, every restore waits.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn restore_state(pool: &PgPool, umbrae: Option<&Umbrae>, uri: &str) -> Result<Restore, sqlx::Error> {
    let Some((u, kind)) = super::duty::hidden_record(uri) else { return Ok(Restore::NotFound) };
    let row: Option<(i64, String)> =
        sqlx::query_as("SELECT space_id, checked FROM private_space_records WHERE uri = $1 ORDER BY checked = $2 DESC LIMIT 1").bind(uri).bind(kind).fetch_optional(pool).await?;
    if row.as_ref().is_some_and(|(_, c)| c == kind) {
        return Ok(Restore::Found);
    }
    let space = u.space().to_string();
    let space_row: Option<(i64, bool, Option<Vec<u8>>)> =
        sqlx::query_as("SELECT id, deleted, sealed_cred FROM private_spaces WHERE uri = $1").bind(&space).fetch_optional(pool).await?;
    let Some((id, deleted, sealed)) = space_row else { return Ok(Restore::NotFound) };
    if deleted {
        return Ok(Restore::NotFound);
    }
    let Some(u) = umbrae else { return Ok(Restore::Waiting) };
    if u.credential(id, sealed.as_deref()).is_none_or(|c| c.needs_renewal(super::unix_now(), 0)) {
        return Ok(Restore::Waiting);
    }
    // Two syncs: the first leaves the repo out of its cursor, the second
    // fetches it in full.
    u.queue_sync(id);
    if row.is_none() {
        return Ok(Restore::NotFound);
    }
    Ok(Restore::Queued)
}

/// An author's takedown ended: queue a sync of each space holding their
/// withheld rows (the apply restores them from state).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn restore_author(pool: &PgPool, umbrae: Option<&Umbrae>, did: &str) -> Result<(), sqlx::Error> {
    let Some(u) = umbrae else { return Ok(()) };
    let spaces: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT space_id FROM private_space_records WHERE repo = $1 AND checked = 'withheld'").bind(did).fetch_all(pool).await?;
    for id in spaces {
        u.queue_sync(id);
    }
    Ok(())
}

impl Umbrae {
    /// At the start: withhold every post, like and repost the takedown set refuses
    /// now (data kept from an earlier run never reaches a reader).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn reconcile_withheld(&self) -> Result<u64, sqlx::Error> {
        let subjects: Vec<String> = sqlx::query_scalar("SELECT subject FROM takedowns WHERE state IN ('removing', 'active')").fetch_all(&self.pool).await?;
        let mut n = 0;
        for s in subjects {
            n += if s.starts_with("did:") {
                withhold_author(&self.pool, &s).await?
            } else if super::duty::hidden_record(&s).is_some() {
                withhold(&self.pool, &s).await?
            } else {
                0
            };
        }
        Ok(n)
    }

    /// The twins' labels on hidden posts, shown to whoever may see them:
    /// `{src, uri, val, cts}` with `cts` the view's `indexedAt`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn twin_labels(&self, uris: &[String]) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
        if uris.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<(String, String, chrono::DateTime<chrono::Utc>)> =
            sqlx::query_as("SELECT uri, cid, cid_at FROM private_space_records WHERE uri = ANY($1) AND checked = 'post'").bind(uris).fetch_all(&self.pool).await?;
        let posts: Vec<crate::moderation::shown::ShownPost> = rows.into_iter().map(|(uri, cid, at)| crate::moderation::shown::ShownPost { uri, cid, indexed_at: crate::hydration::ts(at), stored_at: at }).collect();
        Ok(crate::moderation::shown::kryphocron_labels(&self.pool, &posts).await?.into_iter().map(|((uri, _), labels)| (uri, labels)).collect())
    }
}
