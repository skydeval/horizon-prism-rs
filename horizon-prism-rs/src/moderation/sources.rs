//! The moderation services bound at this start, and what their stored
//! labels say, for the admin pages.
//!
//! `moderation_sources` is set to exactly the configured services at each
//! start, before anything reads the gate. A service taken off the list
//! keeps its stored labels, which stop applying.

use chrono::{DateTime, Utc};
use sqlx::PgPool;

/// Bind exactly `dids`, in one transaction.
///
/// # Errors
///
/// Database errors.
pub async fn sync(pool: &PgPool, dids: &[String]) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM moderation_sources WHERE NOT (did = ANY($1))").bind(dids).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO moderation_sources (did) SELECT unnest($1::text[]) ON CONFLICT (did) DO NOTHING").bind(dids).execute(&mut *tx).await?;
    tx.commit().await
}

/// The enforced part of `external_labels`, as `enforced_labels` reads it,
/// for a row `e` whose source is bound.
const IN_FORCE: &str = "NOT e.neg AND e.verified AND (e.exp IS NULL OR e.exp > now()) \
     AND ((e.val = '!takedown') OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:') OR (e.val = '!hide' AND left(e.uri, 5) = 'at://'))";

/// One service's stored labels in figures.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Figures {
    /// Labels that apply now.
    pub in_force: i64,
    pub unverified: i64,
    /// Unverified labels received in the last 24 hours.
    pub unverified_day: i64,
}

/// The figures of each of `dids` (bound or not), in their order.
///
/// # Errors
///
/// Database errors.
pub async fn figures(pool: &PgPool, dids: &[String]) -> Result<Vec<(String, Figures)>, sqlx::Error> {
    let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(&format!(
        "SELECT e.src, \
                count(*) FILTER (WHERE m.did IS NOT NULL AND {IN_FORCE}), \
                count(*) FILTER (WHERE NOT e.verified), \
                count(*) FILTER (WHERE NOT e.verified AND e.received_at > now() - interval '24 hours') \
         FROM external_labels e LEFT JOIN moderation_sources m ON m.did = e.src \
         WHERE e.src = ANY($1) GROUP BY e.src"
    ))
    .bind(dids)
    .fetch_all(pool)
    .await?;
    Ok(dids
        .iter()
        .map(|d| {
            let f = rows
                .iter()
                .find(|r| &r.0 == d)
                .map(|r| Figures { in_force: r.1, unverified: r.2, unverified_day: r.3 })
                .unwrap_or_default();
            (d.clone(), f)
        })
        .collect())
}

/// A service's label on an account or one of its records, as Look up shows
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceLabel {
    pub src: String,
    pub subject: String,
    pub val: String,
    pub cts: DateTime<Utc>,
    /// Whether it applies now; when not, why.
    pub applies: Result<(), &'static str>,
}

type ServiceRow = (String, String, String, DateTime<Utc>, bool, bool, Option<DateTime<Utc>>, bool);

/// The services' labels standing on `did` and its records (negated ones
/// left out), newest first, at most `limit`.
///
/// # Errors
///
/// Database errors.
pub async fn labels_on(pool: &PgPool, did: &str, limit: i64) -> Result<Vec<ServiceLabel>, sqlx::Error> {
    let rows: Vec<ServiceRow> = sqlx::query_as(&format!(
        "SELECT e.src, e.uri, e.val, e.cts, e.verified, m.did IS NOT NULL, e.exp, {IN_FORCE} \
         FROM external_labels e LEFT JOIN moderation_sources m ON m.did = e.src \
         WHERE NOT e.neg AND (e.uri = $1 OR left(e.uri, length($1) + 6) = 'at://' || $1 || '/') \
         ORDER BY e.cts DESC LIMIT $2"
    ))
    .bind(did)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(src, subject, val, cts, verified, bound, exp, in_force)| {
            let applies = if !bound {
                Err("the service is no longer configured")
            } else if !verified {
                Err("its signature did not verify")
            } else if exp.is_some_and(|e| e <= Utc::now()) {
                Err("expired")
            } else if !in_force {
                Err("not a label Prism enforces")
            } else {
                Ok(())
            };
            ServiceLabel { src, subject, val, cts, applies }
        })
        .collect())
}

/// Whether an enforced `!takedown` names `did`, and from where: the
/// operator's own, and each bound service's (a `!suspend` counts).
///
/// # Errors
///
/// Database errors.
pub async fn takedowns_of(pool: &PgPool, did: &str) -> Result<(bool, Vec<String>), sqlx::Error> {
    let own: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM labels WHERE subject = $1 AND val = '!takedown')").bind(did).fetch_one(pool).await?;
    let services: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT DISTINCT e.src FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
         WHERE e.uri = $1 AND e.val IN ('!takedown', '!suspend') AND {IN_FORCE} ORDER BY 1"
    ))
    .bind(did)
    .fetch_all(pool)
    .await?;
    Ok((own, services))
}
