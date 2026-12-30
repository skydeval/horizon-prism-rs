//! The moderation services bound at this start, with their roles, and what
//! their stored labels say, for the admin pages.
//!
//! `moderation_sources` is set to exactly the configured services at each
//! start, before anything reads the gate. A service taken off the list
//! keeps its stored labels, which stop applying. A service's labels apply
//! only to the subjects its role takes ([`BOUND_ROLE`]).

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use super::subscriber::Role;

/// Bind exactly `sources`, each with its role, in one transaction.
///
/// # Errors
///
/// Database errors.
pub async fn sync(pool: &PgPool, sources: &[(String, Role)]) -> Result<(), sqlx::Error> {
    let dids: Vec<String> = sources.iter().map(|(d, _)| d.clone()).collect();
    let roles: Vec<&str> = sources.iter().map(|(_, r)| r.as_str()).collect();
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM moderation_sources WHERE NOT (did = ANY($1))").bind(&dids).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO moderation_sources (did, role) SELECT * FROM unnest($1::text[], $2::text[]) \
         ON CONFLICT (did) DO UPDATE SET role = EXCLUDED.role",
    )
    .bind(&dids)
    .bind(&roles)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

/// `dids` as public sources (tests).
#[cfg(any(test, feature = "testing"))]
#[must_use]
pub fn public(dids: &[&str]) -> Vec<(String, Role)> {
    dids.iter().map(|d| ((*d).to_string(), Role::Public)).collect()
}

/// The role binding in SQL, for a row `e` of a bound source `m`: a
/// kryphocron source's rows apply only to kryphocron records (collections
/// under `tools.kryphocron.`, and hidden posts and reposts), a public
/// source's only to everything else. The Rust form is [`Role::takes`];
/// `enforced_labels` holds the same rule.
pub const BOUND_ROLE: &str = "((m.role = 'kryphocron') = ((left(e.uri, 5) = 'at://' AND left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.') \
     OR (left(e.uri, 9) = 'at:space/' AND split_part(e.uri, '/', 3) = 'tools.umbrae.space' AND split_part(e.uri, '/', 6) IN ('tools.umbrae.post', 'tools.umbrae.repost'))))";

/// Whether a takedown's `subject` is a kryphocron record.
pub const KRYPHOCRON_SUBJECT: &str = "((left(subject, 5) = 'at://' AND left(split_part(subject, '/', 4), 17) = 'tools.kryphocron.') \
     OR (left(subject, 9) = 'at:space/' AND split_part(subject, '/', 3) = 'tools.umbrae.space' AND split_part(subject, '/', 6) IN ('tools.umbrae.post', 'tools.umbrae.repost')))";

/// The enforced part of `external_labels`, as `enforced_labels` reads it,
/// for a row `e` whose source is bound, [`BOUND_ROLE`] aside.
const IN_FORCE: &str = "NOT e.neg AND e.verified AND (e.exp IS NULL OR e.exp > now()) \
     AND ((e.val = '!takedown') OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:') OR (e.val = '!hide' AND (left(e.uri, 5) = 'at://' OR left(e.uri, 9) = 'at:space/')))";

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
                count(*) FILTER (WHERE m.did IS NOT NULL AND {IN_FORCE} AND {BOUND_ROLE}), \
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
    /// The service's role; `None` when it is no longer configured.
    pub role: Option<Role>,
    pub subject: String,
    pub val: String,
    pub cts: DateTime<Utc>,
    /// Whether it applies now; when not, why.
    pub applies: Result<(), &'static str>,
}

type ServiceRow = (String, String, String, DateTime<Utc>, bool, Option<String>, Option<DateTime<Utc>>, bool, bool);

/// The services' labels standing on `did` and its records (negated ones
/// left out), newest first, at most `limit`.
///
/// # Errors
///
/// Database errors.
pub async fn labels_on(pool: &PgPool, did: &str, limit: i64) -> Result<Vec<ServiceLabel>, sqlx::Error> {
    // A service no longer configured has no `m` row, so its `BOUND_ROLE` is
    // NULL: read as false here, and its reason comes first anyway.
    let rows: Vec<ServiceRow> = sqlx::query_as(&format!(
        "SELECT e.src, e.uri, e.val, e.cts, e.verified, m.role, e.exp, {IN_FORCE}, COALESCE({BOUND_ROLE}, false) \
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
        .map(|(src, subject, val, cts, verified, role, exp, in_force, takes)| {
            let role = role.as_deref().and_then(Role::parse);
            let applies = if role.is_none() {
                Err("the service is no longer configured")
            } else if !verified {
                Err("its signature did not verify")
            } else if exp.is_some_and(|e| e <= Utc::now()) {
                Err("expired")
            } else if !takes {
                Err("not a subject this service's list takes")
            } else if !in_force {
                Err("not a label Prism enforces")
            } else {
                Ok(())
            };
            ServiceLabel { src, role, subject, val, cts, applies }
        })
        .collect())
}

/// A service's label as Look up's cards show it: negations kept, with the
/// record version it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownLabel {
    pub src: String,
    /// The service's role; `None` when it is no longer configured.
    pub role: Option<Role>,
    pub subject: String,
    /// The record version; empty for none.
    pub cid: String,
    pub val: String,
    pub cts: DateTime<Utc>,
    pub neg: bool,
    pub exp: Option<DateTime<Utc>>,
    pub verified: bool,
    /// Whether the role binding takes the subject.
    pub takes: bool,
    /// Whether it is a value Prism enforces, standing.
    pub in_force: bool,
}

type ShownRow = (String, String, String, String, DateTime<Utc>, bool, Option<DateTime<Utc>>, bool, Option<String>, bool, bool);

/// The services' labels on `did` and its records, negated ones kept: the
/// newest row by `cts` for each source, subject and value, newest first,
/// at most `limit`. Runs on `conn`, so the caller can bound it.
///
/// # Errors
///
/// Database errors.
pub async fn labels_shown(conn: &mut sqlx::PgConnection, did: &str, limit: i64) -> Result<Vec<ShownLabel>, sqlx::Error> {
    let rows: Vec<ShownRow> = sqlx::query_as(&format!(
        "SELECT src, uri, cid, val, cts, neg, exp, verified, role, takes, in_force FROM ( \
           SELECT DISTINCT ON (e.src, e.uri, e.val) e.src, e.uri, e.cid, e.val, e.cts, e.neg, e.exp, e.verified, m.role, \
                  COALESCE({BOUND_ROLE}, false) AS takes, {IN_FORCE} AS in_force \
           FROM external_labels e LEFT JOIN moderation_sources m ON m.did = e.src \
           WHERE e.uri = $1 OR left(e.uri, length($1) + 6) = 'at://' || $1 || '/' \
           ORDER BY e.src, e.uri, e.val, e.cts DESC, e.cid \
         ) s ORDER BY cts DESC, uri, val LIMIT $2"
    ))
    .bind(did)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(src, subject, cid, val, cts, neg, exp, verified, role, takes, in_force)| ShownLabel {
            src,
            role: role.as_deref().and_then(Role::parse),
            subject,
            cid,
            val,
            cts,
            neg,
            exp,
            verified,
            takes,
            in_force,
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
         WHERE e.uri = $1 AND e.val IN ('!takedown', '!suspend') AND {IN_FORCE} AND {BOUND_ROLE} ORDER BY 1"
    ))
    .bind(did)
    .fetch_all(pool)
    .await?;
    Ok((own, services))
}
