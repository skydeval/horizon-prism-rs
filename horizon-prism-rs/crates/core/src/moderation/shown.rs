//! The labels a kryphocron post's readers are shown: each bound kryphocron
//! service's stored labels on the post that still apply, other than the
//! values the gate enforces (`!takedown`, `!suspend`, `!hide`).
//!
//! The private tier's decoration pass is the one caller, with the posts it
//! read for the caller in that request. Every shown label is exactly
//! `{src, uri, val, cts}`: `src` the service's DID, and `cts` the view's own
//! `indexedAt`, so nothing of a stored row but its source and value reaches
//! the body. One label per source and value, whichever of its rows apply.
//! A label covers the post whatever version it was given for, as
//! enforcement does.
//!
//! A row with no `exp` always applies. One with an `exp` applies until
//! `exp + max(0, stored_at − cts)`, `stored_at` being when the view's CID
//! became the row's current one: a label given before this version was
//! stored lasts its duration from that time.

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::sources::BOUND_ROLE;

/// A post the caller was authorized to read: its view's URI, CID and
/// `indexedAt` as served, and when that CID became the row's current one.
pub(crate) struct ShownPost {
    pub uri: String,
    pub cid: String,
    pub indexed_at: String,
    pub stored_at: DateTime<Utc>,
}

/// The labels shown on each post, keyed by its view's `(uri, cid)`; a post
/// with none is absent.
pub(crate) type Shown = HashMap<(String, String), Vec<Value>>;

/// One stored row that may apply, with the statement's own clock.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Row {
    pub src: String,
    pub uri: String,
    pub val: String,
    pub cts: DateTime<Utc>,
    pub exp: Option<DateTime<Utc>>,
    pub at: DateTime<Utc>,
}

/// The one statement, over `$1` the posts' URIs.
fn statement() -> String {
    format!(
        "SELECT e.src, e.uri, e.val, e.cts, e.exp, now() AS at \
         FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
         WHERE e.uri = ANY($1) AND NOT e.neg AND e.verified \
           AND m.role = 'kryphocron' AND {BOUND_ROLE} \
           AND e.val NOT IN ('!takedown', '!suspend', '!hide') \
         ORDER BY e.uri, e.src, e.val"
    )
}

/// The labels a kryphocron post's readers are shown, for `posts`. No posts:
/// no statement. Otherwise the statement runs whether or not a kryphocron
/// service is bound.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn kryphocron_labels(pool: &PgPool, posts: &[ShownPost]) -> Result<Shown, sqlx::Error> {
    if posts.is_empty() {
        return Ok(HashMap::new());
    }
    #[cfg(any(test, feature = "testing"))]
    {
        use crate::test_support::hooks;
        let _ = hooks::injected_in(hooks::SHOWN_LABELS_RUN, pool, "statement");
        if hooks::injected_in(hooks::SHOWN_LABELS_FAIL, pool, "statement") {
            return Err(sqlx::Error::Protocol("injected".into()));
        }
    }
    let mut uris: Vec<&str> = posts.iter().map(|p| p.uri.as_str()).collect();
    uris.sort_unstable();
    uris.dedup();
    let rows: Vec<Row> = sqlx::query_as(&statement()).bind(&uris).fetch_all(pool).await?;
    Ok(shown(posts, &rows))
}

/// [`service_labels`]' statement, over `$1` the subjects and `$2` the
/// sources.
fn service_statement() -> String {
    format!(
        "SELECT DISTINCT ON (e.src, e.uri, e.val) e.src, e.uri, e.cid, e.val, e.cts, e.exp \
         FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
         WHERE e.uri = ANY($1) AND e.src = ANY($2) AND NOT e.neg AND e.verified AND (e.exp IS NULL OR e.exp > now()) \
           AND m.role = 'public' AND {BOUND_ROLE} \
         ORDER BY e.src, e.uri, e.val, e.cts DESC"
    )
}

/// A service label's `src`, `uri`, `cid`, `val`, `cts` and `exp`.
type ServiceLabelRow = (String, String, String, String, DateTime<Utc>, Option<DateTime<Utc>>);

/// `service_labels_attached_total{src_kind}`: the moderation services'
/// labels put on public views (`label_service`, `named`).
pub const METRIC_ATTACHED: &str = "service_labels_attached_total";

/// The public moderation services' labels for public views: for each of
/// `subjects`, one label per `(src, uri, val)` of `srcs`, the newest of
/// its applying rows (not negated, verified, not expired, the source bound
/// with the public role and the role taking the subject). Unsigned: the
/// map is rebuilt, so its signature would not verify; a client wanting the
/// signed label reads the service. `label_service` counts as such in the
/// metric.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn service_labels(pool: &PgPool, subjects: &[String], srcs: &[String], label_service: Option<&str>) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
    if subjects.is_empty() || srcs.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<ServiceLabelRow> = sqlx::query_as(&service_statement())
    .bind(subjects)
    .bind(srcs)
    .fetch_all(pool)
    .await?;
    let mut out: HashMap<String, Vec<Value>> = HashMap::new();
    for (src, uri, cid, val, cts, exp) in rows {
        let kind = if label_service == Some(src.as_str()) { "label_service" } else { "named" };
        metrics::counter!(METRIC_ATTACHED, "src_kind" => kind).increment(1);
        let mut label = json!({"src": src, "uri": uri, "val": val, "cts": cts.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)});
        if !cid.is_empty() {
            label["cid"] = json!(cid);
        }
        if let Some(exp) = exp {
            label["exp"] = json!(exp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        }
        out.entry(uri).or_default().push(label);
    }
    Ok(out)
}

/// The CID of a stored, positive label of one of `srcs` on `uri` with
/// `val`, when one names a CID: the version a removal names to the label
/// service.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn service_label_cid(pool: &PgPool, uri: &str, val: &str, srcs: &[String]) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT cid FROM external_labels WHERE uri = $1 AND val = $2 AND src = ANY($3) AND NOT neg AND cid <> '' ORDER BY cts DESC LIMIT 1")
        .bind(uri)
        .bind(val)
        .bind(srcs)
        .fetch_optional(pool)
        .await
}

/// Whether `row` applies to a version stored at `stored_at`, at the
/// statement's own time. An end past chrono's range never comes.
fn applies(row: &Row, stored_at: DateTime<Utc>) -> bool {
    let Some(exp) = row.exp else {
        return true;
    };
    let shift = (stored_at - row.cts).max(TimeDelta::zero());
    exp.checked_add_signed(shift).is_none_or(|end| end > row.at)
}

/// Per post, one label per `(src, val)` among the rows on its URI that
/// apply to it, in `src`, then `val` order.
fn shown(posts: &[ShownPost], rows: &[Row]) -> Shown {
    let mut by_uri: HashMap<&str, Vec<&Row>> = HashMap::new();
    for row in rows {
        by_uri.entry(row.uri.as_str()).or_default().push(row);
    }
    let mut out = HashMap::new();
    for post in posts {
        let Some(rows) = by_uri.get(post.uri.as_str()) else {
            continue;
        };
        let values: BTreeSet<(&str, &str)> =
            rows.iter().filter(|r| applies(r, post.stored_at)).map(|r| (r.src.as_str(), r.val.as_str())).collect();
        if values.is_empty() {
            continue;
        }
        let labels = values.into_iter().map(|(src, val)| json!({"src": src, "uri": post.uri, "val": val, "cts": post.indexed_at})).collect();
        out.entry((post.uri.clone(), post.cid.clone())).or_insert(labels);
    }
    out
}

#[cfg(test)]
mod tests;
