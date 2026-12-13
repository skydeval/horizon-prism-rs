//! Members' late edits to public posts.
//!
//! Bluesky's AppView shows one edit made in a post's first 5 minutes and
//! the original after that. Prism keeps a ready member's later edits so
//! Horizon can show them:
//!
//! - **Seen on the firehose only.** Prism is never in the write path and
//!   takes no notice from the client. An update to a ready member's
//!   `app.bsky.feed.post` with a new CID, seen more than 5 minutes and at
//!   most 30 days after Prism first saw the post (Prism's sightings, never
//!   `createdAt`), is kept as a late edit with the CID it replaced. Any
//!   other update is not kept.
//! - **`app.nearhorizon.edits.getEdits`** (query, `uris` 1 to 25, auth
//!   optional): for each post with a kept late edit, the latest one, with
//!   the earlier late ones as `versions`. Everything else is left out.
//! - The author's delete of the post drops its late edits; a takedown of
//!   the post or its author hides them.
//! - Logs and metrics carry fixed words, never a DID or URI.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::db::ids::AccountId;
use crate::xrpc::AppState;
use crate::xrpc::auth::{Params, authenticate, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_EDITS: &str = "app.nearhorizon.edits.getEdits";
/// URIs one call may ask for.
pub const MAX_URIS: usize = 25;
/// `late_edits_total{outcome}`: post updates weighed as late edits.
pub const METRIC: &str = "late_edits_total";
/// Edits seen within this of the post's first sighting are Bluesky's to
/// show; after the other, none is kept.
pub const EARLY: TimeDelta = TimeDelta::minutes(5);
pub const LATE: TimeDelta = TimeDelta::days(30);

/// Whether an update seen at `now` of a post first seen at `first` is a
/// late edit by time.
#[must_use]
pub fn in_window(first: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    now > first + EARLY && now <= first + LATE
}

/// Weigh a firehose update of the public post `uri` (author `author`, row
/// key `(author_id, rkey)`) to `cid` (`cid_db` as stored) at `rev`, before
/// it is written: a ready member's late edit is kept.
///
/// # Errors
///
/// Database errors.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn observe_update(
    conn: &mut PgConnection,
    uri: &str,
    author: &str,
    author_id: AccountId,
    rkey: i64,
    cid: &str,
    cid_db: &[u8],
    record: &Value,
    rev: i64,
) -> Result<(), sqlx::Error> {
    let held: Option<(Vec<u8>, DateTime<Utc>)> = sqlx::query_as(
        "SELECT p.cid, p.indexed_at FROM posts p WHERE p.author = $1 AND p.rkey = $2 AND p.rev < $3 AND p.cid <> $4 \
           AND EXISTS (SELECT 1 FROM members m WHERE m.did = $5 AND m.ready_at IS NOT NULL)",
    )
    .bind(author_id)
    .bind(rkey)
    .bind(rev)
    .bind(cid_db)
    .bind(author)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((replaced, first)) = held else { return Ok(()) };
    let now = Utc::now();
    if !in_window(first, now) {
        let outcome = if now <= first + EARLY { "early" } else { "too_late" };
        metrics::counter!(METRIC, "outcome" => outcome).increment(1);
        return Ok(());
    }
    sqlx::query("INSERT INTO post_late_edits (uri, author_did, cid, record, replaced_cid, seen_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (uri, cid) DO NOTHING")
        .bind(uri)
        .bind(author)
        .bind(cid)
        .bind(record)
        .bind(crate::db::ids::cid_from_db(&replaced))
        .bind(now)
        .execute(&mut *conn)
        .await?;
    metrics::counter!(METRIC, "outcome" => "kept").increment(1);
    Ok(())
}

/// The author deleted the post: its late edits go.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn forget(conn: &mut PgConnection, uri: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM post_late_edits WHERE uri = $1").bind(uri).execute(conn).await?;
    Ok(())
}

/// The `uris` parameter: 1 to 25 post URIs, once each, in order.
fn uris_of(p: &Params) -> Result<Vec<String>, XrpcError> {
    let all = p.all("uris");
    if all.is_empty() || all.len() > MAX_URIS {
        return Err(XrpcError::invalid(format!("Error: uris must have between 1 and {MAX_URIS} items")));
    }
    let mut out: Vec<String> = Vec::with_capacity(all.len());
    for uri in all {
        let ok = uri
            .strip_prefix("at://")
            .and_then(|r| r.split_once('/'))
            .is_some_and(|(did, rest)| proto_blue::syntax::Did::is_valid(did) && rest.strip_prefix("app.bsky.feed.post/").is_some_and(|k| !k.is_empty() && !k.contains('/')));
        if !ok {
            return Err(XrpcError::invalid("Error: uris must be app.bsky.feed.post record URIs"));
        }
        if !out.contains(&uri) {
            out.push(uri);
        }
    }
    Ok(out)
}

/// A kept late edit.
type EditRow = (String, String, String, Value, String, DateTime<Utc>);

/// The edits views of `uris`, in their order, those `hidden` names (a post
/// or an author) left out.
///
/// # Errors
///
/// Database errors.
pub async fn views(pool: &sqlx::PgPool, uris: &[String], hidden: &HashSet<String>) -> Result<Vec<Value>, sqlx::Error> {
    let rows: Vec<EditRow> = sqlx::query_as(
        "SELECT uri, author_did, cid, record, replaced_cid, seen_at FROM post_late_edits WHERE uri = ANY($1) ORDER BY uri, seen_at DESC, cid",
    )
    .bind(uris)
    .fetch_all(pool)
    .await?;
    let at = |t: &DateTime<Utc>| t.to_rfc3339_opts(SecondsFormat::Millis, true);
    let mut by: HashMap<String, Vec<EditRow>> = HashMap::new();
    for r in rows {
        by.entry(r.0.clone()).or_default().push(r);
    }
    let mut out = Vec::new();
    for uri in uris {
        let Some(edits) = by.get(uri) else { continue };
        let Some((_, author, cid, record, replaced, seen)) = edits.first() else { continue };
        if hidden.contains(uri) || hidden.contains(author) {
            continue;
        }
        let mut view = json!({"uri": uri, "cid": cid, "record": record, "editedAt": at(seen), "replacedCid": replaced});
        if edits.len() > 1 {
            view["versions"] = Value::Array(
                edits[1..]
                    .iter()
                    .map(|(_, _, cid, record, replaced, seen)| json!({"cid": cid, "record": record, "editedAt": at(seen), "replacedCid": replaced}))
                    .collect(),
            );
        }
        out.push(view);
    }
    Ok(out)
}

/// `GET getEdits?uris=…` → `{edits}`.
pub async fn get_edits(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(q): RawQuery) -> Result<Response, XrpcError> {
    let ip = request_ip(&app, &headers, peer);
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let viewer = match authorization {
        Some(_) => Some(authenticate(&app, authorization, GET_EDITS).await?.did),
        None => None,
    };
    app.limits.charge(GET_EDITS, Family::Read, viewer.as_deref(), ip)?;
    let uris = uris_of(&Params::parse(q.as_deref()))?;
    let pool = app.hydrator.pool();
    let mut subjects = uris.clone();
    subjects.extend(uris.iter().filter_map(|u| crate::db::locks::uri_author(u)).map(str::to_string));
    let snapshot = app.hydrator.refract_snapshot_now().await;
    let check = crate::refract::RefractCheck::default();
    let gates = crate::moderation::gate_many(pool, &subjects, crate::refract::RefractView { snapshot: &snapshot, check: &check }).await?;
    let hidden: HashSet<String> = gates.into_iter().filter(|(_, g)| g.is_hidden()).map(|(s, _)| s).collect();
    let edits = views(pool, &uris, &hidden).await?;
    let mut r = axum::Json(json!({ "edits": edits })).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("public, max-age=30"));
    Ok(r)
}

/// The route, merged into the app by `serve`.
pub fn router(app: AppState) -> Router {
    Router::new().route(&crate::admin::usage::path("edits", GET_EDITS), get(get_edits)).with_state(app)
}

#[cfg(test)]
mod tests;
