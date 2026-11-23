//! `app.nearhorizon.settings.get` and `app.nearhorizon.settings.put`: a
//! member's client settings, synced between its Horizon clients.
//!
//! - Per account, a map of setting name to `{value, updatedAt}`. Values are
//!   kept whole (any JSON) and never interpreted.
//! - Only the account itself reads or writes its map: the service JWT's
//!   verified issuer is the only DID a caller can name. A member, ready or
//!   not (`prepare_private_own`); anyone else `NotEnrolled`. Charged to the
//!   `private` per-DID bucket. Kept in every public-indexing mode.
//! - `put` merges: per name, the entry with the later `updatedAt` wins, so
//!   an out-of-order push never rolls a setting back. An equal time keeps
//!   the stored entry. `{value: null}` deletes, kept as a tombstone with its
//!   `updatedAt`; tombstones are left out of every answer.
//! - Limits: 64 KiB per value and 256 KiB of values per account
//!   (serialized), names of 1 to 64 letters, digits, `.`, `_`, `-`, 256
//!   names per put, `updatedAt` at most 5 minutes ahead. An invalid put
//!   writes nothing.
//! - The write re-checks membership under the DID's shared lock, so it
//!   never lands after the member's purge; the purge deletes the rows.
//! - Answers carry `Cache-Control: private, no-store`. Values are never
//!   logged.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, PgPool};

use crate::xrpc::AppState;
use crate::xrpc::auth::prepare_private_own;
use crate::xrpc::errors::XrpcError;

pub const GET_SETTINGS: &str = "app.nearhorizon.settings.get";
pub const PUT_SETTINGS: &str = "app.nearhorizon.settings.put";
/// One value's serialized size at most.
pub const MAX_VALUE_BYTES: usize = 64 * 1024;
/// The serialized size of all of one account's values at most.
pub const MAX_TOTAL_BYTES: usize = 256 * 1024;
/// A setting name's length at most, in characters.
pub const MAX_KEY_CHARS: usize = 64;
/// Names one put may carry at most.
pub const MAX_PUT_KEYS: usize = 256;
/// How far ahead of this AppView's clock an `updatedAt` may be.
pub const MAX_FUTURE: TimeDelta = TimeDelta::minutes(5);
/// `Cache-Control` on every answer: it is the caller's own.
pub const CACHE_CONTROL: &str = "private, no-store";

/// Whether `key` is a setting name: 1 to 64 of letters, digits, `.`, `_`, `-`.
#[must_use]
pub fn valid_key(key: &str) -> bool {
    !key.is_empty() && key.len() <= MAX_KEY_CHARS && key.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// One stored or incoming entry: its value (`None` for a deletion), the
/// value's serialized size, and its time.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub value: Option<Value>,
    pub size: usize,
    pub updated_at: DateTime<Utc>,
}

/// A put's entries, checked against the limits that need no stored state.
///
/// # Errors
///
/// `InvalidRequest` for a malformed input, a bad name, a missing field, an
/// `updatedAt` that is not a datetime or is too far ahead; `ValueTooLarge`
/// for a value over [`MAX_VALUE_BYTES`].
pub fn put_input(body: &[u8], now: DateTime<Utc>) -> Result<BTreeMap<String, Entry>, XrpcError> {
    let rules = Rules { field: "settings", max_keys: MAX_PUT_KEYS, max_value: MAX_VALUE_BYTES, valid_key, bad_key: "a setting name must be 1 to 64 letters, digits, '.', '_' or '-'" };
    entries_input(body, now, &rules)
}

/// What a put of one kind of synced map accepts.
pub struct Rules {
    /// The input's field holding the map.
    pub field: &'static str,
    pub max_keys: usize,
    /// One value's serialized size at most.
    pub max_value: usize,
    pub valid_key: fn(&str) -> bool,
    /// What a good key is, in words.
    pub bad_key: &'static str,
}

/// A put's entries under `rules`: [`put_input`] for any synced map.
///
/// # Errors
///
/// As [`put_input`].
pub fn entries_input(body: &[u8], now: DateTime<Utc>, rules: &Rules) -> Result<BTreeMap<String, Entry>, XrpcError> {
    let v: Value = serde_json::from_slice(body).map_err(|_| XrpcError::invalid("Error: the input must be a JSON object"))?;
    let field = rules.field;
    let settings = v.get(field).and_then(Value::as_object).ok_or_else(|| XrpcError::invalid(format!("Error: {field} must be an object")))?;
    if settings.len() > rules.max_keys {
        return Err(XrpcError::invalid(format!("Error: {field} must not have more than {} names", rules.max_keys)));
    }
    let mut out = BTreeMap::new();
    for (key, entry) in settings {
        if !(rules.valid_key)(key) {
            return Err(XrpcError::invalid(format!("Error: {}", rules.bad_key)));
        }
        let entry = entry.as_object().ok_or_else(|| XrpcError::invalid("Error: each setting must be an object"))?;
        let value = entry.get("value").ok_or_else(|| XrpcError::invalid("Error: each setting needs a value"))?;
        let at = entry.get("updatedAt").and_then(Value::as_str).ok_or_else(|| XrpcError::invalid("Error: each setting needs an updatedAt"))?;
        let updated_at = DateTime::parse_from_rfc3339(at)
            .map_err(|_| XrpcError::invalid("Error: updatedAt must be a datetime"))?
            .with_timezone(&Utc);
        if updated_at > now + MAX_FUTURE {
            return Err(XrpcError::invalid("Error: updatedAt is too far in the future"));
        }
        let (value, size) = if value.is_null() {
            (None, 0)
        } else {
            let size = serde_json::to_vec(value).map_or(usize::MAX, |b| b.len());
            if size > rules.max_value {
                return Err(XrpcError::new(StatusCode::BAD_REQUEST, "ValueTooLarge", format!("Error: a value is over {} bytes", rules.max_value)));
            }
            (Some(value.clone()), size)
        };
        out.insert(key.clone(), Entry { value, size, updated_at });
    }
    Ok(out)
}

/// Merge `incoming` into `stored`, newest wins per name (an equal time
/// keeps the stored entry). The names whose entry changed.
pub fn merge(stored: &mut BTreeMap<String, Entry>, incoming: BTreeMap<String, Entry>) -> Vec<String> {
    let mut changed = Vec::new();
    for (key, entry) in incoming {
        let newer = stored.get(&key).is_none_or(|s| entry.updated_at > s.updated_at);
        // A deletion of a name never held is kept too: it orders later puts.
        if newer {
            stored.insert(key.clone(), entry);
            changed.push(key);
        }
    }
    changed
}

/// The serialized size of the live values.
#[must_use]
pub fn total(stored: &BTreeMap<String, Entry>) -> usize {
    stored.values().filter(|e| e.value.is_some()).map(|e| e.size).sum()
}

/// The answer's `settings`: the live entries, tombstones left out.
#[must_use]
pub fn answer_map(stored: &BTreeMap<String, Entry>) -> Value {
    json!({"settings": live_entries(stored)})
}

/// The live entries as `{name: {value, updatedAt}}`, tombstones left out.
#[must_use]
pub fn live_entries(stored: &BTreeMap<String, Entry>) -> Value {
    let mut m = Map::new();
    for (key, e) in stored {
        if let Some(v) = &e.value {
            m.insert(key.clone(), json!({"value": v, "updatedAt": e.updated_at.to_rfc3339_opts(SecondsFormat::AutoSi, true)}));
        }
    }
    Value::Object(m)
}

type Row = (String, Option<Value>, i32, DateTime<Utc>);

/// Where a synced map is stored: its table (`did`, `key`, `value`, `size`,
/// `updated_at`, `deleted`, as `client_settings`), the most its live
/// values may take, and an optional check of the merged map.
pub struct Store {
    pub table: &'static str,
    pub max_total: usize,
}

/// Client settings' store.
pub const SETTINGS_STORE: Store = Store { table: "client_settings", max_total: MAX_TOTAL_BYTES };

async fn load(conn: &mut PgConnection, did: &str) -> Result<BTreeMap<String, Entry>, sqlx::Error> {
    load_from(conn, &SETTINGS_STORE, did).await
}

/// `did`'s entries in `store`, tombstones too.
///
/// # Errors
///
/// Database errors.
pub async fn load_from(conn: &mut PgConnection, store: &Store, did: &str) -> Result<BTreeMap<String, Entry>, sqlx::Error> {
    let rows: Vec<Row> = sqlx::query_as(&format!("SELECT key, value, size, updated_at FROM {} WHERE did = $1", store.table)).bind(did).fetch_all(conn).await?;
    Ok(rows
        .into_iter()
        .map(|(k, value, size, updated_at)| (k, Entry { value, size: usize::try_from(size).unwrap_or(0), updated_at }))
        .collect())
}

/// The caller's settings as stored.
///
/// # Errors
///
/// Database errors.
pub async fn read(pool: &PgPool, did: &str) -> Result<BTreeMap<String, Entry>, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    load(&mut conn, did).await
}

/// A put's outcome.
#[derive(Debug, Clone, PartialEq)]
pub enum Put {
    /// Merged and stored: the account's settings now.
    Stored(BTreeMap<String, Entry>),
    /// The merged values would be over [`MAX_TOTAL_BYTES`]; nothing written.
    TooLarge,
    /// No `members` row under the lock; nothing written.
    NotMember,
}

/// Merge `incoming` into `did`'s settings, under the DID's shared lock
/// (so never after its purge) and the settings' own lock (so two puts of
/// one account do not race the total).
///
/// # Errors
///
/// Database errors.
pub async fn write(pool: &PgPool, did: &str, incoming: BTreeMap<String, Entry>) -> Result<Put, sqlx::Error> {
    write_to(pool, &SETTINGS_STORE, did, incoming, |_| None).await.map(|(put, _)| put)
}

/// [`write`] for any `store`: `check` sees the merged map before anything
/// is written, and a refusal (its words) writes nothing.
///
/// # Errors
///
/// Database errors.
pub async fn write_to(
    pool: &PgPool,
    store: &Store,
    did: &str,
    incoming: BTreeMap<String, Entry>,
    check: impl Fn(&BTreeMap<String, Entry>) -> Option<String>,
) -> Result<(Put, Option<String>), sqlx::Error> {
    let mut tx = pool.begin().await?;
    crate::db::locks::lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(did).fetch_one(&mut *tx).await?;
    if !member {
        return Ok((Put::NotMember, None));
    }
    let table = store.table;
    sqlx::query(&format!("SELECT pg_advisory_xact_lock(hashtextextended('{table}:' || $1, 0))")).bind(did).execute(&mut *tx).await?;
    let mut stored = load_from(&mut tx, store, did).await?;
    let changed = merge(&mut stored, incoming);
    if total(&stored) > store.max_total {
        return Ok((Put::TooLarge, None));
    }
    if let Some(why) = check(&stored) {
        return Ok((Put::Stored(BTreeMap::new()), Some(why)));
    }
    for key in &changed {
        let Some(e) = stored.get(key) else { continue };
        sqlx::query(&format!(
            "INSERT INTO {table} (did, key, value, size, updated_at, deleted) VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (did, key) DO UPDATE SET value = EXCLUDED.value, size = EXCLUDED.size, updated_at = EXCLUDED.updated_at, deleted = EXCLUDED.deleted \
             WHERE {table}.updated_at < EXCLUDED.updated_at"
        ))
        .bind(did)
        .bind(key)
        .bind(&e.value)
        .bind(i32::try_from(e.size).unwrap_or(i32::MAX))
        .bind(e.updated_at)
        .bind(e.value.is_none())
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok((Put::Stored(stored), None))
}

/// Every client setting of `did`, for its purge.
///
/// # Errors
///
/// Database errors.
pub async fn forget(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM client_settings WHERE did = $1").bind(did).execute(conn).await?;
    Ok(())
}

fn respond(body: &Value) -> Response {
    let mut r = Json(body).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL));
    r
}

/// `GET /xrpc/app.nearhorizon.settings.get` → `{settings}`.
pub async fn get_settings(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&app, &headers, peer, GET_SETTINGS).await?;
    let stored = read(app.hydrator.pool(), &caller.did).await?;
    Ok(respond(&answer_map(&stored)))
}

/// `POST /xrpc/app.nearhorizon.settings.put {settings}` → `{settings}`,
/// merged. The gate runs before the body is read.
pub async fn put_settings(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&app, &headers, peer, PUT_SETTINGS).await?;
    let incoming = put_input(&body, Utc::now())?;
    match write(app.hydrator.pool(), &caller.did, incoming).await? {
        Put::Stored(stored) => Ok(respond(&answer_map(&stored))),
        Put::TooLarge => Err(XrpcError::new(StatusCode::BAD_REQUEST, "SettingsTooLarge", format!("Error: the settings would be over {MAX_TOTAL_BYTES} bytes"))),
        Put::NotMember => Err(XrpcError::not_enrolled()),
    }
}

/// The routes, merged into the app by `serve`.
pub fn router(app: AppState) -> Router {
    Router::new()
        .route(&crate::admin::usage::path("settings", GET_SETTINGS), get(get_settings))
        .route(&crate::admin::usage::path("settings", PUT_SETTINGS), post(put_settings))
        .with_state(app)
}

#[cfg(test)]
#[path = "settings/tests.rs"]
mod tests;
