//! Horizon Amp's music modules, both off by default (`[music] sync`,
//! `[music] share`, live settings on the admin Music page).
//!
//! - `music.sync`: `app.nearhorizon.music.getLists` and `putLists`, a
//!   member's own playlists between its own devices, private like
//!   bookmarks. The client settings' model (`settings.rs`): per list id a
//!   `{value, updatedAt}`, a strictly later `updatedAt` wins, `null`
//!   deletes with a tombstone, and a put answers the merged map. Only the
//!   account itself reads or writes it.
//! - A list is `{name, songs: [{id, url, kind, ref, title?, shared}]}`:
//!   `name` 1 to 100 characters, `url` http(s) and at most 2048, `title`
//!   at most 300, `kind` an open string. At most 50 lists and 500 songs a
//!   list. The reserved key `$prefs` holds `{autoplay: bool}`.
//! - `music.share`: `app.nearhorizon.music.getSharedSongs?actor=`, the
//!   songs a member ticked `shared`, in list order (lists by id, songs as
//!   listed), with its `autoplay`. Any member may read it with a service
//!   token. A block either way, a takedown, the operator turning the
//!   member's sharing off or the module off gives no songs; a song the
//!   operator removed is never shared.
//! - Amp (`music.access`, and the Amp list in `music_access_grants`):
//!   each of the three methods also refuses, after its member check, a
//!   member that doesn't get Amp, `403 AmpNotAllowed`; `getSharedSongs`
//!   gives no songs of an owner that doesn't. Nothing stored is deleted:
//!   the lists come back with access.
//! - Prism stores links only, never audio.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};

use super::settings::{Entry, Put, Rules, Store, entries_input, live_entries, load_from, write_to};
use crate::config::MusicAccess;
use crate::xrpc::AppState;
use crate::xrpc::auth::prepare_private_own;
use crate::xrpc::errors::XrpcError;

pub const GET_LISTS: &str = "app.nearhorizon.music.getLists";
pub const PUT_LISTS: &str = "app.nearhorizon.music.putLists";
pub const GET_SHARED_SONGS: &str = "app.nearhorizon.music.getSharedSongs";
/// The reserved key of the member's preferences.
pub const PREFS_KEY: &str = "$prefs";
pub const MAX_LISTS: usize = 50;
pub const MAX_SONGS: usize = 500;
pub const MAX_NAME: usize = 100;
pub const MAX_URL: usize = 2048;
pub const MAX_TITLE: usize = 300;
/// An id, `kind` or `ref` at most, in characters.
pub const MAX_FIELD: usize = 2048;
/// One list's serialized size at most.
pub const MAX_LIST_BYTES: usize = 2 * 1024 * 1024;
/// All of one member's lists at most.
pub const MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;
/// The music store.
pub const STORE: Store = Store { table: "music_lists", max_total: MAX_TOTAL_BYTES };
const CACHE_CONTROL: &str = "private, no-store";

/// A list id: as a setting name; or [`PREFS_KEY`].
fn valid_key(key: &str) -> bool {
    key == PREFS_KEY || super::settings::valid_key(key)
}

const RULES: Rules = Rules {
    field: "lists",
    max_keys: MAX_LISTS + 1,
    max_value: MAX_LIST_BYTES,
    valid_key,
    bad_key: "a list id must be 1 to 64 letters, digits, '.', '_' or '-', or $prefs",
};

fn bounded(v: &Value, key: &str, max: usize, required: bool) -> Result<(), String> {
    match v.get(key) {
        None | Some(Value::Null) if !required => Ok(()),
        Some(Value::String(s)) if s.chars().count() <= max && (!required || !s.is_empty()) => Ok(()),
        _ => Err(format!("{key} must be a string of {} to {max} characters", u8::from(required))),
    }
}

/// What is wrong with one list's value, or with `$prefs`'s.
///
/// # Errors
///
/// The problem in words.
pub fn check_value(key: &str, v: &Value) -> Result<(), String> {
    if key == PREFS_KEY {
        return match v.get("autoplay") {
            Some(Value::Bool(_)) if v.as_object().is_some_and(|o| o.len() == 1) => Ok(()),
            _ => Err("$prefs must be {autoplay: boolean}".to_string()),
        };
    }
    bounded(v, "name", MAX_NAME, true)?;
    let songs = v.get("songs").and_then(Value::as_array).ok_or("songs must be an array")?;
    if songs.len() > MAX_SONGS {
        return Err(format!("a list may hold at most {MAX_SONGS} songs"));
    }
    for s in songs {
        if !s.is_object() {
            return Err("each song must be an object".to_string());
        }
        for f in ["id", "kind", "ref"] {
            bounded(s, f, MAX_FIELD, true)?;
        }
        bounded(s, "title", MAX_TITLE, false)?;
        let url = s.get("url").and_then(Value::as_str).unwrap_or_default();
        let ok = url.len() <= MAX_URL && url::Url::parse(url).is_ok_and(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some());
        if !ok {
            return Err(format!("each song's url must be an http(s) URL of at most {MAX_URL} characters"));
        }
        if !s.get("shared").is_some_and(Value::is_boolean) {
            return Err("each song's shared must be a boolean".to_string());
        }
    }
    Ok(())
}

/// A put's entries, each value checked.
///
/// # Errors
///
/// `InvalidRequest`, `ValueTooLarge`.
pub fn put_input(body: &[u8]) -> Result<BTreeMap<String, Entry>, XrpcError> {
    let out = entries_input(body, Utc::now(), &RULES)?;
    for (key, e) in &out {
        if let Some(v) = &e.value {
            check_value(key, v).map_err(|why| XrpcError::invalid(format!("Error: {key}: {why}")))?;
        }
    }
    Ok(out)
}

/// The merged map's list count against [`MAX_LISTS`].
fn too_many(stored: &BTreeMap<String, Entry>) -> Option<String> {
    let lists = stored.iter().filter(|(k, e)| k.as_str() != PREFS_KEY && e.value.is_some()).count();
    (lists > MAX_LISTS).then(|| format!("Error: a member may keep at most {MAX_LISTS} lists"))
}

fn respond(body: &Value) -> Response {
    let mut r = Json(body).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL));
    r
}

fn not_on(method: &str) -> XrpcError {
    XrpcError::new(StatusCode::NOT_IMPLEMENTED, "MethodNotImplemented", format!("Error: {method} is not offered by this AppView"))
}

/// The refusal of a caller that doesn't get Amp.
#[must_use]
pub fn amp_not_allowed() -> XrpcError {
    XrpcError::new(StatusCode::FORBIDDEN, "AmpNotAllowed", "Error: Amp is not available to this account")
}

/// What `access` decides alone for a caller (`member`: it has a `members`
/// row, ready or not): `None` when only the Amp list can decide.
#[must_use]
pub fn level_allows(access: MusicAccess, member: bool) -> Option<bool> {
    match access {
        MusicAccess::Off => Some(false),
        MusicAccess::Everyone | MusicAccess::SignedIn => Some(true),
        MusicAccess::Members if member => Some(true),
        MusicAccess::Members | MusicAccess::List => None,
    }
}

/// Whether `did` holds an active grant: no end, or one still ahead.
///
/// # Errors
///
/// Database errors.
pub async fn granted(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM music_access_grants WHERE did = $1 AND (expires_at IS NULL OR expires_at > now()))").bind(did).fetch_one(pool).await
}

/// Whether the signed-in `did` gets Amp under `access`: the level, then
/// the Amp list, read only when the level leaves it open.
///
/// # Errors
///
/// Database errors.
pub async fn amp_allows(pool: &PgPool, access: MusicAccess, did: &str, member: bool) -> Result<bool, sqlx::Error> {
    match level_allows(access, member) {
        Some(decided) => Ok(decided),
        None => granted(pool, did).await,
    }
}

/// The Amp gate of a member already through `prepare_private_own`.
async fn amp_gate(app: &AppState, did: &str) -> Result<(), XrpcError> {
    let access = app.hydrator.live().load().music_access;
    if amp_allows(app.hydrator.pool(), access, did, true).await? { Ok(()) } else { Err(amp_not_allowed()) }
}

/// `GET getLists` → `{lists}`.
pub async fn get_lists(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    if !app.hydrator.live().load().music_sync {
        return Err(not_on(GET_LISTS));
    }
    let caller = prepare_private_own(&app, &headers, peer, GET_LISTS).await?;
    amp_gate(&app, &caller.did).await?;
    let mut conn = app.hydrator.pool().acquire().await?;
    let stored = load_from(&mut conn, &STORE, &caller.did).await?;
    Ok(respond(&json!({"lists": live_entries(&stored)})))
}

/// `POST putLists {lists}` → `{lists}`, merged.
pub async fn put_lists(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    if !app.hydrator.live().load().music_sync {
        return Err(not_on(PUT_LISTS));
    }
    let caller = prepare_private_own(&app, &headers, peer, PUT_LISTS).await?;
    amp_gate(&app, &caller.did).await?;
    let incoming = put_input(&body)?;
    match write_to(app.hydrator.pool(), &STORE, &caller.did, incoming, too_many).await? {
        (_, Some(why)) => Err(XrpcError::new(StatusCode::BAD_REQUEST, "TooManyLists", why)),
        (Put::Stored(stored), None) => Ok(respond(&json!({"lists": live_entries(&stored)}))),
        (Put::TooLarge, None) => Err(XrpcError::new(StatusCode::BAD_REQUEST, "ListsTooLarge", format!("Error: the lists would be over {MAX_TOTAL_BYTES} bytes"))),
        (Put::NotMember, None) => Err(XrpcError::not_enrolled()),
    }
}

/// The shared songs of `stored`, in list order, less `removed` (song ids),
/// and the member's `autoplay`.
#[must_use]
pub fn shared(stored: &BTreeMap<String, Entry>, removed: &[String]) -> (Vec<Value>, bool) {
    let autoplay = stored.get(PREFS_KEY).and_then(|e| e.value.as_ref()).and_then(|v| v.get("autoplay")).and_then(Value::as_bool).unwrap_or(false);
    let mut out = Vec::new();
    for (list, e) in stored.iter().filter(|(k, _)| k.as_str() != PREFS_KEY) {
        let Some(songs) = e.value.as_ref().and_then(|v| v.get("songs")).and_then(Value::as_array) else { continue };
        for s in songs.iter().filter(|s| s.get("shared") == Some(&Value::Bool(true))) {
            let id = s.get("id").and_then(Value::as_str).unwrap_or_default();
            if removed.iter().any(|r| r == id) {
                continue;
            }
            let mut song = json!({"list": list, "id": id, "url": s["url"], "kind": s["kind"], "ref": s["ref"]});
            if let Some(t) = s.get("title").filter(|t| t.is_string()) {
                song["title"] = t.clone();
            }
            out.push(song);
        }
    }
    (out, autoplay)
}

/// `did` for `actor`, a DID or a handle this Prism holds.
async fn actor_did(pool: &PgPool, actor: &str) -> Result<Option<String>, sqlx::Error> {
    if actor.starts_with("did:") {
        return Ok(proto_blue::syntax::Did::is_valid(actor).then(|| actor.to_string()));
    }
    let handle = actor.trim_start_matches('@').to_ascii_lowercase();
    sqlx::query_scalar("SELECT d.did FROM actors a JOIN dids d ON d.id = a.id WHERE a.handle = $1 LIMIT 1").bind(handle).fetch_optional(pool).await
}

/// `GET getSharedSongs?actor=` → `{actor, autoplay, songs}`.
pub async fn get_shared_songs(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(q): RawQuery) -> Result<Response, XrpcError> {
    if !app.hydrator.live().load().music_share {
        return Err(not_on(GET_SHARED_SONGS));
    }
    let caller = prepare_private_own(&app, &headers, peer, GET_SHARED_SONGS).await?;
    amp_gate(&app, &caller.did).await?;
    let actor = url::form_urlencoded::parse(q.unwrap_or_default().as_bytes()).find(|(k, _)| k == "actor").map(|(_, v)| v.into_owned()).unwrap_or_default();
    if actor.is_empty() {
        return Err(XrpcError::invalid("Error: actor is required"));
    }
    let pool = app.hydrator.pool();
    let Some(did) = actor_did(pool, &actor).await? else {
        return Err(XrpcError::invalid("Error: actor is not a DID or a handle this AppView knows"));
    };
    let none = json!({"actor": did, "autoplay": false, "songs": []});
    if app.hydrator.scope().takedowns().refuses(&did) {
        return Ok(respond(&none));
    }
    let off: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM music_share_off WHERE did = $1)").bind(&did).fetch_one(pool).await?;
    if off {
        return Ok(respond(&none));
    }
    // The owner gets Amp too, or shares nothing.
    let access = app.hydrator.live().load().music_access;
    let owner_member = access == MusicAccess::Members && sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(&did).fetch_one(pool).await?;
    if !amp_allows(pool, access, &did, owner_member).await? {
        return Ok(respond(&none));
    }
    if did != caller.did {
        let viewer = crate::hydration::Viewer { did: Some(caller.did.clone()), hydrate: true };
        let state = app.hydrator.actor_viewer(&viewer, std::slice::from_ref(&did)).await?;
        let blocked = state.blocking.contains_key(&did) || state.blocked_by.contains(&did) || state.blocking_unrecorded.contains(&did) || state.blocking_by_list.contains_key(&did);
        if blocked {
            return Ok(respond(&none));
        }
    }
    let mut conn = pool.acquire().await?;
    let stored = load_from(&mut conn, &STORE, &did).await?;
    let removed: Vec<String> = sqlx::query_scalar("SELECT song_id FROM music_songs_removed WHERE did = $1").bind(&did).fetch_all(&mut *conn).await?;
    let (songs, autoplay) = shared(&stored, &removed);
    Ok(respond(&json!({"actor": did, "autoplay": autoplay, "songs": songs})))
}

/// A departed member's lists and the operator's marks, for its purge.
/// Its Amp grant is kept: the operator's decision (or a paid plan's)
/// survives leaving and rejoining.
///
/// # Errors
///
/// Database errors.
pub async fn forget(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    for table in ["music_lists", "music_share_off", "music_songs_removed"] {
        sqlx::query(&format!("DELETE FROM {table} WHERE did = $1")).bind(did).execute(&mut *conn).await?;
    }
    Ok(())
}

/// The operator's removal of one shared song (`music remove-song`).
///
/// # Errors
///
/// Database errors.
pub async fn remove_song(pool: &PgPool, did: &str, song: &str, by: &str) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("INSERT INTO music_songs_removed (did, song_id, removed_by) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING").bind(did).bind(song).bind(by).execute(pool).await?;
    Ok(r.rows_affected() > 0)
}

/// The operator turning one member's sharing off (`off`) or on again
/// (`music sharing`).
///
/// # Errors
///
/// Database errors.
pub async fn set_sharing(pool: &PgPool, did: &str, off: bool, by: &str) -> Result<bool, sqlx::Error> {
    let r = if off {
        sqlx::query("INSERT INTO music_share_off (did, turned_off_by) VALUES ($1, $2) ON CONFLICT DO NOTHING").bind(did).bind(by).execute(pool).await?
    } else {
        sqlx::query("DELETE FROM music_share_off WHERE did = $1").bind(did).execute(pool).await?
    };
    Ok(r.rows_affected() > 0)
}

/// One Amp grant: its account, who wrote it (`operator`, or a plan's
/// own source), by whom, when, and its end if any.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Grant {
    pub did: String,
    pub source: String,
    pub granted_by: String,
    pub granted_at: chrono::DateTime<Utc>,
    pub expires_at: Option<chrono::DateTime<Utc>>,
}

/// Every Amp grant, active or not, oldest first.
///
/// # Errors
///
/// Database errors.
pub async fn grants(pool: &PgPool) -> Result<Vec<Grant>, sqlx::Error> {
    sqlx::query_as("SELECT did, source, granted_by, granted_at, expires_at FROM music_access_grants ORDER BY granted_at, did").fetch_all(pool).await
}

/// The operator putting `did` on the Amp list (`music grant`): one
/// `operator` row; an ended grant is replaced, an active one kept.
///
/// # Errors
///
/// Database errors.
pub async fn grant(pool: &PgPool, did: &str, by: &str) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "INSERT INTO music_access_grants (did, source, granted_by) VALUES ($1, 'operator', $2) \
         ON CONFLICT (did) DO UPDATE SET source = 'operator', granted_by = $2, granted_at = now(), expires_at = NULL \
         WHERE music_access_grants.expires_at IS NOT NULL AND music_access_grants.expires_at <= now()",
    )
    .bind(did)
    .bind(by)
    .execute(pool)
    .await?;
    Ok(r.rows_affected() > 0)
}

/// The operator taking `did` off the Amp list (`music revoke`), whatever
/// wrote its row.
///
/// # Errors
///
/// Database errors.
pub async fn revoke(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("DELETE FROM music_access_grants WHERE did = $1").bind(did).execute(pool).await?;
    Ok(r.rows_affected() > 0)
}

/// The routes, merged into the app by `serve`; each answers
/// `MethodNotImplemented` while its module is off.
pub fn router(app: AppState) -> Router {
    Router::new()
        .route(&crate::admin::usage::path("music", GET_LISTS), get(get_lists))
        .route(&crate::admin::usage::path("music", PUT_LISTS), post(put_lists))
        .route(&crate::admin::usage::path("music", GET_SHARED_SONGS), get(get_shared_songs))
        .with_state(app)
}

#[cfg(test)]
#[path = "music/tests.rs"]
mod tests;
