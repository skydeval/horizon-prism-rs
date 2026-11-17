//! Umbrae's HTTP surface, mounted only while it runs: the labeler methods,
//! and with the state key the notify routes, `putDelegations`, and the
//! member and moderation methods.
//!
//! - Every `app.nearhorizon.umbrae.*` method needs the header
//!   `Atproto-Umbrae-Direct: 1` (a call made straight to Prism, never
//!   through a PDS proxy); without it the answer is the non-member answer.
//! - Answers carry `Cache-Control: private, no-store`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::header::CACHE_CONTROL;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::{Value, json};

use super::Umbrae;
use super::delegations::{Entry, MAX_ENTRIES};
use super::notify::{BODY_CAP, Confirmed, PER_SEC, Window};
use crate::xrpc::AppState;
use crate::xrpc::auth::prepare_private_own;
use crate::xrpc::errors::XrpcError;

pub const PUT_DELEGATIONS: &str = "app.nearhorizon.umbrae.putDelegations";
pub const GET_SPACES: &str = "app.nearhorizon.umbrae.getSpaces";
pub const GET_FEED: &str = "app.nearhorizon.umbrae.getFeed";
pub const GET_POSTS: &str = "app.nearhorizon.umbrae.getPosts";
pub const GET_POST_THREAD: &str = "app.nearhorizon.umbrae.getPostThread";
pub const GET_BLOB: &str = "app.nearhorizon.umbrae.getBlob";
pub const GET_BOOKMARKS: &str = "app.nearhorizon.umbrae.getBookmarks";
pub const GET_HIDDEN_POST: &str = "app.nearhorizon.umbrae.getHiddenPost";
pub const GET_LABELERS: &str = "app.nearhorizon.umbrae.getLabelers";
pub const GET_LABELER_IMAGE: &str = "app.nearhorizon.umbrae.getLabelerImage";
pub const GET_LABELS: &str = "app.nearhorizon.umbrae.getLabels";
/// `getLabels`' subjects at most.
pub const MAX_SUBJECTS: usize = 100;
pub const GET_HIDDEN_BLOB: &str = "tools.cairn.appview.getHiddenBlob";
/// The header that marks a direct call.
pub const DIRECT_HEADER: &str = "atproto-umbrae-direct";
/// The notify routes' paths.
pub const CONFIRM_PATH: &str = "/xrpc/com.atproto.space.confirmRegistration";
pub const NOTIFY_PATH: &str = "/xrpc/com.atproto.space.notifySpaceUpdate";

static NOTIFY_MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Umbrae's routes are mounted: its direct header is allowed.
pub(crate) fn set_mounted() {
    MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether Umbrae's routes are mounted (it runs).
#[must_use]
pub fn mounted() -> bool {
    MOUNTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The notify routes are mounted: they leave the per-IP backstop.
pub(crate) fn set_notify_mounted() {
    NOTIFY_MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether `path` is a mounted notify route, exempt from the per-IP
/// global backstop as the health path is.
#[must_use]
pub fn notify_exempt(path: &str) -> bool {
    NOTIFY_MOUNTED.load(std::sync::atomic::Ordering::Relaxed) && (path == CONFIRM_PATH || path == NOTIFY_PATH)
}

/// Handler state.
#[derive(Clone)]
pub(crate) struct UmbraeState {
    pub(crate) app: AppState,
    pub(crate) umbrae: Arc<Umbrae>,
    pub(crate) window: Arc<Window>,
    /// `[private_read.floor_ms]`: the same timing floors as private reads.
    pub(crate) floors: crate::config::PrivateReadFloors,
    /// Blob fetches at once, overall and per viewer.
    pub(crate) blobs: Arc<tokio::sync::Semaphore>,
    pub(crate) blob_viewers: Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    /// Who may read hidden posts.
    pub(crate) readers: super::readers::Readers,
}

/// Whether the request is a direct call.
#[must_use]
pub fn is_direct(headers: &HeaderMap) -> bool {
    headers.get(DIRECT_HEADER).and_then(|v| v.to_str().ok()).is_some_and(|v| v.trim() == "1")
}

/// A JSON answer with `Cache-Control: private, no-store`.
pub(crate) fn private_json(status: StatusCode, body: &Value) -> Response {
    let mut r = (status, Json(body.clone())).into_response();
    r.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    r
}

/// The routes: the labelers' always; the hidden-post side's (notify,
/// `putDelegations`, the member and moderation reads, the client
/// metadata) only with `hidden`, else they answer as off.
pub(crate) fn router(state: UmbraeState, hidden: bool) -> Router {
    let labelers = Router::new()
        .route(&crate::admin::usage::path("private", GET_LABELERS), axum::routing::get(get_labelers))
        .route(&crate::admin::usage::path("private", GET_LABELS), post(get_labels))
        .route(&crate::admin::usage::path("private", GET_LABELER_IMAGE), post(get_labeler_image));
    if !hidden {
        return labelers.with_state(state);
    }
    labelers
        .route(CONFIRM_PATH, post(confirm))
        .route(NOTIFY_PATH, post(notify))
        .route(&crate::admin::usage::path("private", PUT_DELEGATIONS), post(put_delegations))
        .route(&crate::admin::usage::path("private", GET_SPACES), axum::routing::get(get_spaces))
        .route(&crate::admin::usage::path("private", GET_FEED), post(get_feed))
        .route(&crate::admin::usage::path("private", GET_POSTS), post(get_posts))
        .route(&crate::admin::usage::path("private", GET_POST_THREAD), post(get_post_thread))
        .route(&crate::admin::usage::path("private", GET_BLOB), post(get_blob))
        .route(&crate::admin::usage::path("private", GET_BOOKMARKS), post(get_bookmarks))
        .route(&crate::admin::usage::path("aster", GET_HIDDEN_POST), post(get_hidden_post))
        .route(&crate::admin::usage::path("private", GET_HIDDEN_BLOB), post(get_hidden_blob))
        .route(super::client::METADATA_PATH, axum::routing::get(client_metadata))
        .with_state(state)
}

/// The same refusal for every confirmation that does not match.
fn refused() -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error": "InvalidRequest", "message": "Invalid request"}))).into_response()
}

async fn confirm(State(s): State<UmbraeState>, body: Bytes) -> Response {
    if body.len() > BODY_CAP {
        return refused();
    }
    match s.umbrae.confirm(&body).await {
        Ok(Confirmed::Reply(v)) => (StatusCode::OK, Json(v)).into_response(),
        Ok(Confirmed::Refused) => refused(),
        Err(_) => XrpcError::internal().into_response(),
    }
}

async fn notify(State(s): State<UmbraeState>, body: Bytes) -> Response {
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap_or(0);
    if body.len() <= BODY_CAP && s.window.admit(now, PER_SEC) {
        let _ = s.umbrae.notified(&body).await;
    }
    (StatusCode::OK, Json(json!({}))).into_response()
}

#[derive(Deserialize)]
struct DelegationsIn {
    delegations: Vec<DelegationIn>,
}

#[derive(Deserialize)]
struct DelegationIn {
    space: String,
    token: String,
}

async fn put_delegations(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&s.app, &headers, peer, PUT_DELEGATIONS).await?;
    if !is_direct(&headers) {
        return Err(XrpcError::not_enrolled());
    }
    let input: DelegationsIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: delegations is required"))?;
    if input.delegations.len() > MAX_ENTRIES {
        return Err(XrpcError::invalid(format!("Error: at most {MAX_ENTRIES} delegations")));
    }
    let entries = input.delegations.into_iter().map(|d| Entry { space: d.space, token: d.token }).collect();
    let answer = s.umbrae.put_delegations(&caller.did, entries).await?;
    let results: Vec<Value> = answer.results.iter().map(|(space, st)| json!({"space": space, "status": st.word()})).collect();
    Ok(private_json(
        StatusCode::OK,
        &json!({"results": results, "wanted": answer.wanted, "callAgainBy": crate::hydration::ts(answer.call_again_by)}),
    ))
}

/// A member method's gate: a signed-in member (ready or not), a direct
/// call; anyone else gets the non-member answer.
async fn member(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    let caller = prepare_private_own(&s.app, headers, peer, method).await?;
    if !is_direct(headers) {
        return Err(XrpcError::not_enrolled());
    }
    Ok(caller.did)
}

/// Wait out a read's timing floor.
async fn floor(start: std::time::Instant, ms: u64) {
    kryphocron::equalize_timing(start, std::time::Duration::from_millis(ms)).await;
}

/// The not-found answer, the same bytes for unreadable and missing.
fn not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "NotFound", "Post not found")
}

async fn get_spaces(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_SPACES).await?;
    let body = s.umbrae.spaces_view(&viewer).await?;
    super::reads(GET_SPACES, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

#[derive(Deserialize, Default)]
struct FeedIn {
    space: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

async fn feed_for(s: &UmbraeState, viewer: &str, input: FeedIn) -> Result<Response, XrpcError> {
    let start = std::time::Instant::now();
    let cursor = match input.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => None,
        Some(c) => Some(super::serve::decode_cursor(c).ok_or_else(|| XrpcError::invalid("Error: malformed cursor"))?),
    };
    let body = s.umbrae.feed(viewer, input.space.as_deref(), input.limit.unwrap_or(super::serve::DEFAULT_LIMIT), cursor).await?;
    floor(start, s.floors.get_timeline).await;
    super::reads(GET_FEED, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

async fn get_feed(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_FEED).await?;
    let input: FeedIn = if body.is_empty() { FeedIn::default() } else { serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: malformed input"))? };
    feed_for(&s, &viewer, input).await
}

#[derive(Deserialize)]
struct PostsIn {
    uris: Vec<String>,
}

async fn get_posts(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POSTS).await?;
    let start = std::time::Instant::now();
    let input: PostsIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: uris is required"))?;
    if input.uris.len() > 25 {
        return Err(XrpcError::invalid("Error: at most 25 uris"));
    }
    let body = s.umbrae.posts(&viewer, &input.uris).await?;
    floor(start, s.floors.get_posts).await;
    super::reads(GET_POSTS, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

#[derive(Deserialize, Default)]
struct BookmarksIn {
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `getBookmarks`: the caller's own bookmarks of hidden posts they
/// may still see, newest first.
async fn get_bookmarks(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_BOOKMARKS).await?;
    let start = std::time::Instant::now();
    let input: BookmarksIn = if body.is_empty() { BookmarksIn::default() } else { serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: malformed input"))? };
    let limit = input.limit.unwrap_or(super::serve::DEFAULT_LIMIT);
    if !(1..=super::serve::MAX_LIMIT).contains(&limit) {
        return Err(XrpcError::invalid(format!("Error: limit must be 1 to {}", super::serve::MAX_LIMIT)));
    }
    let cursor = input.cursor.filter(|c| !c.is_empty());
    if cursor.as_deref().is_some_and(|c| c.len() > 64 || !c.bytes().all(|b| b.is_ascii_alphanumeric())) {
        return Err(XrpcError::invalid("Error: malformed cursor"));
    }
    let body = s.umbrae.bookmarks(&viewer, limit, cursor).await?;
    floor(start, s.floors.get_bookmarks).await;
    super::reads(GET_BOOKMARKS, "ok");
    let mut r = private_json(StatusCode::OK, &body);
    r.headers_mut().insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    Ok(r)
}

#[derive(Deserialize)]
struct ThreadIn {
    uri: String,
    depth: Option<u32>,
    #[serde(rename = "parentHeight")]
    parent_height: Option<u32>,
}

async fn get_post_thread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_POST_THREAD).await?;
    let start = std::time::Instant::now();
    let input: ThreadIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: uri is required"))?;
    let found = s.umbrae.thread(&viewer, &input.uri, input.depth.unwrap_or(6).min(1000), input.parent_height.unwrap_or(80).min(1000)).await?;
    let Some((mut thread, public_parent)) = found else {
        floor(start, s.floors.get_post_thread).await;
        super::reads(GET_POST_THREAD, "not_found");
        return Err(not_found());
    };
    // A reply to a public post: its parent through the public views, gated as usual.
    if let Some(parent) = public_parent {
        let v = s.app.hydrator.viewer(Some(&viewer)).await?;
        let req = crate::xrpc::auth::request_handle(v.state_did(), crate::xrpc::auth::request_ip(&s.app, &headers, peer));
        if let Ok(Ok(emit)) = s.app.hydrator.get_posts(&v, &req, std::slice::from_ref(&parent)).await
            && let Some(post) = emit.inner().pointer("/posts/0")
        {
            let mut top = &mut thread;
            while top.get("parent").is_some() {
                top = top.get_mut("parent").expect("checked");
            }
            top["parent"] = json!({"$type": "app.bsky.feed.defs#threadViewPost", "post": post.clone()});
        }
    }
    floor(start, s.floors.get_post_thread).await;
    super::reads(GET_POST_THREAD, "ok");
    Ok(private_json(StatusCode::OK, &json!({"thread": thread})))
}

#[derive(Deserialize)]
struct BlobIn {
    uri: String,
    cid: String,
}

/// Holds one of a viewer's two blob fetches.
struct ViewerSlot {
    viewers: Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
    did: String,
}

impl Drop for ViewerSlot {
    fn drop(&mut self) {
        let mut v = self.viewers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(n) = v.get_mut(&self.did) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                v.remove(&self.did);
            }
        }
    }
}

async fn get_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = member(&s, &headers, peer, GET_BLOB).await?;
    let start = std::time::Instant::now();
    let input: BlobIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: uri and cid are required"))?;
    let Some((space_id, author, mime)) = s.umbrae.member_blob(&viewer, &input.uri, &input.cid).await? else {
        floor(start, s.floors.get_posts).await;
        super::reads(GET_BLOB, "not_found");
        return Err(not_found());
    };
    let _slot = {
        let mut v = s.blob_viewers.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let n = v.entry(viewer.clone()).or_insert(0);
        if *n >= 2 {
            return Err(XrpcError::new(StatusCode::TOO_MANY_REQUESTS, "RateLimitExceeded", "Too many blobs at once"));
        }
        *n += 1;
        ViewerSlot { viewers: Arc::clone(&s.blob_viewers), did: viewer.clone() }
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &author, &input.cid, "member").await? {
        Ok(bytes) => {
            super::reads(GET_BLOB, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(super::blob::BlobError::Mismatch) => Err(XrpcError::new(StatusCode::BAD_GATEWAY, "UpstreamFailure", "The blob did not match its CID")),
        Err(super::blob::BlobError::NotFound) => Err(not_found()),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

/// `tools.cairn.appview.getHiddenBlob` (a moderation service only): a
/// held hidden post's blob, CID-checked.
async fn get_hidden_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate_moderation(&s.app, authorization, GET_HIDDEN_BLOB).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_HIDDEN_BLOB, crate::xrpc::rate_limit::Family::Moderation, Some(&caller.did), ip)?;
    let input: BlobIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: uri and cid are required"))?;
    let record_not_found = || XrpcError::new(StatusCode::BAD_REQUEST, "RecordNotFound", "Could not locate record");
    let Some((space_id, author, mime)) = s.umbrae.duty_blob(&input.uri, &input.cid).await? else {
        return Err(record_not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &author, &input.cid, "cairn").await? {
        Ok(bytes) => {
            let mut r = super::blob::blob_response(bytes, mime.as_deref());
            // The service checks the CID itself: the declared type as given.
            if let Some(m) = mime.as_deref().and_then(|m| HeaderValue::from_str(m).ok()) {
                r.headers_mut().insert(axum::http::header::CONTENT_TYPE, m);
                r.headers_mut().remove(axum::http::header::CONTENT_DISPOSITION);
            }
            Ok(r)
        }
        Err(super::blob::BlobError::NotFound) => Err(record_not_found()),
        Err(super::blob::BlobError::TooLarge) => Err(XrpcError::new(StatusCode::PAYLOAD_TOO_LARGE, "BlobTooLarge", "The blob is over this Prism's limit")),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

#[derive(Deserialize)]
struct UriIn {
    uri: String,
}

/// The opaque subject of a hidden post in the Aster log: its local space
/// id and a digest of its path, never its URI.
pub(crate) fn opaque_subject(space_id: i64, repo: &str, collection: &str, rkey: &str) -> String {
    format!("hidden:{space_id}:{}", blake3::hash(format!("{repo}/{collection}/{rkey}").as_bytes()).to_hex())
}

/// `app.nearhorizon.umbrae.getHiddenPost`: any held hidden post, for a
/// holder of the hidden-post read permission. Authentication only (no
/// enrollment), the direct header, the `aster` rate class; every call by a
/// holder is logged before the answer, by local ids only.
async fn get_hidden_post(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    use crate::aster::audit::{Outcome, View, record_as};
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate(&s.app, authorization, GET_HIDDEN_POST).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_HIDDEN_POST, crate::xrpc::rate_limit::Family::Aster, Some(&caller.did), ip)?;
    if !is_direct(&headers) || !s.readers.allows(&caller.did) {
        return Err(XrpcError::new(StatusCode::FORBIDDEN, "NotPermitted", "This account may not use this method"));
    }
    let viewer = caller.did.as_str();
    let unlogged = || XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again");
    let pool = s.umbrae.pool.clone();
    let given = serde_json::from_slice::<UriIn>(&body).map(|i| i.uri).ok();
    let hidden = given.as_deref().and_then(super::duty::hidden_post);
    let Some(uri) = hidden else {
        record_as(&pool, &View { viewer, subject_uri: "hidden", author: None, outcome: Outcome::Invalid, subject_cid: None, embedded: &[] }, "hidden", None).await.map_err(|_| unlogged())?;
        return Err(XrpcError::invalid("Error: uri must be an Umbrae post"));
    };
    let text = uri.to_string();
    let Some(row) = s.umbrae.held_post(&text).await? else {
        record_as(&pool, &View { viewer, subject_uri: "hidden", author: None, outcome: Outcome::NotFound, subject_cid: None, embedded: &[] }, "hidden", None).await.map_err(|_| unlogged())?;
        return Err(not_found());
    };
    let subject = opaque_subject(row.space_id, uri.author(), uri.collection(), uri.rkey());
    let gate = crate::moderation::gate_hidden(&pool, &[(text.clone(), uri.author().to_string())]).await?;
    if gate.get(&text).is_some_and(|g| g.is_hidden()) {
        record_as(&pool, &View { viewer, subject_uri: &subject, author: Some(uri.author()), outcome: Outcome::Withheld, subject_cid: None, embedded: &[] }, "hidden", None).await.map_err(|_| unlogged())?;
        return Err(not_found());
    }
    record_as(&pool, &View { viewer, subject_uri: &subject, author: Some(uri.author()), outcome: Outcome::Shown, subject_cid: Some(&row.cid), embedded: &[] }, "hidden", None).await.map_err(|_| unlogged())?;
    let member = matches!(crate::xrpc::auth::member_state(&s.app, viewer).await?, crate::aggregations::enroll::Enrollment::Member { ready: true, .. });
    let view = s.umbrae.moderator_view(&row, uri.author(), member.then_some(viewer)).await?;
    super::reads(GET_HIDDEN_POST, "ok");
    Ok(private_json(StatusCode::OK, &json!({"post": view})))
}

/// The confidential client's metadata, while a client key is set.
async fn client_metadata(State(s): State<UmbraeState>) -> Response {
    let Some(keys) = &s.umbrae.client else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut r = (StatusCode::OK, Json(keys.metadata(&s.umbrae.hostname))).into_response();
    r.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("public, max-age=300"));
    r
}

/// A labeler method's viewer: a ready member on a direct call; anyone
/// else, `None` (the same answer as for nobody).
async fn labeler_viewer(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<Option<String>, XrpcError> {
    let caller = prepare_private_own(&s.app, headers, peer, method).await;
    let Ok(caller) = caller else {
        return match caller {
            Err(e) if e.status == StatusCode::TOO_MANY_REQUESTS => Err(e),
            _ => Ok(None),
        };
    };
    if !is_direct(headers) || !s.umbrae.ready_member(&caller.did).await? {
        return Ok(None);
    }
    Ok(Some(caller.did))
}

/// `getLabelers`: the Umbrae labelers, to ready members only; anyone else
/// gets an empty list with the same headers.
async fn get_labelers(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let body = match labeler_viewer(&s, &headers, peer, GET_LABELERS).await? {
        Some(_) => s.umbrae.labelers_view().await?,
        None => json!({"labelers": []}),
    };
    super::reads(GET_LABELERS, "ok");
    Ok(private_json(StatusCode::OK, &body))
}

#[derive(Deserialize)]
struct LabelerImageIn {
    labeler: String,
    cid: String,
}

/// `getLabelerImage` (POST `{labeler, cid}`: no Umbrae value in a URL): a
/// held labeler profile's avatar or banner, from cairn's `getImage`, to
/// ready members only; CID-checked, never cached.
async fn get_labeler_image(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let Some(_viewer) = labeler_viewer(&s, &headers, peer, GET_LABELER_IMAGE).await? else {
        return Err(not_found());
    };
    let input: LabelerImageIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: labeler and cid are required"))?;
    let Some((lab, mime)) = s.umbrae.labeler_image(&input.labeler, &input.cid).await? else {
        return Err(not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.labeler_image_bytes(&lab, &input.cid).await {
        Ok(bytes) => {
            super::reads(GET_LABELER_IMAGE, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(super::blob::BlobError::NotFound) => Err(not_found()),
        Err(super::blob::BlobError::Mismatch) => Err(XrpcError::new(StatusCode::BAD_GATEWAY, "UpstreamFailure", "The image did not match its CID")),
        Err(_) => Err(XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")),
    }
}

/// The marker layer (design §12.5): while Umbrae runs, every response to
/// a request with an `Authorization` header is `Cache-Control: private,
/// no-store` and `Vary: Authorization`; a direct call by a ready member
/// runs with the Umbrae viewer marker set, so its views carry the Umbrae
/// labels it may see. Anonymous requests pass untouched.
pub(crate) async fn marker(State(s): State<UmbraeState>, request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let Some(authorization) = request.headers().get("authorization").and_then(|v| v.to_str().ok()).map(str::to_string) else {
        return next.run(request).await;
    };
    let mut viewer = None;
    if is_direct(request.headers())
        && let Some(method) = request.uri().path().strip_prefix("/xrpc/").map(str::to_string)
        && let Ok(caller) = crate::xrpc::auth::authenticate(&s.app, Some(&authorization), &method).await
        && s.umbrae.ready_member(&caller.did).await.unwrap_or(false)
    {
        viewer = Some(caller.did);
    }
    let mut response = match viewer {
        Some(did) => crate::hydration::EXTRA_LABELS_VIEWER.scope(did, next.run(request)).await,
        None => next.run(request).await,
    };
    let h = response.headers_mut();
    h.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    h.insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    response
}

/// The labels of `subjects` a marked request's viewer may see, for the
/// public views (`Hydrator::load_labels`).
pub(crate) struct Attach(pub(crate) Arc<Umbrae>);

#[async_trait::async_trait]
impl crate::hydration::ExtraLabels for Attach {
    async fn labels(&self, viewer: &str, subjects: &[String]) -> std::collections::HashMap<String, Vec<Value>> {
        match self.0.labels_for(viewer, subjects).await {
            Ok(l) => l,
            Err(error) => {
                tracing::warn!(event = "umbrae_labels_read_failed", %error, "reading Umbrae labels failed; views carry none");
                std::collections::HashMap::new()
            }
        }
    }
}

#[derive(Deserialize)]
struct LabelsIn {
    subjects: Vec<String>,
}

/// `getLabels` (design §12.5a): the Umbrae labels on up to 100 subjects
/// (public URIs, DIDs or hidden posts), filtered exactly as the attach
/// is; to ready members on a direct call only, everyone else `[]`.
async fn get_labels(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let viewer = labeler_viewer(&s, &headers, peer, GET_LABELS).await?;
    let input: LabelsIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: subjects is required"))?;
    if input.subjects.len() > MAX_SUBJECTS {
        return Err(XrpcError::invalid(format!("Error: at most {MAX_SUBJECTS} subjects")));
    }
    // Each subject a public record, an account (either form) or a hidden
    // post; duplicates folded; accounts asked as their bare DID.
    let mut subjects: Vec<String> = Vec::new();
    for s in &input.subjects {
        let asked = match umbrae_lexicons::label_subject(s) {
            Some(umbrae_lexicons::LabelSubject::Account(did)) => did,
            Some(_) => s.clone(),
            None => return Err(XrpcError::invalid("Error: a subject is not a record, an account or a hidden post")),
        };
        if !subjects.contains(&asked) {
            subjects.push(asked);
        }
    }
    let labels: Vec<Value> = match viewer {
        Some(v) => s.umbrae.labels_for(&v, &subjects).await?.into_values().flatten().collect(),
        None => Vec::new(),
    };
    let mut r = private_json(StatusCode::OK, &json!({"labels": labels}));
    r.headers_mut().insert(axum::http::header::VARY, HeaderValue::from_static("Authorization"));
    super::reads(GET_LABELS, "ok");
    Ok(r)
}
