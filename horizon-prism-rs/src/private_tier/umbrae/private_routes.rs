//! The private-account methods at the serving app (umbrae-private-accounts
//! v1 §5, §7, §8, §11): `tools.umbrae.private.*` (its notifications
//! among them) and Prism's older notifications read for owners, each with
//! service auth (`iss` the caller, `aud` this Prism bare or
//! `#umbrae_app`, `lxm` the method), the `private` bucket, and the live
//! switch on (else 503). Callers need not be admitted, since viewers are
//! usually at another app; `register` and `unregister` need an owner
//! Prism admits.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::json;

use super::private_accounts as pa;
use super::private_serve::{DEFAULT_PAGE, MAX_ACTORS, MAX_PAGE, MAX_URIS, Refusal};
use super::routes::{UmbraeState, private_json};
use crate::xrpc::auth::Params;
use crate::xrpc::errors::XrpcError;

/// The routes, on the hidden-post side.
pub(crate) fn routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::{get, post};
    let p = |nsid: &str| crate::admin::usage::path("private", nsid);
    router
        .route(&p(pa::REGISTER), post(register))
        .route(&p(pa::UNREGISTER), post(unregister))
        .route(&p(pa::REQUEST_FOLLOW), post(request_follow))
        .route(&p(pa::WITHDRAW_REQUEST), post(withdraw_request))
        .route(&p(pa::UNFOLLOW), post(unfollow))
        .route(&p(pa::LIST_REQUESTS), get(list_requests))
        .route(&p(pa::GET_ACCESS), get(get_access))
        .route(&p(pa::GET_ADMITTING), get(get_admitting))
        .route(&p(pa::GET_TIMELINE), get(get_timeline))
        .route(&p(pa::LIST_RECORDS), get(list_records))
        .route(&p(pa::GET_RECORDS), get(get_records))
        .route(&p(pa::LIST_INTERACTIONS), get(list_interactions))
        .route(&p(pa::GET_BLOB), get(get_blob))
        .route(&p(umbrae_lexicons::PRIVATE_GET_POST_THREAD), get(get_post_thread))
        .route(&p(pa::LIST_NOTIFICATIONS), get(list_notifications))
        .route(&p(pa::NOTIFICATIONS_LIST), get(notifications_list))
        .route(&p(pa::NOTIFICATIONS_UNREAD), get(notifications_unread))
        .route(&p(pa::NOTIFICATIONS_SEEN), post(notifications_seen))
}

fn unavailable() -> XrpcError {
    XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")
}

fn refusal(r: Refusal) -> XrpcError {
    let message = match r {
        Refusal::AccountNotFound => "Not a private account this app serves",
        Refusal::NotAllowed => "A block stands between the accounts",
        Refusal::RecordNotFound => "Record not found",
        Refusal::SpaceNotFound => "The private space does not exist, or its policy does not name this app",
        Refusal::Unavailable => return unavailable(),
        Refusal::BlockedByActor => "The actor blocks the caller",
        Refusal::BlockedActor => "The caller blocks the actor",
    };
    XrpcError::new(StatusCode::BAD_REQUEST, r.word(), message)
}

/// The caller of a private-account method: the switch on, service auth for
/// `method`, the `private` bucket.
async fn caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    if !s.umbrae.private_on() {
        return Err(unavailable());
    }
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let c = crate::xrpc::auth::authenticate_for(&s.app, authorization, method, Some(&super::community_routes::app_fragments())).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, headers, peer);
    s.app.limits.charge(method, crate::xrpc::rate_limit::Family::Private, Some(&c.did), ip)?;
    // A banned account may not use Umbrae here, as a viewer either.
    if s.umbrae.banned(&c.did) {
        return Err(super::access::banned());
    }
    Ok(c.did)
}

/// An owner's call: as [`caller`], and a member. Private-account owners
/// stay members-only under open access: an Umbrae user's `#following`,
/// `#mutuals` and `#list` rules would read a public index Prism doesn't
/// keep for it, and grant nothing.
async fn owner(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    let did = caller(s, headers, peer, method).await?;
    match s.umbrae.access(&did).await? {
        super::access::UmbraeAccess::Member => Ok(did),
        super::access::UmbraeAccess::Banned => Err(super::access::banned()),
        super::access::UmbraeAccess::Open | super::access::UmbraeAccess::Refused => Err(XrpcError::new(StatusCode::FORBIDDEN, "NotAdmitted", "This serving app does not admit the account")),
    }
}

fn did_of(v: Option<&str>, name: &str) -> Result<String, XrpcError> {
    v.filter(|d| umbrae_core::uri::is_valid_did(d)).map(str::to_string).ok_or_else(|| XrpcError::invalid(format!("Error: {name} must be a DID")))
}

fn limit_of(params: &Params) -> Result<u32, XrpcError> {
    let limit = params.u32("limit")?.unwrap_or(DEFAULT_PAGE);
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(XrpcError::invalid(format!("Error: limit must be 1 to {MAX_PAGE}")));
    }
    Ok(limit)
}

/// A sealed cursor opened for `method`, `viewer` and `scope`.
fn opened(s: &UmbraeState, method: &str, viewer: &str, scope: &str, params: &Params) -> Result<Option<String>, XrpcError> {
    params.one("cursor").filter(|c| !c.is_empty()).map(|c| s.umbrae.open_cursor(method, viewer, scope, c).map_err(|_| super::routes::invalid_cursor())).transpose()
}

/// An outcome's answer, counted by `method`.
fn settled<T>(method: &'static str, got: Result<T, Refusal>) -> Result<T, XrpcError> {
    match got {
        Ok(v) => {
            super::reads(method, "ok");
            Ok(v)
        }
        Err(r) => {
            super::reads(method, "refused");
            Err(refusal(r))
        }
    }
}

/// A page's body under `key`, with its sealed cursor.
fn page(s: &UmbraeState, method: &str, viewer: &str, scope: &str, key: &str, (items, next): (Vec<serde_json::Value>, Option<String>)) -> Response {
    let mut body = json!({});
    body[key] = json!(items);
    if let Some(c) = next.as_deref().and_then(|k| s.umbrae.seal_cursor(method, viewer, scope, k)) {
        body["cursor"] = json!(c);
    }
    super::routes::private_vary(&body)
}

#[derive(serde::Deserialize, Default)]
struct In {
    actor: Option<String>,
    #[serde(rename = "followersDelegation")]
    followers_delegation: Option<String>,
}

fn body_of(body: &[u8]) -> Result<In, XrpcError> {
    super::routes::input(body)
}

async fn register(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let did = owner(&s, &headers, peer, pa::REGISTER).await?;
    let input = body_of(&body)?;
    let token = input.followers_delegation.filter(|t| !t.is_empty());
    match s.umbrae.register_private(&did, token.as_deref()).await? {
        Ok(word) => {
            super::reads(pa::REGISTER, "ok");
            Ok(private_json(StatusCode::OK, &json!({"followers": word})))
        }
        Err(r) => {
            super::reads(pa::REGISTER, "refused");
            Err(refusal(r))
        }
    }
}

async fn unregister(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    // Any caller may leave, admitted or not.
    let did = caller(&s, &headers, peer, pa::UNREGISTER).await?;
    s.umbrae.unregister_private(&did).await?;
    super::reads(pa::UNREGISTER, "ok");
    Ok(private_json(StatusCode::OK, &json!({})))
}

async fn request_follow(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::REQUEST_FOLLOW).await?;
    let actor = did_of(body_of(&body)?.actor.as_deref(), "actor")?;
    match s.umbrae.request_follow(&did, &actor).await? {
        Ok(access) => {
            super::reads(pa::REQUEST_FOLLOW, "ok");
            Ok(private_json(StatusCode::OK, &access.body()))
        }
        Err(r) => {
            super::reads(pa::REQUEST_FOLLOW, "refused");
            Err(refusal(r))
        }
    }
}

/// `tools.umbrae.private.unfollow` (Umbrae v0.10.7): from any caller.
async fn unfollow(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::UNFOLLOW).await?;
    let actor = did_of(body_of(&body)?.actor.as_deref(), "actor")?;
    let access = settled(pa::UNFOLLOW, s.umbrae.unfollow(&did, &actor).await?)?;
    Ok(private_json(StatusCode::OK, &access.body()))
}

async fn withdraw_request(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::WITHDRAW_REQUEST).await?;
    let actor = did_of(body_of(&body)?.actor.as_deref(), "actor")?;
    settled(pa::WITHDRAW_REQUEST, s.umbrae.withdraw_request(&did, &actor).await?)?;
    Ok(private_json(StatusCode::OK, &json!({})))
}

async fn list_requests(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::LIST_REQUESTS).await?;
    let params = Params::parse(query.as_deref());
    let limit = limit_of(&params)?;
    let after = opened(&s, pa::LIST_REQUESTS, &did, "", &params)?;
    match s.umbrae.list_requests(&did, limit, after.as_deref()).await? {
        Ok(p) => {
            super::reads(pa::LIST_REQUESTS, "ok");
            let mut body = json!({"requests": p.requests});
            if let Some(c) = p.cursor.as_deref().and_then(|k| s.umbrae.seal_cursor(pa::LIST_REQUESTS, &did, "", k)) {
                body["cursor"] = json!(c);
            }
            if let Some(d) = p.departures {
                body["departures"] = json!(d);
            }
            Ok(super::routes::private_vary(&body))
        }
        Err(r) => {
            super::reads(pa::LIST_REQUESTS, "refused");
            Err(refusal(r))
        }
    }
}

async fn get_access(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::GET_ACCESS).await?;
    let params = Params::parse(query.as_deref());
    let actor = did_of(params.one("actor"), "actor")?;
    let access = settled(pa::GET_ACCESS, s.umbrae.get_access(&did, &actor).await?)?;
    Ok(super::routes::private_vary(&access.body()))
}

/// `GET tools.umbrae.private.getAdmitting?actors`: of 1 to 100 actors, the
/// private accounts here the caller may see now, `{admitting: [did]}`.
async fn get_admitting(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::GET_ADMITTING).await?;
    let params = Params::parse(query.as_deref());
    let actors = params.all("actors");
    if actors.is_empty() || actors.len() > MAX_ACTORS {
        return Err(XrpcError::invalid(format!("Error: actors must be 1 to {MAX_ACTORS} DIDs")));
    }
    for a in &actors {
        did_of(Some(a), "actors")?;
    }
    let admitting = s.umbrae.admitting(&did, &actors).await?;
    super::reads(pa::GET_ADMITTING, "ok");
    Ok(super::routes::private_vary(&json!({"admitting": admitting})))
}

/// `GET tools.umbrae.private.getTimeline?limit&cursor`: the posts and
/// reposts of the private accounts the caller follows, newest first by
/// `(sortAt, uri)`, `{items: [{record, sortAt}], cursor?}`; the cursor is
/// the last item's place, sealed for the method and the caller, given
/// exactly when the page is full.
async fn get_timeline(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = caller(&s, &headers, peer, pa::GET_TIMELINE).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let limit = limit_of(&params)?;
    // A cursor that doesn't open or read is `InvalidRequest`.
    let bad = || XrpcError::invalid("Error: cursor is not valid");
    let after = match params.one("cursor").filter(|c| !c.is_empty()) {
        Some(c) => {
            let plain = s.umbrae.open_cursor(pa::GET_TIMELINE, &viewer, "", c).map_err(|_| bad())?;
            Some(super::private_timeline::cursor_place(&plain).ok_or_else(bad)?)
        }
        None => None,
    };
    let got = s.umbrae.private_timeline(&viewer, limit, after).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(pa::GET_TIMELINE, "ok");
    Ok(page(&s, pa::GET_TIMELINE, &viewer, "", "items", got))
}

async fn list_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = caller(&s, &headers, peer, pa::LIST_RECORDS).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let actor = did_of(params.one("actor"), "actor")?;
    let collection = params.required("collection")?.to_string();
    let limit = limit_of(&params)?;
    let scope = format!("{actor}\n{collection}");
    let after = opened(&s, pa::LIST_RECORDS, &viewer, &scope, &params)?;
    let got = s.umbrae.list_private_records(&viewer, &actor, &collection, limit, after.as_deref()).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let got = settled(pa::LIST_RECORDS, got)?;
    Ok(page(&s, pa::LIST_RECORDS, &viewer, &scope, "records", got))
}

async fn get_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = caller(&s, &headers, peer, pa::GET_RECORDS).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let uris = params.all("uris");
    if uris.is_empty() || uris.len() > MAX_URIS {
        return Err(XrpcError::invalid(format!("Error: uris takes 1 to {MAX_URIS} URIs")));
    }
    let body = s.umbrae.get_private_records(&viewer, &uris).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(pa::GET_RECORDS, "ok");
    Ok(super::routes::private_vary(&body))
}

async fn list_interactions(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = caller(&s, &headers, peer, pa::LIST_INTERACTIONS).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let subject = params.required("subject")?.to_string();
    let collection = params.one("collection").filter(|c| !c.is_empty()).map(str::to_string);
    let limit = limit_of(&params)?;
    let scope = format!("{subject}\n{}", collection.as_deref().unwrap_or_default());
    let after = opened(&s, pa::LIST_INTERACTIONS, &viewer, &scope, &params)?;
    let got = s.umbrae.list_private_interactions(&viewer, &subject, collection.as_deref(), limit, after.as_deref()).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let (records, blocked, next) = settled(pa::LIST_INTERACTIONS, got)?;
    let mut body = json!({"records": records});
    // Umbrae v0.10.8: the page's block notices, absent when none.
    if !blocked.is_empty() {
        body["blocked"] = json!(blocked);
    }
    if let Some(c) = next.as_deref().and_then(|k| s.umbrae.seal_cursor(pa::LIST_INTERACTIONS, &viewer, &scope, k)) {
        body["cursor"] = json!(c);
    }
    Ok(super::routes::private_vary(&body))
}

async fn get_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = caller(&s, &headers, peer, pa::GET_BLOB).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let actor = did_of(params.one("actor"), "actor")?;
    let cid = params.required("cid")?.to_string();
    let found = s.umbrae.private_blob(&viewer, &actor, &cid).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let Some((space_id, mime)) = found else {
        super::reads(pa::GET_BLOB, "not_found");
        return Err(super::community_routes::blob_not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &actor, &cid, "member").await? {
        Ok(bytes) => {
            super::reads(pa::GET_BLOB, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(super::blob::BlobError::NotFound | super::blob::BlobError::Mismatch) => Err(super::community_routes::blob_not_found()),
        Err(_) => Err(unavailable()),
    }
}

/// `GET tools.umbrae.private.getPostThread?uri&depth&parentHeight`
/// (Umbrae v0.11.0): `{thread: #threadNode}`; `depth` 0 to 10 (default 6)
/// and `parentHeight` 0 to 100 (default 80), refused out of range; a post
/// the caller may not see is `RecordNotFound`.
async fn get_post_thread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::PRIVATE_GET_POST_THREAD;
    let viewer = caller(&s, &headers, peer, method).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let uri = super::space_uri::accept_owned(params.required("uri")?.to_string());
    let bounded = |name: &str, (min, max, default): (i64, i64, i64)| -> Result<u32, XrpcError> {
        let raw = params.one(name).map(|v| v.parse::<i64>().map_err(|_| XrpcError::invalid(format!("Error: {name} must be an integer")))).transpose()?;
        umbrae::app::bounded(raw, min, max, default).and_then(|v| u32::try_from(v).ok()).ok_or_else(|| XrpcError::invalid(format!("Error: {name} must be {min} to {max}")))
    };
    let depth = bounded("depth", umbrae::app::THREAD_DEPTH)?;
    let height = bounded("parentHeight", umbrae::app::THREAD_PARENT_HEIGHT)?;
    let got = s.umbrae.private_thread(&viewer, &uri, depth, height).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let thread = settled(method, got.ok_or(Refusal::RecordNotFound))?;
    Ok(super::routes::private_vary(&json!({"thread": thread})))
}

async fn list_notifications(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::LIST_NOTIFICATIONS).await?;
    let params = Params::parse(query.as_deref());
    let limit = limit_of(&params)?;
    let after = opened(&s, pa::LIST_NOTIFICATIONS, &did, "", &params)?;
    let got = s.umbrae.private_notifications(&did, limit, after.as_deref()).await?;
    super::reads(pa::LIST_NOTIFICATIONS, "ok");
    Ok(page(&s, pa::LIST_NOTIFICATIONS, &did, "", "notifications", got))
}

/// `GET tools.umbrae.private.listNotifications?limit&cursor&reasons`
/// (Umbrae v0.10.11): the caller's notifications from the private spaces
/// served here, newest first, `{notifications, cursor?, seenAt?}`. `reasons`
/// keeps only the reasons named; the cursor is the last item's place, sealed
/// for the method, the caller and the filter, given exactly when the page is
/// full; `seenAt` is the caller's stored seen time, absent with none.
async fn notifications_list(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::NOTIFICATIONS_LIST).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let limit = limit_of(&params)?;
    let wanted = super::private_notifications::wanted(&params.all("reasons"));
    let scope = wanted.as_ref().map(|w| format!("reasons:{}", w.join(","))).unwrap_or_default();
    // A cursor that doesn't open or read is `InvalidRequest`.
    let bad = || XrpcError::invalid("Error: cursor is not valid");
    let after = match params.one("cursor").filter(|c| !c.is_empty()) {
        Some(c) => {
            let plain = s.umbrae.open_cursor(pa::NOTIFICATIONS_LIST, &did, &scope, c).map_err(|_| bad())?;
            Some(super::private_timeline::cursor_place(&plain).ok_or_else(bad)?)
        }
        None => None,
    };
    let (items, next, seen) = s.umbrae.list_private_notifications(&did, wanted.as_deref(), limit, after).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(pa::NOTIFICATIONS_LIST, "ok");
    let mut body = json!({"notifications": items});
    if let Some(c) = next.as_deref().and_then(|k| s.umbrae.seal_cursor(pa::NOTIFICATIONS_LIST, &did, &scope, k)) {
        body["cursor"] = json!(c);
    }
    if let Some(seen) = seen {
        body["seenAt"] = json!(umbrae::private::datetime_ms(seen));
    }
    Ok(super::routes::private_vary(&body))
}

/// `GET tools.umbrae.private.getUnreadCount`: how many of the caller's
/// notifications are unread, `{count}`, at most 100.
async fn notifications_unread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::NOTIFICATIONS_UNREAD).await?;
    let start = std::time::Instant::now();
    let count = s.umbrae.private_unread_count(&did).await?;
    super::routes::floor(start, s.floors.get_unread_count).await;
    super::reads(pa::NOTIFICATIONS_UNREAD, "ok");
    Ok(super::routes::private_vary(&json!({"count": count})))
}

#[derive(serde::Deserialize)]
struct SeenIn {
    #[serde(rename = "seenAt")]
    seen_at: String,
}

/// `POST tools.umbrae.private.updateSeen {seenAt}`: the caller's seen time,
/// for any caller; never later than now, never moved backwards. A `seenAt`
/// that isn't a datetime is refused.
async fn notifications_seen(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let did = caller(&s, &headers, peer, pa::NOTIFICATIONS_SEEN).await?;
    let input: SeenIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: seenAt is required"))?;
    let at = umbrae::private::parse_datetime_ms(&input.seen_at).ok_or_else(|| XrpcError::invalid("Error: seenAt must be a datetime"))?;
    s.umbrae.update_private_seen(&did, at).await?;
    super::reads(pa::NOTIFICATIONS_SEEN, "ok");
    Ok(private_json(StatusCode::OK, &json!({})))
}
