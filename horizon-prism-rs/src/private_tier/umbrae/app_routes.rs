//! The manager-neutral app methods (Umbrae v0.11.0, app APIs, parts 1 and
//! 2): community reading (`tools.umbrae.community.getTimeline` and the
//! rest), the space family (`tools.umbrae.space.*`) and the delegation
//! handoff (`tools.umbrae.space.putDelegations`).
//!
//! - Each takes atproto service auth (`iss` the caller, `aud` this Prism
//!   bare or `#umbrae_app`, `lxm` the method), the `private` bucket, and an
//!   account Prism admits, else 403 `NotAdmitted`.
//! - The community methods need the communities switch, else 503.
//! - Limits, `depth` and `parentHeight` out of range are `InvalidRequest`,
//!   never clamped. Cursors are sealed for the method, the caller and the
//!   list's parameters; one that doesn't open is `InvalidRequest`.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::{Value, json};

use super::Kind;
use super::app_views::Family;
use super::cursor::Keyset;
use super::routes::{UmbraeState, private_json, private_vary};
use crate::xrpc::auth::Params;
use crate::xrpc::errors::XrpcError;

/// The routes, on the hidden-post side.
pub(crate) fn routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::{get, post};
    let p = |nsid: &str| crate::admin::usage::path("private", nsid);
    router
        .route(&p(umbrae_lexicons::COMMUNITY_GET_TIMELINE), get(community_timeline))
        .route(&p(umbrae_lexicons::COMMUNITY_GET_FEED_POSTS), get(community_feed_posts))
        .route(&p(umbrae_lexicons::COMMUNITY_GET_POST_THREAD), get(community_thread))
        .route(&p(umbrae_lexicons::COMMUNITY_LIST_INTERACTIONS), get(community_interactions))
        .route(&p(umbrae_lexicons::COMMUNITY_LIST_RECORDS), get(community_records))
        .route(&p(umbrae_lexicons::COMMUNITY_GET_RECORDS), get(community_get_records))
        .route(&p(umbrae_lexicons::COMMUNITY_GET_BLOB), get(community_blob))
        .route(&p(umbrae_lexicons::SPACE_GET_TIMELINE), get(space_timeline))
        .route(&p(umbrae_lexicons::SPACE_GET_POST_THREAD), get(space_thread))
        .route(&p(umbrae_lexicons::SPACE_LIST_INTERACTIONS), get(space_interactions))
        .route(&p(umbrae_lexicons::SPACE_LIST_RECORDS), get(space_records))
        .route(&p(umbrae_lexicons::SPACE_GET_RECORDS), get(space_get_records))
        .route(&p(umbrae_lexicons::SPACE_GET_BLOB), get(space_blob))
        .route(&p(umbrae_lexicons::SPACE_LIST_SPACES), get(list_spaces))
        .route(&p(umbrae_lexicons::SPACE_PUT_DELEGATIONS), post(put_delegations))
}

fn unavailable() -> XrpcError {
    XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")
}

fn refused(error: &'static str, message: &'static str) -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, error, message)
}

fn record_not_found() -> XrpcError {
    refused("RecordNotFound", "Record not found")
}

/// A call's caller, for `family`'s methods.
async fn caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, family: Family, method: &str) -> Result<String, XrpcError> {
    if family == Family::Community && !s.umbrae.switches().communities {
        return Err(unavailable());
    }
    super::community_routes::service_caller(s, headers, peer, method).await
}

/// `limit`: 1 to 100, default 50; out of range refused.
fn limit_of(params: &Params) -> Result<u32, XrpcError> {
    let raw = params.one("limit").map(|v| v.parse::<i64>().map_err(|_| XrpcError::invalid("Error: limit must be an integer"))).transpose()?;
    umbrae::app::page_limit(raw).and_then(|v| u32::try_from(v).ok()).ok_or_else(|| XrpcError::invalid("Error: limit must be 1 to 100"))
}

/// A bounded integer parameter, never clamped.
fn bounded(params: &Params, name: &str, (min, max, default): (i64, i64, i64)) -> Result<u32, XrpcError> {
    let raw = params.one(name).map(|v| v.parse::<i64>().map_err(|_| XrpcError::invalid(format!("Error: {name} must be an integer")))).transpose()?;
    umbrae::app::bounded(raw, min, max, default).and_then(|v| u32::try_from(v).ok()).ok_or_else(|| XrpcError::invalid(format!("Error: {name} must be {min} to {max}")))
}

/// A DID parameter.
fn did_of(v: Option<&str>, name: &str) -> Result<String, XrpcError> {
    v.filter(|d| umbrae_core::uri::is_valid_did(d)).map(str::to_string).ok_or_else(|| XrpcError::invalid(format!("Error: {name} must be a DID")))
}

/// A keyset cursor opened for `(method, viewer, scope)`.
fn opened(s: &UmbraeState, method: &str, viewer: &str, scope: &str, params: &Params) -> Result<Option<Keyset>, XrpcError> {
    params
        .one("cursor")
        .filter(|c| !c.is_empty())
        .map(|c| s.umbrae.open_keyset(method, viewer, scope, c).map_err(|_| XrpcError::invalid("Error: cursor is not valid")))
        .transpose()
}

/// A page under `key`, its cursor sealed.
fn page(s: &UmbraeState, method: &str, viewer: &str, scope: &str, key: &str, items: Vec<Value>, next: Option<&Keyset>) -> Response {
    let mut body = json!({});
    body[key] = Value::Array(items);
    if let Some(c) = next.and_then(|k| s.umbrae.seal_keyset(method, viewer, scope, k)) {
        body["cursor"] = json!(c);
    }
    private_vary(&body)
}

/// A community kept here, with the caller a member of it.
fn community_of(s: &UmbraeState, caller: &str, key: Option<&str>) -> Result<Option<std::sync::Arc<super::communities::Community>>, XrpcError> {
    let Some(key) = key.filter(|k| !k.is_empty()) else { return Ok(None) };
    if key.len() > 63 {
        return Err(XrpcError::invalid("Error: key must be 1 to 63 characters"));
    }
    let c = s.umbrae.kept_community(key).ok_or_else(|| refused("CommunityNotFound", "The community is not kept here"))?;
    if c.role(caller).is_none() {
        return Err(XrpcError::new(StatusCode::FORBIDDEN, "NotAllowed", "The caller is not a member of the community"));
    }
    Ok(Some(c))
}

/// Whether held space `h` belongs to the community with `key`.
fn in_community(h: &super::Held, key: &str) -> bool {
    h.kind == Kind::Community && h.state.community.as_ref().is_some_and(|c| c.key() == key)
}

async fn community_timeline(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_GET_TIMELINE;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    let params = Params::parse(query.as_deref());
    let c = community_of(&s, &viewer, params.one("key"))?;
    let actor = params.one("actor").filter(|a| !a.is_empty()).map(|a| did_of(Some(a), "actor")).transpose()?;
    let limit = limit_of(&params)?;
    let key = c.as_ref().map(|c| c.r#ref.key().to_string());
    let scope = format!("{}\n{}", key.as_deref().unwrap_or_default(), actor.as_deref().unwrap_or_default());
    let cursor = opened(&s, method, &viewer, &scope, &params)?;
    let got = s.umbrae.feed_where(&viewer, |h| h.kind == Kind::Community && key.as_deref().is_none_or(|k| in_community(h, k)), actor.as_deref(), limit, cursor).await?;
    let items = s.umbrae.app_items(&viewer, Family::Community, &got.items).await?;
    super::reads(method, "ok");
    Ok(page(&s, method, &viewer, &scope, "items", items, got.next.as_ref()))
}

async fn community_feed_posts(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_GET_FEED_POSTS;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    let params = Params::parse(query.as_deref());
    let feed = super::space_uri::accept_owned(params.required("feed")?.to_string());
    let limit = limit_of(&params)?;
    let cursor = opened(&s, method, &viewer, &feed, &params)?;
    if s.umbrae.community_feed(&viewer, &feed).await?.is_none() {
        super::reads(method, "not_found");
        return Err(record_not_found());
    }
    let got = s.umbrae.feed_posts(&viewer, &feed, limit, cursor).await?;
    let items = s.umbrae.app_items(&viewer, Family::Community, &got.items).await?;
    super::reads(method, "ok");
    Ok(page(&s, method, &viewer, &feed, "items", items, got.next.as_ref()))
}

/// `getPostThread` for either family.
async fn thread(s: &UmbraeState, viewer: &str, family: Family, method: &'static str, params: &Params) -> Result<Response, XrpcError> {
    let uri = super::space_uri::accept_owned(params.required("uri")?.to_string());
    let depth = bounded(params, "depth", umbrae::app::THREAD_DEPTH)?;
    let height = bounded(params, "parentHeight", umbrae::app::THREAD_PARENT_HEIGHT)?;
    let held = umbrae_core::uri::SpaceRecordUri::parse(&uri).ok().and_then(|u| s.umbrae.held_space(&u.space().to_string()));
    let Some(h) = held.filter(|h| family.holds(h.kind)) else {
        super::reads(method, "not_found");
        return Err(record_not_found());
    };
    if !s.umbrae.serves(viewer, family, &h).await? {
        super::reads(method, "not_found");
        return Err(record_not_found());
    }
    let thread = match s.umbrae.thread(viewer, &uri, depth, height).await? {
        Some((node, _)) => s.umbrae.app_thread(viewer, family, &node).await?,
        None => {
            // The anchor hidden by a block alone: its notice, nothing more.
            let rows = s.umbrae.post_rows(std::slice::from_ref(&uri)).await?;
            let notices = s.umbrae.notices(viewer, &rows, &[]).await?;
            let Some(r) = rows.first().filter(|r| notices.blocks(&r.uri)) else {
                super::reads(method, "not_found");
                return Err(record_not_found());
            };
            let ty = match family {
                Family::Community => umbrae_lexicons::THREAD_NODE,
                Family::Space => umbrae_lexicons::SPACE_THREAD_NODE,
            };
            json!({"$type": ty, "post": notices.post(&r.uri, &r.repo)})
        }
    };
    super::reads(method, "ok");
    Ok(private_vary(&json!({"thread": thread})))
}

async fn community_thread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_GET_POST_THREAD;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    thread(&s, &viewer, Family::Community, method, &Params::parse(query.as_deref())).await
}

async fn space_thread(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_GET_POST_THREAD;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    thread(&s, &viewer, Family::Space, method, &Params::parse(query.as_deref())).await
}

/// `listInteractions` for either family.
async fn interactions(s: &UmbraeState, viewer: &str, family: Family, method: &'static str, params: &Params) -> Result<Response, XrpcError> {
    let subject = super::space_uri::accept_owned(params.required("subject")?.to_string());
    let collection = params.one("collection").filter(|c| !c.is_empty()).map(str::to_string);
    let limit = limit_of(params)?;
    let scope = format!("{subject}\n{}", collection.as_deref().unwrap_or_default());
    let cursor = opened(s, method, viewer, &scope, params)?;
    let Some((records, blocked, next)) = s.umbrae.app_interactions(viewer, family, &subject, collection.as_deref(), limit, cursor).await? else {
        super::reads(method, "not_found");
        return Err(record_not_found());
    };
    let mut body = json!({"records": records});
    if !blocked.is_empty() {
        body["blocked"] = Value::Array(blocked);
    }
    if let Some(c) = next.as_ref().and_then(|k| s.umbrae.seal_keyset(method, viewer, &scope, k)) {
        body["cursor"] = json!(c);
    }
    super::reads(method, "ok");
    Ok(private_vary(&body))
}

async fn community_interactions(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_LIST_INTERACTIONS;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    interactions(&s, &viewer, Family::Community, method, &Params::parse(query.as_deref())).await
}

async fn space_interactions(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_LIST_INTERACTIONS;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    interactions(&s, &viewer, Family::Space, method, &Params::parse(query.as_deref())).await
}

async fn community_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_LIST_RECORDS;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    let params = Params::parse(query.as_deref());
    let key = params.required("key")?.to_string();
    let c = community_of(&s, &viewer, Some(&key))?.ok_or_else(|| XrpcError::invalid("Error: key is required"))?;
    let collection = params.required("collection")?.to_string();
    let actor = params.one("actor").filter(|a| !a.is_empty()).map(|a| did_of(Some(a), "actor")).transpose()?;
    let limit = limit_of(&params)?;
    let key = c.r#ref.key().to_string();
    let scope = format!("{key}\n{collection}\n{}", actor.as_deref().unwrap_or_default());
    let cursor = opened(&s, method, &viewer, &scope, &params)?;
    let vis = s.umbrae.family_visible(&viewer, Family::Community, actor.as_deref(), |h| in_community(h, &key)).await?;
    let (records, next) = s.umbrae.app_list_records(&viewer, &vis, &collection, actor.as_deref(), limit, cursor).await?;
    super::reads(method, "ok");
    Ok(page(&s, method, &viewer, &scope, "records", records, next.as_ref()))
}

async fn space_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_LIST_RECORDS;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    let params = Params::parse(query.as_deref());
    let space = super::space_uri::accept_owned(params.required("space")?.to_string());
    let collection = params.required("collection")?.to_string();
    let actor = params.one("actor").filter(|a| !a.is_empty()).map(|a| did_of(Some(a), "actor")).transpose()?;
    let limit = limit_of(&params)?;
    let Some(h) = s.umbrae.served_space(&viewer, Family::Space, &space).await? else {
        super::reads(method, "not_found");
        return Err(refused("SpaceNotFound", "Space not found"));
    };
    let scope = format!("{space}\n{collection}\n{}", actor.as_deref().unwrap_or_default());
    let cursor = opened(&s, method, &viewer, &scope, &params)?;
    let vis = s.umbrae.family_visible(&viewer, Family::Space, actor.as_deref(), |x| x.id == h.id).await?;
    let (records, next) = s.umbrae.app_list_records(&viewer, &vis, &collection, actor.as_deref(), limit, cursor).await?;
    super::reads(method, "ok");
    Ok(page(&s, method, &viewer, &scope, "records", records, next.as_ref()))
}

/// `getRecords` for either family: 1 to 25 URIs.
async fn get_records(s: &UmbraeState, viewer: &str, family: Family, method: &'static str, params: &Params) -> Result<Response, XrpcError> {
    let uris: Vec<String> = params.all("uris").into_iter().map(super::space_uri::accept_owned).collect();
    if uris.is_empty() || uris.len() > umbrae::app::MAX_RECORDS {
        return Err(XrpcError::invalid(format!("Error: uris takes 1 to {} URIs", umbrae::app::MAX_RECORDS)));
    }
    let records = s.umbrae.app_get_records(viewer, family, &uris).await?;
    super::reads(method, "ok");
    Ok(private_vary(&json!({"records": records})))
}

async fn community_get_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_GET_RECORDS;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    get_records(&s, &viewer, Family::Community, method, &Params::parse(query.as_deref())).await
}

async fn space_get_records(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_GET_RECORDS;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    get_records(&s, &viewer, Family::Space, method, &Params::parse(query.as_deref())).await
}

/// `getBlob` for either family.
async fn blob(s: &UmbraeState, viewer: &str, family: Family, method: &'static str, params: &Params) -> Result<Response, XrpcError> {
    let actor = did_of(params.one("actor"), "actor")?;
    let cid = params.required("cid")?.to_string();
    let Some((space_id, mime)) = s.umbrae.app_blob(viewer, family, &actor, &cid).await? else {
        super::reads(method, "not_found");
        return Err(super::community_routes::blob_not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &actor, &cid, "member").await? {
        Ok(bytes) => {
            super::reads(method, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref()))
        }
        Err(_) => Err(super::community_routes::blob_not_found()),
    }
}

async fn community_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::COMMUNITY_GET_BLOB;
    let viewer = caller(&s, &headers, peer, Family::Community, method).await?;
    blob(&s, &viewer, Family::Community, method, &Params::parse(query.as_deref())).await
}

async fn space_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_GET_BLOB;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    blob(&s, &viewer, Family::Space, method, &Params::parse(query.as_deref())).await
}

/// `tools.umbrae.space.getTimeline {space?, actor?}`: one space this app
/// serves the caller, or every group and followers space merged.
async fn space_timeline(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_GET_TIMELINE;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    let params = Params::parse(query.as_deref());
    let space = params.one("space").filter(|v| !v.is_empty()).map(|v| super::space_uri::accept_owned(v.to_string()));
    let actor = params.one("actor").filter(|a| !a.is_empty()).map(|a| did_of(Some(a), "actor")).transpose()?;
    let limit = limit_of(&params)?;
    let one = match &space {
        Some(sp) => match s.umbrae.served_space(&viewer, Family::Space, sp).await? {
            Some(h) => Some(h.id),
            None => {
                super::reads(method, "not_found");
                return Err(refused("SpaceNotFound", "Space not found"));
            }
        },
        None => None,
    };
    let scope = format!("{}\n{}", space.as_deref().unwrap_or_default(), actor.as_deref().unwrap_or_default());
    let cursor = opened(&s, method, &viewer, &scope, &params)?;
    let got = s.umbrae.feed_where(&viewer, |h| one.map_or(h.kind == Kind::Group, |id| h.id == id), actor.as_deref(), limit, cursor).await?;
    let items = s.umbrae.app_items(&viewer, Family::Space, &got.items).await?;
    super::reads(method, "ok");
    Ok(page(&s, method, &viewer, &scope, "items", items, got.next.as_ref()))
}

/// `tools.umbrae.space.listSpaces {kind?}`, by space URI.
async fn list_spaces(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_LIST_SPACES;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    let params = Params::parse(query.as_deref());
    let kind = params.one("kind").filter(|k| !k.is_empty()).map(str::to_string);
    let limit = limit_of(&params)?;
    let scope = kind.clone().unwrap_or_default();
    let after = params
        .one("cursor")
        .filter(|c| !c.is_empty())
        .map(|c| s.umbrae.open_cursor(method, &viewer, &scope, c).map_err(|_| XrpcError::invalid("Error: cursor is not valid")))
        .transpose()?;
    let (spaces, next) = s.umbrae.app_spaces(&viewer, kind.as_deref(), limit, after.as_deref()).await?;
    let mut body = json!({"spaces": spaces});
    if let Some(c) = next.as_deref().and_then(|n| s.umbrae.seal_cursor(method, &viewer, &scope, n)) {
        body["cursor"] = json!(c);
    }
    super::reads(method, "ok");
    Ok(private_vary(&body))
}

#[derive(serde::Deserialize)]
struct DelegationsIn {
    delegations: Vec<EntryIn>,
}

#[derive(serde::Deserialize)]
struct EntryIn {
    space: String,
    token: Option<String>,
    withdraw: Option<bool>,
}

/// `tools.umbrae.space.putDelegations`: each distinct space's first entry
/// checked by the library (`umbrae::handoff::check_entry`), a token handed
/// to Prism's own delegation exchange, a withdraw by the authority dropping
/// Prism's copy; then `wanted`, `callAgainBy` and `appClientId`.
async fn put_delegations(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let method = umbrae_lexicons::SPACE_PUT_DELEGATIONS;
    let viewer = caller(&s, &headers, peer, Family::Space, method).await?;
    let input: DelegationsIn = super::space_uri::body(&body).map_err(|_| XrpcError::invalid("Error: delegations is required"))?;
    if input.delegations.len() > umbrae::handoff::MAX_ENTRIES {
        return Err(XrpcError::invalid(format!("Error: at most {} delegations", umbrae::handoff::MAX_ENTRIES)));
    }
    let entries: Vec<umbrae::handoff::Entry> = input.delegations.into_iter().map(|e| umbrae::handoff::Entry { space: e.space, token: e.token, withdraw: e.withdraw }).collect();
    let readable = s.umbrae.member_of(&viewer).await?;
    let mut results: Vec<(String, &'static str)> = Vec::new();
    let mut tokens: Vec<super::delegations::Entry> = Vec::new();
    for e in umbrae::handoff::fold_entries(&entries) {
        let checked = umbrae::handoff::check_entry(&viewer, e, |_| true, |space| s.umbrae.held_space(&space.to_string()).is_some_and(|h| readable.contains(&h.id)));
        match checked {
            Err(status) => results.push((e.space.clone(), status.as_str())),
            Ok(umbrae::handoff::Handoff::Withdraw { space }) => {
                if let Some(h) = s.umbrae.held_space(&space.to_string()) {
                    s.umbrae.delete_space(h.id).await?;
                    s.umbrae.drop_held(h.id);
                }
                results.push((e.space.clone(), umbrae_lexicons::DelegationStatus::Withdrawn.as_str()));
            }
            Ok(umbrae::handoff::Handoff::Authorize { space, token }) => {
                results.push((e.space.clone(), ""));
                tokens.push(super::delegations::Entry { space: space.to_string(), token });
            }
        }
    }
    let answer = s.umbrae.put_delegations(&viewer, tokens).await?;
    let mut done = answer.results.into_iter();
    let results: Vec<Value> = results
        .into_iter()
        .map(|(space, status)| {
            let status = if status.is_empty() { done.next().map_or("unavailable", |(_, st)| st.word()) } else { status };
            json!({"space": space, "status": status})
        })
        .collect();
    let mut out = json!({"results": results, "wanted": answer.wanted, "callAgainBy": crate::hydration::ts(answer.call_again_by)});
    if let Some(id) = s.umbrae.own_client_id() {
        out["appClientId"] = json!(id);
    }
    super::reads(method, "ok");
    Ok(private_json(StatusCode::OK, &out))
}

/// Every method this module serves.
#[cfg(any(test, feature = "testing"))]
pub(crate) const SERVED: [&str; 15] = [
    umbrae_lexicons::COMMUNITY_GET_TIMELINE,
    umbrae_lexicons::COMMUNITY_GET_FEED_POSTS,
    umbrae_lexicons::COMMUNITY_GET_POST_THREAD,
    umbrae_lexicons::COMMUNITY_LIST_INTERACTIONS,
    umbrae_lexicons::COMMUNITY_LIST_RECORDS,
    umbrae_lexicons::COMMUNITY_GET_RECORDS,
    umbrae_lexicons::COMMUNITY_GET_BLOB,
    umbrae_lexicons::SPACE_GET_TIMELINE,
    umbrae_lexicons::SPACE_GET_POST_THREAD,
    umbrae_lexicons::SPACE_LIST_INTERACTIONS,
    umbrae_lexicons::SPACE_LIST_RECORDS,
    umbrae_lexicons::SPACE_GET_RECORDS,
    umbrae_lexicons::SPACE_GET_BLOB,
    umbrae_lexicons::SPACE_LIST_SPACES,
    umbrae_lexicons::SPACE_PUT_DELEGATIONS,
];


#[cfg(test)]
mod tests {
    /// Every method is registered as served by the `private` router.
    #[test]
    fn every_method_is_registered() {
        let _ = super::routes(axum::Router::new());
        let registered = crate::admin::usage::registered();
        for nsid in super::SERVED {
            assert!(registered.iter().any(|(n, r)| n == nsid && *r == "private"), "{nsid}");
        }
    }
}
