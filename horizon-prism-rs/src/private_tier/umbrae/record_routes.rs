//! Umbrae v0.10.6's audience-record reads (see [`super::records`]): the
//! member methods `app.nearhorizon.umbrae.getVerifications`,
//! `getFeedGenerators`, `getStarterPacks`, `getStarterPack` and
//! `getListOptOuts`, and `tools.umbrae.feed.getFeedSkeleton` for a viewer's
//! client through its PDS, with the community methods' service auth.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::json;

use super::records::Scope;
use super::routes::UmbraeState;
use crate::xrpc::auth::Params;
use crate::xrpc::errors::XrpcError;

/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_VERIFICATIONS: &str = "app.nearhorizon.umbrae.getVerifications";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_FEED_GENERATORS: &str = "app.nearhorizon.umbrae.getFeedGenerators";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_STARTER_PACKS: &str = "app.nearhorizon.umbrae.getStarterPacks";
/// Deprecated, replaced by `tools.umbrae.space.getRecords` (`super::deprecated`).
pub const GET_STARTER_PACK: &str = "app.nearhorizon.umbrae.getStarterPack";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_LIST_OPT_OUTS: &str = "app.nearhorizon.umbrae.getListOptOuts";
pub const GET_FEED_SKELETON: &str = umbrae_lexicons::FEED_GET_SKELETON;

/// The routes, on the hidden-post side.
pub(crate) fn routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::{get, post};
    router
        .route(&crate::admin::usage::path("private", GET_VERIFICATIONS), post(get_verifications))
        .route(&crate::admin::usage::path("private", GET_FEED_GENERATORS), post(get_feed_generators))
        .route(&crate::admin::usage::path("private", GET_STARTER_PACKS), post(get_starter_packs))
        .route(&crate::admin::usage::path("private", GET_STARTER_PACK), post(get_starter_pack))
        .route(&crate::admin::usage::path("private", GET_LIST_OPT_OUTS), post(get_list_opt_outs))
        .route(&crate::admin::usage::path("private", GET_FEED_SKELETON), get(get_feed_skeleton))
}

#[derive(serde::Deserialize, Default)]
struct RecordsIn {
    space: Option<String>,
    /// A community kept here, by key.
    community: Option<String>,
    subject: Option<String>,
    pack: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// The answer for a community while communities are off: none.
fn off(s: &UmbraeState, input: &RecordsIn) -> bool {
    input.community.is_some() && !s.umbrae.switches().communities
}

/// One listing method: its scope sealed with the cursor.
async fn listing(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, body: &[u8], method: &'static str, key: &str) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(s, headers, peer, method).await?;
    let start = std::time::Instant::now();
    let input: RecordsIn = super::routes::input(body)?;
    let limit = super::routes::limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let subject = match input.subject.as_deref() {
        Some(d) if umbrae_core::uri::is_valid_did(d) => Some(d.to_string()),
        Some(_) => return Err(XrpcError::invalid("Error: subject must be a DID")),
        None => None,
    };
    let scope_text = format!("{}\n{}\n{}", input.space.as_deref().unwrap_or_default(), input.community.as_deref().unwrap_or_default(), subject.as_deref().unwrap_or_default());
    let cursor = super::routes::keyset_of(s, method, &viewer, &scope_text, input.cursor.as_ref())?;
    let scope = Scope { space: input.space.as_deref(), community: input.community.as_deref() };
    let page = if off(s, &input) {
        super::serve::Page::default()
    } else {
        match method {
            GET_VERIFICATIONS => s.umbrae.verifications(&viewer, scope, subject.as_deref(), limit, cursor).await?,
            GET_FEED_GENERATORS => s.umbrae.feed_generators(&viewer, scope, limit, cursor).await?,
            GET_STARTER_PACKS => s.umbrae.starter_packs(&viewer, scope, limit, cursor).await?,
            _ => s.umbrae.my_opt_outs(&viewer, limit, cursor).await?,
        }
    };
    let body = super::routes::page_body(s, method, &viewer, &scope_text, key, page);
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(method, "ok");
    Ok(super::routes::private_vary(&body))
}

async fn get_verifications(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    listing(&s, &headers, peer, &body, GET_VERIFICATIONS, "verifications").await
}

async fn get_feed_generators(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    listing(&s, &headers, peer, &body, GET_FEED_GENERATORS, "feeds").await
}

async fn get_starter_packs(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    listing(&s, &headers, peer, &body, GET_STARTER_PACKS, "starterPacks").await
}

async fn get_list_opt_outs(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    listing(&s, &headers, peer, &body, GET_LIST_OPT_OUTS, "optOuts").await
}

/// `getStarterPack {pack}`: the pack and the accounts it shows the caller;
/// `NotFound` alike for missing and unseen.
async fn get_starter_pack(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_STARTER_PACK).await?;
    let start = std::time::Instant::now();
    let input: RecordsIn = super::routes::input(&body)?;
    let pack = input.pack.as_deref().and_then(|p| super::space_uri::record(p).ok()).map(|p| p.to_string()).ok_or_else(|| XrpcError::invalid("Error: pack must be an at:space URI"))?;
    let communities_off = !s.umbrae.switches().communities && super::space_uri::record(&pack).is_ok_and(|p| umbrae::space::is_community_space(p.space()));
    let found = if communities_off { None } else { s.umbrae.starter_pack(&viewer, &pack).await? };
    super::routes::floor(start, s.floors.get_posts).await;
    let Some(view) = found else {
        super::reads(GET_STARTER_PACK, "not_found");
        return Err(XrpcError::new(StatusCode::BAD_REQUEST, "NotFound", "Starter pack not found"));
    };
    super::reads(GET_STARTER_PACK, "ok");
    Ok(super::routes::private_vary(&json!({"starterPack": view})))
}

/// The one answer for a generator missing, unseen or not Prism's.
fn unknown_feed() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "UnknownFeed", "Unknown feed")
}

/// `GET tools.umbrae.feed.getFeedSkeleton?feed&limit&cursor`: the
/// skeleton of a generator naming Prism, for a viewer who may see it.
async fn get_feed_skeleton(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = super::community_routes::service_caller(&s, &headers, peer, GET_FEED_SKELETON).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let feed = params.required("feed").and_then(|f| super::space_uri::record(f).map(|u| u.to_string()).map_err(|_| XrpcError::invalid("Error: feed must be an at:space URI")))?;
    let limit = params.u32("limit")?.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(XrpcError::invalid("Error: limit must be 1 to 100"));
    }
    let cursor = super::routes::keyset_of(&s, GET_FEED_SKELETON, &viewer, &feed, params.one("cursor").filter(|c| !c.is_empty()).map(str::to_string).as_ref())?;
    let communities_off = !s.umbrae.switches().communities && super::space_uri::record(&feed).is_ok_and(|p| umbrae::space::is_community_space(p.space()));
    let found = if communities_off { None } else { s.umbrae.feed_skeleton(&viewer, &feed, limit, cursor).await? };
    super::routes::floor(start, s.floors.get_timeline).await;
    let Some(page) = found else {
        super::reads(GET_FEED_SKELETON, "not_found");
        return Err(unknown_feed());
    };
    let body = super::routes::page_body(&s, GET_FEED_SKELETON, &viewer, &feed, "feed", page);
    super::reads(GET_FEED_SKELETON, "ok");
    Ok(super::routes::private_vary(&body))
}
