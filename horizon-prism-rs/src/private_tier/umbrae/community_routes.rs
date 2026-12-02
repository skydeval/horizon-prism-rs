//! The managing app's HTTP surface (umbrae-communities v2 §4, §9):
//! `com.atproto.managedspace.checkAccess` for the PDS, and the
//! `tools.umbrae.community.*` methods, each naming its community by `key`.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::json;

use super::Kind;
use super::access::UmbraeAccess;
use super::routes::{UmbraeState, private_json};
use crate::xrpc::auth::Params;
use crate::xrpc::errors::XrpcError;

pub const CHECK_ACCESS: &str = "com.atproto.managedspace.checkAccess";
/// Its path, exempt from the per-IP backstop while mounted: a PDS asks it
/// for every member it hosts.
pub const CHECK_ACCESS_PATH: &str = "/xrpc/com.atproto.managedspace.checkAccess";

/// The `aud` fragments a managing-app call may carry beside a bare `aud`.
pub(crate) fn app_fragments() -> Vec<String> {
    vec![super::communities::APP_SERVICE_ID.to_string()]
}

/// The routes, on the hidden-post side only.
pub(crate) fn routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    super::record_routes::routes(actor_routes(list_routes(feed_routes(membership_routes(router.route(CHECK_ACCESS_PATH, axum::routing::get(check_access)))))))
}

fn unavailable() -> XrpcError {
    XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")
}

/// `GET com.atproto.managedspace.checkAccess?space&repo&clientId`:
/// `{read, write}` (v2 §4).
///
/// - Off (both switches, or the one for the space's kind): 503, and the
///   PDS fails closed.
/// - A service-auth token from the space's authority for this method,
///   `aud` this Prism bare or `#umbrae_app`; anything else is 401.
/// - The answer from memory: for a writer's community space or a
///   community's labeler space, nothing for any account, and read for
///   Prism's own attested client only. For a private account's space,
///   read for Prism's own client, and write by the owner's rules.
async fn check_access(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let switches = s.umbrae.switches();
    let private = s.umbrae.private_on();
    if !switches.communities && !switches.everyone && !private {
        return Err(unavailable());
    }
    let params = Params::parse(query.as_deref());
    let space = params.required("space").and_then(|v| super::space_uri::space(v).map_err(|_| XrpcError::invalid("Error: space must be an at:space URI")))?;
    let on = match Kind::of(&space) {
        Some(Kind::Everyone) => switches.everyone,
        Some(Kind::Private) => private,
        _ => switches.communities,
    };
    if !on {
        return Err(unavailable());
    }
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate_for(&s.app, authorization, CHECK_ACCESS, Some(&app_fragments())).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(CHECK_ACCESS, crate::xrpc::rate_limit::Family::Private, Some(&caller.did), ip)?;
    if caller.did != space.authority() {
        return Err(XrpcError::new(StatusCode::UNAUTHORIZED, "AuthRequired", "The token is not the space's authority's"));
    }
    let repo = params.one("repo").filter(|r| !r.is_empty());
    let client_id = params.one("clientId").filter(|c| !c.is_empty());
    let (answer, outcome, local) = s.umbrae.check_access(&space, repo, client_id).await;
    tracing::debug!(event = "umbrae_check_access", community = local, outcome, "an access check was answered");
    super::reads(CHECK_ACCESS, outcome);
    Ok(private_json(StatusCode::OK, &json!({"read": answer.read, "write": answer.write})))
}

pub const GET_COMMUNITY: &str = umbrae_lexicons::COMMUNITY_GET;
pub const JOIN: &str = umbrae_lexicons::COMMUNITY_JOIN;
pub const LEAVE: &str = umbrae_lexicons::COMMUNITY_LEAVE;
pub const LIST_MEMBERS: &str = umbrae_lexicons::COMMUNITY_LIST_MEMBERS;
pub const DECIDE: &str = umbrae_lexicons::COMMUNITY_DECIDE;
pub const INVITE: &str = umbrae_lexicons::COMMUNITY_INVITE;
pub const REMOVE: &str = umbrae_lexicons::COMMUNITY_REMOVE;
pub const CANCEL_INVITATION: &str = umbrae_lexicons::COMMUNITY_CANCEL_INVITATION;
pub const LIST_MINE: &str = umbrae_lexicons::COMMUNITY_LIST_MINE;
pub const REGISTER_SPACE: &str = umbrae_lexicons::COMMUNITY_REGISTER_SPACE;
/// Removed in Umbrae v0.11.0; deprecated, replaced by `tools.umbrae.space.putDelegations` (`super::deprecated`).
pub const REGISTER_PROFILE: &str = "tools.umbrae.community.registerProfile";
/// Removed in Umbrae v0.11.0; deprecated, replaced by `tools.umbrae.space.putDelegations` (`super::deprecated`).
pub const REGISTER_BLOCKS: &str = "tools.umbrae.community.registerBlocks";
/// Deprecated, replaced by `tools.umbrae.community.listMyCommunities` (`super::deprecated`).
pub const GET_COMMUNITIES: &str = "app.nearhorizon.umbrae.getCommunities";

/// The membership methods and `getCommunities`, on the hidden-post side.
pub(crate) fn membership_routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::{get, post};
    router
        .route(&crate::admin::usage::path("private", GET_COMMUNITY), get(get_community))
        .route(&crate::admin::usage::path("private", LIST_MEMBERS), get(list_members))
        .route(&crate::admin::usage::path("private", LIST_MINE), get(list_mine))
        .route(&crate::admin::usage::path("private", REGISTER_SPACE), post(register_space))
        .route(&crate::admin::usage::path("private", REGISTER_PROFILE), post(register_profile))
        .route(&crate::admin::usage::path("private", REGISTER_BLOCKS), post(register_blocks))
        .route(&crate::admin::usage::path("private", JOIN), post(join))
        .route(&crate::admin::usage::path("private", LEAVE), post(leave))
        .route(&crate::admin::usage::path("private", DECIDE), post(decide))
        .route(&crate::admin::usage::path("private", INVITE), post(invite))
        .route(&crate::admin::usage::path("private", REMOVE), post(remove))
        .route(&crate::admin::usage::path("private", CANCEL_INVITATION), post(cancel_invitation))
        .route(&crate::admin::usage::path("private", GET_COMMUNITIES), post(get_communities))
}

fn refusal(r: super::membership::Refusal) -> XrpcError {
    use super::membership::Refusal;
    let message = match r {
        Refusal::CommunityNotFound => "The community is not kept here",
        Refusal::NotAllowed => "The caller lacks the role",
        Refusal::JoinClosed => "The community takes members by invitation only",
        Refusal::Removed => "The account was removed from the community",
        Refusal::NoRequest => "There is no request to decide",
        Refusal::InvitationNotPending => "The account has no pending invitation to cancel",
        Refusal::InvalidRequest => "Invalid request",
        Refusal::SpaceNotFound => "The caller's community space does not exist, or fails the policy check",
        Refusal::ProfileNotFound => "The profile space could not be synced",
        Refusal::BlocksNotFound => "The block space could not be synced",
        Refusal::SpaceNotYet => "Not done yet: the community space's host has not answered in time; try again shortly",
        Refusal::ProfileNotYet => "Not done yet: the profile space's host has not answered in time; try again shortly",
        Refusal::BlocksNotYet => "Not done yet: the block space's host has not answered in time; try again shortly",
    };
    let status = if r == Refusal::NotAllowed { StatusCode::FORBIDDEN } else { StatusCode::BAD_REQUEST };
    XrpcError::new(status, r.word(), message)
}

/// A membership method's caller (design §11): communities on; a
/// service-auth token for `method` from the caller's PDS, `aud` this Prism
/// bare or `#umbrae_app`; the `private` bucket by the caller; an account
/// Prism admits, else 403 `NotAdmitted`.
async fn app_caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    if !s.umbrae.switches().communities {
        return Err(unavailable());
    }
    service_caller(s, headers, peer, method).await
}

/// A serving-app call's caller, whatever the switches: a service-auth
/// token for `method` (`iss` the caller, `aud` this Prism bare or
/// `#umbrae_app`, `lxm` the method); the `private` bucket by the caller;
/// an account Prism admits (a member, or an Umbrae user while open access
/// is on), else 403 `NotAdmitted`; a banned account 403 `Banned`.
pub(super) async fn service_caller(s: &UmbraeState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<String, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = crate::xrpc::auth::authenticate_for(&s.app, authorization, method, Some(&app_fragments())).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, headers, peer);
    s.app.limits.charge(method, crate::xrpc::rate_limit::Family::Private, Some(&caller.did), ip)?;
    admits(s, &caller.did).await?;
    Ok(caller.did)
}

/// Whether this managing app admits `did`: [`UmbraeAccess`] `Member` or
/// `Open`; `Banned` is 403 `Banned`, `Refused` 403 `NotAdmitted`.
async fn admits(s: &UmbraeState, did: &str) -> Result<(), XrpcError> {
    match s.umbrae.access(did).await? {
        UmbraeAccess::Member => Ok(()),
        UmbraeAccess::Open => {
            s.umbrae.note_open_user(did).await;
            Ok(())
        }
        UmbraeAccess::Banned => Err(super::access::banned()),
        UmbraeAccess::Refused => Err(XrpcError::new(StatusCode::FORBIDDEN, "NotAdmitted", "This managing app does not admit the account")),
    }
}

/// A community key: 1 to 63 characters; whether one is kept here decides.
fn key_of(v: Option<&str>) -> Result<String, XrpcError> {
    v.filter(|k| (1..=63).contains(&k.len())).map(str::to_string).ok_or_else(|| XrpcError::invalid("Error: key is required"))
}

/// A DID parameter or field.
fn did_of(v: Option<&str>, name: &str) -> Result<String, XrpcError> {
    v.filter(|d| umbrae_core::uri::is_valid_did(d)).map(str::to_string).ok_or_else(|| XrpcError::invalid(format!("Error: {name} must be a DID")))
}

fn answer(v: &serde_json::Value) -> Response {
    private_json(StatusCode::OK, v)
}

fn settle<T>(method: &'static str, got: super::membership::Outcome<T>) -> Result<T, XrpcError> {
    match got? {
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

/// `getCommunity`: as every membership method, except that the
/// community's labeler account (Umbrae v0.9.0) may ask about its own
/// community without being an account Prism admits.
async fn get_community(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    if !s.umbrae.switches().communities {
        return Err(unavailable());
    }
    let params = Params::parse(query.as_deref());
    let key = key_of(params.one("key"))?;
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let token = crate::xrpc::auth::authenticate_for(&s.app, authorization, GET_COMMUNITY, Some(&app_fragments())).await?;
    let ip = crate::xrpc::auth::request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_COMMUNITY, crate::xrpc::rate_limit::Family::Private, Some(&token.did), ip)?;
    let labeler = s.umbrae.kept_community(&key).and_then(|c| s.umbrae.labeler_account(&c)).is_some_and(|w| w == token.did);
    if !labeler {
        admits(&s, &token.did).await?;
    }
    let caller = token.did;
    Ok(answer(&settle(GET_COMMUNITY, s.umbrae.get_community(&caller, &key).await)?))
}

async fn list_mine(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, LIST_MINE).await?;
    let params = Params::parse(query.as_deref());
    let cursor = params.one("cursor").filter(|c| !c.is_empty());
    super::reads(LIST_MINE, "ok");
    Ok(answer(&s.umbrae.my_communities(&caller, cursor)))
}

async fn list_members(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, LIST_MEMBERS).await?;
    let params = Params::parse(query.as_deref());
    let key = key_of(params.one("key"))?;
    let limit = params.u32("limit")?.unwrap_or(super::membership::DEFAULT_MEMBERS);
    if !(1..=super::membership::MAX_MEMBERS).contains(&limit) {
        return Err(XrpcError::invalid("Error: limit must be 1 to 100"));
    }
    let cursor = params.one("cursor").filter(|c| !c.is_empty());
    Ok(answer(&settle(LIST_MEMBERS, s.umbrae.list_members(&caller, &key, params.one("state"), limit, cursor).await)?))
}

#[derive(serde::Deserialize)]
struct CommunityIn {
    key: String,
    did: Option<String>,
    accept: Option<bool>,
    role: Option<String>,
    #[serde(rename = "nameInviter")]
    name_inviter: Option<bool>,
    #[serde(rename = "delegationToken")]
    delegation_token: Option<String>,
}

fn body_of(body: &[u8]) -> Result<CommunityIn, XrpcError> {
    let input: CommunityIn = serde_json::from_slice(body).map_err(|_| XrpcError::invalid("Error: key is required"))?;
    key_of(Some(&input.key))?;
    Ok(input)
}

async fn join(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, JOIN).await?;
    let input = body_of(&body)?;
    let state = settle(JOIN, s.umbrae.join(&caller, &input.key).await)?;
    Ok(answer(&json!({"state": state})))
}

async fn leave(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, LEAVE).await?;
    let input = body_of(&body)?;
    settle(LEAVE, s.umbrae.leave(&caller, &input.key).await)?;
    Ok(answer(&json!({})))
}

async fn register_space(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, REGISTER_SPACE).await?;
    let input = body_of(&body)?;
    settle(REGISTER_SPACE, s.umbrae.register_space(&caller, &input.key).await)?;
    Ok(answer(&json!({})))
}

async fn register_profile(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, REGISTER_PROFILE).await?;
    let input = body_of(&body)?;
    let token = input.delegation_token.filter(|t| !t.is_empty()).ok_or_else(|| XrpcError::invalid("Error: delegationToken is required"))?;
    settle(REGISTER_PROFILE, s.umbrae.register_profile(&caller, &input.key, &token).await)?;
    Ok(answer(&json!({})))
}

/// `registerBlocks` (Umbrae v0.10.6): the caller's block space, synced on
/// its delegation; members only, on the `private` bucket by caller.
async fn register_blocks(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, REGISTER_BLOCKS).await?;
    let input = body_of(&body)?;
    let token = input.delegation_token.filter(|t| !t.is_empty()).ok_or_else(|| XrpcError::invalid("Error: delegationToken is required"))?;
    settle(REGISTER_BLOCKS, s.umbrae.register_blocks(&caller, &input.key, &token).await)?;
    Ok(answer(&json!({})))
}

async fn decide(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, DECIDE).await?;
    let input = body_of(&body)?;
    let did = did_of(input.did.as_deref(), "did")?;
    let accept = input.accept.ok_or_else(|| XrpcError::invalid("Error: accept is required"))?;
    let state = settle(DECIDE, s.umbrae.decide(&caller, &input.key, &did, accept).await)?;
    Ok(answer(&json!({"state": state})))
}

async fn invite(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, INVITE).await?;
    let input = body_of(&body)?;
    let did = did_of(input.did.as_deref(), "did")?;
    let role = match input.role.as_deref() {
        None => None,
        Some(r) => Some(super::communities::role_of(r).ok_or_else(|| XrpcError::invalid("Error: role must be reader or writer"))?),
    };
    let state = settle(INVITE, s.umbrae.invite(&caller, &input.key, &did, role, input.name_inviter.unwrap_or(false)).await)?;
    Ok(answer(&json!({"state": state})))
}

async fn remove(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, REMOVE).await?;
    let input = body_of(&body)?;
    let did = did_of(input.did.as_deref(), "did")?;
    settle(REMOVE, s.umbrae.remove(&caller, &input.key, &did).await)?;
    Ok(answer(&json!({})))
}

/// `cancelInvitation {key, did}`, moderators only: an invitation undone,
/// the account left as if never invited; `{}`.
async fn cancel_invitation(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let caller = app_caller(&s, &headers, peer, CANCEL_INVITATION).await?;
    let input = body_of(&body)?;
    let did = did_of(input.did.as_deref(), "did")?;
    settle(CANCEL_INVITATION, s.umbrae.cancel_invitation(&caller, &input.key, &did).await)?;
    Ok(answer(&json!({})))
}

/// `app.nearhorizon.umbrae.getCommunities {}`: the member gate, the
/// communities here the caller belongs to (v2 §10); none while off.
async fn get_communities(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_COMMUNITIES).await?;
    let body = if communities_on(&s) { s.umbrae.communities_view(&viewer) } else { json!({"communities": []}) };
    super::reads(GET_COMMUNITIES, "ok");
    Ok(super::routes::private_vary(&body))
}

/// Deprecated, replaced by `tools.umbrae.community.listRecords` (`super::deprecated`).
pub const GET_COMMUNITY_FEEDS: &str = "app.nearhorizon.umbrae.getCommunityFeeds";
/// Deprecated, replaced by `tools.umbrae.community.getRecords` (`super::deprecated`).
pub const GET_COMMUNITY_FEED: &str = "app.nearhorizon.umbrae.getCommunityFeed";
/// Deprecated, replaced by `tools.umbrae.community.getFeedPosts` (`super::deprecated`).
pub const GET_FEED_POSTS: &str = "app.nearhorizon.umbrae.getFeedPosts";

/// The feed methods (design §11), on the hidden-post side.
pub(crate) fn feed_routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::post;
    router
        .route(&crate::admin::usage::path("private", GET_COMMUNITY_FEEDS), post(get_community_feeds))
        .route(&crate::admin::usage::path("private", GET_COMMUNITY_FEED), post(get_community_feed))
        .route(&crate::admin::usage::path("private", GET_FEED_POSTS), post(get_feed_posts))
}

#[derive(serde::Deserialize, Default)]
struct FeedsIn {
    /// A community kept here, by key.
    community: Option<String>,
    #[serde(rename = "asAuthor", default)]
    as_author: bool,
    feed: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// The communities switch for the member reads: off, the same empty
/// answer as for nobody.
fn communities_on(s: &UmbraeState) -> bool {
    s.umbrae.switches().communities
}

async fn get_community_feeds(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_COMMUNITY_FEEDS).await?;
    let start = std::time::Instant::now();
    let input: FeedsIn = super::routes::input(&body)?;
    let limit = super::routes::limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let scope = format!("{}\n{}", input.community.as_deref().unwrap_or_default(), input.as_author);
    let cursor = super::routes::keyset_of(&s, GET_COMMUNITY_FEEDS, &viewer, &scope, input.cursor.as_ref())?;
    let page = if communities_on(&s) { s.umbrae.community_feeds(&viewer, input.community.as_deref(), input.as_author, limit, cursor).await? } else { super::serve::Page::default() };
    let body = super::routes::page_body(&s, GET_COMMUNITY_FEEDS, &viewer, &scope, "feeds", page);
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(GET_COMMUNITY_FEEDS, "ok");
    Ok(super::routes::private_vary(&body))
}

fn feed_not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "NotFound", "Feed not found")
}

async fn get_community_feed(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_COMMUNITY_FEED).await?;
    let start = std::time::Instant::now();
    let input: FeedsIn = super::routes::input(&body)?;
    let feed = input.feed.as_deref().and_then(|f| super::space_uri::record(f).ok()).map(|f| f.to_string()).ok_or_else(|| XrpcError::invalid("Error: feed must be an at:space URI"))?;
    let found = if communities_on(&s) { s.umbrae.community_feed(&viewer, &feed).await? } else { None };
    super::routes::floor(start, s.floors.get_posts).await;
    let Some(body) = found else {
        super::reads(GET_COMMUNITY_FEED, "not_found");
        return Err(feed_not_found());
    };
    super::reads(GET_COMMUNITY_FEED, "ok");
    Ok(super::routes::private_vary(&body))
}

async fn get_feed_posts(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_FEED_POSTS).await?;
    let start = std::time::Instant::now();
    let input: FeedsIn = super::routes::input(&body)?;
    let feed = input.feed.as_deref().and_then(|f| super::space_uri::record(f).ok()).map(|f| f.to_string()).ok_or_else(|| XrpcError::invalid("Error: feed must be an at:space URI"))?;
    let limit = super::routes::limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let cursor = super::routes::keyset_of(&s, GET_FEED_POSTS, &viewer, &feed, input.cursor.as_ref())?;
    let page = if communities_on(&s) { s.umbrae.feed_posts(&viewer, &feed, limit, cursor).await? } else { super::serve::Page::default() };
    let mut body = super::routes::page_body(&s, GET_FEED_POSTS, &viewer, &feed, "feed", page);
    super::routes::public_quotes(&s, &viewer, &headers, peer, &mut body).await?;
    super::routes::floor(start, s.floors.get_timeline).await;
    super::reads(GET_FEED_POSTS, "ok");
    Ok(super::routes::private_vary(&body))
}

/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_LISTS: &str = "app.nearhorizon.umbrae.getLists";
/// Deprecated, replaced by `tools.umbrae.space.getRecords` (`super::deprecated`).
pub const GET_LIST: &str = "app.nearhorizon.umbrae.getList";
/// Deprecated, replaced by `tools.umbrae.space.listRecords` (`super::deprecated`).
pub const GET_LIST_SUBSCRIPTIONS: &str = "app.nearhorizon.umbrae.getListSubscriptions";

/// The list methods (design §11), on the hidden-post side.
pub(crate) fn list_routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::post;
    router
        .route(&crate::admin::usage::path("private", GET_LISTS), post(get_lists))
        .route(&crate::admin::usage::path("private", GET_LIST), post(get_list))
        .route(&crate::admin::usage::path("private", GET_LIST_SUBSCRIPTIONS), post(get_list_subscriptions))
}

#[derive(serde::Deserialize, Default)]
struct ListsIn {
    space: Option<String>,
    /// A community kept here, by key: its writers' lists (Umbrae v0.10.0).
    community: Option<String>,
    actor: Option<String>,
    list: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

async fn get_lists(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_LISTS).await?;
    let start = std::time::Instant::now();
    let input: ListsIn = super::routes::input(&body)?;
    let limit = super::routes::limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let actor = match input.actor.as_deref() {
        Some(a) => Some(did_of(Some(a), "actor")?),
        None => None,
    };
    let mut scope = format!("{}\n{}", input.space.as_deref().unwrap_or_default(), actor.as_deref().unwrap_or_default());
    if let Some(c) = &input.community {
        scope = format!("{scope}\n{c}");
    }
    let cursor = super::routes::keyset_of(&s, GET_LISTS, &viewer, &scope, input.cursor.as_ref())?;
    let page = if input.community.is_some() && !communities_on(&s) {
        super::serve::Page::default()
    } else {
        s.umbrae.lists(&viewer, input.space.as_deref(), input.community.as_deref(), actor.as_deref(), limit, cursor).await?
    };
    let body = super::routes::page_body(&s, GET_LISTS, &viewer, &scope, "lists", page);
    super::routes::floor(start, s.floors.get_posts).await;
    super::reads(GET_LISTS, "ok");
    Ok(super::routes::private_vary(&body))
}

async fn get_list(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_LIST).await?;
    let start = std::time::Instant::now();
    let input: ListsIn = super::routes::input(&body)?;
    let list = input.list.as_deref().and_then(|l| super::space_uri::record(l).ok()).map(|l| l.to_string()).ok_or_else(|| XrpcError::invalid("Error: list must be an at:space URI"))?;
    let limit = super::routes::limit_of(input.limit, 50)?;
    let cursor = super::routes::given(input.cursor.as_ref()).map(|c| s.umbrae.open_cursor(GET_LIST, &viewer, &list, c).map_err(|_| super::routes::invalid_cursor())).transpose()?;
    let found = s.umbrae.list(&viewer, &list, limit, cursor.as_deref()).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let Some(mut body) = found else {
        super::reads(GET_LIST, "not_found");
        return Err(XrpcError::new(StatusCode::BAD_REQUEST, "NotFound", "List not found"));
    };
    if let Some(c) = body.get("cursor").and_then(serde_json::Value::as_str).and_then(|k| s.umbrae.seal_cursor(GET_LIST, &viewer, &list, k)) {
        body["cursor"] = json!(c);
    }
    super::reads(GET_LIST, "ok");
    Ok(super::routes::private_vary(&body))
}

async fn get_list_subscriptions(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> Result<Response, XrpcError> {
    let viewer = super::routes::member(&s, &headers, peer, GET_LIST_SUBSCRIPTIONS).await?;
    let input: ListsIn = super::routes::input(&body)?;
    let limit = super::routes::limit_of(input.limit, super::serve::DEFAULT_LIMIT)?;
    let cursor = super::routes::given(input.cursor.as_ref()).map(|c| s.umbrae.open_cursor(GET_LIST_SUBSCRIPTIONS, &viewer, "", c).map_err(|_| super::routes::invalid_cursor())).transpose()?;
    let page = s.umbrae.list_subscriptions(&viewer, limit, cursor.as_deref()).await?;
    let mut body = json!({"subscriptions": page.items});
    if let Some(c) = page.next.as_deref().and_then(|k| s.umbrae.seal_cursor(GET_LIST_SUBSCRIPTIONS, &viewer, "", k)) {
        body["cursor"] = json!(c);
    }
    super::reads(GET_LIST_SUBSCRIPTIONS, "ok");
    Ok(super::routes::private_vary(&body))
}

pub const ACTOR_GET_PROFILE: &str = umbrae_lexicons::ACTOR_GET_PROFILE;
pub const ACTOR_GET_PROFILE_BLOB: &str = umbrae_lexicons::ACTOR_GET_PROFILE_BLOB;
pub const ACTOR_GET_RELATIONSHIPS: &str = umbrae_lexicons::ACTOR_GET_RELATIONSHIPS;
/// `getRelationships` takes 1 to this many actors.
pub const MAX_RELATIONSHIPS: usize = 25;

/// `tools.umbrae.actor.*` (Umbrae v0.7.4): a hidden profile and its blobs
/// for a viewer's serving app, with the community methods' service auth.
pub(crate) fn actor_routes(router: Router<UmbraeState>) -> Router<UmbraeState> {
    use axum::routing::get;
    router
        .route(&crate::admin::usage::path("private", ACTOR_GET_PROFILE), get(actor_get_profile))
        .route(&crate::admin::usage::path("private", ACTOR_GET_PROFILE_BLOB), get(actor_get_profile_blob))
        .route(&crate::admin::usage::path("private", ACTOR_GET_RELATIONSHIPS), get(actor_get_relationships))
}

/// The one answer for no profile, not allowed and not held.
pub(crate) fn profile_not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "ProfileNotFound", "Profile not found")
}

/// The one answer for a blob the profile doesn't name or that can't be had.
pub(crate) fn blob_not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "BlobNotFound", "Blob not found")
}

/// `GET tools.umbrae.actor.getProfile?actor`: `{did, profile, status?}`,
/// the record value with its blob refs, `audiences` only for its owner,
/// `pinnedPost` only for a viewer who may see that post.
async fn actor_get_profile(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = service_caller(&s, &headers, peer, ACTOR_GET_PROFILE).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let actor = did_of(params.one("actor"), "actor")?;
    let found = s.umbrae.profile_answer(&viewer, &actor).await?;
    super::routes::floor(start, s.floors.get_posts).await;
    let Some((profile, status)) = found else {
        super::reads(ACTOR_GET_PROFILE, "not_found");
        return Err(profile_not_found());
    };
    super::reads(ACTOR_GET_PROFILE, "ok");
    let mut body = json!({"did": actor, "profile": profile});
    // Umbrae v0.10.6: the status, while it shows to the viewer.
    if let Some(st) = status {
        body["status"] = st;
    }
    Ok(super::routes::private_vary(&body))
}

/// `GET tools.umbrae.actor.getRelationships?actors` (Umbrae v0.10.8): for
/// each of 1 to 25 actors, `{did, blockedBy, blocking}` over hidden blocks
/// only: whether it blocks the caller in its block space, and whether the
/// caller blocks it in the caller's own (false when not held here).
async fn actor_get_relationships(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = service_caller(&s, &headers, peer, ACTOR_GET_RELATIONSHIPS).await?;
    let params = Params::parse(query.as_deref());
    let actors = params.all("actors");
    if actors.is_empty() || actors.len() > MAX_RELATIONSHIPS {
        return Err(XrpcError::invalid(format!("Error: actors must be 1 to {MAX_RELATIONSHIPS} DIDs")));
    }
    for a in &actors {
        did_of(Some(a), "actors")?;
    }
    let rows = super::blocklists::relationships(&s.umbrae.pool, &viewer, &actors).await?;
    super::reads(ACTOR_GET_RELATIONSHIPS, "ok");
    let relationships: Vec<serde_json::Value> = rows.into_iter().map(|(did, blocked_by, blocking)| json!({"did": did, "blockedBy": blocked_by, "blocking": blocking})).collect();
    Ok(super::routes::private_vary(&json!({"relationships": relationships})))
}

/// `GET tools.umbrae.actor.getProfileBlob?actor&cid`: the bytes of a blob
/// the profile names, for a viewer who may see it (`can_view_profile_blob`),
/// or of its status's thumb while the status shows (`can_view_status_blob`),
/// fetched through the space it's held in, CID-checked.
async fn actor_get_profile_blob(State(s): State<UmbraeState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(query): RawQuery) -> Result<Response, XrpcError> {
    let viewer = service_caller(&s, &headers, peer, ACTOR_GET_PROFILE_BLOB).await?;
    let start = std::time::Instant::now();
    let params = Params::parse(query.as_deref());
    let actor = did_of(params.one("actor"), "actor")?;
    let cid = params.required("cid")?.to_string();
    let visible = s.umbrae.profile_record(&viewer, &actor).await?.is_some();
    let found = if visible { s.umbrae.profile_image(&viewer, &actor, &cid).await? } else { None };
    super::routes::floor(start, s.floors.get_posts).await;
    if !visible {
        super::reads(ACTOR_GET_PROFILE_BLOB, "not_found");
        return Err(profile_not_found());
    }
    let Some((space_id, mime)) = found else {
        super::reads(ACTOR_GET_PROFILE_BLOB, "not_found");
        return Err(blob_not_found());
    };
    let _permit = s.blobs.acquire().await.map_err(|_| XrpcError::internal())?;
    match s.umbrae.fetch_blob(space_id, &actor, &cid, "member").await? {
        Ok(bytes) => {
            super::reads(ACTOR_GET_PROFILE_BLOB, "ok");
            Ok(super::blob::blob_response(bytes, mime.as_deref().filter(|m| m.starts_with("image/"))))
        }
        Err(_) => Err(blob_not_found()),
    }
}
