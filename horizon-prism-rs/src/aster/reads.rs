//! `app.nearhorizon.aster.getPostThread`, `.getProfile` and
//! `.getAuthorFeed`: a thread, a profile and an account's posts, as a
//! signed-out reader of this AppView would see them if no account had
//! blocked any other. Admission, the gate, the labelers and the counting
//! (never a log) are the module above's.
//!
//! - `getPostThread` takes `getPostThread`'s `uri` (DID form), `depth` and
//!   `parentHeight`, and answers as Thread Lens's `getThread` does with
//!   every author `Clear`: a post the ordinary view gave as blocked, for a
//!   block between any two accounts, goes through the ladder and is shown,
//!   and the walks go on past it, up the parents and down the replies. A
//!   quote sent as blocked is read again ([`super::unblock`]). A post the
//!   moderation gate refuses is a `not-found` gap, or left out among the
//!   replies, as in the ordinary view; threadgates and hidden replies stay.
//! - `getProfile` and `getAuthorFeed` take `actor` (a DID or a handle) and
//!   answer as `app.bsky.actor.getProfile` and `app.bsky.feed.getAuthorFeed`
//!   do for a signed-out caller: no viewer state, never `BlockedActor` or
//!   `BlockedByActor`, and a reply's parent or root or a quote sent as
//!   blocked read again. `getAuthorFeed` also takes `limit`, `cursor`,
//!   `filter` (the replies, media and video tabs) and `includePins`.
//! - `getFollowers` and `getFollows` take `actor`, `limit` and `cursor`
//!   and answer as `app.bsky.graph.getFollowers` and `getFollows` do for a
//!   signed-out caller: no viewer state, no account left out for a block.
//!   The follows of an account not stored here are its PDS's listing.
//! - `getPrivateAuthorFeed` is the one read made as the caller: the
//!   account's kryphocron posts as `app.nearhorizon.private.getAuthorFeed`
//!   answers the caller (a ready member), with every block between any two
//!   accounts set aside, either way and by list. The audiences apply as for
//!   the caller; so do the mutes, the moderation gate, the takedowns and the
//!   kryphocron moderation labels. Its input is that method's parameters as
//!   JSON (`actor`, a DID or a handle).

use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use serde::Deserialize;
use serde_json::Value;

use super::{
    Admitted, AsterState, GET_AUTHOR_FEED, GET_FOLLOWERS, GET_FOLLOWS, GET_POST_THREAD, GET_PRIVATE_AUTHOR_FEED, GET_PROFILE, Outcome, admit, count,
    labeler_scope, post_uri, refuse_uri, unblock,
};
use crate::private_tier::handlers::{AuthorPage, feed_limit_of, unblocked_author_feed};
use crate::appview_clients::accept_labelers::{LabelerScope, with_labelers};
use crate::hydration::feed::clamp_limit;
use crate::hydration::lens::{LensNode, aster_thread};
use crate::hydration::{HydrationError, PublicEmit, ViewError, Viewer};
use crate::moderation::Gate;
use crate::threadlens::Gap;
use crate::threadlens::handlers::{DEFAULT_DEPTH, DEFAULT_PARENT_HEIGHT, MAX_DEPTH, content_labelers};
use crate::threadlens::thread::{Request, get_thread};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::handlers::feed::FILTERS;
use crate::xrpc::handlers::respond;
use crate::xrpc::pools::Requester;

type Answer = Result<(HeaderMap, Json<PublicEmit<Value>>), XrpcError>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ThreadInput {
    uri: String,
    depth: Option<u32>,
    parent_height: Option<u32>,
}

#[derive(Deserialize)]
struct ActorInput {
    actor: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FeedInput {
    actor: String,
    limit: Option<u32>,
    cursor: Option<String>,
    filter: Option<String>,
    include_pins: Option<bool>,
}

/// The outcome of a profile or feed error: the moderation gate's refusals
/// are `withheld`; an account nobody has, or a deleted one, `not-found`.
fn refused(e: &ViewError, req: &Requester) -> Outcome {
    if matches!(e.error, "AccountTakedown" | "AccountDeactivated") {
        Outcome::Withheld
    } else if req.exhausted().is_some() {
        Outcome::UpstreamUnavailable
    } else {
        Outcome::NotFound
    }
}

/// The DID `given` names, resolved as `getProfile` resolves it. Input that
/// is neither a DID nor a handle is `400`; one that names nobody is
/// answered as `getProfile` answers it.
async fn actor_did(s: &AsterState, a: &Admitted, method: &'static str, given: &str) -> Result<String, XrpcError> {
    let actor = given.trim().trim_start_matches('@');
    let valid = if actor.starts_with("did:") { proto_blue::syntax::Did::is_valid(actor) } else { proto_blue::syntax::Handle::is_valid(&actor.to_ascii_lowercase()) };
    let outcome = if valid {
        if let Some(did) = s.app.hydrator.resolve_actor(&a.req, actor).await? {
            return Ok(did);
        }
        if a.req.exhausted().is_some() { Outcome::UpstreamUnavailable } else { Outcome::NotFound }
    } else {
        Outcome::Invalid
    };
    count(method, outcome, a.granted_by);
    if outcome == Outcome::Invalid {
        return Err(XrpcError::invalid("Error: actor must be a valid did or a handle"));
    }
    Err(respond(&a.req, Ok(Err(ViewError::new("InvalidRequest", "Profile not found")))).err().unwrap_or_else(XrpcError::internal))
}

/// Count a profile or feed answer, then send it.
fn account_answer(a: &Admitted, method: &'static str, result: Result<PublicEmit<Value>, ViewError>, scope: Option<Arc<LabelerScope>>) -> Answer {
    let outcome = match &result {
        Ok(_) => Outcome::Shown,
        Err(e) => refused(e, &a.req),
    };
    count(method, outcome, a.granted_by);
    let body = respond(&a.req, Ok(result))?;
    Ok((content_labelers(scope.as_deref()), body))
}

pub async fn get_post_thread(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Answer {
    let a = admit(&s, &headers, peer, GET_POST_THREAD).await?;
    let input = serde_json::from_slice::<ThreadInput>(&bytes).ok();
    let uri = input.as_ref().map_or("", |i| i.uri.as_str());
    if !post_uri(uri) {
        return Err(refuse_uri(&a, GET_POST_THREAD));
    }
    let depth = input.as_ref().and_then(|i| i.depth).unwrap_or(DEFAULT_DEPTH);
    let parent_height = input.as_ref().and_then(|i| i.parent_height).unwrap_or(DEFAULT_PARENT_HEIGHT);
    if depth > MAX_DEPTH || parent_height > MAX_DEPTH {
        count(GET_POST_THREAD, Outcome::Invalid, a.granted_by);
        return Err(XrpcError::invalid("Error: depth and parentHeight must be 0-1000"));
    }
    let scope = labeler_scope(&s, &headers);
    // The moderation gate, for the anchor; the assembly applies it to
    // every other node.
    let gates = s.app.hydrator.gate_many(&a.req, &[uri.to_string()]).await?;
    let (nodes, outcome) = if gates.get(uri).copied().unwrap_or(Gate::Visible) == Gate::Visible {
        let viewer = Viewer::anonymous();
        let request = Request { viewer: &viewer, req: &a.req, anchor: uri, depth, parent_height };
        let nodes = with_labelers(scope.clone(), async {
            let mut thread = get_thread(&s.ladder, &s.thread, &s.cursor_key, request, None).await?;
            unblock::nodes(&s.ladder, &a.req, &mut thread.nodes).await?;
            Ok::<_, HydrationError>(thread.nodes)
        })
        .await?;
        let outcome = match nodes.iter().find(|n| n.uri() == uri) {
            Some(LensNode::Post { .. }) => Outcome::Shown,
            Some(LensNode::Gap { gap, .. }) => Outcome::of_gap(*gap),
            None => Outcome::NotFound,
        };
        (nodes, outcome)
    } else {
        (vec![LensNode::gap(uri, None, Gap::NotFound)], Outcome::Withheld)
    };
    count(GET_POST_THREAD, outcome, a.granted_by);
    Ok((content_labelers(scope.as_deref()), Json(aster_thread(uri, &nodes))))
}

pub async fn get_profile(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Answer {
    let a = admit(&s, &headers, peer, GET_PROFILE).await?;
    let given = serde_json::from_slice::<ActorInput>(&bytes).map(|i| i.actor).ok();
    let did = actor_did(&s, &a, GET_PROFILE, given.as_deref().unwrap_or_default()).await?;
    let scope = labeler_scope(&s, &headers);
    let result = with_labelers(scope.clone(), s.app.hydrator.get_profile(&Viewer::anonymous(), &a.req, &did)).await?;
    account_answer(&a, GET_PROFILE, result, scope)
}

pub async fn get_author_feed(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Answer {
    let a = admit(&s, &headers, peer, GET_AUTHOR_FEED).await?;
    let input = serde_json::from_slice::<FeedInput>(&bytes).ok();
    let given = input.as_ref().map_or("", |i| i.actor.as_str());
    let filter = input.as_ref().and_then(|i| i.filter.as_deref()).unwrap_or("posts_with_replies");
    if !FILTERS.contains(&filter) {
        count(GET_AUTHOR_FEED, Outcome::Invalid, a.granted_by);
        return Err(XrpcError::invalid(format!("Error: filter must be one of {}", FILTERS.join(", "))));
    }
    let did = actor_did(&s, &a, GET_AUTHOR_FEED, given).await?;
    let limit = clamp_limit(input.as_ref().and_then(|i| i.limit));
    let cursor = input.as_ref().and_then(|i| i.cursor.as_deref());
    let pins = input.as_ref().and_then(|i| i.include_pins).unwrap_or(false);
    let scope = labeler_scope(&s, &headers);
    let result = with_labelers(scope.clone(), async {
        // Every post the page shows as blocked (a reply's parent or root, a
        // quote), read again.
        match s.app.hydrator.get_author_feed(&Viewer::anonymous(), &a.req, &did, limit, cursor, filter, pins).await? {
            Ok(page) => Ok::<_, HydrationError>(Ok(unblock::body(&s.ladder, &a.req, page).await?)),
            Err(e) => Ok(Err(e)),
        }
    })
    .await?;
    account_answer(&a, GET_AUTHOR_FEED, result, scope)
}

#[derive(Deserialize)]
struct PrivateFeedInput {
    actor: String,
    limit: Option<u32>,
    cursor: Option<String>,
    filter: Option<String>,
}

/// `getPrivateAuthorFeed`: the account's kryphocron posts as
/// `app.nearhorizon.private.getAuthorFeed` answers the caller, with every
/// block between any two accounts set aside
/// ([`crate::private_tier::handlers::unblocked_author_feed`]).
pub async fn get_private_author_feed(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Result<Response, XrpcError> {
    let a = admit(&s, &headers, peer, GET_PRIVATE_AUTHOR_FEED).await?;
    let Some(private) = &s.private else {
        return Err(XrpcError::new(StatusCode::NOT_IMPLEMENTED, "MethodNotImplemented", "Method Not Implemented"));
    };
    let input = serde_json::from_slice::<PrivateFeedInput>(&bytes).ok();
    let given = input.as_ref().map_or("", |i| i.actor.as_str());
    let limit = match feed_limit_of(input.as_ref().and_then(|i| i.limit)) {
        Ok(l) => l,
        Err(e) => {
            count(GET_PRIVATE_AUTHOR_FEED, Outcome::Invalid, a.granted_by);
            return Err(e);
        }
    };
    let did = actor_did(&s, &a, GET_PRIVATE_AUTHOR_FEED, given).await?;
    let page = AuthorPage {
        method: GET_PRIVATE_AUTHOR_FEED,
        actor: &did,
        limit,
        filter: input.as_ref().and_then(|i| i.filter.as_deref()),
        cursor: input.as_ref().and_then(|i| i.cursor.as_deref()),
    };
    let result = unblocked_author_feed(private, &a.caller, a.ip, page).await;
    let outcome = match &result {
        Ok(_) => Outcome::Shown,
        Err(e) if e.error == "InvalidRequest" => Outcome::Invalid,
        Err(_) => Outcome::NotFound,
    };
    count(GET_PRIVATE_AUTHOR_FEED, outcome, a.granted_by);
    result
}

#[derive(Deserialize)]
struct GraphInput {
    actor: String,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `getFollowers` and `getFollows`: as `app.bsky.graph.getFollowers` and
/// `getFollows` answer a signed-out caller.
async fn graph(s: &AsterState, headers: &HeaderMap, peer: SocketAddr, bytes: &Bytes, method: &'static str) -> Answer {
    let a = admit(s, headers, peer, method).await?;
    let input = serde_json::from_slice::<GraphInput>(bytes).ok();
    let given = input.as_ref().map_or("", |i| i.actor.as_str());
    let did = actor_did(s, &a, method, given).await?;
    let limit = clamp_limit(input.as_ref().and_then(|i| i.limit));
    let cursor = input.as_ref().and_then(|i| i.cursor.as_deref());
    let scope = labeler_scope(s, headers);
    let viewer = Viewer::anonymous();
    let result = if method == GET_FOLLOWERS {
        with_labelers(scope.clone(), s.app.hydrator.get_followers(&viewer, &a.req, &did, limit, cursor)).await?
    } else {
        with_labelers(scope.clone(), s.app.hydrator.get_follows(&viewer, &a.req, &did, limit, cursor)).await?
    };
    account_answer(&a, method, result, scope)
}

pub async fn get_followers(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Answer {
    graph(&s, &headers, peer, &bytes, GET_FOLLOWERS).await
}

pub async fn get_follows(State(s): State<AsterState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, bytes: Bytes) -> Answer {
    graph(&s, &headers, peer, &bytes, GET_FOLLOWS).await
}
