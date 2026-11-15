//! Aster: `app.nearhorizon.aster.getPost`, served to the moderators only,
//! and its log. The moderators are the accounts listed in
//! `aster.moderators`, or, with a label service set, its holders of the
//! Reveal permission ([`holders`]).
//!
//! - A procedure (POST, JSON `{uri}`), with a service token whose `lxm` is
//!   the method. Authentication only: the caller need not be a member.
//! - The `aster` rate class is charged by the caller's DID before the list
//!   is read. A caller who is not a moderator now is `403 NotPermitted`,
//!   the same for an empty list; nothing is stored for it.
//! - `uri` must be `at://<DID>/app.bsky.feed.post/<rkey>`; anything else is
//!   `400 InvalidRequest`.
//! - The moderation gate applies as everywhere: a post it refuses is the
//!   `not-found` gap.
//! - Otherwise the post is fetched through the Thread Lens ladder for a
//!   signed-out reader: no viewer state, no block lookup of any kind, and
//!   every source asked without a user identity. The request's
//!   `atproto-accept-labelers` applies as on Thread Lens.
//! - Every answer to a listed caller is logged ([`audit`]) before it is
//!   sent; when the log cannot be written the answer is `503` with no
//!   content.

pub mod audit;
pub mod holders;

#[cfg(test)]
mod tests;

use std::net::SocketAddr;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::Value;

use self::audit::{Outcome, View};
use crate::admin::settings::LiveSettings;
use crate::appview_clients::accept_labelers::{AcceptLabelers, LabelerScope, with_labelers};
use crate::db::locks::uri_author;
use crate::hydration::lens::{LensNode, aster_node};
use crate::hydration::{PublicEmit, Viewer};
use crate::moderation::Gate;
use crate::threadlens::{Gap, Ladder, Mode, Resolved};
use crate::xrpc::AppState;
use crate::xrpc::auth::{authenticate, request_handle, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_POST: &str = "app.nearhorizon.aster.getPost";
/// Calls refused before anything is read, by reason.
pub const METRIC_REFUSED: &str = "aster_refused_total";
/// The collection a URI must name.
const POST_COLLECTION: &str = "app.bsky.feed.post";

/// Handler state.
#[derive(Clone)]
pub struct AsterState {
    pub app: AppState,
    /// The same ladder Thread Lens is given.
    pub ladder: Ladder,
    /// `aster.moderators`, read on every call.
    pub live: LiveSettings,
}

/// The aster route, merged into the app by `serve`.
pub fn router(state: AsterState) -> Router {
    Router::new().route(&crate::admin::usage::path("aster", GET_POST), post(get_post)).with_state(state)
}

#[derive(Deserialize)]
struct Input {
    uri: String,
}

/// Whether `u` is exactly `at://<DID>/app.bsky.feed.post/<rkey>`.
fn post_uri(u: &str) -> bool {
    let Some(rest) = u.strip_prefix("at://") else {
        return false;
    };
    let mut parts = rest.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(did), Some(collection), Some(rkey), None) => {
            proto_blue::syntax::Did::is_valid(did) && collection == POST_COLLECTION && proto_blue::syntax::RecordKey::is_valid(rkey)
        }
        _ => false,
    }
}

/// The post URIs a post view embeds: its quote, the record of a record
/// with media, and the same within each embedded record, all the way down.
#[must_use]
pub fn embedded_uris(view: &Value) -> Vec<String> {
    fn embed(e: &Value, out: &mut Vec<String>) {
        match e.get("$type").and_then(Value::as_str) {
            Some("app.bsky.embed.record#view") => record(e.get("record"), out),
            Some("app.bsky.embed.recordWithMedia#view") => record(e.pointer("/record/record"), out),
            _ => {}
        }
    }
    fn record(r: Option<&Value>, out: &mut Vec<String>) {
        let Some(r) = r else {
            return;
        };
        if let Some(uri) = r.get("uri").and_then(Value::as_str)
            && uri.starts_with("at://")
            && uri.contains(&format!("/{POST_COLLECTION}/"))
            && !out.iter().any(|u| u == uri)
        {
            out.push(uri.to_string());
        }
        for e in r.get("embeds").and_then(Value::as_array).into_iter().flatten() {
            embed(e, out);
        }
    }
    let mut out = Vec::new();
    if let Some(e) = view.get("embed") {
        embed(e, &mut out);
    }
    out
}

/// The answer to a listed caller whose call could not be logged.
fn unlogged() -> XrpcError {
    XrpcError::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", "Temporarily unavailable; try again")
}

/// Log `view`; `503` with no content when it cannot be.
async fn log(s: &AsterState, view: &View<'_>, granted_by: Option<i64>) -> Result<(), XrpcError> {
    audit::record_as(s.app.hydrator.pool(), view, "post", granted_by).await.map_err(|_| unlogged())
}

pub async fn get_post(
    State(s): State<AsterState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<(HeaderMap, Json<PublicEmit<Value>>), XrpcError> {
    // 1. Authentication only; a taken-down caller is refused there.
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(&s.app, authorization, GET_POST).await?;
    // 2. The rate class, by the caller's DID.
    let ip = request_ip(&s.app, &headers, peer);
    s.app.limits.charge(GET_POST, Family::Aster, Some(&caller.did), ip)?;
    let req = request_handle(None, ip);
    // 3. The moderators now: the label service's holders, else the live list.
    let Some(granted_by) = s.app.membership.aster_holders.granted_by(&caller.did, &s.live.load().aster_moderators) else {
        metrics::counter!(METRIC_REFUSED, "reason" => "not_moderator").increment(1);
        return Err(XrpcError::new(StatusCode::FORBIDDEN, "NotPermitted", "This account may not use this method"));
    };
    let viewer = caller.did.as_str();
    // 4. The URI.
    let uri = serde_json::from_slice::<Input>(&bytes).map(|i| i.uri).ok();
    let given = uri.as_deref().unwrap_or_default();
    if !post_uri(given) {
        // A hidden post's URI never lands in the log: it would sit outside
        // the private tier and on the Reveal page.
        let hidden = umbrae_core::uri::is_space_uri(given);
        let (subject_uri, author) = if hidden { ("hidden", None) } else { (given, uri_author(given).filter(|d| proto_blue::syntax::Did::is_valid(d))) };
        log(&s, &View { viewer, subject_uri, author, outcome: Outcome::Invalid, subject_cid: None, embedded: &[] }, granted_by).await?;
        return Err(XrpcError::invalid("Error: uri must be an app.bsky.feed.post at-uri"));
    }
    let uri = given;
    let author = uri_author(uri);
    let scope = AcceptLabelers::from_headers(&headers).map(|accept| LabelerScope::new(accept, s.ladder.hydrator().labeler_did(), &s.app.membership.kryphocron_services));
    // 5. The moderation gate.
    let gates = s.app.hydrator.gate_many(&req, &[uri.to_string()]).await?;
    let (node, outcome, cid, embedded) = if gates.get(uri).copied().unwrap_or(Gate::Visible) == Gate::Visible {
        // 6. The ladder, for a signed-out reader.
        let resolved = with_labelers(scope.clone(), s.ladder.resolve(&Viewer::anonymous(), &req, uri, Mode::Full)).await?;
        match resolved {
            Resolved::Post(view, _) | Resolved::RecordPost(view) => {
                let cid = view.get("cid").and_then(Value::as_str).map(str::to_string);
                let embedded = embedded_uris(&view);
                (LensNode::post(view), Outcome::Shown, cid, embedded)
            }
            Resolved::Gap(gap) => {
                let outcome = Outcome::of_gap(gap);
                let gap = match outcome {
                    Outcome::Deleted => Gap::Deleted,
                    Outcome::UpstreamUnavailable => Gap::UpstreamUnavailable,
                    Outcome::ContentStripped => Gap::ContentStripped,
                    _ => Gap::NotFound,
                };
                (LensNode::gap(uri, None, gap), outcome, None, Vec::new())
            }
        }
    } else {
        (LensNode::gap(uri, None, Gap::NotFound), Outcome::Withheld, None, Vec::new())
    };
    // 7. The log, before anything is sent.
    log(&s, &View { viewer, subject_uri: uri, author, outcome, subject_cid: cid.as_deref(), embedded: &embedded }, granted_by).await?;
    // 8. The node.
    Ok((crate::threadlens::handlers::content_labelers(scope.as_deref()), Json(aster_node(&node))))
}
