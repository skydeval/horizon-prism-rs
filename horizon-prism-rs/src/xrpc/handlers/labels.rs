//! `com.atproto.label.queryLabels` and `app.bsky.labeler.getServices`
//! (public).

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, RawQuery, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};

use super::{XrpcResult, respond};
use crate::hydration::labels::DEFAULT_LIMIT;
use crate::xrpc::AppState;
use crate::aggregations::enroll::Enrollment;
use crate::xrpc::auth::{Access, Params, member_state, prepare};

pub const QUERY_LABELS: &str = "com.atproto.label.queryLabels";
pub const GET_SERVICES: &str = "app.bsky.labeler.getServices";
/// The path of a kryphocron moderation service's images.
pub const LABELER_IMAGE: &str = "/img/labeler/{did}/{cid}";
/// `labeler_image_requests_total{outcome}`: `served`, `not_found`.
pub const METRIC_LABELER_IMAGES: &str = "labeler_image_requests_total";

/// `detailed` is a real boolean: only `true` asks for the detailed view.
///
/// A kryphocron moderation service's view is served to a ready member only.
/// Whether the caller is one is read for every request with a viewer that
/// asks for a valid DID within the cap, whatever it asks for, so the work
/// done does not tell which DIDs are such services.
pub async fn get_services(
    State(s): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(q): RawQuery,
) -> XrpcResult {
    let req = prepare(&s, &headers, peer, GET_SERVICES, Access::Opt, false).await?;
    let p = Params::parse(q.as_deref());
    let dids = p.all("dids");
    let asks = dids.len() <= s.hydrator.labelers_max_dids() && dids.iter().any(|d| proto_blue::syntax::Did::is_valid(d));
    let admitted = match req.viewer.did.as_deref() {
        Some(viewer) if asks => matches!(member_state(&s, viewer).await?, Enrollment::Member { ready: true, .. }),
        _ => false,
    };
    let twins = if admitted { s.membership.profiles.twins() } else { Vec::new() };
    respond(&req.req, s.hydrator.get_labeler_services(&req.viewer, &req.req, &dids, p.bool("detailed"), &twins).await)
}

pub async fn query_labels(
    State(s): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(q): RawQuery,
) -> XrpcResult {
    let req = prepare(&s, &headers, peer, QUERY_LABELS, Access::Opt, false).await?;
    let p = Params::parse(q.as_deref());
    let limit = p.u32("limit")?.unwrap_or(DEFAULT_LIMIT);
    respond(
        &req.req,
        s.hydrator.query_labels(&p.all("uriPatterns"), &p.all("sources"), limit, p.one("cursor")).await,
    )
}

/// The DIDs whose image request ran the gate (tests).
#[cfg(any(test, feature = "testing"))]
pub(crate) static GATED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

fn image_not_found() -> Response {
    metrics::counter!(METRIC_LABELER_IMAGES, "outcome" => "not_found").increment(1);
    StatusCode::NOT_FOUND.into_response()
}

/// `GET /img/labeler/{did}/{cid}`: a kryphocron moderation service's
/// current avatar or banner, as Prism holds it, with no auth. The held
/// images are looked up first: a miss is the same `404` at once for every
/// DID, configured or not; only a hit runs the moderation gate, and a
/// hidden service is the same `404`.
pub async fn labeler_image(
    State(s): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path((did, cid)): Path<(String, String)>,
) -> Response {
    let ip = crate::xrpc::auth::request_ip(&s, &headers, peer);
    if let Err(limited) = s.limits.charge("img.labeler", crate::xrpc::rate_limit::Family::Read, None, ip) {
        return crate::xrpc::errors::XrpcError::from(limited).into_response();
    }
    let Some((mime, bytes)) = s.membership.profiles.image(&did, &cid) else {
        return image_not_found();
    };
    #[cfg(any(test, feature = "testing"))]
    GATED.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(did.clone());
    let req = crate::xrpc::auth::request_handle(None, ip);
    let subjects = [did.clone(), format!("at://{did}/app.bsky.labeler.service/self")];
    match s.hydrator.gate_many(&req, &subjects).await {
        Ok(gates) if !gates.values().any(|g| g.is_hidden()) => {}
        _ => return image_not_found(),
    }
    metrics::counter!(METRIC_LABELER_IMAGES, "outcome" => "served").increment(1);
    let mut response = bytes.to_vec().into_response();
    let h = response.headers_mut();
    h.insert(CONTENT_TYPE, HeaderValue::from_str(&mime).unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")));
    h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; sandbox"));
    h.insert(CACHE_CONTROL, HeaderValue::from_static("private, max-age=86400, immutable"));
    response
}

#[cfg(test)]
#[path = "labels_tests.rs"]
mod tests;
