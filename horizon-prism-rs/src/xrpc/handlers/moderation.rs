//! The moderation methods (`tools.cairn.appview.*`): service-to-service
//! calls from a moderation service this Prism names in
//! `moderation.services`. This module serves `getMemberships`.
//!
//! - Authentication comes first ([`authenticate_moderation`]): no token is
//!   `401 AuthRequired`; a caller that is not a configured moderation
//!   service is `401 InvalidToken` before anything is resolved or read.
//! - The query string is read only after that, as raw text, so a malformed
//!   request from an unauthenticated caller is `401`, never `400`.
//! - Rate class: `moderation`, per verified moderation-service DID.
//! - `Cache-Control: private, no-store`.
//!
//! `getMemberships` reads `members` once and the public-indexing mode's
//! in-memory mirror. It enrolls nothing, writes nothing, and calls no
//! resolver or PDS for a DID it is asked about.

use std::collections::HashSet;
use std::net::SocketAddr;

use axum::Json;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::header::CACHE_CONTROL as CACHE_CONTROL_HEADER;
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use axum::response::AppendHeaders;
use serde_json::{Value, json};

use crate::indexing::PublicMode;
use crate::xrpc::AppState;
use crate::xrpc::auth::{Params, authenticate_moderation, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_MEMBERSHIPS: &str = "tools.cairn.appview.getMemberships";

/// The most `dids` one call may ask about.
pub const MAX_DIDS: usize = 100;

/// `Cache-Control` on every answer: it is for one caller, now.
pub const CACHE_CONTROL: &str = "private, no-store";

/// The readiness of every asked DID that has a `members` row, in one
/// statement.
const STATUSES_SQL: &str = "SELECT did, ready_at IS NOT NULL, first_ready_at IS NOT NULL FROM members WHERE did = ANY($1)";

/// The answer, with `Cache-Control`.
pub type ModerationResult = Result<(AppendHeaders<[(HeaderName, HeaderValue); 1]>, Json<Value>), XrpcError>;

/// The scope whose rules this Prism applies in `mode`: `community` while on
/// or switching on; `kryphocron_only` while off, switching off, or holding
/// stored state that did not validate.
#[must_use]
pub fn public_scope(mode: PublicMode) -> &'static str {
    match mode {
        PublicMode::On | PublicMode::Filling => "community",
        PublicMode::Draining | PublicMode::Off | PublicMode::Held => "kryphocron_only",
    }
}

/// A `members` row's status: `member` when ready, `reindexing` when it was
/// ready once, `indexing` before its first indexing finishes.
#[must_use]
pub fn status(ready: bool, first_ready: bool) -> &'static str {
    match (ready, first_ready) {
        (true, _) => "member",
        (false, true) => "reindexing",
        (false, false) => "indexing",
    }
}

/// The DIDs asked, each once, in the order first asked.
///
/// # Errors
///
/// `400 InvalidRequest` for more than [`MAX_DIDS`] or a malformed DID.
pub fn asked(params: &Params) -> Result<Vec<String>, XrpcError> {
    let all = params.all("dids");
    if all.len() > MAX_DIDS {
        return Err(XrpcError::invalid(format!("Error: dids must not have more than {MAX_DIDS} elements")));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for did in all {
        if !proto_blue::syntax::Did::is_valid(&did) {
            return Err(XrpcError::invalid("Error: dids must be DIDs"));
        }
        if seen.insert(did.clone()) {
            out.push(did);
        }
    }
    Ok(out)
}

/// `GET /xrpc/tools.cairn.appview.getMemberships?dids=…`.
pub async fn get_memberships(State(s): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(raw): RawQuery) -> ModerationResult {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate_moderation(&s, authorization, GET_MEMBERSHIPS).await?;
    let ip = request_ip(&s, &headers, peer);
    s.limits.charge(GET_MEMBERSHIPS, Family::Moderation, Some(&caller.did), ip)?;
    let dids = asked(&Params::parse(raw.as_deref()))?;
    let scope = public_scope(s.hydrator.scope().public_mode());
    let rows: Vec<(String, bool, bool)> = if dids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as(STATUSES_SQL).bind(&dids).fetch_all(s.hydrator.pool()).await?
    };
    let memberships: Vec<Value> = dids
        .iter()
        .map(|did| {
            let status = rows.iter().find(|(d, _, _)| d == did).map_or("notMember", |(_, ready, first)| status(*ready, *first));
            json!({ "did": did, "status": status })
        })
        .collect();
    Ok((
        AppendHeaders([(CACHE_CONTROL_HEADER, HeaderValue::from_static(CACHE_CONTROL))]),
        Json(json!({ "publicScope": scope, "memberships": memberships })),
    ))
}

#[cfg(test)]
mod tests;
