//! Requests from blocked addresses.
//!
//! - `address_block` sits inside CORS and the usage count, outside the
//!   global limit: a browser gets a readable 403. It covers everything
//!   Prism serves but the health path.
//! - A typed range with **connections** on refuses at once: XRPC answers
//!   403 `Blocked`, pages a plain 403 page.
//! - A range from an account ban refuses a request without
//!   `Authorization` at once, and marks one with it ([`MarkedFrom`]).
//!   Inside the global limit, after the request is charged, the token is
//!   verified ([`check_marked`]): a caller that verifies is listed as a
//!   possible returning account ("blocked"); either way the request is
//!   refused, and no handler runs. A forged token lists nobody.

use std::net::IpAddr;

use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use base64::Engine as _;

use super::{HostBans, Refused};

/// The banned account whose address entry a request with a token came
/// from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkedFrom(pub String);

/// The refusal, by path: XRPC's error, else a plain page.
#[must_use]
pub fn refusal(path: &str) -> Response {
    if path.starts_with("/xrpc/") {
        crate::xrpc::errors::XrpcError::new(StatusCode::FORBIDDEN, "Blocked", "Requests from this address are blocked here.").into_response()
    } else {
        (
            StatusCode::FORBIDDEN,
            Html("<!doctype html><html><head><meta charset=\"utf-8\"><title>Blocked</title></head><body><h1>Blocked</h1><p>Requests from this address are blocked here.</p></body></html>"),
        )
            .into_response()
    }
}

/// What the address check decides for one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Refuse,
    /// From an account ban's address, with a token: checked inside the
    /// global limit.
    Mark(String),
}

/// Decide for a request from `ip`, with or without a token.
#[must_use]
pub fn verdict(bans: &HostBans, ip: IpAddr, has_token: bool) -> Verdict {
    let set = bans.load();
    if !set.any_connections() {
        return Verdict::Pass;
    }
    if set.connection_address(ip) {
        return Verdict::Refuse;
    }
    match set.from_ban_address(ip) {
        Some(_) if !has_token => Verdict::Refuse,
        Some(banned) => Verdict::Mark(banned.to_string()),
        None => Verdict::Pass,
    }
}

/// The `aud` fragment of a token's unverified payload, if any: a marked
/// request is verified accepting whatever fragment it names.
#[must_use]
pub fn token_fragment(authorization: &str) -> Option<String> {
    let token = authorization.strip_prefix("Bearer ").unwrap_or(authorization).trim();
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let v: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    v.get("aud")?.as_str()?.split_once('#').map(|(_, f)| f.to_string())
}

/// A marked request inside the global limit: its token verified for the
/// method of its path; a caller that verifies is listed as a possible
/// returning account. Always the refusal.
pub async fn check_marked(state: &crate::xrpc::AppState, bans: &HostBans, marked: &MarkedFrom, headers: &HeaderMap, path: &str) -> Response {
    bans.refused(Refused::Inbound);
    let authorization = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    let method = path.strip_prefix("/xrpc/").unwrap_or(path);
    if let Some(a) = authorization {
        let fragments: Vec<String> = token_fragment(a).into_iter().collect();
        if let Ok(caller) = state.auth.verify_for(Some(a), method, &fragments).await
            && let Err(error) = super::addresses::flag_blocked(state.hydrator.pool(), &caller.did, &marked.0).await
        {
            tracing::warn!(event = "returning_account_flag_failed", %error, "listing a possible returning account failed");
        }
    }
    refusal(path)
}
