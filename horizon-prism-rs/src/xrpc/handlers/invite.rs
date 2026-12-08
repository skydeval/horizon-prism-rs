//! `app.nearhorizon.invite.*`: member invites.
//!
//! - `getStatus` (member): the caller's allowance, whether they may invite
//!   and why not, and who invited them. Answers while the switch is off.
//! - `createCode` (member): one invite turned into a code.
//! - `listCodes` (member): the caller's codes, and who used each.
//! - `redeem` (any signed-in account that is not a member): a code makes
//!   the caller a member; the answer is `getMembership`'s.
//!
//! All four are charged to the `private` per-DID bucket and kept in every
//! public-indexing mode. Nothing here says anything of another account's
//! inviter, invitees or moderation state: a member sees only who used their
//! own codes and who invited them. An account deleted since shows as
//! deleted, with no handle or DID. Answers carry `Cache-Control: private,
//! no-store`.

use std::net::SocketAddr;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};

use crate::aggregations::enroll::Enrollment;
use crate::invites::{self, Redeemed, bank, code, lineage};
use crate::xrpc::AppState;
use crate::xrpc::auth::{authenticate, prepare_private_own, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_STATUS: &str = "app.nearhorizon.invite.getStatus";
pub const CREATE_CODE: &str = "app.nearhorizon.invite.createCode";
pub const LIST_CODES: &str = "app.nearhorizon.invite.listCodes";
pub const REDEEM: &str = "app.nearhorizon.invite.redeem";
/// `Cache-Control` on every answer: it is the caller's own.
pub const CACHE_CONTROL: &str = "private, no-store";
/// The most codes `listCodes` answers, newest first.
pub const LIST_MAX: i64 = 200;

fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn respond(v: &Value) -> Response {
    let mut r = Json(v).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL));
    r
}

/// A code's share link on this Prism.
#[must_use]
pub fn share_link(host: &str, c: &str) -> String {
    format!("https://{host}/invite/{}", code::shown(c))
}

/// Another account as a member sees it: handle and DID, or deleted.
fn account(did: &str, handle: Option<&str>, deleted: bool) -> Value {
    if deleted {
        return json!({ "deleted": true });
    }
    match handle.filter(|h| !h.is_empty() && *h != "handle.invalid") {
        Some(h) => json!({ "did": did, "handle": h }),
        None => json!({ "did": did }),
    }
}

/// The stored handle and whether the account is known deleted.
async fn actor(pool: &sqlx::PgPool, did: &str) -> Result<(Option<String>, bool), sqlx::Error> {
    let row: Option<(Option<String>, Option<String>)> =
        sqlx::query_as("SELECT a.handle, a.account_status FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = $1)").bind(did).fetch_optional(pool).await?;
    Ok(row.map_or((None, false), |(h, s)| (h, s.as_deref() == Some("deleted"))))
}

/// `GET getStatus` → `{available, nextAt?, maxUnused, canInvite, reason?,
/// invitedBy?}`.
pub async fn get_status(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&app, &headers, peer, GET_STATUS).await?;
    let pool = app.hydrator.pool();
    let p = app.membership.live.load().invites;
    let Ok(status) = bank::status(pool, &caller.did, &p).await? else {
        return Err(XrpcError::not_enrolled());
    };
    let row = lineage::current_row(&mut *pool.acquire().await?, &caller.did).await?;
    let mut out = json!({
        "available": status.allowance.available,
        "maxUnused": status.allowance.max_unused,
        "canInvite": status.reason.is_none(),
    });
    if let Some(at) = status.allowance.next_at {
        out["nextAt"] = json!(rfc3339(at));
    }
    if let Some(reason) = status.reason {
        out["reason"] = json!(reason);
    }
    if let Some(row) = row {
        let (handle, deleted) = actor(pool, &row.invited_by).await?;
        out["invitedBy"] = account(&row.invited_by, handle.as_deref(), deleted || row.inviter_deleted_at.is_some());
        invites::queue_refresh(pool, std::slice::from_ref(&row.invited_by)).await?;
    }
    Ok(respond(&out))
}

/// `POST createCode` → `{code, link, expiresAt}`.
pub async fn create_code(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&app, &headers, peer, CREATE_CODE).await?;
    let p = app.membership.live.load().invites;
    match bank::create_code(app.hydrator.pool(), &caller.did, &p).await? {
        Ok(made) => Ok(respond(&json!({
            "code": code::shown(&made.code),
            "link": share_link(&app.membership.public_host, &made.code),
            "expiresAt": rfc3339(made.expires_at),
        }))),
        Err(bank::CreateRefusal::InvitesDisabled) => Err(disabled()),
        Err(bank::CreateRefusal::CannotInvite("not_member")) => Err(XrpcError::not_enrolled()),
        Err(bank::CreateRefusal::CannotInvite(reason)) => Err(XrpcError::new(StatusCode::BAD_REQUEST, "CannotInvite", reason)),
        Err(bank::CreateRefusal::NoInvitesLeft) => Err(XrpcError::new(StatusCode::BAD_REQUEST, "NoInvitesLeft", "No invites left")),
    }
}

fn disabled() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "InvitesDisabled", "Invites are off on this AppView")
}

type CodeRow = (String, DateTime<Utc>, DateTime<Utc>, Option<String>, Option<DateTime<Utc>>, bool, bool, Option<String>, Option<String>, bool);

/// `GET listCodes` → `{codes: [{code, link, createdAt, expiresAt, state,
/// usedBy?, usedAt?}]}`, newest first.
pub async fn list_codes(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let caller = prepare_private_own(&app, &headers, peer, LIST_CODES).await?;
    let pool = app.hydrator.pool();
    let rows: Vec<CodeRow> = sqlx::query_as(
        "SELECT c.code, c.created_at, c.expires_at, c.used_by, c.used_at, c.invalidated_at IS NOT NULL, \
                c.credited_at IS NOT NULL OR c.expires_at <= now(), a.handle, a.account_status, mi.account_deleted_at IS NOT NULL \
         FROM invite_codes c LEFT JOIN member_invites mi ON mi.code = c.code \
         LEFT JOIN dids ad ON ad.did = c.used_by LEFT JOIN actors a ON a.id = ad.id \
         WHERE c.owner_did = $1 ORDER BY c.created_at DESC, c.code LIMIT $2",
    )
    .bind(&caller.did)
    .bind(LIST_MAX)
    .fetch_all(pool)
    .await?;
    let mut shown_users = Vec::new();
    let codes: Vec<Value> = rows
        .into_iter()
        .map(|(c, created, expires, used_by, used_at, invalidated, expired, handle, status, deleted)| {
            let state = match (&used_by, invalidated, expired) {
                (Some(_), _, _) => "used",
                (None, true, _) => "invalidated",
                (None, false, true) => "expired",
                (None, false, false) => "unused",
            };
            let mut v = json!({
                "code": code::shown(&c),
                "link": share_link(&app.membership.public_host, &c),
                "createdAt": rfc3339(created),
                "expiresAt": rfc3339(expires),
                "state": state,
            });
            if let Some(by) = &used_by {
                v["usedBy"] = account(by, handle.as_deref(), deleted || status.as_deref() == Some("deleted"));
                shown_users.push(by.clone());
            }
            if let Some(at) = used_at {
                v["usedAt"] = json!(rfc3339(at));
            }
            v
        })
        .collect();
    invites::queue_refresh(pool, &shown_users).await?;
    Ok(respond(&json!({ "codes": codes })))
}

/// `POST redeem {code}` → what `getMembership` answers. Three stages:
/// checks with no lock and no network; the network checks of auto-join;
/// the join under the write guard. Every refusal leaves the code as it was.
pub async fn redeem(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(&app, authorization, REDEEM).await?;
    let ip = request_ip(&app, &headers, peer);
    app.limits.charge(REDEEM, Family::Private, Some(&caller.did), ip)?;
    let input: Value = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("expected a JSON object with code"))?;
    let Some(typed) = input.get("code").and_then(Value::as_str) else {
        return Err(XrpcError::invalid("code is required"));
    };
    let live = app.membership.live.load();
    let pool = app.hydrator.pool();
    let outcome = match invites::precheck(pool, &caller.did, &typed.chars().take(64).collect::<String>(), live.invites.enabled).await? {
        Err(refused) => refused,
        Ok(c) => match &app.enroller {
            Some(enroller) => enroller.redeem(&caller.did, &c).await?,
            // No enroller (tests): the join without the network checks.
            None => join_without_enroller(&app, &caller.did, &c).await?,
        },
    };
    invites::count(outcome);
    let Some(error) = outcome.error() else {
        return Ok(super::membership::answer(&app, &caller.did, &Enrollment::Enrolled).await?.into_response());
    };
    let message = match outcome {
        Redeemed::InvitesDisabled => "Invites are off on this AppView",
        Redeemed::InvalidCode | Redeemed::InviterUnavailable => "That code is not valid here",
        Redeemed::CodeUsed => "That code was used already",
        Redeemed::CodeExpired => "That code has expired",
        Redeemed::Full => "This AppView has no room for more members",
        Redeemed::RateLimitExceeded => "Too many accounts joined in the last hour; try again later",
        Redeemed::NotEligible => "This account cannot join this AppView",
        Redeemed::AlreadyMember => "Already a member of this AppView",
        Redeemed::TryLater | Redeemed::Joined => "Try again in a moment",
    };
    Err(match outcome {
        Redeemed::RateLimitExceeded => {
            XrpcError::new(StatusCode::TOO_MANY_REQUESTS, error, message).with_retry_after(super::membership::ENROLL_CAP_RETRY_AFTER_SECS)
        }
        Redeemed::TryLater => XrpcError::new(StatusCode::BAD_REQUEST, error, message).with_retry_after(10),
        _ => XrpcError::new(StatusCode::BAD_REQUEST, error, message),
    })
}

/// A redeem's join without the network checks, where no enroller runs:
/// only tests build an app without one.
async fn join_without_enroller(app: &AppState, did: &str, code: &str) -> Result<Redeemed, sqlx::Error> {
    let private: std::sync::Arc<dyn crate::private_tier::PrivateTier> = std::sync::Arc::new(crate::private_tier::DisabledPrivateTier);
    let budget = crate::subscriptions::references::Budget { max_references: 25, max_owners: 10 };
    invites::admit_redeemer(app.hydrator.pool(), app.hydrator.scope(), &private, budget, &app.membership.live.load(), did, code).await
}

/// The routes, merged into the app by `serve`.
pub fn router(app: AppState) -> Router {
    Router::new()
        .route(&crate::admin::usage::path("invite", GET_STATUS), get(get_status))
        .route(&crate::admin::usage::path("invite", CREATE_CODE), post(create_code))
        .route(&crate::admin::usage::path("invite", LIST_CODES), get(list_codes))
        .route(&crate::admin::usage::path("invite", REDEEM), post(redeem))
        .with_state(app)
}

#[cfg(test)]
#[path = "invite/tests.rs"]
mod tests;
