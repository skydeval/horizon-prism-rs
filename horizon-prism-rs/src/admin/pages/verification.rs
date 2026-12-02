//! Verification (`/admin/modules/verification`): the switch
//! `verification.enabled` at the top and, while it is on, cairn's verifier
//! and how many accounts are verified; then the badges, edited by the
//! designer (badge design v1 §5), and the trusted verifiers.
//!
//! - The designer is the page's own script over the badges' box: a list
//!   in order with up and down, an editor, a dark-theme fold, and a live
//!   preview drawn as inline SVG from [`designs::SHAPES`]. Saving is the
//!   normal settings save; without the script the box takes the JSON.
//! - An image is uploaded on its own (`POST …/badge-image`, the file as
//!   the body, the CSRF token in `X-Prism-Csrf`) and answered with its URL
//!   for the badge being edited.

use std::net::SocketAddr;

use askama::Template;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::json;

use super::{Nav, css, render};
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::admin::{AdminState, BADGES_JS_HREF, BADGES_JS_SRI};
use crate::verification::{designs, images};

/// The badges' setting.
pub const BADGES_KEY: &str = "verification.badges";
/// The header an upload carries its CSRF token in.
pub const CSRF_HEADER: &str = "x-prism-csrf";

#[derive(Template)]
#[template(path = "verification.html")]
struct VerificationPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// The switch, the badges and the trusted verifiers.
    settings: SettingsBlock,
    /// The shapes' paths as the designer draws them, JSON.
    shapes: String,
    js: &'static str,
    sri: &'static str,
}

/// The switch's facts: off, or cairn's verifier with its last read and how
/// many accounts are verified.
async fn verification_words(state: &AdminState) -> String {
    if !state.settings.live.load().verification_enabled {
        return "Verification is off: profile views carry no badges, and no verification records are indexed or read.".to_string();
    }
    let Some(v) = state.health.verification.as_ref() else {
        return "Verification is on.".to_string();
    };
    let cairn = match v.copy().await {
        None => "cairn's trusted verifier: none read (no label service, or not read yet).".to_string(),
        Some(k) => {
            let who = match &k.verifier {
                Some(did) => super::accounts(state, std::slice::from_ref(did))
                    .await
                    .ok()
                    .and_then(|m| m.into_iter().next())
                    .filter(|m| !m.handle.is_empty())
                    .map_or_else(|| crate::admin::people::shown(did, None), |m| format!("{} · {}", m.handle, m.did)),
                None => "none".to_string(),
            };
            let read = k.checked_at.map_or_else(|| "never".to_string(), |t| format!("{} ({})", super::when(t), k.outcome));
            format!("cairn's trusted verifier (own, its stock records verified): {who}, last read {read}.")
        }
    };
    let count = v.state.verified_accounts().await.map_or_else(|_| "unknown".to_string(), |n| n.to_string());
    format!("{cairn} Verified accounts: {count}.")
}

/// `GET /admin/modules/verification`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::Verification), &state.settings.networks());
    let mut settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let verification = verification_words(&state).await;
    for section in settings.everyday.iter_mut().filter(|s| s.fields.iter().any(|f| f.key == "verification.enabled")) {
        section.help = format!("{} {verification}", section.help);
    }
    // The badges as the designer edits them: one-line ones designed, their
    // fetched icons in place; a refused save's text is kept as typed.
    let saved = state.settings.live.load().verification_badges.clone();
    let imports = state.health.verification.as_ref().map(|v| v.state.imports()).unwrap_or_default();
    for section in settings.everyday.iter_mut().filter(|s| s.fields.iter().any(|f| f.key == BADGES_KEY)) {
        for f in section.fields.iter_mut().filter(|f| f.key == BADGES_KEY && !f.invalid) {
            f.value = serde_json::to_string_pretty(&designs::editable(&saved, &imports)).unwrap_or_default();
        }
        let failed = designs::failed_imports(&saved, &imports);
        if !failed.is_empty() {
            let each: Vec<String> = failed.iter().map(|(id, icon, why)| format!("{id}'s icon {icon} could not be fetched ({why}), so it shows as a check")).collect();
            section.warning = Some(format!("{}. Upload the image in the editor to use it.", each.join("; ")));
        }
    }
    render(
        StatusCode::OK,
        &VerificationPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Verification)),
            title: PageId::Verification.page().name.to_string(),
            settings,
            shapes: designs::shapes_json().to_string(),
            js: BADGES_JS_HREF.as_str(),
            sri: BADGES_JS_SRI.as_str(),
        },
    )
}

fn answer(status: StatusCode, body: serde_json::Value) -> Response {
    (status, axum::Json(body)).into_response()
}

/// `POST /admin/modules/verification/badge-image`: the body (PNG, WebP or
/// SVG, at most 1 MiB) stored as a badge image; answered with
/// `{url}`, or `{error}` in words. The image is kept once a saved badge
/// uses it.
pub async fn upload(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Response {
    let csrf = headers.get(CSRF_HEADER).and_then(|v| v.to_str().ok());
    if let Err(response) = require(&state, &headers, peer, Need::Change, csrf).await {
        return response;
    }
    let png = match images::to_png(&body) {
        Ok(p) => p,
        Err(error) => return answer(StatusCode::BAD_REQUEST, json!({ "error": error })),
    };
    match images::store(&state.pool, &png).await {
        Ok(hash) => answer(StatusCode::OK, json!({ "url": images::url_of(&state.public_hostname, &hash), "path": format!("/badges/{hash}.png") })),
        Err(e) => super::internal_error(&state, &e),
    }
}
