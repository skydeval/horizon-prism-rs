//! Verification (`/admin/modules/verification`): the trusted verifiers and
//! the badges, with the switch `verification.enabled` at the top and, while
//! it is on, cairn's verifier and how many accounts are verified.

use std::net::SocketAddr;

use askama::Template;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use super::{Nav, css, render};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::view::{self, Place, SettingsBlock};

#[derive(Template)]
#[template(path = "verification.html")]
struct VerificationPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// The trusted verifiers and the badges.
    settings: SettingsBlock,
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
                Some(did) => super::aster::moderators(&state.pool, std::slice::from_ref(did))
                    .await
                    .ok()
                    .and_then(|m| m.into_iter().next())
                    .map_or_else(|| did.clone(), |m| if m.handle.is_empty() { m.did } else { format!("{} ({})", m.handle, m.did) }),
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
    render(StatusCode::OK, &VerificationPage { css: css(), nav: Some(Nav::page(&op, PageId::Verification)), title: PageId::Verification.page().name.to_string(), settings })
}
