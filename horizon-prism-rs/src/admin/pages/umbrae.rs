//! Umbrae (`/admin/private/umbrae`, under Private posts; shown whether or
//! not it is on): whether it runs, its setup steps and their state, the
//! client ID, the labeler service in use and each labeler by local id with
//! its kind, state, counts and the last pull, then the `[umbrae]`
//! settings, the tuning knobs folded. Labeler ids are shown to the
//! operator here only. Counts only: never a hidden post or a member list.

use std::net::SocketAddr;

use askama::Template;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;

use super::{Nav, css, render};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::private_tier::umbrae::NotRunning;
use crate::private_tier::umbrae::health::{Facts, LabelerFacts, UmbraeHealth};

/// One setup step and whether it is done.
pub struct Step {
    pub text: String,
    pub done: bool,
}

#[derive(Template)]
#[template(path = "umbrae.html")]
struct UmbraePage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// Off or running, in words.
    state: String,
    running: bool,
    steps: Vec<Step>,
    client_id: String,
    /// `APP_UMBRAE_CLIENT_KEY_HEX` is set: the client ID is in use.
    client_key: bool,
    /// The labeler service in use, in words.
    service: String,
    labelers: Vec<LabelerFacts>,
    /// The last complete pull, in words.
    pulled: String,
    pull_error: Option<String>,
    counts: String,
    problem: Option<String>,
    /// The `[umbrae]` settings, the tuning knobs folded.
    settings: SettingsBlock,
}

/// The setup steps (§26.8) with their state.
fn steps(f: &Facts) -> Vec<Step> {
    vec![
        Step { text: "Set a label service on the Labels page, or umbrae.labeler_service below, to the cairn whose Umbrae labelers Prism reads.".into(), done: f.labeler_service.is_some() },
        Step { text: "Activate each labeler in cairn's wizard: drafts are not listed.".into(), done: !f.labelers.is_empty() },
        Step { text: "For Umbrae posts, set APP_UMBRAE_STATE_KEY_HEX in .env, and restart.".into(), done: f.hidden },
    ]
}

#[derive(Deserialize, Default)]
pub struct PageQuery {
    problem: Option<String>,
    /// `advanced` opens the fold.
    open: Option<String>,
}

/// `GET /admin/private/umbrae`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<PageQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let (state_words, running, facts) = match &state.health.umbrae {
        None | Some(UmbraeHealth::NotRunning(NotRunning::Off)) => ("Off: [umbrae] enabled is false.".to_string(), false, Facts::default()),
        Some(UmbraeHealth::Running(u)) => match u.facts().await {
            Ok(f) if f.hidden => ("Running.".to_string(), true, f),
            Ok(f) => ("Running: Umbrae labelers only. Umbrae posts need APP_UMBRAE_STATE_KEY_HEX.".to_string(), true, f),
            Err(e) => return super::internal_error(&state, &e),
        },
    };
    let g = &facts.groups;
    let counts = format!("Groups and only-me spaces: {} live, {} due for a delegation, {} failing, {} stale, {} pending.", g.live, g.due, g.failing, g.stale, g.pending);
    let service = facts.labeler_service.clone().map_or_else(|| "None: no Umbrae labelers.".to_string(), |d| format!("Labeler service: {d}"));
    let pulled = match facts.pulled_at {
        None => "Not pulled yet.".to_string(),
        Some(t) if facts.pull_live => format!("Last complete pull: {}.", crate::hydration::ts(t)),
        Some(t) => format!("Last complete pull: {}, older than umbrae.serve_stale_mins: no Umbrae label is shown.", crate::hydration::ts(t)),
    };
    let pull_error = match (&facts.list_error, &facts.pull_error) {
        (Some(l), _) => Some(format!("cairn's labeler list could not be read: {l}")),
        (None, Some(p)) => Some(format!("The last pull failed: {p}")),
        (None, None) => None,
    };
    let sections = view::sections_at(Place::Page(PageId::Umbrae), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(
        StatusCode::OK,
        &UmbraePage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Umbrae)),
            title: PageId::Umbrae.page().name.to_string(),
            state: state_words,
            running,
            steps: steps(&facts),
            client_id: facts.client_id.clone(),
            client_key: facts.client_key,
            service,
            labelers: facts.labelers.clone(),
            pulled,
            pull_error,
            counts,
            problem: q.problem,
            settings,
        },
    )
}
