//! Umbrae (`/admin/private/umbrae`, under Private posts; shown whether or not it is on): whether it runs, its setup steps and
//! their state, the client ID to give cairn, Connect the reader account,
//! and the labelers by index and DID with their status, then the
//! `[umbrae]` settings, the tuning knobs folded. Counts only: never a
//! hidden post or a member list.

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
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
    /// Off, on without its key, or running, in words.
    state: String,
    running: bool,
    steps: Vec<Step>,
    client_id: String,
    reader: String,
    can_connect: bool,
    csrf: String,
    labelers: Vec<LabelerFacts>,
    counts: String,
    problem: Option<String>,
    /// The `[umbrae]` settings, the tuning knobs folded.
    settings: SettingsBlock,
}

/// The setup steps (design §9.1) with their state.
fn steps(f: &Facts) -> Vec<Step> {
    vec![
        Step { text: "Create an account for Prism on a PDS that hosts spaces, and set it as Prism's account below.".into(), done: f.account.is_some() },
        Step { text: "Set APP_UMBRAE_CLIENT_KEY_HEX (a P-256 key) and APP_UMBRAE_STATE_KEY_HEX, and restart.".into(), done: f.client_key },
        Step { text: "Give cairn's operator the account DID and the client ID below.".into(), done: f.account.is_some() && f.client_key },
        Step { text: "Connect the reader account.".into(), done: f.reader_connected },
        Step { text: "Add each labeler with its kind under Private labelers below, and restart.".into(), done: !f.labelers.is_empty() },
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
        Some(UmbraeHealth::NotRunning(NotRunning::NoStateKey)) => ("On, but APP_UMBRAE_STATE_KEY_HEX is not set: nothing of it runs.".to_string(), false, Facts::default()),
        Some(UmbraeHealth::Running(u)) => match u.facts().await {
            Ok(f) => ("Running.".to_string(), true, f),
            Err(e) => return super::internal_error(&state, &e),
        },
    };
    let g = &facts.groups;
    let counts = format!(
        "Groups and only-me spaces: {} live, {} due for a delegation, {} failing, {} stale, {} pending. Labeler groups: {} live, {} due.",
        g.live, g.due, g.failing, g.stale, g.pending, facts.labeler_groups.live, facts.labeler_groups.due
    );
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
            reader: facts.reader.clone(),
            can_connect: running && facts.client_key && facts.account.is_some(),
            csrf: op.csrf.clone(),
            labelers: facts.labelers.clone(),
            counts,
            problem: q.problem,
            settings,
        },
    )
}

#[derive(Deserialize)]
pub struct ConnectForm {
    csrf: String,
}

fn back(problem: &str) -> Response {
    let q: String = url::form_urlencoded::Serializer::new(String::new()).append_pair("problem", problem).finish();
    Redirect::to(&format!("/admin/private/umbrae?{q}")).into_response()
}

/// `POST /admin/umbrae/connect`: start the reader account's sign-in.
pub async fn connect(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<ConnectForm>) -> Response {
    if let Err(response) = require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        return response;
    }
    let Some(UmbraeHealth::Running(u)) = &state.health.umbrae else { return back("Umbrae is not running.") };
    let (Some(labelers), Some(account)) = (u.labelers.get(), u.cfg.account()) else { return back("Set [umbrae] account first.") };
    let pds = match state.identity.resolve_fresh(account).await {
        Ok(info) => match info.pds_endpoint {
            Some(p) => p,
            None => return back("The reader account's document names no PDS."),
        },
        Err(e) => return back(&format!("The reader account could not be resolved ({e}).")),
    };
    match labelers.reader.start(&pds).await {
        Ok(url) => Redirect::to(&url).into_response(),
        Err(why) => back(&why),
    }
}

#[derive(Deserialize)]
pub struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    iss: Option<String>,
    error: Option<String>,
}

/// `GET /admin/umbrae/callback`: finish the reader account's sign-in.
pub async fn callback(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<CallbackQuery>) -> Response {
    if let Err(response) = require(&state, &headers, peer, Need::Page, None).await {
        return response;
    }
    let Some(UmbraeHealth::Running(u)) = &state.health.umbrae else { return back("Umbrae is not running.") };
    let Some(labelers) = u.labelers.get() else { return back("Umbrae is not running.") };
    if let Some(e) = q.error {
        return back(&format!("The sign-in was not finished ({e})."));
    }
    let (Some(code), Some(st)) = (q.code, q.state) else { return back("The sign-in came back without its code.") };
    match labelers.reader.finish(&st, &code, q.iss.as_deref()).await {
        Ok(()) => Redirect::to("/admin/private/umbrae").into_response(),
        Err(why) => back(&why),
    }
}
