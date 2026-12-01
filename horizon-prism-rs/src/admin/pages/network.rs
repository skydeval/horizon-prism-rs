//! The Network pages beside Relays: Account lookups · lodestar
//! (`/admin/account-lookups`), lodestar's state and its counts with its
//! settings, the rate and longest wait folded; Profiles and caching
//! (`/admin/profiles`), its settings alone; and Request limits
//! (`/admin/limits`), the limits as one table, the raised limits' factor,
//! and the Raised limits list (a people list: add by handle, remove per
//! row).

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;

use super::health::Figure;
use super::{Nav, Return, css, draft_back, enqueue_back, fields, problem_with, render};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::health::{Snapshot, count};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::people::{PeopleList, Person};
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::admin::stats;
use crate::admin_executor::AdminCommand;

fn fig(label: &str, value: impl Into<String>) -> Figure {
    Figure { label: label.to_string(), value: value.into(), link: None }
}

#[derive(Template)]
#[template(path = "account_lookups.html")]
struct LookupsPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// Whether Prism reads from lodestar now, in a sentence.
    state: String,
    /// Lodestar's calls since the start.
    figures: Vec<Figure>,
    settings: SettingsBlock,
}

/// A page that is its settings alone.
#[derive(Template)]
#[template(path = "apps.html")]
struct SettingsOnly {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    intro: &'static str,
    view: Option<String>,
    heading: bool,
    settings: SettingsBlock,
}

/// Whether Prism reads from lodestar now, from its gate.
#[must_use]
pub fn state_words(state: &AdminState) -> String {
    match &state.settings.lodestar {
        None => "Lodestar is off: no address was set when Prism started.".to_string(),
        Some(l) if l.gate().is_open() => format!("Lodestar ({}) is answering and up to date, so Prism is reading from it.", l.host()),
        Some(l) => format!("Lodestar ({}) is not answering or is behind, so Prism is reading from the PLC directory.", l.host()),
    }
}

/// Lodestar's calls since the start: answered, not answered, not asked.
fn figures(state: &AdminState, s: &Snapshot) -> Vec<Figure> {
    use crate::identity::lodestar::{METRIC_CALLS, METRIC_SKIPPED};
    let Some(l) = &state.settings.lodestar else {
        return vec![fig("Lodestar", "not set up; Prism asks the PLC directory")];
    };
    let all = s.sum(METRIC_CALLS).unwrap_or(0.0);
    let ok = answered(s);
    vec![
        fig("Server", l.host().to_string()),
        fig("Answered by lodestar", count(ok)),
        fig("Not answered (Prism asked the PLC directory)", count((all - ok).max(0.0))),
        fig("Not asked (lodestar behind, or over its rate)", count(s.sum(METRIC_SKIPPED).unwrap_or(0.0))),
    ]
}

/// The lookups lodestar answered since the start.
fn answered(s: &Snapshot) -> f64 {
    ["answered", "not_found", "tombstoned"].iter().filter_map(|o| s.sum_where(crate::identity::lodestar::METRIC_CALLS, "outcome", o)).sum()
}

/// Lodestar in one line, for Stats.
#[must_use]
pub fn summary(state: &AdminState, s: &Snapshot) -> String {
    match &state.settings.lodestar {
        None => "not set up; Prism asks the PLC directory".to_string(),
        Some(l) => format!("{}, {} answered since Prism started", l.host(), count(answered(s))),
    }
}

/// `GET /admin/account-lookups`.
pub async fn account_lookups(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::AccountLookups), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let s = state.health.metrics.as_ref().map_or_else(|| stats::series(""), |m| stats::series(&m.render()));
    render(
        StatusCode::OK,
        &LookupsPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::AccountLookups)),
            title: PageId::AccountLookups.page().name.to_string(),
            state: state_words(&state),
            figures: figures(&state, &s),
            settings,
        },
    )
}

/// A page that is its settings alone, as cards.
async fn settings_only(state: &AdminState, headers: &HeaderMap, peer: SocketAddr, open: bool, id: PageId, intro: &'static str) -> Response {
    let op = match require(state, headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(id), &state.settings.networks());
    let settings = match view::settings_block(state, &op, &sections, open).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(state, &e),
    };
    render(StatusCode::OK, &SettingsOnly { css: css(), nav: Some(Nav::page(&op, id)), title: id.page().name.to_string(), intro, view: None, heading: false, settings })
}

/// `GET /admin/profiles`.
pub async fn profiles(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let intro = "How long profiles from other networks are reused before they are fetched again, and how fast each network's are refreshed in the background.";
    settings_only(&state, &headers, peer, q.open.as_deref() == Some("advanced"), PageId::Profiles, intro).await
}

/// Request limits: the table, the factor, and the Raised limits list.
#[derive(Template)]
#[template(path = "limits.html")]
struct LimitsPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    settings: SettingsBlock,
    /// The Raised limits list.
    people: PeopleList,
}

/// The Raised limits list's section id.
pub const RAISED_LIST: &str = "raised-limits";

/// The page the Raised limits forms come back to.
const LIMITS: &str = "/admin/limits";

/// The Raised limits list, by current handle, oldest first.
async fn raised_list(state: &AdminState) -> Result<PeopleList, sqlx::Error> {
    let dids = crate::xrpc::rate_limit::list(&state.pool).await?;
    let handles = crate::admin::people::handles(state, &dids).await?;
    let rows = dids.iter().map(|d| Person { did: d.clone(), handle: handles.get(d).cloned(), note: String::new() }).collect();
    Ok(PeopleList {
        id: RAISED_LIST,
        title: "Raised limits".to_string(),
        help: "Accounts whose limits are 'Raised limits' times the usual, per second and at once, in every limit kept per account except the moderation services'. Limits kept per address, and the overall limit, stay the same for them. Changes apply at once; each add and remove is in the Audit log.".to_string(),
        empty: "Nobody has raised limits.".to_string(),
        add_action: "/admin/limits/raised/add",
        remove_action: "/admin/limits/raised/remove",
        rows,
    })
}

/// `GET /admin/limits`.
pub async fn limits(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::Limits), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b.table(),
        Err(e) => return super::internal_error(&state, &e),
    };
    let people = match raised_list(&state).await {
        Ok(p) => p,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(StatusCode::OK, &LimitsPage { css: css(), nav: Some(Nav::page(&op, PageId::Limits)), title: PageId::Limits.page().name.to_string(), settings, people })
}

/// A Raised limits form: a handle to add, or a row's DID to remove.
#[derive(Debug, Deserialize)]
pub struct RaisedForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub did: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

fn raised_ret(state: &AdminState, headers: &HeaderMap, form: &RaisedForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), LIMITS)
}

/// `POST /admin/limits/raised/add`: one person on the Raised limits list,
/// by handle (a DID is taken too); kept as the account's DID.
pub async fn raised_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<RaisedForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    match super::members::account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::RaisedLimitsAdd { did }, raised_ret(&state, &headers, &form)).await,
        Err(text) => draft_back(&state, &op, &raised_ret(&state, &headers, &form), fields(&[("input", &form.input)]), problem_with("input", &text)),
    }
}

/// `POST /admin/limits/raised/remove`: one row off the Raised limits list.
pub async fn raised_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<RaisedForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &raised_ret(&state, &headers, &form), fields(&[("did", &form.did)]), problem_with("input", "That row is not an account; reload the page."));
    }
    enqueue_back(&state, &op, &AdminCommand::RaisedLimitsRemove { did }, raised_ret(&state, &headers, &form)).await
}
