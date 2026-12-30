//! Umbrae (`/admin/private/umbrae`, under Private posts; shown whether or
//! not it is on): whether it runs, its setup steps and their state, the
//! client ID, the labeler service in use and each labeler by local id with
//! its kind, state, counts and the last pull, then the `[umbrae]`
//! settings, the tuning knobs folded, and the Umbrae bans (a people list:
//! ban by handle, lift per row). Labeler ids are shown to the operator here
//! only. Counts only: never a hidden post or a member list.

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;

use super::{Nav, Return, css, draft_back, enqueue_back, fields, problem_with, render};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::people::{PeopleList, Person};
use crate::admin_executor::AdminCommand;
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
    /// Open Umbrae's counts from the last sweep, in words.
    open: String,
    problem: Option<String>,
    /// The `[umbrae]` settings, the tuning knobs folded.
    settings: SettingsBlock,
    /// The Umbrae bans.
    people: PeopleList,
}

/// The Umbrae bans' section id.
pub const BANS_LIST: &str = "umbrae-bans";

/// The page the ban forms come back to.
const UMBRAE: &str = "/admin/private/umbrae";

/// The Umbrae bans by current handle, oldest first, each with what is
/// kept of it, and a note on a hidden-post reader: a ban takes no
/// moderation tool away.
async fn bans_list(state: &AdminState) -> Result<PeopleList, sqlx::Error> {
    let bans = crate::private_tier::umbrae_bans::list(&state.pool).await?;
    let dids: Vec<String> = bans.iter().map(|b| b.did.clone()).collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    let days = state.settings.live.load().umbrae_ban_retention_days;
    let reader = |did: &str| match &state.health.umbrae {
        Some(UmbraeHealth::Running(u)) => u.readers.get().is_some_and(|r| r.allows(did)),
        _ => false,
    };
    let rows = bans
        .iter()
        .map(|b| {
            let kept = match b.purged_at {
                Some(_) => "purged".to_string(),
                None => format!("moderators only until {}", (b.banned_at + chrono::TimeDelta::days(i64::from(days))).format("%Y-%m-%d")),
            };
            let note = if reader(&b.did) { format!("{kept} · still reads Umbrae posts for moderation") } else { kept };
            Person { did: b.did.clone(), handle: handles.get(&b.did).cloned(), note }
        })
        .collect();
    Ok(PeopleList {
        id: BANS_LIST,
        title: "Umbrae bans".to_string(),
        help: "Accounts that may not use Umbrae through this Prism, members included. Their Umbrae posts are hidden from everyone at once and kept for moderators for the days set below, then purged. A ban takes no moderation tool away. Each ban and lift is in the Audit log.".to_string(),
        empty: "Nobody is banned from Umbrae.".to_string(),
        add_action: "/admin/private/umbrae/bans/add",
        remove_action: "/admin/private/umbrae/bans/remove",
        rows,
    })
}

/// A ban form: a handle to ban, or a row's DID to lift.
#[derive(Debug, Deserialize)]
pub struct BanForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub did: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

fn ban_ret(state: &AdminState, headers: &HeaderMap, form: &BanForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), UMBRAE)
}

/// `POST /admin/private/umbrae/bans/add`: ban one account, by handle (a
/// DID is taken too); kept as the account's DID.
pub async fn ban_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<BanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    match super::members::account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::UmbraeBan { did }, ban_ret(&state, &headers, &form)).await,
        Err(text) => draft_back(&state, &op, &ban_ret(&state, &headers, &form), fields(&[("input", &form.input)]), problem_with("input", &text)),
    }
}

/// `POST /admin/private/umbrae/bans/remove`: lift one row's ban.
pub async fn ban_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<BanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &ban_ret(&state, &headers, &form), fields(&[("did", &form.did)]), problem_with("input", "That row is not an account; reload the page."));
    }
    enqueue_back(&state, &op, &AdminCommand::UmbraeUnban { did }, ban_ret(&state, &headers, &form)).await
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
    let c = &facts.open_counts;
    let open = format!(
        "Open Umbrae is {}. Umbrae users: {}. Bans: {} held for moderators, {} purged. Spaces held: {} members', {} Umbrae users'. Umbrae records held: {} members', {} Umbrae users'. {}",
        if facts.open { "on" } else { "off" },
        c.users,
        c.bans_held,
        c.bans_purged,
        c.spaces_member,
        c.spaces_open,
        c.records_member,
        c.records_open,
        c.at.map_or_else(|| "Counted at the next hourly sweep.".to_string(), |t| format!("Counted {}.", crate::hydration::ts(t))),
    );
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
    let people = match bans_list(&state).await {
        Ok(p) => p,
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
            open,
            problem: q.problem,
            settings,
            people,
        },
    )
}
