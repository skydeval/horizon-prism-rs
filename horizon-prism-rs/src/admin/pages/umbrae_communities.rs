//! Communities · umbrae (`/admin/modules/communities`): Prism as the
//! managing app of Umbrae communities (umbrae-communities design §10). The
//! two switches, the managing-app ref other apps name, and the communities
//! managed here: counts only, never a member list.

use std::net::SocketAddr;

use std::sync::Arc;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;

use super::{Nav, css, message, render, see_other, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::view::{self, Place, SettingsBlock};

#[derive(Template)]
#[template(path = "umbrae_communities.html")]
struct CommunitiesPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    settings: SettingsBlock,
    /// `<service DID>#umbrae_app`.
    app_ref: String,
    /// Whether Umbrae's hidden-post side runs here.
    running: bool,
    rows: Vec<(crate::private_tier::umbrae::communities::AdminRow, String)>,
}

/// The running Umbrae, when its hidden-post side runs.
fn umbrae(state: &AdminState) -> Option<Arc<crate::private_tier::umbrae::Umbrae>> {
    match state.health.umbrae.as_ref()? {
        crate::private_tier::umbrae::health::UmbraeHealth::Running(u) if u.hidden => Some(Arc::clone(u)),
        crate::private_tier::umbrae::health::UmbraeHealth::Running(_) | crate::private_tier::umbrae::health::UmbraeHealth::NotRunning(_) => None,
    }
}

/// The communities as the table shows them, with when each was added.
async fn rows(state: &AdminState) -> Result<Vec<(crate::private_tier::umbrae::communities::AdminRow, String)>, sqlx::Error> {
    let Some(u) = umbrae(state) else { return Ok(Vec::new()) };
    Ok(u.admin_rows().await?.into_iter().map(|r| {
        let since = when(r.since);
        (r, since)
    }).collect())
}

/// The managing-app ref of this Prism: its service DID and `#umbrae_app`.
#[must_use]
pub fn app_ref(public_hostname: &str) -> String {
    format!("did:web:{public_hostname}#{}", crate::private_tier::umbrae::communities::APP_SERVICE_ID)
}

/// `GET /admin/modules/communities`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::UmbraeCommunities), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let rows = match rows(&state).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(
        StatusCode::OK,
        &CommunitiesPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::UmbraeCommunities)),
            title: PageId::UmbraeCommunities.page().name.to_string(),
            settings,
            app_ref: app_ref(&state.public_hostname),
            running: umbrae(&state).is_some(),
            rows,
        },
    )
}

/// An action's form.
#[derive(Debug, Deserialize)]
pub struct CommunityForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub join_mode: String,
    #[serde(default)]
    pub moderators: String,
    #[serde(default)]
    pub labeler: String,
    /// `on` when ticked.
    #[serde(default)]
    pub listed: Option<String>,
}

const BACK: (&str, &str) = ("/admin/modules/communities", "Communities");

/// Log an operator's change in the Audit log, as a finished command.
async fn audit(state: &AdminState, did: &str, command: &str, args: serde_json::Value) {
    let _ = sqlx::query("INSERT INTO admin_commands (command, args, state, result, finished_at, requested_by) VALUES ($1, $2, 'done', '{}'::jsonb, now(), $3)")
        .bind(command)
        .bind(args)
        .bind(did)
        .execute(&state.pool)
        .await;
}

fn problem(state: &AdminState, op: &crate::admin::auth::Operator, title: &str, text: &str) -> Response {
    message(state, Some(Nav::page(op, PageId::UmbraeCommunities)), StatusCode::BAD_REQUEST, title, text, Some(BACK))
}

/// `POST /admin/modules/communities/add` (design §8 steps 1–2): the
/// community account by handle or DID, then its sign-in.
pub async fn add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need hidden posts on, with APP_UMBRAE_STATE_KEY_HEX in .env.") };
    let did = match super::members::account(&state, &form.input).await {
        Ok(d) => d,
        Err(text) => return problem(&state, &op, "Community not added", &text),
    };
    match u.start_link(&did).await {
        Ok(url) => {
            audit(&state, &op.did, "umbrae community add", serde_json::json!({"did": did})).await;
            super::login::continue_to(url)
        }
        Err(text) => problem(&state, &op, "Community not linked", &text),
    }
}

/// `POST /admin/modules/communities/{id}/link`: sign in as the community
/// again, and link.
pub async fn relink(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need hidden posts on.") };
    let did: Option<String> = match u.community_did(id).await {
        Ok(d) => d,
        Err(e) => return super::internal_error(&state, &e),
    };
    let Some(did) = did else { return problem(&state, &op, "No such community", "That community is not managed here.") };
    match u.start_link(&did).await {
        Ok(url) => super::login::continue_to(url),
        Err(text) => problem(&state, &op, "Community not linked", &text),
    }
}

/// Where a community account's sign-in comes back.
#[derive(Debug, Deserialize)]
pub struct CallbackQuery {
    pub state: Option<String>,
    pub code: Option<String>,
    pub iss: Option<String>,
    pub error: Option<String>,
}

/// `GET /admin/umbrae/callback` (design §8 steps 2–3): the sign-in
/// finished, the session sealed, and the community linked.
pub async fn callback(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<CallbackQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need hidden posts on.") };
    let (Some(key), Some(code), None) = (q.state.as_deref(), q.code.as_deref(), q.error.as_deref()) else {
        return problem(&state, &op, "Community not linked", "The community account's server did not approve the sign-in.");
    };
    match u.finish_link(key, code, q.iss.as_deref()).await {
        Ok((id, crate::private_tier::umbrae::session::Linked::Live)) => {
            audit(&state, &op.did, "umbrae community link", serde_json::json!({"community": id})).await;
            see_other("/admin/modules/communities", &[], None)
        }
        Ok((_, crate::private_tier::umbrae::session::Linked::OtherApp(app))) => {
            problem(&state, &op, "Community not linked", &format!("The community's space names another managing app, {app}. Prism does not take it over."))
        }
        Ok((_, crate::private_tier::umbrae::session::Linked::Failed(why))) => problem(&state, &op, "Community not linked", &format!("Signed in, but linking failed: {why}. Try again from the table.")),
        Err(text) => problem(&state, &op, "Community not linked", &text),
    }
}

/// `POST /admin/modules/communities/{id}/edit`: the join mode, the
/// moderators (handles or DIDs, kept as DIDs), the labeler, and Listed.
pub async fn edit(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need hidden posts on.") };
    if !matches!(form.join_mode.as_str(), "open" | "request" | "invite") {
        return problem(&state, &op, "Community not saved", "Choose how one joins: open, request or invite.");
    }
    let mut moderators: Vec<String> = Vec::new();
    for line in form.moderators.lines().map(str::trim).filter(|l| !l.is_empty()) {
        match super::members::account(&state, line).await {
            Ok(d) if !moderators.contains(&d) => moderators.push(d),
            Ok(_) => {}
            Err(text) => return problem(&state, &op, "Community not saved", &format!("{line}: {text}")),
        }
    }
    let labeler = if form.labeler.trim().is_empty() {
        None
    } else {
        match super::members::account(&state, &form.labeler).await {
            Ok(d) => Some(d),
            Err(text) => return problem(&state, &op, "Community not saved", &format!("Labeler: {text}")),
        }
    };
    let listed = form.listed.as_deref() == Some("on");
    let was = match u.save_community(id, &form.join_mode, labeler.as_deref(), &moderators, &op.did).await {
        Ok(Some(w)) => w,
        Ok(None) => return problem(&state, &op, "No such community", "That community is not managed here."),
        Err(e) => return super::internal_error(&state, &e),
    };
    audit(&state, &op.did, "umbrae community edit", serde_json::json!({"community": id, "joinMode": form.join_mode, "moderators": moderators, "labeler": labeler, "listed": listed})).await;
    if was != listed
        && let Err(why) = u.set_listed(id, listed).await
    {
        return problem(&state, &op, "Listed not changed", &format!("Saved, but the declaration could not be changed: {why}."));
    }
    see_other("/admin/modules/communities", &[], None)
}

/// `POST /admin/modules/communities/{id}/unlink`: the declaration deleted
/// and the session dropped (design §8).
pub async fn unlink(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need hidden posts on.") };
    if let Err(e) = u.unlink(id).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae community unlink", serde_json::json!({"community": id})).await;
    see_other("/admin/modules/communities", &[], None)
}
