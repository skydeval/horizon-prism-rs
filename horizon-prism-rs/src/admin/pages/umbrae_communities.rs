//! Communities · umbrae (`/admin/modules/communities`): the Umbrae
//! communities this Prism keeps (umbrae-communities v2 §3). The two
//! switches, the managing-app ref and client ID members' spaces name, and
//! the communities: their settings, and members added, changed or removed
//! by hand. Counts only, never a member list. The everyone-space labelers
//! (Umbrae v0.9.0) are a people list: write access in members' everyone
//! spaces, and their labels there trusted for every viewer.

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
use crate::admin::people::{PeopleList, Person};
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
    /// The client ID members' spaces are read with.
    client_id: String,
    /// Whether Umbrae's hidden-post side runs here.
    running: bool,
    rows: Vec<(crate::private_tier::umbrae::communities::AdminRow, String)>,
    /// The everyone-space labelers.
    people: PeopleList,
}

/// The everyone-space labelers' section id.
const EVERYONE_LABELERS: &str = "everyone-labelers";

/// The everyone-space labelers, by current handle.
async fn everyone_labelers(state: &AdminState) -> Result<PeopleList, sqlx::Error> {
    let dids: Vec<String> = sqlx::query_scalar("SELECT did FROM private_umbrae_everyone_labelers ORDER BY added_at, did").fetch_all(&state.pool).await?;
    let handles = crate::admin::people::handles(state, &dids).await?;
    let rows = dids.iter().map(|d| Person { did: d.clone(), handle: handles.get(d).cloned(), note: String::new() }).collect();
    Ok(PeopleList {
        id: EVERYONE_LABELERS,
        title: "Everyone-space labelers".to_string(),
        help: "Labeler accounts that may write labels into members' everyone spaces, while 'Everyone with Umbrae' is on. Their labels there show to every viewer who may see the post; another labeler's show only to viewers who accept it. Changes apply at once; each add and remove is in the Audit log.".to_string(),
        empty: "No everyone-space labelers.".to_string(),
        add_action: "/admin/modules/communities/everyone-labelers/add",
        remove_action: "/admin/modules/communities/everyone-labelers/remove",
        rows,
    })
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
    let people = match everyone_labelers(&state).await {
        Ok(p) => p,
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
            client_id: crate::private_tier::umbrae::client::client_id(&state.public_hostname),
            running: umbrae(&state).is_some(),
            rows,
            people,
        },
    )
}

/// An action's form.
#[derive(Debug, Deserialize)]
pub struct CommunityForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub join_mode: String,
    #[serde(default)]
    pub default_role: String,
    #[serde(default)]
    pub moderators: String,
    #[serde(default)]
    pub labeler: String,
    /// `on` when ticked.
    #[serde(default)]
    pub listed: Option<String>,
    /// A member, by handle or DID.
    #[serde(default)]
    pub member: String,
    #[serde(default)]
    pub role: String,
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

/// The settings a form names, with moderators and labeler resolved to
/// DIDs (a handle is resolved on save).
async fn settings_of(state: &AdminState, form: &CommunityForm) -> Result<crate::private_tier::umbrae::communities::Settings, String> {
    use crate::private_tier::umbrae::communities::role_of;
    if !matches!(form.join_mode.as_str(), "open" | "request" | "invite") {
        return Err("Choose how one joins: open, request or invite.".to_string());
    }
    let default_role = role_of(form.default_role.trim()).ok_or("Choose the default role: reader or writer.")?;
    let name = form.name.trim();
    if name.is_empty() || name.len() > 640 {
        return Err("Give the community a name of at most 640 bytes.".to_string());
    }
    let description = Some(form.description.trim()).filter(|d| !d.is_empty()).map(str::to_string);
    let mut moderators: Vec<String> = Vec::new();
    for line in form.moderators.lines().map(str::trim).filter(|l| !l.is_empty()) {
        match super::members::account(state, line).await {
            Ok(d) if !moderators.contains(&d) => moderators.push(d),
            Ok(_) => {}
            Err(text) => return Err(format!("{line}: {text}")),
        }
    }
    let labeler = if form.labeler.trim().is_empty() {
        None
    } else {
        Some(super::members::account(state, &form.labeler).await.map_err(|text| format!("Labeler: {text}"))?)
    };
    Ok(crate::private_tier::umbrae::communities::Settings {
        name: name.to_string(),
        description,
        join_mode: form.join_mode.clone(),
        default_role,
        labeler,
        listed: form.listed.as_deref() == Some("on"),
        moderators,
    })
}

/// `POST /admin/modules/communities/add`: a new community at its key.
pub async fn add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need Umbrae posts on, with APP_UMBRAE_STATE_KEY_HEX in .env.") };
    let settings = match settings_of(&state, &form).await {
        Ok(s) => s,
        Err(text) => return problem(&state, &op, "Community not added", &text),
    };
    let key = form.key.trim();
    match u.create_community(key, &settings, &op.did).await {
        Ok(Some(id)) => {
            audit(&state, &op.did, "umbrae community add", serde_json::json!({"community": id, "key": key})).await;
            see_other("/admin/modules/communities", &[], None)
        }
        Ok(None) => problem(&state, &op, "Community not added", "The key is taken, or isn't 1 to 63 lowercase letters, digits and hyphens starting with a letter or digit."),
        Err(e) => super::internal_error(&state, &e),
    }
}

/// `POST /admin/modules/communities/{id}/edit`: its settings.
pub async fn edit(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need Umbrae posts on.") };
    let settings = match settings_of(&state, &form).await {
        Ok(s) => s,
        Err(text) => return problem(&state, &op, "Community not saved", &text),
    };
    match u.save_community(id, &settings, &op.did).await {
        Ok(true) => {}
        Ok(false) => return problem(&state, &op, "No such community", "That community is not kept here."),
        Err(e) => return super::internal_error(&state, &e),
    }
    audit(&state, &op.did, "umbrae community edit", serde_json::json!({"community": id, "joinMode": settings.join_mode, "moderators": settings.moderators, "labeler": settings.labeler, "listed": settings.listed})).await;
    see_other("/admin/modules/communities", &[], None)
}

/// `POST /admin/modules/communities/{id}/member`: add a member or change
/// its role (a handle is resolved on save).
pub async fn member(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need Umbrae posts on.") };
    let Some(role) = crate::private_tier::umbrae::communities::role_of(form.role.trim()) else { return problem(&state, &op, "Member not saved", "Choose a role: reader or writer.") };
    let did = match super::members::account(&state, &form.member).await {
        Ok(d) => d,
        Err(text) => return problem(&state, &op, "Member not saved", &text),
    };
    match u.admin_set_member(id, &did, role, &op.did).await {
        Ok(true) => {}
        Ok(false) => return problem(&state, &op, "No such community", "That community is not kept here."),
        Err(e) => return super::internal_error(&state, &e),
    }
    audit(&state, &op.did, "umbrae community member", serde_json::json!({"community": id, "did": did, "role": form.role.trim()})).await;
    see_other("/admin/modules/communities", &[], None)
}

/// `POST /admin/modules/communities/{id}/remove`: remove a member, at once.
pub async fn remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Communities need Umbrae posts on.") };
    let did = match super::members::account(&state, &form.member).await {
        Ok(d) => d,
        Err(text) => return problem(&state, &op, "Member not removed", &text),
    };
    if let Err(e) = u.admin_remove_member(id, &did, &op.did).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae community remove", serde_json::json!({"community": id, "did": did})).await;
    see_other("/admin/modules/communities", &[], None)
}

/// An everyone-space labeler form: a handle to add, or a row's DID to
/// remove.
#[derive(Debug, Deserialize)]
pub struct LabelerForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub did: String,
}

/// `POST /admin/modules/communities/everyone-labelers/add`: by handle (a
/// DID is taken too), kept as the account's DID.
pub async fn labeler_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelerForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Everyone spaces need Umbrae posts on.") };
    let did = match super::members::account(&state, &form.input).await {
        Ok(d) => d,
        Err(text) => return problem(&state, &op, "Labeler not added", &text),
    };
    match u.set_everyone_labeler(&did, true, &op.did).await {
        Ok(_) => {}
        Err(e) => return super::internal_error(&state, &e),
    }
    if let Err(e) = u.rederive_kind(crate::private_tier::umbrae::Kind::Everyone).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae everyone labeler add", serde_json::json!({"did": did})).await;
    see_other("/admin/modules/communities", &[], None)
}

/// `POST /admin/modules/communities/everyone-labelers/remove`: one row off.
pub async fn labeler_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelerForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return problem(&state, &op, "Communities are not running", "Everyone spaces need Umbrae posts on.") };
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return problem(&state, &op, "Labeler not removed", "That row is not an account; reload the page.");
    }
    if let Err(e) = u.set_everyone_labeler(&did, false, &op.did).await {
        return super::internal_error(&state, &e);
    }
    if let Err(e) = u.rederive_kind(crate::private_tier::umbrae::Kind::Everyone).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae everyone labeler remove", serde_json::json!({"did": did})).await;
    see_other("/admin/modules/communities", &[], None)
}
