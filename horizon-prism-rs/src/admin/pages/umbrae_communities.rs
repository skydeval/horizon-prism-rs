//! Communities · umbrae (`/admin/modules/communities`): the Umbrae
//! communities this Prism keeps (umbrae-communities v2 §3). The two
//! switches, the managing-app ref and client ID members' spaces name, and
//! the communities: their settings, and members added, changed or removed
//! by hand. Counts only, never a member list; only the accounts with an
//! invitation pending are listed, by handle, each with Cancel invitation
//! (an invitation sent to the wrong account undone). The everyone-space labelers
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

use super::{Nav, Return, css, draft_back, fields, problem, problem_with, render, see_other, when};
use crate::admin::AdminState;
use crate::admin::auth::{Draft, Need, Operator, require};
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
    /// Whether Umbrae posts run here.
    running: bool,
    /// The add form: its defaults, or as typed in a refused add.
    adding: Typed,
    cards: Vec<Card>,
    /// The everyone-space labelers.
    people: PeopleList,
}

/// The communities' section id: the add form, the table and each
/// community's card.
pub const LIST: &str = "umbrae-communities";

/// The fields of one form of the communities section, as text: as stored
/// or blank, or as typed in a refused send.
#[derive(Debug, Clone, Default)]
struct Typed {
    key: String,
    name: String,
    description: String,
    join_mode: String,
    default_role: String,
    moderators: String,
    labeler: String,
    listed: bool,
    member: String,
    role: String,
}

impl Typed {
    /// The form as a refused send had it.
    fn of(d: &Draft) -> Self {
        let v = |k: &str| d.value(k).unwrap_or_default().to_string();
        Self {
            key: v("key"),
            name: v("name"),
            description: v("description"),
            join_mode: v("join_mode"),
            default_role: v("default_role"),
            moderators: v("moderators"),
            labeler: v("labeler"),
            listed: d.value("listed").is_some(),
            member: v("member"),
            role: v("role"),
        }
    }
}

/// One community: its row, when it was added, its three forms, each told
/// apart in a draft by its `which` field, and the accounts invited and not
/// yet answered, by handle, each with its own Cancel invitation.
struct Card {
    r: crate::private_tier::umbrae::communities::AdminRow,
    since: String,
    edit_key: String,
    member_key: String,
    remove_key: String,
    cancel_key: String,
    edit: Typed,
    member: Typed,
    remove: Typed,
    invited: Vec<Person>,
}

/// The `which` of a community's form: `edit`, `member`, `remove` or
/// `cancel`, and its id.
fn which(form: &str, id: i64) -> String {
    format!("{form}-{id}")
}

/// The cards, each form as stored (its moderators and labeler by handle)
/// or as typed in the draft `d` aimed at it, and its invited accounts.
async fn cards(state: &AdminState, rows: Vec<(crate::private_tier::umbrae::communities::AdminRow, String)>, d: Option<&Draft>) -> Result<Vec<Card>, sqlx::Error> {
    let dids: Vec<String> = rows
        .iter()
        .flat_map(|(r, _)| r.moderators.iter().chain(r.invited.iter()).flat_map(|m| m.lines()).chain(r.labeler.as_deref()).map(str::to_string))
        .collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    let person = |did: &str| crate::admin::people::shown(did, handles.get(did).map(String::as_str));
    Ok(rows.into_iter()
        .map(|(r, since)| {
            let (edit_key, member_key, remove_key) = (which("edit", r.id), which("member", r.id), which("remove", r.id));
            let typed = |key: &str| d.filter(|d| d.value("which") == Some(key)).map(Typed::of);
            let edit = typed(&edit_key).unwrap_or_else(|| Typed {
                name: r.name.clone(),
                description: r.description.clone().unwrap_or_default(),
                join_mode: r.join_mode.clone(),
                default_role: r.default_role.clone(),
                moderators: r.moderators.iter().flat_map(|m| m.lines()).map(&person).collect::<Vec<_>>().join("\n"),
                labeler: r.labeler.as_deref().map(&person).unwrap_or_default(),
                listed: r.listed,
                ..Typed::default()
            });
            let member = typed(&member_key).unwrap_or_else(|| Typed { role: r.default_role.clone(), ..Typed::default() });
            let remove = typed(&remove_key).unwrap_or_default();
            let cancel_key = which("cancel", r.id);
            let invited = r.invited.iter().flat_map(|m| m.lines()).map(|did| Person { did: did.to_string(), handle: handles.get(did).cloned(), note: String::new() }).collect();
            Card { r, since, edit_key, member_key, remove_key, cancel_key, edit, member, remove, invited }
        })
        .collect())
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

/// The running Umbrae, when Umbrae posts run.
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
    // A refused add, edit or member change comes back as typed, in its own
    // form.
    let draft = op.draft.as_ref().filter(|d| d.at.as_deref() == Some(LIST));
    let adding = draft.filter(|d| d.value("which") == Some("add")).map_or_else(
        || Typed { join_mode: "request".to_string(), default_role: "reader".to_string(), listed: true, ..Typed::default() },
        Typed::of,
    );
    let cards = match cards(&state, rows, draft).await {
        Ok(c) => c,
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
            adding,
            cards,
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
    /// Which form of the section sent it: `add`, or `edit-`, `member-`,
    /// `remove-` or `cancel-` and the community's id.
    #[serde(default)]
    pub which: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

impl CommunityForm {
    /// Every field as typed, for a refused send.
    fn typed(&self) -> Vec<(String, String)> {
        let mut out = fields(&[
            ("which", &self.which),
            ("key", &self.key),
            ("name", &self.name),
            ("description", &self.description),
            ("join_mode", &self.join_mode),
            ("default_role", &self.default_role),
            ("moderators", &self.moderators),
            ("labeler", &self.labeler),
            ("member", &self.member),
            ("role", &self.role),
        ]);
        if let Some(l) = &self.listed {
            out.push(("listed".to_string(), l.clone()));
        }
        out
    }
}

/// The page the forms come back to.
const PAGE: &str = "/admin/modules/communities";

fn ret(state: &AdminState, headers: &HeaderMap, back: Option<&str>, at: Option<&str>) -> Return {
    Return::new(state, headers, back, at, PAGE)
}

/// Log an operator's change in the Audit log, as a finished command.
async fn audit(state: &AdminState, did: &str, command: &str, args: serde_json::Value) {
    let _ = sqlx::query("INSERT INTO admin_commands (command, args, state, result, finished_at, requested_by) VALUES ($1, $2, 'done', '{}'::jsonb, now(), $3)")
        .bind(command)
        .bind(args)
        .bind(did)
        .execute(&state.pool)
        .await;
}

/// A refused community form: again on the page, as typed, the problem in
/// its section and the field at fault marked.
fn refuse(state: &AdminState, op: &Operator, headers: &HeaderMap, form: &CommunityForm, problems: Vec<(Option<String>, String)>) -> Response {
    draft_back(state, op, &ret(state, headers, form.back.as_deref(), form.at.as_deref()), form.typed(), problems)
}

/// A change made: back to the page, at the form's section.
fn done(state: &AdminState, headers: &HeaderMap, form: &CommunityForm) -> Response {
    let r = ret(state, headers, form.back.as_deref(), form.at.as_deref());
    see_other(&r.to, &[], r.at.as_deref())
}

/// Communities run only with Umbrae posts on.
const NOT_RUNNING: &str = "Communities need Umbrae posts on, with APP_UMBRAE_STATE_KEY_HEX in .env.";
/// Everyone spaces too.
const EVERYONE_NOT_RUNNING: &str = "Everyone spaces need Umbrae posts on, with APP_UMBRAE_STATE_KEY_HEX in .env.";
/// A stale id.
const NO_SUCH: &str = "That community is no longer kept here; reload the page.";
/// A cancelled invitation already answered, cancelled or never sent.
const NOT_PENDING: &str = "That invitation is no longer pending; reload the page.";

/// The settings a form names, with moderators and labeler resolved to
/// DIDs (a handle is resolved on save); else the field at fault and the
/// problem.
async fn settings_of(state: &AdminState, form: &CommunityForm) -> Result<crate::private_tier::umbrae::communities::Settings, (&'static str, String)> {
    use crate::private_tier::umbrae::communities::role_of;
    let name = form.name.trim();
    if name.is_empty() || name.len() > 640 {
        return Err(("name", "Give the community a name of at most 640 bytes.".to_string()));
    }
    if !matches!(form.join_mode.trim(), "open" | "request" | "invite") {
        return Err(("join_mode", "Choose how one joins: open, request or invite.".to_string()));
    }
    let default_role = role_of(form.default_role.trim()).ok_or(("default_role", "Choose the default role: reader or writer.".to_string()))?;
    let description = Some(form.description.trim()).filter(|d| !d.is_empty()).map(str::to_string);
    let mut moderators: Vec<String> = Vec::new();
    for line in form.moderators.lines().map(str::trim).filter(|l| !l.is_empty()) {
        // A line shown as "handle not found · DID" names its DID.
        match super::members::account(state, crate::admin::people::typed_account(line)).await {
            Ok(d) if !moderators.contains(&d) => moderators.push(d),
            Ok(_) => {}
            Err(text) => return Err(("moderators", format!("Moderator {line}: {text}"))),
        }
    }
    let labeler = if form.labeler.trim().is_empty() {
        None
    } else {
        Some(super::members::account(state, crate::admin::people::typed_account(&form.labeler)).await.map_err(|text| ("labeler", format!("Labeler {}: {text}", form.labeler.trim())))?)
    };
    Ok(crate::private_tier::umbrae::communities::Settings {
        name: name.to_string(),
        description,
        join_mode: form.join_mode.trim().to_string(),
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
    let Some(u) = umbrae(&state) else { return refuse(&state, &op, &headers, &form, problem(NOT_RUNNING)) };
    let settings = match settings_of(&state, &form).await {
        Ok(s) => s,
        Err((field, text)) => return refuse(&state, &op, &headers, &form, problem_with(field, &text)),
    };
    let key = form.key.trim();
    match u.create_community(key, &settings, &op.did).await {
        Ok(Some(id)) => {
            audit(&state, &op.did, "umbrae community add", serde_json::json!({"community": id, "key": key})).await;
            done(&state, &headers, &form)
        }
        Ok(None) => refuse(&state, &op, &headers, &form, problem_with("key", "The key is taken, or isn't 1 to 63 lowercase letters, digits and hyphens starting with a letter or digit.")),
        Err(e) => super::internal_error(&state, &e),
    }
}

/// `POST /admin/modules/communities/{id}/edit`: its settings.
pub async fn edit(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return refuse(&state, &op, &headers, &form, problem(NOT_RUNNING)) };
    let settings = match settings_of(&state, &form).await {
        Ok(s) => s,
        Err((field, text)) => return refuse(&state, &op, &headers, &form, problem_with(field, &text)),
    };
    match u.save_community(id, &settings, &op.did).await {
        Ok(true) => {}
        Ok(false) => return refuse(&state, &op, &headers, &form, problem(NO_SUCH)),
        Err(e) => return super::internal_error(&state, &e),
    }
    audit(&state, &op.did, "umbrae community edit", serde_json::json!({"community": id, "joinMode": settings.join_mode, "moderators": settings.moderators, "labeler": settings.labeler, "listed": settings.listed})).await;
    done(&state, &headers, &form)
}

/// `POST /admin/modules/communities/{id}/member`: add a member or change
/// its role (a handle is resolved on save).
pub async fn member(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return refuse(&state, &op, &headers, &form, problem(NOT_RUNNING)) };
    let did = match super::members::account(&state, &form.member).await {
        Ok(d) => d,
        Err(text) => return refuse(&state, &op, &headers, &form, problem_with("member", &text)),
    };
    let Some(role) = crate::private_tier::umbrae::communities::role_of(form.role.trim()) else {
        return refuse(&state, &op, &headers, &form, problem_with("role", "Choose a role: reader or writer."));
    };
    match u.admin_set_member(id, &did, role, &op.did).await {
        Ok(true) => {}
        Ok(false) => return refuse(&state, &op, &headers, &form, problem(NO_SUCH)),
        Err(e) => return super::internal_error(&state, &e),
    }
    audit(&state, &op.did, "umbrae community member", serde_json::json!({"community": id, "did": did, "role": form.role.trim()})).await;
    done(&state, &headers, &form)
}

/// `POST /admin/modules/communities/{id}/remove`: remove a member, at once.
pub async fn remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return refuse(&state, &op, &headers, &form, problem(NOT_RUNNING)) };
    let did = match super::members::account(&state, &form.member).await {
        Ok(d) => d,
        Err(text) => return refuse(&state, &op, &headers, &form, problem_with("member", &text)),
    };
    if let Err(e) = u.admin_remove_member(id, &did, &op.did).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae community remove", serde_json::json!({"community": id, "did": did})).await;
    done(&state, &headers, &form)
}

/// `POST /admin/modules/communities/{id}/cancel-invitation`: an invitation
/// sent to the wrong account undone, as a moderator's `cancelInvitation`
/// does it: the account as if never invited, not removed.
pub async fn cancel_invitation(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(id): Path<i64>, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return refuse(&state, &op, &headers, &form, problem(NOT_RUNNING)) };
    // The row's DID, sent by its button.
    let did = form.member.trim();
    if !umbrae_core::uri::is_valid_did(did) {
        return refuse(&state, &op, &headers, &form, problem(NOT_PENDING));
    }
    match u.cancel_invitation_in(id, did).await {
        Ok(true) => {}
        Ok(false) => return refuse(&state, &op, &headers, &form, problem(NOT_PENDING)),
        Err(e) => return super::internal_error(&state, &e),
    }
    audit(&state, &op.did, "umbrae community cancel invitation", serde_json::json!({"community": id, "did": did})).await;
    done(&state, &headers, &form)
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
    pub back: Option<String>,
    pub at: Option<String>,
}

fn labeler_ret(state: &AdminState, headers: &HeaderMap, form: &LabelerForm) -> Return {
    ret(state, headers, form.back.as_deref(), form.at.as_deref())
}

/// `POST /admin/modules/communities/everyone-labelers/add`: by handle (a
/// DID is taken too), kept as the account's DID.
pub async fn labeler_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelerForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let typed = || fields(&[("input", &form.input)]);
    let Some(u) = umbrae(&state) else { return draft_back(&state, &op, &labeler_ret(&state, &headers, &form), typed(), problem(EVERYONE_NOT_RUNNING)) };
    let did = match super::members::account(&state, &form.input).await {
        Ok(d) => d,
        Err(text) => return draft_back(&state, &op, &labeler_ret(&state, &headers, &form), typed(), problem_with("input", &text)),
    };
    match u.set_everyone_labeler(&did, true, &op.did).await {
        Ok(_) => {}
        Err(e) => return super::internal_error(&state, &e),
    }
    if let Err(e) = u.rederive_kind(crate::private_tier::umbrae::Kind::Everyone).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae everyone labeler add", serde_json::json!({"did": did})).await;
    let r = labeler_ret(&state, &headers, &form);
    see_other(&r.to, &[], r.at.as_deref())
}

/// `POST /admin/modules/communities/everyone-labelers/remove`: one row off.
pub async fn labeler_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelerForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(u) = umbrae(&state) else { return draft_back(&state, &op, &labeler_ret(&state, &headers, &form), fields(&[("did", &form.did)]), problem(EVERYONE_NOT_RUNNING)) };
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &labeler_ret(&state, &headers, &form), fields(&[("did", &form.did)]), problem_with("input", "That row is not an account; reload the page."));
    }
    if let Err(e) = u.set_everyone_labeler(&did, false, &op.did).await {
        return super::internal_error(&state, &e);
    }
    if let Err(e) = u.rederive_kind(crate::private_tier::umbrae::Kind::Everyone).await {
        return super::internal_error(&state, &e);
    }
    audit(&state, &op.did, "umbrae everyone labeler remove", serde_json::json!({"did": did})).await;
    let r = labeler_ret(&state, &headers, &form);
    see_other(&r.to, &[], r.at.as_deref())
}
