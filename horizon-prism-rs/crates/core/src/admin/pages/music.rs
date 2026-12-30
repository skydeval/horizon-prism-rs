//! Music · Horizon Amp (`/admin/modules/music`): who gets Amp and the two
//! modules' switches, the Amp list (a people list: add by handle, remove
//! per row), the operator's two actions on shared songs (remove one song,
//! turn one member's sharing off or on), and the marks in force. Every
//! action is an admin command, so the Audit page logs it.

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::{Nav, Return, css, draft_back, enqueue_back, fields, problem_with, render, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::people::{PeopleList, Person};
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::admin_executor::AdminCommand;

/// A mark in force: whose, what, by whom and when.
pub struct Mark {
    pub who: String,
    pub what: String,
    pub by: String,
    pub at: String,
}

/// The newest marks shown.
const MARKS: i64 = 50;

async fn marks(state: &AdminState) -> Result<Vec<Mark>, sqlx::Error> {
    type R = (String, Option<String>, String, String, DateTime<Utc>);
    let rows: Vec<R> = sqlx::query_as(
        "SELECT m.did, a.handle, m.what, m.by, m.at FROM ( \
             SELECT did, 'sharing off' AS what, turned_off_by AS by, at FROM music_share_off \
             UNION ALL SELECT did, 'song ' || song_id || ' removed', removed_by, at FROM music_songs_removed) m \
         LEFT JOIN dids d ON d.did = m.did LEFT JOIN actors a ON a.id = d.id ORDER BY m.at DESC LIMIT $1",
    )
    .bind(MARKS)
    .fetch_all(&state.pool)
    .await?;
    Ok(rows.into_iter().map(|(did, handle, what, by, at)| Mark { who: handle.unwrap_or(did), what, by, at: when(at) }).collect())
}

#[derive(Template)]
#[template(path = "music.html")]
struct MusicPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    settings: SettingsBlock,
    /// The Amp list.
    people: PeopleList,
    marks: Vec<Mark>,
}

/// The Amp list section's id.
const AMP_LIST: &str = "amp-list";

/// A grant's tag: a plan's source and its end; an operator's row only its
/// end, if any.
fn note(g: &crate::xrpc::handlers::music::Grant, now: DateTime<Utc>) -> String {
    let source = (g.source != "operator").then(|| g.source.clone());
    let end = g.expires_at.map(|at| format!("{} {}", if at > now { "until" } else { "ended" }, at.format("%Y-%m-%d")));
    source.into_iter().chain(end).collect::<Vec<_>>().join(" · ")
}

/// The Amp list, by current handle, oldest grant first.
async fn amp_list(state: &AdminState) -> Result<PeopleList, sqlx::Error> {
    let grants = crate::xrpc::handlers::music::grants(&state.pool).await?;
    let dids: Vec<String> = grants.iter().map(|g| g.did.clone()).collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    let now = Utc::now();
    let rows = grants.iter().map(|g| Person { did: g.did.clone(), handle: handles.get(&g.did).cloned(), note: note(g, now) }).collect();
    Ok(PeopleList {
        id: AMP_LIST,
        title: "Amp list".to_string(),
        help: "People who get Horizon Amp whatever 'Who gets Horizon Amp' says, except when it says 'Nobody', which ignores this list without emptying it. Music lists sync and Shared songs still need them to be members. Each add and remove is in the Audit log.".to_string(),
        empty: "Nobody is on the Amp list.".to_string(),
        add_action: "/admin/modules/music/amp/add",
        remove_action: "/admin/modules/music/amp/remove",
        rows,
    })
}

/// `GET /admin/modules/music`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::Music), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let mut marks = match marks(&state).await {
        Ok(m) => m,
        Err(e) => return super::internal_error(&state, &e),
    };
    // Whose and by whom, by handle.
    if let Err(e) = crate::admin::people::swap_dids(&state, marks.iter_mut().flat_map(|m| [&mut m.who, &mut m.by]).collect()).await {
        return super::internal_error(&state, &e);
    }
    let people = match amp_list(&state).await {
        Ok(p) => p,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(StatusCode::OK, &MusicPage { css: css(), nav: Some(Nav::page(&op, PageId::Music)), title: PageId::Music.page().name.to_string(), settings, people, marks })
}

/// A music action's form: the member (handle or DID), and the song or
/// the switch.
#[derive(Debug, Deserialize)]
pub struct MusicForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub song: String,
    /// `off` or `on`.
    #[serde(default)]
    pub sharing: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

fn ret(state: &AdminState, headers: &HeaderMap, form: &MusicForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), "/admin/modules/music")
}

/// `POST /admin/modules/music/remove-song`: one member's song is shared no
/// more; it stays in the member's own list.
pub async fn remove_song(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<MusicForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let typed = fields(&[("input", &form.input), ("song", &form.song)]);
    let song = form.song.trim().to_string();
    if song.is_empty() {
        return draft_back(&state, &op, &ret(&state, &headers, &form), typed, problem_with("song", "Enter the song's id."));
    }
    match super::members::account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::MusicRemoveSong { did, song }, ret(&state, &headers, &form)).await,
        Err(text) => draft_back(&state, &op, &ret(&state, &headers, &form), typed, problem_with("input", &text)),
    }
}

/// `POST /admin/modules/music/sharing`: one member's sharing off (kept off,
/// whatever it ticks) or on again.
pub async fn sharing(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<MusicForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let off = form.sharing != "on";
    match super::members::account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::MusicSharing { did, off }, ret(&state, &headers, &form)).await,
        Err(text) => draft_back(&state, &op, &ret(&state, &headers, &form), fields(&[("input", &form.input)]), problem_with("input", &text)),
    }
}

/// An Amp list form: a handle to add, or a row's DID to remove.
#[derive(Debug, Deserialize)]
pub struct AmpForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub did: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

fn amp_ret(state: &AdminState, headers: &HeaderMap, form: &AmpForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), "/admin/modules/music")
}

/// `POST /admin/modules/music/amp/add`: one person on the Amp list, by
/// handle (a DID is taken too); kept as the account's DID.
pub async fn amp_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<AmpForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    match super::members::account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::MusicGrant { did }, amp_ret(&state, &headers, &form)).await,
        Err(text) => draft_back(&state, &op, &amp_ret(&state, &headers, &form), fields(&[("input", &form.input)]), problem_with("input", &text)),
    }
}

/// `POST /admin/modules/music/amp/remove`: one row off the Amp list,
/// whatever wrote it.
pub async fn amp_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<AmpForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &amp_ret(&state, &headers, &form), fields(&[("did", &form.did)]), problem_with("input", "That row is not an account; reload the page."));
    }
    enqueue_back(&state, &op, &AdminCommand::MusicRevoke { did }, amp_ret(&state, &headers, &form)).await
}
