//! Reveal (`/admin/modules/aster`): what it is, the listed moderators, its
//! settings (the moderators, how long the log is kept and, folded, the
//! request limit), then, folded at the foot, the last few reveals. The Audit page reads the same log through
//! [`recent_reveals`].

use std::net::SocketAddr;

use askama::Template;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use sqlx::PgPool;

use super::{Nav, css, render, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::view::{self, Place, SettingsBlock};

/// A row of the aster log, as the admin pages show it.
pub struct RevealRow {
    pub at: String,
    /// The moderator's stored handle, else its DID.
    pub who: String,
    pub uri: String,
    pub outcome: &'static str,
}

/// `(at, viewer DID, stored handle, subject URI, outcome)`.
type RevealTuple = (DateTime<Utc>, String, Option<String>, String, String);

/// The outcome in words.
fn outcome_words(outcome: &str) -> &'static str {
    match outcome {
        "shown" => "shown",
        "withheld" => "withheld by moderation",
        "invalid" => "not a post address",
        "deleted" => "deleted",
        "not-found" => "not found",
        "upstream-unavailable" => "other servers unavailable",
        "content-stripped" => "removed by another service",
        _ => "other",
    }
}

/// The newest `limit` rows, filtered by moderator (DID or stored handle)
/// and by author DID when given.
///
/// # Errors
///
/// Database errors.
pub async fn recent_reveals(pool: &PgPool, moderator: Option<&str>, author: Option<&str>, limit: i64) -> Result<Vec<RevealRow>, sqlx::Error> {
    let rows: Vec<RevealTuple> = sqlx::query_as(
        "SELECT v.at, v.viewer_did, a.handle, v.subject_uri, v.outcome FROM aster_views v LEFT JOIN dids ad ON ad.did = v.viewer_did LEFT JOIN actors a ON a.id = ad.id \
         WHERE ($1::text IS NULL OR v.viewer_did = $1 OR a.handle = $1) AND ($2::text IS NULL OR v.author_did = $2) \
         ORDER BY v.id DESC LIMIT $3",
    )
    .bind(moderator)
    .bind(author)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(at, did, handle, uri, outcome)| RevealRow { at: when(at), who: handle.unwrap_or(did), uri, outcome: outcome_words(&outcome) })
        .collect())
}

/// Reveals shown on the page, folded at its foot; the Audit page has the
/// rest.
pub const RECENT: i64 = 4;

/// A listed moderator: its stored handle (empty when Prism has none) and
/// DID.
pub struct ModeratorRow {
    pub handle: String,
    pub did: String,
}

/// The live `aster.moderators`, in list order, with stored handles.
///
/// # Errors
///
/// Database errors.
pub async fn moderators(pool: &PgPool, dids: &[String]) -> Result<Vec<ModeratorRow>, sqlx::Error> {
    let rows: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT d.did, a.handle FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(dids).fetch_all(pool).await?;
    let handles: std::collections::HashMap<String, Option<String>> = rows.into_iter().collect();
    Ok(dids
        .iter()
        .map(|did| ModeratorRow { handle: handles.get(did).cloned().flatten().unwrap_or_default(), did: did.clone() })
        .collect())
}

#[derive(Template)]
#[template(path = "aster.html")]
struct AsterPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    reveals: Vec<RevealRow>,
    /// How many reveals the fold holds at most.
    shown: i64,
    moderators: Vec<ModeratorRow>,
    /// The moderators, the log's days and the request limit.
    settings: SettingsBlock,
}

/// The moderators box written by stored handle, one per line, with the DID
/// where Prism stores no handle. The save maps those handles back to the
/// same accounts.
async fn handles_in_box(pool: &PgPool, settings: &mut SettingsBlock) -> Result<(), sqlx::Error> {
    for section in settings.everyday.iter_mut().chain(settings.advanced.iter_mut()) {
        for f in section.fields.iter_mut().filter(|f| f.key == "aster.moderators") {
            let dids: Vec<String> = f.value.lines().map(str::trim).filter(|l| !l.is_empty()).map(str::to_string).collect();
            let rows = moderators(pool, &dids).await?;
            f.value = rows.into_iter().map(|m| if m.handle.is_empty() { m.did } else { m.handle }).collect::<Vec<_>>().join("\n");
        }
    }
    Ok(())
}

/// `GET /admin/modules/aster`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::Aster), &state.settings.networks());
    let mut settings = match view::settings_block(&state, &op.csrf, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    if let Err(e) = handles_in_box(&state.pool, &mut settings).await {
        return super::internal_error(&state, &e);
    }
    let reveals = match recent_reveals(&state.pool, None, None, RECENT).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let listed = state.settings.live.load().aster_moderators.clone();
    let moderators = match moderators(&state.pool, &listed).await {
        Ok(m) => m,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(
        StatusCode::OK,
        &AsterPage { css: css(), nav: Some(Nav::page(&op, PageId::Aster)), title: PageId::Aster.page().name.to_string(), reveals, shown: RECENT, moderators, settings },
    )
}
