//! Reveal (Moderation) (`/admin/modules/aster`), Cairn Mod Reveal: what it
//! is; who may use it: the cairn team's Reveal holders (the label
//! service's and the Umbrae moderation labeler groups', each person once,
//! read only); then its settings (folded, the request limit). Reads are not
//! logged.

use std::net::SocketAddr;

use askama::Template;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};

use super::{Nav, css, render, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::pages::settings::OpenQuery;
use crate::admin::people::{PeopleList, Person};
use crate::admin::settings::view::{self, Place, SettingsBlock};

/// The cairn team drawer's id.
pub const CAIRN: &str = "aster-cairn";

/// One source's people as a drawer, by current handle
/// ([`crate::admin::people::handles`]). Read only: no add or remove
/// actions.
///
/// # Errors
///
/// Database errors.
pub async fn drawer(state: &AdminState, id: &'static str, title: &str, help: String, empty: String, dids: &[String]) -> Result<PeopleList, sqlx::Error> {
    let handles = crate::admin::people::handles(state, dids).await?;
    Ok(PeopleList {
        id,
        title: title.to_string(),
        help,
        empty,
        add_action: "",
        remove_action: "",
        rows: dids.iter().map(|did| Person { did: did.clone(), handle: handles.get(did).cloned(), note: String::new() }).collect(),
    })
}

/// Everyone the cairn team grants Reveal: the label service's holders,
/// then the Umbrae labeler groups', each person once, with no group named.
#[must_use]
pub fn cairn_rows(cairn: Option<Vec<String>>, extras: &[(i64, Vec<String>)]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for did in cairn.into_iter().flatten().chain(extras.iter().flat_map(|(_, h)| h.iter().cloned())) {
        if !out.contains(&did) {
            out.push(did);
        }
    }
    out
}

/// The cairn team drawer's words, while a label service is set: where its
/// holders come from and when they were read, what went wrong with the
/// last read, and what an empty list means, for `holders` with `name` the
/// label service's name and `prism` this Prism's DID.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn source_words(holders: &crate::aster::holders::RevealHolders, name: &str, prism: &str, now: DateTime<Utc>) -> Option<(String, Option<String>, String)> {
    use crate::aster::holders::outcome;

    holders.service()?;
    let copy = holders.copy();
    let source = match copy.as_ref().and_then(|c| c.fetched_at) {
        Some(t) => format!(
            "From {name}'s team (the Reveal permission), read {} ago. Managed in {name}: grant or remove the Reveal permission there.",
            crate::admin::health::minutes((now - t).num_seconds().max(0) as f64)
        ),
        None => format!("From {name}'s team (the Reveal permission): not read yet, so it grants nobody. Managed in {name}."),
    };
    let problem = copy.as_ref().filter(|c| !c.outcome.is_empty() && c.outcome != outcome::OK).map(|c| {
        let what = match c.outcome.as_str() {
            outcome::NOT_SERVED => format!("{name} does not serve its Reveal list"),
            outcome::REFUSED => format!("{name} does not know this Prism ({prism}) as its Prism: its operator sets `[prism] did`"),
            outcome::INVALID => format!("{name}'s answer did not check"),
            _ => format!("{name} did not answer"),
        };
        let then = if c.read() { "the last list read is used" } else { "it grants nobody" };
        match c.failing_since {
            Some(t) => format!("{what}, since {}: {then}.", when(t)),
            None => format!("{what}: {then}."),
        }
    });
    Some((source, problem, format!("Nobody on {name}'s team holds the Reveal permission.")))
}

#[derive(Template)]
#[template(path = "aster.html")]
struct AsterPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// Where the holders come from, while a label service is set.
    source: Option<String>,
    /// Who the cairn team grants Reveal (label service and Umbrae labeler
    /// groups), each once; read only.
    cairn: PeopleList,
    /// The last read of the label service's list, when it did not end well.
    read_problem: Option<String>,
    /// The request limit.
    settings: SettingsBlock,
}

/// `GET /admin/modules/aster`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let sections = view::sections_at(Place::Page(PageId::Aster), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let holders = state.health.aster_holders.clone().unwrap_or_default();
    let name = super::labels::label_service(&state).map_or_else(String::new, |s| s.name);
    let words = source_words(&holders, &name, &format!("did:web:{}", state.public_hostname), Utc::now());
    let (source, read_problem, empty) = match words {
        Some((source, problem, empty)) => (Some(source), problem, empty),
        None => (None, None, "Nobody on a cairn team holds the Reveal permission.".to_string()),
    };
    let help = "Managed in cairn: grant or remove the Reveal permission on the team there.".to_string();
    let cairn = match drawer(&state, CAIRN, "Reveal permission on cairn", help, empty, &cairn_rows(holders.cairn_holders(), &holders.extras())).await {
        Ok(d) => d,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(
        StatusCode::OK,
        &AsterPage { css: css(), nav: Some(Nav::page(&op, PageId::Aster)), title: PageId::Aster.page().name.to_string(), source, cairn, read_problem, settings },
    )
}
