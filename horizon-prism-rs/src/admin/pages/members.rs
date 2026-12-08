//! Members (`/admin/members`, admin-ui design §6.2; membership design §8,
//! #735): the members with their readiness, the count against the limit,
//! auto-join and its hosts, and the denials. Add; remove and deny (confirmed
//! inline, Remove with "not a sanction"); allow. Per member (slice S5): sync again, ask Farsight to read again,
//! forget remembered blocks (typed) and clean up lists (typed). Handles
//! come from stored `actors` rows, so a page makes no outbound call.

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::{ConfirmPage, Hidden, Nav, Return, back_to, css, draft_back, enqueue_back, fields, problem, problem_with, render, see_other, typed_matches, typed_word, when, when_opt};
use crate::admin::AdminState;
use crate::admin::auth::{Need, Operator, require};
use crate::admin::menu::{PageId, lookup_href, with_params, without_params};
use crate::admin::settings::view::{self, SettingsBlock};
use crate::admin_executor::AdminCommand;

/// Members per page.
pub const PAGE: i64 = 100;

pub struct MemberRow {
    pub did: String,
    /// Look up's page for the account.
    pub lookup: String,
    pub handle: String,
    pub source: String,
    pub added: String,
    pub ready: String,
    pub first_ready: String,
    pub owner: bool,
    pub diverged: String,
    /// Its open inline confirmation: `remove` or `deny`; empty for none.
    pub asking: &'static str,
    /// The list with its Remove or Deny confirmation open.
    pub ask_remove: String,
    pub ask_deny: String,
}

pub struct DenialRow {
    pub did: String,
    pub handle: String,
    pub reason: String,
    pub by: String,
    pub at: String,
}

#[derive(Template)]
#[template(path = "members.html")]
struct MembersPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    rows: Vec<MemberRow>,
    denials: Vec<DenialRow>,
    total: i64,
    ready: i64,
    max_members: u64,
    auto_enroll: bool,
    patterns: String,
    page: i64,
    prev: Option<i64>,
    next: Option<i64>,
    /// Farsight is set up: offer "ask Farsight to read again".
    farsight: bool,
    /// Farsight's memory of blocks is on: offer "forget".
    memory: bool,
    /// Auto-join and the member limit.
    settings: SettingsBlock,
    /// A row's inline confirmation is open.
    asking: bool,
    /// The list with every confirmation closed: where No goes.
    here: String,
    /// The Deny form's confirmation: the account (by handle) and what was
    /// typed.
    deny_ask: Option<DenyAsk>,
}

/// The Deny form, sent once: its inline confirmation, with what was typed.
pub struct DenyAsk {
    pub did: String,
    pub who: String,
    pub reason: String,
}

/// Whether Farsight is set up, and whether its memory of blocks is on.
#[must_use]
pub fn farsight_flags(state: &AdminState) -> (bool, bool) {
    state
        .health
        .farsight
        .as_ref()
        .map_or((false, false), |f| (true, f.local_status().get("memory").is_some_and(serde_json::Value::is_object)))
}

#[derive(Debug, Deserialize)]
pub struct PageQuery {
    pub page: Option<i64>,
    /// `advanced` opens the settings' Advanced fold.
    pub open: Option<String>,
    /// The account whose inline confirmation is open, and which one
    /// (`remove` or `deny`).
    pub ask: Option<String>,
    pub act: Option<String>,
}

type MemberTuple = (String, Option<String>, String, DateTime<Utc>, Option<DateTime<Utc>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>, Option<String>);
type DenialTuple = (String, Option<String>, Option<String>, String, DateTime<Utc>);

/// `GET /admin/members`.
pub async fn page(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<PageQuery>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let page = q.page.unwrap_or(0).max(0);
    let read = async {
        let members: Vec<MemberTuple> = sqlx::query_as(
            "SELECT m.did, a.handle, m.source, m.added_at, m.ready_at, m.first_ready_at, s.diverged_since, \
                    (SELECT i.invited_by FROM member_invites i WHERE i.did = m.did AND i.member_added_at = m.added_at LIMIT 1) \
             FROM members m LEFT JOIN dids ad ON ad.did = m.did LEFT JOIN actors a ON a.id = ad.id LEFT JOIN sync_state s ON s.did = m.did \
             ORDER BY m.added_at, m.did LIMIT $1 OFFSET $2",
        )
        .bind(PAGE + 1)
        .bind(page * PAGE)
        .fetch_all(&state.pool)
        .await?;
        let counts: (i64, i64) = sqlx::query_as("SELECT count(*), count(*) FILTER (WHERE ready_at IS NOT NULL) FROM members")
            .fetch_one(&state.pool)
            .await?;
        let denials: Vec<DenialTuple> = sqlx::query_as(
            "SELECT d.did, a.handle, d.reason, d.denied_by, d.denied_at FROM member_denials d \
             LEFT JOIN dids ad ON ad.did = d.did LEFT JOIN actors a ON a.id = ad.id ORDER BY d.denied_at DESC, d.did",
        )
        .fetch_all(&state.pool)
        .await?;
        Ok::<_, sqlx::Error>((members, counts, denials))
    };
    let (mut members, (total, ready), denials) = match read.await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let has_next = members.len() > usize::try_from(PAGE).unwrap_or(usize::MAX);
    members.truncate(usize::try_from(PAGE).unwrap_or(usize::MAX));
    let here = with_params("/admin/members", &[("page", &page.to_string())]);
    let here = if page == 0 { "/admin/members".to_string() } else { here };
    let (ask, act) = (q.ask.as_deref().unwrap_or_default(), q.act.as_deref().unwrap_or_default());
    let snapshot = state.scope.read_guard().await;
    let mut rows: Vec<MemberRow> = members
        .into_iter()
        .map(|(did, handle, source, added, ready_at, first_ready, diverged, inviter)| MemberRow {
            asking: match act {
                "remove" if did == ask => "remove",
                "deny" if did == ask => "deny",
                _ => "",
            },
            ask_remove: with_params(&here, &[("ask", &did), ("act", "remove")]),
            ask_deny: with_params(&here, &[("ask", &did), ("act", "deny")]),
            owner: snapshot.is_owner(&did),
            handle: handle.unwrap_or_default(),
            source: crate::invites::source_words(&source, inviter.as_deref()),
            added: when(added),
            ready: when_opt(ready_at),
            first_ready: when_opt(first_ready),
            diverged: diverged.map(when).unwrap_or_default(),
            lookup: lookup_href(&did),
            did,
        })
        .collect();
    drop(snapshot);
    let mut denials: Vec<DenialRow> = denials
        .into_iter()
        .map(|(did, handle, reason, by, at)| DenialRow {
            did,
            handle: handle.unwrap_or_default(),
            reason: reason.unwrap_or_default(),
            by: if by == "cli" { "command line".to_string() } else { by },
            at: when(at),
        })
        .collect();
    // Every account by handle: the ones Prism stores none for looked up,
    // and who denied each by handle too.
    let shown = async {
        let pairs = rows.iter_mut().map(|r| (r.did.as_str(), &mut r.handle)).chain(denials.iter_mut().map(|d| (d.did.as_str(), &mut d.handle))).collect();
        crate::admin::people::fill(&state, pairs).await?;
        crate::admin::people::swap_dids(&state, denials.iter_mut().map(|d| &mut d.by).chain(rows.iter_mut().map(|r| &mut r.source)).collect()).await
    };
    if let Err(e) = shown.await {
        return super::internal_error(&state, &e);
    }
    let members = state.members();
    let patterns = if members.enroll_pds_patterns.is_empty() {
        "the servers of your own network".to_string()
    } else {
        members.enroll_pds_patterns.join(", ")
    };
    let (farsight, memory) = farsight_flags(&state);
    let sections = view::sections_at(view::Place::Page(PageId::Members), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    // The Deny form sent once: its confirmation, the account by handle.
    let deny_ask = match op.draft.as_ref().filter(|d| d.at.as_deref() == Some(DENY) && d.problems.is_empty() && d.value("ask") == Some("deny")) {
        Some(d) => {
            let did = d.value("did").unwrap_or_default().to_string();
            let mut who = String::new();
            if let Err(e) = crate::admin::people::fill(&state, vec![(did.as_str(), &mut who)]).await {
                return super::internal_error(&state, &e);
            }
            Some(DenyAsk { who: crate::admin::people::shown(&did, Some(&who)), reason: d.value("reason").unwrap_or_default().to_string(), did })
        }
        None => None,
    };
    render(
        StatusCode::OK,
        &MembersPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Members)),
            title: "Members".to_string(),
            rows,
            denials,
            total,
            ready,
            max_members: members.max_members,
            auto_enroll: members.auto_enroll,
            patterns,
            page,
            prev: (page > 0).then(|| page - 1),
            next: has_next.then_some(page + 1),
            farsight,
            memory,
            settings,
            asking: !act.is_empty() && !ask.is_empty(),
            here,
            deny_ask,
        },
    )
}

/// The Deny form's section.
const DENY: &str = "member-deny";

#[derive(Debug, Deserialize)]
pub struct AddForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    /// The page the form was on, and its section.
    pub back: Option<String>,
    pub at: Option<String>,
}

/// An account typed into a form: a DID as is, a handle resolved (both
/// ways) to its DID.
pub async fn account(state: &AdminState, input: &str) -> Result<String, String> {
    let input = input.trim().trim_start_matches('@');
    if input.starts_with("did:") {
        return if proto_blue::syntax::Did::is_valid(input) { Ok(input.to_string()) } else { Err("That is not a valid DID.".to_string()) };
    }
    let handle = input.to_ascii_lowercase();
    if !proto_blue::syntax::Handle::is_valid(&handle) {
        return Err("Enter a handle or a DID.".to_string());
    }
    state
        .identity
        .resolve_handle(&handle)
        .await
        .ok_or_else(|| "That handle could not be found, or does not point back to its account.".to_string())
}

/// `POST /admin/members/add`.
pub async fn add(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<AddForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    match account(&state, &form.input).await {
        Ok(did) => enqueue_back(&state, &op, &AdminCommand::MemberAdd { did }, Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), "/admin/members")).await,
        Err(text) => {
            let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), "/admin/members");
            draft_back(&state, &op, &ret, fields(&[("input", &form.input)]), problem_with("input", &text))
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct DidForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub did: String,
    pub confirm: Option<String>,
    pub typed: Option<String>,
    pub reason: Option<String>,
    /// Remove's "not a sanction" checkbox.
    pub not_sanction: Option<String>,
    /// The page the form was on, for Cancel and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// Where Cancel goes from a member action's confirmation.
fn back(state: &AdminState, headers: &HeaderMap, form: &DidForm) -> String {
    back_to(state, headers, form.back.as_deref(), "/admin/members")
}

/// Where a member action returns.
fn ret(state: &AdminState, headers: &HeaderMap, form: &DidForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), "/admin/members")
}

/// The refusal of a DID that is not one: the form again, with the DID
/// marked.
fn invalid_did(state: &AdminState, headers: &HeaderMap, op: &Operator, form: &DidForm) -> Option<Response> {
    (!proto_blue::syntax::Did::is_valid(&form.did)).then(|| {
        let typed = fields(&[("did", &form.did), ("reason", form.reason.as_deref().unwrap_or_default())]);
        draft_back(state, op, &ret(state, headers, form), typed, problem_with("did", "That is not a valid DID."))
    })
}

/// A typed action's two steps (§5.5): without `confirm=yes`, the
/// confirmation page; with it, the typed word must match, else the page
/// again with the problem. `Ok` once confirmed.
async fn confirmed(state: &AdminState, form: &DidForm, page: ConfirmPage) -> Result<(), Response> {
    let word = typed_word(state, &form.did).await.map_err(|e| super::internal_error(state, &e))?;
    let mut page = ConfirmPage { typed: Some(word.clone()), ..page };
    // The account by handle in the words.
    crate::admin::people::swap_dids(state, vec![&mut page.what]).await.map_err(|e| super::internal_error(state, &e))?;
    if form.confirm.as_deref() != Some("yes") {
        return Err(render(StatusCode::OK, &page));
    }
    if !typed_matches(&word, form.typed.as_deref()) {
        page.error = Some(format!("Type {word} exactly to confirm."));
        return Err(render(StatusCode::BAD_REQUEST, &page));
    }
    Ok(())
}

/// The list's return with no confirmation open.
fn closed(ret: Return) -> Return {
    Return { to: without_params(&ret.to, &["ask", "act"]), ..ret }
}

/// `POST /admin/members/remove`: without `confirm=yes`, back to the list
/// with the row's inline confirmation open (nothing is typed); with it,
/// `member remove`. `not_sanction` (the confirmation's checkbox) records
/// the removal as no sanction against whoever invited them.
pub async fn remove(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form) {
        return r;
    }
    let ret = closed(ret(&state, &headers, &form));
    if form.confirm.as_deref() != Some("yes") {
        return see_other(&ret.to, &[("ask", &form.did), ("act", "remove")], ret.at.as_deref());
    }
    let not_sanction = form.not_sanction.as_deref().is_some_and(|v| matches!(v, "1" | "on" | "yes"));
    enqueue_back(&state, &op, &AdminCommand::MemberRemove { did: form.did.clone(), not_sanction }, ret).await
}

/// `POST /admin/members/deny`: confirmed inline, as Remove is. From the
/// Deny form, the confirmation opens in its own section with what was
/// typed; from a row, in the row.
pub async fn deny(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form) {
        return r;
    }
    let reason = form.reason.as_deref().map(str::trim).filter(|r| !r.is_empty()).map(str::to_string);
    let ret = closed(ret(&state, &headers, &form));
    if form.confirm.as_deref() != Some("yes") {
        if ret.at.as_deref() == Some(DENY) {
            let typed = fields(&[("did", &form.did), ("reason", reason.as_deref().unwrap_or_default()), ("ask", "deny")]);
            return draft_back(&state, &op, &ret, typed, Vec::new());
        }
        return see_other(&ret.to, &[("ask", &form.did), ("act", "deny")], ret.at.as_deref());
    }
    enqueue_back(&state, &op, &AdminCommand::MemberDeny { did: form.did.clone(), reason }, ret).await
}

/// `POST /admin/members/resync`: sync the account again from its server (a
/// `backfill`, of a member's kind for a member). Nothing is deleted.
pub async fn resync(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form) {
        return r;
    }
    enqueue_back(&state, &op, &AdminCommand::Backfill { did: form.did.clone(), depth: None }, ret(&state, &headers, &form)).await
}

/// The refusal of a Farsight action on a Prism without Farsight.
fn no_farsight(state: &AdminState, headers: &HeaderMap, op: &Operator, form: &DidForm) -> Option<Response> {
    state.health.farsight.is_none().then(|| {
        draft_back(state, op, &ret(state, headers, form), Vec::new(), problem("Farsight is not set up on this Prism, so there is nothing to ask it."))
    })
}

/// `POST /admin/members/farsight-prime`: ask Farsight to read the account's
/// own blocks and lists again now, even if it read them lately. Nothing
/// here is deleted.
pub async fn farsight_prime(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form).or_else(|| no_farsight(&state, &headers, &op, &form)) {
        return r;
    }
    enqueue_back(&state, &op, &AdminCommand::FarsightPrime { did: form.did.clone(), force: true }, ret(&state, &headers, &form)).await
}

/// `POST /admin/members/farsight-forget` (typed: the member's handle):
/// delete the blocks Prism remembered from Farsight for this member.
pub async fn farsight_forget(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form).or_else(|| no_farsight(&state, &headers, &op, &form)) {
        return r;
    }
    let back = back(&state, &headers, &form);
    let page = ConfirmPage {
        css: css(),
        nav: Some(Nav::at(&op, &back)),
        back,
        title: "Forget remembered blocks".to_string(),
        what: format!(
            "Prism deletes the list blocks it remembered from Farsight for {}. While Farsight answers, nothing changes for them: Prism asks Farsight again as they read. While Farsight is down, those blocks are missing until it is back.",
            form.did
        ),
        undo: "This cannot be undone. Prism remembers blocks again as Farsight reports them.".to_string(),
        action: "/admin/members/farsight-forget".to_string(),
        csrf: op.csrf.clone(),
        hidden: vec![Hidden { name: "did".to_string(), value: form.did.clone() }],
        typed: None,
        button: "Forget".to_string(),
        error: None,
        at: crate::admin::menu::checked_at(form.at.as_deref()),
    };
    if let Err(r) = confirmed(&state, &form, page).await {
        return r;
    }
    enqueue_back(&state, &op, &AdminCommand::FarsightForget { did: form.did.clone() }, ret(&state, &headers, &form)).await
}

/// `POST /admin/members/lists-purge` (typed: the account's handle): delete
/// the account's list mutes and the lists it made, here only.
pub async fn lists_purge(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form) {
        return r;
    }
    let back = back(&state, &headers, &form);
    let page = ConfirmPage {
        css: css(),
        nav: Some(Nav::at(&op, &back)),
        back,
        title: "Clean up lists".to_string(),
        what: format!(
            "Prism deletes what it holds of {}'s lists: the lists they made, who is on them, their list blocks and their list mutes. Lists of other people that only they used are let go. Nothing is deleted from their own server.",
            form.did
        ),
        undo: "This cannot be undone here. Lists still on their server come back the next time Prism syncs them.".to_string(),
        action: "/admin/members/lists-purge".to_string(),
        csrf: op.csrf.clone(),
        hidden: vec![Hidden { name: "did".to_string(), value: form.did.clone() }],
        typed: None,
        button: "Clean up lists".to_string(),
        error: None,
        at: crate::admin::menu::checked_at(form.at.as_deref()),
    };
    if let Err(r) = confirmed(&state, &form, page).await {
        return r;
    }
    enqueue_back(&state, &op, &AdminCommand::ListsPurge { did: form.did.clone() }, ret(&state, &headers, &form)).await
}

/// `POST /admin/members/allow`: lifts a denial; adds nothing.
pub async fn allow(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<DidForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if let Some(r) = invalid_did(&state, &headers, &op, &form) {
        return r;
    }
    enqueue_back(&state, &op, &AdminCommand::MemberAllow { did: form.did.clone() }, ret(&state, &headers, &form)).await
}
