//! Invites (`/admin/invites`, under People): member invites, working in
//! place. The settings; when inviting was first turned on; the counts;
//! a member search; the members whose inviting is off; the members whose
//! invitees were sanctioned, by their direct counts.
//!
//! One member's view (`?did=`, from the search, the lists and Look up):
//! their current inviter, their allowance (or "not a member"), every code
//! with its state, their invitees from the history tree as an indented list
//! or an expandable chart (chosen on the page and remembered by this
//! browser; a box's invitees are fetched when it opens), the accountability
//! counts, and the log of invite actions. Every action is confirmed inline,
//! Confirm or No, and goes through the command queue, so it is in the Audit
//! log. People show by handle: the stored `actors` row, else the handle kept
//! when they redeemed, marked "(last known)"; a deleted account as "deleted
//! account" with its DID.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::header::{COOKIE, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::{Nav, Return, css, draft_back, enqueue_back, fields, problem, problem_with, render, see_other, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::{PageId, lookup_href, with_params, without_params};
use crate::admin::people::{PeopleList, Person};
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::admin_executor::AdminCommand;
use crate::admin_executor::commands::MAX_GRANT;
use crate::invites::{bank, code, lineage};

/// The page.
pub const INVITES: &str = "/admin/invites";
/// The member view's section.
pub const MEMBER: &str = "invites-member";
/// The cookie that remembers list or chart.
const VIEW_COOKIE: &str = "prism_invites_view";
/// The query names of an open confirmation.
const ASK: [&str; 4] = ["ask", "code", "n", "ns"];

/// One account in the tree or a list, as the page shows it.
pub struct NodeView {
    pub did: String,
    /// The handle, "handle (last known)", "deleted account" or "handle not
    /// found".
    pub name: String,
    pub deleted: bool,
    /// When it joined with the code.
    pub joined: String,
    /// member, removed, banned, taken down or deleted.
    pub state: &'static str,
    pub href: String,
    /// Its own invitees' fragment, for the chart.
    pub load: String,
    /// It invited anyone (the chart offers to open it).
    pub has_invitees: bool,
}

/// One token of the indented list: nested lists with no style attribute.
pub enum Line {
    Open,
    Item(NodeView),
    EndItem,
    Close,
}

/// A code of the member's.
pub struct CodeView {
    pub code: String,
    pub stored: String,
    pub state: &'static str,
    pub created: String,
    pub expires: String,
    pub used_by: String,
    pub open: bool,
}

/// An entry of the actions log.
pub struct ActionView {
    pub at: String,
    pub what: String,
    pub by: String,
    pub detail: String,
}

/// The member's view.
pub struct MemberView {
    pub did: String,
    pub name: String,
    pub lookup: String,
    pub member: bool,
    pub inviter: String,
    /// The allowance in words, or "not a member".
    pub allowance: String,
    pub reason: String,
    pub disabled: String,
    pub codes: Vec<CodeView>,
    pub chart: bool,
    pub lines: Vec<Line>,
    pub boxes: Vec<NodeView>,
    pub cut: bool,
    pub invited: i64,
    pub direct: i64,
    pub branch: i64,
    /// Current members below them: a removed account's branch can still
    /// be turned off while this is not 0.
    pub below: usize,
    pub actions: Vec<ActionView>,
    /// The open confirmation's words, its action and its fields.
    pub ask: Option<Ask>,
    /// The view with no confirmation open: where No goes.
    pub here: String,
    pub list_href: String,
    pub chart_href: String,
    /// Each action's confirmation.
    pub ask_disable: String,
    pub ask_enable: String,
    pub ask_branch: String,
    pub ask_branch_codes: String,
    pub ask_all: String,
    pub ask_deny: String,
    pub is_disabled: bool,
}

/// An open inline confirmation.
pub struct Ask {
    pub words: String,
    pub action: String,
    pub code: String,
    pub n: String,
    pub not_sanction: bool,
    pub danger: bool,
}

#[derive(Template)]
#[template(path = "invites.html")]
struct InvitesPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    enabled: bool,
    first_on: String,
    outstanding: i64,
    redeemed_week: i64,
    invited_members: i64,
    q: String,
    problem: Option<String>,
    /// A confirmation is open in the member's view.
    asking: bool,
    member: Option<MemberView>,
    disabled: PeopleList,
    flagged: Vec<(Person, i64, String)>,
    settings: SettingsBlock,
}

#[derive(Template)]
#[template(path = "invites_boxes.html")]
struct Boxes {
    boxes: Vec<NodeView>,
}

#[derive(Debug, Default, Deserialize)]
pub struct PageQuery {
    /// A handle or DID typed into the search.
    pub q: Option<String>,
    pub did: Option<String>,
    /// `list` or `chart`, remembered.
    pub view: Option<String>,
    pub ask: Option<String>,
    pub code: Option<String>,
    pub n: Option<String>,
    pub ns: Option<String>,
    /// `advanced` opens the settings' Advanced fold.
    pub open: Option<String>,
}

/// The member view's address.
#[must_use]
pub fn member_href(did: &str) -> String {
    with_params(INVITES, &[("did", did)])
}

/// A row's state for the boxes and the list.
fn row_state(r: &lineage::Row, deleted: bool, banned: &HashSet<String>, down: &HashSet<String>) -> &'static str {
    if deleted {
        "deleted"
    } else if banned.contains(&r.did) {
        "banned"
    } else if down.contains(&r.did) {
        "taken down"
    } else if r.ended_at.is_some() {
        "removed"
    } else {
        "member"
    }
}

/// The views of `rows`, by handle: the `actors` row first (and the kept
/// handle brought up to date with it), else the kept one "(last known)".
async fn node_views(state: &AdminState, rows: &[lineage::Row]) -> Result<Vec<NodeView>, sqlx::Error> {
    let dids: Vec<String> = rows.iter().map(|r| r.did.clone()).collect();
    let actors: Vec<(String, Option<String>, Option<String>)> =
        sqlx::query_as("SELECT d.did, a.handle, a.account_status FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(&dids).fetch_all(&state.pool).await?;
    let actors: HashMap<String, (Option<String>, bool)> = actors.into_iter().map(|(d, h, s)| (d, (h.filter(|h| !h.is_empty() && h != "handle.invalid"), s.as_deref() == Some("deleted")))).collect();
    let banned: HashSet<String> = sqlx::query_scalar("SELECT did FROM umbrae_bans WHERE did = ANY($1)").bind(&dids).fetch_all(&state.pool).await?.into_iter().collect();
    let down: HashSet<String> = sqlx::query_scalar(&format!("SELECT subject FROM takedowns WHERE subject = ANY($1) AND {}", crate::invites::TAKEN_DOWN))
        .bind(&dids)
        .fetch_all(&state.pool)
        .await?
        .into_iter()
        .collect();
    let parents: HashSet<String> = sqlx::query_scalar("SELECT DISTINCT invited_by FROM member_invites WHERE invited_by = ANY($1)").bind(&dids).fetch_all(&state.pool).await?.into_iter().collect();
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let (handle, status_deleted) = actors.get(&r.did).cloned().unwrap_or((None, false));
        let deleted = r.account_deleted_at.is_some() || status_deleted;
        let name = if deleted {
            "deleted account".to_string()
        } else if let Some(h) = &handle {
            if r.handle_at_redeem.as_deref() != Some(h.as_str()) {
                sqlx::query("UPDATE member_invites SET handle_at_redeem = $2 WHERE code = $1 AND account_deleted_at IS NULL").bind(&r.code).bind(h).execute(&state.pool).await?;
            }
            h.clone()
        } else if let Some(kept) = &r.handle_at_redeem {
            format!("{kept} (last known)")
        } else {
            crate::admin::people::NOT_FOUND.to_string()
        };
        out.push(NodeView {
            did: r.did.clone(),
            name,
            deleted,
            joined: when(r.redeemed_at),
            state: row_state(r, deleted, &banned, &down),
            href: member_href(&r.did),
            load: with_params(&format!("{INVITES}/children"), &[("did", &r.did)]),
            has_invitees: parents.contains(&r.did),
        })
    }
    Ok(out)
}

/// The history tree below `root` as nested lists, every lineage row a line,
/// cycle-safe and at most [`lineage::MAX_DEPTH`] deep.
async fn tree_lines(state: &AdminState, root: &str) -> Result<(Vec<Line>, bool), sqlx::Error> {
    let mut conn = state.pool.acquire().await?;
    let (tree, cut) = lineage::history_tree(&mut conn, root).await?;
    let inviters: Vec<String> = tree.into_iter().map(|n| n.did).collect();
    let rows: Vec<lineage::Row> = sqlx::query_as(&format!("SELECT {} FROM member_invites WHERE invited_by = ANY($1) ORDER BY redeemed_at, code", lineage::ROW_COLUMNS))
        .bind(&inviters)
        .fetch_all(&mut *conn)
        .await?;
    drop(conn);
    let views = node_views(state, &rows).await?;
    let mut children: HashMap<String, Vec<(usize, &lineage::Row)>> = HashMap::new();
    for (i, r) in rows.iter().enumerate() {
        children.entry(r.invited_by.clone()).or_default().push((i, r));
    }
    let mut views: Vec<Option<NodeView>> = views.into_iter().map(Some).collect();
    let mut lines = Vec::new();
    let mut seen = HashSet::from([root.to_string()]);
    // Depth first; an account already on the path is not walked again.
    fn walk(at: &str, depth: i32, children: &HashMap<String, Vec<(usize, &lineage::Row)>>, views: &mut [Option<NodeView>], seen: &mut HashSet<String>, lines: &mut Vec<Line>) {
        let Some(kids) = children.get(at) else { return };
        if depth > lineage::MAX_DEPTH {
            return;
        }
        lines.push(Line::Open);
        for (i, r) in kids {
            if let Some(v) = views[*i].take() {
                lines.push(Line::Item(v));
                if seen.insert(r.did.clone()) {
                    walk(&r.did, depth + 1, children, views, seen, lines);
                    seen.remove(&r.did);
                }
                lines.push(Line::EndItem);
            }
        }
        lines.push(Line::Close);
    }
    walk(root, 1, &children, &mut views, &mut seen, &mut lines);
    Ok((lines, cut))
}

/// The direct invitees of `did` as chart boxes.
async fn boxes(state: &AdminState, did: &str) -> Result<Vec<NodeView>, sqlx::Error> {
    let rows = lineage::invitees(&mut *state.pool.acquire().await?, did).await?;
    node_views(state, &rows).await
}

/// A code's state in a word.
fn code_state(used: bool, invalidated: bool, expired: bool) -> &'static str {
    match (used, invalidated, expired) {
        (true, _, _) => "used",
        (false, true, _) => "invalidated",
        (false, false, true) => "expired",
        _ => "unused",
    }
}

/// An action of the log in words.
fn action_words(kind: &str) -> String {
    match kind {
        "disabled" => "inviting turned off",
        "enabled" => "inviting turned on",
        "auto_disabled" => "inviting turned off by itself",
        "granted" => "bonus invites given",
        "invalidated" => "codes invalidated",
        "branch_disabled" => "inviting turned off for the branch",
        "removed_not_sanction" => "removed, not as a sanction",
        other => other,
    }
    .to_string()
}

type CodeTuple = (String, DateTime<Utc>, DateTime<Utc>, Option<String>, bool, bool);
type ActionTuple = (DateTime<Utc>, String, Option<String>, Option<String>);

/// The view of `did`.
#[allow(clippy::too_many_lines)]
async fn member_view(state: &AdminState, did: &str, q: &PageQuery, chart: bool) -> Result<MemberView, sqlx::Error> {
    let p = state.settings.live.load().invites;
    let status = bank::status(&state.pool, did, &p).await?;
    let mut conn = state.pool.acquire().await?;
    let row = lineage::current_row(&mut conn, did).await?;
    let direct = lineage::direct_count(&mut conn, did).await?;
    let branch = lineage::branch_count(&mut conn, did).await?;
    let invited = lineage::invitee_count(&mut conn, did).await?;
    let (current, cut) = lineage::current_tree(&mut conn, did).await?;
    let codes: Vec<CodeTuple> = sqlx::query_as(
        "SELECT code, created_at, expires_at, used_by, invalidated_at IS NOT NULL, credited_at IS NOT NULL OR expires_at <= now() \
         FROM invite_codes WHERE owner_did = $1 ORDER BY created_at DESC, code LIMIT 100",
    )
    .bind(did)
    .fetch_all(&mut *conn)
    .await?;
    let actions: Vec<ActionTuple> = sqlx::query_as("SELECT at, kind, by, detail FROM member_invite_actions WHERE did = $1 ORDER BY at DESC, id DESC LIMIT 50")
        .bind(did)
        .fetch_all(&mut *conn)
        .await?;
    drop(conn);
    let (member, allowance, reason, rights) = match status {
        Ok(s) => {
            let next = s.allowance.next_at.map(|t| format!(", the next on {}", when(t))).unwrap_or_default();
            let words = format!("{} held (at most {} earned){next}", s.allowance.available, s.allowance.max_unused);
            (true, words, s.reason.map(reason_words).unwrap_or_default(), Some(s.rights))
        }
        Err(rights) => (false, "not a member".to_string(), String::new(), rights),
    };
    let disabled = match rights.as_ref().and_then(|r| r.disabled_at.map(|at| (at, r.disabled_auto, r.disabled_by.clone()))) {
        None => String::new(),
        Some((at, true, _)) => format!("Inviting is off for them since {}, turned off by itself.", when(at)),
        Some((at, false, by)) => format!("Inviting is off for them since {}, by {}.", when(at), by.as_deref().map_or("an operator".to_string(), by_words)),
    };
    let mut name = String::new();
    crate::admin::people::fill(state, vec![(did, &mut name)]).await?;
    let here = without_params(&member_href(did), &ASK);
    let mut inviter = row.map_or_else(String::new, |r| r.invited_by);
    let mut codes: Vec<CodeView> = codes
        .into_iter()
        .map(|(c, created, expires, used_by, invalidated, expired)| CodeView {
            code: code::shown(&c),
            state: code_state(used_by.is_some(), invalidated, expired),
            open: used_by.is_none() && !invalidated && !expired,
            stored: c,
            created: when(created),
            expires: when(expires),
            used_by: used_by.unwrap_or_default(),
        })
        .collect();
    let mut actions: Vec<ActionView> = actions
        .into_iter()
        .map(|(at, kind, by, detail)| ActionView {
            at: when(at),
            what: action_words(&kind),
            by: by.as_deref().map_or_else(String::new, by_words),
            detail: detail.unwrap_or_default(),
        })
        .collect();
    let texts = std::iter::once(&mut inviter)
        .chain(codes.iter_mut().map(|c| &mut c.used_by))
        .chain(actions.iter_mut().flat_map(|a| [&mut a.by, &mut a.detail]))
        .collect();
    crate::admin::people::swap_dids(state, texts).await?;
    let (lines, boxes, history_cut) = if chart {
        (Vec::new(), boxes(state, did).await?, false)
    } else {
        let (lines, c) = tree_lines(state, did).await?;
        (lines, Vec::new(), c)
    };
    let shown = if name.is_empty() { did.to_string() } else { name.clone() };
    let ask = q.ask.as_deref().and_then(|a| {
        let count = current.len();
        let cut_words = if cut { " (tree cut at depth 64)" } else { "" };
        let later = "People who join later with codes already out are not covered unless those codes are invalidated.";
        let (words, danger) = match a {
            "disable" => (format!("Turn off inviting for {shown}? Their unused codes still work unless you invalidate them."), true),
            "enable" => (format!("Turn inviting back on for {shown}?"), false),
            "branch" => (format!("Turn off inviting for {shown} and everyone below them now: {count} account{}{cut_words}? {later}", if count == 1 { "" } else { "s" }), true),
            "branch-codes" => (format!("Turn off inviting for {shown} and everyone below them now, {count} account{}{cut_words}, and invalidate all their unused codes? {later}", if count == 1 { "" } else { "s" }), true),
            "invalidate" => (format!("Invalidate the code {}?", code::shown(q.code.as_deref().unwrap_or_default())), true),
            "invalidate-all" => (format!("Invalidate all of {shown}'s unused codes?"), true),
            "grant" => (format!("Give {shown} {} bonus invites?", q.n.as_deref().unwrap_or("0")), false),
            "remove" if q.ns.as_deref() == Some("1") => (format!("Remove {shown} as a member, not as a sanction? Their unused codes are invalidated."), true),
            "remove" => (format!("Remove {shown} as a member? Their unused codes are invalidated, and it counts against whoever invited them."), true),
            "deny" => (format!("Remove {shown} and deny them? No code can bring them back until the denial is lifted."), true),
            _ => return None,
        };
        let member_only = matches!(a, "grant" | "invalidate" | "invalidate-all" | "remove" | "deny");
        (member || !member_only).then(|| Ask {
            words,
            action: a.to_string(),
            code: q.code.clone().unwrap_or_default(),
            n: q.n.clone().unwrap_or_default(),
            not_sanction: q.ns.as_deref() == Some("1"),
            danger,
        })
    });
    let asking = |a: &str| with_params(&here, &[("ask", a)]);
    Ok(MemberView {
        did: did.to_string(),
        name,
        lookup: lookup_href(did),
        member,
        inviter,
        allowance,
        reason,
        is_disabled: rights.as_ref().is_some_and(|r| r.disabled_at.is_some()),
        disabled,
        codes,
        chart,
        lines,
        boxes,
        cut: cut || history_cut,
        invited,
        direct,
        branch,
        below: current.iter().filter(|n| n.did != did).count(),
        actions,
        ask,
        list_href: with_params(&here, &[("view", "list")]),
        chart_href: with_params(&here, &[("view", "chart")]),
        ask_disable: asking("disable"),
        ask_enable: asking("enable"),
        ask_branch: asking("branch"),
        ask_branch_codes: asking("branch-codes"),
        ask_all: asking("invalidate-all"),
        ask_deny: asking("deny"),
        here,
    })
}

/// A reason word in plain words.
fn reason_words(r: &'static str) -> String {
    match r {
        "switch_off" => "Invites are off on this Prism.",
        "disabled" => "Inviting is off for them.",
        "not_ready" => "They cannot invite until their account is ready.",
        "taken_down" => "They are taken down here, so they cannot invite and their codes are refused.",
        "banned" => "They are banned from Umbrae, so they cannot invite and their codes are refused.",
        other => other,
    }
    .to_string()
}

/// Who did something, in words (an operator's DID is shown by handle
/// later).
fn by_words(by: &str) -> String {
    match by {
        "cli" => "the command line".to_string(),
        crate::invites::SYSTEM_AUTO => "Prism, by itself".to_string(),
        other => other.to_string(),
    }
}

/// The chart or the list, from the query, else the cookie.
fn chosen_view(headers: &HeaderMap, q: &PageQuery) -> (bool, bool) {
    if let Some(v) = q.view.as_deref().filter(|v| matches!(*v, "list" | "chart")) {
        return (v == "chart", true);
    }
    let cookie = headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|c| c.trim().split_once('='))
        .find(|(k, _)| *k == VIEW_COOKIE)
        .map(|(_, v)| v.to_string());
    (cookie.as_deref() == Some("chart"), false)
}

/// `GET /admin/invites`.
#[allow(clippy::too_many_lines)]
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<PageQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let (chart, remember) = chosen_view(&headers, &q);
    let typed = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    let (did, problem) = match (&q.did, &typed) {
        (Some(d), _) if proto_blue::syntax::Did::is_valid(d) => (Some(d.clone()), None),
        (Some(_), _) => (None, Some("That is not a valid DID.".to_string())),
        (None, Some(t)) => match super::members::account(&state, t).await {
            Ok(d) => (Some(d), None),
            Err(text) => (None, Some(text)),
        },
        (None, None) => (None, None),
    };
    let read = async {
        let first_on = {
            let mut conn = state.pool.acquire().await?;
            bank::first_enabled(&mut conn).await?
        };
        let outstanding = crate::invites::outstanding(&state.pool).await?;
        let (week, invited): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM member_invites WHERE redeemed_at > now() - interval '7 days'), \
                    (SELECT count(*) FROM members m JOIN member_invites i ON i.did = m.did AND i.member_added_at = m.added_at)",
        )
        .fetch_one(&state.pool)
        .await?;
        let off: Vec<(String, bool)> = sqlx::query_as("SELECT did, disabled_auto FROM member_invite_rights WHERE disabled_at IS NOT NULL ORDER BY disabled_at DESC, did LIMIT 1000")
            .fetch_all(&state.pool)
            .await?;
        let flagged: Vec<(String, i64)> = sqlx::query_as(
            "SELECT i.invited_by, count(DISTINCT i.did) FROM member_invites i \
             WHERE EXISTS (SELECT 1 FROM member_invite_events e WHERE e.did = i.did AND e.at >= i.redeemed_at AND (i.ended_at IS NULL OR e.at <= i.ended_at)) \
             GROUP BY i.invited_by ORDER BY count(DISTINCT i.did) DESC, i.invited_by LIMIT 100",
        )
        .fetch_all(&state.pool)
        .await?;
        let member = match &did {
            Some(d) => Some(member_view(&state, d, &q, chart).await?),
            None => None,
        };
        Ok::<_, sqlx::Error>((first_on, outstanding, week, invited, off, flagged, member))
    };
    let (first_on, outstanding, redeemed_week, invited_members, off, flagged, member) = match read.await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let dids: Vec<String> = off.iter().map(|(d, _)| d.clone()).chain(flagged.iter().map(|(d, _)| d.clone())).collect();
    let handles = match crate::admin::people::handles(&state, &dids).await {
        Ok(h) => h,
        Err(e) => return super::internal_error(&state, &e),
    };
    let disabled = PeopleList {
        id: "invites-disabled",
        title: "Inviting turned off".to_string(),
        help: "Members, and accounts ready to rejoin, whose inviting is off. Open one from the search to turn it back on.".to_string(),
        empty: "Nobody's inviting is turned off.".to_string(),
        add_action: "",
        remove_action: "",
        rows: off.into_iter().map(|(d, auto)| Person { handle: handles.get(&d).cloned(), did: d, note: if auto { "by itself".to_string() } else { String::new() } }).collect(),
    };
    let flagged = flagged.into_iter().map(|(d, n)| (Person { handle: handles.get(&d).cloned(), note: String::new(), did: d.clone() }, n, member_href(&d))).collect();
    let sections = view::sections_at(Place::Page(PageId::Invites), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let mut response = render(
        StatusCode::OK,
        &InvitesPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Invites)),
            title: "Invites".to_string(),
            enabled: state.settings.live.load().invites.enabled,
            first_on: first_on.map(when).unwrap_or_default(),
            outstanding,
            redeemed_week,
            invited_members,
            q: typed.unwrap_or_default(),
            problem,
            asking: member.as_ref().is_some_and(|m| m.ask.is_some()),
            member,
            disabled,
            flagged,
            settings,
        },
    );
    if remember {
        let value = format!("{VIEW_COOKIE}={}; Path={INVITES}; Max-Age=31536000; SameSite=Strict; Secure; HttpOnly", if chart { "chart" } else { "list" });
        if let Ok(v) = HeaderValue::try_from(value) {
            response.headers_mut().append(SET_COOKIE, v);
        }
    }
    response
}

#[derive(Debug, Default, Deserialize)]
pub struct ChildrenQuery {
    #[serde(default)]
    pub did: String,
}

/// `GET /admin/invites/children?did=`: one chart box's invitees, Prism's
/// own markup, for the admin script to put inside the box.
pub async fn children(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<ChildrenQuery>) -> Response {
    if let Err(response) = require(&state, &headers, peer, Need::Page, None).await {
        return response;
    }
    if !proto_blue::syntax::Did::is_valid(&q.did) {
        return super::not_found().await;
    }
    match boxes(&state, &q.did).await {
        Ok(b) => render(StatusCode::OK, &Boxes { boxes: b }),
        Err(e) => super::internal_error(&state, &e),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ActForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub did: String,
    #[serde(default)]
    pub action: String,
    pub code: Option<String>,
    pub n: Option<String>,
    pub not_sanction: Option<String>,
    pub confirm: Option<String>,
    pub back: Option<String>,
    pub at: Option<String>,
}

/// `POST /admin/invites/act`: one action on a member. Without
/// `confirm=yes` it returns to the view with the action's inline
/// confirmation open; nothing is typed. With it, the command is queued and
/// its outcome shown where it was done. Grant and the code actions are
/// refused for an account that is not a member, on the page, as typed.
pub async fn act(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<ActForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let fallback = if proto_blue::syntax::Did::is_valid(&form.did) { member_href(&form.did) } else { INVITES.to_string() };
    let mut ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), &fallback);
    ret.to = without_params(&ret.to, &ASK);
    let typed = fields(&[("did", &form.did), ("action", &form.action), ("n", form.n.as_deref().unwrap_or_default())]);
    if !proto_blue::syntax::Did::is_valid(&form.did) {
        return draft_back(&state, &op, &ret, typed, problem("That is not a valid DID."));
    }
    let is_member: bool = match sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(&form.did).fetch_one(&state.pool).await {
        Ok(m) => m,
        Err(e) => return super::internal_error(&state, &e),
    };
    let did = form.did.clone();
    let code = form.code.as_deref().and_then(code::normalize);
    let count = form.n.as_deref().map(str::trim).and_then(|n| n.parse::<u32>().ok()).filter(|n| (1..=MAX_GRANT).contains(n));
    let not_sanction = form.not_sanction.as_deref().is_some_and(|v| v == "1" || v == "on" || v == "yes");
    let cmd = match form.action.as_str() {
        "disable" => AdminCommand::InvitesSet { did, off: true },
        "enable" => AdminCommand::InvitesSet { did, off: false },
        "grant" | "invalidate" | "invalidate-all" | "remove" | "deny" if !is_member => {
            return draft_back(&state, &op, &ret, typed, problem("That account is not a member, so only turning inviting off or on, for them or their branch, applies to it."));
        }
        "grant" => match count {
            Some(count) => AdminCommand::InvitesGrant { did, count },
            None => return draft_back(&state, &op, &ret, typed, problem_with("n", &format!("Give 1 to {MAX_GRANT} invites."))),
        },
        "invalidate" => match &code {
            Some(c) => AdminCommand::InvitesInvalidate { did, code: Some(c.clone()) },
            None => return draft_back(&state, &op, &ret, typed, problem("That is not one of their codes.")),
        },
        "invalidate-all" => AdminCommand::InvitesInvalidate { did, code: None },
        "branch" => AdminCommand::InvitesDisableBranch { did, codes: false },
        "branch-codes" => AdminCommand::InvitesDisableBranch { did, codes: true },
        "remove" => AdminCommand::MemberRemove { did, not_sanction },
        "deny" => AdminCommand::MemberDeny { did, reason: None },
        _ => return draft_back(&state, &op, &ret, typed, problem("That is not an action of this page.")),
    };
    if form.confirm.as_deref() != Some("yes") {
        let mut pairs: Vec<(&str, String)> = vec![("did", form.did.clone()), ("ask", form.action.clone())];
        if let Some(c) = &code {
            pairs.push(("code", c.clone()));
        }
        if let Some(n) = count {
            pairs.push(("n", n.to_string()));
        }
        if not_sanction {
            pairs.push(("ns", "1".to_string()));
        }
        let pairs: Vec<(&str, &str)> = pairs.iter().map(|(k, v)| (*k, v.as_str())).collect();
        return see_other(&ret.to, &pairs, ret.at.as_deref());
    }
    // A removed member has no view of their own to come back to but this.
    enqueue_back(&state, &op, &cmd, ret).await
}

/// Look up's line for an account: who invited it, how many it invited, and
/// how many of those were sanctioned; `None` when it has no lineage.
///
/// # Errors
///
/// Database errors.
pub async fn lookup_facts(state: &AdminState, did: &str) -> Result<Vec<(&'static str, String)>, sqlx::Error> {
    let mut conn = state.pool.acquire().await?;
    let inviter = lineage::current_row(&mut conn, did).await?.map(|r| r.invited_by);
    let invited = lineage::invitee_count(&mut conn, did).await?;
    let direct = lineage::direct_count(&mut conn, did).await?;
    let mut out = Vec::new();
    if let Some(by) = inviter {
        out.push(("Invited by", by));
    }
    if invited > 0 || direct > 0 {
        out.push(("Invited", format!("{invited} account{}, {direct} of them sanctioned while members", if invited == 1 { "" } else { "s" })));
    }
    Ok(out)
}
