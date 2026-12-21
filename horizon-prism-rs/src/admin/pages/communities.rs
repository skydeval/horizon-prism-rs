//! Bans · Refract, its Communities tab (`/admin/communities`): first the
//! operator's own bans (`host_bans`), then a page break and Refract: the
//! accounts Prism keeps serving because a listed community still hosts
//! them after Bluesky took them down.
//!
//! - The feature switch `refract.enabled`, and each community with its
//!   fields and the counts of its accounts by state.
//! - Add, edit, enable, disable and remove a community. Every change saves
//!   `refract.communities` as one whole value through `settings set`, so
//!   the executor validates the whole configuration and the settings
//!   history records it; the Refract config task applies it.
//! - A change that would make restored accounts pending removal (the
//!   switch off, a community disabled, removed, or given other servers)
//!   says how many first and asks for confirmation.
//! - Its settings: visitors' own likes, and, folded, Refract's request
//!   limit.
//! - The Pending ends tab (`/admin/communities/pending`): pending ends with
//!   Keep and Release (`refract keep`/`unkeep`).

use std::collections::HashMap;
use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde::Deserialize;
use serde_json::Value;

use super::{Confirm, Nav, Return, back_to, confirmed, css, enqueue_back, hidden_field, render};
use crate::admin::AdminState;
use crate::admin::auth::{Need, Operator, require};
use crate::admin::menu::{PageId, Tab};
use crate::admin::pages::settings::OpenQuery;
use crate::admin::settings::store::Change;
use crate::admin::settings::view::{self as settings_view, Place, SettingsBlock};
use crate::admin_executor::AdminCommand;
use crate::config::{LabelSource, RefractCommunity, default_gone_labels};

const ENABLED: &str = "refract.enabled";
const LIST: &str = "refract.communities";
const STATES: [&str; 5] = ["restored", "grace", "candidate", "ending", "rejected"];

/// One community as the page shows and edits it.
pub struct CommunityView {
    pub name: String,
    pub tier: u8,
    pub patterns: String,
    pub appview: String,
    pub labeler: String,
    pub source: String,
    pub gone: String,
    pub enabled: bool,
    /// The servers and gone labels one by one, each a chip.
    pub pattern_list: Vec<String>,
    pub gone_list: Vec<String>,
    /// The labeler DID shortened for the table (the full one in its title).
    pub labeler_short: String,
    /// Accounts by state, in [`STATES`]' order, each linked to its list.
    pub counts: Vec<Count>,
    /// Its edit card's fields: as stored, or as typed in a refused save.
    pub form: CardForm,
}

/// A community's form as it shows: every field as text.
#[derive(Debug, Clone, Default)]
pub struct CardForm {
    pub name: String,
    pub tier: String,
    pub patterns: String,
    pub appview: String,
    pub labeler: String,
    pub source: String,
    pub gone: String,
    pub enabled: bool,
}

impl CardForm {
    /// The form as a refused save sent it.
    fn typed(d: &crate::admin::auth::Draft) -> Self {
        let v = |k: &str| d.value(k).unwrap_or_default().to_string();
        Self {
            name: v("name"),
            tier: v("tier"),
            patterns: v("pds_patterns"),
            appview: v("appview_network"),
            labeler: v("labeler_did"),
            source: v("label_source"),
            gone: v("gone_labels"),
            enabled: d.value("enabled").is_some(),
        }
    }
}

/// One community's accounts in one state.
pub struct Count {
    pub n: i64,
    pub state: &'static str,
    pub href: String,
}

/// A long DID shortened to its method, its first four and last four
/// characters: `did:plc:cccc…cccc`.
#[must_use]
pub fn short_did(did: &str) -> String {
    let Some((method, id)) = did.strip_prefix("did:").and_then(|r| r.split_once(':')) else {
        return did.to_string();
    };
    let chars: Vec<char> = id.chars().collect();
    if chars.len() <= 12 {
        return did.to_string();
    }
    let head: String = chars[..4].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("did:{method}:{head}…{tail}")
}

/// Accounts of a community no longer listed.
pub struct Unlisted {
    pub name: String,
    pub count: i64,
}

/// A pending end (§4.6).
pub struct PendingView {
    pub scope: String,
    pub since: String,
    pub ends: String,
    pub keep: bool,
    pub dids: i64,
}

/// `app.toml` changed under a value saved on this page: what it says now.
pub struct FileChange {
    pub key: &'static str,
    pub what: &'static str,
    pub file: String,
    pub version: i64,
}

#[derive(Template)]
#[template(path = "communities.html")]
struct CommunitiesPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    enabled: bool,
    communities: Vec<CommunityView>,
    /// How many pending ends there are; the Pending ends tab lists them.
    pending: i64,
    unlisted: Vec<Unlisted>,
    file_changes: Vec<FileChange>,
    /// The add form: empty, or as typed in a refused add.
    adding: CardForm,
    /// Visitors' own likes, and Refract's request limit.
    settings: SettingsBlock,
    /// The operator's own bans, above the page break.
    bans: super::host_bans::BansSections,
    add: super::host_bans::AddForm,
}

/// A returning account's Ban: the account to put in the ban form.
#[derive(Deserialize, Default)]
pub struct BanQuery {
    ban: Option<String>,
}

#[derive(Template)]
#[template(path = "refract_pending.html")]
struct PendingPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    pending: Vec<PendingView>,
}

/// This page's two settings whose `app.toml` value changed under the saved
/// one. Only keeping the saved value is offered here: taking the file's can
/// end restored accounts, so it goes through the list's own edits and their
/// confirmation.
async fn file_changes(state: &AdminState) -> Result<Vec<FileChange>, sqlx::Error> {
    let rows = crate::admin::settings::store::rows(&state.pool).await?;
    Ok([(ENABLED, "Keep these accounts"), (LIST, "Communities")]
        .into_iter()
        .filter_map(|(key, what)| {
            let row = rows.iter().find(|r| r.key == key && r.file_notice)?;
            let file = row.file_value.as_ref().and_then(|f| f.get("value")).cloned().unwrap_or(Value::Null);
            let file = match &file {
                Value::Bool(on) => if *on { "on" } else { "off" }.to_string(),
                Value::Array(list) if list.is_empty() => "no communities".to_string(),
                Value::Array(list) => list.iter().filter_map(|c| c.get("name").and_then(Value::as_str)).collect::<Vec<_>>().join(", "),
                Value::Null => "nothing".to_string(),
                other => other.to_string(),
            };
            Some(FileChange { key, what, file, version: row.version })
        })
        .collect())
}

/// The value `serve` runs with, and the saved row's version.
fn running(state: &AdminState) -> (bool, Vec<RefractCommunity>) {
    let live = state.settings.live.load();
    (live.refract_enabled, live.refract_communities.clone())
}

async fn version(state: &AdminState, key: &str) -> Result<i64, sqlx::Error> {
    crate::cli::commands::settings::version(&state.pool, key).await
}

/// Accounts by community and state.
async fn counts(state: &AdminState) -> Result<HashMap<(String, String), i64>, sqlx::Error> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as("SELECT community, state, count(*) FROM refract_dids GROUP BY community, state").fetch_all(&state.pool).await?;
    Ok(rows.into_iter().map(|(c, s, n)| ((c, s), n)).collect())
}

/// Restored accounts (`restored` or `grace`), of `community` or of all.
async fn restored(state: &AdminState, community: Option<&str>) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM refract_dids WHERE state IN ('restored', 'grace') AND ($1::text IS NULL OR community = $1)")
        .bind(community)
        .fetch_one(&state.pool)
        .await
}

fn view(c: &RefractCommunity, counts: &HashMap<(String, String), i64>) -> CommunityView {
    CommunityView {
        name: c.name.clone(),
        tier: c.tier,
        patterns: c.pds_patterns.join(", "),
        appview: c.appview_network.clone().unwrap_or_default(),
        labeler: c.labeler_did.clone().unwrap_or_default(),
        labeler_short: c.labeler_did.as_deref().map(short_did).unwrap_or_default(),
        source: c.label_source.map(LabelSource::as_str).unwrap_or_default().to_string(),
        gone: c.gone_labels.join(", "),
        enabled: c.enabled,
        pattern_list: c.pds_patterns.clone(),
        gone_list: c.gone_labels.clone(),
        form: CardForm {
            name: c.name.clone(),
            tier: c.tier.to_string(),
            patterns: c.pds_patterns.join(", "),
            appview: c.appview_network.clone().unwrap_or_default(),
            labeler: c.labeler_did.clone().unwrap_or_default(),
            source: c.label_source.map(LabelSource::as_str).unwrap_or_default().to_string(),
            gone: c.gone_labels.join(", "),
            enabled: c.enabled,
        },
        counts: STATES
            .iter()
            .map(|s| Count {
                n: counts.get(&(c.name.clone(), (*s).to_string())).copied().unwrap_or(0),
                state: s,
                href: super::refract::link(s, &c.name, 0),
            })
            .collect(),
    }
}

/// `GET /admin/communities`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<OpenQuery>, Query(b): Query<BanQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let prefill = b.ban.filter(|d| proto_blue::syntax::Did::is_valid(d));
    let bans = match super::host_bans::bans_sections(&state, &op, prefill.as_deref()).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let (enabled, list) = running(&state);
    let counts = match counts(&state).await {
        Ok(c) => c,
        Err(e) => return super::internal_error(&state, &e),
    };
    let pending = match super::refract::pending_count(&state).await {
        Ok(n) => n,
        Err(e) => return super::internal_error(&state, &e),
    };
    let sections = settings_view::sections_at(Place::Page(PageId::Communities), &state.settings.networks());
    let settings = match settings_view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let mut unlisted: Vec<Unlisted> = Vec::new();
    for ((community, _), n) in &counts {
        if !list.iter().any(|c| &c.name == community) {
            match unlisted.iter_mut().find(|u| &u.name == community) {
                Some(u) => u.count += n,
                None => unlisted.push(Unlisted { name: community.clone(), count: *n }),
            }
        }
    }
    unlisted.sort_by(|a, b| a.name.cmp(&b.name));
    // A refused add or edit comes back as typed, in its own card.
    let draft = op.draft.as_ref().filter(|d| d.at.as_deref() == Some("refract-list"));
    let file_changes = match file_changes(&state).await {
        Ok(f) => f,
        Err(e) => return super::internal_error(&state, &e),
    };
    render(
        StatusCode::OK,
        &CommunitiesPage {
            css: css(),
            nav: Some(Nav::tab_with(&op, Tab::Communities, pending)),
            title: "Bans".to_string(),
            enabled,
            communities: list
                .iter()
                .map(|c| {
                    let mut v = view(c, &counts);
                    if let Some(d) = draft.filter(|d| d.value("original") == Some(c.name.as_str())) {
                        v.form = CardForm::typed(d);
                    }
                    v
                })
                .collect(),
            pending,
            unlisted,
            file_changes,
            adding: draft
                .filter(|d| d.value("original").unwrap_or_default().is_empty())
                .map_or_else(|| CardForm { tier: "1".to_string(), enabled: true, ..CardForm::default() }, CardForm::typed),
            settings,
            add: super::host_bans::AddForm::of(&op),
            bans,
        },
    )
}

/// `GET /admin/communities/pending`: the pending ends, each kept or
/// released here.
pub async fn pending_page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let pending = match super::refract::pending(&state).await {
        Ok(p) => p,
        Err(e) => return super::internal_error(&state, &e),
    };
    let n = i64::try_from(pending.len()).unwrap_or(i64::MAX);
    render(
        StatusCode::OK,
        &PendingPage {
            css: css(),
            nav: Some(Nav::tab_with(&op, Tab::Pending, n)),
            title: PageId::Communities.page().name.to_string(),
            pending,
        },
    )
}

/// A refused change: again on its page, as typed, the problem said.
fn refuse(state: &AdminState, op: &Operator, ret: &Return, typed: Vec<(String, String)>, problems: Vec<(Option<String>, String)>) -> Response {
    super::draft_back(state, op, ret, typed, problems)
}

/// Save the whole list (and nothing else) as one `settings set`.
async fn save_list(state: &AdminState, op: &Operator, list: &[RefractCommunity], ret: Return) -> Response {
    let value = match serde_json::to_value(list) {
        Ok(v) => v,
        Err(e) => return refuse(state, op, &ret, Vec::new(), super::problem(&e.to_string())),
    };
    let base_version = match version(state, LIST).await {
        Ok(v) => v,
        Err(e) => return super::internal_error(state, &e),
    };
    enqueue_back(state, op, &AdminCommand::SettingsSet { changes: vec![Change { key: LIST.to_string(), value: Some(value), base_version }] }, ret).await
}

/// What a change would make pending, for its confirmation.
fn pending_words(n: i64, delay: u32) -> String {
    format!(
        "{n} restored account{} will be hidden at once and ended after {delay} hours, unless you keep them on this page or undo the change first.",
        if n == 1 { "" } else { "s" }
    )
}

/// The feature switch's form.
#[derive(Debug, Default, Deserialize)]
pub struct SwitchForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub enabled: String,
    pub confirm: Option<String>,
    /// The page the form was on, for Cancel and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// Where Cancel goes from this page's confirmations.
fn back(state: &AdminState, headers: &HeaderMap, form_back: Option<&str>) -> String {
    back_to(state, headers, form_back, "/admin/communities")
}

/// Where a Communities action returns.
fn ret(state: &AdminState, headers: &HeaderMap, form_back: Option<&str>, at: Option<&str>) -> Return {
    Return::new(state, headers, form_back, at, "/admin/communities")
}

/// `POST /admin/communities/switch`: `refract.enabled`. Turning it off
/// with restored accounts asks first.
pub async fn switch(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<SwitchForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let on = form.enabled == "true";
    if !on {
        let n = match restored(&state, None).await {
            Ok(n) => n,
            Err(e) => return super::internal_error(&state, &e),
        };
        if n > 0 {
            let page = Confirm {
                title: "Turn off",
                what: pending_words(n, state.settings.running.refract.disable_delay_hours),
                undo: "Turning it back on before then keeps them.",
                action: "/admin/communities/switch",
                hidden: vec![hidden_field("enabled", "false")],
                typed: None,
                button: "Turn off",
            }
            .page(&op, &back(&state, &headers, form.back.as_deref()), form.at.as_deref());
            if let Some(response) = confirmed(page, form.confirm.as_deref(), None) {
                return response;
            }
        }
    }
    let base_version = match version(&state, ENABLED).await {
        Ok(v) => v,
        Err(e) => return super::internal_error(&state, &e),
    };
    enqueue_back(&state, &op, &AdminCommand::SettingsSet { changes: vec![Change { key: ENABLED.to_string(), value: Some(Value::Bool(on)), base_version }] }, ret(&state, &headers, form.back.as_deref(), form.at.as_deref())).await
}

/// A community's form: add (no `original`) or edit.
#[derive(Debug, Default, Deserialize)]
pub struct CommunityForm {
    #[serde(default)]
    pub csrf: String,
    /// The name it had, for an edit.
    #[serde(default)]
    pub original: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub tier: String,
    #[serde(default)]
    pub pds_patterns: String,
    #[serde(default)]
    pub appview_network: String,
    #[serde(default)]
    pub labeler_did: String,
    #[serde(default)]
    pub label_source: String,
    #[serde(default)]
    pub gone_labels: String,
    pub enabled: Option<String>,
    pub confirm: Option<String>,
    /// The page the form was on, for Cancel and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

fn words_list(text: &str) -> Vec<String> {
    text.split([',', '\n']).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect()
}

fn blank(s: &str) -> Option<String> {
    let s = s.trim();
    (!s.is_empty()).then(|| s.to_string())
}

/// The entry the form describes.
///
/// # Errors
///
/// The field at fault and a plain-words problem.
pub fn entry(form: &CommunityForm) -> Result<RefractCommunity, (&'static str, String)> {
    let name = form.name.trim().to_string();
    if name.is_empty() {
        return Err(("name", "Give the community a name.".to_string()));
    }
    let tier: u8 = form.tier.trim().parse().map_err(|_| ("tier", "Tier is 1 or 2.".to_string()))?;
    let label_source = match form.label_source.trim() {
        "" => None,
        s => Some(serde_json::from_value::<LabelSource>(Value::String(s.to_string())).map_err(|_| ("label_source", "Label source is labeler or appview.".to_string()))?),
    };
    let gone = words_list(&form.gone_labels);
    Ok(RefractCommunity {
        name,
        pds_patterns: words_list(&form.pds_patterns),
        tier,
        appview_network: blank(&form.appview_network),
        labeler_did: blank(&form.labeler_did),
        label_source,
        gone_labels: if gone.is_empty() { default_gone_labels() } else { gone },
        enabled: form.enabled.is_some(),
    })
}

/// Whether replacing `old` with `new` can make its accounts pending: it is
/// disabled, or its servers change.
#[must_use]
pub fn may_make_pending(old: &RefractCommunity, new: &RefractCommunity) -> bool {
    (old.enabled && !new.enabled) || old.pds_patterns != new.pds_patterns
}

/// Ask first when `n` restored accounts of `name` would become pending;
/// Cancel goes to `back`.
#[allow(clippy::too_many_arguments)]
async fn ask(
    state: &AdminState,
    op: &Operator,
    back: &str,
    at: Option<&str>,
    name: &str,
    title: &'static str,
    action: &'static str,
    hidden: Vec<super::Hidden>,
    confirm: Option<&str>,
) -> Option<Response> {
    let n = match restored(state, Some(name)).await {
        Ok(n) => n,
        Err(e) => return Some(super::internal_error(state, &e)),
    };
    if n == 0 {
        return None;
    }
    let page = Confirm {
        title,
        what: pending_words(n, state.settings.running.refract.disable_delay_hours),
        undo: "Undoing the change before then keeps them.",
        action,
        hidden,
        typed: None,
        button: title,
    }
    .page(op, back, at);
    confirmed(page, confirm, None)
}

fn form_fields(form: &CommunityForm) -> Vec<super::Hidden> {
    let mut out = vec![
        hidden_field("original", &form.original),
        hidden_field("name", &form.name),
        hidden_field("tier", &form.tier),
        hidden_field("pds_patterns", &form.pds_patterns),
        hidden_field("appview_network", &form.appview_network),
        hidden_field("labeler_did", &form.labeler_did),
        hidden_field("label_source", &form.label_source),
        hidden_field("gone_labels", &form.gone_labels),
    ];
    if form.enabled.is_some() {
        out.push(hidden_field("enabled", "on"));
    }
    out
}

/// `POST /admin/communities/save`: add or edit one community.
pub async fn save(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<CommunityForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let again = ret(&state, &headers, form.back.as_deref(), form.at.as_deref());
    let typed = || form_fields(&form).into_iter().map(|h| (h.name, h.value)).collect::<Vec<_>>();
    let new = match entry(&form) {
        Ok(e) => e,
        Err((field, text)) => return refuse(&state, &op, &again, typed(), super::problem_with(field, &text)),
    };
    let (_, mut list) = running(&state);
    let original = form.original.trim();
    if list.iter().any(|c| c.name == new.name && c.name != original) {
        return refuse(&state, &op, &again, typed(), super::problem_with("name", &format!("A community named {} is already listed.", new.name)));
    }
    if original.is_empty() {
        list.push(new);
    } else {
        let Some(at) = list.iter().position(|c| c.name == original) else {
            return refuse(&state, &op, &again, typed(), super::problem("That community is no longer listed; reload the page."));
        };
        if may_make_pending(&list[at], &new)
            && let Some(response) = ask(&state, &op, &back(&state, &headers, form.back.as_deref()), form.at.as_deref(), original, "Save", "/admin/communities/save", form_fields(&form), form.confirm.as_deref()).await
        {
            return response;
        }
        list[at] = new;
    }
    save_list(&state, &op, &list, ret(&state, &headers, form.back.as_deref(), form.at.as_deref())).await
}

/// A one-community action's form.
#[derive(Debug, Default, Deserialize)]
pub struct NameForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub name: String,
    pub confirm: Option<String>,
    /// The page the form was on, for Cancel and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// `POST /admin/communities/toggle`: enable or disable one community.
pub async fn toggle(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<NameForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let (_, mut list) = running(&state);
    let Some(at) = list.iter().position(|c| c.name == form.name) else {
        return refuse(&state, &op, &ret(&state, &headers, form.back.as_deref(), form.at.as_deref()), Vec::new(), super::problem("That community is no longer listed; reload the page."));
    };
    if list[at].enabled
        && let Some(response) = ask(&state, &op, &back(&state, &headers, form.back.as_deref()), form.at.as_deref(), &form.name, "Disable", "/admin/communities/toggle", vec![hidden_field("name", &form.name)], form.confirm.as_deref()).await
    {
        return response;
    }
    list[at].enabled = !list[at].enabled;
    save_list(&state, &op, &list, ret(&state, &headers, form.back.as_deref(), form.at.as_deref())).await
}

/// `POST /admin/communities/remove`: take one community off the list.
pub async fn remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<NameForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let (_, mut list) = running(&state);
    let Some(at) = list.iter().position(|c| c.name == form.name) else {
        return refuse(&state, &op, &ret(&state, &headers, form.back.as_deref(), form.at.as_deref()), Vec::new(), super::problem("That community is no longer listed; reload the page."));
    };
    // Always asked: it deletes an entry, and with restored accounts it
    // makes them pending.
    let n = match restored(&state, Some(&form.name)).await {
        Ok(n) => n,
        Err(e) => return super::internal_error(&state, &e),
    };
    let mut what = format!("{} is taken off the list.", form.name);
    if n > 0 {
        what.push(' ');
        what.push_str(&pending_words(n, state.settings.running.refract.disable_delay_hours));
    }
    let page = Confirm {
        title: "Remove",
        what,
        undo: if n > 0 { "Undoing the change before then keeps them." } else { "You can add it again later." },
        action: "/admin/communities/remove",
        hidden: vec![hidden_field("name", &form.name)],
        typed: None,
        button: "Remove",
    }
    .page(&op, &back(&state, &headers, form.back.as_deref()), form.at.as_deref());
    if let Some(response) = confirmed(page, form.confirm.as_deref(), None) {
        return response;
    }
    list.remove(at);
    save_list(&state, &op, &list, ret(&state, &headers, form.back.as_deref(), form.at.as_deref())).await
}

/// A pending end's form.
#[derive(Debug, Default, Deserialize)]
pub struct KeepForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub scope: String,
    #[serde(default)]
    pub keep: String,
    /// The page the form was on, and its section.
    pub back: Option<String>,
    pub at: Option<String>,
}

/// `POST /admin/communities/keep`: keep or release a pending end.
pub async fn keep(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<KeepForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), Tab::Pending.href());
    enqueue_back(&state, &op, &AdminCommand::RefractKeep { scope: form.scope.trim().to_string(), keep: form.keep == "true" }, ret).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_form_reads_as_an_entry() {
        let form = CommunityForm {
            name: " sky ".into(),
            tier: "2".into(),
            pds_patterns: "*.sky.example, sky.example\n".into(),
            labeler_did: "did:plc:labeler".into(),
            label_source: "labeler".into(),
            enabled: Some("on".into()),
            ..CommunityForm::default()
        };
        let e = entry(&form).expect("entry");
        assert_eq!(e.name, "sky");
        assert_eq!(e.pds_patterns, ["*.sky.example", "sky.example"]);
        assert_eq!(e.label_source, Some(LabelSource::Labeler));
        assert_eq!(e.gone_labels, default_gone_labels());
        assert!(e.enabled && e.appview_network.is_none());
        assert!(entry(&CommunityForm { tier: "x".into(), ..form }).is_err());
        let mut narrower = e.clone();
        narrower.pds_patterns.pop();
        assert!(may_make_pending(&e, &narrower));
        let mut renamed = e.clone();
        renamed.name = "other".into();
        assert!(!may_make_pending(&e, &renamed));
        let mut off = e.clone();
        off.enabled = false;
        assert!(may_make_pending(&e, &off) && !may_make_pending(&off, &e));
    }

    #[test]
    fn long_dids_are_shortened() {
        assert_eq!(short_did("did:plc:cccccccccccccccccccccccc"), "did:plc:cccc…cccc");
        assert_eq!(short_did("did:web:a.example"), "did:web:a.example");
        assert_eq!(short_did("not a did"), "not a did");
    }
}
