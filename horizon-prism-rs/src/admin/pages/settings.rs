//! All settings (`/admin/settings`): every setting, searched by words or
//! technical name, each linking to the page it is changed on; the saved
//! values that could not be used, the changes waiting for a restart and the
//! `app.toml` changes; and the restart. Also the one save every settings
//! form posts to. A save sends one `settings set` command with every
//! changed field; the executor validates the whole configuration before
//! anything is saved. The old settings group addresses redirect to the
//! pages that took their settings. Two read-only pages: what was set at
//! install, and everything Prism is running with.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::rejection::PathRejection;
use axum::extract::{ConnectInfo, Path, Query, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use serde_json::Value;

use super::{ConfirmPage, Hidden, Nav, Return, back_to, css, enqueue_back, message, render, setting_name, typed_matches};
use crate::admin::AdminState;
use crate::admin::auth::{Need, Operator, require};
use crate::admin::menu::{self, MENU, PageId};
use crate::admin::settings::SettingsContext;
use crate::admin::settings::overlay;
use crate::admin::settings::registry;
use crate::admin::settings::store::{self, Change, PUBLIC_SCOPE_KEY, Row};
use crate::admin::settings::view::{self, href, saved_rows, saved_value};
use crate::admin_executor::AdminCommand;

#[derive(Template)]
#[template(path = "settings.html")]
struct IndexPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    /// The search's words, as asked.
    q: String,
    /// The settings the search found, or every setting without one.
    found: Vec<Entry>,
    aside: Vec<Notice>,
    waiting: Vec<Notice>,
    /// `app.toml` changed under these saved values.
    file: Vec<Notice>,
    /// Prism runs under a supervisor, so it can restart itself.
    supervised: bool,
}

/// One setting as the search lists it.
#[derive(Debug, Clone)]
pub struct Entry {
    pub name: String,
    /// Where it is changed.
    pub href: String,
    /// "Page › section".
    pub place: String,
    pub key: String,
    /// Its value now, in words.
    pub value: String,
    /// Folded under Advanced on its page.
    pub advanced: bool,
    /// Lower-cased: its name, field label, section title and help, and its
    /// page's name, which the search's words are found in.
    words: String,
}

/// A read-only row: what, its value, and why it is fixed.
pub struct Fixed {
    pub what: String,
    pub value: String,
    pub why: String,
}

#[derive(Template)]
#[template(path = "settings_installed.html")]
struct InstalledPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    rows: Vec<Fixed>,
}

#[derive(Template)]
#[template(path = "settings_running.html")]
struct RunningPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    text: String,
}

/// A setting named in a list, with where to change it.
pub struct Notice {
    pub name: String,
    pub href: String,
    pub text: String,
}

fn words_of(key: &str, v: &Value, ctx: &SettingsContext) -> String {
    let rctx = ctx.registry();
    registry::lookup(key, &rctx.networks).map_or_else(|| v.to_string(), |(_, f)| registry::words(&f.kind, v, &rctx))
}

/// Settings whose `app.toml` value changed under a saved one, for
/// Home: listed until each is kept or reset.
///
/// # Errors
///
/// Database errors.
pub async fn file_notices(state: &AdminState) -> Result<Vec<Notice>, sqlx::Error> {
    let ctx = &state.settings;
    Ok(store::rows(&state.pool)
        .await?
        .into_iter()
        .filter(|r| r.file_notice)
        .map(|r| {
            let file = r.file_value.as_ref().and_then(|f| f.get("value")).cloned().unwrap_or(Value::Null);
            Notice {
                name: setting_name(&r.key),
                href: href(&r.key, ctx),
                text: format!("app.toml now says {}; your saved value {} still applies.", words_of(&r.key, &file, ctx), words_of(&r.key, &r.value, ctx)),
            }
        })
        .collect())
}

/// The public-data switch as the search lists it: not a registry key, its
/// form is Indexing's own.
fn public_scope_entry(community: bool) -> Entry {
    let page = PageId::Indexing.title();
    let (title, help) = ("Public data", "What Prism indexes: Kryphocron only, or Community, which also keeps public posts and interactions.");
    Entry {
        name: title.to_string(),
        href: format!("{}#public-scope", PageId::Indexing.page().href),
        place: format!("{page} › {title}"),
        key: PUBLIC_SCOPE_KEY.to_string(),
        value: if community { "Community" } else { "Kryphocron only" }.to_string(),
        advanced: false,
        words: format!("{title}\n{help}\n{page}").to_lowercase(),
    }
}

/// Every setting, by page in the menu's order and within a page in the
/// registry's, the public-data switch first on Indexing.
#[must_use]
pub fn catalog(ctx: &SettingsContext, rows: &BTreeMap<String, Row>, community: bool) -> Vec<Entry> {
    let rctx = ctx.registry();
    let sections = registry::sections(&rctx.networks);
    let mut out = Vec::new();
    for id in MENU.iter().flat_map(|(_, ids)| ids.iter()) {
        if *id == PageId::Indexing {
            out.push(public_scope_entry(community));
        }
        let page = id.title();
        for s in sections.iter().filter(|s| s.home == *id) {
            for f in &s.fields {
                let name = if s.fields.len() == 1 { s.title.clone() } else { format!("{} ({})", s.title, f.label.to_lowercase()) };
                let value = registry::words(&f.kind, &saved_value(&f.key, rows, ctx), &rctx);
                out.push(Entry {
                    words: format!("{name}\n{}\n{}\n{}\n{page}", f.label, s.title, s.help).to_lowercase(),
                    name,
                    href: href(&f.key, ctx),
                    place: format!("{page} › {}", s.title),
                    key: f.key.clone(),
                    value,
                    advanced: s.advanced,
                });
            }
        }
    }
    out
}

/// The entries every word of `q` is found in, lower-cased and split on
/// spaces: in the setting's name, label, section title or help, its page's
/// name, or its technical name. A word holding `.` or `_` is looked for in
/// technical names only. No words: every entry.
#[must_use]
pub fn search(entries: Vec<Entry>, q: &str) -> Vec<Entry> {
    let words: Vec<String> = q.split_whitespace().map(str::to_lowercase).collect();
    entries
        .into_iter()
        .filter(|e| {
            let key = e.key.to_lowercase();
            words.iter().all(|w| key.contains(w.as_str()) || (!w.contains(['.', '_']) && e.words.contains(w.as_str())))
        })
        .collect()
}

/// All settings' query.
#[derive(Debug, Default, serde::Deserialize)]
pub struct SearchQuery {
    /// The search's words.
    #[serde(default)]
    pub q: String,
}

/// `GET /admin/settings`, searched with `?q=`.
pub async fn index(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(query): Query<SearchQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let saved = match store::rows(&state.pool).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let file = match file_notices(&state).await {
        Ok(n) => n,
        Err(e) => return super::internal_error(&state, &e),
    };
    let community = match super::indexing::community_chosen(&state).await {
        Ok(on) => on,
        Err(e) => return super::internal_error(&state, &e),
    };
    let ctx = &state.settings;
    let aside = saved
        .iter()
        .filter_map(|r| {
            let problem = r.set_aside.as_ref()?.get("problem").and_then(Value::as_str).unwrap_or("a problem").to_string();
            Some(Notice { name: setting_name(&r.key), href: href(&r.key, ctx), text: problem })
        })
        .collect();
    let by_key: BTreeMap<String, Row> = saved.iter().map(|r| (r.key.clone(), r.clone())).collect();
    let waiting = store::waiting(&saved, &ctx.file_json, &ctx.running_json, &ctx.networks())
        .into_iter()
        .map(|key| {
            let text = format!(
                "Saved: {}. In use until a restart: {}.",
                words_of(&key, &saved_value(&key, &by_key, ctx), ctx),
                words_of(&key, &registry::value_at(&ctx.running_json, &key), ctx)
            );
            Notice { name: setting_name(&key), href: href(&key, ctx), text }
        })
        .collect();
    let q = query.q.trim().to_string();
    let found = search(catalog(ctx, &by_key, community), &q);
    render(
        StatusCode::OK,
        &IndexPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Settings)),
            title: "All settings".to_string(),
            q,
            found,
            aside,
            waiting,
            file,
            supervised: ctx.env.supervised,
        },
    )
}

/// Whether a slug is one of the old settings groups',
/// [`crate::admin::menu::OLD_GROUP_SLUGS`].
fn old_group(slug: &Result<Path<String>, PathRejection>) -> bool {
    slug.as_ref().is_ok_and(|Path(s)| menu::OLD_GROUP_SLUGS.contains(&s.as_str()))
}

/// A settings page's query.
#[derive(Debug, Default, serde::Deserialize)]
pub struct OpenQuery {
    /// `advanced` opens the Advanced fold.
    pub open: Option<String>,
}

/// `GET /admin/settings/{group}`: an old settings group's address answers
/// `308` to the page that holds most of what was there, with the request's
/// own query, without a session. Any other slug, or a segment that is not
/// text, is the plain 404 page, without a session.
pub async fn group(slug: Result<Path<String>, PathRejection>, RawQuery(raw): RawQuery) -> Response {
    match &slug {
        Ok(Path(s)) => match menu::group_redirect(s) {
            Some((to, fragment)) => crate::admin::moved_to(to, raw.as_deref(), fragment).await,
            None => super::not_found().await,
        },
        Err(_) => super::not_found().await,
    }
}

/// A refused save: the form again on its page, as typed, with its
/// problems.
fn refused(state: &AdminState, op: &Operator, ret: &Return, pairs: &[(String, String)], problems: Vec<(Option<String>, String)>) -> Response {
    super::draft_back(state, op, ret, pairs.to_vec(), problems)
}

/// What a typed change does, in words.
fn typed_what(key: &str) -> &'static str {
    match key {
        "farsight.fallback.enabled" => {
            "The fallback is turned on after the next restart. While Farsight is down, another AppView then learns which of your members' pages were loaded."
        }
        "farsight.memory.enabled" => "Remembering blocks is turned off after the next restart, and what was remembered is deleted then.",
        "moderation.services" => {
            "A new moderation service is added after the next restart. It may then check memberships through Prism's moderation methods, and what it takes down, suspends or hides is hidden here. What it takes down is also removed from Prism."
        }
        "moderation.kryphocron_services" => {
            "A new kryphocron moderation service is added after the next restart. Prism then reads its labels with its own service token, and what it takes down or hides among kryphocron records is hidden here. What it takes down is also removed from Prism. Of Prism's moderation methods it may call only getRestoreStates, to see what became of its own takedowns."
        }
        _ => "This change needs confirming.",
    }
}

fn first<'a>(pairs: &'a [(String, String)], name: &str) -> Option<&'a str> {
    pairs.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
}

/// The confirmation of typed changes, carrying the whole form again, with
/// Cancel going to `back`.
#[allow(clippy::too_many_arguments)]
fn confirm_typed(op: &Operator, back: String, action: &str, pairs: &[(String, String)], what: String, word: String, error: Option<String>) -> ConfirmPage {
    ConfirmPage {
        at: crate::admin::menu::checked_at(first(pairs, "at")),
        css: css(),
        nav: Some(Nav::at(op, &back)),
        back,
        title: "Confirm the change".to_string(),
        what,
        undo: "You can change it back later.".to_string(),
        action: action.to_string(),
        csrf: op.csrf.clone(),
        hidden: pairs
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "csrf" | "confirm" | "typed" | "back" | "at"))
            .map(|(name, value)| Hidden { name: name.clone(), value: value.clone() })
            .collect(),
        typed: Some(word),
        button: "Save".to_string(),
        error,
    }
}

/// `POST /admin/settings/save`: one `settings set` with every field the
/// form changed, whichever page the form was on; typed changes are
/// confirmed first. Settings with forms of their own are refused.
pub async fn save(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(pairs): Form<Vec<(String, String)>>) -> Response {
    save_form(&state, peer, &headers, &pairs).await
}

/// `POST /admin/settings/{group}`: the save, kept at the old group pages'
/// address for pages loaded before they moved. Only the old groups' slugs
/// answer; any other is the plain 404 page.
pub async fn save_at_group(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    slug: Result<Path<String>, PathRejection>,
    Form(pairs): Form<Vec<(String, String)>>,
) -> Response {
    if !old_group(&slug) {
        return super::not_found().await;
    }
    save_form(&state, peer, &headers, &pairs).await
}

async fn save_form(state: &AdminState, peer: SocketAddr, headers: &HeaderMap, pairs: &[(String, String)]) -> Response {
    let op = match require(state, headers, peer, Need::Change, first(pairs, "csrf")).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let rows = match saved_rows(state).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(state, &e),
    };
    let ctx = &state.settings;
    let rctx = ctx.registry();
    let sections = registry::sections(&rctx.networks);
    let named = |s: &registry::Section| s.fields.iter().any(|f| first(pairs, &f.key).is_some());
    // A setting with forms of its own is never saved here.
    if let Some(own) = sections.iter().find(|s| s.own_form && named(s)) {
        let back = back_to(state, headers, first(pairs, "back"), &view::place(own).path());
        let ret = Return { to: back, at: crate::admin::menu::checked_at(first(pairs, "at")) };
        return refused(state, &op, &ret, pairs, super::problem("That setting is changed on its own page."));
    }
    let (mut changes, mut problems, mut words) = (Vec::new(), Vec::new(), Vec::new());
    let mut whats = Vec::new();
    // Where Back and Cancel go without a `back`: the page of the first
    // setting changed, else of the first the form named.
    let (mut changed_at, mut named_at) = (None, None);
    for section in sections.iter().filter(|s| !s.own_form) {
        for f in &section.fields {
            let Some(text) = first(pairs, &f.key) else {
                continue;
            };
            named_at.get_or_insert_with(|| view::place(section).path());
            let resolved;
            let text = if matches!(f.kind, registry::Kind::Accounts) {
                match resolve_accounts(state, text, &saved_value(&f.key, &rows, ctx)).await {
                    Ok(t) => {
                        resolved = t;
                        resolved.as_str()
                    }
                    Err(e) => {
                        problems.push((Some(f.key.clone()), format!("{}: {e}.", setting_name(&f.key))));
                        continue;
                    }
                }
            } else if matches!(f.kind, registry::Kind::LiveNow) {
                match resolve_live_now(state, text, &saved_value(&f.key, &rows, ctx)).await {
                    Ok(t) => {
                        resolved = t;
                        resolved.as_str()
                    }
                    Err(e) => {
                        problems.push((Some(f.key.clone()), format!("{}: {e}.", setting_name(&f.key))));
                        continue;
                    }
                }
            } else if matches!(f.kind, registry::Kind::Verifiers) {
                match resolve_verifiers(state, text, &saved_value(&f.key, &rows, ctx)).await {
                    Ok(t) => {
                        resolved = t;
                        resolved.as_str()
                    }
                    Err(e) => {
                        problems.push((Some(f.key.clone()), format!("{}: {e}.", setting_name(&f.key))));
                        continue;
                    }
                }
            } else {
                text
            };
            let value = match registry::parse(&f.kind, text, &rctx) {
                Ok(v) => v,
                Err(e) => {
                    problems.push((Some(f.key.clone()), format!("{}: {e}.", setting_name(&f.key))));
                    continue;
                }
            };
            let current = saved_value(&f.key, &rows, ctx);
            if overlay::same(&value, &current) {
                continue;
            }
            changed_at.get_or_insert_with(|| view::place(section).path());
            if let Some(word) = registry::typed_word(f, &current, &value) {
                words.push(word);
                whats.push(typed_what(&f.key));
            }
            let base_version = first(pairs, &format!("version:{}", f.key)).and_then(|v| v.parse().ok()).unwrap_or(0);
            changes.push(Change { key: f.key.clone(), value: Some(value), base_version });
        }
    }
    let fallback = changed_at.or(named_at).filter(|_| !problems.is_empty() || !changes.is_empty()).unwrap_or_else(|| PageId::Settings.page().href.to_string());
    let back = back_to(state, headers, first(pairs, "back"), &fallback);
    let ret = Return { to: back.clone(), at: crate::admin::menu::checked_at(first(pairs, "at")) };
    if !problems.is_empty() {
        problems.insert(0, (None, "Nothing was saved.".to_string()));
        return refused(state, &op, &ret, pairs, problems);
    }
    if changes.is_empty() {
        return super::nothing_back(state, &op, &ret, "Nothing to save.");
    }
    if !words.is_empty() {
        let word = words.join(" ");
        let typed = first(pairs, "typed");
        if first(pairs, "confirm") != Some("yes") || !typed_matches(&word, typed) {
            let error = (first(pairs, "confirm") == Some("yes")).then(|| format!("Type {word} exactly to confirm."));
            let status = if error.is_some() { StatusCode::BAD_REQUEST } else { StatusCode::OK };
            return render(status, &confirm_typed(&op, back, "/admin/settings/save", pairs, whats.join(" "), word, error));
        }
    }
    enqueue_back(state, &op, &AdminCommand::SettingsSet { changes }, ret).await
}

/// An accounts box with each handle replaced by its DID, one per line; DIDs
/// are kept as they are. A handle Prism stores for an account already in
/// `current` stands for that account without a lookup (the page shows the
/// list by those handles); any other handle is resolved both ways.
async fn resolve_accounts(state: &AdminState, text: &str, current: &serde_json::Value) -> Result<String, String> {
    let listed: Vec<String> = current.as_array().into_iter().flatten().filter_map(|v| v.as_str().map(str::to_string)).collect();
    let known: std::collections::HashMap<String, String> = super::accounts(state, &listed)
        .await
        .map_err(|_| "the list could not be read; try again".to_string())?
        .into_iter()
        .filter(|m| !m.handle.is_empty())
        .map(|m| (m.handle.to_ascii_lowercase(), m.did))
        .collect();
    let mut out = Vec::new();
    // A line shown as "handle not found · DID" names its DID.
    for item in text.lines().map(crate::admin::people::typed_account).flat_map(|l| l.split([',', ' '])).map(str::trim).filter(|l| !l.is_empty()) {
        if let Some(did) = known.get(&item.trim_start_matches('@').to_ascii_lowercase()) {
            out.push(did.clone());
            continue;
        }
        let did = super::members::account(state, item).await.map_err(|e| format!("{item}: {}", e.trim_end_matches('.')))?;
        out.push(did);
    }
    Ok(out.join("\n"))
}

/// Trusted-verifier lines with each line's account (its first part)
/// resolved to a DID, as [`resolve_accounts`] does for an account list.
async fn resolve_verifiers(state: &AdminState, text: &str, current: &serde_json::Value) -> Result<String, String> {
    let known: Vec<serde_json::Value> = current.as_array().into_iter().flatten().filter_map(|t| t.get("did")).cloned().collect();
    let known = serde_json::Value::Array(known);
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let mut parts: Vec<String> = line.split('|').map(|p| p.trim().to_string()).collect();
        if let Some(v) = parts.first_mut().filter(|v| !v.is_empty()) {
            *v = resolve_accounts(state, v, &known).await?;
        }
        out.push(parts.join(" | "));
    }
    Ok(out.join("\n"))
}

/// Live-now lines with each line's account (its first word) resolved to a
/// DID, as [`resolve_accounts`] does for an account list. A line shown as
/// "handle · DID sites…" (or "handle not found · DID sites…") names the DID
/// after the dot. A refusal names the line as typed.
async fn resolve_live_now(state: &AdminState, text: &str, current: &serde_json::Value) -> Result<String, String> {
    let known: Vec<serde_json::Value> = current.as_array().into_iter().flatten().filter_map(|t| t.get("did")).cloned().collect();
    let known = serde_json::Value::Array(known);
    let mut out = Vec::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let rest = crate::admin::people::typed_account(line);
        let (account, sites) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        let did = resolve_accounts(state, account, &known).await.map_err(|e| format!("{e}, on the line: {line}"))?;
        let sites = sites.trim();
        if sites.is_empty() {
            return Err(format!("name at least one site after the account: {line}"));
        }
        if let Some(bad) = sites.split_whitespace().find(|d| crate::firehose::extract::normalize_domain(d).is_none()) {
            return Err(format!("{bad} is not a site: {line}"));
        }
        out.push(format!("{did} {sites}"));
    }
    Ok(out.join("\n"))
}

/// The key and version of a one-setting form.
#[derive(Debug, serde::Deserialize)]
pub struct KeyForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub version: i64,
    pub confirm: Option<String>,
    pub typed: Option<String>,
    /// The page the form was on, for Cancel, Back and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// `POST /admin/settings/reset`: remove the saved value, back to the
/// file's or the default.
pub async fn reset(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<KeyForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let ctx = &state.settings;
    let Some((section, field)) = registry::lookup(&form.key, &ctx.networks()) else {
        let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), "/admin/settings");
        return refused(&state, &op, &ret, &[], super::problem("That is not a setting that can be changed here."));
    };
    let rows = match saved_rows(&state).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let current = saved_value(&form.key, &rows, ctx);
    let to = registry::value_at(&ctx.file_json, &form.key);
    if let Some(word) = registry::typed_word(&field, &current, &to) {
        let confirmed = form.confirm.as_deref() == Some("yes");
        if !confirmed || !typed_matches(word, form.typed.as_deref()) {
            let mut pairs = vec![("key".to_string(), form.key.clone()), ("version".to_string(), form.version.to_string())];
            if let Some(at) = &form.at {
                pairs.push(("at".to_string(), at.clone()));
            }
            let error = confirmed.then(|| format!("Type {word} exactly to confirm."));
            let status = if error.is_some() { StatusCode::BAD_REQUEST } else { StatusCode::OK };
            // Cancel goes back to the page the reset was asked from, carried
            // through a wrong typed word; else to where the setting is.
            let cancel = back_to(&state, &headers, form.back.as_deref(), &view::place(&section).path());
            return render(status, &confirm_typed(&op, cancel, "/admin/settings/reset", &pairs, typed_what(&form.key).to_string(), word.to_string(), error));
        }
    }
    let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), &view::place(&section).path());
    enqueue_back(&state, &op, &AdminCommand::SettingsSet { changes: vec![Change { key: form.key, value: None, base_version: form.version }] }, ret).await
}

/// `POST /admin/settings/keep`: keep the saved value although `app.toml`
/// changed under it; the notice goes.
pub async fn keep(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<KeyForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let rows = match saved_rows(&state).await {
        Ok(r) => r,
        Err(e) => return super::internal_error(&state, &e),
    };
    let Some(row) = rows.get(&form.key) else {
        let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), "/admin/settings");
        return refused(&state, &op, &ret, &[], super::problem("That setting has no saved value any more."));
    };
    let change = Change { key: form.key.clone(), value: Some(row.value.clone()), base_version: form.version };
    let fallback = view::place_of(&form.key, &state.settings).map_or_else(|| "/admin/settings".to_string(), view::Place::path);
    enqueue_back(&state, &op, &AdminCommand::SettingsSet { changes: vec![change] }, Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), &fallback)).await
}

/// The confirmation of a restart.
#[derive(Debug, serde::Deserialize)]
pub struct RestartForm {
    #[serde(default)]
    pub csrf: String,
    pub confirm: Option<String>,
    /// The page the form was on, for Cancel.
    pub back: Option<String>,
}

/// `POST /admin/restart`: confirmed, then a `restart` command.
pub async fn restart(
    State(state): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<RestartForm>,
) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    if !state.settings.env.supervised {
        return message(
            &state,
            Some(Nav::at(&op, "/admin/settings")),
            StatusCode::CONFLICT,
            "Cannot restart here",
            "Prism cannot restart itself on this server; ask whoever runs it to restart Prism.",
            Some(("/admin/settings", "All settings")),
        );
    }
    if form.confirm.as_deref() != Some("yes") {
        let back = back_to(&state, &headers, form.back.as_deref(), "/admin/settings");
        return render(
            StatusCode::OK,
            &ConfirmPage {
                css: css(),
                nav: Some(Nav::at(&op, &back)),
                back,
                title: "Restart Prism".to_string(),
                what: "Prism will be unavailable for about a minute. Apps will show errors until it is back. Background work (removals, clean-ups, syncs) stops and carries on after the restart.".to_string(),
                undo: "Saved changes that wait for a restart are applied when Prism starts again.".to_string(),
                action: "/admin/restart".to_string(),
                csrf: op.csrf.clone(),
                hidden: Vec::new(),
                typed: None,
                button: "Restart".to_string(),
                error: None,
                at: None,
            },
        );
    }
    let back = back_to(&state, &headers, form.back.as_deref(), "/admin/settings");
    super::enqueue_to(&state, &op, &AdminCommand::Restart, &back).await
}

/// A URL with any `user:password@` removed.
#[must_use]
pub fn without_credentials(text: &str) -> String {
    match url::Url::parse(text) {
        Ok(mut u) if !u.username().is_empty() || u.password().is_some() => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.to_string()
        }
        _ => text.to_string(),
    }
}

fn strip(v: &mut toml::Value) {
    match v {
        toml::Value::String(s) => *s = without_credentials(s),
        toml::Value::Array(a) => a.iter_mut().for_each(strip),
        toml::Value::Table(t) => t.iter_mut().for_each(|(_, v)| strip(v)),
        _ => {}
    }
}

/// The whole running configuration as TOML, URL credentials removed.
#[must_use]
pub fn running_text(cfg: &crate::config::FileConfig) -> String {
    let Ok(mut v) = toml::Value::try_from(cfg) else {
        return String::new();
    };
    strip(&mut v);
    toml::to_string_pretty(&v).unwrap_or_default()
}

/// `GET /admin/settings/running`: everything Prism is running with.
pub async fn running(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    render(
        StatusCode::OK,
        &RunningPage {
            css: css(),
            nav: Some(Nav::under(&op, PageId::Settings)),
            title: "Everything Prism is running with".to_string(),
            text: running_text(&state.settings.running),
        },
    )
}

fn list<T: std::fmt::Display>(items: impl IntoIterator<Item = T>) -> String {
    let v: Vec<String> = items.into_iter().map(|i| i.to_string()).collect();
    if v.is_empty() { "none".to_string() } else { v.join(", ") }
}

/// The rows of "Set when Prism was installed".
#[must_use]
pub fn installed_rows(ctx: &SettingsContext) -> Vec<Fixed> {
    let c = &ctx.running;
    let row = |what: &str, value: String, why: &str| Fixed { what: what.to_string(), value, why: why.to_string() };
    let mut rows = vec![
        row("This Prism's address", ctx.env.public_hostname.clone(), "Apps and other services know Prism by it; it is set in .env."),
        row("Service identity", format!("did:web:{}", ctx.env.public_hostname), "It follows from the address."),
    ];
    for (name, set) in &ctx.env.secrets {
        rows.push(row(name, if *set { "set" } else { "not set" }.to_string(), "A secret or an address with a password, kept in .env. It is never shown."));
    }
    rows.extend([
        row("Listening address", c.http.bind.to_string(), "A wrong value makes Prism unreachable."),
        row("Trusted proxy", c.http.trusted_proxy.to_string(), "Prism trusts the visitor addresses this proxy reports; a wrong value breaks rate limits."),
        row("Metrics address", c.metrics.bind.to_string(), "A wrong value hides Prism's metrics."),
        row("DNS servers", format!("public: {}; internal: {}", list(&c.net.public_nameservers), list(&c.net.internal_nameservers)), "A wrong value leaves Prism unable to find other servers."),
        row(
            "Network stream",
            format!("{} (group {}, consumer {}, problems to {})", c.firehose.stream_key, c.firehose.group, c.firehose.consumer_name, c.firehose.dead_letter_stream),
            "These must match the relay readers set up beside Prism.",
        ),
        row("Relays", list(c.firehose.relay_labels.iter().map(|(url, label)| format!("{label} = {url}"))), "These must match the relay readers set up beside Prism."),
        row("Relays kryphocron posts wait for", list(&c.firehose.private_relays), "These must match the relay readers set up beside Prism."),
        row("Farsight address", c.farsight.url.as_deref().map_or_else(|| "not set".to_string(), without_credentials), "It goes with FARSIGHT_TOKEN in .env."),
        row(
            "Networks",
            list(c.constellation.networks.iter().map(|n| format!("{} ({}{})", n.name, without_credentials(&n.appview_url), if n.enabled { "" } else { ", off" }))),
            "Which AppView serves which servers is part of the install; only each network's background refresh rate is a setting.",
        ),
        row("Order networks are asked in", list(&c.constellation.cascade.order), "Part of the install, with the networks."),
        row(
            "Which accounts Prism keeps",
            registry::value_at(&ctx.running_json, "scope.policy").as_str().unwrap_or_default().replace('_', " "),
            "Changing it re-indexes everything; it needs its own plan.",
        ),
    ]);
    for (name, s) in &c.services {
        rows.push(row(
            &format!("Extra service: {name}"),
            format!(
                "{}{}",
                s.proxy_url.as_deref().map_or_else(|| "no address".to_string(), without_credentials),
                if s.allow_private_network == Some(true) { ", private network allowed" } else { "" }
            ),
            "Where requests go is a decision about Prism's network safety, made at install.",
        ));
    }
    rows.push(row("Admin, database and kryphocron post settings", "see everything Prism is running with".to_string(), "Set in app.toml: they change how Prism itself runs."));
    rows
}

/// `GET /admin/settings/installed`: what was set at install, read-only.
pub async fn installed(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    render(
        StatusCode::OK,
        &InstalledPage {
            css: css(),
            nav: Some(Nav::under(&op, PageId::Settings)),
            title: "Set when Prism was installed".to_string(),
            rows: installed_rows(&state.settings),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The running configuration never shows a URL's password.
    #[test]
    fn credentials_are_removed() {
        assert_eq!(without_credentials("https://user:secret@farsight.example.net/x"), "https://farsight.example.net/x");
        assert_eq!(without_credentials("https://farsight.example.net"), "https://farsight.example.net");
        let mut cfg = crate::config::FileConfig::default();
        cfg.farsight.url = Some("https://user:secret@farsight.example.net".to_string());
        let text = running_text(&cfg);
        assert!(text.contains("farsight.example.net") && !text.contains("secret"), "{text}");
    }
}
