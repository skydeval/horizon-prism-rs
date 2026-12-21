//! The admin pages, one file per screen, and what they share: the
//! navigation, the message page, command rows in plain words, and
//! enqueuing a command.

pub mod appearance;
pub mod apps;
pub mod aster;
pub mod umbrae;
pub mod umbrae_communities;
pub mod audit;
pub mod commands;
pub mod communities;
pub mod farsight;
pub mod health;
pub mod host_bans;
pub mod home;
pub mod indexing;
pub mod instance;
pub mod invites;
pub mod jobs;
pub mod labels;
pub mod login;
pub mod lookup;
pub mod lookup_bluesky;
pub mod lookup_labels;
pub mod members;
pub mod music;
pub mod network;
pub mod operators;
pub mod private;
pub mod problems;
pub mod refract;
pub mod relays;
pub mod settings;
pub mod setup;
pub mod stats;
pub mod storage;
pub mod thread_lens;
pub mod verification;

use askama::Template;
use axum::http::header::{LOCATION, REFERER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use chrono::{DateTime, Utc};
use serde_json::Value;

use super::auth::{self, Banners, Draft, Operator};
use super::menu::{self, Crumb, Current, MENU, PageId, SECTIONS, TABS, Tab};
use super::{ADMIN_JS_HREF, ADMIN_JS_SRI, AdminState, CSS_HREF, LivePage, blocks};
use crate::admin_executor::AdminCommand;
use crate::cli::dispatch::submit_as;

/// Where a page's `<title>` comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TitleFrom {
    /// The menu page's own name and product.
    Page,
    /// The Communities tab's title.
    Tab,
    /// The page's own title, the same text as its h1.
    Own,
}

/// The sidebar and frame of a signed-in page: who is signed in, where the
/// page sits in the menu, and the banners.
pub struct Nav {
    /// How the operator is named: handle, else DID.
    pub who: String,
    pub csrf: String,
    /// The menu item the page marks, or Appearance.
    pub current: PageId,
    /// Whether it marks it as the page itself or as a sub-page's parent.
    pub mark: Current,
    /// The Communities tab shown, if any.
    pub tab: Option<Tab>,
    /// Where `<title>` comes from.
    pub title_from: TitleFrom,
    /// Changes waiting for a restart, and settings that could not be used.
    pub banners: Banners,
    /// The classes of `<html>`: the operator's own look.
    pub theme: String,
    /// The pending ends, counted on the Pending ends tab's link.
    pub pending_ends: i64,
    /// The page's ancestors, outermost first: its breadcrumbs. Empty on a
    /// menu page.
    pub trail: Vec<Crumb>,
    /// Where the page is, which every form carries as `back`.
    pub here: String,
    /// The outcome of the action that returned here.
    pub notice: Option<Notice>,
    /// A refused form's draft: its fields refilled, its problems shown.
    pub draft: Option<Draft>,
}

/// A heading of the sidebar with its items.
pub struct SectionView {
    pub key: &'static str,
    pub label: &'static str,
    pub items: Vec<ItemView>,
}

/// An item of the sidebar.
pub struct ItemView {
    pub href: &'static str,
    pub name: &'static str,
    pub tag: Option<&'static str>,
    /// ` aria-current="…"`, or nothing.
    pub current_attr: &'static str,
}

/// A Communities tab's link.
pub struct TabLink {
    pub href: &'static str,
    pub name: &'static str,
    pub current: bool,
    /// A count beside the name, shown when above 0.
    pub count: i64,
}

impl Nav {
    fn with(op: &Operator, current: PageId, mark: Current, tab: Option<Tab>, title_from: TitleFrom) -> Self {
        debug_assert!(current.built(), "{current:?} is not built");
        Self {
            who: op.who().to_string(),
            csrf: op.csrf.clone(),
            current,
            mark,
            tab,
            title_from,
            banners: op.banners,
            theme: op.theme.class(),
            pending_ends: 0,
            trail: Vec::new(),
            here: op.here.clone(),
            notice: op.notice.clone(),
            draft: op.draft.clone(),
        }
    }

    /// A menu page's own GET, and Appearance's.
    #[must_use]
    pub fn page(op: &Operator, id: PageId) -> Self {
        Self::with(op, id, Current::Page, None, TitleFrom::Page)
    }

    /// A sub-page with a fixed parent: an account page, a command page,
    /// Installed and Running.
    #[must_use]
    pub fn under(op: &Operator, id: PageId) -> Self {
        let tab = (id == PageId::Communities).then_some(Tab::Accounts);
        Self { trail: menu::trail(&op.here), ..Self::with(op, id, Current::Parent, tab, TitleFrom::Own) }
    }

    /// A Communities tab.
    #[must_use]
    pub fn tab(op: &Operator, tab: Tab) -> Self {
        debug_assert!(tab.built(), "{tab:?} is not built");
        let mark = if tab == Tab::Communities { Current::Page } else { Current::Parent };
        Self { trail: menu::trail(tab.href()), ..Self::with(op, PageId::Communities, mark, Some(tab), TitleFrom::Tab) }
    }

    /// A page with no page of its own (a confirmation, a message, a
    /// refusal): it marks the page `back` is on.
    #[must_use]
    pub fn at(op: &Operator, back: &str) -> Self {
        let nav = match menu::locate(back) {
            Some((id, mark, tab)) => Self::with(op, id, mark, tab, TitleFrom::Own),
            None => Self::with(op, PageId::Settings, Current::Parent, None, TitleFrom::Own),
        };
        let mut trail = menu::trail(back);
        if let Some(name) = menu::name_of(back) {
            trail.push(Crumb { href: back.to_string(), name });
        }
        // Its forms go back where it came from, not to the action's path.
        Self { trail, here: back.to_string(), ..nav }
    }

    /// The breadcrumbs' last step, the page shown: a tab's own name, else
    /// the page's title.
    #[must_use]
    pub fn crumb_title(&self, title: &str) -> String {
        match (self.title_from, self.tab) {
            (TitleFrom::Tab, Some(tab)) => tab.name().to_string(),
            _ => title.to_string(),
        }
    }

    /// The notice of section `id`.
    #[must_use]
    pub fn notice_at(&self, id: &str) -> Option<&Notice> {
        self.notice.as_ref().filter(|n| n.at.as_deref() == Some(id) && blocks::has(&self.here, id))
    }

    /// A notice with no section on this page: shown at the top of `main`.
    #[must_use]
    pub fn notice_top(&self) -> Option<&Notice> {
        self.notice.as_ref().filter(|n| n.at.as_deref().is_none_or(|a| !blocks::has(&self.here, a)))
    }

    /// The draft of section `id`.
    #[must_use]
    pub fn draft_at(&self, id: &str) -> Option<&Draft> {
        self.draft.as_ref().filter(|d| d.at.as_deref() == Some(id) && blocks::has(&self.here, id))
    }

    /// A draft with no section on this page: shown at the top of `main`.
    #[must_use]
    pub fn draft_top(&self) -> Option<&Draft> {
        self.draft.as_ref().filter(|d| d.at.as_deref().is_none_or(|a| !blocks::has(&self.here, a)))
    }

    /// A field of the form in section `at`: as typed in its draft, else
    /// `stored`.
    #[must_use]
    pub fn typed(&self, at: &str, name: &str, stored: &str) -> String {
        match self.draft_at(at) {
            Some(d) => d.value(name).unwrap_or_default().to_string(),
            None => stored.to_string(),
        }
    }

    /// [`Self::typed`] for one of several forms in a section, told apart by
    /// a field: the draft applies when its `key` field is `key_value` (a
    /// missing one counts as empty).
    #[must_use]
    pub fn typed_for(&self, at: &str, key: &str, key_value: &str, name: &str, stored: &str) -> String {
        match self.draft_for(at, key, key_value) {
            Some(d) => d.value(name).unwrap_or_default().to_string(),
            None => stored.to_string(),
        }
    }

    /// Whether a problem of the draft of section `at` names the field.
    #[must_use]
    pub fn invalid(&self, at: &str, name: &str) -> bool {
        self.draft_at(at).is_some_and(|d| d.names(name))
    }

    /// [`Self::invalid`] for one of several forms in a section.
    #[must_use]
    pub fn invalid_for(&self, at: &str, key: &str, key_value: &str, name: &str) -> bool {
        self.draft_for(at, key, key_value).is_some_and(|d| d.names(name))
    }

    /// The draft of section `at` whose `key` field is `key_value`.
    #[must_use]
    pub fn draft_for(&self, at: &str, key: &str, key_value: &str) -> Option<&Draft> {
        self.draft_at(at).filter(|d| d.value(key).unwrap_or_default() == key_value)
    }

    /// The admin script's path.
    #[must_use]
    pub fn js(&self) -> &'static str {
        ADMIN_JS_HREF.as_str()
    }

    /// Its integrity value.
    #[must_use]
    pub fn sri(&self) -> &'static str {
        ADMIN_JS_SRI.as_str()
    }

    /// The last crumb: where the back link goes.
    #[must_use]
    pub fn parent(&self) -> Option<&Crumb> {
        self.trail.last()
    }

    /// The sidebar's headings with their built items, the current one
    /// marked.
    #[must_use]
    pub fn sections(&self) -> Vec<SectionView> {
        MENU.iter()
            .filter(|(_, ids)| !ids.is_empty())
            .map(|(key, ids)| {
                let (_, k, label) = SECTIONS.iter().find(|(s, _, _)| s == key).copied().unwrap_or((*key, "", ""));
                SectionView {
                    key: k,
                    label,
                    items: ids
                        .iter()
                        .map(|id| {
                            let p = id.page();
                            let mark = if *id == self.current { self.mark } else { Current::No };
                            ItemView { href: p.href, name: p.name, tag: p.tag, current_attr: mark.attr() }
                        })
                        .collect(),
                }
            })
            .collect()
    }

    /// Whether the page shown is `id` (or a sub-page of it).
    #[must_use]
    pub fn is(&self, id: PageId) -> bool {
        self.current == id
    }

    /// Whether the page shown is Appearance.
    #[must_use]
    pub fn on_appearance(&self) -> bool {
        self.is(PageId::Appearance)
    }

    /// The `<title>` text, before " · Horizon-Prism admin".
    #[must_use]
    pub fn title_or(&self, title: &str) -> String {
        match (self.title_from, self.tab) {
            (TitleFrom::Page, _) => self.current.title(),
            (TitleFrom::Tab, Some(tab)) => tab.title(),
            _ => title.to_string(),
        }
    }

    /// The line above the h1.
    #[must_use]
    pub fn eyebrow(&self) -> String {
        self.current.eyebrow()
    }

    /// A Communities tab, with the count its Pending ends link shows.
    #[must_use]
    pub fn tab_with(op: &Operator, tab: Tab, pending_ends: i64) -> Self {
        Self { pending_ends, ..Self::tab(op, tab) }
    }

    /// The Communities tabs, the current one marked, Pending ends with its
    /// count.
    #[must_use]
    pub fn tabs(&self) -> Vec<TabLink> {
        TABS.iter()
            .map(|t| TabLink { href: t.href(), name: t.name(), current: self.tab == Some(*t), count: if *t == Tab::Pending { self.pending_ends } else { 0 } })
            .collect()
    }
}

/// Where Cancel and Back go: the form's own `back` field, else the page the
/// browser came from (`Referer`, this host only), else `fallback`. Each is
/// used only when [`menu::safe_back`] accepts it, so the result is always a
/// page of this admin, written as a relative path.
#[must_use]
pub fn back_to(state: &AdminState, headers: &HeaderMap, form_back: Option<&str>, fallback: &str) -> String {
    if let Some(b) = form_back.filter(|b| menu::safe_back(b)) {
        return b.to_string();
    }
    let referer = headers.get(REFERER).and_then(|v| v.to_str().ok()).and_then(|r| url::Url::parse(r).ok()).and_then(|u| {
        let host = match u.port() {
            Some(port) => format!("{}:{port}", u.host_str()?),
            None => u.host_str()?.to_string(),
        };
        (u.scheme() == "https" && host.eq_ignore_ascii_case(&state.public_hostname)).then(|| match u.query() {
            Some(q) => format!("{}?{q}", u.path()),
            None => u.path().to_string(),
        })
    });
    if let Some(r) = referer.filter(|r| menu::safe_back(r)) {
        return r;
    }
    fallback.to_string()
}

/// A link on a message page.
#[derive(Debug, Clone)]
pub struct Link {
    pub href: String,
    pub label: String,
}

#[derive(Template)]
#[template(path = "message.html")]
struct MessagePage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    message: String,
    link: Option<Link>,
}

/// The stylesheet's path, for templates.
#[must_use]
pub fn css() -> &'static str {
    CSS_HREF.as_str()
}

/// Render a template with a status. A page that loads the admin script
/// asks for the policy that lets it run ([`LivePage`]).
pub fn render(status: StatusCode, page: &impl Template) -> Response {
    match page.render() {
        Ok(html) => {
            let live = html.contains(ADMIN_JS_HREF.as_str());
            let mut response = (status, Html(html)).into_response();
            if live {
                response.extensions_mut().insert(LivePage);
            }
            response
        }
        Err(error) => {
            tracing::error!(event = "admin_render_failed", %error, "an admin page failed to render");
            (StatusCode::INTERNAL_SERVER_ERROR, "page error").into_response()
        }
    }
}

/// A page with one message.
pub fn message(
    _state: &AdminState,
    nav: Option<Nav>,
    status: StatusCode,
    title: &str,
    text: &str,
    link: Option<(&str, &str)>,
) -> Response {
    render(
        status,
        &MessagePage {
            css: css(),
            nav,
            title: title.to_string(),
            message: text.to_string(),
            link: link.map(|(href, label)| Link {
                href: href.to_string(),
                label: label.to_string(),
            }),
        },
    )
}

/// A database failure, said plainly and logged.
pub fn internal_error(state: &AdminState, error: &sqlx::Error) -> Response {
    tracing::error!(event = "admin_page_failed", %error, "an admin page could not read the database");
    message(
        state,
        None,
        StatusCode::INTERNAL_SERVER_ERROR,
        "Something went wrong",
        "Prism could not read its database just now. Try again in a moment.",
        Some(("/admin", "Home")),
    )
}

/// Any other `/admin` path.
pub async fn not_found() -> Response {
    render(
        StatusCode::NOT_FOUND,
        &MessagePage {
            css: css(),
            nav: None,
            title: "Not found".to_string(),
            message: "There is no page here.".to_string(),
            link: Some(Link {
                href: "/admin".to_string(),
                label: "Home".to_string(),
            }),
        },
    )
}

/// Where an action's answer goes: the page the form was on and its
/// section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Return {
    /// A path [`menu::safe_back`] accepts.
    pub to: String,
    /// The section, checked by [`menu::valid_at`].
    pub at: Option<String>,
}

impl Return {
    /// The form's `back` (else the `Referer`, else `fallback`, the
    /// action's own page) and its `at`.
    #[must_use]
    pub fn new(state: &AdminState, headers: &HeaderMap, back: Option<&str>, at: Option<&str>, fallback: &str) -> Self {
        Self { to: back_to(state, headers, back, fallback), at: menu::checked_at(at) }
    }

    /// The same page, in another section.
    #[must_use]
    pub fn at(self, at: Option<&str>) -> Self {
        Self { at: menu::checked_at(at), ..self }
    }
}

/// `303` to `to` with `pairs` and the section `at` added to its query,
/// then `#{at}`. A `Location` that is not a valid header value is `to`'s
/// path alone.
#[must_use]
pub fn see_other(to: &str, pairs: &[(&str, &str)], at: Option<&str>) -> Response {
    let mut all: Vec<(&str, &str)> = pairs.to_vec();
    if let Some(a) = at {
        all.push(("at", a));
    }
    let mut location = menu::with_params(to, &all);
    if let Some(a) = at {
        location.push('#');
        location.push_str(a);
    }
    let value = HeaderValue::try_from(location).or_else(|_| HeaderValue::try_from(to.split_once('?').map_or(to, |(p, _)| p)));
    match value {
        Ok(v) => (StatusCode::SEE_OTHER, [(LOCATION, v)]).into_response(),
        Err(_) => Redirect::to("/admin").into_response(),
    }
}

/// A refused form: kept as a draft for the operator's session, and
/// answered with the page it was on, which shows it again with its
/// problems.
#[must_use]
pub fn draft_back(state: &AdminState, op: &Operator, ret: &Return, fields: Vec<(String, String)>, problems: Vec<(Option<String>, String)>) -> Response {
    let token = auth::keep_draft(state, op, Draft { fields, problems, at: ret.at.clone(), info: None });
    see_other(&ret.to, &[("draft", &token)], ret.at.as_deref())
}

/// A form that changed nothing: back to its page, which says so.
#[must_use]
pub fn nothing_back(state: &AdminState, op: &Operator, ret: &Return, text: &str) -> Response {
    let token = auth::keep_draft(state, op, Draft { fields: Vec::new(), problems: Vec::new(), at: ret.at.clone(), info: Some(text.to_string()) });
    see_other(&ret.to, &[("draft", &token)], ret.at.as_deref())
}

/// A problem with no field named.
#[must_use]
pub fn problem(text: &str) -> Vec<(Option<String>, String)> {
    vec![(None, text.to_string())]
}

/// A problem with the field `name`.
#[must_use]
pub fn problem_with(name: &str, text: &str) -> Vec<(Option<String>, String)> {
    vec![(Some(name.to_string()), text.to_string())]
}

/// A form's fields, owned.
#[must_use]
pub fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
}

/// Queue a command for the signed-in operator; its id.
async fn submit(state: &AdminState, op: &Operator, cmd: &AdminCommand) -> Result<i64, Response> {
    let (command, _) = cmd.to_row();
    match submit_as(&state.pool, cmd, Some(&op.did)).await {
        Ok(id) => {
            metrics::counter!("admin_commands_enqueued_total", "command" => command).increment(1);
            tracing::info!(event = "admin_command_enqueued", id, command, did = %op.did, "admin command queued from the web UI");
            Ok(id)
        }
        Err(error) => Err(internal_error(state, &error)),
    }
}

/// Wait up to [`AdminState::command_wait`] for command `id` to finish,
/// reading its state every 100 ms; its last state.
pub async fn wait_for(state: &AdminState, id: i64) -> Option<String> {
    let until = tokio::time::Instant::now() + state.command_wait;
    loop {
        let now: Option<String> = sqlx::query_scalar("SELECT state FROM admin_commands WHERE id = $1").bind(id).fetch_optional(&state.pool).await.ok().flatten();
        if matches!(now.as_deref(), Some("done" | "failed")) || tokio::time::Instant::now() >= until {
            return now;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100).min(until.saturating_duration_since(tokio::time::Instant::now()))).await;
    }
}

/// Queue a command and wait briefly for it: its id and its last state.
///
/// # Errors
///
/// The page of a database failure.
pub async fn enqueue_wait(state: &AdminState, op: &Operator, cmd: &AdminCommand) -> Result<(i64, Option<String>), Response> {
    let id = submit(state, op, cmd).await?;
    let last = if state.command_wait.is_zero() { None } else { wait_for(state, id).await };
    Ok((id, last))
}

/// Queue a command, wait briefly for it, and return to where the form
/// was, with the command's outcome as a notice there.
pub async fn enqueue_back(state: &AdminState, op: &Operator, cmd: &AdminCommand, ret: Return) -> Response {
    match enqueue_wait(state, op, cmd).await {
        Ok((id, _)) => see_other(&ret.to, &[("done", &id.to_string())], ret.at.as_deref()),
        Err(response) => response,
    }
}

/// Queue a command and go to its page, which links back to `back`: the
/// restart, whose page reloads until Prism is back.
pub async fn enqueue_to(state: &AdminState, op: &Operator, cmd: &AdminCommand, back: &str) -> Response {
    match submit(state, op, cmd).await {
        Ok(id) => see_other(&format!("/admin/commands/{id}"), &[("back", back)], None),
        Err(response) => response,
    }
}

/// The outcome of an action, shown where it was done.
#[derive(Debug, Clone)]
pub struct Notice {
    /// The section it belongs to; none: the top of the page.
    pub at: Option<String>,
    pub text: String,
    /// Done, rather than failed or still running.
    pub ok: bool,
    /// A failure, said as an alert.
    pub alert: bool,
    pub link: Option<Link>,
    /// An `operator add` refused for its host: send it again allowing it.
    pub offer: Option<commands::HostOffer>,
}

type NoticeRow = (String, Value, String, Option<Value>);

/// The notice of command `done` for operator `did`, when it is theirs and
/// at most 10 minutes old; `here` is where it is shown.
///
/// # Errors
///
/// Database errors.
pub async fn notice_of(state: &AdminState, did: &str, done: &str, at: Option<String>, here: &str) -> Result<Option<Notice>, sqlx::Error> {
    let Ok(id) = done.parse::<i64>() else {
        return Ok(None);
    };
    let row: Option<NoticeRow> = sqlx::query_as(
        "SELECT command, args, state, result FROM admin_commands WHERE id = $1 AND requested_by = $2 AND created_at > now() - interval '10 minutes'",
    )
    .bind(id)
    .bind(did)
    .fetch_optional(&state.pool)
    .await?;
    let Some((command, args, run, result)) = row else {
        return Ok(None);
    };
    let notice = match run.as_str() {
        "done" => Notice { at, text: outcome(&command, &run, result.as_ref()), ok: true, alert: false, link: None, offer: None },
        "failed" => {
            let error = result.as_ref().and_then(|r| r.get("error")).and_then(Value::as_str).unwrap_or("no reason given").to_string();
            let offer = (command == "operator add" && error.contains("not on the allowed list")).then(|| commands::HostOffer {
                input: args.get("input").and_then(Value::as_str).unwrap_or_default().to_string(),
                note: args.get("note").and_then(Value::as_str).unwrap_or_default().to_string(),
            });
            Notice { at, text: format!("Not done: {error}"), ok: false, alert: true, link: None, offer }
        }
        _ => Notice {
            at,
            text: "Still running in the background.".to_string(),
            ok: false,
            alert: false,
            link: Some(Link { href: menu::with_params(&format!("/admin/commands/{id}"), &[("back", here)]), label: "See its progress".to_string() }),
            offer: None,
        },
    };
    let mut notice = notice;
    crate::admin::people::swap_dids(state, vec![&mut notice.text]).await?;
    Ok(Some(notice))
}

/// An account: its current handle (empty when none checks out) and DID.
pub struct AccountRow {
    pub handle: String,
    pub did: String,
}

/// `dids`, in order, with their current handles
/// ([`crate::admin::people::handles`]).
///
/// # Errors
///
/// Database errors.
pub async fn accounts(state: &AdminState, dids: &[String]) -> Result<Vec<AccountRow>, sqlx::Error> {
    let handles = crate::admin::people::handles(state, dids).await?;
    Ok(dids.iter().map(|did| AccountRow { handle: handles.get(did).cloned().unwrap_or_default(), did: did.clone() }).collect())
}

/// A time as pages show it.
#[must_use]
pub fn when(t: DateTime<Utc>) -> String {
    t.format("%Y-%m-%d %H:%M UTC").to_string()
}

/// [`when`] for a time that may be missing.
#[must_use]
pub fn when_opt(t: Option<DateTime<Utc>>) -> String {
    t.map_or_else(|| "—".to_string(), when)
}

fn arg<'a>(args: &'a Value, key: &str) -> &'a str {
    args.get(key).and_then(Value::as_str).unwrap_or("?")
}

/// For a label command the label service took or refused as out of its
/// scope: who applied it, in words.
fn sent_to(result: Option<&Value>) -> String {
    let Some(r) = result else { return String::new() };
    match (r.get("appliedBy").and_then(Value::as_str), r.get("service").and_then(Value::as_str)) {
        (Some("service"), Some(s)) => format!(" (sent to {s})"),
        (Some("prism"), Some(s)) => format!(" (applied by Prism: outside {s}'s scope)"),
        _ => String::new(),
    }
}

/// A command in plain words.
#[must_use]
pub fn describe(command: &str, args: &Value) -> String {
    match command {
        "member add" => format!("Add member {}", arg(args, "did")),
        "member remove" if args.get("not_sanction") == Some(&Value::Bool(true)) => format!("Remove member {} (not a sanction)", arg(args, "did")),
        "member remove" => format!("Remove member {}", arg(args, "did")),
        "invites disable" if args.get("auto") == Some(&Value::Bool(true)) => format!("Turn off inviting for {} (enough of their invitees were sanctioned)", arg(args, "did")),
        "invites disable" => format!("Turn off inviting for {}", arg(args, "did")),
        "invites enable" => format!("Turn inviting back on for {}", arg(args, "did")),
        "invites invalidate" => match args.get("code").and_then(Value::as_str) {
            Some(c) => format!("Invalidate invite code {} of {}", crate::invites::code::shown(c), arg(args, "did")),
            None => format!("Invalidate the unused invite codes of {}", arg(args, "did")),
        },
        "invites grant" => format!("Give {} {} bonus invites", arg(args, "did"), args.get("count").and_then(Value::as_u64).unwrap_or(0)),
        "invites disable-branch" if args.get("codes") == Some(&Value::Bool(true)) => {
            format!("Turn off inviting for {} and everyone they brought in, and invalidate their unused codes", arg(args, "did"))
        }
        "invites disable-branch" => format!("Turn off inviting for {} and everyone they brought in", arg(args, "did")),
        "member deny" => format!("Deny {}", arg(args, "did")),
        "member allow" => format!("Lift the denial of {}", arg(args, "did")),
        "operator add" => format!("Add operator {}", arg(args, "input")),
        "operator remove" => format!("Remove operator {}", arg(args, "did")),
        "operator host add" => format!("Allow sign-in from {}", arg(args, "pattern")),
        "operator host remove" => format!("Stop allowing sign-in from {}", arg(args, "pattern")),
        "scope rebuild" if args.get("dry_run") == Some(&Value::Bool(true)) => "Check the clean-up of the accounts Prism follows".to_string(),
        "scope rebuild" => "Clean up the accounts Prism follows now".to_string(),
        "backfill" => format!("Sync {} again", arg(args, "did")),
        "resync" => "Re-sync private data and members".to_string(),
        "deadletter replay" => format!("Try record {} again", arg(args, "id")),
        "deadletter drop" => format!("Dismiss record {}", arg(args, "id")),
        "deadletter sweep" if args.get("dry_run") == Some(&Value::Bool(true)) => "Count the records Prism would now set aside".to_string(),
        "deadletter sweep" => "Clear out the records Prism would now set aside".to_string(),
        "farsight status" => "Ask Farsight for its status".to_string(),
        "farsight prime" => format!("Ask Farsight to read {} again", arg(args, "did")),
        "label service check" => "Check that the label service takes Prism's label requests".to_string(),
        "label add" | "label remove" => {
            let verb = if command == "label add" { "Add label" } else { "Remove label" };
            let into = if command == "label add" { "to" } else { "from" };
            format!("{verb} \"{}\" {into} {}", labels::label_name(arg(args, "val")), arg(args, "subject"))
        }
        "farsight forget" => format!("Forget remembered blocks of {}", arg(args, "did")),
        "music remove-song" => format!("Stop sharing song {} of {}", arg(args, "song"), arg(args, "did")),
        "music sharing" => format!(
            "Turn {} the music sharing of {}",
            if args.get("off").and_then(Value::as_bool) == Some(true) { "off" } else { "on" },
            arg(args, "did")
        ),
        "music grant" => format!("Put {} on the Amp list", arg(args, "did")),
        "music revoke" => format!("Take {} off the Amp list", arg(args, "did")),
        "raised-limits add" => format!("Put {} on the Raised limits list", arg(args, "did")),
        "raised-limits remove" => format!("Take {} off the Raised limits list", arg(args, "did")),
        "umbrae ban" => format!("Ban {} from Umbrae", arg(args, "did")),
        "umbrae unban" => format!("Lift {}'s Umbrae ban", arg(args, "did")),
        "lists sync" => format!("Sync list {}", arg(args, "uri")),
        "lists purge" => format!("Clean up the lists of {}", arg(args, "did")),
        "indexing public-scope" => format!(
            "Set indexing to {}",
            match arg(args, "value") {
                "kryphocron_only" => "Kryphocron only",
                "community" => "Community",
                "full" => "Full network",
                other => other,
            }
        ),
        "indexing status" => "Read the public data status".to_string(),
        "indexing full-trial start" => "Start a full network trial".to_string(),
        "indexing full-trial end" => "End the full network trial".to_string(),
        "indexing full-trial keep" => "Keep the full network on after its trial".to_string(),
        "indexing full-trial bounds" => "Change the full network trial's limits".to_string(),
        "indexing full-trial check" => "Check the full network trial again".to_string(),
        "indexing full-trial dismiss" => "Dismiss the full network trial's result".to_string(),
        "indexing full-trial status" => "Read the full network trial's status".to_string(),
        "indexing full-complete" => match args.get("group").and_then(Value::as_str) {
            Some(g) => format!("Mark the full network's {g} history complete by hand"),
            None => "Mark the full network's histories complete by hand".to_string(),
        },
        "firehose forget-cap" => format!("Forget the remembered capability of relay {}", arg(args, "label")),
        "settings set" => {
            let names: Vec<String> = args
                .get("changes")
                .and_then(Value::as_array)
                .map(|changes| changes.iter().filter_map(|c| c.get("key").and_then(Value::as_str)).map(setting_name).collect())
                .unwrap_or_default();
            format!("Change settings: {}", names.join(", "))
        }
        "restart" => "Restart Prism".to_string(),
        "refract check" => format!("Check {} for its community now", arg(args, "did")),
        "refract end" => format!("Remove {} from Refract", arg(args, "did")),
        "refract keep" if args.get("keep") == Some(&Value::Bool(false)) => format!("Release the pending end {}", arg(args, "scope")),
        "refract keep" => format!("Keep the pending end {}", arg(args, "scope")),
        "host ban add" => {
            let on = |k: &str| args.get(k).and_then(Value::as_bool) == Some(true);
            let switches = crate::host_bans::Switches { accounts: on("accounts"), connections: on("connections"), links: on("links") };
            format!("Ban {} ({})", arg(args, "pattern"), switches.words())
        }
        "host ban remove" if args.get("expired") == Some(&Value::Bool(true)) => "Lift a server ban at its expiry".to_string(),
        "host ban remove" => "Lift a server ban".to_string(),
        "account ban addresses" => format!("Block the addresses {} called from", arg(args, "did")),
        "account ban addresses remove" => format!("Lift the address blocks from {}'s ban", arg(args, "did")),
        other => other.to_string(),
    }
}

/// A setting's name on its page, else its key.
#[must_use]
pub fn setting_name(key: &str) -> String {
    let networks: Vec<String> = key
        .strip_prefix("constellation.networks[")
        .and_then(|rest| rest.split_once(']'))
        .map(|(name, _)| vec![name.to_string()])
        .unwrap_or_default();
    crate::admin::settings::registry::lookup(key, &networks).map_or_else(
        || key.to_string(),
        |(section, field)| if section.fields.len() == 1 { section.title } else { format!("{} ({})", section.title, field.label.to_lowercase()) },
    )
}

/// A finished or waiting command's outcome in plain words.
#[must_use]
pub fn outcome(command: &str, state: &str, result: Option<&Value>) -> String {
    let r = result.cloned().unwrap_or(Value::Null);
    let status = r.get("status").and_then(Value::as_str).unwrap_or("");
    match state {
        "queued" => return "Waiting to run".to_string(),
        "running" => return "Running".to_string(),
        "failed" => {
            let error = r.get("error").and_then(Value::as_str).unwrap_or("no reason given");
            return format!("Failed: {error}");
        }
        _ => {}
    }
    match (command, status) {
        ("member add", "added") => "Added. Their first sync is queued.".to_string(),
        ("member add", "already_member") => "Already a member; nothing changed.".to_string(),
        ("member remove", _) => "Removed. Their data here is being deleted in the background.".to_string(),
        ("invites disable" | "invites enable", _) if r.get("changed") == Some(&Value::Bool(false)) => "Nothing changed.".to_string(),
        ("invites disable", _) => "Inviting is off for them. Their unused codes still work unless you invalidate them.".to_string(),
        ("invites enable", _) => "Inviting is on again for them.".to_string(),
        ("invites invalidate", _) => {
            let n = r.get("invalidated").and_then(Value::as_u64).unwrap_or(0);
            format!("{n} code{} invalidated.", if n == 1 { "" } else { "s" })
        }
        ("invites grant", _) => format!("Given. They hold {} now.", r.get("available").and_then(Value::as_i64).unwrap_or(0)),
        ("invites disable-branch", _) => {
            let n = |k: &str| r.get(k).and_then(Value::as_u64).unwrap_or(0);
            let codes = if n("codes") > 0 { format!(", and {} unused codes invalidated", n("codes")) } else { String::new() };
            format!("Inviting is off for {} account{}{codes}.", n("accounts"), if n("accounts") == 1 { "" } else { "s" })
        }
        ("member deny", "denied") if r.get("removed") == Some(&Value::Bool(true)) => {
            "Denied, and removed as a member. Their data here is being deleted in the background.".to_string()
        }
        ("member deny", "denied") => "Denied.".to_string(),
        ("member deny", "already_denied") => "Was already denied; nothing changed.".to_string(),
        ("member allow", "allowed") => "The denial is lifted. They are not a member until added.".to_string(),
        ("member allow", "not_denied") => "Was not denied; nothing changed.".to_string(),
        ("operator add", "added" | "already_operator") => {
            let host = r.get("host").and_then(Value::as_str).unwrap_or("?");
            let first = if status == "added" { "Added." } else { "Already an operator; their server was updated." };
            let added = if r.get("host_added") == Some(&Value::Bool(true)) {
                format!(" Sign-in from {host} is now allowed.")
            } else {
                String::new()
            };
            let closed = if r.get("setup_closed") == Some(&Value::Bool(true)) { " First-run setup is closed." } else { "" };
            format!("{first}{added}{closed}")
        }
        ("operator remove", _) => "Removed. Their sessions have ended.".to_string(),
        ("operator host add", _) if r.get("added") == Some(&Value::Bool(false)) => "Was already allowed.".to_string(),
        ("operator host add", _) => "Allowed.".to_string(),
        ("operator host remove", _) if r.get("any_host") == Some(&Value::Bool(true)) => {
            "Removed. The list is now empty, so an operator on any server can sign in.".to_string()
        }
        ("operator host remove", _) => "Removed.".to_string(),
        ("settings set", _) => {
            let changed = r.get("changed").and_then(Value::as_array).cloned().unwrap_or_default();
            let now = changed.iter().filter(|c| c.get("applies").and_then(Value::as_str) == Some("now")).count();
            match (now, changed.len() - now) {
                (_, 0) => "Saved, and in use now.".to_string(),
                (0, _) => "Saved. It applies after a restart.".to_string(),
                _ => "Saved. Some changes are in use now; the others apply after a restart.".to_string(),
            }
        }
        ("restart", _) => "Prism is restarting.".to_string(),
        ("refract check", _) if r.get("due") == Some(&Value::Bool(true)) => "It is checked now.".to_string(),
        ("refract check", _) => "It is a candidate now and is checked at once.".to_string(),
        ("refract end", _) if r.get("state").and_then(Value::as_str) == Some("removed") => {
            "Removed: it is no longer checked, and only adding it again brings it back.".to_string()
        }
        ("refract end", _) => "It is ending; its data here is deleted in the background. Only adding it again brings it back.".to_string(),
        ("refract keep", _) if r.get("keep") == Some(&Value::Bool(false)) => "Released; its time starts again.".to_string(),
        ("refract keep", _) => "Kept: these accounts stay hidden but are not ended.".to_string(),
        ("scope rebuild", _) if r.get("dry_run") == Some(&Value::Bool(true)) => {
            let n = |k: &str| r.get(k).and_then(Value::as_u64).unwrap_or(0);
            let sweeps = n("sweeps");
            format!(
                "Checked; nothing was changed. {} accounts are still needed. The clean-up would add {} and remove {}{}.",
                n("justified"),
                n("would_add"),
                n("would_purge"),
                match sweeps {
                    0 | 1 => String::new(),
                    s => format!(", which takes {s} nightly runs"),
                }
            )
        }
        ("scope rebuild", _) => "Started. The clean-up runs in the background, as the nightly one does.".to_string(),
        ("backfill", _) => "Queued. The sync runs in the background.".to_string(),
        ("resync", _) => {
            let n = |k: &str| r.get(k).and_then(Value::as_u64).unwrap_or(0);
            format!("Re-sync started: {} private-access checks and {} member re-syncs queued.", n("authz_jobs"), n("resync_jobs"))
        }
        ("label add" | "label remove" | "label service check", _) if r.get("words").and_then(Value::as_str).is_some() => {
            r.get("words").and_then(Value::as_str).unwrap_or_default().to_string()
        }
        ("label add", _) if r.get("added") == Some(&Value::Bool(false)) => "It already had this label; nothing changed.".to_string(),
        ("label add", _) => "Added. Apps see it at once.".to_string(),
        ("label remove", _) if r.get("removed") == Some(&Value::Bool(false)) => "It did not have this label; nothing changed.".to_string(),
        ("label remove", _) => "Removed. Apps see it without the label at once.".to_string(),
        ("farsight prime", _) => "Farsight was asked to read the account again; it does so in the background.".to_string(),
        ("farsight forget", _) => {
            let n = r.get("forgotten").and_then(Value::as_u64).unwrap_or(0);
            format!("Forgot {n} remembered block{}.", if n == 1 { "" } else { "s" })
        }
        ("music remove-song", _) if r.get("removed") == Some(&Value::Bool(false)) => "That song was already removed; nothing changed.".to_string(),
        ("music remove-song", _) => "Removed: the song is no longer shared, though it stays in the member's own list.".to_string(),
        ("music sharing", _) if r.get("changed") == Some(&Value::Bool(false)) => "Nothing changed.".to_string(),
        ("music sharing", _) if r.get("off") == Some(&Value::Bool(true)) => "Sharing is off for this member: nobody sees their songs, whatever they tick.".to_string(),
        ("music sharing", _) => "Sharing is on again for this member.".to_string(),
        ("music grant", _) if r.get("added") == Some(&Value::Bool(false)) => "Already on the Amp list; nothing changed.".to_string(),
        ("music grant", _) => "Added to the Amp list.".to_string(),
        ("music revoke", _) if r.get("removed") == Some(&Value::Bool(false)) => "Not on the Amp list; nothing changed.".to_string(),
        ("music revoke", _) => "Taken off the Amp list. Their music lists are kept.".to_string(),
        ("raised-limits add", _) if r.get("added") == Some(&Value::Bool(false)) => "Already on the Raised limits list; nothing changed.".to_string(),
        ("raised-limits add", _) => "Added to the Raised limits list: their raised limits apply now.".to_string(),
        ("raised-limits remove", _) if r.get("removed") == Some(&Value::Bool(false)) => "Not on the Raised limits list; nothing changed.".to_string(),
        ("raised-limits remove", _) => "Taken off the Raised limits list: the usual limits apply now.".to_string(),
        ("umbrae ban", _) if r.get("banned") == Some(&Value::Bool(false)) => "Already banned from Umbrae; nothing changed.".to_string(),
        ("umbrae ban", _) => "Banned from Umbrae: their Umbrae posts are hidden from everyone but moderators now.".to_string(),
        ("umbrae unban", _) if r.get("lifted") == Some(&Value::Bool(false)) => "Not banned from Umbrae; nothing changed.".to_string(),
        ("umbrae unban", _) => "Umbrae ban lifted: they may use Umbrae here again now.".to_string(),
        ("lists purge", _) => {
            let n = |k: &str| r.get("deleted").and_then(|d| d.get(k)).and_then(Value::as_u64).unwrap_or(0);
            format!(
                "Cleaned up: {} lists, {} list entries, {} list blocks and {} list mutes deleted here.",
                n("lists"),
                n("list_items"),
                n("list_blocks"),
                n("list_mutes")
            )
        }
        ("host ban add", _) => {
            let pattern = r.get("pattern").and_then(Value::as_str).unwrap_or("?");
            let words = r.get("switches").and_then(Value::as_str).unwrap_or("");
            let finding = if r.get("finding") == Some(&Value::Bool(true)) { " Its accounts are being found in the background." } else { "" };
            format!("Banned {pattern} ({words}).{finding}")
        }
        ("host ban remove", _) if r.get("removed") == Some(&Value::Bool(false)) => "It was already lifted; nothing changed.".to_string(),
        ("host ban remove", _) => {
            let n = r.get("lifted").and_then(Value::as_u64).unwrap_or(0);
            let accounts = if n > 0 { format!(" {n} account{} no longer banned.", if n == 1 { " is" } else { "s are" }) } else { String::new() };
            match (r.get("pattern").and_then(Value::as_str), r.get("source_did").and_then(Value::as_str)) {
                (Some(p), _) => format!("Lifted the ban on {p}.{accounts}"),
                (None, Some(did)) => format!("Lifted one address block from {did}'s ban."),
                (None, None) => format!("Lifted.{accounts}"),
            }
        }
        ("account ban addresses", _) => {
            let n = |k: &str| r.get(k).and_then(Value::as_u64).unwrap_or(0);
            let shared = if n("shared") > 0 { format!(" {} shared address{} left out.", n("shared"), if n("shared") == 1 { "" } else { "es" }) } else { String::new() };
            format!(
                "Blocked {} address{} from {}'s ban, for {} days.{shared}",
                n("blocked"),
                if n("blocked") == 1 { "" } else { "es" },
                r.get("did").and_then(Value::as_str).unwrap_or("?"),
                n("days")
            )
        }
        ("account ban addresses remove", _) => {
            let n = r.get("lifted").and_then(Value::as_u64).unwrap_or(0);
            format!("Lifted {n} address block{}.", if n == 1 { "" } else { "s" })
        }
        ("deadletter replay", _) => "Tried again: the record was read from its server and processed.".to_string(),
        ("deadletter drop", _) => "Dismissed.".to_string(),
        ("deadletter sweep", _) => {
            let n = |k: &str| r.get(k).and_then(Value::as_u64).unwrap_or(0);
            let (removed, kept) = (n("removed"), n("kept"));
            let verb = if r.get("dry_run") == Some(&Value::Bool(true)) {
                "would be taken"
            } else if removed == 1 {
                "was taken"
            } else {
                "were taken"
            };
            format!(
                "{removed} record{} from accounts Prism does not keep {verb} off the list; {kept} stay{}.",
                if removed == 1 { "" } else { "s" },
                if kept == 1 { "s" } else { "" }
            )
        }
        _ => "Done.".to_string(),
    }
}

/// A command as the pages list it.
pub struct CommandRow {
    pub id: i64,
    pub when: String,
    pub who: String,
    pub what: String,
    pub state: String,
    pub outcome: String,
    pub raw: String,
    /// The command's own name and arguments, for offers on its page.
    pub command: String,
    pub args: Value,
}

/// The row type commands are read as.
pub type CommandTuple = (i64, String, Value, String, Option<Value>, DateTime<Utc>, Option<String>, Option<String>);

/// The columns of a [`CommandTuple`], with the requester's stored handle.
pub const COMMAND_COLUMNS: &str = "c.id, c.command, c.args, c.state, c.result, c.created_at, c.requested_by, a.handle";

impl CommandRow {
    #[must_use]
    pub fn from_tuple((id, command, args, state, result, created, requested_by, handle): CommandTuple) -> Self {
        let who = match (requested_by, handle) {
            (None, _) => "command line".to_string(),
            (Some(s), _) if s == crate::invites::SYSTEM_AUTO => "automatic (invites)".to_string(),
            (Some(s), _) if s.starts_with("system:") => "automatic".to_string(),
            (Some(_), Some(h)) => h,
            (Some(did), None) => did,
        };
        let raw = result
            .as_ref()
            .map_or_else(String::new, |r| serde_json::to_string_pretty(r).unwrap_or_default());
        Self {
            id,
            when: when(created),
            who,
            what: describe(&command, &args) + &sent_to(result.as_ref()),
            outcome: outcome(&command, &state, result.as_ref()),
            state,
            raw,
            command,
            args,
        }
    }

    /// `rows` with every account in their requester, words and outcome
    /// shown by handle (one batch); the raw result stays as it is.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn by_handle(state: &AdminState, rows: &mut [Self]) -> Result<(), sqlx::Error> {
        let texts = rows.iter_mut().flat_map(|r| [&mut r.who, &mut r.what, &mut r.outcome]).collect();
        crate::admin::people::swap_dids(state, texts).await
    }

    /// Whether the command has not finished.
    #[must_use]
    pub fn pending(&self) -> bool {
        matches!(self.state.as_str(), "queued" | "running")
    }

    /// Its state in a word.
    #[must_use]
    pub fn state_words(&self) -> &str {
        match self.state.as_str() {
            "queued" => "waiting",
            "running" => "running",
            "done" => "done",
            "failed" => "failed",
            other => other,
        }
    }
}

/// The word a typed confirmation needs for an account (§5.5): its stored
/// handle, else the last eight characters of its DID.
pub async fn typed_word(state: &AdminState, did: &str) -> Result<String, sqlx::Error> {
    let handle: Option<String> = sqlx::query_scalar("SELECT handle FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)")
        .bind(did)
        .fetch_optional(&state.pool)
        .await?
        .flatten();
    Ok(handle.unwrap_or_else(|| did.chars().rev().take(8).collect::<Vec<_>>().into_iter().rev().collect()))
}

/// Whether a typed word matches, ignoring case and surrounding space.
#[must_use]
pub fn typed_matches(expected: &str, typed: Option<&str>) -> bool {
    typed.is_some_and(|t| t.trim().trim_start_matches('@').eq_ignore_ascii_case(expected))
}

/// A hidden field of a confirmation form.
pub struct Hidden {
    pub name: String,
    pub value: String,
}

/// The confirmation page of a destructive action (§5.5): what will happen
/// in plain words, and for a typed one, the word to type.
#[derive(Template)]
#[template(path = "confirm.html")]
pub struct ConfirmPage {
    pub css: &'static str,
    pub nav: Option<Nav>,
    pub title: String,
    pub what: String,
    pub undo: String,
    pub action: String,
    pub csrf: String,
    pub hidden: Vec<Hidden>,
    pub typed: Option<String>,
    pub button: String,
    pub error: Option<String>,
    /// Where Cancel goes, carried as a hidden field so a wrong typed word
    /// keeps it.
    pub back: String,
    /// The section the form was in: the confirmation takes its place, and
    /// the return lands there.
    pub at: Option<String>,
}

/// What a confirmation page says and sends (§5.5).
pub struct Confirm<'a> {
    pub title: &'a str,
    pub what: String,
    pub undo: &'a str,
    pub action: &'a str,
    pub hidden: Vec<Hidden>,
    pub typed: Option<String>,
    pub button: &'a str,
}

impl Confirm<'_> {
    /// The page, for `op`, with Cancel going to `back`, in place of the
    /// section `at`.
    #[must_use]
    pub fn page(self, op: &Operator, back: &str, at: Option<&str>) -> ConfirmPage {
        ConfirmPage {
            css: css(),
            nav: Some(Nav::at(op, back)),
            title: self.title.to_string(),
            what: self.what,
            undo: self.undo.to_string(),
            action: self.action.to_string(),
            csrf: op.csrf.clone(),
            hidden: self.hidden,
            typed: self.typed,
            button: self.button.to_string(),
            error: None,
            back: back.to_string(),
            at: menu::checked_at(at),
        }
    }
}

/// A hidden field.
#[must_use]
pub fn hidden_field(name: &str, value: &str) -> Hidden {
    Hidden { name: name.to_string(), value: value.to_string() }
}

/// Run a confirmed action: the confirmation page on the first POST, its
/// error when the typed word is wrong, else `None` (go ahead).
#[must_use]
pub fn confirmed(page: ConfirmPage, confirm: Option<&str>, typed: Option<&str>) -> Option<Response> {
    if confirm != Some("yes") {
        return Some(render(StatusCode::OK, &page));
    }
    if let Some(word) = page.typed.clone()
        && !typed_matches(&word, typed)
    {
        let mut page = page;
        page.error = Some(format!("Type {word} exactly to confirm."));
        return Some(render(StatusCode::BAD_REQUEST, &page));
    }
    None
}

/// A byte count in words: "12.3 GB".
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn bytes(n: f64) -> String {
    const UNITS: [&str; 5] = ["bytes", "KB", "MB", "GB", "TB"];
    let mut v = n.max(0.0);
    let mut unit = 0;
    while v >= 1000.0 && unit < UNITS.len() - 1 {
        v /= 1000.0;
        unit += 1;
    }
    if unit == 0 { format!("{v:.0} {}", UNITS[0]) } else { format!("{v:.1} {}", UNITS[unit]) }
}

/// How long ago, in words.
#[must_use]
pub fn ago(t: DateTime<Utc>) -> String {
    let secs = (Utc::now() - t).num_seconds().max(0);
    match secs {
        0..60 => "just now".to_string(),
        60..120 => "a minute ago".to_string(),
        120..3600 => format!("{} minutes ago", secs / 60),
        3600..7200 => "an hour ago".to_string(),
        7200..172_800 => format!("{} hours ago", secs / 3600),
        _ => format!("{} days ago", secs / 86_400),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn commands_read_in_plain_words() {
        assert_eq!(describe("member add", &json!({"did": "did:plc:x"})), "Add member did:plc:x");
        assert_eq!(outcome("member add", "done", Some(&json!({"status": "added"}))), "Added. Their first sync is queued.");
        assert_eq!(outcome("member add", "failed", Some(&json!({"error": "denied"}))), "Failed: denied");
        assert_eq!(outcome("member add", "queued", None), "Waiting to run");
        assert!(outcome("operator host remove", "done", Some(&json!({"any_host": true}))).contains("any server"));
        assert!(typed_matches("alice.example.com", Some(" @Alice.Example.com ")));
        assert!(!typed_matches("alice.example.com", Some("bob")));
        assert!(!typed_matches("alice.example.com", None));
        assert_eq!(bytes(512.0), "512 bytes");
        assert_eq!(bytes(12_345_678_900.0), "12.3 GB");
        let dry = json!({"dry_run": true, "justified": 10, "would_add": 1, "would_purge": 7000, "sweeps": 2});
        assert_eq!(describe("scope rebuild", &json!({"dry_run": true})), "Check the clean-up of the accounts Prism follows");
        assert!(outcome("scope rebuild", "done", Some(&dry)).contains("remove 7000, which takes 2 nightly runs"));
    }
}
