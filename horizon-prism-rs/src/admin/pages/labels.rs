//! Labels (`/admin/labels`, admin-ui design §6.9): the labels this Prism
//! applies, filterable by account or post and by label; add a label (the
//! six values of `LABEL_VALUES`, each explained) and remove one. Adding
//! `!takedown` and removing any label are typed (the account's handle),
//! since a removal deletes a stored row. With moderation services
//! configured, a card for each, public and kryphocron apart: its label
//! stream and its stored labels in figures. Then the page's settings: the
//! moderation services (`moderation.services`, `moderation.kryphocron_services`).
//!
//! An account or post is typed as a handle, a DID, an `at://` address or a
//! post's link (`https://<app>/profile/<handle-or-did>/post/<id>`). A link
//! is only read for its path; Prism never fetches it (§5.10). A handle is
//! resolved both ways through the identity resolver.

use std::net::SocketAddr;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::{Confirm, Nav, Return, back_to, confirmed, css, enqueue_back, hidden_field, render, typed_word, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, require};
use crate::admin::menu::PageId;
use crate::admin::settings::view::{self, Place, SettingsBlock};
use crate::admin_executor::AdminCommand;
use crate::admin_executor::commands::LABEL_VALUES;
use crate::db::locks::uri_author;
use crate::moderation::subscriber::{Role, SourceStatus};

/// Labels per page.
pub const PAGE: i64 = 100;

/// Each label value: its name and what Prism does with it.
pub const MEANINGS: [(&str, &str, &str); 6] = [
    ("!takedown", "Take down", "Prism treats it as if it did not exist, everywhere. On an account, that includes all of its posts."),
    ("!hide", "Hide", "A post is left out of feeds and threads. Opening it directly still shows it, with the label."),
    ("porn", "Porn", "Apps put it behind a warning or hide it, following each person's own content settings."),
    ("sexual", "Sexually suggestive", "Apps put it behind a warning or hide it, following each person's own content settings."),
    ("nudity", "Nudity (not sexual)", "Apps put it behind a warning or hide it, following each person's own content settings."),
    ("graphic-media", "Graphic (violence or gore)", "Apps put it behind a warning or hide it, following each person's own content settings."),
];

/// A label value's name in words.
#[must_use]
pub fn label_name(val: &str) -> &str {
    MEANINGS.iter().find(|(v, _, _)| *v == val).map_or(val, |(_, name, _)| name)
}

/// What an operator typed, as Prism reads it: an account, or a record of
/// one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subject {
    pub did: String,
    /// The record's `at://` address, for a post or another record.
    pub uri: Option<String>,
}

impl Subject {
    /// The subject a label is stored under.
    #[must_use]
    pub fn key(&self) -> &str {
        self.uri.as_deref().unwrap_or(&self.did)
    }
}

fn is_did(s: &str) -> bool {
    proto_blue::syntax::Did::is_valid(s)
}

/// A DID or a handle (resolved both ways) to its DID.
async fn actor(state: &AdminState, actor: &str) -> Result<String, String> {
    super::members::account(state, actor).await
}

/// Whether a record key or collection segment is plain enough to store.
fn segment_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= 512 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:~-".contains(&b))
}

/// What the operator typed, read (§6.9, §6.10). A handle is resolved; a
/// link is read for its path only.
///
/// # Errors
///
/// A plain-words problem.
pub async fn read_subject(state: &AdminState, input: &str) -> Result<Subject, String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("Enter a handle, a DID, or a post's link.".to_string());
    }
    if let Some(rest) = input.strip_prefix("at://") {
        let mut parts = rest.split('/');
        let who = parts.next().unwrap_or_default();
        let did = actor(state, who).await?;
        return match (parts.next(), parts.next(), parts.next()) {
            (None | Some(""), None, None) => Ok(Subject { did, uri: None }),
            (Some(collection), Some(rkey), None) if segment_ok(collection) && segment_ok(rkey) => {
                Ok(Subject { uri: Some(format!("at://{did}/{collection}/{rkey}")), did })
            }
            _ => Err("That at:// address is not an account's or a record's.".to_string()),
        };
    }
    if input.starts_with("https://") || input.starts_with("http://") {
        let unreadable = || "Prism cannot read that link. Paste a post's link (…/profile/…/post/…), its at:// address, a handle or a DID.".to_string();
        let url = url::Url::parse(input).map_err(|_| unreadable())?;
        let path: Vec<&str> = url.path().split('/').filter(|s| !s.is_empty()).collect();
        return match path.as_slice() {
            ["profile", who] => Ok(Subject { did: actor(state, who).await?, uri: None }),
            ["profile", who, "post", rkey] if segment_ok(rkey) => {
                let did = actor(state, who).await?;
                Ok(Subject { uri: Some(format!("at://{did}/app.bsky.feed.post/{rkey}")), did })
            }
            _ => Err(unreadable()),
        };
    }
    Ok(Subject { did: actor(state, input).await?, uri: None })
}

/// A stored subject (a DID, or an at-uri whose author is a DID), as a
/// confirmation sends it back; nothing is resolved.
fn stored_subject(subject: &str) -> Option<Subject> {
    let subject = subject.trim();
    if is_did(subject) {
        return Some(Subject { did: subject.to_string(), uri: None });
    }
    let did = uri_author(subject).filter(|d| is_did(d))?;
    Some(Subject { did: did.to_string(), uri: Some(subject.to_string()) })
}

/// A stored label as the page lists it.
pub struct LabelRow {
    pub subject: String,
    /// "account", "post" or "record".
    pub kind: String,
    /// The account's stored handle, else its DID.
    pub who: String,
    pub val: String,
    pub name: String,
    pub when: String,
    /// Who applied it: this Prism, or a moderation service's DID.
    pub source: String,
    /// A moderation service's list ("public" or "kryphocron"); empty for
    /// this Prism's own, and for a service no longer configured.
    pub source_role: String,
    /// An operator's own label, which the page can remove.
    pub removable: bool,
    /// Why a service's label does not apply, when it does not.
    pub note: String,
}

/// What kind of thing a subject is, in a word.
#[must_use]
pub fn kind(subject: &str) -> &'static str {
    if !subject.starts_with("at://") {
        "account"
    } else if subject.split('/').nth(3) == Some("app.bsky.feed.post") {
        "post"
    } else {
        "record"
    }
}

type LabelTuple = (String, String, DateTime<Utc>, Option<String>);

/// Labels on `did` and its records (or on one `uri`), newest first.
///
/// # Errors
///
/// Database errors.
pub async fn labels_of(state: &AdminState, filter: Option<&Subject>, val: Option<&str>, limit: i64, offset: i64) -> Result<Vec<LabelRow>, sqlx::Error> {
    let (did, uri) = match filter {
        Some(s) => (Some(s.did.clone()), s.uri.clone()),
        None => (None, None),
    };
    let rows: Vec<LabelTuple> = sqlx::query_as(
        "SELECT l.subject, l.val, l.created_at, a.handle FROM labels l \
         LEFT JOIN dids ad ON ad.did = CASE WHEN l.subject LIKE 'at://%' THEN split_part(substr(l.subject, 6), '/', 1) ELSE l.subject END \
         LEFT JOIN actors a ON a.id = ad.id \
         WHERE ($1::text IS NULL OR ($2::text IS NULL AND (l.subject = $1 OR left(l.subject, length($1) + 6) = 'at://' || $1 || '/')) OR l.subject = $2) \
           AND ($3::text IS NULL OR l.val = $3) \
         ORDER BY l.created_at DESC, l.id DESC LIMIT $4 OFFSET $5",
    )
    .bind(did)
    .bind(uri)
    .bind(val)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(subject, val, at, handle)| {
            let author = uri_author(&subject).unwrap_or(&subject).to_string();
            LabelRow {
                kind: kind(&subject).to_string(),
                who: handle.unwrap_or(author),
                name: label_name(&val).to_string(),
                when: when(at),
                subject,
                val,
                source: "This Prism".to_string(),
                source_role: String::new(),
                removable: true,
                note: String::new(),
            }
        })
        .collect())
}

/// A label value offered in the form.
pub struct Choice {
    pub val: &'static str,
    pub name: &'static str,
    pub meaning: &'static str,
    pub selected: bool,
}

/// The choices, with `selected` marked.
#[must_use]
pub fn choices(selected: &str) -> Vec<Choice> {
    MEANINGS.iter().map(|(val, name, meaning)| Choice { val, name, meaning, selected: *val == selected }).collect()
}

#[derive(Template)]
#[template(path = "labels.html")]
struct LabelsPage {
    css: &'static str,
    nav: Option<Nav>,
    title: String,
    q: String,
    val: String,
    problem: Option<String>,
    rows: Vec<LabelRow>,
    filters: Vec<Choice>,
    choices: Vec<Choice>,
    /// The add form's account or post, prefilled from the filter.
    subject: String,
    page: i64,
    prev: Option<String>,
    next: Option<String>,
    /// The moderation services.
    settings: SettingsBlock,
    /// Each moderation service's label stream, public and kryphocron apart,
    /// each group only when its list is not empty.
    groups: Vec<ServiceGroup>,
    /// The services' takedowns, when any service is configured or any
    /// takedown is stored.
    takedowns: Option<TakedownsCard>,
}

/// The takedowns card: figures read from `takedowns`.
pub struct TakedownsCard {
    pub active: String,
    pub removing: String,
    pub restoring: String,
    pub waiting: String,
    /// In work over an hour, its latest attempt failed in Prism.
    pub failing: String,
    /// The longest-waiting row in work, with its last error.
    pub oldest: String,
    /// How many restores were abandoned in the last 24 hours, in words.
    pub abandoned_count: String,
    pub abandoned: Vec<Abandoned>,
}

/// A restore that gave up on the PDS.
pub struct Abandoned {
    pub subject: String,
    pub when: String,
    pub error: String,
}

/// The takedowns card, or `None` with no service (of either list) and
/// nothing stored. With a kryphocron service configured, or a kryphocron
/// record among them, each figure names its part on kryphocron records.
#[allow(clippy::cast_precision_loss)]
async fn takedowns_card(state: &AdminState, services: bool, kryphocron: bool) -> Result<Option<TakedownsCard>, sqlx::Error> {
    use crate::admin::health::count;

    let f = crate::moderation::takedowns::figures(&state.pool).await?;
    let stored = f.active + f.removing + f.restoring > 0 || !f.abandoned.is_empty();
    if !services && !stored {
        return Ok(None);
    }
    let k = &f.kryphocron;
    let split = kryphocron || k.active + k.removing + k.restoring + k.abandoned > 0;
    let figure = |all: i64, part: i64| {
        if split { format!("{} ({} on kryphocron records)", count(all as f64), count(part as f64)) } else { count(all as f64) }
    };
    let oldest = match &f.oldest {
        None => "none".to_string(),
        Some((subject, since, error)) => {
            let error = error.as_deref().map(|e| format!(" ({e})")).unwrap_or_default();
            format!("{subject}, since {}{error}", when(*since))
        }
    };
    Ok(Some(TakedownsCard {
        active: figure(f.active, k.active),
        removing: figure(f.removing, k.removing),
        restoring: figure(f.restoring, k.restoring),
        waiting: figure(f.waiting, k.waiting),
        failing: figure(f.failing, k.failing),
        abandoned_count: figure(i64::try_from(f.abandoned.len()).unwrap_or(i64::MAX), k.abandoned),
        oldest,
        abandoned: f
            .abandoned
            .into_iter()
            .map(|(subject, at, error)| Abandoned { subject, when: when(at), error: error.unwrap_or_default() })
            .collect(),
    }))
}

/// One list's moderation services on the Labels page.
pub struct ServiceGroup {
    pub heading: &'static str,
    pub rows: Vec<ServiceRow>,
}

/// One moderation service on the Labels page.
pub struct ServiceRow {
    pub did: String,
    pub role: Role,
    /// How its label stream stands, in words, with the last connect error.
    pub connection: String,
    /// At its stream's head, or behind for how long.
    pub head: String,
    pub last_seq: String,
    /// The newest label's age at the last read.
    pub label_age: String,
    pub in_force: String,
    pub unverified: String,
    /// Dropped, with the misrouted part named.
    pub dropped: String,
    /// When the last misrouted label came, when one has.
    pub last_misrouted: Option<String>,
}

/// Whether a source is at its head, or behind and for how long.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn head_words(s: &SourceStatus, now: DateTime<Utc>) -> String {
    match s.behind_since {
        None => "at its head".to_string(),
        Some(since) => format!("behind for {}", crate::admin::health::minutes((now - since).num_seconds() as f64)),
    }
}

/// A label stream's state in words.
#[must_use]
pub fn connection_words(s: &crate::moderation::subscriber::SourceStatus) -> String {
    use crate::moderation::subscriber::Connection;

    match &s.connection {
        Connection::Starting => "not connected yet".to_string(),
        Connection::CatchingUp if s.replaying => "catching up (replaying after the service's restart)".to_string(),
        Connection::CatchingUp => "catching up".to_string(),
        Connection::Connected => "connected".to_string(),
        Connection::Reconnecting => match s.disconnected_since {
            Some(since) => format!("reconnecting since {}", when(since)),
            None => "reconnecting".to_string(),
        },
        Connection::Stuck { cursor } => format!("stuck at cursor {cursor}: a frame does not decode"),
        Connection::NoEndpoint { reason } => format!("no usable endpoint in its document ({reason})"),
    }
}

/// The moderation services' rows, of both lists: the streams' state and the
/// stored labels' figures.
#[allow(clippy::cast_precision_loss)]
async fn service_rows(state: &AdminState) -> Result<Vec<ServiceRow>, sqlx::Error> {
    use crate::admin::health::count;

    let Some(statuses) = &state.health.moderation else {
        return Ok(Vec::new());
    };
    let sources = statuses.all();
    if sources.is_empty() {
        return Ok(Vec::new());
    }
    let dids: Vec<String> = sources.iter().map(|s| s.did.clone()).collect();
    let figures = crate::moderation::sources::figures(&state.pool, &dids).await?;
    let now = Utc::now();
    Ok(sources
        .iter()
        .map(|s| {
            let f = figures.iter().find(|(d, _)| *d == s.did).map(|(_, f)| f.clone()).unwrap_or_default();
            let connection = match &s.last_error {
                Some(error) if s.disconnected_since.is_some() => format!("{}; the last connect failed: {error}", connection_words(s)),
                _ => connection_words(s),
            };
            let dropped = if s.misrouted > 0 {
                format!("{} dropped, {} misrouted", count(s.dropped as f64), count(s.misrouted as f64))
            } else {
                count(s.dropped as f64)
            };
            ServiceRow {
                did: s.did.clone(),
                role: s.role,
                connection,
                head: head_words(s, now),
                last_seq: s.last_seq.map_or_else(|| "none yet".to_string(), |n| n.to_string()),
                label_age: s.lag_secs.map_or_else(|| "unknown".to_string(), |n| format!("{} s", count(n as f64))),
                in_force: count(f.in_force as f64),
                unverified: format!("{} ({} in the last 24 hours)", count(f.unverified as f64), count(f.unverified_day as f64)),
                dropped,
                last_misrouted: s
                    .last_misrouted_at
                    .map(|t| format!("{} ago", crate::admin::health::minutes((now - t).num_seconds() as f64))),
            }
        })
        .collect())
}

#[derive(Debug, Default, Deserialize)]
pub struct LabelsQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub val: String,
    pub page: Option<i64>,
    /// `advanced` opens the settings' Advanced fold.
    pub open: Option<String>,
}

fn page_link(q: &str, val: &str, page: i64) -> String {
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("q", q)
        .append_pair("val", val)
        .append_pair("page", &page.to_string())
        .finish();
    format!("/admin/labels?{query}")
}

/// `GET /admin/labels`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<LabelsQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let page = q.page.unwrap_or(0).max(0);
    let val = LABEL_VALUES.iter().find(|v| **v == q.val.trim()).copied();
    let text = q.q.trim().to_string();
    let (filter, problem) = if text.is_empty() {
        (None, None)
    } else {
        match read_subject(&state, &text).await {
            Ok(s) => (Some(s), None),
            Err(problem) => (None, Some(problem)),
        }
    };
    let mut rows = if problem.is_some() {
        Vec::new()
    } else {
        match labels_of(&state, filter.as_ref(), val, PAGE + 1, page * PAGE).await {
            Ok(rows) => rows,
            Err(e) => return super::internal_error(&state, &e),
        }
    };
    let sections = view::sections_at(Place::Page(PageId::Labels), &state.settings.networks());
    let settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let (kryphocron_services, services): (Vec<ServiceRow>, Vec<ServiceRow>) = match service_rows(&state).await {
        Ok(s) => s.into_iter().partition(|r| r.role == Role::Kryphocron),
        Err(e) => return super::internal_error(&state, &e),
    };
    let takedowns = match takedowns_card(&state, !services.is_empty() || !kryphocron_services.is_empty(), !kryphocron_services.is_empty()).await {
        Ok(t) => t,
        Err(e) => return super::internal_error(&state, &e),
    };
    let groups: Vec<ServiceGroup> = [("Public moderation services", services), ("Kryphocron moderation services", kryphocron_services)]
        .into_iter()
        .filter(|(_, rows)| !rows.is_empty())
        .map(|(heading, rows)| ServiceGroup { heading, rows })
        .collect();
    let has_next = rows.len() > usize::try_from(PAGE).unwrap_or(usize::MAX);
    rows.truncate(usize::try_from(PAGE).unwrap_or(usize::MAX));
    let val = val.unwrap_or_default();
    render(
        StatusCode::OK,
        &LabelsPage {
            css: css(),
            nav: Some(Nav::page(&op, PageId::Labels)),
            title: "Labels".to_string(),
            subject: filter.as_ref().map(|s| s.key().to_string()).unwrap_or_default(),
            q: text.clone(),
            val: val.to_string(),
            problem,
            rows,
            filters: choices(val),
            choices: choices(op.draft.as_ref().filter(|d| d.at.as_deref() == Some("label-add")).and_then(|d| d.value("val")).unwrap_or_default()),
            page,
            prev: (page > 0).then(|| page_link(&text, val, page - 1)),
            next: has_next.then(|| page_link(&text, val, page + 1)),
            settings,
            groups,
            takedowns,
        },
    )
}

#[derive(Debug, Default, Deserialize)]
pub struct LabelForm {
    #[serde(default)]
    pub csrf: String,
    /// What the operator typed (add), or the stored subject (remove, and a
    /// confirmation's second step).
    #[serde(default)]
    pub subject: String,
    #[serde(default)]
    pub val: String,
    pub confirm: Option<String>,
    pub typed: Option<String>,
    /// The page the form was on, for Cancel and the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// Where a label action returns.
fn ret(state: &AdminState, headers: &HeaderMap, form: &LabelForm) -> Return {
    Return::new(state, headers, form.back.as_deref(), form.at.as_deref(), "/admin/labels")
}

/// A refused form: again on its page, as typed, the problem said and its
/// field marked.
fn refuse(state: &AdminState, headers: &HeaderMap, op: &crate::admin::auth::Operator, form: &LabelForm, field: Option<&str>, text: &str) -> Response {
    let problems = field.map_or_else(|| super::problem(text), |f| super::problem_with(f, text));
    super::draft_back(state, op, &ret(state, headers, form), super::fields(&[("subject", &form.subject), ("val", &form.val)]), problems)
}

/// What a label does to its subject, for a confirmation.
fn on_what(subject: &Subject) -> String {
    match &subject.uri {
        Some(uri) => format!("the {} {uri}", kind(uri)),
        None => format!("the account {}", subject.did),
    }
}

/// `POST /admin/labels/add`: a label on an account or a record. Adding
/// `!takedown` is typed.
pub async fn add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let Some(val) = LABEL_VALUES.iter().find(|v| **v == form.val.trim()).copied() else {
        return refuse(&state, &headers, &op, &form, Some("val"), "Choose one of the labels on the page.");
    };
    // The confirmation sends the stored form back; anything else is read.
    let subject = match stored_subject(&form.subject) {
        Some(s) => s,
        None => match read_subject(&state, &form.subject).await {
            Ok(s) => s,
            Err(problem) => return refuse(&state, &headers, &op, &form, Some("subject"), &problem),
        },
    };
    if val == "!takedown" {
        let word = match typed_word(&state, &subject.did).await {
            Ok(w) => w,
            Err(e) => return super::internal_error(&state, &e),
        };
        let page = Confirm {
            title: "Take down",
            what: format!(
                "Prism treats {} as if it did not exist, everywhere it answers apps{}. Nothing is deleted; removing the label brings it back.",
                on_what(&subject),
                if subject.uri.is_none() { ", with all of its posts" } else { "" }
            ),
            undo: "People stop seeing it at once.",
            action: "/admin/labels/add",
            hidden: vec![hidden_field("subject", subject.key()), hidden_field("val", val)],
            typed: Some(word),
            button: "Take down",
        }
        .page(&op, &back_to(&state, &headers, form.back.as_deref(), "/admin/labels"), form.at.as_deref());
        if let Some(response) = confirmed(page, form.confirm.as_deref(), form.typed.as_deref()) {
            return response;
        }
    }
    enqueue_back(&state, &op, &AdminCommand::LabelAdd { subject: subject.key().to_string(), val: val.to_string() }, ret(&state, &headers, &form)).await
}

/// `POST /admin/labels/remove` (typed: the account's handle).
pub async fn remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<LabelForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let (Some(subject), Some(val)) = (stored_subject(&form.subject), LABEL_VALUES.iter().find(|v| **v == form.val.trim()).copied()) else {
        return refuse(&state, &headers, &op, &form, None, "That label cannot be removed from here.");
    };
    let word = match typed_word(&state, &subject.did).await {
        Ok(w) => w,
        Err(e) => return super::internal_error(&state, &e),
    };
    let page = Confirm {
        title: "Remove a label",
        what: format!("Prism deletes the label \"{}\" from {}.", label_name(val), on_what(&subject)),
        undo: "Apps see it without the label at once. Adding the label again puts it back.",
        action: "/admin/labels/remove",
        hidden: vec![hidden_field("subject", subject.key()), hidden_field("val", val)],
        typed: Some(word),
        button: "Remove label",
    }
    .page(&op, &back_to(&state, &headers, form.back.as_deref(), "/admin/labels"), form.at.as_deref());
    if let Some(response) = confirmed(page, form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::LabelRemove { subject: subject.key().to_string(), val: val.to_string() }, ret(&state, &headers, &form)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_and_kinds() {
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!(stored_subject(did), Some(Subject { did: did.into(), uri: None }));
        let uri = format!("at://{did}/app.bsky.feed.post/3k");
        assert_eq!(stored_subject(&uri), Some(Subject { did: did.into(), uri: Some(uri.clone()) }));
        assert_eq!(stored_subject("alice.example.com"), None);
        assert_eq!(stored_subject("at://alice.example.com/app.bsky.feed.post/3k"), None);
        assert_eq!(kind(did), "account");
        assert_eq!(kind(&uri), "post");
        assert_eq!(kind(&format!("at://{did}/app.bsky.graph.list/3k")), "record");
        assert_eq!(label_name("graphic-media"), "Graphic (violence or gore)");
        assert!(LABEL_VALUES.iter().all(|v| MEANINGS.iter().any(|(m, _, _)| m == v)));
        assert!(segment_ok("3kabc") && !segment_ok("a/b") && !segment_ok(""));
    }
}
