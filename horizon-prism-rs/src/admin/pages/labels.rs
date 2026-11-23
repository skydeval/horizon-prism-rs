//! Labels (`/admin/labels`, admin-ui design §6.9): the labels this Prism
//! applies, filterable by account or post and by label; add a label and
//! remove one. With a moderation service's label definitions read, the
//! form offers `!takedown`, `!hide` and the services' own labels, each
//! explained; with none, the six values of `LABEL_VALUES`. Adding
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
use serde_json::Value;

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

/// A label value's name in words, from Prism's own six.
#[must_use]
pub fn label_name(val: &str) -> &str {
    MEANINGS.iter().find(|(v, _, _)| *v == val).map_or(val, |(_, name, _)| name)
}

/// A label value's name in the offered set, else its value.
#[must_use]
pub fn offered_name(groups: &[ChoiceGroup], val: &str) -> String {
    groups.iter().flat_map(|g| &g.choices).find(|c| c.val == val).map_or_else(|| val.to_string(), |c| c.name.clone())
}

/// Global label values apps know without a labeler's definitions, beyond
/// the ones Prism explains itself.
const GLOBAL_VALUES: [&str; 8] = ["!warn", "!no-promote", "!no-unauthenticated", "gore", "nsfl", "dmca-violation", "doxxing", "corpse"];

/// What Prism does with a label of `val` on a public subject.
#[must_use]
pub fn what_prism_does(val: &str) -> String {
    if let Some((_, _, meaning)) = MEANINGS.iter().find(|(v, _, _)| *v == val) {
        return (*meaning).to_string();
    }
    if GLOBAL_VALUES.contains(&val) {
        "Prism adds it to the views it serves, as this Prism's own label, and hides nothing. Apps apply it with their own rules for this value.".to_string()
    } else {
        "Prism adds it to the views it serves, as this Prism's own label, and hides nothing. Apps apply it only if they know what this Prism means by it, which most do not.".to_string()
    }
}

/// The label values the form offers, grouped: Prism's own two, then each
/// configured moderation service with a kept answer (of `only`, when
/// given), in config order, each value once. With no answer kept, the six
/// of `LABEL_VALUES` in one group.
#[must_use]
pub fn offered(profiles: Option<&crate::moderation::profiles::Profiles>, only: Option<&[String]>) -> Vec<ChoiceGroup> {
    let own = |val: &str| {
        let (_, name, meaning) = MEANINGS.iter().find(|(v, _, _)| *v == val).copied().unwrap_or((val, val, ""));
        Choice { val: val.to_string(), name: name.to_string(), meaning: meaning.to_string(), description: String::new(), selected: false }
    };
    let sources: Vec<(String, Role, crate::moderation::profiles::Kept)> = profiles
        .map(|p| p.in_order())
        .unwrap_or_default()
        .into_iter()
        .filter(|(d, _, _)| only.is_none_or(|o| o.contains(d)))
        .filter_map(|(d, r, k)| k.filter(|k| k.answer.is_some()).map(|k| (d, r, k)))
        .collect();
    if sources.is_empty() {
        return vec![ChoiceGroup { label: String::new(), choices: LABEL_VALUES.iter().map(|v| own(v)).collect() }];
    }
    let mut groups = vec![ChoiceGroup { label: "Prism's own".to_string(), choices: vec![own("!takedown"), own("!hide")] }];
    let mut seen: Vec<String> = vec!["!takedown".into(), "!hide".into()];
    for (did, _, kept) in sources {
        let mut choices = Vec::new();
        for val in kept.label_values() {
            if seen.contains(&val) {
                continue;
            }
            seen.push(val.clone());
            let (name, description) = kept.definition(&val).and_then(crate::moderation::profiles::locale).unwrap_or_else(|| (val.clone(), String::new()));
            let description = as_sentence(description);
            choices.push(Choice { meaning: what_prism_does(&val), val, name, description, selected: false });
        }
        if !choices.is_empty() {
            groups.push(ChoiceGroup { label: kept.display_name().map_or_else(|| did.clone(), str::to_string), choices });
        }
    }
    groups
}

/// A labeler's description, trimmed and ending in a full stop, so it does
/// not run into Prism's own sentence after it.
fn as_sentence(description: String) -> String {
    let t = description.trim();
    if t.is_empty() || t.ends_with(['.', '!', '?', '…']) {
        return t.to_string();
    }
    format!("{t}.")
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
    /// An operator's own label, or the label service's, which the page can
    /// remove.
    pub removable: bool,
    /// The remove form's `source`: `own` or `service`.
    pub source_kind: &'static str,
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
                source_kind: "own",
                note: String::new(),
            }
        })
        .collect())
}

/// The label service as the page sees it.
pub struct LabelServiceView {
    pub did: String,
    /// Its name: its kept profile's, else its DID.
    pub name: String,
    /// Where its labels come from here: it and the kryphocron sources.
    pub srcs: Vec<String>,
}

/// The label service, when `moderation.label_service` is set.
#[must_use]
pub fn label_service(state: &AdminState) -> Option<LabelServiceView> {
    let m = &state.settings.running.moderation;
    let did = m.label_service()?.to_string();
    let name = state.health.profiles.as_ref().and_then(|p| p.get(&did)).and_then(|k| k.display_name().map(str::to_string)).unwrap_or_else(|| did.clone());
    let mut srcs = vec![did.clone()];
    srcs.extend(m.kryphocron_services.iter().cloned());
    Some(LabelServiceView { did, name, srcs })
}

type ServiceLabelTuple = (String, String, String, DateTime<Utc>, i64, Option<String>, bool, bool, Option<String>, Option<DateTime<Utc>>);

/// The label service's and the kryphocron sources' standing labels, one
/// row per source, subject and value, newest first.
///
/// # Errors
///
/// Database errors.
pub async fn service_labels_of(state: &AdminState, srcs: &[String], filter: Option<&Subject>, val: Option<&str>, limit: i64) -> Result<Vec<LabelRow>, sqlx::Error> {
    let (did, uri) = match filter {
        Some(s) => (Some(s.did.clone()), s.uri.clone()),
        None => (None, None),
    };
    let bound = crate::moderation::sources::BOUND_ROLE;
    let rows: Vec<ServiceLabelTuple> = sqlx::query_as(&format!(
        "SELECT e.src, e.uri, e.val, max(e.cts), count(*), max(m.role), bool_or(e.verified),                 COALESCE(bool_or({bound}), false), max(a.handle), max(e.exp)          FROM external_labels e LEFT JOIN moderation_sources m ON m.did = e.src          LEFT JOIN dids ad ON ad.did = CASE WHEN e.uri LIKE 'at://%' THEN split_part(substr(e.uri, 6), '/', 1) ELSE e.uri END          LEFT JOIN actors a ON a.id = ad.id          WHERE e.src = ANY($1) AND NOT e.neg            AND ($2::text IS NULL OR ($3::text IS NULL AND (e.uri = $2 OR left(e.uri, length($2) + 6) = 'at://' || $2 || '/')) OR e.uri = $3)            AND ($4::text IS NULL OR e.val = $4)          GROUP BY e.src, e.uri, e.val ORDER BY max(e.cts) DESC LIMIT $5"
    ))
    .bind(srcs)
    .bind(did)
    .bind(uri)
    .bind(val)
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;
    let now = Utc::now();
    Ok(rows
        .into_iter()
        .map(|(src, subject, val, cts, cids, role, verified, takes, handle, exp)| {
            let author = uri_author(&subject).unwrap_or(&subject).to_string();
            let mut notes = Vec::new();
            if cids > 1 {
                notes.push(format!("on {cids} versions"));
            }
            if role.is_none() {
                notes.push("the service is no longer configured".to_string());
            } else if !verified {
                notes.push("its signature did not verify".to_string());
            } else if exp.is_some_and(|e| e <= now) {
                notes.push("expired".to_string());
            } else if !takes {
                notes.push("not a subject this service's list takes".to_string());
            }
            LabelRow {
                kind: kind(&subject).to_string(),
                who: handle.unwrap_or(author),
                name: label_name(&val).to_string(),
                when: when(cts),
                subject,
                val,
                source: src,
                source_role: role.unwrap_or_default(),
                removable: true,
                source_kind: "service",
                note: notes.join("; "),
            }
        })
        .collect())
}

/// One label command sent to the label service in the last hour.
pub struct Waiting {
    pub what: String,
    pub subject: String,
    pub when: String,
    /// "in force here", "removed here" or "waiting for the service's
    /// stream".
    pub state: String,
}

type SentTuple = (String, Value, DateTime<Utc>, bool, bool);

/// The label commands of the last hour that were sent, newest first, at
/// most 20, each with what Prism holds of it now.
///
/// # Errors
///
/// Database errors.
pub async fn waiting(state: &AdminState, srcs: &[String]) -> Result<Vec<Waiting>, sqlx::Error> {
    let rows: Vec<SentTuple> = sqlx::query_as(
        "SELECT c.command, c.args, c.finished_at,                 EXISTS (SELECT 1 FROM external_labels e WHERE e.src = ANY($1) AND e.uri = c.args->>'subject' AND e.val = c.args->>'val'                         AND NOT e.neg AND e.received_at >= c.finished_at - interval '5 seconds'),                 EXISTS (SELECT 1 FROM external_labels e WHERE e.src = ANY($1) AND e.uri = c.args->>'subject' AND e.val = c.args->>'val' AND NOT e.neg)          FROM admin_commands c          WHERE c.command IN ('label add', 'label remove') AND c.state = 'done' AND c.result->>'appliedBy' = 'service'            AND c.finished_at > now() - interval '1 hour'          ORDER BY c.finished_at DESC, c.id DESC LIMIT 20",
    )
    .bind(srcs)
    .fetch_all(&state.pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(command, args, at, arrived, standing)| {
            let val = args.get("val").and_then(Value::as_str).unwrap_or_default();
            let adding = command == "label add";
            let state = if adding && arrived {
                "in force here"
            } else if !adding && !standing {
                "removed here"
            } else {
                "waiting for the service's stream"
            };
            Waiting {
                what: format!("{} \"{}\"", if adding { "Add" } else { "Remove" }, label_name(val)),
                subject: args.get("subject").and_then(Value::as_str).unwrap_or_default().to_string(),
                when: when(at),
                state: state.to_string(),
            }
        })
        .collect())
}

/// The note of each of Prism's own rows that a fallback applied: from the
/// newest done `label add` for its subject and value whose result says
/// Prism applied it. One statement.
async fn fallback_notes(state: &AdminState, rows: &mut [LabelRow]) -> Result<(), sqlx::Error> {
    let keys: Vec<String> = rows.iter().filter(|r| r.source_kind == "own").map(|r| format!("{}\u{1f}{}", r.subject, r.val)).collect();
    if keys.is_empty() {
        return Ok(());
    }
    let found: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT DISTINCT ON (c.args->>'subject', c.args->>'val') c.args->>'subject', c.args->>'val', c.result->>'appliedBy'          FROM admin_commands c WHERE c.command = 'label add' AND c.state = 'done'            AND (c.args->>'subject') || chr(31) || (c.args->>'val') = ANY($1)          ORDER BY c.args->>'subject', c.args->>'val', c.finished_at DESC, c.id DESC",
    )
    .bind(&keys)
    .fetch_all(&state.pool)
    .await?;
    let service = state.settings.running.moderation.label_service.clone();
    for r in rows.iter_mut().filter(|r| r.source_kind == "own") {
        if found.iter().any(|(s, v, by)| *s == r.subject && *v == r.val && by == "prism") {
            r.note = format!("Applied by Prism: outside {service}'s scope");
        }
    }
    Ok(())
}

/// A label value offered in the form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Choice {
    pub val: String,
    pub name: String,
    /// What Prism does with it.
    pub meaning: String,
    /// The labeler's own description; empty for Prism's own.
    pub description: String,
    pub selected: bool,
}

/// One group of the form's values: Prism's own, or one service's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChoiceGroup {
    /// Empty when the form offers Prism's six alone.
    pub label: String,
    pub choices: Vec<Choice>,
}

/// The offered values in one list (Look up's add form).
#[must_use]
pub fn choices(profiles: Option<&crate::moderation::profiles::Profiles>) -> Vec<Choice> {
    offered(profiles, None).into_iter().flat_map(|g| g.choices).collect()
}

/// The offered groups with `selected` marked.
#[must_use]
pub fn select(mut groups: Vec<ChoiceGroup>, selected: &str) -> Vec<ChoiceGroup> {
    for c in groups.iter_mut().flat_map(|g| g.choices.iter_mut()) {
        c.selected = c.val == selected;
    }
    groups
}

/// The filter's values: the offered ones and those in use on `rows`, with
/// `selected` marked.
#[must_use]
pub fn filter_choices(groups: &[ChoiceGroup], rows: &[LabelRow], selected: &str) -> Vec<Choice> {
    let mut out: Vec<Choice> = groups.iter().flat_map(|g| g.choices.iter().cloned()).collect();
    for r in rows {
        if !out.iter().any(|c| c.val == r.val) {
            out.push(Choice { val: r.val.clone(), name: r.name.clone(), meaning: String::new(), description: String::new(), selected: false });
        }
    }
    if !selected.is_empty() && !out.iter().any(|c| c.val == selected) {
        out.push(Choice { val: selected.to_string(), name: selected.to_string(), meaning: String::new(), description: String::new(), selected: false });
    }
    for c in &mut out {
        c.selected = c.val == selected;
    }
    out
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
    /// The add form's values, grouped.
    groups_offered: Vec<ChoiceGroup>,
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
    /// With a label service: what "This Prism" means on the list.
    own_note: Option<String>,
    /// The label commands sent in the last hour.
    waiting: Vec<Waiting>,
    /// Whether a label service is set (the Check now button).
    label_service: bool,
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
    /// Its label definitions: how many, read when.
    pub definitions: String,
    /// A kryphocron service's name, from its profile.
    pub name: Option<String>,
    /// The last read of its definitions, when it did not end well.
    pub last_read: Option<String>,
    /// The label service's card: its check in words, and what else it
    /// needs saying.
    pub label_service: Option<Vec<String>>,
}

/// A read of a service's definitions that did not end well, in words.
#[must_use]
pub fn read_words(k: &crate::moderation::profiles::Kept) -> Option<String> {
    use crate::moderation::profiles::outcome;

    let what = match k.outcome.as_str() {
        outcome::OK | outcome::UNCHANGED | "" => return None,
        outcome::REFUSED => "the service refused Prism's token (HTTP 401)",
        outcome::NOT_SERVED => "the service does not serve its profile",
        outcome::NOT_FOUND => "the service publishes no service record",
        outcome::NO_ENDPOINT => "no usable endpoint",
        outcome::INVALID => "the answer did not check",
        _ => "the service did not answer",
    };
    Some(match k.failing_since {
        Some(t) => format!("{what}, since {}", when(t)),
        None => what.to_string(),
    })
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
    let profiles = state.health.profiles.as_ref();
    Ok(sources
        .iter()
        .map(|s| {
            let f = figures.iter().find(|(d, _)| *d == s.did).map(|(_, f)| f.clone()).unwrap_or_default();
            let kept = profiles.and_then(|p| p.get(&s.did));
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
                definitions: match kept.as_ref().and_then(|k| k.answer.as_ref().map(|_| k)) {
                    Some(k) => format!("{} label{}, read {}", k.label_values().len(), if k.label_values().len() == 1 { "" } else { "s" }, k.fetched_at.map_or_else(String::new, when)),
                    None => "not read yet".to_string(),
                },
                name: kept.as_ref().filter(|_| s.role == Role::Kryphocron).and_then(|k| k.display_name().map(str::to_string)),
                last_read: kept.as_ref().and_then(read_words),
                label_service: None,
            }
        })
        .collect())
}

/// The label service card's line on the kryphocron labeler its Reveal list
/// names (`twin`, once read) against `kryphocron_services`, when they do
/// not match.
#[must_use]
pub fn twin_line(service: &str, twin: Option<&Option<String>>, kryphocron_services: &[String]) -> Option<String> {
    match twin? {
        Some(t) if !kryphocron_services.contains(t) => Some(format!(
            "{service}'s kryphocron labeler is {t}, which is not under Kryphocron moderation services: Prism does not read its labels."
        )),
        None if !kryphocron_services.is_empty() => {
            Some(format!("{service} names no kryphocron labeler of its own: the Kryphocron moderation services set up here are not its."))
        }
        _ => None,
    }
}

/// The rows' names from the offered set, and the note on a label of
/// Prism's whose value no moderation service lists.
fn name_rows(rows: &mut [LabelRow], groups: &[ChoiceGroup], profiles: Option<&crate::moderation::profiles::Profiles>) {
    let listed: Vec<String> = profiles.map(|p| p.in_order()).unwrap_or_default().into_iter().filter_map(|(_, _, k)| k).flat_map(|k| k.label_values()).collect();
    let any = profiles.is_some_and(crate::moderation::profiles::Profiles::any_answer);
    for r in rows {
        r.name = offered_name(groups, &r.val);
        if r.name == r.val {
            r.name = label_name(&r.val).to_string();
        }
        if r.source == "This Prism" && any && r.val != "!takedown" && r.val != "!hide" && !listed.contains(&r.val) && r.note.is_empty() {
            r.note = "Not one of the labels of the moderation services set up here.".to_string();
        }
    }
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

/// The Verification card's facts: off, or cairn's verifier with its last
/// read and how many accounts are verified.
async fn verification_words(state: &AdminState) -> String {
    let Some(v) = state.health.verification.as_ref() else {
        return "Verification is off: set [features] verification = true in app.toml and restart.".to_string();
    };
    let cairn = match v.copy().await {
        None => "cairn's trusted verifier: none read (no label service, or not read yet).".to_string(),
        Some(k) => {
            let who = match &k.verifier {
                Some(did) => super::aster::moderators(&state.pool, std::slice::from_ref(did))
                    .await
                    .ok()
                    .and_then(|m| m.into_iter().next())
                    .map_or_else(|| did.clone(), |m| if m.handle.is_empty() { m.did } else { format!("{} ({})", m.handle, m.did) }),
                None => "none".to_string(),
            };
            let read = k.checked_at.map_or_else(|| "never".to_string(), |t| format!("{} ({})", super::when(t), k.outcome));
            format!("cairn's trusted verifier (own, its stock records verified): {who}, last read {read}.")
        }
    };
    let count = v.state.verified_accounts().await.map_or_else(|_| "unknown".to_string(), |n| n.to_string());
    format!("{cairn} Verified accounts: {count}.")
}

/// `GET /admin/labels`.
pub async fn page(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Query(q): Query<LabelsQuery>) -> Response {
    let op = match require(&state, &headers, peer, Need::Page, None).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let page = q.page.unwrap_or(0).max(0);
    let val = Some(q.val.trim()).filter(|v| crate::moderation::profiles::valid_label_value(v));
    let profiles = state.health.profiles.as_ref();
    let service = label_service(&state);
    let offered_groups = offered(profiles, service.as_ref().map(|s| s.srcs.as_slice()));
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
    // With a label service, its standing labels (and the kryphocron
    // sources') come first, on the first page.
    let mut service_rows_shown = Vec::new();
    let mut waiting_rows = Vec::new();
    if let Some(ls) = &service
        && problem.is_none()
    {
        if page == 0 {
            match service_labels_of(&state, &ls.srcs, filter.as_ref(), val, PAGE).await {
                Ok(r) => service_rows_shown = r,
                Err(e) => return super::internal_error(&state, &e),
            }
        }
        match waiting(&state, &ls.srcs).await {
            Ok(w) => waiting_rows = w,
            Err(e) => return super::internal_error(&state, &e),
        }
        if let Err(e) = fallback_notes(&state, &mut rows).await {
            return super::internal_error(&state, &e);
        }
    }
    // The kryphocron labeler the label service names, once its Reveal list
    // is read: only that one's labels are removable through it.
    let twin: Option<Option<String>> = match (&service, state.health.aster_holders.as_ref().and_then(crate::aster::holders::RevealHolders::copy)) {
        (Some(ls), Some(c)) if c.service == ls.did && c.read() => Some(c.twin),
        _ => None,
    };
    if let (Some(ls), Some(tw)) = (&service, &twin) {
        let kryphocron = &state.settings.running.moderation.kryphocron_services;
        for r in service_rows_shown.iter_mut().filter(|r| kryphocron.contains(&r.source) && Some(&r.source) != tw.as_ref()) {
            r.removable = false;
            let note = format!("not {}'s kryphocron labeler: remove it there", ls.name);
            r.note = if r.note.is_empty() { note } else { format!("{}; {note}", r.note) };
        }
    }
    let check = match &service {
        Some(ls) => match crate::moderation::label_service::read_check_state(&state.pool, &ls.did).await {
            Ok(c) => Some(c),
            Err(e) => return super::internal_error(&state, &e),
        },
        None => None,
    };
    let sections = view::sections_at(Place::Page(PageId::Labels), &state.settings.networks());
    let mut settings = match view::settings_block(&state, &op, &sections, q.open.as_deref() == Some("advanced")).await {
        Ok(b) => b,
        Err(e) => return super::internal_error(&state, &e),
    };
    let verification = verification_words(&state).await;
    for section in settings.everyday.iter_mut().filter(|s| s.fields.iter().any(|f| f.key == "verification.trusted_verifiers")) {
        section.help = format!("{} {verification}", section.help);
    }
    let prism = format!("did:web:{}", state.public_hostname);
    let (kryphocron_services, services): (Vec<ServiceRow>, Vec<ServiceRow>) = match service_rows(&state).await {
        Ok(mut s) => {
            if let Some(ls) = &service
                && let Some(row) = s.iter_mut().find(|r| r.did == ls.did)
            {
                let mut lines = vec![match &check {
                    Some(Some(c)) => c.words(&ls.name, &prism),
                    _ => "Labels and takedowns are sent here. Not checked yet.".to_string(),
                }];
                if state.settings.running.moderation.kryphocron_services.is_empty() {
                    lines.push("No kryphocron moderation service is set up: Prism refuses label requests on kryphocron records.".to_string());
                }
                if let Some(line) = twin_line(&ls.name, twin.as_ref(), &state.settings.running.moderation.kryphocron_services) {
                    lines.push(line);
                }
                row.label_service = Some(lines);
            }
            s.into_iter().partition(|r| r.role == Role::Kryphocron)
        }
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
    name_rows(&mut rows, &offered_groups, profiles);
    name_rows(&mut service_rows_shown, &offered_groups, None);
    let mut rows: Vec<LabelRow> = service_rows_shown.into_iter().chain(rows).collect();
    if service.is_some() {
        for r in rows.iter_mut().filter(|r| r.source_kind == "own") {
            r.source = "This Prism".to_string();
        }
    }
    let val = val.unwrap_or_default();
    let filters = filter_choices(&offered_groups, &rows, val);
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
            filters,
            groups_offered: select(offered_groups, op.draft.as_ref().filter(|d| d.at.as_deref() == Some("label-add")).and_then(|d| d.value("val")).unwrap_or_default()),
            page,
            prev: (page > 0).then(|| page_link(&text, val, page - 1)),
            next: has_next.then(|| page_link(&text, val, page + 1)),
            settings,
            groups,
            takedowns,
            own_note: service.as_ref().map(|ls| {
                format!(
                    "Labels marked This Prism were applied by Prism, before {} was chosen or because the subject is outside its scope. They stay in force. To move one to the service, add it again (it goes to the service), then remove Prism's own.",
                    ls.name
                )
            }),
            waiting: waiting_rows,
            label_service: service.is_some(),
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
    /// Remove: the row's source, `own` or `service`.
    pub source: Option<String>,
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
    let service = label_service(&state);
    let groups = offered(state.health.profiles.as_ref(), service.as_ref().map(|s| s.srcs.as_slice()));
    let Some(val) = groups.iter().flat_map(|g| &g.choices).map(|c| c.val.as_str()).find(|v| *v == form.val.trim()).map(str::to_string) else {
        return refuse(&state, &headers, &op, &form, Some("val"), "Choose one of the labels on the page.");
    };
    let val = val.as_str();
    // The confirmation sends the stored form back; anything else is read.
    let subject = match stored_subject(&form.subject) {
        Some(s) => s,
        None => match read_subject(&state, &form.subject).await {
            Ok(s) => s,
            Err(problem) => return refuse(&state, &headers, &op, &form, Some("subject"), &problem),
        },
    };
    if service.is_some() && val == "!hide" && subject.uri.is_none() {
        return refuse(&state, &headers, &op, &form, Some("val"), "Prism hides posts, not accounts: take the account down, or hide its posts.");
    }
    if val == "!takedown" {
        let word = match typed_word(&state, &subject.did).await {
            Ok(w) => w,
            Err(e) => return super::internal_error(&state, &e),
        };
        let all = if subject.uri.is_none() { ", with all of its posts" } else { "" };
        let what = match &service {
            Some(ls) => format!(
                "Prism asks {} to take down {}. When the service's label arrives, Prism hides it everywhere it answers apps{all} and removes it from what it stores; lifting the takedown fetches it again.",
                ls.name,
                on_what(&subject)
            ),
            None => format!("Prism treats {} as if it did not exist, everywhere it answers apps{all}. Nothing is deleted; removing the label brings it back.", on_what(&subject)),
        };
        let page = Confirm {
            title: "Take down",
            what,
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
    let (Some(subject), Some(val)) = (stored_subject(&form.subject), Some(form.val.trim()).filter(|v| crate::moderation::profiles::valid_label_value(v))) else {
        return refuse(&state, &headers, &op, &form, None, "That label cannot be removed from here.");
    };
    let service = label_service(&state);
    let source = match (form.source.as_deref(), &service) {
        (Some("service"), Some(_)) => Some("service"),
        (_, Some(_)) => Some("own"),
        (_, None) => None,
    };
    let groups = offered(state.health.profiles.as_ref(), service.as_ref().map(|s| s.srcs.as_slice()));
    let name = match offered_name(&groups, val) {
        n if n == val => label_name(val).to_string(),
        n => n,
    };
    let word = match typed_word(&state, &subject.did).await {
        Ok(w) => w,
        Err(e) => return super::internal_error(&state, &e),
    };
    let page = Confirm {
        title: "Remove a label",
        what: match (&service, source) {
            (Some(ls), Some("service")) => format!("Prism asks {} to remove the label \"{name}\" from {}.", ls.name, on_what(&subject)),
            _ => format!("Prism deletes the label \"{name}\" from {}.", on_what(&subject)),
        },
        undo: "Apps see it without the label at once. Adding the label again puts it back.",
        action: "/admin/labels/remove",
        hidden: [hidden_field("subject", subject.key()), hidden_field("val", val)].into_iter().chain(source.map(|s| hidden_field("source", s))).collect(),
        typed: Some(word),
        button: "Remove label",
    }
    .page(&op, &back_to(&state, &headers, form.back.as_deref(), "/admin/labels"), form.at.as_deref());
    if let Some(response) = confirmed(page, form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::LabelRemove { subject: subject.key().to_string(), val: val.to_string(), source: source.map(str::to_string) }, ret(&state, &headers, &form)).await
}

#[derive(Debug, Default, Deserialize)]
pub struct CheckForm {
    #[serde(default)]
    pub csrf: String,
    /// The page the form was on, for the return.
    pub back: Option<String>,
    /// The form's section.
    pub at: Option<String>,
}

/// `POST /admin/labels/check`: check the label service now.
pub async fn check(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<CheckForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let ret = Return::new(&state, &headers, form.back.as_deref(), form.at.as_deref(), "/admin/labels");
    enqueue_back(&state, &op, &AdminCommand::LabelServiceCheck, ret).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptions_end_as_sentences() {
        assert_eq!(as_sentence("Content targeting a group".into()), "Content targeting a group.");
        assert_eq!(as_sentence(" Already one. ".into()), "Already one.");
        assert_eq!(as_sentence("Really?".into()), "Really?");
        assert_eq!(as_sentence("  ".into()), "");
    }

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
