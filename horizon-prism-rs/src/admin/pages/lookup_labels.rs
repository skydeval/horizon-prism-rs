//! Look up's labels: one card per labeler that has labels on the account
//! or post looked up, each label with what it is on, when it was applied
//! and how it stands now (in force, negated, expired, a signature that did
//! not verify, or removed here). Only this Prism's own labels can be
//! removed from here, and, with a label service set, the label service's
//! and the kryphocron sources' (Prism asks the service to remove them);
//! every other labeler's labels are that labeler's.
//!
//! Each source Prism holds is read from its own table under a 2-second
//! statement timeout; one that does not answer in time is named on the
//! page, and the rest is shown. The labelers of `[lookup] labelers` are
//! asked live, each with its own `queryLabels`, for the exact subjects
//! only; a subscribed labeler among them is one card, its live labels for
//! the subjects asked and its held ones for the rest.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};

use super::labels::{kind, label_name};
use super::when;
use crate::admin::AdminState;
use crate::net::{BodyCap, NetClient, RequestOptions};
use crate::refract::labels::{Label, Labelers, verify};
use crate::moderation::subscriber::Role;
use crate::refract::state::ABSENT;

/// The profile record's collection.
pub const PROFILE: &str = "app.bsky.actor.profile";

/// Posts of the account whose labels are read, newest first.
pub const NEWEST_POSTS: i64 = 50;

/// How long one held source may take.
const READ_TIMEOUT: &str = "2s";

/// What one Look up asks about: the account, its profile record, the
/// record looked up, and the newest posts Prism holds of the account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subjects {
    pub did: String,
    pub profile: String,
    pub record: Option<String>,
    pub posts: Vec<String>,
}

impl Subjects {
    /// The subjects of `did` and, when a post or record was looked up, of
    /// `record`.
    #[must_use]
    pub fn new(did: &str, record: Option<&str>) -> Self {
        Self { did: did.to_string(), profile: format!("at://{did}/{PROFILE}/self"), record: record.map(str::to_string), posts: Vec::new() }
    }

    /// The subjects a labeler is asked about live: the record, then the
    /// account and its profile.
    #[must_use]
    pub fn live(&self) -> Vec<String> {
        let mut out: Vec<String> = self.record.iter().cloned().collect();
        for s in [&self.did, &self.profile] {
            if !out.contains(s) {
                out.push(s.clone());
            }
        }
        out
    }

    /// The subjects read from what Prism holds: those asked live and the
    /// account's newest posts.
    #[must_use]
    pub fn held(&self) -> Vec<String> {
        let mut out = self.live();
        for p in &self.posts {
            if !out.contains(p) {
                out.push(p.clone());
            }
        }
        out
    }

    /// What a label on `uri` is on, in words.
    #[must_use]
    pub fn on(&self, uri: &str) -> String {
        if uri == self.did {
            "the account".to_string()
        } else if uri == self.profile {
            "its profile".to_string()
        } else if self.record.as_deref() == Some(uri) {
            format!("this {}", kind(uri))
        } else {
            format!("a {}", kind(uri))
        }
    }

    /// Whether `uri` is named by its address beside the words.
    #[must_use]
    pub fn named(&self, uri: &str) -> bool {
        uri != self.did && uri != self.profile && self.record.as_deref() != Some(uri)
    }
}

/// How a label stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    InForce,
    /// Held but not applied, for this reason.
    NotApplied(String),
    Negated(DateTime<Utc>),
    Expired(DateTime<Utc>),
    /// Its signature did not verify against the labeler's key.
    Unverified,
    /// It carries no signature.
    NotSigned,
    /// This Prism's own, removed by an operator.
    Removed { at: DateTime<Utc>, by: String },
}

impl State {
    /// The state in words.
    #[must_use]
    pub fn words(&self) -> String {
        match self {
            Self::InForce => "In force".to_string(),
            Self::NotApplied(reason) => format!("Not applied: {reason}"),
            Self::Negated(t) => format!("Negated {}", when(*t)),
            Self::Expired(t) => format!("Expired {}", when(*t)),
            Self::Unverified => "Signature did not verify".to_string(),
            Self::NotSigned => "Not signed".to_string(),
            Self::Removed { at, by } => format!("Removed here {} by {by}", when(*at)),
        }
    }

    #[must_use]
    pub fn in_force(&self) -> bool {
        matches!(self, Self::InForce)
    }

    /// The state of a held label: negated, else expired, else unverified,
    /// else in force.
    #[must_use]
    pub fn of(neg: bool, cts: Option<DateTime<Utc>>, exp: Option<DateTime<Utc>>, verified: bool, now: DateTime<Utc>) -> Self {
        if neg {
            Self::Negated(cts.unwrap_or(now))
        } else if let Some(e) = exp.filter(|e| *e <= now) {
            Self::Expired(e)
        } else if !verified {
            Self::Unverified
        } else {
            Self::InForce
        }
    }
}

/// One label as a labeler holds it, before it is shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub uri: String,
    pub val: String,
    /// The record version the label names; empty for none.
    pub cid: String,
    pub cts: Option<DateTime<Utc>>,
    pub state: State,
}

/// One row of a card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CardRow {
    /// What it is on, in words.
    pub on: String,
    /// The subject's address, shown beside the words for another post or
    /// record.
    pub uri: Option<String>,
    /// The subject as stored, for Remove.
    pub subject: String,
    pub name: String,
    pub val: String,
    pub applied: String,
    pub state: String,
    /// The record version, first 12 characters; empty for none.
    pub version: String,
    /// Whether it carries "Remove…".
    pub removable: bool,
}

/// What kind of labeler a card is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// This Prism.
    Prism,
    /// A labeler of `[lookup] labelers`, at this place in the list.
    Live(usize),
    /// A labeler full indexing subscribes to.
    Subscribed,
    /// A subscribed labeler also in `[lookup] labelers`.
    SubscribedLive(usize),
    /// A moderation service.
    Service {
        /// Its list; `None` when it is no longer configured.
        role: Option<Role>,
        /// It is the label service, which Prism sends its labels to.
        label_service: bool,
        /// Prism can ask for its labels' removal: the label service and the
        /// kryphocron sources, while a label service is set.
        removable: bool,
    },
    /// A community's labeler, read by Refract.
    Community(String),
}

impl Source {
    /// The card's kind in words.
    #[must_use]
    pub fn words(&self) -> String {
        match self {
            Self::Prism => "This Prism: applied here and shown on Prism's views; !takedown and !hide are enforced.".to_string(),
            Self::Live(_) => "Asked just now: these labels are shown here only; Prism applies none of them.".to_string(),
            Self::Subscribed => "Subscribed labeler (full indexing): its labels are on Prism's views for apps that ask for it.".to_string(),
            Self::SubscribedLive(_) => {
                "Subscribed labeler (full indexing), asked just now: its labels are on Prism's views for apps that ask for it; those on this account, its profile and the post looked up are as it answered just now.".to_string()
            }
            Self::Service { role: None, .. } => "Moderation service, no longer configured: its labels are not applied.".to_string(),
            Self::Service { role: Some(Role::Public), label_service: true, .. } => {
                "Moderation service (public list): Prism sends its labels here; its labels are on Prism's views.".to_string()
            }
            Self::Service { role: Some(Role::Public), .. } => "Moderation service (public list): its labels are on Prism's views for apps that ask for it.".to_string(),
            Self::Service { role: Some(Role::Kryphocron), .. } => {
                "Moderation service (kryphocron list): its labels are on the kryphocron posts' own views, for readers allowed to read them.".to_string()
            }
            Self::Community(c) => format!("Community labeler ({c}), read by Refract."),
        }
    }

    /// Where its card goes: this Prism, moderation services, labelers
    /// asked live, subscribed labelers, community labelers.
    fn rank(&self) -> (u8, usize) {
        match self {
            Self::Prism => (0, 0),
            Self::Service { .. } => (1, 0),
            Self::Live(i) | Self::SubscribedLive(i) => (2, *i),
            Self::Subscribed => (3, 0),
            Self::Community(_) => (4, 0),
        }
    }
}

/// One labeler's card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Card {
    pub name: String,
    pub did: String,
    pub source: Source,
    pub kind: String,
    pub rows: Vec<CardRow>,
    /// Shown when it has no rows.
    pub empty: String,
    /// Why some of its labels are not shown.
    pub problem: Option<String>,
    /// Whether its rows carry Remove (a column of its own).
    pub removable: bool,
    /// The labels it was made from.
    pub held: Vec<Held>,
    /// The Remove form's `source`, `own` or `service`, while a label
    /// service is set; empty otherwise.
    pub form_source: &'static str,
}

impl Card {
    /// A card for `did` of `source`, its rows from `held`: one per
    /// `(uri, val)`, the newest by `cts`, newest first.
    #[must_use]
    pub fn of(name: String, did: &str, source: Source, subjects: &Subjects, held: Vec<Held>) -> Self {
        // This Prism's labels in force; a service's not negated, as the
        // Labels page lists them.
        let (removable, in_force_only) = match source {
            Source::Prism => (true, true),
            Source::Service { removable, .. } => (removable, false),
            _ => (false, false),
        };
        let held = newest(held);
        let rows = held
            .clone()
            .into_iter()
            .map(|h| CardRow {
                on: subjects.on(&h.uri),
                uri: subjects.named(&h.uri).then(|| h.uri.clone()),
                removable: removable && if in_force_only { h.state.in_force() } else { !matches!(h.state, State::Negated(_)) },
                name: if h.val == "!suspend" { "Suspend".to_string() } else { label_name(&h.val).to_string() },
                applied: h.cts.map_or_else(|| "—".to_string(), when),
                state: h.state.words(),
                version: h.cid.chars().take(12).collect(),
                subject: h.uri,
                val: h.val,
            })
            .collect();
        Self { name, did: did.to_string(), kind: source.words(), source, rows, empty: "No labels on this account or its profile.".to_string(), problem: None, removable, held, form_source: "" }
    }
}

/// One row per `(uri, val)`, the newest by `cts`, newest first.
#[must_use]
pub fn newest(held: Vec<Held>) -> Vec<Held> {
    let mut by: HashMap<(String, String), Held> = HashMap::new();
    for h in held {
        let key = (h.uri.clone(), h.val.clone());
        match by.get(&key) {
            Some(old) if old.cts >= h.cts => {}
            _ => {
                by.insert(key, h);
            }
        }
    }
    let mut out: Vec<Held> = by.into_values().collect();
    out.sort_by(|a, b| b.cts.cmp(&a.cts).then_with(|| a.uri.cmp(&b.uri)).then_with(|| a.val.cmp(&b.val)));
    out
}

/// The cards in their order: this Prism, moderation services, labelers
/// asked live, other subscribed labelers, community labelers; within a
/// kind, by DID.
#[must_use]
pub fn ordered(mut cards: Vec<Card>) -> Vec<Card> {
    cards.sort_by(|a, b| a.source.rank().cmp(&b.source.rank()).then_with(|| a.did.cmp(&b.did)));
    cards
}

/// The labels of one Look up: the cards, and the sources that could not
/// be read in time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Labels {
    pub cards: Vec<Card>,
    pub problems: Vec<String>,
}

/// Whether a read was cut off by its statement timeout.
fn timed_out(e: &sqlx::Error) -> bool {
    e.as_database_error().and_then(|d| d.code()).as_deref() == Some("57014")
}

/// `rows`, or `None` when the read ran out of time; any other failure is
/// an error.
fn in_time<T>(rows: Result<T, sqlx::Error>, source: &str) -> Result<Option<T>, sqlx::Error> {
    match rows {
        Ok(r) => Ok(Some(r)),
        Err(e) if timed_out(&e) => {
            tracing::warn!(event = "admin_lookup_labels_slow", source, "a look-up's labels did not finish in time");
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

type OwnTuple = (String, String, DateTime<Utc>);
type RemovedTuple = (String, String, DateTime<Utc>, Option<String>);
type FullTuple = (String, String, String, String, bool, DateTime<Utc>, Option<DateTime<Utc>>, bool);
type CommunityTuple = (String, String, String, Option<DateTime<Utc>>, Option<DateTime<Utc>>, bool);

/// The newest posts Prism holds of `did`.
///
/// # Errors
///
/// Database errors other than the read's timeout.
pub async fn newest_posts(state: &AdminState, did: &str) -> Result<Option<Vec<String>>, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL statement_timeout = '{READ_TIMEOUT}'")).execute(&mut *tx).await?;
    let rows = sqlx::query_scalar(
        "SELECT at_uri(p.author, 1::smallint, p.rkey) FROM posts p WHERE p.author = (SELECT id FROM dids WHERE did = $1) \
         ORDER BY p.created_at DESC, p.rkey DESC LIMIT $2",
    )
    .bind(did)
    .bind(NEWEST_POSTS)
    .fetch_all(&mut *tx)
    .await;
    let rows = in_time(rows, "posts")?;
    tx.commit().await?;
    Ok(rows)
}

/// This Prism's own labels on the account and every record of it, the 50
/// newest, and the ones removed here in the last 30 days and not added
/// again.
async fn own(state: &AdminState, did: &str) -> Result<Option<Vec<Held>>, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL statement_timeout = '{READ_TIMEOUT}'")).execute(&mut *tx).await?;
    let rows: Result<Vec<OwnTuple>, _> = sqlx::query_as(
        "SELECT subject, val, created_at FROM labels WHERE subject = $1 OR left(subject, length($1) + 6) = 'at://' || $1 || '/' \
         ORDER BY created_at DESC, id DESC LIMIT 50",
    )
    .bind(did)
    .fetch_all(&mut *tx)
    .await;
    let Some(rows) = in_time(rows, "own")? else {
        return Ok(None);
    };
    let removed: Result<Vec<RemovedTuple>, _> = sqlx::query_as(
        "SELECT c.args->>'subject', c.args->>'val', c.finished_at, coalesce(a.handle, c.requested_by) FROM admin_commands c \
         LEFT JOIN dids d ON d.did = c.requested_by LEFT JOIN actors a ON a.id = d.id \
         WHERE c.command = 'label remove' AND c.state = 'done' AND c.finished_at > now() - interval '30 days' \
           AND (c.args->>'subject' = $1 OR left(c.args->>'subject', length($1) + 6) = 'at://' || $1 || '/') \
         ORDER BY c.finished_at DESC LIMIT 50",
    )
    .bind(did)
    .fetch_all(&mut *tx)
    .await;
    let Some(removed) = in_time(removed, "own")? else {
        return Ok(None);
    };
    tx.commit().await?;
    let mut out: Vec<Held> = rows.into_iter().map(|(uri, val, at)| Held { uri, val, cid: String::new(), cts: Some(at), state: State::InForce }).collect();
    for (uri, val, at, by) in removed {
        if out.iter().any(|h| h.uri == uri && h.val == val) {
            continue;
        }
        let by = by.unwrap_or_else(|| "the command line".to_string());
        out.push(Held { uri, val, cid: String::new(), cts: Some(at), state: State::Removed { at, by } });
    }
    Ok(Some(out))
}

/// The subscribed labelers' labels full indexing holds on `uris`, by
/// labeler, negations kept.
async fn subscribed(state: &AdminState, uris: &[String]) -> Result<Option<Vec<(String, Held)>>, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL statement_timeout = '{READ_TIMEOUT}'")).execute(&mut *tx).await?;
    let rows: Result<Vec<FullTuple>, _> =
        sqlx::query_as("SELECT src, uri, cid, val, neg, cts, exp, verified FROM full_labels WHERE uri = ANY($1)").bind(uris).fetch_all(&mut *tx).await;
    let Some(rows) = in_time(rows, "subscribed")? else {
        return Ok(None);
    };
    tx.commit().await?;
    let now = Utc::now();
    Ok(Some(
        rows.into_iter()
            .map(|(src, uri, cid, val, neg, cts, exp, verified)| (src, Held { uri, val, cid, cts: Some(cts), state: State::of(neg, Some(cts), exp, verified, now) }))
            .collect(),
    ))
}

/// `rows` grouped by labeler, in the order first seen.
fn by_labeler(rows: Vec<(String, Held)>) -> Vec<(String, Vec<Held>)> {
    let mut by: Vec<(String, Vec<Held>)> = Vec::new();
    for (labeler, h) in rows {
        match by.iter_mut().find(|(l, _)| *l == labeler) {
            Some((_, v)) => v.push(h),
            None => by.push((labeler, vec![h])),
        }
    }
    by
}

/// The community labelers' labels Refract keeps of `did`, by labeler; the
/// synthetic omission rows are not labels and never shown.
async fn community(state: &AdminState, did: &str) -> Result<Option<Vec<(String, Held)>>, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL statement_timeout = '{READ_TIMEOUT}'")).execute(&mut *tx).await?;
    let rows: Result<Vec<CommunityTuple>, _> =
        sqlx::query_as("SELECT labeler_did, subject, val, cts, exp, verified FROM refract_labels WHERE did = $1 AND val <> $2")
            .bind(did)
            .bind(ABSENT)
            .fetch_all(&mut *tx)
            .await;
    let Some(rows) = in_time(rows, "community")? else {
        return Ok(None);
    };
    tx.commit().await?;
    let now = Utc::now();
    Ok(Some(
        rows.into_iter()
            .map(|(labeler, uri, val, cts, exp, verified)| (labeler, Held { uri, val, cid: String::new(), cts, state: State::of(false, cts, exp, verified, now) }))
            .collect(),
    ))
}

/// The moderation services' labels on `did` and its records, negations
/// kept, the newest per service, subject and value, the 50 newest; each
/// with its service and that service's list (`None` when no longer
/// configured).
async fn services(state: &AdminState, did: &str) -> Result<Option<Vec<(String, Option<Role>, Held)>>, sqlx::Error> {
    let mut tx = state.pool.begin().await?;
    sqlx::query(&format!("SET LOCAL statement_timeout = '{READ_TIMEOUT}'")).execute(&mut *tx).await?;
    let rows = crate::moderation::sources::labels_shown(&mut tx, did, 50).await;
    let Some(rows) = in_time(rows, "services")? else {
        return Ok(None);
    };
    tx.commit().await?;
    let now = Utc::now();
    Ok(Some(rows.into_iter().map(|l| (l.src.clone(), l.role, service_held(l, now))).collect()))
}

/// A service's label with its state: negated, else why it does not apply
/// (as the Labels page and the gate read it), else in force.
fn service_held(l: crate::moderation::sources::ShownLabel, now: DateTime<Utc>) -> Held {
    let state = if l.neg {
        State::Negated(l.cts)
    } else if l.role.is_none() {
        State::NotApplied("the service is no longer configured".to_string())
    } else if !l.verified {
        State::Unverified
    } else if let Some(e) = l.exp.filter(|e| *e <= now) {
        State::Expired(e)
    } else if !l.takes {
        State::NotApplied("not a subject this service's list takes".to_string())
    } else if !l.in_force {
        State::NotApplied("not a label Prism enforces".to_string())
    } else {
        State::InForce
    };
    Held { uri: l.subject, val: l.val, cid: l.cid, cts: Some(l.cts), state }
}

/// How a moderation service is named: its kept profile's name, else as
/// any labeler is.
async fn service_name(state: &AdminState, did: &str) -> Result<String, sqlx::Error> {
    if let Some(name) = state.health.profiles.as_ref().and_then(|p| p.get(did)).and_then(|k| k.display_name().map(str::to_string)) {
        return Ok(name);
    }
    name_of(state, did).await
}

/// How a labeler is named: its stored display name, else its stored
/// handle, else the handle its document claims, else its DID.
///
/// # Errors
///
/// Database errors.
pub async fn name_of(state: &AdminState, did: &str) -> Result<String, sqlx::Error> {
    let stored: Option<(Option<String>, Option<String>)> =
        sqlx::query_as("SELECT display_name, handle FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)").bind(did).fetch_optional(&state.pool).await?;
    if let Some((name, handle)) = stored {
        if let Some(n) = name.filter(|n| !n.trim().is_empty()) {
            return Ok(n);
        }
        if let Some(h) = handle.filter(|h| !h.is_empty()) {
            return Ok(h);
        }
    }
    let claimed = tokio::time::timeout(std::time::Duration::from_secs(2), state.identity.resolve_fresh(did)).await.ok().and_then(Result::ok).and_then(|d| d.claimed_handle);
    Ok(claimed.map_or_else(|| did.to_string(), |h| format!("{h} (as its document says)")))
}

/// Every card of `subjects` from what Prism holds. `community` is the
/// community Refract keeps the account for.
///
/// # Errors
///
/// Database errors other than a source's timeout.
pub async fn held(state: &AdminState, subjects: &Subjects, community_name: Option<&str>) -> Result<Labels, sqlx::Error> {
    let mut out = Labels::default();
    match own(state, &subjects.did).await? {
        Some(rows) if !rows.is_empty() => {
            let did = format!("did:web:{}", state.public_hostname);
            out.cards.push(Card::of("This Prism".to_string(), &did, Source::Prism, subjects, rows));
        }
        Some(_) => {}
        None => out.problems.push("Prism's own labels could not be read in time.".to_string()),
    }
    let service = super::labels::label_service(state);
    if service.is_some()
        && let Some(prism) = out.cards.iter_mut().find(|c| c.source == Source::Prism)
    {
        prism.form_source = "own";
    }
    match services(state, &subjects.did).await? {
        Some(rows) => {
            let mut by: Vec<(String, Option<Role>, Vec<Held>)> = Vec::new();
            for (src, role, h) in rows {
                match by.iter_mut().find(|(s, _, _)| *s == src) {
                    Some((_, _, v)) => v.push(h),
                    None => by.push((src, role, vec![h])),
                }
            }
            let replaying: Vec<String> = state.health.moderation.as_ref().map(|m| m.all().into_iter().filter(|s| s.replaying).map(|s| s.did).collect()).unwrap_or_default();
            // The kryphocron labeler the label service names, once its
            // Reveal list is read: only that one's labels are removable
            // through it, as on the Labels page.
            let twin: Option<Option<String>> = match (&service, state.health.aster_holders.as_ref().and_then(crate::aster::holders::RevealHolders::copy)) {
                (Some(ls), Some(c)) if c.service == ls.did && c.read() => Some(c.twin),
                _ => None,
            };
            for (src, role, rows) in by {
                let label_service = service.as_ref().is_some_and(|ls| ls.did == src);
                let not_twin = role == Some(Role::Kryphocron) && twin.as_ref().is_some_and(|tw| tw.as_deref() != Some(src.as_str()));
                let removable = role.is_some() && !not_twin && service.as_ref().is_some_and(|ls| ls.srcs.contains(&src));
                let mut card = Card::of(service_name(state, &src).await?, &src, Source::Service { role, label_service, removable }, subjects, rows);
                if removable {
                    card.form_source = "service";
                }
                let mut problems = Vec::new();
                if replaying.contains(&src) {
                    problems.push("Prism is still reading this service's history; some of its labels may not be here yet.".to_string());
                }
                if let (true, Some(ls)) = (not_twin, &service) {
                    problems.push(format!("Not {}'s kryphocron labeler: remove its labels there.", ls.name));
                }
                if !problems.is_empty() {
                    card.problem = Some(problems.join(" "));
                }
                out.cards.push(card);
            }
        }
        None => out.problems.push("Prism's moderation services' labels could not be read in time.".to_string()),
    }
    match subscribed(state, &subjects.held()).await? {
        Some(rows) => {
            for (labeler, rows) in by_labeler(rows) {
                out.cards.push(Card::of(name_of(state, &labeler).await?, &labeler, Source::Subscribed, subjects, rows));
            }
        }
        None => out.problems.push("Prism's subscribed labelers' labels could not be read in time.".to_string()),
    }
    match community(state, &subjects.did).await? {
        Some(rows) => {
            let name = community_name.unwrap_or("a community").to_string();
            for (labeler, rows) in by_labeler(rows) {
                out.cards.push(Card::of(name_of(state, &labeler).await?, &labeler, Source::Community(name.clone()), subjects, rows));
            }
        }
        None => out.problems.push("Prism's community labels could not be read in time.".to_string()),
    }
    out.cards = ordered(out.cards);
    Ok(out)
}


/// `lookup_label_reads_total{src, outcome}`: `answered`, `cached`,
/// `failed`, `no_endpoint`.
pub const METRIC_READS: &str = "lookup_label_reads_total";

/// Labels one live read asks for, in one page.
const LIVE_LIMIT: u32 = 250;
/// One live read's timeout.
const LIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);
/// How long a live answer is reused.
const LIVE_TTL: std::time::Duration = std::time::Duration::from_secs(60);
/// Live answers kept at most.
const LIVE_ENTRIES: u64 = 1000;

/// What a labeler asked live answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    /// Its labels on the subjects asked, each with its state.
    Labels(Vec<Held>),
    /// Its DID document names no labeler address.
    NoEndpoint,
    /// It did not answer, with the reason.
    Failed(String),
}

/// The labelers Look up asks live: each one's own `queryLabels`, for the
/// exact subjects only, signatures checked, answers kept 60 seconds.
#[derive(Clone)]
pub struct LiveLabels {
    net: NetClient,
    labelers: Labelers,
    cache: moka::future::Cache<(String, Vec<String>), Arc<Vec<Held>>>,
}

impl LiveLabels {
    /// Reads through `net` (no `Authorization`), the labelers' documents
    /// through `labelers`.
    #[must_use]
    pub fn new(net: NetClient, labelers: Labelers) -> Self {
        let cache = moka::future::Cache::builder().max_capacity(LIVE_ENTRIES).time_to_live(LIVE_TTL).build();
        Self { net, labelers, cache }
    }

    /// `labeler`'s labels on `subjects`, from the cache when it was asked
    /// in the last 60 seconds. A failure is not kept.
    pub async fn ask(&self, labeler: &str, subjects: &[String]) -> Answer {
        let key = (labeler.to_string(), subjects.to_vec());
        if let Some(hit) = self.cache.get(&key).await {
            metrics::counter!(METRIC_READS, "src" => labeler.to_string(), "outcome" => "cached").increment(1);
            return Answer::Labels(hit.as_ref().clone());
        }
        let answer = self.read(labeler, subjects).await;
        let outcome = match &answer {
            Answer::Labels(held) => {
                self.cache.insert(key, Arc::new(held.clone())).await;
                "answered"
            }
            Answer::NoEndpoint => "no_endpoint",
            Answer::Failed(error) => {
                tracing::warn!(event = "lookup_label_read_failed", labeler, %error, "a labeler Look up asks did not answer");
                "failed"
            }
        };
        metrics::counter!(METRIC_READS, "src" => labeler.to_string(), "outcome" => outcome).increment(1);
        answer
    }

    async fn read(&self, labeler: &str, subjects: &[String]) -> Answer {
        let Some(doc) = self.labelers.doc(labeler, false).await else {
            return Answer::Failed("its DID document could not be read".to_string());
        };
        let Some(endpoint) = doc.endpoint.clone() else {
            return Answer::NoEndpoint;
        };
        let Ok(mut url) = url::Url::parse(&format!("{}/xrpc/com.atproto.label.queryLabels", endpoint.trim_end_matches('/'))) else {
            return Answer::Failed("its labeler address is not a URL".to_string());
        };
        {
            let mut q = url.query_pairs_mut();
            for s in subjects {
                q.append_pair("uriPatterns", s);
            }
            q.append_pair("sources", labeler);
            q.append_pair("limit", &LIVE_LIMIT.to_string());
        }
        let response = match self.net.get(url.as_str(), &RequestOptions::new(BodyCap::APPVIEW).timeout(LIVE_TIMEOUT)).await {
            Ok(r) => r,
            Err(e) => return Answer::Failed(e.to_string()),
        };
        if !response.status.is_success() {
            return Answer::Failed(format!("status {}", response.status.as_u16()));
        }
        let Ok(body) = serde_json::from_slice::<serde_json::Value>(&response.body) else {
            return Answer::Failed("its answer is not JSON".to_string());
        };
        let received: Vec<Label> = body
            .get("labels")
            .and_then(serde_json::Value::as_array)
            .map(|ls| ls.iter().filter_map(Label::parse).filter(|l| l.src == labeler && subjects.contains(&l.uri)).collect())
            .unwrap_or_default();
        let mut key = doc.key;
        let mut refreshed = false;
        let now = Utc::now();
        let mut out = Vec::new();
        for l in received {
            let state = State::of(l.neg, l.cts, l.exp, true, now);
            let state = if !state.in_force() {
                state
            } else if !l.signed() {
                State::NotSigned
            } else {
                let mut ok = key.as_deref().is_some_and(|k| verify(&l, k));
                if !ok && !refreshed {
                    refreshed = true;
                    key = self.labelers.doc(labeler, true).await.and_then(|d| d.key);
                    ok = key.as_deref().is_some_and(|k| verify(&l, k));
                }
                if ok { State::InForce } else { State::Unverified }
            };
            let cid = l.raw.get("cid").and_then(serde_json::Value::as_str).unwrap_or_default().to_string();
            out.push(Held { uri: l.uri, val: l.val, cid, cts: l.cts, state });
        }
        Answer::Labels(out)
    }
}

/// The cards with every labeler of `labelers` asked live through `live`:
/// one card each, always; a subscribed labeler's card becomes one card
/// with its live labels for the subjects asked and its held ones for the
/// rest.
///
/// # Errors
///
/// Database errors.
pub async fn with_live(state: &AdminState, live: &LiveLabels, subjects: &Subjects, labels: Labels, labelers: &[String]) -> Result<Labels, sqlx::Error> {
    let asked = subjects.live();
    let answers = futures::future::join_all(labelers.iter().map(|did| live.ask(did, &asked))).await;
    let Labels { mut cards, problems } = labels;
    for (i, (did, answer)) in labelers.iter().zip(answers).enumerate() {
        let name = name_of(state, did).await?;
        let subscribed = cards.iter().position(|c| c.source == Source::Subscribed && &c.did == did);
        let source = if subscribed.is_some() { Source::SubscribedLive(i) } else { Source::Live(i) };
        let held: Vec<Held> = subscribed.map(|at| cards.remove(at).held.into_iter().filter(|h| !asked.contains(&h.uri)).collect()).unwrap_or_default();
        let (rows, problem) = match answer {
            Answer::Labels(rows) => (rows, None),
            Answer::NoEndpoint => (Vec::new(), Some(format!("{name}'s DID document names no labeler address, so Prism cannot ask it."))),
            Answer::Failed(error) => (Vec::new(), Some(format!("{name} did not answer ({error}): its labels are not shown."))),
        };
        let mut all = held;
        all.extend(rows);
        let mut card = Card::of(name, did, source, subjects, all);
        card.problem = problem;
        cards.push(card);
    }
    Ok(Labels { cards: ordered(cards), problems })
}

#[cfg(test)]
mod tests {
    use super::*;

    const DID: &str = "did:plc:example000000000000000a";

    fn at(s: &str) -> Option<DateTime<Utc>> {
        Some(DateTime::parse_from_rfc3339(s).expect("time").with_timezone(&Utc))
    }

    #[test]
    fn an_account_asks_its_did_and_profile_and_a_post_asks_the_post_first() {
        let account = Subjects::new(DID, None);
        assert_eq!(account.live(), [DID.to_string(), format!("at://{DID}/app.bsky.actor.profile/self")]);
        let post = format!("at://{DID}/app.bsky.feed.post/3kpost");
        let mut looked = Subjects::new(DID, Some(&post));
        assert_eq!(looked.live(), [post.clone(), DID.to_string(), format!("at://{DID}/app.bsky.actor.profile/self")]);
        let other = format!("at://{DID}/app.bsky.feed.post/3kother");
        looked.posts = vec![post.clone(), other.clone()];
        assert_eq!(looked.held().len(), 4, "the looked-up post is not read twice");
        assert_eq!(looked.on(DID), "the account");
        assert_eq!(looked.on(&format!("at://{DID}/app.bsky.actor.profile/self")), "its profile");
        assert_eq!(looked.on(&post), "this post");
        assert_eq!(looked.on(&other), "a post");
        assert_eq!(looked.on(&format!("at://{DID}/app.bsky.graph.list/3kl")), "a record");
        assert!(looked.named(&other) && !looked.named(&post) && !looked.named(DID));
    }

    #[test]
    fn states_read_negation_then_expiry_then_signature() {
        let now = at("2026-11-13T12:00:00Z").expect("now");
        let before = at("2026-11-12T12:00:00Z");
        let after = at("2026-11-14T12:00:00Z");
        assert_eq!(State::of(true, before, before, false, now), State::Negated(before.expect("t")));
        assert_eq!(State::of(false, before, before, false, now), State::Expired(before.expect("t")));
        assert_eq!(State::of(false, before, after, false, now), State::Unverified);
        assert_eq!(State::of(false, before, after, true, now), State::InForce);
        assert_eq!(State::Removed { at: now, by: "alice.example.com".into() }.words(), "Removed here 2026-11-13 12:00 UTC by alice.example.com");
        assert_eq!(State::NotSigned.words(), "Not signed");
        assert_eq!(State::NotApplied("not enforced".into()).words(), "Not applied: not enforced");
    }

    #[test]
    fn one_row_per_subject_and_value_the_newest_first() {
        let h = |uri: &str, val: &str, cts: &str, state: State| Held { uri: uri.into(), val: val.into(), cid: String::new(), cts: at(cts), state };
        let rows = newest(vec![
            h(DID, "porn", "2026-11-01T00:00:00Z", State::InForce),
            h(DID, "porn", "2026-11-02T00:00:00Z", State::Negated(at("2026-11-02T00:00:00Z").expect("t"))),
            h(DID, "nudity", "2026-11-03T00:00:00Z", State::InForce),
        ]);
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].val.as_str(), rows[1].val.as_str()), ("nudity", "porn"));
        assert!(matches!(rows[1].state, State::Negated(_)));
        let card = Card::of("This Prism".into(), "did:web:prism.example.com", Source::Prism, &Subjects::new(DID, None), rows);
        assert!(card.removable && card.rows[0].removable && !card.rows[1].removable, "only a label in force is removable");
        let community = Card::of("L".into(), "did:plc:labeler", Source::Community("community-a".into()), &Subjects::new(DID, None), vec![h(DID, "!hide", "2026-11-01T00:00:00Z", State::InForce)]);
        assert!(!community.removable && !community.rows[0].removable);
        let cards = ordered(vec![community, card]);
        assert_eq!(cards[0].source, Source::Prism);
    }

    #[test]
    fn a_services_label_reads_negation_then_why_it_does_not_apply() {
        use crate::moderation::sources::ShownLabel;

        let now = at("2026-11-13T12:00:00Z").expect("now");
        let cts = at("2026-11-12T12:00:00Z").expect("cts");
        let label = ShownLabel {
            src: "did:web:labels.example".into(),
            role: Some(Role::Public),
            subject: DID.into(),
            cid: "bafyreiexampleversion".into(),
            val: "!takedown".into(),
            cts,
            neg: false,
            exp: None,
            verified: true,
            takes: true,
            in_force: true,
        };
        let state = |l: &ShownLabel| service_held(l.clone(), now).state;
        assert_eq!(state(&label), State::InForce);
        assert_eq!(service_held(label.clone(), now).cid, "bafyreiexampleversion");
        assert_eq!(state(&ShownLabel { neg: true, verified: false, ..label.clone() }), State::Negated(cts));
        assert_eq!(state(&ShownLabel { role: None, ..label.clone() }), State::NotApplied("the service is no longer configured".into()));
        assert_eq!(state(&ShownLabel { verified: false, ..label.clone() }), State::Unverified);
        assert_eq!(state(&ShownLabel { exp: Some(cts), ..label.clone() }), State::Expired(cts));
        assert_eq!(state(&ShownLabel { takes: false, ..label.clone() }), State::NotApplied("not a subject this service's list takes".into()));
        assert_eq!(state(&ShownLabel { in_force: false, ..label.clone() }), State::NotApplied("not a label Prism enforces".into()));
    }

    #[test]
    fn a_services_standing_labels_are_removable_only_where_prism_sends() {
        let h = |val: &str, state: State| Held { uri: DID.into(), val: val.into(), cid: String::new(), cts: at("2026-11-01T00:00:00Z"), state };
        let rows = || vec![h("porn", State::NotApplied("not a label Prism enforces".into())), h("spam", State::Negated(at("2026-11-01T00:00:00Z").expect("t")))];
        let subjects = Subjects::new(DID, None);
        let sends = Card::of("S".into(), "did:web:labels.example", Source::Service { role: Some(Role::Public), label_service: true, removable: true }, &subjects, rows());
        assert!(sends.removable && sends.kind.contains("Prism sends its labels here"));
        assert_eq!(sends.rows.iter().map(|r| (r.val.as_str(), r.removable)).collect::<Vec<_>>(), [("porn", true), ("spam", false)]);
        let other = Card::of("O".into(), "did:web:other.example", Source::Service { role: Some(Role::Public), label_service: false, removable: false }, &subjects, rows());
        assert!(!other.removable && other.rows.iter().all(|r| !r.removable) && other.kind.contains("for apps that ask for it"));
        let gone = Source::Service { role: None, label_service: false, removable: false };
        assert!(gone.words().contains("no longer configured"));
        let cards = ordered(vec![other, Card::of("P".into(), "did:web:prism.example.com", Source::Prism, &subjects, Vec::new())]);
        assert_eq!(cards[0].source, Source::Prism, "this Prism before the services");
    }
}
