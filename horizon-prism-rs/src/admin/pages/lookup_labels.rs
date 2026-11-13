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
//! page, and the rest is shown.

use std::collections::HashMap;

use chrono::{DateTime, Utc};

use super::labels::{kind, label_name};
use super::when;
use crate::admin::AdminState;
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
    fn rank(&self) -> u8 {
        match self {
            Self::Prism => 0,
            Self::Service { .. } => 1,
            Self::Community(_) => 4,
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
            Source::Community(_) => (false, false),
        };
        let rows = newest(held)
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
        Self { name, did: did.to_string(), kind: source.words(), source, rows, empty: "No labels on this account or its profile.".to_string(), problem: None, removable, form_source: "" }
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
            for (src, role, rows) in by {
                let label_service = service.as_ref().is_some_and(|ls| ls.did == src);
                let removable = role.is_some() && service.as_ref().is_some_and(|ls| ls.srcs.contains(&src));
                let mut card = Card::of(service_name(state, &src).await?, &src, Source::Service { role, label_service, removable }, subjects, rows);
                if removable {
                    card.form_source = "service";
                }
                if replaying.contains(&src) {
                    card.problem = Some("Prism is still reading this service's history; some of its labels may not be here yet.".to_string());
                }
                out.cards.push(card);
            }
        }
        None => out.problems.push("Prism's moderation services' labels could not be read in time.".to_string()),
    }
    match community(state, &subjects.did).await? {
        Some(rows) => {
            let mut by: Vec<(String, Vec<Held>)> = Vec::new();
            for (labeler, h) in rows {
                match by.iter_mut().find(|(l, _)| *l == labeler) {
                    Some((_, v)) => v.push(h),
                    None => by.push((labeler, vec![h])),
                }
            }
            let name = community_name.unwrap_or("a community").to_string();
            for (labeler, rows) in by {
                out.cards.push(Card::of(name_of(state, &labeler).await?, &labeler, Source::Community(name.clone()), subjects, rows));
            }
        }
        None => out.problems.push("Prism's community labels could not be read in time.".to_string()),
    }
    out.cards = ordered(out.cards);
    Ok(out)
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
