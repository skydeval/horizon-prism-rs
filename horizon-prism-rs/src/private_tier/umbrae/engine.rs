//! The sync engine (design §7): one sync of a space, the changes applied
//! in one transaction, the derived state, the worker and its timers, and
//! retention (§17).
//!
//! - A sync takes the space's sealed credential; without a live one the
//!   space is due for a delegation and is not synced.
//! - `held` answers from every stored row, whatever it checked as, so op
//!   logs reconcile.
//! - The apply holds the space's advisory lock, which a takedown's
//!   withhold and restore also take, and reads the standing takedowns and
//!   the deleted accounts inside it.
//! - `Replaced` is applied as a diff: an unchanged CID keeps its
//!   `stored_at` and `cid_at`, everything else is rewritten through the
//!   takedown and deleted-account checks.
//! - A repo holding `withheld` rows its takedowns no longer refuse is left
//!   out of the cursor written, so the next sync fetches it in full.
//! - A repo in neither the returned cursor nor a failed change is an
//!   orphan: its rows are deleted.
//! - Umbrae v0.9.0: a repo the host refuses with `RecordsTakendown` keeps
//!   only the rows `listRecords` still lists, its cursor kept, and its
//!   space is synced in full daily until a full sync has none. A repo whose
//!   host changed is fetched whole; the authority's move clears the
//!   credential and makes the next sync full. `SpaceNotFound` after a move
//!   leaves the copy unserved, dropped after 72 hours (`missing_space`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use sqlx::{PgConnection, Row};
use umbrae::SpaceState;
use umbrae_core::Cid;
use umbrae_core::drisl::{self, Value as D};
use umbrae_core::policy::{MEMBER_RECORD, POLICY_RECORD};
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::{LabelerRecord, Record};
use umbrae_sync::{Checked, Credential, RepoChange, SpaceCursor, SyncError, SyncedRecord};

use super::{Held, Job, Kind, Umbrae, metric, seal, unix_now};

/// The one-time v0.4.0 re-sync's `worker_state` key.
pub(crate) const V040_RESYNC_KEY: &str = "umbrae_v040_resync";
/// The one-time v0.4.1 only-me re-sync's `worker_state` key.
pub(crate) const V041_RESYNC_KEY: &str = "umbrae_v041_resync";
/// The one-time v0.4.2 re-sync's `worker_state` key.
pub(crate) const V042_RESYNC_KEY: &str = "umbrae_v042_resync";
/// The one-time v0.7.0 re-sync's `worker_state` key (umbrae-communities §6).
pub(crate) const V070_RESYNC_KEY: &str = "umbrae_v070_resync";
/// The one-time v0.7.3 profile-space re-sync's `worker_state` key.
pub(crate) const V073_RESYNC_KEY: &str = "umbrae_v073_resync";
/// The one-time v0.10.6 re-sync's `worker_state` key.
pub(crate) const V0106_RESYNC_KEY: &str = "umbrae_v0106_resync";
/// A space synced with no notification at least this often.
pub(crate) const TIMER: Duration = Duration::from_secs(600);
/// The worker's backoff after a failed sync: 30 s doubling to 10 min.
const BACKOFF_MIN: Duration = Duration::from_secs(30);
const BACKOFF_MAX: Duration = Duration::from_secs(600);

/// How one sync ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Synced {
    Done,
    /// No live credential: the space is due for a delegation.
    NoCredential,
    /// The host refused the credential (`SpaceNotFound`) or it expired: cleared.
    CredentialCleared,
    /// The host says the space is deleted: it and its records are gone.
    Deleted,
    /// Anything else, in words (content-free).
    Failed(String),
    /// No such space, or it is pending.
    Unknown,
}

impl Synced {
    fn word(&self) -> &'static str {
        match self {
            Self::Done => "ok",
            Self::NoCredential => "no_credential",
            Self::CredentialCleared => "credential_cleared",
            Self::Deleted => "deleted",
            Self::Failed(_) => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// A stored row's `checked` word for a synced record.
pub(crate) fn checked_word(c: &Checked) -> &'static str {
    match c {
        Checked::Hidden(Record::Post(_)) => "post",
        Checked::Hidden(Record::Like(_)) => "like",
        Checked::Hidden(Record::Group(_)) => "group",
        Checked::Hidden(Record::Bookmark(_)) => "bookmark",
        Checked::Hidden(Record::Repost(_)) => "repost",
        // An owner's hidden lists, from their only-me space only.
        Checked::Hidden(Record::List(_)) => "list",
        Checked::Hidden(Record::ListItem(_)) => "listitem",
        Checked::Hidden(Record::Exemption(_)) => "exemption",
        // The hidden profile, hidden follows and the two gates.
        Checked::Hidden(Record::Profile(_)) => "profile",
        Checked::Hidden(Record::Follow(_)) => "follow",
        Checked::Hidden(Record::Threadgate(_)) => "threadgate",
        Checked::Hidden(Record::Postgate(_)) => "postgate",
        // Umbrae v0.7.0: a community's feeds, and list subscriptions.
        Checked::Hidden(Record::Feed(_)) => "feed",
        Checked::Hidden(Record::ListSubscription(_)) => "list_subscription",
        // Umbrae v0.10.6: hidden blocks, the status, verifications, feed
        // generators, starter packs and opt-outs.
        Checked::Hidden(Record::Block(_)) => "block",
        Checked::Hidden(Record::Status(_)) => "status",
        Checked::Hidden(Record::Verification(_)) => "verification",
        Checked::Hidden(Record::FeedGenerator(_)) => "feed_generator",
        Checked::Hidden(Record::Starterpack(_)) => "starterpack",
        Checked::Hidden(Record::ListOptOut(_)) => "list_opt_out",
        // Umbrae v0.10.13: the owner's notification choices, validated at
        // `self` in their only-me space only.
        Checked::Hidden(Record::NotificationPrefs(_)) => "notify_prefs",
        Checked::Labeler(l) => labeler_word(l),
        // Umbrae v0.9.0: an in-space label, in a group or private space.
        Checked::SpaceLabel(_) => "space_label",
        Checked::Other => "other",
        // A record type or outcome added later fails closed (§29.1).
        _ => "invalid",
    }
}

/// A stored row's `checked` word for a labeler record.
pub(crate) fn labeler_word(r: &LabelerRecord) -> &'static str {
    match r {
        LabelerRecord::Label(_) => "label",
        LabelerRecord::Profile(_) => "labeler_profile",
        LabelerRecord::Policies(_) => "labeler_policies",
        LabelerRecord::Reasons(_) => "labeler_reasons",
        LabelerRecord::Audience(_) => "labeler_audience",
        // A labeler record added later is dropped (§29.1).
        _ => "invalid",
    }
}

/// One row as it is written.
#[derive(Debug, Clone)]
pub(crate) struct RowOut {
    pub repo: String,
    pub collection: String,
    pub rkey: String,
    pub uri: String,
    pub cid: String,
    pub value: Vec<u8>,
    pub checked: &'static str,
    pub created_at: Option<DateTime<Utc>>,
    pub reply_root: Option<String>,
    pub reply_parent: Option<String>,
    /// A post's quoted URI, cleared with `reply_*`.
    pub quote: Option<String>,
    /// The record's own `createdAt`, parsed before withholding: a bulk
    /// insert's first-seen time.
    pub record_created_at: Option<DateTime<Utc>>,
}

/// A stored URI longer than this is held `invalid`: never listed, so a
/// cursor always fits.
pub(crate) const MAX_URI: usize = 1024;
/// Mentions derived from one post at most.
pub(crate) const MAX_MENTIONS: usize = 50;

/// The DIDs a post value's facets mention, distinct, in order, at most
/// [`MAX_MENTIONS`], the author's own skipped.
pub(crate) fn mentions_of(value: &serde_json::Value, author: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let facets = value.get("facets").and_then(serde_json::Value::as_array).map(Vec::as_slice).unwrap_or_default();
    for f in facets {
        let features = f.get("features").and_then(serde_json::Value::as_array).map(Vec::as_slice).unwrap_or_default();
        for feat in features {
            if feat.get("$type").and_then(serde_json::Value::as_str) != Some("app.bsky.richtext.facet#mention") {
                continue;
            }
            let Some(did) = feat.get("did").and_then(serde_json::Value::as_str) else { continue };
            if did == author || !umbrae_core::uri::is_valid_did(did) || out.iter().any(|d| d == did) {
                continue;
            }
            out.push(did.to_string());
            if out.len() >= MAX_MENTIONS {
                return out;
            }
        }
    }
    out
}

/// How a row's first-seen time is set on insert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Seen {
    /// A live op, or a labeler row: now.
    Live,
    /// A full fetch: the record's own time, never in the future.
    Bulk,
}

fn datetime(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
}

/// What the takedown set refuses now, for the records in hand.
#[derive(Debug, Default)]
pub(crate) struct Refused(HashSet<String>);

impl Refused {
    /// Whether a post or like at `uri` by `author` is refused.
    pub(crate) fn refuses(&self, uri: &str, author: &str) -> bool {
        self.0.contains(uri) || self.0.contains(author)
    }
}

/// A strong ref's target as its URI.
fn target_text(t: &umbrae_lexicons::Target) -> String {
    match t {
        umbrae_lexicons::Target::Hidden(u) => u.to_string(),
        umbrae_lexicons::Target::Public(p) => p.to_string(),
    }
}

/// Whether `record` is by the authority of an audience space (a group,
/// followers, a community or everyone space), where Umbrae v0.10.6 puts
/// verifications, feed generators and starter packs.
fn audience_authority(record: &SyncedRecord) -> bool {
    let space = record.uri.space();
    matches!(Kind::of(space), Some(Kind::Group | Kind::Community | Kind::Everyone)) && record.uri.author() == space.authority()
}

/// The row for `record`: a refused post or like is `withheld`, its CID
/// kept and its value empty. A post `listed` from before Umbrae v0.11.0's
/// rule on replies under public posts reads as it did
/// (`super::public_replies`).
pub(crate) fn row_of(record: &SyncedRecord, refused: &Refused, listed: &super::public_replies::Listed) -> RowOut {
    // A private account's records are its own words (umbrae-private-accounts
    // v1 §10), never a hidden post's.
    if super::private_accounts::is_private_space(record.uri.space()) {
        return super::private_serve::private_row(record, refused);
    }
    let uri = record.uri.to_string();
    let author = record.uri.author().to_string();
    // Old-form refs in the value are read as the new form; the stored
    // bytes stay the author's.
    let mut read = super::space_uri::checked(record);
    if matches!(&*read, Checked::Invalid(_))
        && listed.holds(&uri, &record.cid.to_string())
        && let Some(post) = super::public_replies::listed_post(&record.uri, &super::space_uri::readable(&record.value))
    {
        read = std::borrow::Cow::Owned(Checked::Hidden(Record::Post(post)));
    }
    let mut checked = checked_word(&read);
    let (mut created_at, mut reply_root, mut reply_parent, mut quote) = (None, None, None, None);
    match &*read {
        Checked::Hidden(Record::Post(p)) => {
            created_at = datetime(&p.created_at);
            if let Some(r) = &p.reply {
                reply_root = Some(target_text(&r.root.target));
                reply_parent = Some(target_text(&r.parent.target));
            }
            if let Some(q) = &p.quote {
                // A hidden quote is of a post in the quoting post's own
                // space, or in a community, the quoting author's
                // own space for it (Umbrae v0.8.0); `validate_record`
                // refuses any other, and this holds it again.
                if umbrae::placement::quote_space(&author, &q.target).ok().flatten().is_some_and(|s| &s != record.uri.space()) {
                    checked = "invalid";
                    (created_at, reply_root, reply_parent) = (None, None, None);
                } else {
                    quote = Some(target_text(&q.target));
                }
            }
        }
        Checked::Hidden(Record::Like(l)) => {
            // A like keeps its subject where a post keeps its parent.
            created_at = datetime(&l.created_at);
            reply_parent = Some(target_text(&l.subject.target));
        }
        Checked::Hidden(Record::Repost(r)) => {
            // A repost lives in its subject's space, or in a community the
            // reposter's own space for it, and keeps its subject where a
            // like does (Umbrae v0.8.0).
            match &r.subject.target {
                umbrae_lexicons::Target::Hidden(s) if umbrae::placement::repost_space(&author, s).is_ok_and(|p| &p == record.uri.space()) => {
                    created_at = datetime(&r.created_at);
                    reply_parent = Some(s.to_string());
                }
                _ => checked = "invalid",
            }
        }
        Checked::Hidden(Record::Bookmark(b)) => {
            // Held only in its owner's only-me space, by the owner;
            // `validate_record` refuses any other, and this holds it again.
            let space = record.uri.space();
            if umbrae::space::is_only_me(space) && author == space.authority() {
                created_at = datetime(&b.created_at);
                reply_parent = Some(target_text(&b.subject.target));
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::List(_) | Record::ListItem(_)) => {
            // A list's audience is its space's (Umbrae v0.7.0): only-me
            // holds its owner's only; `validate_record` refuses any other,
            // and this holds it again. A labeler space holds none.
            let space = record.uri.space();
            if space.space_type() != umbrae::SPACE_TYPE || (umbrae::space::is_only_me(space) && author != space.authority()) {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Exemption(_)) => {
            // Held only in the owner's only-me space, by the owner;
            // `validate_record` refuses any other, and this holds it again.
            let space = record.uri.space();
            if !(umbrae::space::is_only_me(space) && author == space.authority()) {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Profile(p)) => {
            // At `self`, by the authority: its profile space, or a legacy
            // copy in its followers space, a group or its everyone space;
            // never in only-me or a community space (Umbrae v0.8.0).
            // `validate_record` refuses any other, and this holds it again.
            let space = record.uri.space();
            let placed = record.uri.rkey() == umbrae_lexicons::SELF_RKEY
                && space.space_type() == umbrae::SPACE_TYPE
                && !umbrae::space::is_only_me(space)
                && !umbrae::space::is_community_space(space)
                && author == space.authority();
            if placed {
                created_at = datetime(&p.created_at);
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Feed(f)) => {
            // In a community space, by its authority; `validate_record`
            // refuses any other.
            if umbrae::space::is_community_space(record.uri.space()) && author == record.uri.space().authority() {
                created_at = datetime(&f.created_at);
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::ListSubscription(sub)) => {
            // In its owner's only-me space, by the owner; the list's URI
            // where a like keeps its subject.
            let space = record.uri.space();
            if umbrae::space::is_only_me(space) && author == space.authority() {
                created_at = datetime(&sub.created_at);
                reply_parent = Some(target_text(&sub.list.target));
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Follow(f)) => {
            // In its owner's only-me space, by the owner; the subject (a
            // DID) where a like keeps its subject.
            let space = record.uri.space();
            if umbrae::space::is_only_me(space) && author == space.authority() {
                created_at = datetime(&f.created_at);
                reply_parent = Some(f.subject.clone());
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Threadgate(g)) => {
            created_at = datetime(&g.created_at);
            if !super::gates::placed(&record.uri, &g.post) {
                (checked, created_at) = ("invalid", None);
            }
        }
        Checked::Hidden(Record::Postgate(g)) => {
            created_at = datetime(&g.created_at);
            if !super::gates::placed(&record.uri, &g.post) {
                (checked, created_at) = ("invalid", None);
            }
        }
        Checked::Hidden(Record::Block(b)) => {
            // Umbrae v0.10.6: in its owner's block space, by the owner, of
            // another account; the subject where a like keeps its own.
            let space = record.uri.space();
            if Kind::of(space) == Some(Kind::Blocks) && author == space.authority() && b.subject != author {
                created_at = datetime(&b.created_at);
                reply_parent = Some(b.subject.clone());
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Status(s)) => {
            // At `self` in its owner's profile space, by the owner.
            let space = record.uri.space();
            if Kind::of(space) == Some(Kind::Profile) && author == space.authority() && record.uri.rkey() == umbrae_lexicons::SELF_RKEY {
                created_at = datetime(&s.created_at);
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Verification(v)) => {
            // By the authority of an audience space; never of itself.
            if audience_authority(record) && v.subject != author {
                created_at = datetime(&v.created_at);
                reply_parent = Some(v.subject.clone());
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::FeedGenerator(g)) => {
            if audience_authority(record) {
                created_at = datetime(&g.created_at);
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::Starterpack(p)) => {
            if audience_authority(record) {
                created_at = datetime(&p.created_at);
            } else {
                checked = "invalid";
            }
        }
        Checked::Hidden(Record::ListOptOut(o)) => {
            // In an audience space (a community space only its author's
            // own); the list's URI where a like keeps its subject.
            let space = record.uri.space();
            let placed = matches!(Kind::of(space), Some(Kind::Group | Kind::Everyone)) || (Kind::of(space) == Some(Kind::Community) && author == space.authority());
            if placed {
                created_at = datetime(&o.created_at);
                reply_parent = Some(target_text(&o.subject.target));
            } else {
                checked = "invalid";
            }
        }
        // Its subject where a like keeps its own; an ignored one (another
        // space, `neg`) has none and never applies.
        Checked::SpaceLabel(l) => reply_parent = l.record().map(ToString::to_string),
        _ => {}
    }
    let mut value = drisl::encode(&D::Map(record.value.clone())).unwrap_or_default();
    let record_created_at = created_at;
    // Too long to page by: held, never listed.
    if uri.len() > MAX_URI && matches!(checked, "post" | "like" | "bookmark" | "repost" | "follow" | "feed" | "list_subscription" | "verification" | "feed_generator" | "starterpack" | "list_opt_out") {
        checked = "invalid";
        (created_at, reply_root, reply_parent, quote) = (None, None, None, None);
    }
    // The content words a takedown withholds (the hidden profile too;
    // Umbrae v0.10.6: the status and the new community records).
    if matches!(checked, "post" | "like" | "repost" | "profile" | "feed" | "status" | "verification" | "feed_generator" | "starterpack") && refused.refuses(&uri, &author) {
        checked = "withheld";
        value = Vec::new();
        (created_at, reply_root, reply_parent, quote) = (None, None, None, None);
    }
    RowOut {
        repo: author,
        collection: record.uri.collection().to_string(),
        rkey: record.uri.rkey().to_string(),
        uri,
        cid: record.cid.to_string(),
        value,
        checked,
        created_at,
        reply_root,
        reply_parent,
        quote,
        record_created_at,
    }
}

/// Upsert one row. An unchanged CID keeps `stored_at` and `cid_at`; a row
/// identical to the stored one is not rewritten. `first_at` is set on
/// insert, by `seen`; a row turning valid (`other` or `invalid` to a post,
/// like or repost) keeps the earlier of its old and its record's time, so
/// old history does not arrive unread (§32.9). Returns the row's `first_at` when it was
/// inserted or changed, `None` when nothing changed.
pub(crate) async fn upsert(conn: &mut PgConnection, space_id: i64, r: &RowOut, seen: Seen) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO private_space_records (space_id, repo, collection, rkey, uri, cid, value, checked, created_at, reply_root, reply_parent, first_at, quote) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, CASE WHEN $12 THEN now() ELSE LEAST(now(), COALESCE($13, now())) END, $14) \
         ON CONFLICT (space_id, repo, collection, rkey) DO UPDATE SET \
           uri = EXCLUDED.uri, value = EXCLUDED.value, checked = EXCLUDED.checked, created_at = EXCLUDED.created_at, \
           reply_root = EXCLUDED.reply_root, reply_parent = EXCLUDED.reply_parent, quote = EXCLUDED.quote, \
           first_at = CASE WHEN private_space_records.checked IN ('other', 'invalid') AND EXCLUDED.checked IN ('post', 'like', 'repost', 'pa_post', 'pa_like', 'pa_repost') \
                           THEN LEAST(private_space_records.first_at, EXCLUDED.first_at) ELSE private_space_records.first_at END, \
           cid_at = CASE WHEN private_space_records.cid = EXCLUDED.cid THEN private_space_records.cid_at ELSE now() END, \
           edited_at = CASE WHEN private_space_records.cid = EXCLUDED.cid THEN private_space_records.edited_at ELSE now() END, \
           stored_at = CASE WHEN private_space_records.cid = EXCLUDED.cid THEN private_space_records.stored_at ELSE now() END, \
           cid = EXCLUDED.cid \
         WHERE (private_space_records.cid, private_space_records.checked, private_space_records.value, private_space_records.created_at, \
                private_space_records.reply_root, private_space_records.reply_parent, private_space_records.quote) \
           IS DISTINCT FROM (EXCLUDED.cid, EXCLUDED.checked, EXCLUDED.value, EXCLUDED.created_at, EXCLUDED.reply_root, EXCLUDED.reply_parent, EXCLUDED.quote) \
         RETURNING first_at",
    )
    .bind(space_id)
    .bind(&r.repo)
    .bind(&r.collection)
    .bind(&r.rkey)
    .bind(&r.uri)
    .bind(&r.cid)
    .bind(&r.value)
    .bind(r.checked)
    .bind(r.created_at)
    .bind(&r.reply_root)
    .bind(&r.reply_parent)
    .bind(seen == Seen::Live)
    .bind(r.record_created_at)
    .bind(&r.quote)
    .fetch_optional(conn)
    .await
}

/// Upsert a synced row and, when it was inserted or changed, replace its
/// mentions and its gate row: always deleted, re-derived only from a
/// `post` (mentions) or a gate (§32.4) as written, a deleted
/// account's DID never among them. A follow of a deleted account is held
/// `invalid` (§32.E).
pub(crate) async fn apply_row(conn: &mut PgConnection, space_id: i64, r: &RowOut, seen: Seen, gone: &HashSet<String>) -> Result<(), sqlx::Error> {
    let skipped;
    let r = if r.checked == "follow" && r.reply_parent.as_ref().is_some_and(|s| gone.contains(s)) {
        skipped = RowOut { checked: "invalid", created_at: None, reply_parent: None, ..r.clone() };
        &skipped
    } else {
        r
    };
    // An edited post: the version another CID
    // replaces is kept, for its "Edited" history.
    if r.checked == "post" {
        sqlx::query(
            "INSERT INTO private_umbrae_post_versions (space_id, repo, collection, rkey, cid, value, seen_at) \
             SELECT space_id, repo, collection, rkey, cid, value, cid_at FROM private_space_records \
             WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked = 'post' AND cid <> $5 \
             ON CONFLICT DO NOTHING",
        )
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .bind(&r.cid)
        .execute(&mut *conn)
        .await?;
    }
    let Some(first_at) = upsert(conn, space_id, r, seen).await? else { return Ok(()) };
    super::private_serve::write_blobs(conn, space_id, r).await?;
    super::private_serve::settle_approval(conn, space_id, r).await?;
    super::gates::write_row(conn, space_id, r).await?;
    super::feeds::write_row(conn, space_id, r).await?;
    super::private_notifications::write_targets(conn, space_id, r, gone).await?;
    // A post's inline poll, at its first sighting.
    crate::private_tier::polls::observe_post(conn, r).await?;
    sqlx::query("DELETE FROM private_space_mentions WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .execute(&mut *conn)
        .await?;
    if r.checked != "post" {
        return Ok(());
    }
    let dids: Vec<String> = row_mentions(r).into_iter().filter(|d| !gone.contains(d)).collect();
    insert_mentions(conn, space_id, &r.repo, &r.collection, &r.rkey, &r.uri, first_at, &dids).await
}

/// The DIDs a `post` row's stored value mentions.
pub(crate) fn row_mentions(r: &RowOut) -> Vec<String> {
    if r.checked != "post" {
        return Vec::new();
    }
    super::json::block_to_json(&r.value).map(|v| mentions_of(&v, &r.repo)).unwrap_or_default()
}

/// Insert one record's mention rows (existing ones kept).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_mentions(conn: &mut PgConnection, space_id: i64, repo: &str, collection: &str, rkey: &str, uri: &str, first_at: DateTime<Utc>, dids: &[String]) -> Result<(), sqlx::Error> {
    if dids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO private_space_mentions (space_id, repo, collection, rkey, mentioned_did, first_at, uri) \
         SELECT $1, $2, $3, $4, d, $5, $6 FROM unnest($7::text[]) AS u (d) ON CONFLICT DO NOTHING",
    )
    .bind(space_id)
    .bind(repo)
    .bind(collection)
    .bind(rkey)
    .bind(first_at)
    .bind(uri)
    .bind(dids)
    .execute(conn)
    .await?;
    Ok(())
}

/// The changes, or `None` when any is of a kind this build does not know
/// (`RepoChange` is non-exhaustive at Umbrae v0.4.0).
pub(crate) fn known_changes(changes: Vec<RepoChange>) -> Option<Vec<RepoChange>> {
    changes
        .iter()
        .all(|c| matches!(c, RepoChange::Replaced { .. } | RepoChange::Ops { .. } | RepoChange::Removed { .. } | RepoChange::Failed { .. } | RepoChange::TakenDown { .. }))
        .then_some(changes)
}

/// The space's advisory lock, for this transaction.
pub(crate) async fn lock_space(conn: &mut PgConnection, space_id: i64) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('umbrae-space:' || $1::text, 0))").bind(space_id).execute(conn).await?;
    Ok(())
}

/// The subjects of `subjects` a takedown stands on now.
pub(crate) async fn standing(conn: &mut PgConnection, subjects: &[String]) -> Result<Refused, sqlx::Error> {
    if subjects.is_empty() {
        return Ok(Refused::default());
    }
    let found: Vec<String> = sqlx::query_scalar("SELECT subject FROM takedowns WHERE state IN ('removing', 'active') AND subject = ANY($1)").bind(subjects).fetch_all(conn).await?;
    Ok(Refused(found.into_iter().collect()))
}

/// The DIDs of `dids` whose accounts are deleted.
async fn gone(conn: &mut PgConnection, dids: &[String]) -> Result<HashSet<String>, sqlx::Error> {
    if dids.is_empty() {
        return Ok(HashSet::new());
    }
    let found: Vec<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(dids).fetch_all(conn).await?;
    Ok(found.into_iter().collect())
}

/// A space's row, as a sync reads it.
#[derive(Debug, sqlx::FromRow)]
struct SpaceRow {
    uri: String,
    kind: String,
    cursor: Option<serde_json::Value>,
    sealed_cred: Option<Vec<u8>>,
    deleted: bool,
    moved_at: Option<DateTime<Utc>>,
    unserved_since: Option<DateTime<Utc>>,
}

/// The authority's policy and member rows of a space, decoded.
async fn authority_records(conn: &mut PgConnection, space_id: i64, authority: &str) -> Result<Vec<(String, String, BTreeMap<String, D>)>, sqlx::Error> {
    let rows: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT collection, rkey, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = ANY($3)",
    )
    .bind(space_id)
    .bind(authority)
    .bind([POLICY_RECORD, MEMBER_RECORD].map(str::to_string).to_vec())
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(c, k, v)| match drisl::decode(&v).ok()? {
            D::Map(m) => Some((c, k, m)),
            _ => None,
        })
        .collect())
}

/// The derived state of a space from its authority's rows. A labeler is
/// never synced as a space (its records come from cairn): never `ok`. A
/// private account's space is `ok` when its policy names `own`, this
/// Prism's managing-app ref, as serving checks it.
pub(crate) fn derive_state(space: &SpaceRef, kind: Kind, own: &str, records: &[(String, String, BTreeMap<String, D>)]) -> (SpaceState, bool) {
    let mut state = SpaceState::from_authority_records(space.clone(), records.iter().map(|(c, k, m)| (c.as_str(), k.as_str(), m)));
    // A personal space (only-me, blocks) gets its policy at createSpace and
    // the host publishes no policy record for it: with none synced, its key
    // makes it personal, with no members, so only its authority sees it.
    // Umbrae v0.10.9 reads it so itself; this stays as a guard and does
    // nothing when the library already has.
    if state.policy.is_none() && matches!(kind, Kind::OnlyMe | Kind::Blocks) {
        state.policy = Some(umbrae::space::only_me_policy());
        state.members = Default::default();
    }
    let ok = match kind {
        Kind::Labeler => false,
        Kind::Private => state.policy.as_ref().is_some_and(|p| umbrae::space::check_private_policy(space, own, p).is_ok()),
        _ => state.policy.as_ref().is_some_and(|p| umbrae::space::check_policy(space, p).is_ok()),
    };
    (state, ok)
}

/// SQL over `private_spaces`: when Prism's credential for the space
/// expires, `NULL` without one.
const CRED_EXPIRES: &str = "CASE WHEN sealed_cred IS NULL THEN NULL ELSE cred_expires END";

impl Umbrae {
    /// The space's credential, when sealed and still opening.
    pub(crate) fn credential(&self, space_id: i64, sealed: Option<&[u8]>) -> Option<Credential> {
        let plain = self.key.open(&seal::credential_aad(space_id), sealed?)?;
        // One sealed before v0.5.0 names its space in the old form.
        super::space_uri::body(&plain).ok()
    }

    /// Seal `cred` for `space_id`'s row.
    pub(crate) fn seal_credential(&self, space_id: i64, cred: &Credential) -> Vec<u8> {
        self.key.seal(&seal::credential_aad(space_id), &serde_json::to_vec(cred).unwrap_or_default())
    }

    /// Load every held space's state at the start (labelers apart: they
    /// are held by [`super::labelers::Labelers`]), and reset `in_flight`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load(&self) -> Result<usize, sqlx::Error> {
        sqlx::query("UPDATE private_spaces SET in_flight = 0 WHERE in_flight <> 0").execute(&self.pool).await?;
        type Row = (i64, String, String, Option<DateTime<Utc>>, bool, Option<DateTime<Utc>>);
        let rows: Vec<Row> = sqlx::query_as(&format!(
            "SELECT id, uri, kind, synced_at, unserved_since IS NOT NULL, {CRED_EXPIRES} FROM private_spaces WHERE NOT deleted AND NOT pending AND kind <> 'labeler'"
        ))
        .fetch_all(&self.pool)
        .await?;
        let mut conn = self.pool.acquire().await?;
        let own = self.own_ref();
        let mut n = 0;
        for (id, uri, kind, synced_at, unserved, cred_expires) in rows {
            let (Ok(space), Some(kind)) = (SpaceRef::parse(&uri), Kind::parse(&kind)) else { continue };
            let records = authority_records(&mut conn, id, space.authority()).await?;
            let (mut state, _) = derive_state(&space, kind, &own, &records);
            if kind.managed() {
                self.managed_state(&mut state, kind);
            }
            self.in_space(&mut conn, id, kind, &mut state, false).await?;
            state.deleted |= unserved;
            self.set_held(Held { id, space, kind, state, synced_at, cred_expires });
            n += 1;
        }
        Ok(n)
    }

    /// One sync of space `id`; `full` starts from an empty cursor.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn sync_one(&self, id: i64, full: bool) -> Result<Synced, sqlx::Error> {
        let started = Instant::now();
        let row: Option<SpaceRow> = sqlx::query_as("SELECT uri, kind, cursor, sealed_cred, deleted, moved_at, unserved_since FROM private_spaces WHERE id = $1 AND NOT pending")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row.filter(|r| !r.deleted) else {
            return Ok(Synced::Unknown);
        };
        let (Ok(space), Some(kind)) = (SpaceRef::parse(&row.uri), Kind::parse(&row.kind).filter(|k| *k != Kind::Labeler)) else {
            return Ok(Synced::Unknown);
        };
        let now = unix_now();
        let Some(cred) = self.credential(id, row.sealed_cred.as_deref()).filter(|c| !c.needs_renewal(now, 0)) else {
            return Ok(Synced::NoCredential);
        };
        let held: HashMap<(String, String, String), Cid> = {
            let rows: Vec<(String, String, String, String)> =
                sqlx::query_as("SELECT repo, collection, rkey, cid FROM private_space_records WHERE space_id = $1").bind(id).fetch_all(&self.pool).await?;
            rows.into_iter().filter_map(|(r, c, k, cid)| Some(((r, c, k), Cid::parse(&cid).ok()?))).collect()
        };
        // After the authority moved, the next sync is full (Umbrae v0.9.0).
        let full = full || row.moved_at.is_some();
        let mut cursor: SpaceCursor = if full { SpaceCursor::default() } else { row.cursor.and_then(|c| serde_json::from_value(c).ok()).unwrap_or_default() };
        // An account that moved hosts is fetched whole; the authority's move
        // needs a credential from its new host first.
        if self.hosts_changed(id, &space, &mut cursor).await? {
            sqlx::query("UPDATE private_spaces SET moved_at = now(), cursor = $2 WHERE id = $1").bind(id).bind(serde_json::to_value(&cursor).unwrap_or_default()).execute(&self.pool).await?;
            self.clear_credential(id).await?;
            metrics::counter!(metric::SYNCS, "kind" => kind.word(), "outcome" => "moved").increment(1);
            return Ok(Synced::CredentialCleared);
        }
        let lookup = |r: &str, c: &str, k: &str| held.get(&(r.to_string(), c.to_string(), k.to_string())).copied();
        let result = umbrae_sync::sync_space(&self.wire, &self.dir, &cred, &cursor, &lookup, now).await;
        let outcome = match result {
            Ok((next, changes)) => {
                let takendown = changes.iter().any(|c| matches!(c, RepoChange::TakenDown { .. }));
                let done = self.settle(id, &space, kind, next, known_changes(changes)).await?;
                if done == Synced::Done {
                    // A full sync settles the daily retry; any sync may start it.
                    sqlx::query("UPDATE private_spaces SET takendown_repos = $2 OR (takendown_repos AND NOT $3) WHERE id = $1").bind(id).bind(takendown).bind(full).execute(&self.pool).await?;
                }
                done
            }
            Err(SyncError::CredentialExpired) => {
                self.clear_credential(id).await?;
                Synced::CredentialCleared
            }
            Err(ref e) if e.is_space_not_found() || e.is_space_deleted() => {
                let since = row.unserved_since.map_or(now, |t| t.timestamp());
                match umbrae_sync::missing_space(e, row.moved_at.is_some(), since, now) {
                    umbrae_sync::MissingSpace::Drop => {
                        self.delete_space(id).await?;
                        Synced::Deleted
                    }
                    umbrae_sync::MissingSpace::Unserved => {
                        sqlx::query("UPDATE private_spaces SET unserved_since = COALESCE(unserved_since, now()) WHERE id = $1").bind(id).execute(&self.pool).await?;
                        self.clear_credential(id).await?;
                        self.rederive(id).await?;
                        Synced::CredentialCleared
                    }
                    // Not found without a move, or a kind added later: as
                    // before, the credential goes and a new one is awaited.
                    _ => {
                        self.clear_credential(id).await?;
                        Synced::CredentialCleared
                    }
                }
            }
            Err(e) => {
                self.mark_failing(id).await?;
                Synced::Failed(e.to_string())
            }
        };
        metrics::counter!(metric::SYNCS, "kind" => kind.word(), "outcome" => outcome.word()).increment(1);
        metrics::histogram!(metric::SYNC_SECONDS).record(started.elapsed().as_secs_f64());
        if let Synced::Failed(why) = &outcome {
            tracing::warn!(event = "umbrae_sync_failed", space_id = id, error = %why, "an Umbrae space did not sync; retrying with backoff");
        }
        Ok(outcome)
    }

    /// Sync `id` now, outside the worker: queued instead while the worker
    /// runs it, and queued again when it doesn't finish.
    pub(crate) async fn sync_now(&self, id: i64) {
        if !self.hidden {
            return;
        }
        let mine = self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id);
        if !mine {
            self.queue_sync(id);
            return;
        }
        let outcome = self.sync_one(id, false).await;
        self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id);
        if !matches!(outcome, Ok(Synced::Done)) {
            self.queue_sync(id);
        }
    }

    /// Umbrae v0.9.0's moves: each repo of `cursor` and the authority, by
    /// its `#atproto_pds` now (the cached resolve), against the host it last
    /// synced from. A repo whose host changed loses its cursor
    /// (`host_changed`), so this sync fetches it whole. `true` when the
    /// authority moved: its credential was the old host's. The hosts are
    /// stored as seen; one that doesn't resolve now is left as it was.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn hosts_changed(&self, id: i64, space: &SpaceRef, cursor: &mut SpaceCursor) -> Result<bool, sqlx::Error> {
        use umbrae_sync::Directory as _;
        let stored: HashMap<String, String> = sqlx::query_as::<_, (String, String)>("SELECT did, pds FROM private_umbrae_hosts WHERE space_id = $1").bind(id).fetch_all(&self.pool).await?.into_iter().collect();
        let mut dids: Vec<String> = cursor.repos.keys().cloned().collect();
        if !dids.iter().any(|d| d == space.authority()) {
            dids.push(space.authority().to_string());
        }
        let (mut seen_d, mut seen_p) = (Vec::new(), Vec::new());
        let mut authority_moved = false;
        for did in dids {
            let Ok(identity) = self.dir.resolve(&did, false).await else { continue };
            if stored.get(&did).is_some_and(|p| *p != identity.pds) {
                authority_moved |= umbrae_sync::host_changed(cursor, space, &did);
            }
            seen_d.push(did);
            seen_p.push(identity.pds);
        }
        sqlx::query(
            "INSERT INTO private_umbrae_hosts (space_id, did, pds) SELECT $1, d, p FROM unnest($2::text[], $3::text[]) AS u (d, p) \
             ON CONFLICT (space_id, did) DO UPDATE SET pds = EXCLUDED.pds",
        )
        .bind(id)
        .bind(&seen_d)
        .bind(&seen_p)
        .execute(&self.pool)
        .await?;
        Ok(authority_moved)
    }

    async fn mark_failing(&self, id: i64) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_spaces SET failing_since = COALESCE(failing_since, now()) WHERE id = $1").bind(id).execute(&self.pool).await?;
        Ok(())
    }

    /// Apply a sync's changes, or, when one is of a kind this build does
    /// not know (`None`), fail the whole sync: nothing written, the cursor
    /// kept (§29.7).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn settle(&self, id: i64, space: &SpaceRef, kind: Kind, next: SpaceCursor, changes: Option<Vec<RepoChange>>) -> Result<Synced, sqlx::Error> {
        let Some(changes) = changes else {
            self.mark_failing(id).await?;
            return Ok(Synced::Failed("a repo change of an unknown kind".to_string()));
        };
        self.apply(id, space, kind, next, changes).await?;
        Ok(Synced::Done)
    }

    async fn clear_credential(&self, id: i64) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_spaces SET sealed_cred = NULL, cred_expires = NULL, cred_issued = NULL WHERE id = $1").bind(id).execute(&self.pool).await?;
        self.set_cred_expires(id, None);
        Ok(())
    }

    /// Delete a space and its records (the host said it is deleted, or
    /// retention dropped it).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn delete_space(&self, id: i64) -> Result<(), sqlx::Error> {
        // A profile space leaves a tombstone: its owner's legacy copies
        // stay ignored (Umbrae v0.7.4).
        let gone: Option<(String, String)> = sqlx::query_as("DELETE FROM private_spaces WHERE id = $1 RETURNING authority, kind").bind(id).fetch_optional(&self.pool).await?;
        sqlx::query("DELETE FROM private_umbrae_grandfathered WHERE space_id = $1").bind(id).execute(&self.pool).await?;
        if let Some((owner, kind)) = &gone
            && kind == Kind::Profile.word()
        {
            super::profiles::mark_profile_owner(&self.pool, owner, true).await?;
        }
        // An only-me space gone hands its owner's new-post level to their
        // `putPreferences` receipts from now (Umbrae v0.11.0).
        if let Some((owner, kind)) = &gone
            && kind == Kind::OnlyMe.word()
        {
            let mut tx = self.pool.begin().await?;
            super::prefs_history::observe(&mut tx, owner, None).await?;
            // Its votes as a deleted space leaves them.
            crate::private_tier::polls::observe_votes(&mut tx, owner, None).await?;
            tx.commit().await?;
        }
        self.drop_held(id);
        Ok(())
    }

    /// Apply one sync's changes in one transaction, then the derived state.
    async fn apply(&self, id: i64, space: &SpaceRef, kind: Kind, next: SpaceCursor, changes: Vec<RepoChange>) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        lock_space(&mut tx, id).await?;
        // The subjects in hand: each record's URI and author, and each repo.
        let mut subjects: BTreeSet<String> = BTreeSet::new();
        let mut repos: BTreeSet<String> = BTreeSet::new();
        for c in &changes {
            match c {
                RepoChange::Replaced { repo, records } => {
                    repos.insert(repo.clone());
                    subjects.insert(repo.clone());
                    subjects.extend(records.iter().map(|r| r.uri.to_string()));
                }
                RepoChange::Ops { repo, ops } => {
                    repos.insert(repo.clone());
                    subjects.insert(repo.clone());
                    subjects.extend(ops.iter().filter_map(|o| o.record.as_ref()).map(|r| r.uri.to_string()));
                }
                RepoChange::Removed { repo } | RepoChange::Failed { repo, .. } | RepoChange::TakenDown { repo, .. } => {
                    repos.insert(repo.clone());
                }
                // `settle` refuses an unknown change before any apply.
                _ => {}
            }
        }
        let subjects: Vec<String> = subjects.into_iter().collect();
        let refused = standing(&mut tx, &subjects).await?;
        let listed = super::public_replies::listed(&mut tx, &subjects).await?;
        // The deleted-account lookup covers the repos and every DID a post
        // in hand mentions.
        let mut lookup: BTreeSet<String> = repos.clone();
        for c in &changes {
            let records: Vec<&SyncedRecord> = match c {
                RepoChange::Replaced { records, .. } => records.iter().collect(),
                RepoChange::Ops { ops, .. } => ops.iter().filter_map(|o| o.record.as_ref()).collect(),
                _ => Vec::new(),
            };
            for r in records {
                match &r.checked {
                    Checked::Hidden(Record::Post(_)) => lookup.extend(mentions_of(&super::json::to_json(&D::Map(r.value.clone())), r.uri.author())),
                    // Whom a record in a private account's space would notify.
                    Checked::Private(_) => lookup.extend(umbrae::private::notify_targets(&r.uri, &r.value).into_iter().map(|t| t.recipient)),
                    // A follow of a deleted account is not held.
                    Checked::Hidden(Record::Follow(f)) => {
                        lookup.insert(f.subject.clone());
                    }
                    _ => {}
                }
            }
        }
        let gone = gone(&mut tx, &lookup.into_iter().collect::<Vec<_>>()).await?;
        let mut failed: HashSet<String> = HashSet::new();
        // A label writer's last-synced labels outlive its repo leaving the
        // writer set (Umbrae v0.9.0), so a writer can't lift a takedown with
        // `removeWriter`; a sync that carries their deletion drops them.
        let kept_labels = self.kept_label_writers(id);
        for change in &changes {
            // Umbrae bans: a banned repo is frozen, neither stored nor
            // deleted, its rows kept like a failed repo's; its cursor is
            // reset at the lift, so the next sync catches up.
            let repo_of = match change {
                RepoChange::Replaced { repo, .. } | RepoChange::Ops { repo, .. } | RepoChange::Removed { repo } | RepoChange::Failed { repo, .. } | RepoChange::TakenDown { repo, .. } => Some(repo),
                _ => None,
            };
            if let Some(repo) = repo_of
                && self.banned(repo)
            {
                failed.insert(repo.clone());
                continue;
            }
            match change {
                RepoChange::Replaced { repo, records } => {
                    if gone.contains(repo) {
                        sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2").bind(id).bind(repo).execute(&mut *tx).await?;
                        continue;
                    }
                    let mut keep_c = Vec::with_capacity(records.len());
                    let mut keep_k = Vec::with_capacity(records.len());
                    for r in records {
                        let out = row_of(r, &refused, &listed);
                        apply_row(&mut tx, id, &out, Seen::Bulk, &gone).await?;
                        keep_c.push(out.collection);
                        keep_k.push(out.rkey);
                    }
                    sqlx::query(
                        "DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2 \
                         AND (collection, rkey) NOT IN (SELECT c, k FROM unnest($3::text[], $4::text[]) AS u (c, k))",
                    )
                    .bind(id)
                    .bind(repo)
                    .bind(&keep_c)
                    .bind(&keep_k)
                    .execute(&mut *tx)
                    .await?;
                }
                RepoChange::Ops { repo, ops } => {
                    if gone.contains(repo) {
                        continue;
                    }
                    for op in ops {
                        match (&op.cid, &op.record) {
                            (None, _) => {
                                sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
                                    .bind(id)
                                    .bind(repo)
                                    .bind(&op.collection)
                                    .bind(&op.rkey)
                                    .execute(&mut *tx)
                                    .await?;
                            }
                            (Some(_), Some(record)) => apply_row(&mut tx, id, &row_of(record, &refused, &listed), Seen::Live, &gone).await?,
                            // A later op of the path carries its record.
                            (Some(_), None) => {}
                        }
                    }
                }
                RepoChange::Removed { repo } => {
                    sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2 AND NOT (checked = 'space_label' AND repo = ANY($3))")
                        .bind(id)
                        .bind(repo)
                        .bind(&kept_labels)
                        .execute(&mut *tx)
                        .await?;
                }
                RepoChange::Failed { repo, error } => {
                    failed.insert(repo.clone());
                    let reason = match error {
                        SyncError::Transport(umbrae_sync::TransportError::TooLarge) => "too_large",
                        SyncError::Transport(_) | SyncError::Resolve(_) => "unreachable",
                        SyncError::Xrpc { .. } => "refused",
                        _ => "invalid",
                    };
                    metrics::counter!(metric::REPO_FAILURES, "reason" => reason).increment(1);
                }
                // Umbrae v0.9.0: the host refused the whole repo for a record
                // it took down. Only what `listRecords` still lists, at the
                // same CID, stays; nothing is added from the listing. The
                // repo is kept like a failed one, its cursor as returned.
                RepoChange::TakenDown { repo, listed } => {
                    failed.insert(repo.clone());
                    let (mut cs, mut ks, mut ids) = (Vec::new(), Vec::new(), Vec::new());
                    for (c, k, cid) in listed {
                        cs.push(c.clone());
                        ks.push(k.clone());
                        ids.push(cid.to_string());
                    }
                    sqlx::query(
                        "DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2 \
                         AND (collection, rkey, cid) NOT IN (SELECT c, k, d FROM unnest($3::text[], $4::text[], $5::text[]) AS u (c, k, d))",
                    )
                    .bind(id)
                    .bind(repo)
                    .bind(&cs)
                    .bind(&ks)
                    .bind(&ids)
                    .execute(&mut *tx)
                    .await?;
                    metrics::counter!(metric::REPO_FAILURES, "reason" => "records_takendown").increment(1);
                }
                // `settle` refuses an unknown change before any apply.
                _ => {}
            }
        }
        // Orphans: repos in neither the returned cursor nor a failed change.
        let keep: Vec<String> = next.repos.keys().cloned().chain(failed.iter().cloned()).collect();
        sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND NOT (repo = ANY($2)) AND NOT (checked = 'space_label' AND repo = ANY($3))")
            .bind(id)
            .bind(&keep)
            .bind(&kept_labels)
            .execute(&mut *tx)
            .await?;
        // Listed posts deleted or replaced by this apply leave the list.
        super::public_replies::prune(&mut tx).await?;
        // The owner's notification choices as this apply leaves them
        // (Umbrae v0.10.13): a changed or deleted version enters their
        // history.
        if kind == Kind::OnlyMe {
            super::prefs_history::observe(&mut tx, space.authority(), Some(id)).await?;
            // The owner's poll votes as this apply leaves them.
            crate::private_tier::polls::observe_votes(&mut tx, space.authority(), Some(id)).await?;
        }
        // Refetch from state: a repo whose withheld rows nothing refuses now
        // is left out of the cursor, so the next sync fetches it in full.
        let mut cursor = next;
        let withheld: Vec<(String, String)> =
            sqlx::query_as("SELECT repo, uri FROM private_space_records WHERE space_id = $1 AND checked = 'withheld'").bind(id).fetch_all(&mut *tx).await?;
        if !withheld.is_empty() {
            let subjects: Vec<String> = withheld.iter().flat_map(|(r, u)| [r.clone(), u.clone()]).collect();
            let refused_now = standing(&mut tx, &subjects).await?;
            for (repo, uri) in &withheld {
                if !refused_now.refuses(uri, repo) {
                    cursor.repos.remove(repo);
                }
            }
        }
        // A space that answered is served again, and its move is settled.
        sqlx::query("UPDATE private_spaces SET cursor = $2, synced_at = now(), failing_since = NULL, refresh_failing_since = NULL, moved_at = NULL, unserved_since = NULL WHERE id = $1")
            .bind(id)
            .bind(serde_json::to_value(&cursor).unwrap_or_default())
            .execute(&mut *tx)
            .await?;
        let held = self.derive(&mut tx, id, space, kind).await?;
        tx.commit().await?;
        self.set_held(held);
        // Every writer and the authority get their status looked at.
        let mut dids: Vec<String> = cursor.repos.keys().cloned().collect();
        dids.push(space.authority().to_string());
        self.writers.note(&dids);
        // Hidden follows grow scope as public ones do (hidden-following-feed
        // design §3).
        if kind == Kind::OnlyMe
            && let Err(error) = self.grow_hidden_follows(space.authority(), id).await
        {
            tracing::warn!(event = "umbrae_follow_growth_failed", space_id = id, %error, "scope growth from hidden follows failed; the next apply tries again");
        }
        Ok(())
    }

    /// Re-derive held space `id`'s state now, outside a sync: a community's
    /// member table changed, so its access answer and serving change at
    /// once (umbrae-communities design §5).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn rederive(&self, id: i64) -> Result<(), sqlx::Error> {
        let row: Option<(String, String)> = sqlx::query_as("SELECT uri, kind FROM private_spaces WHERE id = $1 AND NOT deleted AND NOT pending").bind(id).fetch_optional(&self.pool).await?;
        let Some((uri, kind)) = row else { return Ok(()) };
        let (Ok(space), Some(kind)) = (SpaceRef::parse(&uri), Kind::parse(&kind)) else { return Ok(()) };
        if kind == Kind::Labeler {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        lock_space(&mut tx, id).await?;
        let held = self.derive(&mut tx, id, &space, kind).await?;
        tx.commit().await?;
        self.set_held(held);
        Ok(())
    }

    /// Re-derive a space's state inside the apply's transaction: the
    /// policy, `policy_ok` and the member list.
    async fn derive(&self, tx: &mut PgConnection, id: i64, space: &SpaceRef, kind: Kind) -> Result<Held, sqlx::Error> {
        let records = authority_records(tx, id, space.authority()).await?;
        let (mut state, policy_ok) = derive_state(space, kind, &self.own_ref(), &records);
        // A managed space's members come from its managing app: for a
        // community space, the table kept here (umbrae-communities v2 §5).
        if kind.managed() {
            self.managed_state(&mut state, kind);
        }
        // Umbrae v0.9.0: label writers, takedowns and in-space labels.
        self.in_space(tx, id, kind, &mut state, true).await?;
        sqlx::query("UPDATE private_spaces SET policy_ok = $2 WHERE id = $1").bind(id).bind(policy_ok).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM private_space_members WHERE space_id = $1").bind(id).execute(&mut *tx).await?;
        if kind != Kind::Labeler {
            let (mut dids, mut reads, mut writes) = (Vec::new(), Vec::new(), Vec::new());
            for (did, access) in state.members.iter() {
                dids.push(did.to_string());
                reads.push(access.read);
                writes.push(access.write);
            }
            if !dids.is_empty() {
                sqlx::query("INSERT INTO private_space_members (space_id, did, can_read, can_write) SELECT $1, d, r, w FROM unnest($2::text[], $3::bool[], $4::bool[]) AS u (d, r, w)")
                    .bind(id)
                    .bind(&dids)
                    .bind(&reads)
                    .bind(&writes)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        // The owner's hidden block lists, on every apply: a delete carries
        // no `checked` word to tell a list row by (§31.5).
        if kind == Kind::OnlyMe {
            super::blocklists::recompute(tx, id, space).await?;
        } else if kind == Kind::Blocks {
            // Umbrae v0.10.6: the owner's hidden blocks.
            super::blocklists::recompute_hidden(tx, id, space).await?;
        } else {
            // Lists here that owners subscribe to: their blocks and mutes
            // follow.
            for (sid, owner) in super::lists::subscribers_of(tx, id).await? {
                if let Ok(only_me) = umbrae::space::only_me_space(&owner) {
                    super::blocklists::recompute(tx, sid, &only_me).await?;
                }
            }
        }
        let (synced_at, unserved, cred_expires): (Option<DateTime<Utc>>, bool, Option<DateTime<Utc>>) =
            sqlx::query_as(&format!("SELECT synced_at, unserved_since IS NOT NULL, {CRED_EXPIRES} FROM private_spaces WHERE id = $1")).bind(id).fetch_one(&mut *tx).await?;
        // Umbrae v0.9.0: missing after its authority moved, it shows to
        // nobody until it answers again or is dropped.
        state.deleted |= unserved;
        Ok(Held { id, space: space.clone(), kind, state, synced_at, cred_expires })
    }

    /// At the first start on Umbrae v0.4.0 (§29.7): one full sync of
    /// every held space, so held `other` reposts become `repost`, quotes
    /// are filled and rows the stricter rules refuse turn `invalid`.
    /// Recorded once in `worker_state`; returns the spaces queued.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v040(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V040_RESYNC_KEY, |k| k != Kind::Labeler).await
    }

    /// At the first start on Umbrae v0.4.1 (§31.5): one full
    /// sync of every held only-me space, so lists, list items and
    /// exemptions held `other` at v0.4.0 are held as themselves and their
    /// blocks derived. Recorded once in `worker_state`; returns the spaces
    /// queued.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v041(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V041_RESYNC_KEY, |k| k == Kind::OnlyMe).await
    }

    /// At the first start on Umbrae v0.4.2 (§32.9): one full sync of
    /// every held group and only-me space, so profiles, follows and gates
    /// held `other` at v0.4.1 are held as themselves with their gate rows,
    /// followers-space rows v0.4.1 refused turn valid, and list items are
    /// derived. Recorded once in `worker_state`; returns the spaces queued.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v042(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V042_RESYNC_KEY, |k| k != Kind::Labeler).await
    }

    /// At the first start on Umbrae v0.7.0 (umbrae-communities design §6):
    /// one full sync of every held group and only-me space (followers
    /// spaces are groups), so lists placed outside only-me, list
    /// subscriptions and profile copies held `invalid` or `other` before are
    /// held as themselves. Recorded once in `worker_state`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v070(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V070_RESYNC_KEY, |k| matches!(k, Kind::Group | Kind::OnlyMe)).await
    }

    /// At the first start on Umbrae v0.7.3: one full sync of every held
    /// profile space (held as a group before), so its one profile, which
    /// lists audiences, is checked by v0.7.3's rules. Recorded once in
    /// `worker_state`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v073(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V073_RESYNC_KEY, |k| k == Kind::Profile).await
    }

    /// At the first start on Umbrae v0.10.6: one full sync of every held
    /// space but labelers and private spaces, so statuses, block spaces,
    /// verifications, feed generators, starter packs, opt-outs and public
    /// mod-list subscriptions held `invalid` before are held as themselves.
    /// Recorded once in `worker_state`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn resync_v0106(&self) -> Result<Vec<i64>, sqlx::Error> {
        self.resync_once(V0106_RESYNC_KEY, |k| !matches!(k, Kind::Labeler | Kind::Private)).await
    }

    /// Queue one full sync of every held space of a kind `of` accepts,
    /// once per `key`.
    async fn resync_once(&self, key: &str, of: impl Fn(Kind) -> bool) -> Result<Vec<i64>, sqlx::Error> {
        let done: Option<serde_json::Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(key).fetch_optional(&self.pool).await?;
        if done.is_some() || !self.hidden {
            return Ok(Vec::new());
        }
        let mut ids: Vec<i64> = self.all_held().values().filter(|h| of(h.kind)).map(|h| h.id).collect();
        ids.sort_unstable();
        for id in &ids {
            let _ = self.queue.send(Job { id: *id, full: true });
        }
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
            .bind(key)
            .bind(serde_json::json!("done"))
            .execute(&self.pool)
            .await?;
        Ok(ids)
    }

    /// Run the worker until aborted: the queue, the 10-minute timer and the
    /// daily full re-sync, at most `sync_concurrency` at once and never one
    /// space twice within `min_sync_gap_secs`.
    pub(crate) async fn run(self: Arc<Self>) {
        let Some(mut rx) = self.jobs.lock().await.take() else { return };
        let mut pending: BTreeMap<i64, bool> = BTreeMap::new();
        let mut last: HashMap<i64, Instant> = HashMap::new();
        let mut not_before: HashMap<i64, (Instant, Duration)> = HashMap::new();
        let mut full_on: HashMap<i64, chrono::NaiveDate> = HashMap::new();
        let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel::<(i64, Synced)>();
        let gap = Duration::from_secs(u64::from(self.cfg.min_sync_gap_secs));
        let limit = usize::try_from(self.cfg.sync_concurrency.max(1)).unwrap_or(1);
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        let mut timer = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                got = rx.recv() => match got {
                    Some(job) => {
                        let e = pending.entry(job.id).or_insert(false);
                        *e |= job.full;
                    }
                    None => return,
                },
                Some((id, outcome)) = done_rx.recv() => {
                    self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id);
                    match outcome {
                        Synced::Failed(_) => {
                            let wait = not_before.get(&id).map_or(BACKOFF_MIN, |(_, w)| (*w * 2).min(BACKOFF_MAX));
                            not_before.insert(id, (Instant::now() + wait, wait));
                            pending.insert(id, false);
                        }
                        _ => {
                            not_before.remove(&id);
                        }
                    }
                }
                _ = timer.tick() => {
                    match self.timer_due(&mut full_on).await {
                        Ok(due) => {
                            for job in due {
                                let e = pending.entry(job.id).or_insert(false);
                                *e |= job.full;
                            }
                        }
                        Err(error) => tracing::warn!(event = "umbrae_timer_failed", %error, "the Umbrae sync timer could not read the spaces"),
                    }
                }
                _ = tick.tick() => {}
            }
            let now = Instant::now();
            let running = self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).len();
            let mut room = limit.saturating_sub(running);
            let ready: Vec<i64> = pending
                .keys()
                .copied()
                .filter(|id| !self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(id))
                .filter(|id| last.get(id).is_none_or(|t| now.duration_since(*t) >= gap))
                .filter(|id| not_before.get(id).is_none_or(|(t, _)| now >= *t))
                .collect();
            for id in ready {
                if room == 0 {
                    break;
                }
                let full = pending.remove(&id).unwrap_or(false);
                room -= 1;
                last.insert(id, now);
                self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id);
                let (this, done) = (Arc::clone(&self), done_tx.clone());
                tokio::spawn(async move {
                    let outcome = match this.sync_one(id, full).await {
                        Ok(o) => o,
                        Err(error) => Synced::Failed(error.to_string()),
                    };
                    let _ = done.send((id, outcome));
                });
            }
        }
    }

    /// The spaces the timer makes due: every space with a live credential
    /// not synced for 10 minutes, and the day's full re-syncs.
    async fn timer_due(&self, full_on: &mut HashMap<i64, chrono::NaiveDate>) -> Result<Vec<Job>, sqlx::Error> {
        type Row = (i64, Option<DateTime<Utc>>, String, bool);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id, synced_at, kind, takendown_repos FROM private_spaces WHERE NOT deleted AND NOT pending AND sealed_cred IS NOT NULL AND cred_expires > now()",
        )
        .fetch_all(&self.pool)
        .await?;
        let now = Utc::now();
        let today = now.date_naive();
        let secs_today = i64::from(chrono::Timelike::num_seconds_from_midnight(&now.time()));
        let mut out = Vec::new();
        let every = i64::from(self.cfg.communities.full_sync_days.max(1));
        let day = i64::from(chrono::Datelike::num_days_from_ce(&today));
        for (id, synced_at, kind, takendown) in rows {
            // Each space's slot in the day, from its id.
            let hash = u64::from_le_bytes(blake3::hash(&id.to_le_bytes()).as_bytes()[..8].try_into().unwrap_or([0; 8]));
            let slot = i64::try_from(hash % 86_400).unwrap_or(0);
            // A community's full re-sync every `full_sync_days`, on its own
            // day (umbrae-communities design §10); a space whose host took
            // a record down, every day until a full sync has none (Umbrae
            // v0.9.0: op replay never learns of one).
            let its_day = takendown || kind != "community" || (day + i64::try_from(hash % 1024).unwrap_or(0)) % every == 0;
            let full = its_day && secs_today >= slot && full_on.get(&id) != Some(&today);
            if full {
                full_on.insert(id, today);
                out.push(Job { id, full: true });
            } else if synced_at.is_none_or(|t| now - t >= TimeDelta::from_std(TIMER).unwrap_or(TimeDelta::MAX)) {
                out.push(Job { id, full: false });
            }
        }
        Ok(out)
    }
}

/// The row of a space for its URI: its id, creating it pending when new.
/// `in_flight` is raised in the same statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn claim_row(conn: &mut PgConnection, uri: &str, authority: &str, kind: Kind) -> Result<(i64, bool, Option<Vec<u8>>), sqlx::Error> {
    let row = sqlx::query(
        "INSERT INTO private_spaces (uri, authority, kind, pending, in_flight) VALUES ($1, $2, $3, true, 1) \
         ON CONFLICT (uri) DO UPDATE SET in_flight = private_spaces.in_flight + 1 \
         RETURNING id, (xmax = 0) AS created, sealed_notify",
    )
    .bind(uri)
    .bind(authority)
    .bind(kind.word())
    .fetch_one(conn)
    .await?;
    Ok((row.get("id"), row.get("created"), row.get("sealed_notify")))
}
