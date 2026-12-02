//! Umbrae private accounts at their serving app (umbrae-private-accounts
//! v1): the registered owners, `checkAccess` on a private space, register
//! and renewal, the rules checked live, follow requests, the read surface
//! and the owner's notifications.
//!
//! - **Only bypass:** the moderation paths (`duty`). Nothing here reads the
//!   hidden-post readers, so moderators get no `write`, are never followers
//!   and never appear in requests or `getAccess`.
//! - **Fail closed:** an input not known admits nobody (`decide`), and a
//!   viewer who doesn't pass gets the same answer as for nothing there.
//! - Logs carry outcome words only, never a DID or URI.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae::private::{PrivateInputs, PrivateRead, Unfollowed, can_view_private, follow_approved_shown, follow_request_shown, notification_shown, private_read};
use umbrae::{Tri, ViewContext};
use umbrae_core::drisl;
use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae_lexicons::{PrivateRecord, PublicUri, Rule, Rules};
use umbrae_sync::{Checked, Notify, SyncError, SyncedRecord};

use super::communities::Answer;
use super::context::{Ctx, SERVE_AGE};
use super::delegations::Entry;
use super::engine::{Refused, RowOut};
use super::private_accounts as pa;
use super::private_threads::{Batch, Cand, PaGate, PaPostgate};
use super::{Held, Kind, Umbrae, unix_now};
use crate::hydration::ts;

/// A page at most, and by default.
pub(crate) const MAX_PAGE: u32 = 100;
pub(crate) const DEFAULT_PAGE: u32 = 50;
/// `getRecords` takes this many URIs at most.
pub(crate) const MAX_URIS: usize = 25;
/// `getAdmitting` takes this many actors at most.
pub(crate) const MAX_ACTORS: usize = 100;

/// Why a private-account call was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The actor isn't a private account served here, or the caller isn't
    /// a registered owner (`AccountNotFound`).
    AccountNotFound,
    /// A block either way, or one not known clear (`NotAllowed`).
    NotAllowed,
    /// Missing or not allowed, alike (`RecordNotFound`).
    RecordNotFound,
    /// The private space doesn't exist or fails the policy check.
    SpaceNotFound,
    /// Hidden posts are off, or no client key.
    Unavailable,
    /// The actor blocks the caller (`BlockedByActor`, Umbrae v0.10.8): in
    /// hidden mode for `requestFollow`, by any block for `listRecords`.
    BlockedByActor,
    /// The caller blocks the actor, by any block (`BlockedActor`,
    /// `listRecords`, Umbrae v0.10.8).
    BlockedActor,
}

impl Refusal {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::AccountNotFound => "AccountNotFound",
            Self::NotAllowed => "NotAllowed",
            Self::RecordNotFound => "RecordNotFound",
            Self::SpaceNotFound => "SpaceNotFound",
            Self::Unavailable => "Unavailable",
            Self::BlockedByActor => "BlockedByActor",
            Self::BlockedActor => "BlockedActor",
        }
    }
}

/// An answer, or a refusal.
pub(crate) type Outcome<T> = Result<Result<T, Refusal>, sqlx::Error>;

/// A `listInteractions` page: its records, its block notices (Umbrae
/// v0.10.8) and its cursor.
pub(crate) type Interactions = (Vec<Value>, Vec<Value>, Option<String>);

/// A caller's state for a private account, as `getAccess`, `requestFollow`
/// and `unfollow` answer it: the state word and `following` (Umbrae
/// v0.10.7), true only for an allowed caller that passes
/// `#approvedFollowers`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Access {
    pub state: &'static str,
    pub following: bool,
}

impl Access {
    fn plain(state: &'static str) -> Self {
        Self { state, following: false }
    }

    /// The method's output: `{state, following}`.
    pub(crate) fn body(self) -> Value {
        json!({"state": self.state, "following": self.following})
    }
}

/// A `listRequests` page: its requests and cursor, and on a call without a
/// cursor the departures (Umbrae v0.10.7).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Requests {
    pub requests: Vec<Value>,
    pub cursor: Option<String>,
    pub departures: Option<Vec<Value>>,
}

/// What one request learns, so each pair is decided once.
#[derive(Default)]
pub(crate) struct Memo {
    admits: HashMap<(String, String), bool>,
    blocks: HashMap<(String, String), Tri>,
    farsight: crate::private_tier::farsight_gate::Memo,
    /// Threadgates and postgates read, by the gated post's private URI.
    pub(super) threadgates: HashMap<String, Option<Arc<PaGate>>>,
    pub(super) postgates: HashMap<String, Option<Arc<PaPostgate>>>,
    /// Each owner's rules record, read once.
    rules: HashMap<String, Option<Rules>>,
    /// What an owner's rules need of an account, by `(owner, account)`.
    facts: HashMap<(String, String), Facts>,
    /// Whether a private record is held and not taken down, by its
    /// `at:space` URI, where a page read it ahead.
    pub(super) present: HashMap<String, bool>,
}

impl Memo {
    /// Whether `owner`'s rules are already decided for `viewer`.
    pub(super) fn decided(&self, owner: &str, viewer: &str) -> bool {
        owner == viewer || self.admits.contains_key(&(owner.to_string(), viewer.to_string()))
    }
}

/// What an owner's rules need of one account, for `private_read` (Umbrae
/// v0.10.8): its approval, the follows between them, the owner's lists it's
/// on and its status, each gathered only when a rule needs it.
#[derive(Debug, Clone)]
struct Facts {
    approved: Tri,
    /// `(owner follows it, it follows owner)`.
    follows: Option<(bool, bool)>,
    lists: HashMap<String, bool>,
    active: Tri,
}

fn tri(b: bool) -> Tri {
    if b { Tri::Yes } else { Tri::No }
}

/// A pair as stored in [`Memo`] and [`ReadKnown`]: in order.
fn pair_key(a: &str, b: &str) -> (String, String) {
    if a < b { (a.to_string(), b.to_string()) } else { (b.to_string(), a.to_string()) }
}

/// The inputs and context `private_read` decides one record with: the
/// owner, the facts of the viewer and the author, and the blocks either
/// way between each two of the three (list blocks among them, so
/// `list_blocked` adds nothing). Anything else is `Unknown`.
struct ReadKnown {
    owner: String,
    facts: HashMap<String, Facts>,
    blocks: HashMap<(String, String), Tri>,
}

impl PrivateInputs for ReadKnown {
    fn approved_follower(&self, _owner: &str, did: &str) -> Tri {
        self.facts.get(did).map_or(Tri::Unknown, |f| f.approved)
    }

    fn follows(&self, a: &str, b: &str) -> Tri {
        let (did, owner_first) = if a == self.owner { (b, true) } else if b == self.owner { (a, false) } else { return Tri::Unknown };
        self.facts.get(did).and_then(|f| f.follows).map_or(Tri::Unknown, |(ov, vo)| tri(if owner_first { ov } else { vo }))
    }

    fn on_list(&self, list: &PublicUri, did: &str) -> Tri {
        self.facts.get(did).and_then(|f| f.lists.get(&list.to_string())).map_or(Tri::Unknown, |on| tri(*on))
    }

    fn list_blocked(&self, _a: &str, _b: &str) -> Tri {
        Tri::No
    }
}

impl ViewContext for ReadKnown {
    fn is_active(&self, did: &str) -> Tri {
        self.facts.get(did).map_or(Tri::Unknown, |f| f.active)
    }

    fn blocked(&self, a: &str, b: &str) -> Tri {
        if a == b {
            return Tri::No;
        }
        self.blocks.get(&pair_key(a, b)).copied().unwrap_or(Tri::Unknown)
    }
}

/// One interaction as `listInteractions` serves it.
enum Got {
    Shown(Value),
    /// The block notice, for a reply or quote.
    Blocked(Value),
    Out,
}

/// One held private-space row as served.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct PaRow {
    pub repo: String,
    pub collection: String,
    pub rkey: String,
    pub uri: String,
    pub cid: String,
    pub value: Vec<u8>,
    pub first_at: DateTime<Utc>,
    pub created_at: Option<DateTime<Utc>>,
}

impl PaRow {
    /// Its place in a post list, by `sortAt`.
    fn sort_key(&self) -> super::cursor::Keyset {
        super::serve::sort_key(self.created_at, self.first_at, &self.uri)
    }
}

const ROW: &str = "repo, collection, rkey, uri, cid, value, first_at, created_at";

/// The records a value names, for redacting it in private space `space`:
/// every whole string at any depth that is an `at:space` record URI, or an
/// `at://` URI under the space's owner read as its `at:space` form.
fn named_records(v: &Value, space: &SpaceRef, out: &mut Vec<SpaceRecordUri>) {
    match v {
        Value::String(t) if umbrae_core::uri::is_space_uri(t) => out.extend(SpaceRecordUri::parse(t).ok()),
        Value::String(t) => {
            if let Some(p) = PublicUri::parse(t).filter(|p| p.did == space.authority())
                && let Ok(u) = space.record(&p.did, &p.collection, &p.rkey)
            {
                out.push(u);
            }
        }
        Value::Array(a) => a.iter().for_each(|x| named_records(x, space, out)),
        Value::Object(m) => m.values().for_each(|x| named_records(x, space, out)),
        _ => {}
    }
}

/// The text of a page cursor: `<unix micros>|<key>`.
pub(super) fn cursor_text(at: DateTime<Utc>, key: &str) -> String {
    format!("{}|{key}", at.timestamp_micros())
}

pub(super) fn cursor_parts(text: &str) -> Option<(DateTime<Utc>, String)> {
    let (m, k) = text.split_once('|')?;
    Some((DateTime::from_timestamp_micros(m.parse().ok()?)?, k.to_string()))
}

/// The row of a record in a private space (`row_of` for `Kind::Private`):
/// held as its `pa_*` word when `validate_private_record` counts it
/// (`Checked::Private`), the PDS's policy record as `other`, anything else
/// `invalid`; a refused post, like or repost `withheld`.
pub(crate) fn private_row(record: &SyncedRecord, refused: &Refused) -> RowOut {
    let uri = record.uri.to_string();
    let author = record.uri.author().to_string();
    let (mut checked, mut reply_root, mut reply_parent, mut quote) = match &record.checked {
        Checked::Private(r) => pa::word_of(r),
        // Umbrae v0.9.0: an in-space label, its subject kept as a like's.
        Checked::SpaceLabel(l) => ("space_label", None, l.record().map(ToString::to_string), None),
        Checked::Other => ("other", None, None, None),
        _ => ("invalid", None, None, None),
    };
    let mut created_at = match record.value.get("createdAt") {
        Some(drisl::Value::Text(t)) if checked.starts_with("pa_") => DateTime::parse_from_rfc3339(t).ok().map(|t| t.with_timezone(&Utc)),
        _ => None,
    };
    let mut value = drisl::encode(&drisl::Value::Map(record.value.clone())).unwrap_or_default();
    let record_created_at = created_at;
    if uri.len() > super::engine::MAX_URI {
        checked = "invalid";
        (created_at, reply_root, reply_parent, quote) = (None, None, None, None);
    }
    if matches!(checked, "pa_post" | "pa_like" | "pa_repost") && refused.refuses(&uri, &author) {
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

/// What the rules decision knows for one owner and viewer, gathered before
/// `can_view_private` runs (it is synchronous). Anything not gathered is
/// `Unknown`, and grants nothing.
struct Known {
    viewer: String,
    approved: Tri,
    follows: HashMap<(String, String), bool>,
    lists: HashMap<String, bool>,
    /// A block either way, list blocks included (the stored rows, members'
    /// list blocks, hidden block lists, then Farsight).
    blocked: Tri,
    active: Tri,
}

impl PrivateInputs for Known {
    fn approved_follower(&self, _owner: &str, _viewer: &str) -> Tri {
        self.approved
    }

    fn follows(&self, a: &str, b: &str) -> Tri {
        self.follows.get(&(a.to_string(), b.to_string())).map_or(Tri::Unknown, |f| if *f { Tri::Yes } else { Tri::No })
    }

    fn on_list(&self, list: &PublicUri, _did: &str) -> Tri {
        self.lists.get(&list.to_string()).map_or(Tri::Unknown, |f| if *f { Tri::Yes } else { Tri::No })
    }

    fn list_blocked(&self, _a: &str, _b: &str) -> Tri {
        // `blocked` already covers list blocks.
        if self.blocked == Tri::No { Tri::No } else { self.blocked }
    }
}

impl ViewContext for Known {
    fn is_active(&self, did: &str) -> Tri {
        if did == self.viewer { self.active } else { Tri::Unknown }
    }

    fn blocked(&self, _a: &str, _b: &str) -> Tri {
        self.blocked
    }
}

/// [`Known`] with the owner's own status, which a follower's
/// `follow-approved` notification needs.
struct OwnerToo<'a> {
    known: &'a Known,
    owner: &'a str,
    active: Tri,
}

impl ViewContext for OwnerToo<'_> {
    fn is_active(&self, did: &str) -> Tri {
        if did == self.owner { self.active } else { self.known.is_active(did) }
    }

    fn blocked(&self, a: &str, b: &str) -> Tri {
        self.known.blocked(a, b)
    }
}

/// A private-space row's blob refs, rewritten after its upsert: the blob
/// rows cascade with the record row on delete.
pub(crate) async fn write_blobs(conn: &mut sqlx::PgConnection, space_id: i64, r: &RowOut) -> Result<(), sqlx::Error> {
    if !r.uri.contains(&format!("/{}/", pa::PRIVATE_SPACE_TYPE)) {
        return Ok(());
    }
    sqlx::query("DELETE FROM private_umbrae_private_blobs WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .execute(&mut *conn)
        .await?;
    if !r.checked.starts_with("pa_") {
        return Ok(());
    }
    let Ok(v) = drisl::decode(&r.value) else { return Ok(()) };
    let refs = super::json::blob_refs(&v);
    if refs.is_empty() {
        return Ok(());
    }
    let (cids, mimes): (Vec<String>, Vec<Option<String>>) = refs.into_iter().unzip();
    sqlx::query(
        "INSERT INTO private_umbrae_private_blobs (space_id, repo, collection, rkey, cid, mime) \
         SELECT $1, $2, $3, $4, c, m FROM unnest($5::text[], $6::text[]) AS u (c, m) ON CONFLICT DO NOTHING",
    )
    .bind(space_id)
    .bind(&r.repo)
    .bind(&r.collection)
    .bind(&r.rkey)
    .bind(&cids)
    .bind(&mimes)
    .execute(conn)
    .await?;
    Ok(())
}

/// An owner's approval, as written in the sync's transaction: its first
/// sighting recorded in Prism's own order (Umbrae v0.10.7) when the row has
/// none, and the approved account's pending request to the owner dropped
/// when the approval counts after any unfollow. Approvals by anyone else
/// drop nothing.
pub(crate) async fn settle_approval(conn: &mut sqlx::PgConnection, space_id: i64, r: &RowOut) -> Result<(), sqlx::Error> {
    if r.checked != "pa_approval" {
        return Ok(());
    }
    let Ok(uri) = SpaceRecordUri::parse(&r.uri) else { return Ok(()) };
    let owner = uri.space().authority();
    if !pa::is_private_space(uri.space()) || r.repo != owner {
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO private_umbrae_approval_sightings (space_id, repo, collection, rkey, seen) \
         VALUES ($1, $2, $3, $4, nextval('private_umbrae_private_order')) ON CONFLICT DO NOTHING",
    )
    .bind(space_id)
    .bind(&r.repo)
    .bind(&r.collection)
    .bind(&r.rkey)
    .execute(&mut *conn)
    .await?;
    let Some(subject) = &r.reply_parent else { return Ok(()) };
    let seen: Option<i64> = sqlx::query_scalar("SELECT seen FROM private_umbrae_approval_sightings WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
        .bind(space_id)
        .bind(&r.repo)
        .bind(&r.collection)
        .bind(&r.rkey)
        .fetch_optional(&mut *conn)
        .await?;
    let unfollowed = unfollow_of(&mut *conn, owner, subject).await?;
    if unfollowed.is_none_or(|u| u.counts(seen.and_then(|s| u64::try_from(s).ok()))) {
        let resolved = sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2").bind(owner).bind(subject).execute(&mut *conn).await?.rows_affected();
        // The follower's `follow-approved` notification: only when a
        // pending request was resolved, never for an approval nobody asked
        // for.
        if resolved > 0 {
            super::private_notifications::follow_row(conn, owner, subject, umbrae::private::NotifyReason::FollowApproved).await?;
        }
    }
    Ok(())
}

/// `account`'s unfollow of `owner` on record (Umbrae v0.10.7), `None` with
/// none.
async fn unfollow_of<'c, E: sqlx::PgExecutor<'c>>(conn: E, owner: &str, account: &str) -> Result<Option<Unfollowed>, sqlx::Error> {
    let row: Option<Option<i64>> =
        sqlx::query_scalar("SELECT requested FROM private_umbrae_unfollows WHERE owner_did = $1 AND account_did = $2").bind(owner).bind(account).fetch_optional(conn).await?;
    Ok(row.map(unfollowed_of))
}

/// A stored `requested` as the library's state: none stands, a negative
/// one (never written) as well.
pub(super) fn unfollowed_of(requested: Option<i64>) -> Unfollowed {
    match requested.and_then(|r| u64::try_from(r).ok()) {
        Some(at) => Unfollowed::Requested(at),
        None => Unfollowed::Standing,
    }
}

/// An owner's held approval rows with their first sightings, as the
/// library takes them.
pub(super) type Sighted = Vec<(SpaceRecordUri, std::collections::BTreeMap<String, drisl::Value>, Option<u64>)>;

pub(super) fn sighted(h: &Held, rows: Vec<(String, Vec<u8>, Option<i64>)>) -> Sighted {
    let owner = h.space.authority();
    rows.into_iter()
        .filter_map(|(rkey, value, seen)| match drisl::decode(&value) {
            Ok(drisl::Value::Map(m)) => Some((h.space.record(owner, pa::APPROVAL, &rkey).ok()?, m, seen.and_then(|s| u64::try_from(s).ok()))),
            _ => None,
        })
        .collect()
}

const SIGHTED: &str = "SELECT r.rkey, r.value, s.seen FROM private_space_records r \
     LEFT JOIN private_umbrae_approval_sightings s ON (s.space_id, s.repo, s.collection, s.rkey) = (r.space_id, r.repo, r.collection, r.rkey) \
     WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'pa_approval'";

/// The approvals naming one account in many spaces, with their first
/// sightings: `(space, repo, rkey, value, seen)`.
const SIGHTED_OF: &str = "SELECT r.space_id, r.repo, r.rkey, r.value, s.seen FROM private_space_records r \
     LEFT JOIN private_umbrae_approval_sightings s ON (s.space_id, s.repo, s.collection, s.rkey) = (r.space_id, r.repo, r.collection, r.rkey) \
     WHERE r.checked = 'pa_approval' AND r.reply_parent = $1 AND r.space_id = ANY($2) AND r.collection = $3";

/// A row of [`SIGHTED_OF`].
type SightedOf = (i64, String, String, Vec<u8>, Option<i64>);

/// What [`Umbrae::admits_many`] decides for one viewer and one owner.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Admitted {
    /// The viewer passes the owner's rules now, as [`Umbrae::admits`].
    pub admits: bool,
    /// `getAccess`' `following` (`umbrae::private::private_following`):
    /// admitted, and by `#approvedFollowers`; never the owner itself.
    pub following: bool,
    /// The owner feeds the viewer's timeline (`umbrae::private::feeds`):
    /// itself, or admitted and followed, as an approved follower or by a
    /// public follow. Decided only when the batch is asked for it.
    pub feeds: bool,
}

/// A stored rules value as the rules: one that fails validation is
/// `Rules::default()`, the owner alone.
fn rules_from(h: &Held, value: &[u8]) -> Rules {
    let Ok(uri) = h.space.record(h.space.authority(), pa::RULES, pa::PRIVATE_SKEY) else { return Rules::default() };
    match drisl::decode(value) {
        Ok(drisl::Value::Map(m)) => match umbrae_lexicons::validate_private_record(&uri, &m) {
            Ok(Some(PrivateRecord::Rules(r))) => r,
            _ => Rules::default(),
        },
        _ => Rules::default(),
    }
}

/// Whether `viewer` is an approved follower of `h`'s owner, from the
/// owner's approvals naming it (`records`), its unfollow on record and,
/// only when neither settles it, its membership of the followers space
/// (`member`): the decision of [`Umbrae::approved`].
fn approved_from(h: &Held, viewer: &str, rules: Option<&Rules>, records: &Sighted, unfollowed: Option<Unfollowed>, member: impl FnOnce() -> Tri) -> Tri {
    let owner = h.space.authority();
    let unfollows: std::collections::BTreeMap<(String, String), Unfollowed> = unfollowed.iter().map(|u| ((owner.to_string(), viewer.to_string()), *u)).collect();
    if umbrae::private::approved_followers_since(&h.space, records.iter().map(|(u, m, s)| (u, m, *s)), &unfollows).contains(viewer) {
        return Tri::Yes;
    }
    if rules.is_some_and(|r| r.approvals_in_space) || unfollowed.is_some() {
        return Tri::No;
    }
    match member() {
        Tri::Yes => Tri::Yes,
        _ => Tri::No,
    }
}

/// The rules that admit: `#approvedFollowers` with no rules record.
fn allow_of(rules: Option<&Rules>) -> Vec<Rule> {
    rules.map_or_else(|| vec![Rule::ApprovedFollowers], |r| r.allow.clone())
}

/// The owner's own lists its rules name, each once.
fn lists_of(owner: &str, allow: &[Rule]) -> Vec<String> {
    let mut lists: Vec<String> = allow.iter().filter_map(|r| if let Rule::List(l) = r && l.did == owner { Some(l.to_string()) } else { None }).collect();
    lists.sort_unstable();
    lists.dedup();
    lists
}

impl Umbrae {
    /// The live switch `umbrae.private_accounts.enabled`; off until the
    /// live settings are handed over.
    pub(crate) fn private_on(&self) -> bool {
        self.live.get().is_some_and(|l| l.load().umbrae_private_accounts_enabled)
    }

    /// Whether `did` is registered here as a private account.
    pub(crate) fn is_private_owner(&self, did: &str) -> bool {
        self.private_owners.load().contains(did)
    }

    /// Reload the registered owners.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_private(&self) -> Result<usize, sqlx::Error> {
        let dids: HashSet<String> = sqlx::query_scalar::<_, String>("SELECT did FROM private_umbrae_private_accounts").fetch_all(&self.pool).await?.into_iter().collect();
        let n = dids.len();
        self.private_owners.store(Arc::new(dids));
        Ok(n)
    }

    /// The owner's held private space, when it is served: registered here,
    /// synced within `serve_stale_mins`, its policy naming this app.
    pub(crate) fn private_held(&self, owner: &str) -> Option<Arc<Held>> {
        if !self.is_private_owner(owner) {
            return None;
        }
        let space = umbrae::space::private_space(owner).ok()?;
        let h = self.held_space(&space.to_string()).filter(|h| h.kind == Kind::Private)?;
        self.private_served(&h, &self.own_ref(), Utc::now()).then_some(h)
    }

    /// Whether a held private space is served now: its policy names this
    /// app (`own`), it isn't deleted, and it synced within
    /// `serve_stale_mins`.
    fn private_served(&self, h: &Held, own: &str, now: DateTime<Utc>) -> bool {
        let sound = h.state.policy.as_ref().is_some_and(|p| umbrae::space::check_private_policy(&h.space, own, p).is_ok());
        sound && !h.state.deleted && h.live(self.cfg.serve_stale_mins, now)
    }

    /// [`Self::private_held`] for many owners in one pass over the held
    /// spaces, by owner.
    pub(crate) fn private_held_many(&self, owners: &HashSet<&str>) -> HashMap<String, Arc<Held>> {
        let (own, now) = (self.own_ref(), Utc::now());
        let registered = self.private_owners.load();
        self.all_held()
            .values()
            .filter(|h| h.kind == Kind::Private && pa::is_private_space(&h.space))
            .filter(|h| owners.contains(h.space.authority()) && registered.contains(h.space.authority()) && self.private_served(h, &own, now))
            .map(|h| (h.space.authority().to_string(), Arc::clone(h)))
            .collect()
    }

    /// The owner's rules record, `None` with none; one that fails
    /// validation is `Rules::default()`, the owner alone.
    async fn rules_of(&self, h: &Held) -> Result<Option<Rules>, sqlx::Error> {
        let value: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked IN ('pa_rules', 'invalid')")
            .bind(h.id)
            .bind(h.space.authority())
            .bind(pa::RULES)
            .bind(pa::PRIVATE_SKEY)
            .fetch_optional(&self.pool)
            .await?;
        Ok(value.map(|v| rules_from(h, &v)))
    }

    /// Whether `viewer` is an approved follower of `owner` (Umbrae v0.9.1):
    /// an approval naming it among the owner's approvals in its served
    /// private space that counts after any unfollow of the viewer's
    /// (`approved_followers_since`, Umbrae v0.10.7). While the rules lack
    /// `approvalsInSpace`, a reading member of the owner's followers space
    /// counts too ([`Umbrae::followers_member`]), unless it has an unfollow
    /// on record; with the marker, the followers space is ignored.
    ///
    /// # Errors
    ///
    /// Database errors.
    async fn approved(&self, h: &Held, viewer: &str, rules: Option<&Rules>) -> Result<Tri, sqlx::Error> {
        let owner = h.space.authority();
        let rows: Vec<(String, Vec<u8>, Option<i64>)> =
            sqlx::query_as(&format!("{SIGHTED} AND r.reply_parent = $4")).bind(h.id).bind(owner).bind(pa::APPROVAL).bind(viewer).fetch_all(&self.pool).await?;
        let records = sighted(h, rows);
        let unfollowed = unfollow_of(&self.pool, owner, viewer).await?;
        Ok(approved_from(h, viewer, rules, &records, unfollowed, || self.followers_member(owner, viewer)))
    }

    /// Whether `viewer` is a reading member of `owner`'s followers space,
    /// held and sound: the 0.8.1 approved followers, for owners whose rules
    /// lack `approvalsInSpace`. The last synced list counts while a
    /// successful sync confirmed it within
    /// `private_accounts.followers_stale_hours`; past that it admits nobody,
    /// in `checkAccess` and every read alike.
    fn followers_member(&self, owner: &str, viewer: &str) -> Tri {
        let Ok(space) = SpaceRef::new(owner, umbrae::SPACE_TYPE, umbrae_lexicons::FOLLOWERS_SKEY) else { return Tri::Unknown };
        self.held_space(&space.to_string()).map_or(Tri::Unknown, |h| self.followers_read(&h, viewer, Utc::now()))
    }

    /// [`Self::followers_member`] of the held followers space `h`.
    fn followers_read(&self, h: &Held, viewer: &str, now: DateTime<Utc>) -> Tri {
        let window = self.cfg.private_accounts.followers_stale_hours.saturating_mul(60);
        let sound = h.kind == Kind::Group && h.live(window, now) && h.state.policy.as_ref().is_some_and(|p| umbrae::space::check_policy(&h.space, p).is_ok());
        if !sound {
            return Tri::Unknown;
        }
        if h.state.members.get(viewer).is_some_and(|a| a.read) { Tri::Yes } else { Tri::No }
    }

    /// [`Self::followers_member`] for `viewer` and many owners in one pass
    /// over the held spaces, by owner; an owner with no held followers
    /// space is absent, `Unknown`.
    pub(super) fn followers_members(&self, owners: &HashSet<&str>, viewer: &str) -> HashMap<String, Tri> {
        let now = Utc::now();
        self.all_held()
            .values()
            .filter(|h| h.kind != Kind::Labeler && h.space.space_type() == umbrae::SPACE_TYPE && h.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY && owners.contains(h.space.authority()))
            .map(|h| (h.space.authority().to_string(), self.followers_read(h, viewer, now)))
            .collect()
    }

    /// Public follows `(a follows b, b follows a)`.
    pub(crate) async fn follows_between(&self, a: &str, b: &str) -> Result<(bool, bool), sqlx::Error> {
        let sql = format!("SELECT {}, {}", crate::private_tier::schema::follow_edge("$1", "$2"), crate::private_tier::schema::follow_edge("$2", "$1"));
        sqlx::query_as(&sql).bind(a).bind(b).fetch_one(&self.pool).await
    }

    /// A block either way between `a` and `b`: the stored blocks, members'
    /// list blocks and hidden block lists; then, for a non-member side,
    /// Farsight. No answer is `Unknown`.
    pub(crate) async fn blocked_between(&self, a: &str, b: &str, memo: &mut Memo) -> Result<Tri, sqlx::Error> {
        if a == b {
            return Ok(Tri::No);
        }
        let key = pair_key(a, b);
        if let Some(t) = memo.blocks.get(&key) {
            return Ok(*t);
        }
        let ctx = Ctx::load(&self.pool, Some(a), &[b.to_string()], false).await?;
        let mut t = ctx.blocked(a, b);
        if t == Tri::Unknown {
            let checks = self.hydrator.get().and_then(|h| h.farsight()).map(|f| f.checks().clone());
            if let Some(checks) = checks {
                let pair = [(a.to_string(), b.to_string())];
                let not_clear = crate::private_tier::farsight_gate::not_clear(&self.pool, &checks, &memo.farsight, &pair).await?;
                if not_clear.is_empty() {
                    t = Tri::No;
                }
            }
        }
        memo.blocks.insert(key, t);
        Ok(t)
    }

    /// `did`'s account status: its `actors` row, else the writer status
    /// within a day (and a check asked for when there is none).
    pub(crate) async fn active_of(&self, did: &str) -> Result<Tri, sqlx::Error> {
        // A banned account is served to nobody, as a suspended one.
        if self.banned(did) {
            return Ok(Tri::No);
        }
        let status: Option<Option<String>> = sqlx::query_scalar("SELECT account_status FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)").bind(did).fetch_optional(&self.pool).await?;
        if let Some(Some(s)) = status {
            return Ok(if s == "active" { Tri::Yes } else { Tri::No });
        }
        let row: Option<(String, DateTime<Utc>)> = sqlx::query_as("SELECT status, checked_at FROM private_space_writers WHERE did = $1").bind(did).fetch_optional(&self.pool).await?;
        Ok(match row {
            Some((s, at)) if Utc::now() - at <= SERVE_AGE => match s.as_str() {
                "active" => Tri::Yes,
                "unknown" => Tri::Unknown,
                _ => Tri::No,
            },
            _ => {
                self.writers.note(&[did.to_string()]);
                Tri::Unknown
            }
        })
    }

    /// The rules decision for `viewer` on `owner`'s private content, live,
    /// like a block (spec §2), by `can_view_private`. Nothing for an owner
    /// not served here.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admits(&self, owner: &str, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        if owner == viewer {
            return Ok(true);
        }
        let key = (owner.to_string(), viewer.to_string());
        if let Some(t) = memo.admits.get(&key) {
            return Ok(*t);
        }
        let t = self.decide_now(owner, viewer, memo).await?;
        memo.admits.insert(key, t);
        Ok(t)
    }

    async fn decide_now(&self, owner: &str, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(h) = self.private_held(owner) else { return Ok(false) };
        let rules = self.rules_of(&h).await?;
        // The rules first, as if unblocked and active: blocks and status
        // are looked up only when a rule passes.
        let mut k = self.rules_known(&h, rules.as_ref(), viewer).await?;
        if !can_view_private(Some(viewer), owner, rules.as_ref(), &k, &k) {
            return Ok(false);
        }
        k.blocked = self.blocked_between(owner, viewer, memo).await?;
        k.active = self.active_of(viewer).await?;
        Ok(can_view_private(Some(viewer), owner, rules.as_ref(), &k, &k))
    }

    /// What `h`'s owner's rules need of `viewer` (its approval, the follows
    /// between them, the owner's lists it is on), as if unblocked and
    /// active.
    async fn rules_known(&self, h: &Held, rules: Option<&Rules>, viewer: &str) -> Result<Known, sqlx::Error> {
        let owner = h.space.authority();
        let allow: Vec<Rule> = rules.map_or_else(|| vec![Rule::ApprovedFollowers], |r| r.allow.clone());
        let mut k = Known { viewer: viewer.to_string(), approved: Tri::Unknown, follows: HashMap::new(), lists: HashMap::new(), blocked: Tri::No, active: Tri::Yes };
        if allow.contains(&Rule::ApprovedFollowers) {
            k.approved = self.approved(h, viewer, rules).await?;
        }
        if allow.iter().any(|r| matches!(r, Rule::Following | Rule::Mutuals)) {
            let (ov, vo) = self.follows_between(owner, viewer).await?;
            k.follows.insert((owner.to_string(), viewer.to_string()), ov);
            k.follows.insert((viewer.to_string(), owner.to_string()), vo);
        }
        let mut lists: Vec<String> = allow.iter().filter_map(|r| if let Rule::List(l) = r && l.did == owner { Some(l.to_string()) } else { None }).collect();
        lists.sort_unstable();
        lists.dedup();
        for text in lists {
            let on = crate::db::lists::on_list(&self.pool, &text, viewer).await?;
            k.lists.insert(text, on);
        }
        Ok(k)
    }

    /// Whether the owner's `follow-request` notification for `requester`'s
    /// pending request shows (`umbrae::private::follow_request_shown`): the
    /// requester active, and no block either way, list and hidden blocks
    /// among them.
    pub(super) async fn follow_request_ok(&self, owner: &str, requester: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let blocked = self.blocked_between(owner, requester, memo).await?;
        let k = Known { viewer: requester.to_string(), approved: Tri::Unknown, follows: HashMap::new(), lists: HashMap::new(), blocked, active: self.active_of(requester).await? };
        Ok(follow_request_shown(owner, requester, &k, &k))
    }

    /// Whether `follower`'s `follow-approved` notification from `owner`
    /// shows (`umbrae::private::follow_approved_shown`): the owner served
    /// here and active, and the follower `following` now.
    pub(super) async fn follow_approved_ok(&self, owner: &str, follower: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(h) = self.private_held(owner) else { return Ok(false) };
        let rules = self.rules_memo(&h, memo).await?;
        let mut known = self.rules_known(&h, rules.as_ref(), follower).await?;
        known.blocked = self.blocked_between(owner, follower, memo).await?;
        known.active = self.active_of(follower).await?;
        let ctx = OwnerToo { known: &known, owner, active: self.active_of(owner).await? };
        Ok(follow_approved_shown(follower, owner, rules.as_ref(), &known, &ctx))
    }

    /// [`Self::active_of`] for many accounts, in two statements.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(super) async fn active_many(&self, dids: &[String]) -> Result<HashMap<String, Tri>, sqlx::Error> {
        let known: Vec<(String, Option<String>)> =
            sqlx::query_as("SELECT d.did, a.account_status FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(dids).fetch_all(&self.pool).await?;
        let mut out: HashMap<String, Tri> = known.into_iter().filter_map(|(d, s)| s.map(|s| (d, tri(s == "active")))).collect();
        let rest: Vec<String> = dids.iter().filter(|d| !out.contains_key(*d)).cloned().collect();
        if rest.is_empty() {
            return Ok(out);
        }
        let rows: Vec<(String, String, DateTime<Utc>)> = sqlx::query_as("SELECT did, status, checked_at FROM private_space_writers WHERE did = ANY($1)").bind(&rest).fetch_all(&self.pool).await?;
        let now = Utc::now();
        for (did, status, at) in rows {
            if now - at <= SERVE_AGE {
                out.insert(
                    did,
                    match status.as_str() {
                        "active" => Tri::Yes,
                        "unknown" => Tri::Unknown,
                        _ => Tri::No,
                    },
                );
            }
        }
        let unseen: Vec<String> = rest.into_iter().filter(|d| !out.contains_key(d)).collect();
        if !unseen.is_empty() {
            self.writers.note(&unseen);
        }
        Ok(out)
    }

    /// [`Self::admits`] for one viewer and many owners, in a fixed number
    /// of statements however many owners: the owners' rules, their
    /// approvals naming the viewer and its unfollows, the follows either
    /// way, the owners' lists it is on, and for the owners whose rules it
    /// passes, the blocks (stored, list and hidden in one load, then
    /// Farsight for the pairs not known clear) and its status. Each owner is
    /// decided by `can_view_private` as [`Self::decide_now`] decides one,
    /// and remembered in `memo`. An owner not served here admits nobody but
    /// itself.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admits_many(&self, viewer: &str, owners: &[String], feeding: bool, memo: &mut Memo) -> Result<HashMap<String, Admitted>, sqlx::Error> {
        let mut out: HashMap<String, Admitted> = owners.iter().map(|o| (o.clone(), Admitted { admits: o == viewer, following: false, feeds: feeding && o == viewer })).collect();
        let wanted: HashSet<&str> = owners.iter().map(String::as_str).filter(|o| *o != viewer).collect();
        let held = self.private_held_many(&wanted);
        if held.is_empty() {
            return Ok(out);
        }
        let ids: Vec<i64> = held.values().map(|h| h.id).collect();
        let rows: Vec<(i64, String, Vec<u8>)> =
            sqlx::query_as("SELECT space_id, repo, value FROM private_space_records WHERE space_id = ANY($1) AND collection = $2 AND rkey = $3 AND checked IN ('pa_rules', 'invalid')")
                .bind(&ids)
                .bind(pa::RULES)
                .bind(pa::PRIVATE_SKEY)
                .fetch_all(&self.pool)
                .await?;
        let mut rules: HashMap<&str, Rules> = HashMap::new();
        for (owner, h) in &held {
            if let Some((_, _, value)) = rows.iter().find(|(id, repo, _)| *id == h.id && repo == owner) {
                rules.insert(owner.as_str(), rules_from(h, value));
            }
        }
        let allow: HashMap<&str, Vec<Rule>> = held.keys().map(|o| (o.as_str(), allow_of(rules.get(o.as_str())))).collect();
        // Approvals: one read of the rows naming the viewer, one of its
        // unfollows; the followers spaces from memory.
        let approving: Vec<&str> = allow.iter().filter(|(_, a)| a.contains(&Rule::ApprovedFollowers)).map(|(o, _)| *o).collect();
        let mut approved: HashMap<&str, Tri> = HashMap::new();
        if !approving.is_empty() {
            let spaces: Vec<i64> = approving.iter().filter_map(|o| held.get(*o)).map(|h| h.id).collect();
            let rows: Vec<SightedOf> = sqlx::query_as(SIGHTED_OF).bind(viewer).bind(&spaces).bind(pa::APPROVAL).fetch_all(&self.pool).await?;
            let unfollows: HashMap<String, Option<i64>> =
                sqlx::query_as::<_, (String, Option<i64>)>("SELECT owner_did, requested FROM private_umbrae_unfollows WHERE account_did = $1 AND owner_did = ANY($2)")
                    .bind(viewer)
                    .bind(&approving)
                    .fetch_all(&self.pool)
                    .await?
                    .into_iter()
                    .collect();
            let members = self.followers_members(&approving.iter().copied().collect(), viewer);
            for owner in approving.iter().copied() {
                let Some(h) = held.get(owner) else { continue };
                let own: Vec<(String, Vec<u8>, Option<i64>)> = rows.iter().filter(|r| r.0 == h.id && r.1 == owner).map(|r| (r.2.clone(), r.3.clone(), r.4)).collect();
                let unfollowed = unfollows.get(owner).map(|r| unfollowed_of(*r));
                let member = || members.get(owner).copied().unwrap_or(Tri::Unknown);
                approved.insert(owner, approved_from(h, viewer, rules.get(owner), &sighted(h, own), unfollowed, member));
            }
        }
        // Follows either way: `(owner follows viewer, viewer follows owner)`.
        // Public follows only (`follows`); a hidden follow is never read.
        let following: Vec<&str> = allow.iter().filter(|(_, a)| feeding || a.iter().any(|r| matches!(r, Rule::Following | Rule::Mutuals))).map(|(o, _)| *o).collect();
        let mut follows: HashMap<String, (bool, bool)> = HashMap::new();
        if !following.is_empty() {
            let edge = crate::private_tier::schema::follow_edge;
            let sql = format!("SELECT u.d, {}, {} FROM unnest($2::text[]) AS u (d)", edge("u.d", "$1"), edge("$1", "u.d"));
            let rows: Vec<(String, bool, bool)> = sqlx::query_as(&sql).bind(viewer).bind(&following).fetch_all(&self.pool).await?;
            follows = rows.into_iter().map(|(o, ov, vo)| (o, (ov, vo))).collect();
        }
        // The owners' own lists the viewer is on.
        let lists: HashMap<&str, Vec<String>> = allow.iter().map(|(o, a)| (*o, lists_of(o, a))).collect();
        let mut named: Vec<&String> = lists.values().flatten().filter(|l| matches!(crate::db::ids::uri_parts(l), crate::db::ids::UriParts::Whole { .. })).collect();
        named.sort_unstable();
        named.dedup();
        let on: HashSet<String> = if named.is_empty() {
            HashSet::new()
        } else {
            sqlx::query_scalar::<_, String>(
                "SELECT u.l FROM unnest($1::text[]) AS u (l) CROSS JOIN LATERAL ref_of(u.l) k \
                 WHERE k.coll = $3 AND EXISTS (SELECT 1 FROM list_items i WHERE i.author = k.author AND i.list_rkey = k.rkey \
                   AND i.subject = (SELECT s.id FROM dids s WHERE s.did = $2))",
            )
            .bind(&named)
            .bind(viewer)
            .bind(crate::db::ids::COLL_LIST)
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .collect()
        };
        // The rules first, as if unblocked and active.
        let mut known: HashMap<&str, Known> = HashMap::new();
        for owner in held.keys() {
            let mut k = Known { viewer: viewer.to_string(), approved: approved.get(owner.as_str()).copied().unwrap_or(Tri::Unknown), follows: HashMap::new(), lists: HashMap::new(), blocked: Tri::No, active: Tri::Yes };
            if let Some((ov, vo)) = follows.get(owner) {
                k.follows.insert((owner.clone(), viewer.to_string()), *ov);
                k.follows.insert((viewer.to_string(), owner.clone()), *vo);
            }
            for l in lists.get(owner.as_str()).into_iter().flatten() {
                k.lists.insert(l.clone(), on.contains(l));
            }
            if can_view_private(Some(viewer), owner, rules.get(owner.as_str()), &k, &k) {
                known.insert(owner.as_str(), k);
            } else {
                memo.admits.insert((owner.clone(), viewer.to_string()), false);
            }
        }
        if known.is_empty() {
            return Ok(out);
        }
        // Blocks and status, for the owners whose rules pass.
        let passing: Vec<String> = known.keys().map(|o| (*o).to_string()).collect();
        let unsettled: Vec<String> = passing.iter().filter(|o| !memo.blocks.contains_key(&pair_key(o, viewer))).cloned().collect();
        if !unsettled.is_empty() {
            let ctx = Ctx::load(&self.pool, Some(viewer), &unsettled, false).await?;
            let mut blocks: HashMap<&String, Tri> = unsettled.iter().map(|o| (o, ctx.blocked(o, viewer))).collect();
            let unknown: Vec<(String, String)> = blocks.iter().filter(|(_, t)| **t == Tri::Unknown).map(|(o, _)| ((*o).clone(), viewer.to_string())).collect();
            let checks = self.hydrator.get().and_then(|h| h.farsight()).map(|f| f.checks().clone());
            if let Some(checks) = checks.filter(|_| !unknown.is_empty()) {
                let not_clear = crate::private_tier::farsight_gate::not_clear(&self.pool, &checks, &memo.farsight, &unknown).await?;
                for pair in unknown.iter().filter(|p| !not_clear.contains(*p)) {
                    blocks.insert(&pair.0, Tri::No);
                }
            }
            for (o, t) in blocks {
                memo.blocks.insert(pair_key(o, viewer), t);
            }
        }
        let active = self.active_of(viewer).await?;
        for (owner, mut k) in known {
            k.blocked = memo.blocks.get(&pair_key(owner, viewer)).copied().unwrap_or(Tri::Unknown);
            k.active = active;
            let admits = can_view_private(Some(viewer), owner, rules.get(owner), &k, &k);
            memo.admits.insert((owner.to_string(), viewer.to_string()), admits);
            let following = umbrae::private::private_following(Some(viewer), owner, rules.get(owner), &k, &k);
            let feeds = feeding && umbrae::private::feeds(Some(viewer), owner, rules.get(owner), &k, &k);
            out.insert(owner.to_string(), Admitted { admits, following, feeds });
        }
        Ok(out)
    }

    /// [`Self::sees`] with a request's memo of its own: a label's subject.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn sees_private(&self, owner: &str, repo: &str, viewer: &str) -> Result<bool, sqlx::Error> {
        self.sees(owner, repo, viewer, &mut Memo::default()).await
    }

    /// Whether `viewer` sees a record by `repo` in `owner`'s private space:
    /// the viewer passes the owner's rules, and another actor's record also
    /// needs the actor to pass and no block between viewer and actor.
    async fn sees(&self, owner: &str, repo: &str, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        if !self.admits(owner, viewer, memo).await? {
            return Ok(false);
        }
        if repo == owner || repo == viewer {
            return Ok(true);
        }
        // `interaction_counts`: another account's record shows while its
        // author passes the rules too.
        Ok(self.admits(owner, repo, memo).await? && self.blocked_between(viewer, repo, memo).await? == Tri::No)
    }

    /// The owner's rules record, read once per request.
    async fn rules_memo(&self, h: &Held, memo: &mut Memo) -> Result<Option<Rules>, sqlx::Error> {
        let owner = h.space.authority();
        if let Some(r) = memo.rules.get(owner) {
            return Ok(r.clone());
        }
        let r = self.rules_of(h).await?;
        memo.rules.insert(owner.to_string(), r.clone());
        Ok(r)
    }

    /// What the owner's rules need of `did`, gathered as [`Self::decide_now`]
    /// gathers it, once per request.
    async fn facts_of(&self, h: &Held, rules: Option<&Rules>, did: &str, memo: &mut Memo) -> Result<Facts, sqlx::Error> {
        let owner = h.space.authority();
        let key = (owner.to_string(), did.to_string());
        if let Some(f) = memo.facts.get(&key) {
            return Ok(f.clone());
        }
        let allow: Vec<Rule> = rules.map_or_else(|| vec![Rule::ApprovedFollowers], |r| r.allow.clone());
        let mut f = Facts { approved: Tri::Unknown, follows: None, lists: HashMap::new(), active: Tri::Unknown };
        if allow.contains(&Rule::ApprovedFollowers) {
            f.approved = self.approved(h, did, rules).await?;
        }
        if allow.iter().any(|r| matches!(r, Rule::Following | Rule::Mutuals)) {
            f.follows = Some(self.follows_between(owner, did).await?);
        }
        let mut lists: Vec<String> = allow.iter().filter_map(|r| if let Rule::List(l) = r && l.did == owner { Some(l.to_string()) } else { None }).collect();
        lists.sort_unstable();
        lists.dedup();
        for text in lists {
            let on = crate::db::lists::on_list(&self.pool, &text, did).await?;
            f.lists.insert(text, on);
        }
        f.active = self.active_of(did).await?;
        memo.facts.insert(key, f.clone());
        Ok(f)
    }

    /// What `viewer` gets for the held record at `uri` in `h`'s private
    /// space (Umbrae v0.10.8): `umbrae::private::private_read` over the
    /// rules, the viewer's and author's facts and the blocks either way
    /// between owner, viewer and author (stored, list, hidden, then
    /// Farsight). `Blocked` lifts only the block between the viewer and
    /// the record's author.
    pub(super) async fn read_of(&self, h: &Held, uri: &SpaceRecordUri, viewer: &str, memo: &mut Memo) -> Result<PrivateRead, sqlx::Error> {
        let (rules, known) = self.read_known(h, uri, viewer, false, memo).await?;
        Ok(private_read(Some(viewer), uri, rules.as_ref(), &known, &known))
    }

    /// Whether a notification of the held record at `uri` in `h`'s private
    /// space shows to `recipient` now (`umbrae::private::notification_shown`):
    /// not its own record, the author active (the owner included), and
    /// `private_read` showing it the record.
    pub(super) async fn notify_shown(&self, h: &Held, uri: &SpaceRecordUri, recipient: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let (rules, known) = self.read_known(h, uri, recipient, true, memo).await?;
        Ok(notification_shown(recipient, uri, rules.as_ref(), &known, &known))
    }

    /// The rules and inputs [`Self::read_of`] decides with; with
    /// `owner_too`, the owner's own status as well.
    async fn read_known(&self, h: &Held, uri: &SpaceRecordUri, viewer: &str, owner_too: bool, memo: &mut Memo) -> Result<(Option<Rules>, ReadKnown), sqlx::Error> {
        let owner = h.space.authority();
        let author = uri.author();
        let rules = self.rules_memo(h, memo).await?;
        let mut facts = HashMap::new();
        for did in [viewer, author] {
            if did != owner && !facts.contains_key(did) {
                facts.insert(did.to_string(), self.facts_of(h, rules.as_ref(), did, memo).await?);
            }
        }
        if owner_too {
            // The owner passes its own rules; only its status is asked.
            let key = (owner.to_string(), owner.to_string());
            let own = match memo.facts.get(&key) {
                Some(f) => f.clone(),
                None => {
                    let f = Facts { approved: Tri::Unknown, follows: None, lists: HashMap::new(), active: self.active_of(owner).await? };
                    memo.facts.insert(key, f.clone());
                    f
                }
            };
            facts.insert(owner.to_string(), own);
        }
        let mut blocks = HashMap::new();
        for (a, b) in [(owner, viewer), (owner, author), (viewer, author)] {
            if a != b {
                blocks.insert(pair_key(a, b), self.blocked_between(a, b, memo).await?);
            }
        }
        Ok((rules, ReadKnown { owner: owner.to_string(), facts, blocks }))
    }

    /// The block notice for `uri` by `author` to `viewer`, which way the
    /// block runs where Prism knows it.
    async fn notice(&self, uri: &str, author: &str, viewer: &str) -> Result<Value, sqlx::Error> {
        let ctx = Ctx::load(&self.pool, Some(viewer), &[author.to_string()], false).await?;
        Ok(super::serve::blocked_post(uri, author, ctx.blocks(author, viewer), ctx.blocks(viewer, author)))
    }

    /// `checkAccess` on a private space (spec §3), asked by its authority.
    pub(crate) async fn check_private_access(&self, space: &SpaceRef, repo: Option<&str>, client_id: Option<&str>) -> (Answer, &'static str) {
        if !pa::is_private_space(space) || !self.is_private_owner(space.authority()) {
            return (Answer::NONE, "not_registered");
        }
        match repo {
            None => {
                let own = client_id.is_some() && client_id.map(str::to_string) == self.own_client_id();
                if own { (Answer::READ, "own_client") } else { (Answer::NONE, "other_client") }
            }
            Some(r) => match self.admits(space.authority(), r, &mut Memo::default()).await {
                Ok(true) => (Answer { read: false, write: true }, "passes"),
                Ok(false) => (Answer::NONE, "not_passing"),
                Err(_) => (Answer::NONE, "error"),
            },
        }
    }

    /// Prism's own credential for `owner`'s private space, synced at once.
    /// `Ok(false)` when the host refused it, or a held policy names another
    /// app.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn sync_private(&self, owner: &str) -> Result<bool, sqlx::Error> {
        if !self.hidden || !self.is_private_owner(owner) {
            return Ok(false);
        }
        let Ok(space) = umbrae::space::private_space(owner) else { return Ok(false) };
        let uri = space.to_string();
        let own = self.own_ref();
        if let Some(h) = self.held_space(&uri)
            && h.state.policy.as_ref().is_some_and(|p| umbrae::space::check_private_policy(&space, &own, p).is_err())
        {
            return Ok(false);
        }
        let mut conn = self.pool.acquire().await?;
        let (id, _, sealed) = super::engine::claim_row(&mut conn, &uri, owner, Kind::Private).await?;
        drop(conn);
        let token = self.notify_token(id, sealed.as_deref()).await?;
        let notify = Notify { endpoint: self.notify_endpoint(), token: token.clone() };
        match self.authorize_app(&space, &notify).await {
            Ok(cred) => {
                let id = self.store_credential(id, &uri, owner, Kind::Private, &cred, &token).await?;
                self.sync_now(id).await;
                Ok(true)
            }
            Err(SyncError::Xrpc { ref error, .. }) if error.as_str() == "SpaceDeleted" => {
                self.delete_space(id).await?;
                Ok(false)
            }
            Err(e) => {
                self.settle_app_failure(id).await?;
                tracing::debug!(event = "umbrae_private_space_refused", outcome = if e.is_space_not_found() { "not_found" } else { "failed" }, "a private space was not authorized");
                Ok(false)
            }
        }
    }

    /// `tools.umbrae.private.register`: the owner recorded, Prism's own
    /// credential for its private space (one retry after a second on a
    /// refusal), and the followers delegation exchanged when given. Returns
    /// the followers status word, or `none`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn register_private(self: &Arc<Self>, owner: &str, followers: Option<&str>) -> Outcome<&'static str> {
        if !self.hidden || self.client.is_none() {
            return Ok(Err(Refusal::Unavailable));
        }
        sqlx::query("INSERT INTO private_umbrae_private_accounts (did) VALUES ($1) ON CONFLICT (did) DO NOTHING").bind(owner).execute(&self.pool).await?;
        self.load_private().await?;
        let word = match followers {
            Some(token) => {
                let Ok(space) = SpaceRef::new(owner, umbrae::SPACE_TYPE, umbrae_lexicons::FOLLOWERS_SKEY) else { return Ok(Err(Refusal::AccountNotFound)) };
                let status = Arc::clone(self).one(owner.to_string(), Entry { space: space.to_string(), token: token.to_string() }).await;
                // Synced now, so approvals already made count at once.
                if status == super::delegations::Status::Ok
                    && let Some(id) = sqlx::query_scalar::<_, i64>("SELECT id FROM private_spaces WHERE uri = $1 AND NOT pending").bind(space.to_string()).fetch_optional(&self.pool).await?
                {
                    self.sync_now(id).await;
                }
                status.word()
            }
            None => "none",
        };
        let mut synced = self.sync_private(owner).await?;
        if !synced {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            synced = self.sync_private(owner).await?;
        }
        tracing::info!(event = "umbrae_private_register", outcome = if synced { "ok" } else { "space_not_found" }, followers = word, "a private account registered");
        Ok(if synced { Ok(word) } else { Err(Refusal::SpaceNotFound) })
    }

    /// `tools.umbrae.private.unregister`: everything held for the owner's
    /// private space goes (its approvals' sightings with it), its requests
    /// and the unfollows of it; its followers space stays.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn unregister_private(&self, owner: &str) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM private_umbrae_private_accounts WHERE did = $1").bind(owner).execute(&self.pool).await?;
        sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1").bind(owner).execute(&self.pool).await?;
        sqlx::query("DELETE FROM private_umbrae_unfollows WHERE owner_did = $1").bind(owner).execute(&self.pool).await?;
        sqlx::query("DELETE FROM private_umbrae_follow_notes WHERE owner_did = $1").bind(owner).execute(&self.pool).await?;
        self.load_private().await?;
        if let Ok(space) = umbrae::space::private_space(owner) {
            let gone: Vec<i64> = sqlx::query_scalar("DELETE FROM private_spaces WHERE uri = $1 RETURNING id").bind(space.to_string()).fetch_all(&self.pool).await?;
            for id in gone {
                self.drop_held(id);
            }
        }
        tracing::info!(event = "umbrae_private_unregister", "a private account unregistered");
        Ok(())
    }

    /// One renewal round: each registered owner's private space whose
    /// credential is due, and each missing one not tried within the retry
    /// window.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn renew_private(&self) -> Result<usize, sqlx::Error> {
        if !self.hidden || !self.private_on() || self.client.is_none() {
            return Ok(0);
        }
        let owners: Vec<String> = self.private_owners.load().iter().cloned().collect();
        let retry = super::communities::retry_after(self.cfg.communities.removal_retry_mins);
        let now = Utc::now();
        let mut n = 0;
        for owner in owners {
            // A banned owner's space is frozen: not renewed.
            if self.banned(&owner) {
                continue;
            }
            let Ok(space) = umbrae::space::private_space(&owner) else { continue };
            let uri = space.to_string();
            type CredRow = (Option<Vec<u8>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>, i64);
            let row: Option<CredRow> =
                sqlx::query_as("SELECT sealed_cred, cred_expires, cred_issued, id FROM private_spaces WHERE uri = $1 AND NOT deleted AND NOT pending").bind(&uri).fetch_optional(&self.pool).await?;
            let due = match &row {
                Some((sealed, expires, issued, id)) => {
                    let live = self.credential(*id, sealed.as_deref()).is_some_and(|c| !c.needs_renewal(unix_now(), 0));
                    super::communities::app_due(live, *expires, *issued, now)
                }
                None => true,
            };
            if !due || (row.is_some() && !self.renew_ready(&uri)) {
                continue;
            }
            {
                let mut tried = self.tried.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if row.is_none() && tried.get(&uri).is_some_and(|t| t.elapsed() < retry) {
                    continue;
                }
                tried.insert(uri.clone(), Instant::now());
            }
            let ok = self.sync_private(&owner).await?;
            if row.is_some() {
                self.renew_settled(&uri, ok, row.as_ref().and_then(|r| r.1), "private");
            }
            if ok {
                n += 1;
            }
        }
        Ok(n)
    }

    /// Whether `caller` follows `owner` (Umbrae v0.10.7's `following`): it
    /// passes the owner's rules now, the rules hold `#approvedFollowers` (as
    /// with no rules record), and it passes that rule.
    async fn following(&self, owner: &str, caller: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(h) = self.private_held(owner) else { return Ok(false) };
        let rules = self.rules_of(&h).await?;
        if !rules.as_ref().is_none_or(|r| r.allow.contains(&Rule::ApprovedFollowers)) {
            return Ok(false);
        }
        Ok(self.approved(&h, caller, rules.as_ref()).await? == Tri::Yes && self.admits(owner, caller, memo).await?)
    }

    /// The caller's state for `actor` once blocks are settled: `allowed`
    /// (with `following`), `requested` for a pending request, or `none`.
    async fn state_of(&self, caller: &str, actor: &str, memo: &mut Memo) -> Result<Access, sqlx::Error> {
        if self.admits(actor, caller, memo).await? {
            return Ok(Access { state: "allowed", following: self.following(actor, caller, memo).await? });
        }
        let requested: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2)").bind(actor).bind(caller).fetch_one(&self.pool).await?;
        Ok(Access::plain(if requested { "requested" } else { "none" }))
    }

    /// `requestFollow`: `allowed` and following for a caller that follows
    /// already, and `allowed` for the owner; otherwise the request is taken,
    /// even from a caller the owner's other rules admit (Umbrae v0.10.7),
    /// and an unfollow of the caller's on record moves to this request in
    /// Prism's order, in the same transaction. `AccountNotFound` for an
    /// actor not private here, `NotAllowed` for a block either way or one
    /// not known clear; `BlockedByActor` from an account the owner blocks in
    /// hidden mode, with nothing stored (Umbrae v0.10.8).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn request_follow(&self, caller: &str, actor: &str) -> Outcome<Access> {
        if !self.is_private_owner(actor) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        if caller == actor {
            return Ok(Ok(Access::plain("allowed")));
        }
        // A hidden block is told to the blocked caller, as a public one is.
        if super::blocklists::hides(&self.pool, actor, caller).await? {
            return Ok(Err(Refusal::BlockedByActor));
        }
        let mut memo = Memo::default();
        if self.blocked_between(actor, caller, &mut memo).await? != Tri::No {
            return Ok(Err(Refusal::NotAllowed));
        }
        if self.following(actor, caller, &mut memo).await? {
            return Ok(Ok(Access { state: "allowed", following: true }));
        }
        let mut tx = self.pool.begin().await?;
        let taken = sqlx::query("INSERT INTO private_umbrae_follow_requests (owner_did, requester_did) VALUES ($1, $2) ON CONFLICT DO NOTHING").bind(actor).bind(caller).execute(&mut *tx).await?.rows_affected();
        // The owner's `follow-request` notification, at this request.
        if taken > 0 {
            super::private_notifications::follow_row(&mut tx, actor, caller, umbrae::private::NotifyReason::FollowRequest).await?;
        }
        // A standing unfollow ends at this request; one already ended keeps
        // its earlier point, so approvals seen since still count.
        sqlx::query("UPDATE private_umbrae_unfollows SET requested = nextval('private_umbrae_private_order'), updated_at = now() WHERE owner_did = $1 AND account_did = $2 AND requested IS NULL")
            .bind(actor)
            .bind(caller)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        let mut memo = Memo::default();
        let state = if self.admits(actor, caller, &mut memo).await? { "allowed" } else { "requested" };
        Ok(Ok(Access::plain(state)))
    }

    /// `withdrawRequest`: the caller's request to `actor`, and for an owner,
    /// `actor`'s request to it (a dismissal). Withdrawing its own request
    /// that was still pending makes the caller's unfollow of `actor` stand
    /// again (Umbrae v0.10.7); a dismissal leaves the requester's unfollow
    /// as it is.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn withdraw_request(&self, caller: &str, actor: &str) -> Outcome<()> {
        if !self.is_private_owner(actor) && !self.is_private_owner(caller) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        let mut tx = self.pool.begin().await?;
        let withdrawn = sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2").bind(actor).bind(caller).execute(&mut *tx).await?.rows_affected();
        if withdrawn > 0 {
            sqlx::query("UPDATE private_umbrae_unfollows SET requested = NULL, updated_at = now() WHERE owner_did = $1 AND account_did = $2").bind(actor).bind(caller).execute(&mut *tx).await?;
        }
        sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2").bind(caller).bind(actor).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Ok(()))
    }

    /// `tools.umbrae.private.unfollow` (Umbrae v0.10.7): from any caller,
    /// blocked or not, even with nothing to undo. The unfollow is recorded
    /// as standing and any pending request dropped, in one transaction; the
    /// answer is the caller's new state, never following, as `getAccess`
    /// answers it: `blocked` for a caller the owner blocks in hidden mode
    /// (Umbrae v0.10.8).
    /// The owner itself records nothing. `AccountNotFound` for an actor not
    /// private here.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn unfollow(&self, caller: &str, actor: &str) -> Outcome<Access> {
        if !self.is_private_owner(actor) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        if caller == actor {
            return Ok(Ok(Access::plain("owner")));
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO private_umbrae_unfollows (owner_did, account_did, requested) VALUES ($1, $2, NULL) \
             ON CONFLICT (owner_did, account_did) DO UPDATE SET requested = NULL, updated_at = now()",
        )
        .bind(actor)
        .bind(caller)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2").bind(actor).bind(caller).execute(&mut *tx).await?;
        tx.commit().await?;
        tracing::info!(event = "umbrae_private_unfollow", "an account unfollowed a private account");
        let state = self.access_of(caller, actor).await?;
        Ok(Ok(Access { following: false, ..state }))
    }

    /// The caller's state for `actor` as `getAccess` and `unfollow` answer
    /// it (Umbrae v0.10.8): `blocked` when `actor` blocks the caller in
    /// hidden mode, `none` for any other block either way (a public block
    /// shows in the public graph), else [`Self::state_of`].
    async fn access_of(&self, caller: &str, actor: &str) -> Result<Access, sqlx::Error> {
        if super::blocklists::hides(&self.pool, actor, caller).await? {
            return Ok(Access::plain("blocked"));
        }
        let mut memo = Memo::default();
        if self.blocked_between(actor, caller, &mut memo).await? == Tri::Yes {
            return Ok(Access::plain("none"));
        }
        self.state_of(caller, actor, &mut memo).await
    }

    /// `listRequests` for a registered owner, newest first; requests from
    /// accounts now approved followers are dropped. A call without a cursor
    /// also gives the departures (Umbrae v0.10.7): per account with an
    /// unfollow on record, the keys of the owner's approvals of it that no
    /// longer count (`departed_approvals`), up to `limit` accounts.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_requests(&self, owner: &str, limit: u32, cursor: Option<&str>) -> Outcome<Requests> {
        if !self.is_private_owner(owner) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        let after = cursor.and_then(cursor_parts);
        let (at, key) = after.map_or((None, String::new()), |(a, k)| (Some(a), k));
        let rows: Vec<(String, DateTime<Utc>, Option<String>)> = sqlx::query_as(
            "SELECT r.requester_did, r.created_at, (SELECT a.handle FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = r.requester_did)) \
             FROM private_umbrae_follow_requests r WHERE r.owner_did = $1 \
               AND ($2::timestamptz IS NULL OR (r.created_at, r.requester_did COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
             ORDER BY r.created_at DESC, r.requester_did COLLATE \"C\" DESC LIMIT $4",
        )
        .bind(owner)
        .bind(at)
        .bind(&key)
        .bind(i64::from(limit) + 1)
        .fetch_all(&self.pool)
        .await?;
        let more = rows.len() > limit as usize;
        let mut out = Vec::new();
        let mut last = None;
        let mut approved = Vec::new();
        let held = self.private_held(owner);
        let rules = match &held {
            Some(h) => self.rules_of(h).await?,
            None => None,
        };
        for (did, at, handle) in rows.into_iter().take(limit as usize) {
            last = Some(cursor_text(at, &did));
            let yes = match &held {
                Some(h) => self.approved(h, &did, rules.as_ref()).await? == Tri::Yes,
                None => false,
            };
            if yes {
                approved.push(did);
                continue;
            }
            // Never listed: a request from an account the owner blocks in
            // hidden mode (one taken before Umbrae v0.10.8).
            if super::blocklists::hides(&self.pool, owner, &did).await? {
                continue;
            }
            let mut item = json!({"did": did, "createdAt": ts(at)});
            if let Some(h) = handle {
                item["handle"] = json!(h);
            }
            out.push(item);
        }
        if !approved.is_empty() {
            sqlx::query("DELETE FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = ANY($2)").bind(owner).bind(&approved).execute(&self.pool).await?;
        }
        let departures = match (&held, cursor) {
            (Some(h), None) => Some(self.departures(h, limit).await?),
            _ => None,
        };
        Ok(Ok(Requests { requests: out, cursor: if more { last } else { None }, departures }))
    }

    /// The owner's approvals that no longer count because of an unfollow,
    /// as `listRequests`' `departures`: `[{did, approvals: [rkey]}]` by DID,
    /// up to `limit` accounts. A hidden-blocked account's departure is
    /// listed like anyone's.
    async fn departures(&self, h: &Held, limit: u32) -> Result<Vec<Value>, sqlx::Error> {
        let owner = h.space.authority();
        let unfollows: Vec<(String, Option<i64>)> = sqlx::query_as("SELECT account_did, requested FROM private_umbrae_unfollows WHERE owner_did = $1").bind(owner).fetch_all(&self.pool).await?;
        if unfollows.is_empty() {
            return Ok(Vec::new());
        }
        let accounts: Vec<&String> = unfollows.iter().map(|(d, _)| d).collect();
        let rows: Vec<(String, Vec<u8>, Option<i64>)> =
            sqlx::query_as(&format!("{SIGHTED} AND r.reply_parent = ANY($4)")).bind(h.id).bind(owner).bind(pa::APPROVAL).bind(&accounts).fetch_all(&self.pool).await?;
        let records = sighted(h, rows);
        let map: std::collections::BTreeMap<(String, String), Unfollowed> = unfollows.iter().map(|(d, r)| ((owner.to_string(), d.clone()), unfollowed_of(*r))).collect();
        let gone = umbrae::private::departed_approvals(&h.space, records.iter().map(|(u, m, s)| (u, m, *s)), &map);
        Ok(gone.into_iter().take(limit as usize).map(|(did, approvals)| json!({"did": did, "approvals": approvals})).collect())
    }

    /// `getAccess`: the caller's state for `actor`, with `following`
    /// (Umbrae v0.10.7); `blocked` only when `actor` blocks the caller in
    /// hidden mode, `none` for any other block (Umbrae v0.10.8), `requested`
    /// only for a pending request.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn get_access(&self, caller: &str, actor: &str) -> Outcome<Access> {
        if !self.is_private_owner(actor) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        if caller == actor {
            return Ok(Ok(Access::plain("owner")));
        }
        Ok(Ok(self.access_of(caller, actor).await?))
    }

    /// `getAdmitting`: of `actors`, in the order given and each once, the
    /// private accounts here the caller may see now, those `getAccess`
    /// answers `owner` or `allowed` for. An actor not private here, one the
    /// rules don't admit the caller to, and one with a block either way of
    /// any kind (or not known clear) are left out alike. Decided in one
    /// batch ([`Self::admits_many`]).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admitting(&self, caller: &str, actors: &[String]) -> Result<Vec<String>, sqlx::Error> {
        let mut seen = HashSet::new();
        let private: Vec<String> = actors.iter().filter(|a| self.is_private_owner(a) && seen.insert(a.as_str())).cloned().collect();
        let got = self.admits_many(caller, &private, false, &mut Memo::default()).await?;
        Ok(private.into_iter().filter(|a| got.get(a).is_some_and(|g| g.admits)).collect())
    }

    /// One served record: `{uri, cid, author, value}` with the value as
    /// stored, and `unavailable` naming each reference into a private space
    /// held here that the viewer can't see.
    async fn item(&self, row: &PaRow, viewer: &str, memo: &mut Memo) -> Result<Option<Value>, sqlx::Error> {
        let Some(value) = super::json::block_to_json_exact(&row.value) else { return Ok(None) };
        self.item_value(&row.uri, &row.cid, &row.repo, &row.collection, value, viewer, memo).await
    }

    /// [`Umbrae::item`] for a record's parts, in-boundary or public. A quote
    /// the quoted private post's postgate detaches for the viewer carries
    /// `detached: true`. A held record's value is served redacted
    /// ([`Umbrae::redact_private`]); `None` when it loses a reference it
    /// can't do without.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn item_value(&self, uri: &str, cid: &str, author: &str, collection: &str, value: Value, viewer: &str, memo: &mut Memo) -> Result<Option<Value>, sqlx::Error> {
        let Some(value) = self.redact_private(uri, value, viewer, memo).await? else { return Ok(None) };
        let mut unavailable: Vec<&str> = Vec::new();
        let slots: [(&str, Option<String>); 4] = match collection {
            pa::POST => [
                ("root", value.pointer("/reply/root/uri").and_then(Value::as_str).map(str::to_string)),
                ("parent", value.pointer("/reply/parent/uri").and_then(Value::as_str).map(str::to_string)),
                ("quote", pa::quoted(&value).map(str::to_string)),
                ("subject", None),
            ],
            pa::LIKE | pa::REPOST => [("root", None), ("parent", None), ("quote", None), ("subject", value.pointer("/subject/uri").and_then(Value::as_str).map(str::to_string))],
            _ => [("root", None), ("parent", None), ("quote", None), ("subject", None)],
        };
        for (slot, uri) in slots {
            let Some(uri) = uri else { continue };
            if !self.reference_visible(&uri, viewer, memo).await? {
                unavailable.push(slot);
            }
        }
        let detached = match pa::quoted(&value).filter(|_| collection == pa::POST && !unavailable.contains(&"quote")) {
            Some(q) => self.quote_detached(uri, author, q, viewer, memo).await?,
            None => false,
        };
        let mut out = json!({"uri": uri, "cid": cid, "author": author, "value": value});
        if !unavailable.is_empty() {
            out["unavailable"] = json!(unavailable);
        }
        if detached {
            out["detached"] = json!(true);
        }
        Ok(Some(out))
    }

    /// A private-space record's value as every private read serves it
    /// (Umbrae v0.11.0): `umbrae::app::redact_private_value` over the value,
    /// each reference it names decided by the read surface now: held here,
    /// and shown to `viewer`. A record not in a private space (a public
    /// interaction) is served as it is. `None` when a reference the record
    /// can't do without goes, or the value isn't a record.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn redact_private(&self, uri: &str, value: Value, viewer: &str, memo: &mut Memo) -> Result<Option<Value>, sqlx::Error> {
        let Some(own) = SpaceRecordUri::parse(uri).ok().filter(|u| pa::is_private_space(u.space())) else { return Ok(Some(value)) };
        let space = own.space().clone();
        let Ok(map) = umbrae_sync::json::to_map(&value) else { return Ok(None) };
        let mut named = Vec::new();
        named_records(&value, &space, &mut named);
        let (mut held, mut visible) = (HashSet::new(), HashSet::new());
        for u in named {
            let key = u.to_string();
            if held.contains(&key) || self.held_row(&u).await?.is_none() {
                continue;
            }
            if self.reference_visible(&key, viewer, memo).await? {
                visible.insert(key.clone());
            }
            held.insert(key);
        }
        let out = umbrae::app::redact_private_value(&map, &space, |u| held.contains(&u.to_string()), |u| visible.contains(&u.to_string()));
        Ok(out.map(|m| super::json::to_json(&drisl::Value::Map(m))))
    }

    /// Whether a reference is visible: anything outside a private space
    /// held here is (the public network answers for it); a private record
    /// held here only when it is held and the viewer sees it.
    async fn reference_visible(&self, uri: &str, viewer: &str, memo: &mut Memo) -> Result<bool, sqlx::Error> {
        let Some(p) = pa::as_private(uri) else { return Ok(true) };
        let owner = p.space().authority().to_string();
        if !self.is_private_owner(&owner) {
            return Ok(true);
        }
        let held = match memo.present.get(&p.to_string()) {
            Some(held) => *held,
            None => self.held_row(&p).await?.is_some(),
        };
        Ok(held && self.sees(&owner, p.author(), viewer, memo).await?)
    }

    /// The held row at `uri` in its owner's served private space.
    async fn held_row(&self, uri: &SpaceRecordUri) -> Result<Option<PaRow>, sqlx::Error> {
        let Some(h) = self.private_held(uri.space().authority()) else { return Ok(None) };
        // The owner's `!takedown` hides it from everyone (Umbrae v0.9.0).
        if h.state.is_taken_down(uri) {
            return Ok(None);
        }
        sqlx::query_as(&format!("SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = ANY($3)"))
            .bind(h.id)
            .bind(uri.to_string())
            .bind(pa::WORDS.map(str::to_string).to_vec())
            .fetch_optional(&self.pool)
            .await
    }

    /// `listRecords`: the owner's records in one collection, newest first:
    /// posts by `(sortAt, uri)`, the others by rkey; the five native
    /// collections only, never the rules or
    /// approvals. Empty alike for nothing there and not allowed. A block
    /// either way with the owner, public, list or hidden, is refused as
    /// `getAuthorFeed` refuses it (Umbrae v0.10.8): `BlockedActor` when the
    /// viewer blocks the owner, else `BlockedByActor`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_private_records(&self, viewer: &str, actor: &str, collection: &str, limit: u32, after: Option<&str>) -> Outcome<(Vec<Value>, Option<String>)> {
        if !self.is_private_owner(actor) {
            return Ok(Err(Refusal::AccountNotFound));
        }
        if viewer != actor {
            let ctx = Ctx::load(&self.pool, Some(viewer), &[actor.to_string()], false).await?;
            if ctx.blocks(viewer, actor) {
                return Ok(Err(Refusal::BlockedActor));
            }
            if ctx.blocks(actor, viewer) {
                return Ok(Err(Refusal::BlockedByActor));
            }
        }
        let empty = Ok(Ok((Vec::new(), None)));
        // The five native collections only: never the rules or approvals.
        let Some(word) = pa::collection_word(collection) else { return empty };
        let Some(h) = self.private_held(actor) else { return empty };
        let mut memo = Memo::default();
        if !self.admits(actor, viewer, &mut memo).await? {
            return empty;
        }
        // Posts run newest first by `(sortAt, uri)`, their cursor that
        // place; other records by rkey. A posts cursor naming no place ends
        // the list.
        let posts = word == "pa_post";
        let rows: Vec<PaRow> = if posts {
            let place = match after {
                Some(a) => match cursor_parts(a) {
                    Some(p) => Some(p),
                    None => return empty,
                },
                None => None,
            };
            let (t, u) = place.map_or_else(|| (i64::MAX, String::new()), |(at, k)| (at.timestamp_millis(), k));
            let sort = super::serve::sort_sql("");
            sqlx::query_as(&format!(
                "SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND checked = $4 \
                   AND ({sort}, uri COLLATE \"C\") < ($5::bigint, $6 COLLATE \"C\") ORDER BY {sort} DESC, uri COLLATE \"C\" DESC LIMIT $7"
            ))
            .bind(h.id)
            .bind(actor)
            .bind(collection)
            .bind(word)
            .bind(t)
            .bind(u)
            .bind(i64::from(limit) + 1)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as(&format!(
                "SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND checked = $4 \
                   AND ($5::text IS NULL OR rkey COLLATE \"C\" < $5 COLLATE \"C\") ORDER BY rkey COLLATE \"C\" DESC LIMIT $6"
            ))
            .bind(h.id)
            .bind(actor)
            .bind(collection)
            .bind(word)
            .bind(after)
            .bind(i64::from(limit) + 1)
            .fetch_all(&self.pool)
            .await?
        };
        let more = rows.len() > limit as usize;
        let mut out = Vec::new();
        let mut last = None;
        for row in rows.iter().take(limit as usize) {
            last = Some(if posts { cursor_text(row.sort_key().at, &row.uri) } else { row.rkey.clone() });
            if SpaceRecordUri::parse(&row.uri).is_ok_and(|u| h.state.is_taken_down(&u)) {
                continue;
            }
            out.extend(self.item(row, viewer, &mut memo).await?);
        }
        Ok(Ok((out, if more { last } else { None })))
    }

    /// `getRecords`: one item per URI (either form), in order, decided by
    /// `private_read` (Umbrae v0.10.8): the record the viewer sees, the
    /// block notice (`tools.umbrae.community.defs#blockedPost`, its
    /// `at:space` URI) where only a block between the viewer and its author
    /// hides it, or `#notFound` with the URI as given, alike for missing and
    /// not allowed.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn get_private_records(&self, viewer: &str, uris: &[String]) -> Result<Value, sqlx::Error> {
        let mut memo = Memo::default();
        let mut records = Vec::new();
        for given in uris {
            let mut found = None;
            if let Some(p) = pa::as_private(given)
                && let Some(h) = self.private_held(p.space().authority())
                && let Some(row) = self.held_row(&p).await?
            {
                match self.read_of(&h, &p, viewer, &mut memo).await? {
                    PrivateRead::Shown => {
                        found = self.item(&row, viewer, &mut memo).await?.map(|mut v| {
                            v["$type"] = json!(pa::RECORD_DEF);
                            v
                        });
                    }
                    PrivateRead::Blocked => found = Some(self.notice(&row.uri, &row.repo, viewer).await?),
                    _ => {}
                }
            }
            records.push(found.unwrap_or_else(|| json!({"$type": pa::NOT_FOUND_DEF, "uri": given})));
        }
        Ok(json!({"records": records}))
    }

    /// `listInteractions`: replies, quotes, likes and reposts of `subject`,
    /// in its owner's private space and, for a record with a public alias,
    /// the stored public ones naming that alias; merged newest first by
    /// `(time, uri)`, each by an actor the viewer may see there. A reply its
    /// root's threadgate gates for the viewer, and a quote the subject's
    /// postgate detaches, are left out. Each is decided by `private_read`
    /// (Umbrae v0.10.8): a reply or quote hidden only by a block between
    /// the viewer and its author is a block notice in the second list, a
    /// like or repost so hidden is left out. Notices count toward `limit`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_private_interactions(&self, viewer: &str, subject: &str, collection: Option<&str>, limit: u32, after: Option<&str>) -> Outcome<Interactions> {
        let not_found = Ok(Err(Refusal::RecordNotFound));
        let Some(p) = pa::as_private(subject) else { return not_found };
        let owner = p.space().authority().to_string();
        let Some(h) = self.private_held(&owner) else { return not_found };
        let mut memo = Memo::default();
        if self.held_row(&p).await?.is_none() || !self.sees(&owner, p.author(), viewer, &mut memo).await? {
            return not_found;
        }
        let words: Vec<String> = match collection {
            None => vec!["pa_post".into(), "pa_like".into(), "pa_repost".into()],
            Some(c) => match pa::collection_word(c) {
                Some(w @ ("pa_post" | "pa_like" | "pa_repost")) => vec![w.to_string()],
                _ => return Ok(Ok((Vec::new(), Vec::new(), None))),
            },
        };
        let forms = pa::forms(&p);
        // The public alias's key in the public index, when it has one.
        let public = match umbrae::space::public_uri(&p) {
            Some(u) => crate::db::ids::whole_key(&self.pool, &u.to_string()).await?,
            None => None,
        };
        let n = limit as usize + 1;
        let mut pos: Option<(DateTime<Utc>, String)> = after.and_then(cursor_parts);
        let mut out = Vec::new();
        let mut blocked = Vec::new();
        // A reply or quote by an account the viewer mutes through a
        // subscribed list is left out, for the viewer only.
        let muted = super::lists::muted_by(&self.pool, viewer).await?;
        // Pages of the merged sources until `limit` items show or every
        // source runs out.
        loop {
            let mut batches: Vec<Batch> = vec![self.inboundary(h.id, &words, &forms, pos.as_ref(), n).await?];
            if let Some(key) = public {
                if words.iter().any(|w| w == "pa_post") {
                    batches.push(self.public_posts(key, pos.as_ref(), n).await?);
                }
                if words.iter().any(|w| w == "pa_like") {
                    batches.push(self.public_marks(false, key, pos.as_ref(), n).await?);
                }
                if words.iter().any(|w| w == "pa_repost") {
                    batches.push(self.public_marks(true, key, pos.as_ref(), n).await?);
                }
            }
            let (cands, floor) = super::private_threads::merge(batches);
            for c in cands {
                if out.len() + blocked.len() >= limit as usize {
                    return Ok(Ok((out, blocked, pos.map(|(a, k)| cursor_text(a, &k)))));
                }
                pos = Some(c.pos());
                if c.collection == pa::POST && muted.contains(&c.author) {
                    continue;
                }
                match self.interaction(&h, &forms, c, viewer, &mut memo).await? {
                    Got::Shown(v) => out.push(v),
                    Got::Blocked(v) => blocked.push(v),
                    Got::Out => {}
                }
            }
            if floor.is_none() {
                return Ok(Ok((out, blocked, None)));
            }
        }
    }

    /// The in-boundary interactions with a record of forms `forms` in the
    /// private space `space_id`, after `pos`: up to `n`, newest first by
    /// `(sortAt, uri)`.
    async fn inboundary(&self, space_id: i64, words: &[String], forms: &[String], pos: Option<&(DateTime<Utc>, String)>, n: usize) -> Result<Batch, sqlx::Error> {
        let (at, key) = pos.map_or((None, String::new()), |(a, k)| (Some(*a), k.clone()));
        // `sortAt` as a time, to the millisecond, beside the public sources'.
        let sort = "date_trunc('milliseconds', LEAST(first_at, COALESCE(created_at, first_at)))";
        let rows: Vec<PaRow> = sqlx::query_as(&format!(
            "SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND checked = ANY($2) AND (reply_parent = ANY($3) OR quote = ANY($3)) \
               AND ($4::timestamptz IS NULL OR ({sort}, uri COLLATE \"C\") < ($4, $5 COLLATE \"C\")) \
             ORDER BY {sort} DESC, uri COLLATE \"C\" DESC LIMIT $6"
        ))
        .bind(space_id)
        .bind(words)
        .bind(forms)
        .bind(at)
        .bind(&key)
        .bind(i64::try_from(n).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await?;
        let last = rows.last().filter(|_| rows.len() >= n).map(|r| (r.sort_key().at, r.uri.clone()));
        let cands = rows
            .into_iter()
            .map(|r| Cand {
                at: r.sort_key().at,
                collection: match r.collection.as_str() {
                    pa::LIKE => pa::LIKE,
                    pa::REPOST => pa::REPOST,
                    _ => pa::POST,
                },
                value: super::json::block_to_json_exact(&r.value),
                uri: r.uri,
                author: r.repo,
                cid: r.cid,
                public: false,
            })
            .collect();
        Ok((cands, last))
    }

    /// One interaction with the record of forms `forms` in `h`'s private
    /// space, decided by `private_read` (a public one as if it were in the
    /// space, by its author at its key), and served when its root's
    /// threadgate doesn't gate it and the subject's postgate doesn't detach
    /// it; a reply or quote hidden only by a block between the viewer and
    /// its author is the block notice. A public copy of the owner's own
    /// record that is also held in its space is left to the held one.
    async fn interaction(&self, h: &Held, forms: &[String], c: Cand, viewer: &str, memo: &mut Memo) -> Result<Got, sqlx::Error> {
        let owner = h.space.authority();
        let Some(value) = c.value else { return Ok(Got::Out) };
        if !c.public
            && let Some(u) = pa::as_private(&c.uri)
            && h.state.is_taken_down(&u)
        {
            return Ok(Got::Out);
        }
        let decided = if c.public {
            c.uri.rsplit('/').next().and_then(|rkey| h.space.record(&c.author, c.collection, rkey).ok())
        } else {
            SpaceRecordUri::parse(&c.uri).ok()
        };
        let Some(decided) = decided else { return Ok(Got::Out) };
        let read = self.read_of(h, &decided, viewer, memo).await?;
        if read == PrivateRead::NotFound || (read == PrivateRead::Blocked && c.collection != pa::POST) {
            return Ok(Got::Out);
        }
        if c.public
            && c.author == owner
            && let Some(own) = pa::as_private(&c.uri)
            && self.held_row(&own).await?.is_some()
        {
            return Ok(Got::Out);
        }
        if c.collection == pa::POST {
            if self.reply_gated(&c.uri, &c.author, &value, viewer, memo).await? {
                return Ok(Got::Out);
            }
            if let Some(q) = pa::quoted(&value).filter(|q| forms.iter().any(|f| f == q))
                && self.quote_detached(&c.uri, &c.author, q, viewer, memo).await?
            {
                return Ok(Got::Out);
            }
        }
        if read == PrivateRead::Blocked {
            return Ok(Got::Blocked(self.notice(&c.uri, &c.author, viewer).await?));
        }
        Ok(self.item_value(&c.uri, &c.cid, &c.author, c.collection, value, viewer, memo).await?.map_or(Got::Out, Got::Shown))
    }

    /// `getBlob`: the space and `mimeType` of blob `cid` of `actor`, when a
    /// private-space record the viewer sees names it.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_blob(&self, viewer: &str, actor: &str, cid: &str) -> Result<Option<(i64, Option<String>)>, sqlx::Error> {
        let rows: Vec<(i64, Option<String>)> =
            sqlx::query_as(
                "SELECT b.space_id, b.mime FROM private_umbrae_private_blobs b \
                 JOIN private_space_records r ON (r.space_id, r.repo, r.collection, r.rkey) = (b.space_id, b.repo, b.collection, b.rkey) \
                 WHERE b.repo = $1 AND b.cid = $2 AND r.checked = ANY($3) LIMIT 20",
            )
            .bind(actor)
            .bind(cid)
            .bind(pa::WORDS.map(str::to_string).to_vec())
            .fetch_all(&self.pool)
            .await?;
        let mut memo = Memo::default();
        for (space_id, mime) in rows {
            let Some(h) = self.held(space_id).filter(|h| h.kind == Kind::Private) else { continue };
            let owner = h.space.authority().to_string();
            if self.private_held(&owner).is_some() && self.sees(&owner, actor, viewer, &mut memo).await? {
                return Ok(Some((space_id, mime)));
            }
        }
        Ok(None)
    }

    /// `listPrivateNotifications`, for an owner: in-boundary replies,
    /// quotes, likes and reposts in its private space by actors who pass
    /// now, and its follow requests, newest first.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_notifications(&self, owner: &str, limit: u32, after: Option<&str>) -> Result<(Vec<Value>, Option<String>), sqlx::Error> {
        let empty = (Vec::new(), None);
        let Some(h) = self.private_held(owner) else { return Ok(empty) };
        let (at, key) = after.and_then(cursor_parts).map_or((None, String::new()), |(a, k)| (Some(a), k));
        let take = i64::from(limit) * 2 + 1;
        let rows: Vec<PaRow> = sqlx::query_as(&format!(
            "SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND repo <> $2 AND checked IN ('pa_post', 'pa_like', 'pa_repost') \
               AND ($3::timestamptz IS NULL OR (first_at, uri COLLATE \"C\") < ($3, $4 COLLATE \"C\")) \
             ORDER BY first_at DESC, uri COLLATE \"C\" DESC LIMIT $5"
        ))
        .bind(h.id)
        .bind(owner)
        .bind(at)
        .bind(&key)
        .bind(take)
        .fetch_all(&self.pool)
        .await?;
        let requests: Vec<(String, DateTime<Utc>)> = sqlx::query_as(
            "SELECT requester_did, created_at FROM private_umbrae_follow_requests WHERE owner_did = $1 \
               AND ($2::timestamptz IS NULL OR (created_at, 'request:' || requester_did COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
             ORDER BY created_at DESC LIMIT $4",
        )
        .bind(owner)
        .bind(at)
        .bind(&key)
        .bind(take)
        .fetch_all(&self.pool)
        .await?;
        // Merged newest first by (time, key), keys compared in byte order.
        let mut all: Vec<(DateTime<Utc>, String, Option<PaRow>)> = rows.into_iter().map(|r| (r.first_at, r.uri.clone(), Some(r))).collect();
        all.extend(requests.into_iter().map(|(d, t)| (t, format!("request:{d}"), None)));
        all.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.as_bytes().cmp(a.1.as_bytes())));
        let more = all.len() > limit as usize;
        let mut memo = Memo::default();
        let mut out = Vec::new();
        let mut last = None;
        // An account the owner mutes through a subscribed list notifies
        // them of nothing (its request stays in `listRequests`).
        let muted = super::lists::muted_by(&self.pool, owner).await?;
        for (t, k, row) in all.into_iter().take(limit as usize) {
            last = Some(cursor_text(t, &k));
            match row {
                None => {
                    let did = k.trim_start_matches("request:");
                    if muted.contains(did) {
                        continue;
                    }
                    out.push(json!({"reason": "request", "author": did, "indexedAt": ts(t)}));
                }
                Some(row) => {
                    if muted.contains(&row.repo) || !self.sees(owner, &row.repo, owner, &mut memo).await? {
                        continue;
                    }
                    let Some(item) = self.item(&row, owner, &mut memo).await? else { continue };
                    let reason = match row.collection.as_str() {
                        pa::LIKE => "like",
                        pa::REPOST => "repost",
                        _ if item.pointer("/value/reply").is_some() => "reply",
                        _ => "quote",
                    };
                    out.push(json!({"reason": reason, "author": row.repo, "record": item, "indexedAt": ts(t)}));
                }
            }
        }
        Ok((out, if more { last } else { None }))
    }

    /// For the hidden profile's `#privateAudience`: the actors of `actors`
    /// whose private rules admit `viewer` here.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_audience(&self, viewer: &str, actors: &[String]) -> Result<HashSet<String>, sqlx::Error> {
        let mut memo = Memo::default();
        let mut out = HashSet::new();
        for a in actors {
            if a != viewer && self.is_private_owner(a) && self.admits(a, viewer, &mut memo).await? {
                out.insert(a.clone());
            }
        }
        Ok(out)
    }
}

/// `tools.umbrae.private.getPostThread` (Umbrae v0.11.0): plain thread
/// assembly in one private space, decided by `private_read` node by node.
///
/// - The anchor is a `#threadPost` the viewer may see, or the block notice
///   where a block alone hides it; anything else is not found.
/// - Parents follow each post's stored `reply.parent`, up to `height`: a
///   held one the viewer may see is a `#threadPost`, one only a block hides
///   the notice, any other held one `#unavailablePost` (the chain goes on
///   above it), one no longer held `#unavailablePost` (the chain stops
///   there), and a public record a `#publicPost`, which ends the chain.
/// - Replies are the held posts whose stored parent is the node, in either
///   form, oldest first, at most 50 per node with `moreReplies`, to `depth`
///   levels; one the viewer may not see is left out with its replies. A
///   public reply is left to the client, unless it has held replies the
///   viewer may see: then it's a `#publicPost` node holding them. Gates are
///   the client's.
impl Umbrae {
    /// The thread around `uri`, `None` when not found for the viewer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn private_thread(&self, viewer: &str, uri: &str, depth: u32, height: u32) -> Result<Option<Value>, sqlx::Error> {
        let Some(p) = pa::as_private(uri) else { return Ok(None) };
        let Some(h) = self.private_held(p.space().authority()) else { return Ok(None) };
        let mut memo = Memo::default();
        let Some(row) = self.held_row(&p).await? else { return Ok(None) };
        if row.collection != pa::POST {
            return Ok(None);
        }
        let mut node = match self.read_of(&h, &p, viewer, &mut memo).await? {
            PrivateRead::Shown => match self.thread_post(&row, viewer, &mut memo).await? {
                Some(post) => thread_node(post),
                None => return Ok(None),
            },
            PrivateRead::Blocked => return Ok(Some(thread_node(self.notice(&row.uri, &row.repo, viewer).await?))),
            _ => return Ok(None),
        };
        // Parents.
        let mut chain: Vec<Value> = Vec::new();
        let mut parent = stored_parent(&row);
        for _ in 0..height {
            let Some(next) = parent.take() else { break };
            let held = match pa::as_private(&next) {
                Some(u) if u.space() == &h.space => self.held_row(&u).await?.map(|r| (u, r)),
                _ => None,
            };
            match held {
                Some((u, r)) => {
                    parent = stored_parent(&r);
                    chain.push(match self.read_of(&h, &u, viewer, &mut memo).await? {
                        PrivateRead::Shown => match self.thread_post(&r, viewer, &mut memo).await? {
                            Some(post) => thread_node(post),
                            None => thread_node(super::app_views::unavailable()),
                        },
                        PrivateRead::Blocked => thread_node(self.notice(&r.uri, &r.repo, viewer).await?),
                        _ => thread_node(super::app_views::unavailable()),
                    });
                }
                // The owner's record no longer held: a placeholder, and the
                // chain stops.
                None if pa::as_private(&next).is_some_and(|u| u.space() == &h.space && umbrae::space::public_uri(&u).is_none()) => {
                    chain.push(thread_node(super::app_views::unavailable()));
                    break;
                }
                // A public record ends the chain.
                None => {
                    let public = if next.starts_with("at://") { next.clone() } else { pa::as_private(&next).and_then(|u| umbrae::space::public_uri(&u)).map_or(next.clone(), |x| x.to_string()) };
                    chain.push(thread_node(json!({"$type": umbrae_lexicons::PRIVATE_PUBLIC_POST, "uri": public})));
                    break;
                }
            }
        }
        let mut above: Option<Value> = None;
        for mut n in chain.into_iter().rev() {
            if let Some(prev) = above.take() {
                n["parent"] = prev;
            }
            above = Some(n);
        }
        if let Some(a) = above {
            node["parent"] = a;
        }
        self.private_replies(&h, &row.uri, false, viewer, depth, &mut node, &mut memo).await?;
        Ok(Some(node))
    }

    /// A shown post as `#threadPost`: its record view, redacted, and
    /// `sortAt`.
    async fn thread_post(&self, row: &PaRow, viewer: &str, memo: &mut Memo) -> Result<Option<Value>, sqlx::Error> {
        let Some(record) = self.item(row, viewer, memo).await? else { return Ok(None) };
        let created = record.pointer("/value/createdAt").and_then(Value::as_str).map(str::to_string);
        Ok(Some(json!({
            "$type": umbrae_lexicons::PRIVATE_THREAD_POST,
            "record": record,
            "sortAt": super::app_views::sort_at(created.as_deref(), row.first_at),
        })))
    }

    /// The replies under `uri` to `depth`, into `node`, oldest first by
    /// `(sortAt, uri)`: the held posts whose stored parent is `uri` in
    /// either form, and, under a held post, each public reply to it that
    /// has held replies the viewer may see, as a `#publicPost` node holding
    /// them (the owner answering a public reply). `public`: `uri` is such a
    /// public reply, whose node holds only held posts.
    #[allow(clippy::too_many_arguments)]
    fn private_replies<'a>(&'a self, h: &'a Held, uri: &'a str, public: bool, viewer: &'a str, depth: u32, node: &'a mut Value, memo: &'a mut Memo) -> futures::future::BoxFuture<'a, Result<(), sqlx::Error>> {
        Box::pin(async move {
            if depth == 0 {
                return Ok(());
            }
            let forms: Vec<String> = if public { vec![uri.to_string()] } else { SpaceRecordUri::parse(uri).map(|u| pa::forms(&u)).unwrap_or_else(|_| vec![uri.to_string()]) };
            let cap = super::app_views::REPLIES_PER_NODE;
            let rows: Vec<PaRow> = sqlx::query_as(&format!(
                "SELECT {ROW} FROM private_space_records WHERE space_id = $1 AND checked = 'pa_post' AND reply_parent = ANY($2) ORDER BY {}, uri COLLATE \"C\" LIMIT $3",
                super::serve::sort_sql("")
            ))
            .bind(h.id)
            .bind(&forms)
            .bind(i64::try_from(cap * 4).unwrap_or(200))
            .fetch_all(&self.pool)
            .await?;
            // Held replies and public ones, merged by `(sortAt, uri)`.
            let mut cands: Vec<(i64, String, Option<PaRow>)> = rows.into_iter().map(|r| (r.sort_key().at.timestamp_millis(), r.uri.clone(), Some(r))).collect();
            // A public reply's own node needs a level below it for its held
            // replies.
            if !public && depth >= 2 {
                cands.extend(self.public_with_held(h, uri, viewer, memo).await?.into_iter().map(|(ms, u)| (ms, u, None)));
                cands.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.as_bytes().cmp(b.1.as_bytes())));
            }
            let mut replies = Vec::new();
            let mut more = false;
            for (_, c_uri, row) in cands {
                let child = match row {
                    Some(r) => {
                        let Ok(u) = SpaceRecordUri::parse(&r.uri) else { continue };
                        if h.state.is_taken_down(&u) || self.read_of(h, &u, viewer, memo).await? != PrivateRead::Shown {
                            continue;
                        }
                        if replies.len() >= cap {
                            more = true;
                            break;
                        }
                        let Some(post) = self.thread_post(&r, viewer, memo).await? else { continue };
                        let mut child = thread_node(post);
                        self.private_replies(h, &r.uri, false, viewer, depth - 1, &mut child, memo).await?;
                        child
                    }
                    None => {
                        let mut child = thread_node(json!({"$type": umbrae_lexicons::PRIVATE_PUBLIC_POST, "uri": c_uri}));
                        self.private_replies(h, &c_uri, true, viewer, depth - 1, &mut child, memo).await?;
                        // Only for the held replies the viewer sees under it.
                        if child["replies"].as_array().is_none_or(Vec::is_empty) {
                            continue;
                        }
                        if replies.len() >= cap {
                            more = true;
                            break;
                        }
                        child
                    }
                };
                replies.push(child);
            }
            node["replies"] = Value::Array(replies);
            if more {
                node["moreReplies"] = json!(true);
            }
            Ok(())
        })
    }

    /// The public replies to the held post `uri` (by its public alias, as
    /// the public index holds them) that have held replies in `h`'s space,
    /// as `(sortAt in Unix milliseconds, uri)`; one moderation hides, or
    /// whose author a block the app knows of stands between with the
    /// viewer, is left out.
    async fn public_with_held(&self, h: &Held, uri: &str, viewer: &str, memo: &mut Memo) -> Result<Vec<(i64, String)>, sqlx::Error> {
        let Some(alias) = pa::as_private(uri).and_then(|u| umbrae::space::public_uri(&u)) else { return Ok(Vec::new()) };
        let Some(key) = crate::db::ids::whole_key(&self.pool, &alias.to_string()).await? else { return Ok(Vec::new()) };
        let p_uri = crate::db::posts::uri_sql("p");
        let rows: Vec<(String, String, i64)> = sqlx::query_as(&format!(
            "SELECT {p_uri}, {}, {} FROM posts p WHERE p.parent_author = $1 AND p.parent_rkey = $3 AND p.parent_coll = $2 \
               AND EXISTS (SELECT 1 FROM private_space_records r WHERE r.space_id = $4 AND r.checked = 'pa_post' AND r.reply_parent = {p_uri}) \
             LIMIT $5",
            crate::db::posts::author_sql("p"),
            super::private_timeline::ms_sql("LEAST(p.created_at, p.indexed_at)"),
        ))
        .bind(key.0)
        .bind(key.1)
        .bind(key.2)
        .bind(h.id)
        .bind(i64::try_from(super::app_views::REPLIES_PER_NODE * 4).unwrap_or(200))
        .fetch_all(&self.pool)
        .await?;
        let items: Vec<(String, String)> = rows.iter().map(|(u, a, _)| (u.clone(), a.clone())).collect();
        let moderated = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for (u, author, ms) in rows {
            if moderated.get(&u).is_some_and(|g| g.is_hidden()) || self.blocked_between(viewer, &author, memo).await? == Tri::Yes {
                continue;
            }
            out.push((ms, u));
        }
        Ok(out)
    }
}

/// A `#threadNode` holding `post`.
fn thread_node(post: Value) -> Value {
    json!({"$type": umbrae_lexicons::PRIVATE_THREAD_NODE, "post": post})
}

/// A held post's stored `reply.parent`.
fn stored_parent(row: &PaRow) -> Option<String> {
    super::json::block_to_json_exact(&row.value)?.pointer("/reply/parent/uri")?.as_str().map(str::to_string)
}
