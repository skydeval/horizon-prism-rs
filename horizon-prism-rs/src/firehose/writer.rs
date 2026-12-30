//! The per-record last-writer-wins write path (design-v2 §5.5), shared by the
//! firehose worker, backfill, `index.requestRecord` and `deadletter replay`.
//!
//! One call covers one stream entry (a commit, possibly many ops) or one
//! backfilled record, in one transaction, with the §6.11.7 lock order:
//! 1. the `ScopeState` read guard, before any pool connection;
//! 2. sorted shared DID locks on the author and on every growth subject;
//! 3. sorted per-URI locks on every URI written;
//! 4. row locks from statements and triggers.
//!
//! Each op runs in its own savepoint (§6.11.6). A deterministic failure is
//! retried in place, then reported as failed; a transient failure aborts the
//! whole call so the entry is retried. In-memory scope changes are applied
//! after commit.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{Connection, PgConnection, PgPool};

use super::classifier::{EcosystemKind, NSID_LISTBLOCK, RecordClass, classify, skip_reason};
use super::feed::{FeedOp, FeedTap, Kind as FeedKind, Outcome as FeedOutcome};
use super::jobs::{self, Depth};
use super::normalize::normalize_record;
use super::records::{GraphRecord, PostRecord, ProfileRecord, RecordError, SubjectRecord, private_subjects};
use super::rows::{self, Cell, Layout, Row, RowKey};
use crate::aggregations::growth::{self, GrowthPlan};
use crate::aggregations::{Admission, AdmissionInput, AdmitRule, PurgeKind, RecordKind, RejectReason, ScopeSets, ScopeState, admit};
use crate::db::ids::{AccountId, COLL_LIKE, COLL_LIST, COLL_POST, COLL_REPOST, Ids, OddTable, Slot, StoredRef, cid_to_db, ref_did, ref_rkey, rev_value, stored_ref};
use crate::db::posts::{FEED_POST, FEED_REPLY, FEED_REPOST, embed_kind};
use crate::db::records;
use crate::db::tombstones::{self, Put};
use crate::db::locks::{lock_dids_shared, lock_uris, uri_author};
use crate::hydration::normalize::is_private_uri;
use crate::private_tier::{IngestError, PrivateDelete, PrivateOp, PrivateTier, PublicNotify, QuoteRef};
use crate::subscriptions::applier::Applier;
use crate::subscriptions::copy;
use crate::subscriptions::fetch::{NSID_LIST, NSID_LISTITEM};
use crate::subscriptions::references::{Budget, rederive_block};

/// The lowest possible TID string: inbound-block rows lose to any real rev
/// under LWW (§5.10).
pub const SENTINEL_REV: &str = "2222222222222";
/// Metric: ops not written because of their class.
pub const METRIC_SKIPPED: &str = "firehose_ops_skipped_total";
/// Metric: LWW skips.
pub const METRIC_LWW_SKIPPED: &str = "lww_skipped";
/// Metric: full-arm ops of Aside copies that were dropped, by relay.
pub const METRIC_ASIDE_DROPPED: &str = "firehose_aside_dropped_total";

/// Metric: transactions whose bulk statements failed, their ops then
/// written one at a time.
pub const METRIC_BULK_FALLBACK: &str = "firehose_bulk_arm_fallback_total";
/// Metric: ops the bulk arm wrote or found unchanged, by table.
pub const METRIC_BULK_OPS: &str = "firehose_bulk_arm_ops_total";
/// `collections.id` of `app.bsky.graph.follow`.
const COLL_FOLLOW: i16 = 4;

/// Metric: the time a writer lane's transactions spend in each phase.
pub const METRIC_PHASE: &str = "firehose_lane_phase_seconds";

/// A phase of a writer transaction, for [`METRIC_PHASE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Interning ids, before the transaction.
    Ids,
    /// Waiting for a pooled connection and `BEGIN`.
    Acquire,
    /// Advisory locks and the checks after them.
    Locks,
    /// The ops' own statements.
    Ops,
    /// Full indexing's continuity statements.
    Continuity,
    /// `COMMIT`, and its flush.
    Commit,
}

impl Phase {
    pub const ALL: [Self; 6] = [Self::Ids, Self::Acquire, Self::Locks, Self::Ops, Self::Continuity, Self::Commit];

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ids => "ids",
            Self::Acquire => "acquire",
            Self::Locks => "locks",
            Self::Ops => "ops",
            Self::Continuity => "continuity",
            Self::Commit => "commit",
        }
    }
}

/// A transaction's phase clock: each mark records the time since the last.
struct Phases {
    on: bool,
    at: std::time::Instant,
}

impl Phases {
    fn new(on: bool) -> Self {
        Self { on, at: std::time::Instant::now() }
    }

    fn mark(&mut self, phase: Phase) -> std::time::Duration {
        let now = std::time::Instant::now();
        let took = now.duration_since(self.at);
        self.at = now;
        if self.on {
            metrics::histogram!(METRIC_PHASE, "phase" => phase.as_str()).record(took.as_secs_f64());
        }
        took
    }

    /// The connection was acquired and the transaction begun.
    fn acquired(&mut self) {
        let took = self.mark(Phase::Acquire);
        crate::db::pool::record_acquire(took);
    }
}

/// A commit op's action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Create,
    Update,
    Delete,
}

impl Action {
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "create" => Some(Self::Create),
            "update" => Some(Self::Update),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// One op as received.
#[derive(Debug, Clone, PartialEq)]
pub struct RawOp {
    pub action: Action,
    pub collection: String,
    pub rkey: String,
    pub cid: Option<String>,
    pub record: Option<Value>,
}

impl RawOp {
    #[must_use]
    pub fn path(&self) -> String {
        format!("{}/{}", self.collection, self.rkey)
    }
}

/// Per-call options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplyOptions {
    /// Advance `sync_state.applied_rev` for a tracked repo (firehose worker
    /// only, §6.11.3).
    pub advance_applied_rev: bool,
    /// Failed ops of a tracked repo or a `tools.kryphocron.*` path clear the
    /// DID's readiness and enqueue `authz` in this transaction (§6.11.6).
    pub dead_letter_readiness: bool,
    /// In-place attempts for a deterministic failure (`firehose.deterministic_attempts`).
    pub attempts: u32,
    /// The commit comes from the firehose as it happens. Only such a write
    /// generates `subscribed-post` notifications (design-v3 §5.6): backfill,
    /// `requestRecord` and replay would announce history.
    pub live: bool,
    /// Run rule 4's owner-side rules (design-v3 §4.3): the copy rule and
    /// the purpose rule, for a repo that owns a subscribed list. The
    /// firehose, backfill and dead-letter replay set it; `requestRecord`
    /// does not, so what it does for a list owner is the same whether or
    /// not any member subscribes to one of the owner's lists.
    pub subscription_rules: bool,
    /// Which path writes. A `Backfill` write of a record created before
    /// the last fill began writes no notification (public-indexing design
    /// §8.3).
    pub source: WriteSource,
}

/// The write path an [`ApplyOptions`] belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteSource {
    /// The firehose worker.
    Firehose,
    /// `index.requestRecord` and dead-letter replay.
    IndexRequest,
    /// The backfill worker.
    Backfill,
    /// `requestRecord`'s catch-up listing (private posting §3.8). Not live:
    /// private notifications follow the 48 h rule (§4.8).
    CatchUp,
    /// A moderation service's takedown removing Prism's copy of a record.
    /// Its delete leaves no tombstone and moves no rev mark, keeps the
    /// notifications others received (without the record's content) and a
    /// post's own gates, so the record can be fetched again when the
    /// takedown ends.
    Takedown,
    /// Full indexing's history crawl: never notifies, never fans out, and
    /// sends the private tier no notification, whatever a record's age.
    Crawl,
}

/// Where a live copy was read: its stream entry id's milliseconds, and
/// whether its relay reader stamped it with its capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveStream {
    pub ms: i64,
    pub stamped: bool,
}

/// The rev a takedown's delete runs at: the highest valid TID, so every
/// rev-bounded delete removes whatever is stored.
pub const TAKEDOWN_REV: &str = "jzzzzzzzzzzzz";

/// What happened to one op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpOutcome {
    Written,
    /// LWW kept the existing state (older or equal rev, or tombstoned).
    Unchanged,
    /// Under the off rule, a member's post: its reference and its scope
    /// growth were written, and no `posts` row (public-indexing design
    /// §4.1).
    GrowOnly,
    Rejected(&'static str),
    Skipped(&'static str),
    Failed(String),
}

/// An op that failed deterministically after its attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedOp {
    pub index: usize,
    pub action: Action,
    pub path: String,
    pub error: String,
    /// The op could matter to Prism (actionable-warnings design §6.3): an
    /// op that ran SQL, or a malformed one [`invalid_op_matters`] keeps.
    /// The firehose dead-letters only these.
    pub matters: bool,
}

/// The result of one call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApplyReport {
    pub outcomes: Vec<OpOutcome>,
    pub failed: Vec<FailedOp>,
    /// Readiness was cleared and `authz` enqueued (§6.11.6).
    pub readiness_cleared: bool,
    /// The call opened a transaction: false for a commit with nothing to
    /// write (§5.5 "Nothing to write").
    pub transaction: bool,
    /// The commit's thread outline ops (thread outline design §3.1), for a
    /// [`WriteSource::Firehose`] call of a writer with the outline on;
    /// empty otherwise. Collected whatever the ops' outcomes, for every DID.
    pub outline: Vec<crate::thread_outline::ops::Op>,
}

/// A failure that must abort the call and retry it later (§5.3 transient).
#[derive(Debug, thiserror::Error)]
#[error("transient write failure: {message}")]
pub struct Transient {
    message: String,
    /// The database's SQLSTATE, when the database refused.
    code: Option<String>,
}

impl Transient {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into(), code: None }
    }

    /// A failure with the database's SQLSTATE `code`.
    #[must_use]
    pub fn with_code(message: impl Into<String>, code: &str) -> Self {
        Self { message: message.into(), code: Some(code.to_string()) }
    }

    /// The failure, in words.
    #[must_use]
    pub fn into_message(self) -> String {
        self.message
    }

    /// The SQLSTATE of a deadlock (`40P01`) or a serialization failure
    /// (`40001`): another writer's transaction conflicted, and the call can
    /// be retried at once.
    #[must_use]
    pub fn conflict(&self) -> Option<&str> {
        self.code.as_deref().filter(|c| matches!(*c, "40P01" | "40001"))
    }
}

impl From<sqlx::Error> for Transient {
    fn from(e: sqlx::Error) -> Self {
        let code = match &e {
            sqlx::Error::Database(db) => db.code().map(|c| c.to_string()),
            _ => None,
        };
        Self { message: e.to_string(), code }
    }
}

/// An op-level failure.
#[derive(Debug)]
enum OpError {
    Transient(sqlx::Error),
    Deterministic(String),
}

impl From<sqlx::Error> for OpError {
    fn from(e: sqlx::Error) -> Self {
        if is_deterministic(&e) {
            Self::Deterministic(e.to_string())
        } else {
            Self::Transient(e)
        }
    }
}

/// A malformed private record is deterministic (dead-lettered, #235).
impl From<IngestError> for OpError {
    fn from(e: IngestError) -> Self {
        match e {
            IngestError::Db(e) => e.into(),
            IngestError::Malformed(msg) => Self::Deterministic(msg),
        }
    }
}

/// SQLSTATE classes 22 (data exception) and 23 (integrity) are deterministic
/// (§5.3); everything else, including connection loss and 40001, 40P01,
/// 55P03, 57014 and 53200, is transient.
fn is_deterministic(e: &sqlx::Error) -> bool {
    match e {
        sqlx::Error::Database(db) => db
            .code()
            .is_some_and(|c| c.starts_with("22") || c.starts_with("23")),
        _ => false,
    }
}

/// The typed body of an upsert.
#[derive(Debug, Clone, PartialEq)]
enum Body {
    Post(Box<PostRecord>),
    Like(SubjectRecord),
    Repost(SubjectRecord),
    Follow(GraphRecord),
    Block(GraphRecord),
    Profile(ProfileRecord),
    /// A record of one of the tables design-v3 added (§3.2).
    Row(Row),
    /// A private-tier record; the facade parses it.
    Private,
    /// A threadgate or postgate naming a `postPrivate` URI (private posting
    /// §4.4): the private tier stores it, in every public-indexing mode.
    PrivateGate,
}

/// The op a savepoint attempt runs.
#[derive(Clone, Copy)]
enum OpTarget<'a> {
    /// With a follow's, block's, like's or repost's ids, interned before the
    /// transaction.
    Upsert(&'a Upsert, &'a GrowthPlan, Option<&'a OpIds>),
    /// A member's post under the off rule (public-indexing design §4.1).
    GrowOnly(&'a Upsert, &'a GrowthPlan, Option<&'a OpIds>),
    Delete(&'a Delete),
    /// A follow of a tracked repo that admission rejected, with the reason
    /// (following-audience design §4.2): the old row goes, and a tombstone
    /// at the op's rev refuses any older write of it.
    RejectedFollow(&'a Upsert, &'static str),
    /// An update of a direct block that Rule M rejected, with the
    /// reason (member-blocks-only design §9): the stored row goes, and a
    /// tombstone at the op's rev refuses any older write of it.
    RejectedBlock(&'a Upsert, &'static str),
    /// A public root's gate whose public row is not stored (public-root-
    /// gates design §3.2): the private tier's copy only.
    RootGate(&'a Upsert),
}

#[derive(Debug, Clone, PartialEq)]
struct Upsert {
    uri: String,
    rkey: String,
    cid: String,
    collection: String,
    body: Body,
    input: AdmissionInput,
    record: Value,
    /// The op created the record (not an update).
    created: bool,
    /// The record's `createdAt` as `records::created_at` parses it.
    created_at: DateTime<Utc>,
}

/// A follow's or block's row ids: its key, its subject, and a follow's `via`
/// with its CID as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GraphIds {
    author: AccountId,
    rkey: i64,
    subject: AccountId,
    via: Option<(StoredRef, Option<Vec<u8>>)>,
}

/// A like's or repost's row ids: its key, its subject and `via` as stored,
/// each with its CID as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SubjectIds {
    author: AccountId,
    rkey: i64,
    subject: StoredRef,
    subject_cid: Option<Vec<u8>>,
    via: Option<(StoredRef, Option<Vec<u8>>)>,
}

/// A post's row ids: its key, its references as stored, the accounts it
/// mentions, and its CID and record as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PostIds {
    author: AccountId,
    rkey: i64,
    root: Option<StoredRef>,
    parent: Option<StoredRef>,
    quote: Option<StoredRef>,
    mention_ids: Option<Vec<AccountId>>,
    created_at: DateTime<Utc>,
    cid: Vec<u8>,
    record: Vec<u8>,
}

/// A cell of a keyed v3 row, with its ids.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CellIds {
    /// A cell with no ids.
    Plain,
    Ref(StoredRef),
    Account(AccountId),
    Rkey(i64),
}

/// A keyed v3 row's ids: its key (its rkey, or its collection for a self
/// record; unused for a labeler service), its cells' ids in the row's
/// order, and its CID and record as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RowIds {
    author: AccountId,
    key: i64,
    cells: Vec<CellIds>,
    cid: Vec<u8>,
    record: Option<Vec<u8>>,
}

/// A profile's row ids: its author, and its record as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProfileIds {
    author: AccountId,
    record: Vec<u8>,
}

/// The ids an op's row is written with.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OpIds {
    Graph(GraphIds),
    Subject(SubjectIds),
    Post(Box<PostIds>),
    Row(Box<RowIds>),
    Profile(Box<ProfileIds>),
}

#[derive(Debug, Clone, PartialEq)]
struct Delete {
    uri: String,
    kind: RecordKind,
}

#[derive(Debug, Clone, PartialEq)]
enum Prepared {
    Skip(&'static str),
    Invalid(String),
    Upsert(Box<Upsert>),
    Delete(Delete),
}

impl Prepared {
    fn uri(&self) -> Option<&str> {
        match self {
            Self::Upsert(u) => Some(&u.uri),
            Self::Delete(d) => Some(&d.uri),
            Self::Skip(_) | Self::Invalid(_) => None,
        }
    }
}

fn prepare(repo: &str, op: &RawOp, now: DateTime<Utc>) -> Prepared {
    let class = classify(&op.collection, &op.rkey);
    if let Some(reason) = skip_reason(class) {
        return Prepared::Skip(reason);
    }
    let Some(kind) = class.record_kind() else {
        return Prepared::Skip("unindexed");
    };
    if !proto_blue::syntax::RecordKey::is_valid(&op.rkey) {
        return Prepared::Invalid(format!("invalid rkey {:?}", op.rkey));
    }
    let uri = format!("at://{repo}/{}/{}", op.collection, op.rkey);
    if op.action == Action::Delete {
        return Prepared::Delete(Delete { uri, kind });
    }
    let (Some(record), Some(cid)) = (&op.record, &op.cid) else {
        return Prepared::Invalid("create/update without record or cid".to_string());
    };
    match build_upsert(repo, class, kind, uri, op, cid, record, now) {
        Ok(Some(u)) => Prepared::Upsert(Box::new(u)),
        // A listitem naming a list outside its own repo (§3.2).
        Ok(None) => Prepared::Skip("unindexed"),
        Err(e) => Prepared::Invalid(e.0),
    }
}

/// The thread outline ops of a commit's prepared ops (thread outline design
/// §3.1).
fn outline_from_prepared(repo: &str, rev: &str, ops: &[RawOp], prepared: &[Prepared]) -> Vec<crate::thread_outline::ops::Op> {
    use crate::thread_outline::ops::{Seen, post_ops};
    let seen = prepared.iter().map(|p| match p {
        Prepared::Upsert(u) => match &u.body {
            Body::Post(post) => Seen::Post {
                created: u.created,
                parent: post.reply_parent.as_ref().map(|r| r.uri.as_str()),
                root: post.reply_root.as_ref().map(|r| r.uri.as_str()),
                created_at: u.created_at,
            },
            _ => Seen::Other,
        },
        Prepared::Delete(_) => Seen::Delete,
        Prepared::Invalid(_) => Seen::Invalid,
        Prepared::Skip(_) => Seen::Other,
    });
    post_ops(repo, rev, ops, seen)
}

/// The thread outline ops of one commit, `prepare`d against `now` (the
/// outline's replay, thread outline design §3.3 step 3, N7). Writes nothing.
#[must_use]
pub fn outline_ops(repo: &str, rev: &str, ops: &[RawOp], now: DateTime<Utc>) -> Vec<crate::thread_outline::ops::Op> {
    let prepared: Vec<Prepared> = ops.iter().map(|op| prepare(repo, op, now)).collect();
    outline_from_prepared(repo, rev, ops, &prepared)
}

/// One op's outcome when it runs no SQL, or `None` when it needs the
/// transaction. A skip or a rejection bumps `firehose_ops_skipped_total`
/// here, exactly once. A rejected follow by a tracked repo is counted and
/// still returns `None`: it takes the rejected-follow path (following-audience
/// design §4.2). So does a rejected block update (member-blocks-only design
/// §9).
fn outcome_without_sql(p: &Prepared, a: Option<Admission>, tracked: bool) -> Option<OpOutcome> {
    match (p, a) {
        (Prepared::Skip(reason), _) => {
            metrics::counter!(METRIC_SKIPPED, "reason" => *reason).increment(1);
            Some(OpOutcome::Skipped(reason))
        }
        (Prepared::Invalid(e), _) => Some(OpOutcome::Failed(e.clone())),
        (Prepared::Upsert(u), Some(Admission::Reject(reason))) => {
            metrics::counter!(METRIC_SKIPPED, "reason" => reason.as_str()).increment(1);
            // A takedown's refusal writes nothing: a tombstone would refuse
            // the record's fetch once the takedown ends.
            if reason != RejectReason::TakenDown && ((matches!(u.body, Body::Follow(_)) && tracked) || rejected_block_update(u, reason)) {
                None
            } else {
                Some(OpOutcome::Rejected(reason.as_str()))
            }
        }
        _ => None,
    }
}

/// An update of a direct block that Rule M rejected for having
/// no member side, or because its new subject is a member being removed
/// (member-blocks-only design §9): it takes the rejected-block path, which
/// removes the row its earlier write stored. A create, and an update
/// rejected as `account_deleted`, run no SQL.
fn rejected_block_update(u: &Upsert, reason: RejectReason) -> bool {
    !u.created
        && u.input.kind.is_block()
        && matches!(reason, RejectReason::NoMemberSide | RejectReason::Purging(PurgeKind::MemberRemoved))
}

/// §5.5 "Nothing to write" (firehose throughput design §1.2): the repo is
/// not tracked and owns no subscribed list under rule 4, every op is
/// skipped, invalid or rejected, and no invalid op has a `tools.kryphocron.*`
/// path that would clear readiness. Such a transaction would run nothing
/// but its locks.
fn nothing_to_write(
    prepared: &[Prepared],
    admissions: &[Option<Admission>],
    ops: &[RawOp],
    owner_side: bool,
    tracked: bool,
    options: ApplyOptions,
) -> bool {
    let clears_readiness = options.dead_letter_readiness
        && prepared
            .iter()
            .zip(ops)
            .any(|(p, op)| matches!(p, Prepared::Invalid(_)) && op.path().starts_with("tools.kryphocron."));
    !owner_side
        && !tracked
        && !clears_readiness
        && prepared.iter().zip(admissions).all(|(p, a)| match p {
            Prepared::Skip(_) | Prepared::Invalid(_) => true,
            Prepared::Upsert(u) => matches!(a, Some(Admission::Reject(r)) if !rejected_block_update(u, *r)),
            Prepared::Delete(_) => false,
        })
}

/// The report the transaction would have returned for a commit with nothing
/// to write: the same outcomes, failed ops and skip counters.
fn report_without_writes(
    repo: &str,
    prepared: &[Prepared],
    admissions: &[Option<Admission>],
    ops: &[RawOp],
    sets: &ScopeSets,
    owner_side: bool,
) -> ApplyReport {
    let mut report = ApplyReport::default();
    for (i, (p, op)) in prepared.iter().zip(ops).enumerate() {
        // An untracked repo: every op is decided here.
        let outcome = outcome_without_sql(p, admissions[i], false).unwrap_or_else(|| unreachable!("nothing to write"));
        if let OpOutcome::Failed(error) = &outcome {
            report.failed.push(FailedOp {
                index: i,
                action: op.action,
                path: op.path(),
                error: error.clone(),
                // Decided without SQL: an invalid op.
                matters: invalid_op_matters(repo, op, sets, owner_side),
            });
        }
        report.outcomes.push(outcome);
    }
    report
}

/// Whether a malformed op (`Prepared::Invalid`, no parsed record) could
/// matter to Prism (actionable-warnings design §6.3): its repo is tracked,
/// owns a subscribed list or is in S; its path is the private tier's; or a
/// string in its record names a member. Every admission subject is taken
/// from such a string, so the last test covers rule 2 without the record
/// having to parse.
#[must_use]
pub fn invalid_op_matters(repo: &str, op: &RawOp, sets: &ScopeSets, owner_side: bool) -> bool {
    sets.is_tracked(repo)
        || owner_side
        || sets.in_scope(repo)
        || op.collection.starts_with("tools.kryphocron.")
        || op.record.as_ref().is_some_and(|r| names_member(r, sets))
}

/// Whether any string in `value` is a member's DID, or an `at://` URI whose
/// authority is one.
fn names_member(value: &Value, sets: &ScopeSets) -> bool {
    match value {
        Value::String(s) => {
            let did = s.strip_prefix("at://").map_or(s.as_str(), |rest| rest.split('/').next().unwrap_or_default());
            sets.is_member(did)
        }
        Value::Array(items) => items.iter().any(|v| names_member(v, sets)),
        Value::Object(fields) => fields.values().any(|v| names_member(v, sets)),
        _ => false,
    }
}

/// Whether a commit could make Prism write anything, for a commit the
/// firehose refused (actionable-warnings design §6.2): exactly the
/// opposite of "nothing to write" for the same repo and ops, with the
/// firehose's options, plus any malformed op that could matter. Reads no
/// rev and runs no SQL.
#[must_use]
pub fn commit_matters(repo: &str, ops: &[RawOp], sets: &ScopeSets, now: DateTime<Utc>) -> bool {
    let options = ApplyOptions {
        advance_applied_rev: true,
        dead_letter_readiness: true,
        attempts: 1,
        live: true,
        subscription_rules: true,
        source: WriteSource::Firehose,
    };
    let prepared: Vec<Prepared> = ops.iter().map(|op| prepare(repo, op, now)).collect();
    let admissions: Vec<Option<Admission>> = prepared
        .iter()
        .map(|p| match p {
            Prepared::Upsert(u) => Some(admit(&u.input, sets)),
            _ => None,
        })
        .collect();
    let owner_side = sets.subscribed.tracks(repo);
    let tracked = sets.is_tracked(repo);
    !nothing_to_write(&prepared, &admissions, ops, owner_side, tracked, options)
        || prepared
            .iter()
            .zip(ops)
            .any(|(p, op)| matches!(p, Prepared::Invalid(_)) && invalid_op_matters(repo, op, sets, owner_side))
}

/// Whether `uri` names an `app.bsky.feed.post` (refract-reposts design §1:
/// the restored-subject rule takes reposts of public posts only).
fn is_public_post_uri(uri: &str) -> bool {
    uri.starts_with("at://") && uri.split('/').nth(3) == Some(super::classifier::NSID_POST)
}

/// The author of the `postPrivate` post a gate row names (private posting
/// §4.4): the gate's one admission subject. `None` for any other row,
/// including a gate on a public post.
fn private_gate_subject(row: &Row) -> Option<String> {
    if !matches!(row.table, "threadgates" | "postgates") {
        return None;
    }
    let post = row.reference("post")?;
    if post.split('/').nth(3) != Some(super::classifier::NSID_POST_PRIVATE) {
        return None;
    }
    uri_author(post).map(str::to_string)
}

/// Whether a gate row is a public root's gate (public-root-gates design
/// §3.1): a threadgate whose `post` is an `app.bsky.feed.post` URI in the
/// gate's own repo, with the gate's rkey.
fn is_public_root_gate(row: &Row, repo: &str, rkey: &str) -> bool {
    if row.table != "threadgates" {
        return false;
    }
    let Some(post) = row.reference("post") else {
        return false;
    };
    let mut parts = post.strip_prefix("at://").unwrap_or_default().split('/');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(did), Some(super::classifier::NSID_POST), Some(k), None) if did == repo && k == rkey
    )
}

#[allow(clippy::too_many_arguments)]
fn build_upsert(
    repo: &str,
    class: RecordClass,
    mut kind: RecordKind,
    uri: String,
    op: &RawOp,
    cid: &str,
    record: &Value,
    now: DateTime<Utc>,
) -> Result<Option<Upsert>, RecordError> {
    let normalized = normalize_record(record);
    let mut public_post_subject = false;
    let (body, subjects) = match class {
        RecordClass::Ecosystem(EcosystemKind::Post) => {
            let p = PostRecord::parse(record, now)?;
            let mut subjects = Vec::new();
            for u in [
                p.reply_parent.as_ref().map(|r| r.uri.as_str()),
                p.reply_root.as_ref().map(|r| r.uri.as_str()),
                p.quote_uri.as_deref(),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(a) = uri_author(u)
                    && !subjects.iter().any(|s: &String| s == a)
                {
                    subjects.push(a.to_string());
                }
            }
            (Body::Post(Box::new(p)), subjects)
        }
        RecordClass::Ecosystem(EcosystemKind::Like) => {
            let s = SubjectRecord::parse(record, now)?;
            let subjects = uri_author(&s.subject.uri).map(str::to_string).into_iter().collect();
            public_post_subject = is_public_post_uri(&s.subject.uri);
            (Body::Like(s), subjects)
        }
        RecordClass::Ecosystem(EcosystemKind::Repost) => {
            let s = SubjectRecord::parse(record, now)?;
            let subjects = uri_author(&s.subject.uri).map(str::to_string).into_iter().collect();
            public_post_subject = is_public_post_uri(&s.subject.uri);
            (Body::Repost(s), subjects)
        }
        RecordClass::Ecosystem(EcosystemKind::Follow) => {
            let g = GraphRecord::parse(record, now)?;
            let subjects = vec![g.subject_did.clone()];
            (Body::Follow(g), subjects)
        }
        RecordClass::Ecosystem(EcosystemKind::Block) => {
            let g = GraphRecord::parse(record, now)?;
            let subjects = vec![g.subject_did.clone()];
            (Body::Block(g), subjects)
        }
        RecordClass::Ecosystem(EcosystemKind::Profile) => (Body::Profile(ProfileRecord::parse(record, now)), Vec::new()),
        // The v3 record tables: rule 1 only, so no subjects.
        RecordClass::Ecosystem(other) => match rows::row(other, repo, &op.collection, record, &normalized, now)? {
            // A gate on a private post goes to the private tier, admitted
            // with the post's author as its one subject (rule 3, §4.4).
            Some(row) => match private_gate_subject(&row) {
                Some(author) => {
                    kind = RecordKind::PrivateGate;
                    (Body::PrivateGate, vec![author])
                }
                // A public root's gate: its public row as before, and the
                // private tier's copy (public-root-gates design §3.2).
                None if is_public_root_gate(&row, repo, &op.rkey) => {
                    kind = RecordKind::PublicRootGate;
                    (Body::Row(row), Vec::new())
                }
                None => (Body::Row(row), Vec::new()),
            },
            None => return Ok(None),
        },
        RecordClass::Kryphocron { kind: Some(k), .. } => (Body::Private, private_subjects(k, record)),
        RecordClass::Kryphocron { kind: None, .. } | RecordClass::Unindexed => {
            return Err(RecordError("not an indexed class".to_string()));
        }
    };
    Ok(Some(Upsert {
        rkey: op.rkey.clone(),
        cid: cid.to_string(),
        collection: op.collection.clone(),
        body,
        created: op.action == Action::Create,
        created_at: super::records::created_at(record, now),
        input: AdmissionInput {
            uri: uri.clone(),
            author: repo.to_string(),
            kind,
            subjects,
            public_post_subject,
        },
        uri,
        record: normalized,
    }))
}

/// The canonical gates of a post: the threadgate and postgate in the post
/// author's repo with the post's rkey (design-v3 §3.2), for a public or a
/// `postPrivate` post (private posting §4.4). Empty when `post_uri` is
/// neither.
fn canonical_gates(post_uri: &str) -> Vec<String> {
    let Some((prefix, rkey)) = post_uri.rsplit_once('/') else {
        return Vec::new();
    };
    let Some(repo) = [super::classifier::NSID_POST, super::classifier::NSID_POST_PRIVATE]
        .into_iter()
        .find_map(|nsid| prefix.strip_suffix(nsid).and_then(|p| p.strip_suffix('/')))
    else {
        return Vec::new();
    };
    [super::classifier::NSID_THREADGATE, super::classifier::NSID_POSTGATE]
        .iter()
        .map(|nsid| format!("{repo}/{nsid}/{rkey}"))
        .collect()
}

/// Changes to apply to `ScopeState` after commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct MemoryEffects {
    growth_added: Vec<String>,
    new_member_follow: Option<String>,
    member_follow_removed: Option<String>,
    owners_joined: Vec<String>,
    owners_left: Vec<String>,
    /// A member's list-block references were derived again.
    list_references: bool,
    /// A full trial's record entries, written before the commit.
    trial: Vec<crate::indexing::trial::Entry>,
    /// A full trial's start-mode writes, by table, counted after commit.
    start_writes: Vec<&'static str>,
}

impl MemoryEffects {
    fn merge(&mut self, other: Self) {
        self.list_references |= other.list_references;
        self.trial.extend(other.trial);
        self.start_writes.extend(other.start_writes);
        self.growth_added.extend(other.growth_added);
        if other.new_member_follow.is_some() {
            self.new_member_follow = other.new_member_follow;
        }
        if other.member_follow_removed.is_some() {
            self.member_follow_removed = other.member_follow_removed;
        }
        self.owners_joined.extend(other.owners_joined);
        self.owners_left.extend(other.owners_left);
    }
}

/// A notification to insert (§7.7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notification {
    pub recipient: String,
    pub reason: &'static str,
    pub reason_subject: Option<String>,
}

/// Notifications for an admitted public record written by `author` (§7.7):
/// recipients are members other than the author, one reason per recipient,
/// with reply taking precedence over quote, and quote over mention. A
/// subject that is a private post is skipped: such a record notifies only
/// in the private tier (private posting §4.8, #717).
fn notifications_for(author: &str, body: &Body, sets: &ScopeSets) -> Vec<Notification> {
    let mut out: Vec<Notification> = Vec::new();
    let mut push = |recipient: Option<&str>, reason: &'static str, subject: Option<String>| {
        if let Some(r) = recipient
            && !subject.as_deref().is_some_and(is_private_uri)
            && r != author
            && sets.is_member(r)
            && !out.iter().any(|n| n.recipient == r)
        {
            out.push(Notification {
                recipient: r.to_string(),
                reason,
                reason_subject: subject,
            });
        }
    };
    match body {
        Body::Like(s) => push(uri_author(&s.subject.uri), "like", Some(s.subject.uri.clone())),
        Body::Repost(s) => push(uri_author(&s.subject.uri), "repost", Some(s.subject.uri.clone())),
        Body::Follow(g) => push(Some(&g.subject_did), "follow", None),
        Body::Post(p) => {
            if let Some(parent) = &p.reply_parent {
                push(uri_author(&parent.uri), "reply", Some(parent.uri.clone()));
            }
            if let Some(root) = &p.reply_root {
                push(uri_author(&root.uri), "reply", Some(root.uri.clone()));
            }
            if let Some(q) = &p.quote_uri {
                push(uri_author(q), "quote", Some(q.clone()));
            }
            for m in &p.mention_dids {
                push(Some(m), "mention", None);
            }
        }
        Body::Block(_) | Body::Profile(_) | Body::Row(_) | Body::Private | Body::PrivateGate => {}
    }
    out
}

/// The writer.
#[derive(Clone)]
pub struct Writer {
    pool: PgPool,
    /// The shared id interning, used before each transaction.
    ids: Ids,
    scope: ScopeState,
    private: Arc<dyn PrivateTier>,
    /// `notifications.subscribed_post_max_age_secs`.
    subscribed_post_max_age: chrono::Duration,
    /// `private_notify.backfill_max_age_hours` (private posting §4.8, C-11).
    private_notify_max_age: chrono::Duration,
    /// Rule 4's caps (`lists.subscribed_max_items`,
    /// `lists.subscription_tombstones_max_per_owner`).
    subscription_limits: copy::Limits,
    /// A member's budget of list blocks (`lists.subscribed_max_per_member`,
    /// `lists.max_owners_per_member`).
    list_budget: Budget,
    /// Told after a commit that changed a member's list-block references,
    /// so the list phase follows at once rather than at its next poll.
    applier: Option<Applier>,
    /// The admin UI's live feed (admin-ui-live-feed design §4), when the
    /// web UI is on.
    feed: Option<FeedTap>,
    /// Collect thread outline ops for firehose commits (thread outline
    /// design §3.1).
    outline: bool,
    /// Accounts full indexing saw for the first time live, for their
    /// takedown relays' status.
    first_sight: Option<Arc<crate::indexing::crawl::FirstSight>>,
    /// Quiet full-arm likes, reposts and follows of a transaction are
    /// written in multi-row statements.
    bulk_arm: bool,
    /// Verification badges, used while `verification.enabled` is on: a
    /// trusted verifier's verification records.
    verification: Option<crate::verification::Verification>,
}

/// The live feed's view of one call's ops (admin-ui-live-feed design
/// §4.1): each op's kind, action and outcome, and, only for a written
/// public post, a borrow of its `text`. Nothing else of a record leaves
/// here; a private record's body is never parsed, so there is none.
fn feed_view<'a>(prepared: &'a [Prepared], ops: &'a [RawOp], report: &'a ApplyReport) -> impl Iterator<Item = FeedOp<'a>> {
    prepared.iter().zip(ops).zip(&report.outcomes).map(|((p, op), outcome)| {
        let outcome = match outcome {
            OpOutcome::Written => FeedOutcome::Written,
            OpOutcome::Unchanged => FeedOutcome::Unchanged,
            OpOutcome::GrowOnly => FeedOutcome::ReferenceOnly,
            OpOutcome::Rejected(reason) | OpOutcome::Skipped(reason) => FeedOutcome::from_reason(reason),
            OpOutcome::Failed(_) => FeedOutcome::Failed,
        };
        let (kind, text) = match p {
            Prepared::Upsert(u) => match &u.body {
                Body::Post(post) => {
                    let kind = if post.reply_parent.is_some() { FeedKind::Reply } else { FeedKind::Post };
                    (kind, (outcome == FeedOutcome::Written).then_some(post.text.as_str()))
                }
                _ => (feed_kind(u.input.kind, op), None),
            },
            Prepared::Delete(d) => (feed_kind(d.kind, op), None),
            Prepared::Skip(_) => (FeedKind::Other, None),
            Prepared::Invalid(_) => (FeedKind::from_class(classify(&op.collection, &op.rkey)), None),
        };
        FeedOp { kind, action: op.action, outcome, text }
    })
}

/// A record kind as the feed names it; a public table's record by its
/// collection.
fn feed_kind(kind: RecordKind, op: &RawOp) -> FeedKind {
    match kind {
        RecordKind::Table(_) => FeedKind::from_class(classify(&op.collection, &op.rkey)),
        other => FeedKind::from_record_kind(other),
    }
}

impl Writer {
    #[must_use]
    pub fn new(pool: PgPool, scope: ScopeState, private: Arc<dyn PrivateTier>) -> Self {
        Self {
            ids: Ids::new(pool.clone()),
            pool,
            scope,
            private,
            subscribed_post_max_age: chrono::Duration::seconds(86_400),
            private_notify_max_age: chrono::Duration::hours(48),
            subscription_limits: copy::Limits { max_items: 50_000, tombstones_max_per_owner: 10_000 },
            list_budget: Budget { max_references: 25, max_owners: 10 },
            applier: None,
            feed: None,
            outline: false,
            first_sight: None,
            bulk_arm: true,
            verification: None,
        }
    }

    /// Keep trusted verifiers' verification records (verification design
    /// §3).
    #[must_use]
    pub fn with_verification(mut self, verification: Option<crate::verification::Verification>) -> Self {
        self.verification = verification;
        self
    }

    /// Write quiet full-arm likes, reposts and follows in multi-row
    /// statements (on by default).
    #[must_use]
    pub fn with_bulk_arm(mut self, on: bool) -> Self {
        self.bulk_arm = on;
        self
    }

    /// Tell `queue` about every account full indexing sees for the first
    /// time live.
    #[must_use]
    pub fn with_first_sight(mut self, queue: Arc<crate::indexing::crawl::FirstSight>) -> Self {
        self.first_sight = Some(queue);
        self
    }

    /// Use the process's shared id interning rather than one of its own.
    #[must_use]
    pub fn with_ids(mut self, ids: Ids) -> Self {
        self.ids = ids;
        self
    }

    /// The id interning this writer uses.
    #[must_use]
    pub fn ids(&self) -> &Ids {
        &self.ids
    }

    /// Collect thread outline ops in [`ApplyReport::outline`] for
    /// [`WriteSource::Firehose`] calls (thread outline design §3.1).
    #[must_use]
    pub fn with_outline(mut self, on: bool) -> Self {
        self.outline = on;
        self
    }

    /// Tell `tap` about every applied op (admin-ui-live-feed design §4.1).
    #[must_use]
    pub fn with_feed(mut self, tap: FeedTap) -> Self {
        self.feed = Some(tap);
        self
    }

    /// The live feed's tap, when the web UI is on.
    #[must_use]
    pub fn feed(&self) -> Option<&FeedTap> {
        self.feed.as_ref()
    }

    /// Set a member's list-block budget, and the applier to tell when a
    /// member's references change.
    #[must_use]
    pub fn with_list_references(mut self, budget: Budget, applier: Applier) -> Self {
        self.list_budget = budget;
        self.applier = Some(applier);
        self
    }

    /// Set rule 4's caps.
    #[must_use]
    pub fn with_subscription_limits(mut self, limits: copy::Limits) -> Self {
        self.subscription_limits = limits;
        self
    }

    /// How old a post may be and still be announced to its author's
    /// subscribers (`notifications.subscribed_post_max_age_secs`).
    #[must_use]
    pub fn with_subscribed_post_max_age_secs(mut self, secs: u32) -> Self {
        self.subscribed_post_max_age = chrono::Duration::seconds(i64::from(secs));
        self
    }

    /// How old a record written by any path but the live firehose may be
    /// and still notify privately (`private_notify.backfill_max_age_hours`,
    /// private posting §4.8, C-11).
    #[must_use]
    pub fn with_private_notify_max_age_hours(mut self, hours: u32) -> Self {
        self.private_notify_max_age = chrono::Duration::hours(i64::from(hours));
        self
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    #[must_use]
    pub fn scope(&self) -> &ScopeState {
        &self.scope
    }

    #[must_use]
    pub fn private(&self) -> &Arc<dyn PrivateTier> {
        &self.private
    }

    /// Whether a commit the firehose refused could matter, under the read
    /// guard and with no SQL ([`commit_matters`], actionable-warnings design
    /// §6.2). Nothing is written.
    pub async fn would_write(&self, repo: &str, ops: &[RawOp]) -> bool {
        let guard = self.scope.read_guard().await;
        commit_matters(repo, ops, &guard, Utc::now())
    }

    /// Apply one commit's ops for `repo` at `rev` in one transaction.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    pub async fn apply(
        &self,
        repo: &str,
        rev: &str,
        ops: &[RawOp],
        options: ApplyOptions,
    ) -> Result<ApplyReport, Transient> {
        self.apply_from(None, repo, rev, ops, options).await
    }

    /// [`Writer::apply`] for a commit from the relay labelled `relay` (the
    /// firehose worker), which the live feed shows (admin-ui-live-feed
    /// design §4.1).
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    pub async fn apply_from(
        &self,
        relay: Option<&str>,
        repo: &str,
        rev: &str,
        ops: &[RawOp],
        options: ApplyOptions,
    ) -> Result<ApplyReport, Transient> {
        self.apply_commit(relay, repo, rev, None, ops, options).await
    }

    /// [`Writer::apply_from`] for a commit that carries the stream's
    /// `since` (degraded-mode design §2.4): with `advance_applied_rev`, a
    /// tracked repo's chain is written in the same transaction, unless an
    /// op the firehose dead-letters failed.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    pub async fn apply_commit(
        &self,
        relay: Option<&str>,
        repo: &str,
        rev: &str,
        since: Option<&str>,
        ops: &[RawOp],
        options: ApplyOptions,
    ) -> Result<ApplyReport, Transient> {
        self.apply_copy(relay, repo, rev, since, ops, options, super::tier::CopyTier::Whole).await
    }

    /// [`Writer::apply_commit`] for one relay's copy of a commit, of
    /// `tier`: full indexing's arm admits nothing from an Aside copy.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    #[allow(clippy::too_many_arguments)]
    pub async fn apply_copy(
        &self,
        relay: Option<&str>,
        repo: &str,
        rev: &str,
        since: Option<&str>,
        ops: &[RawOp],
        options: ApplyOptions,
        tier: super::tier::CopyTier,
    ) -> Result<ApplyReport, Transient> {
        self.apply_live(relay, repo, rev, since, ops, options, tier, None).await
    }

    /// [`Writer::apply_copy`] for a copy read from the stream (`stream`:
    /// its entry id's milliseconds, and whether the relay reader stamped
    /// it): in breadth Full, every such copy also runs full indexing's
    /// continuity statements, written or not.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    #[allow(clippy::too_many_arguments)]
    pub async fn apply_live(
        &self,
        relay: Option<&str>,
        repo: &str,
        rev: &str,
        since: Option<&str>,
        ops: &[RawOp],
        options: ApplyOptions,
        tier: super::tier::CopyTier,
        stream: Option<LiveStream>,
    ) -> Result<ApplyReport, Transient> {
        let item = LiveCommit { relay, repo, rev, since, ops, options, tier, stream };
        let mut reports = self.apply_batch(std::slice::from_ref(&item), 1).await?;
        Ok(reports.pop().unwrap_or_default())
    }

    /// Apply commits in one writer transaction: the longest prefix of
    /// `items`, at most `max`, whose commits may share one, or the first
    /// alone when it may not. A commit shares a transaction only when it
    /// cannot change the scope sets or the private tier: its repo is not
    /// tracked, no owner-side rule applies, no op is a private-tier op, and
    /// no op grows scope. Each commit's statements and outcomes are those
    /// it has alone (their count changes go to the count log); the
    /// transaction then runs continuity for every copy, in account order. One report
    /// per commit applied, in order; at least one.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole: nothing of it
    /// committed.
    #[allow(clippy::too_many_lines)]
    pub async fn apply_batch(&self, items: &[LiveCommit<'_>], max: usize) -> Result<Vec<ApplyReport>, Transient> {
        let Some(first) = items.first() else {
            return Ok(Vec::new());
        };
        #[cfg(any(test, feature = "testing"))]
        self.test_hooks(first.repo).await?;
        // Trusted verifiers' verification records, whatever the scope:
        // idempotent, so a commit applied again writes them again.
        if let Some(v) = &self.verification {
            for item in items.iter().take(max.max(1)) {
                v.apply_ops(item.repo, item.ops).await.map_err(|e| Transient::new(format!("verification records: {e}")))?;
            }
        }
        let now = Utc::now();
        // 1. The read guard, once, before any connection, held to commit:
        // a batch is wholly a trial batch or wholly not.
        let guard = self.scope.read_guard().await;
        let sets: &ScopeSets = &guard;
        let mut preps: Vec<Prepped<'_>> = Vec::new();
        for (i, item) in items.iter().enumerate().take(max.max(1)) {
            #[cfg(any(test, feature = "testing"))]
            if i > 0 {
                self.test_hooks(item.repo).await?;
            }
            // 2. Admission and prepare, in order, from the guarded sets.
            let p = self.prep(item, sets, now);
            if !p.batchable && i > 0 {
                break;
            }
            let alone = !p.batchable;
            preps.push(p);
            if alone {
                break;
            }
        }
        // Public poll votes, whatever the scope, but a taken-down account's:
        // idempotent, so a commit applied again keeps each first sighting.
        for p in &preps {
            if !sets.takedowns.refuses(p.item.repo) {
                crate::private_tier::polls::observe_public_votes(&self.pool, p.item.repo, p.item.ops, now)
                    .await
                    .map_err(|e| Transient::new(format!("public poll votes: {e}")))?;
                // Public posts' links to their own poll records.
                crate::private_tier::poll_notices::observe_links(&self.pool, p.item.repo, p.item.ops)
                    .await
                    .map_err(|e| Transient::new(format!("poll links: {e}")))?;
            }
        }
        let writing: Vec<usize> = (0..preps.len()).filter(|&i| !preps[i].skip).collect();
        // A commit with nothing to write is decided here, with no SQL.
        let mut reports: Vec<ApplyReport> = preps
            .iter_mut()
            .map(|p| {
                let outline = std::mem::take(&mut p.outline);
                if p.skip {
                    ApplyReport { outline, ..report_without_writes(p.item.repo, &p.prepared, &p.admissions, p.item.ops, sets, p.owner_side) }
                } else {
                    ApplyReport { outline, ..ApplyReport::default() }
                }
            })
            .collect();
        if writing.is_empty() {
            drop(guard);
            self.after_skips(&preps, &reports);
            return Ok(reports);
        }
        let mut phases = Phases::new(first.options.source == WriteSource::Firehose);
        // 3. Ids for the whole batch, in their own statements before the
        // transaction, so a rollback leaves no cached id that does not exist.
        let keyed = self.batch_ids(&preps, &writing).await?;
        phases.mark(Phase::Ids);

        let mut tx = self.pool.begin().await?;
        phases.acquired();
        // 4 and 5: every DID lock of the batch in one sorted statement, then
        // every URI lock in one. Counts need nothing here: the count
        // triggers log their changes, and the counts folder applies them.
        let mut lock_dids: Vec<String> = Vec::new();
        let mut lock_uri_list: Vec<String> = Vec::new();
        for &i in &writing {
            lock_dids.extend(preps[i].lock_dids.iter().cloned());
            lock_uri_list.extend(preps[i].lock_uris.iter().cloned());
        }
        lock_dids_shared(&mut tx, &lock_dids).await?;
        lock_uris(&mut tx, &lock_uri_list).await?;
        // 6. After the locks: an account whose deletion purge runs without
        // the scope write guard is re-read here, and full's arm checks the
        // statuses of every repo with a full-arm op, in one statement.
        let checked: Vec<(String, bool)> = writing
            .iter()
            .filter(|&&i| !sets.full.purge_markers.contains(preps[i].item.repo) && preps[i].admissions.contains(&Some(Admission::Admit(AdmitRule::Full))))
            .map(|&i| (preps[i].item.repo.to_string(), sets.is_restored(preps[i].item.repo)))
            .collect();
        let refusals = full_arm_refusals(&mut tx, &checked, &sets.full.takedown_relays).await?;
        for &i in &writing {
            let p = &mut preps[i];
            let marked = sets.full.purge_markers.contains(p.item.repo);
            let refusal = if marked { Some(RejectReason::Purging(PurgeKind::AccountDeleted)) } else { refusals.get(p.item.repo).copied() };
            if let Some(reason) = refusal {
                for (a, plan) in p.admissions.iter_mut().zip(p.plans.iter_mut()) {
                    let drop = if marked { matches!(a, Some(Admission::Admit(_) | Admission::GrowOnly)) } else { *a == Some(Admission::Admit(AdmitRule::Full)) };
                    if drop {
                        *a = Some(Admission::Reject(reason));
                        *plan = GrowthPlan::default();
                    }
                }
            }
        }
        phases.mark(Phase::Locks);

        // 7. Ops, commit by commit in order, but for the bulk arm's, which
        // follow in multi-row statements. A trial's record probe sees the
        // batch's pending entries before `full_trial_rows`.
        let recording = sets.recording().is_some();
        let bulk = if self.bulk_arm { bulk_ops(&preps, &writing, &keyed, sets) } else { Vec::new() };
        let mut in_bulk: Vec<Vec<bool>> = preps.iter().map(|p| vec![false; p.prepared.len()]).collect();
        for b in &bulk {
            in_bulk[b.commit][b.op] = true;
        }
        let mut entries: Vec<crate::indexing::trial::Entry> = Vec::new();
        let mut outs: Vec<Option<CommitOut>> = (0..preps.len()).map(|_| None).collect();
        for &i in &writing {
            #[cfg(any(test, feature = "testing"))]
            if crate::test_support::hooks::injected_in(crate::test_support::hooks::WRITER_FAIL_IN_BATCH, &self.pool, preps[i].item.repo) {
                return Err(Transient::new("injected failure inside a writer transaction"));
            }
            let mut out = self.commit_ops(&mut tx, &preps[i], &keyed[i].0, &in_bulk[i], sets, if recording { &entries } else { &[] }).await?;
            entries.extend(std::mem::take(&mut out.effects.trial));
            outs[i] = Some(out);
        }
        if !bulk.is_empty() {
            match self.bulk_write(&mut tx, &preps, &bulk, &keyed, sets).await? {
                Some(written) => {
                    for (b, w) in written.written {
                        let table = match &preps[b.commit].prepared[b.op] {
                            Prepared::Upsert(u) => trial_table_name(&u.body).unwrap_or("other"),
                            _ => "other",
                        };
                        metrics::counter!(METRIC_BULK_OPS, "table" => table).increment(1);
                        if !w {
                            metrics::counter!(METRIC_LWW_SKIPPED, "reason" => "older_rev").increment(1);
                        }
                        if let Some(out) = &mut outs[b.commit] {
                            out.report.outcomes[b.op] = if w { OpOutcome::Written } else { OpOutcome::Unchanged };
                        }
                    }
                    entries.extend(written.entries);
                }
                // The bulk statements failed: the per-op path takes the ops.
                None => {
                    for b in &bulk {
                        let p = &preps[b.commit];
                        let Prepared::Upsert(u) = &p.prepared[b.op] else {
                            continue;
                        };
                        let ctx = OpCtx { options: p.item.options, repo: p.item.repo, rev: p.item.rev, sets, pending: if recording { &entries } else { &[] } };
                        let mut eff = MemoryEffects::default();
                        let target = OpTarget::Upsert(u, &p.plans[b.op], keyed[b.commit].0.get(b.op).and_then(Option::as_ref));
                        let outcome = self.run_with_attempts(&mut tx, &ctx, target, &mut eff).await?;
                        entries.extend(std::mem::take(&mut eff.trial));
                        if let Some(out) = &mut outs[b.commit] {
                            if let OpOutcome::Failed(error) = &outcome {
                                let op = &p.item.ops[b.op];
                                out.failed_enabled |= crate::indexing::full::group_of(&op.collection).is_some_and(|g| sets.full.kinds.contains(&g));
                                out.report.failed.push(FailedOp { index: b.op, action: op.action, path: op.path(), error: error.clone(), matters: true });
                                out.report.failed.sort_by_key(|f| f.index);
                            }
                            out.report.outcomes[b.op] = outcome;
                            out.effects.merge(eff);
                        }
                    }
                }
            }
        }
        phases.mark(Phase::Ops);
        // 9. A full trial's record, after the row statements, before
        // continuity: one statement, entries merged by key.
        #[cfg(any(test, feature = "testing"))]
        let entries = if crate::test_support::hooks::injected_in(crate::test_support::hooks::TRIAL_RECORD_OFF, &self.pool, "*") { Vec::new() } else { entries };
        crate::indexing::trial::insert_entries(&mut tx, &entries).await?;
        // 10. Full indexing's continuity, after every row write, the
        // batch's `full_crawl` rows in one ascending pass.
        let copies: Vec<ContinuityCopy<'_>> = writing
            .iter()
            .filter_map(|&i| {
                let p = &preps[i];
                let (stream, account) = (p.continuity?, keyed[i].1?);
                Some(ContinuityCopy { index: i, account, item: p.item, stream, failed: outs[i].as_ref().is_some_and(|o| o.failed_enabled) })
            })
            .collect();
        let first_sights = if copies.is_empty() {
            Vec::new()
        } else {
            let groups: Vec<String> = sets.full.kinds.iter().map(|g| g.as_str().to_string()).collect();
            let generation = i64::try_from(sets.public.crawl_generation).unwrap_or(i64::MAX);
            let sights = batch_continuity(&mut tx, &copies, &groups, generation).await?;
            phases.mark(Phase::Continuity);
            sights
        };
        tx.commit().await?;
        phases.mark(Phase::Commit);
        drop(guard);
        // A test reads counts as a fold leaves them (nothing in production).
        crate::counts::before_read(&self.pool).await;

        // 12. After commit, in order: first sightings, the trial's counters,
        // memory effects, the feed.
        if let Some(queue) = &self.first_sight {
            for i in first_sights {
                queue.push(preps[i].item.repo);
            }
        }
        let counters = (recording || preps.iter().any(|p| p.full_decisions > 0)).then(|| self.scope.trial_counters());
        if let Some(counters) = &counters {
            for e in &entries {
                counters.recorded(e.tbl.name(), 1);
            }
        }
        for (i, p) in preps.iter().enumerate() {
            if let Some(counters) = &counters {
                for _ in 0..p.full_decisions {
                    counters.full_decision();
                }
            }
            if let Some(out) = outs[i].take() {
                if let Some(counters) = &counters {
                    for table in &out.effects.start_writes {
                        counters.start_write(table);
                    }
                }
                let outline = std::mem::take(&mut reports[i].outline);
                reports[i] = ApplyReport { outline, ..out.report };
                self.commit_effects(out.effects).await;
                self.commit_copied(out.copied).await;
            }
            if let Some(tap) = &self.feed {
                tap.observe(feed_view(&p.prepared, p.item.ops, &reports[i]), p.item.options.source, p.item.relay, p.item.repo);
            }
        }
        Ok(reports)
    }

    /// Intern every account and record key `repo`'s `ops` would write
    /// with, as the ops are admitted now, in statements of at most `chunk`
    /// names: a crawl's transactions then find them cached. Ids that end
    /// unused are kept.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn prime_ids(&self, repo: &str, ops: &[RawOp], chunk: usize) -> Result<(), sqlx::Error> {
        let now = Utc::now();
        let prepared: Vec<Prepared> = ops.iter().map(|op| prepare(repo, op, now)).collect();
        let admissions: Vec<Option<Admission>> = {
            let sets = self.scope.read_guard().await;
            prepared
                .iter()
                .map(|p| match p {
                    Prepared::Upsert(u) => Some(admit(&u.input, &sets)),
                    _ => None,
                })
                .collect()
        };
        let Some(names) = op_names(repo, &prepared, &admissions) else {
            return Ok(());
        };
        let mut dids = names.dids.clone();
        dids.sort();
        dids.dedup();
        let mut accounts = std::collections::HashMap::new();
        for part in dids.chunks(chunk.max(1)) {
            accounts.extend(self.ids.account_ids(part).await?);
        }
        let mut keys = op_keys(repo, &names, &accounts);
        keys.sort();
        keys.dedup();
        for part in keys.chunks(chunk.max(1)) {
            self.ids.rkey_ids(part).await?;
        }
        Ok(())
    }

    /// For a commit full may shed while live ingest is far behind, its
    /// thread outline ops; `None` when it must apply. A commit is shed only
    /// in breadth Full, when at least one op is a quiet full-arm create or
    /// update and every other op is of a collection full does not store; its
    /// repo is not tracked, no owner-side rule applies and no op is a delete
    /// or the private tier's. Decided under the read guard, with no SQL.
    pub async fn shed_outline(&self, repo: &str, rev: &str, ops: &[RawOp], tier: super::tier::CopyTier) -> Option<Vec<crate::thread_outline::ops::Op>> {
        let now = Utc::now();
        let sets = self.scope.read_guard().await;
        if sets.public.breadth != crate::indexing::Breadth::Full || tier == super::tier::CopyTier::Aside || sets.is_tracked(repo) || sets.subscribed.tracks(repo) {
            return None;
        }
        // Public poll votes are always kept.
        if ops.iter().any(|op| op.collection == crate::private_tier::polls::NSID_VOTE) {
            return None;
        }
        let prepared: Vec<Prepared> = ops.iter().map(|op| prepare(repo, op, now)).collect();
        let mut quiet = 0;
        for p in &prepared {
            match p {
                Prepared::Skip(_) => {}
                Prepared::Upsert(u) if matches!(u.body, Body::Like(_) | Body::Repost(_) | Body::Follow(_)) && quiet_full_arm(u, Some(admit(&u.input, &sets)), tier, &sets) => quiet += 1,
                _ => return None,
            }
        }
        drop(sets);
        (quiet > 0).then(|| if self.outline { outline_from_prepared(repo, rev, ops, &prepared) } else { Vec::new() })
    }

    /// The writer's test hooks for one commit of `repo`.
    #[cfg(any(test, feature = "testing"))]
    async fn test_hooks(&self, repo: &str) -> Result<(), Transient> {
        // Firehose throughput design §2.4: a hung database, before the
        // nothing-to-write check so it holds every entry alike.
        if let Some(db) = self.pool.connect_options().get_database()
            && crate::test_support::hooks::delay(crate::test_support::hooks::WRITER_HANG, db).await
        {
            return Err(Transient::new("injected hang"));
        }
        // Public page T-P17: one repo's commits take longer, and succeed.
        if let Some(db) = self.pool.connect_options().get_database() {
            crate::test_support::hooks::delay(crate::test_support::hooks::WRITER_DELAY_REPO, &format!("{db}/{repo}")).await;
            if crate::test_support::hooks::injected(crate::test_support::hooks::WRITER_CONFLICT, &format!("{db}/{repo}")) {
                return Err(Transient::with_code("injected deadlock", "40P01"));
            }
        }
        Ok(())
    }

    /// The feed and the trial's decision counter for a call whose commits
    /// all had nothing to write.
    fn after_skips(&self, preps: &[Prepped<'_>], reports: &[ApplyReport]) {
        if preps.iter().any(|p| p.full_decisions > 0) {
            let counters = self.scope.trial_counters();
            for p in preps {
                for _ in 0..p.full_decisions {
                    counters.full_decision();
                }
            }
        }
        if let Some(tap) = &self.feed {
            for (p, report) in preps.iter().zip(reports) {
                tap.observe(feed_view(&p.prepared, p.item.ops, report), p.item.options.source, p.item.relay, p.item.repo);
            }
        }
    }

    /// One commit's preparation under the guard: its ops prepared and
    /// admitted, its locks, and whether it may share a transaction.
    fn prep<'a>(&self, item: &LiveCommit<'a>, sets: &ScopeSets, now: DateTime<Utc>) -> Prepped<'a> {
        let LiveCommit { relay, repo, rev, ops, options, tier, stream, .. } = *item;
        let prepared: Vec<Prepared> = ops.iter().map(|op| prepare(repo, op, now)).collect();
        // Thread outline design §3.1: after `prepare`, for every DID and
        // every public-indexing mode, before admission decides anything.
        let outline = if self.outline && options.source == WriteSource::Firehose {
            outline_from_prepared(repo, rev, ops, &prepared)
        } else {
            Vec::new()
        };
        // Admission and growth plans from the guarded sets.
        let mut admissions: Vec<Option<Admission>> = Vec::with_capacity(prepared.len());
        let mut plans: Vec<GrowthPlan> = Vec::with_capacity(prepared.len());
        let mut lock_dids: Vec<String> = vec![repo.to_string()];
        let mut full_decisions = 0;
        for p in &prepared {
            if let Prepared::Upsert(u) = p {
                let mut a = admit(&u.input, sets);
                // An Aside copy's full-arm ops are dropped, counted per relay;
                // S's, the members' and member-involved ops are admitted as
                // in community.
                if a == Admission::Admit(AdmitRule::Full) && tier == super::tier::CopyTier::Aside {
                    metrics::counter!(METRIC_ASIDE_DROPPED, "relay" => relay.unwrap_or("other").to_string()).increment(1);
                    a = Admission::Reject(RejectReason::Aside);
                }
                // A grow-only post grows scope as an admitted one does, so
                // its subjects' shared locks join the same sorted pass.
                let plan = if matches!(a, Admission::Admit(_) | Admission::GrowOnly) {
                    // Scope-recency design §3.1: an interaction grows S only
                    // within its window of the record's own date.
                    let recency = growth::Recency {
                        created_at: u.created_at,
                        now,
                        windows: self.scope.windows(),
                        post_label: match &u.body {
                            Body::Post(p) if p.reply_parent.is_none() => "quote",
                            _ => "reply",
                        },
                    };
                    growth::plan(&u.input, sets, self.scope.policy(), self.scope.max_follow_scope_per_member(), &recency)
                } else {
                    GrowthPlan::default()
                };
                lock_dids.extend(plan.lock_dids());
                // A full trial's sanity line: the full arm's decisions,
                // counted apart from the record, once the call succeeded.
                if a == Admission::Admit(AdmitRule::Full) && sets.recording().is_some() {
                    full_decisions += 1;
                }
                admissions.push(Some(a));
                plans.push(plan);
            } else {
                admissions.push(None);
                plans.push(GrowthPlan::default());
            }
        }
        let mut lock_uris: Vec<String> = prepared.iter().filter_map(|p| p.uri().map(str::to_string)).collect();
        // A post delete also deletes the post's canonical gates (design-v3
        // §14.1), so their URIs are locked with it, in the same sorted pass.
        // A private post's delete deletes its private gates (private posting
        // §4.4).
        for p in &prepared {
            if let Prepared::Delete(d) = p
                && matches!(d.kind, RecordKind::Post | RecordKind::PrivatePost)
            {
                lock_uris.extend(canonical_gates(&d.uri));
            }
        }
        // Rule 4 (§4.3): the owner-side rules run for a repo that owns a
        // subscribed list. The copy rule writes by list-item URI whatever
        // became of the op itself, so those URIs are locked too.
        let owner_side = options.subscription_rules && sets.subscribed.tracks(repo);
        if owner_side {
            let items = ops.iter().filter(|op| op.collection == NSID_LISTITEM && proto_blue::syntax::RecordKey::is_valid(&op.rkey));
            lock_uris.extend(items.map(|op| format!("at://{repo}/{NSID_LISTITEM}/{}", op.rkey)));
        }
        let tracked = sets.is_tracked(repo);
        // Full indexing's continuity: every live copy with a rev runs its
        // statements, so the transaction always runs.
        let continuity = match stream {
            Some(s) if sets.public.breadth == crate::indexing::Breadth::Full && options.source == WriteSource::Firehose => Some(s),
            _ => None,
        };
        // §5.5 "Nothing to write": a commit whose transaction would run no
        // statement besides its locks opens none.
        #[cfg(any(test, feature = "testing"))]
        let forced = crate::test_support::hooks::injected(crate::test_support::hooks::WRITER_FORCE_TX, repo)
            || crate::test_support::hooks::injected(crate::test_support::hooks::WRITER_FORCE_TX, "*");
        #[cfg(not(any(test, feature = "testing")))]
        let forced = false;
        let skip = !forced && continuity.is_none() && nothing_to_write(&prepared, &admissions, ops, owner_side, tracked, options);
        // The repo's owner lock is needed when an op may change its owner
        // rows: a private post upsert or a private delete.
        let owner_rows = prepared.iter().any(|p| match p {
            Prepared::Upsert(u) => u.body == Body::Private,
            Prepared::Delete(d) => matches!(d.kind, RecordKind::PrivatePost | RecordKind::PrivateGate),
            Prepared::Skip(_) | Prepared::Invalid(_) => false,
        });
        let private = prepared.iter().any(|p| match p {
            Prepared::Upsert(u) => matches!(u.body, Body::Private | Body::PrivateGate),
            Prepared::Delete(d) => matches!(d.kind, RecordKind::PrivatePost | RecordKind::PrivateGate),
            Prepared::Skip(_) | Prepared::Invalid(_) => false,
        });
        let grows = plans.iter().any(|p| !p.is_empty()) || admissions.contains(&Some(Admission::GrowOnly));
        let batchable = !tracked && !owner_side && !private && !grows;
        Prepped { item: *item, prepared, outline, admissions, plans, lock_dids, lock_uris, owner_side, tracked, continuity, skip, owner_rows, batchable, full_decisions }
    }

    /// One commit's statements inside the writer's transaction: the owner
    /// lock and owner-side rules, its ops in savepoints, readiness, a
    /// tracked repo's chain, and the holds it names.
    async fn commit_ops(
        &self,
        tx: &mut PgConnection,
        p: &Prepped<'_>,
        keyed: &[Option<OpIds>],
        bulk: &[bool],
        sets: &ScopeSets,
        pending: &[crate::indexing::trial::Entry],
    ) -> Result<CommitOut, Transient> {
        let LiveCommit { repo, rev, since, ops, options, .. } = p.item;
        // The repo's owner lock, once, before any op's row locks, when an op
        // may change its owner rows (private-audiences design §11). The
        // later takes inside `ingest` re-enter it.
        if p.owner_rows {
            crate::private_tier::owners::lock(&mut *tx, repo).await?;
            #[cfg(any(test, feature = "testing"))]
            crate::test_support::hooks::pause_in(crate::test_support::hooks::WRITER_AFTER_OWNER_LOCK, &self.pool, repo).await;
        }
        let tracked = p.tracked;
        let (prepared, admissions, plans) = (&p.prepared, &p.admissions, &p.plans);
        let mut report = ApplyReport { transaction: true, ..ApplyReport::default() };
        let mut effects = MemoryEffects::default();
        let mut copied = copy::Effects::default();
        let mut failed_enabled = false;
        for (i, (prep, op)) in prepared.iter().zip(ops).enumerate() {
            if p.owner_side {
                self.owner_side(&mut *tx, repo, rev, op, sets, &mut copied, options.source).await?;
            }
            // The bulk arm writes it after the batch's other ops.
            if bulk.get(i).copied().unwrap_or(false) {
                report.outcomes.push(OpOutcome::Unchanged);
                continue;
            }
            // The trial's pending entries: the batch's earlier commits' and
            // this commit's own earlier ops'.
            let own: Vec<crate::indexing::trial::Entry>;
            let pending: &[crate::indexing::trial::Entry] = if effects.trial.is_empty() {
                pending
            } else {
                own = pending.iter().chain(&effects.trial).copied().collect();
                &own
            };
            let ctx = OpCtx { options, repo, rev, sets, pending };
            let decided = outcome_without_sql(prep, admissions[i], tracked);
            let outcome = match (prep, decided) {
                (_, Some(outcome)) => outcome,
                (Prepared::Skip(_) | Prepared::Invalid(_), None) => unreachable!("decided without SQL"),
                (Prepared::Upsert(u), None) => match admissions[i] {
                    // `outcome_without_sql` left it here: a block update
                    // Rule M rejected (member-blocks-only design §9), or a
                    // follow of a tracked repo, from any source. An edit
                    // away from the stored subject must not leave the old
                    // subject stored (following-audience design §4.2).
                    // Already counted.
                    Some(Admission::Reject(reason)) => {
                        let target = if rejected_block_update(u, reason) {
                            OpTarget::RejectedBlock(u, reason.as_str())
                        } else {
                            OpTarget::RejectedFollow(u, reason.as_str())
                        };
                        self.run_with_attempts(&mut *tx, &ctx, target, &mut effects).await?
                    }
                    Some(Admission::GrowOnly) => {
                        let target = OpTarget::GrowOnly(u, &plans[i], keyed.get(i).and_then(Option::as_ref));
                        self.run_with_attempts(&mut *tx, &ctx, target, &mut effects).await?
                    }
                    Some(Admission::Admit(AdmitRule::PublicRootGate)) => self.run_with_attempts(&mut *tx, &ctx, OpTarget::RootGate(u), &mut effects).await?,
                    // Reached by `Admit` only.
                    _ => {
                        let target = OpTarget::Upsert(u, &plans[i], keyed.get(i).and_then(Option::as_ref));
                        self.run_with_attempts(&mut *tx, &ctx, target, &mut effects).await?
                    }
                },
                (Prepared::Delete(d), None) => self.run_with_attempts(&mut *tx, &ctx, OpTarget::Delete(d), &mut effects).await?,
            };
            if let OpOutcome::Failed(error) = &outcome {
                // A failed op of an enabled group (not a malformed one) is a
                // hole in full indexing's chain at once.
                failed_enabled |= !matches!(prep, Prepared::Invalid(_))
                    && crate::indexing::full::group_of(&op.collection).is_some_and(|g| sets.full.kinds.contains(&g));
                report.failed.push(FailedOp {
                    index: i,
                    action: op.action,
                    path: op.path(),
                    error: error.clone(),
                    // An invalid op was decided without SQL; any other
                    // failure is of an op that ran SQL, which matters.
                    matters: !matches!(prep, Prepared::Invalid(_)) || invalid_op_matters(repo, op, sets, p.owner_side),
                });
            }
            report.outcomes.push(outcome);
        }
        // §6.11.6: failed ops of a tracked repo or a kryphocron path.
        if options.dead_letter_readiness
            && !report.failed.is_empty()
            && (tracked || report.failed.iter().any(|f| f.path.starts_with("tools.kryphocron.")))
        {
            clear_readiness(&mut *tx, self.private.as_ref(), repo).await?;
            report.readiness_cleared = true;
        }
        // §6.11.3: the worker advances applied_rev for a tracked repo once
        // every op committed or failed, whatever the ops were.
        if options.advance_applied_rev && tracked {
            advance_applied_rev(&mut *tx, repo, rev, true).await?;
            // Degraded-mode design §2.4: the chain, for a commit with
            // `since` none of whose ops is dead-lettered.
            if let Some(since) = since
                && !report.failed.iter().any(|f| f.matters)
            {
                chain_commit(&mut *tx, repo, rev, since).await?;
            }
        }
        // Scope recency §3.2: the holds this commit names, recorded under
        // the read guard and before the commit, so a sweep that clears the
        // set under the write guard either sees the commit's rows or the
        // record. A failed op leaves an entry that only keeps a DID a day.
        for plan in plans {
            self.scope.touch(&plan.holds);
        }
        Ok(CommitOut { report, effects, copied, failed_enabled })
    }

    /// Ids for every writing commit of a batch: one interning of accounts
    /// and one of record keys for the whole batch, in their own statements.
    /// Per commit: its ops' ids and, for continuity, its repo's account.
    async fn batch_ids(&self, preps: &[Prepped<'_>], writing: &[usize]) -> Result<Vec<(Vec<Option<OpIds>>, Option<AccountId>)>, sqlx::Error> {
        let names: Vec<Option<OpNames<'_>>> = preps.iter().enumerate().map(|(i, p)| if writing.contains(&i) { op_names(p.item.repo, &p.prepared, &p.admissions) } else { None }).collect();
        let mut dids: Vec<String> = Vec::new();
        for (i, p) in preps.iter().enumerate() {
            if let Some(n) = &names[i] {
                dids.extend(n.dids.iter().cloned());
            }
            if p.continuity.is_some() && writing.contains(&i) {
                dids.push(p.item.repo.to_string());
            }
        }
        let accounts = if dids.is_empty() { std::collections::HashMap::new() } else { self.ids.account_ids(&dids).await? };
        let mut keys: Vec<(AccountId, String)> = Vec::new();
        for (i, p) in preps.iter().enumerate() {
            if let Some(n) = &names[i] {
                keys.extend(op_keys(p.item.repo, n, &accounts));
            }
        }
        let rkeys = if keys.is_empty() { std::collections::HashMap::new() } else { self.ids.rkey_ids(&keys).await? };
        let mut out = Vec::with_capacity(preps.len());
        for (i, p) in preps.iter().enumerate() {
            let ids = match &names[i] {
                Some(n) => self.op_build(p.item.repo, &p.prepared, n, &accounts, &rkeys).await?,
                None => vec![None; p.prepared.len()],
            };
            let account = if p.continuity.is_some() { accounts.get(p.item.repo).copied() } else { None };
            out.push((ids, account));
        }
        Ok(out)
    }

    /// A relay's `#sync` of `repo` at `rev`, read from the stream at
    /// `stream_ms`: in breadth Full, a Whole or Covered copy is a hole in
    /// full indexing's chain at once. Anything else writes nothing.
    /// Returns whether a transaction ran.
    ///
    /// # Errors
    ///
    /// [`Transient`] when the call must be retried whole.
    pub async fn apply_sync(&self, repo: &str, rev: &str, tier: super::tier::CopyTier, stream_ms: i64) -> Result<bool, Transient> {
        let guard = self.scope.read_guard().await;
        if guard.public.breadth != crate::indexing::Breadth::Full || tier == super::tier::CopyTier::Aside || !proto_blue::syntax::Tid::is_valid(rev) {
            return Ok(false);
        }
        let Some(account) = self.ids.account_ids(&[repo.to_string()]).await?.get(repo).copied() else {
            return Ok(false);
        };
        let groups: Vec<String> = guard.full.kinds.iter().map(|g| g.as_str().to_string()).collect();
        let copy = crate::indexing::crawl::continuity::Copy {
            account,
            rev,
            since: None,
            stream_ms,
            crawl_generation: i64::try_from(guard.public.crawl_generation).unwrap_or(i64::MAX),
            groups: &groups,
            failed: false,
            stamped: true,
            carries_ops: false,
        };
        let mut tx = self.pool.begin().await?;
        lock_dids_shared(&mut tx, &[repo.to_string()]).await?;
        let inserted = crate::indexing::crawl::continuity::on_sync(&mut tx, &copy).await?.inserted;
        tx.commit().await?;
        drop(guard);
        if inserted && let Some(queue) = &self.first_sight {
            queue.push(repo);
        }
        Ok(true)
    }

    /// Rule 4's owner-side rules for one op of a repo in `O_sub` (design-v3
    /// §4.3): the purpose rule for a list record, the copy rule for a list
    /// item. They run in a savepoint of their own and never change the
    /// op's outcome: a deterministic database error rolls back that
    /// savepoint only and is counted. A takedown's delete clears the
    /// purpose and removes the copy, leaving no rev mark and no tombstone;
    /// a create or update of a taken-down record writes nothing.
    #[allow(clippy::too_many_arguments)]
    async fn owner_side(
        &self,
        tx: &mut PgConnection,
        repo: &str,
        rev: &str,
        op: &RawOp,
        sets: &ScopeSets,
        copied: &mut copy::Effects,
        source: WriteSource,
    ) -> Result<(), Transient> {
        let (is_list, is_item) = (op.collection == NSID_LIST, op.collection == NSID_LISTITEM);
        if !(is_list || is_item) || !proto_blue::syntax::RecordKey::is_valid(&op.rkey) {
            return Ok(());
        }
        let uri = format!("at://{repo}/{}/{}", op.collection, op.rkey);
        let takedown = source == WriteSource::Takedown;
        let mut sp = tx.begin().await?;
        let nothing = Ok(copy::Effects::default());
        let result = if is_list {
            // A create or update with no record body writes nothing, nor
            // one of a taken-down list.
            let list_op = match (op.action, &op.record) {
                (Action::Delete, _) if takedown => Some(copy::ListOp::Clear),
                (Action::Delete, _) => Some(copy::ListOp::Delete),
                (_, Some(record)) => sets.takedowns.clear(&uri).map(|cleared| copy::ListOp::Put(record, cleared)),
                (_, None) => None,
            };
            match list_op {
                Some(list_op) => copy::list_purpose(&mut sp, &uri, rev, list_op).await.map(|()| copy::Effects::default()),
                None => nothing,
            }
        } else {
            let ctx = copy::Ctx { sets, earlier: copied, limits: self.subscription_limits };
            match (op.action, &op.record, &op.cid) {
                (Action::Delete, ..) if takedown => copy::item_remove(&mut sp, &uri).await,
                (Action::Delete, ..) => copy::item_delete(&mut sp, ctx, repo, &uri, rev).await,
                (_, Some(record), Some(cid)) => match sets.takedowns.clear(&uri) {
                    Some(cleared) => {
                        let item = copy::Item { owner: repo, uri: cleared, rkey: &op.rkey, cid, rev, record };
                        copy::item_upsert(&mut sp, ctx, item).await
                    }
                    None => nothing,
                },
                _ => nothing,
            }
        };
        match result {
            Ok(eff) => {
                sp.commit().await?;
                copied.merge(eff);
            }
            Err(error) if is_deterministic(&error) => {
                sp.rollback().await?;
                if is_list {
                    metrics::counter!(copy::METRIC_PURPOSE_ERRORS, "path" => "ingest").increment(1);
                } else {
                    metrics::counter!(copy::METRIC_COPY_ERRORS).increment(1);
                }
                tracing::warn!(event = "subscription_rule_write_failed", %error, "an owner-side subscription write failed");
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    /// After a commit that changed the subscription copy: the owners'
    /// tombstone counts move by what was inserted and evicted, and the
    /// touched lists' item counts are read again from their rows.
    async fn commit_copied(&self, copied: copy::Effects) {
        if copied.is_empty() {
            return;
        }
        if !copied.tombstones.is_empty() {
            let mut sets = self.scope.write_guard().await;
            for (owner, delta) in &copied.tombstones {
                if let Some(count) = sets.subscribed.owners.get_mut(owner) {
                    *count = u32::try_from((i64::from(*count) + delta).max(0)).unwrap_or(u32::MAX);
                }
            }
        }
        let mut touched = copied.touched;
        touched.sort_unstable();
        touched.dedup();
        if let Err(error) = self.scope.refresh_subscribed(&self.pool, &touched).await {
            tracing::warn!(event = "subscribed_counts_refresh_failed", %error, "re-reading subscribed list counts failed");
        }
    }

    /// The Constellation inbound-block pass's writes (§5.10): blocks of
    /// `member` by `(blocker did, rkey)`, with the sentinel rev and
    /// `created_at = indexed_at = now()`. One batch is one transaction under
    /// the ordinary-writer lock order: read guard, the shared DID lock of each
    /// blocker, sorted per-URI locks. Each row passes admission (rule 2);
    /// tombstoned URIs are skipped and existing rows are left alone.
    /// Returns the rows inserted.
    ///
    /// # Errors
    ///
    /// Any database error (transient for the job).
    pub async fn apply_inbound_blocks(&self, member: &str, blockers: &[(String, String)]) -> Result<u64, sqlx::Error> {
        let guard = self.scope.read_guard().await;
        let sets: &ScopeSets = &guard;
        let mut dids: Vec<String> = Vec::new();
        let mut uris: Vec<String> = Vec::new();
        for (did, rkey) in blockers {
            let input = AdmissionInput {
                uri: format!("at://{did}/{}/{rkey}", super::classifier::NSID_BLOCK),
                author: did.clone(),
                kind: RecordKind::Block,
                subjects: vec![member.to_string()],
                public_post_subject: false,
            };
            if !proto_blue::syntax::Did::is_valid(did) || !proto_blue::syntax::RecordKey::is_valid(rkey) {
                continue;
            }
            if inbound_block_admitted(admit(&input, sets)) {
                dids.push(did.clone());
                uris.push(input.uri);
            }
        }
        if uris.is_empty() {
            return Ok(0);
        }
        // Ids first, in their own statements, before the transaction.
        let mut named = dids.clone();
        named.push(member.to_string());
        let accounts = self.ids.account_ids(&named).await?;
        let Some(&subject) = accounts.get(member) else {
            return Ok(0);
        };
        let keys: Vec<(AccountId, String)> = blockers
            .iter()
            .filter_map(|(did, rkey)| accounts.get(did).map(|a| (*a, rkey.clone())))
            .collect();
        let rkeys = self.ids.rkey_ids(&keys).await?;
        let (mut authors, mut keyed): (Vec<AccountId>, Vec<i64>) = (Vec::new(), Vec::new());
        for (did, uri) in dids.iter().zip(&uris) {
            let rkey = uri.rsplit('/').next().unwrap_or_default();
            if let Some(a) = accounts.get(did)
                && let Some(k) = rkeys.get(&(*a, rkey.to_string()))
            {
                authors.push(*a);
                keyed.push(*k);
            }
        }
        let mut tx = self.pool.begin().await?;
        lock_dids_shared(&mut tx, &dids).await?;
        lock_uris(&mut tx, &uris).await?;
        let inserted = sqlx::query(
            "INSERT INTO blocks (author, rkey, subject, rev, created_at) \
             SELECT a, k, $3, $4, now() FROM unnest($1::int[], $2::bigint[]) AS t(a, k) \
             WHERE NOT EXISTS (SELECT 1 FROM record_tombstones rt WHERE rt.author = t.a AND rt.coll = 5 AND rt.rkey = t.k) \
             ON CONFLICT (author, rkey) DO NOTHING",
        )
        .bind(&authors)
        .bind(&keyed)
        .bind(subject)
        .bind(rev_value(SENTINEL_REV))
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        drop(guard);
        Ok(inserted)
    }

    /// A commit's op ids from ids already interned (see [`op_names`]).
    async fn op_build(
        &self,
        repo: &str,
        prepared: &[Prepared],
        names: &OpNames<'_>,
        accounts: &std::collections::HashMap<String, AccountId>,
        rkeys: &std::collections::HashMap<(AccountId, String), i64>,
    ) -> Result<Vec<Option<OpIds>>, sqlx::Error> {
        let Some(&author) = accounts.get(repo) else {
            return Ok(vec![None; prepared.len()]);
        };
        let stored = |r: &super::records::StrongRef| (stored_ref(&r.uri, accounts, rkeys), r.cid.as_deref().map(cid_to_db));
        let mut out = Vec::with_capacity(names.admitted.len());
        for u in &names.admitted {
            let Some(u) = u else {
                out.push(None);
                continue;
            };
            let rkey = rkeys.get(&(author, u.rkey.clone())).copied();
            out.push(match &u.body {
                Body::Follow(g) | Body::Block(g) => match (rkey, accounts.get(&g.subject_did)) {
                    (Some(rkey), Some(&subject)) => Some(OpIds::Graph(GraphIds { author, rkey, subject, via: g.via.as_ref().map(stored) })),
                    _ => None,
                },
                Body::Like(s) | Body::Repost(s) => rkey.map(|rkey| {
                    let (subject, subject_cid) = stored(&s.subject);
                    OpIds::Subject(SubjectIds { author, rkey, subject, subject_cid, via: s.via.as_ref().map(stored) })
                }),
                Body::Post(p) => match rkey {
                    Some(rkey) => Some(OpIds::Post(Box::new(post_ids(&self.pool, accounts, rkeys, (author, rkey), u, p).await?))),
                    None => None,
                },
                Body::Row(row) => row_ids(&self.pool, accounts, rkeys, author, rkey, u, row).await?.map(|ids| OpIds::Row(Box::new(ids))),
                Body::Profile(_) => Some(OpIds::Profile(Box::new(ProfileIds {
                    author,
                    record: records::encode(&self.pool, records::FAMILY_PROFILES, &u.record).await?,
                }))),
                _ => None,
            });
        }
        Ok(out)
    }

    /// Reposts of the public post `subject` found through Constellation
    /// backlinks (refract-reposts design §5): each `(did, rkey)` that
    /// [`admit`] stores becomes a `reposts` row with no subject CID, the
    /// sentinel rev (any real write wins) and its record key's time (now
    /// when the key is not a TID; never later than now). Tombstoned URIs and
    /// rows already stored are left alone. Returns the rows written.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn apply_inbound_reposts(&self, subject: &str, reposters: &[(String, String)]) -> Result<u64, sqlx::Error> {
        let Some(subject_author) = uri_author(subject).filter(|_| is_public_post_uri(subject)) else {
            return Ok(0);
        };
        let now = Utc::now();
        let guard = self.scope.read_guard().await;
        let sets: &ScopeSets = &guard;
        let mut dids: Vec<String> = Vec::new();
        let mut uris: Vec<String> = Vec::new();
        let mut times: Vec<DateTime<Utc>> = Vec::new();
        // A full trial's rows: reposters the start mode would not store.
        let recording = sets.recording();
        let mut trial_dids: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (did, rkey) in reposters {
            if !proto_blue::syntax::Did::is_valid(did) || !proto_blue::syntax::RecordKey::is_valid(rkey) {
                continue;
            }
            let uri = format!("at://{did}/{}/{rkey}", super::classifier::NSID_REPOST);
            let input = AdmissionInput {
                uri: uri.clone(),
                author: did.clone(),
                kind: RecordKind::Repost,
                subjects: vec![subject_author.to_string()],
                public_post_subject: true,
            };
            if admit(&input, sets).is_admitted() && !uris.contains(&uri) {
                if recording.as_ref().is_some_and(|r| !crate::aggregations::admit_as(&input, sets, r.mode, r.breadth).is_admitted()) {
                    trial_dids.insert(did.clone());
                }
                dids.push(did.clone());
                uris.push(uri);
                times.push(crate::hydration::feed::tid_timestamp(rkey).map_or(now, |t| t.min(now)));
            }
        }
        if uris.is_empty() {
            return Ok(0);
        }
        // Ids first, in their own statements, before the transaction. Only
        // a whole post reference is written; a backlink names no other.
        let mut named = dids.clone();
        named.push(subject_author.to_string());
        let accounts = self.ids.account_ids(&named).await?;
        let mut keys: Vec<(AccountId, String)> = dids
            .iter()
            .zip(&uris)
            .filter_map(|(did, uri)| accounts.get(did).map(|a| (*a, uri.rsplit('/').next().unwrap_or_default().to_string())))
            .collect();
        if let Some((did, rkey)) = ref_rkey(subject)
            && let Some(a) = accounts.get(&did)
        {
            keys.push((*a, rkey));
        }
        let rkeys = self.ids.rkey_ids(&keys).await?;
        let StoredRef::Whole { author: subj_author, coll: subj_coll, rkey: subj_rkey } = stored_ref(subject, &accounts, &rkeys) else {
            return Ok(0);
        };
        let (mut authors, mut keyed, mut keyed_times): (Vec<AccountId>, Vec<i64>, Vec<DateTime<Utc>>) = (Vec::new(), Vec::new(), Vec::new());
        for ((did, uri), at) in dids.iter().zip(&uris).zip(&times) {
            let rkey = uri.rsplit('/').next().unwrap_or_default();
            if let Some(a) = accounts.get(did)
                && let Some(k) = rkeys.get(&(*a, rkey.to_string()))
            {
                authors.push(*a);
                keyed.push(*k);
                keyed_times.push(*at);
            }
        }
        let mut tx = self.pool.begin().await?;
        lock_dids_shared(&mut tx, &dids).await?;
        lock_uris(&mut tx, &uris).await?;
        let inserted: Vec<(AccountId, i64)> = sqlx::query_as(
            "INSERT INTO reposts (author, rkey, subj_author, subj_coll, subj_rkey, subj_cid, rev, created_at) \
             SELECT a, k, $4, $5, $6, NULL, $7, c FROM unnest($1::int[], $2::bigint[], $3::timestamptz[]) AS t(a, k, c) \
             WHERE NOT EXISTS (SELECT 1 FROM record_tombstones rt WHERE rt.author = t.a AND rt.coll = 3 AND rt.rkey = t.k) \
             ON CONFLICT (author, rkey) DO NOTHING RETURNING author, rkey",
        )
        .bind(&authors)
        .bind(&keyed)
        .bind(&keyed_times)
        .bind(subj_author)
        .bind(subj_coll)
        .bind(subj_rkey)
        .bind(rev_value(SENTINEL_REV))
        .fetch_all(&mut *tx)
        .await?;
        let trial_ids: std::collections::HashSet<AccountId> = trial_dids.iter().filter_map(|d| accounts.get(d).copied()).collect();
        let entries: Vec<crate::indexing::trial::Entry> = inserted
            .iter()
            .filter(|(a, _)| trial_ids.contains(a))
            .map(|(a, k)| crate::indexing::trial::Entry {
                s: Some((subj_author, Some(subj_rkey))).filter(|_| subj_coll == COLL_POST),
                ..crate::indexing::trial::Entry::new(crate::indexing::trial::TrialTable::Reposts, *a, *k, 0)
            })
            .collect();
        crate::indexing::trial::insert_entries(&mut tx, &entries).await?;
        tx.commit().await?;
        drop(guard);
        if !entries.is_empty() {
            self.scope.trial_counters().recorded(crate::indexing::trial::TrialTable::Reposts.name(), u64::try_from(entries.len()).unwrap_or(u64::MAX));
        }
        Ok(u64::try_from(inserted.len()).unwrap_or(u64::MAX))
    }

    /// Run one op in savepoints until it succeeds, fails transiently (abort)
    /// or exhausts its deterministic attempts.
    #[allow(clippy::too_many_arguments)]
    async fn run_with_attempts(&self, tx: &mut PgConnection, ctx: &OpCtx<'_>, target: OpTarget<'_>, effects: &mut MemoryEffects) -> Result<OpOutcome, Transient> {
        let OpCtx { options, repo, rev, sets, pending } = *ctx;
        // A private-tier op from the live firehose: the relays deliver the
        // private tier (`private_tier_last_event_age_seconds`).
        if options.source == WriteSource::Firehose {
            let private = match target {
                OpTarget::Upsert(u, ..) | OpTarget::RejectedBlock(u, _) => matches!(u.body, Body::Private | Body::PrivateGate),
                OpTarget::Delete(d) => matches!(
                    d.kind,
                    RecordKind::PrivatePost | RecordKind::PrivateGate
                ),
                OpTarget::GrowOnly(..) | OpTarget::RejectedFollow(..) | OpTarget::RootGate(..) => false,
            };
            if private {
                crate::private_tier::gauges::note_event();
            }
        }
        let mut last_error = String::new();
        for _ in 0..options.attempts.max(1) {
            let mut sp = tx.begin().await?;
            let result = match target {
                OpTarget::Upsert(u, plan, ids) => self.apply_upsert(&mut sp, u, plan, ids, rev, sets, options).await,
                OpTarget::GrowOnly(u, plan, ids) => self.apply_grow_only(&mut sp, u, plan, ids, rev, sets, options).await,
                OpTarget::Delete(d) => self.apply_delete(&mut sp, d, repo, rev, sets, options.source, pending).await,
                OpTarget::RejectedFollow(u, reason) => self.apply_rejected_follow(&mut sp, u, reason, repo, rev, sets).await,
                OpTarget::RejectedBlock(u, reason) => self.apply_rejected_block(&mut sp, u, reason, rev).await,
                OpTarget::RootGate(u) => self.apply_root_gate(&mut sp, u, rev, sets, options).await.map(|written| {
                    let outcome = if written { OpOutcome::Written } else { OpOutcome::Unchanged };
                    (outcome, MemoryEffects::default())
                }),
            };
            match result {
                Ok((outcome, eff)) => {
                    sp.commit().await?;
                    effects.merge(eff);
                    return Ok(outcome);
                }
                Err(OpError::Transient(e)) => return Err(e.into()),
                Err(OpError::Deterministic(msg)) => {
                    sp.rollback().await?;
                    last_error = msg;
                }
            }
        }
        Ok(OpOutcome::Failed(last_error))
    }

    /// A member's post under the off rule (public-indexing design §4.1):
    /// its reference and its growth, no `posts` row, no feed item and no
    /// public notification. Its quote of or reply to a private post notifies
    /// privately (private posting §4.8). There is no not-newer return, so
    /// growth always runs; it is idempotent.
    #[allow(clippy::too_many_arguments)]
    async fn apply_grow_only(
        &self,
        conn: &mut PgConnection,
        u: &Upsert,
        plan: &GrowthPlan,
        ids: Option<&OpIds>,
        rev: &str,
        sets: &ScopeSets,
        options: ApplyOptions,
    ) -> Result<(OpOutcome, MemoryEffects), OpError> {
        let mut eff = MemoryEffects::default();
        // Admission refused a taken-down record; this is the token the
        // private tier's writes take.
        let Some(cleared) = sets.takedowns.clear(&u.uri) else {
            return Ok((OpOutcome::Rejected(RejectReason::TakenDown.as_str()), eff));
        };
        if tombstoned(conn, &u.uri, rev).await? {
            metrics::counter!(METRIC_LWW_SKIPPED, "reason" => "tombstoned").increment(1);
            return Ok((OpOutcome::Unchanged, eff));
        }
        if let Body::Post(p) = &u.body {
            let Some(OpIds::Post(ids)) = ids else {
                return Err(OpError::Deterministic("post has an author or record key that is not valid".into()));
            };
            upsert_post_ref(conn, ids, rev).await?;
            self.private.upsert_quote_ref(conn, &quote_ref(u, p, rev), cleared).await?;
        }
        if let Some(n) = self.public_notify(u, options) {
            self.private.notify_public(conn, &n, cleared).await?;
        }
        eff.growth_added = growth::apply(conn, plan).await?;
        Ok((OpOutcome::GrowOnly, eff))
    }

    /// What a public record naming a private post hands the private tier
    /// (private posting §4.8): a like or repost of one, or a post replying
    /// to or quoting one. `None` when it names none. The private tier
    /// checks that the author and each recipient are members.
    fn public_notify(&self, u: &Upsert, options: ApplyOptions) -> Option<PublicNotify> {
        let private = |uri: &str| is_private_uri(uri).then(|| uri.to_string());
        let (reasons, record_root, public_record): (Vec<(&'static str, String)>, Option<String>, Option<Value>) = match &u.body {
            Body::Like(s) => (private(&s.subject.uri).map(|s| ("like", s)).into_iter().collect(), None, None),
            Body::Repost(s) => (private(&s.subject.uri).map(|s| ("repost", s)).into_iter().collect(), None, None),
            Body::Post(p) => {
                let reasons = [
                    ("reply", p.reply_parent.as_ref().map(|r| r.uri.as_str())),
                    ("reply", p.reply_root.as_ref().map(|r| r.uri.as_str())),
                    ("quote", p.quote_uri.as_deref()),
                ]
                .into_iter()
                .filter_map(|(reason, uri)| uri.and_then(private).map(|s| (reason, s)))
                .collect();
                (reasons, p.reply_root.as_ref().map(|r| r.uri.clone()), Some(u.record.clone()))
            }
            _ => return None,
        };
        if reasons.is_empty() {
            return None;
        }
        Some(PublicNotify {
            record_uri: u.uri.clone(),
            record_cid: u.cid.clone(),
            author_did: u.input.author.clone(),
            reasons,
            record_root,
            public_record,
            source: options.source,
            created_at: u.created_at,
            notify_max_age: self.private_notify_max_age,
        })
    }

    /// The private tier's view of an upsert.
    fn private_op(&self, u: &Upsert, rev: &str, options: ApplyOptions) -> PrivateOp {
        PrivateOp {
            uri: u.uri.clone(),
            author_did: u.input.author.clone(),
            nsid: u.collection.clone(),
            rkey: u.rkey.clone(),
            cid: u.cid.clone(),
            rev: rev.to_string(),
            record: u.record.clone(),
            source: options.source,
            created: u.created,
            created_at: u.created_at,
            notify_max_age: self.private_notify_max_age,
            subscribed_max_age: self.subscribed_post_max_age,
        }
    }

    /// The private tier's copy of a public root's gate (public-root-gates
    /// design §3.3): whether it was written.
    async fn apply_root_gate(&self, conn: &mut PgConnection, u: &Upsert, rev: &str, sets: &ScopeSets, options: ApplyOptions) -> Result<bool, OpError> {
        let Some(cleared) = sets.takedowns.clear(&u.uri) else {
            return Ok(false);
        };
        Ok(self.private.apply_root_gate(conn, &self.private_op(u, rev, options), cleared).await?.changed)
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_upsert(
        &self,
        conn: &mut PgConnection,
        u: &Upsert,
        plan: &GrowthPlan,
        ids: Option<&OpIds>,
        rev: &str,
        sets: &ScopeSets,
        options: ApplyOptions,
    ) -> Result<(OpOutcome, MemoryEffects), OpError> {
        // A follow or block whose author or subject got no id is not a
        // valid DID, and a like or repost with no id has an author or key
        // that is not valid: neither can be stored.
        let keyed = || match ids {
            Some(OpIds::Graph(g)) => Ok(g),
            _ => Err(OpError::Deterministic("follow or block names an account that is not a valid DID".into())),
        };
        let subject_keyed = || match ids {
            Some(OpIds::Subject(s)) => Ok(s),
            _ => Err(OpError::Deterministic("like or repost has an author or record key that is not valid".into())),
        };
        let post_keyed = || match ids {
            Some(OpIds::Post(p)) => Ok(p.as_ref()),
            _ => Err(OpError::Deterministic("post has an author or record key that is not valid".into())),
        };
        let live = options.live;
        let mut eff = MemoryEffects::default();
        let author = u.input.author.as_str();
        // Admission refused a taken-down record; this is the token the
        // private tier's writes take.
        let Some(cleared) = sets.takedowns.clear(&u.uri) else {
            return Ok((OpOutcome::Rejected(RejectReason::TakenDown.as_str()), eff));
        };
        // A full trial's shadow admission: what the start mode would decide.
        // A row it would not store is a trial row: recorded, and quiet.
        let recording = sets.recording();
        let shadow = recording.as_ref().map(|r| crate::aggregations::admit_as(&u.input, sets, r.mode, r.breadth));
        let trial_row = shadow.is_some_and(|a| !matches!(a, Admission::Admit(rule) if rule != AdmitRule::PublicRootGate));
        let grow_only_shadow = shadow == Some(Admission::GrowOnly);
        if matches!(u.body, Body::Private | Body::PrivateGate) {
            let op = self.private_op(u, rev, options);
            let applied = if u.body == Body::PrivateGate {
                self.private.apply_gate(conn, &op, cleared).await?
            } else {
                self.private.apply(conn, &op, cleared).await?
            };
            eff.owners_joined = applied.owners_joined;
            eff.owners_left = applied.owners_left;
            let outcome = if applied.changed { OpOutcome::Written } else { OpOutcome::Unchanged };
            return Ok((outcome, eff));
        }
        // A public root's gate whose public row is admitted too (public-root-
        // gates design §3.2): the private tier's copy first, by its own rev,
        // before this row's tombstone and LWW returns.
        let copied = u.input.kind == RecordKind::PublicRootGate && self.apply_root_gate(conn, u, rev, sets, options).await?;
        let unchanged = if copied { OpOutcome::Written } else { OpOutcome::Unchanged };
        if tombstoned(conn, &u.uri, rev).await? {
            metrics::counter!(METRIC_LWW_SKIPPED, "reason" => "tombstoned").increment(1);
            return Ok((unchanged, eff));
        }
        // Rule 4 (§4.3): a member's list block is a reference to the list.
        // An update may name another list, so the one it named is read
        // before the write.
        let member_list_block = u.collection == NSID_LISTBLOCK && sets.is_member(author);
        let list_before = if member_list_block { list_block_target(conn, &u.uri).await? } else { None };
        let written = match &u.body {
            Body::Post(p) => {
                let ids = post_keyed()?;
                // A ready member's late edit, weighed
                // against the row before it is written.
                if !u.created && options.source == WriteSource::Firehose && sets.is_member(author) {
                    crate::edits::observe_update(conn, &u.uri, author, ids.author, ids.rkey, &u.cid, &ids.cid, &u.record, rev_value(rev)).await?;
                }
                upsert_post(conn, ids, p, rev, sets.in_scope(author) || sets.is_member(author) || sets.is_restored(author)).await?
            }
            Body::Like(s) => upsert_subject(conn, OddTable::Likes, subject_keyed()?, s, rev).await?,
            Body::Repost(s) => upsert_subject(conn, OddTable::Reposts, subject_keyed()?, s, rev).await?,
            Body::Follow(g) => {
                #[cfg(any(test, feature = "testing"))]
                if crate::test_support::hooks::injected(crate::test_support::hooks::FOLLOW_WRITE_FAILS, &u.uri) {
                    return Err(OpError::Deterministic("injected follow write failure".into()));
                }
                // A write from anything but the firehose may come from a
                // listing older than a newer fact that left no tombstone
                // (following-audience design §4.4): the stored subject is
                // read first, on the URI already locked.
                let ids = keyed()?;
                let verifies = options.source != WriteSource::Firehose && sets.is_tracked(author);
                let before: Option<AccountId> = if verifies {
                    sqlx::query_scalar("SELECT subject FROM follows WHERE author = $1 AND rkey = $2")
                        .bind(ids.author)
                        .bind(ids.rkey)
                        .fetch_optional(&mut *conn)
                        .await?
                } else {
                    None
                };
                let inserted = upsert_follow(conn, ids, g, rev).await?;
                if inserted == Some(true) && sets.is_member(author) {
                    eff.new_member_follow = Some(author.to_string());
                }
                let changed = match inserted {
                    Some(true) => true,
                    Some(false) => before != Some(ids.subject),
                    None => false,
                };
                if verifies && changed {
                    self.follows_changed(conn, author).await?;
                }
                inserted.is_some()
            }
            Body::Block(g) => upsert_block(conn, keyed()?, g, rev).await?.is_some(),
            Body::Profile(p) => match ids {
                Some(OpIds::Profile(ids)) => upsert_profile(conn, ids, u, p, rev).await?,
                _ => return Err(OpError::Deterministic("profile's account is not a valid DID".into())),
            },
            Body::Row(row) => match (row.layout, ids) {
                (Layout::ByUri { owner_column }, _) => upsert_uri_row(conn, u, row, owner_column, rev).await?,
                (Layout::Keyed { .. }, Some(OpIds::Row(r))) => upsert_row(conn, row, r, rev).await?,
                (Layout::Keyed { .. }, _) => {
                    return Err(OpError::Deterministic("record has an author, record key or account that is not valid".into()));
                }
            },
            Body::Private | Body::PrivateGate => false,
        };
        // A member's post has a reference in every mode, whatever became
        // of the row (public-indexing design §4.1); it has its own rev check.
        // So does its quote of a private post (private posting §4.7).
        if let Body::Post(p) = &u.body
            && sets.is_member(author)
        {
            upsert_post_ref(conn, post_keyed()?, rev).await?;
            self.private.upsert_quote_ref(conn, &quote_ref(u, p, rev), cleared).await?;
        }
        if !written {
            metrics::counter!(METRIC_LWW_SKIPPED, "reason" => "older_rev").increment(1);
            return Ok((unchanged, eff));
        }
        if trial_row {
            eff.trial.extend(trial_entries(u, ids, rev));
        } else if recording.is_some()
            && let Some(table) = trial_table_name(&u.body)
        {
            // Counted once the transaction committed.
            eff.start_writes.push(table);
        }
        // A public record naming a private post notifies privately, in
        // every mode, outside the `notify` flag below (private posting §4.8).
        // A trial row sends the private tier only what the start mode
        // would: a member's post it would grow only.
        if (!trial_row || grow_only_shadow)
            && let Some(n) = self.public_notify(u, options)
        {
            self.private.notify_public(conn, &n, cleared).await?;
        }
        // Under the off rule nothing notifies and no feed item is written
        // (public-indexing design §5). A backfilled record created before
        // the last fill began notifies nobody, in every mode (§8.3).
        let off = sets.public.mode.off_rule();
        let before_fill = options.source == WriteSource::Backfill
            && sets.public.last_fill_since.is_some_and(|since| u.created_at < since);
        let notify = !off && !before_fill && !trial_row && options.source != WriteSource::Crawl;
        if member_list_block {
            let list_after = list_block_target(conn, &u.uri).await?;
            for list in [&list_before, &list_after].into_iter().flatten() {
                rederive_block(conn, author, list, self.list_budget).await?;
            }
            eff.list_references = true;
        }
        // Feed items only for public records whose author is in S, and for
        // a repost only of a post: an update that reposts anything else
        // takes the old item away.
        // A trial records a feed item the start mode's rule would not write.
        let start_feed = recording.as_ref().is_none_or(|r| !r.mode.off_rule() && sets.in_scope(author));
        if !off && (sets.in_scope(author) || full_feed(sets, &u.body)) {
            match (&u.body, ids) {
                (Body::Post(p), Some(OpIds::Post(k))) => {
                    let kind = if p.reply_parent.is_some() { FEED_REPLY } else { FEED_POST };
                    let item = FeedItemRow { originator: k.author, is_repost: false, src_rkey: k.rkey, kind, post: (k.author, k.rkey) };
                    upsert_feed_item(conn, &item, p.created_at).await?;
                    if !start_feed {
                        eff.trial.push(crate::indexing::trial::Entry::new(crate::indexing::trial::TrialTable::FeedItems, k.author, k.rkey, 0));
                    }
                }
                (Body::Repost(s), Some(OpIds::Subject(k))) => match k.subject {
                    StoredRef::Whole { author: post_author, coll: COLL_POST, rkey: post_rkey } => {
                        let item = FeedItemRow { originator: k.author, is_repost: true, src_rkey: k.rkey, kind: FEED_REPOST, post: (post_author, post_rkey) };
                        upsert_feed_item(conn, &item, s.created_at).await?;
                        if !start_feed {
                            eff.trial.push(crate::indexing::trial::Entry::new(crate::indexing::trial::TrialTable::FeedItems, k.author, k.rkey, 1));
                        }
                    }
                    _ => {
                        sqlx::query("DELETE FROM feed_items WHERE originator = $1 AND is_repost AND src_rkey = $2")
                            .bind(k.author)
                            .bind(k.rkey)
                            .execute(&mut *conn)
                            .await?;
                    }
                },
                _ => {}
            }
        }
        if notify {
            self.notify(conn, u, sets, live).await?;
        }
        // Refract (refract design §5.3): a restored author's records from
        // the live stream or a catch-up notify members in their own table,
        // in every mode; a backfill or an index request never does.
        if sets.is_restored(author) && matches!(options.source, WriteSource::Firehose | WriteSource::CatchUp) {
            self.refract_notify(conn, u, sets, live).await?;
        }
        eff.growth_added = growth::apply(conn, plan).await?;
        Ok((OpOutcome::Written, eff))
    }

    /// Every notification an applied upsert writes (§7.7, §8.6, design-v3
    /// §5.6).
    async fn notify(&self, conn: &mut PgConnection, u: &Upsert, sets: &ScopeSets, live: bool) -> Result<(), OpError> {
        let author = u.input.author.as_str();
        // The thread a reply belongs to, for the recipients' thread mutes.
        let root = match &u.body {
            Body::Post(p) => p.reply_root.as_ref().map(|r| r.uri.as_str()),
            _ => None,
        };
        for n in notifications_for(author, &u.body, sets) {
            insert_notification(conn, &n, author, &u.uri, &u.cid, root).await?;
        }
        // After the reasons above, which take precedence (§8.6). No via
        // reason is written for a private subject: its record would name the
        // private post (private posting §4.8, #717).
        match &u.body {
            Body::Like(s) | Body::Repost(s) => {
                let reason = if matches!(u.body, Body::Like(_)) { "like-via-repost" } else { "repost-via-repost" };
                if !is_private_uri(&s.subject.uri)
                    && let Some(via) = &s.via
                    && via.uri.contains("/app.bsky.feed.repost/")
                    && let Some(reposter) = uri_author(&via.uri)
                    && reposter != author
                    && sets.is_member(reposter)
                {
                    insert_via_notification(conn, reason, author, &u.uri, &u.cid, &via.uri, &s.subject.uri).await?;
                }
            }
            // A follow made through a starter pack names it (§8.6).
            Body::Follow(g) => {
                if let Some(via) = &g.via
                    && via.uri.contains("/app.bsky.graph.starterpack/")
                {
                    sqlx::query("UPDATE notifications SET starter_pack_uri = $1 WHERE record_uri = $2 AND reason = 'follow'")
                        .bind(&via.uri)
                        .bind(&u.uri)
                        .execute(&mut *conn)
                        .await?;
                }
            }
            // `starterpack-joined` (§8.6): only a profile created just now,
            // seen on the firehose, tells the pack's creator. An edit, a
            // backfill or a replay never does, so an old join is not
            // announced again.
            Body::Profile(p) => {
                if live
                    && u.created
                    && let Some(pack) = &p.joined_via_starter_pack
                    && pack.uri.contains("/app.bsky.graph.starterpack/")
                    && let Some(creator) = uri_author(&pack.uri)
                    && creator != author
                    && sets.is_member(creator)
                    && p.created_at.is_none_or(|at| Utc::now().signed_duration_since(at) <= self.subscribed_post_max_age)
                {
                    let n = Notification {
                        recipient: creator.to_string(),
                        reason: "starterpack-joined",
                        reason_subject: Some(pack.uri.clone()),
                    };
                    insert_notification(conn, &n, author, &u.uri, &u.cid, None).await?;
                }
            }
            _ => {}
        }
        if live
            && let Body::Post(p) = &u.body
            && sets.in_scope(author)
            && Utc::now().signed_duration_since(p.created_at) <= self.subscribed_post_max_age
        {
            insert_subscribed_post(conn, "notifications", author, &u.uri, &u.cid, p.reply_parent.is_some(), p.created_at, root).await?;
        }
        Ok(())
    }

    /// `refract_notifications` for a restored author's record (refract
    /// design §5.3): the reasons `notifications_for` gives, each checked
    /// against the recipient's thread mutes, the via-repost reasons, and
    /// `subscribed-post` under the rules [`Self::notify`] applies.
    async fn refract_notify(&self, conn: &mut PgConnection, u: &Upsert, sets: &ScopeSets, live: bool) -> Result<(), OpError> {
        const TABLE: &str = "refract_notifications";
        let author = u.input.author.as_str();
        let root = match &u.body {
            Body::Post(p) => p.reply_root.as_ref().map(|r| r.uri.as_str()),
            _ => None,
        };
        for n in notifications_for(author, &u.body, sets) {
            insert_notification_into(conn, TABLE, &n, author, &u.uri, &u.cid, root).await?;
        }
        match &u.body {
            Body::Like(s) | Body::Repost(s) => {
                let reason = if matches!(u.body, Body::Like(_)) { "like-via-repost" } else { "repost-via-repost" };
                if !is_private_uri(&s.subject.uri)
                    && let Some(via) = &s.via
                    && via.uri.contains("/app.bsky.feed.repost/")
                    && let Some(reposter) = uri_author(&via.uri)
                    && reposter != author
                    && sets.is_member(reposter)
                {
                    insert_via_notification_into(conn, TABLE, reason, author, &u.uri, &u.cid, &via.uri, &s.subject.uri).await?;
                }
            }
            Body::Follow(g) => {
                if let Some(via) = &g.via
                    && via.uri.contains("/app.bsky.graph.starterpack/")
                {
                    sqlx::query("UPDATE refract_notifications SET starter_pack_uri = $1 WHERE record_uri = $2 AND reason = 'follow'")
                        .bind(&via.uri)
                        .bind(&u.uri)
                        .execute(&mut *conn)
                        .await?;
                }
            }
            Body::Post(p) if live && Utc::now().signed_duration_since(p.created_at) <= self.subscribed_post_max_age => {
                insert_subscribed_post(conn, TABLE, author, &u.uri, &u.cid, p.reply_parent.is_some(), p.created_at, root).await?;
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn apply_delete(
        &self,
        conn: &mut PgConnection,
        d: &Delete,
        repo: &str,
        rev: &str,
        sets: &ScopeSets,
        source: WriteSource,
        pending: &[crate::indexing::trial::Entry],
    ) -> Result<(OpOutcome, MemoryEffects), OpError> {
        let mut eff = MemoryEffects::default();
        let author_in_scope = sets.in_scope(repo);
        // A takedown's delete keeps a post's own gates and leaves no mark;
        // the author's own delete of a taken-down post takes the gates the
        // takedown kept, since no row is left to take them with.
        let takedown = source == WriteSource::Takedown;
        let under_takedown = !takedown && sets.takedowns.refuses(&d.uri);
        let removed = match d.kind {
            // A delete carries no record, so it never classifies as a gate.
            RecordKind::PrivatePost | RecordKind::PrivateGate => {
                let kind = if takedown {
                    PrivateDelete::Takedown
                } else if under_takedown {
                    PrivateDelete::AuthorUnderTakedown
                } else {
                    PrivateDelete::Author
                };
                let applied = self.private.delete(conn, &d.uri, rev, author_in_scope, kind).await?;
                eff.owners_joined = applied.owners_joined;
                eff.owners_left = applied.owners_left;
                let outcome = if applied.changed { OpOutcome::Written } else { OpOutcome::Unchanged };
                return Ok((outcome, eff));
            }
            RecordKind::Profile if takedown => clear_profile(conn, repo).await?,
            RecordKind::Profile => delete_profile(conn, repo, rev).await?,
            RecordKind::Post => {
                // The reference goes by its own rev, whatever became of the
                // row (public-indexing design §4.1).
                delete_keyed(conn, "member_post_refs", &d.uri, rev).await?;
                self.private.delete_quote_ref(conn, &d.uri, rev).await?;
                let removed = delete_keyed(conn, "posts", &d.uri, rev).await?;
                // The author's delete drops its late edits; a takedown keeps them, hidden.
                if removed && !takedown {
                    crate::edits::forget(conn, &d.uri).await?;
                }
                // The gates of a post that is gone gate nothing: its
                // canonical gates share its author and key.
                if ((removed && !takedown) || under_takedown)
                    && let Some((author, rkey)) = crate::db::ids::record_key(&mut *conn, &d.uri, COLL_POST).await?
                {
                    delete_post_gates(conn, author, rkey).await?;
                }
                removed
            }
            RecordKind::Like => delete_keyed(conn, "likes", &d.uri, rev).await?,
            RecordKind::Repost => delete_keyed(conn, "reposts", &d.uri, rev).await?,
            RecordKind::Follow => {
                #[cfg(any(test, feature = "testing"))]
                if crate::test_support::hooks::injected(crate::test_support::hooks::FOLLOW_WRITE_FAILS, &d.uri) {
                    return Err(OpError::Deterministic("injected follow write failure".into()));
                }
                let removed = delete_keyed(conn, "follows", &d.uri, rev).await?;
                if removed && sets.is_member(repo) {
                    eff.member_follow_removed = Some(repo.to_string());
                }
                removed
            }
            RecordKind::Block => delete_keyed(conn, "blocks", &d.uri, rev).await?,
            // Rule 4 (§4.3): the reference a member's list block stood for
            // is derived again from the member's remaining list blocks.
            RecordKind::Table("list_blocks") if sets.is_member(repo) => {
                let list = list_block_target(conn, &d.uri).await?;
                let removed = delete_row(conn, "list_blocks", &d.uri, rev).await?;
                if removed && let Some(list) = list {
                    rederive_block(conn, repo, &list, self.list_budget).await?;
                    eff.list_references = true;
                }
                removed
            }
            // A gate delete does not say which post kind it gated, so the
            // private tier deletes its copy too (private posting §4.4).
            RecordKind::Table(table @ ("threadgates" | "postgates")) => {
                let private = self.private.delete_gate(conn, &d.uri, rev, author_in_scope, takedown).await?;
                delete_row(conn, table, &d.uri, rev).await? || private.changed
            }
            // A delete carries no record, so it is never classified as a
            // public root's gate; were it, it is a threadgate delete.
            RecordKind::PublicRootGate => {
                let private = self.private.delete_gate(conn, &d.uri, rev, author_in_scope, takedown).await?;
                delete_row(conn, "threadgates", &d.uri, rev).await? || private.changed
            }
            RecordKind::Table(table) => delete_row(conn, table, &d.uri, rev).await?,
        };
        // A takedown writes no tombstone, keeps the notifications others
        // received from the record (clearing the copy one of them holds) and
        // leaves every rev mark alone, so the record's fetch once the
        // takedown ends is never refused.
        if takedown {
            sqlx::query(
                "DELETE FROM feed_items f USING ref_of($1) r \
                 WHERE r.coll IN (1, 3) AND f.originator = r.author AND f.is_repost = (r.coll = 3) AND f.src_rkey = r.rkey",
            )
            .bind(&d.uri)
            .execute(&mut *conn)
            .await?;
            sqlx::query("DELETE FROM refract_record_reads WHERE uri = $1").bind(&d.uri).execute(&mut *conn).await?;
            self.private.clear_public_record(conn, &d.uri).await?;
            return Ok((if removed { OpOutcome::Written } else { OpOutcome::Unchanged }, eff));
        }
        // Tombstone iff a row was removed, or the author is in S (§5.5); a
        // follow of any tracked repo too, so that a listing's older write
        // cannot restore an unfollow that found no row (following-audience
        // design §4.1); and any record of a DID in Refract's R or a
        // candidate, so a delete before or during its backfill keeps the
        // backfill from writing it (refract design §5.2).
        let in_r_or_candidate = sets.is_restored(repo) || sets.candidates.contains_key(repo) || sets.refract_hidden.pending(repo);
        // A plural record's delete always leaves one (plural-pronouns design
        // §2.3), so a listing that read the record first cannot store it.
        let plural = d.kind == RecordKind::Table(rows::PLURAL_TABLE);
        // In full, every public delete of an enabled group, so the crawl
        // never writes back a record deleted since its CAR.
        let full = sets.public.breadth == crate::indexing::Breadth::Full && d.kind.full_group().is_some_and(|g| sets.full.kinds.contains(&g));
        let start_reasons = author_in_scope || in_r_or_candidate || plural || (d.kind == RecordKind::Follow && sets.is_tracked(repo));
        // While a trial's exit runs, a delete that only removed a row the
        // trial recorded leaves no tombstone: the start mode never stored
        // the row, so no older copy of it can come back.
        let trial_row_gone = removed && !start_reasons && sets.trial_exit() && removed_row_recorded(conn, d.kind, &d.uri, &[]).await?;
        if (removed || start_reasons || full) && !trial_row_gone {
            // A full trial records a tombstone the start mode would not
            // have written: none of its reasons, and no row removed but
            // one the trial recorded.
            let record = if sets.recording().is_some() && !start_reasons && (!removed || removed_row_recorded(conn, d.kind, &d.uri, pending).await?) {
                new_tombstone_key(conn, &d.uri).await?
            } else {
                None
            };
            tombstones::put(&mut *conn, &d.uri, rev, Put::Highest).await?;
            if let Some((a, rkey, coll)) = record {
                eff.trial.push(crate::indexing::trial::Entry::new(crate::indexing::trial::TrialTable::RecordTombstones, a, rkey, coll));
            }
        }
        // The URI's feed items and notifications go with the record, unless
        // a newer record lives at the URI: they are its own then, and a late
        // copy of an older delete leaves them (#725). A delete that found no
        // row still cleans up, for records whose row was never stored.
        if !newer_record(conn, d.kind, &d.uri, repo, rev).await? {
            sqlx::query(
                "DELETE FROM feed_items f USING ref_of($1) r \
                 WHERE r.coll IN (1, 3) AND f.originator = r.author AND f.is_repost = (r.coll = 3) AND f.src_rkey = r.rkey",
            )
            .bind(&d.uri)
            .execute(&mut *conn)
            .await?;
            sqlx::query("DELETE FROM notifications WHERE record_uri = $1")
                .bind(&d.uri)
                .execute(&mut *conn)
                .await?;
            // Refract's (refract design §5.2, §4.5): its notifications and
            // its community label reads.
            sqlx::query("DELETE FROM refract_notifications WHERE record_uri = $1")
                .bind(&d.uri)
                .execute(&mut *conn)
                .await?;
            sqlx::query("DELETE FROM refract_record_reads WHERE uri = $1")
                .bind(&d.uri)
                .execute(&mut *conn)
                .await?;
            // Its private notifications too, in the same savepoint, so a
            // rollback undoes both (private posting §4.8).
            self.private.delete_notifications(conn, &d.uri).await?;
        }
        Ok((if removed { OpOutcome::Written } else { OpOutcome::Unchanged }, eff))
    }

    /// A follow write of a tracked repo from anything but the firehose that
    /// inserted a row or changed its subject (following-audience design
    /// §4.4), in the write's savepoint, `jobs` before `sync_state` (§3.3):
    /// for a following owner, an `authz` a minute on, leaving a queued or
    /// running one alone; then the flag cleared and the counter replaced, so
    /// a newer pass that never saw this row cannot leave the flag set
    /// beside it.
    async fn follows_changed(&self, conn: &mut PgConnection, author: &str) -> Result<(), sqlx::Error> {
        if self.private.owns_following_audience(&mut *conn, author).await? {
            jobs::enqueue_if_idle(&mut *conn, author, Depth::Authz, Utc::now() + chrono::TimeDelta::minutes(1)).await?;
        }
        clear_follows_verified(conn, author).await
    }

    /// A follow of a tracked repo that admission rejected, at its rev U
    /// (following-audience design §4.2), from any source: the stored row
    /// goes by last-writer-wins, with its notifications, and a tombstone at
    /// U refuses every write of the URI at or below U, so an older listing
    /// cannot store the old subject again. The tombstone only moves
    /// forward, so a pass at an unchanged rev writes nothing. The outcome
    /// stays `Rejected`: the rule only removes rows and refuses older
    /// writes.
    async fn apply_rejected_follow(
        &self,
        conn: &mut PgConnection,
        u: &Upsert,
        reason: &'static str,
        repo: &str,
        rev: &str,
        sets: &ScopeSets,
    ) -> Result<(OpOutcome, MemoryEffects), OpError> {
        let mut eff = MemoryEffects::default();
        #[cfg(any(test, feature = "testing"))]
        if crate::test_support::hooks::injected(crate::test_support::hooks::FOLLOW_WRITE_FAILS, &u.uri) {
            return Err(OpError::Deterministic("injected follow write failure".into()));
        }
        let removed = delete_keyed(conn, "follows", &u.uri, rev).await?;
        if removed && sets.is_member(repo) {
            eff.member_follow_removed = Some(repo.to_string());
        }
        tombstones::put(&mut *conn, &u.uri, rev, Put::Forward).await?;
        if removed {
            sqlx::query("DELETE FROM notifications WHERE record_uri = $1")
                .bind(&u.uri)
                .execute(&mut *conn)
                .await?;
            self.private.delete_notifications(conn, &u.uri).await?;
        }
        Ok((OpOutcome::Rejected(reason), eff))
    }

    /// An update of a direct block that Rule M rejected, at its rev U
    /// (member-blocks-only design §9, C-MB4): the row an earlier write
    /// stored at the URI goes by last-writer-wins, and a tombstone at U
    /// refuses every write of the URI at or below U, so an older write
    /// cannot store the old subject again. The outcome stays `Rejected`.
    async fn apply_rejected_block(
        &self,
        conn: &mut PgConnection,
        u: &Upsert,
        reason: &'static str,
        rev: &str,
    ) -> Result<(OpOutcome, MemoryEffects), OpError> {
        delete_keyed(conn, "blocks", &u.uri, rev).await?;
        tombstones::put(&mut *conn, &u.uri, rev, Put::Forward).await?;
        Ok((OpOutcome::Rejected(reason), MemoryEffects::default()))
    }

    /// Apply post-commit in-memory changes under a brief write guard.
    async fn commit_effects(&self, eff: MemoryEffects) {
        if eff.list_references
            && let Some(applier) = &self.applier
        {
            applier.signal();
        }
        growth::commit_in_memory(&self.scope, &eff.growth_added, eff.new_member_follow.as_deref()).await;
        if eff.owners_joined.is_empty() && eff.owners_left.is_empty() && eff.member_follow_removed.is_none() {
            return;
        }
        // Each DID's place in the owner set from the database, read under
        // the write guard, so a task that applies its report late cannot
        // undo a newer one (private-audiences design §11); the report when
        // the read fails.
        let report = crate::private_tier::Applied { changed: false, owners_joined: eff.owners_joined, owners_left: eff.owners_left };
        crate::private_tier::audiences::settle_owner_set(&self.scope, &self.pool, &report).await;
        let Some(m) = eff.member_follow_removed else {
            return;
        };
        let mut sets = self.scope.write_guard().await;
        if let Some(n) = sets.member_follows.get_mut(&m) {
            *n = n.saturating_sub(1);
        }
    }
}

/// Whether an admitted upsert is a quiet full-arm op: admitted by full's
/// arm from a Whole or Covered copy, of a repo Refract does not restore, and
/// it writes only its row: no member notification, no via-repost reason for
/// a member, and no subject in the private tier. Decided from the prepared
/// op and the guarded sets, with no SQL.
fn quiet_full_arm(u: &Upsert, admission: Option<Admission>, tier: super::tier::CopyTier, sets: &ScopeSets) -> bool {
    if admission != Some(Admission::Admit(AdmitRule::Full)) || tier == super::tier::CopyTier::Aside || sets.is_restored(&u.input.author) {
        return false;
    }
    let author = u.input.author.as_str();
    if !notifications_for(author, &u.body, sets).is_empty() {
        return false;
    }
    match &u.body {
        Body::Like(s) | Body::Repost(s) => {
            let via_member = s.via.as_ref().is_some_and(|via| {
                via.uri.contains("/app.bsky.feed.repost/") && uri_author(&via.uri).is_some_and(|r| r != author && sets.is_member(r))
            });
            !via_member && !is_private_uri(&s.subject.uri)
        }
        Body::Follow(_) => true,
        _ => false,
    }
}

/// An op the bulk arm writes: its commit's place in the batch and its own
/// place in the commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BulkOp {
    commit: usize,
    op: usize,
}

/// The ops of a batch the bulk arm writes: creates and updates of likes,
/// reposts and follows that are quiet full-arm ops with their ids, on the
/// final admissions, each the only op of its record key in the batch. A
/// record key with any other op in the batch takes the per-op path for all
/// its ops.
fn bulk_ops(preps: &[Prepped<'_>], writing: &[usize], keyed: &[(Vec<Option<OpIds>>, Option<AccountId>)], sets: &ScopeSets) -> Vec<BulkOp> {
    let mut eligible: Vec<BulkOp> = Vec::new();
    let mut refused: std::collections::HashSet<(&str, &str, &str)> = std::collections::HashSet::new();
    for &i in writing {
        let p = &preps[i];
        if !p.batchable {
            continue;
        }
        for (j, prep) in p.prepared.iter().enumerate() {
            let op = &p.item.ops[j];
            let key = (p.item.repo, op.collection.as_str(), op.rkey.as_str());
            let ok = match prep {
                Prepared::Upsert(u) => {
                    matches!(u.body, Body::Like(_) | Body::Repost(_) | Body::Follow(_))
                        && keyed[i].0.get(j).is_some_and(|ids| matches!(ids, Some(OpIds::Subject(_) | OpIds::Graph(_))))
                        && quiet_full_arm(u, p.admissions[j], p.item.tier, sets)
                }
                _ => false,
            };
            // A test's injected follow failure is the per-op path's.
            #[cfg(any(test, feature = "testing"))]
            let ok = ok && !matches!(prep, Prepared::Upsert(u) if crate::test_support::hooks::armed(crate::test_support::hooks::FOLLOW_WRITE_FAILS, &u.uri));
            if ok {
                eligible.push(BulkOp { commit: i, op: j });
            } else {
                refused.insert(key);
            }
        }
    }
    // A key written more than once in the batch takes the per-op path too,
    // so each op's outcome is the one it has in order.
    let mut seen: std::collections::HashMap<(&str, &str, &str), usize> = std::collections::HashMap::new();
    for b in &eligible {
        let p = &preps[b.commit];
        let op = &p.item.ops[b.op];
        *seen.entry((p.item.repo, op.collection.as_str(), op.rkey.as_str())).or_default() += 1;
    }
    eligible.retain(|b| {
        let p = &preps[b.commit];
        let op = &p.item.ops[b.op];
        let key = (p.item.repo, op.collection.as_str(), op.rkey.as_str());
        !refused.contains(&key) && seen.get(&key).copied().unwrap_or(0) == 1
    });
    eligible
}

/// What the bulk arm wrote, per op it took: whether the row was written.
struct BulkWritten {
    written: Vec<(BulkOp, bool)>,
    /// A full trial's entries of the rows written.
    entries: Vec<crate::indexing::trial::Entry>,
}

impl Writer {
    /// Write the bulk arm's ops in multi-row statements, one per table, each
    /// key's highest rev only, with the per-op path's values, tombstone test
    /// and last-writer-wins rule, odd references in the same statement, and
    /// a repost's feed item. Under a savepoint: any error rolls it back and
    /// `None` is returned, for the per-op path to take the ops.
    async fn bulk_write(&self, conn: &mut PgConnection, preps: &[Prepped<'_>], ops: &[BulkOp], keyed: &[(Vec<Option<OpIds>>, Option<AccountId>)], sets: &ScopeSets) -> Result<Option<BulkWritten>, Transient> {
        let mut sp = conn.begin().await?;
        match self.bulk_statements(&mut sp, preps, ops, keyed, sets).await {
            Ok(written) => {
                sp.commit().await?;
                Ok(Some(written))
            }
            Err(error) => {
                tracing::debug!(event = "firehose_bulk_arm_failed", %error, "the bulk arm failed; its ops take the per-op path");
                metrics::counter!(METRIC_BULK_FALLBACK).increment(1);
                sp.rollback().await?;
                Ok(None)
            }
        }
    }

    async fn bulk_statements(&self, conn: &mut PgConnection, preps: &[Prepped<'_>], ops: &[BulkOp], keyed: &[(Vec<Option<OpIds>>, Option<AccountId>)], sets: &ScopeSets) -> Result<BulkWritten, sqlx::Error> {
        #[cfg(any(test, feature = "testing"))]
        if crate::test_support::hooks::injected_in(crate::test_support::hooks::WRITER_BULK_FAILS, &self.pool, "*") {
            return Err(sqlx::Error::Protocol("injected bulk arm failure".into()));
        }
        let upsert = |b: &BulkOp| -> &Upsert {
            match &preps[b.commit].prepared[b.op] {
                Prepared::Upsert(u) => u,
                _ => unreachable!("the bulk arm takes upserts only"),
            }
        };
        let rev_of = |b: &BulkOp| rev_value(preps[b.commit].item.rev);
        // Collapse: each record key's op with the highest rev.
        let mut best: std::collections::BTreeMap<(i16, AccountId, i64), BulkOp> = std::collections::BTreeMap::new();
        for b in ops {
            let (table, author, rkey) = match &keyed[b.commit].0[b.op] {
                Some(OpIds::Subject(s)) => (if matches!(upsert(b).body, Body::Like(_)) { COLL_LIKE } else { COLL_REPOST }, s.author, s.rkey),
                Some(OpIds::Graph(g)) => (COLL_FOLLOW, g.author, g.rkey),
                _ => continue,
            };
            best.entry((table, author, rkey)).and_modify(|kept| {
                if rev_of(b) > rev_of(kept) {
                    *kept = *b;
                }
            }).or_insert(*b);
        }
        let mut written: std::collections::HashMap<(i16, AccountId, i64), bool> = std::collections::HashMap::new();
        let mut updated: Vec<(i16, AccountId, i64)> = Vec::new();
        let mut entries = Vec::new();
        let recording = sets.recording();
        for table in [COLL_LIKE, COLL_REPOST, COLL_FOLLOW] {
            let rows: Vec<&BulkOp> = best.iter().filter(|((t, ..), _)| *t == table).map(|(_, b)| b).collect();
            if rows.is_empty() {
                continue;
            }
            let returned: Vec<(AccountId, i64, bool)> = if table == COLL_FOLLOW {
                bulk_follows(conn, &rows.iter().map(|b| (keyed[b.commit].0[b.op].as_ref(), upsert(b), rev_of(b))).collect::<Vec<_>>()).await?
            } else {
                bulk_subjects(conn, table, &rows.iter().map(|b| (keyed[b.commit].0[b.op].as_ref(), upsert(b), rev_of(b))).collect::<Vec<_>>()).await?
            };
            for (author, rkey, inserted) in returned {
                written.insert((table, author, rkey), true);
                if !inserted {
                    updated.push((table, author, rkey));
                }
            }
            // Side effects of the rows written: a repost's feed item, and a
            // trial's entries.
            let mut feed: Vec<(AccountId, i64, AccountId, i64, DateTime<Utc>)> = Vec::new();
            let mut unfed: Vec<(AccountId, i64)> = Vec::new();
            for b in &rows {
                let u = upsert(b);
                let ids = keyed[b.commit].0[b.op].as_ref();
                let key = match ids {
                    Some(OpIds::Subject(s)) => (s.author, s.rkey),
                    Some(OpIds::Graph(g)) => (g.author, g.rkey),
                    _ => continue,
                };
                if !written.contains_key(&(table, key.0, key.1)) {
                    continue;
                }
                let shadow = recording.as_ref().map(|r| crate::aggregations::admit_as(&u.input, sets, r.mode, r.breadth));
                let trial_row = shadow.is_some_and(|a| !matches!(a, Admission::Admit(rule) if rule != AdmitRule::PublicRootGate));
                if trial_row {
                    entries.extend(trial_entries(u, ids, preps[b.commit].item.rev));
                }
                if table == COLL_REPOST && !sets.public.mode.off_rule() && full_feed(sets, &u.body)
                    && let (Body::Repost(s), Some(OpIds::Subject(k))) = (&u.body, ids)
                {
                    match k.subject {
                        StoredRef::Whole { author: post_author, coll: COLL_POST, rkey: post_rkey } => {
                            feed.push((k.author, k.rkey, post_author, post_rkey, s.created_at));
                            let start_feed = recording.as_ref().is_none_or(|r| !r.mode.off_rule() && sets.in_scope(&u.input.author));
                            if !start_feed {
                                entries.push(crate::indexing::trial::Entry::new(crate::indexing::trial::TrialTable::FeedItems, k.author, k.rkey, 1));
                            }
                        }
                        _ => unfed.push((k.author, k.rkey)),
                    }
                }
            }
            if !feed.is_empty() {
                let o: Vec<AccountId> = feed.iter().map(|f| f.0).collect();
                let r: Vec<i64> = feed.iter().map(|f| f.1).collect();
                let pa: Vec<AccountId> = feed.iter().map(|f| f.2).collect();
                let pr: Vec<i64> = feed.iter().map(|f| f.3).collect();
                let at: Vec<DateTime<Utc>> = feed.iter().map(|f| f.4).collect();
                sqlx::query(
                    "INSERT INTO feed_items (originator, is_repost, src_rkey, kind, post_author, post_rkey, sort_at) \
                     SELECT o, true, r, $6, pa, pr, at FROM unnest($1::int[], $2::bigint[], $3::int[], $4::bigint[], $5::timestamptz[]) AS t(o, r, pa, pr, at) \
                     ORDER BY o, r \
                     ON CONFLICT (originator, is_repost, src_rkey) DO UPDATE SET kind = EXCLUDED.kind, \
                       post_author = EXCLUDED.post_author, post_rkey = EXCLUDED.post_rkey, sort_at = EXCLUDED.sort_at",
                )
                .bind(&o)
                .bind(&r)
                .bind(&pa)
                .bind(&pr)
                .bind(&at)
                .bind(FEED_REPOST)
                .execute(&mut *conn)
                .await?;
            }
            if !unfed.is_empty() {
                let (o, r): (Vec<AccountId>, Vec<i64>) = unfed.into_iter().unzip();
                sqlx::query("DELETE FROM feed_items f USING unnest($1::int[], $2::bigint[]) AS t(o, r) WHERE f.originator = t.o AND f.is_repost AND f.src_rkey = t.r")
                    .bind(&o)
                    .bind(&r)
                    .execute(&mut *conn)
                    .await?;
            }
        }
        // An updated row's odd references that its new version no longer has.
        let mut stale: (Vec<i16>, Vec<AccountId>, Vec<i64>, Vec<i16>) = Default::default();
        for (table, author, rkey) in &updated {
            let Some(b) = best.get(&(*table, *author, *rkey)) else {
                continue;
            };
            let (odd_table, slots): (OddTable, Vec<(Slot, bool)>) = match &keyed[b.commit].0[b.op] {
                Some(OpIds::Subject(s)) => (
                    if *table == COLL_LIKE { OddTable::Likes } else { OddTable::Reposts },
                    vec![(Slot::Subject, s.subject.odd_raw().is_some()), (Slot::Via, s.via.as_ref().and_then(|(r, _)| r.odd_raw()).is_some())],
                ),
                Some(OpIds::Graph(g)) => (OddTable::Follows, vec![(Slot::Via, g.via.as_ref().and_then(|(r, _)| r.odd_raw()).is_some())]),
                _ => continue,
            };
            for (slot, odd) in slots {
                if !odd {
                    stale.0.push(odd_table.id());
                    stale.1.push(*author);
                    stale.2.push(*rkey);
                    stale.3.push(slot.id());
                }
            }
        }
        if !stale.0.is_empty() {
            sqlx::query(
                "DELETE FROM odd_refs o USING unnest($1::smallint[], $2::int[], $3::bigint[], $4::smallint[]) AS d(tbl, author, rkey, slot) \
                 WHERE o.tbl = d.tbl AND o.author = d.author AND o.rkey = d.rkey AND o.slot = d.slot",
            )
            .bind(&stale.0)
            .bind(&stale.1)
            .bind(&stale.2)
            .bind(&stale.3)
            .execute(&mut *conn)
            .await?;
        }
        // Each op's outcome: its key's, as the per-op path in order would
        // leave it.
        let out = ops
            .iter()
            .map(|b| {
                let key = match &keyed[b.commit].0[b.op] {
                    Some(OpIds::Subject(s)) => (if matches!(upsert(b).body, Body::Like(_)) { COLL_LIKE } else { COLL_REPOST }, s.author, s.rkey),
                    Some(OpIds::Graph(g)) => (COLL_FOLLOW, g.author, g.rkey),
                    _ => (0, 0, 0),
                };
                (*b, written.contains_key(&key))
            })
            .collect();
        Ok(BulkWritten { written: out, entries })
    }
}

/// Columns of the subject tables' rows, one array each.
#[derive(Default)]
struct SubjectRows {
    author: Vec<AccountId>,
    rkey: Vec<i64>,
    subj_author: Vec<Option<AccountId>>,
    subj_coll: Vec<i16>,
    subj_rkey: Vec<Option<i64>>,
    subj_cid: Vec<Option<Vec<u8>>>,
    rev: Vec<i64>,
    created_at: Vec<DateTime<Utc>>,
    via_author: Vec<Option<AccountId>>,
    via_coll: Vec<Option<i16>>,
    via_rkey: Vec<Option<i64>>,
    via_cid: Vec<Option<Vec<u8>>>,
    odd_subject: Vec<Option<String>>,
    odd_via: Vec<Option<String>>,
}

/// Likes or reposts (`coll`) in one statement: the rows written, and
/// whether each was inserted.
async fn bulk_subjects(conn: &mut PgConnection, coll: i16, rows: &[(Option<&OpIds>, &Upsert, i64)]) -> Result<Vec<(AccountId, i64, bool)>, sqlx::Error> {
    let (table, odd) = if coll == COLL_LIKE { ("likes", OddTable::Likes) } else { ("reposts", OddTable::Reposts) };
    let mut c: SubjectRows = Default::default();
    for (ids, u, rev) in rows {
        let (Some(OpIds::Subject(ids)), Body::Like(s) | Body::Repost(s)) = (ids, &u.body) else {
            continue;
        };
        let (sa, sc, sr) = ids.subject.columns();
        let (va, vc, vr) = match &ids.via {
            Some((r, _)) => {
                let (a, c, k) = r.columns();
                (a, Some(c), k)
            }
            None => (None, None, None),
        };
        c.author.push(ids.author);
        c.rkey.push(ids.rkey);
        c.subj_author.push(sa);
        c.subj_coll.push(sc);
        c.subj_rkey.push(sr);
        c.subj_cid.push(ids.subject_cid.clone());
        c.rev.push(*rev);
        c.created_at.push(s.created_at);
        c.via_author.push(va);
        c.via_coll.push(vc);
        c.via_rkey.push(vr);
        c.via_cid.push(ids.via.as_ref().and_then(|(_, cid)| cid.clone()));
        c.odd_subject.push(ids.subject.odd_raw().map(str::to_string));
        c.odd_via.push(ids.via.as_ref().and_then(|(r, _)| r.odd_raw()).map(str::to_string));
    }
    sqlx::query_as(&format!(
        "WITH t AS (SELECT * FROM unnest($1::int[], $2::bigint[], $3::int[], $4::smallint[], $5::bigint[], $6::bytea[], $7::bigint[], $8::timestamptz[], \
                                         $9::int[], $10::smallint[], $11::bigint[], $12::bytea[], $13::text[], $14::text[]) \
                    AS t(author, rkey, subj_author, subj_coll, subj_rkey, subj_cid, rev, created_at, via_author, via_coll, via_rkey, via_cid, odd_subject, odd_via)), \
         up AS ( \
           INSERT INTO {table} (author, rkey, subj_author, subj_coll, subj_rkey, subj_cid, rev, created_at, via_author, via_coll, via_rkey, via_cid) \
           SELECT author, rkey, subj_author, subj_coll, subj_rkey, subj_cid, rev, created_at, via_author, via_coll, via_rkey, via_cid FROM t \
           WHERE NOT EXISTS (SELECT 1 FROM record_tombstones rt WHERE rt.author = t.author AND rt.coll = $15 AND rt.rkey = t.rkey AND rt.rev >= t.rev) \
           ORDER BY author, rkey \
           ON CONFLICT (author, rkey) DO UPDATE SET subj_author = EXCLUDED.subj_author, subj_coll = EXCLUDED.subj_coll, \
             subj_rkey = EXCLUDED.subj_rkey, subj_cid = EXCLUDED.subj_cid, rev = EXCLUDED.rev, \
             created_at = EXCLUDED.created_at, via_author = EXCLUDED.via_author, via_coll = EXCLUDED.via_coll, \
             via_rkey = EXCLUDED.via_rkey, via_cid = EXCLUDED.via_cid \
           WHERE {table}.rev < EXCLUDED.rev \
           RETURNING author, rkey, (xmax = 0) AS inserted), \
         odd AS ( \
           INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
           SELECT $16, up.author, up.rkey, v.slot, v.raw FROM up JOIN t ON t.author = up.author AND t.rkey = up.rkey \
           CROSS JOIN LATERAL (VALUES ($17::smallint, t.odd_subject), ($18::smallint, t.odd_via)) AS v(slot, raw) \
           WHERE v.raw IS NOT NULL \
           ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw) \
         SELECT author, rkey, inserted FROM up"
    ))
    .bind(&c.author)
    .bind(&c.rkey)
    .bind(&c.subj_author)
    .bind(&c.subj_coll)
    .bind(&c.subj_rkey)
    .bind(&c.subj_cid)
    .bind(&c.rev)
    .bind(&c.created_at)
    .bind(&c.via_author)
    .bind(&c.via_coll)
    .bind(&c.via_rkey)
    .bind(&c.via_cid)
    .bind(&c.odd_subject)
    .bind(&c.odd_via)
    .bind(coll)
    .bind(odd.id())
    .bind(Slot::Subject.id())
    .bind(Slot::Via.id())
    .fetch_all(conn)
    .await
}

/// Follows in one statement: the rows written, and whether each was
/// inserted.
async fn bulk_follows(conn: &mut PgConnection, rows: &[(Option<&OpIds>, &Upsert, i64)]) -> Result<Vec<(AccountId, i64, bool)>, sqlx::Error> {
    #[allow(clippy::type_complexity)]
    let mut c: (Vec<AccountId>, Vec<i64>, Vec<AccountId>, Vec<i64>, Vec<DateTime<Utc>>, Vec<Option<AccountId>>, Vec<Option<i16>>, Vec<Option<i64>>, Vec<Option<Vec<u8>>>, Vec<Option<String>>) = Default::default();
    for (ids, u, rev) in rows {
        let (Some(OpIds::Graph(ids)), Body::Follow(g)) = (ids, &u.body) else {
            continue;
        };
        let (va, vc, vr) = match &ids.via {
            Some((r, _)) => {
                let (a, c, k) = r.columns();
                (a, Some(c), k)
            }
            None => (None, None, None),
        };
        c.0.push(ids.author);
        c.1.push(ids.rkey);
        c.2.push(ids.subject);
        c.3.push(*rev);
        c.4.push(g.created_at);
        c.5.push(va);
        c.6.push(vc);
        c.7.push(vr);
        c.8.push(ids.via.as_ref().and_then(|(_, cid)| cid.clone()));
        c.9.push(ids.via.as_ref().and_then(|(r, _)| r.odd_raw()).map(str::to_string));
    }
    sqlx::query_as(
        "WITH t AS (SELECT * FROM unnest($1::int[], $2::bigint[], $3::int[], $4::bigint[], $5::timestamptz[], $6::int[], $7::smallint[], $8::bigint[], $9::bytea[], $10::text[]) \
                    AS t(author, rkey, subject, rev, created_at, via_author, via_coll, via_rkey, via_cid, odd_via)), \
         up AS ( \
           INSERT INTO follows (author, rkey, subject, rev, created_at, via_author, via_coll, via_rkey, via_cid) \
           SELECT author, rkey, subject, rev, created_at, via_author, via_coll, via_rkey, via_cid FROM t \
           WHERE NOT EXISTS (SELECT 1 FROM record_tombstones rt WHERE rt.author = t.author AND rt.coll = $11 AND rt.rkey = t.rkey AND rt.rev >= t.rev) \
           ORDER BY author, rkey \
           ON CONFLICT (author, rkey) DO UPDATE SET subject = EXCLUDED.subject, rev = EXCLUDED.rev, \
             created_at = EXCLUDED.created_at, via_author = EXCLUDED.via_author, via_coll = EXCLUDED.via_coll, \
             via_rkey = EXCLUDED.via_rkey, via_cid = EXCLUDED.via_cid \
           WHERE follows.rev < EXCLUDED.rev \
           RETURNING author, rkey, (xmax = 0) AS inserted), \
         odd AS ( \
           INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
           SELECT $12, up.author, up.rkey, $13, t.odd_via FROM up JOIN t ON t.author = up.author AND t.rkey = up.rkey \
           WHERE t.odd_via IS NOT NULL \
           ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw) \
         SELECT author, rkey, inserted FROM up",
    )
    .bind(&c.0)
    .bind(&c.1)
    .bind(&c.2)
    .bind(&c.3)
    .bind(&c.4)
    .bind(&c.5)
    .bind(&c.6)
    .bind(&c.7)
    .bind(&c.8)
    .bind(&c.9)
    .bind(COLL_FOLLOW)
    .bind(OddTable::Follows.id())
    .bind(Slot::Via.id())
    .fetch_all(conn)
    .await
}

/// One commit as the stream delivered it, for [`Writer::apply_batch`].
#[derive(Debug, Clone, Copy)]
pub struct LiveCommit<'a> {
    pub relay: Option<&'a str>,
    pub repo: &'a str,
    pub rev: &'a str,
    pub since: Option<&'a str>,
    pub ops: &'a [RawOp],
    pub options: ApplyOptions,
    pub tier: super::tier::CopyTier,
    pub stream: Option<LiveStream>,
}

/// A commit prepared under the read guard.
struct Prepped<'a> {
    item: LiveCommit<'a>,
    prepared: Vec<Prepared>,
    outline: Vec<crate::thread_outline::ops::Op>,
    admissions: Vec<Option<Admission>>,
    plans: Vec<GrowthPlan>,
    lock_dids: Vec<String>,
    lock_uris: Vec<String>,
    owner_side: bool,
    tracked: bool,
    /// Full indexing's continuity runs for it.
    continuity: Option<LiveStream>,
    /// Nothing to write: no transaction.
    skip: bool,
    /// An op may change the repo's owner rows.
    owner_rows: bool,
    /// It may share a transaction with other commits.
    batchable: bool,
    /// Its full-arm admissions while a trial records.
    full_decisions: u64,
}

/// One commit's results inside the transaction.
struct CommitOut {
    report: ApplyReport,
    effects: MemoryEffects,
    copied: copy::Effects,
    /// A failed op of an enabled group: a hole in full's chain.
    failed_enabled: bool,
}

/// What every op of one commit is applied with.
struct OpCtx<'a> {
    options: ApplyOptions,
    repo: &'a str,
    rev: &'a str,
    sets: &'a ScopeSets,
    /// A full trial's entries written earlier in the transaction and not
    /// yet in `full_trial_rows`.
    pending: &'a [crate::indexing::trial::Entry],
}

/// The names one commit's op ids need, before interning.
struct OpNames<'a> {
    /// Per op, the admitted upsert that writes ids.
    admitted: Vec<Option<&'a Upsert>>,
    /// Record keys a delete or a rejected follow or block may tombstone.
    tombstoning: Vec<&'a str>,
    /// Every account named, the repo first.
    dids: Vec<String>,
    /// Every reference named, as URIs.
    uris: Vec<&'a str>,
}

/// The names a commit's ops intern, or `None` when they intern nothing.
fn op_names<'a>(repo: &str, prepared: &'a [Prepared], admissions: &[Option<Admission>]) -> Option<OpNames<'a>> {
    let admitted: Vec<Option<&Upsert>> = prepared
        .iter()
        .zip(admissions)
        .map(|(p, a)| match (p, a) {
            (Prepared::Upsert(u), Some(Admission::Admit(rule))) if *rule != AdmitRule::PublicRootGate => match &u.body {
                Body::Follow(_) | Body::Block(_) | Body::Like(_) | Body::Repost(_) | Body::Post(_) | Body::Profile(_) => Some(u.as_ref()),
                Body::Row(row) if matches!(row.layout, Layout::Keyed { .. }) => Some(u.as_ref()),
                _ => None,
            },
            // A member's post under the off rule writes its reference.
            (Prepared::Upsert(u), Some(Admission::GrowOnly)) if matches!(u.body, Body::Post(_)) => Some(u.as_ref()),
            _ => None,
        })
        .collect();
    // The ops that may leave a tombstone: deletes of public records, and
    // the rejected follows and blocks that take their own path.
    let tombstoning: Vec<&str> = prepared
        .iter()
        .zip(admissions)
        .filter_map(|(p, a)| match (p, a) {
            (Prepared::Delete(d), _) if !matches!(d.kind, RecordKind::PrivatePost | RecordKind::PrivateGate) => d.uri.rsplit('/').next(),
            (Prepared::Upsert(u), Some(Admission::Reject(_))) if matches!(u.body, Body::Follow(_) | Body::Block(_)) => Some(u.rkey.as_str()),
            _ => None,
        })
        .collect();
    if admitted.iter().all(Option::is_none) && tombstoning.is_empty() {
        return None;
    }
    // The references the rows name, as URIs.
    let mut dids = vec![repo.to_string()];
    let mut uris: Vec<&str> = Vec::new();
    for u in admitted.iter().flatten() {
        match &u.body {
            Body::Follow(g) | Body::Block(g) => {
                dids.push(g.subject_did.clone());
                uris.extend(g.via.as_ref().map(|v| v.uri.as_str()));
            }
            Body::Like(s) | Body::Repost(s) => {
                uris.push(&s.subject.uri);
                uris.extend(s.via.as_ref().map(|v| v.uri.as_str()));
            }
            Body::Post(p) => {
                uris.extend(post_references(p));
                dids.extend(p.mention_dids.iter().cloned());
            }
            Body::Row(row) => {
                for (_, cell) in &row.cells {
                    match cell {
                        Cell::Ref(_, uri) => uris.push(uri),
                        Cell::Account(did) => dids.push(did.clone()),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    dids.extend(uris.iter().filter_map(|u| ref_did(u)));
    Some(OpNames { admitted, tombstoning, dids, uris })
}

/// The record keys a commit's ops intern, once its accounts are.
fn op_keys(repo: &str, names: &OpNames<'_>, accounts: &std::collections::HashMap<String, AccountId>) -> Vec<(AccountId, String)> {
    let Some(&author) = accounts.get(repo) else {
        return Vec::new();
    };
    // A row keyed by its author or collection, and a profile, has no key
    // of its own.
    let own_key = |u: &Upsert| !matches!(&u.body, Body::Profile(_) | Body::Row(Row { layout: Layout::Keyed { key: RowKey::Author | RowKey::Coll, .. }, .. }));
    let mut keys: Vec<(AccountId, String)> = names.admitted.iter().flatten().filter(|u| own_key(u)).map(|u| (author, u.rkey.clone())).collect();
    for u in names.admitted.iter().flatten() {
        if let Body::Row(row) = &u.body {
            keys.extend(row.cells.iter().filter_map(|(_, cell)| match cell {
                Cell::OwnRkey(rkey) => Some((author, rkey.clone())),
                _ => None,
            }));
        }
    }
    keys.extend(names.tombstoning.iter().map(|rkey| (author, (*rkey).to_string())));
    for uri in &names.uris {
        if let Some((did, rkey)) = ref_rkey(uri)
            && let Some(a) = accounts.get(&did)
        {
            keys.push((*a, rkey));
        }
    }
    keys
}

/// Full's post-lock status check for every repo of `repos` (with whether
/// Refract lists it): a deleted account, or one a takedown relay reports
/// non-active while `suspended_accounts = "refract_only"` and Refract does
/// not list it, has no record admitted by full's arm. One statement.
async fn full_arm_refusals(conn: &mut PgConnection, repos: &[(String, bool)], takedown_relays: &[String]) -> Result<std::collections::HashMap<String, RejectReason>, sqlx::Error> {
    if repos.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let (dids, restored): (Vec<String>, Vec<bool>) = repos.iter().cloned().unzip();
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT u.did, CASE \
           WHEN EXISTS (SELECT 1 FROM actors a WHERE a.id = d.id AND a.account_status = 'deleted') THEN 'deleted' \
           WHEN NOT u.restored AND EXISTS (SELECT 1 FROM relay_account_status r WHERE r.account = d.id AND r.relay = ANY($3)) THEN 'suspended' \
         END \
         FROM unnest($1::text[], $2::bool[]) AS u(did, restored) JOIN dids d ON d.did = u.did",
    )
    .bind(&dids)
    .bind(&restored)
    .bind(takedown_relays)
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(did, status)| match status.as_deref() {
            Some("deleted") => Some((did, RejectReason::Deleted)),
            Some("suspended") => Some((did, RejectReason::Suspended)),
            _ => None,
        })
        .collect())
}

/// One copy's continuity in a batch.
struct ContinuityCopy<'a> {
    /// Its commit's place in the batch.
    index: usize,
    account: AccountId,
    item: LiveCommit<'a>,
    stream: LiveStream,
    failed: bool,
}

/// Continuity for every copy of a batch, after its counts: the accounts'
/// existing `full_crawl` rows locked in account order; then, for each
/// account whose first copy in the batch is Whole or Covered and simply
/// chains (its row exists at the current generation, no Aside field, no
/// open link, `since` at or below `chain_rev`), `last_rev` and `chain_rev`
/// raised in one statement; then `on_copy` or `on_aside` for every other
/// copy, in account order and, within an account, in stream order. The
/// commits whose account was seen for the first time.
async fn batch_continuity(conn: &mut PgConnection, copies: &[ContinuityCopy<'_>], groups: &[String], crawl_generation: i64) -> Result<Vec<usize>, sqlx::Error> {
    use crate::indexing::crawl::continuity;
    let mut accounts: Vec<AccountId> = copies.iter().map(|c| c.account).collect();
    accounts.sort_unstable();
    accounts.dedup();
    if accounts.len() > 1 {
        sqlx::query("SELECT 1 FROM full_crawl WHERE account = ANY($1) ORDER BY account FOR UPDATE")
            .bind(&accounts)
            .execute(&mut *conn)
            .await?;
    }
    // Each account's first copy, when it may take the one statement.
    let mut fast: Vec<(AccountId, String, String)> = Vec::new();
    for &a in &accounts {
        if let Some(c) = copies.iter().find(|c| c.account == a)
            && c.item.tier != super::tier::CopyTier::Aside
            && !c.failed
            && let Some(since) = c.item.since
        {
            fast.push((a, c.item.rev.to_string(), since.to_string()));
        }
    }
    let chained: std::collections::HashSet<AccountId> = if fast.is_empty() {
        std::collections::HashSet::new()
    } else {
        let (a, r, s): (Vec<AccountId>, Vec<String>, Vec<String>) = fast.into_iter().fold((Vec::new(), Vec::new(), Vec::new()), |mut acc, (a, r, s)| {
            acc.0.push(a);
            acc.1.push(r);
            acc.2.push(s);
            acc
        });
        let rows: Vec<AccountId> = sqlx::query_scalar(
            "UPDATE full_crawl f SET last_rev = GREATEST(f.last_rev, c.rev COLLATE \"C\"), chain_rev = c.rev COLLATE \"C\" \
             FROM unnest($1::int[], $2::text[], $3::text[]) AS c(account, rev, since) \
             WHERE f.account = c.account AND f.chain_generation = $4 AND f.chain_rev IS NOT NULL \
               AND f.aside_rev IS NULL AND NOT f.uncovered \
               AND c.since COLLATE \"C\" <= f.chain_rev AND c.rev COLLATE \"C\" > f.chain_rev \
               AND NOT EXISTS (SELECT 1 FROM full_chain_links l WHERE l.account = f.account) \
             RETURNING f.account",
        )
        .bind(&a)
        .bind(&r)
        .bind(&s)
        .bind(crawl_generation)
        .fetch_all(&mut *conn)
        .await?;
        rows.into_iter().collect()
    };
    let mut first_sights = Vec::new();
    for &a in &accounts {
        let mut mine = copies.iter().filter(|c| c.account == a);
        if chained.contains(&a) {
            mine.next();
        }
        for c in mine {
            if c.item.tier == super::tier::CopyTier::Aside {
                continuity::on_aside(&mut *conn, c.account, c.item.rev, c.stream.ms, c.item.relay.unwrap_or("other")).await?;
            } else {
                let copy = continuity::Copy {
                    account: c.account,
                    rev: c.item.rev,
                    since: c.item.since,
                    stream_ms: c.stream.ms,
                    crawl_generation,
                    groups,
                    failed: c.failed,
                    stamped: c.stream.stamped,
                    carries_ops: !c.item.ops.is_empty(),
                };
                if continuity::on_copy(&mut *conn, &copy).await?.inserted {
                    first_sights.push(c.index);
                }
            }
        }
    }
    Ok(first_sights)
}

/// Whether the inbound-block pass writes a block with this admission, a
/// rejection being counted. A block is never grow-only (public-indexing
/// design §4.1); were it one, it would not be written.
fn inbound_block_admitted(admission: Admission) -> bool {
    debug_assert!(admission != Admission::GrowOnly, "a block is never grow-only");
    match admission {
        Admission::Admit(_) => true,
        Admission::Reject(reason) => {
            metrics::counter!(METRIC_SKIPPED, "reason" => reason.as_str()).increment(1);
            false
        }
        Admission::GrowOnly => false,
    }
}

/// The list a stored list block names. A subject that is not a whole list
/// reference makes no reference.
async fn list_block_target(conn: &mut PgConnection, uri: &str) -> Result<Option<String>, sqlx::Error> {
    let Some((author, rkey)) = crate::db::ids::record_key(&mut *conn, uri, crate::db::ids::COLL_LISTBLOCK).await? else {
        return Ok(None);
    };
    sqlx::query_scalar("SELECT at_uri(subj_author, subj_coll, subj_rkey) FROM list_blocks WHERE author = $1 AND rkey = $2 AND subj_coll = $3")
        .bind(author)
        .bind(rkey)
        .bind(COLL_LIST)
        .fetch_optional(conn)
        .await
        .map(Option::flatten)
}

/// In full, a post's or a repost's feed item is written for any author whose
/// group is on.
fn full_feed(sets: &ScopeSets, body: &Body) -> bool {
    use crate::config::FullGroup;
    let group = match body {
        Body::Post(_) => FullGroup::Posts,
        Body::Repost(_) => FullGroup::Reposts,
        _ => return false,
    };
    sets.public.breadth == crate::indexing::Breadth::Full && sets.full.kinds.contains(&group)
}

/// The record table of an upsert's body, by name.
fn trial_table_name(body: &Body) -> Option<&'static str> {
    use crate::indexing::trial::TrialTable as T;
    Some(match body {
        Body::Post(_) => T::Posts.name(),
        Body::Like(_) => T::Likes.name(),
        Body::Repost(_) => T::Reposts.name(),
        Body::Follow(_) => T::Follows.name(),
        Body::Block(_) => T::Blocks.name(),
        Body::Profile(_) => T::Actors.name(),
        Body::Row(row) => T::of_table(row.table)?.name(),
        Body::Private | Body::PrivateGate => return None,
    })
}

/// A trial row's record entries, from the ids it was written with: its
/// key, and the posts or account whose counts it moved.
fn trial_entries(u: &Upsert, ids: Option<&OpIds>, rev: &str) -> Vec<crate::indexing::trial::Entry> {
    use crate::indexing::trial::{Entry, TrialTable as T};
    let post = |r: &Option<StoredRef>| match r {
        Some(StoredRef::Whole { author, coll: COLL_POST, rkey }) => Some((*author, *rkey)),
        _ => None,
    };
    let entry = match (&u.body, ids) {
        (Body::Post(_), Some(OpIds::Post(k))) => Entry { s: post(&k.parent).map(|(a, r)| (a, Some(r))), q: post(&k.quote), ..Entry::new(T::Posts, k.author, k.rkey, 0) },
        (Body::Like(_) | Body::Repost(_), Some(OpIds::Subject(k))) => {
            let tbl = if matches!(u.body, Body::Like(_)) { T::Likes } else { T::Reposts };
            Entry { s: post(&Some(k.subject.clone())).map(|(a, r)| (a, Some(r))), ..Entry::new(tbl, k.author, k.rkey, 0) }
        }
        (Body::Follow(_), Some(OpIds::Graph(g))) => Entry { s: Some((g.subject, None)), ..Entry::new(T::Follows, g.author, g.rkey, 0) },
        (Body::Block(_), Some(OpIds::Graph(g))) => Entry::new(T::Blocks, g.author, g.rkey, 0),
        (Body::Profile(_), Some(OpIds::Profile(p))) => Entry { rev: Some(rev_value(rev)), ..Entry::new(T::Actors, p.author, 0, 0) },
        (Body::Row(row), Some(OpIds::Row(r))) => {
            let Some(tbl) = T::of_table(row.table) else {
                return Vec::new();
            };
            match row.layout {
                Layout::Keyed { key: RowKey::Author, .. } => Entry::new(tbl, r.author, 0, 0),
                Layout::Keyed { key: RowKey::Coll, .. } => Entry::new(tbl, r.author, 0, i16::try_from(r.key).unwrap_or(0)),
                Layout::Keyed { key: RowKey::Rkey, .. } => Entry::new(tbl, r.author, r.key, 0),
                Layout::ByUri { .. } => return Vec::new(),
            }
        }
        _ => return Vec::new(),
    };
    vec![entry]
}

/// Whether the row a delete removed is in a full trial's record: among
/// `pending`, the entries the transaction wrote that are not in
/// `full_trial_rows` yet, or there.
async fn removed_row_recorded(conn: &mut PgConnection, kind: RecordKind, uri: &str, pending: &[crate::indexing::trial::Entry]) -> Result<bool, sqlx::Error> {
    use crate::indexing::trial::TrialTable as T;
    let (tbl, b, c) = match kind {
        RecordKind::Post => (T::Posts, "k.rkey", "0"),
        RecordKind::Like => (T::Likes, "k.rkey", "0"),
        RecordKind::Repost => (T::Reposts, "k.rkey", "0"),
        RecordKind::Follow => (T::Follows, "k.rkey", "0"),
        RecordKind::Block => (T::Blocks, "k.rkey", "0"),
        RecordKind::Profile => (T::Actors, "0", "0"),
        RecordKind::Table("labeler_services") => (T::LabelerServices, "0", "0"),
        RecordKind::Table("actor_self_records") => (T::ActorSelfRecords, "0", "k.coll"),
        RecordKind::Table(t) => match T::of_table(t) {
            Some(tbl) => (tbl, "k.rkey", "0"),
            None => return Ok(false),
        },
        RecordKind::PublicRootGate => (T::Threadgates, "k.rkey", "0"),
        RecordKind::PrivatePost | RecordKind::PrivateGate => return Ok(false),
    };
    let pending: Vec<&crate::indexing::trial::Entry> = pending.iter().filter(|e| e.tbl == tbl).collect();
    let (pa, pb, pc): (Vec<i32>, Vec<i64>, Vec<i16>) = (pending.iter().map(|e| e.a).collect(), pending.iter().map(|e| e.b).collect(), pending.iter().map(|e| e.c).collect());
    sqlx::query_scalar(&format!(
        "SELECT EXISTS (SELECT 1 FROM ref_of($1) k JOIN unnest($3::int[], $4::bigint[], $5::smallint[]) AS r(a, b, c) ON r.a = k.author AND r.b = {b} AND r.c = {c}) \
             OR EXISTS (SELECT 1 FROM ref_of($1) k JOIN full_trial_rows r ON r.tbl = $2 AND r.a = k.author AND r.b = {b} AND r.c = {c})"
    ))
    .bind(uri)
    .bind(tbl.code())
    .bind(&pa)
    .bind(&pb)
    .bind(&pc)
    .fetch_one(conn)
    .await
}

/// The key a tombstone of `uri` would have, when no tombstone has it yet.
async fn new_tombstone_key(conn: &mut PgConnection, uri: &str) -> Result<Option<(i32, i64, i16)>, sqlx::Error> {
    type Key = (Option<i32>, Option<i64>, Option<i16>, bool);
    let key: Option<Key> = sqlx::query_as(
        "SELECT k.author, k.rkey, k.coll, EXISTS (SELECT 1 FROM record_tombstones t WHERE t.author = k.author AND t.coll = k.coll AND t.rkey = k.rkey) \
         FROM ref_of($1) k",
    )
    .bind(uri)
    .fetch_optional(conn)
    .await?;
    Ok(match key {
        Some((Some(a), Some(rkey), Some(coll), false)) => Some((a, rkey, coll)),
        _ => None,
    })
}

async fn tombstoned(conn: &mut PgConnection, uri: &str, rev: &str) -> Result<bool, sqlx::Error> {
    tombstones::tombstoned_at(conn, uri, rev).await
}

/// The references a post names: its reply root and parent, and its quote.
fn post_references(p: &PostRecord) -> impl Iterator<Item = &str> {
    [p.reply_root.as_ref().map(|r| r.uri.as_str()), p.reply_parent.as_ref().map(|r| r.uri.as_str()), p.quote_uri.as_deref()]
        .into_iter()
        .flatten()
}

/// A post's row ids from ids already interned, with its record encoded.
async fn post_ids(
    pool: &PgPool,
    accounts: &std::collections::HashMap<String, AccountId>,
    rkeys: &std::collections::HashMap<(AccountId, String), i64>,
    key: (AccountId, i64),
    u: &Upsert,
    p: &PostRecord,
) -> Result<PostIds, sqlx::Error> {
    let reference = |uri: &str| stored_ref(uri, accounts, rkeys);
    let mention_ids: Vec<AccountId> = p.mention_dids.iter().filter_map(|d| accounts.get(d).copied()).collect();
    Ok(PostIds {
        author: key.0,
        rkey: key.1,
        root: p.reply_root.as_ref().map(|r| reference(&r.uri)),
        parent: p.reply_parent.as_ref().map(|r| reference(&r.uri)),
        quote: p.quote_uri.as_deref().map(reference),
        mention_ids: (!mention_ids.is_empty()).then_some(mention_ids),
        created_at: p.created_at,
        cid: cid_to_db(&u.cid),
        record: records::encode(pool, records::FAMILY_POSTS, &u.record).await?,
    })
}

/// A post's last-writer-wins upsert, with its search row when `search` (its
/// author is in S or a member; a written post of anyone else has none).
/// Odd references keep their text in `odd_refs`, written in the same
/// statement; for each reference the new version has that is not odd, a
/// second statement removes any text an older version left. Returns whether
/// the row was written.
async fn upsert_post(conn: &mut PgConnection, ids: &PostIds, p: &PostRecord, rev: &str, search: bool) -> Result<bool, sqlx::Error> {
    let columns = |r: &Option<StoredRef>| match r {
        Some(r) => {
            let (a, c, k) = r.columns();
            (a, Some(c), k)
        }
        None => (None, None, None),
    };
    let (root_author, root_coll, root_rkey) = columns(&ids.root);
    let (parent_author, parent_coll, parent_rkey) = columns(&ids.parent);
    let (quote_author, quote_coll, quote_rkey) = columns(&ids.quote);
    fn odd(r: &Option<StoredRef>) -> Option<&str> {
        r.as_ref().and_then(StoredRef::odd_raw)
    }
    let written: Option<bool> = sqlx::query_scalar(
        "WITH up AS ( \
           INSERT INTO posts (author, rkey, cid, rev, created_at, root_author, root_coll, root_rkey, \
             parent_author, parent_coll, parent_rkey, quote_author, quote_coll, quote_rkey, embed_kind, mention_ids, record) \
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) \
           ON CONFLICT (author, rkey) DO UPDATE SET cid = EXCLUDED.cid, rev = EXCLUDED.rev, created_at = EXCLUDED.created_at, \
             root_author = EXCLUDED.root_author, root_coll = EXCLUDED.root_coll, root_rkey = EXCLUDED.root_rkey, \
             parent_author = EXCLUDED.parent_author, parent_coll = EXCLUDED.parent_coll, parent_rkey = EXCLUDED.parent_rkey, \
             quote_author = EXCLUDED.quote_author, quote_coll = EXCLUDED.quote_coll, quote_rkey = EXCLUDED.quote_rkey, \
             embed_kind = EXCLUDED.embed_kind, mention_ids = EXCLUDED.mention_ids, record = EXCLUDED.record, \
             updated_at = CASE WHEN posts.cid IS DISTINCT FROM EXCLUDED.cid THEN now() ELSE posts.updated_at END \
           WHERE posts.rev < EXCLUDED.rev \
           RETURNING (xmax = 0) AS inserted, author, rkey), \
         odd AS ( \
           INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
           SELECT 1, up.author, up.rkey, v.slot, v.raw \
           FROM up, (VALUES (1::smallint, $18::text), (2::smallint, $19::text), (3::smallint, $20::text)) AS v(slot, raw) \
           WHERE v.raw IS NOT NULL \
           ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw), \
         search AS ( \
           INSERT INTO post_search (author, rkey, created_at, text, search_tsv, tags, link_domains, link_urls, lang_prefixes, mention_ids) \
           SELECT up.author, up.rkey, $5, $21, to_tsvector('simple', $21), $22, $23, $24, $25, $16 FROM up WHERE $26 \
           ON CONFLICT (author, rkey) DO UPDATE SET created_at = EXCLUDED.created_at, text = EXCLUDED.text, \
             search_tsv = EXCLUDED.search_tsv, tags = EXCLUDED.tags, link_domains = EXCLUDED.link_domains, \
             link_urls = EXCLUDED.link_urls, lang_prefixes = EXCLUDED.lang_prefixes, mention_ids = EXCLUDED.mention_ids), \
         unsearched AS (DELETE FROM post_search s USING up WHERE NOT $26 AND s.author = up.author AND s.rkey = up.rkey) \
         SELECT inserted FROM up",
    )
    .bind(ids.author)
    .bind(ids.rkey)
    .bind(&ids.cid)
    .bind(rev_value(rev))
    .bind(p.created_at)
    .bind(root_author)
    .bind(root_coll)
    .bind(root_rkey)
    .bind(parent_author)
    .bind(parent_coll)
    .bind(parent_rkey)
    .bind(quote_author)
    .bind(quote_coll)
    .bind(quote_rkey)
    .bind(embed_kind(p.embed.as_ref()))
    .bind(ids.mention_ids.as_deref())
    .bind(&ids.record)
    .bind(odd(&ids.root))
    .bind(odd(&ids.parent))
    .bind(odd(&ids.quote))
    .bind(&p.text)
    .bind(&p.extract.tags)
    .bind(&p.extract.link_domains)
    .bind(&p.extract.link_urls)
    .bind(&p.extract.lang_prefixes)
    .bind(search)
    .fetch_optional(&mut *conn)
    .await?;
    let whole: Vec<i16> = [(Slot::Root, &ids.root), (Slot::Parent, &ids.parent), (Slot::Quote, &ids.quote)]
        .into_iter()
        .filter(|(_, r)| odd(r).is_none())
        .map(|(slot, _)| slot.id())
        .collect();
    // Only an updated row can hold an odd reference an older version left.
    if written == Some(false) && !whole.is_empty() {
        sqlx::query("DELETE FROM odd_refs WHERE tbl = $1 AND author = $2 AND rkey = $3 AND slot = ANY($4)")
            .bind(OddTable::Posts.id())
            .bind(ids.author)
            .bind(ids.rkey)
            .bind(&whole)
            .execute(conn)
            .await?;
    }
    Ok(written.is_some())
}

/// The last-writer-wins upsert of a member's post reference: the accounts the post replies to and
/// quotes, as the scope rebuild reads them (a reference whose authority is
/// not a valid DID names none).
async fn upsert_post_ref(conn: &mut PgConnection, ids: &PostIds, rev: &str) -> Result<(), sqlx::Error> {
    let account = |r: &Option<StoredRef>| r.as_ref().and_then(|r| r.columns().0);
    sqlx::query(
        "INSERT INTO member_post_refs (author, rkey, rev, parent, root, quote, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (author, rkey) DO UPDATE SET rev = EXCLUDED.rev, parent = EXCLUDED.parent, root = EXCLUDED.root, \
           quote = EXCLUDED.quote, created_at = EXCLUDED.created_at \
         WHERE member_post_refs.rev < EXCLUDED.rev",
    )
    .bind(ids.author)
    .bind(ids.rkey)
    .bind(rev_value(rev))
    .bind(account(&ids.parent))
    .bind(account(&ids.root))
    .bind(account(&ids.quote))
    .bind(ids.created_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// A member's post as the private tier keeps its quote of a private post
/// (private posting §4.7): the quoted `postPrivate` URI, or `None` when it
/// quotes none, so an update that drops the quote removes the reference.
fn quote_ref(u: &Upsert, p: &PostRecord, rev: &str) -> QuoteRef {
    QuoteRef {
        uri: u.uri.clone(),
        author_did: u.input.author.clone(),
        cid: u.cid.clone(),
        rev: rev.to_string(),
        quoted_uri: p.quote_uri.clone().filter(|q| is_private_uri(q)),
        created_at: p.created_at,
    }
}

/// A like's or repost's last-writer-wins upsert, with its subject and `via`.
/// Odd references keep their text in `odd_refs`, written in the same
/// statement; when the new version has a slot that is not odd, a second
/// statement removes any text an older version left there. Returns whether
/// the row was written.
async fn upsert_subject(conn: &mut PgConnection, tbl: OddTable, ids: &SubjectIds, s: &SubjectRecord, rev: &str) -> Result<bool, sqlx::Error> {
    let table = if tbl == OddTable::Likes { "likes" } else { "reposts" };
    let (subj_author, subj_coll, subj_rkey) = ids.subject.columns();
    let (via_author, via_coll, via_rkey) = match &ids.via {
        Some((r, _)) => {
            let (a, c, k) = r.columns();
            (a, Some(c), k)
        }
        None => (None, None, None),
    };
    let via_cid = ids.via.as_ref().and_then(|(_, cid)| cid.as_deref());
    let odd_subject = ids.subject.odd_raw();
    let odd_via = ids.via.as_ref().and_then(|(r, _)| r.odd_raw());
    let written: Option<bool> = sqlx::query_scalar(&format!(
        "WITH up AS ( \
           INSERT INTO {table} (author, rkey, subj_author, subj_coll, subj_rkey, subj_cid, rev, created_at, \
             via_author, via_coll, via_rkey, via_cid) \
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
           ON CONFLICT (author, rkey) DO UPDATE SET subj_author = EXCLUDED.subj_author, subj_coll = EXCLUDED.subj_coll, \
             subj_rkey = EXCLUDED.subj_rkey, subj_cid = EXCLUDED.subj_cid, rev = EXCLUDED.rev, \
             created_at = EXCLUDED.created_at, via_author = EXCLUDED.via_author, via_coll = EXCLUDED.via_coll, \
             via_rkey = EXCLUDED.via_rkey, via_cid = EXCLUDED.via_cid \
           WHERE {table}.rev < EXCLUDED.rev \
           RETURNING (xmax = 0) AS inserted, author, rkey), \
         odd AS ( \
           INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
           SELECT $13, up.author, up.rkey, v.slot, v.raw \
           FROM up, (VALUES ($14::smallint, $15::text), ($16::smallint, $17::text)) AS v(slot, raw) \
           WHERE v.raw IS NOT NULL \
           ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw) \
         SELECT inserted FROM up"
    ))
    .bind(ids.author)
    .bind(ids.rkey)
    .bind(subj_author)
    .bind(subj_coll)
    .bind(subj_rkey)
    .bind(ids.subject_cid.as_deref())
    .bind(rev_value(rev))
    .bind(s.created_at)
    .bind(via_author)
    .bind(via_coll)
    .bind(via_rkey)
    .bind(via_cid)
    .bind(tbl.id())
    .bind(Slot::Subject.id())
    .bind(odd_subject)
    .bind(Slot::Via.id())
    .bind(odd_via)
    .fetch_optional(&mut *conn)
    .await?;
    let whole: Vec<i16> = [(Slot::Subject, odd_subject), (Slot::Via, odd_via)]
        .into_iter()
        .filter(|(_, odd)| odd.is_none())
        .map(|(slot, _)| slot.id())
        .collect();
    // Only an updated row can hold an odd reference an older version left.
    if written == Some(false) && !whole.is_empty() {
        sqlx::query("DELETE FROM odd_refs WHERE tbl = $1 AND author = $2 AND rkey = $3 AND slot = ANY($4)")
            .bind(tbl.id())
            .bind(ids.author)
            .bind(ids.rkey)
            .bind(&whole)
            .execute(conn)
            .await?;
    }
    Ok(written.is_some())
}

/// A follow's last-writer-wins upsert, with its `via` (the starter pack that
/// led to it). An odd `via` keeps its text in `odd_refs`, written in the
/// same statement; when the new version has no odd `via`, a second
/// statement removes any text an older version left. Returns `Some(true)`
/// when inserted, `Some(false)` when updated, `None` when LWW kept the
/// existing row.
async fn upsert_follow(conn: &mut PgConnection, ids: &GraphIds, g: &GraphRecord, rev: &str) -> Result<Option<bool>, sqlx::Error> {
    let (via_author, via_coll, via_rkey) = match &ids.via {
        Some((r, _)) => {
            let (a, c, k) = r.columns();
            (a, Some(c), k)
        }
        None => (None, None, None),
    };
    let via_cid = ids.via.as_ref().and_then(|(_, cid)| cid.as_deref());
    let odd = ids.via.as_ref().and_then(|(r, _)| r.odd_raw());
    let inserted: Option<bool> = sqlx::query_scalar(
        "WITH up AS ( \
           INSERT INTO follows (author, rkey, subject, rev, created_at, via_author, via_coll, via_rkey, via_cid) \
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
           ON CONFLICT (author, rkey) DO UPDATE SET subject = EXCLUDED.subject, rev = EXCLUDED.rev, \
             created_at = EXCLUDED.created_at, via_author = EXCLUDED.via_author, via_coll = EXCLUDED.via_coll, \
             via_rkey = EXCLUDED.via_rkey, via_cid = EXCLUDED.via_cid \
           WHERE follows.rev < EXCLUDED.rev \
           RETURNING (xmax = 0) AS inserted, author, rkey), \
         odd AS ( \
           INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
           SELECT $10, up.author, up.rkey, $11, $12 FROM up WHERE $12::text IS NOT NULL \
           ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw) \
         SELECT inserted FROM up",
    )
    .bind(ids.author)
    .bind(ids.rkey)
    .bind(ids.subject)
    .bind(rev_value(rev))
    .bind(g.created_at)
    .bind(via_author)
    .bind(via_coll)
    .bind(via_rkey)
    .bind(via_cid)
    .bind(OddTable::Follows.id())
    .bind(Slot::Via.id())
    .bind(odd)
    .fetch_optional(&mut *conn)
    .await?;
    // A row just inserted has no odd reference an older version left: a
    // deleted row's went with it.
    if inserted == Some(false) && odd.is_none() {
        sqlx::query("DELETE FROM odd_refs WHERE tbl = $1 AND author = $2 AND rkey = $3 AND slot = $4")
            .bind(OddTable::Follows.id())
            .bind(ids.author)
            .bind(ids.rkey)
            .bind(Slot::Via.id())
            .execute(conn)
            .await?;
    }
    Ok(inserted)
}

/// A block's last-writer-wins upsert; as [`upsert_follow`], without `via`.
async fn upsert_block(conn: &mut PgConnection, ids: &GraphIds, g: &GraphRecord, rev: &str) -> Result<Option<bool>, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO blocks (author, rkey, subject, rev, created_at) VALUES ($1, $2, $3, $4, $5) \
         ON CONFLICT (author, rkey) DO UPDATE SET subject = EXCLUDED.subject, rev = EXCLUDED.rev, \
           created_at = EXCLUDED.created_at \
         WHERE blocks.rev < EXCLUDED.rev \
         RETURNING (xmax = 0)",
    )
    .bind(ids.author)
    .bind(ids.rkey)
    .bind(ids.subject)
    .bind(rev_value(rev))
    .bind(g.created_at)
    .fetch_optional(conn)
    .await
}

/// Delete a row of a table keyed by ids (posts, follows, blocks, likes,
/// reposts) by its URI at or below `rev`. A URI that names no stored key
/// deletes nothing.
async fn delete_keyed(conn: &mut PgConnection, table: &'static str, uri: &str, rev: &str) -> Result<bool, sqlx::Error> {
    let sql = format!("DELETE FROM {table} t USING ref_of($1) r WHERE t.author = r.author AND t.rkey = r.rkey AND t.rev <= $2");
    Ok(sqlx::query(&sql)
        .bind(uri)
        .bind(rev_value(rev))
        .execute(conn)
        .await?
        .rows_affected()
        > 0)
}

async fn upsert_profile(
    conn: &mut PgConnection,
    ids: &ProfileIds,
    u: &Upsert,
    p: &ProfileRecord,
    rev: &str,
) -> Result<bool, sqlx::Error> {
    // A newer rev replaces the profile. An equal rev only fills a missing
    // `profile_cid` (design-v3 §12.2): rows written before the column
    // existed get their CID from a re-sync whose rev equals the stored one,
    // and nothing else of the row changes in that case.
    let kept = |c: &str| format!("{c} = CASE WHEN a.profile_rev = EXCLUDED.profile_rev THEN a.{c} ELSE EXCLUDED.{c} END");
    let replaced: Vec<String> = [
        "display_name",
        "description",
        "avatar_cid",
        "banner_cid",
        "profile_record",
        "pronouns",
        "website",
        "joined_via_starter_pack_uri",
        "joined_via_starter_pack_cid",
        "profile_created_at",
        "self_labels",
    ]
    .iter()
    .map(|c| kept(c))
    .collect();
    let n = sqlx::query(&format!(
        "INSERT INTO actors AS a (id, display_name, description, avatar_cid, banner_cid, profile_rev, profile_record, \
           profile_cid, pronouns, website, joined_via_starter_pack_uri, joined_via_starter_pack_cid, profile_created_at, self_labels) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
         ON CONFLICT (id) DO UPDATE SET {}, profile_cid = EXCLUDED.profile_cid, profile_rev = EXCLUDED.profile_rev, \
           updated_at = CASE WHEN a.profile_cid IS DISTINCT FROM EXCLUDED.profile_cid THEN now() ELSE a.updated_at END \
         WHERE a.profile_rev IS NULL OR a.profile_rev < EXCLUDED.profile_rev \
            OR (a.profile_cid IS NULL AND a.profile_record IS NOT NULL AND a.profile_rev = EXCLUDED.profile_rev)",
        replaced.join(", ")
    ))
    .bind(ids.author)
    .bind(p.display_name.as_deref())
    .bind(p.description.as_deref())
    .bind(p.avatar_cid.as_deref().map(cid_to_db))
    .bind(p.banner_cid.as_deref().map(cid_to_db))
    .bind(rev_value(rev))
    .bind(&ids.record)
    .bind(cid_to_db(&u.cid))
    .bind(p.pronouns.as_deref())
    .bind(p.website.as_deref())
    .bind(p.joined_via_starter_pack.as_ref().map(|s| s.uri.as_str()))
    .bind(p.joined_via_starter_pack.as_ref().and_then(|s| s.cid.as_deref()).map(cid_to_db))
    .bind(p.created_at)
    .bind((!p.self_labels.is_empty()).then_some(&p.self_labels))
    .execute(conn)
    .await?
    .rows_affected();
    Ok(n > 0)
}

/// A keyed v3 row's ids from ids already interned, with its record encoded
/// when the table keeps it. `None` when its key, an account or a key of its
/// own repo it names has no id: none of those can be stored.
#[allow(clippy::too_many_arguments)]
async fn row_ids(
    pool: &PgPool,
    accounts: &std::collections::HashMap<String, AccountId>,
    rkeys: &std::collections::HashMap<(AccountId, String), i64>,
    author: AccountId,
    rkey: Option<i64>,
    u: &Upsert,
    row: &Row,
) -> Result<Option<RowIds>, sqlx::Error> {
    let Layout::Keyed { coll, key, record } = row.layout else {
        return Ok(None);
    };
    let key = match key {
        RowKey::Rkey => match rkey {
            Some(k) => k,
            None => return Ok(None),
        },
        RowKey::Author => 0,
        RowKey::Coll => i64::from(coll),
    };
    let mut cells = Vec::with_capacity(row.cells.len());
    for (_, cell) in &row.cells {
        cells.push(match cell {
            Cell::Ref(_, uri) => CellIds::Ref(stored_ref(uri, accounts, rkeys)),
            Cell::Account(did) => match accounts.get(did) {
                Some(id) => CellIds::Account(*id),
                None => return Ok(None),
            },
            Cell::OwnRkey(k) => match rkeys.get(&(author, k.clone())) {
                Some(v) => CellIds::Rkey(*v),
                None => return Ok(None),
            },
            _ => CellIds::Plain,
        });
    }
    let record = if record { Some(records::encode(pool, records::FAMILY_OTHER, &u.record).await?) } else { None };
    Ok(Some(RowIds { author, key, cells, cid: cid_to_db(&u.cid), record }))
}

/// The last-writer-wins upsert of a keyed v3 record table: every
/// column of the row is set, and an older or equal rev changes nothing. An
/// odd reference keeps its text in `odd_refs`, written in the same
/// statement; for each reference the new version has that is not odd, a
/// second statement removes any text an older version left. Returns whether
/// the row was written.
async fn upsert_row(conn: &mut PgConnection, row: &Row, ids: &RowIds, rev: &str) -> Result<bool, sqlx::Error> {
    let Layout::Keyed { coll, key, .. } = row.layout else {
        return Ok(false);
    };
    let table = row.table;
    let mut columns: Vec<String> = vec!["author".into()];
    let conflict = match key {
        RowKey::Rkey => {
            columns.push("rkey".into());
            "author, rkey"
        }
        RowKey::Coll => {
            columns.push("coll".into());
            "author, coll"
        }
        RowKey::Author => "author",
    };
    let keys = columns.len();
    columns.extend(["cid".to_string(), "rev".to_string()]);
    if ids.record.is_some() {
        columns.push("record".into());
    }
    let mut values: Vec<String> = (1..=columns.len()).map(|i| format!("${i}")).collect();
    // The reference slots, with their odd texts.
    let mut slots: Vec<(i16, Option<&str>)> = Vec::new();
    for ((name, cell), cell_ids) in row.cells.iter().zip(&ids.cells) {
        match cell {
            Cell::Ref(slot, _) => {
                for part in ["author", "coll", "rkey"] {
                    columns.push(format!("{name}_{part}"));
                    values.push(format!("${}", values.len() + 1));
                }
                let raw = match cell_ids {
                    CellIds::Ref(r) => r.odd_raw(),
                    _ => None,
                };
                slots.push((slot.id(), raw));
            }
            Cell::Tsv(_) => {
                columns.push((*name).to_string());
                values.push(format!("to_tsvector('simple', ${})", values.len() + 1));
            }
            _ => {
                columns.push((*name).to_string());
                values.push(format!("${}", values.len() + 1));
            }
        }
    }
    let mut updates: Vec<String> = columns.iter().skip(keys).map(|c| format!("{c} = EXCLUDED.{c}")).collect();
    // A table that keeps the record also keeps when its CID last changed.
    if ids.record.is_some() {
        updates.push(format!("updated_at = CASE WHEN {table}.cid IS DISTINCT FROM EXCLUDED.cid THEN now() ELSE {table}.updated_at END"));
    }
    let mut sql = format!(
        "WITH up AS ( \
           INSERT INTO {table} ({}) VALUES ({}) \
           ON CONFLICT ({conflict}) DO UPDATE SET {} WHERE {table}.rev < EXCLUDED.rev \
           RETURNING author)",
        columns.join(", "),
        values.join(", "),
        updates.join(", "),
    );
    let first_raw = values.len() + 1;
    if !slots.is_empty() {
        let pairs: Vec<String> = slots.iter().enumerate().map(|(i, (slot, _))| format!("({slot}::smallint, ${}::text)", first_raw + i)).collect();
        sql.push_str(&format!(
            ", odd AS ( \
               INSERT INTO odd_refs (tbl, author, rkey, slot, raw) \
               SELECT {coll}, up.author, $2, v.slot, v.raw FROM up, (VALUES {}) AS v(slot, raw) WHERE v.raw IS NOT NULL \
               ON CONFLICT (tbl, author, rkey, slot) DO UPDATE SET raw = EXCLUDED.raw)",
            pairs.join(", ")
        ));
    }
    sql.push_str(" SELECT true FROM up");
    let mut query = sqlx::query_scalar::<_, bool>(&sql).bind(ids.author);
    query = match key {
        RowKey::Rkey => query.bind(ids.key),
        RowKey::Coll => query.bind(i16::try_from(ids.key).unwrap_or_default()),
        RowKey::Author => query,
    };
    query = query.bind(&ids.cid).bind(rev_value(rev));
    if let Some(record) = &ids.record {
        query = query.bind(record);
    }
    for ((_, cell), cell_ids) in row.cells.iter().zip(&ids.cells) {
        query = match (cell, cell_ids) {
            (Cell::Ref(..), CellIds::Ref(r)) => {
                let (a, c, k) = r.columns();
                query.bind(a).bind(c).bind(k)
            }
            (Cell::Account(_), CellIds::Account(id)) => query.bind(*id),
            (Cell::OwnRkey(_), CellIds::Rkey(k)) => query.bind(*k),
            (Cell::Tsv(text), _) => query.bind(text.as_str()),
            (Cell::Text(v), _) => query.bind(v.as_deref()),
            (Cell::Json(v), _) => query.bind(v.as_ref()),
            (Cell::Bool(v), _) => query.bind(*v),
            (Cell::Time(v), _) => query.bind(*v),
            // `row_ids` gives every id cell its ids.
            (Cell::Ref(..), _) => query.bind(None::<i32>).bind(crate::db::ids::ODD_COLL).bind(None::<i64>),
            (Cell::Account(_), _) => query.bind(None::<i32>),
            (Cell::OwnRkey(_), _) => query.bind(None::<i64>),
        };
    }
    for (_, raw) in &slots {
        query = query.bind(*raw);
    }
    let written = query.fetch_optional(&mut *conn).await?.is_some();
    let whole: Vec<i16> = slots.iter().filter(|(_, raw)| raw.is_none()).map(|(slot, _)| *slot).collect();
    if written && !whole.is_empty() {
        sqlx::query("DELETE FROM odd_refs WHERE tbl = $1 AND author = $2 AND rkey = $3 AND slot = ANY($4)")
            .bind(coll)
            .bind(ids.author)
            .bind(ids.key)
            .bind(&whole)
            .execute(conn)
            .await?;
    }
    Ok(written)
}

/// The last-writer-wins upsert of a v3 table stored by URI (the plural
/// records): every column of the row is set, and an older or equal rev
/// changes nothing.
async fn upsert_uri_row(conn: &mut PgConnection, u: &Upsert, row: &Row, owner_column: &str, rev: &str) -> Result<bool, sqlx::Error> {
    let table = row.table;
    let mut columns: Vec<&str> = vec!["uri", owner_column, "rkey", "cid", "rev"];
    columns.extend(row.cells.iter().map(|(name, _)| *name));
    let placeholders: Vec<String> = (1..=columns.len()).map(|i| format!("${i}")).collect();
    let updates: Vec<String> = columns.iter().skip(1).map(|c| format!("{c} = EXCLUDED.{c}")).collect();
    let sql = format!(
        "INSERT INTO {table} ({}) VALUES ({}) ON CONFLICT (uri) DO UPDATE SET {} WHERE {table}.rev < EXCLUDED.rev",
        columns.join(", "),
        placeholders.join(", "),
        updates.join(", "),
    );
    let mut query = sqlx::query(&sql).bind(&u.uri).bind(&u.input.author).bind(&u.rkey).bind(&u.cid).bind(rev);
    for (_, cell) in &row.cells {
        query = match cell {
            Cell::Text(v) => query.bind(v.as_deref()),
            Cell::Json(v) => query.bind(v.as_ref()),
            Cell::Bool(v) => query.bind(*v),
            Cell::Time(v) => query.bind(*v),
            Cell::Ref(_, v) | Cell::Account(v) | Cell::OwnRkey(v) | Cell::Tsv(v) => query.bind(v.as_str()),
        };
    }
    Ok(query.execute(conn).await?.rows_affected() > 0)
}

/// Delete a v3 record row by its URI at or below `rev`.
async fn delete_row(conn: &mut PgConnection, table: &'static str, uri: &str, rev: &str) -> Result<bool, sqlx::Error> {
    let Some(key) = rows::key_of(table) else {
        let sql = format!("DELETE FROM {table} WHERE uri = $1 AND rev <= $2");
        return Ok(sqlx::query(&sql).bind(uri).bind(rev).execute(conn).await?.rows_affected() > 0);
    };
    let Some((author, k)) = rows::key_for(&mut *conn, key, uri).await? else {
        return Ok(false);
    };
    let sql = format!("DELETE FROM {table} WHERE {} AND rev <= $3", rows::key_where(key));
    Ok(sqlx::query(&sql)
        .bind(author)
        .bind(k)
        .bind(rev_value(rev))
        .execute(conn)
        .await?
        .rows_affected()
        > 0)
}

/// Whether a public record newer than a delete at `rev` is stored at `uri`
/// (#725): a row of the kind's table above `rev`, or for a post its member
/// reference, which a post under the off rule has without a row (public
/// indexing design §4.1). A profile's is the repo's stored profile.
async fn newer_record(conn: &mut PgConnection, kind: RecordKind, uri: &str, repo: &str, rev: &str) -> Result<bool, sqlx::Error> {
    let table = match kind {
        RecordKind::Profile => {
            return sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1) \
                   AND profile_record IS NOT NULL AND profile_rev > $2)",
            )
            .bind(repo)
            .bind(rev_value(rev))
            .fetch_one(conn)
            .await;
        }
        // The post and its member reference, by its key.
        RecordKind::Post => {
            let Some((author, rkey)) = crate::db::ids::record_key(&mut *conn, uri, COLL_POST).await? else {
                return Ok(false);
            };
            return sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM posts WHERE author = $1 AND rkey = $2 AND rev > $3) \
                     OR EXISTS (SELECT 1 FROM member_post_refs WHERE author = $1 AND rkey = $2 AND rev > $3)",
            )
            .bind(author)
            .bind(rkey)
            .bind(rev_value(rev))
            .fetch_one(conn)
            .await;
        }
        // Keyed by ids: the URI is read as its key.
        RecordKind::Like | RecordKind::Repost | RecordKind::Follow | RecordKind::Block => {
            let table = match kind {
                RecordKind::Like => "likes",
                RecordKind::Repost => "reposts",
                RecordKind::Follow => "follows",
                _ => "blocks",
            };
            return sqlx::query_scalar(&format!(
                "SELECT EXISTS (SELECT 1 FROM {table} t, ref_of($1) r WHERE t.author = r.author AND t.rkey = r.rkey AND t.rev > $2)"
            ))
            .bind(uri)
            .bind(rev_value(rev))
            .fetch_one(conn)
            .await;
        }
        RecordKind::Table(table) => table,
        RecordKind::PublicRootGate => "threadgates",
        // The private tier keeps its own (`ingest::delete`).
        RecordKind::PrivatePost | RecordKind::PrivateGate => {
            return Ok(false);
        }
    };
    let Some(key) = rows::key_of(table) else {
        return sqlx::query_scalar(&format!("SELECT EXISTS (SELECT 1 FROM {table} WHERE uri = $1 AND rev > $2)"))
            .bind(uri)
            .bind(rev)
            .fetch_one(conn)
            .await;
    };
    let Some((author, k)) = rows::key_for(&mut *conn, key, uri).await? else {
        return Ok(false);
    };
    sqlx::query_scalar(&format!("SELECT EXISTS (SELECT 1 FROM {table} WHERE {} AND rev > $3)", rows::key_where(key)))
        .bind(author)
        .bind(k)
        .bind(rev_value(rev))
        .fetch_one(conn)
        .await
}

/// A takedown of a profile: its fields cleared, and `profile_rev` with them,
/// so a later write of the profile at any rev is stored.
async fn clear_profile(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    Ok(sqlx::query(
        "UPDATE actors SET display_name = NULL, description = NULL, avatar_cid = NULL, \
           banner_cid = NULL, profile_record = NULL, profile_cid = NULL, pronouns = NULL, website = NULL, \
           joined_via_starter_pack_uri = NULL, joined_via_starter_pack_cid = NULL, profile_created_at = NULL, \
           self_labels = NULL, profile_rev = NULL \
         WHERE id = (SELECT id FROM dids WHERE did = $1) AND (profile_record IS NOT NULL OR profile_rev IS NOT NULL)",
    )
    .bind(did)
    .execute(conn)
    .await?
    .rows_affected()
        > 0)
}

/// Delete a public post's canonical gates: the threadgate and postgate with
/// its author and key.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn delete_post_gates(conn: &mut PgConnection, author: AccountId, rkey: i64) -> Result<(), sqlx::Error> {
    for table in ["threadgates", "postgates"] {
        sqlx::query(&format!("DELETE FROM {table} WHERE author = $1 AND rkey = $2"))
            .bind(author)
            .bind(rkey)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

async fn delete_profile(conn: &mut PgConnection, did: &str, rev: &str) -> Result<bool, sqlx::Error> {
    Ok(sqlx::query(
        "UPDATE actors SET display_name = NULL, description = NULL, avatar_cid = NULL, \
           banner_cid = NULL, profile_record = NULL, profile_cid = NULL, pronouns = NULL, website = NULL, \
           joined_via_starter_pack_uri = NULL, joined_via_starter_pack_cid = NULL, profile_created_at = NULL, \
           self_labels = NULL, profile_rev = $2 \
         WHERE id = (SELECT id FROM dids WHERE did = $1) AND profile_record IS NOT NULL \
           AND (profile_rev IS NULL OR profile_rev <= $2)",
    )
    .bind(did)
    .bind(rev_value(rev))
    .execute(conn)
    .await?
    .rows_affected()
        > 0)
}

/// A feed item's key and the post it shows.
#[derive(Debug, Clone, Copy)]
struct FeedItemRow {
    originator: AccountId,
    is_repost: bool,
    src_rkey: i64,
    kind: i16,
    post: (AccountId, i64),
}

async fn upsert_feed_item(conn: &mut PgConnection, item: &FeedItemRow, sort_at: DateTime<Utc>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO feed_items (originator, is_repost, src_rkey, kind, post_author, post_rkey, sort_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (originator, is_repost, src_rkey) DO UPDATE SET kind = EXCLUDED.kind, \
           post_author = EXCLUDED.post_author, post_rkey = EXCLUDED.post_rkey, sort_at = EXCLUDED.sort_at",
    )
    .bind(item.originator)
    .bind(item.is_repost)
    .bind(item.src_rkey)
    .bind(item.kind)
    .bind(item.post.0)
    .bind(item.post.1)
    .bind(sort_at)
    .execute(conn)
    .await?;
    Ok(())
}

/// Whether recipient `$1` muted the thread of a notification whose record
/// is `$2`, whose record's thread root is `$3` and whose subject is `$4`:
/// the record or the subject is the muted root, or a post under it
/// (design-v3 §5.3 `muteThread`; B-59). The same rule as the read-time
/// exclusion in `hydration::notifications`.
const THREAD_MUTED: &str = "EXISTS (SELECT 1 FROM thread_mutes t WHERE t.viewer_did = $1 AND t.root_uri IN ( \
       $2::text, $3::text, $4::text, \
       (SELECT ref_text(p.root_author, p.root_coll, p.root_rkey, 1::smallint, p.author, p.rkey, 1::smallint) \
          FROM posts p, ref_of($4::text) k WHERE k.coll = 1 AND p.author = k.author AND p.rkey = k.rkey)))";

/// Insert one notification, unless its recipient muted the thread it is in
/// (`record_root`: the thread root a reply names). A muted thread writes
/// nothing, so unmuting it brings back nothing (B-59).
async fn insert_notification(
    conn: &mut PgConnection,
    n: &Notification,
    author: &str,
    record_uri: &str,
    record_cid: &str,
    record_root: Option<&str>,
) -> Result<(), sqlx::Error> {
    insert_notification_into(conn, "notifications", n, author, record_uri, record_cid, record_root).await
}

/// [`insert_notification`] into `table`: `notifications`, or Refract's
/// `refract_notifications` (refract design §5.3).
async fn insert_notification_into(
    conn: &mut PgConnection,
    table: &str,
    n: &Notification,
    author: &str,
    record_uri: &str,
    record_cid: &str,
    record_root: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "INSERT INTO {table} (recipient_did, author_did, reason, reason_subject, record_uri, record_cid) \
         SELECT $1, $5, $6, $4, $2, $7 WHERE NOT {THREAD_MUTED} ON CONFLICT DO NOTHING"
    ))
    .bind(&n.recipient)
    .bind(record_uri)
    .bind(record_root)
    .bind(n.reason_subject.as_deref())
    .bind(author)
    .bind(n.reason)
    .bind(record_cid)
    .execute(conn)
    .await?;
    Ok(())
}

/// `like-via-repost` / `repost-via-repost` (design-v3 §8.6): a like or
/// repost made from someone's repost notifies that reposter. Only when the
/// repost is stored here and reposts the same subject, and not when the
/// reposter was already notified of this record (as the subject's author).
async fn insert_via_notification(
    conn: &mut PgConnection,
    reason: &'static str,
    author: &str,
    record_uri: &str,
    record_cid: &str,
    via: &str,
    subject: &str,
) -> Result<(), sqlx::Error> {
    insert_via_notification_into(conn, "notifications", reason, author, record_uri, record_cid, via, subject).await
}

/// [`insert_via_notification`] into `table`, its dedupe read from the same
/// table (refract design §5.3).
#[allow(clippy::too_many_arguments)]
async fn insert_via_notification_into(
    conn: &mut PgConnection,
    table: &str,
    reason: &'static str,
    author: &str,
    record_uri: &str,
    record_cid: &str,
    via: &str,
    subject: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "INSERT INTO {table} (recipient_did, author_did, reason, reason_subject, record_uri, record_cid) \
         SELECT ra.did, $1, $2, $5, $3, $4 FROM reposts r, ref_of($5) v, dids ra \
         WHERE v.coll = 3 AND r.author = v.author AND r.rkey = v.rkey AND ra.id = r.author \
           AND ref_text(r.subj_author, r.subj_coll, r.subj_rkey, 3::smallint, r.author, r.rkey, 4::smallint) = $6 \
           AND NOT EXISTS (SELECT 1 FROM {table} n WHERE n.recipient_did = ra.did AND n.record_uri = $3) \
         ON CONFLICT DO NOTHING",
    ))
    .bind(author)
    .bind(reason)
    .bind(record_uri)
    .bind(record_cid)
    .bind(via)
    .bind(subject)
    .execute(conn)
    .await?;
    Ok(())
}

/// `subscribed-post` notifications for a post by `author` just written from
/// the firehose (design-v3 §5.6): one for each member subscribed to the
/// author for this kind of post (`reply` or a top-level post), where
/// - the subscription is older than the post, at the second precision
///   clients stamp `createdAt` with: one made during the post's second
///   counts;
/// - the author has been backfilled once (a restored account outside S by
///   its own job, which leaves no `sync_state` row), so its declaration is
///   stored if it has one;
/// - the author's declaration still allows the subscriber (no record means
///   followers; a subscriber it refuses is skipped and its row is kept);
/// - no other notification for this record went to that member.
///
/// Into `table`: `notifications`, or Refract's `refract_notifications`.
#[allow(clippy::too_many_arguments)]
async fn insert_subscribed_post(
    conn: &mut PgConnection,
    table: &str,
    author: &str,
    record_uri: &str,
    record_cid: &str,
    reply: bool,
    created_at: DateTime<Utc>,
    record_root: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "INSERT INTO {table} (recipient_did, author_did, reason, record_uri, record_cid) \
         SELECT s.subscriber_did, $1, 'subscribed-post', $2, $3 \
         FROM activity_subscriptions s \
         CROSS JOIN (SELECT COALESCE((SELECT r.allow_subscriptions FROM actor_self_records r, dids rd \
                                      WHERE rd.did = $1 AND r.author = rd.id AND r.coll = 13), \
                                     'followers') AS allow) d \
         WHERE s.subject_did = $1 AND s.subscriber_did <> $1 \
           AND CASE WHEN $4 THEN s.reply ELSE s.post END \
           AND s.created_at < date_trunc('second', $5::timestamptz) + interval '1 second' \
           AND EXISTS (SELECT 1 FROM members m WHERE m.did = s.subscriber_did) \
           AND (EXISTS (SELECT 1 FROM sync_state y WHERE y.did = $1 AND y.last_resync_at IS NOT NULL) \
                OR EXISTS (SELECT 1 FROM backfill_jobs j WHERE j.did = $1 AND j.depth = 'refract' AND j.state = 'done')) \
           AND d.allow IN ('followers', 'mutuals') \
           AND EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = s.subscriber_did) \
                       AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = $1)) \
           AND (d.allow <> 'mutuals' \
                OR EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1) \
                           AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = s.subscriber_did))) \
           AND NOT EXISTS (SELECT 1 FROM {table} n WHERE n.recipient_did = s.subscriber_did AND n.record_uri = $2) \
           AND NOT EXISTS (SELECT 1 FROM thread_mutes t WHERE t.viewer_did = s.subscriber_did AND t.root_uri IN ($2, $6::text)) \
         ON CONFLICT DO NOTHING"
    ))
    .bind(author)
    .bind(record_uri)
    .bind(record_cid)
    .bind(reply)
    .bind(created_at)
    .bind(record_root)
    .execute(conn)
    .await?;
    Ok(())
}

/// Clear one DID's readiness and enqueue `authz` (§6.11.2, §6.11.6).
///
/// # Errors
///
/// Any database error.
pub async fn clear_readiness(
    conn: &mut PgConnection,
    private: &dyn PrivateTier,
    did: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE members SET ready_at = NULL WHERE did = $1")
        .bind(did)
        .execute(&mut *conn)
        .await?;
    private.clear_owner_readiness(&mut *conn, did).await?;
    jobs::enqueue(&mut *conn, did, Depth::Authz).await?;
    // Last, after the job row: the order every writer of these rows uses
    // (`members` → jobs → `sync_state`; following-audience design §3.3).
    clear_follows_verified(conn, did).await
}

/// Clear one DID's follow-verification flag and replace its counter with a
/// fresh sequence value (following-audience design §3.3), so a run that
/// read the counter before this can set nothing. A DID with no row has
/// nothing to stop: a run in flight created its row before reading.
///
/// # Errors
///
/// Any database error.
pub async fn clear_follows_verified(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE sync_state SET follows_verified_at = NULL, follows_clears = nextval('follows_clears_seq') WHERE did = $1",
    )
    .bind(did)
    .execute(conn)
    .await?;
    Ok(())
}

/// Make sure the DID's `sync_state` row exists and read its counter, in one
/// statement that always returns a row (following-audience design §3.2): a
/// run that may verify follows reads it before its first listing. The
/// no-op update locks the row for the statement and makes `RETURNING`
/// yield the stored row.
///
/// # Errors
///
/// Any database error.
pub async fn read_follows_clears(conn: &mut PgConnection, did: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO sync_state (did) VALUES ($1) \
         ON CONFLICT (did) DO UPDATE SET did = EXCLUDED.did \
         RETURNING follows_clears",
    )
    .bind(did)
    .fetch_one(conn)
    .await
}

/// `applied_rev = GREATEST(applied_rev, rev)` (§6.11.3). `firehose`: the
/// firehose's own advance, which also raises `firehose_rev`, the position
/// a follow-verification flag waits for (following-audience design §3.2).
/// An advance that reaches the probed head ends a divergence (#736).
///
/// # Errors
///
/// Any database error.
pub async fn advance_applied_rev(conn: &mut PgConnection, did: &str, rev: &str, firehose: bool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO sync_state (did, applied_rev, firehose_rev) VALUES ($1, $2, CASE WHEN $3 THEN $2 END) \
         ON CONFLICT (did) DO UPDATE SET applied_rev = GREATEST(sync_state.applied_rev, EXCLUDED.applied_rev), \
           firehose_rev = CASE WHEN $3 THEN GREATEST(sync_state.firehose_rev, EXCLUDED.applied_rev) \
                               ELSE sync_state.firehose_rev END, \
           diverged_since = CASE WHEN GREATEST(sync_state.applied_rev, EXCLUDED.applied_rev) >= sync_state.head_rev \
                                 THEN NULL ELSE sync_state.diverged_since END",
    )
    .bind(did)
    .bind(rev)
    .bind(firehose)
    .execute(conn)
    .await?;
    Ok(())
}

/// What a settle wrote: whether it set the follow-verification flag, and
/// whether the post listed rev covered its rev (replay-readiness design §4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settled {
    pub verified: bool,
    pub covered: bool,
}

/// A settle's `applied_rev` advance with the follow-verification flag
/// (following-audience design §3.2), as catch-up writes it. `pass`:
/// `Some(clears)` for a complete follows pass whose run read `clears` at its
/// start; `None` for no complete pass. The flag is set only when the stored
/// counter still equals that reading, compared under the row lock; every
/// other case, the `INSERT` branch included, writes NULL.
/// `follows_verified_rev` is the `applied_rev` this leaves behind.
///
/// `applied_rev` rises only to a rev the post listed rev already covers
/// (replay-readiness design §4.4, Invariant R; private-audiences design
/// §4.3: no listing writes an audience, so it is the only one): an
/// uncovered settle leaves
/// it where it was and writes the flag NULL, and the `INSERT` branch (a row
/// deleted mid-run, so no listed revs) writes `applied_rev` NULL.
///
/// # Errors
///
/// Any database error.
pub async fn advance_applied_rev_with_follows(
    conn: &mut PgConnection,
    did: &str,
    rev: &str,
    pass: Option<i64>,
) -> Result<Settled, sqlx::Error> {
    let (verified, covered): (bool, bool) = sqlx::query_as(
        "INSERT INTO sync_state (did, applied_rev) VALUES ($1, NULL) \
         ON CONFLICT (did) DO UPDATE SET \
           applied_rev = GREATEST(sync_state.applied_rev, \
             CASE WHEN sync_state.post_listed_rev >= $2 THEN $2 END), \
           follows_verified_at = CASE WHEN $3 AND sync_state.follows_clears = $4 \
             AND sync_state.post_listed_rev >= $2 THEN now() END, \
           follows_verified_rev = GREATEST(sync_state.applied_rev, \
             CASE WHEN sync_state.post_listed_rev >= $2 THEN $2 END), \
           chain_rev = GREATEST(sync_state.chain_rev, \
             CASE WHEN sync_state.post_listed_rev >= $2 THEN $2 END), \
           diverged_since = CASE WHEN GREATEST(sync_state.applied_rev, \
               CASE WHEN sync_state.post_listed_rev >= $2 THEN $2 END) \
               >= sync_state.head_rev THEN NULL ELSE sync_state.diverged_since END \
         RETURNING follows_verified_at IS NOT NULL, \
           COALESCE(post_listed_rev >= $2, false)",
    )
    .bind(did)
    .bind(rev)
    .bind(pass.is_some())
    .bind(pass.unwrap_or(0))
    .fetch_one(&mut *conn)
    .await?;
    // Degraded-mode design §2.4: a covered settle raises `chain_rev` with
    // `applied_rev`, then runs through the links waiting above it.
    chain_advance(conn, did).await?;
    Ok(Settled { verified, covered })
}

/// Metric: commits of tracked repos recorded as a chain link, their `since`
/// not chaining when they arrived (degraded-mode design §2.4).
pub const METRIC_CHAIN_BREAKS: &str = "sync_chain_breaks_total";
/// Links kept per DID above `chain_rev` (degraded-mode design §2.4).
pub const CHAIN_LINKS_PER_DID: i64 = 256;

/// What a firehose commit did to its repo's chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainStep {
    /// `since` chained onto `chain_rev`: raised to `rev`, then advanced.
    Chained,
    /// Recorded as a link, waiting for the chain to reach it.
    Linked,
    /// At or below `chain_rev` (a replay), or a link already recorded:
    /// nothing written.
    Nothing,
}

/// The firehose's chain write for a tracked repo (degraded-mode design
/// §2.4): run in the transaction that advanced `applied_rev` (which holds
/// the `sync_state` row's lock), for a commit that carries `since` and had
/// no op dead-lettered. A commit above `chain_rev` whose `since` is at or
/// below it raises `chain_rev` to `rev` and advances through the waiting
/// links; any other commit above it (or any while `chain_rev` is NULL) is
/// recorded as a link, counted in [`METRIC_CHAIN_BREAKS`].
///
/// # Errors
///
/// Any database error.
pub async fn chain_commit(conn: &mut PgConnection, did: &str, rev: &str, since: &str) -> Result<ChainStep, sqlx::Error> {
    let chain: Option<Option<String>> = sqlx::query_scalar("SELECT chain_rev FROM sync_state WHERE did = $1 FOR UPDATE")
        .bind(did)
        .fetch_optional(&mut *conn)
        .await?;
    // No row: the repo is not tracked here; nothing to chain.
    let Some(chain) = chain else {
        return Ok(ChainStep::Nothing);
    };
    if chain.as_deref().is_some_and(|c| rev <= c) {
        return Ok(ChainStep::Nothing);
    }
    if chain.as_deref().is_some_and(|c| since <= c) {
        sqlx::query("UPDATE sync_state SET chain_rev = $2 WHERE did = $1")
            .bind(did)
            .bind(rev)
            .execute(&mut *conn)
            .await?;
        chain_advance(conn, did).await?;
        return Ok(ChainStep::Chained);
    }
    let inserted = sqlx::query("INSERT INTO sync_chain_links (did, rev, since) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING")
        .bind(did)
        .bind(rev)
        .bind(since)
        .execute(&mut *conn)
        .await?
        .rows_affected();
    if inserted == 0 {
        return Ok(ChainStep::Nothing);
    }
    metrics::counter!(METRIC_CHAIN_BREAKS).increment(1);
    trim_chain_links(conn, did).await?;
    Ok(ChainStep::Linked)
}

/// The chain's advance (degraded-mode design §2.4): raise `chain_rev`
/// through every link whose `since` the chain reaches, drop the links at or
/// below it, and keep at most [`CHAIN_LINKS_PER_DID`] (the highest). A
/// NULL `chain_rev` advances nothing. Called by every writer of
/// `chain_rev`, in its transaction, holding the row's lock.
///
/// # Errors
///
/// Any database error.
pub async fn chain_advance(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    // The reachable revs from `chain_rev`: a link joins when its `since` is
    // at or below a rev already reached and its rev above it. At most 257
    // rows, so the walk is small; its maximum is where every link up to the
    // first missing commit ends.
    sqlx::query(
        "WITH RECURSIVE walk(rev) AS ( \
           SELECT chain_rev FROM sync_state WHERE did = $1 AND chain_rev IS NOT NULL \
           UNION \
           SELECT l.rev FROM sync_chain_links l JOIN walk w ON l.since <= w.rev AND l.rev > w.rev WHERE l.did = $1 \
         ) \
         UPDATE sync_state SET chain_rev = (SELECT max(rev) FROM walk) \
         WHERE did = $1 AND chain_rev IS NOT NULL AND chain_rev < (SELECT max(rev) FROM walk)",
    )
    .bind(did)
    .execute(&mut *conn)
    .await?;
    sqlx::query(
        "DELETE FROM sync_chain_links l USING sync_state s \
         WHERE l.did = $1 AND s.did = $1 AND s.chain_rev IS NOT NULL AND l.rev <= s.chain_rev",
    )
    .bind(did)
    .execute(&mut *conn)
    .await?;
    trim_chain_links(conn, did).await
}

/// Keep a DID's [`CHAIN_LINKS_PER_DID`] highest links. Dropping a link only
/// stops the chain earlier (fail-closed).
async fn trim_chain_links(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM sync_chain_links WHERE did = $1 AND rev IN \
           (SELECT rev FROM sync_chain_links WHERE did = $1 ORDER BY rev DESC OFFSET $2)",
    )
    .bind(did)
    .bind(CHAIN_LINKS_PER_DID)
    .execute(conn)
    .await?;
    Ok(())
}

/// How long a full run tries for a DID's lock to raise a listed rev
/// (replay-readiness design §4.2). Catch-up tries for what is left of its
/// own deadline.
pub const LISTED_REV_LOCK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);
/// The pause between two tries of the lock.
const LISTED_REV_RETRY: std::time::Duration = std::time::Duration::from_millis(20);
/// Metric: tries of a DID's lock for a raise that found it held.
pub const METRIC_LISTED_REV_LOCK_RETRIES: &str = "listed_rev_lock_retries_total";
/// Metric: settles whose rev the listed revs did not cover, by `path`.
pub const METRIC_SETTLE_UNCOVERED: &str = "settle_uncovered_total";

/// Which listed revs a raise moves (replay-readiness design §4.1): the post
/// listed rev, the one grant collection left once audiences are held here
/// (private-audiences design §4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListedRevs {
    pub post: bool,
}

impl ListedRevs {
    pub const POST: Self = Self { post: true };

    /// The listed rev of a grant collection; `None` for any other.
    #[must_use]
    pub fn of(nsid: &str) -> Option<Self> {
        (nsid == super::classifier::NSID_POST_PRIVATE).then_some(Self::POST)
    }
}

/// Records a catch-up skipped by CID in one grant collection: the check its
/// raise makes (replay-readiness design §4.2 step 1).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Skipped {
    pub nsid: &'static str,
    pub uris: Vec<String>,
    pub cids: Vec<String>,
}

/// How a raise ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Raise {
    Raised,
    /// The DID is not tracked: nothing raised, no row made.
    Untracked,
    /// The DID's lock stayed held until the deadline: nothing raised.
    Busy,
    /// Catch-up's check found a skipped record held in an older version:
    /// rolled back, nothing raised.
    Replayed,
}

/// Raise `did`'s listed revs in `which` to `rev` (replay-readiness design
/// §4.2): `GREATEST`, so they only rise. Each try takes the read guard, a
/// fresh connection and a transaction, then the DID's advisory lock
/// exclusive by `pg_try_advisory_xact_lock`: every writer of the DID holds
/// it shared from its start, so the raise commits only when no write that
/// read the old listed rev is in flight, and every later one sees the new
/// rev. It never waits in the lock's queue, where it would stall every
/// later shared locker (the consumer); a held lock releases everything and
/// tries again 20 ms on, until `until` ([`METRIC_LISTED_REV_LOCK_RETRIES`]).
///
/// With `skipped` (catch-up), the check runs first under the lock: a
/// skipped record now stored present, below `rev`, with another CID ends
/// the raise [`Raise::Replayed`], rolled back.
///
/// A row is inserted only for a tracked DID, under the guard the try holds;
/// for an untracked one nothing is raised.
///
/// # Errors
///
/// Any database error.
pub async fn raise_listed_rev(
    writer: &Writer,
    did: &str,
    rev: &str,
    which: ListedRevs,
    until: std::time::Instant,
    skipped: Option<&[Skipped]>,
) -> Result<Raise, sqlx::Error> {
    loop {
        let guard = writer.scope().read_guard().await;
        if !guard.is_tracked(did) {
            return Ok(Raise::Untracked);
        }
        let mut tx = writer.pool().begin().await?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended('did:' || $1, 0))")
            .bind(did)
            .fetch_one(&mut *tx)
            .await?;
        if locked {
            #[cfg(any(test, feature = "testing"))]
            let skipped = skipped.filter(|_| !crate::test_support::hooks::injected_in(crate::test_support::hooks::LISTED_REV_CHECK_OFF, writer.pool(), did));
            for s in skipped.unwrap_or_default() {
                if writer.private().replayed_since_listing(&mut tx, s.nsid, &s.uris, &s.cids, rev).await? {
                    tx.rollback().await?;
                    return Ok(Raise::Replayed);
                }
            }
            sqlx::query(
                "INSERT INTO sync_state (did, post_listed_rev) VALUES ($1, CASE WHEN $3 THEN $2 END) \
                 ON CONFLICT (did) DO UPDATE SET \
                   post_listed_rev = GREATEST(sync_state.post_listed_rev, EXCLUDED.post_listed_rev)",
            )
            .bind(did)
            .bind(rev)
            .bind(which.post)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            drop(guard);
            return Ok(Raise::Raised);
        }
        tx.rollback().await?;
        drop(guard);
        if std::time::Instant::now() + LISTED_REV_RETRY >= until {
            return Ok(Raise::Busy);
        }
        metrics::counter!(METRIC_LISTED_REV_LOCK_RETRIES).increment(1);
        tokio::time::sleep(LISTED_REV_RETRY).await;
    }
}

/// Test fixtures that store rows as the writer does, with their ids
/// interned first.
#[cfg(any(test, feature = "testing"))]
pub(crate) mod fixtures {
    use chrono::{DateTime, Utc};
    use serde_json::Value;
    use sqlx::PgPool;

    use super::*;

    /// Store a post (no feed item) from its record, at `rev`, created at
    /// `created_at` or the record's own time. Returns its URI.
    ///
    /// # Panics
    ///
    /// On a database error or a record the writer would refuse.
    pub async fn put_post(pool: &PgPool, author: &str, rkey: &str, cid: &str, rev: &str, record: &Value, created_at: Option<DateTime<Utc>>) -> String {
        let op = RawOp { action: Action::Create, collection: super::super::classifier::NSID_POST.to_string(), rkey: rkey.to_string(), cid: Some(cid.to_string()), record: Some(record.clone()) };
        let Prepared::Upsert(u) = prepare(author, &op, Utc::now()) else {
            panic!("not a post: {record}");
        };
        let Body::Post(p) = &u.body else {
            panic!("not a post: {record}");
        };
        let mut p = p.as_ref().clone();
        if let Some(at) = created_at {
            p.created_at = at;
        }
        let ids = Ids::new(pool.clone());
        let mut dids = vec![author.to_string()];
        dids.extend(post_references(&p).filter_map(ref_did));
        dids.extend(p.mention_dids.iter().cloned());
        let accounts = ids.account_ids(&dids).await.expect("intern");
        let me = accounts[author];
        let mut keys = vec![(me, rkey.to_string())];
        keys.extend(post_references(&p).filter_map(ref_rkey).filter_map(|(d, k)| accounts.get(&d).map(|a| (*a, k))));
        let rkeys = ids.rkey_ids(&keys).await.expect("alias");
        let key = (me, rkeys[&(me, rkey.to_string())]);
        let post = post_ids(pool, &accounts, &rkeys, key, &u, &p).await.expect("ids");
        let mut conn = pool.acquire().await.expect("conn");
        upsert_post(&mut conn, &post, &p, rev, true).await.expect("post");
        drop(conn);
        crate::counts::before_read(pool).await;
        u.uri.clone()
    }

    /// Replace a stored post's record, as a newer write of it would, keeping
    /// its key, its CID and its times: every column read from the record
    /// (references, embed kind, mentions, search columns) follows.
    ///
    /// # Panics
    ///
    /// On a database error, a post that is not stored, or a record the
    /// writer would refuse.
    pub async fn rewrite_post(pool: &PgPool, uri: &str, record: &Value) {
        type Stored = (String, String, Vec<u8>, i64, DateTime<Utc>);
        let row: Stored = sqlx::query_as(
            "SELECT d.did, bigint_to_rkey(p.rkey), p.cid, p.rev, p.created_at FROM posts p JOIN dids d ON d.id = p.author, ref_of($1) k \
             WHERE k.coll = 1 AND p.author = k.author AND p.rkey = k.rkey",
        )
        .bind(uri)
        .fetch_one(pool)
        .await
        .expect("stored post");
        let (author, rkey, cid, rev, created_at) = row;
        let next = crate::db::ids::rev_string(rev.saturating_add(1));
        put_post(pool, &author, &rkey, &crate::db::ids::cid_from_db(&cid), &next, record, Some(created_at)).await;
    }

    /// Store a record of a keyed v3 table (a list, list item, list block,
    /// opt-out, starter pack, labeler service, self record, gate or poll)
    /// from its record at `rev`, as the writer does, interning its ids
    /// first. Returns its URI.
    ///
    /// # Panics
    ///
    /// On a database error, or a record the writer would refuse or store
    /// elsewhere.
    pub async fn put_record(pool: &PgPool, author: &str, collection: &str, rkey: &str, cid: &str, rev: &str, record: &Value) -> String {
        let op = RawOp { action: Action::Create, collection: collection.to_string(), rkey: rkey.to_string(), cid: Some(cid.to_string()), record: Some(record.clone()) };
        let Prepared::Upsert(u) = prepare(author, &op, Utc::now()) else {
            panic!("not stored: {collection} {record}");
        };
        let Body::Row(row) = &u.body else {
            panic!("not a v3 row: {collection} {record}");
        };
        let ids = Ids::new(pool.clone());
        let mut dids = vec![author.to_string()];
        for (_, cell) in &row.cells {
            match cell {
                Cell::Account(did) => dids.push(did.clone()),
                Cell::Ref(_, uri) => dids.extend(ref_did(uri)),
                _ => {}
            }
        }
        let accounts = ids.account_ids(&dids).await.expect("intern");
        let me = accounts[author];
        let mut keys = vec![(me, rkey.to_string())];
        for (_, cell) in &row.cells {
            match cell {
                Cell::OwnRkey(k) => keys.push((me, k.clone())),
                Cell::Ref(_, uri) => keys.extend(ref_rkey(uri).and_then(|(d, k)| accounts.get(&d).map(|a| (*a, k)))),
                _ => {}
            }
        }
        let rkeys = ids.rkey_ids(&keys).await.expect("alias");
        let own = rkeys.get(&(me, rkey.to_string())).copied();
        let row_ids = row_ids(pool, &accounts, &rkeys, me, own, &u, row).await.expect("ids").expect("keyable");
        let mut conn = pool.acquire().await.expect("conn");
        upsert_row(&mut conn, row, &row_ids, rev).await.expect("row");
        u.uri.clone()
    }

    /// Store a feed item of `originator`: its own record `item` (a post or a
    /// repost) showing the post `post`.
    ///
    /// # Panics
    ///
    /// On a database error or a URI that cannot be keyed.
    pub async fn put_feed_item(pool: &PgPool, item: &str, post: &str, kind: &str, sort_at: DateTime<Utc>) {
        crate::test_support::interactions::intern(pool, &[item, post]).await;
        type Keys = (Option<i32>, Option<i16>, Option<i64>, Option<i32>, Option<i64>);
        let key: Keys = sqlx::query_as(
            "SELECT i.author, i.coll, i.rkey, p.author, p.rkey FROM ref_of($1) i, ref_of($2) p WHERE p.coll = 1",
        )
        .bind(item)
        .bind(post)
        .fetch_one(pool)
        .await
        .expect("keys");
        let (Some(originator), Some(coll), Some(src_rkey), Some(post_author), Some(post_rkey)) = key else {
            panic!("not keyable: {item} {post}");
        };
        let row = FeedItemRow {
            originator,
            is_repost: coll == crate::db::ids::COLL_REPOST,
            src_rkey,
            kind: crate::db::posts::feed_kind(kind),
            post: (post_author, post_rkey),
        };
        let mut conn = pool.acquire().await.expect("conn");
        upsert_feed_item(&mut conn, &row, sort_at).await.expect("feed item");
    }
}

#[cfg(test)]
mod batch_tests;

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const MEMBER: &str = "did:plc:member";

    fn sets() -> ScopeSets {
        let mut s = ScopeSets::default();
        s.members.insert(MEMBER.into());
        s.members.insert("did:plc:m2".into());
        s.scope.insert(MEMBER.into());
        s
    }

    fn op(action: Action, collection: &str, rkey: &str, record: Option<Value>) -> RawOp {
        RawOp {
            action,
            collection: collection.into(),
            rkey: rkey.into(),
            cid: record.as_ref().map(|_| "bafycid".to_string()),
            record,
        }
    }

    #[test]
    fn prepare_classifies_and_validates() {
        let now = Utc::now();
        assert_eq!(
            prepare("did:plc:a", &op(Action::Create, "app.bsky.feed.generator", "3k", Some(json!({}))), now),
            Prepared::Skip("unindexed")
        );
        // A listitem naming a list outside its own repo is unindexed too.
        let foreign = json!({"list": "at://did:plc:b/app.bsky.graph.list/3k", "subject": "did:plc:c"});
        assert_eq!(
            prepare("did:plc:a", &op(Action::Create, "app.bsky.graph.listitem", "3k", Some(foreign)), now),
            Prepared::Skip("unindexed")
        );
        assert!(matches!(
            prepare("did:plc:a", &op(Action::Create, "app.bsky.feed.like", "3k", Some(json!({"subject": 1}))), now),
            Prepared::Invalid(_)
        ));
        assert!(matches!(
            prepare("did:plc:a", &op(Action::Create, "app.bsky.feed.like", "bad rkey!", Some(json!({}))), now),
            Prepared::Invalid(_)
        ));
        match prepare("did:plc:a", &op(Action::Delete, "app.bsky.feed.post", "3k", None), now) {
            Prepared::Delete(d) => {
                assert_eq!(d.uri, "at://did:plc:a/app.bsky.feed.post/3k");
                assert_eq!(d.kind, RecordKind::Post);
            }
            other => panic!("expected delete, got {other:?}"),
        }
    }

    #[test]
    fn prepare_builds_admission_subjects() {
        let now = Utc::now();
        let reply = json!({"text": "r", "reply": {
            "root": {"uri": "at://did:plc:root/app.bsky.feed.post/1", "cid": "c"},
            "parent": {"uri": "at://did:plc:parent/app.bsky.feed.post/2", "cid": "c"}}});
        match prepare("did:plc:a", &op(Action::Create, "app.bsky.feed.post", "3k", Some(reply)), now) {
            Prepared::Upsert(u) => assert_eq!(u.input.subjects, ["did:plc:parent", "did:plc:root"]),
            other => panic!("expected upsert, got {other:?}"),
        }
        let follow = json!({"subject": "did:plc:b", "createdAt": "2026-01-01T00:00:00Z"});
        match prepare("did:plc:a", &op(Action::Create, "app.bsky.graph.follow", "3k", Some(follow)), now) {
            Prepared::Upsert(u) => {
                assert_eq!(u.input.kind, RecordKind::Follow);
                assert_eq!(u.input.subjects, ["did:plc:b"]);
            }
            other => panic!("expected upsert, got {other:?}"),
        }
    }

    #[test]
    fn notification_rules() {
        let s = sets();
        let like = Body::Like(SubjectRecord {
            subject: super::super::records::StrongRef {
                uri: format!("at://{MEMBER}/app.bsky.feed.post/1"),
                cid: None,
            },
            via: None,
            created_at: Utc::now(),
        });
        let n = notifications_for("did:plc:x", &like, &s);
        assert_eq!(n.len(), 1);
        assert_eq!((n[0].recipient.as_str(), n[0].reason), (MEMBER, "like"));
        // No self-notification, no non-member recipients.
        assert!(notifications_for(MEMBER, &like, &s).is_empty());

        let post = Body::Post(Box::new(
            PostRecord::parse(
                &json!({"text": "t",
                    "reply": {"root": {"uri": "at://did:plc:m2/app.bsky.feed.post/1"},
                              "parent": {"uri": format!("at://{MEMBER}/app.bsky.feed.post/2")}},
                    "facets": [{"features": [
                        {"$type": "app.bsky.richtext.facet#mention", "did": MEMBER},
                        {"$type": "app.bsky.richtext.facet#mention", "did": "did:plc:outsider"}]}]}),
                Utc::now(),
            )
            .expect("post"),
        ));
        let n = notifications_for("did:plc:x", &post, &s);
        // Reply beats mention for MEMBER; root author gets its own reply.
        assert_eq!(
            n.iter().map(|x| (x.recipient.as_str(), x.reason)).collect::<Vec<_>>(),
            [(MEMBER, "reply"), ("did:plc:m2", "reply")]
        );
    }

    /// T-AW10 (actionable-warnings design §6.2, §6.3): which refused commits
    /// could matter.
    #[test]
    fn which_refused_commits_could_matter() {
        use crate::indexing::PublicMode;
        const STRANGER: &str = "did:plc:stranger";
        const NEIGHBOUR: &str = "did:plc:neighbour";
        const OWNER: &str = "did:plc:listowner";
        let now = Utc::now();
        let mut s = sets();
        s.scope.insert(NEIGHBOUR.into());
        s.subscribed.owners.insert(OWNER.into(), 0);
        let like_of = |author: &str| {
            op(Action::Create, "app.bsky.feed.like", "3kaaaaaaaaaaa", Some(json!({
                "subject": {"uri": format!("at://{author}/app.bsky.feed.post/3kbbbbbbbbbbb"), "cid": "bafy"},
                "createdAt": "2026-10-20T00:00:00Z"})))
        };
        let block_of = |subject: &str| {
            op(Action::Create, "app.bsky.graph.block", "3kaaaaaaaaaaa", Some(json!({"subject": subject, "createdAt": "2026-10-20T00:00:00Z"})))
        };
        let post = op(Action::Create, "app.bsky.feed.post", "3kaaaaaaaaaaa", Some(json!({"text": "hi", "createdAt": "2026-10-20T00:00:00Z"})));
        let delete = op(Action::Delete, "app.bsky.feed.like", "3kaaaaaaaaaaa", None);
        let generator = op(Action::Create, "app.bsky.feed.generator", "3kaaaaaaaaaaa", Some(json!({})));
        // `subject.uri` is not an at-uri, so the like does not parse; the
        // other string is what the scan finds.
        let broken_like = |named: &str| op(Action::Create, "app.bsky.feed.like", "3kaaaaaaaaaaa", Some(json!({"subject": {"uri": "not-a-uri", "x": named}})));
        // No record: malformed.
        let private = op(Action::Create, "tools.kryphocron.feed.postPrivate", "3kaaaaaaaaaaa", None);
        for mode in [PublicMode::On, PublicMode::Off] {
            s.public.mode = mode;
            let m = |repo: &str, ops: &[RawOp]| commit_matters(repo, ops, &s, now);
            assert!(!m(STRANGER, &[like_of("did:plc:nobody")]), "{mode:?}");
            // A like of a member's post is admitted under On (rule 2); the
            // off rule keeps only members' likes.
            assert_eq!(m(STRANGER, &[like_of(MEMBER)]), mode == PublicMode::On, "{mode:?}");
            assert!(m(STRANGER, &[block_of(MEMBER)]), "{mode:?}: a block of a member");
            assert!(!m(STRANGER, &[block_of("did:plc:nobody")]), "{mode:?}");
            assert!(m(STRANGER, std::slice::from_ref(&delete)), "{mode:?}: a delete always matters");
            assert!(m(MEMBER, std::slice::from_ref(&generator)), "{mode:?}: a member's commit");
            assert!(m(OWNER, std::slice::from_ref(&generator)), "{mode:?}: a subscribed-list owner's commit");
            assert!(!m(STRANGER, std::slice::from_ref(&generator)), "{mode:?}: skipped only");
            assert!(!m(STRANGER, &[]), "{mode:?}: no ops");
            // A malformed op: by what its strings name.
            assert!(m(STRANGER, &[broken_like(&format!("at://{MEMBER}/app.bsky.feed.post/1"))]), "{mode:?}");
            assert!(!m(STRANGER, &[broken_like("at://did:plc:nobody/app.bsky.feed.post/1")]), "{mode:?}");
            assert!(m(NEIGHBOUR, &[broken_like("at://did:plc:nobody/app.bsky.feed.post/1")]), "{mode:?}: its repo is in S");
            assert!(m(STRANGER, std::slice::from_ref(&private)), "{mode:?}: the private tier's path");
        }
        // A non-member in S: its post is stored under On, not under Off.
        s.public.mode = PublicMode::On;
        assert!(commit_matters(NEIGHBOUR, std::slice::from_ref(&post), &s, now));
        s.public.mode = PublicMode::Off;
        assert!(!commit_matters(NEIGHBOUR, std::slice::from_ref(&post), &s, now));
        assert!(names_member(&json!({"a": [{"b": MEMBER}]}), &s));
        assert!(!names_member(&json!({"a": [1, "did:plc:nobody", null]}), &s));
    }

    #[test]
    fn deterministic_sqlstates() {
        assert!(!is_deterministic(&sqlx::Error::PoolTimedOut));
    }

    /// T-3 (public-indexing design §4.1): the inbound-block pass never
    /// writes a block it was told is grow-only. A debug build stops there.
    #[test]
    #[cfg_attr(debug_assertions, should_panic(expected = "a block is never grow-only"))]
    fn a_grow_only_block_is_never_written() {
        assert!(!inbound_block_admitted(Admission::GrowOnly));
    }

    /// Postgres-backed tests (see `crate::test_support`).
    mod pg {
        use std::time::Duration;

        use super::*;
        use crate::config::ScopePolicy;
        use crate::db::locks::lock_did_exclusive;
        use crate::indexing::{PublicMode, PublicState};
        use crate::private_tier::DisabledPrivateTier;
        use crate::test_support::fresh_db;

        const AUTHOR: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        const SUBJECT: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        const RKEY: &str = "3kaaaaaaaaaaa";

        const OPTIONS: ApplyOptions = ApplyOptions {
            advance_applied_rev: true,
            dead_letter_readiness: true,
            attempts: 5,
            live: true,
            subscription_rules: true,
            source: WriteSource::Firehose,
        };

        fn writer(pool: &PgPool, member: bool) -> Writer {
            let mut sets = ScopeSets::default();
            sets.scope.insert(AUTHOR.into());
            if member {
                sets.members.insert(AUTHOR.into());
            }
            let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
            Writer::new(pool.clone(), scope, Arc::new(DisabledPrivateTier))
        }

        fn post_op(action: Action, text: &str) -> RawOp {
            RawOp {
                action,
                collection: "app.bsky.feed.post".into(),
                rkey: RKEY.into(),
                cid: (action != Action::Delete).then(|| format!("bafy{text}")),
                record: (action != Action::Delete).then(|| json!({"text": text, "createdAt": "2026-09-26T00:00:00Z"})),
            }
        }

        /// The `n`th of a run of valid TID revs, in order.
        fn rev(n: usize) -> String {
            const ALPHABET: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";
            let digit = |d: usize| char::from(ALPHABET[d % 32]);
            format!("3kaaaaaaaa{}{}{}", digit(n / 1024), digit(n / 32), digit(n))
        }

        async fn post_rev(pool: &PgPool) -> Option<(String, String)> {
            sqlx::query_as(&format!(
                "SELECT bigint_to_rev(p.rev), s.text FROM posts p JOIN post_search s ON s.author = p.author AND s.rkey = p.rkey WHERE {}",
                crate::test_support::posts::key_is("p", &format!("at://{AUTHOR}/app.bsky.feed.post/{RKEY}"))
            ))
            .fetch_optional(pool)
            .await
            .expect("query post")
        }

        /// design-v3 §4.3: a list owner outside scope has its list items
        /// copied for the members who reference the list, and nothing is
        /// written to the public tables. With `subscription_rules` off
        /// (`requestRecord`) nothing of rule 4 is written at all.
        #[tokio::test]
        async fn the_owner_side_rules_run_beside_admission() {
            use crate::subscriptions::list_phase;
            use crate::subscriptions::references::{Budget, mute_list};

            let Some(db) = fresh_db("writer_owner_side").await else {
                return;
            };
            let p = &db.pool;
            let owner = "did:plc:oooooooooooooooooooooooo";
            let list = format!("at://{owner}/app.bsky.graph.list/3klist");
            mute_list(p, AUTHOR, &list, Budget { max_references: 5, max_owners: 5 }).await.expect("mute");
            list_phase::apply(p, &list, 600).await.expect("apply");
            let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000);
            scope.refresh_subscribed(p, std::slice::from_ref(&list)).await.expect("subscribed");
            let w = Writer::new(p.clone(), scope.clone(), Arc::new(DisabledPrivateTier));
            let op = |action: Action, collection: &str, rkey: &str, record: Value| RawOp {
                action,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: (action != Action::Delete).then(|| format!("bafy{rkey}")),
                record: (action != Action::Delete).then_some(record),
            };
            let count = |sql: &'static str| async move { sqlx::query_scalar::<_, i64>(sql).fetch_one(p).await.expect(sql) };
            let now = "2026-09-26T00:00:00Z";
            let item = |rkey: &str| op(Action::Create, "app.bsky.graph.listitem", rkey, json!({"list": list, "subject": SUBJECT, "createdAt": now}));
            let record = op(
                Action::Create,
                "app.bsky.graph.list",
                "3klist",
                json!({"name": "n", "purpose": "app.bsky.graph.defs#modlist", "createdAt": now}),
            );

            // Off: the owner's write leaves no trace in rule 4's tables.
            let quiet = ApplyOptions { subscription_rules: false, ..OPTIONS };
            let r = w.apply(owner, &rev(1), &[record.clone(), item("3kone")], quiet).await.expect("apply");
            assert!(r.outcomes.iter().all(|o| matches!(o, OpOutcome::Rejected(_))), "{:?}", r.outcomes);
            assert_eq!(count("SELECT count(*) FROM subscribed_list_items").await, 0);
            assert_eq!(count("SELECT count(*) FROM subscribed_lists WHERE purpose IS NOT NULL").await, 0);

            // On: the same ops are still refused for the public tables, and
            // the copy and the purpose are written.
            let r = w.apply(owner, &rev(2), &[record, item("3kone"), item("3ktwo")], OPTIONS).await.expect("apply");
            assert!(r.outcomes.iter().all(|o| matches!(o, OpOutcome::Rejected(_))), "{:?}", r.outcomes);
            assert!(r.failed.is_empty());
            assert_eq!(count("SELECT count(*) FROM subscribed_list_items").await, 2);
            assert_eq!(count("SELECT count(*) FROM subscribed_lists WHERE purpose = 'app.bsky.graph.defs#modlist'").await, 1);
            assert_eq!(count("SELECT count(*) FROM list_items").await + count("SELECT count(*) FROM lists").await, 0);
            assert_eq!(scope.snapshot().await.subscribed.lists.get(&list), Some(&2));

            // A delete removes the copy and leaves a tombstone; the public
            // tombstone table learns nothing; the counts follow.
            let gone = op(Action::Delete, "app.bsky.graph.listitem", "3kone", Value::Null);
            w.apply(owner, &rev(3), &[gone], OPTIONS).await.expect("apply");
            assert_eq!(count("SELECT count(*) FROM subscribed_list_items").await, 1);
            assert_eq!(count("SELECT count(*) FROM subscription_tombstones").await, 1);
            assert_eq!(count("SELECT count(*) FROM record_tombstones").await, 0);
            let snap = scope.snapshot().await;
            assert_eq!((snap.subscribed.lists.get(&list), snap.subscribed.owners.get(owner)), (Some(&1), Some(&1)));
            // The late create of the deleted item is not copied again.
            w.apply(owner, &rev(2), &[item("3kone")], OPTIONS).await.expect("apply");
            assert_eq!(count("SELECT count(*) FROM subscribed_list_items").await, 1);
            // Someone who owns no subscribed list is untouched by all this.
            w.apply(SUBJECT, &rev(1), &[op(Action::Delete, "app.bsky.graph.listitem", "3kx", Value::Null)], OPTIONS).await.expect("apply");
            assert_eq!(count("SELECT count(*) FROM subscription_tombstones").await, 1);
            db.drop_db().await;
        }

        /// design-v3 §4.3: a member's list block is a reference to the
        /// list, on every write path; it follows the record when the
        /// record is changed to name another list, and goes with it.
        #[tokio::test]
        async fn a_members_list_block_is_a_reference() {
            let Some(db) = fresh_db("writer_list_block_reference").await else {
                return;
            };
            let p = &db.pool;
            let mut sets = ScopeSets::default();
            sets.scope.insert(AUTHOR.into());
            sets.members.insert(AUTHOR.into());
            let w = Writer::new(p.clone(), ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
            let list = |n: u32| format!("at://{SUBJECT}/app.bsky.graph.list/3klist{n}");
            let block = |action: Action, n: u32| RawOp {
                action,
                collection: "app.bsky.graph.listblock".into(),
                rkey: "3kblock".into(),
                cid: (action != Action::Delete).then(|| format!("bafy{n}")),
                record: (action != Action::Delete).then(|| json!({"subject": list(n), "createdAt": "2026-09-26T00:00:00Z"})),
            };
            let references = || async move {
                sqlx::query_as::<_, (String, String, bool)>("SELECT list_uri, source, admitted FROM list_references ORDER BY list_uri")
                    .fetch_all(p)
                    .await
                    .expect("references")
            };
            // `requestRecord` runs the member phase too.
            let request = ApplyOptions { subscription_rules: false, ..OPTIONS };
            w.apply(AUTHOR, &rev(1), &[block(Action::Create, 1)], request).await.expect("apply");
            assert_eq!(references().await, vec![(list(1), "block".to_string(), true)]);
            w.apply(AUTHOR, &rev(2), &[block(Action::Update, 2)], OPTIONS).await.expect("apply");
            assert_eq!(references().await, vec![(list(2), "block".to_string(), true)]);
            w.apply(AUTHOR, &rev(3), &[block(Action::Delete, 2)], OPTIONS).await.expect("apply");
            assert!(references().await.is_empty());
            // Each change left a marker for the list phase.
            let marked: i64 = sqlx::query_scalar("SELECT count(DISTINCT list_uri) FROM list_reference_changes").fetch_one(p).await.expect("markers");
            assert_eq!(marked, 2);
            // Someone who is not a member gets no reference.
            w.apply(SUBJECT, &rev(1), &[block(Action::Create, 1)], OPTIONS).await.expect("apply");
            assert!(references().await.is_empty());
            db.drop_db().await;
        }

        /// design-v3 §8.6: a like made from a member's repost notifies the
        /// reposter, only when the repost is stored and has the same
        /// subject; a follow through a starter pack keeps the pack.
        #[tokio::test]
        async fn via_reasons_and_the_follows_starter_pack() {
            let Some(db) = fresh_db("writer_via_reasons").await else {
                return;
            };
            let p = &db.pool;
            let liker = "did:plc:cccccccccccccccccccccccc";
            let mut sets = ScopeSets::default();
            sets.scope.insert(AUTHOR.into());
            sets.scope.insert(liker.into());
            sets.members.insert(AUTHOR.into());
            let w = Writer::new(p.clone(), ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
            let op = |collection: &str, rkey: &str, record: Value| RawOp {
                action: Action::Create,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: Some(format!("bafy{rkey}")),
                record: Some(record),
            };
            let post = format!("at://{SUBJECT}/app.bsky.feed.post/3kpost");
            let other = format!("at://{SUBJECT}/app.bsky.feed.post/3kother");
            let repost = format!("at://{AUTHOR}/app.bsky.feed.repost/3krepost");
            let subject = |uri: &str| json!({"uri": uri, "cid": "bafysubject"});
            let now = "2026-09-26T00:00:00Z";
            // The member reposts a stranger's post.
            let r = op("app.bsky.feed.repost", "3krepost", json!({"subject": subject(&post), "createdAt": now}));
            w.apply(AUTHOR, &rev(1), &[r], OPTIONS).await.expect("apply");
            // A like made from that repost, and one whose `via` names the
            // repost but likes another post.
            let via = json!({"uri": repost, "cid": "bafy3krepost"});
            let like = op("app.bsky.feed.like", "3klike", json!({"subject": subject(&post), "via": via, "createdAt": now}));
            let stray = op("app.bsky.feed.like", "3kstray", json!({"subject": subject(&other), "via": via, "createdAt": now}));
            w.apply(liker, &rev(1), &[like, stray], OPTIONS).await.expect("apply");
            let got: Vec<(String, Option<String>, String)> =
                sqlx::query_as("SELECT reason, reason_subject, record_uri FROM notifications WHERE recipient_did = $1 ORDER BY id")
                    .bind(AUTHOR)
                    .fetch_all(p)
                    .await
                    .expect("notifications");
            assert_eq!(got, [("like-via-repost".to_string(), Some(repost.clone()), format!("at://{liker}/app.bsky.feed.like/3klike"))]);
            // A follow made through a starter pack.
            let pack = format!("at://{SUBJECT}/app.bsky.graph.starterpack/3kpack");
            let follow = op(
                "app.bsky.graph.follow",
                "3kfollow",
                json!({"subject": AUTHOR, "via": {"uri": pack, "cid": "bafypack"}, "createdAt": now}),
            );
            w.apply(liker, &rev(2), &[follow], OPTIONS).await.expect("apply");
            let stored: Option<String> = sqlx::query_scalar("SELECT starter_pack_uri FROM notifications WHERE reason = 'follow'")
                .fetch_one(p)
                .await
                .expect("follow notification");
            assert_eq!(stored, Some(pack));
            // Joining through the member's starter pack: a profile created
            // live tells the member; an edit, or a backfilled create, does
            // not.
            let mine = format!("at://{AUTHOR}/app.bsky.graph.starterpack/3kmine");
            let profile = |name: &str, action: Action| RawOp {
                action,
                collection: "app.bsky.actor.profile".into(),
                rkey: "self".into(),
                cid: Some(format!("bafy{name}")),
                record: Some(json!({"displayName": name, "joinedViaStarterPack": {"uri": mine, "cid": "bafymine"},
                                    "createdAt": Utc::now().to_rfc3339()})),
            };
            let joined = || async {
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM notifications WHERE reason = 'starterpack-joined' AND recipient_did = $1 AND reason_subject = $2")
                    .bind(AUTHOR)
                    .bind(&mine)
                    .fetch_one(p)
                    .await
                    .expect("count")
            };
            let backfill = ApplyOptions { live: false, source: WriteSource::Backfill, ..OPTIONS };
            w.apply(liker, &rev(3), &[profile("first", Action::Create)], backfill).await.expect("apply");
            assert_eq!(joined().await, 0);
            w.apply(liker, &rev(4), &[profile("edited", Action::Update)], OPTIONS).await.expect("apply");
            assert_eq!(joined().await, 0);
            w.apply(liker, &rev(5), &[profile("again", Action::Create)], OPTIONS).await.expect("apply");
            assert_eq!(joined().await, 1);
            db.drop_db().await;
        }

        /// B-59 (design-v3 §5.3): a reply in, and a like of a post in, a
        /// thread the member muted writes no notification row, so unmuting
        /// brings none back; a reply after the unmute notifies again.
        #[tokio::test]
        async fn a_muted_thread_writes_no_notification() {
            let Some(db) = fresh_db("writer_thread_mute").await else {
                return;
            };
            let p = &db.pool;
            let other = "did:plc:cccccccccccccccccccccccc";
            let mut sets = ScopeSets::default();
            sets.scope.insert(AUTHOR.into());
            sets.scope.insert(other.into());
            sets.members.insert(AUTHOR.into());
            let w = Writer::new(p.clone(), ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
            let op = |collection: &str, rkey: &str, record: Value| RawOp {
                action: Action::Create,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: Some(format!("bafy{rkey}")),
                record: Some(record),
            };
            let now = "2026-09-26T00:00:00Z";
            let root = format!("at://{AUTHOR}/app.bsky.feed.post/3kroot");
            let mine = format!("at://{AUTHOR}/app.bsky.feed.post/3kmine");
            let strong = |uri: &str| json!({"uri": uri, "cid": "bafyx"});
            let reply_to = |rkey: &str, parent: &str| {
                op("app.bsky.feed.post", rkey, json!({"text": rkey, "createdAt": now, "reply": {"root": strong(&root), "parent": strong(parent)}}))
            };
            w.apply(AUTHOR, &rev(1), &[op("app.bsky.feed.post", "3kroot", json!({"text": "root", "createdAt": now}))], OPTIONS).await.expect("apply");
            // The member's own reply under its root, then the mute.
            w.apply(AUTHOR, &rev(2), &[reply_to("3kmine", &root)], OPTIONS).await.expect("apply");
            exec_sql(p, &format!("INSERT INTO thread_mutes (viewer_did, root_uri) VALUES ('{AUTHOR}', '{root}')")).await;
            // A reply to the root, a reply to the member's reply, a like of
            // the member's reply and a like of the root.
            let muted = [
                reply_to("3kreply", &root),
                reply_to("3kdeep", &mine),
                op("app.bsky.feed.like", "3klike", json!({"subject": strong(&mine), "createdAt": now})),
                op("app.bsky.feed.like", "3krootlike", json!({"subject": strong(&root), "createdAt": now})),
            ];
            w.apply(other, &rev(1), &muted, OPTIONS).await.expect("apply");
            let rows = || async {
                sqlx::query_scalar::<_, String>("SELECT record_uri FROM notifications WHERE recipient_did = $1 ORDER BY id")
                    .bind(AUTHOR)
                    .fetch_all(p)
                    .await
                    .expect("notifications")
            };
            assert_eq!(rows().await, Vec::<String>::new());
            // Unmuted: nothing comes back, and a new reply notifies.
            exec_sql(p, "DELETE FROM thread_mutes").await;
            assert_eq!(rows().await, Vec::<String>::new());
            w.apply(other, &rev(2), &[reply_to("3kafter", &root)], OPTIONS).await.expect("apply");
            assert_eq!(rows().await, [format!("at://{other}/app.bsky.feed.post/3kafter")]);
            db.drop_db().await;
        }

        async fn exec_sql(pool: &PgPool, sql: &str) {
            sqlx::query(sql).execute(pool).await.expect("exec");
        }

        /// B-43: `subscribed-post` comes only from a live write of a fresh
        /// post, for a subscription the author's declaration allows.
        #[tokio::test]
        async fn a_subscribed_authors_post_notifies_its_subscribers() {
            let Some(db) = fresh_db("writer_subscribed_post").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let exec = |sql: String| async move {
                sqlx::query(&sql).execute(p).await.expect("setup");
            };
            exec(format!("INSERT INTO members (did, source, ready_at) VALUES ('{SUBJECT}', 'admin', now())")).await;
            exec(format!("INSERT INTO sync_state (did, last_resync_at) VALUES ('{AUTHOR}', now())")).await;
            crate::test_support::graph::follow(p, SUBJECT, AUTHOR, "1").await;
            exec(format!(
                "INSERT INTO activity_subscriptions (subscriber_did, subject_did, post, reply, created_at) VALUES \
                 ('{SUBJECT}', '{AUTHOR}', true, false, now() - interval '1 hour')"
            ))
            .await;
            let post = |rkey: &str, created: String, reply: bool| {
                let mut record = json!({"text": rkey, "createdAt": created});
                if reply {
                    let parent = json!({"uri": format!("at://{AUTHOR}/app.bsky.feed.post/3kfirst"), "cid": "bafyfirst"});
                    record["reply"] = json!({"root": parent, "parent": parent});
                }
                RawOp {
                    action: Action::Create,
                    collection: "app.bsky.feed.post".into(),
                    rkey: rkey.into(),
                    cid: Some(format!("bafy{rkey}")),
                    record: Some(record),
                }
            };
            let fresh = || Utc::now().to_rfc3339();
            let notified = || async {
                sqlx::query_scalar::<_, String>(
                    "SELECT record_uri FROM notifications WHERE recipient_did = $1 AND reason = 'subscribed-post' ORDER BY id",
                )
                .bind(SUBJECT)
                .fetch_all(p)
                .await
                .expect("notifications")
            };
            let backfill = ApplyOptions { live: false, source: WriteSource::Backfill, ..OPTIONS };

            // Not from the firehose; a reply, which the subscription leaves
            // out; a post older than the limit: nothing.
            w.apply(AUTHOR, &rev(1), &[post("3kfirst", fresh(), false)], backfill).await.expect("apply");
            w.apply(AUTHOR, &rev(2), &[post("3kreply", fresh(), true)], OPTIONS).await.expect("apply");
            w.apply(AUTHOR, &rev(3), &[post("3kold", "2026-01-01T00:00:00Z".into(), false)], OPTIONS).await.expect("apply");
            assert!(notified().await.is_empty());
            // A fresh post from the firehose: one notification.
            w.apply(AUTHOR, &rev(4), &[post("3kfresh", fresh(), false)], OPTIONS).await.expect("apply");
            assert_eq!(notified().await, [format!("at://{AUTHOR}/app.bsky.feed.post/3kfresh")]);
            // The author's declaration now refuses: skipped, the row kept.
            let declaration = json!({"$type": "app.bsky.notification.declaration", "allowSubscriptions": "none"});
            crate::test_support::records::self_record(p, AUTHOR, "app.bsky.notification.declaration", &declaration).await;
            w.apply(AUTHOR, &rev(5), &[post("3krefused", fresh(), false)], OPTIONS).await.expect("apply");
            assert_eq!(notified().await.len(), 1);
            let kept: i64 = sqlx::query_scalar("SELECT count(*) FROM activity_subscriptions").fetch_one(p).await.expect("count");
            assert_eq!(kept, 1);
            // An author never backfilled announces nothing.
            exec("DELETE FROM actor_self_records".into()).await;
            exec("UPDATE sync_state SET last_resync_at = NULL".into()).await;
            w.apply(AUTHOR, &rev(6), &[post("3kunsynced", fresh(), false)], OPTIONS).await.expect("apply");
            assert_eq!(notified().await.len(), 1);
            db.drop_db().await;
        }

        /// B-43: clients stamp `createdAt` to the second, so a post made in
        /// the second its subscription was created in is announced; one
        /// from the second before is not.
        #[tokio::test]
        async fn a_post_in_the_subscriptions_own_second_is_announced() {
            let Some(db) = fresh_db("writer_subscribed_same_second").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let exec = |sql: String| async move {
                sqlx::query(&sql).execute(p).await.expect("setup");
            };
            exec(format!("INSERT INTO members (did, source, ready_at) VALUES ('{SUBJECT}', 'admin', now())")).await;
            exec(format!("INSERT INTO sync_state (did, last_resync_at) VALUES ('{AUTHOR}', now())")).await;
            crate::test_support::graph::follow(p, SUBJECT, AUTHOR, "1").await;
            // The subscription is made 700 ms into a whole second.
            let second = DateTime::from_timestamp(Utc::now().timestamp() - 10, 0).expect("second");
            let subscribed = second + chrono::TimeDelta::milliseconds(700);
            exec(format!(
                "INSERT INTO activity_subscriptions (subscriber_did, subject_did, post, reply, created_at) VALUES \
                 ('{SUBJECT}', '{AUTHOR}', true, false, '{}')",
                subscribed.to_rfc3339()
            ))
            .await;
            let post = |rkey: &str, created: DateTime<Utc>| RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.post".into(),
                rkey: rkey.into(),
                cid: Some(format!("bafy{rkey}")),
                record: Some(json!({"text": rkey, "createdAt": created.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)})),
            };
            let notified = || async {
                sqlx::query_scalar::<_, String>(
                    "SELECT record_uri FROM notifications WHERE recipient_did = $1 AND reason = 'subscribed-post' ORDER BY id",
                )
                .bind(SUBJECT)
                .fetch_all(p)
                .await
                .expect("notifications")
            };
            w.apply(AUTHOR, &rev(1), &[post("3kbefore", second - chrono::TimeDelta::seconds(1))], OPTIONS).await.expect("apply");
            assert!(notified().await.is_empty(), "a post from the second before is not announced");
            w.apply(AUTHOR, &rev(2), &[post("3ksame", second)], OPTIONS).await.expect("apply");
            assert_eq!(notified().await, [format!("at://{AUTHOR}/app.bsky.feed.post/3ksame")]);
            db.drop_db().await;
        }

        /// A follow's odd `via` keeps its text in `odd_refs`; an update to a
        /// whole one removes it, an older write leaves the newer row's text
        /// alone, and the delete takes it with the row.
        #[tokio::test]
        async fn a_follows_odd_via_lives_and_goes_with_its_row() {
            let Some(db) = fresh_db("writer_odd_via").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let odd = "at://did:plc:pack/com.example.pack/3myp5txuf7s2d";
            let pack = "at://did:plc:pack/app.bsky.graph.starterpack/3myp5txuf7s2d";
            let follow = |action: Action, via: Option<&str>| RawOp {
                action,
                collection: "app.bsky.graph.follow".into(),
                rkey: "self".into(),
                cid: (action != Action::Delete).then(|| "bafyfollow".to_string()),
                record: (action != Action::Delete).then(|| match via {
                    Some(v) => json!({"subject": SUBJECT, "via": {"uri": v, "cid": "bafyvia"}, "createdAt": "2026-10-01T00:00:00Z"}),
                    None => json!({"subject": SUBJECT, "createdAt": "2026-10-01T00:00:00Z"}),
                }),
            };
            let state = || async {
                let row: (i16, Option<String>, Option<String>) = sqlx::query_as(
                    "SELECT f.via_coll, (SELECT d.did FROM dids d WHERE d.id = f.via_author), \
                       (SELECT o.raw FROM odd_refs o WHERE o.tbl = 4 AND o.author = f.author AND o.rkey = f.rkey AND o.slot = 5) \
                     FROM follows f",
                )
                .fetch_one(p)
                .await
                .expect("follow");
                row
            };
            let report = w.apply(AUTHOR, "3myp5txuf7s2d", &[follow(Action::Create, Some(odd))], OPTIONS).await.expect("apply");
            assert_eq!(report.outcomes, [OpOutcome::Written]);
            assert_eq!(state().await, (0, Some("did:plc:pack".into()), Some(odd.into())));
            w.apply(AUTHOR, "3myp5txuf7s2f", &[follow(Action::Update, Some(pack))], OPTIONS).await.expect("whole");
            assert_eq!(state().await, (11, Some("did:plc:pack".into()), None), "the old text is gone");
            // An older write is refused and leaves the newer row as it is.
            let stale = w.apply(AUTHOR, "3myp5txuf7s2e", &[follow(Action::Update, Some(odd))], OPTIONS).await.expect("stale");
            assert_eq!(stale.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(state().await, (11, Some("did:plc:pack".into()), None));
            w.apply(AUTHOR, "3myp5txuf7s2g", &[follow(Action::Update, Some(odd))], OPTIONS).await.expect("odd again");
            assert_eq!(state().await, (0, Some("did:plc:pack".into()), Some(odd.into())));
            w.apply(AUTHOR, "3myp5txuf7s2h", &[follow(Action::Delete, None)], OPTIONS).await.expect("delete");
            let left: (i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM follows), (SELECT count(*) FROM odd_refs)").fetch_one(p).await.expect("left");
            assert_eq!(left, (0, 0));
            db.drop_db().await;
        }

        /// A like's odd subject keeps its text in `odd_refs` and counts
        /// toward nothing; an update to a whole subject removes the text and
        /// counts, an older write leaves the newer row alone, and the delete
        /// takes the row and its count.
        #[tokio::test]
        async fn a_likes_odd_subject_lives_and_goes_with_its_row() {
            let Some(db) = fresh_db("writer_odd_subject").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let odd = format!("at://{SUBJECT}/app.bsky.feed.post");
            let whole = format!("at://{SUBJECT}/app.bsky.feed.post/3myp5txuf7s2c");
            let like = |action: Action, subject: &str| RawOp {
                action,
                collection: "app.bsky.feed.like".into(),
                rkey: "3myp5txuf7s2a".into(),
                cid: (action != Action::Delete).then(|| "bafylike".to_string()),
                record: (action != Action::Delete).then(|| {
                    json!({"subject": {"uri": subject, "cid": "bafysubject"}, "createdAt": "2026-10-01T00:00:00Z"})
                }),
            };
            let state = || async {
                let row: (i16, Option<String>, Option<String>, i64) = sqlx::query_as(
                    "SELECT l.subj_coll, (SELECT d.did FROM dids d WHERE d.id = l.subj_author), \
                       ref_text(l.subj_author, l.subj_coll, l.subj_rkey, 2::smallint, l.author, l.rkey, 4::smallint), \
                       (SELECT count(*) FROM odd_refs) \
                     FROM likes l",
                )
                .fetch_one(p)
                .await
                .expect("like");
                row
            };
            let report = w.apply(AUTHOR, "3myp5txuf7s2d", &[like(Action::Create, &odd)], OPTIONS).await.expect("apply");
            assert_eq!(report.outcomes, [OpOutcome::Written]);
            assert_eq!(state().await, (0, Some(SUBJECT.into()), Some(odd.clone()), 1));
            let counted: i64 = sqlx::query_scalar("SELECT count(*) FROM post_counts").fetch_one(p).await.expect("counts");
            assert_eq!(counted, 0, "an odd subject counts toward nothing");
            w.apply(AUTHOR, "3myp5txuf7s2f", &[like(Action::Update, &whole)], OPTIONS).await.expect("whole");
            assert_eq!(state().await, (1, Some(SUBJECT.into()), Some(whole.clone()), 0), "the old text is gone");
            assert_eq!(crate::test_support::interactions::post_counts(p, &whole).await.map(|c| c.0), Some(1));
            let stale = w.apply(AUTHOR, "3myp5txuf7s2e", &[like(Action::Update, &odd)], OPTIONS).await.expect("stale");
            assert_eq!(stale.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(state().await, (1, Some(SUBJECT.into()), Some(whole.clone()), 0));
            w.apply(AUTHOR, "3myp5txuf7s2g", &[like(Action::Update, &odd)], OPTIONS).await.expect("odd again");
            assert_eq!(state().await, (0, Some(SUBJECT.into()), Some(odd.clone()), 1));
            assert_eq!(crate::test_support::interactions::post_counts(p, &whole).await.map(|c| c.0), Some(0));
            w.apply(AUTHOR, "3myp5txuf7s2h", &[like(Action::Delete, &odd)], OPTIONS).await.expect("delete");
            let left: (i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM likes), (SELECT count(*) FROM odd_refs)").fetch_one(p).await.expect("left");
            assert_eq!(left, (0, 0));
            db.drop_db().await;
        }

        /// A reply whose root and parent name collections outside the fixed
        /// list keeps both texts in `odd_refs`, each with its author, and
        /// counts toward nothing; a quote of a list is whole. An update that
        /// drops the reply changes its one feed item's kind, and one that
        /// replies to a post again counts; the delete takes the texts, the
        /// search row and the feed item.
        #[tokio::test]
        async fn a_posts_odd_references_live_and_go_with_it() {
            let Some(db) = fresh_db("writer_post_odd_refs").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let odd_root = format!("at://{SUBJECT}/com.example.thing/3myp5txuf7s2c");
            let odd_parent = format!("at://{SUBJECT}/app.bsky.feed.post/3myp5txuf7s2c/x");
            let parent = format!("at://{SUBJECT}/app.bsky.feed.post/3myp5txuf7s2c");
            let list = format!("at://{SUBJECT}/app.bsky.graph.list/3myp5txuf7s2c");
            let op = |action: Action, reply: Option<(&str, &str)>, quote: Option<&str>| {
                let mut record = json!({"text": "hello", "createdAt": "2026-10-01T00:00:00Z"});
                if let Some((root, parent)) = reply {
                    record["reply"] = json!({"root": {"uri": root, "cid": "bafyroot"}, "parent": {"uri": parent, "cid": "bafyparent"}});
                }
                if let Some(q) = quote {
                    record["embed"] = json!({"$type": "app.bsky.embed.record", "record": {"uri": q, "cid": "bafyq"}});
                }
                RawOp {
                    action,
                    collection: "app.bsky.feed.post".into(),
                    rkey: RKEY.into(),
                    cid: (action != Action::Delete).then(|| "bafypost".to_string()),
                    record: (action != Action::Delete).then_some(record),
                }
            };
            type State = (Option<i16>, Option<i16>, Option<i16>, Option<String>, Option<String>, Option<String>, Option<String>, i64, Vec<i16>, i64);
            let state = || async {
                let row: State = sqlx::query_as(
                    "SELECT p.root_coll, p.parent_coll, p.quote_coll, (SELECT d.did FROM dids d WHERE d.id = p.parent_author), \
                       ref_text(p.root_author, p.root_coll, p.root_rkey, 1::smallint, p.author, p.rkey, 1::smallint), \
                       ref_text(p.parent_author, p.parent_coll, p.parent_rkey, 1::smallint, p.author, p.rkey, 2::smallint), \
                       ref_text(p.quote_author, p.quote_coll, p.quote_rkey, 1::smallint, p.author, p.rkey, 3::smallint), \
                       (SELECT count(*) FROM odd_refs), ARRAY(SELECT kind FROM feed_items), (SELECT count(*) FROM post_search) \
                     FROM posts p",
                )
                .fetch_one(p)
                .await
                .expect("post");
                row
            };
            w.apply(AUTHOR, "3myp5txuf7s2d", &[op(Action::Create, Some((&odd_root, &odd_parent)), Some(&list))], OPTIONS).await.expect("create");
            assert_eq!(
                state().await,
                (Some(0), Some(0), Some(7), Some(SUBJECT.into()), Some(odd_root.clone()), Some(odd_parent.clone()), Some(list.clone()), 2, vec![FEED_REPLY], 1)
            );
            let counted: i64 = sqlx::query_scalar("SELECT count(*) FROM post_counts").fetch_one(p).await.expect("counts");
            assert_eq!(counted, 0, "odd references count toward nothing, nor does a quote of a list");
            w.apply(AUTHOR, "3myp5txuf7s2e", &[op(Action::Update, None, None)], OPTIONS).await.expect("no reply");
            assert_eq!(state().await, (None, None, None, None, None, None, None, 0, vec![FEED_POST], 1));
            w.apply(AUTHOR, "3myp5txuf7s2f", &[op(Action::Update, Some((&odd_root, &parent)), None)], OPTIONS).await.expect("reply again");
            assert_eq!(state().await, (Some(0), Some(1), None, Some(SUBJECT.into()), Some(odd_root.clone()), Some(parent.clone()), None, 1, vec![FEED_REPLY], 1));
            assert_eq!(crate::test_support::interactions::post_counts(p, &parent).await.map(|c| c.2), Some(1));
            w.apply(AUTHOR, "3myp5txuf7s2g", &[op(Action::Delete, None, None)], OPTIONS).await.expect("delete");
            let left: (i64, i64, i64, i64) = sqlx::query_as(
                "SELECT (SELECT count(*) FROM posts), (SELECT count(*) FROM odd_refs), (SELECT count(*) FROM feed_items), (SELECT count(*) FROM post_search)",
            )
            .fetch_one(p)
            .await
            .expect("left");
            assert_eq!(left, (0, 0, 0, 0));
            assert_eq!(crate::test_support::interactions::post_counts(p, &parent).await.map(|c| c.2), Some(0));
            db.drop_db().await;
        }

        /// A post's search row follows S and the restored accounts: one by an author outside both and
        /// the members has none; once the author joins S, its stored posts
        /// get theirs from their records.
        #[tokio::test]
        async fn search_rows_follow_s() {
            let Some(db) = fresh_db("writer_search_follows_s").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            {
                let mut sets = w.scope().write_guard().await;
                sets.scope.remove(AUTHOR);
                Arc::make_mut(&mut sets.restored).insert(AUTHOR.into(), "sky".into());
            }
            let r = w.apply(AUTHOR, &rev(1), &[post_op(Action::Create, "rust lang")], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written], "a restored author's post is stored");
            let searched = || async { sqlx::query_scalar::<_, i64>("SELECT count(*) FROM post_search").fetch_one(p).await.expect("count") };
            assert_eq!(searched().await, 1, "restored: searched though out of S");
            // Neither in S nor restored: no rows are written back.
            Arc::make_mut(&mut w.scope().write_guard().await.restored).remove(AUTHOR);
            sqlx::query("DELETE FROM post_search").execute(p).await.expect("clear");
            assert_eq!(crate::firehose::post_search::fill_author(&w, AUTHOR).await.expect("fill"), 0, "not while out of both");
            assert_eq!(searched().await, 0);
            w.scope().write_guard().await.scope.insert(AUTHOR.into());
            assert_eq!(crate::firehose::post_search::fill_author(&w, AUTHOR).await.expect("fill"), 1);
            let row: (String, bool) = sqlx::query_as("SELECT text, search_tsv @@ to_tsquery('simple', 'rust') FROM post_search").fetch_one(p).await.expect("row");
            assert_eq!(row, ("rust lang".to_string(), true));
            assert_eq!(crate::firehose::post_search::fill_author(&w, AUTHOR).await.expect("again"), 0, "nothing twice");
            db.drop_db().await;
        }

        /// design-v3 §3.1, §3.2: the columns the v3 migrations added.
        #[tokio::test]
        async fn new_columns_are_extracted_on_write() {
            let Some(db) = fresh_db("writer_new_columns").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let raw = |collection: &str, rkey: &str, cid: &str, record: Value| RawOp {
                action: Action::Create,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: Some(cid.into()),
                record: Some(record),
            };
            let via = json!({"uri": "at://did:plc:pack/app.bsky.graph.starterpack/1", "cid": "bafyvia"});
            let ops = [
                raw(
                    "app.bsky.feed.post",
                    RKEY,
                    "bafypost",
                    json!({
                        "text": "Hello Rust world", "langs": ["en-US"], "tags": ["Cats"],
                        "facets": [{"features": [
                            {"$type": "app.bsky.richtext.facet#tag", "tag": "rust"},
                            {"$type": "app.bsky.richtext.facet#link", "uri": "https://News.Example.com/a#x"},
                        ]}],
                        "embed": {"$type": "app.bsky.embed.video", "video": {}},
                    }),
                ),
                raw("app.bsky.feed.like", "3kl", "bafylike", json!({"subject": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"}, "via": via})),
                raw("app.bsky.graph.follow", "3kf", "bafyfollow", json!({"subject": SUBJECT, "via": via})),
                raw("app.bsky.graph.block", "3kb", "bafyblock", json!({"subject": SUBJECT})),
                raw(
                    "app.bsky.actor.profile",
                    "self",
                    "bafyprofile",
                    json!({"displayName": "A", "pronouns": "it/its", "website": "https://a.example",
                           "joinedViaStarterPack": via, "createdAt": "2026-01-01T00:00:00Z"}),
                ),
            ];
            let report = w.apply(AUTHOR, &rev(1), &ops, OPTIONS).await.expect("apply");
            assert!(report.failed.is_empty(), "{:?}", report.failed);

            type PostRow = (Vec<String>, Vec<String>, Vec<String>, Vec<String>, i16, bool);
            let post: PostRow = sqlx::query_as(
                "SELECT s.tags, s.link_domains, s.link_urls, s.lang_prefixes, p.embed_kind, \
                        s.search_tsv @@ websearch_to_tsquery('simple', 'rust world') \
                 FROM posts p JOIN post_search s ON s.author = p.author AND s.rkey = p.rkey",
            )
            .fetch_one(p)
            .await
            .expect("post");
            assert_eq!(post.0, ["cats", "rust"]);
            assert_eq!(post.1, ["example.com", "news.example.com"]);
            assert_eq!(post.2, ["https://news.example.com/a"]);
            assert_eq!(post.3, ["en", "en-us"]);
            assert_eq!((post.4, post.5), (crate::db::posts::EMBED_VIDEO, true));
            // The tag trigger saw the tags the writer stored.
            let tagged: i64 = sqlx::query_scalar("SELECT count(*) FROM tag_activity_hourly WHERE posts = 1")
                .fetch_one(p)
                .await
                .expect("tags");
            assert_eq!(tagged, 2);

            let like_via: (Option<String>, Option<Vec<u8>>) =
                sqlx::query_as("SELECT at_uri(via_author, via_coll, via_rkey), via_cid FROM likes").fetch_one(p).await.expect("like");
            assert_eq!(like_via.0.as_deref(), Some("at://did:plc:pack/app.bsky.graph.starterpack/1"));
            assert_eq!(like_via.1.as_deref().map(crate::db::ids::cid_from_db).as_deref(), Some("bafyvia"));
            let follow_via: (Option<String>, i16, Option<Vec<u8>>) =
                sqlx::query_as("SELECT at_uri(via_author, via_coll, via_rkey), via_coll, via_cid FROM follows").fetch_one(p).await.expect("follow");
            assert_eq!(follow_via.0.as_deref(), Some("at://did:plc:pack/app.bsky.graph.starterpack/1"));
            assert_eq!(follow_via.1, 11, "a whole reference to a starter pack");
            assert_eq!(follow_via.2.as_deref().map(crate::db::ids::cid_from_db).as_deref(), Some("bafyvia"));
            // A scoped non-member's block of a non-member is not stored
            // (member-blocks-only design §2).
            let blocks: i64 = sqlx::query_scalar("SELECT count(*) FROM blocks").fetch_one(p).await.expect("block");
            assert_eq!(blocks, 0);

            type ProfileRow = (Option<Vec<u8>>, Option<String>, Option<String>, Option<String>, Option<String>, bool);
            let profile_sql = "SELECT profile_cid, pronouns, website, joined_via_starter_pack_uri, display_name, \
                               profile_created_at = '2026-01-01T00:00:00Z' FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)";
            let cid = |c: &Option<Vec<u8>>| c.as_deref().map(crate::db::ids::cid_from_db);
            let profile: ProfileRow = sqlx::query_as(profile_sql).bind(AUTHOR).fetch_one(p).await.expect("profile");
            assert_eq!(cid(&profile.0).as_deref(), Some("bafyprofile"));
            assert_eq!((profile.1.as_deref(), profile.2.as_deref()), (Some("it/its"), Some("https://a.example")));
            assert_eq!(profile.3.as_deref(), Some("at://did:plc:pack/app.bsky.graph.starterpack/1"));
            assert!(profile.5);

            // A row written before `profile_cid` existed gets it from a
            // re-sync at the same rev, and nothing else of the row changes.
            sqlx::query("UPDATE actors SET profile_cid = NULL WHERE id = (SELECT id FROM dids WHERE did = $1)").bind(AUTHOR).execute(p).await.expect("clear");
            let resync = [raw("app.bsky.actor.profile", "self", "bafyprofile", json!({"displayName": "Changed"}))];
            w.apply(AUTHOR, &rev(1), &resync, OPTIONS).await.expect("apply");
            let profile: ProfileRow = sqlx::query_as(profile_sql).bind(AUTHOR).fetch_one(p).await.expect("profile");
            assert_eq!((cid(&profile.0).as_deref(), profile.4.as_deref(), profile.1.as_deref()), (Some("bafyprofile"), Some("A"), Some("it/its")));
            // With the CID present, an equal rev changes nothing.
            let again = [raw("app.bsky.actor.profile", "self", "bafyother", json!({"displayName": "Changed"}))];
            w.apply(AUTHOR, &rev(1), &again, OPTIONS).await.expect("apply");
            let profile: ProfileRow = sqlx::query_as(profile_sql).bind(AUTHOR).fetch_one(p).await.expect("profile");
            assert_eq!((cid(&profile.0).as_deref(), profile.4.as_deref()), (Some("bafyprofile"), Some("A")));
            db.drop_db().await;
        }

        /// design-v3 §3.2: the twelve collections v3 indexes are written,
        /// updated by rev and deleted like every other record.
        #[tokio::test]
        async fn v3_collections_are_written_updated_and_deleted() {
            let Some(db) = fresh_db("writer_v3_collections").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            let raw = |action: Action, collection: &str, rkey: &str, record: Value| RawOp {
                action,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: (action != Action::Delete).then(|| format!("bafy{rkey}")),
                record: (action != Action::Delete).then_some(record),
            };
            let create = |collection: &str, rkey: &str, record: Value| raw(Action::Create, collection, rkey, record);
            let list = format!("at://{AUTHOR}/app.bsky.graph.list/3klist");
            let foreign = format!("at://{SUBJECT}/app.bsky.graph.list/3klist");
            let post = format!("at://{AUTHOR}/app.bsky.feed.post/3kpost");
            let ops = [
                create("app.bsky.graph.list", "3klist", json!({"name": "Mods", "purpose": "app.bsky.graph.defs#modlist"})),
                create("app.bsky.graph.listitem", "3kitem", json!({"list": list, "subject": SUBJECT})),
                // Names a list in another repo: not indexed.
                create("app.bsky.graph.listitem", "3kforeign", json!({"list": foreign, "subject": SUBJECT})),
                create("app.bsky.graph.listblock", "3kblock", json!({"subject": foreign})),
                create("app.bsky.graph.referencelistoptout", "3kopt", json!({"subject": foreign})),
                create("app.bsky.graph.starterpack", "3kpack", json!({"name": "Starter", "list": list, "description": "new here"})),
                create("app.bsky.labeler.service", "self", json!({"policies": {"labelValues": ["spam"]}})),
                create("app.bsky.notification.declaration", "self", json!({"allowSubscriptions": "followers"})),
                create("app.bsky.actor.status", "self", json!({"status": "app.bsky.actor.status#live"})),
                // Only rkey `self` is indexed for a self record.
                create("app.bsky.actor.status", "3kother", json!({"status": "x"})),
                create("app.bsky.feed.threadgate", "3kpost", json!({"post": post, "allow": []})),
                create("app.bsky.feed.postgate", "3kpost", json!({"post": post, "detachedEmbeddingUris": ["at://x/y/z"]})),
                create(
                    "app.nearhorizon.poll.post",
                    "3kpoll",
                    json!({"text": "which?", "visibility": "public", "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}]}),
                ),
                // A list with no purpose is a broken record.
                create("app.bsky.graph.list", "3kbroken", json!({"name": "x"})),
            ];
            let report = w.apply(AUTHOR, &rev(1), &ops, OPTIONS).await.expect("apply");
            let skipped: Vec<usize> = report.outcomes.iter().enumerate().filter(|(_, o)| **o == OpOutcome::Skipped("unindexed")).map(|(i, _)| i).collect();
            assert_eq!(skipped, [2, 9]);
            assert_eq!(report.failed.iter().map(|f| f.index).collect::<Vec<_>>(), [13]);
            assert_eq!(report.outcomes.iter().filter(|o| **o == OpOutcome::Written).count(), 10);
            // A non-member's list block is not stored (member-blocks-only
            // design §5).
            assert_eq!(report.outcomes[3], OpOutcome::Rejected("no_member_side"));

            let count = |table: &'static str| async move {
                let n: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}")).fetch_one(p).await.expect(table);
                n
            };
            for (table, rows) in [
                ("lists", 1),
                ("list_items", 1),
                ("list_blocks", 0),
                ("list_optouts", 1),
                ("starter_packs", 1),
                ("labeler_services", 1),
                ("actor_self_records", 2),
                ("threadgates", 1),
                ("postgates", 1),
                ("nearhorizon_poll_posts", 1),
            ] {
                assert_eq!(count(table).await, rows, "{table}");
            }
            let gate: (Option<String>, i16) = sqlx::query_as("SELECT at_uri(post_author, post_coll, post_rkey), post_coll FROM threadgates")
                .fetch_one(p)
                .await
                .expect("gate");
            assert_eq!(gate, (Some(post.clone()), COLL_POST));
            let gate_uri = format!("at://{AUTHOR}/app.bsky.feed.threadgate/3kpost");
            let record = crate::test_support::records::record(p, "threadgates", &gate_uri).await.expect("gate record");
            assert_eq!((&record["allow"], record.get("hiddenReplies")), (&json!([]), None));
            let pack: (String, bool) = sqlx::query_as(
                "SELECT d.did, s.search_tsv @@ to_tsquery('simple', 'starter') FROM starter_packs s JOIN dids d ON d.id = s.author",
            )
            .fetch_one(p)
            .await
            .expect("pack");
            assert_eq!(pack, (AUTHOR.to_string(), true));
            // Self records keep the fields queries read; an odd reference
            // keeps its text.
            let declaration: Option<String> = sqlx::query_scalar("SELECT allow_subscriptions FROM actor_self_records WHERE coll = 13")
                .fetch_one(p)
                .await
                .expect("declaration");
            assert_eq!(declaration.as_deref(), Some("followers"));
            let odd = [create("app.bsky.feed.postgate", "3kodd", json!({"post": "at://not-a-did/app.bsky.feed.post/3kodd"}))];
            assert_eq!(w.apply(AUTHOR, &rev(1), &odd, OPTIONS).await.expect("apply").outcomes, [OpOutcome::Written]);
            let odd_texts: Vec<(i16, i16, String)> = sqlx::query_as("SELECT tbl, slot, raw FROM odd_refs").fetch_all(p).await.expect("odd");
            assert_eq!(odd_texts, [(17, 4, "at://not-a-did/app.bsky.feed.post/3kodd".to_string())]);

            // An older or equal rev changes nothing; a newer one replaces.
            let rename = |name: &str| [raw(Action::Update, "app.bsky.graph.list", "3klist", json!({"name": name, "purpose": "app.bsky.graph.defs#curatelist"}))];
            let r = w.apply(AUTHOR, &rev(1), &rename("Stale"), OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            let r = w.apply(AUTHOR, &rev(2), &rename("Renamed"), OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            let purpose: String = sqlx::query_scalar("SELECT purpose FROM lists").fetch_one(p).await.expect("list");
            let record = crate::test_support::records::record(p, "lists", &list).await.expect("list record");
            assert_eq!((record["name"].as_str(), purpose.as_str()), (Some("Renamed"), "app.bsky.graph.defs#curatelist"));

            // Deletes remove the row and leave a tombstone that stops an
            // older write from bringing it back.
            let deletes = [
                raw(Action::Delete, "app.bsky.graph.listitem", "3kitem", Value::Null),
                raw(Action::Delete, "app.bsky.actor.status", "self", Value::Null),
                raw(Action::Delete, "app.bsky.feed.threadgate", "3kpost", Value::Null),
            ];
            let r = w.apply(AUTHOR, &rev(3), &deletes, OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written, OpOutcome::Written, OpOutcome::Written]);
            assert_eq!((count("list_items").await, count("actor_self_records").await, count("threadgates").await), (0, 1, 0));
            let back = [create("app.bsky.graph.listitem", "3kitem", json!({"list": list, "subject": SUBJECT}))];
            let r = w.apply(AUTHOR, &rev(2), &back, OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count("list_items").await, 0);

            // Deleting a post deletes its canonical gates with it.
            let gated = [
                create("app.bsky.feed.post", "3kgated", json!({"text": "gated"})),
                create("app.bsky.feed.threadgate", "3kgated", json!({"post": format!("at://{AUTHOR}/app.bsky.feed.post/3kgated")})),
                create("app.bsky.feed.postgate", "3kgated", json!({"post": format!("at://{AUTHOR}/app.bsky.feed.post/3kgated")})),
            ];
            w.apply(AUTHOR, &rev(4), &gated, OPTIONS).await.expect("apply");
            assert_eq!((count("threadgates").await, count("postgates").await), (1, 3));
            let gone = [raw(Action::Delete, "app.bsky.feed.post", "3kgated", Value::Null)];
            w.apply(AUTHOR, &rev(5), &gone, OPTIONS).await.expect("apply");
            assert_eq!((count("threadgates").await, count("postgates").await), (0, 2), "the other posts' postgates stay");
            // Deleting the odd postgate takes its text with it.
            let gone = [raw(Action::Delete, "app.bsky.feed.postgate", "3kodd", Value::Null)];
            w.apply(AUTHOR, &rev(6), &gone, OPTIONS).await.expect("apply");
            assert_eq!((count("postgates").await, count("odd_refs").await), (1, 0));

            // An author outside the scope is not admitted for these.
            let stranger = [create("app.bsky.graph.list", "3klist", json!({"name": "Theirs", "purpose": "app.bsky.graph.defs#modlist"}))];
            let r = w.apply(SUBJECT, &rev(1), &stranger, OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("not_in_scope")]);
            db.drop_db().await;
        }

        /// T-P3 (plural-pronouns design §2.2, §2.3, §2.6): a stranger's
        /// plural records are written, updated and deleted under the off
        /// rule; a delete tombstones even with no row; an oversize record
        /// is stored with `record` NULL; nothing else of the author is.
        #[tokio::test]
        async fn t_p3_plural_records_of_anyone() {
            let Some(db) = fresh_db("t_p3_plural_records").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, false);
            set_public(&w, PublicMode::Off, None).await;
            let raw = |action: Action, collection: &str, rkey: &str, record: Option<Value>| RawOp {
                action,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: record.as_ref().map(|r| format!("bafy{}", r["n"])),
                record,
            };
            let member = "app.nearhorizon.plural.member";
            let ops = [
                raw(Action::Create, "app.nearhorizon.actor.pronouns", "self", Some(json!({"n": 1, "sets": [{"forms": ["she", "her"]}], "createdAt": "2026-10-24T00:00:00Z"}))),
                raw(Action::Create, member, "3kwren", Some(json!({"n": 2, "displayName": "Wren", "x-unknown": true}))),
                raw(Action::Create, "app.nearhorizon.plural.system", "3knotself", Some(json!({"n": 3}))),
                raw(Action::Create, member, "3kbig", Some(json!({"n": 4, "displayName": "x".repeat(70 * 1024)}))),
                raw(Action::Create, "app.bsky.feed.post", "3kpost", Some(json!({"n": 5, "text": "hi", "createdAt": "2026-10-24T00:00:00Z"}))),
            ];
            let r = w.apply(SUBJECT, &rev(1), &ops, OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes[0], OpOutcome::Written);
            assert_eq!(r.outcomes[1], OpOutcome::Written);
            assert_eq!(r.outcomes[2], OpOutcome::Skipped("unindexed"), "self-keyed collections at `self` only");
            assert_eq!(r.outcomes[3], OpOutcome::Written);
            assert_eq!(r.outcomes[4], OpOutcome::Rejected("public_off"), "nothing else of the author");
            let row = |rkey: &'static str| async move {
                let r: Option<(String, Option<Value>, String)> = sqlx::query_as("SELECT collection, record, rev FROM plural_records WHERE uri = $1")
                    .bind(format!("at://{SUBJECT}/{member}/{rkey}"))
                    .fetch_optional(p)
                    .await
                    .expect("row");
                r
            };
            let wren = row("3kwren").await.expect("wren");
            assert_eq!((wren.0.as_str(), wren.1.as_ref().map(|v| v["x-unknown"].clone())), (member, Some(json!(true))));
            assert_eq!(row("3kbig").await.expect("big").1, None, "oversize stores NULL");
            // An update at a higher rev wins; a lower one does not.
            let renamed = [raw(Action::Update, member, "3kwren", Some(json!({"n": 6, "displayName": "Robin"})))];
            w.apply(SUBJECT, &rev(3), &renamed, OPTIONS).await.expect("update");
            let older = [raw(Action::Update, member, "3kwren", Some(json!({"n": 7, "displayName": "Old"})))];
            w.apply(SUBJECT, &rev(2), &older, OPTIONS).await.expect("older");
            assert_eq!(row("3kwren").await.expect("wren").1.expect("value")["displayName"], "Robin");
            // Deletes: the row goes and a tombstone stays, with or without a row.
            let deletes = [raw(Action::Delete, member, "3kwren", None), raw(Action::Delete, member, "3knever", None)];
            w.apply(SUBJECT, &rev(4), &deletes, OPTIONS).await.expect("delete");
            assert!(row("3kwren").await.is_none());
            let tombstones: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM record_tombstones WHERE author = (SELECT id FROM dids WHERE did = $1) \
                   AND coll = (SELECT id FROM collections WHERE nsid = $2)",
            )
            .bind(SUBJECT)
            .bind(member)
            .fetch_one(p)
                .await
                .expect("tombstones");
            assert_eq!(tombstones, 2);
            let actors: i64 = sqlx::query_scalar("SELECT count(*) FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1").bind(SUBJECT).fetch_one(p).await.expect("actors");
            assert_eq!(actors, 0, "no actors row for the author");
            db.drop_db().await;
        }

        #[tokio::test]
        async fn lww_under_concurrent_writes() {
            let Some(db) = fresh_db("lww_under_concurrent_writes").await else {
                return;
            };
            let w = writer(&db.pool, false);
            // 30 updates of one URI at distinct revs, applied concurrently in a
            // scrambled order: the highest rev wins regardless of arrival.
            let mut order: Vec<usize> = (1..=30).collect();
            order.reverse();
            order.swap(3, 17);
            let tasks: Vec<_> = order
                .into_iter()
                .map(|n| {
                    let w = w.clone();
                    tokio::spawn(async move {
                        w.apply(AUTHOR, &rev(n), &[post_op(Action::Update, &format!("v{n}"))], OPTIONS)
                            .await
                            .expect("apply")
                    })
                })
                .collect();
            for t in tasks {
                t.await.expect("join");
            }
            assert_eq!(post_rev(&db.pool).await, Some((rev(30), "v30".into())));

            // A delete below the current rev removes nothing, and writes a
            // tombstone only because the author is in S.
            let r = w.apply(AUTHOR, &rev(10), &[post_op(Action::Delete, "")], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert!(post_rev(&db.pool).await.is_some());

            // Concurrent delete at rev 40 and re-create at rev 35: the delete
            // wins either way (the create is older, or it is tombstoned).
            let (rev_del, rev_create) = (rev(40), rev(35));
            let (del_ops, create_ops) = ([post_op(Action::Delete, "")], [post_op(Action::Create, "late")]);
            let (a, b) = tokio::join!(
                w.apply(AUTHOR, &rev_del, &del_ops, OPTIONS),
                w.apply(AUTHOR, &rev_create, &create_ops, OPTIONS),
            );
            a.expect("delete");
            b.expect("create");
            assert_eq!(post_rev(&db.pool).await, None);
            let tomb = crate::test_support::posts::tombstone_rev(&db.pool, &format!("at://{AUTHOR}/app.bsky.feed.post/{RKEY}")).await;
            assert_eq!(tomb, Some(rev(40)));

            // A newer create after the tombstone is written again.
            w.apply(AUTHOR, &rev(50), &[post_op(Action::Create, "again")], OPTIONS).await.expect("apply");
            assert_eq!(post_rev(&db.pool).await, Some((rev(50), "again".into())));
            db.drop_db().await;
        }

        #[tokio::test]
        async fn growth_takes_the_subject_did_lock_before_insert() {
            let Some(db) = fresh_db("growth_takes_the_subject_did_lock_before_insert").await else {
                return;
            };
            let w = writer(&db.pool, true);
            // Retention's exclusive lock on the subject, held open.
            let mut holder = db.pool.begin().await.expect("begin");
            lock_did_exclusive(&mut holder, SUBJECT).await.expect("lock");

            let follow = RawOp {
                action: Action::Create,
                collection: "app.bsky.graph.follow".into(),
                rkey: RKEY.into(),
                cid: Some("bafyfollow".into()),
                record: Some(json!({"subject": SUBJECT, "createdAt": "2026-09-26T00:00:00Z"})),
            };
            let task = {
                let w = w.clone();
                tokio::spawn(async move { w.apply(AUTHOR, &rev(1), &[follow], OPTIONS).await })
            };
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!task.is_finished(), "writer must wait for the subject's DID lock");
            let in_scope: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM scope_dids WHERE did = $1)")
                .bind(SUBJECT)
                .fetch_one(&mut *holder)
                .await
                .expect("query");
            assert!(!in_scope);
            let follows: i64 = sqlx::query_scalar("SELECT count(*) FROM follows")
                .fetch_one(&mut *holder)
                .await
                .expect("query");
            assert_eq!(follows, 0, "nothing is written before the lock is granted");
            holder.rollback().await.expect("release");

            let report = task.await.expect("join").expect("apply");
            assert_eq!(report.outcomes, [OpOutcome::Written]);
            let reasons: i16 = sqlx::query_scalar("SELECT reasons FROM scope_dids WHERE did = $1")
                .bind(SUBJECT)
                .fetch_one(&db.pool)
                .await
                .expect("scope row");
            assert_eq!(reasons, crate::aggregations::REASON_FOLLOWED);
            let job: String = sqlx::query_scalar("SELECT depth FROM backfill_jobs WHERE did = $1")
                .bind(SUBJECT)
                .fetch_one(&db.pool)
                .await
                .expect("scope job");
            assert_eq!(job, "scope");
            let sets = w.scope().snapshot().await;
            assert!(sets.in_scope(SUBJECT));
            assert_eq!(sets.member_follows.get(AUTHOR), Some(&1));
            // A member's follow notifies nobody here (the subject is not a member).
            let notes: i64 = sqlx::query_scalar("SELECT count(*) FROM notifications")
                .fetch_one(&db.pool)
                .await
                .expect("query");
            assert_eq!(notes, 0);
            db.drop_db().await;
        }

        #[tokio::test]
        async fn feed_items_notifications_and_applied_rev() {
            let Some(db) = fresh_db("feed_items_notifications_and_applied_rev").await else {
                return;
            };
            let w = writer(&db.pool, true);
            let other = "did:plc:cccccccccccccccccccccccc";
            // A non-member in S replies to the member's post.
            {
                let mut s = w.scope().write_guard().await;
                s.scope.insert(other.into());
            }
            let reply = RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.post".into(),
                rkey: RKEY.into(),
                cid: Some("bafyreply".into()),
                record: Some(json!({"text": "hi", "reply": {
                    "root": {"uri": format!("at://{AUTHOR}/app.bsky.feed.post/1"), "cid": "c"},
                    "parent": {"uri": format!("at://{AUTHOR}/app.bsky.feed.post/1"), "cid": "c"}}})),
            };
            let r = w.apply(other, &rev(1), &[reply], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            let kind: i16 = sqlx::query_scalar("SELECT kind FROM feed_items")
                .fetch_one(&db.pool)
                .await
                .expect("feed item");
            assert_eq!(kind, FEED_REPLY);
            let (recipient, reason): (String, String) =
                sqlx::query_as("SELECT recipient_did, reason FROM notifications")
                    .fetch_one(&db.pool)
                    .await
                    .expect("notification");
            assert_eq!((recipient.as_str(), reason.as_str()), (AUTHOR, "reply"));
            // `other` is untracked: no sync_state row.
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_state")
                .fetch_one(&db.pool)
                .await
                .expect("query");
            assert_eq!(rows, 0);

            // The member's own write advances applied_rev.
            w.apply(AUTHOR, &rev(7), &[post_op(Action::Create, "mine")], OPTIONS).await.expect("apply");
            let applied: String = sqlx::query_scalar("SELECT applied_rev FROM sync_state WHERE did = $1")
                .bind(AUTHOR)
                .fetch_one(&db.pool)
                .await
                .expect("sync_state");
            assert_eq!(applied, rev(7));

            // Deleting the reply removes its feed item and notification.
            let del = RawOp {
                action: Action::Delete,
                collection: "app.bsky.feed.post".into(),
                rkey: RKEY.into(),
                cid: None,
                record: None,
            };
            w.apply(other, &rev(2), &[del], OPTIONS).await.expect("apply");
            let left: i64 = sqlx::query_scalar(
                "SELECT (SELECT count(*) FROM notifications) + (SELECT count(*) FROM feed_items WHERE originator = (SELECT id FROM dids WHERE did = $1))",
            )
            .bind(other)
            .fetch_one(&db.pool)
            .await
            .expect("query");
            assert_eq!(left, 0);
            db.drop_db().await;
        }

        /// #725: a post deleted at rev 2 and created again at rev 3 keeps
        /// its feed item and notification when a late copy of the rev-2
        /// delete arrives; a delete at a newer rev still takes them.
        #[tokio::test]
        async fn a_late_delete_leaves_a_newer_posts_feed_item_and_notification() {
            let Some(db) = fresh_db("late_delete_newer_post").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            let other = "did:plc:cccccccccccccccccccccccc";
            {
                let mut s = w.scope().write_guard().await;
                s.scope.insert(other.into());
            }
            let op = |action: Action| RawOp {
                action,
                collection: "app.bsky.feed.post".into(),
                rkey: RKEY.into(),
                cid: (action != Action::Delete).then(|| "bafyreply".into()),
                record: (action != Action::Delete).then(|| {
                    json!({"text": "hi", "reply": {
                        "root": {"uri": format!("at://{AUTHOR}/app.bsky.feed.post/1"), "cid": "c"},
                        "parent": {"uri": format!("at://{AUTHOR}/app.bsky.feed.post/1"), "cid": "c"}}})
                }),
            };
            let state = "SELECT (SELECT count(*) FROM posts) * 100 + (SELECT count(*) FROM feed_items) * 10 \
                         + (SELECT count(*) FROM notifications)";
            w.apply(other, &rev(1), &[op(Action::Create)], OPTIONS).await.expect("create");
            assert_eq!(count(p, state).await, 111, "post, feed item, notification");
            w.apply(other, &rev(2), &[op(Action::Delete)], OPTIONS).await.expect("delete");
            assert_eq!(count(p, state).await, 0, "the delete in order takes all three");
            w.apply(other, &rev(3), &[op(Action::Create)], OPTIONS).await.expect("re-create");
            assert_eq!(count(p, state).await, 111, "the newer post writes them again");
            let r = w.apply(other, &rev(2), &[op(Action::Delete)], OPTIONS).await.expect("late delete");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count(p, state).await, 111, "the late delete leaves the newer post's");
            w.apply(other, &rev(4), &[op(Action::Delete)], OPTIONS).await.expect("newer delete");
            assert_eq!(count(p, state).await, 0, "a newer delete takes them");
            db.drop_db().await;
        }

        async fn set_public(w: &Writer, mode: PublicMode, last_fill_since: Option<DateTime<Utc>>) {
            let mut sets = w.scope().write_guard().await;
            w.scope().set_public(&mut sets, PublicState { mode, generation: 1, last_fill_since, ..PublicState::default() });
        }

        async fn count(pool: &PgPool, sql: &str) -> i64 {
            sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
        }

        /// T-F1 (admin-ui-live-feed design §11): with the tap installed and
        /// no stream open, 10 000 ops from the firehose and backfill with
        /// mixed outcomes build no firehose line (indexed ones fill the
        /// "Indexed here" backlog) and send nothing, and the counters
        /// equal the outcomes; a writer without a tap returns the same
        /// reports and writes the same rows.
        #[tokio::test]
        async fn t_f1_the_tap_costs_nothing_unwatched() {
            use crate::firehose::feed::{FeedTap, Outcome, Source};
            let Some(tapped_db) = fresh_db("writer_t_f1_tap").await else {
                return;
            };
            let Some(plain_db) = fresh_db("writer_t_f1_plain").await else {
                return;
            };
            let tap = FeedTap::new(true);
            let tapped = writer(&tapped_db.pool, true).with_feed(tap.clone());
            let plain = writer(&plain_db.pool, true);
            let quiet = ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, ..OPTIONS };
            let mut expected: std::collections::HashMap<Outcome, u64> = std::collections::HashMap::new();
            let mut by_source = [0u64; 2];
            for i in 0..100 {
                let source = if i % 2 == 0 { WriteSource::Firehose } else { WriteSource::Backfill };
                let options = ApplyOptions { source, ..quiet };
                // Half the calls come from a repo in scope, half from one
                // outside it (nothing to write).
                let repo = if i % 4 < 2 { AUTHOR } else { "did:plc:zzzzzzzzzzzzzzzzzzzzzzzz" };
                let ops: Vec<RawOp> = (0..100)
                    .map(|j| {
                        let rkey = format!("3k{i:04}{j:03}aaaa");
                        match j % 4 {
                            0 | 3 => RawOp {
                                action: Action::Create,
                                collection: "app.bsky.feed.post".into(),
                                rkey: rkey.clone(),
                                cid: Some(format!("bafy{rkey}")),
                                record: Some(json!({"text": format!("post {rkey}"), "createdAt": "2026-10-19T00:00:00Z"})),
                            },
                            1 => op(Action::Create, "app.bsky.feed.generator", &rkey, Some(json!({}))),
                            _ => op(Action::Create, "app.bsky.feed.like", &rkey, Some(json!({"subject": 1}))),
                        }
                    })
                    .collect();
                let with = tapped.apply(repo, &rev(i % 100), &ops, options).await.expect("tapped");
                let without = plain.apply(repo, &rev(i % 100), &ops, options).await.expect("plain");
                assert_eq!(with, without, "the same report with and without a tap");
                for outcome in &with.outcomes {
                    let o = match outcome {
                        OpOutcome::Written => Outcome::Written,
                        OpOutcome::Unchanged => Outcome::Unchanged,
                        OpOutcome::GrowOnly => Outcome::ReferenceOnly,
                        OpOutcome::Rejected(r) | OpOutcome::Skipped(r) => Outcome::from_reason(r),
                        OpOutcome::Failed(_) => Outcome::Failed,
                    };
                    *expected.entry(o).or_default() += 1;
                }
                by_source[usize::from(source != WriteSource::Firehose)] += 100;
            }
            let totals = tap.totals();
            // Second pass: with no stream, no firehose line is built; indexed
            // ops make lines for the "Indexed here" backlog alone.
            assert_eq!(tap.arriving_built(), 0, "no firehose line without a stream");
            assert_eq!(tap.receivers(), 0, "no receiver, so nothing was ever sent");
            let backlog = tap.backlog(chrono::Utc::now());
            assert!(backlog.arriving.is_empty());
            assert!(!backlog.indexed.is_empty() && backlog.indexed.len() <= crate::firehose::feed::BACKLOG_LINES);
            assert!(backlog.indexed.iter().all(|l| l.outcome.indexed() && l.lanes.indexed && !l.lanes.arriving), "only indexed ops");
            assert_eq!(tap.lines_built(), backlog.last);
            assert!(expected.len() >= 4, "mixed outcomes: {expected:?}");
            for o in Outcome::ALL {
                assert_eq!(totals.outcome(o), expected.get(&o).copied().unwrap_or(0), "{o:?}");
            }
            let totals = &totals;
            let source_total = |s: Source| -> u64 {
                crate::firehose::feed::Kind::ALL.iter().flat_map(|k| Outcome::ALL.iter().map(move |o| totals.get(s, *k, *o))).sum()
            };
            assert_eq!([source_total(Source::Network), source_total(Source::Backfill)], by_source);
            let rows = |p: PgPool| async move {
                sqlx::query_as::<_, (String, Vec<u8>, String)>(
                    "SELECT at_uri(p.author, 1::smallint, p.rkey), p.cid, s.text FROM posts p \
                     JOIN post_search s ON s.author = p.author AND s.rkey = p.rkey ORDER BY 1",
                )
                .fetch_all(&p)
                .await
                .expect("posts")
            };
            let written = rows(tapped_db.pool.clone()).await;
            assert_eq!(written.len(), 50 * 50);
            assert_eq!(written, rows(plain_db.pool.clone()).await, "the same rows");
            tapped_db.drop_db().await;
            plain_db.drop_db().await;
        }

        /// T-3, T-17 (public-indexing design §4.1): under the off rule a
        /// member's reply writes its reference and grows scope under the
        /// subject's shared DID lock, and writes no post.
        #[tokio::test]
        async fn a_members_post_under_the_off_rule_is_grow_only() {
            let Some(db) = fresh_db("writer_grow_only").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            set_public(&w, PublicMode::Off, None).await;
            // Growth takes only replies inside the reply window, so the date
            // is the run's own.
            let created_at = Utc::now().to_rfc3339();
            let reply = |rkey: &str| RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.post".into(),
                rkey: rkey.into(),
                cid: Some(format!("bafy{rkey}")),
                record: Some(json!({"text": "hi", "createdAt": created_at, "reply": {
                    "root": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"},
                    "parent": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"}}})),
            };
            // Retention's exclusive lock on the subject, held open: the
            // writer waits for it.
            let mut holder = p.begin().await.expect("begin");
            lock_did_exclusive(&mut holder, SUBJECT).await.expect("lock");
            let task = {
                let w = w.clone();
                let op = reply(RKEY);
                tokio::spawn(async move { w.apply(AUTHOR, &rev(2), &[op], OPTIONS).await })
            };
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!task.is_finished(), "a grow-only write waits for the subject's DID lock");
            holder.rollback().await.expect("release");
            let report = task.await.expect("join").expect("apply");
            assert_eq!(report.outcomes, [OpOutcome::GrowOnly]);

            assert_eq!(count(p, "SELECT count(*) FROM posts").await, 0);
            let r: (String, String, Option<String>, Option<String>, Option<String>) = sqlx::query_as(
                "SELECT (SELECT d.did FROM dids d WHERE d.id = r.author), bigint_to_rev(r.rev), \
                   (SELECT d.did FROM dids d WHERE d.id = r.parent), (SELECT d.did FROM dids d WHERE d.id = r.root), \
                   (SELECT d.did FROM dids d WHERE d.id = r.quote) FROM member_post_refs r",
            )
            .fetch_one(p)
            .await
            .expect("ref");
            assert_eq!(r, (AUTHOR.to_string(), rev(2), Some(SUBJECT.to_string()), Some(SUBJECT.to_string()), None));
            let reasons: i16 = sqlx::query_scalar("SELECT reasons FROM scope_dids WHERE did = $1").bind(SUBJECT).fetch_one(p).await.expect("scope");
            assert_eq!(reasons, crate::aggregations::REASON_INTERACTED);
            assert_eq!(count(p, "SELECT count(*) FROM backfill_jobs WHERE depth = 'scope'").await, 1);
            assert!(w.scope().snapshot().await.in_scope(SUBJECT));
            assert_eq!(count(p, "SELECT (SELECT count(*) FROM notifications) + (SELECT count(*) FROM feed_items)").await, 0);

            // An equal rev runs growth again, as a no-op.
            let r = w.apply(AUTHOR, &rev(2), &[reply(RKEY)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::GrowOnly]);
            assert_eq!(count(p, "SELECT count(*) FROM member_post_refs").await, 1);
            // A tombstoned URI writes no reference.
            crate::test_support::posts::tombstone(p, &format!("at://{AUTHOR}/app.bsky.feed.post/3kgone"), &rev(9)).await;
            let r = w.apply(AUTHOR, &rev(3), &[reply("3kgone")], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count(p, "SELECT count(*) FROM member_post_refs").await, 1);
            // A stranger's post is not stored at all.
            let r = w.apply(SUBJECT, &rev(1), &[reply("3kstranger")], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("public_off")]);
            // `requestRecord` sees the same grow-only write (T-18).
            let request = ApplyOptions { live: false, subscription_rules: false, source: WriteSource::IndexRequest, ..OPTIONS };
            let r = w.apply(AUTHOR, &rev(4), &[reply("3krequested")], request).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::GrowOnly]);
            assert_eq!(count(p, "SELECT count(*) FROM posts").await, 0);

            // A delete with an older rev leaves the reference; a newer one
            // deletes it (T-17).
            let delete = RawOp { action: Action::Delete, collection: "app.bsky.feed.post".into(), rkey: RKEY.into(), cid: None, record: None };
            w.apply(AUTHOR, &rev(1), std::slice::from_ref(&delete), OPTIONS).await.expect("apply");
            let stored = crate::test_support::records::key_is("member_post_refs", "", &format!("at://{AUTHOR}/app.bsky.feed.post/{RKEY}"));
            assert_eq!(count(p, &format!("SELECT count(*) FROM member_post_refs WHERE {stored}")).await, 1);
            w.apply(AUTHOR, &rev(5), &[delete], OPTIONS).await.expect("apply");
            assert_eq!(count(p, &format!("SELECT count(*) FROM member_post_refs WHERE {stored}")).await, 0);
            db.drop_db().await;
        }

        /// public-indexing design §4.1: in On a member's post writes its row
        /// and its reference; a non-member's writes no reference.
        #[tokio::test]
        async fn a_members_post_has_a_reference_in_every_mode() {
            let Some(db) = fresh_db("writer_post_refs_on").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            w.apply(AUTHOR, &rev(1), &[post_op(Action::Create, "mine")], OPTIONS).await.expect("apply");
            assert_eq!(count(p, "SELECT count(*) FROM posts").await, 1);
            assert_eq!(count(p, "SELECT count(*) FROM member_post_refs").await, 1);
            // A not-newer write still keeps the reference current with its
            // own rev check, which an older rev does not pass.
            w.apply(AUTHOR, &rev(0), &[post_op(Action::Update, "older")], OPTIONS).await.expect("apply");
            let r: String = sqlx::query_scalar("SELECT bigint_to_rev(rev) FROM member_post_refs").fetch_one(p).await.expect("ref");
            assert_eq!(r, rev(1));
            // The same author, in S but no member.
            let other = writer(p, false);
            let theirs = RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.post".into(),
                rkey: "3ktheirs".into(),
                cid: Some("bafytheirs".into()),
                record: Some(json!({"text": "theirs"})),
            };
            let r = other.apply(AUTHOR, &rev(2), &[theirs], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            assert_eq!(count(p, "SELECT count(*) FROM posts").await, 2);
            assert_eq!(count(p, "SELECT count(*) FROM member_post_refs").await, 1);
            db.drop_db().await;
        }

        /// T-4 (public-indexing design §5, §8.3): what notifies, by mode,
        /// source and `createdAt` against the last fill.
        #[tokio::test]
        async fn side_effects_follow_the_mode_and_the_last_fill() {
            let Some(db) = fresh_db("writer_side_effects_by_mode").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            let liker = "did:plc:cccccccccccccccccccccccc";
            w.scope().write_guard().await.scope.insert(liker.into());
            let firehose = OPTIONS;
            let backfill = ApplyOptions { live: false, source: WriteSource::Backfill, ..OPTIONS };
            let request = ApplyOptions { live: false, subscription_rules: false, source: WriteSource::IndexRequest, ..OPTIONS };
            let fill = Utc::now() - chrono::Duration::hours(1);
            let day_before = (fill - chrono::Duration::days(1)).to_rfc3339();
            let minute_after = (fill + chrono::Duration::minutes(1)).to_rfc3339();
            let like = |rkey: &str, created: Option<&str>| {
                let mut record = json!({"subject": {"uri": format!("at://{AUTHOR}/app.bsky.feed.post/1"), "cid": "c"}});
                if let Some(at) = created {
                    record["createdAt"] = json!(at);
                }
                RawOp { action: Action::Create, collection: "app.bsky.feed.like".into(), rkey: rkey.into(), cid: Some(format!("bafy{rkey}")), record: Some(record) }
            };
            let notified = |rkey: &'static str| async move {
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM notifications WHERE record_uri = $1")
                    .bind(format!("at://{liker}/app.bsky.feed.like/{rkey}"))
                    .fetch_one(p)
                    .await
                    .expect("count")
            };

            // Off: a stranger's follow of a member is stored and notifies
            // nobody; a member's repost writes no feed item.
            set_public(&w, PublicMode::Off, None).await;
            let follow = RawOp {
                action: Action::Create,
                collection: "app.bsky.graph.follow".into(),
                rkey: "3kfollow".into(),
                cid: Some("bafyfollow".into()),
                record: Some(json!({"subject": AUTHOR, "createdAt": Utc::now().to_rfc3339()})),
            };
            let r = w.apply(SUBJECT, &rev(1), &[follow], firehose).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            let repost = RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.repost".into(),
                rkey: "3krepost".into(),
                cid: Some("bafyrepost".into()),
                record: Some(json!({"subject": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"}, "createdAt": Utc::now().to_rfc3339()})),
            };
            let r = w.apply(AUTHOR, &rev(1), &[repost], firehose).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            assert_eq!(count(p, "SELECT count(*) FROM follows").await + count(p, "SELECT count(*) FROM reposts").await, 2);
            assert_eq!(count(p, "SELECT (SELECT count(*) FROM notifications) + (SELECT count(*) FROM feed_items)").await, 0);

            // Filling, with last_fill_since = fill.since = T.
            set_public(&w, PublicMode::Filling, Some(fill)).await;
            w.apply(liker, &rev(1), &[like("3kold", Some(&day_before))], backfill).await.expect("apply");
            assert_eq!(notified("3kold").await, 0);
            w.apply(liker, &rev(1), &[like("3knew", Some(&minute_after))], backfill).await.expect("apply");
            assert_eq!(notified("3knew").await, 1);
            // Backfilled first, then the firehose at an equal rev: once.
            w.apply(liker, &rev(1), &[like("3kboth", Some(&minute_after))], backfill).await.expect("apply");
            let r = w.apply(liker, &rev(1), &[like("3kboth", Some(&minute_after))], firehose).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(notified("3kboth").await, 1);
            w.apply(liker, &rev(1), &[like("3klive", Some(&day_before))], firehose).await.expect("apply");
            w.apply(liker, &rev(1), &[like("3kasked", Some(&day_before))], request).await.expect("apply");
            assert_eq!((notified("3klive").await, notified("3kasked").await), (1, 1));

            // On after a fill.
            set_public(&w, PublicMode::On, Some(fill)).await;
            w.apply(liker, &rev(1), &[like("3konold", Some(&day_before))], backfill).await.expect("apply");
            w.apply(liker, &rev(1), &[like("3konnew", Some(&minute_after))], backfill).await.expect("apply");
            w.apply(liker, &rev(1), &[like("3konlive", Some(&day_before))], firehose).await.expect("apply");
            w.apply(liker, &rev(1), &[like("3kondate", None)], backfill).await.expect("apply");
            assert_eq!(
                (notified("3konold").await, notified("3konnew").await, notified("3konlive").await, notified("3kondate").await),
                (0, 1, 1, 1)
            );

            // On, never filled: as today.
            set_public(&w, PublicMode::On, None).await;
            w.apply(liker, &rev(1), &[like("3knever", Some(&day_before))], backfill).await.expect("apply");
            assert_eq!(notified("3knever").await, 1);
            db.drop_db().await;
        }

        #[tokio::test]
        async fn failed_op_of_a_tracked_repo_clears_readiness() {
            let Some(db) = fresh_db("failed_op_of_a_tracked_repo_clears_readiness").await else {
                return;
            };
            sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
                .bind(AUTHOR)
                .execute(&db.pool)
                .await
                .expect("member");
            let w = writer(&db.pool, true);
            let bad = RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.like".into(),
                rkey: RKEY.into(),
                cid: Some("bafy".into()),
                record: Some(json!({"subject": "nope"})),
            };
            let r = w.apply(AUTHOR, &rev(1), &[bad, post_op(Action::Create, "ok")], OPTIONS).await.expect("apply");
            assert_eq!(r.failed.len(), 1);
            assert_eq!(r.outcomes[1], OpOutcome::Written);
            assert!(r.readiness_cleared);
            let ready: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT ready_at FROM members WHERE did = $1")
                .bind(AUTHOR)
                .fetch_one(&db.pool)
                .await
                .expect("member");
            assert_eq!(ready, None);
            let depth: String = sqlx::query_scalar("SELECT depth FROM backfill_jobs WHERE did = $1")
                .bind(AUTHOR)
                .fetch_one(&db.pool)
                .await
                .expect("job");
            assert_eq!(depth, "authz");
            db.drop_db().await;
        }

        // Firehose throughput F1 (§1.6): no transaction for a commit that
        // can write nothing.

        fn raw(action: Action, collection: &str, rkey: &str, record: Option<Value>) -> RawOp {
            RawOp {
                action,
                collection: collection.into(),
                rkey: rkey.into(),
                cid: record.as_ref().map(|_| format!("bafy{rkey}")),
                record,
            }
        }

        fn like_of(uri: &str) -> Value {
            json!({"subject": {"uri": uri, "cid": "c"}, "createdAt": "2026-09-26T00:00:00Z"})
        }

        fn follow_of(did: &str) -> Value {
            json!({"subject": did, "createdAt": "2026-09-26T00:00:00Z"})
        }

        /// Every `firehose_ops_skipped_total` series, as rendered.
        fn skipped_series(handle: &metrics_exporter_prometheus::PrometheusHandle) -> Vec<String> {
            let mut lines: Vec<String> = handle
                .render()
                .lines()
                .filter(|l| l.starts_with("firehose_ops_skipped_total{"))
                .map(str::to_string)
                .collect();
            lines.sort();
            lines
        }

        /// T-F1-a: the pool's only connection is held, so any `begin()`
        /// would wait; the call returns at once with the transaction path's
        /// report and counters.
        #[tokio::test]
        async fn nothing_to_write_opens_no_transaction() {
            let Some(db) = fresh_db("f1_nothing_to_write_opens_no_transaction").await else {
                return;
            };
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = metrics::set_default_local_recorder(&recorder);
            let one = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect_with((*db.pool.connect_options()).clone())
                .await
                .expect("pool");
            let held = one.acquire().await.expect("hold the only connection");
            let w = Writer::new(one.clone(), ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
            set_public(&w, PublicMode::Off, None).await;
            let stranger = "did:plc:f1aaaaaaaaaaaaaaaaaaaaaa";
            let ops = [
                raw(Action::Create, "app.bsky.feed.post", "3kpost", Some(json!({"text": "t", "createdAt": "2026-09-26T00:00:00Z"}))),
                raw(Action::Create, "app.bsky.feed.like", "3klike", Some(like_of(&format!("at://{SUBJECT}/app.bsky.feed.post/1")))),
                raw(Action::Create, "app.bsky.graph.follow", "3kfollow", Some(follow_of(SUBJECT))),
                raw(Action::Create, "app.bsky.feed.generator", "3kgen", Some(json!({}))),
            ];
            let report = tokio::time::timeout(Duration::from_secs(1), w.apply(stranger, &rev(1), &ops, OPTIONS))
                .await
                .expect("returns without a connection")
                .expect("apply");
            assert!(!report.transaction);
            assert_eq!(
                report.outcomes,
                [
                    OpOutcome::Rejected("public_off"),
                    OpOutcome::Rejected("public_off"),
                    OpOutcome::Rejected("public_off"),
                    OpOutcome::Skipped("unindexed")
                ]
            );
            let text = handle.render();
            assert_eq!(crate::test_support::series(&text, METRIC_SKIPPED, &["reason=\"public_off\""]), Some(3.0));
            assert_eq!(crate::test_support::series(&text, METRIC_SKIPPED, &["reason=\"unindexed\""]), Some(1.0));
            drop(held);
            one.close().await;
            db.drop_db().await;
        }

        /// One case of the equivalence table.
        struct Case {
            name: &'static str,
            repo: &'static str,
            members: &'static [&'static str],
            owners: &'static [&'static str],
            scope: &'static [&'static str],
            off: bool,
            /// The repo owns a list a member subscribes to (rule 4).
            subscribed: bool,
            ops: Vec<RawOp>,
            transaction: bool,
        }

        const COUNTED: [&str; 12] = [
            "SELECT count(*) FROM posts",
            "SELECT count(*) FROM likes",
            "SELECT count(*) FROM follows",
            "SELECT count(*) FROM record_tombstones",
            "SELECT count(*) FROM member_post_refs",
            "SELECT count(*) FROM notifications",
            "SELECT count(*) FROM feed_items",
            "SELECT count(*) FROM scope_dids",
            "SELECT count(*) FROM sync_state",
            "SELECT count(*) FROM backfill_jobs",
            "SELECT count(*) FROM subscribed_list_items",
            "SELECT count(*) FROM members WHERE ready_at IS NULL",
        ];

        /// Run a case on a fresh database, normally or under
        /// `WRITER_FORCE_TX` for its repo: the report, the skip series and
        /// the row counts.
        async fn run_case(case: &Case, force: bool) -> Option<(ApplyReport, Vec<String>, Vec<i64>)> {
            use crate::subscriptions::list_phase;
            use crate::subscriptions::references::{Budget, mute_list};
            use crate::test_support::hooks;

            let db = fresh_db(&format!("f1_case_{}", case.name)).await?;
            let p = &db.pool;
            for m in case.members {
                sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
                    .bind(m)
                    .execute(p)
                    .await
                    .expect("member");
            }
            let mut sets = ScopeSets::default();
            for m in case.members {
                sets.members.insert((*m).into());
                sets.scope.insert((*m).into());
            }
            for o in case.owners {
                sets.private_owners.insert((*o).into());
            }
            for s in case.scope {
                sets.scope.insert((*s).into());
            }
            let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
            if case.subscribed {
                let list = format!("at://{}/app.bsky.graph.list/3klist", case.repo);
                mute_list(p, AUTHOR, &list, Budget { max_references: 5, max_owners: 5 }).await.expect("mute");
                list_phase::apply(p, &list, 600).await.expect("apply");
                scope.refresh_subscribed(p, std::slice::from_ref(&list)).await.expect("subscribed");
            }
            let w = Writer::new(p.clone(), scope, Arc::new(DisabledPrivateTier));
            if case.off {
                set_public(&w, PublicMode::Off, None).await;
            }
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let report = {
                let _local = metrics::set_default_local_recorder(&recorder);
                let _force = force.then(|| hooks::arm(hooks::WRITER_FORCE_TX, case.repo));
                w.apply(case.repo, &rev(2), &case.ops, OPTIONS).await.expect("apply")
            };
            let mut counts = Vec::new();
            for sql in COUNTED {
                counts.push(count(p, sql).await);
            }
            let skipped = skipped_series(&handle);
            db.drop_db().await;
            Some((report, skipped, counts))
        }

        /// T-F1-b: each case once normally and once on the transaction path
        /// (`WRITER_FORCE_TX`), against fresh databases: the same report,
        /// counters and rows.
        #[tokio::test]
        async fn nothing_to_write_matches_the_transaction_path() {
            const MEMBER_CASE: &str = "did:plc:f1caselllllllllllllllll";
            let post = |rkey: &str| raw(Action::Create, "app.bsky.feed.post", rkey, Some(json!({"text": "t", "createdAt": "2026-09-26T00:00:00Z"})));
            let cases = vec![
                Case { name: "out_of_scope_create", repo: "did:plc:f1caseaaaaaaaaaaaaaaaaaa", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![post("3kone")], transaction: false },
                Case { name: "unindexed_only", repo: "did:plc:f1casebbbbbbbbbbbbbbbbbb", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![raw(Action::Create, "app.bsky.feed.generator", "3kgen", Some(json!({})))], transaction: false },
                Case { name: "empty_commit", repo: "did:plc:f1casecccccccccccccccccc", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![], transaction: false },
                Case { name: "invalid_like_rkey", repo: "did:plc:f1caseddddddddddddddddddd", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![raw(Action::Create, "app.bsky.feed.like", "bad rkey!", Some(like_of("at://did:plc:x/app.bsky.feed.post/1")))], transaction: false },
                Case { name: "invalid_kryphocron_rkey", repo: "did:plc:f1caseeeeeeeeeeeeeeeeeee", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![raw(Action::Create, "tools.kryphocron.feed.postPrivate", "bad rkey!", Some(json!({})))], transaction: true },
                Case { name: "out_of_scope_delete", repo: "did:plc:f1caseffffffffffffffffff", members: &[], owners: &[], scope: &[], off: false, subscribed: false, ops: vec![raw(Action::Delete, "app.bsky.feed.post", "3kone", None)], transaction: true },
                Case {
                    name: "members_rejected_op",
                    repo: MEMBER_CASE,
                    members: &[MEMBER_CASE],
                    owners: &[],
                    scope: &[],
                    off: true,
                    subscribed: false,
                    ops: vec![raw(Action::Create, "app.bsky.feed.threadgate", "3kgate", Some(json!({"post": format!("at://{MEMBER_CASE}/app.bsky.feed.post/3kgate"), "createdAt": "2026-09-26T00:00:00Z"})))],
                    transaction: true,
                },
                Case { name: "owners_unindexed_only", repo: "did:plc:f1casegggggggggggggggggg", members: &[], owners: &["did:plc:f1casegggggggggggggggggg"], scope: &[], off: false, subscribed: false, ops: vec![raw(Action::Create, "app.bsky.feed.generator", "3kgen", Some(json!({})))], transaction: true },
                Case {
                    name: "listitem_by_subscribed_owner",
                    repo: "did:plc:f1casehhhhhhhhhhhhhhhhhh",
                    members: &[],
                    owners: &[],
                    scope: &[],
                    off: false,
                    subscribed: true,
                    ops: vec![raw(
                        Action::Create,
                        "app.bsky.graph.listitem",
                        "3kitem",
                        Some(json!({"list": "at://did:plc:f1casehhhhhhhhhhhhhhhhhh/app.bsky.graph.list/3klist", "subject": SUBJECT, "createdAt": "2026-09-26T00:00:00Z"})),
                    )],
                    transaction: true,
                },
                Case {
                    name: "grow_only_reply",
                    repo: "did:plc:f1caseiiiiiiiiiiiiiiiiii",
                    members: &["did:plc:f1caseiiiiiiiiiiiiiiiiii"],
                    owners: &[],
                    scope: &[],
                    off: true,
                    subscribed: false,
                    ops: vec![raw(Action::Create, "app.bsky.feed.post", "3kreply", Some(json!({"text": "r", "createdAt": "2026-09-26T00:00:00Z", "reply": {
                        "root": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"},
                        "parent": {"uri": format!("at://{SUBJECT}/app.bsky.feed.post/1"), "cid": "c"}}})))],
                    transaction: true,
                },
                Case {
                    name: "admitted_like",
                    repo: "did:plc:f1casejjjjjjjjjjjjjjjjjj",
                    members: &["did:plc:f1casekkkkkkkkkkkkkkkkkk"],
                    owners: &[],
                    scope: &[],
                    off: false,
                    subscribed: false,
                    ops: vec![raw(Action::Create, "app.bsky.feed.like", "3klike", Some(like_of("at://did:plc:f1casekkkkkkkkkkkkkkkkkk/app.bsky.feed.post/1")))],
                    transaction: true,
                },
            ];
            for case in &cases {
                let Some((normal, skipped, rows)) = run_case(case, false).await else {
                    return;
                };
                let (forced, forced_skipped, forced_rows) = run_case(case, true).await.expect("database");
                assert_eq!(normal.transaction, case.transaction, "{}", case.name);
                assert!(forced.transaction, "{}", case.name);
                assert_eq!(
                    ApplyReport { transaction: false, ..normal.clone() },
                    ApplyReport { transaction: false, ..forced },
                    "{}",
                    case.name
                );
                assert_eq!(skipped, forced_skipped, "{}", case.name);
                assert_eq!(rows, forced_rows, "{}", case.name);
                if case.name == "invalid_kryphocron_rkey" {
                    assert!(normal.readiness_cleared, "{}", case.name);
                }
            }
        }

        /// T-F1-c: a private owner (tracked, not in scope) whose follow
        /// admission rejects still takes S10's path: the row goes, a
        /// tombstone refuses the older rev, and the skip is counted once.
        #[tokio::test]
        async fn a_tracked_repos_rejected_follow_still_takes_the_s10_path() {
            let Some(db) = fresh_db("f1_rejected_follow_s10").await else {
                return;
            };
            let p = &db.pool;
            let owner = "did:plc:f1ownermmmmmmmmmmmmmmmmm";
            let mut sets = ScopeSets::default();
            sets.members.insert(SUBJECT.into());
            sets.scope.insert(SUBJECT.into());
            sets.private_owners.insert(owner.into());
            let w = Writer::new(p.clone(), ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = metrics::set_default_local_recorder(&recorder);
            let follow = |subject: &str| raw(Action::Create, "app.bsky.graph.follow", "3kfollow", Some(follow_of(subject)));
            let uri = format!("at://{owner}/app.bsky.graph.follow/3kfollow");

            // 1. Following a member: admitted and stored.
            let r = w.apply(owner, &rev(1), &[follow(SUBJECT)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            assert_eq!(count(p, "SELECT count(*) FROM follows").await, 1);
            let skipped = |h: &metrics_exporter_prometheus::PrometheusHandle| {
                crate::test_support::series(&h.render(), METRIC_SKIPPED, &["reason=\"not_in_scope\""]).unwrap_or(0.0)
            };
            let before = skipped(&handle);

            // 2. The same URI at rev 2 names someone out of scope.
            let mut update = follow("did:plc:f1outsideoooooooooooooo");
            update.action = Action::Update;
            let r = w.apply(owner, &rev(2), &[update], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("not_in_scope")]);
            assert!(r.transaction);
            assert_eq!(count(p, "SELECT count(*) FROM follows").await, 0);
            let tomb = crate::test_support::posts::tombstone_rev(p, &uri).await;
            assert_eq!(tomb, Some(rev(2)));
            let verified: Option<DateTime<Utc>> = sqlx::query_scalar("SELECT follows_verified_at FROM sync_state WHERE did = $1")
                .bind(owner)
                .fetch_one(p)
                .await
                .expect("sync_state");
            assert_eq!(verified, None);
            assert_eq!(skipped(&handle) - before, 1.0);

            // 3. Replaying rev 1 stores nothing.
            w.apply(owner, &rev(1), &[follow(SUBJECT)], OPTIONS).await.expect("apply");
            assert_eq!(count(p, "SELECT count(*) FROM follows").await, 0);
            db.drop_db().await;
        }

        /// The writer for the member-blocks-only tests: `MEMBER_B` is a
        /// member; `AUTHOR` is in S and not a member.
        const MEMBER_B: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";

        fn block_writer(pool: &PgPool) -> Writer {
            let mut sets = ScopeSets::default();
            sets.members.insert(MEMBER_B.into());
            sets.scope.insert(MEMBER_B.into());
            sets.scope.insert(AUTHOR.into());
            Writer::new(pool.clone(), ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier))
        }

        fn block_op(action: Action, rkey: &str, subject: &str) -> RawOp {
            raw(action, "app.bsky.graph.block", rkey, Some(follow_of(subject)))
        }

        /// T-MB2 (member-blocks-only design §12): a commit of blocks by a
        /// scoped non-member naming non-members opens no transaction, stores
        /// nothing and counts each as `no_member_side`; one naming a member
        /// is stored.
        #[tokio::test]
        async fn blocks_with_no_member_side_are_not_stored() {
            let Some(db) = fresh_db("mb_no_member_side").await else {
                return;
            };
            let p = &db.pool;
            let w = block_writer(p);
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = metrics::set_default_local_recorder(&recorder);
            let ops = [
                block_op(Action::Create, "3kb1", SUBJECT),
                block_op(Action::Create, "3kb2", "did:plc:cccccccccccccccccccccccc"),
                block_op(Action::Create, "3kb3", "did:plc:dddddddddddddddddddddddd"),
            ];
            let r = w.apply(AUTHOR, &rev(1), &ops, OPTIONS).await.expect("apply");
            assert!(!r.transaction);
            assert_eq!(r.outcomes, [OpOutcome::Rejected("no_member_side"), OpOutcome::Rejected("no_member_side"), OpOutcome::Rejected("no_member_side")]);
            assert_eq!(count(p, "SELECT count(*) FROM blocks").await, 0);
            assert_eq!(crate::test_support::series(&handle.render(), METRIC_SKIPPED, &["reason=\"no_member_side\""]), Some(3.0));

            let ops = [block_op(Action::Create, "3kb4", SUBJECT), block_op(Action::Create, "3kb5", MEMBER_B)];
            let r = w.apply(AUTHOR, &rev(2), &ops, OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("no_member_side"), OpOutcome::Written]);
            let stored = crate::test_support::graph::pairs(p, "blocks").await;
            assert_eq!(stored, [(AUTHOR.to_string(), MEMBER_B.to_string())]);
            // A member's block of anyone is stored, and its list block too.
            let r = w.apply(MEMBER_B, &rev(1), &[block_op(Action::Create, "3kb6", SUBJECT)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            let list_block = || {
                raw(Action::Create, "app.bsky.graph.listblock", "3klb", Some(json!({"subject": format!("at://{SUBJECT}/app.bsky.graph.list/3kl"), "createdAt": "2026-09-26T00:00:00Z"})))
            };
            let r = w.apply(MEMBER_B, &rev(2), &[list_block()], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            let r = w.apply(AUTHOR, &rev(3), &[list_block()], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("no_member_side")]);
            assert_eq!(count(p, "SELECT count(*) FROM list_blocks").await, 1);
            db.drop_db().await;
        }

        /// T-MB4b (member-blocks-only design §9, C-MB4): a non-member's
        /// stored block of a member, updated to name a non-member, is
        /// removed and tombstoned at the update's rev; the older create
        /// replayed stores nothing. A rejected create runs no SQL.
        #[tokio::test]
        async fn a_block_updated_away_from_a_member_is_removed() {
            let Some(db) = fresh_db("mb_rejected_block_update").await else {
                return;
            };
            let p = &db.pool;
            let w = block_writer(p);
            let uri = format!("at://{AUTHOR}/app.bsky.graph.block/3kblk");
            let r = w.apply(AUTHOR, &rev(1), &[block_op(Action::Create, "3kblk", MEMBER_B)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Written]);
            assert_eq!(count(p, "SELECT count(*) FROM blocks").await, 1);

            let r = w.apply(AUTHOR, &rev(2), &[block_op(Action::Update, "3kblk", SUBJECT)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("no_member_side")]);
            assert!(r.transaction);
            assert_eq!(count(p, &format!("SELECT count(*) FROM blocks b JOIN dids s ON s.id = b.subject WHERE s.did = '{MEMBER_B}'")).await, 0);
            let tomb = crate::test_support::posts::tombstone_rev(p, &uri).await;
            assert_eq!(tomb, Some(rev(2)));

            // The older create, replayed, stores nothing.
            let r = w.apply(AUTHOR, &rev(1), &[block_op(Action::Create, "3kblk", MEMBER_B)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count(p, "SELECT count(*) FROM blocks").await, 0);

            // A rejected create by the same author opens no transaction.
            let r = w.apply(AUTHOR, &rev(3), &[block_op(Action::Create, "3kother", SUBJECT)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Rejected("no_member_side")]);
            assert!(!r.transaction);
            db.drop_db().await;
        }

        /// T-MB7 (member-blocks-only design §9): deleting a block never
        /// stored writes a tombstone when the author is in S and nothing
        /// when it is not.
        #[tokio::test]
        async fn deleting_a_never_stored_block() {
            let Some(db) = fresh_db("mb_delete_never_stored").await else {
                return;
            };
            let p = &db.pool;
            let w = block_writer(p);
            let r = w.apply(AUTHOR, &rev(1), &[raw(Action::Delete, "app.bsky.graph.block", "3kgone", None)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count(p, "SELECT count(*) FROM record_tombstones").await, 1);
            assert_eq!(count(p, "SELECT count(*) FROM blocks").await, 0);
            let outside = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
            let r = w.apply(outside, &rev(1), &[raw(Action::Delete, "app.bsky.graph.block", "3kgone", None)], OPTIONS).await.expect("apply");
            assert_eq!(r.outcomes, [OpOutcome::Unchanged]);
            assert_eq!(count(p, "SELECT count(*) FROM record_tombstones").await, 1);
            db.drop_db().await;
        }

        /// T-F1-d: a member's commit with nothing admitted still advances
        /// both revs.
        #[tokio::test]
        async fn tracked_repo_with_nothing_admitted_still_advances_firehose_rev() {
            let Some(db) = fresh_db("f1_tracked_advances_firehose_rev").await else {
                return;
            };
            let w = writer(&db.pool, true);
            let r = w
                .apply(AUTHOR, &rev(7), &[raw(Action::Create, "app.bsky.feed.generator", "3kgen", Some(json!({})))], OPTIONS)
                .await
                .expect("apply");
            assert!(r.transaction);
            let revs: (Option<String>, Option<String>) = sqlx::query_as("SELECT applied_rev, firehose_rev FROM sync_state WHERE did = $1")
                .bind(AUTHOR)
                .fetch_one(&db.pool)
                .await
                .expect("sync_state");
            assert_eq!(revs, (Some(rev(7)), Some(rev(7))));
            db.drop_db().await;
        }

        /// T-F1-e: an untracked repo's invalid kryphocron op clears its
        /// readiness and enqueues `authz`, in a transaction.
        #[tokio::test]
        async fn kryphocron_invalid_op_still_clears_readiness() {
            let Some(db) = fresh_db("f1_kryphocron_invalid_clears").await else {
                return;
            };
            let w = writer(&db.pool, false);
            let stranger = "did:plc:f1kryphocronnnnnnnnnnnnn";
            let r = w
                .apply(stranger, &rev(1), &[raw(Action::Create, "tools.kryphocron.feed.postPrivate", "bad rkey!", Some(json!({})))], OPTIONS)
                .await
                .expect("apply");
            assert!(r.transaction);
            assert!(r.readiness_cleared);
            assert_eq!(r.failed.len(), 1);
            let depth: String = sqlx::query_scalar("SELECT depth FROM backfill_jobs WHERE did = $1")
                .bind(stranger)
                .fetch_one(&db.pool)
                .await
                .expect("job");
            assert_eq!(depth, "authz");
            db.drop_db().await;
        }

        /// `(chain_rev, applied_rev, link revs)` of `did`, asserting
        /// `chain_rev <= applied_rev` (degraded-mode design §2.4).
        async fn chain_of(p: &PgPool, did: &str) -> (Option<String>, Option<String>, Vec<String>) {
            let (chain, applied): (Option<String>, Option<String>) =
                sqlx::query_as("SELECT chain_rev, applied_rev FROM sync_state WHERE did = $1")
                    .bind(did)
                    .fetch_optional(p)
                    .await
                    .expect("sync_state")
                    .unwrap_or_default();
            if let Some(c) = &chain {
                assert!(applied.as_ref().is_some_and(|a| a >= c), "chain_rev {c} above applied_rev {applied:?}");
            }
            let links: Vec<String> = sqlx::query_scalar("SELECT rev FROM sync_chain_links WHERE did = $1 ORDER BY rev")
                .bind(did)
                .fetch_all(p)
                .await
                .expect("links");
            (chain, applied, links)
        }

        /// A covered settle at `r`, as a job's or catch-up's.
        async fn settle_at(p: &PgPool, did: &str, r: &str) {
            sqlx::query("INSERT INTO sync_state (did) VALUES ($1) ON CONFLICT DO NOTHING").bind(did).execute(p).await.expect("row");
            sqlx::query("UPDATE sync_state SET post_listed_rev = GREATEST(post_listed_rev, $2) WHERE did = $1")
                .bind(did)
                .bind(r)
                .execute(p)
                .await
                .expect("listed revs");
            let mut tx = p.begin().await.expect("tx");
            let settled = advance_applied_rev_with_follows(&mut tx, did, r, None).await.expect("settle");
            tx.commit().await.expect("commit");
            assert!(settled.covered);
        }

        fn s(n: usize) -> Option<String> {
            Some(rev(n))
        }

        /// T-DM1 (degraded-mode design §2.4): the chain's base at a settle,
        /// a chaining commit, a hole on the live relay mended by the stalled
        /// relay's copy, a replay, a dead-lettered op, no `since`, and the
        /// metric.
        #[tokio::test]
        async fn chain_rules() {
            let Some(db) = fresh_db("dm1_chain_rules").await else {
                return;
            };
            let p = &db.pool;
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = metrics::set_default_local_recorder(&recorder);
            let breaks = || crate::test_support::series(&handle.render(), METRIC_CHAIN_BREAKS, &[]).unwrap_or(0.0);
            let w = writer(p, true);
            let commit = |n: usize, since: usize| {
                let w = w.clone();
                async move { w.apply_commit(None, AUTHOR, &rev(n), Some(&rev(since)), &[], OPTIONS).await.expect("apply") }
            };

            // Before any settle every commit waits as a link.
            commit(5, 4).await;
            assert_eq!(chain_of(p, AUTHOR).await, (None, s(5), vec![rev(5)]));
            assert!((breaks() - 1.0).abs() < f64::EPSILON);
            // The settle at 10 is the base; the link below it goes.
            settle_at(p, AUTHOR, &rev(10)).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(10), s(10), vec![]));

            // A chaining commit raises the chain and writes no link.
            commit(11, 10).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(11), s(11), vec![]));
            assert!((breaks() - 1.0).abs() < f64::EPSILON, "a chaining commit is not a break");

            // A hole on the live relay: 13 and 14 arrive, 12 does not.
            commit(13, 12).await;
            commit(14, 13).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(11), s(14), vec![rev(13), rev(14)]));
            assert!((breaks() - 3.0).abs() < f64::EPSILON);
            // The stalled relay's copy of 12 chains, and the advance runs
            // through every waiting link.
            commit(12, 11).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(14), s(14), vec![]));

            // A replayed old commit records nothing.
            commit(9, 8).await;
            commit(14, 13).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(14), s(14), vec![]));

            // A commit with a dead-lettered op records no link and does not
            // chain, though `applied_rev` moves.
            let bad = RawOp {
                action: Action::Create,
                collection: "app.bsky.feed.like".into(),
                rkey: RKEY.into(),
                cid: Some("bafy".into()),
                record: Some(json!({"subject": "nope"})),
            };
            let r = w.apply_commit(None, AUTHOR, &rev(15), s(14).as_deref(), &[bad], OPTIONS).await.expect("apply");
            assert!(r.failed.iter().any(|f| f.matters));
            assert_eq!(chain_of(p, AUTHOR).await, (s(14), s(15), vec![]));
            // The next commit cannot chain past it.
            commit(16, 15).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(14), s(16), vec![rev(16)]));

            // An entry without `since` (an older sidecar) leaves the chain to
            // the settles.
            w.apply_from(None, AUTHOR, &rev(17), &[], OPTIONS).await.expect("apply");
            assert_eq!(chain_of(p, AUTHOR).await, (s(14), s(17), vec![rev(16)]));
            settle_at(p, AUTHOR, &rev(17)).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(17), s(17), vec![]));

            // Non-firehose writes never touch the chain.
            let quiet = ApplyOptions { advance_applied_rev: false, ..OPTIONS };
            w.apply_commit(None, AUTHOR, &rev(19), s(18).as_deref(), &[], quiet).await.expect("apply");
            assert_eq!(chain_of(p, AUTHOR).await, (s(17), s(17), vec![]));
            db.drop_db().await;
        }

        /// T-DM1 (review 1, LB2): two and three commits applied between a
        /// job's `getLatestCommit` and its settle are carried by the settle;
        /// an uncovered settle moves nothing.
        #[tokio::test]
        async fn settle_carries_commits_between_its_head_and_itself() {
            let Some(db) = fresh_db("dm1_settle_carries").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            let commit = |n: usize, since: usize| {
                let w = w.clone();
                async move { w.apply_commit(None, AUTHOR, &rev(n), Some(&rev(since)), &[], OPTIONS).await.expect("apply") }
            };
            // The job read R = 20; 21 and 22 arrive before it settles.
            commit(21, 20).await;
            commit(22, 21).await;
            assert_eq!(chain_of(p, AUTHOR).await, (None, s(22), vec![rev(21), rev(22)]));
            settle_at(p, AUTHOR, &rev(20)).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(22), s(22), vec![]));

            // Next run: R = 30, but 23..=29 came and went while the chain
            // was fine; 31, 32, 33 arrive before the settle at 30, 30 never
            // does on the stream.
            for n in 23..=29 {
                commit(n, n - 1).await;
            }
            assert_eq!(chain_of(p, AUTHOR).await, (s(29), s(29), vec![]));
            commit(31, 30).await;
            commit(32, 31).await;
            commit(33, 32).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(29), s(33), vec![rev(31), rev(32), rev(33)]));
            // An uncovered settle moves nothing.
            let mut tx = p.begin().await.expect("tx");
            sqlx::query("UPDATE sync_state SET post_listed_rev = $2 WHERE did = $1")
                .bind(AUTHOR)
                .bind(rev(25))
                .execute(&mut *tx)
                .await
                .expect("listed");
            let settled = advance_applied_rev_with_follows(&mut tx, AUTHOR, &rev(30), None).await.expect("settle");
            tx.commit().await.expect("commit");
            assert!(!settled.covered);
            assert_eq!(chain_of(p, AUTHOR).await, (s(29), s(33), vec![rev(31), rev(32), rev(33)]));
            settle_at(p, AUTHOR, &rev(30)).await;
            assert_eq!(chain_of(p, AUTHOR).await, (s(33), s(33), vec![]));
            db.drop_db().await;
        }

        /// T-DM1: a 257th link drops the lowest; dropping only stops the
        /// chain earlier. Untracking deletes the links, by the in-scope
        /// reset and by the row's deletion.
        #[tokio::test]
        async fn chain_links_are_capped_and_go_with_the_row() {
            let Some(db) = fresh_db("dm1_chain_cap").await else {
                return;
            };
            let p = &db.pool;
            let w = writer(p, true);
            settle_at(p, AUTHOR, &rev(99)).await;
            assert_eq!(chain_of(p, AUTHOR).await.0, s(99));
            // 257 commits none of which chains (every odd rev is missing).
            let mut tx = p.begin().await.expect("tx");
            for i in 0..=256 {
                let n = 102 + 2 * i;
                advance_applied_rev(&mut tx, AUTHOR, &rev(n), true).await.expect("advance");
                assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(n), &rev(n - 1)).await.expect("chain"), ChainStep::Linked);
            }
            tx.commit().await.expect("commit");
            let (chain, _, links) = chain_of(p, AUTHOR).await;
            assert_eq!(chain, s(99));
            assert_eq!(links.len(), 256);
            assert_eq!(links.first(), Some(&rev(104)), "the lowest, 102, was dropped");
            assert_eq!(links.last(), Some(&rev(614)));
            // 101 arrives before 100: its link is the lowest, so the cap
            // drops it at once. When 100 chains the chain stops there
            // (fail-closed) until 101 comes again.
            w.apply_commit(None, AUTHOR, &rev(101), s(100).as_deref(), &[], OPTIONS).await.expect("apply");
            let (_, _, links) = chain_of(p, AUTHOR).await;
            assert_eq!((links.len(), links.first()), (256, Some(&rev(104))));
            let mut tx = p.begin().await.expect("tx");
            assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(100), &rev(99)).await.expect("chain"), ChainStep::Chained);
            tx.commit().await.expect("commit");
            assert_eq!(chain_of(p, AUTHOR).await.0, s(100));
            let mut tx = p.begin().await.expect("tx");
            assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(101), &rev(100)).await.expect("chain"), ChainStep::Chained);
            tx.commit().await.expect("commit");
            let (chain, _, links) = chain_of(p, AUTHOR).await;
            assert_eq!((chain, links.len()), (s(101), 256));

            // Untracking a DID still in scope keeps its row, without its chain.
            sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 2)").bind(AUTHOR).execute(p).await.expect("scope");
            // In a transaction, as every caller holds one (the owner lock).
            let mut tx = p.begin().await.expect("tx");
            crate::private_tier::owners::reevaluate(&mut tx, AUTHOR).await.expect("reevaluate");
            tx.commit().await.expect("commit");
            assert_eq!(chain_of(p, AUTHOR).await, (None, None, vec![]));
            let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_state WHERE did = $1").bind(AUTHOR).fetch_one(p).await.expect("row");
            assert_eq!(rows, 1);
            // Out of scope: the row goes, and its links with it.
            sqlx::query("DELETE FROM scope_dids").execute(p).await.expect("scope");
            let mut tx = p.begin().await.expect("tx");
            advance_applied_rev(&mut tx, AUTHOR, &rev(200), true).await.expect("advance");
            assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(200), &rev(199)).await.expect("chain"), ChainStep::Linked);
            tx.commit().await.expect("commit");
            assert_eq!(chain_of(p, AUTHOR).await.2, vec![rev(200)]);
            // In a transaction, as every caller holds one (the owner lock).
            let mut tx = p.begin().await.expect("tx");
            crate::private_tier::owners::reevaluate(&mut tx, AUTHOR).await.expect("reevaluate");
            tx.commit().await.expect("commit");
            let links: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_chain_links").fetch_one(p).await.expect("links");
            assert_eq!(links, 0);
            db.drop_db().await;
        }
    }
}
