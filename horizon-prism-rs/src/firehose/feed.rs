//! The live feed's tap (admin-ui-live-feed design §4): what the writer
//! tells the admin UI's live feed about every op it applied.
//!
//! - [`FeedTap::observe`] runs once per `Writer::apply_from` call, after
//!   commit and outside the scope guard. It always counts each op in a
//!   fixed table of atomics (§6.3). Only while a stream is open, and only
//!   for a (bucket group, kind) some stream wants, does it build a [`Line`]
//!   for the firehose ticker and send it on a lossy broadcast channel; an
//!   indexed op's line for the "Indexed here" backlog is built either way,
//!   on that lane's budget. It never awaits and never waits for a receiver;
//!   a built line takes one short uncontended lock to be numbered and kept.
//! - [`FeedOp`] is the writer's view of one op. Its one field that can carry
//!   record content is the public-post snippet, filled only by
//!   `writer::feed_view` (§6.1).
//!
//! This module depends on nothing in the admin UI's module; the admin UI's hub
//! (`src/admin/live/`) owns the stream side.
//!
//! The backlog: the newest
//! [`BACKLOG_LINES`] lines of each ticker, in memory only, so a reload
//! repaints both tickers. The "Indexed here" ring fills whether or not
//! anyone watches (its lines come through the indexed lane's buckets, so the
//! cost is bounded); the "On the firehose" ring fills only while a stream is
//! open, and keeps its lines after the last one closes.

use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use tokio::sync::broadcast;

use super::classifier::{EcosystemKind, RecordClass};
use super::stream::IdentityKind;
use super::writer::{Action, WriteSource};
use crate::aggregations::RecordKind;

/// Lines held for a slow receiver before it skips (§4.3).
pub const BROADCAST_CAPACITY: usize = 4096;
/// Lines per second per (bucket group, kind) (§4.3).
pub const BUCKET_PER_SEC: u32 = 100;
/// Characters of a snippet, the ellipsis included (§5.2).
pub const SNIPPET_CHARS: usize = 100;
/// Metric: lines not shown, by why.
pub const METRIC_NOT_SHOWN: &str = "admin_live_lines_not_shown_total";
/// Lines kept per ticker for a reload: the page's `QUEUE_MAX` (`live.js`),
/// more than the rows it keeps, so a reload repaints a full ticker.
pub const BACKLOG_LINES: usize = 20;
/// A backlog line older than this is not sent.
pub const BACKLOG_MAX_AGE: Duration = Duration::from_secs(15 * 60);

/// What a line or a count is about (§5.2). The wire slugs use hyphens
/// (§6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Post,
    Reply,
    Like,
    Repost,
    Follow,
    Block,
    Profile,
    List,
    ListItem,
    ListBlock,
    ListOptout,
    StarterPack,
    Labeler,
    Threadgate,
    Postgate,
    Poll,
    Setting,
    PrivatePost,
    PrivateGate,
    Identity,
    Account,
    Other,
}

/// The number of kinds.
pub const KINDS: usize = 22;

impl Kind {
    /// Every kind, in table order.
    pub const ALL: [Self; KINDS] = [
        Self::Post,
        Self::Reply,
        Self::Like,
        Self::Repost,
        Self::Follow,
        Self::Block,
        Self::Profile,
        Self::List,
        Self::ListItem,
        Self::ListBlock,
        Self::ListOptout,
        Self::StarterPack,
        Self::Labeler,
        Self::Threadgate,
        Self::Postgate,
        Self::Poll,
        Self::Setting,
        Self::PrivatePost,
        Self::PrivateGate,
        Self::Identity,
        Self::Account,
        Self::Other,
    ];

    #[must_use]
    pub fn index(self) -> usize {
        self as usize
    }

    /// The wire slug.
    #[must_use]
    pub fn slug(self) -> &'static str {
        match self {
            Self::Post => "post",
            Self::Reply => "reply",
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Follow => "follow",
            Self::Block => "block",
            Self::Profile => "profile",
            Self::List => "list",
            Self::ListItem => "list-item",
            Self::ListBlock => "list-block",
            Self::ListOptout => "list-optout",
            Self::StarterPack => "starter-pack",
            Self::Labeler => "labeler",
            Self::Threadgate => "threadgate",
            Self::Postgate => "postgate",
            Self::Poll => "poll",
            Self::Setting => "setting",
            Self::PrivatePost => "private-post",
            Self::PrivateGate => "private-post-gate",
            Self::Identity => "identity",
            Self::Account => "account",
            Self::Other => "other",
        }
    }

    /// The kind in words, as pages show it.
    #[must_use]
    pub fn words(self) -> &'static str {
        match self {
            Self::ListItem => "list item",
            Self::ListBlock => "list block",
            Self::ListOptout => "list opt-out",
            Self::StarterPack => "starter pack",
            Self::PrivatePost => "kryphocron post",
            Self::PrivateGate => "kryphocron post gate",
            other => other.slug(),
        }
    }

    /// The kind filter this kind answers to (§5.1): `post`, `reply`,
    /// `like`, `repost`, `follow`, `block`, `profile`, `list`, `private`,
    /// `identity` or `other`.
    #[must_use]
    pub fn filter(self) -> &'static str {
        match self {
            Self::Post => "post",
            Self::Reply => "reply",
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Follow => "follow",
            Self::Block => "block",
            Self::Profile => "profile",
            Self::List | Self::ListItem | Self::ListBlock | Self::ListOptout => "list",
            Self::PrivatePost | Self::PrivateGate => "private",
            Self::Identity | Self::Account => "identity",
            Self::StarterPack | Self::Labeler | Self::Threadgate | Self::Postgate | Self::Poll | Self::Setting | Self::Other => "other",
        }
    }

    /// The kind of an admission kind. A public table's records are named
    /// by [`Kind::from_class`], so `Table` is `Other` here.
    #[must_use]
    pub fn from_record_kind(kind: RecordKind) -> Self {
        match kind {
            RecordKind::Post => Self::Post,
            RecordKind::Like => Self::Like,
            RecordKind::Repost => Self::Repost,
            RecordKind::Follow => Self::Follow,
            RecordKind::Block => Self::Block,
            RecordKind::Profile => Self::Profile,
            RecordKind::PrivatePost => Self::PrivatePost,
            RecordKind::PrivateGate => Self::PrivateGate,
            RecordKind::PublicRootGate => Self::Threadgate,
            RecordKind::Table(_) => Self::Other,
        }
    }

    /// The kind of a classified collection.
    #[must_use]
    pub fn from_class(class: RecordClass) -> Self {
        match class {
            RecordClass::Ecosystem(k) => match k {
                EcosystemKind::Post => Self::Post,
                EcosystemKind::Like => Self::Like,
                EcosystemKind::Repost => Self::Repost,
                EcosystemKind::Follow => Self::Follow,
                EcosystemKind::Block => Self::Block,
                EcosystemKind::Profile => Self::Profile,
                EcosystemKind::List => Self::List,
                EcosystemKind::ListItem => Self::ListItem,
                EcosystemKind::ListBlock => Self::ListBlock,
                EcosystemKind::ListOptout => Self::ListOptout,
                EcosystemKind::StarterPack => Self::StarterPack,
                EcosystemKind::LabelerService => Self::Labeler,
                EcosystemKind::SelfRecord => Self::Setting,
                EcosystemKind::Threadgate => Self::Threadgate,
                EcosystemKind::Postgate => Self::Postgate,
                EcosystemKind::PollPost => Self::Poll,
                EcosystemKind::Plural => Self::Other,
            },
            class => class.record_kind().map_or(Self::Other, Self::from_record_kind),
        }
    }
}

/// An op's fate as the feed counts it (§6.3): written, reference only,
/// unchanged, failed, or one slot per skip and reject reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Outcome {
    Written,
    ReferenceOnly,
    Unchanged,
    Failed,
    Unindexed,
    KryphocronUnproduced,
    NotInScope,
    PublicOff,
    AccountDeleted,
    OutOfScope,
    MemberRemoved,
    /// Rule M (member-blocks-only design §11): a block with no member side.
    NoMemberSide,
    /// A moderation service's takedown of the record or its author.
    TakenDown,
    /// A reason this table does not know; never expected.
    OtherReason,
}

/// The number of outcomes.
pub const OUTCOMES: usize = 14;

impl Outcome {
    /// Every outcome, in table order.
    pub const ALL: [Self; OUTCOMES] = [
        Self::Written,
        Self::ReferenceOnly,
        Self::Unchanged,
        Self::Failed,
        Self::Unindexed,
        Self::KryphocronUnproduced,
        Self::NotInScope,
        Self::PublicOff,
        Self::AccountDeleted,
        Self::OutOfScope,
        Self::MemberRemoved,
        Self::NoMemberSide,
        Self::TakenDown,
        Self::OtherReason,
    ];

    #[must_use]
    pub fn index(self) -> usize {
        self as usize
    }

    /// The slot of a skip or reject reason (`firehose_ops_skipped_total`'s
    /// `reason`); an unknown one is [`Outcome::OtherReason`], never a panic.
    #[must_use]
    pub fn from_reason(reason: &str) -> Self {
        match reason {
            "unindexed" => Self::Unindexed,
            "kryphocron_unproduced" => Self::KryphocronUnproduced,
            "not_in_scope" => Self::NotInScope,
            "public_off" => Self::PublicOff,
            "account_deleted" => Self::AccountDeleted,
            "out_of_scope" => Self::OutOfScope,
            "member_removed" => Self::MemberRemoved,
            "no_member_side" => Self::NoMemberSide,
            "taken_down" => Self::TakenDown,
            _ => Self::OtherReason,
        }
    }

    #[must_use]
    pub fn slug(self) -> &'static str {
        match self {
            Self::Written => "written",
            Self::ReferenceOnly => "reference_only",
            Self::Unchanged => "unchanged",
            Self::Failed => "failed",
            Self::Unindexed => "unindexed",
            Self::KryphocronUnproduced => "kryphocron_unproduced",
            Self::NotInScope => "not_in_scope",
            Self::PublicOff => "public_off",
            Self::AccountDeleted => "account_deleted",
            Self::OutOfScope => "out_of_scope",
            Self::MemberRemoved => "member_removed",
            Self::NoMemberSide => "no_member_side",
            Self::TakenDown => "taken_down",
            Self::OtherReason => "other",
        }
    }

    /// Indexed: written, or stored as a reference.
    #[must_use]
    pub fn indexed(self) -> bool {
        matches!(self, Self::Written | Self::ReferenceOnly)
    }

    /// Skipped or rejected, by a reason.
    #[must_use]
    pub fn is_reason(self) -> bool {
        !matches!(self, Self::Written | Self::ReferenceOnly | Self::Unchanged | Self::Failed)
    }
}

/// The write path a line came from (§5.2). Not the two bucket groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Source {
    Network,
    Backfill,
    Requested,
    CatchUp,
    /// A moderation service's takedown removing a record.
    Takedown,
}

/// The number of sources.
pub const SOURCES: usize = 5;
/// The number of bucket groups: the network, and everything else (§4.3).
pub const GROUPS: usize = 2;

impl Source {
    pub const ALL: [Self; SOURCES] = [Self::Network, Self::Backfill, Self::Requested, Self::CatchUp, Self::Takedown];

    #[must_use]
    pub fn index(self) -> usize {
        self as usize
    }

    #[must_use]
    pub fn slug(self) -> &'static str {
        match self {
            Self::Network => "network",
            Self::Backfill => "backfill",
            Self::Requested => "requested",
            Self::CatchUp => "catch-up",
            Self::Takedown => "takedown",
        }
    }

    /// The bucket group: 0 for the network, 1 for the rest.
    #[must_use]
    pub fn group(self) -> usize {
        usize::from(self != Self::Network)
    }
}

impl From<WriteSource> for Source {
    fn from(s: WriteSource) -> Self {
        match s {
            WriteSource::Firehose => Self::Network,
            WriteSource::Backfill | WriteSource::Crawl => Self::Backfill,
            WriteSource::IndexRequest => Self::Requested,
            WriteSource::CatchUp => Self::CatchUp,
            WriteSource::Takedown => Self::Takedown,
        }
    }
}

/// The `wanted` bit of a (bucket group, kind).
#[must_use]
pub fn wanted_bit(group: usize, kind: Kind) -> u64 {
    1u64 << (group * KINDS + kind.index())
}

/// Every (bucket group, kind).
pub const WANT_ALL: u64 = (1u64 << (GROUPS * KINDS)) - 1;

/// One op as the writer reports it to the tap. `text` is the snippet's
/// source: a written public post's `text`, and nothing else (§6.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedOp<'a> {
    pub kind: Kind,
    pub action: Action,
    pub outcome: Outcome,
    pub text: Option<&'a str>,
}

/// What a line says happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineAction {
    Created,
    Updated,
    Deleted,
    /// A member's post stored as a reference under public-off.
    ReferenceOnly,
}

impl LineAction {
    #[must_use]
    pub fn words(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Updated => "updated",
            Self::Deleted => "deleted",
            Self::ReferenceOnly => "reference only",
        }
    }
}

/// A line's lanes: Home shows two tickers,
/// "On the firehose" (every arriving op, its outcome marked) and "Indexed
/// here" (what this instance wrote). Each lane is sampled on its own
/// budgets, so a flood of skipped ops never crowds out indexed ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Lanes {
    /// The "On the firehose" ticker.
    pub arriving: bool,
    /// The "Indexed here" ticker; only an indexed op.
    pub indexed: bool,
}

/// The number of lanes, each with its own buckets.
pub const LANES: usize = 2;

/// One line of the feed (§5.2). Only the author, never a subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    /// This tap's running number of the line, from 1: the order lines were
    /// sent and kept in, and what a page dedupes on after a reconnect.
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub source: Source,
    /// The relay label of a network line.
    pub relay: Option<String>,
    pub action: LineAction,
    pub kind: Kind,
    /// The op's fate: indexed, unchanged (a duplicate), failed, or a skip
    /// or reject reason.
    pub outcome: Outcome,
    /// The tickers this line was sampled for.
    pub lanes: Lanes,
    /// The author.
    pub did: String,
    /// A written public post's cleaned first characters (C-F1); only on a
    /// line sampled for the indexed lane.
    pub text: Option<String>,
}

/// A public post's text as a line shows it (§5.2): newlines and tabs as
/// spaces, control and bidirectional-override characters removed, at most
/// [`SNIPPET_CHARS`] characters with the ellipsis, cut on a character
/// boundary.
#[must_use]
pub fn snippet(text: &str) -> String {
    let cleaned = text.chars().filter_map(|c| match c {
        '\n' | '\r' | '\t' => Some(' '),
        '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}' | '\u{200E}' | '\u{200F}' | '\u{061C}' => None,
        c if c.is_control() => None,
        c => Some(c),
    });
    let mut out = String::new();
    let mut n = 0;
    let mut chars = cleaned.peekable();
    while let Some(c) = chars.next() {
        if n == SNIPPET_CHARS - 1 && chars.peek().is_some() {
            out.push('…');
            break;
        }
        out.push(c);
        n += 1;
    }
    out
}

/// Counts read from the table at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Totals {
    /// `[source][kind][outcome]`, flattened.
    pub ops: Vec<u64>,
    /// Identity events: `[identity or account][received, queued]`.
    pub identity: [[u64; 2]; 2],
}

impl Default for Totals {
    fn default() -> Self {
        Self { ops: vec![0; SOURCES * KINDS * OUTCOMES], identity: [[0; 2]; 2] }
    }
}

fn slot(source: Source, kind: Kind, outcome: Outcome) -> usize {
    (source.index() * KINDS + kind.index()) * OUTCOMES + outcome.index()
}

impl Totals {
    /// One cell.
    #[must_use]
    pub fn get(&self, source: Source, kind: Kind, outcome: Outcome) -> u64 {
        self.ops[slot(source, kind, outcome)]
    }

    /// `self - earlier`, cell by cell.
    #[must_use]
    pub fn since(&self, earlier: &Self) -> Self {
        let ops = self.ops.iter().zip(&earlier.ops).map(|(a, b)| a.saturating_sub(*b)).collect();
        let mut identity = [[0; 2]; 2];
        for (i, row) in identity.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                *cell = self.identity[i][j].saturating_sub(earlier.identity[i][j]);
            }
        }
        Self { ops, identity }
    }

    /// Over every source and kind, for one outcome.
    #[must_use]
    pub fn outcome(&self, outcome: Outcome) -> u64 {
        Source::ALL
            .iter()
            .flat_map(|s| Kind::ALL.iter().map(move |k| self.get(*s, *k, outcome)))
            .sum()
    }

    /// Indexed (written or reference only) per kind, over every source.
    #[must_use]
    pub fn indexed_by_kind(&self) -> Vec<(Kind, u64)> {
        Kind::ALL
            .iter()
            .map(|k| {
                let n = Source::ALL
                    .iter()
                    .map(|s| self.get(*s, *k, Outcome::Written) + self.get(*s, *k, Outcome::ReferenceOnly))
                    .sum();
                (*k, n)
            })
            .collect()
    }

    /// Indexed per source, over every kind.
    #[must_use]
    pub fn indexed_by_source(&self) -> Vec<(Source, u64)> {
        Source::ALL
            .iter()
            .map(|s| {
                let n = Kind::ALL
                    .iter()
                    .map(|k| self.get(*s, *k, Outcome::Written) + self.get(*s, *k, Outcome::ReferenceOnly))
                    .sum();
                (*s, n)
            })
            .collect()
    }

    /// Skipped and rejected per reason.
    #[must_use]
    pub fn reasons(&self) -> Vec<(Outcome, u64)> {
        Outcome::ALL.iter().filter(|o| o.is_reason()).map(|o| (*o, self.outcome(*o))).collect()
    }

    /// Every indexed op.
    #[must_use]
    pub fn indexed(&self) -> u64 {
        self.outcome(Outcome::Written) + self.outcome(Outcome::ReferenceOnly)
    }

    /// Every skipped or rejected op.
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.reasons().iter().map(|(_, n)| n).sum()
    }

    /// Identity and account events received.
    #[must_use]
    pub fn identity_events(&self) -> u64 {
        self.identity[0][0] + self.identity[1][0]
    }
}

struct Inner {
    ops: Box<[AtomicU64]>,
    identity: [[AtomicU64; 2]; 2],
    /// A stream is open.
    active: AtomicBool,
    /// The union of the open streams' (bucket group, kind) bits.
    wanted: AtomicU64,
    /// One per (lane, bucket group, kind), [`BUCKET_PER_SEC`] each.
    buckets: Vec<DefaultDirectRateLimiter>,
    sender: broadcast::Sender<Arc<Line>>,
    /// The tickers' newest lines, and the line numbers.
    backlog: Mutex<Rings>,
    snippets: bool,
    started: DateTime<Utc>,
    #[cfg(any(test, feature = "testing"))]
    built: AtomicU64,
    #[cfg(any(test, feature = "testing"))]
    built_arriving: AtomicU64,
}

/// The two tickers' newest lines, oldest first, and the last line number
/// given out. Numbering, keeping and sending happen under one lock, so the
/// rings and the broadcast hold lines in number order.
#[derive(Default)]
struct Rings {
    last: u64,
    arriving: VecDeque<Arc<Line>>,
    indexed: VecDeque<Arc<Line>>,
}

/// The backlog as a new stream reads it (oldest first), and the last line
/// number given out when it was read: a stream skips the live lines up to
/// it, which the backlog already covers.
#[derive(Debug, Clone, Default)]
pub struct Backlog {
    pub arriving: Vec<Arc<Line>>,
    pub indexed: Vec<Arc<Line>>,
    pub last: u64,
}

fn keep(ring: &mut VecDeque<Arc<Line>>, line: &Arc<Line>) {
    ring.push_back(Arc::clone(line));
    while ring.len() > BACKLOG_LINES {
        ring.pop_front();
    }
}

/// The tap. Cheap to clone; every clone shares one table and one channel.
#[derive(Clone)]
pub struct FeedTap(Arc<Inner>);

impl std::fmt::Debug for FeedTap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedTap").field("snippets", &self.0.snippets).finish_non_exhaustive()
    }
}

impl FeedTap {
    /// A tap; `snippets` is `admin.live_feed_snippets` (C-F1).
    #[must_use]
    pub fn new(snippets: bool) -> Self {
        let per_sec = Quota::per_second(NonZeroU32::new(BUCKET_PER_SEC).unwrap_or(NonZeroU32::MIN));
        let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self(Arc::new(Inner {
            ops: (0..SOURCES * KINDS * OUTCOMES).map(|_| AtomicU64::new(0)).collect(),
            identity: Default::default(),
            active: AtomicBool::new(false),
            wanted: AtomicU64::new(0),
            buckets: (0..LANES * GROUPS * KINDS).map(|_| RateLimiter::direct(per_sec)).collect(),
            sender,
            backlog: Mutex::new(Rings::default()),
            snippets,
            started: Utc::now(),
            #[cfg(any(test, feature = "testing"))]
            built: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            built_arriving: AtomicU64::new(0),
        }))
    }

    /// The backlog a new stream starts with: each ticker's kept lines
    /// younger than [`BACKLOG_MAX_AGE`] at `now`, oldest first.
    #[must_use]
    pub fn backlog(&self, now: DateTime<Utc>) -> Backlog {
        let rings = self.0.backlog.lock().unwrap_or_else(PoisonError::into_inner);
        let cutoff = now - chrono::Duration::from_std(BACKLOG_MAX_AGE).unwrap_or_else(|_| chrono::Duration::minutes(15));
        let young = |ring: &VecDeque<Arc<Line>>| ring.iter().filter(|l| l.at >= cutoff).cloned().collect();
        Backlog { arriving: young(&rings.arriving), indexed: young(&rings.indexed), last: rings.last }
    }

    /// Lines built for the firehose ticker since start (tests: T-F1).
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn arriving_built(&self) -> u64 {
        self.0.built_arriving.load(Ordering::Relaxed)
    }

    /// When this process's counting began.
    #[must_use]
    pub fn started(&self) -> DateTime<Utc> {
        self.0.started
    }

    /// Whether lines carry snippets.
    #[must_use]
    pub fn snippets(&self) -> bool {
        self.0.snippets
    }

    /// A receiver of the lines sent from now on.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Line>> {
        self.0.sender.subscribe()
    }

    /// Set the open streams' union of wanted bits; `0` means no stream is
    /// open, and lines stop being built.
    pub fn set_wanted(&self, wanted: u64) {
        self.0.wanted.store(wanted, Ordering::Relaxed);
        self.0.active.store(wanted != 0, Ordering::Relaxed);
    }

    /// Lines built since start (tests: T-F1).
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn lines_built(&self) -> u64 {
        self.0.built.load(Ordering::Relaxed)
    }

    /// Drop the snippets of `did`'s kept lines: a moderation service took
    /// it, or one of its records, down. Lines already sent are the pages'.
    pub fn forget(&self, did: &str) {
        let mut rings = self.0.backlog.lock().unwrap_or_else(PoisonError::into_inner);
        let Rings { arriving, indexed, .. } = &mut *rings;
        for ring in [arriving, indexed] {
            for line in ring.iter_mut() {
                if line.did == did && line.text.is_some() {
                    *line = Arc::new(Line { text: None, ..line.as_ref().clone() });
                }
            }
        }
    }

    /// The broadcast's receivers now.
    #[must_use]
    pub fn receivers(&self) -> usize {
        self.0.sender.receiver_count()
    }

    /// The counters now.
    #[must_use]
    pub fn totals(&self) -> Totals {
        let mut identity = [[0; 2]; 2];
        for (i, row) in identity.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                *cell = self.0.identity[i][j].load(Ordering::Relaxed);
            }
        }
        Totals { ops: self.0.ops.iter().map(|a| a.load(Ordering::Relaxed)).collect(), identity }
    }

    /// One `apply_from` call's ops (§4.2, §4.3).
    pub fn observe<'a>(&self, ops: impl Iterator<Item = FeedOp<'a>>, source: WriteSource, relay: Option<&str>, repo: &str) {
        let inner = &*self.0;
        let source = Source::from(source);
        let active = inner.active.load(Ordering::Relaxed);
        let wanted = if active { inner.wanted.load(Ordering::Relaxed) } else { 0 };
        for op in ops {
            inner.ops[slot(source, op.kind, op.outcome)].fetch_add(1, Ordering::Relaxed);
            // Unwatched, only an indexed op can make a line: for the
            // "Indexed here" backlog (second pass), on that lane's budget.
            if !active && !op.outcome.indexed() {
                continue;
            }
            // Every op is a line now: a
            // skipped, rejected, unchanged or failed one too, marked by its
            // outcome and never with text.
            let action = match (op.outcome, op.action) {
                (Outcome::ReferenceOnly, _) => LineAction::ReferenceOnly,
                (_, Action::Create) => LineAction::Created,
                (_, Action::Update) => LineAction::Updated,
                (_, Action::Delete) => LineAction::Deleted,
            };
            let text = if inner.snippets && op.outcome == Outcome::Written { op.text } else { None };
            self.offer(source, op.kind, action, op.outcome, wanted, relay, repo, text);
        }
    }

    /// An identity, account, handle or tombstone event (§4.1): counted
    /// always; a line only when Prism knew the DID and queued a refresh.
    pub fn identity(&self, kind: IdentityKind, did: &str, queued: bool, relay: Option<&str>) {
        let inner = &*self.0;
        let (row, kind, action) = match kind {
            IdentityKind::Identity | IdentityKind::Handle => (0, Kind::Identity, LineAction::Updated),
            IdentityKind::Account => (1, Kind::Account, LineAction::Updated),
            IdentityKind::Tombstone => (1, Kind::Account, LineAction::Deleted),
        };
        inner.identity[row][0].fetch_add(1, Ordering::Relaxed);
        if !queued {
            return;
        }
        inner.identity[row][1].fetch_add(1, Ordering::Relaxed);
        let wanted = if inner.active.load(Ordering::Relaxed) { inner.wanted.load(Ordering::Relaxed) } else { 0 };
        self.offer(Source::Network, kind, action, Outcome::Written, wanted, relay, did, None);
    }

    /// A line for both lanes an op may go to, each on its own bucket: the
    /// arriving lane takes any op some stream wants, the indexed lane any
    /// indexed op, wanted or not, since its ring fills for the backlog even
    /// with nobody watching. Built when either lane has a token; the
    /// snippet only with the indexed lane's. Kept in the rings of its
    /// lanes; sent only when some stream wants it.
    #[allow(clippy::too_many_arguments)]
    fn offer(&self, source: Source, kind: Kind, action: LineAction, outcome: Outcome, wanted: u64, relay: Option<&str>, did: &str, text: Option<&str>) {
        let inner = &*self.0;
        let want = wanted & wanted_bit(source.group(), kind) != 0;
        if !want && !outcome.indexed() {
            return;
        }
        let bucket = |lane: usize| &inner.buckets[(lane * GROUPS + source.group()) * KINDS + kind.index()];
        let lanes = Lanes { arriving: want && bucket(0).check().is_ok(), indexed: outcome.indexed() && bucket(1).check().is_ok() };
        if !lanes.arriving && !lanes.indexed {
            if want {
                metrics::counter!(METRIC_NOT_SHOWN, "why" => "source_rate").increment(1);
            }
            return;
        }
        #[cfg(any(test, feature = "testing"))]
        {
            inner.built.fetch_add(1, Ordering::Relaxed);
            if lanes.arriving {
                inner.built_arriving.fetch_add(1, Ordering::Relaxed);
            }
        }
        let mut line = Line {
            seq: 0,
            at: Utc::now(),
            source,
            relay: if source == Source::Network { relay.map(str::to_string) } else { None },
            action,
            kind,
            outcome,
            lanes,
            did: did.to_string(),
            text: if lanes.indexed && outcome == Outcome::Written { text.map(snippet) } else { None },
        };
        let mut rings = inner.backlog.lock().unwrap_or_else(PoisonError::into_inner);
        rings.last += 1;
        line.seq = rings.last;
        let line = Arc::new(line);
        if lanes.arriving {
            keep(&mut rings.arriving, &line);
        }
        if lanes.indexed {
            keep(&mut rings.indexed, &line);
        }
        if want {
            // No receiver is not an error: the line is dropped.
            let _ = inner.sender.send(line);
        }
    }
}

/// Test-only ops, for the stream tests: the one constructor of a
/// [`FeedOp`] outside `writer.rs` (T-F10 allows it here, under
/// `cfg(test)`).
#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing {
    use super::*;

    /// A written create of `kind`, with `text`.
    #[must_use]
    pub fn written(kind: Kind, text: Option<&str>) -> FeedOp<'_> {
        FeedOp { kind, action: Action::Create, outcome: Outcome::Written, text }
    }

    /// A create of `kind` with `outcome`. `text` stands for a record the
    /// writer would never hand over for an op it did not write: the tap
    /// must drop it anyway.
    #[must_use]
    pub fn create(kind: Kind, outcome: Outcome, text: Option<&str>) -> FeedOp<'_> {
        FeedOp { kind, action: Action::Create, outcome, text }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::testing::{create, written};
    use super::*;
    use crate::aggregations::{PurgeKind, RejectReason};
    use crate::firehose::classifier::{
        NSID_AUDIENCE, NSID_BLOCK, NSID_POST, NSID_POST_PRIVATE, classify, skip_reason,
    };

    #[test]
    fn snippets_are_cleaned_and_cut() {
        assert_eq!(snippet("a\nb\tc\u{202E}d\u{2066}e\u{7}f"), "a b cdef");
        let long = "é".repeat(150);
        let s = snippet(&long);
        assert_eq!(s.chars().count(), SNIPPET_CHARS);
        assert!(s.ends_with('…'));
        assert_eq!(snippet(&"x".repeat(100)).chars().count(), 100, "exactly 100 is not cut");
        assert!(!snippet(&"x".repeat(100)).ends_with('…'));
    }

    /// §6.3: every reject reason, skip reason and record kind has a slot;
    /// an unknown reason lands in "other".
    #[test]
    fn every_reason_and_kind_has_a_slot() {
        for r in [
            RejectReason::NotInScope,
            RejectReason::PublicOff,
            RejectReason::Purging(PurgeKind::AccountDeleted),
            RejectReason::Purging(PurgeKind::OutOfScope),
            RejectReason::Purging(PurgeKind::MemberRemoved),
            RejectReason::NoMemberSide,
        ] {
            assert_ne!(Outcome::from_reason(r.as_str()), Outcome::OtherReason, "{r:?}");
        }
        // T-MB8: Rule M's rejections land in their own slot.
        assert_eq!(Outcome::from_reason(RejectReason::NoMemberSide.as_str()), Outcome::NoMemberSide);
        assert_eq!(Outcome::NoMemberSide.slug(), "no_member_side");
        assert!(Outcome::ALL.contains(&Outcome::NoMemberSide) && Outcome::NoMemberSide.is_reason());
        for (nsid, rkey) in [("app.bsky.feed.generator", "3k"), ("tools.kryphocron.feed.postPublic", "3k")] {
            let reason = skip_reason(classify(nsid, rkey)).expect("skipped");
            assert_ne!(Outcome::from_reason(reason), Outcome::OtherReason, "{reason}");
        }
        assert_eq!(Outcome::from_reason("something new"), Outcome::OtherReason);
        for k in [
            RecordKind::Post,
            RecordKind::Like,
            RecordKind::Repost,
            RecordKind::Follow,
            RecordKind::Block,
            RecordKind::Profile,
            RecordKind::PrivatePost,
            RecordKind::PrivateGate,
            RecordKind::PublicRootGate,
        ] {
            assert_ne!(Kind::from_record_kind(k), Kind::Other, "{k:?}");
        }
        for nsid in [
            "app.bsky.graph.list",
            "app.bsky.graph.listitem",
            "app.bsky.graph.listblock",
            "app.bsky.graph.referencelistoptout",
            "app.bsky.graph.starterpack",
            "app.bsky.feed.threadgate",
            "app.bsky.feed.postgate",
            "app.nearhorizon.poll.post",
        ] {
            assert_ne!(Kind::from_class(classify(nsid, "3k")), Kind::Other, "{nsid}");
        }
        for nsid in ["app.bsky.labeler.service", "app.bsky.actor.status", "app.bsky.actor.profile"] {
            assert_ne!(Kind::from_class(classify(nsid, "self")), Kind::Other, "{nsid}");
        }
        assert_eq!(Kind::from_class(classify(NSID_POST, "3k")), Kind::Post);
        assert_eq!(Kind::from_class(classify(NSID_BLOCK, "3k")), Kind::Block);
        assert_eq!(Kind::from_class(classify(NSID_POST_PRIVATE, "3k")), Kind::PrivatePost);
        // Audiences are held here, not ingested (private-audiences design):
        // a repository copy is skipped.
        assert_eq!(Kind::from_class(classify(NSID_AUDIENCE, "3k")), Kind::Other);
        // Private blocks are skipped, not indexed.
        assert_eq!(Kind::from_class(classify("tools.kryphocron.graph.block", "3k")), Kind::Other);
        // Table order matches the indexes, and slugs are distinct.
        for (i, k) in Kind::ALL.iter().enumerate() {
            assert_eq!(k.index(), i);
        }
        for (i, o) in Outcome::ALL.iter().enumerate() {
            assert_eq!(o.index(), i);
        }
        let mut slugs: Vec<&str> = Kind::ALL.iter().map(|k| k.slug()).collect();
        slugs.sort_unstable();
        slugs.dedup();
        assert_eq!(slugs.len(), KINDS);
    }

    /// §6.2: no kind slug can match the image build's private-table check.
    #[test]
    fn slugs_stay_clear_of_the_private_table_check() {
        for k in Kind::ALL {
            assert!(!k.slug().contains('_'), "{}", k.slug());
        }
    }

    /// T-F2: `observe` is a plain function; a receiver that never reads
    /// costs nothing but its own lag. 100 000 calls from two tasks finish
    /// within a second, and the idle receiver's next read is `Lagged`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn t_f2_a_slow_receiver_drops_and_never_blocks() {
        let tap = FeedTap::new(true);
        let mut idle = tap.subscribe();
        tap.set_wanted(WANT_ALL);
        let started = Instant::now();
        let tasks: Vec<_> = (0..2)
            .map(|t| {
                let tap = tap.clone();
                tokio::spawn(async move {
                    for i in 0..50_000 {
                        let kind = Kind::ALL[(i + t) % KINDS];
                        let source = if i % 2 == 0 { WriteSource::Firehose } else { WriteSource::Backfill };
                        tap.observe(std::iter::once(written(kind, Some("text"))), source, Some("bsky"), "did:plc:a");
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.expect("task");
        }
        assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
        let built = tap.lines_built();
        assert!(built > BROADCAST_CAPACITY as u64, "every bucket's burst at least: {built}");
        assert!(built <= (LANES * GROUPS * KINDS) as u64 * u64::from(BUCKET_PER_SEC) * 3, "the buckets bound the lines: {built}");
        assert!(matches!(idle.try_recv(), Err(broadcast::error::TryRecvError::Lagged(_))));
        assert_eq!(tap.totals().outcome(Outcome::Written), 100_000, "every op counted");
    }

    /// T-F1 (unit part, second pass): with no stream open, nothing is sent
    /// and no firehose line is built; indexed ops make lines for the
    /// "Indexed here" backlog only, bounded by that lane's buckets.
    #[test]
    fn nothing_is_built_without_a_stream() {
        let tap = FeedTap::new(true);
        for i in 0..10_000 {
            tap.observe(std::iter::once(written(Kind::ALL[i % KINDS], Some("x"))), WriteSource::Firehose, None, "did:plc:a");
            tap.observe(std::iter::once(create(Kind::Like, Outcome::NotInScope, Some("secret"))), WriteSource::Firehose, None, "did:plc:a");
        }
        assert_eq!(tap.arriving_built(), 0, "no firehose line without a stream");
        assert!(tap.lines_built() <= (GROUPS * KINDS) as u64 * u64::from(BUCKET_PER_SEC) * 2, "the indexed lane's buckets bound it: {}", tap.lines_built());
        assert_eq!(tap.receivers(), 0);
        assert_eq!(tap.totals().indexed(), 10_000);
        assert_eq!(tap.totals().skipped(), 10_000);
        let backlog = tap.backlog(Utc::now());
        assert!(backlog.arriving.is_empty());
        assert_eq!(backlog.indexed.len(), BACKLOG_LINES, "the indexed ring is kept full");
        assert!(backlog.indexed.iter().all(|l| l.lanes.indexed && !l.lanes.arriving && l.outcome == Outcome::Written));
        assert!(backlog.indexed.windows(2).all(|w| w[0].seq < w[1].seq), "oldest first");
        assert_eq!(backlog.last, tap.lines_built());
    }

    /// The backlog (second pass): the firehose ring fills only while a
    /// stream is open and keeps its lines after; lines past
    /// [`BACKLOG_MAX_AGE`] are not handed out; a line that was not indexed
    /// has no text.
    #[test]
    fn the_backlog_keeps_the_newest_and_drops_the_old() {
        let tap = FeedTap::new(true);
        tap.set_wanted(WANT_ALL);
        for outcome in [Outcome::Written, Outcome::NotInScope, Outcome::Unchanged] {
            tap.observe(std::iter::once(create(Kind::Post, outcome, Some("some text"))), WriteSource::Firehose, Some("bsky"), "did:plc:a");
        }
        tap.set_wanted(0);
        tap.observe(std::iter::once(create(Kind::Post, Outcome::PublicOff, Some("unseen"))), WriteSource::Firehose, None, "did:plc:a");
        let now = Utc::now();
        let b = tap.backlog(now);
        assert_eq!(b.arriving.iter().map(|l| l.outcome).collect::<Vec<_>>(), [Outcome::Written, Outcome::NotInScope, Outcome::Unchanged], "kept after the stream closed");
        assert_eq!(b.indexed.len(), 1);
        assert_eq!(b.indexed[0].text.as_deref(), Some("some text"));
        assert!(b.arriving.iter().filter(|l| !l.outcome.indexed()).all(|l| l.text.is_none()));
        // Fifteen minutes on, nothing is handed out; the numbers stand.
        let later = tap.backlog(now + chrono::Duration::minutes(16));
        assert!(later.arriving.is_empty() && later.indexed.is_empty());
        assert_eq!(later.last, b.last);
        // The ring keeps the newest.
        tap.set_wanted(WANT_ALL);
        for i in 0..(BACKLOG_LINES + 5) {
            tap.observe(std::iter::once(written(Kind::ALL[i % KINDS], None)), WriteSource::Backfill, None, "did:plc:b");
        }
        let b = tap.backlog(Utc::now());
        assert_eq!((b.arriving.len(), b.indexed.len()), (BACKLOG_LINES, BACKLOG_LINES));
        assert_eq!(b.arriving.last().map(|l| l.seq), Some(b.last));
    }

    /// Arriving events: a skipped,
    /// unchanged or failed op is a line on the arriving lane alone, marked
    /// by its outcome and never with text; a written post is on both lanes,
    /// with its snippet.
    #[test]
    fn every_op_is_a_line_and_only_indexed_ones_carry_text() {
        let tap = FeedTap::new(true);
        let mut rx = tap.subscribe();
        tap.set_wanted(WANT_ALL);
        for outcome in Outcome::ALL {
            tap.observe(std::iter::once(create(Kind::Post, outcome, Some("secret text"))), WriteSource::Firehose, Some("bsky"), "did:plc:a");
        }
        let mut seen = Vec::new();
        while let Ok(line) = rx.try_recv() {
            assert_eq!(line.lanes.indexed, line.outcome.indexed(), "{line:?}");
            assert!(line.lanes.arriving, "{line:?}");
            if line.outcome == Outcome::Written {
                assert_eq!(line.text.as_deref(), Some("secret text"));
            } else {
                assert!(line.text.is_none(), "{line:?}");
            }
            seen.push(line.outcome);
        }
        assert_eq!(seen, Outcome::ALL, "one line per op, unchanged ones too");
    }

    /// Each lane has its own budget: a flood of skipped likes spends the
    /// arriving lane's tokens and never the indexed lane's.
    #[test]
    fn a_skipped_flood_does_not_crowd_out_indexed_lines() {
        let tap = FeedTap::new(false);
        let mut rx = tap.subscribe();
        tap.set_wanted(WANT_ALL);
        for _ in 0..5_000 {
            tap.observe(std::iter::once(create(Kind::Like, Outcome::NotInScope, None)), WriteSource::Firehose, None, "did:plc:a");
        }
        for _ in 0..20 {
            tap.observe(std::iter::once(written(Kind::Like, None)), WriteSource::Firehose, None, "did:plc:a");
        }
        let (mut skipped, mut indexed) = (0, 0);
        while let Ok(line) = rx.try_recv() {
            if line.lanes.indexed {
                indexed += 1;
            } else {
                skipped += 1;
            }
        }
        assert_eq!(indexed, 20, "every indexed like reaches the indexed lane");
        assert!(skipped <= u64::from(BUCKET_PER_SEC) * 2, "the arriving lane is sampled: {skipped}");
    }

    fn rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                rs_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }

    /// T-F10: the tap sits below the admin UI, `FeedOp`'s one content field
    /// is the snippet, and only `writer.rs` builds a `FeedOp` (and this
    /// file's test helper).
    #[test]
    fn t_f10_layering() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let me = std::fs::read_to_string(src.join("firehose/feed.rs")).expect("feed.rs");
        assert!(!me.contains(&format!("crate::{}", "admin")) && !me.contains(&format!("super::super::{}", "admin")));
        // The struct's fields: one may borrow text, and it is `text`.
        let def = &me[me.find("pub struct FeedOp<'a> {").expect("definition")..];
        let def = &def[..def.find('}').expect("end")];
        let fields: Vec<(&str, &str)> = def
            .lines()
            .skip(1)
            .filter_map(|l| l.trim().strip_prefix("pub ")?.split_once(": "))
            .collect();
        assert_eq!(fields.iter().map(|(n, _)| *n).collect::<Vec<_>>(), ["kind", "action", "outcome", "text"]);
        assert!(fields.iter().all(|(n, t)| (*n == "text") == t.contains("str")), "{fields:?}");
        // Constructors.
        let literal = format!("{} {{", "FeedOp");
        let testing_at = me.find("pub(crate) mod testing {").expect("testing module");
        let mut files = Vec::new();
        rs_files(&src, &mut files);
        let mut writer_builds = 0;
        for file in files {
            let text = std::fs::read_to_string(&file).expect("read");
            for (at, _) in text.match_indices(&literal) {
                let name = file.strip_prefix(&src).expect("under src").to_string_lossy().replace('\\', "/");
                match name.as_str() {
                    "firehose/writer.rs" => writer_builds += 1,
                    "firehose/feed.rs" => assert!(at > testing_at, "feed.rs builds a FeedOp outside its test helper"),
                    other => panic!("{other} builds a FeedOp"),
                }
            }
        }
        assert_eq!(writer_builds, 1, "feed_view is the one constructor");
    }

    /// §4.3: an unwanted kind spends no token of a wanted one.
    #[test]
    fn unwanted_kinds_spend_no_tokens() {
        let tap = FeedTap::new(false);
        let mut rx = tap.subscribe();
        tap.set_wanted(wanted_bit(0, Kind::Block));
        for _ in 0..5_000 {
            tap.observe(std::iter::once(written(Kind::Like, None)), WriteSource::Firehose, None, "did:plc:a");
        }
        for _ in 0..20 {
            tap.observe(std::iter::once(written(Kind::Block, None)), WriteSource::Firehose, None, "did:plc:a");
        }
        // Another group's blocks are not wanted either.
        tap.observe(std::iter::once(written(Kind::Block, None)), WriteSource::Backfill, None, "did:plc:a");
        let mut got = 0;
        while let Ok(line) = rx.try_recv() {
            assert_eq!((line.kind, line.source), (Kind::Block, Source::Network));
            got += 1;
        }
        assert_eq!(got, 20);
    }
}
