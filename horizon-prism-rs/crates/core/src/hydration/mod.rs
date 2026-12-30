//! Public hydration (design-v2 §7.1, §7.2, §7.5, §8.6, §9.6): view assembly
//! for `app.bsky.*`.
//!
//! - Everything is built from public tables, Constellation data and (from
//!   item 7) normalized upstream views, and emitted as [`PublicEmit`].
//! - Every read path runs the §7.10 moderation gate before consulting any
//!   source.
//! - Viewer state is computed only for ready community members (§7.5); for
//!   anyone else `viewer` is `{}`. Blocks come from `blocks` only.
//! - Counts follow §9.6: synchronous Constellation enrichment for
//!   single-object views, cached values plus `cc:refresh` for lists.

pub mod activity_subscriptions;
pub mod bookmarks;
pub mod drafts;
pub mod actor;
pub mod cache;
pub mod embeds;
pub mod emit;
pub mod feed;
pub mod graph;
pub mod hint;
pub mod identity;
pub mod interactions;
pub mod labelers;
pub mod labels;
pub mod lens;
pub mod list_mutes;
pub mod lists;
pub mod normalize;
pub mod notification_prefs;
pub mod notifications;
pub mod private_context;
pub mod profile_refresh;
pub mod refract;
pub mod relationships;
pub mod repo;
pub mod search;
pub mod starter_packs;
pub mod suggestions;
pub mod thread;
pub mod thread_v2;
pub mod trends;
pub mod upstream;
#[cfg(test)]
mod compact_notify_tests;
#[cfg(test)]
mod extra_labels_tests;
#[cfg(test)]
mod interactions_tests;
#[cfg(test)]
mod compact_ref_tests;
#[cfg(test)]
mod profile_refresh_tests;
#[cfg(test)]
mod row_filter_tests;
#[cfg(test)]
mod viewer_private_tests;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, SecondsFormat, Utc};
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use sqlx::PgPool;

pub use cache::ReadCache;
pub use emit::PublicEmit;
pub use private_context::HydrationContext;
pub use profile_refresh::{ProfileDrain, ProfileQueue, Tiers};
pub use upstream::{NoUpstream, UpstreamSource};

use crate::aggregations::ScopeState;
use crate::aggregations::counts::{self, Counts, Freshness};
use crate::config::{CountsConfig, CountsSource, ThreadConfig};
use crate::db::locks::uri_author;
use crate::farsight::Farsight;
use crate::microcosm::ConstellationClient;
use crate::subscriptions::applier::Applier;
use crate::subscriptions::references::Budget;
use crate::xrpc::pools::{Exhausted, Requester, SharedBucket};

/// Placeholder handle for DIDs without a verified handle (ATProto convention).
pub const INVALID_HANDLE: &str = "handle.invalid";
/// Synchronous enrichment: per-call timeout, concurrency, request budget (§9.6).
pub const SYNC_TIMEOUT: Duration = Duration::from_millis(800);
pub const SYNC_CONCURRENCY: usize = 8;
pub const SYNC_BUDGET: Duration = Duration::from_secs(1);

/// A hydration failure: always a server error.
#[derive(Debug, thiserror::Error)]
pub enum HydrationError {
    #[error("database: {0}")]
    Db(#[from] sqlx::Error),
    /// A listing had no upstream budget before it produced anything
    /// (design-v3 §II-8.3): `429 RateLimitExceeded`, never an empty page.
    #[error("no upstream budget for this request")]
    NoBudget(Exhausted),
    /// What the request needs from another server could not be had now,
    /// and nothing shows it is absent: `502 UpstreamFailure`.
    #[error("an upstream lookup could not be completed")]
    Upstream,
}

/// A lexicon-level failure a handler returns as a 400.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewError {
    pub error: &'static str,
    pub message: String,
    /// `retryAfter` for an error that names one (`Reindexing`).
    pub retry_after: Option<u64>,
}

impl ViewError {
    pub fn new(error: &'static str, message: impl Into<String>) -> Self {
        Self {
            error,
            message: message.into(),
            retry_after: None,
        }
    }

    /// `NotReady` for `did`, or `Reindexing` when its readiness was cleared
    /// after it was first set (degraded-mode design §3.5): the view-error
    /// sites' own readiness answer.
    pub(crate) async fn not_ready_for(pool: &PgPool, did: Option<&str>, reindex_retry_secs: u64) -> Result<Self, sqlx::Error> {
        let reindexing = match did {
            Some(did) => sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM members WHERE did = $1 AND ready_at IS NULL AND first_ready_at IS NOT NULL)",
            )
            .bind(did)
            .fetch_one(pool)
            .await?,
            None => false,
        };
        Ok(if reindexing {
            Self {
                error: crate::xrpc::errors::REINDEXING,
                message: "Account re-indexing after an interruption; try again".into(),
                retry_after: Some(reindex_retry_secs),
            }
        } else {
            Self::new("NotReady", "Account indexing in progress")
        })
    }
}

/// A handler outcome from hydration.
pub type ViewResult<T> = Result<Result<PublicEmit<T>, ViewError>, HydrationError>;

/// Who is asking (§7.5).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Viewer {
    /// The authenticated caller, if any.
    pub did: Option<String>,
    /// Viewer state is hydrated only for ready members.
    pub hydrate: bool,
}

impl Viewer {
    #[must_use]
    pub fn anonymous() -> Self {
        Self::default()
    }

    /// The DID to hydrate viewer state for, if any.
    #[must_use]
    pub fn state_did(&self) -> Option<&str> {
        if self.hydrate { self.did.as_deref() } else { None }
    }
}

/// Count mode for a view (§9.6).
#[derive(Debug, Clone, Copy)]
pub enum CountMode {
    /// Single-object views: fetch synchronously within the request budget.
    Sync { started: Instant },
    /// List views: cached rows only; misses are enqueued.
    List,
    /// Viewer-private listings (bookmarks): cached rows only, and nothing
    /// is enqueued, so the read leaves no trace in shared state.
    Quiet,
}

/// Static hydration settings.
#[derive(Debug, Clone)]
pub struct HydrationConfig {
    /// `did:web:<host>`: the `src` of local labels (§7.8).
    pub labeler_did: String,
    pub counts: CountsConfig,
    pub thread: ThreadConfig,
    /// `thread_mutes.max_per_actor`.
    pub thread_mutes_max: u32,
    /// `activity_subscriptions.max_per_actor`.
    pub activity_subscriptions_max: u32,
    /// `bookmarks.max_per_actor`.
    pub bookmarks_max: u32,
    /// `bookmarks.emit_count`.
    pub bookmarks_emit_count: crate::config::BookmarkCount,
    /// `bookmarks.count_floor`.
    pub bookmarks_count_floor: u32,
    /// `[video]`: how public posts' video embeds' views are built (private
    /// posting, Addendum A). A private post's video always plays from the
    /// author's PDS (private-video-pds design); the private tier never reads
    /// this.
    pub video: crate::config::VideoConfig,
    /// `drafts.max_per_actor`.
    pub drafts_max: u32,
    /// `community.reindex_retry_secs` (degraded-mode design §3.5).
    pub reindex_retry_secs: u64,
    /// `drafts.max_bytes`.
    pub drafts_max_bytes: u32,
    /// `labels.query_max_patterns`.
    pub labels_query_max_patterns: u32,
    /// `labelers.get_services_max_dids`.
    pub labelers_max_dids: u32,
    /// `known_followers.scan_max_pages`.
    pub known_followers_scan_max_pages: u32,
    /// `known_followers.profile_scan_pages`.
    pub known_followers_profile_scan_pages: u32,
    /// `known_likers.scan_max_pages`.
    pub known_likers_scan_max_pages: u32,
    /// `thread_v2.max_parents`.
    pub thread_v2_max_parents: u32,
    /// `op_thread.max_walk`.
    pub op_thread_max_walk: u32,
    /// `[search]`.
    pub search: crate::config::SearchConfig,
    /// `[suggestions]`.
    pub suggestions: crate::config::SuggestionsConfig,
    /// `[trends]`. Its `descriptions` and `suggested_topics` are read from
    /// `live` instead.
    pub trends: crate::config::TrendsConfig,
    /// The settings that apply at once (admin-ui design §8.5): `[unspecced]`
    /// and the trends' texts here; Thread Lens reads its access from it too.
    pub live: crate::config::live::LiveSettings,
    /// The block-list index, when `farsight.url` is set.
    pub farsight: Option<Farsight>,
    /// A member's budget of list mutes (`lists.subscribed_max_per_member`,
    /// `lists.max_owners_per_member`).
    pub list_budget: Budget,
    /// Told when a member mutes or unmutes a list, so the list phase
    /// follows at once.
    pub list_applier: Option<Applier>,
    /// The shared bucket for request-origin Constellation calls
    /// (`microcosm.constellation_rate_per_sec`); `None` leaves them unmetered.
    pub constellation_bucket: Option<SharedBucket>,
    /// The background profile refresh queue (design-v4 §8.1), fed by the
    /// tiers of public requests.
    pub profile_queue: ProfileQueue,
}

struct Inner {
    pool: PgPool,
    scope: ScopeState,
    constellation: Option<ConstellationClient>,
    redis: Option<ConnectionManager>,
    upstream: Arc<dyn UpstreamSource>,
    cache: ReadCache,
    /// The suggestion pools and their per-viewer caches (§7.1).
    suggestions: suggestions::State,
    /// The trend snapshots (§7.4, §7.5).
    trends: trends::State,
    cfg: HydrationConfig,
    /// `moderation.label_service`: its labels go on every public view.
    label_service: Option<String>,
    /// Umbrae labelers' labels, while Umbrae runs: added for a marked
    /// request's viewer only, never cached.
    extra_labels: std::sync::OnceLock<std::sync::Arc<dyn ExtraLabels>>,
    /// Verification badges; used while `verification.enabled` is on.
    verification: std::sync::OnceLock<crate::verification::Verification>,
}

tokio::task_local! {
    /// The viewer of a request the Umbrae marker layer marked (a ready
    /// member's direct call): only inside it are Umbrae labels added. Work
    /// spawned from the request does not inherit it.
    pub static EXTRA_LABELS_VIEWER: String;
}

/// Labels added to a marked request's views (Umbrae labelers').
#[async_trait::async_trait]
pub trait ExtraLabels: Send + Sync {
    async fn labels(&self, viewer: &str, subjects: &[String]) -> HashMap<String, Vec<Value>>;
}

/// The hydrator. Cheap to clone.
#[derive(Clone)]
pub struct Hydrator {
    inner: Arc<Inner>,
}

/// One `actors` row joined with `actor_counts`, its CIDs as text and its
/// profile record decoded.
#[derive(Debug, Clone)]
pub struct ActorRow {
    pub did: String,
    pub handle: Option<String>,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub avatar_cid: Option<String>,
    pub banner_cid: Option<String>,
    pub pds_endpoint: Option<String>,
    pub indexed_at: DateTime<Utc>,
    pub profile_record: Option<Value>,
    pub pronouns: Option<String>,
    pub website: Option<String>,
    pub joined_via_starter_pack_uri: Option<String>,
    pub followers_count: Option<i32>,
    pub follows_count: Option<i32>,
    pub posts_count: Option<i32>,
}

/// An `actors` row as read, before its CIDs and record are decoded.
#[derive(sqlx::FromRow)]
struct StoredActorRow {
    did: String,
    handle: Option<String>,
    display_name: Option<String>,
    description: Option<String>,
    avatar_cid: Option<Vec<u8>>,
    banner_cid: Option<Vec<u8>>,
    pds_endpoint: Option<String>,
    indexed_at: DateTime<Utc>,
    profile_record: Option<Vec<u8>>,
    pronouns: Option<String>,
    website: Option<String>,
    joined_via_starter_pack_uri: Option<String>,
    followers_count: Option<i32>,
    follows_count: Option<i32>,
    posts_count: Option<i32>,
}

/// One `posts` row joined with `post_counts`, its record decoded.
#[derive(Debug, Clone)]
pub struct PostRow {
    pub uri: String,
    pub author_did: String,
    pub cid: String,
    pub record: Value,
    pub embed: Option<Value>,
    pub reply_parent_uri: Option<String>,
    pub reply_root_uri: Option<String>,
    pub quote_uri: Option<String>,
    pub created_at: DateTime<Utc>,
    pub indexed_at: DateTime<Utc>,
    pub like_count: Option<i32>,
    pub repost_count: Option<i32>,
    pub reply_count: Option<i32>,
    pub quote_count: Option<i32>,
}

/// A `posts` row as read, before its record is decoded.
#[derive(sqlx::FromRow)]
struct StoredPostRow {
    uri: String,
    author_did: String,
    cid: Vec<u8>,
    record: Vec<u8>,
    reply_parent_uri: Option<String>,
    reply_root_uri: Option<String>,
    quote_uri: Option<String>,
    created_at: DateTime<Utc>,
    indexed_at: DateTime<Utc>,
    like_count: Option<i32>,
    repost_count: Option<i32>,
    reply_count: Option<i32>,
    quote_count: Option<i32>,
}

/// Blocks a request knows beyond what local rows show (design-v3
/// §5.15.12). Thread Lens judges every author with Farsight's help and
/// supplies the result here, so that every view built for the request
/// (profiles, posts, embeds, upstream views) applies the same blocks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KnownBlocks {
    /// Authors the viewer blocks.
    pub by_viewer: HashSet<String>,
    /// Authors that block the viewer.
    pub of_viewer: HashSet<String>,
    /// Authors a Refract visitor's Farsight rounds left unanswered (refract
    /// design §7.1): treated as blocked, with no viewer field. Thread Lens
    /// never fills it.
    pub unanswered: HashSet<String>,
}

tokio::task_local! {
    static KNOWN_BLOCKS: Arc<KnownBlocks>;
}

/// Run `work` with `blocks` applied by every `actor_viewer` call it makes.
pub async fn with_known_blocks<F: std::future::Future>(blocks: Arc<KnownBlocks>, work: F) -> F::Output {
    KNOWN_BLOCKS.scope(blocks, work).await
}

fn known_blocks() -> Option<Arc<KnownBlocks>> {
    KNOWN_BLOCKS.try_with(Arc::clone).ok()
}

/// Add the blocks the request itself knows (Thread Lens, §5.15.12) to
/// `out`, for those of `dids` that are not `me`. The direction is the one
/// the request found, not a guess from which source spoke. Outside
/// [`with_known_blocks`] this does nothing.
///
/// Both sets are filled for every caller. `blocked_by` is emitted as
/// `viewer.blockedBy`. `blocking_unrecorded` emits no field, and is what
/// makes a view treat the author as blocked by the viewer.
fn apply_known_blocks(out: &mut ActorViewer, me: &str, dids: &[String]) {
    let Some(known) = known_blocks() else {
        return;
    };
    for did in dids.iter().filter(|did| did.as_str() != me) {
        if known.of_viewer.contains(did) {
            out.blocked_by.insert(did.clone());
        }
        if (known.by_viewer.contains(did) || known.unanswered.contains(did)) && !out.blocking.contains_key(did) {
            out.blocking_unrecorded.insert(did.clone());
        }
    }
}

/// A locally servable list, for a `listViewBasic`: uri, cid, purpose,
/// record, indexed time, and its creator's PDS.
type LocalListRow = (String, Vec<u8>, String, Vec<u8>, DateTime<Utc>, Option<String>);

/// When a list reference `r` to the list row `l` **applies** (design-v3
/// §4.3 "Effective references", "List purpose"): it is admitted, a sync
/// has served it, its list is active, and the list is a moderation list.
/// A reference past the member's budget, not yet synced, or to any other
/// kind of list has no effect on any view.
pub(crate) const APPLIES: &str =
    "r.admitted AND r.effective AND l.state = 'active' AND l.purpose = 'app.bsky.graph.defs#modlist'";

/// [`APPLIES`] for the reference alias `r` and the list alias `l` given, for
/// a statement whose outer aliases would capture the usual ones (the private
/// tier's `blocked`). `applies_as("r", "l")` is [`APPLIES`].
pub(crate) fn applies_as(r: &str, l: &str) -> String {
    format!("{r}.admitted AND {r}.effective AND {l}.state = 'active' AND {l}.purpose = 'app.bsky.graph.defs#modlist'")
}

/// Viewer relationships to actors (§7.5).
#[derive(Debug, Clone, Default)]
pub struct ActorViewer {
    pub following: HashMap<String, String>,
    pub followed_by: HashMap<String, String>,
    pub blocking: HashMap<String, String>,
    pub blocked_by: HashSet<String>,
    /// Subjects the viewer blocks by a block this AppView holds no record
    /// of (one Farsight reported). It applies as a block; `viewer.blocking`
    /// needs a record URI and is not emitted for it.
    pub blocking_unrecorded: HashSet<String>,
    /// Subjects that are fully muted: by a `full` direct mute, or by a list
    /// mute of the viewer's that applies.
    pub muted: HashSet<String>,
    /// Subjects on a list the viewer mutes, with that list (design-v3
    /// §5.3). Only a mute that applies: admitted, synced since, and of a
    /// moderation list.
    pub muted_by_list: HashMap<String, String>,
    /// Subjects on a list the viewer blocks, with that list, under the
    /// same rule. Such a block is the viewer's own and applies outbound.
    pub blocking_by_list: HashMap<String, String>,
    /// `listViewBasic`s for the lists above that are served from local
    /// rows.
    pub list_views: HashMap<String, Value>,
    /// Subjects whose direct mute covers reposts (`reposts`,
    /// `reposts_and_quotes`).
    pub muted_reposts: HashSet<String>,
    /// Subjects whose direct mute covers quote posts (`quotes`,
    /// `reposts_and_quotes`).
    pub muted_quotes: HashSet<String>,
    /// Subjects the viewer has an activity subscription to: `(post, reply)`.
    pub subscribed: HashMap<String, (bool, bool)>,
}

impl ActorViewer {
    /// Set every block aside: none applies and none is shown. For a
    /// request that reads as though no account had blocked any other
    /// (`Requester::without_blocks`). Mutes and follows stay.
    pub fn set_blocks_aside(&mut self) {
        self.blocking.clear();
        self.blocked_by.clear();
        self.blocking_unrecorded.clear();
        self.blocking_by_list.clear();
    }

    /// The lexicon `viewerState` for one actor. `muted` is the full mute;
    /// the scoped flags are emitted only when it is false (design-v3 §5.3,
    /// "Viewer mute flags"). A list mute that applies sets `muted` too,
    /// and names its list whatever the direct mute's scope.
    #[must_use]
    pub fn view(&self, did: &str) -> Value {
        let mut v = serde_json::Map::new();
        let muted = self.muted.contains(did);
        v.insert("muted".into(), json!(muted));
        for (field, by_list) in [("mutedByList", &self.muted_by_list), ("blockingByList", &self.blocking_by_list)] {
            if let Some(view) = by_list.get(did).and_then(|list| self.list_views.get(list)) {
                v.insert(field.into(), view.clone());
            }
        }
        if !muted && self.muted_reposts.contains(did) {
            v.insert("mutedOnlyReposts".into(), json!(true));
        }
        if !muted && self.muted_quotes.contains(did) {
            v.insert("mutedOnlyQuoteposts".into(), json!(true));
        }
        v.insert("blockedBy".into(), json!(self.blocked_by.contains(did)));
        if let Some(u) = self.blocking.get(did) {
            v.insert("blocking".into(), json!(u));
        }
        if let Some(u) = self.following.get(did) {
            v.insert("following".into(), json!(u));
        }
        if let Some(u) = self.followed_by.get(did) {
            v.insert("followedBy".into(), json!(u));
        }
        if let Some((post, reply)) = self.subscribed.get(did) {
            v.insert("activitySubscription".into(), json!({"post": post, "reply": reply}));
        }
        Value::Object(v)
    }

    /// A block in either direction: a direct one, an inbound list block,
    /// or the viewer's own list block that applies.
    #[must_use]
    pub fn blocked_either_way(&self, did: &str) -> bool {
        self.blocking.contains_key(did)
            || self.blocked_by.contains(did)
            || self.blocking_by_list.contains_key(did)
            || self.blocking_unrecorded.contains(did)
    }
}

/// The gate verdicts `normalized` computed over every post and account an
/// upstream view names, and the accounts the viewer blocks or is blocked
/// by (refract design §7.2 "Array callers"). A caller that returns a
/// normalized array filters it with these, with no second gate call.
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct Gates {
    pub map: HashMap<String, crate::moderation::Gate>,
    pub blocked: HashSet<String>,
}

impl Gates {
    /// The gate of `subject` (visible when not named).
    #[must_use]
    pub fn gate(&self, subject: &str) -> crate::moderation::Gate {
        self.map.get(subject).copied().unwrap_or(crate::moderation::Gate::Visible)
    }

    /// Visible in lists and threads.
    #[must_use]
    pub fn listable(&self, subject: &str) -> bool {
        self.gate(subject).listable()
    }

    /// Hidden by the gate.
    #[must_use]
    pub fn hidden(&self, subject: &str) -> bool {
        self.gate(subject).is_hidden()
    }

    /// The viewer blocks `did` or is blocked by it.
    #[must_use]
    pub fn blocked(&self, did: &str) -> bool {
        self.blocked.contains(did)
    }

    /// Whether a `feedViewPost` stays: its post listable and not by a
    /// blocked author, and its repost's author not hidden.
    #[must_use]
    pub fn keeps_feed_item(&self, item: &Value) -> bool {
        let uri = item.pointer("/post/uri").and_then(Value::as_str).unwrap_or_default();
        let author = uri_author(uri).unwrap_or_default();
        let by = item.pointer("/reason/by/did").and_then(Value::as_str);
        self.listable(uri) && !self.blocked(author) && !by.is_some_and(|d| self.hidden(d))
    }
}

/// Timestamps as ATProto datetimes.
#[must_use]
pub fn ts(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// A blob URL served by the author's PDS (`com.atproto.sync.getBlob`).
#[must_use]
pub fn blob_url(pds: Option<&str>, did: &str, cid: &str) -> Option<String> {
    let pds = pds?.trim_end_matches('/');
    Some(format!("{pds}/xrpc/com.atproto.sync.getBlob?did={did}&cid={cid}"))
}

impl Hydrator {
    #[must_use]
    pub fn new(
        pool: PgPool,
        scope: ScopeState,
        constellation: Option<ConstellationClient>,
        redis: Option<ConnectionManager>,
        upstream: Arc<dyn UpstreamSource>,
        cache: ReadCache,
        cfg: HydrationConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                pool,
                scope,
                constellation,
                redis,
                upstream,
                cache,
                suggestions: suggestions::State::new(&cfg.suggestions),
                trends: trends::State::default(),
                cfg,
                label_service: None,
                extra_labels: std::sync::OnceLock::new(),
                verification: std::sync::OnceLock::new(),
            }),
        }
    }

    /// Put the label service's labels on every public view, and the other
    /// public moderation services' when a request names them. Called on a
    /// hydrator not yet cloned.
    /// Add Umbrae labelers' labels to marked requests' views. Set once.
    pub fn set_extra_labels(&self, extra: std::sync::Arc<dyn ExtraLabels>) {
        let _ = self.inner.extra_labels.set(extra);
    }

    /// Verification badges, when set (whether on or off).
    #[must_use]
    pub fn verification(&self) -> Option<&crate::verification::Verification> {
        self.inner.verification.get()
    }

    /// Fill `verification` and `badges` on profile views. Set once.
    pub fn set_verification(&self, verification: crate::verification::Verification) {
        let _ = self.inner.verification.set(verification);
    }

    /// The `verification` and `badges` fields of `dids`, from the stored
    /// rows of verifiers not taken down, against each subject's current
    /// handle and display name (`current`). `None` while
    /// `verification.enabled` is off.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn verification_fields(&self, dids: &[String], current: impl Fn(&str) -> (Option<String>, Option<String>)) -> Result<Option<HashMap<String, crate::verification::Fields>>, sqlx::Error> {
        let Some(v) = self.inner.verification.get().filter(|v| v.enabled()) else {
            return Ok(None);
        };
        let takedowns = self.scope().takedowns();
        let wanted: Vec<String> = dids.iter().filter(|d| !takedowns.refuses(d)).cloned().collect();
        let rows = v.rows_for(&wanted).await?;
        let trusted = v.trusted();
        let mut out = HashMap::new();
        for did in &wanted {
            let kept: Vec<crate::verification::Row> = rows.get(did).map(|r| r.iter().filter(|r| !takedowns.refuses(&r.issuer)).cloned().collect()).unwrap_or_default();
            let (handle, name) = current(did);
            if let Some(f) = crate::verification::fields(did, handle.as_deref(), name.as_deref(), &kept, &trusted) {
                out.insert(did.clone(), f);
            }
        }
        Ok(Some(out))
    }

    #[must_use]
    pub fn with_label_service(mut self, did: Option<String>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.label_service = did;
        }
        self
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.inner.pool
    }

    /// The settings that apply at once (admin-ui design §8.5).
    #[must_use]
    pub fn live(&self) -> &crate::config::live::LiveSettings {
        &self.inner.cfg.live
    }

    #[must_use]
    pub fn scope(&self) -> &ScopeState {
        &self.inner.scope
    }

    /// The DID Prism's own labels carry as `src`.
    #[must_use]
    pub fn labeler_did(&self) -> &str {
        &self.inner.cfg.labeler_did
    }

    /// `labelers.get_services_max_dids`: the most DIDs one `getServices`
    /// asks for.
    #[must_use]
    pub fn labelers_max_dids(&self) -> usize {
        usize::try_from(self.inner.cfg.labelers_max_dids).unwrap_or(usize::MAX)
    }

    /// `community.reindex_retry_secs`.
    #[must_use]
    pub fn reindex_retry_secs(&self) -> u64 {
        self.inner.cfg.reindex_retry_secs
    }

    /// `bookmarks.max_per_actor`: the private tier counts its own bookmarks
    /// against the same value (private posting C-12).
    #[must_use]
    pub fn bookmarks_max(&self) -> u32 {
        self.inner.cfg.bookmarks_max
    }

    fn constellation(&self) -> Option<&ConstellationClient> {
        if self.inner.cfg.counts.public_source == CountsSource::Local {
            None
        } else {
            self.inner.constellation.as_ref()
        }
    }

    fn backlinks(&self) -> Option<&ConstellationClient> {
        self.inner.constellation.as_ref()
    }

    fn constellation_bucket(&self) -> Option<&SharedBucket> {
        self.inner.cfg.constellation_bucket.as_ref()
    }

    /// Charge one request-origin Constellation listing call to `req`.
    pub(super) fn draw_constellation(&self, req: &Requester) -> Result<(), Exhausted> {
        self.constellation_bucket().map_or(Ok(()), |b| req.try_draw(b))
    }

    /// The block-list index, when one is configured.
    #[must_use]
    pub fn farsight(&self) -> Option<&Farsight> {
        self.inner.cfg.farsight.as_ref()
    }

    fn upstream(&self) -> &dyn UpstreamSource {
        self.inner.upstream.as_ref()
    }

    fn cache(&self) -> &ReadCache {
        &self.inner.cache
    }

    /// The viewer for an authenticated (or anonymous) caller: state is
    /// hydrated only for a member with `ready_at` set (§7.5).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn viewer(&self, caller: Option<&str>) -> Result<Viewer, sqlx::Error> {
        let Some(did) = caller else {
            return Ok(Viewer::anonymous());
        };
        let ready: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1 AND ready_at IS NOT NULL)")
            .bind(did)
            .fetch_one(self.pool())
            .await?;
        Ok(Viewer {
            did: Some(did.to_string()),
            hydrate: ready,
        })
    }

    /// Resolve an `actor` parameter (DID or handle) to a DID, locally.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn resolve_actor(&self, req: &Requester, actor: &str) -> Result<Option<String>, sqlx::Error> {
        let actor = actor.trim().trim_start_matches('@');
        if actor.starts_with("did:") {
            return Ok(proto_blue::syntax::Did::is_valid(actor).then(|| actor.to_string()));
        }
        let local = crate::db::actors::did_of_handle(self.pool(), &actor.to_ascii_lowercase()).await?;
        // Only the row of an account in scope or a member answers; any
        // other is treated as absent, so a row kept for a private owner or
        // the author of a private reply is never observable (§11 G-9).
        let local = match local {
            Some(did) if self.in_scope_or_member(&did).await => Some(did),
            _ => None,
        };
        if local.is_some() || !proto_blue::syntax::Handle::is_valid(actor) {
            return Ok(local);
        }
        // A handle this AppView has not indexed (§6.7).
        Ok(self.upstream().resolve_handle(req, actor).await)
    }

    /// Whether a DID is an in-scope subject (§7.1).
    pub async fn in_scope(&self, did: &str) -> bool {
        self.scope().read_guard().await.in_scope(did)
    }

    /// Whether a DID's per-DID state (`actors`, `actor_counts`) may be read
    /// on a public path: it is in `scope_dids` or a member (§11 G-9). Any
    /// other DID's rows exist only because of private facts, and are
    /// treated as absent.
    pub async fn in_scope_or_member(&self, did: &str) -> bool {
        let scope = self.scope().read_guard().await;
        // Refract's R-live is public by construction (refract design §5.5).
        scope.in_scope(did) || scope.is_member(did) || scope.is_restored(did)
    }

    /// Whether every public record of `did` is stored here: the
    /// public-indexing mode is On and `did` is in S (public-indexing design
    /// §9.1). Filling is not On, so a fill in progress reads upstream.
    pub async fn stores_public_of(&self, did: &str) -> bool {
        self.stores_group_of(did, &[crate::config::FullGroup::Posts]).await
    }

    /// The own-repo rule for `groups` of `did`'s records: the community
    /// rule (the mode On and `did` in S); in breadth Full, an account
    /// outside S and the members also with a current crawl mark of each
    /// group. An account without one is moved up the crawl queue.
    pub async fn stores_group_of(&self, did: &str, groups: &[crate::config::FullGroup]) -> bool {
        let (on_demand, generation) = {
            let sets = self.scope().read_guard().await;
            if sets.own_repo_local(did) {
                return true;
            }
            let full = sets.public.breadth == crate::indexing::Breadth::Full && sets.public.mode.is_on();
            if !full || sets.full.history_cutoff || !groups.iter().all(|g| sets.full.kinds.contains(g)) {
                return false;
            }
            (sets.full.on_demand.clone(), sets.public.crawl_generation)
        };
        let dids = [did.to_string()];
        let mut local = !groups.is_empty();
        for g in groups {
            match crate::indexing::crawl::marks::marked(self.pool(), &dids, *g, generation).await {
                Ok(m) if m.contains(did) => {}
                Ok(_) => local = false,
                Err(error) => {
                    tracing::warn!(event = "full_marks_read_failed", %error, "reading crawl marks failed; reading today's source");
                    return false;
                }
            }
        }
        if !local && let Some(q) = on_demand {
            q.push(did);
        }
        local
    }

    /// Of `dids`, those whose per-DID state a public path may read: the
    /// DIDs in `scope_dids` and the members (§11 G-9, R3-143). Any other
    /// DID's rows exist only because of private facts (a private owner,
    /// the author of a private reply), and are treated as absent.
    pub(crate) async fn readable_dids(&self, dids: &[String]) -> Vec<String> {
        let (mut out, rest, kinds) = {
            let scope = self.scope().read_guard().await;
            // Refract's R-live is public by construction: an account Bluesky
            // withholds and a community serves (refract design §5.5).
            let (inside, rest): (Vec<String>, Vec<String>) =
                dids.iter().cloned().partition(|d| scope.in_scope(d) || scope.is_member(d) || scope.is_restored(d));
            let full = scope.public.breadth == crate::indexing::Breadth::Full;
            (inside, if full { rest } else { Vec::new() }, scope.full.kinds.clone())
        };
        // In full, also an account with a public record stored for its own
        // sake: a profile, or a row it authored in an enabled group's table.
        // Never the bare existence of an `actors` row. One query.
        if !rest.is_empty() {
            let tables = crate::indexing::full::authored_tables(&kinds);
            let mut arms = vec!["EXISTS (SELECT 1 FROM actors a WHERE a.id = d.id AND a.profile_rev IS NOT NULL)".to_string()];
            arms.extend(tables.iter().map(|t| format!("EXISTS (SELECT 1 FROM {t} x WHERE x.author = d.id)")));
            let sql = format!("SELECT d.did FROM dids d WHERE d.did = ANY($1) AND ({})", arms.join(" OR "));
            match sqlx::query_scalar::<_, String>(&sql).bind(&rest).fetch_all(self.pool()).await {
                Ok(found) => out.extend(found),
                Err(error) => tracing::warn!(event = "readable_dids_failed", %error, "reading which accounts full stores failed; they read as absent"),
            }
        }
        // The caller's order.
        let keep: HashSet<&String> = out.iter().collect();
        dids.iter().filter(|d| keep.contains(d)).cloned().collect()
    }

    /// Of `dids`, those whose per-DID state `req` may read: all of them in
    /// private-context hydration (§8.1, R3-179), which renders local rows
    /// whatever the DID's scope class, and otherwise
    /// [`Hydrator::readable_dids`].
    pub(crate) async fn readable_for(&self, req: &Requester, dids: &[String]) -> Vec<String> {
        if req.is_local_only() { dids.to_vec() } else { self.readable_dids(dids).await }
    }

    /// The takedown relays whose non-active statuses hide an account in an
    /// SQL read ([`crate::moderation::hidden_status_sql`]): empty outside
    /// full and under `suspended_accounts = "all"`.
    pub(crate) async fn hidden_relays(&self) -> Vec<String> {
        self.scope().hidden_relays().await
    }

    /// The moderation gate for `subjects` (§II-7.10), with `account_status`
    /// read only for the authors `req` may read (§11 G-9): any other
    /// author's status row is treated as absent, so the gate cannot reveal
    /// a private tie.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn gate_many(&self, req: &Requester, subjects: &[String]) -> Result<HashMap<String, crate::moderation::Gate>, sqlx::Error> {
        let authors: Vec<String> = subjects.iter().map(|s| uri_author(s).unwrap_or(s).to_string()).collect();
        let readable: HashSet<String> = self.readable_for(req, &authors).await.into_iter().collect();
        let snapshot = self.refract_snapshot(req).await;
        let check = req.refract_check();
        let view = crate::refract::RefractView { snapshot: &snapshot, check: &check };
        // In full, a takedown relay's suspension hides an account, unless
        // it is a member or Refract lists it.
        let (relays, members, restored) = if self.scope().public_breadth() != crate::indexing::Breadth::Full {
            (Vec::new(), HashSet::new(), Arc::default())
        } else {
            let sets = self.scope().read_guard().await;
            if sets.public.breadth == crate::indexing::Breadth::Full && !sets.full.takedown_relays.is_empty() {
                (sets.full.takedown_relays.clone(), sets.members.clone(), Arc::clone(&sets.restored))
            } else {
                (Vec::new(), HashSet::new(), Arc::default())
            }
        };
        let exempt = |did: &str| members.contains(did) || restored.contains_key(did);
        let suspensions = (!relays.is_empty()).then_some(crate::moderation::RelaySuspensions { relays: &relays, exempt: &exempt });
        crate::moderation::gate_many_suspended(self.pool(), subjects, Some(&readable), view, suspensions).await
    }

    /// The request's Refract snapshot (refract design §4.2): built on the
    /// first call, from a short read guard that is dropped before the
    /// snapshot is computed, and kept on `req` for every clone of it.
    pub(crate) async fn refract_snapshot(&self, req: &Requester) -> Arc<crate::refract::RefractSnapshot> {
        if let Some(built) = req.refract_snapshot() {
            return built;
        }
        let captured = {
            let sets = self.scope().read_guard().await;
            crate::refract::Captured::of(&sets)
        };
        req.keep_refract_snapshot(Arc::new(captured.compute(Utc::now())))
    }

    /// A Refract snapshot of its own, for a path with no request handle
    /// (`getRecord`, §4.2).
    pub(crate) async fn refract_snapshot_now(&self) -> crate::refract::RefractSnapshot {
        let captured = {
            let sets = self.scope().read_guard().await;
            crate::refract::Captured::of(&sets)
        };
        captured.compute(Utc::now())
    }

    /// [`Hydrator::gate_many`] for one subject.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn gate(&self, req: &Requester, subject: &str) -> Result<crate::moderation::Gate, sqlx::Error> {
        let s = subject.to_string();
        Ok(self
            .gate_many(req, std::slice::from_ref(&s))
            .await?
            .remove(&s)
            .unwrap_or(crate::moderation::Gate::Visible))
    }

    /// The local actor rows of `dids` that a public path may read
    /// ([`Hydrator::readable_dids`]; §8.1 "Embedded profile views", §11
    /// G-9, R3-143): any other DID has none here, whatever is stored for
    /// it, and so renders exactly as a DID never seen.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn load_actors(&self, dids: &[String]) -> Result<HashMap<String, ActorRow>, sqlx::Error> {
        let readable = self.readable_dids(dids).await;
        self.load_actor_rows(&readable).await
    }

    /// Every stored actor row of `dids`, with no scope predicate. Only
    /// private-context hydration may read rows this way
    /// ([`Hydrator::readable_for`]); public paths use
    /// [`Hydrator::load_actors`].
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_actor_rows(&self, dids: &[String]) -> Result<HashMap<String, ActorRow>, sqlx::Error> {
        if dids.is_empty() {
            return Ok(HashMap::new());
        }
        crate::counts::before_read(self.pool()).await;
        let rows: Vec<StoredActorRow> = sqlx::query_as(
            "SELECT d.did, a.handle, a.display_name, a.description, a.avatar_cid, a.banner_cid, a.pds_endpoint, \
               a.indexed_at, a.profile_record, a.pronouns, a.website, a.joined_via_starter_pack_uri, \
               c.followers_count, c.follows_count, c.posts_count \
             FROM dids d JOIN actors a ON a.id = d.id LEFT JOIN actor_counts c ON c.id = d.id WHERE d.did = ANY($1)",
        )
        .bind(dids)
        .fetch_all(self.pool())
        .await?;
        let cid = |b: Option<Vec<u8>>| b.as_deref().map(crate::db::ids::cid_from_db);
        let mut out = HashMap::with_capacity(rows.len());
        for r in rows {
            let profile_record = match &r.profile_record {
                Some(stored) => Some(crate::db::records::decode_value(self.pool(), stored).await?),
                None => None,
            };
            out.insert(
                r.did.clone(),
                ActorRow {
                    did: r.did,
                    handle: r.handle,
                    display_name: r.display_name,
                    description: r.description,
                    avatar_cid: cid(r.avatar_cid),
                    banner_cid: cid(r.banner_cid),
                    pds_endpoint: r.pds_endpoint,
                    indexed_at: r.indexed_at,
                    profile_record,
                    pronouns: r.pronouns,
                    website: r.website,
                    joined_via_starter_pack_uri: r.joined_via_starter_pack_uri,
                    followers_count: r.followers_count,
                    follows_count: r.follows_count,
                    posts_count: r.posts_count,
                },
            );
        }
        Ok(out)
    }

    /// The key a whole reference URI names (`db::ids::whole_key`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn whole_key(&self, uri: &str) -> Result<Option<(i32, i16, i64)>, sqlx::Error> {
        crate::db::ids::whole_key(self.pool(), uri).await
    }

    /// Local post rows (never private-tier: those live only in `private_tier`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn load_posts(&self, uris: &[String]) -> Result<HashMap<String, PostRow>, sqlx::Error> {
        if uris.is_empty() {
            return Ok(HashMap::new());
        }
        crate::counts::before_read(self.pool()).await;
        let rows: Vec<StoredPostRow> = sqlx::query_as(&format!(
            "SELECT u.uri, d.did AS author_did, p.cid, p.record, {} AS reply_parent_uri, \
               {} AS reply_root_uri, {} AS quote_uri, p.created_at, p.indexed_at, \
               c.like_count, c.repost_count, c.reply_count, c.quote_count \
             FROM {} JOIN dids d ON d.id = p.author \
             LEFT JOIN post_counts c ON c.author = p.author AND c.rkey = p.rkey",
            crate::db::posts::ref_sql("p", crate::db::ids::Slot::Parent),
            crate::db::posts::ref_sql("p", crate::db::ids::Slot::Root),
            crate::db::posts::ref_sql("p", crate::db::ids::Slot::Quote),
            crate::db::posts::rows_named(1),
        ))
        .bind(uris)
        .fetch_all(self.pool())
        .await?;
        let mut out = HashMap::with_capacity(rows.len());
        for r in rows {
            let record = crate::db::records::decode_value(self.pool(), &r.record).await?;
            let embed = record.get("embed").filter(|e| !e.is_null()).cloned();
            out.insert(
                r.uri.clone(),
                PostRow {
                    uri: r.uri,
                    author_did: r.author_did,
                    cid: crate::db::ids::cid_from_db(&r.cid),
                    record,
                    embed,
                    reply_parent_uri: r.reply_parent_uri,
                    reply_root_uri: r.reply_root_uri,
                    quote_uri: r.quote_uri,
                    created_at: r.created_at,
                    indexed_at: r.indexed_at,
                    like_count: r.like_count,
                    repost_count: r.repost_count,
                    reply_count: r.reply_count,
                    quote_count: r.quote_count,
                },
            );
        }
        Ok(out)
    }

    /// Local labels (§7.8) by subject, as lexicon label objects, and beside
    /// them the moderation services' labels: the label service's always,
    /// another public service's when the public request names it in
    /// `atproto-accept-labelers`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn load_labels(&self, subjects: &[String]) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
        if subjects.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<(String, String, DateTime<Utc>)> =
            sqlx::query_as("SELECT subject, val, created_at FROM labels WHERE subject = ANY($1) ORDER BY id")
                .bind(subjects)
                .fetch_all(self.pool())
                .await?;
        let mut out: HashMap<String, Vec<Value>> = HashMap::new();
        for (subject, val, cts) in rows {
            out.entry(subject.clone()).or_default().push(json!({
                "src": self.inner.cfg.labeler_did,
                "uri": subject,
                "val": val,
                "cts": ts(cts),
            }));
        }
        // A post linking to a host a host ban's **links** covers: a
        // synthetic `!hide` by this Prism, so apps collapse it.
        let bans = crate::host_bans::HostBans::global();
        if bans.load().any_links() {
            let now = Utc::now();
            for uri in crate::host_bans::links::hidden_posts(self.pool(), bans, subjects).await? {
                out.entry(uri.clone()).or_default().push(json!({ "src": self.inner.cfg.labeler_did, "uri": uri, "val": "!hide", "cts": ts(now) }));
            }
        }
        let mut srcs: Vec<String> = self.inner.label_service.iter().cloned().collect();
        if let Some(named) = crate::moderation::accepted::shown_services() {
            srcs.extend(named.iter().filter(|d| !srcs.contains(d)).cloned().collect::<Vec<_>>());
        }
        if !srcs.is_empty() {
            for (subject, labels) in crate::moderation::shown::service_labels(self.pool(), subjects, &srcs, self.inner.label_service.as_deref()).await? {
                out.entry(subject).or_default().extend(labels);
            }
        }
        // Full indexing: the labels of the labelers the request accepts,
        // skipping any a moderation service already gave.
        let external = {
            let sets = self.scope().read_guard().await;
            (sets.public.breadth == crate::indexing::Breadth::Full && sets.public.mode.is_on()).then(|| sets.full.labels.clone()).flatten()
        };
        if let (Some(external), Some(accept)) = (external, crate::appview_clients::accept_labelers::requested()) {
            let accepted: Vec<String> = accept.entries().iter().map(|e| e.did.clone()).filter(|d| *d != self.inner.cfg.labeler_did).collect();
            match external.for_subjects(self.pool(), subjects, &accepted).await {
                Ok(found) => {
                    for (subject, labels) in found {
                        normalize::add_missing_labels(out.entry(subject).or_default(), labels);
                    }
                }
                Err(error) => tracing::warn!(event = "full_labels_read_failed", %error, "reading third-party labels failed; views carry the operator's labels only"),
            }
        }
        // Umbrae labelers' labels: only for a marked request's viewer. One
        // whose source, subject and value a view already carries is left
        // out.
        if let (Some(extra), Ok(viewer)) = (self.inner.extra_labels.get(), EXTRA_LABELS_VIEWER.try_with(Clone::clone)) {
            for (subject, labels) in extra.labels(&viewer, subjects).await {
                let held = out.entry(subject).or_default();
                for label in labels {
                    if !held.iter().any(|l| ["src", "uri", "val"].iter().all(|k| l.get(*k) == label.get(*k))) {
                        held.push(label);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Viewer relationships to `dids` (§7.5). Empty for a non-hydrated
    /// viewer, with one exception: a signed-in caller that is not a ready
    /// member, inside a request that supplies its own blocks (a Thread
    /// Lens visitor), gets those blocks and nothing else. No table is read
    /// for it and Farsight is not asked again.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn actor_viewer(&self, viewer: &Viewer, dids: &[String]) -> Result<ActorViewer, sqlx::Error> {
        let Some(me) = viewer.state_did() else {
            let mut out = ActorViewer::default();
            // `state_did` is `None` for a visitor, so the caller's own DID
            // is taken from the viewer itself.
            if let Some(visitor) = viewer.did.as_deref() {
                apply_known_blocks(&mut out, visitor, dids);
            }
            return Ok(out);
        };
        if dids.is_empty() {
            return Ok(ActorViewer::default());
        }
        let p = self.pool();
        let following: Vec<(String, String)> =
            sqlx::query_as(
                "SELECT fs.did, at_uri(f.author, 4::smallint, f.rkey) FROM follows f JOIN dids fs ON fs.id = f.subject \
                 WHERE f.author = (SELECT id FROM dids WHERE did = $1) AND fs.did = ANY($2)",
            )
                .bind(me)
                .bind(dids)
                .fetch_all(p)
                .await?;
        let followed_by: Vec<(String, String)> =
            sqlx::query_as(
                "SELECT fa.did, at_uri(f.author, 4::smallint, f.rkey) FROM follows f JOIN dids fa ON fa.id = f.author \
                 WHERE f.subject = (SELECT id FROM dids WHERE did = $1) AND fa.did = ANY($2)",
            )
                .bind(me)
                .bind(dids)
                .fetch_all(p)
                .await?;
        // `blocks`: `app.bsky.graph.block` (§7.5).
        let blocking: Vec<(String, String)> =
            sqlx::query_as(
                "SELECT bs.did, at_uri(b.author, 5::smallint, b.rkey) FROM blocks b JOIN dids bs ON bs.id = b.subject \
                 WHERE b.author = (SELECT id FROM dids WHERE did = $1) AND bs.did = ANY($2)",
            )
                .bind(me)
                .bind(dids)
                .fetch_all(p)
                .await?;
        let blocked_by: Vec<String> =
            sqlx::query_scalar(
                "SELECT ba.did FROM blocks b JOIN dids ba ON ba.id = b.author \
                 WHERE b.subject = (SELECT id FROM dids WHERE did = $1) AND ba.did = ANY($2)",
            )
                .bind(me)
                .bind(dids)
                .fetch_all(p)
                .await?;
        let mutes: Vec<(String, String)> =
            sqlx::query_as("SELECT subject_did, scope FROM mutes WHERE viewer_did = $1 AND subject_did = ANY($2)")
                .bind(me)
                .bind(dids)
                .fetch_all(p)
                .await?;
        // Activity subscriptions feed only a 501 surface unless the
        // public-indexing mode is On (public-indexing design §9.2).
        let subscribed: Vec<(String, bool, bool)> = if self.scope().public_reads_local() {
            sqlx::query_as(
                "SELECT subject_did, post, reply FROM activity_subscriptions WHERE subscriber_did = $1 AND subject_did = ANY($2)",
            )
            .bind(me)
            .bind(dids)
            .fetch_all(p)
            .await?
        } else {
            Vec::new()
        };
        let mut out = ActorViewer {
            subscribed: subscribed.into_iter().map(|(did, post, reply)| (did, (post, reply))).collect(),
            following: following.into_iter().collect(),
            followed_by: followed_by.into_iter().collect(),
            blocking: blocking.into_iter().collect(),
            blocked_by: blocked_by.into_iter().collect(),
            ..ActorViewer::default()
        };
        // Inbound list blocks, from Farsight (design-v3 §5.14.5): asked only
        // when this request carries a handle, about the accounts with no
        // direct block. An account that blocks the viewer through a list is
        // treated as one that blocks it directly. Once full indexing holds
        // every block and list (the interaction rule), from stored rows.
        if self.interactions().await.list_blocks() {
            let direct: HashSet<String> = out.blocking.keys().chain(&out.blocked_by).cloned().collect();
            let rest: Vec<String> = dids.iter().filter(|d| !direct.contains(*d)).cloned().collect();
            let by_list = self.local_inbound_list_blocks(me, &rest).await?;
            out.blocked_by.extend(by_list.into_keys());
        } else if let Some(lookup) = crate::xrpc::backstop::farsight() {
            let direct: HashSet<String> = out.blocking.keys().chain(&out.blocked_by).cloned().collect();
            let mut by_list = lookup.inbound_list_blocks(me, dids, &direct).await;
            interactions::lift_followed_inbound(p, me, &mut by_list, interactions::Follows::Any).await;
            out.blocked_by.extend(by_list.into_keys());
        }
        for (did, scope) in mutes {
            match scope.as_str() {
                "reposts" => {
                    out.muted_reposts.insert(did);
                }
                "quotes" => {
                    out.muted_quotes.insert(did);
                }
                "reposts_and_quotes" => {
                    out.muted_reposts.insert(did.clone());
                    out.muted_quotes.insert(did);
                }
                _ => {
                    out.muted.insert(did);
                }
            }
        }
        // The viewer's own list mutes and list blocks that apply (design-v3
        // §4.3 "List purpose", §5.3): the reference is admitted and has been
        // served by a sync, its list is active and is a moderation list.
        // The items come from the subscription copy, never from
        // `list_items`, so every reference is applied from one source.
        // Neither kind applies to an account the viewer follows; a direct
        // block or mute of it still does.
        let by_list: Vec<(String, String, String)> = sqlx::query_as(&format!(
            "SELECT DISTINCT ON (i.subject_did, r.source) i.subject_did, r.source, r.list_uri \
             FROM list_references r \
             JOIN subscribed_lists l ON l.list_uri = r.list_uri \
             JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
             WHERE r.member_did = $1 AND {APPLIES} AND i.subject_did = ANY($2) AND NOT {follows} \
             ORDER BY i.subject_did, r.source, r.arrived_at, r.list_uri",
            follows = crate::private_contract::sql::subscriber_follows("$1", "i.subject_did"),
        ))
        .bind(me)
        .bind(dids)
        .fetch_all(p)
        .await?;
        for (did, source, list) in by_list {
            // The viewer is never hidden from itself by its own list.
            if did == me {
                continue;
            }
            if source == "mute" {
                out.muted.insert(did.clone());
                out.muted_by_list.insert(did, list);
            } else {
                out.blocking_by_list.insert(did, list);
            }
        }
        out.list_views = self.local_list_basics(me, out.muted_by_list.values().chain(out.blocking_by_list.values())).await?;
        apply_known_blocks(&mut out, me, dids);
        Ok(out)
    }

    /// `listViewBasic`s for those of `lists` that are locally servable
    /// (their owner is a ready member), with the viewer's own state on
    /// them. Any other list has no view here: its record is not stored.
    async fn local_list_basics(&self, me: &str, lists: impl Iterator<Item = &String>) -> Result<HashMap<String, Value>, sqlx::Error> {
        let mut uris: Vec<String> = lists.cloned().collect();
        uris.sort_unstable();
        uris.dedup();
        if uris.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<LocalListRow> = sqlx::query_as(&format!(
            "SELECT u.uri, l.cid, l.purpose, l.record, l.indexed_at, a.pds_endpoint \
             FROM unnest($1::text[]) AS u(uri) CROSS JOIN LATERAL ref_of(u.uri) k \
             JOIN lists l ON k.coll = {} AND l.author = k.author AND l.rkey = k.rkey \
             JOIN dids d ON d.id = l.author JOIN members m ON m.did = d.did AND m.ready_at IS NOT NULL \
             LEFT JOIN actors a ON a.id = l.author",
            crate::db::ids::COLL_LIST
        ))
        .bind(&uris)
        .fetch_all(self.pool())
        .await?;
        // The viewer's state on each list as `list_basic` builds it, so a
        // list view is the same whichever path rendered it (B-73).
        let list_viewer = self.list_viewer_of(me, &uris).await?;
        let labels = self.load_labels(&uris).await?;
        let mut out = HashMap::with_capacity(rows.len());
        for (uri, cid, purpose, record, indexed_at, pds) in rows {
            let record = crate::db::records::decode_value(self.pool(), &record).await?;
            let mut view = json!({
                "uri": uri,
                "cid": crate::db::ids::cid_from_db(&cid),
                "name": record.get("name").and_then(Value::as_str).unwrap_or_default(),
                "purpose": purpose,
                "labels": labels.get(&uri).cloned().unwrap_or_default(),
                "viewer": list_viewer.view(&uri),
                "indexedAt": ts(indexed_at),
            });
            let creator = uri_author(&uri).unwrap_or_default();
            let avatar = record.get("avatar").and_then(crate::firehose::normalize::blob_cid);
            if let Some(url) = avatar.as_deref().and_then(|cid| blob_url(pds.as_deref(), creator, cid)) {
                view["avatar"] = json!(url);
            }
            out.insert(uri, view);
        }
        Ok(out)
    }

    /// Normalize an upstream view for `viewer` (§8.6): local viewer state
    /// (§7.5) and local labels replace upstream's, and private-tier
    /// references become not-found. Returns what normalization observed.
    /// `mutedByList` and `blockingByList` carry their list views, loaded
    /// as for a local profile; they live in this request's viewer state
    /// only.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn normalized(&self, viewer: &Viewer, req: &Requester, mut view: Value) -> Result<(Value, normalize::NormalizeReport, Gates), sqlx::Error> {
        let (dids, uris) = normalize::subjects(&view);
        let dids: Vec<String> = dids.into_iter().collect();
        let uris: Vec<String> = uris.into_iter().collect();
        let mut actors = self.actor_viewer(viewer, &dids).await?;
        if req.blocks_set_aside() {
            actors.set_blocks_aside();
        }
        self.fill_list_views(viewer, req, &mut actors).await?;
        let post_viewers = self.post_viewer(viewer, &uris).await?;
        // An upstream reply is not stored, so its root comes from its record.
        let roots: Vec<String> = normalize::thread_roots(&view).into_iter().collect();
        let muted_threads = self.in_muted_threads(viewer, &roots).await?;
        let labelled: Vec<String> = dids.iter().chain(uris.iter()).cloned().collect();
        // The gate for everything nested (refract design §7.2 step 4), for
        // every caller: one gate call over every post and account the view
        // names, and the viewer's blocks of them.
        let gates = self.gate_many(req, &labelled).await?;
        let blocked: HashSet<String> = dids.iter().filter(|d| actors.blocked_either_way(d)).cloned().collect();
        let hidden_creators: HashSet<String> = dids.iter().filter(|d| gates.get(*d).is_some_and(|g| g.is_hidden())).cloned().collect();
        let restored = self.restored_markers(req, &dids, &gates).await;
        // The labelers a Thread Lens request named (threadlens-hydration
        // design §3.6 (b)). Prism's own labels are the local ones: an
        // upstream copy of them is not kept.
        let reader_labelers = crate::appview_clients::accept_labelers::current().map(|s| {
            s.accept()
                .entries()
                .iter()
                .map(|e| e.did.clone())
                .filter(|d| *d != self.inner.cfg.labeler_did)
                .collect::<HashSet<String>>()
        });
        let overlay = normalize::Overlay {
            profile_viewers: dids.iter().map(|d| (d.clone(), actors.view(d))).collect(),
            post_viewers,
            muted_threads,
            labels: self.load_labels(&labelled).await?,
            hidden: gates.clone(),
            hidden_creators,
            blocked: blocked.clone(),
            restored,
            reader_labelers,
        };
        let report = normalize::normalize_upstream(&mut view, &overlay);
        self.enrich_counts(req, &mut view).await?;
        Ok((view, report, Gates { map: gates, blocked }))
    }

    /// The restored markers of `dids` (refract design §7.3): the DIDs in
    /// R-live that wait for no first label fetch and that `gates` does not
    /// hide.
    pub(crate) async fn restored_markers(&self, req: &Requester, dids: &[String], gates: &HashMap<String, crate::moderation::Gate>) -> HashMap<String, Value> {
        let snapshot = self.refract_snapshot(req).await;
        if snapshot.restored.is_empty() {
            return HashMap::new();
        }
        let communities = crate::refract::Communities::new(self.live().load().refract_communities.clone());
        dids.iter()
            .filter(|d| !snapshot.awaiting.contains(*d) && !gates.get(*d).is_some_and(|g| g.is_hidden()))
            .filter_map(|d| {
                let c = communities.by_name(snapshot.restored.get(d)?)?;
                Some((d.clone(), crate::refract::marker(c)))
            })
            .collect()
    }

    /// [`Hydrator::restored_markers`] for local view builders: the gate is
    /// read for the DIDs of `dids` in R-live only.
    pub(crate) async fn markers_for(&self, req: &Requester, dids: &[String]) -> Result<HashMap<String, Value>, sqlx::Error> {
        let snapshot = self.refract_snapshot(req).await;
        let restored: Vec<String> = dids.iter().filter(|d| snapshot.restored.contains_key(*d)).cloned().collect();
        if restored.is_empty() {
            return Ok(HashMap::new());
        }
        let gates = self.gate_many(req, &restored).await?;
        Ok(self.restored_markers(req, &restored, &gates).await)
    }

    /// The viewer's likes and reposts of `uris` (§7.5): the newest when it
    /// has several (#727).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn post_viewer(&self, viewer: &Viewer, uris: &[String]) -> Result<HashMap<String, Value>, sqlx::Error> {
        let Some(me) = viewer.state_did() else {
            return Ok(HashMap::new());
        };
        // By the subject's key; ties at one time go to the higher key.
        let own = |table: &str, coll: i16| {
            format!(
                "SELECT DISTINCT ON (u.uri) u.uri, at_uri(t.author, {coll}::smallint, t.rkey) \
                 FROM unnest($2::text[]) AS u(uri) CROSS JOIN LATERAL ref_of(u.uri) s \
                 JOIN {table} t ON t.subj_author = s.author AND t.subj_rkey = s.rkey AND t.subj_coll = s.coll \
                 WHERE t.author = (SELECT id FROM dids WHERE did = $1) \
                 ORDER BY u.uri, t.created_at DESC, t.rkey DESC"
            )
        };
        let likes: Vec<(String, String)> = sqlx::query_as(&own("likes", crate::db::ids::COLL_LIKE))
            .bind(me)
            .bind(uris)
            .fetch_all(self.pool())
            .await?;
        let reposts: Vec<(String, String)> = sqlx::query_as(&own("reposts", crate::db::ids::COLL_REPOST))
            .bind(me)
            .bind(uris)
            .fetch_all(self.pool())
            .await?;
        let mut out: HashMap<String, Value> = uris.iter().map(|u| (u.clone(), json!({}))).collect();
        for (subject, like) in likes {
            out.entry(subject).or_insert_with(|| json!({}))["like"] = json!(like);
        }
        for (subject, repost) in reposts {
            out.entry(subject).or_insert_with(|| json!({}))["repost"] = json!(repost);
        }
        // A post whose author turned quoting off (design-v3 §8.3): a valid
        // postgate with a `disableRule`. Not for the author's own view.
        let postgates = crate::db::gates::valid(self.pool(), crate::db::gates::Kind::Postgate, uris).await?;
        for (uri, _) in postgates.into_iter().filter(|(_, g)| g.embedding_disabled()) {
            if uri_author(&uri) != Some(me) {
                out.entry(uri).or_insert_with(|| json!({}))["embeddingDisabled"] = json!(true);
            }
        }
        // A post the viewer bookmarked (design-v3 §8.2). Bookmarks are a 501
        // surface unless the public-indexing mode is On, so the field is
        // left out (public-indexing design §9.2).
        if self.scope().public_reads_local() {
            let bookmarked: Vec<String> = sqlx::query_scalar("SELECT post_uri FROM bookmarks WHERE viewer_did = $1 AND post_uri = ANY($2)")
                .bind(me)
                .bind(uris)
                .fetch_all(self.pool())
                .await?;
            for uri in bookmarked {
                out.entry(uri).or_insert_with(|| json!({}))["bookmarked"] = json!(true);
            }
        }
        // A post in a thread the viewer muted (design-v3 §5.3, §8.2).
        for uri in self.in_muted_threads(viewer, uris).await? {
            out.entry(uri).or_insert_with(|| json!({}))["threadMuted"] = json!(true);
        }
        Ok(out)
    }

    /// Constellation counts for targets under the §9.6 rule. Targets with no
    /// usable value are absent (the caller uses local counts). A
    /// viewer-private request always counts in [`CountMode::Quiet`]: stored
    /// rows are read, and nothing is fetched, stored or queued (design-v4
    /// §8.1, R3-201).
    pub async fn constellation_counts(&self, req: &Requester, targets: &[String], mode: CountMode) -> HashMap<String, Counts> {
        let mode = if req.is_viewer_private() { CountMode::Quiet } else { mode };
        let mut out = HashMap::new();
        let Some(client) = self.constellation() else {
            return out;
        };
        // The interaction rule: a count full indexing holds whole is read
        // locally, so Constellation is asked only for the others.
        let ix = self.interactions().await;
        let asked: Vec<String> = targets.iter().filter(|t| !ix.counts_all_local(t)).cloned().collect();
        let targets = asked.as_slice();
        let cfg = &self.inner.cfg.counts;
        let mut misses: Vec<String> = Vec::new();
        // One read for every target (threadlens-hydration design §2.3, F4).
        match counts::cached_many(self.pool(), targets, cfg).await {
            Ok(mut rows) => {
                let mut stale: Vec<String> = Vec::new();
                for t in targets {
                    match rows.remove(t) {
                        Some((c, Freshness::Fresh)) => {
                            out.insert(t.clone(), c);
                        }
                        Some((c, _)) => {
                            out.insert(t.clone(), c);
                            stale.push(t.clone());
                        }
                        None => misses.push(t.clone()),
                    }
                }
                if !matches!(mode, CountMode::Quiet) {
                    self.enqueue_refresh_many(req, &stale).await;
                }
            }
            Err(error) => tracing::debug!(event = "constellation_counts_read_failed", %error, "counts read failed"),
        }
        match mode {
            CountMode::List => self.enqueue_refresh_many(req, &misses).await,
            CountMode::Quiet => {}
            CountMode::Sync { started } => {
                use futures::StreamExt;
                let fetched: Vec<(String, Option<Counts>)> = futures::stream::iter(misses)
                    .map(|t| async move {
                        if started.elapsed() >= SYNC_BUDGET {
                            return (t, None);
                        }
                        // No budget: the stored or local count is used, and
                        // the request is not marked (design-v3 §II-8.3:
                        // counts never turn a response into a 429).
                        if self.constellation_bucket().is_some_and(|b| b.draw(req.key()).is_err()) {
                            return (t, None);
                        }
                        let result = tokio::time::timeout(SYNC_TIMEOUT, counts::fetch(client, &t)).await;
                        (t, result.ok().and_then(Result::ok))
                    })
                    .buffer_unordered(SYNC_CONCURRENCY)
                    .collect()
                    .await;
                for (t, c) in fetched {
                    match c {
                        Some(c) => {
                            if let Err(error) = counts::store(self.pool(), &t, &c).await {
                                tracing::debug!(event = "constellation_counts_store_failed", %error, "storing counts failed");
                            }
                            out.insert(t, c);
                        }
                        None => self.enqueue_refresh(req, &t).await,
                    }
                }
            }
        }
        for c in out.values_mut() {
            ix.mask(c);
        }
        out
    }

    /// [`Hydrator::enqueue_refresh`] for many targets, in one round trip
    /// for the size and one for the add.
    async fn enqueue_refresh_many(&self, req: &Requester, targets: &[String]) {
        if req.is_viewer_private() || targets.is_empty() {
            return;
        }
        if let Some(redis) = &self.inner.redis {
            let mut conn = redis.clone();
            counts::enqueue_refresh_many(&mut conn, targets, self.inner.cfg.counts.refresh_queue_max).await;
        }
    }

    /// Put `target` on `cc:refresh`, unless `req` is viewer-private, whose
    /// reads leave no trace in shared state (design-v4 §8.1, R3-201).
    async fn enqueue_refresh(&self, req: &Requester, target: &str) {
        if req.is_viewer_private() {
            return;
        }
        if let Some(redis) = &self.inner.redis {
            let mut conn = redis.clone();
            counts::enqueue_refresh(&mut conn, target, self.inner.cfg.counts.refresh_queue_max).await;
        }
    }

    /// Authors of `uris`, deduplicated.
    #[must_use]
    pub fn authors_of(uris: &[String]) -> Vec<String> {
        let mut seen = HashSet::new();
        uris.iter()
            .filter_map(|u| uri_author(u))
            .filter(|d| seen.insert(d.to_string()))
            .map(str::to_string)
            .collect()
    }

    /// Seal a view built here as a public response (design-v3 §II-7.2).
    /// Only `hydration` may call it (B-54, R3-76): a handler gets a
    /// [`PublicEmit`] from a hydration builder, never by wrapping a value
    /// itself.
    ///
    /// ```compile_fail
    /// let _ = horizon_prism_rs_core::hydration::Hydrator::emit(serde_json::json!({}));
    /// ```
    pub(in crate::hydration) fn emit<T>(value: T) -> PublicEmit<T> {
        PublicEmit::new(value)
    }
}

/// Test helpers shared by the hydration and xrpc tests.
#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing {
    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::config::ScopePolicy;

    pub(crate) const LABELER: &str = "did:web:appview.example.com";

    /// A public response body, for tests of what handlers do with one.
    /// Hydration builds it, as in production; only tests see this door.
    pub(crate) fn emitted<T>(value: T) -> PublicEmit<T> {
        Hydrator::emit(value)
    }

    /// An upstream answering from fixed maps, counting its calls.
    #[derive(Default)]
    pub(crate) struct FixedUpstream {
        /// DID → `profileViewDetailed`.
        pub profiles: HashMap<String, Value>,
        /// URI → `postView`.
        pub posts: HashMap<String, Value>,
        /// DID → `getAuthorFeed` output, keyed with the cursor it answers.
        pub feeds: HashMap<(String, Option<String>), Value>,
        /// What `lists_descending` answers.
        pub descending: bool,
        /// URI → `{uri, cid, value}`.
        pub records: HashMap<String, Value>,
        /// List URI → `list_items` output.
        pub list_items: HashMap<String, Value>,
        /// DID → `getLists` output.
        pub lists: HashMap<String, Value>,
        /// List URI → `getListFeed` output.
        pub list_feeds: HashMap<String, Value>,
        /// Actor DID → `getRelationships` output.
        pub relationships: HashMap<String, Value>,
        /// Pack URI → `getStarterPack` output.
        pub starter_packs: HashMap<String, Value>,
        /// DID → `getActorStarterPacks` output.
        pub actor_packs: HashMap<String, Value>,
        /// Anchor URI → `getPostThread` output.
        pub threads: HashMap<String, Value>,
        /// DID → `getFollows` output.
        pub follows: HashMap<String, Value>,
        /// Handle → DID, for `resolve_handle`.
        pub handles: HashMap<String, String>,
        pub calls: std::sync::atomic::AtomicUsize,
        /// `(call, whether it was viewer-private)` for `profile`, `posts`,
        /// `record`, `resolve_handle` and `fetch_profiles`, in call order
        /// (design-v4 §8.1).
        pub modes: std::sync::Mutex<Vec<(String, bool)>>,
        /// `fetch_profiles`: DIDs it does not hold are reported as absent
        /// from every network (a negative entry), not as unanswered.
        pub batch_absent: bool,
        /// A bucket each `fetch_profiles` call draws one token of, on the
        /// request it is given (a network's request bucket).
        pub batch_bucket: Option<SharedBucket>,
        /// A bucket each `profile` call draws one token of.
        pub profile_bucket: Option<SharedBucket>,
        /// The DIDs of each `fetch_profiles` call.
        pub batches: std::sync::Mutex<Vec<Vec<String>>>,
    }

    impl FixedUpstream {
        fn note(&self, req: &Requester, call: String) {
            self.modes.lock().expect("modes").push((call, req.is_viewer_private()));
        }

        /// The calls seen so far, emptied.
        pub(crate) fn take_modes(&self) -> Vec<(String, bool)> {
            std::mem::take(&mut *self.modes.lock().expect("modes"))
        }
    }

    #[async_trait::async_trait]
    impl UpstreamSource for FixedUpstream {
        async fn profile(&self, req: &Requester, actor: &str) -> Option<Value> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.note(req, format!("profile {actor}"));
            if self.profile_bucket.as_ref().is_some_and(|b| !req.draw(b)) {
                return None;
            }
            self.profiles.get(actor).cloned()
        }
        async fn fetch_profiles(&self, req: &Requester, dids: &[String], until: std::time::Instant) -> crate::constellation::ProfilesFetched {
            let mut out = crate::constellation::ProfilesFetched::default();
            if std::time::Instant::now() >= until || self.batch_bucket.as_ref().is_some_and(|b| !req.draw(b)) {
                return out;
            }
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.note(req, format!("profiles {}", dids.join(" ")));
            self.batches.lock().expect("batches").push(dids.to_vec());
            for d in dids {
                match self.profiles.get(d) {
                    Some(v) => {
                        out.found.insert(d.clone(), v.clone());
                    }
                    None if self.batch_absent => out.absent.push(d.clone()),
                    None => {}
                }
            }
            out
        }
        async fn posts(&self, req: &Requester, uris: &[String]) -> Vec<Value> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.note(req, format!("posts {}", uris.join(" ")));
            uris.iter().filter_map(|u| self.posts.get(u).cloned()).collect()
        }
        async fn post_records(&self, req: &Requester, uris: &[String]) -> Vec<Value> {
            self.posts(req, uris).await
        }
        async fn record(&self, req: &Requester, uri: &str) -> Option<Value> {
            self.note(req, format!("record {uri}"));
            self.records.get(uri).cloned()
        }
        async fn record_or_absent(&self, req: &Requester, uri: &str) -> Option<Option<Value>> {
            self.note(req, format!("record {uri}"));
            Some(self.records.get(uri).cloned())
        }
        async fn resolve_handle(&self, req: &Requester, handle: &str) -> Option<String> {
            self.note(req, format!("resolve_handle {handle}"));
            self.handles.get(handle).cloned()
        }
        async fn list_items(&self, _req: &Requester, list: &str, _limit: u32, _cursor: Option<&str>) -> Option<Value> {
            self.list_items.get(list).cloned()
        }
        async fn lists(&self, _req: &Requester, actor: &str, _limit: u32, _cursor: Option<&str>, _purposes: &[String]) -> Option<Value> {
            self.lists.get(actor).cloned()
        }
        async fn list_feed(&self, _req: &Requester, list: &str, _limit: u32, _cursor: Option<&str>) -> Option<Value> {
            self.list_feeds.get(list).cloned()
        }
        async fn relationships(&self, _req: &Requester, actor: &str, _others: &[String]) -> Option<Value> {
            self.relationships.get(actor).cloned()
        }
        async fn starter_pack(&self, _req: &Requester, uri: &str) -> Option<Value> {
            self.starter_packs.get(uri).cloned()
        }
        async fn actor_starter_packs(&self, _req: &Requester, actor: &str, _limit: u32, _cursor: Option<&str>) -> Option<Value> {
            self.actor_packs.get(actor).cloned()
        }
        async fn post_thread(&self, _req: &Requester, uri: &str, _depth: u32, _parent_height: u32) -> Option<(Value, crate::hydration::upstream::ViewSource)> {
            // An AppView's answer, as the cascade gives one.
            self.threads.get(uri).cloned().map(|v| (v, crate::hydration::upstream::ViewSource::Cascade))
        }
        async fn author_feed(&self, _req: &Requester, actor: &str, _limit: u32, cursor: Option<&str>, _filter: &str) -> Option<Value> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.feeds.get(&(actor.to_string(), cursor.map(str::to_string))).cloned()
        }
        async fn follows(&self, _req: &Requester, actor: &str, _limit: u32, _cursor: Option<&str>) -> Option<Value> {
            self.follows.get(actor).cloned()
        }
        async fn lists_descending(&self, _req: &Requester, _actor: &str) -> bool {
            self.descending
        }
    }

    pub(crate) fn hydrator(pool: &PgPool, sets: ScopeSets) -> Hydrator {
        hydrator_with(pool, sets, Arc::new(NoUpstream))
    }

    /// A hydrator that asks `farsight` about inbound list blocks.
    pub(crate) fn hydrator_with_farsight(pool: &PgPool, sets: ScopeSets, farsight: Farsight) -> Hydrator {
        hydrator_with_upstream_and_farsight(pool, sets, Arc::new(NoUpstream), farsight)
    }

    /// The same, with an upstream.
    pub(crate) fn hydrator_with_upstream_and_farsight(pool: &PgPool, sets: ScopeSets, upstream: Arc<dyn UpstreamSource>, farsight: Farsight) -> Hydrator {
        Hydrator::new(
            pool.clone(),
            ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000),
            None,
            None,
            upstream,
            ReadCache::new(1024 * 1024),
            HydrationConfig {
                farsight: Some(farsight),
                ..test_config()
            },
        )
    }

    /// The settings test hydrators run with: small caps, so a test can
    /// reach them.
    pub(crate) fn test_config() -> HydrationConfig {
        HydrationConfig {
            labeler_did: LABELER.into(),
            counts: CountsConfig::default(),
            thread: ThreadConfig::default(),
            thread_mutes_max: 3,
            activity_subscriptions_max: 2,
            bookmarks_max: 3,
            bookmarks_emit_count: crate::config::BookmarkCount::Never,
            bookmarks_count_floor: 2,
            video: crate::config::VideoConfig::default(),
            drafts_max: 2,
            reindex_retry_secs: 30,
            drafts_max_bytes: 2000,
            labels_query_max_patterns: 25,
            labelers_max_dids: 3,
            known_followers_scan_max_pages: 2,
            known_followers_profile_scan_pages: 2,
            known_likers_scan_max_pages: 2,
            thread_v2_max_parents: 80,
            op_thread_max_walk: 4,
            search: crate::config::SearchConfig::default(),
            // Every request computes the pools again, so a test sees
            // what it just wrote.
            suggestions: crate::config::SuggestionsConfig { refresh_secs: 0, ..Default::default() },
            trends: crate::config::TrendsConfig { cache_ttl_secs: 0, ..Default::default() },
            live: {
                // One listed community, so restored markers have one to name.
                let live = crate::config::live::LiveSettings::default();
                live.update(|v| v.refract_communities = vec![crate::config::RefractCommunity::example()]);
                live
            },
            farsight: None,
            list_budget: Budget { max_references: 2, max_owners: 5 },
            list_applier: None,
            constellation_bucket: None,
            profile_queue: ProfileQueue::new(10_000),
        }
    }

    /// A hydrator with no upstream and settings of the test's choosing.
    pub(crate) fn hydrator_configured(pool: &PgPool, sets: ScopeSets, cfg: HydrationConfig) -> Hydrator {
        Hydrator::new(
            pool.clone(),
            ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000),
            None,
            None,
            Arc::new(NoUpstream),
            ReadCache::new(1024 * 1024),
            cfg,
        )
    }

    pub(crate) fn hydrator_with(pool: &PgPool, sets: ScopeSets, upstream: Arc<dyn UpstreamSource>) -> Hydrator {
        hydrator_full(pool, sets, upstream, None)
    }

    /// A hydrator with an upstream and a Constellation at `constellation`
    /// (a fake's base URL).
    pub(crate) fn hydrator_full(pool: &PgPool, sets: ScopeSets, upstream: Arc<dyn UpstreamSource>, constellation: Option<&str>) -> Hydrator {
        Hydrator::new(
            pool.clone(),
            ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000),
            constellation.map(|base| ConstellationClient::new(crate::net::NetClient::loopback_for_tests(), base)),
            None,
            upstream,
            ReadCache::new(1024 * 1024),
            test_config(),
        )
    }

    /// Set the public-indexing mode, as the switch does: under the write
    /// guard, with the mirror in step.
    pub(crate) async fn set_mode(scope: &ScopeState, mode: crate::indexing::PublicMode) {
        let mut sets = scope.write_guard().await;
        let public = crate::indexing::PublicState { mode, ..sets.public };
        scope.set_public(&mut sets, public);
    }

    pub(crate) async fn exec(pool: &PgPool, sql: &str) {
        sqlx::query(sql).execute(pool).await.expect(sql);
    }

    pub(crate) async fn actor(pool: &PgPool, did: &str, handle: &str, name: &str) {
        let (handle, name) = (format!("'{handle}'"), format!("'{}'", name.replace('\'', "''")));
        crate::test_support::actors::put(
            pool,
            did,
            &[
                ("handle", &handle),
                ("display_name", &name),
                ("pds_endpoint", "'https://pds.example.com'"),
                ("profile_record", "'{\"createdAt\":\"2026-01-01T00:00:00Z\"}'"),
            ],
        )
        .await;
    }

    pub(crate) async fn post(pool: &PgPool, author: &str, rkey: &str, text: &str, parent: Option<&str>, root: Option<&str>) -> String {
        let mut record = json!({"$type": "app.bsky.feed.post", "text": text, "createdAt": "2026-09-26T12:00:00.000Z"});
        if let (Some(p), Some(r)) = (parent, root) {
            record["reply"] = json!({"parent": {"uri": p, "cid": "bafyparent"}, "root": {"uri": r, "cid": "bafyroot"}});
        }
        post_record(pool, author, rkey, &record).await
    }

    /// A stored post with this record, created now, with its feed item.
    pub(crate) async fn post_record(pool: &PgPool, author: &str, rkey: &str, record: &Value) -> String {
        let now = Utc::now();
        let uri = crate::firehose::writer::fixtures::put_post(pool, author, rkey, &format!("bafy{rkey}"), "3kaaaaaaaaaaa", record, Some(now)).await;
        let kind = if record.get("reply").is_some() { "reply" } else { "post" };
        crate::firehose::writer::fixtures::put_feed_item(pool, &uri, &uri, kind, now).await;
        uri
    }
}
