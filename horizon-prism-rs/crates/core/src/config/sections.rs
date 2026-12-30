//! File-backed configuration sections (`app.toml`).
//!
//! Every struct denies unknown fields, so a typo in a production config fails
//! startup instead of silently falling back to a default (design-v2 §3.2).
//! Defaults equal the values named in design-v2; `docker/config/app.toml`
//! lists every one of them explicitly.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use serde::{Deserialize, Serialize};

/// `[http]`: the XRPC listener (§11.2) and client-IP derivation (§7.4).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    pub bind: SocketAddr,
    /// `X-Forwarded-For` is honored only when the TCP peer equals this address.
    pub trusted_proxy: IpAddr,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 3030)),
            trusted_proxy: IpAddr::V4(Ipv4Addr::new(172, 30, 0, 10)),
        }
    }
}

/// `[net]`: the recursive resolvers each `net` intent forwards to
/// (design-v4 §11 G-9 "Upstream DNS", §13; R3-177, R3-181). Empty means
/// `/etc/resolv.conf`. The `viewer_private` intent forwards to
/// `public_nameservers`; a `service_proxy` client always uses the system
/// resolver (§6.7.8).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct NetSectionConfig {
    pub public_nameservers: Vec<IpAddr>,
    /// Should name a recursive-from-root resolver only this deployment
    /// queries; `serve` warns when it plainly does not.
    pub internal_nameservers: Vec<IpAddr>,
}

/// `[metrics]`: the Prometheus listener (§11.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricsConfig {
    pub bind: SocketAddr,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            bind: SocketAddr::from(([0, 0, 0, 0], 9091)),
        }
    }
}

/// `indexing.public_scope`: what is indexed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicScope {
    /// Only what kryphocron and Horizon features need is stored, and
    /// public endpoints answer 501.
    #[default]
    KryphocronOnly,
    /// Public records of members and the accounts around them.
    Community,
    /// The whole public network, for the groups `[full] kinds` enables.
    Full,
}

/// A record group full indexing stores for every account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FullGroup {
    Posts,
    Likes,
    Reposts,
    Follows,
    Blocks,
    Lists,
    Profiles,
    StarterPacks,
    Polls,
}

impl FullGroup {
    pub const ALL: [Self; 9] = [
        Self::Posts,
        Self::Likes,
        Self::Reposts,
        Self::Follows,
        Self::Blocks,
        Self::Lists,
        Self::Profiles,
        Self::StarterPacks,
        Self::Polls,
    ];

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Posts => "posts",
            Self::Likes => "likes",
            Self::Reposts => "reposts",
            Self::Follows => "follows",
            Self::Blocks => "blocks",
            Self::Lists => "lists",
            Self::Profiles => "profiles",
            Self::StarterPacks => "starter_packs",
            Self::Polls => "polls",
        }
    }

    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|g| g.as_str() == s)
    }
}

/// `[full] suspended_accounts`: who is served of the accounts a takedown
/// relay reports suspended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SuspendedAccounts {
    /// Only those Refract lists.
    #[default]
    RefractOnly,
    /// All of them, whenever any relay carries them.
    All,
}

/// `[full]`: what full indexing stores.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FullConfig {
    /// The record groups stored for every account. A group not listed
    /// follows community rules.
    pub kinds: Vec<FullGroup>,
    pub suspended_accounts: SuspendedAccounts,
    /// Relay labels whose `#account` statuses count as a suspension.
    pub takedown_relays: Vec<String>,
    /// A suspension lasting this many days removes the account's stored
    /// public rows; 0 never does.
    pub suspended_purge_days: u32,
    /// Run the weekly counts repair while indexing the full network, in
    /// the form that locks no table.
    pub weekly_count_repair: bool,
    /// What happens when the database volume's free space falls under
    /// `pause_free_percent`. Live ingest never stops.
    pub at_budget: AtBudget,
    /// The free-space floor of `at_budget`, in percent of the volume.
    pub pause_free_percent: u32,
    /// Who moves an account up the crawl queue by reading it.
    pub on_demand: OnDemand,
    /// A periodic re-list of the relays, as a backstop; 0 never.
    pub relist_every_days: u32,
    /// Pages a second of every re-list pass.
    pub relist_pages_per_sec: u32,
    /// Pages a second of a status-only pass of the takedown relays.
    pub status_pass_pages_per_sec: u32,
    /// Where blocks and list blocks are answered from.
    pub blocks_source: BlocksSource,
    /// Where counts come from once a group's history is complete.
    pub counts: FullCounts,
    /// How third-party labels reach views.
    pub labels: FullLabels,
    /// The labelers subscribed to under `labels = "subscribe"`.
    pub label_sources: Vec<String>,
    /// Replay each subscribed labeler from its first label (a large
    /// labeler's history is hours and several GB); off (the default), the
    /// subscription starts at the tip and older subjects' labels are read
    /// from the labeler.
    pub label_backfill: bool,
    /// How long a labeler's answer for a subject is kept.
    pub label_cache_secs: u32,
    /// What full does when live ingest would lose unread entries within
    /// `shed_margin_minutes`.
    pub at_lag: AtLag,
    pub shed_margin_minutes: u32,
}

/// `[full] at_lag`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AtLag {
    /// Strangers' quiet commits are acked unapplied, and their accounts
    /// fetched again whole; members', tracked accounts' and everything that involves
    /// them always apply.
    #[default]
    Shed,
    /// Nothing; a stream trim is handled as a gap.
    None,
}

/// Bluesky's moderation labeler.
pub const BLUESKY_MODERATION_LABELER: &str = "did:plc:ar7c4by46qjdydhdevvrndac";

/// `[full] labels`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FullLabels {
    /// Subscribe to `label_sources` and store their labels.
    #[default]
    Subscribe,
    /// Ask each labeler a request accepts, per request, cached.
    Upstream,
}

/// `[full] blocks_source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BlocksSource {
    /// From stored rows: every account's blocks and list blocks are stored
    /// (needs the `blocks` and `lists` groups).
    #[default]
    Local,
    /// Through `[farsight]`; only blocks with a member side are stored.
    Farsight,
}

/// `[full] counts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FullCounts {
    /// Local once the counted group's history is complete, else
    /// Constellation.
    #[default]
    Auto,
    /// Always Constellation.
    Constellation,
}

impl Default for FullConfig {
    fn default() -> Self {
        Self {
            kinds: FullGroup::ALL.to_vec(),
            suspended_accounts: SuspendedAccounts::RefractOnly,
            takedown_relays: vec!["bsky".to_string()],
            suspended_purge_days: 30,
            weekly_count_repair: false,
            at_budget: AtBudget::PauseCrawl,
            pause_free_percent: 5,
            on_demand: OnDemand::Members,
            relist_every_days: 7,
            relist_pages_per_sec: 5,
            status_pass_pages_per_sec: 5,
            blocks_source: BlocksSource::Local,
            counts: FullCounts::Auto,
            labels: FullLabels::Subscribe,
            label_sources: vec![BLUESKY_MODERATION_LABELER.to_string()],
            label_backfill: false,
            label_cache_secs: 60,
            at_lag: AtLag::Shed,
            shed_margin_minutes: 10,
        }
    }
}

/// `[full] at_budget`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AtBudget {
    /// Pause the history crawl.
    #[default]
    PauseCrawl,
    /// Nothing.
    None,
}

/// `[full] on_demand`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OnDemand {
    /// Accounts members read move up the crawl queue.
    #[default]
    Members,
    Off,
}

/// `[full_crawl] identity_source`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentitySource {
    /// One directory read per repo, on the crawl's own budget.
    #[default]
    PerDid,
    /// The directory's export, paged in bulk.
    PlcExport,
}

/// `[full_crawl]`: full indexing's history crawl.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FullCrawlConfig {
    /// Off: full indexing stores the network live only.
    pub enabled: bool,
    /// Repositories a second, overall.
    pub repos_per_sec: u32,
    /// Requests a second to one PDS host.
    pub per_pds_rate_per_sec: u32,
    /// Repositories fetched at once.
    pub concurrency: u32,
    /// A larger repository is read per collection instead.
    pub max_car_bytes: u64,
    /// Records older than this many days are not written; 0 writes all.
    pub skip_older_than_days: u32,
    pub identity_source: IdentitySource,
    /// The crawl's own directory reads a second.
    pub plc_rate_per_sec: u32,
    /// Verify each repository's commit against the account's signing key.
    pub verify_signatures: bool,
    /// Retries of a failed repository before it stays incomplete.
    pub max_attempts: u32,
    /// How long a claimed repository is held before another claim may
    /// take it.
    pub claim_lease_secs: u32,
    /// Records applied in one crawl transaction.
    pub batch_ops: u32,
    /// A claimer starts no transaction while live ingest is this many
    /// seconds of input behind, and resumes below a third of it.
    pub yield_above_lag_secs: u32,
}

impl Default for FullCrawlConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            repos_per_sec: 20,
            per_pds_rate_per_sec: 2,
            concurrency: 4,
            max_car_bytes: 67_108_864,
            skip_older_than_days: 0,
            identity_source: IdentitySource::PerDid,
            plc_rate_per_sec: 10,
            verify_signatures: true,
            max_attempts: 10,
            claim_lease_secs: 1800,
            batch_ops: 500,
            yield_above_lag_secs: 30,
        }
    }
}

/// `[full_trial]`: the defaults of a new full trial. Each can be given per
/// trial; none of them refuses a start.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FullTrialConfig {
    /// The trial ends this many hours after it starts (a fraction is
    /// allowed).
    pub hours: Float,
    /// The trial ends when the database has grown by this many GB since the
    /// baseline (a fraction is allowed).
    pub max_added_gb: Float,
    /// The trial ends when the database volume's free space falls under
    /// this share.
    pub end_below_free_percent: u32,
    /// Crawl history during the trial; live only when false.
    pub history: bool,
    /// The trial ends when live ingest's backlog would reach the stream's
    /// bound within `trim_margin_minutes`.
    pub end_on_lag: bool,
    pub trim_margin_minutes: u32,
}

impl Default for FullTrialConfig {
    fn default() -> Self {
        Self { hours: Float(24.0), max_added_gb: Float(50.0), end_below_free_percent: 10, history: false, end_on_lag: true, trim_margin_minutes: 15 }
    }
}

/// `[indexing]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexingConfig {
    /// `None` when the key is absent. The effective value is then `kryphocron_only`,
    /// but only a key written in the file is ever applied (public-indexing
    /// design §3.3).
    pub public_scope: Option<PublicScope>,
    /// How long, in whole hours, a fill waits on its last jobs before
    /// public endpoints are served anyway (public-indexing design §8.5).
    pub fill_max_wait_hours: u32,
}

impl Default for IndexingConfig {
    fn default() -> Self {
        Self {
            public_scope: None,
            fill_max_wait_hours: 24,
        }
    }
}

impl IndexingConfig {
    /// The effective `public_scope`: the file's value, or `kryphocron_only`.
    #[must_use]
    pub fn public_scope(&self) -> PublicScope {
        self.public_scope.unwrap_or_default()
    }
}

/// `scope.policy` (§9.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScopePolicy {
    MembersOnly,
    MembersAndFollows,
    MembersAndInteractions,
    #[default]
    MembersAndOneHop,
}

/// `[scope]` (§9.2, §9.4; scope-recency design §5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScopeConfig {
    pub policy: ScopePolicy,
    /// Extra days an account with no hold left stays in S (0–30).
    pub rebuild_grace_days: u32,
    pub max_follow_scope_per_member: u32,
    /// `R`: days a member's reply or quote holds its subjects (0–3650; 0
    /// turns replies and quotes off as a hold).
    pub reply_quote_days: u32,
    /// `L`: days a member's like or repost holds its subject (0–3650; 0
    /// turns likes and reposts off as a hold).
    pub like_repost_days: u32,
    /// The most accounts one daily sweep removes (1–1,000,000).
    pub sweep_max_purges: u32,
}

impl Default for ScopeConfig {
    fn default() -> Self {
        Self {
            policy: ScopePolicy::MembersAndOneHop,
            rebuild_grace_days: 0,
            max_follow_scope_per_member: 10_000,
            reply_quote_days: 90,
            like_repost_days: 30,
            sweep_max_purges: 5_000,
        }
    }
}

impl ScopeConfig {
    /// The interaction windows as growth and the sweep read them.
    #[must_use]
    pub fn windows(&self) -> ScopeWindows {
        ScopeWindows {
            reply_quote_days: self.reply_quote_days,
            like_repost_days: self.like_repost_days,
        }
    }
}

/// How long each kind of interaction holds its subject (scope-recency
/// design §3.1). A window of 0 turns that kind off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopeWindows {
    pub reply_quote_days: u32,
    pub like_repost_days: u32,
}

impl Default for ScopeWindows {
    fn default() -> Self {
        ScopeConfig::default().windows()
    }
}

/// `[community]` (§9.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommunityConfig {
    pub auto_enroll: bool,
    pub max_auto_enroll_per_hour: u32,
    pub max_members: u32,
    pub never_ready_expiry_days: u32,
    pub enroll_refusal_cache_secs: u64,
    /// Empty means the `community` network's `pds_patterns`.
    pub enroll_pds_patterns: Vec<String>,
    /// `Retry-After` on every `400 NotReady` (design-v3 §II-7.1): a constant,
    /// not an estimate of indexing progress.
    pub not_ready_retry_secs: u64,
    /// `Retry-After` and body `retryAfter` on `503 Reindexing`, and
    /// `getMembership`'s `reindexing` validity (degraded-mode design §3.5,
    /// §3.7): 1 to 3 600.
    pub reindex_retry_secs: u64,
}

impl Default for CommunityConfig {
    fn default() -> Self {
        Self {
            // Off: hosting makes nobody a member unless the operator says so
            // (membership design §3.1, C-M2 (b)).
            auto_enroll: false,
            max_auto_enroll_per_hour: 50,
            max_members: 1000,
            never_ready_expiry_days: 7,
            enroll_refusal_cache_secs: 3600,
            enroll_pds_patterns: Vec::new(),
            not_ready_retry_secs: 5,
            reindex_retry_secs: 30,
        }
    }
}

/// `[invites]`: members earn invite codes and hand them out. Every key is
/// a live setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct InvitesConfig {
    /// The instance switch. Members start earning from the first time it is
    /// turned on.
    pub enabled: bool,
    /// A member's first invite comes this many days after they first became
    /// ready.
    pub first_after_days: u32,
    /// Then one every this many days (at least 1).
    pub every_days: u32,
    /// The most unspent invites a member holds.
    pub max_unused: u32,
    /// A code expires unused after this many days (at least 1).
    pub code_days: u32,
    /// The most joins by invite in one hour; 0 sets no limit of its own.
    pub max_per_hour: u32,
    /// Inviting turns off by itself for a member once this many of their
    /// invitees were sanctioned; 0 never.
    pub auto_disable_after: u32,
}

impl Default for InvitesConfig {
    fn default() -> Self {
        Self { enabled: false, first_after_days: 14, every_days: 7, max_unused: 5, code_days: 30, max_per_hour: 0, auto_disable_after: 0 }
    }
}

/// `[firehose]` (§5.3, §5.11).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FirehoseConfig {
    pub stream_key: String,
    pub group: String,
    pub consumer_name: String,
    pub batch_size: u32,
    pub dead_letter_stream: String,
    pub deterministic_attempts: u32,
    pub dead_letter_maxlen: u64,
    /// Labels (values of `relay_labels`) whose watermarks gate private reads.
    pub private_relays: Vec<String>,
    pub lag_warn_entries: u64,
    pub coverage_window_secs: u64,
    pub coverage_capacity: u64,
    /// Relay URL (the `_relay` field) to short metrics label.
    pub relay_labels: BTreeMap<String, String>,
    /// Relay labels whose relay reader is older than stream capabilities
    /// and runs a non-empty record filter: their copies are set aside for
    /// full indexing.
    pub old_filtered_relays: Vec<String>,
    /// A fallback relay URL to the label of the relay it stands in for,
    /// resolved before every per-relay rule.
    pub relay_aliases: BTreeMap<String, String>,
    /// Drop a relay's copy of a commit another relay's copy already
    /// applied: `"auto"` while indexing the full network, or always on or
    /// off.
    pub dedupe: Dedupe,
    /// How long a seen copy is remembered.
    pub dedupe_window_secs: u64,
    /// The most repos remembered; the least recently seen go first.
    pub dedupe_repos: u64,
    /// Writers applying entries side by side, each repo always on the same
    /// one.
    pub writer_lanes: u32,
    /// The most entries one writer is handed at a time.
    pub lane_queue: u32,
    /// The most commits a writer lane applies in one transaction; 1 is one
    /// transaction per commit. A lane never waits to fill one.
    pub lane_batch: u32,
    /// Write quiet full-arm likes, reposts and follows of a transaction in
    /// multi-row statements.
    pub bulk_arm: bool,
}

/// `[firehose] dedupe`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dedupe {
    /// On while indexing the full network, or while two or more relays
    /// send whole or covered copies.
    #[default]
    Auto,
    On,
    Off,
}

impl Dedupe {
    /// Whether duplicate copies are dropped in this breadth, with `relays`
    /// relays sending whole or covered copies now.
    #[must_use]
    pub fn on(self, full: bool, relays: usize) -> bool {
        match self {
            Self::Auto => full || relays >= 2,
            Self::On => true,
            Self::Off => false,
        }
    }
}

impl Serialize for Dedupe {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Auto => s.serialize_str("auto"),
            Self::On => s.serialize_bool(true),
            Self::Off => s.serialize_bool(false),
        }
    }
}

impl<'de> Deserialize<'de> for Dedupe {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Flag(bool),
            Word(String),
        }
        match Raw::deserialize(d)? {
            Raw::Flag(true) => Ok(Self::On),
            Raw::Flag(false) => Ok(Self::Off),
            Raw::Word(w) if w == "auto" => Ok(Self::Auto),
            Raw::Word(w) => Err(serde::de::Error::custom(format!("dedupe must be \"auto\", true or false, not {w:?}"))),
        }
    }
}

impl Default for FirehoseConfig {
    fn default() -> Self {
        let relay_labels = [
            ("wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos", "bsky"),
            ("wss://relay.fire.hose.cam/xrpc/com.atproto.sync.subscribeRepos", "microcosm"),
        ]
        .into_iter()
        .map(|(url, label)| (url.to_string(), label.to_string()))
        .collect();
        Self {
            stream_key: "firehose:events".to_string(),
            group: "horizon-prism-rs".to_string(),
            consumer_name: "app".to_string(),
            batch_size: 2000,
            dead_letter_stream: "firehose:dead-letters".to_string(),
            deterministic_attempts: 5,
            dead_letter_maxlen: 10_000,
            private_relays: vec!["bsky".to_string(), "microcosm".to_string()],
            lag_warn_entries: 100_000,
            coverage_window_secs: 600,
            coverage_capacity: 3_000_000,
            relay_labels,
            old_filtered_relays: Vec::new(),
            relay_aliases: BTreeMap::new(),
            dedupe: Dedupe::Auto,
            dedupe_window_secs: 600,
            dedupe_repos: 2_000_000,
            writer_lanes: 1,
            lane_queue: 2000,
            lane_batch: 64,
            bulk_arm: true,
        }
    }
}

/// `[identity]` (§6.7).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct IdentityConfig {
    /// PLC directory base URL. The only URL allowed to use plain `http` (§8.5).
    pub plc_url: String,
    /// `did_cache` rows are fresh for this long.
    pub did_fresh_secs: u64,
    /// Stale rows are usable (outside the JWT path) until this age.
    pub did_stale_max_secs: u64,
    /// Capacity of the kryphocron issuer tracker (§6.7).
    pub jwt_issuer_tracker_max: u64,
    /// The shared bucket for request-origin PLC fetches (design-v3 §II-8.3).
    pub plc_request_rate_per_sec: Float,
    pub plc_request_burst: u32,
    /// One requester's identity share: a token per DID or handle resolved.
    pub requester_resolutions_per_sec: Float,
    pub requester_resolutions_burst: u32,
    /// How often one member's DID may be resolved from the issuer-refresh
    /// slice of PLC's member pool.
    pub member_pool_refresh_secs: u64,
    /// `resolveHandle`'s cache (design-v3 §5.11): how many answers it
    /// keeps, and for how long a DID and a "no such handle" each.
    pub resolve_handle_cache_max: u64,
    pub resolve_handle_ttl_secs: u64,
    pub resolve_handle_negative_ttl_secs: u64,
    /// Lodestar, a read-only mirror of the PLC directory that also verifies
    /// handles (lodestar-reads design §2.1). Empty: off. `https` only.
    /// Request-path reads ask it first; plc.directory stays the fallback
    /// and the only source of anything that authorizes.
    pub lodestar_url: String,
    /// Lodestar's own bucket for request-origin calls.
    pub lodestar_request_rate_per_sec: Float,
    pub lodestar_request_burst: u32,
    /// The time limit of one lodestar call, capped by the request's
    /// deadline; 100 to 10 000.
    pub lodestar_timeout_ms: u64,
    /// Accounts the identity refresher looks at side by side.
    pub refresher_concurrency: u32,
    /// The most accounts waiting for the refresher. Past it, waiting
    /// handle and identity checks of accounts that are not members are
    /// dropped; account-status and deletion checks never are.
    pub refresher_queue_max: u64,
}

impl IdentityConfig {
    /// The lodestar base URL without a trailing `/`, or `None` when the
    /// setting is empty (off).
    #[must_use]
    pub fn lodestar(&self) -> Option<&str> {
        let url = self.lodestar_url.trim().trim_end_matches('/');
        (!url.is_empty()).then_some(url)
    }
}

impl Default for IdentityConfig {
    fn default() -> Self {
        Self {
            lodestar_url: String::new(),
            lodestar_request_rate_per_sec: Float(100.0),
            lodestar_request_burst: 200,
            lodestar_timeout_ms: 1500,
            plc_url: "https://plc.directory".to_string(),
            did_fresh_secs: 3600,
            did_stale_max_secs: 86_400,
            jwt_issuer_tracker_max: 20_000,
            plc_request_rate_per_sec: Float(20.0),
            plc_request_burst: 40,
            requester_resolutions_per_sec: Float(5.0),
            requester_resolutions_burst: 25,
            member_pool_refresh_secs: 600,
            resolve_handle_cache_max: 100_000,
            resolve_handle_ttl_secs: 300,
            resolve_handle_negative_ttl_secs: 60,
            refresher_concurrency: 4,
            refresher_queue_max: 100_000,
        }
    }
}

/// `[kryphocron]` (§6.3, §6.4).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct KryphocronConfig {
    pub oracle_freshness_bound_secs: u64,
}

impl Default for KryphocronConfig {
    fn default() -> Self {
        Self {
            oracle_freshness_bound_secs: 120,
        }
    }
}

/// `[private_read.floor_ms]`: whole-handler latency floors (§6.9), per
/// deployment, 0 (off) by default (timing-floors design). Each key is 0 to
/// [`PrivateReadFloors::MAX_MS`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivateReadFloors {
    pub get_posts: u64,
    pub get_post_thread: u64,
    pub get_author_feed: u64,
    pub get_timeline: u64,
    /// `private.getBookmarks` (private posting S3, §3.2).
    pub get_bookmarks: u64,
    /// `private.getLikes` (private posting S5, §3.2).
    pub get_likes: u64,
    /// `private.getRepostedBy` (S5).
    pub get_reposted_by: u64,
    /// `private.getQuotes` (S5).
    pub get_quotes: u64,
    /// `private.listNotifications` (S6).
    pub list_notifications: u64,
    /// `private.getUnreadCount` (S6).
    pub get_unread_count: u64,
    /// `private.getReplies` (S8).
    pub get_replies: u64,
    /// `private.searchPosts` (S11).
    pub search_posts: u64,
}

impl Default for PrivateReadFloors {
    /// Every floor 0: off (timing-floors design). A private post is a public
    /// post under another NSID and its existence is not secret, so a private read answers as soon as it is ready. An
    /// operator who wants floors sets every key.
    fn default() -> Self {
        Self {
            get_posts: 0,
            get_post_thread: 0,
            get_author_feed: 0,
            get_timeline: 0,
            get_bookmarks: 0,
            get_likes: 0,
            get_reposted_by: 0,
            get_quotes: 0,
            list_notifications: 0,
            get_unread_count: 0,
            get_replies: 0,
            search_posts: 0,
        }
    }
}

/// How a deployment's floors are set, for serve's startup log
/// (timing-floors design §2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FloorsSetting {
    /// Every key 0.
    Off,
    /// Every key above 0.
    On,
    /// Some keys above 0 and these at 0: a post can still be timed through
    /// the unfloored endpoints that read it.
    Partial { zero: Vec<&'static str> },
}

impl PrivateReadFloors {
    /// The largest floor a key may take, in milliseconds.
    pub const MAX_MS: u64 = 10_000;

    /// Every key with its value, in declaration order.
    pub fn entries(&self) -> [(&'static str, u64); 12] {
        [
            ("get_posts", self.get_posts),
            ("get_post_thread", self.get_post_thread),
            ("get_author_feed", self.get_author_feed),
            ("get_timeline", self.get_timeline),
            ("get_bookmarks", self.get_bookmarks),
            ("get_likes", self.get_likes),
            ("get_reposted_by", self.get_reposted_by),
            ("get_quotes", self.get_quotes),
            ("list_notifications", self.list_notifications),
            ("get_unread_count", self.get_unread_count),
            ("get_replies", self.get_replies),
            ("search_posts", self.search_posts),
        ]
    }

    /// Off, on, or partial with the zero keys named.
    pub fn setting(&self) -> FloorsSetting {
        let zero: Vec<&'static str> = self
            .entries()
            .into_iter()
            .filter(|(_, ms)| *ms == 0)
            .map(|(key, _)| key)
            .collect();
        match zero.len() {
            0 => FloorsSetting::On,
            12 => FloorsSetting::Off,
            _ => FloorsSetting::Partial { zero },
        }
    }
}

/// `[private_read]` (§6.9).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivateReadConfig {
    pub bind_concurrency: u32,
    /// `Retry-After` on a `getMembership` answer of `indexing`: a polling
    /// hint, not an estimate (private posting §4.1).
    pub membership_retry_after_secs: u64,
    /// How long a client may act on a `getMembership` answer of `member`,
    /// counted from when it received it (`validForSecs`, fast-reads design
    /// §4.1). 60 to 3 600. Reads are authorized per request whatever it is.
    pub membership_valid_for_secs: u64,
    /// The private-threads walk's bound (private-threads design §2.3,
    /// C-T12): a reply's chain of parents is walked at most this many
    /// stored rows. 1 to 100.
    pub max_chain: u32,
    /// A paged read (`getAuthorFeed`, `getTimeline`, `getQuotes`,
    /// `getReplies`' page) reads at most this many times its `limit` in
    /// candidates through the pipeline (private-threads design §3.3).
    pub page_reads_factor: u32,
    /// The largest batch of candidate rows one statement evaluates when a
    /// batched read asks for more after a short batch (private-threads
    /// design §3.2.1).
    pub walk_batch_max: u32,
    /// While private reads are degraded (the private watermark is stale),
    /// serve a read whose every repository Prism holds up to its head,
    /// checked per read (degraded-mode design §2, DM-C9). Off: every
    /// private read misses while degraded, as before.
    pub head_fallback: bool,
    /// `retryAfter` while degraded is a quarter of the private watermark's
    /// delay within these bounds, in seconds (degraded-mode design §3.7):
    /// min 1 to 3 600, max at least min and at most 3 600.
    pub degraded_retry_min_secs: u64,
    pub degraded_retry_max_secs: u64,
    pub floor_ms: PrivateReadFloors,
}

impl Default for PrivateReadConfig {
    fn default() -> Self {
        Self {
            bind_concurrency: 8,
            membership_retry_after_secs: 5,
            membership_valid_for_secs: 3600,
            max_chain: 16,
            page_reads_factor: 2,
            walk_batch_max: 1000,
            head_fallback: true,
            degraded_retry_min_secs: 30,
            degraded_retry_max_secs: 300,
            floor_ms: PrivateReadFloors::default(),
        }
    }
}

/// `[bench]` (private-threads design §4, §5): the B-5 bench's head source.
/// Exists only under the `bench-heads` feature, so a deploy build refuses a
/// config that names it.
#[cfg(feature = "bench-heads")]
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BenchConfig {
    /// The heads `BenchHeadSource` answers: one `did rev` or `did fail`
    /// per line. Required under the feature.
    pub heads_file: Option<std::path::PathBuf>,
}

/// `[standin]` (stand-in design §3.2): the Phase B test origins a feature
/// build may reach. Exists only under its feature, so a deploy build
/// refuses a config that names it.
#[cfg(feature = "standin-hosts")]
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StandinConfig {
    pub hosts: Vec<StandinHost>,
}

/// One listed origin and the intents whose clients may reach it.
#[cfg(feature = "standin-hosts")]
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StandinHost {
    /// `http://<private IP literal>:<port>`, in canonical form.
    pub origin: String,
    pub intents: Vec<StandinIntent>,
}

/// The intents an origin can be listed for. `viewer_private` is not one.
#[cfg(feature = "standin-hosts")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StandinIntent {
    Public,
    Internal,
}

/// `[private_notify]` (private posting §4.8, C-11). The section is never
/// named after the private table (§3.1's names table).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivateNotifyConfig {
    /// A write that is not live (backfill, catch-up, `requestRecord`,
    /// dead-letter replay) notifies only for a record created within this
    /// many hours. So does a live update of a private post (a live create
    /// notifies at any age): a PDS rewriting its posts notifies no one again.
    pub backfill_max_age_hours: u32,
    /// The most accounts one member may subscribe to privately
    /// (`putActivitySubscription`, private-activity-subs design §4.1): 1 to
    /// 3000, since Horizon reads the list to at most 30 pages of 100.
    /// Separate from `activity_subscriptions.max_per_actor`.
    pub activity_subscriptions_max: u32,
    /// How long after a private post is first stored its subscribed-post
    /// fan-out may still start an attempt (private-activity-subs design
    /// §5.6): 10 to 120 seconds. Past it the post notifies nobody it has
    /// not notified yet.
    pub subscribed_post_retry_secs: u32,
}

impl Default for PrivateNotifyConfig {
    fn default() -> Self {
        Self {
            backfill_max_age_hours: 48,
            activity_subscriptions_max: 1000,
            subscribed_post_retry_secs: 120,
        }
    }
}

/// `[private_push]`: a push service told which members have new private
/// notifications. Each call carries only DIDs. With `url` unset, no call is
/// ever made. File-only; a restart applies it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivatePushConfig {
    /// Base URL of the push service; `https` only. It is called at
    /// `/xrpc/app.nearhorizon.push.notify`.
    pub url: Option<String>,
    /// The push service's DID: the service JWT's `aud`.
    pub service_did: Option<String>,
    /// How long new notifications are gathered before one call: 1 to 60.
    pub batch_secs: u64,
    /// One call's timeout.
    pub timeout_ms: u64,
    /// Notifications waiting to be sent; past it new ones are dropped.
    pub max_pending: usize,
}

impl Default for PrivatePushConfig {
    fn default() -> Self {
        Self {
            url: None,
            service_did: None,
            batch_secs: 2,
            timeout_ms: 5000,
            max_pending: 10_000,
        }
    }
}

/// `[private_any_pds]` (private-encode design §7, S4, re-keyed when
/// `encodePost` was withdrawn on 2026-10-21): whether private posts from
/// any PDS are fully served, which means a private post must carry encoded
/// content. While on, `getMembership` lists `private.anyPds` and a
/// `postPrivate` with no `encodedContent` is a uniform miss for every
/// reader, its author included. File-only; a restart applies it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivateAnyPdsConfig {
    pub enabled: bool,
}

impl Default for PrivateAnyPdsConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// `[moderation]`: the moderation services this Prism serves.
/// `services` names them by DID. Each one may call the
/// `tools.cairn.appview.*` methods, with a service token from its DID,
/// bare or in the labeler form (`<did>#atproto_labeler`). Empty by default:
/// those methods then refuse every caller. An entry that is not a DID, is
/// this Prism's own service DID, or repeats an earlier one, is set aside. A
/// restart applies it.
///
/// `kryphocron_services`: kryphocron moderation services by DID. Prism
/// reads their label streams with its service token and applies their
/// labels to kryphocron records only. Of Prism's moderation methods they
/// may call only `getRestoreStates`. Set aside like `services`, and also when
/// the DID is in `services`, where it keeps its public role. Moving a
/// service between the lists ends the takedowns it made under the other,
/// and its stream is read again from the start.
///
/// When a service's takedown ends, Prism fetches what it removed again.
/// `restore_wait_hours` is how long it keeps trying while the PDS still
/// takes the subject down (24 by default, at least 1);
/// `restore_notfound_hours` how long while the PDS answers a plain
/// not-found (1 by default, at least 1, at most `restore_wait_hours`).
///
/// `label_service`: the moderation service Prism sends its labels and
/// takedowns to, by DID: one of `services`. Empty: Prism applies its own
/// labels. Set, Prism applies none itself: Add a label, Remove and
/// takedowns ask this service, which applies and signs them, and its label
/// stream brings them back. A restart applies it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModerationConfig {
    pub services: Vec<String>,
    pub kryphocron_services: Vec<String>,
    pub restore_wait_hours: u32,
    pub restore_notfound_hours: u32,
    pub label_service: String,
}

impl Default for ModerationConfig {
    fn default() -> Self {
        Self { services: Vec::new(), kryphocron_services: Vec::new(), restore_wait_hours: 24, restore_notfound_hours: 1, label_service: String::new() }
    }
}

impl ModerationConfig {
    /// `label_service`, when set.
    #[must_use]
    pub fn label_service(&self) -> Option<&str> {
        Some(self.label_service.as_str()).filter(|s| !s.is_empty())
    }

    /// Every configured service with its role, public first.
    #[must_use]
    pub fn sources(&self) -> Vec<(String, crate::moderation::subscriber::Role)> {
        use crate::moderation::subscriber::Role;
        self.services.iter().map(|d| (d.clone(), Role::Public)).chain(self.kryphocron_services.iter().map(|d| (d.clone(), Role::Kryphocron))).collect()
    }
}

/// `[private_search]` (private posting §4.17, C-8): the bounded scan of
/// `private.searchPosts`. No index of decoded text exists; each page reads
/// at most `scan_candidates` prefilter-passing rows within `span_hours`
/// below its cursor, and the search reaches back `max_age_days` from its
/// first page. All positive, and `span_hours ≤ 24 × max_age_days`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PrivateSearchConfig {
    /// Prefilter-passing rows a page reads at most.
    pub scan_candidates: u32,
    /// The time span below the cursor a page scans.
    pub span_hours: u32,
    /// How far back from its first page's request time a search reaches.
    pub max_age_days: u32,
}

impl Default for PrivateSearchConfig {
    fn default() -> Self {
        Self {
            scan_candidates: 300,
            span_hours: 168,
            max_age_days: 365,
        }
    }
}

/// `[sync]`: repo-head check budgets (§6.11.3).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SyncConfig {
    pub head_max_age_secs: u64,
    pub max_head_fetches_per_request: u32,
    pub head_fetch_timeout_ms: u64,
    pub divergence_grace_secs: u64,
    pub max_probe_rate_per_host: u32,
    pub read_fetch_rate_per_host: u32,
    /// Each PDS host's bucket for listings made while serving public
    /// requests (design-v3 §II-6.11.3).
    pub public_fallback_rate_per_host: Float,
    /// How many hosts have such a bucket at once.
    pub max_public_fallback_hosts: u64,
    /// Each PDS host's bucket for `requestRecord`'s catch-up listings
    /// (private posting §3.8). It never waits: no token stops the catch-up.
    pub catch_up_rate_per_host: u32,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            head_max_age_secs: 60,
            max_head_fetches_per_request: 16,
            head_fetch_timeout_ms: 500,
            divergence_grace_secs: 300,
            max_probe_rate_per_host: 25,
            read_fetch_rate_per_host: 25,
            public_fallback_rate_per_host: Float(25.0),
            max_public_fallback_hosts: 100_000,
            catch_up_rate_per_host: 10,
        }
    }
}

/// `[index_request]`: `requestRecord`'s catch-up of the caller's
/// authorization collections (private posting §3.8).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct IndexRequestConfig {
    /// At most one catch-up per DID within this many seconds.
    pub catch_up_min_interval_secs: u64,
    /// `listRecords` pages one catch-up may fetch, over every collection.
    pub catch_up_max_pages: u32,
}

impl Default for IndexRequestConfig {
    fn default() -> Self {
        Self {
            catch_up_min_interval_secs: 10,
            catch_up_max_pages: 8,
        }
    }
}

/// `[db]` (§6.11.7).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DbConfig {
    pub lock_timeout_secs: u64,
    /// The database connections Prism opens at most: `"auto"` sizes the
    /// pool from the writers that hold connections, or a number.
    pub pool_size: PoolSize,
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            lock_timeout_secs: 30,
            pool_size: PoolSize::Auto,
        }
    }
}

/// `[db] pool_size`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PoolSize {
    /// 16, plus one connection for each writer lane, history-crawl claimer
    /// and backfill worker, and one for the counts folder.
    #[default]
    Auto,
    Fixed(u32),
}

impl PoolSize {
    /// Connections that are not a writer's: HTTP reads, samplers and the
    /// other background tasks.
    pub const BASE: u32 = 16;

    /// The pool's size for `file`.
    #[must_use]
    pub fn connections(self, file: &FileConfig) -> u32 {
        match self {
            Self::Fixed(n) => n,
            Self::Auto => Self::BASE
                .saturating_add(1)
                .saturating_add(file.firehose.writer_lanes)
                .saturating_add(file.full_crawl.concurrency)
                .saturating_add(file.backfill.concurrency),
        }
    }
}

impl Serialize for PoolSize {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Auto => s.serialize_str("auto"),
            Self::Fixed(n) => s.serialize_u32(*n),
        }
    }
}

impl<'de> Deserialize<'de> for PoolSize {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Number(u32),
            Word(String),
        }
        match Raw::deserialize(d)? {
            Raw::Number(n) => Ok(Self::Fixed(n)),
            Raw::Word(w) if w == "auto" => Ok(Self::Auto),
            Raw::Word(w) => Err(serde::de::Error::custom(format!("pool_size must be \"auto\" or a number, not {w:?}"))),
        }
    }
}

/// `[admin]` (§3.3; admin-ui design §3, §5.4, §13). All file-only.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AdminConfig {
    pub command_timeout_secs: u64,
    /// Serve the web admin UI under `/admin`. With `false` no `/admin` route
    /// is mounted and the CLI is the whole admin surface.
    pub web_ui: bool,
    /// An admin UI session ends after this long without a request.
    pub session_idle_secs: u64,
    /// An admin UI session ends this long after sign-in, whatever its use.
    pub session_max_secs: u64,
    /// Lines of the live feed show the first 100 characters of a written
    /// public post (admin-ui-live-feed design §5.2, C-F1).
    pub live_feed_snippets: bool,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            command_timeout_secs: 600,
            web_ui: true,
            // 30 days unused, a year in all: an operator stays signed in for
            // days, as on Bluesky.
            session_idle_secs: 2_592_000,
            session_max_secs: 31_536_000,
            live_feed_snippets: true,
        }
    }
}

/// `[public_page]` (public-page design §8): the read-only page at `/` and
/// its live feed of relay events. All file-only, applied at a restart.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PublicPageConfig {
    /// Serve the page. With `false` none of its routes is mounted, so `/`
    /// stays a 404.
    pub enabled: bool,
    /// The page's title; empty is the public hostname.
    pub name: String,
    /// The operator's own text: plain text, blank lines start paragraphs.
    pub about: String,
    /// Plain text; an `https:` or `mailto:` value is shown as a link.
    pub contact: String,
    /// The apps the operator says use this instance.
    pub clients: Vec<PublicPageClient>,
    /// A link to the source; empty shows none.
    pub source_url: String,
    /// The live feed of relay events at `/live`.
    pub live_feed: bool,
    /// Live-feed viewers at once, the bandwidth control.
    pub live_max_viewers: u32,
}

impl Default for PublicPageConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            name: String::new(),
            about: String::new(),
            contact: String::new(),
            clients: Vec::new(),
            source_url: String::new(),
            live_feed: true,
            live_max_viewers: 50,
        }
    }
}

/// One `[[public_page.clients]]` entry.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublicPageClient {
    pub name: String,
    /// `https:` only.
    pub url: String,
}

/// `[cache]` (§7.6).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    pub read_time_bytes: u64,
    /// The per-viewer private cache of viewer-private fetches (design-v4
    /// §8.1): entry lifetime, entries over all viewers, entries per viewer.
    pub viewer_private_ttl_secs: u64,
    pub viewer_private_max: u64,
    pub viewer_private_per_viewer_max: u64,
    /// Lifetime of a `rt:profile:` entry (design-v4 §8.1, profile refresh).
    pub profile_ttl_secs: u64,
    /// Lifetime of a `rt:profile-neg:` entry; at most `profile_ttl_secs`.
    pub profile_negative_ttl_secs: u64,
    /// DIDs the background profile refresh queue holds at most.
    pub profile_refresh_max: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            read_time_bytes: 256 * 1024 * 1024,
            viewer_private_ttl_secs: 3600,
            viewer_private_max: 50_000,
            viewer_private_per_viewer_max: 500,
            profile_ttl_secs: 3600,
            profile_negative_ttl_secs: 900,
            profile_refresh_max: 10_000,
        }
    }
}

/// `counts.public_source` (§9.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CountsSource {
    Local,
    #[default]
    LocalThenConstellation,
}

/// `[counts]` (§9.6).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CountsConfig {
    pub public_source: CountsSource,
    pub fresh_secs: u64,
    pub stale_max_secs: u64,
    pub sync_timeout_ms: u64,
    pub refresh_rate_per_sec: u32,
    pub refresh_queue_max: u64,
    /// The local counts folder: how often it applies the count log to the
    /// count tables, so how far counts may run behind ingest.
    pub fold_interval_ms: u64,
    /// Log rows one fold transaction takes at most: a larger log is folded
    /// in slices of about this many.
    pub fold_slice_rows: u64,
}

impl Default for CountsConfig {
    fn default() -> Self {
        Self {
            public_source: CountsSource::LocalThenConstellation,
            fresh_secs: 300,
            stale_max_secs: 86_400,
            sync_timeout_ms: 800,
            refresh_rate_per_sec: 20,
            refresh_queue_max: 100_000,
            fold_interval_ms: 1000,
            fold_slice_rows: 100_000,
        }
    }
}

/// `[microcosm]` (§2.4).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MicrocosmConfig {
    pub slingshot_url: String,
    pub constellation_url: String,
    /// The shared buckets for request-origin calls (design-v3 §II-8.3).
    pub slingshot_rate_per_sec: Float,
    pub slingshot_burst: u32,
    pub constellation_rate_per_sec: Float,
    pub constellation_burst: u32,
}

impl Default for MicrocosmConfig {
    fn default() -> Self {
        Self {
            slingshot_url: "https://slingshot.microcosm.blue".to_string(),
            constellation_url: "https://constellation.microcosm.blue".to_string(),
            slingshot_rate_per_sec: Float(50.0),
            slingshot_burst: 100,
            constellation_rate_per_sec: Float(50.0),
            constellation_burst: 100,
        }
    }
}

/// `[backfill]` (§5.10).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackfillConfig {
    pub concurrency: u32,
    pub per_pds_rate_per_sec: u32,
    pub full_listing_ceiling: u64,
    pub retry_every_hours: u32,
    pub reconcile_confirm_limit: u32,
    /// The follows a `following` owner's pass lists at most (S10, C-F2).
    /// Over it, the owner's `following` audiences are read by the owner
    /// alone.
    pub follows_pass_ceiling: u64,
}

impl Default for BackfillConfig {
    fn default() -> Self {
        Self {
            concurrency: 4,
            per_pds_rate_per_sec: 5,
            full_listing_ceiling: 1_000_000,
            retry_every_hours: 6,
            reconcile_confirm_limit: 1000,
            follows_pass_ceiling: 50_000,
        }
    }
}

/// A UTC time of day written `HH:MM` (`retention.run_at_utc`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct UtcTimeOfDay {
    hour: u8,
    minute: u8,
}

impl UtcTimeOfDay {
    /// Construct a time of day; `None` when out of range.
    #[must_use]
    pub fn new(hour: u8, minute: u8) -> Option<Self> {
        (hour < 24 && minute < 60).then_some(Self { hour, minute })
    }

    #[must_use]
    pub fn hour(&self) -> u8 {
        self.hour
    }

    #[must_use]
    pub fn minute(&self) -> u8 {
        self.minute
    }

    /// Seconds after 00:00 UTC.
    #[must_use]
    pub fn seconds_after_midnight(&self) -> u32 {
        u32::from(self.hour) * 3600 + u32::from(self.minute) * 60
    }
}

impl TryFrom<String> for UtcTimeOfDay {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let invalid = || format!("expected HH:MM (UTC), got {value:?}");
        let (h, m) = value.split_once(':').ok_or_else(invalid)?;
        if h.len() != 2 || m.len() != 2 {
            return Err(invalid());
        }
        let hour: u8 = h.parse().map_err(|_| invalid())?;
        let minute: u8 = m.parse().map_err(|_| invalid())?;
        Self::new(hour, minute).ok_or_else(invalid)
    }
}

impl From<UtcTimeOfDay> for String {
    fn from(t: UtcTimeOfDay) -> Self {
        t.to_string()
    }
}

impl fmt::Display for UtcTimeOfDay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:02}:{:02}", self.hour, self.minute)
    }
}

/// `[retention]` (§4.4).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionConfig {
    /// Age cap for unprotected S-class rows; 0 disables it.
    pub max_age_days: u32,
    pub tombstone_days: u32,
    pub notification_days: u32,
    pub run_at_utc: UtcTimeOfDay,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            max_age_days: 0,
            tombstone_days: 7,
            notification_days: 90,
            run_at_utc: UtcTimeOfDay { hour: 4, minute: 0 },
        }
    }
}

/// `[storage]` (§4.6).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    /// The space the database may use. `None` (the default) is no budget:
    /// no ratio, no budget warnings, and an amber Health check.
    pub budget_bytes: Option<u64>,
}

/// Upstream auth mode for a routing-table network (§8.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NetworkAuth {
    Unauth,
    ServiceJwt,
}

/// One `[[constellation.networks]]` entry (§8.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkConfig {
    pub name: String,
    /// Exact hosts or `*.suffix` patterns (§8.2).
    #[serde(default)]
    pub pds_patterns: Vec<String>,
    /// Upstream AppView base URL, or `local` for the community network.
    pub appview_url: String,
    pub auth: NetworkAuth,
    /// Audience DID for `service_jwt` mode.
    #[serde(default)]
    pub appview_did: String,
    /// Per-network token bucket (§8.3); absent for the local network.
    #[serde(default)]
    pub rate_per_sec: Option<u32>,
    #[serde(default)]
    pub burst: Option<u32>,
    pub enabled: bool,
    /// The background profile refresh's own bucket for this network
    /// (design-v4 §8.1): never drawn by a request. Accepted and ignored on
    /// the local network.
    #[serde(default = "background_rate_per_sec")]
    pub background_rate_per_sec: Float,
    #[serde(default = "background_burst")]
    pub background_burst: u32,
}

/// `background_rate_per_sec`'s default.
#[must_use]
pub fn background_rate_per_sec() -> Float {
    Float(1.0)
}

/// `background_burst`'s default.
#[must_use]
pub fn background_burst() -> u32 {
    2
}

/// `[constellation.cascade]` (§8.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct CascadeConfig {
    pub order: Vec<String>,
}

impl Default for CascadeConfig {
    fn default() -> Self {
        Self {
            order: vec!["bluesky".to_string()],
        }
    }
}

/// `[constellation]`: the multi-AppView routing table (§8.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConstellationConfig {
    pub networks: Vec<NetworkConfig>,
    pub cascade: CascadeConfig,
    /// One requester's fair share of a pool, in (0, 1] (design-v3 §II-8.3).
    pub requester_share: Float,
    /// The part of every shared bucket that non-members draw on, in (0, 1).
    pub nonmember_fraction: Float,
    /// Capacity of the per-requester share cache.
    pub requester_share_max_entries: u64,
}

#[cfg(any(test, feature = "testing"))]
impl ConstellationConfig {
    /// The defaults plus a second AppView network, `community-a`, placed
    /// before `community` and last in the cascade. For tests.
    #[must_use]
    pub fn with_example() -> Self {
        let mut c = Self::default();
        let mut n = c.networks[0].clone();
        n.name = "community-a".to_string();
        n.pds_patterns = vec!["community-a.example".to_string(), "*.community-a.example".to_string()];
        n.appview_url = "https://api.community-a.example".to_string();
        n.rate_per_sec = Some(10);
        n.burst = Some(20);
        let at = c.networks.iter().position(|n| n.name == COMMUNITY_NETWORK).unwrap_or(c.networks.len());
        c.networks.insert(at, n);
        c.cascade.order.push("community-a".to_string());
        c
    }
}

/// The `appview_url` value marking the network served by this AppView.
pub const LOCAL_APPVIEW: &str = "local";

/// The network name for the community served by this AppView.
pub const COMMUNITY_NETWORK: &str = "community";

impl Default for ConstellationConfig {
    fn default() -> Self {
        let network = |name: &str,
                       patterns: &[&str],
                       url: &str,
                       auth: NetworkAuth,
                       rate: Option<(u32, u32)>,
                       enabled: bool| NetworkConfig {
            name: name.to_string(),
            pds_patterns: patterns.iter().map(|p| (*p).to_string()).collect(),
            appview_url: url.to_string(),
            auth,
            appview_did: String::new(),
            rate_per_sec: rate.map(|(r, _)| r),
            burst: rate.map(|(_, b)| b),
            enabled,
            background_rate_per_sec: background_rate_per_sec(),
            background_burst: background_burst(),
        };
        Self {
            networks: vec![
                network(
                    "bluesky",
                    &["*.host.bsky.network", "bsky.social"],
                    // Not public.api.bsky.app: that endpoint applies only
                    // Bluesky's own labeler, so a reader's labelers never
                    // come back as applied (2026-10-26).
                    "https://api.bsky.app",
                    NetworkAuth::Unauth,
                    Some((20, 40)),
                    true,
                ),
                network(
                    COMMUNITY_NETWORK,
                    &[],
                    LOCAL_APPVIEW,
                    NetworkAuth::Unauth,
                    None,
                    true,
                ),
            ],
            cascade: CascadeConfig::default(),
            requester_share: Float(0.25),
            nonmember_fraction: Float(0.5),
            requester_share_max_entries: 200_000,
        }
    }
}

impl ConstellationConfig {
    /// The network named `community`, which validation guarantees exists.
    #[must_use]
    pub fn community(&self) -> Option<&NetworkConfig> {
        self.networks.iter().find(|n| n.name == COMMUNITY_NETWORK)
    }
}

/// `[features]` (design-v3 §6.6). Every flag is `false` in v0.1, and a flag
/// may be `true` only for a surface this build implements.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FeaturesConfig {
    pub feed_generators: bool,
    pub embed_external_view: bool,
    /// Removed: the live admin setting `verification.enabled` replaces it.
    /// Still parsed, and ignored, so that app.toml files that list it load.
    pub verification: Option<bool>,
    /// Removed: `[services.push].state` replaces it (§6.7.2.5). Still parsed
    /// so that validation can name the replacement key.
    pub push: Option<bool>,
    /// Removed: `[services.age_assurance].state` replaces it.
    pub age_assurance: Option<bool>,
    /// Removed: `[services.contact].state` replaces it.
    pub contact: Option<bool>,
}

impl FeaturesConfig {
    /// Whether the named feature flag is on. An unknown name is off.
    #[must_use]
    pub fn enabled(&self, feature: &str) -> bool {
        match feature {
            "feed_generators" => self.feed_generators,
            "embed_external_view" => self.embed_external_view,
            _ => false,
        }
    }
}

/// `[honest_501]` (design-v3 §6.1, §6.6).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Honest501Config {
    /// The `<link>` of every 501 message. Empty drops the sentence that
    /// contains it.
    pub status_url: String,
    /// Per-NSID message overrides, merged over the compiled defaults.
    pub messages: BTreeMap<String, String>,
    /// The message of a public endpoint while public indexing is off
    /// (public-indexing design §6). `None` keeps the compiled one.
    pub public_off_message: Option<String>,
    /// The same while public indexing is being turned on.
    pub public_filling_message: Option<String>,
}

/// The state of a `[services.<name>]` block (design-v3 §6.7.2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ServiceState {
    #[default]
    Disabled,
    Proxy,
    Serve,
}

impl ServiceState {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Proxy => "proxy",
            Self::Serve => "serve",
        }
    }
}

/// One `[services.<name>]` block (design-v3 §6.7.2). Every key but `state`
/// and `methods` is accepted only with `state = "proxy"`; `crate::services`
/// validates the rest.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServiceConfig {
    pub state: ServiceState,
    pub proxy_url: Option<String>,
    pub aud_fragments: Option<Vec<String>>,
    pub timeout_ms: Option<u64>,
    pub body_read_timeout_ms: Option<u64>,
    pub max_request_bytes: Option<u64>,
    pub max_response_bytes: Option<u64>,
    pub max_in_flight: Option<u64>,
    pub rate_per_sec: Option<u32>,
    pub burst: Option<u32>,
    pub allow_private_network: Option<bool>,
    /// NSID to `"GET"` or `"POST"`: required on a custom service, rejected
    /// on a built-in one.
    pub methods: Option<BTreeMap<String, String>>,
}

/// A decimal config value. Compared bitwise, so the config stays `Eq` (a NaN
/// equals itself here; validation rejects one anyway).
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(transparent)]
pub struct Float(pub f64);

impl PartialEq for Float {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for Float {}

/// `[schema_backfill]`: the post-migration column backfill (design-v3 §12.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchemaBackfillConfig {
    /// Rows per batch.
    pub batch_size: u32,
    /// Pause between batches.
    pub pause_ms: u64,
}

impl Default for SchemaBackfillConfig {
    fn default() -> Self {
        Self {
            batch_size: 10_000,
            pause_ms: 100,
        }
    }
}

/// `[schema_index]`: the post-migration index builds (design-v3 §12.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchemaIndexConfig {
    /// The first wait after a failed build; it doubles up to an hour.
    pub retry_backoff_secs: u64,
}

impl Default for SchemaIndexConfig {
    fn default() -> Self {
        Self { retry_backoff_secs: 300 }
    }
}

/// `[thread]`: bounds on one thread response (design-v3 §5.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadConfig {
    /// Nodes in one response: anchor, parents and replies.
    pub max_nodes: u32,
    /// Replies Constellation is asked for per node.
    pub constellation_replies_per_node: u32,
    /// Posts fetched from Slingshot for one response.
    pub max_remote_fetches: u32,
}

impl Default for ThreadConfig {
    fn default() -> Self {
        Self {
            max_nodes: 200,
            constellation_replies_per_node: 50,
            max_remote_fetches: 100,
        }
    }
}

/// `[thread_mutes]`: the cap on one member's muted threads (design-v3 §4.5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadMutesConfig {
    /// Threads one member may have muted; `muteThread` past it is a 400.
    pub max_per_actor: u32,
}

impl Default for ThreadMutesConfig {
    fn default() -> Self {
        Self { max_per_actor: 10_000 }
    }
}

/// `[activity_subscriptions]`: the cap on one member's subscriptions
/// (design-v3 §4.5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ActivitySubscriptionsConfig {
    /// Accounts one member may subscribe to; a new one past it is a 400.
    pub max_per_actor: u32,
}

impl Default for ActivitySubscriptionsConfig {
    fn default() -> Self {
        Self { max_per_actor: 1000 }
    }
}

/// `bookmarks.emit_count` (design-v3 §8.2, locked decision 27): when a
/// post view carries `bookmarkCount`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BookmarkCount {
    /// Never: safe at any size.
    #[default]
    Never,
    /// Only when the count is at least `bookmarks.count_floor`.
    AboveFloor,
    /// Always, zero included.
    Always,
}

/// `[bookmarks]` (design-v3 §5.8, §8.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BookmarksConfig {
    /// Posts one member may bookmark; another past it is a 400.
    pub max_per_actor: u32,
    pub emit_count: BookmarkCount,
    /// The smallest count `above_floor` shows.
    pub count_floor: u32,
}

impl Default for BookmarksConfig {
    fn default() -> Self {
        Self {
            max_per_actor: 50_000,
            emit_count: BookmarkCount::Never,
            count_floor: 10,
        }
    }
}

/// `video.playback` (private-posting design, Addendum A): how a public
/// post's video embed's view is built. A private post's video always plays
/// from the MP4 blob on the author's PDS, whatever this says
/// (private-video-pds design).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoPlayback {
    /// HLS on the video CDN (`video.cdn_url`), with a thumbnail. The URLs
    /// are computed; no request is made to the CDN.
    #[default]
    BskyCdn,
    /// The MP4 blob on the author's PDS, with no thumbnail.
    PdsBlob,
}

/// `[video]` (private-posting design, Addendum A, as amended by the
/// private-video-pds design): public posts' videos only.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VideoConfig {
    pub playback: VideoPlayback,
    /// The CDN base under `bsky_cdn`: an `https` URL.
    pub cdn_url: String,
}

impl Default for VideoConfig {
    fn default() -> Self {
        Self {
            playback: VideoPlayback::BskyCdn,
            cdn_url: "https://video.bsky.app".to_string(),
        }
    }
}

/// `[labelers]` (design-v3 §5.7).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LabelersConfig {
    /// Labelers one `getServices` request may name.
    pub get_services_max_dids: u32,
}

impl Default for LabelersConfig {
    fn default() -> Self {
        Self { get_services_max_dids: 50 }
    }
}

/// `[labels]` (design-v3 §5.12).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LabelsConfig {
    /// Patterns one `queryLabels` request may carry.
    pub query_max_patterns: u32,
}

impl Default for LabelsConfig {
    fn default() -> Self {
        Self { query_max_patterns: 25 }
    }
}

/// `[drafts]` (design-v3 §5.9).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct DraftsConfig {
    /// Drafts one member may keep; another past it is `DraftLimitReached`.
    pub max_per_actor: u32,
    /// The largest stored draft, as serialized JSON.
    pub max_bytes: u32,
}

impl Default for DraftsConfig {
    fn default() -> Self {
        Self {
            max_per_actor: 1000,
            max_bytes: 1024 * 1024,
        }
    }
}

/// `[notifications]` (design-v3 §5.6).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct NotificationsConfig {
    /// How old a post may be and still be announced to its author's
    /// subscribers.
    pub subscribed_post_max_age_secs: u32,
}

impl Default for NotificationsConfig {
    fn default() -> Self {
        Self {
            subscribed_post_max_age_secs: 86_400,
        }
    }
}

/// `[farsight]`: the block and block-list index this AppView asks about
/// inbound list blocks (design-v3 §5.14.4). With `url` unset, no call is
/// ever made.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FarsightConfig {
    /// Base URL of the Farsight instance; `https` only.
    pub url: Option<String>,
    /// One `checkBlocks` call, and all one request may wait on Farsight.
    pub timeout_ms: u64,
    /// Lifetime of a cached pair answer.
    pub cache_ttl_secs: u64,
    pub cache_entries_per_viewer: u64,
    pub cache_entries_total: u64,
    /// Chunks of up to 100 accounts one request may ask about.
    pub max_calls_per_request: u32,
    pub rate_per_sec: Float,
    pub burst: u32,
    /// One requester's share of that bucket.
    pub requester_share: Float,
    /// The budget of `app.nearhorizon.blocks.check` and of the private
    /// tier's block check: calls a second to Farsight, apart from
    /// `rate_per_sec`, with no shares. Only overload protection: Horizon
    /// asks once per screen and must not be throttled.
    pub blocks_check_rate_per_sec: Float,
    pub blocks_check_burst: u32,
    /// Whether enrolling a member asks Farsight to read its repository.
    pub prime_on_enroll: bool,
    /// `[farsight.fallback]`: off by default.
    pub fallback: FarsightFallbackConfig,
    /// `[farsight.memory]`: off by default.
    pub memory: FarsightMemoryConfig,
}

/// `[farsight.memory]` (design-v3 §5.14.18; proposed locked decision 39):
/// remember, per ready member and for a bounded time, the inbound list
/// blocks a live answer reported, so they keep applying while Farsight
/// gives no answer and across a restart. Off by default. The numbers are
/// signed and, with the switch off, only parsed.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FarsightMemoryConfig {
    pub enabled: bool,
    /// A remembered block applies until this long after it was last
    /// confirmed.
    pub retention_hours: i64,
    /// Blocks remembered for one member.
    pub max_per_viewer: i64,
    /// Blocks remembered in all.
    pub max_total: i64,
}

impl Default for FarsightMemoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            retention_hours: 24,
            max_per_viewer: 1000,
            max_total: 100_000,
        }
    }
}

/// `[farsight.fallback]` (design-v3 §5.14.17; proposed locked decision
/// 39): while Farsight is down, a ready member's ordinary render may ask
/// one AppView of the routing table who blocks the member through a list.
/// Off by default. The numbers are signed so that a negative value is out
/// of range rather than of the wrong type: with the switch off they are
/// only parsed, and a config that never enables the fallback always
/// starts.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FarsightFallbackConfig {
    pub enabled: bool,
    /// The `name` of a `[[constellation.networks]]` entry; its
    /// `appview_url` is the AppView asked.
    pub network: String,
    /// One fallback call, and all one request may wait on the fallback.
    pub timeout_ms: i64,
    /// Calls of up to 30 accounts one request may make.
    pub max_calls_per_request: i64,
    /// Lifetime of a fallback result.
    pub cache_ttl_secs: i64,
    /// The fallback's own request bucket.
    pub rate_per_sec: Float,
    pub burst: i64,
    /// One requester's share of that bucket.
    pub requester_share: Float,
}

impl Default for FarsightFallbackConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            network: "bluesky".to_string(),
            timeout_ms: 1000,
            max_calls_per_request: 2,
            cache_ttl_secs: 300,
            rate_per_sec: Float(10.0),
            burst: 20,
            requester_share: Float(0.25),
        }
    }
}

impl Default for FarsightConfig {
    fn default() -> Self {
        Self {
            url: None,
            timeout_ms: 500,
            cache_ttl_secs: 30,
            cache_entries_per_viewer: 2000,
            cache_entries_total: 200_000,
            max_calls_per_request: 3,
            rate_per_sec: Float(50.0),
            burst: 100,
            requester_share: Float(0.25),
            blocks_check_rate_per_sec: Float(500.0),
            blocks_check_burst: 1000,
            prime_on_enroll: true,
            fallback: FarsightFallbackConfig::default(),
            memory: FarsightMemoryConfig::default(),
        }
    }
}

/// `[known_likers]` (design-v3 §8.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct KnownLikersConfig {
    /// Constellation pages one thread view may read for `knownLikers`.
    pub scan_max_pages: u32,
}

impl Default for KnownLikersConfig {
    fn default() -> Self {
        Self { scan_max_pages: 5 }
    }
}

/// `[thread_v2]` (design-v3 §5.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadV2Config {
    /// Parents `getPostThreadV2` returns above the anchor.
    pub max_parents: u32,
}

impl Default for ThreadV2Config {
    fn default() -> Self {
        Self { max_parents: 80 }
    }
}

/// `[op_thread]` (design-v3 §8.2).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct OpThreadConfig {
    /// Stored posts one feed item's walk along its author's thread may
    /// cover. Below 2, feed items carry no thread position.
    pub max_walk: u32,
}

impl Default for OpThreadConfig {
    fn default() -> Self {
        Self { max_walk: 50 }
    }
}

/// `[suggestions]` (design-v3 §7.1 – §7.3, §13).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SuggestionsConfig {
    /// An account is suggested only if it posted within this many days.
    pub active_days: u32,
    /// How long a computed pool is served before it is computed again.
    pub refresh_secs: u64,
    /// Accounts (or packs) one pool holds.
    pub pool_size: u32,
    /// The member's most recent follows that friends-of-friends reads.
    pub fof_max_follows: u32,
    pub fof_cache_ttl_secs: u64,
    pub fof_cache_max: u64,
    /// Results the "see more" page skips.
    pub see_more_offset: u32,
    /// The actor's most recent in-scope followers that co-follow reads.
    pub cofollow_sample_followers: u32,
    pub cofollow_cache_ttl_secs: u64,
    pub cofollow_cache_max: u64,
    /// Below this many co-follow results, the popular order pads the list.
    pub cofollow_min: u32,
    /// Accounts `getTaggedSuggestions` names.
    pub tagged_count: u32,
}

impl Default for SuggestionsConfig {
    fn default() -> Self {
        Self {
            active_days: 14,
            refresh_secs: 600,
            pool_size: 1000,
            fof_max_follows: 500,
            fof_cache_ttl_secs: 600,
            fof_cache_max: 10_000,
            see_more_offset: 25,
            cofollow_sample_followers: 1000,
            cofollow_cache_ttl_secs: 600,
            cofollow_cache_max: 10_000,
            cofollow_min: 5,
            tagged_count: 10,
        }
    }
}

/// One entry of `unspecced.live_now`: an account whose live status may
/// link to these domains.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveNow {
    pub did: String,
    pub domains: Vec<String>,
}

/// `[unspecced]` (design-v3 §7.6): what `getConfig` answers.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UnspeccedConfig {
    /// An operator policy switch: the AppView holds no account's email.
    pub check_email_confirmed: bool,
    pub live_now: Vec<LiveNow>,
}

/// One entry of `trends.suggested_topics`, in the lexicon's shape. An
/// entry without `topic` and `link` does not parse.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SuggestedTopic {
    pub topic: String,
    pub link: String,
    pub display_name: Option<String>,
    pub description: Option<String>,
}

/// `[trends]` (design-v3 §7.4, §7.5, §13).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TrendsConfig {
    /// The window trending topics count posts over.
    pub topics_window_hours: u32,
    /// The window trends measure engagement over.
    pub window_hours: u32,
    /// Tags the hourly aggregate hands to the exact recount.
    pub candidate_count: u32,
    /// A tag needs this many posts in the window,
    pub min_posts: u32,
    /// by this many distinct authors.
    pub min_authors: u32,
    /// Engagement this old counts half.
    pub decay_half_life_hours: Float,
    /// Engagement counts only on a post made at most this long before it.
    pub subject_lookback_hours: u32,
    /// How long the hourly aggregate's rows are kept, and how old a post,
    /// like or repost may be and still be added to it.
    pub aggregate_retention_hours: u32,
    /// The longest a trend refresh may run; past it the previous list
    /// keeps being served.
    pub refresh_timeout_ms: u64,
    /// A trend started in the first hour at this many times its hourly
    /// mean.
    pub started_ratio: Float,
    /// A trend is "hot" when its last full hour is at this many times its
    /// hourly mean.
    pub hot_ratio: Float,
    /// How long a computed list is served.
    pub cache_ttl_secs: u64,
    /// Where a topic links to; `{tag}` is the tag, percent-encoded.
    pub topic_link_template: String,
    /// Descriptions the operator gives to tags.
    pub descriptions: BTreeMap<String, String>,
    /// Topics the operator suggests, served as `suggested`.
    pub suggested_topics: Vec<SuggestedTopic>,
}

impl Default for TrendsConfig {
    fn default() -> Self {
        Self {
            topics_window_hours: 6,
            window_hours: 24,
            candidate_count: 50,
            min_posts: 3,
            min_authors: 2,
            decay_half_life_hours: Float(6.0),
            subject_lookback_hours: 72,
            aggregate_retention_hours: 72,
            refresh_timeout_ms: 10_000,
            started_ratio: Float(2.0),
            hot_ratio: Float(2.0),
            cache_ttl_secs: 300,
            topic_link_template: "/hashtag/{tag}".to_string(),
            descriptions: BTreeMap::new(),
            suggested_topics: Vec::new(),
        }
    }
}

/// `[search]` (design-v3 §9.0, §13).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchConfig {
    /// The longest one search statement may run; past it the search is
    /// refused as too expensive.
    pub statement_timeout_ms: u64,
    /// `hitsTotal` is given only up to this many matches.
    pub hits_total_max: u32,
    /// The longest the count behind `hitsTotal` may run; past it the page
    /// is returned without the count.
    pub hits_total_timeout_ms: u64,
    /// How deep an offset cursor may go (`top`, starter packs).
    pub max_offset: u32,
    /// The default window of V1 `top`, in days.
    pub top_window_days: u32,
    /// The default window of V1 `latest` and of V2, in days.
    pub recent_window_days: u32,
    /// Values one array filter may carry.
    pub max_filter_values: u32,
    /// The newest matches a `top` search scores.
    pub top_candidates: u32,
    /// Rows each branch of a typeahead takes before ranking.
    pub typeahead_candidates: u32,
}

impl Default for SearchConfig {
    fn default() -> Self {
        Self {
            statement_timeout_ms: 2000,
            hits_total_max: 10_000,
            hits_total_timeout_ms: 500,
            max_offset: 1000,
            top_window_days: 30,
            recent_window_days: 30,
            max_filter_values: 25,
            top_candidates: 2000,
            typeahead_candidates: 200,
        }
    }
}

/// `threadlens.access`: who may call Thread Lens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadLensAccess {
    /// Ready members only. Anyone else is refused `NotEnrolled` or
    /// `NotReady`.
    Members,
    /// Every caller whose token verifies. A caller that is not a ready
    /// member is served as a visitor: its verdicts come from Farsight and
    /// from the block rows this AppView happens to hold for it.
    #[default]
    SignedIn,
}

/// `[threadlens]` (design-v3 §5.15, §13): who may call Thread Lens, and the
/// bounds of one response.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadLensConfig {
    /// Who may call. An anonymous caller is refused under either value.
    pub access: ThreadLensAccess,
    /// The most nodes one response adds beyond the ordinary thread view.
    /// The ordinary view itself is never cut and does not count.
    pub page_nodes: u32,
    /// Reply sequences a response starts to read, and Constellation pages
    /// it fetches, counted together.
    pub listing_calls: u32,
    /// The time limit of one verdict round's Farsight calls.
    pub verdict_round_timeout_ms: u32,
    /// Verdict rounds the walk up the parents may make in one request.
    pub parent_rounds: u32,
    /// Distinct authors looked up for bridging in one request, beyond the
    /// ordinary view's own.
    pub verdict_max_dids: u32,
    /// How long a response waits for one Constellation page of replies.
    /// Past it the page is no answer for that response (the node keeps its
    /// marker) and is fetched on in the background, for the client's next
    /// request (threadlens-hydration design §2.3, F5).
    pub listing_timeout_ms: u32,
}

impl Default for ThreadLensConfig {
    fn default() -> Self {
        Self {
            access: ThreadLensAccess::default(),
            page_nodes: 200,
            listing_calls: 60,
            verdict_round_timeout_ms: 800,
            parent_rounds: 8,
            verdict_max_dids: 600,
            listing_timeout_ms: 1500,
        }
    }
}

/// `[lists]` (design-v3 §5.5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ListsConfig {
    /// Owner-PDS pages one `getList` request reads when no AppView answers.
    pub read_listing_pages: u32,
    // Rule 4 (design-v3 §4.3): a member's budget, per source.
    /// Admitted references one member may hold of one source.
    pub subscribed_max_per_member: u32,
    /// Distinct list owners those references may name.
    pub max_owners_per_member: u32,
    /// Items kept of one subscribed list (its smallest record keys).
    pub subscribed_max_items: u32,
    /// Tombstones kept per list owner.
    pub subscription_tombstones_max_per_owner: u32,
    // `list_sync` pacing and lanes.
    /// The least time between two runs for one owner.
    pub sync_min_interval_secs: u32,
    pub sync_max_concurrent: u32,
    pub sync_slow_max_concurrent: u32,
    /// A run left `running` this long with nothing running it is re-queued.
    pub sync_stuck_secs: u32,
    // The bounds of one run's listings.
    pub subscribed_max_owner_listitems: u64,
    pub sync_max_pages: u32,
    pub sync_probe_call_secs: u32,
    pub sync_min_records_per_call_sec: u32,
    pub sync_max_call_secs: u32,
    pub sync_max_wall_secs: u32,
}

impl Default for ListsConfig {
    fn default() -> Self {
        Self {
            read_listing_pages: 5,
            subscribed_max_per_member: 25,
            max_owners_per_member: 10,
            subscribed_max_items: 50_000,
            subscription_tombstones_max_per_owner: 10_000,
            sync_min_interval_secs: 600,
            sync_max_concurrent: 1,
            sync_slow_max_concurrent: 1,
            sync_stuck_secs: 5400,
            subscribed_max_owner_listitems: 1_000_000,
            sync_max_pages: 20_000,
            sync_probe_call_secs: 60,
            sync_min_records_per_call_sec: 200,
            sync_max_call_secs: 900,
            sync_max_wall_secs: 3600,
        }
    }
}

/// `[known_followers]` (design-v3 §5.3).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct KnownFollowersConfig {
    /// Constellation pages one `getKnownFollowers` scan may read.
    pub scan_max_pages: u32,
    /// Constellation pages a single-object view may read of an account's
    /// followers (a threadgate's `followingRule`, design-v3 §8.3).
    pub profile_scan_pages: u32,
}

impl Default for KnownFollowersConfig {
    fn default() -> Self {
        Self { scan_max_pages: 20, profile_scan_pages: 2 }
    }
}

/// `[starter_packs]` (design-v3 §5.5).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StarterPacksConfig {
    /// How often every stored pack's joined counts are refreshed.
    pub counts_refresh_secs: u64,
}

impl Default for StarterPacksConfig {
    fn default() -> Self {
        Self { counts_refresh_secs: 3600 }
    }
}

/// `[auth]`: limits on token verification done before the per-requester
/// backstop (design-v3 §II-8.3).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthConfig {
    /// Failed verifications per IP key, all issuers together.
    pub failed_verify_rate_per_sec: Float,
    pub failed_verify_burst: u32,
    /// Failed verifications per (IP key, issuer).
    pub failed_verify_per_iss_rate_per_sec: Float,
    pub failed_verify_per_iss_burst: u32,
    /// A member that verified from an IP key within this window is exempt
    /// from both failure limits there.
    pub failed_verify_success_window_secs: u64,
    /// Capacity of the failure and ceiling state.
    pub failed_verify_state_max: u64,
    /// IP keys remembered per member as recent successes.
    pub failed_verify_success_ips_max: u32,
    /// The per-IP-key ceiling: failed verifications it may cost.
    pub verify_rate_per_sec: Float,
    pub verify_burst: u32,
    /// The per-member ceiling on successful verifications.
    pub member_verify_rate_per_sec: Float,
    pub member_verify_burst: u32,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            failed_verify_rate_per_sec: Float(10.0),
            failed_verify_burst: 20,
            failed_verify_per_iss_rate_per_sec: Float(1.0),
            failed_verify_per_iss_burst: 5,
            failed_verify_success_window_secs: 86_400,
            failed_verify_state_max: 100_000,
            failed_verify_success_ips_max: 16,
            verify_rate_per_sec: Float(500.0),
            verify_burst: 1000,
            member_verify_rate_per_sec: Float(200.0),
            member_verify_burst: 400,
        }
    }
}

/// One rate-limit class (design-v3 §10): `per_sec` tokens a second, `burst`
/// at most. A class table gives both keys.
#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RateClassConfig {
    pub per_sec: f64,
    pub burst: u32,
}

impl RateClassConfig {
    #[must_use]
    pub const fn new(per_sec: f64, burst: u32) -> Self {
        Self { per_sec, burst }
    }
}

// Bitwise on the float, so the config stays `Eq` (a NaN equals itself here;
// validation rejects one anyway).
impl PartialEq for RateClassConfig {
    fn eq(&self, other: &Self) -> bool {
        self.per_sec.to_bits() == other.per_sec.to_bits() && self.burst == other.burst
    }
}

impl Eq for RateClassConfig {}

/// `[rate_limits]` (design-v3 §10): every number is operator config. The
/// defaults are the rates that used to be constants.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RateLimitsConfig {
    pub anon_read: RateClassConfig,
    pub auth_read: RateClassConfig,
    pub search_anon: RateClassConfig,
    pub search_auth: RateClassConfig,
    pub write: RateClassConfig,
    pub private: RateClassConfig,
    pub thread_lens: RateClassConfig,
    pub index_request: RateClassConfig,
    pub resolve: RateClassConfig,
    pub global: RateClassConfig,
    /// The two members of the `service_proxy` family (§6.7.6.2), each with
    /// one bucket per proxied service and key.
    pub service_proxy_member: RateClassConfig,
    pub service_proxy_ip: RateClassConfig,
    /// Refract's endpoints (refract design §7.1), per caller DID.
    pub refract: RateClassConfig,
    /// The pronouns and plural reads (plural-pronouns design §3): signed
    /// out, per IP, tight; signed in (a verified token), per DID.
    pub plural_anon: RateClassConfig,
    pub plural_auth: RateClassConfig,
    /// The system-accounts methods (system-accounts design §7), per caller
    /// DID; the three writes cost 4 tokens.
    pub system_accounts: RateClassConfig,
    /// The moderation methods (`tools.cairn.appview.*`), per caller DID
    /// after its token verifies. File-only.
    pub moderation: RateClassConfig,
    /// The `app.nearhorizon.aster.*` reads (Cairn Mod Reveal), per caller
    /// DID.
    pub aster: RateClassConfig,
    /// NSID to family name: moves one served endpoint to another family.
    pub endpoint_class: BTreeMap<String, String>,
    /// What an account on the raised list (`rate_limits_raised`) has its
    /// DID-keyed classes' rate and burst multiplied by, 1 to 1000.
    pub raised_factor: u32,
}

impl Default for RateLimitsConfig {
    fn default() -> Self {
        Self {
            anon_read: RateClassConfig::new(30.0, 60),
            auth_read: RateClassConfig::new(60.0, 120),
            search_anon: RateClassConfig::new(10.0, 20),
            search_auth: RateClassConfig::new(30.0, 60),
            write: RateClassConfig::new(5.0, 20),
            private: RateClassConfig::new(10.0, 20),
            thread_lens: RateClassConfig::new(2.0, 10),
            index_request: RateClassConfig::new(0.5, 30),
            resolve: RateClassConfig::new(10.0, 20),
            global: RateClassConfig::new(100.0, 200),
            service_proxy_member: RateClassConfig::new(5.0, 20),
            service_proxy_ip: RateClassConfig::new(10.0, 20),
            refract: RateClassConfig::new(5.0, 20),
            plural_anon: RateClassConfig::new(1.0, 10),
            plural_auth: RateClassConfig::new(5.0, 30),
            system_accounts: RateClassConfig::new(1.0, 20),
            moderation: RateClassConfig::new(20.0, 100),
            aster: RateClassConfig::new(2.0, 10),
            endpoint_class: BTreeMap::new(),
            raised_factor: 10,
        }
    }
}

impl RateLimitsConfig {
    /// Every class with its config key, in §10's order.
    #[must_use]
    pub fn classes(&self) -> [(&'static str, RateClassConfig); 18] {
        [
            ("anon_read", self.anon_read),
            ("auth_read", self.auth_read),
            ("search_anon", self.search_anon),
            ("search_auth", self.search_auth),
            ("write", self.write),
            ("private", self.private),
            ("thread_lens", self.thread_lens),
            ("index_request", self.index_request),
            ("resolve", self.resolve),
            ("global", self.global),
            ("service_proxy_member", self.service_proxy_member),
            ("service_proxy_ip", self.service_proxy_ip),
            ("refract", self.refract),
            ("plural_anon", self.plural_anon),
            ("plural_auth", self.plural_auth),
            ("system_accounts", self.system_accounts),
            ("moderation", self.moderation),
            ("aster", self.aster),
        ]
    }
}

/// How Prism reads a community's labeler (refract design §3.1, §4.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LabelSource {
    /// `queryLabels` on the labeler's own `#atproto_labeler` endpoint.
    Labeler,
    /// Through the community AppView, with `atproto-accept-labelers`
    /// (tier 1 only).
    Appview,
}

impl LabelSource {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Labeler => "labeler",
            Self::Appview => "appview",
        }
    }
}

/// The labels that end a restore by default (refract design §3.1, D-6).
#[must_use]
pub fn default_gone_labels() -> Vec<String> {
    vec!["!takedown".to_string(), "!hide".to_string()]
}

fn enabled_by_default() -> bool {
    true
}

/// One `[[refract.communities]]` entry (refract design §3.1).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RefractCommunity {
    /// Unique; shown in the restored marker.
    pub name: String,
    /// The hosts its members live on (`pds_pattern` syntax).
    #[serde(default)]
    pub pds_patterns: Vec<String>,
    /// 1 (PDS + AppView) or 2 (PDS + labeler).
    pub tier: u8,
    /// Tier 1: an enabled, non-local `[[constellation.networks]]` entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub appview_network: Option<String>,
    /// Required on tier 2, optional on tier 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labeler_did: Option<String>,
    /// Required when `labeler_did` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_source: Option<LabelSource>,
    /// Labels from `labeler_did` that end a restore or hide a record.
    #[serde(default = "default_gone_labels")]
    pub gone_labels: Vec<String>,
    /// Off: restores nothing; its DIDs are pending removal.
    #[serde(default = "enabled_by_default")]
    pub enabled: bool,
}

impl RefractCommunity {
    /// A tier-1 example community, for tests.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn example() -> Self {
        Self {
            name: "community-a".to_string(),
            pds_patterns: vec!["community-a.example".to_string(), "*.community-a.example".to_string()],
            tier: 1,
            appview_network: Some("community-a".to_string()),
            labeler_did: Some("did:plc:cccccccccccccccccccccccc".to_string()),
            label_source: Some(LabelSource::Appview),
            gone_labels: default_gone_labels(),
            enabled: true,
        }
    }
}

/// `[plural]` (plural-pronouns design §6): the public read of pronouns and
/// plural records. File-only; a restart applies it. The records are stored
/// from the firehose whatever `enabled` says.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluralConfig {
    /// The two methods, the per-DID listings and `plural.read`.
    pub enabled: bool,
    /// How long a read waits for the listings it started (0–2500).
    pub inline_wait_ms: u32,
    /// Listings running at once.
    pub fill_concurrency: u32,
    /// Listings started per second, process-wide (burst twice that).
    pub fill_rate_per_sec: Float,
    /// `listRecords` calls per second to one PDS host (burst twice that).
    pub per_host_rate_per_sec: Float,
    /// Member pages of 100 one listing reads (1–100).
    pub member_pages: u32,
    /// A complete DID asked about after this long is listed again.
    pub reverify_hours: u32,
    /// Rows `pending` or `failed` at most; past it a new DID answers unknown.
    pub max_pending: u32,
    /// Past this firehose delay nothing is answered as absent (≥ 10).
    pub max_stream_lag_secs: u32,
}

impl Default for PluralConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            inline_wait_ms: 1500,
            fill_concurrency: 8,
            fill_rate_per_sec: Float(10.0),
            per_host_rate_per_sec: Float(4.0),
            member_pages: 10,
            reverify_hours: 24,
            max_pending: 100_000,
            max_stream_lag_secs: 120,
        }
    }
}

/// `[thread_outline]` (thread outline design §4): the reply structure of
/// every public post the firehose delivers, with no text, for Thread Lens.
/// `[lookup]`: what the admin's Look up asks besides what Prism holds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LookupConfig {
    /// Labelers asked live about an account or post, by DID; their labels
    /// are shown on Look up only.
    pub labelers: Vec<String>,
    /// Offer the check of how Bluesky's public AppView shows an account.
    pub bluesky_check: bool,
    /// The public AppView the check asks, signed out.
    pub bluesky_appview: String,
    /// Calls per second the check makes to it at most.
    pub bluesky_rate_per_sec: Float,
}

/// `[verification]` (verification design §2, §2b): who this Prism trusts
/// to verify accounts, and the badges their records give. Used only while
/// `enabled` (off by default; a live setting).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VerificationConfig {
    /// `verification.enabled`: badges on profile views, `getBadges`, and
    /// the trusted verifiers' records indexed.
    pub enabled: bool,
    /// The verifiers besides cairn's.
    pub trusted_verifiers: Vec<TrustedVerifier>,
    /// The badges, the default (`id = "verified"`) first; the default is
    /// added when missing.
    pub badges: Vec<BadgeConfig>,
}

/// How a trusted verifier's badge records name badges (§2b).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VerifierKind {
    /// With this Prism's badge ids.
    Own,
    /// With its own ids, counted only through `map`.
    #[default]
    Foreign,
}

/// One trusted verifier (§2b).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TrustedVerifier {
    pub did: String,
    pub kind: VerifierKind,
    /// The badge its stock `app.bsky.graph.verification` records give.
    pub stock_as: String,
    /// A foreign verifier's badge ids to this Prism's.
    pub map: BTreeMap<String, String>,
}

impl Default for TrustedVerifier {
    fn default() -> Self {
        Self { did: String::new(), kind: VerifierKind::Foreign, stock_as: "verified".to_string(), map: BTreeMap::new() }
    }
}

/// `music.access`: who gets Horizon Amp (`amp` in `getMembership`). The
/// Amp list (`music_access_grants`) adds its accounts at every level but
/// `off`. Sync and share stay members-only whatever the level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MusicAccess {
    /// Nobody; the list is kept but not used.
    Off,
    /// Every caller, and signed-out visitors through
    /// `app.nearhorizon.server.getPublicFeatures`.
    Everyone,
    /// Every signed-in caller.
    SignedIn,
    /// Members (a `members` row, ready or not), and the list.
    Members,
    /// Only the accounts on the list.
    List,
}

/// `music.access`'s default: the one place it is set.
pub const DEFAULT_MUSIC_ACCESS: MusicAccess = MusicAccess::Members;

impl Default for MusicAccess {
    fn default() -> Self {
        DEFAULT_MUSIC_ACCESS
    }
}

/// `[music]`: Horizon Amp's music modules, both off by default, and who
/// gets Amp.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MusicConfig {
    /// `music.sync`: a member's own playlists between its devices.
    pub sync: bool,
    /// `music.share`: songs a member ticked "plays for others".
    pub share: bool,
    /// `music.access`: who gets Amp.
    pub access: MusicAccess,
}

/// One badge (verification design §2a, §2b; badge design v1 §2).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BadgeConfig {
    pub id: String,
    pub name: String,
    pub description: String,
    /// `#RRGGBB`, for simple clients; derived from the fill when a save
    /// leaves it out.
    pub color: String,
    /// A one-line badge's icon URL, before its design (§2): fetched once
    /// into a stored image. Empty for none.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub icon: String,
    /// Where it sorts in `getBadges`.
    pub order: i64,
    /// How it is drawn; `None` for a one-line badge not designed yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub design: Option<BadgeDesign>,
}

/// A badge's shape (badge design v1 §2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BadgeShape {
    #[default]
    Check,
    Seal,
    Shield,
    Star,
    Circle,
    Heart,
    Diamond,
    /// An uploaded image, `image`.
    Image,
}

/// A badge's fill: one colour, or a gradient at an angle.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum BadgeFill {
    Solid { color: String },
    /// From `from` to `to`; `angle` in degrees, 0 to 359.
    Gradient { from: String, to: String, angle: u16 },
}

impl Default for BadgeFill {
    fn default() -> Self {
        Self::Solid { color: "#1D9BF0".to_string() }
    }
}

/// What is drawn inside the shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BadgeMarkKind {
    #[default]
    Check,
    /// One emoji or character, `value`.
    Glyph,
    /// One or two characters, `value`.
    Text,
}

/// A badge's inner mark.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BadgeMark {
    pub kind: BadgeMarkKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    pub color: String,
}

/// A badge's outline: `width` in half px at the 16 px size, 1 to 8 (0.5
/// to 4 px; lexicons have no decimals).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BadgeOutline {
    pub color: String,
    pub width: u8,
}

impl Default for BadgeOutline {
    fn default() -> Self {
        Self { color: "#FFFFFF".to_string(), width: 2 }
    }
}

/// The dark theme's overrides; each one left out is the light one.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BadgeVariant {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fill: Option<BadgeFill>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mark: Option<BadgeMark>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outline: Option<BadgeOutline>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
}

/// A badge's design (badge design v1 §2).
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BadgeDesign {
    pub shape: BadgeShape,
    pub fill: BadgeFill,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mark: Option<BadgeMark>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outline: Option<BadgeOutline>,
    /// Shape `image` only: the image's URL on this Prism.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dark: Option<BadgeVariant>,
}

/// Labelers `[lookup] labelers` may name.
pub const LOOKUP_LABELERS_MAX: usize = 10;

impl Default for LookupConfig {
    fn default() -> Self {
        Self {
            labelers: vec![BLUESKY_MODERATION_LABELER.to_string()],
            bluesky_check: true,
            bluesky_appview: "https://public.api.bsky.app".to_string(),
            bluesky_rate_per_sec: Float(2.0),
        }
    }
}

/// Off by default: it ingests network-wide, which is the operator's call.
/// File-only; a restart applies it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadOutlineConfig {
    pub enabled: bool,
    /// Days a post's structure is kept after it was seen (2–365).
    pub window_days: u32,
    /// Messages the consumer may queue for the outline writer.
    pub queue_messages: u32,
    /// The writer flushes this often, or at 2,000 ops.
    pub flush_ms: u32,
    /// A thread counts as complete only for roots seen this long after the
    /// outline's coverage began.
    pub settle_secs: u32,
    /// The outline is fresh while it is at most this far behind the stream.
    pub fresh_secs: u32,
    /// Rows read under a Thread Lens anchor.
    pub max_tree: u32,
    /// Rows scanned by root for orphans.
    pub max_thread: u32,
    /// The judge allowance kept for enforcement.
    pub enforce_reserve: u32,
}

impl Default for ThreadOutlineConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            window_days: 30,
            queue_messages: 50_000,
            flush_ms: 250,
            settle_secs: 900,
            fresh_secs: 30,
            max_tree: 5000,
            max_thread: 20_000,
            enforce_reserve: 100,
        }
    }
}

/// `[refract]` (refract design §3.3). `enabled` and `communities` are live
/// settings; the rest take effect at restart.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RefractConfig {
    pub enabled: bool,
    pub communities: Vec<RefractCommunity>,
    pub backfill_concurrency: u32,
    pub record_label_sweep_hours: u32,
    pub record_label_ttl_mins: u32,
    pub visitor_candidates_per_ip_per_hour: u32,
    pub visitor_candidates_per_hour: u32,
    pub sweep_rate_per_sec: Float,
    pub recheck_hours: u32,
    pub grace_days: u32,
    pub unverified_max_hours: u32,
    pub disable_delay_hours: u32,
    pub checker_concurrency: u32,
    pub candidates_per_caller_per_hour: u32,
    pub bluesky_rate_per_sec: Float,
    pub per_pds_rate_per_sec: Float,
    pub label_poll_secs: u32,
    pub label_ff_pages_per_sec: u32,
    pub resync_days: u32,
    pub event_days: u32,
    pub resolves_per_caller_per_hour: u32,
    /// A visitor's own like, repost and follow on restored views, looked up
    /// on Constellation with the reader's DID as the filter (RF-S1). Off by
    /// default: with it off no reader DID leaves Prism. Live.
    pub visitor_viewer_state: bool,
}

impl Default for RefractConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            communities: Vec::new(),
            backfill_concurrency: 1,
            record_label_sweep_hours: 24,
            record_label_ttl_mins: 60,
            visitor_candidates_per_ip_per_hour: 50,
            visitor_candidates_per_hour: 2000,
            sweep_rate_per_sec: Float(2.0),
            recheck_hours: 24,
            grace_days: 30,
            unverified_max_hours: 72,
            disable_delay_hours: 24,
            checker_concurrency: 4,
            candidates_per_caller_per_hour: 100,
            bluesky_rate_per_sec: Float(1.0),
            per_pds_rate_per_sec: Float(1.0),
            label_poll_secs: 60,
            label_ff_pages_per_sec: 5,
            resync_days: 7,
            event_days: 365,
            resolves_per_caller_per_hour: 300,
            visitor_viewer_state: false,
        }
    }
}

/// `[umbrae]`: hidden-post groups and private labelers. Off by default;
/// off, nothing of it is mounted or run. A restart applies it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UmbraeConfig {
    pub enabled: bool,
    /// The cairn whose Umbrae labelers Prism reads, by DID; empty means
    /// `moderation.label_service`. When set, one of `moderation.services`.
    pub labeler_service: String,
    /// Who may read hidden posts when no label service is set: DIDs.
    pub hidden_post_readers: Vec<String>,
    /// Days a space may go without a successful sync before it is dropped
    /// (0: never).
    pub stale_days: u32,
    /// Minutes after which an unsynced space is served to its author only.
    pub serve_stale_mins: u32,
    pub blob_max_bytes: u64,
    pub blob_concurrency: u32,
    pub repo_max_bytes: u64,
    pub sync_concurrency: u32,
    pub min_sync_gap_secs: u32,
    /// Minutes a hidden status without `durationMinutes` shows (Umbrae
    /// v0.10.6: the reader's own limit).
    pub status_default_mins: u32,
    /// `[umbrae.communities]` (umbrae-communities design §10).
    pub communities: UmbraeCommunitiesConfig,
    /// `[umbrae.private_accounts]` (umbrae-private-accounts v1 §3).
    pub private_accounts: UmbraePrivateAccountsConfig,
    /// `[umbrae.open_access]`: Umbrae for accounts that aren't members.
    pub open_access: UmbraeOpenAccessConfig,
    /// `[umbrae.bans]`: accounts that may not use Umbrae here.
    pub bans: UmbraeBansConfig,
}

/// `[umbrae.open_access]`: any signed-in account whose PDS supports spaces
/// may use this Prism as its Umbrae app, without being a member. Every key
/// is a live admin setting; off by default.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UmbraeOpenAccessConfig {
    pub enabled: bool,
    /// Days after the switch goes off before the spaces only Umbrae users
    /// kept are dropped (0: kept until the usual stale drop).
    pub retention_days: u32,
    /// Warn on Health past this many held Umbrae records (0: never).
    pub warn_records: u64,
}

impl Default for UmbraeOpenAccessConfig {
    fn default() -> Self {
        Self { enabled: false, retention_days: 30, warn_records: 5_000_000 }
    }
}

/// `[host_bans]`: the operator's bans of servers, domains and address
/// ranges, and the addresses kept to block a banned account's return.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HostBansConfig {
    /// PDS hosts resolved at once when an address entry needs them.
    pub resolve_concurrency: u32,
    /// Hours before a PDS host's or a service's addresses are resolved
    /// again.
    pub address_refresh_hours: u32,
    /// Days an account ban's address blocks last.
    pub ban_address_days: u32,
    /// Days a remembered address and a returning-account flag are kept
    /// after they were last seen.
    pub address_retention_days: u32,
    /// An address remembered for more accounts than this is shared: never
    /// blocked from a ban, never flagging anyone.
    pub shared_address_dids: u32,
}

impl Default for HostBansConfig {
    fn default() -> Self {
        Self { resolve_concurrency: 16, address_refresh_hours: 6, ban_address_days: 30, address_retention_days: 30, shared_address_dids: 5 }
    }
}

/// `[umbrae.bans]`: how long a banned account's Umbrae posts are kept for
/// moderators only. A live admin setting.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UmbraeBansConfig {
    /// Days, then purged (0: purged at the ban).
    pub mod_retention_days: u32,
}

impl Default for UmbraeBansConfig {
    fn default() -> Self {
        Self { mod_retention_days: 30 }
    }
}

/// `[umbrae.private_accounts]`: Prism as the serving app of Umbrae private
/// accounts. The switch is a live admin setting, off by default.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UmbraePrivateAccountsConfig {
    /// `checkAccess` on private spaces, `tools.umbrae.private.*`, and the
    /// private audience on hidden profiles.
    pub enabled: bool,
    /// Hours an owner's followers space may go without a successful sync
    /// before `#approvedFollowers` admits nobody.
    pub followers_stale_hours: u32,
    /// Whether an owner's `!takedown` in its private space hides the record
    /// from everyone (Umbrae v0.9.0: per space type, on by default).
    pub takedowns: bool,
}

impl Default for UmbraePrivateAccountsConfig {
    fn default() -> Self {
        Self { enabled: false, followers_stale_hours: 24, takedowns: true }
    }
}

/// `[umbrae.communities]`: Prism as a managing app of Umbrae communities.
/// Both switches are live admin settings, off by default.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UmbraeCommunitiesConfig {
    /// `checkAccess`, joins and the community reads.
    pub enabled: bool,
    /// The everyone-space answers.
    pub everyone: bool,
    /// Minutes before a writer's missing community space is tried again
    /// (the key is kept from v1, where it timed removals).
    pub removal_retry_mins: u32,
    /// Days between a writer's community space's full re-syncs.
    pub full_sync_days: u32,
}

impl Default for UmbraeCommunitiesConfig {
    fn default() -> Self {
        Self { enabled: false, everyone: false, removal_retry_mins: 5, full_sync_days: 7 }
    }
}

impl Default for UmbraeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            labeler_service: String::new(),
            hidden_post_readers: Vec::new(),
            stale_days: 30,
            serve_stale_mins: 60,
            blob_max_bytes: 104_857_600,
            blob_concurrency: 8,
            repo_max_bytes: 16_777_216,
            sync_concurrency: 4,
            min_sync_gap_secs: 2,
            status_default_mins: 240,
            communities: UmbraeCommunitiesConfig::default(),
            private_accounts: UmbraePrivateAccountsConfig::default(),
            open_access: UmbraeOpenAccessConfig::default(),
            bans: UmbraeBansConfig::default(),
        }
    }
}

impl UmbraeConfig {
    /// The cairn whose Umbrae labelers Prism reads: `labeler_service`,
    /// else `label_service` (`moderation.label_service`); `None` when both
    /// are empty.
    #[must_use]
    pub fn labeler_service<'a>(&'a self, label_service: Option<&'a str>) -> Option<&'a str> {
        Some(self.labeler_service.as_str()).filter(|s| !s.is_empty()).or(label_service)
    }
}

/// Everything read from `app.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub rate_limits: RateLimitsConfig,
    pub auth: AuthConfig,
    pub thread: ThreadConfig,
    pub thread_v2: ThreadV2Config,
    pub op_thread: OpThreadConfig,
    pub threadlens: ThreadLensConfig,
    pub thread_mutes: ThreadMutesConfig,
    pub activity_subscriptions: ActivitySubscriptionsConfig,
    pub notifications: NotificationsConfig,
    pub bookmarks: BookmarksConfig,
    pub video: VideoConfig,
    pub search: SearchConfig,
    pub suggestions: SuggestionsConfig,
    pub trends: TrendsConfig,
    pub unspecced: UnspeccedConfig,
    pub drafts: DraftsConfig,
    pub labels: LabelsConfig,
    pub labelers: LabelersConfig,
    pub starter_packs: StarterPacksConfig,
    pub known_followers: KnownFollowersConfig,
    pub known_likers: KnownLikersConfig,
    pub lists: ListsConfig,
    pub farsight: FarsightConfig,
    pub schema_backfill: SchemaBackfillConfig,
    pub schema_index: SchemaIndexConfig,
    pub features: FeaturesConfig,
    pub honest_501: Honest501Config,
    pub services: BTreeMap<String, ServiceConfig>,
    pub http: HttpConfig,
    pub net: NetSectionConfig,
    pub metrics: MetricsConfig,
    pub indexing: IndexingConfig,
    pub full: FullConfig,
    pub full_crawl: FullCrawlConfig,
    pub full_trial: FullTrialConfig,
    pub scope: ScopeConfig,
    pub community: CommunityConfig,
    pub invites: InvitesConfig,
    pub firehose: FirehoseConfig,
    pub identity: IdentityConfig,
    pub kryphocron: KryphocronConfig,
    pub private_read: PrivateReadConfig,
    pub private_notify: PrivateNotifyConfig,
    pub private_push: PrivatePushConfig,
    pub private_search: PrivateSearchConfig,
    pub private_any_pds: PrivateAnyPdsConfig,
    pub moderation: ModerationConfig,
    pub sync: SyncConfig,
    pub index_request: IndexRequestConfig,
    pub db: DbConfig,
    pub admin: AdminConfig,
    pub public_page: PublicPageConfig,
    pub cache: CacheConfig,
    pub counts: CountsConfig,
    pub microcosm: MicrocosmConfig,
    pub backfill: BackfillConfig,
    pub retention: RetentionConfig,
    pub storage: StorageConfig,
    pub constellation: ConstellationConfig,
    pub refract: RefractConfig,
    pub plural: PluralConfig,
    pub thread_outline: ThreadOutlineConfig,
    pub lookup: LookupConfig,
    pub umbrae: UmbraeConfig,
    pub verification: VerificationConfig,
    pub music: MusicConfig,
    pub host_bans: HostBansConfig,
    /// The B-5 bench's head source; only under `bench-heads`.
    #[cfg(feature = "bench-heads")]
    pub bench: BenchConfig,
    /// The Phase B stand-in origins; only under `standin-hosts`.
    #[cfg(feature = "standin-hosts")]
    pub standin: StandinConfig,
}
