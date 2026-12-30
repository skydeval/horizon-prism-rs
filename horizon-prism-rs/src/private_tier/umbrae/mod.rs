//! Umbrae: hidden-post groups and only-me spaces, synced from their hosts
//! and served to the viewers `umbrae::access` admits, and Umbrae labelers,
//! pulled from cairn (umbrae-sync design).
//!
//! - Off by default (`[umbrae] enabled`): off, nothing here is mounted or
//!   run, and Prism behaves as without it.
//! - On, the labelers run whenever a labeler service resolves: nothing of
//!   theirs is sealed. The hidden-post side (sync, notify,
//!   `putDelegations`, member reads) also needs `APP_UMBRAE_STATE_KEY_HEX`;
//!   without it that side is not mounted or run: a credential never sits
//!   unsealed in the database.
//! - Every table it keeps is a private-tier table, named only here.
//! - Logs carry a local space id, counts and content-free errors, never a
//!   DID, URI, space key, label value or token.

pub(crate) mod access;
pub(crate) mod app_reads;
pub(crate) mod app_routes;
pub(crate) mod app_views;
pub(crate) mod ban_purge;
pub(crate) mod blob;
pub(crate) mod blocklists;
pub(crate) mod client;
pub(crate) mod communities;
pub(crate) mod community_routes;
pub(crate) mod context;
pub(crate) mod cursor;
pub(crate) mod delegations;
pub(crate) mod deprecated;
pub(crate) mod directory;
pub(crate) mod duty;
pub(crate) mod engine;
pub(crate) mod feeds;
pub(crate) mod gates;
pub(crate) mod health;
pub(crate) mod json;
pub(crate) mod labelers;
pub(crate) mod labels;
pub(crate) mod lists;
pub(crate) mod membership;
pub(crate) mod moves;
pub(crate) mod notification_routes;
pub(crate) mod notifications;
pub(crate) mod notify;
pub(crate) mod open_close;
pub(crate) mod prefs_history;
pub(crate) mod private_accounts;
pub(crate) mod private_notifications;
pub(crate) mod private_routes;
pub(crate) mod private_serve;
pub(crate) mod private_threads;
pub(crate) mod private_timeline;
pub(crate) mod profiles;
pub(crate) mod public_replies;
pub(crate) mod read_log;
pub(crate) mod readers;
pub(crate) mod record_routes;
pub(crate) mod records;
pub(crate) mod retention;
pub(crate) mod routes;
pub(crate) mod seal;
pub(crate) mod serve;
pub(crate) mod space_labels;
pub(crate) mod space_uri;
pub(crate) mod takedown;
pub(crate) mod transport;
pub(crate) mod writers;

#[cfg(any(test, feature = "testing"))]
pub(crate) mod fake;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use tokio::sync::Mutex;
use umbrae::SpaceState;
use umbrae_core::uri::SpaceRef;

use self::client::ClientKeys;
use self::directory::Dir;
use self::seal::StateKey;
use self::transport::Wire;
use crate::config::UmbraeConfig;

/// Metrics. Labels are fixed words; never a DID or an id.
pub mod metric {
    pub const SPACES: &str = "umbrae_spaces";
    pub const SYNCS: &str = "umbrae_syncs_total";
    pub const SYNC_SECONDS: &str = "umbrae_sync_seconds";
    pub const REPO_FAILURES: &str = "umbrae_repo_failures_total";
    pub const DELEGATIONS: &str = "umbrae_delegations_total";
    pub const NOTIFY: &str = "umbrae_notify_total";
    pub const BLOB_FETCHES: &str = "umbrae_blob_fetches_total";
    pub const LABELS: &str = "umbrae_labels";
    pub const READS: &str = "umbrae_reads_total";
    pub const OPEN_USERS: &str = "umbrae_open_users";
    pub const HELD_RECORDS: &str = "umbrae_held_records";
}

/// What a space is, by its type and key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Group,
    OnlyMe,
    Labeler,
    /// One writer's space for a community this Prism keeps (a `c-` key,
    /// Umbrae v0.8.0; umbrae-communities v2 §5): read only by Prism.
    Community,
    /// An account's "everyone with Umbrae" space (key `everyone`).
    Everyone,
    /// An account's profile space (key `profile`, Umbrae v0.7.3): its one
    /// hidden profile, read on the owner's delegation; no hidden posts.
    Profile,
    /// A private account's space (`tools.umbrae.private` at `self`,
    /// umbrae-private-accounts v1): read only by Prism, served only under
    /// its owner's rules.
    Private,
    /// An account's block space (key `blocks`, Umbrae v0.10.6): its hidden
    /// blocks, read on the owner's delegation; enforced, never served.
    Blocks,
}

impl Kind {
    pub(crate) fn of(space: &SpaceRef) -> Option<Self> {
        match space.space_type() {
            umbrae::SPACE_TYPE if umbrae::space::is_only_me(space) => Some(Self::OnlyMe),
            umbrae::SPACE_TYPE if umbrae::space::is_community_space(space) => Some(Self::Community),
            umbrae::SPACE_TYPE if space.skey() == umbrae_lexicons::EVERYONE_SKEY => Some(Self::Everyone),
            umbrae::SPACE_TYPE if space.skey() == umbrae_lexicons::PROFILE_SKEY => Some(Self::Profile),
            umbrae::SPACE_TYPE if space.skey() == umbrae_lexicons::BLOCKS_SKEY => Some(Self::Blocks),
            umbrae::SPACE_TYPE => Some(Self::Group),
            umbrae::LABELER_SPACE_TYPE => Some(Self::Labeler),
            private_accounts::PRIVATE_SPACE_TYPE if space.skey() == private_accounts::PRIVATE_SKEY => Some(Self::Private),
            _ => None,
        }
    }

    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Group => "group",
            Self::OnlyMe => "only_me",
            Self::Labeler => "labeler",
            Self::Community => "community",
            Self::Everyone => "everyone",
            Self::Profile => "profile",
            Self::Private => "private",
            Self::Blocks => "blocks",
        }
    }

    pub(crate) fn parse(s: &str) -> Option<Self> {
        match s {
            "group" => Some(Self::Group),
            "only_me" => Some(Self::OnlyMe),
            "labeler" => Some(Self::Labeler),
            "community" => Some(Self::Community),
            "everyone" => Some(Self::Everyone),
            "profile" => Some(Self::Profile),
            "private" => Some(Self::Private),
            "blocks" => Some(Self::Blocks),
            _ => None,
        }
    }

    /// Whether its members come from a managing app.
    pub(crate) fn managed(self) -> bool {
        matches!(self, Self::Community | Self::Everyone)
    }
}

/// A space as serving reads it: its derived state, kept in memory.
#[derive(Debug, Clone)]
pub(crate) struct Held {
    pub id: i64,
    pub space: SpaceRef,
    pub kind: Kind,
    pub state: SpaceState,
    /// The last sync that returned.
    pub synced_at: Option<DateTime<Utc>>,
    /// When Prism's credential for the space expires; `None` without one.
    pub cred_expires: Option<DateTime<Utc>>,
}

impl Held {
    /// Whether Prism's credential for the space is unexpired at `now`.
    pub(crate) fn credential_live(&self, now: DateTime<Utc>) -> bool {
        self.cred_expires.is_some_and(|e| e > now)
    }

    /// Whether the held copy is fresh (`umbrae::app::is_fresh`): synced
    /// within `serve_stale_mins`, and Prism's credential for the space
    /// unexpired. A copy that isn't fresh is served to nobody, so a lapsed
    /// credential stops a space at once.
    pub(crate) fn live(&self, serve_stale_mins: u32, now: DateTime<Utc>) -> bool {
        let synced = self.synced_at.is_some_and(|t| now - t <= chrono::TimeDelta::minutes(i64::from(serve_stale_mins)));
        umbrae::app::is_fresh(self.cred_expires.map(|e| e.timestamp()), synced, now.timestamp())
    }

    /// Whether the held copy may be served to `viewer` now: fresh, or to
    /// its authority past `serve_stale_mins`, while the credential is live.
    /// The authority reads its own space this way, perhaps a little behind.
    pub(crate) fn serves_to(&self, viewer: &str, serve_stale_mins: u32, now: DateTime<Utc>) -> bool {
        self.live(serve_stale_mins, now) || (viewer == self.space.authority() && self.credential_live(now))
    }
}

/// A sync to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Job {
    pub id: i64,
    /// From an empty cursor (the daily re-sync).
    pub full: bool,
}

/// The subsystem. Cheap to share through an `Arc`.
pub(crate) struct Umbrae {
    pub(crate) pool: PgPool,
    pub(crate) cfg: UmbraeConfig,
    /// `APP_PUBLIC_HOSTNAME`: the notify endpoint and the client ID.
    pub(crate) hostname: String,
    pub(crate) key: StateKey,
    /// `APP_UMBRAE_STATE_KEY_HEX` is set: the hidden-post side runs.
    pub(crate) hidden: bool,
    pub(crate) wire: Wire,
    pub(crate) dir: Dir,
    pub(crate) client: Option<ClientKeys>,
    pub(crate) states: ArcSwap<HashMap<i64, Arc<Held>>>,
    pub(crate) queue: tokio::sync::mpsc::UnboundedSender<Job>,
    pub(crate) jobs: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<Job>>>,
    pub(crate) writers: writers::Writers,
    /// Spaces whose sync is running now.
    pub(crate) running: std::sync::Mutex<HashSet<i64>>,
    /// Each labeler's audiences, by its Umbrae id: never served.
    pub(crate) audiences: ArcSwap<HashMap<String, Arc<umbrae::labeler::Audiences>>>,
    /// The labelers from cairn, once started.
    pub(crate) labelers: std::sync::OnceLock<Arc<labelers::Labelers>>,
    /// Who may read hidden posts, once started.
    pub(crate) readers: std::sync::OnceLock<readers::Readers>,
    /// The mention backfill has run: the mention source is read.
    pub(crate) mentions_ready: std::sync::atomic::AtomicBool,
    /// The public views, once started: scope growth from hidden follows.
    pub(crate) hydrator: std::sync::OnceLock<crate::hydration::Hydrator>,
    /// The live settings, once started: the communities' switches.
    pub(crate) live: std::sync::OnceLock<crate::admin::settings::LiveSettings>,
    /// The communities kept here, in memory: the access answers, the
    /// mapping from a space key, and the roles.
    pub(crate) communities: ArcSwap<communities::Kept>,
    /// When each missing writer's space was last tried, by its URI.
    pub(crate) tried: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Failed renewals of Prism's own credentials in a row, and when the
    /// next may be tried, by space URI.
    pub(crate) renew_backoff: std::sync::Mutex<HashMap<String, (u32, std::time::Instant)>>,
    /// Wakes the community renewal round after a change.
    pub(crate) community_kick: tokio::sync::Notify,
    /// The private accounts registered here, by DID.
    pub(crate) private_owners: ArcSwap<HashSet<String>>,
    /// The labelers Prism configures for everyone spaces (Umbrae v0.9.0).
    pub(crate) everyone_labelers: ArcSwap<BTreeSet<String>>,
    /// The Umbrae bans, shared with the admin executor once started.
    pub(crate) bans: std::sync::OnceLock<crate::private_tier::umbrae_bans::Bans>,
    /// When each Umbrae user's use was last written (open access).
    pub(crate) open_stamps: std::sync::Mutex<HashMap<String, std::time::Instant>>,
    /// Open access's counts from the last hourly sweep.
    pub(crate) open_counts: std::sync::Mutex<health::OpenCounts>,
}

impl Umbrae {
    /// The subsystem over its parts; nothing runs until [`Self::start`].
    /// Without `key` the hidden-post side is off, and a key of the moment
    /// stands in that seals nothing.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(pool: PgPool, cfg: UmbraeConfig, hostname: &str, key: Option<StateKey>, wire: Wire, dir: Dir, client: Option<ClientKeys>, writers: writers::Writers) -> Arc<Self> {
        let (queue, rx) = tokio::sync::mpsc::unbounded_channel();
        let hidden = key.is_some();
        Arc::new(Self {
            pool,
            cfg,
            hostname: hostname.to_string(),
            key: key.unwrap_or_else(|| StateKey::new(&rand::random::<[u8; 32]>())),
            hidden,
            wire,
            dir,
            client,
            states: ArcSwap::from_pointee(HashMap::new()),
            queue,
            jobs: Mutex::new(Some(rx)),
            writers,
            running: std::sync::Mutex::new(HashSet::new()),
            audiences: ArcSwap::from_pointee(HashMap::new()),
            labelers: std::sync::OnceLock::new(),
            readers: std::sync::OnceLock::new(),
            mentions_ready: std::sync::atomic::AtomicBool::new(false),
            hydrator: std::sync::OnceLock::new(),
            live: std::sync::OnceLock::new(),
            communities: ArcSwap::from_pointee(communities::Kept::default()),
            tried: std::sync::Mutex::new(HashMap::new()),
            renew_backoff: std::sync::Mutex::new(HashMap::new()),
            community_kick: tokio::sync::Notify::new(),
            private_owners: ArcSwap::from_pointee(HashSet::new()),
            everyone_labelers: ArcSwap::from_pointee(BTreeSet::new()),
            bans: std::sync::OnceLock::new(),
            open_stamps: std::sync::Mutex::new(HashMap::new()),
            open_counts: std::sync::Mutex::new(health::OpenCounts::default()),
        })
    }

    /// The Umbrae bans: the set `serve` shares with the executor, else one
    /// of its own (tests).
    pub(crate) fn bans(&self) -> &crate::private_tier::umbrae_bans::Bans {
        self.bans.get_or_init(crate::private_tier::umbrae_bans::Bans::default)
    }

    /// `https://<public hostname>`: where hosts send notifications.
    pub(crate) fn notify_endpoint(&self) -> String {
        format!("https://{}", self.hostname)
    }

    /// Queue a sync of `id` (nothing without the hidden-post side).
    pub(crate) fn queue_sync(&self, id: i64) {
        if self.hidden {
            let _ = self.queue.send(Job { id, full: false });
        }
    }

    /// One held space.
    pub(crate) fn held(&self, id: i64) -> Option<Arc<Held>> {
        self.states.load().get(&id).cloned()
    }

    /// Every held space.
    pub(crate) fn all_held(&self) -> Arc<HashMap<i64, Arc<Held>>> {
        self.states.load_full()
    }

    pub(crate) fn set_held(&self, held: Held) {
        let id = held.id;
        let held = Arc::new(held);
        self.states.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.insert(id, Arc::clone(&held));
            m
        });
    }

    /// A held space's credential expiry, as just stored or cleared, so
    /// serving follows it at once.
    pub(crate) fn set_cred_expires(&self, id: i64, expires: Option<DateTime<Utc>>) {
        self.states.rcu(|m| {
            let mut m = HashMap::clone(m);
            if let Some(h) = m.get(&id) {
                let mut h = Held::clone(h);
                h.cred_expires = expires;
                m.insert(id, Arc::new(h));
            }
            m
        });
    }

    pub(crate) fn drop_held(&self, id: i64) {
        self.states.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.remove(&id);
            m
        });
    }
}

/// Why Umbrae is not running, for Health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotRunning {
    Off,
}

/// What `serve` gets: the running subsystem and its routes, or why not.
pub(crate) enum Started {
    /// The subsystem, its routes, and the marker layer's state.
    Running(Arc<Umbrae>, axum::Router, Box<routes::UmbraeState>),
    Not(NotRunning),
}

/// Build and start Umbrae for `serve` when it is on: the labelers' rounds
/// when `labeler_service` is given; with the state key, the hidden-post
/// worker, status checks and sweeps; all spawned into `tasks`.
/// `connected` carries the labeler service's label stream connects.
///
/// # Errors
///
/// The client could not be built, or the spaces could not be loaded.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start(
    cfg: &crate::config::AppConfig,
    pool: &PgPool,
    resolver: &crate::identity::IdentityResolver,
    app: crate::xrpc::AppState,
    label_service: Option<Arc<crate::moderation::label_service::LabelService>>,
    labeler_service: Option<Arc<crate::moderation::label_service::LabelService>>,
    connected: Option<tokio::sync::mpsc::UnboundedReceiver<String>>,
    bans: crate::private_tier::umbrae_bans::Bans,
    tasks: &mut Vec<tokio::task::JoinHandle<()>>,
) -> Result<Started, String> {
    let u = &cfg.file.umbrae;
    if !u.enabled {
        return Ok(Started::Not(NotRunning::Off));
    }
    let state_key = cfg.env.umbrae_state_key.as_ref();
    if state_key.is_none() {
        tracing::warn!(event = "umbrae_no_state_key", "Umbrae is on without APP_UMBRAE_STATE_KEY_HEX: Umbrae posts are off; Umbrae labelers run");
    }
    let client = crate::net::transport::umbrae_client(&crate::net::NetConfig::from_app(cfg), &cfg.file.net).map_err(|e| e.to_string())?;
    let wire = Wire::new(Arc::new(transport::HttpNet { client: client.clone() }), usize::try_from(u.repo_max_bytes).unwrap_or(usize::MAX));
    let dir = Dir(Arc::new(directory::ResolverDir::new(resolver)));
    let keys = ClientKeys::from_secrets(cfg.env.umbrae_client_key.as_ref(), cfg.env.umbrae_client_key_previous.as_ref(), cfg.env.umbrae_client_key_next.as_ref());
    let writers = writers::Writers::new(Some(resolver), Some(client.clone()));
    let umbrae = Umbrae::new(pool.clone(), u.clone(), &cfg.env.public_hostname, state_key.map(|k| StateKey::new(k.expose())), wire, dir, keys, writers);
    let hidden = umbrae.hidden;
    let _ = umbrae.bans.set(bans);
    let _ = umbrae.hydrator.set(app.hydrator.clone());
    let _ = umbrae.live.set(app.membership.live.clone());
    // The communities first: a held community space's state reads them.
    let communities = umbrae.load_communities().await.map_err(|e| format!("loading the Umbrae communities: {e}"))?;
    let private = umbrae.load_private().await.map_err(|e| format!("loading the Umbrae private accounts: {e}"))?;
    umbrae.load_everyone_labelers().await.map_err(|e| format!("loading the everyone-space labelers: {e}"))?;
    // The labelers from cairn, before the spaces: a community space's
    // label writer is its labeler's account (Umbrae v0.9.0).
    // Who may read hidden posts comes from the same cairn: the label
    // service, else the Umbrae labeler service.
    let readers_service = readers::source(label_service.as_ref(), labeler_service.as_ref());
    let labelers = Arc::new(labelers::Labelers::new(labeler_service, app.membership.aster_holders.clone()));
    let _ = umbrae.labelers.set(Arc::clone(&labelers));
    let held_labelers = umbrae.load_labelers(&labelers).await.map_err(|e| format!("loading the Umbrae labelers: {e}"))?;
    let loaded = umbrae.load().await.map_err(|e| format!("loading the Umbrae spaces: {e}"))?;
    // Data kept from an earlier run never reaches a reader untaken-down.
    let withheld = umbrae.reconcile_withheld().await.map_err(|e| format!("reconciling Umbrae takedowns: {e}"))?;
    if withheld > 0 {
        tracing::info!(event = "umbrae_withheld_at_start", rows = withheld, "Umbrae rows taken down while off were withheld");
    }
    if labelers.service.is_some() {
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_labelers(Arc::clone(&labelers), connected)));
    }
    let readers = if hidden {
        // Umbrae v0.4.0's records, once: every held space synced in full.
        let resync = umbrae.resync_v040().await.map_err(|e| format!("queueing the Umbrae v0.4.0 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v040_resync", spaces = resync.len(), "every held Umbrae space is synced in full once for v0.4.0");
        }
        // Umbrae v0.4.1's hidden lists, once: every held only-me space.
        let resync = umbrae.resync_v041().await.map_err(|e| format!("queueing the Umbrae v0.4.1 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v041_resync", spaces = resync.len(), "every held only-me space is synced in full once for v0.4.1");
        }
        // Umbrae v0.4.2's profiles, follows and gates, once: every held
        // group and only-me space.
        let resync = umbrae.resync_v042().await.map_err(|e| format!("queueing the Umbrae v0.4.2 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v042_resync", spaces = resync.len(), "every held group and only-me space is synced in full once for v0.4.2");
        }
        // Umbrae v0.7.0's lists, subscriptions and profile copies, once:
        // every held group and only-me space.
        let resync = umbrae.resync_v070().await.map_err(|e| format!("queueing the Umbrae v0.7.0 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v070_resync", spaces = resync.len(), "every held group and only-me space is synced in full once for v0.7.0");
        }
        // Umbrae v0.7.3's one profile, once: every held profile space.
        let resync = umbrae.resync_v073().await.map_err(|e| format!("queueing the Umbrae v0.7.3 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v073_resync", spaces = resync.len(), "every held profile space is synced in full once for v0.7.3");
        }
        // Umbrae v0.10.6's records, once: every held space but labelers
        // and private spaces.
        let resync = umbrae.resync_v0106().await.map_err(|e| format!("queueing the Umbrae v0.10.6 re-sync: {e}"))?;
        if !resync.is_empty() {
            tracing::info!(event = "umbrae_v0106_resync", spaces = resync.len(), "every held space is synced in full once for v0.10.6");
        }
        // Umbrae v0.11.0's rule on replies under public posts, once, before
        // any sync: the held posts it refuses are listed and kept as they
        // were.
        if let Some(listed) = umbrae.list_public_replies().await.map_err(|e| format!("listing the Umbrae replies under public posts: {e}"))? {
            tracing::info!(event = "umbrae_v0110_public_replies", posts = listed, "Umbrae posts held under public posts before v0.11.0 are kept as they were");
        }
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run()));
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_writers()));
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_sweeps()));
        // Public poll votes moving into only-me spaces.
        tasks.push(tokio::spawn(crate::private_tier::polls::run_vote_moves(umbrae.pool.clone())));
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_ban_purges()));
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_open_watch()));
        tasks.push(tokio::spawn(Arc::clone(&umbrae).run_communities()));
        // Host moves from the firehose's `#identity` events.
        if let Some(rx) = moves::listen() {
            tasks.push(tokio::spawn(Arc::clone(&umbrae).run_identity(rx)));
        }
        // Mentions of posts held before this backfill, once; until then the
        // notifications' mention source is skipped.
        let backfill = Arc::clone(&umbrae);
        tasks.push(tokio::spawn(async move {
            match backfill.backfill_mentions().await {
                Ok(rows) => tracing::info!(event = "umbrae_mentions_backfilled", rows, "Umbrae mentions are derived"),
                Err(error) => tracing::warn!(event = "umbrae_mentions_backfill_failed", %error, "the Umbrae mention backfill failed; hidden mention notifications are off until the next start"),
            }
            // Whom the records held in private accounts' spaces before
            // Umbrae v0.10.11 notify, once.
            match backfill.backfill_private_notifications().await {
                Ok(rows) => tracing::info!(event = "umbrae_private_notifications_backfilled", rows, "the notification targets in private accounts' spaces are derived"),
                Err(error) => tracing::warn!(event = "umbrae_private_notifications_backfill_failed", %error, "the backfill of notification targets in private accounts' spaces failed; it runs again at the next start"),
            }
            // Umbrae v0.10.13: a notification preference history for each
            // record held without one, from its own sighting.
            match backfill.backfill_prefs_history().await {
                Ok(rows) => tracing::info!(event = "umbrae_prefs_history_backfilled", rows, "notification preference histories are started"),
                Err(error) => tracing::warn!(event = "umbrae_prefs_history_backfill_failed", %error, "the notification preference history backfill failed; each starts at its only-me space's next apply"),
            }
        }));
        let readers = readers::Readers::load(pool, readers_service, u.hidden_post_readers.clone()).await.map_err(|e| format!("loading the hidden-post readers: {e}"))?;
        if readers.has_service() {
            tasks.push(tokio::spawn(readers.clone().run(pool.clone())));
        }
        readers
    } else {
        readers::Readers::new(None, Vec::new(), None)
    };
    let _ = umbrae.readers.set(readers.clone());
    tasks.push(tokio::spawn(Arc::clone(&umbrae).run_gauges()));
    app.hydrator.set_extra_labels(Arc::new(routes::Attach(Arc::clone(&umbrae))));
    let state = routes::UmbraeState {
        app,
        umbrae: Arc::clone(&umbrae),
        window: Arc::default(),
        floors: cfg.file.private_read.floor_ms.clone(),
        blobs: Arc::new(tokio::sync::Semaphore::new(usize::try_from(u.blob_concurrency.max(1)).unwrap_or(1))),
        blob_viewers: Arc::default(),
        readers,
    };
    let router = routes::router(state.clone(), hidden);
    routes::set_mounted();
    if hidden {
        routes::set_notify_mounted();
    }
    tracing::info!(event = "umbrae_started", spaces = loaded, labelers = held_labelers, communities, private, hidden, "Umbrae is running");
    Ok(Started::Running(umbrae, router, Box::new(state)))
}

/// Count one read of `method` by its outcome word.
pub(crate) fn reads(method: &'static str, outcome: &'static str) {
    metrics::counter!(metric::READS, "method" => method, "outcome" => outcome).increment(1);
}

/// Unix seconds now.
pub(crate) fn unix_now() -> i64 {
    Utc::now().timestamp()
}
