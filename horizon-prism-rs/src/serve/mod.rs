//! `serve` (design-v2 §3.3): configuration, the migration gate, the shared
//! `PgPool` / Redis / `net` transports / `IdentityResolver` / `ScopeState`,
//! the background tasks, and the HTTP listener.
//!
//! Every `net` user is given its intent here (design-v4 §11 G-9): request
//! paths the public transport (or, for subject-named hosts, the transport
//! of the request's mode, through `Transports::for_request`), background
//! work and the private tier the internal one.
//!
//! HTTP: the `app.bsky.*` surface (§7.1), the `app.nearhorizon.private.*`
//! endpoints (§7.9), Thread Lens (§10), `resolveDid` (§8.7), `requestRecord` (§5.9),
//! `/.well-known/did.json` and `GET /xrpc/_health`.

pub mod health;
#[cfg(all(test, feature = "standin-hosts"))]
mod standin_tests;
#[cfg(test)]
mod startup_tests;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use metrics_exporter_prometheus::PrometheusBuilder;
use redis::aio::ConnectionManager;
use tokio::net::TcpListener;

use crate::aggregations::counts::CountRefresher;
use crate::aggregations::{PurgeLifecycle, Purger, Rebuild, ScopeState};
use crate::config::AppConfig;
use crate::db::retention::{PublicRetention, RetentionInputs, RetentionSettings, RetentionTask, spawn_scheduler};
use crate::db::schema_backfill::{self, SchemaBackfill};
use crate::db::{GateError, ScopeGuard, StorageSampler, enforce_gate};
use crate::admin_executor::{AdminExecutor, Handlers};
use crate::firehose::backfill::{Backfill, BackfillSource, NetSource};
use crate::subscriptions::{self, applier::Applier, fetch::Bounds, pds::PdsOwners, runner::{Lanes, ListSync}};
use crate::sync::{BudgetRates, HeadProber, HostBudgets};
use crate::firehose::consumer::{Consumer, ConsumerStatus, LAG_SAMPLE_INTERVAL, spawn_lag_sampler};
use crate::firehose::coverage::CoverageTracker;
use crate::firehose::watermark::Watermarks;
use crate::firehose::writer::Writer;
use crate::identity::fetch_cell::AuthBudget;
use crate::indexing::{PublicIndexing, PublicModeSettings};
use crate::identity::{IdentityRefresher, IdentityResolver, IdentitySettings, PersistencePolicy};
use crate::microcosm::ConstellationClient;
use crate::net::{Intent, NetConfig, Transports};
use crate::aggregations::enroll::AutoEnroller;
use crate::constellation::resolve_did::ResolveDidState;
use crate::constellation::{Cascade, DidLookup, RequestLookup, Router as DidRouter, RoutingTable};
use crate::hydration::upstream::{PdsLister, RealUpstreamSource};
use crate::hydration::{HydrationConfig, Hydrator, ReadCache};
use crate::microcosm::SlingshotClient;
use crate::threadlens::{Ladder, ThreadLensState};
use crate::kryphocron_glue::GlueContext;
use crate::private_tier::handlers::PrivateState;
use crate::private_tier::retention::PrivateRetention;
use crate::private_tier::{KryphocronPrivateTier, PrivateTier};
use crate::xrpc::backstop::{Backstop, VerifyLimits};
use crate::xrpc::member_keys::MemberKeys;
use crate::xrpc::pools::{HostBuckets, RequesterLimit, Shares};
use crate::xrpc::{AppState, RateLimits};
use crate::admin::probes::{AuditLatch, PROBE_TIMEOUT};
use health::HealthState;

/// Exit code for configuration errors and the migration gate (EX_CONFIG).
pub const EXIT_CONFIG: u8 = 78;
/// Exit code after a restart from the admin UI (admin-ui design §8.5,
/// EX_TEMPFAIL): the supervisor starts `serve` again.
pub const EXIT_RESTART: u8 = 75;
/// Timeout for the startup Redis connection.
pub const REDIS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the in-process gauges `viewer_private_cache_entries` and
/// `host_budget_buckets` are sampled.
const PROCESS_GAUGES_EVERY: Duration = Duration::from_secs(15);

/// The in-process gauges' sampler, for as long as the process runs.
async fn sample_process_gauges(read_cache: ReadCache, budgets: HostBudgets) {
    loop {
        read_cache.sample_private();
        budgets.sample();
        tokio::time::sleep(PROCESS_GAUGES_EVERY).await;
    }
}
/// The `worker_state` key marking the private display refill as queued
/// (private posting §3.1).
pub const PRIVATE_DISPLAY_REFILL: &str = "private_display_refill";
/// The `worker_state` key of the fronters refill (plural-pronouns §1.1).
pub const PRIVATE_FRONTERS_REFILL: &str = "private_fronters_refill";

/// A startup failure, with the process exit code to use.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct StartupError {
    pub message: String,
    pub exit_code: u8,
}

impl StartupError {
    fn new(exit_code: u8, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exit_code,
        }
    }
}

/// `retention` inputs: private row authors from the private tier (after
/// `PrivateRetention` ran), and the tombstone counts kept in `ScopeState`.
struct ScopeRetentionInputs {
    scope: ScopeState,
    pool: sqlx::PgPool,
    full_kinds: Vec<crate::config::FullGroup>,
    schema: crate::db::schema_backfill::SchemaStatus,
}

#[async_trait]
impl RetentionInputs for ScopeRetentionInputs {
    async fn private_row_authors(&self) -> Result<Vec<String>, sqlx::Error> {
        crate::private_tier::retention::row_authors(&self.pool).await
    }

    async fn subscription_tombstones_aged(&self) -> Result<(), sqlx::Error> {
        self.scope.reload_tombstone_counts(&self.pool).await
    }

    async fn full_groups(&self) -> Vec<crate::config::FullGroup> {
        if self.scope.public_breadth() == crate::indexing::Breadth::Full { self.full_kinds.clone() } else { Vec::new() }
    }

    fn age_indexes_ready(&self) -> bool {
        self.schema.indexes_ready()
    }
}

fn init_tracing(level: &str) {
    let filter = tracing_subscriber::EnvFilter::try_new(level)
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_current_span(false)
        .try_init();
}

async fn redis_manager(url: &str) -> Result<ConnectionManager, StartupError> {
    let client = redis::Client::open(url).map_err(|e| StartupError::new(EXIT_CONFIG, format!("redis url: {e}")))?;
    tokio::time::timeout(REDIS_CONNECT_TIMEOUT, ConnectionManager::new(client))
        .await
        .map_err(|_| StartupError::new(1, "redis connect timed out"))?
        .map_err(|e| StartupError::new(1, format!("redis connect: {e}")))
}

/// Run `serve` until SIGTERM, Ctrl-C or a restart from the admin UI.
///
/// # Errors
///
/// A [`StartupError`] carrying the exit code.
pub async fn run() -> Result<Stopped, StartupError> {
    if let Some(marker) = crate::test_build::marker() {
        eprintln!("{marker}: built with the test helpers; never deploy this build");
    }
    // A Phase B test build says what it is before its config loads, so on
    // every start, a failed one included: on stderr, which no log filter
    // suppresses, and at error level in the log.
    #[cfg(feature = "standin-hosts")]
    {
        eprintln!("{}: this binary can reach private test origins; never deploy this build", crate::net::standin::MARKER);
        let level = std::env::var(crate::config::ENV_LOG_LEVEL).ok().filter(|v| !v.trim().is_empty());
        init_tracing(level.as_deref().unwrap_or(crate::config::DEFAULT_LOG_LEVEL));
        tracing::error!(event = "standin_hosts_build", marker = crate::net::standin::MARKER, "built with the standin-hosts feature: this binary can reach private test origins; never deploy this build");
    }
    // Only a core setting stops the start; anything else wrong is set
    // aside, logged once tracing is up, and shown in the admin UI.
    let loaded = AppConfig::load_for_start().map_err(|e| StartupError::new(EXIT_CONFIG, format!("config_error: {e}")))?;
    let (cfg, file_table, set_aside) = (loaded.cfg, loaded.table, loaded.set_aside);
    // A test build never serves as an ordinary deployment: it needs its
    // listed origins, checked before any port is bound.
    #[cfg(feature = "standin-hosts")]
    {
        crate::net::standin::required(&cfg.file.standin).map_err(|e| StartupError::new(EXIT_CONFIG, format!("config_error: {e}")))?;
        let origins: Vec<String> = cfg.file.standin.hosts.iter().map(|h| format!("{} {:?}", h.origin, h.intents)).collect();
        tracing::error!(event = "standin_hosts_origins", ?origins, "these private test origins are reachable on a request's first hop");
    }
    // For the admin UI, which writes saved settings beside it.
    let config_path = crate::config::config_path(&|var| std::env::var(var).ok());
    init_tracing(&cfg.env.log_level);
    // The recorder's handle is kept, so the admin UI can read the metrics
    // back in process (admin-ui design §9.1); `build` also spawns the
    // upkeep task, and the exporter is spawned here as `install` did.
    // The latency histograms share one set of buckets (fast-reads design
    // §7.2); the rest render as summaries.
    let mut builder = PrometheusBuilder::new().with_http_listener(cfg.file.metrics.bind);
    for name in [
        crate::private_tier::handlers::METRIC_UNFLOORED,
        crate::private_tier::handlers::METRIC_STAGES,
        crate::usage::METRIC_SECONDS,
        crate::sync::head_prober::METRIC_CHECK_SECONDS,
        crate::private_tier::fanout::METRIC_SECONDS,
        crate::refract::handlers::METRIC_READ_SECONDS,
    ] {
        builder = builder
            .set_buckets_for_metric(
                metrics_exporter_prometheus::Matcher::Full(name.to_string()),
                &crate::private_tier::handlers::unfloored_buckets(),
            )
            .map_err(|e| StartupError::new(1, format!("metrics exporter: {e}")))?;
    }
    let (recorder, exporter) = builder.build().map_err(|e| StartupError::new(1, format!("metrics exporter: {e}")))?;
    let metrics_handle = recorder.handle();
    tokio::spawn(exporter);
    metrics::set_global_recorder(recorder).map_err(|e| StartupError::new(1, format!("metrics exporter: {e}")))?;
    for item in set_aside {
        crate::config::lenient::note_at_start(item);
    }
    #[cfg(feature = "standin-hosts")]
    metrics::gauge!("standin_hosts_build").set(1.0);
    // A bench build refuses to start without its heads file (private-threads
    // design §4), and says what it is.
    #[cfg(feature = "bench-heads")]
    let bench_heads = {
        let source = crate::sync::bench_heads::BenchHeadSource::from_config(&cfg.file)
            .map_err(|e| StartupError::new(EXIT_CONFIG, format!("config_error: {e}")))?;
        tracing::warn!(
            event = "bench_heads",
            "built with the bench-heads feature: repo heads come from bench.heads_file and the background head prober is off; never deploy this build"
        );
        source
    };

    let pool = crate::db::connect(&cfg)
        .await
        .map_err(|e| StartupError::new(1, format!("database connect: {e}")))?;
    match enforce_gate(&pool, cfg.env.allow_startup_migrate).await {
        Ok(outcome) => tracing::info!(event = "migration_gate_passed", ?outcome, "migration gate passed"),
        Err(e) => {
            let code = u8::try_from(GateError::exit_code(&e)).unwrap_or(1);
            return Err(StartupError::new(code, format!("migration gate: {e}")));
        }
    }
    // The settings saved in the admin UI (admin-ui design §8.1, §8.4),
    // layered over the file unit by unit; a unit that no longer validates
    // is set aside, never a reason not to start. Everything from here on
    // reads the effective configuration.
    let file_only = cfg.file.clone();
    let cfg = crate::admin::settings::store::at_startup(&pool, cfg, &file_table)
        .await
        .map_err(|e| StartupError::new(1, format!("admin settings: {e}")))?
        .cfg;
    let live = crate::admin::settings::LiveSettings::new(&cfg.file);
    // Raised request limits: the list from the database, the factor from
    // the configuration; the executor swaps both at a change.
    let raised = crate::xrpc::rate_limit::Raised::new(&cfg.file.rate_limits);
    if let Err(error) = raised.reload(&pool).await {
        tracing::warn!(event = "raised_limits_load_failed", %error, "the raised limits list was not loaded at startup; nobody is raised until it changes");
    }
    // Umbrae bans: every gate reads the set; the executor reloads it at a
    // ban or a lift. Not loaded, nobody could be told apart, so the start
    // stops.
    let umbrae_bans = crate::private_tier::umbrae_bans::Bans::default();
    umbrae_bans.reload(&pool).await.map_err(|e| StartupError::new(1, format!("loading the Umbrae bans: {e}")))?;
    // System accounts (system-accounts design §4.3, amendment 1 §4): on with
    // its key; a missing or wrong key while lists are stored locks only the
    // feature. Only a database failure stops the start.
    let system_accounts = crate::system_accounts::at_startup(&pool, cfg.env.system_accounts_key.as_ref())
        .await
        .map_err(|e| StartupError::new(EXIT_CONFIG, format!("config_error: {e}")))?;
    tracing::info!(event = "system_accounts", enabled = system_accounts.is_on(), state = system_accounts.label(), "system accounts");
    // The catch-up (amendment 1 §6): in the background, so a slow or failing
    // round never holds the start; the methods serve once it is done.
    let system_accounts_catch_up = crate::system_accounts::catch_up_task(pool.clone(), &system_accounts);
    let restart = crate::admin::settings::RestartHandle::default();
    log_community_auto_enroll(&cfg.file);
    // The effective head age, for the release check (private-threads design
    // §5), and the bucket note of §3.4.
    tracing::info!(
        event = "config_head_max_age",
        "config: sync.head_max_age_secs={}",
        cfg.file.sync.head_max_age_secs
    );
    if cfg.file.sync.max_head_fetches_per_request > cfg.file.sync.read_fetch_rate_per_host {
        tracing::warn!(
            event = "config_head_fetches_over_host_rate",
            max_head_fetches_per_request = cfg.file.sync.max_head_fetches_per_request,
            read_fetch_rate_per_host = cfg.file.sync.read_fetch_rate_per_host,
            "sync.max_head_fetches_per_request is above sync.read_fetch_rate_per_host: a private thread's head round can find a host's bucket empty and miss"
        );
    }
    warn_head_fallback_bound(&cfg.file);
    // First-run setup (admin-ui design §5.2): while no operator exists, the
    // setup code is kept or made, and printed now and every 10 minutes.
    let setup_code_file = crate::admin::setup_code::file_path(&cfg.env.data_dir);
    let mut setup_reprint = None;
    if cfg.file.admin.web_ui {
        match crate::admin::setup_code::at_startup(&pool, &setup_code_file).await {
            Ok(Some(open)) => {
                crate::admin::setup_code::print(&open, &cfg.env.public_hostname);
                setup_reprint = Some(crate::admin::setup_code::spawn_reprint(
                    pool.clone(),
                    setup_code_file.clone(),
                    cfg.env.public_hostname.clone(),
                ));
            }
            Ok(None) => {}
            // No setup code: the admin UI cannot be set up this run, and
            // nothing else needs it.
            Err(e) => crate::config::lenient::note_at_start(crate::config::SetAside {
                key: "admin setup code".to_string(),
                problem: format!("{e}; the admin UI cannot be set up until this is fixed and Prism restarts"),
            }),
        }
    }
    // The memory of learned blocks (§5.14.18.1) is off unless switched on.
    // Off, its table holds nothing: emptied here, best effort.
    if !cfg.file.farsight.memory.enabled {
        crate::farsight::truncate_memory(&pool).await;
        for problem in crate::farsight::memory_problems(&cfg.file.farsight)
            .into_iter()
            .filter(|p| !p.contains("needs farsight.url"))
        {
            tracing::warn!(event = "farsight_memory_config", %problem, "this value would be rejected if farsight.memory.enabled were true");
        }
    }
    let redis = redis_manager(&cfg.env.redis_url).await?;
    let consumer_redis = redis_manager(&cfg.env.redis_url).await?;
    // The three `net` transports (design-v4 §II-8.5), and what the startup
    // warning says of the internal resolver (§11 G-9 "Upstream DNS").
    let nets = Transports::new(&NetConfig::from_app(&cfg), &cfg.file.net).map_err(|e| StartupError::new(1, format!("net client: {e}")))?;
    // Refract's client: the communities it lists are reached even under a
    // host ban's connections.
    let refract_client =
        Transports::unbanned_internal_client(&NetConfig::from_app(&cfg), &cfg.file.net).map_err(|e| StartupError::new(1, format!("net client: {e}")))?;
    for warning in crate::net::transport::warnings(&cfg.file.net) {
        tracing::warn!(event = "net_nameservers_config", %warning, "internal lookups may be visible to others who query the same resolver");
    }

    let private: Arc<dyn PrivateTier> = Arc::new(KryphocronPrivateTier);
    let scope = ScopeState::load(
        &pool,
        private.as_ref(),
        cfg.file.scope.policy,
        cfg.file.scope.max_follow_scope_per_member,
    )
    .await
    .map_err(|e| StartupError::new(1, format!("loading scope state: {e}")))?
    .with_windows(cfg.file.scope.windows());
    // Full indexing's admission inputs, before the first writer.
    scope
        .load_full(&pool, &cfg.file.full, &cfg.file.firehose.relay_labels.values().cloned().collect::<Vec<_>>())
        .await
        .map_err(|e| StartupError::new(1, format!("loading full indexing's sets: {e}")))?;
    // Host bans: the process's set, loaded before the first writer or
    // fetch; its banned accounts are the scope sets' own. Not loaded,
    // nothing banned could be refused, so the start stops.
    let host_bans = crate::host_bans::HostBans::global().clone();
    host_bans.attach_dids(scope.host_banned());
    host_bans.reload(&pool).await.map_err(|e| StartupError::new(1, format!("loading the host bans: {e}")))?;
    let host_ban_deps = crate::host_bans::HostBanDeps {
        bans: host_bans.clone(),
        lookup: Some(nets.internal().lookup()),
        trusted_proxy: Some(cfg.file.http.trusted_proxy),
        settings: cfg.file.host_bans.clone(),
    };
    let host_ban_upkeep = crate::host_bans::upkeep::spawn_upkeep(pool.clone(), host_ban_deps.clone(), crate::host_bans::upkeep::services_of(&cfg.file));
    if !crate::aggregations::policy::grows_on_interaction(cfg.file.scope.policy) {
        tracing::info!(
            event = "scope_windows_unused",
            "scope.reply_quote_days and scope.like_repost_days are unused under this scope.policy"
        );
    }
    // The public-indexing switch (public-indexing design §3.5): its startup
    // sequence runs before the first writer (`purger.resume_all` below) and
    // hands back the one task the state needs, spawned here.
    let public = PublicIndexing::new(pool.clone(), scope.clone(), PublicModeSettings::from_config(&cfg.file.indexing))
        .with_full_kinds(&cfg.file.full.kinds)
        .with_data_dir(&cfg.env.data_dir)
        .with_trial_defaults(&cfg.file.full_trial);
    let public_task = public
        .startup(&cfg.file.indexing)
        .await
        .map_err(|e| StartupError::new(1, format!("public indexing startup: {e}")))?;
    let policy: Arc<dyn PersistencePolicy> = Arc::new(scope.clone());
    // Internal by default; each request-path user takes its own view.
    let resolver = IdentityResolver::new(nets.clone(), pool.clone(), IdentitySettings::from_app(&cfg), policy, Intent::Internal);
    // Host bans read callers Prism has not stored from the identity cache,
    // and remember direct callers' addresses for account bans.
    host_bans.set_identity(resolver.cache().clone());
    host_bans.set_lookup(nets.internal().lookup());
    let (recorder, recorded) = crate::host_bans::addresses::Recorder::new();
    host_bans.set_recorder(recorder.clone());
    let host_ban_writer = crate::host_bans::addresses::spawn_writer(
        crate::host_bans::addresses::WriterDeps { pool: pool.clone(), bans: host_bans.clone(), lookup: Some(nets.internal().lookup()), identity: Some(resolver.cache().clone()) },
        cfg.file.host_bans.clone(),
        recorder,
        recorded,
    );
    // Refract's startup (refract design §4.2): the config task's clearing
    // commits, then its in-memory sets are loaded, before the first writer.
    crate::refract::Refract::new(
        pool.clone(),
        scope.clone(),
        live.clone(),
        cfg.file.refract.clone(),
        crate::refract::net::RefractNet::new(refract_client.clone(), Vec::new(), None, &cfg.file.refract),
        &resolver,
    )
    .startup()
    .await
    .map_err(|e| StartupError::new(1, format!("refract startup: {e}")))?;
    // The moderation services bound at this start, before the first read
    // of the gate: their labels apply from here on.
    // Each with its role: public (`services`) or kryphocron
    // (`kryphocron_services`).
    let moderation_sources = cfg.file.moderation.sources();
    let moderation_dids: Vec<String> = moderation_sources.iter().map(|(d, _)| d.clone()).collect();
    crate::moderation::sources::sync(&pool, &moderation_sources)
        .await
        .map_err(|e| StartupError::new(1, format!("binding the moderation services: {e}")))?;
    // The services' kept profiles and label definitions: those of services
    // no longer configured, or kept under another role, are deleted first.
    let moderation_profiles = crate::moderation::profiles::start(&pool, &moderation_sources)
        .await
        .map_err(|e| StartupError::new(1, format!("loading the moderation services' profiles: {e}")))?;
    // Each label stream's connect asks for its service's profile.
    let (profile_tx, profile_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    // The label service's first connect starts its check.
    let (check_tx, check_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let label_service_did = cfg.file.moderation.label_service().map(str::to_string);
    crate::moderation::label_service::forget_other_checks(&pool, label_service_did.as_deref().unwrap_or_default())
        .await
        .map_err(|e| StartupError::new(1, format!("clearing old label service checks: {e}")))?;
    // Who may use Cairn Mod Reveal: with a label service, its Reveal
    // holders, kept from the last read (another service's copy is deleted).
    let aster_holders = crate::aster::holders::start(&pool, label_service_did.as_deref())
        .await
        .map_err(|e| StartupError::new(1, format!("loading the Reveal holders: {e}")))?;
    // The label service's connects ask for its Reveal holders.
    let (holders_tx, holders_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    // The label service's connects ask for cairn's trusted verifier.
    let (verifier_tx, verifier_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    // Verification badges (verification design v1): cairn's verifier as
    // kept, read by its own poll. Always built; each use checks the
    // live switch `verification.enabled`.
    if cfg.file.features.verification == Some(true) {
        tracing::warn!(event = "config_key_removed", key = "features.verification", "features.verification is ignored: turn verification on or off on the admin Verification page (verification.enabled)");
    }
    let verification = {
        let kept = crate::verification::cairn::start(&pool, label_service_did.as_deref())
            .await
            .map_err(|e| StartupError::new(1, format!("loading cairn's trusted verifier: {e}")))?;
        let state = crate::verification::Verification::new(pool.clone(), live.clone(), kept.as_ref().and_then(|k| k.verifier.clone()));
        Some(crate::verification::cairn::CairnVerifier::new(state, kept))
    };
    // Umbrae's labeler service (umbrae-sync): `[umbrae]
    // labeler_service`, else the label service; its connects start a pull.
    let umbrae_labeler_did = if cfg.file.umbrae.enabled { cfg.file.umbrae.labeler_service(label_service_did.as_deref()).map(str::to_string) } else { None };
    let (umbrae_connect_tx, umbrae_connect_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut moderation_docs: Option<Arc<dyn crate::moderation::subscriber::LabelerDocs>> = None;
    // A service that moved between the lists is read again from the start
    // under its new role; lost here, the move would be lost for good.
    crate::moderation::subscriber::adopt_roles(&pool, &moderation_sources)
        .await
        .map_err(|e| StartupError::new(1, format!("moving moderation services between the lists: {e}")))?;
    let moderation_statuses = crate::moderation::subscriber::Statuses::new(&moderation_sources);
    // Their takedowns, reconciled before any writer runs: a takedown issued
    // while Prism was down is removed, and one that ended, or whose service
    // left the list, is fetched again. A subject only a replaying service
    // wants waits for that service's tip.
    let takedown_reconciler = crate::moderation::takedowns::Reconciler::new(pool.clone(), scope.clone());
    let mut takedowns_at_start = crate::moderation::takedowns::at_startup(&takedown_reconciler, &moderation_dids)
        .await
        .map_err(|e| StartupError::new(1, format!("reconciling moderation takedowns: {e}")))?;
    // Rule 4 (§4.3): the applier runs list phases and releases.
    let applier = Applier::new(pool.clone(), scope.clone(), cfg.file.lists.sync_min_interval_secs);
    // The storage bound for the member count now (§4.7.6); the storage
    // sampler keeps the gauge current.
    let members: i64 = sqlx::query_scalar("SELECT count(*) FROM members")
        .fetch_one(&pool)
        .await
        .map_err(|e| StartupError::new(1, format!("counting members: {e}")))?;
    subscriptions::gauges::log_rows_bound(
        u64::try_from(members).unwrap_or(0),
        cfg.file.lists.subscribed_max_per_member,
        cfg.file.lists.subscribed_max_items,
    );
    let list_budget = subscriptions::references::Budget {
        max_references: cfg.file.lists.subscribed_max_per_member,
        max_owners: cfg.file.lists.max_owners_per_member,
    };
    // The live feed's hub (admin-ui-live-feed design §4.1), before the
    // writer, so every clone of the writer carries its tap; only with the
    // web UI on.
    let live_hub = cfg.file.admin.web_ui.then(|| crate::admin::live::Hub::new(cfg.file.admin.live_feed_snippets));
    // One id interning for the process: every writer shares its cache.
    let ids = crate::db::ids::Ids::new(pool.clone());
    // Full indexing's crawl queues: accounts first seen live, and accounts
    // members read.
    let first_sight = Arc::new(crate::indexing::crawl::FirstSight::new(crate::indexing::crawl::QUEUE_CAP));
    let on_demand = Arc::new(crate::indexing::crawl::OnDemand::new(crate::indexing::crawl::QUEUE_CAP));
    scope
        .set_crawl_reads(
            (cfg.file.full.on_demand == crate::config::OnDemand::Members).then(|| Arc::clone(&on_demand)),
            cfg.file.full_crawl.skip_older_than_days > 0 || cfg.file.retention.max_age_days > 0,
        )
        .await;
    let writer = Writer::new(pool.clone(), scope.clone(), Arc::clone(&private))
        .with_ids(ids)
        .with_first_sight(Arc::clone(&first_sight))
        .with_bulk_arm(cfg.file.firehose.bulk_arm)
        .with_verification(verification.as_ref().map(|v| v.state.clone()));
    let writer = match &live_hub {
        Some(hub) => writer.with_feed(hub.tap()),
        None => writer,
    }
    .with_list_references(list_budget, applier.clone())
        .with_subscribed_post_max_age_secs(cfg.file.notifications.subscribed_post_max_age_secs)
        .with_private_notify_max_age_hours(cfg.file.private_notify.backfill_max_age_hours)
        .with_subscription_limits(subscriptions::copy::Limits {
            max_items: cfg.file.lists.subscribed_max_items,
            tombstones_max_per_owner: cfg.file.lists.subscription_tombstones_max_per_owner,
        });
    // An account a recompute unbans gets its jobs again through this writer.
    host_bans.set_refiller(writer.clone(), cfg.file.lists.sync_min_interval_secs);
    let purger = Purger::new(pool.clone(), scope.clone(), Arc::clone(&private))
        .with_sync_min_interval_secs(cfg.file.lists.sync_min_interval_secs)
        .with_applier(applier.clone())
        .with_system_accounts(system_accounts.clone())
        .with_live(live.clone());
    // Constellation for background work: backfill, the count refresher and
    // the starter-pack counts.
    let constellation = ConstellationClient::new(nets.internal().client().clone(), &cfg.file.microcosm.constellation_url);

    let mut tasks = Vec::new();
    tasks.extend(setup_reprint);
    // The `exp` timer ends a takedown when its label expires.
    tasks.push(takedown_reconciler.clone().spawn_timer());
    if let Some(hub) = &live_hub {
        takedown_reconciler.copies().set_feed(hub.tap());
    }
    tasks.extend(system_accounts_catch_up);
    tasks.push(host_ban_upkeep);
    tasks.push(host_ban_writer);
    if let Some(task) = public_task {
        tasks.push(public.spawn(task));
    }

    // Every upstream a public request reaches has one request bucket,
    // split into pools and per-requester shares (design-v3 §II-8.3).
    let shares = Shares::from_config(&cfg.file);
    // The fallback's keys stop a start only when it is switched on
    // (§5.14.17.1); off, what would be rejected is only said.
    if !cfg.file.farsight.fallback.enabled {
        for problem in crate::farsight::fallback_problems(&cfg.file.farsight, &cfg.file.constellation.networks)
            .into_iter()
            .filter(|p| !p.contains("needs farsight.url"))
        {
            tracing::warn!(event = "farsight_fallback_config", %problem, "this value would be rejected if farsight.fallback.enabled were true");
        }
    }
    // The block-list index (design-v3 §5.14), only when configured.
    let farsight_client = match (&cfg.file.farsight.url, &cfg.env.farsight_token) {
        (Some(url), Some(token)) => {
            let client = crate::farsight::FarsightClient::new(&nets, url, token.expose());
            if client.is_none() {
                crate::config::lenient::note_at_start(crate::config::SetAside {
                    key: crate::config::ENV_FARSIGHT_TOKEN.to_string(),
                    problem: "not a usable header value; Farsight is off".to_string(),
                });
            }
            client
        }
        _ => None,
    };
    let farsight = match farsight_client {
        Some(client) => {
            tracing::info!(event = "farsight_enabled", "inbound list blocks are read from Farsight");
            // One connection kept open, so a Thread Lens round never pays
            // for opening one.
            tasks.push(client.clone().keep_warm());
            let farsight = crate::farsight::Farsight::new(client, &cfg.file.farsight, &shares);
            // A list Bluesky's AppView no longer shows blocks no one: its
            // standing is asked of the `bluesky` network's AppView, with no
            // authentication. Without that network every list stays.
            if let Some(network) = cfg
                .file
                .constellation
                .networks
                .iter()
                .find(|n| n.name == crate::refract::net::BLUESKY && n.enabled && n.appview_url != crate::config::LOCAL_APPVIEW)
            {
                farsight.enable_list_standing(crate::appview_clients::AppViewClient::new(
                    &network.name,
                    &network.appview_url,
                    crate::appview_clients::AppViewAuth::Unauth,
                    nets.public().client().clone(),
                ));
            }
            // The fallback (§5.14.17), only when the operator switched it
            // on. Validation has checked the entry it names.
            let fallback = &cfg.file.farsight.fallback;
            if fallback.enabled
                && let Some(network) = cfg.file.constellation.networks.iter().find(|n| n.name == fallback.network)
            {
                let upstream = crate::appview_clients::AppViewClient::new(
                    &network.name,
                    &network.appview_url,
                    crate::appview_clients::AppViewAuth::Unauth,
                    nets.public().client().clone(),
                );
                farsight.enable_fallback(upstream, fallback, &shares);
                tracing::warn!(
                    event = "farsight_fallback_enabled",
                    network = %network.name,
                    appview = %network.appview_url,
                    "the fallback is on: while Farsight is down, each fallback call tells this AppView that this deployment is rendering a page for a member that contains the accounts named, and it can join that with other calls from this address",
                );
            }
            Some(farsight)
        }
        None => None,
    };
    // The admin UI's Blocks page reads Farsight's status (admin-ui §6.8).
    let health_farsight = farsight.clone();
    // The memory's load (§5.14.18.1), before the first task: the purge
    // hook is made from what it returns, so no purge can clear a viewer
    // while rows are read and not yet installed.
    if let Some(farsight) = &farsight {
        let loaded = farsight.load_memory(&pool, &cfg.file.farsight.memory).await;
        purger.set_hook(loaded.hook());
        if loaded.entries.is_some() {
            tasks.push(tokio::spawn(farsight.clone().run_memory_writer()));
        }
        // The cache's sweep runs whenever Farsight is configured, with
        // the memory on or off: an entry that is never read again (a
        // Thread Lens visitor that does not come back) is removed by
        // nothing else.
        tasks.push(tokio::spawn(farsight.clone().run_cache_sweeper()));
        // `farsight_down` and `farsight_fallback_withheld{reason}`: set
        // here first, so every series exists before the first call.
        farsight.sample_gate();
        tasks.push(tokio::spawn(farsight.clone().run_gate_sampler()));
    }
    let microcosm = &cfg.file.microcosm;
    let identity = &cfg.file.identity;
    // Lodestar (lodestar-reads design), only when configured: the client,
    // its gate and the probe that keeps the gate.
    let lodestar = identity.lodestar().map(|url| {
        let lodestar = Arc::new(crate::identity::lodestar::Lodestar::new(
            nets.public().client().clone(),
            url,
            Duration::from_millis(identity.lodestar_timeout_ms),
            Duration::from_secs(identity.did_fresh_secs),
        ));
        tracing::info!(
            event = "lodestar_enabled",
            host = %lodestar.host(),
            "public request paths read identities from lodestar first; plc.directory stays the fallback and the key path's source"
        );
        tasks.push(Arc::clone(&lodestar).spawn_probe());
        lodestar
    });
    // Identity work for requests: the requester's identity share, and PLC's
    // request bucket with its issuer-refresh slice.
    let identity_share = RequesterLimit::new(
        "identity",
        identity.requester_resolutions_per_sec.0,
        identity.requester_resolutions_burst,
        cfg.file.constellation.requester_share_max_entries,
    );
    let (plc_bucket, issuer_slice) = shares.bucket_with_slice(
        "plc",
        identity.plc_request_rate_per_sec.0,
        identity.plc_request_burst,
        Duration::from_secs(identity.member_pool_refresh_secs),
    );
    let member_keys = MemberKeys::default();

    // Client authentication (§6.7, §6.8): service identity and the JWT path.
    let auth_budget = AuthBudget {
        identity: identity_share.clone(),
        plc: plc_bucket.clone(),
        slice: issuer_slice,
        members: member_keys.clone(),
    };
    let (glue, issuer_drainer) = GlueContext::new(&cfg, resolver.with_intent(Intent::Public), auth_budget)
        .map_err(|e| StartupError::new(EXIT_CONFIG, format!("config_error: {e}")))?;
    tasks.push(issuer_drainer);

    // One label stream per moderation service, of either list. Here, after
    // the service key exists: a kryphocron service's stream carries a
    // fresh service token on every connect.
    if !moderation_sources.is_empty() {
        let connector = crate::moderation::connector::GuardedConnector::new(nets.internal().clone(), &crate::net::user_agent(&cfg.env.public_hostname))
            .map_err(|e| StartupError::new(1, format!("label stream TLS: {e}")))?;
        let connector = Arc::new(connector);
        let docs: Arc<dyn crate::moderation::subscriber::LabelerDocs> = Arc::new(crate::refract::labels::Labelers::new(resolver.clone()));
        let reconcile: Arc<dyn crate::moderation::subscriber::Reconcile> =
            Arc::new(crate::moderation::takedowns::TakedownReconcile(takedown_reconciler.clone()));
        for (did, role) in &moderation_sources {
            let subscriber = match role {
                crate::moderation::subscriber::Role::Public => crate::moderation::subscriber::Subscriber::new(
                    pool.clone(),
                    did,
                    Arc::clone(&docs),
                    Arc::clone(&connector) as Arc<dyn proto_blue::ws::WebSocketConnector>,
                    Arc::clone(&reconcile),
                    moderation_statuses.clone(),
                ),
                crate::moderation::subscriber::Role::Kryphocron => crate::moderation::subscriber::Subscriber::kryphocron(
                    pool.clone(),
                    did,
                    Arc::clone(&docs),
                    Arc::clone(&connector),
                    glue.service_key.clone(),
                    Arc::clone(&reconcile),
                    moderation_statuses.clone(),
                ),
            };
            let subscriber = subscriber.with_collected(takedowns_at_start.skipped.remove(did).unwrap_or_default()).with_connected(profile_tx.clone());
            let subscriber = if label_service_did.as_deref() == Some(did.as_str()) {
                subscriber.with_connected(check_tx.clone()).with_connected(verifier_tx.clone()).with_connected(holders_tx.clone())
            } else {
                subscriber
            };
            let subscriber = if umbrae_labeler_did.as_deref() == Some(did.as_str()) { subscriber.with_connected(umbrae_connect_tx.clone()) } else { subscriber };
            tasks.push(subscriber.spawn());
        }
        moderation_docs = Some(docs);
    }
    drop(profile_tx);
    drop(check_tx);
    drop(verifier_tx);
    drop(holders_tx);
    drop(umbrae_connect_tx);

    // Purges interrupted by a crash resume first (§6.11.7).
    {
        let purger = purger.clone();
        tasks.push(tokio::spawn(async move {
            match purger.resume_all().await {
                Ok(n) => tracing::info!(event = "purges_resumed", purges = n, "interrupted purges resumed"),
                Err(error) => tracing::error!(event = "purge_resume_failed", %error, "listing interrupted purges failed"),
            }
        }));
    }
    // The never-ready expiry (membership design §3.2): a minute after the
    // start, then hourly; its window is read live at each run.
    tasks.push(crate::aggregations::expiry::NeverReadyExpiry::new(pool.clone(), purger.clone(), live.clone()).spawn());

    // Identity refresher, with the account_deleted purge hook.
    tasks.push(
        IdentityRefresher::new(pool.clone(), resolver.clone(), Arc::new(PurgeLifecycle::new(purger.clone())))
            .with_bounds(cfg.file.identity.refresher_concurrency, cfg.file.identity.refresher_queue_max)
            .spawn(),
    );

    // Firehose: watermarks, coverage, consumer, lag sampler.
    let fh = cfg.file.firehose.clone();
    let watermarks = Watermarks::new(fh.relay_labels.clone(), fh.private_relays.clone())
        .with_aliases(&fh.relay_aliases)
        .with_freshness_bound(Duration::from_secs(cfg.file.kryphocron.oracle_freshness_bound_secs));
    watermarks
        .restore(&pool)
        .await
        .map_err(|e| StartupError::new(1, format!("restoring watermarks: {e}")))?;
    // #737: a private relay that never reported holds every private read
    // back. Warn now, and again every few minutes while it is silent.
    watermarks.warn_unreported_at_start();
    tasks.push(watermarks.spawn_persister(pool.clone()));
    let coverage_labels: Vec<String> = fh.relay_labels.values().cloned().collect();
    let (coverage, coverage_task) = CoverageTracker::new(
        coverage_labels,
        Duration::from_secs(fh.coverage_window_secs),
        usize::try_from(fh.coverage_capacity).unwrap_or(usize::MAX),
    )
    .spawn();
    tasks.push(coverage_task);
    let status = Arc::new(ConsumerStatus::default());
    // The thread outline (thread outline design §3, §4): its writer is
    // spawned before the consumer, which hands it each commit's ops.
    let to = &cfg.file.thread_outline;
    let mut outline_reader = None;
    let outline_sender = if to.enabled {
        // The readers' handle goes to Thread Lens (thread outline design §5).
        let (outline, sender, outline_writer) =
            crate::thread_outline::writer::start(to.clone(), pool.clone(), redis.clone(), fh.stream_key.clone(), watermarks.clone());
        tasks.push(outline_writer.with_takedowns(scope.takedown_mirror()).spawn());
        crate::threadlens::outline::register_series();
        outline_reader = Some(crate::threadlens::outline::Reader::new(outline));
        Some(sender)
    } else {
        // Switching off deletes `through` and clears `complete_since`.
        if let Err(error) = crate::thread_outline::switch_off(&pool).await {
            tracing::warn!(event = "thread_outline_switch_off_failed", %error, "could not clear the thread outline's progress");
        }
        None
    };
    match crate::thread_outline::stored_progress(&pool).await {
        Ok((through, complete_since)) => tracing::info!(
            event = "thread_outline",
            enabled = to.enabled,
            through = ?through.map(|t| t.to_string()),
            complete_since = ?complete_since,
            window_days = to.window_days,
            "thread outline"
        ),
        Err(error) => tracing::warn!(event = "thread_outline", enabled = to.enabled, %error, "thread outline: progress unreadable"),
    }
    // A takedown relay back on its primary URL after a fallback: the
    // consumer names it, and the crawl reads its account statuses again.
    let back_on_primary = Arc::new(crate::indexing::crawl::DidQueue::new(64));
    let consumer = Consumer::new(
        fh.clone(),
        consumer_redis,
        writer.clone().with_outline(outline_sender.is_some()),
        watermarks.clone(),
        coverage,
        Arc::clone(&status),
    )
    .with_sync_min_interval_secs(cfg.file.lists.sync_min_interval_secs)
    .with_system_accounts(system_accounts.clone())
    .with_full_kinds(&cfg.file.full.kinds)
    .with_tier_board(public.tier_board())
    .with_back_on_primary(Arc::clone(&back_on_primary))
    .with_shedding(cfg.file.full.at_lag == crate::config::AtLag::Shed, std::time::Duration::from_secs(60 * u64::from(cfg.file.full.shed_margin_minutes)));
    let consumer = match outline_sender {
        Some(sender) => consumer.with_outline(sender),
        None => consumer,
    };
    let throughput = consumer.throughput_shared();
    // Full indexing's history crawl, sweeper and re-list, on the
    // consumer's clocks; idle outside breadth Full.
    {
        let relays: Vec<crate::indexing::crawl::task::Relay> = fh
            .relay_labels
            .iter()
            .filter_map(|(url, label)| crate::indexing::crawl::client::relay_base(url).map(|base| crate::indexing::crawl::task::Relay { label: label.clone(), base }))
            .collect();
        let source = crate::indexing::crawl::client::NetCrawlSource::new(
            nets.internal().client().clone(),
            resolver.clone(),
            cfg.file.full_crawl.plc_rate_per_sec,
            cfg.file.full_crawl.per_pds_rate_per_sec,
        )
        .with_plc_url(&cfg.file.identity.plc_url);
        let crawler = crate::indexing::crawl::task::Crawler::new(
            writer.clone(),
            Arc::new(source),
            cfg.file.full_crawl.clone(),
            cfg.file.full.clone(),
            relays,
            public.tier_board(),
            fh.old_filtered_relays.clone(),
            fh.dedupe_window_secs,
        )
        .with_clocks(consumer.low_water(), consumer.covered_clock())
        .with_stream(redis.clone(), &fh.stream_key)
        .with_data_dir(&cfg.env.data_dir)
        .with_queues(Arc::clone(&first_sight), Arc::clone(&on_demand))
        .with_back_on_primary(Arc::clone(&back_on_primary));
        public.attach_crawl(crawler.board());
        public.set_full_options_aside(crate::indexing::full::set_aside(&cfg.file));
        tasks.push(crawler.spawn());
    }
    // Full indexing's third-party labels: the subscriptions and the views'
    // reads; idle outside breadth Full.
    {
        let labelers = crate::refract::labels::Labelers::new(resolver.clone());
        let settings = crate::indexing::labels::Settings::from_config(&cfg.file.full);
        let upstream = crate::indexing::labels::upstream::Upstream::new(nets.internal().client().clone(), labelers.clone(), settings.cache_secs);
        let labels = crate::indexing::labels::ExternalLabels::new(settings, upstream);
        scope.set_full_labels(Arc::clone(&labels)).await;
        let subscriber = crate::indexing::labels::subscriber::Subscriber::new(
            pool.clone(),
            scope.clone(),
            labels,
            labelers,
            nets.internal().client().clone(),
            &cfg.file.identity.plc_url,
        );
        tasks.push(subscriber.spawn());
    }
    tasks.push(consumer.spawn());
    tasks.push(spawn_lag_sampler(redis.clone(), fh.clone(), throughput, LAG_SAMPLE_INTERVAL));
    // The pool's use, and what Prism's backends wait on while full runs.
    tasks.push(crate::db::waits::spawn(pool.clone(), scope.clone()));
    // Counts: the log the count triggers write, folded into the count tables.
    let counts_status = Arc::new(crate::counts::FoldStatus::new(Duration::from_millis(cfg.file.counts.fold_interval_ms)));
    tasks.push(crate::counts::Folder::new(pool.clone(), &cfg.file.counts, Arc::clone(&counts_status)).spawn());

    // The post-migration task, made here so retention's age cap can wait
    // for its indexes; it is spawned once ingest runs (below).
    let schema_backfill = SchemaBackfill::new(pool.clone(), schema_backfill::Settings::from_config(&cfg.file));
    let schema_status = schema_backfill.status();
    // Retention and the storage sampler.
    // Private retention runs first (§3.2), so the public `actors` step sees
    // the private row authors that remain.
    let retention: Vec<Arc<dyn RetentionTask>> = vec![
        Arc::new(PrivateRetention::new(scope.clone())),
        Arc::new(PublicRetention::new(Arc::new(ScopeRetentionInputs {
            scope: scope.clone(),
            pool: pool.clone(),
            full_kinds: cfg.file.full.kinds.clone(),
            schema: schema_status.clone(),
        }))),
        // In full, long-suspended accounts' public rows.
        Arc::new(crate::indexing::full::SuspendedPurge::new(scope.clone(), cfg.file.full.suspended_purge_days)),
        // The memory's table (§5.14.18.1), with or without an engine.
        Arc::new(crate::farsight::retention::MemoryRetention::new(&cfg.file.farsight.memory, farsight.clone())),
        // Rule 4's daily safety net (design-v4 §14.1 R4).
        Arc::new(crate::subscriptions::sweep::OrphanSweep::new(applier.clone(), cfg.file.lists.sync_min_interval_secs)),
        // The thread outline's window (thread outline design §3.5).
        Arc::new(crate::thread_outline::retention::OutlineRetention::new(cfg.file.thread_outline.window_days)),
    ];
    let guard: Arc<dyn ScopeGuard> = Arc::new(scope.clone());
    tasks.push(spawn_scheduler(
        pool.clone(),
        guard,
        retention,
        RetentionSettings {
            trend_aggregate_hours: cfg.file.trends.aggregate_retention_hours,
            ..RetentionSettings::from(&cfg.file.retention)
        },
        cfg.file.retention.run_at_utc,
    ));
    tasks.push(
        StorageSampler {
            pool: pool.clone(),
            redis: redis.clone(),
            stream_key: fh.stream_key.clone(),
            budget_bytes: cfg.file.storage.budget_bytes,
            subscribed_max_per_member: cfg.file.lists.subscribed_max_per_member,
            subscribed_max_items: cfg.file.lists.subscribed_max_items,
            trial: Some(public.clone()),
        }
        .spawn(),
    );

    // Per-host PDS budgets (§6.11.3): probe, read-fetch and backfill buckets.
    let budgets = HostBudgets::new(BudgetRates::from_app(&cfg));

    // The private display refill (private posting §3.1, S2): once, at the
    // first start after migration 0023, a `private` job for each DID whose
    // rows predate it. A failure records nothing, so the next start retries.
    match private.enqueue_display_refill(&pool, PRIVATE_DISPLAY_REFILL).await {
        Ok(Some(queued)) => tracing::info!(event = "private_display_refill_queued", queued, "private jobs queued to fill display fields"),
        Ok(None) => {}
        Err(error) => tracing::warn!(event = "private_display_refill_failed", %error, "queuing the private display refill failed; retried at the next start"),
    }
    // The fronters refill (plural-pronouns design §1.1): once, at the first
    // start after migration 0047, which marked every private post row not
    // filled, so each DID's private records are listed again.
    match private.enqueue_display_refill(&pool, PRIVATE_FRONTERS_REFILL).await {
        Ok(Some(queued)) => tracing::info!(event = "private_fronters_refill_queued", queued, "private jobs queued to fill post fronters"),
        Ok(None) => {}
        Err(error) => tracing::warn!(event = "private_fronters_refill_failed", %error, "queuing the private fronters refill failed; retried at the next start"),
    }
    // The `following` rollout (following-audience design §3.6): at each
    // start, an `authz` job for every owner of a `following` audience whose
    // follows are not verified. Until it settles, those audiences are read
    // by their owners alone.
    match private.enqueue_following_verification(&pool).await {
        Ok(queued) => tracing::info!(event = "following_verification_queued", queued, "authz jobs queued to verify following owners' follows"),
        Err(error) => tracing::warn!(event = "following_verification_failed", %error, "queuing following owners' verification failed; retried at the next start"),
    }

    // Backfill, count refresher, weekly rebuild.
    let source: Arc<dyn BackfillSource> = Arc::new(NetSource::new(
        pool.clone(),
        resolver.clone(),
        constellation.clone(),
        budgets.clone(),
    ));
    // Rule 4 (§4.3): the applier's loop, and the backfill workers serving
    // the `list_sync` lanes.
    let lists = &cfg.file.lists;
    tasks.push(tokio::spawn(applier.clone().run()));
    // The budget may have changed since the references were admitted.
    tasks.push(tokio::spawn({
        let (pool, applier) = (pool.clone(), applier.clone());
        async move {
            match subscriptions::references::recompute_all(&pool, list_budget).await {
                Ok(true) => applier.signal(),
                Ok(false) => {}
                Err(error) => tracing::warn!(event = "list_references_recompute_failed", %error, "recomputing list references at startup failed"),
            }
        }
    }));
    let list_sync = ListSync::new(
        pool.clone(),
        scope.clone(),
        Arc::new(PdsOwners::new(pool.clone(), resolver.clone(), budgets.clone())),
        &applier,
        subscriptions::run::Settings {
            max_items: lists.subscribed_max_items,
            tombstones_max_per_owner: lists.subscription_tombstones_max_per_owner,
            min_interval_secs: lists.sync_min_interval_secs,
            bounds: Bounds {
                max_records: lists.subscribed_max_owner_listitems,
                max_pages: lists.sync_max_pages,
                probe_call: Duration::from_secs(u64::from(lists.sync_probe_call_secs)),
                min_records_per_call_sec: lists.sync_min_records_per_call_sec,
                max_call: Duration::from_secs(u64::from(lists.sync_max_call_secs)),
                max_wall: Duration::from_secs(u64::from(lists.sync_max_wall_secs)),
            },
        },
        Lanes {
            fast: lists.sync_max_concurrent,
            slow: lists.sync_slow_max_concurrent,
            stuck_secs: lists.sync_stuck_secs,
            max_wall_secs: lists.sync_max_wall_secs,
        },
    );
    let backfill = Backfill::new(writer.clone(), Arc::clone(&source), cfg.file.backfill.clone(), fh.deterministic_attempts)
        .with_farsight(farsight.clone())
        .with_list_sync(Some(list_sync))
        .with_refract_workers(cfg.file.refract.backfill_concurrency);
    tasks.extend(
        backfill
            .spawn()
            .await
            .map_err(|e| StartupError::new(1, format!("starting backfill: {e}")))?,
    );
    // Public root gate fetches (public-root-gates design §4.2), migration
    // 0042's seed first.
    tasks.push(
        crate::private_tier::root_gates::RootGateFetches::new(pool.clone(), writer.clone(), Arc::clone(&source), fh.deterministic_attempts)
            .spawn(),
    );
    // Kryphocron post values to fetch again from their authors' PDSes.
    tasks.push(crate::private_tier::value::ValueRepairs::new(pool.clone(), scope.clone(), Arc::clone(&source)).spawn());
    // Umbrae, once it runs: hidden posts' takedown restores sync their spaces.
    let umbrae_cell: Arc<std::sync::OnceLock<Arc<crate::private_tier::umbrae::Umbrae>>> = Arc::default();
    // The moderation services' takedowns: their removals and restores.
    tasks.extend(
        crate::moderation::takedown_worker::TakedownWorker::new(
            pool.clone(),
            writer.clone(),
            purger.clone(),
            Arc::clone(&source),
            &takedown_reconciler,
            Arc::new(crate::private_tier::umbrae::takedown::Takedowns::new(pool.clone(), Arc::clone(&umbrae_cell))),
            crate::moderation::takedown_worker::Settings {
                waits: crate::moderation::restore::Waits {
                    takedown: chrono::TimeDelta::hours(i64::from(cfg.file.moderation.restore_wait_hours)),
                    not_found: chrono::TimeDelta::hours(i64::from(cfg.file.moderation.restore_notfound_hours)),
                },
                attempts: fh.deterministic_attempts,
                sync_min_interval_secs: lists.sync_min_interval_secs,
            },
        )
        .with_dead_letters(redis.clone(), &fh.dead_letter_stream)
        .spawn(),
    );
    // A record read from its author's PDS, for the moderation services'
    // service records and the label requests' record versions.
    let pds_records: Arc<dyn crate::moderation::records::RecordReader> =
        Arc::new(crate::moderation::records::PdsRecords::new(resolver.clone(), Arc::clone(&source)));
    // The moderation services' profiles and label definitions.
    if let Some(docs) = &moderation_docs {
        let poller = crate::moderation::profiles::Poller::new(
            pool.clone(),
            moderation_profiles.clone(),
            Arc::clone(docs),
            Arc::new(nets.internal().client().clone()) as Arc<dyn crate::moderation::cairn::Calls>,
            glue.service_key.clone(),
            Arc::clone(&pds_records),
        );
        tasks.push(tokio::spawn(poller.run(profile_rx)));
    }
    // The label service, when one is set: the executor sends to it, and
    // its check runs at the start and hourly.
    let label_service = match (&label_service_did, &moderation_docs) {
        (Some(did), Some(docs)) => {
            let service = Arc::new(crate::moderation::label_service::LabelService {
                did: did.clone(),
                key: glue.service_key.clone(),
                docs: Arc::clone(docs),
                calls: Arc::new(nets.internal().client().clone()),
                records: Arc::clone(&pds_records),
                kryphocron: cfg.file.moderation.kryphocron_services.clone(),
                profiles: Some(moderation_profiles.clone()),
            });
            tasks.push(tokio::spawn(crate::moderation::label_service::run_checks(Arc::clone(&service), pool.clone(), check_rx)));
            if let Some(v) = &verification {
                tasks.push(tokio::spawn(crate::verification::cairn::Poller::new(v.clone(), Arc::clone(&service)).run(verifier_rx)));
            }
            let reader = crate::aster::holders::Reader::new(pool.clone(), aster_holders.clone(), Arc::clone(&service));
            tasks.push(tokio::spawn(reader.run(holders_rx)));
            Some(service)
        }
        _ => None,
    };
    // Umbrae's labeler service: the label service itself, or its own.
    let umbrae_labeler_source = match (&umbrae_labeler_did, &moderation_docs) {
        (Some(did), _) if label_service.as_ref().is_some_and(|s| s.did == *did) => label_service.clone(),
        (Some(did), Some(docs)) => Some(Arc::new(crate::moderation::label_service::LabelService {
            did: did.clone(),
            key: glue.service_key.clone(),
            docs: Arc::clone(docs),
            calls: Arc::new(nets.internal().client().clone()),
            records: Arc::clone(&pds_records),
            kryphocron: cfg.file.moderation.kryphocron_services.clone(),
            profiles: Some(moderation_profiles.clone()),
        })),
        _ => None,
    };
    tasks.push(CountRefresher::new(pool.clone(), redis.clone(), constellation.clone(), &cfg.file.counts).spawn());
    let rebuild = Rebuild::new(pool.clone(), scope.clone(), Arc::clone(&private), cfg.file.scope.rebuild_grace_days)
        .with_sync_min_interval_secs(lists.sync_min_interval_secs)
        .with_max_purges(cfg.file.scope.sweep_max_purges)
        .with_retention_at(cfg.file.retention.run_at_utc)
        .with_full_weekly_repair(cfg.file.full.weekly_count_repair);
    if cfg.file.scope.rebuild_grace_days > 1 {
        tracing::warn!(
            event = "scope_grace_slows_unfollow",
            grace_days = cfg.file.scope.rebuild_grace_days,
            "scope.rebuild_grace_days above 1: an unfollow takes up to grace + 1 days to apply (scope-recency design §5)"
        );
    }
    tasks.push(rebuild.clone().spawn_daily());
    tasks.push(rebuild.clone().spawn_weekly());

    // Repo-head prober (§6.11.3); the private pipeline shares it. Under the
    // B-5 bench's feature its source is the bench file, read at startup,
    // and no background pass runs (private-threads design §4).
    #[cfg(feature = "bench-heads")]
    let head_source: Arc<dyn crate::sync::HeadSource> = Arc::new(bench_heads);
    #[cfg(not(feature = "bench-heads"))]
    let head_source: Arc<dyn crate::sync::HeadSource> = Arc::new(crate::sync::NetHeadSource::new(&nets));
    let prober = HeadProber::new(
        pool.clone(),
        scope.clone(),
        Arc::clone(&private),
        head_source,
        budgets.clone(),
        cfg.file.sync.clone(),
    )
    // Degraded-mode design §2.4: the degraded probe's test.
    .with_degraded(watermarks.clone(), Duration::from_secs(cfg.file.kryphocron.oracle_freshness_bound_secs));
    if crate::sync::SPAWNS_PROBER {
        tasks.push(prober.clone().spawn());
    }

    // Constellation routing (§8): the table, the `route` cache over the
    // identity resolver, one client per outbound network, the cascade, and
    // the upstream source behind hydration's seam.
    let table = Arc::new(RoutingTable::from_config(&cfg.file.constellation));
    // Request-path identity work: one token of the requester's identity
    // share per DID or handle, and PLC's request bucket per PLC fetch.
    // `resolveHandle` asks DNS for the handle's TXT record itself, to tell
    // "no such handle" from a lookup that failed (design-v3 §5.11). Every
    // lookup goes through the transport of the request's mode.
    let mut lookup = RequestLookup::new(resolver.with_intent(Intent::Public), identity_share, plc_bucket).with_handle_lookup(
        crate::constellation::routing::HandleCacheSettings {
            capacity: cfg.file.identity.resolve_handle_cache_max,
            ttl: Duration::from_secs(cfg.file.identity.resolve_handle_ttl_secs),
            negative_ttl: Duration::from_secs(cfg.file.identity.resolve_handle_negative_ttl_secs),
        },
    );
    // Lodestar first on public request paths only, with its own bucket
    // (lodestar-reads design §2.2, §2.11). No other user of `resolver`
    // gets it.
    if let Some(lodestar) = &lodestar {
        let bucket = shares.bucket(
            "lodestar",
            cfg.file.identity.lodestar_request_rate_per_sec.0,
            cfg.file.identity.lodestar_request_burst,
        );
        lookup = lookup.with_lodestar(Arc::clone(lodestar), bucket);
    }
    let did_router = DidRouter::new(Arc::clone(&table), Arc::new(lookup) as Arc<dyn DidLookup>);
    let cascade = Cascade::new(
        Arc::clone(&table),
        crate::appview_clients::from_config(&cfg.file.constellation, nets.public().client(), &glue.service_key),
        &shares,
    );
    // Refract (refract design): its checker, label reads and config task,
    // with the cascade's buckets for the community AppViews.
    let refract = crate::refract::Refract::new(
        pool.clone(),
        scope.clone(),
        live.clone(),
        cfg.file.refract.clone(),
        crate::refract::net::RefractNet::new(
            refract_client.clone(),
            crate::appview_clients::from_config(&cfg.file.constellation, &refract_client, &glue.service_key),
            Some(&cascade),
            &cfg.file.refract,
        ),
        &resolver,
    );
    tasks.extend(refract.spawn());

    // Admin executor (§3.3).
    tasks.push(
        AdminExecutor::new(Handlers {
            pool: pool.clone(),
            scope: scope.clone(),
            private: Arc::clone(&private),
            writer: writer.clone(),
            purger: purger.clone(),
            rebuild,
            redis: redis.clone(),
            source: Arc::clone(&source),
            dead_letter_stream: fh.dead_letter_stream.clone(),
            deterministic_attempts: fh.deterministic_attempts,
            farsight: farsight.clone(),
            sync_min_interval_secs: lists.sync_min_interval_secs,
            list_budget,
            public: public.clone(),
            operators: crate::admin_executor::OperatorDeps {
                identity: Some(Arc::new(resolver.with_intent(Intent::Internal))),
                setup_code_file: Some(setup_code_file.clone()),
            },
            settings: crate::admin_executor::SettingsDeps {
                config_path: Some(config_path.clone()),
                env: Some(cfg.env.clone()),
                live: Some(live.clone()),
                restart: restart.clone(),
                raised: Some(raised.clone()),
                umbrae_bans: Some(umbrae_bans.clone()),
            },
            refract: Some(refract.clone()),
            labels: crate::admin_executor::LabelDeps { service: label_service.clone() },
            host_bans: host_ban_deps.clone(),
        })
        .spawn(),
    );

    let read_cache = ReadCache::new(cfg.file.cache.read_time_bytes)
        .with_ttls(crate::hydration::cache::RtTtls {
            profile: Duration::from_secs(cfg.file.cache.profile_ttl_secs),
            negative: Duration::from_secs(cfg.file.cache.profile_negative_ttl_secs),
            farsight_pair: Duration::from_secs(cfg.file.farsight.cache_ttl_secs),
            other: crate::hydration::cache::TTL,
        })
        .with_private(crate::hydration::cache::PrivateCacheSettings {
            ttl: Duration::from_secs(cfg.file.cache.viewer_private_ttl_secs),
            max_entries: cfg.file.cache.viewer_private_max,
            per_viewer_max: usize::try_from(cfg.file.cache.viewer_private_per_viewer_max).unwrap_or(usize::MAX),
        })
        .with_takedowns(scope.takedown_mirror());
    // A takedown forgets what the cache holds of its subject.
    takedown_reconciler.copies().set_cache(read_cache.clone());
    let profile_queue =crate::hydration::ProfileQueue::new(cfg.file.cache.profile_refresh_max);
    // `viewer_private_cache_entries` and `host_budget_buckets`: sampled
    // once now, so both exist from the start, then every
    // `PROCESS_GAUGES_EVERY`.
    tasks.push(tokio::spawn(sample_process_gauges(read_cache.clone(), budgets.clone())));
    // Polls' ending and ended notifications, Umbrae or not.
    tasks.push(tokio::spawn(crate::private_tier::polls::run_notices(pool.clone())));
    let slingshot = SlingshotClient::new(nets.public().client().clone(), &microcosm.slingshot_url)
        .metered(shares.bucket("slingshot", microcosm.slingshot_rate_per_sec.0, microcosm.slingshot_burst))
        .cached();
    let upstream = RealUpstreamSource::new(
        did_router.clone(),
        cascade.clone(),
        slingshot.clone(),
        PdsLister::new(
            nets.clone(),
            HostBuckets::new(
                &shares,
                cfg.file.sync.public_fallback_rate_per_host.0,
                cfg.file.sync.max_public_fallback_hosts,
            ),
        ),
        read_cache.clone(),
    )
    .with_list_read_pages(cfg.file.lists.read_listing_pages)
    .with_scope(scope.clone());

    // HTTP.
    let hydrator = Hydrator::new(
        pool.clone(),
        scope.clone(),
        Some(ConstellationClient::new(nets.public().client().clone(), &cfg.file.microcosm.constellation_url)),
        Some(redis.clone()),
        Arc::new(upstream),
        read_cache.clone(),
        HydrationConfig {
            labeler_did: glue.service_key.did().to_string(),
            counts: cfg.file.counts.clone(),
            thread: cfg.file.thread.clone(),
            thread_mutes_max: cfg.file.thread_mutes.max_per_actor,
            activity_subscriptions_max: cfg.file.activity_subscriptions.max_per_actor,
            bookmarks_max: cfg.file.bookmarks.max_per_actor,
            bookmarks_emit_count: cfg.file.bookmarks.emit_count,
            bookmarks_count_floor: cfg.file.bookmarks.count_floor,
            video: cfg.file.video.clone(),
            drafts_max: cfg.file.drafts.max_per_actor,
            reindex_retry_secs: cfg.file.community.reindex_retry_secs,
            drafts_max_bytes: cfg.file.drafts.max_bytes,
            labels_query_max_patterns: cfg.file.labels.query_max_patterns,
            labelers_max_dids: cfg.file.labelers.get_services_max_dids,
            known_followers_scan_max_pages: cfg.file.known_followers.scan_max_pages,
            known_followers_profile_scan_pages: cfg.file.known_followers.profile_scan_pages,
            known_likers_scan_max_pages: cfg.file.known_likers.scan_max_pages,
            thread_v2_max_parents: cfg.file.thread_v2.max_parents,
            op_thread_max_walk: cfg.file.op_thread.max_walk,
            search: cfg.file.search.clone(),
            suggestions: cfg.file.suggestions.clone(),
            trends: cfg.file.trends.clone(),
            live: live.clone(),
            farsight: farsight.clone(),
            list_budget,
            list_applier: Some(applier.clone()),
            constellation_bucket: Some(shares.bucket(
                "constellation",
                microcosm.constellation_rate_per_sec.0,
                microcosm.constellation_burst,
            )),
            profile_queue: profile_queue.clone(),
        },
    );
    let hydrator = hydrator.with_label_service(cfg.file.moderation.label_service().map(str::to_string));
    if let Some(v) = &verification {
        hydrator.set_verification(v.state.clone());
    }
    // The background profile refresh (design-v4 §8.1): one task, fed only
    // by the tiers of public requests.
    tasks.push(crate::hydration::ProfileDrain::new(profile_queue, read_cache.clone(), did_router.clone(), cascade.clone()).spawn());
    // The pre-auth backstop (design-v3 §II-8.3): ready members' keys in
    // memory, and the limits on verifying against them.
    let backstop = Backstop {
        limits: VerifyLimits::from_config(&cfg.file.auth),
        keys: member_keys,
    };
    if let Err(error) = backstop.keys.reload(&pool).await {
        tracing::warn!(event = "member_keys_reload_failed", %error, "member keys not loaded at startup");
    }
    let verify_limits = backstop.limits.clone();
    tasks.push(
        backstop
            .keys
            .clone()
            // A member that left the ready set loses its in-process state:
            // its verification limits, its cached Farsight answers and its
            // viewer-private cache entries (design-v4 §8.1).
            .spawn(pool.clone(), resolver.clone(), move |did| {
                verify_limits.forget(did);
                read_cache.forget_viewer(did);
                if let Some(farsight) = &farsight {
                    farsight.forget(did);
                }
            }),
    );
    let limits = RateLimits::from_config(&cfg.file.rate_limits).with_backstop(backstop).with_raised(raised);
    tasks.push(limits.spawn_housekeeping());
    let push_on = cfg.file.private_push.url.is_some() && !private.features().is_empty();
    let app = AppState {
        hydrator,
        auth: Arc::new(glue.verifier.clone()),
        limits,
        enroller: Some(
            AutoEnroller::new(&cfg, pool.clone(), scope.clone(), Arc::clone(&private), resolver.with_intent(Intent::Public))
                .with_live(live.clone()),
        ),
        trusted_proxy: cfg.file.http.trusted_proxy,
        // `#umbrae_app` is listed while Umbrae runs with its hidden-post side
        // (umbrae-communities design §2).
        did_document: Arc::new(crate::private_tier::umbrae::communities::with_app_service(
            glue.service_key.did_document(),
            &cfg.env.public_hostname,
            cfg.file.umbrae.enabled && cfg.env.umbrae_state_key.is_some(),
        )),
        membership: crate::xrpc::handlers::membership::MembershipSettings::new(private.as_ref(), &cfg.file.private_read)
            .with_live(live.clone())
            .with_any_pds(cfg.file.private_any_pds.enabled)
            .with_push(push_on)
            .with_refusal_cache(cfg.file.community.enroll_refusal_cache_secs)
            .with_reindex_retry(cfg.file.community.reindex_retry_secs)
            .with_plural_read(cfg.file.plural.enabled)
            .with_umbrae(cfg.file.umbrae.enabled)
            .with_umbrae_bans(umbrae_bans.clone())
            .with_system_accounts_serving(system_accounts.serving_flag())
            .with_moderation_services(&cfg.file.moderation.services)
            .with_kryphocron_services(&cfg.file.moderation.kryphocron_services)
            .with_profiles(moderation_profiles.clone())
            .with_aster_holders(aster_holders.clone())
            .with_public_host(&cfg.env.public_hostname),
    };
    let private_state = PrivateState::new(
        app.clone(),
        glue.pipeline.clone(),
        prober,
        watermarks.clone(),
        Duration::from_secs(cfg.file.kryphocron.oracle_freshness_bound_secs),
        usize::try_from(cfg.file.sync.max_head_fetches_per_request).unwrap_or(16),
        &cfg.file.private_read,
        // Made for the run when the variable is missing or wrong.
        crate::cursor_key::CursorKey::new(cfg.env.private_cursor_key.expose()),
    )
    .with_search(&cfg.file.private_search)
    .with_plaintext_refused(cfg.file.private_any_pds.enabled)
    .with_activity_subscriptions_max(cfg.file.private_notify.activity_subscriptions_max);
    // Umbrae (umbrae-sync design): only when on; its hidden-post side with its state key.
    let (umbrae, umbrae_routes, umbrae_marker, umbrae_health) = match crate::private_tier::umbrae::start(&cfg, &pool, &resolver, app.clone(), label_service.clone(), umbrae_labeler_source, Some(umbrae_connect_rx), umbrae_bans.clone(), &mut tasks).await {
        Ok(crate::private_tier::umbrae::Started::Running(u, routes, marker)) => {
            let _ = umbrae_cell.set(Arc::clone(&u));
            let health = crate::private_tier::umbrae::health::UmbraeHealth::Running(Arc::clone(&u));
            (Some(u), routes, Some(marker), Some(health))
        }
        Ok(crate::private_tier::umbrae::Started::Not(why)) => (None, axum::Router::new(), None, Some(crate::private_tier::umbrae::health::UmbraeHealth::NotRunning(why))),
        Err(error) => {
            tracing::error!(event = "umbrae_start_failed", %error, "Umbrae could not start; Prism runs without it");
            (None, axum::Router::new(), None, None)
        }
    };
    let private_state = private_state.with_umbrae(umbrae.clone());
    // The subscribed-post fan-out (private-activity-subs design §5.2),
    // whenever the private tier is on.
    if !private.features().is_empty() {
        tasks.push(
            crate::private_tier::fanout::Fanout::new(&private_state, scope.clone(), cfg.file.private_notify.subscribed_post_retry_secs).spawn(),
        );
    }
    // Push wakes for new private notifications, while `[private_push]`
    // names a service and the private tier is on.
    if push_on
        && let Some(sender) = crate::private_tier::push::PushSender::new(
            pool.clone(),
            nets.public().client().clone(),
            glue.service_key.clone(),
            &cfg.file.private_push,
        )
    {
        crate::private_tier::push::enable();
        tasks.push(sender.spawn());
    }
    tracing::info!(event = "private_push", enabled = push_on, "push wakes for private notifications");
    log_floors(&cfg.file.private_read.floor_ms);
    tracing::info!(
        event = "private_any_pds",
        enabled = cfg.file.private_any_pds.enabled,
        "private posts from any PDS: plaintext private posts are refused while enabled"
    );
    // The post-migration task (design-v3 §12.2): every migration is applied
    // and ingest is running, so old rows can be filled and the large
    // indexes built while the app serves.
    tasks.push(schema_backfill.spawn());
    // Starter-pack joined counts (design-v3 §5.5).
    tasks.push(
        crate::aggregations::pack_counts::PackCounts::new(
            pool.clone(),
            Some(constellation.clone()),
            Duration::from_secs(cfg.file.starter_packs.counts_refresh_secs),
        )
        .with_scope(scope.clone())
        .spawn(),
    );
    // The one-time re-sync that fetches the new collections of DIDs known
    // before the upgrade (design-v3 §12.3).
    tasks.push(crate::firehose::v3_resync::spawn(pool.clone()));
    // The public page (public-page design §4.1): its status snapshot is
    // built once here, before anything serves, then every 15 s. It counts
    // the configured relays and names none.
    let page = &cfg.file.public_page;
    let public_feed: crate::public_page::status::FeedHandle = Arc::default();
    let live_feed;
    // The admin UI's "Public page" switch, read on every request: the
    // routes are always merged and answer only while it is on.
    let page_switch: crate::public_page::Switch = {
        let l = live.clone();
        Arc::new(move || l.load().public_page_enabled)
    };
    let public_routes = {
        // The live feed's reader (§6.2), whenever the page is on, on a third
        // connection of its own: its polls never queue behind the
        // consumer's blocking read or the request handlers' commands.
        let reader_redis = redis_manager(&cfg.env.redis_url).await?;
        let (feed, feed_tasks) = crate::public_page::live::PublicFeed::start(
            reader_redis,
            &fh.stream_key,
            crate::public_page::decode::Labels::new(&crate::public_page::relay_hosts(&fh.relay_labels)),
            Arc::clone(&public_feed),
            crate::public_page::reader::ReaderSettings::default(),
            crate::public_page::live::FeedSettings::default(),
            Arc::default(),
        );
        tasks.extend(feed_tasks);
        live_feed = Some(feed);
        let status = crate::public_page::status::Status::start(crate::public_page::status::StatusInputs {
            pool: pool.clone(),
            redis: Some(redis.clone()),
            audit: AuditLatch::from_flag(glue.audit_latched()),
            relays: crate::public_page::status::relay_list(&fh.relay_labels),
            feed: Arc::clone(&public_feed),
        })
        .await;
        tasks.push(status.spawn());
        let page_state = crate::public_page::PageState {
            snapshot: status.cell(),
            fixed: Arc::new(crate::public_page::Fixed::from_config(page, &cfg.env.public_hostname)),
            limits: app.limits.clone(),
            trusted_proxy: app.trusted_proxy,
            name: Some({
                let l = live.clone();
                Arc::new(move || l.load().public_page_name.clone())
            }),
        };
        let live = match (&live_feed, page.live_feed) {
            (Some(feed), true) => Some(crate::public_page::viewers::LiveState {
                feed: feed.clone(),
                viewers: Arc::new(crate::public_page::viewers::Viewers::new(crate::public_page::viewers::ViewerSettings::with_max(
                    usize::try_from(page.live_max_viewers).unwrap_or(usize::MAX),
                ))),
                page: page_state.clone(),
                hostname: cfg.env.public_hostname.clone(),
            }),
            _ => None,
        };
        Some((page_state, live))
    };
    // What the admin UI's Health reads (admin-ui design §9).
    let admin_health = crate::admin::health::HealthInputs {
        metrics: Some(Arc::new(metrics_handle) as Arc<dyn crate::admin::health::MetricsText>),
        ring: Arc::default(),
        redis: Some(redis.clone()),
        consumer: Some(Arc::clone(&status)),
        audit: Some(AuditLatch::from_flag(glue.audit_latched())),
        schema: Some(schema_status.clone()),
        farsight: health_farsight,
        moderation: Some(moderation_statuses),
        public: Some(public.clone()),
        counts: Some(Arc::clone(&counts_status)),
        profiles: Some(moderation_profiles.clone()),
        aster_holders: Some(aster_holders.clone()),
        umbrae: umbrae_health,
        verification: verification.clone(),
    };
    // Pronouns and plural systems (plural-pronouns design §2.4, §2.8): the
    // listings run through the internal transport, with the background loop
    // while the methods are on.
    // Verification badges: the trusted set's records listed and dropped.
    if let Some(v) = &verification {
        let lister = Arc::new(crate::verification::NetLister { net: nets.internal().client().clone(), lookup: Arc::new(resolver.clone()) });
        tasks.push(tokio::spawn(v.state.clone().run(lister)));
        // Badge images (badge design v1 §3): one-line icons fetched once,
        // unused images deleted on a save.
        let fetch = Arc::new(crate::verification::images::NetIconFetch(nets.public().client().clone()));
        tasks.push(tokio::spawn(crate::verification::images::run(v.state.clone(), fetch, cfg.env.public_hostname.clone())));
    }
    let plural_filler = crate::plural::fill::Filler::new(
        pool.clone(),
        nets.internal().client().clone(),
        Arc::new(resolver.clone()),
        scope.clone(),
        &cfg.file.plural,
    );
    if cfg.file.plural.enabled {
        tasks.push(plural_filler.clone().spawn());
    }
    let plural_state = crate::plural::handlers::PluralState {
        app: app.clone(),
        filler: plural_filler,
        fresh: crate::plural::handlers::Freshness::Watermarks(
            watermarks.clone(),
            Duration::from_secs(u64::from(cfg.file.plural.max_stream_lag_secs)),
        ),
    };
    let state = HealthState {
        pool: pool.clone(),
        redis,
        watermarks,
        status,
        audit: AuditLatch::from_flag(glue.audit_latched()),
        auth: app.auth.clone(),
        limits: app.limits.clone(),
        trusted_proxy: app.trusted_proxy,
        schema: schema_status,
        public,
        probe_timeout: PROBE_TIMEOUT,
    };
    let listener = TcpListener::bind(cfg.file.http.bind)
        .await
        .map_err(|e| StartupError::new(1, format!("binding {}: {e}", cfg.file.http.bind)))?;
    // The pending delay never runs before `serve` is up (refract §4.6).
    tasks.push(refract.spawn_delay());
    tracing::info!(event = "serve_started", bind = %cfg.file.http.bind, tasks = tasks.len(), "serving");
    let ladder = Ladder::new(app.hydrator.clone(), did_router.clone(), cascade, slingshot);
    let thread_lens = ThreadLensState {
        app: app.clone(),
        ladder,
        cfg: cfg.file.threadlens.clone(),
        live: live.clone(),
        // Without a configured key, cursors do not outlive the process.
        cursor_key: cfg
            .env
            .threadlens_cursor_key
            .as_ref()
            .map_or_else(crate::cursor_key::CursorKey::generated, |key| crate::cursor_key::CursorKey::new(key.expose())),
        outline: outline_reader,
    };
    let aster = crate::aster::AsterState {
        app: app.clone(),
        ladder: thread_lens.ladder.clone(),
        thread: thread_lens.cfg.clone(),
        cursor_key: thread_lens.cursor_key.clone(),
        private: Some(private_state.clone()),
    };
    let index = crate::xrpc::handlers::index::IndexState {
        app: app.clone(),
        source,
        writer: writer.clone(),
        attempts: fh.deterministic_attempts,
        catch_up: crate::firehose::index_request::CatchUp::new(crate::firehose::index_request::CatchUpConfig::from_app(&cfg)),
    };
    let resolve_did = ResolveDidState {
        app: app.clone(),
        router: did_router,
    };
    // The routes of every `[services.*]` block in `proxy` state (§6.7.3).
    let proxied = crate::services::proxy::router(&app, &cfg.file, &shares, &cfg.env.public_hostname)
        .map_err(|e| StartupError::new(1, format!("service proxy client: {e}")))?;
    // The web admin UI (admin-ui design §3), unless `admin.web_ui` is off:
    // its OAuth fetches through the public transport, its identity work
    // through the internal one (§5.10).
    // Endpoint usage (admin-ui design §10.3): counted whether or not the UI
    // is on, since `xrpc_requests_total` is exported either way.
    let usage = crate::usage::Usage::default();
    let admin_routes = if let Some(hub) = &live_hub {
        let settings = crate::admin::settings::SettingsContext::new(
            cfg.file.clone(),
            file_only,
            file_table,
            live.clone(),
            crate::admin::settings::EnvFacts::from_env(&cfg.env),
            lodestar.clone(),
        );
        // Look up's check asks Farsight for blocks with Prism's own key.
        let farsight_blocks = admin_health
            .farsight
            .as_ref()
            .map(|f| Arc::new(f.client().clone()) as Arc<dyn crate::admin::pages::lookup_bluesky::Blocks>);
        let admin = crate::admin::AdminState::new(
            pool.clone(),
            scope.clone(),
            Arc::new(resolver.with_intent(Intent::Internal)),
            Arc::new(crate::admin::oauth::NetFetch(nets.public().client().clone())),
            crate::admin::AdminSettings::from_config(&cfg, settings),
            hub.clone(),
        )
        .with_health(admin_health)
        .with_usage(usage.clone())
        .with_bluesky(Arc::new(crate::admin::pages::lookup_bluesky::BlueskyCheck::new(
            &cfg.file.lookup.bluesky_appview,
            nets.public().client().clone(),
            nets.internal().client().clone(),
            farsight_blocks,
            cfg.file.lookup.bluesky_rate_per_sec.0,
        )))
        .with_live_labels(crate::admin::pages::lookup_labels::LiveLabels::new(
            nets.internal().client().clone(),
            crate::refract::labels::Labelers::new(resolver.with_intent(Intent::Internal)),
        ));
        tasks.push(admin.spawn_housekeeping());
        tasks.push(admin.spawn_snapshots());
        tasks.push(hub.spawn_sampler());
        crate::admin::router(admin)
    } else {
        axum::Router::new()
    };
    // §6.3's order: merge every route, then the fallbacks, the rate limit
    // and CORS outermost. Nothing is merged after `finalize`.
    // Polls read kryphocron and Umbrae posts through the private tier.
    let polls_private = private_state.clone();
    let merged = crate::xrpc::router(app.clone())
        .merge(admin_routes)
        .merge(public_routes.map_or_else(axum::Router::new, |(p, live)| {
            crate::public_page::gated(crate::public_page::router(p, live), page_switch)
        }))
        .merge(crate::public_page::favicon_router())
        // An invite code's share page, while invites are on, whatever the
        // public page's own switch says.
        .merge(crate::public_page::invite::router(
            crate::public_page::invite::InviteState {
                limits: app.limits.clone(),
                trusted_proxy: app.trusted_proxy,
                host: cfg.env.public_hostname.clone(),
                clients: Arc::new(cfg.file.public_page.clients.iter().map(|c| (c.name.trim().to_string(), c.url.clone())).collect()),
            },
            {
                let l = live.clone();
                Arc::new(move || l.load().invites.enabled)
            },
        ))
        .merge(crate::honest_501::router(&app, &cfg.file))
        .merge(proxied)
        .merge(crate::private_tier::handlers::router(private_state))
        .merge(umbrae_routes)
        .merge(crate::constellation::resolve_did::router(resolve_did))
        .merge(crate::threadlens::router(thread_lens))
        .merge(crate::aster::router(aster))
        .merge(crate::refract::handlers::router(crate::refract::handlers::RefractState {
            app: app.clone(),
            refract: refract.clone(),
            discovery: Arc::default(),
            round_timeout: Duration::from_millis(u64::from(cfg.file.threadlens.verdict_round_timeout_ms)),
        }))
        .merge(crate::xrpc::router::index_router(index))
        .merge(crate::plural::handlers::router(plural_state))
        .merge(crate::system_accounts::handlers::router(crate::system_accounts::handlers::SystemAccountsState {
            app: app.clone(),
            state: system_accounts,
        }))
        // `blocks.check` (blocks-check plan): Farsight's answers through the
        // hydrator's engine, list views from their owners' PDSes.
        .merge(crate::xrpc::handlers::blocks::router(crate::xrpc::handlers::blocks::BlocksState {
            app: app.clone(),
            lists: crate::xrpc::handlers::blocks::ListViews::new(Arc::new(crate::xrpc::handlers::blocks::PdsLists::new(&resolver))),
        }))
        // Polls (`app.nearhorizon.poll.getPolls`): read from their authors'
        // PDSes, votes counted from only-me spaces.
        .merge(crate::private_tier::polls::router(crate::private_tier::polls::PollsState {
            app: app.clone(),
            source: Arc::new(crate::private_tier::polls::PdsPolls::new(&resolver)),
            private: Some(polls_private),
        }))
        // Members' late edits to public posts (`app.nearhorizon.edits.getEdits`).
        .merge(crate::edits::router(app.clone()))
        // A member's client settings (`app.nearhorizon.settings.*`).
        .merge(crate::xrpc::handlers::settings::router(app.clone()))
        // The verification badges (`app.nearhorizon.verification.getBadges`).
        .merge(crate::verification::router(app.clone()))
        // The badges' images (`/badges/<hash>.png`).
        .merge(crate::verification::images::router(app.clone()))
        // Horizon Amp's music modules (`app.nearhorizon.music.*`).
        .merge(crate::xrpc::handlers::music::router(app.clone()))
        // What a signed-out visitor may use (`app.nearhorizon.server.getPublicFeatures`).
        .merge(crate::xrpc::handlers::server::router(app.clone()))
        // Member invites (`app.nearhorizon.invite.*`).
        .merge(crate::xrpc::handlers::invite::router(app.clone()))
        .merge(health::router(state));
    // Umbrae's marker layer, inside the global limit: authenticated
    // answers uncacheable, a ready member's direct call marked.
    let merged = match umbrae_marker {
        Some(state) => merged.layer(axum::middleware::from_fn_with_state(*state, crate::private_tier::umbrae::routes::marker)),
        None => merged,
    };
    // Every router has registered its methods by now.
    usage.load_registry();
    let routes = crate::xrpc::router::finalize_with(
        merged,
        app,
        crate::xrpc::router::FinalConfig {
            not_ready_retry_secs: cfg.file.community.not_ready_retry_secs,
            public: crate::honest_501::PublicMessages::from_config(&cfg.file),
        },
        usage,
    );
    // Graceful shutdown waits for open connections, so the live streams
    // are ended first (admin-ui-live-feed design §3.5). A restart from the
    // UI resolves this same future (admin-ui design §8.5).
    let restarting = restart.clone();
    axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async move {
            tokio::select! {
                () = shutdown_signal() => {}
                () = restarting.wait() => {}
            }
            if let Some(hub) = live_hub {
                hub.close();
            }
            // The public streams close with a random `retry` and no `end`
            // (public-page design §6.5).
            if let Some(feed) = live_feed {
                feed.close();
            }
        })
        .await
        .map_err(|e| StartupError::new(1, format!("http server: {e}")))?;
    for t in tasks {
        t.abort();
    }
    // The lanes have stopped: what they logged is folded once more.
    crate::counts::final_round(&pool).await;
    if restart.requested() {
        tracing::warn!(event = "serve_stopped", exit_code = EXIT_RESTART, "shutdown complete; exiting for a restart");
        return Ok(Stopped::Restart);
    }
    tracing::info!(event = "serve_stopped", "shutdown complete");
    Ok(Stopped::Signal)
}

/// How `serve` ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// SIGTERM or Ctrl-C: exit 0.
    Signal,
    /// A restart from the admin UI: exit [`EXIT_RESTART`] for the
    /// supervisor to start it again.
    Restart,
}

/// The degraded fallback's startup check (degraded-mode design §2.5, §7):
/// a fallback read's oracles answer with the oldest head age, so a head
/// allowed to be older than `kryphocron.oracle_freshness_bound_secs` makes
/// kryphocron's bind refuse it. Returns whether it warned.
pub(crate) fn warn_head_fallback_bound(file: &crate::config::FileConfig) -> bool {
    let over = file.private_read.head_fallback && file.sync.head_max_age_secs > file.kryphocron.oracle_freshness_bound_secs;
    if over {
        tracing::warn!(
            event = "config_head_fallback_over_bound",
            head_max_age_secs = file.sync.head_max_age_secs,
            oracle_freshness_bound_secs = file.kryphocron.oracle_freshness_bound_secs,
            "sync.head_max_age_secs is above kryphocron.oracle_freshness_bound_secs: while degraded, private reads served by private_read.head_fallback can be refused at bind"
        );
    }
    over
}

/// Auto-enroll's effective value and host patterns, once at startup
/// (membership design §11): the default is off since S2, so an operator
/// who relied on the old default sees it here.
fn log_community_auto_enroll(f: &crate::config::FileConfig) {
    let c = &f.community;
    let patterns = if c.enroll_pds_patterns.is_empty() {
        f.constellation
            .networks
            .iter()
            .find(|n| n.name == crate::config::COMMUNITY_NETWORK)
            .map(|n| n.pds_patterns.clone())
            .unwrap_or_default()
    } else {
        c.enroll_pds_patterns.clone()
    };
    tracing::info!(
        event = "community_auto_enroll",
        auto_enroll = c.auto_enroll,
        patterns = %patterns.join(" "),
        never_ready_expiry_days = c.never_ready_expiry_days,
        "community.auto_enroll={} (off by default; only added members join when off)",
        c.auto_enroll
    );
}

/// The private-read floors, once at startup (timing-floors design §2): `info`
/// with each value, and `warn` naming the zero keys when only some are set,
/// since a post can be timed through any endpoint that reads it.
fn log_floors(floors: &crate::config::PrivateReadFloors) {
    use crate::config::FloorsSetting;
    let values = floors
        .entries()
        .iter()
        .map(|(key, ms)| format!("{key}={ms}"))
        .collect::<Vec<_>>()
        .join(" ");
    match floors.setting() {
        FloorsSetting::Off => tracing::info!(event = "private_read_floors", "private read floors: off"),
        FloorsSetting::On => tracing::info!(event = "private_read_floors", floors = %values, "private read floors: on"),
        FloorsSetting::Partial { zero } => {
            tracing::info!(event = "private_read_floors", floors = %values, "private read floors: partial");
            tracing::warn!(
                event = "private_read_floors_partial",
                zero = %zero.join(" "),
                "private read floors are set on only some endpoints; response time still shows what they hide through the others"
            );
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = term => {},
    }
}

/// `healthcheck`: `GET http://127.0.0.1:3030/xrpc/_health`; success iff 200
/// with `"ok": true` (§3.3). A plain client: `net` refuses loopback.
pub async fn healthcheck() -> bool {
    let Ok(client) = reqwest::Client::builder().timeout(Duration::from_secs(5)).build() else {
        return false;
    };
    let Ok(response) = client.get("http://127.0.0.1:3030/xrpc/_health").send().await else {
        return false;
    };
    if response.status() != reqwest::StatusCode::OK {
        return false;
    }
    response
        .json::<serde_json::Value>()
        .await
        .ok()
        .and_then(|v| v.get("ok").and_then(serde_json::Value::as_bool))
        .unwrap_or(false)
}
