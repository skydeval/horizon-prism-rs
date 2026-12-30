//! Configuration: `app.toml` plus the `APP_*` environment overlay
//! (design-v2 §3.2, §11.3).
//!
//! Loading order: read the TOML (unknown keys fail), read the environment
//! overlay, then run [`AppConfig::validate`]. A start loads through
//! [`AppConfig::load_for_start`], which sets aside what is not core.

mod env;
pub mod lenient;
pub mod live;
pub mod public_page;
mod sections;
mod validate;

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

pub use env::{
    DEFAULT_CONFIG_PATH, DEFAULT_DATA_DIR, DEFAULT_LOG_LEVEL, ENV_ALLOW_STARTUP_MIGRATE,
    ENV_CONFIG_PATH, ENV_CORRELATION_KEY_HEX, ENV_DATA_DIR, ENV_DATABASE_URL, ENV_FARSIGHT_TOKEN, ENV_LOG_LEVEL, ENV_THREADLENS_CURSOR_KEY_HEX,
    ENV_PRIVATE_CURSOR_KEY_HEX, ENV_PUBLIC_HOSTNAME, ENV_REDIS_URL, ENV_SERVICE_SIGNING_KEY_HEX, ENV_SUPERVISED, ENV_SYSTEM_ACCOUNTS_KEY_HEX, ENV_UMBRAE_STATE_KEY_HEX, ENV_UMBRAE_CLIENT_KEY_HEX, ENV_UMBRAE_CLIENT_KEY_PREVIOUS_HEX, ENV_UMBRAE_CLIENT_KEY_NEXT_HEX,
    EnvConfig, Secret32,
    SecretToken, SecretUrl, config_path, validate_hostname,
};
pub use sections::{
    ActivitySubscriptionsConfig, AdminConfig, AuthConfig, BookmarkCount, BookmarksConfig, BackfillConfig, COMMUNITY_NETWORK, CacheConfig, CascadeConfig,
    CommunityConfig, InvitesConfig, ConstellationConfig, CountsConfig, CountsSource, DbConfig, DraftsConfig, FeaturesConfig,
    Dedupe, PoolSize, AtLag, FarsightConfig, FileConfig, Float, FirehoseConfig, FullConfig, FullCrawlConfig, FullGroup, FullLabels, BLUESKY_MODERATION_LABELER, FullTrialConfig, SuspendedAccounts, AtBudget, BlocksSource, FullCounts, OnDemand, IdentitySource, FloorsSetting, Honest501Config, HttpConfig, IdentityConfig, IndexingConfig,
    KnownFollowersConfig, KnownLikersConfig, KryphocronConfig, LOCAL_APPVIEW, LOOKUP_LABELERS_MAX, LookupConfig, LabelersConfig, LabelsConfig, ListsConfig, MetricsConfig, MicrocosmConfig, NetSectionConfig, NetworkAuth, NetworkConfig, NotificationsConfig, OpThreadConfig, ThreadLensAccess, ThreadLensConfig, FarsightFallbackConfig, FarsightMemoryConfig,
    IndexRequestConfig, LabelSource, ModerationConfig, PluralConfig, PrivateAnyPdsConfig, RefractCommunity, RefractConfig, default_gone_labels, PrivateNotifyConfig, PrivatePushConfig, PrivateReadConfig, PrivateReadFloors, PrivateSearchConfig, PublicPageClient, PublicPageConfig, PublicScope, RateClassConfig, RateLimitsConfig,
    RetentionConfig, SchemaBackfillConfig, SearchConfig, SuggestionsConfig, LiveNow, UnspeccedConfig, SuggestedTopic, TrendsConfig, SchemaIndexConfig, ScopeConfig, ScopePolicy, ScopeWindows, ServiceConfig, ServiceState, StorageConfig,
    StarterPacksConfig, SyncConfig, ThreadConfig, ThreadMutesConfig, ThreadOutlineConfig, ThreadV2Config, UtcTimeOfDay, VideoConfig,
    VideoPlayback, background_burst, background_rate_per_sec, UmbraeConfig, VerificationConfig, BadgeConfig, BadgeDesign, BadgeFill, BadgeMark, BadgeMarkKind, BadgeOutline, BadgeShape, BadgeVariant, TrustedVerifier, VerifierKind, DEFAULT_MUSIC_ACCESS, MusicAccess, MusicConfig, HostBansConfig,
};
#[cfg(feature = "bench-heads")]
pub use sections::BenchConfig;
#[cfg(feature = "standin-hosts")]
pub use sections::{StandinConfig, StandinHost, StandinIntent};
pub use lenient::{CORE_KEYS, Loaded, SetAside};
pub use validate::{MAX_HEAD_AGE_SECS, OTHER_RELAY_LABEL, pds_pattern};

/// Configuration failures. Every variant aborts startup.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read config file {}: {source}", .path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// Includes unknown-key rejections from `deny_unknown_fields`. Boxed to
    /// keep the error small.
    #[error("invalid config file: {0}")]
    Parse(Box<toml::de::Error>),
    #[error("missing required environment variable {0}")]
    MissingEnv(&'static str),
    #[error("invalid environment variable {var}: {reason}")]
    InvalidEnv { var: &'static str, reason: String },
    #[error("config_error: {}", .0.join("; "))]
    Invalid(Vec<String>),
}

impl From<toml::de::Error> for ConfigError {
    fn from(e: toml::de::Error) -> Self {
        Self::Parse(Box::new(e))
    }
}

/// Keys that older configs may still hold, and what stands in their place.
const REMOVED_KEYS: [(&str, &str); 2] = [
    (
        "subscribed_max_total",
        "there is no total any more; each member has its own budget, lists.subscribed_max_per_member and lists.max_owners_per_member",
    ),
    ("subscribed_list_grace_days", "a list no member references is released at once"),
];

/// The complete runtime configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppConfig {
    /// Everything from `app.toml`.
    pub file: FileConfig,
    /// Everything from `APP_*` variables.
    pub env: EnvConfig,
}

impl FileConfig {
    /// Deserialize a TOML table (the file with the admin UI's saved
    /// settings layered over it). Unknown keys are errors, as in
    /// [`FileConfig::parse`].
    ///
    /// # Errors
    ///
    /// [`ConfigError::Parse`] on a wrong type or an unknown key.
    pub fn from_table(table: toml::Table) -> Result<Self, ConfigError> {
        toml::Value::Table(table).try_into().map_err(ConfigError::from)
    }

    /// Parse `app.toml` contents. Unknown keys are errors.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Parse`] on malformed TOML, a wrong type, or an unknown key.
    pub fn parse(toml_text: &str) -> Result<Self, ConfigError> {
        toml::from_str(toml_text).map_err(|e: toml::de::Error| {
            // Two keys of older configs were removed with the
            // subscribed-list admission model: say so, and what replaced
            // them, instead of only "unknown field".
            let message = e.to_string();
            match REMOVED_KEYS.iter().find(|(key, _)| message.contains(&format!("`{key}`"))) {
                Some((key, instead)) => ConfigError::Invalid(vec![format!(
                    "{key} was removed (proposed locked decision 36; design §4.3, §4.7): {instead}. Delete the key"
                )]),
                None => e.into(),
            }
        })
    }
}

impl AppConfig {
    /// Build from a parsed file config and an environment, then validate:
    /// the admin UI's saved settings are layered over `app.toml` as a TOML
    /// table, parsed, and checked here (admin-ui design §8.1).
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] listing every problem found.
    pub fn from_file(file: FileConfig, env: EnvConfig) -> Result<Self, ConfigError> {
        let cfg = Self { file, env };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Read `path`, apply the process environment overlay, and validate.
    ///
    /// # Errors
    ///
    /// Any [`ConfigError`].
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        Self::load_with(path, &|var| std::env::var(var).ok())
    }

    /// Like [`AppConfig::load`], with the file path taken from
    /// `APP_CONFIG_PATH` (default `/app/config/app.toml`).
    ///
    /// # Errors
    ///
    /// Any [`ConfigError`].
    pub fn load_from_env() -> Result<Self, ConfigError> {
        let lookup = |var: &str| std::env::var(var).ok();
        Self::load_with(&config_path(&lookup), &lookup)
    }

    /// Like [`AppConfig::load`], reading environment variables through `lookup`.
    ///
    /// # Errors
    ///
    /// Any [`ConfigError`].
    pub fn load_with(
        path: &Path,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_parts(&text, lookup)
    }

    /// Build from TOML text and an environment lookup, then validate.
    ///
    /// # Errors
    ///
    /// Any [`ConfigError`] except [`ConfigError::Io`].
    pub fn from_parts(
        toml_text: &str,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let cfg = Self {
            file: FileConfig::parse(toml_text)?,
            env: EnvConfig::from_lookup(lookup)?,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Load `APP_CONFIG_PATH` and the environment for a start: a setting
    /// that is not core is set aside instead of stopping it (see
    /// [`lenient`]).
    ///
    /// # Errors
    ///
    /// An unreadable file, TOML that is not TOML, or a core setting wrong.
    pub fn load_for_start() -> Result<Loaded, ConfigError> {
        let lookup = |var: &str| std::env::var(var).ok();
        let path = config_path(&lookup);
        let text = std::fs::read_to_string(&path).map_err(|source| ConfigError::Io { path: path.clone(), source })?;
        lenient::load(&text, &lookup)
    }

    /// Check every cross-field rule (design-v2 §5.3, §8.1, §8.5, §9.1 and the
    /// runtime guards in `validate.rs`).
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] listing every problem found.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let problems = self.problems();
        if problems.is_empty() {
            Ok(())
        } else {
            Err(ConfigError::Invalid(problems))
        }
    }

    /// Every problem [`AppConfig::validate`] reports.
    #[must_use]
    pub fn problems(&self) -> Vec<String> {
        let mut problems = validate::problems(&self.file, &self.env.public_hostname);
        crate::farsight::config_problems(&self.file.farsight, self.env.farsight_token.is_some(), &mut problems);
        // The fallback's keys are checked only when it is switched on;
        // off, `serve` logs what it would reject and starts.
        if self.file.farsight.fallback.enabled {
            problems.extend(crate::farsight::fallback_problems(&self.file.farsight, &self.file.constellation.networks));
        }
        if self.file.farsight.memory.enabled {
            problems.extend(crate::farsight::memory_problems(&self.file.farsight));
        }
        problems
    }

    /// The AppView's service DID, `did:web:<APP_PUBLIC_HOSTNAME>` (§6.8).
    #[must_use]
    pub fn service_did(&self) -> String {
        self.env.service_did()
    }
}
