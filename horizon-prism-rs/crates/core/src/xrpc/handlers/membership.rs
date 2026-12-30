//! `app.nearhorizon.actor.getMembership` (private posting §4.1, P-10): the
//! caller's membership, and the feature families this build serves: the
//! private ones (with `private.anyPds` while `private_any_pds.enabled`),
//! then Thread Lens's, read per call from the live
//! `threadlens.access` (Thread Lens amendment 1 §0A).
//!
//! - Query (GET), authentication required, no parameters.
//! - Rate class: the `private` per-DID bucket. There is no member gate:
//!   the answer is the gate's own state.
//! - It enrolls an eligible caller exactly as `getTimeline` does: the same
//!   checks and network calls, through the enroller's **public** intent
//!   (`aggregations::enroll`). It is in `KEPT_METHODS`, so it answers, and
//!   enrolls, in every public-indexing mode.
//! - Output `{status, features, permissions, validForSecs}`, built in
//!   `hydration`, with `Cache-Control: private, no-store` (fast-reads design
//!   §4.1): `validForSecs` is how long the client may act on the answer,
//!   from when it received it; reads are still authorized per request.
//!   `indexing` carries
//!   `Retry-After` (`private_read.membership_retry_after_secs`, a polling
//!   hint). The hourly enrolment cap is `429 RateLimitExceeded` with
//!   `Retry-After: 60`. Every other refusal is `notEligible`, which can be
//!   temporary: a cached refusal expires after
//!   `community.enroll_refusal_cache_secs`.
//! - `amp` is the one feature that depends on the caller: `music.access`
//!   and the Amp list, the music gate's own test (`music::amp_allows`).
//! - It reads no private table and renders no private view, so it has no
//!   floor: the answer concerns only the caller.

use std::net::SocketAddr;

use axum::Json;
use axum::extract::{ConnectInfo, State};
use axum::http::header::{CACHE_CONTROL as CACHE_CONTROL_HEADER, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::AppendHeaders;
use serde_json::{Value, json};

use crate::config::live::LiveSettings;
use crate::aggregations::enroll::{Enrollment, REFUSED_RATE};
use crate::config::{CommunityConfig, PrivateAnyPdsConfig, PrivateReadConfig, ThreadLensAccess};
use crate::hydration::PublicEmit;
use crate::hydration::hint::{MembershipStatus, membership};
use crate::private_contract::{DisabledPrivateTier, PrivateTier};
use crate::xrpc::AppState;
use crate::xrpc::auth::{authenticate, member_state, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_MEMBERSHIP: &str = "app.nearhorizon.actor.getMembership";
/// `Retry-After` on the hourly enrolment cap's 429 (§4.1).
pub const ENROLL_CAP_RETRY_AFTER_SECS: u64 = 60;

/// Thread Lens is served (Thread Lens amendment 1 §0A): its routes are
/// registered in every build and every public-indexing mode. It does not
/// depend on Farsight: without it every lens answer says `bridging: "off"`.
pub const FEATURE_THREAD_LENS: &str = "threadLens";
/// Thread Lens serves every signed-in account (`threadlens.access =
/// "signed_in"`), a non-member as a visitor.
pub const FEATURE_THREAD_LENS_SIGNED_IN: &str = "threadLens.signedIn";
/// Thread Lens post views are hydrated for the reader as far as this
/// AppView can (threadlens-hydration design §3.8): `servedAs` on both
/// outputs, viewer state per `servedAs`, counts, and `viewer.replyDisabled`
/// where its own rows decide it. Labels are this AppView's own.
pub const FEATURE_THREAD_LENS_HYDRATED: &str = "threadLens.hydrated";
/// Thread Lens honours the request's `atproto-accept-labelers`
/// (#887): post views
/// carry the labels the named labelers applied beside this AppView's own,
/// and the response names the applied ones in `atproto-content-labelers`.
pub const FEATURE_THREAD_LENS_LABELERS: &str = "threadLens.labelers";
/// Thread Lens's getThread takes a handle-form anchor in the post collection
/// and resolves it here; the answer's `anchor` is DID-form
/// (threadlens-handle-anchor design §4).
pub const FEATURE_THREAD_LENS_HANDLE_ANCHOR: &str = "threadLens.handleAnchor";
/// `refract` (refract design §7.1): the Refract endpoints are on.
pub const FEATURE_REFRACT: &str = "refract";
/// Umbrae's methods are served (`[umbrae] enabled`).
pub const FEATURE_UMBRAE_READ: &str = "umbrae.read";
/// Open Umbrae: any signed-in account whose PDS supports spaces may use
/// Umbrae here, member or not (`umbrae.open_access.enabled`, with
/// `[umbrae] enabled`). The same for every requester; listed by
/// `getPublicFeatures` too.
pub const FEATURE_UMBRAE_OPEN: &str = "umbrae.open";
/// Members may invite others with codes, and an account that is not a
/// member may join with one (`invites.enabled`). Listed by
/// `getPublicFeatures` too.
pub const FEATURE_INVITES: &str = "invites";
/// `app.nearhorizon.blocks.check` is served (blocks-check plan); listed
/// whenever the private tier is, last.
pub const FEATURE_BLOCKS_CHECK: &str = "blocks.check";
/// `app.nearhorizon.settings.get` and `put` are served: a member's client
/// settings, synced between its clients. Always listed, last.
pub const FEATURE_CLIENT_SETTINGS: &str = "client.settings";
/// Horizon Amp is available to this caller (`music.access` and the Amp
/// list): the one entry that depends on the caller, listed just before
/// [`FEATURE_MUSIC_SYNC`] and [`FEATURE_MUSIC_SHARE`].
pub const FEATURE_AMP: &str = "amp";
/// `app.nearhorizon.music.getLists` and `putLists` are served: the
/// `music.sync` module is on.
pub const FEATURE_MUSIC_SYNC: &str = "music.sync";
/// `app.nearhorizon.music.getSharedSongs` is served: the `music.share`
/// module is on.
pub const FEATURE_MUSIC_SHARE: &str = "music.share";
/// `refract.search`: `app.nearhorizon.refract.searchActors` and
/// `searchActorsTypeahead` are served; listed with [`FEATURE_REFRACT`].
pub const FEATURE_REFRACT_SEARCH: &str = "refract.search";
/// `refract.engagement`: `app.nearhorizon.refract.getEngagement` is
/// served; listed with [`FEATURE_REFRACT`].
pub const FEATURE_REFRACT_ENGAGEMENT: &str = "refract.engagement";
/// `refract.searchPosts`: `app.nearhorizon.refract.searchPosts` is
/// served; listed with [`FEATURE_REFRACT`].
pub const FEATURE_REFRACT_SEARCH_POSTS: &str = "refract.searchPosts";

/// Private posts from any PDS are fully served, and a plaintext one is
/// refused (private-encode design §7, S4): listed after the private tier's
/// own values while `private_any_pds.enabled`.
pub const FEATURE_ANY_PDS: &str = "private.anyPds";

/// New private notifications wake the recipient through the push service
/// `[private_push]` names, under its `push` preferences: listed after
/// [`FEATURE_ANY_PDS`] while configured.
pub const FEATURE_PUSH: &str = "private.push";

/// What `getMembership` answers with besides the caller's state.
#[derive(Debug, Clone)]
pub struct MembershipSettings {
    /// [`PrivateTier::features`]: none when the private tier is disabled.
    pub private_features: &'static [&'static str],
    /// `private_any_pds.enabled`: [`FEATURE_ANY_PDS`] is listed, with the
    /// private values.
    pub any_pds: bool,
    /// `[private_push]` names a service: [`FEATURE_PUSH`] is listed, with
    /// the private values.
    pub push: bool,
    /// `private_read.membership_retry_after_secs`.
    pub retry_after_secs: u64,
    /// `private_read.membership_valid_for_secs`: a `member` answer's
    /// `validForSecs`.
    pub valid_for_secs: u64,
    /// `community.enroll_refusal_cache_secs`: how long a refusal is
    /// remembered, so a `notEligible` answer holds at most that long.
    pub refusal_cache_secs: u64,
    /// The live settings, read on every call for `threadlens.access`.
    pub live: LiveSettings,
    /// `community.reindex_retry_secs` (degraded-mode design §3.5): the
    /// `Reindexing` answers' `retryAfter` and `reindexing`'s validity.
    pub reindex_retry_secs: u64,
    /// `plural.enabled` (plural-pronouns design §2.9): `plural.read` is
    /// listed.
    pub plural_read: bool,
    /// `[umbrae] enabled`: [`FEATURE_UMBRAE_READ`] is listed.
    pub umbrae: bool,
    /// The Umbrae bans: a banned requester's `permissions.umbrae` is false.
    pub umbrae_bans: crate::private_contract::bans::Bans,
    /// System accounts serve (system-accounts design §1 D-9, amendment 1):
    /// `account.systemAccounts` is listed, for every caller. Read on every
    /// call: it turns on when the catch-up is done.
    pub system_accounts: crate::system_accounts::Serving,
    /// `moderation.services`: the DIDs that may call the moderation methods
    /// (`xrpc::handlers::moderation`). Empty refuses every caller.
    pub moderation_services: std::sync::Arc<[String]>,
    /// `moderation.kryphocron_services`, after the start's set-asides, kept
    /// apart from `moderation_services`. Read only through
    /// `xrpc::auth::moderation_callers`, which admits it on
    /// `getRestoreStates` alone.
    pub kryphocron_services: std::sync::Arc<[String]>,
    /// The moderation services' kept profiles: a kryphocron service's
    /// labeler view and images.
    pub profiles: crate::moderation::profiles::Profiles,
    /// Who may use Cairn Mod Reveal: the label service's Reveal holders
    /// and the Umbrae labeler groups' lists.
    pub aster_holders: crate::aster::holders::RevealHolders,
    /// This Prism's public hostname, for invite codes' share links.
    pub public_host: String,
}

impl MembershipSettings {
    /// This Prism's public hostname.
    #[must_use]
    pub fn with_public_host(mut self, host: &str) -> Self {
        self.public_host = host.to_string();
        self
    }

    /// With the live values of the default configuration; `serve` passes
    /// its own handle through [`Self::with_live`].
    #[must_use]
    pub fn new(private: &dyn PrivateTier, cfg: &PrivateReadConfig) -> Self {
        Self {
            private_features: private.features(),
            any_pds: PrivateAnyPdsConfig::default().enabled,
            push: false,
            retry_after_secs: cfg.membership_retry_after_secs,
            valid_for_secs: cfg.membership_valid_for_secs,
            refusal_cache_secs: CommunityConfig::default().enroll_refusal_cache_secs,
            live: LiveSettings::default(),
            reindex_retry_secs: CommunityConfig::default().reindex_retry_secs,
            plural_read: crate::config::PluralConfig::default().enabled,
            umbrae: false,
            umbrae_bans: crate::private_contract::bans::Bans::default(),
            system_accounts: crate::system_accounts::Serving::fixed(false),
            moderation_services: std::sync::Arc::from(Vec::new()),
            kryphocron_services: std::sync::Arc::from(Vec::new()),
            profiles: crate::moderation::profiles::Profiles::default(),
            aster_holders: crate::aster::holders::RevealHolders::default(),
            public_host: String::new(),
        }
    }

    /// `moderation.services` from the config.
    #[must_use]
    pub fn with_moderation_services(mut self, services: &[String]) -> Self {
        self.moderation_services = std::sync::Arc::from(services.to_vec());
        self
    }

    /// `moderation.kryphocron_services` from the config.
    #[must_use]
    pub fn with_kryphocron_services(mut self, services: &[String]) -> Self {
        self.kryphocron_services = std::sync::Arc::from(services.to_vec());
        self
    }

    /// The moderation services' kept profiles.
    #[must_use]
    pub fn with_profiles(mut self, profiles: crate::moderation::profiles::Profiles) -> Self {
        self.profiles = profiles;
        self
    }

    /// Who may use Cairn Mod Reveal, shared with the holders' reader.
    #[must_use]
    pub fn with_aster_holders(mut self, holders: crate::aster::holders::RevealHolders) -> Self {
        self.aster_holders = holders;
        self
    }

    /// `plural.enabled` from the config.
    #[must_use]
    pub fn with_umbrae(mut self, enabled: bool) -> Self {
        self.umbrae = enabled;
        self
    }

    /// The Umbrae ban set `serve` shares with the gates.
    #[must_use]
    pub fn with_umbrae_bans(mut self, bans: crate::private_contract::bans::Bans) -> Self {
        self.umbrae_bans = bans;
        self
    }

    /// Whether open Umbrae is listed now: Umbrae on and the live switch.
    #[must_use]
    pub fn umbrae_open(&self) -> bool {
        self.umbrae && self.live.load().umbrae_open_access
    }

    /// `permissions.umbrae`: Umbrae serves the requester here now, a
    /// member (`member`: a `members` row, ready or not) or, while open
    /// Umbrae is on, anyone; never a banned requester.
    #[must_use]
    pub fn umbrae_for(&self, did: &str, member: bool) -> bool {
        self.umbrae && !self.umbrae_bans.contains(did) && (member || self.umbrae_open())
    }

    /// `permissions.invites`: the requester may make invite codes now. Read
    /// only for a member, with one query (inviting turned off for them, a
    /// takedown here); readiness from `enrollment`, the ban from the
    /// in-memory set. A non-member is `false` without a query.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn invites_for(&self, pool: &sqlx::PgPool, did: &str, enrollment: &Enrollment) -> Result<bool, sqlx::Error> {
        let Enrollment::Member { ready, reindexing } = *enrollment else {
            return Ok(false);
        };
        if !self.live.load().invites.enabled || !(ready || reindexing) || self.umbrae_bans.contains(did) {
            return Ok(false);
        }
        let (disabled, taken_down): (bool, bool) = sqlx::query_as(&format!(
            "SELECT EXISTS (SELECT 1 FROM member_invite_rights WHERE did = $1 AND disabled_at IS NOT NULL), \
                    EXISTS (SELECT 1 FROM takedowns WHERE subject = $1 AND {})",
            crate::invites::TAKEN_DOWN
        ))
        .bind(did)
        .fetch_one(pool)
        .await?;
        Ok(!disabled && !taken_down)
    }

    /// Whether the plural read is listed.
    #[must_use]
    pub fn with_plural_read(mut self, enabled: bool) -> Self {
        self.plural_read = enabled;
        self
    }

    /// Whether the system-accounts feature is on, fixed.
    #[must_use]
    pub fn with_system_accounts(mut self, enabled: bool) -> Self {
        self.system_accounts = crate::system_accounts::Serving::fixed(enabled);
        self
    }

    /// The system-accounts serving flag, read on every call.
    #[must_use]
    pub fn with_system_accounts_serving(mut self, serving: crate::system_accounts::Serving) -> Self {
        self.system_accounts = serving;
        self
    }

    /// `community.reindex_retry_secs` from the config.
    #[must_use]
    pub fn with_reindex_retry(mut self, secs: u64) -> Self {
        self.reindex_retry_secs = secs;
        self
    }

    /// `community.enroll_refusal_cache_secs` from the config.
    #[must_use]
    pub fn with_refusal_cache(mut self, secs: u64) -> Self {
        self.refusal_cache_secs = secs;
        self
    }

    /// How long the client may act on an answer of `status`, from when it
    /// received it (fast-reads design §4.1): `member` the configured
    /// validity; `indexing` the `Retry-After` hint, so the client polls as
    /// before; `notEligible` no longer than the refusal is remembered.
    #[must_use]
    pub fn valid_for(&self, status: MembershipStatus) -> u64 {
        match status {
            MembershipStatus::Member => self.valid_for_secs,
            MembershipStatus::Indexing => self.retry_after_secs,
            MembershipStatus::Reindexing => self.reindex_retry_secs,
            MembershipStatus::NotEligible => self.valid_for_secs.min(self.refusal_cache_secs),
        }
    }

    /// `permissions` for a caller of `status` (fast-reads design §4.1), from
    /// the same state `features` is read from:
    /// - `privateRead`: the private read methods serve the caller now (a
    ///   ready member, and the private tier serves);
    /// - `privateIndexed`: private posts the caller writes are indexed and,
    ///   once it is ready, served (a member, ready or not, and the private
    ///   tier serves). It does not say a post without encoded content is
    ///   served: while `private.anyPds` is listed (`private_any_pds.enabled`)
    ///   such a post is refused for every reader (S4), so the client
    ///   encodes;
    /// - `threadLens`: Thread Lens serves the caller (a ready member, or
    ///   anyone signed in while `threadLens.signedIn` is listed).
    #[must_use]
    pub fn permissions(&self, status: MembershipStatus, features: &[&str]) -> Permissions {
        let private = !self.private_features.is_empty();
        // A member being re-indexed keeps a member's permissions (§3.5).
        let member = matches!(status, MembershipStatus::Member | MembershipStatus::Reindexing);
        Permissions {
            private_read: private && member,
            private_indexed: private && matches!(status, MembershipStatus::Member | MembershipStatus::Reindexing | MembershipStatus::Indexing),
            thread_lens: features.contains(&FEATURE_THREAD_LENS) && (member || features.contains(&FEATURE_THREAD_LENS_SIGNED_IN)),
        }
    }

    #[must_use]
    pub fn with_live(mut self, live: LiveSettings) -> Self {
        self.live = live;
        self
    }

    /// `private_any_pds.enabled` from the config.
    #[must_use]
    pub fn with_any_pds(mut self, enabled: bool) -> Self {
        self.any_pds = enabled;
        self
    }

    /// Whether `[private_push]` names a push service.
    #[must_use]
    pub fn with_push(mut self, enabled: bool) -> Self {
        self.push = enabled;
        self
    }

    /// `features` as of this call: the private values (with
    /// [`FEATURE_ANY_PDS`] last while it is on), then Thread Lens's, from
    /// the live `threadlens.access`.
    #[must_use]
    pub fn features(&self) -> Vec<&'static str> {
        self.features_for(false)
    }

    /// [`Self::features`] for a caller, with [`FEATURE_AMP`] while `amp`.
    #[must_use]
    pub fn features_for(&self, amp: bool) -> Vec<&'static str> {
        let mut out = self.private_features.to_vec();
        if self.any_pds && !self.private_features.is_empty() {
            out.push(FEATURE_ANY_PDS);
        }
        if self.push && !self.private_features.is_empty() {
            out.push(FEATURE_PUSH);
        }
        out.push(FEATURE_THREAD_LENS);
        let live = self.live.load();
        if live.threadlens_access == ThreadLensAccess::SignedIn {
            out.push(FEATURE_THREAD_LENS_SIGNED_IN);
        }
        out.push(FEATURE_THREAD_LENS_HYDRATED);
        out.push(FEATURE_THREAD_LENS_LABELERS);
        out.push(FEATURE_THREAD_LENS_HANDLE_ANCHOR);
        // Refract (refract design §7.1): from runtime state, while on.
        if live.refract_enabled {
            out.push(FEATURE_REFRACT);
            out.push(FEATURE_REFRACT_SEARCH);
            out.push(FEATURE_REFRACT_ENGAGEMENT);
            out.push(FEATURE_REFRACT_SEARCH_POSTS);
        }
        // Pronouns and plural systems (plural-pronouns design §1.3, §2.9):
        // the fronters key kept on every post record this AppView builds,
        // always; the public read while `plural.enabled`.
        out.push(crate::plural::FEATURE_FRONTERS);
        if self.plural_read {
            out.push(crate::plural::FEATURE_READ);
        }
        // System accounts (system-accounts design §1 D-9): members and
        // non-members alike.
        if self.system_accounts.get() {
            out.push(crate::system_accounts::FEATURE);
        }
        // Umbrae: hidden posts and private labelers, while on.
        if self.umbrae {
            out.push(FEATURE_UMBRAE_READ);
        }
        if self.umbrae_open() {
            out.push(FEATURE_UMBRAE_OPEN);
        }
        // Member invites, while the switch is on.
        if live.invites.enabled {
            out.push(FEATURE_INVITES);
        }
        // Block state from Farsight (blocks-check plan): served with the
        // private tier, so listed with its values.
        if !self.private_features.is_empty() {
            out.push(FEATURE_BLOCKS_CHECK);
        }
        // A member's client settings (`app.nearhorizon.settings.*`):
        // always served, so always listed.
        out.push(FEATURE_CLIENT_SETTINGS);
        // Horizon Amp for this caller, then its music modules, each while
        // it is on, last.
        if amp {
            out.push(FEATURE_AMP);
        }
        if live.music_sync {
            out.push(FEATURE_MUSIC_SYNC);
        }
        if live.music_share {
            out.push(FEATURE_MUSIC_SHARE);
        }
        out
    }
}

/// A disabled private tier and the default config (tests).
impl Default for MembershipSettings {
    fn default() -> Self {
        Self::new(&DisabledPrivateTier, &PrivateReadConfig::default())
    }
}

/// `getMembership`'s `permissions` (fast-reads design §4.1, C-7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Permissions {
    pub private_read: bool,
    pub private_indexed: bool,
    pub thread_lens: bool,
}

/// `Cache-Control` on every answer (fast-reads design §4.1, C-5): it varies
/// by caller and the validity is in the body, so no cache keeps it.
pub const CACHE_CONTROL: &str = "private, no-store";

/// The handler's response: the view, with `Cache-Control`, and
/// `Retry-After` on `indexing`.
pub type MembershipResult = Result<(AppendHeaders<Vec<(HeaderName, HeaderValue)>>, Json<PublicEmit<Value>>), XrpcError>;

pub async fn get_membership(State(s): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> MembershipResult {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(&s, authorization, GET_MEMBERSHIP).await?;
    let ip = request_ip(&s, &headers, peer);
    s.limits.charge(GET_MEMBERSHIP, Family::Private, Some(&caller.did), ip)?;
    let enrollment = match &s.enroller {
        Some(e) => e.check(&caller.did).await?,
        None => member_state(&s, &caller.did).await?,
    };
    answer(&s, &caller.did, &enrollment).await
}

/// The answer for `did` in `enrollment`: the view `getMembership` and a
/// joining `redeem` both send.
///
/// # Errors
///
/// The hourly enrolment cap's 429; database errors.
pub async fn answer(s: &AppState, did: &str, enrollment: &Enrollment) -> MembershipResult {
    let status = match *enrollment {
        Enrollment::Member { ready: true, .. } => MembershipStatus::Member,
        Enrollment::Member { ready: false, reindexing: true } => MembershipStatus::Reindexing,
        Enrollment::Member { ready: false, .. } | Enrollment::Enrolled | Enrollment::Purging => MembershipStatus::Indexing,
        Enrollment::Refused(REFUSED_RATE) => {
            return Err(XrpcError::new(StatusCode::TOO_MANY_REQUESTS, "RateLimitExceeded", "Rate Limit Exceeded")
                .with_retry_after(ENROLL_CAP_RETRY_AFTER_SECS));
        }
        Enrollment::Refused(_) => MembershipStatus::NotEligible,
    };
    let mut headers = vec![(CACHE_CONTROL_HEADER, HeaderValue::from_static(CACHE_CONTROL))];
    if status == MembershipStatus::Indexing {
        headers.push((RETRY_AFTER, HeaderValue::from(s.membership.retry_after_secs)));
    }
    if status == MembershipStatus::Reindexing {
        metrics::counter!(crate::xrpc::errors::METRIC_REINDEXING, "site" => "membership").increment(1);
        headers.push((RETRY_AFTER, HeaderValue::from(s.membership.reindex_retry_secs)));
    }
    // Amp: the music gate's own test, a `members` row (ready or not) for
    // a member.
    let member = matches!(enrollment, Enrollment::Member { .. } | Enrollment::Enrolled);
    let amp = crate::xrpc::handlers::music::amp_allows(s.hydrator.pool(), s.membership.live.load().music_access, did, member).await?;
    let features = s.membership.features_for(amp);
    let permissions = s.membership.permissions(status, &features);
    let invites = s.membership.invites_for(s.hydrator.pool(), did, enrollment).await?;
    let answer = json!({
        "privateRead": permissions.private_read,
        "privateIndexed": permissions.private_indexed,
        "threadLens": permissions.thread_lens,
        "umbrae": s.membership.umbrae_for(did, member),
        "invites": invites,
    });
    let view = membership(
        status,
        &features,
        answer,
        s.membership.valid_for(status),
        (status == MembershipStatus::Member).then_some(&s.membership.kryphocron_services[..]),
    );
    Ok((AppendHeaders(headers), Json(view)))
}
