//! Honest-501 routes (design-v3 §6.1, §6.2, §6.6): every deferred endpoint
//! answers `501 NotImplemented` from a registered route, never from the
//! router fallback.
//!
//! The deferral set is compiled in. Operators can change a message and the
//! status link, never the set: that keeps each route's verb known and keeps
//! an operator key from overlapping a core handler.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::json;

use crate::config::{FileConfig, ServiceState};
use crate::indexing::PublicMode;
use crate::xrpc::AppState;
use crate::xrpc::auth::request_ip;
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Class;

/// `honest_501_total{nsid}`: demand for each deferral.
pub const METRIC: &str = "honest_501_total";
/// The placeholder for `honest_501.status_url` in a message.
pub const LINK: &str = "<link>";

pub const DEFAULT_MESSAGE: &str = "This endpoint is planned for a future release. See <link> for status.";
const PUSH: &str = "Push notifications are not available from this AppView yet. See <link> for status.";
const PREFERENCES: &str = "Preferences are stored by your PDS. Call this method on your PDS, not on this AppView.";
const REPORT: &str = "This AppView does not accept reports. Send com.atproto.moderation.createReport to your PDS with an atproto-proxy header naming a labeler service (for example `atproto-proxy: <labeler did>#atproto_labeler`).";
const VIDEO: &str = "Video upload and processing are served by a video service, not by this AppView.";
const AGE_ASSURANCE: &str = "Age assurance is not provided by this AppView.";

/// The lexicon verb of a route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    Get,
    Post,
}

impl Verb {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }

    /// Parse the `"GET"` / `"POST"` of a custom service's `methods` map.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "GET" => Some(Self::Get),
            "POST" => Some(Self::Post),
            _ => None,
        }
    }
}

/// What decides whether a deferral's 501 route is registered (§6.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    /// A `features.<name>` flag: registered while the flag is false.
    Feature(&'static str),
    /// A built-in `[services.<name>]` block: registered while it is
    /// `disabled`, or always for a pinned NSID.
    Service(&'static str),
    /// No flag and none planned (PDS, labeler and video-service surfaces).
    Unflagged,
}

/// One deferred endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deferral {
    pub nsid: &'static str,
    pub verb: Verb,
    pub owner: Owner,
    pub message: &'static str,
    /// Its 501 route is registered whatever its service's state (§6.7.2.2).
    pub pinned: bool,
}

const fn d(nsid: &'static str, verb: Verb, owner: Owner, message: &'static str) -> Deferral {
    Deferral {
        nsid,
        verb,
        owner,
        message,
        pinned: false,
    }
}

const FEEDS: Owner = Owner::Feature("feed_generators");
const EMBED: Owner = Owner::Feature("embed_external_view");
const PUSH_SERVICE: Owner = Owner::Service("push");
const AGE_SERVICE: Owner = Owner::Service("age_assurance");
const CONTACT_SERVICE: Owner = Owner::Service("contact");

/// The §6.2 table.
pub const DEFERRALS: &[Deferral] = &[
    // D-1, feed generators.
    d("app.bsky.feed.getFeed", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.getFeedGenerator", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.getFeedGenerators", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.getActorFeeds", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.getSuggestedFeeds", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.describeFeedGenerator", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.unspecced.getSuggestedFeeds", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.unspecced.getPopularFeedGenerators", Verb::Get, FEEDS, DEFAULT_MESSAGE),
    d("app.bsky.feed.sendInteractions", Verb::Post, FEEDS, DEFAULT_MESSAGE),
    // D-2, push: `[services.push]`.
    d("app.bsky.notification.registerPush", Verb::Post, PUSH_SERVICE, PUSH),
    d("app.bsky.notification.unregisterPush", Verb::Post, PUSH_SERVICE, PUSH),
    // D-4, preferences: a PDS surface.
    d("app.bsky.actor.getPreferences", Verb::Get, Owner::Unflagged, PREFERENCES),
    d("app.bsky.actor.putPreferences", Verb::Post, Owner::Unflagged, PREFERENCES),
    // D-5, reports: a labeler surface.
    d("com.atproto.moderation.createReport", Verb::Post, Owner::Unflagged, REPORT),
    // D-6, video: a video-service surface.
    d("app.bsky.video.getJobStatus", Verb::Get, Owner::Unflagged, VIDEO),
    d("app.bsky.video.getUploadLimits", Verb::Get, Owner::Unflagged, VIDEO),
    d("app.bsky.video.getUploadStatus", Verb::Get, Owner::Unflagged, VIDEO),
    d("app.bsky.video.uploadVideo", Verb::Post, Owner::Unflagged, VIDEO),
    d("app.bsky.video.startUpload", Verb::Post, Owner::Unflagged, VIDEO),
    d("app.bsky.video.uploadPart", Verb::Post, Owner::Unflagged, VIDEO),
    d("app.bsky.video.finishUpload", Verb::Post, Owner::Unflagged, VIDEO),
    d("app.bsky.video.abortUpload", Verb::Post, Owner::Unflagged, VIDEO),
    // D-7, external embed views.
    d("app.bsky.embed.getEmbedExternalView", Verb::Get, EMBED, DEFAULT_MESSAGE),
    // `[services.age_assurance]`.
    d("app.bsky.ageassurance.getState", Verb::Get, AGE_SERVICE, AGE_ASSURANCE),
    d("app.bsky.ageassurance.getConfig", Verb::Get, AGE_SERVICE, AGE_ASSURANCE),
    d("app.bsky.unspecced.getAgeAssuranceState", Verb::Get, AGE_SERVICE, AGE_ASSURANCE),
    d("app.bsky.ageassurance.begin", Verb::Post, AGE_SERVICE, AGE_ASSURANCE),
    d("app.bsky.unspecced.initAgeAssurance", Verb::Post, AGE_SERVICE, AGE_ASSURANCE),
    // `[services.contact]`.
    d("app.bsky.contact.getMatches", Verb::Get, CONTACT_SERVICE, DEFAULT_MESSAGE),
    d("app.bsky.contact.getSyncStatus", Verb::Get, CONTACT_SERVICE, DEFAULT_MESSAGE),
    d("app.bsky.contact.dismissMatch", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE),
    d("app.bsky.contact.importContacts", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE),
    d("app.bsky.contact.removeData", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE),
    // The contact service's inbound callback, not a client method: pinned.
    Deferral {
        pinned: true,
        ..d("app.bsky.contact.sendNotification", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE)
    },
    d("app.bsky.contact.startPhoneVerification", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE),
    d("app.bsky.contact.verifyPhone", Verb::Post, CONTACT_SERVICE, DEFAULT_MESSAGE),
];

/// The deferral for an NSID.
#[must_use]
pub fn find(nsid: &str) -> Option<&'static Deferral> {
    DEFERRALS.iter().find(|d| d.nsid == nsid)
}

/// §6.1's `<link>` rule: with a status URL the placeholder is replaced; with
/// none, every sentence containing it is dropped and the rest is unchanged.
#[must_use]
pub fn render(template: &str, status_url: &str) -> String {
    if !status_url.is_empty() {
        return template.replace(LINK, status_url);
    }
    let kept: String = template.split_inclusive(". ").filter(|s| !s.contains(LINK)).collect();
    kept.trim_end().to_string()
}

/// Whether a deferral's 501 route is registered under this config (§6.6).
#[must_use]
pub fn registered(d: &Deferral, cfg: &FileConfig) -> bool {
    match d.owner {
        Owner::Unflagged => true,
        Owner::Feature(feature) => !cfg.features.enabled(feature),
        Owner::Service(service) => {
            d.pinned
                || cfg
                    .services
                    .get(service)
                    .is_none_or(|s| s.state == ServiceState::Disabled)
        }
    }
}

/// The message a registered deferral answers with: the operator's override
/// if there is one, else the compiled default, with the link rule applied.
#[must_use]
pub fn message(d: &Deferral, cfg: &FileConfig) -> String {
    let template = cfg.honest_501.messages.get(d.nsid).map_or(d.message, String::as_str);
    render(template, &cfg.honest_501.status_url)
}

/// `public_off_501_total{nsid}`: public methods answered 501 because the
/// public-indexing mode is not On (public-indexing design §6, §10).
pub const PUBLIC_OFF_METRIC: &str = "public_off_501_total";
/// The message of a public method in the off modes (public-indexing design
/// §6; override `honest_501.public_off_message`).
pub const PUBLIC_OFF_MESSAGE: &str =
    "This AppView serves the private tier and Horizon features only. Use your public AppView for this method.";
/// The same in Filling (override `honest_501.public_filling_message`).
pub const PUBLIC_FILLING_MESSAGE: &str =
    "Public indexing is being turned on. This method is served when its backfill completes.";

/// A served method that answers 501 unless the public-indexing mode is On,
/// with the verb it is registered for (public-indexing design §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicMethod {
    pub nsid: &'static str,
    pub verb: Verb,
}

const fn public(nsid: &'static str, verb: Verb) -> PublicMethod {
    PublicMethod { nsid, verb }
}

/// The 56 methods of public-indexing design §6 that answer 501 unless the
/// mode is On. Every other served method is in [`KEPT_METHODS`].
pub const PUBLIC_METHODS: &[PublicMethod] = &[
    public("app.bsky.actor.getProfile", Verb::Get),
    public("app.bsky.actor.getProfiles", Verb::Get),
    public("app.bsky.actor.searchActors", Verb::Get),
    public("app.bsky.feed.searchPosts", Verb::Get),
    public("app.bsky.feed.searchPostsV2", Verb::Get),
    public("app.bsky.actor.searchActorsTypeahead", Verb::Get),
    public("app.bsky.graph.searchStarterPacks", Verb::Get),
    public("app.bsky.graph.searchStarterPacksV2", Verb::Get),
    public("app.bsky.unspecced.getSuggestedUsers", Verb::Get),
    public("app.bsky.actor.getSuggestions", Verb::Get),
    public("app.bsky.unspecced.getSuggestedUsersForDiscover", Verb::Get),
    public("app.bsky.unspecced.getSuggestedUsersForExplore", Verb::Get),
    public("app.bsky.unspecced.getSuggestedUsersForSeeMore", Verb::Get),
    public("app.bsky.unspecced.getSuggestedOnboardingUsers", Verb::Get),
    public("app.bsky.graph.getSuggestedFollowsByActor", Verb::Get),
    public("app.bsky.unspecced.getTaggedSuggestions", Verb::Get),
    public("app.bsky.unspecced.getConfig", Verb::Get),
    public("app.bsky.unspecced.getTrendingTopics", Verb::Get),
    public("app.bsky.unspecced.getTrends", Verb::Get),
    public("app.bsky.unspecced.getSuggestedStarterPacks", Verb::Get),
    public("app.bsky.unspecced.getOnboardingSuggestedStarterPacks", Verb::Get),
    public("app.bsky.feed.getPosts", Verb::Get),
    public("app.bsky.feed.getPostThread", Verb::Get),
    public("app.bsky.unspecced.getPostThreadV2", Verb::Get),
    public("app.bsky.unspecced.getPostThreadOtherV2", Verb::Get),
    public("app.bsky.feed.getAuthorFeed", Verb::Get),
    public("app.bsky.feed.getLikes", Verb::Get),
    public("app.bsky.feed.getRepostedBy", Verb::Get),
    public("app.bsky.feed.getQuotes", Verb::Get),
    public("app.bsky.feed.getTimeline", Verb::Get),
    public("app.bsky.feed.getActorLikes", Verb::Get),
    public("app.bsky.feed.getListFeed", Verb::Get),
    public("app.bsky.graph.getFollows", Verb::Get),
    public("app.bsky.graph.getFollowers", Verb::Get),
    public("app.bsky.graph.getList", Verb::Get),
    public("app.bsky.graph.getLists", Verb::Get),
    public("app.bsky.graph.getKnownFollowers", Verb::Get),
    public("app.bsky.graph.getRelationships", Verb::Get),
    public("app.bsky.graph.getListsWithMembership", Verb::Get),
    public("app.bsky.graph.getStarterPacksWithMembership", Verb::Get),
    public("app.bsky.graph.getStarterPack", Verb::Get),
    public("app.bsky.graph.getStarterPacks", Verb::Get),
    public("app.bsky.graph.getActorStarterPacks", Verb::Get),
    public("app.bsky.notification.listNotifications", Verb::Get),
    public("app.bsky.notification.getUnreadCount", Verb::Get),
    public("app.bsky.notification.updateSeen", Verb::Post),
    public("app.bsky.notification.getPreferences", Verb::Get),
    public("app.bsky.notification.putPreferences", Verb::Post),
    public("app.bsky.notification.putPreferencesV2", Verb::Post),
    public("app.bsky.notification.listActivitySubscriptions", Verb::Get),
    public("app.bsky.notification.putActivitySubscription", Verb::Post),
    public("app.bsky.bookmark.createBookmark", Verb::Post),
    public("app.bsky.bookmark.deleteBookmark", Verb::Post),
    public("app.bsky.bookmark.getBookmarks", Verb::Get),
    public("app.bsky.labeler.getServices", Verb::Get),
    public("com.atproto.repo.getRecord", Verb::Get),
];

/// The served methods of public-indexing design §6 answered in every mode:
/// the private tier, Thread Lens, Horizon features, and the member's own
/// moderation state. Private posting (§3.2) adds its methods slice by
/// slice: 26 as of S1 (`getMembership`), 29 as of S3 (the three bookmark
/// methods), 32 as of S5 (`getLikes`, `getRepostedBy`, `getQuotes`), 35 as
/// of S6 (`listNotifications`, `getUnreadCount`, `updateSeen`), 36 as of S8
/// (`getReplies`), 37 as of S11 (`searchPosts`), 39 as of private
/// notification preferences (`getNotificationPreferences`,
/// `putNotificationPreferences`), and two more as of private activity
/// subscriptions (`putActivitySubscription`, `listActivitySubscriptions`),
/// and two more as of private appearance (`getAppearance`,
/// `putAppearance`), and one as of its retention (`releaseAppearance`),
/// and four as of private audiences (`createAudience`, `updateAudience`,
/// `deleteAudience`, `listAudiences`). Member invites add four more
/// (`invite.getStatus`, `createCode`, `listCodes`, `redeem`).
pub const KEPT_METHODS: &[&str] = &[
    "app.bsky.graph.getMutes",
    "app.bsky.graph.muteActor",
    "app.bsky.graph.unmuteActor",
    "app.bsky.graph.muteThread",
    "app.bsky.graph.unmuteThread",
    "app.bsky.graph.getBlocks",
    "app.bsky.graph.muteActorList",
    "app.bsky.graph.unmuteActorList",
    "app.bsky.graph.getListMutes",
    "app.bsky.graph.getListBlocks",
    "app.bsky.draft.createDraft",
    "app.bsky.draft.updateDraft",
    "app.bsky.draft.deleteDraft",
    "app.bsky.draft.getDrafts",
    "com.atproto.label.queryLabels",
    "com.atproto.identity.resolveHandle",
    "app.nearhorizon.private.getPosts",
    "app.nearhorizon.private.getPostThread",
    "app.nearhorizon.private.getAuthorFeed",
    "app.nearhorizon.private.getTimeline",
    "app.nearhorizon.actor.getMembership",
    "app.nearhorizon.private.createBookmark",
    "app.nearhorizon.private.deleteBookmark",
    "app.nearhorizon.private.getBookmarks",
    "app.nearhorizon.private.getLikes",
    "app.nearhorizon.private.getRepostedBy",
    "app.nearhorizon.private.getQuotes",
    "app.nearhorizon.private.listNotifications",
    "app.nearhorizon.private.getUnreadCount",
    "app.nearhorizon.private.updateSeen",
    "app.nearhorizon.private.getReplies",
    "app.nearhorizon.private.searchPosts",
    "app.nearhorizon.private.getNotificationPreferences",
    "app.nearhorizon.private.putNotificationPreferences",
    "app.nearhorizon.private.putActivitySubscription",
    "app.nearhorizon.private.listActivitySubscriptions",
    "app.nearhorizon.private.getAppearance",
    "app.nearhorizon.private.putAppearance",
    "app.nearhorizon.private.releaseAppearance",
    "app.nearhorizon.private.createAudience",
    "app.nearhorizon.private.updateAudience",
    "app.nearhorizon.private.deleteAudience",
    "app.nearhorizon.private.listAudiences",
    "app.nearhorizon.private.getPostVersions",
    "app.nearhorizon.threadLens.getThread",
    "app.nearhorizon.threadLens.resolve",
    "app.nearhorizon.index.requestRecord",
    "app.nearhorizon.constellation.resolveDid",
    // Refract (refract design §7.1): always served.
    "app.nearhorizon.refract.fill",
    "app.nearhorizon.refract.getReplies",
    "app.nearhorizon.refract.getAuthorFeed",
    "app.nearhorizon.refract.getPostThread",
    "app.nearhorizon.refract.getTimeline",
    "app.nearhorizon.refract.listNotifications",
    "app.nearhorizon.refract.getUnreadCount",
    "app.nearhorizon.refract.getAuthorReposts",
    "app.nearhorizon.refract.searchActors",
    "app.nearhorizon.refract.searchActorsTypeahead",
    "app.nearhorizon.refract.getCommunities",
    "app.nearhorizon.refract.getEngagement",
    "app.nearhorizon.refract.searchPosts",
    // Pronouns and plural systems (plural-pronouns design §2.8): always
    // routed; `plural.enabled = false` is the handlers' own 501.
    "app.nearhorizon.plural.getRecords",
    "app.nearhorizon.plural.listMembers",
    // System accounts (system-accounts design §2): always routed; with
    // the feature off the handlers answer their own 501.
    "app.nearhorizon.account.getSystemAccounts",
    "app.nearhorizon.account.addSystemAccount",
    "app.nearhorizon.account.removeSystemAccount",
    "app.nearhorizon.account.getSystemAccountStatus",
    "app.nearhorizon.account.leaveSystemAccounts",
    // The moderation methods: service-to-service calls from a configured
    // moderation service, served in every public-indexing mode.
    "tools.cairn.appview.getMemberships",
    "tools.cairn.appview.getRestoreStates",
    "tools.cairn.appview.getRecordVersions",
    "tools.cairn.appview.listKryphocronPosts",
    "tools.cairn.appview.checkCommunityMembership",
    // Cairn Mod Reveal: served in every public-indexing mode, as Thread
    // Lens is.
    "app.nearhorizon.aster.getPostThread",
    "app.nearhorizon.aster.getProfile",
    "app.nearhorizon.aster.getAuthorFeed",
    "app.nearhorizon.aster.getPrivateAuthorFeed",
    "app.nearhorizon.aster.getFollowers",
    "app.nearhorizon.aster.getFollows",
    // Block state for Horizon (blocks-check plan): always routed; without
    // Farsight every result is `partial`.
    "app.nearhorizon.blocks.check",
    // A member's client settings for Horizon: always routed.
    "app.nearhorizon.settings.get",
    "app.nearhorizon.settings.put",
    // The verification badges for Horizon: always routed; none while the
    // feature is off.
    "app.nearhorizon.verification.getBadges",
    "app.nearhorizon.verification.getSubjectBadges",
    // Horizon Amp's music modules: always routed; `MethodNotImplemented`
    // while a module is off.
    "app.nearhorizon.music.getLists",
    "app.nearhorizon.music.putLists",
    "app.nearhorizon.music.getSharedSongs",
    // What a signed-out visitor may use: always 200, `{features: []}` when
    // there is nothing.
    "app.nearhorizon.server.getPublicFeatures",
    // Polls: always routed; no counts while Umbrae is off.
    "app.nearhorizon.poll.getPolls",
    // Poll notifications of poll records: always routed, any signed-in
    // account.
    "app.nearhorizon.poll.listNotifications",
    "app.nearhorizon.poll.getUnreadCount",
    "app.nearhorizon.poll.updateSeen",
    // Members' late edits to public posts: always routed.
    "app.nearhorizon.edits.getEdits",
    // Member invites: always routed; `createCode` and `redeem` refuse
    // with `InvitesDisabled` while the switch is off.
    "app.nearhorizon.invite.getStatus",
    "app.nearhorizon.invite.createCode",
    "app.nearhorizon.invite.listCodes",
    "app.nearhorizon.invite.redeem",
];

/// The methods private posting has added so far (§3.2), each with its
/// verb: T-3 checks each is kept, routed and never 501. Each slice adds
/// its own. The `app.nearhorizon.private.*` ones are routed in the private
/// router, so their routes are checked in `private_tier`'s tests.
#[cfg(any(test, feature = "testing"))]
pub(crate) const PRIVATE_POSTING_METHODS: &[(&str, Verb)] = &[
    ("app.nearhorizon.actor.getMembership", Verb::Get),
    ("app.nearhorizon.private.createBookmark", Verb::Post),
    ("app.nearhorizon.private.deleteBookmark", Verb::Post),
    ("app.nearhorizon.private.getBookmarks", Verb::Get),
    ("app.nearhorizon.private.getLikes", Verb::Get),
    ("app.nearhorizon.private.getRepostedBy", Verb::Get),
    ("app.nearhorizon.private.getQuotes", Verb::Get),
    ("app.nearhorizon.private.listNotifications", Verb::Get),
    ("app.nearhorizon.private.getUnreadCount", Verb::Get),
    ("app.nearhorizon.private.updateSeen", Verb::Post),
    ("app.nearhorizon.private.getReplies", Verb::Get),
    ("app.nearhorizon.private.searchPosts", Verb::Get),
    ("app.nearhorizon.private.getNotificationPreferences", Verb::Get),
    ("app.nearhorizon.private.putNotificationPreferences", Verb::Post),
    ("app.nearhorizon.private.putActivitySubscription", Verb::Post),
    ("app.nearhorizon.private.listActivitySubscriptions", Verb::Get),
    ("app.nearhorizon.private.getAppearance", Verb::Get),
    ("app.nearhorizon.private.putAppearance", Verb::Post),
    ("app.nearhorizon.private.releaseAppearance", Verb::Post),
    ("app.nearhorizon.private.createAudience", Verb::Post),
    ("app.nearhorizon.private.updateAudience", Verb::Post),
    ("app.nearhorizon.private.deleteAudience", Verb::Post),
    ("app.nearhorizon.private.listAudiences", Verb::Get),
    ("app.nearhorizon.private.getPostVersions", Verb::Get),
];

/// The public method for an NSID.
#[must_use]
pub fn public_method(nsid: &str) -> Option<&'static PublicMethod> {
    PUBLIC_METHODS.iter().find(|m| m.nsid == nsid)
}

/// The two messages of a public method unless the mode is On, with the
/// operator's overrides and the link rule applied. Cheap to clone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicMessages {
    off: Arc<str>,
    filling: Arc<str>,
}

impl PublicMessages {
    #[must_use]
    pub fn from_config(cfg: &FileConfig) -> Self {
        let h = &cfg.honest_501;
        let off = h.public_off_message.as_deref().unwrap_or(PUBLIC_OFF_MESSAGE);
        let filling = h.public_filling_message.as_deref().unwrap_or(PUBLIC_FILLING_MESSAGE);
        Self {
            off: Arc::from(render(off, &h.status_url)),
            filling: Arc::from(render(filling, &h.status_url)),
        }
    }

    /// The message for `mode`; `None` when the mode is On.
    #[must_use]
    pub fn for_mode(&self, mode: PublicMode) -> Option<&str> {
        match mode {
            PublicMode::On => None,
            PublicMode::Filling => Some(&self.filling),
            PublicMode::Draining | PublicMode::Off | PublicMode::Held => Some(&self.off),
        }
    }
}

/// The compiled messages with no status URL.
impl Default for PublicMessages {
    fn default() -> Self {
        Self::from_config(&FileConfig::default())
    }
}

/// A public method's answer unless the mode is On (public-indexing design
/// §6): shaped, charged and unauthenticated as a deferral's.
pub fn public_off_answer(app: &AppState, nsid: &'static str, message: &str, ip: IpAddr) -> Response {
    not_implemented(app, PUBLIC_OFF_METRIC, nsid, message, ip)
}

/// `501 NotImplemented` with `message`, charged `anon_read` by IP and
/// counted in `metric{nsid}`.
fn not_implemented(app: &AppState, metric: &'static str, nsid: &'static str, message: &str, ip: IpAddr) -> Response {
    if let Err(limited) = app.limits.check_ip(Class::AnonRead, ip) {
        return XrpcError::from(limited).into_response();
    }
    metrics::counter!(metric, "nsid" => nsid).increment(1);
    (
        StatusCode::NOT_IMPLEMENTED,
        Json(json!({ "error": "NotImplemented", "message": message })),
    )
        .into_response()
}

#[derive(Clone)]
struct Route {
    app: AppState,
    nsid: &'static str,
    message: Arc<str>,
}

/// No authentication: the answer never depends on the caller (§6.1). Rate
/// class `anon_read` by IP for every caller.
async fn answer(State(r): State<Route>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    let ip = request_ip(&r.app, &headers, peer);
    not_implemented(&r.app, METRIC, r.nsid, &r.message, ip)
}

/// The 501 routes this config registers, each for its lexicon verb. Merged
/// into the app before `xrpc::router::finalize`.
pub fn router(app: &AppState, cfg: &FileConfig) -> Router {
    let mut router = Router::new();
    for d in DEFERRALS.iter().filter(|d| registered(d, cfg)) {
        let state = Route {
            app: app.clone(),
            nsid: d.nsid,
            message: Arc::from(message(d, cfg)),
        };
        let method = match d.verb {
            Verb::Get => get(answer),
            Verb::Post => post(answer),
        };
        router = router.route(&crate::admin::usage::path("not_offered", d.nsid), method.with_state(state));
    }
    router
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn table_shape() {
        assert_eq!(DEFERRALS.len(), 36);
        let unique: BTreeSet<&str> = DEFERRALS.iter().map(|d| d.nsid).collect();
        assert_eq!(unique.len(), DEFERRALS.len(), "no NSID twice");
        let of = |service: &'static str| {
            DEFERRALS
                .iter()
                .filter(|d| d.owner == Owner::Service(service))
                .count()
        };
        assert_eq!((of("contact"), of("age_assurance"), of("push")), (8, 5, 2));
        let pinned: Vec<&str> = DEFERRALS.iter().filter(|d| d.pinned).map(|d| d.nsid).collect();
        assert_eq!(pinned, ["app.bsky.contact.sendNotification"]);
        for d in DEFERRALS {
            assert!(kryphocron_lexicons::Nsid::new(d.nsid).is_ok(), "{}", d.nsid);
            // No deferral sits in this AppView's own namespace.
            assert!(!d.nsid.starts_with("app.nearhorizon."), "{}", d.nsid);
        }
    }

    /// T-6 (public-indexing design §6) and T-3 (private posting §3.2, at
    /// S11's running totals, private notification preferences' two,
    /// private activity subscriptions' two, private appearance's two, its
    /// retention's one and private audiences' four): every served method is
    /// in exactly one of the two sets, 56 public and 97 kept (Refract's
    /// eleven, the two plural reads, the five system-accounts methods, the
    /// five moderation methods, the six Cairn Mod Reveal methods,
    /// `blocks.check`, the two settings methods, the two verification
    /// methods, the three music methods,
    /// `getPublicFeatures`, `getPolls`, the three poll notification methods, `getPostVersions` and `getEdits` included), 153 served. Their verbs are checked against the routes in
    /// `xrpc::router`'s and `private_tier`'s tests.
    #[test]
    fn public_and_kept_methods_classify_every_served_method() {
        use crate::xrpc::rate_limit::SERVED;

        assert_eq!((PUBLIC_METHODS.len(), KEPT_METHODS.len()), (56, 97));
        let public: BTreeSet<&str> = PUBLIC_METHODS.iter().map(|m| m.nsid).collect();
        let kept: BTreeSet<&str> = KEPT_METHODS.iter().copied().collect();
        assert_eq!((public.len(), kept.len()), (56, 97), "no NSID twice");
        assert!(public.is_disjoint(&kept));
        let served: BTreeSet<&str> = SERVED.iter().map(|s| s.nsid).collect();
        assert_eq!(served.len(), 153);
        // Private posting's methods are kept, in the `private` family.
        for &(nsid, _) in PRIVATE_POSTING_METHODS {
            assert!(kept.contains(nsid), "{nsid}");
            let s = SERVED.iter().find(|s| s.nsid == nsid).expect("served");
            assert_eq!((s.family, s.anonymous), (crate::xrpc::rate_limit::Family::Private, false), "{nsid}");
        }
        assert_eq!(public.union(&kept).copied().collect::<BTreeSet<&str>>(), served);
        // No deferral is gated: the two kinds of 501 never meet.
        assert!(DEFERRALS.iter().all(|d| public_method(d.nsid).is_none()));
        // Writes are the POST ones.
        let posts: Vec<&str> = PUBLIC_METHODS.iter().filter(|m| m.verb == Verb::Post).map(|m| m.nsid).collect();
        assert_eq!(
            posts,
            [
                "app.bsky.notification.updateSeen",
                "app.bsky.notification.putPreferences",
                "app.bsky.notification.putPreferencesV2",
                "app.bsky.notification.putActivitySubscription",
                "app.bsky.bookmark.createBookmark",
                "app.bsky.bookmark.deleteBookmark",
            ]
        );
    }

    /// The messages per mode, with the overrides and the link rule.
    #[test]
    fn public_messages_follow_the_mode_and_the_config() {
        let m = PublicMessages::default();
        assert_eq!(m.for_mode(PublicMode::On), None);
        assert_eq!(m.for_mode(PublicMode::Filling), Some(PUBLIC_FILLING_MESSAGE));
        for mode in [PublicMode::Draining, PublicMode::Off, PublicMode::Held] {
            assert_eq!(m.for_mode(mode), Some(PUBLIC_OFF_MESSAGE), "{mode:?}");
        }
        let cfg = FileConfig::parse(
            "[honest_501]\npublic_off_message = \"Off. See <link>.\"\npublic_filling_message = \"Soon. Ask at <link>. Thanks.\"\n",
        )
        .expect("parse");
        let m = PublicMessages::from_config(&cfg);
        assert_eq!((m.for_mode(PublicMode::Off), m.for_mode(PublicMode::Filling)), (Some("Off."), Some("Soon. Thanks.")));
        let cfg = FileConfig::parse("[honest_501]\nstatus_url = \"https://s.example\"\npublic_off_message = \"Off. See <link>.\"\n").expect("parse");
        let m = PublicMessages::from_config(&cfg);
        assert_eq!((m.for_mode(PublicMode::Held), m.for_mode(PublicMode::Filling)), (Some("Off. See https://s.example."), Some(PUBLIC_FILLING_MESSAGE)));
    }

    #[test]
    fn link_rule() {
        let url = "https://status.example";
        assert_eq!(
            render(DEFAULT_MESSAGE, url),
            "This endpoint is planned for a future release. See https://status.example for status."
        );
        assert_eq!(render(DEFAULT_MESSAGE, ""), "This endpoint is planned for a future release.");
        assert_eq!(render(PUSH, ""), "Push notifications are not available from this AppView yet.");
        // A message without the placeholder is unchanged either way.
        assert_eq!(render(AGE_ASSURANCE, ""), AGE_ASSURANCE);
        assert_eq!(render(REPORT, ""), REPORT);
        assert_eq!(render(REPORT, url), REPORT);
        // An operator's override follows the same rule.
        assert_eq!(render("Later. Ask at <link>. Thanks.", ""), "Later. Thanks.");
    }

    #[test]
    fn every_route_is_registered_by_default_and_a_pin_holds() {
        let cfg = FileConfig::default();
        assert!(DEFERRALS.iter().all(|d| registered(d, &cfg)));
        // A proxied contact service keeps only its pinned 501 route.
        let cfg = FileConfig::parse("[services.contact]\nstate = \"proxy\"\nproxy_url = \"https://c.example\"\n").expect("parse");
        let kept: Vec<&str> = DEFERRALS
            .iter()
            .filter(|d| d.owner == Owner::Service("contact") && registered(d, &cfg))
            .map(|d| d.nsid)
            .collect();
        assert_eq!(kept, ["app.bsky.contact.sendNotification"]);
        assert!(registered(find("app.bsky.notification.registerPush").expect("push"), &cfg));
    }

    #[test]
    fn override_replaces_one_message_only() {
        let cfg = FileConfig::parse(
            "[honest_501]\nstatus_url = \"https://s.example\"\n[honest_501.messages]\n\"app.bsky.feed.getFeed\" = \"Feeds soon. See <link>.\"\n",
        )
        .expect("parse");
        assert_eq!(
            message(find("app.bsky.feed.getFeed").expect("d"), &cfg),
            "Feeds soon. See https://s.example."
        );
        assert_eq!(
            message(find("app.bsky.feed.getFeedGenerator").expect("d"), &cfg),
            "This endpoint is planned for a future release. See https://s.example for status."
        );
    }

    /// Every `.json` file under `dir`, recursively.
    fn json_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read lexicon dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                json_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "json") {
                out.push(path);
            }
        }
    }

    /// T-N12 (private notification preferences design §9): every lexicon
    /// file parses, is lexicon 1, and its `id` is its path; every served
    /// `app.nearhorizon.*` method has its file. The lexicons sit beside the
    /// crate; a build tree with the crate alone skips this.
    #[test]
    fn lexicon_files_match_their_paths_and_cover_the_served_methods() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../lexicons");
        if !root.is_dir() {
            eprintln!("{} not found; skipping the lexicon files check", root.display());
            return;
        }
        let mut files = Vec::new();
        json_files(&root, &mut files);
        let mut ids = BTreeSet::new();
        for path in &files {
            let text = std::fs::read_to_string(path).expect("read lexicon");
            let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert_eq!(v["lexicon"], 1, "{}", path.display());
            let rel = path.strip_prefix(&root).expect("under root").with_extension("");
            let want: Vec<String> = rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
            let want = want.join(".");
            assert_eq!(v["id"].as_str(), Some(want.as_str()), "{}", path.display());
            ids.insert(want);
        }
        assert!(ids.contains("app.nearhorizon.actor.appearance"));
        assert!(ids.contains("tools.cairn.appview.defs"));
        for s in crate::xrpc::rate_limit::SERVED.iter().filter(|s| s.nsid.starts_with("app.nearhorizon.") || s.nsid.starts_with("tools.cairn.")) {
            assert!(ids.contains(s.nsid), "{} has no lexicon file", s.nsid);
        }
    }
}
