//! Rate limiting (design-v2 §7.4, design-v3 §10): `governor` keyed buckets.
//! Exceeding one returns `429 {"error":"RateLimitExceeded"}` with a
//! `ratelimit-reset` header (epoch seconds) and a `Retry-After` header
//! (delta-seconds to that reset, at least 1).
//!
//! Every number is operator config, `[rate_limits.<class>]` with `per_sec`
//! and `burst`. The defaults:
//!
//! | Class | Key | Rate / burst |
//! |---|---|---|
//! | `anon_read` | IP | 30/s, 60 |
//! | `auth_read` | DID | 60/s, 120 |
//! | `search_anon` | IP | 10/s, 20 |
//! | `search_auth` | DID | 30/s, 60 |
//! | `write` | DID | 5/s, 20 |
//! | `private` | DID | 10/s, 20 |
//! | `thread_lens` | DID | 2/s, 10 |
//! | `index_request` | DID | 0.5/s, 30 |
//! | `resolve` | endpoint and IP | 10/s, 20 |
//! | `global` | IP | 100/s, 200 (backstop) |
//! | `refract` | DID | 5/s, 20 |
//! | `plural_anon` | IP | 1/s, 10 |
//! | `plural_auth` | DID | 5/s, 30 |
//! | `system_accounts` | DID | 1/s, 20 |
//! | `moderation` | DID | 20/s, 100 |
//! | `aster` | DID | 2/s, 10 |
//!
//! Classes form **families**: a request is charged to its family's IP-keyed
//! member when anonymous and to its DID-keyed member when authenticated.
//! `rate_limits.endpoint_class.<nsid>` moves one served endpoint to another
//! family.
//!
//! **Raised limits.** An account on the operator's raised list
//! (`rate_limits.raised`, the `rate_limits_raised` table) is charged, in
//! every DID-keyed class but `moderation`, to buckets whose rate and burst
//! are `rate_limits.raised_factor` times the class's. IP-keyed classes and
//! the global backstop are the same for everyone. Both apply at once: the
//! admin executor swaps the list and the factor into [`Raised`] at a save.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv6Addr};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use governor::clock::{Clock, DefaultClock};
use governor::{DefaultKeyedRateLimiter, Quota, RateLimiter};
use tokio::task::JoinHandle;

use super::backstop::Backstop;
use super::pools::ChargeKey;
use crate::config::{RateClassConfig, RateLimitsConfig};

/// A bucket class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    AnonRead,
    AuthRead,
    SearchAnon,
    SearchAuth,
    Write,
    Private,
    ThreadLens,
    IndexRequest,
    Resolve,
    Global,
    /// A proxied service's calls from a ready member (design-v3 §6.7.6.2).
    ServiceProxyMember,
    /// A proxied service's calls from everyone else, by IP key.
    ServiceProxyIp,
    /// Refract's endpoints (refract design §7.1).
    Refract,
    /// The pronouns and plural reads (plural-pronouns design §3): per IP
    /// signed out, per DID signed in.
    PluralAnon,
    PluralAuth,
    /// The system-accounts methods (system-accounts design §7), per DID.
    SystemAccounts,
    /// The moderation methods, per moderation-service DID.
    Moderation,
    /// The `app.nearhorizon.aster.*` reads, per caller DID.
    Aster,
}

impl Class {
    const ALL: [Self; 18] = [
        Self::AnonRead,
        Self::AuthRead,
        Self::SearchAnon,
        Self::SearchAuth,
        Self::Write,
        Self::Private,
        Self::ThreadLens,
        Self::IndexRequest,
        Self::Resolve,
        Self::Global,
        Self::ServiceProxyMember,
        Self::ServiceProxyIp,
        Self::Refract,
        Self::PluralAnon,
        Self::PluralAuth,
        Self::SystemAccounts,
        Self::Moderation,
        Self::Aster,
    ];

    fn config(self, cfg: &RateLimitsConfig) -> RateClassConfig {
        match self {
            Self::AnonRead => cfg.anon_read,
            Self::AuthRead => cfg.auth_read,
            Self::SearchAnon => cfg.search_anon,
            Self::SearchAuth => cfg.search_auth,
            Self::Write => cfg.write,
            Self::Private => cfg.private,
            Self::ThreadLens => cfg.thread_lens,
            Self::IndexRequest => cfg.index_request,
            Self::Resolve => cfg.resolve,
            Self::Global => cfg.global,
            Self::ServiceProxyMember => cfg.service_proxy_member,
            Self::ServiceProxyIp => cfg.service_proxy_ip,
            Self::Refract => cfg.refract,
            Self::PluralAnon => cfg.plural_anon,
            Self::PluralAuth => cfg.plural_auth,
            Self::SystemAccounts => cfg.system_accounts,
            Self::Moderation => cfg.moderation,
            Self::Aster => cfg.aster,
        }
    }

    /// The classes a raised account's factor applies to: every one keyed
    /// by the caller's DID except `moderation`. Never an IP-keyed class,
    /// nor the global backstop.
    pub const RAISABLE: [Self; 11] = [
        Self::AuthRead,
        Self::SearchAuth,
        Self::Write,
        Self::Private,
        Self::ThreadLens,
        Self::IndexRequest,
        Self::ServiceProxyMember,
        Self::Refract,
        Self::PluralAuth,
        Self::SystemAccounts,
        Self::Aster,
    ];
}

/// A class family (§10): what `rate_limits.endpoint_class` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    /// `anon_read` / `auth_read`.
    Read,
    /// `search_anon` / `search_auth`.
    Search,
    Write,
    Private,
    ThreadLens,
    IndexRequest,
    /// IP-keyed, with one bucket per endpoint.
    Resolve,
    /// Refract's endpoints, per caller DID.
    Refract,
    /// `plural_anon` / `plural_auth`.
    Plural,
    /// `system_accounts`, per caller DID only.
    SystemAccounts,
    /// `moderation`: the moderation methods, per verified moderation-service
    /// DID. Never anonymous.
    Moderation,
    /// `aster`: the `app.nearhorizon.aster.*` reads, per caller DID. Never
    /// anonymous.
    Aster,
}

impl Family {
    /// Parse a family name from config.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "read" => Self::Read,
            "search" => Self::Search,
            "write" => Self::Write,
            "private" => Self::Private,
            "thread_lens" => Self::ThreadLens,
            "index_request" => Self::IndexRequest,
            "resolve" => Self::Resolve,
            "refract" => Self::Refract,
            "plural" => Self::Plural,
            "system_accounts" => Self::SystemAccounts,
            "moderation" => Self::Moderation,
            "aster" => Self::Aster,
            _ => return None,
        })
    }

    /// Whether the family has an IP-keyed member, so that an anonymous call
    /// can be charged to it.
    #[must_use]
    pub fn serves_anonymous(self) -> bool {
        matches!(self, Self::Read | Self::Search | Self::Resolve | Self::Plural)
    }
}

/// A served XRPC method: its family and whether it accepts anonymous calls.
/// Override keys may name only these; deferrals, the router fallback,
/// `_health` and `did.json` are fixed at `anon_read`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Served {
    pub nsid: &'static str,
    pub family: Family,
    pub anonymous: bool,
}

const fn served(nsid: &'static str, family: Family, anonymous: bool) -> Served {
    Served { nsid, family, anonymous }
}

/// Every XRPC method this build serves.
pub const SERVED: &[Served] = &[
    served("app.bsky.actor.getProfile", Family::Read, true),
    served("app.bsky.actor.getProfiles", Family::Read, true),
    served("app.bsky.actor.searchActors", Family::Search, true),
    served("app.bsky.feed.searchPosts", Family::Search, true),
    served("app.bsky.feed.searchPostsV2", Family::Search, true),
    served("app.bsky.actor.searchActorsTypeahead", Family::Search, true),
    served("app.bsky.graph.searchStarterPacks", Family::Search, true),
    served("app.bsky.graph.searchStarterPacksV2", Family::Search, true),
    served("app.bsky.unspecced.getSuggestedUsers", Family::Read, true),
    served("app.bsky.actor.getSuggestions", Family::Read, true),
    served("app.bsky.unspecced.getSuggestedUsersForDiscover", Family::Read, true),
    served("app.bsky.unspecced.getSuggestedUsersForExplore", Family::Read, true),
    served("app.bsky.unspecced.getSuggestedUsersForSeeMore", Family::Read, true),
    served("app.bsky.unspecced.getSuggestedOnboardingUsers", Family::Read, true),
    served("app.bsky.graph.getSuggestedFollowsByActor", Family::Read, true),
    served("app.bsky.unspecced.getTaggedSuggestions", Family::Read, true),
    served("app.bsky.unspecced.getConfig", Family::Read, true),
    served("app.bsky.unspecced.getTrendingTopics", Family::Read, true),
    served("app.bsky.unspecced.getTrends", Family::Read, true),
    served("app.bsky.unspecced.getSuggestedStarterPacks", Family::Read, true),
    served("app.bsky.unspecced.getOnboardingSuggestedStarterPacks", Family::Read, true),
    served("app.bsky.feed.getPosts", Family::Read, true),
    served("app.bsky.feed.getPostThread", Family::Read, true),
    served("app.bsky.unspecced.getPostThreadV2", Family::Read, true),
    served("app.bsky.unspecced.getPostThreadOtherV2", Family::Read, true),
    served("app.bsky.feed.getAuthorFeed", Family::Read, true),
    served("app.bsky.feed.getLikes", Family::Read, true),
    served("app.bsky.feed.getRepostedBy", Family::Read, true),
    served("app.bsky.feed.getQuotes", Family::Read, true),
    served("app.bsky.feed.getTimeline", Family::Read, false),
    served("app.bsky.feed.getActorLikes", Family::Read, false),
    served("app.bsky.feed.getListFeed", Family::Read, true),
    served("app.bsky.graph.getFollows", Family::Read, true),
    served("app.bsky.graph.getFollowers", Family::Read, true),
    served("app.bsky.graph.getList", Family::Read, true),
    served("app.bsky.graph.getLists", Family::Read, true),
    served("app.bsky.graph.getKnownFollowers", Family::Read, false),
    served("app.bsky.graph.getRelationships", Family::Read, true),
    served("app.bsky.graph.getListsWithMembership", Family::Read, false),
    served("app.bsky.graph.getStarterPacksWithMembership", Family::Read, false),
    served("app.bsky.graph.getStarterPack", Family::Read, true),
    served("app.bsky.graph.getStarterPacks", Family::Read, true),
    served("app.bsky.graph.getActorStarterPacks", Family::Read, true),
    served("app.bsky.graph.getMutes", Family::Read, false),
    served("app.bsky.graph.muteActor", Family::Write, false),
    served("app.bsky.graph.unmuteActor", Family::Write, false),
    served("app.bsky.graph.muteThread", Family::Write, false),
    served("app.bsky.graph.unmuteThread", Family::Write, false),
    served("app.bsky.graph.getBlocks", Family::Read, false),
    served("app.bsky.graph.muteActorList", Family::Write, false),
    served("app.bsky.graph.unmuteActorList", Family::Write, false),
    served("app.bsky.graph.getListMutes", Family::Read, false),
    served("app.bsky.graph.getListBlocks", Family::Read, false),
    served("app.bsky.notification.listNotifications", Family::Read, false),
    served("app.bsky.notification.getUnreadCount", Family::Read, false),
    served("app.bsky.notification.updateSeen", Family::Write, false),
    served("app.bsky.notification.getPreferences", Family::Read, false),
    served("app.bsky.notification.putPreferences", Family::Write, false),
    served("app.bsky.notification.putPreferencesV2", Family::Write, false),
    served("app.bsky.notification.listActivitySubscriptions", Family::Read, false),
    served("app.bsky.notification.putActivitySubscription", Family::Write, false),
    served("app.bsky.bookmark.createBookmark", Family::Write, false),
    served("app.bsky.bookmark.deleteBookmark", Family::Write, false),
    served("app.bsky.bookmark.getBookmarks", Family::Read, false),
    served("app.bsky.draft.createDraft", Family::Write, false),
    served("app.bsky.draft.updateDraft", Family::Write, false),
    served("app.bsky.draft.deleteDraft", Family::Write, false),
    served("app.bsky.draft.getDrafts", Family::Read, false),
    served("app.bsky.labeler.getServices", Family::Read, true),
    served("com.atproto.label.queryLabels", Family::Read, true),
    served("com.atproto.repo.getRecord", Family::Read, true),
    served("com.atproto.identity.resolveHandle", Family::Resolve, true),
    served("app.nearhorizon.poll.getPolls", Family::Read, true),
    served("app.nearhorizon.poll.listNotifications", Family::Read, false),
    served("app.nearhorizon.poll.getUnreadCount", Family::Read, false),
    served("app.nearhorizon.poll.updateSeen", Family::Write, false),
    served("app.nearhorizon.private.getPosts", Family::Private, false),
    served("app.nearhorizon.private.getPostThread", Family::Private, false),
    served("app.nearhorizon.private.getAuthorFeed", Family::Private, false),
    served("app.nearhorizon.private.getTimeline", Family::Private, false),
    served("app.nearhorizon.actor.getMembership", Family::Private, false),
    served("app.nearhorizon.blocks.check", Family::Private, false),
    served("app.nearhorizon.settings.get", Family::Private, false),
    served("app.nearhorizon.settings.put", Family::Private, false),
    served("app.nearhorizon.invite.getStatus", Family::Private, false),
    served("app.nearhorizon.invite.createCode", Family::Private, false),
    served("app.nearhorizon.invite.listCodes", Family::Private, false),
    served("app.nearhorizon.invite.redeem", Family::Private, false),
    served("app.nearhorizon.verification.getBadges", Family::Read, true),
    served("app.nearhorizon.verification.getSubjectBadges", Family::Read, true),
    served("app.nearhorizon.music.getLists", Family::Private, false),
    served("app.nearhorizon.music.putLists", Family::Private, false),
    served("app.nearhorizon.music.getSharedSongs", Family::Private, false),
    served("app.nearhorizon.server.getPublicFeatures", Family::Read, true),
    served("app.nearhorizon.private.createBookmark", Family::Private, false),
    served("app.nearhorizon.private.deleteBookmark", Family::Private, false),
    served("app.nearhorizon.private.getBookmarks", Family::Private, false),
    served("app.nearhorizon.private.getLikes", Family::Private, false),
    served("app.nearhorizon.private.getRepostedBy", Family::Private, false),
    served("app.nearhorizon.private.getQuotes", Family::Private, false),
    served("app.nearhorizon.private.listNotifications", Family::Private, false),
    served("app.nearhorizon.private.getUnreadCount", Family::Private, false),
    served("app.nearhorizon.private.updateSeen", Family::Private, false),
    served("app.nearhorizon.private.getReplies", Family::Private, false),
    served("app.nearhorizon.private.searchPosts", Family::Private, false),
    served("app.nearhorizon.private.getNotificationPreferences", Family::Private, false),
    served("app.nearhorizon.private.putNotificationPreferences", Family::Private, false),
    served("app.nearhorizon.private.putActivitySubscription", Family::Private, false),
    served("app.nearhorizon.private.listActivitySubscriptions", Family::Private, false),
    served("app.nearhorizon.private.getAppearance", Family::Private, false),
    served("app.nearhorizon.private.putAppearance", Family::Private, false),
    served("app.nearhorizon.private.releaseAppearance", Family::Private, false),
    served("app.nearhorizon.private.createAudience", Family::Private, false),
    served("app.nearhorizon.private.updateAudience", Family::Private, false),
    served("app.nearhorizon.private.deleteAudience", Family::Private, false),
    served("app.nearhorizon.private.listAudiences", Family::Private, false),
    served("app.nearhorizon.private.getPostVersions", Family::Private, false),
    served("app.nearhorizon.edits.getEdits", Family::Read, true),
    served("app.nearhorizon.threadLens.getThread", Family::ThreadLens, false),
    served("app.nearhorizon.threadLens.resolve", Family::ThreadLens, false),
    served("app.nearhorizon.index.requestRecord", Family::IndexRequest, false),
    served("app.nearhorizon.constellation.resolveDid", Family::Resolve, true),
    served("app.nearhorizon.refract.fill", Family::Refract, false),
    served("app.nearhorizon.refract.getReplies", Family::Refract, false),
    served("app.nearhorizon.refract.getAuthorFeed", Family::Refract, false),
    served("app.nearhorizon.refract.getPostThread", Family::Refract, false),
    served("app.nearhorizon.refract.getTimeline", Family::Refract, false),
    served("app.nearhorizon.refract.listNotifications", Family::Refract, false),
    served("app.nearhorizon.refract.getUnreadCount", Family::Refract, false),
    served("app.nearhorizon.refract.getAuthorReposts", Family::Refract, false),
    served("app.nearhorizon.refract.searchActors", Family::Refract, false),
    served("app.nearhorizon.refract.searchActorsTypeahead", Family::Refract, false),
    served("app.nearhorizon.refract.getCommunities", Family::Refract, false),
    served("app.nearhorizon.refract.getEngagement", Family::Refract, false),
    served("app.nearhorizon.refract.searchPosts", Family::Refract, false),
    // Pronouns and plural systems (plural-pronouns design §3): per IP
    // signed out, per DID signed in.
    served("app.nearhorizon.plural.getRecords", Family::Plural, true),
    served("app.nearhorizon.plural.listMembers", Family::Plural, true),
    // System accounts (system-accounts design §7): signed in only, per DID.
    served("app.nearhorizon.account.getSystemAccounts", Family::SystemAccounts, false),
    served("app.nearhorizon.account.addSystemAccount", Family::SystemAccounts, false),
    served("app.nearhorizon.account.removeSystemAccount", Family::SystemAccounts, false),
    served("app.nearhorizon.account.getSystemAccountStatus", Family::SystemAccounts, false),
    served("app.nearhorizon.account.leaveSystemAccounts", Family::SystemAccounts, false),
    // The moderation methods: a configured moderation service only, per DID.
    served("tools.cairn.appview.getMemberships", Family::Moderation, false),
    served("tools.cairn.appview.getRestoreStates", Family::Moderation, false),
    served("tools.cairn.appview.getRecordVersions", Family::Moderation, false),
    served("tools.cairn.appview.listKryphocronPosts", Family::Moderation, false),
    served("tools.cairn.appview.checkCommunityMembership", Family::Moderation, false),
    // Cairn Mod Reveal: a Reveal holder only, per DID.
    served("app.nearhorizon.aster.getPostThread", Family::Aster, false),
    served("app.nearhorizon.aster.getProfile", Family::Aster, false),
    served("app.nearhorizon.aster.getAuthorFeed", Family::Aster, false),
    served("app.nearhorizon.aster.getPrivateAuthorFeed", Family::Aster, false),
    served("app.nearhorizon.aster.getFollowers", Family::Aster, false),
    served("app.nearhorizon.aster.getFollows", Family::Aster, false),
];

/// Methods charged more than one token of their bucket. A private search
/// page costs up to 300 binds and decodes (private posting §4.17).
/// A system-accounts write takes 4 (system-accounts design §7).
pub const COSTS: &[(&str, u32)] = &[
    ("app.nearhorizon.private.searchPosts", 5),
    ("app.nearhorizon.account.addSystemAccount", 4),
    ("app.nearhorizon.account.removeSystemAccount", 4),
    ("app.nearhorizon.account.leaveSystemAccounts", 4),
];

/// The tokens one call of `method` takes: its [`COSTS`] entry, else 1.
#[must_use]
pub fn cost(method: &str) -> u32 {
    COSTS.iter().find(|(m, _)| *m == method).map_or(1, |(_, c)| *c)
}

/// The class an authenticated call in `family` is charged to.
fn authenticated_class(family: Family) -> Class {
    match family {
        Family::Read => Class::AuthRead,
        Family::Search => Class::SearchAuth,
        Family::Write => Class::Write,
        Family::Private => Class::Private,
        Family::ThreadLens => Class::ThreadLens,
        Family::IndexRequest => Class::IndexRequest,
        Family::Resolve => Class::Resolve,
        Family::Refract => Class::Refract,
        Family::Plural => Class::PluralAuth,
        Family::SystemAccounts => Class::SystemAccounts,
        Family::Moderation => Class::Moderation,
        Family::Aster => Class::Aster,
    }
}

/// The smallest and largest accepted `per_sec` (§10).
pub const MIN_PER_SEC: f64 = 0.000_001;
pub const MAX_PER_SEC: f64 = 1_000_000.0;

/// The replenishment period of a validated rate: one token every period.
fn period(per_sec: f64) -> Duration {
    Duration::from_secs_f64(1.0 / per_sec)
}

/// Why a class's numbers are unusable (§10), if they are.
pub(crate) fn class_problem(c: RateClassConfig) -> Option<String> {
    if !c.per_sec.is_finite() {
        return Some("per_sec must be a finite number".to_string());
    }
    if !(MIN_PER_SEC..=MAX_PER_SEC).contains(&c.per_sec) {
        return Some(format!("per_sec = {} is outside {MIN_PER_SEC}..={MAX_PER_SEC}", c.per_sec));
    }
    if c.burst < 1 {
        return Some("burst must be at least 1".to_string());
    }
    // governor multiplies the period by burst - 1 without overflow checks.
    let period_ns = period(c.per_sec).as_nanos();
    if period_ns == 0 || period_ns.saturating_mul(u128::from(c.burst - 1)) > u128::from(u64::MAX) {
        return Some(format!("per_sec = {} with burst = {} overflows the bucket arithmetic", c.per_sec, c.burst));
    }
    None
}

/// Every problem in `[rate_limits]` (§10).
pub fn problems(cfg: &RateLimitsConfig, out: &mut Vec<String>) {
    for (name, class) in cfg.classes() {
        if let Some(p) = class_problem(class) {
            out.push(format!("rate_limits.{name}: {p}"));
        }
    }
    if !(1..=MAX_RAISED_FACTOR).contains(&cfg.raised_factor) {
        out.push(format!("rate_limits.raised_factor = {} is outside 1..={MAX_RAISED_FACTOR}", cfg.raised_factor));
    }
    for (nsid, family) in &cfg.endpoint_class {
        let Some(served) = SERVED.iter().find(|s| s.nsid == nsid) else {
            out.push(format!(
                "rate_limits.endpoint_class: {nsid:?} is not an XRPC method this AppView serves (deferrals, the fallback, _health and did.json are fixed at anon_read)"
            ));
            continue;
        };
        match Family::parse(family) {
            None => out.push(format!("rate_limits.endpoint_class[{nsid}]: {family:?} is not a class family")),
            Some(f) if served.anonymous && !f.serves_anonymous() => out.push(format!(
                "rate_limits.endpoint_class[{nsid}]: {family:?} is keyed by DID, and this endpoint accepts anonymous calls"
            )),
            Some(_) => {}
        }
    }
    // A call that costs more than its bucket's burst could never succeed.
    for &(nsid, n) in COSTS {
        let family = cfg
            .endpoint_class
            .get(nsid)
            .and_then(|f| Family::parse(f))
            .or_else(|| SERVED.iter().find(|s| s.nsid == nsid).map(|s| s.family))
            .unwrap_or(Family::Read);
        let class = authenticated_class(family);
        if class.config(cfg).burst < n {
            out.push(format!("rate_limits: {nsid} costs {n} tokens, more than its class's burst"));
        }
    }
}

fn limiter(class: RateClassConfig) -> DefaultKeyedRateLimiter<String> {
    let q = Quota::with_period(period(class.per_sec))
        .unwrap_or_else(|| Quota::per_second(NonZeroU32::MIN))
        .allow_burst(NonZeroU32::new(class.burst).unwrap_or(NonZeroU32::MIN));
    RateLimiter::keyed(q)
}

/// The largest `rate_limits.raised_factor`.
pub const MAX_RAISED_FACTOR: u32 = 1000;

/// A class's numbers times `factor`: the rate capped at [`MAX_PER_SEC`],
/// the burst at `u32::MAX`. Numbers that would not make a bucket keep the
/// class's own.
fn raised_class(class: RateClassConfig, factor: u32) -> RateClassConfig {
    let raised = RateClassConfig::new((class.per_sec * f64::from(factor)).min(MAX_PER_SEC), class.burst.saturating_mul(factor));
    if class_problem(raised).is_some() { class } else { raised }
}

/// Take `n` tokens for `key` from `bucket`.
fn take(bucket: &DefaultKeyedRateLimiter<String>, key: &str, n: u32) -> Result<(), Limited> {
    let limited = |wait: Duration| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Limited {
            reset_epoch_secs: (now + wait + Duration::from_millis(999)).as_secs(),
        }
    };
    match bucket.check_key_n(&key.to_string(), NonZeroU32::new(n).unwrap_or(NonZeroU32::MIN)) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(not_until)) => Err(limited(not_until.wait_time_from(DefaultClock::default().now()))),
        Err(_) => Err(limited(Duration::from_secs(1))),
    }
}

/// The raised buckets for one factor.
struct RaisedBuckets {
    factor: u32,
    /// Empty at factor 1: a raised account then uses the usual buckets.
    buckets: HashMap<Class, DefaultKeyedRateLimiter<String>>,
}

impl RaisedBuckets {
    fn new(cfg: &RateLimitsConfig, factor: u32) -> Self {
        let buckets = if factor > 1 { Class::RAISABLE.into_iter().map(|c| (c, limiter(raised_class(c.config(cfg), factor)))).collect() } else { HashMap::new() };
        Self { factor, buckets }
    }
}

/// The operator's raised limits: the accounts on the raised list and the
/// factor their DID-keyed buckets are multiplied by. Shared by the limiter
/// and the admin executor, which swaps in the list after an add or a
/// remove and the factor after a save, so both apply without a restart.
/// Cheap to clone.
#[derive(Clone)]
pub struct Raised {
    /// The class numbers the raised buckets are built from.
    cfg: Arc<RateLimitsConfig>,
    dids: Arc<ArcSwap<HashSet<String>>>,
    buckets: Arc<ArcSwap<RaisedBuckets>>,
}

impl Raised {
    /// No account raised yet; the factor `rate_limits.raised_factor`.
    #[must_use]
    pub fn new(cfg: &RateLimitsConfig) -> Self {
        Self {
            cfg: Arc::new(cfg.clone()),
            dids: Arc::new(ArcSwap::from_pointee(HashSet::new())),
            buckets: Arc::new(ArcSwap::from_pointee(RaisedBuckets::new(cfg, cfg.raised_factor))),
        }
    }

    /// The factor in force.
    #[must_use]
    pub fn factor(&self) -> u32 {
        self.buckets.load().factor
    }

    /// Use `factor` from now on. A new factor starts the raised buckets
    /// afresh; the same one keeps them.
    pub fn set_factor(&self, factor: u32) {
        let factor = factor.clamp(1, MAX_RAISED_FACTOR);
        if factor != self.factor() {
            self.buckets.store(Arc::new(RaisedBuckets::new(&self.cfg, factor)));
        }
    }

    /// Whether `did` is on the raised list.
    #[must_use]
    pub fn contains(&self, did: &str) -> bool {
        self.dids.load().contains(did)
    }

    /// The raised list from now on.
    pub fn set_dids(&self, dids: impl IntoIterator<Item = String>) {
        self.dids.store(Arc::new(dids.into_iter().collect()));
    }

    /// Read the raised list from the database into memory.
    ///
    /// # Errors
    ///
    /// Database errors; the list in memory is then unchanged.
    pub async fn reload(&self, pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
        self.set_dids(list(pool).await?);
        Ok(())
    }

    /// Take `n` tokens for `key` from `did`'s raised bucket in `class`:
    /// `None` when `did` is not raised, the factor is 1, or `class` is not
    /// raised.
    fn take(&self, class: Class, did: &str, key: &str, n: u32) -> Option<Result<(), Limited>> {
        if !self.contains(did) {
            return None;
        }
        let buckets = self.buckets.load();
        Some(take(buckets.buckets.get(&class)?, key, n))
    }

    fn housekeep(&self) {
        for bucket in self.buckets.load().buckets.values() {
            bucket.retain_recent();
            bucket.shrink_to_fit();
        }
    }
}

/// The raised list's DIDs, oldest first.
///
/// # Errors
///
/// Database errors.
pub async fn list(pool: &sqlx::PgPool) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT did FROM rate_limits_raised ORDER BY added_at, did").fetch_all(pool).await
}

/// Put `did` on the raised list; whether it was not on it.
///
/// # Errors
///
/// Database errors.
pub async fn raise(pool: &sqlx::PgPool, did: &str, by: &str) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("INSERT INTO rate_limits_raised (did, added_by) VALUES ($1, $2) ON CONFLICT (did) DO NOTHING").bind(did).bind(by).execute(pool).await?;
    Ok(r.rows_affected() > 0)
}

/// Take `did` off the raised list; whether it was on it.
///
/// # Errors
///
/// Database errors.
pub async fn lower(pool: &sqlx::PgPool, did: &str) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("DELETE FROM rate_limits_raised WHERE did = $1").bind(did).execute(pool).await?;
    Ok(r.rows_affected() > 0)
}

/// A rejection: the epoch second at which a retry may succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limited {
    pub reset_epoch_secs: u64,
}

impl Limited {
    /// `Retry-After` for this rejection, from the epoch second `now`: the
    /// seconds left to the reset, at least 1.
    #[must_use]
    pub fn retry_after_secs(&self, now: u64) -> u64 {
        self.reset_epoch_secs.saturating_sub(now).max(1)
    }
}

/// `Retry-After` for a wait: whole seconds, rounded up, at least 1. Every
/// `429` names one (the admin UI's limits included).
#[must_use]
pub fn retry_after_secs(wait: Duration) -> u64 {
    (wait.as_secs() + u64::from(wait.subsec_nanos() > 0)).max(1)
}

/// `Retry-After` for a `governor` refusal, measured now.
#[must_use]
pub fn retry_after_of(not_until: &governor::NotUntil<<DefaultClock as Clock>::Instant>) -> u64 {
    retry_after_secs(not_until.wait_time_from(DefaultClock::default().now()))
}

/// All buckets. Cheap to clone.
#[derive(Clone)]
pub struct RateLimits {
    buckets: Arc<HashMap<Class, DefaultKeyedRateLimiter<String>>>,
    /// The family of each served method: the compiled default, or the
    /// operator's `endpoint_class` override.
    families: Arc<HashMap<String, Family>>,
    /// The pre-auth backstop (design-v3 §II-8.3); `None` charges every
    /// request to its IP key (tests).
    backstop: Option<Backstop>,
    /// The raised accounts and their buckets.
    raised: Raised,
}

impl Default for RateLimits {
    fn default() -> Self {
        Self::new()
    }
}

impl RateLimits {
    /// The default rates.
    #[must_use]
    pub fn new() -> Self {
        Self::from_config(&RateLimitsConfig::default())
    }

    /// Buckets and families from a validated `[rate_limits]`, with no
    /// account raised.
    #[must_use]
    pub fn from_config(cfg: &RateLimitsConfig) -> Self {
        let buckets = Class::ALL.into_iter().map(|c| (c, limiter(c.config(cfg)))).collect();
        let mut families: HashMap<String, Family> = SERVED.iter().map(|s| (s.nsid.to_string(), s.family)).collect();
        for (nsid, family) in &cfg.endpoint_class {
            if let Some(f) = Family::parse(family) {
                families.insert(nsid.clone(), f);
            }
        }
        Self {
            buckets: Arc::new(buckets),
            families: Arc::new(families),
            backstop: None,
            raised: Raised::new(cfg),
        }
    }

    /// Select each request's charge key with `backstop`.
    #[must_use]
    pub fn with_backstop(mut self, backstop: Backstop) -> Self {
        self.backstop = Some(backstop);
        self
    }

    /// Share `raised`, which the admin executor changes. Its raised
    /// buckets are built from the configuration it was made with, which
    /// should be this limiter's.
    #[must_use]
    pub fn with_raised(mut self, raised: Raised) -> Self {
        self.raised = raised;
        self
    }

    #[must_use]
    pub fn backstop(&self) -> Option<&Backstop> {
        self.backstop.as_ref()
    }

    /// The raised accounts and factor.
    #[must_use]
    pub fn raised(&self) -> &Raised {
        &self.raised
    }

    /// Take one token for `key` in `class`.
    ///
    /// # Errors
    ///
    /// [`Limited`] when the bucket is empty.
    pub fn check(&self, class: Class, key: &str) -> Result<(), Limited> {
        self.check_n(class, key, 1)
    }

    /// Take `n` tokens for `key` in `class` at once.
    ///
    /// # Errors
    ///
    /// [`Limited`] when the bucket holds fewer than `n`, or can never hold
    /// them (more than its burst; validation refuses such a config).
    pub fn check_n(&self, class: Class, key: &str, n: u32) -> Result<(), Limited> {
        let Some(bucket) = self.buckets.get(&class) else {
            return Ok(());
        };
        take(bucket, key, n)
    }

    /// Take `n` tokens for `key`, which belongs to `did`, in `class`: from
    /// the raised bucket when `did` is raised and `class` is raisable,
    /// else as [`RateLimits::check_n`].
    fn check_did(&self, class: Class, did: &str, key: &str, n: u32) -> Result<(), Limited> {
        self.raised.take(class, did, key, n).unwrap_or_else(|| self.check_n(class, key, n))
    }

    /// Per-IP check (anonymous reads, global backstop).
    ///
    /// # Errors
    ///
    /// [`Limited`] when the bucket is empty.
    pub fn check_ip(&self, class: Class, ip: IpAddr) -> Result<(), Limited> {
        self.check(class, &ip_key(ip).to_string())
    }

    /// The family a method is charged to: its entry in the served table,
    /// which carries any `endpoint_class` override, else `default`.
    #[must_use]
    pub fn family(&self, method: &str, default: Family) -> Family {
        self.families.get(method).copied().unwrap_or(default)
    }

    /// Charge one request of `method` to its family (§10 "Class families"):
    /// the DID-keyed member for an authenticated caller, the IP-keyed one
    /// for an anonymous caller. `resolve` is keyed by IP and has one bucket
    /// per endpoint. A raised caller's DID-keyed charge goes to its raised
    /// bucket.
    ///
    /// # Errors
    ///
    /// [`Limited`] when the bucket is empty.
    pub fn charge(&self, method: &str, default: Family, did: Option<&str>, ip: IpAddr) -> Result<(), Limited> {
        match (self.family(method, default), did) {
            (Family::Resolve, _) => self.check(Class::Resolve, &format!("{method}|{}", ip_key(ip))),
            (Family::Search, None) => self.check_ip(Class::SearchAnon, ip),
            (Family::Plural, None) => self.check_ip(Class::PluralAnon, ip),
            // An authenticated call takes its method's cost ([`COSTS`]).
            (family, Some(did)) => self.check_did(authenticated_class(family), did, did, cost(method)),
            // An anonymous read. A DID-keyed family never reaches here with
            // no caller: validation keeps it off endpoints that accept
            // anonymous calls, and its handlers authenticate first.
            (_, None) => self.check_ip(Class::AnonRead, ip),
        }
    }

    /// Charge one call to proxied service `service` (design-v3 §6.7.6.2):
    /// `service_proxy_member` for a ready member, `service_proxy_ip` for
    /// everyone else, one bucket per service and key. `key` is the key the
    /// backstop selected, never a DID verified later. A raised member's
    /// charge goes to its raised bucket.
    ///
    /// # Errors
    ///
    /// [`Limited`] when the bucket is empty.
    pub fn charge_service(&self, service: &str, key: &ChargeKey) -> Result<(), Limited> {
        match key {
            ChargeKey::Member(did) => self.check_did(Class::ServiceProxyMember, did, &format!("{service}|{did}"), 1),
            ChargeKey::Ip(ip) => self.check(Class::ServiceProxyIp, &format!("{service}|{ip}")),
        }
    }

    /// Drop idle keys every minute so memory stays bounded.
    #[must_use]
    pub fn spawn_housekeeping(&self) -> JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            loop {
                tick.tick().await;
                for bucket in this.buckets.values() {
                    bucket.retain_recent();
                    bucket.shrink_to_fit();
                }
                this.raised.housekeep();
            }
        })
    }
}

/// The client IP (§7.4): the TCP peer, or the last `X-Forwarded-For`
/// element when the peer is the trusted proxy (Caddy's fixed address).
#[must_use]
pub fn client_ip(peer: IpAddr, xff: Option<&str>, trusted_proxy: IpAddr) -> IpAddr {
    if peer != trusted_proxy {
        return peer;
    }
    xff.and_then(|v| v.rsplit(',').next())
        .and_then(|last| last.trim().parse().ok())
        .unwrap_or(peer)
}

/// The key an address is charged under (design-v3 §II-8.3 item 3): an IPv4
/// address, or an IPv6 `/64`, since one subscriber holds a whole `/64`.
#[must_use]
pub fn ip_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or_else(
            || IpAddr::V6(Ipv6Addr::from(u128::from(v6) & !u128::from(u64::MAX))),
            IpAddr::V4,
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn retry_after_rounds_up_and_is_at_least_one() {
        assert_eq!(retry_after_secs(Duration::ZERO), 1);
        assert_eq!(retry_after_secs(Duration::from_millis(1)), 1);
        assert_eq!(retry_after_secs(Duration::from_secs(1)), 1);
        assert_eq!(retry_after_secs(Duration::from_millis(1001)), 2);
        assert_eq!(retry_after_secs(Duration::from_secs(12)), 12);
    }

    #[test]
    fn per_ip_and_per_did_buckets_are_independent() {
        let limits = RateLimits::new();
        let ip: IpAddr = "203.0.113.7".parse().expect("ip");
        let other: IpAddr = "203.0.113.8".parse().expect("ip");
        // Anonymous reads: burst 60 per IP, then limited.
        for _ in 0..60 {
            limits.check_ip(Class::AnonRead, ip).expect("within burst");
        }
        let limited = limits.check_ip(Class::AnonRead, ip).expect_err("limited");
        assert!(limited.reset_epoch_secs >= SystemTime::now().duration_since(UNIX_EPOCH).expect("time").as_secs());
        limits.check_ip(Class::AnonRead, other).expect("another IP has its own bucket");

        // Per-DID classes do not share the IP buckets.
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        for _ in 0..20 {
            limits.check(Class::Write, did).expect("write burst 20");
        }
        assert!(limits.check(Class::Write, did).is_err());
        for _ in 0..120 {
            limits.check(Class::AuthRead, did).expect("read burst 120");
        }
        assert!(limits.check(Class::AuthRead, did).is_err());
        limits.check(Class::AuthRead, "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb").expect("another DID");
    }

    /// The last `X-Forwarded-For` element, and only from the trusted proxy.
    /// Behind a CDN that element is the CDN's edge unless Caddy overwrites
    /// the header with the real client (`header_up X-Forwarded-For
    /// {client_ip}` with `trusted_proxies` and `client_ip_headers`, in every
    /// `reverse_proxy` block; `docs/operations.md`): every per-address rule,
    /// the public page's included, keys on this address.
    #[test]
    fn xff_only_from_the_trusted_proxy() {
        let caddy: IpAddr = "172.30.0.10".parse().expect("ip");
        let peer: IpAddr = "172.30.0.1".parse().expect("ip");
        assert_eq!(client_ip(peer, Some("1.2.3.4"), caddy), peer);
        assert_eq!(client_ip(caddy, Some("9.9.9.9, 1.2.3.4"), caddy), "1.2.3.4".parse::<IpAddr>().expect("ip"));
        assert_eq!(client_ip(caddy, Some("garbage"), caddy), caddy);
        assert_eq!(client_ip(caddy, None, caddy), caddy);
    }

    #[test]
    fn ipv6_is_keyed_by_its_64() {
        let key = |s: &str| ip_key(s.parse().expect("ip"));
        assert_eq!(key("203.0.113.7"), key("203.0.113.7"));
        assert_ne!(key("203.0.113.7"), key("203.0.113.8"));
        assert_eq!(key("2001:db8:1:2:aaaa::1"), "2001:db8:1:2::".parse::<IpAddr>().expect("ip"));
        assert_eq!(key("2001:db8:1:2:aaaa::1"), key("2001:db8:1:2:ffff:ffff:ffff:ffff"));
        assert_ne!(key("2001:db8:1:2::1"), key("2001:db8:1:3::1"));
        assert_eq!(key("::ffff:203.0.113.7"), key("203.0.113.7"));

        // One /64 shares an anonymous bucket.
        let limits = RateLimits::new();
        for i in 0..60 {
            let ip: IpAddr = format!("2001:db8:1:2::{i:x}").parse().expect("ip");
            limits.check_ip(Class::AnonRead, ip).expect("within burst");
        }
        assert!(limits.check_ip(Class::AnonRead, "2001:db8:1:2::ffff".parse().expect("ip")).is_err());
        limits.check_ip(Class::AnonRead, "2001:db8:1:3::1".parse().expect("ip")).expect("another /64");
    }

    fn check(toml: &str) -> Vec<String> {
        let cfg = crate::config::FileConfig::parse(toml).expect("parse");
        let mut out = Vec::new();
        problems(&cfg.rate_limits, &mut out);
        out
    }

    /// Private posting §4.17: a private search page takes 5 tokens of the
    /// `private` bucket, and a burst below that is refused at load.
    #[test]
    fn a_private_search_takes_five_tokens() {
        const SEARCH: &str = "app.nearhorizon.private.searchPosts";
        let limits = RateLimits::new();
        let ip: IpAddr = "203.0.113.7".parse().expect("ip");
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!((cost(SEARCH), cost("app.nearhorizon.private.getPosts")), (5, 1));
        for _ in 0..4 {
            limits.charge(SEARCH, Family::Private, Some(did), ip).expect("burst 20 holds four");
        }
        assert!(limits.charge(SEARCH, Family::Private, Some(did), ip).is_err());
        limits.charge(SEARCH, Family::Private, Some("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"), ip).expect("another DID");
        assert!(check("[rate_limits.private]\nper_sec = 10.0\nburst = 4\n").iter().any(|p| p.contains("costs 5 tokens")));
        assert!(check("[rate_limits.private]\nper_sec = 10.0\nburst = 5\n").is_empty());
    }

    #[test]
    fn served_table_is_well_formed() {
        let unique: BTreeSet<&str> = SERVED.iter().map(|s| s.nsid).collect();
        assert_eq!(unique.len(), SERVED.len());
        for s in SERVED {
            assert!(kryphocron_lexicons::Nsid::new(s.nsid).is_ok(), "{}", s.nsid);
            // No served method is also a deferral (§6.6).
            assert!(crate::honest_501::find(s.nsid).is_none(), "{}", s.nsid);
            // An endpoint that accepts anonymous calls is in a family that
            // can charge one.
            assert!(!s.anonymous || s.family.serves_anonymous(), "{}", s.nsid);
        }
    }

    #[test]
    fn class_numbers_are_validated() {
        assert!(check("").is_empty());
        assert!(check("[rate_limits.write]\nper_sec = 0.5\nburst = 3\n").is_empty());
        let one = |toml: &str, needle: &str| {
            let out = check(toml);
            assert!(out.iter().any(|p| p.contains(needle)), "{needle:?} not in {out:?}");
        };
        one("[rate_limits.write]\nper_sec = nan\nburst = 3\n", "rate_limits.write: per_sec must be a finite number");
        one("[rate_limits.global]\nper_sec = inf\nburst = 3\n", "finite");
        one("[rate_limits.write]\nper_sec = 0.0\nburst = 3\n", "outside");
        one("[rate_limits.write]\nper_sec = 0.0000001\nburst = 3\n", "outside");
        one("[rate_limits.write]\nper_sec = 2000000.0\nburst = 3\n", "outside");
        one("[rate_limits.write]\nper_sec = -1.0\nburst = 3\n", "outside");
        one("[rate_limits.write]\nper_sec = 5.0\nburst = 0\n", "burst must be at least 1");
        one("[rate_limits.write]\nper_sec = 0.000001\nburst = 4000000000\n", "overflows");
        // A class table gives both keys.
        assert!(crate::config::FileConfig::parse("[rate_limits.write]\nper_sec = 5.0\n").is_err());
    }

    #[test]
    fn endpoint_overrides_are_validated() {
        let one = |toml: &str, needle: &str| {
            let out = check(toml);
            assert!(out.iter().any(|p| p.contains(needle)), "{needle:?} not in {out:?}");
        };
        assert!(check("[rate_limits.endpoint_class]\n\"app.bsky.feed.getTimeline\" = \"search\"\n").is_empty());
        assert!(check("[rate_limits.endpoint_class]\n\"app.bsky.feed.getTimeline\" = \"write\"\n").is_empty());
        one("[rate_limits.endpoint_class]\n\"app.bsky.feed.getTimeline\" = \"fast\"\n", "is not a class family");
        one("[rate_limits.endpoint_class]\n\"app.example.nope\" = \"read\"\n", "not an XRPC method");
        // Deferrals are fixed at anon_read.
        one("[rate_limits.endpoint_class]\n\"app.bsky.feed.getFeed\" = \"read\"\n", "not an XRPC method");
        // A DID-keyed family cannot take an endpoint that allows anonymous calls.
        one("[rate_limits.endpoint_class]\n\"app.bsky.feed.getPosts\" = \"write\"\n", "keyed by DID");
        one("[rate_limits.endpoint_class]\n\"app.bsky.actor.getProfile\" = \"private\"\n", "keyed by DID");
        assert!(check("[rate_limits.endpoint_class]\n\"app.bsky.feed.getPosts\" = \"resolve\"\n").is_empty());
    }

    /// Take tokens from `charge` until refused; how many it gave.
    fn taken(limits: &RateLimits, method: &str, family: Family, did: Option<&str>, ip: IpAddr) -> u32 {
        let mut n = 0;
        while limits.charge(method, family, did, ip).is_ok() {
            n += 1;
            assert!(n <= 100_000, "never refused");
        }
        n
    }

    /// A raised DID gets the factor times the burst in a DID-keyed class
    /// (the `private` reads, cost 1, and search, cost 5); an unlisted one
    /// the class's own. The list and the factor apply as they are set, and
    /// a DID taken off is back on the usual bucket.
    #[test]
    fn a_raised_did_gets_the_factor_times_the_burst() {
        let ip: IpAddr = "203.0.113.7".parse().expect("ip");
        let raised = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let plain = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        let cfg = RateLimitsConfig { private: RateClassConfig::new(0.001, 20), write: RateClassConfig::new(0.001, 4), ..RateLimitsConfig::default() };
        assert_eq!(cfg.raised_factor, 10, "the default factor");
        let limits = RateLimits::from_config(&cfg);
        let shared = limits.raised().clone();
        shared.set_dids([raised.to_string()]);
        assert!(limits.raised().contains(raised) && !limits.raised().contains(plain), "one list, shared");
        let get_posts = "app.nearhorizon.private.getPosts";
        assert_eq!(taken(&limits, get_posts, Family::Private, Some(raised), ip), 200);
        assert_eq!(taken(&limits, get_posts, Family::Private, Some(plain), ip), 20);
        assert_eq!(taken(&limits, "app.example.change", Family::Write, Some(raised), ip), 40, "write: burst 4 times 10");
        // A new factor applies at once, with fresh raised buckets.
        shared.set_factor(3);
        assert_eq!(limits.raised().factor(), 3);
        assert_eq!(taken(&limits, "app.nearhorizon.private.searchPosts", Family::Private, Some(raised), ip), 12, "60 tokens, 5 a search");
        // Factor 1: the usual bucket, the class's own burst.
        shared.set_factor(1);
        assert_eq!(taken(&limits, get_posts, Family::Private, Some(raised), ip), 20);
        // Taken off the list: the usual bucket, whatever the factor.
        shared.set_factor(10);
        shared.set_dids(Vec::new());
        assert_eq!(taken(&limits, get_posts, Family::Private, Some(raised), ip), 0);
        let another = "did:plc:cccccccccccccccccccccccc";
        shared.set_dids([another.to_string()]);
        assert_eq!(taken(&limits, get_posts, Family::Private, Some(another), ip), 200, "added later, raised at once");
    }

    /// The IP-keyed classes, the global backstop and `moderation` are the
    /// same for a raised account.
    #[test]
    fn ip_keyed_classes_global_and_moderation_are_not_raised() {
        let ip: IpAddr = "203.0.113.7".parse().expect("ip");
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let cfg = RateLimitsConfig {
            anon_read: RateClassConfig::new(0.001, 6),
            resolve: RateClassConfig::new(0.001, 5),
            global: RateClassConfig::new(0.001, 7),
            moderation: RateClassConfig::new(0.001, 8),
            service_proxy_ip: RateClassConfig::new(0.001, 3),
            service_proxy_member: RateClassConfig::new(0.001, 2),
            ..RateLimitsConfig::default()
        };
        let limits = RateLimits::from_config(&cfg);
        limits.raised().set_dids([did.to_string()]);
        assert_eq!(taken(&limits, "app.bsky.feed.getPosts", Family::Read, None, ip), 6, "anon_read by IP");
        assert_eq!(taken(&limits, "com.atproto.identity.resolveHandle", Family::Resolve, Some(did), ip), 5, "resolve by IP, signed in or not");
        assert_eq!(taken(&limits, "tools.cairn.appview.getMemberships", Family::Moderation, Some(did), ip), 8, "moderation");
        let mut global = 0;
        while limits.check(Class::Global, did).is_ok() {
            global += 1;
        }
        assert_eq!(global, 7, "the backstop keyed by a member's DID");
        let mut by_ip = 0;
        while limits.charge_service("push", &ChargeKey::Ip(ip_key(ip))).is_ok() {
            by_ip += 1;
        }
        assert_eq!(by_ip, 3, "service_proxy_ip");
        // A raised member's proxied calls are DID-keyed, so raised.
        let mut member = 0;
        while limits.charge_service("push", &ChargeKey::Member(did.into())).is_ok() {
            member += 1;
        }
        assert_eq!(member, 20, "service_proxy_member: burst 2 times 10");
        assert!(check("[rate_limits]\nraised_factor = 0\n").iter().any(|p| p.contains("raised_factor")));
        assert!(check("[rate_limits]\nraised_factor = 1001\n").iter().any(|p| p.contains("raised_factor")));
        assert!(check("[rate_limits]\nraised_factor = 1000\n").is_empty());
    }

    #[test]
    fn charging_follows_the_family_and_overrides() {
        let ip: IpAddr = "203.0.113.7".parse().expect("ip");
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let cfg = crate::config::FileConfig::parse(concat!(
            "[rate_limits.search_auth]\nper_sec = 1.0\nburst = 2\n",
            "[rate_limits.auth_read]\nper_sec = 1.0\nburst = 5\n",
            "[rate_limits.resolve]\nper_sec = 1.0\nburst = 1\n",
            "[rate_limits.endpoint_class]\n\"app.bsky.feed.getTimeline\" = \"search\"\n",
        ))
        .expect("parse");
        let limits = RateLimits::from_config(&cfg.rate_limits);

        // B-64: the overridden endpoint exhausts search_auth, not auth_read.
        let timeline = "app.bsky.feed.getTimeline";
        for _ in 0..2 {
            limits.charge(timeline, Family::Read, Some(did), ip).expect("search_auth burst 2");
        }
        assert!(limits.charge(timeline, Family::Read, Some(did), ip).is_err());
        // auth_read is untouched: another read endpoint still has its burst.
        for _ in 0..5 {
            limits.charge("app.bsky.feed.getPosts", Family::Read, Some(did), ip).expect("auth_read burst 5");
        }
        assert!(limits.charge("app.bsky.feed.getPosts", Family::Read, Some(did), ip).is_err());
        // The same endpoint, anonymous, is charged by IP to anon_read.
        limits.charge("app.bsky.feed.getPosts", Family::Read, None, ip).expect("anon_read");

        // Search by default; an unknown method takes the caller's default.
        assert_eq!(limits.family("app.bsky.actor.searchActors", Family::Read), Family::Search);
        assert_eq!(limits.family("app.example.unknown", Family::Write), Family::Write);

        // resolve: one bucket per endpoint and IP.
        let resolve = "app.nearhorizon.constellation.resolveDid";
        limits.charge(resolve, Family::Resolve, None, ip).expect("burst 1");
        assert!(limits.charge(resolve, Family::Resolve, None, ip).is_err());
        limits.charge("app.example.other", Family::Resolve, None, ip).expect("another endpoint's bucket");
    }
}
