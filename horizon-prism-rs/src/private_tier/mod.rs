//! The private tier (design-v2 §3.2, §4.5, §6.3, §6.4, §7.2, §7.9): the only
//! module that decodes private content, and beside `private_contract`'s few
//! statements the only one that touches the private tables.
//!
//! - Internals (`schema`, `oracle`, `pipeline`, `emit`) are private to this
//!   module; their items are `pub(super)`, so nothing outside `private_tier`
//!   can name a private-table query, a `RecordAuthz` or a `PrivateEmit`.
//! - The `pub(crate)` surface is `ingest`, `readiness`, `owners`, `handlers`,
//!   `retention` and `stats` (the admin stats page's labels and counts). The
//!   public side reaches ingest, readiness, owner and purge operations
//!   through `private_contract`'s [`PrivateTier`], whose concrete
//!   implementation is [`KryphocronPrivateTier`].
//! - Content-returning queries take `&RecordAuthz` only (no URI parameter),
//!   and a private row reaches a response only as a `PrivateEmit` built from
//!   the same witness.
//!
//! Sealed: outside this module, neither the content queries nor the
//! witness nor the emit types can be named. (The first example compiles, so
//! the others don't fail for a wrong path to this module.)
//!
//! ```
//! use horizon_prism_rs::private_tier::KryphocronPrivateTier;
//! ```
//!
//! ```compile_fail
//! use horizon_prism_rs::private_tier::schema::snapshot;
//! ```
//!
//! ```compile_fail
//! use horizon_prism_rs::private_tier::pipeline::RecordAuthz;
//! ```
//!
//! ```compile_fail
//! use horizon_prism_rs::private_tier::emit::PrivateEmit;
//! ```

mod appearance;
pub(crate) mod audiences;
mod clear_fields;
mod content;
mod cursor;
mod emit;
pub(crate) mod fanout;
mod farsight_gate;
pub(crate) mod gauges;
pub(crate) mod handlers;
pub(crate) mod ingest;
mod media;
pub(crate) mod moderation;
mod oracle;
pub(crate) mod owners;
pub mod poll_notices;
pub mod polls;
pub(crate) mod push;
mod pipeline;
pub(crate) mod readiness;
pub(crate) mod retention;
pub(crate) mod root_gates;
mod schema;
mod stages;
pub(crate) mod stats;
pub(crate) mod umbrae;
pub mod umbrae_bans;
pub(crate) mod value;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};

use crate::aggregations::ScopeState;
use crate::firehose::writer::{RawOp, WriteSource};
use crate::moderation::takedowns::Cleared;
pub use crate::private_contract::{Applied, DisabledPrivateTier, IngestError, METRIC_PRIVATE_SKIPPED, PrivateDelete, PrivateOp, PrivateTier, PublicNotify, QuoteRef};

/// Whether a private post's first store queues its subscribed-post fan-out
/// (private-activity-subs design §5.1): every source but backfill, for a
/// post whose `createdAt` is within `max_age` of now. Nothing else is
/// looked at, so the store costs the same whoever subscribes.
#[must_use]
pub fn fans_out(source: WriteSource, created_at: DateTime<Utc>, max_age: chrono::Duration) -> bool {
    !matches!(source, WriteSource::Backfill | WriteSource::Crawl) && Utc::now().signed_duration_since(created_at) <= max_age
}

/// Whether a public record's write notifies (private posting §4.8, C-11): a
/// live firehose write always does; any other source (backfill, catch-up,
/// `requestRecord`, dead-letter replay) only for a record created within
/// `max_age`.
#[must_use]
pub fn notifies(source: WriteSource, created_at: DateTime<Utc>, max_age: chrono::Duration) -> bool {
    source == WriteSource::Firehose || (source != WriteSource::Crawl && Utc::now().signed_duration_since(created_at) <= max_age)
}

/// Whether a private post's write notifies (private-embeds design §6 rule
/// 1): a live firehose **create** at any age; every other write, a live
/// update included, only for a post created within `max_age`. A PDS
/// rewriting its old posts so notifies no one again.
#[must_use]
pub fn notifies_post(source: WriteSource, created: bool, created_at: DateTime<Utc>, max_age: chrono::Duration) -> bool {
    (source == WriteSource::Firehose && created) || (source != WriteSource::Crawl && Utc::now().signed_duration_since(created_at) <= max_age)
}

/// The `features` strings `app.nearhorizon.actor.getMembership` lists
/// (private posting §4.1): one per private family this build serves. Each
/// slice appends its own string when it ships, in the order of §4.1's table.
pub const FEATURES: &[&str] = &[
    // The private read methods (served before S1).
    "private",
    // P-1 and P-3 fields on views (S2).
    "private.embeds",
    // P-8 bookmarks and `viewer.bookmarked` (S3).
    "private.bookmarks",
    // P-18 threadgates and postgates on private posts (S4).
    "private.gates",
    // P-2 counts and viewer state, P-5 likes, reposts, quotes and repost
    // reasons, P-16 thread mutes (S5).
    "private.interactions",
    // P-9 private notifications (S6).
    "private.notifications",
    // P-11 `requestRecord` catch-up and `caughtUp` (S7).
    "private.freshIndex",
    // P-17 sealed cursors, P-20 `filter`, P-6/P-14 `getReplies` (S8).
    "private.paging",
    // Rule 4's anchored walk (S0, listed from S1; the read rule of S12
    // since).
    "private.crossPdsReplies",
    // P-4 the `following` audience mode (S10).
    "private.following",
    // P-7 `searchPosts`, a bounded scan at query time (S11).
    "private.search",
    // P-21 to P-23: a reply is read by its thread root's (or branch root's)
    // current audience, walked up to `private_read.max_chain` rows; paged
    // reads capped at twice their limit (S12).
    "private.threadAudience",
    // P-30 posts_with_media and posts_with_video on getAuthorFeed
    // (private-media-filters design).
    "private.mediaFilters",
    // get/putNotificationPreferences, honoured by listNotifications and
    // getUnreadCount (private notification preferences design).
    "private.notificationPreferences",
    // `getUnreadCount {reasons}` (fast-reads design §5.2 B-1, F-E).
    "private.unreadReasons",
    // `reply {root, parent}` on getTimeline and getAuthorFeed items
    // (fast-reads design §5.2 B-2, F-F).
    "private.replyContext",
    // `reasonSubjectPost` on listNotifications items (fast-reads design
    // §5.2 B-3, F-G).
    "private.notificationSubjects",
    // `notServed` on the author's own private post views (not-served-reason
    // design, K6-L3).
    "private.notServed",
    // `degraded`, `retryAfter` and `unavailable` on the listed responses,
    // `getPostThread`'s `503 Unavailable` and `#viewUnavailable` quotes
    // (degraded-mode design §3.2–§3.4).
    "private.degraded",
    // `503 Reindexing` for a member re-indexed after the first time, and
    // getMembership's `reindexing` (degraded-mode design §3.5).
    "private.reindexing",
    // Members' list blocks of moderation lists count wherever the private
    // read rule tests a block, both ways (private-blocks design).
    "private.listBlocks",
    // `putActivitySubscription`, `listActivitySubscriptions`,
    // `subscribed-post` notifications after commit with audience narrowing,
    // and the `subscribedPost` preference (private-activity-subs design).
    "private.activitySubscriptions",
    // A public thread root's threadgate hides the private replies its
    // hiddenReplies lists from getPostThread and getReplies
    // (public-root-gates design).
    "private.publicRootGates",
    // get/putAppearance: a member's appearance choice and value (private-appearance design).
    "private.appearance",
    // includeRetained, retainedUntil and releaseAppearance: a removed
    // member's appearance kept 7 days (private-appearance amendment 1).
    "private.appearanceRetention",
    // create/update/delete/listAudiences: audiences held by Prism, not ingested from repos (private-audiences design).
    "private.audiences",
    // A kryphocron post's view carries its kryphocron moderation services'
    // labels, other than !takedown, !suspend and !hide, for its readers.
    // Listed by every build that has it, whatever services are configured.
    "private.moderationLabels",
];

/// The private tier.
#[derive(Debug, Clone, Copy, Default)]
pub struct KryphocronPrivateTier;

#[async_trait]
impl PrivateTier for KryphocronPrivateTier {
    fn features(&self) -> &'static [&'static str] {
        FEATURES
    }

    async fn load_owners(&self, pool: &PgPool) -> Result<HashSet<String>, sqlx::Error> {
        owners::load(pool).await
    }

    async fn apply(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        if cleared.uri() != op.uri {
            return Ok(Applied::default());
        }
        ingest::apply(conn, op).await
    }

    async fn delete(
        &self,
        conn: &mut PgConnection,
        uri: &str,
        rev: &str,
        author_in_scope: bool,
        kind: PrivateDelete,
    ) -> Result<Applied, sqlx::Error> {
        ingest::delete(conn, uri, rev, author_in_scope, kind).await
    }

    async fn apply_gate(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        if cleared.uri() != op.uri {
            return Ok(Applied::default());
        }
        ingest::apply_gate(conn, op).await
    }

    async fn apply_root_gate(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        if cleared.uri() != op.uri {
            return Ok(Applied::default());
        }
        ingest::apply_root_gate(conn, op).await
    }

    async fn delete_gate(
        &self,
        conn: &mut PgConnection,
        uri: &str,
        rev: &str,
        author_in_scope: bool,
        takedown: bool,
    ) -> Result<Applied, sqlx::Error> {
        ingest::delete_gate(conn, uri, rev, author_in_scope, takedown).await
    }

    async fn post_rkeys(&self, pool: &PgPool, did: &str) -> Result<HashSet<String>, sqlx::Error> {
        ingest::post_rkeys(pool, did).await
    }

    async fn upsert_quote_ref(&self, conn: &mut PgConnection, quote: &QuoteRef, cleared: Cleared<'_>) -> Result<(), sqlx::Error> {
        if cleared.uri() != quote.uri {
            return Ok(());
        }
        ingest::upsert_quote_ref(conn, quote).await
    }

    async fn delete_quote_ref(&self, conn: &mut PgConnection, uri: &str, rev: &str) -> Result<(), sqlx::Error> {
        ingest::delete_quote_ref(conn, uri, rev).await
    }

    async fn notify_public(&self, conn: &mut PgConnection, n: &PublicNotify, cleared: Cleared<'_>) -> Result<(), sqlx::Error> {
        if cleared.uri() != n.record_uri {
            return Ok(());
        }
        ingest::notify_public(conn, n).await
    }

    async fn delete_notifications(&self, conn: &mut PgConnection, record_uri: &str) -> Result<(), sqlx::Error> {
        ingest::delete_notifications(conn, record_uri).await
    }

    async fn clear_public_record(&self, conn: &mut PgConnection, record_uri: &str) -> Result<(), sqlx::Error> {
        ingest::clear_public_record(conn, record_uri).await
    }

    async fn purge_taken_down_batch(&self, conn: &mut PgConnection, did: &str, limit: i64) -> Result<u64, sqlx::Error> {
        ingest::purge_taken_down(conn, did, limit).await
    }

    async fn clear_all_readiness(&self, conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        readiness::clear_all(conn).await
    }

    async fn clear_owner_readiness(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
        readiness::clear_owner(conn, did).await
    }

    async fn retain_appearance(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
        ingest::retain_appearance(conn, did).await
    }

    async fn mark_owner_ready(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
        readiness::mark_owner_ready(conn, did).await
    }

    async fn owner_ready(&self, conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
        readiness::owner_ready_on(conn, did).await
    }

    async fn local_uris(
        &self,
        conn: &mut PgConnection,
        did: &str,
        nsid: &str,
        below_rev: &str,
    ) -> Result<Vec<String>, sqlx::Error> {
        ingest::local_uris(conn, did, nsid, below_rev).await
    }

    async fn stored_cids(&self, conn: &mut PgConnection, did: &str, nsid: &str) -> Result<HashMap<String, String>, sqlx::Error> {
        ingest::stored_cids(conn, did, nsid).await
    }

    async fn replayed_since_listing(
        &self,
        conn: &mut PgConnection,
        nsid: &str,
        uris: &[String],
        cids: &[String],
        rev: &str,
    ) -> Result<bool, sqlx::Error> {
        ingest::replayed_since_listing(conn, nsid, uris, cids, rev).await
    }

    async fn purge_did_batch(&self, conn: &mut PgConnection, did: &str, limit: i64) -> Result<u64, sqlx::Error> {
        ingest::purge_did(conn, did, limit).await
    }

    async fn purge_out_of_scope_batch(
        &self,
        conn: &mut PgConnection,
        did: &str,
        limit: i64,
    ) -> Result<u64, sqlx::Error> {
        ingest::purge_out_of_scope(conn, did, limit).await
    }

    async fn purge_member_removed_batch(
        &self,
        conn: &mut PgConnection,
        did: &str,
        limit: i64,
    ) -> Result<u64, sqlx::Error> {
        ingest::purge_member_removed(conn, did, limit).await
    }

    async fn reevaluate_owner(&self, conn: &mut PgConnection, did: &str) -> Result<Applied, sqlx::Error> {
        owners::reevaluate(conn, did).await
    }

    async fn enqueue_display_refill(&self, pool: &PgPool, marker: &str) -> Result<Option<u64>, sqlx::Error> {
        ingest::enqueue_display_refill(pool, marker).await
    }

    async fn owns_following_audience(&self, conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
        owners::owns_following_audience(conn, did).await
    }

    async fn enqueue_following_verification(&self, pool: &PgPool) -> Result<u64, sqlx::Error> {
        owners::enqueue_following_verification(pool).await
    }

    async fn sample_gauges(&self, pool: &PgPool) -> Result<(), sqlx::Error> {
        gauges::sample(pool).await
    }

    fn note_event(&self) {
        gauges::note_event();
    }

    fn identity_event(&self, did: &str) {
        umbrae::moves::notice(did);
    }

    async fn lock_owner(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
        owners::lock(conn, did).await
    }

    async fn settle_owner_set(&self, scope: &ScopeState, pool: &PgPool, applied: &Applied) {
        audiences::settle_owner_set(scope, pool, applied).await;
    }

    async fn observe_public_votes(&self, pool: &PgPool, repo: &str, ops: &[RawOp], now: DateTime<Utc>) -> Result<(), sqlx::Error> {
        polls::observe_public_votes(pool, repo, ops, now).await
    }

    async fn observe_poll_links(&self, pool: &PgPool, repo: &str, ops: &[RawOp]) -> Result<(), sqlx::Error> {
        poll_notices::observe_links(pool, repo, ops).await
    }

    async fn purge_public_votes(&self, conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error> {
        polls::purge_public_votes(conn, did).await
    }

    async fn delete_post_gates(&self, conn: &mut PgConnection, post_uri: &str) -> Result<(), sqlx::Error> {
        ingest::delete_canonical_gates(conn, post_uri).await
    }
}
