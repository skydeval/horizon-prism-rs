//! What the rest of the crate may ask of the private tier, without naming
//! it.
//!
//! - [`PrivateTier`] and its types: whoever holds a tier calls a method, on
//!   its own connection or transaction. No method has a default body, so a
//!   new one is answered by every tier.
//! - Plain functions over a pool, for callers that hold no tier: there is
//!   no disabled answer to them ([`sql::row_authors`],
//!   [`blocklists::involving`], [`held::held_cid`]).
//! - SQL builders naming private tables for the public reads' statements
//!   ([`sql`]), the URI forms ([`uri`]), the Umbrae ban set ([`bans`]) and
//!   the switches the router reads ([`routes`]).
//!
//! Beside `private_tier`, this is the only folder that names a private
//! table. Nothing here decodes a private record or returns its content.

pub mod bans;
pub mod blocklists;
pub mod held;
pub mod routes;
pub mod sql;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod test_rows;
pub mod uri;

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};

use crate::aggregations::ScopeState;
use crate::firehose::writer::{RawOp, WriteSource};
use crate::moderation::takedowns::Cleared;

/// The vote record, in the voter's only-me space.
pub const NSID_VOTE: &str = "app.nearhorizon.poll.vote";
/// `private_owners_not_ready_total`.
pub const METRIC_OWNERS_NOT_READY: &str = "private_owners_not_ready_total";
/// `private_tier_last_event_age_seconds`.
pub const METRIC_LAST_EVENT_AGE: &str = "private_tier_last_event_age_seconds";

/// A private-tier record op that passed admission (§9.3).
#[derive(Debug, Clone, PartialEq)]
pub struct PrivateOp {
    pub uri: String,
    pub author_did: String,
    /// `tools.kryphocron.feed.postPrivate` or
    /// `tools.kryphocron.policy.audience`.
    pub nsid: String,
    pub rkey: String,
    pub cid: String,
    /// Commit rev (§5.5 LWW).
    pub rev: String,
    /// The record as received; `firehose::normalize` helpers decode its fields.
    pub record: serde_json::Value,
    /// The write path (private posting §4.8): only the live firehose
    /// notifies for a record of any age.
    pub source: WriteSource,
    /// The op created the record (not an update): only a live create
    /// notifies for a private post of any age (private-embeds design §6).
    pub created: bool,
    /// The record's `createdAt` as `records::created_at` parses it.
    pub created_at: DateTime<Utc>,
    /// `private_notify.backfill_max_age_hours` (C-11): a write that is not
    /// live notifies only for a record created within it.
    pub notify_max_age: chrono::Duration,
    /// `notifications.subscribed_post_max_age_secs` (private-activity-subs
    /// design §5.1): a private post first stored within it is queued for
    /// its subscribed-post notifications.
    pub subscribed_max_age: chrono::Duration,
}

/// A public record naming a private post (private posting §4.8), as the
/// writer hands it to [`PrivateTier::notify_public`]: a like or repost of a
/// private post, or a public post replying to or quoting one.
#[derive(Debug, Clone, PartialEq)]
pub struct PublicNotify {
    /// The like, repost or `app.bsky.feed.post`.
    pub record_uri: String,
    pub record_cid: String,
    pub author_did: String,
    /// `(reason, subject)` in precedence order, each subject a `postPrivate`
    /// URI: `like` or `repost`; or `reply` (parent, then root) and `quote`.
    /// The recipient is the subject's author.
    pub reasons: Vec<(&'static str, String)>,
    /// The thread root the post claims, for thread mutes.
    pub record_root: Option<String>,
    /// A post's record, kept with the row: under the off rule no `posts`
    /// row exists to rebuild it from. `None` for a like or repost.
    pub public_record: Option<serde_json::Value>,
    pub source: WriteSource,
    pub created_at: DateTime<Utc>,
    pub notify_max_age: chrono::Duration,
}

/// A member's public post and the private post it quotes (private posting
/// §4.7), as the writer hands it to [`PrivateTier::upsert_quote_ref`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteRef {
    /// The quoting `app.bsky.feed.post`.
    pub uri: String,
    pub author_did: String,
    pub cid: String,
    /// Commit rev (LWW).
    pub rev: String,
    /// The `postPrivate` URI it quotes; `None` when it quotes none.
    pub quoted_uri: Option<String>,
    pub created_at: DateTime<Utc>,
}

/// What an ingest call changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Applied {
    /// A row was inserted, updated or deleted.
    pub changed: bool,
    /// DIDs that are private owners after this transaction (§6.11.1). The
    /// caller adds them to the in-memory owner set after commit (idempotent).
    pub owners_joined: Vec<String>,
    /// DIDs that are not private owners after this transaction.
    pub owners_left: Vec<String>,
}

/// Who deletes a private post, for what the delete leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateDelete {
    /// Its author: tombstone and gates as always.
    Author,
    /// Its author, while a moderation service's takedown of it stands: the
    /// takedown already removed the row and kept the post's gates, which go
    /// now.
    AuthorUnderTakedown,
    /// A moderation service's takedown: no tombstone, the post's gates and
    /// the notifications others received from it kept.
    Takedown,
}

/// An ingest failure.
#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error(transparent)]
    Db(#[from] sqlx::Error),
    /// A field the PDS did not validate on write is malformed (#235).
    /// Deterministic: the op is dead-lettered by the firehose discipline.
    #[error("malformed private record: {0}")]
    Malformed(String),
}

/// The private tier as the rest of the crate may use it.
#[async_trait]
pub trait PrivateTier: Send + Sync {
    /// The `features` this tier serves: `private_tier::FEATURES`, or none when the
    /// tier is disabled.
    fn features(&self) -> &'static [&'static str];

    /// `owners::load`: the private-owner set for `ScopeState` (§9.3 rule 3).
    /// DIDs only.
    async fn load_owners(&self, pool: &PgPool) -> Result<HashSet<String>, sqlx::Error>;

    /// `ingest::apply`: LWW create/update of an admitted private record, with
    /// owner re-evaluation and `private` job enqueue (§5.5, §6.11.1).
    /// Writes nothing unless `cleared` is the op's URI.
    async fn apply(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError>;

    /// `ingest::delete`: LWW delete (§5.5). `author_in_scope` feeds the
    /// tombstone rule; `kind` says who deletes.
    async fn delete(
        &self,
        conn: &mut PgConnection,
        uri: &str,
        rev: &str,
        author_in_scope: bool,
        kind: PrivateDelete,
    ) -> Result<Applied, sqlx::Error>;

    /// `ingest::apply_gate` (private posting §4.4): LWW create/update of an
    /// admitted threadgate or postgate whose `post` is a `postPrivate` URI.
    async fn apply_gate(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError>;

    /// `ingest::apply_root_gate` (public-root-gates design §3.3): LWW copy
    /// of a public root's threadgate, kept only while a private post claims
    /// the root or a copy is already stored.
    async fn apply_root_gate(&self, conn: &mut PgConnection, op: &PrivateOp, cleared: Cleared<'_>) -> Result<Applied, IngestError>;

    /// `ingest::delete_gate`: the private copy of a deleted threadgate or
    /// postgate, if any (a delete does not say which post kind it gated).
    /// A `takedown` leaves no tombstone.
    async fn delete_gate(
        &self,
        conn: &mut PgConnection,
        uri: &str,
        rev: &str,
        author_in_scope: bool,
        takedown: bool,
    ) -> Result<Applied, sqlx::Error>;

    /// The record keys of `did`'s stored private posts: backfill keeps the
    /// gates of these (private posting §4.4).
    async fn post_rkeys(&self, pool: &PgPool, did: &str) -> Result<HashSet<String>, sqlx::Error>;

    /// `ingest::upsert_quote_ref` (private posting §4.7): a member's public
    /// post at `quote.uri` that quotes the `postPrivate` post
    /// `quote.quoted_uri`, last writer winning on rev. `quoted_uri` `None`
    /// (the post quotes no private post, or no longer does) removes an
    /// older reference.
    async fn upsert_quote_ref(&self, conn: &mut PgConnection, quote: &QuoteRef, cleared: Cleared<'_>) -> Result<(), sqlx::Error>;

    /// `ingest::delete_quote_ref`: a public post's delete takes its quote
    /// reference with it, by rev, as `member_post_refs`.
    async fn delete_quote_ref(&self, conn: &mut PgConnection, uri: &str, rev: &str) -> Result<(), sqlx::Error>;

    /// `ingest::notify_public` (private posting §4.8): the private
    /// notifications of a member's public record naming a private post, on
    /// the op's own connection, in every public-indexing mode. Each
    /// recipient is a member other than the author.
    /// A row a takedown left without its record gets it back first.
    async fn notify_public(&self, conn: &mut PgConnection, n: &PublicNotify, cleared: Cleared<'_>) -> Result<(), sqlx::Error>;

    /// `ingest::delete_notifications`: the private notifications of a
    /// deleted public record, on the op's own connection and savepoint.
    async fn delete_notifications(&self, conn: &mut PgConnection, record_uri: &str) -> Result<(), sqlx::Error>;

    /// `ingest::clear_public_record`: a taken-down public record's copy in
    /// the private notifications others received from it.
    async fn clear_public_record(&self, conn: &mut PgConnection, record_uri: &str) -> Result<(), sqlx::Error>;

    /// `ingest::purge_taken_down`: the private records a taken-down account
    /// authored, and its content in the notifications it caused, at most
    /// `limit` rows each. Audiences, notifications and the account's own
    /// state are kept.
    async fn purge_taken_down_batch(&self, conn: &mut PgConnection, did: &str, limit: i64) -> Result<u64, sqlx::Error>;

    /// `readiness::clear_all`: the gap transaction's owner-readiness wipe (§6.11.4).
    async fn clear_all_readiness(&self, conn: &mut PgConnection) -> Result<(), sqlx::Error>;

    /// Clear one DID's owner readiness (dead letter, divergence, purge marker).
    async fn clear_owner_readiness(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error>;

    /// `ingest::retain_appearance` (private-appearance amendment 1 §4.1): in
    /// a `member_removed` marker's transaction that deleted the `members`
    /// row, keep the removed member's appearance for 7 days.
    async fn retain_appearance(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error>;

    /// `readiness::mark_owner_ready` (§5.10). A no-op for a non-owner.
    async fn mark_owner_ready(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error>;

    /// Whether `did`'s owner readiness is set, on the caller's connection
    /// (private posting §3.8: catch-up's checks and settle).
    async fn owner_ready(&self, conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error>;

    /// URIs of `did`'s local rows in `nsid` with `rev < below_rev`: the
    /// reconcile candidates for a private collection (§5.10).
    async fn local_uris(
        &self,
        conn: &mut PgConnection,
        did: &str,
        nsid: &str,
        below_rev: &str,
    ) -> Result<Vec<String>, sqlx::Error>;

    /// URI → CID of `did`'s stored rows in `nsid` where the row keeps a CID
    /// (private posts and audiences); empty for any other collection.
    /// Catch-up skips a listed record whose CID is stored (private posting
    /// §3.8).
    async fn stored_cids(&self, conn: &mut PgConnection, did: &str, nsid: &str) -> Result<HashMap<String, String>, sqlx::Error>;

    /// `ingest::replayed_since_listing` (replay-readiness design §4.2): any
    /// record catch-up skipped by CID (`uris[i]` with `cids[i]`) is now
    /// stored present, below `rev`, with another CID. On the caller's
    /// connection, inside catch-up's raise under the exclusive DID lock.
    async fn replayed_since_listing(
        &self,
        conn: &mut PgConnection,
        nsid: &str,
        uris: &[String],
        cids: &[String],
        rev: &str,
    ) -> Result<bool, sqlx::Error>;

    /// `ingest::purge_did` (account deletion), at most `limit` rows. Returns
    /// the rows deleted; the caller repeats until 0.
    async fn purge_did_batch(&self, conn: &mut PgConnection, did: &str, limit: i64) -> Result<u64, sqlx::Error>;

    /// `ingest::purge_out_of_scope`: the DID's own private posts and audiences,
    /// except class-M replies to members (§9.4), at most `limit` rows.
    async fn purge_out_of_scope_batch(&self, conn: &mut PgConnection, did: &str, limit: i64)
    -> Result<u64, sqlx::Error>;

    /// The private part of a `member_removed` purge: class-M private rows
    /// admitted only because `did` was a member (§6.11.7), at most `limit`.
    async fn purge_member_removed_batch(
        &self,
        conn: &mut PgConnection,
        did: &str,
        limit: i64,
    ) -> Result<u64, sqlx::Error>;

    /// `owners::reevaluate` (§6.11.1).
    async fn reevaluate_owner(&self, conn: &mut PgConnection, did: &str) -> Result<Applied, sqlx::Error>;

    /// `ingest::enqueue_display_refill` (private posting §3.1): once, under
    /// the `worker_state` key `marker`, a `private` job for every DID with
    /// rows stored before migration 0023. `None` when already done.
    async fn enqueue_display_refill(&self, pool: &PgPool, marker: &str) -> Result<Option<u64>, sqlx::Error>;

    /// `owners::owns_following_audience` (following-audience design §3.5):
    /// `did` is a private owner now and has a `following` audience row, on
    /// the caller's connection.
    async fn owns_following_audience(&self, conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error>;

    /// `owners::enqueue_following_verification` (following-audience design
    /// §3.6): at each start, an `authz` job for every DID that owns a
    /// `following` audience and whose follows are not verified. Returns the
    /// jobs written.
    async fn enqueue_following_verification(&self, pool: &PgPool) -> Result<u64, sqlx::Error>;

    /// `gauges::sample`: `private_owners_not_ready_total` and
    /// `private_tier_last_event_age_seconds`, sampled with the backfill
    /// gauges.
    async fn sample_gauges(&self, pool: &PgPool) -> Result<(), sqlx::Error>;

    /// `gauges::note_event`: the live firehose delivered a private-tier op.
    fn note_event(&self);

    /// `umbrae::moves::notice`: an `#identity` event's DID, which may be a
    /// held Umbrae space's authority or writer.
    fn identity_event(&self, did: &str);

    /// `owners::lock`: the DID's owner lock,
    /// on the caller's transaction.
    async fn lock_owner(&self, conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error>;

    /// `audiences::settle_owner_set`: each DID of `applied` put in its place
    /// in the in-memory owner set, after the transaction committed.
    async fn settle_owner_set(&self, scope: &ScopeState, pool: &PgPool, applied: &Applied);

    /// `polls::observe_public_votes`: a commit's public poll votes, whatever
    /// the indexing scope.
    async fn observe_public_votes(&self, pool: &PgPool, repo: &str, ops: &[RawOp], now: DateTime<Utc>) -> Result<(), sqlx::Error>;

    /// `poll_notices::observe_links`: the poll links of a commit's public
    /// posts.
    async fn observe_poll_links(&self, pool: &PgPool, repo: &str, ops: &[RawOp]) -> Result<(), sqlx::Error>;

    /// `polls::purge_public_votes`: a deleted or taken-down account's public
    /// and counted votes, poll notifications and links. Returns the rows
    /// deleted.
    async fn purge_public_votes(&self, conn: &mut PgConnection, did: &str) -> Result<u64, sqlx::Error>;

    /// `ingest::delete_canonical_gates`: a kryphocron post's gates, whatever
    /// their rev, once its fetch after a takedown found it deleted.
    async fn delete_post_gates(&self, conn: &mut PgConnection, post_uri: &str) -> Result<(), sqlx::Error>;
}

/// A private tier that admits nothing and reports no owners (tests of other
/// modules). Private-tier ops are skipped and counted.
#[derive(Debug, Clone, Copy, Default)]
pub struct DisabledPrivateTier;

/// Metric: private-tier ops skipped because the private tier is disabled.
pub const METRIC_PRIVATE_SKIPPED: &str = "private_tier_ops_skipped_total";

#[async_trait]
impl PrivateTier for DisabledPrivateTier {
    fn features(&self) -> &'static [&'static str] {
        &[]
    }

    async fn load_owners(&self, _pool: &PgPool) -> Result<HashSet<String>, sqlx::Error> {
        Ok(HashSet::new())
    }

    async fn apply(&self, _conn: &mut PgConnection, _op: &PrivateOp, _cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        metrics::counter!(METRIC_PRIVATE_SKIPPED, "op" => "apply").increment(1);
        Ok(Applied::default())
    }

    async fn delete(
        &self,
        _conn: &mut PgConnection,
        _uri: &str,
        _rev: &str,
        _author_in_scope: bool,
        _kind: PrivateDelete,
    ) -> Result<Applied, sqlx::Error> {
        metrics::counter!(METRIC_PRIVATE_SKIPPED, "op" => "delete").increment(1);
        Ok(Applied::default())
    }

    async fn apply_gate(&self, _conn: &mut PgConnection, _op: &PrivateOp, _cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        metrics::counter!(METRIC_PRIVATE_SKIPPED, "op" => "apply_gate").increment(1);
        Ok(Applied::default())
    }

    /// Not counted: every public root's gate on the network reaches it.
    async fn apply_root_gate(&self, _conn: &mut PgConnection, _op: &PrivateOp, _cleared: Cleared<'_>) -> Result<Applied, IngestError> {
        Ok(Applied::default())
    }

    async fn delete_gate(
        &self,
        _conn: &mut PgConnection,
        _uri: &str,
        _rev: &str,
        _author_in_scope: bool,
        _takedown: bool,
    ) -> Result<Applied, sqlx::Error> {
        Ok(Applied::default())
    }

    async fn post_rkeys(&self, _pool: &PgPool, _did: &str) -> Result<HashSet<String>, sqlx::Error> {
        Ok(HashSet::new())
    }

    async fn upsert_quote_ref(&self, _conn: &mut PgConnection, _quote: &QuoteRef, _cleared: Cleared<'_>) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn delete_quote_ref(&self, _conn: &mut PgConnection, _uri: &str, _rev: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn notify_public(&self, _conn: &mut PgConnection, _n: &PublicNotify, _cleared: Cleared<'_>) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn delete_notifications(&self, _conn: &mut PgConnection, _record_uri: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn clear_public_record(&self, _conn: &mut PgConnection, _record_uri: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn purge_taken_down_batch(&self, _conn: &mut PgConnection, _did: &str, _limit: i64) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    async fn clear_all_readiness(&self, _conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn clear_owner_readiness(&self, _conn: &mut PgConnection, _did: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn retain_appearance(&self, _conn: &mut PgConnection, _did: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn mark_owner_ready(&self, _conn: &mut PgConnection, _did: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn owner_ready(&self, _conn: &mut PgConnection, _did: &str) -> Result<bool, sqlx::Error> {
        Ok(false)
    }

    async fn local_uris(
        &self,
        _conn: &mut PgConnection,
        _did: &str,
        _nsid: &str,
        _below_rev: &str,
    ) -> Result<Vec<String>, sqlx::Error> {
        Ok(Vec::new())
    }

    async fn stored_cids(&self, _conn: &mut PgConnection, _did: &str, _nsid: &str) -> Result<HashMap<String, String>, sqlx::Error> {
        Ok(HashMap::new())
    }

    async fn replayed_since_listing(
        &self,
        _conn: &mut PgConnection,
        _nsid: &str,
        _uris: &[String],
        _cids: &[String],
        _rev: &str,
    ) -> Result<bool, sqlx::Error> {
        Ok(false)
    }

    async fn purge_did_batch(&self, _conn: &mut PgConnection, _did: &str, _limit: i64) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    async fn purge_out_of_scope_batch(
        &self,
        _conn: &mut PgConnection,
        _did: &str,
        _limit: i64,
    ) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    async fn purge_member_removed_batch(
        &self,
        _conn: &mut PgConnection,
        _did: &str,
        _limit: i64,
    ) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    async fn reevaluate_owner(&self, _conn: &mut PgConnection, _did: &str) -> Result<Applied, sqlx::Error> {
        Ok(Applied::default())
    }

    async fn enqueue_display_refill(&self, _pool: &PgPool, _marker: &str) -> Result<Option<u64>, sqlx::Error> {
        Ok(None)
    }

    async fn owns_following_audience(&self, _conn: &mut PgConnection, _did: &str) -> Result<bool, sqlx::Error> {
        Ok(false)
    }

    async fn enqueue_following_verification(&self, _pool: &PgPool) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    /// No owners and no events: both gauges are 0.
    async fn sample_gauges(&self, _pool: &PgPool) -> Result<(), sqlx::Error> {
        metrics::gauge!(METRIC_OWNERS_NOT_READY).set(0.0);
        metrics::gauge!(METRIC_LAST_EVENT_AGE).set(0.0);
        Ok(())
    }

    fn note_event(&self) {}

    fn identity_event(&self, _did: &str) {}

    async fn lock_owner(&self, _conn: &mut PgConnection, _did: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn settle_owner_set(&self, _scope: &ScopeState, _pool: &PgPool, _applied: &Applied) {}

    async fn observe_public_votes(&self, _pool: &PgPool, _repo: &str, _ops: &[RawOp], _now: DateTime<Utc>) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn observe_poll_links(&self, _pool: &PgPool, _repo: &str, _ops: &[RawOp]) -> Result<(), sqlx::Error> {
        Ok(())
    }

    async fn purge_public_votes(&self, _conn: &mut PgConnection, _did: &str) -> Result<u64, sqlx::Error> {
        Ok(0)
    }

    async fn delete_post_gates(&self, _conn: &mut PgConnection, _post_uri: &str) -> Result<(), sqlx::Error> {
        Ok(())
    }
}
