//! Private-table queries (design-v2 §3.2, §4.5, §6.3, §6.9), `pub(super)`.
//!
//! - **Content** (`snapshot`, one statement for the whole row since
//!   private-encode E2) takes `&RecordAuthz` only and reads only its
//!   resource: a witness for one record cannot load another. There is no
//!   URI parameter.
//! - **Non-content** queries (oracle facts, candidate prefilters) take DIDs
//!   and URIs and return no private content.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use super::handlers::NOTIFICATION_REASONS;
use super::pipeline::RecordAuthz;
use crate::firehose::classifier::{NSID_AUDIENCE, NSID_POST_PRIVATE};

/// Pre-bind facts about a post (non-content): owner, audience URI and the
/// parent it replies to (rule 4's walk starts there).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PostFacts {
    pub owner: String,
    pub audience_uri: Option<String>,
    pub reply_parent_uri: Option<String>,
}

/// # Errors
///
/// Database errors.
pub(super) async fn post_facts(pool: &PgPool, uri: &str) -> Result<Option<PostFacts>, sqlx::Error> {
    let row: Option<(String, Option<String>, Option<String>)> =
        sqlx::query_as("SELECT author_did, audience_uri, reply_parent_uri FROM private_posts WHERE uri = $1")
            .bind(uri)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(owner, audience_uri, reply_parent_uri)| PostFacts {
        owner,
        audience_uri,
        reply_parent_uri,
    }))
}

/// An audience row (oracle facts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AudienceRow {
    pub owner: String,
    pub mode: Option<String>,
    pub members: Vec<String>,
}

/// # Errors
///
/// Database errors.
pub(super) async fn audience_row(pool: &PgPool, uri: &str) -> Result<Option<AudienceRow>, sqlx::Error> {
    let row: Option<(String, Option<String>, Vec<String>)> =
        sqlx::query_as("SELECT owner_did, mode, members FROM private_audiences WHERE uri = $1")
            .bind(uri)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(owner, mode, members)| AudienceRow { owner, mode, members }))
}

/// `(a blocks b, b blocks a)` over `blocks` and members' list blocks that
/// apply (§6.4; private-blocks design §2.3), the sources [`blocked`] reads,
/// so the oracle agrees with fact 8. Private blocks are not read: they were
/// removed.
///
/// # Errors
///
/// Database errors.
pub(super) async fn blocks_between(pool: &PgPool, a: &str, b: &str) -> Result<(bool, bool), sqlx::Error> {
    sqlx::query_as(&blocks_between_statement()).bind(a).bind(b).fetch_one(pool).await
}

/// [`blocks_between`]'s statement: `$1` and `$2` the two DIDs.
pub(super) fn blocks_between_statement() -> String {
    format!("SELECT {}, {}", block_one_way("$1", "$2"), block_one_way("$2", "$1"))
}

/// `x` blocks `y`, directly or by a member's list block that applies.
fn block_one_way(x: &str, y: &str) -> String {
    format!(
        "{direct} OR {list}",
        direct = block_edge(x, y),
        list = list_blocks(x, y),
    )
}

/// [`blocks_between`] for `a` and each of `others` in one statement:
/// `(other, a blocks other, other blocks a)`, the same sources per pair
/// (umbrae-sync's batched load).
///
/// # Errors
///
/// Database errors.
pub(super) async fn blocks_with(pool: &PgPool, a: &str, others: &[String]) -> Result<Vec<(String, bool, bool)>, sqlx::Error> {
    if others.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("SELECT u.d, {}, {} FROM unnest($2::text[]) AS u (d)", block_one_way("$1", "u.d"), block_one_way("u.d", "$1"));
    sqlx::query_as(&sql).bind(a).bind(others).fetch_all(pool).await
}

/// Authors of private rows (retention inputs, §4.4: their `actors` rows are
/// kept), and the owners of retained appearance rows, so that a removed
/// account's identity events stay routed and its deletion still purges the
/// row (private-appearance amendment 1 §4.5).
///
/// # Errors
///
/// Database errors.
pub(super) async fn row_authors(pool: &PgPool) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT author_did FROM private_posts UNION SELECT owner_did FROM private_audiences \
         UNION SELECT did FROM private_appearance WHERE retained_until IS NOT NULL",
    )
    .fetch_all(pool)
    .await
}

/// The view's audience (P-3, §4.10; private-threads design §2.6): the
/// governing audience's `(mode, name)` while its row is stored. Never its
/// members.
///
/// # Errors
///
/// Database errors.
pub(super) async fn audience_view(pool: &PgPool, uri: &str) -> Result<Option<(Option<String>, Option<String>)>, sqlx::Error> {
    sqlx::query_as("SELECT mode, name FROM private_audiences WHERE uri = $1")
        .bind(uri)
        .fetch_optional(pool)
        .await
}

/// One version of a private post's row, behind the witness (private-encode
/// design §6.1): everything steps 10 to 12 read, from one statement, so the
/// view's `cid` is the CID of the record whose content it shows.
#[derive(Clone, sqlx::FromRow)]
pub(super) struct Snapshot {
    pub has_text: bool,
    pub has_codec: bool,
    pub has_generation: bool,
    /// Content: read only behind the witness.
    pub encoded_content: Option<Vec<u8>>,
    pub encoded_codec: Option<String>,
    pub encoded_generation: Option<String>,
    /// Content: the old plaintext form.
    pub plaintext_text: Option<String>,
    pub cid: String,
    /// When `cid` became the row's current CID. Never served: it only
    /// counts the expiry of the labels shown on this version.
    pub cid_at: DateTime<Utc>,
    pub audience_uri: Option<String>,
    pub reply_root_uri: Option<String>,
    pub reply_parent_uri: Option<String>,
    pub reply_root_cid: Option<String>,
    pub reply_parent_cid: Option<String>,
    pub created_at: DateTime<Utc>,
    pub indexed_at: DateTime<Utc>,
    /// The display columns (content).
    pub facets: Option<serde_json::Value>,
    pub embed: Option<serde_json::Value>,
    pub langs: Option<Vec<String>>,
    pub self_labels: Option<serde_json::Value>,
    /// The clear fronters object (plural-pronouns design §1.1).
    pub fronters: Option<serde_json::Value>,
    /// The clear inline poll, its latest valid value.
    pub poll: Option<serde_json::Value>,
    /// Prism's sighting of the latest version that changed the post; `None` for an earlier version read back.
    pub edited_at: Option<DateTime<Utc>>,
    /// The index columns (structural facts, §6.2).
    pub quote_uri: Option<String>,
    pub mention_dids: Vec<String>,
    pub media_kinds: i16,
}

/// `schema::snapshot(&rauth)`: the record's row, one version, in one
/// statement (private-encode design §6.1).
///
/// # Errors
///
/// Database errors.
pub(super) async fn snapshot(pool: &PgPool, rauth: &RecordAuthz) -> Result<Option<Snapshot>, sqlx::Error> {
    sqlx::query_as(
        "SELECT p.plaintext_text IS NOT NULL AS has_text, p.encoded_codec IS NOT NULL AS has_codec, \
           p.encoded_generation IS NOT NULL AS has_generation, p.encoded_content, p.encoded_codec, \
           p.encoded_generation, p.plaintext_text, p.cid, p.cid_at, p.audience_uri, p.reply_root_uri, p.reply_parent_uri, \
           p.reply_root_cid, p.reply_parent_cid, p.created_at, p.indexed_at, p.facets, p.embed, p.langs, \
           p.self_labels, p.fronters, p.poll, p.edited_at, p.quote_uri, p.mention_dids, p.media_kinds \
         FROM private_posts p WHERE p.uri = $1",
    )
    .bind(rauth.uri())
    .fetch_optional(pool)
    .await
}

/// [`snapshot`] of the earlier version `cid` of the record `rauth`
/// authorizes: as its row held it, read through the
/// same witness as the current one.
///
/// # Errors
///
/// Database errors.
pub(super) async fn version_snapshot(pool: &PgPool, rauth: &RecordAuthz, cid: &str) -> Result<Option<Snapshot>, sqlx::Error> {
    sqlx::query_as(
        "SELECT p.plaintext_text IS NOT NULL AS has_text, p.encoded_codec IS NOT NULL AS has_codec, \
           p.encoded_generation IS NOT NULL AS has_generation, p.encoded_content, p.encoded_codec, \
           p.encoded_generation, p.plaintext_text, p.cid, p.seen_at AS cid_at, p.audience_uri, p.reply_root_uri, p.reply_parent_uri, \
           p.reply_root_cid, p.reply_parent_cid, p.created_at, p.indexed_at, p.facets, p.embed, p.langs, \
           p.self_labels, p.fronters, p.poll, NULL::timestamptz AS edited_at, p.quote_uri, p.mention_dids, p.media_kinds \
         FROM private_post_versions p WHERE p.uri = $1 AND p.cid = $2",
    )
    .bind(rauth.uri())
    .bind(cid)
    .fetch_optional(pool)
    .await
}

/// The earlier versions of `uri`, newest first: CID, when each became
/// current, when the next replaced it.
///
/// # Errors
///
/// Database errors.
pub(super) async fn versions_of(pool: &PgPool, uri: &str) -> Result<Vec<(String, DateTime<Utc>, DateTime<Utc>)>, sqlx::Error> {
    sqlx::query_as("SELECT cid, seen_at, replaced_at FROM private_post_versions WHERE uri = $1 ORDER BY replaced_at DESC, cid").bind(uri).fetch_all(pool).await
}

/// A block in either direction between `x` and `y` (SQL expressions), over
/// the sources [`blocks_between`] reads: `blocks` and members' list blocks
/// that apply ([`list_blocks`]; private-blocks design §2.2). Used only negated or as a deny, so a list block missing or not
/// yet synced leaves the rule as it was without list blocks (§2.4).
///
/// Every test carries the [`BLOCK_MARK`] marker: a comment, so the
/// statement is unchanged until [`Chain::apply`] sets every block aside.
fn blocked(x: &str, y: &str) -> String {
    format!(
        "({BLOCK_MARK}({bxy} OR {byx} OR {xy} OR {yx}))",
        bxy = block_edge(x, y),
        byx = block_edge(y, x),
        xy = list_blocks(x, y),
        yx = list_blocks(y, x),
    )
}

/// The marker before every block test. [`Chain::apply`] with
/// [`Chain::no_blocks`] set turns it into `FALSE AND`, so no block between
/// any two accounts applies.
const BLOCK_MARK: &str = "/*block*/";

/// [`blocked`] for the private-blocks unit checks.
#[cfg(any(test, feature = "testing"))]
pub(super) fn blocked_for_tests(x: &str, y: &str) -> String {
    blocked(x, y)
}

/// `x` blocks `y` through a list (SQL expressions; private-blocks design
/// §2.1): a list block of `x`'s that applies (`hydration::APPLIES`:
/// admitted, synced, its list active and a moderation list) whose list's
/// copied items name `y`; never `x` itself, as `actor_viewer`. Only members
/// have references. Never while `x` follows `y` ([`subscriber_follows`]).
/// The aliases are this builder's own: `blocked` is inlined where `l`,
/// `r`, `i` and `q` name outer rows.
fn list_blocks(x: &str, y: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM list_references lbr \
           JOIN subscribed_lists lbl ON lbl.list_uri = lbr.list_uri \
           JOIN subscribed_list_items lbi ON lbi.list_uri = lbr.list_uri \
           WHERE lbr.member_did = {x} AND lbr.source = 'block' AND lbi.subject_did = {y} \
             AND {x} <> {y} AND {applies} AND NOT {follows})",
        applies = crate::hydration::applies_as("lbr", "lbl"),
        follows = subscriber_follows(x, y),
    )
}

/// The list follow exemption: a block list or a mute list never applies to
/// an account its subscriber follows. `subscriber` follows `subject` (SQL
/// expressions of DID text) by a stored public follow ([`follow_edge`]) or
/// by an Umbrae follow in the subscriber's own only-me space. Only the
/// subscriber's follow counts; a block of one account is never lifted.
/// Read with the block, so an unfollow applies the list again at once. The
/// aliases are this builder's own. The public reads apply the same rule
/// (`hydration`, Thread Lens, search, notifications, Refract).
pub(crate) fn subscriber_follows(subscriber: &str, subject: &str) -> String {
    format!(
        "({public} OR EXISTS (SELECT 1 FROM private_space_records xuf JOIN private_spaces xus ON xus.id = xuf.space_id \
           WHERE xuf.reply_parent = {subject} AND xuf.checked = 'follow' AND xuf.collection = '{coll}' AND xuf.repo = {subscriber} \
             AND xus.authority = {subscriber} AND xus.kind = 'only_me' AND NOT xus.deleted AND NOT xus.pending))",
        public = follow_edge(subscriber, subject),
        coll = umbrae_lexicons::FOLLOW,
    )
}

/// The account statuses the moderation gate hides
/// (`moderation::status_reason`), as an SQL list.
const HIDING_STATUSES: &str = "('deactivated', 'takendown', 'suspended', 'deleted')";

/// The moderation gate's rule (`moderation::gate_many`) for the post `uri`
/// by `author` (SQL expressions): no `!takedown` or `!hide` label on the
/// post, no `!takedown` on the author, and an author status the gate does
/// not hide (no `actors` row reads as visible). Labels are read from
/// `enforced_labels`: the operator's and the moderation services'. The
/// walk's step test uses this form, which PostgreSQL probes through each
/// label table's subject index inside the recursion; stage 1 uses [`gate`].
/// Since the shared walk, the one-row form ([`walked_one`]) and HEAD's
/// builders.
fn gate_shows(uri: &str, author: &str, status: &str, who: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE (l.subject = {uri} AND l.val IN ('!takedown', '!hide')) \
                                              OR (l.subject = {author} AND l.val = '!takedown')) \
         AND NOT {}",
        status_hides(status, who)
    )
}

/// [`gate_shows`]'s rule as S12's statements test it: the post's labels and
/// its author's in two lookups, each on one subject, so PostgreSQL can hash
/// each (or probe the label tables' subject indexes) where one lookup over both
/// subjects scans the table per row. The same predicate.
fn gate(uri: &str, author: &str, status: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject = {uri} AND l.val IN ('!takedown', '!hide')) \
         AND NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject = {author} AND l.val = '!takedown') \
         AND NOT {}",
        status_hides(status, author)
    )
}

/// The takedown relays whose suspensions hide an account in these
/// statements, as the literal the builders write: none. A read in full
/// replaces it with the current list ([`Chain::apply`]), so the statement
/// text, and with it the plan, changes only while there are relays.
pub(super) const HIDDEN_RELAYS: &str = "/*hidden relays*/'{}'::text[]";

/// The gate's account rule for the account `who` (a DID expression; NULL
/// tests nothing but `status`): its status `status` hides it, or a takedown
/// relay in [`HIDDEN_RELAYS`] suspended it and it is not a member or
/// Refract-listed. The account's own status checks elsewhere (an owner's
/// `= 'active'`) stay on the status alone.
fn status_hides(status: &str, who: &str) -> String {
    crate::moderation::hidden_status_sql_listed(
        &format!("COALESCE({status}, 'active') IN {HIDING_STATUSES}"),
        &format!("(SELECT hd.id FROM dids hd WHERE hd.did = {who})"),
        who,
        HIDDEN_RELAYS,
    )
}

/// The walk's cap with the takedown relays a read applies: none for the
/// community rule, and for every read built from a cap alone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Chain {
    /// `private_read.max_chain`.
    pub hops: u32,
    /// The takedown relays whose suspensions hide an account (empty outside
    /// full and under `suspended_accounts = "all"`).
    pub relays: std::sync::Arc<Vec<String>>,
    /// Every block between any two accounts, either way and by list, is
    /// set aside (a Cairn Mod Reveal read); false for every other read.
    pub no_blocks: bool,
}

impl Chain {
    #[must_use]
    pub(crate) fn new(hops: u32, relays: Vec<String>) -> Self {
        Self { hops, relays: std::sync::Arc::new(relays), no_blocks: false }
    }

    /// This chain with every block set aside when `on`.
    #[must_use]
    pub(crate) fn without_blocks(mut self, on: bool) -> Self {
        self.no_blocks = on;
        self
    }

    /// Whether every block is set aside.
    #[must_use]
    pub(crate) fn sets_blocks_aside(&self) -> bool {
        self.no_blocks
    }

    /// `sql` with [`HIDDEN_RELAYS`] replaced by these relays, quoted as
    /// SQL string literals, and with [`Self::no_blocks`] every block test
    /// set aside.
    #[must_use]
    pub(crate) fn apply(&self, sql: String) -> String {
        let sql = if self.relays.is_empty() {
            sql
        } else {
            let list: Vec<String> = self.relays.iter().map(|r| format!("'{}'", r.replace('\'', "''"))).collect();
            sql.replace(HIDDEN_RELAYS, &format!("/*hidden relays*/ARRAY[{}]::text[]", list.join(", ")))
        };
        if self.no_blocks { sql.replace(BLOCK_MARK, "FALSE AND ") } else { sql }
    }
}

impl From<u32> for Chain {
    fn from(hops: u32) -> Self {
        Self { hops, relays: std::sync::Arc::default(), no_blocks: false }
    }
}

/// A follow by `owner` naming `subject` is stored (SQL expressions;
/// following-audience design §5.1).
fn owner_follows(owner: &str, subject: &str) -> String {
    follow_edge(owner, subject)
}

/// A stored follow by `author` of `subject` (SQL expressions of DID text).
/// `follows` holds account ids, so each side's id is looked up on its own
/// and the pair probed by key. Joined to `dids` instead, a check inside an
/// `OR` can be planned as a hashed subplan over every follow. The aliases
/// are this builder's own, so callers' expressions never name them.
pub(crate) fn follow_edge(author: &str, subject: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM follows fo \
           WHERE fo.author = (SELECT foa.id FROM dids foa WHERE foa.did = {author}) \
             AND fo.subject = (SELECT fos.id FROM dids fos WHERE fos.did = {subject}))"
    )
}

/// A stored direct block by `author` of `subject` (SQL expressions of DID
/// text), by key as [`follow_edge`].
fn block_edge(author: &str, subject: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM blocks bk \
           WHERE bk.author = (SELECT bka.id FROM dids bka WHERE bka.did = {author}) \
             AND bk.subject = (SELECT bks.id FROM dids bks WHERE bks.did = {subject}))"
    )
}

/// The follow-verification flag holds for `owner` (SQL expression;
/// following-audience design §3.1, §5.1): verified, and the firehose has
/// applied its commits through the verified rev. The three columns come
/// from one `sync_state` row inside one `EXISTS`, so they are read together;
/// no row, or a NULL column, reads as not. The one builder the oracle, the
/// prefilter and the walk's step test use.
fn follows_verified(owner: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM sync_state fv WHERE fv.did = {owner} \
           AND fv.follows_verified_at IS NOT NULL AND fv.firehose_rev >= fv.follows_verified_rev)"
    )
}

/// HEAD's rule-4 cap before S12 (private-posting design §3.7): the walk
/// examined at most this many rows. Kept with HEAD's builders below for the
/// pre-release counts and the B-5 comparisons (private-threads design §4,
/// §8).
#[cfg(any(test, feature = "testing"))]
pub(super) const RULE4_MAX_HOPS: u32 = 8;

/// HEAD's rule-4 step test `step_ok(s)` (§3.7) for the walk row `s`, as it
/// stood before S12: the reader could read the step, so it may anchor or be
/// walked past.
/// - (i) no block either way between the reader and the step's author;
/// - (ii) the moderation gate shows the step;
/// - (iii) a step not by the audience's owner is by a writer who passes
///   conditions 2 and 3 under the audience (condition 3 under every mode
///   since S9, C-6; `following` since S10: the owner's stored follow of
///   the step's author, and the owner's flag).
#[cfg(any(test, feature = "testing"))]
fn step_ok(owner: &str, mode: &str, members: &str, reader: &str) -> String {
    format!(
        "NOT {reader_author} \
         AND {gate} \
         AND (s.author_did = {owner} OR ( \
               NOT {author_owner} \
               AND CASE COALESCE({mode}, 'list') \
                     WHEN 'list' THEN s.author_did = ANY({members}) \
                     WHEN 'followers' THEN {author_follows_owner} \
                     WHEN 'everyone' THEN true \
                     WHEN 'following' THEN {owner_follows_author} AND {verified} \
                     ELSE false END))",
        author_follows_owner = follow_edge("s.author_did", owner),
        reader_author = blocked(reader, "s.author_did"),
        gate = gate_shows("s.uri", "s.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = s.author_did)", "s.author_did"),
        author_owner = blocked("s.author_did", owner),
        owner_follows_author = owner_follows(owner, "s.author_did"),
        verified = follows_verified(owner),
    )
}

/// HEAD's rule-4 walk (§3.7) as an SQL boolean, before S12. Every argument
/// is an SQL expression; the cap is inlined.
#[cfg(any(test, feature = "testing"))]
pub(super) fn anchored(parent: &str, audience: &str, owner: &str, mode: &str, members: &str, reader: &str) -> String {
    anchored_with_cap(parent, audience, owner, mode, members, reader, RULE4_MAX_HOPS)
}

/// [`anchored`] with another cap: the pre-S0 count query uses one other
/// than [`RULE4_MAX_HOPS`], to separate over-cap chains, and the pre-S12
/// count one to separate depth from every other reason.
#[cfg(any(test, feature = "testing"))]
fn anchored_with_cap(parent: &str, audience: &str, owner: &str, mode: &str, members: &str, reader: &str, cap: u32) -> String {
    let step = step_ok(owner, mode, members, reader);
    format!(
        "EXISTS ( \
           WITH RECURSIVE walk(uri, parent, author, audience, hop) AS ( \
             SELECT s.uri, s.reply_parent_uri, s.author_did, s.audience_uri, 1 \
             FROM private_posts s WHERE s.uri = {parent} AND {step} \
             UNION ALL \
             SELECT s.uri, s.reply_parent_uri, s.author_did, s.audience_uri, w.hop + 1 \
             FROM walk w JOIN private_posts s ON s.uri = w.parent \
             WHERE w.hop < {cap} AND w.audience = {audience} AND w.author <> {owner} AND {step} \
           ) \
           SELECT 1 FROM walk w WHERE w.audience = {audience} AND w.author = {owner})"
    )
}

/// Whether `did` has an `actors` row with status `active` (condition 4: no
/// row is not active).
///
/// # Errors
///
/// Database errors.
pub(super) async fn account_active(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1) AND account_status = 'active')")
        .bind(did)
        .fetch_one(pool)
        .await
}

// ---- The read rule of the private-threads design (S12, §2, §3.1-§3.2) ----
//
// Every reader-relative statement binds the reader as `$1`. Each candidate
// query is one statement over its own `c` (the key columns `{COLS}` and the
// shape's order keys and outputs): the climb over every chain key and
// descent 1, the branch roots (shared-walk §2.1, §2.2); `s1`, stage 1 per
// row; the walk after stage 1, a thread climb, the author memo and
// descent 2 (shared-walk §2.4); and the shape's final SELECT. The oracle's
// fact 8 is the one-row case of the same statement.

/// The key columns every shape's `c` selects (§3.2), from `private_posts p`.
pub(super) const COLS: &str = "p.uri, p.author_did, p.audience_uri, p.reply_parent_uri, p.reply_root_uri";

/// `x` (an SQL expression, an at-uri or NULL) names a `postPrivate` record,
/// by its collection, `split_part(x, '/', 4)`. NULL does not.
fn is_private(x: &str) -> String {
    format!("COALESCE(split_part({x}, '/', 4) = '{NSID_POST_PRIVATE}', false)")
}

/// The row `r` (an alias with `reply_parent_uri` and `reply_root_uri`) is a
/// top-level post (§2.1).
fn is_top_level(r: &str) -> String {
    format!("({r}.reply_parent_uri IS NULL AND {r}.reply_root_uri IS NULL)")
}

/// `r` is a branch root: a reply whose parent and root are not
/// `postPrivate` records.
fn is_branch_root(r: &str) -> String {
    format!(
        "({r}.reply_parent_uri IS NOT NULL AND {r}.reply_root_uri IS NOT NULL \
          AND NOT {} AND NOT {})",
        is_private(&format!("{r}.reply_parent_uri")),
        is_private(&format!("{r}.reply_root_uri"))
    )
}

/// `r` is a thread reply: its parent and root are `postPrivate` records.
fn is_thread_reply(r: &str) -> String {
    format!(
        "({} AND {})",
        is_private(&format!("{r}.reply_parent_uri")),
        is_private(&format!("{r}.reply_root_uri"))
    )
}

/// `r` is a branch reply: its parent is a `postPrivate` record and its root
/// is not.
fn is_branch_reply(r: &str) -> String {
    format!(
        "({} AND {r}.reply_root_uri IS NOT NULL AND NOT {})",
        is_private(&format!("{r}.reply_parent_uri")),
        is_private(&format!("{r}.reply_root_uri"))
    )
}

/// The URI `x` names an audience record in `o`'s repository.
fn owned(x: &str, o: &str) -> String {
    format!("(split_part({x}, '/', 3) = {o} AND split_part({x}, '/', 4) = '{NSID_AUDIENCE}')")
}

/// The anchor `an` is of `c`'s role's kind (review 13, m1): a top-level
/// post and a branch root anchor on themselves, a thread reply on a
/// top-level post, a branch reply on a branch root. So a thread reply naming
/// itself as its root has no valid anchor.
fn role_kind(c: &str, an: &str) -> String {
    format!(
        "((({tl} OR {brt}) AND {an}.uri = {c}.uri) OR ({tr} AND {an_tl}) OR ({brr} AND {an_brt}))",
        tl = is_top_level(c),
        brt = is_branch_root(c),
        tr = is_thread_reply(c),
        an_tl = is_top_level(an),
        brr = is_branch_reply(c),
        an_brt = is_branch_root(an),
    )
}

/// `c` anchors on itself: a top-level post or a branch root (§2.1).
fn self_anchored() -> String {
    format!("({} OR {})", is_top_level("c"), is_branch_root("c"))
}

/// The anchor of a `c` row that does not anchor on itself: a thread
/// reply's root, a branch reply's branch root (`br` is its expression);
/// NULL otherwise.
fn other_anchor(br: &str) -> String {
    format!(
        "CASE WHEN {tr} THEN c.reply_root_uri WHEN {brr} THEN {br} END",
        tr = is_thread_reply("c"),
        brr = is_branch_reply("c"),
    )
}

/// The key of a `(parent, root)` pair in the per-key statement's maps
/// (`brm`, `pvm`): the two URIs joined by a space, which no URI contains.
fn pair_key(parent: &str, root: &str) -> String {
    format!("({parent} || ' ' || {root})")
}

/// The branch root of `c`'s `(parent, root)` key, from the map `map`
/// (`bdm`, by a climbed row's URI and context; `brm` in the per-key
/// reference).
fn br_of_c(map: &str) -> String {
    format!("((SELECT m FROM {map}) ->> (c.reply_parent_uri || ' ' || c.reply_root_uri))")
}

/// Why the per-key results are maps (B-5 part (3), 2026-10-17): a statement's
/// CTEs carry the planner's estimate of `c`, which a shape's filters can put
/// at 1 row when thousands come back. Joined back to `c` by equality, a CTE
/// is then scanned once per row (a nested loop over two CTE scans, 25M
/// comparisons for 5 000 rows). Each per-key result is instead folded into
/// one `jsonb` object, read once as an init plan, and looked up per row by
/// key, a binary search whatever the estimate.
///
/// The anchors of a statement's rows that do not anchor on themselves, each
/// looked up once (the `akm` map, by the anchor's URI): rows sharing a root
/// or a branch root share one lookup. Their audiences are the `gm` map.
fn anchor_keys(s1_filter: &str, br: &str) -> String {
    format!(
        "SELECT COALESCE(jsonb_object_agg(an.uri, jsonb_build_object( \
                  'author_did', an.author_did, 'audience_uri', an.audience_uri, \
                  'reply_parent_uri', an.reply_parent_uri, 'reply_root_uri', an.reply_root_uri)), '{{}}'::jsonb) AS m \
         FROM (SELECT DISTINCT {other} AS k FROM c {s1_filter}) d \
         JOIN private_posts an ON an.uri = d.k",
        other = other_anchor(br),
    )
}

/// The governing audiences of the anchors in `akm` (the `gm` map, by the
/// audience's URI).
const AUDIENCE_KEYS: &str = "SELECT COALESCE(jsonb_object_agg(g.uri, jsonb_build_object( \
       'owner_did', g.owner_did, 'mode', g.mode, 'members', to_jsonb(g.members))), '{}'::jsonb) AS m \
     FROM private_audiences g \
     WHERE g.uri IN (SELECT DISTINCT v.value ->> 'audience_uri' FROM akm, jsonb_each(akm.m) v)";

/// `d` is listed in G's `members`: G's own array for a row that anchors on
/// itself, else the `gm` entry's (`a.members_j`); `mapped` is false where `a`
/// is a `private_audiences` row (the walk).
fn listed(d: &str, mapped: bool) -> String {
    if mapped {
        format!("COALESCE({d} = ANY(a.members), a.members_j ? {d})")
    } else {
        format!("{d} = ANY(a.members)")
    }
}

/// The FROM fragment joining `c`'s author (`po`), its anchor (`an`) and the
/// governing audience G (`a`) (§3.1). A row that anchors on itself is its
/// own anchor (its row as `c` read it) and G is its own audience, looked up
/// directly; any other row's anchor and G come from the `akm` and `gm` maps,
/// by the anchor's URI. `an` and `a` are the columns either way, as a lookup
/// by the anchor's URI gives them; G's members are `a.members` for the
/// first and `a.members_j` for the second.
fn anchor_join(br: &str) -> String {
    let own = self_anchored();
    let pick = |own_col: &str, map_col: &str, name: &str| format!("CASE WHEN {own} THEN {own_col} ELSE {map_col} END AS {name}");
    format!(
        "LEFT JOIN dids pod ON pod.did = c.author_did LEFT JOIN actors po ON po.id = pod.id \
         CROSS JOIN LATERAL (SELECT (SELECT m FROM akm) -> {other} AS v) ak \
         CROSS JOIN LATERAL (SELECT (SELECT m FROM gm) -> (ak.v ->> 'audience_uri') AS v) gk \
         LEFT JOIN private_audiences a0 ON a0.uri = CASE WHEN {own} THEN c.audience_uri END \
         CROSS JOIN LATERAL (SELECT {an_uri}, {an_author}, {an_audience}, {an_parent}, {an_root}) an \
         CROSS JOIN LATERAL (SELECT {a_uri}, {a_owner}, {a_mode}, {a_members}, \
           CASE WHEN {own} THEN NULL ELSE gk.v -> 'members' END AS members_j) a",
        other = other_anchor(br),
        an_uri = pick("c.uri", &format!("CASE WHEN ak.v IS NOT NULL THEN {} END", other_anchor(br)), "uri"),
        an_author = pick("c.author_did", "ak.v ->> 'author_did'", "author_did"),
        an_audience = pick("c.audience_uri", "ak.v ->> 'audience_uri'", "audience_uri"),
        an_parent = pick("c.reply_parent_uri", "ak.v ->> 'reply_parent_uri'", "reply_parent_uri"),
        an_root = pick("c.reply_root_uri", "ak.v ->> 'reply_root_uri'", "reply_root_uri"),
        a_uri = pick("a0.uri", "CASE WHEN gk.v IS NOT NULL THEN ak.v ->> 'audience_uri' END", "uri"),
        a_owner = pick("a0.owner_did", "gk.v ->> 'owner_did'", "owner_did"),
        a_mode = pick("a0.mode", "gk.v ->> 'mode'", "mode"),
        a_members = pick("a0.members", "NULL::text[]", "members"),
    )
}

/// O's account status: the joined author's when O wrote `c`, else one
/// lookup.
fn ao_status() -> &'static str {
    "CASE WHEN an.author_did = c.author_did THEN po.account_status \
     ELSE (SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = an.author_did) END"
}

/// `d` stands under G (`a` in scope) as O's (`o`) writer (§2.4): by the
/// PDS's write rule for the mode. `verified` is O's follow-verification
/// flag, used only under `following`.
fn standing(d: &str, o: &str, verified: &str, mapped: bool) -> String {
    format!(
        "CASE COALESCE(a.mode, 'list') \
           WHEN 'list' THEN {listed} \
           WHEN 'followers' THEN {follower} \
           WHEN 'everyone' THEN true \
           WHEN 'following' THEN {follows} AND {verified} \
           ELSE false END",
        follower = follow_edge(d, o),
        follows = owner_follows(o, d),
        listed = listed(d, mapped),
    )
}

/// Rule 8 (§2.2): the reader `$1` is inside G (`a`), by HEAD's reader arms
/// verbatim: in memory for `list`, one probe for `followers`, two for
/// `following`.
fn reader_inside() -> String {
    format!(
        "CASE COALESCE(a.mode, 'list') \
           WHEN 'list' THEN {listed} \
           WHEN 'followers' THEN a.owner_did = $1 OR {follower} \
           WHEN 'everyone' THEN true \
           WHEN 'following' THEN a.owner_did = $1 OR ({follows} AND {verified}) \
           ELSE false END",
        follower = follow_edge("$1", "a.owner_did"),
        follows = owner_follows("a.owner_did", "$1"),
        verified = follows_verified("a.owner_did"),
        listed = listed("$1", true),
    )
}

/// Stage 1 (§3.1) for a row `c` by W ≠ V, cheapest term first (review 13,
/// LB1): the anchor and its kind, the owned audiences and G's row, all in
/// memory; rule 8; the gate on the post and rule 4; the anchor's gate;
/// rule 7 against O; condition 4 and W's standing. One `AND` of terms with
/// no side effects, wrapped in `COALESCE(…, false)` by its caller, so its
/// order changes only which terms PostgreSQL evaluates, never its value.
fn stage1_ok() -> String {
    stage1_terms(true).join(" AND ")
}

/// [`stage1_ok`]'s terms, in its order; without rule 8 when `inside` is
/// false (the pre-release count asks with no reader).
fn stage1_terms(inside: bool) -> Vec<String> {
    let mut terms = vec![
        // (1) in memory: a stored anchor of its role's kind (review 13,
        // m1), under its own author's audience; P under O's (5.2); rule 6.
        "an.uri IS NOT NULL".to_string(),
        role_kind("c", "an"),
        owned("an.audience_uri", "an.author_did"),
        owned("c.audience_uri", "an.author_did"),
        "a.uri IS NOT NULL".to_string(),
    ];
    if inside {
        // (2) rule 8, HEAD's reader arms.
        terms.push(reader_inside());
    }
    terms.extend([
        // (3) the gate on P, then rule 4.
        gate("c.uri", "c.author_did", "po.account_status"),
        format!("NOT {}", blocked("$1", "c.author_did")),
        // (4) the anchor's gate; skipped when the anchor is P.
        format!("(an.uri = c.uri OR {})", gate("an.uri", "an.author_did", &format!("({})", ao_status()))),
        // (5) rule 7 against O (V–O, then W–O, also W's condition 3),
        // condition 4 and W's standing.
        format!("(an.author_did = $1 OR an.author_did = c.author_did OR NOT {})", blocked("$1", "an.author_did")),
        format!("(c.author_did = an.author_did OR NOT {})", blocked("c.author_did", "an.author_did")),
        format!(
            "(c.author_did = an.author_did OR (({}) = 'active' AND {}))",
            ao_status(),
            standing("c.author_did", "an.author_did", &follows_verified("an.author_did"), true)
        ),
    ]);
    terms
}

/// [`stage1_terms`] for the T-52 like-with-like check, which re-orders them.
#[cfg(any(test, feature = "testing"))]
pub(super) fn stage1_terms_for_tests() -> Vec<String> {
    stage1_terms(true)
}

/// `c` is walked (§3.1): every reply but an owner thread reply.
fn needs_walk() -> String {
    format!(
        "NOT ({} OR {} OR ({} AND c.author_did = an.author_did))",
        is_top_level("c"),
        is_branch_root("c"),
        is_thread_reply("c")
    )
}

/// The branch root the chain from `parent` reaches under `root` (§3.1):
/// the structural lookup, primary keys and the root column only, at most
/// `cap` rows. NULL when none is found. The one-row form only
/// ([`walked_one`]); every other statement uses descent 1.
fn branch_root_of(parent: &str, root: &str, cap: u32) -> String {
    format!(
        "(WITH RECURSIVE up(uri, parent, hop) AS ( \
            SELECT s.uri, s.reply_parent_uri, 1 FROM private_posts s \
            WHERE s.uri = {parent} AND s.reply_root_uri = {root} \
            UNION ALL \
            SELECT s.uri, s.reply_parent_uri, u.hop + 1 \
            FROM up u JOIN private_posts s ON s.uri = u.parent \
            WHERE u.hop < {cap} AND {up_private} AND s.reply_root_uri = {root} \
          ) \
          SELECT up.uri FROM up WHERE NOT {top_private} LIMIT 1)",
        up_private = is_private("u.parent"),
        top_private = is_private("up.parent"),
    )
}

/// The walk's step test (§2.3, §2.4) for the stored row `s` against the key
/// row `k` (`reply_parent_uri`, `reply_root_uri`, `owner`), with G (`a`) and
/// O's flag (`fv.ok`) in scope.
fn walk_step() -> String {
    let thread = is_private("k.reply_root_uri");
    format!(
        "(s.reply_root_uri = k.reply_root_uri OR ({thread} AND s.uri = k.reply_root_uri)) \
         AND {owned} \
         AND {gate} \
         AND (s.author_did = k.owner OR ( \
               NOT {reader_author} \
               AND NOT {author_owner} \
               AND {standing}))",
        owned = owned("s.audience_uri", "k.owner"),
        // A key reaches the walk only from a row whose stage 1 passed, and a
        // walked row's anchor is not the row itself, so stage 1 gated the
        // anchor and with it O's status, in this statement's snapshot: a
        // step by O needs no status lookup of its own.
        gate = gate_shows(
            "s.uri",
            "s.author_did",
            "CASE WHEN s.author_did = k.owner THEN NULL ELSE (SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = s.author_did) END",
            "CASE WHEN s.author_did = k.owner THEN NULL ELSE s.author_did END"
        ),
        reader_author = blocked("$1", "s.author_did"),
        author_owner = blocked("s.author_did", "k.owner"),
        standing = standing("s.author_did", "k.owner", "COALESCE(fv.ok, false)", false),
    )
}

/// The walk's stop for the `up` row `u` (§2.3): a thread's walk stops at the
/// root or at the first thread reply by O (a "none"-kind row by O is not
/// one); a branch's at the branch root, the first row whose parent is not a
/// `postPrivate` record.
fn walk_stop(u: &str) -> String {
    let thread = is_private("k.reply_root_uri");
    let parent_private = is_private(&format!("{u}.parent"));
    format!(
        "CASE WHEN {thread} THEN {u}.uri = k.reply_root_uri OR ({u}.author = k.owner AND {parent_private}) \
              ELSE NOT {parent_private} END"
    )
}

/// The walk's rows (§2.3): the recursive CTE `up` from `k`'s parent through
/// stored rows, at most `cap`, each tested inside the recursion, so the walk
/// ends at its first failing row. A cycle fails at the cap.
fn walk_up(cap: u32) -> String {
    let step = walk_step();
    format!(
        "WITH RECURSIVE up(uri, parent, author, hop) AS ( \
             SELECT s.uri, s.reply_parent_uri, s.author_did, 1 FROM private_posts s \
             WHERE s.uri = k.reply_parent_uri AND {step} \
             UNION ALL \
             SELECT s.uri, s.reply_parent_uri, s.author_did, u.hop + 1 \
             FROM up u JOIN private_posts s ON s.uri = u.parent \
             WHERE u.hop < {cap} AND NOT ({stop_u}) AND {step} \
           )",
        stop_u = walk_stop("u"),
    )
}

/// The walk (§2.3, §2.4) for the key row `k` (`reply_parent_uri`,
/// `reply_root_uri`, `owner`), with G (`a`) and O's flag (`fv.ok`) in scope:
/// from `k`'s parent through stored rows, at most `cap`, each tested inside
/// the recursion, so the walk ends at its first failing row; true when it
/// reaches its stop. A cycle fails at the cap. The one-row form only
/// ([`walked_one`]); every other statement uses descent 2.
fn parent_verdict(cap: u32) -> String {
    format!(
        "EXISTS ( \
           {up} \
           SELECT 1 FROM up WHERE {stop_up})",
        up = walk_up(cap),
        stop_up = walk_stop("up"),
    )
}

/// The authors of the walk's rows other than O (degraded-mode design §2.5,
/// `walk_authors`): the same `up` rows as [`parent_verdict`], read a second
/// time. Every row in `up` passed the step test. An empty array when the
/// walk has no row.
fn parent_walk_authors(cap: u32) -> String {
    format!(
        "(SELECT COALESCE(array_agg(DISTINCT x.author) FILTER (WHERE x.author <> k.owner), '{{}}'::text[]) FROM ( \
           {up} \
           SELECT up.author FROM up) x)",
        up = walk_up(cap),
    )
}

/// `s1` joined to its key's walk, for a shape's final SELECT.
pub(super) const PV_JOIN: &str = "s1 CROSS JOIN LATERAL (SELECT CASE WHEN s1.reply_parent_uri IS NOT NULL AND s1.reply_root_uri IS NOT NULL \
     THEN ((SELECT m FROM pvm) -> (s1.reply_parent_uri || ' ' || s1.reply_root_uri))::boolean END AS ok) pv";

/// A row's verdict `{pass}` (§3.2): stage 1 (the gate alone for the
/// reader's own row), and the walk when the row is walked.
pub(super) const PASS: &str = "(s1.s1ok AND (s1.author_did = $1 OR NOT s1.walks OR COALESCE(pv.ok, false)))";

/// The most node rows the climbs of one statement may hold (shared-walk
/// §2.5): an internal constant, not a config key.
const CLIMB_NODES_MAX: u32 = 20_000;

/// K (shared-walk §2.5): the most chain start parents one statement may
/// have at the cap `cap`, so that its climbs hold at most about
/// [`CLIMB_NODES_MAX`] node rows. 1 250 at 16, 200 at 100.
pub(super) fn climb_keys(cap: u32) -> usize {
    usize::try_from((CLIMB_NODES_MAX / cap.max(1)).max(1)).unwrap_or(1)
}

/// The row `x` (its URI and root expressions) agrees with the context
/// `ctx` (shared-walk §2, S12 §2.3): a branch's rows claim its root; a
/// thread's rows claim it or are it.
fn agree(uri: &str, root: &str, ctx: &str) -> String {
    format!("({root} = {ctx} OR ({} AND {uri} = {ctx}))", is_private(ctx))
}

/// A branch's stop: the row whose parent (an expression) is not a
/// `postPrivate` record, its branch root.
fn bstop(parent: &str) -> String {
    format!("NOT {}", is_private(parent))
}

/// A thread's stop in the context `ctx` with owner `o`, over the climb's
/// short names of the row `x`: the root itself, or a thread reply by O.
fn tstop(x: &str, ctx: &str, o: &str) -> String {
    format!("({x}.uri = {ctx} OR ({x}.author = {o} AND {}))", is_private(&format!("{x}.parent")))
}

/// The climb (shared-walk §2.1): one recursive CTE `name` from every
/// distinct start parent of the CTE `starts` (`parent`, `root`, `owner`),
/// breadth first, by primary key, each fetched row kept once per context
/// it agrees with, at most `cap` levels; with its maps `{name}_sp` (start
/// parent to its contexts) and `{name}_sk` (the start keys). Node rows have
/// `lvl` NULL; one marker row per level carries the level, which a window
/// over the working table gives every node row of that iteration. It reads
/// `private_posts` only.
fn climb(name: &str, starts: &str, thread: bool, cap: u32) -> String {
    let stop = if thread { tstop("x", "x.ctx", "x.owner") } else { bstop("x.parent") };
    format!(
        "{name}_sp AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(g.parent, g.v), '{{}}'::jsonb) AS m FROM ( \
             SELECT s.parent, jsonb_agg(jsonb_build_object('root', s.root, 'owner', s.owner)) AS v \
             FROM {starts} s WHERE s.parent IS NOT NULL AND s.root IS NOT NULL GROUP BY s.parent) g), \
         {name}_sk AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(s.parent || ' ' || s.root, true), '{{}}'::jsonb) AS m \
           FROM {starts} s WHERE s.parent IS NOT NULL AND s.root IS NOT NULL), \
         {name}(uri, parent, root, author, audience, ctx, owner, lvl) AS ( \
           SELECT s.uri, s.reply_parent_uri, s.reply_root_uri, s.author_did, s.audience_uri, k.root, k.owner, NULL::int \
           FROM jsonb_each((SELECT m FROM {name}_sp)) d \
           CROSS JOIN LATERAL (SELECT p.uri, p.reply_parent_uri, p.reply_root_uri, p.author_did, p.audience_uri \
                               FROM private_posts p WHERE p.uri = d.key LIMIT 1) s \
           CROSS JOIN LATERAL jsonb_to_recordset(d.value) AS k(root text, owner text) \
           WHERE {agree1} \
           UNION \
           SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1 \
           UNION \
           SELECT n.* FROM ( \
             SELECT w.*, max(w.lvl) OVER () AS cur, count(w.uri) OVER () AS live FROM {name} w \
           ) x \
           CROSS JOIN LATERAL ( \
             (SELECT p.uri, p.reply_parent_uri, p.reply_root_uri, p.author_did, p.audience_uri, x.ctx, x.owner, NULL::int \
              FROM private_posts p \
              WHERE x.uri IS NOT NULL AND x.cur < {cap} AND NOT {stop} \
                AND NOT ((SELECT m FROM {name}_sk) ? (x.parent || ' ' || x.ctx)) \
                AND p.uri = x.parent AND {agree_p} \
              LIMIT 1) \
             UNION ALL \
             SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, x.lvl + 1 \
             WHERE x.uri IS NULL AND x.lvl < {cap} AND x.live > 0 \
           ) n)",
        agree1 = agree("s.uri", "s.reply_root_uri", "k.root"),
        agree_p = agree("p.uri", "p.reply_root_uri", "x.ctx"),
    )
}

/// The child map of the climb `name` (`bkids`, `tkids`): by a parent's
/// URI and context, the node rows below it, over node rows with a parent.
///
/// Here and in `wk` and `am`, rows are grouped or made distinct under the
/// "C" collation (#720, B-5 `Distinct`): the default collation compares
/// long URIs through the locale, which made sorting 40 000 keys cost more
/// than climbing to them. Under a deterministic collation equal strings
/// are equal bytes, so the groups are the same; `wk` and `am` hand their
/// columns back in the default collation.
fn kids(name: &str) -> String {
    format!(
        "SELECT COALESCE(jsonb_object_agg(g.k, g.v), '{{}}'::jsonb) AS m FROM ( \
           SELECT (r.parent || ' ' || r.ctx) COLLATE \"C\" AS k, \
                  jsonb_agg(jsonb_build_object('uri', r.uri, 'parent', r.parent, 'root', r.root, \
                                               'author', r.author, 'audience', r.audience)) AS v \
           FROM {name} r WHERE r.uri IS NOT NULL AND r.parent IS NOT NULL AND r.ctx IS NOT NULL GROUP BY 1) g"
    )
}

/// The walk's row test `ok` (shared-walk §2.4) for the row `e` (short
/// names) in the context `ctx` with O `o` and G `g`: agreement and O's
/// audience in memory, its author's memo entry (`amm`), and the post's own
/// `!takedown` or `!hide` label. NULL reads as false.
fn walk_ok(e: &str, ctx: &str, o: &str, g: &str) -> String {
    format!(
        "COALESCE({agree} AND {owned} \
           AND ((SELECT m FROM amm) ->> ({e}.author || ' ' || {o} || ' ' || {g}))::boolean \
           AND NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject = {e}.uri AND l.val IN ('!takedown', '!hide')), false)",
        agree = agree(&format!("{e}.uri"), &format!("{e}.root"), ctx),
        owned = owned(&format!("{e}.audience"), o),
    )
}

/// One candidate statement (§3.2; shared-walk §2): `c` is the shape's own
/// SELECT of [`COLS`] and its order keys and outputs, `s1_filter` restricts
/// the rows stage 1 reads (`getQuotes`' refs arm is not prefiltered), and
/// `final_` reads [`PV_JOIN`]. Every chain key of the statement shares one
/// climb before stage 1 (branch roots, descent 1) and one after it for
/// walked thread keys; the walk is descent 2 over the climbed rows, with
/// each author's terms evaluated once per `(author, O, G)`.
pub(super) fn walked(c: &str, s1_filter: &str, final_: &str, cap: u32) -> String {
    #[cfg(any(test, feature = "testing"))]
    if PER_KEY.with(std::cell::Cell::get) {
        return walked_per_key(c, s1_filter, final_, cap);
    }
    walked_with(c, s1_filter, final_, cap, &stage1_ok())
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    /// Tests only (shared-walk T-60): [`walked`] builds the per-key
    /// reference on this thread while set.
    pub(super) static PER_KEY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// [`walked`] with stage 1's text given.
fn walked_with(c: &str, s1_filter: &str, final_: &str, cap: u32, stage1: &str) -> String {
    let thread_root = |r: &str| is_private(&format!("{r}.root"));
    format!(
        "WITH RECURSIVE c AS MATERIALIZED ({c}), \
         bk AS MATERIALIZED ( \
           SELECT DISTINCT c.reply_parent_uri AS parent, c.reply_root_uri AS root, NULL::text AS owner \
           FROM c WHERE {branch_reply}), \
         {bcl}, \
         bkids AS MATERIALIZED ({bkids}), \
         bd(uri, parent, root, author, audience, ctx, broot, d) AS ( \
           SELECT r.uri, r.parent, r.root, r.author, r.audience, r.ctx, r.uri, 1 \
           FROM bcl r WHERE r.uri IS NOT NULL AND {bstop_r} \
           UNION ALL \
           SELECT e.uri, e.parent, e.root, e.author, e.audience, x.ctx, x.broot, x.d + 1 \
           FROM bd x \
           CROSS JOIN LATERAL jsonb_to_recordset((SELECT m FROM bkids) -> (x.uri || ' ' || x.ctx)) \
                AS e(uri text, parent text, root text, author text, audience text) \
           WHERE x.d < {cap} AND NOT {bstop_e}), \
         bdm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(b.uri || ' ' || b.ctx, b.broot), '{{}}'::jsonb) AS m FROM bd b \
           WHERE b.uri IS NOT NULL AND b.ctx IS NOT NULL), \
         akm AS MATERIALIZED ({anchors}), \
         gm AS MATERIALIZED ({AUDIENCE_KEYS}), \
         s1 AS MATERIALIZED ( \
           SELECT c.*, an.uri AS anchor, an.author_did AS owner, an.audience_uri AS gov, \
                  COALESCE(CASE WHEN c.author_did = $1 THEN {gate} ELSE {stage1} END, false) AS s1ok, \
                  COALESCE({walks}, true) AS walks \
           FROM c {join} {s1_filter}), \
         wk AS MATERIALIZED ( \
           SELECT {wk_cols} FROM ( \
             SELECT DISTINCT {wk_c} \
             FROM s1 WHERE s1.s1ok AND s1.walks AND s1.author_did <> $1) x), \
         wkm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(k.parent || ' ' || k.root, true), '{{}}'::jsonb) AS m FROM wk k \
           WHERE k.parent IS NOT NULL AND k.root IS NOT NULL), \
         wbm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(k.root || ' ' || k.anchor, jsonb_build_object('owner', k.owner, 'gov', k.gov)), '{{}}'::jsonb) AS m \
           FROM wk k WHERE k.root IS NOT NULL AND k.anchor IS NOT NULL AND NOT {wk_thread}), \
         wtm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(k.root, jsonb_build_object('owner', k.owner, 'gov', k.gov)), '{{}}'::jsonb) AS m \
           FROM wk k WHERE k.root IS NOT NULL AND {wk_thread}), \
         tk AS MATERIALIZED (SELECT DISTINCT k.parent, k.root, k.owner FROM wk k WHERE {wk_thread}), \
         {tcl}, \
         tkids AS MATERIALIZED ({tkids}), \
         am AS MATERIALIZED ( \
           SELECT q.d, q.o, q.g, COALESCE( \
             NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject = q.d AND l.val = '!takedown') \
             AND (q.d = q.o OR ( \
               NOT {am_hidden} \
               AND NOT {reader_author} \
               AND NOT {author_owner} \
               AND {standing})), false) AS ok \
           FROM (SELECT y.d COLLATE \"default\" AS d, y.o COLLATE \"default\" AS o, y.g COLLATE \"default\" AS g FROM ( \
                 SELECT DISTINCT u.d COLLATE \"C\" AS d, u.o COLLATE \"C\" AS o, u.g COLLATE \"C\" AS g FROM ( \
                   SELECT b.author AS d, v.v ->> 'owner' AS o, v.v ->> 'gov' AS g \
                   FROM bd b CROSS JOIN LATERAL (SELECT (SELECT m FROM wbm) -> (b.ctx || ' ' || b.broot) AS v OFFSET 0) v \
                   WHERE v.v IS NOT NULL \
                   UNION ALL \
                   SELECT r.author, r.owner, (SELECT m FROM wtm) -> r.ctx ->> 'gov' FROM tcl r WHERE r.uri IS NOT NULL) u \
                 WHERE u.d IS NOT NULL AND u.o IS NOT NULL AND u.g IS NOT NULL) y) q \
           LEFT JOIN private_audiences a ON a.uri = q.g \
           LEFT JOIN LATERAL (SELECT CASE WHEN a.mode = 'following' THEN {owner_verified} END AS ok) fv ON true), \
         amm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(am.d || ' ' || am.o || ' ' || am.g, am.ok), '{{}}'::jsonb) AS m FROM am), \
         wd(uri, ctx, owner, gov, d) AS ( \
           SELECT s.uri, s.ctx, s.owner, s.gov, 1 FROM ( \
             SELECT * FROM ( \
               SELECT b.uri, b.root, b.author, b.audience, b.ctx, gv.v ->> 'owner' AS owner, gv.v ->> 'gov' AS gov \
               FROM bd b CROSS JOIN LATERAL (SELECT (SELECT m FROM wbm) -> (b.ctx || ' ' || b.uri) AS v OFFSET 0) gv \
               WHERE b.d = 1 AND gv.v IS NOT NULL \
               UNION ALL \
               SELECT r.uri, r.root, r.author, r.audience, r.ctx, r.owner, (SELECT m FROM wtm) -> r.ctx ->> 'gov' \
               FROM tcl r WHERE r.uri IS NOT NULL AND {tstop_r}) u \
             OFFSET 0) s \
           WHERE {ok_s} \
           UNION ALL \
           SELECT e.uri, x.ctx, x.owner, x.gov, x.d + 1 \
           FROM wd x \
           CROSS JOIN LATERAL jsonb_to_recordset( \
                  (CASE WHEN {x_thread} THEN (SELECT m FROM tkids) ELSE (SELECT m FROM bkids) END) -> (x.uri || ' ' || x.ctx)) \
                AS e(uri text, parent text, root text, author text, audience text) \
           WHERE x.d < {cap} \
             AND NOT (CASE WHEN {x_thread} THEN {tstop_e} ELSE {bstop_e} END) \
             AND {ok_e}), \
         pvm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg(w.uri || ' ' || w.ctx, true), '{{}}'::jsonb) AS m FROM wd w \
           WHERE w.uri IS NOT NULL AND w.ctx IS NOT NULL AND (SELECT m FROM wkm) ? (w.uri || ' ' || w.ctx)) \
         {final_}",
        branch_reply = is_branch_reply("c"),
        wk_c = "s1.reply_parent_uri COLLATE \"C\" AS parent, s1.reply_root_uri COLLATE \"C\" AS root, \
                s1.anchor COLLATE \"C\" AS anchor, s1.owner COLLATE \"C\" AS owner, s1.gov COLLATE \"C\" AS gov",
        wk_cols = "x.parent COLLATE \"default\" AS parent, x.root COLLATE \"default\" AS root, \
                   x.anchor COLLATE \"default\" AS anchor, x.owner COLLATE \"default\" AS owner, x.gov COLLATE \"default\" AS gov",
        bcl = climb("bcl", "bk", false, cap),
        bkids = kids("bcl"),
        bstop_r = bstop("r.parent"),
        bstop_e = bstop("e.parent"),
        gate = gate("c.uri", "c.author_did", "po.account_status"),
        walks = needs_walk(),
        anchors = anchor_keys(s1_filter, &br_of_c("bdm")),
        join = anchor_join(&br_of_c("bdm")),
        wk_thread = thread_root("k"),
        tcl = climb("tcl", "tk", true, cap),
        tkids = kids("tcl"),
        am_hidden = status_hides("(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = q.d)", "q.d"),
        reader_author = blocked("$1", "q.d"),
        author_owner = blocked("q.d", "q.o"),
        standing = standing("q.d", "q.o", "COALESCE(fv.ok, false)", false),
        owner_verified = follows_verified("q.o"),
        ok_s = walk_ok("s", "s.ctx", "s.owner", "s.gov"),
        tstop_r = tstop("r", "r.ctx", "r.owner"),
        x_thread = is_private("x.ctx"),
        tstop_e = tstop("e", "x.ctx", "x.owner"),
        ok_e = walk_ok("e", "x.ctx", "x.owner", "x.gov"),
    )
}

/// S12's statement as built before the shared walk (shared-walk T-60's
/// reference): one branch-root lookup and one walk per distinct key, as
/// correlated SubPlans.
#[cfg(any(test, feature = "testing"))]
pub(super) fn walked_per_key(c: &str, s1_filter: &str, final_: &str, cap: u32) -> String {
    walked_per_key_with(c, s1_filter, final_, cap, &stage1_ok())
}

/// The one-row form of [`walked`], for fact 8 (#720, B-5's ordinary
/// pages): with at most one row in `c` there is at most one key, so the
/// shared climb has nothing to share, and S12's per-key form gives the same
/// verdict (T-60 holds the two equal on every statement) with a smaller
/// plan. The oracle reads fact 8 once per pipeline read, so the larger
/// plan's executor start-up cost about 0.2 ms a read. Use only where `c`
/// holds at most one row: the per-key walk is not bounded by the chunk rule.
pub(super) fn walked_one(c: &str, s1_filter: &str, final_: &str, cap: u32) -> String {
    walked_per_key_with(c, s1_filter, final_, cap, &stage1_ok())
}

/// [`walked_per_key`] with stage 1's text given.
fn walked_per_key_with(c: &str, s1_filter: &str, final_: &str, cap: u32, stage1: &str) -> String {
    walked_per_key_extra(c, s1_filter, final_, cap, stage1, "")
}

/// [`walked_per_key_with`] with `pv_extra` (a leading comma and more
/// columns of `pv`, or nothing) after its verdict.
fn walked_per_key_extra(c: &str, s1_filter: &str, final_: &str, cap: u32, stage1: &str, pv_extra: &str) -> String {
    format!(
        "WITH c AS MATERIALIZED ({c}), \
         br AS MATERIALIZED ( \
           SELECT k.parent, k.root, {branch_root} AS branch_root \
           FROM (SELECT DISTINCT c.reply_parent_uri AS parent, c.reply_root_uri AS root \
                 FROM c WHERE {branch_reply}) k), \
         brm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg({br_key}, br.branch_root), '{{}}'::jsonb) AS m FROM br), \
         akm AS MATERIALIZED ({anchors}), \
         gm AS MATERIALIZED ({AUDIENCE_KEYS}), \
         s1 AS MATERIALIZED ( \
           SELECT c.*, an.uri AS anchor, an.author_did AS owner, an.audience_uri AS gov, \
                  COALESCE(CASE WHEN c.author_did = $1 THEN {gate} ELSE {stage1} END, false) AS s1ok, \
                  COALESCE({walks}, true) AS walks \
           FROM c {join} {s1_filter}), \
         pv AS MATERIALIZED ( \
           SELECT k.reply_parent_uri, k.reply_root_uri, COALESCE({verdict}, false) AS ok{pv_extra} \
           FROM (SELECT DISTINCT s1.reply_parent_uri, s1.reply_root_uri, s1.owner, s1.gov \
                 FROM s1 WHERE s1.s1ok AND s1.walks AND s1.author_did <> $1) k \
           LEFT JOIN private_audiences a ON a.uri = k.gov \
           LEFT JOIN LATERAL (SELECT CASE WHEN a.mode = 'following' THEN {owner_verified} END AS ok) fv ON true), \
         pvm AS MATERIALIZED ( \
           SELECT COALESCE(jsonb_object_agg({pv_key}, pv.ok), '{{}}'::jsonb) AS m FROM pv \
           WHERE pv.reply_parent_uri IS NOT NULL AND pv.reply_root_uri IS NOT NULL) \
         {final_}",
        branch_root = branch_root_of("k.parent", "k.root", cap),
        branch_reply = is_branch_reply("c"),
        gate = gate("c.uri", "c.author_did", "po.account_status"),
        walks = needs_walk(),
        anchors = anchor_keys(s1_filter, &br_of_c("brm")),
        join = anchor_join(&br_of_c("brm")),
        verdict = parent_verdict(cap),
        owner_verified = follows_verified("k.owner"),
        br_key = pair_key("br.parent", "br.root"),
        pv_key = pair_key("pv.reply_parent_uri", "pv.reply_root_uri"),
    )
}

/// The facts the oracle reads from fact 8 (§3.2): O, G, stage 1, the
/// verdict without the reader's own arm, and whether the post has a valid
/// anchor of which its own audience is O's (§2.1, §2.6).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Fact8 {
    pub owner: Option<String>,
    pub gov: Option<String>,
    pub s1ok: bool,
    pub verdict: bool,
    pub anchored: bool,
}

/// Fact 8's statement (§3.2): `$1` the reader, `$2` the post. One row
/// whenever the post is stored, with no WHERE on the verdict.
pub(super) fn fact8_statement(cap: u32) -> String {
    let c = format!("SELECT {COLS} FROM private_posts p WHERE p.uri = $2");
    walked_one(&c, "", &fact8_final(), cap)
}

/// Fact 8's final SELECT over [`PV_JOIN`], one row per `s1` row.
pub(super) fn fact8_final() -> String {
    format!(
        "SELECT s1.owner, s1.gov, s1.s1ok, COALESCE(s1.s1ok AND (NOT s1.walks OR pv.ok), false), \
           COALESCE(an.uri IS NOT NULL AND {role} AND {anchor_owned} AND {post_owned} AND {anchor_gate}, false) \
         FROM {PV_JOIN} LEFT JOIN private_posts an ON an.uri = s1.anchor",
        role = role_kind("s1", "an"),
        anchor_owned = owned("an.audience_uri", "an.author_did"),
        post_owned = owned("s1.audience_uri", "an.author_did"),
        anchor_gate = gate("an.uri", "an.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = an.author_did)"),
    )
}

/// Fact 8 for `reader` and the post `uri`; the default when no row is
/// stored.
///
/// # Errors
///
/// Database errors.
pub(super) async fn fact8(pool: &PgPool, reader: &str, uri: &str, cap: impl Into<Chain>) -> Result<Fact8, sqlx::Error> {
    type Row = (Option<String>, Option<String>, bool, bool, bool);
    let chain = cap.into();
    let row: Option<Row> = sqlx::query_as(&chain.apply(fact8_statement(chain.hops))).bind(reader).bind(uri).fetch_optional(pool).await?;
    Ok(row.map_or_else(Fact8::default, |(owner, gov, s1ok, verdict, anchored)| Fact8 {
        owner,
        gov,
        s1ok,
        verdict,
        anchored,
    }))
}

/// Fact 8 with its walk's authors (degraded-mode design §2.5): `$1` the
/// reader, `$2` the post. The same statement as [`fact8_statement`] with
/// `pv` also returning the authors of the walk's rows other than O, from the
/// same snapshot as the verdict. Used only while degraded with the head
/// fallback on; [`fact8_statement`] is unchanged.
pub(super) fn fact8_with_authors_statement(cap: u32) -> String {
    let c = format!("SELECT {COLS} FROM private_posts p WHERE p.uri = $2");
    let extra = format!(", {} AS authors", parent_walk_authors(cap));
    walked_per_key_extra(&c, "", &fact8_with_authors_final(), cap, &stage1_ok(), &extra)
}

/// [`fact8_final`] with the walk's authors: at most one `c` row, so at most
/// one `pv` row; none when the post is not walked (or is the reader's own).
fn fact8_with_authors_final() -> String {
    format!(
        "SELECT s1.owner, s1.gov, s1.s1ok, COALESCE(s1.s1ok AND (NOT s1.walks OR pv.ok), false), \
           COALESCE(an.uri IS NOT NULL AND {role} AND {anchor_owned} AND {post_owned} AND {anchor_gate}, false), \
           COALESCE((SELECT x.authors FROM pv x LIMIT 1), '{{}}'::text[]) \
         FROM {PV_JOIN} LEFT JOIN private_posts an ON an.uri = s1.anchor",
        role = role_kind("s1", "an"),
        anchor_owned = owned("an.audience_uri", "an.author_did"),
        post_owned = owned("s1.audience_uri", "an.author_did"),
        anchor_gate = gate("an.uri", "an.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = an.author_did)"),
    )
}

/// [`fact8`] with the authors of the rows its walk visited, other than O
/// (degraded-mode design §2.5, `walk_authors`); the default and no authors
/// when no row is stored.
///
/// # Errors
///
/// Database errors.
pub(super) async fn fact8_with_authors(pool: &PgPool, reader: &str, uri: &str, cap: impl Into<Chain>) -> Result<(Fact8, Vec<String>), sqlx::Error> {
    let chain = cap.into();
    type Row = (Option<String>, Option<String>, bool, bool, bool, Vec<String>);
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::noted::note("fact8_with_authors");
    let row: Option<Row> = sqlx::query_as(&chain.apply(fact8_with_authors_statement(chain.hops))).bind(reader).bind(uri).fetch_optional(pool).await?;
    Ok(row.map_or_else(Default::default, |(owner, gov, s1ok, verdict, anchored, authors)| {
        (Fact8 { owner, gov, s1ok, verdict, anchored }, authors)
    }))
}

/// One post's climb (degraded-mode design §2.2, §2.6): its key, and whether
/// it is walked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Climbed {
    pub parent: Option<String>,
    pub root: Option<String>,
    /// Every reply but O's own thread reply (the read rule's `needs_walk`,
    /// O taken from the root's URI): only these have a climb.
    pub walked: bool,
    /// The authors of the rows the structural climb from the post's parent
    /// visits, the stop row included; empty when not walked.
    pub authors: Vec<String>,
}

/// The climb statement (degraded-mode design §2.2, §2.6): `$1` the posts'
/// URIs, `$2` the cap. For each stored post: its key, whether it is walked,
/// and for a walked one the authors of the rows the structural climb from
/// its parent visits, by primary key, each agreeing on its root, stopping
/// where the walk stops (a thread at the root or at a thread reply by the
/// root's author; a branch at the first row whose parent is not a
/// `postPrivate`) or at `$2` rows, the stop row included. It ignores the
/// walk's step tests, so it visits every row the walk can. Siblings share
/// one climb. Reads `private_posts` only.
pub(super) fn climb_authors_statement() -> String {
    let thread = is_private("u.kr");
    let parent_private = is_private("u.parent");
    format!(
        "WITH RECURSIVE p AS MATERIALIZED ( \
           SELECT c.uri, c.reply_parent_uri AS parent, c.reply_root_uri AS root, \
                  COALESCE(NOT ({top} OR {broot} OR ({treply} AND c.author_did = split_part(c.reply_root_uri, '/', 3))), true) AS walked \
           FROM private_posts c WHERE c.uri = ANY($1)), \
         k AS MATERIALIZED (SELECT DISTINCT p.parent, p.root FROM p WHERE p.walked AND p.parent IS NOT NULL AND p.root IS NOT NULL), \
         up(kp, kr, uri, parent, author, hop) AS ( \
           SELECT k.parent, k.root, s.uri, s.reply_parent_uri, s.author_did, 1 \
           FROM k JOIN private_posts s ON s.uri = k.parent \
           WHERE {agree_first} \
           UNION ALL \
           SELECT u.kp, u.kr, s.uri, s.reply_parent_uri, s.author_did, u.hop + 1 \
           FROM up u JOIN private_posts s ON s.uri = u.parent \
           WHERE u.hop < $2 \
             AND NOT (CASE WHEN {thread} THEN u.uri = u.kr OR (u.author = split_part(u.kr, '/', 3) AND {parent_private}) \
                           ELSE NOT {parent_private} END) \
             AND {agree_next}), \
         a AS (SELECT up.kp, up.kr, array_agg(DISTINCT up.author) AS authors FROM up GROUP BY up.kp, up.kr) \
         SELECT p.uri, p.parent, p.root, p.walked, COALESCE(a.authors, '{{}}'::text[]) \
         FROM p LEFT JOIN a ON a.kp = p.parent AND a.kr = p.root",
        top = is_top_level("c"),
        broot = is_branch_root("c"),
        treply = is_thread_reply("c"),
        agree_first = agree("s.uri", "s.reply_root_uri", "k.root"),
        agree_next = agree("s.uri", "s.reply_root_uri", "u.kr"),
    )
}

/// [`climb_authors_statement`] for `uris`: at most [`climb_keys`]`(cap)`
/// posts per statement, sliced past that in one [`SLICED`] transaction. By
/// URI; a URI with no stored row is absent.
///
/// # Errors
///
/// Database errors.
pub(super) async fn climb_authors(pool: &PgPool, uris: &[String], cap: u32) -> Result<HashMap<String, Climbed>, sqlx::Error> {
    type Row = (String, Option<String>, Option<String>, bool, Vec<String>);
    let mut out = HashMap::new();
    if uris.is_empty() {
        return Ok(out);
    }
    let sql = climb_authors_statement();
    let k = climb_keys(cap).max(1);
    let cap = i32::try_from(cap).unwrap_or(i32::MAX);
    let rows: Vec<Row> = if uris.len() <= k {
        #[cfg(any(test, feature = "testing"))]
        crate::test_support::noted::note("climb_authors");
        sqlx::query_as(&sql).bind(uris).bind(cap).fetch_all(pool).await?
    } else {
        let mut tx = pool.begin_with(SLICED).await?;
        let mut rows = Vec::new();
        for slice in uris.chunks(k) {
            #[cfg(any(test, feature = "testing"))]
            crate::test_support::noted::note("climb_authors");
            let part: Vec<Row> = sqlx::query_as(&sql).bind(slice).bind(cap).fetch_all(&mut *tx).await?;
            rows.extend(part);
        }
        tx.commit().await?;
        rows
    };
    for (uri, parent, root, walked, authors) in rows {
        out.insert(uri, Climbed { parent, root, walked, authors: if walked { authors } else { Vec::new() } });
    }
    Ok(out)
}

// ---- `notServed` ----
//
// The read rule's statement with the reader removed: `$1` is bound to the
// empty string, which no stored row names (every stored DID passed
// `Did::is_valid`), so every reader-relative term is inert and no row takes
// the self arm; stage 1 drops rule 8. What is left is the verdict for a
// reader about whom nothing is known.

/// The four columns of the `notServed` statement for one of the author's
/// rows (§4.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct NotServedRow {
    /// The read rule passes for a clean reader.
    pub served: bool,
    /// Fact 8's `anchored`, and G's row is stored.
    pub placed: bool,
    /// The author is O, or O is `active`, the author and O have no block,
    /// and the author stands under G.
    pub standing_ok: bool,
    /// The chain above is `cap` rows long without reaching its stop (only
    /// for walked rows that are not served).
    pub capped: bool,
}

/// The post-level thread reasons a post is not served (§4.1): `placement`,
/// `standing`, `chainCap`. All false when the post is served.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ThreadFault {
    pub placement: bool,
    pub standing: bool,
    pub chain_cap: bool,
}

impl ThreadFault {
    /// The reasons from the statement's columns (§4.1). `placement` is also
    /// the catch-all: a post that is placed, standing and not capped but not
    /// served has a fault in its chain, so a post not served always has a
    /// reason.
    pub(super) fn of(row: NotServedRow) -> Self {
        if row.served {
            return Self::default();
        }
        Self {
            placement: !row.placed || (row.standing_ok && !row.capped),
            standing: row.placed && !row.standing_ok,
            chain_cap: row.capped,
        }
    }

    /// No reason.
    pub(super) fn is_empty(self) -> bool {
        !(self.placement || self.standing || self.chain_cap)
    }

    /// The reasons' wire values, in the lexicon's order (§3.4): `placement`,
    /// `standing`, `chainCap`.
    pub(super) fn names(self) -> Vec<&'static str> {
        [(self.placement, "placement"), (self.standing, "standing"), (self.chain_cap, "chainCap")]
            .into_iter()
            .filter_map(|(on, name)| on.then_some(name))
            .collect()
    }
}

/// The cap probe (§4.3) for the `s1` row: a structural climb from its
/// parent, by primary key, at most `cap` rows, each agreeing on the root;
/// true when it holds exactly `cap` distinct rows and none is a stop (a
/// thread's root or a thread reply by O, O being the DID of the root's URI;
/// a branch's first row whose parent is not a `postPrivate` record). It
/// reads `private_posts` only.
fn cap_probe(cap: u32) -> String {
    let thread = is_private("s1.reply_root_uri");
    let stop = |x: &str| {
        let parent_private = is_private(&format!("{x}.parent"));
        format!(
            "(CASE WHEN {thread} THEN {x}.uri = s1.reply_root_uri \
                    OR ({x}.author = split_part(s1.reply_root_uri, '/', 3) AND {parent_private}) \
                  ELSE NOT {parent_private} END)"
        )
    };
    format!(
        "(WITH RECURSIVE up(uri, parent, author, hop) AS ( \
            SELECT s.uri, s.reply_parent_uri, s.author_did, 1 FROM private_posts s \
            WHERE s.uri = s1.reply_parent_uri AND {agree} \
            UNION ALL \
            SELECT s.uri, s.reply_parent_uri, s.author_did, u.hop + 1 \
            FROM up u JOIN private_posts s ON s.uri = u.parent \
            WHERE u.hop < {cap} AND NOT {stop_u} AND {agree} \
          ) \
          SELECT count(*) = {cap} AND count(DISTINCT up.uri) = {cap} AND NOT COALESCE(bool_or({stop_up}), false) FROM up)",
        agree = agree("s.uri", "s.reply_root_uri", "s1.reply_root_uri"),
        stop_u = stop("u"),
        stop_up = stop("up"),
    )
}

/// The `notServed` statement's final SELECT over [`PV_JOIN`] (§4.1), one
/// row per `s1` row: its URI, `served`, `placed`, `standing_ok`, `capped`,
/// each `COALESCE`d to false.
pub(super) fn not_served_final(cap: u32) -> String {
    let served = "COALESCE(s1.s1ok AND (NOT s1.walks OR pv.ok), false)";
    format!(
        "SELECT s1.uri, {served} AS served, \
           COALESCE(an.uri IS NOT NULL AND {role} AND {anchor_owned} AND {post_owned} AND {anchor_gate} AND a.uri IS NOT NULL, false) AS placed, \
           COALESCE(s1.author_did = s1.owner OR ( \
             (SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = s1.owner) = 'active' \
             AND NOT {author_owner} AND {standing}), false) AS standing_ok, \
           COALESCE(CASE WHEN NOT {served} AND s1.walks THEN {probe} END, false) AS capped \
         FROM {PV_JOIN} \
         LEFT JOIN private_posts an ON an.uri = s1.anchor \
         LEFT JOIN private_audiences a ON a.uri = s1.gov",
        role = role_kind("s1", "an"),
        anchor_owned = owned("an.audience_uri", "an.author_did"),
        post_owned = owned("s1.audience_uri", "an.author_did"),
        anchor_gate = gate("an.uri", "an.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = an.author_did)"),
        author_owner = blocked("s1.author_did", "s1.owner"),
        standing = standing("s1.author_did", "s1.owner", &follows_verified("s1.owner"), false),
        probe = cap_probe(cap),
    )
}

/// The `notServed` statement (§4.1): `$1` the empty reader, `$2` the URIs,
/// `$3` the author. `c` holds only the author's own rows among `$2`; stage 1
/// is [`stage1_terms`] without rule 8.
pub(super) fn not_served_statement(cap: u32) -> String {
    let c = format!("SELECT {COLS} FROM private_posts p WHERE p.uri = ANY($2) AND p.author_did = $3");
    let stage1 = stage1_terms(false).join(" AND ");
    #[cfg(any(test, feature = "testing"))]
    if PER_KEY.with(std::cell::Cell::get) {
        return walked_per_key_with(&c, "", &not_served_final(cap), cap, &stage1);
    }
    walked_with(&c, "", &not_served_final(cap), cap, &stage1)
}

/// The statement's columns for `author`'s rows among `uris`, by URI; a URI
/// not by `author`, or not stored, has no entry (§4.1).
///
/// # Errors
///
/// Database errors.
pub(super) async fn not_served_rows(
    pool: &PgPool,
    author: &str,
    uris: &[String],
    cap: impl Into<Chain>,
) -> Result<HashMap<String, NotServedRow>, sqlx::Error> {
    let chain = cap.into();
    let k = climb_keys(chain.hops);
    not_served_rows_sliced(pool, author, uris, chain, k).await
}

/// [`not_served_rows`] with K given: past `k` URIs, in slices of `k` inside
/// one [`SLICED`] transaction, so every slice reads one snapshot (§4.1).
///
/// # Errors
///
/// Database errors.
pub(super) async fn not_served_rows_sliced(
    pool: &PgPool,
    author: &str,
    uris: &[String],
    cap: impl Into<Chain>,
    k: usize,
) -> Result<HashMap<String, NotServedRow>, sqlx::Error> {
    type Row = (String, bool, bool, bool, bool);
    let mut out = HashMap::new();
    if uris.is_empty() {
        return Ok(out);
    }
    let chain = cap.into();
    let sql = chain.apply(not_served_statement(chain.hops));
    let rows: Vec<Row> = if uris.len() <= k {
        sqlx::query_as(&sql).bind("").bind(uris).bind(author).fetch_all(pool).await?
    } else {
        // Each URI once, so that no row is returned by two slices.
        let mut distinct = uris.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        let mut tx = pool.begin_with(SLICED).await?;
        let mut rows = Vec::new();
        for slice in distinct.chunks(k.max(1)) {
            let part: Vec<Row> = sqlx::query_as(&sql).bind("").bind(slice).bind(author).fetch_all(&mut *tx).await?;
            rows.extend(part);
        }
        tx.commit().await?;
        rows
    };
    for (uri, served, placed, standing_ok, capped) in rows {
        out.insert(uri, NotServedRow { served, placed, standing_ok, capped });
    }
    Ok(out)
}

/// The thread reasons for `author`'s rows among `uris` that are not served,
/// by URI (§4.1, §4.4): a URI served, not by `author` or not stored has no
/// entry.
///
/// # Errors
///
/// Database errors.
pub(super) async fn not_served(pool: &PgPool, author: &str, uris: &[String], cap: impl Into<Chain>) -> Result<HashMap<String, ThreadFault>, sqlx::Error> {
    let rows = not_served_rows(pool, author, uris, cap).await?;
    Ok(rows
        .into_iter()
        .map(|(uri, row)| (uri, ThreadFault::of(row)))
        .filter(|(_, fault)| !fault.is_empty())
        .collect())
}

/// The batch loop (§3.2.1): a batched shape's `c` rows are evaluated in
/// batches, in the shape's key order, until `need` rows pass or the rows run
/// out. The first batch is `first` rows, and each later one twice the last,
/// every one at most `max`; the next batch starts after the last `c` row examined, whether
/// it passed or not. Every row passes or fails by the predicate it would face
/// alone, so the rows returned are the first `need` that pass, as
/// row-at-a-time evaluation gives.
///
/// # Errors
///
/// Database errors.
pub(super) async fn passing<R, K, F, Fut>(
    need: usize,
    first: i64,
    max: i64,
    mut after: Option<K>,
    key: impl Fn(&R) -> K,
    mut batch: F,
) -> Result<Vec<R>, sqlx::Error>
where
    F: FnMut(Option<K>, i64) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<(R, bool)>, sqlx::Error>>,
{
    let mut out = Vec::new();
    // No batch is larger than `max` (shared-walk §2.5), the first included.
    let mut size = first.max(1).min(max.max(1));
    while out.len() < need {
        let rows = batch(after.take(), size).await?;
        let examined = rows.len();
        after = rows.last().map(|(r, _)| key(r));
        for (row, pass) in rows {
            if pass && out.len() < need {
                out.push(row);
            }
        }
        if i64::try_from(examined).unwrap_or(i64::MAX) < size || after.is_none() {
            break;
        }
        size = size.saturating_mul(2).min(max.max(1));
    }
    Ok(out)
}

/// The batch sizes of a batched read (`[private_read]`, §3.2.1) and the
/// walk's cap (§2.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReadBounds {
    /// `private_read.max_chain`.
    pub max_chain: u32,
    /// `private_read.walk_batch_max`, at most K (shared-walk §2.5).
    pub batch_max: i64,
}

impl ReadBounds {
    /// The bounds for `max_chain` and `walk_batch_max`: no batch holds more
    /// than [`climb_keys`] rows, each of which gives at most one start
    /// parent.
    pub(super) fn new(max_chain: u32, walk_batch_max: u32) -> Self {
        let k = i64::try_from(climb_keys(max_chain)).unwrap_or(i64::MAX);
        Self { max_chain, batch_max: i64::from(walk_batch_max.max(1)).min(k) }
    }
}

/// HEAD's §6.9 candidate prefilter before S12, kept for the B-5 and T-54
/// comparisons (private-threads design §4 part (1)), mirroring §6.4's rules
/// for the requester (`$1`), as the audience-modes and private-posting
/// designs amend them:
/// - the moderation gate shows the post (labels and author status);
/// - self-authored; or an audience row is present and its mode admits the
///   requester: `list` (or none) by `members`, `followers` by the
///   requester's stored follow of the audience's owner (who is in its own
///   audience), `everyone` always, `following` by the owner's stored
///   follow of the requester with the owner's flag holding (S10; the owner
///   is in its own audience), and nothing else;
/// - no block between the requester and the author; and, under another
///   account's audience in any mode (S9, C-6), none between that account
///   and the requester or the author (rule 6);
/// - under another account's audience, rule 4 (private-posting §3.7): that
///   account is active, the author may write there and is not blocked
///   either way with that account (condition 3), and the post hangs
///   from that account's post within [`RULE4_MAX_HOPS`] rows. The walk is
///   last, so it runs only for rows that pass everything else.
///
/// A candidate filter only: `bind` stays authoritative. Blocked pairs are
/// left out so that posts nobody can read do not fill a page's window.
#[cfg(any(test, feature = "testing"))]
pub(super) fn head_prefilter() -> String {
    format!(
        "({gate} AND (p.author_did = $1 OR ( \
           a.uri IS NOT NULL \
           AND CASE COALESCE(a.mode, 'list') \
                 WHEN 'list' THEN $1 = ANY(a.members) \
                 WHEN 'followers' THEN a.owner_did = $1 OR {viewer_follows_owner} \
                 WHEN 'everyone' THEN true \
                 WHEN 'following' THEN a.owner_did = $1 OR ({owner_follows_viewer} AND {owner_verified}) \
                 ELSE false END \
           AND NOT {viewer_author} \
           AND (a.owner_did = p.author_did \
                OR NOT ((a.owner_did <> $1 AND {viewer_owner}) OR {author_owner})) \
           AND (a.owner_did = p.author_did \
                OR (ao.account_status = 'active' \
                    AND NOT {author_owner} \
                    AND CASE COALESCE(a.mode, 'list') \
                          WHEN 'list' THEN p.author_did = ANY(a.members) \
                          WHEN 'followers' THEN {author_follows_owner} \
                          WHEN 'everyone' THEN true \
                          WHEN 'following' THEN {owner_follows_author} AND {owner_verified} \
                          ELSE false END \
                    AND {walk})))))",
        viewer_follows_owner = follow_edge("$1", "a.owner_did"),
        author_follows_owner = follow_edge("p.author_did", "a.owner_did"),
        gate = gate_shows("p.uri", "p.author_did", "po.account_status", "p.author_did"),
        viewer_author = blocked("$1", "p.author_did"),
        viewer_owner = blocked("$1", "a.owner_did"),
        author_owner = blocked("p.author_did", "a.owner_did"),
        owner_follows_viewer = owner_follows("a.owner_did", "$1"),
        owner_follows_author = owner_follows("a.owner_did", "p.author_did"),
        owner_verified = follows_verified("a.owner_did"),
        walk = anchored("p.reply_parent_uri", "p.audience_uri", "a.owner_did", "a.mode", "a.members", "$1"),
    )
}

/// The pre-S0 count (private-posting design §5, "S0's pre-release count"),
/// run read-only against the deployed database before S0 ships. The reader
/// is `''`, so step test (i) never denies. Printed by the ignored test
/// `pre_s0_count_query`.
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s0_count_sql() -> String {
    pre_s0_count_sql_with_cap(RULE4_MAX_HOPS)
}

/// [`pre_s0_count_sql`] with another walk cap (64 separates over-cap
/// chains from the rest of `stops_unanchored`).
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s0_count_sql_with_cap(cap: u32) -> String {
    format!(
        "WITH x AS (
  SELECT p.uri, p.author_did, p.audience_uri, p.reply_parent_uri,
         a.owner_did, COALESCE(a.mode, 'list') AS mode, a.members,
         (ao.pds_endpoint IS NOT NULL AND ao.pds_endpoint = po.pds_endpoint
          AND ao.account_status = 'active') AS served_today,
         EXISTS (SELECT 1 FROM members m WHERE m.did = p.author_did) AS writer_member,
         EXISTS (SELECT 1 FROM members m WHERE m.did = a.owner_did) AS owner_member,
         {writer_follows} AS writer_follows
  FROM private_posts p
  JOIN private_audiences a ON a.uri = p.audience_uri
  LEFT JOIN dids pod ON pod.did = p.author_did LEFT JOIN actors po ON po.id = pod.id
  LEFT JOIN dids aod ON aod.did = a.owner_did LEFT JOIN actors ao ON ao.id = aod.id
  WHERE a.owner_did <> p.author_did
), y AS (
  SELECT x.*, {walk} AS anchored
  FROM x
)
SELECT
  count(*) FILTER (WHERE served_today AND NOT anchored)
    AS stops_unanchored,
  count(*) FILTER (WHERE served_today AND anchored AND mode = 'list' AND NOT author_did = ANY(members))
    AS stops_list_writer_unlisted,
  count(*) FILTER (WHERE served_today AND anchored AND mode = 'followers' AND NOT writer_follows AND writer_member AND owner_member)
    AS stops_followers_member_writer_member_owner,
  count(*) FILTER (WHERE served_today AND anchored AND mode = 'followers' AND NOT writer_follows AND writer_member AND NOT owner_member)
    AS stops_followers_member_writer_nonmember_owner,
  count(*) FILTER (WHERE served_today AND anchored AND mode = 'followers' AND NOT writer_follows AND NOT writer_member AND owner_member)
    AS stops_followers_nonmember_writer_member_owner,
  count(*) FILTER (WHERE served_today AND anchored AND mode = 'followers' AND NOT writer_follows AND NOT writer_member AND NOT owner_member)
    AS stops_followers_nonmember_writer_nonmember_owner,
  count(*) FILTER (WHERE anchored AND mode = 'followers' AND NOT writer_follows AND writer_member)
    AS c5c_member_writer_residual,
  (SELECT count(*) FROM private_posts p2 JOIN dids acd ON acd.did = p2.author_did JOIN actors ac ON ac.id = acd.id
    WHERE ac.account_status NOT IN ('active', 'deactivated', 'takendown', 'suspended', 'deleted'))
    AS starts_serving_status
FROM y;",
        walk = anchored_with_cap("x.reply_parent_uri", "x.audience_uri", "x.owner_did", "x.mode", "x.members", "''", cap),
        writer_follows = follow_edge("p.author_did", "a.owner_did"),
    )
}

/// [`anchored`] as it stood before S9, for a `list` or NULL audience only:
/// there, S8's `step_ok` (iii) had no condition 3, so a step by a listed
/// writer blocked either way with the owner still passed.
#[cfg(any(test, feature = "testing"))]
fn anchored_before_s9_list(parent: &str, audience: &str, owner: &str, mode: &str, members: &str, reader: &str) -> String {
    let condition3 = format!("NOT {} AND CASE", blocked("s.author_did", owner));
    let walk = anchored(parent, audience, owner, mode, members, reader);
    assert_eq!(walk.matches(&condition3).count(), 2, "condition 3 once in each step test");
    walk.replace(&condition3, "CASE")
}

/// The pre-S9 count (private-posting design §5 S9, C-6), run read-only
/// against the deployed database before S9 ships: the cross-owner posts
/// under `list` or NULL audiences that S8 serves and S9 stops serving.
/// Each kind is a post S8 serves to the audience (listed writer, active
/// owner, anchored by S8's walk with reader `''`):
/// - `stops_author_owner_block`: its author and the audience's owner block
///   each other either way; read by its author only after S9;
/// - `stops_blocked_step`: its author is not blocked, but its chain passes
///   through a step by a writer who is, so S9's walk no longer anchors it;
/// - `stops_reader_pairs` and `stops_reader_posts`: (post, listed reader)
///   pairs, and their posts, where the reader and the owner block each
///   other and S8's walk anchored the post for that reader. Expected 0:
///   since S0 the owner's own post fails step test (i) for such a reader.
///
/// S9 starts serving nothing. Printed by the ignored test
/// `pre_s9_count_query`.
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s9_count_sql() -> String {
    format!(
        "WITH x AS (
  SELECT p.uri, p.author_did, p.audience_uri, p.reply_parent_uri,
         a.owner_did, COALESCE(a.mode, 'list') AS mode, a.members,
         {author_owner} AS author_owner_blocked
  FROM private_posts p
  JOIN private_audiences a ON a.uri = p.audience_uri
  JOIN dids aod ON aod.did = a.owner_did JOIN actors ao ON ao.id = aod.id AND ao.account_status = 'active'
  WHERE a.owner_did <> p.author_did
    AND COALESCE(a.mode, 'list') = 'list'
    AND p.author_did = ANY(a.members)
), y AS (
  SELECT x.*, {before} AS served_s8, {after} AS anchored_s9
  FROM x
), r AS (
  SELECT y.uri, m.reader
  FROM y CROSS JOIN LATERAL unnest(y.members) AS m(reader)
  WHERE y.served_s8 AND y.anchored_s9 AND NOT y.author_owner_blocked
    AND m.reader <> y.owner_did AND m.reader <> y.author_did
    AND {reader_owner}
    AND {before_for_reader}
)
SELECT
  count(*) FILTER (WHERE served_s8 AND author_owner_blocked)
    AS stops_author_owner_block,
  count(*) FILTER (WHERE served_s8 AND NOT author_owner_blocked AND NOT anchored_s9)
    AS stops_blocked_step,
  (SELECT count(*) FROM r) AS stops_reader_pairs,
  (SELECT count(DISTINCT uri) FROM r) AS stops_reader_posts
FROM y;",
        author_owner = blocked("p.author_did", "a.owner_did"),
        before = anchored_before_s9_list("x.reply_parent_uri", "x.audience_uri", "x.owner_did", "x.mode", "x.members", "''"),
        after = anchored("x.reply_parent_uri", "x.audience_uri", "x.owner_did", "x.mode", "x.members", "''"),
        reader_owner = blocked("m.reader", "y.owner_did"),
        before_for_reader =
            anchored_before_s9_list("y.reply_parent_uri", "y.audience_uri", "y.owner_did", "y.mode", "y.members", "m.reader"),
    )
}

/// Facts 10–12 (following-audience design §5.4): (the audience's owner
/// `$1` follows the requester `$2` and its flag holds, the owner follows
/// the post's owner `$3` and its flag holds), in one statement so that both
/// pairs come from one snapshot. No committed snapshot holds a stale row
/// beside a flag that holds (invariant F).
pub(super) fn following_facts_statement() -> String {
    format!(
        "SELECT {v} AND {fv}, {a} AND {fv}",
        v = owner_follows("$1", "$2"),
        a = owner_follows("$1", "$3"),
        fv = follows_verified("$1"),
    )
}

/// [`following_facts_statement`] for `owner`, `requester` and the post's
/// owner `author`.
///
/// # Errors
///
/// Database errors.
pub(super) async fn following_facts(pool: &PgPool, owner: &str, requester: &str, author: &str) -> Result<(bool, bool), sqlx::Error> {
    sqlx::query_as(&following_facts_statement())
        .bind(owner)
        .bind(requester)
        .bind(author)
        .fetch_one(pool)
        .await
}

/// [`anchored`] before migration 0028 (following-audience design §10): the
/// flag's columns do not exist yet, so `follows_verified(owner)` reads as
/// `true`, an upper bound that assumes every owner's flag gets set. It
/// appears once in each step test.
#[cfg(any(test, feature = "testing"))]
fn anchored_assuming_verified(parent: &str, audience: &str, owner: &str, mode: &str, members: &str, reader: &str) -> String {
    let verified = follows_verified(owner);
    let walk = anchored(parent, audience, owner, mode, members, reader);
    assert_eq!(walk.matches(&verified).count(), 2, "the flag once in each step test");
    walk.replace(&verified, "true")
}

/// The pre-S10 count (following-audience design §10), run read-only against
/// the deployed database before migration 0028. S10 starts serving and
/// stops nothing; each column is an upper bound on what starts:
/// - `following_audiences`, `following_owners` (all, then the members;
///   migration 0031 dropped the eligible non-members' column with its
///   table);
/// - `owners_10k_stored_follows`: owners with at least 10 000 stored
///   follows, a lower bound on those near or over the pass's ceiling;
/// - `own_posts` and `cross_owner_posts` under a `following` audience;
/// - `cross_owner_posts_starting`: cross-owner posts whose writer the owner
///   follows, with no block either way, anchored by the walk;
/// - `own_post_reader_pairs_starting`: (owner's post, ready member the
///   owner follows) pairs with no block either way.
///
/// Printed by the ignored test `pre_s10_count_query`.
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s10_count_sql() -> String {
    format!(
        "WITH a AS (
  SELECT uri, owner_did FROM private_audiences WHERE mode = 'following'
), o AS (
  SELECT DISTINCT owner_did FROM a
), x AS (
  SELECT p.uri, p.author_did, p.reply_parent_uri, p.audience_uri, a.owner_did
  FROM private_posts p JOIN a ON a.uri = p.audience_uri
)
SELECT
  (SELECT count(*) FROM a) AS following_audiences,
  (SELECT count(*) FROM o) AS following_owners,
  (SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM members m WHERE m.did = o.owner_did)) AS following_owners_members,
  (SELECT count(*) FROM o WHERE (SELECT count(*) FROM follows f JOIN dids fa ON fa.id = f.author WHERE fa.did = o.owner_did) >= 10000)
    AS owners_10k_stored_follows,
  (SELECT count(*) FROM x WHERE x.author_did = x.owner_did) AS own_posts,
  (SELECT count(*) FROM x WHERE x.author_did <> x.owner_did) AS cross_owner_posts,
  (SELECT count(*) FROM x WHERE x.author_did <> x.owner_did
      AND {writer_followed}
      AND NOT {writer_blocked}
      AND {walk}) AS cross_owner_posts_starting,
  (SELECT count(*) FROM x JOIN members m ON m.ready_at IS NOT NULL AND m.did <> x.owner_did
     WHERE x.author_did = x.owner_did AND {reader_followed}
       AND NOT {reader_blocked}) AS own_post_reader_pairs_starting;",
        writer_followed = owner_follows("x.owner_did", "x.author_did"),
        writer_blocked = blocked("x.author_did", "x.owner_did"),
        walk = anchored_assuming_verified("x.reply_parent_uri", "x.audience_uri", "x.owner_did", "'following'", "'{}'::text[]", "''"),
        reader_followed = owner_follows("x.owner_did", "m.did"),
        reader_blocked = blocked("m.did", "x.owner_did"),
    )
}

/// The pre-S12 count (private-threads design §8), run read-only against the
/// deployed database before S12 ships. It compares, post by post, HEAD's
/// verdict and S12's for the audience as a whole, with no reader (`''`,
/// so no reader block denies, and rule 8 is left out): HEAD's is its
/// prefilter's gate and rule 4 at the cap of 8; S12's is stage 1 without
/// rule 8 and the walk at `max_chain` 16, and again at 100.
/// - **Stops** (HEAD serves, S12 does not), each row in the first that
///   fits: `stops_public_parent_private_root` (a public parent and a
///   private root); `stops_deeper_than_cap` (served by S12 at 100);
///   `stops_invalid_anchor` (no valid anchor: a missing, hidden or
///   wrong-kind root or branch root, or one under another account's
///   audience); `stops_own_audience_in_others_thread` (the post names an
///   audience not of the root's author); `stops_not_standing` (the rest: a
///   writer in the chain who does not stand under the root's current
///   audience, or a block with its author).
/// - **Starts** (S12 serves, HEAD does not): `starts_deep` (HEAD serves it
///   at a cap of 100); `starts_moved_thread` (the rest: the post or a step
///   names another of the owner's audiences than its root's current one).
/// - `starts_owner_reply_parent_independent`: owner thread replies S12
///   serves whose parent is missing, hidden by the gate, or of another
///   thread. Their read no longer depends on the parent.
///
/// Printed, with [`pre_s12_owner_audience_sql`], by the ignored test
/// `pre_s12_count_query`.
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s12_count_sql() -> String {
    let head_may_write = "CASE COALESCE(a0.mode, 'list') \
           WHEN 'list' THEN p.author_did = ANY(a0.members) \
           WHEN 'followers' THEN {author_follows} \
           WHEN 'everyone' THEN true \
           WHEN 'following' THEN {owner_follows} AND {verified} \
           ELSE false END"
        .replace("{author_follows}", &follow_edge("p.author_did", "a0.owner_did"))
        .replace("{owner_follows}", &owner_follows("a0.owner_did", "p.author_did"))
        .replace("{verified}", &follows_verified("a0.owner_did"));
    let head = |cap: u32| {
        format!(
            "(a0.uri IS NOT NULL AND {gate} AND (a0.owner_did = p.author_did OR (ao0.account_status = 'active' \
               AND NOT {author_owner} AND {head_may_write} AND {walk})))",
            gate = gate_shows("p.uri", "p.author_did", "po0.account_status", "p.author_did"),
            author_owner = blocked("p.author_did", "a0.owner_did"),
            walk = anchored_with_cap("p.reply_parent_uri", "p.audience_uri", "a0.owner_did", "a0.mode", "a0.members", "''", cap),
        )
    };
    let c = format!(
        "SELECT {COLS}, {head8} AS head_ok, {head100} AS head_deep \
         FROM private_posts p LEFT JOIN private_audiences a0 ON a0.uri = p.audience_uri \
         LEFT JOIN dids po0d ON po0d.did = p.author_did LEFT JOIN actors po0 ON po0.id = po0d.id LEFT JOIN dids ao0d ON ao0d.did = a0.owner_did LEFT JOIN actors ao0 ON ao0.id = ao0d.id",
        head8 = head(RULE4_MAX_HOPS),
        head100 = head(100),
    );
    let stage1 = stage1_terms(false).join(" AND ");
    let s12 = "COALESCE(s1.s1ok AND (NOT s1.walks OR pv.ok), false)";
    // The per-key reference on this thread when T-60 asks for it.
    let walked_with = if PER_KEY.with(std::cell::Cell::get) { walked_per_key_with } else { walked_with };
    let at16 = walked_with(
        &c,
        "",
        &format!(
            "SELECT s1.uri, s1.head_ok, s1.head_deep, {s12} AS s12, \
               (NOT {none_parent} AND {none_root}) AS none_kind, \
               COALESCE(an.uri IS NOT NULL AND {role} AND {anchor_owned} AND {anchor_gate}, false) AS anchor_valid, \
               COALESCE({post_owned}, false) AS post_owned, \
               ({thread_reply} AND s1.author_did = s1.owner) AS owner_thread_reply, \
               NOT EXISTS (SELECT 1 FROM private_posts pp WHERE pp.uri = s1.reply_parent_uri \
                 AND (pp.reply_root_uri = s1.reply_root_uri OR pp.uri = s1.reply_root_uri) AND {parent_gate}) AS parent_independent \
             FROM {PV_JOIN} LEFT JOIN private_posts an ON an.uri = s1.anchor",
            none_parent = is_private("s1.reply_parent_uri"),
            none_root = is_private("s1.reply_root_uri"),
            role = role_kind("s1", "an"),
            anchor_owned = owned("an.audience_uri", "an.author_did"),
            anchor_gate = gate_shows("an.uri", "an.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = an.author_did)", "an.author_did"),
            post_owned = owned("s1.audience_uri", "an.author_did"),
            thread_reply = is_thread_reply("s1"),
            parent_gate = gate_shows("pp.uri", "pp.author_did", "(SELECT x.account_status FROM dids xd JOIN actors x ON x.id = xd.id WHERE xd.did = pp.author_did)", "pp.author_did"),
        ),
        16,
        &stage1,
    );
    let at100 = walked_with(&c, "", &format!("SELECT s1.uri, {s12} AS s12 FROM {PV_JOIN}"), 100, &stage1);
    format!(
        "WITH x AS ({at16}), deep AS ({at100}), y AS (
  SELECT x.*, deep.s12 AS s12_at_100,
         x.head_ok AND NOT x.s12 AS stop, NOT x.head_ok AND x.s12 AS start
  FROM x JOIN deep ON deep.uri = x.uri
)
SELECT
  count(*) FILTER (WHERE stop AND NOT none_kind AND NOT s12_at_100 AND anchor_valid AND post_owned) AS stops_not_standing,
  count(*) FILTER (WHERE stop AND NOT none_kind AND NOT s12_at_100 AND anchor_valid AND NOT post_owned) AS stops_own_audience_in_others_thread,
  count(*) FILTER (WHERE stop AND NOT none_kind AND NOT s12_at_100 AND NOT anchor_valid) AS stops_invalid_anchor,
  count(*) FILTER (WHERE stop AND none_kind) AS stops_public_parent_private_root,
  count(*) FILTER (WHERE stop AND NOT none_kind AND s12_at_100) AS stops_deeper_than_cap,
  count(*) FILTER (WHERE start AND NOT head_deep) AS starts_moved_thread,
  count(*) FILTER (WHERE start AND head_deep) AS starts_deep,
  count(*) FILTER (WHERE s12 AND owner_thread_reply AND parent_independent) AS starts_owner_reply_parent_independent
FROM y;"
    )
    .replace("$1", "''")
}

/// The pre-S12 owner-audience count (private-threads design §8), verbatim:
/// owner thread replies naming another of the owner's audiences than their
/// root's, and of those under `list` audiences, the narrower and the wider.
#[cfg(any(test, feature = "testing"))]
pub(super) fn pre_s12_owner_audience_sql() -> String {
    format!(
        "SELECT
  count(*) AS owner_replies_other_audience,
  count(*) FILTER (WHERE ra.mode IS NOT DISTINCT FROM 'list' AND ta.mode IS NOT DISTINCT FROM 'list'
                     AND cardinality(ra.members) < cardinality(ta.members)) AS list_narrower,
  count(*) FILTER (WHERE ra.mode IS NOT DISTINCT FROM 'list' AND ta.mode IS NOT DISTINCT FROM 'list'
                     AND cardinality(ra.members) > cardinality(ta.members)) AS list_wider
FROM private_posts r
JOIN private_posts t ON t.uri = r.reply_root_uri AND t.reply_parent_uri IS NULL
LEFT JOIN private_audiences ra ON ra.uri = r.audience_uri
LEFT JOIN private_audiences ta ON ta.uri = t.audience_uri
WHERE r.author_did = t.author_did
  AND split_part(r.reply_parent_uri, '/', 4) = '{NSID_POST_PRIVATE}'
  AND r.audience_uri IS DISTINCT FROM t.audience_uri
  AND split_part(r.audience_uri, '/', 3) = t.author_did;"
    )
}

/// Whether a follow record by `author` naming `subject` is stored.
///
/// # Errors
///
/// Database errors.
pub(super) async fn follows(pool: &PgPool, author: &str, subject: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(&format!("SELECT {}", follow_edge("$1", "$2")))
        .bind(author)
        .bind(subject)
        .fetch_one(pool)
        .await
}

/// HEAD's prefilter joins before S12 (B-5 and T-54 comparisons).
#[cfg(any(test, feature = "testing"))]
pub(super) const PREFILTER_FROM: &str = "private_posts p \
     LEFT JOIN private_audiences a ON a.uri = p.audience_uri \
     LEFT JOIN dids pod ON pod.did = p.author_did LEFT JOIN actors po ON po.id = pod.id \
     LEFT JOIN dids aod ON aod.did = a.owner_did LEFT JOIN actors ao ON ao.id = aod.id";

/// `prefilter_uris`' statement (§3.2): `$1` the reader, `$2` the URIs.
pub(super) fn prefilter_uris_statement(cap: u32) -> String {
    walked(
        &format!("SELECT {COLS} FROM private_posts p WHERE p.uri = ANY($2)"),
        "",
        &format!("SELECT s1.uri FROM {PV_JOIN} WHERE {PASS}"),
        cap,
    )
}

/// The URIs among `uris` that pass the read rule's SQL mirror for
/// `requester` (the prefilter, §3.2).
///
/// # Errors
///
/// Database errors.
pub(super) async fn prefilter_uris(pool: &PgPool, requester: &str, uris: &[String], cap: impl Into<Chain>) -> Result<Vec<String>, sqlx::Error> {
    let chain = cap.into();
    let k = climb_keys(chain.hops);
    prefilter_uris_sliced(pool, requester, uris, chain, k).await
}

/// [`prefilter_uris`] with K given (shared-walk §2.5): an input of more
/// than `k` URIs is read in slices of `k`, in one [`SLICED`] transaction.
///
/// # Errors
///
/// Database errors.
pub(super) async fn prefilter_uris_sliced(
    pool: &PgPool,
    requester: &str,
    uris: &[String],
    cap: impl Into<Chain>,
    k: usize,
) -> Result<Vec<String>, sqlx::Error> {
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let chain = cap.into();
    let sql = chain.apply(prefilter_uris_statement(chain.hops));
    if uris.len() <= k {
        return sqlx::query_scalar(&sql).bind(requester).bind(uris).fetch_all(pool).await;
    }
    // Each URI once, so that no row is returned by two slices.
    let mut distinct = uris.to_vec();
    distinct.sort_unstable();
    distinct.dedup();
    let mut tx = pool.begin_with(SLICED).await?;
    let mut out = Vec::new();
    for slice in distinct.chunks(k.max(1)) {
        let rows: Vec<String> = sqlx::query_scalar(&sql).bind(requester).bind(slice).fetch_all(&mut *tx).await?;
        out.extend(rows);
    }
    tx.commit().await?;
    Ok(out)
}

/// How a statement split into slices begins (shared-walk §2.5): every
/// slice and the public term read one snapshot, in one round trip.
const SLICED: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// `getReplies`' page statement (§3.2): `$1` the reader, `$2` the parent,
/// `$3` the hidden replies, `$4`/`$5` the position, `$6` the batch.
pub(super) fn reply_page_statement(cap: u32) -> String {
    walked(
        &format!(
            "SELECT {COLS}, p.created_at FROM private_posts p \
             WHERE p.reply_parent_uri = $2 AND NOT (p.uri = ANY($3)) \
               AND ($4::timestamptz IS NULL OR (p.created_at, p.uri COLLATE \"C\") > ($4, $5 COLLATE \"C\")) \
             ORDER BY p.created_at, p.uri COLLATE \"C\" LIMIT $6"
        ),
        "",
        &format!("SELECT s1.uri, s1.created_at, {PASS} FROM {PV_JOIN} ORDER BY s1.created_at, s1.uri COLLATE \"C\""),
        cap,
    )
}

/// One batch of `getReplies`' page (private posting §4.12): up to `limit`
/// private replies to `parent`, except `hidden`, oldest first by
/// `(created_at, uri)`, after the position `after`, each with its verdict.
///
/// # Errors
///
/// Database errors.
pub(super) async fn reply_page_batch(
    pool: &PgPool,
    requester: &str,
    parent: &str,
    hidden: &[String],
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<((String, DateTime<Utc>), bool)>, sqlx::Error> {
    let (at, uri) = after.map_or((None, String::new()), |(a, u)| (Some(a), u));
    let chain = cap.into();
    let rows: Vec<(String, DateTime<Utc>, bool)> = sqlx::query_as(&chain.apply(reply_page_statement(chain.hops)))
        .bind(requester)
        .bind(parent)
        .bind(hidden)
        .bind(at)
        .bind(uri)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|(u, at, pass)| ((u, at), pass)).collect())
}

/// `searchPosts`' statement (§3.2): `$1` the reader, `$2`/`$3` the pair,
/// `$4` the lower bound, `$5` the batch. The order is
/// `private_posts_recent`'s, with the column's own collation.
pub(super) fn search_statement(cap: u32) -> String {
    walked(
        &format!(
            "SELECT {COLS}, p.created_at FROM private_posts p \
             WHERE (p.created_at, p.uri) < ($2, $3) AND p.created_at >= $4 \
             ORDER BY p.created_at DESC, p.uri DESC LIMIT $5"
        ),
        "",
        &format!("SELECT s1.uri, s1.created_at, {PASS} FROM {PV_JOIN} ORDER BY s1.created_at DESC, s1.uri DESC"),
        cap,
    )
}

/// One batch of `searchPosts`' candidates (private posting §4.17): up to
/// `limit` posts newest first by `(created_at, uri)`, strictly below the
/// pair `(at, uri)` and no older than `lower`, each with its verdict.
///
/// # Errors
///
/// Database errors.
pub(super) async fn search_batch(
    pool: &PgPool,
    requester: &str,
    (at, uri): (DateTime<Utc>, String),
    lower: DateTime<Utc>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<((String, DateTime<Utc>), bool)>, sqlx::Error> {
    let chain = cap.into();
    let rows: Vec<(String, DateTime<Utc>, bool)> = sqlx::query_as(&chain.apply(search_statement(chain.hops)))
        .bind(requester)
        .bind(at)
        .bind(uri)
        .bind(lower)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|(u, at, pass)| ((u, at), pass)).collect())
}

/// The thread expansion's statement (§3.2): `$1` the reader, `$2` the
/// parent, `$3`/`$4` the position, `$5` the batch; HEAD's order.
pub(super) fn reply_candidates_statement(cap: u32) -> String {
    walked(
        &format!(
            "SELECT {COLS}, p.created_at FROM private_posts p \
             WHERE p.reply_parent_uri = $2 \
               AND ($3::timestamptz IS NULL OR (p.created_at, p.uri) > ($3, $4)) \
             ORDER BY p.created_at, p.uri LIMIT $5"
        ),
        "",
        &format!("SELECT s1.uri, s1.created_at, {PASS} FROM {PV_JOIN} ORDER BY s1.created_at, s1.uri"),
        cap,
    )
}

/// One batch of the replies to `parent`, oldest first, after `after`, each
/// with its verdict.
///
/// # Errors
///
/// Database errors.
pub(super) async fn reply_candidates_batch(
    pool: &PgPool,
    requester: &str,
    parent: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<((String, DateTime<Utc>), bool)>, sqlx::Error> {
    let (at, uri) = after.map_or((None, String::new()), |(a, u)| (Some(a), u));
    let chain = cap.into();
    let rows: Vec<(String, DateTime<Utc>, bool)> = sqlx::query_as(&chain.apply(reply_candidates_statement(chain.hops)))
        .bind(requester)
        .bind(parent)
        .bind(at)
        .bind(uri)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().map(|(u, at, pass)| ((u, at), pass)).collect())
}

/// Up to `limit` replies to `parent` that pass for `requester`, oldest
/// first, in batches (§3.2.1).
///
/// # Errors
///
/// Database errors.
pub(super) async fn reply_candidates(
    pool: &PgPool,
    requester: &str,
    parent: &str,
    limit: usize,
    bounds: ReadBounds,
    relays: &std::sync::Arc<Vec<String>>,
) -> Result<Vec<String>, sqlx::Error> {
    let first = i64::try_from(limit).unwrap_or(i64::MAX);
    let chain = Chain { hops: bounds.max_chain, relays: relays.clone(), no_blocks: false };
    let rows = passing(limit, first, bounds.batch_max, None, |(u, at): &(String, DateTime<Utc>)| (*at, u.clone()), move |after, n| {
        reply_candidates_batch(pool, requester, parent, after, n, chain.clone())
    })
    .await?;
    Ok(rows.into_iter().map(|(u, _)| u).collect())
}

/// The structural chain of `getPostThread` (§3.4 step 1): the anchor `$1`
/// and its stored ancestors by `reply_parent_uri`, at most `$2` of them,
/// nearest first, as `(uri, parent, root, hop)`. No reader; the anchor's
/// stored `reply_root_uri` comes with hop 0 only. Never exposed.
///
/// # Errors
///
/// Database errors.
pub(super) async fn ancestors(pool: &PgPool, anchor: &str, height: u32) -> Result<Vec<Ancestor>, sqlx::Error> {
    sqlx::query_as(&format!(
        "WITH RECURSIVE up(uri, parent, root, hop) AS ( \
           SELECT s.uri, s.reply_parent_uri, s.reply_root_uri, 0 FROM private_posts s WHERE s.uri = $1 \
           UNION ALL \
           SELECT s.uri, s.reply_parent_uri, NULL::text, u.hop + 1 FROM up u JOIN private_posts s ON s.uri = u.parent \
           WHERE u.hop < $2 AND {private} \
         ) \
         SELECT uri, parent, root, hop FROM up ORDER BY hop",
        private = is_private("u.parent"),
    ))
    .bind(anchor)
    .bind(i32::try_from(height).unwrap_or(i32::MAX))
    .fetch_all(pool)
    .await
}

/// A row of [`ancestors`]: `(uri, parent, root, hop)`.
pub(super) type Ancestor = (String, Option<String>, Option<String>, i32);

/// `getReplies`' claimed-root lookup (§3.4): the stored `reply_root_uri` of
/// `uri`, with no reader. `None` when no row is stored; `Some(None)` for a
/// top-level post.
///
/// # Errors
///
/// Database errors.
pub(super) async fn stored_root(pool: &PgPool, uri: &str) -> Result<Option<Option<String>>, sqlx::Error> {
    sqlx::query_scalar("SELECT reply_root_uri FROM private_posts WHERE uri = $1")
        .bind(uri)
        .fetch_optional(pool)
        .await
}

/// `(held, existing)`: how many private bookmarks `viewer` holds, and
/// whether one of them is `uri` (P-8's cap, C-12: over `private_bookmarks`
/// alone). The viewer's own rows, which say nothing about any post.
///
/// # Errors
///
/// Database errors.
pub(super) async fn bookmarks_held(pool: &PgPool, viewer: &str, uri: &str) -> Result<(i64, bool), sqlx::Error> {
    sqlx::query_as(
        "SELECT count(*), COALESCE(bool_or(post_uri = $2), false) FROM private_bookmarks WHERE viewer_did = $1",
    )
    .bind(viewer)
    .bind(uri)
    .fetch_one(pool)
    .await
}

/// Keep `viewer`'s bookmark of `uri`: a repeat replaces the CID and keeps
/// the bookmark's place.
///
/// # Errors
///
/// Database errors.
pub(super) async fn put_bookmark(pool: &PgPool, viewer: &str, uri: &str, cid: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO private_bookmarks (viewer_did, post_uri, post_cid) VALUES ($1, $2, $3) \
         ON CONFLICT (viewer_did, post_uri) DO UPDATE SET post_cid = EXCLUDED.post_cid",
    )
    .bind(viewer)
    .bind(uri)
    .bind(cid)
    .execute(pool)
    .await?;
    Ok(())
}

/// Remove `viewer`'s bookmark of `uri`, if any.
///
/// # Errors
///
/// Database errors.
pub(super) async fn delete_bookmark(pool: &PgPool, viewer: &str, uri: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM private_bookmarks WHERE viewer_did = $1 AND post_uri = $2")
        .bind(viewer)
        .bind(uri)
        .execute(pool)
        .await?;
    Ok(())
}

/// A bookmark row: `(post_uri, post_cid, created_at)`.
pub(super) type BookmarkRow = (String, String, DateTime<Utc>);

/// Up to `limit` of `viewer`'s bookmarks, newest first, after the
/// `created_at::post_uri` cursor.
///
/// # Errors
///
/// Database errors.
pub(super) async fn bookmark_rows(
    pool: &PgPool,
    viewer: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
) -> Result<Vec<BookmarkRow>, sqlx::Error> {
    let (at, uri) = after.map_or((None, String::new()), |(a, u)| (Some(a), u));
    sqlx::query_as(
        "SELECT post_uri, post_cid, created_at FROM private_bookmarks WHERE viewer_did = $1 \
           AND ($2::timestamptz IS NULL OR (created_at, post_uri) < ($2, $3)) \
         ORDER BY created_at DESC, post_uri DESC LIMIT $4",
    )
    .bind(viewer)
    .bind(at)
    .bind(uri)
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// The URIs among `uris` that `viewer` bookmarked (`viewer.bookmarked`).
///
/// # Errors
///
/// Database errors.
pub(super) async fn bookmarked(pool: &PgPool, viewer: &str, uris: &[String]) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT post_uri FROM private_bookmarks WHERE viewer_did = $1 AND post_uri = ANY($2)")
        .bind(viewer)
        .bind(uris)
        .fetch_all(pool)
        .await
}

/// What `putActivitySubscription`'s upsert did (private-activity-subs
/// design §4.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SubscriptionPut {
    /// The stored flags.
    Stored { post: bool, reply: bool },
    /// The caller is no longer a member (a removal after the gate): nothing
    /// written.
    NotMember,
    /// A new subject past the cap: nothing written.
    LimitReached,
}

/// Turn off `subscriber`'s private subscription to `subject`: the row goes.
///
/// # Errors
///
/// Database errors.
pub(super) async fn subscription_delete(pool: &PgPool, subscriber: &str, subject: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM private_activity_subscriptions WHERE subscriber_did = $1 AND subject_did = $2")
        .bind(subscriber)
        .bind(subject)
        .execute(pool)
        .await?;
    Ok(())
}

/// Turn on `subscriber`'s private subscription to `subject` for the kinds
/// given (at least one), in one transaction: the member's puts serialize on
/// an advisory lock, so the cap of `max` rows is exact; the membership is
/// read again; a kind going from off to on takes `now()` as its on-since
/// time, one staying on keeps its own, one turned off is cleared.
///
/// # Errors
///
/// Database errors.
pub(super) async fn subscription_put(
    pool: &PgPool,
    subscriber: &str,
    subject: &str,
    post: bool,
    reply: bool,
    max: u32,
) -> Result<SubscriptionPut, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('private-subs ' || $1, 0))")
        .bind(subscriber)
        .execute(&mut *tx)
        .await?;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
        .bind(subscriber)
        .fetch_one(&mut *tx)
        .await?;
    if !member {
        return Ok(SubscriptionPut::NotMember);
    }
    let (held, existing): (i64, bool) = sqlx::query_as(
        "SELECT count(*), COALESCE(bool_or(subject_did = $2), false) FROM private_activity_subscriptions WHERE subscriber_did = $1",
    )
    .bind(subscriber)
    .bind(subject)
    .fetch_one(&mut *tx)
    .await?;
    if !existing && held >= i64::from(max) {
        return Ok(SubscriptionPut::LimitReached);
    }
    let (post, reply): (bool, bool) = sqlx::query_as(
        "INSERT INTO private_activity_subscriptions (subscriber_did, subject_did, post_since, reply_since) \
         VALUES ($1, $2, CASE WHEN $3 THEN now() END, CASE WHEN $4 THEN now() END) \
         ON CONFLICT (subscriber_did, subject_did) DO UPDATE SET \
           post_since = CASE WHEN $3 THEN COALESCE(private_activity_subscriptions.post_since, now()) END, \
           reply_since = CASE WHEN $4 THEN COALESCE(private_activity_subscriptions.reply_since, now()) END, \
           updated_at = now() \
         RETURNING post_since IS NOT NULL, reply_since IS NOT NULL",
    )
    .bind(subscriber)
    .bind(subject)
    .bind(post)
    .bind(reply)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(SubscriptionPut::Stored { post, reply })
}

/// One of the caller's private subscriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SubscriptionRow {
    pub subject: String,
    pub post: bool,
    pub reply: bool,
    pub updated_at: DateTime<Utc>,
}

/// Up to `limit` of `subscriber`'s private subscriptions, most recently
/// changed first, after the `updated_at::subject` cursor.
///
/// # Errors
///
/// Database errors.
pub(super) async fn subscription_rows(
    pool: &PgPool,
    subscriber: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
) -> Result<Vec<SubscriptionRow>, sqlx::Error> {
    let (at, subject) = after.map_or((None, String::new()), |(a, s)| (Some(a), s));
    let rows: Vec<(String, bool, bool, DateTime<Utc>)> = sqlx::query_as(
        "SELECT subject_did, post_since IS NOT NULL, reply_since IS NOT NULL, updated_at \
         FROM private_activity_subscriptions \
         WHERE subscriber_did = $1 AND ($2::timestamptz IS NULL OR (updated_at, subject_did) < ($2, $3)) \
         ORDER BY updated_at DESC, subject_did DESC LIMIT $4",
    )
    .bind(subscriber)
    .bind(at)
    .bind(subject)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(subject, post, reply, updated_at)| SubscriptionRow { subject, post, reply, updated_at }).collect())
}

/// What the subscribed-post fan-out reads of a post first (private-activity
/// -subs design §5.3, step 0): no content.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct FanoutPost {
    pub author_did: String,
    pub audience_uri: Option<String>,
    pub reply_parent_uri: Option<String>,
    pub reply_root_uri: Option<String>,
    pub created_at: DateTime<Utc>,
    pub encoded: bool,
    /// The author is a member now.
    pub member: bool,
}

/// [`FanoutPost`] for `uri`, if stored.
///
/// # Errors
///
/// Database errors.
pub(super) async fn fanout_post(pool: &PgPool, uri: &str) -> Result<Option<FanoutPost>, sqlx::Error> {
    sqlx::query_as(
        "SELECT p.author_did, p.audience_uri, p.reply_parent_uri, p.reply_root_uri, p.created_at, \
           p.encoded_content IS NOT NULL AS encoded, \
           EXISTS (SELECT 1 FROM members m WHERE m.did = p.author_did) AS member \
         FROM private_posts p WHERE p.uri = $1",
    )
    .bind(uri)
    .fetch_optional(pool)
    .await
}

/// The subscribed-post fan-out's candidates for the post `uri` by `author`
/// (private-activity-subs design §5.3, step 1), each with whether the
/// subscriber is a ready member: the public fan-out's rules (the kind's flag
/// on since before the post's second, a member other than the author, the
/// author in S and backfilled once, the declaration and the follow, no
/// other private notification of this record, no muted thread), over
/// `pending` alone when given.
///
/// # Errors
///
/// Database errors.
pub(super) async fn fanout_candidates(
    pool: &PgPool,
    author: &str,
    uri: &str,
    post: &FanoutPost,
    pending: Option<&[String]>,
) -> Result<Vec<(String, bool)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT s.subscriber_did, m.ready_at IS NOT NULL \
         FROM private_activity_subscriptions s \
         JOIN members m ON m.did = s.subscriber_did \
         CROSS JOIN (SELECT COALESCE((SELECT r.allow_subscriptions FROM actor_self_records r, dids rd \
                                      WHERE rd.did = $1 AND r.author = rd.id AND r.coll = 13), \
                                     'followers') AS allow) d \
         WHERE s.subject_did = $1 AND s.subscriber_did <> $1 \
           AND ($6::text[] IS NULL OR s.subscriber_did = ANY($6)) \
           AND (CASE WHEN $3 THEN s.reply_since ELSE s.post_since END) \
                 < date_trunc('second', $4::timestamptz) + interval '1 second' \
           AND EXISTS (SELECT 1 FROM scope_dids sd WHERE sd.did = $1) \
           AND EXISTS (SELECT 1 FROM sync_state y WHERE y.did = $1 AND y.last_resync_at IS NOT NULL) \
           AND d.allow IN ('followers', 'mutuals') \
           AND EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = s.subscriber_did) \
                       AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = $1)) \
           AND (d.allow <> 'mutuals' \
                OR EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1) \
                           AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = s.subscriber_did))) \
           AND NOT EXISTS (SELECT 1 FROM private_notifications n \
                           WHERE n.recipient_did = s.subscriber_did AND n.record_uri = $2) \
           AND NOT EXISTS (SELECT 1 FROM thread_mutes t \
                           WHERE t.viewer_did = s.subscriber_did AND t.root_uri IN ($2, $5::text)) \
         ORDER BY s.subscriber_did",
    )
    .bind(author)
    .bind(uri)
    .bind(post.reply_parent_uri.is_some())
    .bind(post.created_at)
    .bind(&post.reply_root_uri)
    .bind(pending)
    .fetch_all(pool)
    .await
}

/// Whether the post `uri`'s governing audience G, when its mode is
/// `following`, has its owner O's follows verified (private-activity-subs
/// design §5.4 step 4b): rule 8 under `following` needs the flag for every
/// reader. G and O are fact 8's, which do not depend on the reader; any
/// other mode, or no G, is ready.
///
/// # Errors
///
/// Database errors.
pub(super) async fn following_ready(pool: &PgPool, uri: &str, cap: u32) -> Result<bool, sqlx::Error> {
    let f = fact8(pool, "", uri, cap).await?;
    let (Some(gov), Some(owner)) = (f.gov, f.owner) else {
        return Ok(true);
    };
    sqlx::query_scalar(&format!(
        "SELECT COALESCE((SELECT a.mode FROM private_audiences a WHERE a.uri = $1), 'list') <> 'following' OR {}",
        follows_verified("$2")
    ))
    .bind(gov)
    .bind(owner)
    .fetch_one(pool)
    .await
}

/// Write the `subscribed-post` notifications of the post `uri` by `author`
/// to `recipients` (private-activity-subs design §5.5), on the caller's
/// transaction: the post's row locked `FOR KEY SHARE` first, so a delete
/// waits for this commit and then takes the rows; each recipient checked
/// again (a member, subscribed to this kind since before the post, no block
/// either way with the author, no other row for the record, no muted
/// thread). Returns the rows written.
///
/// # Errors
///
/// Database errors.
pub(super) async fn fanout_insert(
    conn: &mut sqlx::PgConnection,
    author: &str,
    uri: &str,
    recipients: &[String],
) -> Result<u64, sqlx::Error> {
    sqlx::query("SELECT 1 FROM private_posts WHERE uri = $1 FOR KEY SHARE").bind(uri).execute(&mut *conn).await?;
    let ids: Vec<i64> = sqlx::query_scalar(&format!(
        "INSERT INTO private_notifications (recipient_did, author_did, reason, record_uri, record_cid, record_root) \
         SELECT r.did, $1, 'subscribed-post', $2, p.cid, p.reply_root_uri \
         FROM unnest($3::text[]) AS r(did) JOIN private_posts p ON p.uri = $2 \
         WHERE EXISTS (SELECT 1 FROM members m WHERE m.did = r.did) \
           AND EXISTS (SELECT 1 FROM private_activity_subscriptions s \
                       WHERE s.subscriber_did = r.did AND s.subject_did = $1 \
                         AND (CASE WHEN p.reply_parent_uri IS NOT NULL THEN s.reply_since ELSE s.post_since END) \
                             < date_trunc('second', p.created_at) + interval '1 second') \
           AND NOT {blocked} \
           AND NOT EXISTS (SELECT 1 FROM private_notifications n WHERE n.recipient_did = r.did AND n.record_uri = $2) \
           AND NOT EXISTS (SELECT 1 FROM thread_mutes t WHERE t.viewer_did = r.did AND t.root_uri IN ($2, p.reply_root_uri)) \
         ON CONFLICT DO NOTHING RETURNING id",
        blocked = blocked("r.did", "$1"),
    ))
    .bind(author)
    .bind(uri)
    .bind(recipients)
    .fetch_all(&mut *conn)
    .await?;
    // A fan-out follows a live first store, so its rows push.
    super::push::mark(&mut *conn, &ids).await?;
    Ok(ids.len() as u64)
}

/// A private post's valid threadgate (private posting §4.4): the gate in
/// the post author's repo with the post's rkey.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub(super) struct ThreadgateRow {
    pub post_uri: String,
    pub uri: String,
    pub cid: String,
    pub record: serde_json::Value,
    /// `None`: the field is absent (anyone may reply); `[]`: nobody.
    pub allow: Option<serde_json::Value>,
    pub hidden_replies: Vec<String>,
}

/// A gate counts only when its author is its post's author and its rkey is
/// its post's rkey (`hydration/thread.rs`'s rule), over the gate row `g`.
const VALID_GATE: &str = "g.author_did = split_part(g.post_uri, '/', 3) AND g.rkey = split_part(g.post_uri, '/', 5)";

/// The valid private threadgates of `posts` (non-content: a gate is a stock
/// public record). Callers use a gate only for a root read for the reader
/// in the request (C-17).
///
/// # Errors
///
/// Database errors.
pub(super) async fn threadgates(pool: &PgPool, posts: &[String]) -> Result<Vec<ThreadgateRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT g.post_uri, g.uri, g.cid, g.record, g.allow, g.hidden_replies FROM private_threadgates g \
         WHERE g.post_uri = ANY($1) AND {VALID_GATE}"
    ))
    .bind(posts)
    .fetch_all(pool)
    .await
}

/// The private replies the stored gates of the public roots `roots` hide
/// from `viewer` (public-root-gates design §5.2): each listed among a valid
/// gate's first 300 `hiddenReplies` (the lexicon's `maxLength`), stored,
/// claiming that gate's post as its root, and not by `viewer`. A gate is a
/// public record, so no root is read.
///
/// # Errors
///
/// Database errors.
pub(super) async fn public_root_hidden(pool: &PgPool, viewer: &str, roots: &[String]) -> Result<Vec<String>, sqlx::Error> {
    if roots.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_scalar(&format!(
        "SELECT p.uri FROM private_threadgates g \
         CROSS JOIN LATERAL unnest(g.hidden_replies[1:300]) AS h(uri) \
         JOIN private_posts p ON p.uri = h.uri AND p.reply_root_uri = g.post_uri \
         WHERE g.post_uri = ANY($1) AND split_part(g.post_uri, '/', 4) = 'app.bsky.feed.post' \
           AND {VALID_GATE} AND p.author_did <> $2"
    ))
    .bind(roots)
    .bind(viewer)
    .fetch_all(pool)
    .await
}

/// Among `uris`, the private posts the stored gate of the public root each
/// claims hides from `viewer` (public-root-gates design §5.2), for
/// candidates whose roots are not known yet.
///
/// # Errors
///
/// Database errors.
pub(super) async fn public_root_hidden_among(pool: &PgPool, viewer: &str, uris: &[String]) -> Result<Vec<String>, sqlx::Error> {
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_scalar(&format!(
        "SELECT p.uri FROM private_posts p JOIN private_threadgates g ON g.post_uri = p.reply_root_uri \
         WHERE p.uri = ANY($1) AND p.author_did <> $2 \
           AND split_part(p.reply_root_uri, '/', 4) = 'app.bsky.feed.post' \
           AND {VALID_GATE} AND p.uri = ANY(g.hidden_replies[1:300])"
    ))
    .bind(uris)
    .bind(viewer)
    .fetch_all(pool)
    .await
}

/// A private post's valid postgate: whether it turns embedding off
/// (`app.bsky.feed.postgate#disableRule`) and the quoting URIs it detaches.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct PostgateRow {
    pub post_uri: String,
    pub embedding_disabled: bool,
    pub detached: Vec<String>,
}

/// The valid private postgates of `posts`.
///
/// # Errors
///
/// Database errors.
pub(super) async fn postgates(pool: &PgPool, posts: &[String]) -> Result<Vec<PostgateRow>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT g.post_uri, \
           COALESCE(g.embedding_rules @> '[{{\"$type\": \"app.bsky.feed.postgate#disableRule\"}}]'::jsonb, false) AS embedding_disabled, \
           g.detached_embedding_uris AS detached \
         FROM private_postgates g WHERE g.post_uri = ANY($1) AND {VALID_GATE}"
    ))
    .bind(posts)
    .fetch_all(pool)
    .await
}

/// Whether `did` is among the DIDs the private post `uri` mentions
/// (`mention_dids`, a structural fact, §3.1): a `mentionRule`'s input, for a
/// root read for the reader in the request.
///
/// # Errors
///
/// Database errors.
pub(super) async fn mentions(pool: &PgPool, uri: &str, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_posts WHERE uri = $1 AND $2 = ANY(mention_dids))")
        .bind(uri)
        .bind(did)
        .fetch_one(pool)
        .await
}

/// A feed candidate (private posting §4.7): the private post to read, its
/// sort time and tie key, and for a repost item the repost's URI and its
/// author. A post's own item sorts by the post's `created_at` and its key
/// (the rkey on an author feed, the URI on the timeline); a repost item by
/// the repost's `created_at` and the repost's URI.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct FeedCandidate {
    pub uri: String,
    pub created_at: DateTime<Utc>,
    pub key: String,
    pub repost_uri: Option<String>,
    pub reposter: Option<String>,
}

/// A feed shape's final SELECT (§3.2): every `c` row, its verdict, in the
/// merged key order.
fn feed_final() -> String {
    format!(
        "SELECT s1.uri, s1.created_at, s1.key, s1.repost_uri, s1.reposter, {PASS} FROM {PV_JOIN} \
         ORDER BY s1.created_at DESC, s1.key COLLATE \"C\" DESC"
    )
}

/// A feed row with its verdict.
type FeedRow = (String, DateTime<Utc>, String, Option<String>, Option<String>, bool);

fn judged_feed(rows: Vec<FeedRow>) -> Vec<(FeedCandidate, bool)> {
    rows.into_iter()
        .map(|(uri, created_at, key, repost_uri, reposter, pass)| {
            (FeedCandidate { uri, created_at, key, repost_uri, reposter }, pass)
        })
        .collect()
}

/// The conditions on a repost item's repost `rp` for the requester `$1`
/// (private posting §4.7, C-2): it reposts a `postPrivate` URI, its author
/// is a member, and no block stands between that author and the requester.
fn repost_item() -> String {
    format!(
        "rp.subj_coll = 27 \
         AND EXISTS (SELECT 1 FROM members m WHERE m.did = rpa.did) \
         AND NOT {blocked}",
        blocked = blocked("$1", "rpa.did")
    )
}

/// The repost arms' rows: a repost `rp` with its author's DID row `rpa`
/// and the private post `p` it reposts, joined on the post's key.
const REPOST_ARM_FROM: &str = "reposts rp JOIN dids rpa ON rpa.id = rp.author \
     JOIN private_posts p ON p.uri = at_uri(rp.subj_author, rp.subj_coll, rp.subj_rkey)";

/// A repost's URI text, rebuilt from its key: the repost arms' tie key.
const REPOST_URI: &str = "at_uri(rp.author, 3::smallint, rp.rkey)";

/// `$1` does not fully mute `did` (an SQL expression), directly or through
/// a moderation list that applies, as on the public timeline; a list not
/// while `$1` follows `did` ([`subscriber_follows`]).
fn not_muted(did: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM mutes m WHERE m.viewer_did = $1 AND m.subject_did = {did} AND m.scope = 'full') \
         AND NOT EXISTS (SELECT 1 FROM list_references r \
                         JOIN subscribed_lists l ON l.list_uri = r.list_uri \
                         JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
                         WHERE r.member_did = $1 AND i.subject_did = {did} AND {applies} AND NOT {follows})",
        applies = crate::hydration::APPLIES,
        follows = subscriber_follows("$1", did),
    )
}

/// `getAuthorFeed`'s `filter` (P-20, §4.14; P-30, private-media-filters
/// design §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AuthorFilter {
    /// `posts_with_replies`: every post, and repost items.
    Replies,
    /// `posts_and_author_threads`: top-level posts and replies in the
    /// actor's own threads, and repost items.
    OwnThreads,
    /// `posts_with_media`: posts whose embed has images or a gallery; no
    /// repost items.
    Media,
    /// `posts_with_video`: posts whose embed has a video; no repost items.
    Video,
}

impl AuthorFilter {
    /// Every filter, for the tests that run each shape under all four.
    #[cfg(any(test, feature = "testing"))]
    pub(super) const ALL: [Self; 4] = [Self::Replies, Self::OwnThreads, Self::Media, Self::Video];

    /// The `media_kinds` bit a media filter keeps; `None` for the others.
    pub(super) fn media_bit(self) -> Option<u8> {
        match self {
            Self::Media => Some(super::media::IMAGE),
            Self::Video => Some(super::media::VIDEO),
            Self::Replies | Self::OwnThreads => None,
        }
    }
}

/// `getAuthorFeed`'s statement (§3.2): `$1` the reader, `$2` the actor,
/// `$3`/`$4` the position, `$5` the batch. `c` is HEAD's two arms, each with
/// its own conditions, keyset, order and limit, under the merged key. The
/// media filters take the posts arm alone, with the bit as a literal so the
/// partial index of migration 0035 is provably usable.
pub(super) fn author_statement(filter: AuthorFilter, cap: u32) -> String {
    let posts = |cond: &str| {
        format!(
            "(SELECT {COLS}, p.created_at, p.rkey COLLATE \"C\" AS key, NULL::text AS repost_uri, NULL::text AS reposter \
              FROM private_posts p \
              WHERE p.author_did = $2 {cond} \
                AND ($3::timestamptz IS NULL OR (p.created_at, p.rkey COLLATE \"C\") < ($3, $4 COLLATE \"C\")) \
              ORDER BY p.created_at DESC, p.rkey COLLATE \"C\" DESC LIMIT $5)"
        )
    };
    let with_reposts = |cond: &str| {
        format!(
            "{posts} \
             UNION ALL \
             (SELECT {COLS}, rp.created_at, {REPOST_URI} COLLATE \"C\", {REPOST_URI}, rpa.did \
              FROM {REPOST_ARM_FROM} \
              WHERE rp.author = (SELECT x.id FROM dids x WHERE x.did = $2) AND {repost} \
                AND ($3::timestamptz IS NULL OR (rp.created_at, {REPOST_URI} COLLATE \"C\") < ($3, $4 COLLATE \"C\")) \
              ORDER BY rp.created_at DESC, {REPOST_URI} COLLATE \"C\" DESC LIMIT $5) \
             ORDER BY created_at DESC, key DESC LIMIT $5",
            posts = posts(cond),
            repost = repost_item(),
        )
    };
    let c = match (filter, filter.media_bit()) {
        (_, Some(bit)) => posts(&format!("AND (p.media_kinds & {bit}) <> 0")),
        (AuthorFilter::OwnThreads, None) => with_reposts("AND (p.reply_parent_uri IS NULL OR split_part(p.reply_root_uri, '/', 3) = $2)"),
        (_, None) => with_reposts(""),
    };
    walked(&c, "", &feed_final(), cap)
}

/// One batch of the actor's posts, and the actor's reposts of private posts
/// (private posting §4.7) when the actor is a member with no block either
/// way with the requester, newest first, after the position
/// `(created_at, key)`, each with its verdict (§3.2).
///
/// With [`AuthorFilter::OwnThreads`] (P-20's `posts_and_author_threads`, §4.14) the
/// actor's own posts are its top-level posts and its replies in threads
/// whose **claimed** root is the actor's (C-18); repost items are kept
/// under both filters, as on the stock feed. The media filters keep the
/// actor's posts whose `media_kinds` has their bit, and no repost items.
///
/// # Errors
///
/// Database errors.
#[allow(clippy::too_many_arguments)]
pub(super) async fn author_batch(
    pool: &PgPool,
    requester: &str,
    author: &str,
    filter: AuthorFilter,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<(FeedCandidate, bool)>, sqlx::Error> {
    let (at, key) = after.map_or((None, String::new()), |(a, k)| (Some(a), k));
    let chain = cap.into();
    let rows: Vec<FeedRow> = sqlx::query_as(&chain.apply(author_statement(filter, chain.hops)))
        .bind(requester)
        .bind(author)
        .bind(at)
        .bind(key)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(judged_feed(rows))
}

/// `getTimeline`'s statement (§3.2): `$1` the reader, `$2`/`$3` the
/// position, `$4` the batch.
pub(super) fn timeline_statement(cap: u32) -> String {
    let c = format!(
        "(SELECT {COLS}, p.created_at, p.uri COLLATE \"C\" AS key, NULL::text AS repost_uri, NULL::text AS reposter \
          FROM private_posts p \
          WHERE (p.author_did = $1 OR p.author_did IN (SELECT fs.did FROM follows f JOIN dids fs ON fs.id = f.subject \
                                                       WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1))) \
            AND {post_muted} \
            AND ($2::timestamptz IS NULL OR (p.created_at, p.uri COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
          ORDER BY p.created_at DESC, p.uri COLLATE \"C\" DESC LIMIT $4) \
         UNION ALL \
         (SELECT {COLS}, rp.created_at, {REPOST_URI} COLLATE \"C\", {REPOST_URI}, rpa.did \
          FROM {REPOST_ARM_FROM} \
          WHERE (rp.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1) \
                 OR rp.author IN (SELECT f.subject FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1))) \
            AND {repost} AND {reposter_muted} \
            AND ($2::timestamptz IS NULL OR (rp.created_at, {REPOST_URI} COLLATE \"C\") < ($2, $3 COLLATE \"C\")) \
          ORDER BY rp.created_at DESC, {REPOST_URI} COLLATE \"C\" DESC LIMIT $4) \
         ORDER BY created_at DESC, key DESC LIMIT $4",
        post_muted = not_muted("p.author_did"),
        repost = repost_item(),
        reposter_muted = not_muted("rpa.did"),
    );
    walked(&c, "", &feed_final(), cap)
}

/// One batch of the home timeline's candidates (design-v3 §1.7 item 12;
/// private posting §4.7), newest first, after the `created_at::key` cursor,
/// each with its verdict (§3.2):
/// - posts whose author is the requester or an account the requester
///   follows, as this AppView has indexed the follows, keyed by URI (across
///   authors a record key is not unique);
/// - repost items: reposts by the requester or an account it follows, a
///   member (C-2), of a stored private post, keyed by the repost's URI.
///
/// A mute applies here as it does on the public timeline: a post's author,
/// or a reposter, that the requester fully mutes, directly or through a
/// moderation list that applies, is left out. So is a reposter with a block
/// either way.
///
/// # Errors
///
/// Database errors.
pub(super) async fn timeline_batch(
    pool: &PgPool,
    requester: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<(FeedCandidate, bool)>, sqlx::Error> {
    let (at, key) = after.map_or((None, String::new()), |(a, k)| (Some(a), k));
    let chain = cap.into();
    let rows: Vec<FeedRow> = sqlx::query_as(&chain.apply(timeline_statement(chain.hops)))
        .bind(requester)
        .bind(at)
        .bind(key)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(judged_feed(rows))
}

/// The counts on a private post view (private posting §3.4, P-2): each
/// counts only what the reader is entitled to know exists.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Counts {
    pub reply: i64,
    pub repost: i64,
    pub like: i64,
    pub quote: i64,
}

/// A like or a repost: the public interaction tables the private views read
/// (by member likers only, C-2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Interaction {
    Like,
    Repost,
}

impl Interaction {
    fn table(self) -> &'static str {
        match self {
            Self::Like => "likes",
            Self::Repost => "reposts",
        }
    }

    /// The collection id of the table's own records.
    fn coll(self) -> i16 {
        match self {
            Self::Like => 2,
            Self::Repost => 3,
        }
    }
}

/// An interaction row `l`, with its author's DID row `la`, that counts for
/// the reader `$1`: by a member, with no block either way with the reader.
fn counted_interaction() -> String {
    format!(
        "EXISTS (SELECT 1 FROM members m WHERE m.did = la.did) AND NOT {blocked}",
        blocked = blocked("$1", "la.did")
    )
}

/// A quote reference `q` that counts for the reader `$1`: no block either
/// way between its author and the reader (§3.4).
fn counted_quote_ref() -> String {
    format!("NOT {}", blocked("$1", "q.author_did"))
}

/// The counts of `uris` for `reader`, one query per kind (§3.4). Every join
/// is on a URI (§3.5), so a post's counts survive a CID change.
/// - `replyCount`: private replies passing the prefilter (§3.2), which
///   carries the moderation test; a reply that fails decode or waits on its
///   owner's readiness counts, since that fails for every reader alike.
/// - `likeCount`, `repostCount`: member likers (reposters) with no block
///   either way, each account once however many records it has (#727).
/// - `quoteCount`: private quotes passing the prefilter, and members'
///   public quotes whose author has no block either way.
///
/// # Errors
///
/// Database errors.
pub(super) async fn counts(pool: &PgPool, reader: &str, uris: &[String], cap: impl Into<Chain>) -> Result<HashMap<String, Counts>, sqlx::Error> {
    let chain = cap.into();
    let k = climb_keys(chain.hops);
    counts_sliced(pool, reader, uris, chain, k, None).await
}

/// [`counts`] with K given (shared-walk §2.5). `replyCount` reads `uris`
/// in slices of `k` past `k`; `quoteCount` always takes its keys, then its
/// slices of at most `k`, then the public references, each in one
/// [`SLICED`] transaction. `between`, tests only (T-63), is run on the pool
/// after the first quote slice.
///
/// # Errors
///
/// Database errors.
pub(super) async fn counts_sliced(
    pool: &PgPool,
    reader: &str,
    uris: &[String],
    cap: impl Into<Chain>,
    k: usize,
    between: Option<&str>,
) -> Result<HashMap<String, Counts>, sqlx::Error> {
    let mut out: HashMap<String, Counts> = HashMap::new();
    if uris.is_empty() {
        return Ok(out);
    }
    let k = k.max(1);
    let chain = cap.into();
    let cap = chain.hops;
    let reply_sql = chain.apply(reply_counts_statement(cap));
    let replies: Vec<(String, i64)> = if uris.len() <= k {
        sqlx::query_as(&reply_sql).bind(reader).bind(uris).fetch_all(pool).await?
    } else {
        // Each parent once, so that each parent's replies are all in its
        // own slice.
        let mut distinct = uris.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        let mut tx = pool.begin_with(SLICED).await?;
        let mut rows = Vec::new();
        for slice in distinct.chunks(k) {
            let part: Vec<(String, i64)> = sqlx::query_as(&reply_sql).bind(reader).bind(slice).fetch_all(&mut *tx).await?;
            rows.extend(part);
        }
        tx.commit().await?;
        rows
    };
    for (uri, n) in replies {
        out.entry(uri).or_default().reply = n;
    }
    for kind in [Interaction::Like, Interaction::Repost] {
        // Each URI read as its subject's key; a private post's URI is whole.
        let rows: Vec<(String, i64)> = sqlx::query_as(&format!(
            "SELECT u.uri, count(DISTINCT l.author) FROM unnest($2::text[]) AS u(uri) CROSS JOIN LATERAL ref_of(u.uri) s \
             JOIN {table} l ON l.subj_author = s.author AND l.subj_rkey = s.rkey AND l.subj_coll = s.coll \
             JOIN dids la ON la.id = l.author \
             WHERE {counted} GROUP BY u.uri",
            table = kind.table(),
            counted = counted_interaction(),
        ))
        .bind(reader)
        .bind(uris)
        .fetch_all(pool)
        .await?;
        for (uri, n) in rows {
            let c = out.entry(uri).or_default();
            match kind {
                Interaction::Like => c.like = n,
                Interaction::Repost => c.repost = n,
            }
        }
    }
    // At most K keys: one statement, one snapshot, no slice.
    let bounded: Vec<(Option<String>, i64, bool)> =
        sqlx::query_as(&chain.apply(quote_counts_bounded_statement(cap, k))).bind(reader).bind(uris).fetch_all(pool).await?;
    if !bounded.iter().any(|(_, _, over)| *over) {
        for (uri, n, _) in bounded {
            if let Some(uri) = uri {
                out.entry(uri).or_default().quote = n;
            }
        }
        return Ok(out);
    }
    let mut tx = pool.begin_with(SLICED).await?;
    let keys: Vec<String> = sqlx::query_scalar(QUOTE_KEYS).bind(uris).fetch_all(&mut *tx).await?;
    let slice_sql = chain.apply(quote_counts_slice_statement(cap));
    let mut quotes: HashMap<String, i64> = HashMap::new();
    for (i, slice) in keys.chunks(k).enumerate() {
        let rows: Vec<(String, i64)> = sqlx::query_as(&slice_sql).bind(reader).bind(uris).bind(slice).fetch_all(&mut *tx).await?;
        for (uri, n) in rows {
            *quotes.entry(uri).or_default() += n;
        }
        if i == 0
            && let Some(sql) = between
        {
            sqlx::query(sql).execute(pool).await?;
        }
    }
    let refs: Vec<(String, i64)> = sqlx::query_as(&quote_refs_statement()).bind(reader).bind(uris).fetch_all(&mut *tx).await?;
    tx.commit().await?;
    for (uri, n) in refs {
        *quotes.entry(uri).or_default() += n;
    }
    for (uri, n) in quotes {
        out.entry(uri).or_default().quote = n;
    }
    Ok(out)
}

/// `k` as an SQL literal, kept inside `bigint`.
fn k_literal(k: usize) -> u64 {
    u64::try_from(k).unwrap_or(u64::MAX).min(1 << 40)
}

/// `quoteCount` in one statement when it has at most `k` private keys
/// (#720, B-5's ordinary pages): `c` reads at most `k` + 1 of them, and the
/// final answers HEAD's single statement when `c` holds at most `k`, else
/// one row flagged over, with nothing walked (the gate is a one-time
/// filter). One statement reads one snapshot, and no statement climbs from
/// more than K start parents, so §2.5's rule holds without the slices'
/// round trips. `$1` the reader, `$2` the quoted posts.
pub(super) fn quote_counts_bounded_statement(cap: u32, k: usize) -> String {
    let k = k_literal(k);
    walked(
        &format!("SELECT {COLS}, p.quote_uri FROM private_posts p WHERE p.quote_uri = ANY($2) LIMIT {}", k + 1),
        "",
        &format!(
            "SELECT x.quoted, x.n, false FROM ( \
               SELECT quoted, count(*) AS n FROM ( \
                 SELECT s1.quote_uri AS quoted FROM {PV_JOIN} WHERE {PASS} \
                 UNION ALL \
                 SELECT q.quoted_uri FROM private_quote_refs q WHERE q.quoted_uri = ANY($2) AND {counted} \
               ) y GROUP BY quoted) x \
             WHERE (SELECT count(*) FROM c) <= {k} \
             UNION ALL \
             SELECT NULL, 0, true WHERE (SELECT count(*) FROM c) > {k}",
            counted = counted_quote_ref(),
        ),
        cap,
    )
}

/// `quoteCount`'s keys (shared-walk §2.5): `$1` the quoted posts; one scan
/// of `private_posts_quote`.
const QUOTE_KEYS: &str = "SELECT p.uri FROM private_posts p WHERE p.quote_uri = ANY($1)";

/// One slice of `quoteCount`'s private term (§3.2; shared-walk §2.5): `$1`
/// the reader, `$2` the quoted posts, `$3` the slice of keys.
pub(super) fn quote_counts_slice_statement(cap: u32) -> String {
    walked(
        &format!("SELECT {COLS}, p.quote_uri FROM private_posts p WHERE p.quote_uri = ANY($2) AND p.uri = ANY($3)"),
        "",
        &format!("SELECT s1.quote_uri, count(*) FROM {PV_JOIN} WHERE {PASS} GROUP BY s1.quote_uri"),
        cap,
    )
}

/// `quoteCount`'s public term, HEAD's refs arm in its own statement: `$1`
/// the reader, `$2` the quoted posts.
pub(super) fn quote_refs_statement() -> String {
    format!(
        "SELECT q.quoted_uri, count(*) FROM private_quote_refs q WHERE q.quoted_uri = ANY($2) AND {counted} GROUP BY q.quoted_uri",
        counted = counted_quote_ref(),
    )
}

/// `replyCount`'s statement (§3.2): `$1` the reader, `$2` the parents; one
/// walk per distinct key, so siblings share it.
pub(super) fn reply_counts_statement(cap: u32) -> String {
    walked(
        &format!("SELECT {COLS} FROM private_posts p WHERE p.reply_parent_uri = ANY($2)"),
        "",
        &format!("SELECT s1.reply_parent_uri, count(*) FROM {PV_JOIN} WHERE {PASS} GROUP BY s1.reply_parent_uri"),
        cap,
    )
}

/// `quoteCount`'s single statement as it stood before the slices
/// (shared-walk T-60, T-63's reference): `$1` the reader, `$2` the quoted
/// posts.
#[cfg(any(test, feature = "testing"))]
pub(super) fn quote_counts_statement(cap: u32) -> String {
    walked(
        &format!("SELECT {COLS}, p.quote_uri FROM private_posts p WHERE p.quote_uri = ANY($2)"),
        "",
        &format!(
            "SELECT quoted, count(*) FROM ( \
               SELECT s1.quote_uri AS quoted FROM {PV_JOIN} WHERE {PASS} \
               UNION ALL \
               SELECT q.quoted_uri FROM private_quote_refs q WHERE q.quoted_uri = ANY($2) AND {counted} \
             ) x GROUP BY quoted",
            counted = counted_quote_ref(),
        ),
        cap,
    )
}

/// The URI of `viewer`'s own like or repost of each of `uris`, the newest
/// when there are several (`viewer.like`, `viewer.repost`, §4.6). The
/// viewer is a member, so its likes are stored in every mode.
///
/// # Errors
///
/// Database errors.
pub(super) async fn own_interactions(
    pool: &PgPool,
    viewer: &str,
    kind: Interaction,
    uris: &[String],
) -> Result<HashMap<String, String>, sqlx::Error> {
    let rows: Vec<(String, String)> = sqlx::query_as(&format!(
        "SELECT DISTINCT ON (u.uri) u.uri, at_uri(l.author, {coll}::smallint, l.rkey) \
         FROM unnest($2::text[]) AS u(uri) CROSS JOIN LATERAL ref_of(u.uri) s \
         JOIN {table} l ON l.author = (SELECT x.id FROM dids x WHERE x.did = $1) \
           AND l.subj_author = s.author AND l.subj_rkey = s.rkey AND l.subj_coll = s.coll \
         ORDER BY u.uri, l.created_at DESC, l.rkey DESC",
        table = kind.table(),
        coll = kind.coll(),
    ))
    .bind(viewer)
    .bind(uris)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// The thread roots among `roots` that `viewer` muted (`thread_mutes`, the
/// viewer's own rows; §4.6, §4.11).
///
/// # Errors
///
/// Database errors.
pub(super) async fn muted_roots(pool: &PgPool, viewer: &str, roots: &[String]) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT root_uri FROM thread_mutes WHERE viewer_did = $1 AND root_uri = ANY($2)")
        .bind(viewer)
        .bind(roots)
        .fetch_all(pool)
        .await
}

/// A liker or reposter of a readable private post: `(author, created_at,
/// indexed_at, uri)`. The row's `indexed_at` is its `created_at`.
pub(super) type InteractionRow = (String, DateTime<Utc>, DateTime<Utc>, String);

/// An interaction row `l` that is its author's newest of its subject, so a
/// listing shows each account once, as [`counts`] counts it (#727).
fn newest_of_account(table: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM {table} x WHERE x.subj_author = l.subj_author AND x.subj_rkey = l.subj_rkey \
           AND x.subj_coll = l.subj_coll AND x.author = l.author \
           AND (x.created_at, x.rkey) > (l.created_at, l.rkey))"
    )
}

/// `getLikes` and `getRepostedBy` (private posting §4.7): the rows on
/// `subject` that count for `reader` (as [`counts`] counts them), one per
/// account, its newest, newest first, after the plain `created_at::uri`
/// cursor. They are public records of members; the caller has read
/// `subject`.
///
/// # Errors
///
/// Database errors.
pub(super) async fn interactions(
    pool: &PgPool,
    reader: &str,
    kind: Interaction,
    subject: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
) -> Result<Vec<InteractionRow>, sqlx::Error> {
    let (at, uri) = after.map_or((None, String::new()), |(a, u)| (Some(a), u));
    sqlx::query_as(&format!(
        "SELECT la.did, l.created_at, l.created_at, {uri} FROM {table} l \
         JOIN dids la ON la.id = l.author CROSS JOIN ref_of($2) s \
         WHERE l.subj_author = s.author AND l.subj_rkey = s.rkey AND l.subj_coll = s.coll AND {counted} AND {newest} \
           AND ($3::timestamptz IS NULL OR (l.created_at, {uri}) < ($3, $4)) \
         ORDER BY l.created_at DESC, {uri} DESC LIMIT $5",
        uri = format!("at_uri(l.author, {}::smallint, l.rkey)", kind.coll()),
        table = kind.table(),
        counted = counted_interaction(),
        newest = newest_of_account(kind.table()),
    ))
    .bind(reader)
    .bind(subject)
    .bind(at)
    .bind(uri)
    .bind(limit)
    .fetch_all(pool)
    .await
}

/// A `getQuotes` candidate (private posting §4.7): a private quoting post
/// to read (`cid` `None`), or a member's public quoting post, emitted as a
/// reference (`cid` its CID).
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct QuoteCandidate {
    pub uri: String,
    pub created_at: DateTime<Utc>,
    pub cid: Option<String>,
}

/// `getQuotes`' statement (§3.2): `$1` the reader, `$2` the quoted post,
/// `$3`/`$4` the position, `$5` the batch. `c` is HEAD's two arms under a
/// tag `src`: the private arm (`'p'`) goes through stage 1 and the walk, and
/// the refs arm (`'q'`) keeps HEAD's own test and is not prefiltered. The
/// refs are merged in SQL.
pub(super) fn quote_statement(cap: u32) -> String {
    let c = format!(
        "(SELECT 'p' AS src, {COLS}, p.created_at, p.uri COLLATE \"C\" AS key, NULL::text AS cid \
          FROM private_posts p WHERE p.quote_uri = $2 \
            AND ($3::timestamptz IS NULL OR (p.created_at, p.uri COLLATE \"C\") < ($3, $4 COLLATE \"C\")) \
          ORDER BY p.created_at DESC, p.uri COLLATE \"C\" DESC LIMIT $5) \
         UNION ALL \
         (SELECT 'q', NULL::text, NULL::text, NULL::text, NULL::text, NULL::text, q.created_at, q.uri COLLATE \"C\", q.cid \
          FROM private_quote_refs q WHERE q.quoted_uri = $2 AND {counted} \
            AND ($3::timestamptz IS NULL OR (q.created_at, q.uri COLLATE \"C\") < ($3, $4 COLLATE \"C\")) \
          ORDER BY q.created_at DESC, q.uri COLLATE \"C\" DESC LIMIT $5) \
         ORDER BY created_at DESC, key DESC LIMIT $5",
        counted = counted_quote_ref(),
    );
    let final_ = format!(
        "SELECT x.key AS uri, x.created_at, x.cid, x.pass FROM ( \
           SELECT s1.key, s1.created_at, s1.cid, {PASS} AS pass FROM {PV_JOIN} \
           UNION ALL \
           SELECT c.key, c.created_at, c.cid, true FROM c WHERE c.src = 'q') x \
         ORDER BY x.created_at DESC, x.key COLLATE \"C\" DESC"
    );
    walked(&c, "WHERE c.src = 'p'", &final_, cap)
}

/// One batch of the posts quoting `quoted`, newest first, merged by
/// `(created_at, uri)` after the cursor, each with its verdict: private
/// posts by the read rule (§3.2), and public quote references whose author
/// has no block either way with `reader`.
///
/// # Errors
///
/// Database errors.
pub(super) async fn quote_batch(
    pool: &PgPool,
    reader: &str,
    quoted: &str,
    after: Option<(DateTime<Utc>, String)>,
    limit: i64,
    cap: impl Into<Chain>,
) -> Result<Vec<(QuoteCandidate, bool)>, sqlx::Error> {
    let (at, uri) = after.map_or((None, String::new()), |(a, u)| (Some(a), u));
    let chain = cap.into();
    let rows: Vec<(String, DateTime<Utc>, Option<String>, bool)> = sqlx::query_as(&chain.apply(quote_statement(chain.hops)))
        .bind(reader)
        .bind(quoted)
        .bind(at)
        .bind(uri)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|(uri, created_at, cid, pass)| (QuoteCandidate { uri, created_at, cid }, pass))
        .collect())
}

/// A private notification row (private posting §4.8): the caller's own.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub(super) struct NotificationRow {
    pub id: i64,
    pub author_did: String,
    pub reason: String,
    pub reason_subject: Option<String>,
    pub record_uri: String,
    pub record_cid: String,
    /// A public post's record; `None` for a private post, a like or a repost.
    pub public_record: Option<serde_json::Value>,
    pub indexed_at: DateTime<Utc>,
    /// A `poll-vote` row's count of new voters.
    pub poll_voters: Option<i32>,
}

impl NotificationRow {
    /// The row's record is a private post (`reply`, `quote`, `mention`),
    /// read through the pipeline; any other is a member's public record.
    pub(super) fn is_from_private_post(&self) -> bool {
        self.record_uri.split('/').nth(3) == Some(crate::firehose::classifier::NSID_POST_PRIVATE)
    }
}

/// The recipient `$1`'s notification preferences pass the row `n` (private
/// notification preferences design §5.1, §6.1): not `list: false` for its
/// reason's key, and, under `include: "follows"`, the recipient follows its
/// author as stored now. No row, or no key for the reason, passes. The key
/// is the reason, but `subscribedPost` for `subscribed-post`
/// (private-activity-subs design §6), which has no `include`. Each
/// `SELECT q.prefs` names only `$1`, so it runs once per statement; `CASE`
/// reaches the `follows` probe only for a follows-only reason.
pub(super) const PREFERRED: &str = "CASE \
   WHEN (((SELECT q.prefs FROM private_notification_prefs q WHERE q.did = $1) \
          -> (CASE n.reason WHEN 'subscribed-post' THEN 'subscribedPost' ELSE n.reason END)) ->> 'list') = 'false' THEN false \
   WHEN (((SELECT q.prefs FROM private_notification_prefs q WHERE q.did = $1) \
          -> (CASE n.reason WHEN 'subscribed-post' THEN 'subscribedPost' ELSE n.reason END)) ->> 'include') = 'follows' \
     THEN EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT fa.id FROM dids fa WHERE fa.did = $1) \
                  AND f.subject = (SELECT fs.id FROM dids fs WHERE fs.did = n.author_did)) \
   ELSE true END";

/// The recipient `$1`'s `push` preference passes the row `n`: not
/// `push: false` for its reason's key ([`PREFERRED`]'s keys). No row, or no
/// key for the reason, passes.
const PUSHED: &str = "COALESCE((((SELECT q.prefs FROM private_notification_prefs q WHERE q.did = $1) \
       -> (CASE n.reason WHEN 'subscribed-post' THEN 'subscribedPost' ELSE n.reason END)) ->> 'push'), 'true') <> 'false'";

/// The recipients of the private notification rows `ids` to wake (push
/// design): each with a row among them that still exists and that
/// `listNotifications` would keep now ([`notification_kept`]), under its
/// `push` preference ([`PUSHED`]). Sorted, each once.
///
/// # Errors
///
/// Database errors.
pub(super) async fn push_recipients(pool: &PgPool, ids: &[i64]) -> Result<Vec<String>, sqlx::Error> {
    let recipients: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT recipient_did FROM private_notifications WHERE id = ANY($1) ORDER BY 1")
            .bind(ids)
            .fetch_all(pool)
            .await?;
    let check = format!(
        "SELECT EXISTS (SELECT 1 FROM private_notifications n WHERE n.recipient_did = $1 AND n.id = ANY($2) \
           AND {kept} AND {PUSHED})",
        kept = notification_kept(),
    );
    let mut out = Vec::with_capacity(recipients.len());
    for did in recipients {
        let pass: bool = sqlx::query_scalar(&check).bind(&did).bind(ids).fetch_one(pool).await?;
        if pass {
            out.push(did);
        }
    }
    Ok(out)
}

/// Up to `limit` of `recipient`'s private notifications, newest first, after
/// the plain `indexed_at::id` cursor, with the `reasons` filter (none: every
/// reason) and the recipient's notification preferences ([`PREFERRED`]), so
/// a page is filled from rows they allow. The scan applies none of the
/// recipient's other state; [`notification_kept`] follows it.
///
/// # Errors
///
/// Database errors.
pub(super) async fn notification_rows(
    pool: &PgPool,
    recipient: &str,
    after: Option<(DateTime<Utc>, i64)>,
    reasons: &[String],
    limit: i64,
) -> Result<Vec<NotificationRow>, sqlx::Error> {
    let (at, id) = after.map_or((None, 0), |(a, i)| (Some(a), i));
    sqlx::query_as(&format!(
        "SELECT n.id, n.author_did, n.reason, n.reason_subject, n.record_uri, n.record_cid, n.public_record, n.indexed_at, n.poll_voters \
         FROM private_notifications n WHERE n.recipient_did = $1 \
           AND ($2::timestamptz IS NULL OR (n.indexed_at, n.id) < ($2, $3)) \
           AND (cardinality($5::text[]) = 0 OR n.reason = ANY($5)) \
           AND {PREFERRED} \
         ORDER BY n.indexed_at DESC, n.id DESC LIMIT $4",
    ))
    .bind(recipient)
    .bind(at)
    .bind(id)
    .bind(limit)
    .bind(reasons)
    .fetch_all(pool)
    .await
}

/// What a private notification `n` of the recipient `$1` must pass (§4.8,
/// "Reading", step 2), in the list and the count alike:
/// - no block either way with its author, in `blocks` or a member's list
///   block that applies ([`blocked`]);
/// - no full mute of its author, and no scoped mute of its reason (a repost
///   mute: `repost`; a quote mute: `quote`);
/// - no moderation list of the recipient's that applies names its author,
///   unless the recipient follows it ([`subscriber_follows`]);
/// - no muted thread: the record, the root it claims, the subject, or the
///   subject's own claimed root is a muted root;
/// - no enforced `!takedown` on its record or its author;
/// - a row from a public post still holds its record (a like or repost is
///   rebuilt from its own row);
/// - the recipient's notification preferences ([`PREFERRED`]).
fn notification_kept() -> String {
    format!(
        "NOT {blocked} \
         AND NOT EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject IN (n.record_uri, n.author_did) AND l.val = '!takedown') \
         AND (n.public_record IS NOT NULL OR n.reason IN ('like', 'repost') OR split_part(n.record_uri, '/', 4) = '{NSID_POST_PRIVATE}') \
         AND NOT EXISTS (SELECT 1 FROM mutes m WHERE m.viewer_did = $1 AND m.subject_did = n.author_did \
               AND (m.scope = 'full' \
                 OR (m.scope IN ('reposts', 'reposts_and_quotes') AND n.reason = 'repost') \
                 OR (m.scope IN ('quotes', 'reposts_and_quotes') AND n.reason = 'quote'))) \
         AND NOT EXISTS (SELECT 1 FROM list_references r \
                         JOIN subscribed_lists l ON l.list_uri = r.list_uri \
                         JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
                         WHERE r.member_did = $1 AND i.subject_did = n.author_did AND {applies} AND NOT {follows}) \
         AND NOT EXISTS (SELECT 1 FROM thread_mutes t WHERE t.viewer_did = $1 AND t.root_uri IN ( \
               n.record_uri, n.record_root, n.reason_subject, \
               (SELECT s.reply_root_uri FROM private_posts s WHERE s.uri = n.reason_subject), \
               (SELECT ref_text(s.root_author, s.root_coll, s.root_rkey, 1::smallint, s.author, s.rkey, 1::smallint) \
                  FROM posts s, ref_of(n.reason_subject) k WHERE k.coll = 1 AND s.author = k.author AND s.rkey = k.rkey))) \
         AND {PREFERRED}",
        blocked = blocked("$1", "n.author_did"),
        applies = crate::hydration::APPLIES,
        follows = subscriber_follows("$1", "n.author_did"),
    )
}

/// The ids among `ids`, rows of `recipient`, that pass [`notification_kept`].
///
/// # Errors
///
/// Database errors.
pub(super) async fn notifications_kept(pool: &PgPool, recipient: &str, ids: &[i64]) -> Result<Vec<i64>, sqlx::Error> {
    sqlx::query_scalar(&format!(
        "SELECT n.id FROM private_notifications n WHERE n.recipient_did = $1 AND n.id = ANY($2) AND {kept}",
        kept = notification_kept()
    ))
    .bind(recipient)
    .bind(ids)
    .fetch_all(pool)
    .await
}

/// The URIs among `uris` that name a stored private post: a notification
/// from a public record is listed and counted only while its subject is
/// one (§4.8, step 4).
///
/// # Errors
///
/// Database errors.
pub(super) async fn stored_posts(pool: &PgPool, uris: &[String]) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT uri FROM private_posts WHERE uri = ANY($1)")
        .bind(uris)
        .fetch_all(pool)
        .await
}

/// A like or repost row as a notification's record is rebuilt from it:
/// `(uri, subject_uri, subject_cid, created_at)`.
pub(super) type InteractionRecordRow = (String, String, Option<String>, DateTime<Utc>);

/// The like or repost rows among `uris` (public records).
///
/// # Errors
///
/// Database errors.
pub(super) async fn interaction_records(
    pool: &PgPool,
    kind: Interaction,
    uris: &[String],
) -> Result<Vec<InteractionRecordRow>, sqlx::Error> {
    // The row as stored: its subject CID is bytes.
    type Stored = (String, String, Option<Vec<u8>>, DateTime<Utc>);
    let rows: Vec<Stored> = sqlx::query_as(&format!(
        "SELECT u.uri, COALESCE(ref_text(l.subj_author, l.subj_coll, l.subj_rkey, {coll}::smallint, l.author, l.rkey, 4::smallint), ''), \
           l.subj_cid, l.created_at \
         FROM unnest($1::text[]) AS u(uri) CROSS JOIN LATERAL ref_of(u.uri) r \
         JOIN {table} l ON l.author = r.author AND l.rkey = r.rkey \
         WHERE r.coll = {coll}",
        table = kind.table(),
        coll = kind.coll(),
    ))
    .bind(uris)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(uri, subject, cid, at)| (uri, subject, cid.as_deref().map(crate::db::ids::cid_from_db), at))
        .collect())
}

/// When `did` last saw its private notifications.
///
/// # Errors
///
/// Database errors.
pub(super) async fn notification_seen(pool: &PgPool, did: &str) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    sqlx::query_scalar("SELECT seen_at FROM private_notification_seen WHERE did = $1")
        .bind(did)
        .fetch_optional(pool)
        .await
}

/// `updateSeen`: `seen_at = GREATEST(existing, seen_at)`, clamped to now, as
/// the public method does.
///
/// # Errors
///
/// Database errors.
pub(super) async fn update_seen(pool: &PgPool, did: &str, seen_at: DateTime<Utc>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO private_notification_seen (did, seen_at) VALUES ($1, LEAST($2, now())) \
         ON CONFLICT (did) DO UPDATE SET seen_at = GREATEST(private_notification_seen.seen_at, LEAST(EXCLUDED.seen_at, now()))",
    )
    .bind(did)
    .bind(seen_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// `did`'s stored notification preferences, if it wrote any (private
/// notification preferences design §4.1).
///
/// # Errors
///
/// Database errors.
pub(super) async fn notification_prefs(pool: &PgPool, did: &str) -> Result<Option<serde_json::Value>, sqlx::Error> {
    sqlx::query_scalar("SELECT prefs FROM private_notification_prefs WHERE did = $1")
        .bind(did)
        .fetch_optional(pool)
        .await
}

/// `putNotificationPreferences` (§4.2): `supplied`'s keys replace the
/// stored ones whole (`jsonb ||`), in one statement under the row's lock, so
/// two writes of different keys both land. Returns the stored object, or
/// `None` with nothing written when `did` is no longer a member.
///
/// In one transaction, as `appearance_put`: the DID's shared lock (a
/// removal marker holds it exclusively before deleting `members`), then the
/// membership read again, so a put racing a removal either lands before the
/// marker (and the purge after it deletes the row) or finds the member gone.
///
/// # Errors
///
/// Database errors.
pub(super) async fn merge_notification_prefs(
    pool: &PgPool,
    did: &str,
    supplied: &serde_json::Value,
) -> Result<Option<serde_json::Value>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::hooks::pause_in(crate::test_support::hooks::NOTIFICATION_PREFS_BEFORE_LOCK, pool, did).await;
    crate::db::locks::lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::hooks::pause_in(crate::test_support::hooks::NOTIFICATION_PREFS_AFTER_LOCK, pool, did).await;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
    if !member {
        return Ok(None);
    }
    let stored = sqlx::query_scalar(
        "INSERT INTO private_notification_prefs (did, prefs) VALUES ($1, $2) \
         ON CONFLICT (did) DO UPDATE SET prefs = private_notification_prefs.prefs || EXCLUDED.prefs, updated_at = now() \
         RETURNING prefs",
    )
    .bind(did)
    .bind(supplied)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(stored))
}

/// The unseen-row condition of `getUnreadCount` for the recipient `$1`.
const UNSEEN: &str = "n.indexed_at > COALESCE((SELECT seen_at FROM private_notification_seen WHERE did = $1), '-infinity')";

/// `getUnreadCount`'s single statement as it stood before the slices
/// (shared-walk T-60, T-63's reference): `$1` the recipient. `c` is the
/// private-post rows of the unseen notifications, one per notification;
/// the second term is HEAD's public-record arm unchanged.
#[cfg(any(test, feature = "testing"))]
pub(super) fn unread_statement(cap: u32) -> String {
    let kept = notification_kept();
    walked(
        &format!(
            "SELECT {COLS}, n.id FROM private_notifications n JOIN private_posts p ON p.uri = n.record_uri \
             WHERE n.recipient_did = $1 AND {kept} AND {UNSEEN} \
               AND split_part(n.record_uri, '/', 4) = '{NSID_POST_PRIVATE}'"
        ),
        "",
        &format!(
            "SELECT (SELECT count(*) FROM {PV_JOIN} WHERE {PASS}) \
               + (SELECT count(*) FROM private_notifications n WHERE n.recipient_did = $1 AND {kept} AND {UNSEEN} \
                    AND split_part(n.record_uri, '/', 4) IS DISTINCT FROM '{NSID_POST_PRIVATE}' \
                    AND EXISTS (SELECT 1 FROM private_posts s WHERE s.uri = n.reason_subject))"
        ),
        cap,
    )
}

/// `getUnreadCount` (§4.8): the recipient's rows after its last-seen time,
/// under [`notification_kept`], counting only what the list would show:
/// - a row from a private post when the post passes the prefilter for the
///   recipient (§3.2), which carries the moderation test (§3.4), so a
///   mention in a post the recipient cannot read is never counted;
/// - a row from a public record while its subject private post is stored.
///
/// # Errors
///
/// Database errors.
#[cfg(any(test, feature = "testing"))]
pub(super) async fn unread_count(pool: &PgPool, recipient: &str, cap: u32) -> Result<i64, sqlx::Error> {
    unread_count_sliced(pool, recipient, cap, climb_keys(cap), None).await
}

/// [`unread_count`] over the notifications whose reason is one of
/// `reasons` (fast-reads design §5.2 B-1); none: every reason, exactly
/// [`unread_count`]. Applied as `listNotifications` applies its `reasons`,
/// so a reason no row has matches nothing.
///
/// # Errors
///
/// Database errors.
pub(super) async fn unread_count_for(pool: &PgPool, recipient: &str, cap: impl Into<Chain>, reasons: &[String]) -> Result<i64, sqlx::Error> {
    let chain = cap.into();
    let k = climb_keys(chain.hops);
    match reasons_clause(reasons) {
        Some(filter) => unread_count_sliced_for(pool, recipient, chain, k, None, &filter).await,
        None => Ok(0),
    }
}

/// The `reasons` filter as a clause over `n`: empty for no reasons; else
/// the reasons given that a private notification can have, as literals
/// from [`NOTIFICATION_REASONS`] (never the caller's text). `None` when
/// every reason given is one no row has, so nothing can match.
pub(super) fn reasons_clause(reasons: &[String]) -> Option<String> {
    if reasons.is_empty() {
        return Some(String::new());
    }
    let known: Vec<String> = NOTIFICATION_REASONS
        .iter()
        .filter(|k| reasons.iter().any(|r| r == *k))
        .map(|k| format!("'{k}'"))
        .collect();
    (!known.is_empty()).then(|| format!(" AND n.reason IN ({})", known.join(", ")))
}

/// [`unread_count`] with K given (shared-walk §2.5): the unseen
/// private-post rows' ids in one scan, then the walked statement over
/// slices of at most `k` ids, then the public-record term, in one
/// [`SLICED`] transaction. `between`, tests only (T-63), is run on the pool
/// after the first slice.
///
/// # Errors
///
/// Database errors.
#[cfg(any(test, feature = "testing"))]
pub(super) async fn unread_count_sliced(
    pool: &PgPool,
    recipient: &str,
    cap: u32,
    k: usize,
    between: Option<&str>,
) -> Result<i64, sqlx::Error> {
    unread_count_sliced_for(pool, recipient, cap, k, between, "").await
}

/// [`unread_count_sliced`] with a [`reasons_clause`] `filter` in every
/// statement.
async fn unread_count_sliced_for(
    pool: &PgPool,
    recipient: &str,
    cap: impl Into<Chain>,
    k: usize,
    between: Option<&str>,
    filter: &str,
) -> Result<i64, sqlx::Error> {
    let chain = cap.into();
    let cap = chain.hops;
    // At most K candidates: one statement, one snapshot, no slice.
    let bounded: Option<i64> = sqlx::query_scalar(&chain.apply(unread_bounded_statement_for(cap, k, filter))).bind(recipient).fetch_one(pool).await?;
    if let Some(n) = bounded {
        return Ok(n);
    }
    let mut tx = pool.begin_with(SLICED).await?;
    let ids: Vec<i64> = sqlx::query_scalar(&unread_keys_statement_for(filter)).bind(recipient).fetch_all(&mut *tx).await?;
    let slice_sql = chain.apply(unread_slice_statement_for(cap, filter));
    let mut total = 0i64;
    for (i, slice) in ids.chunks(k.max(1)).enumerate() {
        let n: i64 = sqlx::query_scalar(&slice_sql).bind(recipient).bind(slice).fetch_one(&mut *tx).await?;
        total += n;
        if i == 0
            && let Some(sql) = between
        {
            sqlx::query(sql).execute(pool).await?;
        }
    }
    let public: i64 = sqlx::query_scalar(&unread_public_statement_for(filter)).bind(recipient).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(total + public)
}

/// `getUnreadCount` in one statement when it has at most `k` private-post
/// candidates (#720, as [`quote_counts_bounded_statement`]): `c` reads at
/// most `k` + 1, and the count is NULL, with nothing walked, when it holds
/// more. `$1` the recipient.
#[cfg(any(test, feature = "testing"))]
pub(super) fn unread_bounded_statement(cap: u32, k: usize) -> String {
    unread_bounded_statement_for(cap, k, "")
}

fn unread_bounded_statement_for(cap: u32, k: usize, filter: &str) -> String {
    let k = k_literal(k);
    let kept = notification_kept();
    walked(
        &format!(
            "SELECT {COLS}, n.id FROM private_notifications n JOIN private_posts p ON p.uri = n.record_uri \
             WHERE n.recipient_did = $1 AND {kept} AND {UNSEEN}{filter} \
               AND split_part(n.record_uri, '/', 4) = '{NSID_POST_PRIVATE}' LIMIT {}",
            k + 1
        ),
        "",
        &format!(
            "SELECT CASE WHEN (SELECT count(*) FROM c) > {k} THEN NULL ELSE \
               (SELECT count(*) FROM {PV_JOIN} WHERE {PASS}) \
               + (SELECT count(*) FROM private_notifications n WHERE n.recipient_did = $1 AND {kept} AND {UNSEEN}{filter} \
                    AND split_part(n.record_uri, '/', 4) IS DISTINCT FROM '{NSID_POST_PRIVATE}' \
                    AND EXISTS (SELECT 1 FROM private_posts s WHERE s.uri = n.reason_subject)) END"
        ),
        cap,
    )
}

/// The unseen private-post rows of `getUnreadCount`'s recipient `$1`
/// (shared-walk §2.5): one scan of `private_notifications_recipient`,
/// without [`notification_kept`].
#[cfg(any(test, feature = "testing"))]
pub(super) fn unread_keys_statement() -> String {
    unread_keys_statement_for("")
}

fn unread_keys_statement_for(filter: &str) -> String {
    format!(
        "SELECT n.id FROM private_notifications n WHERE n.recipient_did = $1 AND {UNSEEN}{filter} \
           AND split_part(n.record_uri, '/', 4) = '{NSID_POST_PRIVATE}'"
    )
}

/// One slice of `getUnreadCount`'s private term (§3.2; shared-walk §2.5):
/// `$1` the recipient, `$2` the slice of ids; `c` is the private-post rows
/// of the unseen notifications, one per notification, every condition of
/// the single statement kept.
#[cfg(any(test, feature = "testing"))]
pub(super) fn unread_slice_statement(cap: u32) -> String {
    unread_slice_statement_for(cap, "")
}

fn unread_slice_statement_for(cap: u32, filter: &str) -> String {
    walked(
        &format!(
            "SELECT {COLS}, n.id FROM private_notifications n JOIN private_posts p ON p.uri = n.record_uri \
             WHERE n.recipient_did = $1 AND n.id = ANY($2) AND {kept} AND {UNSEEN}{filter} \
               AND split_part(n.record_uri, '/', 4) = '{NSID_POST_PRIVATE}'",
            kept = notification_kept(),
        ),
        "",
        &format!("SELECT count(*) FROM {PV_JOIN} WHERE {PASS}"),
        cap,
    )
}

/// `getUnreadCount`'s public-record term, HEAD's arm in its own statement:
/// `$1` the recipient.
#[cfg(any(test, feature = "testing"))]
pub(super) fn unread_public_statement() -> String {
    unread_public_statement_for("")
}

fn unread_public_statement_for(filter: &str) -> String {
    format!(
        "SELECT count(*) FROM private_notifications n WHERE n.recipient_did = $1 AND {kept} AND {UNSEEN}{filter} \
           AND split_part(n.record_uri, '/', 4) IS DISTINCT FROM '{NSID_POST_PRIVATE}' \
           AND EXISTS (SELECT 1 FROM private_posts s WHERE s.uri = n.reason_subject)",
        kept = notification_kept(),
    )
}

/// A member's appearance row (private-appearance design §3.1), the value as
/// its stored JSON text. `retained_until` is set on a row kept after a
/// removal (private-appearance amendment 1 §3).
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct AppearanceRow {
    pub store: String,
    pub appearance: Option<String>,
    pub rev: i64,
    pub created_at: DateTime<Utc>,
    pub retained_until: Option<DateTime<Utc>>,
}

/// Which appearance row a read may answer (private-appearance amendment 1
/// §6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AppearanceRead {
    /// A member without `includeRetained`: the live row only (RM-1).
    Live,
    /// A member with `includeRetained`: the live row or an unexpired
    /// retained one.
    LiveOrRetained,
    /// A non-member with `includeRetained`: an unexpired retained row only.
    Retained,
}

/// What `releaseAppearance` did (amendment 1 §6.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AppearanceRelease {
    /// The retained row was deleted, or there was none: `{}`.
    Done,
    /// The caller is a member: nothing deleted.
    Member,
    /// An unexpired retained row with another `rev`: nothing deleted.
    Mismatch,
}

/// What `putAppearance`'s write did (§5.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AppearancePut {
    Stored(AppearanceRow),
    /// The caller is no longer a member (a removal after the gate): nothing
    /// written.
    NotMember,
    /// `swapRev` did not match: nothing written.
    Mismatch,
}

/// The columns every appearance statement returns.
const APPEARANCE_COLUMNS: &str = "store, appearance::text AS appearance, rev, created_at, retained_until";
/// A new row's `rev`: the database clock's microseconds.
const CLOCK_REV: &str = "(extract(epoch FROM clock_timestamp()) * 1e6)::bigint";
/// What a put sets besides the value (amendment 1 §6.3): the row is live,
/// and a retained row made live starts over (`migratedAt`). Every right-hand
/// side reads the row as it was.
const APPEARANCE_LIVE: &str = "created_at = CASE WHEN private_appearance.retained_until IS NULL \
     THEN private_appearance.created_at ELSE now() END, retained_until = NULL";

/// `did`'s appearance row as `which` may answer it (§5.2; amendment 1
/// §6.2): an expired row is never answered.
///
/// # Errors
///
/// Database errors.
pub(super) async fn appearance_row(pool: &PgPool, did: &str, which: AppearanceRead) -> Result<Option<AppearanceRow>, sqlx::Error> {
    let kept = match which {
        AppearanceRead::Live => "retained_until IS NULL",
        AppearanceRead::LiveOrRetained => "(retained_until IS NULL OR retained_until > now())",
        AppearanceRead::Retained => "retained_until > now()",
    };
    sqlx::query_as(&format!("SELECT {APPEARANCE_COLUMNS} FROM private_appearance WHERE did = $1 AND {kept}"))
        .bind(did)
        .fetch_optional(pool)
        .await
}

/// `putAppearance`'s write (§5.5), in one transaction: the DID's shared
/// lock (a removal marker holds it exclusively before deleting `members`),
/// the membership read again, then one statement by `swap`: absent,
/// unconditional; `""`, only with no live row (a retained row, expired or
/// not, is replaced); any other value, update only that `rev` on a row not
/// expired. `value` is the compact JSON text, `None` with `device`. Every
/// write moves `rev` strictly up and leaves the row live (amendment 1
/// §6.3).
///
/// # Errors
///
/// Database errors.
pub(super) async fn appearance_put(
    pool: &PgPool,
    did: &str,
    store: &str,
    value: Option<&str>,
    swap: Option<&str>,
) -> Result<AppearancePut, sqlx::Error> {
    let mut tx = pool.begin().await?;
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::hooks::pause_in(crate::test_support::hooks::APPEARANCE_BEFORE_LOCK, pool, did).await;
    crate::db::locks::lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::hooks::pause_in(crate::test_support::hooks::APPEARANCE_AFTER_LOCK, pool, did).await;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
    if !member {
        return Ok(AppearancePut::NotMember);
    }
    let upsert = format!(
        "INSERT INTO private_appearance (did, store, appearance, rev) VALUES ($1, $2, $3::text::json, {CLOCK_REV}) \
         ON CONFLICT (did) DO UPDATE SET store = EXCLUDED.store, appearance = EXCLUDED.appearance, \
           rev = GREATEST(private_appearance.rev + 1, EXCLUDED.rev), updated_at = now(), {APPEARANCE_LIVE}"
    );
    let sql = match swap {
        None => format!("{upsert} RETURNING {APPEARANCE_COLUMNS}"),
        Some("") => format!("{upsert} WHERE private_appearance.retained_until IS NOT NULL RETURNING {APPEARANCE_COLUMNS}"),
        Some(_) => format!(
            "UPDATE private_appearance SET store = $2, appearance = $3::text::json, \
               rev = GREATEST(rev + 1, {CLOCK_REV}), updated_at = now(), {APPEARANCE_LIVE} \
             WHERE did = $1 AND rev::text = $4 AND (retained_until IS NULL OR retained_until > now()) \
             RETURNING {APPEARANCE_COLUMNS}"
        ),
    };
    let mut q = sqlx::query_as::<_, AppearanceRow>(&sql).bind(did).bind(store).bind(value);
    if let Some(rev) = swap.filter(|s| !s.is_empty()) {
        q = q.bind(rev);
    }
    let row = q.fetch_optional(&mut *tx).await?;
    let Some(row) = row else {
        return Ok(AppearancePut::Mismatch);
    };
    tx.commit().await?;
    Ok(AppearancePut::Stored(row))
}

/// `releaseAppearance`'s delete (amendment 1 §6.4), in one transaction: the
/// DID's shared lock, the membership read again (a member is refused), then
/// the caller's unexpired retained row deleted if its `rev` is `rev`. Nothing
/// deleted: an unexpired retained row left means another `rev`; anything
/// else (no row, an expired one, a live one) is done.
///
/// # Errors
///
/// Database errors.
pub(super) async fn appearance_release(pool: &PgPool, did: &str, rev: &str) -> Result<AppearanceRelease, sqlx::Error> {
    let mut tx = pool.begin().await?;
    crate::db::locks::lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
    if member {
        return Ok(AppearanceRelease::Member);
    }
    let gone = sqlx::query("DELETE FROM private_appearance WHERE did = $1 AND rev::text = $2 AND retained_until > now()")
        .bind(did)
        .bind(rev)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    let outcome = if gone > 0 {
        metrics::counter!(super::appearance::METRIC_RETENTION, "event" => "released").increment(gone);
        AppearanceRelease::Done
    } else {
        let kept: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_appearance WHERE did = $1 AND retained_until > now())")
            .bind(did)
            .fetch_one(&mut *tx)
            .await?;
        if kept { AppearanceRelease::Mismatch } else { AppearanceRelease::Done }
    };
    tx.commit().await?;
    Ok(outcome)
}

/// Rows kept after a removal, expired unswept ones included: the
/// `appearance_retained_rows` gauge (amendment 1 §10).
///
/// # Errors
///
/// Database errors.
pub(super) async fn appearance_retained_count(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM private_appearance WHERE retained_until IS NOT NULL")
        .fetch_one(pool)
        .await
}

#[cfg(test)]
mod relay_tests {
    use super::*;

    /// The gates test an account through the one fragment: every hiding
    /// status test sits in [`status_hides`], and both gate forms carry the
    /// relay suspension test with the relay list; owner checks stay on the
    /// status alone.
    #[test]
    fn the_gates_test_status_through_the_one_fragment() {
        let code = include_str!("schema.rs");
        let code = code.split("#[cfg(test)]\nmod relay_tests").next().unwrap_or(code);
        let uses: Vec<usize> = code.match_indices("{HIDING_STATUSES}").map(|(i, _)| i).collect();
        let at = code.find("fn status_hides(").expect("status_hides");
        let end = at + code[at..].find("\n}\n").expect("its end");
        assert!(uses.iter().all(|i| (at..end).contains(i)), "a hiding status test outside status_hides");
        for sql in [gate("c.uri", "c.author_did", "po.account_status"), gate_shows("c.uri", "c.author_did", "po.account_status", "c.author_did")] {
            assert!(sql.contains("relay_account_status") && sql.contains(HIDDEN_RELAYS), "{sql}");
        }
        assert!(walked("SELECT 1", "", "SELECT 1", 16).contains(HIDDEN_RELAYS));
        assert!(stage1_ok().contains("= 'active'"), "the owner's own check stays");
    }

    /// The relay list replaces every literal, quoted; with no relays the
    /// statement is unchanged.
    #[test]
    fn a_chain_writes_its_relays_into_the_statement() {
        let sql = prefilter_uris_statement(16);
        assert_eq!(Chain::from(16).apply(sql.clone()), sql);
        let applied = Chain::new(16, vec!["bsky".into(), "o'neil".into()]).apply(sql.clone());
        assert!(!applied.contains(HIDDEN_RELAYS));
        assert_eq!(applied.matches("ARRAY['bsky', 'o''neil']::text[]").count(), sql.matches(HIDDEN_RELAYS).count());
    }

    /// Every block test carries the marker, a comment, whoever the two
    /// accounts are; set aside, each is `FALSE AND` the test, and nothing
    /// else in the statement changes.
    #[test]
    fn a_chain_sets_every_block_aside() {
        let sql = author_statement(super::AuthorFilter::Replies, 16);
        let marked = sql.matches(BLOCK_MARK).count();
        assert!(marked > 0, "{sql}");
        assert_eq!(Chain::from(16).apply(sql.clone()), sql, "unchanged unless set aside");
        let applied = Chain::from(16).without_blocks(true).apply(sql.clone());
        assert!(!applied.contains(BLOCK_MARK), "{applied}");
        assert_eq!(applied.matches("(FALSE AND (").count(), marked);
        for (x, y) in [("$1", "s.author_did"), ("s.author_did", "$1"), ("a.x", "b.y")] {
            assert!(blocked(x, y).starts_with(&format!("({BLOCK_MARK}(")), "{x} {y}: every pair is marked");
        }
        assert!(Chain::from(16).without_blocks(true).sets_blocks_aside());
        assert!(!Chain::from(16).sets_blocks_aside());
    }
}
