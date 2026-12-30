//! SQL the public side reads private tables by.

use sqlx::PgPool;

/// Authors of private rows (retention inputs, §4.4: their `actors` rows are
/// kept), and the owners of retained appearance rows, so that a removed
/// account's identity events stay routed and its deletion still purges the
/// row (private-appearance amendment 1 §4.5).
///
/// # Errors
///
/// Database errors.
pub async fn row_authors(pool: &PgPool) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT author_did FROM private_posts UNION SELECT owner_did FROM private_audiences \
         UNION SELECT did FROM private_appearance WHERE retained_until IS NOT NULL",
    )
    .fetch_all(pool)
    .await
}

/// The list follow exemption: a block list or a mute list never applies to
/// an account its subscriber follows. `subscriber` follows `subject` (SQL
/// expressions of DID text) by a stored public follow ([`follow_edge`]) or
/// by an Umbrae follow in the subscriber's own only-me space. Only the
/// subscriber's follow counts; a block of one account is never lifted.
/// Read with the block, so an unfollow applies the list again at once. The
/// aliases are this builder's own. The public reads apply the same rule
/// (`hydration`, Thread Lens, search, notifications, Refract).
#[must_use]
pub fn subscriber_follows(subscriber: &str, subject: &str) -> String {
    format!(
        "({public} OR EXISTS (SELECT 1 FROM private_space_records xuf JOIN private_spaces xus ON xus.id = xuf.space_id \
           WHERE xuf.reply_parent = {subject} AND xuf.checked = 'follow' AND xuf.collection = '{coll}' AND xuf.repo = {subscriber} \
             AND xus.authority = {subscriber} AND xus.kind = 'only_me' AND NOT xus.deleted AND NOT xus.pending))",
        public = follow_edge(subscriber, subject),
        coll = umbrae_lexicons::FOLLOW,
    )
}

/// A stored follow by `author` of `subject` (SQL expressions of DID text).
/// `follows` holds account ids, so each side's id is looked up on its own
/// and the pair probed by key. Joined to `dids` instead, a check inside an
/// `OR` can be planned as a hashed subplan over every follow. The aliases
/// are this builder's own, so callers' expressions never name them.
#[must_use]
pub fn follow_edge(author: &str, subject: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM follows fo \
           WHERE fo.author = (SELECT foa.id FROM dids foa WHERE foa.did = {author}) \
             AND fo.subject = (SELECT fos.id FROM dids fos WHERE fos.did = {subject}))"
    )
}

/// SQL over every member-held hidden follow edge, `(author, subject,
/// created_at, rkey)`, from held only-me spaces, a deleted account's left
/// out: what the scope rebuild counts beside public follows. `None` while
/// the hidden-post side is not running.
#[must_use]
pub fn hidden_follow_edges_sql() -> Option<&'static str> {
    super::routes::notify_mounted().then_some(
        "SELECT s.authority AS author, r.reply_parent AS subject, r.created_at AS created_at, r.rkey AS rkey \
         FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE s.kind = 'only_me' AND NOT s.deleted AND NOT s.pending AND r.repo = s.authority AND r.checked = 'follow' \
           AND left(r.reply_parent, 4) = 'did:' AND NOT EXISTS (SELECT 1 FROM private_space_gone g WHERE g.did = r.reply_parent)",
    )
}
