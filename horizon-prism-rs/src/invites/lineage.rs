//! Who invited whom. One `member_invites` row per redemption: it belongs to
//! the membership it created (`member_added_at`) and is ended when that
//! membership ends. A row's stretch is `[redeemed_at, ended_at]`, both ends
//! inclusive (open while `ended_at` is NULL); an inviter answers only for
//! sanctions inside the stretch of a row naming them.
//!
//! Two walks, each cycle-safe and stopped at a depth of [`MAX_DEPTH`]:
//! - the **current tree** follows current-inviter edges only (the row of
//!   the membership the account holds now), so it breaks at a removed
//!   account;
//! - the **history tree** follows every row, so removed and deleted
//!   invitees still show.

use chrono::{DateTime, Utc};
use sqlx::PgConnection;

/// How deep a walk goes.
pub const MAX_DEPTH: i32 = 64;

/// An account in a walk, and its depth below the root (the root is 0).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub did: String,
    pub depth: i32,
}

/// The current tree below `root`, `root` first, and whether the walk was
/// cut at [`MAX_DEPTH`].
///
/// # Errors
///
/// Database errors.
pub async fn current_tree(conn: &mut PgConnection, root: &str) -> Result<(Vec<Node>, bool), sqlx::Error> {
    walk(conn, root, true).await
}

/// The history tree below `root`, as [`current_tree`].
///
/// # Errors
///
/// Database errors.
pub async fn history_tree(conn: &mut PgConnection, root: &str) -> Result<(Vec<Node>, bool), sqlx::Error> {
    walk(conn, root, false).await
}

async fn walk(conn: &mut PgConnection, root: &str, current: bool) -> Result<(Vec<Node>, bool), sqlx::Error> {
    let edge = if current { "JOIN members m ON m.did = i.did AND m.added_at = i.member_added_at" } else { "" };
    let rows: Vec<(String, i32)> = sqlx::query_as(&format!(
        "WITH RECURSIVE tree(did, depth) AS ( \
             SELECT $1::text, 0 \
             UNION ALL \
             SELECT i.did, t.depth + 1 FROM tree t JOIN member_invites i ON i.invited_by = t.did {edge} WHERE t.depth <= $2 \
         ) CYCLE did SET is_cycle USING path \
         SELECT did, min(depth) FROM tree WHERE NOT is_cycle GROUP BY did ORDER BY min(depth), did"
    ))
    .bind(root)
    .bind(MAX_DEPTH)
    .fetch_all(conn)
    .await?;
    let cut = rows.iter().any(|(_, d)| *d > MAX_DEPTH);
    Ok((rows.into_iter().filter(|(_, d)| *d <= MAX_DEPTH).map(|(did, depth)| Node { did, depth }).collect(), cut))
}

/// One lineage row as the admin pages show it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Row {
    pub code: String,
    pub did: String,
    pub invited_by: String,
    pub redeemed_at: DateTime<Utc>,
    pub member_added_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
    pub handle_at_redeem: Option<String>,
    pub account_deleted_at: Option<DateTime<Utc>>,
    pub inviter_deleted_at: Option<DateTime<Utc>>,
}

/// The columns of a [`Row`].
pub const ROW_COLUMNS: &str = "code, did, invited_by, redeemed_at, member_added_at, ended_at, handle_at_redeem, account_deleted_at, inviter_deleted_at";

/// The rows naming `inviter`: their direct invitees in the history tree,
/// oldest first.
///
/// # Errors
///
/// Database errors.
pub async fn invitees(conn: &mut PgConnection, inviter: &str) -> Result<Vec<Row>, sqlx::Error> {
    sqlx::query_as(&format!("SELECT {ROW_COLUMNS} FROM member_invites WHERE invited_by = $1 ORDER BY redeemed_at, code"))
        .bind(inviter)
        .fetch_all(conn)
        .await
}

/// The row of the membership `did` holds now, if a code made it.
///
/// # Errors
///
/// Database errors.
pub async fn current_row(conn: &mut PgConnection, did: &str) -> Result<Option<Row>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT {} FROM member_invites i JOIN members m ON m.did = i.did AND m.added_at = i.member_added_at WHERE i.did = $1",
        ROW_COLUMNS.split(", ").map(|c| format!("i.{c}")).collect::<Vec<_>>().join(", ")
    ))
    .bind(did)
    .fetch_optional(conn)
    .await
}

/// The inviter an event of `did` at `at` counts against: the inviter of
/// the row whose stretch holds `at`.
///
/// # Errors
///
/// Database errors.
pub async fn attributed(conn: &mut PgConnection, did: &str, at: DateTime<Utc>) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT invited_by FROM member_invites WHERE did = $1 AND redeemed_at <= $2 AND (ended_at IS NULL OR ended_at >= $2) \
         ORDER BY redeemed_at DESC LIMIT 1",
    )
    .bind(did)
    .bind(at)
    .fetch_optional(conn)
    .await
}

/// The rows of `inviter` with at least one sanction inside their stretch.
const SANCTIONED_ROW: &str = "EXISTS (SELECT 1 FROM member_invite_events e WHERE e.did = i.did AND e.at >= i.redeemed_at \
     AND (i.ended_at IS NULL OR e.at <= i.ended_at))";

/// The direct count: distinct direct invitees with at least one sanction
/// that counts against `inviter`. Ever: a lifted sanction stays counted.
///
/// # Errors
///
/// Database errors.
pub async fn direct_count(conn: &mut PgConnection, inviter: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(&format!("SELECT count(DISTINCT i.did) FROM member_invites i WHERE i.invited_by = $1 AND {SANCTIONED_ROW}"))
        .bind(inviter)
        .fetch_one(conn)
        .await
}

/// The branch count: the distinct accounts below `root` in the history
/// tree with a sanction that counts against their own inviter, that inviter
/// being `root` or anyone below them.
///
/// # Errors
///
/// Database errors.
pub async fn branch_count(conn: &mut PgConnection, root: &str) -> Result<i64, sqlx::Error> {
    let (tree, _) = history_tree(&mut *conn, root).await?;
    let inviters: Vec<String> = tree.into_iter().map(|n| n.did).collect();
    sqlx::query_scalar(&format!("SELECT count(DISTINCT i.did) FROM member_invites i WHERE i.invited_by = ANY($1) AND i.did <> $2 AND {SANCTIONED_ROW}"))
        .bind(&inviters)
        .bind(root)
        .fetch_one(conn)
        .await
}

/// The number of distinct accounts `inviter` ever brought in.
///
/// # Errors
///
/// Database errors.
pub async fn invitee_count(conn: &mut PgConnection, inviter: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(DISTINCT did) FROM member_invites WHERE invited_by = $1").bind(inviter).fetch_one(conn).await
}
