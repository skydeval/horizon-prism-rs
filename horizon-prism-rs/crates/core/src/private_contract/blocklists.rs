//! The held Umbrae block pairs, for reads outside the private tier.

use sqlx::PgPool;

/// SQL: the held pair `ub` (an alias of `private_umbrae_blocks`) is in
/// effect. A block space's pair always is: a block of one account is never
/// lifted. A list's pair, by the owner's own list or one it subscribes to,
/// only while the owner doesn't follow the listed account: the list follow
/// exemption (`sql::subscriber_follows`), read with the pair, so an
/// unfollow applies the list again at once. Both ways: a pair is lifted by
/// its owner's follow whichever side the viewer is.
#[must_use]
pub fn in_effect(ub: &str) -> String {
    format!("({ub}.hidden OR NOT {})", super::sql::subscriber_follows(&format!("{ub}.owner"), &format!("{ub}.blocked")))
}

/// The listed pairs `(owner, blocked, hidden)` between `viewer` and any of
/// `others`, either way: one statement. `hidden`: from the owner's block
/// space (Umbrae v0.10.6), a notice only to the two accounts.
///
/// # Errors
///
/// Database errors.
pub async fn involving(pool: &PgPool, viewer: &str, others: &[String]) -> Result<Vec<(String, String, bool)>, sqlx::Error> {
    if others.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(&format!(
        "SELECT ub.owner, ub.blocked, ub.hidden FROM private_umbrae_blocks ub WHERE ((ub.owner = $1 AND ub.blocked = ANY($2)) OR (ub.blocked = $1 AND ub.owner = ANY($2))) AND {}",
        in_effect("ub")
    ))
    .bind(viewer)
    .bind(others)
    .fetch_all(pool)
    .await
}

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing {
    use sqlx::PgPool;

    /// Tests outside the tier: `owner` blocks `blocked` by a held pair, a
    /// block space's when `space`, else a hidden block list's.
    pub(crate) async fn test_hide(pool: &PgPool, owner: &str, blocked: &str, space: bool) {
        let uri = format!("at:space/{owner}/tools.umbrae.space/{}", if space { "blocks" } else { "self" });
        let id: i64 = sqlx::query_scalar("INSERT INTO private_spaces (uri, authority, kind) VALUES ($1, $2, $3) ON CONFLICT (uri) DO UPDATE SET kind = EXCLUDED.kind RETURNING id")
            .bind(&uri)
            .bind(owner)
            .bind(if space { "blocks" } else { "only_me" })
            .fetch_one(pool)
            .await
            .expect("space");
        sqlx::query("INSERT INTO private_umbrae_blocks (space_id, owner, blocked, hidden) VALUES ($1, $2, $3, $4)").bind(id).bind(owner).bind(blocked).bind(space).execute(pool).await.expect("hidden block");
    }

    /// Tests outside the tier: the held pairs can't be read any more.
    pub(crate) async fn test_break_hidden(pool: &PgPool) {
        sqlx::query("ALTER TABLE private_umbrae_blocks RENAME TO private_umbrae_blocks_gone").execute(pool).await.expect("rename");
    }
}
