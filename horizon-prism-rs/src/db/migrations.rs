//! Embedded migrations and the startup gate (design-v2 §4.3).
//!
//! The gate compares the embedded migrations with `_sqlx_migrations` without
//! writing anything. Pending migrations are applied only when
//! `APP_ALLOW_STARTUP_MIGRATE=1`; otherwise, and on any checksum mismatch,
//! startup stops with exit code 78.
//!
//! **Renumbered migrations.** Released databases number 0062–0069 as 0.2.2
//! does. Pre-release builds of 0.3.0 applied the same fourteen files in
//! another order: the six now at 0070–0075 as 0062–0067, and 0.2.2's eight
//! as 0068–0075. Before anything else the gate reads `_sqlx_migrations`'
//! rows 0062–0075 ([`layout`]): when every one carries the checksum of the
//! file it names now, nothing changes; when every one carries the checksum
//! of the file [`RENUMBERED`] moves it to, the rows are renumbered in one
//! transaction (under `APP_ALLOW_STARTUP_MIGRATE=1`, like any migration),
//! matched by checksum alone; anything else stops the start.
//!
//! **Rechecked migrations.** The migrations in [`RECHECKED`] had their
//! comments reworded after builds applied them; their statements did not
//! change. After any renumbering, an applied row whose checksum is exactly
//! the listed checksum of the file as it was first applied is given the
//! current file's checksum, once, in one transaction (again only under
//! `APP_ALLOW_STARTUP_MIGRATE=1`). A checksum that is neither still stops
//! the start.

use sqlx::PgPool;
use sqlx::migrate::Migrator;

/// Every migration under `migrations/`, embedded at compile time.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Exit code for every migration-gate refusal (§4.3; `EX_CONFIG`).
pub const MIGRATION_GATE_EXIT_CODE: i32 = 78;

/// An embedded (up) migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownMigration {
    pub version: i64,
    pub description: String,
    pub checksum: Vec<u8>,
}

impl KnownMigration {
    /// `0001_initial` style name for logs.
    #[must_use]
    pub fn name(&self) -> String {
        format!("{:04}_{}", self.version, self.description.replace(' ', "_"))
    }
}

/// A row of `_sqlx_migrations`.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct AppliedMigration {
    pub version: i64,
    pub checksum: Vec<u8>,
    pub success: bool,
}

/// The comparison of embedded against applied migrations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatePlan {
    /// Embedded but not applied, in version order.
    pub pending: Vec<KnownMigration>,
    /// Applied with a checksum different from the embedded file.
    pub mismatched: Vec<i64>,
    /// Recorded as failed (`success = false`): a partially applied migration.
    pub dirty: Vec<i64>,
    /// Applied but not embedded: the database is newer than this binary.
    pub unknown: Vec<i64>,
}

impl GatePlan {
    /// True when some applied migration contradicts the embedded set.
    #[must_use]
    pub fn is_inconsistent(&self) -> bool {
        !(self.mismatched.is_empty() && self.dirty.is_empty() && self.unknown.is_empty())
    }
}

/// Outcome of a passed gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateOutcome {
    UpToDate,
    /// Pending migrations were applied (flag set).
    Applied(Vec<String>),
}

/// A gate refusal or failure.
#[derive(Debug, thiserror::Error)]
pub enum GateError {
    #[error("migrations pending and APP_ALLOW_STARTUP_MIGRATE is not 1: {}", .0.join(", "))]
    Pending(Vec<String>),
    #[error(
        "applied migrations disagree with this binary (checksum mismatch {mismatched:?}, dirty {dirty:?}, unknown {unknown:?})"
    )]
    Inconsistent {
        mismatched: Vec<i64>,
        dirty: Vec<i64>,
        unknown: Vec<i64>,
    },
    #[error("applied migrations 0062-0075 match neither numbering: {0}")]
    Layout(String),
    #[error("applied migrations 0062-0075 are numbered as a pre-release build numbered them, and APP_ALLOW_STARTUP_MIGRATE is not 1")]
    Renumber,
    #[error("applied migrations {0:?} carry the checksum of their earlier comments, and APP_ALLOW_STARTUP_MIGRATE is not 1")]
    Recheck(Vec<i64>),
    #[error("applying migrations failed: {0}")]
    Apply(#[from] sqlx::migrate::MigrateError),
    #[error("reading migration state failed: {0}")]
    Database(#[from] sqlx::Error),
}

impl GateError {
    /// Process exit code. Refusals exit 78; a database that cannot be read is
    /// transient and exits 1 so the container restarts.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Database(_) => 1,
            Self::Pending(_) | Self::Inconsistent { .. } | Self::Layout(_) | Self::Renumber | Self::Recheck(_) | Self::Apply(_) => {
                MIGRATION_GATE_EXIT_CODE
            }
        }
    }
}

/// The embedded up migrations, in version order.
#[must_use]
pub fn known_migrations(migrator: &Migrator) -> Vec<KnownMigration> {
    let mut known: Vec<KnownMigration> = migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| KnownMigration {
            version: m.version,
            description: m.description.to_string(),
            checksum: m.checksum.to_vec(),
        })
        .collect();
    known.sort_by_key(|m| m.version);
    known
}

/// Compare embedded and applied migrations. Pure; see [`GatePlan`].
#[must_use]
pub fn plan(known: &[KnownMigration], applied: &[AppliedMigration]) -> GatePlan {
    let mut out = GatePlan::default();
    for k in known {
        match applied.iter().find(|a| a.version == k.version) {
            None => out.pending.push(k.clone()),
            Some(a) if !a.success => out.dirty.push(a.version),
            Some(a) if a.checksum != k.checksum => out.mismatched.push(a.version),
            Some(_) => {}
        }
    }
    for a in applied {
        if !known.iter().any(|k| k.version == a.version) {
            if a.success {
                out.unknown.push(a.version);
            } else {
                out.dirty.push(a.version);
            }
        }
    }
    out.dirty.sort_unstable();
    out
}

/// Read `_sqlx_migrations` without creating it. An absent table means nothing
/// has been applied.
///
/// # Errors
///
/// Any database error.
pub async fn applied_migrations(pool: &PgPool) -> Result<Vec<AppliedMigration>, sqlx::Error> {
    let table: Option<String> =
        sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations')::text")
            .fetch_one(pool)
            .await?;
    if table.is_none() {
        return Ok(Vec::new());
    }
    sqlx::query_as::<_, AppliedMigration>(
        "SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version",
    )
    .fetch_all(pool)
    .await
}

/// Pre-release numbering → current numbering of the fourteen migrations
/// 0062–0075 (see the module docs).
pub const RENUMBERED: [(i64, i64); 14] = [
    (62, 70),
    (63, 71),
    (64, 72),
    (65, 73),
    (66, 74),
    (67, 75),
    (68, 62),
    (69, 63),
    (70, 64),
    (71, 65),
    (72, 66),
    (73, 67),
    (74, 68),
    (75, 69),
];

/// How a database numbers 0062–0075.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Layout {
    /// As the embedded files do (or none of them applied).
    Current,
    /// As a pre-release build did: these `(old, new)` moves fix it.
    Renumber(Vec<(i64, i64)>),
}

fn renumbered(old: i64) -> Option<i64> {
    RENUMBERED.iter().find(|(o, _)| *o == old).map(|(_, n)| *n)
}

/// Migrations whose comments were reworded after builds applied them:
/// (version, SHA-384 of the file as first applied, in hex). Each row's
/// statements are unchanged; see the module docs.
pub const RECHECKED: [(i64, &str); 22] = [
    (75, "cd813658bd65439a1be3ddff183c089e712d6734902afd97551f1a26da40a4d24148419c2c7402259fbc179368798a67"),
    (77, "252c6eb18c0b9adad6b5a29758b38b82e92c7d27d8e4b56c7fa85f1bc1b4057f01a001da2adff67f4b2cc404157f4c89"),
    (78, "ada8c81afa598977b98147e421e4f186336b4df0d78995fc770f0834e4ec4c9b3aa244903c9d38a66d59f1cf60962604"),
    (79, "98db967ab247033273612efcaed98e96bd7f8d9b29f454cbe7f91ced27b422329e9a907ba534a333f8c7772aebf58b0e"),
    (80, "46d77f9365ec6146e30edf8ef49bd644dd3935ad13f4ae5d064f6b1ebf98c2604366bca1de824dd69c68a674e2621c53"),
    (81, "9c13c9d611481708a0ef69c390beb7679fda3cf86daa92cc849f9cec49ba8d6d77f79ecfb64abe4e566160efa82ea3b0"),
    (82, "ea0f20e422aaf70fd09c1a86e42f587980274a79546e6127245419aae005e786502953d4281c7b9fc21b8a098416ee46"),
    (83, "d074b5d57508a23847a29f1c79b29f0f0e60a9761500acc454eeb49edb5de8864d735271257bf4fec0d6745615cd98c0"),
    (84, "aa190619b555aa7cab71c02886bdf238f29c7b6c5245f4465220f96ec2a4f5dcddc56b61c853fdf0027e4a4fa585b2a6"),
    (85, "eb6d788d563674cb82bb9a9f94f15710d5ed57496bf4981e70d50a07e5fe4d341c29842d796e86cab9016addad7d0dfd"),
    (90, "e13493c6e7c3048b537979dafb25a8f7ad8a282984861b42a19ccd6e4d085430db6d53b8ae25415ddd3b6631f20432a1"),
    (91, "c5f961febbadb71e850f5e18c7685bc22a72bcd37f7344e931b3ec0e245a0b963cf82f4bc5eedf2712d9b9970ebf0003"),
    (92, "6874d15cd5ef66a9172f59e7460bd3a69e4e3bb0ec0bc6a94238edfbd9029337714dc370937b5cda25136d09c4ebf4d0"),
    (93, "f9cca8ee92bb2895208b5438df31a9e4844b35b9c32181bdefd9fc9aaffcec0d252c0de5fa70a4cb641567a630837677"),
    (94, "ab3ec9aa7b42cd2d30ec4306f19bb0e8b26b897f6b371f0023511d57a7e529e9eea4fe6821aa98e2e08f4f10389c0984"),
    (95, "58ad6d9a3ae00c231db0de3dbbcc0e1eaf6c2e4b820db04a311bfc8b294a80c0a74c4330a5c3bc1556cadbd6479b2299"),
    (96, "4fbfd4aeafdf80e654cebd5ed5e9e010247c54797c24c279fd0a9ff981b735a564c12fe3ae3e792c09ef3b2de1706114"),
    (97, "b1fcc4ea3a8318ec361bc9ff977fe3b84697efe10ff8e4e4cd4a0855fb00412af2fc1996c37eae79fd34c080cc25567d"),
    (99, "0ec7494e1ba48ace776b0db6ef415f1e14e0ce82673708ea87e769d4754d5c96c945e28a4103cc424697d32a99825099"),
    (105, "460965452faff2b7fc6dd324ac32911e83e2b1eed22ce6c03d649ef76a1bf2a3b4777fe1847b59c6e66509fbfd866894"),
    (126, "2afdb663b69e02252e9f9bd1cee781c64c7a2aed2cb37d47e37b022a945d243b7cda64d4d73be408bcc45145abe9c69a"),
    (127, "db89574299d445ab21c890b6bd0c73e9e544c4768bbfa19211877cd65246b4591a8ee139d15c2beac17e04112a6d8047"),
];

/// The checksum migration `version` carried before its comments were
/// reworded, if it is one of [`RECHECKED`].
fn earlier_checksum(version: i64) -> Option<Vec<u8>> {
    RECHECKED.iter().find(|(v, _)| *v == version).and_then(|(_, h)| hex::decode(h).ok())
}

/// True when `checksum` is migration `version`'s: the embedded file's, or
/// the one it carried before its comments were reworded.
fn fits(known: &[KnownMigration], version: i64, checksum: &[u8]) -> bool {
    known.iter().any(|k| k.version == version && k.checksum == checksum)
        || earlier_checksum(version).is_some_and(|old| old == checksum)
}

/// Applied rows (in the current numbering) that carry the earlier checksum
/// of a [`RECHECKED`] migration, in version order. Pure.
#[must_use]
pub fn rechecks(known: &[KnownMigration], applied: &[AppliedMigration]) -> Vec<i64> {
    let mut out: Vec<i64> = applied
        .iter()
        .filter(|a| a.success && known.iter().any(|k| k.version == a.version && k.checksum != a.checksum))
        .filter(|a| earlier_checksum(a.version).is_some_and(|old| old == a.checksum))
        .map(|a| a.version)
        .collect();
    out.sort_unstable();
    out
}

/// Give each row [`rechecks`] names the embedded file's checksum, in one
/// transaction that reads the rows again under a lock and updates a row
/// only while it still carries the earlier checksum. Returns the versions
/// updated (none when another start already did it).
///
/// # Errors
///
/// A database error.
pub async fn recheck(pool: &PgPool) -> Result<Vec<i64>, GateError> {
    let known = known_migrations(&MIGRATOR);
    let mut tx = pool.begin().await?;
    sqlx::query("LOCK TABLE _sqlx_migrations IN EXCLUSIVE MODE").execute(&mut *tx).await?;
    let applied: Vec<AppliedMigration> =
        sqlx::query_as("SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version").fetch_all(&mut *tx).await?;
    let versions = rechecks(&known, &applied);
    for v in &versions {
        let (Some(current), Some(old)) = (known.iter().find(|k| k.version == *v), earlier_checksum(*v)) else {
            continue;
        };
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $2 WHERE version = $1 AND checksum = $3")
            .bind(v)
            .bind(&current.checksum)
            .bind(old)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(versions)
}

/// Which numbering `applied`'s rows 0062–0075 follow, by checksum alone.
///
/// # Errors
///
/// In words, when the rows follow neither: a row whose checksum is neither
/// its current file's nor its renumbered file's, or rows of both kinds.
pub fn layout(known: &[KnownMigration], applied: &[AppliedMigration]) -> Result<Layout, String> {
    let rows: Vec<&AppliedMigration> = applied.iter().filter(|a| renumbered(a.version).is_some()).collect();
    let current = rows.iter().all(|a| fits(known, a.version, &a.checksum));
    if current {
        return Ok(Layout::Current);
    }
    let old = rows.iter().all(|a| renumbered(a.version).is_some_and(|n| fits(known, n, &a.checksum)));
    if old {
        let mut moves: Vec<(i64, i64)> = rows.iter().filter_map(|a| renumbered(a.version).map(|n| (a.version, n))).collect();
        moves.sort_unstable();
        return Ok(Layout::Renumber(moves));
    }
    let odd: Vec<i64> = rows
        .iter()
        .filter(|a| !fits(known, a.version, &a.checksum))
        .map(|a| a.version)
        .collect();
    Err(format!("rows {odd:?} do not carry the checksum of the file now numbered so, and the rows are not all numbered as before"))
}

/// Renumber a pre-release database's rows 0062–0075, in one transaction
/// that reads them again under a lock and matches each by checksum.
/// Returns the moves made (none when another start already made them).
///
/// # Errors
///
/// A database error, or [`GateError::Layout`] when the rows read under the
/// lock follow neither numbering.
pub async fn renumber(pool: &PgPool) -> Result<Vec<(i64, i64)>, GateError> {
    let known = known_migrations(&MIGRATOR);
    let mut tx = pool.begin().await?;
    sqlx::query("LOCK TABLE _sqlx_migrations IN EXCLUSIVE MODE").execute(&mut *tx).await?;
    let applied: Vec<AppliedMigration> =
        sqlx::query_as("SELECT version, checksum, success FROM _sqlx_migrations ORDER BY version").fetch_all(&mut *tx).await?;
    let moves = match layout(&known, &applied).map_err(GateError::Layout)? {
        Layout::Current => return Ok(Vec::new()),
        Layout::Renumber(moves) => moves,
    };
    for (old, _) in &moves {
        sqlx::query("UPDATE _sqlx_migrations SET version = -version WHERE version = $1").bind(old).execute(&mut *tx).await?;
    }
    for (old, new) in &moves {
        let description = known.iter().find(|k| k.version == *new).map(|k| k.description.clone()).unwrap_or_default();
        sqlx::query("UPDATE _sqlx_migrations SET version = $2, description = $3 WHERE version = $1")
            .bind(-old)
            .bind(new)
            .bind(description)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(moves)
}

/// The current gate plan (used by `migrate status`, read-only).
///
/// # Errors
///
/// Any database error.
pub async fn status(pool: &PgPool) -> Result<GatePlan, sqlx::Error> {
    let known = known_migrations(&MIGRATOR);
    let mut applied = applied_migrations(pool).await?;
    // A pre-release numbering is shown as it will be after the start's
    // renumbering.
    if let Ok(Layout::Renumber(moves)) = layout(&known, &applied) {
        for a in &mut applied {
            if let Some((_, new)) = moves.iter().find(|(old, _)| *old == a.version) {
                a.version = *new;
            }
        }
        applied.sort_by_key(|a| a.version);
    }
    // And rows with an earlier checksum as they will be after the recheck.
    let rechecked = rechecks(&known, &applied);
    for a in &mut applied {
        if rechecked.contains(&a.version)
            && let Some(k) = known.iter().find(|k| k.version == a.version)
        {
            a.checksum.clone_from(&k.checksum);
        }
    }
    Ok(plan(&known, &applied))
}

/// The §4.3 startup gate.
///
/// Renumbers a pre-release numbering, then rechecks earlier checksums (see
/// the module docs), each only when `allow_apply` is true and refused
/// (`migrations_renumber_pending`, `migrations_recheck_pending`) otherwise.
/// Logs `migrations_pending` (and refuses) when migrations are pending and
/// `allow_apply` is false; logs `migrations_applied` after applying them when
/// it is true. Any checksum mismatch, dirty or unknown applied migration is
/// always refused.
///
/// # Errors
///
/// [`GateError`]; the caller exits with [`GateError::exit_code`].
pub async fn enforce_gate(pool: &PgPool, allow_apply: bool) -> Result<GateOutcome, GateError> {
    match layout(&known_migrations(&MIGRATOR), &applied_migrations(pool).await?) {
        Ok(Layout::Current) => {}
        Ok(Layout::Renumber(moves)) => {
            if !allow_apply {
                tracing::error!(
                    event = "migrations_renumber_pending",
                    moves = ?moves,
                    "applied migrations 0062-0075 are numbered as a pre-release build numbered them; start once with APP_ALLOW_STARTUP_MIGRATE=1 to renumber them",
                );
                return Err(GateError::Renumber);
            }
            let made = renumber(pool).await?;
            if !made.is_empty() {
                tracing::info!(event = "migrations_renumbered", moves = ?made, "applied migrations 0062-0075 renumbered to the released numbering");
            }
        }
        Err(why) => {
            tracing::error!(event = "migrations_layout_unknown", reason = %why, "applied migrations 0062-0075 match neither numbering; refusing to start");
            return Err(GateError::Layout(why));
        }
    }
    // After the renumbering, so rows are read in the current numbering.
    let earlier = rechecks(&known_migrations(&MIGRATOR), &applied_migrations(pool).await?);
    if !earlier.is_empty() {
        if !allow_apply {
            tracing::error!(
                event = "migrations_recheck_pending",
                versions = ?earlier,
                "applied migrations carry the checksum of their earlier comments; start once with APP_ALLOW_STARTUP_MIGRATE=1 to update them",
            );
            return Err(GateError::Recheck(earlier));
        }
        let made = recheck(pool).await?;
        if !made.is_empty() {
            tracing::info!(event = "migrations_rechecked", versions = ?made, "applied migrations given the checksum of their reworded comments");
        }
    }
    let plan = status(pool).await?;
    if plan.is_inconsistent() {
        tracing::error!(
            event = "migrations_inconsistent",
            mismatched = ?plan.mismatched,
            dirty = ?plan.dirty,
            unknown = ?plan.unknown,
            "applied migrations disagree with the embedded set; refusing to start",
        );
        return Err(GateError::Inconsistent {
            mismatched: plan.mismatched,
            dirty: plan.dirty,
            unknown: plan.unknown,
        });
    }
    if plan.pending.is_empty() {
        return Ok(GateOutcome::UpToDate);
    }
    let names: Vec<String> = plan.pending.iter().map(KnownMigration::name).collect();
    if !allow_apply {
        tracing::error!(
            event = "migrations_pending",
            pending = ?names,
            count = names.len(),
            "migrations are pending and APP_ALLOW_STARTUP_MIGRATE is not 1; refusing to start",
        );
        return Err(GateError::Pending(names));
    }
    MIGRATOR.run(pool).await?;
    tracing::info!(
        event = "migrations_applied",
        applied = ?names,
        count = names.len(),
        "pending migrations applied",
    );
    Ok(GateOutcome::Applied(names))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known(version: i64, checksum: u8) -> KnownMigration {
        KnownMigration {
            version,
            description: format!("m {version}"),
            checksum: vec![checksum; 4],
        }
    }

    fn applied(version: i64, checksum: u8, success: bool) -> AppliedMigration {
        AppliedMigration {
            version,
            checksum: vec![checksum; 4],
            success,
        }
    }

    /// The tag triggers: `tag_activity_hourly` follows
    /// posts (their search rows), replies, likes and reposts.
    #[tokio::test]
    async fn tag_activity_follows_posts_and_engagement() {
        let Some(db) = crate::test_support::fresh_db("tag_activity_triggers").await else {
            return;
        };
        let p = &db.pool;
        let exec = |sql: String| async move { sqlx::query(&sql).execute(p).await.unwrap_or_else(|e| panic!("{sql}: {e}")) };
        let post = |rkey: &'static str, tags: &'static [&'static str], minutes: i64, parent: Option<&'static str>| async move {
            let mut record = serde_json::json!({"$type": "app.bsky.feed.post", "text": "", "tags": tags, "createdAt": "2026-01-01T00:00:00Z"});
            if let Some(rkey) = parent {
                let uri = format!("at://did:plc:a/app.bsky.feed.post/{rkey}");
                record["reply"] = serde_json::json!({"parent": {"uri": uri, "cid": "c"}, "root": {"uri": uri, "cid": "c"}});
            }
            let at = chrono::Utc::now() - chrono::TimeDelta::minutes(minutes);
            crate::test_support::posts::put(p, "did:plc:a", rkey, &record, Some(at)).await
        };
        let engage = |table: &str, rkey: &str, subject: &str| {
            crate::test_support::interactions::row_sql(table, "did:plc:b", rkey, &format!("at://did:plc:a/app.bsky.feed.post/{subject}"), "now()")
        };
        // (posts, likes, reposts, replies) summed over hours, per tag.
        let totals = || async {
            crate::counts::before_read(p).await;
            let rows: Vec<(String, i64, i64, i64, i64)> = sqlx::query_as(
                "SELECT tag, sum(posts)::bigint, sum(likes)::bigint, sum(reposts)::bigint, sum(replies)::bigint \
                 FROM tag_activity_hourly GROUP BY tag ORDER BY tag",
            )
            .fetch_all(p)
            .await
            .expect("totals");
            rows
        };
        let row = |tag: &str, n: (i64, i64, i64, i64)| (tag.to_string(), n.0, n.1, n.2, n.3);

        let root = post("root", &["cats", "rust"], 1, None).await;
        // A post with no tags, and one too old to aggregate.
        post("plain", &[], 1, None).await;
        post("old", &["old"], 100 * 60, None).await;
        assert_eq!(totals().await, [row("cats", (1, 0, 0, 0)), row("rust", (1, 0, 0, 0))]);

        // A reply counts for its parent's tags and for its own.
        let reply = post("reply", &["rust"], 0, Some("root")).await;
        exec(engage("likes", "l1", "root")).await;
        exec(engage("likes", "l2", "root")).await;
        exec(engage("reposts", "r1", "root")).await;
        // Engagement on an old post, or on one not stored here, adds nothing.
        exec(engage("likes", "l3", "old")).await;
        exec(engage("likes", "l4", "missing")).await;
        assert_eq!(totals().await, [row("cats", (1, 2, 1, 1)), row("rust", (2, 2, 1, 1))]);

        // Deletes take their contribution back.
        exec("DELETE FROM likes l USING ref_of('at://did:plc:b/app.bsky.feed.like/l1') r WHERE l.author = r.author AND l.rkey = r.rkey".into()).await;
        exec(format!("DELETE FROM posts WHERE {}", crate::test_support::posts::key_is("", &reply))).await;
        assert_eq!(totals().await, [row("cats", (1, 1, 1, 0)), row("rust", (1, 1, 1, 0))]);

        // Retagging a post moves its own count.
        exec(format!("UPDATE post_search SET tags = ARRAY['dogs','rust'] WHERE {}", crate::test_support::posts::key_is("", &root))).await;
        assert_eq!(
            totals().await,
            [row("cats", (0, 1, 1, 0)), row("dogs", (1, 0, 0, 0)), row("rust", (1, 1, 1, 0))]
        );
        db.drop_db().await;
    }

    #[test]
    fn empty_database_has_everything_pending() {
        let p = plan(&[known(1, 1), known(2, 2)], &[]);
        assert_eq!(p.pending.iter().map(|m| m.version).collect::<Vec<_>>(), [1, 2]);
        assert!(!p.is_inconsistent());
    }

    #[test]
    fn fully_applied_is_clean() {
        let p = plan(&[known(1, 1)], &[applied(1, 1, true)]);
        assert_eq!(p, GatePlan::default());
    }

    #[test]
    fn checksum_mismatch_is_inconsistent() {
        let p = plan(&[known(1, 1), known(2, 2)], &[applied(1, 9, true)]);
        assert_eq!(p.mismatched, [1]);
        assert_eq!(p.pending.len(), 1);
        assert!(p.is_inconsistent());
    }

    #[test]
    fn failed_migration_is_dirty() {
        let p = plan(&[known(1, 1)], &[applied(1, 1, false)]);
        assert_eq!(p.dirty, [1]);
        assert!(p.is_inconsistent());
    }

    #[test]
    fn database_newer_than_binary_is_inconsistent() {
        let p = plan(&[known(1, 1)], &[applied(1, 1, true), applied(2, 2, true)]);
        assert_eq!(p.unknown, [2]);
        assert!(p.is_inconsistent());
    }

    #[test]
    fn embedded_migrations_include_0001() {
        let all = known_migrations(&MIGRATOR);
        let first = all.first().expect("at least one migration");
        assert_eq!(first.version, 1);
        assert_eq!(first.name(), "0001_initial");
        let names: Vec<String> = all.iter().map(|m| m.name()).collect();
        assert_eq!(names[1], "0002_private_reply_cids");
    }

    /// The fourteen moves are a permutation of 0062–0075.
    #[test]
    fn the_renumbering_is_a_permutation() {
        let mut old: Vec<i64> = RENUMBERED.iter().map(|(o, _)| *o).collect();
        let mut new: Vec<i64> = RENUMBERED.iter().map(|(_, n)| *n).collect();
        old.sort_unstable();
        new.sort_unstable();
        assert_eq!(old, (62..=75).collect::<Vec<_>>());
        assert_eq!(new, old);
        let names: Vec<String> = known_migrations(&MIGRATOR).into_iter().filter(|m| (62..=75).contains(&m.version)).map(|m| m.name()).collect();
        assert_eq!(names[0], "0062_full_indexing");
        assert_eq!(names[7], "0069_count_log");
        assert_eq!(names[8], "0070_moderation_labels");
    }

    /// Layouts by checksum: current, renumbered (all or a prefix), mixed or
    /// unknown refused.
    #[test]
    fn layouts_are_told_by_checksum() {
        let known: Vec<KnownMigration> = (60..=77).map(|v| known(v, u8::try_from(v).expect("small"))).collect();
        let cur = |v: i64| applied(v, u8::try_from(v).expect("small"), true);
        let old = |v: i64| applied(v, u8::try_from(renumbered(v).expect("moved")).expect("small"), true);
        let all_current: Vec<AppliedMigration> = (60..=77).map(cur).collect();
        assert_eq!(layout(&known, &all_current), Ok(Layout::Current));
        assert_eq!(layout(&known, &[cur(60), cur(61)]), Ok(Layout::Current), "none of 0062-0075 applied");
        let mut pre: Vec<AppliedMigration> = (60..=61).map(cur).collect();
        pre.extend((62..=75).map(old));
        pre.extend((76..=77).map(cur));
        assert_eq!(layout(&known, &pre), Ok(Layout::Renumber(RENUMBERED.iter().copied().sorted())));
        // A pre-release database that stopped at its 0064.
        let partial: Vec<AppliedMigration> = (60..=61).map(cur).chain((62..=64).map(old)).collect();
        assert_eq!(layout(&known, &partial), Ok(Layout::Renumber(vec![(62, 70), (63, 71), (64, 72)])));
        // Mixed: one row of each numbering.
        assert!(layout(&known, &[cur(62), old(63)]).is_err());
        // Unknown: a checksum of neither file.
        assert!(layout(&known, &[cur(62), applied(63, 200, true)]).is_err());
    }

    trait Sorted {
        fn sorted(self) -> Vec<(i64, i64)>;
    }

    impl<I: Iterator<Item = (i64, i64)>> Sorted for I {
        fn sorted(self) -> Vec<(i64, i64)> {
            let mut v: Vec<(i64, i64)> = self.collect();
            v.sort_unstable();
            v
        }
    }

    /// Copy the embedded files below `upto` into a folder of their own.
    fn files_below(name: &str, upto: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hprs-migrations-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        for e in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations")).expect("migrations").flatten() {
            let file = e.file_name().to_string_lossy().to_string();
            if file.as_str() < upto {
                std::fs::copy(e.path(), dir.join(&file)).expect("copy");
            }
        }
        dir
    }

    /// A fresh database migrates through the gate; a 0.2.2 database
    /// (0001–0069 as released) upgrades through it. Neither has anything
    /// to renumber or recheck.
    #[tokio::test]
    async fn fresh_and_released_databases_migrate() {
        let Some(db) = crate::test_support::empty_db("migrations_fresh").await else {
            return;
        };
        let all = known_migrations(&MIGRATOR).len();
        match enforce_gate(&db.pool, true).await.expect("fresh") {
            GateOutcome::Applied(names) => assert_eq!(names.len(), all),
            GateOutcome::UpToDate => panic!("nothing applied"),
        }
        assert_eq!(enforce_gate(&db.pool, false).await.expect("again"), GateOutcome::UpToDate);
        db.drop_db().await;

        let Some(db) = crate::test_support::empty_db("migrations_from_022").await else {
            return;
        };
        let dir = files_below(&format!("022-{}", db.name()), "0070");
        sqlx::migrate::Migrator::new(dir.as_path()).await.expect("0.2.2's migrations").run(&db.pool).await.expect("migrate as 0.2.2");
        assert!(matches!(enforce_gate(&db.pool, false).await, Err(GateError::Pending(_))));
        match enforce_gate(&db.pool, true).await.expect("upgrade") {
            GateOutcome::Applied(names) => {
                assert_eq!(names.first().map(String::as_str), Some("0070_moderation_labels"));
                assert_eq!(names.len(), all - 69);
            }
            GateOutcome::UpToDate => panic!("nothing applied"),
        }
        assert!(!status(&db.pool).await.expect("status").is_inconsistent());
        assert_eq!(enforce_gate(&db.pool, false).await.expect("plain start"), GateOutcome::UpToDate, "nothing to recheck");
        db.drop_db().await;
    }

    /// Rewrite a migrated database's rows 0062–0075 to the pre-release
    /// numbering.
    async fn as_pre_release(pool: &PgPool) {
        let mut tx = pool.begin().await.expect("tx");
        sqlx::query("UPDATE _sqlx_migrations SET version = -version WHERE version BETWEEN 62 AND 75").execute(&mut *tx).await.expect("park");
        for (old, new) in RENUMBERED {
            sqlx::query("UPDATE _sqlx_migrations SET version = $1 WHERE version = $2").bind(old).bind(-new).execute(&mut *tx).await.expect("move");
        }
        tx.commit().await.expect("commit");
    }

    async fn rows(pool: &PgPool) -> Vec<(i64, Vec<u8>, String)> {
        sqlx::query_as("SELECT version, checksum, description FROM _sqlx_migrations WHERE version BETWEEN 62 AND 75 ORDER BY version")
            .fetch_all(pool)
            .await
            .expect("rows")
    }

    /// A database in the pre-release numbering: refused without the flag
    /// and left alone; with it, renumbered once by checksum, then up to
    /// date; `migrate status` shows it as it will be.
    #[tokio::test]
    async fn a_pre_release_database_is_renumbered() {
        let Some(db) = crate::test_support::fresh_db("migrations_renumber").await else {
            return;
        };
        let p = &db.pool;
        let want = rows(p).await;
        as_pre_release(p).await;
        let before = rows(p).await;
        assert_ne!(before, want);
        assert!(!status(p).await.expect("status").is_inconsistent(), "status shows the renumbered view");
        assert!(matches!(enforce_gate(p, false).await, Err(GateError::Renumber)));
        assert_eq!(rows(p).await, before, "nothing written without the flag");
        assert_eq!(enforce_gate(p, true).await.expect("renumbered"), GateOutcome::UpToDate);
        let after = rows(p).await;
        assert_eq!(after.iter().map(|r| (r.0, &r.1)).collect::<Vec<_>>(), want.iter().map(|r| (r.0, &r.1)).collect::<Vec<_>>());
        let known = known_migrations(&MIGRATOR);
        assert!(after.iter().all(|r| known.iter().any(|k| k.version == r.0 && k.description == r.2)), "{after:?}");
        assert!(renumber(p).await.expect("again").is_empty(), "once only");
        assert_eq!(enforce_gate(p, false).await.expect("plain start"), GateOutcome::UpToDate);
        db.drop_db().await;
    }

    /// Rows 0062–0075 of both numberings at once, or of an unknown file,
    /// stop the start and are left alone.
    #[tokio::test]
    async fn a_mixed_or_unknown_layout_is_refused() {
        let Some(db) = crate::test_support::fresh_db("migrations_layout_refused").await else {
            return;
        };
        let p = &db.pool;
        let known = known_migrations(&MIGRATOR);
        let sum = |v: i64| known.iter().find(|k| k.version == v).map(|k| k.checksum.clone()).expect("known");
        // Mixed: 0062 carries the pre-release 0062's checksum, the rest are current.
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 62").bind(sum(70)).execute(p).await.expect("mix");
        assert!(matches!(enforce_gate(p, true).await, Err(GateError::Layout(_))));
        assert_eq!(rows(p).await.iter().find(|r| r.0 == 62).map(|r| r.1.clone()), Some(sum(70)), "left alone");
        // Unknown: a checksum of no file.
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 62").bind(vec![7u8; 48]).execute(p).await.expect("unknown");
        let refused = enforce_gate(p, true).await;
        assert!(matches!(refused, Err(GateError::Layout(_))), "{refused:?}");
        assert_eq!(GateError::Layout(String::new()).exit_code(), 78);
        assert_eq!(GateError::Renumber.exit_code(), 78);
        db.drop_db().await;
    }

    async fn sums(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version").fetch_all(pool).await.expect("sums")
    }

    /// Put the earlier checksum back on every [`RECHECKED`] row.
    async fn as_earlier_comments(pool: &PgPool) {
        for (v, _) in RECHECKED {
            sqlx::query("UPDATE _sqlx_migrations SET checksum = $2 WHERE version = $1")
                .bind(v)
                .bind(earlier_checksum(v).expect("hex"))
                .execute(pool)
                .await
                .expect("earlier");
        }
    }

    /// Each embedded checksum is the SHA-384 of its file's bytes, as the
    /// earlier checksums were taken; each listed one is 48 bytes, names an
    /// embedded migration and differs from its file now.
    #[test]
    fn rechecked_checksums_are_well_formed() {
        use sha2::Digest;
        let known = known_migrations(&MIGRATOR);
        for k in &known {
            let path = format!("{}/migrations/{}.sql", env!("CARGO_MANIFEST_DIR"), k.name());
            let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
            assert_eq!(sha2::Sha384::digest(&bytes).as_slice(), k.checksum.as_slice(), "{path}");
        }
        for (v, _) in RECHECKED {
            let old = earlier_checksum(v).expect("hex");
            assert_eq!(old.len(), 48, "{v}");
            let current = known.iter().find(|k| k.version == v).unwrap_or_else(|| panic!("{v} embedded"));
            assert_ne!(current.checksum, old, "{v}");
        }
        assert!(RECHECKED.iter().all(|(v, _)| *v >= 70), "0001-0069 are as released");
    }

    /// Pure: only rows with exactly the earlier checksum are rechecked.
    #[test]
    fn rechecks_are_told_by_checksum() {
        let known = known_migrations(&MIGRATOR);
        let row = |v: i64, checksum: Vec<u8>| AppliedMigration { version: v, checksum, success: true };
        let current = |v: i64| known.iter().find(|k| k.version == v).map(|k| k.checksum.clone()).expect("known");
        let applied = vec![
            row(75, earlier_checksum(75).expect("75")),
            row(77, current(77)),
            row(78, vec![7; 48]),
            row(80, earlier_checksum(80).expect("80")),
            row(86, earlier_checksum(85).expect("85")),
        ];
        assert_eq!(rechecks(&known, &applied), [75, 80]);
        assert_eq!(layout(&known, &applied), Ok(Layout::Current), "an earlier 0075 is still the current numbering");
    }

    /// A database applied with the earlier comments: refused without the
    /// flag and left alone; with it, rechecked once, then up to date.
    #[tokio::test]
    async fn a_database_with_earlier_comments_is_rechecked() {
        let Some(db) = crate::test_support::fresh_db("migrations_recheck").await else {
            return;
        };
        let p = &db.pool;
        let want = sums(p).await;
        as_earlier_comments(p).await;
        let before = sums(p).await;
        assert_ne!(before, want);
        assert!(!status(p).await.expect("status").is_inconsistent(), "status shows the rechecked view");
        let versions: Vec<i64> = RECHECKED.iter().map(|(v, _)| *v).collect();
        match enforce_gate(p, false).await {
            Err(GateError::Recheck(v)) => assert_eq!(v, versions),
            other => panic!("{other:?}"),
        }
        assert_eq!(GateError::Recheck(versions.clone()).exit_code(), 78);
        assert_eq!(sums(p).await, before, "nothing written without the flag");
        assert_eq!(enforce_gate(p, true).await.expect("rechecked"), GateOutcome::UpToDate);
        assert_eq!(sums(p).await, want);
        assert!(recheck(p).await.expect("again").is_empty(), "once only");
        assert_eq!(enforce_gate(p, false).await.expect("plain start"), GateOutcome::UpToDate);
        db.drop_db().await;
    }

    /// A pre-release numbering with the earlier comments is renumbered
    /// first, then rechecked.
    #[tokio::test]
    async fn a_pre_release_database_is_renumbered_then_rechecked() {
        let Some(db) = crate::test_support::fresh_db("migrations_renumber_recheck").await else {
            return;
        };
        let p = &db.pool;
        let want = sums(p).await;
        as_earlier_comments(p).await;
        as_pre_release(p).await;
        assert!(matches!(enforce_gate(p, false).await, Err(GateError::Renumber)));
        assert_eq!(enforce_gate(p, true).await.expect("renumbered and rechecked"), GateOutcome::UpToDate);
        assert_eq!(sums(p).await, want);
        db.drop_db().await;
    }

    /// A checksum that is neither the earlier nor the current one still
    /// stops the start and is left alone.
    #[tokio::test]
    async fn an_unknown_checksum_is_still_refused() {
        let Some(db) = crate::test_support::fresh_db("migrations_recheck_unknown").await else {
            return;
        };
        let p = &db.pool;
        as_earlier_comments(p).await;
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 77").bind(vec![7u8; 48]).execute(p).await.expect("unknown");
        let refused = enforce_gate(p, true).await;
        assert!(matches!(&refused, Err(GateError::Inconsistent { mismatched, .. }) if *mismatched == [77]), "{refused:?}");
        let after = sums(p).await;
        assert_eq!(after.iter().find(|r| r.0 == 77).map(|r| r.1.clone()), Some(vec![7u8; 48]), "left alone");
        db.drop_db().await;
    }

    #[test]
    fn refusals_exit_78() {
        assert_eq!(GateError::Pending(vec!["0001_initial".into()]).exit_code(), 78);
        let inconsistent = GateError::Inconsistent {
            mismatched: vec![1],
            dirty: vec![],
            unknown: vec![],
        };
        assert_eq!(inconsistent.exit_code(), 78);
        assert_eq!(GateError::Database(sqlx::Error::PoolTimedOut).exit_code(), 1);
    }
}
