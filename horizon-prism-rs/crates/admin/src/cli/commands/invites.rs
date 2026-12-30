//! `admin invites status|tree <handle or DID>` (read-only, in the CLI) and
//! the account named by any `admin invites` command. A handle is read from
//! the accounts Prism stores; nothing here calls the network.

use std::fmt::Write as _;

use sqlx::PgPool;

use crate::invites::lineage;

/// The DID `account` names: a DID as is, a handle (an `@` before it is
/// fine) from Prism's stored accounts.
///
/// # Errors
///
/// A handle Prism does not know, or a database error, in words.
pub async fn resolve(pool: &PgPool, account: &str) -> Result<String, String> {
    let account = account.trim().trim_start_matches('@');
    if account.starts_with("did:") {
        return if proto_blue::syntax::Did::is_valid(account) { Ok(account.to_string()) } else { Err(format!("{account:?} is not a valid DID")) };
    }
    let did: Option<String> = sqlx::query_scalar("SELECT d.did FROM actors a JOIN dids d ON d.id = a.id WHERE a.handle = $1 LIMIT 1")
        .bind(account.to_ascii_lowercase())
        .fetch_optional(pool)
        .await
        .map_err(|e| e.to_string())?;
    did.ok_or_else(|| format!("Prism knows no account with the handle {account:?}; give its DID"))
}

async fn handle(pool: &PgPool, did: &str) -> Result<String, sqlx::Error> {
    let h: Option<Option<String>> = sqlx::query_scalar("SELECT a.handle FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = $1)").bind(did).fetch_optional(pool).await?;
    Ok(h.flatten().map_or_else(|| did.to_string(), |h| format!("{h} ({did})")))
}

/// `admin invites status`: as stored (the allowance is brought up to date
/// when the member or an operator next reads it), with the counts.
///
/// # Errors
///
/// Database errors.
pub async fn render_status(pool: &PgPool, did: &str) -> Result<String, String> {
    let db = |e: sqlx::Error| e.to_string();
    let mut out = String::new();
    let _ = writeln!(out, "account: {}", handle(pool, did).await.map_err(db)?);
    let member: Option<(chrono::DateTime<chrono::Utc>, String)> = sqlx::query_as("SELECT added_at, source FROM members WHERE did = $1").bind(did).fetch_optional(pool).await.map_err(db)?;
    match &member {
        Some((at, source)) => {
            let _ = writeln!(out, "member: yes, since {at} ({source})");
        }
        None => {
            let _ = writeln!(out, "member: no");
        }
    }
    type RightsRow = (Option<chrono::DateTime<chrono::Utc>>, bool, i32, Option<chrono::DateTime<chrono::Utc>>);
    let rights: Option<RightsRow> =
        sqlx::query_as("SELECT disabled_at, disabled_auto, bank, bank_at FROM member_invite_rights WHERE did = $1").bind(did).fetch_optional(pool).await.map_err(db)?;
    match rights {
        Some((disabled, auto, bank, at)) => {
            if member.is_some() {
                let _ = writeln!(out, "invites held (as last computed): {bank}{}", at.map(|t| format!(", last credit {t}")).unwrap_or_default());
            }
            let _ = writeln!(out, "inviting: {}", match (disabled, auto) {
                (None, _) => "on".to_string(),
                (Some(t), true) => format!("off since {t}, by itself"),
                (Some(t), false) => format!("off since {t}"),
            });
        }
        None => {
            let _ = writeln!(out, "inviting: on");
        }
    }
    let mut conn = pool.acquire().await.map_err(db)?;
    if let Some(r) = lineage::current_row(&mut conn, did).await.map_err(db)? {
        let _ = writeln!(out, "invited by: {}", handle(pool, &r.invited_by).await.map_err(db)?);
    }
    let (open, used): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at > now()), count(*) FILTER (WHERE used_by IS NOT NULL) \
         FROM invite_codes WHERE owner_did = $1",
    )
    .bind(did)
    .fetch_one(&mut *conn)
    .await
    .map_err(db)?;
    let _ = writeln!(out, "codes: {open} unused, {used} used");
    let invited = lineage::invitee_count(&mut conn, did).await.map_err(db)?;
    let direct = lineage::direct_count(&mut conn, did).await.map_err(db)?;
    let branch = lineage::branch_count(&mut conn, did).await.map_err(db)?;
    let _ = writeln!(out, "invited: {invited}; sanctioned: {direct} direct, {branch} in the whole branch");
    Ok(out.trim_end().to_string())
}

/// `admin invites tree`: everyone below the account in the history tree,
/// indented by depth.
///
/// # Errors
///
/// Database errors.
pub async fn render_tree(pool: &PgPool, did: &str) -> Result<String, String> {
    let db = |e: sqlx::Error| e.to_string();
    let mut conn = pool.acquire().await.map_err(db)?;
    let (nodes, cut) = lineage::history_tree(&mut conn, did).await.map_err(db)?;
    drop(conn);
    let mut out = String::new();
    for n in nodes {
        let _ = writeln!(out, "{}{}", "  ".repeat(usize::try_from(n.depth).unwrap_or(0)), handle(pool, &n.did).await.map_err(db)?);
    }
    if cut {
        out.push_str("(tree cut at depth 64)\n");
    }
    Ok(out.trim_end().to_string())
}
