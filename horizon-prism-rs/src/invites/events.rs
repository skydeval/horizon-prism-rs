//! What happens to invites when an account leaves or is sanctioned, the
//! sanction record the accountability counts read, the automatic pull, and
//! the log of invite actions.
//!
//! Sanctions are written only for accounts with a lineage row:
//! - `removed`: an operator's removal that is a sanction;
//! - `denied`: a deny (also of an account that already left: recorded, but
//!   it counts against nobody);
//! - `taken_down`: a takedown of the account reaching `active`;
//! - `umbrae_banned`: an Umbrae ban (a repeat ban writes nothing).
//!
//! Never-ready expiry and the account deleting itself are not sanctions.

use chrono::{DateTime, Utc};
use serde_json::json;
use sqlx::PgConnection;

use super::bank::{Rights, lock_rights};
use super::lineage;
use super::{METRIC_AUTO_PULL, SYSTEM_AUTO};

/// Log one invite action (`member_invite_actions`).
///
/// # Errors
///
/// Database errors.
pub async fn action(conn: &mut PgConnection, did: &str, kind: &str, by: Option<&str>, detail: Option<&str>) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO member_invite_actions (did, kind, by, detail) VALUES ($1, $2, $3, $4)")
        .bind(did)
        .bind(kind)
        .bind(by)
        .bind(detail)
        .execute(conn)
        .await?;
    Ok(())
}

/// Whether `did` has any lineage row: only such an account's sanctions are
/// recorded.
async fn has_lineage(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM member_invites WHERE did = $1)").bind(did).fetch_one(conn).await
}

/// Record a sanction of `did` at the transaction's `now()`.
async fn insert_event(conn: &mut PgConnection, did: &str, kind: &str, by: Option<&str>) -> Result<DateTime<Utc>, sqlx::Error> {
    sqlx::query_scalar("INSERT INTO member_invite_events (did, kind, at, by) VALUES ($1, $2, now(), $3) RETURNING at")
        .bind(did)
        .bind(kind)
        .bind(by)
        .fetch_one(conn)
        .await
}

/// The automatic pull: on `inviter`'s rights row, which the caller holds
/// locked, turn their inviting off once their direct count, less the
/// baseline set when an operator last turned it on, reaches
/// `auto_disable_after` (0: never). Written as a finished admin command by
/// `system:invites.auto`, and in the actions log.
///
/// # Errors
///
/// Database errors.
pub async fn auto_pull(conn: &mut PgConnection, inviter: &Rights, after: u32) -> Result<bool, sqlx::Error> {
    if after == 0 || inviter.disabled_at.is_some() {
        return Ok(false);
    }
    let direct = lineage::direct_count(&mut *conn, &inviter.did).await?;
    if direct - i64::from(inviter.auto_baseline) < i64::from(after) {
        return Ok(false);
    }
    sqlx::query("UPDATE member_invite_rights SET disabled_at = now(), disabled_by = $2, disabled_auto = true WHERE did = $1")
        .bind(&inviter.did)
        .bind(SYSTEM_AUTO)
        .execute(&mut *conn)
        .await?;
    action(&mut *conn, &inviter.did, "auto_disabled", Some(SYSTEM_AUTO), Some(&direct.to_string())).await?;
    sqlx::query(
        "INSERT INTO admin_commands (command, args, state, result, requested_by, finished_at) VALUES ('invites disable', $1, 'done', $2, $3, now())",
    )
    .bind(json!({ "did": inviter.did, "auto": true }))
    .bind(json!({ "did": inviter.did, "status": "disabled", "sanctioned": direct }))
    .bind(SYSTEM_AUTO)
    .execute(conn)
    .await?;
    metrics::counter!(METRIC_AUTO_PULL).increment(1);
    tracing::info!(event = "invites_auto_pull", did = %inviter.did, sanctioned = direct, "inviting turned off by itself");
    Ok(true)
}

/// A sanction of a member while it is one (`taken_down`, `umbrae_banned`):
/// recorded when it has a lineage row, the inviter it counts against locked
/// and checked for the automatic pull.
///
/// # Errors
///
/// Database errors.
pub async fn sanction(conn: &mut PgConnection, did: &str, kind: &str, by: Option<&str>, auto_disable_after: u32) -> Result<(), sqlx::Error> {
    if !has_lineage(&mut *conn, did).await? {
        return Ok(());
    }
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(&mut *conn).await?;
    let inviter = lineage::attributed(&mut *conn, did, now).await?;
    let locked = match &inviter {
        Some(i) => lock_rights(&mut *conn, std::slice::from_ref(i)).await?,
        None => Vec::new(),
    };
    insert_event(&mut *conn, did, kind, by).await?;
    if let Some(r) = locked.first() {
        auto_pull(conn, r, auto_disable_after).await?;
    }
    Ok(())
}

/// Whether a removal is a sanction, and what it is recorded as.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RemovalContext {
    /// `removed` or `denied`; `None` for one that is not a sanction (a
    /// member who asked to leave, never-ready expiry, account deletion).
    pub sanction: Option<&'static str>,
    /// Who did it, for the record.
    pub by: Option<String>,
}

impl RemovalContext {
    /// An operator's removal that is a sanction.
    #[must_use]
    pub fn removed(by: Option<&str>) -> Self {
        Self { sanction: Some("removed"), by: by.map(str::to_string) }
    }

    /// A deny.
    #[must_use]
    pub fn denied(by: Option<&str>) -> Self {
        Self { sanction: Some("denied"), by: by.map(str::to_string) }
    }

    /// A removal that is not a sanction.
    #[must_use]
    pub fn not_sanction(by: Option<&str>) -> Self {
        Self { sanction: None, by: by.map(str::to_string) }
    }
}

/// A member leaves (the removal marker, in its transaction, after its own
/// `members` delete; `added_at` is the membership that ended): the leaver's
/// and its current inviter's rights rows locked in DID order, its unused
/// codes invalidated, its current lineage row ended at `now()`, and, for a
/// sanction, the event at that same `now()` and the automatic pull.
///
/// # Errors
///
/// Database errors.
pub async fn on_left(conn: &mut PgConnection, did: &str, added_at: DateTime<Utc>, ctx: &RemovalContext, auto_disable_after: u32) -> Result<(), sqlx::Error> {
    let inviter: Option<String> = sqlx::query_scalar("SELECT invited_by FROM member_invites WHERE did = $1 AND member_added_at = $2 AND ended_at IS NULL")
        .bind(did)
        .bind(added_at)
        .fetch_optional(&mut *conn)
        .await?;
    let mut dids = vec![did.to_string()];
    dids.extend(inviter.clone());
    let rows = lock_rights(&mut *conn, &dids).await?;
    sqlx::query(
        "UPDATE invite_codes SET invalidated_at = now(), invalidated_by = 'left' WHERE owner_did = $1 \
         AND used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL",
    )
    .bind(did)
    .execute(&mut *conn)
    .await?;
    sqlx::query("UPDATE member_invites SET ended_at = now() WHERE did = $1 AND member_added_at = $2 AND ended_at IS NULL")
        .bind(did)
        .bind(added_at)
        .execute(&mut *conn)
        .await?;
    match ctx.sanction {
        Some(kind) => {
            if has_lineage(&mut *conn, did).await? {
                insert_event(&mut *conn, did, kind, ctx.by.as_deref()).await?;
                if let Some(r) = inviter.as_ref().and_then(|i| rows.iter().find(|r| &r.did == i)) {
                    auto_pull(conn, r, auto_disable_after).await?;
                }
            }
        }
        None if ctx.by.is_some() => {
            // An operator's removal marked as not a sanction: kept in the log.
            action(conn, did, "removed_not_sanction", ctx.by.as_deref(), None).await?;
        }
        None => {}
    }
    Ok(())
}

/// A deny of an account that is not a member (the marker's skipped branch,
/// which commits the denial alone): recorded for an account with lineage,
/// after its stretch, so it counts against nobody.
///
/// # Errors
///
/// Database errors.
pub async fn denied_after_leaving(conn: &mut PgConnection, did: &str, by: Option<&str>) -> Result<(), sqlx::Error> {
    if has_lineage(&mut *conn, did).await? {
        insert_event(conn, did, "denied", by).await?;
    }
    Ok(())
}

/// An account deleted itself (every `account_deleted` marker, member or
/// not): its handle dropped from its rows as an invitee, and both sides
/// marked deleted. The edges and events stay for the operator.
///
/// # Errors
///
/// Database errors.
pub async fn scrub_deleted(conn: &mut PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE member_invites SET account_deleted_at = coalesce(account_deleted_at, now()), handle_at_redeem = NULL WHERE did = $1")
        .bind(did)
        .execute(&mut *conn)
        .await?;
    sqlx::query("UPDATE member_invites SET inviter_deleted_at = coalesce(inviter_deleted_at, now()) WHERE invited_by = $1")
        .bind(did)
        .execute(conn)
        .await?;
    Ok(())
}
