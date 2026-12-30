//! Member invites: members earn invite codes over time and hand them to
//! people outside the membership. A redeemed code makes its user a member
//! (`members.source = 'invite'`), and who invited whom is kept.
//!
//! - [`bank`]: a member's allowance, codes, and the operator's actions on
//!   them;
//! - [`lineage`]: who invited whom, the two walks and the counts;
//! - [`events`]: leaving, sanctions, the automatic pull, the actions log;
//! - [`code`]: the codes' form;
//! - redeeming a code: [`precheck`], then [`admit_redeemer`] under
//!   `add_member`'s write guard.

pub mod bank;
pub mod code;
pub mod events;
pub mod lineage;

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};

use crate::config::live::LiveValues;
use crate::aggregations::ScopeState;
use crate::aggregations::membership::{AddOutcome, Admission, AdmissionRefusal, Admit, add_member_with, bounds, is_member};
use crate::private_contract::PrivateTier;
use crate::subscriptions::references::Budget;

/// The current inviter of `$1`: the inviter on the lineage row of the
/// membership it holds now, if a code made it a member.
pub const CURRENT_INVITER_SQL: &str = "SELECT i.invited_by FROM member_invites i JOIN members m ON m.did = i.did AND m.added_at = i.member_added_at WHERE i.did = $1";

/// Who the automatic pull is recorded as.
pub const SYSTEM_AUTO: &str = "system:invites.auto";

/// The takedown states that stop inviting, redeeming and an owner's codes.
pub const TAKEN_DOWN: &str = "state IN ('removing', 'active', 'restoring')";

/// Codes made.
pub const METRIC_CREATED: &str = "invite_codes_created_total";
/// Redeems, by `outcome`.
pub const METRIC_REDEEM: &str = "invite_redeem_total";
/// Automatic pulls.
pub const METRIC_AUTO_PULL: &str = "invite_auto_pull_total";
/// Codes unused, unexpired and not invalidated.
pub const METRIC_OUTSTANDING: &str = "invite_codes_outstanding";

/// How a member joined, in words, from `members.source`; `inviter` is the
/// current inviter's DID for an invited member, which pages show by handle.
#[must_use]
pub fn source_words(source: &str, inviter: Option<&str>) -> String {
    match (source, inviter) {
        ("admin", _) => "added by an operator".to_string(),
        ("invite", Some(by)) => format!("joined with an invite from {by}"),
        ("invite", None) => "joined with an invite".to_string(),
        _ => "auto-join".to_string(),
    }
}

/// The time of the statement, read once per bank transaction.
///
/// # Errors
///
/// Database errors.
pub async fn statement_ts(conn: &mut PgConnection) -> Result<DateTime<Utc>, sqlx::Error> {
    sqlx::query_scalar("SELECT statement_timestamp()").fetch_one(conn).await
}

/// Whether `did` has a takedown on this Prism that stops inviting.
///
/// # Errors
///
/// Database errors.
pub async fn is_taken_down(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(&format!("SELECT EXISTS (SELECT 1 FROM takedowns WHERE subject = $1 AND {TAKEN_DOWN})")).bind(did).fetch_one(conn).await
}

/// Whether `did` is Umbrae-banned.
///
/// # Errors
///
/// Database errors.
pub async fn is_umbrae_banned(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM umbrae_bans WHERE did = $1)").bind(did).fetch_one(conn).await
}

/// Record the first time inviting is on (`on`): only the first time counts.
///
/// # Errors
///
/// Database errors.
pub async fn note_switch_on(conn: &mut PgConnection, on: bool) -> Result<(), sqlx::Error> {
    if on {
        sqlx::query("UPDATE invite_instance SET first_enabled_at = COALESCE(first_enabled_at, now())").execute(conn).await?;
    }
    Ok(())
}

/// How a redeem ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Redeemed {
    Joined,
    InvitesDisabled,
    InvalidCode,
    /// The code's owner is taken down, Umbrae-banned or no longer a member;
    /// the redeemer is told [`Self::InvalidCode`].
    InviterUnavailable,
    CodeUsed,
    CodeExpired,
    Full,
    RateLimitExceeded,
    NotEligible,
    AlreadyMember,
    TryLater,
}

impl Redeemed {
    /// The outcome counted in [`METRIC_REDEEM`].
    #[must_use]
    pub fn outcome(self) -> &'static str {
        match self {
            Self::Joined => "joined",
            Self::InvitesDisabled => "invites_disabled",
            Self::InvalidCode => "invalid_code",
            Self::InviterUnavailable => "inviter_unavailable",
            Self::CodeUsed => "code_used",
            Self::CodeExpired => "code_expired",
            Self::Full => "full",
            Self::RateLimitExceeded => "rate_limit_exceeded",
            Self::NotEligible => "not_eligible",
            Self::AlreadyMember => "already_member",
            Self::TryLater => "try_later",
        }
    }

    /// The XRPC error name the redeemer sees; `None` for a join.
    #[must_use]
    pub fn error(self) -> Option<&'static str> {
        Some(match self {
            Self::Joined => return None,
            Self::InvitesDisabled => "InvitesDisabled",
            Self::InvalidCode | Self::InviterUnavailable => "InvalidCode",
            Self::CodeUsed => "CodeUsed",
            Self::CodeExpired => "CodeExpired",
            Self::Full => "Full",
            Self::RateLimitExceeded => "RateLimitExceeded",
            Self::NotEligible => "NotEligible",
            Self::AlreadyMember => "AlreadyMember",
            Self::TryLater => "TryLater",
        })
    }

    fn of(refusal: AdmissionRefusal) -> Self {
        match refusal {
            AdmissionRefusal::NotEligible => Self::NotEligible,
            AdmissionRefusal::Full => Self::Full,
            AdmissionRefusal::RateLimited => Self::RateLimitExceeded,
            AdmissionRefusal::CodeUsed => Self::CodeUsed,
            AdmissionRefusal::CodeExpired => Self::CodeExpired,
            AdmissionRefusal::InvalidCode => Self::InvalidCode,
            AdmissionRefusal::InviterUnavailable => Self::InviterUnavailable,
        }
    }
}

/// What a stored code says of itself, named as a redeem names it: unknown
/// or invalidated, used, or expired (given back included).
async fn code_refusal(conn: &mut PgConnection, code: &str) -> Result<AdmissionRefusal, sqlx::Error> {
    let row: Option<(bool, bool, bool)> = sqlx::query_as(
        "SELECT invalidated_at IS NOT NULL, used_by IS NOT NULL, credited_at IS NOT NULL OR expires_at <= statement_timestamp() FROM invite_codes WHERE code = $1",
    )
    .bind(code)
    .fetch_optional(conn)
    .await?;
    Ok(match row {
        None | Some((true, _, _)) => AdmissionRefusal::InvalidCode,
        Some((_, true, _)) => AdmissionRefusal::CodeUsed,
        Some((_, _, true)) => AdmissionRefusal::CodeExpired,
        // Free just now: another redeem's lock was held when it was read.
        Some(_) => AdmissionRefusal::CodeUsed,
    })
}

/// Stage 1 of a redeem: no lock, no network. The switch, the code's form,
/// the caller's membership, then a read-only look at the code. The code as
/// stored, or how it ends.
///
/// # Errors
///
/// Database errors.
pub async fn precheck(pool: &PgPool, did: &str, input: &str, enabled: bool) -> Result<Result<String, Redeemed>, sqlx::Error> {
    if !enabled {
        return Ok(Err(Redeemed::InvitesDisabled));
    }
    let Some(code) = code::normalize(input) else {
        return Ok(Err(Redeemed::InvalidCode));
    };
    let mut conn = pool.acquire().await?;
    if is_member(&mut conn, did).await? {
        return Ok(Err(Redeemed::AlreadyMember));
    }
    let free: Option<bool> = sqlx::query_scalar(
        "SELECT used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at > statement_timestamp() FROM invite_codes WHERE code = $1",
    )
    .bind(&code)
    .fetch_optional(&mut *conn)
    .await?;
    if free == Some(true) {
        return Ok(Ok(code));
    }
    Ok(Err(Redeemed::of(code_refusal(&mut conn, &code).await?)))
}

/// A redeem's admission, inside `add_member`'s transaction: the redeemer's
/// standing, the bounds, the code (used by one statement, which only one of
/// several redeems wins), the code's owner; then the lineage row.
struct Invite {
    code: String,
    max_members: u32,
    per_hour: u32,
    invite_per_hour: u32,
    owner: Option<(String, DateTime<Utc>)>,
}

#[async_trait]
impl Admission for Invite {
    async fn admit(&mut self, tx: &mut PgConnection, did: &str) -> Result<Admit, sqlx::Error> {
        if is_umbrae_banned(&mut *tx, did).await? || is_taken_down(&mut *tx, did).await? {
            return Ok(Admit::No(AdmissionRefusal::NotEligible));
        }
        if is_member(&mut *tx, did).await? {
            return Ok(Admit::AlreadyMember);
        }
        if let Some(refusal) = bounds(&mut *tx, self.max_members, self.per_hour, Some(self.invite_per_hour)).await? {
            return Ok(Admit::No(refusal));
        }
        let used: Option<(String, DateTime<Utc>)> = sqlx::query_as(
            "UPDATE invite_codes SET used_by = $2, used_at = statement_timestamp() WHERE code = $1 AND used_by IS NULL \
             AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at > statement_timestamp() RETURNING owner_did, used_at",
        )
        .bind(&self.code)
        .bind(did)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((owner, used_at)) = used else {
            return Ok(Admit::No(code_refusal(&mut *tx, &self.code).await?));
        };
        if !is_member(&mut *tx, &owner).await? || is_taken_down(&mut *tx, &owner).await? || is_umbrae_banned(&mut *tx, &owner).await? {
            return Ok(Admit::No(AdmissionRefusal::InviterUnavailable));
        }
        self.owner = Some((owner, used_at));
        Ok(Admit::Yes)
    }

    async fn after_insert(&mut self, tx: &mut PgConnection, did: &str, added_at: DateTime<Utc>) -> Result<(), sqlx::Error> {
        let Some((owner, used_at)) = &self.owner else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO member_invites (code, did, invited_by, redeemed_at, member_added_at, handle_at_redeem) \
             VALUES ($1, $2, $3, $4, $5, (SELECT a.handle FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = $2)))",
        )
        .bind(&self.code)
        .bind(did)
        .bind(owner)
        .bind(used_at)
        .bind(added_at)
        .execute(tx)
        .await?;
        Ok(())
    }
}

/// Stage 3 of a redeem: the join, source `invite`, with the code's
/// admission under the write guard. Any refusal rolls everything back, so
/// the code stays as it was. Counted in [`METRIC_REDEEM`].
///
/// # Errors
///
/// Database errors.
pub async fn admit_redeemer(
    pool: &PgPool,
    scope: &ScopeState,
    private: &Arc<dyn PrivateTier>,
    list_budget: Budget,
    live: &LiveValues,
    did: &str,
    code: &str,
) -> Result<Redeemed, sqlx::Error> {
    if !live.invites.enabled {
        return Ok(Redeemed::InvitesDisabled);
    }
    let mut hook = Invite {
        code: code.to_string(),
        max_members: live.max_members,
        per_hour: live.max_auto_enroll_per_hour,
        invite_per_hour: live.invites.max_per_hour,
        owner: None,
    };
    let outcome = add_member_with(pool, scope, private, did, "invite", list_budget, Some(&mut hook)).await?;
    let redeemed = match outcome {
        AddOutcome::Added { .. } => {
            tracing::info!(event = "invite_redeemed", did, "member joined with an invite");
            Redeemed::Joined
        }
        AddOutcome::AlreadyMember => Redeemed::AlreadyMember,
        AddOutcome::Purging => Redeemed::TryLater,
        AddOutcome::Denied => Redeemed::NotEligible,
        AddOutcome::Refused(r) => Redeemed::of(r),
    };
    Ok(redeemed)
}

/// Count a redeem's outcome.
pub fn count(r: Redeemed) {
    metrics::counter!(METRIC_REDEEM, "outcome" => r.outcome()).increment(1);
}

/// After a member's screen showed `dids` (inviter, or who used a code):
/// queue an identity refresh (account and tombstone) for each that is not a
/// member now, debounced per DID as the firehose's are, so a deletion
/// Prism missed reaches the deletion marker and its scrub.
///
/// # Errors
///
/// Database errors.
pub async fn queue_refresh(pool: &PgPool, dids: &[String]) -> Result<(), sqlx::Error> {
    if dids.is_empty() {
        return Ok(());
    }
    use crate::identity::refresher::RefreshReason;
    sqlx::query(
        "INSERT INTO identity_refresh (did, reasons, not_before) \
         SELECT DISTINCT d, $2::smallint, now() + make_interval(secs => $3) FROM unnest($1::text[]) AS d \
         WHERE NOT EXISTS (SELECT 1 FROM members m WHERE m.did = d) \
         ON CONFLICT (did) DO UPDATE SET reasons = identity_refresh.reasons | EXCLUDED.reasons",
    )
    .bind(dids)
    .bind(RefreshReason::ACCOUNT | RefreshReason::TOMBSTONE)
    .bind(crate::firehose::router::DEBOUNCE_SECS)
    .execute(pool)
    .await?;
    Ok(())
}

/// The codes outstanding now: unused, unexpired, not invalidated.
///
/// # Errors
///
/// Database errors.
pub async fn outstanding(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM invite_codes WHERE used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at > now()")
        .fetch_one(pool)
        .await
}

#[cfg(test)]
mod tests;
