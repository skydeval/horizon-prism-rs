//! Adding members (design-v2 §9.2, §6.11.1): shared by `admin member add`
//! (source `admin`) and auto-enroll (source `auto_enroll`), and the
//! operator's denials (membership design §2.2, §5).
//!
//! Under the `ScopeState` write guard and the DID's shared lock: refuse a
//! denied DID, insert the member, put it in S (reason bit 1), enqueue a
//! `member` backfill, and re-evaluate owner status (enqueueing `private` if
//! it becomes an owner). The in-memory sets follow after commit. No network
//! call is made here.
//!
//! **Invariant D** (membership design §2.2): no committed state has a DID
//! both in `members` and in `member_denials`. [`add_member`] reads the
//! denial in its own transaction under the write guard; `member deny`
//! writes the denial in the purge marker's transaction, which deletes the
//! `members` row under the same guard (`MarkerGuard::Deny`).

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, PgPool};

use super::ScopeState;
use super::policy::REASON_MEMBER;
use crate::db::locks::lock_dids_shared;
use crate::firehose::jobs::{self, Depth};
use crate::private_contract::PrivateTier;
use crate::subscriptions::references::{Budget, adopt_member};

/// What adding a member did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddOutcome {
    Added { became_owner: bool },
    AlreadyMember,
    /// A purge of the DID is running (§6.11.7): try again after it ends.
    Purging,
    /// The DID is denied: nothing is inserted until `admin member allow`.
    Denied,
    /// The admission hook refused it; nothing was written.
    Refused(AdmissionRefusal),
}

/// Why an admission hook refused an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionRefusal {
    /// Umbrae-banned, or taken down on this Prism.
    NotEligible,
    /// `community.max_members` is reached.
    Full,
    /// An hourly limit is reached.
    RateLimited,
    /// The invite code was used already.
    CodeUsed,
    /// The invite code expired.
    CodeExpired,
    /// The invite code is unknown or was invalidated.
    InvalidCode,
    /// The code's owner is taken down, Umbrae-banned or no longer a member.
    InviterUnavailable,
}

/// What [`add_member_with`] asks before and after the `members` insert,
/// inside its transaction, under the scope write guard and the DID's lock.
/// Any refusal rolls the whole transaction back.
#[async_trait]
pub trait Admission: Send {
    /// Before the insert. `Ok(None)` admits; `Ok(Some(AlreadyMember))` is
    /// not a refusal but [`AddOutcome::AlreadyMember`].
    async fn admit(&mut self, tx: &mut PgConnection, did: &str) -> Result<Admit, sqlx::Error>;

    /// After the insert, with the new membership's `added_at`.
    async fn after_insert(&mut self, tx: &mut PgConnection, did: &str, added_at: DateTime<Utc>) -> Result<(), sqlx::Error>;
}

/// An admission hook's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit {
    Yes,
    AlreadyMember,
    No(AdmissionRefusal),
}

/// The two bounds every join by itself or by invite counts under the write
/// guard: `max_members`, and the hourly limit over `auto_enroll` and
/// `invite` joins; with `invite_per_hour`, the hourly limit of joins by
/// invite alone too (0: none). One statement.
///
/// # Errors
///
/// Database errors.
pub async fn bounds(tx: &mut PgConnection, max_members: u32, per_hour: u32, invite_per_hour: Option<u32>) -> Result<Option<AdmissionRefusal>, sqlx::Error> {
    let (members, recent, invited): (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*), \
                count(*) FILTER (WHERE source IN ('auto_enroll', 'invite') AND added_at > now() - interval '1 hour'), \
                count(*) FILTER (WHERE source = 'invite' AND added_at > now() - interval '1 hour') \
         FROM members",
    )
    .fetch_one(&mut *tx)
    .await?;
    if members >= i64::from(max_members) {
        return Ok(Some(AdmissionRefusal::Full));
    }
    if recent >= i64::from(per_hour) {
        return Ok(Some(AdmissionRefusal::RateLimited));
    }
    if let Some(cap) = invite_per_hour.filter(|c| *c > 0)
        && invited >= i64::from(cap)
    {
        return Ok(Some(AdmissionRefusal::RateLimited));
    }
    Ok(None)
}

/// Whether `did` has a `members` row, read in the caller's transaction.
///
/// # Errors
///
/// Database errors.
pub async fn is_member(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(did).fetch_one(conn).await
}

/// Auto-enrol's hook: the two bounds, nothing after.
pub struct Bounds {
    pub max_members: u32,
    pub per_hour: u32,
}

#[async_trait]
impl Admission for Bounds {
    async fn admit(&mut self, tx: &mut PgConnection, did: &str) -> Result<Admit, sqlx::Error> {
        if is_member(tx, did).await? {
            return Ok(Admit::AlreadyMember);
        }
        Ok(bounds(tx, self.max_members, self.per_hour, None).await?.map_or(Admit::Yes, Admit::No))
    }

    async fn after_insert(&mut self, _tx: &mut PgConnection, _did: &str, _added_at: DateTime<Utc>) -> Result<(), sqlx::Error> {
        Ok(())
    }
}

/// A denial to write (membership design §2.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Denial {
    pub did: String,
    /// The operator's note, never shown to the DID.
    pub reason: Option<String>,
    /// `cli`, or an operator DID.
    pub denied_by: String,
}

/// Whether `did` is denied.
///
/// # Errors
///
/// Database errors.
pub async fn is_denied(conn: &mut PgConnection, did: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM member_denials WHERE did = $1)")
        .bind(did)
        .fetch_one(conn)
        .await
}

/// Write the denial, keeping `denied_at` and `denied_by` of an existing one
/// and replacing its `reason` when one is given (membership design §5.2).
/// Runs inside the purge marker's transaction.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn upsert_denial(conn: &mut PgConnection, denial: &Denial) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO member_denials (did, reason, denied_by) VALUES ($1, $2, $3) \
         ON CONFLICT (did) DO UPDATE SET reason = COALESCE(EXCLUDED.reason, member_denials.reason)",
    )
    .bind(&denial.did)
    .bind(&denial.reason)
    .bind(&denial.denied_by)
    .execute(conn)
    .await?;
    Ok(())
}

/// Delete the denial of `did` (`admin member allow`). Adds nothing. Returns
/// whether a denial was there.
///
/// # Errors
///
/// Database errors.
pub async fn allow(pool: &PgPool, did: &str) -> Result<bool, sqlx::Error> {
    Ok(sqlx::query("DELETE FROM member_denials WHERE did = $1")
        .bind(did)
        .execute(pool)
        .await?
        .rows_affected()
        > 0)
}

/// Add `did` as a member.
///
/// # Errors
///
/// Database errors (nothing is changed).
pub async fn add_member(
    pool: &PgPool,
    scope: &ScopeState,
    private: &Arc<dyn PrivateTier>,
    did: &str,
    source: &str,
    list_budget: Budget,
) -> Result<AddOutcome, sqlx::Error> {
    add_member_with(pool, scope, private, did, source, list_budget, None).await
}

/// [`add_member`] with an admission hook, run inside the transaction:
/// `admit` after the purge and denial checks and the DID's lock, before
/// the insert; `after_insert` with the new row's `added_at`.
///
/// # Errors
///
/// Database errors (nothing is changed).
pub async fn add_member_with(
    pool: &PgPool,
    scope: &ScopeState,
    private: &Arc<dyn PrivateTier>,
    did: &str,
    source: &str,
    list_budget: Budget,
    mut hook: Option<&mut (dyn Admission + '_)>,
) -> Result<AddOutcome, sqlx::Error> {
    let mut sets = scope.write_guard().await;
    if sets.purge_kind(did).is_some() {
        return Ok(AddOutcome::Purging);
    }
    let mut tx = pool.begin().await?;
    let purging: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM purging_dids WHERE did = $1)")
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
    if purging {
        return Ok(AddOutcome::Purging);
    }
    // Invariant D: under the write guard, which `member deny`'s marker
    // also holds, so no denial commits between this read and the insert.
    if is_denied(&mut tx, did).await? {
        return Ok(AddOutcome::Denied);
    }
    lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    if let Some(h) = hook.as_deref_mut() {
        match h.admit(&mut tx, did).await? {
            Admit::Yes => {}
            Admit::AlreadyMember => return Ok(AddOutcome::AlreadyMember),
            Admit::No(refusal) => return Ok(AddOutcome::Refused(refusal)),
        }
    }
    let inserted: Option<DateTime<Utc>> =
        sqlx::query_scalar("INSERT INTO members (did, source) VALUES ($1, $2) ON CONFLICT (did) DO NOTHING RETURNING added_at")
            .bind(did)
            .bind(source)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(added_at) = inserted else {
        return Ok(AddOutcome::AlreadyMember);
    };
    if let Some(h) = hook {
        h.after_insert(&mut tx, did, added_at).await?;
    }
    // Rule 4 (design-v3 §4.3): the list mutes and list blocks the new
    // member already has stored become its references. The list phase
    // picks the markers up at its next pass.
    adopt_member(&mut tx, did, list_budget).await?;
    sqlx::query(
        "INSERT INTO scope_dids (did, reasons) VALUES ($1, $2) \
         ON CONFLICT (did) DO UPDATE SET reasons = scope_dids.reasons | EXCLUDED.reasons, justified_at = now()",
    )
    .bind(did)
    .bind(REASON_MEMBER)
    .execute(&mut *tx)
    .await?;
    jobs::enqueue(&mut tx, did, Depth::Member).await?;
    let applied = private.reevaluate_owner(&mut tx, did).await?;
    let became_owner = applied.owners_joined.iter().any(|d| d == did);
    if became_owner {
        jobs::enqueue(&mut tx, did, Depth::Private).await?;
    }
    let follows: i64 = sqlx::query_scalar("SELECT count(*) FROM follows WHERE author = (SELECT id FROM dids WHERE did = $1)")
        .bind(did)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;

    sets.members.insert(did.to_string());
    sets.scope.insert(did.to_string());
    sets.member_follows.insert(did.to_string(), u32::try_from(follows).unwrap_or(u32::MAX));
    for d in applied.owners_joined {
        sets.private_owners.insert(d);
    }
    for d in &applied.owners_left {
        sets.private_owners.remove(d);
    }
    Ok(AddOutcome::Added { became_owner })
}
