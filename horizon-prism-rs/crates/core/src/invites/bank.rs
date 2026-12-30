//! A member's allowance, kept as a lazy bank on its `member_invite_rights`
//! row (no background job), and every action that reads or writes it.
//!
//! Each runs in one transaction: the owner's shared DID lock, then its
//! rights row `FOR UPDATE` (the lock order: advisory DID locks, then every
//! rights row the transaction touches in DID order, then lineage and code
//! rows). It reads the time once, with `statement_timestamp()`, and uses that
//! one value for every step. No network call is made inside it.
//!
//! The steps, for a member:
//! 1. a new membership (the bank's epoch is not the member's `added_at`)
//!    starts the bank again at 0;
//! 2. codes of this membership that expired unused come back, each adding
//!    1 while the bank is below `max_unused`;
//! 3. accrual from the earning start (the later of when the member first
//!    became ready and when inviting was first turned on), plus
//!    `first_after_days`, then one every `every_days`, up to `max_unused`.

use chrono::{DateTime, Duration, Utc};
use sqlx::{PgConnection, PgPool};

use super::{code, events, is_taken_down, is_umbrae_banned, statement_ts};
use crate::config::InvitesConfig;
use crate::db::locks::lock_dids_shared;

/// A `member_invite_rights` row, locked by the transaction that read it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct Rights {
    pub did: String,
    pub disabled_at: Option<DateTime<Utc>>,
    pub disabled_by: Option<String>,
    pub disabled_auto: bool,
    pub bank: i32,
    pub bank_at: Option<DateTime<Utc>>,
    pub bank_epoch: Option<DateTime<Utc>>,
    pub auto_baseline: i32,
}

/// Upsert and lock the rights rows of `dids`, in DID order, all at once.
///
/// # Errors
///
/// Database errors.
pub async fn lock_rights(conn: &mut PgConnection, dids: &[String]) -> Result<Vec<Rights>, sqlx::Error> {
    let mut sorted: Vec<String> = dids.to_vec();
    sorted.sort();
    sorted.dedup();
    if sorted.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query("INSERT INTO member_invite_rights (did) SELECT d FROM unnest($1::text[]) AS d ORDER BY d COLLATE \"C\" ON CONFLICT (did) DO NOTHING")
        .bind(&sorted)
        .execute(&mut *conn)
        .await?;
    sqlx::query_as(
        "SELECT did, disabled_at, disabled_by, disabled_auto, bank, bank_at, bank_epoch, auto_baseline FROM member_invite_rights \
         WHERE did = ANY($1) ORDER BY did COLLATE \"C\" FOR UPDATE",
    )
    .bind(&sorted)
    .fetch_all(conn)
    .await
}

/// One rights row, upserted and locked.
///
/// # Errors
///
/// Database errors.
pub async fn lock_one(conn: &mut PgConnection, did: &str) -> Result<Rights, sqlx::Error> {
    lock_rights(conn, &[did.to_string()]).await?.pop().ok_or(sqlx::Error::RowNotFound)
}

async fn save(conn: &mut PgConnection, r: &Rights) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE member_invite_rights SET bank = $2, bank_at = $3, bank_epoch = $4 WHERE did = $1")
        .bind(&r.did)
        .bind(r.bank)
        .bind(r.bank_at)
        .bind(r.bank_epoch)
        .execute(conn)
        .await?;
    Ok(())
}

/// The `members` columns the bank reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Membership {
    pub added_at: DateTime<Utc>,
    pub first_ready_at: Option<DateTime<Utc>>,
}

/// `did`'s membership, read in the caller's transaction.
///
/// # Errors
///
/// Database errors.
pub async fn membership(conn: &mut PgConnection, did: &str) -> Result<Option<Membership>, sqlx::Error> {
    let row: Option<(DateTime<Utc>, Option<DateTime<Utc>>)> =
        sqlx::query_as("SELECT added_at, first_ready_at FROM members WHERE did = $1").bind(did).fetch_optional(conn).await?;
    Ok(row.map(|(added_at, first_ready_at)| Membership { added_at, first_ready_at }))
}

/// When inviting was first turned on, if ever.
///
/// # Errors
///
/// Database errors.
pub async fn first_enabled(conn: &mut PgConnection) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    Ok(sqlx::query_scalar::<_, Option<DateTime<Utc>>>("SELECT first_enabled_at FROM invite_instance").fetch_optional(conn).await?.flatten())
}

/// The allowance after the steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Allowance {
    pub available: i64,
    /// When the next invite arrives; `None` while the bank is full or the
    /// member earns nothing yet.
    pub next_at: Option<DateTime<Utc>>,
    pub max_unused: u32,
}

fn days(n: u32) -> Duration {
    Duration::days(i64::from(n))
}

/// Step 1 alone: a new membership starts the bank at 0.
pub fn new_membership(r: &mut Rights, m: Membership) {
    if r.bank_epoch != Some(m.added_at) {
        r.bank = 0;
        r.bank_at = None;
        r.bank_epoch = Some(m.added_at);
    }
}

/// Steps 1 to 3 for a member, at `ts`, saved to the row.
///
/// # Errors
///
/// Database errors.
pub async fn run_steps(conn: &mut PgConnection, r: &mut Rights, m: Membership, first_enabled: Option<DateTime<Utc>>, p: &InvitesConfig, ts: DateTime<Utc>) -> Result<Allowance, sqlx::Error> {
    new_membership(r, m);
    let max = i32::try_from(p.max_unused).unwrap_or(i32::MAX);
    // 2. Expired codes of this membership come back.
    let credited: Vec<String> = sqlx::query_scalar(
        "UPDATE invite_codes SET credited_at = $2 WHERE owner_did = $1 AND created_at >= $3 AND used_by IS NULL \
         AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at <= $2 RETURNING code",
    )
    .bind(&r.did)
    .bind(ts)
    .bind(r.bank_epoch)
    .fetch_all(&mut *conn)
    .await?;
    for _ in &credited {
        if r.bank < max {
            r.bank += 1;
        }
    }
    // 3. Accrual.
    let every = days(p.every_days.max(1));
    let start = match (m.first_ready_at, first_enabled) {
        (Some(ready), Some(on)) => Some(ready.max(on) + days(p.first_after_days)),
        _ => None,
    };
    if let Some(start) = start.filter(|s| ts >= *s) {
        if r.bank >= max {
            r.bank_at = Some(ts);
        } else {
            let from = match r.bank_at {
                Some(at) => at,
                None => {
                    r.bank += 1;
                    start
                }
            };
            let periods = ((ts - from).num_microseconds().unwrap_or(0) / every.num_microseconds().unwrap_or(1)).max(0);
            let periods_i32 = i32::try_from(periods).unwrap_or(i32::MAX);
            r.bank = r.bank.saturating_add(periods_i32).min(max);
            if r.bank >= max {
                r.bank_at = Some(ts);
            } else {
                r.bank_at = Some(from + every * periods_i32);
            }
        }
    }
    save(conn, r).await?;
    let next_at = if r.bank >= max || start.is_none() {
        None
    } else {
        match r.bank_at {
            None => start,
            Some(at) => Some(at + every),
        }
    };
    Ok(Allowance { available: i64::from(r.bank), next_at, max_unused: p.max_unused })
}

/// Why a member may not invite now, in the order checked; `None` when they
/// may. `disabled` reads the rights row, so the caller holds it locked.
///
/// # Errors
///
/// Database errors.
pub async fn reason(conn: &mut PgConnection, did: &str, r: &Rights, m: Membership, enabled: bool) -> Result<Option<&'static str>, sqlx::Error> {
    if !enabled {
        return Ok(Some("switch_off"));
    }
    if r.disabled_at.is_some() {
        return Ok(Some("disabled"));
    }
    if m.first_ready_at.is_none() {
        return Ok(Some("not_ready"));
    }
    if is_taken_down(conn, did).await? {
        return Ok(Some("taken_down"));
    }
    if is_umbrae_banned(conn, did).await? {
        return Ok(Some("banned"));
    }
    Ok(None)
}

/// A member's allowance and whether they may invite, as `getStatus` and the
/// admin page read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub allowance: Allowance,
    pub reason: Option<&'static str>,
    pub rights: Rights,
}

/// The allowance of `did` (the steps run, under the locks), or `None` for
/// an account that is not a member, whose rights row is read but whose bank
/// is left alone.
///
/// # Errors
///
/// Database errors.
pub async fn status(pool: &PgPool, did: &str, p: &InvitesConfig) -> Result<Result<Status, Option<Rights>>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    let Some(m) = membership(&mut tx, did).await? else {
        let rights: Option<Rights> = sqlx::query_as(
            "SELECT did, disabled_at, disabled_by, disabled_auto, bank, bank_at, bank_epoch, auto_baseline FROM member_invite_rights WHERE did = $1",
        )
        .bind(did)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(Err(rights));
    };
    let mut r = lock_one(&mut tx, did).await?;
    let ts = statement_ts(&mut tx).await?;
    let on = first_enabled(&mut tx).await?;
    let allowance = run_steps(&mut tx, &mut r, m, on, p, ts).await?;
    let reason = reason(&mut tx, did, &r, m, p.enabled).await?;
    tx.commit().await?;
    Ok(Ok(Status { allowance, reason, rights: r }))
}

/// A code made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created {
    pub code: String,
    pub expires_at: DateTime<Utc>,
}

/// Why `createCode` refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateRefusal {
    /// The switch is off.
    InvitesDisabled,
    /// The reason word: `disabled`, `not_ready`, `taken_down`, `banned`, or
    /// `not_member` when the caller stopped being a member.
    CannotInvite(&'static str),
    NoInvitesLeft,
}

/// Turn one invite of `owner` into a code: the shared DID lock (ordered
/// against a removal's exclusive one), the membership, the rights row, the
/// steps, then the insert. A collision draws again, up to 3 times; after
/// that the transaction rolls back and the bank is untouched.
///
/// # Errors
///
/// Database errors, and a fourth collision.
pub async fn create_code(pool: &PgPool, owner: &str, p: &InvitesConfig) -> Result<Result<Created, CreateRefusal>, sqlx::Error> {
    if !p.enabled {
        return Ok(Err(CreateRefusal::InvitesDisabled));
    }
    let mut tx = pool.begin().await?;
    lock_dids_shared(&mut tx, &[owner.to_string()]).await?;
    let Some(m) = membership(&mut tx, owner).await? else {
        return Ok(Err(CreateRefusal::CannotInvite("not_member")));
    };
    let mut r = lock_one(&mut tx, owner).await?;
    if let Some(word) = reason(&mut tx, owner, &r, m, p.enabled).await? {
        tx.commit().await?;
        return Ok(Err(CreateRefusal::CannotInvite(word)));
    }
    let ts = statement_ts(&mut tx).await?;
    let on = first_enabled(&mut tx).await?;
    run_steps(&mut tx, &mut r, m, on, p, ts).await?;
    if r.bank < 1 {
        tx.commit().await?;
        return Ok(Err(CreateRefusal::NoInvitesLeft));
    }
    r.bank -= 1;
    save(&mut tx, &r).await?;
    let expires_at = ts + days(p.code_days.max(1));
    let mut made = None;
    for _ in 0..3 {
        let c = code::generate();
        let inserted: Option<String> =
            sqlx::query_scalar("INSERT INTO invite_codes (code, owner_did, created_at, expires_at) VALUES ($1, $2, $3, $4) ON CONFLICT (code) DO NOTHING RETURNING code")
                .bind(&c)
                .bind(owner)
                .bind(ts)
                .bind(expires_at)
                .fetch_optional(&mut *tx)
                .await?;
        if inserted.is_some() {
            made = Some(c);
            break;
        }
    }
    let Some(code) = made else {
        return Err(sqlx::Error::Protocol("three invite codes drawn in a row were taken".to_string()));
    };
    tx.commit().await?;
    metrics::counter!(super::METRIC_CREATED).increment(1);
    Ok(Ok(Created { code, expires_at }))
}

/// Why an operator action was refused: in words for the page.
pub type Refusal = &'static str;

/// The refusal of an action that needs a member.
pub const NOT_A_MEMBER: Refusal = "That account is not a member, so it has no invites.";

/// Add `n` bonus invites to a member's bank, after step 1, past the cap if
/// need be. A non-member is refused.
///
/// # Errors
///
/// Database errors.
pub async fn grant(pool: &PgPool, did: &str, n: u32, by: &str) -> Result<Result<i32, Refusal>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    let Some(m) = membership(&mut tx, did).await? else {
        return Ok(Err(NOT_A_MEMBER));
    };
    let mut r = lock_one(&mut tx, did).await?;
    new_membership(&mut r, m);
    r.bank = r.bank.saturating_add(i32::try_from(n).unwrap_or(i32::MAX));
    save(&mut tx, &r).await?;
    events::action(&mut tx, did, "granted", Some(by), Some(&n.to_string())).await?;
    tx.commit().await?;
    Ok(Ok(r.bank))
}

/// Turn inviting off (`on` false) or on for `did`, member or not, so a
/// disable holds if they rejoin. Turning it on sets the auto-pull's
/// baseline to the current direct count. Whether it changed anything.
///
/// # Errors
///
/// Database errors.
pub async fn set_disabled(pool: &PgPool, did: &str, off: bool, by: &str) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_dids_shared(&mut tx, &[did.to_string()]).await?;
    let m = membership(&mut tx, did).await?;
    let mut r = lock_one(&mut tx, did).await?;
    if let Some(m) = m {
        new_membership(&mut r, m);
        save(&mut tx, &r).await?;
    }
    let changed = if off {
        disable_locked(&mut tx, &r, by, None).await?
    } else if r.disabled_at.is_some() {
        let direct = super::lineage::direct_count(&mut tx, did).await?;
        sqlx::query("UPDATE member_invite_rights SET disabled_at = NULL, disabled_by = NULL, disabled_auto = false, auto_baseline = $2 WHERE did = $1")
            .bind(did)
            .bind(i32::try_from(direct).unwrap_or(i32::MAX))
            .execute(&mut *tx)
            .await?;
        events::action(&mut tx, did, "enabled", Some(by), None).await?;
        true
    } else {
        false
    };
    tx.commit().await?;
    Ok(changed)
}

/// Disable a locked rights row; `detail` names the branch it was part of.
async fn disable_locked(conn: &mut PgConnection, r: &Rights, by: &str, detail: Option<&str>) -> Result<bool, sqlx::Error> {
    if r.disabled_at.is_some() {
        return Ok(false);
    }
    sqlx::query("UPDATE member_invite_rights SET disabled_at = now(), disabled_by = $2, disabled_auto = false WHERE did = $1")
        .bind(&r.did)
        .bind(by)
        .execute(&mut *conn)
        .await?;
    events::action(conn, &r.did, "disabled", Some(by), detail).await?;
    Ok(true)
}

/// Invalidate one unused code of `owner` (`code` given) or all of them.
/// The codes invalidated. A non-member is refused.
///
/// # Errors
///
/// Database errors.
pub async fn invalidate(pool: &PgPool, owner: &str, code: Option<&str>, by: &str) -> Result<Result<Vec<String>, Refusal>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_dids_shared(&mut tx, &[owner.to_string()]).await?;
    let Some(m) = membership(&mut tx, owner).await? else {
        return Ok(Err(NOT_A_MEMBER));
    };
    let mut r = lock_one(&mut tx, owner).await?;
    new_membership(&mut r, m);
    save(&mut tx, &r).await?;
    let done = invalidate_unused(&mut tx, &[owner.to_string()], code, by).await?;
    if code.is_some() && done.is_empty() {
        return Ok(Err("That code is not an unused code of this member's."));
    }
    events::action(&mut tx, owner, "invalidated", Some(by), Some(code.unwrap_or("all unused"))).await?;
    tx.commit().await?;
    Ok(Ok(done))
}

/// Invalidate the unused, unexpired codes of `owners` (one `code` of them,
/// given one): a plain update, which the code row's lock orders against a
/// redeem.
async fn invalidate_unused(conn: &mut PgConnection, owners: &[String], code: Option<&str>, by: &str) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "UPDATE invite_codes SET invalidated_at = now(), invalidated_by = $3 WHERE owner_did = ANY($1) AND ($2::text IS NULL OR code = $2) \
         AND used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL AND expires_at > now() RETURNING code",
    )
    .bind(owners)
    .bind(code)
    .bind(by)
    .fetch_all(conn)
    .await
}

/// What a branch disable did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Branch {
    /// Accounts whose inviting it turned off, the member included.
    pub accounts: usize,
    /// Codes it invalidated.
    pub codes: usize,
    /// The walk stopped at a depth of 64.
    pub cut: bool,
}

/// Turn inviting off for `root` and everyone below them in the current
/// tree, as it stands now; with `codes`, invalidate all their unused codes
/// too. One transaction: every rights row locked and disabled first, in DID
/// order, then the codes, so no code can be made after it.
///
/// # Errors
///
/// Database errors.
pub async fn disable_branch(pool: &PgPool, root: &str, codes: bool, by: &str) -> Result<Branch, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let (tree, cut) = super::lineage::current_tree(&mut tx, root).await?;
    let mut dids: Vec<String> = tree.iter().map(|n| n.did.clone()).collect();
    if !dids.iter().any(|d| d == root) {
        dids.push(root.to_string());
    }
    lock_dids_shared(&mut tx, &dids).await?;
    let rows = lock_rights(&mut tx, &dids).await?;
    let detail = format!("branch of {root}");
    for r in &rows {
        if let Some(m) = membership(&mut tx, &r.did).await? {
            let mut r2 = r.clone();
            new_membership(&mut r2, m);
            save(&mut tx, &r2).await?;
        }
        if r.did != root {
            disable_locked(&mut tx, r, by, Some(&detail)).await?;
        } else if r.disabled_at.is_none() {
            sqlx::query("UPDATE member_invite_rights SET disabled_at = now(), disabled_by = $2, disabled_auto = false WHERE did = $1")
                .bind(&r.did)
                .bind(by)
                .execute(&mut *tx)
                .await?;
        }
    }
    let invalidated = if codes { invalidate_unused(&mut tx, &dids, None, by).await?.len() } else { 0 };
    let count = dids.len();
    let mut words = count.to_string();
    if invalidated > 0 {
        words.push_str(&format!(", {invalidated} unused codes invalidated"));
    }
    events::action(&mut tx, root, "branch_disabled", Some(by), Some(&words)).await?;
    tx.commit().await?;
    Ok(Branch { accounts: count, codes: invalidated, cut })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rights(bank: i32, bank_at: Option<DateTime<Utc>>, epoch: Option<DateTime<Utc>>) -> Rights {
        Rights { did: "did:plc:x".into(), disabled_at: None, disabled_by: None, disabled_auto: false, bank, bank_at, bank_epoch: epoch, auto_baseline: 0 }
    }

    #[test]
    fn a_new_membership_starts_again() {
        let t = Utc::now();
        let mut r = rights(4, Some(t), Some(t - Duration::days(9)));
        new_membership(&mut r, Membership { added_at: t, first_ready_at: None });
        assert_eq!((r.bank, r.bank_at, r.bank_epoch), (0, None, Some(t)));
        let mut same = rights(4, Some(t), Some(t));
        new_membership(&mut same, Membership { added_at: t, first_ready_at: None });
        assert_eq!(same.bank, 4);
    }
}
