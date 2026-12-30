//! Member invites: the allowance's edges, codes, redeems and their races,
//! lineage and its walks, sanctions and the automatic pull.

use std::sync::Arc;

use chrono::{DateTime, Duration, TimeZone, Utc};
use sqlx::PgPool;

use crate::invites::bank::{self, CreateRefusal, Membership};
use crate::invites::*;
use crate::aggregations::ScopeState;
use crate::private_contract::PrivateTier;
use crate::subscriptions::references::Budget;
use crate::config::live::LiveSettings;
use crate::aggregations::membership::add_member;
use crate::aggregations::purge::RemovalContext;
use crate::aggregations::{MarkerGuard, PurgeKind, Purger, ScopeSets};
use crate::config::{InvitesConfig, ScopePolicy};
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::fresh_db;

const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "did:plc:cccccccccccccccccccccccc";
const D: &str = "did:plc:dddddddddddddddddddddddd";
const BUDGET: Budget = Budget { max_references: 25, max_owners: 10 };

fn on() -> InvitesConfig {
    InvitesConfig { enabled: true, ..InvitesConfig::default() }
}

struct T {
    pool: PgPool,
    scope: ScopeState,
    private: Arc<dyn PrivateTier>,
    purger: Purger,
    live: LiveSettings,
}

impl T {
    fn new(pool: &PgPool) -> Self {
        let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000);
        let private: Arc<dyn PrivateTier> = Arc::new(KryphocronPrivateTier);
        let live = LiveSettings::default();
        live.update(|v| v.invites = on());
        let purger = Purger::new(pool.clone(), scope.clone(), Arc::clone(&private)).with_live(live.clone());
        Self { pool: pool.clone(), scope, private, purger, live }
    }

    fn p(&self) -> InvitesConfig {
        self.live.load().invites
    }

    async fn exec(&self, sql: &str) {
        sqlx::query(sql).execute(&self.pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A member, ready since `days` ago.
    async fn member(&self, did: &str, days: i64) {
        add_member(&self.pool, &self.scope, &self.private, did, "admin", BUDGET).await.expect("add");
        self.ready(did, days).await;
    }

    async fn ready(&self, did: &str, days: i64) {
        sqlx::query("UPDATE members SET first_ready_at = now() - make_interval(days => $2), ready_at = now() WHERE did = $1")
            .bind(did)
            .bind(i32::try_from(days).expect("days"))
            .execute(&self.pool)
            .await
            .expect("ready");
    }

    async fn switch_on(&self, days: i64) {
        sqlx::query("UPDATE invite_instance SET first_enabled_at = now() - make_interval(days => $1)")
            .bind(i32::try_from(days).expect("days"))
            .execute(&self.pool)
            .await
            .expect("switch");
    }

    /// One code of `owner`, from a bonus invite.
    async fn code(&self, owner: &str) -> String {
        bank::grant(&self.pool, owner, 1, "cli").await.expect("grant").expect("member");
        bank::create_code(&self.pool, owner, &self.p()).await.expect("create").expect("created").code
    }

    async fn redeem(&self, did: &str, code: &str) -> Redeemed {
        admit_redeemer(&self.pool, &self.scope, &self.private, BUDGET, &self.live.load(), did, code).await.expect("redeem")
    }

    /// `owner` invites `did`, who joins.
    async fn invited(&self, owner: &str, did: &str) -> String {
        let code = self.code(owner).await;
        assert_eq!(self.redeem(did, &code).await, Redeemed::Joined);
        self.ready(did, 0).await;
        code
    }

    async fn remove(&self, did: &str, ctx: &RemovalContext) {
        self.purger.marker_with(did, PurgeKind::MemberRemoved, &MarkerGuard::None, ctx).await.expect("marker");
        self.purger.run_batches(did, PurgeKind::MemberRemoved).await.expect("batches");
        self.purger.end(did).await.expect("end");
    }

    async fn direct(&self, did: &str) -> i64 {
        lineage::direct_count(&mut self.pool.acquire().await.expect("conn"), did).await.expect("count")
    }

    async fn code_state(&self, code: &str) -> (Option<String>, bool, bool) {
        sqlx::query_as("SELECT used_by, invalidated_at IS NOT NULL, credited_at IS NOT NULL FROM invite_codes WHERE code = $1")
            .bind(code)
            .fetch_one(&self.pool)
            .await
            .expect("code")
    }
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).single().expect("time")
}

fn d(n: i64) -> Duration {
    Duration::days(n)
}

/// The allowance's table, step by step at fixed times: first invite, the
/// cap, accrual, creating, settings changes, expired codes given back
/// below and at the cap, bonuses above the cap, the switch-on floor and a
/// new membership.
#[tokio::test]
async fn allowance_edges() {
    let Some(db) = fresh_db("invites_allowance_edges").await else {
        return;
    };
    let t = T::new(&db.pool);
    let p = on();
    let mut conn = db.pool.acquire().await.expect("conn");
    let ts = t0();

    // Joined 10 days ago, ready at once, switch on since before.
    let m = Membership { added_at: ts - d(10), first_ready_at: Some(ts - d(10)) };
    let mut r = bank::lock_one(&mut conn, A).await.expect("rights");
    let a = bank::run_steps(&mut conn, &mut r, m, Some(ts - d(100)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, Some(ts - d(10) + d(14))));

    // Ready exactly 14 days ago.
    let m = Membership { added_at: ts - d(20), first_ready_at: Some(ts - d(14)) };
    let mut r = bank::lock_one(&mut conn, B).await.expect("rights");
    let a = bank::run_steps(&mut conn, &mut r, m, Some(ts - d(100)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (1, Some(ts + d(7))));

    // Ready a year ago, switch on for a year: full, nothing next.
    let year = Membership { added_at: ts - d(366), first_ready_at: Some(ts - d(365)) };
    let mut r = bank::lock_one(&mut conn, C).await.expect("rights");
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (5, None));

    // Creating five in a row: none left, a sixth refused, the next in 7
    // days from the first credit at the cap.
    for _ in 0..5 {
        bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts).await.expect("steps");
        r.bank -= 1;
    }
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, Some(ts + d(7))));
    let later = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts + d(7)).await.expect("steps");
    assert_eq!(later.available, 1, "seven days later");
    // every_days 7 → 1: at most the days since the last credit, capped.
    let daily = InvitesConfig { every_days: 1, ..p };
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &daily, ts + d(9)).await.expect("steps");
    assert_eq!(a.available, 3);
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &daily, ts + d(400)).await.expect("steps");
    assert_eq!(a.available, 5);

    // Switch first turned on today: nothing back-dated.
    let mut r = bank::lock_one(&mut conn, D).await.expect("rights");
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, Some(ts + d(14))));
    // Switch never turned on.
    let mut r = bank::lock_one(&mut conn, "did:plc:never00000000000000000").await.expect("rights");
    let a = bank::run_steps(&mut conn, &mut r, year, None, &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, None));
    // Never ready.
    let unready = Membership { added_at: ts - d(30), first_ready_at: None };
    let a = bank::run_steps(&mut conn, &mut r, unready, Some(ts - d(365)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, None));

    // Expired codes come back: at 4 to 5; at 5 used up, marked credited.
    let owner = "did:plc:expired0000000000000000";
    let mut r = bank::lock_one(&mut conn, owner).await.expect("rights");
    bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts).await.expect("steps");
    r.bank = 4;
    for c in ["EXPIRED00001", "EXPIRED00002"] {
        sqlx::query("INSERT INTO invite_codes (code, owner_did, created_at, expires_at) VALUES ($1, $2, $3, $4)")
            .bind(c)
            .bind(owner)
            .bind(ts - d(40))
            .bind(ts - d(10))
            .execute(&mut *conn)
            .await
            .expect("code");
    }
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts).await.expect("steps");
    assert_eq!(a.available, 5, "one adds up to the cap, the other is used up");
    assert_eq!(t.count("SELECT count(*) FROM invite_codes WHERE credited_at IS NOT NULL").await, 2);

    // A bonus of 3 at 5: 8, and no accrual until below 5.
    r.bank += 3;
    let a = bank::run_steps(&mut conn, &mut r, year, Some(ts - d(365)), &p, ts + d(30)).await.expect("steps");
    assert_eq!((a.available, a.next_at), (8, None));

    // A new membership starts at 0, its clock from its own readiness.
    let again = Membership { added_at: ts - d(1), first_ready_at: Some(ts - d(1)) };
    let a = bank::run_steps(&mut conn, &mut r, again, Some(ts - d(365)), &p, ts).await.expect("steps");
    assert_eq!((a.available, a.next_at), (0, Some(ts - d(1) + d(14))));
    drop(conn);
    db.drop_db().await;
}

/// The whole status through the locks, the reasons in order, a bonus
/// granted after a rejoin surviving the next read, and the view of a
/// removed account: not a member, disable works, grant refused.
#[tokio::test]
async fn status_reasons_rejoin_and_removed_accounts() {
    let Some(db) = fresh_db("invites_status_reasons").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.switch_on(400).await;
    add_member(&t.pool, &t.scope, &t.private, A, "admin", BUDGET).await.expect("add");
    let s = bank::status(&t.pool, A, &t.p()).await.expect("status").expect("member");
    assert_eq!((s.allowance.available, s.allowance.next_at, s.reason), (0, None, Some("not_ready")));
    t.ready(A, 365).await;
    let s = bank::status(&t.pool, A, &t.p()).await.expect("status").expect("member");
    assert_eq!((s.allowance.available, s.reason), (5, None));
    let off = InvitesConfig { enabled: false, ..t.p() };
    assert_eq!(bank::status(&t.pool, A, &off).await.expect("status").expect("member").reason, Some("switch_off"));
    t.exec(&format!("INSERT INTO takedowns (subject, state) VALUES ('{A}', 'restoring')")).await;
    assert_eq!(bank::status(&t.pool, A, &t.p()).await.expect("status").expect("member").reason, Some("taken_down"));
    assert_eq!(bank::create_code(&t.pool, A, &t.p()).await.expect("create"), Err(CreateRefusal::CannotInvite("taken_down")));
    t.exec("DELETE FROM takedowns").await;
    t.exec(&format!("INSERT INTO umbrae_bans (did, banned_by) VALUES ('{A}', 'cli')")).await;
    assert_eq!(bank::status(&t.pool, A, &t.p()).await.expect("status").expect("member").reason, Some("banned"));
    t.exec("DELETE FROM umbrae_bans").await;
    assert!(bank::set_disabled(&t.pool, A, true, "cli").await.expect("disable"));
    assert_eq!(bank::create_code(&t.pool, A, &t.p()).await.expect("create"), Err(CreateRefusal::CannotInvite("disabled")));
    assert!(bank::set_disabled(&t.pool, A, false, "cli").await.expect("enable"));
    assert_eq!(bank::create_code(&t.pool, A, &off).await.expect("create"), Err(CreateRefusal::InvitesDisabled));

    // Removed: not a member; disable holds; grant and codes refused.
    t.remove(A, &RemovalContext::removed(Some("cli"))).await;
    assert!(bank::status(&t.pool, A, &t.p()).await.expect("status").is_err(), "not a member");
    assert!(bank::set_disabled(&t.pool, A, true, "cli").await.expect("disable"));
    assert_eq!(bank::grant(&t.pool, A, 2, "cli").await.expect("grant"), Err(bank::NOT_A_MEMBER));
    assert_eq!(bank::invalidate(&t.pool, A, None, "cli").await.expect("invalidate"), Err(bank::NOT_A_MEMBER));
    // Rejoined: still disabled; the bank starts again; a bonus granted
    // before any read survives the next one.
    t.member(A, 0).await;
    assert_eq!(bank::grant(&t.pool, A, 2, "cli").await.expect("grant"), Ok(2));
    let s = bank::status(&t.pool, A, &t.p()).await.expect("status").expect("member");
    assert_eq!((s.allowance.available, s.reason), (2, Some("disabled")));
    db.drop_db().await;
}

/// Two `createCode` calls at a bank of 1: one code, one refusal. A
/// removal racing `createCode`: no unused code outlives the removal.
#[tokio::test]
async fn create_code_races() {
    let Some(db) = fresh_db("invites_create_races").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    bank::grant(&t.pool, A, 1, "cli").await.expect("grant").expect("member");
    let p = t.p();
    let (x, y) = tokio::join!(bank::create_code(&t.pool, A, &p), bank::create_code(&t.pool, A, &p));
    let mut results = [x.expect("x"), y.expect("y")];
    results.sort_by_key(Result::is_ok);
    assert_eq!(results[0], Err(CreateRefusal::NoInvitesLeft));
    assert!(results[1].is_ok());
    assert_eq!(t.count("SELECT count(*) FROM invite_codes").await, 1);

    for i in 0..8 {
        let owner = format!("did:plc:racer{i:019}");
        t.member(&owner, 1).await;
        bank::grant(&t.pool, &owner, 1, "cli").await.expect("grant").expect("member");
        let ctx = RemovalContext::removed(Some("cli"));
        let (made, _) = tokio::join!(bank::create_code(&t.pool, &owner, &p), t.purger.marker_with(&owner, PurgeKind::MemberRemoved, &MarkerGuard::None, &ctx));
        made.expect("create").ok();
        let open = t.count(&format!("SELECT count(*) FROM invite_codes WHERE owner_did = '{owner}' AND invalidated_at IS NULL AND used_by IS NULL")).await;
        assert_eq!(open, 0, "{owner}");
    }
    db.drop_db().await;
}

/// Many redeems of one code: one new member, one lineage row. A redeem
/// against an invalidate: the code ends used or invalidated, never both.
#[tokio::test]
async fn redeem_races() {
    let Some(db) = fresh_db("invites_redeem_races").await else {
        return;
    };
    let t = Arc::new(T::new(&db.pool));
    t.member(A, 1).await;
    let code = t.code(A).await;
    let mut tasks = Vec::new();
    for i in 0..8 {
        let (t, code) = (Arc::clone(&t), code.clone());
        tasks.push(tokio::spawn(async move { t.redeem(&format!("did:plc:redeemer{i:016}"), &code).await }));
    }
    let mut joined = 0;
    for task in tasks {
        match task.await.expect("task") {
            Redeemed::Joined => joined += 1,
            other => assert_eq!(other, Redeemed::CodeUsed),
        }
    }
    assert_eq!(joined, 1);
    assert_eq!(t.count("SELECT count(*) FROM member_invites").await, 1);
    assert_eq!(t.count("SELECT count(*) FROM members WHERE source = 'invite'").await, 1);

    for i in 0..6 {
        let code = t.code(A).await;
        let did = format!("did:plc:against{i:017}");
        let (r, inv) = tokio::join!(t.redeem(&did, &code), bank::invalidate(&t.pool, A, Some(&code), "cli"));
        let (used, invalidated, _) = t.code_state(&code).await;
        assert!(used.is_some() != invalidated, "{r:?} {inv:?}");
        assert_eq!(r == Redeemed::Joined, used.is_some());
    }
    db.drop_db().await;
}

/// A redeem and an auto-join at `max_members - 1`, together: exactly one
/// new member, both counted under the write guard.
#[tokio::test]
async fn redeem_and_auto_join_at_the_cap() {
    let Some(db) = fresh_db("invites_cap_race").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    let code = t.code(A).await;
    let mut live = (*t.live.load()).clone();
    live.max_members = 2;
    let mut hook = crate::aggregations::membership::Bounds { max_members: 2, per_hour: 50 };
    let (redeemed, joined) = tokio::join!(
        admit_redeemer(&t.pool, &t.scope, &t.private, BUDGET, &live, B, &code),
        crate::aggregations::membership::add_member_with(&t.pool, &t.scope, &t.private, C, "auto_enroll", BUDGET, Some(&mut hook)),
    );
    let (redeemed, joined) = (redeemed.expect("redeem"), joined.expect("join"));
    let added = matches!(joined, crate::aggregations::membership::AddOutcome::Added { .. });
    assert!((redeemed == Redeemed::Joined) != added, "{redeemed:?} {joined:?}");
    assert_eq!(t.count("SELECT count(*) FROM members").await, 2);
    if !added {
        assert_eq!(joined, crate::aggregations::membership::AddOutcome::Refused(crate::aggregations::membership::AdmissionRefusal::Full));
    } else {
        assert_eq!(redeemed, Redeemed::Full);
        assert_eq!(t.code_state(&code).await, (None, false, false), "the code stays unused");
    }
    db.drop_db().await;
}

/// A redeem waiting on the code while a credit commits ends refused: the
/// code is credited, not used, never both.
#[tokio::test]
async fn redeem_against_a_credit() {
    let Some(db) = fresh_db("invites_redeem_credit").await else {
        return;
    };
    let t = Arc::new(T::new(&db.pool));
    t.member(A, 1).await;
    let code = t.code(A).await;
    let mut credit = t.pool.begin().await.expect("tx");
    sqlx::query("UPDATE invite_codes SET credited_at = now() WHERE code = $1 AND used_by IS NULL AND credited_at IS NULL")
        .bind(&code)
        .execute(&mut *credit)
        .await
        .expect("credit");
    let redeem = {
        let (t, code) = (Arc::clone(&t), code.clone());
        tokio::spawn(async move { t.redeem(B, &code).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    credit.commit().await.expect("commit");
    assert_eq!(redeem.await.expect("task"), Redeemed::CodeExpired);
    assert_eq!(t.code_state(&code).await, (None, false, true));
    db.drop_db().await;
}

/// Every refusal leaves the code unused: the switch, a taken-down or
/// banned redeemer, a full membership, the hourly limits, an owner taken
/// down, a denied redeemer, an existing member; then it still works.
#[tokio::test]
async fn refusals_leave_the_code_unused() {
    let Some(db) = fresh_db("invites_refusals").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    let code = t.code(A).await;
    let unused = (None, false, false);
    let mut live = (*t.live.load()).clone();

    live.invites.enabled = false;
    assert_eq!(admit_redeemer(&t.pool, &t.scope, &t.private, BUDGET, &live, B, &code).await.expect("r"), Redeemed::InvitesDisabled);
    live.invites.enabled = true;
    t.exec(&format!("INSERT INTO takedowns (subject, state) VALUES ('{B}', 'removing')")).await;
    assert_eq!(t.redeem(B, &code).await, Redeemed::NotEligible);
    t.exec("DELETE FROM takedowns").await;
    t.exec(&format!("INSERT INTO umbrae_bans (did, banned_by) VALUES ('{B}', 'cli')")).await;
    assert_eq!(t.redeem(B, &code).await, Redeemed::NotEligible);
    t.exec("DELETE FROM umbrae_bans").await;
    live.max_members = 1;
    assert_eq!(admit_redeemer(&t.pool, &t.scope, &t.private, BUDGET, &live, B, &code).await.expect("r"), Redeemed::Full);
    live.max_members = 1000;
    live.max_auto_enroll_per_hour = 0;
    assert_eq!(admit_redeemer(&t.pool, &t.scope, &t.private, BUDGET, &live, B, &code).await.expect("r"), Redeemed::RateLimitExceeded);
    live.max_auto_enroll_per_hour = 50;
    t.exec("UPDATE members SET source = 'invite'").await;
    live.invites.max_per_hour = 1;
    assert_eq!(admit_redeemer(&t.pool, &t.scope, &t.private, BUDGET, &live, B, &code).await.expect("r"), Redeemed::RateLimitExceeded);
    t.exec("UPDATE members SET source = 'admin'").await;
    t.exec(&format!("INSERT INTO takedowns (subject, state) VALUES ('{A}', 'active')")).await;
    assert_eq!(t.redeem(B, &code).await, Redeemed::InviterUnavailable);
    assert_eq!(Redeemed::InviterUnavailable.error(), Some("InvalidCode"), "the owner's state stays private");
    t.exec("DELETE FROM takedowns").await;
    t.exec(&format!("INSERT INTO member_denials (did, denied_by) VALUES ('{B}', 'cli')")).await;
    assert_eq!(t.redeem(B, &code).await, Redeemed::NotEligible);
    t.exec("DELETE FROM member_denials").await;
    assert_eq!(t.redeem(A, &code).await, Redeemed::AlreadyMember);
    assert_eq!(t.code_state(&code).await, unused);
    assert_eq!(t.count("SELECT count(*) FROM members").await, 1);
    // Stage 1 says the same without a lock.
    assert_eq!(precheck(&t.pool, A, &code, true).await.expect("pre"), Err(Redeemed::AlreadyMember));
    assert_eq!(precheck(&t.pool, B, "nope", true).await.expect("pre"), Err(Redeemed::InvalidCode));
    assert_eq!(precheck(&t.pool, B, "ZZZZ-ZZZZ-ZZZZ", true).await.expect("pre"), Err(Redeemed::InvalidCode));
    assert_eq!(precheck(&t.pool, B, &code::shown(&code).to_lowercase(), true).await.expect("pre"), Ok(code.clone()));
    assert_eq!(precheck(&t.pool, B, &code, false).await.expect("pre"), Err(Redeemed::InvitesDisabled));
    // And it still works.
    assert_eq!(t.redeem(B, &code).await, Redeemed::Joined);
    assert_eq!(precheck(&t.pool, C, &code, true).await.expect("pre"), Err(Redeemed::CodeUsed));
    let row: (String, String, Option<DateTime<Utc>>) =
        sqlx::query_as("SELECT did, invited_by, ended_at FROM member_invites").fetch_one(&t.pool).await.expect("lineage");
    assert_eq!(row, (B.to_string(), A.to_string(), None));
    let source: String = sqlx::query_scalar("SELECT source FROM members WHERE did = $1").bind(B).fetch_one(&t.pool).await.expect("source");
    assert_eq!(source, "invite");
    db.drop_db().await;
}

/// Leaving ends the stretch: a removal (a sanction) counts against the
/// inviter, a removal marked not a sanction does not; after a rejoin by an
/// operator's add, a takedown charges nobody; a rejoin by a code charges
/// the new inviter. Removal invalidates the leaver's unused codes.
#[tokio::test]
async fn stretches_and_sanctions() {
    let Some(db) = fresh_db("invites_stretches").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    t.member(C, 1).await;
    t.invited(A, B).await;
    let spare = t.code(B).await;
    t.remove(B, &RemovalContext::not_sanction(Some("cli"))).await;
    assert_eq!(t.direct(A).await, 0, "not a sanction");
    assert_eq!(t.code_state(&spare).await, (None, true, false), "the leaver's code is invalidated");
    assert_eq!(t.count("SELECT count(*) FROM member_invite_actions WHERE kind = 'removed_not_sanction'").await, 1);
    assert_eq!(t.count("SELECT count(*) FROM member_invites WHERE ended_at IS NOT NULL").await, 1);
    // Back by an operator's add: a takedown counts against nobody.
    t.member(B, 0).await;
    let mut tx = t.pool.begin().await.expect("tx");
    events::sanction(&mut tx, B, "taken_down", None, 0).await.expect("sanction");
    tx.commit().await.expect("commit");
    assert_eq!(t.direct(A).await, 0, "after the stretch");
    assert_eq!(t.count("SELECT count(*) FROM member_invite_events WHERE kind = 'taken_down'").await, 1, "recorded all the same");
    t.remove(B, &RemovalContext::removed(Some("cli"))).await;
    assert_eq!(t.direct(A).await, 0, "a removal after a rejoin by add");
    // Back by C's code: a removal counts against C.
    t.invited(C, B).await;
    t.remove(B, &RemovalContext::removed(Some("cli"))).await;
    assert_eq!((t.direct(A).await, t.direct(C).await), (0, 1));
    // A deny of an account that already left counts against nobody.
    t.purger.marker_guarded(B, PurgeKind::MemberRemoved, &MarkerGuard::Deny(crate::aggregations::membership::Denial { did: B.into(), reason: None, denied_by: "cli".into() })).await.expect("deny");
    assert_eq!(t.count("SELECT count(*) FROM member_invite_events WHERE kind = 'denied'").await, 1);
    assert_eq!((t.direct(A).await, t.direct(C).await), (0, 1));
    db.drop_db().await;
}

/// Inside the stretch, a takedown counts; the automatic pull turns the
/// inviter off at the threshold as `system:invites.auto`, in the audit
/// and the actions log; turning it back on sets the baseline.
#[tokio::test]
async fn auto_pull_and_its_actor() {
    let Some(db) = fresh_db("invites_auto_pull").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.live.update(|v| v.invites.auto_disable_after = 2);
    t.member(A, 1).await;
    t.invited(A, B).await;
    t.invited(A, C).await;
    t.remove(B, &RemovalContext::removed(Some("cli"))).await;
    let disabled = |t: &T| {
        let pool = t.pool.clone();
        async move {
            sqlx::query_as::<_, (bool, bool)>("SELECT disabled_at IS NOT NULL, disabled_auto FROM member_invite_rights WHERE did = $1")
                .bind(A)
                .fetch_one(&pool)
                .await
                .expect("rights")
        }
    };
    assert_eq!(disabled(&t).await, (false, false), "one of two");
    let mut tx = t.pool.begin().await.expect("tx");
    events::sanction(&mut tx, C, "taken_down", None, 2).await.expect("sanction");
    tx.commit().await.expect("commit");
    assert_eq!(disabled(&t).await, (true, true), "pulled");
    let by: Option<String> = sqlx::query_scalar("SELECT requested_by FROM admin_commands WHERE command = 'invites disable'").fetch_one(&t.pool).await.expect("audit");
    assert_eq!(by.as_deref(), Some(SYSTEM_AUTO));
    assert_eq!(t.count("SELECT count(*) FROM member_invite_actions WHERE kind = 'auto_disabled'").await, 1);
    // On again: the baseline is 2, so a third is needed before the next pull.
    assert!(bank::set_disabled(&t.pool, A, false, "cli").await.expect("enable"));
    let baseline: i32 = sqlx::query_scalar("SELECT auto_baseline FROM member_invite_rights WHERE did = $1").bind(A).fetch_one(&t.pool).await.expect("baseline");
    assert_eq!(baseline, 2);
    db.drop_db().await;
}

/// The walks: the current tree breaks at a removed account, the history
/// tree keeps it; a cycle (A removed, back with C's code) ends the walk at
/// the repeat; the branch count counts below.
#[tokio::test]
async fn walks_are_cycle_safe() {
    let Some(db) = fresh_db("invites_walks").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    t.invited(A, B).await;
    t.invited(B, C).await;
    let mut conn = t.pool.acquire().await.expect("conn");
    let dids = |nodes: Vec<lineage::Node>| nodes.into_iter().map(|n| n.did).collect::<Vec<_>>();
    assert_eq!(dids(lineage::current_tree(&mut conn, A).await.expect("walk").0), [A, B, C]);
    drop(conn);
    t.remove(A, &RemovalContext::removed(Some("cli"))).await;
    t.invited(C, A).await;
    let mut conn = t.pool.acquire().await.expect("conn");
    let (current, cut) = lineage::current_tree(&mut conn, C).await.expect("walk");
    assert_eq!((dids(current), cut), (vec![C.to_string(), A.to_string(), B.to_string()], false));
    let (history, _) = lineage::history_tree(&mut conn, A).await.expect("walk");
    assert_eq!(dids(history), [A, B, C]);
    // B removed: out of A's current tree, still in its history tree.
    drop(conn);
    t.remove(B, &RemovalContext::removed(Some("cli"))).await;
    let mut conn = t.pool.acquire().await.expect("conn");
    assert_eq!(dids(lineage::current_tree(&mut conn, A).await.expect("walk").0), [A]);
    assert_eq!(dids(lineage::history_tree(&mut conn, A).await.expect("walk").0), [A, B, C]);
    // B's removal is a sanction against A (direct 1); A's removal earlier
    // counts against nobody, as A had no inviter then.
    assert_eq!(lineage::direct_count(&mut conn, A).await.expect("count"), 1);
    assert_eq!(lineage::branch_count(&mut conn, C).await.expect("count"), 1, "B, invited by A, below C");
    drop(conn);
    db.drop_db().await;
}

/// A removal of B and a branch disable from B's inviter A, started
/// together, both complete; the branch disable writes one action for the
/// member and one for each other account.
#[tokio::test]
async fn removal_and_branch_disable_both_complete() {
    let Some(db) = fresh_db("invites_branch_race").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    t.invited(A, B).await;
    t.invited(B, C).await;
    let ctx = RemovalContext::removed(Some("cli"));
    let both = async { tokio::join!(t.purger.marker_with(B, PurgeKind::MemberRemoved, &MarkerGuard::None, &ctx), bank::disable_branch(&t.pool, A, true, "cli")) };
    let (removed, branch) = tokio::time::timeout(std::time::Duration::from_secs(20), both).await.expect("no deadlock");
    removed.expect("removal");
    let branch = branch.expect("branch");
    assert!(!branch.cut);
    assert_eq!(t.count(&format!("SELECT count(*) FROM member_invite_actions WHERE kind = 'branch_disabled' AND did = '{A}'")).await, 1);
    assert_eq!(t.count(&format!("SELECT count(*) FROM member_invite_actions WHERE kind = 'disabled' AND detail = 'branch of {A}'")).await, i64::try_from(branch.accounts - 1).expect("n"));
    assert_eq!(t.count(&format!("SELECT count(*) FROM member_invite_rights WHERE did = '{A}' AND disabled_at IS NOT NULL")).await, 1);
    db.drop_db().await;
}

/// A branch disable from a removed account: its invitees who are still
/// members are turned off, and it is too, though it holds no membership.
#[tokio::test]
async fn branch_disable_from_a_removed_account() {
    let Some(db) = fresh_db("invites_branch_removed").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    t.invited(A, B).await;
    t.invited(B, C).await;
    t.remove(A, &RemovalContext::removed(Some("cli"))).await;
    let branch = bank::disable_branch(&t.pool, A, true, "cli").await.expect("branch");
    assert_eq!(branch.accounts, 3, "A, B and C");
    assert_eq!(t.count(&format!("SELECT count(*) FROM member_invite_rights WHERE did IN ('{A}','{B}','{C}') AND disabled_at IS NOT NULL")).await, 3);
    assert_eq!(t.count(&format!("SELECT count(*) FROM members WHERE did = '{A}'")).await, 0, "A stays removed");
    db.drop_db().await;
}

/// An account deleting itself: its handle leaves its rows, both sides are
/// marked deleted, the edges stay; no sanction is recorded.
#[tokio::test]
async fn deletion_scrubs_lineage() {
    let Some(db) = fresh_db("invites_deletion").await else {
        return;
    };
    let t = T::new(&db.pool);
    t.member(A, 1).await;
    t.invited(A, B).await;
    t.exec(&format!("UPDATE member_invites SET handle_at_redeem = 'b.example' WHERE did = '{B}'")).await;
    t.purger.purge(B, PurgeKind::AccountDeleted).await.expect("purge");
    let row: (Option<String>, bool, Option<DateTime<Utc>>) =
        sqlx::query_as("SELECT handle_at_redeem, account_deleted_at IS NOT NULL, ended_at FROM member_invites WHERE did = $1").bind(B).fetch_one(&t.pool).await.expect("row");
    assert_eq!((row.0, row.1, row.2.is_some()), (None, true, true));
    assert_eq!(t.count("SELECT count(*) FROM member_invite_events").await, 0);
    t.purger.purge(A, PurgeKind::AccountDeleted).await.expect("purge");
    assert_eq!(t.count("SELECT count(*) FROM member_invites WHERE inviter_deleted_at IS NOT NULL").await, 1);
    db.drop_db().await;
}

/// The first switch-on is recorded once; later ones keep it.
#[tokio::test]
async fn switch_on_is_recorded_once() {
    let Some(db) = fresh_db("invites_switch_on").await else {
        return;
    };
    let mut conn = db.pool.acquire().await.expect("conn");
    assert_eq!(bank::first_enabled(&mut conn).await.expect("read"), None);
    note_switch_on(&mut conn, false).await.expect("off");
    assert_eq!(bank::first_enabled(&mut conn).await.expect("read"), None);
    sqlx::query("UPDATE invite_instance SET first_enabled_at = now() - interval '3 days'").execute(&mut *conn).await.expect("set");
    let first = bank::first_enabled(&mut conn).await.expect("read");
    note_switch_on(&mut conn, true).await.expect("on");
    assert_eq!(bank::first_enabled(&mut conn).await.expect("read"), first);
    drop(conn);
    db.drop_db().await;
}
