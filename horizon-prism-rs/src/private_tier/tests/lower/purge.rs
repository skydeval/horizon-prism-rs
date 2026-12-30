//! The purge of a removed member that stays in scope, with the real private
//! tier.

use std::sync::Arc;

use sqlx::PgPool;

use crate::aggregations::{PurgeKind, Purger, ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::fresh_db;

const MEMBER: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";

async fn exec(pool: &PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.expect(sql);
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
}

/// B-75: a removed member stays in S with its authored rows, so its
/// "backfilled once" fact (`last_resync_at`, which `subscribed-post`
/// needs) stays; only the repo-head state of a tracked DID goes. Once
/// it leaves S the whole row goes.
#[tokio::test]
async fn a_removed_member_in_scope_keeps_last_resync_at() {
    let Some(db) = fresh_db("purge_member_removed_sync_state").await else {
        return;
    };
    let p = &db.pool;
    exec(p, "INSERT INTO scope_dids (did, reasons) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 1)").await;
    exec(p, "INSERT INTO members (did, source, ready_at) VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'admin', now())").await;
    exec(
        p,
        "INSERT INTO sync_state (did, applied_rev, head_rev, head_checked_at, last_resync_at) \
         VALUES ('did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', '3kaaaaaaaaaaa', '3kaaaaaaaaaaa', now(), now())",
    )
    .await;
    let mut sets = ScopeSets::default();
    sets.members.insert(MEMBER.into());
    sets.scope.insert(MEMBER.into());
    let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10);
    let purger = Purger::new(p.clone(), scope, Arc::new(KryphocronPrivateTier));

    purger.purge(MEMBER, PurgeKind::MemberRemoved).await.expect("member removed");
    assert_eq!(
        count(
            p,
            "SELECT count(*) FROM sync_state WHERE last_resync_at IS NOT NULL AND applied_rev IS NULL \
             AND head_rev IS NULL AND head_checked_at IS NULL",
        )
        .await,
        1
    );

    purger.purge(MEMBER, PurgeKind::OutOfScope).await.expect("out of scope");
    assert_eq!(count(p, "SELECT count(*) FROM sync_state").await, 0);
    db.drop_db().await;
}
