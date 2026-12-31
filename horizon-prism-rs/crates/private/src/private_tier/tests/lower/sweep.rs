//! The scope sweep over private rows.

use std::sync::Arc;

use crate::aggregations::policy::REASON_INTERACTED;
use crate::aggregations::rebuild::sweep_testing::*;
use crate::config::ScopePolicy;
use crate::private_contract::test_rows;
use crate::private_tier::KryphocronPrivateTier;

/// T-R7: a candidate under another kind of purge is skipped at once and
/// purged by the next sweep; a half-done `out_of_scope` purge is finished.
#[tokio::test]
async fn busy_candidates_are_skipped_and_stuck_purges_finished() {
    let Some(t) = setup("sweep_busy", ScopePolicy::MembersAndOneHop, 10, Arc::new(KryphocronPrivateTier)).await else {
        return;
    };
    t.row(D, REASON_INTERACTED).await;
    t.exec(&format!("INSERT INTO purging_dids (did, kind) VALUES ('{D}', 'member_removed')")).await;
    // E's out_of_scope marker committed (its row gone), its batches did not.
    t.exec(&format!("INSERT INTO purging_dids (did, kind) VALUES ('{E}', 'out_of_scope')")).await;
    test_rows::insert_post(t.p(), E, "3k", None).await;
    let r = t.rebuild.sweep(false).await.expect("sweep");
    assert_eq!(r.skipped.get("busy"), Some(&1), "{r:?}");
    assert_eq!(r.purged, 1, "the stuck purge is finished: {r:?}");
    assert!(t.in_table(D).await);
    let left: Vec<String> = sqlx::query_scalar("SELECT did FROM purging_dids").fetch_all(t.p()).await.expect("purging");
    assert_eq!(left, [D]);
    assert!(test_rows::post_rkeys(t.p()).await.is_empty());
    t.exec("DELETE FROM purging_dids").await;
    let r = t.rebuild.sweep(false).await.expect("sweep");
    assert_eq!(r.purged, 1, "{r:?}");
    assert!(!t.in_table(D).await);
    t.db.drop_db().await;
}

/// T-R11: a non-member candidate's private post goes, its private reply to
/// a member stays (class M); a member's private rows are never touched.
#[tokio::test]
async fn the_sweep_purges_private_rows_as_out_of_scope_does() {
    let Some(t) = setup("sweep_private", ScopePolicy::MembersAndOneHop, 10, Arc::new(KryphocronPrivateTier)).await else {
        return;
    };
    t.row(N, REASON_INTERACTED).await;
    let member_post = format!("at://{M}/app.bsky.feed.post/1");
    for (author, rkey, parent) in [(N, "3kpost", None), (N, "3kreply", Some(member_post.as_str())), (M, "3kmine", None)] {
        test_rows::insert_post(t.p(), author, rkey, parent).await;
    }
    let r = t.rebuild.sweep(false).await.expect("sweep");
    assert_eq!(r.purged, 1, "{r:?}");
    assert_eq!(test_rows::post_rkeys(t.p()).await, ["3kmine", "3kreply"]);
    t.db.drop_db().await;
}
