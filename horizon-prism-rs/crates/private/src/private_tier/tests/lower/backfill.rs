//! A backfill's `private` job, with the real private tier.

use std::sync::Arc;

use serde_json::json;

use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::{BackfillConfig, ScopePolicy};
use crate::firehose::backfill::testing::{FakeSource, rec};
use crate::firehose::backfill::{Backfill, JobOutcome};
use crate::firehose::classifier::{NSID_POST_PRIVATE, NSID_THREADGATE};
use crate::firehose::jobs::{self, Depth};
use crate::firehose::writer::Writer;
use crate::private_contract::PrivateTier;
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::fresh_db;

const DID: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";

/// Private posting T-9 (§4.4): a `private` job lists the gates after
/// `postPrivate`, and keeps those of the private posts listed in the run
/// and of those already stored; a gate of a post it knows nothing of is
/// not kept.
#[tokio::test]
async fn the_private_plan_keeps_gates_of_postprivate_records() {
    let Some(db) = fresh_db("backfill_private_gates").await else {
        return;
    };
    let p = &db.pool;
    let private = |rkey: &str| format!("at://{DID}/{NSID_POST_PRIVATE}/{rkey}");
    let gate = |rkey: &str| rec(DID, NSID_THREADGATE, rkey, json!({"post": private(rkey), "allow": []}));
    let mut source = FakeSource {
        rev: "3kzzzzzzzzzzz".to_string(),
        ..FakeSource::default()
    };
    source.listings.insert(NSID_POST_PRIVATE.to_string(), vec![rec(DID, NSID_POST_PRIVATE, "3klisted", json!({"text": "listed"}))]);
    source.listings.insert(NSID_THREADGATE.to_string(), vec![gate("3klisted"), gate("3kstored"), gate("3kunknown")]);
    // Stored before the run, and still in the repo (not listed here).
    source.hidden.insert(private("3kstored"));
    let mut sets = ScopeSets::default();
    sets.scope.insert(DID.into());
    sets.members.insert(DID.into());
    let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
    let writer = Writer::new(p.clone(), scope, Arc::new(KryphocronPrivateTier));
    let backfill = Backfill::new(writer, Arc::new(source), BackfillConfig::default(), 5);
    let stored = rec(DID, NSID_POST_PRIVATE, "3kstored", json!({"text": "stored"}));
    assert_eq!(backfill.write_record_for_tests(DID, "3kaaaaaaaaaaa", NSID_POST_PRIVATE, &stored).await.expect("write"), None);
    let mut conn = p.acquire().await.expect("conn");
    jobs::enqueue(&mut conn, DID, Depth::Private).await.expect("enqueue");
    drop(conn);
    loop {
        let (job, outcome) = backfill.run_once().await.expect("run").expect("a job");
        if job.depth == Depth::Private {
            assert_eq!(outcome, JobOutcome::Done);
            break;
        }
    }
    let mut conn = p.acquire().await.expect("conn");
    let mut kept = KryphocronPrivateTier.local_uris(&mut conn, DID, NSID_THREADGATE, "zzzzzzzzzzzzz").await.expect("gates");
    kept.sort();
    assert_eq!(kept, [format!("at://{DID}/{NSID_THREADGATE}/3klisted"), format!("at://{DID}/{NSID_THREADGATE}/3kstored")]);
    // Returned before `drop_db`, whose pool close waits for every
    // connection: held, it hung the suite once.
    drop(conn);
    db.drop_db().await;
}
