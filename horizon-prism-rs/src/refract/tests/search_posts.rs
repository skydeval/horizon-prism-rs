//! `refract.searchPosts`: text search over restored accounts' posts.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::firehose::writer::{Action, ApplyOptions, RawOp, WriteSource, Writer};
use crate::hydration::search::PostSearchParams;
use crate::hydration::testing::{actor, exec, hydrator};
use crate::hydration::{Hydrator, Viewer};
use crate::private_contract::DisabledPrivateTier;
use crate::test_support::fresh_db;
use crate::xrpc::pools::Requester;

const RESTORED: &str = "did:plc:restoredoneaaaaaaaaaaaaa";
const SCOPED: &str = "did:plc:scopedaaaaaaaaaaaaaaaaaa";
const CID: &str = "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm";

async fn search(h: &Hydrator, query: &str, only: Option<&[String]>) -> Vec<String> {
    let p = PostSearchParams { v2: true, all_time: true, query: Some(query.into()), limit: 25, ..PostSearchParams::default() };
    let viewer = Viewer::anonymous();
    let found = h.find_posts(&viewer, &p, only, "test").await.expect("db").expect("found");
    let body = h.found_posts(&viewer, &Requester::test(), &found).await.expect("body");
    let posts = body.inner()["posts"].as_array().cloned().unwrap_or_default();
    posts.iter().filter_map(|p: &Value| p["uri"].as_str().map(str::to_string)).collect()
}

/// A restored account outside S: its posts are indexed as they are written,
/// found by the Refract search (by word and by `from:` its handle) however
/// old, and not by the stock one; its rows stay through retention while it
/// is restored.
#[tokio::test]
async fn searches_restored_authors_only() {
    let Some(db) = fresh_db("refract_search_posts").await else {
        return;
    };
    let p = &db.pool;
    let mut sets = ScopeSets::default();
    sets.scope.insert(SCOPED.into());
    Arc::make_mut(&mut sets.restored).insert(RESTORED.into(), "community-a".into());
    exec(p, &format!("INSERT INTO scope_dids (did, reasons) VALUES ('{SCOPED}', 2)")).await;
    exec(p, &format!("INSERT INTO refract_dids (did, community, pds_host, state, source) VALUES ('{RESTORED}', 'community-a', '127.0.0.1', 'restored', 'fill')")).await;
    actor(p, RESTORED, "restored.test", "Restored").await;
    actor(p, SCOPED, "scoped.test", "Scoped").await;
    let w = Writer::new(p.clone(), ScopeState::new(sets.clone(), ScopePolicy::MembersAndOneHop, 10_000), Arc::new(DisabledPrivateTier));
    let options = ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, attempts: 1, live: false, subscription_rules: false, source: WriteSource::Backfill };
    for did in [RESTORED, SCOPED] {
        let record = json!({"$type": "app.bsky.feed.post", "text": "a marmalade recipe", "createdAt": "2024-03-01T00:00:00.000Z"});
        let op = RawOp { action: Action::Create, collection: "app.bsky.feed.post".into(), rkey: "3kmarmalade".into(), cid: Some(CID.into()), record: Some(record) };
        w.apply(did, "3krev2222222a", &[op], options).await.expect("apply");
    }
    let h = hydrator(p, sets);
    let uri = |did: &str| format!("at://{did}/app.bsky.feed.post/3kmarmalade");
    let only = [RESTORED.to_string()];
    assert_eq!(search(&h, "marmalade", Some(&only)).await, [uri(RESTORED)]);
    assert_eq!(search(&h, "marmalade from:restored.test", Some(&only)).await, [uri(RESTORED)]);
    assert!(search(&h, "quince", Some(&only)).await.is_empty());
    assert!(search(&h, "marmalade", Some(&[])).await.is_empty(), "no restored account, nothing");
    assert_eq!(search(&h, "marmalade", None).await, [uri(SCOPED)], "the stock search is unchanged");
    // Lost rows come back with the account's next job.
    exec(p, "DELETE FROM post_search").await;
    assert_eq!(crate::firehose::post_search::fill_author(&w, RESTORED).await.expect("fill"), 1);
    assert_eq!(search(&h, "marmalade", Some(&only)).await, [uri(RESTORED)]);
    db.drop_db().await;
}
