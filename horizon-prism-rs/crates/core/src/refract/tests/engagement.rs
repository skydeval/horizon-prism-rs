//! `refract.getEngagement`: the restored accounts among a subject's likes,
//! reposts, quotes and followers.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::aggregations::ScopeSets;
use crate::hydration::refract::EngagementKind;
use crate::hydration::testing::{actor, hydrator, post};
use crate::hydration::{Hydrator, Viewer};
use crate::test_support::fresh_db;
use crate::test_support::interactions::Interaction;
use crate::xrpc::pools::Requester;

const R1: &str = "did:plc:restoredoneaaaaaaaaaaaaa";
const R2: &str = "did:plc:restoredtwoaaaaaaaaaaaaa";
const PLAIN: &str = "did:plc:plainaaaaaaaaaaaaaaaaaaa";
const MEMBER: &str = "did:plc:memberaaaaaaaaaaaaaaaaaa";

async fn page(h: &Hydrator, kind: EngagementKind, subject: &str, cursor: Option<&str>, limit: u32) -> (Value, Option<String>) {
    let (rows, next) = h.refract_engagement_rows(kind, subject, &[R1.to_string(), R2.to_string()], cursor, limit).await.expect("rows");
    let viewer = Viewer { did: Some(MEMBER.into()), hydrate: true };
    let body = h.refract_engagement(&viewer, &Requester::test(), kind, &rows, next.as_deref(), &[]).await.expect("body");
    (body.inner().clone(), next)
}

fn dids(body: &Value) -> Vec<String> {
    body["items"].as_array().expect("items").iter().map(|i| i["actor"]["did"].as_str().unwrap_or_default().to_string()).collect()
}

/// Likes and reposts of an ordinary post: restored accounts only, each
/// once, newest first, marked and dated, paged with no overlap; quotes as
/// posts; followers of an ordinary account; a member's block drops one.
#[tokio::test]
async fn lists_only_restored_accounts() {
    let Some(db) = fresh_db("refract_engagement").await else {
        return;
    };
    let p = &db.pool;
    for (did, handle) in [(R1, "r1.test"), (R2, "r2.test"), (PLAIN, "plain.test"), (MEMBER, "m.test")] {
        actor(p, did, handle, handle).await;
    }
    let mut sets = ScopeSets::default();
    sets.members.insert(MEMBER.into());
    for did in [R1, R2] {
        Arc::make_mut(&mut sets.restored).insert(did.into(), "community-a".into());
    }
    let h = hydrator(p, sets);
    let subject = post(p, PLAIN, "3kordinary", "hi", None, None).await;
    for (did, rkey, at) in [
        (R1, "3ka", "2026-10-20T00:00:00Z"),
        (R2, "3kb", "2026-10-21T00:00:00Z"),
        (PLAIN, "3kc", "2026-10-22T00:00:00Z"),
        (R1, "3kd", "2026-10-23T00:00:00Z"),
    ] {
        Interaction::like(did, rkey, &subject).at(at.parse().expect("time")).put(p).await;
        Interaction::repost(did, rkey, &subject).at(at.parse().expect("time")).put(p).await;
    }
    for kind in [EngagementKind::Like, EngagementKind::Repost] {
        let (body, next) = page(&h, kind, &subject, None, 50).await;
        assert_eq!(dids(&body), [R1, R2], "{body}");
        assert!(next.is_none());
        assert_eq!(body["items"][0]["actor"]["restored"]["community"], "community-a", "{body}");
        assert!(body["items"][0]["indexedAt"].as_str().is_some_and(|t| t.starts_with("2026-10-23")), "the newest: {body}");
        let (first, next) = page(&h, kind, &subject, None, 1).await;
        let (second, next) = page(&h, kind, &subject, next.as_deref(), 1).await;
        let (third, _) = page(&h, kind, &subject, next.as_deref(), 1).await;
        assert_eq!((dids(&first), dids(&second), dids(&third)), (vec![R1.to_string()], vec![R2.to_string()], vec![]));
    }
    // Quotes.
    for (did, rkey) in [(R1, "3kquoter"), (PLAIN, "3kquotep")] {
        let uri = post(p, did, rkey, "look", None, None).await;
        let embed = json!({"$type": "app.bsky.embed.record", "record": {"uri": subject, "cid": "c"}});
        crate::test_support::posts::edit(p, &uri, |r| r["embed"] = embed).await;
    }
    let (body, _) = page(&h, EngagementKind::Quote, &subject, None, 50).await;
    let posts = body["posts"].as_array().expect("posts");
    assert_eq!(posts.len(), 1, "{body}");
    assert_eq!(posts[0]["uri"], json!(format!("at://{R1}/app.bsky.feed.post/3kquoter")));
    assert!(body.get("items").is_none(), "{body}");
    // Followers.
    for did in [R1, R2, MEMBER] {
        crate::test_support::graph::follow(p, did, PLAIN, "3kfollow").await;
    }
    let (body, _) = page(&h, EngagementKind::Follow, PLAIN, None, 50).await;
    let mut got = dids(&body);
    got.sort();
    assert_eq!(got, [R1, R2], "{body}");
    // The member's block.
    crate::test_support::graph::block(p, MEMBER, R2, "3kblock").await;
    let (body, _) = page(&h, EngagementKind::Follow, PLAIN, None, 50).await;
    assert_eq!(dids(&body), [R1], "{body}");
    // An unknown subject.
    let (body, _) = page(&h, EngagementKind::Like, &format!("at://{PLAIN}/app.bsky.feed.post/3knone"), None, 50).await;
    assert!(dids(&body).is_empty(), "{body}");
    db.drop_db().await;
}
