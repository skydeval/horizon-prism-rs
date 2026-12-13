//! Members' late edits to public posts.

use serde_json::json;

use super::*;
use crate::db::ids::{COLL_POST, cid_to_db, record_key};
use crate::hydration::testing::{actor, exec, post};
use crate::test_support::fresh_db;

const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";

#[test]
fn the_window_is_after_five_minutes_and_within_thirty_days() {
    let first = Utc::now() - TimeDelta::days(10);
    assert!(!in_window(first, first + TimeDelta::minutes(5)), "Bluesky's 5 minutes");
    assert!(in_window(first, first + TimeDelta::minutes(6)));
    assert!(in_window(first, first + TimeDelta::days(30)));
    assert!(!in_window(first, first + TimeDelta::days(30) + TimeDelta::seconds(1)));
}

#[test]
fn uris_are_public_post_uris() {
    let q = |s: &str| uris_of(&Params::parse(Some(s)));
    let a = format!("at://{ALICE}/app.bsky.feed.post/3k");
    assert_eq!(q(&format!("uris={a}&uris={a}")).expect("ok"), vec![a.clone()]);
    assert!(q("").is_err());
    assert!(q(&format!("uris=at://{ALICE}/app.bsky.feed.like/3k")).is_err());
    let many: Vec<String> = (0..26).map(|i| format!("uris=at://{ALICE}/app.bsky.feed.post/3k{i}")).collect();
    assert!(q(&many.join("&")).is_err());
}

/// An update to a ready member's post is kept as a late edit only after 5
/// minutes and within 30 days of Prism's first sighting; it is served with
/// the earlier late ones and the CID each replaced; a takedown hides them
/// and the author's delete drops them.
#[tokio::test]
async fn late_edits_are_kept_by_the_window_and_served() {
    let Some(db) = fresh_db("edits_late").await else { return };
    let p = &db.pool;
    actor(p, ALICE, "alice.test", "Alice").await;
    let uri = post(p, ALICE, "3kaaaaaaaaaa2", "hello", None, None).await;
    let mut conn = p.acquire().await.expect("conn");
    let (author, rkey) = record_key(&mut *conn, &uri, COLL_POST).await.expect("db").expect("key");
    let original: Vec<u8> = sqlx::query_scalar("SELECT cid FROM posts WHERE author = $1 AND rkey = $2").bind(author).bind(rkey).fetch_one(p).await.expect("cid");
    let original = crate::db::ids::cid_from_db(&original);
    let empty = HashSet::new();
    macro_rules! edits {
        ($u:expr) => {
            views(p, $u, &empty).await
        };
    }
    let one = [uri.clone()];
    macro_rules! update {
        ($cid:expr) => {
            observe_update(&mut *conn, &uri, ALICE, author, rkey, $cid, &cid_to_db($cid), &json!({"text": $cid}), i64::MAX).await.expect("observe")
        };
    }

    // Not a member: not kept, whatever the time.
    exec(p, "UPDATE posts SET indexed_at = now() - interval '10 minutes'").await;
    update!("bafyedit1");
    assert!(edits!(&one).expect("v").is_empty(), "not a member");
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now())")).await;
    // Within Bluesky's 5 minutes: not kept.
    exec(p, "UPDATE posts SET indexed_at = now() - interval '2 minutes'").await;
    update!("bafyedit1");
    assert!(edits!(&one).expect("v").is_empty(), "early");
    // Past 30 days: not kept.
    exec(p, "UPDATE posts SET indexed_at = now() - interval '31 days'").await;
    update!("bafyedit1");
    assert!(edits!(&one).expect("v").is_empty(), "too late");
    // In the window: kept, with the CID it replaced.
    exec(p, "UPDATE posts SET indexed_at = now() - interval '10 minutes'").await;
    update!("bafyedit1");
    let got = edits!(&one).expect("v");
    assert_eq!(got.len(), 1);
    assert_eq!((&got[0]["cid"], &got[0]["record"]["text"], &got[0]["replacedCid"]), (&json!("bafyedit1"), &json!("bafyedit1"), &json!(original)));
    assert!(got[0].get("versions").is_none() && got[0]["editedAt"].is_string());
    // The update is written; the next late edit replaces it, the first kept
    // as a version.
    exec(p, &format!("UPDATE posts SET cid = '\\x00'::bytea || convert_to('bafyedit1', 'UTF8') WHERE author = {author} AND rkey = {rkey}")).await;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    update!("bafyedit2");
    let got = edits!(&one).expect("v");
    assert_eq!((&got[0]["cid"], &got[0]["replacedCid"]), (&json!("bafyedit2"), &json!("bafyedit1")));
    assert_eq!(got[0]["versions"][0]["cid"], "bafyedit1");
    // An unedited post is left out; a takedown of the post or its author
    // hides them.
    let both = [uri.clone(), format!("at://{ALICE}/app.bsky.feed.post/3knever")];
    assert_eq!(edits!(&both).expect("v").len(), 1);
    for hidden in [uri.clone(), ALICE.to_string()] {
        assert!(views(p, &one, &[hidden].into_iter().collect()).await.expect("v").is_empty());
    }
    // The author's delete drops them.
    forget(&mut conn, &uri).await.expect("forget");
    assert!(edits!(&one).expect("v").is_empty());
    drop(conn);
    db.drop_db().await;
}
