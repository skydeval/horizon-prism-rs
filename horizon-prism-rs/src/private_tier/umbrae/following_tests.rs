//! The hidden Following timeline (hidden-following-feed design): the
//! public posts of the accounts a member follows hidden, from their own
//! live only-me space.

use chrono::{TimeDelta, Utc};

use super::followers_gates::{DAVE, follow, world};
use super::super::fake::tid;
use super::engine::{BOB, CAROL};
use crate::test_support::posts;

const FOLLOW: &str = "tools.umbrae.follow";

/// The subjects are the owner's own hidden follows, distinct, a deleted
/// account left out; the page holds those accounts' public posts newest
/// first, nobody else's, and pages by the last row scanned; nobody but the
/// owner gets their follows.
#[tokio::test]
async fn the_timeline_is_the_owners_hidden_follows_public_posts() {
    let Some(w) = world("umbrae_following_timeline").await else { return };
    w.host.put(&w.am, super::engine::ALICE, FOLLOW, &tid(1), &follow(DAVE));
    w.host.put(&w.am, super::engine::ALICE, FOLLOW, &tid(2), &follow(DAVE));
    w.host.put(&w.am, super::engine::ALICE, FOLLOW, &tid(3), &follow(CAROL));
    w.sync(w.amid).await;
    let alice = super::engine::ALICE;
    let mut subjects = w.u.hidden_follow_subjects(alice).await.expect("subjects");
    subjects.sort();
    assert_eq!(subjects, [CAROL.to_string(), DAVE.to_string()]);
    assert!(w.u.hidden_follow_subjects(BOB).await.expect("subjects").is_empty(), "Bob holds no only-me space");
    // A deleted account's follow is left out.
    sqlx::query("INSERT INTO private_space_gone (did) VALUES ($1)").bind(CAROL).execute(&w.u.pool).await.expect("gone");
    assert_eq!(w.u.hidden_follow_subjects(alice).await.expect("subjects"), [DAVE.to_string()]);
    // Dave's two public posts and Bob's one, with their feed items.
    let now = Utc::now();
    let mut uris = Vec::new();
    for (who, n, ago) in [(DAVE, 10, 3), (DAVE, 11, 2), (BOB, 12, 1)] {
        let uri = posts::plain(&w.u.pool, who, &tid(n), "public").await;
        posts::put_feed_item(&w.u.pool, &uri, &uri, "post", now - TimeDelta::minutes(ago)).await;
        uris.push(uri);
    }
    let h = crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default());
    let v = h.viewer(Some(alice)).await.expect("viewer");
    let req = crate::xrpc::auth::request_handle(v.state_did(), "127.0.0.1".parse().expect("ip"));
    let subjects = w.u.hidden_follow_subjects(alice).await.expect("subjects");
    let (feed, next) = h.hidden_following_page(&v, &req, &subjects, 1, None).await.expect("page");
    let got: Vec<&str> = feed.iter().filter_map(|i| i["post"]["uri"].as_str()).collect();
    assert_eq!(got, [uris[1].as_str()], "Dave's newer post first, Bob's not at all");
    let (feed, last) = h.hidden_following_page(&v, &req, &subjects, 1, next.as_deref()).await.expect("page");
    let got: Vec<&str> = feed.iter().filter_map(|i| i["post"]["uri"].as_str()).collect();
    assert_eq!(got, [uris[0].as_str()]);
    let (feed, _) = h.hidden_following_page(&v, &req, &subjects, 1, last.as_deref()).await.expect("page");
    assert!(feed.is_empty());
    // No subjects, or a viewer who isn't a ready member: nothing.
    assert!(h.hidden_following_page(&v, &req, &[], 10, None).await.expect("page").0.is_empty());
    sqlx::query("UPDATE members SET ready_at = NULL WHERE did = $1").bind(alice).execute(&w.u.pool).await.expect("unready");
    let unready = h.viewer(Some(alice)).await.expect("viewer");
    assert!(h.hidden_following_page(&unready, &req, &subjects, 10, None).await.expect("page").0.is_empty());
    // The cursor is sealed to the method and the caller.
    let sealed = w.u.seal_cursor(super::super::routes::GET_FOLLOWING_TIMELINE, alice, "", "L:x::y").expect("sealed");
    assert!(w.u.open_cursor(super::super::routes::GET_FOLLOWING_TIMELINE, BOB, "", &sealed).is_err());
    assert!(w.u.open_cursor(super::super::routes::GET_FOLLOWS, alice, "", &sealed).is_err());
    w.db.drop_db().await;
}
