//! Umbrae open access: Farsight blocks for
//! every viewer, the gate, Umbrae users, bans, the close sweep, discovery
//! and health.

use std::sync::Arc;

use super::super::Umbrae;
use super::super::fake::{Host, tid};
use super::engine::{ALICE, CAROL, delegate, post, setup, umbrae_over};
use super::serving::people;
use crate::farsight::lookup::tests::{Fake, engine};
use crate::test_support::TestDb;

/// A non-member, in Farsight's DID form (24 characters after `did:plc:`).
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";

/// Another subsystem over the same database and host, its hydrator asking
/// a fresh fake Farsight (each fake has a cache of its own), its spaces
/// loaded.
async fn with_farsight(db: &TestDb, host: &Host, setup: impl FnOnce(&Fake)) -> (Arc<Umbrae>, Arc<Fake>) {
    let (farsight, fake) = engine("").await;
    setup(&fake);
    let (wire, dir) = host.parts();
    let u = umbrae_over(db, wire, dir);
    let _ = u.hydrator.set(crate::hydration::testing::hydrator_with_farsight(&db.pool, crate::aggregations::ScopeSets::default(), farsight));
    u.load().await.expect("load");
    (u, fake)
}

fn uris(v: &serde_json::Value) -> Vec<String> {
    v["posts"].as_array().map(|a| a.iter().filter_map(|p| p["uri"].as_str().map(str::to_string)).collect()).unwrap_or_default()
}

async fn writer_active(pool: &sqlx::PgPool, did: &str) {
    sqlx::query("INSERT INTO private_space_writers (did, status, checked_at) VALUES ($1, 'active', now()) ON CONFLICT (did) DO UPDATE SET status = 'active', checked_at = now()")
        .bind(did)
        .execute(pool)
        .await
        .expect("writer");
}

/// With the switch off: a member sees a non-member writer's post in their
/// group once Farsight shows the pair clear; no Farsight, no answer, a
/// flagged pair, a Farsight block or a held block each deny; two members
/// are never asked; a non-member writer of unknown status stays hidden.
#[tokio::test]
async fn a_non_member_writer_is_seen_once_farsight_shows_the_pair_clear() {
    let Some((db, host, u, _)) = setup("umbrae_open_farsight_step").await else { return };
    // Alice's group: Erin, not a member, writes; Carol, a member, reads.
    let space = umbrae::space::group_space(ALICE, "3mcccccccccc2").expect("space");
    host.group(&space, &umbrae::space::group_policy(None), &[(ERIN, true, true), (CAROL, true, false)]);
    host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("by alice"));
    host.put(&space, ERIN, "tools.umbrae.post", &tid(101), &post("by erin, not a member"));
    let (_, id) = delegate(&host, &u, ALICE, &space).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    people(&u.pool, &[ALICE, CAROL]).await;
    writer_active(&u.pool, ERIN).await;
    let alice_post = space.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    let erin_post = space.record(ERIN, "tools.umbrae.post", &tid(101)).expect("u").to_string();
    let all = vec![alice_post.clone(), erin_post.clone()];
    let seen = async |u: &Umbrae| uris(&u.posts(CAROL, &all).await.expect("posts"));

    // No Farsight configured: today's answer exactly.
    assert_eq!(seen(&u).await, std::slice::from_ref(&alice_post), "without Farsight the non-member side is unknown");

    // Clear: Carol sees Erin's post; only the Carol–Erin pair is asked.
    let (clear, fake) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&clear).await, all, "shown clear");
    let asked = fake.asked.lock().expect("asked").clone();
    assert!(!asked.is_empty() && asked.iter().all(|o| o == &[ERIN.to_string()]), "two members are never asked: {asked:?}");

    // Erin list-blocks Carol, the pair flagged, Farsight overloaded: denied.
    let (blocked, _) = with_farsight(&db, &host, |f| {
        f.pair_blocks.lock().expect("pairs").insert((CAROL.to_string(), ERIN.to_string()));
    })
    .await;
    assert_eq!(seen(&blocked).await, std::slice::from_ref(&alice_post), "a Farsight block");
    let (flagged, _) = with_farsight(&db, &host, |f| {
        f.partial_for.lock().expect("partial").insert(ERIN.to_string());
    })
    .await;
    assert_eq!(seen(&flagged).await, std::slice::from_ref(&alice_post), "a flagged pair");
    let (down, _) = with_farsight(&db, &host, |f| {
        *f.status.lock().expect("status") = 503;
        *f.error_name.lock().expect("name") = "Overloaded";
    })
    .await;
    assert_eq!(seen(&down).await, std::slice::from_ref(&alice_post), "no answer");

    // Erin's status unknown: hidden even with the pair clear.
    sqlx::query("UPDATE private_space_writers SET checked_at = now() - interval '2 days' WHERE did = $1").bind(ERIN).execute(&u.pool).await.expect("age");
    let (stale, _) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&stale).await, std::slice::from_ref(&alice_post), "an author of unknown status");
    writer_active(&u.pool, ERIN).await;

    // A block Prism holds wins over Farsight's clear.
    crate::test_support::graph::block(&u.pool, CAROL, ERIN, "3kblockcarole2").await;
    let (held, _) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&held).await, std::slice::from_ref(&alice_post), "a held block");
    db.drop_db().await;
}


