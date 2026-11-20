//! Farsight in the private read rule (blocks-check plan, the kryphocron
//! gap): a non-member's block of a member that only Farsight knows (a
//! subscribed list) hides the non-member's private reply from that member,
//! and so does any answer that does not show the pair clear. Members'
//! pairs are never asked, and the author always reads its own post.

use super::*;
use crate::farsight::lookup::tests::{Fake, engine};
use crate::hydration::testing::hydrator_with_farsight;

/// A server over `w`'s fixture whose hydrator has a fresh fake Farsight,
/// set up by `setup`.
async fn with_farsight(w: &Walk, setup: impl FnOnce(&Fake)) -> (String, Arc<Fake>) {
    let (farsight, fake) = engine("").await;
    setup(&fake);
    let mut app = w.f.app.clone();
    app.hydrator = hydrator_with_farsight(&w.f.pool, w.f.sets.clone(), farsight);
    (serve_live(w.f.state_of(app, Some(Duration::from_secs(1)), Duration::ZERO)).await, fake)
}

async fn reads(base: &str, reader: &str, uri: &str) -> bool {
    let (status, body, _) = get(base, POSTS, &format!("uris={uri}"), reader, key_of(reader)).await;
    assert_eq!(status, 200, "{body}");
    body != r#"{"posts":[]}"#
}

#[tokio::test]
async fn a_non_members_farsight_block_hides_its_reply_and_fails_closed() {
    let Some(mut w) = Walk::new("tfg-gate", Layout::SamePds, Some("followers"), &[]).await else {
        return;
    };
    let root = w.root.clone();
    let reply = w.reply(BOB, "3kfgreply222", &root).await;
    w.f.ready_all().await;
    // Bob is not a member from here on: his blocks and list blocks are not
    // this AppView's rows.
    exec(&w.f.pool, &format!("DELETE FROM members WHERE did = '{BOB}'")).await;

    let mut failures: Vec<String> = Vec::new();
    let mut check = |case: &str, got: bool, want: bool| {
        if got != want {
            failures.push(format!("{case}: got {got}, expected {want}"));
        }
    };
    // Farsight shows every pair clear: read as before.
    let (base, fake) = with_farsight(&w, |_| {}).await;
    check("clear, Dave", reads(&base, DAVE, &reply).await, true);
    let asked: Vec<Vec<String>> = fake.asked.lock().expect("asked").clone();
    check("Bob was asked about", asked.iter().any(|a| a.contains(&BOB.to_string())), true);

    // Bob list-blocks Dave: hidden from Dave only; Bob reads his own.
    let (base, _) = with_farsight(&w, |f| {
        f.pair_blocks.lock().expect("pairs").insert((DAVE.to_string(), BOB.to_string()));
    })
    .await;
    check("blocked, Dave", reads(&base, DAVE, &reply).await, false);
    check("blocked, Carol", reads(&base, CAROL, &reply).await, true);
    check("blocked, Bob himself", reads(&base, BOB, &reply).await, true);
    check("blocked, Alice's root", reads(&base, DAVE, &root).await, true);

    // Farsight overloaded, or the pair flagged: hidden (fail closed).
    let (base, _) = with_farsight(&w, |f| {
        *f.status.lock().expect("status") = 503;
        *f.error_name.lock().expect("name") = "Overloaded";
    })
    .await;
    check("503, Dave", reads(&base, DAVE, &reply).await, false);
    check("503, Bob himself", reads(&base, BOB, &reply).await, true);
    check("503, Alice's root (members only)", reads(&base, DAVE, &root).await, true);
    let (base, _) = with_farsight(&w, |f| {
        f.partial_for.lock().expect("partial").insert(BOB.to_string());
    })
    .await;
    check("flagged, Dave", reads(&base, DAVE, &reply).await, false);

    // Bob a member again: his pairs are this AppView's rows, never asked.
    exec(&w.f.pool, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{BOB}', 'admin', now())")).await;
    let (base, fake) = with_farsight(&w, |f| {
        *f.status.lock().expect("status") = 503;
    })
    .await;
    check("member, 503, Dave", reads(&base, DAVE, &reply).await, true);
    check("member, nothing asked", fake.calls.load(std::sync::atomic::Ordering::SeqCst) == 0, true);
    w.failures.extend(failures);
    w.finish().await;
}
