//! Polls: a kryphocron post's inline poll is
//! stored and served with the post as its fronters are, frozen at the
//! post's first sighting, kept at the post's URI, and only a reader the
//! read rule admits counts as a voter.

use super::*;
use crate::private_tier::polls::POLL_KEY;

fn inline(options: &[&str]) -> Value {
    let now = chrono::Utc::now();
    json!({
        "question": "Which?",
        "options": options.iter().map(|t| json!({"text": t})).collect::<Vec<_>>(),
        "createdAt": now.to_rfc3339(),
        "endsAt": (now + chrono::TimeDelta::days(1)).to_rfc3339(),
    })
}

#[tokio::test]
async fn inline_polls_on_kryphocron_posts() {
    let Some(db) = fresh_db("polls_inline_kryphocron").await else {
        return;
    };
    let f = fixture(&db.pool, "polls-inline-kryphocron").await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let poll = inline(&["a", "b"]);
    let uri = f.post_with(ALICE, "3kpollpost22", &aud, json!({POLL_KEY: poll})).await;
    let bad = f.post_with(ALICE, "3kbadpoll222", &aud, json!({POLL_KEY: {"options": [{"text": "only"}]}})).await;
    let stored: Option<Value> = sqlx::query_scalar("SELECT poll FROM private_posts WHERE uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("row");
    assert_eq!(stored.as_ref(), Some(&poll));
    let tier: String = sqlx::query_scalar("SELECT tier FROM private_inline_polls WHERE uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("kept");
    assert_eq!(tier, "kryphocron");
    let none: i64 = sqlx::query_scalar("SELECT count(*) FROM private_inline_polls WHERE uri = $1").bind(&bad).fetch_one(&f.pool).await.expect("n");
    assert_eq!(none, 0, "not a poll by the spec");

    // Edited: the post keeps the poll it was first seen with.
    f.post_with(ALICE, "3kpollpost22", &aud, json!({POLL_KEY: inline(&["x", "y", "z"])})).await;
    let stored: Option<Value> = sqlx::query_scalar("SELECT poll FROM private_posts WHERE uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("row");
    assert_eq!(stored.as_ref(), Some(&poll), "frozen");

    f.ready_all().await;
    let state = f.state(Some(Duration::from_secs(1)));
    let base = serve(state.clone()).await;
    let (_, p) = one_post(&base, BOB, &uri).await;
    assert_eq!(p["record"][POLL_KEY], poll, "{p}");
    let (_, p) = one_post(&base, BOB, &bad).await;
    assert!(!p.is_null() && p["record"].get(POLL_KEY).is_none(), "an invalid poll never makes the post malformed: {p}");
    // Outside the audience: nothing, the poll's question included.
    let (body, p) = one_post(&base, CAROL, &uri).await;
    assert!(p.is_null(), "{body}");
    assert!(!body.contains("Which?"), "{body}");

    // A vote counts only from a reader the read rule admits, rechecked.
    assert!(crate::private_tier::handlers::voter_may_read(&state, BOB, &uri).await.expect("bob"));
    assert!(!crate::private_tier::handlers::voter_may_read(&state, CAROL, &uri).await.expect("carol"));
    db.drop_db().await;
}
