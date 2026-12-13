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

    // Edited while it runs: the post serves the new poll, and getPolls
    // takes it; an invalid value keeps the last valid one.
    let edited = inline(&["x", "y", "z"]);
    let record = f.record_with(ALICE, "3kpollpost22", &aud, &json!({POLL_KEY: edited})).await;
    f.apply_op(ALICE, Action::Update, NSID_POST_PRIVATE, "3kpollpost22", REV2, Some(record)).await;
    let record = f.record_with(ALICE, "3kpollpost22", &aud, &json!({POLL_KEY: {"options": [{"text": "only"}]}})).await;
    f.apply_op(ALICE, Action::Update, NSID_POST_PRIVATE, "3kpollpost22", REV3, Some(record)).await;
    let stored: Option<Value> = sqlx::query_scalar("SELECT poll FROM private_posts WHERE uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("row");
    assert_eq!(stored.as_ref(), Some(&edited), "the latest valid value");
    let (options, edited_at): (Value, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT options, edited_at FROM private_inline_polls WHERE uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("kept");
    assert_eq!((options.as_array().map(Vec::len), edited_at.is_some()), (Some(3), true));
    let poll = edited;

    f.ready_all().await;
    let state = f.state(Some(Duration::from_secs(1)));
    let base = serve(state.clone()).await;
    let (_, p) = one_post(&base, BOB, &uri).await;
    assert_eq!(p["record"][POLL_KEY], poll, "{p}");
    let (_, p) = one_post(&base, BOB, &bad).await;
    assert!(!p.is_null() && p["record"].get(POLL_KEY).is_none(), "an invalid poll never makes the post malformed: {p}");
    assert!(p.get("editedAt").is_none(), "never edited: no editedAt, though its CID has a sighting: {p}");
    // Outside the audience: nothing, the poll's question included.
    let (body, p) = one_post(&base, CAROL, &uri).await;
    assert!(p.is_null(), "{body}");
    assert!(!body.contains("Which?"), "{body}");

    // The edited post carries `editedAt`, and its earlier
    // versions read through the same pipeline: the reader sees them,
    // newest first; an outsider gets nothing, as for a missing post.
    let (_, p) = one_post(&base, BOB, &uri).await;
    assert!(p["editedAt"].is_string(), "{p}");
    let path = crate::private_tier::handlers::GET_POST_VERSIONS;
    let (status, body, _) = get(&base, path, &format!("uri={uri}"), BOB, key_of(BOB)).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).expect("json");
    let posts = v["posts"].as_array().expect("posts");
    assert_eq!(posts.len(), 3, "the post and its two earlier versions: {body}");
    assert_eq!(posts[2]["record"][POLL_KEY]["options"][0]["text"], "a", "the first version, as it was");
    assert!(posts[1]["replacedAt"].is_string() && posts[0].get("replacedAt").is_none());
    let (status, body, _) = get(&base, path, &format!("uri={uri}"), CAROL, key_of(CAROL)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(serde_json::from_str::<Value>(&body).expect("json")["posts"], json!([]), "{body}");
    assert!(!body.contains("Which?"));

    // A vote counts only from a reader the read rule admits, rechecked.
    assert!(crate::private_tier::handlers::voter_may_read(&state, BOB, &uri).await.expect("bob"));
    assert!(!crate::private_tier::handlers::voter_may_read(&state, CAROL, &uri).await.expect("carol"));
    db.drop_db().await;
}
