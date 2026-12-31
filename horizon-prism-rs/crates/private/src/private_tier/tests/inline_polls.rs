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

/// A kryphocron inline poll's notifications are rows of the private
/// notification feed at the post's URI: `poll-vote` to the author naming no
/// voter, `poll-ending` to the author and the voters, each listed and
/// counted only while its recipient may read the post.
#[tokio::test]
async fn inline_poll_notifications_on_the_private_feed() {
    use crate::private_tier::handlers::{GET_UNREAD_COUNT, LIST_NOTIFICATIONS};
    use crate::private_tier::poll_notices;
    let Some(db) = fresh_db("poll_notices_kryphocron").await else {
        return;
    };
    let f = fixture(&db.pool, "poll-notices-kryphocron").await;
    let aud = f.audience(ALICE, "3kaudience23", Some("list"), &[BOB]).await;
    let uri = f.post_with(ALICE, "3kpollpost23", &aud, json!({POLL_KEY: inline(&["a", "b"])})).await;
    f.ready_all().await;
    // Bob (in the audience) and Carol (outside it) hold counted votes.
    let now = chrono::Utc::now();
    for voter in [BOB, CAROL] {
        sqlx::query("INSERT INTO private_umbrae_poll_votes (poll_uri, voter, options, counted_at) VALUES ($1, $2, '{0}', $3)").bind(&uri).bind(voter).bind(now).execute(&f.pool).await.expect("vote");
        let mut conn = f.pool.acquire().await.expect("conn");
        poll_notices::on_first_vote(&mut conn, &uri, voter, now).await.expect("notify");
    }
    poll_notices::sweep(&f.pool, now + chrono::TimeDelta::days(1) - chrono::TimeDelta::minutes(30)).await.expect("sweep");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM private_notifications WHERE record_uri = $1").bind(&uri).fetch_one(&f.pool).await.expect("n");
    assert_eq!(rows, 4, "poll-vote and poll-ending to Alice, poll-ending to Bob and Carol");

    let base = serve(f.state(Some(Duration::from_secs(1)))).await;
    let polls_of = |page: &Value| -> Vec<Value> { page["notifications"].as_array().expect("list").iter().filter(|n| n["reason"].as_str().is_some_and(|r| r.starts_with("poll-"))).cloned().collect() };
    let (_, page, _) = json_of(&base, LIST_NOTIFICATIONS, "limit=50", ALICE).await;
    let alice = polls_of(&page);
    let vote = alice.iter().find(|n| n["reason"] == "poll-vote").expect("poll-vote");
    assert_eq!((vote["voterCount"].as_i64(), vote["poll"].as_str(), vote["reasonSubject"].as_str(), vote["question"].as_str()), (Some(2), Some(uri.as_str()), Some(uri.as_str()), Some("Which?")), "{vote}");
    assert_eq!((vote["author"]["did"].as_str(), vote["uri"].as_str()), (Some(ALICE), Some(uri.as_str())), "the poll's post, by its author");
    assert!(vote.get("isCreator").is_none());
    for who in [BOB, CAROL] {
        assert!(!vote.to_string().contains(who), "no voter named: {vote}");
    }
    assert_eq!(alice.iter().find(|n| n["reason"] == "poll-ending").expect("ending")["isCreator"], true);
    let (_, page, _) = json_of(&base, LIST_NOTIFICATIONS, "reasons=poll-ending", BOB).await;
    let bob = polls_of(&page);
    assert_eq!((bob.len(), bob[0]["isCreator"].as_bool()), (1, Some(false)), "{page}");
    let (_, count, _) = json_of(&base, GET_UNREAD_COUNT, "reasons=poll-ending", BOB).await;
    assert_eq!(count["count"], 1);
    // Carol may not read the post: hers is neither listed nor counted.
    let (_, page, _) = json_of(&base, LIST_NOTIFICATIONS, "limit=50", CAROL).await;
    assert!(polls_of(&page).is_empty(), "{page}");
    let (_, count, _) = json_of(&base, GET_UNREAD_COUNT, "reasons=poll-ending", CAROL).await;
    assert_eq!(count["count"], 0);
    db.drop_db().await;
}
