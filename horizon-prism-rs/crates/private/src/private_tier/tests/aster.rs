//! `app.nearhorizon.aster.getPrivateAuthorFeed` (Cairn Mod Reveal): an
//! account's kryphocron posts as a moderator would read them if no account
//! had blocked any other.
//! The audiences apply as for the moderator; the takedowns stay.

use super::*;
use crate::aster::tests::{call_to, holders_with, ladder, serve as serve_aster};
use crate::aster::{AsterState, GET_PRIVATE_AUTHOR_FEED};

/// The router over `private`, Carol a Reveal holder.
fn aster_state(f: &Fixture, private: PrivateState) -> AsterState {
    let mut app = f.app.clone();
    app.membership.aster_holders = holders_with(&[CAROL]);
    AsterState {
        app,
        ladder: ladder(f.app.hydrator.clone(), "http://127.0.0.1:9"),
        thread: crate::config::ThreadLensConfig::default(),
        cursor_key: crate::threadlens::cursor::CursorKey::generated(),
        private: Some(private),
    }
}

/// Carol holds the Reveal permission, is in one of Alice's audiences and not the
/// other (followers only, and she does not follow Alice), and they block
/// each other both ways and by list. The member method shows her nothing;
/// the Reveal method shows her exactly the post whose audience she is in,
/// never the taken-down one. Following Alice, she reads the followers-only
/// post too. Bob, not a holder, is refused.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_blocked_moderator_reads_the_posts_of_audiences_it_is_in() {
    let Some(db) = fresh_db("aster_private_feed").await else {
        return;
    };
    let f = fixture(&db.pool, "aster-private-feed").await;
    let listed = f.audience(ALICE, "3kaudlist222", Some("list"), &[CAROL, BOB]).await;
    let followers = f.audience(ALICE, "3kaudfol2222", Some("followers"), &[]).await;
    let in_audience = f.private_post(ALICE, "3kinaudience", &listed, None).await;
    let followers_only = f.private_post(ALICE, "3kfollowers2", &followers, None).await;
    let taken_down = f.private_post(ALICE, "3ktakendown2", &listed, None).await;
    exec(&f.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{taken_down}', '!takedown')")).await;
    f.ready_all().await;
    // Blocks both ways, and Carol's list block of a moderation list naming
    // Alice.
    exec(&f.pool, &block_sql(ALICE, CAROL)).await;
    exec(&f.pool, &block_sql(CAROL, ALICE)).await;
    let owner = "did:plc:exampleowneraaaaaaaaaaaa";
    let list = format!("at://{owner}/app.bsky.graph.list/3kl1");
    exec(&f.pool, &format!("INSERT INTO subscribed_lists (list_uri, owner_did, state, purpose) VALUES ('{list}', '{owner}', 'active', 'app.bsky.graph.defs#modlist')")).await;
    exec(
        &f.pool,
        &format!("INSERT INTO subscribed_list_items (uri, list_uri, owner_did, rkey, cid, rev, subject_did) VALUES ('at://{owner}/app.bsky.graph.listitem/3ki1', '{list}', '{owner}', '3ki1', 'c', '3k', '{ALICE}')"),
    )
    .await;
    exec(&f.pool, &format!("INSERT INTO list_references (member_did, list_uri, source, admitted, effective) VALUES ('{CAROL}', '{list}', 'block', true, true)")).await;

    let private = f.state_bounded(&PrivateReadConfig::default());
    let members = serve(private.clone()).await;
    let url = serve_aster(aster_state(&f, private)).await;
    let uris = |body: &str| -> Vec<String> {
        let v: Value = serde_json::from_str(body).expect("json");
        let mut u = feed_uris(&v);
        u.sort();
        u
    };

    // The member method: nothing for Carol, Bob reads the listed post.
    let (status, body, _) = get(&members, FEED, &format!("actor={ALICE}"), CAROL, CAROL_KEY).await;
    assert_eq!((status, uris(&body)), (200, Vec::<String>::new()), "{body}");
    let (status, body, _) = get(&members, FEED, &format!("actor={ALICE}"), BOB, BOB_KEY).await;
    assert_eq!((status, uris(&body)), (200, vec![in_audience.clone()]), "{body}");

    // The Reveal method: the post of the audience Carol is in, by DID or
    // handle; never the followers-only one, never the taken-down one.
    for actor in [ALICE, "alice.test"] {
        let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": actor})).await;
        assert_eq!(status, 200, "{actor}: {body}");
        assert_eq!(uris(&body), vec![in_audience.clone()], "{actor}: {body}");
        let v: Value = serde_json::from_str(&body).expect("json");
        assert_eq!(v["feed"][0]["record"]["text"], json!("3kinaudience"), "{body}");
    }
    assert!(!uris(&call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": ALICE})).await.1).contains(&followers_only));

    // Paging: a cursor sealed to this method carries on.
    let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": ALICE, "limit": 1})).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).expect("json");
    if let Some(cursor) = v["cursor"].as_str() {
        let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": ALICE, "limit": 1, "cursor": cursor})).await;
        assert_eq!(status, 200, "{body}");
        let (_, member_body, _) = get(&members, FEED, &format!("actor={ALICE}&cursor={cursor}"), CAROL, CAROL_KEY).await;
        assert!(member_body.contains("\"InvalidRequest\""), "a cursor of this method opens no other: {member_body}");
    }

    // Bad input: 400.
    for bad in [json!({"actor": ALICE, "filter": "posts_with_likes"}), json!({"actor": ALICE, "limit": 51}), json!({"actor": "not an actor"}), json!({})] {
        let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &bad).await;
        assert!(status == 400 && body.contains("\"InvalidRequest\""), "{bad}: {status} {body}");
    }

    // Following Alice, Carol is in the followers audience: the followers-only
    // post too. The blocks still stand; the follow lifts only the list's.
    exec(&f.pool, &follow_sql(CAROL, ALICE)).await;
    let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": ALICE})).await;
    let mut want = vec![in_audience.clone(), followers_only.clone()];
    want.sort();
    assert_eq!((status, uris(&body)), (200, want), "{body}");
    let (_, body, _) = get(&members, FEED, &format!("actor={ALICE}"), CAROL, CAROL_KEY).await;
    assert_eq!(uris(&body), Vec::<String>::new(), "the member method still shows nothing: {body}");

    // Bob is not a holder: 403, whatever he could read as a member.
    let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, BOB, BOB_KEY, &json!({"actor": ALICE})).await;
    assert!(status == 403 && body.contains("\"NotPermitted\""), "{status} {body}");
    // No read is logged.
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM aster_views").fetch_one(&f.pool).await.expect("count");
    assert_eq!(logged, 0);
    db.drop_db().await;
}

/// A block between two other accounts hides nothing from the Reveal method:
/// Bob's reply under Alice's audience, which Alice's block of Bob hides from
/// every reader but Bob, and Bob's post quoting it, are read by Carol
/// (listed in both audiences) as posts, the quote a `#viewRecord`. The
/// audiences still apply: Bob's post for Dave alone is not shown. The
/// member method still hides the reply and the quote.
#[tokio::test]
async fn a_moderator_reads_past_blocks_between_other_accounts() {
    let Some(db) = fresh_db("aster_private_third_party").await else {
        return;
    };
    let f = fixture(&db.pool, "aster-private-third-party").await;
    let alices = f.audience(ALICE, "3kaudalice22", Some("list"), &[BOB, CAROL]).await;
    let bobs = f.audience(BOB, "3kaudbob2222", Some("list"), &[CAROL]).await;
    let for_dave = f.audience(BOB, "3kauddave222", Some("list"), &[DAVE]).await;
    let root = f.private_post(ALICE, "3kroot222222", &alices, None).await;
    let reply = f.private_post(BOB, "3kreply22222", &alices, Some((&root, &root))).await;
    let quote = json!({"embed": {"$type": format!("{KLEX}#embedRecord"), "record": {"uri": reply, "cid": "bafyany"}}});
    let quoting = f.post_with(BOB, "3kquoting222", &bobs, quote).await;
    let daves = f.private_post(BOB, "3kfordave222", &for_dave, None).await;
    f.ready_all().await;
    exec(&f.pool, &block_sql(ALICE, BOB)).await;

    let private = f.state_bounded(&PrivateReadConfig::default());
    let members = serve(private.clone()).await;
    let url = serve_aster(aster_state(&f, private)).await;
    let uris = |v: &Value| -> Vec<String> {
        let mut u = feed_uris(v);
        u.sort();
        u
    };
    let card = |v: &Value| -> Value {
        let item = v["feed"].as_array().expect("feed").iter().find(|i| i["uri"] == json!(quoting)).cloned().unwrap_or(Value::Null);
        item["embed"]["record"].clone()
    };

    // The member method: the quoting post, its quote not found; no reply.
    let (status, body, _) = get(&members, FEED, &format!("actor={BOB}"), CAROL, CAROL_KEY).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(uris(&v), vec![quoting.clone()], "{body}");
    assert_eq!(card(&v)["$type"], json!("app.bsky.embed.record#viewNotFound"), "{body}");

    // The Reveal method: the reply too, and the quote read.
    let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": BOB})).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).expect("json");
    let mut want = vec![reply.clone(), quoting.clone()];
    want.sort();
    assert_eq!(uris(&v), want, "{body}");
    assert!(!uris(&v).contains(&daves), "the audiences still apply: {body}");
    let c = card(&v);
    assert_eq!((c["$type"].as_str(), c["uri"].as_str()), (Some("app.bsky.embed.record#viewRecord"), Some(reply.as_str())), "{body}");
    assert_eq!(c["value"]["text"], json!("3kreply22222"), "{body}");
    db.drop_db().await;
}

/// A moderator who is not a ready member reads no kryphocron posts, as the
/// member method refuses it: `NotEnrolled`.
#[tokio::test]
async fn a_moderator_not_a_member_is_not_enrolled() {
    let Some(db) = fresh_db("aster_private_feed_member").await else {
        return;
    };
    let f = fixture(&db.pool, "aster-private-feed-member").await;
    let listed = f.audience(ALICE, "3kaudlist222", Some("list"), &[CAROL]).await;
    f.private_post(ALICE, "3kinaudience", &listed, None).await;
    f.ready_all().await;
    exec(&f.pool, &format!("DELETE FROM members WHERE did = '{CAROL}'")).await;
    let url = serve_aster(aster_state(&f, f.state_bounded(&PrivateReadConfig::default()))).await;
    let (status, body) = call_to(&url, GET_PRIVATE_AUTHOR_FEED, CAROL, CAROL_KEY, &json!({"actor": ALICE})).await;
    assert!(status == 400 && body.contains("\"NotEnrolled\""), "{status} {body}");
    db.drop_db().await;
}
