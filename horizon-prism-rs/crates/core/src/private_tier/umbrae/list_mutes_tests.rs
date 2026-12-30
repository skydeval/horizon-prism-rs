//! Subscribed mute lists (umbrae-communities design §11): a subscriber's
//! muted set hides its members from the subscriber only, on Prism's
//! hidden surfaces; block wins over mute.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{group_policy, only_me_policy, only_me_space};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::Umbrae;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
const LISTER: &str = "did:plc:umbraelisterllllllllllll";
const POST: &str = "tools.umbrae.post";
const LIKE: &str = "tools.umbrae.like";
const REPOST: &str = "tools.umbrae.repost";
const LIST: &str = "tools.umbrae.list";
const LISTITEM: &str = "tools.umbrae.listitem";
const SUBSCRIPTION: &str = "tools.umbrae.listSubscription";
const AT: &str = "2026-11-28T10:00:00.000Z";

fn later(min: u32) -> String {
    format!("2026-11-28T11:{min:02}:00.000Z")
}

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

fn reply(text: &str, parent: (&str, &Cid), when: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": when, "reply": {"root": sref(parent.0, parent.1), "parent": sref(parent.0, parent.1)}})
}

fn subscription(list: &str, cid: &Cid, action: &str) -> Value {
    json!({"$type": SUBSCRIPTION, "list": {"uri": list, "cid": cid.to_string()}, "action": action, "createdAt": AT})
}

/// Alice's group (Bob, Carol and Erin write); Erin's post `e1`, Bob's `b1`
/// and Carol's `c1`; Alice's mod list in the group with Bob on it; Erin's
/// only-me space, held, with no subscription yet.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    em: SpaceRef,
    emid: i64,
    e1: String,
    e1c: Cid,
    b1: String,
    c1: String,
    c1c: Cid,
    list: String,
    listc: Cid,
}

impl World {
    fn uri(&self, repo: &str, collection: &str, n: u64) -> String {
        self.g.record(repo, collection, &tid(n)).expect("uri").to_string()
    }

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn sync_me(&self) {
        assert_eq!(self.u.sync_one(self.emid, true).await.expect("sync"), Synced::Done);
    }

    async fn mutes(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT owner, muted FROM private_umbrae_mutes ORDER BY owner, muted").fetch_all(&self.u.pool).await.expect("mutes")
    }

    async fn blocks(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT owner, blocked FROM private_umbrae_blocks ORDER BY owner, blocked").fetch_all(&self.u.pool).await.expect("blocks")
    }

    /// `(post uri, repost uri or "")` of the viewer's feed.
    async fn feed(&self, viewer: &str) -> Vec<(String, String)> {
        let page = self.u.feed(viewer, None, 100, None).await.expect("feed");
        page.items.iter().map(|i| (i["post"]["uri"].as_str().expect("post").to_string(), i["reason"]["uri"].as_str().unwrap_or_default().to_string())).collect()
    }

    async fn posts_in_feed(&self, viewer: &str) -> Vec<String> {
        self.feed(viewer).await.into_iter().filter(|(_, r)| r.is_empty()).map(|(p, _)| p).collect()
    }

    async fn notes(&self, who: &str) -> Vec<String> {
        let (page, _) = self.u.notifications(who, 100, None).await.expect("notifications");
        page.items.iter().map(|n| n["uri"].as_str().expect("uri").to_string()).collect()
    }

    async fn thread_replies(&self, viewer: &str, uri: &str) -> Vec<String> {
        let (node, _) = self.u.thread(viewer, uri, 6, 80).await.expect("thread").expect("seen");
        node["replies"].as_array().expect("replies").iter().map(|n| n["post"]["uri"].as_str().expect("uri").to_string()).collect()
    }

    async fn count(&self, viewer: &str, uri: &str) -> Option<usize> {
        self.u.reply_counts(viewer, &[uri.to_string()]).await.expect("counts").get(uri).copied()
    }

    /// The post view's `replyCount`.
    async fn replied(&self, viewer: &str, uri: &str) -> Option<u64> {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"][0]["replyCount"].as_u64()
    }

    async fn sees(&self, viewer: &str, uri: &str) -> bool {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().is_some_and(|a| !a.is_empty())
    }
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, true), (ERIN, true, true)]);
    let e1c = host.put(&g, ERIN, POST, &tid(100), &post("erin one"));
    host.put(&g, BOB, POST, &tid(101), &post("bob one"));
    let c1c = host.put(&g, CAROL, POST, &tid(102), &post("carol one"));
    let listc = host.put(&g, ALICE, LIST, &tid(10), &json!({"$type": LIST, "purpose": "mod", "name": "mods", "createdAt": AT}));
    host.put(&g, ALICE, LISTITEM, &tid(11), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(10), "createdAt": AT}));
    // Erin on the list too: never muted for herself.
    host.put(&g, ALICE, LISTITEM, &tid(12), &json!({"$type": LISTITEM, "subject": ERIN, "list": tid(10), "createdAt": AT}));
    let em = only_me_space(ERIN).expect("only-me");
    host.group(&em, &only_me_policy(), &[]);
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let (_, emid) = delegate(&host, &u, ERIN, &em).await;
    let (gid, emid) = (gid.expect("group"), emid.expect("only-me"));
    u.sync_one(gid, false).await.expect("sync");
    u.sync_one(emid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, ERIN]).await;
    u.backfill_mentions().await.expect("backfill");
    let e1 = g.record(ERIN, POST, &tid(100)).expect("uri").to_string();
    let b1 = g.record(BOB, POST, &tid(101)).expect("uri").to_string();
    let c1 = g.record(CAROL, POST, &tid(102)).expect("uri").to_string();
    let list = g.record(ALICE, LIST, &tid(10)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, em, emid, e1, e1c, b1, c1, c1c, list, listc })
}

/// Erin subscribes to Alice's mod list with `action: mute`: Bob's posts,
/// his repost, his reply (and its count) and his notifications are gone
/// for Erin only. Bob still sees Erin's posts, Carol still sees Bob's, a
/// direct fetch still shows his post, and Erin's own posts stay hers.
#[tokio::test]
async fn a_mute_list_mutes_one_way() {
    let Some(w) = world("umbrae_list_mutes_one_way").await else { return };
    let r1 = w.uri(BOB, POST, 200);
    w.host.put(&w.g, BOB, POST, &tid(200), &reply("bob replies", (&w.e1, &w.e1c), &later(1)));
    w.host.put(&w.g, BOB, LIKE, &tid(201), &json!({"$type": LIKE, "subject": sref(&w.e1, &w.e1c), "createdAt": later(2)}));
    let rp = w.uri(BOB, REPOST, 202);
    w.host.put(&w.g, BOB, REPOST, &tid(202), &json!({"$type": REPOST, "subject": sref(&w.c1, &w.c1c), "createdAt": later(3)}));
    let like = w.uri(BOB, LIKE, 201);
    w.sync().await;

    // Before: Erin sees all of it.
    assert!(w.posts_in_feed(ERIN).await.contains(&w.b1));
    assert!(w.feed(ERIN).await.contains(&(w.c1.clone(), rp.clone())));
    assert_eq!(w.thread_replies(ERIN, &w.e1).await, vec![r1.clone()]);
    assert_eq!(w.count(ERIN, &w.e1).await, Some(1));
    assert_eq!(w.replied(ERIN, &w.e1).await, Some(1));
    let notes = w.notes(ERIN).await;
    assert!(notes.contains(&r1) && notes.contains(&like), "{notes:?}");

    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(30), &subscription(&w.list, &w.listc, "mute"));
    w.sync_me().await;
    assert_eq!(w.mutes().await, vec![(ERIN.to_string(), BOB.to_string())], "never Erin herself");
    assert!(w.blocks().await.is_empty(), "a mute blocks no one");

    // Erin: no post, repost, reply or notification of Bob's.
    let feed = w.feed(ERIN).await;
    assert!(feed.iter().all(|(p, r)| p != &w.b1 && r != &rp), "{feed:?}");
    assert!(w.posts_in_feed(ERIN).await.contains(&w.e1), "her own posts stay");
    assert!(w.posts_in_feed(ERIN).await.contains(&w.c1));
    assert!(w.thread_replies(ERIN, &w.e1).await.is_empty());
    assert_eq!(w.count(ERIN, &w.e1).await, None);
    assert_eq!(w.replied(ERIN, &w.e1).await, Some(0), "a muted reply isn't counted");
    assert_eq!(w.replied(CAROL, &w.e1).await, Some(1));
    assert!(w.u.get_replies(ERIN, &w.e1, 6).await.expect("replies").is_empty());
    let notes = w.notes(ERIN).await;
    assert!(!notes.contains(&r1) && !notes.contains(&like), "{notes:?}");
    assert!(w.sees(ERIN, &w.b1).await, "a direct fetch is no feed");

    // One way: Bob and Carol as before.
    assert!(w.posts_in_feed(BOB).await.contains(&w.e1));
    assert!(w.sees(BOB, &w.e1).await);
    assert!(w.posts_in_feed(CAROL).await.contains(&w.b1));
    assert!(w.feed(CAROL).await.contains(&(w.c1.clone(), rp.clone())));
    assert_eq!(w.thread_replies(CAROL, &w.e1).await, vec![r1.clone()]);
    assert_eq!(w.count(CAROL, &w.e1).await, Some(1));

    // Bob off the list: unmuted at the list space's apply.
    w.host.delete(&w.g, ALICE, LISTITEM, &tid(11));
    w.sync().await;
    assert!(w.mutes().await.is_empty());
    assert_eq!(w.thread_replies(ERIN, &w.e1).await, vec![r1]);
    w.db.drop_db().await;
}

/// A block wins over a mute: the same list subscribed both ways blocks;
/// another list muting a blocked account mutes nothing; dropping the
/// block leaves the mute.
#[tokio::test]
async fn block_wins_over_mute() {
    let Some(w) = world("umbrae_list_mutes_block_wins").await else { return };
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(30), &subscription(&w.list, &w.listc, "mute"));
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(31), &subscription(&w.list, &w.listc, "block"));
    w.sync_me().await;
    assert_eq!(w.blocks().await, vec![(ERIN.to_string(), BOB.to_string())]);
    assert!(w.mutes().await.is_empty(), "the one list blocks");
    // A second list, Bob on it, muted; the first still blocks.
    let l2c = w.host.put(&w.g, ALICE, LIST, &tid(20), &json!({"$type": LIST, "purpose": "mod", "name": "more", "createdAt": AT}));
    w.host.put(&w.g, ALICE, LISTITEM, &tid(21), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(20), "createdAt": AT}));
    w.sync().await;
    let l2 = w.uri(ALICE, LIST, 20);
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(32), &subscription(&l2, &l2c, "mute"));
    w.sync_me().await;
    assert_eq!(w.blocks().await, vec![(ERIN.to_string(), BOB.to_string())]);
    assert!(w.mutes().await.is_empty(), "blocked, not muted");
    assert!(!w.sees(ERIN, &w.b1).await && !w.sees(BOB, &w.e1).await, "the block, both ways");
    // Without the block, the mute is left.
    w.host.delete(&w.em, ERIN, SUBSCRIPTION, &tid(30));
    w.host.delete(&w.em, ERIN, SUBSCRIPTION, &tid(31));
    w.sync_me().await;
    assert!(w.blocks().await.is_empty());
    assert_eq!(w.mutes().await, vec![(ERIN.to_string(), BOB.to_string())]);
    assert!(w.sees(BOB, &w.e1).await);
    w.db.drop_db().await;
}

/// A public mod list subscribed with `action: mute` mutes its held items;
/// a public curate list subscribed so mutes nothing.
#[tokio::test]
async fn a_public_mute_list_mutes() {
    let Some(w) = world("umbrae_list_mutes_public").await else { return };
    use crate::test_support::records::row_sql;
    let mut sql = crate::test_support::posts::intern_sql(DAN, "1");
    for (rkey, purpose) in [("3mbaaaaaaaam2", "app.bsky.graph.defs#modlist"), ("3mbaaaaaaaam3", "app.bsky.graph.defs#curatelist")] {
        sql += &row_sql("lists", LISTER, rkey, &[], &[("purpose", format!("'{purpose}'"))]);
        sql += &row_sql("list_items", LISTER, &format!("{rkey}1"), &[], &[
            ("list_rkey", crate::test_support::posts::key_sql(LISTER, rkey)),
            ("subject", format!("(SELECT id FROM dids WHERE did = '{DAN}')")),
        ]);
    }
    sqlx::raw_sql(&sql).execute(&w.u.pool).await.expect("lists");
    let cid = Cid::for_drisl(b"l");
    let modlist = format!("at://{LISTER}/app.bsky.graph.list/3mbaaaaaaaam2");
    let curate = format!("at://{LISTER}/app.bsky.graph.list/3mbaaaaaaaam3");
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(30), &subscription(&curate, &cid, "mute"));
    w.sync_me().await;
    assert!(w.mutes().await.is_empty(), "a curate list mutes nothing");
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(31), &subscription(&modlist, &cid, "mute"));
    w.sync_me().await;
    assert_eq!(w.mutes().await, vec![(ERIN.to_string(), DAN.to_string())]);
    assert!(w.blocks().await.is_empty());
    w.db.drop_db().await;
}

/// A list Erin doesn't subscribe to mutes nobody for her, a legacy mute
/// list included; subscribed it mutes, and deleting the subscription
/// lifts it.
#[tokio::test]
async fn an_unsubscribed_list_does_nothing() {
    let Some(w) = world("umbrae_list_mutes_unsubscribed").await else { return };
    let mc = w.host.put(&w.g, ALICE, LIST, &tid(20), &json!({"$type": LIST, "purpose": "mute", "name": "legacy", "createdAt": AT}));
    w.host.put(&w.g, ALICE, LISTITEM, &tid(21), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(20), "createdAt": AT}));
    w.sync().await;
    w.sync_me().await;
    assert!(w.mutes().await.is_empty() && w.blocks().await.is_empty());
    assert!(w.posts_in_feed(ERIN).await.contains(&w.b1));
    // Subscribed, then the subscription deleted: lifted.
    let legacy = w.uri(ALICE, LIST, 20);
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(30), &subscription(&legacy, &mc, "mute"));
    w.sync_me().await;
    assert_eq!(w.mutes().await, vec![(ERIN.to_string(), BOB.to_string())]);
    w.host.delete(&w.em, ERIN, SUBSCRIPTION, &tid(30));
    w.sync_me().await;
    assert!(w.mutes().await.is_empty());
    assert!(w.posts_in_feed(ERIN).await.contains(&w.b1));
    w.db.drop_db().await;
}
