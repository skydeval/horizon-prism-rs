//! umbrae-sync §31: hidden block lists, enforced.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{group_policy, only_me_policy, only_me_space};
use umbrae::{Tri, ViewContext};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::context::Ctx;
use super::super::engine::{Synced, V041_RESYNC_KEY};
use super::super::fake::{Host, tid};
use super::super::{Umbrae, blocklists};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const ZED: &str = "did:plc:umbraezedzzzzzzzzzzzzzzzz";
const POST: &str = "tools.umbrae.post";
const LIKE: &str = "tools.umbrae.like";
const REPOST: &str = "tools.umbrae.repost";
const LIST: &str = "tools.umbrae.list";
const LISTITEM: &str = "tools.umbrae.listitem";
const EXEMPTION: &str = "tools.umbrae.exemption";
const AT: &str = "2026-11-14T10:00:00.000Z";

fn later(min: u32) -> String {
    format!("2026-11-14T11:{min:02}:00.000Z")
}

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

fn reply(text: &str, parent: (&str, &Cid), root: (&str, &Cid), when: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": when, "reply": {"root": sref(root.0, root.1), "parent": sref(parent.0, parent.1)}})
}

fn list(purpose: &str) -> Value {
    json!({"$type": LIST, "purpose": purpose, "name": "list", "createdAt": AT})
}

fn item(subject: &str, list: &str) -> Value {
    json!({"$type": LISTITEM, "subject": subject, "list": list, "createdAt": AT})
}

fn exemption(subject: &str, list_uri: &str) -> Value {
    json!({"$type": EXEMPTION, "subject": subject, "kind": {"$type": "tools.umbrae.exemption#list", "list": list_uri}, "createdAt": AT})
}

/// The group (Alice's; Bob and Erin write, Carol reads); Erin's post `e1`
/// and Bob's `b1`; Erin's only-me space, held but with nothing in it.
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
    b1c: Cid,
}

impl World {
    fn uri(&self, repo: &str, collection: &str, n: u64) -> String {
        self.g.record(repo, collection, &tid(n)).expect("uri").to_string()
    }

    fn list_uri(&self, n: u64) -> String {
        self.em.record(ERIN, LIST, &tid(n)).expect("uri").to_string()
    }

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn sync_me(&self) {
        assert_eq!(self.u.sync_one(self.emid, false).await.expect("sync"), Synced::Done);
    }

    async fn checked(&self, uri: &str) -> String {
        sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&self.u.pool).await.expect("checked")
    }

    async fn blocked(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT owner, blocked FROM private_umbrae_blocks ORDER BY owner, blocked").fetch_all(&self.u.pool).await.expect("blocks")
    }

    async fn view(&self, viewer: &str, uri: &str) -> Option<Value> {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().and_then(|a| a.first().cloned())
    }

    /// `(post uri, repost uri or "")` of a feed's first page.
    async fn feed(&self, viewer: &str, actor: Option<&str>) -> Vec<(String, String)> {
        let page = match actor {
            Some(a) => self.u.author_feed(viewer, a, 100, None).await,
            None => self.u.feed(viewer, None, 100, None).await,
        }
        .expect("feed");
        page.items.iter().map(|i| (i["post"]["uri"].as_str().expect("post").to_string(), i["reason"]["uri"].as_str().unwrap_or_default().to_string())).collect()
    }

    async fn notes(&self, who: &str) -> Vec<(String, String)> {
        let (page, _) = self.u.notifications(who, 100, None).await.expect("notifications");
        page.items.iter().map(|n| (n["reason"].as_str().expect("reason").to_string(), n["uri"].as_str().expect("uri").to_string())).collect()
    }

    async fn thread_replies(&self, viewer: &str, uri: &str) -> Option<Vec<String>> {
        let (node, _) = self.u.thread(viewer, uri, 6, 80).await.expect("thread")?;
        Some(tops(node["replies"].as_array().expect("replies")))
    }

    async fn replies(&self, viewer: &str, uri: &str) -> Vec<String> {
        tops(&self.u.get_replies(viewer, uri, 6).await.expect("replies"))
    }

    async fn count(&self, viewer: &str, uri: &str) -> Option<usize> {
        self.u.reply_counts(viewer, &[uri.to_string()]).await.expect("counts").get(uri).copied()
    }
}

fn tops(nodes: &[Value]) -> Vec<String> {
    nodes.iter().map(|n| n["post"]["uri"].as_str().expect("uri").to_string()).collect()
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let e1c = host.put(&g, ERIN, POST, &tid(100), &post("erin one"));
    let b1c = host.put(&g, BOB, POST, &tid(101), &post("bob one"));
    let em = only_me_space(ERIN).expect("only-me");
    host.group(&em, &only_me_policy(), &[]);
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let (_, emid) = delegate(&host, &u, ERIN, &em).await;
    let (gid, emid) = (gid.expect("group"), emid.expect("only-me"));
    u.sync_one(gid, false).await.expect("sync");
    u.sync_one(emid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, ERIN]).await;
    u.backfill_mentions().await.expect("backfill");
    let e1 = g.record(ERIN, POST, &tid(100)).expect("uri").to_string();
    let b1 = g.record(BOB, POST, &tid(101)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, em, emid, e1, e1c, b1, b1c })
}

/// Lists, items and exemptions are held only from their owner's only-me
/// space, by the owner; anywhere else they are `invalid`. Mute lists and
/// exemptions derive nothing; the owner is never listed.
#[tokio::test]
async fn lists_are_held_from_only_me() {
    let Some(w) = world("umbrae_block_lists_held").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(12), &item(ERIN, &tid(10)));
    w.host.put(&w.em, ERIN, LIST, &tid(13), &list("mute"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(14), &item(CAROL, &tid(13)));
    w.host.put(&w.em, ERIN, EXEMPTION, &tid(15), &exemption(DAVE, &w.list_uri(13)));
    // Someone else's list in Erin's only-me, and a list in the group.
    w.host.put(&w.em, BOB, LIST, &tid(16), &list("block"));
    w.host.put(&w.g, ERIN, LIST, &tid(17), &list("block"));
    w.host.put(&w.g, ERIN, LISTITEM, &tid(18), &item(BOB, &tid(17)));
    w.sync_me().await;
    w.sync().await;
    let at = |repo: &str, c: &str, n: u64| w.em.record(repo, c, &tid(n)).expect("uri").to_string();
    assert_eq!(w.checked(&at(ERIN, LIST, 10)).await, "list");
    assert_eq!(w.checked(&at(ERIN, LISTITEM, 11)).await, "listitem");
    assert_eq!(w.checked(&at(ERIN, EXEMPTION, 15)).await, "exemption");
    assert_eq!(w.checked(&at(BOB, LIST, 16)).await, "invalid", "not the owner's");
    // Umbrae v0.7.0: a list may live in a group too (its audience is the
    // group's); it blocks nobody for its owner.
    assert_eq!(w.checked(&w.uri(ERIN, LIST, 17)).await, "list", "a group's list");
    assert_eq!(w.checked(&w.uri(ERIN, LISTITEM, 18)).await, "listitem");
    // Only Bob: not Erin herself, not the mute list's Carol.
    assert_eq!(w.blocked().await, vec![(ERIN.to_string(), BOB.to_string())]);
    let space: i64 = sqlx::query_scalar("SELECT space_id FROM private_umbrae_blocks").fetch_one(&w.u.pool).await.expect("space");
    assert_eq!(space, w.emid);
    // Never served: no list row in any feed, thread or view.
    assert!(w.view(ERIN, &at(ERIN, LIST, 10)).await.is_none());
    assert!(w.feed(ERIN, Some(ERIN)).await.iter().all(|(p, _)| p == &w.e1), "{:?}", w.feed(ERIN, Some(ERIN)).await);
    // Deleting the only-me space clears its pairs.
    w.u.delete_space(w.emid).await.expect("delete");
    assert!(w.blocked().await.is_empty());
    w.db.drop_db().await;
}

/// In `Ctx`, a listed pair is a block both ways; it never makes an
/// unknown direction known.
#[tokio::test]
async fn listed_pairs_are_blocks_in_ctx() {
    let Some(w) = world("umbrae_block_lists_ctx").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(12), &item(ZED, &tid(10)));
    w.sync_me().await;
    let dids = [BOB, CAROL, ZED].map(str::to_string);
    let ctx = Ctx::load(&w.u.pool, Some(ERIN), &dids, false).await.expect("ctx");
    assert_eq!(ctx.blocked(ERIN, BOB), Tri::Yes);
    assert_eq!(ctx.blocked(BOB, ERIN), Tri::Yes);
    assert_eq!(ctx.blocked(ERIN, CAROL), Tri::No);
    assert_eq!(ctx.blocked(ERIN, ZED), Tri::Yes, "a listed non-member");
    let ctx = Ctx::load(&w.u.pool, Some(BOB), &[ERIN.to_string(), CAROL.to_string()], false).await.expect("ctx");
    assert_eq!((ctx.blocked(BOB, ERIN), ctx.blocked(BOB, CAROL)), (Tri::Yes, Tri::No), "seen from the listed side");
    // Unlisted, a non-member stays unknown.
    w.host.delete(&w.em, ERIN, LISTITEM, &tid(12));
    w.sync_me().await;
    let ctx = Ctx::load(&w.u.pool, Some(ERIN), &dids, false).await.expect("ctx");
    assert_eq!(ctx.blocked(ERIN, ZED), Tri::Unknown);
    w.db.drop_db().await;
}

/// Erin lists Bob: (1) neither sees the other's hidden posts anywhere;
/// (2) Bob's reply (with its subtree), like, repost and quote on Erin's
/// post are gone for Carol too, counts drop, the quote's embed is
/// the block notice, and Erin gets no notification from Bob. A `#list`
/// exemption lifts it, and so does deleting the item or the list.
#[tokio::test]
async fn a_block_list_blocks_both_ways_and_drops_interactions() {
    let Some(w) = world("umbrae_block_lists_enforced").await else { return };
    let (e1, e1c) = (w.e1.clone(), w.e1c);
    let r1c = w.host.put(&w.g, BOB, POST, &tid(200), &reply("bob replies", (&e1, &e1c), (&e1, &e1c), &later(1)));
    let r1 = w.uri(BOB, POST, 200);
    w.host.put(&w.g, BOB, LIKE, &tid(201), &json!({"$type": LIKE, "subject": sref(&e1, &e1c), "createdAt": later(2)}));
    w.host.put(&w.g, BOB, REPOST, &tid(202), &json!({"$type": REPOST, "subject": sref(&e1, &e1c), "createdAt": later(3)}));
    w.host.put(&w.g, BOB, POST, &tid(203), &json!({"$type": POST, "text": "bob quotes", "createdAt": later(4), "embed": {"$type": "app.bsky.embed.record", "record": sref(&e1, &e1c)}}));
    w.host.put(&w.g, ALICE, POST, &tid(205), &reply("under bob", (&r1, &r1c), (&e1, &e1c), &later(5)));
    let a2c = w.host.put(&w.g, ALICE, POST, &tid(206), &reply("alice replies", (&e1, &e1c), (&e1, &e1c), &later(6)));
    let a2 = w.uri(ALICE, POST, 206);
    w.host.put(&w.g, BOB, POST, &tid(209), &reply("bob under alice", (&a2, &a2c), (&e1, &e1c), &later(7)));
    w.host.put(&w.g, ALICE, POST, &tid(207), &json!({"$type": POST, "text": "alice quotes", "createdAt": later(8), "embed": {"$type": "app.bsky.embed.record", "record": sref(&e1, &e1c)}}));
    let b1 = w.b1.clone();
    w.host.put(&w.g, ERIN, POST, &tid(208), &reply("erin to bob", (&b1, &w.b1c), (&b1, &w.b1c), &later(9)));
    w.sync().await;
    let i = Ids {
        e1: e1.clone(),
        b1: b1.clone(),
        r1: r1.clone(),
        like: w.uri(BOB, LIKE, 201),
        rp: w.uri(BOB, REPOST, 202),
        q1: w.uri(BOB, POST, 203),
        a1: w.uri(ALICE, POST, 205),
        a2: a2.clone(),
        rb: w.uri(BOB, POST, 209),
        q2: w.uri(ALICE, POST, 207),
        er: w.uri(ERIN, POST, 208),
    };
    let Ids { like, rp, q1, rb, er, .. } = i.clone();

    // An only-me space with no list in it (or none delegated): nothing.
    let before = w.view(CAROL, &e1).await.expect("e1");
    assert_eq!((before["likeCount"].as_i64(), before["repostCount"].as_i64(), before["quoteCount"].as_i64()), (Some(1), Some(1), Some(2)));
    assert_eq!(w.thread_replies(CAROL, &e1).await, Some(vec![r1.clone(), a2.clone()]));
    assert_eq!(w.replies(CAROL, &a2).await, vec![rb.clone()]);
    assert!(w.feed(CAROL, None).await.contains(&(e1.clone(), rp.clone())));
    let erin = w.notes(ERIN).await;
    for uri in [&r1, &like, &rp, &q1] {
        assert!(erin.iter().any(|(_, u)| u == uri), "{uri} {erin:?}");
    }
    assert!(w.notes(BOB).await.iter().any(|(_, u)| *u == er));
    assert!(w.notes(ALICE).await.iter().any(|(_, u)| *u == rb));

    // Erin's block list, with Bob on it.
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.sync_me().await;
    assert_blocked(&w, &i).await;
    assert_eq!(w.blocked().await, vec![(ERIN.to_string(), BOB.to_string())]);

    // A mute list with Bob does nothing.
    w.host.delete(&w.em, ERIN, LISTITEM, &tid(11));
    w.host.put(&w.em, ERIN, LIST, &tid(12), &list("mute"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(13), &item(BOB, &tid(12)));
    w.sync_me().await;
    assert!(w.blocked().await.is_empty(), "deleting the item lifts it; a mute list blocks no one");
    let e = w.view(CAROL, &e1).await.expect("e1");
    assert_eq!((e["likeCount"].as_i64(), e["repostCount"].as_i64(), e["quoteCount"].as_i64()), (Some(1), Some(1), Some(2)));
    assert!(w.view(BOB, &e1).await.is_some());
    // Back on the block list: blocked again.
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.sync_me().await;
    assert_blocked(&w, &i).await;
    // A #list exemption naming that list lifts it; one naming the mute
    // list, or a public list, does not.
    w.host.put(&w.em, ERIN, EXEMPTION, &tid(14), &exemption(BOB, &w.list_uri(12)));
    w.host.put(&w.em, ERIN, EXEMPTION, &tid(15), &exemption(BOB, "at://did:plc:umbraepublicpppppppppppp/app.bsky.graph.list/3kpublic"));
    w.sync_me().await;
    assert_eq!(w.blocked().await.len(), 1);
    w.host.put(&w.em, ERIN, EXEMPTION, &tid(16), &exemption(BOB, &w.list_uri(10)));
    w.sync_me().await;
    assert!(w.blocked().await.is_empty(), "exempt");
    assert!(w.view(BOB, &e1).await.is_some());
    assert_eq!(w.thread_replies(CAROL, &e1).await, Some(vec![r1.clone(), a2.clone()]));
    // Without the exemption, then without the list: lifted at the apply.
    w.host.delete(&w.em, ERIN, EXEMPTION, &tid(16));
    w.sync_me().await;
    assert_blocked(&w, &i).await;
    w.host.delete(&w.em, ERIN, LIST, &tid(10));
    w.sync_me().await;
    assert!(w.blocked().await.is_empty(), "the list deleted");
    assert_eq!(w.view(CAROL, &q1).await.expect("q1")["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    w.db.drop_db().await;
}

/// The URIs of the enforcement test.
#[derive(Clone)]
struct Ids {
    e1: String,
    b1: String,
    r1: String,
    like: String,
    rp: String,
    q1: String,
    a1: String,
    a2: String,
    rb: String,
    q2: String,
    er: String,
}

/// Everything Erin's block list of Bob does, while it stands.
async fn assert_blocked(w: &World, i: &Ids) {
    let Ids { e1, b1, r1, like, rp, q1, a1, a2, rb, q2, er } = i.clone();
    // (1) Bob sees none of Erin's, Erin none of Bob's.
    assert!(w.view(BOB, &e1).await.is_none() && w.view(ERIN, &b1).await.is_none());
    assert!(w.thread_replies(BOB, &e1).await.is_none() && w.replies(BOB, &e1).await.is_empty());
    assert!(w.feed(BOB, Some(ERIN)).await.is_empty() && w.feed(ERIN, Some(BOB)).await.is_empty());
    assert!(!w.feed(BOB, None).await.iter().any(|(p, _)| *p == e1));
    assert!(!w.feed(ERIN, None).await.iter().any(|(p, r)| *p == b1 || *p == q1 || *r == rp));
    let embed = w.view(BOB, &q2).await.expect("q2")["embed"]["record"].clone();
    // To Bob, Alice's quote of Erin's post is the block notice, as for a public block.
    assert_eq!(embed, json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": e1, "blocked": true, "author": {"did": ERIN, "viewer": {"blockedBy": true, "blocking": false}}}));
    assert!(!w.notes(BOB).await.iter().any(|(_, u)| *u == er), "no notification from Erin");
    // (2) For Carol: Bob's reply and its subtree, his reply under Alice's
    // reply (the root is Erin's), like, repost and quote are gone from
    // Erin's post.
    let e = w.view(CAROL, &e1).await.expect("e1");
    assert_eq!((e["likeCount"].as_i64(), e["repostCount"].as_i64(), e["quoteCount"].as_i64()), (Some(0), Some(0), Some(1)), "{e}");
    assert_eq!(w.thread_replies(CAROL, &e1).await, Some(vec![a2.clone()]));
    assert_eq!(w.replies(CAROL, &e1).await, vec![a2.clone()]);
    assert!(w.replies(CAROL, &a2).await.is_empty());
    assert_eq!(w.replies(CAROL, &r1).await, vec![a1.clone()], "asked for directly, a1 is Alice's reply to Bob");
    assert_eq!((w.count(CAROL, &e1).await, w.count(CAROL, &a2).await), (Some(1), None));
    assert!(!w.feed(CAROL, None).await.iter().any(|(_, r)| *r == rp));
    assert!(!w.feed(CAROL, Some(BOB)).await.iter().any(|(_, r)| *r == rp));
    // The quote post stays, its embed blocked for every viewer.
    let q = w.view(CAROL, &q1).await.expect("q1 stays");
    assert_eq!(q["embed"]["record"], json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": e1, "blocked": true, "author": {"did": ERIN, "viewer": {"blockedBy": false, "blocking": false}}}));
    assert_eq!(w.view(BOB, &q1).await.expect("his own")["embed"]["record"]["$type"], "tools.umbrae.community.defs#blockedPost");
    assert_eq!(w.view(CAROL, &q2).await.expect("q2")["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    // Erin gets no notification from Bob; Alice none for his reply under
    // Erin's thread.
    let erin = w.notes(ERIN).await;
    for uri in [&r1, &like, &rp, &q1] {
        assert!(!erin.iter().any(|(_, u)| u == uri), "{uri} {erin:?}");
    }
    assert!(erin.iter().any(|(_, u)| *u == a2), "Alice's still does: {erin:?}");
    assert!(!w.notes(ALICE).await.iter().any(|(_, u)| *u == rb));
}

/// The group's authority listing a member hides the whole group from them.
#[tokio::test]
async fn the_authority_listing_a_member_hides_the_group() {
    let Some(w) = world("umbrae_block_lists_authority").await else { return };
    assert!(w.view(BOB, &w.b1).await.is_some());
    let am = only_me_space(ALICE).expect("only-me");
    w.host.group(&am, &only_me_policy(), &[]);
    w.host.put(&am, ALICE, LIST, &tid(10), &list("block"));
    w.host.put(&am, ALICE, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    let (_, amid) = delegate(&w.host, &w.u, ALICE, &am).await;
    assert_eq!(w.u.sync_one(amid.expect("id"), false).await.expect("sync"), Synced::Done);
    let spaces = w.u.spaces_view(BOB).await.expect("spaces");
    assert!(!spaces["spaces"].as_array().expect("spaces").iter().any(|s| s["uri"] == w.g.to_string().as_str()), "{spaces}");
    assert!(w.view(BOB, &w.b1).await.is_none() && w.view(BOB, &w.e1).await.is_none(), "not even his own");
    assert!(w.feed(BOB, None).await.is_empty());
    assert!(w.view(CAROL, &w.b1).await.is_some(), "the others are unaffected");
    w.db.drop_db().await;
}

/// `purge_account` clears an owner's pairs and every pair listing a
/// deleted account.
#[tokio::test]
async fn purge_account_clears_pairs() {
    let Some(w) = world("umbrae_block_lists_purge").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(12), &item(CAROL, &tid(10)));
    w.sync_me().await;
    assert_eq!(w.blocked().await.len(), 2);
    w.u.purge_account(BOB).await.expect("purge");
    assert_eq!(w.blocked().await, vec![(ERIN.to_string(), CAROL.to_string())]);
    w.u.purge_account(ERIN).await.expect("purge");
    assert!(w.blocked().await.is_empty());
    w.db.drop_db().await;
}

/// The v0.4.1 re-sync: queued once, for held only-me spaces only; lists
/// held `other` at v0.4.0 are held as themselves and enforced.
#[tokio::test]
async fn v041_resync() {
    let Some(w) = world("umbrae_block_lists_resync").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.sync_me().await;
    // As v0.4.0 held them.
    sqlx::query("UPDATE private_space_records SET checked = 'other' WHERE space_id = $1 AND collection IN ($2, $3)")
        .bind(w.emid)
        .bind(LIST)
        .bind(LISTITEM)
        .execute(&w.u.pool)
        .await
        .expect("as v0.4.0");
    sqlx::query("DELETE FROM private_umbrae_blocks").execute(&w.u.pool).await.expect("clear");
    w.sync_me().await;
    assert!(w.blocked().await.is_empty(), "an op-log sync with no change leaves `other` rows as they are");
    assert_eq!(w.u.resync_v041().await.expect("queue"), vec![w.emid], "only-me spaces only");
    assert!(w.u.resync_v041().await.expect("again").is_empty(), "once");
    let flag: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(V041_RESYNC_KEY).fetch_optional(&w.u.pool).await.expect("flag");
    assert_eq!(flag, Some(json!("done")));
    assert_eq!(w.u.sync_one(w.emid, true).await.expect("full"), Synced::Done);
    assert_eq!(w.checked(&w.list_uri(10)).await, "list");
    assert_eq!(w.blocked().await, vec![(ERIN.to_string(), BOB.to_string())]);
    assert!(w.view(BOB, &w.e1).await.is_none());
    w.db.drop_db().await;
}

/// The batched lookups: one pair set, read once.
#[tokio::test]
async fn listed_pairs_lookup() {
    let Some(w) = world("umbrae_block_lists_lookup").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(10), &list("block"));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    w.sync_me().await;
    let pairs = vec![(ERIN.to_string(), BOB.to_string()), (BOB.to_string(), ERIN.to_string()), (ERIN.to_string(), CAROL.to_string())];
    let got = blocklists::listed(&w.u.pool, &pairs).await.expect("listed");
    assert_eq!(got.len(), 1);
    assert!(got.contains(&(ERIN.to_string(), BOB.to_string())));
    assert!(blocklists::listed(&w.u.pool, &[]).await.expect("none").is_empty());
    w.db.drop_db().await;
}
