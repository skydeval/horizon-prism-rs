//! The list follow exemption: a block list or a mute list never applies to
//! an account its subscriber follows, by a public follow or an Umbrae
//! follow in the subscriber's only-me space. Lifted both ways, read with
//! every check, so an unfollow applies the list again; a block of one
//! account is never lifted.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{group_policy, only_me_policy, only_me_space};
use umbrae::{Tri, ViewContext};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::context::Ctx;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::{Umbrae, blocklists, lists};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;
use crate::test_support::graph;

const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
const LISTER: &str = "did:plc:umbraelisterllllllllllll";
const POST: &str = "tools.umbrae.post";
const LIST: &str = "tools.umbrae.list";
const LISTITEM: &str = "tools.umbrae.listitem";
const SUBSCRIPTION: &str = "tools.umbrae.listSubscription";
const FOLLOW: &str = "tools.umbrae.follow";
const AT: &str = "2026-11-30T10:00:00.000Z";

fn subscription(list: &str, cid: &Cid, action: &str) -> Value {
    json!({"$type": SUBSCRIPTION, "list": {"uri": list, "cid": cid.to_string()}, "action": action, "createdAt": AT})
}

/// Alice's group (Bob, Carol and Erin write); Erin's post `e1` and Bob's
/// `b1`; Alice's mod list in the group with Bob on it; Erin's only-me
/// space, held, empty; Bob's only-me space, held, empty.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    em: SpaceRef,
    emid: i64,
    bm: SpaceRef,
    bmid: i64,
    e1: String,
    b1: String,
    list: String,
    listc: Cid,
}

/// What Erin's list against Bob does now.
#[derive(Debug, PartialEq, Eq)]
struct State {
    /// `Ctx` from Erin's side and from Bob's.
    erin_ctx: Tri,
    bob_ctx: Tri,
    /// Each sees the other's post.
    erin_sees: bool,
    bob_sees: bool,
    /// Bob's post in Erin's feed.
    in_feed: bool,
    /// Erin's held pair against Bob, as the batched lookups read it.
    listed: bool,
    muted: bool,
}

impl World {
    async fn sync_me(&self) {
        assert_eq!(self.u.sync_one(self.emid, true).await.expect("sync"), Synced::Done);
    }

    async fn sync_bob(&self) {
        assert_eq!(self.u.sync_one(self.bmid, true).await.expect("sync"), Synced::Done);
    }

    async fn sees(&self, viewer: &str, uri: &str) -> bool {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().is_some_and(|a| !a.is_empty())
    }

    async fn state(&self) -> State {
        let erin = Ctx::load(&self.u.pool, Some(ERIN), &[BOB.to_string()], false).await.expect("ctx");
        let bob = Ctx::load(&self.u.pool, Some(BOB), &[ERIN.to_string()], false).await.expect("ctx");
        let feed = self.u.feed(ERIN, None, 100, None).await.expect("feed");
        State {
            erin_ctx: erin.blocked(ERIN, BOB),
            bob_ctx: bob.blocked(BOB, ERIN),
            erin_sees: self.sees(ERIN, &self.b1).await,
            bob_sees: self.sees(BOB, &self.e1).await,
            in_feed: feed.items.iter().any(|i| i["post"]["uri"] == self.b1.as_str() && i["reason"]["uri"].as_str().is_none()),
            listed: !blocklists::listed(&self.u.pool, &[(ERIN.to_string(), BOB.to_string())]).await.expect("listed").is_empty(),
            muted: lists::muted_by(&self.u.pool, ERIN).await.expect("muted").contains(BOB),
        }
    }

    /// Erin's public follow of Bob, or Bob's of Erin.
    async fn follow(&self, author: &str, subject: &str) {
        graph::follow(&self.u.pool, author, subject, "3kfollow2222").await;
    }

    async fn unfollow(&self) {
        sqlx::query("DELETE FROM follows").execute(&self.u.pool).await.expect("unfollow");
    }

    /// Erin's Umbrae follow of Bob in her only-me space.
    async fn umbrae_follow(&self) {
        self.host.put(&self.em, ERIN, FOLLOW, &tid(40), &json!({"$type": FOLLOW, "subject": BOB, "createdAt": AT}));
        self.sync_me().await;
    }

    async fn umbrae_unfollow(&self) {
        self.host.delete(&self.em, ERIN, FOLLOW, &tid(40));
        self.sync_me().await;
    }
}

const BLOCKED: State = State { erin_ctx: Tri::Yes, bob_ctx: Tri::Yes, erin_sees: false, bob_sees: false, in_feed: false, listed: true, muted: false };
const MUTED: State = State { erin_ctx: Tri::No, bob_ctx: Tri::No, erin_sees: true, bob_sees: true, in_feed: false, listed: false, muted: true };
const CLEAR: State = State { erin_ctx: Tri::No, bob_ctx: Tri::No, erin_sees: true, bob_sees: true, in_feed: true, listed: false, muted: false };

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, true), (ERIN, true, true)]);
    host.put(&g, ERIN, POST, &tid(100), &post("erin one"));
    host.put(&g, BOB, POST, &tid(101), &post("bob one"));
    let listc = host.put(&g, ALICE, LIST, &tid(10), &json!({"$type": LIST, "purpose": "mod", "name": "mods", "createdAt": AT}));
    host.put(&g, ALICE, LISTITEM, &tid(11), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(10), "createdAt": AT}));
    let em = only_me_space(ERIN).expect("only-me");
    host.group(&em, &only_me_policy(), &[]);
    let bm = only_me_space(BOB).expect("only-me");
    host.group(&bm, &only_me_policy(), &[]);
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let (_, emid) = delegate(&host, &u, ERIN, &em).await;
    let (_, bmid) = delegate(&host, &u, BOB, &bm).await;
    let (gid, emid, bmid) = (gid.expect("group"), emid.expect("only-me"), bmid.expect("only-me"));
    u.sync_one(gid, false).await.expect("sync");
    u.sync_one(emid, false).await.expect("sync");
    u.sync_one(bmid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, ERIN]).await;
    u.backfill_mentions().await.expect("backfill");
    let e1 = g.record(ERIN, POST, &tid(100)).expect("uri").to_string();
    let b1 = g.record(BOB, POST, &tid(101)).expect("uri").to_string();
    let list = g.record(ALICE, LIST, &tid(10)).expect("uri").to_string();
    Some(World { db, host, u, em, emid, bm, bmid, e1, b1, list, listc })
}

/// Erin's own block list with Bob on it: Erin's public follow of Bob lifts
/// it both ways; unfollowing applies it again; so does her Umbrae follow,
/// and deleting that follow. Bob's follow of Erin, public or Umbrae, lifts
/// nothing.
#[tokio::test]
async fn a_follow_lifts_an_own_block_list() {
    let Some(w) = world("umbrae_list_follows_own").await else { return };
    assert_eq!(w.state().await, CLEAR);
    w.host.put(&w.em, ERIN, LIST, &tid(20), &json!({"$type": LIST, "purpose": "block", "name": "blocks", "createdAt": AT}));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(21), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(20), "createdAt": AT}));
    w.sync_me().await;
    assert_eq!(w.state().await, BLOCKED);
    // Erin follows Bob publicly: lifted both ways.
    w.follow(ERIN, BOB).await;
    assert_eq!(w.state().await, CLEAR, "a public follow");
    w.unfollow().await;
    assert_eq!(w.state().await, BLOCKED, "unfollowed");
    // By an Umbrae follow in her only-me space.
    w.umbrae_follow().await;
    assert_eq!(w.state().await, CLEAR, "an Umbrae follow");
    w.umbrae_unfollow().await;
    assert_eq!(w.state().await, BLOCKED, "the Umbrae follow deleted");
    // Only the target follows: the list stands.
    w.follow(BOB, ERIN).await;
    w.host.put(&w.bm, BOB, FOLLOW, &tid(41), &json!({"$type": FOLLOW, "subject": ERIN, "createdAt": AT}));
    w.sync_bob().await;
    assert_eq!(w.state().await, BLOCKED, "Bob's follows of Erin");
    w.db.drop_db().await;
}

/// A public answer (`getRelationships`) is lifted by a public follow only:
/// Erin's Umbrae follow of Bob lifts her list block of him for every other
/// read, never for one anyone may ask for.
#[tokio::test]
async fn an_umbrae_follow_never_lifts_a_public_answer() {
    use crate::hydration::interactions::{Follows, lift_followed_inbound};
    let Some(w) = world("umbrae_list_follows_public_answer").await else { return };
    let blockers = || [(ERIN.to_string(), w.list.clone())].into_iter().collect::<std::collections::HashMap<_, _>>();
    w.umbrae_follow().await;
    let mut public = blockers();
    lift_followed_inbound(&w.u.pool, BOB, &mut public, Follows::Public).await;
    assert!(public.contains_key(ERIN), "an Umbrae follow is not shown in a public answer");
    let mut any = blockers();
    lift_followed_inbound(&w.u.pool, BOB, &mut any, Follows::Any).await;
    assert!(any.is_empty(), "it lifts the list for Bob's own reads");
    w.follow(ERIN, BOB).await;
    let mut public = blockers();
    lift_followed_inbound(&w.u.pool, BOB, &mut public, Follows::Public).await;
    assert!(public.is_empty(), "a public follow lifts a public answer");
    w.db.drop_db().await;
}

/// Alice's mod list subscribed by Erin, as a block then as a mute: Erin's
/// follow lifts each, and the unfollow applies each again.
#[tokio::test]
async fn a_follow_lifts_a_subscribed_list() {
    let Some(w) = world("umbrae_list_follows_subscribed").await else { return };
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(30), &subscription(&w.list, &w.listc, "block"));
    w.sync_me().await;
    assert_eq!(w.state().await, BLOCKED);
    w.follow(ERIN, BOB).await;
    assert_eq!(w.state().await, CLEAR, "a public follow lifts a subscribed block");
    w.unfollow().await;
    assert_eq!(w.state().await, BLOCKED);
    w.umbrae_follow().await;
    assert_eq!(w.state().await, CLEAR, "an Umbrae follow lifts a subscribed block");
    w.umbrae_unfollow().await;
    assert_eq!(w.state().await, BLOCKED);
    // Now as a mute.
    w.host.delete(&w.em, ERIN, SUBSCRIPTION, &tid(30));
    w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(31), &subscription(&w.list, &w.listc, "mute"));
    w.sync_me().await;
    assert_eq!(w.state().await, MUTED);
    w.follow(ERIN, BOB).await;
    assert_eq!(w.state().await, CLEAR, "a public follow lifts a subscribed mute");
    w.unfollow().await;
    assert_eq!(w.state().await, MUTED);
    w.umbrae_follow().await;
    assert_eq!(w.state().await, CLEAR, "an Umbrae follow lifts a subscribed mute");
    w.umbrae_unfollow().await;
    assert_eq!(w.state().await, MUTED);
    // Only the target follows: still muted.
    w.follow(BOB, ERIN).await;
    assert_eq!(w.state().await, MUTED, "Bob's follow of Erin");
    w.db.drop_db().await;
}

/// A public mod list subscribed in only-me, as a block and as a mute: the
/// subscriber's follow lifts it.
#[tokio::test]
async fn a_follow_lifts_a_public_list() {
    let Some(w) = world("umbrae_list_follows_public").await else { return };
    use crate::test_support::records::row_sql;
    let rkey = "3mbaaaaaaaam2";
    let mut sql = crate::test_support::posts::intern_sql(DAN, "1");
    sql += &row_sql("lists", LISTER, rkey, &[], &[("purpose", "'app.bsky.graph.defs#modlist'".to_string())]);
    sql += &row_sql("list_items", LISTER, &format!("{rkey}1"), &[], &[
        ("list_rkey", crate::test_support::posts::key_sql(LISTER, rkey)),
        ("subject", format!("(SELECT id FROM dids WHERE did = '{DAN}')")),
    ]);
    sqlx::raw_sql(&sql).execute(&w.u.pool).await.expect("lists");
    let modlist = format!("at://{LISTER}/app.bsky.graph.list/{rkey}");
    let cid = Cid::for_drisl(b"l");
    let pair = [(ERIN.to_string(), DAN.to_string())];
    for (n, action) in [(30, "block"), (31, "mute")] {
        w.host.put(&w.em, ERIN, SUBSCRIPTION, &tid(n), &subscription(&modlist, &cid, action));
        w.sync_me().await;
        let on = if action == "block" { (true, false) } else { (false, true) };
        assert_eq!(applied(&w, &pair).await, on, "{action}");
        graph::follow(&w.u.pool, ERIN, DAN, "3kfollow2222").await;
        assert_eq!(applied(&w, &pair).await, (false, false), "{action}: followed");
        w.unfollow().await;
        assert_eq!(applied(&w, &pair).await, on, "{action}: unfollowed");
        w.host.put(&w.em, ERIN, FOLLOW, &tid(40), &json!({"$type": FOLLOW, "subject": DAN, "createdAt": AT}));
        w.sync_me().await;
        assert_eq!(applied(&w, &pair).await, (false, false), "{action}: an Umbrae follow");
        w.host.delete(&w.em, ERIN, FOLLOW, &tid(40));
        w.host.delete(&w.em, ERIN, SUBSCRIPTION, &tid(n));
        w.sync_me().await;
        assert_eq!(applied(&w, &pair).await, (false, false), "{action}: unsubscribed");
    }
    w.db.drop_db().await;
}

/// `(listed, muted)` for Erin's pair `pair` against Dan.
async fn applied(w: &World, pair: &[(String, String)]) -> (bool, bool) {
    (!blocklists::listed(&w.u.pool, pair).await.expect("listed").is_empty(), lists::muted_by(&w.u.pool, ERIN).await.expect("muted").contains(DAN))
}

/// A block of one account is never lifted by a follow: Erin's public
/// block of Bob, and her block space's.
#[tokio::test]
async fn a_follow_never_lifts_a_block_of_one() {
    let Some(w) = world("umbrae_list_follows_single").await else { return };
    w.follow(ERIN, BOB).await;
    w.umbrae_follow().await;
    assert_eq!(w.state().await, CLEAR);
    graph::block(&w.u.pool, ERIN, BOB, "3kblock22222").await;
    let s = w.state().await;
    assert_eq!((s.erin_ctx, s.bob_ctx, s.erin_sees, s.bob_sees), (Tri::Yes, Tri::Yes, false, false), "a public block: {s:?}");
    sqlx::query("DELETE FROM blocks").execute(&w.u.pool).await.expect("unblock");
    assert_eq!(w.state().await, CLEAR);
    crate::private_contract::blocklists::testing::test_hide(&w.u.pool, ERIN, BOB, true).await;
    let s = w.state().await;
    assert_eq!((s.erin_ctx, s.bob_ctx, s.erin_sees, s.bob_sees, s.listed), (Tri::Yes, Tri::Yes, false, false, true), "a block space's: {s:?}");
    assert!(blocklists::hidden_only(&w.u.pool, &[(ERIN.to_string(), BOB.to_string())]).await.expect("hidden").contains(&(ERIN.to_string(), BOB.to_string())));
    w.db.drop_db().await;
}

/// A pair both on a block list and in the block space: a follow lifts the
/// list's, and the block space's stands, now a block space's only.
#[tokio::test]
async fn a_follow_leaves_the_block_space_pair() {
    let Some(w) = world("umbrae_list_follows_both").await else { return };
    w.host.put(&w.em, ERIN, LIST, &tid(20), &json!({"$type": LIST, "purpose": "block", "name": "blocks", "createdAt": AT}));
    w.host.put(&w.em, ERIN, LISTITEM, &tid(21), &json!({"$type": LISTITEM, "subject": BOB, "list": tid(20), "createdAt": AT}));
    w.sync_me().await;
    crate::private_contract::blocklists::testing::test_hide(&w.u.pool, ERIN, BOB, true).await;
    let pair = [(ERIN.to_string(), BOB.to_string())];
    assert!(blocklists::hidden_only(&w.u.pool, &pair).await.expect("hidden").is_empty(), "listed too");
    w.follow(ERIN, BOB).await;
    assert_eq!(blocklists::hidden_only(&w.u.pool, &pair).await.expect("hidden").len(), 1, "the block space's only");
    assert_eq!(w.state().await, BLOCKED);
    w.db.drop_db().await;
}
