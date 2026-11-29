//! Umbrae v0.10.6: hidden blocks, the hidden status, pinned posts, public
//! mod-list subscriptions, and the new community records.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{blocks_space, group_policy, only_me_policy, only_me_space};
use umbrae::{Tri, ViewContext};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::context::Ctx;
use super::super::delegations::Status;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::{Kind, Umbrae};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const POST: &str = "tools.umbrae.post";
const BLOCK: &str = "app.bsky.graph.block";
const AT: &str = "2026-11-28T10:00:00.000Z";

fn block(subject: &str) -> Value {
    json!({"$type": BLOCK, "subject": subject, "createdAt": AT})
}

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

/// Alice's group (Bob and Erin write, Carol reads), Erin's post `e1`, and
/// Erin's block space, held on her own delegation.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    bs: SpaceRef,
    bsid: i64,
    e1: String,
    e1c: Cid,
}

impl World {
    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn sync_blocks(&self) {
        assert_eq!(self.u.sync_one(self.bsid, false).await.expect("sync"), Synced::Done);
    }

    async fn pairs(&self) -> Vec<(String, String, bool)> {
        sqlx::query_as("SELECT owner, blocked, hidden FROM private_umbrae_blocks ORDER BY owner, blocked, hidden").fetch_all(&self.u.pool).await.expect("blocks")
    }

    async fn view(&self, viewer: &str, uri: &str) -> Option<Value> {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().and_then(|a| a.first().cloned())
    }
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let e1c = host.put(&g, ERIN, POST, &tid(100), &post("erin one"));
    let bs = blocks_space(ERIN).expect("blocks");
    host.group(&bs, &only_me_policy(), &[]);
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("group");
    u.sync_one(gid, false).await.expect("sync");
    // Only the owner's delegation is taken for a block space.
    assert_eq!(delegate(&host, &u, BOB, &bs).await.0, Status::Invalid, "another's delegation");
    let (status, bsid) = delegate(&host, &u, ERIN, &bs).await;
    assert_eq!(status, Status::Ok);
    let bsid = bsid.expect("blocks");
    people(&u.pool, &[ALICE, BOB, CAROL, ERIN]).await;
    let e1 = g.record(ERIN, POST, &tid(100)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, bs, bsid, e1, e1c })
}

/// The block space is its own kind, held on the owner's delegation; its
/// valid blocks become hidden pairs, one of the owner, someone else's or one
/// elsewhere count for nothing; deleting the space unblocks.
#[tokio::test]
async fn the_block_space_holds_hidden_blocks() {
    let Some(w) = world("umbrae_v0106_block_space").await else { return };
    assert_eq!(w.u.held(w.bsid).expect("held").kind, Kind::Blocks);
    w.host.put(&w.bs, ERIN, BLOCK, &tid(10), &block(BOB));
    w.host.put(&w.bs, ERIN, BLOCK, &tid(11), &block(ERIN));
    let em = only_me_space(ERIN).expect("only-me");
    w.host.group(&em, &only_me_policy(), &[]);
    w.host.put(&em, ERIN, BLOCK, &tid(12), &block(CAROL));
    w.sync_blocks().await;
    let checked: Vec<(String, String)> = sqlx::query_as("SELECT rkey, checked FROM private_space_records WHERE space_id = $1 AND collection = $2 ORDER BY rkey")
        .bind(w.bsid)
        .bind(BLOCK)
        .fetch_all(&w.u.pool)
        .await
        .expect("rows");
    assert_eq!(checked, vec![(tid(10), "block".to_string()), (tid(11), "invalid".to_string())]);
    assert_eq!(w.pairs().await, vec![(ERIN.to_string(), BOB.to_string(), true)]);
    // In `Ctx`, a block both ways; `public` leaves it out.
    let ctx = Ctx::load(&w.u.pool, Some(BOB), &[ERIN.to_string(), CAROL.to_string()], false).await.expect("ctx");
    assert_eq!((ctx.blocked(BOB, ERIN), ctx.blocked(ERIN, BOB)), (Tri::Yes, Tri::Yes));
    assert_eq!(ctx.public().blocked(BOB, ERIN), Tri::No);
    assert!(ctx.hides(ERIN, BOB) && !ctx.hides(BOB, ERIN));
    // Bob no longer sees Erin's group post; Carol does.
    assert!(w.view(BOB, &w.e1).await.is_none());
    assert!(w.view(CAROL, &w.e1).await.is_some());
    // Unblocking, then deleting the space, clears them.
    w.host.delete(&w.bs, ERIN, BLOCK, &tid(10));
    w.sync_blocks().await;
    assert!(w.pairs().await.is_empty());
    assert!(w.view(BOB, &w.e1).await.is_some());
    w.host.put(&w.bs, ERIN, BLOCK, &tid(13), &block(BOB));
    w.sync_blocks().await;
    assert_eq!(w.pairs().await.len(), 1);
    w.u.delete_space(w.bsid).await.expect("delete");
    assert!(w.pairs().await.is_empty(), "a deleted block space unblocks");
    w.db.drop_db().await;
}

/// A hidden block never shows as one: Bob's quote of Erin's post is
/// `#viewNotFound` once she blocks him in hidden mode, where a block list
/// of hers shows `#viewBlocked`; a hidden list pair and a list pair both
/// leave the notice.
#[tokio::test]
async fn a_hidden_block_is_never_a_notice() {
    let Some(w) = world("umbrae_v0106_no_notice").await else { return };
    w.host.put(&w.g, BOB, POST, &tid(203), &json!({"$type": POST, "text": "bob quotes", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref(&w.e1, &w.e1c)}}));
    w.sync().await;
    let q = w.g.record(BOB, POST, &tid(203)).expect("uri").to_string();
    w.host.put(&w.bs, ERIN, BLOCK, &tid(10), &block(BOB));
    w.sync_blocks().await;
    let embed = |v: Option<Value>| v.and_then(|v| v["embed"]["record"]["$type"].as_str().map(str::to_string));
    assert_eq!(embed(w.view(CAROL, &q).await).as_deref(), Some("app.bsky.embed.record#viewNotFound"));
    // A block list of Erin's on Bob too: the notice is the list's.
    let em = only_me_space(ERIN).expect("only-me");
    w.host.group(&em, &only_me_policy(), &[]);
    w.host.put(&em, ERIN, "tools.umbrae.list", &tid(20), &json!({"$type": "tools.umbrae.list", "purpose": "block", "name": "l", "createdAt": AT}));
    w.host.put(&em, ERIN, "tools.umbrae.listitem", &tid(21), &json!({"$type": "tools.umbrae.listitem", "subject": BOB, "list": tid(20), "createdAt": AT}));
    let (_, emid) = delegate(&w.host, &w.u, ERIN, &em).await;
    w.u.sync_one(emid.expect("only-me"), false).await.expect("sync");
    assert_eq!(w.pairs().await, vec![(ERIN.to_string(), BOB.to_string(), false), (ERIN.to_string(), BOB.to_string(), true)]);
    assert_eq!(embed(w.view(CAROL, &q).await).as_deref(), Some("app.bsky.embed.record#viewBlocked"));
    // A re-apply of the block space leaves the list's pair, and the other way.
    w.sync_blocks().await;
    w.u.sync_one(emid.expect("only-me"), true).await.expect("sync");
    assert_eq!(w.pairs().await.len(), 2);
    w.db.drop_db().await;
}
