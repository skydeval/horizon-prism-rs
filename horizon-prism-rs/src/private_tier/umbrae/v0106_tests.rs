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

/// The hidden status shows exactly where the profile does, while current
/// (its own duration, else `status_default_mins`), its thumb through the
/// profile blob path; the pin shows only to a viewer who may see that post.
#[tokio::test]
async fn the_status_and_the_pin_show_only_where_they_may() {
    use super::followers_gates::world as followers_gates_world;
    const PROFILE: &str = "tools.umbrae.profile";
    const STATUS: &str = "app.bsky.actor.status";
    const STRANGER: &str = "did:plc:umbraestrangerssssssssss";
    let Some(w) = followers_gates_world("umbrae_v0106_status_pin").await else { return };
    let ps = umbrae::space::profile_space(ALICE).expect("profile space");
    w.host.group(&ps, &group_policy(None), &[]);
    // A followers-space post of Alice's, pinned; the profile shown to the
    // group (Carol reads it, but isn't a follower).
    let fc = w.host.put(&w.f, ALICE, POST, &tid(300), &post("for followers"));
    let fu = w.f.record(ALICE, POST, &tid(300)).expect("uri").to_string();
    w.sync(w.fid).await;
    w.host.put(&ps, ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "A", "createdAt": AT,
        "audiences": [{"$type": format!("{PROFILE}#groupAudience"), "space": w.g.to_string()}], "pinnedPost": sref(&fu, &fc)}));
    let thumb = Cid::for_raw(b"status thumb");
    let status = |created: &str, minutes: Option<i64>| {
        let mut v = json!({"$type": STATUS, "status": "app.bsky.actor.status#live", "createdAt": created,
            "embed": {"$type": "app.bsky.embed.external", "external": {"uri": "https://example.com/live", "title": "live", "description": "",
                "thumb": {"$type": "blob", "ref": {"$link": thumb.to_string()}, "mimeType": "image/png", "size": 10}}}});
        if let Some(m) = minutes {
            v["durationMinutes"] = json!(m);
        }
        v
    };
    let recent = (chrono::Utc::now() - chrono::TimeDelta::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    w.host.put(&ps, ALICE, STATUS, "self", &status(&recent, Some(60)));
    let (_, psid) = delegate(&w.host, &w.u, ALICE, &ps).await;
    let psid = psid.expect("profile space");
    let checked: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE space_id = $1 AND collection = $2").bind(psid).bind(STATUS).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(checked, "status");
    // Bob, a follower: the pin and the status.
    let (p, s) = w.u.profile_answer(BOB, ALICE).await.expect("db").expect("seen");
    assert_eq!(p["pinnedPost"]["uri"], fu);
    assert_eq!(s.as_ref().and_then(|s| s["status"].as_str()), Some("app.bsky.actor.status#live"));
    let view = w.u.profiles(BOB, &[ALICE.to_string()]).await.expect("profiles")[ALICE].clone();
    assert_eq!(view["pinnedPost"]["uri"], fu);
    assert!(view["status"].is_object());
    // Carol sees the profile and the status, not the pin.
    let (p, s) = w.u.profile_answer(CAROL, ALICE).await.expect("db").expect("seen");
    assert!(p.get("pinnedPost").is_none(), "{p}");
    assert!(s.is_some());
    assert!(w.u.profiles(CAROL, &[ALICE.to_string()]).await.expect("profiles")[ALICE].get("pinnedPost").is_none());
    // The thumb, for a viewer who sees the status; nobody else.
    assert_eq!(w.u.profile_image(CAROL, ALICE, &thumb.to_string()).await.expect("image"), Some((psid, Some("image/png".to_string()))));
    assert!(w.u.profile_answer(STRANGER, ALICE).await.expect("db").is_none());
    assert_eq!(w.u.profile_image(STRANGER, ALICE, &thumb.to_string()).await.expect("image"), None);
    // Ended: no duration and older than the default limit, or past its own.
    let old = (chrono::Utc::now() - chrono::TimeDelta::hours(5)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    w.host.put(&ps, ALICE, STATUS, "self", &status(&old, None));
    w.sync(psid).await;
    assert!(w.u.profile_answer(BOB, ALICE).await.expect("db").expect("seen").1.is_none());
    assert_eq!(w.u.profile_image(BOB, ALICE, &thumb.to_string()).await.expect("image"), None);
    w.host.put(&ps, ALICE, STATUS, "self", &status(&old, Some(600)));
    w.sync(psid).await;
    assert!(w.u.profile_answer(BOB, ALICE).await.expect("db").expect("seen").1.is_some(), "its own duration rules");
    w.db.drop_db().await;
}
