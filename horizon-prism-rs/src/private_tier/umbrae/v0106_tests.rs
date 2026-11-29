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
    // In `Ctx`, a block both ways; `lifted` lifts it.
    let ctx = Ctx::load(&w.u.pool, Some(BOB), &[ERIN.to_string(), CAROL.to_string()], false).await.expect("ctx");
    assert_eq!((ctx.blocked(BOB, ERIN), ctx.blocked(ERIN, BOB)), (Tri::Yes, Tri::Yes));
    assert!(ctx.blocks(ERIN, BOB) && !ctx.blocks(BOB, ERIN));
    assert_eq!(ctx.lifted(BOB, ERIN).blocked(BOB, ERIN), Tri::No);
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

/// A hidden block is a notice only to the two accounts (Umbrae v0.10.6,
/// as revised): Bob's quote of Erin's post is the block notice to Bob once
/// she blocks him in hidden mode, and still `#viewNotFound` to Carol, a
/// third party, where a block list of hers shows the block notice to anyone;
/// a hidden list pair and a list pair both leave the notice.
#[tokio::test]
async fn a_hidden_block_is_a_notice_only_to_its_pair() {
    let Some(w) = world("umbrae_v0106_no_notice").await else { return };
    w.host.put(&w.g, BOB, POST, &tid(203), &json!({"$type": POST, "text": "bob quotes", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref(&w.e1, &w.e1c)}}));
    w.sync().await;
    let q = w.g.record(BOB, POST, &tid(203)).expect("uri").to_string();
    w.host.put(&w.bs, ERIN, BLOCK, &tid(10), &block(BOB));
    w.sync_blocks().await;
    let embed = |v: Option<Value>| v.and_then(|v| v["embed"]["record"]["$type"].as_str().map(str::to_string));
    assert_eq!(embed(w.view(CAROL, &q).await).as_deref(), Some("app.bsky.embed.record#viewNotFound"), "a third party learns nothing");
    let own = w.view(BOB, &q).await.expect("his own");
    assert_eq!(own["embed"]["record"], json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.e1, "blocked": true, "author": {"did": ERIN, "viewer": {"blockedBy": true, "blocking": false}}}));
    // A block list of Erin's on Bob too: the notice is the list's.
    let em = only_me_space(ERIN).expect("only-me");
    w.host.group(&em, &only_me_policy(), &[]);
    w.host.put(&em, ERIN, "tools.umbrae.list", &tid(20), &json!({"$type": "tools.umbrae.list", "purpose": "block", "name": "l", "createdAt": AT}));
    w.host.put(&em, ERIN, "tools.umbrae.listitem", &tid(21), &json!({"$type": "tools.umbrae.listitem", "subject": BOB, "list": tid(20), "createdAt": AT}));
    let (_, emid) = delegate(&w.host, &w.u, ERIN, &em).await;
    w.u.sync_one(emid.expect("only-me"), false).await.expect("sync");
    assert_eq!(w.pairs().await, vec![(ERIN.to_string(), BOB.to_string(), false), (ERIN.to_string(), BOB.to_string(), true)]);
    assert_eq!(embed(w.view(CAROL, &q).await).as_deref(), Some("tools.umbrae.community.defs#blockedPost"));
    // A re-apply of the block space leaves the list's pair, and the other way.
    w.sync_blocks().await;
    w.u.sync_one(emid.expect("only-me"), true).await.expect("sync");
    assert_eq!(w.pairs().await.len(), 2);
    w.db.drop_db().await;
}

/// The blocked viewer is told (Umbrae v0.10.6, as revised): Erin blocks Bob
/// in hidden mode, and Alice quotes and replies to Erin's post. To Bob the
/// quote and the thread's parent are the block notice, by
/// Erin; to Carol, a third party, both are Erin's post as before.
#[tokio::test]
async fn the_blocked_viewer_sees_blocked() {
    let Some(w) = world("umbrae_v0106_blocked_view").await else { return };
    w.host.put(&w.g, ALICE, POST, &tid(210), &json!({"$type": POST, "text": "alice quotes", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref(&w.e1, &w.e1c)}}));
    w.host.put(&w.g, ALICE, POST, &tid(211), &json!({"$type": POST, "text": "alice replies", "createdAt": AT, "reply": {"root": sref(&w.e1, &w.e1c), "parent": sref(&w.e1, &w.e1c)}}));
    w.sync().await;
    let q = w.g.record(ALICE, POST, &tid(210)).expect("uri").to_string();
    let r = w.g.record(ALICE, POST, &tid(211)).expect("uri").to_string();
    let parent = |viewer: &'static str| {
        let u = Arc::clone(&w.u);
        let r = r.clone();
        async move { u.thread(viewer, &r, 0, 5).await.expect("thread").expect("seen").0["parent"].clone() }
    };
    let embed_type = |v: Option<Value>| v.and_then(|v| v["embed"]["record"]["$type"].as_str().map(str::to_string));
    // Before the block: Erin's post for both.
    assert_eq!(embed_type(w.view(BOB, &q).await).as_deref(), Some("app.bsky.embed.record#viewRecord"));
    assert_eq!(parent(BOB).await["post"]["uri"], json!(w.e1));
    w.host.put(&w.bs, ERIN, BLOCK, &tid(10), &block(BOB));
    w.sync_blocks().await;
    // Bob: blocked, never not found.
    assert_eq!(w.view(BOB, &q).await.expect("quote")["embed"]["record"], json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.e1, "blocked": true, "author": {"did": ERIN, "viewer": {"blockedBy": true, "blocking": false}}}));
    assert_eq!(parent(BOB).await, json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.e1, "blocked": true, "author": {"did": ERIN, "viewer": {"blockedBy": true, "blocking": false}}}));
    assert!(w.view(BOB, &w.e1).await.is_none(), "still not served");
    // Carol: nothing new.
    assert_eq!(embed_type(w.view(CAROL, &q).await).as_deref(), Some("app.bsky.embed.record#viewRecord"));
    let p = parent(CAROL).await;
    assert_eq!((p["$type"].as_str(), p["post"]["uri"].as_str()), (Some("app.nearhorizon.umbrae.defs#threadViewPost"), Some(w.e1.as_str())));
    w.db.drop_db().await;
}

/// `member`'s list block of `owner`'s mod list naming `subject`, as
/// subscriptions store it.
fn list_block_sql(member: &str, owner: &str, subject: &str) -> String {
    let list = format!("at://{owner}/app.bsky.graph.list/3kblocklist22");
    format!(
        "WITH l AS (INSERT INTO subscribed_lists (list_uri, owner_did, state, purpose) \
                    VALUES ('{list}', '{owner}', 'active', 'app.bsky.graph.defs#modlist') ON CONFLICT DO NOTHING RETURNING 1), \
              i AS (INSERT INTO subscribed_list_items (uri, list_uri, owner_did, rkey, cid, rev, subject_did) \
                    VALUES ('at://{owner}/app.bsky.graph.listitem/3kblockitem22', '{list}', '{owner}', '3kblockitem22', 'bafyli', '3k', '{subject}') ON CONFLICT DO NOTHING RETURNING 1) \
         INSERT INTO list_references (member_did, list_uri, source, source_uri, admitted, admitted_at, effective) \
         VALUES ('{member}', '{list}', 'block', 'at://{member}/app.bsky.graph.listblock/3kblocklist22', true, now(), true) ON CONFLICT DO NOTHING"
    )
}

/// A block either way, of any kind, shows the post blocked to the viewer,
/// as Bluesky's public blocks: Bob blocking Erin (publicly, in hidden mode
/// or by a subscribed list), and Erin blocking Bob publicly, each show
/// Alice's quote of Erin's post and the thread's parent
/// the block notice to Bob, his side in `author.viewer`, while Erin's post
/// stays closed to him. Carol, a third party, sees Erin's post throughout.
#[tokio::test]
async fn any_block_either_way_shows_blocked() {
    let Some(w) = world("umbrae_v0106_any_block").await else { return };
    w.host.put(&w.g, ALICE, POST, &tid(220), &json!({"$type": POST, "text": "alice quotes", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref(&w.e1, &w.e1c)}}));
    w.host.put(&w.g, ALICE, POST, &tid(221), &json!({"$type": POST, "text": "alice replies", "createdAt": AT, "reply": {"root": sref(&w.e1, &w.e1c), "parent": sref(&w.e1, &w.e1c)}}));
    w.sync().await;
    let q = w.g.record(ALICE, POST, &tid(220)).expect("uri").to_string();
    let r = w.g.record(ALICE, POST, &tid(221)).expect("uri").to_string();
    let bob_bs = blocks_space(BOB).expect("blocks");
    w.host.group(&bob_bs, &only_me_policy(), &[]);
    let (status, bob_bsid) = delegate(&w.host, &w.u, BOB, &bob_bs).await;
    assert_eq!(status, Status::Ok);
    let bob_bsid = bob_bsid.expect("blocks");
    let parent = |viewer: &'static str| {
        let u = Arc::clone(&w.u);
        let r = r.clone();
        async move { u.thread(viewer, &r, 0, 5).await.expect("thread").expect("seen").0["parent"].clone() }
    };
    let exec = |sql: String| {
        let pool = w.u.pool.clone();
        async move { sqlx::query(&sql).execute(&pool).await.expect("sql") }
    };
    let author = |blocked_by: bool, blocking: bool| json!({"did": ERIN, "viewer": {"blockedBy": blocked_by, "blocking": blocking}});
    let cases = [("Bob blocks Erin", false, true), ("Erin blocks Bob", true, false), ("Bob's list block names Erin", false, true), ("Bob blocks Erin in hidden mode", false, true)];
    for (n, (case, blocked_by, blocking)) in cases.into_iter().enumerate() {
        match n {
            0 => crate::test_support::graph::block(&w.u.pool, BOB, ERIN, "3kblockaaaa31").await,
            1 => crate::test_support::graph::block(&w.u.pool, ERIN, BOB, "3kblockaaaa32").await,
            2 => {
                exec(list_block_sql(BOB, CAROL, ERIN)).await;
            }
            _ => {
                w.host.put(&bob_bs, BOB, BLOCK, &tid(30), &block(ERIN));
                assert_eq!(w.u.sync_one(bob_bsid, false).await.expect("sync"), Synced::Done);
            }
        }
        // Bob: blocked, never not found; Erin's post still closed to him.
        let quote = w.view(BOB, &q).await.expect("quote");
        assert_eq!(quote["embed"]["record"], json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.e1, "blocked": true, "author": author(blocked_by, blocking)}), "{case}");
        assert_eq!(parent(BOB).await, json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.e1, "blocked": true, "author": author(blocked_by, blocking)}), "{case}");
        assert!(w.view(BOB, &w.e1).await.is_none(), "{case}: still not served");
        // Carol, a third party: Erin's post, as before.
        assert_eq!(w.view(CAROL, &q).await.expect("quote")["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{case}");
        let p = parent(CAROL).await;
        assert_eq!((p["$type"].as_str(), p["post"]["uri"].as_str()), (Some("app.nearhorizon.umbrae.defs#threadViewPost"), Some(w.e1.as_str())), "{case}");
        match n {
            0 | 1 => {
                exec("DELETE FROM blocks".to_string()).await;
            }
            2 => {
                exec("DELETE FROM list_references".to_string()).await;
            }
            _ => {
                w.host.delete(&bob_bs, BOB, BLOCK, &tid(30));
                assert_eq!(w.u.sync_one(bob_bsid, false).await.expect("sync"), Synced::Done);
            }
        }
        // Lifted: Erin's post for Bob again.
        assert_eq!(w.view(BOB, &q).await.expect("quote")["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{case} lifted");
        assert_eq!(parent(BOB).await["post"]["uri"], json!(w.e1), "{case} lifted");
    }
    w.db.drop_db().await;
}

/// `tools.umbrae.actor.getRelationships` (Umbrae v0.10.8): hidden blocks
/// only, both directions for the caller; a block in a block space not held
/// here is not known; a third party reads nothing.
#[tokio::test]
async fn relationships_read_hidden_blocks_both_ways() {
    use super::super::blocklists::relationships;
    let Some(w) = world("umbrae_v0106_relationships").await else { return };
    w.host.put(&w.bs, ERIN, BLOCK, &tid(10), &block(BOB));
    w.sync_blocks().await;
    // Bob blocks Erin in his own block space, which Prism doesn't hold.
    let bobs = blocks_space(BOB).expect("blocks");
    w.host.group(&bobs, &only_me_policy(), &[]);
    w.host.put(&bobs, BOB, BLOCK, &tid(11), &block(ERIN));
    let r = |did: &str, by: bool, ing: bool| (did.to_string(), by, ing);
    let ds = |v: &[&str]| v.iter().map(|d| d.to_string()).collect::<Vec<_>>();
    assert_eq!(relationships(&w.u.pool, BOB, &ds(&[ERIN, CAROL])).await.expect("db"), vec![r(ERIN, true, false), r(CAROL, false, false)], "Bob's own space not held");
    assert_eq!(relationships(&w.u.pool, ERIN, &ds(&[BOB, CAROL])).await.expect("db"), vec![r(BOB, false, true), r(CAROL, false, false)]);
    assert_eq!(relationships(&w.u.pool, CAROL, &ds(&[ERIN, BOB])).await.expect("db"), vec![r(ERIN, false, false), r(BOB, false, false)], "a third party");
    // Held, Bob's block reads as his.
    let (status, bid) = delegate(&w.host, &w.u, BOB, &bobs).await;
    assert_eq!(status, Status::Ok);
    w.u.sync_one(bid.expect("held"), false).await.expect("sync");
    assert_eq!(relationships(&w.u.pool, BOB, &ds(&[ERIN])).await.expect("db"), vec![r(ERIN, true, true)]);
    assert_eq!(relationships(&w.u.pool, CAROL, &ds(&[ERIN, BOB])).await.expect("db"), vec![r(ERIN, false, false), r(BOB, false, false)]);
    // A public block list is not a hidden block.
    let em = only_me_space(ERIN).expect("only-me");
    w.host.group(&em, &only_me_policy(), &[]);
    w.host.put(&em, ERIN, "tools.umbrae.list", &tid(20), &json!({"$type": "tools.umbrae.list", "purpose": "block", "name": "l", "createdAt": AT}));
    w.host.put(&em, ERIN, "tools.umbrae.listitem", &tid(21), &json!({"$type": "tools.umbrae.listitem", "subject": CAROL, "list": tid(20), "createdAt": AT}));
    let (_, emid) = delegate(&w.host, &w.u, ERIN, &em).await;
    w.u.sync_one(emid.expect("only-me"), false).await.expect("sync");
    assert_eq!(relationships(&w.u.pool, CAROL, &ds(&[ERIN])).await.expect("db"), vec![r(ERIN, false, false)], "list blocks don't count");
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

/// A subscription to a public mod list with `action: block` blocks its held
/// items for the subscriber (`public_list_action`); a curate list, or none
/// held, applies nothing; the owner reads the subscription back.
#[tokio::test]
async fn public_mod_list_subscriptions_resolve() {
    const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
    const LISTER: &str = "did:plc:umbraelisterllllllllllll";
    let Some(w) = world("umbrae_v0106_public_lists").await else { return };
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
    let em = only_me_space(ERIN).expect("only-me");
    w.host.group(&em, &only_me_policy(), &[]);
    let sub = |list: &str| json!({"$type": "tools.umbrae.listSubscription", "list": {"uri": list, "cid": Cid::for_drisl(b"l").to_string()}, "action": "block", "createdAt": AT});
    let modlist = format!("at://{LISTER}/app.bsky.graph.list/3mbaaaaaaaam2");
    let curate = format!("at://{LISTER}/app.bsky.graph.list/3mbaaaaaaaam3");
    w.host.put(&em, ERIN, "tools.umbrae.listSubscription", &tid(30), &sub(&curate));
    let (_, emid) = delegate(&w.host, &w.u, ERIN, &em).await;
    let emid = emid.expect("only-me");
    w.u.sync_one(emid, false).await.expect("sync");
    assert!(w.pairs().await.is_empty(), "a curate list applies nothing");
    w.host.put(&em, ERIN, "tools.umbrae.listSubscription", &tid(31), &sub(&modlist));
    w.u.sync_one(emid, false).await.expect("sync");
    assert_eq!(w.pairs().await, vec![(ERIN.to_string(), DAN.to_string(), false)]);
    let page = w.u.list_subscriptions(ERIN, 50, None).await.expect("subs");
    let lists: Vec<(String, String)> = page.items.iter().map(|i| (i["list"]["uri"].as_str().unwrap_or_default().to_string(), i["list"]["purpose"].as_str().unwrap_or_default().to_string())).collect();
    assert_eq!(lists, vec![(modlist.clone(), "app.bsky.graph.defs#modlist".to_string()), (curate, "app.bsky.graph.defs#curatelist".to_string())]);
    w.db.drop_db().await;
}

/// Alice's group: a verification, two generators (one naming Prism), a
/// starter pack over a reference list Bob opted out of. Each is served to
/// the group only; the skeleton only for Prism's generator.
#[tokio::test]
async fn audience_records_are_served_to_their_audience() {
    const STRANGER: &str = "did:plc:umbraestrangerssssssssss";
    const OWN: &str = "did:web:prism.example#umbrae_app";
    let Some(w) = world("umbrae_v0106_records").await else { return };
    let at = |repo: &str, c: &str, n: u64| w.g.record(repo, c, &tid(n)).expect("uri").to_string();
    w.host.put(&w.g, ALICE, "app.bsky.graph.verification", &tid(40), &json!({"$type": "app.bsky.graph.verification", "subject": ERIN, "handle": "erin.example.com", "displayName": "Erin", "createdAt": AT}));
    w.host.put(&w.g, ALICE, "tools.umbrae.feedGenerator", &tid(41), &json!({"$type": "tools.umbrae.feedGenerator", "service": OWN, "displayName": "Ours", "createdAt": AT}));
    w.host.put(&w.g, ALICE, "tools.umbrae.feedGenerator", &tid(42), &json!({"$type": "tools.umbrae.feedGenerator", "service": "did:web:other.example#feed", "displayName": "Theirs", "createdAt": AT}));
    let lc = w.host.put(&w.g, ALICE, "tools.umbrae.list", &tid(43), &json!({"$type": "tools.umbrae.list", "purpose": "reference", "name": "people", "createdAt": AT}));
    for (n, who) in [(44, BOB), (45, ERIN)] {
        w.host.put(&w.g, ALICE, "tools.umbrae.listitem", &tid(n), &json!({"$type": "tools.umbrae.listitem", "subject": who, "list": tid(43), "createdAt": AT}));
    }
    w.host.put(&w.g, ALICE, "tools.umbrae.starterpack", &tid(46), &json!({"$type": "tools.umbrae.starterpack", "name": "Start", "list": tid(43), "createdAt": AT}));
    let list = at(ALICE, "tools.umbrae.list", 43);
    w.host.put(&w.g, BOB, "tools.umbrae.listOptOut", &tid(47), &json!({"$type": "tools.umbrae.listOptOut", "subject": sref(&list, &lc), "createdAt": AT}));
    w.sync().await;
    let page = w.u.verifications(CAROL, super::super::records::Scope::default(), Some(ERIN), 50, None).await.expect("verifications");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0]["handle"], "erin.example.com");
    assert!(w.u.verifications(STRANGER, super::super::records::Scope::default(), None, 50, None).await.expect("verifications").items.is_empty());
    let gens = w.u.feed_generators(CAROL, super::super::records::Scope::default(), 50, None).await.expect("generators");
    assert_eq!(gens.items.len(), 2, "a group's generator may name any service");
    let packs = w.u.starter_packs(CAROL, super::super::records::Scope::default(), 50, None).await.expect("packs");
    assert_eq!(packs.items.len(), 1);
    assert_eq!(packs.items[0]["list"], list);
    let pack = w.u.starter_pack(CAROL, &at(ALICE, "tools.umbrae.starterpack", 46)).await.expect("pack").expect("seen");
    assert_eq!(pack["accounts"], json!([ERIN]), "Bob opted out");
    assert!(w.u.starter_pack(STRANGER, &at(ALICE, "tools.umbrae.starterpack", 46)).await.expect("pack").is_none());
    let mine = w.u.my_opt_outs(BOB, 50, None).await.expect("opt-outs");
    assert_eq!(mine.items.len(), 1);
    assert_eq!(mine.items[0]["list"], list);
    assert!(w.u.my_opt_outs(CAROL, 50, None).await.expect("opt-outs").items.is_empty());
    // The skeleton: Prism's generator lists the group's posts; another's
    // and an unseen one are unknown.
    let sk = w.u.feed_skeleton(CAROL, &at(ALICE, "tools.umbrae.feedGenerator", 41), 50, None).await.expect("skeleton").expect("ours");
    assert_eq!(sk.items, vec![json!({"post": w.e1})]);
    assert!(w.u.feed_skeleton(CAROL, &at(ALICE, "tools.umbrae.feedGenerator", 42), 50, None).await.expect("skeleton").is_none());
    assert!(w.u.feed_skeleton(STRANGER, &at(ALICE, "tools.umbrae.feedGenerator", 41), 50, None).await.expect("skeleton").is_none());
    w.db.drop_db().await;
}
