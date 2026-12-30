//! Umbrae v0.9.0 and v0.10.0 at Prism: the sync's host takedowns and
//! moves.

use std::sync::Arc;

use umbrae_core::uri::SpaceRef;

use super::super::Umbrae;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::engine::{ALICE, BOB, delegate, post, setup};
use crate::test_support::TestDb;

const POST: &str = "tools.umbrae.post";

struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
}

impl World {
    async fn rows(&self, repo: &str) -> Vec<String> {
        sqlx::query_scalar("SELECT rkey FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 ORDER BY rkey")
            .bind(self.gid)
            .bind(repo)
            .bind(POST)
            .fetch_all(&self.u.pool)
            .await
            .expect("rows")
    }

    async fn flag(&self, column: &str) -> bool {
        sqlx::query_scalar(&format!("SELECT {column} FROM private_spaces WHERE id = $1")).bind(self.gid).fetch_one(&self.u.pool).await.expect("flag")
    }

    fn get_repos(&self) -> usize {
        self.host.0.lock().expect("l").seen.iter().filter(|n| **n == "com.atproto.space.getRepo").count()
    }
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.put(&g, BOB, POST, &tid(100), &post("one"));
    host.put(&g, BOB, POST, &tid(101), &post("two"));
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    assert_eq!(u.sync_one(gid, false).await.expect("sync"), Synced::Done);
    Some(World { db, host, u, g, gid })
}

/// `RecordsTakendown`: only what `listRecords` still lists stays, nothing
/// else of the repo is touched, and the space is marked for the daily full
/// sync until a full sync has none, which brings the record back.
#[tokio::test]
async fn a_host_takedown_keeps_only_what_is_listed() {
    let Some(w) = world("umbrae_v090_records_takendown").await else { return };
    assert_eq!(w.rows(BOB).await, [tid(100), tid(101)]);
    w.host.0.lock().expect("l").taken.insert((BOB.to_string(), POST.to_string(), tid(100)));
    assert_eq!(w.u.sync_one(w.gid, true).await.expect("sync"), Synced::Done);
    assert_eq!(w.rows(BOB).await, [tid(101)], "the taken-down record goes");
    assert_eq!(w.rows(ALICE).await.len(), 0);
    assert!(w.flag("takendown_repos").await, "synced in full daily");
    // An incremental sync keeps the mark.
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    assert!(w.flag("takendown_repos").await);
    // The host restores it: the next full sync fetches it whole.
    w.host.0.lock().expect("l").taken.clear();
    assert_eq!(w.u.sync_one(w.gid, true).await.expect("sync"), Synced::Done);
    assert_eq!(w.rows(BOB).await, [tid(100), tid(101)]);
    assert!(!w.flag("takendown_repos").await);
    w.db.drop_db().await;
}

/// A writer who moved hosts is fetched whole; the authority's move clears
/// the credential and the next sync, after a new one, is full.
#[tokio::test]
async fn moves_fetch_whole() {
    let Some(w) = world("umbrae_v090_moves").await else { return };
    // Unchanged: the op log bridges it.
    w.host.put(&w.g, BOB, POST, &tid(102), &post("three"));
    let before = w.get_repos();
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    let bridged = w.get_repos();
    // Bob moves: his repo is fetched with getRepo.
    w.host.0.lock().expect("l").moved.insert(BOB.to_string(), "https://new.example".to_string());
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    assert!(w.get_repos() > bridged, "fetched whole after the move ({before}, {bridged})");
    assert!(!w.flag("moved_at IS NOT NULL").await, "a writer's move is no authority move");
    // Alice moves: the credential goes, and a sync waits for a new one.
    w.host.0.lock().expect("l").moved.insert(ALICE.to_string(), "https://new.example".to_string());
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::CredentialCleared);
    assert!(w.flag("moved_at IS NOT NULL").await);
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::NoCredential);
    let full_before = w.get_repos();
    let (_, gid) = delegate(&w.host, &w.u, BOB, &w.g).await;
    assert_eq!(gid, Some(w.gid));
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    assert!(w.get_repos() >= full_before + 2, "every repo fetched whole after the authority's move");
    assert!(!w.flag("moved_at IS NOT NULL").await, "settled once it answered");
    w.db.drop_db().await;
}

/// `SpaceNotFound` after the authority moved: shown to nobody at once,
/// kept, and dropped 72 hours on; without a move, kept as before.
#[tokio::test]
async fn missing_after_a_move_is_unserved_then_dropped() {
    let Some(w) = world("umbrae_v090_missing").await else { return };
    // Without a move: the credential goes, the copy is served as before.
    w.host.0.lock().expect("l").refuse_list = Some("SpaceNotFound");
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::CredentialCleared);
    assert!(!w.flag("unserved_since IS NOT NULL").await);
    assert!(!w.u.held(w.gid).expect("held").state.deleted);
    // After a move: unserved.
    w.host.0.lock().expect("l").refuse_list = None;
    delegate(&w.host, &w.u, BOB, &w.g).await;
    sqlx::query("UPDATE private_spaces SET moved_at = now() WHERE id = $1").bind(w.gid).execute(&w.u.pool).await.expect("moved");
    w.host.0.lock().expect("l").refuse_list = Some("SpaceNotFound");
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::CredentialCleared);
    assert!(w.flag("unserved_since IS NOT NULL").await);
    assert!(w.u.held(w.gid).expect("held").state.deleted, "shown to nobody");
    assert_eq!(w.rows(BOB).await.len(), 2, "its copy is kept");
    // Within 72 hours the sweep keeps it; past them it goes.
    w.u.sweep().await.expect("sweep");
    assert!(w.u.held(w.gid).is_some());
    sqlx::query("UPDATE private_spaces SET unserved_since = now() - interval '73 hours' WHERE id = $1").bind(w.gid).execute(&w.u.pool).await.expect("age");
    w.u.sweep().await.expect("sweep");
    assert!(w.u.held(w.gid).is_none());
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE id = $1").bind(w.gid).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0);
    w.db.drop_db().await;
}

/// Umbrae v0.10.1: a gallery post is held and served as stored, its images
/// fetchable through `getBlob`; a like whose `via` names a hidden record
/// that isn't a repost in its space is refused.
#[tokio::test]
async fn gallery_posts_pass_through_as_stored() {
    let Some(w) = world("umbrae_v0101_gallery").await else { return };
    let image = b"\x89PNG\r\n\x1a\ngallery image".to_vec();
    let cid = umbrae_core::Cid::for_raw(&image);
    w.host.0.lock().expect("l").blobs.insert(cid.to_string(), image);
    let embed = serde_json::json!({
        "$type": "app.bsky.embed.gallery",
        "items": [{
            "$type": "app.bsky.embed.gallery#image",
            "image": {"$type": "blob", "ref": {"$link": cid.to_string()}, "mimeType": "image/png", "size": 21},
            "alt": "a cat",
            "aspectRatio": {"width": 4, "height": 3},
        }],
    });
    let mut value = post("look");
    value["embed"] = embed.clone();
    let pc = w.host.put(&w.g, BOB, POST, &tid(110), &value);
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    let uri = w.g.record(BOB, POST, &tid(110)).expect("u").to_string();
    let checked: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(&uri).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(checked, "post", "a gallery post is held");
    super::serving::people(&w.u.pool, &[ALICE, BOB, super::engine::CAROL]).await;
    let views = w.u.posts(super::engine::CAROL, std::slice::from_ref(&uri)).await.expect("posts");
    assert_eq!(views["posts"][0]["record"]["embed"], embed, "served as stored");
    let blob = w.u.member_blob(super::engine::CAROL, &uri, &cid.to_string()).await.expect("blob").expect("its image");
    assert_eq!(blob.2.as_deref(), Some("image/png"));
    // A like `via` a post (not a repost) in the space is refused.
    let like = serde_json::json!({"$type": "tools.umbrae.like", "subject": {"uri": uri, "cid": pc.to_string()}, "via": {"uri": uri, "cid": pc.to_string()}, "createdAt": "2026-11-28T10:00:00.000Z"});
    w.host.put(&w.g, ALICE, "tools.umbrae.like", &tid(111), &like);
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    let like_uri = w.g.record(ALICE, "tools.umbrae.like", &tid(111)).expect("u").to_string();
    let checked: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(&like_uri).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(checked, "invalid");
    w.db.drop_db().await;
}

const LIST: &str = "tools.umbrae.list";
const LISTITEM: &str = "tools.umbrae.listitem";
const SUBSCRIPTION: &str = "tools.umbrae.listSubscription";
const AT: &str = "2026-11-28T10:00:00.000Z";

fn list(purpose: &str) -> serde_json::Value {
    serde_json::json!({"$type": LIST, "purpose": purpose, "name": "list", "createdAt": AT})
}

fn item(subject: &str, rkey: &str) -> serde_json::Value {
    serde_json::json!({"$type": LISTITEM, "subject": subject, "list": rkey, "createdAt": AT})
}

fn subscription(list: &str, cid: &umbrae_core::Cid, action: Option<&str>) -> serde_json::Value {
    let mut v = serde_json::json!({"$type": SUBSCRIPTION, "list": {"uri": list, "cid": cid.to_string()}, "createdAt": AT});
    if let Some(a) = action {
        v["action"] = serde_json::json!(a);
    }
    v
}

/// Applying lists (Umbrae v0.10.0): a mod list blocks only through its
/// owner's own subscription with `action: block`; a legacy block list by
/// default, until a subscription says otherwise; with several, block wins;
/// a curate list never.
#[tokio::test]
async fn lists_apply_by_the_owners_own_subscription() {
    let Some((db, host, u, _)) = setup("umbrae_v010_list_action").await else { return };
    const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
    const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
    let om = umbrae::space::only_me_space(ALICE).expect("space");
    host.group(&om, &umbrae::space::only_me_policy(), &[]);
    let modc = host.put(&om, ALICE, LIST, &tid(10), &list("mod"));
    host.put(&om, ALICE, LISTITEM, &tid(11), &item(BOB, &tid(10)));
    let legacyc = host.put(&om, ALICE, LIST, &tid(20), &list("block"));
    host.put(&om, ALICE, LISTITEM, &tid(21), &item(DAVE, &tid(20)));
    host.put(&om, ALICE, LIST, &tid(30), &list("curate"));
    host.put(&om, ALICE, LISTITEM, &tid(31), &item(ERIN, &tid(30)));
    let (_, id) = delegate(&host, &u, ALICE, &om).await;
    let id = id.expect("row");
    let blocked = |u: Arc<Umbrae>| async move {
        let v: Vec<String> = sqlx::query_scalar("SELECT blocked FROM private_umbrae_blocks WHERE owner = $1 ORDER BY blocked").bind(ALICE).fetch_all(&u.pool).await.expect("blocks");
        v
    };
    assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::Done);
    assert_eq!(blocked(Arc::clone(&u)).await, [DAVE], "only the legacy block list, by default");
    let mod_uri = om.record(ALICE, LIST, &tid(10)).expect("u").to_string();
    let legacy_uri = om.record(ALICE, LIST, &tid(20)).expect("u").to_string();
    // A mute subscription to the mod list: no block (a mute, one way).
    host.put(&om, ALICE, SUBSCRIPTION, &tid(40), &subscription(&mod_uri, &modc, Some("mute")));
    // The legacy list, subscribed with mute: its subscription rules.
    host.put(&om, ALICE, SUBSCRIPTION, &tid(41), &subscription(&legacy_uri, &legacyc, Some("mute")));
    assert_eq!(u.sync_one(id, true).await.expect("sync"), Synced::Done);
    assert!(blocked(Arc::clone(&u)).await.is_empty(), "a mute blocks no one");
    // A second subscription with block: block wins.
    host.put(&om, ALICE, SUBSCRIPTION, &tid(42), &subscription(&mod_uri, &modc, Some("block")));
    assert_eq!(u.sync_one(id, true).await.expect("sync"), Synced::Done);
    assert_eq!(blocked(Arc::clone(&u)).await, [BOB]);
    // The served subscription names its action.
    super::serving::people(&u.pool, &[ALICE, BOB]).await;
    let subs = u.list_subscriptions(ALICE, 50, None).await.expect("subs");
    let actions: Vec<&str> = subs.items.iter().filter_map(|s| s["action"].as_str()).collect();
    assert!(actions.contains(&"block") && actions.contains(&"mute"), "{actions:?}");
    db.drop_db().await;
}

/// Host moves from the firehose: an `#identity` event for a writer whose
/// host changed queues its space at once, and that sync fetches the repo
/// whole; one for a DID holding nothing, or not moved, queues nothing.
#[tokio::test]
async fn identity_events_queue_moved_spaces() {
    let Some(w) = world("umbrae_v090_identity_moves").await else { return };
    // A second sync stores Bob's host (the first knows no repos yet).
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    let mut rx = w.u.jobs.lock().await.take().expect("jobs");
    // The delegation's own queued sync.
    while rx.try_recv().is_ok() {}
    assert_eq!(w.u.identity_changed(BOB).await.expect("db"), 0, "not moved");
    assert_eq!(w.u.identity_changed("did:plc:umbraenobodynnnnnnnnnnn").await.expect("db"), 0);
    assert!(rx.try_recv().is_err());
    w.host.0.lock().expect("l").moved.insert(BOB.to_string(), "https://new.example".to_string());
    assert_eq!(w.u.identity_changed(BOB).await.expect("db"), 1);
    assert_eq!(rx.try_recv().expect("queued").id, w.gid);
    let before = w.get_repos();
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    assert!(w.get_repos() > before, "fetched whole");
    w.db.drop_db().await;
}
