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
