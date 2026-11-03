//! A moderation service's takedowns in the private tier: a private post's
//! removal keeps its gates and others' notifications and leaves no
//! tombstone; a public reply's removal clears its copy in the private
//! notifications, and its restore fills it again whatever its age; an
//! account's removal takes its private records and the copies of its
//! content, and keeps its audiences.

use super::*;
use crate::moderation::takedowns::testing::{StubPds, label, negate, row, settle, worker};

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
}

#[tokio::test]
async fn takedowns_remove_private_copies_and_fetch_them_again() {
    let test = "takedowns-private";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB, CAROL, DAVE]).await;
    let t_record = f.post_record(ALICE, "3ktpost22222", &aud, None).await;
    f.ingest(ALICE, NSID_POST_PRIVATE, "3ktpost22222", t_record.clone()).await;
    let t = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3ktpost22222");
    f.ingest(ALICE, THREADGATE, "3ktpost22222", json!({"$type": THREADGATE, "post": t, "allow": [], "createdAt": "2026-10-01T00:00:00Z"})).await;
    // Older than the notify window: a restore's write notifies no one, and
    // still fills the kept row's record.
    let reply_record = public_reply(&t, "2026-09-01T10:00:00Z", None);
    f.ingest(BOB, PUBLIC_POST, "3kpubreply22", reply_record.clone()).await;
    let reply = format!("at://{BOB}/{PUBLIC_POST}/3kpubreply22");
    let held = |uri: &str| format!("SELECT count(*) FROM private_notifications WHERE record_uri = '{uri}' AND public_record IS NOT NULL");
    let rows = |uri: &str| format!("SELECT count(*) FROM private_notifications WHERE record_uri = '{uri}'");
    assert_eq!(count(p, &held(&reply)).await, 1);
    let pds = StubPds::new(REV);
    pds.put(&t, "bafy3ktpost22222", &t_record);
    pds.put(&reply, "bafy3kpubreply22", &reply_record);
    let (reconciler, worker) = worker(p, &f.writer, &pds);

    // The public reply: its row stays, without the record.
    label(p, &reply, "!takedown").await;
    settle(&reconciler, &worker).await;
    assert_eq!((count(p, &rows(&reply)).await, count(p, &held(&reply)).await), (1, 0));
    // The private post: gone with no tombstone, its gate and the
    // notification of the reply to it kept; refused while it stands.
    label(p, &t, "!takedown").await;
    settle(&reconciler, &worker).await;
    let posts = format!("SELECT count(*) FROM private_posts WHERE uri = '{t}'");
    assert_eq!(count(p, &posts).await, 0);
    assert_eq!(count(p, "SELECT count(*) FROM private_tombstones").await, 0);
    assert_eq!(count(p, "SELECT count(*) FROM private_threadgates").await, 1);
    assert_eq!(count(p, &rows(&reply)).await, 1);
    f.ingest(ALICE, NSID_POST_PRIVATE, "3ktpost22222", t_record.clone()).await;
    assert_eq!(count(p, &posts).await, 0, "refused while it stands");

    // The negations: the post comes back, and the reply's record fills the
    // kept row; no second row, and nothing pushed.
    negate(p, &reply).await;
    negate(p, &t).await;
    settle(&reconciler, &worker).await;
    assert_eq!(row(p, &t).await.map(|r| r.0), Some("restored".to_string()));
    assert_eq!(count(p, &posts).await, 1);
    assert_eq!((count(p, &rows(&reply)).await, count(p, &held(&reply)).await), (1, 1));
    assert_eq!(count(p, "SELECT count(*) FROM private_threadgates").await, 1);

    // The account: its private records go, its audiences stay, and the
    // copy of its public reply in another's notification is cleared.
    let caud = f.audience(CAROL, "3kcaudience2", Some("list"), &[ALICE, BOB]).await;
    let c = f.private_post(CAROL, "3kcpost22222", &caud, None).await;
    f.ingest(ALICE, PUBLIC_POST, "3kalicerep22", public_reply(&c, "2026-10-01T10:00:00Z", None)).await;
    let alice_reply = format!("at://{ALICE}/{PUBLIC_POST}/3kalicerep22");
    assert_eq!(count(p, &held(&alice_reply)).await, 1);
    label(p, ALICE, "!takedown").await;
    settle(&reconciler, &worker).await;
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_posts WHERE author_did = '{ALICE}'")).await, 0);
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_threadgates WHERE author_did = '{ALICE}'")).await, 0);
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_audiences WHERE owner_did = '{ALICE}'")).await, 1);
    assert_eq!((count(p, &rows(&alice_reply)).await, count(p, &held(&alice_reply)).await), (1, 0));
    assert_eq!(count(p, &format!("SELECT count(*) FROM members WHERE did = '{ALICE}' AND ready_at IS NOT NULL")).await, 1);
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_posts WHERE author_did = '{CAROL}'")).await, 1, "others' posts stay");
    db.drop_db().await;
}

/// What a moderation service reads of one row, with the subject and the
/// times left out: whether each time is there, and the rest as answered.
fn shape(v: &Value) -> Value {
    let mut v = v.clone();
    let map = v.as_object_mut().expect("object");
    map.remove("subject");
    for key in ["changedAt", "updatedAt", "waitingSince", "nextAttemptAt"] {
        if map.contains_key(key) {
            map.insert(key.to_string(), json!("time"));
        }
    }
    v
}

/// A kryphocron record's restore reads no tombstone. Three private posts
/// already deleted at the PDS (one Prism held, one whose author was in
/// scope at its delete, one never seen) and a kryphocron like with a public
/// tombstone each read `restoring` with `notFound`, then, past the
/// not-found window, `restored` with `notFound`, the same for all four; the
/// tombstone probe never runs for them, and the private tombstones stay. A
/// public post with a tombstone still finishes at once as `deleted`.
#[tokio::test]
async fn a_kryphocron_restore_reads_no_tombstone() {
    use crate::moderation::takedowns::restore_states;
    use crate::moderation::takedowns::testing::{KRYPHOCRON_SERVICE, SERVICE, run};
    use crate::test_support::noted::Noted;
    use crate::xrpc::handlers::moderation::state_json;

    let test = "takedowns-no-tombstone";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let held = f.private_post(ALICE, "3kheld222222", &aud, None).await;
    f.apply_op(ALICE, Action::Delete, NSID_POST_PRIVATE, "3kheld222222", REV2, None).await;
    f.apply_op(ALICE, Action::Delete, NSID_POST_PRIVATE, "3kscope22222", REV2, None).await;
    let in_scope = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3kscope22222");
    let never = format!("at://{CAROL}/{NSID_POST_PRIVATE}/3knever22222");
    let like = format!("at://{ALICE}/tools.kryphocron.feed.like/3klike222222");
    crate::test_support::posts::tombstone(p, &like, REV2).await;
    let tombstones = "SELECT count(*) FROM private_tombstones";
    assert_eq!(count(p, &format!("{tombstones} WHERE uri = '{held}' OR uri = '{in_scope}'")).await, 2, "both deletes are remembered");
    let kept = count(p, tombstones).await;
    let public = format!("at://{BOB}/{PUBLIC_POST}/3kpublic2222");
    crate::test_support::posts::tombstone(p, &public, REV2).await;

    let pds = StubPds::new(REV);
    let (reconciler, worker) = worker(p, &f.writer, &pds);
    let subjects = [held.clone(), in_scope.clone(), never.clone(), like.clone()];
    for s in subjects.iter().chain(std::iter::once(&public)) {
        label(p, s, "!takedown").await;
    }
    settle(&reconciler, &worker).await;
    for s in subjects.iter().chain(std::iter::once(&public)) {
        assert_eq!(row(p, s).await.map(|r| r.0), Some("active".to_string()), "{s}");
        negate(p, s).await;
    }
    let noted = Noted::start();
    settle(&reconciler, &worker).await;
    let asked = &subjects;
    let read = || async move { restore_states(p, KRYPHOCRON_SERVICE, asked).await.expect("states") };
    let states = read().await;
    assert_eq!(states.len(), 4);
    let first = shape(&state_json(&states[0]));
    assert_eq!(first, json!({"state": "restoring", "lastAnswer": "notFound", "changedAt": "time", "updatedAt": "time", "waitingSince": "time", "nextAttemptAt": "time"}));
    assert!(states.iter().all(|r| shape(&state_json(r)) == first), "{states:?}");
    assert_eq!(noted.take().iter().filter(|n| **n == "takedown_tombstone_probe").count(), 1, "the public post's probe only");
    assert_eq!(row(p, &public).await.map(|r| (r.0, r.1)), Some(("restored".to_string(), Some("deleted".to_string()))));

    exec(p, "UPDATE takedowns SET waiting_since = now() - interval '2 hours', not_before = now() WHERE state = 'restoring'").await;
    run(&worker).await;
    let states = read().await;
    let first = shape(&state_json(&states[0]));
    assert_eq!(first, json!({"state": "restored", "lastAnswer": "notFound", "changedAt": "time", "updatedAt": "time"}));
    assert!(states.iter().all(|r| shape(&state_json(r)) == first), "{states:?}");
    assert!(!noted.take().contains(&"takedown_tombstone_probe"));
    assert_eq!(count(p, tombstones).await, kept, "the private tombstones stay");
    // The public service reads none of them, and the kryphocron one not
    // the public post.
    assert!(restore_states(p, SERVICE, &subjects).await.expect("states").is_empty());
    assert!(restore_states(p, KRYPHOCRON_SERVICE, std::slice::from_ref(&public)).await.expect("states").is_empty());
    db.drop_db().await;
}

/// The startup rollout queues no follow check for a taken-down owner of a
/// `following` audience; its takedown's end does.
#[tokio::test]
async fn the_rollout_skips_a_taken_down_owner() {
    let test = "takedowns-rollout";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    f.audience(ALICE, "3kfollowing2", Some("following"), &[]).await;
    exec(p, "UPDATE sync_state SET follows_verified_at = NULL").await;
    exec(p, "DELETE FROM backfill_jobs").await;
    exec(p, &format!("INSERT INTO takedowns (subject, state) VALUES ('{ALICE}', 'active')")).await;
    let queued = KryphocronPrivateTier.enqueue_following_verification(p).await.expect("rollout");
    assert_eq!(queued, 0);
    exec(p, "UPDATE takedowns SET state = 'restoring'").await;
    assert_eq!(KryphocronPrivateTier.enqueue_following_verification(p).await.expect("rollout"), 1);
    db.drop_db().await;
}
