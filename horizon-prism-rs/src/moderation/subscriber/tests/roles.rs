//! The two roles against the stub label stream: the binding at ingest,
//! the stream's head and the silence rules, a refused connect, a move
//! between the lists, and the per-role Health check.

use chrono::TimeDelta;

use super::*;
use crate::admin::health::{Level, ModerationInputs, moderation_check};

/// A kryphocron record of `did`.
fn kpost(did: &str) -> String {
    format!("at://{did}/tools.kryphocron.feed.postPrivate/3kaaaaaaaaaa2")
}

/// A database with `SRC` bound in `role`.
async fn db_as(test: &str, role: Role) -> Option<crate::test_support::TestDb> {
    let db = fresh_db(test).await?;
    sources::sync(&db.pool, &[(SRC.to_string(), role)]).await.expect("bind");
    Some(db)
}

async fn put_state(pool: &PgPool, src: &str, stored: Stored) {
    let mut conn = pool.acquire().await.expect("conn");
    save_state(&mut conn, src, &stored).await.expect("state");
}

/// A verified row of `SRC` in `generation`, written as a stream would.
async fn put_row(pool: &PgPool, kp: &K256Keypair, uri: &str, val: &str, seq: i64, generation: i32) {
    let l = StreamLabel::parse(&label(kp, uri, val, false, OLD)).expect("label");
    let mut conn = pool.acquire().await.expect("conn");
    upsert(&mut conn, &l, true, seq, generation).await.expect("upsert");
}

fn status(run: &Run) -> SourceStatus {
    run.statuses.get(SRC).expect("status")
}

fn dead_pool() -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy("postgres://nobody@127.0.0.1:9/nothing")
        .expect("lazy pool")
}

/// A public source drops every label on a kryphocron record, negations
/// included, before the signature check (no key re-read), and counts them
/// as misrouted; the rest of the frame is stored, the cursor moves past it,
/// and a misrouted takedown reaches no reconcile.
#[tokio::test]
async fn a_public_source_drops_kryphocron_subjects() {
    let Some(db) = db_as("labels_misrouted_public", Role::Public).await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(
        1,
        vec![
            label(&kp, &kpost(X), "!takedown", false, OLD),
            label(&kp, &format!("at://{X}/tools.kryphocron.feed.postPublic/3kaaaaaaaaaa2"), "!hide", false, OLD),
            label(&kp, &format!("at://{X}/tools.kryphocron.policy.audience/3kaaaaaaaaaa2"), "!takedown", false, OLD),
            label(&kp, &kpost(Y), "!takedown", true, OLD),
            forged(&kp, &kpost(Z), "!takedown", false, OLD),
            label(&kp, X, "!takedown", false, OLD),
            label(&kp, &post_of(Y), "!hide", false, OLD),
        ],
    ))]);
    let run = start_as(p, &docs, Arc::clone(&stream), fast(), Role::Public);
    until("the tip", || async { !run.seen.calls().is_empty() }).await;
    assert_eq!(rows(p).await, 2, "the account's takedown and the public post's hide");
    assert_eq!(stored(p).await.cursor, 1);
    assert_eq!(docs.fresh.load(Ordering::SeqCst), 0, "a misrouted label's signature is never checked");
    assert_eq!(run.seen.calls().iter().flat_map(|c| c.1.clone()).collect::<Vec<_>>(), [X.to_string()]);
    let s = status(&run);
    assert_eq!((s.dropped, s.misrouted, s.rejected), (5, 5, 0));
    assert!(s.last_misrouted_at.is_some());
    let check = moderation_check(Some(&ModerationInputs { sources: vec![s], ..ModerationInputs::default() }), Role::Public, Utc::now());
    assert!(check.level == Level::Red && check.text.contains("sent 5 labels for subjects its list does not take"), "{check:?}");
    db.drop_db().await;
}

/// A kryphocron source drops every account label and every label on a
/// record of another collection, negations included, and stores and
/// enforces its kryphocron labels.
#[tokio::test]
async fn a_kryphocron_source_drops_everything_else() {
    let Some(db) = db_as("labels_misrouted_kryphocron", Role::Kryphocron).await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(
        1,
        vec![
            label(&kp, X, "!takedown", false, OLD),
            label(&kp, X, "!suspend", false, OLD),
            label(&kp, &post_of(Y), "!hide", false, OLD),
            label(&kp, &format!("at://{Y}/app.bsky.actor.profile/self"), "!takedown", false, OLD),
            label(&kp, &post_of(Z), "!takedown", true, OLD),
            label(&kp, &kpost(X), "!takedown", false, OLD),
            label(&kp, &kpost(Y), "!hide", false, OLD),
        ],
    ))]);
    let run = start_as(p, &docs, Arc::clone(&stream), fast(), Role::Kryphocron);
    until("the tip", || async { !run.seen.calls().is_empty() }).await;
    assert_eq!(rows(p).await, 2);
    assert_eq!(enforced(p, &kpost(X)).await, ["!takedown"]);
    assert_eq!(enforced(p, &kpost(Y)).await, ["!hide"]);
    assert!(enforced(p, X).await.is_empty());
    assert_eq!(run.seen.calls().iter().flat_map(|c| c.1.clone()).collect::<Vec<_>>(), [kpost(X)]);
    let s = status(&run);
    assert_eq!((s.role, s.dropped, s.misrouted), (Role::Kryphocron, 5, 5));
    assert_eq!(stored(p).await.role, Role::Kryphocron, "the subscriber's role is what it writes");
    db.drop_db().await;
}

/// Only `Subscriber::kryphocron` builds a kryphocron source (with its
/// token connector); `new` builds a public one.
#[tokio::test]
async fn the_constructors_set_the_role() {
    let inner = Arc::new(crate::moderation::connector::GuardedConnector::new(crate::net::Transports::loopback_for_tests().internal().clone(), "test").expect("tls"));
    let key = crate::kryphocron_glue::ServiceKey::new("prism.example.com", &[7u8; 32]).expect("key");
    let docs = Docs::new(&K256Keypair::generate());
    let k = Subscriber::kryphocron(dead_pool(), SRC, Arc::clone(&docs) as Arc<dyn LabelerDocs>, inner, key, Arc::new(HideOnly), Statuses::default());
    assert_eq!(k.role(), Role::Kryphocron);
    let p = Subscriber::new(dead_pool(), SRC, docs, Arc::new(Stream::default()), Arc::new(HideOnly), Statuses::default());
    assert_eq!(p.role(), Role::Public);
}

/// When silence is the tip, case by case: the stored cursor decides before
/// any frame, a replay that has committed nothing never ends by silence
/// (an uncommitted frame or not), and a frame counts from the later of it
/// and the connection's open.
#[tokio::test]
async fn silence_is_decided_by_the_stored_cursor() {
    let s = Subscriber::new(dead_pool(), SRC, Docs::new(&K256Keypair::generate()), Arc::new(Stream::default()), Arc::new(HideOnly), Statuses::default()).with_timing(fast());
    let t = fast();
    let before = Instant::now();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let open = Instant::now();
    let after = open + Duration::from_millis(100);
    let task = |cursor: i64, replaying: bool, last_frame: Option<Instant>| Task {
        stored: Stored { cursor, replaying, generation: 1, ..Stored::default() },
        collected: BTreeSet::new(),
        last_frame,
        catching_up: true,
        doc: None,
        failures: 0,
        highest: 0,
    };
    for (case, cursor, replaying, last, want) in [
        ("a first read", 0, false, None, Some(open + t.first_idle)),
        ("a resume", 5, false, None, Some(open + t.idle)),
        ("a restart mid-replay", 5, true, None, Some(open + t.idle)),
        ("a replay that has committed nothing", 0, true, None, None),
        ("a replay whose first frame did not commit", 0, true, Some(after), None),
        ("a frame before this connection", 5, false, Some(before), Some(open + t.idle)),
        ("a frame on this connection", 5, false, Some(after), Some(after + t.idle)),
        ("a first read's frame", 0, false, Some(after), Some(after + t.idle)),
        ("a replay's committed frame", 5, true, Some(after), Some(after + t.idle)),
    ] {
        assert_eq!(s.silence_tip(&task(cursor, replaying, last), open), want, "{case}");
    }
    let done = Task { catching_up: false, ..task(5, false, None) };
    assert_eq!(s.silence_tip(&done, open), None, "at the head");
}

/// A resumed source on a quiet stream reaches its head 30 s (here 600 ms)
/// after the connection opens, and is no longer behind.
#[tokio::test]
async fn a_quiet_resume_reaches_its_head() {
    let Some(db) = db("labels_quiet_resume").await else { return };
    let p = &db.pool;
    put_state(p, SRC, Stored { cursor: 5, ..Stored::default() }).await;
    let docs = Docs::new(&K256Keypair::generate());
    let stream = Arc::new(Stream::default());
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("connected", || async { !stream.opened().is_empty() }).await;
    assert!(status(&run).behind_since.is_some());
    until("the head", || async { status(&run).connection == Connection::Connected }).await;
    let took = Instant::now() - stream.opened()[0];
    assert!(took >= fast().idle - Duration::from_millis(30) && took < fast().first_idle, "{took:?}");
    assert_eq!(status(&run).behind_since, None);
    db.drop_db().await;
}

/// A first read with no frame (or only an `#info`) is not at its head
/// past the idle time, and is at 2 minutes (here 1.5 s), not failing
/// Health.
#[tokio::test]
async fn a_quiet_first_read_reaches_its_head_late() {
    let Some(db) = db("labels_quiet_first").await else { return };
    let p = &db.pool;
    let docs = Docs::new(&K256Keypair::generate());
    for script in [Vec::new(), vec![Step::Frame(info_frame("OutdatedCursor"))]] {
        exec_reset(p).await;
        let stream = Arc::new(Stream::default());
        stream.then(script);
        let run = start(p, &docs, Arc::clone(&stream), fast());
        until("connected", || async { !stream.opened().is_empty() }).await;
        let open = stream.opened()[0];
        tokio::time::sleep_until(open + fast().idle + Duration::from_millis(300)).await;
        assert_eq!(status(&run).connection, Connection::CatchingUp, "not past the idle time alone");
        until("the head", || async { status(&run).connection == Connection::Connected }).await;
        assert!(Instant::now() - open >= fast().first_idle - Duration::from_millis(30));
        let s = status(&run);
        assert_eq!(s.behind_since, None);
        let check = moderation_check(Some(&ModerationInputs { sources: vec![s], ..ModerationInputs::default() }), Role::Public, Utc::now());
        assert_eq!(check.level, Level::Ok, "{check:?}");
        drop(run);
    }
    db.drop_db().await;
}

/// A source that had frames and reached its head, then lost its stream for
/// longer than the idle time (each connect refused with a 401), is behind
/// from the loss, shows the status as its last error (never more), and
/// reaches its head again only the idle time after the new connection
/// opens, not at once.
#[tokio::test]
async fn a_reconnect_after_an_outage_is_behind_until_its_own_idle_time() {
    let Some(db) = db("labels_outage").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let idle = fast().idle;
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(2, vec![label(&kp, Y, "!hide", false, OLD)])),
        Step::Wait(idle + Duration::from_millis(400)),
        Step::Close,
    ]);
    *stream.refusal.lock().expect("lock") = Some("HTTP error: 401 Unauthorized".into());
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the first head", || async { status(&run).connection == Connection::Connected }).await;
    assert_eq!(status(&run).behind_since, None);
    stream.refuse.store(6, Ordering::SeqCst);
    until("the loss", || async { status(&run).connection == Connection::Reconnecting && status(&run).last_error.is_some() }).await;
    let s = status(&run);
    assert!(s.behind_since.is_some(), "behind from the loss");
    assert_eq!(s.last_error.as_deref(), Some("HTTP error: 401 Unauthorized"));
    until("the new connection", || async { stream.opened().len() >= 2 }).await;
    let open = stream.opened()[1];
    assert!(open - stream.opened()[0] > idle * 2, "the outage was longer than the idle time");
    until("the head again", || async { status(&run).connection == Connection::Connected }).await;
    assert!(Instant::now() - open >= idle - Duration::from_millis(30), "not at once on the reconnect");
    let s = status(&run);
    assert_eq!((s.behind_since, s.last_error), (None, None));
    db.drop_db().await;
}

/// A generation replay stored at cursor 0 (nothing of it committed) with no
/// frame since the start does not end by silence: the older generation's
/// rows stay, and nothing is handed on.
#[tokio::test]
async fn a_replay_that_has_committed_nothing_waits_for_a_frame() {
    let Some(db) = db("labels_replay_waits").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    put_row(p, &kp, Y, "!takedown", 5, 0).await;
    put_state(p, SRC, Stored { cursor: 0, generation: 1, replaying: true, replay_high_seq: 10, ..Stored::default() }).await;
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("connected", || async { !stream.opened().is_empty() }).await;
    tokio::time::sleep_until(stream.opened()[0] + fast().first_idle + Duration::from_millis(500)).await;
    assert!(stored(p).await.replaying);
    assert!(row(p, Y, "!takedown").await.is_some(), "the older row stands");
    assert!(run.seen.calls().is_empty());
    assert!(status(&run).behind_since.is_some());
    db.drop_db().await;
}

/// Prism restarted mid-replay: a replay stored above cursor 0 whose stream
/// then sends nothing ends by silence the idle time after the open, and
/// drops the older generation's rows there.
#[tokio::test]
async fn a_replay_resumed_above_zero_ends_by_silence() {
    let Some(db) = db("labels_replay_resumed").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    put_row(p, &kp, Y, "!takedown", 5, 0).await;
    put_row(p, &kp, X, "!takedown", 2, 1).await;
    put_state(p, SRC, Stored { cursor: 3, generation: 1, replaying: true, replay_high_seq: 10, ..Stored::default() }).await;
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the tip", || async { !stored(p).await.replaying }).await;
    assert!(Instant::now() - stream.opened()[0] >= fast().idle - Duration::from_millis(30));
    assert_eq!(row(p, Y, "!takedown").await, None, "the older generation's row is dropped");
    assert!(row(p, X, "!takedown").await.is_some());
    assert_eq!(run.seen.calls().iter().flat_map(|c| c.1.clone()).collect::<Vec<_>>(), [Y.to_string()]);
    db.drop_db().await;
}

/// The regression: a sequence restart mid-run, after the older
/// generation's frames and its tip, whose new connection sends nothing for
/// a long while. The replay does not end by silence (no older row dropped,
/// no takedown handed on) until a frame of its own generation, and then
/// the idle time after that frame.
#[tokio::test]
async fn a_restart_mid_run_waits_for_its_own_first_frame() {
    let Some(db) = db("labels_future_cursor_mid_run").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let idle = fast().idle;
    let quiet = Duration::from_millis(2500);
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Frame(labels_frame(10, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(11, vec![label(&kp, Y, "!takedown", false, OLD)])),
        Step::Wait(idle + Duration::from_millis(400)),
        Step::Frame(error_frame("FutureCursor")),
    ]);
    stream.then(vec![Step::Wait(quiet), Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the older generation's head", || async { run.seen.calls().len() == 1 }).await;
    assert_eq!(status(&run).behind_since, None);
    until("the restart", || async { stored(p).await.generation == 1 }).await;
    assert!(status(&run).behind_since.is_some(), "behind from the restart");
    until("the replay's connection", || async { stream.opened().len() >= 2 }).await;
    let open = stream.opened()[1];
    tokio::time::sleep_until(open + quiet - Duration::from_millis(300)).await;
    assert!(stored(p).await.replaying, "no tip by silence before the replay's first frame");
    assert!(row(p, Y, "!takedown").await.is_some(), "no older row dropped");
    assert_eq!(row(p, X, "!takedown").await.map(|r| r.2), Some(0));
    assert_eq!(run.seen.calls().len(), 1, "no takedown handed on");
    until("the replay's tip", || async { !stored(p).await.replaying }).await;
    assert!(Instant::now() - open >= quiet + idle - Duration::from_millis(50));
    assert_eq!(row(p, Y, "!takedown").await, None);
    assert_eq!(row(p, X, "!takedown").await.map(|r| r.2), Some(1));
    assert!(run.seen.calls().last().expect("the tip").1.contains(&Y.to_string()));
    assert_eq!(status(&run).behind_since, None);
    db.drop_db().await;
}

/// A replay at cursor 0 whose first frame's commit fails, reconnecting to a
/// stream that sends nothing, does not end by silence and drops nothing.
#[tokio::test]
async fn a_replay_whose_first_commit_failed_drops_nothing() {
    let Some(db) = db("labels_replay_commit_failed").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    put_row(p, &kp, Y, "!takedown", 5, 0).await;
    put_state(p, SRC, Stored { cursor: 0, generation: 1, replaying: true, replay_high_seq: 10, ..Stored::default() }).await;
    sqlx::query("ALTER TABLE worker_state ADD CONSTRAINT labels_test_no_writes CHECK (false) NOT VALID").execute(p).await.expect("block writes");
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the reconnect after the failed commit", || async { stream.opened().len() >= 2 }).await;
    sqlx::query("ALTER TABLE worker_state DROP CONSTRAINT labels_test_no_writes").execute(p).await.expect("unblock");
    tokio::time::sleep_until(stream.opened()[1] + fast().first_idle + Duration::from_millis(300)).await;
    let s = stored(p).await;
    assert!(s.replaying && s.cursor == 0, "{s:?}");
    assert!(row(p, Y, "!takedown").await.is_some());
    assert!(run.seen.calls().is_empty());
    db.drop_db().await;
}

/// A stream that answers pings with pongs and sends nothing else stays
/// connected past the silence limit; one that sends nothing is dropped.
#[tokio::test]
async fn pongs_count_against_the_silence_timer() {
    let Some(db) = db("labels_pongs").await else { return };
    let p = &db.pool;
    let docs = Docs::new(&K256Keypair::generate());
    let timing = Timing { silent: Duration::from_millis(300), ping: Duration::from_millis(100), ..fast() };
    let stream = Arc::new(Stream::default());
    let mut pongs = Vec::new();
    for _ in 0..8 {
        pongs.push(Step::Wait(Duration::from_millis(100)));
        pongs.push(Step::Pong);
    }
    stream.then(pongs);
    let _run = start(p, &docs, Arc::clone(&stream), timing);
    until("connected", || async { !stream.opened().is_empty() }).await;
    tokio::time::sleep_until(stream.opened()[0] + Duration::from_millis(700)).await;
    assert_eq!(stream.opened().len(), 1, "pongs keep it connected");
    until("dropped once the pongs stop", || async { stream.opened().len() >= 2 }).await;
    let gap = stream.opened()[1] - stream.opened()[0];
    assert!(gap >= Duration::from_millis(800 + 250), "{gap:?}");
    db.drop_db().await;
}

/// A move between the lists, state by state: a replay from 0 that ends no
/// earlier than the highest `seq` read (an earlier replay's mark kept), the
/// role alone for a state that has read nothing or does not decode, and
/// nothing for a source whose role is unchanged. Run again with no change,
/// it changes nothing; a failure is an error.
#[tokio::test]
async fn adopt_roles_replays_a_moved_source() {
    let Some(db) = db("labels_adopt_roles").await else { return };
    let p = &db.pool;
    let same = "did:plc:ssssssssssssssssssssssss";
    put_state(p, SRC, Stored { cursor: 40, ..Stored::default() }).await;
    put_state(p, X, Stored { cursor: 40, generation: 2, replaying: true, replay_high_seq: 100, role: Role::Public }).await;
    put_state(p, Y, Stored::default()).await;
    sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, '\"nope\"'::jsonb, now())").bind(state_key(OTHER)).execute(p).await.expect("undecodable");
    put_state(p, same, Stored { cursor: 7, ..Stored::default() }).await;
    let config = [(SRC, Role::Kryphocron), (X, Role::Kryphocron), (Y, Role::Kryphocron), (Z, Role::Kryphocron), (OTHER, Role::Kryphocron), (same, Role::Public)];
    let config: Vec<(String, Role)> = config.iter().map(|(d, r)| ((*d).to_string(), *r)).collect();
    adopt_roles(p, &config).await.expect("adopt");
    let k = Role::Kryphocron;
    assert_eq!(load_state(p, SRC).await.expect("state"), Stored { cursor: 0, generation: 1, replaying: true, replay_high_seq: 40, role: k });
    assert_eq!(load_state(p, X).await.expect("state"), Stored { cursor: 0, generation: 3, replaying: true, replay_high_seq: 100, role: k });
    assert_eq!(load_state(p, Y).await.expect("state"), Stored { role: k, ..Stored::default() });
    assert_eq!(load_state(p, Z).await.expect("state"), Stored { role: k, ..Stored::default() });
    assert_eq!(load_state(p, OTHER).await.expect("state"), Stored { role: k, ..Stored::default() });
    assert_eq!(load_state(p, same).await.expect("state"), Stored { cursor: 7, ..Stored::default() });
    adopt_roles(p, &config).await.expect("again");
    assert_eq!(load_state(p, SRC).await.expect("state"), Stored { cursor: 0, generation: 1, replaying: true, replay_high_seq: 40, role: k }, "no second replay");
    assert!(adopt_roles(&dead_pool(), &config).await.is_err());
    db.drop_db().await;
}

/// A public source with an account takedown and a stored row on a
/// kryphocron record moves to the kryphocron list: from the start its
/// account row stops applying and its kryphocron row applies; its stream is
/// read from 0 as a replay, and at the tip the rows it did not issue again
/// are dropped, their takedowns handed on with the new one.
#[tokio::test]
async fn a_move_reads_the_stream_again_under_the_new_role() {
    let Some(db) = db("labels_move").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    put_row(p, &kp, X, "!takedown", 30, 0).await;
    put_row(p, &kp, &kpost(Y), "!takedown", 31, 0).await;
    put_state(p, SRC, Stored { cursor: 40, ..Stored::default() }).await;
    assert_eq!(enforced(p, X).await, ["!takedown"]);
    assert!(enforced(p, &kpost(Y)).await.is_empty(), "a public source's kryphocron row never applied");
    let moved = [(SRC.to_string(), Role::Kryphocron)];
    sources::sync(p, &moved).await.expect("bind");
    adopt_roles(p, &moved).await.expect("adopt");
    assert!(enforced(p, X).await.is_empty(), "the old role's row stops applying");
    assert_eq!(enforced(p, &kpost(Y)).await, ["!takedown"]);
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, &kpost(Z), "!takedown", false, OLD), label(&kp, X, "!takedown", false, OLD)]))]);
    let run = start_as(p, &docs, Arc::clone(&stream), fast(), Role::Kryphocron);
    until("the replay's tip", || async { !stored(p).await.replaying }).await;
    assert!(stream.urls()[0].ends_with("cursor=0"));
    assert_eq!(row(p, X, "!takedown").await, None);
    assert_eq!(row(p, &kpost(Y), "!takedown").await, None, "not issued again");
    assert_eq!(row(p, &kpost(Z), "!takedown").await.map(|r| r.2), Some(1));
    assert_eq!(enforced(p, &kpost(Z)).await, ["!takedown"]);
    let mut handed: Vec<String> = run.seen.calls().iter().flat_map(|c| c.1.clone()).collect();
    handed.sort();
    let mut want = vec![X.to_string(), kpost(Y), kpost(Z)];
    want.sort();
    assert_eq!(handed, want);
    assert_eq!(status(&run).misrouted, 1, "the account label, now misrouted");
    assert_eq!(stored(p).await.role, Role::Kryphocron);
    db.drop_db().await;
}

/// A new kryphocron source commits its role, so a second start with no
/// change replays nothing; a sequence restart keeps the role.
#[tokio::test]
async fn a_new_kryphocron_source_keeps_its_role() {
    let Some(db) = db_as("labels_new_kryphocron", Role::Kryphocron).await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, &kpost(X), "!takedown", false, OLD)]))]);
    let run = start_as(p, &docs, Arc::clone(&stream), fast(), Role::Kryphocron);
    until("the commit", || async { stored(p).await.cursor == 1 }).await;
    drop(run);
    assert_eq!(stored(p).await.role, Role::Kryphocron);
    adopt_roles(p, &[(SRC.to_string(), Role::Kryphocron)]).await.expect("adopt");
    let s = stored(p).await;
    assert_eq!((s.cursor, s.replaying), (1, false), "no replay");
    let again = Arc::new(Stream::default());
    again.then(vec![Step::Frame(error_frame("FutureCursor"))]);
    let _run = start_as(p, &docs, Arc::clone(&again), fast(), Role::Kryphocron);
    until("the restart", || async { stored(p).await.generation == 1 }).await;
    assert_eq!(stored(p).await.role, Role::Kryphocron);
    db.drop_db().await;
}

/// A sequence restart on one source's stream changes only that source's
/// state.
#[tokio::test]
async fn each_source_keeps_its_own_state() {
    let Some(db) = db("labels_independent").await else { return };
    let p = &db.pool;
    put_state(p, SRC, Stored { cursor: 9, ..Stored::default() }).await;
    put_state(p, OTHER, Stored { cursor: 4, role: Role::Kryphocron, ..Stored::default() }).await;
    let docs = Docs::new(&K256Keypair::generate());
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(error_frame("FutureCursor"))]);
    let _run = start(p, &docs, Arc::clone(&stream), fast());
    until("the restart", || async { stored(p).await.generation == 1 }).await;
    assert_eq!(load_state(p, OTHER).await.expect("state"), Stored { cursor: 4, role: Role::Kryphocron, ..Stored::default() });
    db.drop_db().await;
}

/// The two Health checks: each reads only its own role's sources and
/// overdue and failing takedowns; behind its head over 5 minutes fails, counted from
/// when it fell behind (time disconnected included), with the kryphocron
/// check saying what it means; a misrouted label in the last 24 hours
/// fails.
#[test]
fn the_health_checks_split_by_role() {
    let now = Utc::now();
    let public = || SourceStatus { connection: Connection::Connected, disconnected_since: None, behind_since: None, ..SourceStatus::new(X, Role::Public) };
    let kryphocron = || SourceStatus { connection: Connection::Connected, disconnected_since: None, behind_since: None, ..SourceStatus::new(Y, Role::Kryphocron) };
    let inputs = |sources: Vec<SourceStatus>, overdue: i64, overdue_k: i64| ModerationInputs {
        sources,
        unverified_day: Some(Vec::new()),
        overdue: Some(overdue),
        overdue_kryphocron: Some(overdue_k),
        failing: Some(0),
        failing_kryphocron: Some(0),
    };
    let check = |sources: Vec<SourceStatus>, overdue: i64, overdue_k: i64, role: Role| moderation_check(Some(&inputs(sources, overdue, overdue_k)), role, now);
    let ok = check(vec![public(), kryphocron()], 0, 0, Role::Kryphocron);
    assert_eq!((ok.name, ok.level), ("Kryphocron moderation labels", Level::Ok));
    let none = check(vec![public()], 0, 0, Role::Kryphocron);
    assert!(none.level == Level::Ok && none.text.contains("No kryphocron moderation service is configured."), "{none:?}");
    // Disconnected over 5 minutes: only its own role's check.
    let away = SourceStatus { connection: Connection::Reconnecting, disconnected_since: Some(now - TimeDelta::minutes(6)), behind_since: Some(now - TimeDelta::minutes(6)), last_error: Some("HTTP error: 401 Unauthorized".into()), ..kryphocron() };
    assert_eq!(check(vec![public(), away.clone()], 0, 0, Role::Kryphocron).level, Level::Red);
    assert_eq!(check(vec![public(), away], 0, 0, Role::Public).level, Level::Ok);
    // Behind 6 minutes, connected again 2 of them: red; 4 minutes: not.
    let behind = SourceStatus { behind_since: Some(now - TimeDelta::minutes(6)), ..kryphocron() };
    let red = check(vec![behind], 0, 0, Role::Kryphocron);
    assert!(red.level == Level::Red && red.text.contains("has been behind for 6 minutes: a takedown it has issued may not apply yet."), "{red:?}");
    let short = SourceStatus { behind_since: Some(now - TimeDelta::minutes(4)), ..kryphocron() };
    assert_eq!(check(vec![short], 0, 0, Role::Kryphocron).level, Level::Ok);
    let public_behind = SourceStatus { behind_since: Some(now - TimeDelta::minutes(6)), ..public() };
    let red = check(vec![public_behind], 0, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.ends_with("has been behind for 6 minutes."), "{red:?}");
    // A misrouted label within 24 hours, and not after.
    let misrouted = SourceStatus { misrouted: 3, last_misrouted_at: Some(now - TimeDelta::hours(2)), ..public() };
    let red = check(vec![misrouted.clone()], 0, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.contains("sent 3 labels for subjects its list does not take: check that it is in the right list."), "{red:?}");
    let old = SourceStatus { last_misrouted_at: Some(now - TimeDelta::hours(25)), ..misrouted };
    assert_eq!(check(vec![old], 0, 0, Role::Public).level, Level::Ok);
    // Overdue takedowns, by subject kind.
    assert_eq!(check(vec![public(), kryphocron()], 0, 1, Role::Kryphocron).level, Level::Red);
    assert_eq!(check(vec![public(), kryphocron()], 0, 1, Role::Public).level, Level::Ok);
    assert_eq!(check(vec![public(), kryphocron()], 1, 0, Role::Public).level, Level::Red);
    // Failing takedowns, by subject kind, each with its own line.
    let failing = |public_n: i64, kryphocron_n: i64, role: Role| {
        moderation_check(Some(&ModerationInputs { failing: Some(public_n), failing_kryphocron: Some(kryphocron_n), ..inputs(vec![public(), kryphocron()], 0, 0) }), role, now)
    };
    let red = failing(0, 2, Role::Kryphocron);
    assert!(red.level == Level::Red && red.text.contains("2 takedowns removing or restoring for over an hour failed in Prism on their latest attempt."), "{red:?}");
    assert!(!red.text.contains("have been removing"), "{red:?}");
    assert_eq!(red.link.map(|l| l.0), Some("/admin/labels"));
    assert_eq!(failing(0, 2, Role::Public).level, Level::Ok);
    let red = failing(1, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.contains("1 takedown removing or restoring for over an hour failed in Prism on its latest attempt."), "{red:?}");
    assert_eq!(failing(1, 0, Role::Kryphocron).level, Level::Ok);
    // A count that did not finish fails nothing.
    let unknown = moderation_check(Some(&ModerationInputs { failing: None, failing_kryphocron: None, ..inputs(vec![public()], 0, 0) }), Role::Public, now);
    assert_eq!(unknown.level, Level::Ok);
}
