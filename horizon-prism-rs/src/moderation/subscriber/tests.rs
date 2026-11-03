//! The label subscriber against a stub label stream: replay from 0 and the
//! cursor committed with its labels, reconnects and their backoff, a
//! sequence restart's generation replay, the frames that are skipped or
//! that stop the stream, catching up and its tip, the subject check, and
//! the signature rules.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::SecondsFormat;
use proto_blue::crypto::{K256Keypair, Keypair, Signer};
use proto_blue::ws::{ErrorFrame, MessageFrame, WsError};

use super::*;
use crate::moderation::sources;
use crate::test_support::fresh_db;

mod roles;

const SRC: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
const OTHER: &str = "did:plc:oooooooooooooooooooooooo";
const X: &str = "did:plc:xxxxxxxxxxxxxxxxxxxxxxxx";
const Y: &str = "did:plc:yyyyyyyyyyyyyyyyyyyyyyyy";
const Z: &str = "did:plc:zzzzzzzzzzzzzzzzzzzzzzzz";
/// Long before the tip's age.
const OLD: &str = "2020-01-01T00:00:00.000Z";

fn now_ts() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn post_of(did: &str) -> String {
    format!("at://{did}/app.bsky.feed.post/3kaaaaaaaaaa2")
}

fn key_of(kp: &K256Keypair) -> String {
    proto_blue::crypto::format_did_key("ES256K", &kp.public_key_compressed())
}

/// `m` signed by `kp`, as a labeler signs a label.
fn signed(kp: &K256Keypair, mut m: BTreeMap<String, LexValue>) -> LexValue {
    m.remove("sig");
    let bytes = proto_blue::lex_cbor::encode(&LexValue::Map(m.clone())).expect("cbor");
    m.insert("sig".into(), LexValue::Bytes(kp.sign(&bytes).expect("sign")));
    LexValue::Map(m)
}

fn fields(src: &str, uri: &str, val: &str, neg: bool, cts: &str) -> BTreeMap<String, LexValue> {
    let mut m = BTreeMap::new();
    m.insert("ver".into(), LexValue::Integer(1));
    m.insert("src".into(), LexValue::String(src.into()));
    m.insert("uri".into(), LexValue::String(uri.into()));
    m.insert("val".into(), LexValue::String(val.into()));
    m.insert("cts".into(), LexValue::String(cts.into()));
    if neg {
        m.insert("neg".into(), LexValue::Bool(true));
    }
    m
}

/// A label from `SRC`, signed.
fn label(kp: &K256Keypair, uri: &str, val: &str, neg: bool, cts: &str) -> LexValue {
    signed(kp, fields(SRC, uri, val, neg, cts))
}

/// A label from `SRC` whose signature does not match it.
fn forged(kp: &K256Keypair, uri: &str, val: &str, neg: bool, cts: &str) -> LexValue {
    let LexValue::Map(mut m) = label(kp, uri, val, neg, cts) else { unreachable!() };
    m.insert("cts".into(), LexValue::String("2020-01-02T00:00:00.000Z".into()));
    LexValue::Map(m)
}

fn labels_frame(seq: i64, labels: Vec<LexValue>) -> Vec<u8> {
    let mut body = BTreeMap::new();
    body.insert("seq".into(), LexValue::Integer(seq));
    body.insert("labels".into(), LexValue::Array(labels));
    Frame::Message(MessageFrame { r#type: Some("#labels".into()), body: LexValue::Map(body) }).encode().expect("frame")
}

fn error_frame(name: &str) -> Vec<u8> {
    Frame::Error(ErrorFrame { error: name.into(), message: None }).encode().expect("frame")
}

fn info_frame(name: &str) -> Vec<u8> {
    let mut body = BTreeMap::new();
    body.insert("name".into(), LexValue::String(name.into()));
    Frame::Message(MessageFrame { r#type: Some("#info".into()), body: LexValue::Map(body) }).encode().expect("frame")
}

#[derive(Clone)]
enum Step {
    Frame(Vec<u8>),
    Pong,
    Wait(Duration),
    Close,
}

/// One scripted connection; once its steps are done it stays open and
/// sends nothing.
struct Scripted {
    steps: VecDeque<Step>,
    until: Option<Instant>,
}

#[async_trait]
impl WebSocketTransport for Scripted {
    async fn recv(&mut self) -> Result<Option<WsFrame>, WsError> {
        loop {
            match self.steps.front().cloned() {
                None => std::future::pending::<()>().await,
                Some(Step::Frame(bytes)) => {
                    self.steps.pop_front();
                    return Ok(Some(WsFrame::Binary(bytes)));
                }
                Some(Step::Pong) => {
                    self.steps.pop_front();
                    return Ok(Some(WsFrame::Pong(Vec::new())));
                }
                Some(Step::Close) => {
                    self.steps.pop_front();
                    return Ok(None);
                }
                Some(Step::Wait(d)) => {
                    let until = *self.until.get_or_insert_with(|| Instant::now() + d);
                    tokio::time::sleep_until(until).await;
                    self.until = None;
                    self.steps.pop_front();
                }
            }
        }
    }

    async fn send(&mut self, _frame: WsFrame) -> Result<(), WsError> {
        Ok(())
    }

    async fn close(&mut self) -> Result<(), WsError> {
        Ok(())
    }
}

/// The stub label stream: each connection takes the next script, and the
/// URLs dialled are kept.
#[derive(Default)]
struct Stream {
    scripts: Mutex<VecDeque<Vec<Step>>>,
    urls: Mutex<Vec<String>>,
    /// When each connect that was not refused opened.
    opened: Mutex<Vec<Instant>>,
    /// Refuse this many connects first.
    refuse: AtomicUsize,
    /// What a refused connect fails with; "refused" when unset.
    refusal: Mutex<Option<String>>,
}

impl Stream {
    fn then(&self, steps: Vec<Step>) {
        self.scripts.lock().expect("lock").push_back(steps);
    }

    fn urls(&self) -> Vec<String> {
        self.urls.lock().expect("lock").clone()
    }

    fn opened(&self) -> Vec<Instant> {
        self.opened.lock().expect("lock").clone()
    }
}

#[async_trait]
impl WebSocketConnector for Stream {
    async fn connect(&self, url: &str) -> Result<Box<dyn WebSocketTransport>, WsError> {
        self.urls.lock().expect("lock").push(url.to_string());
        if self.refuse.load(Ordering::SeqCst) > 0 {
            self.refuse.fetch_sub(1, Ordering::SeqCst);
            let why = self.refusal.lock().expect("lock").clone().unwrap_or_else(|| "refused".into());
            return Err(WsError::Transport(why));
        }
        self.opened.lock().expect("lock").push(Instant::now());
        let steps = self.scripts.lock().expect("lock").pop_front().unwrap_or_default();
        Ok(Box::new(Scripted { steps: steps.into(), until: None }))
    }
}

/// The source's document: its key, which a fresh read may replace.
struct Docs {
    key: Mutex<String>,
    rotated: Mutex<Option<String>>,
    fresh: AtomicUsize,
}

impl Docs {
    fn new(kp: &K256Keypair) -> Arc<Self> {
        Arc::new(Self { key: Mutex::new(key_of(kp)), rotated: Mutex::new(None), fresh: AtomicUsize::new(0) })
    }
}

#[async_trait]
impl LabelerDocs for Docs {
    async fn doc(&self, _did: &str, fresh: bool) -> Option<LabelerDoc> {
        if fresh {
            self.fresh.fetch_add(1, Ordering::SeqCst);
            if let Some(k) = self.rotated.lock().expect("lock").take() {
                *self.key.lock().expect("lock") = k;
            }
        }
        Some(LabelerDoc { key: Some(self.key.lock().expect("lock").clone()), endpoint: Some("https://labeler.example".into()) })
    }
}

/// Every hand-on of takedown subjects, with when it came.
#[derive(Default)]
struct Seen(Mutex<Vec<(Instant, Vec<String>)>>);

impl Seen {
    fn calls(&self) -> Vec<(Instant, Vec<String>)> {
        self.0.lock().expect("lock").clone()
    }
}

#[async_trait]
impl Reconcile for Seen {
    async fn reconcile(&self, _src: &str, subjects: Vec<String>) {
        self.0.lock().expect("lock").push((Instant::now(), subjects));
    }
}

/// Short pauses: batches of 5 or 40 ms, the idle tip after 600 ms, a first
/// read's after 1.5 s.
fn fast() -> Timing {
    Timing {
        batch_labels: 5,
        batch_wait: Duration::from_millis(40),
        tip_age: Duration::from_secs(300),
        idle: Duration::from_millis(600),
        first_idle: Duration::from_millis(1500),
        ping: Duration::from_secs(10),
        silent: Duration::from_secs(30),
        backoff_first: Duration::from_millis(20),
        backoff_max: Duration::from_millis(200),
        max_frame: 4096,
        resolve_after: 3,
    }
}

struct Run {
    seen: Arc<Seen>,
    statuses: Statuses,
    handle: JoinHandle<()>,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn start(pool: &PgPool, docs: &Arc<Docs>, stream: Arc<Stream>, timing: Timing) -> Run {
    start_as(pool, docs, stream, timing, Role::Public)
}

/// [`start`], the source in `role`.
fn start_as(pool: &PgPool, docs: &Arc<Docs>, stream: Arc<Stream>, timing: Timing, role: Role) -> Run {
    let seen = Arc::new(Seen::default());
    let statuses = Statuses::new(&[(SRC.to_string(), role)]);
    let handle = Subscriber::new(
        pool.clone(),
        SRC,
        Arc::clone(docs) as Arc<dyn LabelerDocs>,
        Arc::clone(&stream) as Arc<dyn WebSocketConnector>,
        Arc::clone(&seen) as Arc<dyn Reconcile>,
        statuses.clone(),
    )
    .with_role_for_tests(role)
    .with_timing(timing)
    .spawn();
    Run { seen, statuses, handle }
}

/// Wait up to 10 s for `cond`.
async fn until<F, Fut>(what: &str, cond: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// A stored row's `(neg, verified, generation, seq)`.
async fn row(pool: &PgPool, uri: &str, val: &str) -> Option<(bool, bool, i32, i64)> {
    sqlx::query_as("SELECT neg, verified, generation, seq FROM external_labels WHERE src = $1 AND uri = $2 AND val = $3")
        .bind(SRC)
        .bind(uri)
        .bind(val)
        .fetch_optional(pool)
        .await
        .expect("row")
}

async fn rows(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM external_labels").fetch_one(pool).await.expect("count")
}

/// What the gate's view holds for `subject`.
async fn enforced(pool: &PgPool, subject: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT val FROM enforced_labels WHERE subject = $1 ORDER BY val").bind(subject).fetch_all(pool).await.expect("view")
}

async fn stored(pool: &PgPool) -> Stored {
    load_state(pool, SRC).await.expect("state")
}

async fn db(test: &str) -> Option<crate::test_support::TestDb> {
    let db = fresh_db(test).await?;
    sources::sync(&db.pool, &crate::moderation::sources::public(&[SRC])).await.expect("bind");
    Some(db)
}

#[test]
fn subjects_name_an_account_or_a_record() {
    assert!(subject_ok(X));
    assert!(subject_ok(&post_of(X)));
    for bad in ["at://alice.example/app.bsky.feed.post/3kaaaaaaaaaa2", "at://did:plc:xxxxxxxxxxxxxxxxxxxxxxxx", "at://did:plc:xxxxxxxxxxxxxxxxxxxxxxxx/app.bsky.feed.post", "https://example.com/x", "spam", ""] {
        assert!(!subject_ok(bad), "{bad}");
    }
}

#[test]
fn stream_urls_need_https() {
    assert_eq!(stream_url(Some("https://mod.example"), 7), Ok("wss://mod.example/xrpc/com.atproto.label.subscribeLabels?cursor=7".to_string()));
    assert_eq!(stream_url(Some("https://mod.example:8443/"), 0), Ok("wss://mod.example:8443/xrpc/com.atproto.label.subscribeLabels?cursor=0".to_string()));
    assert_eq!(stream_url(Some("http://mod.example"), 0), Err("not_https"));
    assert_eq!(stream_url(None, 0), Err("no_endpoint"));
    assert_eq!(stream_url(Some("mod.example"), 0), Err("endpoint"));
}

/// Backoff from the first pause, doubling to the cap, within 20% either way.
#[tokio::test]
async fn backoff_doubles_to_its_cap() {
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://nobody@127.0.0.1:9/nothing").expect("lazy pool");
    let s = Subscriber::new(pool, SRC, Docs::new(&K256Keypair::generate()), Arc::new(Stream::default()), Arc::new(HideOnly), Statuses::default());
    for (failures, secs) in [(1u32, 1.0f64), (2, 2.0), (3, 4.0), (6, 32.0), (7, 60.0), (40, 60.0)] {
        for _ in 0..20 {
            let d = s.backoff(failures).as_secs_f64();
            assert!(d >= secs * 0.8 - 1e-9 && d <= secs * 1.2 + 1e-9, "{failures}: {d}");
        }
    }
}

/// A first connection reads from 0; each batch's labels and the cursor past
/// them commit together, so a reconnect, a `ConsumerTooSlow` and a restart
/// each ask from the last committed frame. Refused connects are retried.
#[tokio::test]
async fn replays_from_zero_and_resumes_from_the_committed_cursor() {
    let Some(db) = db("labels_cursor").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.refuse.store(2, Ordering::SeqCst);
    stream.then(vec![
        Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(2, vec![label(&kp, &post_of(Y), "!hide", false, OLD)])),
        Step::Close,
    ]);
    stream.then(vec![Step::Frame(labels_frame(3, vec![label(&kp, Y, "!takedown", false, OLD)])), Step::Frame(error_frame("ConsumerTooSlow"))]);
    stream.then(vec![Step::Frame(info_frame("OutdatedCursor"))]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the third connection", || async { stream.urls().len() >= 5 }).await;
    let urls = stream.urls();
    let cursors: Vec<&str> = urls.iter().map(|u| u.rsplit_once("cursor=").expect("cursor").1).collect();
    assert_eq!(cursors, ["0", "0", "0", "2", "3"], "{urls:?}");
    assert!(urls[0].starts_with("wss://labeler.example/xrpc/com.atproto.label.subscribeLabels?"), "{urls:?}");
    assert_eq!(row(p, X, "!takedown").await, Some((false, true, 0, 1)));
    assert_eq!(row(p, Y, "!takedown").await, Some((false, true, 0, 3)));
    assert_eq!(stored(p).await.cursor, 3);
    assert_eq!(enforced(p, &post_of(Y)).await, ["!hide"]);
    drop(run);

    // A restart resumes from the stored cursor.
    let again = Arc::new(Stream::default());
    again.then(vec![Step::Frame(labels_frame(4, vec![label(&kp, Z, "!takedown", false, OLD)]))]);
    let _run = start(p, &docs, Arc::clone(&again), fast());
    until("the label after the restart", || async { row(p, Z, "!takedown").await.is_some() }).await;
    assert!(again.urls()[0].ends_with("cursor=3"), "{:?}", again.urls());
    db.drop_db().await;
}

/// A `FutureCursor` starts a new generation from 0: the old rows enforce
/// until the tip, then those not issued again are dropped and their
/// takedown subjects handed on. The tip is the idle rule here.
#[tokio::test]
async fn a_restarted_sequence_replays_a_new_generation() {
    let Some(db) = db("labels_generation").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Frame(labels_frame(10, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(11, vec![label(&kp, Y, "!takedown", false, OLD), label(&kp, &post_of(Y), "!hide", false, OLD)])),
        Step::Frame(error_frame("FutureCursor")),
    ]);
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the replay's first row", || async { row(p, X, "!takedown").await.is_some_and(|r| r.2 == 1) }).await;
    let s = stored(p).await;
    assert_eq!((s.generation, s.replaying, s.replay_high_seq, s.cursor), (1, true, 11, 1), "{s:?}");
    assert!(stream.urls()[1].ends_with("cursor=0"));
    assert_eq!(enforced(p, Y).await, ["!takedown"], "the old rows enforce until the tip");
    assert_eq!(enforced(p, X).await, ["!takedown"], "in force throughout");
    until("the tip", || async { !stored(p).await.replaying }).await;
    assert_eq!(row(p, Y, "!takedown").await, None, "not issued again: dropped");
    assert_eq!(row(p, &post_of(Y), "!hide").await, None);
    assert_eq!(enforced(p, X).await, ["!takedown"]);
    let calls = run.seen.calls();
    assert_eq!(calls.len(), 1, "one hand-on, at the tip: {calls:?}");
    let mut subjects = calls[0].1.clone();
    subjects.sort();
    assert_eq!(subjects, [X.to_string(), Y.to_string()], "collected, and the dropped takedown");
    assert!(!run.statuses.get(SRC).expect("status").replaying);
    db.drop_db().await;
}

/// In a replay, a frame at the old highest `seq` is the tip (with no idle
/// rule in reach); below it, a recent label is.
#[tokio::test]
async fn a_replay_tip_by_its_high_seq_or_by_a_recent_label() {
    let Some(db) = db("labels_replay_tips").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let slow = Timing { idle: Duration::from_secs(60), ..fast() };
    for (case, replay) in [
        ("high seq", vec![labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)]), labels_frame(11, vec![label(&kp, Z, "!hide", false, OLD)])]),
        ("recent", vec![labels_frame(1, vec![label(&kp, X, "!takedown", false, &now_ts())])]),
    ] {
        exec_reset(p).await;
        let stream = Arc::new(Stream::default());
        stream.then(vec![
            Step::Frame(labels_frame(10, vec![label(&kp, X, "!takedown", false, OLD)])),
            Step::Frame(labels_frame(11, vec![label(&kp, Y, "!takedown", false, OLD)])),
            Step::Frame(error_frame("FutureCursor")),
        ]);
        stream.then(replay.into_iter().map(Step::Frame).collect());
        let run = start(p, &docs, Arc::clone(&stream), slow);
        until(case, || async { stored(p).await.generation == 1 && !stored(p).await.replaying }).await;
        assert_eq!(row(p, Y, "!takedown").await, None, "{case}");
        assert_eq!(run.seen.calls().len(), 1, "{case}");
        drop(run);
    }
    db.drop_db().await;
}

async fn exec_reset(p: &PgPool) {
    sqlx::query("DELETE FROM external_labels").execute(p).await.expect("reset");
    sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(state_key(SRC)).execute(p).await.expect("reset");
}

/// A label from another `src` and labels on subjects that name nothing are
/// dropped and counted; a frame over the size limit is skipped past and
/// counted, and the next applies; a frame that does not decode leaves the
/// source stuck at its cursor, failing Health, until one decodes.
#[tokio::test]
async fn frames_skipped_dropped_or_stuck() {
    let Some(db) = db("labels_frames").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    let big = "x".repeat(5000);
    stream.then(vec![
        Step::Frame(labels_frame(1, vec![signed(&kp, fields(OTHER, Y, "!takedown", false, OLD)), label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(2, vec![label(&kp, &format!("at://{Y}/app.bsky.feed.post/{big}"), "!hide", false, OLD)])),
        Step::Frame(labels_frame(
            3,
            vec![
                label(&kp, "at://alice.example/app.bsky.feed.post/3kaaaaaaaaaa2", "!takedown", false, OLD),
                label(&kp, &format!("at://{Z}"), "!takedown", false, OLD),
                label(&kp, "not a subject", "!takedown", false, OLD),
                label(&kp, Y, "!hide", false, OLD),
            ],
        )),
        Step::Frame(vec![0xff, 0x00, 0x13]),
    ]);
    stream.then(vec![Step::Frame(vec![0xff, 0x00, 0x13])]);
    stream.then(vec![Step::Frame(labels_frame(4, vec![label(&kp, Z, "!takedown", false, OLD)]))]);
    let slow_retry = Timing { backoff_first: Duration::from_millis(400), backoff_max: Duration::from_secs(1), ..fast() };
    let run = start(p, &docs, Arc::clone(&stream), slow_retry);
    until("stuck", || async { matches!(run.statuses.get(SRC).map(|s| s.connection), Some(Connection::Stuck { .. })) }).await;
    let sources = run.statuses.all();
    let s = sources[0].clone();
    assert_eq!(s.connection, Connection::Stuck { cursor: 3 });
    assert_eq!(s.dropped, 5, "one forged src, one oversize, three subjects");
    let check = crate::admin::health::moderation_check(
        Some(&crate::admin::health::ModerationInputs { sources, unverified_day: Some(Vec::new()), overdue: Some(0), overdue_kryphocron: Some(0), failing: Some(0), failing_kryphocron: Some(0) }),
        Role::Public,
        Utc::now(),
    );
    assert_eq!(check.level, crate::admin::health::Level::Red);
    assert!(check.text.contains("stuck at cursor 3"), "{}", check.text);
    assert_eq!(rows(p).await, 2, "X's takedown and Y's hide only");
    assert_eq!(row(p, Y, "!hide").await.map(|r| r.3), Some(3));
    // Reconnecting, it asks from the same cursor and skips nothing.
    until("unstuck", || async { row(p, Z, "!takedown").await.is_some() }).await;
    let urls = stream.urls();
    assert!(urls[1].ends_with("cursor=3") && urls[2].ends_with("cursor=3"), "{urls:?}");
    until("the status", || async { !matches!(run.statuses.get(SRC).map(|s| s.connection), Some(Connection::Stuck { .. })) }).await;
    db.drop_db().await;
}

/// Two labels on one key in one frame apply in order: a takedown then its
/// negation leaves the negation. An older generation's higher `seq` does
/// not overwrite a newer generation's row.
#[tokio::test]
async fn one_frame_nets_out_and_generations_order_rows() {
    let Some(db) = db("labels_order").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD), label(&kp, X, "!takedown", true, OLD)]))]);
    let _run = start(p, &docs, Arc::clone(&stream), fast());
    until("the frame", || async { row(p, X, "!takedown").await.is_some() }).await;
    assert_eq!(row(p, X, "!takedown").await, Some((true, true, 0, 1)));
    assert!(enforced(p, X).await.is_empty());

    let newer = StreamLabel::parse(&label(&kp, Y, "!takedown", false, OLD)).expect("label");
    let older = StreamLabel::parse(&label(&kp, Y, "!takedown", true, OLD)).expect("label");
    let mut conn = p.acquire().await.expect("conn");
    upsert(&mut conn, &newer, true, 2, 1).await.expect("upsert");
    upsert(&mut conn, &older, true, 50, 0).await.expect("upsert");
    assert_eq!(row(p, Y, "!takedown").await, Some((false, true, 1, 2)), "the newer generation stands");
    upsert(&mut conn, &older, true, 3, 1).await.expect("upsert");
    assert_eq!(row(p, Y, "!takedown").await, Some((true, true, 1, 3)), "a later seq of its generation replaces it");
    drop(conn);
    db.drop_db().await;
}

/// Catching up from 0, a takedown and its negation in different batches
/// are handed on once, together, at the tip, when the label is already
/// negated: nothing would be removed or fetched. A takedown standing at the
/// tip is handed on once, at the tip.
#[tokio::test]
async fn catching_up_hands_on_takedowns_once_at_the_tip() {
    let Some(db) = db("labels_catch_up").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    let mut steps = vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD), label(&kp, Y, "!takedown", false, OLD)]))];
    for seq in 2..=8 {
        steps.push(Step::Frame(labels_frame(seq, vec![label(&kp, &format!("at://{Z}/app.bsky.feed.post/3kaaaaaaaa{seq}2"), "!hide", false, OLD)])));
    }
    steps.push(Step::Frame(labels_frame(9, vec![label(&kp, X, "!takedown", true, OLD)])));
    stream.then(steps);
    let began = Instant::now();
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the last batch", || async { stored(p).await.cursor == 9 }).await;
    assert!(run.seen.calls().is_empty(), "nothing handed on while catching up");
    until("the tip", || async { !run.seen.calls().is_empty() }).await;
    let calls = run.seen.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].1, [X.to_string(), Y.to_string()]);
    assert!(calls[0].0 - began >= fast().idle, "by the idle rule");
    assert_eq!(row(p, X, "!takedown").await.map(|r| r.0), Some(true), "negated by then");
    assert_eq!(enforced(p, Y).await, ["!takedown"], "standing at the tip");
    db.drop_db().await;
}

/// The tip by a recent label alone, with no idle rule in reach, and past
/// the tip a batch's takedowns are handed on when it commits.
#[tokio::test]
async fn the_tip_by_a_recent_label_then_per_batch() {
    let Some(db) = db("labels_recent_tip").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(2, vec![label(&kp, Y, "!hide", false, &now_ts())])),
        Step::Wait(Duration::from_millis(300)),
        Step::Frame(labels_frame(3, vec![label(&kp, Z, "!takedown", false, OLD)])),
    ]);
    let run = start(p, &docs, Arc::clone(&stream), Timing { idle: Duration::from_secs(60), ..fast() });
    until("two hand-ons", || async { run.seen.calls().len() >= 2 }).await;
    let calls = run.seen.calls();
    assert_eq!(calls.iter().map(|c| c.1.clone()).collect::<Vec<_>>(), [vec![X.to_string()], vec![Z.to_string()]]);
    assert_eq!(run.statuses.get(SRC).map(|s| s.connection), Some(Connection::Connected));
    db.drop_db().await;
}

/// The collected subjects outlive a reconnect: a `ConsumerTooSlow` between
/// a takedown's batch and the tip hands it on once, at the tip after the
/// reconnect.
#[tokio::test]
async fn collected_subjects_outlive_a_reconnect() {
    let Some(db) = db("labels_reconnect").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)])), Step::Frame(error_frame("ConsumerTooSlow"))]);
    stream.then(vec![Step::Frame(labels_frame(2, vec![label(&kp, Y, "!hide", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the tip", || async { !run.seen.calls().is_empty() }).await;
    assert_eq!(stream.urls().len(), 2);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let calls = run.seen.calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].1, [X.to_string()]);
    db.drop_db().await;
}

/// A first read slow to send its first frame has no idle tip before it
/// (under `first_idle`); the idle rule counts from the later of the task's
/// last frame and the connection's open, so a stream that drops after its
/// last frame, reconnects at once and then sends nothing reaches its tip
/// about the idle time after that frame.
#[tokio::test]
async fn the_idle_rule_counts_from_the_tasks_last_frame() {
    let Some(db) = db("labels_idle").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let idle = fast().idle;
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Wait(idle + idle / 2),
        Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(2, vec![label(&kp, Y, "!takedown", false, OLD)])),
        Step::Close,
    ]);
    let began = Instant::now();
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the first frame", || async { stored(p).await.cursor >= 1 }).await;
    let first = Instant::now();
    assert!(first - began >= idle, "the first frame came after the wait");
    assert!(run.seen.calls().is_empty(), "no tip before the first frame");
    until("the tip", || async { !run.seen.calls().is_empty() }).await;
    let calls = run.seen.calls();
    assert!(stream.urls().len() >= 2, "it reconnected");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1, [X.to_string(), Y.to_string()], "one hand-on of both batches");
    let after = calls[0].0 - first;
    assert!(after >= idle - Duration::from_millis(50) && after < idle + Duration::from_millis(400), "about the idle time after the last frame: {after:?}");
    db.drop_db().await;
}

/// A restart during a generation replay resumes it as a replay, and its
/// tip still drops the rows the source did not issue again. With no stored
/// state, the generation is the source's highest, so a later label on a
/// key the replay wrote applies.
#[tokio::test]
async fn a_replay_survives_a_restart() {
    let Some(db) = db("labels_replay_restart").await else { return };
    let p = &db.pool;
    let kp = K256Keypair::generate();
    let docs = Docs::new(&kp);
    let stream = Arc::new(Stream::default());
    stream.then(vec![
        Step::Frame(labels_frame(10, vec![label(&kp, X, "!takedown", false, OLD)])),
        Step::Frame(labels_frame(11, vec![label(&kp, Y, "!takedown", false, OLD)])),
        Step::Frame(error_frame("FutureCursor")),
    ]);
    stream.then(vec![Step::Frame(labels_frame(1, vec![label(&kp, X, "!takedown", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&stream), Timing { idle: Duration::from_secs(60), ..fast() });
    until("the replay's row", || async { row(p, X, "!takedown").await.is_some_and(|r| r.2 == 1) }).await;
    drop(run);
    let s = stored(p).await;
    assert_eq!((s.generation, s.replaying, s.cursor), (1, true, 1));

    let again = Arc::new(Stream::default());
    again.then(vec![Step::Frame(labels_frame(2, vec![label(&kp, Z, "!hide", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&again), fast());
    until("the resumed replay's tip", || async { !stored(p).await.replaying }).await;
    assert!(again.urls()[0].ends_with("cursor=1"));
    assert_eq!(row(p, Y, "!takedown").await, None, "dropped at the tip");
    assert_eq!(run.seen.calls().iter().flat_map(|c| c.1.clone()).collect::<Vec<_>>(), [Y.to_string()]);
    drop(run);

    // No stored state: the generation of the newest rows.
    sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(state_key(SRC)).execute(p).await.expect("forget");
    assert_eq!(stored(p).await, Stored { generation: 1, ..Stored::default() });
    let fresh = Arc::new(Stream::default());
    fresh.then(vec![Step::Frame(labels_frame(5, vec![label(&kp, X, "!takedown", true, OLD)]))]);
    let _run = start(p, &docs, Arc::clone(&fresh), fast());
    until("the negation", || async { row(p, X, "!takedown").await.is_some_and(|r| r.0) }).await;
    db.drop_db().await;
}

/// Signatures: a valid label applies; one that does not verify is stored
/// unverified and applies nowhere; a rotated key is read again once per
/// batch; in a replay a verified row keeps its content and survives the
/// tip; an unverified negation leaves a verified takedown standing, and a
/// verified one lifts it.
#[tokio::test]
async fn labels_must_verify() {
    let Some(db) = db("labels_signatures").await else { return };
    let p = &db.pool;
    let old = K256Keypair::generate();
    let new = K256Keypair::generate();
    let docs = Docs::new(&old);
    *docs.rotated.lock().expect("lock") = Some(key_of(&new));
    let stream = Arc::new(Stream::default());
    let pause = || Step::Wait(Duration::from_millis(100));
    stream.then(vec![
        Step::Frame(labels_frame(1, vec![label(&old, X, "!takedown", false, OLD)])),
        pause(),
        // Signed with the new key: one read of the document for the batch.
        Step::Frame(labels_frame(2, vec![label(&new, Z, "!takedown", false, OLD), label(&new, &post_of(Z), "!hide", false, OLD)])),
        pause(),
        Step::Frame(labels_frame(3, vec![forged(&new, Y, "!takedown", false, OLD)])),
        pause(),
        Step::Frame(labels_frame(4, vec![forged(&new, X, "!takedown", true, OLD)])),
    ]);
    let run = start(p, &docs, Arc::clone(&stream), fast());
    until("the first batch", || async { stored(p).await.cursor >= 1 }).await;
    assert_eq!(docs.fresh.load(Ordering::SeqCst), 0, "a valid label needs no fresh read");
    until("the last batch", || async { stored(p).await.cursor == 4 }).await;
    assert_eq!(docs.fresh.load(Ordering::SeqCst), 3, "once per batch with a label that failed");
    assert_eq!(enforced(p, Z).await, ["!takedown"], "the rotated key verifies");
    assert_eq!(enforced(p, &post_of(Z)).await, ["!hide"]);
    assert_eq!(row(p, Y, "!takedown").await, Some((false, false, 0, 3)), "stored unverified");
    assert!(enforced(p, Y).await.is_empty(), "never applied");
    // X's verified takedown stands under the unverified negation: hidden,
    // and the account refused.
    assert_eq!(row(p, X, "!takedown").await, Some((false, true, 0, 4)));
    assert_eq!(enforced(p, X).await, ["!takedown"]);
    let gate = crate::moderation::gate(p, X, crate::moderation::RefractView::empty()).await.expect("gate");
    assert_eq!(gate, crate::moderation::Gate::Hidden(crate::moderation::HiddenReason::Takedown));
    let refused: bool = sqlx::query_scalar(crate::xrpc::auth::CALLER_TAKEN_DOWN_SQL).bind(X).fetch_one(p).await.expect("probe");
    assert!(refused);
    let status = run.statuses.get(SRC).expect("status");
    assert_eq!(status.rejected, 2);
    let check = crate::admin::health::moderation_check(
        Some(&crate::admin::health::ModerationInputs { sources: vec![status], unverified_day: None, overdue: None, overdue_kryphocron: None, failing: None, failing_kryphocron: None }),
        Role::Public,
        Utc::now(),
    );
    assert!(check.level == crate::admin::health::Level::Red && check.text.contains("did not verify"), "{check:?}");
    drop(run);

    // A verified negation lifts it.
    let more = Arc::new(Stream::default());
    more.then(vec![Step::Frame(labels_frame(5, vec![label(&new, X, "!takedown", true, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&more), fast());
    until("the verified negation", || async { enforced(p, X).await.is_empty() }).await;
    drop(run);

    // A replay: a previously verified row met by an unverified copy keeps
    // its content, takes the new generation and survives the tip.
    let replay = Arc::new(Stream::default());
    replay.then(vec![Step::Frame(error_frame("FutureCursor"))]);
    replay.then(vec![Step::Frame(labels_frame(1, vec![forged(&new, Z, "!takedown", false, OLD)]))]);
    let run = start(p, &docs, Arc::clone(&replay), fast());
    until("the replay's tip", || async { let s = stored(p).await; s.generation == 1 && !s.replaying }).await;
    assert_eq!(row(p, Z, "!takedown").await, Some((false, true, 1, 1)), "kept verified, generation raised");
    assert_eq!(enforced(p, Z).await, ["!takedown"]);
    assert_eq!(row(p, &post_of(Z), "!hide").await, None, "not issued again: dropped");
    drop(run);
    db.drop_db().await;
}
