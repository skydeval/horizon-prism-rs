//! The Bluesky check against a fake AppView and a fake account server:
//! the probes' requests exactly, signed out; the ordinary causes; every
//! verdict; the control reply; the time limit; the log line.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::*;
use crate::net::NetClient;

pub const ACCOUNT: &str = "did:plc:exampleaccountaaaaaaaaaa";
pub const OTHER: &str = "did:plc:exampleotheraaaaaaaaaaaa";
pub const THIRD: &str = "did:plc:examplethirdaaaaaaaaaaaa";
pub const HANDLE: &str = "account.example.com";

/// A TID for `t`.
pub fn tid(t: DateTime<Utc>) -> String {
    const ALPHABET: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";
    let v = (u64::try_from(t.timestamp_micros()).expect("time") << 10) | 7;
    (0..13).rev().map(|i| ALPHABET[((v >> (i * 5)) & 31) as usize] as char).collect()
}

pub fn ago(minutes: i64) -> DateTime<Utc> {
    Utc::now() - chrono::Duration::minutes(minutes)
}

/// What the fakes answer, and every call they saw.
#[derive(Default)]
pub struct World {
    pub repo: Option<(u16, Value)>,
    pub records: Vec<Value>,
    pub profile: Option<(u16, Value)>,
    pub search: Vec<String>,
    pub typeahead: Vec<String>,
    pub views: HashMap<String, Value>,
    pub threads: HashMap<String, Value>,
    pub delay: Option<Duration>,
    /// (method, query, headers that must never be sent).
    pub calls: Vec<(String, String, Vec<String>)>,
}

pub type Shared = Arc<Mutex<World>>;

const NEVER: [&str; 4] = ["authorization", "cookie", "atproto-proxy", "atproto-accept-labelers"];

async fn xrpc(State(w): State<Shared>, Path(method): Path<String>, headers: HeaderMap, RawQuery(q): RawQuery) -> axum::response::Response {
    let q = q.unwrap_or_default();
    let delay = {
        let mut w = w.lock().expect("world");
        let sent: Vec<String> = NEVER.iter().filter(|h| headers.contains_key(**h)).map(|h| (*h).to_string()).collect();
        w.calls.push((method.clone(), q.clone(), sent));
        w.delay
    };
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }
    let w = w.lock().expect("world");
    let pairs: Vec<(String, String)> = url::form_urlencoded::parse(q.as_bytes()).map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let arg = |k: &str| pairs.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()).unwrap_or_default();
    let (status, body) = match method.as_str() {
        "com.atproto.sync.getRepoStatus" => w.repo.clone().unwrap_or((502, json!({}))),
        "com.atproto.repo.listRecords" => (200, json!({"records": w.records})),
        "app.bsky.actor.getProfile" => w.profile.clone().unwrap_or((502, json!({}))),
        "app.bsky.actor.searchActors" => (200, json!({"actors": w.search.iter().map(|d| json!({"did": d})).collect::<Vec<_>>()})),
        "app.bsky.actor.searchActorsTypeahead" => (200, json!({"actors": w.typeahead.iter().map(|d| json!({"did": d})).collect::<Vec<_>>()})),
        "app.bsky.feed.getPosts" => {
            let posts: Vec<Value> = pairs.iter().filter(|(k, _)| k == "uris").filter_map(|(_, u)| w.views.get(u).cloned()).collect();
            (200, json!({"posts": posts}))
        }
        "app.bsky.feed.getPostThread" => match w.threads.get(&arg("uri")) {
            Some(t) => (200, t.clone()),
            None => (400, json!({"error": "NotFound"})),
        },
        _ => (404, json!({})),
    };
    (StatusCode::from_u16(status).expect("status"), axum::Json(body)).into_response()
}

/// The fake on a local port: the AppView and the account's server.
pub async fn serve(world: &Shared) -> String {
    crate::test_support::serve_fake(Router::new().route("/xrpc/{method}", get(xrpc)).with_state(Arc::clone(world))).await
}

/// Blocks as the test sets them.
pub struct FixedBlocks(pub Result<HashSet<String>, String>);

#[async_trait]
impl Blocks for FixedBlocks {
    async fn between(&self, _actor: &str, _others: &[String]) -> Result<HashSet<String>, String> {
        self.0.clone()
    }
}

/// A check over the fake, with `blocks`.
pub fn check(base: &str, blocks: Option<Arc<dyn Blocks>>) -> BlueskyCheck {
    BlueskyCheck::new(base, NetClient::loopback_for_tests(), NetClient::loopback_for_tests(), blocks, 1000.0)
}

pub fn no_blocks() -> Option<Arc<dyn Blocks>> {
    Some(Arc::new(FixedBlocks(Ok(HashSet::new()))))
}

pub fn target(pds: &str) -> Target {
    Target { did: ACCOUNT.to_string(), handle: Some(HANDLE.to_string()), pds: Some(pds.to_string()), record: None }
}

/// The ordinary world: the account active, three replies to another's
/// posts an hour or more old, each listed in its thread beside another
/// author's reply; the profile served a month after indexing; search finds
/// it.
pub fn shown(w: &mut World) {
    w.repo = Some((200, json!({"did": ACCOUNT, "active": true})));
    w.profile = Some((200, json!({"did": ACCOUNT, "handle": HANDLE, "labels": [], "indexedAt": (Utc::now() - chrono::Duration::days(30)).to_rfc3339()})));
    w.search = vec![ACCOUNT.to_string()];
    w.typeahead = vec![ACCOUNT.to_string()];
    w.records.clear();
    for i in 0..3 {
        let parent = format!("at://{OTHER}/app.bsky.feed.post/parent{i}");
        let uri = format!("at://{ACCOUNT}/app.bsky.feed.post/{}", tid(ago(60 * (i + 1))));
        w.records.push(json!({"uri": uri, "value": {"text": "hi", "reply": {"parent": {"uri": parent}, "root": {"uri": parent}}}}));
        w.views.insert(uri.clone(), json!({"uri": uri, "labels": [], "record": {"reply": {"parent": {"uri": parent}, "root": {"uri": parent}}}}));
        w.views.insert(parent.clone(), json!({"uri": parent, "labels": [], "replyCount": 2}));
        w.threads.insert(parent.clone(), thread(&parent, &[(&uri, ACCOUNT), (&format!("at://{THIRD}/app.bsky.feed.post/r{i}"), THIRD)]));
    }
    let own = format!("at://{ACCOUNT}/app.bsky.feed.post/{}", tid(ago(600)));
    w.records.push(json!({"uri": own, "value": {"text": "a post"}}));
    w.views.insert(own.clone(), json!({"uri": own, "labels": []}));
}

pub fn thread(parent: &str, replies: &[(&str, &str)]) -> Value {
    json!({"thread": {
        "$type": "app.bsky.feed.defs#threadViewPost",
        "post": {"uri": parent, "replyCount": replies.len()},
        "replies": replies.iter().map(|(u, a)| json!({"$type": "app.bsky.feed.defs#threadViewPost", "post": {"uri": u, "author": {"did": a}}})).collect::<Vec<_>>()
    }})
}

/// The account's replies in the world, newest first.
fn replies(w: &World) -> Vec<String> {
    w.records.iter().filter(|r| r.pointer("/value/reply").is_some()).filter_map(|r| r.get("uri").and_then(Value::as_str).map(str::to_string)).collect()
}

/// Drop the account's reply `uri` from its parent's thread.
fn hide(w: &mut World, uri: &str) {
    for t in w.threads.values_mut() {
        if let Some(rs) = t.pointer_mut("/thread/replies").and_then(Value::as_array_mut) {
            rs.retain(|r| r.pointer("/post/uri").and_then(Value::as_str) != Some(uri));
        }
    }
}

async fn run(world: &Shared, blocks: Option<Arc<dyn Blocks>>) -> Outcome {
    let base = serve(world).await;
    check(&base, blocks).run(&target(&base)).await
}

#[tokio::test]
async fn each_probe_asks_exactly_its_question_signed_out() {
    let world: Shared = Arc::default();
    shown(&mut world.lock().expect("world"));
    let outcome = run(&world, no_blocks()).await;
    assert_eq!(outcome.verdict, Verdict::Shown, "{outcome:?}");
    assert_eq!((outcome.counted, outcome.missing), (3, 0));
    let w = world.lock().expect("world");
    for (method, _, sent) in &w.calls {
        assert!(sent.is_empty(), "{method} sent {sent:?}");
    }
    let query = |m: &str| -> Vec<Vec<(String, String)>> {
        w.calls.iter().filter(|(n, _, _)| n == m).map(|(_, q, _)| url::form_urlencoded::parse(q.as_bytes()).map(|(k, v)| (k.to_string(), v.to_string())).collect()).collect()
    };
    let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
    assert_eq!(query("com.atproto.sync.getRepoStatus"), [vec![pair("did", ACCOUNT)]]);
    assert_eq!(query("com.atproto.repo.listRecords"), [vec![pair("repo", ACCOUNT), pair("collection", "app.bsky.feed.post"), pair("limit", "50")]]);
    assert_eq!(query("app.bsky.actor.getProfile"), [vec![pair("actor", ACCOUNT)]]);
    assert_eq!(query("app.bsky.actor.searchActors"), [vec![pair("q", HANDLE), pair("limit", "25")]]);
    assert_eq!(query("app.bsky.actor.searchActorsTypeahead"), [vec![pair("q", HANDLE), pair("limit", "10")]]);
    let posts = query("app.bsky.feed.getPosts");
    assert_eq!(posts.len(), 1);
    let asked: HashSet<String> = posts[0].iter().map(|(_, v)| v.clone()).collect();
    for r in replies(&w) {
        assert!(asked.contains(&r), "{r}");
    }
    assert_eq!(asked.len(), 7, "three replies, their three roots, one other post: {asked:?}");
    let threads = query("app.bsky.feed.getPostThread");
    assert_eq!(threads.len(), 3);
    for t in &threads {
        assert_eq!((t[1].clone(), t[2].clone()), (pair("depth", "1"), pair("parentHeight", "0")));
    }
    let bluesky = w.calls.iter().filter(|(m, _, _)| m.starts_with("app.bsky.")).count();
    assert!(bluesky <= 9, "{bluesky}");
}

#[tokio::test]
async fn replies_outside_the_window_are_not_read() {
    let world: Shared = Arc::default();
    {
        let mut w = world.lock().expect("world");
        shown(&mut w);
        for (i, minutes) in [10i64, 60 * 24 * 40].into_iter().enumerate() {
            let parent = format!("at://{OTHER}/app.bsky.feed.post/far{i}");
            let uri = format!("at://{ACCOUNT}/app.bsky.feed.post/{}", tid(ago(minutes)));
            w.records.insert(0, json!({"uri": uri, "value": {"reply": {"parent": {"uri": parent}, "root": {"uri": parent}}}}));
        }
    }
    let outcome = run(&world, no_blocks()).await;
    assert_eq!(outcome.counted, 3, "{outcome:?}");
    let w = world.lock().expect("world");
    assert!(!w.calls.iter().any(|(_, q, _)| q.contains("far")), "too new and too old replies are not checked");
}

#[tokio::test]
async fn the_check_stops_at_its_limit() {
    let world: Shared = Arc::default();
    {
        let mut w = world.lock().expect("world");
        shown(&mut w);
        w.delay = Some(Duration::from_secs(3));
    }
    let base = serve(&world).await;
    let started = std::time::Instant::now();
    let outcome = check(&base, no_blocks()).with_limit(Duration::from_millis(300)).run(&target(&base)).await;
    assert!(started.elapsed() < Duration::from_millis(1500), "{:?}", started.elapsed());
    assert_eq!(outcome.verdict, Verdict::Unknown);
    assert!(outcome.headline.contains("the check's time ran out"), "{outcome:?}");
    assert!(outcome.failed.contains(&"getProfile"), "{outcome:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn the_log_line_names_no_account() {
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("lock").extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
        type Writer = Self;
        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt().json().with_writer(capture.clone()).with_max_level(tracing::Level::INFO).finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let world: Shared = Arc::default();
    shown(&mut world.lock().expect("world"));
    // Tests running beside this one meet the same line with no subscriber,
    // and the interest they leave behind can hide it here: run until it is
    // seen, a few times at most.
    let mut log = String::new();
    for _ in 0..5 {
        tracing::callsite::rebuild_interest_cache();
        let outcome = run(&world, no_blocks()).await;
        assert_eq!(outcome.verdict, Verdict::Shown);
        log = String::from_utf8(capture.0.lock().expect("lock").clone()).expect("utf8");
        if log.contains("lookup_bluesky_check") {
            break;
        }
    }
    let line = log.lines().find(|l| l.contains("\"event\":\"lookup_bluesky_check\"")).unwrap_or_else(|| panic!("the check's line: {log}"));
    for part in ["\"verdict\":\"shown\"", "\"counted\":3", "\"missing\":0"] {
        assert!(line.contains(part), "{part}: {line}");
    }
    for secret in [ACCOUNT, HANDLE, OTHER, "at://"] {
        assert!(!line.contains(secret), "{secret} in {line}");
    }
}

/// The world's facts as the check reads them, without the network.
async fn facts_of(world: &Shared, blocks: Option<Arc<dyn Blocks>>) -> (Target, Facts) {
    let base = serve(world).await;
    let t = target(&base);
    let facts = check(&base, blocks).probe(&t, Deadline::now() + Duration::from_secs(10)).await;
    (t, facts)
}

async fn verdict_of(edit: impl FnOnce(&mut World), blocks: Option<Arc<dyn Blocks>>) -> Outcome {
    let world: Shared = Arc::default();
    {
        let mut w = world.lock().expect("world");
        shown(&mut w);
        edit(&mut w);
    }
    let (t, facts) = facts_of(&world, blocks).await;
    assess(&t, &facts, Utc::now())
}

#[tokio::test]
async fn account_causes_come_first() {
    let off = verdict_of(|w| w.repo = Some((200, json!({"did": ACCOUNT, "active": false, "status": "deactivated"}))), no_blocks()).await;
    assert_eq!(off.verdict, Verdict::Explained);
    assert!(off.headline.contains("switched off or gone at its server"), "{off:?}");
    let deactivated = verdict_of(|w| w.profile = Some((400, json!({"error": "AccountDeactivated"}))), no_blocks()).await;
    assert_eq!(deactivated.verdict, Verdict::Explained);
    let taken = verdict_of(|w| w.profile = Some((400, json!({"error": "AccountTakedown", "message": "Account has been taken down"}))), no_blocks()).await;
    assert_eq!((taken.verdict, taken.headline.as_str()), (Verdict::Withheld, "Bluesky's AppView withholds it openly: it answers AccountTakedown."));
    let labelled = verdict_of(|w| w.profile = Some((200, json!({"did": ACCOUNT, "labels": [{"val": "!takedown"}]}))), no_blocks()).await;
    assert_eq!((labelled.verdict, labelled.headline.as_str()), (Verdict::Withheld, "Bluesky's AppView withholds it openly: it applies the label !takedown."));
    let private = verdict_of(|w| w.profile = Some((200, json!({"did": ACCOUNT, "labels": [{"val": "!no-unauthenticated"}]}))), no_blocks()).await;
    assert_eq!(private.verdict, Verdict::Explained);
    assert!(private.headline.contains("signed-out people"), "{private:?}");
    // Too new for search: search is not counted.
    let new = verdict_of(
        |w| {
            w.profile = Some((200, json!({"did": ACCOUNT, "labels": [], "indexedAt": Utc::now().to_rfc3339()})));
            w.search.clear();
            w.typeahead.clear();
        },
        no_blocks(),
    )
    .await;
    assert_eq!(new.verdict, Verdict::Shown, "{new:?}");
    assert!(new.evidence.iter().any(|e| e.contains("too new for Bluesky's search")), "{new:?}");
    // No handle checked both ways: search is not asked.
    let world: Shared = Arc::default();
    shown(&mut world.lock().expect("world"));
    let base = serve(&world).await;
    let mut t = target(&base);
    t.handle = None;
    let outcome = check(&base, no_blocks()).run(&t).await;
    assert!(outcome.evidence.iter().any(|e| e.contains("no handle checked both ways")), "{outcome:?}");
    assert!(!world.lock().expect("world").calls.iter().any(|(m, _, _)| m.starts_with("app.bsky.actor.search")));
}

#[tokio::test]
async fn each_reply_condition_leaves_a_reply_uncounted() {
    let first = |w: &World| replies(w)[0].clone();
    let not_counted = |o: &Outcome, why: &str| {
        assert_eq!(o.counted, 2, "{why}: {o:?}");
        assert!(o.evidence.iter().any(|e| e.starts_with("Not counted: 1 reply") && e.contains(why)), "{why}: {o:?}");
    };
    let o = verdict_of(|w| { let r = first(w); w.views.remove(&r); }, no_blocks()).await;
    not_counted(&o, "Bluesky does not return it");
    let o = verdict_of(|w| { let r = first(w); w.views.get_mut(&r).expect("view")["labels"] = json!([{"val": "!hide"}]); }, no_blocks()).await;
    not_counted(&o, "Bluesky labels it");
    let o = verdict_of(|w| { w.threads.remove(&format!("at://{OTHER}/app.bsky.feed.post/parent0")); }, no_blocks()).await;
    not_counted(&o, "its parent is not shown");
    let o = verdict_of(|w| w.views.get_mut(&format!("at://{OTHER}/app.bsky.feed.post/parent0")).expect("root")["threadgate"] = json!({"record": {"allow": []}}), no_blocks()).await;
    not_counted(&o, "its thread limits who may reply");
    let o = verdict_of(
        |w| {
            let r = first(w);
            w.views.get_mut(&format!("at://{OTHER}/app.bsky.feed.post/parent0")).expect("root")["threadgate"] = json!({"record": {"hiddenReplies": [r]}});
        },
        no_blocks(),
    )
    .await;
    not_counted(&o, "the thread's author hid it");
    let o = verdict_of(|w| { w.views.remove(&format!("at://{OTHER}/app.bsky.feed.post/parent0")); }, no_blocks()).await;
    not_counted(&o, "its thread's first post could not be read");
    let o = verdict_of(|w| w.threads.get_mut(&format!("at://{OTHER}/app.bsky.feed.post/parent0")).expect("thread")["thread"]["post"]["replyCount"] = json!(101), no_blocks()).await;
    not_counted(&o, "its thread has over 100 replies");
    // Blocks: one standing, none known, or no Farsight at all.
    let blocked: Option<Arc<dyn Blocks>> = Some(Arc::new(FixedBlocks(Ok([OTHER.to_string()].into()))));
    let o = verdict_of(|_| {}, blocked).await;
    assert_eq!(o.counted, 0, "{o:?}");
    assert!(o.evidence.iter().any(|e| e.contains("a block stands between them: 3")), "{o:?}");
    let o = verdict_of(|_| {}, Some(Arc::new(FixedBlocks(Err("down".into()))))).await;
    assert!(o.evidence.iter().any(|e| e.contains("blocks could not be checked: 3")) && o.failed.contains(&"checkBlocks"), "{o:?}");
    let o = verdict_of(|_| {}, None).await;
    assert!(o.evidence.iter().any(|e| e.contains("blocks could not be checked: 3")) && o.evidence.iter().any(|e| e.contains("Farsight is not set up here")), "{o:?}");
    // Without Farsight, a reply in the account's own thread still counts.
    let o = verdict_of(
        |w| {
            let parent = format!("at://{ACCOUNT}/app.bsky.feed.post/{}", tid(ago(2000)));
            let uri = format!("at://{ACCOUNT}/app.bsky.feed.post/{}", tid(ago(45)));
            w.records.insert(0, json!({"uri": uri, "value": {"reply": {"parent": {"uri": parent}, "root": {"uri": parent}}}}));
            w.views.insert(uri.clone(), json!({"uri": uri, "labels": []}));
            w.views.insert(parent.clone(), json!({"uri": parent, "labels": [], "threadgate": {"record": {"allow": []}}}));
            w.threads.insert(parent.clone(), thread(&parent, &[(&uri, ACCOUNT)]));
        },
        None,
    )
    .await;
    assert_eq!(o.counted, 1, "{o:?}");
}

#[tokio::test]
async fn every_verdict_from_its_answers() {
    let o = verdict_of(|w| w.profile = None, no_blocks()).await;
    assert_eq!(o.verdict, Verdict::Unknown);
    assert!(o.headline.starts_with("Bluesky's AppView did not answer (status 502)."), "{o:?}");
    let o = verdict_of(|w| w.profile = Some((429, json!({"error": "RateLimitExceeded"}))), no_blocks()).await;
    assert_eq!((o.verdict, o.headline.as_str()), (Verdict::Unknown, "Bluesky's AppView is limiting Prism's requests just now; try again in a few minutes."));
    // The account's server down.
    let world: Shared = Arc::default();
    shown(&mut world.lock().expect("world"));
    let base = serve(&world).await;
    let mut t = target(&base);
    t.pds = Some("http://127.0.0.1:9".to_string());
    let o = check(&base, no_blocks()).run(&t).await;
    assert_eq!(o.verdict, Verdict::Unknown);
    assert!(o.headline.starts_with("Its server did not answer ("), "{o:?}");
    // Nothing of it at Bluesky.
    let o = verdict_of(
        |w| {
            w.profile = Some((400, json!({"error": "InvalidRequest", "message": "Profile not found"})));
            w.views.retain(|u, _| !u.contains(ACCOUNT));
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::Absent, "{o:?}");
    // The profile missing though its posts are there: each "not found".
    for answer in [(400, json!({"error": "InvalidRequest", "message": "Profile not found"})), (400, json!({"error": "ProfileNotFound"})), (404, json!({}))] {
        let o = verdict_of(|w| w.profile = Some(answer.clone()), no_blocks()).await;
        assert_eq!(o.verdict, Verdict::AppearsHidden, "{answer:?}: {o:?}");
        assert!(o.caveat.as_deref().is_some_and(|c| c.contains("Bluesky does not say so, and no label marks it.")), "{o:?}");
    }
    // Search misses it and most replies are missing beside another's.
    let o = verdict_of(
        |w| {
            w.search.clear();
            w.typeahead.clear();
            for r in replies(w).into_iter().take(2) {
                hide(w, &r);
            }
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::AppearsHidden, "{o:?}");
    assert!(o.evidence.iter().any(|e| e == &format!("Search for @{HANDLE}: not among the first 25 results, nor in typeahead")), "{o:?}");
    assert!(o.evidence.iter().any(|e| e.starts_with("Replies: 2 of 3 checked replies are missing")), "{o:?}");
    // Every one of three missing beside another's.
    let o = verdict_of(
        |w| {
            for r in replies(w) {
                hide(w, &r);
            }
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::AppearsHidden, "{o:?}");
    // Search alone, or one reply alone: partly.
    let o = verdict_of(
        |w| {
            w.search.clear();
            w.typeahead.clear();
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::Partly, "{o:?}");
    let o = verdict_of(|w| { let r = replies(w)[0].clone(); hide(w, &r); }, no_blocks()).await;
    assert_eq!(o.verdict, Verdict::Partly, "{o:?}");
    // Nothing to compare.
    let o = verdict_of(
        |w| {
            w.records.retain(|r| r.pointer("/value/reply").is_none());
            w.profile = Some((200, json!({"did": ACCOUNT, "labels": [], "indexedAt": Utc::now().to_rfc3339()})));
        },
        no_blocks(),
    )
    .await;
    assert_eq!((o.verdict, o.headline.as_str()), (Verdict::Unknown, "Prism could not tell: there were no replies to compare and search was not asked."));
}

#[tokio::test]
async fn a_missing_reply_counts_only_beside_another_authors() {
    // Threads that list no reply at all: missing, but without a control.
    let o = verdict_of(
        |w| {
            for t in w.threads.values_mut() {
                t["thread"]["replies"] = json!([]);
            }
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::Partly, "at most partly: {o:?}");
    assert!(o.evidence.iter().any(|e| e.contains("(3 of them in threads that list no other reply)")), "{o:?}");
    // Threads that list another author's reply: hidden.
    let o = verdict_of(
        |w| {
            for r in replies(w) {
                hide(w, &r);
            }
        },
        no_blocks(),
    )
    .await;
    assert_eq!(o.verdict, Verdict::AppearsHidden, "{o:?}");
}

#[test]
fn times_and_profiles_read() {
    let t = DateTime::parse_from_rfc3339("2026-11-13T12:00:00Z").expect("t").with_timezone(&Utc);
    assert_eq!(tid_time(&tid(t)), Some(t));
    assert_eq!(tid_time("self"), None);
    assert_eq!(tid_time("zzzzzzzzzzzzz"), None);
    assert_eq!(post_time("self", Some("2026-11-13T12:00:00Z")), Some(t));
    assert_eq!(profile_answer(400, &json!({"error": "InvalidRequest", "message": "Profile not found"})), Some(Profile::NotFound));
    assert_eq!(profile_answer(400, &json!({"error": "ProfileNotFound"})), Some(Profile::NotFound));
    assert_eq!(profile_answer(404, &json!({})), Some(Profile::NotFound));
    assert_eq!(profile_answer(400, &json!({"error": "InvalidRequest", "message": "Account has been suspended"})), Some(Profile::Takedown));
    assert_eq!(profile_answer(400, &json!({"error": "InvalidRequest", "message": "bad actor"})), None);
}
