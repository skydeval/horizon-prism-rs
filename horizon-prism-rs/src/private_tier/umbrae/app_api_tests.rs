//! The manager-neutral app methods over HTTP (Umbrae v0.11.0, app APIs):
//! the space family, community reading's refusals and the delegation
//! handoff.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::{Value, json};
use umbrae_core::uri::SpaceRef;

use super::super::fake::{Host, tid};
use super::super::{Umbrae, readers, routes};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const POST: &str = "tools.umbrae.post";
const LIKE: &str = "tools.umbrae.like";

type Call = Box<dyn Fn(&'static str, String, &'static str) -> Pin<Box<dyn Future<Output = (u16, Value)> + Send>> + Send + Sync>;
type Post = Box<dyn Fn(&'static str, Value, &'static str) -> Pin<Box<dyn Future<Output = (u16, Value)> + Send>> + Send + Sync>;

struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    b1: String,
    get: Call,
    post: Post,
}

/// Alice's group (Bob writes, Carol reads); Bob's `b1`, Carol's reply to it
/// and Bob's like of it; Dave is no member of this Prism. Served over HTTP.
async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    let b1c = host.put(&g, BOB, POST, &tid(100), &post("bob one"));
    let b1 = g.record(BOB, POST, &tid(100)).expect("uri").to_string();
    let r = json!({"uri": b1, "cid": b1c.to_string()});
    host.put(&g, ALICE, POST, &tid(101), &json!({"$type": POST, "text": "re", "createdAt": "2026-11-14T10:01:00.000Z", "reply": {"root": r, "parent": r}}));
    host.put(&g, BOB, LIKE, &tid(102), &json!({"$type": LIKE, "subject": r, "createdAt": "2026-11-14T10:02:00.000Z"}));
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    u.sync_one(gid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL]).await;
    let fetcher = StubFetcher::default();
    for did in [ALICE, BOB, CAROL, DAVE] {
        fetcher.set_key(did, signing_key(21));
    }
    let (auth, drainer) = verifier(fetcher, 100, 16);
    std::mem::forget(drainer);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
    };
    let state = routes::UmbraeState {
        app: app.clone(),
        umbrae: Arc::clone(&u),
        window: Arc::default(),
        floors: crate::config::PrivateReadFloors::default(),
        blobs: Arc::new(tokio::sync::Semaphore::new(1)),
        blob_viewers: Arc::default(),
        readers: readers::Readers::new(None, Vec::new(), None),
    };
    let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
    let router = crate::xrpc::router::finalize(routes::router(state, true), app, cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
    let aud = format!("did:web:{AUDIENCE_HOST}#umbrae_app");
    let aud2 = aud.clone();
    let get: Call = Box::new(move |method, query, who| {
        let token = mint(&signing_key(21), who, &aud, Some(method));
        Box::pin(async move {
            let r = reqwest::Client::new().get(format!("http://{addr}/xrpc/{method}?{query}")).header("authorization", format!("Bearer {token}")).send().await.expect("request");
            (r.status().as_u16(), r.json::<Value>().await.unwrap_or(Value::Null))
        })
    });
    let post: Post = Box::new(move |method, body, who| {
        let token = mint(&signing_key(21), who, &aud2, Some(method));
        Box::pin(async move {
            let r = reqwest::Client::new().post(format!("http://{addr}/xrpc/{method}")).header("authorization", format!("Bearer {token}")).json(&body).send().await.expect("request");
            (r.status().as_u16(), r.json::<Value>().await.unwrap_or(Value::Null))
        })
    });
    Some(World { db, host, u, g, gid, b1, get, post })
}

fn q(uri: &str) -> String {
    url::form_urlencoded::byte_serialize(uri.as_bytes()).collect()
}

/// `tools.umbrae.space.getTimeline`: `#item`s of `#postView`s with their
/// records, `sortAt`, space, counts and viewer state; limits refused out of
/// range; a space not served is `SpaceNotFound`; an account Prism doesn't
/// admit `NotAdmitted`.
#[tokio::test]
async fn space_timeline() {
    let Some(w) = world("umbrae_app_timeline").await else { return };
    let m = umbrae_lexicons::SPACE_GET_TIMELINE;
    let (status, v) = (w.get)(m, String::new(), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let items = v["items"].as_array().expect("items");
    let first = items.iter().find(|i| i["post"]["record"]["uri"] == json!(w.b1)).expect("b1");
    assert_eq!(first["$type"], umbrae_lexicons::SPACE_FEED_ITEM);
    let p = &first["post"];
    assert_eq!(p["$type"], umbrae_lexicons::SPACE_POST_VIEW, "{p}");
    assert_eq!(p["record"]["$type"], umbrae_lexicons::RECORD_VIEW);
    assert_eq!((p["record"]["author"].as_str(), p["record"]["value"]["text"].as_str()), (Some(BOB), Some("bob one")));
    assert_eq!(p["space"], w.g.to_string().as_str());
    assert_eq!((p["likeCount"].as_i64(), p["replyCount"].as_i64()), (Some(1), Some(1)), "{p}");
    assert!(p["sortAt"].as_str().is_some_and(|s| s.ends_with('Z')) && first["sortAt"] == p["sortAt"]);
    assert!(p["viewer"]["replyDisabled"].is_boolean());
    assert!(p.get("author").is_none() && p.get("indexedAt").is_none(), "no prism-only fields: {p}");
    // The reply's context: root and parent as embedded posts.
    let reply = items.iter().find(|i| i["post"]["record"]["uri"] == json!(w.g.record(ALICE, POST, &tid(101)).expect("u").to_string())).expect("reply");
    assert_eq!(reply["post"]["reply"]["parent"]["$type"], umbrae_lexicons::EMBEDDED_POST, "{reply}");
    assert_eq!(reply["post"]["reply"]["root"]["record"]["uri"], json!(w.b1));
    // One space, the same; another isn't served.
    let (status, one) = (w.get)(m, format!("space={}", q(&w.g.to_string())), CAROL).await;
    assert_eq!((status, one["items"].as_array().map(Vec::len)), (200, Some(items.len())));
    let other = umbrae::space::group_space(DAVE, "3mbbbbbbbbbb2").expect("space");
    let (status, e) = (w.get)(m, format!("space={}", q(&other.to_string())), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("SpaceNotFound")), "{e}");
    // A paged list: a full page carries a cursor that opens for its caller.
    let (status, page) = (w.get)(m, "limit=1".to_string(), CAROL).await;
    assert_eq!((status, page["items"].as_array().map(Vec::len)), (200, Some(1)));
    let cursor = page["cursor"].as_str().expect("a cursor").to_string();
    let (status, next) = (w.get)(m, format!("limit=1&cursor={}", q(&cursor)), CAROL).await;
    assert_eq!(status, 200, "{next}");
    assert_ne!(next["items"][0]["post"]["record"]["uri"], page["items"][0]["post"]["record"]["uri"]);
    let (status, e) = (w.get)(m, format!("cursor={}", q(&cursor)), BOB).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "another caller's cursor");
    for bad in ["limit=0", "limit=101", "limit=x"] {
        let (status, e) = (w.get)(m, bad.to_string(), CAROL).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad}");
    }
    let (status, e) = (w.get)(m, String::new(), DAVE).await;
    assert_eq!((status, e["error"].as_str()), (403, Some("NotAdmitted")), "{e}");
    w.db.drop_db().await;
}

/// Lists run by `sortAt`, the earlier of `createdAt` and Prism's first
/// sighting: a future-dated post sits at its first sighting, under a post
/// seen after it; a back-dated one at its `createdAt`, under the older
/// posts. Pages follow the same order.
#[tokio::test]
async fn space_timeline_by_sort_at() {
    let Some(w) = world("umbrae_app_sort_at").await else { return };
    let m = umbrae_lexicons::SPACE_GET_TIMELINE;
    w.host.put(&w.g, BOB, POST, &tid(300), &json!({"$type": POST, "text": "future", "createdAt": "2099-01-01T00:00:00.000Z"}));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    w.host.put(&w.g, BOB, POST, &tid(301), &json!({"$type": POST, "text": "newer", "createdAt": now}));
    w.host.put(&w.g, BOB, POST, &tid(302), &json!({"$type": POST, "text": "back", "createdAt": "2020-01-01T00:00:00.000Z"}));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let (status, v) = (w.get)(m, String::new(), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let texts: Vec<&str> = v["items"].as_array().expect("items").iter().filter_map(|i| i["post"]["record"]["value"]["text"].as_str()).collect();
    assert_eq!(texts, ["newer", "future", "re", "bob one", "back"], "{v}");
    let sort_of = |text: &str| v["items"].as_array().and_then(|a| a.iter().find(|i| i["post"]["record"]["value"]["text"] == text)).map(|i| i["sortAt"].clone());
    assert_ne!(sort_of("future"), Some(json!("2099-01-01T00:00:00.000Z")), "a future date isn't its place");
    assert_eq!(sort_of("back"), Some(json!("2020-01-01T00:00:00.000Z")));
    // Paged one at a time: the same order.
    let (mut paged, mut cursor) = (Vec::new(), None::<String>);
    loop {
        let query = cursor.as_deref().map_or_else(|| "limit=1".to_string(), |c| format!("limit=1&cursor={}", q(c)));
        let (status, page) = (w.get)(m, query, CAROL).await;
        assert_eq!(status, 200, "{page}");
        paged.extend(page["items"].as_array().expect("items").iter().filter_map(|i| i["post"]["record"]["value"]["text"].as_str().map(str::to_string)));
        match page["cursor"].as_str() {
            Some(c) if paged.len() < 10 => cursor = Some(c.to_string()),
            _ => break,
        }
    }
    assert_eq!(paged, texts);
    // A thread's replies, oldest first by the same key.
    let r = json!({"uri": w.b1, "cid": v["items"].as_array().and_then(|a| a.iter().find(|i| i["post"]["record"]["uri"] == json!(w.b1))).map(|i| i["post"]["record"]["cid"].clone())});
    w.host.put(&w.g, BOB, POST, &tid(303), &json!({"$type": POST, "text": "late future", "createdAt": "2099-01-01T00:00:00.000Z", "reply": {"root": r, "parent": r}}));
    w.host.put(&w.g, ALICE, POST, &tid(304), &json!({"$type": POST, "text": "early", "createdAt": "2020-01-01T00:00:00.000Z", "reply": {"root": r, "parent": r}}));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let (status, t) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&w.b1)), CAROL).await;
    assert_eq!(status, 200, "{t}");
    let replies: Vec<&str> = t["thread"]["replies"].as_array().expect("replies").iter().filter_map(|n| n["post"]["record"]["value"]["text"].as_str()).collect();
    assert_eq!(replies, ["early", "re", "late future"], "{t}");
    w.db.drop_db().await;
}

/// `listRecords` runs by `sortAt` too: a record with a `createdAt` at the
/// earlier of it and Prism's first sighting, so a future-dated one doesn't
/// jump ahead; one without at its first sighting. Pages follow the same
/// order.
#[tokio::test]
async fn space_records_by_sort_at() {
    const VERIFICATION: &str = "app.bsky.graph.verification";
    let Some(w) = world("umbrae_app_records_sort").await else { return };
    let m = umbrae_lexicons::SPACE_LIST_RECORDS;
    let verify = |subject: &str, name: &str, at: &str| json!({"$type": VERIFICATION, "subject": subject, "handle": "someone.example.com", "displayName": name, "createdAt": at});
    w.host.put(&w.g, ALICE, VERIFICATION, &tid(400), &verify(BOB, "future", "2099-01-01T00:00:00.000Z"));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    w.host.put(&w.g, ALICE, VERIFICATION, &tid(401), &verify(CAROL, "newer", &now));
    w.host.put(&w.g, ALICE, VERIFICATION, &tid(402), &verify(DAVE, "back", "2020-01-01T00:00:00.000Z"));
    w.host.put(&w.g, ALICE, VERIFICATION, &tid(403), &verify(BOB, "unstamped", "2026-01-01T00:00:00.000Z"));
    w.u.sync_one(w.gid, false).await.expect("sync");
    // A record held with no createdAt, first seen in 2021.
    let unstamped = w.g.record(ALICE, VERIFICATION, &tid(403)).expect("u").to_string();
    let changed = sqlx::query("UPDATE private_space_records SET created_at = NULL, first_at = '2021-06-01T00:00:00Z' WHERE uri = $1")
        .bind(&unstamped)
        .execute(&w.u.pool)
        .await
        .expect("update")
        .rows_affected();
    assert_eq!(changed, 1);
    let query = |extra: String| format!("space={}&collection={VERIFICATION}{extra}", q(&w.g.to_string()));
    let names = |v: &Value| v["records"].as_array().expect("records").iter().filter_map(|r| r["value"]["displayName"].as_str().map(str::to_string)).collect::<Vec<_>>();
    let (status, v) = (w.get)(m, query(String::new()), CAROL).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(names(&v), ["newer", "future", "unstamped", "back"], "{v}");
    // Paged one at a time: the same order.
    let (mut paged, mut cursor) = (Vec::new(), None::<String>);
    loop {
        let extra = cursor.as_deref().map_or_else(|| "&limit=1".to_string(), |c| format!("&limit=1&cursor={}", q(c)));
        let (status, page) = (w.get)(m, query(extra), CAROL).await;
        assert_eq!(status, 200, "{page}");
        paged.extend(names(&page));
        match page["cursor"].as_str() {
            Some(c) if paged.len() < 10 => cursor = Some(c.to_string()),
            _ => break,
        }
    }
    assert_eq!(paged, ["newer", "future", "unstamped", "back"]);
    w.db.drop_db().await;
}

/// A held group is served only while Prism's credential for it is live and
/// the viewer still reads it: inside the stale window, a lapsed credential
/// serves it to nobody, its authority included, on the new methods and the
/// older ones alike; a removed member gets nothing.
#[tokio::test]
async fn served_only_with_a_live_credential() {
    let Some(w) = world("umbrae_app_fresh").await else { return };
    let m = umbrae_lexicons::SPACE_GET_TIMELINE;
    let items = |v: &Value| v["items"].as_array().map_or(0, Vec::len);
    let (status, v) = (w.get)(m, String::new(), CAROL).await;
    assert!(status == 200 && items(&v) > 0, "{v}");
    let set_expiry = |interval: &'static str| {
        let pool = w.u.pool.clone();
        let gid = w.gid;
        async move { sqlx::query(&format!("UPDATE private_spaces SET cred_expires = now() + interval '{interval}' WHERE id = $1")).bind(gid).execute(&pool).await.expect("expiry") }
    };
    set_expiry("-1 minute").await;
    w.u.rederive(w.gid).await.expect("rederive");
    let held = w.u.held(w.gid).expect("held");
    assert!(held.synced_at.is_some_and(|t| chrono::Utc::now() - t < chrono::TimeDelta::minutes(5)), "inside the stale window");
    for who in [CAROL, ALICE, BOB] {
        let (status, v) = (w.get)(m, String::new(), who).await;
        assert_eq!((status, items(&v)), (200, 0), "{who}: {v}");
        let (status, e) = (w.get)(m, format!("space={}", q(&w.g.to_string())), who).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("SpaceNotFound")), "{who}: {e}");
        let (status, e) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&w.b1)), who).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("RecordNotFound")), "{who}: {e}");
        assert!(w.u.feed(who, None, 30, None).await.expect("feed").items.is_empty(), "{who}: the older timeline");
        assert_eq!(w.u.posts(who, std::slice::from_ref(&w.b1)).await.expect("posts")["posts"], json!([]), "{who}: the older getPosts");
    }
    // Live again: served again.
    set_expiry("1 hour").await;
    w.u.rederive(w.gid).await.expect("rederive");
    let (_, v) = (w.get)(m, String::new(), CAROL).await;
    assert!(items(&v) > 0, "{v}");
    // Carol removed: nothing for her, the group still for Bob.
    w.host.delete(&w.g, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(CAROL));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let (_, v) = (w.get)(m, String::new(), CAROL).await;
    assert_eq!(items(&v), 0, "{v}");
    let (_, e) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&w.b1)), CAROL).await;
    assert_eq!(e["error"], "RecordNotFound", "{e}");
    assert!(w.u.feed(CAROL, None, 30, None).await.expect("feed").items.is_empty());
    let (_, v) = (w.get)(m, String::new(), BOB).await;
    assert!(items(&v) > 0, "{v}");
    w.db.drop_db().await;
}

/// `replyDisabled` in the space family: a reader can't reply; a writer can,
/// until the root's threadgate stops it; the root's author always can.
#[tokio::test]
async fn reply_disabled_follows_write_access() {
    let Some(w) = world("umbrae_app_reply_disabled").await else { return };
    let disabled = |who: &'static str| {
        let get = &w.get;
        let b1 = w.b1.clone();
        async move {
            let (status, v) = get(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&b1)), who).await;
            assert_eq!(status, 200, "{v}");
            v["thread"]["post"]["viewer"]["replyDisabled"].as_bool().expect("replyDisabled")
        }
    };
    assert!(disabled(CAROL).await, "a reader");
    assert!(!disabled(BOB).await, "a writer");
    assert!(!disabled(ALICE).await, "the authority writes");
    // A threadgate on Bob's post admitting nobody: Alice is stopped, Bob
    // never is.
    w.host.put(&w.g, BOB, "tools.umbrae.threadgate", &tid(100), &json!({"$type": "tools.umbrae.threadgate", "post": w.b1, "allow": [], "createdAt": "2026-11-14T10:05:00.000Z"}));
    w.u.sync_one(w.gid, false).await.expect("sync");
    assert!(disabled(ALICE).await, "gated");
    assert!(!disabled(BOB).await, "the root's author");
    assert!(disabled(CAROL).await);
    w.db.drop_db().await;
}

/// `getPostThread`, `listInteractions` and `getRecords` in the space family.
#[tokio::test]
async fn space_threads_interactions_and_records() {
    let Some(w) = world("umbrae_app_thread").await else { return };
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&w.b1)), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let t = &v["thread"];
    assert_eq!((t["$type"].as_str(), t["post"]["$type"].as_str()), (Some(umbrae_lexicons::SPACE_THREAD_NODE), Some(umbrae_lexicons::SPACE_POST_VIEW)), "{t}");
    assert_eq!(t["replies"][0]["post"]["record"]["author"], ALICE);
    for bad in ["depth=11", "parentHeight=101"] {
        let (status, e) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}&{bad}", q(&w.b1)), CAROL).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad}");
    }
    let missing = w.g.record(BOB, POST, &tid(999)).expect("u").to_string();
    let (status, e) = (w.get)(umbrae_lexicons::SPACE_GET_POST_THREAD, format!("uri={}", q(&missing)), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("RecordNotFound")));
    // Interactions: the reply as a post view, the like as a record.
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_LIST_INTERACTIONS, format!("subject={}", q(&w.b1)), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let types: Vec<&str> = v["records"].as_array().expect("records").iter().filter_map(|r| r["$type"].as_str()).collect();
    assert!(types.contains(&umbrae_lexicons::SPACE_POST_VIEW) && types.contains(&umbrae_lexicons::RECORD_VIEW), "{v}");
    let (_, likes) = (w.get)(umbrae_lexicons::SPACE_LIST_INTERACTIONS, format!("subject={}&collection={LIKE}", q(&w.b1)), CAROL).await;
    assert_eq!(likes["records"].as_array().map(Vec::len), Some(1), "{likes}");
    assert_eq!(likes["records"][0]["value"]["$type"], LIKE);
    let (status, e) = (w.get)(umbrae_lexicons::SPACE_LIST_INTERACTIONS, format!("subject={}", q(&missing)), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("RecordNotFound")));
    let public = "at://did:plc:umbraepublicpppppppppppp/app.bsky.feed.post/3kpublic";
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_LIST_INTERACTIONS, format!("subject={}", q(public)), CAROL).await;
    assert_eq!((status, v["records"].as_array().map(Vec::len)), (200, Some(0)), "a public subject is never not found");
    // getRecords: one per URI, in order.
    let like = w.g.record(BOB, LIKE, &tid(102)).expect("u").to_string();
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_GET_RECORDS, format!("uris={}&uris={}&uris={}&uris=nonsense", q(&w.b1), q(&missing), q(&like)), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let types: Vec<&str> = v["records"].as_array().expect("records").iter().filter_map(|r| r["$type"].as_str()).collect();
    assert_eq!(types, [umbrae_lexicons::SPACE_POST_VIEW, umbrae_lexicons::NOT_FOUND_VIEW, umbrae_lexicons::RECORD_VIEW, umbrae_lexicons::NOT_FOUND_VIEW]);
    assert_eq!(v["records"][3]["uri"], "nonsense", "the URI as asked");
    let (_, dave) = (w.get)(umbrae_lexicons::SPACE_GET_RECORDS, format!("uris={}", q(&w.b1)), DAVE).await;
    assert_eq!(dave["error"], "NotAdmitted");
    w.db.drop_db().await;
}

/// `listSpaces` and `listRecords`: the group, as its members see it; posts
/// are no `listRecords` collection.
#[tokio::test]
async fn space_lists() {
    let Some(w) = world("umbrae_app_spaces").await else { return };
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_LIST_SPACES, String::new(), CAROL).await;
    assert_eq!(status, 200, "{v}");
    let g = v["spaces"].as_array().expect("spaces").iter().find(|s| s["space"] == json!(w.g.to_string())).expect("the group").clone();
    assert_eq!((g["kind"].as_str(), g["authority"].as_str()), (Some("group"), Some(ALICE)));
    assert_eq!(g["viewer"], json!({"authority": false, "write": false}), "Carol reads");
    let (_, bob) = (w.get)(umbrae_lexicons::SPACE_LIST_SPACES, "kind=group".to_string(), BOB).await;
    assert_eq!(bob["spaces"][0]["viewer"]["write"], true);
    let (_, none) = (w.get)(umbrae_lexicons::SPACE_LIST_SPACES, "kind=everyone".to_string(), BOB).await;
    assert_eq!(none["spaces"], json!([]));
    let (status, v) = (w.get)(umbrae_lexicons::SPACE_LIST_RECORDS, format!("space={}&collection={POST}", q(&w.g.to_string())), CAROL).await;
    assert_eq!((status, &v["records"]), (200, &json!([])), "{v}");
    let other = umbrae::space::group_space(DAVE, "3mbbbbbbbbbb2").expect("space");
    let (status, e) = (w.get)(umbrae_lexicons::SPACE_LIST_RECORDS, format!("space={}&collection={POST}", q(&other.to_string())), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("SpaceNotFound")));
    let _ = (&w.host, w.gid, &w.u);
    w.db.drop_db().await;
}

/// `putDelegations`: entries checked by the library; one result per
/// distinct space; a token exchanged as Prism's own delegations are;
/// `wanted`, `callAgainBy`.
#[tokio::test]
async fn put_delegations() {
    let Some(w) = world("umbrae_app_handoff").await else { return };
    let m = umbrae_lexicons::SPACE_PUT_DELEGATIONS;
    let token = w.host.delegation(CAROL, &w.g);
    let community = umbrae::space::community_space(BOB, &umbrae_lexicons::CommunityRef::new("did:web:prism.example#umbrae_app", "club").expect("ref")).expect("space");
    let body = json!({"delegations": [
        {"space": w.g.to_string(), "token": token},
        {"space": w.g.to_string(), "token": "again"},
        {"space": w.g.to_string()},
        {"space": "nonsense", "token": "t"},
        {"space": community.to_string(), "token": "t"},
        {"space": umbrae::space::only_me_space(ALICE).expect("s").to_string(), "withdraw": true},
    ]});
    let (status, v) = (w.post)(m, body, CAROL).await;
    assert_eq!(status, 200, "{v}");
    let results: Vec<(String, String)> = v["results"].as_array().expect("results").iter().map(|r| (r["space"].as_str().unwrap_or_default().to_string(), r["status"].as_str().unwrap_or_default().to_string())).collect();
    assert_eq!(results.len(), 4, "one per distinct space: {results:?}");
    assert_eq!(results[0], (w.g.to_string(), "ok".to_string()));
    assert_eq!(results[1].1, "invalid");
    assert_eq!(results[2].1, "notWanted", "a community space");
    assert_eq!(results[3].1, "invalid", "a withdraw by anyone but the authority");
    assert!(v["wanted"].is_array() && v["callAgainBy"].is_string());
    let (status, e) = (w.post)(m, json!({"delegations": []}), DAVE).await;
    assert_eq!((status, e["error"].as_str()), (403, Some("NotAdmitted")));
    w.db.drop_db().await;
}

/// Community reading: 503 while communities are off; with them on, a key
/// not kept here is `CommunityNotFound` and a missing post
/// `RecordNotFound`.
#[tokio::test]
async fn community_refusals() {
    let Some(w) = world("umbrae_app_community").await else { return };
    let m = umbrae_lexicons::COMMUNITY_GET_TIMELINE;
    let (status, e) = (w.get)(m, "key=club".to_string(), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (503, Some("Unavailable")), "{e}");
    let live = crate::admin::settings::LiveSettings::default();
    live.update(|v| v.umbrae_communities_enabled = true);
    let _ = w.u.live.set(live);
    let (status, e) = (w.get)(m, "key=club".to_string(), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("CommunityNotFound")), "{e}");
    let (status, v) = (w.get)(m, String::new(), CAROL).await;
    assert_eq!((status, &v["items"]), (200, &json!([])), "no community, no items");
    let (status, e) = (w.get)(umbrae_lexicons::COMMUNITY_GET_POST_THREAD, format!("uri={}", q(&w.b1)), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("RecordNotFound")), "a group post is no community post");
    let (status, v) = (w.get)(umbrae_lexicons::COMMUNITY_GET_RECORDS, format!("uris={}", q(&w.b1)), CAROL).await;
    assert_eq!((status, v["records"][0]["$type"].as_str()), (200, Some(umbrae_lexicons::NOT_FOUND_VIEW)));
    w.db.drop_db().await;
}

/// One notifications surface: a reply to Bob in the group in the lexicon's
/// shape; `putPreferences` sets the level from a receipt, so a new post
/// notifies Carol as `subscribed-post` without her only-me space; the
/// unread count and `updateSeen`; `getProfiles`.
#[tokio::test]
async fn notifications_and_profiles() {
    let Some(w) = world("umbrae_app_notifications").await else { return };
    let list = umbrae_lexicons::NOTIFICATION_LIST;
    let (status, v) = (w.get)(list, String::new(), BOB).await;
    assert_eq!(status, 200, "{v}");
    let reply = v["notifications"].as_array().expect("notifications").iter().find(|n| n["reason"] == "reply").expect("a reply").clone();
    assert_eq!(reply["author"], json!({"did": ALICE}), "{reply}");
    assert_eq!(reply["reasonSubject"], json!(w.b1));
    assert!(reply["uri"].is_string() && reply["cid"].is_string() && reply["record"]["text"] == "re" && reply["isRead"].is_boolean() && reply["indexedAt"].is_string());
    let (status, c) = (w.get)(umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT, String::new(), BOB).await;
    assert_eq!(status, 200, "{c}");
    assert!(c["count"].as_u64().is_some());
    let (status, _) = (w.post)(umbrae_lexicons::NOTIFICATION_UPDATE_SEEN, json!({"seenAt": "2099-01-01T00:00:00.000Z"}), BOB).await;
    assert_eq!(status, 200);
    let (_, c) = (w.get)(umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT, String::new(), BOB).await;
    assert_eq!(c["count"], 0, "{c}");
    let (_, v) = (w.get)(list, String::new(), BOB).await;
    assert!(v["seenAt"].is_string(), "{v}");
    // putPreferences: callAgainBy at least a week ahead.
    let (status, p) = (w.post)(umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES, json!({"newPosts": "groups"}), CAROL).await;
    assert_eq!(status, 200, "{p}");
    let by = umbrae::private::parse_datetime_ms(p["callAgainBy"].as_str().expect("callAgainBy")).expect("datetime");
    assert!(by >= chrono::Utc::now().timestamp_millis() + umbrae::notify::MIN_CALL_AGAIN_MS - 60_000);
    let (status, e) = (w.post)(umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES, json!({"newPosts": "x".repeat(65)}), CAROL).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")));
    w.host.put(&w.g, BOB, POST, &tid(200), &json!({"$type": POST, "text": "new", "createdAt": "2099-01-01T00:00:00.000Z"}));
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), super::super::engine::Synced::Done);
    let (_, v) = (w.get)(list, "reasons=subscribed-post".to_string(), CAROL).await;
    let posts: Vec<&Value> = v["notifications"].as_array().expect("notifications").iter().collect();
    assert_eq!(posts.len(), 1, "{v}");
    assert_eq!((posts[0]["reason"].as_str(), posts[0]["author"]["did"].as_str()), (Some("subscribed-post"), Some(BOB)));
    // Off: nothing more from then on.
    (w.post)(umbrae_lexicons::NOTIFICATION_PUT_PREFERENCES, json!({"newPosts": "off"}), CAROL).await;
    w.host.put(&w.g, BOB, POST, &tid(201), &json!({"$type": POST, "text": "newer", "createdAt": "2099-01-01T00:00:00.000Z"}));
    w.u.sync_one(w.gid, false).await.expect("sync");
    let (_, v) = (w.get)(list, "reasons=subscribed-post".to_string(), CAROL).await;
    assert_eq!(v["notifications"].as_array().map(Vec::len), Some(1), "{v}");
    // getProfiles: one per actor, in order.
    let (status, v) = (w.get)(umbrae_lexicons::ACTOR_GET_PROFILES, format!("actors={BOB}&actors={DAVE}"), CAROL).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["profiles"], json!([{"$type": "tools.umbrae.actor.getProfiles#notFound", "did": BOB}, {"$type": "tools.umbrae.actor.getProfiles#notFound", "did": DAVE}]));
    let (status, _) = (w.get)(umbrae_lexicons::ACTOR_GET_PROFILES, "actors=nope".to_string(), CAROL).await;
    assert_eq!(status, 400);
    w.db.drop_db().await;
}
