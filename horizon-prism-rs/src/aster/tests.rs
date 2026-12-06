//! The `app.nearhorizon.aster.*` reads end to end: who is served, what a
//! Reveal holder is shown, and that nothing is logged.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router as AxumRouter;
use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::net::TcpListener;

use super::holders::{Kept, RevealHolders};
use super::{AsterState, GET_AUTHOR_FEED, GET_FOLLOWERS, GET_FOLLOWS, GET_POST_THREAD, GET_PRIVATE_AUTHOR_FEED, GET_PROFILE, router};
use crate::aggregations::ScopeSets;
use crate::appview_clients::{AppViewAuth, AppViewClient};
use crate::config::{ConstellationConfig, RateClassConfig, RateLimitsConfig};
use crate::constellation::routing::tests::StubLookup;
use crate::constellation::{Cascade, DidLookup, Router as DidRouter, RoutingTable};
use crate::hydration::Hydrator;
use crate::hydration::testing::{actor, exec, hydrator_with_farsight, post, post_record};
use crate::kryphocron_glue::jwt::tests::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::microcosm::SlingshotClient;
use crate::net::NetClient;
use crate::test_support::{fresh_db, serve_fake};
use crate::threadlens::Ladder;
use crate::xrpc::{AppState, RateLimits};

const MODERATOR: &str = "did:plc:examplemoderatoraaaaaaaa";
const OTHER: &str = "did:plc:exampleotheraaaaaaaaaaaa";
/// Blocks the moderator.
const BLOCKER: &str = "did:plc:exampleblockeraaaaaaaaaa";

/// A fake upstream AppView and Slingshot: `getPosts` from `posts`,
/// everything else NotFound; `status` other than 200 answers every call
/// with it.
#[derive(Default)]
struct Upstream {
    posts: Mutex<HashMap<String, Value>>,
    status: AtomicU16,
    calls: AtomicUsize,
}

async fn fake_upstream(fake: Arc<Upstream>) -> String {
    let app = AxumRouter::new()
        .route(
            "/xrpc/{method}",
            get(|State(fake): State<Arc<Upstream>>, Path(method): Path<String>, RawQuery(query): RawQuery| async move {
                fake.calls.fetch_add(1, Ordering::SeqCst);
                let status = fake.status.load(Ordering::SeqCst);
                if status != 0 && status != 200 {
                    return (StatusCode::from_u16(status).expect("status"), "{}").into_response();
                }
                let query = query.unwrap_or_default();
                let asked: Vec<String> = url::form_urlencoded::parse(query.as_bytes()).filter(|(k, _)| k == "uris").map(|(_, v)| v.into_owned()).collect();
                if method == "app.bsky.feed.getPosts" {
                    let posts = fake.posts.lock().expect("posts");
                    return axum::Json(json!({"posts": asked.iter().filter_map(|u| posts.get(u).cloned()).collect::<Vec<_>>()})).into_response();
                }
                (StatusCode::BAD_REQUEST, axum::Json(json!({"error": "RecordNotFound"}))).into_response()
            }),
        )
        .with_state(fake);
    serve_fake(app).await
}

pub(crate) fn ladder(hydrator: Hydrator, base: &str) -> Ladder {
    let mut cfg = ConstellationConfig::default();
    for n in &mut cfg.networks {
        if n.name == "bluesky" || n.name == "community-a" {
            n.appview_url = base.to_string();
        }
    }
    let table = Arc::new(RoutingTable::from_config(&cfg));
    let net = NetClient::loopback_for_tests();
    let clients = table.networks().iter().filter(|n| n.callable()).map(|n| AppViewClient::new(&n.name, base, AppViewAuth::Unauth, net.clone())).collect();
    Ladder::new(
        hydrator,
        DidRouter::new(Arc::clone(&table), Arc::new(StubLookup::default()) as Arc<dyn DidLookup>),
        Cascade::new(table, clients, &crate::xrpc::pools::Shares::for_tests()),
        SlingshotClient::new(net, base),
    )
}

/// Keys: the moderator 3, the other caller 4.
fn state(h: Hydrator, l: Ladder, holders: RevealHolders, limits: RateLimits) -> AsterState {
    let fetcher = StubFetcher::default();
    fetcher.set_key(MODERATOR, signing_key(3));
    fetcher.set_key(OTHER, signing_key(4));
    let (auth, _d) = verifier(fetcher, 10, 4);
    AsterState {
        app: AppState {
            hydrator: h,
            auth: Arc::new(auth),
            limits,
            enroller: None,
            trusted_proxy: "172.30.0.10".parse().expect("ip"),
            did_document: Arc::new(json!({})),
            membership: crate::xrpc::handlers::membership::MembershipSettings::default().with_aster_holders(holders),
        },
        ladder: l,
        thread: crate::config::ThreadLensConfig::default(),
        cursor_key: crate::threadlens::cursor::CursorKey::generated(),
        private: None,
    }
}

fn roomy() -> RateLimits {
    RateLimits::from_config(&RateLimitsConfig { aster: RateClassConfig::new(1000.0, 1000), ..RateLimitsConfig::default() })
}

pub(crate) async fn serve(state: AsterState) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router(state).into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Status and body of one call to `method` by `caller` (signing key
/// `key`), with a token for it.
pub(crate) async fn call_to(base: &str, method: &str, caller: &str, key: u8, body: &Value) -> (u16, String) {
    let token = mint(&signing_key(key), caller, &format!("did:web:{AUDIENCE_HOST}"), Some(method));
    let r = reqwest::Client::new()
        .post(format!("{base}/xrpc/{method}"))
        .header("authorization", format!("Bearer {token}"))
        .json(body)
        .send()
        .await
        .expect("request");
    (r.status().as_u16(), r.text().await.expect("body"))
}

async fn count(p: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM aster_views").fetch_one(p).await.expect("count")
}

/// The label service of these tests.
pub(crate) const SERVICE: &str = "did:web:cairn.example";

/// A copy of `service`'s Reveal holders, read.
pub(crate) fn kept(service: &str, holders: &[&str]) -> Kept {
    serde_json::from_value(json!({"service": service, "holders": holders, "fetchedAt": "2026-11-12T10:00:00Z", "outcome": "ok"})).expect("kept")
}

/// The label service's Reveal holders, read: `dids`.
pub(crate) fn holders_with(dids: &[&str]) -> RevealHolders {
    RevealHolders::new(Some(SERVICE), Some(kept(SERVICE, dids)))
}

/// Who is served: with a label service, nobody before its first read;
/// then its Reveal holders, and nobody else. Without a label service a
/// kept copy grants nobody, and nobody at all is served; an Umbrae
/// moderation labeler group's holder is, with or without one. No read is
/// logged, whichever source granted it.
#[tokio::test]
async fn the_label_services_holders_and_labeler_groups_each_grant() {
    let Some(db) = fresh_db("aster_holders_union").await else {
        return;
    };
    let p = &db.pool;
    let _w = world(p).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let input = json!({"actor": OTHER});
    let call = |url: String, caller: &'static str, key: u8| {
        let input = input.clone();
        async move { call_to(&url, GET_PROFILE, caller, key, &input).await }
    };
    let refused = |(status, body): (u16, String), what: &str| assert!(status == 403 && body.contains("\"NotPermitted\""), "{what}: {status} {body}");
    let serve_with = |holders: RevealHolders| serve(state(h.clone(), ladder(h.clone(), &base), holders, roomy()));

    // Nothing read yet: nobody.
    let url = serve_with(RevealHolders::new(Some(SERVICE), None)).await;
    refused(call(url.clone(), MODERATOR, 3).await, "unread");
    // Read: its holders, and nobody else.
    let url = serve_with(holders_with(&[MODERATOR])).await;
    assert_eq!(call(url.clone(), MODERATOR, 3).await.0, 200, "a holder");
    refused(call(url.clone(), OTHER, 4).await, "not a holder");
    // No label service: nobody, even with a copy kept.
    let url = serve_with(RevealHolders::default()).await;
    refused(call(url.clone(), MODERATOR, 3).await, "no label service");
    let url = serve_with(RevealHolders::new(None, Some(kept(SERVICE, &[MODERATOR])))).await;
    refused(call(url.clone(), MODERATOR, 3).await, "no label service, a copy kept");
    // An Umbrae moderation labeler group's holder, without a label service.
    let groups = RevealHolders::default();
    groups.set_extra(7, Some(kept("did:web:cairn.example:labeler:a", &[OTHER])));
    let url = serve_with(groups.clone()).await;
    assert_eq!(call(url.clone(), OTHER, 4).await.0, 200, "a labeler group's holder");
    refused(call(url.clone(), MODERATOR, 3).await, "in no group");
    groups.set_extra(7, None);
    refused(call(url.clone(), OTHER, 4).await, "the group's list dropped");

    assert_eq!(count(p).await, 0, "no read is logged");
    db.drop_db().await;
}

/// The blocker and the other author are in scope, so their profiles and
/// feeds are served from rows here.
fn read_sets() -> ScopeSets {
    let mut s = ScopeSets::default();
    for d in [BLOCKER, OTHER] {
        s.scope.insert(d.into());
        s.members.insert(d.into());
    }
    s
}

/// A thread by the blocker and the other author, which the moderator is a
/// member beside. `(root, reply, deeper, quoting)`: the blocker's root, the
/// other's reply to it, the blocker's reply to that, and the other's post
/// quoting the root.
struct World {
    root: String,
    reply: String,
    deeper: String,
    quoting: String,
}

async fn world(p: &PgPool) -> World {
    for (did, handle) in [(MODERATOR, "moderator.test"), (BLOCKER, "blocker.test"), (OTHER, "other.test")] {
        actor(p, did, handle, handle).await;
    }
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{MODERATOR}', 'admin', now())")).await;
    let root = post(p, BLOCKER, "3kroot222222", "root text", None, None).await;
    let reply = post(p, OTHER, "3kreply22222", "reply text", Some(&root), Some(&root)).await;
    let deeper = post(p, BLOCKER, "3kdeeper2222", "deeper text", Some(&reply), Some(&root)).await;
    let quoting = post_record(
        p,
        OTHER,
        "3kquoting222",
        &json!({"$type": "app.bsky.feed.post", "text": "quoting text", "createdAt": "2026-09-26T12:00:00.000Z",
                "embed": {"$type": "app.bsky.embed.record", "record": {"uri": root, "cid": "bafy3kroot222222"}}}),
    )
    .await;
    crate::test_support::graph::block(p, BLOCKER, MODERATOR, "3kb1").await;
    World { root, reply, deeper, quoting }
}

/// Nothing of a block, and no viewer state but a signed-out reader's.
fn no_block_state(what: &str, body: &str) {
    for field in ["\"blocking\"", "\"blockedBy\":true", "\"blockingByList\"", "#viewBlocked", "blocked-by-you", "blocking-you", "\"following\"", "\"like\"", "BlockedByActor"] {
        assert!(!body.contains(field), "{what}: {field} in {body}");
    }
}

/// A holder reads the thread, the profile and the posts of an account that
/// blocks it as a signed-out reader would: every post shown, quotes of the
/// blocker's posts resolved, no block state, Farsight never asked, and
/// nothing logged.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_holder_reads_past_a_block_as_signed_out() {
    let Some(db) = fresh_db("aster_reads_blocks").await else {
        return;
    };
    let p = &db.pool;
    let w = world(p).await;
    let (farsight, fake) = crate::farsight::lookup::tests::engine("").await;
    fake.blockers.lock().expect("blockers").insert(BLOCKER.to_string());
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let url = serve(state(h.clone(), ladder(h, &base), holders_with(&[MODERATOR]), roomy())).await;

    // The thread around the other's reply: the blocker's root above, the
    // blocker's reply below, all posts.
    let (status, body) = call_to(&url, GET_POST_THREAD, MODERATOR, 3, &json!({"uri": w.reply})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("thread", &body);
    let v: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(v["anchor"], json!(w.reply), "{body}");
    assert!(v.get("bridging").is_none() && v.get("servedAs").is_none(), "{body}");
    let nodes: Vec<(&str, &str)> =
        v["nodes"].as_array().expect("nodes").iter().map(|n| (n["$type"].as_str().unwrap_or_default(), n["uri"].as_str().unwrap_or_default())).collect();
    let post_node = "app.nearhorizon.threadLens.defs#postNode";
    assert_eq!(nodes, [(post_node, w.root.as_str()), (post_node, w.reply.as_str()), (post_node, w.deeper.as_str())], "{body}");
    for text in ["root text", "reply text", "deeper text"] {
        assert!(body.contains(text), "{text}: {body}");
    }

    // The profile, by handle.
    let (status, body) = call_to(&url, GET_PROFILE, MODERATOR, 3, &json!({"actor": "blocker.test"})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("profile", &body);
    let v: Value = serde_json::from_str(&body).expect("json");
    assert_eq!((v["did"].as_str(), v["handle"].as_str()), (Some(BLOCKER), Some("blocker.test")), "{body}");

    // The posts, replies tab (the default) and without replies.
    let feed_uris = |body: &str| -> Vec<String> {
        let v: Value = serde_json::from_str(body).expect("json");
        v["feed"].as_array().expect("feed").iter().filter_map(|i| i["post"]["uri"].as_str().map(str::to_string)).collect()
    };
    let (status, body) = call_to(&url, GET_AUTHOR_FEED, MODERATOR, 3, &json!({"actor": BLOCKER})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("feed", &body);
    let mut got = feed_uris(&body);
    got.sort();
    let mut want = vec![w.root.clone(), w.deeper.clone()];
    want.sort();
    assert_eq!(got, want, "{body}");
    let (status, body) = call_to(&url, GET_AUTHOR_FEED, MODERATOR, 3, &json!({"actor": BLOCKER, "filter": "posts_no_replies", "limit": 10})).await;
    assert_eq!((status, feed_uris(&body)), (200, vec![w.root.clone()]), "{body}");
    // A quote of the blocker's post, in the other's posts: a #viewRecord.
    let (status, body) = call_to(&url, GET_AUTHOR_FEED, MODERATOR, 3, &json!({"actor": "other.test", "filter": "posts_no_replies"})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("quoting feed", &body);
    let v: Value = serde_json::from_str(&body).expect("json");
    let item = v["feed"].as_array().expect("feed").iter().find(|i| i["post"]["uri"] == json!(w.quoting)).expect("quoting post");
    assert_eq!(item["post"]["embed"]["record"]["$type"], json!("app.bsky.embed.record#viewRecord"), "{body}");
    assert_eq!(item["post"]["embed"]["record"]["uri"], json!(w.root), "{body}");

    assert_eq!(fake.calls.load(Ordering::SeqCst), 0, "Farsight is never asked");
    assert_eq!(count(p).await, 0, "reveals are not logged");
    db.drop_db().await;
}

/// A holder reads the followers and follows of accounts past a block as a
/// signed-out reader would: the blocker listed among the other's
/// followers, the blocker's own follows listed, no viewer state of a block,
/// Farsight never asked, nothing logged. A caller who is not a holder is refused.
#[tokio::test]
async fn a_holder_reads_followers_and_follows_past_a_block() {
    let Some(db) = fresh_db("aster_reads_graph").await else {
        return;
    };
    let p = &db.pool;
    world(p).await;
    crate::test_support::graph::follow(p, BLOCKER, OTHER, "3kf1").await;
    let (farsight, fake) = crate::farsight::lookup::tests::engine("").await;
    fake.blockers.lock().expect("blockers").insert(BLOCKER.to_string());
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let url = serve(state(h.clone(), ladder(h, &base), holders_with(&[MODERATOR]), roomy())).await;
    let dids = |body: &str, key: &str| -> (String, Vec<String>) {
        let v: Value = serde_json::from_str(body).expect("json");
        let list = v[key].as_array().expect("list").iter().filter_map(|a| a["did"].as_str().map(str::to_string)).collect();
        (v["subject"]["did"].as_str().unwrap_or_default().to_string(), list)
    };

    let (status, body) = call_to(&url, GET_FOLLOWERS, MODERATOR, 3, &json!({"actor": OTHER})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("followers", &body);
    assert_eq!(dids(&body, "followers"), (OTHER.to_string(), vec![BLOCKER.to_string()]), "{body}");
    let (status, body) = call_to(&url, GET_FOLLOWS, MODERATOR, 3, &json!({"actor": "blocker.test", "limit": 10})).await;
    assert_eq!(status, 200, "{body}");
    no_block_state("follows", &body);
    assert_eq!(dids(&body, "follows"), (BLOCKER.to_string(), vec![OTHER.to_string()]), "{body}");

    for method in [GET_FOLLOWERS, GET_FOLLOWS] {
        let (status, body) = call_to(&url, method, OTHER, 4, &json!({"actor": BLOCKER})).await;
        assert!(status == 403 && body.contains("\"NotPermitted\""), "{method}: {status} {body}");
        let (status, body) = call_to(&url, method, MODERATOR, 3, &json!({"actor": "not an actor"})).await;
        assert!(status == 400 && body.contains("\"InvalidRequest\""), "{method}: {status} {body}");
    }
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0, "Farsight is never asked");
    assert_eq!(count(p).await, 0, "reveals are not logged");
    db.drop_db().await;
}

/// A caller who is not a holder is refused each read, `403 NotPermitted`, before
/// its input is looked at; nothing is logged. No token is `401`.
#[tokio::test]
async fn the_reads_refuse_a_caller_not_a_holder() {
    let Some(db) = fresh_db("aster_reads_refused").await else {
        return;
    };
    let p = &db.pool;
    let w = world(p).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let url = serve(state(h.clone(), ladder(h, &base), holders_with(&[MODERATOR]), roomy())).await;
    for (method, input) in [
        (GET_POST_THREAD, json!({"uri": w.reply})),
        (GET_PROFILE, json!({"actor": BLOCKER})),
        (GET_AUTHOR_FEED, json!({"actor": BLOCKER})),
        (GET_PRIVATE_AUTHOR_FEED, json!({"actor": BLOCKER})),
        (GET_FOLLOWERS, json!({"actor": BLOCKER})),
        (GET_FOLLOWS, json!({"actor": BLOCKER})),
        (GET_PROFILE, json!({"actor": "not an actor"})),
    ] {
        let (status, body) = call_to(&url, method, OTHER, 4, &input).await;
        assert!(status == 403 && body.contains("\"NotPermitted\""), "{method}: {status} {body}");
        let r = reqwest::Client::new().post(format!("{url}/xrpc/{method}")).json(&input).send().await.expect("request");
        assert_eq!(r.status().as_u16(), 401, "{method}");
    }
    assert_eq!(count(p).await, 0);
    db.drop_db().await;
}

/// No answer is logged, bad input included, and a log refusing every write
/// changes no answer. The moderation gate still hides a taken-down post
/// and account.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn the_reads_log_nothing_and_keep_the_moderation_gate() {
    let Some(db) = fresh_db("aster_reads_logged").await else {
        return;
    };
    let p = &db.pool;
    let w = world(p).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let url = serve(state(h.clone(), ladder(h, &base), holders_with(&[MODERATOR]), roomy())).await;
    let ask = |method: &'static str, input: Value| {
        let url = url.clone();
        async move { call_to(&url, method, MODERATOR, 3, &input).await }
    };

    // Bad input: 400.
    let like = format!("at://{OTHER}/app.bsky.feed.like/3klike222222");
    for (method, input) in [
        (GET_POST_THREAD, json!({"uri": like})),
        (GET_POST_THREAD, json!({"uri": w.reply, "depth": 1001})),
        (GET_PROFILE, json!({"actor": "not an actor"})),
        (GET_AUTHOR_FEED, json!({"actor": BLOCKER, "filter": "posts_with_likes"})),
        (GET_AUTHOR_FEED, json!({})),
    ] {
        let (status, body) = ask(method, input.clone()).await;
        assert!(status == 400 && body.contains("\"InvalidRequest\""), "{method} {input}: {status} {body}");
    }
    // A handle nobody has: getProfile's answer.
    let (status, body) = ask(GET_PROFILE, json!({"actor": "nobody.test"})).await;
    assert!(status == 400 && body.contains("Profile not found"), "{status} {body}");

    // The gate: a taken-down reply is left out of its thread; a taken-down
    // anchor is the `not-found` gap; a taken-down account is
    // `AccountTakedown`, for its profile and its posts.
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{}', '!takedown')", w.deeper)).await;
    let (status, body) = ask(GET_POST_THREAD, json!({"uri": w.reply})).await;
    assert!(status == 200 && !body.contains("deeper text") && body.contains("reply text"), "{body}");
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{}', '!takedown')", w.reply)).await;
    let (status, body) = ask(GET_POST_THREAD, json!({"uri": w.reply})).await;
    let v: Value = serde_json::from_str(&body).expect("json");
    assert_eq!(status, 200, "{body}");
    assert_eq!(v["nodes"], json!([{"$type": "app.nearhorizon.threadLens.defs#gapNode", "uri": w.reply, "gap": "not-found"}]), "{body}");
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{BLOCKER}', '!takedown')")).await;
    for method in [GET_PROFILE, GET_AUTHOR_FEED] {
        let (status, body) = ask(method, json!({"actor": BLOCKER})).await;
        assert!(status == 400 && body.contains("\"AccountTakedown\"") && !body.contains("root text"), "{method}: {status} {body}");
    }

    assert_eq!(count(p).await, 0, "reveals are not logged");

    // A log refusing every write changes nothing: each read answers as
    // without it.
    exec(p, "ALTER TABLE aster_views ADD CONSTRAINT refuse_all CHECK (false) NOT VALID").await;
    for (method, input, want) in [
        (GET_POST_THREAD, json!({"uri": w.root}), 200),
        (GET_PROFILE, json!({"actor": OTHER}), 200),
        (GET_AUTHOR_FEED, json!({"actor": OTHER}), 200),
        (GET_PROFILE, json!({"actor": BLOCKER}), 400),
        (GET_AUTHOR_FEED, json!({"actor": "not an actor"}), 400),
    ] {
        let (status, body) = ask(method, input.clone()).await;
        assert_eq!(status, want, "{method} {input}: {body}");
    }
    exec(p, "ALTER TABLE aster_views DROP CONSTRAINT refuse_all").await;
    assert_eq!(count(p).await, 0);
    db.drop_db().await;
}

/// The `aster` rate class is charged by the caller for every read, before
/// the list is read: one bucket across the methods.
#[tokio::test]
async fn the_reads_charge_the_rate_class() {
    let Some(db) = fresh_db("aster_reads_rate").await else {
        return;
    };
    let p = &db.pool;
    let w = world(p).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, read_sets(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let tight = RateLimits::from_config(&RateLimitsConfig { aster: RateClassConfig::new(0.001, 1), ..RateLimitsConfig::default() });
    let url = serve(state(h.clone(), ladder(h, &base), holders_with(&[MODERATOR]), tight)).await;
    assert_eq!(call_to(&url, GET_PROFILE, OTHER, 4, &json!({"actor": BLOCKER})).await.0, 403);
    assert_eq!(call_to(&url, GET_POST_THREAD, OTHER, 4, &json!({"uri": w.reply})).await.0, 429);
    assert_eq!(call_to(&url, GET_AUTHOR_FEED, MODERATOR, 3, &json!({"actor": BLOCKER})).await.0, 200);
    for (method, input) in [(GET_PROFILE, json!({"actor": BLOCKER})), (GET_POST_THREAD, json!({"uri": w.reply})), (GET_AUTHOR_FEED, json!({"actor": BLOCKER}))] {
        assert_eq!(call_to(&url, method, MODERATOR, 3, &input).await.0, 429, "{method}");
    }
    assert_eq!(count(p).await, 0);
    db.drop_db().await;
}
