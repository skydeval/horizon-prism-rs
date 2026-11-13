//! `app.nearhorizon.aster.getPost` end to end: who is served, what a
//! listed caller is shown, and what is logged.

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

use super::{AsterState, GET_POST, embedded_uris, router};
use crate::admin::settings::LiveSettings;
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
/// Blocked by the moderator.
const BLOCKED: &str = "did:plc:exampleblockedaaaaaaaaaa";
/// On a list the moderator blocks with.
const LISTED: &str = "did:plc:examplelistedaaaaaaaaaaa";
/// Only an upstream AppView has this author's posts.
const REMOTE: &str = "did:plc:exampleremoteaaaaaaaaaaa";

fn at(did: &str, rkey: &str) -> String {
    format!("at://{did}/app.bsky.feed.post/{rkey}")
}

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

fn ladder(hydrator: Hydrator, base: &str) -> Ladder {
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
fn state(h: Hydrator, l: Ladder, live: LiveSettings, limits: RateLimits) -> AsterState {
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
            membership: Default::default(),
        },
        ladder: l,
        live,
    }
}

fn roomy() -> RateLimits {
    RateLimits::from_config(&RateLimitsConfig { aster: RateClassConfig::new(1000.0, 1000), ..RateLimitsConfig::default() })
}

async fn serve(state: AsterState) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router(state).into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Status and body of one call by `caller` (signing key `key`).
async fn call(base: &str, caller: &str, key: u8, body: &Value) -> (u16, String) {
    let token = mint(&signing_key(key), caller, &format!("did:web:{AUDIENCE_HOST}"), Some(GET_POST));
    let r = reqwest::Client::new()
        .post(format!("{base}/xrpc/{GET_POST}"))
        .header("authorization", format!("Bearer {token}"))
        .json(body)
        .send()
        .await
        .expect("request");
    (r.status().as_u16(), r.text().await.expect("body"))
}

type Row = (String, String, Option<String>, String, Option<String>, Vec<String>);

async fn rows(p: &PgPool) -> Vec<Row> {
    sqlx::query_as("SELECT viewer_did, subject_uri, author_did, outcome, subject_cid, embedded_uris FROM aster_views ORDER BY id").fetch_all(p).await.expect("rows")
}

async fn count(p: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM aster_views").fetch_one(p).await.expect("count")
}

fn live_with(dids: &[&str]) -> LiveSettings {
    let live = LiveSettings::default();
    live.update(|v| v.aster_moderators = dids.iter().map(|d| (*d).to_string()).collect());
    live
}

/// Only a listed caller is served, and it need not be a member: a caller
/// not listed, and every caller while the list is empty, is `403
/// NotPermitted`, rate-limited first and never logged. A change of the
/// list applies to the next call.
#[tokio::test]
async fn only_listed_callers_are_served() {
    let Some(db) = fresh_db("aster_listed").await else {
        return;
    };
    let p = &db.pool;
    actor(p, OTHER, "other.test", "Other").await;
    let target = post(p, OTHER, "3kexample222", "a post", None, None).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, ScopeSets::default(), farsight);
    let upstream = Arc::new(Upstream::default());
    let base = fake_upstream(Arc::clone(&upstream)).await;
    let live = live_with(&[]);
    let url = serve(state(h.clone(), ladder(h.clone(), &base), live.clone(), roomy())).await;
    let input = json!({"uri": target});

    // The list empty: nobody, the would-be moderator included.
    for (caller, key) in [(MODERATOR, 3), (OTHER, 4)] {
        let (status, body) = call(&url, caller, key, &input).await;
        assert!(status == 403 && body.contains("\"NotPermitted\""), "{caller}: {status} {body}");
    }
    // Listed: served at once, and not a member of this AppView.
    live.update(|v| v.aster_moderators = vec![MODERATOR.to_string()]);
    let members: i64 = sqlx::query_scalar("SELECT count(*) FROM members").fetch_one(p).await.expect("members");
    assert_eq!(members, 0);
    let (status, body) = call(&url, MODERATOR, 3, &input).await;
    assert_eq!(status, 200, "{body}");
    let v: Value = serde_json::from_str(&body).expect("json");
    assert_eq!((v["node"]["$type"].as_str(), v["node"]["uri"].as_str()), (Some("app.nearhorizon.threadLens.defs#postNode"), Some(target.as_str())), "{body}");
    assert_eq!(v["node"]["post"]["record"]["text"], json!("a post"), "{body}");
    // Anyone else is still refused, whatever the URI.
    let (status, _) = call(&url, OTHER, 4, &input).await;
    assert_eq!(status, 403);
    let (status, _) = call(&url, OTHER, 4, &json!({"uri": "nonsense"})).await;
    assert_eq!(status, 403, "a caller not listed never reaches the URI check");
    // No token: 401.
    let r = reqwest::Client::new().post(format!("{url}/xrpc/{GET_POST}")).json(&input).send().await.expect("request");
    assert_eq!(r.status().as_u16(), 401);
    // Removed: refused on the next call.
    live.update(|v| v.aster_moderators.clear());
    let (status, _) = call(&url, MODERATOR, 3, &input).await;
    assert_eq!(status, 403);
    // One row: the call served. Refusals are not stored.
    let logged = rows(p).await;
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!((logged[0].0.as_str(), logged[0].3.as_str()), (MODERATOR, "shown"));

    // The rate class is charged before the list is read: a caller not
    // listed is limited too.
    let tight = RateLimits::from_config(&RateLimitsConfig { aster: RateClassConfig::new(0.001, 1), ..RateLimitsConfig::default() });
    let url = serve(state(h.clone(), ladder(h, &base), live_with(&[MODERATOR]), tight)).await;
    assert_eq!(call(&url, OTHER, 4, &input).await.0, 403);
    assert_eq!(call(&url, OTHER, 4, &input).await.0, 429);
    assert_eq!(call(&url, MODERATOR, 3, &input).await.0, 200);
    assert_eq!(call(&url, MODERATOR, 3, &input).await.0, 429);
    db.drop_db().await;
}

/// A revealed post is shown as a signed-out reader sees it, whichever way
/// a block runs and whether it comes through a list, for a local post and
/// one only an upstream AppView has: no viewer state, and a quote by an
/// account that blocks the moderator is a `#viewRecord`, logged in
/// `embedded_uris`. Farsight is never asked.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_revealed_post_carries_no_block_state() {
    let Some(db) = fresh_db("aster_blocks").await else {
        return;
    };
    let p = &db.pool;
    for (did, handle) in [(MODERATOR, "moderator.test"), (BLOCKER, "blocker.test"), (BLOCKED, "blocked.test"), (LISTED, "listed.test")] {
        actor(p, did, handle, handle).await;
    }
    // The moderator is a ready member here too: its own blocks are all
    // stored, and still play no part.
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{MODERATOR}', 'admin', now())")).await;
    let quoted = post(p, BLOCKER, "3kquoted2222", "quoted text", None, None).await;
    let by_blocker = post_record(
        p,
        BLOCKER,
        "3kblocker222",
        &json!({"$type": "app.bsky.feed.post", "text": "blocker text", "createdAt": "2026-09-26T12:00:00.000Z",
                "embed": {"$type": "app.bsky.embed.record", "record": {"uri": quoted, "cid": "bafy3kquoted2222"}}}),
    )
    .await;
    let by_blocked = post(p, BLOCKED, "3kblocked222", "blocked text", None, None).await;
    let by_listed = post(p, LISTED, "3klisted2222", "listed text", None, None).await;
    crate::test_support::graph::block(p, BLOCKER, MODERATOR, "3kb1").await;
    crate::test_support::graph::block(p, MODERATOR, BLOCKED, "3kb2").await;
    // The moderator list-blocks a moderation list holding LISTED.
    let owner = "did:plc:exampleowneraaaaaaaaaaaa";
    let list = format!("at://{owner}/app.bsky.graph.list/3kl1");
    exec(p, &format!("INSERT INTO subscribed_lists (list_uri, owner_did, state, purpose) VALUES ('{list}', '{owner}', 'active', 'app.bsky.graph.defs#modlist')")).await;
    exec(p, &format!("INSERT INTO subscribed_list_items (uri, list_uri, owner_did, rkey, cid, rev, subject_did) VALUES ('at://{owner}/app.bsky.graph.listitem/3ki1', '{list}', '{owner}', '3ki1', 'c', '3k', '{LISTED}')")).await;
    exec(p, &format!("INSERT INTO list_references (member_did, list_uri, source, admitted, effective) VALUES ('{MODERATOR}', '{list}', 'block', true, true)")).await;
    // Farsight would say the remote author and the blocker block the
    // moderator. Upstreams are asked with no identity, so their views
    // carry no viewer state of their own.
    let (farsight, fake) = crate::farsight::lookup::tests::engine("").await;
    fake.blockers.lock().expect("blockers").insert(REMOTE.to_string());
    fake.blockers.lock().expect("blockers").insert(BLOCKER.to_string());
    let h = hydrator_with_farsight(p, ScopeSets::default(), farsight);
    // The remote author's post, quoting the blocker's: only upstream.
    let upstream = Arc::new(Upstream::default());
    let remote = at(REMOTE, "3kremote2222");
    let quote_view = json!({"$type": "app.bsky.embed.record#viewRecord", "uri": quoted, "cid": "bafy3kquoted2222",
        "author": {"did": BLOCKER, "handle": "blocker.test", "viewer": {}},
        "value": {"$type": "app.bsky.feed.post", "text": "quoted text", "createdAt": "2026-09-26T12:00:00.000Z"}, "indexedAt": "2026-09-26T12:00:00.000Z"});
    upstream.posts.lock().expect("posts").insert(
        remote.clone(),
        json!({"$type": "app.bsky.feed.defs#postView", "uri": remote, "cid": "bafyremote",
            "author": {"did": REMOTE, "handle": "remote.test", "viewer": {}, "labels": []},
            "record": {"$type": "app.bsky.feed.post", "text": "remote text", "createdAt": "2026-09-26T12:00:00.000Z",
                       "embed": {"$type": "app.bsky.embed.record", "record": {"uri": quoted, "cid": "bafy3kquoted2222"}}},
            "embed": {"$type": "app.bsky.embed.record#view", "record": quote_view},
            "indexedAt": "2026-09-26T12:00:00.000Z", "viewer": {}, "replyCount": 0, "labels": []}),
    );
    let base = fake_upstream(Arc::clone(&upstream)).await;
    let url = serve(state(h.clone(), ladder(h, &base), live_with(&[MODERATOR]), roomy())).await;

    for (uri, text) in [(&by_blocker, "blocker text"), (&by_blocked, "blocked text"), (&by_listed, "listed text"), (&remote, "remote text")] {
        let (status, body) = call(&url, MODERATOR, 3, &json!({"uri": uri})).await;
        assert_eq!(status, 200, "{uri}: {body}");
        let v: Value = serde_json::from_str(&body).expect("json");
        let node = &v["node"];
        assert_eq!(node["$type"], json!("app.nearhorizon.threadLens.defs#postNode"), "{uri}: {body}");
        assert_eq!(node["post"]["record"]["text"], json!(text), "{uri}: {body}");
        // A signed-out reader's viewer state: `blockedBy` false and
        // nothing else of a block.
        for field in ["\"blocking\"", "\"blockedBy\":true", "\"blockingByList\"", "#viewBlocked", "\"following\"", "\"like\""] {
            assert!(!body.contains(field), "{uri}: {field} in {body}");
        }
        assert_eq!(node["post"]["author"]["viewer"], json!({"muted": false, "blockedBy": false}), "{uri}: {body}");
        if *uri == by_blocker || *uri == remote {
            assert_eq!(node["post"]["embed"]["record"]["$type"], json!("app.bsky.embed.record#viewRecord"), "{uri}: {body}");
            assert_eq!(node["post"]["embed"]["record"]["uri"], json!(quoted), "{uri}: {body}");
        }
    }
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0, "Farsight is never asked");
    let logged = rows(p).await;
    let outcomes: Vec<&str> = logged.iter().map(|r| r.3.as_str()).collect();
    assert_eq!(outcomes, ["shown"; 4]);
    assert_eq!(logged[0].5, std::slice::from_ref(&quoted));
    assert_eq!(logged[1].5, Vec::<String>::new());
    assert_eq!(logged[3].5, std::slice::from_ref(&quoted));
    assert_eq!((logged[3].2.as_deref(), logged[3].4.as_deref()), (Some(REMOTE), Some("bafyremote")));
    assert_eq!(logged[0].4.as_deref(), Some("bafy3kblocker222"));
    db.drop_db().await;
}

/// Each answer to a listed caller is logged with its outcome before it is
/// sent: the moderation gate (`withheld`, answered `not-found`), a bad URI
/// (`400`, `author_did` null), a tombstone, a post nobody has, upstreams
/// down, and stripped content. A log that cannot be written is `503` with
/// no content.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn every_outcome_is_logged_first() {
    let Some(db) = fresh_db("aster_outcomes").await else {
        return;
    };
    let p = &db.pool;
    actor(p, OTHER, "other.test", "Other").await;
    let taken = post(p, OTHER, "3ktaken22222", "taken text", None, None).await;
    let hidden = post(p, OTHER, "3khidden2222", "hidden text", None, None).await;
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{taken}', '!takedown'), ('{hidden}', '!hide')")).await;
    let deleted = at(OTHER, "3kdeleted222");
    crate::test_support::posts::tombstone(p, &deleted, "3kaaaaaaaaaa2").await;
    let missing = at(REMOTE, "3kmissing222");
    let stripped = at(REMOTE, "3kstripped22");
    let upstream = Arc::new(Upstream::default());
    upstream.posts.lock().expect("posts").insert(
        stripped.clone(),
        json!({"$type": "app.bsky.feed.defs#postView", "uri": stripped, "cid": "bafystripped",
            "author": {"did": REMOTE, "handle": "remote.test", "viewer": {}, "labels": []},
            "record": {"$type": "app.bsky.feed.post", "text": "stripped text", "createdAt": "2026-09-26T12:00:00.000Z"},
            "indexedAt": "2026-09-26T12:00:00.000Z", "viewer": {},
            "labels": [{"src": "did:plc:exampleupstreamlabeler", "uri": stripped, "val": "!takedown", "cts": "2026-09-26T00:00:00Z"}]}),
    );
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, ScopeSets::default(), farsight);
    let base = fake_upstream(Arc::clone(&upstream)).await;
    let url = serve(state(h.clone(), ladder(h, &base), live_with(&[MODERATOR]), roomy())).await;

    let gap = |body: &str| -> Option<String> {
        let v: Value = serde_json::from_str(body).ok()?;
        (v["node"]["$type"] == json!("app.nearhorizon.threadLens.defs#gapNode")).then(|| v["node"]["gap"].as_str().unwrap_or_default().to_string())
    };
    for (uri, want) in [(&taken, "not-found"), (&hidden, "not-found"), (&deleted, "deleted"), (&missing, "not-found"), (&stripped, "content-stripped")] {
        let (status, body) = call(&url, MODERATOR, 3, &json!({"uri": uri})).await;
        assert_eq!((status, gap(&body).as_deref()), (200, Some(want)), "{uri}: {body}");
        for leaked in ["taken text", "hidden text", "stripped text"] {
            assert!(!body.contains(leaked), "{leaked} in {body}");
        }
    }
    upstream.status.store(503, Ordering::SeqCst);
    let down = at(REMOTE, "3kdown222222");
    let (status, body) = call(&url, MODERATOR, 3, &json!({"uri": down})).await;
    assert_eq!((status, gap(&body).as_deref()), (200, Some("upstream-unavailable")), "{body}");
    upstream.status.store(200, Ordering::SeqCst);
    // Bad URIs: 400, logged with the URI as given.
    let like = format!("at://{OTHER}/app.bsky.feed.like/3klike222222");
    for bad in [json!({"uri": "not a uri"}), json!({"uri": like}), json!({"uri": "at://other.test/app.bsky.feed.post/3kexample222"}), json!({})] {
        let (status, body) = call(&url, MODERATOR, 3, &bad).await;
        assert!(status == 400 && body.contains("\"InvalidRequest\""), "{bad}: {status} {body}");
    }
    let logged = rows(p).await;
    let got: Vec<(&str, Option<&str>, &str)> = logged.iter().map(|r| (r.1.as_str(), r.2.as_deref(), r.3.as_str())).collect();
    assert_eq!(
        got,
        [
            (taken.as_str(), Some(OTHER), "withheld"),
            (hidden.as_str(), Some(OTHER), "withheld"),
            (deleted.as_str(), Some(OTHER), "deleted"),
            (missing.as_str(), Some(REMOTE), "not-found"),
            (stripped.as_str(), Some(REMOTE), "content-stripped"),
            (down.as_str(), Some(REMOTE), "upstream-unavailable"),
            ("not a uri", None, "invalid"),
            (like.as_str(), Some(OTHER), "invalid"),
            ("at://other.test/app.bsky.feed.post/3kexample222", None, "invalid"),
            ("", None, "invalid"),
        ]
    );
    assert!(logged.iter().all(|r| r.0 == MODERATOR && r.4.is_none() && r.5.is_empty()));

    // No log, no answer: a post that would be shown, a gap and a bad URI
    // are each 503 with no content.
    let shown = post(p, OTHER, "3kshown22222", "shown text", None, None).await;
    exec(p, "ALTER TABLE aster_views ADD CONSTRAINT refuse_all CHECK (false) NOT VALID").await;
    for input in [json!({"uri": shown}), json!({"uri": taken}), json!({"uri": "nonsense"})] {
        let (status, body) = call(&url, MODERATOR, 3, &input).await;
        assert_eq!(status, 503, "{input}: {body}");
        assert!(!body.contains("shown text") && !body.contains("\"node\""), "{body}");
    }
    exec(p, "ALTER TABLE aster_views DROP CONSTRAINT refuse_all").await;
    assert_eq!(count(p).await, 10);
    db.drop_db().await;
}

/// The URIs a view embeds: a quote, a record with media, nested quotes;
/// not a list or a feed, never twice.
#[test]
fn embedded_uris_are_the_posts_a_view_embeds() {
    let q1 = "at://did:plc:exampleaaaaaaaaaaaaaaaaa/app.bsky.feed.post/3kq1";
    let q2 = "at://did:plc:exampleaaaaaaaaaaaaaaaaa/app.bsky.feed.post/3kq2";
    let list = "at://did:plc:exampleaaaaaaaaaaaaaaaaa/app.bsky.graph.list/3kl";
    let quote = json!({"embed": {"$type": "app.bsky.embed.record#view", "record": {"$type": "app.bsky.embed.record#viewRecord", "uri": q1,
        "embeds": [{"$type": "app.bsky.embed.record#view", "record": {"$type": "app.bsky.embed.record#viewRecord", "uri": q2}}]}}});
    assert_eq!(embedded_uris(&quote), [q1, q2]);
    let media = json!({"embed": {"$type": "app.bsky.embed.recordWithMedia#view", "media": {}, "record": {"record": {"$type": "app.bsky.embed.record#viewBlocked", "uri": q1}}}});
    assert_eq!(embedded_uris(&media), [q1]);
    let not_post = json!({"embed": {"$type": "app.bsky.embed.record#view", "record": {"$type": "app.bsky.graph.defs#listView", "uri": list}}});
    assert!(embedded_uris(&not_post).is_empty());
    assert!(embedded_uris(&json!({})).is_empty());
}

/// With a label service, its Reveal holders are the moderators:
/// `aster.moderators` is not read, nobody is served before the first
/// read, a holder is served and anyone else refused.
#[tokio::test]
async fn the_label_services_holders_decide() {
    use super::holders::{Kept, RevealHolders};

    let Some(db) = fresh_db("aster_holders_decide").await else {
        return;
    };
    let p = &db.pool;
    actor(p, OTHER, "other.test", "Other").await;
    let target = post(p, OTHER, "3kexample333", "a post", None, None).await;
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let h = hydrator_with_farsight(p, ScopeSets::default(), farsight);
    let base = fake_upstream(Arc::new(Upstream::default())).await;
    let service = "did:web:cairn.example";
    let input = json!({"uri": target});
    // Both listed in `aster.moderators`; nothing read yet: nobody.
    let mut unread = state(h.clone(), ladder(h.clone(), &base), live_with(&[MODERATOR, OTHER]), roomy());
    unread.app.membership.aster_holders = RevealHolders::new(Some(service), None);
    let url = serve(unread).await;
    for (caller, key) in [(MODERATOR, 3), (OTHER, 4)] {
        let (status, body) = call(&url, caller, key, &input).await;
        assert!(status == 403 && body.contains("\"NotPermitted\""), "{caller}: {status} {body}");
    }
    // Read: only the holder, the list ignored.
    let kept: Kept = serde_json::from_value(json!({"service": service, "holders": [OTHER], "fetchedAt": "2026-11-12T10:00:00Z", "outcome": "ok"})).expect("kept");
    let mut read = state(h.clone(), ladder(h.clone(), &base), live_with(&[MODERATOR]), roomy());
    read.app.membership.aster_holders = RevealHolders::new(Some(service), Some(kept));
    let url = serve(read).await;
    assert_eq!(call(&url, MODERATOR, 3, &input).await.0, 403, "listed, not a holder");
    let (status, body) = call(&url, OTHER, 4, &input).await;
    assert_eq!(status, 200, "{body}");
    let logged = rows(p).await;
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].0, OTHER);
    db.drop_db().await;
}
