//! umbrae-sync §30: hidden replies under any post. Under Umbrae v0.11.0
//! a reply under a public post is refused unless held before the rule;
//! these replies are listed as such ([`World::keep`]).

use std::net::SocketAddr;
use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::group_policy;
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;

use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::takedown::{Removal, withhold};
use super::super::{Umbrae, readers, routes};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const PUBLIC: &str = "did:plc:umbraepublicpppppppppppp";
const POST: &str = "tools.umbrae.post";

fn public_post() -> String {
    format!("at://{PUBLIC}/app.bsky.feed.post/3kpublic")
}

fn kryphocron_post() -> String {
    format!("at://{PUBLIC}/tools.kryphocron.feed.post/3kprivate")
}

/// A time after every plain post's, by minute and second.
fn at(min: u32, sec: u32) -> String {
    format!("2026-11-14T11:{min:02}:{sec:02}.000Z")
}

fn reply(text: &str, parent: &str, cid: &Cid, when: &str) -> Value {
    let r = json!({"uri": parent, "cid": cid.to_string()});
    json!({"$type": POST, "text": text, "createdAt": when, "reply": {"root": r, "parent": r}})
}

/// The group (Alice's; Bob and Erin write, Carol reads), Bob's post `b1`,
/// everyone a ready member; Dave is outside the group.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    b1: String,
    b1c: Cid,
    listed: std::sync::Mutex<Vec<(String, String, String)>>,
}

impl World {
    fn uri(&self, repo: &str, n: u64) -> String {
        self.g.record(repo, POST, &tid(n)).expect("uri").to_string()
    }

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn full(&self) {
        assert_eq!(self.u.sync_one(self.gid, true).await.expect("sync"), Synced::Done);
    }

    async fn replies(&self, viewer: &str, parent: &str, depth: u32) -> Vec<Value> {
        self.u.get_replies(viewer, parent, depth).await.expect("replies")
    }

    /// The top-level reply URIs.
    async fn top(&self, viewer: &str, parent: &str) -> Vec<String> {
        uris(&self.replies(viewer, parent, 6).await)
    }

    /// Put a reply under a public post, listed as held before Umbrae
    /// v0.11.0's rule (`super::super::public_replies`).
    fn keep(&self, repo: &str, n: u64, value: &Value) -> Cid {
        let cid = self.host.put(&self.g, repo, POST, &tid(n), value);
        self.listed.lock().expect("lock").push((self.uri(repo, n), cid.to_string(), repo.to_string()));
        cid
    }

    /// Record the kept replies, then sync.
    async fn sync_kept(&self) {
        let kept: Vec<(String, String, String)> = std::mem::take(&mut *self.listed.lock().expect("lock"));
        for (uri, cid, repo) in kept {
            sqlx::query("INSERT INTO private_umbrae_grandfathered (uri, cid, space_id, repo) VALUES ($1, $2, $3, $4)")
                .bind(uri)
                .bind(cid)
                .bind(self.gid)
                .bind(repo)
                .execute(&self.u.pool)
                .await
                .expect("list");
        }
        self.sync().await;
    }

    async fn count(&self, viewer: &str, parent: &str) -> Option<usize> {
        self.u.reply_counts(viewer, &[parent.to_string()]).await.expect("counts").get(parent).copied()
    }
}

fn uris(nodes: &[Value]) -> Vec<String> {
    nodes.iter().map(|n| n["post"]["uri"].as_str().expect("uri").to_string()).collect()
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let b1c = host.put(&g, BOB, POST, &tid(100), &post("bob one"));
    host.put(&g, ERIN, POST, &tid(90), &post("erin was here"));
    host.put(&g, CAROL, POST, &tid(91), &post("carol was here"));
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    u.sync_one(gid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, ERIN]).await;
    let b1 = g.record(BOB, POST, &tid(100)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, b1, b1c, listed: std::sync::Mutex::default() })
}

async fn exec(pool: &sqlx::PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.expect(sql);
}

/// A hidden reply to a public or a kryphocron post: shown under that URI,
/// nested and oldest first, to group members only; a block or leaving
/// hides it; counts match the top level.
#[tokio::test]
async fn replies_under_public_and_kryphocron_posts() {
    let Some(w) = world("umbrae_replies_public").await else { return };
    let (p, k) = (public_post(), kryphocron_post());
    // Stored verbatim, the same text the parent is asked by.
    w.keep(ERIN, 201, &reply("erin second", &p, &w.b1c, &at(2, 0)));
    w.keep(BOB, 200, &reply("bob first", &p, &w.b1c, &at(1, 0)));
    w.keep(BOB, 210, &reply("to kryphocron", &k, &w.b1c, &at(1, 0)));
    w.sync_kept().await;
    let (r200, r201, r210) = (w.uri(BOB, 200), w.uri(ERIN, 201), w.uri(BOB, 210));
    w.host.put(&w.g, ALICE, POST, &tid(202), &reply("nested", &r200, &w.b1c, &at(3, 0)));
    w.sync().await;
    let r202 = w.uri(ALICE, 202);
    let parent: Option<String> = sqlx::query_scalar("SELECT reply_parent FROM private_space_records WHERE uri = $1").bind(&r200).fetch_one(&w.u.pool).await.expect("p");
    assert_eq!(parent.as_deref(), Some(p.as_str()));
    let parent: Option<String> = sqlx::query_scalar("SELECT reply_parent FROM private_space_records WHERE uri = $1").bind(&r210).fetch_one(&w.u.pool).await.expect("p");
    assert_eq!(parent.as_deref(), Some(k.as_str()));
    // Members, readers included: oldest first, nested.
    for viewer in [ALICE, BOB, CAROL, ERIN] {
        let got = w.replies(viewer, &p, 6).await;
        assert_eq!(uris(&got), vec![r200.clone(), r201.clone()], "{viewer}");
        assert_eq!(got[0]["$type"], "app.nearhorizon.umbrae.defs#threadViewPost");
        assert_eq!(got[0]["post"]["space"], w.g.to_string().as_str());
        assert_eq!(uris(got[0]["replies"].as_array().expect("nested")), vec![r202.clone()]);
        assert_eq!(w.count(viewer, &p).await, Some(2));
        assert_eq!(w.top(viewer, &k).await, vec![r210.clone()]);
        assert_eq!(w.count(viewer, &k).await, Some(1));
    }
    // Depth 1: no nested replies.
    let shallow = w.replies(ALICE, &p, 1).await;
    assert!(shallow.iter().all(|n| n["replies"] == json!([])), "{shallow:?}");
    // Not in the group: nothing, and no count.
    assert!(w.replies(DAVE, &p, 6).await.is_empty() && w.replies(DAVE, &k, 6).await.is_empty());
    assert_eq!((w.count(DAVE, &p).await, w.count(DAVE, &k).await), (None, None));
    // A public post nobody replied to: no count, the same as none.
    assert_eq!(w.count(ALICE, &format!("at://{PUBLIC}/app.bsky.feed.post/3kother")).await, None);
    // Alice blocks Bob: his reply, and the reply under it, go.
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaaa22").await;
    assert_eq!(w.top(ALICE, &p).await, vec![r201.clone()]);
    assert_eq!(w.count(ALICE, &p).await, Some(1));
    assert!(w.top(ALICE, &k).await.is_empty());
    exec(&w.u.pool, "DELETE FROM blocks").await;
    // A collapsed reply (!hide) is left out of the list and the count alike.
    exec(&w.u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{r201}', '!hide')")).await;
    assert_eq!(w.top(ALICE, &p).await, vec![r200.clone()]);
    assert_eq!(w.count(ALICE, &p).await, Some(1));
    exec(&w.u.pool, "DELETE FROM labels").await;
    // Carol leaves the group: nothing for her.
    w.host.delete(&w.g, ALICE, MEMBER_RECORD, &did_to_record_key(CAROL));
    w.full().await;
    assert!(w.top(CAROL, &p).await.is_empty() && w.top(CAROL, &k).await.is_empty());
    assert_eq!(w.count(CAROL, &p).await, None);
    assert_eq!(w.top(ALICE, &p).await, vec![r200.clone(), r201.clone()]);
    w.db.drop_db().await;
}

/// The 100 per node is taken after the allow-list: a read-only member's
/// 100 earlier replies don't push a writer's out; 101 visible give 100.
#[tokio::test]
async fn the_cap_follows_the_allow_list() {
    let Some(w) = world("umbrae_replies_cap").await else { return };
    let p = public_post();
    for n in 0..100u32 {
        w.keep(CAROL, 1000 + u64::from(n), &reply("reader", &p, &w.b1c, &at(0, n % 60)));
    }
    w.keep(BOB, 300, &reply("writer", &p, &w.b1c, &at(5, 0)));
    w.sync_kept().await;
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records WHERE repo = $1 AND checked = 'post' AND reply_parent = $2")
        .bind(CAROL)
        .bind(&p)
        .fetch_one(&w.u.pool)
        .await
        .expect("n");
    assert_eq!(held, 100, "the reader's replies are held, only not listed");
    assert_eq!(w.top(ALICE, &p).await, vec![w.uri(BOB, 300)]);
    assert_eq!(w.count(ALICE, &p).await, Some(1));
    for n in 0..100u32 {
        w.keep(ERIN, 2000 + u64::from(n), &reply("writer", &p, &w.b1c, &at(6, n % 60)));
    }
    w.sync_kept().await;
    let top = w.top(ALICE, &p).await;
    assert_eq!(top.len(), 100);
    assert_eq!(top[0], w.uri(BOB, 300), "oldest first");
    assert_eq!(w.count(ALICE, &p).await, Some(100));
    w.db.drop_db().await;
}

/// A hidden parent: the same replies as `getPostThread`; one the viewer
/// can't see (withheld, blocked) gives `[]` and no count.
#[tokio::test]
async fn hidden_parents() {
    let Some(w) = world("umbrae_replies_hidden").await else { return };
    w.host.put(&w.g, ERIN, POST, &tid(400), &reply("to b1", &w.b1, &w.b1c, &at(1, 0)));
    w.host.put(&w.g, ALICE, POST, &tid(401), &reply("to b1 too", &w.b1, &w.b1c, &at(2, 0)));
    w.sync().await;
    let thread = w.u.thread(ALICE, &w.b1, 6, 80).await.expect("thread").expect("found").0;
    let got = w.replies(ALICE, &w.b1, 6).await;
    assert_eq!(thread["replies"], Value::Array(got.clone()), "getPostThread's replies are the same");
    assert_eq!(uris(&got), vec![w.uri(ERIN, 400), w.uri(ALICE, 401)]);
    let counts = w.u.reply_counts(ALICE, &[w.b1.clone(), public_post()]).await.expect("counts");
    assert_eq!(counts.get(&w.b1).copied(), Some(2));
    assert!(!counts.contains_key(&public_post()));
    // Erin blocks Bob: she can't see b1, so nothing under it, even her own.
    crate::test_support::graph::block(&w.u.pool, ERIN, BOB, "3kblockaaaa23").await;
    assert!(w.replies(ERIN, &w.b1, 6).await.is_empty());
    assert_eq!(w.count(ERIN, &w.b1).await, None);
    exec(&w.u.pool, "DELETE FROM blocks").await;
    assert_eq!(w.count(ERIN, &w.b1).await, Some(2));
    // b1 withheld: [] and no count, for everyone.
    withhold(&w.u.pool, Removal::for_lane(), &w.b1).await.expect("withhold");
    assert!(w.replies(ALICE, &w.b1, 6).await.is_empty());
    assert_eq!(w.count(ALICE, &w.b1).await, None);
    w.db.drop_db().await;
}

/// Over HTTP: the shapes, headers and refusals of both methods, a public
/// quote in a reply hydrated, the non-member answer, and 501 while hidden
/// posts are off.
#[tokio::test]
async fn replies_over_http() {
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    let Some(w) = world("umbrae_replies_http").await else { return };
    let public = crate::hydration::testing::post(&w.u.pool, PUBLIC, "3kpublic", "a public post", None, None).await;
    let mut quoting = reply("quotes it", &public, &w.b1c, &at(1, 0));
    quoting["embed"] = json!({"$type": "app.bsky.embed.record", "record": {"uri": public, "cid": w.b1c.to_string()}});
    w.keep(ERIN, 500, &quoting);
    w.sync_kept().await;
    let r500 = w.uri(ERIN, 500);
    let fetcher = StubFetcher::default();
    fetcher.set_key(BOB, signing_key(3));
    fetcher.set_key(DAVE, signing_key(4));
    let (auth, _drainer) = verifier(fetcher, 10, 4);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
    };
    let state = routes::UmbraeState {
        app: app.clone(),
        umbrae: Arc::clone(&w.u),
        window: Arc::default(),
        floors: crate::config::PrivateReadFloors::default(),
        blobs: Arc::new(tokio::sync::Semaphore::new(1)),
        blob_viewers: Arc::default(),
        readers: readers::Readers::new(None, Vec::new(), None),
    };
    let serve = |hidden: bool| {
        let (state, app) = (state.clone(), app.clone());
        async move {
            let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
            let router = crate::xrpc::router::finalize(routes::router(state, hidden), app, cfg);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
            format!("http://{addr}")
        }
    };
    let call = |base: String, nsid: &'static str, who: &'static str, key: u8, body: Value| async move {
        let token = mint(&signing_key(key), who, &format!("did:web:{AUDIENCE_HOST}"), Some(nsid));
        let r = reqwest::Client::new()
            .post(format!("{base}/xrpc/{nsid}"))
            .header("authorization", format!("Bearer {token}"))
            .header(routes::DIRECT_HEADER, "1")
            .json(&body)
            .send()
            .await
            .expect("request");
        let headers = r.headers().clone();
        (r.status().as_u16(), headers, r.json::<Value>().await.unwrap_or(Value::Null))
    };
    let on = serve(true).await;
    // getReplies: {replies: [threadViewPost]}, the public quote hydrated.
    let (status, headers, body) = call(on.clone(), routes::GET_REPLIES, BOB, 3, json!({"uri": public})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(headers.get("cache-control").and_then(|v| v.to_str().ok()), Some("private, no-store"));
    assert_eq!(headers.get("vary").and_then(|v| v.to_str().ok()), Some("Authorization"));
    let node = &body["replies"][0];
    assert_eq!((node["$type"].as_str(), node["post"]["uri"].as_str()), (Some("app.nearhorizon.umbrae.defs#threadViewPost"), Some(r500.as_str())), "{body}");
    assert_eq!(node["replies"], json!([]));
    assert_eq!(node["post"]["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{node}");
    assert_eq!(body["replies"].as_array().map(Vec::len), Some(1));
    // getReplyCounts: {counts: {uri: n}}, zeros omitted.
    let other = format!("at://{PUBLIC}/app.bsky.feed.post/3kother");
    let (status, headers, counts) = call(on.clone(), routes::GET_REPLY_COUNTS, BOB, 3, json!({"uris": [public, other, w.b1]})).await;
    assert_eq!(status, 200, "{counts}");
    let mut want = serde_json::Map::new();
    want.insert(public.clone(), json!(1));
    assert_eq!(counts, json!({"counts": want}));
    assert_eq!(headers.get("vary").and_then(|v| v.to_str().ok()), Some("Authorization"));
    // Refusals: 400 InvalidRequest.
    let fifty_one: Vec<String> = (0..51).map(|n| format!("at://{PUBLIC}/app.bsky.feed.post/3k{n:03}")).collect();
    for bad in [json!({"uris": []}), json!({"uris": fifty_one}), json!({"uris": ["not a uri"]}), json!({"uris": ["at://alice.test/app.bsky.feed.post/3kx"]}), json!({})] {
        let (status, _, e) = call(on.clone(), routes::GET_REPLY_COUNTS, BOB, 3, bad.clone()).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad} {e}");
    }
    let (status, _, _) = call(on.clone(), routes::GET_REPLY_COUNTS, BOB, 3, json!({"uris": fifty_one[..50].to_vec()})).await;
    assert_eq!(status, 200, "50 is allowed");
    for bad in [
        json!({"uri": public, "depth": 0}),
        json!({"uri": public, "depth": 21}),
        json!({"uri": "at://alice.test/app.bsky.feed.post/3kx"}),
        json!({"uri": format!("at://{PUBLIC}")}),
        json!({"uri": "https://example.com"}),
        json!({}),
    ] {
        let (status, _, e) = call(on.clone(), routes::GET_REPLIES, BOB, 3, bad.clone()).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad} {e}");
    }
    let (status, _, deep) = call(on.clone(), routes::GET_REPLIES, BOB, 3, json!({"uri": public, "depth": 20})).await;
    assert_eq!((status, deep["replies"].as_array().map(Vec::len)), (200, Some(1)));
    // A Prism non-member: the non-member answer.
    sqlx::query("DELETE FROM members WHERE did = $1").bind(DAVE).execute(&w.u.pool).await.expect("unmember");
    for nsid in [routes::GET_REPLIES, routes::GET_REPLY_COUNTS] {
        let (status, _, e) = call(on.clone(), nsid, DAVE, 4, json!({"uri": public, "uris": [public]})).await;
        assert!(status >= 400 && e.get("replies").is_none() && e.get("counts").is_none(), "{nsid}: {status} {e}");
    }
    // Hidden posts off: 501.
    let off = serve(false).await;
    for nsid in [routes::GET_REPLIES, routes::GET_REPLY_COUNTS] {
        let (status, _, e) = call(off.clone(), nsid, BOB, 3, json!({"uri": public, "uris": [public]})).await;
        assert_eq!((status, e["error"].as_str()), (501, Some("MethodNotImplemented")), "{nsid}");
    }
    w.db.drop_db().await;
}
