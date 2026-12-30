use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::aggregations::ScopeSets;
use crate::farsight::lookup::testing::{LIST, engine};
use crate::hydration::testing::{exec, hydrator, hydrator_with_farsight};
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::test_support::fresh_db;
use crate::xrpc::RateLimits;

const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
const DAVE: &str = "did:plc:dddddddddddddddddddddddd";
const OTHER_LIST: &str = "at://did:plc:llllllllllllllllllllllll/app.bsky.graph.list/2";

/// A list source answering from a map, counting its reads.
#[derive(Default)]
struct MapLists {
    views: Mutex<HashMap<String, Value>>,
    reads: AtomicUsize,
}

#[async_trait]
impl ListSource for MapLists {
    async fn fetch(&self, _req: &Requester, uri: &str) -> Option<Value> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.views.lock().expect("views").get(uri).cloned()
    }
}

fn named(uri: &str, name: &str) -> Value {
    json!({"uri": uri, "cid": "bafylist", "name": name, "purpose": MODLIST})
}

#[test]
fn a_list_view_is_read_from_get_record() {
    let body = json!({"uri": LIST, "cid": "bafylist", "value": {"$type": "app.bsky.graph.list", "name": "Bad actors", "purpose": MODLIST, "avatar": {"$type": "blob", "ref": {"$link": "bafyavatar"}, "mimeType": "image/jpeg", "size": 1}}});
    let view = list_view(LIST, &body, Some("https://pds.example.com")).expect("view");
    assert_eq!((&view["uri"], &view["cid"], &view["name"], &view["purpose"]), (&json!(LIST), &json!("bafylist"), &json!("Bad actors"), &json!(MODLIST)));
    assert!(view["avatar"].as_str().is_some_and(|a| a.contains("bafyavatar")), "{view}");
    // No name or purpose: not a list view.
    assert!(list_view(LIST, &json!({"cid": "x", "value": {"name": "n"}}), None).is_none());
    assert!(list_parts("at://did:plc:x/app.bsky.feed.post/1").is_none());
    assert_eq!(unread_list(LIST), json!({"uri": LIST, "cid": "", "name": "", "purpose": MODLIST}));
}

#[test]
fn others_are_one_to_a_hundred_dids_once_each() {
    let ok = others_of(json!({"others": [BOB, CAROL, BOB]}).to_string().as_bytes()).expect("ok");
    assert_eq!(ok, [BOB, CAROL]);
    for bad in [json!({}), json!({"others": []}), json!({"others": ["bob.test"]}), json!({"others": [7]})] {
        assert!(others_of(bad.to_string().as_bytes()).is_err(), "{bad}");
    }
    let many: Vec<String> = (0..101).map(|i| format!("did:plc:{i:0>24}")).collect();
    assert!(others_of(json!({"others": many}).to_string().as_bytes()).is_err());
    assert!(others_of(b"not json").is_err());
}

/// The result's shape for each kind of answer.
#[test]
fn each_answer_becomes_its_result() {
    use crate::farsight::answer::Blocks;
    let views: HashMap<String, Value> = [(LIST.to_string(), named(LIST, "L"))].into_iter().collect();
    let own = format!("at://{ALICE}/app.bsky.graph.block/3kblockaaaaa2");
    let pair = FullPair {
        blocked_by: Blocks { direct: true, lists: vec![LIST.to_string(), OTHER_LIST.to_string()], taken_down: vec![] },
        blocking: Blocks { direct: true, lists: vec![LIST.to_string()], taken_down: vec![] },
        flagged: false,
    };
    let r = result(BOB, ALICE, Some(&Checked::Answered(pair.clone())), Some(&own), &views);
    assert_eq!(
        r,
        json!({
            "did": BOB,
            "blocking": {"direct": own, "lists": [named(LIST, "L")]},
            "blockedBy": {"direct": true, "lists": [named(LIST, "L"), unread_list(OTHER_LIST)]},
        })
    );
    // Clean: the DID alone.
    assert_eq!(result(BOB, ALICE, Some(&Checked::Answered(FullPair::default())), None, &views), json!({"did": BOB}));
    // Flagged: what Farsight named, and partial.
    let flagged = FullPair { flagged: true, ..pair };
    let r = result(BOB, ALICE, Some(&Checked::Answered(flagged)), None, &views);
    assert_eq!((r["partial"].clone(), r["blockedBy"]["direct"].clone()), (json!(true), json!(true)));
    // No answer: nothing asserted but the caller's own record.
    assert_eq!(result(BOB, ALICE, Some(&Checked::Unknown), Some(&own), &views), json!({"did": BOB, "blocking": {"direct": own}, "partial": true}));
    // Farsight not configured: partial; the caller itself is not.
    assert_eq!(result(BOB, ALICE, None, None, &views), json!({"did": BOB, "partial": true}));
    assert_eq!(result(ALICE, ALICE, None, None, &views), json!({"did": ALICE}));
}

/// List views: read once and kept; one that cannot be read is given unread
/// and not asked again for a while; past the per-call cap, unread.
#[tokio::test]
async fn list_views_are_kept_and_never_dropped() {
    let source = Arc::new(MapLists::default());
    source.views.lock().expect("views").insert(LIST.to_string(), named(LIST, "L"));
    let lists = ListViews::new(source.clone());
    let got = lists.views(&Requester::test(), &[LIST.to_string(), OTHER_LIST.to_string(), LIST.to_string()]).await;
    assert_eq!((got[LIST].clone(), got[OTHER_LIST].clone()), (named(LIST, "L"), unread_list(OTHER_LIST)));
    assert_eq!(source.reads.load(Ordering::SeqCst), 2);
    let again = lists.views(&Requester::test(), &[LIST.to_string(), OTHER_LIST.to_string()]).await;
    assert_eq!(again, got);
    assert_eq!(source.reads.load(Ordering::SeqCst), 2, "kept, and the failure remembered");
    let many: Vec<String> = (0..30).map(|i| format!("at://did:plc:llllllllllllllllllllllll/app.bsky.graph.list/x{i}")).collect();
    let got = lists.views(&Requester::test(), &many).await;
    assert_eq!(got.len(), 30);
    assert_eq!(source.reads.load(Ordering::SeqCst), 2 + LIST_FETCHES);
}

async fn serve(state: BlocksState) -> String {
    let app = router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

fn app_state(hydrator: crate::hydration::Hydrator, auth: crate::kryphocron_glue::jwt::JwtVerifier<StubFetcher>) -> AppState {
    AppState {
        hydrator,
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
    }
}

/// The method end to end: a ready member only; both directions with their
/// lists and the caller's own record; a failing Farsight is partial with
/// nothing asserted; with Farsight not configured, every result is partial;
/// `Cache-Control: private, no-store` on every answer.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn the_method_answers_members_with_farsights_word() {
    let Some(db) = fresh_db("xrpc_blocks_check").await else {
        return;
    };
    let p = &db.pool;
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now())")).await;
    crate::test_support::graph::block(p, ALICE, CAROL, "3kblockaaaaa2").await;
    let fetcher = StubFetcher::default();
    for (i, did) in [ALICE, DAVE].into_iter().enumerate() {
        fetcher.set_key(did, signing_key(u8::try_from(i).expect("small") + 3));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let (farsight, fake) = engine("").await;
    // Bob blocks Alice through a list, and directly; Alice blocks Carol
    // through a list too.
    fake.pair_blocks.lock().expect("pairs").insert((ALICE.to_string(), BOB.to_string()));
    fake.direct_in.lock().expect("direct").insert(BOB.to_string());
    fake.blocked_through.lock().expect("through").insert(CAROL.to_string(), vec![OTHER_LIST.to_string()]);
    let source = Arc::new(MapLists::default());
    source.views.lock().expect("views").insert(LIST.to_string(), named(LIST, "L"));
    let lists = ListViews::new(source);
    let mut sets = ScopeSets::default();
    sets.members.insert(ALICE.into());
    let base = serve(BlocksState { app: app_state(hydrator_with_farsight(p, sets.clone(), farsight), auth), lists: lists.clone() }).await;
    let client = reqwest::Client::new();
    let aud = format!("did:web:{AUDIENCE_HOST}");
    let call = |base: String, i: u8, did: &'static str, others: Value| {
        let token = mint(&signing_key(i + 3), did, &aud, Some(BLOCKS_CHECK));
        let client = client.clone();
        async move {
            let r = client
                .post(format!("{base}/xrpc/{BLOCKS_CHECK}"))
                .header("authorization", format!("Bearer {token}"))
                .json(&json!({"others": others}))
                .send()
                .await
                .expect("request");
            let status = r.status().as_u16();
            let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
            (status, cache, r.json::<Value>().await.unwrap_or(Value::Null))
        }
    };

    let (status, cache, v) = call(base.clone(), 0, ALICE, json!([BOB, CAROL, DAVE])).await;
    assert_eq!((status, cache.as_deref()), (200, Some(CACHE_CONTROL)), "{v}");
    assert_eq!(
        v["results"],
        json!([
            {"did": BOB, "blockedBy": {"direct": true, "lists": [named(LIST, "L")]}},
            {"did": CAROL, "blocking": {"direct": format!("at://{ALICE}/app.bsky.graph.block/3kblockaaaaa2"), "lists": [unread_list(OTHER_LIST)]}},
            {"did": DAVE},
        ]),
        "{v}"
    );

    // A non-member is refused, and no token at all is AuthRequired.
    let (status, _, v) = call(base.clone(), 1, DAVE, json!([BOB])).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("NotEnrolled")), "{v}");
    let r = client.post(format!("{base}/xrpc/{BLOCKS_CHECK}")).json(&json!({"others": [BOB]})).send().await.expect("request");
    assert_eq!(r.status().as_u16(), 401);
    // A bad input is InvalidRequest.
    let (status, _, v) = call(base.clone(), 0, ALICE, json!([])).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");

    // Farsight failing: partial, nothing asserted but Alice's own record.
    // (Bob's answer is still held from the first call; Erin is asked anew.)
    *fake.status.lock().expect("status") = 503;
    *fake.error_name.lock().expect("name") = "Overloaded";
    let erin = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
    let (_, _, v) = call(base.clone(), 0, ALICE, json!([erin, BOB])).await;
    assert_eq!(v["results"][0], json!({"did": erin, "partial": true}), "{v}");
    assert_eq!(v["results"][1]["blockedBy"]["direct"], true, "from the 60 s cache: {v}");

    // Farsight not configured: every result is partial.
    let fetcher = StubFetcher::default();
    fetcher.set_key(ALICE, signing_key(3));
    let (auth, _drainer2) = verifier(fetcher, 100, 16);
    let bare = serve(BlocksState { app: app_state(hydrator(p, sets), auth), lists }).await;
    let (status, _, v) = call(bare, 0, ALICE, json!([BOB, CAROL])).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(
        v["results"],
        json!([{"did": BOB, "partial": true}, {"did": CAROL, "blocking": {"direct": format!("at://{ALICE}/app.bsky.graph.block/3kblockaaaaa2")}, "partial": true}]),
        "{v}"
    );
    db.drop_db().await;
}
