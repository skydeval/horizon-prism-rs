use std::sync::Arc;

use super::*;
use crate::aggregations::ScopeSets;
use crate::hydration::testing::{exec, hydrator};
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::test_support::fresh_db;
use crate::xrpc::RateLimits;

const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const CAROL: &str = "did:plc:cccccccccccccccccccccccc";

fn at(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).expect("time").with_timezone(&Utc)
}

fn now() -> DateTime<Utc> {
    at("2026-11-23T12:00:00Z")
}

fn entry(value: Option<Value>, when: &str) -> Entry {
    let size = value.as_ref().map_or(0, |v| serde_json::to_vec(v).expect("json").len());
    Entry { value, size, updated_at: at(when) }
}

fn input(v: &Value) -> Result<BTreeMap<String, Entry>, XrpcError> {
    put_input(v.to_string().as_bytes(), now())
}

#[test]
fn names_are_short_and_plain() {
    for ok in ["labelStyles", "music.place", "music.headerAt", "music.navAt", "a", "A-b_c.9", &"k".repeat(64)] {
        assert!(valid_key(ok), "{ok}");
    }
    for bad in ["", &"k".repeat(65), "with space", "slash/x", "colon:x", "é", "emoji😀", "tab\t"] {
        assert!(!valid_key(bad), "{bad}");
    }
}

/// Newest wins per name; an equal or older time keeps the stored entry;
/// a deletion is a tombstone that still orders later puts; names not
/// given are kept.
#[test]
fn the_later_entry_wins_per_name() {
    let mut stored: BTreeMap<String, Entry> = BTreeMap::new();
    stored.insert("labelStyles".into(), entry(Some(json!({"a": 1})), "2026-11-23T10:00:00Z"));
    stored.insert("music.place".into(), entry(Some(json!("top")), "2026-11-23T10:00:00Z"));
    let incoming: BTreeMap<String, Entry> = [
        ("labelStyles".to_string(), entry(Some(json!({"a": 2})), "2026-11-23T11:00:00Z")),
        ("music.place".to_string(), entry(Some(json!("bottom")), "2026-11-23T09:00:00Z")),
        ("music.navAt".to_string(), entry(Some(json!(3)), "2026-11-23T09:00:00Z")),
    ]
    .into_iter()
    .collect();
    let changed = merge(&mut stored, incoming);
    assert_eq!(changed, ["labelStyles", "music.navAt"]);
    assert_eq!(stored["labelStyles"].value, Some(json!({"a": 2})));
    assert_eq!(stored["music.place"].value, Some(json!("top")), "an older push never rolls back");
    // An equal time keeps the stored entry.
    let same = [("labelStyles".to_string(), entry(Some(json!({"a": 3})), "2026-11-23T11:00:00Z"))].into_iter().collect();
    assert!(merge(&mut stored, same).is_empty());
    assert_eq!(stored["labelStyles"].value, Some(json!({"a": 2})));
    // A deletion: a tombstone, left out of the answer, and an older set of
    // the same name after it is ignored; a newer one brings it back.
    let delete = [("music.place".to_string(), entry(None, "2026-11-23T12:00:00Z"))].into_iter().collect();
    assert_eq!(merge(&mut stored, delete), ["music.place"]);
    assert!(stored["music.place"].value.is_none());
    let answer = answer_map(&stored);
    assert!(answer["settings"].get("music.place").is_none(), "{answer}");
    assert_eq!(answer["settings"]["labelStyles"], json!({"value": {"a": 2}, "updatedAt": "2026-11-23T11:00:00Z"}));
    let stale = [("music.place".to_string(), entry(Some(json!("top")), "2026-11-23T11:30:00Z"))].into_iter().collect();
    assert!(merge(&mut stored, stale).is_empty(), "the tombstone orders older puts");
    let fresh = [("music.place".to_string(), entry(Some(json!("left")), "2026-11-23T12:00:01Z"))].into_iter().collect();
    assert_eq!(merge(&mut stored, fresh), ["music.place"]);
    // Deleting a name never held still keeps a tombstone.
    let never = [("music.headerAt".to_string(), entry(None, "2026-11-23T12:00:00Z"))].into_iter().collect();
    assert_eq!(merge(&mut stored, never), ["music.headerAt"]);
    assert_eq!(total(&stored), stored.values().filter_map(|e| e.value.as_ref()).map(|v| serde_json::to_vec(v).expect("j").len()).sum::<usize>());
}

/// The input: shape, names, `updatedAt` and the per-value size.
#[test]
fn the_input_is_checked() {
    let ok = input(&json!({"settings": {"labelStyles": {"value": {"x": [1, 2]}, "updatedAt": "2026-11-23T11:59:00.123Z"}, "music.place": {"value": null, "updatedAt": "2026-11-23T11:00:00Z"}}})).expect("ok");
    assert_eq!(ok["labelStyles"].size, 11);
    assert_eq!(ok["music.place"], entry(None, "2026-11-23T11:00:00Z"));
    let err = |v: Value| input(&v).expect_err("refused").error;
    for bad in [
        json!([]),
        json!({}),
        json!({"settings": []}),
        json!({"settings": {"bad name": {"value": 1, "updatedAt": "2026-11-23T11:00:00Z"}}}),
        json!({"settings": {"a": 1}}),
        json!({"settings": {"a": {"updatedAt": "2026-11-23T11:00:00Z"}}}),
        json!({"settings": {"a": {"value": 1}}}),
        json!({"settings": {"a": {"value": 1, "updatedAt": "yesterday"}}}),
        json!({"settings": {"a": {"value": 1, "updatedAt": 7}}}),
        // More than five minutes ahead.
        json!({"settings": {"a": {"value": 1, "updatedAt": "2026-11-23T12:05:01Z"}}}),
    ] {
        assert_eq!(err(bad.clone()), "InvalidRequest", "{bad}");
    }
    assert!(input(&json!({"settings": {"a": {"value": 1, "updatedAt": "2026-11-23T12:04:59Z"}}})).is_ok(), "under five minutes ahead");
    assert!(input(&json!({"settings": {"a": {"value": 1, "updatedAt": "2026-11-23T13:04:59+01:00"}}})).is_ok(), "an offset is a datetime");
    // Values: exactly 64 KiB serialized passes, one byte over fails.
    let fits = "x".repeat(MAX_VALUE_BYTES - 2);
    assert!(input(&json!({"settings": {"a": {"value": fits, "updatedAt": "2026-11-23T11:00:00Z"}}})).is_ok());
    let over = "x".repeat(MAX_VALUE_BYTES - 1);
    assert_eq!(err(json!({"settings": {"a": {"value": over, "updatedAt": "2026-11-23T11:00:00Z"}}})), "ValueTooLarge");
    // At most 256 names a put.
    let many: Map<String, Value> = (0..=MAX_PUT_KEYS).map(|i| (format!("k{i}"), json!({"value": i, "updatedAt": "2026-11-23T11:00:00Z"}))).collect();
    assert_eq!(err(json!({"settings": many})), "InvalidRequest");
    assert!(put_input(b"not json", now()).is_err());
}

/// Stored: the merge against the table, the total over 256 KiB refused
/// with nothing written, tombstones kept, a non-member refused under the
/// lock.
#[tokio::test]
async fn writes_merge_and_keep_to_the_total() {
    let Some(db) = fresh_db("xrpc_settings_write").await else {
        return;
    };
    let p = &db.pool;
    exec(p, &format!("INSERT INTO members (did, source) VALUES ('{ALICE}', 'admin')")).await;
    let big = |n: usize| json!("y".repeat(n));
    let put = |v: Value| input(&json!({"settings": v})).expect("input");
    // Four values of just under 64 KiB fit; a fifth would be over.
    let near = MAX_VALUE_BYTES - 2;
    let first = put(json!({
        "a": {"value": big(near), "updatedAt": "2026-11-23T10:00:00Z"},
        "b": {"value": big(near), "updatedAt": "2026-11-23T10:00:00Z"},
        "c": {"value": big(near), "updatedAt": "2026-11-23T10:00:00Z"},
        "d": {"value": big(near), "updatedAt": "2026-11-23T10:00:00Z"},
    }));
    assert!(matches!(write(p, ALICE, first).await.expect("write"), Put::Stored(_)));
    let over = put(json!({"e": {"value": big(10), "updatedAt": "2026-11-23T10:00:00Z"}}));
    assert_eq!(write(p, ALICE, over).await.expect("write"), Put::TooLarge);
    assert!(!read(p, ALICE).await.expect("read").contains_key("e"), "nothing written");
    // Deleting one makes room, and the tombstone is a row.
    let swap = put(json!({"a": {"value": null, "updatedAt": "2026-11-23T11:00:00Z"}, "e": {"value": big(10), "updatedAt": "2026-11-23T11:00:00Z"}}));
    let Put::Stored(now_held) = write(p, ALICE, swap).await.expect("write") else { panic!("stored") };
    assert!(now_held["a"].value.is_none() && now_held.contains_key("e"));
    let (deleted, value, size): (bool, Option<Value>, i32) =
        sqlx::query_as("SELECT deleted, value, size FROM client_settings WHERE did = $1 AND key = 'a'").bind(ALICE).fetch_one(p).await.expect("row");
    assert_eq!((deleted, value, size), (true, None, 0));
    // An older push of the deleted name changes nothing in the table.
    let stale = put(json!({"a": {"value": 1, "updatedAt": "2026-11-23T10:30:00Z"}}));
    let Put::Stored(after) = write(p, ALICE, stale).await.expect("write") else { panic!("stored") };
    assert!(after["a"].value.is_none());
    assert!(read(p, ALICE).await.expect("read")["a"].value.is_none());
    // No members row: refused, nothing written.
    let carol = put(json!({"x": {"value": 1, "updatedAt": "2026-11-23T10:00:00Z"}}));
    assert_eq!(write(p, CAROL, carol).await.expect("write"), Put::NotMember);
    assert!(read(p, CAROL).await.expect("read").is_empty());
    db.drop_db().await;
}

async fn serve(app: AppState) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let routes = router(app);
    tokio::spawn(async move {
        axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Over HTTP: each account reads and writes only its own map, by service
/// JWT; a member is served ready or not; a non-member `NotEnrolled`; no
/// token `401`; every answer `private, no-store`; put answers the merged
/// map, and an out-of-order push leaves the newer value.
#[tokio::test]
async fn only_the_member_itself_reads_and_writes_its_settings() {
    let Some(db) = fresh_db("xrpc_settings_http").await else {
        return;
    };
    let p = &db.pool;
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now())")).await;
    // Bob is a member whose indexing is not ready: still served.
    exec(p, &format!("INSERT INTO members (did, source) VALUES ('{BOB}', 'admin')")).await;
    let fetcher = StubFetcher::default();
    for (i, did) in [ALICE, BOB, CAROL].into_iter().enumerate() {
        fetcher.set_key(did, signing_key(u8::try_from(i).expect("small") + 3));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let mut sets = ScopeSets::default();
    sets.members.insert(ALICE.into());
    sets.members.insert(BOB.into());
    let app = AppState {
        hydrator: hydrator(p, sets),
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
    };
    let base = serve(app).await;
    let client = reqwest::Client::new();
    let aud = format!("did:web:{AUDIENCE_HOST}");
    let call = |i: u8, did: &'static str, body: Option<Value>| {
        let method = if body.is_some() { PUT_SETTINGS } else { GET_SETTINGS };
        let token = mint(&signing_key(i + 3), did, &aud, Some(method));
        let client = client.clone();
        let base = base.clone();
        async move {
            let req = match &body {
                Some(b) => client.post(format!("{base}/xrpc/{method}")).json(b),
                None => client.get(format!("{base}/xrpc/{method}")),
            };
            let r = req.header("authorization", format!("Bearer {token}")).send().await.expect("request");
            let status = r.status().as_u16();
            let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
            (status, cache, r.json::<Value>().await.unwrap_or(Value::Null))
        }
    };

    let (status, cache, v) = call(0, ALICE, None).await;
    assert_eq!((status, cache.as_deref(), &v), (200, Some(CACHE_CONTROL), &json!({"settings": {}})));
    let (status, cache, v) = call(0, ALICE, Some(json!({"settings": {
        "labelStyles": {"value": {"spoiler": "blur"}, "updatedAt": "2026-11-23T10:00:00.000Z"},
        "music.place": {"value": "header", "updatedAt": "2026-11-23T10:00:00.000Z"},
    }}))).await;
    assert_eq!((status, cache.as_deref()), (200, Some(CACHE_CONTROL)), "{v}");
    assert_eq!(v["settings"]["music.place"], json!({"value": "header", "updatedAt": "2026-11-23T10:00:00Z"}));
    // A partial put: an older push of one name, a newer one of another, a
    // deletion; the answer is the merged map.
    let (status, _, v) = call(0, ALICE, Some(json!({"settings": {
        "labelStyles": {"value": {"spoiler": "hide"}, "updatedAt": "2026-11-23T09:00:00Z"},
        "music.navAt": {"value": 2, "updatedAt": "2026-11-23T10:05:00Z"},
        "music.place": {"value": null, "updatedAt": "2026-11-23T10:06:00Z"},
    }}))).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(
        v,
        json!({"settings": {
            "labelStyles": {"value": {"spoiler": "blur"}, "updatedAt": "2026-11-23T10:00:00Z"},
            "music.navAt": {"value": 2, "updatedAt": "2026-11-23T10:05:00Z"},
        }})
    );
    let (_, _, again) = call(0, ALICE, None).await;
    assert_eq!(again, v, "get answers what put did");

    // Bob, a member not ready yet, has his own, empty map.
    let (status, _, v) = call(1, BOB, None).await;
    assert_eq!((status, &v), (200, &json!({"settings": {}})));
    let (status, _, v) = call(1, BOB, Some(json!({"settings": {"labelStyles": {"value": 1, "updatedAt": "2026-11-23T10:00:00Z"}}}))).await;
    assert_eq!((status, &v["settings"]["labelStyles"]["value"]), (200, &json!(1)));
    let (_, _, v) = call(0, ALICE, None).await;
    assert_eq!(v["settings"]["labelStyles"]["value"], json!({"spoiler": "blur"}), "Bob's write is his own");

    // Carol is no member: NotEnrolled for both.
    let (status, _, v) = call(2, CAROL, None).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("NotEnrolled")), "{v}");
    let (status, _, v) = call(2, CAROL, Some(json!({"settings": {}}))).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("NotEnrolled")), "{v}");
    // No token: 401. A token minted for the other method: refused.
    let r = client.get(format!("{base}/xrpc/{GET_SETTINGS}")).send().await.expect("request");
    assert_eq!(r.status().as_u16(), 401);
    let wrong = mint(&signing_key(3), ALICE, &aud, Some(PUT_SETTINGS));
    let r = client.get(format!("{base}/xrpc/{GET_SETTINGS}")).header("authorization", format!("Bearer {wrong}")).send().await.expect("request");
    assert_eq!(r.status().as_u16(), 401, "lxm is the method");
    // A bad put, dated ahead of the clock: the error, nothing written.
    let ahead = (Utc::now() + chrono::Duration::days(30)).to_rfc3339();
    let (status, _, v) = call(0, ALICE, Some(json!({"settings": {"x": {"value": 1, "updatedAt": ahead}}}))).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    let (_, _, v) = call(0, ALICE, None).await;
    assert!(v["settings"].get("x").is_none());
    db.drop_db().await;
}

/// getMembership lists the feature, last, whatever else is on.
#[test]
fn the_feature_is_listed_last() {
    use crate::xrpc::handlers::membership::{FEATURE_CLIENT_SETTINGS, MembershipSettings};
    let features = MembershipSettings::default().features();
    assert_eq!(features.last(), Some(&FEATURE_CLIENT_SETTINGS));
    assert_eq!(FEATURE_CLIENT_SETTINGS, "client.settings");
}
