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

fn song(id: &str, shared: bool) -> Value {
    json!({"id": id, "url": format!("https://music.example/{id}"), "kind": "youtube", "ref": id, "title": "A song", "shared": shared})
}

#[test]
fn values_are_checked() {
    let list = |songs: Vec<Value>| json!({"name": "Mix", "songs": songs});
    assert!(check_value("mix", &list(vec![song("a", true), json!({"id": "b", "url": "http://x.example/b", "kind": "other", "ref": "b", "shared": false})])).is_ok());
    assert!(check_value(PREFS_KEY, &json!({"autoplay": true})).is_ok());
    for bad in [
        json!({"name": "", "songs": []}),
        json!({"name": "x".repeat(MAX_NAME + 1), "songs": []}),
        json!({"name": "Mix"}),
        list(vec![json!({"id": "a", "url": "ftp://x.example/a", "kind": "k", "ref": "a", "shared": true})]),
        list(vec![json!({"id": "a", "url": format!("https://x.example/{}", "a".repeat(MAX_URL)), "kind": "k", "ref": "a", "shared": true})]),
        list(vec![json!({"id": "a", "url": "https://x.example/a", "kind": "k", "ref": "a", "title": "t".repeat(MAX_TITLE + 1), "shared": true})]),
        list(vec![json!({"id": "a", "url": "https://x.example/a", "kind": "k", "ref": "a"})]),
        list((0..=MAX_SONGS).map(|i| song(&i.to_string(), false)).collect()),
    ] {
        assert!(check_value("mix", &bad).is_err(), "{bad}");
    }
    assert!(check_value(PREFS_KEY, &json!({"autoplay": "yes"})).is_err());
    assert!(put_input(json!({"lists": {"bad key": {"value": null, "updatedAt": "2026-11-23T10:00:00Z"}}}).to_string().as_bytes()).is_err());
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

/// Over HTTP: off by default; a member's own lists, merged; another
/// member reads the ticked songs and `autoplay`; blocks, the operator's
/// turn-off and removals hide them; a non-member is refused.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn lists_sync_and_shared_songs() {
    let Some(db) = fresh_db("xrpc_music_http").await else {
        return;
    };
    let p = &db.pool;
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now()), ('{BOB}', 'admin', now())")).await;
    let fetcher = StubFetcher::default();
    for (i, did) in [ALICE, BOB, CAROL].into_iter().enumerate() {
        fetcher.set_key(did, signing_key(u8::try_from(i).expect("small") + 3));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let mut sets = ScopeSets::default();
    sets.members.insert(ALICE.into());
    sets.members.insert(BOB.into());
    let h = hydrator(p, sets);
    let live = h.live().clone();
    let app = AppState {
        hydrator: h,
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
    let call = |i: u8, did: &'static str, method: &'static str, query: String, body: Option<Value>| {
        let token = mint(&signing_key(i + 3), did, &aud, Some(method));
        let client = client.clone();
        let base = base.clone();
        async move {
            let req = match &body {
                Some(b) => client.post(format!("{base}/xrpc/{method}")).json(b),
                None => client.get(format!("{base}/xrpc/{method}{query}")),
            };
            let r = req.header("authorization", format!("Bearer {token}")).send().await.expect("request");
            (r.status().as_u16(), r.json::<Value>().await.unwrap_or(Value::Null))
        }
    };
    let shared_of = |i: u8, who: &'static str| call(i, who, GET_SHARED_SONGS, format!("?actor={ALICE}"), None);

    // Off by default.
    let (status, v) = call(0, ALICE, GET_LISTS, String::new(), None).await;
    assert_eq!((status, v["error"].as_str()), (501, Some("MethodNotImplemented")), "{v}");
    assert_eq!(shared_of(1, BOB).await.0, 501);
    live.update(|v| {
        v.music_sync = true;
        v.music_share = true;
    });

    let put = json!({"lists": {
        "mix": {"value": {"name": "Mix", "songs": [song("s1", true), song("s2", false), song("s3", true)]}, "updatedAt": "2026-11-23T10:00:00Z"},
        "$prefs": {"value": {"autoplay": true}, "updatedAt": "2026-11-23T10:00:00Z"},
    }});
    let (status, v) = call(0, ALICE, PUT_LISTS, String::new(), Some(put)).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["lists"]["mix"]["value"]["name"], "Mix");
    // An older push changes nothing; a deletion tombstones.
    let older = json!({"lists": {"mix": {"value": {"name": "Old", "songs": []}, "updatedAt": "2026-11-23T09:00:00Z"}, "gone": {"value": null, "updatedAt": "2026-11-23T10:00:00Z"}}});
    let (_, v) = call(0, ALICE, PUT_LISTS, String::new(), Some(older)).await;
    assert_eq!(v["lists"]["mix"]["value"]["name"], "Mix");
    assert!(v["lists"].get("gone").is_none());
    let (_, got) = call(0, ALICE, GET_LISTS, String::new(), None).await;
    assert_eq!(got, v);
    // Bob's own lists are empty: Alice's are hers.
    let (_, bobs) = call(1, BOB, GET_LISTS, String::new(), None).await;
    assert_eq!(bobs, json!({"lists": {}}));

    // Bob reads Alice's ticked songs, in order, and her autoplay.
    let (status, v) = shared_of(1, BOB).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["autoplay"], true);
    let ids: Vec<&str> = v["songs"].as_array().expect("songs").iter().map(|s| s["id"].as_str().expect("id")).collect();
    assert_eq!(ids, ["s1", "s3"]);
    assert_eq!(v["songs"][0], json!({"list": "mix", "id": "s1", "url": "https://music.example/s1", "kind": "youtube", "ref": "s1", "title": "A song"}));

    // The operator removes one song, then turns her sharing off.
    assert!(remove_song(p, ALICE, "s1", "op").await.expect("remove"));
    let (_, v) = shared_of(1, BOB).await;
    assert_eq!(v["songs"].as_array().expect("songs").len(), 1);
    assert!(set_sharing(p, ALICE, true, "op").await.expect("off"));
    let none = json!({"actor": ALICE, "autoplay": false, "songs": []});
    assert_eq!(shared_of(1, BOB).await.1, none);
    assert!(set_sharing(p, ALICE, false, "op").await.expect("on"));
    assert_eq!(shared_of(1, BOB).await.1["songs"].as_array().expect("songs").len(), 1);

    // Amp under `list`: a member off the list is refused, its lists kept;
    // an owner off the list shares nothing.
    live.update(|v| v.music_access = MusicAccess::List);
    let (status, v) = call(0, ALICE, GET_LISTS, String::new(), None).await;
    assert_eq!((status, v["error"].as_str()), (403, Some("AmpNotAllowed")), "{v}");
    assert_eq!(shared_of(1, BOB).await.0, 403);
    assert!(grant(p, BOB, "op").await.expect("grant"));
    assert!(!grant(p, BOB, "op").await.expect("again"), "already listed");
    assert_eq!(shared_of(1, BOB).await.1["songs"], json!([]), "Alice is off the list");
    // An ended grant counts for nothing, and an add replaces it.
    exec(p, &format!("INSERT INTO music_access_grants (did, source, granted_by, expires_at) VALUES ('{ALICE}', 'plan', 'plan', now() - interval '1 day')")).await;
    assert_eq!(call(0, ALICE, GET_LISTS, String::new(), None).await.0, 403);
    assert!(grant(p, ALICE, "op").await.expect("renew"));
    let (status, v) = call(0, ALICE, GET_LISTS, String::new(), None).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["lists"]["mix"]["value"]["name"], "Mix", "nothing was deleted");
    assert_eq!(shared_of(1, BOB).await.1["songs"].as_array().expect("songs").len(), 1);
    // `members`: every member, the list besides; `off`: nobody.
    assert!(revoke(p, ALICE).await.expect("revoke"));
    assert!(!revoke(p, ALICE).await.expect("again"));
    live.update(|v| v.music_access = MusicAccess::Members);
    assert_eq!(call(0, ALICE, GET_LISTS, String::new(), None).await.0, 200);
    live.update(|v| v.music_access = MusicAccess::Off);
    assert_eq!(shared_of(1, BOB).await.0, 403, "off ignores the list");
    // A non-member on the list is still no member.
    assert!(grant(p, CAROL, "op").await.expect("grant"));
    live.update(|v| v.music_access = MusicAccess::List);
    assert_eq!(shared_of(2, CAROL).await.1["error"], "NotEnrolled");
    live.update(|v| v.music_access = MusicAccess::Everyone);
    assert_eq!(grants(p).await.expect("grants").iter().map(|g| (g.did.as_str(), g.source.as_str())).collect::<Vec<_>>(), [(BOB, "operator"), (CAROL, "operator")]);

    // Alice blocks Bob: the same answer as no songs.
    crate::test_support::graph::block(p, ALICE, BOB, "3kblockaaaaa2").await;
    assert_eq!(shared_of(1, BOB).await.1, none);

    // Carol is no member.
    let (status, v) = shared_of(2, CAROL).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("NotEnrolled")), "{v}");
    // At most 50 lists.
    let many: serde_json::Map<String, Value> =
        (0..=MAX_LISTS).map(|i| (format!("l{i}"), json!({"value": {"name": "L", "songs": []}, "updatedAt": "2026-11-23T11:00:00Z"}))).collect();
    let (status, v) = call(1, BOB, PUT_LISTS, String::new(), Some(json!({"lists": many}))).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("TooManyLists")), "{v}");
    assert_eq!(call(1, BOB, GET_LISTS, String::new(), None).await.1, json!({"lists": {}}), "nothing written");

    // A purge deletes the lists and the marks.
    remove_song(p, ALICE, "s3", "op").await.expect("remove");
    let mut conn = p.acquire().await.expect("conn");
    forget(&mut conn, ALICE).await.expect("forget");
    for table in ["music_lists", "music_share_off", "music_songs_removed"] {
        let n: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table} WHERE did = $1")).bind(ALICE).fetch_one(&mut *conn).await.expect("n");
        assert_eq!(n, 0, "{table}");
    }
    drop(conn);
    // The purge keeps an Amp grant.
    assert!(grant(p, ALICE, "op").await.expect("grant"));
    let mut conn = p.acquire().await.expect("conn");
    forget(&mut conn, ALICE).await.expect("forget");
    drop(conn);
    assert!(granted(p, ALICE).await.expect("granted"));
    db.drop_db().await;
}

/// Who gets Amp at each level, before the list is read.
#[test]
fn levels_decide_or_leave_it_to_the_list() {
    use MusicAccess::{Everyone, List, Members, Off, SignedIn};
    for member in [true, false] {
        assert_eq!(level_allows(Off, member), Some(false));
        assert_eq!(level_allows(Everyone, member), Some(true));
        assert_eq!(level_allows(SignedIn, member), Some(true));
        assert_eq!(level_allows(List, member), None);
    }
    assert_eq!(level_allows(Members, true), Some(true));
    assert_eq!(level_allows(Members, false), None);
    assert_eq!(MusicAccess::default(), crate::config::DEFAULT_MUSIC_ACCESS);
}
