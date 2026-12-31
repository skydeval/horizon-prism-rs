//! The moderation methods' record reads over HTTP: `getRecordVersions` for
//! kryphocron posts and stored public records, `listKryphocronPosts`, their
//! refusals before any lookup, `degraded`, and their routing.

use std::sync::atomic::Ordering;

use base64::Engine;

use super::*;
use crate::private_tier::moderation::{FILTERS_FOR_TESTS, GET_RECORD_VERSIONS, LIST_KRYPHOCRON_POSTS, ListCursor, listing_for_tests};
use crate::xrpc::handlers::membership::MembershipSettings;
use crate::xrpc::handlers::moderation::CACHE_CONTROL;

/// The moderation service: repo key seed 20, label key seed 21.
const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
/// A kryphocron service, with the same two keys.
const KRYPHO: &str = "did:plc:kkkkkkkkkkkkkkkkkkkkkkkk";

fn fetcher() -> StubFetcher {
    let fetcher = StubFetcher::default();
    for did in [SERVICE, KRYPHO] {
        fetcher.set_key(did, signing_key(20));
        fetcher.set_label_key(did, signing_key(21));
    }
    fetcher
}

fn aud() -> String {
    format!("did:web:{AUDIENCE_HOST}")
}

/// A labeler-form token from `iss` for `lxm`.
fn token(iss: &str, lxm: &str) -> String {
    mint(&signing_key(21), &format!("{iss}#atproto_labeler"), &aud(), Some(lxm))
}

/// The fixture's app as the moderation service sees it: its own verifier,
/// `SERVICE` in `moderation.services` and `KRYPHO` in
/// `moderation.kryphocron_services`.
fn moderation_app(f: &Fixture, fetcher: StubFetcher) -> (AppState, impl Sized + use<>) {
    let (auth, drainer) = verifier(fetcher, 100, 16);
    let mut app = f.app.clone();
    app.auth = Arc::new(auth);
    app.limits = roomy_limits();
    app.membership = MembershipSettings::default().with_moderation_services(&[SERVICE.to_string()]).with_kryphocron_services(&[KRYPHO.to_string()]);
    (app, drainer)
}

/// Status, `Cache-Control` and body of one call.
async fn call(base: &str, method: &str, query: &str, token: Option<&str>) -> (u16, Option<String>, Value) {
    let mut req = reqwest::Client::new().get(format!("{base}/xrpc/{method}{query}"));
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let r = req.send().await.expect("request");
    let status = r.status().as_u16();
    let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
    (status, cache, r.json().await.unwrap_or(Value::Null))
}

/// Status, `Cache-Control` and body of one POST of `body` to `method`.
async fn post_call(base: &str, method: &str, body: &[u8], token: Option<&str>) -> (u16, Option<String>, Value) {
    let mut req = reqwest::Client::new().post(format!("{base}/xrpc/{method}")).header("content-type", "application/json").body(body.to_vec());
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let r = req.send().await.expect("request");
    let status = r.status().as_u16();
    let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
    (status, cache, r.json().await.unwrap_or(Value::Null))
}

/// `getRecordVersions` as the service, 200 or not, by GET; the same call
/// by POST with a JSON body answers exactly the same.
async fn versions(base: &str, uri: &str, cid: Option<&str>) -> (u16, Value) {
    let mut query = format!("?uri={}", urlencode(uri));
    if let Some(c) = cid {
        query.push_str(&format!("&cid={c}"));
    }
    let (status, cache, v) = call(base, GET_RECORD_VERSIONS, &query, Some(&token(SERVICE, GET_RECORD_VERSIONS))).await;
    if status == 200 {
        assert_eq!(cache.as_deref(), Some(CACHE_CONTROL));
    }
    let mut body = json!({"uri": uri});
    if let Some(c) = cid {
        body["cid"] = json!(c);
    }
    let posted = post_call(base, GET_RECORD_VERSIONS, &serde_json::to_vec(&body).expect("json"), Some(&token(SERVICE, GET_RECORD_VERSIONS))).await;
    assert_eq!(posted, (status, cache, v.clone()), "POST answers as GET for {uri}");
    (status, v)
}

/// `listKryphocronPosts` as the service.
async fn listing(base: &str, query: &str) -> (u16, Value) {
    let (status, cache, v) = call(base, LIST_KRYPHOCRON_POSTS, query, Some(&token(SERVICE, LIST_KRYPHOCRON_POSTS))).await;
    if status == 200 {
        assert_eq!(cache.as_deref(), Some(CACHE_CONTROL));
    }
    (status, v)
}

fn urlencode(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

/// A record in the PDS's form: `encodedContent` as `$bytes`.
fn pds_form(firehose: &Value) -> Value {
    let mut v = firehose.clone();
    if let Some(Value::String(h)) = v.get("encodedContent") {
        let bytes = hex::decode(h).expect("hex");
        v["encodedContent"] = json!({ "$bytes": base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes) });
    }
    v
}

/// The CID of a record in ATProto JSON.
fn cid_of(v: &Value) -> String {
    let lex = proto_blue::lex_json::json_to_lex_with(v, proto_blue::lex_json::LexParseOptions::strict()).expect("lex");
    proto_blue::lex_cbor::cid_for_lex(&lex).expect("cid").to_string()
}

/// One op through the writer with its own CID.
#[allow(clippy::too_many_arguments)]
async fn put(f: &Fixture, source: WriteSource, repo: &str, collection: &str, rkey: &str, rev: &str, cid: &str, record: Value) {
    let report = f
        .writer
        .apply(
            repo,
            rev,
            &[RawOp { action: Action::Create, collection: collection.into(), rkey: rkey.into(), cid: Some(cid.into()), record: Some(record) }],
            ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, attempts: 1, live: false, subscription_rules: false, source },
        )
        .await
        .expect("apply");
    assert!(report.failed.is_empty(), "{report:?}");
}

/// A kryphocron post whose value verifies: its CID is its PDS form's.
/// Returns the URI, the CID and the value served.
async fn verified_post(f: &Fixture, author: &str, rkey: &str, audience: &str, extra: &[(&str, Value)]) -> (String, String, Value) {
    let mut record = f.post_record(author, rkey, audience, None).await;
    for (k, v) in extra {
        record[*k] = v.clone();
    }
    let cid = cid_of(&pds_form(&record));
    put(f, WriteSource::Firehose, author, NSID_POST_PRIVATE, rkey, REV, &cid, record.clone()).await;
    (format!("at://{author}/{NSID_POST_PRIVATE}/{rkey}"), cid, pds_form(&record))
}

/// A kryphocron post whose value cannot be checked (an unknown bytes field
/// in hex): stored with no value, under a CID that parses.
async fn unverified_post(f: &Fixture, author: &str, rkey: &str, audience: &str, reply: Option<(&str, &str)>) -> (String, String) {
    let mut record = f.post_record(author, rkey, audience, reply).await;
    let mut pds = pds_form(&record);
    pds["extra"] = json!({"$bytes": "AP8Q"});
    record["extra"] = json!("00ff10");
    let cid = cid_of(&pds);
    put(f, WriteSource::Firehose, author, NSID_POST_PRIVATE, rkey, REV, &cid, record).await;
    (format!("at://{author}/{NSID_POST_PRIVATE}/{rkey}"), cid)
}

/// Refusals come before any lookup, on both methods: no token, a caller not
/// configured, and a kryphocron service (bare or labeler form) answer 401
/// with nothing resolved and no statement; so does a malformed request
/// from them, never 400. The positive control: the public service's first
/// statement meets the dead pool as a 500.
#[tokio::test]
async fn refusals_come_before_any_lookup() {
    let test = "moderation-reads-refusals";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let fetcher = fetcher();
    let (mut app, _d) = moderation_app(&f, fetcher.clone());
    let dead = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy("postgres://nobody@127.0.0.1:9/nothing")
        .expect("lazy pool");
    app.hydrator = hydrator(&dead, f.sets.clone());
    let base = serve(f.state_of(app, Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let post = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3kpost222222");
    let cases = [
        (GET_RECORD_VERSIONS, format!("?uri={}", urlencode(&post)), vec![String::new(), "?uri=not-a-uri".to_string(), format!("?uri={}&cid=nope", urlencode(&post))]),
        (LIST_KRYPHOCRON_POSTS, format!("?author={ALICE}"), vec![String::new(), "?author=nope".to_string(), format!("?author={ALICE}&quoteOf={}", urlencode(&post))]),
    ];
    for (method, good, malformed) in &cases {
        let resolved = fetcher.calls.load(Ordering::SeqCst);
        for query in std::iter::once(good).chain(malformed.iter()) {
            let (status, cache, v) = call(&base, method, query, None).await;
            assert_eq!((status, v["error"].as_str(), cache), (401, Some("AuthRequired"), None), "{method} {query}");
            for t in [token(KRYPHO, method), mint(&signing_key(20), KRYPHO, &aud(), Some(method)), token("did:plc:oooooooooooooooooooooooo", method)] {
                let (status, _, v) = call(&base, method, query, Some(&t)).await;
                assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{method} {query}");
            }
        }
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), resolved, "{method}: nothing resolved for a kryphocron service or a stranger");
        // The public service: malformed parameters are 400, after auth; the
        // first statement meets the dead pool.
        for query in &malformed[1..] {
            let (status, _, v) = call(&base, method, query, Some(&token(SERVICE, method))).await;
            assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{method} {query}: {v}");
        }
        let (status, _, v) = call(&base, method, good, Some(&token(SERVICE, method))).await;
        assert_eq!((status, v["error"].as_str()), (500, Some("InternalServerError")), "{method}: {v}");
        // The bare form of a public service's `iss` is accepted too.
        let bare = mint(&signing_key(20), SERVICE, &aud(), Some(method));
        let (status, _, _) = call(&base, method, good, Some(&bare)).await;
        assert_eq!(status, 500, "{method}");
        // Another moderation method's `lxm` is refused.
        let (status, _, _) = call(&base, method, good, Some(&token(SERVICE, "tools.cairn.appview.getMemberships"))).await;
        assert_eq!(status, 401, "{method}");
    }
    // `getRecordVersions` by POST: the same order. No token or another
    // caller is 401 whatever the body; after auth a malformed body or no
    // `uri` is 400; a good one meets the dead pool.
    let good = serde_json::to_vec(&json!({"uri": post})).expect("json");
    let malformed: [&[u8]; 5] = [b"", b"not json", b"{}", br#"{"uri": ""}"#, br#"{"uri": "not-a-uri"}"#];
    for body in std::iter::once(good.as_slice()).chain(malformed) {
        let (status, cache, v) = post_call(&base, GET_RECORD_VERSIONS, body, None).await;
        assert_eq!((status, v["error"].as_str(), cache), (401, Some("AuthRequired"), None), "{}", String::from_utf8_lossy(body));
        let (status, _, v) = post_call(&base, GET_RECORD_VERSIONS, body, Some(&token(KRYPHO, GET_RECORD_VERSIONS))).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{}", String::from_utf8_lossy(body));
    }
    for body in malformed {
        let (status, _, v) = post_call(&base, GET_RECORD_VERSIONS, body, Some(&token(SERVICE, GET_RECORD_VERSIONS))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{}: {v}", String::from_utf8_lossy(body));
    }
    let big = serde_json::to_vec(&json!({"uri": post, "pad": "x".repeat(20 * 1024)})).expect("json");
    let (status, _, v) = post_call(&base, GET_RECORD_VERSIONS, &big, Some(&token(SERVICE, GET_RECORD_VERSIONS))).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "over the cap: {v}");
    let (status, _, v) = post_call(&base, GET_RECORD_VERSIONS, &good, Some(&token(SERVICE, GET_RECORD_VERSIONS))).await;
    assert_eq!((status, v["error"].as_str()), (500, Some("InternalServerError")), "{v}");
    db.drop_db().await;
}

/// `getRecordVersions` by POST for an Umbrae post (an `at:space` URI, as
/// cairn asks): while Umbrae runs, the same answer as the GET's, the held
/// version with its value; a post not held is `RecordNotFound` either way.
#[tokio::test]
async fn record_versions_by_post_for_umbrae_posts() {
    use crate::private_tier::umbrae::fake::tid;
    use crate::private_tier::umbrae::tests::engine::{BOB as U_BOB, delegate, post as umbrae_post, setup};

    let test = "moderation-reads-umbrae-post";
    let Some((db, host, u, g)) = setup(test).await else {
        return;
    };
    host.put(&g, U_BOB, "tools.umbrae.post", &tid(100), &umbrae_post("bob in the group"));
    let held = g.record(U_BOB, "tools.umbrae.post", &tid(100)).expect("uri").to_string();
    let missing = g.record(U_BOB, "tools.umbrae.post", &tid(101)).expect("uri").to_string();
    let (_, gid) = delegate(&host, &u, U_BOB, &g).await;
    u.sync_one(gid.expect("row"), false).await.expect("sync");
    let f = fixture(&db.pool, test).await;
    let (app, _d) = moderation_app(&f, fetcher());
    let base = serve(f.state_of(app, Some(Duration::from_secs(1)), Duration::ZERO).with_umbrae(Some(Arc::clone(&u)))).await;
    let (status, v) = versions(&base, &held, None).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["uri"], held.as_str());
    assert_eq!(v["versions"][0]["value"]["text"], "bob in the group");
    let cid = v["live"]["cid"].as_str().expect("cid").to_string();
    let (status, v) = versions(&base, &held, Some(&cid)).await;
    assert_eq!((status, v["versions"].as_array().map(Vec::len)), (200, Some(1)), "{v}");
    let (status, v) = versions(&base, &missing, None).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("RecordNotFound")), "{v}");
    db.drop_db().await;
}

/// `getRecordVersions` on kryphocron posts, every cell of the
/// held / not held table; the probe URI; hidden, removed-member, deleted
/// and taken-down posts; `live.at` as `cid_at`; `degraded` from the
/// private watermark here and the freshest relay for a public record.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn record_versions_of_kryphocron_posts() {
    let test = "moderation-reads-versions";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let (app, _d) = moderation_app(&f, fetcher());
    let base = serve(f.state_of(app.clone(), Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let (verified, cid, value) = verified_post(&f, ALICE, "3kverified22", &aud, &[]).await;
    let (unverified, ucid) = unverified_post(&f, ALICE, "3kunverified", &aud, None).await;
    let other = cid_of(&json!({"other": true}));

    // Not held: never indexed (the moderation service's probe), any CID.
    let probe = format!("at://{SERVICE}/{NSID_POST_PRIVATE}/2222222222222");
    for asked in [None, Some(cid.as_str()), Some(other.as_str())] {
        let (status, v) = versions(&base, &probe, asked).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("RecordNotFound")), "{v}");
    }
    // Held with a verified value: one version, that version, or none for
    // another CID, with the live state each time.
    let cid_at: DateTime<Utc> = sqlx::query_scalar("SELECT cid_at FROM private_posts WHERE uri = $1").bind(&verified).fetch_one(p).await.expect("cid_at");
    let at = crate::hydration::ts(cid_at);
    for (asked, want) in [(None, 1), (Some(cid.as_str()), 1), (Some(other.as_str()), 0)] {
        let (status, v) = versions(&base, &verified, asked).await;
        assert_eq!(status, 200, "{v}");
        assert_eq!(v["uri"], json!(verified));
        assert_eq!(v["live"], json!({"cid": cid, "at": at}), "no tracking for a kryphocron post");
        assert_eq!(v["degraded"], json!(false));
        assert_eq!(v["versions"].as_array().map(Vec::len), Some(want), "{asked:?}: {v}");
        if want == 1 {
            assert_eq!(v["versions"][0], json!({"cid": cid, "indexedAt": at, "value": value}));
        }
    }
    // Held with no verified value: never a version, always the live state.
    for asked in [None, Some(ucid.as_str()), Some(other.as_str())] {
        let (status, v) = versions(&base, &unverified, asked).await;
        assert_eq!((status, &v["versions"], &v["live"]["cid"]), (200, &json!([]), &json!(ucid)), "{asked:?}: {v}");
    }
    // Other kryphocron records keep no value here; a URI naming no record
    // is not held either; a malformed one is 400.
    for uri in [aud.clone(), format!("at://{ALICE}"), format!("at://alice.test/{NSID_POST_PRIVATE}/3kverified22")] {
        let (status, v) = versions(&base, &uri, None).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("RecordNotFound")), "{uri}: {v}");
    }
    let (status, v) = versions(&base, "https://example.com", None).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")));

    // Hidden (the operator's own takedown hides only): still served.
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{verified}', '!takedown'), ('{ALICE}', '!hide')")).await;
    assert_eq!(versions(&base, &verified, None).await.1["versions"].as_array().map(Vec::len), Some(1));
    exec(p, "DELETE FROM labels").await;
    // A removed member's post, while its row is held, is served.
    let (dave, _, _) = verified_post(&f, DAVE, "3kdavepost22", &aud, &[]).await;
    exec(p, &format!("DELETE FROM members WHERE did = '{DAVE}'")).await;
    assert_eq!(versions(&base, &dave, None).await.0, 200);

    // `live.at` is when the current CID became current: after A, B, A, the
    // last time A did; a re-listing at the same CID keeps it.
    let flip = f.post_record(ALICE, "3kflipflop22", &aud, None).await;
    let flip_uri = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3kflipflop22");
    let a = cid_of(&pds_form(&flip));
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kflipflop22", REV, &a, flip.clone()).await;
    let first = versions(&base, &flip_uri, None).await.1["live"]["at"].clone();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut changed = flip.clone();
    changed["langs"] = json!(["en"]);
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kflipflop22", REV2, &cid_of(&pds_form(&changed)), changed).await;
    let middle = versions(&base, &flip_uri, None).await.1["live"]["at"].clone();
    tokio::time::sleep(Duration::from_millis(5)).await;
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kflipflop22", REV3, &a, flip.clone()).await;
    let (_, last) = versions(&base, &flip_uri, None).await;
    assert!(first.as_str() < middle.as_str() && middle.as_str() < last["live"]["at"].as_str(), "{first} {middle} {last}");
    assert_eq!((&last["live"]["cid"], &last["versions"][0]["indexedAt"]), (&json!(a), &last["live"]["at"]));
    put(&f, WriteSource::Backfill, ALICE, NSID_POST_PRIVATE, "3kflipflop22", "3kaaaaaaaaad2", &a, flip).await;
    assert_eq!(versions(&base, &flip_uri, None).await.1["live"]["at"], last["live"]["at"], "the same CID re-listed");

    // Deleted: not found.
    f.apply_op(ALICE, Action::Delete, NSID_POST_PRIVATE, "3kunverified", REV2, None).await;
    assert_eq!(versions(&base, &unverified, None).await.1["error"], "RecordNotFound");
    // Taken down by a moderation service: removed, so not found.
    use crate::moderation::takedowns::testing::{StubPds, label, run, worker};
    let (reconciler, takedown_worker) = worker(p, &f.writer, &StubPds::new(REV), Arc::new(crate::private_tier::umbrae::takedown::Takedowns::new(p.clone(), Arc::default())));
    label(p, &verified, "!takedown").await;
    reconciler.reconcile_all(&[]).await.expect("reconcile");
    run(&takedown_worker).await;
    assert_eq!(versions(&base, &verified, None).await.1["error"], "RecordNotFound");

    // `degraded`: the private watermark for a kryphocron post, the freshest
    // relay for a public record.
    let public = format!("at://{BOB}/{PUBLIC_POST}/3kpublic2222");
    let record = json!({"$type": PUBLIC_POST, "text": "hi", "createdAt": "2026-10-01T00:00:00.000Z"});
    put(&f, WriteSource::Firehose, BOB, PUBLIC_POST, "3kpublic2222", REV, &cid_of(&record), record).await;
    let stale = f.state_of(app.clone(), None, Duration::ZERO);
    stale.env.watermarks.observe("public-relay", Utc::now());
    let stale = serve(stale).await;
    assert_eq!(versions(&stale, &dave, None).await.1["degraded"], json!(true), "the private watermark is behind");
    assert_eq!(versions(&stale, &public, None).await.1["degraded"], json!(false), "a relay is current");
    let behind = serve(f.state_of(app, Some(Duration::from_secs(3600)), Duration::ZERO)).await;
    for uri in [&dave, &public] {
        assert_eq!(versions(&behind, uri, None).await.1["degraded"], json!(true), "{uri}: every relay is behind");
    }
    assert_eq!(versions(&base, &public, None).await.1["degraded"], json!(false));
    // A not-found in a collection this Prism holds says `degraded` under the
    // same condition; a fresh one, or one it never holds, does not.
    let missing = format!("at://{BOB}/{PUBLIC_POST}/3kmissing2222");
    for uri in [&probe, &missing] {
        let v = versions(&base, uri, None).await.1;
        assert_eq!((&v["error"], v.get("degraded")), (&json!("RecordNotFound"), None), "{uri}: fresh: {v}");
        let (status, v) = versions(&behind, uri, None).await;
        assert_eq!((status, &v["error"], &v["degraded"]), (400, &json!("RecordNotFound"), &json!(true)), "{uri}: behind: {v}");
    }
    assert_eq!(versions(&stale, &probe, None).await.1["degraded"], json!(true), "the private watermark is behind");
    assert_eq!(versions(&stale, &missing, None).await.1.get("degraded"), None, "a relay is current");
    assert_eq!(versions(&behind, &aud, None).await.1.get("degraded"), None, "never held here");
    db.drop_db().await;
}

/// public records. A stored post: one version and its live state; an
/// update moves `live.at` to `updated_at`, a re-listing keeps it; deleted,
/// a like, a profile not stored: not found; a poll, a self record and a
/// profile: one version; a value that does not hash to its CID is left
/// out; `tracking` by whether the author is followed.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn record_versions_of_public_records() {
    let test = "moderation-reads-public";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let (app, _d) = moderation_app(&f, fetcher());
    let base = serve(f.state_of(app.clone(), Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let updated_at = || async {
        sqlx::query_scalar::<_, Option<DateTime<Utc>>>(&format!("SELECT p.updated_at FROM posts p JOIN dids d ON d.id = p.author WHERE d.did = '{BOB}'"))
            .fetch_one(p)
            .await
            .expect("updated_at")
    };

    let post = format!("at://{BOB}/{PUBLIC_POST}/3kpublic2222");
    let first = json!({"$type": PUBLIC_POST, "text": "hi", "createdAt": "2026-10-01T00:00:00.000Z"});
    let first_cid = cid_of(&first);
    put(&f, WriteSource::Firehose, BOB, PUBLIC_POST, "3kpublic2222", REV, &first_cid, first.clone()).await;
    let (status, v) = versions(&base, &post, None).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!((&v["live"]["cid"], &v["live"]["tracking"]), (&json!(first_cid), &json!(true)));
    assert_eq!((&v["versions"][0]["cid"], &v["versions"][0]["value"]), (&json!(first_cid), &first));
    assert_eq!(v["versions"][0]["indexedAt"], v["live"]["at"]);
    assert_eq!(versions(&base, &post, Some(&cid_of(&json!({"x": 1})))).await.1["versions"], json!([]));
    // Updated through the writer: `live.at` is `updated_at`.
    let second = json!({"$type": PUBLIC_POST, "text": "hi again", "createdAt": "2026-10-01T00:00:00.000Z"});
    let second_cid = cid_of(&second);
    put(&f, WriteSource::Firehose, BOB, PUBLIC_POST, "3kpublic2222", REV2, &second_cid, second.clone()).await;
    let moved = updated_at().await.expect("set by the new CID");
    let (_, v) = versions(&base, &post, None).await;
    assert_eq!((&v["live"]["at"], &v["versions"][0]["value"]), (&json!(crate::hydration::ts(moved)), &second));
    put(&f, WriteSource::Backfill, BOB, PUBLIC_POST, "3kpublic2222", REV3, &second_cid, second).await;
    assert_eq!(versions(&base, &post, None).await.1["live"]["at"], json!(crate::hydration::ts(moved)), "re-listed at the same CID");
    // Out of S, still stored: `tracking` false.
    let mut sets = f.sets.clone();
    sets.scope.remove(BOB);
    sets.members.remove(BOB);
    let mut untracked = app.clone();
    untracked.hydrator = hydrator(p, sets);
    let untracked = serve(f.state_of(untracked, Some(Duration::from_secs(1)), Duration::ZERO)).await;
    assert_eq!(versions(&untracked, &post, None).await.1["live"]["tracking"], json!(false));

    // A value that does not hash to its stored CID is left out; the live
    // state is still given.
    let odd = format!("at://{BOB}/{PUBLIC_POST}/3kodd2222222");
    let odd_cid = cid_of(&json!({"not": "this"}));
    put(&f, WriteSource::Firehose, BOB, PUBLIC_POST, "3kodd2222222", REV, &odd_cid, first.clone()).await;
    let (status, v) = versions(&base, &odd, None).await;
    assert_eq!((status, &v["versions"], &v["live"]["cid"]), (200, &json!([]), &json!(odd_cid)), "{v}");

    // A poll, a self record and a profile: one version each.
    let poll = json!({"$type": "app.nearhorizon.poll.post", "text": "which?", "options": [{"id": "a", "label": "A"}, {"id": "b", "label": "B"}],
        "visibility": "public", "createdAt": "2026-10-01T00:00:00.000Z"});
    let declaration = json!({"$type": "app.bsky.notification.declaration", "allowSubscriptions": "mutuals"});
    let profile = json!({"$type": "app.bsky.actor.profile", "displayName": "Bob"});
    for (collection, rkey, record) in [("app.nearhorizon.poll.post", "3kpoll222222", &poll), ("app.bsky.notification.declaration", "self", &declaration), ("app.bsky.actor.profile", "self", &profile)] {
        put(&f, WriteSource::Firehose, BOB, collection, rkey, REV, &cid_of(record), record.clone()).await;
        let (status, v) = versions(&base, &format!("at://{BOB}/{collection}/{rkey}"), None).await;
        assert_eq!(status, 200, "{collection}: {v}");
        assert_eq!((&v["versions"][0]["cid"], &v["versions"][0]["value"]), (&json!(cid_of(record)), record), "{collection}");
    }
    // Only `self` names a self record or a profile.
    assert_eq!(versions(&base, &format!("at://{BOB}/app.bsky.actor.profile/other"), None).await.1["error"], "RecordNotFound");

    // Not held: an account row with no profile, a like (its table keeps no
    // record), a deleted post, an unknown collection.
    let like = json!({"$type": LIKE, "subject": {"uri": post, "cid": second_cid}, "createdAt": "2026-10-01T00:00:00.000Z"});
    put(&f, WriteSource::Firehose, CAROL, LIKE, "3klike222222", REV, &cid_of(&like), like).await;
    for uri in [
        format!("at://{CAROL}/app.bsky.actor.profile/self"),
        format!("at://{CAROL}/{LIKE}/3klike222222"),
        format!("at://{BOB}/{PUBLIC_POST}/3knever22222"),
        format!("at://{BOB}/com.example.thing/3k"),
    ] {
        let (status, v) = versions(&base, &uri, None).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("RecordNotFound")), "{uri}: {v}");
    }
    f.apply_op(BOB, Action::Delete, PUBLIC_POST, "3kpublic2222", "3kaaaaaaaaad2", None).await;
    assert_eq!(versions(&base, &post, None).await.1["error"], "RecordNotFound", "deleted");
    db.drop_db().await;
}

/// in `kryphocron_only` the public tables hold only what is needed: a
/// public post of an account neither followed nor a member is not held.
#[tokio::test]
async fn kryphocron_only_holds_few_public_records() {
    let test = "moderation-reads-kryphocron-only";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture_in(&db.pool, test, PublicMode::Off).await;
    let (app, _d) = moderation_app(&f, fetcher());
    let base = serve(f.state_of(app, Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let record = json!({"$type": PUBLIC_POST, "text": "hi", "createdAt": "2026-10-01T00:00:00.000Z"});
    put(&f, WriteSource::Firehose, EVE, PUBLIC_POST, "3keve2222222", REV, &cid_of(&record), record).await;
    let (status, v) = versions(&base, &format!("at://{EVE}/{PUBLIC_POST}/3keve2222222"), None).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("RecordNotFound")), "{v}");
    db.drop_db().await;
}

/// The URIs of a listing's posts.
fn uris(v: &Value) -> Vec<String> {
    v["posts"].as_array().expect("posts").iter().map(|p| p["uri"].as_str().expect("uri").to_string()).collect()
}

/// `listKryphocronPosts`. Each filter; the parameter rules; paging with
/// no repeat or skip across equal `createdAt`; a verified item's clear
/// fields and an unverified one's from the columns; quotes by the clear
/// field and by the embed; parents of the same rkey in two collections
/// apart; hidden listed, taken down not.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn listing_private_posts() {
    let test = "moderation-reads-listing";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let (app, _d) = moderation_app(&f, fetcher());
    let base = serve(f.state_of(app, Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;

    // Parameters: exactly one filter, a limit of 1 to 25, a real cursor.
    let alice = format!("?author={ALICE}");
    for query in [
        String::new(),
        format!("?author={ALICE}&replyParent={}", urlencode(&aud)),
        "?author=nope".to_string(),
        "?quoteOf=nope".to_string(),
        format!("{alice}&limit=0"),
        format!("{alice}&limit=26"),
        format!("{alice}&limit=x"),
        format!("{alice}&cursor=!!"),
    ] {
        let (status, v) = listing(&base, &query).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{query}: {v}");
    }
    let (status, v) = listing(&base, "?author=did:plc:zzzzzzzzzzzzzzzzzzzzzzzz").await;
    assert_eq!((status, v), (200, json!({"posts": [], "degraded": false})), "an unknown DID: an empty page");

    // A verified post with a reply, a clear quote, an embed and facets.
    let root = format!("at://{CAROL}/{NSID_POST_PRIVATE}/3kroot222222");
    let quoted = format!("at://{CAROL}/{PUBLIC_POST}/3kquoted2222");
    let embedded = format!("at://{DAVE}/{PUBLIC_POST}/3kembedded22");
    let reply = json!({"root": {"uri": root, "cid": "bafyroot"}, "parent": {"uri": root, "cid": "bafyroot"}});
    let (full, full_cid, full_value) = verified_post(
        &f,
        ALICE,
        "3kfull222222",
        &aud,
        &[
            ("reply", reply.clone()),
            ("quote", json!({"uri": quoted, "cid": "bafyquoted"})),
            ("embed", json!({"$type": "app.bsky.embed.record", "record": {"uri": embedded, "cid": "bafyembedded"}})),
            ("facets", json!([])),
        ],
    )
    .await;
    // An unverified reply, and a post quoting by its embed alone.
    let (bare, bare_cid) = unverified_post(&f, ALICE, "3kbare222222", &aud, Some((&root, &root))).await;
    let (by_embed, _, _) =
        verified_post(&f, ALICE, "3kbyembed222", &aud, &[("embed", json!({"$type": "app.bsky.embed.record", "record": {"uri": embedded, "cid": "bafyembedded"}}))]).await;

    let (status, v) = listing(&base, &alice).await;
    assert_eq!((status, &v["degraded"]), (200, &json!(false)), "{v}");
    let items = v["posts"].as_array().expect("posts");
    let item = |uri: &str| items.iter().find(|i| i["uri"] == uri).unwrap_or_else(|| panic!("{uri} listed")).clone();
    let full_item = item(&full);
    assert_eq!((&full_item["cid"], &full_item["verified"], &full_item["createdAt"]), (&json!(full_cid), &json!(true), &json!("2026-09-26T12:00:00.000Z")));
    let mut want = full_value.clone();
    for k in ["text", "facets", "embed", "encodedContent"] {
        want.as_object_mut().expect("object").remove(k);
    }
    assert_eq!(full_item["value"], want);
    for k in ["encodedContentCodec", "reply", "quote", "audienceList", "createdAt"] {
        assert!(full_item["value"].get(k).is_some(), "{k} kept");
    }
    if full_value.get("encodedContentGeneration").is_some() {
        assert_eq!(full_item["value"]["encodedContentGeneration"], full_value["encodedContentGeneration"]);
    }
    let bare_item = item(&bare);
    assert_eq!((&bare_item["cid"], &bare_item["verified"]), (&json!(bare_cid), &json!(false)));
    assert_eq!(bare_item["value"]["reply"], json!({"root": {"uri": root, "cid": "bafyroot"}, "parent": {"uri": root, "cid": "bafyparent"}}));
    assert_eq!(bare_item["value"]["audienceList"], json!(aud));
    assert_eq!(bare_item["value"]["createdAt"], json!("2026-09-26T12:00:00.000Z"));
    assert!(bare_item["value"].get("encodedContentCodec").is_some() && bare_item["value"].get("encodedContent").is_none(), "{bare_item}");

    // `replyParent`, and `quoteOf` by the clear quote and by the embed.
    // One `createdAt`: ties by URI, descending.
    assert_eq!(uris(&listing(&base, &format!("?replyParent={}", urlencode(&root))).await.1), [full.clone(), bare.clone()]);
    assert_eq!(uris(&listing(&base, &format!("?quoteOf={}", urlencode(&quoted))).await.1), std::slice::from_ref(&full));
    assert_eq!(uris(&listing(&base, &format!("?quoteOf={}", urlencode(&embedded))).await.1), std::slice::from_ref(&by_embed));
    // Parents with one rkey in two collections stay apart.
    let public_parent = format!("at://{CAROL}/{PUBLIC_POST}/3kroot222222");
    f.private_post(BOB, "3kpubreply22", &aud, Some((&public_parent, &public_parent))).await;
    assert_eq!(uris(&listing(&base, &format!("?replyParent={}", urlencode(&public_parent))).await.1), [format!("at://{BOB}/{NSID_POST_PRIVATE}/3kpubreply22")]);
    assert_eq!(uris(&listing(&base, &format!("?replyParent={}", urlencode(&root))).await.1).len(), 2);

    // Paging, limit 2, over posts that all share one `createdAt`: every
    // post once, newest first and ties by URI, the last page with no
    // cursor.
    for i in 0..4 {
        f.private_post(ALICE, &format!("3kpage{i}22222"), &aud, None).await;
    }
    let (_, all) = listing(&base, &alice).await;
    let everything = uris(&all);
    assert_eq!(everything.len(), 7);
    let mut paged = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let query = match &cursor {
            Some(c) => format!("{alice}&limit=2&cursor={c}"),
            None => format!("{alice}&limit=2"),
        };
        let (status, v) = listing(&base, &query).await;
        assert_eq!(status, 200, "{v}");
        paged.extend(uris(&v));
        match v["cursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
        assert!(paged.len() <= 8, "pages end");
    }
    assert_eq!(paged, everything, "no repeat and no skip");
    assert_eq!(paged.iter().collect::<std::collections::BTreeSet<_>>().len(), 7);
    let (_, one) = listing(&base, &format!("{alice}&limit=1")).await;
    assert_eq!(uris(&one).len(), 1);
    assert!(one["cursor"].is_string());

    // Hidden: listed. Taken down: not listed.
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{full}', '!takedown'), ('{ALICE}', '!hide')")).await;
    assert!(uris(&listing(&base, &alice).await.1).contains(&full));
    use crate::moderation::takedowns::testing::{StubPds, label, run, worker};
    let (reconciler, takedown_worker) = worker(p, &f.writer, &StubPds::new(REV), Arc::new(crate::private_tier::umbrae::takedown::Takedowns::new(p.clone(), Arc::default())));
    label(p, &full, "!takedown").await;
    reconciler.reconcile_all(&[]).await.expect("reconcile");
    run(&takedown_worker).await;
    assert!(!uris(&listing(&base, &alice).await.1).contains(&full));

    // The plans: each filter, on the first page's binding and a cursor's,
    // is an index scan with no sort.
    let at_cursor = ListCursor { created_at: Utc::now(), uri: full.clone() };
    for (param, column) in FILTERS_FOR_TESTS {
        let value = if param == "author" { ALICE.to_string() } else { root.clone() };
        for cursor in [None, Some(&at_cursor)] {
            let (sql, at, uri) = listing_for_tests(column, cursor);
            let mut tx = p.begin().await.expect("tx");
            for set in ["SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off"] {
                sqlx::query(set).execute(&mut *tx).await.expect(set);
            }
            let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {sql}"))
                .bind(&value)
                .bind(at)
                .bind(uri)
                .bind(25_i64)
                .fetch_one(&mut *tx)
                .await
                .expect("explain");
            tx.rollback().await.expect("rollback");
            let mut nodes = Vec::new();
            node_types(&plan[0]["Plan"], &mut nodes);
            assert!(!nodes.iter().any(|n| n == "Sort" || n == "Incremental Sort"), "{param} {cursor:?}: {plan}");
            assert!(nodes.iter().any(|n| n == "Index Scan" || n == "Index Only Scan"), "{param} {cursor:?}: {plan}");
        }
    }
    db.drop_db().await;
}

fn node_types(node: &Value, out: &mut Vec<String>) {
    if let Some(t) = node["Node Type"].as_str() {
        out.push(t.to_string());
    }
    for child in node["Plans"].as_array().into_iter().flatten() {
        node_types(child, out);
    }
}

/// both methods are kept, served in the `moderation` family, never
/// the endpoint gate's 501 in any public-indexing mode, registered for the
/// endpoint usage, and charged to the caller's DID.
#[tokio::test]
async fn routed_in_every_mode_and_charged_by_the_callers_did() {
    use crate::hydration::testing::set_mode;
    use crate::xrpc::rate_limit::{Family, SERVED};
    use crate::xrpc::router::{FinalConfig, finalize};

    let test = "moderation-reads-routes";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let (mut app, _d) = moderation_app(&f, fetcher());
    app.membership = MembershipSettings::default().with_moderation_services(&[SERVICE.to_string(), KRYPHO.to_string()]);
    let limits = crate::config::FileConfig::parse("[rate_limits.moderation]\nper_sec = 0.001\nburst = 2\n").expect("parse");
    app.limits = RateLimits::from_config(&limits.rate_limits);
    let merged = crate::xrpc::router(app.clone()).merge(router(f.state_of(app.clone(), Some(Duration::from_secs(1)), Duration::ZERO)));
    let routes = finalize(merged, app.clone(), FinalConfig { not_ready_retry_secs: 5, public: crate::honest_501::PublicMessages::default() });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    let base = format!("http://{addr}");
    for method in [GET_RECORD_VERSIONS, LIST_KRYPHOCRON_POSTS] {
        assert!(crate::honest_501::KEPT_METHODS.contains(&method));
        assert!(crate::honest_501::public_method(method).is_none());
        let served = SERVED.iter().find(|s| s.nsid == method).expect("served");
        assert_eq!((served.family, served.anonymous), (Family::Moderation, false));
        assert!(crate::usage::registered().iter().any(|(n, r)| n == method && *r == "private"), "{method}");
        for mode in [PublicMode::On, PublicMode::Off, PublicMode::Draining, PublicMode::Held, PublicMode::Filling] {
            set_mode(app.hydrator.scope(), mode).await;
            let (status, _, v) = call(&base, method, "", None).await;
            assert_eq!((status, v["error"].as_str()), (401, Some("AuthRequired")), "{mode:?} {method}: the handler's own answer");
        }
    }
    // The listing's old name is not served.
    let old = "tools.cairn.appview.listPrivatePosts";
    assert!(!crate::honest_501::KEPT_METHODS.contains(&old) && !SERVED.iter().any(|s| s.nsid == old));
    set_mode(app.hydrator.scope(), PublicMode::On).await;
    let (status, _, v) = call(&base, old, &format!("?author={ALICE}"), Some(&token(SERVICE, old))).await;
    assert_eq!((status, v["error"].as_str()), (501, Some("MethodNotImplemented")), "{v}");
    // Burst 2 per caller DID: the third call of one service is limited,
    // another service's is not.
    let query = format!("?author={ALICE}");
    for _ in 0..2 {
        let (status, _, v) = call(&base, LIST_KRYPHOCRON_POSTS, &query, Some(&token(SERVICE, LIST_KRYPHOCRON_POSTS))).await;
        assert_eq!(status, 200, "{v}");
    }
    let (status, _, v) = call(&base, LIST_KRYPHOCRON_POSTS, &query, Some(&token(SERVICE, LIST_KRYPHOCRON_POSTS))).await;
    assert_eq!((status, v["error"].as_str()), (429, Some("RateLimitExceeded")));
    let (status, _, _) = call(&base, LIST_KRYPHOCRON_POSTS, &query, Some(&token(KRYPHO, LIST_KRYPHOCRON_POSTS))).await;
    assert_eq!(status, 200);
    db.drop_db().await;
}
