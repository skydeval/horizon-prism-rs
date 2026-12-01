use std::sync::Arc;

use async_trait::async_trait;

use super::*;
use crate::admin::health::{Level, definitions_check};
use crate::firehose::backfill::ListedRecord;
use crate::moderation::cairn::testing::{Stub, error, json as answer};
use crate::moderation::cairn::{Answer, CallError};
use crate::refract::labels::LabelerDoc;
use crate::test_support::fresh_db;

pub const K: &str = "did:web:twin.cairn.example";
pub const P: &str = "did:web:cairn.example";

pub struct Docs;

#[async_trait]
impl LabelerDocs for Docs {
    async fn doc(&self, did: &str, _fresh: bool) -> Option<LabelerDoc> {
        let host = did.strip_prefix("did:web:")?;
        Some(LabelerDoc { key: None, endpoint: Some(format!("https://{host}/ignored/path")) })
    }
}

/// A public record reader with one answer.
#[derive(Default)]
pub struct Records(pub std::sync::Mutex<Option<Result<Option<ListedRecord>, String>>>);

#[async_trait]
impl RecordReader for Records {
    async fn record(&self, _did: &str, _collection: &str, _rkey: &str) -> Result<Option<ListedRecord>, String> {
        self.0.lock().expect("lock").clone().unwrap_or(Ok(None))
    }
}

pub fn key() -> ServiceKey {
    ServiceKey::new("prism.example", &[7u8; 32]).expect("key")
}

pub fn png(n: usize) -> Vec<u8> {
    let mut b = b"\x89PNG\r\n\x1a\n".to_vec();
    b.resize(n.max(8), 1);
    b
}

/// A twin answer naming `avatar` (its bytes) and the values `values`.
pub fn twin_answer(avatar: Option<&[u8]>, values: &[&str]) -> Value {
    let defs: Vec<Value> = values
        .iter()
        .filter(|v| !v.starts_with('!'))
        .map(|v| json!({"identifier": v, "severity": "alert", "blurs": "content", "defaultSetting": "warn", "adultOnly": false, "locales": [{"lang": "en", "name": format!("Name {v}"), "description": format!("About {v}")}]}))
        .collect();
    let mut a = json!({"did": K, "displayName": "Twin", "description": "The twin", "policies": {"labelValues": values, "labelValueDefinitions": defs}, "indexedAt": "2026-11-12T00:00:00.000Z"});
    if let Some(bytes) = avatar {
        a["avatar"] = json!({"cid": bytes_cid(bytes), "mimeType": "image/png", "size": bytes.len()});
    }
    a
}

fn sources() -> Vec<(String, Role)> {
    vec![(P.to_string(), Role::Public), (K.to_string(), Role::Kryphocron)]
}

fn poller(pool: &PgPool, profiles: &Profiles, stub: &Arc<Stub>, records: Arc<Records>) -> Poller {
    Poller::new(pool.clone(), profiles.clone(), Arc::new(Docs), Arc::clone(stub) as Arc<dyn Calls>, key(), records)
}

async fn stored(pool: &PgPool, did: &str) -> Option<Kept> {
    let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(super::key(did)).fetch_optional(pool).await.expect("read");
    v.map(|v| serde_json::from_value(v).expect("kept"))
}

/// A connect reads the source at once, a reconnect within a minute does
/// not, and the timer reads it after 15 minutes. Each read carries a fresh
/// token for the source and the method, to the origin's host only.
#[tokio::test]
async fn reads_on_connect_and_on_the_timer() {
    let Some(db) = fresh_db("profiles_timer").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(None, &["a"])));
    let mut p = poller(&db.pool, &profiles, &stub, Arc::default());
    let t0 = Instant::now();
    assert!(p.tick(t0).await.is_empty(), "the first tick only sets the timers");
    assert!(p.connected(K, t0).await);
    assert!(!p.connected(K, t0 + Duration::from_secs(30)).await);
    assert!(!p.connected("did:web:unknown.example", t0).await);
    assert_eq!(stub.calls_of(GET_KRYPHOCRON_PROFILE).len(), 1);
    assert!(p.tick(t0 + Duration::from_secs(60)).await.is_empty());
    let read = p.tick(t0 + Duration::from_secs(17 * 60)).await;
    assert!(read.contains(&K.to_string()), "{read:?}");
    let calls = stub.calls_of(GET_KRYPHOCRON_PROFILE);
    assert_eq!(calls.len(), 2);
    for c in &calls {
        assert_eq!(c.url, format!("https://twin.cairn.example/xrpc/{GET_KRYPHOCRON_PROFILE}"));
        assert_eq!(c.claims["aud"], K);
        assert_eq!(c.claims["lxm"], GET_KRYPHOCRON_PROFILE);
        assert_eq!(c.claims["iss"], "did:web:prism.example");
    }
    assert_ne!(calls[0].claims["jti"], calls[1].claims["jti"]);
    db.drop_db().await;
}

/// A restart loads the kept answer with no call; images wait for a read.
#[tokio::test]
async fn kept_across_a_restart() {
    let Some(db) = fresh_db("profiles_restart").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    let img = png(100);
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(Some(&img), &["a"])));
    stub.answer(GET_KRYPHOCRON_PROFILE_BLOB, Ok(Answer { status: 200, body: img.clone() }));
    let p = poller(&db.pool, &profiles, &stub, Arc::default());
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::OK);
    assert!(profiles.image(K, &bytes_cid(&img)).is_some());
    let again = start(&db.pool, &sources()).await.expect("start");
    assert_eq!(again.get(K), profiles.get(K));
    assert!(again.image(K, &bytes_cid(&img)).is_none());
    assert_eq!(again.twins().len(), 1);
    assert_eq!(again.twins()[0].avatar, None, "no avatar until its bytes are held");
    db.drop_db().await;
}

/// The answer's checks, part by part.
#[test]
fn an_answer_is_checked_part_by_part() {
    let now = Utc::now();
    assert!(check_answer(K, &json!({"did": P, "policies": {}}), now).is_none(), "another DID's answer");
    assert!(check_answer(K, &json!({"did": K}), now).is_none(), "no policies");
    let raw = json!({
        "did": K,
        "displayName": "x".repeat(65),
        "description": "fine",
        "avatar": {"cid": "bafynotraw", "mimeType": "image/png", "size": 10},
        "banner": {"cid": bytes_cid(b"b"), "mimeType": "image/gif", "size": 1},
        "policies": {
            "labelValues": ["good", "Bad", "!hide", "has space", "x".repeat(129)],
            "labelValueDefinitions": [
                {"identifier": "good", "severity": "alert", "blurs": "media", "locales": [{"lang": "en", "name": "Good", "description": "d"}], "extra": 1},
                {"identifier": "bad", "severity": "loud", "blurs": "media", "locales": []},
            ],
        },
        "indexedAt": "not a time",
        "unknown": true,
    });
    let a = check_answer(K, &raw, now).expect("kept");
    assert!(a.get("displayName").is_none() && a.get("avatar").is_none() && a.get("banner").is_none() && a.get("unknown").is_none());
    assert_eq!(a["description"], "fine");
    assert_eq!(a["policies"]["labelValues"], json!(["good", "!hide"]));
    assert_eq!(a["policies"]["labelValueDefinitions"].as_array().map(Vec::len), Some(1));
    assert!(a["policies"]["labelValueDefinitions"][0].get("extra").is_none());
    assert!(DateTime::parse_from_rfc3339(a["indexedAt"].as_str().expect("time")).is_ok());
    assert!(valid_label_value("graphic-media") && valid_label_value("!takedown") && !valid_label_value("!") && !valid_label_value("BAD!"));
}

/// A wrong DID keeps nothing; a good PNG is held; a wrong CID, a size that
/// differs, a JPEG claimed as PNG and an image over 1 000 000 bytes are not,
/// and are asked for again; an image no longer named is dropped.
#[tokio::test]
async fn answers_and_images_are_kept_only_when_they_check() {
    let Some(db) = fresh_db("profiles_images").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    let p = poller(&db.pool, &profiles, &stub, Arc::default());
    let mut wrong = twin_answer(None, &["a"]);
    wrong["did"] = json!(P);
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &wrong));
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::INVALID);
    assert!(profiles.get(K).expect("read").answer.is_none());

    let img = png(64);
    let cid = bytes_cid(&img);
    let mut jpeg = vec![0xff, 0xd8, 0xff];
    jpeg.resize(64, 2);
    for (body, why) in [(png(65), "wrong CID"), (jpeg, "a JPEG claimed as PNG")] {
        let mut a = twin_answer(None, &["a"]);
        a["avatar"] = json!({"cid": bytes_cid(&body), "mimeType": "image/png", "size": if why == "wrong CID" { 64 } else { body.len() }});
        stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &a));
        stub.answer(GET_KRYPHOCRON_PROFILE_BLOB, Ok(Answer { status: 200, body: if why == "wrong CID" { img.clone() } else { body.clone() } }));
        p.poll(K, Role::Kryphocron).await;
        assert!(profiles.twins()[0].avatar.is_none(), "{why}");
    }
    let big = png(MAX_IMAGE_BYTES + 1);
    let mut a = twin_answer(None, &["a"]);
    a["avatar"] = json!({"cid": bytes_cid(&big), "mimeType": "image/png", "size": MAX_IMAGE_BYTES});
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &a));
    stub.answer(GET_KRYPHOCRON_PROFILE_BLOB, Ok(Answer { status: 200, body: big }));
    p.poll(K, Role::Kryphocron).await;
    assert!(profiles.twins()[0].avatar.is_none(), "over the size");
    let asked = stub.calls_of(GET_KRYPHOCRON_PROFILE_BLOB).len();
    p.poll(K, Role::Kryphocron).await;
    assert_eq!(stub.calls_of(GET_KRYPHOCRON_PROFILE_BLOB).len(), asked + 1, "asked again at the next read");

    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(Some(&img), &["a"])));
    stub.answer(GET_KRYPHOCRON_PROFILE_BLOB, Ok(Answer { status: 200, body: img.clone() }));
    p.poll(K, Role::Kryphocron).await;
    assert_eq!(profiles.twins()[0].avatar.as_deref(), Some(cid.as_str()));
    let blob = &stub.calls_of(GET_KRYPHOCRON_PROFILE_BLOB).last().cloned().expect("asked");
    assert_eq!(blob.url, format!("https://twin.cairn.example/xrpc/{GET_KRYPHOCRON_PROFILE_BLOB}?cid={cid}"));
    assert_eq!(blob.claims["lxm"], GET_KRYPHOCRON_PROFILE_BLOB);
    let held = stub.calls_of(GET_KRYPHOCRON_PROFILE_BLOB).len();
    p.poll(K, Role::Kryphocron).await;
    assert_eq!(stub.calls_of(GET_KRYPHOCRON_PROFILE_BLOB).len(), held, "a held image is not fetched again");

    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(None, &["a"])));
    p.poll(K, Role::Kryphocron).await;
    assert!(profiles.image(K, &cid).is_none(), "no longer named");
    db.drop_db().await;
}

/// The same answer twice is `unchanged`, and only `checkedAt` moves (and
/// is written at most hourly).
#[tokio::test]
async fn an_unchanged_answer_writes_nothing() {
    let Some(db) = fresh_db("profiles_unchanged").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(None, &["a"])));
    let p = poller(&db.pool, &profiles, &stub, Arc::default());
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::OK);
    let first = stored(&db.pool, K).await.expect("kept");
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::UNCHANGED);
    let row = stored(&db.pool, K).await.expect("kept");
    assert_eq!(row, first, "the row is not written again within the hour");
    assert_eq!(profiles.get(K).expect("kept").outcome, outcome::UNCHANGED);
    assert_eq!(profiles.get(K).expect("kept").cid, first.cid);
    db.drop_db().await;
}

/// Each failure keeps the answer and sets the outcome and `failingSince`.
/// Health: a warning after an hour of failures, a note for a service that
/// does not serve its profile, never a problem.
#[tokio::test]
async fn failures_keep_the_answer() {
    let Some(db) = fresh_db("profiles_failures").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    let p = poller(&db.pool, &profiles, &stub, Arc::default());
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(None, &["a"])));
    p.poll(K, Role::Kryphocron).await;
    let good = profiles.get(K).expect("kept");
    // cutover: a 404 from the new name asks the old, which this source
    // does not serve either.
    stub.answer(GET_PRIVATE_PROFILE, Ok(Answer { status: 404, body: Vec::new() }));
    let mut since = None;
    for (a, word) in [
        (error(401, "AuthenticationRequired", "no"), outcome::REFUSED),
        (Ok(Answer { status: 404, body: Vec::new() }), outcome::NOT_SERVED),
        (error(500, "InternalServerError", "x"), outcome::FAILED),
        (Err(CallError::Timeout), outcome::FAILED),
        (Ok(Answer { status: 200, body: b"not json".to_vec() }), outcome::INVALID),
        (Err(CallError::TooLarge), outcome::INVALID),
    ] {
        stub.answer(GET_KRYPHOCRON_PROFILE, a);
        assert_eq!(p.poll(K, Role::Kryphocron).await, word);
        let k = profiles.get(K).expect("kept");
        assert_eq!((k.answer.as_ref(), k.cid.as_ref()), (good.answer.as_ref(), good.cid.as_ref()), "{word}");
        assert!(k.failing_since.is_some());
        since = since.or(k.failing_since);
        assert_eq!(k.failing_since, since, "from the first failure in a row");
    }
    assert_eq!(stored(&db.pool, K).await.expect("kept").outcome, outcome::INVALID);

    // Health over hand-set states.
    let h = Profiles::new(&[(K.to_string(), Role::Kryphocron)]);
    let failing = |word: &str, ago: i64| Kept { outcome: word.to_string(), checked_at: Some(Utc::now()), failing_since: Some(Utc::now() - TimeDelta::minutes(ago)), ..good.clone() };
    for word in [outcome::REFUSED, outcome::FAILED, outcome::INVALID, outcome::NO_ENDPOINT] {
        h.set_for_tests(K, failing(word, 61));
        assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Amber, "{word}");
        h.set_for_tests(K, failing(word, 5));
        assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Info, "{word} under an hour");
    }
    h.set_for_tests(K, failing(outcome::NOT_SERVED, 600));
    assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Info);
    h.set_for_tests(K, Kept { outcome: outcome::UNCHANGED.into(), failing_since: None, ..good.clone() });
    assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Ok);
    db.drop_db().await;
}

/// A public source's definitions: from its stored record, else its PDS's;
/// a missing record is `not_found`.
#[tokio::test]
async fn a_public_source_reads_its_service_record() {
    let Some(db) = fresh_db("profiles_public").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    let records = Arc::new(Records::default());
    let p = poller(&db.pool, &profiles, &stub, Arc::clone(&records));
    assert_eq!(p.poll(P, Role::Public).await, outcome::NOT_FOUND);
    *records.0.lock().expect("lock") = Some(Ok(Some(ListedRecord {
        uri: format!("at://{P}/app.bsky.labeler.service/self"),
        cid: "bafyrecord".into(),
        value: json!({"policies": {"labelValues": ["b", "c"], "labelValueDefinitions": []}}),
    })));
    assert_eq!(p.poll(P, Role::Public).await, outcome::OK);
    assert_eq!(profiles.get(P).expect("kept").label_values(), ["b", "c"]);
    assert_eq!(p.poll(P, Role::Public).await, outcome::UNCHANGED, "the read's own time is not a change");
    assert!(stub.calls().is_empty(), "a public source is never asked for a private profile");
    db.drop_db().await;
}

/// At the start, a kept answer of a DID no longer configured, or kept
/// under another role, is deleted.
#[tokio::test]
async fn moves_and_removals_delete_the_kept_answer() {
    let Some(db) = fresh_db("profiles_moves").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    stub.answer(GET_KRYPHOCRON_PROFILE, answer(200, &twin_answer(None, &["a"])));
    poller(&db.pool, &profiles, &stub, Arc::default()).poll(K, Role::Kryphocron).await;
    assert!(stored(&db.pool, K).await.is_some());
    // K moved to the public list.
    let moved = start(&db.pool, &[(K.to_string(), Role::Public)]).await.expect("start");
    assert!(moved.get(K).is_none() && stored(&db.pool, K).await.is_none());
    assert!(moved.twins().is_empty());
    // Back as a twin, read, then removed.
    let back = start(&db.pool, &sources()).await.expect("start");
    poller(&db.pool, &back, &stub, Arc::default()).poll(K, Role::Kryphocron).await;
    assert!(stored(&db.pool, K).await.is_some());
    let gone = start(&db.pool, &[]).await.expect("start");
    assert!(gone.get(K).is_none() && stored(&db.pool, K).await.is_none());
    db.drop_db().await;
}

/// Umbrae v0.10.0: webp images are taken beside png and jpeg, by their
/// declared type and their bytes.
#[test]
fn webp_images_are_taken() {
    let webp = b"RIFF\x10\x00\x00\x00WEBPVP8 ".to_vec();
    assert_eq!(sniff(&webp), Some("image/webp"));
    assert_eq!(sniff(b"RIFF\x10\x00\x00\x00WAVE"), None, "another RIFF");
    let r = serde_json::json!({"cid": "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku", "mimeType": "image/webp", "size": 12});
    assert_eq!(image_ref(&r).and_then(|v| v["mimeType"].as_str().map(str::to_string)).as_deref(), Some("image/webp"));
}

/// cutover: a cairn before the rename (46f61f9) serves only the old names:
/// the new name's 404 asks the old one, each token's `lxm` the name it
/// calls, and the next read asks the old name alone.
#[tokio::test]
async fn an_old_cairn_is_read_by_the_old_names() {
    let Some(db) = fresh_db("profiles_old_names").await else { return };
    let profiles = start(&db.pool, &sources()).await.expect("start");
    let stub = Arc::new(Stub::default());
    let img = png(100);
    stub.answer(GET_KRYPHOCRON_PROFILE, Ok(Answer { status: 404, body: Vec::new() }));
    stub.answer(GET_KRYPHOCRON_PROFILE_BLOB, error(501, "MethodNotImplemented", "no"));
    stub.answer(GET_PRIVATE_PROFILE, answer(200, &twin_answer(Some(&img), &["a"])));
    stub.answer(GET_PRIVATE_PROFILE_BLOB, Ok(Answer { status: 200, body: img.clone() }));
    let p = poller(&db.pool, &profiles, &stub, Arc::default());
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::OK);
    assert!(profiles.image(K, &bytes_cid(&img)).is_some());
    let method = |c: &crate::moderation::cairn::testing::Seen| c.url.split("/xrpc/").nth(1).unwrap_or_default().split('?').next().unwrap_or_default().to_string();
    let calls: Vec<(String, Value)> = stub.calls().iter().map(|c| (method(c), c.claims["lxm"].clone())).collect();
    for (m, lxm) in &calls {
        assert_eq!(lxm, m, "each token names the method it calls");
    }
    let names: Vec<&str> = calls.iter().map(|(m, _)| m.as_str()).collect();
    assert_eq!(names, [GET_KRYPHOCRON_PROFILE, GET_PRIVATE_PROFILE, GET_KRYPHOCRON_PROFILE_BLOB, GET_PRIVATE_PROFILE_BLOB]);
    // The next read: the old name only.
    assert_eq!(p.poll(K, Role::Kryphocron).await, outcome::UNCHANGED);
    let after: Vec<String> = stub.calls().iter().skip(calls.len()).map(method).collect();
    assert_eq!(after, [GET_PRIVATE_PROFILE]);
    db.drop_db().await;
}
