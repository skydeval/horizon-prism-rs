use std::sync::Arc;

use axum::Router;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::aggregations::ScopeSets;
use crate::honest_501::PublicMessages;
use crate::hydration::testing::{FixedUpstream, exec, hydrator_with};
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::moderation::profiles::testing::{K, P, png, twin_answer};
use crate::moderation::profiles::{Kept, Profiles, answer_cid, bytes_cid};
use crate::moderation::subscriber::Role;
use crate::test_support::fresh_db;
use crate::xrpc::RateLimits;
use crate::xrpc::handlers::membership::MembershipSettings;
use crate::xrpc::router::{FinalConfig, finalize, router};

const READY: &str = "did:plc:rrrrrrrrrrrrrrrrrrrrrrrr";
const NOT_READY: &str = "did:plc:nnnnnnnnnnnnnnnnnnnnnnnn";
const OTHER: &str = "did:plc:oooooooooooooooooooooooo";

async fn serve(state: AppState) -> String {
    let app: Router = finalize(router(state.clone()), state, FinalConfig { not_ready_retry_secs: 7, public: PublicMessages::default() });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

fn kept_twin(img: &[u8]) -> Kept {
    let mut answer = twin_answer(Some(img), &["a", "porn"]);
    answer.as_object_mut().expect("object").remove("did");
    Kept {
        role: Role::Kryphocron,
        cid: Some(answer_cid(&answer)),
        answer: Some(answer),
        fetched_at: Some(chrono::Utc::now()),
        checked_at: Some(chrono::Utc::now()),
        outcome: "ok".into(),
        failing_since: None,
    }
}

/// Two servers over one database: one with `K` configured and read, one
/// without.
struct Fixture {
    db: crate::test_support::TestDb,
    up: Arc<FixedUpstream>,
    with: String,
    without: String,
    img: Vec<u8>,
}

async fn fixture(name: &str) -> Option<Fixture> {
    let db = fresh_db(name).await?;
    let p = &db.pool;
    let mut up = FixedUpstream::default();
    up.records.insert(
        format!("at://{P}/app.bsky.labeler.service/self"),
        json!({"uri": format!("at://{P}/app.bsky.labeler.service/self"), "cid": "bafyp", "value": {"policies": {"labelValues": ["b"]}}}),
    );
    let up = Arc::new(up);
    let fetcher = StubFetcher::default();
    for (i, did) in [READY, NOT_READY, OTHER].into_iter().enumerate() {
        fetcher.set_key(did, signing_key(u8::try_from(i).expect("small") + 3));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{READY}', 'admin', now())")).await;
    exec(p, &format!("INSERT INTO members (did, source) VALUES ('{NOT_READY}', 'admin')")).await;
    let img = png(80);
    let profiles = Profiles::new(&[(K.to_string(), Role::Kryphocron)]);
    profiles.set_for_tests(K, kept_twin(&img));
    profiles.hold_for_tests(K, &bytes_cid(&img), "image/png", img.clone());
    let base = AppState {
        hydrator: hydrator_with(p, ScopeSets::default(), Arc::clone(&up) as Arc<dyn crate::hydration::UpstreamSource>),
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: MembershipSettings::default(),
    };
    let mut with = base.clone();
    with.membership = MembershipSettings::default().with_kryphocron_services(&[K.to_string()]).with_profiles(profiles);
    Some(Fixture { up, with: serve(with).await, without: serve(base).await, img, db })
}

fn token(i: u8, did: &str) -> String {
    mint(&signing_key(i + 3), did, &format!("did:web:{AUDIENCE_HOST}"), Some(GET_SERVICES))
}

async fn services(base: &str, token: Option<&str>, dids: &[&str], detailed: bool) -> (u16, Vec<(String, String)>, Value) {
    let mut q: Vec<(&str, String)> = dids.iter().map(|d| ("dids", (*d).to_string())).collect();
    if detailed {
        q.push(("detailed", "true".into()));
    }
    let mut r = reqwest::Client::new().get(format!("{base}/xrpc/{GET_SERVICES}")).query(&q);
    if let Some(t) = token {
        r = r.header("authorization", format!("Bearer {t}"));
    }
    let r = r.send().await.expect("request");
    let status = r.status().as_u16();
    let mut headers: Vec<(String, String)> = r
        .headers()
        .iter()
        .filter(|(n, _)| *n != "date")
        .map(|(n, v)| (n.to_string(), v.to_str().unwrap_or_default().to_string()))
        .collect();
    headers.sort();
    let mut body: Value = r.json().await.unwrap_or(Value::Null);
    // A record fetched for the request carries the fetch's time.
    for v in body["views"].as_array_mut().into_iter().flatten() {
        if v["creator"]["did"] != K {
            v.as_object_mut().map(|o| o.remove("indexedAt"));
        }
    }
    (status, headers, body)
}

/// A ready member asking for a kryphocron service gets one view built from
/// its kept profile, with no upstream call for it; every other caller gets
/// what a Prism without it configured answers.
#[tokio::test]
async fn a_twins_view_goes_to_ready_members_only() {
    let Some(f) = fixture("xrpc_twin_view").await else { return };
    let ready = token(0, READY);
    f.up.take_modes();
    for detailed in [false, true] {
        let (status, _, body) = services(&f.with, Some(&ready), &[K], detailed).await;
        assert_eq!(status, 200);
        let views = body["views"].as_array().expect("views");
        assert_eq!(views.len(), 1);
        let v = &views[0];
        let kept = kept_twin(&f.img);
        let answer = kept.answer.as_ref().expect("answer");
        let mut want = json!({
            "$type": if detailed { "app.bsky.labeler.defs#labelerViewDetailed" } else { "app.bsky.labeler.defs#labelerView" },
            "uri": format!("at://{K}/app.bsky.labeler.service/self"),
            "cid": kept.cid,
            "creator": {
                "did": K, "handle": "handle.invalid", "displayName": "Twin", "description": "The twin",
                "avatar": format!("https://{AUDIENCE_HOST}/img/labeler/{K}/{}", bytes_cid(&f.img)),
                "associated": {"labeler": true}, "viewer": {}, "labels": [],
            },
            "likeCount": 0, "viewer": {}, "indexedAt": answer["indexedAt"], "labels": [],
        });
        if detailed {
            want["policies"] = answer["policies"].clone();
        }
        assert_eq!(*v, want);
    }
    let modes = f.up.take_modes();
    assert!(!modes.iter().any(|(m, _)| m.contains(K)), "no upstream call for the twin: {modes:?}");

    // Everyone else: what the unconfigured Prism answers, byte for byte.
    let not_ready = token(1, NOT_READY);
    let other = token(2, OTHER);
    for who in [Some(not_ready.as_str()), Some(other.as_str()), None] {
        for dids in [vec![K], vec![K, P]] {
            for detailed in [false, true] {
                let configured = services(&f.with, who, &dids, detailed).await;
                let plain = services(&f.without, who, &dids, detailed).await;
                assert_eq!(configured, plain, "{who:?} {dids:?}");
                assert!(!configured.2["views"].as_array().expect("views").iter().any(|v| v["creator"]["did"] == K));
            }
        }
    }
    // The ready member with both: the twin, then the public one, in order.
    let (_, _, body) = services(&f.with, Some(&ready), &[K, P], false).await;
    let order: Vec<&str> = body["views"].as_array().expect("views").iter().map(|v| v["creator"]["did"].as_str().expect("did")).collect();
    assert_eq!(order, [K, P]);
    f.db.drop_db().await;
}

async fn image(base: &str, did: &str, cid: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let r = reqwest::get(format!("{base}/img/labeler/{did}/{cid}")).await.expect("request");
    let status = r.status().as_u16();
    let mut headers: Vec<(String, String)> = r
        .headers()
        .iter()
        .filter(|(n, _)| ["content-type", "x-content-type-options", "content-security-policy", "cache-control"].contains(&n.as_str()))
        .map(|(n, v)| (n.to_string(), v.to_str().unwrap_or_default().to_string()))
        .collect();
    headers.sort();
    (status, headers, r.bytes().await.expect("body").to_vec())
}

/// The image route: the current avatar is served with its headers; every
/// miss is the same `404`, and a miss runs no gate; a taken-down service's
/// image is the same `404`.
#[tokio::test]
async fn the_image_route_serves_only_current_images() {
    let Some(f) = fixture("xrpc_twin_image").await else { return };
    let cid = bytes_cid(&f.img);
    let (status, headers, body) = image(&f.with, K, &cid).await;
    assert_eq!((status, body), (200, f.img.clone()));
    assert_eq!(
        headers,
        [
            ("cache-control".to_string(), "private, max-age=86400, immutable".to_string()),
            ("content-security-policy".to_string(), "default-src 'none'; sandbox".to_string()),
            ("content-type".to_string(), "image/png".to_string()),
            ("x-content-type-options".to_string(), "nosniff".to_string()),
        ]
    );
    let miss = image(&f.with, "did:web:unknown.example", &cid).await;
    assert_eq!(miss.0, 404);
    let made_up = bytes_cid(b"made up");
    GATED.lock().expect("lock").retain(|d| d != K);
    for (did, c) in [(K, made_up.as_str()), (P, cid.as_str()), ("did:web:unknown.example", made_up.as_str())] {
        let got = image(&f.with, did, c).await;
        assert_eq!((got.0, &got.2), (miss.0, &miss.2), "{did} {c}");
    }
    assert!(!GATED.lock().expect("lock").iter().any(|d| d == K), "a miss runs no gate");
    exec(&f.db.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{K}', '!takedown')")).await;
    let hidden = image(&f.with, K, &cid).await;
    assert_eq!((hidden.0, &hidden.2), (miss.0, &miss.2));
    f.db.drop_db().await;
}
