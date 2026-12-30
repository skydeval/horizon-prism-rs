use std::sync::Arc;

use super::*;
use crate::aggregations::ScopeSets;
use crate::hydration::testing::{exec, hydrator};
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::test_support::fresh_db;
use crate::xrpc::RateLimits;
use crate::xrpc::handlers::membership::MembershipSettings;

const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
const DAVE: &str = "did:plc:dddddddddddddddddddddddd";
const PEOPLE: [&str; 4] = [ALICE, BOB, CAROL, DAVE];

async fn serve(app: AppState) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let routes = router(app);
    tokio::spawn(async move {
        axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Over HTTP, with invites on: a member's status, codes and their share
/// links; a redeem answering `getMembership`'s view and indexing; the new
/// member sees who invited them and the inviter who used their code, and
/// nobody else sees either; refusals by name; a deleted account shown
/// without handle or DID; a refresh queued for a shown non-member; with
/// the switch off, status still answers and the rest refuse.
#[tokio::test]
async fn invite_methods_over_http() {
    let Some(db) = fresh_db("xrpc_invite_http").await else {
        return;
    };
    let p = &db.pool;
    for did in [ALICE, CAROL] {
        exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{did}', 'admin', now(), now() - interval '400 days')")).await;
    }
    exec(p, "UPDATE invite_instance SET first_enabled_at = now() - interval '400 days'").await;
    let fetcher = StubFetcher::default();
    for (i, did) in PEOPLE.into_iter().enumerate() {
        fetcher.set_key(did, signing_key(u8::try_from(i).expect("small") + 3));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let mut sets = ScopeSets::default();
    sets.members.insert(ALICE.into());
    sets.members.insert(CAROL.into());
    let membership = MembershipSettings::default().with_public_host("prism.example.com");
    membership.live.update(|v| v.invites.enabled = true);
    let live = membership.live.clone();
    let app = AppState {
        hydrator: hydrator(p, sets),
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership,
    };
    let base = serve(app).await;
    let client = reqwest::Client::new();
    let aud = format!("did:web:{AUDIENCE_HOST}");
    let call = |who: &'static str, method: &'static str, body: Option<Value>| {
        let i = u8::try_from(PEOPLE.iter().position(|d| *d == who).expect("known")).expect("small");
        let token = mint(&signing_key(i + 3), who, &aud, Some(method));
        let (client, base) = (client.clone(), base.clone());
        async move {
            let req = if matches!(method, CREATE_CODE | REDEEM) {
                client.post(format!("{base}/xrpc/{method}")).json(&body.unwrap_or(json!({})))
            } else {
                client.get(format!("{base}/xrpc/{method}"))
            };
            let r = req.header("authorization", format!("Bearer {token}")).send().await.expect("request");
            let status = r.status().as_u16();
            let retry = r.headers().get("retry-after").map(|v| v.to_str().expect("ascii").to_string());
            let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
            (status, retry, cache, r.json::<Value>().await.unwrap_or(Value::Null))
        }
    };

    let (status, _, cache, v) = call(ALICE, GET_STATUS, None).await;
    assert_eq!((status, cache.as_deref()), (200, Some(CACHE_CONTROL)));
    assert_eq!(v, json!({"available": 5, "maxUnused": 5, "canInvite": true}), "full, nothing next, no inviter");
    let (status, _, _, made) = call(ALICE, CREATE_CODE, None).await;
    assert_eq!(status, 200, "{made}");
    let code = made["code"].as_str().expect("code").to_string();
    assert_eq!(code.len(), 14);
    assert_eq!(made["link"], json!(format!("https://prism.example.com/invite/{code}")));
    // Not a member: no status, no codes.
    assert_eq!(call(BOB, GET_STATUS, None).await.3["error"], "NotEnrolled");
    assert_eq!(call(BOB, CREATE_CODE, None).await.3["error"], "NotEnrolled");

    // Redeemed: getMembership's view, indexing, with Retry-After.
    let (status, retry, _, joined) = call(BOB, REDEEM, Some(json!({"code": code.to_lowercase().replace('-', "")}))).await;
    assert_eq!((status, joined["status"].as_str()), (200, Some("indexing")), "{joined}");
    assert!(retry.is_some());
    assert!(joined["permissions"].get("invites").is_some(), "{joined}");
    let (_, _, _, again) = call(BOB, REDEEM, Some(json!({"code": code}))).await;
    assert_eq!(again["error"], "AlreadyMember");
    let refused = |v: &Value| v["error"].as_str().unwrap_or_default().to_string();
    assert_eq!(refused(&call(DAVE, REDEEM, Some(json!({"code": code}))).await.3), "CodeUsed");
    assert_eq!(refused(&call(DAVE, REDEEM, Some(json!({"code": "not a code"}))).await.3), "InvalidCode");
    assert_eq!(refused(&call(DAVE, REDEEM, Some(json!({}))).await.3), "InvalidRequest");

    // Bob sees who invited him; Alice who used her code; Carol neither.
    let (_, _, _, bob) = call(BOB, GET_STATUS, None).await;
    assert_eq!((bob["invitedBy"].clone(), bob["canInvite"].clone(), bob["reason"].clone()), (json!({"did": ALICE}), json!(false), json!("not_ready")));
    let (_, _, _, codes) = call(ALICE, LIST_CODES, None).await;
    assert_eq!(codes["codes"].as_array().map(Vec::len), Some(1));
    assert_eq!((codes["codes"][0]["state"].clone(), codes["codes"][0]["usedBy"].clone()), (json!("used"), json!({"did": BOB})));
    let (_, _, _, carol) = call(CAROL, GET_STATUS, None).await;
    assert!(carol.get("invitedBy").is_none(), "{carol}");
    assert_eq!(call(CAROL, LIST_CODES, None).await.3, json!({"codes": []}));
    let text = format!("{bob}{carol}{codes}");
    assert!(!text.contains("taken") && !text.contains("disabled") && !text.contains("ended"), "no one's moderation state: {text}");

    // A deleted account: no handle or DID.
    exec(p, &format!("UPDATE member_invites SET account_deleted_at = now() WHERE did = '{BOB}'")).await;
    let (_, _, _, codes) = call(ALICE, LIST_CODES, None).await;
    assert_eq!(codes["codes"][0]["usedBy"], json!({"deleted": true}));
    // A shown inviter who is not a member now is queued for a refresh.
    exec(p, &format!("DELETE FROM members WHERE did = '{ALICE}'")).await;
    call(BOB, GET_STATUS, None).await;
    let reasons: Option<i16> = sqlx::query_scalar("SELECT reasons FROM identity_refresh WHERE did = $1").bind(ALICE).fetch_optional(p).await.expect("refresh");
    assert_eq!(reasons, Some(10));

    // The switch off: status answers, the rest refuse.
    live.update(|v| v.invites.enabled = false);
    let (status, _, _, v) = call(CAROL, GET_STATUS, None).await;
    assert_eq!((status, v["reason"].clone()), (200, json!("switch_off")));
    assert_eq!(refused(&call(CAROL, CREATE_CODE, None).await.3), "InvitesDisabled");
    assert_eq!(refused(&call(DAVE, REDEEM, Some(json!({"code": "ABCD-EFGH-JKMN"}))).await.3), "InvitesDisabled");
    db.drop_db().await;
}
