//! `getMemberships` over HTTP: refusals before any lookup, the answer per
//! `members` row and per public-indexing mode, never enrolling, routing in
//! every mode, and the moderation rate family.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::Router;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::aggregations::ScopeSets;
use crate::aggregations::enroll::AutoEnroller;
use crate::config::AppConfig;
use crate::honest_501::PublicMessages;
use crate::hydration::testing::{exec, hydrator, set_mode};
use crate::identity::{IdentityResolver, IdentitySettings};
use crate::kryphocron_glue::jwt::tests::{AUDIENCE_HOST, StubFetcher, mint, mint_claims, signing_key, verifier};
use crate::net::{Intent, Transports};
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::fresh_db;
use crate::xrpc::RateLimits;
use crate::xrpc::handlers::membership::{GET_MEMBERSHIP, MembershipSettings};
use crate::xrpc::router::{FinalConfig, finalize, router};

/// The moderation service: repo key seed 20, label key seed 21.
pub(super) const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
/// A labeler that is not configured, with the same two keys.
pub(super) const OTHER: &str = "did:plc:oooooooooooooooooooooooo";
pub(super) const READY: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const INDEXING: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const REINDEXING: &str = "did:plc:cccccccccccccccccccccccc";
const PURGING: &str = "did:plc:dddddddddddddddddddddddd";
const ABSENT: &str = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";

pub(super) fn labeler_iss(did: &str) -> String {
    format!("{did}#atproto_labeler")
}

pub(super) fn aud() -> String {
    format!("did:web:{AUDIENCE_HOST}")
}

pub(super) fn fetcher() -> StubFetcher {
    let fetcher = StubFetcher::default();
    for did in [SERVICE, OTHER] {
        fetcher.set_key(did, signing_key(20));
        fetcher.set_label_key(did, signing_key(21));
    }
    fetcher
}

/// A labeler-form token from `iss` for `lxm`, signed with the label key.
pub(super) fn token(iss: &str, lxm: &str) -> String {
    mint(&signing_key(21), &labeler_iss(iss), &aud(), Some(lxm))
}

pub(super) fn state(pool: &sqlx::PgPool, fetcher: StubFetcher, services: &[&str]) -> (AppState, impl Sized + use<>) {
    let (auth, drainer) = verifier(fetcher, 100, 16);
    let services: Vec<String> = services.iter().map(|s| (*s).to_string()).collect();
    let state = AppState {
        hydrator: hydrator(pool, ScopeSets::default()),
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: MembershipSettings::default().with_moderation_services(&services),
    };
    (state, drainer)
}

pub(super) async fn serve(state: AppState) -> String {
    let app: Router = finalize(router(state.clone()), state, FinalConfig { not_ready_retry_secs: 7, public: PublicMessages::default() });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Status, `Cache-Control` and body of one call with `query`.
pub(super) async fn call(base: &str, method: &str, query: &str, token: Option<&str>) -> (u16, Option<String>, Value) {
    let mut req = reqwest::Client::new().get(format!("{base}/xrpc/{method}{query}"));
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let r = req.send().await.expect("request");
    let status = r.status().as_u16();
    let cache = r.headers().get("cache-control").map(|v| v.to_str().expect("ascii").to_string());
    (status, cache, r.json().await.unwrap_or(Value::Null))
}

/// A pool whose server does not exist: any statement fails, so the
/// handler would answer 500. A 401 from it ran no statement.
pub(super) fn dead_pool() -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_lazy("postgres://nobody@127.0.0.1:9/nothing")
        .expect("lazy pool")
}

/// Refusals come before any lookup. No token, a caller not configured
/// (bare or labeler form), and an empty list answer 401 with no resolution
/// and no statement; so does a malformed request from such a caller, never
/// 400. A configured caller with a bad signature is resolved (the stand-in
/// for the identity cache) and still runs no statement. The positive
/// controls: a configured caller's empty batch is 200 with no statement,
/// and its first statement meets the dead pool as a 500.
#[tokio::test]
async fn refusals_come_before_any_lookup() {
    let pool = dead_pool();
    let fetcher = fetcher();
    let (configured, _d1) = state(&pool, fetcher.clone(), &[SERVICE]);
    let (empty, _d2) = state(&pool, fetcher.clone(), &[]);
    let (base, empty_base) = (serve(configured).await, serve(empty).await);
    let malformed = ["?dids=not-a-did".to_string(), format!("?{}", (0..101).map(|i| format!("dids=did:plc:{i:0>24}")).collect::<Vec<_>>().join("&")), "?dids=did:plc:x&author=did:plc:y".to_string()];

    for query in std::iter::once(String::new()).chain(malformed.iter().cloned()) {
        let (status, cache, v) = call(&base, GET_MEMBERSHIPS, &query, None).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("AuthRequired")), "{query}");
        assert_eq!(cache, None, "{query}");
        for t in [token(OTHER, GET_MEMBERSHIPS), mint(&signing_key(20), OTHER, &aud(), Some(GET_MEMBERSHIPS))] {
            let (status, _, v) = call(&base, GET_MEMBERSHIPS, &query, Some(&t)).await;
            assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{query}");
        }
        let (status, _, v) = call(&empty_base, GET_MEMBERSHIPS, &query, Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "empty list {query}");
    }
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0, "nothing resolved for a caller not configured");

    // A configured DID with a bad signature: resolved, refused, no statement.
    let forged = mint(&signing_key(9), &labeler_iss(SERVICE), &aud(), Some(GET_MEMBERSHIPS));
    let (status, _, v) = call(&base, GET_MEMBERSHIPS, "?dids=did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", Some(&forged)).await;
    assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")));
    assert!(fetcher.calls.load(Ordering::SeqCst) >= 1, "the configured issuer is resolved");

    // The `aud` forms, another moderation method's `lxm`, and the window.
    let now = chrono::Utc::now().timestamp();
    let claims = |aud: String, lxm: &str, window: i64| mint_claims(&signing_key(21), &json!({"iss": labeler_iss(SERVICE), "aud": aud, "lxm": lxm, "iat": now, "exp": now + window}));
    for (t, want) in [
        (claims(aud(), GET_MEMBERSHIPS, 60), 200),
        (claims(format!("{}#bsky_appview", aud()), GET_MEMBERSHIPS, 60), 200),
        (claims(format!("{}#atproto_labeler", aud()), GET_MEMBERSHIPS, 60), 401),
        (claims(aud(), "tools.cairn.appview.getRecordVersions", 60), 401),
        (claims(aud(), "tools.cairn.appview.listPrivatePosts", 60), 401),
        (claims(aud(), GET_MEMBERSHIPS, 3_601), 401),
    ] {
        let (status, cache, v) = call(&base, GET_MEMBERSHIPS, "", Some(&t)).await;
        assert_eq!(status, want, "{v}");
        if want == 200 {
            // The scope probe: no statement at all.
            assert_eq!(cache.as_deref(), Some(CACHE_CONTROL));
            assert_eq!(v["memberships"], json!([]), "{v}");
        }
    }
    // Malformed parameters from the configured caller: 400, after auth.
    for query in &malformed[..2] {
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, query, Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{query}");
    }
    // The first statement meets the dead pool.
    let (status, _, v) = call(&base, GET_MEMBERSHIPS, "?dids=did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!((status, v["error"].as_str()), (500, Some("InternalServerError")), "{v}");
}

/// A kryphocron service (`moderation.kryphocron_services`), bare or in the
/// labeler form, is refused on `getMemberships` before anything is resolved
/// or read; the same token from a public service is accepted. Its list is
/// kept apart from the public one. (The other moderation methods answer
/// 501 to everyone until they ship.)
#[tokio::test]
async fn a_kryphocron_service_is_refused_here() {
    let pool = dead_pool();
    let fetcher = fetcher();
    let (mut s, _d) = state(&pool, fetcher.clone(), &[SERVICE]);
    s.membership = s.membership.clone().with_kryphocron_services(&[OTHER.to_string()]);
    assert_eq!(&*s.membership.moderation_services, [SERVICE.to_string()]);
    assert_eq!(&*s.membership.kryphocron_services, [OTHER.to_string()]);
    let base = serve(s).await;
    for t in [token(OTHER, GET_MEMBERSHIPS), mint(&signing_key(20), OTHER, &aud(), Some(GET_MEMBERSHIPS))] {
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", Some(&t)).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")));
    }
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0, "nothing resolved for a kryphocron service");
    let (status, _, _) = call(&base, GET_MEMBERSHIPS, "", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!(status, 200, "the public service is accepted");
}

/// A labeler-form token from a configured DID is refused on the core
/// routes, `getTimeline` and `getMembership`.
#[tokio::test]
async fn labeler_tokens_are_refused_on_core_routes() {
    let pool = dead_pool();
    let (s, _d) = state(&pool, fetcher(), &[SERVICE]);
    let base = serve(s).await;
    for method in ["app.bsky.feed.getTimeline", GET_MEMBERSHIP] {
        let (status, _, v) = call(&base, method, "", Some(&token(SERVICE, method))).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{method}: {v}");
    }
}

/// `publicScope` per public-indexing mode, read from the mode's mirror.
#[tokio::test]
async fn public_scope_follows_the_mode() {
    use crate::indexing::PublicMode;

    let pool = dead_pool();
    let (s, _d) = state(&pool, fetcher(), &[SERVICE]);
    let scope = s.hydrator.scope().clone();
    let base = serve(s).await;
    for (mode, want) in [
        (PublicMode::On, "community"),
        (PublicMode::Filling, "community"),
        (PublicMode::Draining, "kryphocron_only"),
        (PublicMode::Off, "kryphocron_only"),
        (PublicMode::Held, "kryphocron_only"),
    ] {
        set_mode(&scope, mode).await;
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!((status, v), (200, json!({"publicScope": want, "memberships": []})), "{mode:?}");
    }
}

/// Each `members` state's status, duplicates once in first-asked order,
/// the 100-DID cap, a malformed DID after auth, and the bare form of `iss`.
#[tokio::test]
async fn statuses_follow_the_members_rows() {
    let Some(db) = fresh_db("moderation_get_memberships").await else {
        return;
    };
    let p = &db.pool;
    let (s, _d) = state(p, fetcher(), &[SERVICE]);
    let scope = s.hydrator.scope().clone();
    let base = serve(s).await;
    exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{READY}', 'admin', now(), now())")).await;
    exec(p, &format!("INSERT INTO members (did, source) VALUES ('{INDEXING}', 'admin')")).await;
    exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{REINDEXING}', 'admin', NULL, now() - interval '1 day')")).await;
    exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{PURGING}', 'admin', now(), now())")).await;
    // A removed member whose purge is running has lost its row.
    let purger = crate::aggregations::purge::Purger::new(p.clone(), scope.clone(), Arc::new(KryphocronPrivateTier));
    purger.marker(PURGING, crate::aggregations::scope_state::PurgeKind::MemberRemoved).await.expect("marker");
    assert!(scope.read_guard().await.purge_kind(PURGING).is_some(), "the marker is held");

    let asked = [ABSENT, READY, INDEXING, READY, REINDEXING, PURGING, ABSENT];
    let query = format!("?{}", asked.iter().map(|d| format!("dids={d}")).collect::<Vec<_>>().join("&"));
    let (status, cache, v) = call(&base, GET_MEMBERSHIPS, &query, Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!((status, cache.as_deref()), (200, Some(CACHE_CONTROL)), "{v}");
    assert_eq!(
        v["memberships"],
        json!([
            {"did": ABSENT, "status": "notMember"},
            {"did": READY, "status": "member"},
            {"did": INDEXING, "status": "indexing"},
            {"did": REINDEXING, "status": "reindexing"},
            {"did": PURGING, "status": "notMember"},
        ])
    );
    // The bare form of `iss`, signed with the repo key, is served the same.
    let bare = mint(&signing_key(20), SERVICE, &aud(), Some(GET_MEMBERSHIPS));
    let (status, _, again) = call(&base, GET_MEMBERSHIPS, &query, Some(&bare)).await;
    assert_eq!((status, &again["memberships"]), (200, &v["memberships"]));

    // 100 DIDs are answered; 101 is 400, as is a malformed DID.
    let hundred: Vec<String> = (0..100).map(|i| format!("did:plc:{i:0>24}")).collect();
    let q = |dids: &[String]| format!("?{}", dids.iter().map(|d| format!("dids={d}")).collect::<Vec<_>>().join("&"));
    let (status, _, v) = call(&base, GET_MEMBERSHIPS, &q(&hundred), Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!((status, v["memberships"].as_array().map(Vec::len)), (200, Some(100)));
    let mut over = hundred.clone();
    over.push(READY.to_string());
    for query in [q(&over), format!("?dids={READY}&dids=at://{READY}")] {
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, &query, Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    }
    db.drop_db().await;
}

/// `getMemberships` never enrolls the DID it is asked about: with
/// auto-join on, the call leaves no row anywhere for it and asks the
/// enroller nothing. The positive control: `getMembership` called by that
/// DID goes through the enroller, which remembers its refusal.
#[tokio::test]
async fn get_memberships_never_enrolls() {
    let Some(db) = fresh_db("moderation_never_enrolls").await else {
        return;
    };
    let p = &db.pool;
    let lookup = |var: &str| -> Option<String> {
        match var {
            "APP_PUBLIC_HOSTNAME" => Some(AUDIENCE_HOST.to_string()),
            "APP_DATABASE_URL" => Some("postgres://prism@db:5432/prism".to_string()),
            "APP_REDIS_URL" => Some("redis://redis:6379".to_string()),
            "APP_SERVICE_SIGNING_KEY_HEX" | "APP_CORRELATION_KEY_HEX" | "APP_PRIVATE_CURSOR_KEY_HEX" => Some("07".repeat(32)),
            _ => None,
        }
    };
    let cfg = AppConfig::from_parts("[community]\nauto_enroll = true\n", &lookup).expect("config");
    let fetcher = fetcher();
    fetcher.set_key(ABSENT, signing_key(4));
    let (mut s, _d) = state(p, fetcher, &[SERVICE]);
    let scope = s.hydrator.scope().clone();
    let resolver = IdentityResolver::new(Transports::loopback_for_tests(), p.clone(), IdentitySettings::from_app(&cfg), Arc::new(scope.clone()), Intent::Internal);
    let enroller = AutoEnroller::new(&cfg, p.clone(), scope, Arc::new(KryphocronPrivateTier), resolver);
    s.enroller = Some(enroller.clone());
    let base = serve(s).await;

    let (status, _, v) = call(&base, GET_MEMBERSHIPS, &format!("?dids={ABSENT}"), Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!((status, &v["memberships"]), (200, &json!([{"did": ABSENT, "status": "notMember"}])));
    for table in ["members", "backfill_jobs", "identity_refresh", "scope_dids", "did_cache"] {
        let rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}")).fetch_one(p).await.expect(table);
        assert_eq!(rows, 0, "{table}");
    }
    assert_eq!(enroller.cached_refusal_for_tests(ABSENT).await, None, "the enroller was not asked");

    let own = mint(&signing_key(4), ABSENT, &aud(), Some(GET_MEMBERSHIP));
    let (status, _, v) = call(&base, GET_MEMBERSHIP, "", Some(&own)).await;
    assert_eq!((status, &v["status"]), (200, &json!("notEligible")), "{v}");
    assert!(enroller.cached_refusal_for_tests(ABSENT).await.is_some(), "getMembership went through the enroller");
    db.drop_db().await;
}

/// Routed in every public-indexing mode, never the endpoint gate's 501; in
/// `KEPT_METHODS` and `SERVED` (the `moderation` family, not anonymous);
/// charged to the moderation service's DID, apart from every other class.
#[tokio::test]
async fn routed_in_every_mode_and_charged_by_the_callers_did() {
    use crate::indexing::PublicMode;
    use crate::xrpc::rate_limit::SERVED;

    assert!(crate::honest_501::KEPT_METHODS.contains(&GET_MEMBERSHIPS));
    assert!(crate::honest_501::public_method(GET_MEMBERSHIPS).is_none());
    let served = SERVED.iter().find(|s| s.nsid == GET_MEMBERSHIPS).expect("served");
    assert_eq!((served.family, served.anonymous), (Family::Moderation, false));

    let pool = dead_pool();
    let (mut s, _d) = state(&pool, fetcher(), &[SERVICE, OTHER]);
    let limits = crate::config::FileConfig::parse("[rate_limits.moderation]\nper_sec = 0.001\nburst = 3\n").expect("parse");
    s.limits = RateLimits::from_config(&limits.rate_limits);
    let scope = s.hydrator.scope().clone();
    let base = serve(s).await;
    // Registered for the admin UI's endpoint usage, as the main router's.
    assert!(crate::admin::usage::registered().iter().any(|(n, r)| n == GET_MEMBERSHIPS && *r == "app"));
    for mode in [PublicMode::On, PublicMode::Off, PublicMode::Draining, PublicMode::Held, PublicMode::Filling] {
        set_mode(&scope, mode).await;
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", None).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("AuthRequired")), "{mode:?}: the handler's own answer");
    }
    // Burst 3 per DID: the fourth call of one service is limited, another
    // service's is not.
    for _ in 0..3 {
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!(status, 200, "{v}");
    }
    let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
    assert_eq!((status, v["error"].as_str()), (429, Some("RateLimitExceeded")));
    let (status, _, _) = call(&base, GET_MEMBERSHIPS, "", Some(&token(OTHER, GET_MEMBERSHIPS))).await;
    assert_eq!(status, 200);
    // The other two moderation methods are not routed yet: the router's 501.
    for method in ["tools.cairn.appview.getRecordVersions", "tools.cairn.appview.listPrivatePosts"] {
        let (status, _, v) = call(&base, method, "", Some(&token(SERVICE, method))).await;
        assert_eq!((status, v["error"].as_str()), (501, Some("MethodNotImplemented")), "{method}");
    }
}

/// A caller an enforced takedown names (a service's `!takedown` or
/// `!suspend`, the operator's `!takedown`) is refused `400 AccountTakedown`
/// by a public authenticated method and by the entry points that
/// authenticate directly, on both of `authenticate_for`'s success paths
/// (a fresh verification and a caller the backstop verified), with one
/// probe statement per request; after the negation it is served.
/// Anonymous requests run no probe, and the moderation methods are not
/// refused for their caller's labels.
#[tokio::test]
async fn a_taken_down_caller_is_refused() {
    use crate::test_support::noted::Noted;
    use crate::xrpc::auth::authenticate;
    use crate::xrpc::backstop::{self, Selected};

    let Some(db) = fresh_db("moderation_caller_refused").await else {
        return;
    };
    let p = &db.pool;
    crate::moderation::sources::sync(p, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind");
    let fetcher = fetcher();
    fetcher.set_key(READY, signing_key(4));
    let (s, _d) = state(p, fetcher, &[SERVICE]);
    let state_for_direct = s.clone();
    let base = serve(s).await;
    exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{READY}', 'admin', now(), now())")).await;
    let own = |method: &str| mint(&signing_key(4), READY, &aud(), Some(method));
    let methods = ["app.bsky.feed.getTimeline", GET_MEMBERSHIP];
    let service_label = |subject: &'static str, val: &'static str| async move {
        sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, $3, false, now(), true, 1)")
            .bind(SERVICE)
            .bind(subject)
            .bind(val)
            .execute(p)
            .await
            .expect("label");
    };
    for method in methods {
        let (status, _, v) = call(&base, method, "", Some(&own(method))).await;
        assert_ne!(v["error"], "AccountTakedown", "{method}: {status} {v}");
    }
    for label in 0..3 {
        match label {
            0 => service_label(READY, "!takedown").await,
            1 => service_label(READY, "!suspend").await,
            _ => exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{READY}', '!takedown')")).await,
        }
        for method in methods {
            let noted = Noted::start();
            let (status, _, v) = call(&base, method, "", Some(&own(method))).await;
            assert_eq!((status, v["error"].as_str()), (400, Some("AccountTakedown")), "label {label}: {method}: {v}");
            assert_eq!(v["message"], "Account has been suspended");
            assert_eq!(noted.take().iter().filter(|n| **n == "caller_takedown_probe").count(), 1, "label {label}: {method}");
        }
        // The backstop's already-verified caller is refused too.
        let authorization = format!("Bearer {}", own(GET_MEMBERSHIP));
        let caller = state_for_direct.auth.verify(Some(&authorization), GET_MEMBERSHIP).await.expect("verifies");
        let selected = Selected::verified_for_tests("203.0.113.9".parse().expect("ip"), &authorization, caller);
        let refused = backstop::scope(selected, authenticate(&state_for_direct, Some(&authorization), GET_MEMBERSHIP)).await;
        assert_eq!(refused.map(|c| c.did).map_err(|e| e.error), Err("AccountTakedown"), "label {label}");
        // The moderation methods are not refused for their caller's labels.
        exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{SERVICE}', '!takedown') ON CONFLICT DO NOTHING")).await;
        let (status, _, _) = call(&base, GET_MEMBERSHIPS, "", Some(&token(SERVICE, GET_MEMBERSHIPS))).await;
        assert_eq!(status, 200, "label {label}");
        exec(p, "DELETE FROM external_labels").await;
        exec(p, "DELETE FROM labels").await;
        for method in methods {
            let (_, _, v) = call(&base, method, "", Some(&own(method))).await;
            assert_ne!(v["error"], "AccountTakedown", "after the negation: {method}");
        }
        let authorization = format!("Bearer {}", own(GET_MEMBERSHIP));
        let caller = state_for_direct.auth.verify(Some(&authorization), GET_MEMBERSHIP).await.expect("verifies");
        let selected = Selected::verified_for_tests("203.0.113.9".parse().expect("ip"), &authorization, caller);
        let served = backstop::scope(selected, authenticate(&state_for_direct, Some(&authorization), GET_MEMBERSHIP)).await;
        assert_eq!(served.map(|c| c.did).map_err(|e| e.error), Ok(READY.to_string()));
    }
    // An anonymous request runs no probe (the profile it asks for is not
    // the taken-down account's).
    service_label(READY, "!takedown").await;
    let noted = Noted::start();
    let (status, _, v) = call(&base, "app.bsky.actor.getProfile", &format!("?actor={INDEXING}"), None).await;
    assert_ne!(v["error"], "AccountTakedown", "{status} {v}");
    assert!(!noted.take().contains(&"caller_takedown_probe"));
    db.drop_db().await;
}

/// Every entry point that authenticates a caller does it through
/// `authenticate` or `authenticate_for`, which refuse a taken-down caller:
/// none verifies a caller's token on its own. The two other verifications
/// are not of a caller: the operator health detail, and a system account's
/// proof.
#[test]
fn every_entry_point_authenticates_through_the_probe() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for (file, needle) in [
        ("xrpc/auth.rs", "authenticate(state, authorization, method)"),
        ("xrpc/handlers/membership.rs", "authenticate(&s, authorization, GET_MEMBERSHIP)"),
        ("xrpc/handlers/index.rs", "authenticate(&s.app, authorization, REQUEST_RECORD)"),
        ("refract/handlers.rs", "authenticate(&s.app, authorization, method)"),
        ("system_accounts/handlers.rs", "authenticate(&s.app, authorization, method)"),
        ("threadlens/handlers.rs", "authenticate(&s.app, authorization, method)"),
        ("plural/handlers.rs", "authenticate(&s.app, authorization, method)"),
        ("services/proxy.rs", "authenticate_for(&self.app, Some(raw), &self.nsid, Some(fragments))"),
    ] {
        let text = std::fs::read_to_string(root.join(file)).expect(file);
        assert!(text.contains(needle), "{file} authenticates through the probe");
    }
    let mut direct = Vec::new();
    let mut dirs = vec![root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("dir") {
            let path = entry.expect("entry").path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
            if path.is_dir() {
                if name != "tests" {
                    dirs.push(path);
                }
            } else if path.extension().is_some_and(|e| e == "rs") && name != "tests.rs" && !name.ends_with("_tests.rs") {
                let text = std::fs::read_to_string(&path).expect("read");
                let text = text.split("#[cfg(test)]\nmod tests").next().unwrap_or_default();
                for needle in [".auth.verify(", ".auth.verify_for("] {
                    if text.contains(needle) {
                        direct.push(path.strip_prefix(&root).expect("under src").to_string_lossy().replace('\\', "/"));
                    }
                }
            }
        }
    }
    direct.sort();
    direct.dedup();
    assert_eq!(direct, ["serve/health.rs", "system_accounts/handlers.rs", "xrpc/auth.rs"], "only the listed verifications");
}

#[test]
fn statuses_and_scopes_in_words() {
    use crate::indexing::PublicMode;

    assert_eq!([status(true, true), status(true, false), status(false, true), status(false, false)], ["member", "member", "reindexing", "indexing"]);
    assert_eq!(public_scope(PublicMode::Filling), "community");
    assert_eq!(public_scope(PublicMode::Held), "kryphocron_only");
}
