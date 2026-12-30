//! `getMemberships` beside a purge and the enroller, with the real private
//! tier.

use std::sync::Arc;

use serde_json::json;

use crate::xrpc::handlers::moderation::*;
use crate::xrpc::handlers::moderation::testing::*;
use crate::aggregations::enroll::AutoEnroller;
use crate::config::AppConfig;
use crate::hydration::testing::exec;
use crate::identity::{IdentityResolver, IdentitySettings};
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, mint, signing_key};
use crate::net::{Intent, Transports};
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::fresh_db;
use crate::xrpc::handlers::membership::GET_MEMBERSHIP;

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
