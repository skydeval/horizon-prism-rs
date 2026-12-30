//! The moderation methods' test fixture: the services' keys and tokens, a
//! served state and one call, and an answer against its lexicon.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::aggregations::ScopeSets;
use crate::honest_501::PublicMessages;
use crate::hydration::testing::hydrator;
use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
use crate::xrpc::RateLimits;
use crate::xrpc::handlers::membership::MembershipSettings;
use crate::xrpc::router::{FinalConfig, finalize, router};

/// The moderation service: repo key seed 20, label key seed 21.
pub(crate) const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
/// A labeler that is not configured, with the same two keys.
pub(crate) const OTHER: &str = "did:plc:oooooooooooooooooooooooo";
pub(crate) const READY: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
pub(crate) const INDEXING: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
pub(crate) const REINDEXING: &str = "did:plc:cccccccccccccccccccccccc";
pub(crate) const PURGING: &str = "did:plc:dddddddddddddddddddddddd";
pub(crate) const ABSENT: &str = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";

pub(crate) fn labeler_iss(did: &str) -> String {
    format!("{did}#atproto_labeler")
}

pub(crate) fn aud() -> String {
    format!("did:web:{AUDIENCE_HOST}")
}

pub(crate) fn fetcher() -> StubFetcher {
    let fetcher = StubFetcher::default();
    for did in [SERVICE, OTHER] {
        fetcher.set_key(did, signing_key(20));
        fetcher.set_label_key(did, signing_key(21));
    }
    fetcher
}

/// A labeler-form token from `iss` for `lxm`, signed with the label key.
pub(crate) fn token(iss: &str, lxm: &str) -> String {
    mint(&signing_key(21), &labeler_iss(iss), &aud(), Some(lxm))
}

pub(crate) fn state(pool: &sqlx::PgPool, fetcher: StubFetcher, services: &[&str]) -> (AppState, impl Sized + use<>) {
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

pub(crate) async fn serve(state: AppState) -> String {
    let app: Router = finalize(router(state.clone()), state, FinalConfig { not_ready_retry_secs: 7, public: PublicMessages::default() });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Status, `Cache-Control` and body of one call with `query`.
pub(crate) async fn call(base: &str, method: &str, query: &str, token: Option<&str>) -> (u16, Option<String>, Value) {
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
pub(crate) fn dead_pool() -> sqlx::PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_lazy("postgres://nobody@127.0.0.1:9/nothing")
        .expect("lazy pool")
}

/// The lexicon's `#restoreState`.
pub(crate) fn restore_state_def() -> Value {
    let text = crate::test_support::repo_text("lexicons/tools/cairn/appview/getRestoreStates.json").expect("in the repository");
    let v: Value = serde_json::from_str(&text).expect("lexicon");
    v["defs"]["restoreState"].clone()
}

/// One answer against the lexicon: every key a property, the required keys
/// there, `state` and `lastAnswer` known values, times ATProto datetimes,
/// and each state's `lastAnswer` and times as the method sends them.
pub(crate) fn conforms(v: &Value) {
    let def = restore_state_def();
    let props = def["properties"].as_object().expect("properties");
    let map = v.as_object().expect("object");
    for key in map.keys() {
        assert!(props.contains_key(key), "{key} is not in #restoreState: {v}");
    }
    for key in def["required"].as_array().expect("required") {
        assert!(map.contains_key(key.as_str().expect("key")), "{key} missing: {v}");
    }
    let known = |field: &str, value: &Value| props[field]["knownValues"].as_array().expect("known").contains(value);
    assert!(known("state", &v["state"]), "{v}");
    if let Some(answer) = map.get("lastAnswer") {
        assert!(known("lastAnswer", answer), "{v}");
    }
    for key in ["changedAt", "updatedAt", "waitingSince", "nextAttemptAt"] {
        if let Some(t) = map.get(key) {
            let t = t.as_str().expect("text");
            assert!(chrono::DateTime::parse_from_rfc3339(t).is_ok() && t.ends_with('Z'), "{key}: {t}");
        }
    }
    let answer = map.get("lastAnswer").and_then(Value::as_str);
    let allowed: &[&str] = match v["state"].as_str().expect("state") {
        "removing" => &["failed"],
        "active" => &[],
        "restoring" => &["takedown", "notFound", "transient", "failed"],
        "restored" => &["found", "deleted", "gone", "notFound", "refused"],
        "abandoned" => &["takedown"],
        _ => {
            assert_eq!(map.len(), 2, "none carries the subject alone: {v}");
            &[]
        }
    };
    match v["state"].as_str() {
        Some("restored" | "abandoned") => assert!(answer.is_some_and(|a| allowed.contains(&a)), "{v}"),
        _ => assert!(answer.is_none_or(|a| allowed.contains(&a)), "{v}"),
    }
    if answer == Some("deleted") {
        assert!(!crate::moderation::subscriber::kryphocron_subject(v["subject"].as_str().expect("subject")), "no kryphocron row reads deleted: {v}");
    }
    let state = v["state"].as_str().expect("state");
    assert!(state == "restoring" || !map.contains_key("waitingSince"), "{v}");
    assert_eq!(map.contains_key("nextAttemptAt"), state == "removing" || state == "restoring", "{v}");
    assert_eq!(map.contains_key("changedAt"), state != "none", "{v}");
}
