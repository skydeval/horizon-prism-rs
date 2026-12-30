//! `app.nearhorizon.server.getPublicFeatures`: what a signed-out visitor
//! may use on this Prism.
//!
//! - Query (GET), no authentication (an `Authorization` header is not
//!   read), no parameters. Rate class `read`, per address.
//! - Output `{features: string[]}`, always `200`, `{features: []}` when
//!   there is nothing: never `404` or `501`, in every public-indexing mode.
//!   A client takes a missing entry in a `200` as no, and no answer at all
//!   as an older Prism.
//! - Entries: `amp`, while `music.access` is `everyone`; `umbrae.open`,
//!   while open Umbrae is on (sign in to post with Umbrae here); `invites`,
//!   while members may invite (a code may be entered at sign-up). Never
//!   `music.*`: the music modules are members-only.
//! - `Cache-Control: public, max-age=60`: a switch, so an operator turning
//!   one off sees it take effect within a minute.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;

use super::membership::{FEATURE_AMP, FEATURE_INVITES, FEATURE_UMBRAE_OPEN};
use crate::admin::settings::LiveValues;
use crate::config::MusicAccess;
use crate::xrpc::AppState;
use crate::xrpc::auth::request_ip;
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::Family;

pub const GET_PUBLIC_FEATURES: &str = "app.nearhorizon.server.getPublicFeatures";
/// Its `Cache-Control`.
pub const CACHE_CONTROL: &str = "public, max-age=60";

/// The features a signed-out visitor may use, from the live values;
/// `umbrae` is `[umbrae] enabled`.
#[must_use]
pub fn public_features(live: &LiveValues, umbrae: bool) -> Vec<&'static str> {
    let mut out = Vec::new();
    if live.music_access == MusicAccess::Everyone {
        out.push(FEATURE_AMP);
    }
    if umbrae && live.umbrae_open_access {
        out.push(FEATURE_UMBRAE_OPEN);
    }
    if live.invites.enabled {
        out.push(FEATURE_INVITES);
    }
    out
}

/// `GET getPublicFeatures` → `{features}`.
pub async fn get_public_features(State(app): State<AppState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Result<Response, XrpcError> {
    let ip = request_ip(&app, &headers, peer);
    app.limits.charge(GET_PUBLIC_FEATURES, Family::Read, None, ip)?;
    let features = public_features(&app.hydrator.live().load(), app.membership.umbrae);
    let mut r = Json(json!({ "features": features })).into_response();
    r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL));
    Ok(r)
}

/// The route, merged into the app by `serve`.
pub fn router(app: AppState) -> Router {
    Router::new().route(&crate::admin::usage::path("server", GET_PUBLIC_FEATURES), get(get_public_features)).with_state(app)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;

    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::hydration::testing::{hydrator, set_mode};
    use crate::indexing::PublicMode;
    use crate::kryphocron_glue::jwt::testing::{StubFetcher, verifier};
    use crate::test_support::fresh_db;
    use crate::xrpc::RateLimits;

    /// `umbrae.open` while open Umbrae is on, with Umbrae itself on.
    #[test]
    fn umbrae_open_follows_its_switch() {
        let mut live = LiveValues::from_file(&crate::config::FileConfig::default());
        assert!(public_features(&live, true).is_empty());
        live.umbrae_open_access = true;
        assert_eq!(public_features(&live, true), ["umbrae.open"]);
        assert!(public_features(&live, false).is_empty(), "Umbrae off");
        live.invites.enabled = true;
        assert_eq!(public_features(&live, false), ["invites"], "invites follow their switch");
    }

    /// The lexicon text lists what is served: `umbrae.open` in both
    /// answers, and `permissions.umbrae` in getMembership's.
    #[test]
    fn the_lexicons_name_open_umbrae() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../lexicons/app/nearhorizon");
        let read = |f: &str| -> Option<Value> { std::fs::read_to_string(dir.join(f)).ok().map(|t| serde_json::from_str(&t).expect("valid JSON")) };
        let (Some(public), Some(membership)) = (read("server/getPublicFeatures.json"), read("actor/getMembership.json")) else {
            eprintln!("lexicons not found; skipping");
            return;
        };
        let known = &public["defs"]["main"]["output"]["schema"]["properties"]["features"]["items"]["knownValues"];
        assert!(known.as_array().is_some_and(|k| k.contains(&json!("umbrae.open"))), "{known}");
        let features = membership["defs"]["main"]["output"]["schema"]["properties"]["features"]["description"].as_str().unwrap_or_default();
        assert!(features.contains("'umbrae.open'"));
        assert_eq!(membership["defs"]["permissions"]["properties"]["umbrae"]["type"], "boolean");
    }

    /// `amp` while `music.access` is `everyone`, else `[]`; always `200`
    /// and public for a minute, signed in or not, a bad token ignored, in
    /// every public-indexing mode.
    #[tokio::test]
    async fn get_public_features_always_answers() {
        let Some(db) = fresh_db("xrpc_get_public_features").await else {
            return;
        };
        let (auth, _drainer) = verifier(StubFetcher::default(), 10, 4);
        let h = hydrator(&db.pool, ScopeSets::default());
        let live = h.live().clone();
        let scope = h.scope().clone();
        let app = AppState {
            hydrator: h,
            auth: Arc::new(auth),
            limits: RateLimits::new(),
            enroller: None,
            trusted_proxy: "172.30.0.10".parse().expect("ip"),
            did_document: Arc::new(json!({})),
            membership: Default::default(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let routes = router(app);
        tokio::spawn(async move {
            axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
        });
        let client = reqwest::Client::new();
        let ask = |token: Option<&'static str>| {
            let (client, base) = (client.clone(), base.clone());
            async move {
                let mut req = client.get(format!("{base}/xrpc/{GET_PUBLIC_FEATURES}"));
                if let Some(t) = token {
                    req = req.header("authorization", format!("Bearer {t}"));
                }
                let r = req.send().await.expect("request");
                let cache = r.headers().get("cache-control").and_then(|v| v.to_str().ok()).map(str::to_string);
                (r.status().as_u16(), cache, r.json::<Value>().await.expect("json"))
            }
        };
        let public = Some(CACHE_CONTROL.to_string());
        live.update(|v| v.music_access = MusicAccess::Everyone);
        assert_eq!(ask(None).await, (200, public.clone(), json!({"features": ["amp"]})), "everyone");
        assert_eq!(ask(Some("not-a-token")).await, (200, public.clone(), json!({"features": ["amp"]})), "no authentication");
        for access in [MusicAccess::Off, MusicAccess::SignedIn, MusicAccess::Members, MusicAccess::List] {
            live.update(|v| {
                v.music_access = access;
                v.music_sync = true;
                v.music_share = true;
            });
            assert_eq!(ask(None).await, (200, public.clone(), json!({"features": []})), "{access:?}");
        }
        live.update(|v| v.music_access = MusicAccess::Everyone);
        for mode in [PublicMode::On, PublicMode::Off, PublicMode::Draining, PublicMode::Held, PublicMode::Filling] {
            set_mode(&scope, mode).await;
            assert_eq!(ask(None).await.2, json!({"features": ["amp"]}), "{mode:?}");
        }
        db.drop_db().await;
    }
}
