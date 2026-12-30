//! The connector: the guard before any connection, and the upgrade's
//! `authorization` header against a local handshake (the real `open`
//! refuses loopback, so these drive `upgrade` over an in-memory stream).

use std::sync::Mutex;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use k256::ecdsa::signature::Verifier;
use k256::ecdsa::{Signature, VerifyingKey};
use serde_json::Value;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request as ServerRequest, Response as ServerResponse};
use tokio_tungstenite::tungstenite::http::HeaderMap;

use super::*;
use crate::net::Transports;

const LABELER: &str = "did:web:private-labeler.example";
const URL: &str = "wss://private-labeler.example/xrpc/com.atproto.label.subscribeLabels?cursor=0";

fn key() -> ServiceKey {
    ServiceKey::new("prism.example.com", &[7u8; 32]).expect("key")
}

fn authed() -> AuthedConnector {
    let inner = Arc::new(GuardedConnector::new(Transports::loopback_for_tests().internal().clone(), "test").expect("tls"));
    AuthedConnector::new(inner, key(), LABELER)
}

/// One handshake over an in-memory stream: the headers the server saw, and
/// how the client's upgrade ended. With `refuse`, the server answers 401.
async fn handshake(auth: Option<Auth<'_>>, refuse: bool) -> (HeaderMap, Result<(), String>) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let seen = Arc::new(Mutex::new(HeaderMap::new()));
    let keep = Arc::clone(&seen);
    let srv = tokio::spawn(async move {
        let callback = move |req: &ServerRequest, resp: ServerResponse| -> Result<ServerResponse, ErrorResponse> {
            *keep.lock().expect("lock") = req.headers().clone();
            if refuse {
                let mut no = ErrorResponse::new(None);
                *no.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED;
                return Err(no);
            }
            Ok(resp)
        };
        tokio_tungstenite::accept_hdr_async(server, callback).await.map(|_| ())
    });
    let out = upgrade(client, URL, auth, "test").await.map(|_| ()).map_err(|e| e.to_string());
    let _ = srv.await;
    let headers = seen.lock().expect("lock").clone();
    (headers, out)
}

fn claims(header: &str) -> (Value, String) {
    let token = header.strip_prefix("Bearer ").expect("bearer");
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 3);
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).expect("b64")).expect("json");
    let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(parts[2]).expect("b64")).expect("r||s");
    assert!(signature.normalize_s() == signature, "low-S");
    VerifyingKey::from_sec1_bytes(&key().compressed_public_key())
        .expect("key")
        .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
        .expect("verifies with the published key");
    (claims, token.to_string())
}

/// Only `wss://` is dialled, and only to an address the guard allows:
/// a loopback literal is refused before any connection.
#[tokio::test]
async fn the_guard_applies_before_any_connection() {
    let c = GuardedConnector::new(Transports::loopback_for_tests().internal().clone(), "test").expect("tls");
    for url in ["ws://labeler.example/xrpc/x", "https://labeler.example/", "wss://127.0.0.1/xrpc/x", "wss://[::1]:8443/xrpc/x", "wss://labeler.example/xrpc/x"] {
        assert!(c.connect(url).await.is_err(), "{url}");
        assert!(authed().connect(url).await.is_err(), "{url}");
    }
}

/// Each upgrade of a kryphocron connector carries its own fresh token for
/// the labeler's bare DID and the stream's method, signed with the service
/// key; without `auth` the request carries none.
#[tokio::test]
async fn each_upgrade_carries_a_fresh_token() {
    let c = authed();
    let auth = || c.authorization();
    let mut jtis = Vec::new();
    for _ in 0..2 {
        let (headers, out) = handshake(Some(&auth), false).await;
        assert_eq!(out, Ok(()));
        let (claims, _) = claims(headers.get("authorization").expect("authorization").to_str().expect("ascii"));
        assert_eq!(claims["iss"], key().did());
        assert_eq!(claims["iss"], "did:web:prism.example.com");
        assert_eq!(claims["aud"], LABELER);
        assert_eq!(claims["lxm"], "com.atproto.label.subscribeLabels");
        assert_eq!(claims["exp"].as_i64().expect("exp") - claims["iat"].as_i64().expect("iat"), 60);
        let jti = claims["jti"].as_str().expect("jti").to_string();
        assert_eq!(jti.len(), 32);
        assert!(jti.bytes().all(|b| b.is_ascii_hexdigit()));
        jtis.push(jti);
    }
    assert_ne!(jtis[0], jtis[1], "a token is never reused");
    let (headers, out) = handshake(None, false).await;
    assert_eq!(out, Ok(()));
    assert!(headers.get("authorization").is_none(), "a public connect carries no token");
    assert_eq!(headers.get("user-agent").map(|v| v.to_str().expect("ascii")), Some("test"));
}

/// The header is marked sensitive, so a `Debug` of the request never
/// prints it.
#[test]
fn the_header_is_sensitive() {
    let c = authed();
    let auth = || c.authorization();
    let req = request(URL, Some(&auth), "test").expect("request");
    let value = req.headers().get("authorization").expect("authorization");
    assert!(value.is_sensitive());
    let token = value.to_str().expect("ascii").strip_prefix("Bearer ").expect("bearer").to_string();
    assert!(!format!("{req:?}").contains(&token));
    assert!(request(URL, None, "test").expect("request").headers().get("authorization").is_none());
}

/// A refused upgrade fails with its HTTP status, and the error never holds
/// the token.
#[tokio::test]
async fn a_refused_upgrade_names_its_status_only() {
    let c = authed();
    let last = Mutex::new(String::new());
    let auth = || {
        let v = c.authorization();
        *last.lock().expect("lock") = v.clone();
        v
    };
    let (_, out) = handshake(Some(&auth), true).await;
    let error = out.expect_err("refused");
    assert!(error.contains("401"), "{error}");
    let header = last.lock().expect("lock").clone();
    let token = header.strip_prefix("Bearer ").expect("bearer");
    assert!(!error.contains(token), "{error}");
    for part in token.split('.') {
        assert!(!error.contains(part), "{error}");
    }
}
