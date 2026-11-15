//! Prism's reader account (design §9.3): the one OAuth session Prism
//! keeps, for its own account, through the confidential client.
//!
//! - Connected by the operator on the admin Umbrae page: PAR, PKCE and
//!   DPoP at the account's own authorization server, the client
//!   authenticated with `private_key_jwt` by the current client key. The
//!   callback checks `sub` is `[umbrae] account`.
//! - The tokens, the DPoP key and the `kid` of the key that signed in are
//!   sealed into `worker_state` `umbrae_reader`. Refreshes are signed by
//!   that recorded key (the server binds a confidential client's session to
//!   it), single-flight, stored before any caller uses them.
//! - A refresh failure marks the reader disconnected.
//! - `getDelegationToken` for a labeler group, with the DPoP-bound token.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use proto_blue::oauth::{AuthState, ClientKey as OAuthKey, ClientKeyset, DpopAlg, OAuthClient, OAuthClientMetadata, TokenSet};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::client::{CALLBACK_PATH, ClientKey, ClientKeys, SCOPE, client_id};
use super::seal::{READER_AAD, StateKey};
use crate::net::client::{BodyCap, NetClient, RequestOptions};

/// The session's `worker_state` key.
pub const KEY: &str = "umbrae_reader";
/// Refresh when the access token is this close to expiry.
const REFRESH_BEFORE: i64 = 300;

/// The kept session.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Session {
    pub did: String,
    pub issuer: String,
    pub pds: String,
    /// The client key the session is bound to.
    pub kid: String,
    pub dpop_jwk: Value,
    pub tokens: TokenSet,
}

/// A started sign-in, kept until its callback.
#[derive(Clone)]
struct Pending {
    issuer: String,
    verifier: String,
    dpop_jwk: Value,
    pds: String,
    kid: String,
}

/// What the reader is now, for the admin page and Health.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReaderState {
    /// `[umbrae] account` is not set.
    NoAccount,
    /// No client key: nothing to sign in with.
    NoClientKey,
    Disconnected,
    /// Connected; `previous_key` when its session is on the previous key.
    Connected { previous_key: bool },
}

/// The reader.
pub(crate) struct Reader {
    pool: PgPool,
    key: StateKey,
    account: Option<String>,
    client: Option<ClientKeys>,
    hostname: String,
    net: NetClient,
    session: tokio::sync::Mutex<Option<Session>>,
    pending: Mutex<HashMap<String, Pending>>,
}

/// The OAuth client, its keyset the one key `key`.
fn oauth(hostname: &str, key: &ClientKey, net: &NetClient) -> OAuthClient {
    let meta = OAuthClientMetadata {
        client_id: client_id(hostname),
        redirect_uris: vec![format!("https://{hostname}{CALLBACK_PATH}")],
        response_types: Some(vec!["code".to_string()]),
        grant_types: Some(vec!["authorization_code".to_string(), "refresh_token".to_string()]),
        scope: Some(SCOPE.to_string()),
        token_endpoint_auth_method: Some("private_key_jwt".to_string()),
        token_endpoint_auth_signing_alg: Some("ES256".to_string()),
        application_type: Some("web".to_string()),
        dpop_bound_access_tokens: Some(true),
        client_name: Some(format!("Horizon-Prism reader ({hostname})")),
        client_uri: None,
        logo_uri: None,
    };
    let keyset = ClientKeyset::new().with_key(OAuthKey { alg: DpopAlg::Es256, kid: key.kid.clone(), d: key.signing.to_bytes().to_vec() });
    OAuthClient::with_fetch_handler(meta, Arc::new(crate::admin::oauth::NetFetch(net.clone()))).with_keyset(keyset)
}

impl Reader {
    pub(crate) fn new(pool: PgPool, key: StateKey, account: Option<String>, client: Option<ClientKeys>, hostname: &str, net: NetClient) -> Self {
        Self { pool, key, account, client, hostname: hostname.to_string(), net, session: tokio::sync::Mutex::new(None), pending: Mutex::new(HashMap::new()) }
    }

    /// The kept session at the start; one for another account is deleted.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load(&self) -> Result<(), sqlx::Error> {
        let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(KEY).fetch_optional(&self.pool).await?;
        let session: Option<Session> = v
            .and_then(|v| v.get("sealed").and_then(Value::as_str).and_then(|s| STANDARD.decode(s).ok()))
            .and_then(|b| self.key.open(READER_AAD, &b))
            .and_then(|plain| serde_json::from_slice(&plain).ok());
        match session {
            Some(s) if Some(s.did.as_str()) == self.account.as_deref() => *self.session.lock().await = Some(s),
            Some(_) => {
                sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(KEY).execute(&self.pool).await?;
            }
            None => {}
        }
        Ok(())
    }

    async fn save(&self, session: Option<&Session>) -> Result<(), sqlx::Error> {
        match session {
            Some(s) => {
                let sealed = self.key.seal(READER_AAD, &serde_json::to_vec(s).unwrap_or_default());
                sqlx::query(
                    "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
                )
                .bind(KEY)
                .bind(json!({"sealed": STANDARD.encode(sealed)}))
                .execute(&self.pool)
                .await?;
            }
            None => {
                sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(KEY).execute(&self.pool).await?;
            }
        }
        Ok(())
    }

    /// The reader now.
    pub(crate) async fn state(&self) -> ReaderState {
        if self.account.is_none() {
            return ReaderState::NoAccount;
        }
        let Some(keys) = &self.client else { return ReaderState::NoClientKey };
        match self.session.lock().await.as_ref() {
            Some(s) => ReaderState::Connected { previous_key: s.kid != keys.current.kid },
            None => ReaderState::Disconnected,
        }
    }

    /// Start a sign-in of the reader account: where to send the browser.
    ///
    /// # Errors
    ///
    /// A plain-words failure.
    pub(crate) async fn start(&self, pds: &str) -> Result<String, String> {
        let keys = self.client.as_ref().ok_or("set APP_UMBRAE_CLIENT_KEY_HEX first")?;
        let client = oauth(&self.hostname, &keys.current, &self.net);
        let resource = client.discover_resource(pds).await.map_err(|e| format!("the account's server does not offer OAuth sign-in ({e})"))?;
        let issuer = resource.authorization_servers.and_then(|s| s.into_iter().next()).ok_or("the account's server names no authorization server")?;
        let metadata = client.discover_server(&issuer).await.map_err(|e| format!("the authorization server could not be read ({e})"))?;
        let (url, auth) = client.authorize(&metadata).await.map_err(|e| format!("the authorization server refused to start sign-in ({e})"))?;
        let state = auth.app_state.clone().ok_or("no state was made")?;
        self.pending.lock().unwrap_or_else(PoisonError::into_inner).insert(
            state,
            Pending { issuer: auth.issuer, verifier: auth.verifier, dpop_jwk: auth.dpop_key, pds: pds.to_string(), kid: keys.current.kid.clone() },
        );
        Ok(url.to_string())
    }

    /// Finish a sign-in: `sub` must be the configured account.
    ///
    /// # Errors
    ///
    /// A plain-words failure.
    pub(crate) async fn finish(&self, state: &str, code: &str, iss: Option<&str>) -> Result<(), String> {
        let pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner).remove(state).ok_or("this sign-in was not started here, or has expired")?;
        let account = self.account.clone().ok_or("set [umbrae] account first")?;
        let keys = self.client.as_ref().ok_or("set APP_UMBRAE_CLIENT_KEY_HEX first")?;
        let key = keys.by_kid(&pending.kid).ok_or("the client key the sign-in started with is gone")?;
        let client = oauth(&self.hostname, key, &self.net);
        let metadata = client.discover_server(&pending.issuer).await.map_err(|e| format!("the authorization server could not be read ({e})"))?;
        let auth = AuthState { issuer: pending.issuer.clone(), verifier: pending.verifier.clone(), dpop_key: pending.dpop_jwk.clone(), app_state: Some(state.to_string()) };
        let tokens = client
            .callback_verified(code, iss, Some(&pending.pds), Some(&account), &auth, &metadata)
            .await
            .map_err(|e| format!("the account's server did not confirm the sign-in ({e})"))?;
        let session = Session { did: account, issuer: pending.issuer, pds: pending.pds, kid: pending.kid, dpop_jwk: pending.dpop_jwk, tokens };
        self.save(Some(&session)).await.map_err(|e| format!("the session could not be kept ({e})"))?;
        *self.session.lock().await = Some(session);
        tracing::info!(event = "umbrae_reader_connected", "the Umbrae reader account is connected");
        Ok(())
    }

    /// The session's access token, refreshed first when it is within five
    /// minutes of expiry: one refresh at a time, stored before it is used.
    async fn access(&self) -> Option<Session> {
        let mut guard = self.session.lock().await;
        let s = guard.clone()?;
        if !s.tokens.is_expired(REFRESH_BEFORE) {
            return Some(s);
        }
        let keys = self.client.as_ref()?;
        let fail = |why: String| {
            tracing::warn!(event = "umbrae_reader_refresh_failed", reason = %why, "the Umbrae reader session could not be refreshed; connect it again");
        };
        let Some(key) = keys.by_kid(&s.kid) else {
            fail("its client key is gone".into());
            *guard = None;
            return None;
        };
        let client = oauth(&self.hostname, key, &self.net);
        let refreshed = async {
            let metadata = client.discover_server(&s.issuer).await.map_err(|e| e.to_string())?;
            let dpop = proto_blue::oauth::client::dpop_key_from_jwk(&s.dpop_jwk).map_err(|e| e.to_string())?;
            client.refresh_token(&metadata, &s.tokens, &dpop).await.map_err(|e| e.to_string())
        };
        match refreshed.await {
            Ok(tokens) => {
                let next = Session { tokens, ..s };
                if self.save(Some(&next)).await.is_err() {
                    fail("the refreshed session could not be kept".into());
                    return None;
                }
                *guard = Some(next.clone());
                Some(next)
            }
            Err(why) => {
                fail(why);
                *guard = None;
                let _ = self.save(None).await;
                None
            }
        }
    }

    /// A delegation for `space` from the reader account's own PDS.
    ///
    /// # Errors
    ///
    /// A plain-words failure, never naming the space.
    pub(crate) async fn delegation(&self, space: &str) -> Result<String, String> {
        let s = self.access().await.ok_or("the reader account is not connected")?;
        let dpop = proto_blue::oauth::client::dpop_key_from_jwk(&s.dpop_jwk).map_err(|e| e.to_string())?;
        let htu = format!("{}/xrpc/com.atproto.space.getDelegationToken", s.pds.trim_end_matches('/'));
        let url = format!("{htu}?space={}", url::form_urlencoded::byte_serialize(space.as_bytes()).collect::<String>());
        let mut nonce: Option<String> = None;
        for _ in 0..2 {
            let proof = proto_blue::oauth::build_dpop_proof(&dpop, "GET", &htu, nonce.as_deref(), Some(&s.tokens.access_token)).map_err(|e| e.to_string())?;
            let mut auth = axum::http::HeaderValue::from_str(&format!("DPoP {}", s.tokens.access_token)).map_err(|e| e.to_string())?;
            auth.set_sensitive(true);
            let mut proof_h = axum::http::HeaderValue::from_str(&proof).map_err(|e| e.to_string())?;
            proof_h.set_sensitive(true);
            let options = RequestOptions::new(BodyCap(64 * 1024))
                .timeout(Duration::from_secs(15))
                .header(axum::http::HeaderName::from_static("authorization"), auth)
                .header(axum::http::HeaderName::from_static("dpop"), proof_h);
            let (r, headers) = self.net.request_raw(axum::http::Method::GET, &url, None, &options).await.map_err(|e| e.to_string())?;
            if r.status.as_u16() == 401
                && nonce.is_none()
                && let Some(n) = headers.get("dpop-nonce").and_then(|v| v.to_str().ok())
            {
                nonce = Some(n.to_string());
                continue;
            }
            if !r.status.is_success() {
                let (error, _) = crate::moderation::cairn::xrpc_error(&r.body);
                return Err(format!("getDelegationToken answered HTTP {} {}", r.status.as_u16(), error.unwrap_or_default()));
            }
            let v: Value = serde_json::from_slice(&r.body).map_err(|_| "getDelegationToken's answer is not JSON".to_string())?;
            return v.get("token").and_then(Value::as_str).map(str::to_string).ok_or_else(|| "getDelegationToken named no token".to_string());
        }
        Err("getDelegationToken kept asking for a new nonce".to_string())
    }
}
