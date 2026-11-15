//! The confidential client: its P-256 keys (`APP_UMBRAE_CLIENT_KEY_HEX`,
//! with an optional previous and next key), its metadata at
//! `/umbrae/client-metadata.json`, and the client attestations it signs
//! for space hosts.
//!
//! - A key's `kid` is its RFC 7638 thumbprint, so it changes with the key.
//! - The current and previous keys are published; the next key is
//!   published and used for nothing, so cached metadata learns it before
//!   it signs anything.
//! - Keys live in `.env` only; `SigningKey` zeroizes on drop.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use p256::ecdsa::SigningKey;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use umbrae_core::tokens::{self, Signer};

use crate::config::Secret32;

/// The client metadata's path.
pub(crate) const METADATA_PATH: &str = "/umbrae/client-metadata.json";
/// The reader sign-in's callback path.
pub(crate) const CALLBACK_PATH: &str = "/admin/umbrae/callback";
/// The reader account's scope: read any authority's labeler space.
pub(crate) const SCOPE: &str = "atproto space:tools.umbrae.labeler?authority=*&action=read";

/// One client key.
#[derive(Clone)]
pub(crate) struct ClientKey {
    pub(crate) kid: String,
    pub(crate) signing: SigningKey,
    x: String,
    y: String,
}

impl std::fmt::Debug for ClientKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientKey").field("kid", &self.kid).finish_non_exhaustive()
    }
}

impl ClientKey {
    /// The key from its 32-byte scalar; `None` when it is not one.
    pub(crate) fn from_secret(secret: &Secret32) -> Option<Self> {
        let signing = SigningKey::from_slice(secret.expose()).ok()?;
        let point = signing.verifying_key().to_encoded_point(false);
        let (x, y) = (URL_SAFE_NO_PAD.encode(point.x()?), URL_SAFE_NO_PAD.encode(point.y()?));
        let thumb = Sha256::digest(format!(r#"{{"crv":"P-256","kty":"EC","x":"{x}","y":"{y}"}}"#).as_bytes());
        Some(Self { kid: URL_SAFE_NO_PAD.encode(thumb), signing, x, y })
    }

    fn jwk(&self) -> Value {
        json!({"kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": self.kid, "x": self.x, "y": self.y})
    }
}

/// The client's keys.
#[derive(Debug, Clone)]
pub(crate) struct ClientKeys {
    pub(crate) current: ClientKey,
    pub(crate) previous: Option<ClientKey>,
    pub(crate) next: Option<ClientKey>,
}

impl ClientKeys {
    /// The keys from their secrets; `None` without a usable current key. A
    /// previous or next key that is not a key is left out.
    pub(crate) fn from_secrets(current: Option<&Secret32>, previous: Option<&Secret32>, next: Option<&Secret32>) -> Option<Self> {
        Some(Self {
            current: ClientKey::from_secret(current?)?,
            previous: previous.and_then(ClientKey::from_secret),
            next: next.and_then(ClientKey::from_secret),
        })
    }

    /// The key whose `kid` is `kid`, current or previous.
    pub(crate) fn by_kid(&self, kid: &str) -> Option<&ClientKey> {
        std::iter::once(&self.current).chain(self.previous.as_ref()).find(|k| k.kid == kid)
    }

    /// An attestation for `authority`'s space host, by the current key.
    pub(crate) fn attest(&self, hostname: &str, authority: &str, now: i64) -> String {
        tokens::create_client_attestation(&client_id(hostname), authority, Some(&self.current.kid), &Signer::P256(self.current.signing.clone()), now)
    }

    /// The published keys: current, previous, next.
    pub(crate) fn jwks(&self) -> Value {
        let keys: Vec<Value> = std::iter::once(&self.current).chain(self.previous.as_ref()).chain(self.next.as_ref()).map(ClientKey::jwk).collect();
        json!({"keys": keys})
    }

    /// The client metadata document.
    pub(crate) fn metadata(&self, hostname: &str) -> Value {
        json!({
            "client_id": client_id(hostname),
            "client_name": format!("Horizon-Prism reader ({hostname})"),
            "application_type": "web",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "redirect_uris": [format!("https://{hostname}{CALLBACK_PATH}")],
            "scope": SCOPE,
            "token_endpoint_auth_method": "private_key_jwt",
            "token_endpoint_auth_signing_alg": "ES256",
            "dpop_bound_access_tokens": true,
            "jwks": self.jwks(),
        })
    }
}

/// The client ID: its metadata's URL.
pub(crate) fn client_id(hostname: &str) -> String {
    format!("https://{hostname}{METADATA_PATH}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(b: u8) -> Secret32 {
        let mut bytes = [0u8; 32];
        bytes[31] = b;
        Secret32::from_hex(&hex::encode(bytes)).expect("secret")
    }

    /// The metadata names the client, its callback, the scope and every
    /// published key by thumbprint; an attestation verifies with the
    /// current key's JWK and names it.
    #[test]
    fn metadata_and_attestations() {
        let keys = ClientKeys::from_secrets(Some(&secret(1)), Some(&secret(2)), Some(&secret(3))).expect("keys");
        let m = keys.metadata("prism.example");
        assert_eq!(m["client_id"], "https://prism.example/umbrae/client-metadata.json");
        assert_eq!(m["redirect_uris"][0], "https://prism.example/admin/umbrae/callback");
        assert_eq!(m["scope"], SCOPE);
        assert_eq!(m["token_endpoint_auth_method"], "private_key_jwt");
        let kids: Vec<&str> = m["jwks"]["keys"].as_array().expect("keys").iter().filter_map(|k| k["kid"].as_str()).collect();
        assert_eq!(kids, [keys.current.kid.as_str(), keys.previous.as_ref().expect("p").kid.as_str(), keys.next.as_ref().expect("n").kid.as_str()]);
        assert_ne!(kids[0], kids[1]);
        assert!(keys.by_kid(&keys.previous.as_ref().expect("p").kid).is_some());
        assert!(keys.by_kid(&keys.next.as_ref().expect("n").kid).is_none(), "the next key signs nothing");
        let jwt = keys.attest("prism.example", "did:web:labels.example", 1_800_000_000);
        let parsed = tokens::parse(tokens::TokenKind::ClientAttestation, &jwt).expect("parses");
        assert_eq!(parsed.header.kid.as_deref(), Some(keys.current.kid.as_str()));
        assert_eq!(parsed.claims.aud.as_deref(), Some("did:web:labels.example#atproto_pds"));
        let jwk = &m["jwks"]["keys"][0];
        let key = tokens::p256_from_jwk(jwk["x"].as_str().expect("x"), jwk["y"].as_str().expect("y")).expect("key");
        assert!(tokens::verify_signature(&parsed, &key).is_ok());
        assert!(ClientKeys::from_secrets(None, Some(&secret(2)), None).is_none());
        let zero = Secret32::from_hex(&"0".repeat(64)).expect("zero");
        assert!(ClientKeys::from_secrets(Some(&zero), None, None).is_none(), "zero is no P-256 key");
    }
}
