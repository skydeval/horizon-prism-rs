//! `umbrae_sync::Directory` over Prism's identity resolver, internal
//! intent, quiet (no DID in a log line).
//!
//! - `resolve(did, false)` reads through the caches, persisting the
//!   document (public data); `resolve(did, true)` fetches past them.
//! - The keys are `#atproto`, `#atproto_kem` and `#atproto_label`
//!   ([`crate::identity::keys`]); the host is `#atproto_pds`.
//! - Not found, tombstoned or gone is `NotFound`; a malformed document or
//!   DID is `Invalid`; anything else is `Unreachable`.

use std::sync::Arc;

use futures::future::BoxFuture;
use serde_json::Value;
use umbrae_sync::{Identity, ResolveError};

use crate::identity::{IdentityError, IdentityResolver, ResolveIntent};

/// Resolves one DID. Object-safe, so tests can stand in their own.
pub(crate) trait Resolve: Send + Sync {
    fn resolve(&self, did: &str, refresh: bool) -> BoxFuture<'_, Result<Identity, ResolveError>>;
}

/// The directory the sync crate is given. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Dir(pub(crate) Arc<dyn Resolve>);

impl umbrae_sync::Directory for Dir {
    async fn resolve(&self, did: &str, refresh: bool) -> Result<Identity, ResolveError> {
        self.0.resolve(did, refresh).await
    }
}

/// The identity of `did` from its document; `Invalid` without a PDS.
pub(crate) fn identity_of(doc: &Value, did: &str) -> Result<Identity, ResolveError> {
    let keys = crate::identity::keys::extract(doc, did);
    let pds = keys.pds.ok_or(ResolveError::Invalid)?;
    Ok(Identity { pds, signing_key: keys.signing, kem_key: keys.kem, label_key: keys.label })
}

/// A resolution failure as the sync crate reads it.
pub(crate) fn error_of(e: &IdentityError) -> ResolveError {
    match e {
        IdentityError::NotFound(_) | IdentityError::Tombstoned(_) | IdentityError::Gone(_) => ResolveError::NotFound,
        IdentityError::InvalidDid { .. } | IdentityError::UnsupportedMethod(_) | IdentityError::MalformedDocument { .. } => ResolveError::Invalid,
        _ => ResolveError::Unreachable,
    }
}

/// [`Resolve`] over the identity resolver.
pub(crate) struct ResolverDir {
    resolver: IdentityResolver,
}

impl ResolverDir {
    /// `resolver` made quiet, on the internal intent.
    pub(crate) fn new(resolver: &IdentityResolver) -> Self {
        Self { resolver: resolver.with_intent(crate::net::Intent::Internal).directory_only().quiet() }
    }

    async fn find(&self, did: &str, refresh: bool) -> Result<Identity, ResolveError> {
        let doc = if refresh {
            self.resolver.refresh_now(did, ResolveIntent::AdmittedAuthor).await.map(|f| f.doc)
        } else {
            self.resolver.resolve(did, ResolveIntent::AdmittedAuthor).await
        };
        let doc = doc.map_err(|e| error_of(&e))?;
        identity_of(&doc, did)
    }
}

impl Resolve for ResolverDir {
    fn resolve(&self, did: &str, refresh: bool) -> BoxFuture<'_, Result<Identity, ResolveError>> {
        let did = did.to_string();
        Box::pin(async move { self.find(&did, refresh).await })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// T-2: the identity's host and keys; no host is `Invalid`; failures
    /// map by kind.
    #[test]
    fn identities_and_errors() {
        let did = "did:plc:exampleaaaaaaaaaaaaaaaaa";
        let doc = json!({
            "verificationMethod": [
                {"id": "#atproto", "type": "Multikey", "publicKeyMultibase": "zSign"},
                {"id": format!("{did}#atproto_label"), "type": "Multikey", "publicKeyMultibase": "zLabel"},
            ],
            "service": [{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": "https://pds.example"}],
        });
        let id = identity_of(&doc, did).expect("identity");
        assert_eq!(id.pds, "https://pds.example");
        assert_eq!(id.signing_key.as_deref(), Some("did:key:zSign"));
        assert_eq!(id.kem_key, None);
        assert_eq!(id.label_key.as_deref(), Some("did:key:zLabel"));
        assert_eq!(identity_of(&json!({}), did), Err(ResolveError::Invalid));
        assert_eq!(error_of(&IdentityError::Tombstoned(did.into())), ResolveError::NotFound);
        assert_eq!(error_of(&IdentityError::Gone(did.into())), ResolveError::NotFound);
        assert_eq!(error_of(&IdentityError::MalformedDocument { did: did.into(), reason: "x".into() }), ResolveError::Invalid);
        assert_eq!(error_of(&IdentityError::Upstream { did: did.into(), status: 502 }), ResolveError::Unreachable);
    }
}
