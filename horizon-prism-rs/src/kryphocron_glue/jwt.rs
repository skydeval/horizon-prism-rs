//! Client JWT verification (design-v2 §6.7, §6.8): `verify_request_jwt`, the
//! only caller of `kryphocron::verification::verify_jwt`.
//!
//! - **Resolver.** `DefaultDidResolver<GuardedDidFetcher>` behind an
//!   `ArcSwap`; each request loads one `Arc` and uses it for the first
//!   attempt, the invalidate and the retry.
//! - **Issuer tracker.** kryphocron's resolver cache is unbounded, so a
//!   `moka::sync` LRU of issuer DIDs (capacity
//!   `identity.jwt_issuer_tracker_max`, TTL 2 h) is inserted immediately
//!   before and immediately after each `verify_jwt` call. Evictions
//!   (`Size`, `Expired`, `Explicit`) are queued to a drainer that invalidates
//!   the DID in the current resolver; a full queue sets a flag and the drainer
//!   swaps in a fresh resolver (`jwt_resolver_resets_total`).
//! - **Retry after key rotation.** On `SignatureInvalid` or
//!   `IssuerKeyNotInDocument`, refresh the issuer through the fetch cell,
//!   always invalidate kryphocron's copy, and retry once within the same 3 s
//!   deadline.
//! - **Host checks.** `aud` fragment absent or `bsky_appview`; `lxm` present
//!   and equal to the called method.
//! - **Moderation services.** [`JwtVerifier::verify_moderation_jwt`] alone
//!   accepts the labeler form of `iss` (`<did>#atproto_labeler`, signed with
//!   the DID's `#atproto_label` key), and only from a configured
//!   moderation-service DID. Every other route keeps the stock config, where
//!   a fragment `iss` is malformed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kryphocron::resolver::{ContentType, DefaultDidResolver, DidResolutionError, DidResolver, HttpDidFetcher, RawDidDoc};
use kryphocron::verification::{JwtVerificationConfig, JwtVerificationError, VerifiedJwt, verify_jwt};
use kryphocron::{Did, ServiceIdentity, TraceId};
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::identity::GuardedDidFetcher;
use crate::identity::fetch_cell::FetchOutcome;

/// Issuer tracker entry lifetime (§6.7).
pub const TRACKER_TTL: Duration = Duration::from_secs(2 * 3600);
/// Eviction queue capacity (§6.7).
pub const EVICTION_QUEUE: usize = 4096;
/// Per-request verification deadline, the §8.5 per-call total (§6.7).
pub const AUTH_DEADLINE: Duration = Duration::from_secs(3);
/// The only service `did.json` publishes (§6.8).
pub const APPVIEW_FRAGMENT: &str = "bsky_appview";
/// The `iss` fragment of a moderation service's labeler-form token.
pub const LABELER_ISS_FRAGMENT: &str = "atproto_labeler";
/// The verification method that must sign a labeler-form token.
pub const LABELER_KEY_FRAGMENT: &str = "atproto_label";

pub const METRIC_RESETS: &str = "jwt_resolver_resets_total";
pub const METRIC_AUTH: &str = "xrpc_auth_total";

/// An authentication failure (§6.8): `401 AuthRequired` or `401 InvalidToken`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("authentication required")]
    Required,
    #[error("invalid token: {0}")]
    Invalid(String),
}

/// The authenticated caller, with the verified token that the private
/// pipeline passes to `ingress::from_xrpc_request` (§6.3 step 6).
#[derive(Debug, Clone)]
pub struct VerifiedCaller {
    pub did: String,
    pub jwt: VerifiedJwt,
}

impl PartialEq for VerifiedCaller {
    fn eq(&self, other: &Self) -> bool {
        self.did == other.did
    }
}

/// The fetcher side of the §6.7 retry: refresh an issuer through the cell.
#[async_trait]
pub trait IssuerRefresh: HttpDidFetcher + Clone + 'static {
    /// `Err` when the cell holds (or just recorded) a failed fetch.
    async fn refresh_issuer(&self, did: &str) -> Result<(), String>;
}

#[async_trait]
impl IssuerRefresh for GuardedDidFetcher {
    async fn refresh_issuer(&self, did: &str) -> Result<(), String> {
        match self.refresh(did).await.as_ref() {
            FetchOutcome::Fetched(_) => Ok(()),
            FetchOutcome::Failed(msg) => Err(msg.clone()),
        }
    }
}

/// The unverified `iss` claim of a token, as written.
fn unverified_iss_claim(token: &str) -> Option<String> {
    let token = token.strip_prefix("Bearer ").unwrap_or(token).trim();
    let payload = token.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    Some(value.get("iss")?.as_str()?.to_string())
}

/// The unverified `iss` of a token, as a cache key only. `None` when absent
/// or not a DID: `verify_jwt` then rejects before resolving anything.
fn unverified_iss(token: &str) -> Option<String> {
    let iss = unverified_iss_claim(token)?;
    Did::new(&iss).ok()?;
    Some(iss)
}

/// The bare DID of an unverified moderation-service `iss`: the claim with
/// a `#atproto_labeler` fragment stripped. Any other fragment is kept, so
/// such a claim matches no configured DID.
fn unverified_moderation_iss(token: &str) -> Option<String> {
    let iss = unverified_iss_claim(token)?;
    let suffix = format!("#{LABELER_ISS_FRAGMENT}");
    Some(iss.strip_suffix(&suffix).map_or_else(|| iss.clone(), str::to_string))
}

/// Whether a token's `iat`, `exp` and `nbf` can be turned into times.
///
/// kryphocron 0.4.0 builds them with `SystemTime + Duration`, which panics
/// on overflow, after the signature has verified (#682). Anyone can sign a
/// token for a DID of their own, so a value near `u64::MAX` must not reach
/// it. A payload that does not parse is left for the verifier to reject.
fn times_fit(token: &str, skew: Duration) -> bool {
    let Some(payload) = token.split('.').nth(1).and_then(|p| URL_SAFE_NO_PAD.decode(p).ok()) else {
        return true;
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&payload) else {
        return true;
    };
    ["iat", "exp", "nbf"].iter().all(|claim| {
        value.get(claim).and_then(serde_json::Value::as_u64).is_none_or(|secs| {
            std::time::SystemTime::UNIX_EPOCH
                .checked_add(Duration::from_secs(secs))
                .and_then(|t| t.checked_add(skew))
                .is_some()
        })
    })
}

fn trace_id() -> TraceId {
    TraceId::from_bytes(rand::random())
}

/// The verifier. Cheap to clone.
pub struct JwtVerifier<F: IssuerRefresh> {
    identity: ServiceIdentity,
    config: JwtVerificationConfig,
    /// The stock config plus the labeler `iss` rule: used by
    /// [`JwtVerifier::verify_moderation_jwt`] only.
    moderation_config: JwtVerificationConfig,
    fetcher: F,
    resolver: Arc<ArcSwap<DefaultDidResolver<F>>>,
    tracker: moka::sync::Cache<String, ()>,
    reset_needed: Arc<AtomicBool>,
}

impl<F: IssuerRefresh> Clone for JwtVerifier<F> {
    fn clone(&self) -> Self {
        Self {
            identity: self.identity.clone(),
            config: self.config.clone(),
            moderation_config: self.moderation_config.clone(),
            fetcher: self.fetcher.clone(),
            resolver: Arc::clone(&self.resolver),
            tracker: self.tracker.clone(),
            reset_needed: Arc::clone(&self.reset_needed),
        }
    }
}

/// The eviction drainer (§6.7).
pub struct IssuerDrainer<F: IssuerRefresh> {
    rx: mpsc::Receiver<String>,
    fetcher: F,
    resolver: Arc<ArcSwap<DefaultDidResolver<F>>>,
    reset_needed: Arc<AtomicBool>,
}

impl<F: IssuerRefresh> JwtVerifier<F> {
    /// Build the verifier and its drainer. `tracker_capacity` is
    /// `identity.jwt_issuer_tracker_max`.
    #[must_use]
    pub fn new(
        identity: ServiceIdentity,
        fetcher: F,
        tracker_capacity: u64,
        queue_capacity: usize,
    ) -> (Self, IssuerDrainer<F>) {
        let (tx, rx) = mpsc::channel::<String>(queue_capacity.max(1));
        let reset_needed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&reset_needed);
        let tracker = moka::sync::Cache::builder()
            .max_capacity(tracker_capacity)
            .time_to_live(TRACKER_TTL)
            .eviction_policy(EvictionPolicy::lru())
            .eviction_listener(move |did: Arc<String>, (), cause: RemovalCause| {
                if matches!(cause, RemovalCause::Size | RemovalCause::Expired | RemovalCause::Explicit)
                    && tx.try_send(did.as_ref().clone()).is_err()
                {
                    flag.store(true, Ordering::SeqCst);
                }
            })
            .build();
        let resolver = Arc::new(ArcSwap::from_pointee(DefaultDidResolver::new(fetcher.clone())));
        let verifier = Self {
            identity,
            config: JwtVerificationConfig::atproto_service_auth(),
            moderation_config: JwtVerificationConfig::atproto_service_auth().with_issuer_key_fragment(LABELER_ISS_FRAGMENT, LABELER_KEY_FRAGMENT),
            fetcher: fetcher.clone(),
            resolver: Arc::clone(&resolver),
            tracker,
            reset_needed: Arc::clone(&reset_needed),
        };
        let drainer = IssuerDrainer {
            rx,
            fetcher,
            resolver,
            reset_needed,
        };
        (verifier, drainer)
    }

    /// Apply the tracker's pending evictions (tests).
    #[cfg(any(test, feature = "testing"))]
    pub fn run_pending_tasks(&self) {
        self.tracker.run_pending_tasks();
    }

    async fn attempt(
        &self,
        token: &str,
        resolver: &DefaultDidResolver<F>,
        config: &JwtVerificationConfig,
        iss: Option<&str>,
        deadline: Instant,
        trace: TraceId,
    ) -> Result<kryphocron::verification::VerifiedJwt, JwtVerificationError> {
        if let Some(iss) = iss {
            self.tracker.insert(iss.to_string(), ());
        }
        let result = verify_jwt(token, &self.identity, resolver, config, deadline, trace).await;
        // Synchronous, with no `.await` since `verify_jwt` returned (§6.7).
        if let Some(iss) = iss {
            self.tracker.insert(iss.to_string(), ());
        }
        result
    }

    /// This service's DID, the `aud` a token must name.
    #[must_use]
    pub fn service_did(&self) -> &Did {
        self.identity.service_did()
    }

    /// The verifier's skew and validity window.
    #[must_use]
    pub fn config(&self) -> &JwtVerificationConfig {
        &self.config
    }

    /// Verify a token against one DID document held in memory (design-v3
    /// §II-8.3 "The ready-member gate"): no network call, no cache, and no
    /// key-rotation retry. The `aud` fragment and `lxm` checks of
    /// [`JwtVerifier::verify_request_jwt`] apply.
    pub async fn verify_in_memory(&self, authorization: &str, method: &str, document: &[u8]) -> MemoryVerdict {
        let raw = authorization.trim();
        let token = raw.strip_prefix("Bearer ").unwrap_or(raw).trim();
        if !times_fit(token, self.config.max_clock_skew) {
            return MemoryVerdict::NotVerified;
        }
        let resolver = DefaultDidResolver::new(OneDocument(RawDidDoc {
            bytes: document.to_vec(),
            content_type: ContentType::ApplicationJson,
        }));
        let deadline = Instant::now() + AUTH_DEADLINE;
        match verify_jwt(token, &self.identity, &resolver, &self.config, deadline, trace_id()).await {
            Ok(verified) => match host_checks(verified, method, CORE_FRAGMENTS) {
                Ok(caller) => MemoryVerdict::Verified(Box::new(caller)),
                Err(_) => MemoryVerdict::SignatureOnly,
            },
            // Raised only after the signature verified.
            Err(
                JwtVerificationError::WrongAudience { .. }
                | JwtVerificationError::Expired { .. }
                | JwtVerificationError::NotYetValid { .. }
                | JwtVerificationError::ValidityWindowTooLong { .. }
                | JwtVerificationError::NonceMissing,
            ) => MemoryVerdict::SignatureOnly,
            // Everything else, and any variant a later kryphocron adds.
            Err(_) => MemoryVerdict::NotVerified,
        }
    }

    /// `verify_request_jwt` (§6.7, §6.8). `authorization` is the raw header
    /// value, if any; `method` is the called XRPC method NSID.
    ///
    /// # Errors
    ///
    /// [`AuthError::Required`] without credentials, [`AuthError::Invalid`]
    /// for anything else after the one rotation retry.
    pub async fn verify_request_jwt(&self, authorization: Option<&str>, method: &str) -> Result<VerifiedCaller, AuthError> {
        self.verify_request_jwt_for(authorization, method, CORE_FRAGMENTS).await
    }

    /// [`JwtVerifier::verify_request_jwt`] for a route with its own `aud`
    /// fragment allowlist (design-v3 §6.7.5.4): a bare `aud`, or one of
    /// `fragments`.
    ///
    /// # Errors
    ///
    /// As [`JwtVerifier::verify_request_jwt`].
    pub async fn verify_request_jwt_for<S: AsRef<str> + Sync>(
        &self,
        authorization: Option<&str>,
        method: &str,
        fragments: &[S],
    ) -> Result<VerifiedCaller, AuthError> {
        let Some(raw) = authorization.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(AuthError::Required);
        };
        let token = raw.strip_prefix("Bearer ").unwrap_or(raw).trim();
        if !times_fit(token, self.config.max_clock_skew) {
            return Err(invalid("a time claim is out of range"));
        }
        let iss = unverified_iss(token);
        let verified = self.verify_with_retry(token, &self.config, iss.as_deref()).await?;
        host_checks(verified, method, fragments)
    }

    /// `verify_jwt` under `config`, retried once after a possible key
    /// rotation. `iss` is the bare issuer DID: the tracker's key and
    /// the DID refreshed and invalidated.
    async fn verify_with_retry(&self, token: &str, config: &JwtVerificationConfig, iss: Option<&str>) -> Result<VerifiedJwt, AuthError> {
        let resolver = self.resolver.load_full();
        let deadline = Instant::now() + AUTH_DEADLINE;
        let trace = trace_id();
        let first = self.attempt(token, &resolver, config, iss, deadline, trace).await;
        match (first, iss) {
            (Ok(v), _) => Ok(v),
            (Err(JwtVerificationError::SignatureInvalid | JwtVerificationError::IssuerKeyNotInDocument), Some(iss)) => {
                // Retry after a possible key rotation.
                if let Err(msg) = self.fetcher.refresh_issuer(iss).await {
                    return Err(invalid(&format!("issuer refresh failed: {msg}")));
                }
                if let Ok(did) = Did::new(iss) {
                    resolver.invalidate(&did, trace).await;
                }
                self.attempt(token, &resolver, config, Some(iss), deadline, trace)
                    .await
                    .map_err(|e| invalid(&e.to_string()))
            }
            (Err(e), _) => Err(invalid(&e.to_string())),
        }
    }

    /// Verify a moderation service's token for `method`, one of the
    /// moderation methods. `callers` are the method's caller lists
    /// (`moderation.services`, and for some methods
    /// `moderation.kryphocron_services`).
    ///
    /// 1. With no lookup, the unverified `iss` (a `#atproto_labeler`
    ///    fragment stripped) must be in one of `callers`; empty lists
    ///    refuse everyone. Nothing is resolved for any other caller.
    /// 2. `verify_jwt` with the labeler `iss` rule, and the rotation retry,
    ///    keyed on the bare DID.
    /// 3. The verified bare DID is in one of `callers`, and the `iss`
    ///    fragment is absent or `atproto_labeler`.
    /// 4. The core host checks: `aud` bare or `#bsky_appview`, `lxm` the
    ///    method.
    ///
    /// # Errors
    ///
    /// [`AuthError::Required`] without credentials, [`AuthError::Invalid`]
    /// for anything else.
    pub async fn verify_moderation_jwt(&self, authorization: Option<&str>, method: &str, callers: &[&[String]]) -> Result<VerifiedCaller, AuthError> {
        let listed = |did: &str| callers.iter().any(|list| list.iter().any(|s| s == did));
        let Some(raw) = authorization.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(AuthError::Required);
        };
        let token = raw.strip_prefix("Bearer ").unwrap_or(raw).trim();
        let Some(bare) = unverified_moderation_iss(token).filter(|iss| listed(iss)) else {
            return Err(invalid("not a moderation service of this AppView"));
        };
        if !times_fit(token, self.moderation_config.max_clock_skew) {
            return Err(invalid("a time claim is out of range"));
        }
        let verified = self.verify_with_retry(token, &self.moderation_config, Some(&bare)).await?;
        if !listed(verified.issuer().as_str()) {
            return Err(invalid("not a moderation service of this AppView"));
        }
        match verified.issuer_fragment() {
            None | Some(LABELER_ISS_FRAGMENT) => {}
            Some(other) => return Err(invalid(&format!("iss fragment #{other} is not accepted"))),
        }
        host_checks(verified, method, CORE_FRAGMENTS)
    }
}

/// The `aud` fragments a core route accepts beside a bare `aud` (§6.8).
const CORE_FRAGMENTS: &[&str] = &[APPVIEW_FRAGMENT];

/// Whether a verified token's `aud` fragment is absent or one of `fragments`.
/// A bare `aud` always passes: it is what every PDS proxy sends.
#[must_use]
pub fn fragment_allowed<S: AsRef<str>>(verified: &VerifiedJwt, fragments: &[S]) -> bool {
    verified
        .audience_fragment()
        .is_none_or(|f| fragments.iter().any(|a| a.as_ref() == f))
}

/// The checks this host adds to kryphocron's (§6.8): the `aud` fragment is
/// absent or one the route accepts (`#bsky_appview` on a core route), and
/// `lxm` is the called method.
fn host_checks<S: AsRef<str>>(verified: VerifiedJwt, method: &str, fragments: &[S]) -> Result<VerifiedCaller, AuthError> {
    if !fragment_allowed(&verified, fragments) {
        let other = verified.audience_fragment().unwrap_or_default();
        return Err(invalid(&format!("aud fragment #{other} is not served here")));
    }
    match verified.lxm() {
        Some(lxm) if lxm == method => {}
        Some(lxm) => return Err(invalid(&format!("lxm {lxm} does not match {method}"))),
        None => return Err(invalid("missing lxm")),
    }
    metrics::counter!(METRIC_AUTH, "result" => "ok").increment(1);
    Ok(VerifiedCaller {
        did: verified.issuer().as_str().to_string(),
        jwt: verified,
    })
}

/// How [`JwtVerifier::verify_in_memory`] ended (design-v3 §II-8.3, R3-250).
#[derive(Debug, Clone)]
pub enum MemoryVerdict {
    /// The token verified in full.
    Verified(Box<VerifiedCaller>),
    /// The signature verified against the document's key, and a claim or
    /// host check then failed.
    SignatureOnly,
    /// Everything else: a forger without the key can only get this.
    NotVerified,
}

/// A fetcher that answers every lookup with one document.
struct OneDocument(RawDidDoc);

#[async_trait]
impl HttpDidFetcher for OneDocument {
    async fn fetch_plc(&self, _did: &Did, _deadline: Instant) -> Result<RawDidDoc, DidResolutionError> {
        Ok(self.0.clone())
    }

    async fn fetch_web(&self, _did: &Did, _deadline: Instant) -> Result<RawDidDoc, DidResolutionError> {
        Ok(self.0.clone())
    }
}

fn invalid(reason: &str) -> AuthError {
    metrics::counter!(METRIC_AUTH, "result" => "invalid").increment(1);
    AuthError::Invalid(reason.to_string())
}

impl<F: IssuerRefresh> IssuerDrainer<F> {
    fn reset_if_needed(&self) {
        if self.reset_needed.swap(false, Ordering::SeqCst) {
            self.resolver.store(Arc::new(DefaultDidResolver::new(self.fetcher.clone())));
            metrics::counter!(METRIC_RESETS).increment(1);
            tracing::warn!(event = "jwt_resolver_reset", "issuer eviction queue overflowed; resolver replaced");
        }
    }

    async fn handle(&self, did: &str) {
        self.reset_if_needed();
        let resolver = self.resolver.load_full();
        if let Ok(did) = Did::new(did) {
            resolver.invalidate(&did, trace_id()).await;
        }
    }

    /// Handle everything queued now (tests), then check the reset flag.
    #[cfg(any(test, feature = "testing"))]
    pub async fn drain_now(&mut self) -> usize {
        let mut n = 0;
        while let Ok(did) = self.rx.try_recv() {
            self.handle(&did).await;
            n += 1;
        }
        self.reset_if_needed();
        n
    }

    #[must_use]
    pub fn spawn(mut self) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(did) = self.rx.recv().await {
                self.handle(&did).await;
            }
        })
    }
}

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing {
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    use k256::ecdsa::{Signature, SigningKey, signature::Signer};
    use serde_json::json;

    use super::*;
    use crate::kryphocron_glue::service_key::{ServiceKey, multikey};

    pub(crate) const AUDIENCE_HOST: &str = "appview.example.com";

    /// A counting stub `HttpDidFetcher` serving one key per DID from a map,
    /// and a labeler's `#atproto_label` key beside it where one is set.
    #[derive(Clone, Default)]
    pub(crate) struct StubFetcher {
        pub keys: Arc<Mutex<std::collections::HashMap<String, SigningKey>>>,
        pub label_keys: Arc<Mutex<std::collections::HashMap<String, SigningKey>>>,
        pub calls: Arc<AtomicUsize>,
        /// Every DID the rotation retry refreshed, in order.
        pub refreshed: Arc<Mutex<Vec<String>>>,
    }

    impl StubFetcher {
        pub fn set_key(&self, did: &str, key: SigningKey) {
            self.keys.lock().expect("lock").insert(did.to_string(), key);
        }

        /// A labeler's `#atproto_label` key, listed after `#atproto`.
        pub fn set_label_key(&self, did: &str, key: SigningKey) {
            self.label_keys.lock().expect("lock").insert(did.to_string(), key);
        }

        fn doc(&self, did: &str) -> Result<RawDidDoc, DidResolutionError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let keys = self.keys.lock().expect("lock");
            let key = keys.get(did).ok_or(DidResolutionError::NotFound)?;
            let method = |fragment: &str, key: &SigningKey| {
                let compressed = key.verifying_key().to_sec1_point(true).as_bytes().to_vec();
                json!({
                    "id": format!("{did}#{fragment}"),
                    "type": "Multikey",
                    "controller": did,
                    "publicKeyMultibase": multikey(&compressed),
                })
            };
            let mut methods = vec![method("atproto", key)];
            if let Some(label) = self.label_keys.lock().expect("lock").get(did) {
                methods.push(method(LABELER_KEY_FRAGMENT, label));
            }
            let doc = json!({ "id": did, "verificationMethod": methods });
            Ok(RawDidDoc {
                bytes: serde_json::to_vec(&doc).expect("json"),
                content_type: ContentType::ApplicationJson,
            })
        }
    }

    #[async_trait]
    impl HttpDidFetcher for StubFetcher {
        async fn fetch_plc(&self, did: &Did, _deadline: Instant) -> Result<RawDidDoc, DidResolutionError> {
            self.doc(did.as_str())
        }
        async fn fetch_web(&self, did: &Did, _deadline: Instant) -> Result<RawDidDoc, DidResolutionError> {
            self.doc(did.as_str())
        }
    }

    #[async_trait]
    impl IssuerRefresh for StubFetcher {
        async fn refresh_issuer(&self, did: &str) -> Result<(), String> {
            self.refreshed.lock().expect("lock").push(did.to_string());
            Ok(())
        }
    }

    pub(crate) fn signing_key(seed: u8) -> SigningKey {
        let mut bytes = [seed; 32];
        bytes[0] = 1;
        SigningKey::from_slice(&bytes).expect("key")
    }

    /// Mint an ES256K service JWT.
    pub(crate) fn mint(key: &SigningKey, iss: &str, aud: &str, lxm: Option<&str>) -> String {
        let now = chrono::Utc::now().timestamp();
        let mut claims = json!({"iss": iss, "aud": aud, "iat": now, "exp": now + 60});
        if let Some(lxm) = lxm {
            claims["lxm"] = json!(lxm);
        }
        mint_claims(key, &claims)
    }

    /// Mint an ES256K JWT with exactly these claims.
    pub(crate) fn mint_claims(key: &SigningKey, claims: &serde_json::Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256K","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).expect("json"));
        let signing_input = format!("{header}.{payload}");
        let sig: Signature = key.sign(signing_input.as_bytes());
        let sig = sig.normalize_s();
        format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()))
    }

    pub(crate) fn verifier(fetcher: StubFetcher, capacity: u64, queue: usize) -> (JwtVerifier<StubFetcher>, IssuerDrainer<StubFetcher>) {
        let identity = ServiceKey::new(AUDIENCE_HOST, &[7u8; 32])
            .expect("key")
            .service_identity()
            .expect("identity");
        JwtVerifier::new(identity, fetcher, capacity, queue)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use serde_json::json;

    use super::*;
    use super::testing::*;
    use crate::kryphocron_glue::service_key::{ServiceKey, multikey};

    const METHOD: &str = "app.bsky.feed.getTimeline";

    fn aud() -> String {
        format!("did:web:{AUDIENCE_HOST}")
    }

    #[tokio::test]
    async fn accepts_valid_tokens_and_applies_host_checks() {
        let fetcher = StubFetcher::default();
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let key = signing_key(3);
        fetcher.set_key(did, key.clone());
        let (v, _drainer) = verifier(fetcher, 100, 16);

        let ok = mint(&key, did, &aud(), Some(METHOD));
        assert_eq!(
            v.verify_request_jwt(Some(&format!("Bearer {ok}")), METHOD).await.map(|c| c.did),
            Ok(did.to_string())
        );
        let with_fragment = mint(&key, did, &format!("{}#bsky_appview", aud()), Some(METHOD));
        assert!(v.verify_request_jwt(Some(&with_fragment), METHOD).await.is_ok());

        assert_eq!(v.verify_request_jwt(None, METHOD).await, Err(AuthError::Required));
        let wrong_method = mint(&key, did, &aud(), Some("app.bsky.feed.getPosts"));
        assert!(matches!(v.verify_request_jwt(Some(&wrong_method), METHOD).await, Err(AuthError::Invalid(_))));
        let no_lxm = mint(&key, did, &aud(), None);
        assert!(matches!(v.verify_request_jwt(Some(&no_lxm), METHOD).await, Err(AuthError::Invalid(_))));
        let other_fragment = mint(&key, did, &format!("{}#atproto_labeler", aud()), Some(METHOD));
        assert!(matches!(v.verify_request_jwt(Some(&other_fragment), METHOD).await, Err(AuthError::Invalid(_))));
        let other_aud = mint(&key, did, "did:web:elsewhere.example", Some(METHOD));
        assert!(matches!(v.verify_request_jwt(Some(&other_aud), METHOD).await, Err(AuthError::Invalid(_))));
        let forged = mint(&signing_key(9), did, &aud(), Some(METHOD));
        assert!(matches!(v.verify_request_jwt(Some(&forged), METHOD).await, Err(AuthError::Invalid(_))));
    }

    /// T-F1 (fast-reads design §1.1, §2.2): a direct call's token. `exp −
    /// iat` of 3 540 s (Horizon's 59 minutes) and 3 600 s verify, 3 601 s is
    /// refused; with a bare `aud` and with `#bsky_appview` alike. A
    /// proxied-shaped token (bare `aud`, 60 s) verifies.
    #[tokio::test]
    async fn direct_tokens_verify_up_to_an_hour() {
        let fetcher = StubFetcher::default();
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let key = signing_key(3);
        fetcher.set_key(did, key.clone());
        let (v, _drainer) = verifier(fetcher, 100, 16);
        let now = chrono::Utc::now().timestamp();
        for aud in [aud(), format!("{}#bsky_appview", aud())] {
            for (window, ok) in [(60, true), (3_540, true), (3_600, true), (3_601, false)] {
                let token = mint_claims(&key, &json!({"iss": did, "aud": aud, "lxm": METHOD, "iat": now, "exp": now + window}));
                let verified = v.verify_request_jwt(Some(&format!("Bearer {token}")), METHOD).await;
                assert_eq!(verified.is_ok(), ok, "{aud} exp - iat = {window}: {verified:?}");
            }
        }
    }

    /// #682: a correctly signed token whose time claims are too large to be
    /// times is rejected here. Passed on, it would panic kryphocron 0.4.0.
    #[tokio::test]
    async fn time_claims_out_of_range_are_rejected_before_the_verifier() {
        let fetcher = StubFetcher::default();
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let key = signing_key(3);
        fetcher.set_key(did, key.clone());
        let (v, _drainer) = verifier(fetcher.clone(), 100, 16);
        let now = chrono::Utc::now().timestamp();
        // The largest second count `SystemTime` holds, which `exp + skew`
        // then overflows.
        let edge = i64::MAX.unsigned_abs();
        for (claim, value) in [("exp", u64::MAX), ("iat", u64::MAX), ("nbf", u64::MAX), ("exp", edge)] {
            let mut claims = json!({"iss": did, "aud": aud(), "lxm": METHOD, "iat": now, "exp": now + 60});
            claims[claim] = json!(value);
            let token = mint_claims(&key, &claims);
            let v = v.clone();
            let joined = tokio::spawn(async move { v.verify_request_jwt(Some(&token), METHOD).await }).await;
            assert!(matches!(joined, Ok(Err(AuthError::Invalid(_)))), "{claim} = {value}: {joined:?}");
        }
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0, "rejected before any resolution");
        // Ordinary tokens are unaffected.
        let ok = mint(&key, did, &aud(), Some(METHOD));
        assert!(v.verify_request_jwt(Some(&ok), METHOD).await.is_ok());
    }

    #[tokio::test]
    async fn retries_once_after_key_rotation() {
        let fetcher = StubFetcher::default();
        let did = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        fetcher.set_key(did, signing_key(4));
        let (v, _drainer) = verifier(fetcher.clone(), 100, 16);
        // Prime kryphocron's cache with the old key.
        let old = mint(&signing_key(4), did, &aud(), Some(METHOD));
        assert!(v.verify_request_jwt(Some(&old), METHOD).await.is_ok());
        // The issuer rotates; a token signed with the new key verifies after
        // one invalidate-and-retry.
        fetcher.set_key(did, signing_key(5));
        let new = mint(&signing_key(5), did, &aud(), Some(METHOD));
        let before = fetcher.calls.load(Ordering::SeqCst);
        assert!(v.verify_request_jwt(Some(&new), METHOD).await.is_ok());
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), before + 1);
    }

    /// §6.7 tracker test: capacity 10, a counting stub replacing
    /// `GuardedDidFetcher`.
    #[tokio::test]
    async fn tracker_evictions_invalidate_and_overflow_resets() {
        let fetcher = StubFetcher::default();
        let dids: Vec<String> = (0..30).map(|i| format!("did:plc:{i:0>24}")).collect();
        for d in &dids {
            fetcher.set_key(d, signing_key(6));
        }
        let (v, mut drainer) = verifier(fetcher.clone(), 10, 64);
        let resolve_all = |range: std::ops::Range<usize>| {
            let v = v.clone();
            let dids = dids.clone();
            async move {
                for d in &dids[range] {
                    let t = mint(&signing_key(6), d, &aud(), Some(METHOD));
                    assert!(v.verify_request_jwt(Some(&t), METHOD).await.is_ok());
                    v.run_pending_tasks();
                }
            }
        };
        resolve_all(0..30).await;
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 30);
        v.run_pending_tasks();
        assert!(drainer.drain_now().await >= 20);
        // The first 20 were evicted and invalidated: each is fetched again.
        resolve_all(0..20).await;
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 50);
        // A DID still tracked is served from kryphocron's cache.
        v.run_pending_tasks();
        drainer.drain_now().await;
        resolve_all(19..20).await;
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 50);

        // Queue capacity 1: overflow sets the flag and the drainer resets.
        let (v1, mut d1) = verifier(fetcher.clone(), 2, 1);
        for d in &dids[..6] {
            let t = mint(&signing_key(6), d, &aud(), Some(METHOD));
            assert!(v1.verify_request_jwt(Some(&t), METHOD).await.is_ok());
            v1.run_pending_tasks();
        }
        assert!(v1.reset_needed.load(Ordering::SeqCst));
        d1.drain_now().await;
        assert!(!v1.reset_needed.load(Ordering::SeqCst));
    }

    #[test]
    fn unverified_iss_is_a_cache_key_only() {
        let t = mint(&signing_key(3), "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", &aud(), Some(METHOD));
        assert_eq!(unverified_iss(&t).as_deref(), Some("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"));
        assert_eq!(unverified_iss("garbage"), None);
        let bad = mint(&signing_key(3), "not-a-did", &aud(), Some(METHOD));
        assert_eq!(unverified_iss(&bad), None);
        // The core routes' tracker key is unchanged by the moderation
        // path: a labeler-form `iss` is no DID there, and is not tracked.
        let labeler = mint(&signing_key(3), "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa#atproto_labeler", &aud(), Some(METHOD));
        assert_eq!(unverified_iss(&labeler), None);
        assert_eq!(unverified_moderation_iss(&labeler).as_deref(), Some("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"));
        let other = mint(&signing_key(3), "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa#atproto", &aud(), Some(METHOD));
        assert_eq!(unverified_moderation_iss(&other).as_deref(), Some("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa#atproto"));
    }

    const MODERATION: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
    const MEMBERSHIPS: &str = "tools.cairn.appview.getMemberships";

    fn labeler_iss() -> String {
        format!("{MODERATION}#{LABELER_ISS_FRAGMENT}")
    }

    fn services() -> Vec<String> {
        vec![MODERATION.to_string()]
    }

    /// A moderation service with its repo key (seed 20) and its label key
    /// (seed 21).
    fn moderation_fetcher() -> StubFetcher {
        let fetcher = StubFetcher::default();
        fetcher.set_key(MODERATION, signing_key(20));
        fetcher.set_label_key(MODERATION, signing_key(21));
        fetcher
    }

    /// The labeler form verifies only against `#atproto_label`; the bare
    /// form against `#atproto`. The caller is the bare DID either way.
    /// Another `iss` fragment, an unconfigured DID and an empty list are
    /// refused before anything is resolved.
    #[tokio::test]
    async fn moderation_tokens_verify_in_both_forms_from_configured_dids() {
        let fetcher = moderation_fetcher();
        let (v, _drainer) = verifier(fetcher.clone(), 100, 16);
        let ok = |key: u8, iss: &str| mint(&signing_key(key), iss, &aud(), Some(MEMBERSHIPS));
        let caller = v.verify_moderation_jwt(Some(&ok(21, &labeler_iss())), MEMBERSHIPS, &[&services()]).await.expect("labeler form");
        assert_eq!((caller.did.as_str(), caller.jwt.issuer_fragment()), (MODERATION, Some(LABELER_ISS_FRAGMENT)));
        let caller = v.verify_moderation_jwt(Some(&ok(20, MODERATION)), MEMBERSHIPS, &[&services()]).await.expect("bare form");
        assert_eq!((caller.did.as_str(), caller.jwt.issuer_fragment()), (MODERATION, None));
        // In the method's second caller list: admitted the same.
        let caller = v.verify_moderation_jwt(Some(&ok(21, &labeler_iss())), MEMBERSHIPS, &[&[], &services()]).await.expect("second list");
        assert_eq!(caller.did.as_str(), MODERATION);
        // The labeler form signed with the repo key, and the bare form
        // signed with the label key: refused.
        for (key, iss) in [(20, labeler_iss()), (21, MODERATION.to_string())] {
            assert!(matches!(v.verify_moderation_jwt(Some(&ok(key, &iss)), MEMBERSHIPS, &[&services()]).await, Err(AuthError::Invalid(_))), "{key} {iss}");
        }
        let fetched = fetcher.calls.load(Ordering::SeqCst);
        for (iss, list) in [
            (format!("{MODERATION}#atproto"), services()),
            (format!("{MODERATION}#atproto_label"), services()),
            (labeler_iss(), Vec::new()),
            (MODERATION.to_string(), Vec::new()),
            ("did:plc:oooooooooooooooooooooooo".to_string(), services()),
            ("did:plc:oooooooooooooooooooooooo#atproto_labeler".to_string(), services()),
        ] {
            let got = v.verify_moderation_jwt(Some(&ok(21, &iss)), MEMBERSHIPS, &[&list]).await;
            assert!(matches!(got, Err(AuthError::Invalid(_))), "{iss} {list:?}: {got:?}");
        }
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), fetched, "refused before any resolution");
        assert_eq!(v.verify_moderation_jwt(None, MEMBERSHIPS, &[&services()]).await, Err(AuthError::Required));
        assert_eq!(v.verify_moderation_jwt(Some("  "), MEMBERSHIPS, &[&services()]).await, Err(AuthError::Required));
    }

    /// The host checks on the moderation path: `aud` bare or
    /// `#bsky_appview`, never `#atproto_labeler`; `lxm` this method, not
    /// another moderation method; at most an hour between `iat` and `exp`.
    #[tokio::test]
    async fn moderation_tokens_take_the_core_host_checks() {
        let (v, _drainer) = verifier(moderation_fetcher(), 100, 16);
        let now = chrono::Utc::now().timestamp();
        let token = |aud: &str, lxm: &str, window: i64| {
            mint_claims(&signing_key(21), &json!({"iss": labeler_iss(), "aud": aud, "lxm": lxm, "iat": now, "exp": now + window}))
        };
        let (bare, appview, labeler) = (aud(), format!("{}#bsky_appview", aud()), format!("{}#atproto_labeler", aud()));
        for (aud, lxm, window, ok) in [
            (bare.as_str(), MEMBERSHIPS, 60, true),
            (appview.as_str(), MEMBERSHIPS, 60, true),
            (labeler.as_str(), MEMBERSHIPS, 60, false),
            (bare.as_str(), "tools.cairn.appview.getRecordVersions", 60, false),
            (bare.as_str(), "tools.cairn.appview.listPrivatePosts", 60, false),
            (bare.as_str(), MEMBERSHIPS, 3_600, true),
            (bare.as_str(), MEMBERSHIPS, 3_601, false),
            ("did:web:elsewhere.example", MEMBERSHIPS, 60, false),
        ] {
            let got = v.verify_moderation_jwt(Some(&token(aud, lxm, window)), MEMBERSHIPS, &[&services()]).await;
            assert_eq!(got.is_ok(), ok, "{aud} {lxm} {window}: {got:?}");
        }
    }

    /// A labeler-form token from a configured DID is refused on every other
    /// route: the stock config has no `iss` fragment rule.
    #[tokio::test]
    async fn labeler_tokens_are_refused_off_the_moderation_path() {
        let fetcher = moderation_fetcher();
        let (v, _drainer) = verifier(fetcher.clone(), 100, 16);
        for method in [METHOD, "app.nearhorizon.actor.getMembership"] {
            let token = mint(&signing_key(21), &labeler_iss(), &aud(), Some(method));
            assert!(matches!(v.verify_request_jwt(Some(&token), method).await, Err(AuthError::Invalid(_))), "{method}");
        }
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0, "malformed before any resolution");
    }

    /// The moderation service's `#atproto_label` key changes: a token with
    /// the new key verifies after one refresh of the bare DID.
    #[tokio::test]
    async fn a_rotated_label_key_verifies_after_one_refresh() {
        let fetcher = moderation_fetcher();
        let (v, _drainer) = verifier(fetcher.clone(), 100, 16);
        let old = mint(&signing_key(21), &labeler_iss(), &aud(), Some(MEMBERSHIPS));
        assert!(v.verify_moderation_jwt(Some(&old), MEMBERSHIPS, &[&services()]).await.is_ok());
        fetcher.set_label_key(MODERATION, signing_key(22));
        let before = fetcher.calls.load(Ordering::SeqCst);
        let new = mint(&signing_key(22), &labeler_iss(), &aud(), Some(MEMBERSHIPS));
        assert!(v.verify_moderation_jwt(Some(&new), MEMBERSHIPS, &[&services()]).await.is_ok());
        assert_eq!(fetcher.calls.load(Ordering::SeqCst), before + 1, "one fetch after the invalidate");
        assert_eq!(*fetcher.refreshed.lock().expect("lock"), [MODERATION], "refreshed by its bare DID");
    }

    /// Serves one moderation service's DID document, as the PLC directory
    /// would, and counts the reads.
    async fn plc_document(axum::extract::State((doc, calls)): axum::extract::State<(serde_json::Value, Arc<AtomicUsize>)>) -> axum::Json<serde_json::Value> {
        calls.fetch_add(1, Ordering::SeqCst);
        axum::Json(doc)
    }

    /// Through Prism's own JWT resolver path (the fetch cell, the identity
    /// resolver reading the directory, its cache, and kryphocron's parser),
    /// a labeler-form token verifies against `#atproto_label` only: the
    /// method fragments survive the fetch and the cached copy alike.
    #[tokio::test]
    async fn labeler_tokens_verify_through_the_real_resolver_path() {
        use crate::identity::{IdentityResolver, IdentitySettings, JwtFetchCell, PersistencePolicy};

        struct Persist;
        impl PersistencePolicy for Persist {
            fn in_persistence_set(&self, _did: &str) -> bool {
                true
            }
        }

        let Some(db) = crate::test_support::fresh_db("jwt_labeler_real_path").await else {
            return;
        };
        let key = |seed: u8| multikey(signing_key(seed).verifying_key().to_sec1_point(true).as_bytes());
        let doc = json!({
            "id": MODERATION,
            "alsoKnownAs": ["at://moderation.community-a.example"],
            "verificationMethod": [
                {"id": format!("{MODERATION}#atproto"), "type": "Multikey", "controller": MODERATION, "publicKeyMultibase": key(20)},
                {"id": format!("{MODERATION}#atproto_label"), "type": "Multikey", "controller": MODERATION, "publicKeyMultibase": key(21)},
            ],
            "service": [
                {"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": "https://pds.community-a.example"},
                {"id": "#atproto_labeler", "type": "AtprotoLabeler", "serviceEndpoint": "https://moderation.community-a.example"},
            ],
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let plc = crate::test_support::serve_fake(axum::Router::new().route("/{did}", axum::routing::get(plc_document)).with_state((doc, Arc::clone(&calls)))).await;
        let settings = IdentitySettings { plc_url: plc, fresh: Duration::from_secs(3600), stale_max: Duration::from_secs(86_400) };
        let resolver = IdentityResolver::new(crate::net::Transports::loopback_for_tests(), db.pool.clone(), settings, Arc::new(Persist), crate::net::Intent::Public);
        let identity = ServiceKey::new(AUDIENCE_HOST, &[7u8; 32]).expect("key").service_identity().expect("identity");
        let build = || JwtVerifier::new(identity.clone(), GuardedDidFetcher::new(resolver.clone(), JwtFetchCell::new()), 100, 16);
        let token = |seed: u8| mint(&signing_key(seed), &labeler_iss(), &aud(), Some(MEMBERSHIPS));

        let (v, _drainer) = build();
        let caller = v.verify_moderation_jwt(Some(&token(21)), MEMBERSHIPS, &[&services()]).await.expect("verified from the directory's document");
        assert_eq!((caller.did.as_str(), caller.jwt.issuer_fragment()), (MODERATION, Some(LABELER_ISS_FRAGMENT)));
        assert!(matches!(v.verify_moderation_jwt(Some(&token(20)), MEMBERSHIPS, &[&services()]).await, Err(AuthError::Invalid(_))), "the repo key never signs the labeler form");
        assert!(calls.load(Ordering::SeqCst) >= 1);
        // A new verifier and fetch cell: the stored copy (`did_cache`) is
        // read, with no directory read, and still carries the fragments.
        let read = calls.load(Ordering::SeqCst);
        let (fresh, _drainer) = build();
        assert!(fresh.verify_moderation_jwt(Some(&token(21)), MEMBERSHIPS, &[&services()]).await.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), read, "served from the stored copy");
        db.drop_db().await;
    }
}
