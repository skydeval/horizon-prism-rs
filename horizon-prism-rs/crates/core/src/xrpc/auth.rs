//! Request authentication and the per-endpoint gate (design-v2 §6.8, §7.1,
//! §7.4, §9.2).
//!
//! Callers are authenticated by `kryphocron_glue::verify_request_jwt`; public
//! reads construct no kryphocron `AuthContext` (§13 row 182). Viewer column:
//! - `opt`: an absent `Authorization` is anonymous; a present one must verify;
//! - `member`: auth required and the caller must be a member (`NotEnrolled`),
//!   and ready unless the endpoint is mute management (`NotReady`).
//!   `getTimeline`, `listNotifications` and `getUnreadCount` trigger
//!   auto-enroll, as does `actor.getMembership` (`handlers::membership`),
//!   which has no member gate.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::SystemTime;

use async_trait::async_trait;
use axum::http::HeaderMap;

use super::AppState;
use super::backstop::{self, Claims};
use super::errors::XrpcError;
use super::member_keys::KeyAge;
use super::pools::{ChargeKey, Requester};
use super::rate_limit::{Family, client_ip};
use super::handlers::membership::MembershipSettings;
use super::handlers::moderation::GET_RESTORE_STATES;
use crate::aggregations::enroll::Enrollment;
use crate::hydration::Viewer;
use crate::kryphocron_glue::jwt::{IssuerRefresh, MemoryVerdict, fragment_allowed};
use crate::kryphocron_glue::{AuthError, JwtVerifier, VerifiedCaller};

/// Verifies `Authorization` headers for a method.
#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn verify(&self, authorization: Option<&str>, method: &str) -> Result<VerifiedCaller, AuthError>;

    /// [`Authenticator::verify`] for a proxied service's route: the `aud`
    /// fragment is absent or one of `fragments` (design-v3 §6.7.5.4).
    async fn verify_for(&self, authorization: Option<&str>, method: &str, _fragments: &[String]) -> Result<VerifiedCaller, AuthError> {
        self.verify(authorization, method).await
    }

    /// The backstop's claims pre-check on the token's unverified payload
    /// ([`backstop::precheck`]). `None` by default: nothing is pre-verified.
    fn precheck(&self, _authorization: &str, _method: &str) -> Option<Claims> {
        None
    }

    /// Verify against one in-memory DID document, with no network call.
    async fn verify_in_memory(&self, _authorization: &str, _method: &str, _document: &[u8]) -> MemoryVerdict {
        MemoryVerdict::NotVerified
    }

    /// Verify a moderation service's token for one of the moderation
    /// methods: the caller must be in one of the method's caller lists,
    /// `callers`, in the bare or the labeler form of `iss`
    /// ([`JwtVerifier::verify_moderation_jwt`]). Refuses everyone by
    /// default.
    async fn verify_moderation(&self, authorization: Option<&str>, _method: &str, _callers: &[&[String]]) -> Result<VerifiedCaller, AuthError> {
        match authorization.map(str::trim).filter(|a| !a.is_empty()) {
            None => Err(AuthError::Required),
            Some(_) => Err(AuthError::Invalid("not a moderation service of this AppView".to_string())),
        }
    }
}

#[async_trait]
impl<F: IssuerRefresh> Authenticator for JwtVerifier<F> {
    async fn verify(&self, authorization: Option<&str>, method: &str) -> Result<VerifiedCaller, AuthError> {
        self.verify_request_jwt(authorization, method).await
    }

    async fn verify_for(&self, authorization: Option<&str>, method: &str, fragments: &[String]) -> Result<VerifiedCaller, AuthError> {
        self.verify_request_jwt_for(authorization, method, fragments).await
    }

    fn precheck(&self, authorization: &str, method: &str) -> Option<Claims> {
        backstop::precheck(authorization, self.service_did(), method, self.config(), SystemTime::now())
    }

    async fn verify_in_memory(&self, authorization: &str, method: &str, document: &[u8]) -> MemoryVerdict {
        JwtVerifier::verify_in_memory(self, authorization, method, document).await
    }

    async fn verify_moderation(&self, authorization: Option<&str>, method: &str, callers: &[&[String]]) -> Result<VerifiedCaller, AuthError> {
        self.verify_moderation_jwt(authorization, method, callers).await
    }
}

/// Authenticate a request's token for `method` (§6.8).
///
/// - A caller the backstop already verified with a fresh in-memory key is
///   returned as is: the token is not verified twice.
/// - Otherwise the verifier runs, under §II-6.7's freshness rule. If the
///   issuer lookup found no budget, the answer is `429`, never `401`
///   (design-v3 §II-8.3, R3-212).
/// - Either way, a caller whose account is taken down here is refused.
///
/// # Errors
///
/// `AuthRequired`, `InvalidToken`, `RateLimitExceeded` or `AccountTakedown`.
pub async fn authenticate(state: &AppState, authorization: Option<&str>, method: &str) -> Result<VerifiedCaller, XrpcError> {
    authenticate_for(state, authorization, method, None).await
}

/// [`authenticate`], with a proxied service's `aud` fragment allowlist in
/// place of the core one when `fragments` is given (design-v3 §6.7.5.4). The
/// allowlist applies to a caller the backstop already verified too; its
/// signature is still not verified twice.
///
/// # Errors
///
/// As [`authenticate`].
pub async fn authenticate_for(
    state: &AppState,
    authorization: Option<&str>,
    method: &str,
    fragments: Option<&[String]>,
) -> Result<VerifiedCaller, XrpcError> {
    let selected = backstop::selected();
    if let (Some(s), Some(a)) = (&selected, authorization)
        && let Some(caller) = s.verified(a)
    {
        return match fragments {
            Some(allowed) if !fragment_allowed(&caller.jwt, allowed) => {
                Err(AuthError::Invalid("aud fragment is not served on this route".to_string()).into())
            }
            _ => refuse_taken_down(state, caller).await,
        };
    }
    let verified = match fragments {
        Some(allowed) => state.auth.verify_for(authorization, method, allowed).await,
        None => state.auth.verify(authorization, method).await,
    };
    match verified {
        Ok(caller) => {
            // A verification here with a fresh key is a recent success for
            // the caller at this IP key (R3-233).
            if let (Some(b), Some(ChargeKey::Ip(ip))) = (state.limits.backstop(), selected.as_ref().map(|s| s.req.key()))
                && let Some(key) = b.keys.get(&caller.did)
                && key.age(chrono::Utc::now()) == Some(KeyAge::Fresh)
            {
                b.limits.record_prepare_success(*ip, &caller.did, key.print);
            }
            refuse_taken_down(state, caller).await
        }
        Err(e) => match selected.and_then(|s| s.req.exhausted()) {
            // The auth-path 429 (design-v4 §II-8.3, R3-212).
            Some(exhausted) => {
                metrics::counter!(METRIC_AUTH_BUDGET_EXHAUSTED).increment(1);
                Err(exhausted.into())
            }
            None => Err(e.into()),
        },
    }
}

/// Whether an enforced `!takedown` (the operator's, or a moderation
/// service's, `!suspend` included) names the caller's account.
pub const CALLER_TAKEN_DOWN_SQL: &str = "SELECT EXISTS (SELECT 1 FROM enforced_labels WHERE subject = $1 AND val = '!takedown')";

/// `caller`, unless its account is taken down here: then `400
/// AccountTakedown`. One indexed statement per authenticated request.
async fn refuse_taken_down(state: &AppState, caller: VerifiedCaller) -> Result<VerifiedCaller, XrpcError> {
    let bans = crate::host_bans::HostBans::global();
    // The caller's address, remembered for an account ban, before any refusal, so a banned account's attempts count too.
    crate::host_bans::addresses::remember(bans, &caller.did);
    // A host ban, stored (no query) or by the caller's cached document.
    if state.hydrator.scope().host_banned().contains(&caller.did) || bans.is_banned(&caller.did) || crate::host_bans::caller_covered(bans, &caller.did).await {
        bans.refused(crate::host_bans::Refused::Caller);
        return Err(XrpcError::new(axum::http::StatusCode::BAD_REQUEST, "AccountTakedown", "This account's server is banned here."));
    }
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::noted::note("caller_takedown_probe");
    let down: bool = sqlx::query_scalar(CALLER_TAKEN_DOWN_SQL).bind(&caller.did).fetch_one(state.hydrator.pool()).await?;
    if down { Err(XrpcError::account_takedown()) } else { Ok(caller) }
}

/// The caller lists of a moderation method: `moderation.services`, and for
/// `getRestoreStates` alone `moderation.kryphocron_services` too. Every other
/// method, one added later included, gets the public list only; only an
/// edit here widens a method.
#[must_use]
pub fn moderation_callers<'a>(m: &'a MembershipSettings, method: &str) -> [&'a [String]; 2] {
    match method {
        GET_RESTORE_STATES => [&*m.moderation_services, &*m.kryphocron_services],
        _ => [&*m.moderation_services, &[]],
    }
}

/// Authenticate a moderation service's request for `method`, one of the
/// moderation methods. Only their handlers call it, as their first step:
/// the caller must be a DID in one of the method's caller lists
/// ([`moderation_callers`]), checked before any lookup, so no other caller
/// makes this Prism resolve anything. The handler cannot choose the lists.
/// The backstop's pre-verified caller is not used: a labeler-form token
/// never has one.
///
/// # Errors
///
/// `AuthRequired`, `InvalidToken`, or `RateLimitExceeded` when the issuer
/// lookup found no budget.
pub async fn authenticate_moderation(state: &AppState, authorization: Option<&str>, method: &str) -> Result<VerifiedCaller, XrpcError> {
    match state.auth.verify_moderation(authorization, method, &moderation_callers(&state.membership, method)).await {
        Ok(caller) => Ok(caller),
        Err(e) => match backstop::selected().and_then(|s| s.req.exhausted()) {
            Some(exhausted) => {
                metrics::counter!(METRIC_AUTH_BUDGET_EXHAUSTED).increment(1);
                Err(exhausted.into())
            }
            None => Err(e.into()),
        },
    }
}

/// `auth_budget_exhausted_total`: requests answered `429` because the
/// budget for resolving the token's issuer ran out (design-v4 §II-8.3,
/// R3-212), never `401`.
pub const METRIC_AUTH_BUDGET_EXHAUSTED: &str = "auth_budget_exhausted_total";

/// The handle a request's upstream calls are charged to: the one the
/// backstop selected, or, where no backstop ran (tests), a ready member's
/// DID or the IP key.
#[must_use]
pub fn request_handle(ready_member: Option<&str>, ip: IpAddr) -> Requester {
    backstop::selected().map_or_else(|| Requester::of(ready_member, ip), |s| s.req)
}

/// The viewer column of §7.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Opt,
    Member { ready: bool, enroll: bool },
}

/// Query parameters, including repeated keys (`actors=a&actors=b`).
#[derive(Debug, Clone, Default)]
pub struct Params(HashMap<String, Vec<String>>);

impl Params {
    #[must_use]
    pub fn parse(raw: Option<&str>) -> Self {
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        for (k, v) in url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
            map.entry(k.into_owned()).or_default().push(v.into_owned());
        }
        Self(map)
    }

    #[must_use]
    pub fn one(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.first()).map(String::as_str)
    }

    #[must_use]
    pub fn all(&self, key: &str) -> Vec<String> {
        self.0.get(key).cloned().unwrap_or_default()
    }

    /// A required parameter.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when missing.
    pub fn required(&self, key: &str) -> Result<&str, XrpcError> {
        self.one(key)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| XrpcError::invalid(format!("Error: Params must have the property \"{key}\"")))
    }

    /// An optional unsigned integer.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when present but not a number.
    pub fn u32(&self, key: &str) -> Result<Option<u32>, XrpcError> {
        self.one(key)
            .map(|v| v.parse().map_err(|_| XrpcError::invalid(format!("Error: {key} must be an integer"))))
            .transpose()
    }

    #[must_use]
    pub fn bool(&self, key: &str) -> bool {
        self.one(key).is_some_and(|v| v == "true")
    }
}

/// A prepared request.
#[derive(Debug, Clone)]
pub struct Prepared {
    pub viewer: Viewer,
    pub ip: IpAddr,
    /// Who the request's upstream calls are charged to: a ready member by
    /// DID, everyone else by IP key.
    pub req: Requester,
}

/// The client IP for a request.
#[must_use]
pub fn request_ip(state: &AppState, headers: &HeaderMap, peer: SocketAddr) -> IpAddr {
    let xff = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok());
    client_ip(peer.ip(), xff, state.trusted_proxy)
}

/// Authenticate, rate-limit and gate one request.
///
/// # Errors
///
/// The request's XRPC error.
pub async fn prepare(
    state: &AppState,
    headers: &HeaderMap,
    peer: SocketAddr,
    method: &str,
    access: Access,
    write: bool,
) -> Result<Prepared, XrpcError> {
    let ip = request_ip(state, headers, peer);
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = match (access, authorization) {
        (Access::Opt, None) => None,
        _ => Some(authenticate(state, authorization, method).await?),
    };
    let family = if write { Family::Write } else { Family::Read };
    state.limits.charge(method, family, caller.as_ref().map(|c| c.did.as_str()), ip)?;
    let caller_did = caller.map(|c| c.did);
    if let Access::Member { ready, enroll } = access {
        let did = caller_did.as_deref().ok_or_else(|| XrpcError::from(AuthError::Required))?;
        let state_now = if enroll {
            match &state.enroller {
                Some(e) => e.check(did).await?,
                None => member_state(state, did).await?,
            }
        } else {
            member_state(state, did).await?
        };
        match state_now {
            Enrollment::Member { ready: true, .. } => {}
            Enrollment::Member { ready: false, .. } if !ready => {}
            // Degraded-mode design §3.5: re-indexing after the first time.
            Enrollment::Member { ready: false, reindexing: true } => {
                return Err(XrpcError::reindexing(state.membership.reindex_retry_secs, "public"));
            }
            Enrollment::Member { ready: false, .. } | Enrollment::Enrolled | Enrollment::Purging => {
                return Err(XrpcError::not_ready());
            }
            Enrollment::Refused(_) => return Err(XrpcError::not_enrolled()),
        }
    }
    let viewer = state.hydrator.viewer(caller_did.as_deref()).await?;
    let req = request_handle(viewer.state_did(), ip);
    // A ready member's public request gets its Farsight handle here
    // (design-v3 §5.14.5). The private-tier gate below attaches none, so
    // private reads never reach Farsight's lookup (the private pipeline's
    // own block check uses its separate budget).
    if viewer.state_did().is_some()
        && let Some(farsight) = state.hydrator.farsight()
        && let Some(selected) = backstop::selected()
    {
        selected.attach_farsight(farsight.request(&req));
    }
    // Mute management works before readiness: act as the caller.
    let viewer = if matches!(access, Access::Member { ready: false, .. }) && !viewer.hydrate {
        Viewer {
            did: caller_did,
            hydrate: false,
        }
    } else {
        viewer
    };
    Ok(Prepared { viewer, ip, req })
}

/// The private-endpoint gate (§6.3 steps 1–2, §7.4): authentication
/// required, the `private` per-DID bucket (or the endpoint's configured
/// family), and a ready member. Returns the
/// verified caller, whose JWT feeds the kryphocron `AuthContext`. Failures
/// here are ordinary errors, outside the timing floor.
///
/// # Errors
///
/// `AuthRequired`/`InvalidToken`, `RateLimitExceeded`, `NotEnrolled`,
/// `NotReady`.
pub async fn prepare_private(
    state: &AppState,
    headers: &HeaderMap,
    peer: SocketAddr,
    method: &str,
) -> Result<VerifiedCaller, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(state, authorization, method).await?;
    let ip = request_ip(state, headers, peer);
    state.limits.charge(method, Family::Private, Some(&caller.did), ip)?;
    private_ready(state, &caller.did).await?;
    Ok(caller)
}

/// [`prepare_private`]'s membership step: `did` is a ready member.
///
/// # Errors
///
/// `NotEnrolled`, `NotReady`, `Reindexing`.
pub async fn private_ready(state: &AppState, did: &str) -> Result<(), XrpcError> {
    match member_state(state, did).await? {
        Enrollment::Member { ready: true, .. } => Ok(()),
        Enrollment::Member { ready: false, reindexing: true } => Err(XrpcError::reindexing(state.membership.reindex_retry_secs, "private")),
        Enrollment::Member { ready: false, .. } | Enrollment::Enrolled | Enrollment::Purging => Err(XrpcError::not_ready()),
        Enrollment::Refused(_) => Err(XrpcError::not_enrolled()),
    }
}

/// The gate for a member's own settings (private-appearance design §4):
/// `prepare_private` without the readiness steps. A member is served
/// whether or not its indexing is ready: nothing it reads or writes depends
/// on the index. `NotEnrolled` without a `members` row. Never enrols.
///
/// # Errors
///
/// `AuthRequired`/`InvalidToken`, `RateLimitExceeded`, `NotEnrolled`.
pub async fn prepare_private_own(state: &AppState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<VerifiedCaller, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(state, authorization, method).await?;
    let ip = request_ip(state, headers, peer);
    state.limits.charge(method, Family::Private, Some(&caller.did), ip)?;
    match member_state(state, &caller.did).await? {
        Enrollment::Member { .. } => Ok(caller),
        Enrollment::Enrolled | Enrollment::Purging | Enrollment::Refused(_) => Err(XrpcError::not_enrolled()),
    }
}

/// The gate for an account's own appearance, member or not
/// (private-appearance amendment 1 §5): `prepare_private_own`'s
/// authentication (the service JWT's verified issuer is the only DID the
/// caller can name) and `private` charge, then the caller's membership
/// handed back instead of refusing a non-member: `true` for any `members`
/// row, ready or not. The handler serves a non-member nothing but its own
/// retained row. Never enrols.
///
/// # Errors
///
/// `AuthRequired`/`InvalidToken`, `RateLimitExceeded`.
pub async fn prepare_private_self(state: &AppState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<(VerifiedCaller, bool), XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(state, authorization, method).await?;
    let ip = request_ip(state, headers, peer);
    state.limits.charge(method, Family::Private, Some(&caller.did), ip)?;
    let member = matches!(member_state(state, &caller.did).await?, Enrollment::Member { .. });
    Ok((caller, member))
}

/// The caller's membership without enrolling it.
pub(crate) async fn member_state(state: &AppState, did: &str) -> Result<Enrollment, sqlx::Error> {
    let row: Option<(bool, bool)> = sqlx::query_as(crate::aggregations::enroll::MEMBER_READINESS_SQL)
        .bind(did)
        .fetch_optional(state.hydrator.pool())
        .await?;
    Ok(match row {
        Some((ready, first_ready)) => Enrollment::member(ready, first_ready),
        None => Enrollment::Refused("not_member"),
    })
}
