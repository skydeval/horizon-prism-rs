//! Cairn Mod Reveal: the `app.nearhorizon.aster.*` reads, served to the
//! moderators holding cairn's Reveal permission only ([`holders`]), and
//! never logged. Each read is what a signed-out reader of this AppView
//! would see if no account had blocked any other: blocks between the
//! moderator and the accounts in it, and between any two other accounts,
//! are set aside:
//! - `getPostThread` ([`reads`]): the thread around a post;
//! - `getProfile` ([`reads`]): an account's profile;
//! - `getAuthorFeed` ([`reads`]): an account's posts, by
//!   `app.bsky.feed.getAuthorFeed`'s filters (its replies tab included);
//! - `getFollowers` and `getFollows` ([`reads`]): an account's followers
//!   and the accounts it follows.
//!
//! `getPrivateAuthorFeed` ([`reads`]) is read as the moderator instead: an
//! account's kryphocron posts as the moderator would see them if no account
//! had blocked any other. The audiences stay the private tier's.
//!
//! For every one of them:
//! - A procedure (POST, JSON input), so the subject stays out of query
//!   strings, with a service token whose `lxm` is the method.
//!   Authentication only: the caller need not be a member.
//! - The `aster` rate class is charged by the caller's DID before the
//!   holders are read. A caller who holds no Reveal permission now is
//!   `403 NotPermitted`; with no label service and no Umbrae moderation
//!   labeler, that is everyone. Nothing is stored for it.
//! - Input that is not a post URI or an account, or out of range, is
//!   `400 InvalidRequest`.
//! - The moderation gate applies as everywhere: a post it refuses is the
//!   `not-found` gap, an account it refuses getProfile's error.
//! - Everything is fetched for a signed-out reader: no viewer state, no
//!   block lookup of any kind, and every source asked without a user
//!   identity. The request's handle sets every block aside
//!   (`Requester::without_blocks`): a post or quote an upstream answer
//!   sent as blocked is read again ([`unblock`]), and the follows of an
//!   account not stored here come from its PDS. Embedded records (quotes)
//!   are resolved the same way. The request's `atproto-accept-labelers`
//!   applies as on Thread Lens.
//! - Reads are not logged: no row, no line naming the caller or the
//!   subject. Only [`METRIC_REVEALS`] counts them, by method, outcome and
//!   granting source.

pub mod holders;
pub mod reads;
pub mod unblock;

#[cfg(test)]
pub(crate) mod tests;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;

use crate::appview_clients::accept_labelers::{AcceptLabelers, LabelerScope};
use crate::config::ThreadLensConfig;
use crate::kryphocron_glue::VerifiedCaller;
use crate::private_tier::handlers::PrivateState;
use crate::threadlens::{Gap, Ladder};
use crate::threadlens::cursor::CursorKey;
use crate::xrpc::AppState;
use crate::xrpc::auth::{authenticate, request_handle, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::pools::Requester;
use crate::xrpc::rate_limit::Family;

pub const GET_POST_THREAD: &str = "app.nearhorizon.aster.getPostThread";
pub const GET_PROFILE: &str = "app.nearhorizon.aster.getProfile";
pub const GET_AUTHOR_FEED: &str = "app.nearhorizon.aster.getAuthorFeed";
pub const GET_PRIVATE_AUTHOR_FEED: &str = "app.nearhorizon.aster.getPrivateAuthorFeed";
pub const GET_FOLLOWERS: &str = "app.nearhorizon.aster.getFollowers";
pub const GET_FOLLOWS: &str = "app.nearhorizon.aster.getFollows";
/// Every method.
pub const METHODS: [&str; 6] = [GET_POST_THREAD, GET_PROFILE, GET_AUTHOR_FEED, GET_PRIVATE_AUTHOR_FEED, GET_FOLLOWERS, GET_FOLLOWS];
/// Calls refused before anything is read, by reason.
pub const METRIC_REFUSED: &str = "aster_refused_total";
/// Answers to moderators, by method, outcome and granting source; never by
/// caller or subject.
pub const METRIC_REVEALS: &str = "aster_reveals_total";
/// The collection a URI must name.
const POST_COLLECTION: &str = "app.bsky.feed.post";

/// What a call answered, as counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// A thread whose anchor is a post, a profile, a feed or a list.
    Shown,
    /// The moderation gate refused the post or the account.
    Withheld,
    /// The input is not a post URI or an account, or out of range.
    Invalid,
    Deleted,
    NotFound,
    UpstreamUnavailable,
    ContentStripped,
}

impl Outcome {
    /// The outcome of a gap answer. A gap other than these four is answered
    /// as `not-found`.
    #[must_use]
    pub fn of_gap(gap: Gap) -> Self {
        match gap {
            Gap::Deleted => Self::Deleted,
            Gap::UpstreamUnavailable => Self::UpstreamUnavailable,
            Gap::ContentStripped => Self::ContentStripped,
            _ => Self::NotFound,
        }
    }

    /// The metric's `outcome` label.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Shown => "shown",
            Self::Withheld => "withheld",
            Self::Invalid => "invalid",
            Self::Deleted => "deleted",
            Self::NotFound => "not-found",
            Self::UpstreamUnavailable => "upstream-unavailable",
            Self::ContentStripped => "content-stripped",
        }
    }
}

/// Handler state.
#[derive(Clone)]
pub struct AsterState {
    pub app: AppState,
    /// The same ladder Thread Lens is given.
    pub ladder: Ladder,
    /// Thread Lens's bounds, for `getPostThread`.
    pub thread: ThreadLensConfig,
    /// Thread Lens's cursor key, for the reply markers the assembly seals.
    pub cursor_key: CursorKey,
    /// The private tier's state, for `getPrivateAuthorFeed`; none: that
    /// method is not served.
    pub private: Option<PrivateState>,
}

/// The routes, merged into the app by `serve`.
pub fn router(state: AsterState) -> Router {
    Router::new()
        .route(&crate::admin::usage::path("aster", GET_POST_THREAD), post(reads::get_post_thread))
        .route(&crate::admin::usage::path("aster", GET_PROFILE), post(reads::get_profile))
        .route(&crate::admin::usage::path("aster", GET_AUTHOR_FEED), post(reads::get_author_feed))
        .route(&crate::admin::usage::path("aster", GET_PRIVATE_AUTHOR_FEED), post(reads::get_private_author_feed))
        .route(&crate::admin::usage::path("aster", GET_FOLLOWERS), post(reads::get_followers))
        .route(&crate::admin::usage::path("aster", GET_FOLLOWS), post(reads::get_follows))
        .with_state(state)
}

/// Whether `u` is exactly `at://<DID>/app.bsky.feed.post/<rkey>`.
fn post_uri(u: &str) -> bool {
    let Some(rest) = u.strip_prefix("at://") else {
        return false;
    };
    let mut parts = rest.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(did), Some(collection), Some(rkey), None) => {
            proto_blue::syntax::Did::is_valid(did) && collection == POST_COLLECTION && proto_blue::syntax::RecordKey::is_valid(rkey)
        }
        _ => false,
    }
}

/// Count an answer to a moderator: its method, outcome and granting
/// source only. Nothing is stored or logged.
fn count(method: &'static str, outcome: Outcome, granted_by: holders::Grant) {
    metrics::counter!(METRIC_REVEALS, "method" => method, "outcome" => outcome.label(), "source" => granted_by.source()).increment(1);
}

/// A caller let through: the source that granted it, and the request's
/// handle, which carries no user identity and sets every block aside.
struct Admitted {
    granted_by: holders::Grant,
    req: Requester,
    /// The caller, for the one read made as the caller
    /// (`getPrivateAuthorFeed`).
    caller: VerifiedCaller,
    ip: std::net::IpAddr,
}

/// Authentication (a taken-down caller is refused there), the rate class
/// by the caller's DID, then the holders now: the label service's and the
/// Umbrae labeler groups', together. Nothing is stored for a refusal.
async fn admit(s: &AsterState, headers: &HeaderMap, peer: SocketAddr, method: &str) -> Result<Admitted, XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate(&s.app, authorization, method).await?;
    let ip = request_ip(&s.app, headers, peer);
    s.app.limits.charge(method, Family::Aster, Some(&caller.did), ip)?;
    let req = request_handle(None, ip).without_blocks();
    let Some(granted_by) = s.app.membership.aster_holders.granted_by(&caller.did) else {
        metrics::counter!(METRIC_REFUSED, "reason" => "not_moderator").increment(1);
        return Err(XrpcError::new(StatusCode::FORBIDDEN, "NotPermitted", "This account may not use this method"));
    };
    Ok(Admitted { granted_by, req, caller, ip })
}

/// The request's labelers, as on Thread Lens.
fn labeler_scope(s: &AsterState, headers: &HeaderMap) -> Option<Arc<LabelerScope>> {
    AcceptLabelers::from_headers(headers).map(|accept| LabelerScope::new(accept, s.ladder.hydrator().labeler_did(), &s.app.membership.kryphocron_services))
}

/// A URI that is not a post's: `400`.
fn refuse_uri(a: &Admitted, method: &'static str) -> XrpcError {
    count(method, Outcome::Invalid, a.granted_by);
    XrpcError::invalid("Error: uri must be an app.bsky.feed.post at-uri")
}
