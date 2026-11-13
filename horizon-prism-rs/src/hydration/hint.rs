//! Small public views built here so their handlers return a sealed
//! [`PublicEmit`] (§7.2): the `app.nearhorizon.constellation.resolveDid`
//! view (§8.7), the `index.requestRecord` status (§5.9) and the
//! `actor.getMembership` answer (private posting §4.1). Every input is
//! public: the DID document, the routing table, scope membership, the
//! caller's own write outcome and the caller's own membership.

use serde_json::{Value, json};

use super::PublicEmit;

/// The fields of a routing hint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingHint {
    pub did: String,
    pub pds: Option<String>,
    pub handle: Option<String>,
    /// Network name, `community`, or `None` when unknown.
    pub home_network: Option<String>,
    /// `None` for `community` (use this AppView) and for unknown. Unless
    /// the public-indexing mode is On, a `community` DID names the first
    /// cascade AppView instead (C4).
    pub home_appview: Option<String>,
    /// Enabled network names in fallback order.
    pub cascade: Vec<String>,
    /// `Hydrator::stores_public_of`: the mode is On and the DID is in
    /// `scope_dids`.
    pub local_indexed: bool,
}

/// The `app.nearhorizon.index.requestRecord` output (§5.9): the outcome for
/// the caller's own record only, and whether the caller's repository is
/// applied up to the fetched rev (`caughtUp`, private posting §3.8).
#[must_use]
pub fn index_status(status: crate::firehose::index_request::IndexStatus, caught_up: bool) -> PublicEmit<Value> {
    PublicEmit::new(json!({ "status": status.as_str(), "caughtUp": caught_up }))
}

/// The caller's membership as `app.nearhorizon.actor.getMembership`
/// answers it (private posting §4.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipStatus {
    /// A ready member.
    Member,
    /// Enrolled, not ready yet (or being purged).
    Indexing,
    /// A member being re-indexed after an interruption (degraded-mode design
    /// §3.5): readiness cleared after it was first set.
    Reindexing,
    /// Not enrolled now: "not now", not "never".
    NotEligible,
}

impl MembershipStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Member => "member",
            Self::Indexing => "indexing",
            Self::Reindexing => "reindexing",
            Self::NotEligible => "notEligible",
        }
    }
}

/// The `getMembership` output: the caller's own state, the families this
/// build serves, the caller's `permissions` and how long the client may act
/// on the answer (`validForSecs`, fast-reads design §4.1). No private fact
/// is in it. `kryphocron_labelers` is given for a ready member only: the
/// configured kryphocron moderation services, which a client keeps out of
/// what it sends; for everyone else the key is absent. For an Aster
/// moderator (`aster`), the `aster` object with its labels.
#[must_use]
pub fn membership(status: MembershipStatus, features: &[&str], permissions: Value, valid_for_secs: u64, kryphocron_labelers: Option<&[String]>, aster: bool) -> PublicEmit<Value> {
    let mut out = json!({
        "status": status.as_str(),
        "features": features,
        "permissions": permissions,
        "validForSecs": valid_for_secs,
    });
    if let Some(dids) = kryphocron_labelers {
        out["kryphocronLabelers"] = json!(dids);
    }
    if aster {
        out["aster"] = json!({"labels": {"action": "Reveal", "undo": "Obscure", "marker": "Revealed"}});
    }
    PublicEmit::new(out)
}

/// The `resolveDid` output.
#[must_use]
pub fn routing_hint(h: &RoutingHint) -> PublicEmit<Value> {
    PublicEmit::new(json!({
        "did": h.did,
        "pds": h.pds,
        "handle": h.handle,
        "homeNetwork": h.home_network,
        "homeAppview": h.home_appview,
        "cascade": h.cascade,
        "capabilities": { "localIndexed": h.local_indexed },
    }))
}
