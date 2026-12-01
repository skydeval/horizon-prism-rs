//! Who may use Umbrae here (umbrae open access): one helper for every
//! gate. A ban first, then membership, then the open access switch.
//!
//! - `Member` and `Open` pass; `Banned` answers 403 `Banned`; `Refused`
//!   answers as before open access (the non-member answer of each gate).
//! - Open access changes who may call Prism, never a space's member list:
//!   a group, followers or only-me space is read by the members its own
//!   policy lists, whoever asks. Only everyone spaces take "every account
//!   Prism admits" ([`Umbrae::everyone_admitted`]), which an Umbrae user is while
//!   the switch is on.

use axum::http::StatusCode;

use super::Umbrae;
use crate::xrpc::errors::XrpcError;

/// What an account may do with Umbrae here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UmbraeAccess {
    /// A `members` row, ready or not.
    Member,
    /// Not a member, with open access on: an Umbrae user.
    Open,
    /// On the Umbrae ban list, member or not.
    Banned,
    /// Not a member, open access off.
    Refused,
}

impl UmbraeAccess {
    /// Whether the account may use Umbrae here.
    pub(crate) fn passes(self) -> bool {
        matches!(self, Self::Member | Self::Open)
    }
}

/// 403 `Banned`: the answer to a banned account on every Umbrae method.
pub(crate) fn banned() -> XrpcError {
    XrpcError::new(StatusCode::FORBIDDEN, "Banned", "This account may not use Umbrae here")
}

impl Umbrae {
    /// `umbrae.open_access.enabled`, read live; off before the live values
    /// are set.
    pub(crate) fn open_access(&self) -> bool {
        self.live.get().is_some_and(|l| l.load().umbrae_open_access)
    }

    /// Whether `did` is on the Umbrae ban list.
    pub(crate) fn banned(&self, did: &str) -> bool {
        self.bans().contains(did)
    }

    /// [`UmbraeAccess`] for `did`, whose membership (a `members` row,
    /// ready or not) is `member`.
    pub(crate) fn umbrae_access_of(&self, did: &str, member: bool) -> UmbraeAccess {
        if self.banned(did) {
            UmbraeAccess::Banned
        } else if member {
            UmbraeAccess::Member
        } else if self.open_access() {
            UmbraeAccess::Open
        } else {
            UmbraeAccess::Refused
        }
    }

    /// [`UmbraeAccess`] for `did`, its membership read now.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn access(&self, did: &str) -> Result<UmbraeAccess, sqlx::Error> {
        if self.banned(did) {
            return Ok(UmbraeAccess::Banned);
        }
        let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(did).fetch_one(&self.pool).await?;
        Ok(self.umbrae_access_of(did, member))
    }

    /// "Every account Prism admits" for everyone spaces: a member (by the
    /// scope sets, `is_member`), or, while open access is on, any account
    /// not banned. With the switch off this is `is_member`.
    pub(crate) fn everyone_admitted(&self, did: &str, is_member: bool) -> bool {
        is_member || (self.open_access() && !self.banned(did))
    }

    /// Who sees the Umbrae labelers: a ready member, or an Umbrae user;
    /// never a banned account.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn umbrae_viewer(&self, did: &str) -> Result<bool, sqlx::Error> {
        if self.banned(did) {
            return Ok(false);
        }
        let ready: Option<bool> = sqlx::query_scalar("SELECT ready_at IS NOT NULL FROM members WHERE did = $1").bind(did).fetch_optional(&self.pool).await?;
        Ok(match ready {
            Some(ready) => ready,
            None => self.open_access(),
        })
    }
}
