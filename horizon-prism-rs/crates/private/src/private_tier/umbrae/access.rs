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

/// How often an Umbrae user's use is written, at most.
const OPEN_STAMP: std::time::Duration = std::time::Duration::from_secs(3600);

/// Stamps kept in memory before the old ones are let go.
const OPEN_STAMPS_MAX: usize = 100_000;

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

    /// An Umbrae user's gated call: its status looked at in the next
    /// writer round; at most once an hour, its `umbrae_open_users` row
    /// written, and while it has no `actors` row, the registering writer's
    /// refresh (its status read now, bounded, and the identity refresh that
    /// makes the row). Until the row exists it reads nothing (fail closed).
    /// Fail-soft: a failure is a warning.
    pub(crate) async fn note_open_user(&self, did: &str) {
        self.writers.note(&[did.to_string()]);
        let due = {
            let mut stamps = self.open_stamps.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = std::time::Instant::now();
            if stamps.get(did).is_some_and(|t| now.duration_since(*t) < OPEN_STAMP) {
                false
            } else {
                if stamps.len() >= OPEN_STAMPS_MAX {
                    stamps.retain(|_, t| now.duration_since(*t) < OPEN_STAMP);
                }
                stamps.insert(did.to_string(), now);
                true
            }
        };
        if !due {
            return;
        }
        let noted = sqlx::query("INSERT INTO umbrae_open_users (did) VALUES ($1) ON CONFLICT (did) DO UPDATE SET last_at = now()").bind(did).execute(&self.pool).await;
        if let Err(error) = noted {
            tracing::warn!(event = "umbrae_open_user_note_failed", %error, "an Umbrae user's use could not be written");
            return;
        }
        let known: Result<bool, sqlx::Error> =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1))").bind(did).fetch_one(&self.pool).await;
        if !known.unwrap_or(true) {
            self.refresh_writer(did).await;
        }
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
