//! `app.nearhorizon.umbrae.putDelegations` (design §8). Horizon hands
//! over delegations its member fetched with their own session; Prism
//! exchanges each for a credential and learns which spaces it wants next.
//!
//! - Each entry: the space a `tools.umbrae.space`; the token a delegation
//!   whose `iss` is the caller and `sub` the space, signed by the caller's
//!   `#atproto` key. A new space's row (pending, with its notify token) is
//!   committed before the host is called, so a confirmation the host sends
//!   meanwhile finds it.
//! - An answer is only about the caller's own delegation: never whether
//!   Prism already held the space, or who else delegated.
//! - Due (§8.4): no live credential, or within the margin of expiry and
//!   at least half its life old. `wanted` lists the due spaces the caller
//!   may see, one caller asked per space at a time.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use futures::StreamExt;
use umbrae_core::tokens::{self, Expect, TokenKind};
use umbrae_sync::{Authorize, Notify, SyncError};

use super::engine::claim_row;
use super::{Kind, Umbrae, metric, seal, unix_now};

/// Entries one call may carry.
pub(crate) const MAX_ENTRIES: usize = 25;
/// `wanted`'s length at most.
pub(crate) const MAX_WANTED: usize = 25;
/// The call's budget.
pub(crate) const BUDGET: Duration = Duration::from_secs(10);
/// How long a viewer holds a space's ask.
pub(crate) const ASK: TimeDelta = TimeDelta::minutes(2);
/// Horizon calls again at least this often.
pub(crate) const CADENCE: TimeDelta = TimeDelta::minutes(50);

/// One handed-over delegation.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub space: String,
    pub token: String,
}

/// What the host said to one delegation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    Ok,
    Refused,
    Invalid,
    Unavailable,
}

impl Status {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Refused => "refused",
            Self::Invalid => "invalid",
            Self::Unavailable => "unavailable",
        }
    }
}

/// The answer.
#[derive(Debug, Clone)]
pub(crate) struct Answer {
    pub results: Vec<(String, Status)>,
    pub wanted: Vec<String>,
    pub call_again_by: DateTime<Utc>,
}

/// The renewal margin for a credential of `life` seconds.
pub(crate) fn margin(life: i64) -> i64 {
    (life / 5).clamp(60, 600)
}

/// Whether a space is due for a delegation.
pub(crate) fn due(live: bool, expires: Option<DateTime<Utc>>, issued: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    let (true, Some(exp)) = (live, expires) else { return true };
    if now >= exp {
        return true;
    }
    let issued = issued.unwrap_or(exp);
    let life = (exp - issued).num_seconds().max(0);
    now + TimeDelta::seconds(margin(life)) >= exp && now - issued >= TimeDelta::seconds(life / 2)
}

/// Run `work` spawned and wait for it until `deadline`: its output by
/// then, else `None`, reported as not yet done. The work is never cancelled
/// at the deadline: it runs on, so a credential it gets can land after the
/// answer. That is harmless (the next call finds the space held) and keeps
/// the host's side whole: the host confirms Prism's notify registration
/// during `authorizeSpaceSync` and issues the credential, which a cancelled
/// call would drop, leaving its row's claim unsettled. A credential is
/// checked against the time its call started, so one a host issues more
/// than the tokens' clock skew later is refused all the same, and the row
/// settles as for any refusal. `putDelegations` and the community register
/// methods share it.
pub(crate) async fn by_deadline<T: Send + 'static>(deadline: tokio::time::Instant, work: impl std::future::Future<Output = T> + Send + 'static) -> Option<T> {
    tokio::time::timeout_at(deadline, tokio::spawn(work)).await.ok().and_then(Result::ok)
}

/// A host's refusal or a failure to reach it, for a delegation.
fn status_of(e: &SyncError) -> Status {
    match e {
        SyncError::Transport(_) | SyncError::Resolve(_) => Status::Unavailable,
        SyncError::Xrpc { status, .. } if *status >= 500 => Status::Unavailable,
        _ => Status::Refused,
    }
}

/// One candidate of `wanted`.
#[derive(Debug, sqlx::FromRow)]
struct Candidate {
    id: i64,
    uri: String,
    sealed_cred: Option<Vec<u8>>,
    cred_expires: Option<DateTime<Utc>>,
    cred_issued: Option<DateTime<Utc>>,
    asked: Option<String>,
    until_at: Option<DateTime<Utc>>,
}

impl Umbrae {
    /// Check a delegation's claims and signature: issued by `caller` for
    /// `space`, signed by the caller's `#atproto` key.
    async fn delegation_ok(&self, caller: &str, space: &str, token: &str) -> bool {
        let Ok(parsed) = tokens::parse(TokenKind::Delegation, token) else { return false };
        // A token signed before v0.5.0 names the space in the old form; the
        // signature is over the token as signed.
        let sub = parsed.claims.sub.clone();
        if parsed.claims.iss != caller || super::space_uri::accept(&sub) != space {
            return false;
        }
        if tokens::check_claims(&parsed, unix_now(), &Expect { aud: None, sub: Some(&sub) }).is_err() {
            return false;
        }
        let Ok(id) = umbrae_sync::Directory::resolve(&self.dir, caller, false).await else { return false };
        let verified = |k: Option<String>| k.and_then(|k| umbrae_core::didkey::parse_any(&k).ok()).is_some_and(|k| tokens::verify_signature(&parsed, &k).is_ok());
        if verified(id.signing_key) {
            return true;
        }
        umbrae_sync::Directory::resolve(&self.dir, caller, true).await.is_ok_and(|id| verified(id.signing_key))
    }

    /// The notify token of a space's row: the sealed one when it opens,
    /// else a fresh one, written now: the host's `confirmRegistration`
    /// arrives during `authorizeSpaceSync`, before any credential is stored.
    pub(crate) async fn notify_token(&self, id: i64, sealed: Option<&[u8]>) -> Result<String, sqlx::Error> {
        if let Some(t) = sealed.and_then(|s| self.key.open_str(&seal::notify_aad(id), s)) {
            return Ok(t);
        }
        let token = umbrae_sync::notify::new_token();
        sqlx::query("UPDATE private_spaces SET sealed_notify = $2 WHERE id = $1").bind(id).bind(self.key.seal_str(&seal::notify_aad(id), &token)).execute(&self.pool).await?;
        Ok(token)
    }

    /// One entry, to its end: its result for the caller.
    pub(crate) async fn one(self: Arc<Self>, caller: String, mut entry: Entry) -> Status {
        let Ok(space) = super::space_uri::space(&entry.space) else { return Status::Invalid };
        // Keyed, checked and stored by the new form only.
        entry.space = space.to_string();
        if space.space_type() != umbrae::SPACE_TYPE {
            return Status::Invalid;
        }
        if !self.delegation_ok(&caller, &entry.space, &entry.token).await {
            return Status::Invalid;
        }
        let kind = Kind::of(&space).unwrap_or(Kind::Group);
        // A community space is read by Prism's own client alone, and only
        // for a community kept here (umbrae-communities v2 §1): never on a
        // member's delegation.
        if matches!(kind, Kind::Community | Kind::Private) {
            return Status::Invalid;
        }
        // A block space (Umbrae v0.10.6) is personal: only its owner's
        // delegation is taken, whatever its host would say.
        if kind == Kind::Blocks && caller != space.authority() {
            return Status::Invalid;
        }
        let claimed = async {
            let mut conn = self.pool.acquire().await?;
            let (id, _created, sealed) = claim_row(&mut conn, &entry.space, space.authority(), kind).await?;
            let token = self.notify_token(id, sealed.as_deref()).await?;
            Ok::<_, sqlx::Error>((id, token))
        };
        let (id, token) = match claimed.await {
            Ok(c) => c,
            Err(error) => {
                tracing::warn!(event = "umbrae_delegation_store_failed", %error, "a delegation's space row could not be written");
                return Status::Unavailable;
            }
        };
        let attestation = self.client.as_ref().map(|c| c.attest(&self.hostname, space.authority(), unix_now()));
        let notify = Notify { endpoint: self.notify_endpoint(), token: token.clone() };
        let result = umbrae_sync::authorize_with_clock(&self.wire, &self.dir, &space, Authorize { delegation: &entry.token, attestation: attestation.as_deref(), notify: Some(&notify) }, unix_now).await;
        let status = match result {
            Ok(cred) => match self.store_credential(id, &entry.space, space.authority(), kind, &cred, &token).await {
                Ok(id) => {
                    if matches!(kind, Kind::Profile | Kind::Blocks) {
                        // The owner's profile space (Umbrae v0.7.4): known
                        // from now on, and synced before this answers, so
                        // a fresh delegation after a write is served at once.
                        // A block space (Umbrae v0.10.6) too: a block
                        // applies from this answer on.
                        if kind == Kind::Profile
                            && let Err(error) = super::profiles::mark_profile_owner(&self.pool, space.authority(), false).await
                        {
                            tracing::warn!(event = "umbrae_profile_owner_failed", space_id = id, %error, "a profile space's owner could not be recorded; its held space still hides the copies");
                        }
                        self.sync_now(id).await;
                    } else {
                        self.queue_sync(id);
                    }
                    Status::Ok
                }
                Err(_) => Status::Unavailable,
            },
            Err(SyncError::Xrpc { ref error, .. }) if error.as_str() == "SpaceDeleted" => {
                let _ = self.delete_space(id).await;
                Status::Refused
            }
            Err(e) => status_of(&e),
        };
        if status != Status::Ok {
            let _ = self.settle_failure(id, &caller, status).await;
        }
        metrics::counter!(metric::DELEGATIONS, "outcome" => status.word()).increment(1);
        status
    }

    /// A success: the credential sealed into the row (recreated if a
    /// refusal deleted it meanwhile), the row no longer pending, its ask
    /// cleared.
    pub(crate) async fn store_credential(&self, id: i64, uri: &str, authority: &str, kind: Kind, cred: &umbrae_sync::Credential, token: &str) -> Result<i64, sqlx::Error> {
        let expires = DateTime::from_timestamp(cred.expires_at(), 0);
        let row: i64 = sqlx::query_scalar(
            "INSERT INTO private_spaces (uri, authority, kind, pending, in_flight) VALUES ($1, $2, $3, false, 0) \
             ON CONFLICT (uri) DO UPDATE SET pending = false, pending_by = NULL, deleted = false, \
               in_flight = GREATEST(private_spaces.in_flight - 1, 0) \
             RETURNING id",
        )
        .bind(uri)
        .bind(authority)
        .bind(kind.word())
        .fetch_one(&self.pool)
        .await?;
        let sealed = self.seal_credential(row, cred);
        let notify = self.key.seal_str(&seal::notify_aad(row), token);
        sqlx::query("UPDATE private_spaces SET sealed_cred = $2, cred_expires = $3, cred_issued = now(), sealed_notify = $4 WHERE id = $1")
            .bind(row)
            .bind(sealed)
            .bind(expires)
            .bind(notify)
            .execute(&self.pool)
            .await?;
        self.set_cred_expires(row, expires);
        sqlx::query("DELETE FROM private_space_asks WHERE space_id = $1").bind(row).execute(&self.pool).await?;
        let _ = id;
        Ok(row)
    }

    /// A failure: the authorize settles; a pending row is deleted on a
    /// refusal when no other delegation of it is in flight, and kept for
    /// its delegator on `unavailable`.
    async fn settle_failure(&self, id: i64, caller: &str, status: Status) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_spaces SET in_flight = GREATEST(in_flight - 1, 0) WHERE id = $1").bind(id).execute(&self.pool).await?;
        match status {
            Status::Unavailable => {
                sqlx::query("UPDATE private_spaces SET pending_by = $2 WHERE id = $1 AND pending").bind(id).bind(caller).execute(&self.pool).await?;
            }
            _ => {
                sqlx::query("DELETE FROM private_spaces WHERE id = $1 AND pending AND (pending_by IS NULL OR pending_by = $2) AND in_flight = 0")
                    .bind(id)
                    .bind(caller)
                    .execute(&self.pool)
                    .await?;
            }
        }
        Ok(())
    }

    /// The call, for `caller`: every entry, at most 4 at once, within the
    /// budget (an entry not done by then is `unavailable` and runs on; see
    /// [`by_deadline`]), then `wanted` and `callAgainBy`.
    ///
    /// # Errors
    ///
    /// Database errors reading `wanted`.
    pub(crate) async fn put_delegations(self: &Arc<Self>, caller: &str, entries: Vec<Entry>) -> Result<Answer, sqlx::Error> {
        let deadline = tokio::time::Instant::now() + BUDGET;
        let results: Vec<(String, Status)> = futures::stream::iter(entries)
            .map(|entry| {
                let this = Arc::clone(self);
                let caller = caller.to_string();
                let space = entry.space.clone();
                async move { (space, by_deadline(deadline, this.one(caller, entry)).await.unwrap_or(Status::Unavailable)) }
            })
            .buffered(4)
            .collect()
            .await;
        let wanted = self.wanted(caller).await?;
        let call_again_by = self.call_again_by(caller).await?;
        Ok(Answer { results, wanted, call_again_by })
    }

    /// The spaces Prism wants `caller` to delegate next (§8.3).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn wanted(&self, caller: &str) -> Result<Vec<String>, sqlx::Error> {
        let now = Utc::now();
        let candidates: Vec<Candidate> = sqlx::query_as(
            "SELECT s.id, s.uri, s.sealed_cred, s.cred_expires, s.cred_issued, a.asked, a.until_at \
             FROM private_spaces s LEFT JOIN private_space_asks a ON a.space_id = s.id \
             WHERE NOT s.deleted AND NOT s.pending AND s.kind NOT IN ('labeler', 'community', 'private') \
               AND (s.authority = $1 OR EXISTS (SELECT 1 FROM private_space_members m WHERE m.space_id = s.id AND m.did = $1 AND m.can_read)) \
             ORDER BY s.cred_expires NULLS FIRST, s.id",
        )
        .bind(caller)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        let mut dids: Vec<String> = Vec::new();
        let mut picked = Vec::new();
        for c in candidates {
            let live = self.credential(c.id, c.sealed_cred.as_deref()).is_some_and(|cr| !cr.needs_renewal(unix_now(), 0));
            if !due(live, c.cred_expires, c.cred_issued, now) {
                continue;
            }
            if c.asked.as_deref().is_some_and(|a| a != caller) && c.until_at.is_some_and(|t| t > now) {
                continue;
            }
            let Some(held) = self.held(c.id) else { continue };
            dids.push(held.space.authority().to_string());
            picked.push((c, held));
        }
        let ctx = self.ctx(Some(caller), &dids, true).await?;
        for (c, held) in picked {
            if out.len() >= MAX_WANTED {
                break;
            }
            if !umbrae::access::can_view_space(Some(caller), &self.seen_state(caller, &held), &ctx) {
                continue;
            }
            sqlx::query(
                "INSERT INTO private_space_asks (space_id, asked, until_at) VALUES ($1, $2, $3) \
                 ON CONFLICT (space_id) DO UPDATE SET asked = EXCLUDED.asked, until_at = EXCLUDED.until_at",
            )
            .bind(c.id)
            .bind(caller)
            .bind(now + ASK)
            .execute(&self.pool)
            .await?;
            out.push(c.uri);
        }
        let pending: Vec<String> = sqlx::query_scalar("SELECT uri FROM private_spaces WHERE pending AND pending_by = $1 ORDER BY id").bind(caller).fetch_all(&self.pool).await?;
        for uri in pending {
            if out.len() >= MAX_WANTED {
                break;
            }
            if !out.contains(&uri) {
                out.push(uri);
            }
        }
        Ok(out)
    }

    /// When the caller should call again: by the earliest renewal among
    /// their spaces, at most 50 minutes on, at least a minute on.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn call_again_by(&self, caller: &str) -> Result<DateTime<Utc>, sqlx::Error> {
        let now = Utc::now();
        let rows: Vec<(DateTime<Utc>, Option<DateTime<Utc>>)> = sqlx::query_as(
            "SELECT s.cred_expires, s.cred_issued FROM private_spaces s \
             WHERE NOT s.deleted AND s.kind NOT IN ('labeler', 'community', 'private') AND s.cred_expires IS NOT NULL \
               AND (s.authority = $1 OR EXISTS (SELECT 1 FROM private_space_members m WHERE m.space_id = s.id AND m.did = $1 AND m.can_read))",
        )
        .bind(caller)
        .fetch_all(&self.pool)
        .await?;
        let mut by = now + CADENCE;
        for (exp, issued) in rows {
            let life = (exp - issued.unwrap_or(exp)).num_seconds().max(0);
            let at = exp - TimeDelta::seconds(margin(life));
            if at < by {
                by = at;
            }
        }
        Ok(by.max(now + TimeDelta::minutes(1)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §8.4: a fresh credential is never due; one within its margin and
    /// half its life old is; none, or an expired one, always is.
    #[test]
    fn due_and_margins() {
        let t0 = DateTime::from_timestamp(1_800_000_000, 0).expect("t");
        let exp = t0 + TimeDelta::minutes(10);
        assert_eq!(margin(600), 120);
        assert_eq!(margin(60), 60);
        assert_eq!(margin(3600), 600);
        assert!(!due(true, Some(exp), Some(t0), t0), "fresh");
        assert!(!due(true, Some(exp), Some(t0), t0 + TimeDelta::minutes(7)), "outside the margin");
        assert!(due(true, Some(exp), Some(t0), t0 + TimeDelta::minutes(8)), "within the margin, past half its life");
        let short = t0 + TimeDelta::seconds(90);
        assert!(!due(true, Some(short), Some(t0), t0 + TimeDelta::seconds(31)), "a short credential is not due before half its life");
        assert!(due(true, Some(short), Some(t0), t0 + TimeDelta::seconds(45)));
        assert!(due(false, Some(exp), Some(t0), t0), "no live credential");
        assert!(due(true, Some(exp), Some(t0), exp), "expired");
    }
}
