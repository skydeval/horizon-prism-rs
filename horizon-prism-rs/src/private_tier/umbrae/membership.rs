//! Community membership (umbrae-communities v2 §9): the
//! `tools.umbrae.community.*` methods' logic, over the member table, each
//! naming its community by `key`.
//!
//! - **Joining**: `open` makes a member at once, `request` waits for a
//!   moderator, `invite` needs an invitation. A removed account can't
//!   rejoin until a moderator invites it again. A new member's role is
//!   the invitation's, else the community's default.
//! - **Leaving** deletes the row; it takes the member's posts out at once,
//!   as a removal does.
//! - **Moderators** are named on the admin page; one can't remove another.
//!   Every change reloads the answers and the held states at once.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae::community::Role;

use super::Umbrae;
use super::communities::{Community, role_of, role_word};

/// How long `registerSpace` waits on a writer's status read.
pub(crate) const REFRESH_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// What a membership call can refuse with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    CommunityNotFound,
    NotAllowed,
    JoinClosed,
    Removed,
    NoRequest,
    /// `cancelInvitation` on an account whose row is not `invited`.
    InvitationNotPending,
    InvalidRequest,
    SpaceNotFound,
    ProfileNotFound,
    BlocksNotFound,
    /// Not done yet at the call's budget: the register methods' work runs
    /// on. Each keeps its method's error name, with its own message.
    SpaceNotYet,
    ProfileNotYet,
    BlocksNotYet,
}

impl Refusal {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::CommunityNotFound => "CommunityNotFound",
            Self::NotAllowed => "NotAllowed",
            Self::JoinClosed => "JoinClosed",
            Self::Removed => "Removed",
            Self::NoRequest => "NoRequest",
            Self::InvitationNotPending => "InvitationNotPending",
            Self::InvalidRequest => "InvalidRequest",
            Self::SpaceNotFound | Self::SpaceNotYet => "SpaceNotFound",
            Self::ProfileNotFound | Self::ProfileNotYet => "ProfileNotFound",
            Self::BlocksNotFound | Self::BlocksNotYet => "BlocksNotFound",
        }
    }
}

/// A call's outcome: its answer, a refusal, or a database error.
pub(crate) type Outcome<T> = Result<Result<T, Refusal>, sqlx::Error>;

/// A member row.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct Row {
    pub did: String,
    pub role: String,
    pub moderator: bool,
    pub state: String,
    pub since: DateTime<Utc>,
}

/// The default and largest `listMembers` page.
pub(crate) const DEFAULT_MEMBERS: u32 = 50;
pub(crate) const MAX_MEMBERS: u32 = 100;
/// A `listMyCommunities` page.
pub(crate) const MINE_PAGE: usize = 50;

/// `{app, key}`.
pub(crate) fn ref_json(c: &Community) -> Value {
    json!({"app": c.r#ref.app(), "key": c.r#ref.key()})
}

impl Umbrae {
    /// The community kept here at `key`.
    pub(crate) fn kept_community(&self, key: &str) -> Option<Arc<Community>> {
        self.kept().by_key.get(key).cloned()
    }

    async fn member_row(&self, community: i64, did: &str) -> Result<Option<Row>, sqlx::Error> {
        sqlx::query_as("SELECT did, role, moderator, state, since FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2")
            .bind(community)
            .bind(did)
            .fetch_optional(&self.pool)
            .await
    }

    /// Set `did`'s row in `c` to `state` with `role` (the moderator flag
    /// kept), then reload.
    async fn set_state(&self, c: &Community, did: &str, state: &str, role: Role, by: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_umbrae_community_members (community_id, did, role, state, by_did) VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (community_id, did) DO UPDATE SET role = EXCLUDED.role, state = EXCLUDED.state, since = now(), by_did = EXCLUDED.by_did, \
               moderator = private_umbrae_community_members.moderator AND EXCLUDED.state = 'member'",
        )
        .bind(c.id)
        .bind(did)
        .bind(role_word(role))
        .bind(state)
        .bind(by)
        .execute(&self.pool)
        .await?;
        self.community_changed(c.id).await
    }

    /// An invitation of `did` to community `id` by `by` with `role`, naming
    /// `by` to the invitee only with `name_inviter`: a new row in the
    /// invitation log, or the pending one's role, inviter and naming
    /// changed.
    async fn log_invite(&self, id: i64, did: &str, by: &str, role: Role, name_inviter: bool) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_umbrae_community_invites (community_id, did, by_did, role, name_inviter) VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (community_id, did) WHERE state = 'pending' DO UPDATE SET by_did = EXCLUDED.by_did, role = EXCLUDED.role, \
               name_inviter = EXCLUDED.name_inviter, updated_at = clock_timestamp()",
        )
        .bind(id)
        .bind(did)
        .bind(by)
        .bind(role_word(role))
        .bind(name_inviter)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The pending invitations of `dids` to community `id` answered as
    /// `state`: `joined`, `declined` or `withdrawn`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn settle_invites(&self, id: i64, dids: &[String], state: &str) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_umbrae_community_invites SET state = $3, updated_at = clock_timestamp() WHERE community_id = $1 AND did = ANY($2) AND state = 'pending'")
            .bind(id)
            .bind(dids)
            .bind(state)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// `getCommunity` for `caller`. A listed community answers anyone. An
    /// unlisted one answers a member, an account invited or asking to join
    /// (so a client can offer the invitation or show the request pending),
    /// its labeler account, and, unless it is invite-only, an account with
    /// no standing in it (naming the key already lets it join). Anyone else
    /// (a removed account; a stranger to an unlisted invite-only community)
    /// gets `CommunityNotFound`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn get_community(&self, caller: &str, key: &str) -> Outcome<Value> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        let row = self.member_row(c.id, caller).await?;
        let member = row.as_ref().is_some_and(|r| r.state == "member");
        let pending = row.as_ref().is_some_and(|r| matches!(r.state.as_str(), "invited" | "requested"));
        let stranger = row.is_none() && c.join_mode != "invite";
        // The community's labeler account reads it to learn it is named
        // (cairn writes in-space labels only while it is).
        let labeler = self.labeler_account(&c);
        if !c.listed && !member && !pending && !stranger && labeler.as_deref() != Some(caller) {
            return Ok(Err(Refusal::CommunityNotFound));
        }
        let mut viewer = json!({"state": row.as_ref().map_or("none", |r| r.state.as_str()), "moderator": member && c.moderates(caller)});
        if member && let Some(r) = &row {
            viewer["role"] = json!(r.role);
        }
        let mut out = json!({
            "community": ref_json(&c),
            "name": c.name,
            "joinMode": c.join_mode,
            "listed": c.listed,
            "appClientId": super::client::client_id(&self.hostname),
            "viewer": viewer,
        });
        if let Some(d) = &c.description {
            out["description"] = json!(d);
        }
        // Umbrae v0.9.0: the labeler is the account that writes its labels
        // (cairn's `writer`); none while cairn names none.
        if let Some(l) = labeler {
            out["labeler"] = json!(l);
        }
        Ok(Ok(out))
    }

    /// `listMyCommunities` for `caller`: by key, a page at a time, the
    /// cursor the last key.
    #[must_use]
    pub(crate) fn my_communities(&self, caller: &str, cursor: Option<&str>) -> Value {
        let kept = self.kept();
        let mut mine: Vec<&Arc<Community>> = kept.by_key.values().filter(|c| c.members.contains_key(caller)).filter(|c| cursor.is_none_or(|k| c.r#ref.key() > k)).collect();
        mine.sort_by(|a, b| a.r#ref.key().cmp(b.r#ref.key()));
        let more = mine.len() > MINE_PAGE;
        mine.truncate(MINE_PAGE);
        let items: Vec<Value> = mine
            .iter()
            .filter_map(|c| {
                let m = c.members.get(caller)?;
                Some(json!({"community": ref_json(c), "name": c.name, "role": role_word(m.role), "moderator": m.moderator}))
            })
            .collect();
        let mut out = json!({"communities": items});
        if more && let Some(last) = mine.last() {
            out["cursor"] = json!(last.r#ref.key());
        }
        out
    }

    /// `join` for `caller`: `member` or `requested`. An invitation makes a
    /// member. Otherwise an open community makes a member, and one by
    /// request, or a listed invite-only one, takes a request for a
    /// moderator to answer. An unlisted invite-only community is
    /// `CommunityNotFound` to an account it hasn't invited (`JoinClosed`
    /// to its labeler account, which may read it).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn join(&self, caller: &str, key: &str) -> Outcome<&'static str> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        let row = self.member_row(c.id, caller).await?;
        let invited_role = row.as_ref().and_then(|r| role_of(&r.role)).unwrap_or(c.default_role);
        let (next, role) = match (row.as_ref().map(|r| r.state.as_str()), c.join_mode.as_str()) {
            (Some("member"), _) => return Ok(Ok("member")),
            (Some("removed"), _) => return Ok(Err(Refusal::Removed)),
            (Some("invited"), _) => ("member", invited_role),
            (Some("requested"), _) => return Ok(Ok("requested")),
            (_, "open") => ("member", c.default_role),
            (_, "request") => ("requested", c.default_role),
            (_, "invite") if c.listed => ("requested", c.default_role),
            // The labeler account reads it anyway.
            (_, "invite") if self.labeler_account(&c).as_deref() == Some(caller) => return Ok(Err(Refusal::JoinClosed)),
            (_, "invite") => return Ok(Err(Refusal::CommunityNotFound)),
            _ => return Ok(Err(Refusal::JoinClosed)),
        };
        if row.as_ref().is_some_and(|r| r.state == "invited") {
            self.settle_invites(c.id, &[caller.to_string()], "joined").await?;
        }
        self.set_state(&c, caller, next, role, caller).await?;
        Ok(Ok(next))
    }

    /// `leave` for `caller`: the row deleted (a request withdrawn, an
    /// invitation declined). A removal stands.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn leave(&self, caller: &str, key: &str) -> Outcome<()> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        let Some(row) = self.member_row(c.id, caller).await? else { return Ok(Ok(())) };
        if row.state == "removed" {
            return Ok(Ok(()));
        }
        if row.state == "invited" {
            self.settle_invites(c.id, &[caller.to_string()], "declined").await?;
        }
        sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(c.id).bind(caller).execute(&self.pool).await?;
        self.community_changed(c.id).await?;
        self.member_left(caller).await?;
        Ok(Ok(()))
    }

    /// `registerSpace`: a writer's own space exists, so Prism gets its own
    /// credential and syncs it at once (v2 §5). `SpaceNotFound` when the
    /// host refuses: no space, or one failing the policy check. The
    /// writer's status and `actors` row are refreshed first
    /// ([`Self::refresh_writer`]), so a writer Prism hasn't indexed yet
    /// shows to members without waiting on the relay.
    ///
    /// Bounded as `putDelegations` is, by its budget: work not done by then
    /// answers `SpaceNotYet` and runs on, so the credential can land after
    /// the answer ([`super::delegations::by_deadline`]).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn register_space(self: &Arc<Self>, caller: &str, key: &str) -> Outcome<()> {
        let deadline = tokio::time::Instant::now() + super::delegations::BUDGET;
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.is_writer(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        let (this, caller) = (Arc::clone(self), caller.to_string());
        let work = async move {
            this.refresh_writer(&caller).await;
            if let Ok(space) = umbrae::space::community_space(&caller, &c.r#ref) {
                this.tried.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&space.to_string());
            }
            this.sync_writer(&c, &caller).await
        };
        match super::delegations::by_deadline(deadline, work).await {
            Some(Ok(true)) => Ok(Ok(())),
            Some(Ok(false)) => Ok(Err(Refusal::SpaceNotFound)),
            Some(Err(e)) => Err(e),
            None => Ok(Err(Refusal::SpaceNotYet)),
        }
    }

    /// A registering writer, on the paths Prism already has: its status
    /// read now ([`Self::check_status`]: the `actors` answer when it is
    /// indexed, else its PDS), bounded by [`REFRESH_BOUND`]; then, for an
    /// account Prism admits or indexes, an identity refresh queued
    /// (identity and account), which creates or refreshes its `actors` row
    /// (endpoint, verified handle, status) as a relay event would; an
    /// Umbrae user (open access) is such an account too.
    /// Fail-soft: a failure is a warning and `registerSpace` answers as
    /// before. A writer Prism doesn't admit gets no `actors` row: its
    /// blocks are known only from Farsight on each read
    /// ([`super::Umbrae::ctx`]), and without an answer its posts stay
    /// hidden (fail closed).
    pub(super) async fn refresh_writer(&self, did: &str) {
        match tokio::time::timeout(REFRESH_BOUND, self.check_status(did)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(event = "umbrae_writer_refresh_failed", %error, "a registering writer's status could not be read");
            }
            Err(_) => {
                tracing::warn!(event = "umbrae_writer_refresh_failed", error = "timeout", "a registering writer's status could not be read");
            }
        }
        let reasons = crate::identity::refresher::RefreshReason::IDENTITY | crate::identity::refresher::RefreshReason::ACCOUNT;
        let queued = sqlx::query(
            "INSERT INTO identity_refresh (did, reasons, not_before) \
             SELECT $1, $2, now() \
             WHERE EXISTS (SELECT 1 FROM members WHERE did = $1) \
                OR EXISTS (SELECT 1 FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)) \
                OR EXISTS (SELECT 1 FROM umbrae_open_users WHERE did = $1) \
             ON CONFLICT (did) DO UPDATE SET reasons = identity_refresh.reasons | EXCLUDED.reasons",
        )
        .bind(did)
        .bind(reasons)
        .execute(&self.pool)
        .await;
        if let Err(error) = queued {
            tracing::warn!(event = "umbrae_writer_refresh_failed", %error, "a registering writer's identity refresh could not be queued");
        }
    }

    /// `registerProfile`: a member hands over a fresh delegation for its
    /// own profile space, which Prism exchanges and syncs at once (v2 §8).
    /// Any other result is `ProfileNotFound`; as with `putDelegations`, a
    /// failed re-delegation never touches a profile space Prism holds.
    /// Bounded by `putDelegations`' budget: an entry not done by then
    /// answers `ProfileNotYet` and runs on, so its credential can land
    /// after the answer ([`super::delegations::by_deadline`]).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn register_profile(self: &Arc<Self>, caller: &str, key: &str, token: &str) -> Outcome<()> {
        let deadline = tokio::time::Instant::now() + super::delegations::BUDGET;
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if c.role(caller).is_none() {
            return Ok(Err(Refusal::NotAllowed));
        }
        let Ok(space) = umbrae::space::profile_space(caller) else { return Ok(Err(Refusal::ProfileNotFound)) };
        let entry = super::delegations::Entry { space: space.to_string(), token: token.to_string() };
        match super::delegations::by_deadline(deadline, Arc::clone(self).one(caller.to_string(), entry)).await {
            Some(super::delegations::Status::Ok) => Ok(Ok(())),
            Some(_) => Ok(Err(Refusal::ProfileNotFound)),
            None => Ok(Err(Refusal::ProfileNotYet)),
        }
    }

    /// `registerBlocks` (Umbrae v0.10.6): a member hands over a fresh
    /// delegation for its own block space, which Prism exchanges and syncs
    /// at once; its blocks apply from this answer on. When it can't be had
    /// (no space, a refused token, a host out of reach), `BlocksNotFound`.
    /// As with `putDelegations`, a failed re-delegation never touches a
    /// block space Prism holds: its blocks still apply. Only the host's
    /// `SpaceDeleted` removes it, so a deleted one unblocks. Bounded by
    /// `putDelegations`' budget: an entry not done by then answers
    /// `BlocksNotYet` and runs on, so its credential can land after the
    /// answer ([`super::delegations::by_deadline`]).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn register_blocks(self: &Arc<Self>, caller: &str, key: &str, token: &str) -> Outcome<()> {
        let deadline = tokio::time::Instant::now() + super::delegations::BUDGET;
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if c.role(caller).is_none() {
            return Ok(Err(Refusal::NotAllowed));
        }
        let Ok(space) = umbrae::space::blocks_space(caller) else { return Ok(Err(Refusal::BlocksNotFound)) };
        let entry = super::delegations::Entry { space: space.to_string(), token: token.to_string() };
        match super::delegations::by_deadline(deadline, Arc::clone(self).one(caller.to_string(), entry)).await {
            Some(super::delegations::Status::Ok) => Ok(Ok(())),
            Some(_) => Ok(Err(Refusal::BlocksNotFound)),
            None => Ok(Err(Refusal::BlocksNotYet)),
        }
    }

    /// Drop the block space held for `owner`, and with it its blocks.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn drop_blocks(&self, owner: &str) -> Result<(), sqlx::Error> {
        let Ok(space) = umbrae::space::blocks_space(owner) else { return Ok(()) };
        let gone: Vec<i64> = sqlx::query_scalar("DELETE FROM private_spaces WHERE uri = $1 RETURNING id").bind(space.to_string()).fetch_all(&self.pool).await?;
        for id in gone {
            self.drop_held(id);
        }
        Ok(())
    }

    /// `listMembers`, moderators only: newest first by `since`, paged by
    /// the last `(since, did)`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_members(&self, caller: &str, key: &str, state: Option<&str>, limit: u32, cursor: Option<&str>) -> Outcome<Value> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.moderates(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        if state.is_some_and(|s| !matches!(s, "member" | "requested" | "invited" | "removed")) {
            return Ok(Err(Refusal::InvalidRequest));
        }
        let after = match cursor {
            None => None,
            Some(c) => match c.split_once('/').and_then(|(t, d)| Some((DateTime::from_timestamp_micros(t.parse().ok()?)?, d.to_string()))) {
                Some(k) => Some(k),
                None => return Ok(Err(Refusal::InvalidRequest)),
            },
        };
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT did, role, moderator, state, since FROM private_umbrae_community_members \
             WHERE community_id = $1 AND ($2::text IS NULL OR state = $2) \
               AND ($3::timestamptz IS NULL OR (since, did) < ($3, $4)) \
             ORDER BY since DESC, did DESC LIMIT $5",
        )
        .bind(c.id)
        .bind(state)
        .bind(after.as_ref().map(|a| a.0))
        .bind(after.as_ref().map(|a| a.1.clone()).unwrap_or_default())
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let handles = self.handles(&rows.iter().map(|r| r.did.clone()).collect::<Vec<_>>()).await?;
        let members: Vec<Value> = rows
            .iter()
            .map(|r| {
                let mut m = json!({"did": r.did, "moderator": r.moderator, "state": r.state, "since": crate::hydration::ts(r.since)});
                if matches!(r.state.as_str(), "member" | "invited") {
                    m["role"] = json!(r.role);
                }
                if let Some(h) = handles.get(&r.did) {
                    m["handle"] = json!(h);
                }
                m
            })
            .collect();
        let mut out = json!({"members": members});
        if rows.len() == usize::try_from(limit).unwrap_or(usize::MAX)
            && let Some(last) = rows.last()
        {
            out["cursor"] = json!(format!("{}/{}", last.since.timestamp_micros(), last.did));
        }
        Ok(Ok(out))
    }

    /// `decide`, moderators only: a request accepted (`member`, with the
    /// role it asked with) or refused (`none`, the row deleted).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn decide(&self, caller: &str, key: &str, did: &str, accept: bool) -> Outcome<&'static str> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.moderates(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        let Some(row) = self.member_row(c.id, did).await?.filter(|r| r.state == "requested") else { return Ok(Err(Refusal::NoRequest)) };
        if accept {
            self.set_state(&c, did, "member", role_of(&row.role).unwrap_or(c.default_role), caller).await?;
            return Ok(Ok("member"));
        }
        sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(c.id).bind(did).execute(&self.pool).await?;
        self.community_changed(c.id).await?;
        Ok(Ok("none"))
    }

    /// `invite`, moderators only: `invited` with `role` (else the default),
    /// or `member` for an account that had requested (or already is one).
    /// Re-invites a removed one. The invitee's notification names the
    /// caller only with `name_inviter`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn invite(&self, caller: &str, key: &str, did: &str, role: Option<Role>, name_inviter: bool) -> Outcome<&'static str> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.moderates(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        let role = role.unwrap_or(c.default_role);
        let next = match self.member_row(c.id, did).await?.map(|r| r.state) {
            Some(s) if s == "member" => return Ok(Ok("member")),
            Some(s) if s == "requested" => "member",
            _ => "invited",
        };
        if next == "invited" {
            self.log_invite(c.id, did, caller, role, name_inviter).await?;
        }
        self.set_state(&c, did, next, role, caller).await?;
        Ok(Ok(next))
    }

    /// `cancelInvitation`, moderators only: an invitation sent to the wrong
    /// account undone, leaving it as if never invited
    /// ([`Self::cancel_invitation_in`]); `InvitationNotPending` unless its
    /// row is `invited`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn cancel_invitation(&self, caller: &str, key: &str, did: &str) -> Outcome<()> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.moderates(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        if !self.cancel_invitation_in(c.id, did).await? {
            return Ok(Err(Refusal::InvitationNotPending));
        }
        Ok(Ok(()))
    }

    /// `did`'s pending invitation to community `id` cancelled, for a
    /// moderator and the operator alike: in one transaction its `invited`
    /// row deleted (no removal kept) and its invitation item `withdrawn`;
    /// then the community reloaded. False, with nothing changed, when its
    /// row is not `invited`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn cancel_invitation_in(&self, id: i64, did: &str) -> Result<bool, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let gone = sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2 AND state = 'invited'")
            .bind(id)
            .bind(did)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        if gone == 0 {
            return Ok(false);
        }
        sqlx::query("UPDATE private_umbrae_community_invites SET state = 'withdrawn', updated_at = clock_timestamp() WHERE community_id = $1 AND did = $2 AND state = 'pending'")
            .bind(id)
            .bind(did)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.community_changed(id).await?;
        Ok(true)
    }

    /// `remove`, moderators only: the community and the account's posts
    /// stop showing at once. A moderator can't be removed this way.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn remove(&self, caller: &str, key: &str, did: &str) -> Outcome<()> {
        let Some(c) = self.kept_community(key) else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !c.moderates(caller) {
            return Ok(Err(Refusal::NotAllowed));
        }
        let row = self.member_row(c.id, did).await?;
        if row.as_ref().is_some_and(|r| r.moderator && r.state == "member") {
            return Ok(Err(Refusal::NotAllowed));
        }
        let role = row.as_ref().and_then(|r| role_of(&r.role)).unwrap_or(c.default_role);
        self.settle_invites(c.id, &[did.to_string()], "withdrawn").await?;
        self.set_state(&c, did, "removed", role, caller).await?;
        self.member_left(did).await?;
        Ok(Ok(()))
    }

    /// `app.nearhorizon.umbrae.getCommunities` (v2 §10): the communities
    /// here `viewer` belongs to, with its own space for each.
    #[must_use]
    pub(crate) fn communities_view(&self, viewer: &str) -> Value {
        let kept = self.kept();
        let mut mine: Vec<&Arc<Community>> = kept.by_key.values().filter(|c| c.members.contains_key(viewer)).collect();
        mine.sort_by(|a, b| a.r#ref.key().cmp(b.r#ref.key()));
        let out: Vec<Value> = mine
            .iter()
            .filter_map(|c| {
                let m = c.members.get(viewer)?;
                let space = umbrae::space::community_space(viewer, &c.r#ref).ok()?;
                let mut v = json!({
                    "community": ref_json(c),
                    "name": c.name,
                    "joinMode": c.join_mode,
                    "listed": c.listed,
                    "role": role_word(m.role),
                    "moderator": m.moderator,
                    "space": space.to_string(),
                });
                if let Some(d) = &c.description {
                    v["description"] = json!(d);
                }
                if let Some(l) = self.labeler_account(c) {
                    v["labeler"] = json!(l);
                }
                Some(v)
            })
            .collect();
        json!({"communities": out})
    }
}

/// For tests outside the private tier, which never name its tables: `did`
/// invited to community `id` by `by`, as `invite` leaves it.
#[cfg(any(test, feature = "testing"))]
pub(crate) async fn invite_for_test(pool: &sqlx::PgPool, id: i64, did: &str, by: &str) {
    sqlx::query("INSERT INTO private_umbrae_community_members (community_id, did, role, state, by_did) VALUES ($1, $2, 'reader', 'invited', $3)")
        .bind(id)
        .bind(did)
        .bind(by)
        .execute(pool)
        .await
        .expect("invited");
    sqlx::query("INSERT INTO private_umbrae_community_invites (community_id, did, by_did, role) VALUES ($1, $2, $3, 'reader')").bind(id).bind(did).bind(by).execute(pool).await.expect("invite");
}

/// For tests outside the private tier: `did`'s member row state in
/// community `id`, and its newest invitation's state.
#[cfg(any(test, feature = "testing"))]
pub(crate) async fn standing_for_test(pool: &sqlx::PgPool, id: i64, did: &str) -> (Option<String>, Option<String>) {
    let row = sqlx::query_scalar("SELECT state FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(id).bind(did).fetch_optional(pool).await.expect("row");
    let invite = sqlx::query_scalar("SELECT state FROM private_umbrae_community_invites WHERE community_id = $1 AND did = $2 ORDER BY id DESC LIMIT 1")
        .bind(id)
        .bind(did)
        .fetch_optional(pool)
        .await
        .expect("invite");
    (row, invite)
}
