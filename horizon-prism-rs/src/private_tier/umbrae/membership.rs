//! Community membership (umbrae-communities design §4, §5, §11): the
//! `tools.umbrae.community.*` methods' logic, over the member table.
//!
//! - **Joining**: `open` makes a member at once, `request` waits for a
//!   moderator, `invite` needs an invitation. A removed account can't
//!   rejoin until a moderator invites it again.
//! - **Leaving** deletes the row; a member's leaving queues `removeWriter`
//!   as a removal does.
//! - **Moderators** are set on the admin page; the community account counts
//!   as one. Every change reloads the answers and the held state at once.

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae_lexicons::{PROFILE, SELF_RKEY};

use super::Umbrae;

/// What a membership call can refuse with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    CommunityNotFound,
    NotAllowed,
    JoinClosed,
    Removed,
    NoRequest,
    InvalidRequest,
}

impl Refusal {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::CommunityNotFound => "CommunityNotFound",
            Self::NotAllowed => "NotAllowed",
            Self::JoinClosed => "JoinClosed",
            Self::Removed => "Removed",
            Self::NoRequest => "NoRequest",
            Self::InvalidRequest => "InvalidRequest",
        }
    }
}

/// A call's outcome: its answer, a refusal, or a database error.
pub(crate) type Outcome<T> = Result<Result<T, Refusal>, sqlx::Error>;

/// A community managed here, as its methods read it.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct Community {
    pub id: i64,
    pub did: String,
    pub space_uri: String,
    pub join_mode: String,
    pub state: String,
}

/// A member row.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct Row {
    pub did: String,
    pub role: String,
    pub state: String,
    pub since: DateTime<Utc>,
}

/// The default and largest `listMembers` page.
pub(crate) const DEFAULT_MEMBERS: u32 = 50;
pub(crate) const MAX_MEMBERS: u32 = 100;

impl Umbrae {
    /// The community managed here whose account is `did`, once linked.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn managed_community(&self, did: &str) -> Result<Option<Community>, sqlx::Error> {
        sqlx::query_as("SELECT id, did, space_uri, join_mode, state FROM private_umbrae_communities WHERE did = $1 AND state <> 'linking'").bind(did).fetch_optional(&self.pool).await
    }

    async fn member_row(&self, community: i64, did: &str) -> Result<Option<Row>, sqlx::Error> {
        sqlx::query_as("SELECT did, role, state, since FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(community).bind(did).fetch_optional(&self.pool).await
    }

    /// Whether `did` moderates `c`: the community account, or a moderator
    /// who is a member.
    async fn moderates(&self, c: &Community, did: &str) -> Result<bool, sqlx::Error> {
        if did == c.did {
            return Ok(true);
        }
        Ok(self.member_row(c.id, did).await?.is_some_and(|r| r.role == "moderator" && r.state == "member"))
    }

    /// Set `did`'s row in `c` to `state` (inserted as a plain member when
    /// new), then reload.
    async fn set_state(&self, c: &Community, did: &str, state: &str, by: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_umbrae_community_members (community_id, did, state, by_did) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (community_id, did) DO UPDATE SET state = EXCLUDED.state, since = now(), by_did = EXCLUDED.by_did",
        )
        .bind(c.id)
        .bind(did)
        .bind(state)
        .bind(by)
        .execute(&self.pool)
        .await?;
        if state == "member" {
            sqlx::query("DELETE FROM private_umbrae_community_removals WHERE community_id = $1 AND did = $2").bind(c.id).bind(did).execute(&self.pool).await?;
        }
        self.community_changed(c.id).await
    }

    /// Queue `removeWriter` for `did` in `c` (design §5).
    async fn queue_removal(&self, c: &Community, did: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO private_umbrae_community_removals (community_id, did) VALUES ($1, $2) \
             ON CONFLICT (community_id, did) DO UPDATE SET due_at = now(), tries = 0, last_error_word = NULL",
        )
        .bind(c.id)
        .bind(did)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The community's name and description: its account's profile copy in
    /// the community space, else its public profile, else its handle.
    async fn community_names(&self, c: &Community) -> Result<(String, String, Option<String>), sqlx::Error> {
        let handle = self.handles(std::slice::from_ref(&c.did)).await?.remove(&c.did).unwrap_or_else(|| "handle.invalid".to_string());
        let copy = umbrae_core::uri::SpaceRef::parse(&c.space_uri).ok().and_then(|s| s.record(&c.did, PROFILE, SELF_RKEY).ok()).map(|u| u.to_string());
        if let Some(uri) = copy {
            let value: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE uri = $1 AND repo = $2 AND checked = 'profile'").bind(&uri).bind(&c.did).fetch_optional(&self.pool).await?;
            if let Some(v) = value.and_then(|b| super::json::block_to_json(&b))
                && let Some(name) = v.get("displayName").and_then(Value::as_str).filter(|n| !n.is_empty())
            {
                return Ok((handle, name.to_string(), v.get("description").and_then(Value::as_str).map(str::to_string)));
            }
        }
        let public: Option<(Option<String>, Option<String>)> =
            sqlx::query_as("SELECT a.display_name, a.description FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1").bind(&c.did).fetch_optional(&self.pool).await?;
        match public {
            Some((Some(name), description)) if !name.is_empty() => Ok((handle, name, description)),
            _ => Ok((handle.clone(), handle, None)),
        }
    }

    /// `getCommunity` for `caller`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn get_community(&self, caller: &str, community: &str) -> Outcome<Value> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        let (handle, name, description) = self.community_names(&c).await?;
        let viewer = if caller == c.did {
            json!({"state": "member", "role": "moderator"})
        } else {
            match self.member_row(c.id, caller).await? {
                Some(r) if r.state == "member" => json!({"state": "member", "role": r.role}),
                Some(r) => json!({"state": r.state}),
                None => json!({"state": "none"}),
            }
        };
        let mut out = json!({"did": c.did, "space": c.space_uri, "handle": handle, "name": name, "managingApp": self.own_ref(), "joinMode": c.join_mode, "viewer": viewer});
        if let Some(d) = description {
            out["description"] = json!(d);
        }
        Ok(Ok(out))
    }

    /// `join` for `caller`: `member` or `requested`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn join(&self, caller: &str, community: &str) -> Outcome<&'static str> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if caller == c.did {
            return Ok(Ok("member"));
        }
        let row = self.member_row(c.id, caller).await?;
        let next = match (row.as_ref().map(|r| r.state.as_str()), c.join_mode.as_str()) {
            (Some("member"), _) => return Ok(Ok("member")),
            (Some("removed"), _) => return Ok(Err(Refusal::Removed)),
            (Some("invited"), _) | (_, "open") => "member",
            (Some("requested"), _) => return Ok(Ok("requested")),
            (_, "request") => "requested",
            _ => return Ok(Err(Refusal::JoinClosed)),
        };
        if c.state != "live" {
            // Unlinked: membership answers keep working, but nobody new joins.
            return Ok(Err(Refusal::JoinClosed));
        }
        self.set_state(&c, caller, next, caller).await?;
        Ok(Ok(next))
    }

    /// `leave` for `caller`: the row deleted (a request withdrawn, an
    /// invitation declined); a member's leaving queues `removeWriter`. The
    /// community account can't leave.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn leave(&self, caller: &str, community: &str) -> Outcome<()> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if caller == c.did {
            return Ok(Err(Refusal::NotAllowed));
        }
        let Some(row) = self.member_row(c.id, caller).await? else { return Ok(Ok(())) };
        if row.state == "removed" {
            // A removal stands until a moderator invites again.
            return Ok(Ok(()));
        }
        sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(c.id).bind(caller).execute(&self.pool).await?;
        if row.state == "member" {
            self.queue_removal(&c, caller).await?;
        }
        self.community_changed(c.id).await?;
        Ok(Ok(()))
    }

    /// `listMembers`, moderators only: newest first by `since`, paged by the
    /// last `(since, did)`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_members(&self, caller: &str, community: &str, state: Option<&str>, limit: u32, cursor: Option<&str>) -> Outcome<Value> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !self.moderates(&c, caller).await? {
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
            "SELECT did, role, state, since FROM private_umbrae_community_members \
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
                let mut m = json!({"did": r.did, "role": r.role, "state": r.state, "since": crate::hydration::ts(r.since)});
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

    /// `decide`, moderators only: a request accepted (`member`) or refused
    /// (`none`, the row deleted).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn decide(&self, caller: &str, community: &str, did: &str, accept: bool) -> Outcome<&'static str> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !self.moderates(&c, caller).await? {
            return Ok(Err(Refusal::NotAllowed));
        }
        if self.member_row(c.id, did).await?.is_none_or(|r| r.state != "requested") {
            return Ok(Err(Refusal::NoRequest));
        }
        if accept {
            self.set_state(&c, did, "member", caller).await?;
            return Ok(Ok("member"));
        }
        sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(c.id).bind(did).execute(&self.pool).await?;
        self.community_changed(c.id).await?;
        Ok(Ok("none"))
    }

    /// `invite`, moderators only: `invited`, or `member` for an account
    /// that had requested (or already is one). Re-invites a removed one.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn invite(&self, caller: &str, community: &str, did: &str) -> Outcome<&'static str> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !self.moderates(&c, caller).await? {
            return Ok(Err(Refusal::NotAllowed));
        }
        if did == c.did {
            return Ok(Ok("member"));
        }
        let next = match self.member_row(c.id, did).await?.map(|r| r.state) {
            Some(s) if s == "member" => return Ok(Ok("member")),
            Some(s) if s == "requested" => "member",
            _ => "invited",
        };
        self.set_state(&c, did, next, caller).await?;
        Ok(Ok(next))
    }

    /// `remove`, moderators only: the access answer goes false at once,
    /// serving drops the account's posts on the next read, and
    /// `removeWriter` is queued. The community account can't be removed,
    /// nor a moderator but by the community account.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn remove(&self, caller: &str, community: &str, did: &str) -> Outcome<()> {
        let Some(c) = self.managed_community(community).await? else { return Ok(Err(Refusal::CommunityNotFound)) };
        if !self.moderates(&c, caller).await? || did == c.did {
            return Ok(Err(Refusal::NotAllowed));
        }
        let row = self.member_row(c.id, did).await?;
        if row.as_ref().is_some_and(|r| r.role == "moderator") && caller != c.did {
            return Ok(Err(Refusal::NotAllowed));
        }
        let was_member = row.as_ref().is_some_and(|r| r.state == "member");
        self.set_state(&c, did, "removed", caller).await?;
        if was_member {
            self.queue_removal(&c, did).await?;
        }
        Ok(Ok(()))
    }
}

impl Umbrae {
    /// `app.nearhorizon.umbrae.getCommunities` (design §11): every community
    /// space Prism holds or manages that `viewer` may read, by its DID.
    /// `role` and `joinMode` only for one managed here.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn communities_view(&self, viewer: &str) -> Result<Value, sqlx::Error> {
        let own = self.own_ref();
        let now = Utc::now();
        let held: Vec<std::sync::Arc<super::Held>> = self.all_held().values().filter(|h| h.kind == super::Kind::Community).cloned().collect();
        let dids: Vec<String> = held.iter().map(|h| h.space.authority().to_string()).collect();
        let ctx = super::context::Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let mut out: Vec<Value> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        for h in &held {
            if !self.may_see(viewer, h, &ctx, now) {
                continue;
            }
            let state = self.seen_state(viewer, h);
            let write = umbrae::access::can_write(viewer, &state, &ctx);
            let app = match &h.state.policy {
                Some(umbrae_core::policy::Policy::Managed(m)) => m.managing_app.clone(),
                _ => continue,
            };
            let here = if app == own { self.managed_community(h.space.authority()).await? } else { None };
            out.push(self.community_entry(viewer, h.space.authority(), &h.space.to_string(), &app, true, write, here.as_ref()).await?);
            seen.insert(h.space.authority().to_string());
        }
        // Managed here, not held yet: by the member table.
        if self.switches().communities {
            let rows: Vec<Community> = sqlx::query_as(
                "SELECT c.id, c.did, c.space_uri, c.join_mode, c.state FROM private_umbrae_communities c \
                 WHERE c.state <> 'linking' AND (c.did = $1 OR EXISTS (SELECT 1 FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.did = $1 AND m.state = 'member'))",
            )
            .bind(viewer)
            .fetch_all(&self.pool)
            .await?;
            for c in rows.iter().filter(|c| !seen.contains(&c.did)) {
                out.push(self.community_entry(viewer, &c.did, &c.space_uri, &own, true, true, Some(c)).await?);
            }
        }
        out.sort_by(|a, b| a["did"].as_str().cmp(&b["did"].as_str()));
        Ok(json!({"communities": out}))
    }

    #[allow(clippy::too_many_arguments)]
    async fn community_entry(&self, viewer: &str, did: &str, space: &str, app: &str, read: bool, write: bool, here: Option<&Community>) -> Result<Value, sqlx::Error> {
        let (handle, name, description) = match here {
            Some(c) => self.community_names(c).await?,
            None => {
                let c = Community { id: 0, did: did.to_string(), space_uri: space.to_string(), join_mode: String::new(), state: String::new() };
                self.community_names(&c).await?
            }
        };
        let mut v = json!({"did": did, "space": space, "handle": handle, "name": name, "managingApp": app, "access": {"read": read, "write": write}, "managedHere": here.is_some()});
        if let Some(d) = description {
            v["description"] = json!(d);
        }
        if let Some(c) = here {
            v["joinMode"] = json!(c.join_mode);
            let role = if viewer == c.did { Some("moderator".to_string()) } else { self.member_row(c.id, viewer).await?.filter(|r| r.state == "member").map(|r| r.role) };
            if let Some(r) = role {
                v["role"] = json!(r);
            }
        }
        Ok(v)
    }
}
