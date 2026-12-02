//! Umbrae communities (umbrae-communities v2, Umbrae v0.8.0): a community
//! is a membership this Prism keeps, named `{app, key}` with `app` this
//! Prism's own ref. Each writer keeps the community's records in their own
//! space (`community_space(author, ref)`), and Prism is its only reader.
//!
//! - **Kept in memory** ([`Kept`], replaced whole on every change): each
//!   community's ref, space key and members, so `checkAccess` and serving
//!   never call out.
//! - **`checkAccess`** (v2 §4): nothing for any account but the
//!   community's labeler account, which writes with no client ID (rule 4a,
//!   Umbrae v0.9.0); with no account, read for Prism's own attested client
//!   only, while the authority is a writer.
//! - **Sync** (v2 §5): Prism's own credential for each writer's space, with
//!   its client attestation and no delegation, renewed by
//!   [`Umbrae::run_communities`]. A space whose policy fails
//!   `check_community_policy` is not renewed and shows to nobody.
//! - Logs carry the community's local id and an outcome word only.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, TimeDelta, Utc};
use umbrae::Members;
use umbrae::community::Role;
use umbrae_core::policy::MemberAccess;
use umbrae_core::tokens::{self, Expect, TokenKind};
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::{CommunityRef, community_skey};
use umbrae_sync::{Credential, Notify, SyncError, XrpcName};

use super::{Kind, Umbrae, unix_now};

/// The DID document's service id for the managing app.
pub const APP_SERVICE_ID: &str = "umbrae_app";
/// Its service type.
pub const APP_SERVICE_TYPE: &str = "UmbraeManagingApp";

/// The DID document with the managing app's service added when `on`:
/// `{"id": "#umbrae_app", "type": "UmbraeManagingApp", "serviceEndpoint":
/// "https://<hostname>"}`.
#[must_use]
pub fn with_app_service(mut doc: serde_json::Value, hostname: &str, on: bool) -> serde_json::Value {
    if on && let Some(services) = doc.get_mut("service").and_then(serde_json::Value::as_array_mut) {
        services.push(serde_json::json!({"id": format!("#{APP_SERVICE_ID}"), "type": APP_SERVICE_TYPE, "serviceEndpoint": format!("https://{hostname}")}));
    }
    doc
}

/// Whether `policy` names `own` as its managing app, exactly.
#[cfg(test)]
pub(crate) fn names_app(policy: Option<&umbrae_core::policy::Policy>, own: &str) -> bool {
    matches!(policy, Some(umbrae_core::policy::Policy::Managed(m)) if m.managing_app == own)
}

/// A role's word.
pub(crate) fn role_word(r: Role) -> &'static str {
    match r {
        Role::Reader => "reader",
        Role::Writer => "writer",
    }
}

/// A role from its word.
pub(crate) fn role_of(s: &str) -> Option<Role> {
    match s {
        "reader" => Some(Role::Reader),
        "writer" => Some(Role::Writer),
        _ => None,
    }
}

/// The access a member has in a writer's space: a writer reads and writes,
/// a reader reads.
pub(crate) fn access_of(r: Role) -> MemberAccess {
    MemberAccess { read: true, write: r == Role::Writer }
}

/// One member, as kept in memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Member {
    pub role: Role,
    pub moderator: bool,
}

/// One community kept here.
#[derive(Debug, Clone)]
pub(crate) struct Community {
    pub id: i64,
    pub r#ref: CommunityRef,
    pub skey: String,
    pub name: String,
    pub description: Option<String>,
    pub join_mode: String,
    pub default_role: Role,
    pub labeler: Option<String>,
    pub listed: bool,
    /// `member` rows only.
    pub members: HashMap<String, Member>,
}

impl Community {
    /// `did`'s role, when a member.
    pub(crate) fn role(&self, did: &str) -> Option<Role> {
        self.members.get(did).map(|m| m.role)
    }

    pub(crate) fn is_writer(&self, did: &str) -> bool {
        self.role(did) == Some(Role::Writer)
    }

    pub(crate) fn moderates(&self, did: &str) -> bool {
        self.members.get(did).is_some_and(|m| m.moderator)
    }

    /// The members as a space state's `members`.
    pub(crate) fn as_members(&self) -> Members {
        let mut m = Members::default();
        for (did, member) in &self.members {
            m.insert(did, access_of(member.role));
        }
        m
    }
}

/// Every community kept here, by key, by space key and by labeler.
#[derive(Debug, Clone, Default)]
pub(crate) struct Kept {
    pub by_key: HashMap<String, Arc<Community>>,
    pub by_skey: HashMap<String, Arc<Community>>,
    pub by_labeler: HashMap<String, Vec<Arc<Community>>>,
}

impl Kept {
    /// The community a writer's space belongs to: a `tools.umbrae.space`
    /// whose key is one of ours.
    pub(crate) fn of_space(&self, space: &SpaceRef) -> Option<&Arc<Community>> {
        umbrae::space::is_community_space(space).then(|| self.by_skey.get(space.skey())).flatten()
    }

    /// `did`'s role in `community`, when kept here.
    pub(crate) fn role(&self, community: &CommunityRef, did: &str) -> Option<Role> {
        self.by_key.get(community.key()).filter(|c| c.r#ref == *community).and_then(|c| c.role(did))
    }

    /// Whether `did` is a member of any community here.
    pub(crate) fn member_anywhere(&self, did: &str) -> bool {
        self.by_key.values().any(|c| c.members.contains_key(did))
    }
}

/// The answer to one `checkAccess`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Answer {
    pub read: bool,
    pub write: bool,
}

impl Answer {
    pub(crate) const NONE: Self = Self { read: false, write: false };
    pub(crate) const FULL: Self = Self { read: true, write: true };
    pub(crate) const READ: Self = Self { read: true, write: false };
    /// Rule 4a: a labeler writes labels, and reads through the app.
    pub(crate) const WRITE: Self = Self { read: false, write: true };
}

/// A held space's credential: sealed, expiry, issue time, id.
type CredRow = (Option<Vec<u8>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>, i64);

/// A missing writer's space is tried again after this long (v2 §5).
pub(crate) fn retry_after(mins: u32) -> Duration {
    Duration::from_secs(u64::from(mins.max(1)) * 60)
}

/// Prism's own attested credentials (community and private spaces) are
/// renewed once this share of their lifetime has passed: half, so about 5
/// minutes into a 10-minute credential.
pub(crate) const APP_RENEW_AT: (i64, i64) = (1, 2);
/// How often the renewal round runs, and the first retry after a failed
/// renewal; each further failure doubles the wait, up to [`APP_RETRY_MAX`].
pub(crate) const APP_ROUND: Duration = Duration::from_secs(15);
pub(crate) const APP_RETRY_MAX: Duration = Duration::from_secs(60);
/// A renewal still failing with less than this left is warned about.
pub(crate) const APP_WARN_LEFT: TimeDelta = TimeDelta::minutes(2);

/// Whether one of Prism's own credentials is due for renewal: missing, not
/// usable, expired, or past [`APP_RENEW_AT`] of its lifetime. One with no
/// issue time is due at once.
pub(crate) fn app_due(live: bool, expires: Option<DateTime<Utc>>, issued: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    let (true, Some(exp), Some(issued)) = (live, expires, issued) else { return true };
    if now >= exp {
        return true;
    }
    let life = (exp - issued).num_seconds().max(0);
    now - issued >= TimeDelta::seconds(life * APP_RENEW_AT.0 / APP_RENEW_AT.1)
}

/// The wait before retrying after the `failures`th failed renewal in a row.
pub(crate) fn app_retry_after(failures: u32) -> Duration {
    APP_ROUND.saturating_mul(1u32 << failures.saturating_sub(1).min(8)).min(APP_RETRY_MAX)
}

impl Umbrae {
    /// This Prism's managing-app ref: `did:web:<hostname>#umbrae_app`.
    pub(crate) fn own_ref(&self) -> String {
        format!("did:web:{}#{APP_SERVICE_ID}", self.hostname)
    }

    /// This Prism's client ID, when its client key is set: the only client
    /// a writer's space is read with.
    pub(crate) fn own_client_id(&self) -> Option<String> {
        self.client.as_ref().map(|_| super::client::client_id(&self.hostname))
    }

    /// The ref of the community kept here at `key`.
    pub(crate) fn community_ref(&self, key: &str) -> Option<CommunityRef> {
        CommunityRef::new(&self.own_ref(), key).ok()
    }

    /// The two live switches: communities, and everyone spaces. Both off
    /// until the live settings are handed over at start.
    pub(crate) fn switches(&self) -> Switches {
        self.live.get().map_or(Switches::default(), |l| {
            let v = l.load();
            Switches { communities: v.umbrae_communities_enabled, everyone: v.umbrae_communities_everyone }
        })
    }

    /// Whether spaces of `kind` are served now.
    pub(crate) fn kind_served(&self, kind: Kind) -> bool {
        match kind {
            Kind::Community => self.switches().communities,
            Kind::Everyone => self.switches().everyone,
            _ => true,
        }
    }

    /// The communities kept here, now.
    pub(crate) fn kept(&self) -> Arc<Kept> {
        self.communities.load_full()
    }
}

/// The live switches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Switches {
    pub communities: bool,
    pub everyone: bool,
}

/// One community row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct CommunityRow {
    id: i64,
    key: String,
    name: String,
    description: Option<String>,
    join_mode: String,
    default_role: String,
    labeler_did: Option<String>,
    listed: bool,
}

impl Umbrae {
    /// Reload every community kept here into memory.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_communities(&self) -> Result<usize, sqlx::Error> {
        let rows: Vec<CommunityRow> =
            sqlx::query_as("SELECT id, key, name, description, join_mode, default_role, labeler_did, listed FROM private_umbrae_communities ORDER BY id").fetch_all(&self.pool).await?;
        let members: Vec<(i64, String, String, bool)> =
            sqlx::query_as("SELECT community_id, did, role, moderator FROM private_umbrae_community_members WHERE state = 'member'").fetch_all(&self.pool).await?;
        let own = self.own_ref();
        let mut kept = Kept::default();
        for row in rows {
            let Ok(r) = CommunityRef::new(&own, &row.key) else {
                tracing::warn!(event = "umbrae_community_bad_key", community = row.id, "a community's key is not a valid key; it is not kept");
                continue;
            };
            let mut c = Community {
                id: row.id,
                skey: community_skey(&r),
                r#ref: r,
                name: row.name,
                description: row.description,
                join_mode: row.join_mode,
                default_role: role_of(&row.default_role).unwrap_or(Role::Reader),
                labeler: row.labeler_did,
                listed: row.listed,
                members: HashMap::new(),
            };
            for (_, did, role, moderator) in members.iter().filter(|(cid, ..)| *cid == c.id) {
                c.members.insert(did.clone(), Member { role: role_of(role).unwrap_or(Role::Reader), moderator: *moderator });
            }
            let c = Arc::new(c);
            if let Some(l) = &c.labeler {
                kept.by_labeler.entry(l.clone()).or_default().push(Arc::clone(&c));
            }
            kept.by_skey.insert(c.skey.clone(), Arc::clone(&c));
            kept.by_key.insert(c.r#ref.key().to_string(), c);
        }
        let n = kept.by_key.len();
        self.communities.store(Arc::new(kept));
        Ok(n)
    }

    /// The held community spaces of community `id`.
    pub(crate) fn held_of(&self, id: i64) -> Vec<Arc<super::Held>> {
        let kept = self.kept();
        self.all_held().values().filter(|h| h.kind == Kind::Community && kept.of_space(&h.space).is_some_and(|c| c.id == id)).cloned().collect()
    }

    /// After a change to community `id`'s rows: the answers reloaded and
    /// its held spaces re-derived, so both change at once (v2 §9: removal
    /// is immediate). A space whose authority is no longer a writer loses
    /// its credential and isn't renewed; a new writer's space is tried.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn community_changed(&self, id: i64) -> Result<(), sqlx::Error> {
        self.load_communities().await?;
        let held = self.held_of(id);
        let kept = self.kept();
        for h in &held {
            self.rederive(h.id).await?;
            if !kept.of_space(&h.space).is_some_and(|c| c.is_writer(h.space.authority())) {
                sqlx::query("UPDATE private_spaces SET sealed_cred = NULL, cred_expires = NULL, cred_issued = NULL WHERE id = $1").bind(h.id).execute(&self.pool).await?;
                self.set_cred_expires(h.id, None);
            }
        }
        // New writers' spaces are tried at the next renewal round, at once.
        self.tried.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
        self.community_kick.notify_one();
        Ok(())
    }

    /// `checkAccess` for `space`, `repo` and `client_id`, asked by `iss`
    /// (already the space's authority): from memory only (v2 §4).
    pub(crate) async fn check_access(&self, space: &SpaceRef, repo: Option<&str>, client_id: Option<&str>) -> (Answer, &'static str, Option<i64>) {
        let own_client = |c: Option<&str>| c.is_some() && c.map(str::to_string) == self.own_client_id();
        // Umbrae bans: nothing for a banned account, nor on a space whose
        // authority is banned, of any kind.
        if self.banned(space.authority()) || repo.is_some_and(|r| self.banned(r)) {
            return (Answer::NONE, "banned", None);
        }
        match Kind::of(space) {
            Some(Kind::Community) => {
                let kept = self.kept();
                let Some(c) = kept.of_space(space) else { return (Answer::NONE, "not_kept", None) };
                if !c.is_writer(space.authority()) {
                    return (Answer::NONE, "not_writer", Some(c.id));
                }
                // Rule 4a (Umbrae v0.9.0): the community's named labeler,
                // with no client ID, writes its labels; anyone else nothing.
                if let Some(r) = repo {
                    let labeler = self.labeler_account(c).is_some_and(|w| w == r);
                    return if labeler && client_id.is_none() { (Answer::WRITE, "labeler", Some(c.id)) } else { (Answer::NONE, "account", Some(c.id)) };
                }
                if own_client(client_id) { (Answer::READ, "own_client", Some(c.id)) } else { (Answer::NONE, "other_client", Some(c.id)) }
            }
            Some(Kind::Labeler) => {
                let kept = self.kept();
                let Some(c) = kept.by_labeler.get(space.authority()).and_then(|v| v.first()) else { return (Answer::NONE, "not_kept", None) };
                if space.skey() != umbrae_lexicons::SELF_RKEY || repo.is_some() {
                    return (Answer::NONE, "account", Some(c.id));
                }
                if own_client(client_id) { (Answer::READ, "own_client", Some(c.id)) } else { (Answer::NONE, "other_client", Some(c.id)) }
            }
            Some(Kind::Everyone) => {
                let Some(repo) = repo else { return (Answer::NONE, "no_repo", None) };
                let Some(h) = self.hydrator.get() else { return (Answer::NONE, "not_ready", None) };
                let sets = h.scope().read_guard().await;
                // Admitted: a member, or an Umbrae user while open access is on.
                if !self.everyone_admitted(space.authority(), sets.is_member(space.authority())) {
                    return (Answer::NONE, "owner_not_admitted", None);
                }
                // Umbrae v0.9.0: replies, likes and reposts of an everyone
                // post go into its space, so an admitted account reads and
                // writes; Prism's everyone-space labelers write only.
                // Umbrae v0.10.6: nothing for an account the owner blocks in
                // hidden mode, or that so blocks the owner; a lookup that
                // fails denies. A labeler keeps its write.
                if repo == space.authority() {
                    (Answer::FULL, "owner", None)
                } else if self.everyone_labelers().contains(repo) {
                    (Answer::WRITE, "labeler", None)
                } else if super::blocklists::hides(&self.pool, space.authority(), repo).await.unwrap_or(true) || super::blocklists::hides(&self.pool, repo, space.authority()).await.unwrap_or(true) {
                    (Answer::NONE, "hidden_block", None)
                } else if self.everyone_admitted(repo, sets.is_member(repo)) {
                    (Answer::FULL, "admitted", None)
                } else {
                    (Answer::NONE, "not_admitted", None)
                }
            }
            // A private account's space (umbrae-private-accounts v1 §4):
            // read for Prism's own client, write by the owner's rules.
            Some(Kind::Private) => {
                let (answer, outcome) = self.check_private_access(space, repo, client_id).await;
                (answer, outcome, None)
            }
            _ => (Answer::NONE, "not_kept", None),
        }
    }

    /// A held space's community and members, from memory (v2 §5): for a
    /// community space, `community` is set only when its policy passes
    /// `check_community_policy` for the ref, and `members` is the table.
    pub(crate) fn managed_state(&self, state: &mut umbrae::SpaceState, kind: Kind) {
        state.members = Members::default();
        state.community = None;
        if kind != Kind::Community {
            return;
        }
        let kept = self.kept();
        let Some(c) = kept.of_space(&state.space) else { return };
        state.members = c.as_members();
        let sound = state.policy.as_ref().is_some_and(|p| umbrae::space::check_community_policy(&state.space, &c.r#ref, p).is_ok());
        if sound {
            state.community = Some(c.r#ref.clone());
        }
    }

    /// Prism's own credential for a writer's space: `authorizeSpaceSync`
    /// with its client attestation, its notify registration and no
    /// delegation, the credential verified as
    /// `umbrae_sync::authorize_with_clock` does it: its `iat` and expiry
    /// against a time read after the host's answer arrives, so a slow answer
    /// isn't refused as issued in the future.
    ///
    /// # Errors
    ///
    /// The host's refusal, an unreachable host, or no client key.
    pub(crate) async fn authorize_app(&self, space: &SpaceRef, notify: &Notify) -> Result<Credential, SyncError> {
        use umbrae_sync::{Directory, Transport};
        let now = unix_now();
        let attestation = self.client.as_ref().map(|c| c.attest(&self.hostname, space.authority(), now)).ok_or(SyncError::MissingKey("client"))?;
        let authority = self.dir.resolve(space.authority(), false).await.map_err(SyncError::Resolve)?;
        let key = loop {
            if let Ok(k) = p256::ecdsa::SigningKey::from_slice(&rand::random::<[u8; 32]>()) {
                break k;
            }
        };
        let kid = umbrae_core::didkey::format_p256(&key.verifying_key().into());
        let body = serde_json::json!({
            "space": space.to_string(),
            "credentialKey": kid,
            "clientAttestation": attestation,
            "notify": {"endpoint": notify.endpoint, "token": notify.token},
        });
        let r = self
            .wire
            .send(umbrae_sync::Request { method: umbrae_sync::Method::Post, base: authority.pds.clone(), nsid: "com.atproto.space.authorizeSpaceSync", query: vec![], headers: vec![], body: Some(body) })
            .await
            .map_err(SyncError::Transport)?;
        // The clock after the answer, not before the request.
        let now = unix_now();
        let j: serde_json::Value = serde_json::from_slice(&r.body).unwrap_or_default();
        if r.status != 200 {
            return Err(SyncError::Xrpc { status: r.status, error: XrpcName::new(j["error"].as_str().unwrap_or_default()) });
        }
        let token = j["credential"].as_str().ok_or(SyncError::Malformed("no credential"))?.to_string();
        let sub = space.to_string();
        let expect = Expect { aud: None, sub: Some(&sub) };
        let first = authority.signing_key.clone();
        let mut claims = tokens::verify(TokenKind::Credential, &token, now, &expect, |_, _| first.clone());
        if matches!(claims, Err(tokens::TokenError::BadJwtSignature)) {
            let fresh = self.dir.resolve(space.authority(), true).await.map_err(SyncError::Resolve)?.signing_key;
            claims = tokens::verify(TokenKind::Credential, &token, now, &expect, |_, _| fresh.clone());
        }
        let claims = claims.map_err(SyncError::Token)?;
        if claims.iss != space.authority() || claims.cnf_kid.as_deref() != Some(kid.as_str()) {
            return Err(SyncError::CredentialMismatch);
        }
        let stored = serde_json::json!({"space": sub, "token": token, "key": URL_SAFE_NO_PAD.encode(key.to_bytes()), "expires_at": claims.exp, "space_rev": j["spaceRev"].as_str()});
        serde_json::from_value(stored).map_err(|_| SyncError::Malformed("credential"))
    }

    /// Get Prism's own credential for `author`'s space in community `c`
    /// and sync it at once. `Ok(false)` when the host refused it: the
    /// space doesn't exist yet, or fails the policy check.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn sync_writer(&self, c: &Community, author: &str) -> Result<bool, sqlx::Error> {
        if !self.hidden || !c.is_writer(author) {
            return Ok(false);
        }
        let Ok(space) = umbrae::space::community_space(author, &c.r#ref) else { return Ok(false) };
        let uri = space.to_string();
        // A held space whose policy names another app is never renewed.
        if let Some(h) = self.held_space(&uri)
            && h.state.policy.as_ref().is_some_and(|p| umbrae::space::check_community_policy(&space, &c.r#ref, p).is_err())
        {
            return Ok(false);
        }
        let mut conn = self.pool.acquire().await?;
        let (id, _, sealed) = super::engine::claim_row(&mut conn, &uri, author, Kind::Community).await?;
        drop(conn);
        // Sealed before the call: the host confirms the registration while
        // `authorizeSpaceSync` is in flight.
        let token = self.notify_token(id, sealed.as_deref()).await?;
        let notify = Notify { endpoint: self.notify_endpoint(), token: token.clone() };
        match self.authorize_app(&space, &notify).await {
            Ok(cred) => {
                let id = self.store_credential(id, &uri, author, Kind::Community, &cred, &token).await?;
                self.sync_now(id).await;
                tracing::debug!(event = "umbrae_community_space_synced", community = c.id, space_id = id, "a writer's community space was authorized");
                Ok(true)
            }
            Err(SyncError::Xrpc { ref error, .. }) if error.as_str() == "SpaceDeleted" => {
                self.delete_space(id).await?;
                Ok(false)
            }
            Err(e) => {
                self.settle_app_failure(id).await?;
                tracing::debug!(event = "umbrae_community_space_refused", community = c.id, outcome = if e.is_space_not_found() { "not_found" } else { "failed" }, "a writer's community space was not authorized");
                Ok(false)
            }
        }
    }

    /// A refused or failed app authorize: the row's claim released, and a
    /// pending row no one else holds deleted.
    pub(crate) async fn settle_app_failure(&self, id: i64) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_spaces SET in_flight = GREATEST(in_flight - 1, 0) WHERE id = $1").bind(id).execute(&self.pool).await?;
        sqlx::query("DELETE FROM private_spaces WHERE id = $1 AND pending AND in_flight = 0").bind(id).execute(&self.pool).await?;
        Ok(())
    }

    /// Whether a renewal of `uri` may be tried now: no failed one waiting out
    /// its backoff.
    pub(crate) fn renew_ready(&self, uri: &str) -> bool {
        let backoff = self.renew_backoff.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        backoff.get(uri).is_none_or(|(_, next)| Instant::now() >= *next)
    }

    /// A renewal of `uri` settled: a success clears its backoff; a failure
    /// waits [`app_retry_after`] before the next try, and one with less than
    /// [`APP_WARN_LEFT`] left on the held credential is warned about.
    pub(crate) fn renew_settled(&self, uri: &str, ok: bool, expires: Option<DateTime<Utc>>, kind: &'static str) {
        let mut backoff = self.renew_backoff.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if ok {
            backoff.remove(uri);
            return;
        }
        let failures = backoff.get(uri).map_or(0, |(n, _)| *n).saturating_add(1);
        backoff.insert(uri.to_string(), (failures, Instant::now() + app_retry_after(failures)));
        drop(backoff);
        if expires.is_some_and(|e| e - Utc::now() < APP_WARN_LEFT) {
            tracing::warn!(event = "umbrae_app_renew_failing", kind, outcome = if expires.is_some_and(|e| e <= Utc::now()) { "expired" } else { "expiring" }, failures, "renewing Prism's own space credential keeps failing; retrying with backoff");
        }
    }

    /// One renewal round (v2 §5): every writer's space whose credential is
    /// due, and every missing one not tried within the retry window.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn renew_communities(&self) -> Result<usize, sqlx::Error> {
        if !self.hidden || !self.switches().communities || self.client.is_none() {
            return Ok(0);
        }
        let kept = self.kept();
        let now = Utc::now();
        let retry = retry_after(self.cfg.communities.removal_retry_mins);
        let mut n = 0;
        for c in kept.by_key.values() {
            for (did, m) in &c.members {
                // A banned writer's space is frozen: not renewed.
                if m.role != Role::Writer || self.banned(did) {
                    continue;
                }
                let Ok(space) = umbrae::space::community_space(did, &c.r#ref) else { continue };
                let uri = space.to_string();
                let row: Option<CredRow> =
                    sqlx::query_as("SELECT sealed_cred, cred_expires, cred_issued, id FROM private_spaces WHERE uri = $1 AND NOT deleted AND NOT pending").bind(&uri).fetch_optional(&self.pool).await?;
                let due = match &row {
                    Some((sealed, expires, issued, id)) => {
                        let live = self.credential(*id, sealed.as_deref()).is_some_and(|cr| !cr.needs_renewal(unix_now(), 0));
                        app_due(live, *expires, *issued, now)
                    }
                    None => true,
                };
                if !due || (row.is_some() && !self.renew_ready(&uri)) {
                    continue;
                }
                {
                    let mut tried = self.tried.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if row.is_none() && tried.get(&uri).is_some_and(|t| t.elapsed() < retry) {
                        continue;
                    }
                    tried.insert(uri.clone(), Instant::now());
                }
                let ok = self.sync_writer(c, did).await?;
                if row.is_some() {
                    self.renew_settled(&uri, ok, row.as_ref().and_then(|r| r.1), "community");
                }
                if ok {
                    n += 1;
                }
            }
        }
        Ok(n)
    }

    /// Run the renewal rounds until aborted: every [`APP_ROUND`], and at
    /// once after a change.
    pub(crate) async fn run_communities(self: Arc<Self>) {
        let mut tick = tokio::time::interval(APP_ROUND);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                () = self.community_kick.notified() => {}
            }
            if let Err(error) = self.renew_communities().await {
                tracing::warn!(event = "umbrae_community_renew_failed", %error, "the community spaces could not be renewed; the next round tries again");
            }
            if let Err(error) = self.renew_private().await {
                tracing::warn!(event = "umbrae_private_renew_failed", %error, "the private spaces could not be renewed; the next round tries again");
            }
        }
    }
}

/// One community kept here, as the admin page shows it: counts only, never
/// a member list (v2 §3).
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct AdminRow {
    pub id: i64,
    pub key: String,
    pub name: String,
    pub description: Option<String>,
    pub join_mode: String,
    pub default_role: String,
    pub members: i64,
    pub writers: i64,
    pub requests: i64,
    pub listed: bool,
    pub labeler: Option<String>,
    /// The moderators' DIDs, one per line.
    pub moderators: Option<String>,
    /// The accounts invited and not yet answered, by DID, one per line.
    pub invited: Option<String>,
    pub since: DateTime<Utc>,
}

/// What the admin page saves for one community.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub name: String,
    pub description: Option<String>,
    pub join_mode: String,
    pub default_role: Role,
    pub labeler: Option<String>,
    pub listed: bool,
    pub moderators: Vec<String>,
}

impl Umbrae {
    /// Every community kept here, for the admin page.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admin_rows(&self) -> Result<Vec<AdminRow>, sqlx::Error> {
        sqlx::query_as(
            "SELECT c.id, c.key, c.name, c.description, c.join_mode, c.default_role, \
               (SELECT count(*) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'member') AS members, \
               (SELECT count(*) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'member' AND m.role = 'writer') AS writers, \
               (SELECT count(*) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'requested') AS requests, \
               c.listed, c.labeler_did AS labeler, \
               (SELECT string_agg(m.did, E'\\n' ORDER BY m.did) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.moderator AND m.state = 'member') AS moderators, \
               (SELECT string_agg(m.did, E'\\n' ORDER BY m.did) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'invited') AS invited, \
               c.created_at AS since \
             FROM private_umbrae_communities c ORDER BY c.id",
        )
        .fetch_all(&self.pool)
        .await
    }

    /// Make a community at `key`. `None` when the key is taken or not a key.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn create_community(&self, key: &str, s: &Settings, by: &str) -> Result<Option<i64>, sqlx::Error> {
        if self.community_ref(key).is_none() {
            return Ok(None);
        }
        let id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO private_umbrae_communities (key, name, description, join_mode, default_role, labeler_did, listed) VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (key) DO NOTHING RETURNING id",
        )
        .bind(key)
        .bind(&s.name)
        .bind(s.description.as_deref())
        .bind(&s.join_mode)
        .bind(role_word(s.default_role))
        .bind(s.labeler.as_deref())
        .bind(s.listed)
        .fetch_optional(&self.pool)
        .await?;
        let Some(id) = id else { return Ok(None) };
        self.save_moderators(id, &s.moderators, s.default_role, by).await?;
        self.community_changed(id).await?;
        Ok(Some(id))
    }

    /// Save community `id`'s settings, then reload. `false` for no such
    /// community.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn save_community(&self, id: i64, s: &Settings, by: &str) -> Result<bool, sqlx::Error> {
        let done = sqlx::query("UPDATE private_umbrae_communities SET name = $2, description = $3, join_mode = $4, default_role = $5, labeler_did = $6, listed = $7 WHERE id = $1")
            .bind(id)
            .bind(&s.name)
            .bind(s.description.as_deref())
            .bind(&s.join_mode)
            .bind(role_word(s.default_role))
            .bind(s.labeler.as_deref())
            .bind(s.listed)
            .execute(&self.pool)
            .await?
            .rows_affected();
        if done == 0 {
            return Ok(false);
        }
        self.save_moderators(id, &s.moderators, s.default_role, by).await?;
        self.community_changed(id).await?;
        Ok(true)
    }

    /// The moderator flag on exactly `moderators`; one not yet a member
    /// joins with `role`. Anyone dropped from the list stays a member.
    async fn save_moderators(&self, id: i64, moderators: &[String], role: Role, by: &str) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE private_umbrae_community_members SET moderator = false WHERE community_id = $1 AND moderator AND NOT (did = ANY($2))").bind(id).bind(moderators).execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO private_umbrae_community_members (community_id, did, role, moderator, state, by_did) SELECT $1, d, $3, true, 'member', $4 FROM unnest($2::text[]) AS u (d) \
             ON CONFLICT (community_id, did) DO UPDATE SET moderator = true, state = 'member', \
               role = CASE WHEN private_umbrae_community_members.state = 'member' THEN private_umbrae_community_members.role ELSE EXCLUDED.role END",
        )
        .bind(id)
        .bind(moderators)
        .bind(role_word(role))
        .bind(by)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        // A pending invitation the operator's change overtook.
        self.settle_invites(id, moderators, "withdrawn").await
    }

    /// The operator adds `did` to community `id` as `role`, or changes its
    /// role. `false` for no such community.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admin_set_member(&self, id: i64, did: &str, role: Role, by: &str) -> Result<bool, sqlx::Error> {
        let exists: Option<i64> = sqlx::query_scalar("SELECT id FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await?;
        if exists.is_none() {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO private_umbrae_community_members (community_id, did, role, state, by_did) VALUES ($1, $2, $3, 'member', $4) \
             ON CONFLICT (community_id, did) DO UPDATE SET role = EXCLUDED.role, state = 'member', since = now(), by_did = EXCLUDED.by_did",
        )
        .bind(id)
        .bind(did)
        .bind(role_word(role))
        .bind(by)
        .execute(&self.pool)
        .await?;
        self.settle_invites(id, &[did.to_string()], "withdrawn").await?;
        self.community_changed(id).await?;
        Ok(true)
    }

    /// The operator removes `did` from community `id`: a `removed` row, so
    /// it can't rejoin until invited. Immediate (v2 §9).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admin_remove_member(&self, id: i64, did: &str, by: &str) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE private_umbrae_community_members SET state = 'removed', moderator = false, since = now(), by_did = $3 WHERE community_id = $1 AND did = $2")
            .bind(id)
            .bind(did)
            .bind(by)
            .execute(&self.pool)
            .await?;
        self.settle_invites(id, &[did.to_string()], "withdrawn").await?;
        self.community_changed(id).await?;
        self.member_left(did).await
    }

    /// After `did` left a community or was removed: when it's a member of
    /// none here and not an account Prism admits (a member, or an Umbrae
    /// user while open access is on), its held profile space goes,
    /// and its block space (Umbrae v0.10.6).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn member_left(&self, did: &str) -> Result<(), sqlx::Error> {
        if self.kept().member_anywhere(did) {
            return Ok(());
        }
        let admitted = match self.hydrator.get() {
            Some(h) => self.everyone_admitted(did, h.scope().read_guard().await.is_member(did)),
            None => true,
        };
        if admitted {
            return Ok(());
        }
        self.drop_blocks(did).await?;
        let Ok(space) = umbrae::space::profile_space(did) else { return Ok(()) };
        if let Some(h) = self.held_space(&space.to_string()) {
            sqlx::query("DELETE FROM private_spaces WHERE id = $1").bind(h.id).execute(&self.pool).await?;
            self.drop_held(h.id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Prism's own credentials renew at half their life, not just before
    /// they lapse: a 10-minute one at 5 minutes; missing, unusable, expired
    /// or of no known issue time at once. Failed renewals back off from one
    /// round, doubling, to the cap.
    #[test]
    fn app_credentials_renew_at_half_life() {
        let issued = DateTime::from_timestamp(1_800_000_000, 0).expect("t");
        let exp = issued + TimeDelta::minutes(10);
        let at = |m: i64, s: i64| issued + TimeDelta::minutes(m) + TimeDelta::seconds(s);
        assert!(!app_due(true, Some(exp), Some(issued), at(0, 0)));
        assert!(!app_due(true, Some(exp), Some(issued), at(4, 59)));
        assert!(app_due(true, Some(exp), Some(issued), at(5, 0)));
        assert!(app_due(true, Some(exp), Some(issued), at(10, 0)));
        assert!(app_due(false, Some(exp), Some(issued), at(1, 0)));
        assert!(app_due(true, None, Some(issued), at(1, 0)));
        assert!(app_due(true, Some(exp), None, at(1, 0)));
        assert_eq!(app_retry_after(1), APP_ROUND);
        assert_eq!(app_retry_after(2), APP_ROUND * 2);
        assert_eq!(app_retry_after(3), APP_RETRY_MAX);
        assert_eq!(app_retry_after(40), APP_RETRY_MAX);
    }

    /// The DID document lists `#umbrae_app` only while on; a policy names
    /// this app only by its exact ref.
    #[test]
    fn the_app_service_and_the_ref() {
        let doc = serde_json::json!({"id": "did:web:prism.example", "service": [{"id": "#bsky_appview"}]});
        assert_eq!(with_app_service(doc.clone(), "prism.example", false), doc);
        let on = with_app_service(doc, "prism.example", true);
        assert_eq!(on["service"][1], serde_json::json!({"id": "#umbrae_app", "type": "UmbraeManagingApp", "serviceEndpoint": "https://prism.example"}));
        let own = "did:web:prism.example#umbrae_app";
        assert!(names_app(Some(&umbrae::space::managed_policy(own)), own));
        assert!(!names_app(Some(&umbrae::space::managed_policy("did:web:prism.example#other")), own));
        assert!(!names_app(Some(&umbrae::space::only_me_policy()), own));
        assert!(!names_app(None, own));
        assert_eq!(role_of("writer"), Some(Role::Writer));
        assert_eq!(role_of("moderator"), None);
        assert_eq!(access_of(Role::Reader), MemberAccess { read: true, write: false });
    }
}
