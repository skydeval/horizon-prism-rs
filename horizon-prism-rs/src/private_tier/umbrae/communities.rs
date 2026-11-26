//! Umbrae communities (umbrae-communities design): Prism as the managing
//! app of the communities it manages, and as the serving app of every
//! community and everyone space it holds.
//!
//! - **The managing-app ref** is `<service DID>#umbrae_app`. A space is
//!   Prism's own only when its policy's `managingApp` is that ref exactly
//!   and a community row names its authority.
//! - **Members** of a community managed here are Prism data: its member
//!   table, read into the held state on every change, so the access answer
//!   and serving never call out. A community managed elsewhere reads to its
//!   writers (from `listWriters`) and to whoever delegated it; an everyone
//!   space to its owner, and, at serving, to the viewer (see
//!   `Umbrae::seen_state`).
//! - Logs carry the community's local id and an outcome word only.

use sqlx::PgConnection;
use umbrae::Members;
use umbrae_core::policy::{MemberAccess, Policy};
use umbrae_core::uri::SpaceRef;

use super::{Kind, Umbrae};

/// The DID document's service id for the managing app.
pub const APP_SERVICE_ID: &str = "umbrae_app";
/// Its service type.
pub const APP_SERVICE_TYPE: &str = "UmbraeManagingApp";

/// The read and write of a member, a moderator or the community account.
pub(crate) const FULL: MemberAccess = MemberAccess { read: true, write: true };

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
pub(crate) fn names_app(policy: Option<&Policy>, own: &str) -> bool {
    matches!(policy, Some(Policy::Managed(m)) if m.managing_app == own)
}

impl Umbrae {
    /// This Prism's managing-app ref: `did:web:<hostname>#umbrae_app`.
    pub(crate) fn own_ref(&self) -> String {
        format!("did:web:{}#{APP_SERVICE_ID}", self.hostname)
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
}

/// The live switches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Switches {
    pub communities: bool,
    pub everyone: bool,
}

/// The local id of the community managed here whose account is `did`.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn community_id(conn: &mut PgConnection, did: &str) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT id FROM private_umbrae_communities WHERE did = $1").bind(did).fetch_optional(conn).await
}

/// The members of a managed space, as derived for its held state.
///
/// - A community managed here (its policy names `own` and a community row
///   names its authority): every `member` row, moderators among them.
/// - A community managed elsewhere: the writers its last sync listed
///   (read and write), and whoever delegated it (read).
/// - An everyone space: nobody here; its owner is its authority, and the
///   viewer is put in at serving.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn managed_members(conn: &mut PgConnection, space_id: i64, space: &SpaceRef, kind: Kind, policy: Option<&Policy>, own: &str) -> Result<Members, sqlx::Error> {
    let mut members = Members::default();
    if kind != Kind::Community {
        return Ok(members);
    }
    if names_app(policy, own)
        && let Some(id) = community_id(conn, space.authority()).await?
    {
        let rows: Vec<String> = sqlx::query_scalar("SELECT did FROM private_umbrae_community_members WHERE community_id = $1 AND state = 'member'").bind(id).fetch_all(&mut *conn).await?;
        for did in rows {
            members.insert(&did, FULL);
        }
        return Ok(members);
    }
    let cursor: Option<serde_json::Value> = sqlx::query_scalar("SELECT cursor FROM private_spaces WHERE id = $1").bind(space_id).fetch_optional(&mut *conn).await?.flatten();
    let writers: Vec<String> = cursor.and_then(|c| serde_json::from_value::<umbrae_sync::SpaceCursor>(c).ok()).map(|c| c.repos.keys().cloned().collect()).unwrap_or_default();
    let readers: Vec<String> = sqlx::query_scalar("SELECT did FROM private_umbrae_space_readers WHERE space_id = $1").bind(space_id).fetch_all(&mut *conn).await?;
    for did in readers {
        members.insert(&did, MemberAccess { read: true, write: false });
    }
    for did in writers {
        members.insert(&did, FULL);
    }
    Ok(members)
}

/// What one community managed here answers, held in memory and replaced
/// whole on every change (design §3): no call on the request path.
#[derive(Debug, Clone, Default)]
pub(crate) struct Access {
    pub id: i64,
    pub space: String,
    /// `member` rows, moderators among them.
    pub members: std::collections::HashSet<String>,
    pub moderators: std::collections::HashSet<String>,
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
}

impl Umbrae {
    /// Reload every community managed here into memory.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_communities(&self) -> Result<usize, sqlx::Error> {
        let rows: Vec<(i64, String, String)> = sqlx::query_as("SELECT id, did, space_uri FROM private_umbrae_communities WHERE state <> 'linking'").fetch_all(&self.pool).await?;
        let members: Vec<(i64, String, String)> =
            sqlx::query_as("SELECT community_id, did, role FROM private_umbrae_community_members WHERE state = 'member'").fetch_all(&self.pool).await?;
        let mut map: std::collections::HashMap<String, std::sync::Arc<Access>> = std::collections::HashMap::new();
        let n = rows.len();
        for (id, did, space) in rows {
            let mut a = Access { id, space, ..Access::default() };
            for (_, m, role) in members.iter().filter(|(c, ..)| *c == id) {
                a.members.insert(m.clone());
                if role == "moderator" {
                    a.moderators.insert(m.clone());
                }
            }
            map.insert(did, std::sync::Arc::new(a));
        }
        self.communities.store(std::sync::Arc::new(map));
        Ok(n)
    }

    /// After a change to community `id`'s rows: the access answers
    /// reloaded and its held space re-derived, so both change at once.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn community_changed(&self, id: i64) -> Result<(), sqlx::Error> {
        self.load_communities().await?;
        let space: Option<String> = sqlx::query_scalar("SELECT space_uri FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await?;
        if let Some(held) = space.as_deref().and_then(|s| self.held_space(s)) {
            self.rederive(held.id).await?;
        }
        Ok(())
    }

    /// `checkAccess` for `space` and `repo`, asked by `iss` (already the
    /// space's authority): from memory only.
    ///
    /// - A community managed here: a member, a moderator or the community
    ///   account reads and writes; a held space whose policy names another
    ///   app answers nothing.
    /// - An everyone space whose owner Prism admits: any admitted account
    ///   reads, the owner writes.
    /// - Anything else, no `repo`, or a removed member: nothing.
    pub(crate) async fn check_access(&self, space: &SpaceRef, repo: Option<&str>) -> (Answer, &'static str, Option<i64>) {
        let Some(repo) = repo else { return (Answer::NONE, "no_repo", None) };
        match Kind::of(space) {
            Some(Kind::Community) => {
                let map = self.communities.load();
                let Some(a) = map.get(space.authority()).filter(|a| a.space == space.to_string()) else { return (Answer::NONE, "not_managed", None) };
                if self.held_space(&a.space).is_some_and(|h| h.state.policy.is_some() && !names_app(h.state.policy.as_ref(), &self.own_ref())) {
                    return (Answer::NONE, "other_app", Some(a.id));
                }
                if repo == space.authority() || a.members.contains(repo) || a.moderators.contains(repo) {
                    (Answer::FULL, "member", Some(a.id))
                } else {
                    (Answer::NONE, "not_member", Some(a.id))
                }
            }
            Some(Kind::Everyone) => {
                let Some(h) = self.hydrator.get() else { return (Answer::NONE, "not_ready", None) };
                let sets = h.scope().read_guard().await;
                if !sets.is_member(space.authority()) {
                    return (Answer::NONE, "owner_not_admitted", None);
                }
                if repo == space.authority() {
                    (Answer::FULL, "owner", None)
                } else if sets.is_member(repo) {
                    (Answer { read: true, write: false }, "admitted", None)
                } else {
                    (Answer::NONE, "not_admitted", None)
                }
            }
            // Labeler spaces managed here are a later version (design §9).
            _ => (Answer::NONE, "not_managed", None),
        }
    }
}

/// One community managed here, as the admin page shows it: counts only,
/// never a member list (design §10).
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct AdminRow {
    pub id: i64,
    pub did: String,
    pub handle: Option<String>,
    pub join_mode: String,
    pub members: i64,
    pub requests: i64,
    pub removals: i64,
    pub listed: bool,
    pub signed_in: bool,
    pub state: String,
    pub problem: Option<String>,
    pub labeler: Option<String>,
    /// The moderators' DIDs, one per line.
    pub moderators: Option<String>,
    pub since: chrono::DateTime<chrono::Utc>,
}

impl AdminRow {
    /// Its handle, else its DID.
    pub(crate) fn who(&self) -> &str {
        self.handle.as_deref().unwrap_or(&self.did)
    }
}

impl Umbrae {
    /// Every community managed here, for the admin page.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn admin_rows(&self) -> Result<Vec<AdminRow>, sqlx::Error> {
        sqlx::query_as(
            "SELECT c.id, c.did, a.handle, c.join_mode, \
               (SELECT count(*) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'member') AS members, \
               (SELECT count(*) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.state = 'requested') AS requests, \
               (SELECT count(*) FROM private_umbrae_community_removals r WHERE r.community_id = c.id) AS removals, \
               c.listed, c.sealed_session IS NOT NULL AS signed_in, c.state, c.last_error AS problem, c.labeler_did AS labeler, \
               (SELECT string_agg(m.did, E'\\n' ORDER BY m.did) FROM private_umbrae_community_members m WHERE m.community_id = c.id AND m.role = 'moderator' AND m.state = 'member') AS moderators, \
               c.created_at AS since \
             FROM private_umbrae_communities c LEFT JOIN dids d ON d.did = c.did LEFT JOIN actors a ON a.id = d.id ORDER BY c.id",
        )
        .fetch_all(&self.pool)
        .await
    }

    /// The account of community `id`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn community_did(&self, id: i64) -> Result<Option<String>, sqlx::Error> {
        sqlx::query_scalar("SELECT did FROM private_umbrae_communities WHERE id = $1").bind(id).fetch_optional(&self.pool).await
    }

    /// Save community `id`'s join mode, labeler and moderators (members
    /// with the moderator role; anyone dropped from the list stays a
    /// member), then reload. Returns whether it was listed; `None` for no
    /// such community.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn save_community(&self, id: i64, join_mode: &str, labeler: Option<&str>, moderators: &[String], by: &str) -> Result<Option<bool>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let was: Option<bool> =
            sqlx::query_scalar("UPDATE private_umbrae_communities SET join_mode = $2, labeler_did = $3 WHERE id = $1 RETURNING listed").bind(id).bind(join_mode).bind(labeler).fetch_optional(&mut *tx).await?;
        if was.is_none() {
            return Ok(None);
        }
        sqlx::query("UPDATE private_umbrae_community_members SET role = 'member' WHERE community_id = $1 AND role = 'moderator' AND NOT (did = ANY($2))").bind(id).bind(moderators).execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO private_umbrae_community_members (community_id, did, role, state, by_did) SELECT $1, d, 'moderator', 'member', $3 FROM unnest($2::text[]) AS u (d) \
             ON CONFLICT (community_id, did) DO UPDATE SET role = 'moderator', state = 'member'",
        )
        .bind(id)
        .bind(moderators)
        .bind(by)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        self.community_changed(id).await?;
        Ok(was)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }
}
