//! In-space labels and takedowns (Umbrae v0.9.0): `com.atproto.label.record`
//! written into a space by a labeler, in the same space as its subject.
//!
//! - **Held** as `space_label` rows, the subject in `reply_parent`; at each
//!   apply the space's labels in effect (`current_space_labels`) are kept in
//!   `private_umbrae_space_labels`, every writer's.
//! - **Label writers** (`SpaceState.label_writers`): in a community space,
//!   the account cairn names as the community labeler's (`writer`); in an
//!   everyone or private space, the writer set less the authority; in a
//!   group or followers space they are members with write, as Umbrae has it.
//!   Prism keeps a removed label writer's last-synced labels.
//! - **Takedowns**: `apply_takedowns` (the authority's `!takedown`, and in a
//!   community its labeler's), plus a community labeler's untimed direct
//!   `!takedown` (and its negation lifts it). In a private space only while
//!   `umbrae.private_accounts.takedowns` is on (default on).
//! - **Trust**: a label shows only from a label writer whom the viewer
//!   (`atproto-accept-labelers`) or Prism trusts: the everyone-space labelers
//!   on the admin page, and in a community its own labeler. In a private
//!   space, as in an everyone space but Prism's alone
//!   ([`Umbrae::private_trusted`]): the everyone-space labelers, cairn (the
//!   Umbrae labeler service) and its labelers' accounts, to a viewer who
//!   may see the record by the owner's rules; another writer's never. A community
//!   labeler's account and its Umbrae id are one labeler: its in-space and
//!   direct copies merge (`merge_label_homes`).
//! - `!takedown` and `!suspend` are never shown as labels; other `!` values
//!   only from a held moderation labeler.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae::SpaceState;
use umbrae::labeler::{apply_takedowns, current_space_labels};
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::{SPACE_LABEL, SpaceLabel, SpaceLabelSubject, TAKEDOWN, validate_space_label};

use super::communities::Community;
use super::labelers::Labeler;
use super::{Held, Kind, Umbrae};

/// One in-space label in effect, as kept.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct KeptLabel {
    pub space_id: i64,
    pub writer: String,
    pub rkey: String,
    pub uri: String,
    pub cid: Option<String>,
    pub val: String,
    pub cts: DateTime<Utc>,
    pub exp: Option<DateTime<Utc>>,
}

impl KeptLabel {
    /// The label as Umbrae reads it, its subject the kept (new-form) URI.
    pub(crate) fn label(&self) -> Option<SpaceLabel> {
        let subject = SpaceRecordUri::parse(&self.uri).ok()?;
        Some(SpaceLabel {
            uri: self.uri.clone(),
            subject: SpaceLabelSubject::Record(subject),
            cid: self.cid.as_deref().and_then(|c| umbrae_core::Cid::parse(c).ok()),
            val: self.val.clone(),
            cts: crate::hydration::ts(self.cts),
            exp: self.exp.map(crate::hydration::ts),
        })
    }

    /// The label record's own URI.
    pub(crate) fn record_uri(&self, held: &Held) -> Option<SpaceRecordUri> {
        held.space.record(&self.writer, SPACE_LABEL, &self.rkey).ok()
    }

    /// `{space, writer, uri, cid?, val, cts, exp?}`, as cairn takes it.
    pub(crate) fn duty_json(&self, space: &str) -> Value {
        let mut v = json!({"space": space, "writer": self.writer, "uri": self.uri, "val": self.val, "cts": crate::hydration::ts(self.cts)});
        if let Some(c) = &self.cid {
            v["cid"] = json!(c);
        }
        if let Some(e) = self.exp {
            v["exp"] = json!(crate::hydration::ts(e));
        }
        v
    }
}

pub(crate) const KEPT_COLUMNS: &str = "space_id, writer, rkey, uri, cid, val, cts, exp";

fn datetime(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
}

/// The everyone-space labelers in the order they were added, for the
/// Communities page.
pub(crate) async fn everyone_labelers_added(pool: &sqlx::PgPool) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar("SELECT did FROM private_umbrae_everyone_labelers ORDER BY added_at, did").fetch_all(pool).await
}

impl Umbrae {
    /// `c`'s labeler, when held as a community labeler.
    pub(crate) fn community_labeler(&self, c: &Community) -> Option<Arc<Labeler>> {
        let id = c.labeler.as_deref()?;
        self.labelers()?.by_id(id).filter(|l| l.community)
    }

    /// The account named as `c`'s labeler: its labeler's `writer`. None
    /// while cairn names none (fail closed: no rule 4a, no label writer).
    pub(crate) fn labeler_account(&self, c: &Community) -> Option<String> {
        self.community_labeler(c)?.writer.clone()
    }

    /// The held community labeler whose account is `writer`.
    pub(crate) fn labeler_of_account(&self, writer: &str) -> Option<Arc<Labeler>> {
        self.labelers()?.all().values().find(|l| l.community && l.writer.as_deref() == Some(writer)).cloned()
    }

    /// `umbrae.private_accounts.takedowns`: whether an owner's `!takedown`
    /// counts in a private space. On until the live settings are handed
    /// over (Umbrae's default).
    pub(crate) fn private_takedowns_on(&self) -> bool {
        self.live.get().is_none_or(|l| l.load().umbrae_private_takedowns)
    }

    /// The everyone-space labelers Prism configures.
    pub(crate) fn everyone_labelers(&self) -> Arc<BTreeSet<String>> {
        self.everyone_labelers.load_full()
    }

    /// Reload the everyone-space labelers.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_everyone_labelers(&self) -> Result<usize, sqlx::Error> {
        let dids: BTreeSet<String> = sqlx::query_scalar::<_, String>("SELECT did FROM private_umbrae_everyone_labelers").fetch_all(&self.pool).await?.into_iter().collect();
        let n = dids.len();
        self.everyone_labelers.store(Arc::new(dids));
        Ok(n)
    }

    /// Every held space of `kind`, re-derived: who it trusts or lists
    /// changed.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn rederive_kind(&self, kind: Kind) -> Result<(), sqlx::Error> {
        let ids: Vec<i64> = self.all_held().values().filter(|h| h.kind == kind).map(|h| h.id).collect();
        for id in ids {
            self.rederive(id).await?;
        }
        Ok(())
    }

    /// Add or remove one everyone-space labeler (the admin page), then
    /// reload. `true` when it changed anything.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn set_everyone_labeler(&self, did: &str, on: bool, by: &str) -> Result<bool, sqlx::Error> {
        let n = if on {
            sqlx::query("INSERT INTO private_umbrae_everyone_labelers (did, added_by) VALUES ($1, $2) ON CONFLICT DO NOTHING").bind(did).bind(by).execute(&self.pool).await?.rows_affected()
        } else {
            sqlx::query("DELETE FROM private_umbrae_everyone_labelers WHERE did = $1").bind(did).execute(&self.pool).await?.rows_affected()
        };
        self.load_everyone_labelers().await?;
        Ok(n > 0)
    }

    /// Who Prism trusts in `held` for every viewer: the everyone-space
    /// labelers, and in a community space the community's labeler account.
    pub(crate) fn app_trusted(&self, held: &Held) -> BTreeSet<String> {
        let mut out: BTreeSet<String> = BTreeSet::clone(&self.everyone_labelers());
        let kept = self.kept();
        if held.kind == Kind::Community
            && let Some(c) = kept.of_space(&held.space)
            && let Some(w) = self.labeler_account(c)
        {
            out.insert(w);
        }
        out
    }

    /// Who Prism trusts in a private space, for every viewer and nobody
    /// else: the everyone-space labelers, the Umbrae labeler service (cairn)
    /// and the accounts of the labelers it holds.
    pub(crate) fn private_trusted(&self) -> BTreeSet<String> {
        let mut out: BTreeSet<String> = BTreeSet::clone(&self.everyone_labelers());
        if let Some(l) = self.labelers() {
            if let Some(s) = &l.service {
                out.insert(s.did.clone());
            }
            out.extend(l.all().values().filter_map(|x| x.writer.clone()));
        }
        out
    }

    /// The labelers `viewer`'s request accepts plus [`Self::app_trusted`].
    pub(crate) fn trusted(&self, held: &Held) -> BTreeSet<String> {
        let mut out = self.app_trusted(held);
        if let Some(accept) = crate::appview_clients::accept_labelers::requested() {
            out.extend(accept.entries().iter().map(|e| e.did.clone()));
        }
        out
    }

    /// The label writers, takedowns and labels in effect of held space
    /// `id`, inside its apply or re-derive (`write`: the kept labels
    /// replaced). `state` has its policy, members and community already.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn in_space(&self, conn: &mut PgConnection, id: i64, kind: Kind, state: &mut SpaceState, write: bool) -> Result<(), sqlx::Error> {
        let authority = state.space.authority().to_string();
        let kept = self.kept();
        state.label_writers = match kind {
            Kind::Community => kept.of_space(&state.space).and_then(|c| self.labeler_account(c)).into_iter().collect(),
            Kind::Everyone | Kind::Private => {
                let repos: Vec<String> = sqlx::query_scalar("SELECT DISTINCT repo FROM private_space_records WHERE space_id = $1").bind(id).fetch_all(&mut *conn).await?;
                repos.into_iter().filter(|r| *r != authority).collect()
            }
            _ => BTreeSet::new(),
        };
        let rows: Vec<(String, String, Vec<u8>)> =
            sqlx::query_as("SELECT repo, rkey, value FROM private_space_records WHERE space_id = $1 AND checked = 'space_label'").bind(id).fetch_all(&mut *conn).await?;
        let parsed: Vec<(SpaceRecordUri, SpaceLabel)> = rows
            .into_iter()
            .filter_map(|(repo, rkey, value)| {
                let uri = state.space.record(&repo, SPACE_LABEL, &rkey).ok()?;
                let m = super::space_uri::decode_readable(&value)?;
                let label = validate_space_label(&uri, &m).ok()?;
                Some((uri, label))
            })
            .collect();
        let current = current_space_labels(parsed.iter().map(|(u, l)| (u, l)), Utc::now().timestamp_millis());
        if kind != Kind::Private || self.private_takedowns_on() {
            apply_takedowns(state, current.iter().copied());
        } else {
            state.taken_down.clear();
        }
        // A community labeler's direct `!takedown` is the community's; a
        // timed one is refused (cairn refuses it too).
        if kind == Kind::Community
            && state.community.is_some()
            && let Some(c) = kept.of_space(&state.space).cloned()
            && let Some(lab) = self.community_labeler(&c)
        {
            let uris: Vec<String> = sqlx::query_scalar("SELECT uri FROM private_space_labels WHERE space_id = $1 AND verified AND val = $2 AND exp IS NULL")
                .bind(lab.local)
                .bind(TAKEDOWN)
                .fetch_all(&mut *conn)
                .await?;
            for u in uris {
                if let Some((r, _)) = super::duty::hidden_record(&u)
                    && r.space() == &state.space
                {
                    state.taken_down.insert((r.author().to_string(), r.collection().to_string(), r.rkey().to_string()));
                }
            }
        }
        if write {
            sqlx::query("DELETE FROM private_umbrae_space_labels WHERE space_id = $1").bind(id).execute(&mut *conn).await?;
            for (uri, l) in &current {
                let (Some(subject), Some(cts)) = (l.record(), datetime(&l.cts)) else { continue };
                sqlx::query("INSERT INTO private_umbrae_space_labels (space_id, writer, rkey, uri, cid, val, cts, exp) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING")
                    .bind(id)
                    .bind(uri.author())
                    .bind(uri.rkey())
                    .bind(subject.to_string())
                    .bind(l.cid.map(|c| c.to_string()))
                    .bind(&l.val)
                    .bind(cts)
                    .bind(l.exp.as_deref().and_then(datetime))
                    .execute(&mut *conn)
                    .await?;
            }
        }
        Ok(())
    }

    /// The kept in-space labels on `subjects`, every writer's.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn kept_space_labels(&self, subjects: &[String]) -> Result<Vec<KeptLabel>, sqlx::Error> {
        if subjects.is_empty() {
            return Ok(Vec::new());
        }
        sqlx::query_as(&format!("SELECT {KEPT_COLUMNS} FROM private_umbrae_space_labels WHERE uri = ANY($1)")).bind(subjects).fetch_all(&self.pool).await
    }

    /// For cairn: every writer's labels in effect on `uri`, each
    /// marked `isLabelWriter` (its writer counts there) and `trusted`
    /// (Prism trusts it for every viewer). Whatever the viewer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn duty_space_labels(&self, uri: &str) -> Result<Vec<Value>, sqlx::Error> {
        let mut out = Vec::new();
        for k in self.kept_space_labels(&[uri.to_string()]).await? {
            let Some(held) = self.held(k.space_id) else { continue };
            let writer = umbrae::access::is_label_writer(&k.writer, &held.state);
            let trusted = writer && if held.kind == Kind::Private { self.private_trusted().contains(&k.writer) } else { self.app_trusted(&held).contains(&k.writer) };
            let mut v = k.duty_json(&held.space.to_string());
            v["isLabelWriter"] = json!(writer);
            v["trusted"] = json!(trusted);
            out.push(v);
        }
        Ok(out)
    }

    /// The label writers whose last-synced label rows a sync keeps when
    /// their repo leaves the writer set: Prism's own managed and private
    /// spaces' (Umbrae v0.9.0), from the held state.
    pub(crate) fn kept_label_writers(&self, id: i64) -> Vec<String> {
        match self.held(id) {
            Some(h) if h.kind.managed() || h.kind == Kind::Private => h.state.label_writers.iter().cloned().collect(),
            _ => Vec::new(),
        }
    }
}

/// The aliases a merge needs: each community labeler's account to its
/// Umbrae id.
pub(crate) fn aliases(labelers: &[Arc<Labeler>]) -> HashMap<String, String> {
    labelers.iter().filter(|l| l.community).filter_map(|l| Some((l.writer.clone()?, l.id.clone()))).collect()
}
