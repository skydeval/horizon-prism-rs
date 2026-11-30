//! Umbrae labelers from cairn (umbrae-sync §26): no
//! network presence, no group, no reader account. Their records come over
//! cairn's authenticated `/direct/` surface.
//!
//! - The source is `[umbrae] labeler_service`, else the label service.
//!   Every call carries Prism's service token, `aud` the bare service DID.
//! - `listLabelers` answers the held set: a new id adds a row and forces a
//!   full pull; an id gone from the answer drops the row with every record,
//!   label, audience and Reveal list of it; a failure keeps the set.
//! - `pullRecords` pages one set-wide cursor until a page comes back
//!   empty, the cursor stored after every page. A full pull (no cursor)
//!   runs at first, for a new id, on `CursorAhead` and once a day; at its
//!   end every held record it never named is deleted.
//! - Each record is validated against its labeler's space record URI, a
//!   validation key only: never sent, resolved or logged. Prism never
//!   resolves a labeler id (§26.6): no identity, document or profile
//!   look-up sees one; only the service's own DID document is read, for
//!   its origin.
//! - An id is opaque text. A hidden labeler's is cairn's own
//!   (`did:web:<host>:labeler:<id>`); a public twin's is its labeler's
//!   public DID (`did:plc` or `did:web`), which Prism still never looks up.
//! - Liveness is set-wide: every labeler is live while the last complete
//!   pull is within `serve_stale_mins`.
//! - Reveal for active moderation labelers: `getRevealHolders {labeler}`,
//!   each list kept by the labeler's local id; a `400` is no holders.
//! - Logs carry local ids and words, never an id.
//! - A community labeler (Umbrae v0.8.0) is listed with `community`
//!   (`{app, key}`) and `policy`. It is held only when `app` is this
//!   Prism's own `#umbrae_app` ref and the policy passes
//!   `check_labeler_policy` with `managingApp` exactly that ref; any other
//!   entry carrying either field is left out (fail closed). Its labels show
//!   only to members of the communities kept here that name it as their
//!   labeler ([`Umbrae::sees_labeler`]).
//! - A public twin is listed with `public: true`: the Umbrae side of a
//!   public moderation labeler, under that labeler's public DID. Every
//!   ready member sees it, and `getLabelers` marks it. It is never a
//!   community labeler: an entry carrying `public: true` with `community`
//!   or `policy` is left out (fail closed).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_swap::ArcSwap;
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgConnection;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;
use umbrae_core::Cid;
use umbrae_core::drisl::{self, Value as D};
use umbrae_core::policy::Policy;
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::validate_labeler_record;

use super::Umbrae;
use super::blob::BlobError;
use super::engine::{RowOut, upsert};
use crate::aster::holders::{Kept, RevealHolders, apply, read_answer};
use crate::moderation::cairn::{Answer, Call, CallError, direct_base, xrpc_error};
use crate::moderation::label_service::LabelService;

pub const LIST_LABELERS: &str = "tools.cairn.umbrae.listLabelers";
pub const PULL_RECORDS: &str = "tools.cairn.umbrae.pullRecords";
pub const GET_IMAGE: &str = "tools.cairn.umbrae.getImage";
pub const GET_REVEAL_HOLDERS: &str = "tools.cairn.umbrae.getRevealHolders";
/// The kept pull state: the set-wide cursor and when pulls ended.
pub const CURSOR_KEY: &str = "umbrae_labeler_cursor";

/// The one-time full pull for Umbrae v0.4.3's repost labels.
pub const V043_FULL_PULL_KEY: &str = "umbrae_v043_full_pull";
/// A labeler's kept Reveal holders, by its local id.
#[must_use]
pub fn holders_key(local_id: i64) -> String {
    format!("aster_reveal_holders_umbrae_{local_id}")
}
/// Records asked per page.
pub const PAGE: u32 = 500;
/// A round every 5 minutes; a stream connect starts one when the last is
/// at least a minute old.
const EVERY: Duration = Duration::from_secs(300);
const CONNECT_GAP: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(20);
const LIST_CAP: usize = 256 * 1024;
const PULL_CAP: usize = 16 * 1024 * 1024;

/// What a labeler's labels may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabelerKind {
    Moderation,
    LabelsOnly,
}

impl LabelerKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Moderation => "moderation",
            Self::LabelsOnly => "labels_only",
        }
    }

    pub(crate) fn parse(s: &str) -> Option<Self> {
        match s {
            "moderation" => Some(Self::Moderation),
            "labels_only" => Some(Self::LabelsOnly),
            _ => None,
        }
    }
}

/// Whether a labeler takes reports. A retired one's labels still serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabelerState {
    Active,
    Retired,
}

impl LabelerState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Retired => "retired",
        }
    }

    pub(crate) fn parse(s: &str) -> Option<Self> {
        match s {
            "active" => Some(Self::Active),
            "retired" => Some(Self::Retired),
            _ => None,
        }
    }
}

/// One held labeler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Labeler {
    /// Its row's id: the handle for images, audits and logs.
    pub local: i64,
    /// Its Umbrae id, as opaque text: never resolved. A public twin's is
    /// its labeler's public DID.
    pub id: String,
    pub kind: LabelerKind,
    pub state: LabelerState,
    /// `labeler_space(id)`: records' validation keys come from it.
    pub space: SpaceRef,
    /// A public twin: the Umbrae side of a public moderation labeler.
    /// Never a community labeler.
    pub public: bool,
    /// A community labeler: shown only to the members of the communities
    /// that name it.
    pub community: bool,
    /// A community labeler's account, when cairn has one signed in
    /// (`writer`, cairn d5322e9): it writes the labeler's labels into
    /// community posts, and is the community's labeler in `getCommunity`
    /// and `checkAccess` rule 4a. Its in-space labels and this labeler's
    /// direct ones are one labeler's.
    pub writer: Option<String>,
}

/// One `listLabelers` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Listed {
    pub id: String,
    pub kind: LabelerKind,
    pub state: LabelerState,
    /// `public: true`; absent is false.
    pub public: bool,
    pub community: bool,
    pub writer: Option<String>,
}

/// Whether a community labeler's entry is sound for this Prism (`own`, its
/// `#umbrae_app` ref): `community.app` is `own` with a valid key, and
/// `policy` passes `check_labeler_policy` for the labeler's space as a
/// managed policy whose `managingApp` is exactly `own`.
pub(crate) fn community_sound(id: &str, entry: &Value, own: &str) -> bool {
    let (Some(c), Some(p)) = (entry.get("community"), entry.get("policy")) else { return false };
    let (Some(app), Some(key)) = (c.get("app").and_then(Value::as_str), c.get("key").and_then(Value::as_str)) else { return false };
    if app != own || umbrae_lexicons::CommunityRef::new(app, key).is_err() {
        return false;
    }
    let Ok(space) = umbrae::labeler::labeler_space(id) else { return false };
    let Some(policy) = umbrae_sync::json::to_map(p).ok().and_then(|m| Policy::from_map(&m).ok()) else { return false };
    umbrae::labeler::check_labeler_policy(&space, &policy).is_ok() && matches!(&policy, Policy::Managed(m) if m.managing_app == own)
}

/// The kept pull state (`worker_state` [`CURSOR_KEY`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PullState {
    #[serde(default)]
    pub cursor: Option<String>,
    /// The last pull that read every page to an empty one.
    #[serde(default)]
    pub complete_at: Option<DateTime<Utc>>,
    /// The day of the last complete full pull.
    #[serde(default)]
    pub full_on: Option<NaiveDate>,
    /// A full pull started and has not ended: the next pull is full again.
    #[serde(default)]
    pub full_pending: bool,
}

/// The last round, for Health and the admin page (content-free words).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RoundStatus {
    pub at: Option<DateTime<Utc>>,
    pub list_error: Option<String>,
    pub pull_error: Option<String>,
}

/// The labelers' moving parts.
pub(crate) struct Labelers {
    /// The labeler service; `None`: no Umbrae labelers.
    pub(crate) service: Option<Arc<LabelService>>,
    pub(crate) reveal: RevealHolders,
    set: ArcSwap<BTreeMap<i64, Arc<Labeler>>>,
    pull: Mutex<PullState>,
    status: Mutex<RoundStatus>,
    /// One round at a time.
    round: tokio::sync::Mutex<()>,
}

impl Labelers {
    pub(crate) fn new(service: Option<Arc<LabelService>>, reveal: RevealHolders) -> Self {
        Self {
            service,
            reveal,
            set: ArcSwap::from_pointee(BTreeMap::new()),
            pull: Mutex::new(PullState::default()),
            status: Mutex::new(RoundStatus::default()),
            round: tokio::sync::Mutex::new(()),
        }
    }

    /// The held set, by local id.
    pub(crate) fn all(&self) -> Arc<BTreeMap<i64, Arc<Labeler>>> {
        self.set.load_full()
    }

    pub(crate) fn get(&self, local: i64) -> Option<Arc<Labeler>> {
        self.set.load().get(&local).cloned()
    }

    /// The held labeler of Umbrae id `id`.
    pub(crate) fn by_id(&self, id: &str) -> Option<Arc<Labeler>> {
        self.set.load().values().find(|l| l.id == id).cloned()
    }

    pub(crate) fn pull_state(&self) -> PullState {
        self.pull.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn set_pull(&self, p: PullState) {
        *self.pull.lock().unwrap_or_else(PoisonError::into_inner) = p;
    }

    pub(crate) fn status(&self) -> RoundStatus {
        self.status.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn note(&self, f: impl FnOnce(&mut RoundStatus)) {
        f(&mut self.status.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// Whether every labeler is live: the last complete pull within
    /// `serve_stale_mins`.
    pub(crate) fn live(&self, serve_stale_mins: u32, now: DateTime<Utc>) -> bool {
        self.pull_state().complete_at.is_some_and(|t| now - t <= chrono::TimeDelta::minutes(i64::from(serve_stale_mins)))
    }
}

/// An answer's failure in words: its status and XRPC error name only.
fn failure(answer: &Result<Answer, CallError>) -> String {
    match answer {
        Ok(a) => match xrpc_error(&a.body).0 {
            Some(name) => format!("HTTP {} {name}", a.status),
            None => format!("HTTP {}", a.status),
        },
        Err(e) => e.to_string(),
    }
}

/// `listLabelers`' answer: each listed labeler, once. An entry whose id
/// cannot key a labeler space, whose kind or state is not known, or that
/// carries `community` or `policy` without passing [`community_sound`] for
/// `own`, or with `public: true`, is left out (not listed for Prism).
///
/// # Errors
///
/// Why it is no answer, in words.
pub(crate) fn read_listed(answer: &Result<Answer, CallError>, own: &str) -> Result<Vec<Listed>, String> {
    let a = match answer {
        Ok(a) if a.status == 200 => a,
        _ => return Err(failure(answer)),
    };
    let v: Value = serde_json::from_slice(&a.body).map_err(|_| "not JSON".to_string())?;
    let list = v.get("labelers").and_then(Value::as_array).ok_or_else(|| "no labelers".to_string())?;
    let mut out: Vec<Listed> = Vec::new();
    for l in list {
        let (Some(id), Some(kind), Some(state)) = (
            l.get("id").and_then(Value::as_str).filter(|i| proto_blue::syntax::Did::is_valid(i) && umbrae::labeler::labeler_space(i).is_ok()),
            l.get("kind").and_then(Value::as_str).and_then(LabelerKind::parse),
            l.get("state").and_then(Value::as_str).and_then(LabelerState::parse),
        ) else {
            continue;
        };
        let public = l.get("public").and_then(Value::as_bool) == Some(true);
        let community = l.get("community").is_some() || l.get("policy").is_some();
        if public && community {
            tracing::warn!(event = "umbrae_public_labeler_refused", "a public labeler's entry carries a community or a policy; it is left out");
            continue;
        }
        if community && !community_sound(id, l, own) {
            tracing::warn!(event = "umbrae_community_labeler_refused", "a community labeler's entry does not name this Prism or its policy fails the check; it is left out");
            continue;
        }
        // The account only for a sound community labeler, and only a DID
        // that isn't the labeler's own id (fail closed: none).
        let writer = l.get("writer").and_then(Value::as_str).filter(|w| community && umbrae_core::uri::is_valid_did(w) && *w != id).map(str::to_string);
        if !out.iter().any(|o| o.id == id) {
            out.push(Listed { id: id.to_string(), kind, state, public, community, writer });
        }
    }
    Ok(out)
}

/// One pulled record.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pulled {
    pub labeler: String,
    pub collection: String,
    pub rkey: String,
    pub cid: Option<String>,
    pub value: Option<Value>,
    pub deleted: bool,
}

/// A `pullRecords` answer.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Page {
    Records { records: Vec<Pulled>, cursor: String },
    /// `400 CursorAhead`: start a full pull.
    CursorAhead,
    Failed(String),
}

pub(crate) fn read_page(answer: &Result<Answer, CallError>) -> Page {
    let a = match answer {
        Ok(a) if a.status == 200 => a,
        Ok(a) if a.status == 400 && xrpc_error(&a.body).0.as_deref() == Some("CursorAhead") => return Page::CursorAhead,
        _ => return Page::Failed(failure(answer)),
    };
    let Ok(v) = serde_json::from_slice::<Value>(&a.body) else { return Page::Failed("not JSON".into()) };
    let (Some(list), Some(cursor)) = (v.get("records").and_then(Value::as_array), v.get("cursor").and_then(Value::as_str)) else {
        return Page::Failed("no records or cursor".into());
    };
    let mut records = Vec::with_capacity(list.len());
    for r in list {
        let text = |k: &str| r.get(k).and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
        let (Some(labeler), Some(collection), Some(rkey)) = (text("labeler"), text("collection"), text("rkey")) else {
            return Page::Failed("a record without its labeler, collection or rkey".into());
        };
        records.push(Pulled { labeler, collection, rkey, cid: text("cid"), value: r.get("value").cloned(), deleted: r.get("deleted").and_then(Value::as_bool) == Some(true) });
    }
    Page::Records { records, cursor: cursor.to_string() }
}

/// The row a pulled record is stored as: validated against its labeler's
/// space record URI; an invalid one is stored `invalid` (so a tombstone
/// still finds it) and never read. `None` when no URI can key it.
pub(crate) fn row_for(l: &Labeler, p: &Pulled) -> Option<RowOut> {
    let uri = l.space.record(&l.id, &p.collection, &p.rkey).ok()?;
    let map = p.value.as_ref().and_then(|v| umbrae_sync::json::to_map(v).ok());
    let (value, checked) = match &map {
        Some(m) => {
            let bytes = drisl::encode(&D::Map(m.clone())).unwrap_or_default();
            // Old-form subjects are read as the new form; the bytes stay
            // as pulled.
            let checked = match validate_labeler_record(&uri, &super::space_uri::readable(m)) {
                Ok(Some(r)) => super::engine::labeler_word(&r),
                Ok(None) => "other",
                Err(_) => "invalid",
            };
            (bytes, checked)
        }
        None => (Vec::new(), "invalid"),
    };
    let cid = p.cid.as_deref().and_then(|c| Cid::parse(c).ok()).unwrap_or_else(|| Cid::for_drisl(&value)).to_string();
    Some(RowOut {
        repo: l.id.clone(),
        collection: p.collection.clone(),
        rkey: p.rkey.clone(),
        uri: uri.to_string(),
        cid,
        value,
        checked,
        created_at: None,
        reply_root: None,
        reply_parent: None,
        quote: None,
        record_created_at: None,
    })
}

async fn save_state(conn: &mut PgConnection, p: &PullState) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
        .bind(CURSOR_KEY)
        .bind(sqlx::types::Json(p))
        .execute(conn)
        .await?;
    Ok(())
}

fn empty(service: &str) -> Kept {
    serde_json::from_value(json!({"service": service})).unwrap_or_else(|_| unreachable!("a minimal copy deserializes"))
}

impl Umbrae {
    /// The labelers, once started.
    pub(crate) fn labelers(&self) -> Option<&Arc<Labelers>> {
        self.labelers.get()
    }

    /// Load the held labelers, the pull state, their audiences and their
    /// Reveal lists at the start.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load_labelers(&self, l: &Labelers) -> Result<usize, sqlx::Error> {
        // A row from before community labelers (no `labeler_community`) is
        // not held until cairn lists it again (fail closed).
        type Row = (i64, String, String, String, bool, Option<String>, bool);
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT id, authority, labeler_kind, labeler_state, labeler_community, labeler_writer, COALESCE(labeler_public, false) FROM private_spaces \
             WHERE kind = 'labeler' AND labeler_kind IS NOT NULL AND labeler_state IS NOT NULL AND labeler_community IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut set = BTreeMap::new();
        for (local, id, kind, state, community, writer, public) in rows {
            let (Ok(space), Some(kind), Some(state)) = (umbrae::labeler::labeler_space(&id), LabelerKind::parse(&kind), LabelerState::parse(&state)) else { continue };
            // Public and community at once is never stored; were it, the
            // row is not held (fail closed).
            if public && community {
                continue;
            }
            set.insert(local, Arc::new(Labeler { local, id, kind, state, space, public, community, writer: writer.filter(|_| community) }));
        }
        let n = set.len();
        l.set.store(Arc::new(set));
        let kept: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(CURSOR_KEY).fetch_optional(&self.pool).await?;
        let mut pull: PullState = kept.and_then(|v| serde_json::from_value(v).ok()).unwrap_or_default();
        // Umbrae v0.4.3, once: labels on hidden reposts were invalid before
        // it, so the next pull is full and stores them again.
        let v043: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(V043_FULL_PULL_KEY).fetch_optional(&self.pool).await?;
        if v043.is_none() {
            pull.full_pending = true;
            let mut tx = self.pool.begin().await?;
            save_state(&mut tx, &pull).await?;
            sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
                .bind(V043_FULL_PULL_KEY)
                .bind(json!("done"))
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        }
        l.set_pull(pull);
        self.load_audiences(l).await?;
        for lab in l.all().values() {
            let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(holders_key(lab.local)).fetch_optional(&self.pool).await?;
            if let Some(kept) = v.and_then(|v| serde_json::from_value::<Kept>(v).ok()).filter(|k| k.service == lab.id) {
                l.reveal.set_extra(lab.local, Some(kept));
            }
        }
        Ok(n)
    }

    /// Apply a `listLabelers` answer: rows for new ids (and kinds and
    /// states updated), every trace of a gone id dropped. Whether an id is
    /// new.
    async fn apply_listed(&self, l: &Labelers, listed: &[Listed]) -> Result<bool, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        let mut set = BTreeMap::new();
        let mut new = false;
        let mut uris = Vec::with_capacity(listed.len());
        // Labelers whose account changed: their communities' spaces derive
        // their label writers and takedowns again.
        let mut rewritten: Vec<String> = Vec::new();
        for e in listed {
            let Ok(space) = umbrae::labeler::labeler_space(&e.id) else { continue };
            let (local, created): (i64, bool) = sqlx::query_as(
                "INSERT INTO private_spaces (uri, authority, kind, labeler_kind, labeler_state, labeler_community, labeler_writer, labeler_public) VALUES ($1, $2, 'labeler', $3, $4, $5, $6, $7) \
                 ON CONFLICT (uri) DO UPDATE SET labeler_kind = EXCLUDED.labeler_kind, labeler_state = EXCLUDED.labeler_state, labeler_community = EXCLUDED.labeler_community, \
                   labeler_writer = EXCLUDED.labeler_writer, labeler_public = EXCLUDED.labeler_public \
                 RETURNING id, (xmax = 0)",
            )
            .bind(space.to_string())
            .bind(&e.id)
            .bind(e.kind.as_str())
            .bind(e.state.as_str())
            .bind(e.community)
            .bind(e.writer.as_deref())
            .bind(e.public)
            .fetch_one(&mut *tx)
            .await?;
            // A row Prism held but had not listed (an earlier start's) is new too.
            new |= created || l.get(local).is_none();
            if l.get(local).is_none_or(|old| old.writer != e.writer) {
                rewritten.push(e.id.clone());
            }
            uris.push(space.to_string());
            set.insert(local, Arc::new(Labeler { local, id: e.id.clone(), kind: e.kind, state: e.state, space, public: e.public, community: e.community, writer: e.writer.clone() }));
        }
        let gone: Vec<(i64, String)> = sqlx::query_as("DELETE FROM private_spaces WHERE kind = 'labeler' AND NOT (uri = ANY($1)) RETURNING id, authority").bind(&uris).fetch_all(&mut *tx).await?;
        for (local, _) in &gone {
            sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(holders_key(*local)).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        l.set.store(Arc::new(set));
        rewritten.extend(gone.iter().map(|(_, id)| id.clone()));
        self.rederive_labeled(&rewritten).await?;
        if !gone.is_empty() {
            for (local, _) in &gone {
                l.reveal.set_extra(*local, None);
            }
            let ids: HashSet<String> = gone.iter().map(|(_, id)| id.clone()).collect();
            self.audiences.rcu(|m| {
                let mut m = HashMap::clone(m);
                m.retain(|k, _| !ids.contains(k));
                m
            });
            tracing::info!(event = "umbrae_labelers_dropped", labelers = gone.len(), "Umbrae labelers cairn no longer lists were dropped with their records");
        }
        Ok(new)
    }

    /// Store one page in one transaction, the cursor with it.
    async fn apply_page(&self, l: &Labelers, records: &[Pulled], cursor: &str, named: &mut HashSet<(i64, String, String)>, touched: &mut BTreeSet<i64>) -> Result<(), sqlx::Error> {
        let set = l.all();
        let by_id: HashMap<&str, &Arc<Labeler>> = set.values().map(|x| (x.id.as_str(), x)).collect();
        let mut tx = self.pool.begin().await?;
        for p in records {
            // Rows for ids not in the held set are ignored.
            let Some(lab) = by_id.get(p.labeler.as_str()) else { continue };
            named.insert((lab.local, p.collection.clone(), p.rkey.clone()));
            touched.insert(lab.local);
            if p.deleted {
                sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4")
                    .bind(lab.local)
                    .bind(&lab.id)
                    .bind(&p.collection)
                    .bind(&p.rkey)
                    .execute(&mut *tx)
                    .await?;
            } else if let Some(row) = row_for(lab, p) {
                upsert(&mut tx, lab.local, &row, super::engine::Seen::Live).await?;
            }
        }
        let mut state = l.pull_state();
        state.cursor = Some(cursor.to_string());
        save_state(&mut tx, &state).await?;
        tx.commit().await?;
        l.set_pull(state);
        Ok(())
    }

    /// At a full pull's end: every held record of a listed labeler the
    /// pull never named is deleted.
    async fn drop_unnamed(&self, l: &Labelers, named: &HashSet<(i64, String, String)>, touched: &mut BTreeSet<i64>) -> Result<u64, sqlx::Error> {
        let mut dropped = 0;
        for lab in l.all().values() {
            let held: Vec<(String, String)> = sqlx::query_as("SELECT collection, rkey FROM private_space_records WHERE space_id = $1").bind(lab.local).fetch_all(&self.pool).await?;
            let (cs, ks): (Vec<String>, Vec<String>) = held.into_iter().filter(|(c, k)| !named.contains(&(lab.local, c.clone(), k.clone()))).unzip();
            if cs.is_empty() {
                continue;
            }
            dropped += sqlx::query("DELETE FROM private_space_records WHERE space_id = $1 AND (collection, rkey) IN (SELECT c, k FROM unnest($2::text[], $3::text[]) AS u (c, k))")
                .bind(lab.local)
                .bind(&cs)
                .bind(&ks)
                .execute(&self.pool)
                .await?
                .rows_affected();
            touched.insert(lab.local);
        }
        Ok(dropped)
    }

    /// Re-derive each touched labeler's labels and audiences, then the
    /// spaces of the communities naming a touched community labeler: its
    /// direct `!takedown`s are the community's (Umbrae v0.9.0).
    async fn derive_touched(&self, l: &Labelers, touched: &BTreeSet<i64>) -> Result<(), sqlx::Error> {
        let mut labeled = Vec::new();
        for local in touched {
            let Some(lab) = l.get(*local) else { continue };
            let mut tx = self.pool.begin().await?;
            self.derive_labels(&mut tx, &lab).await?;
            tx.commit().await?;
            if lab.community {
                labeled.push(lab.id.clone());
            }
        }
        self.rederive_labeled(&labeled).await
    }

    /// Re-derive the held spaces of every community whose labeler is one
    /// of `labelers` (Umbrae ids).
    pub(crate) async fn rederive_labeled(&self, labelers: &[String]) -> Result<(), sqlx::Error> {
        let kept = self.kept();
        let mut ids: BTreeSet<i64> = BTreeSet::new();
        for lab in labelers {
            for c in kept.by_labeler.get(lab).map(Vec::as_slice).unwrap_or_default() {
                ids.extend(self.held_of(c.id).iter().map(|h| h.id));
            }
        }
        for id in ids {
            self.rederive(id).await?;
        }
        Ok(())
    }

    /// One pull to an empty page; `full` from no cursor. Its failure in
    /// words.
    async fn pull(&self, l: &Labelers, service: &LabelService, base: &str, mut full: bool) -> Result<(), String> {
        let mut restarted = false;
        loop {
            let mut state = l.pull_state();
            let mut cursor = if full { None } else { state.cursor.clone() };
            if full && !state.full_pending {
                state.full_pending = true;
                let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
                save_state(&mut conn, &state).await.map_err(|e| e.to_string())?;
                l.set_pull(state);
            }
            let mut named: HashSet<(i64, String, String)> = HashSet::new();
            let mut touched: BTreeSet<i64> = BTreeSet::new();
            let mut ahead = false;
            let result: Result<(), String> = loop {
                let mut body = json!({"limit": PAGE});
                if let Some(c) = &cursor {
                    body["cursor"] = json!(c);
                }
                let answer = service.calls.call(Call::post(&service.key, &service.did, base, PULL_RECORDS, &body, TIMEOUT, PULL_CAP)).await;
                match read_page(&answer) {
                    Page::Records { records, cursor: next } => {
                        if !records.is_empty() && cursor.as_deref() == Some(next.as_str()) {
                            break Err("the cursor did not move".into());
                        }
                        if let Err(e) = self.apply_page(l, &records, &next, &mut named, &mut touched).await {
                            break Err(e.to_string());
                        }
                        cursor = Some(next);
                        if records.is_empty() {
                            break Ok(());
                        }
                    }
                    Page::CursorAhead if !full && !restarted => {
                        ahead = true;
                        break Ok(());
                    }
                    Page::CursorAhead => break Err("HTTP 400 CursorAhead".into()),
                    Page::Failed(why) => break Err(why),
                }
            };
            let mut outcome = result;
            if outcome.is_ok() && full && !ahead {
                match self.drop_unnamed(l, &named, &mut touched).await {
                    Ok(n) if n > 0 => tracing::info!(event = "umbrae_labeler_records_dropped", records = n, "a full pull dropped the Umbrae labeler records it no longer names"),
                    Ok(_) => {}
                    Err(e) => outcome = Err(e.to_string()),
                }
            }
            if let Err(e) = self.derive_touched(l, &touched).await {
                outcome = outcome.and(Err(e.to_string()));
            }
            if ahead {
                tracing::info!(event = "umbrae_labeler_cursor_ahead", "cairn's change sequence is behind Prism's cursor: a full pull");
                full = true;
                restarted = true;
                continue;
            }
            if outcome.is_ok() {
                let mut state = l.pull_state();
                state.complete_at = Some(Utc::now());
                if full {
                    state.full_on = Some(Utc::now().date_naive());
                    state.full_pending = false;
                }
                let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
                save_state(&mut conn, &state).await.map_err(|e| e.to_string())?;
                l.set_pull(state);
            }
            return outcome;
        }
    }

    /// One round: the list, the pull, the Reveal lists. A failure keeps
    /// what is held.
    pub(crate) async fn labeler_round(&self, l: &Labelers) {
        let _one = l.round.lock().await;
        let Some(service) = l.service.clone() else { return };
        let now = Utc::now();
        let base = match service.base().await {
            Ok((b, _)) => direct_base(&b),
            Err(()) => {
                l.note(|s| {
                    s.at = Some(now);
                    s.list_error = Some("the labeler service names no usable endpoint".into());
                });
                tracing::warn!(event = "umbrae_labelers_no_endpoint", "the Umbrae labeler service names no usable endpoint; the held labelers are kept");
                return;
            }
        };
        let answer = service.calls.call(Call::get(&service.key, &service.did, &base, LIST_LABELERS, &[], TIMEOUT, LIST_CAP)).await;
        let listed = read_listed(&answer, &self.own_ref());
        let new = match listed {
            Ok(listed) => match self.apply_listed(l, &listed).await {
                Ok(new) => {
                    l.note(|s| s.list_error = None);
                    Some(new)
                }
                Err(e) => {
                    l.note(|s| s.list_error = Some(e.to_string()));
                    None
                }
            },
            Err(why) => {
                tracing::warn!(event = "umbrae_labelers_list_failed", reason = %why, "cairn's Umbrae labeler list could not be read; the held set is kept");
                l.note(|s| s.list_error = Some(why));
                None
            }
        };
        if let Some(new) = new {
            let state = l.pull_state();
            let full = new || state.cursor.is_none() || state.full_pending || state.full_on != Some(now.date_naive());
            let pulled = self.pull(l, &service, &base, full).await;
            if let Err(why) = &pulled {
                tracing::warn!(event = "umbrae_labelers_pull_failed", reason = %why, full, "pulling the Umbrae labelers' records failed; what is held is kept");
            }
            l.note(|s| s.pull_error = pulled.err());
        }
        l.note(|s| s.at = Some(now));
        self.reveal_round(l, &service, &base).await;
    }

    /// Reveal for Umbrae moderation labelers' moderators: each active
    /// moderation labeler's holders, kept by its local id; any other's
    /// list cleared. A `400` is no holders; anything else that is not an
    /// answer keeps the copy.
    pub(crate) async fn reveal_round(&self, l: &Labelers, service: &LabelService, base: &str) {
        for lab in l.all().values() {
            let clear = || async {
                l.reveal.set_extra(lab.local, None);
                let _ = sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(holders_key(lab.local)).execute(&self.pool).await;
            };
            if lab.kind != LabelerKind::Moderation || lab.state != LabelerState::Active {
                clear().await;
                continue;
            }
            let answer = service.calls.call(Call::post(&service.key, &service.did, base, GET_REVEAL_HOLDERS, &json!({"labeler": lab.id}), TIMEOUT, LIST_CAP)).await;
            if answer.as_ref().is_ok_and(|a| a.status == 400) {
                clear().await;
                continue;
            }
            let read = read_answer(answer, &lab.id);
            let before = l.reveal.extra(lab.local).unwrap_or_else(|| empty(&lab.id));
            let after = apply(before, &read, Utc::now());
            let _ = sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
                .bind(holders_key(lab.local))
                .bind(sqlx::types::Json(&after))
                .execute(&self.pool)
                .await;
            l.reveal.set_extra(lab.local, Some(after));
        }
    }

    /// Run the rounds until aborted: at once, every 5 minutes, and when the
    /// labeler service's label stream connects.
    pub(crate) async fn run_labelers(self: Arc<Self>, l: Arc<Labelers>, connected: Option<UnboundedReceiver<String>>) {
        let did = l.service.as_ref().map(|s| s.did.clone()).unwrap_or_default();
        let mut connected = connected;
        let mut last = Instant::now();
        self.labeler_round(&l).await;
        loop {
            let wake = last + EVERY;
            let open = connected.is_some();
            tokio::select! {
                got = async { connected.as_mut().expect("open").recv().await }, if open => match got {
                    Some(d) if d == did && last.elapsed() >= CONNECT_GAP => {}
                    Some(_) => continue,
                    None => {
                        connected = None;
                        continue;
                    }
                },
                () = tokio::time::sleep_until(wake) => {}
            }
            last = Instant::now();
            self.labeler_round(&l).await;
        }
    }

    /// `getImage` of a held labeler's profile image: the bytes, checked
    /// against `cid`. A connection or transport failure, a timeout or a 5xx
    /// is asked once more, with a token minted anew.
    pub(crate) async fn labeler_image_bytes(&self, lab: &Labeler, cid: &str) -> Result<Vec<u8>, BlobError> {
        let Some(service) = self.labelers().and_then(|l| l.service.clone()) else { return Err(BlobError::Unavailable) };
        let Ok(want) = Cid::parse(cid) else { return Err(BlobError::NotFound) };
        let Ok((origin, _)) = service.base().await else { return Err(BlobError::Unavailable) };
        let cap = usize::try_from(self.cfg.blob_max_bytes).unwrap_or(usize::MAX);
        let base = direct_base(&origin);
        let body = json!({"labeler": lab.id, "cid": cid});
        let mut again = true;
        let got = loop {
            let answer = service.calls.call(Call::post(&service.key, &service.did, &base, GET_IMAGE, &body, TIMEOUT, cap)).await;
            let (outcome, status, retry) = match &answer {
                Ok(a) if a.status == 200 && Cid::for_raw(&a.body) == want => break Ok(answer.map(|a| a.body).unwrap_or_default()),
                Ok(a) if a.status == 200 => {
                    tracing::warn!(event = "umbrae_labeler_image_failed", outcome = "mismatch", status = a.status, retrying = false, "cairn's getImage did not answer with the image");
                    break Err(BlobError::Mismatch);
                }
                Ok(a) => ("status", a.status, (500..600).contains(&a.status)),
                Err(CallError::TooLarge) => ("too_large", 0, false),
                Err(CallError::Timeout) => ("timeout", 0, true),
                Err(CallError::Failed(why)) if why.starts_with("connection failed") => ("connect", 0, true),
                Err(CallError::Failed(why)) if why.starts_with("transport error") => ("transport", 0, true),
                Err(CallError::Failed(_)) => ("failed", 0, false),
            };
            let retrying = retry && again;
            tracing::warn!(event = "umbrae_labeler_image_failed", outcome, status, retrying, "cairn's getImage did not answer with the image");
            if retrying {
                again = false;
                continue;
            }
            break match answer {
                Ok(a) if a.status == 400 => Err(BlobError::NotFound),
                Err(CallError::TooLarge) => Err(BlobError::TooLarge),
                _ => Err(BlobError::Unavailable),
            };
        };
        metrics::counter!(super::metric::BLOB_FETCHES, "for" => "labeler", "outcome" => got.as_ref().map_or_else(|e| e.word(), |_| "ok")).increment(1);
        got
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moderation::cairn::testing;

    /// Listed labelers: kinds and states known, ids that key a space, each
    /// once; an error is no answer.
    #[test]
    fn listed_labelers() {
        let a = "did:web:cairn.example:labeler:aaa";
        let got = read_listed(&testing::json(
            200,
            &json!({"labelers": [
                {"id": a, "kind": "moderation", "state": "active"},
                {"id": a, "kind": "labels_only", "state": "retired"},
                {"id": "did:web:cairn.example:labeler:bbb", "kind": "labels_only", "state": "retired"},
                {"id": "did:web:cairn.example:labeler:ccc", "kind": "other", "state": "active"},
                {"id": "nope", "kind": "moderation", "state": "active"},
            ]}),
        ), OWN)
        .expect("answer");
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].kind, got[0].state, got[0].community), (LabelerKind::Moderation, LabelerState::Active, false));
        assert_eq!((got[1].kind, got[1].state), (LabelerKind::LabelsOnly, LabelerState::Retired));
        assert!(read_listed(&testing::error(401, "AuthenticationRequired", "x"), OWN).is_err());
        assert_eq!(read_page(&testing::error(400, "CursorAhead", "x")), Page::CursorAhead);
        assert!(matches!(read_page(&testing::error(400, "InvalidRequest", "x")), Page::Failed(_)));
    }

    const OWN: &str = "did:web:prism.example#umbrae_app";

    fn managed(app: &str, publish: bool) -> Value {
        json!({"$type": "com.atproto.managedspace.policy", "managingApp": app, "publishPolicy": publish})
    }

    /// A community labeler is held only when its community names this
    /// Prism and its policy passes `check_labeler_policy` with
    /// `managingApp` exactly this Prism's ref; anything else carrying
    /// either field is left out.
    #[test]
    fn community_labelers_fail_closed() {
        const OTHER: &str = "did:web:other.example#umbrae_app";
        let id = |c: char| format!("did:web:cairn.example:labeler:{c}{c}{c}");
        let entry = |c: char, community: Option<Value>, policy: Option<Value>| {
            let mut e = json!({"id": id(c), "kind": "labels_only", "state": "active"});
            if let Some(v) = community {
                e["community"] = v;
            }
            if let Some(v) = policy {
                e["policy"] = v;
            }
            e
        };
        let art = |app: &str| Some(json!({"app": app, "key": "art"}));
        let member = json!({"$type": "com.atproto.memberspace.policy", "publicRead": false, "publicWrite": false, "allowedApps": ["https://prism.example/client-metadata.json"], "publishPolicy": true, "publishMembers": false});
        let got = read_listed(
            &testing::json(
                200,
                &json!({"labelers": [
                    entry('a', art(OWN), Some(managed(OWN, true))),
                    entry('b', art(OWN), Some(managed(OTHER, true))),
                    entry('c', art(OTHER), Some(managed(OTHER, true))),
                    entry('d', art(OWN), Some(managed(OWN, false))),
                    entry('e', art(OWN), None),
                    entry('f', None, Some(managed(OWN, true))),
                    entry('g', art(OWN), Some(member)),
                    entry('h', Some(json!({"app": OWN, "key": "Not A Key"})), Some(managed(OWN, true))),
                    entry('i', art(OWN), Some(json!({"managingApp": OWN}))),
                    entry('j', None, None),
                ]}),
            ),
            OWN,
        )
        .expect("answer");
        let ids: Vec<(&str, bool)> = got.iter().map(|l| (l.id.as_str(), l.community)).collect();
        assert_eq!(ids, [(id('a').as_str(), true), (id('j').as_str(), false)]);
    }

    /// A public twin is listed under its labeler's public DID with
    /// `public: true`; absent or not `true` is not public; one carrying a
    /// community or a policy as well is left out.
    #[test]
    fn public_labelers() {
        const PLC: &str = "did:plc:umbraetwinpppppppppppppp";
        const WEB: &str = "did:web:mod.example";
        let hidden = "did:web:cairn.example:labeler:aaa";
        let got = read_listed(
            &testing::json(
                200,
                &json!({"labelers": [
                    {"id": PLC, "kind": "moderation", "state": "active", "public": true},
                    {"id": WEB, "kind": "moderation", "state": "retired", "public": true, "writer": "did:plc:umbraewriterwwwwwwwwwwww"},
                    {"id": hidden, "kind": "moderation", "state": "active"},
                    {"id": "did:web:cairn.example:labeler:bbb", "kind": "moderation", "state": "active", "public": false},
                    {"id": "did:web:cairn.example:labeler:ccc", "kind": "moderation", "state": "active", "public": "true"},
                    {"id": "did:plc:umbraetwinqqqqqqqqqqqqqq", "kind": "moderation", "state": "active", "public": true,
                     "community": {"app": OWN, "key": "art"}, "policy": managed(OWN, true)},
                    {"id": "did:plc:umbraetwinrrrrrrrrrrrrrr", "kind": "moderation", "state": "active", "public": true, "policy": managed(OWN, true)},
                ]}),
            ),
            OWN,
        )
        .expect("answer");
        let seen: Vec<(&str, bool, bool)> = got.iter().map(|l| (l.id.as_str(), l.public, l.community)).collect();
        assert_eq!(
            seen,
            [
                (PLC, true, false),
                (WEB, true, false),
                (hidden, false, false),
                ("did:web:cairn.example:labeler:bbb", false, false),
                ("did:web:cairn.example:labeler:ccc", false, false),
            ]
        );
        assert!(got.iter().all(|l| l.writer.is_none()), "a public labeler has no account");
    }
}
