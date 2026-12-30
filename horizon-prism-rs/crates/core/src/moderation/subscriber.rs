//! The label subscriber: one task per label source, reading the source's
//! `com.atproto.label.subscribeLabels` stream into `external_labels`. The
//! moderation services in `moderation.services` (role [`Role::Public`]) and
//! `moderation.kryphocron_services` ([`Role::Kryphocron`]) are its sources.
//!
//! - A source's role decides which subjects it may label ([`Role::takes`]):
//!   a kryphocron source only kryphocron records (`tools.kryphocron.*`
//!   collections), a public source everything else. A label for a subject
//!   its role does not take is dropped and counted as `misrouted`. A
//!   kryphocron source's connection carries a fresh service token.
//! - The stream position and the replay state ([`Stored`]) are kept in
//!   `worker_state`, written in the same transaction as the labels they
//!   cover, so a restart resumes from the last commit. With nothing stored
//!   the stream is read from cursor 0: a label issued before Prism
//!   subscribed still applies.
//! - Labels are written in batches of up to 500, or after 1 s.
//! - Every label is checked against the source's `#atproto_label` key,
//!   re-read once on a failure. One that still fails is stored unverified:
//!   it never applies and never replaces a verified row's content. A label
//!   from another `src`, or whose subject names no account or record, is
//!   dropped and counted.
//! - Each connection starts catching up. While it does, the takedown
//!   subjects of its batches are collected, not handed on; at the tip they
//!   are handed on together ([`Reconcile`]). The tip is a frame whose newest
//!   label is under 5 minutes old; in a replay after the source's sequence
//!   restarted, a frame at or past the highest sequence it had sent before;
//!   or silence ([`Subscriber::silence_tip`]): 30 s with no `#labels` frame,
//!   counted from the later of the task's last one and this connection's
//!   open, or from the open when the stored cursor is above 0 and none has
//!   come yet; 2 minutes from the open on a first read (cursor 0) that has
//!   had none; never for a replay that has committed nothing (stored cursor
//!   0). The collected subjects outlive a reconnect.
//! - `FutureCursor` (the source's sequence restarted behind Prism's cursor)
//!   starts a new generation from cursor 0. At its tip the source's rows of
//!   older generations, those it did not issue again, are dropped, in the
//!   transaction that ends the replay. They apply until then.
//! - A frame over 1 MiB, or whose labels do not decode, is skipped and
//!   counted, the cursor moving past it. A frame that does not decode at
//!   all leaves the source stuck at its cursor: it reconnects on its backoff
//!   and skips nothing.
//! - Reconnects back off from 1 s, doubling to 60 s, with 20% jitter. The
//!   endpoint is read again from the source's document after 3 failures in
//!   a row.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use proto_blue::lex_data::LexValue;
use proto_blue::ws::{Frame, WebSocketConnector, WebSocketTransport, WsFrame};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::refract::labels::{LabelerDoc, Labelers, verify_lex};

/// `moderation_labels_dropped_total{src, reason}`: labels never stored
/// (`src`, `subject`, `misrouted`, `decode`, `oversize`).
pub const METRIC_DROPPED: &str = "moderation_labels_dropped_total";
/// `moderation_labels_at_head{src, role}`: 1 while the source is at its
/// stream's head, 0 while it is behind.
pub const METRIC_AT_HEAD: &str = "moderation_labels_at_head";
/// `moderation_labels_rejected_total{src, reason}`: labels stored
/// unverified (`signature`).
pub const METRIC_REJECTED: &str = "moderation_labels_rejected_total";
/// `moderation_labels_lag_seconds{src}`: the age of the newest label of the
/// last batch.
pub const METRIC_LAG: &str = "moderation_labels_lag_seconds";
/// `moderation_labels_endpoint_refused_total{src, reason}`: a source whose
/// document names no usable `https` endpoint.
pub const METRIC_REFUSED: &str = "moderation_labels_endpoint_refused_total";

/// The label stream's method.
pub const SUBSCRIBE_LABELS: &str = "com.atproto.label.subscribeLabels";

/// The `worker_state` key of a source's [`Stored`] state.
#[must_use]
pub fn state_key(src: &str) -> String {
    format!("moderation_label_cursor:{src}")
}

/// Which list a source comes from, and so what it may label.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// `moderation.services`: accounts and public records.
    #[default]
    Public,
    /// `moderation.kryphocron_services`: kryphocron records only.
    Kryphocron,
}

impl Role {
    /// The name stored in `moderation_sources.role`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Kryphocron => "kryphocron",
        }
    }

    /// A stored name read back.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "public" => Some(Self::Public),
            "kryphocron" => Some(Self::Kryphocron),
            _ => None,
        }
    }

    /// Whether a source of this role may label `uri`. The SQL form is
    /// [`crate::moderation::sources::BOUND_ROLE`].
    #[must_use]
    pub fn takes(self, uri: &str) -> bool {
        (kryphocron_subject(uri) || super::hidden_subject(uri)) == (self == Self::Kryphocron)
    }
}

/// Whether a label's subject is a kryphocron record: an at-URI whose
/// collection starts with `tools.kryphocron.`.
#[must_use]
pub fn kryphocron_subject(uri: &str) -> bool {
    uri.strip_prefix("at://").and_then(|rest| rest.split('/').nth(1)).is_some_and(|collection| collection.starts_with("tools.kryphocron."))
}

/// A source's stream position and replay state, kept beside each other.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Stored {
    /// The `seq` of the last frame committed.
    pub cursor: i64,
    /// How many times the source's sequence has restarted behind Prism's
    /// cursor, as far as Prism has seen.
    pub generation: i32,
    /// A replay after a restart has not reached its tip yet.
    pub replaying: bool,
    /// The highest `seq` the source had sent before its restart.
    pub replay_high_seq: i64,
    /// The role the state was read under. A start that finds another role
    /// configured replays the stream ([`adopt_roles`]).
    pub role: Role,
}

/// The pauses and limits of a subscription.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// Labels per batch.
    pub batch_labels: usize,
    /// How long a batch may wait for more labels.
    pub batch_wait: Duration,
    /// A frame whose newest label is younger than this is the tip.
    pub tip_age: Duration,
    /// This long with no `#labels` frame, since the later of the task's
    /// last one and the connection's open, is the tip.
    pub idle: Duration,
    /// On a first read (cursor 0, not replaying) with no frame yet, this
    /// long from the connection's open is the tip.
    pub first_idle: Duration,
    /// How often a quiet connection is pinged.
    pub ping: Duration,
    /// A connection that has heard nothing for this long is dropped.
    pub silent: Duration,
    pub backoff_first: Duration,
    pub backoff_max: Duration,
    /// A frame larger than this is skipped and counted.
    pub max_frame: usize,
    /// The endpoint is read again after this many failures in a row.
    pub resolve_after: u32,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            batch_labels: 500,
            batch_wait: Duration::from_secs(1),
            tip_age: Duration::from_secs(300),
            idle: Duration::from_secs(30),
            first_idle: Duration::from_secs(120),
            ping: Duration::from_secs(20),
            silent: Duration::from_secs(60),
            backoff_first: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            max_frame: 1 << 20,
            resolve_after: 3,
        }
    }
}

/// A labeler's key and endpoint, from its DID document.
#[async_trait]
pub trait LabelerDocs: Send + Sync {
    /// The document, from the cache or, with `fresh`, read again.
    async fn doc(&self, did: &str, fresh: bool) -> Option<LabelerDoc>;
}

#[async_trait]
impl LabelerDocs for Labelers {
    async fn doc(&self, did: &str, fresh: bool) -> Option<LabelerDoc> {
        Labelers::doc(self, did, fresh).await
    }
}

/// What runs with the takedown subjects of a committed batch, or of a tip.
#[async_trait]
pub trait Reconcile: Send + Sync {
    async fn reconcile(&self, src: &str, subjects: Vec<String>);
}

/// Takedowns hide and refuse through the gate, which reads the stored
/// labels; nothing else runs with their subjects.
pub struct HideOnly;

#[async_trait]
impl Reconcile for HideOnly {
    async fn reconcile(&self, _src: &str, _subjects: Vec<String>) {}
}

/// How a source's subscription stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Connection {
    /// Not connected since the start.
    Starting,
    /// Connected and reading up to the stream's head.
    CatchingUp,
    /// Connected, at the head.
    Connected,
    /// Disconnected, trying again.
    Reconnecting,
    /// A frame at this cursor does not decode.
    Stuck { cursor: i64 },
    /// Its document names no usable endpoint.
    NoEndpoint { reason: String },
}

/// One source's figures since the start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceStatus {
    pub did: String,
    pub role: Role,
    pub connection: Connection,
    /// Since when it has not been connected; `None` while it is.
    pub disconnected_since: Option<DateTime<Utc>>,
    /// Since when it has not been at its stream's head; `None` while it is.
    pub behind_since: Option<DateTime<Utc>>,
    /// The `seq` of the last committed frame.
    pub last_seq: Option<i64>,
    /// The age of the newest label of the last batch, in seconds.
    pub lag_secs: Option<i64>,
    /// Labels never stored, the misrouted ones included.
    pub dropped: u64,
    /// Labels dropped for a subject its role does not take.
    pub misrouted: u64,
    pub last_misrouted_at: Option<DateTime<Utc>>,
    /// Labels stored unverified.
    pub rejected: u64,
    pub last_rejected_at: Option<DateTime<Utc>>,
    /// Why the last connect failed (an HTTP status, never the request);
    /// cleared on a connect.
    pub last_error: Option<String>,
    pub generation: i32,
    pub replaying: bool,
}

impl SourceStatus {
    /// Not connected yet.
    #[must_use]
    pub fn new(did: &str, role: Role) -> Self {
        let now = Utc::now();
        Self {
            did: did.to_string(),
            role,
            connection: Connection::Starting,
            disconnected_since: Some(now),
            behind_since: Some(now),
            last_seq: None,
            lag_secs: None,
            dropped: 0,
            misrouted: 0,
            last_misrouted_at: None,
            rejected: 0,
            last_rejected_at: None,
            last_error: None,
            generation: 0,
            replaying: false,
        }
    }
}

/// Every source's status, for the admin pages. Cheap to clone.
#[derive(Debug, Clone, Default)]
pub struct Statuses(Arc<Mutex<BTreeMap<String, SourceStatus>>>);

impl Statuses {
    /// A status for each of `sources`, not connected yet.
    #[must_use]
    pub fn new(sources: &[(String, Role)]) -> Self {
        Self(Arc::new(Mutex::new(sources.iter().map(|(d, r)| (d.clone(), SourceStatus::new(d, *r))).collect())))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, SourceStatus>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Every source, by DID.
    #[must_use]
    pub fn all(&self) -> Vec<SourceStatus> {
        self.lock().values().cloned().collect()
    }

    #[must_use]
    pub fn get(&self, did: &str) -> Option<SourceStatus> {
        self.lock().get(did).cloned()
    }

    /// Change one source's status (tests).
    #[cfg(any(test, feature = "testing"))]
    pub fn set_for_tests(&self, did: &str, f: impl FnOnce(&mut SourceStatus)) {
        self.update(did, f);
    }

    fn update(&self, did: &str, f: impl FnOnce(&mut SourceStatus)) {
        let mut all = self.lock();
        f(all.entry(did.to_string()).or_insert_with(|| SourceStatus::new(did, Role::Public)));
    }
}

/// One label as a stream frame carries it.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamLabel {
    pub src: String,
    pub uri: String,
    /// `''` when the label names no CID.
    pub cid: String,
    pub val: String,
    pub neg: bool,
    pub cts: DateTime<Utc>,
    pub exp: Option<DateTime<Utc>>,
    pub sig: Option<Vec<u8>>,
    /// The label as decoded, for its signature check.
    pub raw: LexValue,
}

impl StreamLabel {
    /// Read a decoded label; `None` when a field is missing or of the wrong
    /// kind.
    #[must_use]
    pub fn parse(v: &LexValue) -> Option<Self> {
        let m = v.as_map()?;
        let text = |k: &str| -> Option<String> {
            match m.get(k) {
                Some(LexValue::String(s)) => Some(s.clone()),
                _ => None,
            }
        };
        let time = |k: &str| text(k).and_then(|t| DateTime::parse_from_rfc3339(&t).ok()).map(|t| t.with_timezone(&Utc));
        let neg = match m.get("neg") {
            None | Some(LexValue::Null) => false,
            Some(LexValue::Bool(b)) => *b,
            Some(_) => return None,
        };
        let sig = match m.get("sig") {
            Some(LexValue::Bytes(b)) => Some(b.clone()),
            _ => None,
        };
        let exp = match m.get("exp") {
            None | Some(LexValue::Null) => None,
            Some(_) => Some(time("exp")?),
        };
        let cid = match m.get("cid") {
            None | Some(LexValue::Null) => String::new(),
            Some(_) => text("cid")?,
        };
        // A hidden post's old-form subject is kept as the new form, so a
        // later negation in either form meets the same row; the signature
        // is checked over `raw`, as published.
        let uri = crate::private_contract::uri::accept_owned(text("uri")?);
        Some(Self { src: text("src")?, uri, cid, val: text("val")?, neg, cts: time("cts")?, exp, sig, raw: v.clone() })
    }
}

/// Whether a label's subject can name an account or a record: a DID, or an
/// at-URI of a DID, a collection and a record key.
#[must_use]
pub fn subject_ok(uri: &str) -> bool {
    use proto_blue::syntax::{Did, Nsid, RecordKey};

    // A hidden post, whether or not Umbrae runs: its twin's label is kept.
    if super::hidden_subject(uri) {
        return true;
    }

    if uri.starts_with("did:") {
        return Did::is_valid(uri);
    }
    let Some(rest) = uri.strip_prefix("at://") else {
        return false;
    };
    let mut parts = rest.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(did), Some(collection), Some(rkey), None) => Did::is_valid(did) && Nsid::is_valid(collection) && RecordKey::is_valid(rkey),
        _ => false,
    }
}

/// The stream URL of a labeler's `endpoint` from `cursor`. Only an `https`
/// endpoint is used.
///
/// # Errors
///
/// Why the endpoint cannot be used: `no_endpoint`, `endpoint` or
/// `not_https`.
pub fn stream_url(endpoint: Option<&str>, cursor: i64) -> Result<String, &'static str> {
    let endpoint = endpoint.ok_or("no_endpoint")?;
    let url = url::Url::parse(endpoint).map_err(|_| "endpoint")?;
    if url.scheme() != "https" {
        return Err("not_https");
    }
    let host = url.host_str().filter(|h| !h.is_empty()).ok_or("endpoint")?;
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    Ok(format!("wss://{host}{port}/xrpc/{SUBSCRIBE_LABELS}?cursor={cursor}"))
}

/// A source's stored state; with none, cursor 0 and the generation of its
/// newest rows, so a replay's labels are never refused as older.
///
/// # Errors
///
/// Database errors.
pub async fn load_state(pool: &PgPool, src: &str) -> Result<Stored, sqlx::Error> {
    let value: Option<serde_json::Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(state_key(src)).fetch_optional(pool).await?;
    if let Some(stored) = value.and_then(|v| serde_json::from_value::<Stored>(v).ok()) {
        return Ok(stored);
    }
    let generation: i32 = sqlx::query_scalar("SELECT COALESCE(max(generation), 0) FROM external_labels WHERE src = $1").bind(src).fetch_one(pool).await?;
    Ok(Stored { generation, ..Stored::default() })
}

async fn save_state(conn: &mut PgConnection, src: &str, stored: &Stored) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
    )
    .bind(state_key(src))
    .bind(sqlx::types::Json(stored))
    .execute(conn)
    .await?;
    Ok(())
}

/// The state a source moving to `role` starts from: a new generation
/// replayed from 0 that ends no earlier than the highest `seq` already
/// read, or, for a state that has read nothing, only the new role.
#[must_use]
pub fn moved(stored: Stored, role: Role) -> Stored {
    if stored.cursor == 0 && !stored.replaying {
        return Stored { role, ..stored };
    }
    let replay_high_seq = if stored.replaying { stored.cursor.max(stored.replay_high_seq) } else { stored.cursor };
    Stored { cursor: 0, generation: stored.generation + 1, replaying: true, replay_high_seq, role }
}

/// At the start, before the startup reconcile: each configured source whose
/// stored role differs from its configured one starts over under the new
/// role ([`moved`]). Under the old role, the labels the new one takes were
/// dropped and never stored, so only a replay reads them; at its tip the
/// old role's rows are dropped. Written in one transaction.
///
/// # Errors
///
/// Database errors; the start stops, since the move would otherwise be
/// lost.
pub async fn adopt_roles(pool: &PgPool, sources: &[(String, Role)]) -> Result<(), sqlx::Error> {
    let mut changes = Vec::new();
    for (src, role) in sources {
        let stored = load_state(pool, src).await?;
        if stored.role != *role {
            changes.push((src, stored, moved(stored, *role)));
        }
    }
    if changes.is_empty() {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    for (src, _, next) in &changes {
        save_state(&mut tx, src, next).await?;
    }
    tx.commit().await?;
    for (src, before, next) in changes {
        tracing::warn!(
            event = "moderation_labels_role_moved",
            src = %src,
            from = before.role.as_str(),
            to = next.role.as_str(),
            replaying = next.replaying,
            "a moderation service moved between the lists; its stream is read again from the start"
        );
    }
    Ok(())
}

/// One label's row: the newest by `(generation, seq)` wins, and an
/// unverified label moves a verified row's position but keeps its content.
const UPSERT_SQL: &str = "INSERT INTO external_labels AS t (src, uri, cid, val, neg, cts, exp, sig, verified, seq, generation, received_at) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now()) \
     ON CONFLICT (src, uri, cid, val) DO UPDATE SET \
       generation = EXCLUDED.generation, seq = EXCLUDED.seq, received_at = now(), \
       neg = CASE WHEN t.verified AND NOT EXCLUDED.verified THEN t.neg ELSE EXCLUDED.neg END, \
       cts = CASE WHEN t.verified AND NOT EXCLUDED.verified THEN t.cts ELSE EXCLUDED.cts END, \
       exp = CASE WHEN t.verified AND NOT EXCLUDED.verified THEN t.exp ELSE EXCLUDED.exp END, \
       sig = CASE WHEN t.verified AND NOT EXCLUDED.verified THEN t.sig ELSE EXCLUDED.sig END, \
       verified = t.verified OR EXCLUDED.verified \
     WHERE (t.generation, t.seq) <= (EXCLUDED.generation, EXCLUDED.seq)";

/// Store one label of the frame `seq` in `generation`.
///
/// # Errors
///
/// Database errors.
pub async fn upsert(conn: &mut PgConnection, label: &StreamLabel, verified: bool, seq: i64, generation: i32) -> Result<(), sqlx::Error> {
    sqlx::query(UPSERT_SQL)
        .bind(&label.src)
        .bind(&label.uri)
        .bind(&label.cid)
        .bind(&label.val)
        .bind(label.neg)
        .bind(label.cts)
        .bind(label.exp)
        .bind(label.sig.as_deref())
        .bind(verified)
        .bind(seq)
        .bind(generation)
        .execute(conn)
        .await?;
    Ok(())
}

/// What one frame holds.
enum Read {
    Labels {
        seq: i64,
        labels: Vec<StreamLabel>,
        /// Labels of the frame that are not kept: not decoded, or in a frame
        /// too large.
        skipped: u64,
        oversize: bool,
    },
    Info(String),
    Error(String),
    Other,
    /// Not a frame, or a `#labels` frame with no `seq`.
    Undecodable,
}

fn read_frame(bytes: &[u8], max: usize) -> Read {
    let Ok(frame) = Frame::decode(bytes) else {
        return Read::Undecodable;
    };
    let message = match frame {
        Frame::Error(e) => return Read::Error(e.error),
        Frame::Message(m) => m,
    };
    match message.r#type.as_deref() {
        Some("#labels") => {
            let Some(body) = message.body.as_map() else {
                return Read::Undecodable;
            };
            let Some(LexValue::Integer(seq)) = body.get("seq") else {
                return Read::Undecodable;
            };
            let Some(LexValue::Array(items)) = body.get("labels") else {
                return Read::Labels { seq: *seq, labels: Vec::new(), skipped: 1, oversize: false };
            };
            let count = u64::try_from(items.len()).unwrap_or(u64::MAX).max(1);
            if bytes.len() > max {
                return Read::Labels { seq: *seq, labels: Vec::new(), skipped: count, oversize: true };
            }
            let labels: Vec<StreamLabel> = items.iter().filter_map(StreamLabel::parse).collect();
            let skipped = u64::try_from(items.len() - labels.len()).unwrap_or(u64::MAX);
            Read::Labels { seq: *seq, labels, skipped, oversize: false }
        }
        Some("#info") => {
            let name = message.body.as_map().and_then(|m| m.get("name")).and_then(LexValue::as_str).unwrap_or_default().to_string();
            Read::Info(name)
        }
        _ => Read::Other,
    }
}

/// Labels read and not yet committed.
#[derive(Default)]
struct Batch {
    /// The last frame's `seq`: the cursor once committed.
    seq: Option<i64>,
    labels: Vec<(i64, StreamLabel)>,
    dropped: BTreeMap<&'static str, u64>,
    started: Option<Instant>,
}

/// What a task keeps across its connections.
struct Task {
    stored: Stored,
    /// Takedown subjects of the batches committed while catching up.
    collected: BTreeSet<String>,
    /// When the task last received a `#labels` frame of this generation, on
    /// any connection.
    last_frame: Option<Instant>,
    catching_up: bool,
    doc: Option<LabelerDoc>,
    /// Failures in a row.
    failures: u32,
    /// The highest `seq` received in this generation.
    highest: i64,
}

/// How a connection ended.
enum End {
    /// Connect again at once (a new generation).
    Again,
    /// Closed, dropped or refused; `framed` when it had read a frame.
    Lost { framed: bool },
    /// A frame did not decode.
    Stuck,
}

/// One source's subscription.
#[derive(Clone)]
pub struct Subscriber {
    pool: PgPool,
    src: String,
    role: Role,
    docs: Arc<dyn LabelerDocs>,
    connector: Arc<dyn WebSocketConnector>,
    reconcile: Arc<dyn Reconcile>,
    statuses: Statuses,
    timing: Timing,
    /// Takedown subjects handed over at the start, for the tip of the
    /// replay the source was in when Prism stopped.
    collected: Vec<String>,
    /// Told the source's DID after each successful connect.
    connected: Vec<tokio::sync::mpsc::UnboundedSender<String>>,
}

impl Subscriber {
    /// A public source (`moderation.services`): its connection carries no
    /// token.
    #[must_use]
    pub fn new(pool: PgPool, src: &str, docs: Arc<dyn LabelerDocs>, connector: Arc<dyn WebSocketConnector>, reconcile: Arc<dyn Reconcile>, statuses: Statuses) -> Self {
        Self { pool, src: src.to_string(), role: Role::Public, docs, connector, reconcile, statuses, timing: Timing::default(), collected: Vec::new(), connected: Vec::new() }
    }

    /// A kryphocron source (`moderation.kryphocron_services`): every
    /// connect carries a fresh service token for `src`, minted with `key`.
    /// This is the only way to build one outside tests, so the role never
    /// meets a connection without a token.
    #[must_use]
    pub fn kryphocron(
        pool: PgPool,
        src: &str,
        docs: Arc<dyn LabelerDocs>,
        inner: Arc<super::connector::GuardedConnector>,
        key: crate::kryphocron_glue::ServiceKey,
        reconcile: Arc<dyn Reconcile>,
        statuses: Statuses,
    ) -> Self {
        let connector: Arc<dyn WebSocketConnector> = Arc::new(super::connector::AuthedConnector::new(inner, key, src));
        Self { role: Role::Kryphocron, ..Self::new(pool, src, docs, connector, reconcile, statuses) }
    }

    /// Set the role over a stub connector (tests).
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn with_role_for_tests(mut self, role: Role) -> Self {
        self.role = role;
        self
    }

    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// Start with `subjects` collected, as if caught up to: the startup
    /// reconcile leaves to this source's tip what only its replay wants.
    #[must_use]
    pub fn with_collected(mut self, subjects: Vec<String>) -> Self {
        self.collected = subjects;
        self
    }

    /// Send the source's DID to `tx` after each successful connect (one
    /// more receiver each call).
    #[must_use]
    pub fn with_connected(mut self, tx: tokio::sync::mpsc::UnboundedSender<String>) -> Self {
        self.connected.push(tx);
        self
    }

    #[must_use]
    pub fn with_timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    /// Run the subscription until aborted.
    #[must_use]
    pub fn spawn(self) -> JoinHandle<()> {
        tokio::spawn(self.run())
    }

    /// The pause before the attempt after `failures` failures in a row.
    #[must_use]
    pub fn backoff(&self, failures: u32) -> Duration {
        let doubled = self.timing.backoff_first.saturating_mul(1u32 << failures.saturating_sub(1).min(16));
        doubled.min(self.timing.backoff_max).mul_f64(0.8 + rand::random::<f64>() * 0.4)
    }

    fn status(&self, f: impl FnOnce(&mut SourceStatus)) {
        self.statuses.update(&self.src, f);
    }

    fn disconnected(&self) {
        self.status(|s| {
            if !matches!(s.connection, Connection::Stuck { .. }) {
                s.connection = Connection::Reconnecting;
            }
            s.disconnected_since.get_or_insert_with(Utc::now);
        });
        self.behind();
    }

    /// Not at the stream's head: since when is kept from the first time.
    fn behind(&self) {
        self.status(|s| {
            s.behind_since.get_or_insert_with(Utc::now);
        });
        metrics::gauge!(METRIC_AT_HEAD, "src" => self.src.clone(), "role" => self.role.as_str()).set(0.0);
    }

    /// Read the stream until aborted.
    pub async fn run(self) {
        let mut stored = loop {
            match load_state(&self.pool, &self.src).await {
                Ok(s) => break s,
                Err(error) => {
                    tracing::warn!(event = "moderation_labels_state_failed", src = %self.src, %error, "reading the label stream's state failed");
                    tokio::time::sleep(self.timing.backoff_max).await;
                }
            }
        };
        // A move between the lists was handled at the start; with no
        // stored state this is the role the first commit writes.
        stored.role = self.role;
        self.behind();
        self.status(|s| {
            s.generation = stored.generation;
            s.replaying = stored.replaying;
        });
        let collected: BTreeSet<String> = self.collected.iter().cloned().collect();
        let mut task = Task { stored, collected, last_frame: None, catching_up: true, doc: None, failures: 0, highest: 0 };
        loop {
            if task.doc.is_none() || (task.failures > 0 && task.failures.is_multiple_of(self.timing.resolve_after.max(1))) {
                let fresh = task.doc.is_some();
                if let Some(doc) = self.docs.doc(&self.src, fresh).await {
                    task.doc = Some(doc);
                }
            }
            let url = match stream_url(task.doc.as_ref().and_then(|d| d.endpoint.as_deref()), task.stored.cursor) {
                Ok(url) => url,
                Err(reason) => {
                    metrics::counter!(METRIC_REFUSED, "src" => self.src.clone(), "reason" => reason).increment(1);
                    self.status(|s| {
                        s.connection = Connection::NoEndpoint { reason: reason.to_string() };
                        s.disconnected_since.get_or_insert_with(Utc::now);
                    });
                    task.failures += 1;
                    tokio::time::sleep(self.backoff(task.failures)).await;
                    continue;
                }
            };
            let mut transport = match self.connector.connect(&url).await {
                Ok(t) => t,
                Err(error) => {
                    tracing::warn!(event = "moderation_labels_connect_failed", src = %self.src, %error, "connecting to the label stream failed");
                    let why = match &error {
                        proto_blue::ws::WsError::Transport(text) => text.clone(),
                        other => other.to_string(),
                    };
                    self.status(|s| s.last_error = Some(why));
                    self.disconnected();
                    task.failures += 1;
                    tokio::time::sleep(self.backoff(task.failures)).await;
                    continue;
                }
            };
            task.catching_up = true;
            self.behind();
            self.status(|s| {
                if !matches!(s.connection, Connection::Stuck { .. }) {
                    s.connection = Connection::CatchingUp;
                }
                s.disconnected_since = None;
                s.last_error = None;
            });
            for tx in &self.connected {
                let _ = tx.send(self.src.clone());
            }
            let end = self.session(transport.as_mut(), &mut task).await;
            let _ = transport.close().await;
            match end {
                End::Again => {
                    task.failures = 0;
                    continue;
                }
                End::Lost { framed } => {
                    if framed {
                        task.failures = 0;
                    }
                }
                End::Stuck => {}
            }
            self.disconnected();
            task.failures += 1;
            tokio::time::sleep(self.backoff(task.failures)).await;
        }
    }

    /// When silence on this connection, opened at `open`, is the tip; `None`
    /// when it never is. The stored cursor decides before any frame: only a
    /// committed `#labels` frame moves it, so a replay at stored cursor 0
    /// has committed nothing of its generation and does not end by silence,
    /// while one above 0 has (perhaps in an earlier process).
    fn silence_tip(&self, task: &Task, open: Instant) -> Option<Instant> {
        let t = self.timing;
        if !task.catching_up || (task.stored.replaying && task.stored.cursor == 0) {
            return None;
        }
        Some(match task.last_frame {
            Some(last) => last.max(open) + t.idle,
            None if task.stored.cursor > 0 => open + t.idle,
            None => open + t.first_idle,
        })
    }

    /// Read one connection until it ends.
    async fn session(&self, transport: &mut dyn WebSocketTransport, task: &mut Task) -> End {
        let t = self.timing;
        let mut batch = Batch::default();
        let open = Instant::now();
        let mut heard = open;
        let mut pinged = heard;
        let mut framed = false;
        loop {
            let mut wake = (heard + t.silent).min(pinged + t.ping);
            if let Some(started) = batch.started {
                wake = wake.min(started + t.batch_wait);
            }
            if let Some(tip) = self.silence_tip(task, open) {
                wake = wake.min(tip);
            }
            let got = tokio::time::timeout_at(wake, transport.recv()).await;
            let now = Instant::now();
            match got {
                Err(_) => {
                    if batch.started.is_some_and(|s| now >= s + t.batch_wait) && self.flush(task, &mut batch).await.is_err() {
                        return End::Lost { framed };
                    }
                    if self.silence_tip(task, open).is_some_and(|tip| now >= tip) && self.tip(task, &mut batch).await.is_err() {
                        return End::Lost { framed };
                    }
                    if now >= heard + t.silent {
                        let _ = self.flush(task, &mut batch).await;
                        return End::Lost { framed };
                    }
                    if now >= pinged + t.ping {
                        pinged = now;
                        if transport.send(WsFrame::Ping(Vec::new())).await.is_err() {
                            let _ = self.flush(task, &mut batch).await;
                            return End::Lost { framed };
                        }
                    }
                }
                Ok(Ok(Some(WsFrame::Binary(bytes)))) => {
                    heard = now;
                    framed = true;
                    if let Some(end) = self.frame(&bytes, task, &mut batch).await {
                        return end;
                    }
                }
                Ok(Ok(Some(WsFrame::Close { .. }) | None) | Err(_)) => {
                    let _ = self.flush(task, &mut batch).await;
                    return End::Lost { framed };
                }
                Ok(Ok(Some(_))) => heard = now,
            }
        }
    }

    /// Take one frame; `Some` when the connection ends with it.
    async fn frame(&self, bytes: &[u8], task: &mut Task, batch: &mut Batch) -> Option<End> {
        match read_frame(bytes, self.timing.max_frame) {
            Read::Undecodable => {
                if self.flush(task, batch).await.is_err() {
                    return Some(End::Lost { framed: true });
                }
                let cursor = task.stored.cursor;
                tracing::error!(event = "moderation_labels_stuck", src = %self.src, cursor, "a label frame does not decode; the stream waits at this cursor");
                self.status(|s| s.connection = Connection::Stuck { cursor });
                Some(End::Stuck)
            }
            Read::Error(name) => {
                if self.flush(task, batch).await.is_err() {
                    return Some(End::Lost { framed: true });
                }
                match name.as_str() {
                    "FutureCursor" => match self.future_cursor(task).await {
                        Ok(()) => Some(End::Again),
                        Err(_) => Some(End::Lost { framed: true }),
                    },
                    _ => {
                        tracing::warn!(event = "moderation_labels_stream_error", src = %self.src, error = %name, "the label stream sent an error");
                        Some(End::Lost { framed: true })
                    }
                }
            }
            Read::Info(name) => {
                tracing::info!(event = "moderation_labels_info", src = %self.src, %name, "the label stream sent a notice");
                None
            }
            Read::Other => None,
            Read::Labels { seq, labels, skipped, oversize } => {
                task.last_frame = Some(Instant::now());
                let catching_up = task.catching_up;
                self.status(|s| {
                    if matches!(s.connection, Connection::Stuck { .. }) {
                        s.connection = if catching_up { Connection::CatchingUp } else { Connection::Connected };
                    }
                });
                task.highest = task.highest.max(seq);
                let age = chrono::TimeDelta::from_std(self.timing.tip_age).unwrap_or(chrono::TimeDelta::MAX);
                let recent = labels.iter().map(|l| l.cts).max().is_some_and(|newest| Utc::now() - newest <= age);
                let tip = task.catching_up && (recent || (task.stored.replaying && seq >= task.stored.replay_high_seq));
                if skipped > 0 {
                    *batch.dropped.entry(if oversize { "oversize" } else { "decode" }).or_default() += skipped;
                }
                batch.seq = Some(seq);
                batch.started.get_or_insert_with(Instant::now);
                batch.labels.extend(labels.into_iter().map(|l| (seq, l)));
                if (batch.labels.len() >= self.timing.batch_labels || tip) && self.flush(task, batch).await.is_err() {
                    return Some(End::Lost { framed: true });
                }
                if tip && self.tip(task, batch).await.is_err() {
                    return Some(End::Lost { framed: true });
                }
                None
            }
        }
    }

    /// Commit `batch` with the cursor past it, then hand on its takedown
    /// subjects, or collect them while catching up.
    async fn flush(&self, task: &mut Task, batch: &mut Batch) -> Result<(), sqlx::Error> {
        let Some(seq) = batch.seq else {
            return Ok(());
        };
        let Batch { labels, mut dropped, .. } = std::mem::take(batch);
        let mut checked: Vec<(i64, StreamLabel, bool)> = Vec::with_capacity(labels.len());
        let mut refreshed = false;
        for (at, label) in labels {
            if label.src != self.src {
                *dropped.entry("src").or_default() += 1;
                continue;
            }
            if !subject_ok(&label.uri) {
                *dropped.entry("subject").or_default() += 1;
                continue;
            }
            // Before the signature: a misrouted label is never stored, so
            // its signature decides nothing and triggers no key re-read.
            if !self.role.takes(&label.uri) {
                *dropped.entry("misrouted").or_default() += 1;
                continue;
            }
            let key = |task: &Task| task.doc.as_ref().and_then(|d| d.key.clone());
            let mut ok = key(task).is_some_and(|k| verify_lex(&label.raw, &k));
            if !ok && !refreshed {
                refreshed = true;
                if let Some(doc) = self.docs.doc(&self.src, true).await {
                    task.doc = Some(doc);
                }
                ok = key(task).is_some_and(|k| verify_lex(&label.raw, &k));
            }
            checked.push((at, label, ok));
        }
        let next = Stored { cursor: seq, ..task.stored };
        let mut tx = self.pool.begin().await?;
        for (at, label, ok) in &checked {
            upsert(&mut tx, label, *ok, *at, task.stored.generation).await?;
        }
        save_state(&mut tx, &self.src, &next).await?;
        tx.commit().await?;
        task.stored = next;

        let rejected = u64::try_from(checked.iter().filter(|c| !c.2).count()).unwrap_or(u64::MAX);
        for (reason, n) in &dropped {
            metrics::counter!(METRIC_DROPPED, "src" => self.src.clone(), "reason" => *reason).increment(*n);
        }
        if rejected > 0 {
            metrics::counter!(METRIC_REJECTED, "src" => self.src.clone(), "reason" => "signature").increment(rejected);
        }
        let lag = checked.iter().map(|c| c.1.cts).max().map(|newest| (Utc::now() - newest).num_seconds().max(0));
        if let Some(lag) = lag {
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!(METRIC_LAG, "src" => self.src.clone()).set(lag as f64);
        }
        let dropped_n: u64 = dropped.values().sum();
        let misrouted = dropped.get("misrouted").copied().unwrap_or(0);
        if misrouted > 0 {
            tracing::warn!(event = "moderation_labels_misrouted", src = %self.src, role = self.role.as_str(), misrouted, "labels for subjects this service's list does not take were dropped");
        }
        self.status(|s| {
            s.last_seq = Some(seq);
            s.dropped += dropped_n;
            s.misrouted += misrouted;
            if misrouted > 0 {
                s.last_misrouted_at = Some(Utc::now());
            }
            s.rejected += rejected;
            if rejected > 0 {
                s.last_rejected_at = Some(Utc::now());
            }
            if lag.is_some() {
                s.lag_secs = lag;
            }
        });
        let subjects: BTreeSet<String> = checked.into_iter().filter(|c| c.1.val == "!takedown").map(|c| c.1.uri).collect();
        if task.catching_up {
            task.collected.extend(subjects);
        } else if !subjects.is_empty() {
            self.reconcile.reconcile(&self.src, subjects.into_iter().collect()).await;
        }
        Ok(())
    }

    /// The tip: commit what is read, end a replay (its older rows dropped
    /// and its state cleared in one transaction), then hand on the subjects
    /// collected while catching up and those of the dropped rows.
    async fn tip(&self, task: &mut Task, batch: &mut Batch) -> Result<(), sqlx::Error> {
        self.flush(task, batch).await?;
        let mut subjects = task.collected.clone();
        if task.stored.replaying {
            let next = Stored { replaying: false, ..task.stored };
            let mut tx = self.pool.begin().await?;
            let dropped: Vec<(String, String)> = sqlx::query_as("DELETE FROM external_labels WHERE src = $1 AND generation < $2 RETURNING uri, val")
                .bind(&self.src)
                .bind(task.stored.generation)
                .fetch_all(&mut *tx)
                .await?;
            save_state(&mut tx, &self.src, &next).await?;
            tx.commit().await?;
            task.stored = next;
            tracing::info!(event = "moderation_labels_replayed", src = %self.src, generation = next.generation, dropped = dropped.len(), "a label replay reached its tip");
            subjects.extend(dropped.into_iter().filter(|(_, val)| val == "!takedown").map(|(uri, _)| uri));
        }
        task.catching_up = false;
        self.status(|s| {
            if !matches!(s.connection, Connection::Stuck { .. }) {
                s.connection = Connection::Connected;
            }
            s.replaying = false;
            s.behind_since = None;
        });
        metrics::gauge!(METRIC_AT_HEAD, "src" => self.src.clone(), "role" => self.role.as_str()).set(1.0);
        if !subjects.is_empty() {
            self.reconcile.reconcile(&self.src, subjects.into_iter().collect()).await;
        }
        task.collected.clear();
        Ok(())
    }

    /// The source's sequence restarted behind the cursor: a new generation,
    /// replayed from 0, its state written in one transaction.
    async fn future_cursor(&self, task: &mut Task) -> Result<(), sqlx::Error> {
        let high = task.highest.max(task.stored.cursor);
        let replay_high_seq = if task.stored.replaying { task.stored.replay_high_seq.max(high) } else { high };
        let next = Stored { cursor: 0, generation: task.stored.generation + 1, replaying: true, replay_high_seq, ..task.stored };
        let mut tx = self.pool.begin().await?;
        save_state(&mut tx, &self.src, &next).await?;
        tx.commit().await?;
        tracing::warn!(
            event = "moderation_labels_future_cursor",
            src = %self.src,
            generation = next.generation,
            replay_high_seq,
            "the label stream restarted behind the stored cursor; replaying from 0"
        );
        task.stored = next;
        task.highest = 0;
        task.catching_up = true;
        // A frame of the older generation says nothing about this one: the
        // replay ends by silence only after a frame of its own.
        task.last_frame = None;
        self.behind();
        self.status(|s| {
            s.generation = next.generation;
            s.replaying = true;
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests;
