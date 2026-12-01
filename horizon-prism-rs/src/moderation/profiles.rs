//! The moderation services' profiles and label definitions.
//!
//! - A kryphocron source's answer is its `tools.cairn.labeler.getKryphocronProfile`,
//!   read from its own origin with a service token; a public source's is
//!   the `policies` of its `app.bsky.labeler.service/self` record, stored
//!   here or read from its PDS.
//! - Each source is read when its label stream connects (at most once a
//!   minute) and every 15 minutes, one source at a time.
//! - The checked answer is kept in `worker_state` (`moderation_profile:{did}`),
//!   so a restart starts from it with no call. A kryphocron source's avatar
//!   and banner are held in memory only, and fetched again after a restart.
//! - A failed, refused or unchecked read keeps the last answer and images.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;

use super::cairn::{Call, CallError, Calls, Renamed, origin};
use super::records::RecordReader;
use super::subscriber::{LabelerDocs, Role};
use crate::kryphocron_glue::ServiceKey;

/// The `worker_state` key prefix of a kept answer.
pub const KEY_PREFIX: &str = "moderation_profile:";
/// A kryphocron service's profile.
pub const GET_KRYPHOCRON_PROFILE: &str = "tools.cairn.labeler.getKryphocronProfile";
/// One of its images.
pub const GET_KRYPHOCRON_PROFILE_BLOB: &str = "tools.cairn.labeler.getKryphocronProfileBlob";
// cutover: the old names, called when a cairn does not serve the new ones.
pub const GET_PRIVATE_PROFILE: &str = "tools.cairn.labeler.getPrivateProfile";
pub const GET_PRIVATE_PROFILE_BLOB: &str = "tools.cairn.labeler.getPrivateProfileBlob";
/// The largest image kept.
pub const MAX_IMAGE_BYTES: usize = 1_000_000;
const PROFILE_CAP: usize = 1 << 20;
const PROFILE_TIMEOUT: Duration = Duration::from_secs(5);
const IMAGE_TIMEOUT: Duration = Duration::from_secs(10);
const SERVICE_COLLECTION: &str = "app.bsky.labeler.service";

/// `moderation_profile_polls_total{src, role, outcome}`.
pub const METRIC_POLLS: &str = "moderation_profile_polls_total";
/// `moderation_profile_invalid_total{src, part}`: parts of an answer left
/// out, and images not kept.
pub const METRIC_INVALID: &str = "moderation_profile_invalid_total";
/// `moderation_profile_age_seconds{src, role}`: since the last read that
/// returned an answer.
pub const METRIC_AGE: &str = "moderation_profile_age_seconds";
/// `moderation_profile_definitions{src, role}`: the kept definitions.
pub const METRIC_DEFINITIONS: &str = "moderation_profile_definitions";

/// The `worker_state` key of `did`'s kept answer.
#[must_use]
pub fn key(did: &str) -> String {
    format!("{KEY_PREFIX}{did}")
}

/// How a read ended.
pub mod outcome {
    pub const OK: &str = "ok";
    pub const UNCHANGED: &str = "unchanged";
    pub const REFUSED: &str = "refused";
    pub const NOT_SERVED: &str = "not_served";
    pub const NOT_FOUND: &str = "not_found";
    pub const NO_ENDPOINT: &str = "no_endpoint";
    pub const INVALID: &str = "invalid";
    pub const FAILED: &str = "failed";
}

/// One source's kept answer and its last read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Kept {
    pub role: Role,
    /// The checked answer; `None` until a read returned one.
    #[serde(default)]
    pub answer: Option<Value>,
    /// The CIDv1 raw SHA-256 of the answer's canonical JSON.
    #[serde(default)]
    pub cid: Option<String>,
    #[serde(default)]
    pub fetched_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub checked_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub outcome: String,
    #[serde(default)]
    pub failing_since: Option<DateTime<Utc>>,
}

impl Kept {
    fn empty(role: Role) -> Self {
        Self { role, answer: None, cid: None, fetched_at: None, checked_at: None, outcome: String::new(), failing_since: None }
    }

    /// The answer's `policies.labelValues`, in order.
    #[must_use]
    pub fn label_values(&self) -> Vec<String> {
        self.answer
            .as_ref()
            .and_then(|a| a["policies"]["labelValues"].as_array())
            .map(|v| v.iter().filter_map(Value::as_str).map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// The definition of `val`, when the answer has one.
    #[must_use]
    pub fn definition(&self, val: &str) -> Option<&Value> {
        self.answer.as_ref()?["policies"]["labelValueDefinitions"].as_array()?.iter().find(|d| d["identifier"] == val)
    }

    /// How many definitions are kept.
    #[must_use]
    pub fn definitions(&self) -> usize {
        self.answer.as_ref().and_then(|a| a["policies"]["labelValueDefinitions"].as_array()).map_or(0, Vec::len)
    }

    /// A kryphocron source's `displayName`.
    #[must_use]
    pub fn display_name(&self) -> Option<&str> {
        self.answer.as_ref()?.get("displayName")?.as_str()
    }

    fn image_cid(&self, which: &str) -> Option<&str> {
        self.answer.as_ref()?.get(which)?.get("cid")?.as_str()
    }

    /// Whether the last read ended well.
    #[must_use]
    pub fn read_ok(&self) -> bool {
        self.outcome == outcome::OK || self.outcome == outcome::UNCHANGED
    }
}

/// A label value's name and description from a definition: the `en`
/// locale's, else the first one's.
#[must_use]
pub fn locale(definition: &Value) -> Option<(String, String)> {
    let locales = definition.get("locales")?.as_array()?;
    let l = locales.iter().find(|l| l["lang"] == "en").or_else(|| locales.first())?;
    Some((l["name"].as_str()?.to_string(), l["description"].as_str().unwrap_or_default().to_string()))
}

/// What a twin's labeler view is built from.
#[derive(Debug, Clone, PartialEq)]
pub struct TwinEntry {
    pub did: String,
    pub answer: Value,
    pub cid: String,
    /// The avatar's CID, while its bytes are held.
    pub avatar: Option<String>,
}

/// A stored service record and its `indexed_at`.
type StoredRecord = (Vec<u8>, DateTime<Utc>);

type Images = HashMap<(String, String), (String, Arc<[u8]>)>;

/// Every source's kept answer and held images. Cheap to clone.
#[derive(Clone, Default)]
pub struct Profiles {
    kept: Arc<RwLock<BTreeMap<String, Kept>>>,
    images: Arc<RwLock<Images>>,
    /// The configured sources, in config order.
    sources: Arc<Vec<(String, Role)>>,
    started: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for Profiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profiles").field("sources", &self.sources).finish_non_exhaustive()
    }
}

impl Profiles {
    /// Empty, for `sources` (tests and a start with nothing kept).
    #[must_use]
    pub fn new(sources: &[(String, Role)]) -> Self {
        Self { sources: Arc::new(sources.to_vec()), started: Some(Utc::now()), ..Self::default() }
    }

    /// The configured sources, in config order.
    #[must_use]
    pub fn sources(&self) -> &[(String, Role)] {
        &self.sources
    }

    /// When this process started reading.
    #[must_use]
    pub fn started(&self) -> Option<DateTime<Utc>> {
        self.started
    }

    #[must_use]
    pub fn get(&self, did: &str) -> Option<Kept> {
        self.kept.read().unwrap_or_else(PoisonError::into_inner).get(did).cloned()
    }

    /// The kept answers of the configured sources, in config order.
    #[must_use]
    pub fn in_order(&self) -> Vec<(String, Role, Option<Kept>)> {
        let kept = self.kept.read().unwrap_or_else(PoisonError::into_inner);
        self.sources.iter().map(|(d, r)| (d.clone(), *r, kept.get(d).cloned())).collect()
    }

    /// Whether any source has a kept answer.
    #[must_use]
    pub fn any_answer(&self) -> bool {
        self.kept.read().unwrap_or_else(PoisonError::into_inner).values().any(|k| k.answer.is_some())
    }

    /// A held image of `did`: its type and bytes.
    #[must_use]
    pub fn image(&self, did: &str, cid: &str) -> Option<(String, Arc<[u8]>)> {
        self.images.read().unwrap_or_else(PoisonError::into_inner).get(&(did.to_string(), cid.to_string())).cloned()
    }

    /// The kryphocron sources with a kept answer.
    #[must_use]
    pub fn twins(&self) -> Vec<TwinEntry> {
        let kept = self.kept.read().unwrap_or_else(PoisonError::into_inner);
        let images = self.images.read().unwrap_or_else(PoisonError::into_inner);
        kept.iter()
            .filter(|(_, k)| k.role == Role::Kryphocron)
            .filter_map(|(did, k)| {
                let answer = k.answer.clone()?;
                let avatar = k.image_cid("avatar").filter(|c| images.contains_key(&(did.clone(), (*c).to_string()))).map(str::to_string);
                Some(TwinEntry { did: did.clone(), answer, cid: k.cid.clone().unwrap_or_default(), avatar })
            })
            .collect()
    }

    fn set(&self, did: &str, kept: Kept) {
        self.kept.write().unwrap_or_else(PoisonError::into_inner).insert(did.to_string(), kept);
    }

    fn hold(&self, did: &str, cid: &str, mime: &str, bytes: Vec<u8>) {
        self.images.write().unwrap_or_else(PoisonError::into_inner).insert((did.to_string(), cid.to_string()), (mime.to_string(), Arc::from(bytes)));
    }

    /// Drop `did`'s images other than `keep`.
    fn drop_images_except(&self, did: &str, keep: &[&str]) {
        self.images.write().unwrap_or_else(PoisonError::into_inner).retain(|(d, c), _| d != did || keep.contains(&c.as_str()));
    }

    /// Set a kept answer directly (tests).
    #[cfg(test)]
    pub fn set_for_tests(&self, did: &str, kept: Kept) {
        self.set(did, kept);
    }

    /// Hold an image directly (tests).
    #[cfg(test)]
    pub fn hold_for_tests(&self, did: &str, cid: &str, mime: &str, bytes: Vec<u8>) {
        self.hold(did, cid, mime, bytes);
    }
}

/// At the start: delete the kept answers of DIDs no longer configured, and
/// those kept under another role than the DID's configured one, then load
/// the rest.
///
/// # Errors
///
/// Database errors.
pub async fn start(pool: &PgPool, sources: &[(String, Role)]) -> Result<Profiles, sqlx::Error> {
    let rows: Vec<(String, Value)> = sqlx::query_as("SELECT key, value FROM worker_state WHERE left(key, 19) = 'moderation_profile:'").fetch_all(pool).await?;
    let mut keep = Vec::new();
    let mut loaded = BTreeMap::new();
    for (k, value) in rows {
        let did = &k[KEY_PREFIX.len()..];
        let Some((_, role)) = sources.iter().find(|(d, _)| d == did) else { continue };
        if let Ok(kept) = serde_json::from_value::<Kept>(value)
            && kept.role == *role
        {
            keep.push(k.clone());
            loaded.insert(did.to_string(), kept);
        }
    }
    sqlx::query("DELETE FROM worker_state WHERE left(key, 19) = 'moderation_profile:' AND NOT (key = ANY($1))").bind(&keep).execute(pool).await?;
    let profiles = Profiles::new(sources);
    *profiles.kept.write().unwrap_or_else(PoisonError::into_inner) = loaded;
    Ok(profiles)
}

/// The kept answers in `worker_state`, read now (the executor's check,
/// which may run in another process than the poller).
///
/// # Errors
///
/// Database errors.
pub async fn read_kept(pool: &PgPool) -> Result<Vec<(String, Kept)>, sqlx::Error> {
    let rows: Vec<(String, Value)> = sqlx::query_as("SELECT key, value FROM worker_state WHERE left(key, 19) = 'moderation_profile:'").fetch_all(pool).await?;
    Ok(rows.into_iter().filter_map(|(k, v)| Some((k[KEY_PREFIX.len()..].to_string(), serde_json::from_value(v).ok()?))).collect())
}

/// Whether `v` is a valid label value: at most 128 bytes, lowercase letters
/// and hyphens, with an optional leading `!`.
#[must_use]
pub fn valid_label_value(v: &str) -> bool {
    let rest = v.strip_prefix('!').unwrap_or(v);
    v.len() <= 128 && !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
}

/// Whether `s` is a CIDv1 raw SHA-256 in base32, as an image's is.
#[must_use]
pub fn raw_cid(s: &str) -> bool {
    s.len() == 59
        && s.starts_with("bafkrei")
        && proto_blue::lex_data::Cid::from_str_multibase(s).is_ok_and(|c| c.to_string_base32() == s)
}

/// The CID of an image's bytes.
#[must_use]
pub fn bytes_cid(bytes: &[u8]) -> String {
    proto_blue::lex_data::Cid::for_raw(bytes).to_string_base32()
}

/// `v` with every object's keys sorted.
fn canonical(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            Value::Object(keys.into_iter().map(|k| (k.clone(), canonical(&m[k]))).collect())
        }
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

/// The CID of an answer: of its canonical JSON.
#[must_use]
pub fn answer_cid(answer: &Value) -> String {
    bytes_cid(canonical(answer).to_string().as_bytes())
}

fn sniff(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("image/webp")
    } else {
        None
    }
}

fn invalid(src: &str, part: &'static str) {
    metrics::counter!(METRIC_INVALID, "src" => src.to_string(), "part" => part).increment(1);
}

fn text_within(v: Option<&Value>, bytes: usize, graphemes: usize) -> Option<Option<String>> {
    match v {
        None | Some(Value::Null) => Some(None),
        Some(Value::String(s)) if s.len() <= bytes && proto_blue::common::strings::grapheme_len(s) <= graphemes => Some(Some(s.clone())),
        Some(_) => None,
    }
}

fn image_ref(v: &Value) -> Option<Value> {
    let cid = v.get("cid")?.as_str().filter(|c| raw_cid(c))?;
    let mime = v.get("mimeType")?.as_str().filter(|m| matches!(*m, "image/png" | "image/jpeg" | "image/webp"))?;
    let size = v.get("size")?.as_u64().filter(|s| (1..=MAX_IMAGE_BYTES as u64).contains(s))?;
    Some(json!({"cid": cid, "mimeType": mime, "size": size}))
}

fn one_of(v: Option<&Value>, allowed: &[&str]) -> Option<String> {
    v?.as_str().filter(|s| allowed.contains(s)).map(str::to_string)
}

fn definition(v: &Value) -> Option<Value> {
    let identifier = v.get("identifier")?.as_str().filter(|i| i.len() <= 100 && !i.is_empty() && i.bytes().all(|b| b.is_ascii_lowercase() || b == b'-'))?;
    let severity = one_of(v.get("severity"), &["inform", "alert", "none"])?;
    let blurs = one_of(v.get("blurs"), &["content", "media", "none"])?;
    let mut out = Map::new();
    out.insert("identifier".into(), identifier.into());
    out.insert("severity".into(), severity.into());
    out.insert("blurs".into(), blurs.into());
    match v.get("defaultSetting") {
        None | Some(Value::Null) => {}
        d => {
            out.insert("defaultSetting".into(), one_of(d, &["ignore", "warn", "hide"])?.into());
        }
    }
    match v.get("adultOnly") {
        None | Some(Value::Null) => {}
        Some(Value::Bool(b)) => {
            out.insert("adultOnly".into(), (*b).into());
        }
        Some(_) => return None,
    }
    let locales = v.get("locales")?.as_array()?;
    let mut checked = Vec::with_capacity(locales.len());
    for l in locales {
        let (Some(lang), Some(name), Some(description)) = (l.get("lang").and_then(Value::as_str), l.get("name").and_then(Value::as_str), l.get("description").and_then(Value::as_str)) else {
            return None;
        };
        checked.push(json!({"lang": lang, "name": name, "description": description}));
    }
    out.insert("locales".into(), Value::Array(checked));
    Some(Value::Object(out))
}

/// `policies` checked: bad entries left out and counted; `None` when it is
/// not an object.
fn policies(src: &str, v: &Value) -> Option<Value> {
    let m = v.as_object()?;
    let mut values = Vec::new();
    for item in m.get("labelValues").and_then(Value::as_array).into_iter().flatten().take(1000) {
        match item.as_str().filter(|s| valid_label_value(s)) {
            Some(s) => values.push(Value::from(s)),
            None => invalid(src, "labelValue"),
        }
    }
    let mut defs = Vec::new();
    for item in m.get("labelValueDefinitions").and_then(Value::as_array).into_iter().flatten().take(1000) {
        match definition(item) {
            Some(d) => defs.push(d),
            None => invalid(src, "definition"),
        }
    }
    Some(json!({"labelValues": values, "labelValueDefinitions": defs}))
}

/// A kryphocron source's answer checked: `None` when it is not this
/// source's or has no `policies`; a bad part is left out and counted.
#[must_use]
pub fn check_answer(src: &str, raw: &Value, now: DateTime<Utc>) -> Option<Value> {
    if raw.get("did").and_then(Value::as_str) != Some(src) {
        return None;
    }
    let policies = policies(src, raw.get("policies")?)?;
    let mut out = Map::new();
    match text_within(raw.get("displayName"), 640, 64) {
        Some(Some(s)) => {
            out.insert("displayName".into(), s.into());
        }
        Some(None) => {}
        None => invalid(src, "displayName"),
    }
    match text_within(raw.get("description"), 2560, 256) {
        Some(Some(s)) => {
            out.insert("description".into(), s.into());
        }
        Some(None) => {}
        None => invalid(src, "description"),
    }
    for which in ["avatar", "banner"] {
        match raw.get(which) {
            None | Some(Value::Null) => {}
            Some(v) => match image_ref(v) {
                Some(r) => {
                    out.insert(which.into(), r);
                }
                None => invalid(src, if which == "avatar" { "avatar" } else { "banner" }),
            },
        }
    }
    out.insert("policies".into(), policies);
    let indexed_at = raw
        .get("indexedAt")
        .and_then(Value::as_str)
        .filter(|t| DateTime::parse_from_rfc3339(t).is_ok())
        .map_or_else(|| now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true), str::to_string);
    out.insert("indexedAt".into(), indexed_at.into());
    Some(Value::Object(out))
}

/// What one read returned.
enum Read {
    /// A checked answer.
    Answer(Value),
    /// No answer, with the outcome's word.
    Not(&'static str),
}

/// The pauses of the poller.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub every: Duration,
    /// A connect within this of the last read reads nothing.
    pub connect_gap: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self { every: Duration::from_secs(15 * 60), connect_gap: Duration::from_secs(60) }
    }
}

/// The poller of every configured source.
pub struct Poller {
    pool: PgPool,
    profiles: Profiles,
    docs: Arc<dyn LabelerDocs>,
    calls: Arc<dyn Calls>,
    key: ServiceKey,
    records: Arc<dyn RecordReader>,
    timing: Timing,
    /// Per source: when it was last read, and when it is next due.
    last: HashMap<String, Instant>,
    due: HashMap<String, Instant>,
    // cutover: which sources answer only the old names.
    renamed: Renamed,
}

impl Poller {
    #[must_use]
    pub fn new(pool: PgPool, profiles: Profiles, docs: Arc<dyn LabelerDocs>, calls: Arc<dyn Calls>, key: ServiceKey, records: Arc<dyn RecordReader>) -> Self {
        Self { pool, profiles, docs, calls, key, records, timing: Timing::default(), last: HashMap::new(), due: HashMap::new(), renamed: Renamed::default() }
    }

    #[must_use]
    pub fn with_timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    fn jittered(&self) -> Duration {
        self.timing.every.mul_f64(0.9 + rand::random::<f64>() * 0.2)
    }

    fn role(&self, did: &str) -> Option<Role> {
        self.profiles.sources.iter().find(|(d, _)| d == did).map(|(_, r)| *r)
    }

    /// `did`'s stream connected at `now`: read it, unless it was read in
    /// the last minute. Returns whether it was read.
    pub async fn connected(&mut self, did: &str, now: Instant) -> bool {
        let Some(role) = self.role(did) else { return false };
        if self.last.get(did).is_some_and(|t| now.saturating_duration_since(*t) < self.timing.connect_gap) {
            return false;
        }
        self.poll_at(did, role, now).await;
        true
    }

    /// Read every source whose timer is due at `now`; each source's first
    /// timer runs from the first tick. Returns the DIDs read.
    pub async fn tick(&mut self, now: Instant) -> Vec<String> {
        let mut read = Vec::new();
        let sources: Vec<(String, Role)> = self.profiles.sources.iter().cloned().collect();
        for (did, role) in sources {
            let due = match self.due.get(&did) {
                Some(d) => *d,
                None => {
                    let first = now + self.jittered();
                    self.due.insert(did.clone(), first);
                    first
                }
            };
            if now >= due {
                self.poll_at(&did, role, now).await;
                read.push(did);
            }
        }
        read
    }

    async fn poll_at(&mut self, did: &str, role: Role, now: Instant) {
        self.last.insert(did.to_string(), now);
        let next = now + self.jittered();
        self.due.insert(did.to_string(), next);
        self.poll(did, role).await;
    }

    /// The earliest timer, or 15 minutes from now before the first tick.
    fn next_due(&self) -> Instant {
        self.due.values().min().copied().unwrap_or_else(|| Instant::now() + self.timing.every)
    }

    /// Read until aborted: on each connect the sources' streams report,
    /// and on the timers.
    pub async fn run(mut self, mut connected: UnboundedReceiver<String>) {
        // Every timer set from the start, none due yet.
        let _ = self.tick(Instant::now()).await;
        loop {
            let wake = self.next_due();
            tokio::select! {
                got = connected.recv() => match got {
                    Some(did) => {
                        self.connected(&did, Instant::now()).await;
                    }
                    None => {
                        tokio::time::sleep_until(wake).await;
                        let _ = self.tick(Instant::now()).await;
                    }
                },
                () = tokio::time::sleep_until(wake) => {
                    let _ = self.tick(Instant::now()).await;
                }
            }
        }
    }

    /// Read one source now and keep what it says. Returns the outcome.
    pub async fn poll(&self, did: &str, role: Role) -> &'static str {
        let now = Utc::now();
        let read = match role {
            Role::Kryphocron => self.read_kryphocron(did, now).await,
            Role::Public => self.read_public(did, now).await,
        };
        let before = self.profiles.get(did).unwrap_or_else(|| Kept::empty(role));
        let mut kept = before.clone();
        kept.role = role;
        kept.checked_at = Some(now);
        let word = match read {
            Read::Answer(answer) => {
                kept.fetched_at = Some(now);
                // A public record read from its PDS carries the read's
                // time, so only its policies tell a change.
                let same = before.answer.as_ref().is_some_and(|b| *b == answer || (role == Role::Public && b["policies"] == answer["policies"]));
                if same {
                    outcome::UNCHANGED
                } else {
                    kept.cid = Some(answer_cid(&answer));
                    kept.answer = Some(answer);
                    outcome::OK
                }
            }
            Read::Not(word) => word,
        };
        kept.outcome = word.to_string();
        if word == outcome::OK || word == outcome::UNCHANGED {
            kept.failing_since = None;
        } else if kept.failing_since.is_none() {
            kept.failing_since = Some(now);
        }
        if role == Role::Kryphocron && kept.answer.is_some() {
            self.fetch_images(did, &kept).await;
        }
        // `ok` then `unchanged` is no change to keep.
        let word_of = |k: &Kept| if k.read_ok() { outcome::OK.to_string() } else { k.outcome.clone() };
        let moved = Kept { checked_at: None, fetched_at: None, outcome: word_of(&kept), ..kept.clone() } != Kept { checked_at: None, fetched_at: None, outcome: word_of(&before), ..before.clone() }
            || before.checked_at.is_none_or(|t| now - t >= TimeDelta::hours(1));
        if moved
            && let Err(error) = save(&self.pool, did, &kept).await
        {
            tracing::warn!(event = "moderation_profile_save_failed", src = %did, %error, "keeping a moderation service's profile failed");
        }
        metrics::counter!(METRIC_POLLS, "src" => did.to_string(), "role" => role.as_str(), "outcome" => word).increment(1);
        if let Some(at) = kept.fetched_at {
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!(METRIC_AGE, "src" => did.to_string(), "role" => role.as_str()).set((now - at).num_seconds() as f64);
        }
        #[allow(clippy::cast_precision_loss)]
        metrics::gauge!(METRIC_DEFINITIONS, "src" => did.to_string(), "role" => role.as_str()).set(kept.definitions() as f64);
        self.profiles.set(did, kept);
        word
    }

    async fn base(&self, did: &str) -> Result<String, &'static str> {
        let doc = self.docs.doc(did, false).await;
        origin(doc.as_ref().and_then(|d| d.endpoint.as_deref())).map_err(|_| outcome::NO_ENDPOINT)
    }

    async fn read_kryphocron(&self, did: &str, now: DateTime<Utc>) -> Read {
        let base = match self.base(did).await {
            Ok(b) => b,
            Err(word) => return Read::Not(word),
        };
        let make = |m: &'static str| Call::get(&self.key, did, &base, m, &[], PROFILE_TIMEOUT, PROFILE_CAP);
        // cutover: the new name, else the old.
        match self.renamed.call(self.calls.as_ref(), &base, GET_KRYPHOCRON_PROFILE, GET_PRIVATE_PROFILE, make).await {
            Ok(a) if a.status == 200 => {
                let Ok(raw) = serde_json::from_slice::<Value>(&a.body) else { return Read::Not(outcome::INVALID) };
                match check_answer(did, &raw, now) {
                    Some(answer) => Read::Answer(answer),
                    None => Read::Not(outcome::INVALID),
                }
            }
            Ok(a) if a.status == 401 || a.status == 403 => Read::Not(outcome::REFUSED),
            Ok(a) if a.status == 404 => Read::Not(outcome::NOT_SERVED),
            Ok(_) | Err(CallError::Timeout | CallError::Failed(_)) => Read::Not(outcome::FAILED),
            Err(CallError::TooLarge) => Read::Not(outcome::INVALID),
        }
    }

    /// The avatar and banner the kept answer names and Prism does not hold;
    /// the images it no longer names are dropped.
    async fn fetch_images(&self, did: &str, kept: &Kept) {
        let named: Vec<(&str, Value)> = ["avatar", "banner"]
            .into_iter()
            .filter_map(|w| kept.answer.as_ref().and_then(|a| a.get(w)).cloned().map(|v| (w, v)))
            .collect();
        let cids: Vec<&str> = named.iter().filter_map(|(_, v)| v["cid"].as_str()).collect();
        self.profiles.drop_images_except(did, &cids);
        let wanted: Vec<&(&str, Value)> = named.iter().filter(|(_, v)| v["cid"].as_str().is_some_and(|c| self.profiles.image(did, c).is_none())).collect();
        if wanted.is_empty() {
            return;
        }
        let Ok(base) = self.base(did).await else { return };
        for (_, v) in wanted {
            let (Some(cid), Some(mime), Some(size)) = (v["cid"].as_str(), v["mimeType"].as_str(), v["size"].as_u64()) else { continue };
            let make = |m: &'static str| Call::get(&self.key, did, &base, m, &[("cid", cid)], IMAGE_TIMEOUT, PROFILE_CAP);
            // cutover: the new name, else the old.
            let bytes = match self.renamed.call(self.calls.as_ref(), &base, GET_KRYPHOCRON_PROFILE_BLOB, GET_PRIVATE_PROFILE_BLOB, make).await {
                Ok(a) if a.status == 200 => a.body,
                _ => continue,
            };
            let good = bytes.len() <= MAX_IMAGE_BYTES && bytes.len() as u64 == size && bytes_cid(&bytes) == cid && sniff(&bytes) == Some(mime);
            if good {
                self.profiles.hold(did, cid, mime, bytes);
            } else {
                invalid(did, "image");
            }
        }
    }

    async fn read_public(&self, did: &str, now: DateTime<Utc>) -> Read {
        let stored: Result<Option<StoredRecord>, sqlx::Error> = sqlx::query_as(
            "SELECT s.record, s.indexed_at FROM labeler_services s JOIN dids d ON d.id = s.author WHERE d.did = $1",
        )
        .bind(did)
        .fetch_optional(&self.pool)
        .await;
        let (value, indexed_at) = match stored {
            Ok(Some((record, at))) => match crate::db::records::decode_value(&self.pool, &record).await {
                Ok(v) => (v, at),
                Err(_) => return Read::Not(outcome::FAILED),
            },
            Ok(None) => match self.records.record(did, SERVICE_COLLECTION, "self").await {
                Ok(Some(r)) => (r.value, now),
                Ok(None) => return Read::Not(outcome::NOT_FOUND),
                Err(_) => return Read::Not(outcome::FAILED),
            },
            Err(_) => return Read::Not(outcome::FAILED),
        };
        match value.get("policies").and_then(|p| policies(did, p)) {
            Some(p) => Read::Answer(json!({"policies": p, "indexedAt": indexed_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)})),
            None => Read::Not(outcome::INVALID),
        }
    }
}

async fn save(pool: &PgPool, did: &str, kept: &Kept) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
    )
    .bind(key(did))
    .bind(sqlx::types::Json(kept))
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
