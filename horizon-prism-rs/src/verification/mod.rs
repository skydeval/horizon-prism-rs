//! Verification badges (verification design v1): `app.bsky.graph.verification`
//! records from the verifiers this Prism trusts, kept in `verifications`
//! and shown on profile views.
//!
//! - Trusted: cairn's verifier (`tools.cairn.verification.getTrustedVerifier`
//!   on the label service, [`cairn`]) and `verification.trusted_verifiers`
//!   give the default badge; each other badge of `verification.badges`
//!   names its own verifiers. A verifier gives one badge: cairn's first,
//!   then the setting, then the badges in order.
//! - The firehose keeps a verification create or delete only from a
//!   trusted repo ([`Verification::apply_ops`]); a verifier joining the set
//!   is listed from its PDS (at most 50 000 records), one leaving it has its
//!   rows deleted ([`Verification::run`]).
//! - Off unless `[features] verification`: nothing is built then.

pub mod cairn;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::admin::settings::LiveSettings;
use crate::config::{BadgeConfig, VerificationConfig};
use crate::firehose::backfill::ListPage;
use crate::firehose::writer::{Action, RawOp};

/// The record collection.
pub const NSID: &str = "app.bsky.graph.verification";
/// The default badge's id.
pub const DEFAULT_BADGE: &str = "verified";
/// The most records one verifier's listing stores.
pub const MAX_BACKFILL: usize = 50_000;
/// How long a subject's rows are reused on the read path.
pub const CACHE_FOR: Duration = Duration::from_secs(60);
/// `verification_backfill_records_total{outcome}`.
pub const METRIC_BACKFILL: &str = "verification_backfill_records_total";
/// `verification_verifier_reads_total{outcome}`.
pub const METRIC_READS: &str = "verification_verifier_reads_total";

/// A record's checked fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub subject: String,
    pub handle: String,
    pub display_name: String,
    pub created_at: DateTime<Utc>,
}

/// A record checked against the lexicon: `subject` a DID, `handle` a
/// handle, `displayName` a string, `createdAt` a datetime.
#[must_use]
pub fn parse_record(v: &Value) -> Option<Parsed> {
    let subject = v.get("subject")?.as_str().filter(|d| proto_blue::syntax::Did::is_valid(d))?;
    let handle = v.get("handle")?.as_str().filter(|h| proto_blue::syntax::Handle::is_valid(&h.to_ascii_lowercase()))?;
    let display_name = v.get("displayName")?.as_str()?;
    let created_at = DateTime::parse_from_rfc3339(v.get("createdAt")?.as_str()?).ok()?.with_timezone(&Utc);
    Some(Parsed { subject: subject.to_string(), handle: handle.to_string(), display_name: display_name.to_string(), created_at })
}

/// One stored row, as the read path uses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub uri: String,
    pub issuer: String,
    pub subject: String,
    pub handle: String,
    pub display_name: String,
    pub created_at: DateTime<Utc>,
}

/// Whether `id` is a badge id: 1 to 32 of lowercase letters, digits, `-`.
#[must_use]
pub fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 32 && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Whether `c` is `#RRGGBB`.
#[must_use]
pub fn valid_color(c: &str) -> bool {
    c.len() == 7 && c.starts_with('#') && c[1..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// The default badge as shipped.
#[must_use]
pub fn shipped_default() -> BadgeConfig {
    BadgeConfig {
        id: DEFAULT_BADGE.to_string(),
        name: "Verified".to_string(),
        description: "Verified by this community's trusted verifiers.".to_string(),
        color: "#1D9BF0".to_string(),
        icon: String::new(),
        verifiers: Vec::new(),
    }
}

/// The badges in order: the default first (as configured, else as
/// shipped), then the others as listed.
#[must_use]
pub fn badges(list: &[BadgeConfig]) -> Vec<BadgeConfig> {
    let default = list.iter().find(|b| b.id == DEFAULT_BADGE).cloned().unwrap_or_else(shipped_default);
    std::iter::once(default).chain(list.iter().filter(|b| b.id != DEFAULT_BADGE).cloned()).collect()
}

/// Every trusted verifier with its badge: `cairn` and `trusted` give the
/// default; each other badge its own. A DID claimed twice keeps the first.
#[must_use]
pub fn trusted_map(cairn: Option<&str>, trusted: &[String], list: &[BadgeConfig]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for did in cairn.into_iter().chain(trusted.iter().map(String::as_str)) {
        out.entry(did.to_string()).or_insert_with(|| DEFAULT_BADGE.to_string());
    }
    for b in list.iter().filter(|b| b.id != DEFAULT_BADGE) {
        for did in &b.verifiers {
            out.entry(did.clone()).or_insert_with(|| b.id.clone());
        }
    }
    out
}

/// `[verification]`'s problems: DIDs, badge ids, colours, icons, the
/// default badge naming no verifiers of its own, and no verifier in two
/// badges (the badge it is already in named).
pub fn config_problems(cfg: &VerificationConfig, out: &mut Vec<String>) {
    for (i, did) in cfg.trusted_verifiers.iter().enumerate() {
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("verification.trusted_verifiers[{i}] = {did:?} is not a DID"));
        }
    }
    let mut ids = BTreeSet::new();
    let mut claimed: BTreeMap<&str, &str> = cfg.trusted_verifiers.iter().map(|d| (d.as_str(), DEFAULT_BADGE)).collect();
    for b in &cfg.badges {
        if !valid_id(&b.id) {
            out.push(format!("verification.badges: {:?} is not a badge id (1 to 32 of a-z, 0-9 and -)", b.id));
        }
        if !ids.insert(b.id.as_str()) {
            out.push(format!("verification.badges: {} is listed twice", b.id));
        }
        if b.name.trim().is_empty() || b.name.chars().count() > 64 {
            out.push(format!("verification.badges: {} needs a name of 1 to 64 characters", b.id));
        }
        if b.description.chars().count() > 300 {
            out.push(format!("verification.badges: {}'s description is over 300 characters", b.id));
        }
        if !valid_color(&b.color) {
            out.push(format!("verification.badges: {}'s colour must be #RRGGBB", b.id));
        }
        if !b.icon.is_empty() && !url::Url::parse(&b.icon).is_ok_and(|u| u.scheme() == "https") {
            out.push(format!("verification.badges: {}'s icon must be an https: URL", b.id));
        }
        if b.id == DEFAULT_BADGE && !b.verifiers.is_empty() {
            out.push("verification.badges: the default badge's verifiers are verification.trusted_verifiers".to_string());
            continue;
        }
        for did in &b.verifiers {
            if !proto_blue::syntax::Did::is_valid(did) {
                out.push(format!("verification.badges: {did:?} in {} is not a DID", b.id));
            } else if let Some(other) = claimed.get(did.as_str()).filter(|o| **o != b.id.as_str()) {
                out.push(format!("verification.badges: {did} gives the badge {other} already, so it cannot give {} too", b.id));
            } else {
                claimed.insert(did, &b.id);
            }
        }
    }
}

/// A verifier's PDS listing, a page at a time.
#[async_trait]
pub trait Lister: Send + Sync {
    /// A page of `did`'s verification records after `cursor`.
    async fn page(&self, did: &str, cursor: Option<&str>) -> Result<ListPage, String>;
}

/// [`Lister`] through the internal transport and the identity resolver.
pub struct NetLister {
    pub net: crate::net::client::NetClient,
    pub lookup: Arc<dyn crate::plural::fill::PdsLookup>,
}

#[async_trait]
impl Lister for NetLister {
    async fn page(&self, did: &str, cursor: Option<&str>) -> Result<ListPage, String> {
        let pds = self.lookup.pds(did).await.map_err(|e| format!("{e:?}"))?;
        let mut params = vec![("repo", did), ("collection", NSID), ("limit", "100")];
        if let Some(c) = cursor {
            params.push(("cursor", c));
        }
        let url = url::Url::parse_with_params(&format!("{}/xrpc/com.atproto.repo.listRecords", pds.trim_end_matches('/')), &params).map_err(|e| e.to_string())?;
        let options = crate::net::client::RequestOptions::new(crate::net::client::BodyCap::LIST_RECORDS).timeout(Duration::from_secs(20));
        let r = self.net.get(url.as_str(), &options).await.map_err(|e| e.to_string())?;
        if !r.is_success() {
            return Err(format!("listRecords: HTTP {}", r.status.as_u16()));
        }
        r.json::<ListPage>().map_err(|e| e.to_string())
    }
}

struct Inner {
    pool: PgPool,
    live: LiveSettings,
    /// cairn's verifier, from the last answer kept.
    cairn: RwLock<Option<String>>,
    /// Every trusted verifier with its badge.
    trusted: RwLock<Arc<BTreeMap<String, String>>>,
    changed: tokio::sync::Notify,
    cache: Mutex<HashMap<String, Cached>>,
}

/// A subject's rows and when they were read.
type Cached = (Instant, Arc<Vec<Row>>);

/// The feature's state. Cheap to clone.
#[derive(Clone)]
pub struct Verification {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for Verification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Verification").finish_non_exhaustive()
    }
}

impl Verification {
    /// With cairn's verifier `cairn` as kept, and the live settings.
    #[must_use]
    pub fn new(pool: PgPool, live: LiveSettings, cairn: Option<String>) -> Self {
        let v = Self {
            inner: Arc::new(Inner {
                pool,
                live,
                cairn: RwLock::new(cairn),
                trusted: RwLock::new(Arc::default()),
                changed: tokio::sync::Notify::new(),
                cache: Mutex::new(HashMap::new()),
            }),
        };
        v.recompute();
        v
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.inner.pool
    }

    /// cairn's verifier now.
    #[must_use]
    pub fn cairn_verifier(&self) -> Option<String> {
        self.inner.cairn.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Set cairn's verifier; the trusted set follows.
    pub fn set_cairn_verifier(&self, did: Option<String>) {
        *self.inner.cairn.write().unwrap_or_else(PoisonError::into_inner) = did;
        self.recompute();
    }

    /// The badges now, the default first.
    #[must_use]
    pub fn badges(&self) -> Vec<BadgeConfig> {
        badges(&self.inner.live.load().verification_badges)
    }

    /// Work the trusted set out again from cairn's verifier and the live
    /// settings; a change wakes [`Verification::run`]. Returns whether it
    /// changed.
    pub fn recompute(&self) -> bool {
        let live = self.inner.live.load();
        let cairn = self.cairn_verifier();
        let next = trusted_map(cairn.as_deref(), &live.verification_trusted, &live.verification_badges);
        let mut slot = self.inner.trusted.write().unwrap_or_else(PoisonError::into_inner);
        if **slot == next {
            return false;
        }
        *slot = Arc::new(next);
        drop(slot);
        self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.inner.changed.notify_one();
        true
    }

    /// Every trusted verifier with its badge.
    #[must_use]
    pub fn trusted(&self) -> Arc<BTreeMap<String, String>> {
        Arc::clone(&self.inner.trusted.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Whether `did` is a trusted verifier.
    #[must_use]
    pub fn is_trusted(&self, did: &str) -> bool {
        self.inner.trusted.read().unwrap_or_else(PoisonError::into_inner).contains_key(did)
    }

    /// A commit's verification ops, when `repo` is trusted: a create or
    /// update that checks is stored, one that does not is skipped, a
    /// delete deletes. Other repos cost one set lookup, only when the
    /// commit has a verification op.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn apply_ops(&self, repo: &str, ops: &[RawOp]) -> Result<(), sqlx::Error> {
        if !ops.iter().any(|o| o.collection == NSID) || !self.is_trusted(repo) {
            return Ok(());
        }
        for op in ops.iter().filter(|o| o.collection == NSID) {
            let uri = format!("at://{repo}/{NSID}/{}", op.rkey);
            match (op.action, op.record.as_ref().and_then(parse_record)) {
                (Action::Delete, _) => {
                    sqlx::query("DELETE FROM verifications WHERE uri = $1").bind(&uri).execute(&self.inner.pool).await?;
                }
                (_, Some(p)) => self.store(repo, &uri, &p).await?,
                (_, None) => metrics::counter!(METRIC_BACKFILL, "outcome" => "invalid").increment(1),
            }
        }
        self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        Ok(())
    }

    async fn store(&self, issuer: &str, uri: &str, p: &Parsed) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO verifications (uri, issuer, subject, handle, display_name, created_at) VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (uri) DO UPDATE SET subject = EXCLUDED.subject, handle = EXCLUDED.handle, display_name = EXCLUDED.display_name, created_at = EXCLUDED.created_at, indexed_at = now()",
        )
        .bind(uri)
        .bind(issuer)
        .bind(&p.subject)
        .bind(&p.handle)
        .bind(&p.display_name)
        .bind(p.created_at)
        .execute(&self.inner.pool)
        .await?;
        Ok(())
    }

    /// List `did`'s records from its PDS and store those that check, at
    /// most [`MAX_BACKFILL`]. Returns how many were stored.
    ///
    /// # Errors
    ///
    /// The listing's failure, in words.
    pub async fn backfill(&self, did: &str, lister: &dyn Lister) -> Result<usize, String> {
        let prefix = format!("at://{did}/{NSID}/");
        let (mut seen, mut stored) = (0usize, 0usize);
        let mut cursor: Option<String> = None;
        loop {
            let page = lister.page(did, cursor.as_deref()).await?;
            let empty = page.records.is_empty();
            for r in page.records {
                if seen >= MAX_BACKFILL {
                    return Ok(stored);
                }
                seen += 1;
                let rkey = r.rkey().to_string();
                match parse_record(&r.value).filter(|_| r.uri.starts_with(&prefix) && proto_blue::syntax::RecordKey::is_valid(&rkey)) {
                    Some(p) => {
                        self.store(did, &r.uri, &p).await.map_err(|e| e.to_string())?;
                        stored += 1;
                        metrics::counter!(METRIC_BACKFILL, "outcome" => "stored").increment(1);
                    }
                    None => metrics::counter!(METRIC_BACKFILL, "outcome" => "invalid").increment(1),
                }
            }
            cursor = page.cursor.filter(|c| !c.is_empty());
            if cursor.is_none() || empty {
                break;
            }
        }
        self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        Ok(stored)
    }

    /// The rows of every issuer no longer trusted, deleted. Returns how
    /// many.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn drop_untrusted(&self) -> Result<u64, sqlx::Error> {
        let trusted: Vec<String> = self.trusted().keys().cloned().collect();
        let n = sqlx::query("DELETE FROM verifications WHERE issuer <> ALL($1)").bind(&trusted).execute(&self.inner.pool).await?.rows_affected();
        if n > 0 {
            self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        }
        Ok(n)
    }

    /// One pass: rows of departed verifiers deleted, each verifier not
    /// in `done` listed (and added to it when its listing finished).
    pub async fn settle(&self, done: &mut BTreeSet<String>, lister: &dyn Lister) {
        match self.drop_untrusted().await {
            Ok(n) if n > 0 => tracing::info!(event = "verification_rows_dropped", rows = n, "a verifier left the trusted set; its records were deleted"),
            Ok(_) => {}
            Err(error) => tracing::warn!(event = "verification_drop_failed", %error, "deleting a departed verifier's records failed; retried later"),
        }
        let trusted = self.trusted();
        done.retain(|d| trusted.contains_key(d));
        for did in trusted.keys().filter(|d| !done.contains(*d)).cloned().collect::<Vec<_>>() {
            match self.backfill(&did, lister).await {
                Ok(n) => {
                    tracing::info!(event = "verification_backfilled", verifier = %did, stored = n, "a trusted verifier's records were listed");
                    done.insert(did);
                }
                Err(error) => tracing::warn!(event = "verification_backfill_failed", verifier = %did, %error, "listing a trusted verifier's records failed; retried later"),
            }
        }
    }

    /// Until aborted: settle at once, on every change of the trusted set
    /// or the live settings, and every 10 minutes (a failed listing is
    /// retried then). The verifiers already listed at the start are those
    /// with rows.
    pub async fn run(self, lister: Arc<dyn Lister>) {
        let mut done: BTreeSet<String> =
            sqlx::query_scalar::<_, String>("SELECT DISTINCT issuer FROM verifications").fetch_all(&self.inner.pool).await.unwrap_or_default().into_iter().collect();
        let mut live = self.inner.live.subscribe();
        loop {
            self.settle(&mut done, lister.as_ref()).await;
            tokio::select! {
                () = self.inner.changed.notified() => {}
                r = live.changed() => {
                    if r.is_ok() {
                        self.recompute();
                    }
                }
                () = tokio::time::sleep(Duration::from_secs(600)) => {}
            }
        }
    }

    /// The rows of `subjects`, cached for a minute.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn rows_for(&self, subjects: &[String]) -> Result<HashMap<String, Arc<Vec<Row>>>, sqlx::Error> {
        let now = Instant::now();
        let mut out = HashMap::new();
        let mut missing = Vec::new();
        {
            let cache = self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner);
            for s in subjects {
                match cache.get(s).filter(|(at, _)| now.duration_since(*at) < CACHE_FOR) {
                    Some((_, rows)) => {
                        out.insert(s.clone(), Arc::clone(rows));
                    }
                    None if !missing.contains(s) => missing.push(s.clone()),
                    None => {}
                }
            }
        }
        if missing.is_empty() {
            return Ok(out);
        }
        type R = (String, String, String, String, String, DateTime<Utc>);
        let rows: Vec<R> = sqlx::query_as("SELECT uri, issuer, subject, handle, display_name, created_at FROM verifications WHERE subject = ANY($1) ORDER BY created_at, uri")
            .bind(&missing)
            .fetch_all(&self.inner.pool)
            .await?;
        let mut by: HashMap<String, Vec<Row>> = missing.iter().map(|s| (s.clone(), Vec::new())).collect();
        for (uri, issuer, subject, handle, display_name, created_at) in rows {
            by.entry(subject.clone()).or_default().push(Row { uri, issuer, subject, handle, display_name, created_at });
        }
        let mut cache = self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.len() > 100_000 {
            cache.clear();
        }
        for (s, rows) in by {
            let rows = Arc::new(rows);
            cache.insert(s.clone(), (now, Arc::clone(&rows)));
            out.insert(s, rows);
        }
        Ok(out)
    }

    /// How many accounts hold a verification now.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn verified_accounts(&self) -> Result<i64, sqlx::Error> {
        sqlx::query_scalar("SELECT count(DISTINCT subject) FROM verifications").fetch_one(&self.inner.pool).await
    }
}

/// A deleted account's records, issued or received, for its purge.
///
/// # Errors
///
/// Database errors.
pub async fn forget(conn: &mut sqlx::PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM verifications WHERE issuer = $1 OR subject = $1").bind(did).execute(conn).await?;
    Ok(())
}

/// The `verification` and `badges` fields of one subject's view.
#[derive(Debug, Clone, PartialEq)]
pub struct Fields {
    pub verification: Value,
    pub badges: Value,
}

/// The fields for `subject`, currently `handle` and `display_name`, from
/// its `rows` (issuers already filtered to those not taken down), with
/// `trusted` the verifiers and their badges. `None` when the subject has
/// no rows and is not itself a verifier: the field is left out.
#[must_use]
pub fn fields(subject: &str, handle: Option<&str>, display_name: Option<&str>, rows: &[Row], trusted: &BTreeMap<String, String>) -> Option<Fields> {
    let is_verifier = trusted.contains_key(subject);
    let valid = |r: &Row| handle.is_some_and(|h| h.eq_ignore_ascii_case(&r.handle)) && display_name.unwrap_or_default() == r.display_name;
    let mut stock = Vec::new();
    let mut badges = Vec::new();
    for r in rows {
        let Some(badge) = trusted.get(&r.issuer) else { continue };
        let ok = valid(r);
        let at = r.created_at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        if badge == DEFAULT_BADGE {
            stock.push(json!({"issuer": r.issuer, "uri": r.uri, "isValid": ok, "createdAt": at}));
        }
        badges.push(json!({"id": badge, "issuer": r.issuer, "uri": r.uri, "isValid": ok, "createdAt": at}));
    }
    if badges.is_empty() && !is_verifier {
        return None;
    }
    let status = if stock.iter().any(|v| v["isValid"] == json!(true)) {
        "valid"
    } else if stock.is_empty() {
        "none"
    } else {
        "invalid"
    };
    Some(Fields {
        verification: json!({
            "verifications": stock,
            "verifiedStatus": status,
            "trustedVerifierStatus": if is_verifier { "valid" } else { "none" },
        }),
        badges: Value::Array(badges),
    })
}

/// `getBadges`'s answer for `list` (already in order).
#[must_use]
pub fn badges_answer(list: &[BadgeConfig]) -> Value {
    let badges: Vec<Value> = list
        .iter()
        .map(|b| {
            let mut v = json!({"id": b.id, "name": b.name, "description": b.description, "color": b.color, "default": b.id == DEFAULT_BADGE});
            if !b.icon.is_empty() {
                v["icon"] = json!(b.icon);
            }
            v
        })
        .collect();
    json!({ "badges": badges })
}

/// `app.nearhorizon.verification.getBadges`.
pub const GET_BADGES: &str = "app.nearhorizon.verification.getBadges";
/// Its `Cache-Control`: public, and short, as the badges change at once.
pub const BADGES_CACHE_CONTROL: &str = "public, max-age=300";

/// `GET /xrpc/app.nearhorizon.verification.getBadges` → `{badges}`: every
/// badge, the default first; none while the feature is off.
pub async fn get_badges(
    axum::extract::State(app): axum::extract::State<crate::xrpc::AppState>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
) -> Result<axum::response::Response, crate::xrpc::errors::XrpcError> {
    use axum::response::IntoResponse;
    crate::xrpc::auth::prepare(&app, &headers, peer, GET_BADGES, crate::xrpc::auth::Access::Opt, false).await?;
    let list = app.hydrator.verification().map(Verification::badges).unwrap_or_default();
    let mut r = axum::Json(badges_answer(&list)).into_response();
    r.headers_mut().insert(axum::http::header::CACHE_CONTROL, axum::http::HeaderValue::from_static(BADGES_CACHE_CONTROL));
    Ok(r)
}

/// The route, merged into the app by `serve`.
pub fn router(app: crate::xrpc::AppState) -> axum::Router {
    axum::Router::new().route(&crate::admin::usage::path("verification", GET_BADGES), axum::routing::get(get_badges)).with_state(app)
}

#[cfg(test)]
mod tests;
