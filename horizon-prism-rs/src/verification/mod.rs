//! Verification badges (verification design v1, §2b): stock
//! `app.bsky.graph.verification` and `app.nearhorizon.verification.badge`
//! records from the verifiers this Prism trusts, kept raw in
//! `verifications` and resolved to this Prism's badges on profile views.
//!
//! - Trusted: cairn's verifier (`tools.cairn.verification.getTrustedVerifier`
//!   on the label service, [`cairn`]), always `own` with stock records as
//!   the default badge, and each line of `verification.trusted_verifiers`
//!   (`own` or `foreign`, what its stock records count as, and a foreign
//!   verifier's badge ids mapped to ours). cairn's wins over a line for the
//!   same DID.
//! - Resolution happens at read time ([`Trust::resolve`]), so a mapping
//!   change needs no re-indexing.
//! - The firehose keeps a create or delete of either collection only from
//!   a trusted repo ([`Verification::apply_ops`]); a verifier joining the
//!   set is listed from its PDS (at most 50 000 records), one leaving it
//!   has its rows deleted ([`Verification::run`]).
//! - The live switch `verification.enabled`, off by default, gates every
//!   use: while off, no fields, no badges, no indexing, no listing (rows
//!   stay). Turning it on, or starting with it on, lists every trusted
//!   verifier again, and each listing deletes that verifier's rows its
//!   repo no longer holds.

pub mod cairn;
pub mod designs;
pub mod images;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::admin::settings::LiveSettings;
use crate::config::{BadgeConfig, TrustedVerifier, VerificationConfig, VerifierKind};
use crate::firehose::backfill::ListPage;
use crate::firehose::writer::{Action, RawOp};

/// The stock record collection.
pub const NSID: &str = "app.bsky.graph.verification";
/// The badge record collection.
pub const BADGE_NSID: &str = "app.nearhorizon.verification.badge";
/// Both collections, the stock first.
pub const COLLECTIONS: [&str; 2] = [NSID, BADGE_NSID];
/// The default badge's id.
pub const DEFAULT_BADGE: &str = "verified";
/// The longest `badge` a badge record may name.
pub const MAX_RECORD_BADGE: usize = 64;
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
    /// A badge record's `badge`; `None` for a stock record.
    pub badge: Option<String>,
    pub handle: String,
    pub display_name: String,
    pub created_at: DateTime<Utc>,
}

/// Whether `id` may be a badge record's `badge`: 1 to 64 bytes, no
/// whitespace, `|`, `,` or `=` (so a mapping line can name it).
#[must_use]
pub fn valid_record_badge(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_RECORD_BADGE && !id.chars().any(|c| c.is_whitespace() || matches!(c, '|' | ',' | '='))
}

/// A record of `collection` checked against its lexicon: `subject` a DID,
/// `handle` a handle, `displayName` a string, `createdAt` a datetime, and
/// for a badge record `badge` (see [`valid_record_badge`]).
#[must_use]
pub fn parse_record(collection: &str, v: &Value) -> Option<Parsed> {
    let badge = match collection {
        NSID => None,
        BADGE_NSID => Some(v.get("badge")?.as_str().filter(|b| valid_record_badge(b))?.to_string()),
        _ => return None,
    };
    let subject = v.get("subject")?.as_str().filter(|d| proto_blue::syntax::Did::is_valid(d))?;
    let handle = v.get("handle")?.as_str().filter(|h| proto_blue::syntax::Handle::is_valid(&h.to_ascii_lowercase()))?;
    let display_name = v.get("displayName")?.as_str()?;
    let created_at = DateTime::parse_from_rfc3339(v.get("createdAt")?.as_str()?).ok()?.with_timezone(&Utc);
    Some(Parsed { subject: subject.to_string(), badge, handle: handle.to_string(), display_name: display_name.to_string(), created_at })
}

/// One stored row, as the read path uses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub uri: String,
    pub issuer: String,
    pub subject: String,
    /// The badge record's raw `badge`; `None` for a stock record.
    pub badge: Option<String>,
    pub handle: String,
    pub display_name: String,
    pub created_at: DateTime<Utc>,
}

/// Whether `id` is a badge id (badge design v1 §4): as a badge record's
/// `badge`, 1 to 64 bytes without whitespace, `|`, `,` or `=`.
#[must_use]
pub fn valid_id(id: &str) -> bool {
    valid_record_badge(id)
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
        order: 0,
        design: Some(designs::shipped_design("#1D9BF0")),
    }
}

/// The badges in order: the default first (as configured, else as
/// shipped), then the others as listed.
#[must_use]
pub fn badges(list: &[BadgeConfig]) -> Vec<BadgeConfig> {
    let default = list.iter().find(|b| b.id == DEFAULT_BADGE).cloned().unwrap_or_else(shipped_default);
    std::iter::once(default).chain(list.iter().filter(|b| b.id != DEFAULT_BADGE).cloned()).collect()
}

/// Who is trusted, and how each one's records resolve to this Prism's
/// badges.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Trust {
    /// Every trusted verifier by DID.
    pub verifiers: BTreeMap<String, TrustedVerifier>,
    /// This Prism's badge ids.
    pub ids: BTreeSet<String>,
}

impl Trust {
    /// From cairn's verifier (always `own`, stock as the default badge,
    /// winning over a line for its DID), the setting's lines (a DID listed
    /// twice keeps the first) and the badges.
    #[must_use]
    pub fn new(cairn: Option<&str>, lines: &[TrustedVerifier], list: &[BadgeConfig]) -> Self {
        let mut verifiers = BTreeMap::new();
        if let Some(did) = cairn {
            verifiers.insert(did.to_string(), TrustedVerifier { did: did.to_string(), kind: VerifierKind::Own, stock_as: DEFAULT_BADGE.to_string(), map: BTreeMap::new() });
        }
        for t in lines {
            verifiers.entry(t.did.clone()).or_insert_with(|| t.clone());
        }
        Self { verifiers, ids: badges(list).into_iter().map(|b| b.id).collect() }
    }

    /// Whether `did` is a trusted verifier.
    #[must_use]
    pub fn contains(&self, did: &str) -> bool {
        self.verifiers.contains_key(did)
    }

    /// The badge of ours `row` gives: a stock record its issuer's
    /// `stock_as`; a badge record of an `own` issuer its own id, of a
    /// `foreign` one its id through the map. `None` (dropped) for an
    /// untrusted issuer, an unmapped id or one naming no badge.
    #[must_use]
    pub fn resolve(&self, row: &Row) -> Option<&str> {
        let v = self.verifiers.get(&row.issuer)?;
        let id = match (&row.badge, v.kind) {
            (None, _) => v.stock_as.as_str(),
            (Some(b), VerifierKind::Own) => b.as_str(),
            (Some(b), VerifierKind::Foreign) => v.map.get(b)?.as_str(),
        };
        self.ids.get(id).map(String::as_str)
    }
}

/// `[verification]`'s problems: DIDs, a verifier listed twice, a `stockAs`
/// or map target naming no badge, map ids, and badge ids, names,
/// colours and icons.
pub fn config_problems(cfg: &VerificationConfig, out: &mut Vec<String>) {
    let mut ids = BTreeSet::new();
    if !cfg.badges.is_empty() && !cfg.badges.iter().any(|b| b.id == DEFAULT_BADGE) {
        out.push(format!("verification.badges: the default badge ({DEFAULT_BADGE}) must be listed"));
    }
    for b in &cfg.badges {
        if !valid_id(&b.id) {
            out.push(format!("verification.badges: {:?} is not a badge id (1 to 64 characters, no spaces, |, , or =)", b.id));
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
        if let Some(d) = &b.design {
            designs::design_problems(&b.id, d, out);
        }
    }
    ids.insert(DEFAULT_BADGE);
    let mut seen = BTreeSet::new();
    for t in &cfg.trusted_verifiers {
        let did = &t.did;
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("verification.trusted_verifiers: {did:?} is not a DID"));
        } else if !seen.insert(did.as_str()) {
            out.push(format!("verification.trusted_verifiers: {did} is listed twice"));
        }
        if !ids.contains(t.stock_as.as_str()) {
            out.push(format!("verification.trusted_verifiers: {did}'s stockAs {} is not a badge", t.stock_as));
        }
        for (theirs, ours) in &t.map {
            if !valid_record_badge(theirs) {
                out.push(format!("verification.trusted_verifiers: {did} maps {theirs:?}, which is not a badge id (1 to 64 characters, no spaces, |, , or =)"));
            }
            if !ids.contains(ours.as_str()) {
                out.push(format!("verification.trusted_verifiers: {did} maps {theirs} to {ours}, which is not a badge"));
            }
        }
    }
}

/// A verifier's PDS listing, a page at a time.
#[async_trait]
pub trait Lister: Send + Sync {
    /// A page of `did`'s `collection` records after `cursor`.
    async fn page(&self, did: &str, collection: &str, cursor: Option<&str>) -> Result<ListPage, String>;
}

/// [`Lister`] through the internal transport and the identity resolver.
pub struct NetLister {
    pub net: crate::net::client::NetClient,
    pub lookup: Arc<dyn crate::plural::fill::PdsLookup>,
}

#[async_trait]
impl Lister for NetLister {
    async fn page(&self, did: &str, collection: &str, cursor: Option<&str>) -> Result<ListPage, String> {
        let pds = self.lookup.pds(did).await.map_err(|e| format!("{e:?}"))?;
        let mut params = vec![("repo", did), ("collection", collection), ("limit", "100")];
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
    /// Who is trusted, and the badges.
    trusted: RwLock<Arc<Trust>>,
    changed: tokio::sync::Notify,
    /// A commit's verification or badge op was skipped while off.
    missed: std::sync::atomic::AtomicBool,
    cache: Mutex<HashMap<String, Cached>>,
    /// One-line badges' icons, fetched once (badge design v1 §2).
    imports: RwLock<Arc<designs::Imports>>,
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
                missed: std::sync::atomic::AtomicBool::new(false),
                cache: Mutex::new(HashMap::new()),
                imports: RwLock::new(Arc::default()),
            }),
        };
        v.recompute();
        v
    }

    /// Whether the switch `verification.enabled` is on now.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.inner.live.load().verification_enabled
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

    /// The badges now, in order and designed ([`designs::designed`]).
    #[must_use]
    pub fn badges(&self) -> Vec<BadgeConfig> {
        designs::designed(&self.inner.live.load().verification_badges, &self.imports())
    }

    /// The badges as saved now.
    #[must_use]
    pub fn saved_badges(&self) -> Vec<BadgeConfig> {
        self.inner.live.load().verification_badges.clone()
    }

    /// One-line badges' icons as fetched.
    #[must_use]
    pub fn imports(&self) -> Arc<designs::Imports> {
        Arc::clone(&self.inner.imports.read().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn set_imports(&self, imports: designs::Imports) {
        *self.inner.imports.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(imports);
    }

    /// The live settings.
    #[must_use]
    pub fn live(&self) -> &LiveSettings {
        &self.inner.live
    }

    /// Work the trusted set out again from cairn's verifier and the live
    /// settings; a change wakes [`Verification::run`]. Returns whether it
    /// changed.
    pub fn recompute(&self) -> bool {
        let live = self.inner.live.load();
        let cairn = self.cairn_verifier();
        let next = Trust::new(cairn.as_deref(), &live.verification_trusted, &live.verification_badges);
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

    /// Who is trusted, and the badges.
    #[must_use]
    pub fn trusted(&self) -> Arc<Trust> {
        Arc::clone(&self.inner.trusted.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Whether `did` is a trusted verifier.
    #[must_use]
    pub fn is_trusted(&self, did: &str) -> bool {
        self.inner.trusted.read().unwrap_or_else(PoisonError::into_inner).contains(did)
    }

    /// A commit's verification and badge ops, when `repo` is trusted: a
    /// create or update that checks is stored raw, one that does not is
    /// skipped, a delete deletes. Other repos cost one set lookup, only
    /// when the commit has such an op.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn apply_ops(&self, repo: &str, ops: &[RawOp]) -> Result<(), sqlx::Error> {
        let ours = |o: &&RawOp| COLLECTIONS.contains(&o.collection.as_str());
        if !ops.iter().any(|o| ours(&o)) {
            return Ok(());
        }
        if !self.enabled() {
            self.inner.missed.store(true, std::sync::atomic::Ordering::Release);
            return Ok(());
        }
        if !self.is_trusted(repo) {
            return Ok(());
        }
        for op in ops.iter().filter(ours) {
            let uri = format!("at://{repo}/{}/{}", op.collection, op.rkey);
            match (op.action, op.record.as_ref().and_then(|r| parse_record(&op.collection, r))) {
                (Action::Delete, _) => {
                    sqlx::query("DELETE FROM verifications WHERE uri = $1").bind(&uri).execute(&self.inner.pool).await?;
                }
                (_, Some(p)) => self.store(repo, &op.collection, &uri, &p).await?,
                (_, None) => metrics::counter!(METRIC_BACKFILL, "outcome" => "invalid").increment(1),
            }
        }
        self.inner.cache.lock().unwrap_or_else(PoisonError::into_inner).clear();
        Ok(())
    }

    async fn store(&self, issuer: &str, collection: &str, uri: &str, p: &Parsed) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO verifications (uri, issuer, subject, handle, display_name, created_at, collection, badge) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
             ON CONFLICT (uri) DO UPDATE SET subject = EXCLUDED.subject, handle = EXCLUDED.handle, display_name = EXCLUDED.display_name, created_at = EXCLUDED.created_at, \
             collection = EXCLUDED.collection, badge = EXCLUDED.badge, indexed_at = now()",
        )
        .bind(uri)
        .bind(issuer)
        .bind(&p.subject)
        .bind(&p.handle)
        .bind(&p.display_name)
        .bind(p.created_at)
        .bind(collection)
        .bind(&p.badge)
        .execute(&self.inner.pool)
        .await?;
        Ok(())
    }

    /// List `did`'s records of both collections from its PDS and store
    /// those that check, at most [`MAX_BACKFILL`] in all. A listing that
    /// ran to its end then deletes `did`'s rows it did not find, unless
    /// written since the listing began. Returns how many were stored.
    ///
    /// # Errors
    ///
    /// The listing's failure, in words.
    pub async fn backfill(&self, did: &str, lister: &dyn Lister) -> Result<usize, String> {
        let began: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(&self.inner.pool).await.map_err(|e| e.to_string())?;
        let (mut seen, mut stored) = (0usize, 0usize);
        let mut found: Vec<String> = Vec::new();
        let mut whole = true;
        'collections: for collection in COLLECTIONS {
            let prefix = format!("at://{did}/{collection}/");
            let mut cursor: Option<String> = None;
            loop {
                let page = lister.page(did, collection, cursor.as_deref()).await?;
                let empty = page.records.is_empty();
                for r in page.records {
                    if seen >= MAX_BACKFILL {
                        whole = false;
                        break 'collections;
                    }
                    seen += 1;
                    let rkey = r.rkey().to_string();
                    match parse_record(collection, &r.value).filter(|_| r.uri.starts_with(&prefix) && proto_blue::syntax::RecordKey::is_valid(&rkey)) {
                        Some(p) => {
                            self.store(did, collection, &r.uri, &p).await.map_err(|e| e.to_string())?;
                            found.push(r.uri.clone());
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
        }
        if whole {
            let gone = sqlx::query("DELETE FROM verifications WHERE issuer = $1 AND uri <> ALL($2) AND indexed_at < $3")
                .bind(did)
                .bind(&found)
                .bind(began)
                .execute(&self.inner.pool)
                .await
                .map_err(|e| e.to_string())?
                .rows_affected();
            if gone > 0 {
                tracing::info!(event = "verification_rows_stale", verifier = %did, rows = gone, "a trusted verifier's records no longer in its repo were deleted");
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
        let trusted: Vec<String> = self.trusted().verifiers.keys().cloned().collect();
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
        done.retain(|d| trusted.contains(d));
        for did in trusted.verifiers.keys().filter(|d| !done.contains(*d)).cloned().collect::<Vec<_>>() {
            match self.backfill(&did, lister).await {
                Ok(n) => {
                    tracing::info!(event = "verification_backfilled", verifier = %did, stored = n, "a trusted verifier's records were listed");
                    done.insert(did);
                }
                Err(error) => tracing::warn!(event = "verification_backfill_failed", verifier = %did, %error, "listing a trusted verifier's records failed; retried later"),
            }
        }
    }

    /// Until aborted: while the switch is on, settle at once, on every
    /// change of the trusted set or the live settings, and every 10 minutes
    /// (a failed listing is retried then). Each time the switch is found
    /// on after being off (the start included), every trusted verifier is
    /// listed again, so nothing stale from the off period survives.
    pub async fn run(self, lister: Arc<dyn Lister>) {
        let mut done: BTreeSet<String> = BTreeSet::new();
        let mut was_on = false;
        let mut live = self.inner.live.subscribe();
        loop {
            let on = self.enabled();
            // Ops skipped while off: an off and on again between two looks.
            let missed = self.inner.missed.swap(false, std::sync::atomic::Ordering::AcqRel);
            if on {
                if !was_on || missed {
                    tracing::info!(event = "verification_resync", "verification is on: every trusted verifier's records are listed again");
                    done.clear();
                }
                self.settle(&mut done, lister.as_ref()).await;
            }
            was_on = on;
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
        type R = (String, String, String, Option<String>, String, String, DateTime<Utc>);
        let rows: Vec<R> =
            sqlx::query_as("SELECT uri, issuer, subject, badge, handle, display_name, created_at FROM verifications WHERE subject = ANY($1) ORDER BY created_at, uri")
                .bind(&missing)
                .fetch_all(&self.inner.pool)
                .await?;
        let mut by: HashMap<String, Vec<Row>> = missing.iter().map(|s| (s.clone(), Vec::new())).collect();
        for (uri, issuer, subject, badge, handle, display_name, created_at) in rows {
            by.entry(subject.clone()).or_default().push(Row { uri, issuer, subject, badge, handle, display_name, created_at });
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
/// its `rows` (issuers already filtered to those not taken down), each
/// resolved through `trust` (a row that resolves to no badge is dropped).
/// `None` when no row resolves and the subject is not itself a verifier:
/// the field is left out.
#[must_use]
pub fn fields(subject: &str, handle: Option<&str>, display_name: Option<&str>, rows: &[Row], trust: &Trust) -> Option<Fields> {
    let is_verifier = trust.contains(subject);
    let valid = |r: &Row| handle.is_some_and(|h| h.eq_ignore_ascii_case(&r.handle)) && display_name.unwrap_or_default() == r.display_name;
    let mut stock = Vec::new();
    let mut badges = Vec::new();
    for r in rows {
        let Some(badge) = trust.resolve(r) else { continue };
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

/// `getBadges`'s answer for `list` (already designed and in order).
#[must_use]
pub fn badges_answer(list: &[BadgeConfig]) -> Value {
    json!({ "badges": list.iter().map(designs::view).collect::<Vec<_>>() })
}

/// The badges `getBadges` lists: none while the switch is off.
#[must_use]
pub fn served_badges(v: Option<&Verification>) -> Vec<BadgeConfig> {
    v.filter(|v| v.enabled()).map(Verification::badges).unwrap_or_default()
}

/// `app.nearhorizon.verification.getBadges`.
pub const GET_BADGES: &str = "app.nearhorizon.verification.getBadges";
/// Its `Cache-Control`: public, and short, as the badges change at once.
pub const BADGES_CACHE_CONTROL: &str = "public, max-age=300";

/// `GET /xrpc/app.nearhorizon.verification.getBadges` → `{badges}`: every
/// badge in order with its design; none while the feature is off.
pub async fn get_badges(
    axum::extract::State(app): axum::extract::State<crate::xrpc::AppState>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
) -> Result<axum::response::Response, crate::xrpc::errors::XrpcError> {
    use axum::response::IntoResponse;
    crate::xrpc::auth::prepare(&app, &headers, peer, GET_BADGES, crate::xrpc::auth::Access::Opt, false).await?;
    let list = served_badges(app.hydrator.verification());
    let mut r = axum::Json(badges_answer(&list)).into_response();
    r.headers_mut().insert(axum::http::header::CACHE_CONTROL, axum::http::HeaderValue::from_static(BADGES_CACHE_CONTROL));
    Ok(r)
}

/// `app.nearhorizon.verification.getSubjectBadges`.
pub const GET_SUBJECT_BADGES: &str = "app.nearhorizon.verification.getSubjectBadges";
/// Its `Cache-Control`: public, for the minute the rows are cached.
pub const SUBJECT_BADGES_CACHE_CONTROL: &str = "public, max-age=60";
/// The most DIDs one `getSubjectBadges` asks for.
pub const SUBJECT_BADGES_MAX: usize = 100;

/// `getSubjectBadges`'s answer: each of `dids` (in the order asked) with
/// its `badges` from `fields`, in the order of `list` (an id not listed
/// last); one without a badge is left out.
#[must_use]
pub fn subject_badges_answer(dids: &[String], fields: Option<&HashMap<String, Fields>>, list: &[BadgeConfig]) -> Value {
    let place = |b: &Value| b["id"].as_str().and_then(|id| list.iter().position(|c| c.id == id)).unwrap_or(usize::MAX);
    let subjects: Vec<Value> = dids
        .iter()
        .filter_map(|did| {
            let mut badges = fields?.get(did)?.badges.as_array()?.clone();
            if badges.is_empty() {
                return None;
            }
            badges.sort_by_key(place);
            Some(json!({"did": did, "badges": badges}))
        })
        .collect();
    json!({ "subjects": subjects })
}

/// `GET /xrpc/app.nearhorizon.verification.getSubjectBadges?dids=…` →
/// `{subjects}`: the `badges` a profile view of each DID carries, for
/// clients that read profiles elsewhere. 1 to 100 DIDs, deduplicated.
pub async fn get_subject_badges(
    axum::extract::State(app): axum::extract::State<crate::xrpc::AppState>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    headers: axum::http::HeaderMap,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
) -> Result<axum::response::Response, crate::xrpc::errors::XrpcError> {
    use axum::response::IntoResponse;
    use crate::xrpc::errors::XrpcError;
    let prepared = crate::xrpc::auth::prepare(&app, &headers, peer, GET_SUBJECT_BADGES, crate::xrpc::auth::Access::Opt, false).await?;
    let asked = crate::xrpc::auth::Params::parse(q.as_deref()).all("dids");
    if asked.is_empty() || asked.len() > SUBJECT_BADGES_MAX {
        return Err(XrpcError::invalid(format!("Error: dids must have between 1 and {SUBJECT_BADGES_MAX} items")));
    }
    if let Some(bad) = asked.iter().find(|d| !proto_blue::syntax::Did::is_valid(d)) {
        return Err(XrpcError::invalid(format!("Error: dids: not a DID: {bad}")));
    }
    let mut dids: Vec<String> = Vec::with_capacity(asked.len());
    for d in asked {
        if !dids.contains(&d) {
            dids.push(d);
        }
    }
    let fields = app.hydrator.subject_badges(&prepared.req, &dids).await?;
    let list = served_badges(app.hydrator.verification());
    let mut r = axum::Json(subject_badges_answer(&dids, fields.as_ref(), &list)).into_response();
    r.headers_mut().insert(axum::http::header::CACHE_CONTROL, axum::http::HeaderValue::from_static(SUBJECT_BADGES_CACHE_CONTROL));
    Ok(r)
}

/// The routes, merged into the app by `serve`.
pub fn router(app: crate::xrpc::AppState) -> axum::Router {
    axum::Router::new()
        .route(&crate::admin::usage::path("verification", GET_BADGES), axum::routing::get(get_badges))
        .route(&crate::admin::usage::path("verification", GET_SUBJECT_BADGES), axum::routing::get(get_subject_badges))
        .with_state(app)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod design_tests;
