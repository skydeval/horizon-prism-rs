//! The moderation services' takedowns: what Prism removed because a bound
//! service's verified `!takedown` names it, and refuses to index again while
//! the label stands.
//!
//! - `takedowns` holds one row per subject (a DID, or an at-URI, as
//!   labelled). The rows in `removing` or `active` are the set
//!   ([`Takedowns`]) every writer asks through [`Takedowns::refuses`]. The
//!   set lives in `ScopeSets.takedowns`, changed only under the scope write
//!   guard, and in a lock-free mirror ([`Mirror`]) for paths that run
//!   without the guard.
//! - [`Reconciler::reconcile`] compares the labels with the rows: a subject
//!   the labels want that has no row (or one being restored) is removed; a
//!   row the labels no longer want is restored. Every way a takedown ends
//!   (a negation, `exp`, a dropped row, a service taken off the list) leaves
//!   the wanted set, so one path covers them all.
//! - A row's `sources` names the services whose takedown the reconcile
//!   applied since the row last entered `removing`; a service that negates
//!   stays in it. A service reads its own takedowns' states through it
//!   ([`restore_states`]).
//! - A write helper another module calls takes a [`Cleared`] token, which
//!   only [`Takedowns::clear`] makes.
//! - The operator's own `!takedown`, `!suspend` and `!hide` never remove:
//!   they hide through the gate.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::sources::{BOUND_ROLE, KRYPHOCRON_SUBJECT};
use crate::aggregations::ScopeState;
use crate::db::locks::uri_author;
use crate::firehose::feed::FeedTap;
use crate::hydration::ReadCache;

/// `moderation_takedown_restores_total{kind, outcome}`: finished restores,
/// `kind` `uri` or `did`, `outcome` `restored`, `deleted`, `refused` or
/// `abandoned`.
pub const METRIC_RESTORES: &str = "moderation_takedown_restores_total";
/// `moderation_takedown_dead_letters_total`: dead letters deleted because
/// they held a taken-down subject's commit.
pub const METRIC_DEAD_LETTERS: &str = "moderation_takedown_dead_letters_total";

/// The subjects of the takedowns that stand: DIDs and record URIs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Takedowns {
    dids: HashSet<String>,
    uris: HashSet<String>,
}

/// Proof that [`Takedowns::clear`] passed a URI. Only this module can make
/// one; a write helper reads the URI it writes from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cleared<'a> {
    uri: &'a str,
}

impl<'a> Cleared<'a> {
    /// The URI that was cleared.
    #[must_use]
    pub fn uri(&self) -> &'a str {
        self.uri
    }
}

impl Takedowns {
    /// A set of `subjects`.
    #[must_use]
    pub fn of<I: IntoIterator<Item = S>, S: Into<String>>(subjects: I) -> Self {
        let mut t = Self::default();
        for s in subjects {
            t.insert(s.into());
        }
        t
    }

    fn insert(&mut self, subject: String) {
        if super::record_subject(&subject) {
            self.uris.insert(subject);
        } else {
            self.dids.insert(subject);
        }
    }

    fn remove(&mut self, subject: &str) {
        self.uris.remove(subject);
        self.dids.remove(subject);
    }

    /// Whether `subject` is refused: it is in the set, or it is an at-URI
    /// whose DID is.
    #[must_use]
    pub fn refuses(&self, subject: &str) -> bool {
        if self.dids.is_empty() && self.uris.is_empty() {
            return false;
        }
        if super::record_subject(subject) {
            // A hidden post's author is in its path, not its authority.
            self.uris.contains(subject) || super::subject_did(subject).is_some_and(|did| self.dids.contains(&did))
        } else {
            self.dids.contains(subject)
        }
    }

    /// A token for writing `uri`, when it is not refused.
    #[must_use]
    pub fn clear<'a>(&self, uri: &'a str) -> Option<Cleared<'a>> {
        (!self.refuses(uri)).then_some(Cleared { uri })
    }

    /// How many subjects stand.
    #[must_use]
    pub fn len(&self) -> usize {
        self.dids.len() + self.uris.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The set, readable without the scope guard. Stored only under the write
/// guard, with the guarded set.
#[derive(Clone)]
pub struct Mirror(Arc<ArcSwap<Takedowns>>);

impl Default for Mirror {
    fn default() -> Self {
        Self::new(Arc::default())
    }
}

impl std::fmt::Debug for Mirror {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Mirror").field(&self.0.load().len()).finish()
    }
}

impl Mirror {
    #[must_use]
    pub fn new(t: Arc<Takedowns>) -> Self {
        Self(Arc::new(ArcSwap::new(t)))
    }

    /// The set now, owned: hold it across awaits rather than a guard.
    #[must_use]
    pub fn load(&self) -> Arc<Takedowns> {
        self.0.load_full()
    }

    pub(crate) fn store(&self, t: Arc<Takedowns>) {
        self.0.store(t);
    }
}

/// The set as stored: the rows in `removing` or `active`.
///
/// # Errors
///
/// Database errors.
pub async fn load(pool: &PgPool) -> Result<Takedowns, sqlx::Error> {
    let subjects: Vec<String> = sqlx::query_scalar("SELECT subject FROM takedowns WHERE state IN ('removing', 'active')").fetch_all(pool).await?;
    Ok(Takedowns::of(subjects))
}

/// The bound services' verified `!takedown` labels in force on subjects
/// their roles take, with the services that hold each.
static WANTED: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT e.uri, array_agg(DISTINCT e.src) FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
         WHERE e.val = '!takedown' AND NOT e.neg AND e.verified AND (e.exp IS NULL OR e.exp > now()) AND {BOUND_ROLE} \
           AND ($1::text[] IS NULL OR e.uri = ANY($1)) \
         GROUP BY e.uri"
    )
});

/// Adds each wanted subject's holders (`$2`, comma-joined, beside `$1`) to
/// its standing row's `sources`, writing only a row that gains one. It names
/// no `state`, `turn` or `updated_at`.
pub const SOURCES_UNION: &str = "UPDATE takedowns t \
     SET sources = ARRAY(SELECT DISTINCT s FROM unnest(t.sources || string_to_array(w.srcs, ',')) s ORDER BY 1) \
     FROM unnest($1::text[], $2::text[]) AS w(subject, srcs) \
     WHERE t.subject = w.subject AND t.state IN ('removing', 'active') \
       AND NOT (string_to_array(w.srcs, ',') <@ t.sources)";

/// What a flip writes besides the state: a fresh start.
const FLIP: &str = "turn = takedowns.turn + 1, attempts = 0, not_before = now(), last_error = NULL, last_answer = NULL, \
     waiting_since = NULL, changed_at = now(), updated_at = now()";

/// Wakes for the takedown worker's two lanes and the `exp` timer.
#[derive(Clone, Default)]
pub struct Wake {
    pub uri: Arc<Notify>,
    pub did: Arc<Notify>,
    pub timer: Arc<Notify>,
}

impl Wake {
    /// Wake both lanes.
    pub fn lanes(&self) {
        self.uri.notify_one();
        self.did.notify_one();
    }
}

/// Copies of content held outside the tables, forgotten when a subject is
/// taken down. Set once each, when the stores exist.
#[derive(Default)]
pub struct Copies {
    cache: OnceLock<ReadCache>,
    feed: OnceLock<FeedTap>,
}

impl Copies {
    pub fn set_cache(&self, cache: ReadCache) {
        let _ = self.cache.set(cache);
    }

    pub fn set_feed(&self, feed: FeedTap) {
        let _ = self.feed.set(feed);
    }

    /// The live feed's tap, when there is one.
    #[must_use]
    pub fn feed(&self) -> Option<&FeedTap> {
        self.feed.get()
    }

    /// Forget `subjects`' content: the read cache's entries, Refract's root
    /// gates, the live feed's snippets.
    pub async fn forget(&self, subjects: &[String]) {
        if subjects.is_empty() {
            return;
        }
        for s in subjects {
            if let Some(cache) = self.cache.get() {
                cache.forget_subject(s).await;
            }
            if let Some(feed) = self.feed.get() {
                feed.forget(uri_author(s).unwrap_or(s));
            }
        }
        crate::hydration::refract::forget_root_gates();
    }
}

/// What one reconcile changed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Reconciled {
    /// Subjects now removing.
    pub entered: Vec<String>,
    /// Subjects now restoring.
    pub left: Vec<String>,
    /// Subjects left alone because only replaying services want them, by
    /// service: each service's replay decides them at its tip.
    pub skipped: BTreeMap<String, Vec<String>>,
}

/// Reconciles the labels with `takedowns`. Cheap to clone.
#[derive(Clone)]
pub struct Reconciler {
    pool: PgPool,
    scope: ScopeState,
    wake: Wake,
    copies: Arc<Copies>,
}

impl Reconciler {
    #[must_use]
    pub fn new(pool: PgPool, scope: ScopeState) -> Self {
        Self { pool, scope, wake: Wake::default(), copies: Arc::default() }
    }

    #[must_use]
    pub fn wake(&self) -> &Wake {
        &self.wake
    }

    #[must_use]
    pub fn copies(&self) -> &Arc<Copies> {
        &self.copies
    }

    #[must_use]
    pub fn scope(&self) -> &ScopeState {
        &self.scope
    }

    /// Reconcile `subjects`.
    ///
    /// # Errors
    ///
    /// Database errors; nothing changed.
    pub async fn reconcile(&self, subjects: &[String]) -> Result<Reconciled, sqlx::Error> {
        if subjects.is_empty() {
            return Ok(Reconciled::default());
        }
        self.run(Some(subjects), &[]).await
    }

    /// Reconcile every subject (startup). A subject only `replaying`
    /// services want is skipped and handed back for their tips.
    ///
    /// # Errors
    ///
    /// Database errors; nothing changed.
    pub async fn reconcile_all(&self, replaying: &[String]) -> Result<Reconciled, sqlx::Error> {
        self.run(None, replaying).await
    }

    async fn run(&self, only: Option<&[String]>, replaying: &[String]) -> Result<Reconciled, sqlx::Error> {
        let mut out = Reconciled::default();
        let mut sets = self.scope.write_guard().await;
        let mut tx = self.pool.begin().await?;
        let rows: Vec<(String, Vec<String>)> = sqlx::query_as(WANTED.as_str()).bind(only).fetch_all(&mut *tx).await?;
        let mut wanted: Vec<String> = Vec::new();
        let mut holders: Vec<String> = Vec::new();
        let mut skipped: Vec<String> = Vec::new();
        for (subject, srcs) in rows {
            if !replaying.is_empty() && srcs.iter().all(|s| replaying.contains(s)) {
                for s in &srcs {
                    out.skipped.entry(s.clone()).or_default().push(subject.clone());
                }
                skipped.push(subject);
            } else {
                wanted.push(subject);
                // A DID holds no comma.
                holders.push(srcs.join(","));
            }
        }
        out.entered = sqlx::query_scalar(&format!(
            "INSERT INTO takedowns (subject, state) SELECT unnest($1::text[]), 'removing' \
             ON CONFLICT (subject) DO UPDATE SET state = 'removing', {FLIP} \
             WHERE takedowns.state IN ('restoring', 'restored', 'abandoned') RETURNING subject"
        ))
        .bind(&wanted)
        .fetch_all(&mut *tx)
        .await?;
        // A row entering `removing` again starts with no `sources` (the
        // table's trigger); then every wanted row gains the services that
        // hold it now.
        if !wanted.is_empty() {
            sqlx::query(SOURCES_UNION).bind(&wanted).bind(&holders).execute(&mut *tx).await?;
        }
        out.left = sqlx::query_scalar(&format!(
            "UPDATE takedowns SET state = 'restoring', {FLIP} \
             WHERE state IN ('removing', 'active') AND ($1::text[] IS NULL OR subject = ANY($1)) \
               AND NOT (subject = ANY($2)) AND NOT (subject = ANY($3)) RETURNING subject"
        ))
        .bind(only)
        .bind(&wanted)
        .bind(&skipped)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        if !out.entered.is_empty() || !out.left.is_empty() {
            let mut next = sets.takedowns.as_ref().clone();
            for s in &out.entered {
                next.insert(s.clone());
            }
            for s in &out.left {
                next.remove(s);
            }
            self.scope.set_takedowns(&mut sets, Arc::new(next));
        }
        drop(sets);
        if !out.entered.is_empty() || !out.left.is_empty() {
            tracing::info!(event = "moderation_takedowns_reconciled", entered = out.entered.len(), left = out.left.len(), "moderation takedowns changed");
            self.wake.lanes();
        }
        self.wake.timer.notify_one();
        // After the mirror is stored: a cache write from here on is refused,
        // and one from before is forgotten.
        self.copies.forget(&out.entered).await;
        Ok(out)
    }

    /// The soonest `exp` of a bound service's takedown in force.
    async fn next_exp(&self) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
        sqlx::query_scalar(&format!(
            "SELECT min(e.exp) FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
             WHERE e.val = '!takedown' AND NOT e.neg AND e.verified AND e.exp > now() AND {BOUND_ROLE}"
        ))
        .fetch_one(&self.pool)
        .await
    }

    /// Standing takedowns with a label whose `exp` has passed.
    async fn expired(&self) -> Result<Vec<String>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT t.subject FROM takedowns t WHERE t.state IN ('removing', 'active') \
               AND EXISTS (SELECT 1 FROM external_labels e WHERE e.uri = t.subject AND e.val = '!takedown' \
                           AND NOT e.neg AND e.exp IS NOT NULL AND e.exp <= now())",
        )
        .fetch_all(&self.pool)
        .await
    }

    /// One pass of the timer: reconcile what has expired, then how long to
    /// sleep (at most an hour).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn timer_pass(&self) -> Result<Duration, sqlx::Error> {
        let expired = self.expired().await?;
        if !expired.is_empty() {
            self.reconcile(&expired).await?;
        }
        let hour = Duration::from_secs(3600);
        Ok(match self.next_exp().await? {
            Some(at) => (at - Utc::now()).to_std().unwrap_or_default().min(hour) + Duration::from_millis(20),
            None => hour,
        })
    }

    /// The `exp` timer: it ends a takedown when its label expires. Woken by
    /// every reconcile, so a sooner `exp` is not slept past.
    #[must_use]
    pub fn spawn_timer(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                let sleep = match self.timer_pass().await {
                    Ok(d) => d,
                    Err(error) => {
                        tracing::warn!(event = "moderation_takedown_timer_failed", %error, "checking expired takedowns failed");
                        Duration::from_secs(60)
                    }
                };
                tokio::select! {
                    () = tokio::time::sleep(sleep) => {}
                    () = self.wake.timer.notified() => {}
                }
            }
        })
    }
}

/// The subscriber's hand-off: reconcile a batch's or a tip's subjects.
pub struct TakedownReconcile(pub Reconciler);

#[async_trait::async_trait]
impl super::subscriber::Reconcile for TakedownReconcile {
    async fn reconcile(&self, src: &str, subjects: Vec<String>) {
        let mut wait = Duration::from_secs(1);
        for attempt in 1..=5 {
            match self.0.reconcile(&subjects).await {
                Ok(_) => return,
                Err(error) => {
                    tracing::warn!(event = "moderation_takedown_reconcile_failed", src, attempt, %error, "reconciling takedowns failed");
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
            }
        }
        // The labels are stored: the next start reconciles them.
        tracing::error!(event = "moderation_takedown_reconcile_gave_up", src, subjects = subjects.len(), "takedowns were not reconciled; the next start will");
    }
}

/// The startup reconcile, after the services are bound and before any
/// writer runs: every subject, those only replaying services want handed
/// back to them.
///
/// # Errors
///
/// Database errors.
pub async fn at_startup(reconciler: &Reconciler, services: &[String]) -> Result<Reconciled, sqlx::Error> {
    let mut replaying = Vec::new();
    for src in services {
        if super::subscriber::load_state(&reconciler.pool, src).await?.replaying {
            replaying.push(src.clone());
        }
    }
    let done = reconciler.reconcile_all(&replaying).await?;
    tracing::info!(
        event = "moderation_takedowns_at_start",
        standing = reconciler.scope.takedowns().len(),
        entered = done.entered.len(),
        left = done.left.len(),
        "moderation takedowns reconciled at start"
    );
    Ok(done)
}

/// The rows [`FAILING_SQL`] counts, for a `WHERE` or a `FILTER`.
macro_rules! failing_where {
    () => {
        "state IN ('removing', 'restoring') AND last_answer = 'failed' AND changed_at < now() - interval '1 hour'"
    };
}

/// The takedowns in figures, for the Labels page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Figures {
    /// Removed, and refused while the label stands.
    pub active: i64,
    pub removing: i64,
    pub restoring: i64,
    /// Restoring, waiting on the PDS.
    pub waiting: i64,
    /// In work over an hour, its latest attempt failed at Prism's end
    /// ([`FAILING_SQL`]).
    pub failing: i64,
    /// Restores abandoned in the last 24 hours: subject, when, last error.
    pub abandoned: Vec<(String, DateTime<Utc>, Option<String>)>,
    /// The longest-waiting row in work: subject, since, last error.
    pub oldest: Option<(String, DateTime<Utc>, Option<String>)>,
    /// The part of each figure on kryphocron records.
    pub kryphocron: KryphocronFigures,
}

/// The part of the takedowns' figures on kryphocron records: a kryphocron
/// service's, since only those take kryphocron records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KryphocronFigures {
    pub active: i64,
    pub removing: i64,
    pub restoring: i64,
    pub waiting: i64,
    pub failing: i64,
    pub abandoned: i64,
}

type Entry = (String, DateTime<Utc>, Option<String>);

/// The counts behind [`Figures`]; `k*` are the kryphocron parts.
#[derive(sqlx::FromRow)]
struct Counts {
    active: i64,
    removing: i64,
    restoring: i64,
    waiting: i64,
    failing: i64,
    ka: i64,
    km: i64,
    kr: i64,
    kw: i64,
    kf: i64,
}

/// The takedowns in figures.
///
/// # Errors
///
/// Database errors.
pub async fn figures(pool: &PgPool) -> Result<Figures, sqlx::Error> {
    let k = KRYPHOCRON_SUBJECT;
    let f = failing_where!();
    let Counts { active, removing, restoring, waiting, failing, ka, km, kr, kw, kf } = sqlx::query_as(&format!(
        "SELECT count(*) FILTER (WHERE state = 'active') AS active, count(*) FILTER (WHERE state = 'removing') AS removing, \
                count(*) FILTER (WHERE state = 'restoring') AS restoring, \
                count(*) FILTER (WHERE state = 'restoring' AND waiting_since IS NOT NULL) AS waiting, \
                count(*) FILTER (WHERE {f}) AS failing, \
                count(*) FILTER (WHERE state = 'active' AND {k}) AS ka, count(*) FILTER (WHERE state = 'removing' AND {k}) AS km, \
                count(*) FILTER (WHERE state = 'restoring' AND {k}) AS kr, \
                count(*) FILTER (WHERE state = 'restoring' AND waiting_since IS NOT NULL AND {k}) AS kw, \
                count(*) FILTER (WHERE {f} AND {k}) AS kf \
         FROM takedowns"
    ))
    .fetch_one(pool)
    .await?;
    let abandoned: Vec<Entry> = sqlx::query_as(
        "SELECT subject, changed_at, last_error FROM takedowns WHERE state = 'abandoned' AND changed_at > now() - interval '24 hours' \
         ORDER BY changed_at DESC LIMIT 20",
    )
    .fetch_all(pool)
    .await?;
    let oldest: Option<Entry> = sqlx::query_as(
        "SELECT subject, changed_at, last_error FROM takedowns WHERE state IN ('removing', 'restoring') ORDER BY changed_at LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    let ka_abandoned = i64::try_from(abandoned.iter().filter(|(s, _, _)| super::subscriber::kryphocron_subject(s)).count()).unwrap_or(i64::MAX);
    let kryphocron = KryphocronFigures { active: ka, removing: km, restoring: kr, waiting: kw, failing: kf, abandoned: ka_abandoned };
    Ok(Figures { active, removing, restoring, waiting, failing, abandoned, oldest, kryphocron })
}

/// Rows in work longer than an hour that are not waiting on a PDS and are
/// not failing ([`FAILING_SQL`] counts those): what Health fails on.
pub const OVERDUE_SQL: &str = "SELECT count(*) FROM takedowns WHERE state IN ('removing', 'restoring') AND waiting_since IS NULL \
     AND changed_at < now() - interval '1 hour' AND last_answer IS DISTINCT FROM 'failed' AND last_answer IS DISTINCT FROM 'umbrae_waiting'";

/// Rows in work longer than an hour whose latest attempt failed at Prism's
/// end (`last_answer` reads `failed`), waiting on a PDS or not: what Health
/// also fails on. When the failures began is not stored, so the hour is the
/// row's time in its state (`changed_at`), which no attempt moves; a row
/// whose next attempt goes through leaves the count with its new answer.
pub const FAILING_SQL: &str = concat!("SELECT count(*) FROM takedowns WHERE ", failing_where!());

/// `sql` for one role's subjects: kryphocron records for a kryphocron
/// service, the rest for a public one.
fn for_role(sql: &str, role: super::subscriber::Role) -> String {
    let not = if role == super::subscriber::Role::Kryphocron { "" } else { "NOT " };
    format!("{sql} AND {not}{KRYPHOCRON_SUBJECT}")
}

/// [`OVERDUE_SQL`] for one role's subjects.
#[must_use]
pub fn overdue_sql(role: super::subscriber::Role) -> String {
    for_role(OVERDUE_SQL, role)
}

/// [`FAILING_SQL`] for one role's subjects.
#[must_use]
pub fn failing_sql(role: super::subscriber::Role) -> String {
    for_role(FAILING_SQL, role)
}

/// The rows of `$1` whose current cycle `$2` took part in: the restore
/// states a moderation service may read. At most one primary-key probe per
/// subject; nothing but `takedowns` is read.
pub const RESTORE_STATES_SQL: &str = "SELECT subject, state, last_answer, changed_at, updated_at, waiting_since, not_before \
     FROM takedowns WHERE subject = ANY($1) AND $2 = ANY(sources)";

/// One subject's takedown row, as a moderation service reads it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct RestoreState {
    pub subject: String,
    pub state: String,
    pub last_answer: Option<String>,
    pub changed_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub waiting_since: Option<DateTime<Utc>>,
    pub not_before: DateTime<Utc>,
}

/// The rows of `subjects` that `caller`'s own takedowns joined in their
/// current cycle, in one statement.
///
/// # Errors
///
/// Database errors.
pub async fn restore_states(pool: &PgPool, caller: &str, subjects: &[String]) -> Result<Vec<RestoreState>, sqlx::Error> {
    #[cfg(any(test, feature = "testing"))]
    crate::test_support::noted::note("restore_states_statement");
    sqlx::query_as(RESTORE_STATES_SQL).bind(subjects).bind(caller).fetch_all(pool).await
}

/// A `last_answer` word as the moderation methods send it: camelCase,
/// so `not_found` is `notFound`; every other word is unchanged.
#[must_use]
pub fn answer_word(last_answer: &str) -> &str {
    match last_answer {
        "not_found" => "notFound",
        // A hidden post's restore waiting on Umbrae.
        super::takedown_worker::UMBRAE_WAITING => "transient",
        other => other,
    }
}

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_did_refuses_its_records_and_a_uri_only_itself() {
        let t = Takedowns::of(["did:plc:a", "at://did:plc:b/app.bsky.feed.post/1"]);
        assert!(t.refuses("did:plc:a"));
        assert!(t.refuses("at://did:plc:a/app.bsky.feed.like/9"));
        assert!(t.refuses("at://did:plc:b/app.bsky.feed.post/1"));
        assert!(!t.refuses("at://did:plc:b/app.bsky.feed.post/2"));
        assert!(!t.refuses("did:plc:b"));
        assert!(t.clear("at://did:plc:a/x/1").is_none());
        assert_eq!(t.clear("at://did:plc:c/x/1").map(|c| c.uri()), Some("at://did:plc:c/x/1"));
        assert!(!Takedowns::default().refuses("did:plc:a"));
    }
}
