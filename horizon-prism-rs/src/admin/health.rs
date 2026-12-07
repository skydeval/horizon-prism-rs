//! Health (admin-ui design §9): Prism's own metrics read back in process,
//! the snapshot ring, and the checks of §9.2 in plain words.
//!
//! `serve` keeps the Prometheus recorder's handle (§9.1); [`MetricsText`]
//! renders it, and [`parse`] reads the text exposition back. Every 60 s a
//! task keeps the watched series ([`WATCHED`]) in a [`Ring`] of the last
//! 60 snapshots, which answers "has it been true for 5 minutes" and "how
//! much did this counter rise in the last hour" without a time-series
//! database. The ring starts empty at each start.
//!
//! Honest state (§2, principle 5): a check whose input is missing is
//! [`Level::NoData`], shown grey, never green. A "for N minutes" check is
//! "no data" until N minutes of snapshots exist (review 1, finding 10).
//! The Disk check reads the disks (§10.1) when the checks are gathered.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use metrics_exporter_prometheus::PrometheusHandle;
use redis::aio::ConnectionManager;
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::AdminState;
use super::auth::Banners;
use crate::db::schema_backfill::SchemaStatus;
use crate::farsight::Farsight;
use crate::firehose::consumer::ConsumerStatus;
use crate::moderation::subscriber::{Connection, Role, SourceStatus, Statuses};
use crate::serve::health::{AuditLatch, PROBE_TIMEOUT, probe_db, probe_redis};

/// How often the ring takes a snapshot.
pub const SNAPSHOT_EVERY: Duration = Duration::from_secs(60);
/// Snapshots kept: one hour.
pub const RING_LEN: usize = 60;

/// The series the ring keeps and the pages read. Each is emitted somewhere
/// in `src/` (test T-A13 scans for it).
pub const WATCHED: &[&str] = &[
    crate::firehose::consumer::METRIC_GROUP_PRESENT,
    crate::firehose::consumer::METRIC_LAG,
    crate::firehose::consumer::METRIC_PROCESSED,
    // The relays' input rate on the Relays page.
    crate::firehose::consumer::METRIC_STREAM_ADDED,
    crate::firehose::watermark::METRIC_DELAY,
    crate::firehose::deadletter::METRIC_DEAD_LETTERS,
    crate::firehose::deadletter::METRIC_MALFORMED_DROPPED,
    crate::firehose::gap::METRIC_GAPS,
    crate::db::sampler::METRIC_DB_SIZE,
    crate::db::sampler::METRIC_REDIS_RATIO,
    crate::db::sampler::METRIC_REDIS_USED,
    crate::db::sampler::METRIC_REDIS_MAX,
    crate::firehose::backfill::METRIC_AUTHZ_STUCK,
    crate::farsight::gate::METRIC_DOWN,
    crate::farsight::gate::METRIC_WITHHELD,
    crate::farsight::lookup::METRIC_AUTH_FAILED,
    crate::indexing::public_sweep::METRIC_STALLED,
    crate::indexing::public_fill::METRIC_REMAINING,
    crate::db::schema_backfill::METRIC_REMAINING,
    crate::db::schema_backfill::METRIC_INDEX_PENDING,
    crate::db::schema_backfill::METRIC_RECOMPRESS_REMAINING,
    crate::db::schema_backfill::METRIC_OTHER_RECOMPRESS_REMAINING,
    crate::db::schema_backfill::METRIC_PROFILE_RECOMPRESS_REMAINING,
    crate::db::schema_backfill::METRIC_POSTS_DEAD_ROWS,
    crate::aggregations::rebuild::METRIC_SWEEP_RUNS,
    // Private posts' new form (private-embeds design §9): the read side's
    // form and its unreadable payloads, and where ingest took quotes and
    // mentions from.
    PRIVATE_READ_CONTENT,
    PRIVATE_READ_OUTCOMES,
    PRIVATE_INGEST_SOURCE,
    crate::system_accounts::METRIC_STATE,
    crate::system_accounts::METRIC_PENDING,
    crate::db::pool::METRIC_ACQUIRE,
    crate::firehose::consumer::METRIC_SHEDDING,
];

/// `private_read_content_total{form}`, emitted by the private tier.
pub const PRIVATE_READ_CONTENT: &str = "private_read_content_total";
/// `private_read_outcome_total{outcome}`, emitted by the private tier.
pub const PRIVATE_READ_OUTCOMES: &str = "private_read_outcome_total";
/// `private_ingest_index_source_total{field, source}`.
pub const PRIVATE_INGEST_SOURCE: &str = "private_ingest_index_source_total";

/// Something that renders the metrics as Prometheus text.
pub trait MetricsText: Send + Sync {
    fn render(&self) -> String;
}

impl MetricsText for PrometheusHandle {
    fn render(&self) -> String {
        PrometheusHandle::render(self)
    }
}

/// One series: its name, its labels sorted by name, and its value.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub name: String,
    pub labels: Vec<(String, String)>,
    pub value: f64,
}

impl Sample {
    /// The value of one of its labels.
    #[must_use]
    pub fn label(&self, key: &str) -> Option<&str> {
        self.labels.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }
}

fn parse_value(s: &str) -> Option<f64> {
    match s {
        "+Inf" | "Inf" => Some(f64::INFINITY),
        "-Inf" => Some(f64::NEG_INFINITY),
        "NaN" => Some(f64::NAN),
        other => other.parse().ok(),
    }
}

/// `key="value",…` up to the closing brace; the rest of the line after it.
fn parse_labels(s: &str) -> Option<(Vec<(String, String)>, &str)> {
    let mut labels = Vec::new();
    let mut rest = s;
    loop {
        rest = rest.trim_start_matches([',', ' ']);
        if let Some(after) = rest.strip_prefix('}') {
            labels.sort();
            return Some((labels, after));
        }
        let (key, after) = rest.split_once("=\"")?;
        let mut value = String::new();
        let mut chars = after.char_indices();
        let end = loop {
            let (i, c) = chars.next()?;
            match c {
                '\\' => match chars.next()?.1 {
                    'n' => value.push('\n'),
                    other => value.push(other),
                },
                '"' => break i,
                other => value.push(other),
            }
        };
        labels.push((key.trim().to_string(), value));
        rest = &after[end + 1..];
    }
}

/// The samples of a text exposition whose name `keep` accepts. Comments,
/// blank lines and lines that do not parse are skipped.
#[must_use]
pub fn parse(text: &str, keep: impl Fn(&str) -> bool) -> Vec<Sample> {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let end = line.find(['{', ' ']).unwrap_or(line.len());
        let name = &line[..end];
        if !keep(name) {
            continue;
        }
        let (labels, rest) = if line[end..].starts_with('{') {
            match parse_labels(&line[end + 1..]) {
                Some(parsed) => parsed,
                None => continue,
            }
        } else {
            (Vec::new(), &line[end..])
        };
        let Some(value) = rest.split_whitespace().next().and_then(parse_value) else {
            continue;
        };
        out.push(Sample { name: name.to_string(), labels, value });
    }
    out
}

/// The watched series at one moment.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub at: DateTime<Utc>,
    pub series: Vec<Sample>,
}

impl Snapshot {
    /// The watched series of `text`, as of `at`.
    #[must_use]
    pub fn from_text(text: &str, at: DateTime<Utc>) -> Self {
        Self { at, series: parse(text, |n| WATCHED.contains(&n)) }
    }

    fn of<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Sample> + 'a {
        self.series.iter().filter(move |s| s.name == name)
    }

    /// The series' value, summed over its labels; `None` when it is absent.
    #[must_use]
    pub fn sum(&self, name: &str) -> Option<f64> {
        self.of(name).map(|s| s.value).reduce(|a, b| a + b)
    }

    /// The largest value over its labels.
    #[must_use]
    pub fn max(&self, name: &str) -> Option<f64> {
        self.of(name).map(|s| s.value).reduce(f64::max)
    }

    /// The sum over the series whose `label` is `value`.
    #[must_use]
    pub fn sum_where(&self, name: &str, label: &str, value: &str) -> Option<f64> {
        self.of(name).filter(|s| s.label(label) == Some(value)).map(|s| s.value).reduce(|a, b| a + b)
    }

    /// The sum over the series whose labels hold every `(label, value)`.
    #[must_use]
    pub fn sum_where_all(&self, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        self.of(name).filter(|s| labels.iter().all(|(l, v)| s.label(l) == Some(*v))).map(|s| s.value).reduce(|a, b| a + b)
    }

    /// Each value of `label`, with its value, in label order.
    #[must_use]
    pub fn by(&self, name: &str, label: &str) -> Vec<(String, f64)> {
        let mut out: Vec<(String, f64)> = self.of(name).map(|s| (s.label(label).unwrap_or_default().to_string(), s.value)).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }
}

/// What a "for N minutes" question answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Held {
    /// Not enough history yet, or the series is missing.
    NoData,
    /// True at every snapshot of the window.
    Yes,
    No,
}

#[derive(Default)]
struct RingInner {
    snapshots: VecDeque<Arc<Snapshot>>,
    /// Whether a snapshot has been dropped, so the oldest one no longer
    /// shows the process's start.
    evicted: bool,
}

/// The last [`RING_LEN`] snapshots, in memory.
#[derive(Default)]
pub struct Ring(Mutex<RingInner>);

impl Ring {
    fn inner(&self) -> std::sync::MutexGuard<'_, RingInner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep a snapshot, dropping the oldest past [`RING_LEN`].
    pub fn push(&self, snapshot: Snapshot) {
        let mut inner = self.inner();
        inner.snapshots.push_back(Arc::new(snapshot));
        while inner.snapshots.len() > RING_LEN {
            inner.snapshots.pop_front();
            inner.evicted = true;
        }
    }

    /// The newest snapshot.
    #[must_use]
    pub fn latest(&self) -> Option<Arc<Snapshot>> {
        self.inner().snapshots.back().cloned()
    }

    /// Whether `pred` has held at every snapshot of the last `window`
    /// (§9.1). "No data" until the ring spans `window`, or when `pred`
    /// finds its series missing at any of them.
    #[must_use]
    pub fn held_for(&self, window: Duration, pred: impl Fn(&Snapshot) -> Option<bool>) -> Held {
        let inner = self.inner();
        let (Some(first), Some(last)) = (inner.snapshots.front(), inner.snapshots.back()) else {
            return Held::NoData;
        };
        let window = TimeDelta::from_std(window).unwrap_or(TimeDelta::MAX);
        if last.at - first.at < window {
            return Held::NoData;
        }
        let mut all = true;
        for s in inner.snapshots.iter().filter(|s| last.at - s.at <= window) {
            match pred(s.as_ref()) {
                None => return Held::NoData,
                Some(v) => all &= v,
            }
        }
        if all { Held::Yes } else { Held::No }
    }

    /// How much the counter `value` reads rose over the last `window`:
    /// the newest value less the value at the window's start. A counter
    /// starts at zero with the process, so before the ring spans `window`
    /// (and has dropped nothing) the rise is the newest value. `None` when
    /// the newest snapshot lacks the series.
    #[must_use]
    pub fn rise(&self, window: Duration, value: impl Fn(&Snapshot) -> Option<f64>) -> Option<f64> {
        let inner = self.inner();
        let last = inner.snapshots.back()?;
        let now = value(last.as_ref())?;
        let window = TimeDelta::from_std(window).unwrap_or(TimeDelta::MAX);
        let start = inner.snapshots.iter().rev().find(|s| last.at - s.at >= window);
        let base = match start {
            Some(s) => value(s.as_ref()).unwrap_or(0.0),
            None if inner.evicted => inner.snapshots.front().and_then(|s| value(s.as_ref())).unwrap_or(0.0),
            None => 0.0,
        };
        Some((now - base).max(0.0))
    }

    /// The counter's rise per second over about the last `window` (the
    /// whole ring when it is shorter); `None` before two snapshots.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn rate(&self, window: Duration, value: impl Fn(&Snapshot) -> Option<f64>) -> Option<f64> {
        let inner = self.inner();
        let last = inner.snapshots.back()?;
        let w = TimeDelta::from_std(window).unwrap_or(TimeDelta::MAX);
        let start = inner.snapshots.iter().rev().find(|s| last.at - s.at >= w).or_else(|| inner.snapshots.front())?;
        let secs = (last.at - start.at).num_milliseconds() as f64 / 1000.0;
        if secs <= 0.0 {
            return None;
        }
        Some(((value(last.as_ref())? - value(start.as_ref()).unwrap_or(0.0)) / secs).max(0.0))
    }
}

/// What the health pages read besides the database and the settings.
/// Every part is optional: a missing one makes its checks "no data".
#[derive(Clone, Default)]
pub struct HealthInputs {
    pub metrics: Option<Arc<dyn MetricsText>>,
    pub ring: Arc<Ring>,
    pub redis: Option<ConnectionManager>,
    pub consumer: Option<Arc<ConsumerStatus>>,
    pub audit: Option<AuditLatch>,
    pub schema: Option<SchemaStatus>,
    pub farsight: Option<Farsight>,
    /// The moderation services' label streams.
    pub moderation: Option<Statuses>,
    /// The public-indexing switch serve runs: full indexing's status, its
    /// trial, the relays' tiers and the crawl.
    pub public: Option<crate::indexing::PublicIndexing>,
    /// The counts folder serve runs.
    pub counts: Option<Arc<crate::counts::FoldStatus>>,
    /// The moderation services' kept profiles and label definitions.
    pub profiles: Option<crate::moderation::profiles::Profiles>,
    /// Who may use Cairn Mod Reveal: the label service's kept Reveal
    /// holders and the Umbrae labeler groups' lists.
    pub aster_holders: Option<crate::aster::holders::RevealHolders>,
    /// Umbrae, when `[umbrae]` is on.
    pub(crate) umbrae: Option<crate::private_tier::umbrae::health::UmbraeHealth>,
    /// Verification badges (used while `verification.enabled` is on).
    pub verification: Option<crate::verification::cairn::CairnVerifier>,
}

impl HealthInputs {
    /// The watched series now, rendered afresh; `None` without metrics.
    #[must_use]
    pub fn now(&self) -> Option<Snapshot> {
        self.metrics.as_ref().map(|m| Snapshot::from_text(&m.render(), Utc::now()))
    }
}

/// How a check stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Red,
    Amber,
    Info,
    NoData,
    Ok,
}

impl Level {
    /// The class and word a page shows.
    #[must_use]
    pub fn class(self) -> &'static str {
        match self {
            Self::Red => "red",
            Self::Amber => "amber",
            Self::Info => "info",
            Self::NoData => "nodata",
            Self::Ok => "fine",
        }
    }

    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Red => "Problem",
            Self::Amber => "Warning",
            Self::Info => "Note",
            Self::NoData => "No data",
            Self::Ok => "Fine",
        }
    }

    /// Whether Home lists it under "needs attention".
    #[must_use]
    pub fn needs_attention(self) -> bool {
        matches!(self, Self::Red | Self::Amber)
    }
}

/// An action offered beside a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// `resync --private-and-members` (typed), beside a held gap.
    Resync,
}

/// One check of §9.2.
#[derive(Debug, Clone, PartialEq)]
pub struct Check {
    /// Its name on the page.
    pub name: &'static str,
    pub level: Level,
    /// What it says now.
    pub text: String,
    /// Where to act, when somewhere.
    pub link: Option<(&'static str, &'static str)>,
    pub action: Option<Action>,
}

impl Check {
    fn new(name: &'static str, level: Level, text: impl Into<String>) -> Self {
        Self { name, level, text: text.into(), link: None, action: None }
    }

    fn link(mut self, href: &'static str, label: &'static str) -> Self {
        self.link = Some((href, label));
        self
    }

    fn no_data(name: &'static str, why: &str) -> Self {
        Self::new(name, Level::NoData, format!("No data: {why}"))
    }
}

/// What the checks read besides the ring.
#[derive(Debug, Clone, Default)]
pub struct Inputs {
    pub db: Option<bool>,
    pub redis: Option<bool>,
    pub audit_ok: Option<bool>,
    pub gap_blocked: Option<bool>,
    /// Failed jobs Prism would still run (actionable-warnings design §5.1).
    pub failed_jobs: Option<i64>,
    /// Accounts Prism follows whose jobs ended `unavailable`.
    pub unavailable_accounts: Option<i64>,
    pub members_not_ready: Option<i64>,
    pub set_aside: usize,
    pub waiting: usize,
    /// Settings set aside at this start (key, problem): Prism started
    /// without them.
    pub started_without: Vec<(String, String)>,
    /// The schema task: back-fill done, indexes ready.
    pub schema: Option<(bool, bool)>,
    /// `firehose.lag_warn_entries`.
    pub lag_warn_entries: u64,
    /// The relays the configuration names, so a relay never heard from
    /// still has a line.
    pub relays: Vec<String>,
    /// `firehose.private_relays`: private reads wait for every one of them,
    /// so one that has never reported is a problem, not a warning.
    pub private_relays: Vec<String>,
    /// The disks (§10.1), read now.
    pub disks: Option<super::stats::Disks>,
    /// The highest account id handed out ([`ACCOUNT_IDS_SQL`]).
    pub account_ids: Option<i64>,
    /// `storage.budget_bytes`; `None` when no budget is set.
    pub budget_bytes: Option<u64>,
    /// The moderation services' label streams.
    pub moderation: Option<ModerationInputs>,
    /// Kryphocron post values due for fetching over 24 hours and not given
    /// up.
    pub values_overdue: Option<i64>,
    /// The moderation services' kept profiles and label definitions.
    pub profiles: Option<crate::moderation::profiles::Profiles>,
    /// The label service and its last check.
    pub label_requests: Option<LabelRequestFacts>,
    /// Who may use Cairn Mod Reveal: the label service's kept Reveal
    /// holders.
    pub aster_holders: Option<crate::aster::holders::RevealHolders>,
}

/// The "Reveal (Moderation)" check: fine without a label service and
/// while the label service's list reads well; a note before the first
/// read, while the service does not serve the list, and for a failure
/// under an hour old; a warning when reading it has failed for over an
/// hour. Never a problem.
#[must_use]
pub fn reveal_holders_check(h: Option<&crate::aster::holders::RevealHolders>, now: DateTime<Utc>) -> Check {
    use crate::aster::holders::outcome;

    const NAME: &str = "Reveal (Moderation)";
    let Some(h) = h else {
        return Check::no_data(NAME, "who may use it is not connected to these pages.");
    };
    let Some(service) = h.service() else {
        return Check::new(NAME, Level::Ok, "No label service is set: no cairn team's Reveal list is read.");
    };
    let Some(c) = h.copy() else {
        return Check::new(NAME, Level::Info, format!("{service}'s Reveal list has not been read yet: it grants nobody.")).link(REVEAL_LINK.0, REVEAL_LINK.1);
    };
    let kept = if c.read() { "the last list read is used" } else { "it grants nobody" };
    let check = match c.outcome.as_str() {
        outcome::OK => {
            let n = c.holders.len();
            Check::new(NAME, Level::Ok, format!("{service}'s team names {n} moderator{}.", if n == 1 { "" } else { "s" }))
        }
        outcome::NOT_SERVED => Check::new(NAME, Level::Info, format!("{service} does not serve its Reveal list: {kept}.")),
        word if c.failing_since.is_some_and(|t| now - t > TimeDelta::hours(1)) => {
            Check::new(NAME, Level::Amber, format!("Reading {service}'s Reveal list has failed ({word}) for over an hour: {kept}."))
        }
        word => Check::new(NAME, Level::Info, format!("Reading {service}'s Reveal list failed ({word}): {kept}.")),
    };
    check.link(REVEAL_LINK.0, REVEAL_LINK.1)
}

/// Where the Reveal (Moderation) check links, and the link's words.
const REVEAL_LINK: (&str, &str) = ("/admin/modules/aster", "Reveal (Moderation)");

/// What the Label requests check reads.
#[derive(Debug, Clone, Default)]
pub struct LabelRequestFacts {
    /// `moderation.label_service`, when set.
    pub service: Option<String>,
    pub check: Option<crate::moderation::label_service::CheckState>,
    /// When the check has not ended `ok` since.
    pub failing_since: Option<DateTime<Utc>>,
    /// Whether the last three sends were each refused with `401`.
    pub last_three_unauthorized: bool,
}

/// The "Label requests" check: a note while Prism applies its own labels,
/// before the first check, and while the service does not serve its
/// permissions list; fine when the last check is `ok`; a warning when
/// Prism's role lacks something, Prism is not on the team, its token is
/// refused, the check has failed for over an hour, or the last three
/// sends were refused as unauthorized. Never a problem.
#[must_use]
pub fn label_requests_check(f: Option<&LabelRequestFacts>, now: DateTime<Utc>) -> Check {
    use crate::moderation::label_service::CheckOutcome;

    const NAME: &str = "Label requests";
    let Some(f) = f else {
        return Check::no_data(NAME, "the label service is not connected to these pages.");
    };
    let Some(service) = &f.service else {
        return Check::new(NAME, Level::Info, "Prism applies its own labels.");
    };
    if f.last_three_unauthorized {
        return Check::new(NAME, Level::Amber, format!("The last three label requests to {service} were refused: Prism's role there does not allow them.")).link("/admin/labels", "Labels");
    }
    let check = match &f.check {
        None => Check::new(NAME, Level::Info, format!("Labels go to {service}; not checked yet.")),
        Some(c) => match &c.outcome {
            CheckOutcome::Ok(_) => Check::new(NAME, Level::Ok, format!("Labels go to {service}, which takes Prism's requests.")),
            CheckOutcome::NotServed => Check::new(NAME, Level::Info, format!("{service} does not serve its permissions list yet; labels are still sent.")),
            CheckOutcome::Missing(names) => Check::new(NAME, Level::Amber, format!("Prism's role on {service} lacks {}.", names.join(", "))),
            CheckOutcome::NotMember => Check::new(NAME, Level::Amber, format!("Prism is not on {service}'s team.")),
            CheckOutcome::Refused => Check::new(NAME, Level::Amber, format!("{service} did not accept Prism's token.")),
            CheckOutcome::Failed(why) if f.failing_since.is_some_and(|t| now - t > TimeDelta::hours(1)) => {
                Check::new(NAME, Level::Amber, format!("Checking {service} has failed for over an hour ({why})."))
            }
            CheckOutcome::Failed(why) => Check::new(NAME, Level::Info, format!("Checking {service} failed ({why})."))
        },
    };
    check.link("/admin/labels", "Labels")
}

/// The Label requests check's facts, read now.
pub async fn label_request_facts(state: &AdminState) -> Option<LabelRequestFacts> {
    let Some(service) = state.settings.running.moderation.label_service().map(str::to_string) else {
        return Some(LabelRequestFacts::default());
    };
    let check = crate::moderation::label_service::read_check_state(&state.pool, &service).await.ok()?;
    let statuses: Vec<Option<i64>> = sqlx::query_scalar(
        "SELECT (result->>'status')::bigint FROM admin_commands WHERE command IN ('label add', 'label remove') AND result->>'service' = $1 \
         AND state IN ('done', 'failed') ORDER BY finished_at DESC, id DESC LIMIT 3",
    )
    .bind(&service)
    .fetch_all(&state.pool)
    .await
    .ok()?;
    let failing_since = check.as_ref().and_then(|c| c.since);
    Some(LabelRequestFacts {
        service: Some(service),
        check,
        failing_since,
        last_three_unauthorized: statuses.len() == 3 && statuses.iter().all(|s| *s == Some(401)),
    })
}

/// What the two moderation label checks read.
#[derive(Debug, Clone, Default)]
pub struct ModerationInputs {
    /// Every source, of both roles.
    pub sources: Vec<SourceStatus>,
    /// Per service, unverified labels stored in the last 24 hours; `None`
    /// when the count did not finish.
    pub unverified_day: Option<Vec<(String, i64)>>,
    /// Takedowns of subjects public services take (accounts and public
    /// records) removing or restoring for over an hour that are not
    /// waiting on a PDS and not failing; `None` when the count did not
    /// finish.
    pub overdue: Option<i64>,
    /// The same for kryphocron records.
    pub overdue_kryphocron: Option<i64>,
    /// Takedowns of those subjects removing or restoring for over an hour
    /// whose latest attempt failed at Prism's end, waiting on a PDS or not
    /// ([`crate::moderation::takedowns::FAILING_SQL`]).
    pub failing: Option<i64>,
    /// The same for kryphocron records.
    pub failing_kryphocron: Option<i64>,
}

/// A service disconnected, or behind its stream's head, this long fails
/// its check.
pub const MODERATION_DISCONNECTED_MAX: TimeDelta = TimeDelta::minutes(5);

/// The moderation label check of one role's services ("Moderation labels"
/// for `moderation.services`, "Kryphocron moderation labels" for
/// `moderation.kryphocron_services`): it fails while one of them is stuck
/// on a frame, has been disconnected over 5 minutes, has been behind its
/// stream's head over 5 minutes (counted from when it fell behind, so time
/// disconnected counts), brought a label whose signature did not verify or
/// for a subject its list does not take in the last 24 hours, or while a
/// takedown of the role's subjects has been removing or restoring for over
/// an hour and either is not waiting on its PDS or failed at Prism's end on
/// its latest attempt (each row counted once, as failing or as overdue).
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn moderation_check(m: Option<&ModerationInputs>, role: Role, now: DateTime<Utc>) -> Check {
    let (name, which) = match role {
        Role::Public => ("Moderation labels", "moderation service"),
        Role::Kryphocron => ("Kryphocron moderation labels", "kryphocron moderation service"),
    };
    let Some(m) = m else {
        return Check::no_data(name, "the label streams are not connected to these pages.");
    };
    let mut problems = Vec::new();
    let (overdue, failing) = match role {
        Role::Public => (m.overdue, m.failing),
        Role::Kryphocron => (m.overdue_kryphocron, m.failing_kryphocron),
    };
    if let Some(n) = overdue.filter(|n| *n > 0) {
        problems.push(format!("{n} takedown{} removing or restoring for over an hour.", if n == 1 { " has been" } else { "s have been" }));
    }
    if let Some(n) = failing.filter(|n| *n > 0) {
        problems.push(format!(
            "{n} takedown{} removing or restoring for over an hour failed in Prism on {} latest attempt.",
            if n == 1 { "" } else { "s" },
            if n == 1 { "its" } else { "their" }
        ));
    }
    let sources: Vec<&SourceStatus> = m.sources.iter().filter(|s| s.role == role).collect();
    if sources.is_empty() && problems.is_empty() {
        return Check::new(name, Level::Ok, format!("No {which} is configured."));
    }
    for s in sources {
        if let Connection::Stuck { cursor } = s.connection {
            problems.push(format!("{} is stuck at cursor {cursor}: a frame it sent does not decode.", s.did));
        } else if let Some(since) = s.disconnected_since.filter(|t| now - *t > MODERATION_DISCONNECTED_MAX) {
            let why = match &s.connection {
                Connection::NoEndpoint { reason } => format!(" (its document names no usable endpoint: {reason})"),
                _ => String::new(),
            };
            problems.push(format!("{} has not been connected for {}{why}.", s.did, minutes((now - since).num_seconds() as f64)));
        } else if let Some(since) = s.behind_since.filter(|t| s.disconnected_since.is_none() && now - *t > MODERATION_DISCONNECTED_MAX) {
            let what = match role {
                Role::Public => "",
                Role::Kryphocron => ": a takedown it has issued may not apply yet",
            };
            problems.push(format!("{} has been behind for {}{what}.", s.did, minutes((now - since).num_seconds() as f64)));
        }
        let stored = m.unverified_day.as_ref().and_then(|u| u.iter().find(|(d, _)| *d == s.did)).is_some_and(|(_, n)| *n > 0);
        let heard = s.last_rejected_at.is_some_and(|t| now - t <= TimeDelta::hours(24));
        if stored || heard {
            problems.push(format!("{} sent a label whose signature did not verify in the last 24 hours.", s.did));
        }
        if s.last_misrouted_at.is_some_and(|t| now - t <= TimeDelta::hours(24)) {
            let n = s.misrouted;
            problems.push(format!("{} sent {n} label{} for subjects its list does not take: check that it is in the right list.", s.did, if n == 1 { "" } else { "s" }));
        }
    }
    if problems.is_empty() {
        Check::new(name, Level::Ok, format!("Every {which}'s label stream is working.")).link("/admin/labels", "Labels")
    } else {
        Check::new(name, Level::Red, problems.join(" ")).link("/admin/labels", "Labels")
    }
}

/// The "Moderation services' label definitions" check: fine while every
/// configured service's last read ended well; a warning when one has been
/// refused, failed, did not check or had no endpoint for over an hour, or
/// has not been read an hour after the start; a note when the only fault is
/// a service that publishes no definitions, or one not failing an hour yet.
#[must_use]
pub fn definitions_check(p: Option<&crate::moderation::profiles::Profiles>, now: DateTime<Utc>) -> Check {
    use crate::moderation::profiles::outcome;

    const NAME: &str = "Moderation services' label definitions";
    let Some(p) = p else {
        return Check::no_data(NAME, "the moderation services' profiles are not connected to these pages.");
    };
    let sources = p.in_order();
    if sources.is_empty() {
        return Check::new(NAME, Level::Ok, "No moderation service is configured.");
    }
    let hour = TimeDelta::hours(1);
    let (mut amber, mut info) = (Vec::new(), Vec::new());
    for (did, _, kept) in sources {
        let Some(k) = kept.filter(|k| k.checked_at.is_some()) else {
            if p.started().is_some_and(|t| now - t > hour) {
                amber.push(format!("{did} has not been read since the start."));
            } else {
                info.push(format!("{did} has not been read yet."));
            }
            continue;
        };
        if k.read_ok() {
            continue;
        }
        if k.outcome == outcome::NOT_SERVED || k.outcome == outcome::NOT_FOUND {
            info.push(format!("{did} does not publish its label definitions; its labels still apply."));
        } else if k.failing_since.is_some_and(|t| now - t > hour) {
            amber.push(format!("Reading {did}'s label definitions has failed ({}) since {}.", k.outcome, super::pages::when(k.failing_since.unwrap_or(now))));
        } else {
            info.push(format!("Reading {did}'s label definitions failed ({}).", k.outcome));
        }
    }
    let check = if !amber.is_empty() {
        amber.extend(info);
        Check::new(NAME, Level::Amber, amber.join(" "))
    } else if !info.is_empty() {
        Check::new(NAME, Level::Info, info.join(" "))
    } else {
        Check::new(NAME, Level::Ok, "Every moderation service's label definitions are read.")
    };
    check.link("/admin/labels", "Labels")
}

/// The account ids the database can hand out: `dids.id` is an `integer`
/// (`i32::MAX`).
pub const ACCOUNT_ID_LIMIT: i64 = 2_147_483_647;
/// From this share of [`ACCOUNT_ID_LIMIT`] used the Account ids check warns.
pub const ACCOUNT_IDS_WARN: f64 = 0.5;
/// The highest account id handed out: the sequence's last value, which
/// counts ids a rolled-back insert spent too. One read, no scan.
pub const ACCOUNT_IDS_SQL: &str = "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM dids_id_seq";

/// A share of the account ids in words, finer under 1%.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub fn id_share(used: i64) -> String {
    let ratio = used as f64 / ACCOUNT_ID_LIMIT as f64;
    if ratio > 0.0 && ratio < 0.01 { format!("{:.2}%", ratio * 100.0) } else { percent(ratio) }
}

/// The Account ids check: every account Prism stores gets an id, and the
/// ids run out at [`ACCOUNT_ID_LIMIT`]; past half it warns.
#[allow(clippy::cast_precision_loss)]
fn account_ids_check(used: Option<i64>) -> Check {
    const NAME: &str = "Account ids";
    let Some(used) = used else {
        return Check::no_data(NAME, "the count did not finish in time.");
    };
    let text = format!("{} of {} account ids are used ({}).", count(used as f64), count(ACCOUNT_ID_LIMIT as f64), id_share(used));
    let check = if used as f64 >= ACCOUNT_ID_LIMIT as f64 * ACCOUNT_IDS_WARN {
        Check::new(NAME, Level::Amber, format!("{text} Over half are used; when they run out Prism cannot store new accounts."))
    } else {
        Check::new(NAME, Level::Ok, text)
    };
    check.link("/admin/storage", "Storage")
}

/// The Storage budget check: amber while no budget is set, since nothing
/// can warn before the disk fills; set, the database against it, amber
/// and red at the sampler's thresholds.
#[allow(clippy::cast_precision_loss)]
fn budget_check(budget_bytes: Option<u64>, db_size: Option<f64>) -> Check {
    const NAME: &str = "Storage budget";
    const STORAGE: &str = "/admin/storage";
    let Some(budget) = budget_bytes.filter(|b| *b > 0) else {
        return Check::new(
            NAME,
            Level::Amber,
            "No storage budget is set, so Prism cannot warn you before the disk fills. Set one on Storage: the space the database may use, leaving room for the disk's other uses.",
        )
        .link(STORAGE, "Storage");
    };
    let Some(size) = db_size else {
        return Check::no_data(NAME, "not measured yet (every 5 minutes).");
    };
    let r = size / budget as f64;
    let text = format!("The database is at {} of its budget ({} of {}).", percent(r), super::pages::bytes(size), super::pages::bytes(budget as f64));
    let level = match crate::db::sampler::budget_level(r) {
        crate::db::sampler::BudgetLevel::Critical => Level::Red,
        crate::db::sampler::BudgetLevel::Warn => Level::Amber,
        crate::db::sampler::BudgetLevel::Ok => Level::Ok,
    };
    let check = Check::new(NAME, level, text);
    if level == Level::Ok { check } else { check.link(STORAGE, "Storage") }
}

/// Under this share free a disk is red (§9.2).
pub const DISK_RED_FREE: f64 = 0.02;
/// Under this share free a disk is amber.
pub const DISK_AMBER_FREE: f64 = 0.10;
/// Under this many bytes free a disk is amber: 5 GB.
pub const DISK_AMBER_BYTES: u64 = 5_000_000_000;

/// The Disk check (§9.2): the fullest disk against the thresholds.
#[allow(clippy::cast_precision_loss)]
fn disk_check(disks: Option<&super::stats::Disks>) -> Check {
    const NAME: &str = "Disk";
    let Some(d) = disks else {
        return Check::no_data(NAME, "the disks are not connected to these pages.");
    };
    let Some(fullest) = d.fullest() else {
        return Check::no_data(NAME, "Prism cannot see any of its disks.");
    };
    let free = fullest.space.free;
    let free_share = 1.0 - fullest.space.used_ratio();
    let text = format!("The disk holding {} has {} free ({} free).", fullest.holds_words(), super::pages::bytes(free as f64), percent(free_share));
    let unseen = if d.not_visible.is_empty() {
        String::new()
    } else {
        format!(" Prism cannot see the disk of {}.", super::stats::join_words(&d.not_visible))
    };
    let check = if free_share < DISK_RED_FREE {
        Check::new(NAME, Level::Red, text)
    } else if free_share < DISK_AMBER_FREE || free < DISK_AMBER_BYTES {
        Check::new(NAME, Level::Amber, text)
    } else {
        Check::new(NAME, Level::Ok, format!("{text}{unseen}"))
    };
    check.link("/admin/storage", "Storage")
}

const FIVE_MIN: Duration = Duration::from_secs(300);
const TWO_MIN: Duration = Duration::from_secs(120);
const FIFTEEN_MIN: Duration = Duration::from_secs(900);
const HOUR: Duration = Duration::from_secs(3600);

/// A duration in minutes, in words.
#[must_use]
pub fn minutes(secs: f64) -> String {
    let m = (secs / 60.0).round();
    if m <= 1.0 { "about a minute".to_string() } else { format!("{m:.0} minutes") }
}

/// A count in words.
#[must_use]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn count(n: f64) -> String {
    let n = n.max(0.0).round() as u64;
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// A percentage of a ratio.
fn percent(ratio: f64) -> String {
    format!("{:.0}%", ratio * 100.0)
}

fn yes_no_check(name: &'static str, ok: Option<bool>, bad: &str, fine: &str, why: &str) -> Check {
    match ok {
        None => Check::no_data(name, why),
        Some(true) => Check::new(name, Level::Ok, fine),
        Some(false) => Check::new(name, Level::Red, bad),
    }
}

/// The checks of §9.2, in that order.
#[must_use]
#[allow(clippy::too_many_lines, clippy::cast_precision_loss)]
pub fn checks(i: &Inputs, ring: &Ring) -> Vec<Check> {
    let latest = ring.latest();
    let mut out = vec![
        yes_no_check("Database", i.db, "Prism cannot reach its database.", "Prism can reach its database.", "not checked."),
        yes_no_check("Redis", i.redis, "Prism cannot reach Redis.", "Prism can reach Redis.", "Redis is not connected to these pages."),
        yes_no_check(
            "Audit guard",
            i.audit_ok,
            "Prism stopped because its kryphocron post audit log failed. Restart Prism; if it happens again, the logs say why.",
            "The kryphocron post audit log is working.",
            "the audit guard is not connected to these pages.",
        ),
    ];

    out.push(match ring.held_for(TWO_MIN, |s| s.sum(crate::firehose::consumer::METRIC_GROUP_PRESENT).map(|v| v < 0.5)) {
        Held::NoData => Check::no_data("Stream reader", "Prism needs two minutes of readings first."),
        Held::Yes => Check::new("Stream reader", Level::Red, "Prism is not reading the network stream."),
        Held::No => Check::new("Stream reader", Level::Ok, "Prism is reading the network stream."),
    });

    let mut gap = match i.gap_blocked {
        None => Check::no_data("Held gap", "the stream reader is not connected to these pages."),
        Some(false) => Check::new("Held gap", Level::Ok, "No part of the network stream was missed."),
        Some(true) => Check::new("Held gap", Level::Red, "Prism missed part of the network stream. Kryphocron posts are held until a re-sync."),
    };
    if i.gap_blocked == Some(true) {
        gap = gap.link("/admin/health", "Health");
        gap.action = Some(Action::Resync);
    }
    out.push(gap);

    let lag = latest.as_ref().and_then(|s| s.sum(crate::firehose::consumer::METRIC_LAG));
    #[allow(clippy::cast_precision_loss)]
    let warn = i.lag_warn_entries as f64;
    out.push(match ring.held_for(FIVE_MIN, |s| s.sum(crate::firehose::consumer::METRIC_LAG).map(|v| v > warn)) {
        Held::NoData => Check::no_data("Backlog", "Prism needs five minutes of readings first."),
        Held::Yes => Check::new("Backlog", Level::Amber, format!("Prism is {} records behind the network.", count(lag.unwrap_or(0.0)))),
        Held::No => Check::new("Backlog", Level::Ok, format!("Prism is keeping up ({} records waiting).", count(lag.unwrap_or(0.0)))),
    });

    // One line per relay: the configured ones, and any other the metric names.
    let mut relays: Vec<String> = i.relays.clone();
    if let Some(s) = &latest {
        for (relay, _) in s.by(crate::firehose::watermark::METRIC_DELAY, "relay") {
            if !relays.contains(&relay) {
                relays.push(relay);
            }
        }
    }
    relays.sort();
    for relay in relays {
        let delay_of = |s: &Snapshot| s.sum_where(crate::firehose::watermark::METRIC_DELAY, "relay", &relay);
        let now = latest.as_ref().and_then(|s| delay_of(s.as_ref()));
        let held = ring.held_for(FIVE_MIN, |s| delay_of(s).map(|d| d > 120.0));
        let private = i.private_relays.contains(&relay);
        let check = match (held, now) {
            (Held::NoData, _) => Check::no_data("Relay delay", &format!("{relay}: Prism needs five minutes of readings first.")),
            // No watermark, persisted or new: the relay has never reported.
            (Held::Yes, Some(d)) if d.is_infinite() && private => Check::new(
                "Relay delay",
                Level::Red,
                format!(
                    "{relay} has never reported. Kryphocron posts wait for it, so every private read misses as stale. \
                     Start its relay reader, or remove it from firehose.private_relays in app.toml and restart Prism; \
                     it cannot be changed here."
                ),
            ),
            (Held::Yes, Some(d)) if d.is_infinite() => Check::new("Relay delay", Level::Amber, format!("{relay} has never reported.")),
            (Held::Yes, d) if private => Check::new(
                "Relay delay",
                Level::Amber,
                format!("{relay} is {} behind; kryphocron posts newer than that miss as stale.", minutes(d.unwrap_or(0.0))),
            ),
            (Held::Yes, d) => Check::new("Relay delay", Level::Amber, format!("{relay} is {} behind.", minutes(d.unwrap_or(0.0)))),
            (Held::No, Some(d)) if d.is_finite() => Check::new("Relay delay", Level::Ok, format!("{relay} is up to date ({} s behind).", d.round())),
            (Held::No, _) => Check::new("Relay delay", Level::Ok, format!("{relay} is up to date.")),
        };
        // Relays shows each relay, and the private ones read-only.
        out.push(check.link("/admin/relays", "Relays"));
    }

    out.push(match ring.rise(HOUR, |s| s.sum(crate::firehose::deadletter::METRIC_DEAD_LETTERS)) {
        None => Check::no_data("Unprocessed records", "none have been counted since Prism started."),
        Some(n) if n > 0.0 => Check::new("Unprocessed records", Level::Amber, format!("{} records could not be processed in the last hour.", count(n))).link("/admin/problems", "See them"),
        Some(_) => {
            // Actionable-warnings design §7.1: malformed records that could
            // not matter are set aside, not listed.
            let set_aside = match ring.rise(HOUR, |s| s.sum(crate::firehose::deadletter::METRIC_MALFORMED_DROPPED)) {
                Some(n) if n > 0.0 => {
                    let one = (n - 1.0).abs() < 0.5;
                    format!(
                        " {} malformed record{} from accounts Prism does not keep {} set aside.",
                        count(n),
                        if one { "" } else { "s" },
                        if one { "was" } else { "were" }
                    )
                }
                _ => String::new(),
            };
            Check::new("Unprocessed records", Level::Ok, format!("Every record in the last hour was processed.{set_aside}")).link("/admin/problems", "Problems")
        }
    });

    out.push(match ring.rise(FIFTEEN_MIN, |s| s.sum(crate::firehose::gap::METRIC_GAPS)) {
        None => Check::no_data("Trim gap", "none have been counted since Prism started."),
        Some(n) if n > 0.0 => Check::new("Trim gap", Level::Red, "Network records were dropped before Prism read them."),
        Some(_) => Check::new("Trim gap", Level::Ok, "No network records were dropped in the last 15 minutes."),
    });

    out.push(budget_check(i.budget_bytes, latest.as_ref().and_then(|s| s.sum(crate::db::sampler::METRIC_DB_SIZE))));

    // Writers waiting for a pooled connection.
    let acquire_p95 = |s: &Snapshot| s.sum_where_all(crate::db::pool::METRIC_ACQUIRE, &[("quantile", "0.95")]);
    out.push(match ring.held_for(FIVE_MIN, |s| acquire_p95(s).map(|v| v > 0.05)) {
        Held::NoData => Check::no_data("Database connections", "no writer has waited for a connection yet, or Prism needs five minutes of readings first."),
        Held::Yes => Check::new(
            "Database connections",
            Level::Amber,
            format!(
                "Writers have waited {} ms for a database connection (95th percentile) for five minutes. Raise db.pool_size, and the database server's max_connections with it.",
                latest.as_ref().and_then(|s| acquire_p95(s)).map_or(0.0, |v| (v * 1000.0).round())
            ),
        ),
        Held::No => Check::new("Database connections", Level::Ok, "Writers get a database connection without waiting."),
    });

    out.push(account_ids_check(i.account_ids));

    out.push(match latest.as_ref().and_then(|s| s.sum(crate::db::sampler::METRIC_REDIS_RATIO)) {
        None => Check::no_data("Redis memory", "not measured yet, or Redis has no memory limit."),
        Some(r) if r >= 0.8 => Check::new("Redis memory", Level::Amber, format!("Redis is at {} of its memory; at 100% Prism stops reading the network.", percent(r))),
        Some(r) => Check::new("Redis memory", Level::Ok, format!("Redis is at {} of its memory.", percent(r))),
    });

    out.push(disk_check(i.disks.as_ref()));

    // Actionable-warnings design §5.1: only failed jobs Prism would still
    // run count; an account that is not there is not a failure.
    out.push(match i.failed_jobs {
        None => Check::no_data("Failed jobs", "the count did not finish in time."),
        Some(n) if n > 0 => Check::new(
            "Failed jobs",
            Level::Amber,
            format!("{} sync job{} failed after trying again several times. See what went wrong.", count(n as f64), if n == 1 { "" } else { "s" }),
        )
        .link("/admin/jobs", "See them"),
        Some(_) => {
            let unavailable = match i.unavailable_accounts {
                Some(u) if u > 0 => format!(
                    " {} account{} could not be read because {} deleted, taken down or deactivated; Prism reads {} again if {} back.",
                    count(u as f64),
                    if u == 1 { "" } else { "s" },
                    if u == 1 { "it is" } else { "they are" },
                    if u == 1 { "it" } else { "them" },
                    if u == 1 { "it comes" } else { "they come" },
                ),
                _ => String::new(),
            };
            Check::new("Failed jobs", Level::Ok, format!("No sync job has failed.{unavailable}")).link("/admin/jobs", "Jobs")
        }
    });

    out.push(match i.members_not_ready {
        None => Check::no_data("Members not ready", "the count did not finish in time."),
        Some(n) if n > 0 => Check::new(
            "Members not ready",
            Level::Amber,
            format!("{n} member{} not finished their first sync after a day.", if n == 1 { " has" } else { "s have" }),
        )
        .link("/admin/members", "Members"),
        Some(_) => Check::new("Members not ready", Level::Ok, "Every member added over a day ago has finished their first sync."),
    });

    out.push(match ring.held_for(FIVE_MIN, |s| Some(s.sum(crate::firehose::backfill::METRIC_AUTHZ_STUCK)? > 0.0)) {
        Held::NoData => Check::no_data("Stuck private sync", "nothing has been counted since Prism started, or Prism needs five minutes of readings first."),
        Held::Yes => Check::new("Stuck private sync", Level::Amber, "Private access for some accounts is stuck."),
        Held::No => Check::new("Stuck private sync", Level::Ok, "No account's private access is stuck."),
    });

    out.push(values_check(i.values_overdue));

    out.push(match ring.held_for(FIVE_MIN, |s| s.sum(crate::farsight::gate::METRIC_DOWN).map(|v| v >= 1.0)) {
        Held::NoData => Check::no_data("Farsight", "Farsight is not set up, or Prism needs five minutes of readings first."),
        Held::Yes => Check::new("Farsight", Level::Amber, "Farsight is not answering; block-list blocks may be missing.").link("/admin/blocks", "Blocks"),
        Held::No => Check::new("Farsight", Level::Ok, "Farsight is answering.").link("/admin/blocks", "Blocks"),
    });

    out.push(match ring.rise(FIFTEEN_MIN, |s| s.sum(crate::farsight::lookup::METRIC_AUTH_FAILED)) {
        None => Check::no_data("Farsight sign-in", "no refusal has been counted since Prism started."),
        Some(n) if n > 0.0 => Check::new("Farsight sign-in", Level::Red, "Farsight refuses Prism's token.").link("/admin/blocks", "Blocks"),
        Some(_) => Check::new("Farsight sign-in", Level::Ok, "Farsight accepts Prism's token."),
    });

    out.push(match ring.held_for(FIVE_MIN, |s| s.max(crate::farsight::gate::METRIC_WITHHELD).map(|v| v >= 1.0)) {
        Held::NoData => Check::no_data("Farsight fallback", "Farsight is not set up, or Prism needs five minutes of readings first."),
        Held::Yes => Check::new("Farsight fallback", Level::Amber, "The Farsight fallback is on but not being used.").link("/admin/blocks", "Blocks"),
        Held::No => Check::new("Farsight fallback", Level::Ok, "The Farsight fallback is off, or ready when needed."),
    });

    out.push(moderation_check(i.moderation.as_ref(), Role::Public, Utc::now()));
    out.push(moderation_check(i.moderation.as_ref(), Role::Kryphocron, Utc::now()));
    out.push(definitions_check(i.profiles.as_ref(), Utc::now()));
    out.push(label_requests_check(i.label_requests.as_ref(), Utc::now()));
    out.push(reveal_holders_check(i.aster_holders.as_ref(), Utc::now()));

    out.push(match latest.as_ref().and_then(|s| s.sum(crate::indexing::public_sweep::METRIC_STALLED)) {
        None => Check::no_data("Public data clean-up", "nothing is being deleted, or it has not been measured yet."),
        Some(v) if v >= 1.0 => Check::new("Public data clean-up", Level::Amber, "Deleting public data has stalled.").link("/admin/indexing", "Indexing"),
        Some(_) => Check::new("Public data clean-up", Level::Ok, "Deleting public data is not stalled."),
    });

    out.push(if i.started_without.is_empty() {
        Check::new("Startup", Level::Ok, "Prism started with every setting in use.")
    } else {
        let list: Vec<String> = i.started_without.iter().map(|(key, problem)| format!("{key}: {problem}")).collect();
        Check::new(
            "Startup",
            Level::Red,
            format!(
                "Prism started without {} setting{}, using defaults or with the feature off. Fix them and restart. {}",
                i.started_without.len(),
                if i.started_without.len() == 1 { "" } else { "s" },
                list.join(" · ")
            ),
        )
    });

    out.push(if i.set_aside > 0 {
        Check::new("Settings", Level::Red, format!("{} saved setting{} could not be used.", i.set_aside, if i.set_aside == 1 { "" } else { "s" })).link("/admin/settings#aside", "All settings")
    } else if i.waiting > 0 {
        Check::new("Settings", Level::Info, format!("{} change{} wait for a restart.", i.waiting, if i.waiting == 1 { "" } else { "s" })).link("/admin/settings#waiting", "All settings")
    } else {
        Check::new("Settings", Level::Ok, "Every saved setting is in use.")
    });

    out.push(system_accounts_check(latest.as_deref()));

    out.push(match i.schema {
        None => Check::no_data("Search", "the preparation task is not connected to these pages."),
        Some((true, true)) => Check::new("Search", Level::Ok, "Search is ready."),
        Some(_) => Check::new("Search", Level::Info, "Search is still being prepared."),
    });
    out
}

/// The Kryphocron post values check: it fails while a value has waited over
/// 24 hours to be fetched from its PDS without being given up.
#[allow(clippy::cast_precision_loss)]
fn values_check(overdue: Option<i64>) -> Check {
    const NAME: &str = "Kryphocron post values";
    let check = match overdue {
        None => return Check::no_data(NAME, "the count did not finish in time."),
        Some(n) if n > 0 => Check::new(
            NAME,
            Level::Red,
            format!(
                "{} kryphocron post value{} waited over 24 hours to be fetched from {} PDS.",
                count(n as f64),
                if n == 1 { " has" } else { "s have" },
                if n == 1 { "its" } else { "their" }
            ),
        ),
        Some(_) => Check::new(NAME, Level::Ok, "Every kryphocron post value waiting to be fetched is being fetched."),
    };
    check.link("/admin/storage", "Storage")
}

/// The System accounts check (system-accounts amendment 1 §7), from the
/// state gauge.
fn system_accounts_check(now: Option<&Snapshot>) -> Check {
    const NAME: &str = "System accounts";
    let var = crate::config::ENV_SYSTEM_ACCOUNTS_KEY_HEX;
    let state = now.and_then(|s| {
        crate::system_accounts::STATE_LABELS
            .into_iter()
            .find(|label| s.sum_where(crate::system_accounts::METRIC_STATE, "state", label).is_some_and(|v| v >= 0.5))
    });
    let locked = |what: String| {
        Check::new(
            NAME,
            Level::Red,
            format!("System accounts are off: {what}. Set the key they were sealed with and restart. Account deletions are recorded meanwhile and applied then."),
        )
    };
    match state {
        None => Check::no_data(NAME, "not reported yet."),
        Some("on") => Check::new(NAME, Level::Ok, "System accounts are on."),
        Some("catching_up") => Check::new(
            NAME,
            Level::Amber,
            "System accounts are catching up: applying the account changes seen while they were locked, and waiting for the identity checks of listed accounts. They serve again when done.",
        ),
        Some("locked_unset") => locked(format!("{var} is not set, and lists are stored")),
        Some("locked_mismatch") => locked(format!("{var} is not the key the stored lists were sealed with")),
        Some(_) => Check::new(NAME, Level::Ok, "System accounts are not in use."),
    }
}

/// The failed jobs Health counts (actionable-warnings design §5.1): those of
/// accounts Prism still follows, and `list_sync` jobs of owners with a list
/// still subscribed. A failed job Prism would not run again needs nobody.
pub const FAILED_JOBS_SQL: &str = "SELECT count(*) FROM backfill_jobs j WHERE j.state = 'failed' \
     AND (CASE WHEN j.depth = 'list_sync' \
               THEN EXISTS (SELECT 1 FROM subscribed_lists l WHERE l.owner_did = j.did AND l.state = 'active') \
               ELSE EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = j.did) END)";

/// Accounts Prism follows whose sync jobs ended `unavailable` (§5.1): a DID
/// can have more than one such row.
pub const UNAVAILABLE_ACCOUNTS_SQL: &str = "SELECT count(DISTINCT j.did) FROM backfill_jobs j WHERE j.state = 'unavailable' \
     AND EXISTS (SELECT 1 FROM scope_dids s WHERE s.did = j.did)";

/// One count under a 2-second statement timeout (§6.6); `None` when it
/// fails or runs out of time, so its check says "no data".
pub async fn timed_count(pool: &PgPool, sql: &str) -> Option<i64> {
    let run = async {
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout = '2s'").execute(&mut *tx).await?;
        let n: i64 = sqlx::query_scalar(sql).fetch_one(&mut *tx).await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(n)
    };
    match run.await {
        Ok(n) => Some(n),
        Err(error) => {
            tracing::warn!(event = "admin_health_count_failed", %error, "a health count did not finish");
            None
        }
    }
}

/// Dead rows in the tables that keep their records, by record family: the
/// recompression rewrites each row once and leaves a dead one behind until
/// a vacuum (or a repack) takes it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeadRows {
    pub posts: i64,
    pub profiles: i64,
    pub other: i64,
}

/// [`DeadRows`] now, from Postgres's table statistics, under a 2-second
/// statement timeout; `None` when the read fails.
pub async fn record_dead_rows(pool: &PgPool) -> Option<DeadRows> {
    use crate::db::schema_backfill::{OTHER, POSTS, PROFILES, RecordFamily};
    let names: Vec<&str> = [POSTS, PROFILES, OTHER].iter().flat_map(|f| f.tables.iter().map(|t| t.table)).collect();
    let run = async {
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL statement_timeout = '2s'").execute(&mut *tx).await?;
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT relname::text, coalesce(n_dead_tup, 0) FROM pg_stat_user_tables WHERE schemaname = current_schema() AND relname = ANY($1)",
        )
        .bind(&names)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(rows)
    };
    match run.await {
        Ok(rows) => {
            let of = |family: RecordFamily| rows.iter().filter(|(t, _)| family.tables.iter().any(|f| f.table == t.as_str())).map(|(_, n)| *n).sum::<i64>();
            Some(DeadRows { posts: of(POSTS), profiles: of(PROFILES), other: of(OTHER) })
        }
        Err(error) => {
            tracing::warn!(event = "admin_health_count_failed", %error, "a health count did not finish");
            None
        }
    }
}

/// The inputs that cost no query: the database and Redis probes (each a
/// ping under [`PROBE_TIMEOUT`]), the audit latch, the held gap, the schema
/// task and the relays the configuration names. The counts, the disks and
/// the banners are left empty; [`gather`] adds them, and the Instance page
/// uses these alone.
pub async fn probes(state: &AdminState) -> Inputs {
    let h = &state.health;
    let redis = async {
        match &h.redis {
            Some(r) => Some(probe_redis(r, PROBE_TIMEOUT).await),
            None => None,
        }
    };
    let (db, redis) = tokio::join!(probe_db(&state.pool, PROBE_TIMEOUT), redis);
    let fh = &state.settings.running.firehose;
    let mut relays: Vec<String> = fh.relay_labels.values().cloned().collect();
    relays.sort();
    relays.dedup();
    Inputs {
        db: Some(db),
        redis,
        audit_ok: h.audit.as_ref().map(|a| !a.latched()),
        gap_blocked: h.consumer.as_ref().map(|c| c.gap_blocked()),
        schema: h.schema.as_ref().map(|s| (s.backfill_done(), s.indexes_ready())),
        lag_warn_entries: fh.lag_warn_entries,
        relays,
        private_relays: fh.private_relays.clone(),
        budget_bytes: state.settings.running.storage.budget_bytes,
        ..Inputs::default()
    }
}

/// The label streams' statuses, and their unverified labels of the last 24
/// hours under a 2-second statement timeout.
pub async fn moderation_inputs(state: &AdminState) -> Option<ModerationInputs> {
    let statuses = state.health.moderation.as_ref()?;
    let sources = statuses.all();
    let dids: Vec<String> = sources.iter().map(|s| s.did.clone()).collect();
    let (public_sql, kryphocron_sql) = (crate::moderation::takedowns::overdue_sql(Role::Public), crate::moderation::takedowns::overdue_sql(Role::Kryphocron));
    let (public_failing, kryphocron_failing) = (crate::moderation::takedowns::failing_sql(Role::Public), crate::moderation::takedowns::failing_sql(Role::Kryphocron));
    let (overdue, overdue_kryphocron, failing, failing_kryphocron) = tokio::join!(
        timed_count(&state.pool, &public_sql),
        timed_count(&state.pool, &kryphocron_sql),
        timed_count(&state.pool, &public_failing),
        timed_count(&state.pool, &kryphocron_failing)
    );
    let unverified_day = if dids.is_empty() {
        Some(Vec::new())
    } else {
        let run = async {
            let mut tx = state.pool.begin().await?;
            sqlx::query("SET LOCAL statement_timeout = '2s'").execute(&mut *tx).await?;
            let rows: Vec<(String, i64)> = sqlx::query_as(
                "SELECT src, count(*) FROM external_labels WHERE src = ANY($1) AND NOT verified AND received_at > now() - interval '24 hours' GROUP BY src",
            )
            .bind(&dids)
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(rows)
        };
        match run.await {
            Ok(rows) => Some(rows),
            Err(error) => {
                tracing::warn!(event = "admin_health_count_failed", %error, "a health count did not finish");
                None
            }
        }
    };
    Some(ModerationInputs { sources, unverified_day, overdue, overdue_kryphocron, failing, failing_kryphocron })
}

/// The checks now: the probes and the two counts run at once, the rest is
/// read from memory and the ring. `banners` are the signed-in page's.
pub async fn gather(state: &AdminState, banners: Banners) -> Vec<Check> {
    let (base, failed_jobs, unavailable_accounts, members_not_ready, account_ids, moderation, values_overdue, label_requests) = tokio::join!(
        probes(state),
        timed_count(&state.pool, FAILED_JOBS_SQL),
        timed_count(&state.pool, UNAVAILABLE_ACCOUNTS_SQL),
        timed_count(&state.pool, "SELECT count(*) FROM members WHERE ready_at IS NULL AND added_at < now() - interval '24 hours'"),
        timed_count(&state.pool, ACCOUNT_IDS_SQL),
        moderation_inputs(state),
        timed_count(&state.pool, crate::private_tier::stats::OVERDUE_VALUE_REPAIRS_SQL),
        label_request_facts(state),
    );
    let inputs = Inputs {
        moderation,
        values_overdue,
        profiles: state.health.profiles.clone(),
        label_requests,
        aster_holders: state.health.aster_holders.clone(),
        failed_jobs,
        unavailable_accounts,
        members_not_ready,
        account_ids,
        set_aside: banners.set_aside,
        waiting: banners.waiting,
        started_without: crate::config::lenient::notices().into_iter().map(|s| (s.key, s.problem)).collect(),
        disks: Some(super::stats::read_disks(&state.disks)),
        ..base
    };
    let mut out = checks(&inputs, &state.health.ring);
    if let Some(status) = &state.health.counts {
        out.push(counts_check(crate::counts::health(status, &state.pool).await));
    }
    out.extend(full_checks(state).await);
    out.extend(umbrae_checks(state.health.umbrae.as_ref()).await);
    out
}

/// The Umbrae lines (design §18, §26.8): off says so; on,
/// a summary of the hidden-post side (amber without its state key), with
/// warnings for spaces waiting over an hour for a delegation and, without
/// Farsight, blocks a non-member's posts depend on; open Umbrae's counts
/// from the last sweep, amber past `umbrae.open_access.warn_records`; the labelers' line, amber when cairn's
/// list or the pull fails or the pull is stale. Never a refusal.
pub(crate) async fn umbrae_checks(u: Option<&crate::private_tier::umbrae::health::UmbraeHealth>) -> Vec<Check> {
    use crate::private_tier::umbrae::NotRunning;
    use crate::private_tier::umbrae::health::{UmbraeHealth, due_warning};

    const NAME: &str = "Umbrae";
    let link = |c: Check| c.link("/admin/private/umbrae", "Umbrae");
    let Some(u) = u else {
        return Vec::new();
    };
    let umbrae = match u {
        UmbraeHealth::NotRunning(NotRunning::Off) => return Vec::new(),
        UmbraeHealth::Running(umbrae) => umbrae,
    };
    let f = match umbrae.facts().await {
        Ok(f) => f,
        Err(error) => return vec![Check::no_data(NAME, &format!("the Umbrae counts could not be read ({error})"))],
    };
    let mut out = Vec::new();
    if f.hidden {
        let g = &f.groups;
        let summary = format!("{} group{} live, {} due, {} failing, {} stale.", g.live, if g.live == 1 { "" } else { "s" }, g.due, g.failing, g.stale);
        out.push(link(match due_warning(g) {
            Some(w) => Check::new(NAME, Level::Amber, format!("{summary} {w}")),
            None => Check::new(NAME, Level::Ok, summary),
        }));
        out.push(link(if f.farsight {
            Check::new("Umbrae blocks", Level::Ok, "Blocks with accounts that aren't members come from Farsight on each read; a pair Farsight can't answer stays hidden.")
        } else {
            Check::new("Umbrae blocks", Level::Amber, "Farsight is not configured: blocks with accounts that aren't members aren't known, so their Umbrae posts stay hidden, and Umbrae users see little.")
        }));
        let c = &f.open_counts;
        let counted = c.at.map_or_else(|| "not counted yet".to_string(), |t| format!("counted {}", crate::hydration::ts(t)));
        let open = format!(
            "Open Umbrae {}: {} Umbrae user{}; bans: {} held for moderators, {} purged; spaces: {} members', {} Umbrae users'; records: {} members', {} Umbrae users' ({counted}).",
            if f.open { "on" } else { "off" },
            c.users,
            if c.users == 1 { "" } else { "s" },
            c.bans_held,
            c.bans_purged,
            c.spaces_member,
            c.spaces_open,
            c.records_member,
            c.records_open,
        );
        out.push(link(match crate::private_tier::umbrae::health::records_warning(c, f.warn_records) {
            Some(w) => Check::new("Open Umbrae", Level::Amber, format!("{open} {w}")),
            None => Check::new("Open Umbrae", Level::Info, open),
        }));
    } else {
        out.push(link(Check::new(NAME, Level::Amber, "Umbrae posts need APP_UMBRAE_STATE_KEY_HEX; Umbrae labelers run without it.")));
    }
    const LABELERS: &str = "Umbrae labelers";
    if f.labeler_service.is_none() {
        out.push(link(Check::new(LABELERS, Level::Info, "No label service and no umbrae.labeler_service: no Umbrae labelers.")));
    } else {
        let mut amber = Vec::new();
        if let Some(e) = &f.list_error {
            amber.push(format!("cairn's labeler list could not be read ({e}); the held labelers are kept."));
        }
        if let Some(e) = &f.pull_error {
            amber.push(format!("Pulling the labelers' records failed ({e})."));
        }
        if !f.pull_live {
            amber.push("The last complete pull is older than umbrae.serve_stale_mins: no Umbrae label is shown until a pull succeeds.".to_string());
        }
        let n = f.labelers.len();
        out.push(link(if amber.is_empty() {
            Check::new(LABELERS, Level::Ok, format!("{n} labeler{} held, pulled within umbrae.serve_stale_mins.", if n == 1 { "" } else { "s" }))
        } else {
            Check::new(LABELERS, Level::Amber, amber.join(" "))
        }));
    }
    // Blob fetches are buffered whole: warn when they could take over a
    // quarter of the container's memory (a setting, never a refusal).
    let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max").ok().and_then(|s| s.trim().parse::<u64>().ok());
    if let Some(limit) = limit
        && f.blob_bytes > limit / 4
    {
        out.push(link(Check::new("Umbrae blobs", Level::Amber, "umbrae.blob_concurrency × umbrae.blob_max_bytes is over a quarter of this container's memory.")));
    }
    if f.readers_from_service {
        out.push(link(match &f.readers {
            Some((o, Some(_))) if o == crate::private_tier::umbrae::readers::outcome::OK => Check::new("Umbrae post readers", Level::Ok, "Read from the label service."),
            Some((o, _)) => Check::new("Umbrae post readers", Level::Info, format!("Reading the label service's Umbrae post readers ended {o}.")),
            None => Check::new("Umbrae post readers", Level::Info, "Not read yet: nobody may read Umbrae posts."),
        }));
    }
    out
}

/// The Counts line: how far local counts are behind ingest.
#[must_use]
pub fn counts_check(h: crate::counts::Health) -> Check {
    const NAME: &str = "Counts";
    match h {
        crate::counts::Health::NoData(why) => Check::new(NAME, Level::NoData, why),
        crate::counts::Health::Ok(text) => Check::new(NAME, Level::Ok, text),
        crate::counts::Health::Warning(text) => Check::new(NAME, Level::Amber, text),
    }
}

/// Full ingest while the full network is indexed: shedding, falling behind
/// or keeping up, with the rates and the database's largest wait class.
#[must_use]
pub fn ingest_check(p: Option<crate::firehose::projection::Projection>, now: Option<&Snapshot>) -> Check {
    const NAME: &str = "Full ingest";
    let Some(p) = p else {
        return Check::no_data(NAME, "live ingest's rates are not known yet.");
    };
    let shedding = now.and_then(|s| s.sum(crate::firehose::consumer::METRIC_SHEDDING)).is_some_and(|v| v >= 1.0);
    let rates = format!("the relays send {:.0} entries a second and Prism processes {:.0}", p.input_per_sec, p.processed_per_sec);
    let waits = crate::db::waits::tally().largest_since(&std::collections::BTreeMap::new()).map(|c| format!(" The database spends most of its time {}.", c.words())).unwrap_or_default();
    if shedding {
        return Check::new(
            NAME,
            Level::Amber,
            format!("Full ingest is shedding: {rates}. Members' and S's entries are applied in full; the accounts of the commits shed are fetched again whole.{waits}"),
        );
    }
    match p.time_to_trim {
        Some(t) => Check::new(NAME, Level::Amber, format!("Live ingest falls behind: {rates}, and the stream would drop unread entries in about {} minutes.{waits}", (t / 60.0).round())),
        None => Check::new(NAME, Level::Ok, format!("Live ingest keeps up: {rates}.")),
    }
}

/// Full indexing's checks: the full network's warnings while it runs (or
/// a note that it does not), and a trial's warnings while one has any.
async fn full_checks(state: &AdminState) -> Vec<Check> {
    let public = state.public();
    let breadth = public.breadth();
    let mut out = Vec::new();
    match public.full_status().await {
        Ok(full) => {
            let warnings: Vec<String> = full["warnings"].as_array().into_iter().flatten().filter_map(|w| w.as_str().map(str::to_string)).collect();
            let text = match breadth {
                crate::indexing::Breadth::Full if warnings.is_empty() => Check::new("Full network", Level::Ok, "Prism is indexing the full network, with nothing set aside."),
                crate::indexing::Breadth::Full => Check::new("Full network", Level::Amber, warnings.join(" ")),
                crate::indexing::Breadth::Narrowing => Check::new("Full network", Level::Info, "Prism is leaving the full network: the rows it added are being deleted, then S is refilled."),
                crate::indexing::Breadth::Community => Check::new("Full network", Level::Ok, "Prism is not indexing the full network."),
            };
            out.push(text.link("/admin/indexing", "Indexing"));
        }
        Err(e) => out.push(Check::no_data("Full network", &format!("its status could not be read ({e})")).link("/admin/indexing", "Indexing")),
    }
    if breadth == crate::indexing::Breadth::Full {
        let mut check = ingest_check(crate::firehose::projection::published().get(), state.health.ring.latest().as_deref());
        if let Some(behind) = state.health.counts.as_ref().and_then(|c| c.view().behind) {
            check.text.push_str(&format!(" Counts are up to {} behind.", crate::counts::span(behind)));
        }
        out.push(check.link("/admin/indexing", "Indexing"));
    }
    if let Ok(trial) = public.trial_status().await {
        let warnings: Vec<String> = trial["warnings"].as_array().into_iter().flatten().filter_map(|w| w.as_str().map(str::to_string)).collect();
        if !warnings.is_empty() {
            out.push(Check::new("Full network trial", Level::Amber, warnings.join(" ")).link("/admin/indexing", "Indexing"));
        } else if let Some(state) = trial.pointer("/trial/state").and_then(serde_json::Value::as_str) {
            out.push(Check::new("Full network trial", Level::Info, format!("A full network trial is {state}.")).link("/admin/indexing", "Indexing"));
        }
    }
    out
}

impl super::AdminState {
    /// Take a snapshot of the watched series every [`SNAPSHOT_EVERY`], for
    /// as long as `serve` runs; nothing without a metrics handle.
    #[must_use]
    pub fn spawn_snapshots(&self) -> JoinHandle<()> {
        let health = self.health.clone();
        tokio::spawn(async move {
            let Some(metrics) = health.metrics.clone() else {
                return;
            };
            let mut tick = tokio::time::interval(SNAPSHOT_EVERY);
            loop {
                tick.tick().await;
                health.ring.push(Snapshot::from_text(&metrics.render(), Utc::now()));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// System-accounts amendment 1 T-A8: the check for each state.
    #[test]
    fn the_full_ingest_check_says_shedding_falling_behind_or_keeping_up() {
        use crate::firehose::projection::Projection;
        let p = Projection { at: std::time::Instant::now(), input_per_sec: 1300.0, processed_per_sec: 900.0, lag: 10, pending: 0, length: 100, time_to_trim: Some(600.0) };
        assert_eq!(ingest_check(None, None).level, Level::NoData);
        let c = ingest_check(Some(p), None);
        assert!(c.level == Level::Amber && c.text.contains("about 10 minutes"), "{}", c.text);
        let c = ingest_check(Some(Projection { time_to_trim: None, ..p }), None);
        assert!(c.level == Level::Ok && c.text.contains("1300 entries a second"), "{}", c.text);
        let shedding = snap(&format!("{} 1\n", crate::firehose::consumer::METRIC_SHEDDING), 0);
        assert!(ingest_check(Some(p), Some(&shedding)).text.contains("shedding"));
    }

    #[test]
    fn system_accounts_check_says_each_state() {
        let at = |state: &str| {
            let text: String = crate::system_accounts::STATE_LABELS
                .iter()
                .map(|l| format!("system_accounts_state{{state=\"{l}\"}} {}\n", u8::from(*l == state)))
                .collect();
            system_accounts_check(Some(&Snapshot::from_text(&text, Utc::now())))
        };
        assert_eq!(at("on").level, Level::Ok);
        assert_eq!(at("off").text, "System accounts are not in use.");
        let unset = at("locked_unset");
        assert_eq!(unset.level, Level::Red);
        assert!(unset.text.contains("APP_SYSTEM_ACCOUNTS_KEY_HEX is not set"), "{}", unset.text);
        let mismatch = at("locked_mismatch");
        assert_eq!(mismatch.level, Level::Red);
        assert!(mismatch.text.contains("is not the key the stored lists were sealed with"), "{}", mismatch.text);
        assert_eq!(at("catching_up").level, Level::Amber);
        assert_eq!(system_accounts_check(None).level, Level::NoData);
    }

    const TEXT: &str = "# TYPE firehose_worker_delay_seconds gauge\n\
        firehose_worker_delay_seconds{relay=\"bsky\"} 3\n\
        firehose_worker_delay_seconds{relay=\"micro\\\"cosm\"} +Inf\n\
        firehose_consumer_lag_entries 12\n\
        firehose_dead_letter_total{type=\"commit\"} 2\n\
        firehose_dead_letter_total{type=\"identity\"} 3\n\
        unwatched_total 9\n\
        \n\
        bad line\n";

    fn snap(text: &str, at_min: i64) -> Snapshot {
        Snapshot::from_text(text, DateTime::<Utc>::UNIX_EPOCH + TimeDelta::minutes(at_min))
    }

    #[test]
    fn parses_the_text_exposition() {
        let s = snap(TEXT, 0);
        assert_eq!(s.sum("firehose_consumer_lag_entries"), Some(12.0));
        assert_eq!(s.sum("firehose_dead_letter_total"), Some(5.0));
        assert_eq!(s.sum_where("firehose_dead_letter_total", "type", "identity"), Some(3.0));
        assert_eq!(s.sum_where("firehose_worker_delay_seconds", "relay", "micro\"cosm"), Some(f64::INFINITY));
        assert_eq!(s.sum("unwatched_total"), None, "only watched series are kept");
        assert_eq!(s.sum("db_budget_ratio"), None);
        let multi = parse("x{a=\"1\",b=\"two, three\"} 4.5", |_| true);
        assert_eq!(multi, vec![Sample { name: "x".into(), labels: vec![("a".into(), "1".into()), ("b".into(), "two, three".into())], value: 4.5 }]);
        let sources = Snapshot::from_text(
            "private_ingest_index_source_total{field=\"quote\",source=\"dedicated\"} 2\n\
             private_ingest_index_source_total{field=\"mentions\",source=\"dedicated\"} 3\n\
             private_ingest_index_source_total{field=\"media\",source=\"dedicated\"} 5\n",
            DateTime::<Utc>::UNIX_EPOCH,
        );
        let of = |field: &str| sources.sum_where_all(PRIVATE_INGEST_SOURCE, &[("field", field), ("source", "dedicated")]);
        assert_eq!((of("quote"), of("mentions"), of("media"), of("other")), (Some(2.0), Some(3.0), Some(5.0), None));
    }

    #[test]
    fn held_for_needs_the_whole_window() {
        let ring = Ring::default();
        let lagging = |s: &Snapshot| s.sum("firehose_consumer_lag_entries").map(|v| v > 10.0);
        for m in 0..5 {
            ring.push(snap(TEXT, m));
            assert_eq!(ring.held_for(FIVE_MIN, lagging), Held::NoData, "minute {m}");
        }
        ring.push(snap(TEXT, 5));
        assert_eq!(ring.held_for(FIVE_MIN, lagging), Held::Yes);
        ring.push(snap("firehose_consumer_lag_entries 1", 6));
        assert_eq!(ring.held_for(FIVE_MIN, lagging), Held::No);
        ring.push(snap("", 7));
        assert_eq!(ring.held_for(FIVE_MIN, lagging), Held::NoData, "a missing series is no data");
    }

    #[test]
    fn rise_counts_from_zero_then_from_the_window_start() {
        let ring = Ring::default();
        let dl = |s: &Snapshot| s.sum("firehose_dead_letter_total");
        assert_eq!(ring.rise(HOUR, dl), None);
        ring.push(snap("firehose_dead_letter_total 4", 0));
        assert_eq!(ring.rise(HOUR, dl), Some(4.0), "the counter started at zero with the process");
        for m in 1..=70 {
            ring.push(snap(&format!("firehose_dead_letter_total {}", 4 + m), m));
        }
        // The ring now holds minutes 11..=70; the hour before minute 70
        // starts at minute 10, which was dropped: the oldest kept is used.
        assert_eq!(ring.rise(HOUR, dl), Some(59.0));
        assert_eq!(ring.rise(FIFTEEN_MIN, dl), Some(15.0));
    }

    #[test]
    fn checks_say_no_data_never_fine_when_inputs_are_missing() {
        let ring = Ring::default();
        let all = checks(&Inputs::default(), &ring);
        for c in &all {
            // Read from memory or the configuration, so they always have
            // an answer.
            if c.name != "Settings" && c.name != "Startup" && c.name != "Storage budget" {
                assert_eq!(c.level, Level::NoData, "{c:?}");
            }
        }
        assert!(all.iter().all(|c| !c.text.is_empty()));
    }

    #[test]
    fn checks_turn_amber_and_red() {
        let ring = Ring::default();
        let text = "firehose_consumer_group_present 0\nfirehose_consumer_lag_entries 500\n\
            firehose_worker_delay_seconds{relay=\"bsky\"} +Inf\ndb_size_bytes 97000000000\nredis_memory_ratio 0.5\n\
            firehose_dead_letter_total{type=\"commit\"} 2\nfarsight_down 0\nfarsight_fallback_withheld{reason=\"off\"} 0";
        for m in 0..=5 {
            ring.push(snap(text, m));
        }
        let inputs = Inputs {
            db: Some(true),
            redis: Some(false),
            audit_ok: Some(true),
            gap_blocked: Some(true),
            failed_jobs: Some(3),
            unavailable_accounts: Some(232),
            members_not_ready: Some(0),
            set_aside: 0,
            waiting: 2,
            started_without: vec![("private_push.url".into(), "must be an https URL".into())],
            schema: Some((true, false)),
            lag_warn_entries: 100,
            relays: vec!["bsky".into(), "microcosm".into()],
            private_relays: Vec::new(),
            disks: Some(disks(1_000_000_000_000, 15_000_000_000)),
            account_ids: Some(1_200_000_000),
            budget_bytes: Some(100_000_000_000),
            moderation: Some(ModerationInputs::default()),
            values_overdue: Some(2),
            profiles: None,
            label_requests: None,
            aster_holders: None,
        };
        let all = checks(&inputs, &ring);
        let get = |name: &str, text: &str| all.iter().find(|c| c.name == name && c.text.contains(text)).unwrap_or_else(|| panic!("{name}: {all:#?}")).level;
        assert_eq!(get("Redis", "cannot"), Level::Red);
        assert_eq!(get("Stream reader", "not reading"), Level::Red);
        assert_eq!(get("Held gap", "missed"), Level::Red);
        assert_eq!(all.iter().find(|c| c.name == "Held gap").and_then(|c| c.action), Some(Action::Resync));
        assert_eq!(get("Backlog", "500 records behind"), Level::Amber);
        assert_eq!(get("Relay delay", "bsky has never reported."), Level::Amber, "not a private relay");
        assert_eq!(get("Relay delay", "microcosm"), Level::NoData, "a configured relay with no series");
        assert_eq!(get("Unprocessed records", "2 records"), Level::Amber);
        assert_eq!(get("Storage budget", "97% of its budget (97.0 GB of 100.0 GB)"), Level::Red);
        assert_eq!(get("Redis memory", "50%"), Level::Ok);
        assert_eq!(get("Failed jobs", "3 sync jobs failed after trying again several times"), Level::Amber);
        assert_eq!(get("Members not ready", "Every member"), Level::Ok);
        assert_eq!(get("Farsight", "answering"), Level::Ok);
        assert_eq!(get("Farsight fallback", "off"), Level::Ok);
        assert_eq!(get("Settings", "2 changes wait"), Level::Info);
        assert_eq!(get("Startup", "started without 1 setting, using defaults or with the feature off. Fix them and restart. private_push.url: must be an https URL"), Level::Red);
        assert_eq!(get("Search", "still being prepared"), Level::Info);
        assert_eq!(get("Trim gap", "No data"), Level::NoData, "a counter never incremented is absent");
        assert_eq!(get("Disk", "The disk holding the database (Postgres) has 15.0 GB free (2% free)"), Level::Red);
        assert_eq!(get("Account ids", "1,200,000,000 of 2,147,483,647 account ids are used (56%). Over half are used"), Level::Amber);
        // The storage checks link the page that shows what they measure.
        let link = |name: &str| all.iter().find(|c| c.name == name).and_then(|c| c.link);
        assert_eq!(get("Kryphocron post values", "2 kryphocron post values have waited over 24 hours"), Level::Red);
        for name in ["Storage budget", "Disk", "Account ids", "Kryphocron post values"] {
            assert_eq!(link(name), Some(("/admin/storage", "Storage")), "{name}");
        }
        assert_eq!(values_check(Some(0)).level, Level::Ok);
        assert_eq!(values_check(None).level, Level::NoData);
        assert_eq!(values_check(Some(1)).text, "1 kryphocron post value has waited over 24 hours to be fetched from its PDS.");
    }

    #[test]
    fn storage_budget_is_amber_until_set() {
        let unset = budget_check(None, Some(4_700_000_000.0));
        assert_eq!(unset.level, Level::Amber);
        assert_eq!(
            unset.text,
            "No storage budget is set, so Prism cannot warn you before the disk fills. Set one on Storage: the space the database may use, leaving room for the disk's other uses."
        );
        assert_eq!(unset.link, Some(("/admin/storage", "Storage")));
        assert_eq!(budget_check(None, None).level, Level::Amber, "known from the configuration, measured or not");
        assert_eq!(budget_check(Some(0), None).level, Level::Amber, "0 is refused at load; never a ratio");
        assert_eq!(budget_check(Some(100), None).level, Level::NoData);
        let ok = budget_check(Some(1_000_000_000_000), Some(4_700_000_000.0));
        assert_eq!((ok.level, ok.text.as_str(), ok.link), (Level::Ok, "The database is at 0% of its budget (4.7 GB of 1.0 TB).", None));
        assert_eq!(budget_check(Some(100), Some(80.0)).level, Level::Amber);
        assert_eq!(budget_check(Some(100), Some(79.0)).level, Level::Ok);
        assert_eq!(budget_check(Some(100), Some(95.0)).level, Level::Red);
    }

    #[test]
    fn account_ids_warn_past_half() {
        let check = |used: Option<i64>| account_ids_check(used);
        assert_eq!(check(None).level, Level::NoData);
        assert_eq!(check(Some(1_468_627)), Check::new("Account ids", Level::Ok, "1,468,627 of 2,147,483,647 account ids are used (0.07%).").link("/admin/storage", "Storage"));
        assert_eq!(check(Some(0)).text, "0 of 2,147,483,647 account ids are used (0%).");
        assert_eq!(check(Some(ACCOUNT_ID_LIMIT / 2)).level, Level::Ok, "just under half");
        assert_eq!(check(Some(ACCOUNT_ID_LIMIT / 2 + 1)).level, Level::Amber);
    }

    /// A private relay that has never reported is a Problem naming
    /// it; one that is behind is a Warning; one that keeps up is fine.
    #[test]
    fn a_private_relay_that_never_reported_is_a_problem() {
        let ring = Ring::default();
        let text = "firehose_worker_delay_seconds{relay=\"bsky\"} 2\n\
            firehose_worker_delay_seconds{relay=\"microcosm\"} +Inf\n\
            firehose_worker_delay_seconds{relay=\"community-a\"} 900";
        for m in 0..=5 {
            ring.push(snap(text, m));
        }
        let inputs = Inputs {
            relays: vec!["community-a".into(), "bsky".into(), "microcosm".into()],
            private_relays: vec!["bsky".into(), "microcosm".into(), "community-a".into()],
            ..Inputs::default()
        };
        let relay = |name: &str| {
            checks(&inputs, &ring)
                .into_iter()
                .find(|c| c.name == "Relay delay" && c.text.starts_with(name))
                .map(|c| (c.level, c.text))
                .expect("check")
        };
        let (level, text) = relay("microcosm");
        assert_eq!(level, Level::Red);
        assert!(text.starts_with("microcosm has never reported. Kryphocron posts wait for it, so every private read misses as stale."), "{text}");
        // The list is set in app.toml only, so the check says so and links
        // Relays, which shows it read-only.
        assert!(text.contains("firehose.private_relays in app.toml") && text.contains("cannot be changed here"), "{text}");
        let link = checks(&inputs, &ring).into_iter().find(|c| c.name == "Relay delay" && c.text.starts_with("microcosm")).and_then(|c| c.link);
        assert_eq!(link, Some(("/admin/relays", "Relays")));
        // Every other relay's check links Relays too.
        assert!(checks(&inputs, &ring).iter().filter(|c| c.name == "Relay delay").all(|c| c.link == Some(("/admin/relays", "Relays"))));
        assert_eq!(relay("bsky").0, Level::Ok);
        assert_eq!(relay("community-a"), (Level::Amber, "community-a is 15 minutes behind; kryphocron posts newer than that miss as stale.".to_string()));
    }

    /// T-AW13 (actionable-warnings design §7.1): the Unprocessed records
    /// words, with and without records set aside.
    #[test]
    fn unprocessed_records_words() {
        let text_of = |metrics: &str| {
            let ring = Ring::default();
            ring.push(snap(metrics, 0));
            checks(&Inputs::default(), &ring).into_iter().find(|c| c.name == "Unprocessed records").map(|c| (c.level, c.text)).expect("check")
        };
        assert_eq!(text_of("firehose_dead_letter_total{type=\"commit\"} 2"), (Level::Amber, "2 records could not be processed in the last hour.".to_string()));
        assert_eq!(
            text_of("firehose_dead_letter_total{type=\"commit\"} 0\nfirehose_malformed_dropped_total{check=\"rev\"} 40\nfirehose_malformed_dropped_total{check=\"did\"} 2"),
            (Level::Ok, "Every record in the last hour was processed. 42 malformed records from accounts Prism does not keep were set aside.".to_string())
        );
        assert_eq!(
            text_of("firehose_dead_letter_total{type=\"commit\"} 0\nfirehose_malformed_dropped_total{check=\"rev\"} 1"),
            (Level::Ok, "Every record in the last hour was processed. 1 malformed record from accounts Prism does not keep was set aside.".to_string())
        );
        assert_eq!(text_of("firehose_dead_letter_total{type=\"commit\"} 0"), (Level::Ok, "Every record in the last hour was processed.".to_string()));
    }

    /// T-AW7 (actionable-warnings design §5.1): the Failed jobs words.
    #[test]
    fn failed_jobs_words() {
        let ring = Ring::default();
        let text = |failed: i64, unavailable: Option<i64>| {
            let inputs = Inputs { failed_jobs: Some(failed), unavailable_accounts: unavailable, ..Inputs::default() };
            let check = checks(&inputs, &ring).into_iter().find(|c| c.name == "Failed jobs").expect("check");
            (check.level, check.text)
        };
        assert_eq!(text(1, Some(5)), (Level::Amber, "1 sync job failed after trying again several times. See what went wrong.".to_string()));
        assert_eq!(
            text(0, Some(232)),
            (Level::Ok, "No sync job has failed. 232 accounts could not be read because they are deleted, taken down or deactivated; Prism reads them again if they come back.".to_string())
        );
        assert_eq!(
            text(0, Some(1)),
            (Level::Ok, "No sync job has failed. 1 account could not be read because it is deleted, taken down or deactivated; Prism reads it again if it comes back.".to_string())
        );
        assert_eq!(text(0, Some(0)), (Level::Ok, "No sync job has failed.".to_string()));
        assert_eq!(text(0, None), (Level::Ok, "No sync job has failed.".to_string()));
    }

    /// One disk holding the database, `total` bytes with `free` free.
    fn disks(total: u64, free: u64) -> crate::admin::stats::Disks {
        use crate::admin::stats::{Disk, Disks, HOLDS_POSTGRES, Space};
        Disks { disks: vec![Disk { holds: vec![HOLDS_POSTGRES], space: Space { total, used: total - free, free, id: (1, 1, 1) } }], not_visible: Vec::new() }
    }

    /// §9.2's Disk check: red under 2% free, amber under 10% or 5 GB,
    /// fine otherwise; no data without disks.
    #[test]
    fn the_disk_check() {
        let level = |d: Option<crate::admin::stats::Disks>| disk_check(d.as_ref()).level;
        const GB: u64 = 1_000_000_000;
        assert_eq!(level(Some(disks(1000 * GB, 15 * GB))), Level::Red, "1.5% free");
        assert_eq!(level(Some(disks(1000 * GB, 50 * GB))), Level::Amber, "5% free");
        assert_eq!(level(Some(disks(40 * GB, 4 * GB))), Level::Amber, "10% but under 5 GB");
        assert_eq!(level(Some(disks(100 * GB, 40 * GB))), Level::Ok);
        assert_eq!(level(None), Level::NoData);
        assert_eq!(level(Some(crate::admin::stats::Disks::default())), Level::NoData);
        let mut unseen = disks(100 * GB, 40 * GB);
        unseen.not_visible.push(crate::admin::stats::HOLDS_REDIS);
        assert!(disk_check(Some(&unseen)).text.ends_with("Prism cannot see the disk of Redis."));
    }

    #[test]
    fn counts_read_in_words() {
        assert_eq!(count(0.0), "0");
        assert_eq!(count(1234.4), "1,234");
        assert_eq!(count(1_234_567.0), "1,234,567");
        assert_eq!(minutes(30.0), "about a minute");
        assert_eq!(minutes(600.0), "10 minutes");
    }

    /// T-A13: every series a check or page reads is emitted somewhere in
    /// `src/` outside the admin module.
    #[test]
    fn t_a13_watched_series_are_emitted() {
        fn walk(dir: &std::path::Path, out: &mut String) {
            for entry in std::fs::read_dir(dir).expect("dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if !path.ends_with("admin") {
                        walk(&path, out);
                    }
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push_str(&std::fs::read_to_string(&path).expect("read"));
                }
            }
        }
        let mut source = String::new();
        walk(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut source);
        for name in WATCHED.iter().chain(crate::admin::stats::STATS_SERIES) {
            assert!(source.contains(&format!("\"{name}\"")), "{name} is not named outside src/admin");
        }
    }
}
