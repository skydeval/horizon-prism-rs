//! What Health, the admin Umbrae page and the gauges read (design §18,
//! §26.8): space counts by state, the keys, the labelers
//! by local id with their counts and the pull's state, the hidden-post
//! readers' copy. Never a hidden post or a member list.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{NotRunning, Umbrae, metric};

/// Umbrae as the admin pages see it.
#[derive(Clone)]
pub(crate) enum UmbraeHealth {
    NotRunning(NotRunning),
    Running(Arc<Umbrae>),
}

/// Spaces by state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub live: i64,
    pub due: i64,
    pub failing: i64,
    pub stale: i64,
    pub pending: i64,
    /// Due (no live credential) for over an hour.
    pub due_hour: i64,
}

/// One held labeler: its id is shown to the operator here only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LabelerFacts {
    pub local: i64,
    pub id: String,
    pub kind: &'static str,
    pub state: &'static str,
    pub records: i64,
    pub labels: i64,
}

/// The facts.
#[derive(Debug, Clone, Default)]
pub(crate) struct Facts {
    /// `APP_UMBRAE_STATE_KEY_HEX` is set: the hidden-post side runs.
    pub hidden: bool,
    pub client_key: bool,
    pub client_id: String,
    pub groups: Counts,
    /// The labeler service in use, by DID.
    pub labeler_service: Option<String>,
    pub labelers: Vec<LabelerFacts>,
    /// The last complete pull.
    pub pulled_at: Option<DateTime<Utc>>,
    /// The pull is within `serve_stale_mins`.
    pub pull_live: bool,
    /// The last round's failures, in words.
    pub list_error: Option<String>,
    pub pull_error: Option<String>,
    /// The hidden-post readers' copy: its outcome and when last kept.
    pub readers: Option<(String, Option<DateTime<Utc>>)>,
    pub readers_from_service: bool,
    /// `blob_concurrency × blob_max_bytes`.
    pub blob_bytes: u64,
}

async fn counts(u: &Umbrae) -> Result<Counts, sqlx::Error> {
    let stale = i32::try_from(u.cfg.serve_stale_mins).unwrap_or(i32::MAX);
    let row: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE NOT pending AND sealed_cred IS NOT NULL AND cred_expires > now() AND synced_at > now() - make_interval(mins => $1)), \
                count(*) FILTER (WHERE NOT pending AND (sealed_cred IS NULL OR cred_expires <= now())), \
                count(*) FILTER (WHERE failing_since IS NOT NULL), \
                count(*) FILTER (WHERE NOT pending AND (synced_at IS NULL OR synced_at <= now() - make_interval(mins => $1))), \
                count(*) FILTER (WHERE pending), \
                count(*) FILTER (WHERE NOT pending AND (sealed_cred IS NULL OR cred_expires <= now() - interval '1 hour')) \
         FROM private_spaces WHERE NOT deleted AND kind <> 'labeler'",
    )
    .bind(stale)
    .fetch_one(&u.pool)
    .await?;
    Ok(Counts { live: row.0, due: row.1, failing: row.2, stale: row.3, pending: row.4, due_hour: row.5 })
}

impl Umbrae {
    /// The facts now.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn facts(&self) -> Result<Facts, sqlx::Error> {
        let groups = counts(self).await?;
        for (state, n) in [("live", groups.live), ("due", groups.due), ("failing", groups.failing), ("stale", groups.stale), ("pending", groups.pending)] {
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!(metric::SPACES, "kind" => "group", "state" => state).set(n as f64);
        }
        let mut f = Facts {
            hidden: self.hidden,
            client_key: self.client.is_some(),
            client_id: super::client::client_id(&self.hostname),
            groups,
            blob_bytes: self.cfg.blob_max_bytes.saturating_mul(u64::from(self.cfg.blob_concurrency)),
            ..Facts::default()
        };
        if let Some(l) = self.labelers() {
            f.labeler_service = l.service.as_ref().map(|s| s.did.clone());
            let counted: Vec<(i64, i64, i64)> = sqlx::query_as(
                "SELECT s.id, (SELECT count(*) FROM private_space_records r WHERE r.space_id = s.id), (SELECT count(*) FROM private_space_labels b WHERE b.space_id = s.id) \
                 FROM private_spaces s WHERE s.kind = 'labeler'",
            )
            .fetch_all(&self.pool)
            .await?;
            for lab in l.all().values() {
                let (_, records, labels) = counted.iter().find(|c| c.0 == lab.local).copied().unwrap_or_default();
                f.labelers.push(LabelerFacts { local: lab.local, id: lab.id.clone(), kind: lab.kind.as_str(), state: lab.state.as_str(), records, labels });
            }
            #[allow(clippy::cast_precision_loss)]
            metrics::gauge!(metric::SPACES, "kind" => "labeler", "state" => "held").set(f.labelers.len() as f64);
            f.pulled_at = l.pull_state().complete_at;
            f.pull_live = l.live(self.cfg.serve_stale_mins, Utc::now());
            let st = l.status();
            f.list_error = st.list_error;
            f.pull_error = st.pull_error;
        }
        if let Some(r) = self.readers.get() {
            f.readers_from_service = r.has_service();
            f.readers = r.copy().map(|c| (c.outcome, c.fetched_at));
        }
        Ok(f)
    }

    /// Keep the gauges current, every minute, until aborted.
    pub(crate) async fn run_gauges(self: Arc<Self>) {
        loop {
            let _ = self.facts().await;
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    }
}

/// A due space over an hour old is worth a warning.
#[must_use]
pub(crate) fn due_warning(c: &Counts) -> Option<String> {
    (c.due_hour > 0).then(|| format!("{} Umbrae space{} have waited over an hour for a member's delegation.", c.due_hour, if c.due_hour == 1 { "" } else { "s" }))
}
