//! What Health, the admin Umbrae page and the gauges read (design §18):
//! counts by kind and state, the keys, the reader, the labelers by index
//! and DID, the hidden-post readers' copy. Never a hidden post or a member
//! list.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::reader::ReaderState;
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

/// One configured labeler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LabelerFacts {
    pub index: usize,
    pub did: String,
    pub kind: &'static str,
    pub status: String,
    pub ok: bool,
    /// cairn does not list it (no Umbrae Reveal holders from it).
    pub unknown_to_cairn: bool,
}

/// The facts.
#[derive(Debug, Clone, Default)]
pub(crate) struct Facts {
    pub client_key: bool,
    pub account: Option<String>,
    pub client_id: String,
    /// In words: not set, no client key, disconnected, connected.
    pub reader: String,
    pub reader_connected: bool,
    pub reader_previous_key: bool,
    pub groups: Counts,
    pub labeler_groups: Counts,
    pub labelers: Vec<LabelerFacts>,
    /// The hidden-post readers' copy: its outcome and when last kept.
    pub readers: Option<(String, Option<DateTime<Utc>>)>,
    pub readers_from_service: bool,
    /// `listLabelers` failed at the last Reveal read.
    pub list_failed: bool,
    /// `blob_concurrency × blob_max_bytes`.
    pub blob_bytes: u64,
}

async fn counts(u: &Umbrae, labeler: bool) -> Result<Counts, sqlx::Error> {
    let stale = i32::try_from(u.cfg.serve_stale_mins).unwrap_or(i32::MAX);
    let row: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE NOT pending AND sealed_cred IS NOT NULL AND cred_expires > now() AND synced_at > now() - make_interval(mins => $2)), \
                count(*) FILTER (WHERE NOT pending AND (sealed_cred IS NULL OR cred_expires <= now())), \
                count(*) FILTER (WHERE failing_since IS NOT NULL), \
                count(*) FILTER (WHERE NOT pending AND (synced_at IS NULL OR synced_at <= now() - make_interval(mins => $2))), \
                count(*) FILTER (WHERE pending), \
                count(*) FILTER (WHERE NOT pending AND (sealed_cred IS NULL OR cred_expires <= now() - interval '1 hour')) \
         FROM private_spaces WHERE NOT deleted AND (kind = 'labeler') = $1",
    )
    .bind(labeler)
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
        let groups = counts(self, false).await?;
        let labeler_groups = counts(self, true).await?;
        for (kind, c) in [("group", &groups), ("labeler", &labeler_groups)] {
            for (state, n) in [("live", c.live), ("due", c.due), ("failing", c.failing), ("stale", c.stale), ("pending", c.pending)] {
                #[allow(clippy::cast_precision_loss)]
                metrics::gauge!(metric::SPACES, "kind" => kind, "state" => state).set(n as f64);
            }
        }
        let mut f = Facts {
            client_key: self.client.is_some(),
            account: self.cfg.account().map(str::to_string),
            client_id: super::client::client_id(&self.hostname),
            groups,
            labeler_groups,
            blob_bytes: self.cfg.blob_max_bytes.saturating_mul(u64::from(self.cfg.blob_concurrency)),
            ..Facts::default()
        };
        if let Some(l) = self.labelers.get() {
            let state = l.reader.state().await;
            f.reader_connected = matches!(state, ReaderState::Connected { .. });
            f.reader_previous_key = matches!(state, ReaderState::Connected { previous_key: true });
            f.reader = match state {
                ReaderState::NoAccount => "no account set ([umbrae] account)".into(),
                ReaderState::NoClientKey => "needs the client key (APP_UMBRAE_CLIENT_KEY_HEX)".into(),
                ReaderState::Disconnected => "not connected".into(),
                ReaderState::Connected { previous_key: true } => "connected, on the previous client key: connect it again".into(),
                ReaderState::Connected { previous_key: false } => "connected".into(),
            };
            let statuses = l.status.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
            let ids = l.ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
            let unknown = l.unknown_ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
            f.list_failed = *l.list_failed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for (index, entry) in self.cfg.labelers.iter().enumerate() {
                let status = statuses.get(&entry.did).cloned();
                f.labelers.push(LabelerFacts {
                    index,
                    did: entry.did.clone(),
                    kind: entry.kind.as_str(),
                    ok: matches!(status, Some(super::labelers::LabelerStatus::Live)),
                    status: status.map_or_else(|| "not read yet".to_string(), |s| s.words()),
                    unknown_to_cairn: l.service.is_some() && (ids.as_ref().is_some_and(|m| !m.contains_key(&entry.did)) || unknown.contains(&entry.did)),
                });
            }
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
