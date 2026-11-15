//! Labeler groups (design §9.4, §14): read with Prism's own reader
//! account and the confidential client.
//!
//! - Renewal: when a group's credential is due, a delegation from the
//!   reader account's PDS, then `authorize` with the client's attestation.
//!   `AppNotAuthorized` and `SpaceNotFound` mean cairn has not added this
//!   Prism yet.
//! - `noteGroupRead` to the label service, at most hourly per labeler,
//!   after a successful sync; failures ignored.
//! - Reveal for Umbrae labelers' moderators: the labelers cairn lists
//!   (`listLabelers`, enabled only) map each configured DID to cairn's
//!   numeric id; each one's Reveal holders are read on its selector
//!   surface and kept by the group's local id. The Reveal holder set is the
//!   union. A missing method or an error is no Umbrae holders, never a
//!   failure of the label service's own read.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae_core::uri::SpaceRef;
use umbrae_sync::{Authorize, Notify, SyncError};

use super::reader::{Reader, ReaderState};
use super::{Kind, Umbrae, unix_now};
use crate::aster::holders::{Kept, RevealHolders, read_answer};
use crate::moderation::cairn::{Call, CallError, direct_base, labeler_base};
use crate::moderation::label_service::LabelService;

pub const NOTE_GROUP_READ: &str = "tools.cairn.umbrae.noteGroupRead";
pub const LIST_LABELERS: &str = "tools.cairn.umbrae.listLabelers";
pub const GET_REVEAL_HOLDERS: &str = "tools.cairn.team.getRevealHolders";
/// The kept map of cairn labeler ids.
pub const IDS_KEY: &str = "umbrae_cairn_labeler_ids";
/// A labeler's kept Reveal holders, by the group's local id.
pub fn holders_key(local_id: i64) -> String {
    format!("aster_reveal_holders_umbrae_{local_id}")
}
const TIMEOUT: Duration = Duration::from_secs(10);
const CAP: usize = 256 * 1024;

/// One labeler's state, for the admin page and Health (by its index in
/// `[umbrae] labelers`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LabelerStatus {
    NeedsClientKey,
    ConnectReader,
    /// cairn has not added this Prism (its account or its client) yet.
    NotAdded,
    /// Renewing failed, in words.
    Failing(String),
    Waiting,
    Live,
}

impl LabelerStatus {
    pub(crate) fn words(&self) -> String {
        match self {
            Self::NeedsClientKey => "needs the client key".into(),
            Self::ConnectReader => "connect the reader account".into(),
            Self::NotAdded => "cairn has not added this Prism yet".into(),
            Self::Failing(w) => format!("failing: {w}"),
            Self::Waiting => "waiting for its first sync".into(),
            Self::Live => "live".into(),
        }
    }
}

/// The labelers' moving parts.
pub(crate) struct Labelers {
    pub(crate) reader: Arc<Reader>,
    pub(crate) service: Option<Arc<LabelService>>,
    pub(crate) reveal: RevealHolders,
    pub(crate) status: Mutex<HashMap<String, LabelerStatus>>,
    noted: Mutex<HashMap<String, Instant>>,
    /// Configured DID → cairn's numeric id, from the last `listLabelers`.
    pub(crate) ids: Mutex<Option<HashMap<String, i64>>>,
    /// The last `listLabelers` failed.
    pub(crate) list_failed: Mutex<bool>,
    /// Labelers whose selector answered 404 at the last Reveal read.
    pub(crate) unknown_ids: Mutex<Vec<String>>,
}

impl Labelers {
    pub(crate) fn new(reader: Arc<Reader>, service: Option<Arc<LabelService>>, reveal: RevealHolders) -> Self {
        Self { reader, service, reveal, status: Mutex::new(HashMap::new()), noted: Mutex::new(HashMap::new()), ids: Mutex::new(None), list_failed: Mutex::new(false), unknown_ids: Mutex::new(Vec::new()) }
    }

    fn set(&self, did: &str, s: LabelerStatus) {
        self.status.lock().unwrap_or_else(PoisonError::into_inner).insert(did.to_string(), s);
    }
}

/// `listLabelers`' answer: each enabled labeler's DID and id.
#[must_use]
pub fn read_labelers(answer: Result<crate::moderation::cairn::Answer, CallError>) -> Option<HashMap<String, i64>> {
    let a = answer.ok().filter(|a| a.status == 200)?;
    let v: Value = serde_json::from_slice(&a.body).ok()?;
    Some(
        v.get("labelers")?
            .as_array()?
            .iter()
            .filter(|l| l.get("state").and_then(Value::as_str) == Some("enabled"))
            .filter_map(|l| Some((l.get("did")?.as_str()?.to_string(), l.get("id")?.as_i64()?)))
            .collect(),
    )
}

impl Umbrae {
    /// A labeler group's row, made when new.
    async fn labeler_row(&self, space: &SpaceRef) -> Result<(i64, Option<Vec<u8>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>, Option<DateTime<Utc>>), sqlx::Error> {
        sqlx::query("INSERT INTO private_spaces (uri, authority, kind) VALUES ($1, $2, 'labeler') ON CONFLICT (uri) DO NOTHING")
            .bind(space.to_string())
            .bind(space.authority())
            .execute(&self.pool)
            .await?;
        sqlx::query_as("SELECT id, sealed_cred, cred_expires, cred_issued, synced_at FROM private_spaces WHERE uri = $1").bind(space.to_string()).fetch_one(&self.pool).await
    }

    /// One round over the configured labelers: renew what is due, note
    /// reads to the label service.
    pub(crate) async fn labeler_round(&self, l: &Labelers) {
        for entry in &self.cfg.labelers {
            let Ok(space) = umbrae::labeler::labeler_space(&entry.did) else { continue };
            let row = match self.labeler_row(&space).await {
                Ok(r) => r,
                Err(error) => {
                    tracing::warn!(event = "umbrae_labeler_row_failed", %error, "a labeler group's row could not be read");
                    continue;
                }
            };
            let (id, sealed, expires, issued, synced) = row;
            if self.held(id).is_none() {
                // Known from the start, so its derived state is there to fill.
                let (state, _) = super::engine::derive_state(&space, Kind::Labeler, &[]);
                self.set_held(super::Held { id, space: space.clone(), kind: Kind::Labeler, state, policy_ok: false, synced_at: synced });
            }
            let Some(client) = &self.client else {
                l.set(&entry.did, LabelerStatus::NeedsClientKey);
                continue;
            };
            if !matches!(l.reader.state().await, ReaderState::Connected { .. }) {
                l.set(&entry.did, LabelerStatus::ConnectReader);
                continue;
            }
            let live = self.credential(id, sealed.as_deref()).is_some_and(|c| !c.needs_renewal(unix_now(), 0));
            if super::delegations::due(live, expires, issued, Utc::now()) {
                let status = self.renew_labeler(l, client, id, &space).await;
                l.set(&entry.did, status);
            } else if self.held(id).is_some_and(|h| h.live(self.cfg.serve_stale_mins, Utc::now())) {
                l.set(&entry.did, LabelerStatus::Live);
                self.note_group_read(l, &entry.did).await;
            } else {
                l.set(&entry.did, LabelerStatus::Waiting);
                self.queue_sync(id);
            }
        }
    }

    async fn renew_labeler(&self, l: &Labelers, client: &super::client::ClientKeys, id: i64, space: &SpaceRef) -> LabelerStatus {
        let token = match l.reader.delegation(&space.to_string()).await {
            Ok(t) => t,
            Err(why) => return LabelerStatus::Failing(why),
        };
        let notify_token = match self.labeler_notify(id).await {
            Ok(t) => t,
            Err(e) => return LabelerStatus::Failing(e.to_string()),
        };
        let attestation = client.attest(&self.hostname, space.authority(), unix_now());
        let notify = Notify { endpoint: self.notify_endpoint(), token: notify_token.clone() };
        match umbrae_sync::authorize(&self.wire, &self.dir, space, Authorize { delegation: &token, attestation: Some(&attestation), notify: Some(&notify) }, unix_now()).await {
            Ok(cred) => {
                let sealed = self.seal_credential(id, &cred);
                let stored = sqlx::query("UPDATE private_spaces SET sealed_cred = $2, cred_expires = $3, cred_issued = now() WHERE id = $1")
                    .bind(id)
                    .bind(sealed)
                    .bind(DateTime::from_timestamp(cred.expires_at(), 0))
                    .execute(&self.pool)
                    .await;
                match stored {
                    Ok(_) => {
                        self.queue_sync(id);
                        LabelerStatus::Waiting
                    }
                    Err(e) => LabelerStatus::Failing(e.to_string()),
                }
            }
            Err(SyncError::Xrpc { ref error, .. }) if matches!(error.as_str(), "AppNotAuthorized" | "SpaceNotFound") => LabelerStatus::NotAdded,
            Err(e) => LabelerStatus::Failing(e.to_string()),
        }
    }

    /// A labeler group's notify token, made once.
    async fn labeler_notify(&self, id: i64) -> Result<String, sqlx::Error> {
        let sealed: Option<Vec<u8>> = sqlx::query_scalar("SELECT sealed_notify FROM private_spaces WHERE id = $1").bind(id).fetch_one(&self.pool).await?;
        if let Some(t) = sealed.and_then(|s| self.key.open_str(&super::seal::notify_aad(id), &s)) {
            return Ok(t);
        }
        let token = umbrae_sync::notify::new_token();
        sqlx::query("UPDATE private_spaces SET sealed_notify = $2 WHERE id = $1").bind(id).bind(self.key.seal_str(&super::seal::notify_aad(id), &token)).execute(&self.pool).await?;
        Ok(token)
    }

    /// `noteGroupRead` to the label service, at most hourly per labeler.
    async fn note_group_read(&self, l: &Labelers, did: &str) {
        let Some(service) = &l.service else { return };
        {
            let mut noted = l.noted.lock().unwrap_or_else(PoisonError::into_inner);
            if noted.get(did).is_some_and(|t| t.elapsed() < Duration::from_secs(3600)) {
                return;
            }
            noted.insert(did.to_string(), Instant::now());
        }
        if let Ok((base, _)) = service.base().await {
            let body = json!({"labeler": did, "at": crate::hydration::ts(Utc::now())});
            let answer = service.calls.call(Call::post(&service.key, &service.did, &direct_base(&base), NOTE_GROUP_READ, &body, TIMEOUT, CAP)).await;
            // Status only: never fatal. A 400 is a labeler cairn does not hold.
            let outcome = match &answer {
                Ok(a) if a.status == 200 => "ok",
                Ok(a) if a.status == 400 => "not_a_labeler",
                _ => "failed",
            };
            metrics::counter!("umbrae_note_group_read_total", "outcome" => outcome).increment(1);
            if outcome != "ok" {
                tracing::debug!(event = "umbrae_note_group_read_refused", outcome, "noteGroupRead was not accepted");
            }
        }
    }

    /// Reveal for Umbrae labelers' moderators: read cairn's labeler ids,
    /// then each labeler's Reveal holders, into the union.
    pub(crate) async fn reveal_round(&self, l: &Labelers) {
        let Some(service) = &l.service else { return };
        if self.cfg.labelers.is_empty() {
            return;
        }
        let Ok((base, _)) = service.base().await else { return };
        let listed = read_labelers(service.calls.call(Call::get(&service.key, &service.did, &direct_base(&base), LIST_LABELERS, &[], TIMEOUT, CAP)).await);
        *l.list_failed.lock().unwrap_or_else(PoisonError::into_inner) = listed.is_none();
        let ids: HashMap<String, i64> = listed.unwrap_or_default().into_iter().filter(|(d, _)| self.labeler_kind(d).is_some()).collect();
        let _ = sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
            .bind(IDS_KEY)
            .bind(json!(ids.values().collect::<Vec<_>>()))
            .execute(&self.pool)
            .await;
        *l.ids.lock().unwrap_or_else(PoisonError::into_inner) = Some(ids.clone());
        l.unknown_ids.lock().unwrap_or_else(PoisonError::into_inner).clear();
        for entry in &self.cfg.labelers {
            let Ok(space) = umbrae::labeler::labeler_space(&entry.did) else { continue };
            let Some(local) = self.all_held().values().find(|h| h.space == space).map(|h| h.id) else { continue };
            // Only moderation labelers have moderators; cairn answers 404 for the others.
            if entry.kind != crate::config::UmbraeLabelerKind::Moderation {
                l.reveal.set_extra(local, None);
                continue;
            }
            let Some(cairn_id) = ids.get(&entry.did) else {
                // Not known to cairn: no Umbrae holders from it.
                l.reveal.set_extra(local, None);
                continue;
            };
            let answer = service.calls.call(Call::get(&service.key, &service.did, &labeler_base(&base, *cairn_id), GET_REVEAL_HOLDERS, &[], TIMEOUT, CAP)).await;
            // A 404 on the selector: cairn does not know the id. No holders.
            if answer.as_ref().is_ok_and(|a| a.status == 404) {
                l.reveal.set_extra(local, None);
                l.unknown_ids.lock().unwrap_or_else(PoisonError::into_inner).push(entry.did.clone());
                continue;
            }
            // Anything else that is not an answer (a 401 included) keeps the copy.
            let read = read_answer(answer, &entry.did);
            let before = l.reveal.extra(local).unwrap_or_else(|| empty(&entry.did));
            let after = crate::aster::holders::apply(before, &read, Utc::now());
            let _ = sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
                .bind(holders_key(local))
                .bind(sqlx::types::Json(&after))
                .execute(&self.pool)
                .await;
            l.reveal.set_extra(local, Some(after));
        }
    }

    /// Load the kept Umbrae Reveal holders at the start.
    pub(crate) async fn load_reveal(&self, l: &Labelers) -> Result<(), sqlx::Error> {
        for h in self.all_held().values().filter(|h| h.kind == Kind::Labeler) {
            let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(holders_key(h.id)).fetch_optional(&self.pool).await?;
            if let Some(kept) = v.and_then(|v| serde_json::from_value::<Kept>(v).ok()).filter(|k| k.service == h.space.authority()) {
                l.reveal.set_extra(h.id, Some(kept));
            }
        }
        Ok(())
    }

    /// Run the labeler rounds until aborted: every 30 seconds, and the
    /// Reveal reads every 5 minutes.
    pub(crate) async fn run_labelers(self: Arc<Self>, l: Arc<Labelers>) {
        let mut last_reveal: Option<Instant> = None;
        loop {
            self.labeler_round(&l).await;
            if last_reveal.is_none_or(|t| t.elapsed() >= Duration::from_secs(300)) {
                self.reveal_round(&l).await;
                last_reveal = Some(Instant::now());
            }
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    }
}

fn empty(service: &str) -> Kept {
    serde_json::from_value(json!({"service": service})).unwrap_or_else(|_| unreachable!("a minimal copy deserializes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moderation::cairn::testing;

    /// Only enabled labelers are kept; an error is no map; the selector
    /// surface is `/direct/l/<id>/xrpc/`.
    #[test]
    fn listed_labelers_and_selectors() {
        let got = read_labelers(testing::json(200, &json!({"labelers": [{"id": 3, "did": "did:web:a.example", "state": "enabled"}, {"id": 4, "did": "did:web:b.example", "state": "disabled"}]})));
        assert_eq!(got, Some(HashMap::from([("did:web:a.example".to_string(), 3)])));
        assert_eq!(read_labelers(testing::error(404, "MethodNotImplemented", "x")), None);
        assert_eq!(labeler_base("https://cairn.example", 3), "https://cairn.example/direct/l/3");
    }
}
