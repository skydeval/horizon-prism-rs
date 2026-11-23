//! cairn's trusted verifier (verification design §2.1):
//! `tools.cairn.verification.getTrustedVerifier` on the label service
//! (`moderation.label_service`) only, read with the Reveal holders' poll
//! (`aster::holders::Reader`): at the start, every 5 minutes and when the
//! service's stream connects.
//!
//! - A `GET` with no parameters and Prism's service token (`aud` the
//!   service, `lxm` the method).
//! - `200` answers `{verifier?: did, updatedAt}`; a missing or changed
//!   verifier stops the old one being trusted. `304` changes nothing.
//! - `401`, a timeout, any other status or an answer that does not check
//!   keeps the copy.
//! - The copy is kept in `worker_state` (`cairn_trusted_verifier`) and
//!   loaded at the start; a copy of another service is deleted then.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;

use super::{METRIC_READS, Verification};
use crate::moderation::cairn::{Answer, Call, CallError};
use crate::moderation::label_service::LabelService;

/// The method.
pub const GET_TRUSTED_VERIFIER: &str = "tools.cairn.verification.getTrustedVerifier";
/// The `worker_state` key of the copy.
pub const KEY: &str = "cairn_trusted_verifier";
const TIMEOUT: Duration = Duration::from_secs(10);
const CAP: usize = 16 * 1024;

/// The copy of cairn's answer.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Kept {
    pub service: String,
    #[serde(default)]
    pub verifier: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    /// The last answer kept.
    #[serde(default)]
    pub fetched_at: Option<DateTime<Utc>>,
    /// The last read, whatever it got.
    #[serde(default)]
    pub checked_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub outcome: String,
}

/// One read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Read {
    Answer { verifier: Option<String>, updated_at: String },
    NotModified,
    Invalid(String),
    Refused,
    NotServed,
    Failed(String),
}

impl Read {
    #[must_use]
    pub fn word(&self) -> &'static str {
        match self {
            Self::Answer { .. } => "ok",
            Self::NotModified => "not_modified",
            Self::Invalid(_) => "invalid",
            Self::Refused => "refused",
            Self::NotServed => "not_served",
            Self::Failed(_) => "failed",
        }
    }
}

/// An answer read.
#[must_use]
pub fn read_answer(answer: Result<Answer, CallError>) -> Read {
    let a = match answer {
        Ok(a) => a,
        Err(e) => return Read::Failed(e.to_string()),
    };
    match a.status {
        200 => {}
        304 => return Read::NotModified,
        401 => return Read::Refused,
        404 | 501 => return Read::NotServed,
        s => return Read::Failed(format!("HTTP {s}")),
    }
    let Ok(v) = serde_json::from_slice::<Value>(&a.body) else {
        return Read::Invalid("not JSON".to_string());
    };
    let verifier = match v.get("verifier") {
        None | Some(Value::Null) => None,
        Some(Value::String(d)) if proto_blue::syntax::Did::is_valid(d) => Some(d.clone()),
        Some(_) => return Read::Invalid("its verifier is not a DID".to_string()),
    };
    let Some(updated_at) = v.get("updatedAt").and_then(Value::as_str).filter(|t| DateTime::parse_from_rfc3339(t).is_ok()) else {
        return Read::Invalid("no updatedAt".to_string());
    };
    Read::Answer { verifier, updated_at: updated_at.to_string() }
}

/// `before` after `read` at `now`.
#[must_use]
pub fn apply(before: Kept, read: &Read, now: DateTime<Utc>) -> Kept {
    let mut c = before;
    c.checked_at = Some(now);
    c.outcome = read.word().to_string();
    match read {
        Read::Answer { verifier, updated_at } => {
            c.verifier.clone_from(verifier);
            c.updated_at = Some(updated_at.clone());
            c.fetched_at = Some(now);
        }
        Read::NotModified => c.fetched_at = c.fetched_at.or(Some(now)),
        _ => {}
    }
    c
}

/// At the start: the copy of `service` loaded, any other deleted.
///
/// # Errors
///
/// Database errors.
pub async fn start(pool: &PgPool, service: Option<&str>) -> Result<Option<Kept>, sqlx::Error> {
    let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(KEY).fetch_optional(pool).await?;
    let kept: Option<Kept> = v.and_then(|v| serde_json::from_value(v).ok());
    match (kept, service) {
        (Some(c), Some(s)) if c.service == s => Ok(Some(c)),
        (None, _) => Ok(None),
        _ => {
            sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(KEY).execute(pool).await?;
            Ok(None)
        }
    }
}

async fn save(pool: &PgPool, copy: &Kept) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
        .bind(KEY)
        .bind(sqlx::types::Json(copy))
        .execute(pool)
        .await?;
    Ok(())
}

/// The reader's part of the poll: the copy, kept beside the state.
#[derive(Clone)]
pub struct CairnVerifier {
    pub state: Verification,
    copy: std::sync::Arc<tokio::sync::Mutex<Option<Kept>>>,
}

impl CairnVerifier {
    /// With `copy` as [`start`] loaded it.
    #[must_use]
    pub fn new(state: Verification, copy: Option<Kept>) -> Self {
        Self { state, copy: std::sync::Arc::new(tokio::sync::Mutex::new(copy)) }
    }

    /// The copy now.
    pub async fn copy(&self) -> Option<Kept> {
        self.copy.lock().await.clone()
    }

    /// Read once from `service` and keep what it says.
    pub async fn read(&self, service: &LabelService) -> Kept {
        let did = service.did.clone();
        let answer = match service.base().await {
            Ok((base, _)) => service.calls.call(Call::get(&service.key, &did, &base, GET_TRUSTED_VERIFIER, &[], TIMEOUT, CAP)).await,
            Err(()) => Err(CallError::Failed("no usable endpoint".to_string())),
        };
        self.keep(&did, &read_answer(answer)).await
    }

    /// Keep `read` of `service`'s answer.
    pub async fn keep(&self, service: &str, read: &Read) -> Kept {
        metrics::counter!(METRIC_READS, "outcome" => read.word()).increment(1);
        let mut slot = self.copy.lock().await;
        let before = slot.clone().filter(|c| c.service == service).unwrap_or_else(|| Kept { service: service.to_string(), ..Kept::default() });
        let after = apply(before.clone(), read, Utc::now());
        if let Read::Invalid(why) | Read::Failed(why) = read {
            tracing::warn!(event = "verification_verifier_read_failed", service, outcome = read.word(), reason = %why, "reading cairn's trusted verifier failed; the copy is kept");
        }
        if after.verifier != before.verifier {
            tracing::info!(event = "verification_verifier_changed", service, verifier = ?after.verifier, "cairn's trusted verifier changed");
        }
        if after != before
            && let Err(error) = save(self.state.pool(), &after).await
        {
            tracing::warn!(event = "verification_verifier_save_failed", %error, "keeping cairn's trusted verifier failed; the copy in memory is used");
        }
        *slot = Some(after.clone());
        drop(slot);
        self.state.set_cairn_verifier(after.verifier.clone());
        after
    }
}
