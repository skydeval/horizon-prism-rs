//! Who may read hidden posts (design §14): from the cairn Prism
//! reads (the label service, else the Umbrae labeler service), its holders
//! of the hidden-post read permission, read from
//! `tools.cairn.team.getUmbraePostReaders` on its direct surface with
//! `aud` the bare service DID; with neither, `[umbrae] hidden_post_readers`.
//!
//! - Read at the start and every 5 minutes, with Prism's service token.
//!   An answer is checked: at most 1000 holders, each a DID, `updatedAt` a
//!   time. Anything else keeps the copy.
//! - The copy is kept in `worker_state` (`umbrae_hidden_post_readers`),
//!   loaded at the start; nobody may read before the first answer.

use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::PgPool;

use crate::aster::holders::{Kept, Read, apply};
use crate::moderation::cairn::{Answer, Call, CallError, Renamed, direct_base};
use crate::moderation::label_service::LabelService;

pub const GET_UMBRAE_POST_READERS: &str = "tools.cairn.team.getUmbraePostReaders";
// cutover: the old name, called when a cairn does not serve the new one.
pub const GET_HIDDEN_POST_READERS: &str = "tools.cairn.team.getHiddenPostReaders";
/// The copy's `worker_state` key.
pub const KEY: &str = "umbrae_hidden_post_readers";
pub const MAX_HOLDERS: usize = 1000;
const TIMEOUT: Duration = Duration::from_secs(10);
const CAP: usize = 256 * 1024;
const EVERY: Duration = Duration::from_secs(300);

/// An answer read: no `labeler` in it to check.
#[must_use]
pub fn read_answer(answer: Result<Answer, CallError>) -> Read {
    let a = match answer {
        Ok(a) => a,
        Err(e) => return Read::Failed(e.to_string()),
    };
    match a.status {
        200 => {}
        401 => return Read::Refused,
        404 | 501 => return Read::NotServed,
        s => return Read::Failed(format!("HTTP {s}")),
    }
    let Ok(v) = serde_json::from_slice::<Value>(&a.body) else { return Read::Invalid("not JSON".into()) };
    let Some(list) = v.get("holders").and_then(Value::as_array) else { return Read::Invalid("no holders".into()) };
    if list.len() > MAX_HOLDERS {
        return Read::Invalid(format!("over {MAX_HOLDERS} holders"));
    }
    let holders: Vec<String> = list.iter().filter_map(Value::as_str).filter(|d| proto_blue::syntax::Did::is_valid(d)).map(str::to_string).collect();
    if holders.len() != list.len() {
        return Read::Invalid("a holder is not a DID".into());
    }
    let Some(updated_at) = v.get("updatedAt").and_then(Value::as_str).filter(|t| DateTime::parse_from_rfc3339(t).is_ok()) else {
        return Read::Invalid("no updatedAt".into());
    };
    Read::Answer { holders, twin: None, updated_at: updated_at.to_string() }
}

/// The cairn whose hidden-post readers Prism reads: the label service,
/// else the Umbrae labeler service; with neither, none (the listed
/// accounts decide).
#[must_use]
pub(crate) fn source(label_service: Option<&Arc<LabelService>>, labeler_service: Option<&Arc<LabelService>>) -> Option<Arc<LabelService>> {
    label_service.or(labeler_service).cloned()
}

/// The readers, shared by `getHiddenPost`, the admin pages and the reader.
#[derive(Clone, Default)]
pub(crate) struct Readers {
    service: Option<Arc<LabelService>>,
    listed: Vec<String>,
    copy: Arc<RwLock<Option<Kept>>>,
    // cutover: whether the cairn answers only the old name.
    renamed: Renamed,
}

impl Readers {
    /// With a label service its kept copy decides; else `listed`.
    pub(crate) fn new(service: Option<Arc<LabelService>>, listed: Vec<String>, copy: Option<Kept>) -> Self {
        Self { service, listed, copy: Arc::new(RwLock::new(copy)), renamed: Renamed::default() }
    }

    /// Whether `did` may read hidden posts.
    pub(crate) fn allows(&self, did: &str) -> bool {
        match &self.service {
            None => self.listed.iter().any(|d| d == did),
            Some(_) => self.copy.read().unwrap_or_else(PoisonError::into_inner).as_ref().is_some_and(|c| c.read() && c.holders.iter().any(|d| d == did)),
        }
    }

    /// The copy, when one is kept.
    pub(crate) fn copy(&self) -> Option<Kept> {
        self.copy.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn has_service(&self) -> bool {
        self.service.is_some()
    }

    /// The copy at the start: the service's, any other deleted.
    pub(crate) async fn load(pool: &PgPool, service: Option<Arc<LabelService>>, listed: Vec<String>) -> Result<Self, sqlx::Error> {
        let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(KEY).fetch_optional(pool).await?;
        let kept: Option<Kept> = v.and_then(|v| serde_json::from_value(v).ok());
        let copy = match (kept, service.as_ref()) {
            (Some(c), Some(s)) if c.service == s.did => Some(c),
            (None, _) => None,
            _ => {
                sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(KEY).execute(pool).await?;
                None
            }
        };
        Ok(Self::new(service, listed, copy))
    }

    /// One read now, kept.
    pub(crate) async fn read(&self, pool: &PgPool) -> Option<Kept> {
        let service = self.service.as_ref()?;
        let did = service.did.clone();
        let answer = match service.base().await {
            Ok((base, _)) => {
                let direct = direct_base(&base);
                let make = |m: &'static str| Call::get(&service.key, &did, &direct, m, &[], TIMEOUT, CAP);
                // cutover: the new name, else the old.
                self.renamed.call(service.calls.as_ref(), &direct, GET_UMBRAE_POST_READERS, GET_HIDDEN_POST_READERS, make).await
            }
            Err(()) => Err(CallError::Failed("no usable endpoint".to_string())),
        };
        let read = read_answer(answer);
        let before = self.copy().filter(|c| c.service == did).unwrap_or_else(|| empty(&did));
        let after = apply(before, &read, Utc::now());
        if let Read::Invalid(why) | Read::Failed(why) = &read {
            tracing::warn!(event = "umbrae_readers_read_failed", outcome = read.word(), reason = %why, "reading who may read hidden posts failed; the copy is kept");
        }
        let saved = sqlx::query(
            "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
        )
        .bind(KEY)
        .bind(sqlx::types::Json(&after))
        .execute(pool)
        .await;
        if let Err(error) = saved {
            tracing::warn!(event = "umbrae_readers_save_failed", %error, "keeping who may read hidden posts failed; the copy in memory is used");
        }
        *self.copy.write().unwrap_or_else(PoisonError::into_inner) = Some(after.clone());
        Some(after)
    }

    /// Read at once and every 5 minutes, until aborted.
    pub(crate) async fn run(self, pool: PgPool) {
        loop {
            self.read(&pool).await;
            tokio::time::sleep(EVERY).await;
        }
    }
}

fn empty(service: &str) -> Kept {
    serde_json::from_value(serde_json::json!({"service": service})).unwrap_or_else(|_| unreachable!("a minimal copy deserializes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moderation::cairn::testing;

    /// Answers are checked; a failure keeps the copy; the call goes to the
    /// direct surface.
    #[test]
    fn answers_are_checked() {
        let ok = read_answer(testing::json(200, &serde_json::json!({"holders": ["did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"], "updatedAt": "2026-11-15T00:00:00Z"})));
        assert!(matches!(ok, Read::Answer { ref holders, .. } if holders.len() == 1));
        assert!(matches!(read_answer(testing::json(200, &serde_json::json!({"holders": ["x"], "updatedAt": "2026-11-15T00:00:00Z"}))), Read::Invalid(_)));
        assert!(matches!(read_answer(testing::json(200, &serde_json::json!({"holders": []}))), Read::Invalid(_)));
        assert_eq!(read_answer(testing::json(401, &serde_json::json!({}))), Read::Refused);
        assert_eq!(read_answer(testing::json(404, &serde_json::json!({}))), Read::NotServed);
        let r = Readers::new(None, vec!["did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".into()], None);
        assert!(r.allows("did:plc:aaaaaaaaaaaaaaaaaaaaaaaa") && !r.allows("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"));
        assert_eq!(direct_base("https://cairn.example"), "https://cairn.example/direct");
        let call = Call::get(&crate::kryphocron_glue::ServiceKey::new("prism.example", &[7; 32]).expect("key"), "did:web:cairn.example", &direct_base("https://cairn.example"), GET_UMBRAE_POST_READERS, &[], TIMEOUT, CAP);
        assert_eq!(call.url, "https://cairn.example/direct/xrpc/tools.cairn.team.getUmbraePostReaders");
    }
}
