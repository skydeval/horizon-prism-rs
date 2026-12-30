//! What tests elsewhere use to read a labeler's profile.

use async_trait::async_trait;

use super::*;
use crate::firehose::backfill::ListedRecord;
use crate::refract::labels::LabelerDoc;

pub const K: &str = "did:web:twin.cairn.example";
pub const P: &str = "did:web:cairn.example";

pub struct Docs;

#[async_trait]
impl LabelerDocs for Docs {
    async fn doc(&self, did: &str, _fresh: bool) -> Option<LabelerDoc> {
        let host = did.strip_prefix("did:web:")?;
        Some(LabelerDoc { key: None, endpoint: Some(format!("https://{host}/ignored/path")) })
    }
}

/// A public record reader with one answer.
#[derive(Default)]
pub struct Records(pub std::sync::Mutex<Option<Result<Option<ListedRecord>, String>>>);

#[async_trait]
impl RecordReader for Records {
    async fn record(&self, _did: &str, _collection: &str, _rkey: &str) -> Result<Option<ListedRecord>, String> {
        self.0.lock().expect("lock").clone().unwrap_or(Ok(None))
    }
}

pub fn key() -> ServiceKey {
    ServiceKey::new("prism.example", &[7u8; 32]).expect("key")
}

pub fn png(n: usize) -> Vec<u8> {
    let mut b = b"\x89PNG\r\n\x1a\n".to_vec();
    b.resize(n.max(8), 1);
    b
}

/// A twin answer naming `avatar` (its bytes) and the values `values`.
pub fn twin_answer(avatar: Option<&[u8]>, values: &[&str]) -> Value {
    let defs: Vec<Value> = values
        .iter()
        .filter(|v| !v.starts_with('!'))
        .map(|v| json!({"identifier": v, "severity": "alert", "blurs": "content", "defaultSetting": "warn", "adultOnly": false, "locales": [{"lang": "en", "name": format!("Name {v}"), "description": format!("About {v}")}]}))
        .collect();
    let mut a = json!({"did": K, "displayName": "Twin", "description": "The twin", "policies": {"labelValues": values, "labelValueDefinitions": defs}, "indexedAt": "2026-11-12T00:00:00.000Z"});
    if let Some(bytes) = avatar {
        a["avatar"] = json!({"cid": bytes_cid(bytes), "mimeType": "image/png", "size": bytes.len()});
    }
    a
}
