//! One record read from its author's PDS: the account's document names the
//! PDS (`#atproto_pds`), then `com.atproto.repo.getRecord`. Nothing is
//! written: no admitted-author refresh, no repository status, no identity
//! row.

use std::sync::Arc;

use async_trait::async_trait;

use crate::firehose::backfill::{BackfillSource, ListedRecord};
use crate::identity::{IdentityResolver, ResolveIntent};

/// Reads one record.
#[async_trait]
pub trait RecordReader: Send + Sync {
    /// The record; `Ok(None)` when the PDS says it does not exist, or the
    /// account names no PDS.
    ///
    /// # Errors
    ///
    /// Why it could not be read, in words.
    async fn record(&self, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, String>;
}

/// [`RecordReader`] over the identity resolver and a backfill source.
pub struct PdsRecords {
    resolver: IdentityResolver,
    source: Arc<dyn BackfillSource>,
}

impl PdsRecords {
    #[must_use]
    pub fn new(resolver: IdentityResolver, source: Arc<dyn BackfillSource>) -> Self {
        Self { resolver, source }
    }
}

#[async_trait]
impl RecordReader for PdsRecords {
    async fn record(&self, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, String> {
        let info = self.resolver.resolve_info(did, ResolveIntent::Lookup).await.map_err(|e| e.to_string())?;
        let Some(pds) = info.pds_endpoint else {
            return Ok(None);
        };
        self.source.get_record_answer(&pds, did, collection, rkey).await.map_err(|e| e.message)
    }
}
