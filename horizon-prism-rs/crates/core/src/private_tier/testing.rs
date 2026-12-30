//! Members and kryphocron records stored as a PDS and the firehose writer
//! would store them: shared by this folder's tests and the admin pages'.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use kryphocron::{
    AtUri, CorrelationKey, Did, Nsid, RecordContentContext, RecordKey, StructuralRepresentation, TargetRepresentation, TraceId,
};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::{KryphocronPrivateTier, audiences};
use crate::aggregations::{ScopeSets, ScopeState};
use crate::firehose::classifier::{NSID_AUDIENCE, NSID_POST_PRIVATE};
use crate::firehose::writer::{Action, ApplyOptions, RawOp, WriteSource, Writer};
use crate::hydration::testing::actor;
use crate::kryphocron_glue::audit::GlueSinks;
use crate::kryphocron_glue::{PipelineGlue, at_rest_hooks};

/// The rev every record is stored at unless a test says otherwise.
pub(crate) const REV: &str = "3kaaaaaaaaaa2";

/// A fresh directory for the at-rest hooks of `test`.
pub(crate) fn data_dir(test: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hprs-{test}-{}", rand::random::<u64>()));
    std::fs::create_dir_all(&dir).expect("data dir");
    dir
}

/// Store `(did, handle)` accounts as ready members with fresh, applied heads;
/// the scope sets that hold them.
pub(crate) async fn seed_members(pool: &PgPool, members: &[(String, String)]) -> ScopeSets {
    for (did, handle) in members {
        let (did, handle) = (did.as_str(), handle.as_str());
        actor(pool, did, handle, handle).await;
        sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
            .bind(did)
            .execute(pool)
            .await
            .expect("member");
        sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)")
            .bind(did)
            .execute(pool)
            .await
            .expect("scope");
        // Heads fresh and applied (§6.11.3).
        sqlx::query(
            "INSERT INTO sync_state (did, applied_rev, head_rev, head_checked_at) VALUES ($1, '3kzzzzzzzzzz2', $2, now())",
        )
        .bind(did)
        .bind(REV)
        .execute(pool)
        .await
        .expect("sync_state");
    }
    let mut sets = ScopeSets::default();
    for (d, _) in members {
        sets.scope.insert(d.clone());
        sets.members.insert(d.clone());
    }
    sets
}

/// The real writer, with the real private tier and at-rest hooks.
pub(crate) struct Records {
    pub pool: PgPool,
    pub writer: Writer,
    pub glue: PipelineGlue,
}

impl Records {
    pub(crate) fn new(pool: &PgPool, scope: ScopeState, test: &str) -> Self {
        let hooks = at_rest_hooks(data_dir(test)).expect("at-rest hooks");
        Self {
            pool: pool.clone(),
            writer: Writer::new(pool.clone(), scope, Arc::new(KryphocronPrivateTier)),
            glue: PipelineGlue::new(GlueSinks::log(CorrelationKey::from_bytes([9; 32])), hooks),
        }
    }

    /// Encode `text` with the real hooks, as a PDS would write it.
    pub(crate) async fn encoded_post(&self, owner: &str, rkey: &str, text: &str, audience: Option<&str>) -> Value {
        self.encoded_bytes(owner, rkey, text.as_bytes(), audience).await
    }

    /// Encode the payload `bytes` with the real hooks: [`Self::encoded_post`]
    /// for any payload, text or not.
    pub(crate) async fn encoded_bytes(&self, owner: &str, rkey: &str, bytes: &[u8], audience: Option<&str>) -> Value {
        let nsid = Nsid::new(NSID_POST_PRIVATE).expect("nsid");
        let did = Did::new(owner).expect("did");
        let ctx = RecordContentContext::new(
            nsid.clone(),
            RecordKey::new(rkey).expect("rkey"),
            did.clone(),
            audience.map(|a| AtUri::new(a).expect("at-uri")),
            did.clone(),
            TargetRepresentation::structural_only(StructuralRepresentation::Resource { did, nsid }),
            TraceId::from_bytes([1; 16]),
            Default::default(),
        );
        let encoded = kryphocron::encode_record_content(
            self.glue.at_rest_hooks().expect("hooks"),
            self.glue.user_sink(),
            bytes,
            &ctx,
            Instant::now() + Duration::from_secs(2),
            SystemTime::now(),
        )
        .await
        .expect("encode");
        let hex: String = encoded.content.iter().map(|b| format!("{b:02x}")).collect();
        let mut record = json!({
            "$type": NSID_POST_PRIVATE,
            "encodedContent": hex,
            "encodedContentCodec": encoded.codec.as_str(),
            "createdAt": "2026-09-26T12:00:00.000Z",
        });
        if let Some(g) = &encoded.generation {
            record["encodedContentGeneration"] = json!(g.as_str());
        }
        if let Some(a) = audience {
            record["audienceList"] = json!(a);
        }
        record
    }

    /// Ingest one record through the firehose writer.
    pub(crate) async fn ingest(&self, repo: &str, collection: &str, rkey: &str, record: Value) {
        self.apply_from(WriteSource::Firehose, repo, Action::Create, collection, rkey, REV, Some(record)).await;
    }

    /// Apply one op through the firehose writer at `rev`, as `source` writes
    /// it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn apply_from(
        &self,
        source: WriteSource,
        repo: &str,
        action: Action,
        collection: &str,
        rkey: &str,
        rev: &str,
        record: Option<Value>,
    ) {
        let cid = record.as_ref().map(|_| if rev == REV { format!("bafy{rkey}") } else { format!("bafy{rkey}{rev}") });
        // Audiences are held here, never ingested (private-audiences
        // design): the fixture stores and edits them as a repository write
        // once did, so the read-rule tests keep their meaning.
        if collection == NSID_AUDIENCE {
            self.seed_audience(source, repo, action, rkey, rev, cid.as_deref(), record.as_ref()).await;
            return;
        }
        let report = self
            .writer
            .apply(
                repo,
                rev,
                &[RawOp {
                    action,
                    collection: collection.into(),
                    rkey: rkey.into(),
                    cid,
                    record,
                }],
                ApplyOptions {
                    advance_applied_rev: false,
                    dead_letter_readiness: false,
                    attempts: 1,
                    live: false,
                    subscription_rules: false,
                    source,
                },
            )
            .await
            .expect("apply");
        assert!(report.failed.is_empty(), "{report:?}");
    }

    /// An audience op stored as held rows ([`audiences::seed`]), with the
    /// owner set updated after commit as the writer updates it.
    #[allow(clippy::too_many_arguments)]
    async fn seed_audience(
        &self,
        source: WriteSource,
        repo: &str,
        action: Action,
        rkey: &str,
        rev: &str,
        cid: Option<&str>,
        record: Option<&Value>,
    ) {
        let mut tx = self.pool.begin().await.expect("tx");
        let applied = match (action, record) {
            (Action::Delete, _) | (_, None) => {
                audiences::unseed(&mut tx, &format!("at://{repo}/{NSID_AUDIENCE}/{rkey}"), rev).await.expect("unseed")
            }
            (_, Some(record)) => audiences::seed(&mut tx, repo, rkey, cid.unwrap_or("bafy"), rev, record, source == WriteSource::Backfill)
                .await
                .expect("seed"),
        };
        tx.commit().await.expect("commit");
        audiences::settle_owner_set(self.writer.scope(), &self.pool, &applied).await;
    }
}
