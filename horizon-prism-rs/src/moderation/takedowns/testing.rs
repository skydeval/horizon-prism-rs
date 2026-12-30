//! Takedown test helpers: a bound service's labels, a stub PDS, and the
//! reconciler and worker over a writer.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;
use sqlx::PgPool;

use super::Reconciler;
use crate::aggregations::Purger;
use crate::firehose::backfill::{BackfillSource, ListPage, ListedRecord, PrepareError, XrpcFailure};
use crate::firehose::writer::Writer;
use crate::microcosm::LinksPage;
use crate::moderation::takedown_worker::{HiddenTakedowns, Settings, TakedownWorker};

/// The moderation service of these tests.
pub(crate) const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
/// A second one.
pub(crate) const SERVICE_2: &str = "did:plc:nnnnnnnnnnnnnnnnnnnnnnnn";

/// A kryphocron service: [`label`] and [`negate`] use it for kryphocron
/// records, which a public service's labels do not reach.
pub(crate) const KRYPHOCRON_SERVICE: &str = "did:web:private-labeler.example";

/// Bind the two public services and the kryphocron one.
pub(crate) async fn bind(pool: &PgPool) {
    use crate::moderation::subscriber::Role;
    let sources = [(SERVICE.to_string(), Role::Public), (SERVICE_2.to_string(), Role::Public), (KRYPHOCRON_SERVICE.to_string(), Role::Kryphocron)];
    crate::moderation::sources::sync(pool, &sources).await.expect("bind");
}

/// The service whose list takes `subject`.
fn service_for(subject: &str) -> &'static str {
    if crate::moderation::subscriber::kryphocron_subject(subject) { KRYPHOCRON_SERVICE } else { SERVICE }
}

/// `src`'s verified label `val` on `subject`, in force.
pub(crate) async fn label_from(pool: &PgPool, src: &str, subject: &str, val: &str) {
    bind(pool).await;
    sqlx::query(
        "INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, $3, false, now(), true, 1) \
         ON CONFLICT (src, uri, cid, val) DO UPDATE SET neg = false, verified = true, exp = NULL",
    )
    .bind(src)
    .bind(subject)
    .bind(val)
    .execute(pool)
    .await
    .expect("label");
}

/// The verified label `val` on `subject` of the service whose list takes it.
pub(crate) async fn label(pool: &PgPool, subject: &str, val: &str) {
    label_from(pool, service_for(subject), subject, val).await;
}

/// `src`'s negation of its `val` on `subject`.
pub(crate) async fn negate_from(pool: &PgPool, src: &str, subject: &str, val: &str) {
    sqlx::query("UPDATE external_labels SET neg = true WHERE src = $1 AND uri = $2 AND val = $3")
        .bind(src)
        .bind(subject)
        .bind(val)
        .execute(pool)
        .await
        .expect("negate");
}

/// The negation of its `!takedown` on `subject` by the service whose list
/// takes it.
pub(crate) async fn negate(pool: &PgPool, subject: &str) {
    negate_from(pool, service_for(subject), subject, "!takedown").await;
}

/// A PDS in memory: records by URI, one rev for every repo, and answers set
/// per DID or URI. Counts every call.
#[derive(Default)]
pub(crate) struct StubPds {
    records: Mutex<HashMap<String, ListedRecord>>,
    rev: Mutex<String>,
    prepare: Mutex<HashMap<String, PrepareError>>,
    get: Mutex<HashMap<String, XrpcFailure>>,
    pub calls: AtomicUsize,
}

impl StubPds {
    pub(crate) fn new(rev: &str) -> Arc<Self> {
        let pds = Self::default();
        *pds.rev.lock().expect("lock") = rev.to_string();
        Arc::new(pds)
    }

    /// Serve `value` at `uri` with `cid`.
    pub(crate) fn put(&self, uri: &str, cid: &str, value: &Value) {
        self.records.lock().expect("lock").insert(uri.to_string(), ListedRecord { uri: uri.to_string(), cid: cid.to_string(), value: value.clone() });
    }

    /// Answer nothing at `uri`.
    pub(crate) fn remove(&self, uri: &str) {
        self.records.lock().expect("lock").remove(uri);
    }

    /// `getRepoStatus` for `did` answers this, or (with `None`) active.
    pub(crate) fn prepare_answers(&self, did: &str, error: Option<PrepareError>) {
        let mut m = self.prepare.lock().expect("lock");
        match error {
            Some(e) => m.insert(did.to_string(), e),
            None => m.remove(did),
        };
    }

    /// `getRecord` of `uri` fails with this, or (with `None`) answers.
    pub(crate) fn get_fails(&self, uri: &str, failure: Option<XrpcFailure>) {
        let mut m = self.get.lock().expect("lock");
        match failure {
            Some(f) => m.insert(uri.to_string(), f),
            None => m.remove(uri),
        };
    }

    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

/// An XRPC failure with an error name.
pub(crate) fn xrpc(status: u16, error: &str) -> XrpcFailure {
    XrpcFailure { status: Some(status), error: Some(error.to_string()), message: format!("HTTP {status} {error}") }
}

#[async_trait]
impl BackfillSource for StubPds {
    async fn prepare(&self, did: &str) -> Result<String, PrepareError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.prepare.lock().expect("lock").get(did) {
            Some(e) => Err(e.clone()),
            None => Ok("https://pds.test".to_string()),
        }
    }

    async fn latest_rev(&self, _pds: &str, _did: &str) -> Result<String, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.rev.lock().expect("lock").clone())
    }

    async fn list_records(&self, _pds: &str, _did: &str, _collection: &str, _cursor: Option<&str>) -> Result<ListPage, String> {
        Ok(ListPage { records: Vec::new(), cursor: None })
    }

    async fn get_record(&self, pds: &str, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, String> {
        self.get_record_answer(pds, did, collection, rkey).await.map_err(|f| f.message)
    }

    async fn get_record_answer(&self, _pds: &str, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, XrpcFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let uri = format!("at://{did}/{collection}/{rkey}");
        if let Some(f) = self.get.lock().expect("lock").get(&uri) {
            return Err(f.clone());
        }
        Ok(self.records.lock().expect("lock").get(&uri).cloned())
    }

    async fn inbound_blocks(&self, _member: &str, _cursor: Option<&str>) -> Result<LinksPage, String> {
        Ok(LinksPage { total: 0, linking_records: Vec::new(), cursor: None })
    }
}

/// The reconciler and the worker over `writer`, fetching from `pds` and
/// withholding through `hidden`.
pub(crate) fn worker(pool: &PgPool, writer: &Writer, pds: &Arc<StubPds>, hidden: Arc<dyn HiddenTakedowns>) -> (Reconciler, TakedownWorker) {
    let reconciler = Reconciler::new(pool.clone(), writer.scope().clone());
    let purger = Purger::new(pool.clone(), writer.scope().clone(), Arc::clone(writer.private()));
    let source: Arc<dyn BackfillSource> = Arc::<StubPds>::clone(pds);
    let worker = TakedownWorker::new(pool.clone(), writer.clone(), purger, source, &reconciler, hidden, Settings::default());
    (reconciler, worker)
}

/// Reconcile every subject, then work both lanes until nothing is due.
pub(crate) async fn settle(reconciler: &Reconciler, worker: &TakedownWorker) {
    reconciler.reconcile_all(&[]).await.expect("reconcile");
    run(worker).await;
}

/// Work both lanes until nothing is due.
pub(crate) async fn run(worker: &TakedownWorker) {
    for _ in 0..10 {
        let n = worker.run_due(true).await.expect("uri lane") + worker.run_due(false).await.expect("did lane");
        if n == 0 {
            return;
        }
    }
}

/// `subject`'s row: state and `sources`.
pub(crate) async fn sources(pool: &PgPool, subject: &str) -> Option<(String, Vec<String>)> {
    sqlx::query_as("SELECT state, sources FROM takedowns WHERE subject = $1").bind(subject).fetch_optional(pool).await.expect("sources")
}

/// `subject`'s row: state, last answer, whether it waits on the PDS.
pub(crate) async fn row(pool: &PgPool, subject: &str) -> Option<(String, Option<String>, bool)> {
    sqlx::query_as("SELECT state, last_answer, waiting_since IS NOT NULL FROM takedowns WHERE subject = $1")
        .bind(subject)
        .fetch_optional(pool)
        .await
        .expect("row")
}
