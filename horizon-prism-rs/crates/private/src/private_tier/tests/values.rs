//! Each kryphocron post's lossless value: checked against its CID at
//! ingest, kept only verified and as hashed, repaired from the author's PDS
//! when it arrives in a form that cannot be checked, never for a post taken
//! down; the queue filled by its migration and emptied by every delete; and
//! the public records' `updated_at`, moved only by a new CID.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine;

use super::*;
use crate::firehose::backfill::{BackfillSource, ListPage, ListedRecord, PrepareError};
use crate::private_tier::value::{self, ValueRepairs};

/// A PDS for the repairs: records by URI, listed two to a page; counts its
/// `getRecord` and `listRecords` calls.
#[derive(Default)]
struct RepairPds {
    records: Mutex<HashMap<String, ListedRecord>>,
    prepare: Mutex<HashMap<String, PrepareError>>,
    gets: AtomicUsize,
    lists: AtomicUsize,
}

impl RepairPds {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Serve `value` at `uri`, claiming `cid`.
    fn put(&self, uri: &str, cid: &str, value: &Value) {
        self.records.lock().expect("lock").insert(uri.to_string(), ListedRecord { uri: uri.to_string(), cid: cid.to_string(), value: value.clone() });
    }

    fn calls(&self) -> (usize, usize) {
        (self.gets.load(Ordering::SeqCst), self.lists.load(Ordering::SeqCst))
    }
}

#[async_trait]
impl BackfillSource for RepairPds {
    async fn prepare(&self, did: &str) -> Result<String, PrepareError> {
        match self.prepare.lock().expect("lock").get(did) {
            Some(e) => Err(e.clone()),
            None => Ok("https://pds.test".to_string()),
        }
    }

    async fn latest_rev(&self, _: &str, _: &str) -> Result<String, String> {
        Ok(REV.to_string())
    }

    async fn list_records(&self, _: &str, did: &str, collection: &str, cursor: Option<&str>) -> Result<ListPage, String> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        let prefix = format!("at://{did}/{collection}/");
        let mut all: Vec<ListedRecord> = self.records.lock().expect("lock").values().filter(|r| r.uri.starts_with(&prefix)).cloned().collect();
        all.sort_by(|a, b| a.uri.cmp(&b.uri));
        let from: usize = cursor.map_or(0, |c| c.parse().expect("cursor"));
        let page: Vec<ListedRecord> = all.iter().skip(from).take(2).cloned().collect();
        let next = (from + 2 < all.len()).then(|| (from + 2).to_string());
        Ok(ListPage { records: page, cursor: next })
    }

    async fn get_record(&self, _: &str, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, String> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        Ok(self.records.lock().expect("lock").get(&format!("at://{did}/{collection}/{rkey}")).cloned())
    }

    async fn inbound_blocks(&self, _: &str, _: Option<&str>) -> Result<crate::microcosm::LinksPage, String> {
        Ok(crate::microcosm::LinksPage { total: 0, linking_records: Vec::new(), cursor: None })
    }
}

/// A record in the PDS's form: `encodedContent` as `$bytes`, unpadded as
/// ATProto JSON writes it.
fn pds_form(firehose: &Value) -> Value {
    let mut v = firehose.clone();
    if let Some(Value::String(h)) = v.get("encodedContent") {
        let bytes = hex::decode(h).expect("hex");
        v["encodedContent"] = json!({ "$bytes": base64::engine::general_purpose::STANDARD_NO_PAD.encode(bytes) });
    }
    v
}

/// The CID of a record in ATProto JSON.
fn cid_of(v: &Value) -> String {
    let lex = proto_blue::lex_json::json_to_lex_with(v, proto_blue::lex_json::LexParseOptions::strict()).expect("lex");
    proto_blue::lex_cbor::cid_for_lex(&lex).expect("cid").to_string()
}

/// One op through the writer with its own CID.
#[allow(clippy::too_many_arguments)]
async fn put(f: &Fixture, source: WriteSource, repo: &str, collection: &str, rkey: &str, rev: &str, cid: &str, record: Value) {
    let report = f
        .writer
        .apply(
            repo,
            rev,
            &[RawOp { action: Action::Create, collection: collection.into(), rkey: rkey.into(), cid: Some(cid.into()), record: Some(record) }],
            ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, attempts: 1, live: false, subscription_rules: false, source },
        )
        .await
        .expect("apply");
    assert!(report.failed.is_empty(), "{report:?}");
}

/// A post's stored value, as text, and `record_ok`; `None` for no row.
async fn stored(p: &PgPool, uri: &str) -> Option<(Option<String>, bool)> {
    let row: Option<(Option<Vec<u8>>, bool)> =
        sqlx::query_as("SELECT record, record_ok FROM private_posts WHERE uri = $1").bind(uri).fetch_optional(p).await.expect("row");
    row.map(|(r, ok)| (r.map(|b| crate::db::ids::decode_record(&b, &HashMap::new()).expect("no dictionary")), ok))
}

/// A post's repair: the CID wanted, attempts, given up, last error.
async fn repair(p: &PgPool, uri: &str) -> Option<(String, i32, bool, Option<String>)> {
    sqlx::query_as("SELECT cid, attempts, gave_up_at IS NOT NULL, last_error FROM private_value_repairs WHERE uri = $1")
        .bind(uri)
        .fetch_optional(p)
        .await
        .expect("repair")
}

async fn count(p: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(p).await.expect(sql)
}

/// Make every queued repair due now.
async fn due(p: &PgPool) {
    exec(p, "UPDATE private_value_repairs SET not_before = now()").await;
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn values_verify_at_ingest_and_are_repaired_from_the_pds() {
    let test = "private-values";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let uri = |rkey: &str| format!("at://{ALICE}/{NSID_POST_PRIVATE}/{rkey}");

    // The firehose's form verifies once re-typed; the PDS's directly. The
    // text kept is the PDS's form, and it hashes to the CID.
    let firehose = f.post_record(ALICE, "3kvalue11111", &aud, None).await;
    let cid = cid_of(&pds_form(&firehose));
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue11111", REV, &cid, firehose.clone()).await;
    let (text, ok) = stored(p, &uri("3kvalue11111")).await.expect("row");
    assert!(ok);
    let kept: Value = serde_json::from_str(&text.expect("value")).expect("json");
    assert_eq!(kept, pds_form(&firehose));
    assert_eq!(cid_of(&kept), cid);
    assert_eq!(repair(p, &uri("3kvalue11111")).await, None, "a verified post has no repair");
    let pds_record = pds_form(&f.post_record(ALICE, "3kvalue22222", &aud, None).await);
    put(&f, WriteSource::Backfill, ALICE, NSID_POST_PRIVATE, "3kvalue22222", REV, &cid_of(&pds_record), pds_record).await;
    assert_eq!(stored(p, &uri("3kvalue22222")).await.map(|r| r.1), Some(true));

    // A verified value is never replaced by an unverified one at its CID.
    let mut odd = firehose.clone();
    odd["extra"] = json!("00ff10");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue11111", REV2, &cid, odd).await;
    assert_eq!(stored(p, &uri("3kvalue11111")).await.map(|r| (r.0.is_some(), r.1)), Some((true, true)));

    // An unknown bytes field in hex cannot be checked: no value, a repair
    // queued for its CID, the mismatch counted.
    let before = value::mismatches_last_day();
    let mut unknown_firehose = f.post_record(ALICE, "3kvalue33333", &aud, None).await;
    let mut unknown_pds = pds_form(&unknown_firehose);
    unknown_pds["extra"] = json!({"$bytes": "AP8Q"});
    unknown_firehose["extra"] = json!("00ff10");
    let unknown_cid = cid_of(&unknown_pds);
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue33333", REV, &unknown_cid, unknown_firehose).await;
    assert_eq!(stored(p, &uri("3kvalue33333")).await, Some((None, false)));
    assert_eq!(repair(p, &uri("3kvalue33333")).await, Some((unknown_cid.clone(), 0, false, None)));
    assert!(value::mismatches_last_day() > before);

    // The repair: the value hashes to the row's CID, so it is kept whatever
    // the PDS claims, and served; the repair row goes.
    let pds = RepairPds::new();
    pds.put(&uri("3kvalue33333"), "bafyclaimedother", &unknown_pds);
    let repairs = ValueRepairs::new(p.clone(), f.writer.scope().clone(), Arc::<RepairPds>::clone(&pds) as Arc<dyn BackfillSource>);
    repairs.pass().await.expect("pass");
    let (text, ok) = stored(p, &uri("3kvalue33333")).await.expect("row");
    assert!(ok);
    assert_eq!(cid_of(&serde_json::from_str(&text.expect("value")).expect("json")), unknown_cid);
    assert_eq!(repair(p, &uri("3kvalue33333")).await, None);

    // A post whose commit is the repo's latest: a listing at the stored rev
    // meets LWW, and its same-CID value still repairs the row.
    let mut late = pds_form(&f.post_record(ALICE, "3kvalue44444", &aud, None).await);
    late["extra"] = json!({"$bytes": "AP8Q"});
    let late_cid = cid_of(&late);
    let mut late_firehose = late.clone();
    late_firehose["extra"] = json!("00ff10");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue44444", REV, &late_cid, late_firehose.clone()).await;
    assert_eq!(stored(p, &uri("3kvalue44444")).await, Some((None, false)));
    put(&f, WriteSource::Backfill, ALICE, NSID_POST_PRIVATE, "3kvalue44444", REV, &late_cid, late.clone()).await;
    assert_eq!(stored(p, &uri("3kvalue44444")).await.map(|r| r.1), Some(true));
    assert_eq!(repair(p, &uri("3kvalue44444")).await, None);

    // A new CID behind a given-up repair starts it over, and is repaired.
    let given_up = uri("3kvalue12121");
    f.private_post(ALICE, "3kvalue12121", &aud, None).await;
    exec(p, &format!("UPDATE private_value_repairs SET gave_up_at = now(), attempts = 8, last_error = 'x' WHERE uri = '{given_up}'")).await;
    assert_eq!(repair(p, &given_up).await.map(|r| r.2), Some(true));
    let mut newer = pds_form(&f.post_record(ALICE, "3kvalue12121", &aud, None).await);
    newer["extra"] = json!({"$bytes": "AAAA"});
    let newer_cid = cid_of(&newer);
    let mut newer_firehose = newer.clone();
    newer_firehose["extra"] = json!("000000");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue12121", REV3, &newer_cid, newer_firehose).await;
    assert_eq!(repair(p, &given_up).await, Some((newer_cid.clone(), 0, false, None)));
    pds.put(&given_up, &newer_cid, &newer);
    repairs.pass().await.expect("pass");
    assert_eq!(stored(p, &given_up).await.map(|r| r.1), Some(true));
    // A verified value's new CID clears it until the new one verifies.
    let mut changed = firehose.clone();
    changed["extra"] = json!("00ff10");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue11111", REV3, "bafyanothercid", changed).await;
    assert_eq!(stored(p, &uri("3kvalue11111")).await, Some((None, false)), "the old CID's value goes with it");
    assert_eq!(repair(p, &uri("3kvalue11111")).await.map(|r| r.0), Some("bafyanothercid".to_string()));

    // `cid_at` is when the current CID became current: set on insert, moved
    // by every change of CID, back to an earlier one included, and kept by
    // a write at the same CID.
    let cid_at = |u: String| async move {
        sqlx::query_scalar::<_, DateTime<Utc>>("SELECT cid_at FROM private_posts WHERE uri = $1").bind(u).fetch_one(p).await.expect("cid_at")
    };
    let flip = uri("3kvalueflip2");
    let flip_record = f.post_record(ALICE, "3kvalueflip2", &aud, None).await;
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalueflip2", REV, "bafyflipa", flip_record.clone()).await;
    let a1 = cid_at(flip.clone()).await;
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalueflip2", REV2, "bafyflipb", flip_record.clone()).await;
    let b = cid_at(flip.clone()).await;
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalueflip2", REV3, "bafyflipa", flip_record.clone()).await;
    let a2 = cid_at(flip.clone()).await;
    assert!(a1 < b && b < a2, "{a1} {b} {a2}");
    put(&f, WriteSource::Backfill, ALICE, NSID_POST_PRIVATE, "3kvalueflip2", "3kaaaaaaaaad2", "bafyflipa", flip_record).await;
    assert_eq!(cid_at(flip).await, a2, "the same CID re-listed");

    // A non-member's post (kept under rule 2) needs no membership to repair.
    let eve = format!("at://{EVE}/{NSID_POST_PRIVATE}/3kevereply22");
    let eve_record = pds_form(&f.post_record(EVE, "3kevereply22", &aud, Some((&uri("3kvalue22222"), &uri("3kvalue22222")))).await);
    let eve_cid = cid_of(&eve_record);
    sqlx::query(
        "INSERT INTO private_posts (uri, author_did, rkey, cid, rev, created_at, reply_parent_uri, reply_root_uri) \
         VALUES ($1, $2, '3kevereply22', $3, $4, now(), $5, $5)",
    )
    .bind(&eve)
    .bind(EVE)
    .bind(&eve_cid)
    .bind(REV)
    .bind(uri("3kvalue22222"))
    .execute(p)
    .await
    .expect("eve");
    exec(p, &format!("INSERT INTO private_value_repairs (uri, cid) VALUES ('{eve}', '{eve_cid}')")).await;
    pds.put(&eve, &eve_cid, &eve_record);
    repairs.pass().await.expect("pass");
    assert_eq!(stored(p, &eve).await.map(|r| r.1), Some(true));

    // A PDS whose claim matches but whose value hashes otherwise: kept
    // nothing, backed off, given up after 8 attempts.
    let bad = uri("3kvalue55555");
    let mut bad_pds = pds_form(&f.post_record(ALICE, "3kvalue55555", &aud, None).await);
    bad_pds["extra"] = json!({"$bytes": "AP8Q"});
    let bad_cid = cid_of(&bad_pds);
    let mut bad_firehose = bad_pds.clone();
    bad_firehose["extra"] = json!("00ff10");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kvalue55555", REV, &bad_cid, bad_firehose).await;
    let mut altered = bad_pds.clone();
    altered["extra"] = json!({"$bytes": "AAAA"});
    pds.put(&bad, &bad_cid, &altered);
    repairs.pass().await.expect("pass");
    let (_, attempts, gave_up, error) = repair(p, &bad).await.expect("queued");
    assert_eq!((attempts, gave_up), (1, false));
    assert!(error.is_some_and(|e| e.contains("does not hash")));
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_value_repairs WHERE uri = '{bad}' AND not_before > now()")).await, 1, "backed off");
    exec(p, &format!("UPDATE private_value_repairs SET attempts = 7, not_before = now() WHERE uri = '{bad}'")).await;
    repairs.pass().await.expect("pass");
    assert_eq!(repair(p, &bad).await.map(|r| (r.1, r.2)), Some((8, true)));
    assert_eq!(stored(p, &bad).await, Some((None, false)), "never served");

    // Not found, an account the PDS no longer hosts, and a version the PDS
    // no longer has: each given up at once.
    let missing = f.private_post(ALICE, "3kvalue66666", &aud, None).await;
    let superseded = f.private_post(ALICE, "3kvalue77777", &aud, None).await;
    pds.put(&superseded, "bafynewerversion", &bad_pds);
    let carol_aud = f.audience(CAROL, "3kcaudience2", Some("list"), &[BOB]).await;
    let carols = f.private_post(CAROL, "3kvalue88888", &carol_aud, None).await;
    pds.prepare.lock().expect("lock").insert(CAROL.to_string(), PrepareError::inactive("deactivated"));
    due(p).await;
    repairs.pass().await.expect("pass");
    assert_eq!(repair(p, &missing).await.map(|r| (r.2, r.3)), Some((true, Some("RecordNotFound".to_string()))));
    assert_eq!(repair(p, &superseded).await.map(|r| (r.2, r.3)), Some((true, Some("superseded".to_string()))));
    assert_eq!(repair(p, &carols).await.map(|r| r.2), Some(true));

    // More than five waiting rows of one author: one listing, paged, and no
    // `getRecord`.
    let mut many = Vec::new();
    for i in 0..7 {
        let rkey = format!("3kmany{i}22222");
        let mut v = pds_form(&f.post_record(DAVE, &rkey, &aud, None).await);
        v["extra"] = json!({"$bytes": "AP8Q"});
        let c = cid_of(&v);
        let mut fh = v.clone();
        fh["extra"] = json!("00ff10");
        put(&f, WriteSource::Firehose, DAVE, NSID_POST_PRIVATE, &rkey, REV, &c, fh).await;
        let u = format!("at://{DAVE}/{NSID_POST_PRIVATE}/{rkey}");
        pds.put(&u, &c, &v);
        many.push(u);
    }
    let (gets, lists) = pds.calls();
    repairs.pass().await.expect("pass");
    let (gets_after, lists_after) = pds.calls();
    assert_eq!(gets_after, gets, "no getRecord");
    assert_eq!(lists_after - lists, 4, "seven records, two to a page");
    for u in &many {
        assert_eq!(stored(p, u).await.map(|r| r.1), Some(true), "{u}");
    }

    // A queued post taken down is never fetched, and its removal takes the
    // repair with it.
    use crate::moderation::takedowns::testing::{StubPds, label, run, worker};
    let taken = f.private_post(ALICE, "3kvalue99999", &aud, None).await;
    pds.put(&taken, "bafy3kvalue99999", &bad_pds);
    let (reconciler, takedown_worker) = worker(p, &f.writer, &StubPds::new(REV), Arc::new(crate::private_tier::umbrae::takedown::Takedowns::new(p.clone(), Arc::default())));
    label(p, &taken, "!takedown").await;
    reconciler.reconcile_all(&[]).await.expect("reconcile");
    let (gets, lists) = pds.calls();
    due(p).await;
    repairs.pass().await.expect("pass");
    assert_eq!(pds.calls(), (gets, lists), "no PDS call");
    assert_eq!(repair(p, &taken).await.map(|r| (r.1, r.2)), Some((0, false)), "skipped, not attempted");
    run(&takedown_worker).await;
    assert_eq!(stored(p, &taken).await, None);
    assert_eq!(repair(p, &taken).await, None, "the removal took the repair");

    // No dictionary holds kryphocron content, and every value is stored
    // with none.
    assert_eq!(count(p, "SELECT count(*) FROM record_dicts WHERE family ILIKE '%private%' OR family ILIKE '%kryphocron%'").await, 0);
    assert_eq!(count(p, "SELECT count(*) FROM private_posts WHERE record IS NOT NULL AND get_byte(record, 0) <> 0").await, 0);
    assert!(count(p, "SELECT count(*) FROM private_posts WHERE record IS NOT NULL").await >= 10);
    db.drop_db().await;
}

/// Migration 0074 over a database without it: one repair per post, `cid_at`
/// from the first index time, the ordered indexes; again, nothing doubled.
/// A release before it changing a post's CID clears the value. Every delete
/// of a post takes its repair.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn migration_0074_queues_every_post_and_deletes_take_the_repairs() {
    let test = "private-values-migration";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB]).await;
    let firehose = f.post_record(ALICE, "3kmigrate111", &aud, None).await;
    let verified = format!("at://{ALICE}/{NSID_POST_PRIVATE}/3kmigrate111");
    put(&f, WriteSource::Firehose, ALICE, NSID_POST_PRIVATE, "3kmigrate111", REV, &cid_of(&pds_form(&firehose)), firehose.clone()).await;
    let posts = [f.private_post(ALICE, "3kmigrate222", &aud, None).await, f.private_post(BOB, "3kmigrate333", &aud, None).await];

    // Back to the release before 0074.
    for sql in [
        "DROP TRIGGER private_posts_cid_changed ON private_posts",
        "DROP FUNCTION private_posts_cid_changed()",
        "DROP TABLE private_value_repairs",
        "ALTER TABLE private_posts DROP COLUMN record, DROP COLUMN record_ok, DROP COLUMN cid_at",
        "DROP INDEX private_posts_author, private_posts_parent, private_posts_quote",
        "CREATE INDEX private_posts_author ON private_posts (author_did, created_at DESC)",
        "CREATE INDEX private_posts_parent ON private_posts (reply_parent_uri)",
        "CREATE INDEX private_posts_quote ON private_posts (quote_uri) WHERE quote_uri IS NOT NULL",
        "UPDATE private_posts SET indexed_at = '2026-10-01T00:00:00Z'",
        "DELETE FROM _sqlx_migrations WHERE version = 74",
    ] {
        exec(p, sql).await;
    }
    for table in ["posts", "lists", "starter_packs", "threadgates", "postgates", "nearhorizon_poll_posts", "labeler_services", "actor_self_records", "actors"] {
        exec(p, &format!("ALTER TABLE {table} DROP COLUMN updated_at")).await;
    }
    crate::db::migrations::MIGRATOR.run(p).await.expect("0074 applies");
    let total = count(p, "SELECT count(*) FROM private_posts").await;
    assert_eq!(total, 3);
    assert_eq!(count(p, "SELECT count(*) FROM private_value_repairs").await, total, "one repair per post");
    assert_eq!(count(p, "SELECT count(*) FROM private_posts WHERE cid_at = '2026-10-01T00:00:00Z' AND NOT record_ok AND record IS NULL").await, total);
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'private_posts' AND indexname IN ('private_posts_author', 'private_posts_parent', 'private_posts_quote') ORDER BY 1",
    )
    .fetch_all(p)
    .await
    .expect("indexes");
    assert_eq!(indexes.len(), 3);
    assert!(indexes.iter().all(|d| d.contains("created_at DESC, uri DESC")), "{indexes:?}");
    // The queued posts are repaired as any other.
    let pds = RepairPds::new();
    let record = pds_form(&firehose);
    let cid: String = sqlx::query_scalar("SELECT cid FROM private_posts WHERE uri = $1").bind(&verified).fetch_one(p).await.expect("cid");
    pds.put(&verified, &cid, &record);
    let repairs = ValueRepairs::new(p.clone(), f.writer.scope().clone(), Arc::<RepairPds>::clone(&pds) as Arc<dyn BackfillSource>);
    repairs.pass().await.expect("pass");
    assert_eq!(stored(p, &verified).await.map(|r| r.1), Some(true));

    // Again: nothing doubled, one trigger.
    exec(p, "DELETE FROM _sqlx_migrations WHERE version = 74").await;
    crate::db::migrations::MIGRATOR.run(p).await.expect("0074 again");
    assert_eq!(count(p, "SELECT count(*) FROM private_value_repairs").await, total - 1);
    assert_eq!(count(p, "SELECT count(*) FROM pg_trigger WHERE tgname = 'private_posts_cid_changed'").await, 1);

    // A release before 0074 changing the CID and not the value: the value
    // goes and `cid_at` moves; the fill queues it on the next upgrade.
    exec(p, &format!("UPDATE private_posts SET cid = 'bafyolderrelease', rev = '{REV3}' WHERE uri = '{verified}'")).await;
    assert_eq!(stored(p, &verified).await, Some((None, false)));
    assert_eq!(count(p, &format!("SELECT count(*) FROM private_posts WHERE uri = '{verified}' AND cid_at <> indexed_at")).await, 1);
    exec(p, "DELETE FROM _sqlx_migrations WHERE version = 74").await;
    crate::db::migrations::MIGRATOR.run(p).await.expect("0074 once more");
    assert_eq!(repair(p, &verified).await.map(|r| r.0), Some("bafyolderrelease".to_string()));

    // Every delete takes the repair: the author's delete, an account's
    // deletion, an author leaving scope, a member's removal, retention, a
    // takedown.
    let queued = |uri: &str| format!("SELECT count(*) FROM private_value_repairs WHERE uri = '{uri}'");
    assert_eq!(count(p, &queued(&posts[0])).await, 1);
    f.apply_op(ALICE, Action::Delete, NSID_POST_PRIVATE, "3kmigrate222", REV2, None).await;
    assert_eq!(count(p, &queued(&posts[0])).await, 0, "the author's delete");
    let mut conn = p.acquire().await.expect("conn");
    assert_eq!(count(p, &queued(&posts[1])).await, 1);
    while KryphocronPrivateTier.purge_did_batch(&mut conn, BOB, 100).await.expect("purge") > 0 {}
    assert_eq!(count(p, &queued(&posts[1])).await, 0, "the account's deletion");
    let eve = |rkey: &str, parent: Option<&str>| {
        let uri = format!("at://{EVE}/{NSID_POST_PRIVATE}/{rkey}");
        let sql = format!(
            "INSERT INTO private_posts (uri, author_did, rkey, cid, rev, created_at, reply_parent_uri, reply_root_uri) \
             VALUES ('{uri}', '{EVE}', '{rkey}', 'bafy{rkey}', '{REV}', now(), {p}, {p}); \
             INSERT INTO private_value_repairs (uri, cid) VALUES ('{uri}', 'bafy{rkey}')",
            p = parent.map_or("NULL".to_string(), |u| format!("'{u}'"))
        );
        (uri, sql)
    };
    let (gone, sql) = eve("3keveout2222", None);
    sqlx::raw_sql(&sql).execute(p).await.expect("eve");
    while KryphocronPrivateTier.purge_out_of_scope_batch(&mut conn, EVE, 100).await.expect("purge") > 0 {}
    assert_eq!(count(p, &queued(&gone)).await, 0, "out of scope");
    let (reply, sql) = eve("3kevereply22", Some(&verified));
    sqlx::raw_sql(&sql).execute(p).await.expect("eve");
    while KryphocronPrivateTier.purge_member_removed_batch(&mut conn, ALICE, 100).await.expect("purge") > 0 {}
    assert_eq!(count(p, &queued(&reply)).await, 0, "the member's removal");
    drop(conn);
    let (kept, sql) = eve("3keveret2222", None);
    sqlx::raw_sql(&sql).execute(p).await.expect("eve");
    {
        use crate::db::retention::{RetentionSettings, RetentionTask};
        let scope = f.writer.scope().clone();
        let settings = RetentionSettings { tombstone_days: 7, notification_days: 90, max_age_days: 0, trend_aggregate_hours: 72 };
        crate::private_tier::retention::PrivateRetention::new(scope.clone()).run(p, &scope, &settings).await.expect("retention");
    }
    assert_eq!(count(p, &queued(&kept)).await, 0, "retention");
    db.drop_db().await;
}

/// The public records' `updated_at`: NULL when the row is first written,
/// set by a new CID, kept by a re-listing at the same CID; for a post, a
/// profile and a record table that keeps its record. A profile's first
/// write sets it: its account's row was there before it.
#[tokio::test]
async fn public_updated_at_moves_only_with_the_cid() {
    let test = "public-updated-at";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let p = &f.pool;
    let at = |table: &'static str, key: &'static str| {
        format!("SELECT t.updated_at FROM {table} t JOIN dids d ON d.id = t.{key} WHERE d.did = '{BOB}'")
    };
    let read = |sql: String| async move { sqlx::query_scalar::<_, Option<DateTime<Utc>>>(&sql).fetch_one(p).await.expect("updated_at") };
    let cases: [(&str, &str, &str, &'static str, &'static str, Value); 3] = [
        (PUBLIC_POST, "3kpublic2222", "posts", "posts", "author", json!({"$type": PUBLIC_POST, "text": "hi", "createdAt": "2026-10-01T00:00:00Z"})),
        ("app.bsky.actor.profile", "self", "actors", "actors", "id", json!({"$type": "app.bsky.actor.profile", "displayName": "Bob"})),
        (
            "app.bsky.graph.list",
            "3klist222222",
            "lists",
            "lists",
            "author",
            json!({"$type": "app.bsky.graph.list", "name": "n", "purpose": "app.bsky.graph.defs#curatelist", "createdAt": "2026-10-01T00:00:00Z"}),
        ),
    ];
    for (collection, rkey, what, table, key, record) in cases {
        put(&f, WriteSource::Firehose, BOB, collection, rkey, REV, "bafyfirst", record.clone()).await;
        assert_eq!(read(at(table, key)).await.is_some(), table == "actors", "{what}: first written");
        put(&f, WriteSource::Firehose, BOB, collection, rkey, REV2, "bafysecond", record.clone()).await;
        let moved = read(at(table, key)).await.unwrap_or_else(|| panic!("{what}: a new CID"));
        put(&f, WriteSource::Backfill, BOB, collection, rkey, REV3, "bafysecond", record).await;
        assert_eq!(read(at(table, key)).await, Some(moved), "{what}: the same CID re-listed");
    }
    db.drop_db().await;
}
