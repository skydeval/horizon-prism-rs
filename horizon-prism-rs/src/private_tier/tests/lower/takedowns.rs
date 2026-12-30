//! The moderation services' takedowns on the public side: refusal, the
//! removal of a record and of an account, the copies outside the tables,
//! negations and what the PDS answers, and what does not remove.

use std::sync::Arc;

use chrono::Utc;
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::moderation::takedowns::testing::{SERVICE, SERVICE_2, StubPds, label, label_from, negate, negate_from, row, run, settle, worker, xrpc};
use crate::moderation::takedowns::{Reconciler, Takedowns, at_startup};
use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::firehose::backfill::PrepareError;
use crate::firehose::writer::{Action, ApplyOptions, ApplyReport, OpOutcome, RawOp, WriteSource, Writer};
use crate::moderation::takedown_worker::TakedownWorker;
use crate::private_contract::PrivateTier;
use crate::private_tier::KryphocronPrivateTier;
use crate::test_support::{TestDb, fresh_db};

pub(super) const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
pub(super) const DAVE: &str = "did:plc:dddddddddddddddddddddddd";
const SUBJECT: &str = "did:plc:ssssssssssssssssssssssss";
const R1: &str = "3kaaaaaaaaaa2";
pub(super) const POST: &str = "app.bsky.feed.post";
const LIKE: &str = "app.bsky.feed.like";
const FOLLOW: &str = "app.bsky.graph.follow";
const LIST: &str = "app.bsky.graph.list";
const ITEM: &str = "app.bsky.graph.listitem";
const PROFILE: &str = "app.bsky.actor.profile";
const MODLIST: &str = "app.bsky.graph.defs#modlist";

pub(super) struct Env {
    pub(super) db: TestDb,
    pub(super) scope: ScopeState,
    pub(super) writer: Writer,
    pub(super) reconciler: Reconciler,
    pub(super) worker: TakedownWorker,
    pub(super) pds: Arc<StubPds>,
}

/// Alice, Bob and Dave are ready members, in S.
pub(super) async fn env(test: &str) -> Option<Env> {
    env_with(test, None).await
}

/// [`env`], the writer telling `feed`.
async fn env_with(test: &str, feed: Option<crate::firehose::feed::FeedTap>) -> Option<Env> {
    let db = fresh_db(test).await?;
    let p = &db.pool;
    let mut sets = ScopeSets::default();
    for did in [ALICE, BOB, DAVE] {
        crate::test_support::actors::put(p, did, &[]).await;
        sqlx::query("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ($1, 'admin', now(), now())").bind(did).execute(p).await.expect("member");
        sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)").bind(did).execute(p).await.expect("scope");
        sets.members.insert(did.to_string());
        sets.scope.insert(did.to_string());
    }
    let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
    let private: Arc<dyn PrivateTier> = Arc::new(KryphocronPrivateTier);
    let writer = Writer::new(p.clone(), scope.clone(), private);
    let writer = match feed {
        Some(tap) => writer.with_feed(tap),
        None => writer,
    };
    let pds = StubPds::new(R1);
    let (reconciler, worker) = worker(p, &writer, &pds, Arc::new(crate::private_tier::umbrae::takedown::Takedowns::new(p.clone(), Arc::default())));
    Some(Env { db, scope, writer, reconciler, worker, pds })
}

fn options(source: WriteSource) -> ApplyOptions {
    ApplyOptions { advance_applied_rev: false, dead_letter_readiness: false, attempts: 1, live: true, subscription_rules: true, source }
}

pub(super) fn post(text: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": "2026-10-01T00:00:00.000Z"})
}

impl Env {
    pub(super) fn pool(&self) -> &PgPool {
        &self.db.pool
    }

    async fn write(&self, repo: &str, collection: &str, rkey: &str, record: &Value, source: WriteSource) -> ApplyReport {
        let op = RawOp { action: Action::Create, collection: collection.into(), rkey: rkey.into(), cid: Some(format!("bafy{rkey}")), record: Some(record.clone()) };
        self.writer.apply(repo, R1, &[op], options(source)).await.expect("apply")
    }

    pub(super) async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(self.pool()).await.expect(sql)
    }

    /// Store `record` here and on the PDS.
    pub(super) async fn put(&self, repo: &str, collection: &str, rkey: &str, record: &Value) -> String {
        let report = self.write(repo, collection, rkey, record, WriteSource::Firehose).await;
        assert_eq!(report.outcomes, [OpOutcome::Written], "{collection}");
        let uri = format!("at://{repo}/{collection}/{rkey}");
        self.pds.put(&uri, &format!("bafy{rkey}"), record);
        uri
    }

    /// Alice's list, which Dave mutes, so its items are copied.
    async fn subscribed_list(&self, rkey: &str) -> String {
        let list = self.put(ALICE, LIST, rkey, &json!({"$type": LIST, "name": "l", "purpose": MODLIST, "createdAt": "2026-10-01T00:00:00Z"})).await;
        let budget = crate::subscriptions::references::Budget { max_references: 5, max_owners: 5 };
        crate::subscriptions::references::mute_list(self.pool(), DAVE, &list, budget).await.expect("mute");
        crate::subscriptions::list_phase::apply(self.pool(), &list, 600).await.expect("list phase");
        sqlx::query("UPDATE subscribed_lists SET purpose = $2, purpose_rev = $3 WHERE list_uri = $1").bind(&list).bind(MODLIST).bind(R1).execute(self.pool()).await.expect("purpose");
        self.scope.refresh_subscribed(self.pool(), std::slice::from_ref(&list)).await.expect("refresh");
        list
    }

    pub(super) async fn settle(&self) {
        settle(&self.reconciler, &self.worker).await;
    }
}

fn item(list: &str) -> Value {
    json!({"$type": ITEM, "list": list, "subject": SUBJECT, "createdAt": "2026-10-01T00:00:00Z"})
}

/// A takedown of a record, and one of an account, refuse what arrives
/// later on every path, and no refusal leaves a tombstone.
#[tokio::test]
async fn t15_a_takedown_before_the_record_refuses_it() {
    let Some(e) = env("takedown_t15_refusal").await else {
        return;
    };
    let p = e.pool();
    let list = e.subscribed_list("3klist222222").await;
    let early = format!("at://{ALICE}/{POST}/3kearlyaaaaa2");
    let item_uri = format!("at://{ALICE}/{ITEM}/3kitem222222");
    label(p, &early, "!takedown").await;
    label(p, &item_uri, "!takedown").await;
    label(p, BOB, "!takedown").await;
    e.settle().await;
    assert!(e.scope.takedowns().refuses(&early) && e.scope.takedowns().refuses(BOB));

    // The firehose, backfill and an index request: admission refuses.
    for source in [WriteSource::Firehose, WriteSource::Backfill, WriteSource::IndexRequest] {
        let r = e.write(ALICE, POST, "3kearlyaaaaa2", &post("early"), source).await;
        assert_eq!(r.outcomes, [OpOutcome::Rejected("taken_down")], "{source:?}");
    }
    let r = e.write(BOB, POST, "3kbob2222222", &post("bob"), WriteSource::Firehose).await;
    assert_eq!(r.outcomes, [OpOutcome::Rejected("taken_down")]);
    assert_eq!(e.count("SELECT count(*) FROM posts").await, 0);
    // A follow of a tracked repo by a taken-down account writes no
    // tombstone, as a rejected follow otherwise would.
    let follow = json!({"$type": FOLLOW, "subject": ALICE, "createdAt": "2026-10-01T00:00:00Z"});
    assert_eq!(e.write(BOB, FOLLOW, "3kfollow2222", &follow, WriteSource::Firehose).await.outcomes, [OpOutcome::Rejected("taken_down")]);
    assert_eq!(e.count("SELECT count(*) FROM record_tombstones").await, 0);
    // The inbound passes.
    assert_eq!(e.writer.apply_inbound_blocks(ALICE, &[(BOB.to_string(), "3kblock22222".to_string())]).await.expect("blocks"), 0);
    let alice_post = e.put(ALICE, POST, "3kalice22222", &post("a")).await;
    assert_eq!(e.writer.apply_inbound_reposts(&alice_post, &[(BOB.to_string(), "3krepost2222".to_string())]).await.expect("reposts"), 0);
    // The copy rule: a taken-down list item is not copied; another is.
    let r = e.write(ALICE, ITEM, "3kitem222222", &item(&list), WriteSource::Firehose).await;
    assert_eq!(r.outcomes, [OpOutcome::Rejected("taken_down")]);
    assert_eq!(e.count("SELECT count(*) FROM subscribed_list_items").await, 0);
    e.write(ALICE, ITEM, "3kitemok2222", &item(&list), WriteSource::Firehose).await;
    assert_eq!(e.count("SELECT count(*) FROM subscribed_list_items").await, 1);
    // The outline leaves out the post's create.
    let op = crate::thread_outline::ops::Op::Create(crate::thread_outline::ops::PostOp {
        author: ALICE.to_string(),
        rkey: crate::thread_outline::ops::tid_value("3kearlyaaaaa2").expect("tid"),
        parent: None,
        root: None,
        created_at: Utc::now(),
        rev: 1,
    });
    let mut conn = p.acquire().await.expect("conn");
    let id = crate::thread_outline::id::StreamId::new(1, 0);
    crate::thread_outline::flush::apply(&mut conn, &[(id, op.clone())], &Default::default(), &e.scope.takedowns()).await.expect("flush");
    assert_eq!(e.count("SELECT count(*) FROM outline_posts").await, 0);
    crate::thread_outline::flush::apply(&mut conn, &[(id, op)], &Default::default(), &Takedowns::default()).await.expect("flush");
    assert_eq!(e.count("SELECT count(*) FROM outline_posts").await, 1, "the control is written");
    drop(conn);
    e.db.drop_db().await;
}

/// The list sync: a taken-down owner's run ends with nothing listed; a
/// taken-down item and a taken-down list's purpose are not written.
#[tokio::test]
async fn t15_the_list_sync_refuses_taken_down_items_and_owners() {
    use crate::subscriptions::copy::Limits;
    use crate::subscriptions::sync::{ListedItem, Listing, reconcile, snapshot, write_purposes};
    let Some(e) = env("takedown_t15_list_sync").await else {
        return;
    };
    let p = e.pool();
    let list = e.subscribed_list("3klist222222").await;
    let generation: i64 = sqlx::query_scalar("UPDATE backfill_jobs SET state = 'running' WHERE did = $1 AND depth = 'list_sync' RETURNING generation")
        .bind(ALICE)
        .fetch_one(p)
        .await
        .expect("job");
    let listed = |rkey: &str| ListedItem { uri: format!("at://{ALICE}/{ITEM}/{rkey}"), rkey: rkey.to_string(), cid: "c".into(), list_uri: list.clone(), subject_did: SUBJECT.into() };
    let listing = Listing {
        rev: "3kzzzzzzzzzz2".into(),
        lists: Some([(list.clone(), Some("app.bsky.graph.defs#curatelist".to_string()))].into_iter().collect()),
        items: vec![listed("3kgood222222"), listed("3kdown222222")],
        items_complete: true,
    };
    label(p, &format!("at://{ALICE}/{ITEM}/3kdown222222"), "!takedown").await;
    label(p, &list, "!takedown").await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    let snap = snapshot(p, ALICE, generation).await.expect("snapshot");
    write_purposes(p, &e.scope, &snap, &listing).await.expect("purposes");
    let purpose: Option<String> = sqlx::query_scalar("SELECT purpose FROM subscribed_lists").fetch_one(p).await.expect("purpose");
    assert_eq!(purpose.as_deref(), Some(MODLIST), "a taken-down list's purpose is not written");
    reconcile(p, &e.scope, &snap, &listing, Limits { max_items: 10, tombstones_max_per_owner: 100 }).await.expect("reconcile");
    let copied: Vec<String> = sqlx::query_scalar("SELECT rkey FROM subscribed_list_items").fetch_all(p).await.expect("items");
    assert_eq!(copied, ["3kgood222222"]);
    // An owner taken down: the run lists nothing and ends.
    struct Never;
    #[async_trait::async_trait]
    impl crate::subscriptions::run::OwnerSource for Never {
        async fn status(&self, _owner: &str) -> Result<crate::subscriptions::run::OwnerStatus, String> {
            panic!("no listing for a taken-down owner")
        }
        async fn records(&self, _owner: &str, _generation: i64) -> Result<Box<dyn crate::subscriptions::fetch::OwnerRecords>, String> {
            panic!("no listing for a taken-down owner")
        }
    }
    label(p, ALICE, "!takedown").await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    let settings = crate::subscriptions::run::Settings {
        max_items: 10,
        tombstones_max_per_owner: 100,
        min_interval_secs: 600,
        bounds: crate::subscriptions::fetch::Bounds {
            max_records: 100,
            max_pages: 1,
            probe_call: std::time::Duration::from_secs(1),
            min_records_per_call_sec: 1,
            max_call: std::time::Duration::from_secs(1),
            max_wall: std::time::Duration::from_secs(1),
        },
    };
    let outcome = crate::subscriptions::run::run(p, &e.scope, &Never, ALICE, generation, settings, "fast").await;
    assert_eq!(outcome, crate::subscriptions::run::Outcome::TakenDown);
    e.db.drop_db().await;
}

/// A record's removal: each kind of record goes with no tombstone and no
/// rev mark, the notifications others received stay, a post's gates stay,
/// the search row and the cached copies go; then its negation brings each
/// back from the PDS at the repo's unchanged rev.
#[tokio::test]
async fn t16_t19_a_record_is_removed_and_fetched_again() {
    let tap = crate::firehose::feed::FeedTap::new(true);
    let Some(e) = env_with("takedown_t16_uri", Some(tap.clone())).await else {
        return;
    };
    let p = e.pool();
    let mirror = e.scope.takedown_mirror();
    let cache = crate::hydration::ReadCache::new(1 << 20).with_takedowns(mirror);
    e.reconciler.copies().set_cache(cache.clone());
    e.reconciler.copies().set_feed(tap.clone());

    let list = e.subscribed_list("3klist222222").await;
    let the_post = e.put(ALICE, POST, "3kpost222222", &post("a secret post")).await;
    let dave_post = e.put(DAVE, POST, "3kdave222222", &post("dave")).await;
    let like = e.put(ALICE, LIKE, "3klike222222", &json!({"$type": LIKE, "subject": {"uri": dave_post, "cid": "bafy3kdave222222"}, "createdAt": "2026-10-01T00:00:00Z"})).await;
    let profile = e.put(ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "Alice"})).await;
    let item_uri = e.put(ALICE, ITEM, "3kitem222222", &item(&list)).await;
    crate::test_support::records::threadgate(p, ALICE, "3kpost222222", &the_post, None, &[]).await;
    crate::test_support::records::postgate(p, ALICE, "3kpost222222", &the_post, None, &[]).await;
    sqlx::query("INSERT INTO notifications (recipient_did, author_did, reason, record_uri, record_cid) VALUES ($1, $2, 'mention', $3, 'bafy')")
        .bind(DAVE)
        .bind(ALICE)
        .bind(&the_post)
        .execute(p)
        .await
        .expect("notification");
    assert_eq!(e.count("SELECT count(*) FROM subscribed_list_items").await, 1);
    let public = crate::xrpc::pools::Requester::test();
    cache.put_json(&public, &format!("rt:post:{the_post}"), &1u32).await;
    assert!(tap.backlog(Utc::now()).indexed.iter().any(|l| l.did == ALICE && l.text.is_some()), "a snippet to forget");
    let subjects = [&the_post, &like, &profile, &list, &item_uri];
    for s in subjects {
        label(p, s, "!takedown").await;
    }
    e.settle().await;

    for s in subjects {
        assert_eq!(row(p, s).await.map(|r| r.0), Some("active".to_string()), "{s}");
    }
    assert_eq!(e.count("SELECT count(*) FROM posts WHERE author = (SELECT id FROM dids WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa')").await, 0);
    assert_eq!(e.count("SELECT count(*) FROM feed_items WHERE originator = (SELECT id FROM dids WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa')").await, 0);
    assert_eq!(e.count("SELECT count(*) FROM post_search s JOIN dids d ON d.id = s.author WHERE d.did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'").await, 0);
    assert_eq!(e.count("SELECT count(*) FROM likes").await, 0);
    assert_eq!(e.count("SELECT count(*) FROM lists").await, 0);
    assert_eq!(e.count("SELECT count(*) FROM subscribed_list_items").await, 0);
    let profile_row: (Option<Vec<u8>>, Option<i64>) =
        sqlx::query_as("SELECT a.profile_record, a.profile_rev FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1").bind(ALICE).fetch_one(p).await.expect("actor");
    assert_eq!(profile_row, (None, None), "profile cleared with no rev mark");
    let purpose: (Option<String>, Option<String>) = sqlx::query_as("SELECT purpose, purpose_rev FROM subscribed_lists").fetch_one(p).await.expect("list");
    assert_eq!(purpose, (None, None));
    // Dave's notifications: the mention, and the like of his post.
    for (table, n) in [("record_tombstones", 0), ("subscription_tombstones", 0), ("threadgates", 1), ("postgates", 1), ("notifications", 2)] {
        assert_eq!(e.count(&format!("SELECT count(*) FROM {table}")).await, n, "{table}");
    }
    assert!(cache.shared_keys().await.is_empty(), "the cache forgot the post");
    cache.put_json(&public, &format!("rt:post:{the_post}"), &1u32).await;
    assert!(cache.shared_keys().await.is_empty(), "and does not cache it again");
    assert!(tap.backlog(Utc::now()).indexed.iter().all(|l| l.did != ALICE || l.text.is_none()), "the live feed forgot the snippet");
    // Refused while it stands, from any source.
    assert_eq!(e.write(ALICE, POST, "3kpost222222", &post("again"), WriteSource::Firehose).await.outcomes, [OpOutcome::Rejected("taken_down")]);

    // The negations: each comes back at the repo's rev, unchanged since.
    for s in subjects {
        negate(p, s).await;
    }
    e.settle().await;
    for s in subjects {
        assert_eq!(row(p, s).await.map(|r| (r.0, r.1)), Some(("restored".to_string(), Some("found".to_string()))), "{s}");
    }
    assert_eq!(e.count("SELECT count(*) FROM posts").await, 2);
    assert_eq!(e.count("SELECT count(*) FROM likes").await, 1);
    assert_eq!(e.count("SELECT count(*) FROM lists").await, 1);
    let display: Option<String> =
        sqlx::query_scalar("SELECT a.display_name FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1").bind(ALICE).fetch_one(p).await.expect("actor");
    assert_eq!(display.as_deref(), Some("Alice"));
    let purpose: Option<String> = sqlx::query_scalar("SELECT purpose FROM subscribed_lists").fetch_one(p).await.expect("list");
    assert_eq!(purpose.as_deref(), Some(MODLIST), "the purpose comes back with the list");
    assert_eq!(e.count("SELECT count(*) FROM subscribed_list_items").await, 1, "the copy comes back with the item");
    assert_eq!(e.count("SELECT count(*) FROM notifications").await, 2, "no second notification");
    assert_eq!(e.count("SELECT count(*) FROM threadgates").await, 1, "the gate applies again with the post");
    e.db.drop_db().await;
}

/// The dead letters of a taken-down account's commits are deleted and
/// counted; another account's keep their ids.
#[tokio::test]
async fn t16_dead_letters_of_the_subject_go() {
    let Ok(url) = std::env::var("HPRS_TEST_REDIS_URL") else {
        eprintln!("HPRS_TEST_REDIS_URL unset; skipping the dead-letter takedown test");
        return;
    };
    let Some(e) = env("takedown_t16_dead_letters").await else {
        return;
    };
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let mut redis = redis::aio::ConnectionManager::new(redis::Client::open(url).expect("client")).await.expect("redis");
    let stream = format!("test:takedown-dead-letters:{}", rand::random::<u64>());
    let mut ids = Vec::new();
    for repo in [ALICE, DAVE, ""] {
        let data = if repo.is_empty() { format!("a commit naming {ALICE}") } else { "data".to_string() };
        let id: String = redis::cmd("XADD").arg(&stream).arg("*").arg("repo").arg(repo).arg("data_prefix").arg(data).query_async(&mut redis).await.expect("xadd");
        ids.push(id);
    }
    let worker = e.worker.clone().with_dead_letters(redis.clone(), &stream);
    assert_eq!(worker.forget_dead_letters(ALICE).await.expect("forget"), 2);
    let left: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut redis).await.expect("xrange");
    assert_eq!(left.into_iter().map(|(id, _)| id).collect::<Vec<_>>(), [ids[1].clone()], "Dave's entry keeps its id");
    let text = handle.render();
    assert_eq!(crate::test_support::series(&text, crate::moderation::takedowns::METRIC_DEAD_LETTERS, &[]), Some(2.0), "{text}");
    let _: i64 = redis::cmd("DEL").arg(&stream).query_async(&mut redis).await.expect("del");
    e.db.drop_db().await;
}

/// An account's removal: its records' copies go, its subscribers' copies of
/// its list items go and its lists stop acting, its membership and
/// readiness stay; the negation clears readiness and queues its jobs.
#[tokio::test]
async fn t17_t19_an_account_is_removed_and_listed_again() {
    let Some(e) = env("takedown_t17_did").await else {
        return;
    };
    let p = e.pool();
    let list = e.subscribed_list("3klist222222").await;
    e.put(ALICE, ITEM, "3kitem222222", &item(&list)).await;
    e.put(ALICE, POST, "3kpost222222", &post("a")).await;
    let dave_post = e.put(DAVE, POST, "3kdave222222", &post("d")).await;
    e.put(BOB, LIKE, "3klike222222", &json!({"$type": LIKE, "subject": {"uri": format!("at://{ALICE}/{POST}/3kpost222222"), "cid": "bafy"}, "createdAt": "2026-10-01T00:00:00Z"})).await;
    e.put(ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "Alice"})).await;
    sqlx::query("INSERT INTO plural_records (uri, did, rkey, cid, rev, collection, record) VALUES ($1, $2, '3kplural2222', 'c', 'r', 'app.nearhorizon.plural.member', '{}')")
        .bind(format!("at://{ALICE}/app.nearhorizon.plural.member/3kplural2222"))
        .bind(ALICE)
        .execute(p)
        .await
        .expect("plural");
    sqlx::query("INSERT INTO plural_repos (did, state, verified_at) VALUES ($1, 'complete', now())").bind(ALICE).execute(p).await.expect("plural repo");
    sqlx::query("INSERT INTO notifications (recipient_did, author_did, reason, record_uri, record_cid) VALUES ($1, $2, 'like', $3, 'bafy')")
        .bind(DAVE)
        .bind(ALICE)
        .bind(&dave_post)
        .execute(p)
        .await
        .expect("notification");
    // Alice joined with an invite: her takedown reaching active is a
    // sanction counted against her inviter.
    sqlx::query("INSERT INTO invite_codes (code, owner_did, expires_at, used_by) VALUES ('ABCD2345WXYZ', $1, now() + interval '1 day', $2)").bind(DAVE).bind(ALICE).execute(p).await.expect("code");
    sqlx::query("INSERT INTO member_invites (code, did, invited_by, redeemed_at, member_added_at) VALUES ('ABCD2345WXYZ', $1, $2, now() - interval '1 hour', now() - interval '1 hour')")
        .bind(ALICE)
        .bind(DAVE)
        .execute(p)
        .await
        .expect("lineage");
    label(p, ALICE, "!takedown").await;
    e.settle().await;

    assert_eq!(row(p, ALICE).await.map(|r| r.0), Some("active".to_string()));
    assert_eq!(e.count("SELECT count(*) FROM member_invite_events WHERE kind = 'taken_down' AND did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'").await, 1);
    let mut conn = p.acquire().await.expect("conn");
    assert_eq!(crate::invites::lineage::direct_count(&mut conn, DAVE).await.expect("count"), 1);
    drop(conn);
    let alice = "(SELECT id FROM dids WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa')";
    for (what, sql, n) in [
        ("posts", format!("SELECT count(*) FROM posts WHERE author = {alice}"), 0),
        ("lists", format!("SELECT count(*) FROM lists WHERE author = {alice}"), 0),
        ("plural", "SELECT count(*) FROM plural_records".to_string(), 0),
        ("copies", "SELECT count(*) FROM subscribed_list_items".to_string(), 0),
        ("owned lists stay", "SELECT count(*) FROM subscribed_lists WHERE purpose IS NULL AND purpose_rev IS NULL".to_string(), 1),
        ("others' likes stay", "SELECT count(*) FROM likes".to_string(), 1),
        // Bob's like notified Alice; Alice's like notified Dave.
        ("notifications stay", "SELECT count(*) FROM notifications".to_string(), 2),
        ("membership stays", "SELECT count(*) FROM members WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa' AND ready_at IS NOT NULL".to_string(), 1),
        ("references stay", "SELECT count(*) FROM list_references".to_string(), 1),
        ("no authz queued", "SELECT count(*) FROM backfill_jobs WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa' AND state = 'queued' AND depth = 'authz'".to_string(), 0),
        ("no sync owed", "SELECT count(*) FROM purging_dids".to_string(), 0),
    ] {
        assert_eq!(e.count(&sql).await, n, "{what}");
    }
    let profile: Option<i64> = sqlx::query_scalar(&format!("SELECT profile_rev FROM actors WHERE id = {alice}")).fetch_one(p).await.expect("profile");
    assert_eq!(profile, None);
    assert_eq!(e.scope.snapshot().await.subscribed.lists.get(&list), Some(&0), "the owned list's count follows");
    assert_eq!(e.write(ALICE, POST, "3knew2222222", &post("n"), WriteSource::Firehose).await.outcomes, [OpOutcome::Rejected("taken_down")]);

    // The negation: readiness cleared, the member job queued, the list sync
    // asked, the plural fill due.
    negate(p, ALICE).await;
    e.settle().await;
    assert_eq!(row(p, ALICE).await.map(|r| r.0), Some("restored".to_string()));
    assert_eq!(e.count("SELECT count(*) FROM members WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa' AND ready_at IS NULL").await, 1);
    assert_eq!(e.count("SELECT count(*) FROM backfill_jobs WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa' AND depth = 'member' AND state = 'queued'").await, 1);
    assert_eq!(e.count("SELECT count(*) FROM backfill_jobs WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa' AND depth = 'list_sync' AND state = 'queued'").await, 1);
    assert_eq!(e.count("SELECT count(*) FROM plural_repos WHERE next_fill_at IS NOT NULL").await, 1);
    e.db.drop_db().await;
}

/// The startup reconcile finds a label committed with no reconcile; one
/// only a replaying service wants waits for its tip; `reload` keeps the
/// set and its mirror.
#[tokio::test]
async fn t18_the_start_catches_up_and_reload_keeps_the_set() {
    let Some(e) = env("takedown_t18_start").await else {
        return;
    };
    let p = e.pool();
    let missed = format!("at://{DAVE}/{POST}/3kmissed2222");
    label(p, &missed, "!takedown").await;
    let done = at_startup(&e.reconciler, &[SERVICE.to_string(), SERVICE_2.to_string()]).await.expect("start");
    assert_eq!(done.entered, std::slice::from_ref(&missed));
    run(&e.worker).await;
    assert_eq!(row(p, &missed).await.map(|r| r.0), Some("active".to_string()));
    // A service mid-replay at the stop: its subject is left to its tip.
    let replaying = format!("at://{DAVE}/{POST}/3kreplay2222");
    label_from(p, SERVICE_2, &replaying, "!takedown").await;
    sqlx::query("INSERT INTO worker_state (key, value) VALUES ($1, $2)")
        .bind(crate::moderation::subscriber::state_key(SERVICE_2))
        .bind(json!({"cursor": 5, "generation": 1, "replaying": true, "replay_high_seq": 9}))
        .execute(p)
        .await
        .expect("state");
    let done = at_startup(&e.reconciler, &[SERVICE.to_string(), SERVICE_2.to_string()]).await.expect("start");
    assert_eq!(done.skipped.get(SERVICE_2), Some(&vec![replaying.clone()]));
    assert_eq!(row(p, &replaying).await, None);
    // A row left removing at a stop is worked at the next.
    sqlx::query("UPDATE takedowns SET state = 'removing'").execute(p).await.expect("removing");
    run(&e.worker).await;
    assert_eq!(row(p, &missed).await.map(|r| r.0), Some("active".to_string()));
    // `reload` keeps the guarded set; the mirror agrees.
    let before = e.scope.snapshot().await.takedowns;
    e.scope.reload(p, &KryphocronPrivateTier).await.expect("reload");
    assert_eq!(e.scope.snapshot().await.takedowns, before);
    assert_eq!(e.scope.takedowns(), before);
    assert!(before.refuses(&missed));
    e.db.drop_db().await;
}

/// What the PDS answers when a takedown ends, in `community`: a takedown
/// answer waits and is abandoned past its window; a plain not-found waits
/// its shorter window, a transient failure keeping it; an author's delete
/// finishes at once; a URI whose account is still taken down finishes with
/// no call.
#[tokio::test]
async fn t19_each_restore_answer() {
    let Some(e) = env("takedown_t19_answers").await else {
        return;
    };
    let p = e.pool();
    let uris: Vec<String> = (0..5).map(|i| format!("at://{DAVE}/{POST}/3kans{i}2222222")).collect();
    for (i, uri) in uris.iter().enumerate() {
        e.put(DAVE, POST, &format!("3kans{i}2222222"), &post("p")).await;
        label(p, uri, "!takedown").await;
    }
    e.settle().await;
    for uri in &uris {
        negate(p, uri).await;
    }
    // 0: the PDS still takes it down (by error name); 1: found at once;
    // 2: a plain not-found; 3: the author deleted it meanwhile; 4: a
    // transient failure.
    e.pds.get_fails(&uris[0], Some(xrpc(400, "RepoTakendown")));
    e.pds.remove(&uris[2]);
    e.pds.remove(&uris[3]);
    crate::test_support::posts::tombstone(p, &uris[3], "3kzzzzzzzzzz2").await;
    e.pds.get_fails(&uris[4], Some(xrpc(500, "InternalServerError")));
    e.settle().await;
    assert_eq!(row(p, &uris[0]).await, Some(("restoring".into(), Some("takedown".into()), true)));
    assert_eq!(row(p, &uris[1]).await, Some(("restored".into(), Some("found".into()), false)));
    assert_eq!(row(p, &uris[2]).await, Some(("restoring".into(), Some("not_found".into()), true)));
    assert_eq!(row(p, &uris[3]).await, Some(("restored".into(), Some("deleted".into()), false)));
    assert_eq!(row(p, &uris[4]).await, Some(("restoring".into(), Some("transient".into()), false)));
    // Waiting on the PDS is not overdue; a transient failure past an hour is.
    sqlx::query("UPDATE takedowns SET changed_at = now() - interval '2 hours'").execute(p).await.expect("age");
    assert_eq!(e.count(crate::moderation::takedowns::OVERDUE_SQL).await, 1);
    // A not-found, then a 500, then a not-found keeps the first wait.
    let first: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT waiting_since FROM takedowns WHERE subject = $1").bind(&uris[2]).fetch_one(p).await.expect("since");
    e.pds.get_fails(&uris[2], Some(xrpc(500, "InternalServerError")));
    sqlx::query("UPDATE takedowns SET not_before = now()").execute(p).await.expect("due");
    run(&e.worker).await;
    e.pds.get_fails(&uris[2], None);
    sqlx::query("UPDATE takedowns SET not_before = now()").execute(p).await.expect("due");
    run(&e.worker).await;
    let kept: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT waiting_since FROM takedowns WHERE subject = $1").bind(&uris[2]).fetch_one(p).await.expect("since");
    assert_eq!(kept, first);
    // Past the windows: the not-found is finished as deleted, the takedown
    // answer abandoned with its error kept; a found record comes back.
    sqlx::query("UPDATE takedowns SET waiting_since = now() - interval '25 hours' WHERE waiting_since IS NOT NULL").execute(p).await.expect("age");
    sqlx::query("UPDATE takedowns SET not_before = now()").execute(p).await.expect("due");
    e.pds.get_fails(&uris[4], None);
    run(&e.worker).await;
    assert_eq!(row(p, &uris[0]).await.map(|r| r.0), Some("abandoned".into()));
    let error: Option<String> = sqlx::query_scalar("SELECT last_error FROM takedowns WHERE subject = $1").bind(&uris[0]).fetch_one(p).await.expect("error");
    assert!(error.is_some_and(|e| e.contains("RepoTakendown")));
    assert_eq!(row(p, &uris[2]).await.map(|r| (r.0, r.1)), Some(("restored".into(), Some("not_found".into()))));
    assert_eq!(row(p, &uris[4]).await.map(|r| (r.0, r.1)), Some(("restored".into(), Some("found".into()))));
    let figures = crate::moderation::takedowns::figures(p).await.expect("figures");
    assert_eq!(figures.abandoned.len(), 1);
    // Finished rows are kept 7 days.
    assert_eq!(e.worker.sweep().await.expect("sweep"), 0);
    sqlx::query("UPDATE takedowns SET changed_at = now() - interval '8 days' WHERE subject = $1").bind(&uris[0]).execute(p).await.expect("age");
    assert_eq!(e.worker.sweep().await.expect("sweep"), 1);
    assert_eq!(row(p, &uris[0]).await, None);

    // An account taken down at the PDS waits, and comes back once active.
    label(p, BOB, "!takedown").await;
    e.settle().await;
    negate(p, BOB).await;
    e.pds.prepare_answers(BOB, Some(PrepareError::inactive("takendown")));
    e.settle().await;
    assert_eq!(row(p, BOB).await, Some(("restoring".into(), Some("takedown".into()), true)));
    e.pds.prepare_answers(BOB, None);
    sqlx::query("UPDATE takedowns SET not_before = now()").execute(p).await.expect("due");
    run(&e.worker).await;
    assert_eq!(row(p, BOB).await.map(|r| r.0), Some("restored".into()));
    // A deactivated account finishes at once.
    label(p, DAVE, "!takedown").await;
    e.settle().await;
    negate(p, DAVE).await;
    e.pds.prepare_answers(DAVE, Some(PrepareError::inactive("deactivated")));
    e.settle().await;
    assert_eq!(row(p, DAVE).await.map(|r| (r.0, r.1)), Some(("restored".into(), Some("gone".into()))));

    // A URI whose account is still taken down finishes with no call.
    let alice_post = e.put(ALICE, POST, "3kalice22222", &post("a")).await;
    label(p, ALICE, "!takedown").await;
    label(p, &alice_post, "!takedown").await;
    e.settle().await;
    negate(p, &alice_post).await;
    let calls = e.pds.calls();
    e.settle().await;
    assert_eq!(row(p, &alice_post).await.map(|r| (r.0, r.1)), Some(("restored".into(), Some("refused".into()))));
    assert_eq!(e.pds.calls(), calls, "no PDS call");
    e.db.drop_db().await;
}

/// Reconcile's edges: a takedown and its negation before a reconcile do
/// nothing; two services' takedown stands until both negate; a takedown
/// re-applied during its restore's backoff is removed at once with its
/// counters reset; a negation during a removal ends with the record back;
/// an `exp` sooner than the timer's sleep ends the takedown on time.
#[tokio::test]
async fn t19_reconcile_edges() {
    let Some(e) = env("takedown_t19_edges").await else {
        return;
    };
    let p = e.pool();
    let a = e.put(DAVE, POST, "3kedgea22222", &post("a")).await;
    label(p, &a, "!takedown").await;
    negate(p, &a).await;
    e.settle().await;
    assert_eq!(row(p, &a).await, None, "net nothing");

    label_from(p, SERVICE, &a, "!takedown").await;
    label_from(p, SERVICE_2, &a, "!takedown").await;
    e.settle().await;
    negate_from(p, SERVICE, &a, "!takedown").await;
    e.settle().await;
    assert_eq!(row(p, &a).await.map(|r| r.0), Some("active".into()), "the other service still wants it");
    negate_from(p, SERVICE_2, &a, "!takedown").await;
    e.pds.get_fails(&a, Some(xrpc(500, "InternalServerError")));
    e.settle().await;
    assert_eq!(row(p, &a).await.map(|r| r.0), Some("restoring".into()));
    // Re-applied while backing off: removing now, its counters reset.
    sqlx::query("UPDATE takedowns SET waiting_since = now(), last_error = 'x', attempts = 3").execute(p).await.expect("backoff");
    label(p, &a, "!takedown").await;
    e.reconciler.reconcile(std::slice::from_ref(&a)).await.expect("reconcile");
    let reset: (String, i32, Option<String>, bool, bool) =
        sqlx::query_as("SELECT state, attempts, last_error, waiting_since IS NULL, not_before <= now() FROM takedowns WHERE subject = $1").bind(&a).fetch_one(p).await.expect("row");
    assert_eq!(reset, ("removing".into(), 0, None, true, true));
    // A negation while the removal is under way: the removal's finish
    // matches nothing, and the row is restored.
    let removing = sqlx::query_as::<_, crate::moderation::takedown_worker::Row>("SELECT subject, state, turn, attempts, waiting_since FROM takedowns WHERE subject = $1")
        .bind(&a)
        .fetch_one(p)
        .await
        .expect("row");
    negate(p, &a).await;
    e.reconciler.reconcile(std::slice::from_ref(&a)).await.expect("reconcile");
    e.worker.work(&removing).await.expect("removal");
    assert_eq!(row(p, &a).await.map(|r| r.0), Some("restoring".into()));
    e.pds.get_fails(&a, None);
    sqlx::query("UPDATE takedowns SET not_before = now()").execute(p).await.expect("due");
    run(&e.worker).await;
    assert_eq!(row(p, &a).await.map(|r| r.0), Some("restored".into()));
    assert!(crate::test_support::posts::stored(p, &a).await);

    // An `exp`: the timer sleeps until it, then ends the takedown.
    let b = e.put(DAVE, POST, "3kedgeb22222", &post("b")).await;
    label(p, &b, "!takedown").await;
    sqlx::query("UPDATE external_labels SET exp = now() + interval '1 second' WHERE uri = $1").bind(&b).execute(p).await.expect("exp");
    e.settle().await;
    assert_eq!(row(p, &b).await.map(|r| r.0), Some("active".into()));
    let sleep = e.reconciler.timer_pass().await.expect("timer");
    assert!(sleep < std::time::Duration::from_secs(2), "{sleep:?}");
    tokio::time::sleep(sleep).await;
    e.reconciler.timer_pass().await.expect("timer");
    assert_eq!(row(p, &b).await.map(|r| r.0), Some("restoring".into()));
    e.db.drop_db().await;
}

/// `!suspend`, `!hide`, the operator's own `!takedown` and an unverified
/// `!takedown` remove nothing.
#[tokio::test]
async fn t20_what_does_not_remove() {
    let Some(e) = env("takedown_t20_none").await else {
        return;
    };
    let p = e.pool();
    let a = e.put(DAVE, POST, "3knone222222", &post("a")).await;
    label(p, BOB, "!suspend").await;
    label(p, &a, "!hide").await;
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, '!takedown')").bind(ALICE).execute(p).await.expect("operator");
    label(p, DAVE, "!takedown").await;
    sqlx::query("UPDATE external_labels SET verified = false WHERE uri = $1").bind(DAVE).execute(p).await.expect("unverified");
    e.settle().await;
    assert_eq!(e.count("SELECT count(*) FROM takedowns").await, 0);
    assert!(crate::test_support::posts::stored(p, &a).await);
    assert!(e.scope.takedowns().is_empty());
    e.db.drop_db().await;
}
