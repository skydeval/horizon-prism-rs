//! The admin executor (design-v2 §3.3): `LISTEN admin_commands`, plus a 5 s
//! poll so no notification can be missed. Queued commands run one at a time
//! in `created_at` order.
//!
//! - At startup, rows left `running` by a crash become `failed` with
//!   `{"error":"interrupted"}`.
//! - A command whose DID is being purged is deferred (§6.11.7): it stays
//!   `queued`, as does every later command naming the same DID; other DIDs'
//!   commands proceed, so per-DID order is preserved and one purge never
//!   blocks the queue.

use std::collections::HashSet;
use std::time::Duration;

use serde_json::{Value, json};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::task::JoinHandle;

use super::commands::{Actor, AdminCommand, Handlers, Outcome};

/// The NOTIFY channel the CLI signals on.
pub const CHANNEL: &str = "admin_commands";
/// Safety-net poll interval.
pub const POLL: Duration = Duration::from_secs(5);

/// One queued row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Queued {
    id: i64,
    command: String,
    args: Value,
    /// The operator DID behind a command made in the admin UI; `None` for
    /// the CLI (admin-ui design §5.8).
    requested_by: Option<String>,
}

/// The executor.
pub struct AdminExecutor {
    pool: PgPool,
    handlers: Handlers,
}

impl AdminExecutor {
    #[must_use]
    pub fn new(handlers: Handlers) -> Self {
        Self {
            pool: handlers.pool.clone(),
            handlers,
        }
    }

    /// Mark rows left `running` by a crash as failed.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn recover(&self) -> Result<u64, sqlx::Error> {
        let n = sqlx::query(
            "UPDATE admin_commands SET state = 'failed', result = '{\"error\":\"interrupted\"}'::jsonb, \
             finished_at = now() WHERE state = 'running'",
        )
        .execute(&self.pool)
        .await?
        .rows_affected();
        if n > 0 {
            tracing::warn!(event = "admin_commands_interrupted", commands = n, "commands left running were marked failed");
        }
        Ok(n)
    }

    /// Run every runnable queued command once, in order. Returns the number
    /// executed (deferred commands are not counted).
    ///
    /// # Errors
    ///
    /// Database errors reading or settling the queue.
    pub async fn drain(&self) -> Result<usize, sqlx::Error> {
        let queued: Vec<Queued> = sqlx::query_as(
            "SELECT id, command, args, requested_by FROM admin_commands WHERE state = 'queued' ORDER BY created_at, id",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut blocked: HashSet<String> = HashSet::new();
        let mut executed = 0;
        for row in queued {
            let cmd = match AdminCommand::parse(&row.command, &row.args) {
                Ok(c) => c,
                Err(e) => {
                    self.settle(row.id, "failed", &json!({ "error": e.to_string() })).await?;
                    continue;
                }
            };
            if let Some(did) = cmd.did()
                && blocked.contains(did)
            {
                continue;
            }
            // Claim it; a concurrent executor (there is one per serve) would
            // lose here.
            let claimed = sqlx::query("UPDATE admin_commands SET state = 'running' WHERE id = $1 AND state = 'queued'")
                .bind(row.id)
                .execute(&self.pool)
                .await?
                .rows_affected();
            if claimed == 0 {
                continue;
            }
            tracing::info!(event = "admin_command_started", id = row.id, command = %row.command, "admin command started");
            let actor = Actor::from_requested_by(row.requested_by.clone());
            match self.handlers.execute_row(Some(row.id), &cmd, &actor).await {
                Outcome::Done(result) => {
                    self.settle(row.id, "done", &result).await?;
                    executed += 1;
                    // A restart is triggered only once its row says done
                    // (admin-ui design §8.5); nothing else runs after it.
                    if cmd == AdminCommand::Restart {
                        self.handlers.settings.restart.trigger();
                        return Ok(executed);
                    }
                }
                Outcome::Failed(error) => {
                    self.settle(row.id, "failed", &json!({ "error": error })).await?;
                    executed += 1;
                }
                Outcome::FailedWith(result) => {
                    self.settle(row.id, "failed", &result).await?;
                    executed += 1;
                }
                Outcome::Defer => {
                    sqlx::query("UPDATE admin_commands SET state = 'queued' WHERE id = $1")
                        .bind(row.id)
                        .execute(&self.pool)
                        .await?;
                    if let Some(did) = cmd.did() {
                        blocked.insert(did.to_string());
                    }
                    tracing::info!(event = "admin_command_deferred", id = row.id, command = %row.command, "DID is being purged; command deferred");
                }
            }
        }
        Ok(executed)
    }

    async fn settle(&self, id: i64, state: &str, result: &Value) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE admin_commands SET state = $2, result = $3, finished_at = now() WHERE id = $1")
            .bind(id)
            .bind(state)
            .bind(result)
            .execute(&self.pool)
            .await?;
        tracing::info!(event = "admin_command_finished", id, state, "admin command finished");
        Ok(())
    }

    /// Recover, then listen and poll forever.
    #[must_use]
    pub fn spawn(self) -> JoinHandle<()> {
        tokio::spawn(async move {
            if let Err(error) = self.recover().await {
                tracing::error!(event = "admin_recover_failed", %error, "marking interrupted commands failed");
            }
            let mut listener = match PgListener::connect_with(&self.pool).await {
                Ok(mut l) => match l.listen(CHANNEL).await {
                    Ok(()) => Some(l),
                    Err(error) => {
                        tracing::warn!(event = "admin_listen_failed", %error, "LISTEN failed; polling only");
                        None
                    }
                },
                Err(error) => {
                    tracing::warn!(event = "admin_listen_failed", %error, "LISTEN connection failed; polling only");
                    None
                }
            };
            loop {
                if let Err(error) = self.drain().await {
                    tracing::warn!(event = "admin_drain_failed", %error, "admin command queue pass failed");
                }
                match listener.as_mut() {
                    Some(l) => {
                        tokio::select! {
                            n = l.recv() => {
                                if let Err(error) = n {
                                    tracing::debug!(event = "admin_listen_error", %error, "listener error; it reconnects");
                                }
                            }
                            () = tokio::time::sleep(POLL) => {}
                        }
                    }
                    None => tokio::time::sleep(POLL).await,
                }
            }
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use redis::aio::ConnectionManager;

    use super::*;
    use crate::aggregations::{PurgeKind, Purger, Rebuild, ScopeSets, ScopeState};
    use crate::cli::dispatch::{Finished, submit, wait};
    use crate::config::ScopePolicy;
    use crate::firehose::backfill::{BackfillSource, ListPage, ListedRecord};
    use crate::firehose::jobs::Depth;
    use crate::firehose::writer::Writer;
    use crate::microcosm::LinksPage;
    use crate::private_tier::{DisabledPrivateTier, PrivateTier};
    use crate::test_support::{TestDb, fresh_db};

    const PURGING: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const OTHER: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

    struct NoNetwork;

    #[async_trait]
    impl BackfillSource for NoNetwork {
        async fn prepare(&self, _: &str) -> Result<String, crate::firehose::backfill::PrepareError> {
            Err(crate::firehose::backfill::PrepareError::Failed("no network in tests".into()))
        }
        async fn latest_rev(&self, _: &str, _: &str) -> Result<String, String> {
            Err("no network in tests".into())
        }
        async fn list_records(&self, _: &str, _: &str, _: &str, _: Option<&str>) -> Result<ListPage, String> {
            Err("no network in tests".into())
        }
        async fn get_record(&self, _: &str, _: &str, _: &str, _: &str) -> Result<Option<ListedRecord>, String> {
            Err("no network in tests".into())
        }
        async fn inbound_blocks(&self, _: &str, _: Option<&str>) -> Result<LinksPage, String> {
            Err("no network in tests".into())
        }
    }

    pub(crate) async fn setup(name: &str, sets: ScopeSets) -> Option<(TestDb, AdminExecutor, ScopeState)> {
        setup_with(name, sets, Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &test_stream()).await
    }

    fn test_stream() -> String {
        format!("test:dl:{}", rand::random::<u32>())
    }

    async fn setup_with(
        name: &str,
        sets: ScopeSets,
        private: Arc<dyn PrivateTier>,
        source: Arc<dyn BackfillSource>,
        dead_letter_stream: &str,
    ) -> Option<(TestDb, AdminExecutor, ScopeState)> {
        setup_full(name, sets, private, source, dead_letter_stream, crate::admin_executor::OperatorDeps::default(), crate::admin_executor::SettingsDeps::default()).await
    }

    async fn setup_full(
        name: &str,
        sets: ScopeSets,
        private: Arc<dyn PrivateTier>,
        source: Arc<dyn BackfillSource>,
        dead_letter_stream: &str,
        operators: crate::admin_executor::OperatorDeps,
        settings: crate::admin_executor::SettingsDeps,
    ) -> Option<(TestDb, AdminExecutor, ScopeState)> {
        let Ok(redis_url) = std::env::var("HPRS_TEST_REDIS_URL") else {
            eprintln!("HPRS_TEST_REDIS_URL unset; skipping executor test");
            return None;
        };
        let db = fresh_db(name).await?;
        let redis = ConnectionManager::new(redis::Client::open(redis_url).expect("url"))
            .await
            .expect("redis");
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
        let handlers = Handlers {
            pool: db.pool.clone(),
            scope: scope.clone(),
            private: Arc::clone(&private),
            writer: Writer::new(db.pool.clone(), scope.clone(), Arc::clone(&private)),
            purger: Purger::new(db.pool.clone(), scope.clone(), Arc::clone(&private)),
            rebuild: Rebuild::new(db.pool.clone(), scope.clone(), Arc::clone(&private), 7),
            redis,
            source,
            dead_letter_stream: dead_letter_stream.to_string(),
            deterministic_attempts: 5,
            farsight: None,
            sync_min_interval_secs: 600,
            list_budget: crate::subscriptions::references::Budget { max_references: 25, max_owners: 10 },
            public: crate::indexing::PublicIndexing::new(
                db.pool.clone(),
                scope.clone(),
                crate::indexing::PublicModeSettings::from_config(&crate::config::IndexingConfig::default()),
            ),
            operators,
            settings,
            refract: None,
            labels: crate::admin_executor::LabelDeps::default(),
            host_bans: crate::host_bans::HostBanDeps::default(),
        };
        Some((db, AdminExecutor::new(handlers), scope))
    }

    impl AdminExecutor {
        /// Its handlers, to change for a test.
        pub(crate) fn handlers_mut(&mut self) -> &mut Handlers {
            &mut self.handlers
        }

        pub(crate) fn handlers(&self) -> &Handlers {
            &self.handlers
        }
    }

    /// Wait until no purge of the DID is left, as the background end
    /// leaves it.
    async fn until_purged(pool: &PgPool, did: &str) {
        for _ in 0..200 {
            let left: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM purging_dids WHERE did = $1)")
                .bind(did)
                .fetch_one(pool)
                .await
                .expect("purging");
            if !left {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the purge of {did} did not end");
    }

    /// T-M1, T-M2 through the queue (membership design §5): `member deny`
    /// of a member owner removes it (the purge ends in the background, and
    /// it is no owner after); `member add` then fails until `member allow`;
    /// a second deny is `already_denied` and removes nothing; `allow` twice
    /// is `allowed` then `not_denied`; `add` then adds. `member remove`
    /// reports no eligibility any more. A deny of a non-member writes the
    /// denial alone; `deny` and `allow` wait on a running purge of the DID.
    #[tokio::test]
    async fn member_deny_and_allow_through_the_queue() {
        let (member, other) = (PURGING, OTHER);
        let mut sets = ScopeSets::default();
        sets.members.insert(member.into());
        sets.scope.insert(member.into());
        sets.private_owners.insert(member.into());
        let private: Arc<dyn PrivateTier> = Arc::new(crate::private_tier::KryphocronPrivateTier);
        let Some((db, exec, scope)) = setup_with("admin_deny", sets, Arc::clone(&private), Arc::new(NoNetwork), &test_stream()).await else {
            return;
        };
        let p = &db.pool;
        sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())").bind(member).execute(p).await.expect("member");
        sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)").bind(member).execute(p).await.expect("scope");
        {
            let mut conn = p.acquire().await.expect("conn");
            let nsid = crate::firehose::classifier::NSID_POST_PRIVATE;
            let uri = format!("at://{member}/{nsid}/3kpost222222");
            let none = crate::moderation::takedowns::Takedowns::default();
            private
                .apply(
                    &mut conn,
                    &crate::private_tier::PrivateOp {
                        uri: uri.clone(),
                        author_did: member.into(),
                        nsid: nsid.into(),
                        rkey: "3kpost222222".into(),
                        cid: "bafy".into(),
                        rev: "3kaaaaaaaaaa2".into(),
                        record: json!({"text": "t"}),
                        source: crate::firehose::writer::WriteSource::Firehose,
                        created: true,
                        created_at: chrono::Utc::now(),
                        notify_max_age: chrono::Duration::hours(48),
                        subscribed_max_age: chrono::Duration::hours(24),
                    },
                    none.clear(&uri).expect("cleared"),
                )
                .await
                .expect("private row");
        }

        let r = done(run(&exec, p, AdminCommand::MemberDeny { did: member.into(), reason: Some("spam".into()) }).await);
        assert_eq!(r, json!({ "did": member, "status": "denied", "removed": true }));
        assert_eq!(count(p, "SELECT count(*) FROM members").await, 0);
        until_purged(p, member).await;
        assert!(!scope.read_guard().await.is_owner(member), "no owner without membership");
        let failed = run(&exec, p, AdminCommand::MemberAdd { did: member.into() }).await;
        assert_eq!(failed, Finished::Failed(json!({ "error": "denied; `admin member allow` first" })));
        let r = done(run(&exec, p, AdminCommand::MemberDeny { did: member.into(), reason: None }).await);
        assert_eq!(r, json!({ "did": member, "status": "already_denied", "removed": false }));
        let reason: Option<String> = sqlx::query_scalar("SELECT reason FROM member_denials WHERE did = $1").bind(member).fetch_one(p).await.expect("reason");
        assert_eq!(reason.as_deref(), Some("spam"));
        let r = done(run(&exec, p, AdminCommand::MemberAllow { did: member.into() }).await);
        assert_eq!(r, json!({ "did": member, "status": "allowed" }));
        let r = done(run(&exec, p, AdminCommand::MemberAllow { did: member.into() }).await);
        assert_eq!(r, json!({ "did": member, "status": "not_denied" }));
        let r = done(run(&exec, p, AdminCommand::MemberAdd { did: member.into() }).await);
        assert_eq!((&r["status"], &r["jobs"][1]["depth"]), (&json!("added"), &json!("private")), "an owner again: {r}");
        let r = done(run(&exec, p, AdminCommand::MemberRemove { did: member.into(), not_sanction: false }).await);
        assert_eq!(r, json!({ "did": member, "status": "removed", "purge": "member_removed" }));
        until_purged(p, member).await;

        // A non-member: the denial alone.
        let r = done(run(&exec, p, AdminCommand::MemberDeny { did: other.into(), reason: None }).await);
        assert_eq!(r, json!({ "did": other, "status": "denied", "removed": false }));
        assert_eq!(count(p, "SELECT count(*) FROM purging_dids").await, 0);

        // A running purge: both wait, in order, then run.
        sqlx::query("INSERT INTO purging_dids (did, kind) VALUES ($1, 'out_of_scope')").bind(member).execute(p).await.expect("purging");
        scope.write_guard().await.purging.insert(member.into(), PurgeKind::OutOfScope);
        let deny = submit(p, &AdminCommand::MemberDeny { did: member.into(), reason: None }).await.expect("submit");
        let allow = submit(p, &AdminCommand::MemberAllow { did: member.into() }).await.expect("submit");
        exec.drain().await.expect("drain");
        assert_eq!((state(p, deny).await, state(p, allow).await), ("queued".to_string(), "queued".to_string()));
        assert_eq!(count(p, "SELECT count(*) FROM member_denials WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'").await, 0);
        sqlx::query("DELETE FROM purging_dids").execute(p).await.expect("end");
        scope.write_guard().await.purging.clear();
        assert_eq!(exec.drain().await.expect("drain"), 2);
        assert_eq!((state(p, deny).await, state(p, allow).await), ("done".to_string(), "done".to_string()));
        assert_eq!(count(p, "SELECT count(*) FROM member_denials WHERE did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'").await, 0, "deny, then allow");
        db.drop_db().await;
    }

    /// A PDS serving one post (`…/keep`) and nothing else, at a rev newer
    /// than any test row.
    struct ReplayPds;

    #[async_trait]
    impl BackfillSource for ReplayPds {
        async fn prepare(&self, _: &str) -> Result<String, crate::firehose::backfill::PrepareError> {
            Ok("https://pds.example.com".into())
        }
        async fn latest_rev(&self, _: &str, _: &str) -> Result<String, String> {
            Ok("3kzzzzzzzzzz2".into())
        }
        async fn list_records(&self, _: &str, _: &str, _: &str, _: Option<&str>) -> Result<ListPage, String> {
            Err("unused".into())
        }
        async fn get_record(&self, _: &str, did: &str, collection: &str, rkey: &str) -> Result<Option<ListedRecord>, String> {
            Ok((rkey == "keep").then(|| ListedRecord {
                uri: format!("at://{did}/{collection}/{rkey}"),
                cid: "bafykeep".into(),
                value: json!({"$type": "app.bsky.feed.post", "text": "replayed", "createdAt": "2026-09-26T00:00:00Z"}),
            }))
        }
        async fn inbound_blocks(&self, _: &str, _: Option<&str>) -> Result<LinksPage, String> {
            Err("unused".into())
        }
    }

    async fn run(exec: &AdminExecutor, pool: &PgPool, cmd: AdminCommand) -> Finished {
        let id = submit(pool, &cmd).await.expect("submit");
        exec.drain().await.expect("drain");
        wait(pool, id, Duration::from_secs(10), Duration::from_millis(10)).await.expect("wait")
    }

    fn done(f: Finished) -> Value {
        match f {
            Finished::Done(v) => v,
            other => panic!("expected done, got {other:?}"),
        }
    }

    async fn count(pool: &PgPool, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
    }

    #[tokio::test]
    async fn mutating_commands_through_the_queue() {
        const MEMBER: &str = PURGING;
        const SCOPED: &str = OTHER;
        let mut sets = ScopeSets::default();
        sets.members.insert(MEMBER.into());
        for d in [MEMBER, SCOPED] {
            sets.scope.insert(d.into());
        }
        let stream = test_stream();
        let Some((db, exec, _scope)) =
            setup_with("admin_mutating", sets, Arc::new(DisabledPrivateTier), Arc::new(ReplayPds), &stream).await
        else {
            return;
        };
        let p = &db.pool;
        sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
            .bind(MEMBER)
            .execute(p)
            .await
            .expect("member");
        for d in [MEMBER, SCOPED] {
            sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 1)").bind(d).execute(p).await.expect("scope");
        }

        // backfill: default depth member for a member, scope otherwise;
        // an explicit depth wins.
        for (did, depth, expected) in [(MEMBER, None, "member"), (SCOPED, None, "scope"), (SCOPED, Some(Depth::Authz), "authz")] {
            let r = done(run(&exec, p, AdminCommand::Backfill { did: did.into(), depth }).await);
            assert_eq!(r["jobs"][0]["depth"], expected, "{did}");
            let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM backfill_jobs WHERE did = $1 AND depth = $2 AND state = 'queued'")
                .bind(did)
                .bind(expected)
                .fetch_one(p)
                .await
                .expect("job");
            assert_eq!(queued, 1);
        }

        // scope rebuild --dry-run: counts, and nothing changes.
        let snapshot = "SELECT (SELECT count(*) FROM scope_dids) * 1000000 + (SELECT count(*) FROM purging_dids) * 1000                         + (SELECT count(*) FROM backfill_jobs)";
        let before = count(p, snapshot).await;
        let r = done(run(&exec, p, AdminCommand::ScopeRebuild { dry_run: true }).await);
        assert_eq!(r["dry_run"], true);
        for k in ["justified", "would_add", "would_purge"] {
            assert!(r[k].is_number(), "{k} in {r}");
        }
        assert_eq!(count(p, snapshot).await, before, "a dry run has no side effects");

        // resync: a gap is recorded, member readiness cleared, authz for
        // tracked DIDs and resync for members enqueued.
        let epoch_before = {
            let mut conn = p.acquire().await.expect("conn");
            crate::firehose::gap::current_epoch(&mut conn).await.expect("epoch")
        };
        let r = done(run(&exec, p, AdminCommand::Resync).await);
        assert_eq!(r["gap_epoch"], epoch_before + 1);
        assert_eq!(count(p, "SELECT count(*) FROM members WHERE ready_at IS NOT NULL").await, 0);
        let jobs: Vec<String> = sqlx::query_scalar("SELECT depth FROM backfill_jobs WHERE did = $1 AND state = 'queued' ORDER BY depth")
            .bind(MEMBER)
            .fetch_all(p)
            .await
            .expect("jobs");
        assert!(jobs.contains(&"authz".to_string()) && jobs.contains(&"resync".to_string()), "{jobs:?}");

        // deadletter replay: the record is re-fetched and admitted; an
        // absent record goes through the delete path.
        let gone = crate::hydration::testing::post(p, MEMBER, "gone", "old", None, None).await;
        let mut redis = ConnectionManager::new(redis::Client::open(std::env::var("HPRS_TEST_REDIS_URL").expect("url")).expect("client"))
            .await
            .expect("redis");
        let add = |path: &str| redis::cmd("XADD").arg(&stream).arg("*").arg("repo").arg(MEMBER).arg("path").arg(path).clone();
        let keep_id: String = add("app.bsky.feed.post/keep").query_async(&mut redis).await.expect("xadd");
        let gone_id: String = add("app.bsky.feed.post/gone").query_async(&mut redis).await.expect("xadd");
        let r = done(run(&exec, p, AdminCommand::DeadletterReplay { id: keep_id.clone() }).await);
        assert_eq!(r["status"], "indexed", "{r}");
        let text = crate::test_support::posts::text(p, &format!("at://{MEMBER}/app.bsky.feed.post/keep")).await;
        assert_eq!(text.as_deref(), Some("replayed"));
        let r = done(run(&exec, p, AdminCommand::DeadletterReplay { id: gone_id.clone() }).await);
        assert_eq!(r["status"], "deleted", "{r}");
        assert!(!crate::test_support::posts::stored(p, &gone).await);
        // Replay leaves the entry listed (§5.9); drop removes it.
        let len: i64 = redis::cmd("XLEN").arg(&stream).query_async(&mut redis).await.expect("xlen");
        assert_eq!(len, 2);
        let r = done(run(&exec, p, AdminCommand::DeadletterDrop { id: keep_id.clone() }).await);
        assert_eq!(r["dropped"], true);
        let remaining: Vec<(String, Vec<(String, String)>)> =
            redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut redis).await.expect("xrange");
        assert_eq!(remaining.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(), [gone_id]);
        assert!(matches!(run(&exec, p, AdminCommand::DeadletterDrop { id: keep_id }).await, Finished::Failed(_)));
        let _: i64 = redis::cmd("DEL").arg(&stream).query_async(&mut redis).await.expect("del");
        db.drop_db().await;
    }

    /// T-AW12 (actionable-warnings design §6.6): `deadletter sweep` removes
    /// the whole-entry letters the firehose would now drop, and keeps a
    /// member's, a truncated one, an op letter and an unreadable one; a dry
    /// run removes nothing and counts the same.
    #[tokio::test]
    async fn deadletter_sweep_through_the_queue() {
        use crate::firehose::deadletter::{self, DeadLetter};
        const MEMBER: &str = PURGING;
        const STRANGER: &str = "did:plc:sweepstrangeraaaaaaaaaaa";
        let mut sets = ScopeSets::default();
        sets.members.insert(MEMBER.into());
        sets.scope.insert(MEMBER.into());
        let stream = test_stream();
        let Some((db, exec, _scope)) = setup_with("admin_sweep", sets, Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &stream).await else {
            return;
        };
        let p = &db.pool;
        let commit = |repo: &str, text: &str| {
            json!({"repo": repo, "rev": "3lxcday8ef4p4", "ops": [{"action": "create", "path": "app.bsky.feed.post/3kaaaaaaaaaaa", "cid": "bafy",
                "record": {"text": text, "createdAt": "2026-10-20T00:00:00Z"}}]})
            .to_string()
            .into_bytes()
        };
        let letter = |entry_type: &str, repo: &str, path: &str, data: Vec<u8>| DeadLetter {
            orig_id: "1-0".into(),
            entry_type: entry_type.into(),
            repo: repo.into(),
            path: path.into(),
            error: "invalid rev".into(),
            data,
            ..DeadLetter::default()
        };
        let letters = [
            letter("commit", STRANGER, "", commit(STRANGER, "spam")),
            letter("commit", MEMBER, "", commit(MEMBER, "mine")),
            letter("commit", STRANGER, "", commit(STRANGER, &"x".repeat(5000))),
            letter("commit", STRANGER, "app.bsky.feed.post/3kaaaaaaaaaaa", commit(STRANGER, "op")),
            letter("commit", "", "", b"{".to_vec()),
            letter("account", "", "", json!({"did": "bob"}).to_string().into_bytes()),
        ];
        let mut redis = ConnectionManager::new(redis::Client::open(std::env::var("HPRS_TEST_REDIS_URL").expect("url")).expect("client"))
            .await
            .expect("redis");
        deadletter::write(&mut redis, &stream, 10_000, &letters).await.expect("write");
        type Range = Vec<(String, Vec<(String, Vec<u8>)>)>;
        let ids: Range = redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut redis).await.expect("xrange");
        let ids: Vec<String> = ids.into_iter().map(|(id, _)| id).collect();
        let r = done(run(&exec, p, AdminCommand::DeadletterSweep { dry_run: true }).await);
        assert_eq!((r["examined"].as_u64(), r["removed"].as_u64(), r["kept"].as_u64(), r["dry_run"].as_bool()), (Some(6), Some(2), Some(4), Some(true)), "{r}");
        let len: i64 = redis::cmd("XLEN").arg(&stream).query_async(&mut redis).await.expect("xlen");
        assert_eq!(len, 6, "a dry run removes nothing");
        let r = done(run(&exec, p, AdminCommand::DeadletterSweep { dry_run: false }).await);
        assert_eq!((r["removed"].as_u64(), r["kept"].as_u64()), (Some(2), Some(4)), "{r}");
        let left: Range = redis::cmd("XRANGE").arg(&stream).arg("-").arg("+").query_async(&mut redis).await.expect("xrange");
        let left: Vec<String> = left.into_iter().map(|(id, _)| id).collect();
        assert_eq!(left, [ids[1].clone(), ids[2].clone(), ids[3].clone(), ids[4].clone()]);
        let _: i64 = redis::cmd("DEL").arg(&stream).query_async(&mut redis).await.expect("del");
        db.drop_db().await;
    }

    /// `indexing public-scope` and `indexing status` go through the queue:
    /// the command changes the phase and spawns the sweep, which ends Off.
    #[tokio::test]
    async fn indexing_commands_through_the_queue() {
        use crate::indexing::ScopeValue;

        let Some((db, exec, scope)) = setup("admin_indexing", ScopeSets::default()).await else {
            return;
        };
        let p = &db.pool;
        let r = done(run(&exec, p, AdminCommand::IndexingPublicScope { value: ScopeValue::KryphocronOnly }).await);
        assert_eq!((&r["action"], &r["mode"], &r["generation"], &r["task"]), (&json!("draining"), &json!("draining"), &json!(1), &json!("sweep")));
        let r = done(run(&exec, p, AdminCommand::IndexingStatus).await);
        assert_eq!(r["value"], "kryphocron_only");
        assert_eq!(r["updated_by"], "cli");
        // The empty database's sweep ends by itself.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while scope.public_mode() != crate::indexing::PublicMode::Off {
            assert!(std::time::Instant::now() < deadline, "the sweep did not end");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let r = done(run(&exec, p, AdminCommand::IndexingStatus).await);
        assert_eq!((&r["mode"], &r["phase"], &r["generation"], &r["error"]), (&json!("off"), &json!("off"), &json!(2), &Value::Null));
        let r = done(run(&exec, p, AdminCommand::IndexingPublicScope { value: ScopeValue::KryphocronOnly }).await);
        assert_eq!((&r["action"], &r["task"]), (&json!("no_op"), &Value::Null));
        db.drop_db().await;
    }

    /// DID documents for the operator commands, with a count of fresh
    /// resolutions.
    #[derive(Default)]
    struct Ids {
        endpoints: std::sync::Mutex<std::collections::HashMap<String, String>>,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl crate::admin::operators::OperatorIdentity for Ids {
        async fn resolve_handle(&self, handle: &str) -> Option<String> {
            (handle == "alice.example.com").then(|| PURGING.to_string())
        }
        async fn resolve_fresh(&self, did: &str) -> Result<crate::identity::DidDocInfo, String> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let endpoint = self.endpoints.lock().expect("lock").get(did).cloned().ok_or("not found")?;
            Ok(crate::identity::DidDocInfo { pds_endpoint: Some(endpoint), claimed_handle: None })
        }
    }

    /// T-A6, T-A10b: the operator commands and who they record. `operator
    /// add` with no operators closes setup in its transaction (and deletes
    /// the code's file); the CLI allows the exact host, the UI refuses a
    /// host not allowed; the last operator is never removed; `host remove`
    /// refuses to leave nobody able to sign in, with no network call; and
    /// every change records `cli` or the operator's DID.
    #[tokio::test]
    async fn operator_commands_and_their_actor() {
        const ALICE: &str = PURGING;
        const BOB: &str = OTHER;
        const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
        let ids = Arc::new(Ids::default());
        for (did, endpoint) in [(ALICE, "https://PDS.example.com/"), (BOB, "https://other.example.net"), (CAROL, "https://pds.example.com")] {
            ids.endpoints.lock().expect("lock").insert(did.to_string(), endpoint.to_string());
        }
        let dir = std::env::temp_dir().join(format!("hprs-ops-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&dir).expect("dir");
        let code_file = crate::admin::setup_code::file_path(&dir);
        let operators = crate::admin_executor::OperatorDeps {
            identity: Some(Arc::clone(&ids) as Arc<dyn crate::admin::operators::OperatorIdentity>),
            setup_code_file: Some(code_file.clone()),
        };
        let Some((db, exec, _)) =
            setup_full("admin_operators", ScopeSets::default(), Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &test_stream(), operators, crate::admin_executor::SettingsDeps::default()).await
        else {
            return;
        };
        let p = &db.pool;
        crate::admin::setup_code::at_startup(p, &code_file).await.expect("code").expect("open");
        // From the CLI, by handle: the first operator closes setup.
        let r = done(run(&exec, p, AdminCommand::OperatorAdd { input: "alice.example.com".into(), note: Some("me".into()), add_host: true }).await);
        assert_eq!(r, json!({ "did": ALICE, "status": "added", "host": "pds.example.com", "host_added": true, "setup_closed": true }));
        assert_eq!(count(p, "SELECT count(*) FROM admin_setup_code").await, 0);
        assert!(!code_file.exists());
        let (by, endpoint): (String, String) = sqlx::query_as("SELECT added_by, pds_endpoint FROM admin_operators WHERE did = $1")
            .bind(ALICE)
            .fetch_one(p)
            .await
            .expect("alice");
        assert_eq!((by.as_str(), endpoint.as_str()), ("cli", "https://pds.example.com"));
        // From the UI: a host not allowed fails, an allowed one records the operator.
        let executor = &exec;
        let ui = |cmd: AdminCommand| async move {
            let id = crate::cli::dispatch::submit_as(p, &cmd, Some(ALICE)).await.expect("submit");
            executor.drain().await.expect("drain");
            wait(p, id, Duration::from_secs(10), Duration::from_millis(10)).await.expect("wait")
        };
        let refused = ui(AdminCommand::OperatorAdd { input: BOB.into(), note: None, add_host: false }).await;
        assert!(matches!(&refused, Finished::Failed(v) if v["error"].as_str().is_some_and(|e| e.contains("not on the allowed list"))), "{refused:?}");
        let r = done(ui(AdminCommand::OperatorAdd { input: CAROL.into(), note: None, add_host: false }).await);
        assert_eq!((&r["status"], &r["host_added"], &r["setup_closed"]), (&json!("added"), &json!(false), &json!(false)));
        let by: String = sqlx::query_scalar("SELECT added_by FROM admin_operators WHERE did = $1").bind(CAROL).fetch_one(p).await.expect("carol");
        assert_eq!(by, ALICE);
        let r = done(ui(AdminCommand::OperatorHostAdd { pattern: "*.example.net".into() }).await);
        assert_eq!(r["added"], true);
        let by: String = sqlx::query_scalar("SELECT added_by FROM admin_operator_hosts WHERE pattern = '*.example.net'").fetch_one(p).await.expect("host");
        assert_eq!(by, ALICE);
        // Removing pds.example.com would leave Alice and Carol unable to
        // sign in: refused, from stored endpoints only.
        let calls = ids.calls.load(std::sync::atomic::Ordering::SeqCst);
        let refused = ui(AdminCommand::OperatorHostRemove { pattern: "pds.example.com".into() }).await;
        assert!(matches!(&refused, Finished::Failed(v) if v["error"].as_str().is_some_and(|e| e.contains("no operator able to sign in"))), "{refused:?}");
        assert_eq!(ids.calls.load(std::sync::atomic::Ordering::SeqCst), calls, "no network call");
        // The last operator stays.
        assert!(matches!(run(&exec, p, AdminCommand::OperatorRemove { did: ALICE.into() }).await, Finished::Done(_)));
        let last = run(&exec, p, AdminCommand::OperatorRemove { did: CAROL.into() }).await;
        assert!(matches!(&last, Finished::Failed(v) if v["error"].as_str().is_some_and(|e| e.contains("last operator"))), "{last:?}");
        // With Carol alone, the other host can go; then the last one too,
        // which leaves any host allowed.
        let r = done(run(&exec, p, AdminCommand::OperatorHostRemove { pattern: "*.example.net".into() }).await);
        assert_eq!(r["any_host"], false);
        let r = done(run(&exec, p, AdminCommand::OperatorHostRemove { pattern: "pds.example.com".into() }).await);
        assert_eq!(r["any_host"], true);
        // Denials record the actor too.
        done(ui(AdminCommand::MemberDeny { did: BOB.into(), reason: None }).await);
        let by: String = sqlx::query_scalar("SELECT denied_by FROM member_denials WHERE did = $1").bind(BOB).fetch_one(p).await.expect("denial");
        assert_eq!(by, ALICE);
        done(run(&exec, p, AdminCommand::MemberDeny { did: CAROL.into(), reason: None }).await);
        let by: String = sqlx::query_scalar("SELECT denied_by FROM member_denials WHERE did = $1").bind(CAROL).fetch_one(p).await.expect("denial");
        assert_eq!(by, "cli");
        // And the public-data switch.
        done(ui(AdminCommand::IndexingPublicScope { value: crate::indexing::ScopeValue::KryphocronOnly }).await);
        let r = done(run(&exec, p, AdminCommand::IndexingStatus).await);
        assert_eq!(r["updated_by"], ALICE);
        // The queue says who asked: NULL for the CLI.
        let (cli, ui_rows): (i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE requested_by IS NULL), count(*) FILTER (WHERE requested_by = $1) FROM admin_commands",
        )
        .bind(ALICE)
        .fetch_one(p)
        .await
        .expect("counts");
        assert_eq!((cli, ui_rows), (7, 6));
        let _ = std::fs::remove_dir_all(&dir);
        db.drop_db().await;
    }

    /// Settings deps over a fresh `app.toml` in a temporary directory.
    fn settings_deps(supervised: bool) -> (crate::admin_executor::SettingsDeps, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("hprs-exec-settings-{}", rand::random::<u32>()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("app.toml");
        std::fs::write(&path, "").expect("app.toml");
        let deps = crate::admin_executor::SettingsDeps {
            config_path: Some(path),
            env: Some(crate::admin::settings::tests::env(supervised, false)),
            live: Some(crate::admin::settings::LiveSettings::default()),
            restart: crate::admin::settings::RestartHandle::default(),
            raised: Some(crate::xrpc::rate_limit::Raised::new(&crate::config::RateLimitsConfig::default())),
            umbrae_bans: Some(crate::private_tier::umbrae_bans::Bans::default()),
        };
        (deps, dir)
    }

    /// The raised request limits apply without a restart: an add or a
    /// remove through the queue changes the limiter's list at once, and a
    /// save of `rate_limits.raised_factor` its factor.
    #[tokio::test]
    async fn raised_limits_apply_at_once() {
        use crate::admin::settings::store::Change;
        use crate::xrpc::RateLimits;
        use crate::xrpc::rate_limit::Family;

        // Slow rates, so nothing refills while a test counts.
        let cfg = crate::config::RateLimitsConfig { private: crate::config::RateClassConfig::new(0.001, 2), ..crate::config::RateLimitsConfig::default() };
        let (mut deps, dir) = settings_deps(false);
        let raised = crate::xrpc::rate_limit::Raised::new(&cfg);
        deps.raised = Some(raised.clone());
        let Some((db, exec, _)) =
            setup_full("admin_raised_limits", ScopeSets::default(), Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &test_stream(), crate::admin_executor::OperatorDeps::default(), deps).await
        else {
            return;
        };
        let p = &db.pool;
        // The limiter `serve` runs, from the same configuration as the
        // executor's raised list, which it shares.
        let limits = RateLimits::from_config(&cfg).with_raised(raised.clone());
        let ip: std::net::IpAddr = "203.0.113.7".parse().expect("ip");
        let burst = |did: &str| {
            let mut n = 0;
            while limits.charge("app.nearhorizon.private.getPosts", Family::Private, Some(did), ip).is_ok() {
                n += 1;
                assert!(n < 10_000, "never refused");
            }
            n
        };
        assert_eq!(burst(OTHER), 2, "not raised yet: the private burst");

        let r = done(run(&exec, p, AdminCommand::RaisedLimitsAdd { did: PURGING.into() }).await);
        assert_eq!(r["added"], true);
        let by: String = sqlx::query_scalar("SELECT added_by FROM rate_limits_raised WHERE did = $1").bind(PURGING).fetch_one(p).await.expect("row");
        assert_eq!(by, "cli");
        assert!(raised.contains(PURGING), "on the list at once");
        // The default factor, 10: the private burst of 2 is 20.
        assert_eq!(burst(PURGING), 20);
        let r = done(run(&exec, p, AdminCommand::RaisedLimitsAdd { did: PURGING.into() }).await);
        assert_eq!(r["added"], false, "already on it");

        // A save of the factor applies at once, with fresh raised buckets.
        let r = done(run(&exec, p, AdminCommand::SettingsSet { changes: vec![Change { key: "rate_limits.raised_factor".into(), value: Some(json!(4)), base_version: 0 }] }).await);
        assert_eq!(r["changed"][0]["applies"], "now");
        assert_eq!(raised.factor(), 4);
        assert_eq!(burst(PURGING), 8);
        // Out of range: refused, the factor unchanged.
        let refused = run(&exec, p, AdminCommand::SettingsSet { changes: vec![Change { key: "rate_limits.raised_factor".into(), value: Some(json!(1001)), base_version: 1 }] }).await;
        assert!(matches!(refused, Finished::Failed(_)), "{refused:?}");
        assert_eq!(raised.factor(), 4);

        // Taken off: the usual limit, at once.
        let r = done(run(&exec, p, AdminCommand::RaisedLimitsRemove { did: PURGING.into() }).await);
        assert_eq!(r["removed"], true);
        assert!(!raised.contains(PURGING));
        assert_eq!(burst(PURGING), 2, "the usual bucket, unused while raised");
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM rate_limits_raised").fetch_one(p).await.expect("count");
        assert_eq!(left, 0);
        let _ = std::fs::remove_dir_all(&dir);
        db.drop_db().await;
    }

    /// Umbrae bans apply without a restart: a ban and a lift through the
    /// queue each leave an `admin_commands` row and change the shared set
    /// at once; a second ban and a lift of nobody change nothing.
    #[tokio::test]
    async fn umbrae_bans_apply_at_once() {
        let bans = crate::private_tier::umbrae_bans::Bans::default();
        let deps = crate::admin_executor::SettingsDeps { umbrae_bans: Some(bans.clone()), ..crate::admin_executor::SettingsDeps::default() };
        let Some((db, exec, _)) =
            setup_full("admin_umbrae_bans", ScopeSets::default(), Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &test_stream(), crate::admin_executor::OperatorDeps::default(), deps).await
        else {
            return;
        };
        let p = &db.pool;
        // An invited account: its ban is a sanction, recorded once.
        sqlx::query("INSERT INTO invite_codes (code, owner_did, expires_at, used_by) VALUES ('ABCD2345WXYZ', 'did:plc:inviterinviterinviterinv', now() + interval '1 day', $1)")
            .bind(OTHER)
            .execute(p)
            .await
            .expect("code");
        sqlx::query("INSERT INTO member_invites (code, did, invited_by, redeemed_at, member_added_at) VALUES ('ABCD2345WXYZ', $1, 'did:plc:inviterinviterinviterinv', now() - interval '1 hour', now() - interval '1 hour')")
            .bind(OTHER)
            .execute(p)
            .await
            .expect("lineage");
        let r = done(run(&exec, p, AdminCommand::UmbraeBan { did: OTHER.into() }).await);
        assert_eq!(r, json!({ "did": OTHER, "banned": true }));
        assert_eq!(count(p, "SELECT count(*) FROM member_invite_events WHERE kind = 'umbrae_banned'").await, 1);
        assert!(bans.contains(OTHER), "banned at once");
        let (by, purged): (String, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as("SELECT banned_by, purged_at FROM umbrae_bans WHERE did = $1").bind(OTHER).fetch_one(p).await.expect("row");
        assert_eq!((by.as_str(), purged), ("cli", None));
        let r = done(run(&exec, p, AdminCommand::UmbraeBan { did: OTHER.into() }).await);
        assert_eq!(r["banned"], false, "a second ban is a no-op");
        assert_eq!(count(p, "SELECT count(*) FROM umbrae_bans").await, 1);
        assert_eq!(count(p, "SELECT count(*) FROM member_invite_events").await, 1, "a repeat ban writes no second event");
        let r = done(run(&exec, p, AdminCommand::UmbraeUnban { did: OTHER.into() }).await);
        assert_eq!(r["lifted"], true);
        assert!(!bans.contains(OTHER), "lifted at once");
        let r = done(run(&exec, p, AdminCommand::UmbraeUnban { did: OTHER.into() }).await);
        assert_eq!(r["lifted"], false);
        let rows: Vec<String> = sqlx::query_scalar("SELECT command FROM admin_commands ORDER BY id").fetch_all(p).await.expect("rows");
        assert_eq!(rows, ["umbrae ban", "umbrae ban", "umbrae unban", "umbrae unban"], "each is in the Audit log");
        db.drop_db().await;
    }

    /// Host bans through the queue: an add bans at once and finds its
    /// accounts in the background; a lift refills only the accounts no
    /// entry still covers; a CLI-queued range holding the trusted proxy
    /// fails; an account ban's addresses leave the shared ones out; an
    /// expiry lifts by itself.
    #[tokio::test]
    async fn host_bans_through_the_queue() {
        use crate::host_bans::HostBanDeps;
        let mut sets = ScopeSets::default();
        sets.scope.insert(OTHER.to_string());
        let Some((db, mut exec, _)) = setup("admin_host_bans", sets).await else {
            return;
        };
        let p = &db.pool;
        let deps = HostBanDeps { trusted_proxy: Some("10.9.9.9".parse().expect("ip")), ..HostBanDeps::default() };
        let bans = deps.bans.clone();
        exec.handlers_mut().host_bans = deps;
        crate::test_support::actors::put(p, OTHER, &[("pds_endpoint", "'https://pds.example.social'")]).await;
        crate::test_support::actors::put(p, "did:plc:hostbanstwo", &[("pds_endpoint", "'https://other.test'"), ("handle", "'two.example.social'")]).await;
        let add = |pattern: &str, accounts: bool| AdminCommand::HostBanAdd { pattern: pattern.to_string(), accounts, connections: true, links: false, expires_at: None, note: String::new() };
        let r = done(run(&exec, p, add("*.example.social", true)).await);
        assert_eq!(r["finding"], true);
        let id = r["id"].as_i64().expect("id");
        assert!(bans.load().connection_host("relay.example.social").is_some(), "connections apply at once");
        for _ in 0..100 {
            if !bans.finding(id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(bans.is_banned(OTHER) && bans.is_banned("did:plc:hostbanstwo"));
        let r = done(run(&exec, p, add("pds.example.social", true)).await);
        let second = r["id"].as_i64().expect("id");
        for _ in 0..100 {
            if !bans.finding(second) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let failed = run(&exec, p, add("*.example.social", false)).await;
        assert!(matches!(failed, Finished::Failed(ref v) if v["error"].as_str().is_some_and(|e| e.contains("Already banned"))), "{failed:?}");
        // The first lifted: OTHER stays banned by the second.
        let jobs = || count(p, "SELECT count(*) FROM backfill_jobs");
        let before = jobs().await;
        let r = done(run(&exec, p, AdminCommand::HostBanRemove { id, expired: false }).await);
        assert_eq!((r["pattern"].as_str(), r["lifted"].as_u64()), (Some("*.example.social"), Some(1)));
        assert!(bans.is_banned(OTHER) && !bans.is_banned("did:plc:hostbanstwo"));
        assert_eq!(jobs().await, before, "an account outside the data scope needs no refill");
        let r = done(run(&exec, p, AdminCommand::HostBanRemove { id: second, expired: true }).await);
        assert_eq!(r["refilled"], 1, "OTHER is in S: its jobs are queued again");
        assert!(jobs().await > before);
        // The trusted proxy's range, queued by the CLI.
        let proxy = run(&exec, p, add("10.9.0.0/16", false)).await;
        assert!(matches!(proxy, Finished::Failed(ref v) if v["error"].as_str().is_some_and(|e| e.contains("trusted_proxy"))), "{proxy:?}");
        // An account ban's addresses: one shared with six accounts.
        for i in 0..6 {
            let did = format!("did:plc:shared{i}");
            sqlx::query("INSERT INTO dids (did) VALUES ($1) ON CONFLICT DO NOTHING").bind(&did).execute(p).await.expect("did");
            sqlx::query("INSERT INTO caller_addresses (did_id, net) SELECT id, '198.51.100.0/24'::cidr FROM dids WHERE did = $1").bind(&did).execute(p).await.expect("shared");
        }
        for net in ["198.51.100.0/24", "203.0.113.7/32", "10.9.9.9/32"] {
            sqlx::query("INSERT INTO caller_addresses (did_id, net) SELECT id, $2::cidr FROM dids WHERE did = $1").bind(OTHER).bind(net).execute(p).await.expect("own");
        }
        let r = done(run(&exec, p, AdminCommand::AccountBanAddresses { did: OTHER.into(), days: 30 }).await);
        assert_eq!((r["blocked"].as_u64(), r["shared"].as_u64(), r["skipped"].as_u64()), (Some(1), Some(1), Some(1)), "{r}");
        assert_eq!(bans.load().from_ban_address("203.0.113.7".parse().expect("ip")), Some(OTHER));
        // Expired: the sweeper's command lifts it.
        sqlx::query("UPDATE host_bans SET expires_at = now() - interval '1 minute' WHERE source_did = $1").bind(OTHER).execute(p).await.expect("expire");
        let expired = crate::host_bans::store::expired(p).await.expect("expired");
        assert_eq!(expired.len(), 1);
        done(run(&exec, p, AdminCommand::HostBanRemove { id: expired[0], expired: true }).await);
        assert_eq!(bans.load().from_ban_address("203.0.113.7".parse().expect("ip")), None);
        let rows: Vec<String> = sqlx::query_scalar("SELECT command FROM admin_commands ORDER BY id").fetch_all(p).await.expect("rows");
        assert!(rows.iter().all(|c| c.starts_with("host ban") || c.starts_with("account ban")), "{rows:?}");
        db.drop_db().await;
    }

    /// T-A9, T-A10b through the queue: a live key (`threadlens.access`)
    /// changes the live values at once; the operator who asked, or `cli`,
    /// is recorded in the row and its history with the command's id.
    #[tokio::test]
    async fn settings_set_through_the_queue() {
        use crate::admin::settings::store::Change;
        use crate::config::ThreadLensAccess;

        let (deps, dir) = settings_deps(false);
        let live = deps.live.clone().expect("live");
        let Some((db, exec, _)) =
            setup_full("admin_settings_set", ScopeSets::default(), Arc::new(DisabledPrivateTier), Arc::new(NoNetwork), &test_stream(), crate::admin_executor::OperatorDeps::default(), deps).await
        else {
            return;
        };
        let p = &db.pool;
        let change = |key: &str, value: Value, base_version| AdminCommand::SettingsSet { changes: vec![Change { key: key.into(), value: Some(value), base_version }] };
        let id = crate::cli::dispatch::submit_as(p, &change("threadlens.access", json!("members"), 0), Some(PURGING)).await.expect("submit");
        exec.drain().await.expect("drain");
        let r = done(wait(p, id, Duration::from_secs(10), Duration::from_millis(10)).await.expect("wait"));
        assert_eq!(r["changed"][0]["applies"], "now");
        assert_eq!(live.load().threadlens_access, ThreadLensAccess::Members, "applied at once");
        let (by, command): (String, Option<i64>) =
            sqlx::query_as("SELECT changed_by, command_id FROM operator_settings_history WHERE key = 'threadlens.access'").fetch_one(p).await.expect("history");
        assert_eq!((by.as_str(), command), (PURGING, Some(id)));
        let by: String = sqlx::query_scalar("SELECT updated_by FROM operator_settings WHERE key = 'threadlens.access'").fetch_one(p).await.expect("row");
        assert_eq!(by, PURGING);
        // From the CLI: `cli`. A restart key leaves the live values alone.
        let before = live.version();
        let r = done(run(&exec, p, change("retention.tombstone_days", json!(3), 0)).await);
        assert_eq!(r["changed"][0]["applies"], "restart");
        assert_eq!(live.version(), before);
        let by: String = sqlx::query_scalar("SELECT updated_by FROM operator_settings WHERE key = 'retention.tombstone_days'").fetch_one(p).await.expect("row");
        assert_eq!(by, "cli");
        // A stale change fails and changes nothing.
        let stale = run(&exec, p, change("threadlens.access", json!("signed_in"), 0)).await;
        assert!(matches!(&stale, Finished::Failed(v) if v["error"].as_str().is_some_and(|e| e.contains("someone else"))), "{stale:?}");
        assert_eq!(live.load().threadlens_access, ThreadLensAccess::Members);
        let _ = std::fs::remove_dir_all(&dir);
        db.drop_db().await;
    }

    /// T-A11: without `APP_SUPERVISED` the restart fails and nothing stops;
    /// with it, the row is `done` before the shutdown is asked for, and
    /// nothing queued after it runs.
    #[tokio::test]
    async fn restart_only_under_a_supervisor() {
        for supervised in [false, true] {
            let (deps, dir) = settings_deps(supervised);
            let restart = deps.restart.clone();
            let Some((db, exec, _)) = setup_full(
                if supervised { "admin_restart_on" } else { "admin_restart_off" },
                ScopeSets::default(),
                Arc::new(DisabledPrivateTier),
                Arc::new(NoNetwork),
                &test_stream(),
                crate::admin_executor::OperatorDeps::default(),
                deps,
            )
            .await
            else {
                return;
            };
            let p = &db.pool;
            let id = submit(p, &AdminCommand::Restart).await.expect("submit");
            let after = submit(p, &AdminCommand::IndexingStatus).await.expect("submit");
            exec.drain().await.expect("drain");
            if supervised {
                assert_eq!(state(p, id).await, "done");
                assert!(restart.requested(), "the shutdown is asked for once the row is done");
                assert_eq!(state(p, after).await, "queued", "nothing runs after a restart");
            } else {
                let failed = wait(p, id, Duration::from_secs(1), Duration::from_millis(10)).await.expect("wait");
                assert!(matches!(&failed, Finished::Failed(v) if v["error"].as_str().is_some_and(|e| e.contains("cannot restart itself"))), "{failed:?}");
                assert!(!restart.requested());
                assert_eq!(state(p, after).await, "done");
            }
            let _ = std::fs::remove_dir_all(&dir);
            db.drop_db().await;
        }
    }

    async fn state(pool: &PgPool, id: i64) -> String {
        sqlx::query_scalar("SELECT state FROM admin_commands WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("state")
    }

    #[tokio::test]
    async fn executes_a_queued_command_and_recovers_interrupted_ones() {
        let Some((db, exec, _)) = setup("admin_executes", ScopeSets::default()).await else {
            return;
        };
        let p = &db.pool;
        sqlx::query("INSERT INTO admin_commands (command, args, state) VALUES ('label add', '{}'::jsonb, 'running')")
            .execute(p)
            .await
            .expect("stale row");
        assert_eq!(exec.recover().await.expect("recover"), 1);
        let interrupted: Value = sqlx::query_scalar("SELECT result FROM admin_commands WHERE state = 'failed'")
            .fetch_one(p)
            .await
            .expect("failed row");
        assert_eq!(interrupted, json!({"error": "interrupted"}));

        let id = submit(
            p,
            &AdminCommand::LabelAdd {
                subject: OTHER.into(),
                val: "!takedown".into(),
            },
        )
        .await
        .expect("submit");
        assert_eq!(exec.drain().await.expect("drain"), 1);
        match wait(p, id, Duration::from_secs(1), Duration::from_millis(10)).await.expect("wait") {
            Finished::Done(result) => assert_eq!(result["added"], true),
            other => panic!("expected done, got {other:?}"),
        }
        let labels: i64 = sqlx::query_scalar("SELECT count(*) FROM labels WHERE subject = $1 AND val = '!takedown'")
            .bind(OTHER)
            .fetch_one(p)
            .await
            .expect("labels");
        assert_eq!(labels, 1);

        // An invalid stored command fails instead of wedging the queue.
        sqlx::query("INSERT INTO admin_commands (command, args) VALUES ('label add', '{\"subject\":\"x\",\"val\":\"spam\"}'::jsonb)")
            .execute(p)
            .await
            .expect("bad row");
        exec.drain().await.expect("drain");
        let failed: i64 = sqlx::query_scalar("SELECT count(*) FROM admin_commands WHERE state = 'failed'")
            .fetch_one(p)
            .await
            .expect("count");
        assert_eq!(failed, 2);
        db.drop_db().await;
    }

    /// `lists sync`: a requested, high-priority sync for a subscribed
    /// list's owner; a list nobody references fails.
    #[tokio::test]
    async fn lists_sync_requests_a_run_for_a_subscribed_list() {
        use crate::subscriptions::list_phase;
        use crate::subscriptions::references::{Budget, mute_list};

        let Some((db, exec, _scope)) = setup("admin_lists_sync", ScopeSets::default()).await else {
            return;
        };
        let p = &db.pool;
        let list = format!("at://{OTHER}/app.bsky.graph.list/3klist1");
        let unknown = format!("at://{OTHER}/app.bsky.graph.list/3klist2");
        assert!(matches!(run(&exec, p, AdminCommand::ListsSync { uri: list.clone() }).await, Finished::Failed(_)));
        mute_list(p, PURGING, &list, Budget { max_references: 5, max_owners: 5 }).await.expect("mute");
        list_phase::apply(p, &list, 600).await.expect("apply");
        sqlx::query("UPDATE backfill_jobs SET state = 'done', priority = 1").execute(p).await.expect("done");

        let result = done(run(&exec, p, AdminCommand::ListsSync { uri: list }).await);
        assert_eq!(result["owner"], OTHER);
        assert_eq!(count(p, "SELECT count(*) FROM backfill_jobs WHERE depth = 'list_sync' AND state = 'queued' AND priority = 0").await, 1);
        assert_eq!(count(p, "SELECT count(*) FROM subscribed_owners WHERE resync_requested_at IS NOT NULL").await, 1);
        assert!(matches!(run(&exec, p, AdminCommand::ListsSync { uri: unknown }).await, Finished::Failed(_)));

        // `lists purge`: the member's list mutes and references go, and
        // the list it referenced is marked for the list phase.
        sqlx::query("DELETE FROM list_reference_changes").execute(p).await.expect("markers");
        let result = done(run(&exec, p, AdminCommand::ListsPurge { did: PURGING.into() }).await);
        assert_eq!(result["deleted"]["list_mutes"], 1);
        assert_eq!(count(p, "SELECT count(*) FROM list_references").await, 0);
        assert_eq!(count(p, "SELECT count(*) FROM list_reference_changes").await, 1);
        db.drop_db().await;
    }

    #[tokio::test]
    async fn member_add_is_deferred_while_its_did_is_purged() {
        let mut sets = ScopeSets::default();
        sets.purging.insert(PURGING.into(), PurgeKind::OutOfScope);
        let Some((db, exec, scope)) = setup("admin_defers", sets).await else {
            return;
        };
        let p = &db.pool;
        sqlx::query("INSERT INTO purging_dids (did, kind) VALUES ($1, 'out_of_scope')")
            .bind(PURGING)
            .execute(p)
            .await
            .expect("purging");
        let add = submit(p, &AdminCommand::MemberAdd { did: PURGING.into() }).await.expect("submit");
        let later_same_did = submit(
            p,
            &AdminCommand::LabelAdd {
                subject: PURGING.into(),
                val: "porn".into(),
            },
        )
        .await
        .expect("submit");
        let other_did = submit(p, &AdminCommand::MemberAdd { did: OTHER.into() }).await.expect("submit");

        assert_eq!(exec.drain().await.expect("drain"), 1);
        assert_eq!(state(p, add).await, "queued");
        assert_eq!(state(p, later_same_did).await, "queued", "per-DID order is preserved");
        assert_eq!(state(p, other_did).await, "done", "other DIDs proceed");
        assert!(scope.snapshot().await.is_member(OTHER));

        // Purge ends: both run, in order.
        sqlx::query("DELETE FROM purging_dids").execute(p).await.expect("end");
        scope.write_guard().await.purging.clear();
        assert_eq!(exec.drain().await.expect("drain"), 2);
        assert_eq!(state(p, add).await, "done");
        assert_eq!(state(p, later_same_did).await, "done");
        let snap = scope.snapshot().await;
        assert!(snap.is_member(PURGING) && snap.in_scope(PURGING));
        let (reasons, job): (i16, String) = sqlx::query_as(
            "SELECT s.reasons, j.depth FROM scope_dids s JOIN backfill_jobs j ON j.did = s.did WHERE s.did = $1",
        )
        .bind(PURGING)
        .fetch_one(p)
        .await
        .expect("scope + job");
        assert_eq!((reasons, job.as_str()), (crate::aggregations::REASON_MEMBER, "member"));
        db.drop_db().await;
    }

    /// `label add` with a value only a moderation service lists runs while
    /// a kept answer lists it, and is refused at its run once none does;
    /// Prism's own values and any removal always run.
    #[tokio::test]
    async fn label_values_are_checked_when_the_command_runs() {
        let Some((db, exec, _)) = setup("admin_label_values", ScopeSets::default()).await else {
            return;
        };
        let cli = Actor::from_requested_by(None);
        let add = |val: &str| AdminCommand::LabelAdd { subject: OTHER.to_string(), val: val.to_string() };
        let kept = json!({"role": "kryphocron", "answer": {"policies": {"labelValues": ["a"], "labelValueDefinitions": []}}, "outcome": "ok"});
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ('moderation_profile:did:web:twin.cairn.example', $1, now())")
            .bind(&kept)
            .execute(&db.pool)
            .await
            .expect("kept");
        assert!(matches!(exec.handlers.execute(&add("a"), &cli).await, Outcome::Done(_)));
        sqlx::query("DELETE FROM worker_state WHERE key LIKE 'moderation_profile:%'").execute(&db.pool).await.expect("delete");
        match exec.handlers.execute(&add("a"), &cli).await {
            Outcome::Failed(why) => assert!(why.contains("is not one of Prism's labels or of the moderation services' labels"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(exec.handlers.execute(&add("porn"), &cli).await, Outcome::Done(_)));
        let remove = AdminCommand::LabelRemove { subject: OTHER.to_string(), val: "a".to_string(), source: None };
        assert!(matches!(exec.handlers.execute(&remove, &cli).await, Outcome::Done(_)));
        let stored: Vec<String> = sqlx::query_scalar("SELECT val FROM labels WHERE subject = $1 ORDER BY val").bind(OTHER).fetch_all(&db.pool).await.expect("labels");
        assert_eq!(stored, ["porn"]);
        db.drop_db().await;
    }
}
