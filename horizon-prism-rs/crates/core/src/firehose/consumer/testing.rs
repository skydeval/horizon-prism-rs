//! A consumer against a real Postgres and Redis: a fixture that builds a
//! `Consumer` on a fresh database and a random stream key, and a producer.
//! It runs when `HPRS_TEST_DATABASE_URL` and `HPRS_TEST_REDIS_URL` are set.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle, PrometheusRecorder};
use redis::Value;
use redis::aio::ConnectionManager;
use serde_json::json;
use tokio::task::JoinHandle;

use super::*;
use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::firehose::coverage::CoverageTracker;
use crate::indexing::{PublicMode, PublicState};
use crate::private_contract::DisabledPrivateTier;
use crate::test_support::{TestDb, fresh_db, hooks};

pub(crate) const MEMBER: &str = "did:plc:fhmemberaaaaaaaaaaaaaaaa";
pub(crate) const OUTSIDER: &str = "did:plc:fhoutsideraaaaaaaaaaaaa";
const REV: &str = "3kaaaaaaaaa22";

/// Replace any database path in a Redis URL with `/<db>`; never append.
pub(crate) fn redis_url_with_db(url: &str, db: u32) -> String {
    let (scheme, rest) = url.split_once("://").unwrap_or(("redis", url));
    let authority = rest.split('/').next().unwrap_or(rest);
    format!("{scheme}://{authority}/{db}")
}

pub(crate) async fn connect(url: &str) -> ConnectionManager {
    let client = redis::Client::open(url).expect("redis url");
    ConnectionManager::new(client).await.expect("connect redis")
}

pub(crate) struct Options {
    pub batch_size: u32,
    pub window: Duration,
    pub entry_delay: Duration,
    /// Create the group before anything is added (§5.2); `false` leaves it
    /// absent.
    pub create_group: bool,
    /// A Redis database index for the fixture's connections.
    pub redis_db: Option<u32>,
    pub members: Vec<String>,
    pub mode: PublicMode,
    pub stream_prefix: &'static str,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            batch_size: 20,
            window: Duration::from_secs(4),
            entry_delay: Duration::ZERO,
            create_group: true,
            redis_db: None,
            members: vec![MEMBER.to_string()],
            mode: PublicMode::On,
            stream_prefix: "test:fh",
        }
    }
}

pub(crate) struct Fixture {
    pub db: TestDb,
    pub url: String,
    /// The test's own connection, on the fixture's database index.
    pub redis: ConnectionManager,
    pub cfg: FirehoseConfig,
    pub writer: Writer,
    pub status: Arc<ConsumerStatus>,
    window: Duration,
    entry_delay: Duration,
}

impl Fixture {
    pub async fn new(test: &str, opts: Options) -> Option<Self> {
        let Ok(base) = std::env::var("HPRS_TEST_REDIS_URL") else {
            eprintln!("HPRS_TEST_REDIS_URL unset; skipping consumer test {test}");
            return None;
        };
        let db = fresh_db(test).await?;
        let url = match opts.redis_db {
            Some(n) => redis_url_with_db(&base, n),
            None => base,
        };
        let mut redis = connect(&url).await;
        scripts::load_all(&mut redis).await.expect("load scripts");
        let tag = rand::random::<u32>();
        let cfg = FirehoseConfig {
            stream_key: format!("{}:{tag}", opts.stream_prefix),
            dead_letter_stream: format!("{}:{tag}:dead", opts.stream_prefix),
            batch_size: opts.batch_size,
            ..FirehoseConfig::default()
        };
        let mut sets = ScopeSets::default();
        for m in &opts.members {
            sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())")
                .bind(m)
                .execute(&db.pool)
                .await
                .expect("member");
            sets.members.insert(m.clone());
            sets.scope.insert(m.clone());
        }
        let scope = ScopeState::new(sets, ScopePolicy::MembersAndOneHop, 10_000);
        {
            let mut guard = scope.write_guard().await;
            scope.set_public(&mut guard, PublicState { mode: opts.mode, generation: 1, last_fill_since: None, ..PublicState::default() });
        }
        let writer = Writer::new(db.pool.clone(), scope, Arc::new(DisabledPrivateTier));
        if opts.create_group {
            // On the absent stream: MKSTREAM, the group at 0-0, ENTRIESREAD
            // 0, so entries a test adds are delivered (§5.2).
            assert!(scripts::group_create(&mut redis, &cfg.stream_key, &cfg.group).await.expect("create group"));
        }
        Some(Self {
            db,
            url,
            redis,
            cfg,
            writer,
            status: Arc::default(),
            window: opts.window,
            entry_delay: opts.entry_delay,
        })
    }

    /// A consumer on the fixture's database and stream, with a connection
    /// of its own; and that connection's client id.
    pub async fn consumer(&self) -> (Consumer, i64) {
        let conn = connect(&self.url).await;
        let mut probe = conn.clone();
        let id: i64 = redis::cmd("CLIENT").arg("ID").query_async(&mut probe).await.expect("client id");
        let labels: Vec<String> = self.cfg.relay_labels.values().cloned().collect();
        let (coverage, _task) = CoverageTracker::new(labels, Duration::from_secs(600), 1_000_000).spawn();
        let watermarks = Watermarks::new(self.cfg.relay_labels.clone(), self.cfg.private_relays.clone());
        let mut c = Consumer::new(self.cfg.clone(), conn, self.writer.clone(), watermarks, coverage, Arc::clone(&self.status));
        c.throughput = Throughput::new(self.window);
        c.test.entry_delay = self.entry_delay;
        (c, id)
    }

    pub fn key(&self) -> &str {
        self.db.name()
    }

    /// The F2 tests' input: [`spawn_producer`] at 600 a second with
    /// `MAXLEN 300`, held while this fixture's consumer is in a gap
    /// transaction or held at `BEFORE_REANCHOR`.
    pub fn f2_producer(&self, within: Duration) -> JoinHandle<u64> {
        let status = Arc::clone(&self.status);
        let key = self.key().to_string();
        let hold = move || status.gap_blocked() || hooks::holding(hooks::BEFORE_REANCHOR, &key);
        spawn_producer(self.url.clone(), self.cfg.stream_key.clone(), 600, 300, within, hold)
    }

    /// `XADD`, with an exact `MAXLEN` when given; the new id.
    pub async fn add(&mut self, fields: &[(&str, String)], maxlen: Option<u64>) -> String {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(&self.cfg.stream_key);
        if let Some(m) = maxlen {
            cmd.arg("MAXLEN").arg(m);
        }
        cmd.arg("*");
        for (k, v) in fields {
            cmd.arg(*k).arg(v);
        }
        cmd.query_async(&mut self.redis).await.expect("xadd")
    }

    pub async fn add_commit(&mut self, repo: &str, ops: serde_json::Value) -> String {
        self.add(&commit(repo, ops), None).await
    }

    /// `n` commits with nothing to write, added atomically (`MULTI`): a
    /// consumer that recreates its group after a wipe sees all of them or
    /// none, never a refill cut in two.
    pub async fn add_n(&mut self, n: usize, maxlen: Option<u64>) -> Vec<String> {
        if n == 0 {
            return Vec::new();
        }
        let mut pipe = redis::pipe();
        pipe.atomic();
        for _ in 0..n {
            let cmd = pipe.cmd("XADD").arg(&self.cfg.stream_key);
            if let Some(m) = maxlen {
                cmd.arg("MAXLEN").arg(m);
            }
            cmd.arg("*");
            for (k, v) in &commit(OUTSIDER, json!([])) {
                cmd.arg(*k).arg(v);
            }
        }
        pipe.query_async(&mut self.redis).await.expect("xadd")
    }

    pub async fn del_stream(&mut self) {
        let _: () = redis::cmd("DEL").arg(&self.cfg.stream_key).query_async(&mut self.redis).await.expect("del");
    }

    pub async fn persist_watermark(&self) {
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ('watermark:bsky', to_jsonb(now()::text), now())")
            .execute(&self.db.pool)
            .await
            .expect("watermark");
    }

    pub async fn epoch(&self) -> i64 {
        let mut conn = self.db.pool.acquire().await.expect("conn");
        gap::current_epoch(&mut conn).await.expect("epoch")
    }

    pub async fn owed(&self) -> bool {
        gap::recreation_gap_owed(&self.db.pool).await.expect("owed")
    }

    pub async fn group_exists(&mut self) -> bool {
        self.group_field("name").await.is_some()
    }

    /// A field of the group in `XINFO GROUPS`; `None` without the group or
    /// the stream.
    pub async fn group_field(&mut self, name: &str) -> Option<Value> {
        let reply: Result<Value, redis::RedisError> =
            redis::cmd("XINFO").arg("GROUPS").arg(&self.cfg.stream_key).query_async(&mut self.redis).await;
        reply.ok().and_then(|groups| group_field(&groups, &self.cfg.group, name))
    }

    pub async fn stream_u64(&mut self, name: &str) -> Option<u64> {
        let reply: Value = redis::cmd("XINFO").arg("STREAM").arg(&self.cfg.stream_key).query_async(&mut self.redis).await.ok()?;
        flat_u64(&reply, name)
    }

    pub async fn cleanup(mut self) {
        let _: Result<(), redis::RedisError> = redis::cmd("DEL")
            .arg(&self.cfg.stream_key)
            .arg(&self.cfg.dead_letter_stream)
            .query_async(&mut self.redis)
            .await;
        self.db.drop_db().await;
    }
}

/// A commit entry's fields.
pub(crate) fn commit(repo: &str, ops: serde_json::Value) -> Vec<(&'static str, String)> {
    let data = json!({"repo": repo, "rev": REV, "ops": ops, "time": chrono::Utc::now().to_rfc3339()});
    vec![("type", "commit".to_string()), ("data", data.to_string()), ("seq", "1".to_string())]
}

pub(crate) fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

/// Startup, retried until it succeeds, then the loop until `stop` is set or
/// `within` has passed, in a task of its own; the consumer comes back.
pub(crate) fn drive(mut c: Consumer, stop: Arc<AtomicBool>, within: Duration) -> JoinHandle<Consumer> {
    tokio::spawn(async move {
        let deadline = Instant::now() + within;
        while c.startup().await.is_err() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        c.run_until(move |_| stop.load(Ordering::Relaxed), left).await;
        c
    })
}

/// `XADD`s commits with nothing to write at `rate` per second, in 10 ms
/// ticks, with an exact `MAXLEN`, for `within`. The number added.
///
/// No tick adds while `hold` is true. The F2 tests hold their input while
/// the consumer is in a gap transaction or held by the test before
/// `reanchor`: on this test's scale (a 300-entry stream, half a second at
/// 600 a second) those pauses, which the suite's load on the test database
/// and its scheduler stretches, can take a whole span, so whether a gap
/// came within a span of the last would be decided by the machine's load
/// and not by the consumer's rate. In production a span is minutes. A
/// missed tick is skipped, not made up in a burst: a test thread kept off
/// the CPU stops consumer and input alike.
pub(crate) fn spawn_producer(
    url: String,
    stream: String,
    rate: u64,
    maxlen: u64,
    within: Duration,
    hold: impl Fn() -> bool + Send + 'static,
) -> JoinHandle<u64> {
    tokio::spawn(async move {
        let mut c = connect(&url).await;
        let per_tick = rate / 100;
        let mut tick = tokio::time::interval(Duration::from_millis(10));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let end = Instant::now() + within;
        let mut added = 0;
        while Instant::now() < end {
            tick.tick().await;
            if hold() {
                continue;
            }
            let mut pipe = redis::pipe();
            for _ in 0..per_tick {
                let fields = commit(OUTSIDER, json!([]));
                let cmd = pipe.cmd("XADD").arg(&stream).arg("MAXLEN").arg(maxlen).arg("*");
                for (k, v) in &fields {
                    cmd.arg(*k).arg(v);
                }
                cmd.ignore();
            }
            pipe.query_async::<()>(&mut c).await.expect("produce");
            added += per_tick;
        }
        added
    })
}

/// A stream id as `(ms, seq)`, for ordering.
pub(crate) fn id_key(id: &str) -> (u64, u64) {
    let (ms, seq) = id.split_once('-').expect("stream id");
    (ms.parse().expect("ms"), seq.parse().expect("seq"))
}
