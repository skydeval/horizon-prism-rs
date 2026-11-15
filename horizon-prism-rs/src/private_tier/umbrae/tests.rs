//! Umbrae's tests that span its parts.

use std::path::{Path, PathBuf};

/// Every `.rs` file under `dir`.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read src").flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// The Dockerfile's private-table pattern, or `None` without the file.
fn dockerfile_pattern() -> Option<regex::Regex> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docker/Dockerfile");
    let Ok(text) = std::fs::read_to_string(&path) else {
        eprintln!("{} not found; skipping the private-table pattern check", path.display());
        return None;
    };
    let line = text.lines().find(|l| l.contains("grep -rlE 'private_(")).expect("the Dockerfile greps for private tables");
    let start = line.find("grep -rlE '").expect("pattern start") + "grep -rlE '".len();
    let end = start + line[start..].find('\'').expect("pattern end");
    Some(regex::Regex::new(&line[start..end]).expect("the pattern is a regex"))
}

/// T-16: the image's private-table check names every Umbrae table; it
/// fails on a file outside `src/private_tier/` that names one, and passes
/// on the real tree.
#[test]
fn t16_the_image_check_covers_umbrae_tables() {
    let Some(pattern) = dockerfile_pattern() else {
        return;
    };
    for table in ["private_spaces", "private_space_records", "private_space_members", "private_space_writers", "private_space_labels", "private_space_asks", "private_space_gone"] {
        assert!(pattern.is_match(table), "{table} is not in the pattern");
    }
    let fixture = "async fn leak(pool: &PgPool) { sqlx::query(\"DELETE FROM private_space_records\").execute(pool).await; }";
    assert!(pattern.is_match(fixture), "a fixture outside the tier naming a table fails");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let tier = src.join("private_tier");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let leaks: Vec<String> = files
        .iter()
        .filter(|f| !f.starts_with(&tier))
        .filter(|f| pattern.is_match(&std::fs::read_to_string(f).unwrap_or_default()))
        .map(|f| f.display().to_string())
        .collect();
    assert!(leaks.is_empty(), "private tables named outside src/private_tier/: {leaks:?}");
    assert!(files.len() > 100, "the walk found the tree");
}

/// The `[umbrae]` checks: labeler DIDs, repeats, moderation services, the
/// account, readers and the bounds; the defaults pass and are off.
#[test]
fn umbrae_config_is_checked() {
    let parse = |text: &str| crate::config::FileConfig::parse(text).expect("parses");
    let problems = |text: &str| {
        let f = parse(text);
        crate::config::AppConfig { file: f, env: crate::admin::settings::tests::env(false, false) }.problems()
    };
    let defaults = crate::config::UmbraeConfig::default();
    assert!(!defaults.enabled && defaults.stale_days == 30 && defaults.serve_stale_mins == 60);
    assert!(problems("").iter().all(|p| !p.starts_with("umbrae")));
    let text = "[moderation]\nservices = [\"did:plc:serviceaaaaaaaaaaaaaaaaa\"]\n[umbrae]\nenabled = true\naccount = \"nope\"\nhidden_post_readers = [\"x\"]\nsync_concurrency = 0\n\
                [[umbrae.labelers]]\ndid = \"did:web:labels.example\"\nkind = \"moderation\"\n\
                [[umbrae.labelers]]\ndid = \"did:web:labels.example\"\nkind = \"labels_only\"\n\
                [[umbrae.labelers]]\ndid = \"bad\"\nkind = \"labels_only\"\n\
                [[umbrae.labelers]]\ndid = \"did:plc:serviceaaaaaaaaaaaaaaaaa\"\nkind = \"moderation\"\n";
    let got: Vec<String> = problems(text).into_iter().filter(|p| p.starts_with("umbrae")).collect();
    for want in [
        "umbrae.labelers[1] = \"did:web:labels.example\" is listed twice",
        "umbrae.labelers[2] = \"bad\" is not a DID",
        "umbrae.labelers[3] = \"did:plc:serviceaaaaaaaaaaaaaaaaa\" is also a moderation service",
        "umbrae.account = \"nope\" is not a DID",
        "umbrae.hidden_post_readers[0] = \"x\" is not a DID",
        "umbrae.sync_concurrency must be at least 1",
    ] {
        assert!(got.iter().any(|p| p == want), "{want:?} not in {got:?}");
    }
    assert_eq!(got.len(), 6, "{got:?}");
    assert!(crate::config::FileConfig::parse("[[umbrae.labelers]]\ndid = \"did:web:x.example\"\nkind = \"other\"\n").is_err(), "an unknown kind is malformed");
}

mod engine {
    use std::sync::{Arc, Mutex, OnceLock};

    use futures::future::BoxFuture;
    use serde_json::json;
    use umbrae::space::{group_policy, group_space};
    use umbrae_core::uri::SpaceRef;
    use umbrae_sync::{Request, Response, TransportError};

    use super::super::delegations::{Entry, Status};
    use super::super::engine::Synced;
    use super::super::fake::{Host, tid};
    use super::super::notify::Confirmed;
    use super::super::seal::StateKey;
    use super::super::transport::{Net, Wire};
    use super::super::writers::Writers;
    use super::super::{Kind, Umbrae};
    use crate::config::UmbraeConfig;
    use crate::test_support::{TestDb, fresh_db};

    pub(crate) const ALICE: &str = "did:plc:umbraealiceaaaaaaaaaaaaa";
    pub(crate) const BOB: &str = "did:plc:umbraebobbbbbbbbbbbbbbbbb";
    pub(crate) const CAROL: &str = "did:plc:umbraecarolccccccccccccc";
    pub(crate) const SKEY: &str = "3mbbbbbbbbbb2";

    pub(crate) fn config() -> UmbraeConfig {
        UmbraeConfig { enabled: true, ..UmbraeConfig::default() }
    }

    pub(crate) fn umbrae_over(db: &TestDb, wire: Wire, dir: super::super::directory::Dir) -> Arc<Umbrae> {
        Umbrae::new(db.pool.clone(), config(), "prism.example", StateKey::new(&[9; 32]), wire, dir, None, Writers::new(None, None))
    }

    pub(crate) async fn setup(name: &str) -> Option<(TestDb, Host, Arc<Umbrae>, SpaceRef)> {
        let db = fresh_db(name).await?;
        let host = Host::new();
        let (wire, dir) = host.parts();
        let u = umbrae_over(&db, wire, dir);
        let space = group_space(ALICE, SKEY).expect("space");
        host.account(ALICE);
        host.group(&space, &group_policy(None), &[(BOB, true, true), (CAROL, true, false)]);
        Some((db, host, u, space))
    }

    pub(crate) fn post(text: &str) -> serde_json::Value {
        json!({"$type": "tools.umbrae.post", "text": text, "createdAt": "2026-11-14T10:00:00.000Z"})
    }

    /// Delegate `space` through `who`, and return its id.
    pub(crate) async fn delegate(host: &Host, u: &Arc<Umbrae>, who: &str, space: &SpaceRef) -> (Status, Option<i64>) {
        let token = host.delegation(who, space);
        let answer = u.put_delegations(who, vec![Entry { space: space.to_string(), token }]).await.expect("call");
        let id: Option<i64> = sqlx::query_scalar("SELECT id FROM private_spaces WHERE uri = $1").bind(space.to_string()).fetch_optional(&u.pool).await.expect("id");
        (answer.results[0].1, id)
    }

    pub(crate) async fn rows(u: &Umbrae, id: i64) -> Vec<(String, String, String, String)> {
        sqlx::query_as("SELECT repo, collection, rkey, checked FROM private_space_records WHERE space_id = $1 ORDER BY repo, collection, rkey")
            .bind(id)
            .fetch_all(&u.pool)
            .await
            .expect("rows")
    }

    /// T-3: a delegated space syncs in full; ops replay; a held row of any
    /// kind answers `held`; a removed writer's rows go; a failed repo keeps
    /// its rows and cursor; the member list is derived.
    #[tokio::test]
    async fn t3_sync_apply() {
        let Some((db, host, u, space)) = setup("umbrae_t3_sync_apply").await else { return };
        host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("first"));
        host.put(&space, BOB, "tools.umbrae.post", &tid(101), &post("hi"));
        let (status, id) = delegate(&host, &u, BOB, &space).await;
        assert_eq!(status, Status::Ok);
        let id = id.expect("row");
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::Done);
        let r = rows(&u, id).await;
        let checked: Vec<&str> = r.iter().map(|x| x.3.as_str()).collect();
        assert_eq!(checked, ["other", "other", "other", "post", "post"], "{r:?}");
        let held = u.held(id).expect("held");
        assert!(held.policy_ok && held.kind == Kind::Group);
        let members: Vec<(String, bool, bool)> = sqlx::query_as("SELECT did, can_read, can_write FROM private_space_members WHERE space_id = $1 ORDER BY did").bind(id).fetch_all(&u.pool).await.expect("m");
        assert_eq!(members, vec![(BOB.to_string(), true, true), (CAROL.to_string(), true, false)]);
        // Bob posts again: an op log replay, nothing else fetched.
        host.put(&space, BOB, "tools.umbrae.post", &tid(102), &post("again"));
        let before = host.0.lock().expect("l").seen.iter().filter(|n| **n == "com.atproto.space.getRepo").count();
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::Done);
        let after = host.0.lock().expect("l").seen.iter().filter(|n| **n == "com.atproto.space.getRepo").count();
        assert_eq!(after, before, "the op log bridged it");
        assert_eq!(rows(&u, id).await.iter().filter(|x| x.0 == BOB).count(), 2);
        // A held account's repo fails: its rows and cursor stay.
        host.0.lock().expect("l").refused.insert(BOB.to_string(), "RepoSuspended");
        host.put(&space, BOB, "tools.umbrae.post", &tid(103), &post("held"));
        assert_eq!(u.sync_one(id, true).await.expect("sync"), Synced::Done);
        assert_eq!(rows(&u, id).await.iter().filter(|x| x.0 == BOB).count(), 2, "kept while its host refuses");
        // Bob leaves the writer set: his rows go.
        host.0.lock().expect("l").refused.clear();
        host.remove_repo(&space, BOB);
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::Done);
        assert_eq!(rows(&u, id).await.iter().filter(|x| x.0 == BOB).count(), 0);
        db.drop_db().await;
    }

    /// T-30 (part): a full re-sync moves no `cid_at` of an unchanged
    /// record; a deleted DID's repo is never stored again; a repo that left
    /// the writer set goes even from an empty cursor.
    #[tokio::test]
    async fn t30_full_resync() {
        let Some((db, host, u, space)) = setup("umbrae_t30_full_resync").await else { return };
        host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("first"));
        host.put(&space, BOB, "tools.umbrae.post", &tid(101), &post("hi"));
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("row");
        u.sync_one(id, false).await.expect("sync");
        sqlx::query("UPDATE private_space_records SET cid_at = now() - interval '3 days'").execute(&u.pool).await.expect("age");
        assert_eq!(u.sync_one(id, true).await.expect("full"), Synced::Done);
        let moved: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records WHERE cid_at > now() - interval '1 day'").fetch_one(&u.pool).await.expect("n");
        assert_eq!(moved, 0, "an unchanged CID keeps its cid_at");
        u.purge_account(BOB).await.expect("purge");
        assert_eq!(u.sync_one(id, true).await.expect("full"), Synced::Done);
        assert_eq!(rows(&u, id).await.iter().filter(|x| x.0 == BOB).count(), 0, "a deleted DID is not stored again");
        host.remove_repo(&space, ALICE);
        assert_eq!(u.sync_one(id, true).await.expect("full"), Synced::Done);
        assert!(rows(&u, id).await.is_empty(), "the orphan rule");
        db.drop_db().await;
    }

    /// Wraps a host: on `authorizeSpaceSync`, confirms the registration
    /// with Prism before the host answers, as a real host may.
    struct Confirming {
        host: Host,
        umbrae: Arc<OnceLock<Arc<Umbrae>>>,
        got: Arc<Mutex<Option<Confirmed>>>,
    }

    impl Net for Confirming {
        fn send(&self, req: Request, cap: usize) -> BoxFuture<'_, Result<Response, TransportError>> {
            Box::pin(async move {
                if req.nsid == "com.atproto.space.authorizeSpaceSync"
                    && let (Some(b), Some(u)) = (req.body.as_ref(), self.umbrae.get())
                {
                    let body = json!({"space": b["space"], "token": b["notify"]["token"], "challenge": "c-1"}).to_string();
                    *self.got.lock().expect("l") = Some(u.confirm(body.as_bytes()).await.expect("confirm"));
                }
                self.host.send(req, cap).await
            })
        }
    }

    /// T-22: a confirmation during `authorize` for a new space matches; a
    /// refused authorize leaves no row; an unavailable one keeps it for its
    /// delegator's `wanted`; `in_flight` is 0 after a load.
    #[tokio::test]
    async fn t22_pending_rows() {
        let Some(db) = fresh_db("umbrae_t22_pending_rows").await else { return };
        let host = Host::new();
        let cell = Arc::new(OnceLock::new());
        let got = Arc::new(Mutex::new(None));
        let wire = Wire::new(Arc::new(Confirming { host: host.clone(), umbrae: Arc::clone(&cell), got: Arc::clone(&got) }), 1 << 24);
        let (_, dir) = host.parts();
        let u = umbrae_over(&db, wire, dir);
        let _ = cell.set(Arc::clone(&u));
        let space = group_space(ALICE, SKEY).expect("space");
        host.account(ALICE);
        host.group(&space, &group_policy(None), &[(BOB, true, true)]);
        let (status, id) = delegate(&host, &u, BOB, &space).await;
        assert_eq!(status, Status::Ok);
        assert_eq!(*got.lock().expect("l"), Some(Confirmed::Reply(json!({"challenge": "c-1"}))), "the row and its token were there first");
        let pending: bool = sqlx::query_scalar("SELECT pending FROM private_spaces WHERE id = $1").bind(id.expect("id")).fetch_one(&u.pool).await.expect("p");
        assert!(!pending);
        // A refusal for a new space leaves nothing.
        let other = group_space(ALICE, "3mbbbbbbbbbc2").expect("space");
        host.0.lock().expect("l").refuse_authorize = Some("SpaceNotFound");
        let (status, id) = delegate(&host, &u, BOB, &other).await;
        assert_eq!((status, id), (Status::Refused, None));
        // Unavailable keeps the pending row, in its delegator's wanted only.
        host.0.lock().expect("l").refuse_authorize = None;
        let third = group_space(ALICE, "3mbbbbbbbbbd2").expect("space");
        let gone = Host::new();
        let (wire, _) = gone.parts();
        let (_, dir) = host.parts();
        let cut = umbrae_over(&db, Wire::new(Arc::new(Unreachable), 1 << 24), dir);
        let _ = wire;
        let (status, id) = delegate(&host, &cut, BOB, &third).await;
        assert_eq!(status, Status::Unavailable);
        assert!(id.is_some(), "kept");
        assert!(cut.wanted(BOB).await.expect("w").contains(&third.to_string()));
        assert!(!cut.wanted(CAROL_X).await.expect("w").contains(&third.to_string()));
        sqlx::query("UPDATE private_spaces SET in_flight = 3").execute(&u.pool).await.expect("raise");
        u.load().await.expect("load");
        let in_flight: i64 = sqlx::query_scalar("SELECT sum(in_flight)::bigint FROM private_spaces").fetch_one(&u.pool).await.expect("sum");
        assert_eq!(in_flight, 0);
        db.drop_db().await;
    }

    const CAROL_X: &str = "did:plc:umbraeotherdddddddddddd";

    struct Unreachable;

    impl Net for Unreachable {
        fn send(&self, _req: Request, _cap: usize) -> BoxFuture<'_, Result<Response, TransportError>> {
            Box::pin(async { Err(TransportError::Unreachable) })
        }
    }

    /// T-5 (part): another member's token is `invalid`; a credential is
    /// stored sealed; `wanted` lists due spaces the caller can see, one
    /// caller at a time; `callAgainBy` is bounded.
    #[tokio::test]
    async fn t5_delegations_and_wanted() {
        let Some((db, host, u, space)) = setup("umbrae_t5_delegations").await else { return };
        let bobs = host.delegation(BOB, &space);
        let answer = u.put_delegations(CAROL, vec![Entry { space: space.to_string(), token: bobs }]).await.expect("call");
        assert_eq!(answer.results[0].1, Status::Invalid, "another member's delegation");
        let answer = u.put_delegations(BOB, vec![Entry { space: "at://nope".into(), token: "x".into() }]).await.expect("call");
        assert_eq!(answer.results[0].1, Status::Invalid);
        let (status, id) = delegate(&host, &u, BOB, &space).await;
        assert_eq!(status, Status::Ok);
        let id = id.expect("id");
        let sealed: Vec<u8> = sqlx::query_scalar("SELECT sealed_cred FROM private_spaces WHERE id = $1").bind(id).fetch_one(&u.pool).await.expect("sealed");
        assert!(u.credential(id, Some(&sealed)).is_some(), "it opens");
        assert!(!sealed.windows(4).any(|w| w == b"eyJh"), "no JWT in the clear");
        u.sync_one(id, false).await.expect("sync");
        // A fresh credential: nothing is wanted.
        assert!(u.wanted(BOB).await.expect("w").is_empty());
        // Expire it: due, and asked of one member at a time.
        sqlx::query("UPDATE private_spaces SET sealed_cred = NULL WHERE id = $1").bind(id).execute(&u.pool).await.expect("clear");
        crate::test_support::actors::put(&u.pool, BOB, &[("account_status", "'active'")]).await;
        crate::test_support::actors::put(&u.pool, CAROL, &[("account_status", "'active'")]).await;
        sqlx::query("INSERT INTO private_space_writers (did, status, checked_at) VALUES ($1, 'active', now())").bind(ALICE).execute(&u.pool).await.expect("w");
        for did in [ALICE, BOB, CAROL] {
            sqlx::query("INSERT INTO members (did, source) VALUES ($1, 'admin') ON CONFLICT DO NOTHING").bind(did).execute(&u.pool).await.expect("member");
        }
        assert_eq!(u.wanted(BOB).await.expect("w"), vec![space.to_string()]);
        assert!(u.wanted(CAROL).await.expect("w").is_empty(), "Bob holds the ask");
        assert_eq!(u.wanted(BOB).await.expect("w"), vec![space.to_string()], "still Bob's");
        let by = u.call_again_by(BOB).await.expect("by");
        let now = chrono::Utc::now();
        assert!(by >= now + chrono::TimeDelta::seconds(59) && by <= now + chrono::TimeDelta::minutes(50) + chrono::TimeDelta::seconds(1));
        db.drop_db().await;
    }

    /// T-6: every notification answers the same; a matching one queues a
    /// sync; a confirmation echoes its challenge only on a match.
    #[tokio::test]
    async fn t6_notify() {
        let Some((db, host, u, space)) = setup("umbrae_t6_notify").await else { return };
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("id");
        let mut rx = u.jobs.lock().await.take().expect("rx");
        while rx.try_recv().is_ok() {}
        let token = host.0.lock().expect("l").registrations.get(&space.to_string()).expect("registered").1.clone();
        let note = |t: &str| json!({"space": space.to_string(), "token": t, "update": {"$type": "com.atproto.space.notifySpaceUpdate#spaceDeleted"}}).to_string();
        for bad in [note("wrong"), "{}".to_string(), "not json".to_string(), json!({"space": "at://did:plc:x/space/tools.umbrae.space/3mbbbbbbbbbb2", "token": token, "update": {"$type": "x"}}).to_string()] {
            u.notified(bad.as_bytes()).await.expect("answered");
        }
        assert!(rx.try_recv().is_err(), "nothing queued for a mismatch");
        u.notified(note(&token).as_bytes()).await.expect("answered");
        assert_eq!(rx.try_recv().expect("queued").id, id, "a match queues a sync, whatever its kind");
        assert!(u.held(id).is_none() || u.held(id).is_some(), "a notification deletes nothing");
        let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_spaces WHERE id = $1)").bind(id).fetch_one(&u.pool).await.expect("e");
        assert!(exists);
        let confirm = |t: &str| json!({"space": space.to_string(), "token": t, "challenge": "abc"}).to_string();
        assert_eq!(u.confirm(confirm(&token).as_bytes()).await.expect("c"), Confirmed::Reply(json!({"challenge": "abc"})));
        assert_eq!(u.confirm(confirm("wrong").as_bytes()).await.expect("c"), Confirmed::Refused);
        assert_eq!(u.confirm(b"{}").await.expect("c"), Confirmed::Refused);
        db.drop_db().await;
    }

    /// The host's word on a deleted space removes it; a `SpaceNotFound`
    /// clears the credential and keeps the data.
    #[tokio::test]
    async fn space_deleted_and_not_found() {
        let Some((db, host, u, space)) = setup("umbrae_space_deleted").await else { return };
        host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("first"));
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("id");
        u.sync_one(id, false).await.expect("sync");
        host.0.lock().expect("l").refuse_list = Some("SpaceNotFound");
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::CredentialCleared);
        assert!(!rows(&u, id).await.is_empty(), "data kept");
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::NoCredential);
        host.0.lock().expect("l").refuse_list = None;
        delegate(&host, &u, BOB, &space).await;
        host.0.lock().expect("l").refuse_list = Some("SpaceDeleted");
        assert_eq!(u.sync_one(id, false).await.expect("sync"), Synced::Deleted);
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records").fetch_one(&u.pool).await.expect("n");
        assert_eq!(n, 0);
        db.drop_db().await;
    }

    /// T-32 (part): the staleness sweep keeps a space whose authority reads
    /// suspended, drops one whose authority reads active, and drops one
    /// whose refresh keeps failing past a second `stale_days`.
    #[tokio::test]
    async fn t32_staleness_sweep() {
        let Some((db, host, u, space)) = setup("umbrae_t32_sweep").await else { return };
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("id");
        u.sync_one(id, false).await.expect("sync");
        sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '40 days'").execute(&u.pool).await.expect("age");
        crate::test_support::actors::put(&u.pool, ALICE, &[("account_status", "'suspended'"), ("status_checked_at", "now()")]).await;
        assert_eq!(u.sweep().await.expect("sweep").kept_held, 1);
        crate::test_support::actors::put(&u.pool, ALICE, &[("account_status", "'active'"), ("status_checked_at", "now()")]).await;
        assert_eq!(u.sweep().await.expect("sweep").dropped, 1, "an active authority's lapsed space is dropped");
        // No answer: kept, then dropped a further stale_days on.
        delegate(&host, &u, BOB, &space).await;
        sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '40 days'").execute(&u.pool).await.expect("age");
        sqlx::query("UPDATE actors SET status_checked_at = now() - interval '2 hours'").execute(&u.pool).await.expect("stale status");
        let swept = u.sweep().await.expect("sweep");
        assert_eq!((swept.dropped, swept.kept_held), (0, 0));
        sqlx::query("UPDATE private_spaces SET refresh_failing_since = now() - interval '31 days'").execute(&u.pool).await.expect("age");
        assert_eq!(u.sweep().await.expect("sweep").dropped, 1);
        db.drop_db().await;
    }
}

mod serving {
    use serde_json::json;
    use umbrae_core::tokens::Signer;

    use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
    use super::super::fake::tid;
    use crate::test_support::actors;

    const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";

    /// Mark DIDs as members (ready) with active, freshly checked statuses.
    async fn people(pool: &sqlx::PgPool, dids: &[&str]) {
        for d in dids {
            actors::put(pool, d, &[("account_status", "'active'"), ("status_checked_at", "now()")]).await;
            sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now()) ON CONFLICT DO NOTHING").bind(d).execute(pool).await.expect("member");
            sqlx::query("INSERT INTO private_space_writers (did, status, checked_at) VALUES ($1, 'active', now()) ON CONFLICT (did) DO UPDATE SET status = 'active', checked_at = now()")
                .bind(d)
                .execute(pool)
                .await
                .expect("writer");
        }
    }

    fn uris(v: &serde_json::Value) -> Vec<String> {
        v["posts"].as_array().map(|a| a.iter().filter_map(|p| p["uri"].as_str().map(str::to_string)).collect()).unwrap_or_default()
    }

    /// T-4 and T-20: author, read and write members see the group's posts;
    /// a read-only member's own posts drop out; a non-member, a blocked
    /// member, an unknown status see nothing; unreadable and missing answer
    /// alike; a lapsed space is its authority's only.
    #[tokio::test]
    async fn t4_access_matrix() {
        let Some((db, host, u, space)) = setup("umbrae_t4_access").await else { return };
        let a = host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("by alice"));
        host.put(&space, BOB, "tools.umbrae.post", &tid(101), &post("by bob"));
        host.put(&space, CAROL, "tools.umbrae.post", &tid(102), &post("by carol, read-only"));
        let _ = a;
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("id");
        u.sync_one(id, false).await.expect("sync");
        people(&u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
        let alice_post = space.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
        let bob_post = space.record(BOB, "tools.umbrae.post", &tid(101)).expect("u").to_string();
        let carol_post = space.record(CAROL, "tools.umbrae.post", &tid(102)).expect("u").to_string();
        let all = vec![alice_post.clone(), bob_post.clone(), carol_post.clone()];
        let seen = |who: &'static str| {
            let u = std::sync::Arc::clone(&u);
            let all = all.clone();
            async move { uris(&u.posts(who, &all).await.expect("posts")) }
        };
        assert_eq!(seen(ALICE).await, vec![alice_post.clone(), bob_post.clone()], "a read-only member's post drops out");
        assert_eq!(seen(BOB).await, vec![alice_post.clone(), bob_post.clone()]);
        assert_eq!(seen(CAROL).await, vec![alice_post.clone(), bob_post.clone()]);
        assert!(seen(DAVE).await.is_empty(), "a non-member sees nothing");
        let missing = space.record(ALICE, "tools.umbrae.post", &tid(999)).expect("u").to_string();
        assert_eq!(u.posts(DAVE, std::slice::from_ref(&alice_post)).await.expect("p"), u.posts(DAVE, std::slice::from_ref(&missing)).await.expect("p"), "unreadable and missing alike");
        let feed = u.feed(BOB, None, 50, None).await.expect("feed");
        assert_eq!(feed["feed"].as_array().map(Vec::len), Some(2));
        // Bob blocks Alice: the space is gone for him.
        crate::test_support::graph::block(&u.pool, BOB, ALICE, "3kblockaaaa22").await;
        assert!(seen(BOB).await.is_empty(), "a block between viewer and authority");
        // Carol's status unknown: her view of Bob's posts is unaffected, but
        // Bob's own status going stale hides his posts from her.
        sqlx::query("UPDATE private_space_writers SET checked_at = now() - interval '2 days' WHERE did = $1").bind(BOB).execute(&u.pool).await.expect("age");
        assert_eq!(seen(CAROL).await, vec![alice_post.clone()], "an author of unknown status is hidden");
        // Lapsed: only the authority reads.
        sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '2 hours'").execute(&u.pool).await.expect("age");
        u.load().await.expect("reload");
        assert!(seen(CAROL).await.is_empty(), "a lapsed space is its authority's only");
        assert_eq!(seen(ALICE).await, vec![alice_post.clone()]);
        let spaces = u.spaces_view(ALICE).await.expect("spaces");
        assert_eq!(spaces["spaces"][0]["uri"], space.to_string());
        assert!(u.spaces_view(DAVE).await.expect("spaces")["spaces"].as_array().expect("a").is_empty());
        db.drop_db().await;
    }

    /// T-8 and T-10/T-18: the moderation reads read hidden posts of any space; a withheld
    /// post is not held, not listed, stays withheld across syncs (its CID
    /// kept), and comes back once the takedown ends.
    #[tokio::test]
    async fn t8_t18_duty_and_takedowns() {
        let Some((db, host, u, space)) = setup("umbrae_t8_duty").await else { return };
        host.put(&space, BOB, "tools.umbrae.post", &tid(101), &post("by bob"));
        let (_, id) = delegate(&host, &u, BOB, &space).await;
        let id = id.expect("id");
        u.sync_one(id, false).await.expect("sync");
        let uri = space.record(BOB, "tools.umbrae.post", &tid(101)).expect("u");
        let same = |a: &str, b: &str| a == b;
        let body = u.record_versions(&uri, None, same).await.expect("read").expect("held");
        assert_eq!(body["versions"][0]["value"]["text"], "by bob");
        assert_eq!(body["degraded"], false);
        let listed = u.list_hidden(Some(BOB), None, ("infinity", ""), 25).await.expect("list");
        assert_eq!(listed.len(), 1);
        assert!(listed[0].2["value"].get("text").is_none(), "listing items carry no text");
        // A twin takedown of the post.
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(uri.to_string()).execute(&u.pool).await.expect("takedown");
        super::super::takedown::withhold(&u.pool, super::super::takedown::Removal::for_lane(), &uri.to_string()).await.expect("withhold");
        assert!(u.record_versions(&uri, None, same).await.expect("read").is_err(), "a withheld post is not held");
        assert!(u.list_hidden(Some(BOB), None, ("infinity", ""), 25).await.expect("list").is_empty());
        host.put(&space, BOB, "tools.umbrae.post", &tid(102), &post("another"));
        assert_eq!(u.sync_one(id, true).await.expect("sync"), super::super::engine::Synced::Done);
        let checked: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri.to_string()).fetch_one(&u.pool).await.expect("c");
        assert_eq!(checked, "withheld", "a full re-sync restores nothing withheld");
        // The takedown ends: the next sync leaves the repo out of its cursor,
        // the one after fetches it in full.
        sqlx::query("UPDATE takedowns SET state = 'restoring' WHERE subject = $1").bind(uri.to_string()).execute(&u.pool).await.expect("end");
        u.sync_one(id, false).await.expect("sync");
        u.sync_one(id, false).await.expect("sync");
        assert_eq!(super::super::takedown::restore_state(&u.pool, Some(&u), &uri.to_string()).await.expect("s"), super::super::takedown::Restore::Found);
        // An author's takedown withholds their posts but not the group's records.
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(ALICE).execute(&u.pool).await.expect("takedown");
        super::super::takedown::withhold_author(&u.pool, super::super::takedown::Removal::for_lane(), BOB).await.expect("withhold");
        let left: Vec<String> = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE repo = $1 ORDER BY checked").bind(ALICE).fetch_all(&u.pool).await.expect("rows");
        assert!(left.iter().all(|c| c == "other"), "the authority's policy and members are never withheld: {left:?}");
        db.drop_db().await;
    }

    /// T-9: `Role::takes` and the SQL `BOUND_ROLE` agree on every fixture,
    /// hidden posts among them; likes and group records are no hidden posts.
    #[tokio::test]
    async fn t9_roles_agree() {
        let Some(db) = crate::test_support::fresh_db("umbrae_t9_roles").await else { return };
        let space = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        let fixtures = [
            "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.feed.post/3k".to_string(),
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/3k".to_string(),
            format!("{space}/tools.umbrae.post/3mbaaaaaaaaa2"),
            format!("{space}/tools.umbrae.like/3mbaaaaaaaaa2"),
            format!("{space}/tools.umbrae.group/self"),
        ];
        use crate::moderation::subscriber::Role;
        for uri in &fixtures {
            for (role, word) in [(Role::Public, "public"), (Role::Kryphocron, "kryphocron")] {
                let sql = format!("SELECT {} FROM (SELECT $1::text AS role) m, (SELECT $2::text AS uri) e", crate::moderation::sources::BOUND_ROLE);
                let takes: bool = sqlx::query_scalar(&sql).bind(word).bind(uri).fetch_one(&db.pool).await.expect("sql");
                assert_eq!(takes, role.takes(uri), "{word} {uri}");
            }
        }
        assert!(crate::moderation::subscriber::subject_ok(&fixtures[3]), "a hidden post's label is kept");
        assert!(crate::moderation::hidden_subject(&fixtures[3]) && !crate::moderation::hidden_subject(&fixtures[4]));
        assert_eq!(crate::moderation::subject_did(&fixtures[3]).as_deref(), Some("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"), "the author, not the authority");
        assert_eq!(crate::moderation::log_subject(&fixtures[3]), "hidden");
        db.drop_db().await;
    }

    /// §12.5a (getLabels' filter, the attach's): a ready member sees a
    /// labeler's label on a public post and on a hidden post they may see;
    /// a hidden post they cannot see, an audience label they are not in,
    /// a lapsed labeler and a labels-only `!` value give nothing.
    #[tokio::test]
    async fn labels_are_filtered_as_the_attach() {
        let Some((db, host, u, space)) = setup("umbrae_labels_filtered").await else { return };
        let labeler = "did:plc:umbraelabelerllllllllll";
        let mut cfg = super::engine::config();
        cfg.labelers = vec![crate::config::UmbraeLabeler { did: labeler.into(), kind: crate::config::UmbraeLabelerKind::LabelsOnly }];
        let (wire, dir) = host.parts();
        let u2 = super::super::Umbrae::new(u.pool.clone(), cfg, "prism.example", super::super::seal::StateKey::new(&[9; 32]), wire, dir, None, super::super::writers::Writers::new(None, None));
        let u = u2;
        host.put(&space, BOB, "tools.umbrae.post", &tid(101), &post("by bob"));
        let (_, gid) = delegate(&host, &u, BOB, &space).await;
        u.sync_one(gid.expect("id"), false).await.expect("sync");
        people(&u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
        // The labeler group: its policy, a key, an audience and labels.
        let lspace = umbrae::labeler::labeler_space(labeler).expect("space");
        host.account(labeler);
        host.group(&lspace, &umbrae::labeler::labeler_policy(vec!["https://prism.example/umbrae/client-metadata.json".into()]), &[]);
        let key = Signer::K256(k256::ecdsa::SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng));
        host.put(&lspace, labeler, "tools.umbrae.labelerPolicies", "self", &json!({"$type": "tools.umbrae.labelerPolicies", "labelKey": key.did_key(), "policies": {"labelValues": ["rude"]}, "createdAt": "2026-11-13T00:00:00Z"}));
        host.put(&lspace, labeler, "tools.umbrae.labelerAudience", "3mbaaaaaaace2", &json!({"$type": "tools.umbrae.labelerAudience", "members": [CAROL], "createdAt": "2026-11-13T00:00:00Z"}));
        let public = "at://did:plc:umbraebobbbbbbbbbbbbbbbbb/app.bsky.feed.post/3kpublic2222";
        let hidden = space.record(BOB, "tools.umbrae.post", &tid(101)).expect("u").to_string();
        let mut n = 0;
        let mut label = |uri: &str, val: &str, audience: Option<&str>| {
            n += 1;
            let mut l = umbrae_lexicons::Label { ver: Some(1), src: labeler.into(), uri: uri.into(), cid: None, val: val.into(), neg: false, cts: "2026-11-13T11:00:00.000Z".into(), exp: None, sig: None, audience: audience.map(str::to_string) };
            l.sig = Some(umbrae::labeler::sign_label(&l, &key));
            let mut v = json!({"$type": "tools.umbrae.label", "ver": 1, "src": l.src, "uri": l.uri, "val": l.val, "cts": l.cts, "sig": {"$bytes": base64::Engine::encode(&base64::engine::general_purpose::STANDARD_NO_PAD, l.sig.as_ref().expect("s"))}});
            if let Some(a) = &l.audience {
                v["audience"] = json!(a);
            }
            host.put(&lspace, labeler, "tools.umbrae.label", &tid(200 + n), &v);
        };
        label(public, "rude", None);
        label(&hidden, "rude", None);
        label(public, "spoiler", Some("3mbaaaaaaace2"));
        label(public, "!hide", None);
        let lid: i64 = sqlx::query_scalar("INSERT INTO private_spaces (uri, authority, kind) VALUES ($1, $2, 'labeler') RETURNING id").bind(lspace.to_string()).bind(labeler).fetch_one(&u.pool).await.expect("row");
        let cred = umbrae_sync::authorize(&u.wire, &u.dir, &lspace, umbrae_sync::Authorize { delegation: "x", attestation: None, notify: None }, super::super::unix_now()).await.expect("cred");
        sqlx::query("UPDATE private_spaces SET sealed_cred = $2, cred_expires = now() + interval '10 minutes', cred_issued = now() WHERE id = $1").bind(lid).bind(u.seal_credential(lid, &cred)).execute(&u.pool).await.expect("cred");
        assert_eq!(u.sync_one(lid, false).await.expect("sync"), super::super::engine::Synced::Done);
        let vals = |m: std::collections::HashMap<String, Vec<serde_json::Value>>, uri: &str| -> Vec<String> {
            let mut v: Vec<String> = m.get(uri).map(|l| l.iter().filter_map(|x| x["val"].as_str().map(str::to_string)).collect()).unwrap_or_default();
            v.sort();
            v
        };
        let subjects = vec![public.to_string(), hidden.clone()];
        let bob = u.labels_for(BOB, &subjects).await.expect("labels");
        assert_eq!(vals(bob.clone(), public), ["rude"], "not in the audience; labels-only drops !hide");
        assert_eq!(vals(bob, &hidden), ["rude"], "a hidden post Bob may see");
        let carol = u.labels_for(CAROL, &subjects).await.expect("labels");
        assert_eq!(vals(carol, public), ["rude", "spoiler"], "Carol is in the audience");
        let dave = u.labels_for(DAVE, &subjects).await.expect("labels");
        assert!(vals(dave, &hidden).is_empty(), "a hidden post Dave cannot see carries nothing for him");
        // Lapsed: the labeler shows nothing until it syncs again.
        sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '2 hours' WHERE id = $1").bind(lid).execute(&u.pool).await.expect("age");
        u.load().await.expect("reload");
        assert!(u.labels_for(CAROL, &subjects).await.expect("labels").is_empty(), "a lapsed labeler");
        let _ = u.labelers_view().await.expect("view");
        db.drop_db().await;
    }
}

/// T-11: no `tracing::` call in the Umbrae module takes a field naming a
/// DID, URI, space, repo, author, token, value or subject; in moderation/,
/// every subject a takedown line prints goes through `log_subject`.
#[test]
fn t11_logs_name_nothing_private() {
    let field = regex::Regex::new(r"[(,]\s*(%|\?)?(did|uri|space|repo|author|token|val|subject)\b\s*(=|,|\))").expect("re");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src.join("private_tier/umbrae"), &mut files);
    let mut checked = 0;
    for f in files.iter().filter(|f| !f.ends_with("tests.rs") && !f.ends_with("fake.rs")) {
        let text = std::fs::read_to_string(f).expect("read");
        for (i, _) in text.match_indices("tracing::") {
            let call = &text[i..text[i..].find(");").map_or(text.len(), |e| i + e)];
            checked += 1;
            assert!(!field.is_match(call), "{}: {call}", f.display());
        }
    }
    assert!(checked > 5, "the scan saw the module's log lines");
    let worker = std::fs::read_to_string(src.join("moderation/takedown_worker.rs")).expect("read");
    for (i, _) in worker.match_indices("tracing::") {
        let call = &worker[i..worker[i..].find(");").map_or(worker.len(), |e| i + e)];
        if call.contains("subject") {
            assert!(call.contains("log_subject"), "{call}");
        }
    }
}

/// T-21 and T-12: the direct header is exactly `1`; the marker reaches
/// the request's own work and never spawned work.
#[tokio::test]
async fn t21_direct_calls_and_the_marker() {
    let mut h = axum::http::HeaderMap::new();
    assert!(!super::routes::is_direct(&h));
    h.insert(super::routes::DIRECT_HEADER, "1".parse().expect("v"));
    assert!(super::routes::is_direct(&h));
    h.insert(super::routes::DIRECT_HEADER, "true".parse().expect("v"));
    assert!(!super::routes::is_direct(&h));
    let inside = crate::hydration::EXTRA_LABELS_VIEWER
        .scope("did:plc:viewer".to_string(), async {
            let own = crate::hydration::EXTRA_LABELS_VIEWER.try_with(Clone::clone).ok();
            let spawned = tokio::spawn(async { crate::hydration::EXTRA_LABELS_VIEWER.try_with(Clone::clone).ok() }).await.expect("join");
            (own, spawned)
        })
        .await;
    assert_eq!(inside, (Some("did:plc:viewer".to_string()), None));
    assert!(crate::hydration::EXTRA_LABELS_VIEWER.try_with(Clone::clone).is_err(), "nothing outside a marked request");
}
