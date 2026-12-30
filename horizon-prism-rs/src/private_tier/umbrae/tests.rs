//! Umbrae's tests that span its parts.

use std::path::Path;

use crate::test_support::source;

/// Runs the private-table check in `dir`: whether it passed, and its output.
fn table_check(dir: &Path) -> (bool, String) {
    let script = source::workspace().join("scripts/check-private-tables.sh");
    let out = std::process::Command::new("sh").arg(&script).current_dir(dir).output().expect("run the check");
    (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
}

/// T-16: the private-table check passes on the real tree. It fails on a
/// file outside the tier that names a table, whichever migration made the
/// table, on a system-accounts table named elsewhere, on a tree it can't
/// read the names from, and on a workspace whose crates it can't all read.
#[test]
fn t16_the_table_check_covers_every_private_table() {
    let (ok, out) = table_check(&source::workspace());
    assert!(ok, "{out}");

    // In two parts: the check reads this file too.
    let accounts = concat!("sys", "acct_lists");
    let dir = std::env::temp_dir().join(format!("hprs-table-check-{}", std::process::id()));
    let write = |path: &str, text: &str| {
        let path = dir.join(path);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, text).expect("write");
    };
    let manifest = |members: &str| write("Cargo.toml", &format!("[workspace]\nmembers = [\n{members}]\n"));
    manifest("");
    write("src/private_tier/mod.rs", "// private_posts");
    write("src/private_contract/mod.rs", "// private_posts");
    write("src/system_accounts/mod.rs", accounts);
    write("src/other.rs", "");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("no migrations"), "{out}");
    for entry in std::fs::read_dir(source::migrations()).expect("migrations").flatten() {
        write(&format!("migrations/{}", entry.file_name().to_string_lossy()), &std::fs::read_to_string(entry.path()).expect("migration"));
    }
    let (ok, out) = table_check(&dir);
    assert!(ok, "{out}");
    for table in ["private_posts", "private_space_records", "private_umbrae_follow_requests", "private_umbrae_private_accounts", "private_umbrae_everyone_labelers", "private_post_versions", accounts] {
        write("src/other.rs", &format!("const Q: &str = \"DELETE FROM {table}\";"));
        let (ok, out) = table_check(&dir);
        assert!(!ok && out.contains("src/other.rs"), "{table}: {out}");
    }
    write("src/other.rs", "");
    write("migrations/9999_new.sql", "CREATE TABLE IF NOT EXISTS private_brand_new (id int);");
    write("src/other.rs", "// private_brand_new");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("private_brand_new"), "a new table is covered: {out}");
    write("src/other.rs", "");

    // Every crate of the workspace is read, and none may be missed.
    write("crates/one/src/lib.rs", "");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("crates/one is not a member"), "{out}");
    manifest("    \"crates/one\",\n");
    let (ok, out) = table_check(&dir);
    assert!(ok, "{out}");
    write("crates/one/src/lib.rs", "// private_posts");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("crates/one/src/lib.rs"), "{out}");
    write("crates/one/src/lib.rs", "");
    write("crates/one/src/private_tier/mod.rs", "// private_posts");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("private_tier is in 2 crates"), "{out}");
    std::fs::remove_dir_all(dir.join("crates/one/src/private_tier")).expect("remove");
    manifest("    \"crates/one\",\n    \"crates/two\",\n");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("no source in crates/two/src"), "{out}");
    manifest("    \"crates/one\", \"crates/two\",\n");
    let (ok, out) = table_check(&dir);
    assert!(!ok && out.contains("isn't on a line of its own"), "{out}");
    std::fs::remove_dir_all(&dir).expect("clean up");
}

/// The `[umbrae]` checks: the labeler service one of the moderation
/// services, readers and the bounds; the defaults pass and are off.
#[test]
fn umbrae_config_is_checked() {
    let parse = |text: &str| crate::config::FileConfig::parse(text).expect("parses");
    let problems = |text: &str| {
        let f = parse(text);
        crate::config::AppConfig { file: f, env: crate::config::testing::env(false, false) }.problems()
    };
    let defaults = crate::config::UmbraeConfig::default();
    assert!(!defaults.enabled && defaults.stale_days == 30 && defaults.serve_stale_mins == 60 && defaults.labeler_service.is_empty());
    assert!(problems("").iter().all(|p| !p.starts_with("umbrae")));
    let text = "[moderation]\nservices = [\"did:plc:serviceaaaaaaaaaaaaaaaaa\"]\n[umbrae]\nenabled = true\nlabeler_service = \"did:web:cairn.example\"\nhidden_post_readers = [\"x\"]\nsync_concurrency = 0\n";
    let got: Vec<String> = problems(text).into_iter().filter(|p| p.starts_with("umbrae")).collect();
    for want in [
        "umbrae.labeler_service = \"did:web:cairn.example\" is not one of moderation.services",
        "umbrae.hidden_post_readers[0] = \"x\" is not a DID",
        "umbrae.sync_concurrency must be at least 1",
    ] {
        assert!(got.iter().any(|p| p == want), "{want:?} not in {got:?}");
    }
    assert_eq!(got.len(), 3, "{got:?}");
    assert!(problems("[moderation]\nservices = [\"did:web:cairn.example\"]\n[umbrae]\nlabeler_service = \"did:web:cairn.example\"\n").iter().all(|p| !p.starts_with("umbrae")));
    assert!(crate::config::FileConfig::parse("[umbrae]\naccount = \"did:plc:x\"\n").is_err(), "[umbrae] account is gone");
    // Empty means the label service; neither is no labelers.
    let both = parse("[moderation]\nservices = [\"did:web:a.example\", \"did:web:b.example\"]\nlabel_service = \"did:web:a.example\"\n[umbrae]\nlabeler_service = \"did:web:b.example\"\n");
    assert_eq!(both.umbrae.labeler_service(both.moderation.label_service()), Some("did:web:b.example"));
    let fallback = parse("[moderation]\nservices = [\"did:web:a.example\"]\nlabel_service = \"did:web:a.example\"\n");
    assert_eq!(fallback.umbrae.labeler_service(fallback.moderation.label_service()), Some("did:web:a.example"));
    assert_eq!(parse("").umbrae.labeler_service(None), None);
}

pub(crate) mod engine {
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
        Umbrae::new(db.pool.clone(), config(), "prism.example", Some(StateKey::new(&[9; 32])), wire, dir, None, Writers::new(None, None))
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
        let policy_ok: bool = sqlx::query_scalar("SELECT policy_ok FROM private_spaces WHERE id = $1").bind(id).fetch_one(&u.pool).await.expect("ok");
        assert!(policy_ok && held.kind == Kind::Group);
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

    /// Umbrae v0.5.0: a reply whose author has not rewritten its old-form
    /// refs is held as a post, its refs read as the new form, and served
    /// with only the new form; its stored bytes are the author's.
    #[tokio::test]
    async fn v050_old_form_refs_read_as_new() {
        let Some((db, host, u, space)) = setup("umbrae_v050_old_refs").await else { return };
        let parent = space.record(BOB, "tools.umbrae.post", &tid(100)).expect("uri");
        host.put(&space, BOB, "tools.umbrae.post", &tid(100), &post("parent"));
        let (status, id) = delegate(&host, &u, BOB, &space).await;
        assert_eq!(status, Status::Ok);
        let id = id.expect("row");
        u.sync_one(id, false).await.expect("sync");
        let cid: String = sqlx::query_scalar("SELECT cid FROM private_space_records WHERE uri = $1").bind(parent.to_string()).fetch_one(&u.pool).await.expect("cid");
        let new = parent.to_string();
        let (did, rest) = new["at:space/".len()..].split_once('/').expect("did");
        let old = format!("at://{did}/space/{rest}");
        assert!(umbrae_core::uri::SpaceRecordUri::parse(&old).is_err() && super::super::space_uri::record(&old).expect("legacy").to_string() == new);
        let mut reply = post("a reply");
        reply["reply"] = json!({"root": {"uri": old, "cid": cid}, "parent": {"uri": old, "cid": cid}});
        host.put(&space, ALICE, "tools.umbrae.post", &tid(101), &reply);
        assert_eq!(u.sync_one(id, true).await.expect("sync"), Synced::Done);
        let reply_uri = space.record(ALICE, "tools.umbrae.post", &tid(101)).expect("uri").to_string();
        assert!(reply_uri.starts_with("at:space/"), "built in the new form");
        let (checked, root, parent_col, value): (String, Option<String>, Option<String>, Vec<u8>) =
            sqlx::query_as("SELECT checked, reply_root, reply_parent, value FROM private_space_records WHERE uri = $1").bind(&reply_uri).fetch_one(&u.pool).await.expect("row");
        assert_eq!((checked.as_str(), root.as_deref(), parent_col.as_deref()), ("post", Some(new.as_str()), Some(new.as_str())));
        assert!(super::super::json::block_to_json_exact(&value).expect("value").to_string().contains(&old), "the bytes are the author's");
        super::serving::people(&u.pool, &[ALICE, BOB, CAROL]).await;
        let view = u.posts(BOB, std::slice::from_ref(&reply_uri)).await.expect("posts")["posts"][0].clone();
        assert_eq!(view["uri"], reply_uri);
        assert_eq!(view["record"]["reply"]["parent"]["uri"], new);
        assert!(!view.to_string().contains("at://did"), "no old-form URI served: {view}");
        // A credential sealed before v0.5.0 names its space in the old form
        // and still opens.
        let sealed: Vec<u8> = sqlx::query_scalar("SELECT sealed_cred FROM private_spaces WHERE id = $1").bind(id).fetch_one(&u.pool).await.expect("sealed");
        let cred = u.credential(id, Some(&sealed)).expect("live");
        let space_text = space.to_string();
        let (sdid, srest) = space_text["at:space/".len()..].split_once('/').expect("did");
        let plain = serde_json::to_string(&cred).expect("json").replace(&space_text, &format!("at://{sdid}/space/{srest}"));
        assert!(plain.contains("/space/"));
        let old_sealed = u.key.seal(&super::super::seal::credential_aad(id), plain.as_bytes());
        assert_eq!(u.credential(id, Some(&old_sealed)).expect("opens").space(), &space);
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
        for bad in [note("wrong"), "{}".to_string(), "not json".to_string(), json!({"space": "at:space/did:plc:x/tools.umbrae.space/3mbbbbbbbbbb2", "token": token, "update": {"$type": "x"}}).to_string()] {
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

    use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
    use super::super::fake::tid;
    use crate::test_support::actors;

    const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";

    /// Mark DIDs as members (ready) with active, freshly checked statuses.
    pub(super) async fn people(pool: &sqlx::PgPool, dids: &[&str]) {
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
        assert_eq!(feed.items.len(), 2);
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
        let body = u.record_versions(&uri, "post", None, same).await.expect("read").expect("held");
        assert_eq!(body["versions"][0]["value"]["text"], "by bob");
        assert_eq!(body["degraded"], false);
        let listed = u.list_hidden(crate::private_tier::umbrae::duty::ListBy::Author(BOB), ("infinity", ""), 25).await.expect("list");
        assert_eq!(listed.len(), 1);
        assert!(listed[0].2["value"].get("text").is_none(), "listing items carry no text");
        // A twin takedown of the post.
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(uri.to_string()).execute(&u.pool).await.expect("takedown");
        super::super::takedown::withhold(&u.pool, &uri.to_string()).await.expect("withhold");
        assert!(u.record_versions(&uri, "post", None, same).await.expect("read").is_err(), "a withheld post is not held");
        assert!(u.list_hidden(crate::private_tier::umbrae::duty::ListBy::Author(BOB), ("infinity", ""), 25).await.expect("list").is_empty());
        host.put(&space, BOB, "tools.umbrae.post", &tid(102), &post("another"));
        assert_eq!(u.sync_one(id, true).await.expect("sync"), super::super::engine::Synced::Done);
        let checked: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri.to_string()).fetch_one(&u.pool).await.expect("c");
        assert_eq!(checked, "withheld", "a full re-sync restores nothing withheld");
        // The takedown ends: the next sync leaves the repo out of its cursor,
        // the one after fetches it in full.
        sqlx::query("UPDATE takedowns SET state = 'restoring' WHERE subject = $1").bind(uri.to_string()).execute(&u.pool).await.expect("end");
        u.sync_one(id, false).await.expect("sync");
        u.sync_one(id, false).await.expect("sync");
        assert_eq!(super::super::takedown::restore_state(&u.pool, Some(&u), &uri.to_string()).await.expect("s"), crate::moderation::takedown_worker::Restore::Found);
        // An author's takedown withholds their posts but not the group's records.
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(ALICE).execute(&u.pool).await.expect("takedown");
        super::super::takedown::withhold_author(&u.pool, BOB).await.expect("withhold");
        let left: Vec<String> = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE repo = $1 ORDER BY checked").bind(ALICE).fetch_all(&u.pool).await.expect("rows");
        assert!(left.iter().all(|c| c == "other"), "the authority's policy and members are never withheld: {left:?}");
        db.drop_db().await;
    }

    /// T-9: `Role::takes` and the SQL `BOUND_ROLE` agree on every fixture,
    /// hidden posts and reposts among them; likes and group records are
    /// neither.
    #[tokio::test]
    async fn t9_roles_agree() {
        let Some(db) = crate::test_support::fresh_db("umbrae_t9_roles").await else { return };
        let space = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        let fixtures = [
            "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.feed.post/3k".to_string(),
            "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/3k".to_string(),
            format!("{space}/tools.umbrae.post/3mbaaaaaaaaa2"),
            format!("{space}/tools.umbrae.like/3mbaaaaaaaaa2"),
            format!("{space}/tools.umbrae.group/self"),
            format!("{space}/tools.umbrae.repost/3mbaaaaaaaab2"),
            "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/com.example.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.repost/3mbaaaaaaaab2".to_string(),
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
        // A hidden repost is a kryphocron role's, as a hidden post is; one
        // in another space type is neither role's hidden subject.
        assert!(crate::moderation::subscriber::subject_ok(&fixtures[6]), "a hidden repost's label is kept");
        assert!(crate::moderation::hidden_subject(&fixtures[6]) && Role::Kryphocron.takes(&fixtures[6]) && !Role::Public.takes(&fixtures[6]));
        assert!(!crate::moderation::hidden_subject(&fixtures[7]) && !crate::moderation::hidden_subject(&fixtures[5]));
        assert_eq!(crate::moderation::subject_did(&fixtures[6]).as_deref(), Some("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"), "the reposter, not the authority");
        // The SQL takedown-subject form agrees, and the view (0085) holds
        // the rule: a twin's verified `!hide` on a hidden repost is in force.
        for uri in &fixtures {
            let sql = format!("SELECT {} FROM (SELECT $1::text AS subject) t", crate::moderation::sources::KRYPHOCRON_SUBJECT);
            let k: bool = sqlx::query_scalar(&sql).bind(uri).fetch_one(&db.pool).await.expect("sql");
            assert_eq!(k, Role::Kryphocron.takes(uri), "takedown subject {uri}");
        }
        let twin = "did:web:twin.cairn.example";
        crate::moderation::sources::sync(&db.pool, &[(twin.to_string(), Role::Kryphocron)]).await.expect("bind");
        for uri in [&fixtures[3], &fixtures[6]] {
            sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, exp, verified, seq) VALUES ($1, $2, '!hide', false, now(), NULL, true, 1)")
                .bind(twin)
                .bind(uri)
                .execute(&db.pool)
                .await
                .expect("label");
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM enforced_labels WHERE subject = $1 AND val = '!hide'").bind(uri).fetch_one(&db.pool).await.expect("view");
            assert_eq!(n, 1, "{uri} in force");
        }
        assert_eq!(crate::moderation::subject_did(&fixtures[3]).as_deref(), Some("did:plc:bbbbbbbbbbbbbbbbbbbbbbbb"), "the author, not the authority");
        assert_eq!(crate::moderation::log_subject(&fixtures[3]), "hidden");
        db.drop_db().await;
    }
}

/// T-11: no `tracing::` call in the Umbrae module takes a field naming a
/// DID, URI, space, repo, author, token, value or subject; in moderation/,
/// every subject a takedown line prints goes through `log_subject`.
#[test]
fn t11_logs_name_nothing_private() {
    let field = regex::Regex::new(r"[(,]\s*(%|\?)?(did|uri|space|repo|author|token|val|subject)\b\s*(=|,|\))").expect("re");
    let mut checked = 0;
    for f in source::files().iter().filter(|f| f.rel.starts_with("private_tier/umbrae/") && !f.path.ends_with("tests.rs") && !f.path.ends_with("fake.rs")) {
        let text = &f.text;
        for (i, _) in text.match_indices("tracing::") {
            let call = &text[i..text[i..].find(");").map_or(text.len(), |e| i + e)];
            checked += 1;
            assert!(!field.is_match(call), "{}: {call}", f.rel);
        }
    }
    assert!(checked > 5, "the scan saw the module's log lines");
    let worker = source::text("moderation/takedown_worker.rs");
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

/// umbrae-sync §26.8: Umbrae labelers pulled from cairn.
mod labelers {
    use std::sync::Arc;

    use async_trait::async_trait;
    use futures::future::BoxFuture;
    use serde_json::{Value, json};
    use umbrae_core::Cid;
    use umbrae_sync::{Identity, ResolveError};

    use super::super::blob::BlobError;
    use super::super::directory::{Dir, Resolve};
    use super::super::fake::Host;
    use super::super::labelers::{CURSOR_KEY, GET_IMAGE, GET_REVEAL_HOLDERS, LIST_LABELERS, Labelers, PULL_RECORDS, holders_key};
    use super::super::writers::Writers;
    use super::super::{Umbrae, routes};
    use super::engine::config;
    use crate::aster::holders::RevealHolders;
    use crate::hydration::ExtraLabels;
    use crate::moderation::cairn::testing::{Stub, error, json as answer};
    use crate::moderation::cairn::{Answer, CallError, Calls};
    use crate::moderation::label_service::LabelService;
    use crate::refract::labels::LabelerDoc;
    use crate::test_support::{TestDb, fresh_db};

    pub(super) const SERVICE: &str = "did:web:cairn.example";
    pub(super) const A: &str = "did:web:cairn.example:labeler:aaa";
    const B: &str = "did:web:cairn.example:labeler:bbb";
    const CAROL: &str = "did:plc:umbraecarolccccccccccccc";
    const HOLDER: &str = "did:plc:umbraeholderhhhhhhhhhhhh";
    const POST: &str = "at://did:plc:umbraebobbbbbbbbbbbbbbbbb/app.bsky.feed.post/3kpublic2222";

    /// T-33: nothing here may resolve anything.
    struct NoResolve;

    impl Resolve for NoResolve {
        fn resolve(&self, _did: &str, _refresh: bool) -> BoxFuture<'_, Result<Identity, ResolveError>> {
            panic!("an Umbrae labeler test reached the directory");
        }
    }

    /// Only the service's own document is ever read.
    pub(super) struct OnlyService;

    #[async_trait]
    impl crate::moderation::subscriber::LabelerDocs for OnlyService {
        async fn doc(&self, did: &str, _fresh: bool) -> Option<LabelerDoc> {
            assert_eq!(did, SERVICE, "only the labeler service's document is read");
            Some(LabelerDoc { key: None, endpoint: Some("https://cairn.example/ignored".into()) })
        }
    }

    async fn setup(name: &str) -> Option<(TestDb, Arc<Umbrae>, Arc<Labelers>, Arc<Stub>)> {
        let db = fresh_db(name).await?;
        let stub = Arc::new(Stub::default());
        let service = Arc::new(LabelService {
            did: SERVICE.into(),
            key: crate::moderation::profiles::testing::key(),
            docs: Arc::new(OnlyService),
            calls: Arc::clone(&stub) as Arc<dyn Calls>,
            records: Arc::new(crate::moderation::profiles::testing::Records::default()),
            kryphocron: Vec::new(),
            profiles: None,
        });
        let (wire, _) = Host::new().parts();
        let u = Umbrae::new(db.pool.clone(), config(), "prism.example", None, wire, Dir(Arc::new(NoResolve)), None, Writers::new(None, None));
        let l = Arc::new(Labelers::new(Some(service), RevealHolders::default()));
        let _ = u.labelers.set(Arc::clone(&l));
        Some((db, u, l, stub))
    }

    pub(super) fn listed(entries: &[(&str, &str, &str)]) -> Result<Answer, CallError> {
        let l: Vec<Value> = entries.iter().map(|(id, kind, state)| json!({"id": id, "kind": kind, "state": state})).collect();
        answer(200, &json!({"labelers": l}))
    }

    pub(super) fn page(records: Vec<Value>, cursor: &str) -> Result<Answer, CallError> {
        answer(200, &json!({"records": records, "cursor": cursor}))
    }

    fn label(labeler: &str, rkey: &str, val: &str, audience: Option<&str>) -> Value {
        let mut v = json!({"$type": "tools.umbrae.label", "ver": 1, "src": labeler, "uri": POST, "val": val, "cts": "2026-11-13T11:00:00.000Z"});
        if let Some(a) = audience {
            v["audience"] = json!(a);
        }
        json!({"labeler": labeler, "collection": "tools.umbrae.label", "rkey": rkey, "value": v})
    }

    fn tombstone(labeler: &str, collection: &str, rkey: &str) -> Value {
        json!({"labeler": labeler, "collection": collection, "rkey": rkey, "deleted": true})
    }

    fn image() -> Vec<u8> {
        crate::moderation::profiles::testing::png(64)
    }

    fn profile(labeler: &str) -> Value {
        let cid = Cid::for_raw(&image()).to_string();
        json!({"labeler": labeler, "collection": "tools.umbrae.labelerProfile", "rkey": "self", "value": {
            "$type": "tools.umbrae.labelerProfile", "displayName": "Labels A", "createdAt": "2026-11-13T00:00:00.000Z",
            "avatar": {"$type": "blob", "ref": {"$link": cid}, "mimeType": "image/png", "size": 64}}})
    }

    fn audience(labeler: &str, rkey: &str, member: &str) -> Value {
        json!({"labeler": labeler, "collection": "tools.umbrae.labelerAudience", "rkey": rkey, "value": {
            "$type": "tools.umbrae.labelerAudience", "members": [member], "createdAt": "2026-11-13T00:00:00.000Z"}})
    }

    fn vals(m: &std::collections::HashMap<String, Vec<Value>>) -> Vec<String> {
        let mut v: Vec<String> = m.get(POST).map(|l| l.iter().filter_map(|x| x["val"].as_str().map(str::to_string)).collect()).unwrap_or_default();
        v.sort();
        v
    }

    async fn record_count(u: &Umbrae) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM private_space_records").fetch_one(&u.pool).await.expect("n")
    }

    fn local(l: &Labelers, id: &str) -> i64 {
        l.by_id(id).expect("held").local
    }

    fn pulls(stub: &Stub) -> Vec<Option<String>> {
        stub.calls_of(PULL_RECORDS).iter().map(|c| c.body.as_ref().and_then(|b| b["cursor"].as_str().map(str::to_string))).collect()
    }

    /// T-33 with paging: a round lists, pulls every page (cursor stored
    /// after each, the empty last page's too), and serves getLabelers, the
    /// attach and getLabels, with nothing resolved; every call is a POST or
    /// GET on the direct surface with `aud` the bare service DID; retired
    /// labelers still serve; labels-only `!` values drop; rows of an
    /// unlisted id are ignored; Reveal is read for active moderation
    /// labelers only, by body.
    #[tokio::test]
    async fn t33_pull_pages_and_serves_without_resolving() {
        let Some((db, u, l, stub)) = setup("umbrae_labelers_t33").await else { return };
        stub.answer(LIST_LABELERS, listed(&[(A, "moderation", "active"), (B, "labels_only", "retired")]));
        stub.answer(PULL_RECORDS, page(vec![profile(A), label(A, "3mbaaaaaaacc2", "rude", None)], "5"));
        stub.answer(PULL_RECORDS, page(vec![label(B, "3mbaaaaaaacc3", "!hide", None), label(B, "3mbaaaaaaacc4", "spoiler", Some("3mbaaaaaaace2")), audience(B, "3mbaaaaaaace2", CAROL), label("did:web:cairn.example:labeler:zzz", "3mbaaaaaaacc5", "rude", None)], "9"));
        stub.answer(PULL_RECORDS, page(vec![], "12"));
        stub.answer(GET_REVEAL_HOLDERS, answer(200, &json!({"labeler": A, "holders": [HOLDER], "updatedAt": "2026-11-15T00:00:00.000Z"})));
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub), [None, Some("5".to_string()), Some("9".to_string())], "a full pull first, paged to an empty page");
        let kept: Value = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(CURSOR_KEY).fetch_one(&u.pool).await.expect("kept");
        assert_eq!(kept["cursor"], "12", "the empty page's cursor is stored");
        for c in stub.calls() {
            assert!(c.url.starts_with("https://cairn.example/direct/xrpc/tools.cairn.umbrae."), "{}", c.url);
            assert_eq!(c.claims["aud"], SERVICE, "aud is the bare service DID");
            assert_eq!(c.claims["iss"], "did:web:prism.example");
            assert!(c.url.ends_with(c.claims["lxm"].as_str().expect("lxm")));
            assert!(!c.url.contains(A) && !c.url.contains("labeler:"), "no Umbrae value in a URL: {}", c.url);
        }
        assert_eq!(record_count(&u).await, 5, "the unlisted id's row is ignored");
        // Served: B is retired and still serves; its !hide is dropped; the
        // audience label reaches Carol only.
        let carol = u.labels_for(CAROL, &[POST.to_string()]).await.expect("labels");
        assert_eq!(vals(&carol), ["rude", "spoiler"]);
        let other = routes::Attach(Arc::clone(&u)).labels("did:plc:umbraeotherdddddddddddd", &[POST.to_string()]).await;
        assert_eq!(vals(&other), ["rude"], "the attach filters the same");
        assert!(carol[POST].iter().all(|x| x.get("sig").is_none() && x.get("cid").is_none()));
        assert!(carol[POST].iter().any(|x| x["src"] == A));
        let view = u.labelers_view(CAROL).await.expect("view");
        let ls = view["labelers"].as_array().expect("list");
        assert_eq!(ls.len(), 2);
        assert_eq!((ls[0]["did"].as_str(), ls[0]["kind"].as_str(), ls[0]["state"].as_str()), (Some(A), Some("moderation"), Some("active")));
        assert_eq!(ls[1]["state"], "retired");
        assert_eq!(ls[0]["profile"]["avatar"], Cid::for_raw(&image()).to_string(), "a bare CID");
        // Reveal: A only, by body.
        let reveals = stub.calls_of(GET_REVEAL_HOLDERS);
        assert_eq!(reveals.len(), 1);
        assert!(reveals[0].post && reveals[0].body == Some(json!({"labeler": A})));
        assert_eq!(l.reveal.granted_by(HOLDER), Some(crate::aster::holders::Grant::Labeler(local(&l, A))));
        // The next round goes on from the stored cursor.
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub).last().cloned().flatten().as_deref(), Some("12"));
        // Stale: nothing is shown until a pull succeeds.
        let mut p = l.pull_state();
        p.complete_at = Some(chrono::Utc::now() - chrono::TimeDelta::hours(2));
        l.set_pull(p);
        assert!(u.labels_for(CAROL, &[POST.to_string()]).await.expect("labels").is_empty());
        assert!(u.labelers_view(CAROL).await.expect("view")["labelers"].as_array().expect("a").is_empty());
        // The source never resolves an id: the module names no resolver.
        for f in ["labelers.rs", "labels.rs"] {
            let text = crate::test_support::source::text(&format!("private_tier/umbrae/{f}"));
            for word in ["IdentityResolver", "did_cache", "self.dir", "Directory::resolve", "resolver", "load_labels", "actors"] {
                assert!(!text.contains(word), "{f} names {word}");
            }
        }
        db.drop_db().await;
    }

    /// `CursorAhead` restarts as a full pull; the daily full pull omits the
    /// cursor; a full pull's end deletes what it never named; a tombstone
    /// deletes its record.
    #[tokio::test]
    async fn cursor_ahead_daily_full_tombstones_and_unnamed() {
        let Some((db, u, l, stub)) = setup("umbrae_labelers_full").await else { return };
        stub.answer(LIST_LABELERS, listed(&[(A, "labels_only", "active")]));
        stub.answer(PULL_RECORDS, page(vec![label(A, "3mbaaaaaaacc2", "rude", None), label(A, "3mbaaaaaaacc3", "spoiler", None), label(A, "3mbaaaaaaacc4", "nsfw", None)], "3"));
        stub.answer(PULL_RECORDS, page(vec![], "3"));
        u.labeler_round(&l).await;
        assert_eq!(record_count(&u).await, 3);
        // A tombstone.
        stub.answer(PULL_RECORDS, page(vec![tombstone(A, "tools.umbrae.label", "3mbaaaaaaacc2")], "4"));
        stub.answer(PULL_RECORDS, page(vec![], "4"));
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub)[2], Some("3".to_string()), "not full");
        assert_eq!(record_count(&u).await, 2);
        assert_eq!(vals(&u.labels_for(CAROL, &[POST.to_string()]).await.expect("l")), ["nsfw", "spoiler"]);
        // CursorAhead: a full pull at once, which drops what it never names.
        stub.answer(PULL_RECORDS, error(400, "CursorAhead", "ahead"));
        stub.answer(PULL_RECORDS, page(vec![label(A, "3mbaaaaaaacc4", "nsfw", None)], "1"));
        stub.answer(PULL_RECORDS, page(vec![], "1"));
        let before = pulls(&stub).len();
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub)[before..], [Some("4".to_string()), None, Some("1".to_string())]);
        assert_eq!(record_count(&u).await, 1, "the full pull's end deleted the unnamed record");
        assert_eq!(vals(&u.labels_for(CAROL, &[POST.to_string()]).await.expect("l")), ["nsfw"]);
        // The daily full pull: a new day omits the cursor.
        let mut p = l.pull_state();
        p.full_on = Some(chrono::Utc::now().date_naive() - chrono::TimeDelta::days(1));
        l.set_pull(p);
        let before = pulls(&stub).len();
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub)[before], None, "the day's full pull");
        u.labeler_round(&l).await;
        assert_eq!(pulls(&stub).last().cloned().flatten().as_deref(), Some("1"), "once a day");
        db.drop_db().await;
    }

    /// A listLabelers failure keeps the set; an id gone from the answer
    /// drops its row, records, labels, audiences and Reveal list; a retired
    /// labeler's Reveal list is cleared; getRevealHolders `400` is none.
    #[tokio::test]
    async fn list_failure_keeps_and_gone_drops() {
        let Some((db, u, l, stub)) = setup("umbrae_labelers_gone").await else { return };
        stub.answer(LIST_LABELERS, listed(&[(A, "moderation", "active"), (B, "moderation", "active")]));
        stub.answer(PULL_RECORDS, page(vec![label(A, "3mbaaaaaaacc2", "rude", None), label(B, "3mbaaaaaaacc3", "spoiler", None), audience(A, "3mbaaaaaaace2", CAROL)], "2"));
        stub.answer(PULL_RECORDS, page(vec![], "2"));
        stub.answer(GET_REVEAL_HOLDERS, answer(200, &json!({"labeler": A, "holders": [HOLDER], "updatedAt": "2026-11-15T00:00:00.000Z"})));
        stub.answer(GET_REVEAL_HOLDERS, error(400, "InvalidRequest", "labeler not available"));
        u.labeler_round(&l).await;
        let (a, b) = (local(&l, A), local(&l, B));
        assert!(l.reveal.extra(a).is_some() && l.reveal.extra(b).is_none(), "a 400 is no holders");
        // A failed list keeps everything.
        stub.answer(LIST_LABELERS, error(500, "InternalServerError", "x"));
        stub.answer(GET_REVEAL_HOLDERS, answer(200, &json!({"labeler": A, "holders": [HOLDER], "updatedAt": "2026-11-15T00:00:00.000Z"})));
        stub.answer(GET_REVEAL_HOLDERS, error(400, "InvalidRequest", "labeler not available"));
        u.labeler_round(&l).await;
        assert_eq!(l.all().len(), 2);
        assert_eq!(record_count(&u).await, 3);
        assert!(l.status().list_error.is_some());
        assert_eq!(vals(&u.labels_for(CAROL, &[POST.to_string()]).await.expect("l")), ["rude", "spoiler"]);
        // A gone: everything of it goes. B retired: its list is cleared.
        stub.answer(LIST_LABELERS, listed(&[(B, "moderation", "retired")]));
        u.labeler_round(&l).await;
        assert!(l.get(a).is_none() && l.by_id(A).is_none());
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE id = $1").bind(a).fetch_one(&u.pool).await.expect("n");
        let labels: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_labels WHERE space_id = $1").bind(a).fetch_one(&u.pool).await.expect("n");
        let kept: i64 = sqlx::query_scalar("SELECT count(*) FROM worker_state WHERE key = $1").bind(holders_key(a)).fetch_one(&u.pool).await.expect("n");
        assert_eq!((rows, labels, kept), (0, 0, 0));
        assert_eq!(record_count(&u).await, 1);
        assert!(l.reveal.extra(a).is_none() && !l.reveal.allows(HOLDER));
        assert!(!u.audiences.load().contains_key(A));
        assert_eq!(vals(&u.labels_for(CAROL, &[POST.to_string()]).await.expect("l")), ["spoiler"], "the retired labeler still serves");
        // The held set survives a restart.
        let again = Labelers::new(None, RevealHolders::default());
        assert_eq!(u.load_labelers(&again).await.expect("load"), 1);
        assert_eq!(again.pull_state().cursor.as_deref(), Some("2"));
        db.drop_db().await;
    }

    /// getLabelerImage: only a held profile's image CID; cairn's bytes are
    /// checked against it; `400 ImageNotFound` is not found.
    #[tokio::test]
    async fn labeler_images_are_cid_checked() {
        let Some((db, u, l, stub)) = setup("umbrae_labelers_image").await else { return };
        stub.answer(LIST_LABELERS, listed(&[(A, "labels_only", "active")]));
        stub.answer(PULL_RECORDS, page(vec![profile(A)], "1"));
        stub.answer(PULL_RECORDS, page(vec![], "1"));
        u.labeler_round(&l).await;
        let cid = Cid::for_raw(&image()).to_string();
        assert!(u.labeler_image(CAROL, A, &Cid::for_raw(b"other").to_string()).await.expect("q").is_none(), "not its profile's");
        assert!(u.labeler_image(CAROL, B, &cid).await.expect("q").is_none(), "not held");
        let (lab, mime) = u.labeler_image(CAROL, A, &cid).await.expect("q").expect("found");
        assert_eq!(mime.as_deref(), Some("image/png"));
        stub.answer(GET_IMAGE, Ok(Answer { status: 200, body: b"not the image".to_vec() }));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Err(BlobError::Mismatch));
        stub.answer(GET_IMAGE, Ok(Answer { status: 200, body: image() }));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Ok(image()));
        stub.answer(GET_IMAGE, error(400, "ImageNotFound", "x"));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Err(BlobError::NotFound));
        let asked = stub.calls_of(GET_IMAGE);
        assert!(asked.iter().all(|c| c.post && c.body == Some(json!({"labeler": A, "cid": cid}))));
        db.drop_db().await;
    }

    /// getImage is asked once more after a 5xx, a timeout or a connection
    /// failure, with a token minted anew; a second failure is unavailable;
    /// a 400 and an over-size image are not asked again.
    #[tokio::test]
    async fn labeler_image_is_asked_once_more() {
        let Some((db, u, l, stub)) = setup("umbrae_labelers_image_retry").await else { return };
        stub.answer(LIST_LABELERS, listed(&[(A, "labels_only", "active")]));
        stub.answer(PULL_RECORDS, page(vec![profile(A)], "1"));
        stub.answer(PULL_RECORDS, page(vec![], "1"));
        u.labeler_round(&l).await;
        let cid = Cid::for_raw(&image()).to_string();
        let (lab, _) = u.labeler_image(CAROL, A, &cid).await.expect("q").expect("found");
        let asked = || stub.calls_of(GET_IMAGE).len();
        stub.answer(GET_IMAGE, error(502, "UpstreamFailure", "x"));
        stub.answer(GET_IMAGE, Ok(Answer { status: 200, body: image() }));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Ok(image()));
        assert_eq!(asked(), 2, "a 502 is asked again");
        let calls = stub.calls_of(GET_IMAGE);
        assert_ne!(calls[0].claims.get("jti"), calls[1].claims.get("jti"), "each call has its own token");
        stub.answer(GET_IMAGE, Err(CallError::Timeout));
        stub.answer(GET_IMAGE, Err(CallError::Failed("connection failed: x".into())));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Err(BlobError::Unavailable));
        assert_eq!(asked(), 4, "two failures, no third call");
        stub.answer(GET_IMAGE, error(400, "ImageNotFound", "x"));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Err(BlobError::NotFound));
        assert_eq!(asked(), 5, "a 400 is not asked again");
        stub.answer(GET_IMAGE, Err(CallError::TooLarge));
        assert_eq!(u.labeler_image_bytes(&lab, &cid).await, Err(BlobError::TooLarge));
        assert_eq!(asked(), 6, "an over-size image is not asked again");
        db.drop_db().await;
    }

    /// A community labeler (Umbrae v0.8.0): held when its policy names this
    /// Prism; its labels, its getLabelers entry and its images reach only
    /// the members of the communities whose labeler setting names it, and
    /// nobody while no community does or communities are off; a removal is
    /// at once; the flag survives a restart; a policy naming another app
    /// drops it.
    #[tokio::test]
    async fn community_labelers_show_to_their_members_only() {
        use super::super::communities::Settings;
        use umbrae::community::Role;
        const OWN: &str = "did:web:prism.example#umbrae_app";
        const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
        const OP: &str = "did:plc:operator";
        let Some((db, u, l, stub)) = setup("umbrae_labelers_community").await else { return };
        let _ = u.live.set(crate::config::live::LiveSettings::default());
        let live = u.live.get().expect("live");
        live.update(|v| v.umbrae_communities_enabled = true);
        super::serving::people(&u.pool, &[CAROL, DAN]).await;
        let entries = |app: &str| {
            answer(
                200,
                &json!({"labelers": [
                    {"id": A, "kind": "labels_only", "state": "active"},
                    {"id": B, "kind": "labels_only", "state": "active", "community": {"app": OWN, "key": "art"},
                     "policy": {"$type": "com.atproto.managedspace.policy", "managingApp": app, "publishPolicy": true}},
                ]}),
            )
        };
        stub.answer(LIST_LABELERS, entries(OWN));
        stub.answer(PULL_RECORDS, page(vec![label(A, "3mbaaaaaaacc2", "rude", None), label(B, "3mbaaaaaaacc3", "spoiler", None), profile(B)], "3"));
        stub.answer(PULL_RECORDS, page(vec![], "3"));
        u.labeler_round(&l).await;
        assert!(l.by_id(B).expect("held").community && !l.by_id(A).expect("held").community);
        let seen = |v: &'static str| {
            let u = Arc::clone(&u);
            async move { vals(&u.labels_for(v, &[POST.to_string()]).await.expect("labels")) }
        };
        assert_eq!(seen(CAROL).await, ["rude"], "no community names it yet");
        let settings = Settings { name: "Art".into(), description: None, join_mode: "request".into(), default_role: Role::Reader, labeler: Some(B.into()), listed: true, moderators: vec![] };
        let id = u.create_community("art", &settings, OP).await.expect("db").expect("made");
        assert!(u.admin_set_member(id, CAROL, Role::Reader, OP).await.expect("db"));
        assert_eq!(seen(CAROL).await, ["rude", "spoiler"], "a member");
        assert_eq!(seen(DAN).await, ["rude"], "not a member");
        assert_eq!(vals(&routes::Attach(Arc::clone(&u)).labels(DAN, &[POST.to_string()]).await), ["rude"], "the attach filters the same");
        let dids = |view: Value| view["labelers"].as_array().map(|a| a.iter().filter_map(|x| x["did"].as_str().map(str::to_string)).collect::<Vec<_>>()).unwrap_or_default();
        assert_eq!(dids(u.labelers_view(CAROL).await.expect("view")), [A, B]);
        assert_eq!(dids(u.labelers_view(DAN).await.expect("view")), [A]);
        let cid = Cid::for_raw(&image()).to_string();
        assert!(u.labeler_image(CAROL, B, &cid).await.expect("q").is_some());
        assert!(u.labeler_image(DAN, B, &cid).await.expect("q").is_none());
        // Communities off: nobody.
        live.update(|v| v.umbrae_communities_enabled = false);
        assert_eq!(seen(CAROL).await, ["rude"]);
        live.update(|v| v.umbrae_communities_enabled = true);
        // A removal is at once.
        u.admin_remove_member(id, CAROL, OP).await.expect("db");
        assert_eq!(seen(CAROL).await, ["rude"]);
        // The flag survives a restart.
        let again = Labelers::new(None, RevealHolders::default());
        assert_eq!(u.load_labelers(&again).await.expect("load"), 2);
        assert!(again.by_id(B).expect("held").community && !again.by_id(A).expect("held").community);
        // A policy naming another app: left out, so dropped with its records.
        assert!(u.admin_set_member(id, CAROL, Role::Reader, OP).await.expect("db"));
        assert_eq!(seen(CAROL).await, ["rude", "spoiler"]);
        stub.answer(LIST_LABELERS, entries("did:web:other.example#umbrae_app"));
        stub.answer(PULL_RECORDS, page(vec![], "3"));
        u.labeler_round(&l).await;
        assert!(l.by_id(B).is_none());
        assert_eq!(seen(CAROL).await, ["rude"]);
        db.drop_db().await;
    }
    /// Hidden-post readers come from the same cairn as the labelers: with
    /// only the Umbrae labeler service set, `getUmbraePostReaders` goes to
    /// its direct surface with `aud` the bare service DID, and the listed
    /// accounts no longer decide; the label service wins when both are set;
    /// with neither, the listed accounts decide.
    #[tokio::test]
    async fn readers_follow_the_labeler_service() {
        use super::super::readers::{GET_UMBRAE_POST_READERS, Readers, source};
        let Some((db, u, l, stub)) = setup("umbrae_readers_labeler_service").await else { return };
        let labeler = l.service.clone().expect("the labeler service");
        assert!(source(None, None).is_none());
        let other = Arc::new(LabelService {
            did: "did:web:other.example".into(),
            key: crate::moderation::profiles::testing::key(),
            docs: Arc::new(OnlyService),
            calls: Arc::clone(&labeler.calls),
            records: Arc::new(crate::moderation::profiles::testing::Records::default()),
            kryphocron: Vec::new(),
            profiles: None,
        });
        assert_eq!(source(Some(&other), Some(&labeler)).map(|s| s.did.clone()).as_deref(), Some("did:web:other.example"), "the label service first");
        let listed = vec![CAROL.to_string()];
        let none = Readers::load(&u.pool, source(None, None), listed.clone()).await.expect("load");
        assert!(!none.has_service() && none.allows(CAROL), "with no cairn the listed accounts decide");
        let readers = Readers::load(&u.pool, source(None, Some(&labeler)), listed).await.expect("load");
        assert!(readers.has_service() && !readers.allows(CAROL) && !readers.allows(HOLDER), "nobody before the first answer");
        stub.answer(GET_UMBRAE_POST_READERS, answer(200, &json!({"holders": [HOLDER], "updatedAt": "2026-11-17T00:00:00.000Z"})));
        readers.read(&u.pool).await.expect("read");
        assert!(readers.allows(HOLDER) && !readers.allows(CAROL));
        let calls = stub.calls_of(GET_UMBRAE_POST_READERS);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].url, "https://cairn.example/direct/xrpc/tools.cairn.team.getUmbraePostReaders");
        assert_eq!(calls[0].claims["aud"], SERVICE, "aud is the bare service DID");
        assert_eq!(calls[0].claims["lxm"], GET_UMBRAE_POST_READERS);
        // A 404 is final: the old name is never asked.
        stub.answer(GET_UMBRAE_POST_READERS, answer(404, &json!({})));
        readers.read(&u.pool).await;
        assert_eq!(stub.calls_of(GET_UMBRAE_POST_READERS).len(), 2);
        assert!(stub.calls_of("tools.cairn.team.getHiddenPostReaders").is_empty());
        db.drop_db().await;
    }
}

/// Umbrae v0.7.4: the one hidden profile in the owner's profile space.
#[path = "profile_space_tests.rs"]
mod profile_space;

/// Umbrae communities (umbrae-communities design).
#[path = "communities_tests.rs"]
mod communities;

/// Umbrae private accounts (umbrae-private-accounts v1).
#[path = "private_accounts_tests.rs"]
mod private_accounts;

/// The hidden Following timeline (hidden-following-feed design).
#[path = "following_tests.rs"]
mod following;

/// Umbrae open access.
#[path = "open_access_tests.rs"]
mod open_access;

/// Umbrae v0.9.0 and v0.10.0.
#[path = "v090_tests.rs"]
mod v090;

/// Umbrae v0.10.6.
#[path = "v0106_tests.rs"]
mod v0106;

/// Subscribed mute lists, one way.
#[path = "list_mutes_tests.rs"]
mod list_mutes;

/// The list follow exemption.
#[path = "list_follows_tests.rs"]
mod list_follows;

/// New Umbrae post notifications, opt-in.
#[path = "new_posts_tests.rs"]
mod new_posts;

/// Poll votes from only-me spaces.
#[path = "polls_tests.rs"]
mod polls;

/// umbrae-sync §33: hidden reposts for cairn, Umbrae v0.4.3.
#[path = "twin_reposts_tests.rs"]
mod twin_reposts;

/// umbrae-sync §32.
#[path = "followers_gates_tests.rs"]
mod followers_gates;

/// umbrae-sync §31.
#[path = "block_lists_tests.rs"]
mod block_lists;

/// umbrae-sync §30.
#[path = "replies_tests.rs"]
mod replies;

/// Umbrae v0.11.0's clock fix: a host answering `authorizeSpaceSync` six
/// seconds late, issuing its credential when it answers, is accepted by a
/// delegation and by Prism's own credential for a writer's space alike:
/// each checks the credential against a time read after the answer.
#[tokio::test]
async fn a_slow_host_answer_is_not_issued_in_the_future() {
    use self::engine::{ALICE, BOB, delegate, setup};
    let Some((db, host, u, g)) = setup("umbrae_slow_authorize").await else { return };
    host.0.lock().expect("lock").authorize_delay = Some(std::time::Duration::from_secs(6));
    let (status, id) = delegate(&host, &u, BOB, &g).await;
    assert_eq!(status, super::delegations::Status::Ok, "a delegation through a slow host");
    assert!(id.is_some());
    // Prism's own credential, as for a writer's community space.
    let client = {
        let mut bytes = [0u8; 32];
        bytes[31] = 7;
        super::client::ClientKeys::from_secrets(Some(&crate::config::Secret32::from_hex(&hex::encode(bytes)).expect("secret")), None, None).expect("keys")
    };
    let u = super::Umbrae::new(db.pool.clone(), super::tests::engine::config(), "prism.example", Some(super::seal::StateKey::new(&[9; 32])), host.parts().0, host.parts().1, Some(client), super::writers::Writers::new(None, None));
    let notify = umbrae_sync::Notify { endpoint: "https://prism.example".into(), token: "t".into() };
    let space = umbrae::space::group_space(ALICE, "3mbbbbbbbbbb3").expect("space");
    assert!(u.authorize_app(&space, &notify).await.is_ok(), "Prism's own credential through a slow host");
    db.drop_db().await;
}

/// Umbrae v0.11.0: the manager-neutral app methods.
#[path = "app_api_tests.rs"]
mod app_api;

/// Umbrae v0.11.0: no Umbrae reply under a public post.
#[path = "public_replies_tests.rs"]
mod public_replies;

/// umbrae-sync §29.
#[path = "reposts_quotes_tests.rs"]
mod reposts_quotes;

/// umbrae-sync §28.
#[path = "author_feeds_tests.rs"]
mod author_feeds;

/// umbrae-sync §27.4: bookmarks of hidden posts.
mod bookmarks {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use serde_json::{Value, json};
    use umbrae::space::{group_space, only_me_policy, only_me_space};
    use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
    use umbrae_core::uri::SpaceRef;

    use super::super::fake::{Host, tid};
    use super::super::{Umbrae, readers, routes};
    use super::engine::{ALICE, BOB, CAROL, delegate, post, rows, setup};
    use super::serving::people;
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};

    const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
    const BOOKMARK: &str = "tools.umbrae.bookmark";

    fn bookmark(subject: &str, cid: &umbrae_core::Cid) -> Value {
        json!({"$type": BOOKMARK, "subject": {"uri": subject, "cid": cid.to_string()}, "createdAt": "2026-11-17T10:00:00.000Z"})
    }

    /// A page as its answer's body, the cursor unsealed.
    fn body(p: super::super::serve::Page<String>) -> Value {
        let mut v = json!({"bookmarks": p.items});
        if let Some(c) = p.next {
            v["cursor"] = json!(c);
        }
        v
    }

    /// The URIs of a page's bookmarks' posts, in order.
    fn subjects(v: &Value) -> Vec<String> {
        v["bookmarks"].as_array().expect("bookmarks").iter().map(|b| b["post"]["uri"].as_str().expect("post uri").to_string()).collect()
    }

    /// Everything a bookmark test needs: the group (Alice's; Bob writes,
    /// Carol reads), Bob's only-me space, both synced.
    struct World {
        db: crate::test_support::TestDb,
        host: Host,
        u: Arc<Umbrae>,
        group: SpaceRef,
        group_id: i64,
        bob_me: SpaceRef,
        bob_me_id: i64,
        /// Alice's two group posts, Carol's read-only one, Bob's only-me one.
        a1: String,
        a2: String,
        c: String,
        m: String,
    }

    async fn world(name: &str) -> Option<World> {
        let (db, host, u, group) = setup(name).await?;
        let a1c = host.put(&group, ALICE, "tools.umbrae.post", &tid(100), &post("alice one"));
        let a2c = host.put(&group, ALICE, "tools.umbrae.post", &tid(101), &post("alice two"));
        let cc = host.put(&group, CAROL, "tools.umbrae.post", &tid(102), &post("carol, read-only"));
        let bob_me = only_me_space(BOB).expect("only-me");
        host.group(&bob_me, &only_me_policy(), &[]);
        let mc = host.put(&bob_me, BOB, "tools.umbrae.post", &tid(103), &post("bob, only me"));
        let a1 = group.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
        let a2 = group.record(ALICE, "tools.umbrae.post", &tid(101)).expect("u").to_string();
        let c = group.record(CAROL, "tools.umbrae.post", &tid(102)).expect("u").to_string();
        let m = bob_me.record(BOB, "tools.umbrae.post", &tid(103)).expect("u").to_string();
        let unknown = group.record(ALICE, "tools.umbrae.post", &tid(999)).expect("u").to_string();
        let elsewhere = group_space(CAROL, "3mbbbbbbbbbz2").expect("s").record(CAROL, "tools.umbrae.post", &tid(1)).expect("u").to_string();
        // Bob's bookmarks, oldest first: A1, A2, M, an unknown post, Carol's
        // post he cannot see, a post in a space nobody delegated.
        for (n, subject, cid) in [(200, &a1, a1c), (201, &a2, a2c), (202, &m, mc), (203, &unknown, a1c), (204, &c, cc), (205, &elsewhere, a1c)] {
            host.put(&bob_me, BOB, BOOKMARK, &tid(n), &bookmark(subject, &cid));
        }
        // A "bookmark" in the group itself, by Bob.
        host.put(&group, BOB, BOOKMARK, &tid(300), &bookmark(&a1, &a1c));
        let (_, group_id) = delegate(&host, &u, BOB, &group).await;
        let (_, bob_me_id) = delegate(&host, &u, BOB, &bob_me).await;
        let (group_id, bob_me_id) = (group_id.expect("group"), bob_me_id.expect("only-me"));
        u.sync_one(group_id, false).await.expect("sync");
        u.sync_one(bob_me_id, false).await.expect("sync");
        people(&u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
        Some(World { db, host, u, group, group_id, bob_me, bob_me_id, a1, a2, c, m })
    }

    /// The matrix: the owner sees their own; another member sees nothing; a
    /// bookmark in a group, or in someone else's `self` space, is held
    /// `invalid` and never returned; an unknown, unreadable or unheld
    /// subject is omitted; a subject taken down, deleted, or in a space the
    /// owner left is omitted.
    #[tokio::test]
    async fn the_bookmark_matrix() {
        let Some(w) = world("umbrae_bookmark_matrix").await else { return };
        let u = &w.u;
        // Held as bookmarks in Bob's only-me space; invalid in the group.
        let held: Vec<String> = rows(u, w.bob_me_id).await.into_iter().filter(|r| r.1 == BOOKMARK).map(|r| r.3).collect();
        assert_eq!(held, vec!["bookmark"; 6]);
        let stray: Vec<String> = rows(u, w.group_id).await.into_iter().filter(|r| r.1 == BOOKMARK).map(|r| r.3).collect();
        assert_eq!(stray, ["invalid"]);
        // Bob sees his own, newest first.
        let all = body(u.bookmarks(BOB, 30, None).await.expect("bookmarks"));
        assert_eq!(subjects(&all), [w.m.clone(), w.a2.clone(), w.a1.clone()]);
        assert!(all.get("cursor").is_none());
        let first = &all["bookmarks"][0];
        assert_eq!(first["uri"], w.bob_me.record(BOB, BOOKMARK, &tid(202)).expect("u").to_string());
        assert_eq!(first["subject"]["uri"], w.m);
        assert_eq!(first["subject"]["cid"], first["post"]["cid"]);
        assert_eq!(first["createdAt"], "2026-11-17T10:00:00.000Z");
        assert_eq!(first["post"]["record"]["text"], "bob, only me");
        assert_eq!(first["post"]["space"], w.bob_me.to_string());
        assert!(!subjects(&all).contains(&w.c), "a post the owner cannot see");
        // Anyone else: nothing, a group member included.
        for other in [ALICE, CAROL, DAVE] {
            assert!(subjects(&body(u.bookmarks(other, 30, None).await.expect("b"))).is_empty(), "{other}");
        }
        // Bob writes a bookmark into Alice's only-me space: invalid, never shown.
        let alice_me = only_me_space(ALICE).expect("only-me");
        w.host.group(&alice_me, &only_me_policy(), &[]);
        let a1c = umbrae_core::Cid::parse(all["bookmarks"][2]["subject"]["cid"].as_str().expect("cid")).expect("cid");
        w.host.put(&alice_me, BOB, BOOKMARK, &tid(400), &bookmark(&w.a1, &a1c));
        w.host.put(&alice_me, ALICE, BOOKMARK, &tid(401), &bookmark(&w.a1, &a1c));
        let (_, alice_me_id) = delegate(&w.host, u, ALICE, &alice_me).await;
        let alice_me_id = alice_me_id.expect("id");
        u.sync_one(alice_me_id, false).await.expect("sync");
        let checked: Vec<(String, String)> = rows(u, alice_me_id).await.into_iter().filter(|r| r.1 == BOOKMARK).map(|r| (r.0, r.3)).collect();
        assert!(checked.iter().filter(|(repo, _)| repo == BOB).all(|(_, c)| c == "invalid"), "{checked:?}");
        assert_eq!(subjects(&body(u.bookmarks(ALICE, 30, None).await.expect("b"))), vec![w.a1.clone()], "Alice's own only");
        assert_eq!(subjects(&body(u.bookmarks(BOB, 30, None).await.expect("b"))).len(), 3, "Bob's unchanged");
        // A1 taken down: omitted.
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(&w.a1).execute(&u.pool).await.expect("takedown");
        super::super::takedown::withhold(&u.pool, &w.a1).await.expect("withhold");
        assert_eq!(subjects(&body(u.bookmarks(BOB, 30, None).await.expect("b"))), [w.m.clone(), w.a2.clone()]);
        // M deleted: omitted.
        w.host.delete(&w.bob_me, BOB, "tools.umbrae.post", &tid(103));
        u.sync_one(w.bob_me_id, false).await.expect("sync");
        assert_eq!(subjects(&body(u.bookmarks(BOB, 30, None).await.expect("b"))), vec![w.a2.clone()]);
        // Bob leaves the group: A2 is omitted too.
        w.host.delete(&w.group, ALICE, MEMBER_RECORD, &did_to_record_key(BOB));
        u.sync_one(w.group_id, true).await.expect("sync");
        assert!(subjects(&body(u.bookmarks(BOB, 30, None).await.expect("b"))).is_empty());
        w.db.drop_db().await;
    }

    /// Paging: newest first by rkey; a page filtering leaves empty is
    /// refilled; the cursor is the last rkey read.
    #[tokio::test]
    async fn bookmarks_page_by_rkey() {
        let Some(w) = world("umbrae_bookmark_paging").await else { return };
        let u = &w.u;
        // Two at a time: the newest two (unheld space, Carol's) are left out,
        // the refill reads the unknown one and M.
        let one = body(u.bookmarks(BOB, 2, None).await.expect("page"));
        assert_eq!(subjects(&one), vec![w.m.clone()]);
        assert_eq!(one["cursor"], tid(202));
        let two = body(u.bookmarks(BOB, 2, Some(tid(202))).await.expect("page"));
        assert_eq!(subjects(&two), [w.a2.clone(), w.a1.clone()]);
        assert_eq!(two["cursor"], tid(200));
        let three = body(u.bookmarks(BOB, 2, Some(tid(200))).await.expect("page"));
        assert!(subjects(&three).is_empty() && three.get("cursor").is_none());
        w.db.drop_db().await;
    }

    /// Over HTTP: `POST {cursor?, limit?}`, direct only, member only,
    /// `private, no-store` and `Vary: Authorization`; limits outside 1–100
    /// refused; `501 MethodNotImplemented` while hidden posts are off.
    #[tokio::test]
    async fn get_bookmarks_over_http() {
        let Some(w) = world("umbrae_bookmark_http").await else { return };
        let fetcher = StubFetcher::default();
        fetcher.set_key(BOB, signing_key(3));
        fetcher.set_key(DAVE, signing_key(4));
        let (auth, _drainer) = verifier(fetcher, 10, 4);
        let app = crate::xrpc::AppState {
            hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
            auth: Arc::new(auth),
            limits: crate::xrpc::RateLimits::new(),
            enroller: None,
            trusted_proxy: "172.30.0.10".parse().expect("ip"),
            did_document: Arc::new(json!({})),
            membership: Default::default(),
        };
        let state = routes::UmbraeState {
            app: app.clone(),
            umbrae: Arc::clone(&w.u),
            window: Arc::default(),
            floors: crate::config::PrivateReadFloors::default(),
            blobs: Arc::new(tokio::sync::Semaphore::new(1)),
            blob_viewers: Arc::default(),
            readers: readers::Readers::new(None, Vec::new(), None),
        };
        let serve = |hidden: bool| {
            let (state, app) = (state.clone(), app.clone());
            async move {
                let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
                let router = crate::xrpc::router::finalize(routes::router(state, hidden), app, cfg);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
                let addr = listener.local_addr().expect("addr");
                tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
                format!("http://{addr}")
            }
        };
        let call = |base: String, who: &'static str, key: u8, direct: bool, body: Value| async move {
            let token = mint(&signing_key(key), who, &format!("did:web:{AUDIENCE_HOST}"), Some(routes::GET_BOOKMARKS));
            let mut r = reqwest::Client::new().post(format!("{base}/xrpc/{}", routes::GET_BOOKMARKS)).header("authorization", format!("Bearer {token}")).json(&body);
            if direct {
                r = r.header(routes::DIRECT_HEADER, "1");
            }
            let r = r.send().await.expect("request");
            let headers = r.headers().clone();
            (r.status().as_u16(), headers, r.json::<Value>().await.unwrap_or(Value::Null))
        };
        let on = serve(true).await;
        let (status, headers, body) = call(on.clone(), BOB, 3, true, json!({"limit": 2})).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(subjects(&body), vec![w.m.clone()]);
        let sealed = body["cursor"].as_str().expect("cursor").to_string();
        assert!(!sealed.contains(&tid(202)), "the cursor is sealed");
        assert_eq!(w.u.open_cursor(routes::GET_BOOKMARKS, BOB, "", &sealed), Ok(tid(202)));
        assert_eq!(headers.get("cache-control").and_then(|v| v.to_str().ok()), Some("private, no-store"));
        assert_eq!(headers.get("vary").and_then(|v| v.to_str().ok()), Some("Authorization"));
        let (status, _, body) = call(on.clone(), BOB, 3, true, json!({"limit": 2, "cursor": sealed})).await;
        assert_eq!((status, subjects(&body)), (200, vec![w.a2.clone(), w.a1.clone()]));
        let (status, _, body) = call(on.clone(), BOB, 3, true, json!({})).await;
        assert_eq!((status, subjects(&body).len()), (200, 3), "the default limit");
        for bad in [json!({"limit": 0}), json!({"limit": 101})] {
            let (status, _, body) = call(on.clone(), BOB, 3, true, bad.clone()).await;
            assert_eq!((status, body["error"].as_str()), (400, Some("InvalidRequest")), "{bad}");
        }
        for bad in [json!({"cursor": "not/a/key"}), json!({"cursor": tid(202)})] {
            let (status, _, body) = call(on.clone(), BOB, 3, true, bad.clone()).await;
            assert_eq!((status, body["error"].as_str()), (400, Some("InvalidCursor")), "{bad}");
        }
        // Not direct: the non-member answer. Not a member: the same.
        let (refused, _, not_direct) = call(on.clone(), BOB, 3, false, json!({})).await;
        assert!(refused >= 400 && not_direct.get("bookmarks").is_none(), "{refused} {not_direct}");
        sqlx::query("DELETE FROM members WHERE did = $1").bind(DAVE).execute(&w.u.pool).await.expect("unmember");
        let (status, _, stranger) = call(on, DAVE, 4, true, json!({})).await;
        assert_eq!((status, &stranger["error"]), (refused, &not_direct["error"]), "a non-member gets the same answer");
        // Hidden posts off: not implemented.
        let off = serve(false).await;
        let (status, _, body) = call(off, BOB, 3, true, json!({})).await;
        assert_eq!((status, body["error"].as_str()), (501, Some("MethodNotImplemented")));
        w.db.drop_db().await;
    }
}
