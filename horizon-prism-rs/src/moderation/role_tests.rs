//! The role binding at read time (rows stored however they came apply only
//! under the role that takes their subject), the Rust and SQL forms
//! agreeing, migration 0072 over a database at 0071, and the services'
//! stored labels read for a client only through `shown`, from the private
//! tier's decoration pass.

use std::time::Duration;

use sqlx::PgPool;

use super::sources::{self, BOUND_ROLE};
use super::subscriber::{Role, kryphocron_subject};
use super::takedowns::Reconciler;
use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::test_support::fresh_db;

const PUBLIC: &str = "did:plc:pppppppppppppppppppppppp";
const KRYPHOCRON: &str = "did:web:private-labeler.example";
const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

fn post(did: &str) -> String {
    format!("at://{did}/app.bsky.feed.post/3kaaaaaaaaaa2")
}

fn kpost(did: &str, rkey: &str) -> String {
    format!("at://{did}/tools.kryphocron.feed.postPrivate/{rkey}")
}

/// A verified row written directly, as no stream would now.
async fn put(pool: &PgPool, src: &str, uri: &str, val: &str, exp: &str) {
    sqlx::query(&format!("INSERT INTO external_labels (src, uri, val, neg, cts, exp, verified, seq) VALUES ($1, $2, $3, false, now(), {exp}, true, 1)"))
        .bind(src)
        .bind(uri)
        .bind(val)
        .execute(pool)
        .await
        .expect("label");
}

async fn enforced(pool: &PgPool, subject: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT val FROM enforced_labels WHERE subject = $1 ORDER BY val").bind(subject).fetch_all(pool).await.expect("view")
}

fn reconciler(pool: &PgPool) -> Reconciler {
    Reconciler::new(pool.clone(), ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000))
}

/// `Role::takes` and `BOUND_ROLE` agree on every kind of subject, and the
/// view holds the same fragment.
#[tokio::test]
async fn the_rust_and_sql_bindings_agree() {
    let Some(db) = fresh_db("moderation_role_forms").await else { return };
    let p = &db.pool;
    let subjects = [
        A.to_string(),
        "did:web:someone.example".to_string(),
        post(A),
        format!("at://{A}/app.bsky.actor.profile/self"),
        format!("at://{A}/app.bsky.feed.like/3kaaaaaaaaaa2"),
        kpost(A, "3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.feed.postPublic/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.feed.like/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.feed.repost/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.feed.threadgate/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.graph.block/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.graph.mute/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron.policy.audience/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocronx.feed.post/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocro.feed.post/3kaaaaaaaaaa2"),
        format!("at://{A}/tools.kryphocron/3kaaaaaaaaaa2"),
    ];
    for subject in &subjects {
        for role in [Role::Public, Role::Kryphocron] {
            let sql: bool = sqlx::query_scalar(&format!("SELECT {BOUND_ROLE} FROM (SELECT $1::text AS uri) e, (SELECT $2::text AS role) m"))
                .bind(subject)
                .bind(role.as_str())
                .fetch_one(p)
                .await
                .expect("binding");
            assert_eq!(sql, role.takes(subject), "{subject} under {role:?}");
        }
    }
    assert!(kryphocron_subject(&kpost(A, "x")) && !kryphocron_subject(A) && !kryphocron_subject(&format!("at://{A}/tools.kryphocronx.feed.post/x")));
    // The view's latest definition: hidden posts and reposts, in the
    // at:space/ form, are a kryphocron role's too.
    let migration = include_str!("../../migrations/0091_umbrae_space_uris.sql");
    assert!(migration.contains(&BOUND_ROLE[1..BOUND_ROLE.len() - 1]), "the view holds the same rule");
    db.drop_db().await;
}

/// Rows of each misrouted kind, under each role, written directly: not in
/// the view, not wanted by the takedowns, not counted in force, not the
/// `exp` timer's next wake, and named so by Look up; the allowed kinds are.
/// A service no longer configured reads as such, with no role.
#[tokio::test]
async fn rows_apply_only_under_the_role_that_takes_them() {
    let Some(db) = fresh_db("moderation_role_read").await else { return };
    let p = &db.pool;
    sources::sync(p, &[(PUBLIC.to_string(), Role::Public), (KRYPHOCRON.to_string(), Role::Kryphocron)]).await.expect("bind");
    put(p, PUBLIC, A, "!takedown", "NULL").await;
    put(p, PUBLIC, &post(A), "!hide", "NULL").await;
    put(p, PUBLIC, &kpost(A, "3kaaaaaaaaaa2"), "!takedown", "NULL").await;
    put(p, PUBLIC, &kpost(A, "3kbbbbbbbbbb2"), "!hide", "NULL").await;
    put(p, KRYPHOCRON, B, "!takedown", "NULL").await;
    put(p, KRYPHOCRON, B, "!suspend", "NULL").await;
    put(p, KRYPHOCRON, &post(B), "!takedown", "now() + interval '10 minutes'").await;
    put(p, KRYPHOCRON, &kpost(B, "3kaaaaaaaaaa2"), "!takedown", "NULL").await;
    put(p, KRYPHOCRON, &kpost(B, "3kbbbbbbbbbb2"), "!hide", "NULL").await;

    assert_eq!(enforced(p, A).await, ["!takedown"]);
    assert_eq!(enforced(p, &post(A)).await, ["!hide"]);
    assert!(enforced(p, &kpost(A, "3kaaaaaaaaaa2")).await.is_empty());
    assert!(enforced(p, &kpost(A, "3kbbbbbbbbbb2")).await.is_empty());
    assert!(enforced(p, B).await.is_empty());
    assert!(enforced(p, &post(B)).await.is_empty());
    assert_eq!(enforced(p, &kpost(B, "3kaaaaaaaaaa2")).await, ["!takedown"]);
    assert_eq!(enforced(p, &kpost(B, "3kbbbbbbbbbb2")).await, ["!hide"]);

    let figures = sources::figures(p, &[PUBLIC.to_string(), KRYPHOCRON.to_string()]).await.expect("figures");
    assert_eq!((figures[0].1.in_force, figures[1].1.in_force), (2, 2));
    assert_eq!(sources::takedowns_of(p, A).await.expect("takedowns"), (false, vec![PUBLIC.to_string()]));
    assert_eq!(sources::takedowns_of(p, B).await.expect("takedowns"), (false, vec![]));

    let on_a = sources::labels_on(p, A, 50).await.expect("labels");
    let k = on_a.iter().find(|l| l.subject == kpost(A, "3kaaaaaaaaaa2")).expect("row");
    assert_eq!((k.role, k.applies), (Some(Role::Public), Err("not a subject this service's list takes")));
    assert_eq!(on_a.iter().find(|l| l.subject == A).map(|l| l.applies), Some(Ok(())));
    let on_b = sources::labels_on(p, B, 50).await.expect("labels");
    assert_eq!(on_b.iter().find(|l| l.subject == B && l.val == "!takedown").map(|l| l.applies), Some(Err("not a subject this service's list takes")));
    let kb = on_b.iter().find(|l| l.subject == kpost(B, "3kaaaaaaaaaa2")).expect("row");
    assert_eq!((kb.role, kb.applies), (Some(Role::Kryphocron), Ok(())));

    // The takedowns want only what each role takes, and the misrouted
    // `exp` is not the timer's next wake.
    let r = reconciler(p);
    let mut entered = r.reconcile_all(&[]).await.expect("reconcile").entered;
    entered.sort();
    assert_eq!(entered, [kpost(B, "3kaaaaaaaaaa2"), A.to_string()]);
    assert!(r.timer_pass().await.expect("timer") > Duration::from_secs(1800), "no wake for a label that does not apply");

    // A service taken off the lists: Look up still reads, with no role.
    sources::sync(p, &[(PUBLIC.to_string(), Role::Public)]).await.expect("unbind");
    let on_b = sources::labels_on(p, B, 50).await.expect("labels");
    assert!(!on_b.is_empty());
    assert!(on_b.iter().all(|l| l.role.is_none() && l.applies == Err("the service is no longer configured")), "{on_b:?}");
    db.drop_db().await;
}

/// The takedowns' figures name their part on kryphocron records, and the
/// overdue counts split the same way.
#[tokio::test]
async fn takedown_figures_split_by_subject_kind() {
    let Some(db) = fresh_db("moderation_role_figures").await else { return };
    let p = &db.pool;
    for (subject, state) in [
        (A.to_string(), "active"),
        (kpost(A, "3kaaaaaaaaaa2"), "active"),
        (kpost(A, "3kbbbbbbbbbb2"), "restoring"),
        (post(A), "removing"),
        (kpost(B, "3kaaaaaaaaaa2"), "abandoned"),
    ] {
        sqlx::query("INSERT INTO takedowns (subject, state, changed_at) VALUES ($1, $2, now() - interval '2 hours')").bind(subject).bind(state).execute(p).await.expect("takedown");
    }
    let f = super::takedowns::figures(p).await.expect("figures");
    assert_eq!((f.active, f.removing, f.restoring, f.abandoned.len()), (2, 1, 1, 1));
    assert_eq!(f.kryphocron, super::takedowns::KryphocronFigures { active: 1, removing: 0, restoring: 1, waiting: 0, failing: 0, abandoned: 1 });
    let count = |sql: String| async move { sqlx::query_scalar::<_, i64>(&sql).fetch_one(p).await.expect("count") };
    assert_eq!(count(super::takedowns::overdue_sql(Role::Public)).await, 1);
    assert_eq!(count(super::takedowns::overdue_sql(Role::Kryphocron)).await, 1);
    assert_eq!(count(super::takedowns::failing_sql(Role::Public)).await, 0);
    assert_eq!(count(super::takedowns::failing_sql(Role::Kryphocron)).await, 0);
    db.drop_db().await;
}

/// A takedown in work over an hour whose latest attempt failed in Prism is
/// failing, waiting on its PDS or not, and not overdue as well; under an
/// hour, or once an attempt answers otherwise, it is not. Split by subject
/// kind like the rest.
#[tokio::test]
async fn failing_takedowns_split_by_subject_kind() {
    let Some(db) = fresh_db("moderation_role_failing").await else { return };
    let p = &db.pool;
    let waiting_k = kpost(A, "3kaaaaaaaaaa2");
    let plain_k = kpost(A, "3kbbbbbbbbbb2");
    let young_k = kpost(A, "3kcccccccccc2");
    let waiting_p = post(A);
    // (subject, state, waiting on the PDS, age in minutes)
    for (subject, state, waiting, age) in [
        (waiting_k.clone(), "restoring", true, 120),
        (plain_k.clone(), "restoring", false, 120),
        (young_k.clone(), "restoring", true, 50),
        (waiting_p.clone(), "restoring", true, 120),
        (B.to_string(), "removing", false, 120),
    ] {
        sqlx::query(
            "INSERT INTO takedowns (subject, state, last_answer, attempts, waiting_since, changed_at) \
             VALUES ($1, $2, 'failed', 3, CASE WHEN $3 THEN now() - interval '3 hours' END, now() - make_interval(mins => $4))",
        )
        .bind(subject)
        .bind(state)
        .bind(waiting)
        .bind(age)
        .execute(p)
        .await
        .expect("takedown");
    }
    // (failing public, failing kryphocron, overdue public, overdue kryphocron)
    async fn counts(p: &sqlx::PgPool) -> (i64, i64, i64, i64) {
        let count = |sql: String| async move { sqlx::query_scalar::<_, i64>(&sql).fetch_one(p).await.expect("count") };
        (
            count(super::takedowns::failing_sql(Role::Public)).await,
            count(super::takedowns::failing_sql(Role::Kryphocron)).await,
            count(super::takedowns::overdue_sql(Role::Public)).await,
            count(super::takedowns::overdue_sql(Role::Kryphocron)).await,
        )
    }
    // Failing: the waiting and the plain kryphocron rows, the public post
    // and the account; the 50-minute row not yet. None of them overdue.
    assert_eq!(counts(p).await, (2, 2, 0, 0));
    let f = super::takedowns::figures(p).await.expect("figures");
    assert_eq!((f.failing, f.kryphocron.failing), (4, 2));
    // The next attempt answers from the PDS: no longer failing. Not
    // waiting, the account is overdue instead; waiting, the post is
    // neither.
    sqlx::query("UPDATE takedowns SET last_answer = 'transient' WHERE subject = $1").bind(B).execute(p).await.expect("recover");
    sqlx::query("UPDATE takedowns SET last_answer = 'takedown' WHERE subject = $1").bind(&waiting_p).execute(p).await.expect("recover");
    assert_eq!(counts(p).await, (0, 2, 1, 0));
    // A finished step clears the answer; a fresh cycle restarts the hour.
    sqlx::query("UPDATE takedowns SET last_answer = NULL WHERE subject = $1").bind(&plain_k).execute(p).await.expect("clear");
    sqlx::query("UPDATE takedowns SET changed_at = now() WHERE subject = $1").bind(&waiting_k).execute(p).await.expect("flip");
    assert_eq!(counts(p).await, (0, 0, 1, 1));
    // Past the hour, the young one counts.
    sqlx::query("UPDATE takedowns SET changed_at = now() - interval '61 minutes' WHERE subject = $1").bind(&young_k).execute(p).await.expect("age");
    assert_eq!(counts(p).await, (0, 1, 1, 1));
    db.drop_db().await;
}

/// 0070's view, before roles.
const VIEW_0070: &str = "CREATE OR REPLACE VIEW enforced_labels AS \
  SELECT subject, val FROM labels WHERE val IN ('!takedown', '!hide') \
  UNION ALL \
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END \
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src \
  WHERE NOT e.neg AND e.verified AND (e.exp IS NULL OR e.exp > now()) \
    AND ((e.val = '!takedown') OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:') OR (e.val = '!hide' AND left(e.uri, 5) = 'at://'))";

async fn exec(pool: &PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// 0072 over a database at 0071 with a public source's two takedowns, of a
/// public post and of a kryphocron post: every source reads public, the
/// view keeps the first and not the second, and the first start restores
/// the second. Applied again it changes nothing (one constraint), and with
/// its record removed the earlier release's migrations are consistent.
#[tokio::test]
async fn migration_0072_over_0071() {
    let Some(db) = fresh_db("moderation_migration_0072").await else { return };
    let p = &db.pool;
    // 0130 appended a column, which a replace cannot drop.
    exec(p, "DROP VIEW enforced_labels").await;
    exec(p, VIEW_0070).await;
    exec(p, "ALTER TABLE moderation_sources DROP COLUMN role").await;
    exec(p, "DELETE FROM _sqlx_migrations WHERE version = 72").await;
    let kryphocron_post = kpost(A, "3kaaaaaaaaaa2");
    sqlx::query("INSERT INTO moderation_sources (did) VALUES ($1)").bind(PUBLIC).execute(p).await.expect("source");
    for subject in [post(A), kryphocron_post.clone()] {
        put(p, PUBLIC, &subject, "!takedown", "NULL").await;
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(&subject).execute(p).await.expect("takedown");
    }
    assert_eq!(enforced(p, &kryphocron_post).await, ["!takedown"], "before 0072 it applied");

    crate::db::migrations::MIGRATOR.run(p).await.expect("0072 applies");
    let roles: Vec<String> = sqlx::query_scalar("SELECT role FROM moderation_sources").fetch_all(p).await.expect("roles");
    assert_eq!(roles, ["public"]);
    assert_eq!(enforced(p, &post(A)).await, ["!takedown"]);
    assert!(enforced(p, &kryphocron_post).await.is_empty());
    let left = reconciler(p).reconcile_all(&[]).await.expect("start").left;
    assert_eq!(left, std::slice::from_ref(&kryphocron_post));
    let state = |s: String| async move { sqlx::query_scalar::<_, String>("SELECT state FROM takedowns WHERE subject = $1").bind(s).fetch_one(p).await.expect("state") };
    assert_eq!(state(post(A)).await, "active");
    assert_eq!(state(kryphocron_post).await, "restoring");

    exec(p, "DELETE FROM _sqlx_migrations WHERE version = 72").await;
    crate::db::migrations::MIGRATOR.run(p).await.expect("0072 again");
    let checks: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_constraint WHERE conrelid = 'moderation_sources'::regclass AND contype = 'c'")
        .fetch_one(p)
        .await
        .expect("constraints");
    assert_eq!(checks, 1);

    // Back to the release before 0072: the later records go too.
    exec(p, "DELETE FROM _sqlx_migrations WHERE version >= 72").await;
    let earlier: Vec<_> = crate::db::migrations::known_migrations(&crate::db::migrations::MIGRATOR).into_iter().filter(|m| m.version < 72).collect();
    let plan = crate::db::migrations::plan(&earlier, &crate::db::migrations::applied_migrations(p).await.expect("applied"));
    assert!(!plan.is_inconsistent() && plan.pending.is_empty(), "{plan:?}");
    db.drop_db().await;
}

/// Outside the moderation and admin modules, no code but tests names
/// `external_labels`: the gate reads `enforced_labels`, which carries no
/// source, and the one client reader of the services' stored labels is
/// `shown`, inside this module, whose callers the next scan pins.
#[test]
fn only_moderation_and_admin_read_external_labels() {
    let mut found = Vec::new();
    for (rel, code) in non_test_code() {
        if rel.starts_with("moderation/") || rel.starts_with("admin/") {
            continue;
        }
        if code.contains("external_labels") {
            found.push(rel);
        }
    }
    assert!(found.is_empty(), "{found:?}");
}

/// Every `.rs` file under `src/` that is not a test file, as its path under
/// `src/` and its text before the first `#[cfg(test)]`.
fn non_test_code() -> Vec<(String, String)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk(&src, &mut files);
    let mut out = Vec::new();
    for path in files {
        let rel = path.strip_prefix(&src).expect("under src").to_string_lossy().replace('\\', "/");
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        let test_file = rel.split('/').any(|c| c == "tests") || name.ends_with("tests.rs") || name == "testing.rs" || name == "test_support.rs";
        if test_file {
            continue;
        }
        let text = std::fs::read_to_string(&path).expect("read");
        let code = text.split("#[cfg(test)]").next().unwrap_or_default().to_string();
        out.push((rel, code));
    }
    out
}

/// Where `files` name the shown-labels reader outside the moderation
/// module and tests, other than in the private handlers' decoration pass:
/// the module may be named only in `private_tier/handlers.rs`, and
/// `kryphocron_labels` only inside its `stored_labels`.
fn shown_label_readers(files: &[(String, String)]) -> Vec<String> {
    const HANDLERS: &str = "private_tier/handlers.rs";
    const PASS: &str = "async fn stored_labels(";
    const HYDRATION: &str = "hydration/mod.rs";
    const LOAD: &str = "pub async fn load_labels(";
    let mut found = Vec::new();
    for (rel, code) in files {
        if rel.starts_with("moderation/") {
            continue;
        }
        let names_module = code.contains("shown::") || code.contains("moderation::shown");
        let calls: Vec<usize> = code.match_indices("kryphocron_labels").map(|(i, _)| i).collect();
        // The public views' one reader: `load_labels` reads the public
        // services' labels, and nothing else of the module.
        if rel == HYDRATION {
            let body = code.find(LOAD).map(|start| (start, code[start..].find("\n    }\n").map_or(code.len(), |end| start + end)));
            let names: Vec<usize> = code.match_indices("shown::").map(|(i, _)| i).collect();
            let stray = names.iter().any(|i| !code[*i..].starts_with("shown::service_labels(") || !body.is_some_and(|(start, end)| (start..end).contains(i)));
            if stray || !calls.is_empty() {
                found.push(format!("{rel}: outside load_labels"));
            }
            continue;
        }
        // Umbrae's twin labels on hidden posts: `twin_labels` alone.
        if rel == "private_tier/umbrae/takedown.rs" {
            let body = code.find("async fn twin_labels(").map(|start| (start, code[start..].find("
    }
").map_or(code.len(), |end| start + end)));
            let names: Vec<usize> = code.match_indices("kryphocron_labels").map(|(i, _)| i).collect();
            if names.iter().any(|i| !body.is_some_and(|(start, end)| (start..end).contains(i))) {
                found.push(format!("{rel}: outside twin_labels"));
            }
            continue;
        }
        if rel != HANDLERS {
            if names_module || !calls.is_empty() {
                found.push(rel.clone());
            }
            continue;
        }
        let body = code.find(PASS).map(|start| (start, code[start..].find("\n}\n").map_or(code.len(), |end| start + end)));
        if calls.iter().any(|i| !body.is_some_and(|(start, end)| (start..end).contains(i))) {
            found.push(format!("{rel}: outside stored_labels"));
        }
    }
    found
}

/// The services' stored labels reach a client only from the private
/// handlers' decoration pass, `stored_labels`; no public path, Thread Lens
/// or other module names the reader. The scan finds a reader named from a
/// public module, and one outside `stored_labels` in the handlers.
#[test]
fn only_the_decoration_pass_reads_the_shown_labels() {
    let found = shown_label_readers(&non_test_code());
    assert!(found.is_empty(), "{found:?}");
    let handlers = non_test_code().into_iter().find(|(rel, _)| rel == "private_tier/handlers.rs").expect("handlers");
    assert!(handlers.1.matches("kryphocron_labels").count() >= 1, "the decoration pass reads them");

    let public = [("hydration/feed.rs".to_string(), "use crate::moderation::shown::kryphocron_labels;".to_string())];
    assert_eq!(shown_label_readers(&public), ["hydration/feed.rs"]);
    let aliased = [("threadlens/thread.rs".to_string(), "use crate::moderation::shown as s;".to_string())];
    assert_eq!(shown_label_readers(&aliased), ["threadlens/thread.rs"]);
    let outside = [(
        "private_tier/handlers.rs".to_string(),
        "async fn stored_labels(s: &S) {\n    kryphocron_labels(s).await;\n}\nasync fn other() {\n    kryphocron_labels(x).await;\n}\n".to_string(),
    )];
    assert_eq!(shown_label_readers(&outside), ["private_tier/handlers.rs: outside stored_labels"]);
    let inside = [("private_tier/handlers.rs".to_string(), "async fn stored_labels(s: &S) {\n    kryphocron_labels(s).await;\n}\n".to_string())];
    assert!(shown_label_readers(&inside).is_empty());
    let load = |code: &str| [("hydration/mod.rs".to_string(), code.to_string())];
    assert!(shown_label_readers(&load("    pub async fn load_labels(&self) {\n        crate::moderation::shown::service_labels(p).await;\n    }\n")).is_empty());
    assert_eq!(shown_label_readers(&load("    pub async fn other(&self) {\n        crate::moderation::shown::service_labels(p).await;\n    }\n")), ["hydration/mod.rs: outside load_labels"]);
    assert_eq!(shown_label_readers(&load("    pub async fn load_labels(&self) {\n        crate::moderation::shown::kryphocron_labels(p).await;\n    }\n")), ["hydration/mod.rs: outside load_labels"]);
}
