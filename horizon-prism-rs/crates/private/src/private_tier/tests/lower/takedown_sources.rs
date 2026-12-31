//! Who took each takedown down (`takedowns.sources`), through real labels
//! and the reconcile: what a service reads of its own takedowns, the new
//! cycle's reset, the migration's fill, and the worker's `failed`,
//! `changed_at` and answers end to end.

use serde_json::{Value, json};
use sqlx::PgPool;

use super::takedowns::{ALICE, BOB, DAVE, Env, POST, env, post};
use crate::moderation::takedowns::testing::{KRYPHOCRON_SERVICE, SERVICE, SERVICE_2, label, label_from, negate, negate_from, row, run, sources, xrpc};
use crate::moderation::takedowns::{SOURCES_UNION, restore_states};
use crate::firehose::backfill::PrepareError;
use crate::xrpc::handlers::moderation::state_json;
use crate::xrpc::handlers::moderation::testing::conforms;

async fn exec(pool: &PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `subject`'s `sources`, when it has a row.
async fn held(pool: &PgPool, subject: &str) -> Option<Vec<String>> {
    sources(pool, subject).await.map(|r| r.1)
}

/// What `caller` reads of `subject`: its row's state, or `none`.
async fn seen(pool: &PgPool, caller: &str, subject: &str) -> String {
    restore_states(pool, caller, &[subject.to_string()]).await.expect("states").first().map_or_else(|| "none".to_string(), |r| r.state.clone())
}

/// The answer `caller` reads of `subject`, as the method sends it, checked
/// against the lexicon.
async fn answer(pool: &PgPool, caller: &str, subject: &str) -> Value {
    let v = restore_states(pool, caller, &[subject.to_string()])
        .await
        .expect("states")
        .first()
        .map_or_else(|| json!({"subject": subject, "state": "none"}), state_json);
    conforms(&v);
    v
}

/// A post of Dave's, here and on the PDS.
async fn dave_post(e: &Env, rkey: &str) -> String {
    e.put(DAVE, POST, rkey, &post(rkey)).await
}

/// `src`'s verified negation of a `!takedown` it never issued on `subject`.
async fn negation_only(pool: &PgPool, src: &str, subject: &str) {
    sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, '!takedown', true, now(), true, 1)")
        .bind(src)
        .bind(subject)
        .execute(pool)
        .await
        .expect("negation");
}

/// Each situation a caller can be in with a subject, through the labels and
/// the reconcile, never seeded `sources`.
#[tokio::test]
async fn t3_a_caller_sees_only_its_own_takedowns() {
    let Some(e) = env("restore_states_t3").await else {
        return;
    };
    let p = e.pool();

    // Another service's takedown alone; a negation-only label of the
    // caller, in every state of the other's cycle.
    let a = dave_post(&e, "3kvisa222222").await;
    label_from(p, SERVICE_2, &a, "!takedown").await;
    negation_only(p, SERVICE, &a).await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    assert_eq!((seen(p, SERVICE, &a).await, seen(p, SERVICE_2, &a).await), ("none".into(), "removing".into()));
    run(&e.worker).await;
    assert_eq!((seen(p, SERVICE, &a).await, seen(p, SERVICE_2, &a).await), ("none".into(), "active".into()));
    e.pds.get_fails(&a, Some(xrpc(500, "InternalServerError")));
    negate_from(p, SERVICE_2, &a, "!takedown").await;
    e.settle().await;
    assert_eq!((seen(p, SERVICE, &a).await, seen(p, SERVICE_2, &a).await), ("none".into(), "restoring".into()));
    e.pds.get_fails(&a, None);
    exec(p, "UPDATE takedowns SET not_before = now()").await;
    run(&e.worker).await;
    assert_eq!((seen(p, SERVICE, &a).await, seen(p, SERVICE_2, &a).await), ("none".into(), "restored".into()));

    // Both take it down and the caller negates: active.
    let b = dave_post(&e, "3kvisb222222").await;
    label_from(p, SERVICE, &b, "!takedown").await;
    label_from(p, SERVICE_2, &b, "!takedown").await;
    e.settle().await;
    negate_from(p, SERVICE, &b, "!takedown").await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &b).await, "active");
    assert_eq!(sources(p, &b).await, Some(("active".into(), vec![SERVICE.to_string(), SERVICE_2.to_string()])));

    // Only unverified rows: none.
    let c = dave_post(&e, "3kvisc222222").await;
    label(p, &c, "!takedown").await;
    exec(p, &format!("UPDATE external_labels SET verified = false WHERE uri = '{c}'")).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &c).await, "none");

    // A new cycle: the caller's ended (restored, or still restoring), then
    // another service takes it down.
    let d = dave_post(&e, "3kvisd222222").await;
    label(p, &d, "!takedown").await;
    e.settle().await;
    negate(p, &d).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &d).await, "restored");
    label_from(p, SERVICE_2, &d, "!takedown").await;
    e.settle().await;
    assert_eq!((seen(p, SERVICE, &d).await, seen(p, SERVICE_2, &d).await), ("none".into(), "active".into()));
    let d2 = dave_post(&e, "3kvisd322222").await;
    label(p, &d2, "!takedown").await;
    e.settle().await;
    e.pds.get_fails(&d2, Some(xrpc(500, "InternalServerError")));
    negate(p, &d2).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &d2).await, "restoring");
    label_from(p, SERVICE_2, &d2, "!takedown").await;
    e.reconciler.reconcile(std::slice::from_ref(&d2)).await.expect("reconcile");
    assert_eq!((seen(p, SERVICE, &d2).await, seen(p, SERVICE_2, &d2).await), ("none".into(), "removing".into()));

    // A joining service: both read the cycle to its end.
    let f = dave_post(&e, "3kvisf222222").await;
    label(p, &f, "!takedown").await;
    e.settle().await;
    label_from(p, SERVICE_2, &f, "!takedown").await;
    e.settle().await;
    negate(p, &f).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &f).await, "active");
    negate_from(p, SERVICE_2, &f, "!takedown").await;
    e.settle().await;
    assert_eq!((seen(p, SERVICE, &f).await, seen(p, SERVICE_2, &f).await), ("restored".into(), "restored".into()));

    // The label expires: the restore is still the caller's.
    let g = dave_post(&e, "3kvisg222222").await;
    label(p, &g, "!takedown").await;
    e.settle().await;
    exec(p, &format!("UPDATE external_labels SET exp = now() - interval '1 second' WHERE uri = '{g}'")).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &g).await, "restored");

    // A record of an account taken down alone: none (no inference).
    label(p, BOB, "!takedown").await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &format!("at://{BOB}/{POST}/3kbobpost222")).await, "none");
    assert_eq!(seen(p, SERVICE, BOB).await, "active");

    // The caller's rows dropped (a restarted stream's tip): its restore.
    let h = dave_post(&e, "3kvish222222").await;
    label(p, &h, "!takedown").await;
    e.settle().await;
    e.pds.get_fails(&h, Some(xrpc(500, "InternalServerError")));
    exec(p, &format!("DELETE FROM external_labels WHERE uri = '{h}'")).await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &h).await, "restoring");
    e.pds.get_fails(&h, None);
    exec(p, "UPDATE takedowns SET not_before = now()").await;
    run(&e.worker).await;
    assert_eq!(seen(p, SERVICE, &h).await, "restored");

    // Catching up: a takedown only a replaying source wants reads none
    // until its tip.
    let k = dave_post(&e, "3kvisk222222").await;
    label(p, &k, "!takedown").await;
    let done = e.reconciler.reconcile_all(&[SERVICE.to_string()]).await.expect("replaying");
    assert!(done.skipped.get(SERVICE).is_some_and(|s| s.contains(&k)));
    assert_eq!(seen(p, SERVICE, &k).await, "none");
    e.settle().await;
    assert_eq!(seen(p, SERVICE, &k).await, "active");

    // A `!suspend` makes no takedown row.
    label(p, ALICE, "!suspend").await;
    e.settle().await;
    assert_eq!(seen(p, SERVICE, ALICE).await, "none");
    e.db.drop_db().await;
}

/// The kryphocron role through real labels: its service reads its own
/// takedown of a kryphocron record, a public one reads none of it, and the
/// other way round for a DID and a public record; two kryphocron services
/// on one record are each other's `active`; a kryphocron record restore
/// meeting a public account takedown reads `refused`.
#[tokio::test]
async fn t3b_each_role_reads_its_own_rows() {
    const K2: &str = "did:web:other-private-labeler.example";
    let Some(e) = env("restore_states_t3b").await else {
        return;
    };
    let p = e.pool();
    let k = format!("at://{DAVE}/tools.kryphocron.feed.postPrivate/3kkpost22222");
    label(p, &k, "!takedown").await;
    e.settle().await;
    assert_eq!(sources(p, &k).await, Some(("active".into(), vec![KRYPHOCRON_SERVICE.to_string()])));
    assert_eq!((seen(p, KRYPHOCRON_SERVICE, &k).await, seen(p, SERVICE, &k).await), ("active".into(), "none".into()));
    negate(p, &k).await;
    e.settle().await;
    let v = answer(p, KRYPHOCRON_SERVICE, &k).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("restoring"), &json!("notFound")), "{v}");

    let public = dave_post(&e, "3kpublic2222").await;
    for s in [public.as_str(), BOB] {
        label(p, s, "!takedown").await;
    }
    e.settle().await;
    for s in [public.as_str(), BOB] {
        assert_eq!((seen(p, SERVICE, s).await, seen(p, KRYPHOCRON_SERVICE, s).await), ("active".into(), "none".into()), "{s}");
    }

    // Two kryphocron services on one record.
    let mut sources_bound = vec![(SERVICE.to_string(), crate::moderation::subscriber::Role::Public), (KRYPHOCRON_SERVICE.to_string(), crate::moderation::subscriber::Role::Kryphocron)];
    sources_bound.push((K2.to_string(), crate::moderation::subscriber::Role::Kryphocron));
    crate::moderation::sources::sync(p, &sources_bound).await.expect("bind");
    let k2 = format!("at://{DAVE}/tools.kryphocron.feed.postPrivate/3kkpost32222");
    for src in [KRYPHOCRON_SERVICE, K2] {
        sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, '!takedown', false, now(), true, 1)")
            .bind(src)
            .bind(&k2)
            .execute(p)
            .await
            .expect("label");
    }
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    run(&e.worker).await;
    negate_from(p, KRYPHOCRON_SERVICE, &k2, "!takedown").await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    assert_eq!((seen(p, KRYPHOCRON_SERVICE, &k2).await, seen(p, K2, &k2).await), ("active".into(), "active".into()));

    // The `refused` crossing: a kryphocron record of an account a public
    // service takes down.
    let k3 = format!("at://{ALICE}/tools.kryphocron.feed.postPrivate/3kkpost42222");
    label(p, &k3, "!takedown").await;
    label(p, ALICE, "!takedown").await;
    e.settle().await;
    negate(p, &k3).await;
    e.settle().await;
    assert_eq!(answer(p, KRYPHOCRON_SERVICE, &k3).await["lastAnswer"], "refused");
    assert_eq!(seen(p, KRYPHOCRON_SERVICE, &k3).await, "restored");
    assert_eq!((seen(p, SERVICE, ALICE).await, seen(p, KRYPHOCRON_SERVICE, ALICE).await), ("active".into(), "none".into()));
    assert_eq!(seen(p, SERVICE, &k3).await, "none");
    e.db.drop_db().await;
}

/// The reset of a new cycle is the table's: a row entering `removing`
/// again from `restoring`, `restored` or `abandoned`, by the previous release's
/// entering statement or a plain update, starts with no `sources`; nothing else
/// clears them; the union writes only a row that gains a service and never
/// moves `turn`.
#[tokio::test]
async fn t3a_the_trigger_and_the_union() {
    let Some(e) = env("restore_states_t3a").await else {
        return;
    };
    let p = e.pool();
    // The previous release's entering statement, which names no `sources`.
    let entering = "INSERT INTO takedowns (subject, state) SELECT unnest($1::text[]), 'removing' \
         ON CONFLICT (subject) DO UPDATE SET state = 'removing', turn = takedowns.turn + 1, attempts = 0, not_before = now(), \
         last_error = NULL, last_answer = NULL, waiting_since = NULL, changed_at = now(), updated_at = now() \
         WHERE takedowns.state IN ('restoring', 'restored', 'abandoned')";
    let mut subjects = Vec::new();
    for state in ["restoring", "restored", "abandoned", "removing", "active"] {
        let subject = format!("at://{DAVE}/{POST}/3k{state:a<9}2");
        sqlx::query("INSERT INTO takedowns (subject, state, sources) VALUES ($1, $2, '{did:plc:aaaaaaaaaaaaaaaaaaaaaaaa}')").bind(&subject).bind(state).execute(p).await.expect("row");
        subjects.push(subject);
    }
    sqlx::query(entering).bind(&subjects).execute(p).await.expect("entering");
    for (i, s) in subjects.iter().enumerate() {
        let want: Vec<String> = if i < 3 { vec![] } else { vec![ALICE.to_string()] };
        assert_eq!(held(p, s).await, Some(want), "{s}");
    }
    // A plain update into `removing`; one that sets `state` to itself.
    exec(p, &format!("UPDATE takedowns SET state = 'restored', sources = '{{{ALICE}}}' WHERE subject = '{}'", subjects[0])).await;
    exec(p, &format!("UPDATE takedowns SET state = 'removing' WHERE subject = '{}'", subjects[0])).await;
    assert_eq!(held(p, &subjects[0]).await, Some(vec![]));
    exec(p, &format!("UPDATE takedowns SET state = 'restored', sources = '{{{ALICE}}}' WHERE subject = '{}'", subjects[1])).await;
    exec(p, &format!("UPDATE takedowns SET state = state WHERE subject = '{}'", subjects[1])).await;
    assert_eq!(held(p, &subjects[1]).await, Some(vec![ALICE.to_string()]));
    exec(p, "DELETE FROM takedowns").await;

    // Through the worker: removal, flip, finish, backoff and abandon keep
    // `sources`.
    let a = dave_post(&e, "3kunion22222").await;
    label(p, &a, "!takedown").await;
    e.settle().await;
    let theirs = || Some(vec![SERVICE.to_string()]);
    assert_eq!(held(p, &a).await, theirs());
    // A reconcile that adds no one writes nothing.
    let xmin = |s: String| async move { sqlx::query_scalar::<_, String>("SELECT xmin::text FROM takedowns WHERE subject = $1").bind(s).fetch_one(p).await.expect("xmin") };
    let before = xmin(a.clone()).await;
    e.reconciler.reconcile(std::slice::from_ref(&a)).await.expect("reconcile");
    assert_eq!(xmin(a.clone()).await, before);
    let n = sqlx::query(SOURCES_UNION).bind(vec![a.clone()]).bind(vec![SERVICE.to_string()]).execute(p).await.expect("union").rows_affected();
    assert_eq!(n, 0);
    e.pds.get_fails(&a, Some(xrpc(500, "InternalServerError")));
    negate(p, &a).await;
    e.settle().await;
    assert_eq!(sources(p, &a).await, Some(("restoring".into(), vec![SERVICE.to_string()])), "the flip and the backoff keep it");
    e.pds.get_fails(&a, Some(xrpc(400, "RepoTakendown")));
    exec(p, "UPDATE takedowns SET not_before = now()").await;
    run(&e.worker).await;
    exec(p, "UPDATE takedowns SET waiting_since = now() - interval '25 hours', not_before = now()").await;
    run(&e.worker).await;
    assert_eq!(sources(p, &a).await, Some(("abandoned".into(), vec![SERVICE.to_string()])), "abandon keeps it");
    // Taken down again by the other service: a new cycle with it alone.
    label_from(p, SERVICE_2, &a, "!takedown").await;
    e.reconciler.reconcile(std::slice::from_ref(&a)).await.expect("reconcile");
    assert_eq!(sources(p, &a).await, Some(("removing".into(), vec![SERVICE_2.to_string()])));

    // The union never moves `turn`: a removal worked across it still lands.
    let b = dave_post(&e, "3kunionb2222").await;
    label(p, &b, "!takedown").await;
    e.reconciler.reconcile(std::slice::from_ref(&b)).await.expect("reconcile");
    let working = sqlx::query_as::<_, crate::moderation::takedown_worker::Row>("SELECT subject, state, turn, attempts, waiting_since FROM takedowns WHERE subject = $1")
        .bind(&b)
        .fetch_one(p)
        .await
        .expect("row");
    label_from(p, SERVICE_2, &b, "!takedown").await;
    e.reconciler.reconcile(std::slice::from_ref(&b)).await.expect("reconcile");
    e.worker.work(&working).await.expect("removal");
    assert_eq!(sources(p, &b).await, Some(("active".into(), vec![SERVICE.to_string(), SERVICE_2.to_string()])));
    e.db.drop_db().await;
}

/// 0073's fill over rows of each state: a standing row gets its holders in
/// force under their role (one that negated in the cycle is left out); a
/// restore every bound service with a verified `!takedown` row, negated or
/// not; a kryphocron record a public service holds, nothing. Run again it
/// keeps what is written, fills only a restore left empty, and leaves one
/// trigger.
#[tokio::test]
async fn t3a_the_migration_fills_sources() {
    let Some(e) = env("restore_states_fill").await else {
        return;
    };
    let p = e.pool();
    crate::moderation::takedowns::testing::bind(p).await;
    let put = |src: &'static str, uri: String, neg: bool, verified: bool| async move {
        sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, '!takedown', $3, now(), $4, 1)")
            .bind(src)
            .bind(uri)
            .bind(neg)
            .bind(verified)
            .execute(p)
            .await
            .expect("label");
    };
    let row_in = |subject: String, state: &'static str| async move {
        sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, $2)").bind(subject).bind(state).execute(p).await.expect("row");
    };
    let standing = format!("at://{DAVE}/{POST}/3kstanding22");
    put(SERVICE, standing.clone(), false, true).await;
    put(SERVICE_2, standing.clone(), true, true).await;
    row_in(standing.clone(), "active").await;
    let kryphocron = format!("at://{DAVE}/tools.kryphocron.feed.postPrivate/3kkstand2222");
    put(SERVICE, kryphocron.clone(), false, true).await;
    row_in(kryphocron.clone(), "removing").await;
    let restore = format!("at://{DAVE}/{POST}/3krestore222");
    put(SERVICE, restore.clone(), true, true).await;
    put(SERVICE_2, restore.clone(), true, true).await;
    put(KRYPHOCRON_SERVICE, restore.clone(), true, false).await;
    row_in(restore.clone(), "restoring").await;
    for state in ["restored", "abandoned"] {
        let s = format!("at://{DAVE}/{POST}/3k{state:a<9}2");
        put(SERVICE_2, s.clone(), false, true).await;
        row_in(s, state).await;
    }

    let migration = crate::test_support::source::migration("0073_takedown_sources.sql");
    sqlx::raw_sql(&migration).execute(p).await.expect("fill");
    let src = |s: String| async move { sources(p, &s).await.expect("row").1 };
    assert_eq!(src(standing.clone()).await, [SERVICE]);
    assert!(src(kryphocron.clone()).await.is_empty());
    assert_eq!(src(restore.clone()).await, [SERVICE, SERVICE_2]);
    for state in ["restored", "abandoned"] {
        assert_eq!(src(format!("at://{DAVE}/{POST}/3k{state:a<9}2")).await, [SERVICE_2], "{state}");
    }

    // Again: an exact restore keeps its set; one left empty is filled.
    let exact = format!("at://{DAVE}/{POST}/3kexact22222");
    put(SERVICE, exact.clone(), true, true).await;
    negation_only(p, SERVICE_2, &exact).await;
    sqlx::query("INSERT INTO takedowns (subject, state, sources) VALUES ($1, 'restoring', $2)").bind(&exact).bind(vec![SERVICE.to_string()]).execute(p).await.expect("row");
    exec(p, &format!("UPDATE takedowns SET sources = '{{}}' WHERE subject = '{restore}'")).await;
    sqlx::raw_sql(&migration).execute(p).await.expect("again");
    assert_eq!(src(exact).await, [SERVICE]);
    assert_eq!(src(restore).await, [SERVICE, SERVICE_2]);
    assert_eq!(src(standing).await, [SERVICE]);
    let triggers: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'takedowns'::regclass AND NOT tgisinternal").fetch_one(p).await.expect("triggers");
    assert_eq!(triggers, 1);
    e.db.drop_db().await;
}

/// The worker's answers: a step of Prism's own that fails reads `failed`
/// until the next answer replaces it; `active` carries no answer and starts
/// when the removal finishes.
#[tokio::test]
async fn t6_failed_and_when_active_began() {
    let Some(e) = env("restore_states_t6").await else {
        return;
    };
    let p = e.pool();
    let a = dave_post(&e, "3kfailed2222").await;
    exec(p, "CREATE FUNCTION refuse_t6() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused by the test'; END $$").await;
    exec(p, "CREATE TRIGGER refuse_t6 BEFORE DELETE ON posts FOR EACH ROW EXECUTE FUNCTION refuse_t6()").await;
    label(p, &a, "!takedown").await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    let flipped: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT changed_at FROM takedowns").fetch_one(p).await.expect("changed");
    e.worker.run_due(true).await.expect("lane");
    assert_eq!(row(p, &a).await, Some(("removing".into(), Some("failed".into()), false)));
    assert_eq!(answer(p, SERVICE, &a).await["lastAnswer"], "failed");
    exec(p, "DROP TRIGGER refuse_t6 ON posts").await;
    exec(p, "UPDATE takedowns SET not_before = now()").await;
    run(&e.worker).await;
    assert_eq!(row(p, &a).await, Some(("active".into(), None, false)));
    let finished: chrono::DateTime<chrono::Utc> = sqlx::query_scalar("SELECT changed_at FROM takedowns").fetch_one(p).await.expect("changed");
    assert!(finished > flipped, "{finished} after {flipped}");
    let v = answer(p, SERVICE, &a).await;
    assert!(v.get("lastAnswer").is_none() && v.get("nextAttemptAt").is_none(), "{v}");

    // A restore whose fetch is found and whose write fails.
    exec(p, "CREATE TRIGGER refuse_t6 BEFORE INSERT ON posts FOR EACH ROW EXECUTE FUNCTION refuse_t6()").await;
    negate(p, &a).await;
    e.reconciler.reconcile_all(&[]).await.expect("reconcile");
    e.worker.run_due(true).await.expect("lane");
    assert_eq!(row(p, &a).await, Some(("restoring".into(), Some("failed".into()), false)));
    exec(p, "DROP TRIGGER refuse_t6 ON posts").await;
    e.pds.get_fails(&a, Some(xrpc(400, "RepoTakendown")));
    exec(p, "UPDATE takedowns SET not_before = now()").await;
    e.worker.run_due(true).await.expect("lane");
    assert_eq!(row(p, &a).await, Some(("restoring".into(), Some("takedown".into()), true)), "the next answer replaces it");
    e.db.drop_db().await;
}

/// End to end, as the method answers: active; restoring on a takedown
/// answer, with `waitingSince`; abandoned past its window; restored with
/// `found`, `notFound`, `deleted`, `gone` and `refused`; none after the
/// sweep. Every answer matches the lexicon.
#[tokio::test]
async fn t7_each_state_as_answered() {
    let Some(e) = env("restore_states_t7").await else {
        return;
    };
    let p = e.pool();
    let mut uris = Vec::new();
    for rkey in ["3kenda222222", "3kendb222222", "3kendc222222", "3kendd222222"] {
        let u = dave_post(&e, rkey).await;
        label(p, &u, "!takedown").await;
        uris.push(u);
    }
    e.settle().await;
    let v = answer(p, SERVICE, &uris[0]).await;
    assert_eq!(v["state"], "active");
    assert!(v.get("lastAnswer").is_none() && v.get("waitingSince").is_none() && v.get("nextAttemptAt").is_none(), "{v}");

    e.pds.get_fails(&uris[0], Some(xrpc(400, "RepoTakendown")));
    e.pds.remove(&uris[2]);
    e.pds.remove(&uris[3]);
    crate::test_support::posts::tombstone(p, &uris[3], "3kzzzzzzzzzz2").await;
    for u in &uris {
        negate(p, u).await;
    }
    e.settle().await;
    let v = answer(p, SERVICE, &uris[0]).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("restoring"), &json!("takedown")));
    assert!(v.get("waitingSince").is_some() && v.get("nextAttemptAt").is_some(), "{v}");
    assert_eq!(answer(p, SERVICE, &uris[1]).await["lastAnswer"], "found");
    assert_eq!(answer(p, SERVICE, &uris[2]).await["lastAnswer"], "notFound");
    let v = answer(p, SERVICE, &uris[3]).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("restored"), &json!("deleted")));
    exec(p, "UPDATE takedowns SET waiting_since = now() - interval '25 hours', not_before = now() WHERE waiting_since IS NOT NULL").await;
    run(&e.worker).await;
    let v = answer(p, SERVICE, &uris[0]).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("abandoned"), &json!("takedown")));
    assert!(v.get("waitingSince").is_none() && v.get("nextAttemptAt").is_none(), "{v}");
    let v = answer(p, SERVICE, &uris[2]).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("restored"), &json!("notFound")));

    // An account deactivated at the PDS.
    label(p, BOB, "!takedown").await;
    e.settle().await;
    e.pds.prepare_answers(BOB, Some(PrepareError::inactive("deactivated")));
    negate(p, BOB).await;
    e.settle().await;
    assert_eq!(answer(p, SERVICE, BOB).await["lastAnswer"], "gone");
    // A record and its account taken down, the record's negated first.
    let alice = e.put(ALICE, POST, "3kalice22222", &post("a")).await;
    label(p, ALICE, "!takedown").await;
    label(p, &alice, "!takedown").await;
    e.settle().await;
    negate(p, &alice).await;
    e.settle().await;
    let v = answer(p, SERVICE, &alice).await;
    assert_eq!((&v["state"], &v["lastAnswer"]), (&json!("restored"), &json!("refused")));

    // After the sweep: none.
    exec(p, "UPDATE takedowns SET changed_at = now() - interval '8 days' WHERE state IN ('restored', 'abandoned')").await;
    e.worker.sweep().await.expect("sweep");
    for u in &uris {
        assert_eq!(answer(p, SERVICE, u).await, json!({"subject": u, "state": "none"}));
    }
    e.db.drop_db().await;
}
