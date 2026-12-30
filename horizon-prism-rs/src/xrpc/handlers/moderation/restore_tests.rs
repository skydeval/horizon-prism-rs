//! `getRestoreStates` over HTTP: refusals before any lookup, the two caller
//! lists, each state's fields, the role filter and its order, one
//! statement, `none` revealing nothing, routing, and the lexicon.

use std::sync::atomic::Ordering;

use serde_json::{Value, json};

use super::tests::{OTHER, READY, SERVICE, aud, call, dead_pool, fetcher, labeler_iss, serve, state, token};
use super::*;
use crate::hydration::testing::{exec, set_mode};
use crate::kryphocron_glue::jwt::testing::{StubFetcher, mint, mint_claims, signing_key};
use crate::test_support::fresh_db;
use crate::test_support::noted::Noted;
use crate::xrpc::RateLimits;
use crate::xrpc::auth::moderation_callers;

/// The kryphocron service of these tests.
const K: &str = OTHER;
/// A labeler in neither list, with the same keys.
const STRANGER: &str = "did:plc:ssssssssssssssssssssssss";

fn keys() -> StubFetcher {
    let f = fetcher();
    f.set_key(STRANGER, signing_key(20));
    f.set_label_key(STRANGER, signing_key(21));
    f
}

/// The state with `services` and `kryphocron` as the two lists.
fn lists(pool: &sqlx::PgPool, fetcher: StubFetcher, services: &[&str], kryphocron: &[&str]) -> (AppState, impl Sized + use<>) {
    let (mut s, d) = state(pool, fetcher, services);
    let k: Vec<String> = kryphocron.iter().map(|x| (*x).to_string()).collect();
    s.membership = s.membership.clone().with_kryphocron_services(&k);
    (s, d)
}

fn bucket_of_three(s: &mut AppState) {
    let limits = crate::config::FileConfig::parse("[rate_limits.moderation]\nper_sec = 0.001\nburst = 3\n").expect("parse");
    s.limits = RateLimits::from_config(&limits.rate_limits);
}

fn rs(iss: &str) -> String {
    token(iss, GET_RESTORE_STATES)
}

fn query(subjects: &[String]) -> String {
    format!("?{}", subjects.iter().map(|s| format!("subjects={s}")).collect::<Vec<_>>().join("&"))
}

fn hundred_and_one() -> Vec<String> {
    (0..101).map(|i| format!("did:plc:{i:0>24}")).collect()
}

/// The lexicon's `#restoreState`.
fn restore_state_def() -> Value {
    let text = crate::test_support::repo_text("lexicons/tools/cairn/appview/getRestoreStates.json").expect("in the repository");
    let v: Value = serde_json::from_str(&text).expect("lexicon");
    v["defs"]["restoreState"].clone()
}

/// One answer against the lexicon: every key a property, the required keys
/// there, `state` and `lastAnswer` known values, times ATProto datetimes,
/// and each state's `lastAnswer` and times as the method sends them.
pub(crate) fn conforms(v: &Value) {
    let def = restore_state_def();
    let props = def["properties"].as_object().expect("properties");
    let map = v.as_object().expect("object");
    for key in map.keys() {
        assert!(props.contains_key(key), "{key} is not in #restoreState: {v}");
    }
    for key in def["required"].as_array().expect("required") {
        assert!(map.contains_key(key.as_str().expect("key")), "{key} missing: {v}");
    }
    let known = |field: &str, value: &Value| props[field]["knownValues"].as_array().expect("known").contains(value);
    assert!(known("state", &v["state"]), "{v}");
    if let Some(answer) = map.get("lastAnswer") {
        assert!(known("lastAnswer", answer), "{v}");
    }
    for key in ["changedAt", "updatedAt", "waitingSince", "nextAttemptAt"] {
        if let Some(t) = map.get(key) {
            let t = t.as_str().expect("text");
            assert!(chrono::DateTime::parse_from_rfc3339(t).is_ok() && t.ends_with('Z'), "{key}: {t}");
        }
    }
    let answer = map.get("lastAnswer").and_then(Value::as_str);
    let allowed: &[&str] = match v["state"].as_str().expect("state") {
        "removing" => &["failed"],
        "active" => &[],
        "restoring" => &["takedown", "notFound", "transient", "failed"],
        "restored" => &["found", "deleted", "gone", "notFound", "refused"],
        "abandoned" => &["takedown"],
        _ => {
            assert_eq!(map.len(), 2, "none carries the subject alone: {v}");
            &[]
        }
    };
    match v["state"].as_str() {
        Some("restored" | "abandoned") => assert!(answer.is_some_and(|a| allowed.contains(&a)), "{v}"),
        _ => assert!(answer.is_none_or(|a| allowed.contains(&a)), "{v}"),
    }
    if answer == Some("deleted") {
        assert!(!crate::moderation::subscriber::kryphocron_subject(v["subject"].as_str().expect("subject")), "no kryphocron row reads deleted: {v}");
    }
    let state = v["state"].as_str().expect("state");
    assert!(state == "restoring" || !map.contains_key("waitingSince"), "{v}");
    assert_eq!(map.contains_key("nextAttemptAt"), state == "removing" || state == "restoring", "{v}");
    assert_eq!(map.contains_key("changedAt"), state != "none", "{v}");
}

/// Every refusal before a statement. Nothing is resolved for no
/// token, a caller in neither list (both forms), empty lists, a time claim
/// out of range, or malformed subjects from such callers; a configured
/// caller's other failures are resolved and refused. An empty batch is 200
/// with no statement, as is a kryphocron caller's batch of public subjects;
/// the first statement meets the dead pool.
#[tokio::test]
async fn t1_refusals_come_before_any_lookup() {
    let pool = dead_pool();
    let fetcher = keys();
    let (configured, _d1) = lists(&pool, fetcher.clone(), &[SERVICE], &[K]);
    let (empty, _d2) = lists(&pool, fetcher.clone(), &[], &[]);
    let (base, empty_base) = (serve(configured).await, serve(empty).await);
    let malformed = [
        query(&hundred_and_one()),
        "?subjects=at://alice.example/app.bsky.feed.post/3kaaaaaaaaaa2".to_string(),
        format!("?subjects=at://{READY}"),
        "?subjects=not-a-did".to_string(),
    ];
    for q in std::iter::once(String::new()).chain(malformed.iter().cloned()) {
        let (status, cache, v) = call(&base, GET_RESTORE_STATES, &q, None).await;
        assert_eq!((status, v["error"].as_str(), cache), (401, Some("AuthRequired"), None), "{q}");
        for t in [rs(STRANGER), mint(&signing_key(20), STRANGER, &aud(), Some(GET_RESTORE_STATES))] {
            let (status, _, v) = call(&base, GET_RESTORE_STATES, &q, Some(&t)).await;
            assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{q}");
        }
        for iss in [SERVICE, K] {
            let (status, _, v) = call(&empty_base, GET_RESTORE_STATES, &q, Some(&rs(iss))).await;
            assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "empty lists {q}");
        }
    }
    let huge = mint_claims(&signing_key(21), &json!({"iss": labeler_iss(SERVICE), "aud": aud(), "lxm": GET_RESTORE_STATES, "iat": u64::MAX - 5, "exp": u64::MAX - 1}));
    let (status, _, _) = call(&base, GET_RESTORE_STATES, "", Some(&huge)).await;
    assert_eq!(status, 401);
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), 0, "nothing resolved");

    // Resolved, then refused: another method's token either way, a labeler
    // `aud`, a window over an hour, a bad signature with malformed subjects.
    let now = chrono::Utc::now().timestamp();
    let claims = |aud: String, lxm: &str, window: i64| mint_claims(&signing_key(21), &json!({"iss": labeler_iss(SERVICE), "aud": aud, "lxm": lxm, "iat": now, "exp": now + window}));
    for (method, t) in [
        (GET_RESTORE_STATES, token(SERVICE, GET_MEMBERSHIPS)),
        (GET_MEMBERSHIPS, rs(SERVICE)),
        (GET_RESTORE_STATES, claims(format!("{}#atproto_labeler", aud()), GET_RESTORE_STATES, 60)),
        (GET_RESTORE_STATES, claims(aud(), GET_RESTORE_STATES, 3_601)),
    ] {
        let (status, _, v) = call(&base, method, "", Some(&t)).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")), "{method}");
    }
    let forged = mint(&signing_key(9), &labeler_iss(SERVICE), &aud(), Some(GET_RESTORE_STATES));
    let (status, _, _) = call(&base, GET_RESTORE_STATES, &malformed[0], Some(&forged)).await;
    assert_eq!(status, 401);
    assert!(fetcher.calls.load(Ordering::SeqCst) >= 1, "the configured issuer is resolved");

    // Served with no statement: an empty batch from either list, and a
    // kryphocron caller's batch of public subjects, each none.
    for (iss, q) in [(SERVICE, ""), (K, ""), (SERVICE, "?subjects=")] {
        let (status, cache, v) = call(&base, GET_RESTORE_STATES, q, Some(&rs(iss))).await;
        if q.is_empty() {
            assert_eq!((status, cache.as_deref(), v), (200, Some(CACHE_CONTROL), json!({"states": []})), "{iss}");
        } else {
            assert_eq!(status, 400, "an empty subject is malformed: {v}");
        }
    }
    let public = [READY.to_string(), format!("at://{READY}/app.bsky.feed.post/3kaaaaaaaaaa2")];
    let (status, _, v) = call(&base, GET_RESTORE_STATES, &query(&public), Some(&rs(K))).await;
    assert_eq!((status, v), (200, json!({"states": [{"subject": public[0], "state": "none"}, {"subject": public[1], "state": "none"}]})));
    // Malformed subjects from a caller of either list: 400, after auth.
    for iss in [SERVICE, K] {
        for q in &malformed {
            let (status, _, v) = call(&base, GET_RESTORE_STATES, q, Some(&rs(iss))).await;
            assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{iss} {q}");
        }
    }
    let (status, _, v) = call(&base, GET_RESTORE_STATES, &query(&public), Some(&rs(SERVICE))).await;
    assert_eq!((status, v["error"].as_str()), (500, Some("InternalServerError")), "the statement meets the dead pool: {v}");
}

/// A kryphocron service is admitted here, in both forms, and nowhere
/// else; each list alone admits only its own DIDs; each caller has its own
/// bucket; only `getRestoreStates` takes the second list; a DID in both
/// lists reads as public.
#[tokio::test]
async fn t1a_kryphocron_callers_are_admitted_here_only() {
    use crate::xrpc::rate_limit::SERVED;

    let pool = dead_pool();
    let fetcher = keys();
    let (mut s, _d) = lists(&pool, fetcher.clone(), &[SERVICE], &[K]);
    bucket_of_three(&mut s);
    let m = s.membership.clone();
    let base = serve(s).await;
    for t in [rs(K), mint(&signing_key(20), K, &aud(), Some(GET_RESTORE_STATES))] {
        let (status, _, v) = call(&base, GET_RESTORE_STATES, "", Some(&t)).await;
        assert_eq!((status, v), (200, json!({"states": []})));
    }
    let resolved = fetcher.calls.load(Ordering::SeqCst);
    for t in [token(K, GET_MEMBERSHIPS), mint(&signing_key(20), K, &aud(), Some(GET_MEMBERSHIPS))] {
        let (status, _, v) = call(&base, GET_MEMBERSHIPS, "", Some(&t)).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("InvalidToken")));
    }
    let (status, _, _) = call(&base, "app.bsky.feed.getTimeline", "", Some(&token(K, "app.bsky.feed.getTimeline"))).await;
    assert_eq!(status, 401);
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), resolved, "refused before any lookup");
    // One more call spends K's bucket; the public service's is its own.
    let (status, _, _) = call(&base, GET_RESTORE_STATES, "", Some(&rs(K))).await;
    assert_eq!(status, 200);
    let (status, _, v) = call(&base, GET_RESTORE_STATES, "", Some(&rs(K))).await;
    assert_eq!((status, v["error"].as_str()), (429, Some("RateLimitExceeded")));
    let (status, _, _) = call(&base, GET_RESTORE_STATES, "", Some(&rs(SERVICE))).await;
    assert_eq!(status, 200, "the public service's bucket is its own");

    // Each list alone.
    let (k_off, _d3) = lists(&pool, fetcher.clone(), &[SERVICE], &[]);
    let (p_off, _d4) = lists(&pool, fetcher.clone(), &[], &[K]);
    let (k_off, p_off) = (serve(k_off).await, serve(p_off).await);
    let before = fetcher.calls.load(Ordering::SeqCst);
    let (status, _, _) = call(&k_off, GET_RESTORE_STATES, "", Some(&rs(K))).await;
    assert_eq!(status, 401);
    assert_eq!(fetcher.calls.load(Ordering::SeqCst), before, "refused before any lookup");
    let (status, _, _) = call(&p_off, GET_RESTORE_STATES, "", Some(&rs(SERVICE))).await;
    assert_eq!(status, 401);

    // The caller table: the second list for this method alone.
    let methods: Vec<&str> = SERVED.iter().filter(|x| x.family == Family::Moderation).map(|x| x.nsid).chain(["tools.cairn.appview.notYetBuilt"]).collect();
    assert!(methods.contains(&GET_RESTORE_STATES) && methods.contains(&GET_MEMBERSHIPS));
    for method in methods {
        let [first, second] = moderation_callers(&m, method);
        assert_eq!(first, [SERVICE.to_string()], "{method}");
        let want: &[String] = if method == GET_RESTORE_STATES { &m.kryphocron_services } else { &[] };
        assert_eq!(second, want, "{method}");
    }
    // A DID in both lists reads as public.
    let both = MembershipSettings::default().with_moderation_services(&[SERVICE.to_string()]).with_kryphocron_services(&[SERVICE.to_string(), K.to_string()]);
    assert_eq!((caller_role(&both, SERVICE), caller_role(&both, K)), (Role::Public, Role::Kryphocron));
}

/// Seed `subject`'s row in `state`, with `sources`.
async fn seed(pool: &sqlx::PgPool, subject: &str, state: &str, sources: &[&str], extra: &str) {
    let sources: Vec<String> = sources.iter().map(|x| (*x).to_string()).collect();
    sqlx::query(
        "INSERT INTO takedowns (subject, state, sources, changed_at, updated_at, not_before) \
         VALUES ($1, $2, $3, '2026-11-01T10:00:00.123Z', '2026-11-01T10:05:00.456Z', '2026-11-01T11:00:00Z')",
    )
    .bind(subject)
    .bind(state)
    .bind(&sources)
    .execute(pool)
    .await
    .expect("row");
    if !extra.is_empty() {
        sqlx::query(&format!("UPDATE takedowns SET {extra} WHERE subject = $1")).bind(subject).execute(pool).await.expect("extra");
    }
}

/// A row in each state, each field as the lexicon says; none; first
/// asked order, each once; 100 answered and 101 refused; malformed
/// subjects refused after auth; a taken-down caller served.
#[tokio::test]
async fn t2_each_state_and_its_fields() {
    let Some(db) = fresh_db("restore_states_t2").await else {
        return;
    };
    let p = &db.pool;
    let (s, _d) = lists(p, fetcher(), &[SERVICE], &[K]);
    let base = serve(s).await;
    let post = |rkey: &str| format!("at://{READY}/app.bsky.feed.post/{rkey}");
    seed(p, &post("3kremoving22"), "removing", &[SERVICE], "last_answer = 'failed'").await;
    seed(p, &post("3kactive2222"), "active", &[SERVICE], "").await;
    seed(p, &post("3krestoring2"), "restoring", &[SERVICE], "last_answer = 'not_found', waiting_since = '2026-11-01T10:30:00Z'").await;
    seed(p, &post("3krestored22"), "restored", &[SERVICE], "last_answer = 'found'").await;
    seed(p, &post("3kabandoned2"), "abandoned", &[SERVICE], "last_answer = 'takedown', waiting_since = '2026-10-31T10:00:00Z', last_error = 'x'").await;
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{SERVICE}', '!takedown')")).await;
    let absent = post("3kabsent2222");
    let asked = [
        post("3kremoving22"),
        post("3kactive2222"),
        absent.clone(),
        post("3krestoring2"),
        post("3kactive2222"),
        post("3krestored22"),
        post("3kabandoned2"),
    ];
    let (status, cache, v) = call(&base, GET_RESTORE_STATES, &query(&asked), Some(&rs(SERVICE))).await;
    assert_eq!((status, cache.as_deref()), (200, Some(CACHE_CONTROL)), "{v}");
    let (changed, updated, next) = ("2026-11-01T10:00:00.123Z", "2026-11-01T10:05:00.456Z", "2026-11-01T11:00:00.000Z");
    assert_eq!(
        v["states"],
        json!([
            {"subject": post("3kremoving22"), "state": "removing", "lastAnswer": "failed", "changedAt": changed, "updatedAt": updated, "nextAttemptAt": next},
            {"subject": post("3kactive2222"), "state": "active", "changedAt": changed, "updatedAt": updated},
            {"subject": absent, "state": "none"},
            {"subject": post("3krestoring2"), "state": "restoring", "lastAnswer": "notFound", "changedAt": changed, "updatedAt": updated, "waitingSince": "2026-11-01T10:30:00.000Z", "nextAttemptAt": next},
            {"subject": post("3krestored22"), "state": "restored", "lastAnswer": "found", "changedAt": changed, "updatedAt": updated},
            {"subject": post("3kabandoned2"), "state": "abandoned", "lastAnswer": "takedown", "changedAt": changed, "updatedAt": updated},
        ])
    );
    for state in v["states"].as_array().expect("states") {
        conforms(state);
    }
    // 100 answered; 101 refused.
    let mut hundred = hundred_and_one();
    hundred.pop();
    let (status, _, v) = call(&base, GET_RESTORE_STATES, &query(&hundred), Some(&rs(SERVICE))).await;
    assert_eq!((status, v["states"].as_array().map(Vec::len)), (200, Some(100)));
    for q in [
        query(&hundred_and_one()),
        "?subjects=did:nope".to_string(),
        "?subjects=at://alice.example/app.bsky.feed.post/3kaaaaaaaaaa2".to_string(),
        format!("?subjects=at://{READY}"),
        format!("?subjects=at://{READY}/app.bsky.feed.post"),
    ] {
        let (status, _, v) = call(&base, GET_RESTORE_STATES, &q, Some(&rs(SERVICE))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{q}");
    }
    db.drop_db().await;
}

/// At the read, and in order: neither role reads a row of the other,
/// whatever its `sources`; a DID moved between the lists reads only its
/// current role's rows; a kryphocron caller's batch of public subjects runs
/// no statement; the 400 and the charge do not depend on the role.
#[tokio::test]
async fn t3b_each_role_reads_only_its_kind() {
    let Some(db) = fresh_db("restore_states_t3b_read").await else {
        return;
    };
    let p = &db.pool;
    let kpost = format!("at://{READY}/tools.kryphocron.feed.postPrivate/3kkpost22222");
    let kpost_k = format!("at://{READY}/tools.kryphocron.feed.postPrivate/3kkpost32222");
    seed(p, &kpost, "active", &[SERVICE], "").await;
    seed(p, READY, "restored", &[K], "last_answer = 'found'").await;
    seed(p, &kpost_k, "active", &[K], "").await;
    let (s, _d) = lists(p, fetcher(), &[SERVICE], &[K]);
    let base = serve(s).await;
    let (_, _, v) = call(&base, GET_RESTORE_STATES, &format!("?subjects={kpost}"), Some(&rs(SERVICE))).await;
    assert_eq!(v["states"][0]["state"], "none", "a public caller never reads a kryphocron row");
    let (_, _, v) = call(&base, GET_RESTORE_STATES, &format!("?subjects={READY}&subjects={kpost_k}"), Some(&rs(K))).await;
    assert_eq!((&v["states"][0]["state"], &v["states"][1]["state"]), (&json!("none"), &json!("active")), "{v}");

    // The order, with a bucket of three: a kryphocron caller's 101 public
    // subjects, or a malformed one among them, is 400 and charged; its
    // public subjects alone run no statement, each none, and are charged;
    // the fourth call, whatever it asks, is 429.
    let (mut s, _d3) = lists(p, fetcher(), &[SERVICE], &[K]);
    bucket_of_three(&mut s);
    let limited = serve(s).await;
    let (status, _, _) = call(&limited, GET_RESTORE_STATES, &query(&hundred_and_one()), Some(&rs(K))).await;
    assert_eq!(status, 400);
    let (status, _, _) = call(&limited, GET_RESTORE_STATES, &format!("?subjects={READY}&subjects=nope"), Some(&rs(K))).await;
    assert_eq!(status, 400);
    let noted = Noted::start();
    let (status, _, v) = call(&limited, GET_RESTORE_STATES, &format!("?subjects={READY}&subjects=at://{READY}/app.bsky.feed.post/3kaaaaaaaaaa2"), Some(&rs(K))).await;
    assert_eq!((status, v["states"].as_array().map(|a| a.iter().all(|x| x["state"] == "none"))), (200, Some(true)), "{v}");
    assert!(!noted.take().contains(&"restore_states_statement"));
    drop(noted);
    let (status, _, v) = call(&limited, GET_RESTORE_STATES, &format!("?subjects={READY}"), Some(&rs(K))).await;
    assert_eq!((status, v["error"].as_str()), (429, Some("RateLimitExceeded")));

    // The same DID moved to the public list reads its account restore; moved
    // back, it does not.
    let (moved, _d2) = lists(p, fetcher(), &[SERVICE, K], &[]);
    let moved = serve(moved).await;
    let (_, _, v) = call(&moved, GET_RESTORE_STATES, &format!("?subjects={READY}&subjects={kpost_k}"), Some(&rs(K))).await;
    assert_eq!((&v["states"][0]["state"], &v["states"][1]["state"]), (&json!("restored"), &json!("none")), "{v}");
    db.drop_db().await;
}

/// One statement for a call with a subject of the caller's role, none
/// for an empty one; the statement probes `takedowns_pkey` and reads no
/// other table.
#[tokio::test]
async fn t4_one_statement_on_the_primary_key() {
    let Some(db) = fresh_db("restore_states_t4").await else {
        return;
    };
    let p = &db.pool;
    let (s, _d) = lists(p, fetcher(), &[SERVICE], &[K]);
    let base = serve(s).await;
    let noted = Noted::start();
    let subjects = [READY.to_string(), format!("at://{READY}/app.bsky.feed.post/3kaaaaaaaaaa2"), SERVICE.to_string()];
    let (status, _, _) = call(&base, GET_RESTORE_STATES, &query(&subjects), Some(&rs(SERVICE))).await;
    assert_eq!(status, 200);
    assert_eq!(noted.take().iter().filter(|n| **n == "restore_states_statement").count(), 1);
    call(&base, GET_RESTORE_STATES, "", Some(&rs(SERVICE))).await;
    assert!(!noted.take().contains(&"restore_states_statement"));

    let mut tx = p.begin().await.expect("tx");
    sqlx::query("SET LOCAL enable_seqscan = off").execute(&mut *tx).await.expect("set");
    let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {}", crate::moderation::takedowns::RESTORE_STATES_SQL))
        .bind(&subjects)
        .bind(SERVICE)
        .fetch_one(&mut *tx)
        .await
        .expect("plan");
    tx.rollback().await.expect("rollback");
    let text = plan.to_string();
    assert!(text.contains("takedowns_pkey"), "{text}");
    fn relations(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(m) => {
                if let Some(Value::String(r)) = m.get("Relation Name") {
                    out.push(r.clone());
                }
                m.values().for_each(|x| relations(x, out));
            }
            Value::Array(a) => a.iter().for_each(|x| relations(x, out)),
            _ => {}
        }
    }
    let mut seen = Vec::new();
    relations(&plan, &mut seen);
    assert!(!seen.is_empty() && seen.iter().all(|r| r == "takedowns"), "{seen:?}");
    db.drop_db().await;
}

/// `none` is the same bytes whatever Prism holds: a private post, a
/// public post, a URI never seen, a ready member, and a subject another
/// service took down, for a public caller and a kryphocron one; a row's
/// `last_error` never shows.
#[tokio::test]
async fn t5_none_reveals_nothing() {
    let Some(db) = fresh_db("restore_states_t5").await else {
        return;
    };
    let p = &db.pool;
    const ANOTHER: &str = "did:plc:qqqqqqqqqqqqqqqqqqqqqqqq";
    const MEMBER: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    crate::private_tier::test_rows::insert_post(p, READY, "3kprivate222", None).await;
    let private = format!("at://{READY}/tools.kryphocron.feed.postPrivate/3kprivate222");
    let public = crate::test_support::posts::plain(p, READY, "3kpublic2222", "held").await;
    let never = format!("at://{READY}/app.bsky.feed.post/3knever22222");
    for did in [READY, MEMBER] {
        exec(p, &format!("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ('{did}', 'admin', now(), now())")).await;
    }
    let other = format!("at://{READY}/app.bsky.feed.post/3kother22222");
    seed(p, &other, "active", &[ANOTHER], "").await;
    let kother = format!("at://{READY}/tools.kryphocron.feed.postPrivate/3kkother2222");
    seed(p, &kother, "active", &[ANOTHER], "").await;
    // The caller's own row, with an error text it must not see.
    let own = format!("at://{READY}/app.bsky.feed.post/3kown2222222");
    seed(p, &own, "restoring", &[SERVICE, K], "last_answer = 'transient', last_error = 'https://pds.hidden-host.example: duplicate key value violates unique constraint'").await;
    // A row the public service alone holds on the DID.
    seed(p, READY, "active", &[SERVICE], "").await;
    let (s, _d) = lists(p, fetcher(), &[SERVICE], &[K]);
    let base = serve(s).await;
    let body = |iss: &'static str, subject: String| {
        let base = base.clone();
        async move {
            let (status, _, v) = call(&base, GET_RESTORE_STATES, &format!("?subjects={subject}"), Some(&rs(iss))).await;
            assert_eq!(status, 200, "{v}");
            v.to_string().replace(&subject, "SUBJECT")
        }
    };
    let want = json!({"states": [{"subject": "SUBJECT", "state": "none"}]}).to_string();
    for subject in [private.clone(), public.clone(), never.clone(), MEMBER.to_string(), other.clone()] {
        assert_eq!(body(SERVICE, subject.clone()).await, want, "{subject}");
    }
    // And for the kryphocron caller, besides: the author of the private
    // post, whose row the public service alone holds, and a kryphocron
    // record another service took down.
    for subject in [private, public, never, MEMBER.to_string(), other, READY.to_string(), kother] {
        assert_eq!(body(K, subject.clone()).await, want, "{subject}");
    }
    let (_, _, v) = call(&base, GET_RESTORE_STATES, &format!("?subjects={own}"), Some(&rs(SERVICE))).await;
    let text = v.to_string();
    assert!(text.contains("transient") && !text.contains("hidden-host") && !text.contains("duplicate key"), "{text}");
    db.drop_db().await;
}

/// Kept, served in the moderation family, registered for usage,
/// routed in every public-indexing mode, and charged to the same bucket as
/// `getMemberships`.
#[tokio::test]
async fn t8_routed_and_charged_with_get_memberships() {
    use crate::indexing::PublicMode;
    use crate::xrpc::rate_limit::SERVED;

    assert!(crate::honest_501::KEPT_METHODS.contains(&GET_RESTORE_STATES));
    assert!(crate::honest_501::public_method(GET_RESTORE_STATES).is_none());
    let served = SERVED.iter().find(|x| x.nsid == GET_RESTORE_STATES).expect("served");
    assert_eq!((served.family, served.anonymous), (Family::Moderation, false));
    assert_eq!(crate::xrpc::rate_limit::cost(GET_RESTORE_STATES), 1);

    let pool = dead_pool();
    let (mut s, _d) = lists(&pool, fetcher(), &[SERVICE], &[K]);
    bucket_of_three(&mut s);
    let scope = s.hydrator.scope().clone();
    let base = serve(s).await;
    // Registered once the router is built, whichever test runs first.
    assert!(crate::usage::registered().iter().any(|(n, r)| n == GET_RESTORE_STATES && *r == "app"));
    for mode in [PublicMode::On, PublicMode::Off, PublicMode::Draining, PublicMode::Held, PublicMode::Filling] {
        set_mode(&scope, mode).await;
        let (status, _, v) = call(&base, GET_RESTORE_STATES, "", None).await;
        assert_eq!((status, v["error"].as_str()), (401, Some("AuthRequired")), "{mode:?}");
    }
    for (method, t) in [(GET_MEMBERSHIPS, token(SERVICE, GET_MEMBERSHIPS)), (GET_MEMBERSHIPS, token(SERVICE, GET_MEMBERSHIPS)), (GET_RESTORE_STATES, rs(SERVICE))] {
        let (status, _, v) = call(&base, method, "", Some(&t)).await;
        assert_eq!(status, 200, "{method}: {v}");
    }
    for (method, t) in [(GET_MEMBERSHIPS, token(SERVICE, GET_MEMBERSHIPS)), (GET_RESTORE_STATES, rs(SERVICE))] {
        let (status, _, v) = call(&base, method, "", Some(&t)).await;
        assert_eq!((status, v["error"].as_str()), (429, Some("RateLimitExceeded")), "{method}");
    }
}

/// The lexicon is compiled in, and its two value lists hold every word
/// the method can send.
#[test]
fn t9_the_lexicon_knows_every_word() {
    let def = restore_state_def();
    let known = |field: &str| def["properties"][field]["knownValues"].as_array().expect("known").iter().map(|v| v.as_str().expect("word").to_string()).collect::<Vec<_>>();
    assert_eq!(known("state"), ["removing", "active", "restoring", "restored", "abandoned", "none"]);
    let answers = known("lastAnswer");
    for word in ["found", "deleted", "takedown", "not_found", "gone", "transient", "refused", "failed"] {
        assert!(answers.iter().any(|a| a == crate::moderation::takedowns::answer_word(word)), "{word}");
    }
    assert_eq!(crate::moderation::takedowns::answer_word("not_found"), "notFound");
    for a in [
        crate::moderation::restore::RestoreAnswer::Found,
        crate::moderation::restore::RestoreAnswer::Deleted,
        crate::moderation::restore::RestoreAnswer::TakedownWait,
        crate::moderation::restore::RestoreAnswer::NotFoundWait,
        crate::moderation::restore::RestoreAnswer::Gone,
        crate::moderation::restore::RestoreAnswer::Transient,
    ] {
        assert!(answers.iter().any(|w| w == crate::moderation::takedowns::answer_word(a.as_str())), "{a:?}");
    }
}
