//! The shown set: the SQL and Rust rules against `Role::takes`, the
//! enforcement values and the expiry rule, the label's exact shape, one
//! label per source and value, and the statement's plan.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::{Row, ShownPost, applies, kryphocron_labels, service_statement, shown, statement};
use crate::moderation::sources;
use crate::moderation::subscriber::Role;
use crate::test_support::{fresh_db, hooks};

const K: &str = "did:web:kryphocron-labeler.example";
const P: &str = "did:plc:pppppppppppppppppppppppp";
const U: &str = "did:plc:uuuuuuuuuuuuuuuuuuuuuuuu";
const INDEXED: &str = "2026-09-26T12:00:00.000Z";
const VALUES: [&str; 5] = ["porn", "!warn", "!takedown", "!suspend", "!hide"];

fn hours(n: i64) -> TimeDelta {
    TimeDelta::hours(n)
}

/// An expiry case: the row's `cts` and `exp` and the post's `stored_at`,
/// relative to `now`, and whether the row applies.
struct Expiry {
    cts: DateTime<Utc>,
    exp: Option<DateTime<Utc>>,
    stored_at: DateTime<Utc>,
    applies: bool,
}

fn expiry_cases(now: DateTime<Utc>) -> Vec<Expiry> {
    vec![
        // No `exp`: always.
        Expiry { cts: now - hours(48), exp: None, stored_at: now - hours(1), applies: true },
        // Given since the version was stored: its own `exp`.
        Expiry { cts: now - hours(2), exp: Some(now + hours(1)), stored_at: now - hours(3), applies: true },
        Expiry { cts: now - hours(2), exp: Some(now - hours(1)), stored_at: now - hours(3), applies: false },
        // Given before it: its duration from `stored_at`, past its own `exp`.
        Expiry { cts: now - hours(30), exp: Some(now - hours(6)), stored_at: now - hours(1), applies: true },
        Expiry { cts: now - hours(30), exp: Some(now - hours(6)), stored_at: now - hours(25), applies: false },
        // Expired before the version was stored: back for its duration.
        Expiry { cts: now - hours(100), exp: Some(now - hours(99)), stored_at: now - TimeDelta::minutes(30), applies: true },
    ]
}

fn row(src: &str, uri: &str, val: &str, cts: DateTime<Utc>, exp: Option<DateTime<Utc>>, at: DateTime<Utc>) -> Row {
    Row { src: src.into(), uri: uri.into(), val: val.into(), cts, exp, at }
}

fn post(uri: &str, cid: &str, stored_at: DateTime<Utc>) -> ShownPost {
    ShownPost { uri: uri.into(), cid: cid.into(), indexed_at: INDEXED.into(), stored_at }
}

/// The expiry rule alone, with an end past chrono's range applying.
#[test]
fn the_expiry_counts_from_the_stored_version() {
    let now = Utc::now();
    for (i, c) in expiry_cases(now).iter().enumerate() {
        assert_eq!(applies(&row(K, "u", "porn", c.cts, c.exp, now), c.stored_at), c.applies, "case {i}");
    }
    let max = DateTime::<Utc>::MAX_UTC;
    assert!(applies(&row(K, "u", "porn", now - hours(2), Some(max - TimeDelta::seconds(1)), now), now), "a shifted end past the range never comes");
    assert!(max.checked_add_signed(hours(2)).is_none());
}

/// One label per source and value whichever rows apply, sorted by source
/// then value, exactly `{src, uri, val, cts}` with `cts` the view's
/// `indexedAt`; keyed by the view's URI and CID.
#[test]
fn one_label_per_source_and_value() {
    let now = Utc::now();
    let uri = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/3kaaaaaaaaaa2";
    let other = "did:web:another-labeler.example";
    let rows = [
        row(K, uri, "porn", now - hours(5), None, now),
        row(K, uri, "porn", now - hours(1), Some(now + hours(1)), now),
        row(K, uri, "porn", now - hours(9), Some(now - hours(8)), now),
        row(K, uri, "!warn", now - hours(3), None, now),
        row(other, uri, "gore", now - hours(3), None, now),
        row(K, uri, "nudity", now - hours(3), Some(now - hours(2)), now),
    ];
    let posts = [post(uri, "bafynew", now - hours(2)), post(uri, "bafyold", now - hours(200))];
    let out = shown(&posts, &rows);
    let label = |src: &str, val: &str| json!({"src": src, "uri": uri, "val": val, "cts": INDEXED});
    let new = &out[&(uri.to_string(), "bafynew".to_string())];
    // `nudity` has run out for both versions; `porn` shows once, whichever
    // of its rows apply.
    assert_eq!(new, &vec![label(other, "gore"), label(K, "!warn"), label(K, "porn")]);
    let old = &out[&(uri.to_string(), "bafyold".to_string())];
    assert_eq!(old, new);
    for l in new {
        let mut keys: Vec<&str> = l.as_object().expect("object").keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["cts", "src", "uri", "val"]);
    }
    // No row applying: no entry.
    let gone = shown(&[post(uri, "bafyx", now - hours(4))], &[row(K, uri, "porn", now - hours(3), Some(now - hours(1)), now)]);
    assert!(gone.is_empty());
}

/// The statement and the Rust rule against `Role::takes`, the enforcement
/// values, negations, verification and expiry, over every combination,
/// each row on a URI of its own.
#[tokio::test]
async fn the_rust_and_sql_rules_agree() {
    let Some(db) = fresh_db("shown_labels_rules").await else { return };
    let p = &db.pool;
    sources::sync(p, &[(K.to_string(), Role::Kryphocron), (P.to_string(), Role::Public)]).await.expect("bind");
    let now = Utc::now();
    let cases = expiry_cases(now);
    let mut posts = Vec::new();
    let mut expected = Vec::new();
    let (mut src, mut uri, mut val, mut neg, mut verified, mut cts, mut exp) = (vec![], vec![], vec![], vec![], vec![], vec![], vec![]);
    let mut n = 0;
    for (role, source) in [(Some(Role::Kryphocron), K), (Some(Role::Public), P), (None, U)] {
        for form in 0..3 {
            for v in VALUES {
                for negated in [false, true] {
                    for ok in [true, false] {
                        for case in &cases {
                            n += 1;
                            let subject = match form {
                                0 => format!("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/3k{n:010}"),
                                1 => format!("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.feed.post/3k{n:010}"),
                                _ => format!("did:plc:{n:024}"),
                            };
                            let shows = role == Some(Role::Kryphocron)
                                && role.is_some_and(|r| r.takes(&subject))
                                && !negated
                                && ok
                                && !matches!(v, "!takedown" | "!suspend" | "!hide")
                                && case.applies;
                            src.push(source.to_string());
                            uri.push(subject.clone());
                            val.push(v.to_string());
                            neg.push(negated);
                            verified.push(ok);
                            cts.push(case.cts);
                            exp.push(case.exp);
                            posts.push(post(&subject, "bafyview", case.stored_at));
                            expected.push(shows);
                        }
                    }
                }
            }
        }
    }
    sqlx::query(
        "INSERT INTO external_labels (src, uri, val, neg, verified, cts, exp, seq) \
         SELECT s, u, v, n, ok, c, e, 1 FROM unnest($1::text[], $2::text[], $3::text[], $4::bool[], $5::bool[], $6::timestamptz[], $7::timestamptz[]) AS x(s, u, v, n, ok, c, e)",
    )
    .bind(&src)
    .bind(&uri)
    .bind(&val)
    .bind(&neg)
    .bind(&verified)
    .bind(&cts)
    .bind(&exp)
    .execute(p)
    .await
    .expect("rows");
    let out = kryphocron_labels(p, &posts).await.expect("labels");
    let mut wrong = Vec::new();
    for ((post, shows), v) in posts.iter().zip(&expected).zip(&val) {
        let got = out.get(&(post.uri.clone(), post.cid.clone()));
        let want = shows.then(|| vec![json!({"src": K, "uri": post.uri, "val": v, "cts": INDEXED})]);
        if got != want.as_ref() {
            wrong.push(format!("{} {v}: {got:?}", post.uri));
        }
    }
    assert!(wrong.is_empty(), "{} of {n}: {wrong:#?}", wrong.len());
    assert_eq!(out.len(), expected.iter().filter(|s| **s).count());
    db.drop_db().await;
}

/// No posts: no statement. With posts and no kryphocron service bound, the
/// statement still runs; an injected failure is an error.
#[tokio::test]
async fn the_statement_runs_for_any_hit_and_only_then() {
    let Some(db) = fresh_db("shown_labels_runs").await else { return };
    let p = &db.pool;
    let key = format!("{}/statement", db.name());
    let runs = hooks::arm(hooks::SHOWN_LABELS_RUN, &key);
    assert!(kryphocron_labels(p, &[]).await.expect("none").is_empty());
    assert_eq!(runs.hits(), 0, "no statement without posts");
    let uri = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.kryphocron.feed.postPrivate/3kaaaaaaaaaa2";
    assert!(kryphocron_labels(p, &[post(uri, "bafy", Utc::now())]).await.expect("unbound").is_empty());
    assert_eq!(runs.hits(), 1, "it runs with no service bound");
    let fail = hooks::arm(hooks::SHOWN_LABELS_FAIL, &key);
    assert!(kryphocron_labels(p, &[post(uri, "bafy", Utc::now())]).await.is_err());
    drop(fail);
    drop(runs);
    db.drop_db().await;
}

/// The statement for 25 URIs over a filled, analysed table probes the
/// partial index and never scans `external_labels` whole.
#[tokio::test]
async fn the_statement_probes_the_uri_index() {
    let Some(db) = fresh_db("shown_labels_plan").await else { return };
    let p = &db.pool;
    sources::sync(p, &[(K.to_string(), Role::Kryphocron), (P.to_string(), Role::Public)]).await.expect("bind");
    exec(
        p,
        &format!(
            "INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) \
             SELECT CASE WHEN g % 2 = 0 THEN '{K}' ELSE '{P}' END, \
                    'at://did:plc:filler' || (g / 4) || '/tools.kryphocron.feed.postPrivate/3k' || g, \
                    CASE g % 3 WHEN 0 THEN 'porn' WHEN 1 THEN '!warn' ELSE 'gore' END, false, now(), true, g \
             FROM generate_series(1, 40000) g"
        ),
    )
    .await;
    exec(p, "ANALYZE external_labels").await;
    exec(p, "ANALYZE moderation_sources").await;
    let uris: Vec<String> = (0..25).map(|i| format!("at://did:plc:filler{i}/tools.kryphocron.feed.postPrivate/3k{}", i * 4)).collect();
    let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {}", statement())).bind(&uris).fetch_one(p).await.expect("explain");
    let mut nodes = Vec::new();
    collect(&plan[0]["Plan"], &mut nodes);
    let on_table: Vec<&Value> = nodes.iter().filter(|n| n["Relation Name"] == "external_labels").copied().collect();
    assert!(!on_table.is_empty(), "{plan}");
    assert!(on_table.iter().all(|n| n["Node Type"] != "Seq Scan"), "no scan of the whole table: {plan}");
    assert!(nodes.iter().any(|n| n["Index Name"] == "external_labels_uri"), "the partial index: {plan}");
    db.drop_db().await;
}

fn collect<'a>(node: &'a Value, out: &mut Vec<&'a Value>) {
    out.push(node);
    for child in node["Plans"].as_array().into_iter().flatten() {
        collect(child, out);
    }
}

async fn exec(pool: &PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

const C: &str = "did:web:cairn.example";
const X: &str = "did:web:other-labeler.example";

#[allow(clippy::too_many_arguments)]
async fn label(p: &PgPool, src: &str, uri: &str, cid: &str, val: &str, neg: bool, verified: bool, exp: &str, seq: i64) {
    sqlx::query(&format!("INSERT INTO external_labels (src, uri, cid, val, neg, cts, exp, verified, seq) VALUES ($1, $2, $3, $4, $5, now() - make_interval(secs => $6), {exp}, $7, $6)"))
        .bind(src)
        .bind(uri)
        .bind(cid)
        .bind(val)
        .bind(neg)
        .bind(seq)
        .bind(verified)
        .execute(p)
        .await
        .expect("label");
}

/// Public views carry the label service's applying labels always, beside
/// Prism's own, and another public service's only when the request names
/// it; a twin's, a negated, an unverified, an expired or an unbound row
/// never; one label per source, subject and value, unsigned. A request
/// naming a service leaves nothing behind for the next.
#[tokio::test]
async fn public_views_carry_the_services_labels() {
    let Some(db) = fresh_db("shown_service_labels").await else { return };
    let p = &db.pool;
    sources::sync(p, &[(C.to_string(), Role::Public), (X.to_string(), Role::Public), (K.to_string(), Role::Kryphocron)]).await.expect("bind");
    let post = crate::hydration::testing::post(p, P, "3kpost", "hello", None, None).await;
    label(p, C, &post, "bafyone", "porn", false, true, "NULL", 3).await;
    label(p, C, &post, "bafytwo", "porn", false, true, "NULL", 1).await;
    label(p, C, &post, "", "!hide", false, true, "NULL", 2).await;
    label(p, C, &post, "", "gore", true, true, "NULL", 4).await;
    label(p, C, &post, "", "nsfl", false, false, "NULL", 5).await;
    label(p, C, &post, "", "spam", false, true, "now() - interval '1 hour'", 6).await;
    label(p, X, &post, "", "rude", false, true, "NULL", 7).await;
    label(p, K, &post, "", "secret", false, true, "NULL", 8).await;
    label(p, U, &post, "", "unbound", false, true, "NULL", 9).await;
    exec(p, &format!("INSERT INTO labels (subject, val) VALUES ('{post}', 'nudity')")).await;
    let subjects = vec![post.clone()];
    let h = crate::hydration::testing::hydrator(p, crate::aggregations::ScopeSets::default()).with_label_service(Some(C.to_string()));
    let vals = |labels: &std::collections::HashMap<String, Vec<Value>>| {
        let mut v: Vec<(String, String)> = labels.get(&post).into_iter().flatten().map(|l| (l["src"].as_str().unwrap_or_default().to_string(), l["val"].as_str().unwrap_or_default().to_string())).collect();
        v.sort();
        v
    };
    let own = crate::hydration::testing::LABELER.to_string();
    let plain = h.load_labels(&subjects).await.expect("labels");
    assert_eq!(vals(&plain), [(own.clone(), "nudity".to_string()), (C.to_string(), "!hide".to_string()), (C.to_string(), "porn".to_string())]);
    let porn = plain[&post].iter().find(|l| l["val"] == "porn").expect("porn");
    assert_eq!(porn["cid"], "bafytwo", "the newest row");
    assert!(porn.get("sig").is_none() && porn.get("ver").is_none());
    let named = crate::moderation::accepted::with_shown(vec![X.to_string()], h.load_labels(&subjects)).await.expect("labels");
    assert!(vals(&named).contains(&(X.to_string(), "rude".to_string())));
    let after = h.load_labels(&subjects).await.expect("labels");
    assert_eq!(vals(&after), vals(&plain), "the next request carries no X label");
    // No label service: only a named one.
    let none = crate::hydration::testing::hydrator(p, crate::aggregations::ScopeSets::default());
    assert_eq!(vals(&none.load_labels(&subjects).await.expect("labels")), [(own.clone(), "nudity".to_string())]);
    let only_x = crate::moderation::accepted::with_shown(vec![X.to_string()], none.load_labels(&subjects)).await.expect("labels");
    assert_eq!(vals(&only_x), [(own, "nudity".to_string()), (X.to_string(), "rude".to_string())]);
    // A public view: getPosts carries them.
    let view = h.get_posts(&crate::hydration::Viewer::anonymous(), &crate::xrpc::pools::Requester::test(), &subjects).await.expect("db").expect("view");
    let labels = view.inner()["posts"][0]["labels"].as_array().cloned().unwrap_or_default();
    assert!(labels.iter().any(|l| l["src"] == C && l["val"] == "porn"), "{labels:?}");
    db.drop_db().await;
}

/// The services' statement over 100 subjects of a filled, analysed table
/// probes the partial index and never scans `external_labels` whole.
#[tokio::test]
async fn the_services_statement_probes_the_uri_index() {
    let Some(db) = fresh_db("shown_service_labels_plan").await else { return };
    let p = &db.pool;
    sources::sync(p, &[(C.to_string(), Role::Public), (P.to_string(), Role::Public)]).await.expect("bind");
    exec(
        p,
        &format!(
            "INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) \
             SELECT CASE WHEN g % 2 = 0 THEN '{C}' ELSE '{P}' END, \
                    'at://did:plc:filler' || (g / 4) || '/app.bsky.feed.post/3k' || g, \
                    CASE g % 3 WHEN 0 THEN 'porn' WHEN 1 THEN '!warn' ELSE 'gore' END, false, now(), true, g \
             FROM generate_series(1, 40000) g"
        ),
    )
    .await;
    exec(p, "ANALYZE external_labels").await;
    exec(p, "ANALYZE moderation_sources").await;
    let uris: Vec<String> = (0..100).map(|i| format!("at://did:plc:filler{i}/app.bsky.feed.post/3k{}", i * 4)).collect();
    let srcs = vec![C.to_string()];
    let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {}", service_statement())).bind(&uris).bind(&srcs).fetch_one(p).await.expect("explain");
    let mut nodes = Vec::new();
    collect(&plan[0]["Plan"], &mut nodes);
    let on_table: Vec<&Value> = nodes.iter().filter(|n| n["Relation Name"] == "external_labels").copied().collect();
    assert!(!on_table.is_empty(), "{plan}");
    assert!(on_table.iter().all(|n| n["Node Type"] != "Seq Scan"), "no scan of the whole table: {plan}");
    assert!(nodes.iter().any(|n| n["Index Name"] == "external_labels_uri"), "the partial index: {plan}");
    let started = std::time::Instant::now();
    let got = super::service_labels(p, &uris, &srcs, Some(C)).await.expect("labels");
    let took = started.elapsed();
    assert!(!got.is_empty());
    assert!(took < std::time::Duration::from_millis(50), "{took:?}");
    db.drop_db().await;
}
