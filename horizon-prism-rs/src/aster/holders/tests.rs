//! The label service's Reveal holders: what is read, what is kept, and who
//! is granted.

use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::moderation::cairn::testing::{Stub, error, json as answer};
use crate::moderation::profiles::testing::{Docs, Records, key};
use crate::test_support::fresh_db;

const C: &str = "did:web:cairn.example";
const D: &str = "did:web:other-cairn.example";
const K: &str = "did:web:twin.cairn.example";
const H1: &str = "did:plc:exampleholderaaaaaaaaaa";
const H2: &str = "did:plc:exampleholderbbbbbbbbbb";
const L1: &str = "did:plc:examplelabeleraaaaaaaaa";

fn service(stub: &Arc<Stub>) -> Arc<LabelService> {
    Arc::new(LabelService {
        did: C.to_string(),
        key: key(),
        docs: Arc::new(Docs),
        calls: Arc::clone(stub) as Arc<dyn crate::moderation::cairn::Calls>,
        records: Arc::new(Records::default()),
        kryphocron: vec![K.to_string()],
        profiles: None,
    })
}

fn holders_answer(holders: &[&str], updated: &str) -> Result<Answer, CallError> {
    answer(200, &json!({"labeler": C, "twin": K, "holders": holders, "updatedAt": updated}))
}

async fn row(pool: &PgPool) -> Option<(Value, DateTime<Utc>)> {
    sqlx::query_as("SELECT value, updated_at FROM worker_state WHERE key = $1").bind(KEY).fetch_optional(pool).await.expect("row")
}

const T1: &str = "2026-11-12T10:00:00.000Z";
const T2: &str = "2026-11-12T11:00:00.000Z";

/// Never read: the label service grants nobody. Read: its holders. The
/// copy survives a restart and every failure; an unchanged answer writes
/// nothing; a changed one replaces the list. The read is a GET of the
/// method on the service's own origin with Prism's token for it, and
/// nothing else.
#[tokio::test]
async fn the_holders_are_read_kept_and_decide() {
    let Some(db) = fresh_db("aster_holders_kept").await else {
        return;
    };
    let p = &db.pool;
    let holders = start(p, Some(C)).await.expect("start");
    assert!(!holders.allows(H1) && holders.cairn_holders().is_none(), "never read: the label service grants nobody");

    let stub = Arc::new(Stub::default());
    let mut reader = Reader::new(p.clone(), holders.clone(), service(&stub));
    stub.answer(GET_REVEAL_HOLDERS, holders_answer(&[H1], T1));
    let kept = reader.read(Instant::now()).await;
    assert_eq!((kept.outcome.as_str(), kept.holders.as_slice(), kept.twin.as_deref()), (outcome::OK, [H1.to_string()].as_slice(), Some(K)));
    let calls = stub.calls_of(GET_REVEAL_HOLDERS);
    assert_eq!(calls.len(), 1);
    let c = &calls[0];
    assert!(!c.post && c.body.is_none());
    assert_eq!(c.url, format!("https://cairn.example/xrpc/{GET_REVEAL_HOLDERS}"), "no labeler parameter");
    assert_eq!((c.claims["iss"].clone(), c.claims["aud"].clone(), c.claims["lxm"].clone()), (json!("did:web:prism.example"), json!(C), json!(GET_REVEAL_HOLDERS)));
    assert_eq!(stub.calls().len(), 1, "nothing else is called");
    assert_eq!(holders.granted_by(H1), Some(Grant::Cairn));
    assert_eq!(holders.granted_by(H2), None);
    assert_eq!(holders.cairn_holders(), Some(vec![H1.to_string()]));
    let (stored, written) = row(p).await.expect("kept");
    assert_eq!((stored["service"].clone(), stored["holders"].clone(), stored["updatedAt"].clone()), (json!(C), json!([H1]), json!(T1)));

    // The same answer again: nothing written.
    stub.answer(GET_REVEAL_HOLDERS, holders_answer(&[H1], T1));
    reader.read(Instant::now()).await;
    assert_eq!(row(p).await.expect("kept").1, written, "an unchanged answer writes nothing");

    // Kept across a restart.
    let again = start(p, Some(C)).await.expect("restart");
    assert!(again.allows(H1) && !again.allows(H2));

    // Failures keep the copy: an error status, a timeout, an answer that
    // does not check, a refusal.
    for (bad, word) in [
        error(500, "InternalServerError", "boom"),
        Err(CallError::Timeout),
        answer(200, &json!({"labeler": D, "holders": [], "updatedAt": T2})),
        error(401, "AuthenticationRequired", "authentication required"),
    ]
    .into_iter()
    .zip([outcome::FAILED, outcome::FAILED, outcome::INVALID, outcome::REFUSED])
    {
        stub.answer(GET_REVEAL_HOLDERS, bad);
        let kept = reader.read(Instant::now()).await;
        assert_eq!(kept.outcome, word);
        assert!(kept.failing_since.is_some());
        assert!(holders.allows(H1), "{word}: the copy is kept");
        let (stored, _) = row(p).await.expect("kept");
        assert_eq!((stored["outcome"].clone(), stored["holders"].clone()), (json!(word), json!([H1])));
    }
    let since = holders.copy().and_then(|c| c.failing_since);

    // A new list: replaced at once, the failing time cleared.
    stub.answer(GET_REVEAL_HOLDERS, holders_answer(&[H2], T2));
    let kept = reader.read(Instant::now()).await;
    assert!(since.is_some() && kept.failing_since.is_none());
    assert!(holders.allows(H2) && !holders.allows(H1), "a revoked holder is refused after the read");
    assert_eq!(row(p).await.expect("kept").0["holders"], json!([H2]));

    // A connect reads only when the last read is a minute old.
    let n = stub.calls_of(GET_REVEAL_HOLDERS).len();
    assert!(!reader.connected(Instant::now()).await);
    assert_eq!(stub.calls_of(GET_REVEAL_HOLDERS).len(), n);
    assert!(reader.connected(Instant::now() + Duration::from_secs(61)).await);
    assert_eq!(stub.calls_of(GET_REVEAL_HOLDERS).len(), n + 1);
    db.drop_db().await;
}

/// While cairn does not serve the method (`404`, `501`): `not_served`, and
/// the label service grants nobody while no answer was ever kept.
#[tokio::test]
async fn not_served_means_nobody_until_an_answer() {
    let Some(db) = fresh_db("aster_holders_not_served").await else {
        return;
    };
    let p = &db.pool;
    let holders = start(p, Some(C)).await.expect("start");
    let stub = Arc::new(Stub::default());
    let mut reader = Reader::new(p.clone(), holders.clone(), service(&stub));
    for status in [404, 501] {
        stub.answer(GET_REVEAL_HOLDERS, error(status, "MethodNotImplemented", "no"));
        let kept = reader.read(Instant::now()).await;
        assert_eq!(kept.outcome, outcome::NOT_SERVED, "{status}");
        assert!(!kept.read());
        assert!(!holders.allows(H1), "{status}: the label service grants nobody");
    }
    assert_eq!(row(p).await.expect("kept").0["outcome"], json!("not_served"));
    db.drop_db().await;
}

/// At the start, a copy of another service, or one kept while no label
/// service is set, is deleted; without a label service nobody is granted.
#[tokio::test]
async fn only_the_configured_services_copy_is_kept() {
    let Some(db) = fresh_db("aster_holders_start").await else {
        return;
    };
    let p = &db.pool;
    let stub = Arc::new(Stub::default());
    let mut reader = Reader::new(p.clone(), start(p, Some(C)).await.expect("start"), service(&stub));
    stub.answer(GET_REVEAL_HOLDERS, holders_answer(&[H1], T1));
    reader.read(Instant::now()).await;
    assert!(row(p).await.is_some());
    let other = start(p, Some(D)).await.expect("other");
    assert!(row(p).await.is_none(), "another service's copy is deleted");
    assert!(!other.allows(H1));
    reader.read(Instant::now()).await;
    let none = start(p, None).await.expect("none");
    assert!(row(p).await.is_none(), "no label service: no copy");
    assert!(none.service().is_none());
    assert!(!none.allows(H1), "no label service: nobody");
    db.drop_db().await;
}

/// What an answer must be to be kept.
#[test]
fn an_answer_is_checked() {
    let ok = |v: Value| read_answer(answer(200, &v), C);
    assert_eq!(ok(json!({"labeler": C, "holders": [H1], "updatedAt": T1})), Read::Answer { holders: vec![H1.to_string()], twin: None, updated_at: T1.to_string() });
    assert!(matches!(ok(json!({"labeler": C, "twin": K, "holders": [], "updatedAt": T1})), Read::Answer { twin: Some(_), .. }));
    for bad in [
        json!({"labeler": D, "holders": [], "updatedAt": T1}),
        json!({"holders": [], "updatedAt": T1}),
        json!({"labeler": C, "updatedAt": T1}),
        json!({"labeler": C, "holders": ["not a did"], "updatedAt": T1}),
        json!({"labeler": C, "holders": [7], "updatedAt": T1}),
        json!({"labeler": C, "holders": [], "updatedAt": "yesterday"}),
        json!({"labeler": C, "holders": []}),
        json!({"labeler": C, "twin": "nope", "holders": [], "updatedAt": T1}),
        json!({"labeler": C, "holders": vec![H1; MAX_HOLDERS + 1], "updatedAt": T1}),
    ] {
        assert!(matches!(ok(bad.clone()), Read::Invalid(_)), "{bad}");
    }
    assert!(matches!(ok(json!({"labeler": C, "holders": vec![H1; MAX_HOLDERS], "updatedAt": T1})), Read::Answer { .. }));
    assert!(matches!(read_answer(Ok(Answer { status: 200, body: b"<html>".to_vec() }), C), Read::Invalid(_)));
    assert_eq!(read_answer(error(401, "AuthenticationRequired", "x"), C), Read::Refused);
    assert_eq!(read_answer(error(501, "MethodNotImplemented", "x"), C), Read::NotServed);
    assert!(matches!(read_answer(error(503, "Unavailable", "x"), C), Read::Failed(_)));
}

/// Health: fine without a label service and while the list reads well; a
/// note before the first read, while it is not served, and for a fresh
/// failure; a warning after an hour of failures, `not_served` excepted.
#[test]
fn the_health_check_follows_the_reads() {
    use crate::admin::health::{Level, reveal_holders_check};

    let now = Utc::now();
    let check = |h: &RevealHolders| reveal_holders_check(Some(h), now);
    let kept = |outcome: &str, read: bool, since: Option<DateTime<Utc>>| Kept {
        service: C.into(),
        holders: vec![H1.into()],
        twin: None,
        updated_at: None,
        fetched_at: read.then_some(now),
        checked_at: Some(now),
        outcome: outcome.into(),
        failing_since: since,
    };
    let long = Some(now - chrono::TimeDelta::hours(2));
    let fresh = Some(now - chrono::TimeDelta::minutes(10));
    assert_eq!(check(&RevealHolders::default()).level, Level::Ok);
    let unread = check(&RevealHolders::new(Some(C), None));
    assert!(unread.level == Level::Info && unread.text.contains("it grants nobody"), "{unread:?}");
    assert_eq!(check(&RevealHolders::new(Some(C), Some(kept(outcome::OK, true, None)))).level, Level::Ok);
    let not_served = check(&RevealHolders::new(Some(C), Some(kept(outcome::NOT_SERVED, false, long))));
    assert!(not_served.level == Level::Info && not_served.text.contains("it grants nobody"), "{not_served:?}");
    let failing = check(&RevealHolders::new(Some(C), Some(kept(outcome::REFUSED, true, long))));
    assert!(failing.level == Level::Amber && failing.text.contains("the last list read is used"), "{failing:?}");
    assert_eq!(check(&RevealHolders::new(Some(C), Some(kept(outcome::FAILED, true, fresh)))).level, Level::Info);
}

/// Each source grants on its own. With a label service: one in its copy
/// is granted (cairn), one in neither is not. A copy kept without a label
/// service grants nobody. An Umbrae labeler group's list grants after the
/// label service's, with or without one; an unread group list grants
/// nobody; a dropped one no longer grants.
#[test]
fn every_source_grants_on_its_own() {
    let now = Utc::now();
    let kept = |holders: &[&str], read: bool| Kept {
        service: C.into(),
        holders: holders.iter().map(|d| (*d).to_string()).collect(),
        twin: None,
        updated_at: None,
        fetched_at: read.then_some(now),
        checked_at: Some(now),
        outcome: outcome::OK.into(),
        failing_since: None,
    };
    let with = RevealHolders::new(Some(C), Some(kept(&[H1], true)));
    assert_eq!(with.granted_by(H1), Some(Grant::Cairn));
    assert_eq!(with.granted_by(H2), None, "in neither");

    let without = RevealHolders::new(None, Some(kept(&[H1], true)));
    assert_eq!(without.granted_by(H1), None, "no label service: no copy grants");
    assert!(without.cairn_holders().is_none());

    with.set_extra(7, Some(kept(&[H1, L1], true)));
    assert_eq!(with.granted_by(H1), Some(Grant::Cairn), "cairn before a labeler group");
    assert_eq!(with.granted_by(L1), Some(Grant::Labeler(7)));
    assert_eq!(with.extras(), [(7, vec![H1.to_string(), L1.to_string()])]);
    without.set_extra(3, Some(kept(&[L1], true)));
    assert_eq!(without.granted_by(L1), Some(Grant::Labeler(3)), "a labeler group grants without a label service");
    without.set_extra(4, Some(kept(&[H2], false)));
    assert_eq!(without.granted_by(H2), None, "an unread group list grants nobody");
    without.set_extra(3, None);
    assert_eq!(without.granted_by(L1), None, "dropped");
    assert_eq!((Grant::Cairn.source(), Grant::Labeler(7).source()), ("cairn", "labeler"));
}
