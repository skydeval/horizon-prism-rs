//! Label requests through the executor: what is sent, what each answer
//! does to the command, and what is written here.

use std::sync::Arc;

use serde_json::{Value, json};

use super::commands::{Actor, AdminCommand, Outcome};
use super::executor::tests::setup;
use crate::aggregations::ScopeSets;
use crate::firehose::backfill::ListedRecord;
use crate::moderation::cairn::testing::{Stub, error, json as answer};
use crate::moderation::cairn::{Answer, CallError};
use crate::moderation::label_service::{EMIT_EVENT, GET_MY_PERMISSIONS, LabelService};
use crate::moderation::profiles::testing::{Docs, Records, key};

const C: &str = "did:web:cairn.example";
const K: &str = "did:web:twin.cairn.example";
const AUTHOR: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const OPERATOR: &str = "did:plc:oooooooooooooooooooooooo";

fn service(stub: &Arc<Stub>, records: Arc<Records>, kryphocron: &[&str]) -> Arc<LabelService> {
    Arc::new(LabelService {
        did: C.to_string(),
        key: key(),
        docs: Arc::new(Docs),
        calls: Arc::clone(stub) as Arc<dyn crate::moderation::cairn::Calls>,
        records,
        kryphocron: kryphocron.iter().map(|s| (*s).to_string()).collect(),
        profiles: None,
    })
}

fn add(subject: &str, val: &str) -> AdminCommand {
    AdminCommand::LabelAdd { subject: subject.to_string(), val: val.to_string() }
}

fn remove(subject: &str, val: &str, source: Option<&str>) -> AdminCommand {
    AdminCommand::LabelRemove { subject: subject.to_string(), val: val.to_string(), source: source.map(str::to_string) }
}

async fn own_labels(pool: &sqlx::PgPool) -> Vec<(String, String)> {
    sqlx::query_as("SELECT subject, val FROM labels ORDER BY subject, val").fetch_all(pool).await.expect("labels")
}

fn result(o: &Outcome) -> Value {
    match o {
        Outcome::Done(v) | Outcome::FailedWith(v) => v.clone(),
        Outcome::Failed(e) => json!({"error": e}),
        Outcome::Defer => Value::Null,
    }
}

/// The request: one POST to the service's origin, Prism's token for the
/// service and the method, the body with the record's CID (held here,
/// else its PDS's, else none: nothing sent), the operator or `cli` as the
/// actor, and nothing written here.
#[tokio::test]
async fn the_request_and_nothing_written_here() {
    let Some((db, mut exec, _)) = setup("label_requests_body", ScopeSets::default()).await else { return };
    let p = &db.pool;
    let stub = Arc::new(Stub::default());
    let records = Arc::new(Records::default());
    exec.handlers_mut().labels.service = Some(service(&stub, Arc::clone(&records), &[K]));
    stub.answer(EMIT_EVENT, answer(200, &json!({"id": 123})));
    let post = crate::hydration::testing::post(p, AUTHOR, "3kheld", "held", None, None).await;
    let operator = Actor::Operator(OPERATOR.to_string());
    let done = exec.handlers().execute_row(Some(4711), &add(&post, "porn"), &operator).await;
    let r = result(&done);
    assert!(matches!(done, Outcome::Done(_)), "{r}");
    assert_eq!((r["eventId"].clone(), r["appliedBy"].clone(), r["service"].clone()), (json!(123), json!("service"), json!(C)));
    let calls = stub.calls_of(EMIT_EVENT);
    assert_eq!(calls.len(), 1);
    let c = &calls[0];
    assert!(c.post);
    assert_eq!(c.url, format!("https://cairn.example/xrpc/{EMIT_EVENT}"));
    assert_eq!((c.claims["iss"].clone(), c.claims["aud"].clone(), c.claims["lxm"].clone()), (json!("did:web:prism.example"), json!(C), json!(EMIT_EVENT)));
    let body = c.body.clone().expect("body");
    let external = body["externalId"].as_str().expect("id").to_string();
    assert!(external.starts_with("horizon-prism:4711:") && external.len() == "horizon-prism:4711:".len() + 16, "{external}");
    assert_eq!(
        body,
        json!({
            "event": {"$type": "tools.ozone.moderation.defs#modEventLabel", "createLabelVals": ["porn"], "negateLabelVals": []},
            "subject": {"$type": "com.atproto.repo.strongRef", "uri": post, "cid": "bafy3kheld"},
            "createdBy": "did:web:prism.example",
            "modTool": {"name": "horizon-prism", "meta": {"actor": OPERATOR}},
            "externalId": external,
        })
    );
    assert!(own_labels(p).await.is_empty(), "nothing written here");

    // From the CLI, an account's takedown: a repoRef, the actor `cli`.
    exec.handlers().execute_row(Some(1), &add(AUTHOR, "!takedown"), &Actor::Cli).await;
    let body = stub.calls_of(EMIT_EVENT).last().and_then(|c| c.body.clone()).expect("body");
    assert_eq!(body["event"], json!({"$type": "tools.ozone.moderation.defs#modEventTakedown"}));
    assert_eq!(body["subject"], json!({"$type": "com.atproto.admin.defs#repoRef", "did": AUTHOR}));
    assert_eq!(body["modTool"]["meta"]["actor"], "cli");

    // A record not held: its PDS's CID; then none: nothing sent.
    let far = format!("at://{AUTHOR}/app.bsky.feed.post/3kfar");
    *records.0.lock().expect("lock") = Some(Ok(Some(ListedRecord { uri: far.clone(), cid: "bafypds".into(), value: json!({}) })));
    exec.handlers().execute_row(Some(2), &add(&far, "porn"), &Actor::Cli).await;
    assert_eq!(stub.calls_of(EMIT_EVENT).last().and_then(|c| c.body.clone()).expect("body")["subject"]["cid"], "bafypds");
    *records.0.lock().expect("lock") = Some(Ok(None));
    let sent = stub.calls_of(EMIT_EVENT).len();
    let none = exec.handlers().execute_row(Some(3), &add(&format!("at://{AUTHOR}/app.bsky.feed.post/3knone"), "porn"), &Actor::Cli).await;
    assert!(result(&none)["error"].as_str().expect("words").contains("cannot find this record's current version"));
    assert_eq!(stub.calls_of(EMIT_EVENT).len(), sent, "nothing sent");

    // A removal names a stored label row's CID; `!takedown`'s is a reversal.
    sqlx::query("INSERT INTO external_labels (src, uri, cid, val, neg, cts, verified, seq) VALUES ($1, $2, 'bafyrow', 'porn', false, now(), true, 1)")
        .bind(C)
        .bind(&far)
        .execute(p)
        .await
        .expect("row");
    exec.handlers().execute_row(Some(5), &remove(&far, "porn", Some("service")), &Actor::Cli).await;
    let body = stub.calls_of(EMIT_EVENT).last().and_then(|c| c.body.clone()).expect("body");
    assert_eq!(body["subject"]["cid"], "bafyrow");
    assert_eq!(body["event"]["negateLabelVals"], json!(["porn"]));
    exec.handlers().execute_row(Some(6), &remove(AUTHOR, "!takedown", Some("service")), &Actor::Cli).await;
    let body = stub.calls_of(EMIT_EVENT).last().and_then(|c| c.body.clone()).expect("body");
    assert_eq!(body["event"], json!({"$type": "tools.ozone.moderation.defs#modEventReverseTakedown"}));
    // Two sends of one command id carry different ids.
    exec.handlers().execute_row(Some(6), &remove(AUTHOR, "!takedown", Some("service")), &Actor::Cli).await;
    let ids: Vec<Value> = stub.calls_of(EMIT_EVENT).iter().rev().take(2).map(|c| c.body.clone().expect("body")["externalId"].clone()).collect();
    assert_ne!(ids[0], ids[1]);
    db.drop_db().await;
}

/// Each answer's command state and words.
#[tokio::test]
async fn each_answer_settles_the_command() {
    let Some((db, mut exec, _)) = setup("label_requests_answers", ScopeSets::default()).await else { return };
    let stub = Arc::new(Stub::default());
    exec.handlers_mut().labels.service = Some(service(&stub, Arc::default(), &[K]));
    let cases: Vec<(Result<Answer, CallError>, bool, &str)> = vec![
        (answer(200, &json!({"id": 1})), true, "Sent to did:web:cairn.example. It shows here when the service's label stream brings it."),
        (error(400, "InvalidRequest", "the subject is already taken down"), true, "already has a takedown on it."),
        (error(400, "DuplicateExternalId", "x"), false, "which Prism never repeats: nothing was done. Try again."),
        (error(400, "LabelerRetired", "x"), false, "labeler is retired"),
        (error(400, "UseTakedownEvent", "use a takedown"), false, "refused the request's form (UseTakedownEvent): use a takedown"),
        (error(400, "InvalidRequest", "odd"), false, "refused it: odd"),
        (error(401, "AuthenticationRequired", "your cairn role on this labeler does not include `takedowns`"), false, "Prism's role on did:web:cairn.example lacks `takedowns`: ask its operator to add it."),
        (error(401, "AuthenticationRequired", "authentication required"), false, "adds Prism (did:web:prism.example) to the team"),
        (Ok(Answer { status: 404, body: Vec::new() }), false, "does not take moderation requests at cairn.example."),
        (error(503, "SubjectBusy", "busy"), false, "could not do it now (SubjectBusy): busy. Try again."),
        (Err(CallError::Timeout), false, "did not answer. Whether it acted is not known"),
    ];
    for (a, done, words) in cases {
        stub.answer(EMIT_EVENT, a);
        let o = exec.handlers().execute_row(Some(9), &add(AUTHOR, "!takedown"), &Actor::Cli).await;
        let r = result(&o);
        assert_eq!(matches!(o, Outcome::Done(_)), done, "{words}: {r}");
        let text = if done { r["words"].as_str() } else { r["error"].as_str() }.unwrap_or_default().to_string();
        assert!(text.contains(words), "{words}: {text}");
    }
    stub.answer(EMIT_EVENT, error(400, "InvalidRequest", "the subject is not taken down"));
    let o = exec.handlers().execute_row(Some(9), &remove(AUTHOR, "!takedown", Some("service")), &Actor::Cli).await;
    assert!(matches!(o, Outcome::Done(_)) && result(&o)["words"].as_str().is_some_and(|w| w.contains("nothing to remove")));
    assert!(own_labels(&db.pool).await.is_empty());
    db.drop_db().await;
}

/// An add the service refuses as outside its scope is Prism's own; only
/// that refusal falls back, and never a removal.
#[tokio::test]
async fn out_of_scope_adds_are_applied_here() {
    let Some((db, mut exec, _)) = setup("label_requests_fallback", ScopeSets::default()).await else { return };
    let p = &db.pool;
    let stub = Arc::new(Stub::default());
    exec.handlers_mut().labels.service = Some(service(&stub, Arc::default(), &[K]));
    for message in ["this labeler moderates community members only; report to another labeler", "this labeler does not moderate private posts; report to another labeler"] {
        stub.answer(EMIT_EVENT, error(400, "SubjectOutOfScope", message));
        let o = exec.handlers().execute_row(Some(1), &add(AUTHOR, "porn"), &Actor::Cli).await;
        let r = result(&o);
        assert!(matches!(o, Outcome::Done(_)), "{r}");
        assert_eq!(r["appliedBy"], "prism");
        assert!(r["words"].as_str().expect("words").starts_with("Applied by Prism: outside did:web:cairn.example's scope"));
    }
    assert_eq!(own_labels(p).await, [(AUTHOR.to_string(), "porn".to_string())]);
    // Its removal is local: nothing sent.
    let sent = stub.calls_of(EMIT_EVENT).len();
    assert!(matches!(exec.handlers().execute_row(Some(2), &remove(AUTHOR, "porn", Some("own")), &Actor::Cli).await, Outcome::Done(_)));
    assert!(own_labels(p).await.is_empty());
    assert_eq!(stub.calls_of(EMIT_EVENT).len(), sent);
    // A removal refused so is a failure; other refusals write nothing.
    stub.answer(EMIT_EVENT, error(400, "SubjectOutOfScope", "x"));
    assert!(matches!(exec.handlers().execute_row(Some(3), &remove(AUTHOR, "porn", Some("service")), &Actor::Cli).await, Outcome::FailedWith(_)));
    for a in [error(401, "AuthenticationRequired", "x"), error(400, "InvalidRequest", "x"), error(400, "LabelerRetired", "x"), error(503, "ScopeUnavailable", "x"), Err(CallError::Timeout)] {
        stub.answer(EMIT_EVENT, a);
        assert!(matches!(exec.handlers().execute_row(Some(4), &add(AUTHOR, "porn"), &Actor::Cli).await, Outcome::FailedWith(_)));
    }
    assert!(own_labels(p).await.is_empty());
    db.drop_db().await;
}

/// Refused before sending: a kryphocron record with no kryphocron source,
/// and `!hide` on an account. The CLI's removal deletes Prism's own, then
/// sends.
#[tokio::test]
async fn refusals_before_sending_and_the_clis_removal() {
    let Some((db, mut exec, _)) = setup("label_requests_refusals", ScopeSets::default()).await else { return };
    let p = &db.pool;
    let stub = Arc::new(Stub::default());
    stub.answer(EMIT_EVENT, answer(200, &json!({"id": 1})));
    exec.handlers_mut().labels.service = Some(service(&stub, Arc::default(), &[]));
    let private = format!("at://{AUTHOR}/tools.kryphocron.feed.postPrivate/3k");
    for cmd in [add(&private, "porn"), remove(&private, "porn", Some("service"))] {
        let o = exec.handlers().execute_row(Some(1), &cmd, &Actor::Cli).await;
        assert!(result(&o)["error"].as_str().is_some_and(|e| e.starts_with("No kryphocron moderation service is set up here")), "{o:?}");
    }
    let o = exec.handlers().execute_row(Some(1), &add(AUTHOR, "!hide"), &Actor::Cli).await;
    assert!(result(&o)["error"].as_str().is_some_and(|e| e.starts_with("Prism hides posts, not accounts")));
    assert!(stub.calls().is_empty(), "nothing sent");
    // A public record is sent.
    exec.handlers().execute_row(Some(1), &add(AUTHOR, "porn"), &Actor::Cli).await;
    assert_eq!(stub.calls_of(EMIT_EVENT).len(), 1);
    // The CLI: Prism's own row deleted, and the request sent.
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(AUTHOR).execute(p).await.expect("label");
    let o = exec.handlers().execute_row(Some(2), &remove(AUTHOR, "nudity", None), &Actor::Cli).await;
    assert_eq!(result(&o)["localRemoved"], true);
    assert!(own_labels(p).await.is_empty());
    assert_eq!(stub.calls_of(EMIT_EVENT).len(), 2);
    db.drop_db().await;
}

/// The check: one `getMyPermissions` to the service with its token, never
/// an `emitEvent`; its outcome kept.
#[tokio::test]
async fn the_check_reads_the_permissions_only() {
    let Some((db, mut exec, _)) = setup("label_requests_check", ScopeSets::default()).await else { return };
    let stub = Arc::new(Stub::default());
    exec.handlers_mut().labels.service = Some(service(&stub, Arc::default(), &[K]));
    stub.answer(GET_MY_PERMISSIONS, answer(200, &json!({"labeler": C, "did": "did:web:prism.example", "member": true, "permissions": ["labels.apply", "takedowns"]})));
    let o = exec.handlers().execute_row(Some(1), &AdminCommand::LabelServiceCheck, &Actor::Cli).await;
    assert!(result(&o)["words"].as_str().is_some_and(|w| w.contains("lacks labels.system")), "{o:?}");
    let calls = stub.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].url, format!("https://cairn.example/xrpc/{GET_MY_PERMISSIONS}"));
    assert_eq!((calls[0].claims["aud"].clone(), calls[0].claims["lxm"].clone()), (json!(C), json!(GET_MY_PERMISSIONS)));
    let kept = crate::moderation::label_service::read_check_state(&db.pool, C).await.expect("db").expect("kept");
    assert_eq!(kept.outcome.word(), "missing");
    assert!(kept.since.is_some());
    db.drop_db().await;
}
