use super::*;
use crate::firehose::backfill::ListedRecord;
use crate::test_support::fresh_db;

const V1: &str = "did:plc:verifier1aaaaaaaaaaaaaaa";
const V2: &str = "did:plc:verifier2aaaaaaaaaaaaaaa";
const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

fn record(subject: &str, handle: &str, name: &str) -> Value {
    json!({"$type": NSID, "subject": subject, "handle": handle, "displayName": name, "createdAt": "2026-11-01T10:00:00.000Z"})
}

fn badge(id: &str, verifiers: &[&str]) -> BadgeConfig {
    BadgeConfig { id: id.into(), name: id.into(), description: String::new(), color: "#112233".into(), icon: String::new(), verifiers: verifiers.iter().map(|d| (*d).to_string()).collect() }
}

#[test]
fn records_are_checked() {
    assert!(parse_record(&record(ALICE, "alice.example.com", "Alice")).is_some());
    assert!(parse_record(&record("alice", "alice.example.com", "Alice")).is_none());
    assert!(parse_record(&record(ALICE, "not a handle", "Alice")).is_none());
    assert!(parse_record(&json!({"subject": ALICE, "handle": "alice.example.com", "createdAt": "2026-11-01T10:00:00Z"})).is_none());
    assert!(parse_record(&json!({"subject": ALICE, "handle": "alice.example.com", "displayName": "A", "createdAt": "then"})).is_none());
}

/// The default badge is first; cairn's verifier, then the setting, then
/// the badges claim in order; a second claim is refused, naming the
/// badge that has it.
#[test]
fn badges_and_claims() {
    let list = vec![badge("mods", &[V2, V1]), BadgeConfig { name: "Checked".into(), ..badge(DEFAULT_BADGE, &[]) }];
    let ordered = badges(&list);
    assert_eq!(ordered.iter().map(|b| b.id.as_str()).collect::<Vec<_>>(), [DEFAULT_BADGE, "mods"]);
    assert_eq!(ordered[0].name, "Checked");
    assert_eq!(badges(&[]), vec![shipped_default()]);
    let map = trusted_map(Some(V1), &[], &list);
    assert_eq!((map[V1].as_str(), map[V2].as_str()), (DEFAULT_BADGE, "mods"), "cairn's verifier wins");

    let mut out = Vec::new();
    config_problems(&VerificationConfig { trusted_verifiers: vec![V1.into()], badges: vec![badge("mods", &[V1])] }, &mut out);
    assert_eq!(out, ["verification.badges: did:plc:verifier1aaaaaaaaaaaaaaa gives the badge verified already, so it cannot give mods too"]);
    let mut out = Vec::new();
    config_problems(
        &VerificationConfig {
            trusted_verifiers: vec!["x".into()],
            badges: vec![badge("Bad Id", &[]), BadgeConfig { color: "red".into(), ..badge("a", &[]) }, badge(DEFAULT_BADGE, &[V2]), badge("b", &[V2]), badge("c", &[V2])],
        },
        &mut out,
    );
    assert_eq!(out.len(), 5, "{out:?}");
}

/// Validity follows the subject's current handle (any case) and display
/// name; the stock field counts the default badge only.
#[test]
fn fields_follow_the_rule() {
    let map = trusted_map(None, &[V1.to_string()], &[badge("mods", &[V2])]);
    let at = DateTime::parse_from_rfc3339("2026-11-01T10:00:00Z").expect("t").with_timezone(&Utc);
    let row = |issuer: &str, handle: &str, name: &str| Row { uri: format!("at://{issuer}/{NSID}/3k"), issuer: issuer.into(), subject: ALICE.into(), handle: handle.into(), display_name: name.into(), created_at: at };
    let rows = [row(V1, "Alice.Example.com", "Alice"), row(V2, "alice.example.com", "Old"), row(BOB, "alice.example.com", "Alice")];
    let f = fields(ALICE, Some("alice.example.com"), Some("Alice"), &rows, &map).expect("fields");
    assert_eq!(
        f.verification,
        json!({"verifications": [{"issuer": V1, "uri": rows[0].uri, "isValid": true, "createdAt": "2026-11-01T10:00:00.000Z"}], "verifiedStatus": "valid", "trustedVerifierStatus": "none"})
    );
    assert_eq!(f.badges, json!([{"id": "verified", "issuer": V1, "uri": rows[0].uri, "isValid": true, "createdAt": "2026-11-01T10:00:00.000Z"}, {"id": "mods", "issuer": V2, "uri": rows[1].uri, "isValid": false, "createdAt": "2026-11-01T10:00:00.000Z"}]));
    let renamed = fields(ALICE, Some("alice2.example.com"), Some("Alice"), &rows[..1], &map).expect("fields");
    assert_eq!(renamed.verification["verifiedStatus"], "invalid");
    assert!(fields(BOB, Some("bob.example.com"), None, &[], &map).is_none());
    let me = fields(V1, Some("v.example.com"), None, &[], &map).expect("a verifier");
    assert_eq!((&me.verification["verifiedStatus"], &me.verification["trustedVerifierStatus"]), (&json!("none"), &json!("valid")));
    assert_eq!(
        badges_answer(&badges(&[BadgeConfig { icon: "https://x.example/i.png".into(), ..badge("mods", &[]) }])),
        json!({"badges": [
            {"id": "verified", "name": "Verified", "description": "Verified by this community's trusted verifiers.", "color": "#1D9BF0", "default": true},
            {"id": "mods", "name": "mods", "description": "", "color": "#112233", "icon": "https://x.example/i.png", "default": false}
        ]})
    );
}

struct Stub(Vec<ListedRecord>);

#[async_trait]
impl Lister for Stub {
    async fn page(&self, _did: &str, cursor: Option<&str>) -> Result<ListPage, String> {
        // Two pages: the first record alone, then the rest.
        Ok(match cursor {
            None => ListPage { records: self.0[..1].to_vec(), cursor: Some("c1".into()) },
            Some(_) => ListPage { records: self.0[1..].to_vec(), cursor: None },
        })
    }
}

fn op(action: Action, rkey: &str, record: Option<Value>) -> RawOp {
    RawOp { action, collection: NSID.into(), rkey: rkey.into(), cid: record.as_ref().map(|_| "bafy".into()), record }
}

/// Firehose ops kept only from a trusted repo; a listing stores what
/// checks; a verifier leaving the set loses its rows; the read cache
/// follows.
#[tokio::test]
async fn records_follow_the_trusted_set() {
    let Some(db) = fresh_db("verification_records").await else {
        return;
    };
    let live = LiveSettings::default();
    live.update(|v| v.verification_trusted = vec![V1.to_string()]);
    let v = Verification::new(db.pool.clone(), live.clone(), None);
    v.apply_ops(V1, &[op(Action::Create, "3kaaaaaaaaaa2", Some(record(ALICE, "alice.example.com", "Alice")))]).await.expect("trusted");
    v.apply_ops(V2, &[op(Action::Create, "3kaaaaaaaaaa3", Some(record(ALICE, "alice.example.com", "Alice")))]).await.expect("not trusted");
    v.apply_ops(V1, &[op(Action::Create, "3kaaaaaaaaaa4", Some(json!({"subject": BOB})))]).await.expect("invalid");
    let rows = v.rows_for(&[ALICE.to_string(), BOB.to_string()]).await.expect("rows");
    assert_eq!((rows[ALICE].len(), rows[BOB].len()), (1, 0));
    v.apply_ops(V1, &[op(Action::Delete, "3kaaaaaaaaaa2", None)]).await.expect("delete");
    assert_eq!(v.rows_for(&[ALICE.to_string()]).await.expect("rows")[ALICE].len(), 0);

    // V2 joins through a badge: its listing, two pages, one bad record and
    // one of another repo skipped.
    live.update(|l| l.verification_badges = vec![badge("mods", &[V2])]);
    assert!(v.recompute());
    let listed = |rkey: &str, repo: &str, value: Value| ListedRecord { uri: format!("at://{repo}/{NSID}/{rkey}"), cid: "bafy".into(), value };
    let stub = Stub(vec![
        listed("3kaaaaaaaaab1", V2, record(BOB, "bob.example.com", "Bob")),
        listed("3kaaaaaaaaab2", V2, json!({"subject": "nope"})),
        listed("3kaaaaaaaaab3", V1, record(BOB, "bob.example.com", "Bob")),
        listed("3kaaaaaaaaab4", V2, record(ALICE, "alice.example.com", "Alice")),
    ]);
    let mut done = BTreeSet::from([V1.to_string()]);
    v.settle(&mut done, &stub).await;
    assert!(done.contains(V2));
    let rows = v.rows_for(&[ALICE.to_string(), BOB.to_string()]).await.expect("rows");
    assert_eq!((rows[ALICE].len(), rows[BOB].len()), (1, 1));
    assert_eq!(v.verified_accounts().await.expect("count"), 2);

    // V2 leaves: its rows go.
    live.update(|l| l.verification_badges.clear());
    assert!(v.recompute());
    v.settle(&mut done, &stub).await;
    assert!(!done.contains(V2));
    assert_eq!(v.verified_accounts().await.expect("count"), 0);
    db.drop_db().await;
}

/// cairn's answers: a verifier, none, unchanged, refusals and bad answers
/// keeping the copy; the copy is loaded for its service only.
#[tokio::test]
async fn cairn_verifier_is_kept() {
    use crate::moderation::cairn::Answer;
    use cairn::{CairnVerifier, Read, read_answer};
    let ok = |v: Value| read_answer(Ok(Answer { status: 200, body: v.to_string().into_bytes() }));
    assert_eq!(ok(json!({"verifier": V1, "updatedAt": "2026-11-23T10:00:00Z"})), Read::Answer { verifier: Some(V1.into()), updated_at: "2026-11-23T10:00:00Z".into() });
    assert_eq!(ok(json!({"updatedAt": "2026-11-23T10:00:00Z"})), Read::Answer { verifier: None, updated_at: "2026-11-23T10:00:00Z".into() });
    assert!(matches!(ok(json!({"verifier": "x", "updatedAt": "2026-11-23T10:00:00Z"})), Read::Invalid(_)));
    assert!(matches!(ok(json!({"verifier": V1})), Read::Invalid(_)));
    for (status, want) in [(304, "not_modified"), (401, "refused"), (404, "not_served"), (500, "failed")] {
        assert_eq!(read_answer(Ok(Answer { status, body: Vec::new() })).word(), want);
    }
    let Some(db) = fresh_db("verification_cairn").await else {
        return;
    };
    let v = Verification::new(db.pool.clone(), LiveSettings::default(), None);
    let c = CairnVerifier::new(v.clone(), None);
    const S: &str = "did:web:cairn.example";
    c.keep(S, &Read::Answer { verifier: Some(V1.into()), updated_at: "2026-11-23T10:00:00Z".into() }).await;
    assert!(v.is_trusted(V1));
    c.keep(S, &Read::Refused).await;
    assert!(v.is_trusted(V1), "a refusal keeps the copy");
    assert_eq!(cairn::start(&db.pool, Some(S)).await.expect("start").and_then(|k| k.verifier), Some(V1.to_string()));
    c.keep(S, &Read::Answer { verifier: None, updated_at: "2026-11-23T11:00:00Z".into() }).await;
    assert!(!v.is_trusted(V1), "no verifier: no longer trusted");
    assert!(cairn::start(&db.pool, Some("did:web:other.example")).await.expect("start").is_none());
    assert!(cairn::start(&db.pool, Some(S)).await.expect("start").is_none(), "another service's start deleted it");
    db.drop_db().await;
}
