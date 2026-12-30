use super::*;
use crate::admin::settings::registry::{self, Kind};
use crate::firehose::backfill::ListedRecord;
use crate::test_support::fresh_db;

const V1: &str = "did:plc:verifier1aaaaaaaaaaaaaaa";
const V2: &str = "did:plc:verifier2aaaaaaaaaaaaaaa";
const V3: &str = "did:plc:verifier3aaaaaaaaaaaaaaa";
const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";

fn record(subject: &str, handle: &str, name: &str) -> Value {
    json!({"$type": NSID, "subject": subject, "handle": handle, "displayName": name, "createdAt": "2026-11-01T10:00:00.000Z"})
}

fn badge_record(subject: &str, badge: &str) -> Value {
    json!({"$type": BADGE_NSID, "subject": subject, "badge": badge, "handle": "alice.example.com", "displayName": "Alice", "createdAt": "2026-11-01T10:00:00.000Z"})
}

fn badge(id: &str) -> BadgeConfig {
    BadgeConfig { id: id.into(), name: id.into(), description: String::new(), color: "#112233".into(), ..BadgeConfig::default() }
}

fn verifier(did: &str, kind: VerifierKind, stock_as: &str, map: &[(&str, &str)]) -> TrustedVerifier {
    TrustedVerifier { did: did.into(), kind, stock_as: stock_as.into(), map: map.iter().map(|(a, b)| ((*a).to_string(), (*b).to_string())).collect() }
}

#[test]
fn records_are_checked() {
    assert!(parse_record(NSID, &record(ALICE, "alice.example.com", "Alice")).is_some_and(|p| p.badge.is_none()));
    assert!(parse_record(NSID, &record("alice", "alice.example.com", "Alice")).is_none());
    assert!(parse_record(NSID, &record(ALICE, "not a handle", "Alice")).is_none());
    assert!(parse_record(NSID, &json!({"subject": ALICE, "handle": "alice.example.com", "createdAt": "2026-11-01T10:00:00Z"})).is_none());
    assert!(parse_record(NSID, &json!({"subject": ALICE, "handle": "alice.example.com", "displayName": "A", "createdAt": "then"})).is_none());
    assert_eq!(parse_record(BADGE_NSID, &badge_record(ALICE, "mods")).and_then(|p| p.badge), Some("mods".to_string()));
    assert!(parse_record(BADGE_NSID, &record(ALICE, "alice.example.com", "Alice")).is_none(), "a badge record needs badge");
    assert!(parse_record(BADGE_NSID, &badge_record(ALICE, &"x".repeat(65))).is_none());
    assert!(parse_record(BADGE_NSID, &badge_record(ALICE, "a b")).is_none());
    assert!(parse_record("app.example.other", &record(ALICE, "alice.example.com", "Alice")).is_none());
}

fn row(issuer: &str, badge: Option<&str>) -> Row {
    let at = DateTime::parse_from_rfc3339("2026-11-01T10:00:00Z").expect("t").with_timezone(&Utc);
    let collection = if badge.is_some() { BADGE_NSID } else { NSID };
    Row {
        uri: format!("at://{issuer}/{collection}/3k{}", badge.unwrap_or("s")),
        issuer: issuer.into(),
        subject: ALICE.into(),
        badge: badge.map(str::to_string),
        handle: "alice.example.com".into(),
        display_name: "Alice".into(),
        created_at: at,
    }
}

/// The default badge is first; cairn's verifier is own and wins over a
/// line for its DID; stock records resolve to stockAs, an own badge
/// record keeps an id that exists, a foreign one resolves only through
/// its map.
#[test]
fn badges_and_resolution() {
    let list = vec![badge("mods"), BadgeConfig { name: "Checked".into(), ..badge(DEFAULT_BADGE) }];
    let ordered = badges(&list);
    assert_eq!(ordered.iter().map(|b| b.id.as_str()).collect::<Vec<_>>(), [DEFAULT_BADGE, "mods"]);
    assert_eq!(ordered[0].name, "Checked");
    assert_eq!(badges(&[]), vec![shipped_default()]);

    let lines = [verifier(V1, VerifierKind::Foreign, "mods", &[]), verifier(V2, VerifierKind::Own, "mods", &[]), verifier(V3, VerifierKind::Foreign, DEFAULT_BADGE, &[("staff", "mods"), ("gone", "nope")])];
    let trust = Trust::new(Some(V1), &lines, &list);
    let got = |issuer: &str, b: Option<&str>| trust.resolve(&row(issuer, b)).map(str::to_string);
    assert_eq!(got(V1, None).as_deref(), Some(DEFAULT_BADGE), "cairn's verifier wins: stock as verified");
    assert_eq!(got(V1, Some("mods")).as_deref(), Some("mods"), "and own");
    assert_eq!(got(V2, None).as_deref(), Some("mods"));
    assert_eq!(got(V2, Some(DEFAULT_BADGE)).as_deref(), Some(DEFAULT_BADGE));
    assert_eq!(got(V2, Some("other")), None, "own, but no such badge");
    assert_eq!(got(V3, Some("staff")).as_deref(), Some("mods"));
    assert_eq!(got(V3, Some("mods")), None, "foreign: unmapped");
    assert_eq!(got(V3, Some("gone")), None, "mapped to no badge");
    assert_eq!(got(BOB, None), None, "not trusted");

    let mut out = Vec::new();
    config_problems(&VerificationConfig { trusted_verifiers: lines.to_vec(), badges: list.clone(), ..VerificationConfig::default() }, &mut out);
    assert_eq!(out, ["verification.trusted_verifiers: did:plc:verifier3aaaaaaaaaaaaaaa maps gone to nope, which is not a badge"]);
    let mut out = Vec::new();
    config_problems(
        &VerificationConfig {
            trusted_verifiers: vec![verifier("x", VerifierKind::Own, DEFAULT_BADGE, &[]), verifier(V1, VerifierKind::Own, "nope", &[]), verifier(V1, VerifierKind::Own, DEFAULT_BADGE, &[("a b", "verified")])],
            badges: vec![badge("Bad Id"), BadgeConfig { color: "red".into(), ..badge("a") }],
            ..VerificationConfig::default()
        },
        &mut out,
    );
    assert_eq!(out.len(), 7, "{out:?}");
}

/// The settings lines: verifiers as `did | own|foreign | stockAs |
/// theirId=ourId,…` and badges as `id | name | #RRGGBB | description |
/// icon URL`, both read back as written.
#[test]
fn setting_lines() {
    let ctx = registry::Context::default();
    let text = format!("{V1} | own\n{V2} | foreign | mods | staff=mods, helper=verified");
    let v = registry::parse(&Kind::Verifiers, &text, &ctx).expect("parsed");
    let list: Vec<TrustedVerifier> = serde_json::from_value(v.clone()).expect("list");
    assert_eq!(list, [verifier(V1, VerifierKind::Own, DEFAULT_BADGE, &[]), verifier(V2, VerifierKind::Foreign, "mods", &[("helper", "verified"), ("staff", "mods")])]);
    assert_eq!(registry::form_text(&Kind::Verifiers, &v), format!("{V1} | own\n{V2} | foreign | mods | helper=verified,staff=mods"));
    for bad in [V1.to_string(), format!("{V1} | mine"), format!("{V1} | own | verified | staff"), format!("{V1} | own | verified | a=b,a=c"), "alice | own".to_string()] {
        assert!(registry::parse(&Kind::Verifiers, &bad, &ctx).is_err(), "{bad}");
    }
    let b = registry::parse(&Kind::Badges, "verified | Checked | #000000\nmods | Mods | #112233 | Moderators | https://x.example/i.png", &ctx).expect("badges");
    let list: Vec<BadgeConfig> = serde_json::from_value(b.clone()).expect("list");
    assert_eq!((list[1].id.as_str(), list[1].color.as_str(), list[1].icon.as_str()), ("mods", "#112233", "https://x.example/i.png"));
    assert_eq!(registry::parse(&Kind::Badges, &registry::form_text(&Kind::Badges, &b), &ctx).expect("as JSON"), b, "the box shows JSON that reads back");
    assert!(registry::parse(&Kind::Badges, "mods | Mods | #112233 | d | https://x.example/i.png | did:plc:x", &ctx).is_err(), "no verifiers part");
}

/// Validity follows the subject's current handle (any case) and display
/// name; the stock field counts the default badge only; rows that resolve
/// to no badge are dropped.
#[test]
fn fields_follow_the_rule() {
    let trust = Trust::new(None, &[verifier(V1, VerifierKind::Foreign, DEFAULT_BADGE, &[]), verifier(V2, VerifierKind::Own, "mods", &[])], &[badge("mods")]);
    let mut rows = [row(V1, None), row(V2, Some("mods")), row(BOB, None), row(V1, Some("mods"))];
    rows[0].handle = "Alice.Example.com".into();
    rows[1].display_name = "Old".into();
    let f = fields(ALICE, Some("alice.example.com"), Some("Alice"), &rows, &trust).expect("fields");
    assert_eq!(
        f.verification,
        json!({"verifications": [{"issuer": V1, "uri": rows[0].uri, "isValid": true, "createdAt": "2026-11-01T10:00:00.000Z"}], "verifiedStatus": "valid", "trustedVerifierStatus": "none"})
    );
    assert_eq!(f.badges, json!([{"id": "verified", "issuer": V1, "uri": rows[0].uri, "isValid": true, "createdAt": "2026-11-01T10:00:00.000Z"}, {"id": "mods", "issuer": V2, "uri": rows[1].uri, "isValid": false, "createdAt": "2026-11-01T10:00:00.000Z"}]));
    let renamed = fields(ALICE, Some("alice2.example.com"), Some("Alice"), &rows[..1], &trust).expect("fields");
    assert_eq!(renamed.verification["verifiedStatus"], "invalid");
    let mods_only = fields(ALICE, Some("alice.example.com"), Some("Alice"), &rows[1..2], &trust).expect("fields");
    assert_eq!((&mods_only.verification["verifiedStatus"], mods_only.badges.as_array().map(Vec::len)), (&json!("none"), Some(1)));
    assert!(fields(ALICE, Some("alice.example.com"), Some("Alice"), &rows[2..], &trust).is_none(), "none resolves");
    assert!(fields(BOB, Some("bob.example.com"), None, &[], &trust).is_none());
    let me = fields(V1, Some("v.example.com"), None, &[], &trust).expect("a verifier");
    assert_eq!((&me.verification["verifiedStatus"], &me.verification["trustedVerifierStatus"]), (&json!("none"), &json!("valid")));
    assert_eq!(
        badges_answer(&designs::designed(&[BadgeConfig { icon: "https://x.example/i.png".into(), ..badge("mods") }], &designs::Imports::new())),
        json!({"badges": [
            {"id": "verified", "name": "Verified", "description": "Verified by this community's trusted verifiers.", "color": "#1D9BF0", "default": true, "order": 0,
             "design": {"shape": "seal", "fill": {"kind": "solid", "color": "#1D9BF0"}, "mark": {"kind": "check", "color": "#FFFFFF"}}},
            {"id": "mods", "name": "mods", "description": "", "color": "#112233", "default": false, "order": 1, "design": {"shape": "check", "fill": {"kind": "solid", "color": "#112233"}}}
        ]}),
        "an icon not fetched yet is not served"
    );
}

/// Stock records (two pages: the first alone, then the rest) and badge
/// records (one page).
struct Stub(Vec<ListedRecord>, Vec<ListedRecord>);

#[async_trait]
impl Lister for Stub {
    async fn page(&self, _did: &str, collection: &str, cursor: Option<&str>) -> Result<ListPage, String> {
        Ok(match (collection, cursor) {
            (NSID, None) => ListPage { records: self.0[..1].to_vec(), cursor: Some("c1".into()) },
            (NSID, Some(_)) => ListPage { records: self.0[1..].to_vec(), cursor: None },
            _ => ListPage { records: self.1.clone(), cursor: None },
        })
    }
}

fn op(action: Action, collection: &str, rkey: &str, record: Option<Value>) -> RawOp {
    RawOp { action, collection: collection.into(), rkey: rkey.into(), cid: record.as_ref().map(|_| "bafy".into()), record }
}

/// Firehose ops of both collections kept raw only from a trusted repo; a
/// mapping change applies without re-indexing; a listing stores what
/// checks; a verifier leaving the set loses its rows; the read cache
/// follows.
#[tokio::test]
async fn records_follow_the_trusted_set() {
    let Some(db) = fresh_db("verification_records").await else {
        return;
    };
    let live = LiveSettings::default();
    live.update(|v| {
        v.verification_trusted = vec![verifier(V1, VerifierKind::Foreign, DEFAULT_BADGE, &[])];
        v.verification_badges = vec![badge("mods")];
    });
    let v = Verification::new(db.pool.clone(), live.clone(), None);
    assert!(!v.enabled(), "off by default");
    v.apply_ops(V1, &[op(Action::Create, NSID, "3kaaaaaaaaaa1", Some(record(ALICE, "alice.example.com", "Alice")))]).await.expect("off");
    assert_eq!(v.rows_for(&[ALICE.to_string()]).await.expect("rows")[ALICE].len(), 0, "off: ignored");
    assert!(v.inner.missed.load(std::sync::atomic::Ordering::Acquire), "and noted for a resync");
    live.update(|l| l.verification_enabled = true);
    v.apply_ops(V1, &[op(Action::Create, NSID, "3kaaaaaaaaaa2", Some(record(ALICE, "alice.example.com", "Alice"))), op(Action::Create, BADGE_NSID, "3kaaaaaaaaaa5", Some(badge_record(ALICE, "staff")))])
        .await
        .expect("trusted");
    v.apply_ops(V2, &[op(Action::Create, NSID, "3kaaaaaaaaaa3", Some(record(ALICE, "alice.example.com", "Alice")))]).await.expect("not trusted");
    v.apply_ops(V1, &[op(Action::Create, NSID, "3kaaaaaaaaaa4", Some(json!({"subject": BOB})))]).await.expect("invalid");
    let rows = v.rows_for(&[ALICE.to_string(), BOB.to_string()]).await.expect("rows");
    assert_eq!((rows[ALICE].len(), rows[BOB].len()), (2, 0));
    let ids = |v: &Verification, rows: &[Row]| -> Vec<String> {
        fields(ALICE, Some("alice.example.com"), Some("Alice"), rows, &v.trusted()).map(|f| f.badges.as_array().into_iter().flatten().map(|b| b["id"].as_str().unwrap_or_default().to_string()).collect()).unwrap_or_default()
    };
    assert_eq!(ids(&v, &rows[ALICE]), [DEFAULT_BADGE], "foreign: the unmapped badge record is dropped");
    live.update(|l| l.verification_trusted = vec![verifier(V1, VerifierKind::Foreign, DEFAULT_BADGE, &[("staff", "mods")])]);
    assert!(v.recompute());
    assert_eq!(ids(&v, &rows[ALICE]), [DEFAULT_BADGE, "mods"], "mapped, with no re-indexing");
    v.apply_ops(V1, &[op(Action::Delete, NSID, "3kaaaaaaaaaa2", None), op(Action::Delete, BADGE_NSID, "3kaaaaaaaaaa5", None)]).await.expect("delete");
    assert_eq!(v.rows_for(&[ALICE.to_string()]).await.expect("rows")[ALICE].len(), 0);

    // V2 joins: its listing of both collections, stock in two pages, one
    // bad record and one of another repo skipped.
    live.update(|l| l.verification_trusted.push(verifier(V2, VerifierKind::Own, DEFAULT_BADGE, &[])));
    assert!(v.recompute());
    let listed = |collection: &str, rkey: &str, repo: &str, value: Value| ListedRecord { uri: format!("at://{repo}/{collection}/{rkey}"), cid: "bafy".into(), value };
    let stub = Stub(
        vec![
            listed(NSID, "3kaaaaaaaaab1", V2, record(BOB, "bob.example.com", "Bob")),
            listed(NSID, "3kaaaaaaaaab2", V2, json!({"subject": "nope"})),
            listed(NSID, "3kaaaaaaaaab3", V1, record(BOB, "bob.example.com", "Bob")),
            listed(NSID, "3kaaaaaaaaab4", V2, record(ALICE, "alice.example.com", "Alice")),
        ],
        vec![listed(BADGE_NSID, "3kaaaaaaaaab5", V2, badge_record(ALICE, "mods")), listed(NSID, "3kaaaaaaaaab6", V2, badge_record(BOB, "mods"))],
    );
    let mut done = BTreeSet::from([V1.to_string()]);
    v.settle(&mut done, &stub).await;
    assert!(done.contains(V2));
    let rows = v.rows_for(&[ALICE.to_string(), BOB.to_string()]).await.expect("rows");
    assert_eq!((rows[ALICE].len(), rows[BOB].len()), (2, 1));
    assert_eq!(ids(&v, &rows[ALICE]), [DEFAULT_BADGE, "mods"], "own: the badge record keeps its id");
    assert_eq!(v.verified_accounts().await.expect("count"), 2);

    // V2 leaves: its rows go.
    live.update(|l| l.verification_trusted.truncate(1));
    assert!(v.recompute());
    v.settle(&mut done, &stub).await;
    assert!(!done.contains(V2));
    assert_eq!(v.verified_accounts().await.expect("count"), 0);
    db.drop_db().await;
}

/// A listing that runs to its end deletes the verifier's rows its repo no
/// longer holds (written before the listing began), and keeps others'.
#[tokio::test]
async fn a_resync_drops_stale_rows() {
    let Some(db) = fresh_db("verification_resync").await else {
        return;
    };
    let live = LiveSettings::default();
    live.update(|l| {
        l.verification_enabled = true;
        l.verification_trusted = vec![verifier(V1, VerifierKind::Own, DEFAULT_BADGE, &[]), verifier(V2, VerifierKind::Own, DEFAULT_BADGE, &[])];
    });
    let v = Verification::new(db.pool.clone(), live, None);
    for (issuer, rkey, subject) in [(V1, "3kaaaaaaaaac1", BOB), (V2, "3kaaaaaaaaac2", BOB)] {
        sqlx::query("INSERT INTO verifications (uri, issuer, subject, handle, display_name, created_at, collection, indexed_at) VALUES ($1, $2, $3, 'bob.example.com', 'Bob', now(), $4, now() - interval '1 hour')")
            .bind(format!("at://{issuer}/{NSID}/{rkey}"))
            .bind(issuer)
            .bind(subject)
            .bind(NSID)
            .execute(&db.pool)
            .await
            .expect("stale row");
    }
    let listed = ListedRecord { uri: format!("at://{V1}/{NSID}/3kaaaaaaaaac3"), cid: "bafy".into(), value: record(ALICE, "alice.example.com", "Alice") };
    let stub = Stub(vec![listed.clone(), listed], Vec::new());
    assert_eq!(v.backfill(V1, &stub).await.expect("listed"), 2);
    let issuers: Vec<(String, String)> = sqlx::query_as("SELECT issuer, subject FROM verifications ORDER BY issuer, subject").fetch_all(&db.pool).await.expect("rows");
    assert_eq!(issuers, [(V1.to_string(), ALICE.to_string()), (V2.to_string(), BOB.to_string())], "V1's stale row gone, V2's kept");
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

/// cairn's verifier has its own poll on the label service: it reads at once
/// while verification is on, never while it is off, and on a stream
/// connect only when the last read is a minute old.
#[tokio::test]
async fn cairn_verifier_has_its_own_poll() {
    use std::sync::Arc;

    use crate::moderation::cairn::testing::{Stub as Calls, json as answer};
    use crate::moderation::label_service::LabelService;
    use crate::moderation::profiles::testing::{Docs, Records, key};
    use cairn::{CairnVerifier, GET_TRUSTED_VERIFIER, Poller};
    use tokio::time::{Duration, Instant};

    let Some(db) = fresh_db("verification_cairn_poll").await else {
        return;
    };
    const S: &str = "did:web:cairn.example";
    let calls = Arc::new(Calls::default());
    let service = Arc::new(LabelService {
        did: S.to_string(),
        key: key(),
        docs: Arc::new(Docs),
        calls: Arc::clone(&calls) as Arc<dyn crate::moderation::cairn::Calls>,
        records: Arc::new(Records::default()),
        kryphocron: Vec::new(),
        profiles: None,
    });
    let live = LiveSettings::default();
    let v = Verification::new(db.pool.clone(), live.clone(), None);
    let mut poll = Poller::new(CairnVerifier::new(v.clone(), None), Arc::clone(&service));
    assert!(!poll.read(Instant::now()).await, "off: no read");
    assert!(calls.calls_of(GET_TRUSTED_VERIFIER).is_empty());
    live.update(|l| l.verification_enabled = true);
    calls.answer(GET_TRUSTED_VERIFIER, answer(200, &json!({"verifier": V1, "updatedAt": "2026-11-23T10:00:00Z"})));
    assert!(poll.read(Instant::now()).await);
    let made = calls.calls_of(GET_TRUSTED_VERIFIER);
    assert_eq!(made.len(), 1);
    assert!(!made[0].post && made[0].body.is_none());
    assert_eq!(made[0].url, format!("https://cairn.example/xrpc/{GET_TRUSTED_VERIFIER}"));
    assert_eq!(calls.calls().len(), 1, "nothing else is called");
    assert!(v.is_trusted(V1));
    assert!(!poll.connected(Instant::now()).await, "a connect within a minute does not read");
    assert!(poll.connected(Instant::now() + Duration::from_secs(61)).await);
    assert_eq!(calls.calls_of(GET_TRUSTED_VERIFIER).len(), 2);
    db.drop_db().await;
}
