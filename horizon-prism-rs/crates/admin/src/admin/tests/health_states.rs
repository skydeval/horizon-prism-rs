//! The Health checks over states other areas report, set by hand. That the
//! areas reach these states is tested beside them.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::json;

use crate::admin::health::{Level, ModerationInputs, definitions_check, moderation_check, reveal_holders_check};

/// Health: fine without a label service and while the list reads well; a
/// note before the first read, while it is not served, and for a fresh
/// failure; a warning after an hour of failures, `not_served` excepted.
#[test]
fn reveal_holders_follow_the_reads() {
    use crate::aster::holders::{Kept, RevealHolders, outcome};

    const C: &str = "did:web:cairn.example";
    let now = Utc::now();
    let check = |h: &RevealHolders| reveal_holders_check(Some(h), now);
    let kept = |outcome: &str, read: bool, since: Option<DateTime<Utc>>| Kept {
        service: C.into(),
        holders: vec!["did:plc:exampleholderaaaaaaaaaa".into()],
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

/// The two Health checks: each reads only its own role's sources and
/// overdue and failing takedowns; behind its head over 5 minutes fails, counted from
/// when it fell behind (time disconnected included), with the kryphocron
/// check saying what it means; a misrouted label in the last 24 hours
/// fails.
#[test]
fn moderation_checks_split_by_role() {
    use crate::moderation::subscriber::{Connection, Role, SourceStatus};

    const X: &str = "did:plc:xxxxxxxxxxxxxxxxxxxxxxxx";
    const Y: &str = "did:plc:yyyyyyyyyyyyyyyyyyyyyyyy";
    let now = Utc::now();
    let public = || SourceStatus { connection: Connection::Connected, disconnected_since: None, behind_since: None, ..SourceStatus::new(X, Role::Public) };
    let kryphocron = || SourceStatus { connection: Connection::Connected, disconnected_since: None, behind_since: None, ..SourceStatus::new(Y, Role::Kryphocron) };
    let inputs = |sources: Vec<SourceStatus>, overdue: i64, overdue_k: i64| ModerationInputs {
        sources,
        unverified_day: Some(Vec::new()),
        overdue: Some(overdue),
        overdue_kryphocron: Some(overdue_k),
        failing: Some(0),
        failing_kryphocron: Some(0),
    };
    let check = |sources: Vec<SourceStatus>, overdue: i64, overdue_k: i64, role: Role| moderation_check(Some(&inputs(sources, overdue, overdue_k)), role, now);
    // A frame that does not decode stops its source where it is.
    let stuck = check(vec![SourceStatus { connection: Connection::Stuck { cursor: 3 }, ..public() }], 0, 0, Role::Public);
    assert!(stuck.level == Level::Red && stuck.text.contains("stuck at cursor 3"), "{stuck:?}");
    // A label that did not verify, heard now, with no counts finished.
    let rejected = SourceStatus { rejected: 2, last_rejected_at: Some(now), ..public() };
    let red = moderation_check(Some(&ModerationInputs { sources: vec![rejected], ..ModerationInputs::default() }), Role::Public, now);
    assert!(red.level == Level::Red && red.text.contains("did not verify"), "{red:?}");
    let ok = check(vec![public(), kryphocron()], 0, 0, Role::Kryphocron);
    assert_eq!((ok.name, ok.level), ("Kryphocron moderation labels", Level::Ok));
    let none = check(vec![public()], 0, 0, Role::Kryphocron);
    assert!(none.level == Level::Ok && none.text.contains("No kryphocron moderation service is configured."), "{none:?}");
    // Disconnected over 5 minutes: only its own role's check.
    let away = SourceStatus { connection: Connection::Reconnecting, disconnected_since: Some(now - TimeDelta::minutes(6)), behind_since: Some(now - TimeDelta::minutes(6)), last_error: Some("HTTP error: 401 Unauthorized".into()), ..kryphocron() };
    assert_eq!(check(vec![public(), away.clone()], 0, 0, Role::Kryphocron).level, Level::Red);
    assert_eq!(check(vec![public(), away], 0, 0, Role::Public).level, Level::Ok);
    // Behind 6 minutes, connected again 2 of them: red; 4 minutes: not.
    let behind = SourceStatus { behind_since: Some(now - TimeDelta::minutes(6)), ..kryphocron() };
    let red = check(vec![behind], 0, 0, Role::Kryphocron);
    assert!(red.level == Level::Red && red.text.contains("has been behind for 6 minutes: a takedown it has issued may not apply yet."), "{red:?}");
    let short = SourceStatus { behind_since: Some(now - TimeDelta::minutes(4)), ..kryphocron() };
    assert_eq!(check(vec![short], 0, 0, Role::Kryphocron).level, Level::Ok);
    let public_behind = SourceStatus { behind_since: Some(now - TimeDelta::minutes(6)), ..public() };
    let red = check(vec![public_behind], 0, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.ends_with("has been behind for 6 minutes."), "{red:?}");
    // A misrouted label within 24 hours, and not after.
    let misrouted = SourceStatus { misrouted: 3, last_misrouted_at: Some(now - TimeDelta::hours(2)), ..public() };
    let red = check(vec![misrouted.clone()], 0, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.contains("sent 3 labels for subjects its list does not take: check that it is in the right list."), "{red:?}");
    let old = SourceStatus { last_misrouted_at: Some(now - TimeDelta::hours(25)), ..misrouted };
    assert_eq!(check(vec![old], 0, 0, Role::Public).level, Level::Ok);
    // Overdue takedowns, by subject kind.
    assert_eq!(check(vec![public(), kryphocron()], 0, 1, Role::Kryphocron).level, Level::Red);
    assert_eq!(check(vec![public(), kryphocron()], 0, 1, Role::Public).level, Level::Ok);
    assert_eq!(check(vec![public(), kryphocron()], 1, 0, Role::Public).level, Level::Red);
    // Failing takedowns, by subject kind, each with its own line.
    let failing = |public_n: i64, kryphocron_n: i64, role: Role| {
        moderation_check(Some(&ModerationInputs { failing: Some(public_n), failing_kryphocron: Some(kryphocron_n), ..inputs(vec![public(), kryphocron()], 0, 0) }), role, now)
    };
    let red = failing(0, 2, Role::Kryphocron);
    assert!(red.level == Level::Red && red.text.contains("2 takedowns removing or restoring for over an hour failed in Prism on their latest attempt."), "{red:?}");
    assert!(!red.text.contains("have been removing"), "{red:?}");
    assert_eq!(red.link.map(|l| l.0), Some("/admin/labels"));
    assert_eq!(failing(0, 2, Role::Public).level, Level::Ok);
    let red = failing(1, 0, Role::Public);
    assert!(red.level == Level::Red && red.text.contains("1 takedown removing or restoring for over an hour failed in Prism on its latest attempt."), "{red:?}");
    assert_eq!(failing(1, 0, Role::Kryphocron).level, Level::Ok);
    // A count that did not finish fails nothing.
    let unknown = moderation_check(Some(&ModerationInputs { failing: None, failing_kryphocron: None, ..inputs(vec![public()], 0, 0) }), Role::Public, now);
    assert_eq!(unknown.level, Level::Ok);
}

/// Label definitions: a warning after an hour of failures, a note for a
/// service that does not serve its profile, never a problem.
#[test]
fn definitions_follow_the_reads() {
    use crate::moderation::profiles::{Kept, Profiles, outcome};
    use crate::moderation::subscriber::Role;

    const K: &str = "did:web:twin.cairn.example";
    let good = Kept {
        role: Role::Kryphocron,
        answer: Some(json!({"policies": {"labelValues": ["a"]}})),
        cid: Some("bafyexample".into()),
        fetched_at: Some(Utc::now()),
        checked_at: Some(Utc::now()),
        outcome: outcome::OK.into(),
        failing_since: None,
    };
    let h = Profiles::new(&[(K.to_string(), Role::Kryphocron)]);
    let failing = |word: &str, ago: i64| Kept { outcome: word.to_string(), checked_at: Some(Utc::now()), failing_since: Some(Utc::now() - TimeDelta::minutes(ago)), ..good.clone() };
    for word in [outcome::REFUSED, outcome::FAILED, outcome::INVALID, outcome::NO_ENDPOINT] {
        h.set_for_tests(K, failing(word, 61));
        assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Amber, "{word}");
        h.set_for_tests(K, failing(word, 5));
        assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Info, "{word} under an hour");
    }
    h.set_for_tests(K, failing(outcome::NOT_SERVED, 600));
    assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Info);
    h.set_for_tests(K, Kept { outcome: outcome::UNCHANGED.into(), failing_since: None, ..good.clone() });
    assert_eq!(definitions_check(Some(&h), Utc::now()).level, Level::Ok);
}
