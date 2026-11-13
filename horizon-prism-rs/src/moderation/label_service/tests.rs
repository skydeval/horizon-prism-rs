use super::*;
use crate::moderation::cairn::Answer;
use crate::moderation::cairn::testing::json as answer;

const C: &str = "did:web:cairn.example";
const PRISM: &str = "did:web:prism.example";

fn perms(member: bool, list: &[&str]) -> Result<Answer, CallError> {
    answer(200, &json!({"labeler": C, "did": PRISM, "member": member, "permissions": list}))
}

/// The check's answers, each to its outcome.
#[test]
fn the_checks_answers() {
    let read = |a| read_check(a, C, PRISM);
    assert_eq!(read(perms(true, &["labels.apply", "labels.system", "takedowns", "takedowns.feedgen", "horizon.reveal"])), CheckOutcome::Ok(vec!["takedowns.feedgen".into()]));
    assert_eq!(read(perms(true, &["labels.apply", "takedowns"])), CheckOutcome::Missing(vec!["labels.system".into()]));
    assert_eq!(read(perms(false, &[])), CheckOutcome::NotMember);
    assert_eq!(read(Ok(Answer { status: 401, body: Vec::new() })), CheckOutcome::Refused);
    for status in [404, 501] {
        assert_eq!(read(Ok(Answer { status, body: Vec::new() })), CheckOutcome::NotServed);
    }
    let other = answer(200, &json!({"labeler": "did:web:other.example", "did": PRISM, "member": true, "permissions": []}));
    assert!(matches!(read(other), CheckOutcome::Failed(_)));
    let not_prism = answer(200, &json!({"labeler": C, "did": "did:web:other.example", "member": true, "permissions": []}));
    assert!(matches!(read(not_prism), CheckOutcome::Failed(_)));
    assert!(matches!(read(Err(CallError::Timeout)), CheckOutcome::Failed(_)));
}

#[test]
fn a_refusal_names_its_permission() {
    assert_eq!(permission_named("your cairn role on this labeler does not include `labels.system`").as_deref(), Some("labels.system"));
    assert_eq!(permission_named("authentication required"), None);
}
