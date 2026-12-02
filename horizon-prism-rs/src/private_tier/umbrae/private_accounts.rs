//! Umbrae private accounts (umbrae-private-accounts v1, Umbrae v0.8.1):
//! the names Prism serves under, and the small URI and word helpers around
//! the library's own (`umbrae::space::{private_space, check_private_policy,
//! private_uri, public_uri}`, `umbrae_lexicons::validate_private_record`,
//! `umbrae::private::can_view_private`).

use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae_lexicons::{PrivateRecord, PublicUri, Target};

pub use umbrae_lexicons::{
    BSKY_LIKE as LIKE, BSKY_POST as POST, BSKY_REPOST as REPOST, PRIVATE_GET_ACCESS as GET_ACCESS, PRIVATE_GET_ADMITTING as GET_ADMITTING, PRIVATE_GET_TIMELINE as GET_TIMELINE, PRIVATE_GET_BLOB as GET_BLOB, PRIVATE_GET_RECORDS as GET_RECORDS,
    PRIVATE_LIST_INTERACTIONS as LIST_INTERACTIONS, PRIVATE_LIST_RECORDS as LIST_RECORDS, PRIVATE_LIST_REQUESTS as LIST_REQUESTS, PRIVATE_REGISTER as REGISTER,
    PRIVATE_REQUEST_FOLLOW as REQUEST_FOLLOW, PRIVATE_RULES as RULES, PRIVATE_SPACE_TYPE, PRIVATE_UNFOLLOW as UNFOLLOW, PRIVATE_UNREGISTER as UNREGISTER, PRIVATE_WITHDRAW_REQUEST as WITHDRAW_REQUEST,
    PRIVATE_APPROVAL as APPROVAL, SELF_RKEY as PRIVATE_SKEY,
};

/// Removed in Umbrae v0.11.0; deprecated, replaced by `tools.umbrae.notification.listNotifications` (`super::deprecated`).
pub const NOTIFICATIONS_LIST: &str = "tools.umbrae.private.listNotifications";
/// Removed in Umbrae v0.11.0; deprecated, replaced by `tools.umbrae.notification.getUnreadCount` (`super::deprecated`).
pub const NOTIFICATIONS_UNREAD: &str = "tools.umbrae.private.getUnreadCount";
/// Removed in Umbrae v0.11.0; deprecated, replaced by `tools.umbrae.notification.updateSeen` (`super::deprecated`).
pub const NOTIFICATIONS_SEEN: &str = "tools.umbrae.private.updateSeen";

/// Prism's own, older notifications read for owners; the notifications are
/// `tools.umbrae.private.listNotifications`.
/// Deprecated, replaced by `tools.umbrae.notification.listNotifications` (`super::deprecated`).
pub const LIST_NOTIFICATIONS: &str = "app.nearhorizon.umbrae.listPrivateNotifications";
/// `getRecords`' union members.
pub const RECORD_DEF: &str = "tools.umbrae.private.getRecords#record";
pub const NOT_FOUND_DEF: &str = "tools.umbrae.private.getRecords#notFound";

/// The words of the records the read surface serves: the five native
/// collections. The rules (`pa_rules`) and approvals (`pa_approval`) are
/// held but never served, to the owner neither.
pub const WORDS: [&str; 5] = ["pa_post", "pa_repost", "pa_like", "pa_threadgate", "pa_postgate"];

/// Whether `space` is a private account's space: the type at `self`.
#[must_use]
pub fn is_private_space(space: &SpaceRef) -> bool {
    space.space_type() == PRIVATE_SPACE_TYPE && space.skey() == PRIVATE_SKEY
}

/// A reference in either form as the private record it names: an
/// `at:space` URI of a private space as given, or an `at://` URI as its
/// owner's private form (`umbrae::space::private_uri`). `None` otherwise.
#[must_use]
pub fn as_private(uri: &str) -> Option<SpaceRecordUri> {
    match Target::parse(uri).ok()? {
        Target::Hidden(u) => is_private_space(u.space()).then_some(u),
        Target::Public(p) => umbrae::space::private_uri(&p).ok(),
    }
}

/// Both forms of a record, for matching references: its private form, and
/// its public alias when it has one (`umbrae::space::public_uri`).
#[must_use]
pub fn forms(uri: &SpaceRecordUri) -> Vec<String> {
    let mut out = vec![uri.to_string()];
    out.extend(umbrae::space::public_uri(uri).map(|p: PublicUri| p.to_string()));
    out
}

/// A target as its URI text.
#[must_use]
pub fn target_text(t: &Target) -> String {
    match t {
        Target::Hidden(u) => u.to_string(),
        Target::Public(p) => p.to_string(),
    }
}

/// A held row's `checked` word for a record `validate_private_record`
/// counts, with what it names: a post's reply root, parent and quote; a
/// like's or repost's subject, or an approval's subject DID (as the parent).
#[must_use]
pub fn word_of(r: &PrivateRecord) -> (&'static str, Option<String>, Option<String>, Option<String>) {
    match r {
        PrivateRecord::Post(p) => (
            "pa_post",
            p.reply.as_ref().map(|r| target_text(&r.root.target)),
            p.reply.as_ref().map(|r| target_text(&r.parent.target)),
            p.quote.as_ref().map(|q| target_text(&q.target)),
        ),
        PrivateRecord::Repost(s) => ("pa_repost", None, Some(target_text(&s.target)), None),
        PrivateRecord::Like(s) => ("pa_like", None, Some(target_text(&s.target)), None),
        PrivateRecord::Threadgate(_) => ("pa_threadgate", None, None, None),
        PrivateRecord::Postgate(_) => ("pa_postgate", None, None, None),
        PrivateRecord::Rules(_) => ("pa_rules", None, None, None),
        PrivateRecord::Approval(a) => ("pa_approval", None, Some(a.subject.clone()), None),
        // A record type added later fails closed.
        _ => ("invalid", None, None, None),
    }
}

/// The word a served collection's counted records are held as: the five
/// native collections only.
#[must_use]
pub fn collection_word(collection: &str) -> Option<&'static str> {
    Some(match collection {
        POST => "pa_post",
        REPOST => "pa_repost",
        LIKE => "pa_like",
        umbrae_lexicons::BSKY_THREADGATE => "pa_threadgate",
        umbrae_lexicons::BSKY_POSTGATE => "pa_postgate",
        _ => return None,
    })
}

/// A post's quoted record, from `app.bsky.embed.record` or
/// `app.bsky.embed.recordWithMedia`, in a served JSON value.
#[must_use]
pub fn quoted(value: &serde_json::Value) -> Option<&str> {
    let t = |p: &str| value.pointer(p).and_then(serde_json::Value::as_str);
    match t("/embed/$type")? {
        "app.bsky.embed.record" => t("/embed/record/uri"),
        "app.bsky.embed.recordWithMedia" => t("/embed/record/record/uri"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const O: &str = "did:plc:oooooooooooooooooooooooo";
    const V: &str = "did:plc:vvvvvvvvvvvvvvvvvvvvvvvv";
    const K: &str = "3mbbbbbbbbbb2";

    #[test]
    fn either_form_names_one_record() {
        let public = format!("at://{O}/{POST}/{K}");
        let p = as_private(&public).expect("private");
        assert_eq!(p.to_string(), format!("at:space/{O}/{PRIVATE_SPACE_TYPE}/self/{O}/{POST}/{K}"));
        assert_eq!(as_private(&p.to_string()), Some(p.clone()));
        assert_eq!(forms(&p), vec![p.to_string(), public]);
        // Another actor's record in the space has no public alias.
        let theirs = umbrae::space::private_space(O).expect("space").record(V, POST, K).expect("uri");
        assert_eq!(forms(&theirs), vec![theirs.to_string()]);
        // A space URI of another type is not a private record.
        let group = format!("at:space/{O}/tools.umbrae.space/{K}/{O}/tools.umbrae.post/{K}");
        assert_eq!(as_private(&group), None);
        assert_eq!(as_private("not a uri"), None);
        assert_eq!(collection_word(RULES), None, "never served");
        assert_eq!(collection_word(APPROVAL), None, "never served");
        assert_eq!(collection_word("app.bsky.graph.follow"), None);
    }

    #[test]
    fn quotes_by_either_embed() {
        let q = serde_json::json!({"embed": {"$type": "app.bsky.embed.recordWithMedia", "record": {"record": {"uri": "at://x/y/z"}}}});
        assert_eq!(quoted(&q), Some("at://x/y/z"));
        assert_eq!(quoted(&serde_json::json!({"embed": {"$type": "app.bsky.embed.images"}})), None);
    }
}
