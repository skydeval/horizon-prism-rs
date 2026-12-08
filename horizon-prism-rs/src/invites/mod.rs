//! Member invites: members earn invite codes over time and hand them to
//! people outside the membership. A redeemed code makes its user a member
//! (`members.source = 'invite'`), and who invited whom is kept.

/// The current inviter of `$1`: the inviter on the lineage row of the
/// membership it holds now, if a code made it a member.
pub const CURRENT_INVITER_SQL: &str = "SELECT i.invited_by FROM member_invites i JOIN members m ON m.did = i.did AND m.added_at = i.member_added_at WHERE i.did = $1";

/// How a member joined, in words, from `members.source`; `inviter` is the
/// current inviter's DID for an invited member, which pages show by handle.
#[must_use]
pub fn source_words(source: &str, inviter: Option<&str>) -> String {
    match (source, inviter) {
        ("admin", _) => "added by an operator".to_string(),
        ("invite", Some(by)) => format!("joined with an invite from {by}"),
        ("invite", None) => "joined with an invite".to_string(),
        _ => "auto-join".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sources_in_words() {
        assert_eq!(source_words("admin", None), "added by an operator");
        assert_eq!(source_words("auto_enroll", None), "auto-join");
        assert_eq!(source_words("invite", Some("did:plc:aaaa")), "joined with an invite from did:plc:aaaa");
    }
}
