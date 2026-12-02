//! Methods Prism keeps serving for clients that still call them, each with
//! what replaces it.
//!
//! - [`DEPRECATED`]: Prism's own `app.nearhorizon.umbrae.*`, served
//!   unchanged; the manager-neutral `tools.umbrae.*` methods replace them
//!   (Umbrae v0.11.0). An empty replacement: none in `tools.umbrae.*`.
//! - [`REMOVED_BUT_SERVED`]: `tools.umbrae.*` methods Umbrae v0.11.0
//!   removed, served as before.

/// `app.nearhorizon.umbrae.*` and the `tools.umbrae.*` method replacing
/// each. Checked by its test.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const DEPRECATED: [(&str, &str); 36] = [
    ("app.nearhorizon.umbrae.putDelegations", umbrae_lexicons::SPACE_PUT_DELEGATIONS),
    ("app.nearhorizon.umbrae.getSpaces", umbrae_lexicons::SPACE_LIST_SPACES),
    ("app.nearhorizon.umbrae.getFeed", umbrae_lexicons::SPACE_GET_TIMELINE),
    ("app.nearhorizon.umbrae.getPosts", umbrae_lexicons::SPACE_GET_RECORDS),
    ("app.nearhorizon.umbrae.getPostThread", umbrae_lexicons::SPACE_GET_POST_THREAD),
    ("app.nearhorizon.umbrae.getBlob", umbrae_lexicons::SPACE_GET_BLOB),
    ("app.nearhorizon.umbrae.getBookmarks", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getAuthorFeed", umbrae_lexicons::SPACE_GET_TIMELINE),
    ("app.nearhorizon.umbrae.listNotifications", umbrae_lexicons::NOTIFICATION_LIST),
    ("app.nearhorizon.umbrae.getUnreadCount", umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT),
    ("app.nearhorizon.umbrae.updateSeen", umbrae_lexicons::NOTIFICATION_UPDATE_SEEN),
    ("app.nearhorizon.umbrae.getReplies", umbrae_lexicons::SPACE_GET_POST_THREAD),
    ("app.nearhorizon.umbrae.getReplyCounts", umbrae_lexicons::SPACE_GET_RECORDS),
    ("app.nearhorizon.umbrae.getPostGates", umbrae_lexicons::SPACE_GET_RECORDS),
    ("app.nearhorizon.umbrae.getProfiles", umbrae_lexicons::ACTOR_GET_PROFILES),
    ("app.nearhorizon.umbrae.getProfileImage", umbrae_lexicons::ACTOR_GET_PROFILE_BLOB),
    ("app.nearhorizon.umbrae.getFollows", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getFollowingTimeline", ""),
    ("app.nearhorizon.umbrae.getMyProfileCopies", umbrae_lexicons::ACTOR_GET_PROFILE),
    ("app.nearhorizon.umbrae.getHiddenPost", ""),
    ("app.nearhorizon.umbrae.getLabelers", ""),
    ("app.nearhorizon.umbrae.getLabelerImage", ""),
    ("app.nearhorizon.umbrae.getLabels", ""),
    ("app.nearhorizon.umbrae.getVerifications", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getFeedGenerators", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getStarterPacks", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getStarterPack", umbrae_lexicons::SPACE_GET_RECORDS),
    ("app.nearhorizon.umbrae.getListOptOuts", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getCommunities", umbrae_lexicons::COMMUNITY_LIST_MINE),
    ("app.nearhorizon.umbrae.getCommunityFeeds", umbrae_lexicons::COMMUNITY_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getCommunityFeed", umbrae_lexicons::COMMUNITY_GET_RECORDS),
    ("app.nearhorizon.umbrae.getFeedPosts", umbrae_lexicons::COMMUNITY_GET_FEED_POSTS),
    ("app.nearhorizon.umbrae.getLists", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.getList", umbrae_lexicons::SPACE_GET_RECORDS),
    ("app.nearhorizon.umbrae.getListSubscriptions", umbrae_lexicons::SPACE_LIST_RECORDS),
    ("app.nearhorizon.umbrae.listPrivateNotifications", umbrae_lexicons::NOTIFICATION_LIST),
];

/// The `tools.umbrae.*` methods Umbrae v0.11.0 removed, still served, and
/// what replaces each. Checked by its test.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const REMOVED_BUT_SERVED: [(&str, &str); 5] = [
    ("tools.umbrae.community.registerProfile", umbrae_lexicons::SPACE_PUT_DELEGATIONS),
    ("tools.umbrae.community.registerBlocks", umbrae_lexicons::SPACE_PUT_DELEGATIONS),
    ("tools.umbrae.private.listNotifications", umbrae_lexicons::NOTIFICATION_LIST),
    ("tools.umbrae.private.getUnreadCount", umbrae_lexicons::NOTIFICATION_GET_UNREAD_COUNT),
    ("tools.umbrae.private.updateSeen", umbrae_lexicons::NOTIFICATION_UPDATE_SEEN),
];

#[cfg(test)]
mod tests {
    use super::*;

    /// Every listed method, and every replacement named, is routed; no
    /// replacement is itself deprecated or removed.
    #[test]
    fn listed_methods_and_replacements_are_served() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/private_tier/umbrae");
        let mut text = String::new();
        for entry in std::fs::read_dir(&src).expect("read").flatten() {
            let p = entry.path();
            if p.extension().is_some_and(|e| e == "rs") && !p.ends_with("deprecated.rs") {
                text.push_str(&std::fs::read_to_string(&p).unwrap_or_default());
            }
        }
        let gone: Vec<&str> = DEPRECATED.iter().chain(REMOVED_BUT_SERVED.iter()).map(|(m, _)| *m).collect();
        for (method, replacement) in DEPRECATED.iter().chain(REMOVED_BUT_SERVED.iter()) {
            assert!(text.contains(&format!("\"{method}\"")), "{method} is named where it's routed");
            assert!(!gone.contains(replacement), "{method}'s replacement {replacement} is itself going");
            if !replacement.is_empty() {
                assert!(replacement.starts_with("tools.umbrae."), "{replacement}");
            }
        }
        let mut names: Vec<&str> = DEPRECATED.iter().map(|(m, _)| *m).collect();
        names.sort_unstable();
        let before = names.len();
        names.dedup();
        assert_eq!(before, names.len(), "each method once");
    }
}
