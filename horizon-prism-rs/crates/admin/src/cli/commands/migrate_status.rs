//! `migrate status`: applied and pending migrations (read-only; never
//! creates `_sqlx_migrations`).

use sqlx::PgPool;

use crate::db::migrations::{MIGRATOR, applied_migrations, known_migrations, plan};

/// Render the migration status.
///
/// # Errors
///
/// Database errors.
pub async fn render(pool: &PgPool) -> Result<String, sqlx::Error> {
    let known = known_migrations(&MIGRATOR);
    let applied = applied_migrations(pool).await?;
    let gate = plan(&known, &applied);
    let mut out = Vec::new();
    for k in &known {
        let state = if gate.pending.iter().any(|p| p.version == k.version) {
            "pending"
        } else if gate.mismatched.contains(&k.version) {
            "applied (checksum mismatch)"
        } else if gate.dirty.contains(&k.version) {
            "failed (dirty)"
        } else {
            "applied"
        };
        out.push(format!("{}  {state}", k.name()));
    }
    for v in &gate.unknown {
        out.push(format!("{v:04}  applied (unknown to this binary)"));
    }
    out.push(if gate.is_inconsistent() {
        "status: inconsistent (serve refuses to start, exit 78)".to_string()
    } else if gate.pending.is_empty() {
        "status: up to date".to_string()
    } else {
        format!("status: {} pending", gate.pending.len())
    });
    Ok(out.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fresh_db;

    #[tokio::test]
    async fn reports_applied_migrations() {
        let Some(db) = fresh_db("cli_migrate_status").await else {
            return;
        };
        let out = render(&db.pool).await.expect("render");
        let names = [
            "0001_initial",
            "0002_private_reply_cids",
            "0003_eligibility_failures",
            "0004_lists_and_starter_packs",
            "0005_thread_mutes",
            "0006_bookmarks",
            "0007_activity_subscriptions",
            "0008_notification_prefs_v2",
            "0009_labeler_services",
            "0010_poll_posts",
            "0011_actor_view_completeness",
            "0012_mute_scope",
            "0013_via_refs",
            "0014_threadgates_and_postgates",
            "0015_drafts",
            "0016_search_and_trends",
            "0017_backfill_generation",
            "0018_subscribed_list_purpose",
            "0019_learned_inbound_blocks",
            "0020_operator_settings",
            "0021_member_post_refs",
            "0022_backfill_claim_indexes",
            // Private posting S2.
            "0023_private_post_display",
            // Private posting S3.
            "0024_bookmarks_private_tier",
            // Private posting S4.
            "0025_private_gates",
            // Private posting S5.
            "0026_quote_refs_private_tier",
            // Private posting S6.
            "0027_notify_private_tier",
            // Private posting S10 (the `following` audience).
            "0028_follows_verified",
            // Like and repost counts by account (#727).
            "0029_distinct_interaction_counts",
            // Replay below a settle: the listed revs (#723).
            "0030_listed_revs",
            // Membership not tied to hosting (#733).
            "0031_membership",
            // The web admin UI, S1 (#245, #735).
            "0032_admin_ui",
            // Scope recency S1 (#740).
            "0033_scope_recency",
            // The web admin UI, S2: settings (#754).
            "0034_operator_settings_history",
            // Private media filters, S1 (#757).
            "0035_private_media_kinds",
            // Actionable warnings S1: unavailable jobs (#766).
            "0036_unavailable_jobs",
            // Private notification preferences, S1 (#777).
            "0037_notify_prefs_private_tier",
            // The admin UI's Appearance page (#810).
            "0038_admin_appearance",
            // Degraded mode DM1: each repo's chain (#822).
            "0039_chain_rev",
            // Refract R2 (#830).
            "0040_refract",
            // Private activity subscriptions AS1 (#839).
            "0041_subscribe_private_tier",
            // Public root gates PRG1 (#850).
            "0042_public_root_gates",
            // Private appearance AP1 (#870).
            "0043_appearance_private_tier",
            // Private appearance retention AR1 (#873).
            "0044_appearance_retention",
            // Private blocks removed (#876).
            "0045_drop_private_blocks",
            // Refract reposts of restored posts RR3 (#894).
            "0046_refract_reposts",
            // Pronouns and plural systems (#896).
            "0047_plural",
            // System accounts (#907).
            "0048_system_accounts",
            // System accounts amendment 1: start without the key.
            "0049_system_accounts_pending",
            // Thread outline index S1 (#922).
            "0050_thread_outline",
            // The public page's self-check, since removed. Kept, unchanged:
            // it was applied on running instances, and the gate refuses a
            // missing or edited applied migration. Nothing writes its
            // `check` rows or `browser_hash` any more.
            "0051_public_check",
            // Private audiences held by this AppView.
            "0052_audiences_held",
            // The indexing modes' new names.
            "0053_indexing_mode_names",
            // Compact storage: shared ids and codecs.
            "0054_compact_ids",
            // Compact storage: follows and blocks.
            "0055_compact_follows_blocks",
            // Compact storage: likes, reposts and the count tables.
            "0056_compact_likes_reposts",
            // Compact storage: posts, search rows, feed items, tombstones.
            "0057_compact_posts",
            // Faster key text and `at_uri`.
            "0058_fast_tid_text",
            // Compact storage: lists, starter packs, gates, polls, labeler
            // services, self records and members' post references.
            "0059_compact_records",
            // Compact storage: actors.
            "0060_compact_actors",
            // Each operator's admin font.
            "0061_admin_font",
            "0062_full_indexing",
            // Full trials and their record.
            "0063_full_trials",
            "0064_full_crawl",
            "0065_full_labels",
            // A full trial's record of its fill's jobs.
            "0066_full_trial_jobs",
            // Counts deferred inside a writer transaction.
            "0067_deferred_counts",
            // A full trial's capacity samples.
            "0068_full_trial_samples",
            // Counts from a log, folded in the background.
            "0069_count_log",
            // Moderation services' labels.
            "0070_moderation_labels",
            // Their takedowns.
            "0071_takedowns",
            // Their roles: public and kryphocron services.
            "0072_moderation_roles",
            // Who took each takedown down.
            "0073_takedown_sources",
            // Kryphocron posts' values and their repairs; public records'
            // last CID change.
            "0074_private_values",
            // The hidden-post read log's table.
            "0075_aster_views",
            // Where a sign-in continues.
            "0076_admin_return_to",
            // Umbrae: spaces, their records, members, writers and labels.
            "0077_umbrae",
            // Kryphocron services label hidden posts too.
            "0078_umbrae_twin_subjects",
            // Umbrae labelers from cairn: their kinds and states.
            "0079_umbrae_labeler_kinds",
            // Umbrae v0.3.0: bookmarks held.
            "0080_umbrae_bookmarks",
            // Umbrae hidden notifications: first-seen times, mentions, seen.
            "0081_umbrae_notify_index",
            // Umbrae v0.4.0: reposts held, quote targets.
            "0082_umbrae_reposts_quotes",
            // Umbrae v0.4.1: hidden lists held, block lists enforced.
            "0083_umbrae_block_lists",
            // Umbrae v0.4.2: followers spaces, hidden profiles and follows, gates.
            "0084_umbrae_followers_gates",
            // Kryphocron services label hidden reposts too.
            "0085_umbrae_twin_reposts",
            // A member's client settings.
            "0086_client_settings",
            // Verification records of trusted verifiers.
            "0087_verifications",
            // Horizon Amp's music modules.
            "0088_music",
            // Verification badge records beside the stock ones.
            "0089_verification_badges",
            // Badge designs' images.
            "0090_badge_images",
            // Umbrae v0.5.0: stored space URIs in the at:space/ form.
            "0091_umbrae_space_uris",
            // Hidden bookmarks by subject.
            "0092_umbrae_bookmark_subjects",
            // Umbrae communities: the kinds and words widened; communities,
            // members, removals and managed-space readers.
            "0093_umbrae_communities",
            // Community feeds: their authors and posts.
            "0094_umbrae_feeds",
            // List subscriptions, for their blocks.
            "0095_umbrae_list_subscriptions",
            // Umbrae v0.7.3: profile spaces are their own kind.
            "0096_umbrae_profile_spaces",
            // Umbrae v0.8.0: communities kept here by key; roles reader and
            // writer; the account model's tables gone.
            "0097_umbrae_communities_v2",
            // Umbrae v0.8.0: community labelers, shown to their members only.
            "0098_umbrae_community_labelers",
            // Umbrae private accounts: the private space's kind and words,
            // the owners registered here, follow requests and blob refs.
            "0099_umbrae_private_accounts",
            // Umbrae v0.9.1: private accounts' approvals.
            "0100_umbrae_private_approvals",
            // Horizon Amp: the Amp list.
            "0101_music_access_grants",
            // Umbrae v0.9.0: RecordsTakendown repos, host moves, missing spaces.
            "0102_umbrae_sync_v090",
            // Umbrae v0.9.0: in-space labels, labeler accounts, everyone-space labelers.
            "0103_umbrae_space_labels",
            // Umbrae v0.10.6: block spaces, hidden blocks, the new records.
            "0104_umbrae_hidden_blocks",
            // Subscribed mute lists mute one way on Prism's hidden surfaces.
            "0105_umbrae_list_mutes",
            // Umbrae v0.10.7: unfollows of private accounts, approvals' first sightings.
            "0106_umbrae_private_unfollows",
            // Umbrae public labelers: a public moderation labeler's twin.
            "0107_umbrae_public_labelers",
            // Umbrae private accounts: the timeline's order, approvals by subject.
            "0108_umbrae_private_timeline",
            // Umbrae private accounts: notifications (seen time, targets, follow rows).
            "0109_umbrae_pa_notifications",
            // Umbrae new-post notifications: the preference record's word, top-level posts.
            "0110_umbrae_new_post_notifications",
            // Umbrae v0.10.13: each account's notification preference history.
            "0111_umbrae_prefs_history",
            // Raised request limits: the accounts on the list.
            "0112_rate_limits_raised",
            // Umbrae open access: the bans and the Umbrae users.
            "0113_umbrae_open_access",
            // Umbrae community invitations, kept for the invited account's notifications.
            "0114_umbrae_community_invites",
            // Umbrae v0.11.0: the new-post levels from putPreferences.
            "0115_umbrae_prefs_receipts",
            // Umbrae v0.11.0: the replies under public posts held before its rule.
            "0116_umbrae_grandfathered_replies",
            // Umbrae post lists by sortAt.
            "0117_umbrae_sort_at",
            // Umbrae community invitations that name their inviter.
            "0118_umbrae_invite_named",
            // Umbrae listRecords by sortAt.
            "0119_umbrae_record_sort",
            // Umbrae private listRecords by sortAt.
            "0120_umbrae_private_record_sort",
            // Refract: the accounts an operator removed.
            "0124_refract_removed",
            // Member invites: codes, who invited whom, and the operator's actions.
            "0125_member_invites",
            // Polls, and the votes counted from only-me spaces.
            "0126_polls",
            // Edits: post versions, and members' late public edits.
            "0127_edits",
            // Public poll votes, from the voters' own repos.
            "0128_public_poll_votes",
            // Poll notifications, and public posts' links to their polls.
            "0129_poll_notifications",
            // Host bans: servers, domains and address ranges.
            "0130_host_bans",
        ];
        let expected: Vec<String> = names.iter().map(|n| format!("{n}  applied")).chain(["status: up to date".to_string()]).collect();
        assert_eq!(out, expected.join("\n"));
        db.drop_db().await;
    }
}
