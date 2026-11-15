//! Post-deserialization validation of `app.toml`.
//!
//! Every problem is collected, so an operator fixes a bad config in one pass.
//! Rules stated by design-v2 are marked with their section; the others guard
//! values that would otherwise fail later at runtime (zero-rate token buckets,
//! a division by a zero budget, an empty private-relay set).

use std::collections::BTreeSet;

use super::sections::{
    COMMUNITY_NETWORK, FileConfig, LOCAL_APPVIEW, NetworkAuth, PrivateReadFloors,
};
use crate::net::Intent;

/// Metrics label for relays absent from `firehose.relay_labels` (§5.11).
pub const OTHER_RELAY_LABEL: &str = "other";

/// The largest `sync.head_max_age_secs` (private-threads design §5): a
/// runner or test config copied to a deploy cannot stretch the read path's
/// head check (§6.11.3) past this.
pub const MAX_HEAD_AGE_SECS: u64 = 600;

/// Validate a parsed file config, returning every problem found.
/// `public_hostname` is `APP_PUBLIC_HOSTNAME`, which a proxied service's
/// URL must not name (design-v3 §6.7.2.3 rule 4).
#[must_use]
pub fn problems(cfg: &FileConfig, public_hostname: &str) -> Vec<String> {
    let mut out = Vec::new();
    indexing(cfg, &mut out);
    firehose(cfg, &mut out);
    networks(cfg, &mut out);
    urls(cfg, &mut out);
    numbers(cfg, &mut out);
    crate::services::problems(cfg, public_hostname, &mut out);
    crate::net::transport::problems(&cfg.net, &mut out);
    crate::xrpc::rate_limit::problems(&cfg.rate_limits, &mut out);
    crate::xrpc::pools::problems(cfg, &mut out);
    crate::xrpc::backstop::problems(&cfg.auth, &mut out);
    if cfg.schema_backfill.batch_size == 0 {
        out.push("schema_backfill.batch_size must be at least 1".to_string());
    }
    if cfg.known_likers.scan_max_pages > 1000 {
        out.push("known_likers.scan_max_pages must be at most 1000".to_string());
    }
    if cfg.thread_v2.max_parents > 1000 {
        out.push("thread_v2.max_parents must be at most 1000".to_string());
    }
    if cfg.op_thread.max_walk > 1000 {
        out.push("op_thread.max_walk must be at most 1000".to_string());
    }
    // design-v3 §13: below these a Thread Lens response could add nothing,
    // or could never reach a parent beyond the ordinary view.
    for (key, value, least) in [
        ("threadlens.page_nodes", cfg.threadlens.page_nodes, 2),
        ("threadlens.listing_calls", cfg.threadlens.listing_calls, 2),
        ("threadlens.parent_rounds", cfg.threadlens.parent_rounds, 1),
        ("threadlens.verdict_round_timeout_ms", cfg.threadlens.verdict_round_timeout_ms, 1),
        ("threadlens.listing_timeout_ms", cfg.threadlens.listing_timeout_ms, 1),
    ] {
        if value < least {
            out.push(format!("{key} must be at least {least}"));
        }
    }
    lists_problems(cfg, &mut out);
    if !(1..=100).contains(&cfg.lists.read_listing_pages) {
        out.push("lists.read_listing_pages must be 1 to 100".to_string());
    }
    if cfg.known_followers.profile_scan_pages > 100 {
        out.push("known_followers.profile_scan_pages must be at most 100".to_string());
    }
    if !(1..=1000).contains(&cfg.known_followers.scan_max_pages) {
        out.push("known_followers.scan_max_pages must be 1 to 1000".to_string());
    }
    if cfg.starter_packs.counts_refresh_secs < 60 {
        out.push("starter_packs.counts_refresh_secs must be at least 60".to_string());
    }
    if !(60..=2_592_000).contains(&cfg.notifications.subscribed_post_max_age_secs) {
        out.push("notifications.subscribed_post_max_age_secs must be 60 to 2592000".to_string());
    }
    if cfg.identity.resolve_handle_cache_max == 0 {
        out.push("identity.resolve_handle_cache_max must be at least 1".to_string());
    }
    for (name, secs) in [
        ("resolve_handle_ttl_secs", cfg.identity.resolve_handle_ttl_secs),
        ("resolve_handle_negative_ttl_secs", cfg.identity.resolve_handle_negative_ttl_secs),
    ] {
        if !(1..=86_400).contains(&secs) {
            out.push(format!("identity.{name} must be 1 to 86400"));
        }
    }
    if !(1..=1000).contains(&cfg.labelers.get_services_max_dids) {
        out.push("labelers.get_services_max_dids must be 1 to 1000".to_string());
    }
    if !(1..=1000).contains(&cfg.labels.query_max_patterns) {
        out.push("labels.query_max_patterns must be 1 to 1000".to_string());
    }
    if cfg.drafts.max_per_actor == 0 {
        out.push("drafts.max_per_actor must be at least 1".to_string());
    }
    if !(1024..=16 * 1024 * 1024).contains(&cfg.drafts.max_bytes) {
        out.push("drafts.max_bytes must be 1024 to 16777216".to_string());
    }
    if cfg.bookmarks.count_floor == 0 {
        out.push("bookmarks.count_floor must be at least 1".to_string());
    }
    if cfg.bookmarks.max_per_actor == 0 {
        out.push("bookmarks.max_per_actor must be at least 1".to_string());
    }
    scope_problems(cfg, &mut out);
    if cfg.activity_subscriptions.max_per_actor == 0 {
        out.push("activity_subscriptions.max_per_actor must be at least 1".to_string());
    }
    if cfg.thread_mutes.max_per_actor == 0 {
        out.push("thread_mutes.max_per_actor must be at least 1".to_string());
    }
    if cfg.thread.max_nodes == 0 {
        out.push("thread.max_nodes must be at least 1".to_string());
    }
    discovery(cfg, &mut out);
    refract(cfg, &mut out);
    plural(cfg, &mut out);
    thread_outline(cfg, &mut out);
    moderation(cfg, public_hostname, &mut out);
    aster(cfg, &mut out);
    umbrae(cfg, &mut out);
    crate::public_page::config_problems(&cfg.public_page, &mut out);
    lookup(cfg, &mut out);
    #[cfg(feature = "standin-hosts")]
    crate::net::standin::problems(&cfg.standin, &mut out);
    out
}

/// `[lookup]`: at most ten labelers, each a DID; the check's AppView an
/// `https:` URL, its rate above 0.
fn lookup(cfg: &FileConfig, out: &mut Vec<String>) {
    let l = &cfg.lookup;
    if l.labelers.len() > super::LOOKUP_LABELERS_MAX {
        out.push(format!("lookup.labelers may name at most {} labelers", super::LOOKUP_LABELERS_MAX));
    }
    for d in &l.labelers {
        if !proto_blue::syntax::Did::is_valid(d) {
            out.push(format!("lookup.labelers: {d} is not a DID"));
        }
    }
    if !url::Url::parse(&l.bluesky_appview).is_ok_and(|u| u.scheme() == "https" && u.host_str().is_some()) {
        out.push("lookup.bluesky_appview must be an https: URL".to_string());
    }
    if !(l.bluesky_rate_per_sec.0.is_finite() && l.bluesky_rate_per_sec.0 > 0.0) {
        out.push("lookup.bluesky_rate_per_sec must be above 0".to_string());
    }
}

/// `[refract]` (refract design §3.1, §3.3): the communities list, run on
/// every save through the settings overlay, and the numbers.
fn refract(cfg: &FileConfig, out: &mut Vec<String>) {
    let r = &cfg.refract;
    let mut names = BTreeSet::new();
    let mut labelers = BTreeSet::new();
    for c in &r.communities {
        let at = format!("refract.communities[{}]", c.name);
        if c.name.trim().is_empty() || c.name.len() > 64 {
            out.push("refract.communities: every community needs a name of 1 to 64 characters".to_string());
        }
        if !names.insert(c.name.clone()) {
            out.push(format!("{at}: the name is used twice"));
        }
        if c.pds_patterns.is_empty() {
            out.push(format!("{at}.pds_patterns: needs at least one server"));
        }
        for p in &c.pds_patterns {
            if let Err(e) = pds_pattern(p) {
                out.push(format!("{at}.pds_patterns: {e}"));
            }
        }
        match c.tier {
            1 => match c.appview_network.as_deref() {
                None => out.push(format!("{at}: tier 1 needs appview_network")),
                // Checked while the feature and the entry are on: an inert
                // entry (the shipped default with the feature off) never
                // stops a start whose routing table has no such network.
                Some(n) if r.enabled && c.enabled => {
                    let usable = cfg.constellation.networks.iter().any(|net| net.name == n && net.enabled && net.appview_url != LOCAL_APPVIEW);
                    if !usable {
                        out.push(format!("{at}.appview_network: {n:?} is not an enabled network with an AppView"));
                    }
                }
                Some(_) => {}
            },
            2 => {
                if c.labeler_did.is_none() {
                    out.push(format!("{at}: tier 2 needs labeler_did"));
                }
                if c.appview_network.is_some() {
                    out.push(format!("{at}: tier 2 has no appview_network"));
                }
            }
            t => out.push(format!("{at}.tier: must be 1 or 2, not {t}")),
        }
        match (&c.labeler_did, c.label_source) {
            (Some(did), source) => {
                if !proto_blue::syntax::Did::is_valid(did) {
                    out.push(format!("{at}.labeler_did: {did:?} is not a DID"));
                }
                if !labelers.insert(did.clone()) {
                    out.push(format!("{at}.labeler_did: another community has the same labeler"));
                }
                match source {
                    None => out.push(format!("{at}: label_source is needed with labeler_did")),
                    Some(super::sections::LabelSource::Appview) if c.tier != 1 => {
                        out.push(format!("{at}.label_source: appview is for tier 1 only"));
                    }
                    Some(_) => {}
                }
                if c.gone_labels.is_empty() {
                    out.push(format!("{at}.gone_labels: needs at least one label"));
                }
            }
            (None, Some(_)) => out.push(format!("{at}: label_source needs labeler_did")),
            (None, None) => {}
        }
        if c.gone_labels.iter().any(|l| l.trim().is_empty()) {
            out.push(format!("{at}.gone_labels: a label is empty"));
        }
    }
    for (key, value) in [
        ("backfill_concurrency", r.backfill_concurrency),
        ("record_label_sweep_hours", r.record_label_sweep_hours),
        ("record_label_ttl_mins", r.record_label_ttl_mins),
        ("recheck_hours", r.recheck_hours),
        ("grace_days", r.grace_days),
        ("unverified_max_hours", r.unverified_max_hours),
        ("checker_concurrency", r.checker_concurrency),
        ("label_poll_secs", r.label_poll_secs),
        ("label_ff_pages_per_sec", r.label_ff_pages_per_sec),
        ("resync_days", r.resync_days),
        ("event_days", r.event_days),
    ] {
        if value == 0 {
            out.push(format!("refract.{key} must be at least 1"));
        }
    }
    for (key, value) in [
        ("sweep_rate_per_sec", r.sweep_rate_per_sec.0),
        ("bluesky_rate_per_sec", r.bluesky_rate_per_sec.0),
        ("per_pds_rate_per_sec", r.per_pds_rate_per_sec.0),
    ] {
        if !(value.is_finite() && value > 0.0) {
            out.push(format!("refract.{key} must be above 0"));
        }
    }
}

/// `[plural]` (plural-pronouns design §6).
fn plural(cfg: &FileConfig, out: &mut Vec<String>) {
    let p = &cfg.plural;
    if p.inline_wait_ms > 2500 {
        out.push("plural.inline_wait_ms must be at most 2500".to_string());
    }
    if !(1..=100).contains(&p.member_pages) {
        out.push("plural.member_pages must be 1 to 100".to_string());
    }
    if p.max_stream_lag_secs < 10 {
        out.push("plural.max_stream_lag_secs must be at least 10".to_string());
    }
    for (key, value) in [
        ("fill_concurrency", p.fill_concurrency),
        ("reverify_hours", p.reverify_hours),
        ("max_pending", p.max_pending),
    ] {
        if value == 0 {
            out.push(format!("plural.{key} must be at least 1"));
        }
    }
    for (key, value) in [("fill_rate_per_sec", p.fill_rate_per_sec.0), ("per_host_rate_per_sec", p.per_host_rate_per_sec.0)] {
        if !(value.is_finite() && value > 0.0) {
            out.push(format!("plural.{key} must be above 0"));
        }
    }
}

/// `[moderation]`: each entry of `services` and `kryphocron_services` is a
/// DID, not this Prism's own service DID, and not a repeat of an earlier
/// entry of its list; a `kryphocron_services` entry is not also in
/// `services`. Each bad entry is its own problem, naming its index and no
/// other entry's, so a lenient start sets aside that entry alone. One pass
/// per list, from the last index back, each index with at most one problem,
/// so setting one aside never moves the index of another.
fn moderation(cfg: &FileConfig, public_hostname: &str, out: &mut Vec<String>) {
    let own = format!("did:web:{public_hostname}");
    let m = &cfg.moderation;
    for (key, list) in [("kryphocron_services", &m.kryphocron_services), ("services", &m.services)] {
        for (i, did) in list.iter().enumerate().rev() {
            if !proto_blue::syntax::Did::is_valid(did) {
                out.push(format!("moderation.{key}[{i}] = {did:?} is not a DID"));
            } else if *did == own {
                out.push(format!("moderation.{key}[{i}] = {did:?} is this Prism's own service DID"));
            } else if list[..i].contains(did) {
                out.push(format!("moderation.{key}[{i}] = {did:?} is listed twice"));
            } else if key == "kryphocron_services" && m.services.contains(did) {
                out.push(format!("moderation.{key}[{i}] = {did:?} is also listed as a public moderation service; it keeps its public role"));
            }
        }
    }
    if !m.label_service.is_empty() {
        // Checked against the entries that pass their own checks, so a
        // label service set aside with its entry is set aside here too.
        let usable = m.services.iter().enumerate().any(|(i, d)| *d == m.label_service && proto_blue::syntax::Did::is_valid(d) && *d != own && !m.services[..i].contains(d));
        if !proto_blue::syntax::Did::is_valid(&m.label_service) || !usable {
            out.push(format!("moderation.label_service = {:?} is not one of moderation.services", m.label_service));
        }
    }
    if m.restore_wait_hours == 0 {
        out.push("moderation.restore_wait_hours must be at least 1".to_string());
    }
    if m.restore_notfound_hours == 0 || m.restore_notfound_hours > m.restore_wait_hours.max(1) {
        out.push("moderation.restore_notfound_hours must be 1 to restore_wait_hours".to_string());
    }
}

/// `[aster]`: each of `moderators` is a DID, and not a repeat of an
/// earlier entry; each bad entry is its own problem, naming its index, from
/// the last index back, so a lenient start sets aside that entry alone.
/// `log_retention_days` is at least 1.
fn aster(cfg: &FileConfig, out: &mut Vec<String>) {
    let list = &cfg.aster.moderators;
    for (i, did) in list.iter().enumerate().rev() {
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("aster.moderators[{i}] = {did:?} is not a DID"));
        } else if list[..i].contains(did) {
            out.push(format!("aster.moderators[{i}] = {did:?} is listed twice"));
        }
    }
    if !(1..=36_500).contains(&cfg.aster.log_retention_days) {
        out.push("aster.log_retention_days must be 1 to 36500".to_string());
    }
}

/// `[umbrae]`: each `labelers[].did` a DID, not listed twice, and not
/// also a moderation service; `account` a DID or empty; each
/// `hidden_post_readers` entry a DID; the bounds at least 1. Each bad
/// labeler entry is its own problem naming its index, from the last back,
/// so a lenient start sets aside that entry alone.
fn umbrae(cfg: &FileConfig, out: &mut Vec<String>) {
    let u = &cfg.umbrae;
    let m = &cfg.moderation;
    for (i, l) in u.labelers.iter().enumerate().rev() {
        let did = &l.did;
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("umbrae.labelers[{i}] = {did:?} is not a DID"));
        } else if u.labelers[..i].iter().any(|e| e.did == *did) {
            out.push(format!("umbrae.labelers[{i}] = {did:?} is listed twice"));
        } else if m.services.contains(did) || m.kryphocron_services.contains(did) {
            out.push(format!("umbrae.labelers[{i}] = {did:?} is also a moderation service"));
        }
    }
    if !u.account.is_empty() && !proto_blue::syntax::Did::is_valid(&u.account) {
        out.push(format!("umbrae.account = {:?} is not a DID", u.account));
    }
    for (i, did) in u.hidden_post_readers.iter().enumerate().rev() {
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("umbrae.hidden_post_readers[{i}] = {did:?} is not a DID"));
        }
    }
    for (key, value) in [
        ("serve_stale_mins", u64::from(u.serve_stale_mins)),
        ("blob_max_bytes", u.blob_max_bytes),
        ("blob_concurrency", u64::from(u.blob_concurrency)),
        ("repo_max_bytes", u.repo_max_bytes),
        ("sync_concurrency", u64::from(u.sync_concurrency)),
    ] {
        if value == 0 {
            out.push(format!("umbrae.{key} must be at least 1"));
        }
    }
}

/// `[thread_outline]` (thread outline design §4). Checked whether or not it
/// is enabled: every value is a plain bound.
fn thread_outline(cfg: &FileConfig, out: &mut Vec<String>) {
    let t = &cfg.thread_outline;
    if !(2..=365).contains(&t.window_days) {
        out.push("thread_outline.window_days must be 2 to 365".to_string());
    }
    if t.flush_ms > 10_000 {
        out.push("thread_outline.flush_ms must be at most 10000".to_string());
    }
    if u64::from(t.settle_secs) >= u64::from(t.window_days) * 86_400 {
        out.push("thread_outline.settle_secs must be shorter than window_days".to_string());
    }
    for (key, value) in [
        ("queue_messages", t.queue_messages),
        ("flush_ms", t.flush_ms),
        ("fresh_secs", t.fresh_secs),
        ("max_tree", t.max_tree),
        ("max_thread", t.max_thread),
    ] {
        if value == 0 {
            out.push(format!("thread_outline.{key} must be at least 1"));
        }
    }
}

/// `[search]`, `[suggestions]` and `[trends]` (design-v3 §7, §9, §13):
/// values with which a search or a refresh could not run at all.
fn discovery(cfg: &FileConfig, out: &mut Vec<String>) {
    let (search, suggestions, trends) = (&cfg.search, &cfg.suggestions, &cfg.trends);
    for (key, value) in [
        ("search.statement_timeout_ms", search.statement_timeout_ms),
        ("search.hits_total_timeout_ms", search.hits_total_timeout_ms),
        ("search.max_filter_values", u64::from(search.max_filter_values)),
        ("search.top_candidates", u64::from(search.top_candidates)),
        ("search.typeahead_candidates", u64::from(search.typeahead_candidates)),
        ("search.recent_window_days", u64::from(search.recent_window_days)),
        ("search.top_window_days", u64::from(search.top_window_days)),
        ("suggestions.active_days", u64::from(suggestions.active_days)),
        ("suggestions.pool_size", u64::from(suggestions.pool_size)),
        ("trends.topics_window_hours", u64::from(trends.topics_window_hours)),
        ("trends.window_hours", u64::from(trends.window_hours)),
        ("trends.candidate_count", u64::from(trends.candidate_count)),
        ("trends.subject_lookback_hours", u64::from(trends.subject_lookback_hours)),
        ("trends.aggregate_retention_hours", u64::from(trends.aggregate_retention_hours)),
        ("trends.refresh_timeout_ms", trends.refresh_timeout_ms),
    ] {
        if value == 0 {
            out.push(format!("{key} must be at least 1"));
        }
    }
    // The offset cursor of `top` pages over the candidates and no further.
    if search.max_offset > search.top_candidates {
        out.push(format!("search.max_offset = {} is above search.top_candidates = {}", search.max_offset, search.top_candidates));
    }
    for (key, value) in [
        ("trends.decay_half_life_hours", trends.decay_half_life_hours.0),
        ("trends.started_ratio", trends.started_ratio.0),
        ("trends.hot_ratio", trends.hot_ratio.0),
    ] {
        if !(value.is_finite() && value > 0.0) {
            out.push(format!("{key} must be a number above 0"));
        }
    }
    // The aggregate must hold every hour a trend reads.
    if trends.aggregate_retention_hours < trends.window_hours.max(trends.topics_window_hours) {
        out.push("trends.aggregate_retention_hours must cover trends.window_hours and trends.topics_window_hours".to_string());
    }
    if !trends.topic_link_template.contains("{tag}") {
        out.push("trends.topic_link_template must contain {tag}".to_string());
    }
}

/// `[scope]` ranges (scope-recency design §5).
fn scope_problems(cfg: &FileConfig, out: &mut Vec<String>) {
    let s = &cfg.scope;
    for (key, value, low, high) in [
        ("scope.reply_quote_days", s.reply_quote_days, 0, 3650),
        ("scope.like_repost_days", s.like_repost_days, 0, 3650),
        ("scope.rebuild_grace_days", s.rebuild_grace_days, 0, 30),
        ("scope.sweep_max_purges", s.sweep_max_purges, 1, 1_000_000),
    ] {
        if !(low..=high).contains(&value) {
            out.push(format!("{key} must be {low} to {high}"));
        }
    }
}

/// `[lists]` rule-4 keys (design-v3 §4.3, §13).
fn lists_problems(cfg: &FileConfig, out: &mut Vec<String>) {
    let l = &cfg.lists;
    for (name, value) in [
        ("subscribed_max_per_member", u64::from(l.subscribed_max_per_member)),
        ("max_owners_per_member", u64::from(l.max_owners_per_member)),
        ("subscribed_max_items", u64::from(l.subscribed_max_items)),
        ("subscription_tombstones_max_per_owner", u64::from(l.subscription_tombstones_max_per_owner)),
        ("sync_min_interval_secs", u64::from(l.sync_min_interval_secs)),
        ("sync_max_concurrent", u64::from(l.sync_max_concurrent)),
        ("sync_slow_max_concurrent", u64::from(l.sync_slow_max_concurrent)),
        ("sync_stuck_secs", u64::from(l.sync_stuck_secs)),
        ("subscribed_max_owner_listitems", l.subscribed_max_owner_listitems),
        ("sync_max_pages", u64::from(l.sync_max_pages)),
        ("sync_probe_call_secs", u64::from(l.sync_probe_call_secs)),
        ("sync_min_records_per_call_sec", u64::from(l.sync_min_records_per_call_sec)),
        ("sync_max_call_secs", u64::from(l.sync_max_call_secs)),
        ("sync_max_wall_secs", u64::from(l.sync_max_wall_secs)),
    ] {
        if value == 0 {
            out.push(format!("lists.{name} must be at least 1"));
        }
    }
    if l.sync_probe_call_secs > l.sync_max_call_secs {
        out.push("lists.sync_probe_call_secs must be at most lists.sync_max_call_secs".to_string());
    }
    // Two backfill workers always stay free for readiness jobs. Worker 0
    // never serves the lanes (public-indexing §8.4), so it is one of the
    // two: the lanes take at most `concurrency - 2` of the other workers.
    let lanes = u64::from(l.sync_max_concurrent) + u64::from(l.sync_slow_max_concurrent);
    if lanes + 2 > u64::from(cfg.backfill.concurrency) {
        out.push(format!(
            "lists.sync_max_concurrent + lists.sync_slow_max_concurrent ({lanes}) must be at most backfill.concurrency - 2 ({})",
            i64::from(cfg.backfill.concurrency) - 2
        ));
    }
    // On an idle host the wall bound must never cut an owner the records,
    // pages, throughput and in-call bounds would let finish.
    let rate = u64::from(cfg.backfill.per_pds_rate_per_sec.max(1));
    let least_wall = u64::from(l.sync_max_call_secs) + l.subscribed_max_owner_listitems.div_ceil(100).div_ceil(rate);
    if u64::from(l.sync_max_wall_secs) < least_wall {
        out.push(format!(
            "lists.sync_max_wall_secs must be at least {least_wall} (sync_max_call_secs + subscribed_max_owner_listitems / 100 / backfill.per_pds_rate_per_sec)"
        ));
    }
}

fn indexing(cfg: &FileConfig, out: &mut Vec<String>) {
    // `[full] kinds` names each group once.
    let mut seen = BTreeSet::new();
    for g in &cfg.full.kinds {
        if !seen.insert(*g) {
            out.push(format!("full.kinds: {:?} is listed twice", g.as_str()));
        }
    }
}

fn firehose(cfg: &FileConfig, out: &mut Vec<String>) {
    let fh = &cfg.firehose;
    let labels: BTreeSet<&str> = fh.relay_labels.values().map(String::as_str).collect();
    if labels.len() != fh.relay_labels.len() {
        out.push("firehose.relay_labels: each relay URL needs a distinct label".to_string());
    }
    if labels.contains(OTHER_RELAY_LABEL) {
        out.push(format!(
            "firehose.relay_labels: {OTHER_RELAY_LABEL:?} is reserved for unlisted relays"
        ));
    }
    for url in fh.relay_labels.keys() {
        if !(url.starts_with("wss://") || url.starts_with("ws://")) {
            out.push(format!("firehose.relay_labels: {url:?} is not a ws(s):// relay URL"));
        }
    }
    // §5.3: a private relay missing from relay_labels would fail private reads
    // closed forever.
    if fh.private_relays.is_empty() {
        out.push("firehose.private_relays must name at least one relay label".to_string());
    }
    for relay in &fh.private_relays {
        if !labels.contains(relay.as_str()) {
            out.push(format!(
                "firehose.private_relays: {relay:?} is not a value in firehose.relay_labels"
            ));
        }
    }
    for (key, value) in [
        ("firehose.stream_key", &fh.stream_key),
        ("firehose.group", &fh.group),
        ("firehose.consumer_name", &fh.consumer_name),
        ("firehose.dead_letter_stream", &fh.dead_letter_stream),
    ] {
        if value.trim().is_empty() {
            out.push(format!("{key} must not be empty"));
        }
    }
}

fn networks(cfg: &FileConfig, out: &mut Vec<String>) {
    let c = &cfg.constellation;
    let mut names = BTreeSet::new();
    for n in &c.networks {
        if n.name.trim().is_empty() {
            out.push("constellation.networks: a network has an empty name".to_string());
            continue;
        }
        if !names.insert(n.name.as_str()) {
            out.push(format!("constellation.networks: duplicate network {:?}", n.name));
        }
        let is_community = n.name == COMMUNITY_NETWORK;
        if is_community && n.appview_url != LOCAL_APPVIEW {
            out.push(format!(
                "constellation.networks: {COMMUNITY_NETWORK:?} must use appview_url = {LOCAL_APPVIEW:?}"
            ));
        }
        if !is_community {
            if n.appview_url == LOCAL_APPVIEW {
                out.push(format!(
                    "constellation.networks: only {COMMUNITY_NETWORK:?} may use appview_url = {LOCAL_APPVIEW:?} ({:?})",
                    n.name
                ));
            } else if let Err(e) = with_leave(cfg, &n.appview_url, &[Intent::Public], https_url(&n.appview_url)) {
                out.push(format!("constellation.networks[{}].appview_url: {e}", n.name));
            }
            if n.enabled && (n.rate_per_sec.unwrap_or(0) == 0 || n.burst.unwrap_or(0) == 0) {
                out.push(format!(
                    "constellation.networks[{}]: an enabled upstream needs rate_per_sec and burst > 0",
                    n.name
                ));
            }
        }
        // §8.1: startup rejects enabled service_jwt with an empty appview_did.
        if n.enabled && n.auth == NetworkAuth::ServiceJwt && n.appview_did.trim().is_empty() {
            out.push(format!(
                "constellation.networks[{}]: auth = \"service_jwt\" requires appview_did when enabled",
                n.name
            ));
        }
        if !n.appview_did.is_empty() && !proto_blue::syntax::Did::is_valid(&n.appview_did) {
            out.push(format!(
                "constellation.networks[{}].appview_did: {:?} is not a DID",
                n.name, n.appview_did
            ));
        }
        for p in &n.pds_patterns {
            if let Err(e) = pds_pattern(p) {
                out.push(format!("constellation.networks[{}].pds_patterns: {e}", n.name));
            }
        }
    }
    if c.community().is_none() {
        out.push(format!(
            "constellation.networks: a network named {COMMUNITY_NETWORK:?} is required"
        ));
    }
    let mut seen = BTreeSet::new();
    for name in &c.cascade.order {
        if name == COMMUNITY_NETWORK {
            out.push(format!(
                "constellation.cascade.order: {COMMUNITY_NETWORK:?} is served locally and cannot be a cascade step"
            ));
        } else if !names.contains(name.as_str()) {
            out.push(format!(
                "constellation.cascade.order: {name:?} is not a configured network"
            ));
        }
        if !seen.insert(name.as_str()) {
            out.push(format!("constellation.cascade.order: {name:?} is listed twice"));
        }
    }
    for p in &cfg.community.enroll_pds_patterns {
        if let Err(e) = pds_pattern(p) {
            out.push(format!("community.enroll_pds_patterns: {e}"));
        }
    }
}

fn urls(cfg: &FileConfig, out: &mut Vec<String>) {
    // §8.5: https only, except a test PLC.
    match url::Url::parse(&cfg.identity.plc_url) {
        Ok(u) if (u.scheme() == "https" || u.scheme() == "http") && u.host_str().is_some() => {}
        _ => out.push(format!(
            "identity.plc_url: {:?} must be an http(s) URL",
            cfg.identity.plc_url
        )),
    }
    // A PLC on a private literal is reached only as a listed test origin.
    #[cfg(feature = "standin-hosts")]
    {
        let private_literal = url::Url::parse(&cfg.identity.plc_url).ok().is_some_and(|u| {
            u.scheme() == "http"
                && match u.host() {
                    Some(url::Host::Ipv4(v4)) => crate::net::is_blocked(v4.into()),
                    Some(url::Host::Ipv6(v6)) => crate::net::is_blocked(v6.into()),
                    _ => false,
                }
        });
        if private_literal && !crate::net::standin::listed_for(&cfg.standin, &cfg.identity.plc_url, &[Intent::Public, Intent::Internal]) {
            out.push(format!(
                "identity.plc_url: {:?} names a private address that [standin] does not list for public and internal",
                cfg.identity.plc_url
            ));
        }
    }
    // Lodestar-reads §2.1: lodestar over https only (or a listed test
    // origin), with no query, fragment or credentials. No plain-http
    // exception: that stays the PLC directory's alone.
    if let Some(url) = cfg.identity.lodestar() {
        let checked = match url::Url::parse(url) {
            Ok(u) if u.scheme() == "https"
                && u.host_str().is_some()
                && u.query().is_none()
                && u.fragment().is_none()
                && u.username().is_empty()
                && u.password().is_none() =>
            {
                Ok(())
            }
            Ok(_) => Err(format!(
                "identity.lodestar_url = {url:?} must be an https URL with a host and no query, fragment or credentials"
            )),
            Err(e) => Err(format!("identity.lodestar_url = {url:?} is not a URL: {e}")),
        };
        if let Err(e) = with_leave(cfg, url, &[Intent::Public], checked) {
            out.push(e);
        }
    }
    // §5.14.4: Farsight over https only (or a listed test origin).
    if let Some(url) = &cfg.farsight.url {
        let checked = match url::Url::parse(url) {
            Ok(u) if u.scheme() == "https" && u.host_str().is_some() => Ok(()),
            Ok(_) => Err(format!("farsight.url = {url:?} must be an https URL")),
            Err(e) => Err(format!("farsight.url = {url:?} is not a URL: {e}")),
        };
        if let Err(e) = with_leave(cfg, url, &[Intent::Public, Intent::Internal], checked) {
            out.push(e);
        }
    }
    for (key, value, intents) in [
        ("microcosm.slingshot_url", &cfg.microcosm.slingshot_url, &[Intent::Public][..]),
        ("microcosm.constellation_url", &cfg.microcosm.constellation_url, &[Intent::Public, Intent::Internal][..]),
        // No leave: an empty intent list is never listed.
        ("video.cdn_url", &cfg.video.cdn_url, &[][..]),
    ] {
        if let Err(e) = with_leave(cfg, value, intents, https_url(value)) {
            out.push(format!("{key}: {e}"));
        }
    }
}

/// `checked`, an https rule's result, with the Phase B leave (stand-in
/// design §3.3 rule 8): in a test build, an `http` value whose origin is
/// listed for every one of `intents` passes. In any other build, `checked`.
fn with_leave(_cfg: &FileConfig, _value: &str, _intents: &[Intent], checked: Result<(), String>) -> Result<(), String> {
    #[cfg(feature = "standin-hosts")]
    {
        if checked.is_err() && crate::net::standin::listed_for(&_cfg.standin, _value, _intents) {
            return Ok(());
        }
    }
    checked
}

fn numbers(cfg: &FileConfig, out: &mut Vec<String>) {
    let nonzero: [(&str, u64); 45] = [
        ("firehose.batch_size", u64::from(cfg.firehose.batch_size)),
        ("firehose.lane_batch", u64::from(cfg.firehose.lane_batch)),
        ("firehose.writer_lanes", u64::from(cfg.firehose.writer_lanes)),
        ("firehose.lane_queue", u64::from(cfg.firehose.lane_queue)),
        ("firehose.dedupe_window_secs", cfg.firehose.dedupe_window_secs),
        ("firehose.dedupe_repos", cfg.firehose.dedupe_repos),
        ("firehose.deterministic_attempts", u64::from(cfg.firehose.deterministic_attempts)),
        ("identity.did_fresh_secs", cfg.identity.did_fresh_secs),
        ("identity.jwt_issuer_tracker_max", cfg.identity.jwt_issuer_tracker_max),
        ("identity.refresher_concurrency", u64::from(cfg.identity.refresher_concurrency)),
        ("identity.refresher_queue_max", cfg.identity.refresher_queue_max),
        ("kryphocron.oracle_freshness_bound_secs", cfg.kryphocron.oracle_freshness_bound_secs),
        ("private_read.bind_concurrency", u64::from(cfg.private_read.bind_concurrency)),
        ("private_read.membership_retry_after_secs", cfg.private_read.membership_retry_after_secs),
        ("private_search.scan_candidates", u64::from(cfg.private_search.scan_candidates)),
        ("private_search.span_hours", u64::from(cfg.private_search.span_hours)),
        ("private_search.max_age_days", u64::from(cfg.private_search.max_age_days)),
        ("sync.max_probe_rate_per_host", u64::from(cfg.sync.max_probe_rate_per_host)),
        ("sync.read_fetch_rate_per_host", u64::from(cfg.sync.read_fetch_rate_per_host)),
        ("sync.catch_up_rate_per_host", u64::from(cfg.sync.catch_up_rate_per_host)),
        ("index_request.catch_up_min_interval_secs", cfg.index_request.catch_up_min_interval_secs),
        ("index_request.catch_up_max_pages", u64::from(cfg.index_request.catch_up_max_pages)),
        ("backfill.concurrency", u64::from(cfg.backfill.concurrency)),
        ("backfill.per_pds_rate_per_sec", u64::from(cfg.backfill.per_pds_rate_per_sec)),
        ("backfill.follows_pass_ceiling", cfg.backfill.follows_pass_ceiling),
        ("counts.refresh_rate_per_sec", u64::from(cfg.counts.refresh_rate_per_sec)),
        ("retention.tombstone_days", u64::from(cfg.retention.tombstone_days)),
        ("cache.read_time_bytes", cfg.cache.read_time_bytes),
        ("cache.viewer_private_ttl_secs", cfg.cache.viewer_private_ttl_secs),
        ("cache.viewer_private_max", cfg.cache.viewer_private_max),
        ("cache.viewer_private_per_viewer_max", cfg.cache.viewer_private_per_viewer_max),
        ("full_crawl.repos_per_sec", u64::from(cfg.full_crawl.repos_per_sec)),
        ("full_crawl.per_pds_rate_per_sec", u64::from(cfg.full_crawl.per_pds_rate_per_sec)),
        ("full_crawl.concurrency", u64::from(cfg.full_crawl.concurrency)),
        ("full_crawl.max_car_bytes", cfg.full_crawl.max_car_bytes),
        ("full_crawl.plc_rate_per_sec", u64::from(cfg.full_crawl.plc_rate_per_sec)),
        ("full_crawl.max_attempts", u64::from(cfg.full_crawl.max_attempts)),
        ("full_crawl.claim_lease_secs", u64::from(cfg.full_crawl.claim_lease_secs)),
        ("full_crawl.batch_ops", u64::from(cfg.full_crawl.batch_ops)),
        ("full_crawl.yield_above_lag_secs", u64::from(cfg.full_crawl.yield_above_lag_secs)),
        ("full.relist_pages_per_sec", u64::from(cfg.full.relist_pages_per_sec)),
        ("full.status_pass_pages_per_sec", u64::from(cfg.full.status_pass_pages_per_sec)),
        ("full.label_cache_secs", u64::from(cfg.full.label_cache_secs)),
        ("full_trial.trim_margin_minutes", u64::from(cfg.full_trial.trim_margin_minutes)),
        ("full.shed_margin_minutes", u64::from(cfg.full.shed_margin_minutes)),
    ];
    for (key, value) in nonzero {
        if value == 0 {
            out.push(format!("{key} must be greater than 0"));
        }
    }
    if cfg.db.pool_size == crate::config::PoolSize::Fixed(0) {
        out.push("db.pool_size must be \"auto\" or greater than 0".to_string());
    }
    if cfg.full.pause_free_percent > 98 {
        out.push("full.pause_free_percent must be at most 98".to_string());
    }
    for did in &cfg.full.label_sources {
        if !proto_blue::syntax::Did::is_valid(did) {
            out.push(format!("full.label_sources: {did:?} is not a DID"));
        }
    }
    // No budget is allowed; a budget of nothing is not.
    if cfg.storage.budget_bytes == Some(0) {
        out.push("storage.budget_bytes must be greater than 0 (leave it out for no budget)".to_string());
    }
    // Floors are 0 (off) by default and at most 10 s (timing-floors design §2).
    for (key, ms) in cfg.private_read.floor_ms.entries() {
        if ms > PrivateReadFloors::MAX_MS {
            out.push(format!("private_read.floor_ms.{key} must be at most {}", PrivateReadFloors::MAX_MS));
        }
    }
    if cfg.identity.did_fresh_secs >= cfg.identity.did_stale_max_secs {
        out.push("identity.did_fresh_secs must be less than identity.did_stale_max_secs".to_string());
    }
    // Lodestar-reads §2.12.
    if !(100..=10_000).contains(&cfg.identity.lodestar_timeout_ms) {
        out.push("identity.lodestar_timeout_ms must be between 100 and 10000".to_string());
    }
    // Below these the counts folder would only spin.
    if cfg.counts.fold_interval_ms < 10 {
        out.push("counts.fold_interval_ms must be at least 10".to_string());
    }
    if cfg.counts.fold_slice_rows < 1000 {
        out.push("counts.fold_slice_rows must be at least 1000".to_string());
    }
    if cfg.counts.fresh_secs > cfg.counts.stale_max_secs {
        out.push("counts.fresh_secs must not exceed counts.stale_max_secs".to_string());
    }
    // A span no longer than the search's reach (private posting §8).
    let search = &cfg.private_search;
    if u64::from(search.span_hours) > 24 * u64::from(search.max_age_days) {
        out.push("private_search.span_hours must be at most 24 × private_search.max_age_days".to_string());
    }
    // Private activity subscriptions (private-activity-subs design §4.3).
    let notify = &cfg.private_notify;
    if !(1..=3000).contains(&notify.activity_subscriptions_max) {
        out.push("private_notify.activity_subscriptions_max must be 1 to 3000".to_string());
    }
    if !(10..=120).contains(&notify.subscribed_post_retry_secs) {
        out.push("private_notify.subscribed_post_retry_secs must be 10 to 120".to_string());
    }
    // The push service: url and service_did together, https, a DID.
    let push = &cfg.private_push;
    match (&push.url, &push.service_did) {
        (None, None) => {}
        (Some(url), Some(did)) => {
            let checked = match url::Url::parse(url) {
                Ok(u) if u.scheme() == "https" && u.host_str().is_some() => Ok(()),
                Ok(_) => Err(format!("private_push.url = {url:?} must be an https URL")),
                Err(e) => Err(format!("private_push.url = {url:?} is not a URL: {e}")),
            };
            if let Err(e) = with_leave(cfg, url, &[Intent::Public], checked) {
                out.push(e);
            }
            if !proto_blue::syntax::Did::is_valid(did) {
                out.push(format!("private_push.service_did = {did:?} is not a DID"));
            }
        }
        _ => out.push("private_push.url and private_push.service_did must be set together".to_string()),
    }
    if !(1..=60).contains(&push.batch_secs) {
        out.push("private_push.batch_secs must be 1 to 60".to_string());
    }
    if !(500..=30_000).contains(&push.timeout_ms) {
        out.push("private_push.timeout_ms must be 500 to 30000".to_string());
    }
    if !(100..=1_000_000).contains(&push.max_pending) {
        out.push("private_push.max_pending must be 100 to 1000000".to_string());
    }
    // The private-threads walk and paging (private-threads design §5).
    let read = &cfg.private_read;
    if !(1..=100).contains(&read.max_chain) {
        out.push("private_read.max_chain must be 1 to 100".to_string());
    }
    // fast-reads design §4.1: at least a minute, at most an hour.
    if !(60..=3600).contains(&read.membership_valid_for_secs) {
        out.push("private_read.membership_valid_for_secs must be 60 to 3600".to_string());
    }
    if read.page_reads_factor == 0 {
        out.push("private_read.page_reads_factor must be greater than 0".to_string());
    }
    if read.walk_batch_max == 0 {
        out.push("private_read.walk_batch_max must be greater than 0".to_string());
    }
    if !(1..=3600).contains(&cfg.community.reindex_retry_secs) {
        out.push("community.reindex_retry_secs must be 1 to 3600".to_string());
    }
    // Degraded-mode design §3.7, §7: retryAfter's bounds.
    if !(1..=3600).contains(&read.degraded_retry_min_secs) {
        out.push("private_read.degraded_retry_min_secs must be 1 to 3600".to_string());
    }
    if !(read.degraded_retry_min_secs..=3600).contains(&read.degraded_retry_max_secs) {
        out.push("private_read.degraded_retry_max_secs must be at least private_read.degraded_retry_min_secs and at most 3600".to_string());
    }
    if cfg.sync.head_max_age_secs > MAX_HEAD_AGE_SECS {
        out.push(format!("sync.head_max_age_secs must be at most {MAX_HEAD_AGE_SECS}"));
    }
    // Admin UI sessions (admin-ui design §5.4).
    let admin = &cfg.admin;
    if admin.session_idle_secs == 0 {
        out.push("admin.session_idle_secs must be greater than 0".to_string());
    }
    if admin.session_idle_secs > admin.session_max_secs {
        out.push("admin.session_idle_secs must not exceed admin.session_max_secs".to_string());
    }
}

/// An absolute `https://` URL with a host.
fn https_url(value: &str) -> Result<(), String> {
    match url::Url::parse(value) {
        Ok(u) if u.scheme() == "https" && u.host_str().is_some() => Ok(()),
        Ok(_) => Err(format!("{value:?} must be an https:// URL (§8.5)")),
        Err(e) => Err(format!("{value:?} is not a URL: {e}")),
    }
}

/// A PDS host pattern: an exact lowercase host, or `*.` followed by one (§8.2).
///
/// # Errors
///
/// A reason string when the pattern is malformed.
pub fn pds_pattern(pattern: &str) -> Result<(), String> {
    let host = pattern.strip_prefix("*.").unwrap_or(pattern);
    super::env::validate_hostname(host).map_err(|e| format!("{pattern:?}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// design-v3 §13: the search, suggestion and trend defaults are valid,
    /// and a value a search or a refresh could not run with is named.
    #[test]
    fn discovery_settings_are_checked() {
        let found = |toml: &str| {
            let mut out = Vec::new();
            discovery(&FileConfig::parse(toml).expect("parse"), &mut out);
            out
        };
        assert_eq!(found(""), Vec::<String>::new());
        for (toml, needle) in [
            ("[search]\nstatement_timeout_ms = 0\n", "search.statement_timeout_ms must be at least 1"),
            ("[search]\nmax_offset = 5000\n", "search.max_offset = 5000 is above search.top_candidates = 2000"),
            ("[suggestions]\npool_size = 0\n", "suggestions.pool_size must be at least 1"),
            ("[trends]\ndecay_half_life_hours = 0.0\n", "trends.decay_half_life_hours must be a number above 0"),
            ("[trends]\nwindow_hours = 100\n", "trends.aggregate_retention_hours must cover"),
            ("[trends]\ntopic_link_template = \"/hashtag\"\n", "trends.topic_link_template must contain {tag}"),
        ] {
            let out = found(toml);
            assert!(out.iter().any(|p| p.contains(needle)), "{needle:?} not in {out:?}");
        }
        // A suggested topic needs its topic and its link.
        assert!(FileConfig::parse("[[trends.suggested_topics]]\ntopic = \"#x\"\n").is_err());
    }

    /// design-v3 §5.14.4: `farsight.url` must be an https URL. The rule
    /// lives here, beside the other upstream URLs, with its texts as they
    /// were in `farsight::config_problems`.
    #[test]
    fn farsight_url_must_be_https() {
        let found = |toml: &str| problems(&FileConfig::parse(toml).expect("parse"), "appview.example.com");
        let has = |toml: &str, needle: &str| {
            let out = found(toml);
            assert!(out.iter().any(|p| p.contains(needle)), "{needle:?} not in {out:?}");
        };
        assert!(!found("[farsight]\nurl = \"https://farsight.example.net\"\n").iter().any(|p| p.contains("farsight.url")));
        has("[farsight]\nurl = \"http://farsight.example.net\"\n", "farsight.url = \"http://farsight.example.net\" must be an https URL");
        has("[farsight]\nurl = \"farsight\"\n", "farsight.url = \"farsight\" is not a URL");
    }

    /// `[private_push]`: off by default; url and service_did together, the
    /// url https, the DID a DID, the numbers in range.
    #[test]
    fn private_push_rules() {
        let found = |toml: &str| problems(&FileConfig::parse(toml).expect("parse"), "appview.example.com");
        let push = |toml: &str| found(toml).into_iter().filter(|p| p.contains("private_push")).collect::<Vec<_>>();
        assert!(push("").is_empty());
        assert!(push("[private_push]\nurl = \"https://push.example.net\"\nservice_did = \"did:web:push.example.net\"\n").is_empty());
        assert_eq!(push("[private_push]\nurl = \"https://push.example.net\"\n"), ["private_push.url and private_push.service_did must be set together"]);
        assert_eq!(push("[private_push]\nservice_did = \"did:web:push.example.net\"\n"), ["private_push.url and private_push.service_did must be set together"]);
        assert_eq!(
            push("[private_push]\nurl = \"http://push.example.net\"\nservice_did = \"did:web:push.example.net\"\n"),
            ["private_push.url = \"http://push.example.net\" must be an https URL"]
        );
        assert_eq!(
            push("[private_push]\nurl = \"https://push.example.net\"\nservice_did = \"push\"\n"),
            ["private_push.service_did = \"push\" is not a DID"]
        );
        assert_eq!(
            push("[private_push]\nbatch_secs = 0\ntimeout_ms = 1\nmax_pending = 1\n"),
            [
                "private_push.batch_secs must be 1 to 60",
                "private_push.timeout_ms must be 500 to 30000",
                "private_push.max_pending must be 100 to 1000000",
            ]
        );
    }
}
