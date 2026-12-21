//! The marked blocks of every page: the sections a form's answer replaces,
//! and the refreshed blocks sent with every answer on their page.
//!
//! A section is `<!--s:{id}--><div id="{id}" data-section>…</div><!--/s:{id}-->`
//! and holds the fields the operator types into or chooses. A refreshed
//! block is `<!--r:{id}--><div id="{id}">…</div><!--/r:{id}-->` and holds only
//! text, links, hidden inputs and buttons; one that also holds forms is a
//! section too (`data-section` on its element). Every signed-in page has
//! the refreshed block `banners`; the Bans tabs also have `tabs`.

use super::menu::{PageId, Tab};

/// What a block is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The target of the forms inside it.
    Section,
    /// Sent with every answer on its page.
    Refreshed,
    /// Both.
    Both,
}

impl Kind {
    /// Whether forms inside it are aimed at it.
    #[must_use]
    pub fn target(self) -> bool {
        matches!(self, Self::Section | Self::Both)
    }

    /// Whether it is sent with every answer on its page.
    #[must_use]
    pub fn refreshed(self) -> bool {
        matches!(self, Self::Refreshed | Self::Both)
    }
}

use Kind::{Both, Refreshed, Section};

/// The settings block of a feature page.
const SETTINGS: (&str, Kind) = ("settings", Section);

const MEMBERS: &[(&str, Kind)] = &[("member-stats", Refreshed), ("member-add", Section), ("member-list", Both), ("member-deny", Section), ("member-denials", Both), SETTINGS];
const OPERATORS: &[(&str, Kind)] = &[("operator-list", Both), ("operator-add", Section), ("host-list", Both), ("host-add", Section)];
const LOOKUP: &[(&str, Kind)] =
    &[("lookup-account", Refreshed), ("lookup-labels", Both), ("lookup-label-add", Section), ("lookup-bluesky", Refreshed), ("lookup-jobs", Refreshed), ("lookup-actions", Both), SETTINGS];
const INVITES: &[(&str, Kind)] =
    &[("invites-status", Refreshed), ("invites-search", Section), ("invites-member", Section), ("invites-disabled", Both), ("invites-flagged", Refreshed), SETTINGS];
const LABELS: &[(&str, Kind)] = &[("label-add", Section), ("labels-services", Both), ("labels-waiting", Refreshed), ("labels-list", Both), SETTINGS];
const BLOCKS: &[(&str, Kind)] =
    &[("host-blocks", Both), ("host-ban-add", Section), ("address-blocks", Both), ("blocked-now", Refreshed), ("blocks-status", Refreshed), SETTINGS];
const ASTER: &[(&str, Kind)] = &[("aster-moderators", Refreshed), SETTINGS];
const MUSIC: &[(&str, Kind)] = &[SETTINGS, ("amp-list", Section), ("music-actions", Section), ("music-marks", Refreshed)];
const COMMUNITIES: &[(&str, Kind)] = &[("host-bans", Both), ("host-ban-add", Section), ("account-bans", Section), ("returning-accounts", Both), ("tabs", Refreshed), ("refract-files", Both), ("refract-switch", Both), ("refract-list", Section), ("refract-pending", Refreshed), SETTINGS];
const ACCOUNTS: &[(&str, Kind)] = &[("tabs", Refreshed), ("account-add", Section), ("accounts-filter", Section), ("accounts-list", Both)];
const PENDING: &[(&str, Kind)] = &[("tabs", Refreshed), ("pending-list", Both)];
const ACCOUNT: &[(&str, Kind)] = &[("account-state", Refreshed), ("account-actions", Section), ("account-labels", Refreshed), ("account-events", Refreshed)];
const ONLY_SETTINGS: &[(&str, Kind)] = &[SETTINGS];
const UMBRAE_COMMUNITIES: &[(&str, Kind)] = &[SETTINGS, ("everyone-labelers", Section), ("umbrae-communities", Section)];
const LIMITS: &[(&str, Kind)] = &[SETTINGS, ("raised-limits", Section)];
const UMBRAE: &[(&str, Kind)] = &[("umbrae-bans", Section), SETTINGS];
const PUBLIC_PAGE: &[(&str, Kind)] = &[("public-status", Refreshed), SETTINGS];
const LOOKUPS: &[(&str, Kind)] = &[("lookups-status", Refreshed), SETTINGS];
const INDEXING: &[(&str, Kind)] = &[("indexing-switch", Section), ("indexing-full", Refreshed), ("indexing-trial", Both), SETTINGS];
const STORAGE: &[(&str, Kind)] = &[("storage-status", Refreshed), SETTINGS];
const JOBS: &[(&str, Kind)] = &[("jobs-sync", Refreshed), ("jobs-unread", Refreshed), ("jobs-failed", Both), ("jobs-cleanup", Both)];
const PROBLEMS: &[(&str, Kind)] = &[("problems-records", Both)];
const HEALTH: &[(&str, Kind)] = &[("health-checks", Both), ("health-figures", Refreshed)];
const SETTINGS_INDEX: &[(&str, Kind)] = &[("settings-lists", Refreshed)];
const NONE: &[(&str, Kind)] = &[];

/// The marked blocks of the page at `path` (query ignored), in page order,
/// the frame's `banners` not included.
#[must_use]
pub fn of(path: &str) -> &'static [(&'static str, Kind)] {
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    if path == Tab::Communities.href() {
        return COMMUNITIES;
    }
    if path == Tab::Accounts.href() {
        return ACCOUNTS;
    }
    if path == Tab::Pending.href() {
        return PENDING;
    }
    if path.starts_with("/admin/communities/accounts/") {
        return ACCOUNT;
    }
    match PageId::at(path) {
        Some(PageId::Members) => MEMBERS,
        Some(PageId::Operators) => OPERATORS,
        Some(PageId::LookUp) => LOOKUP,
        Some(PageId::Invites) => INVITES,
        Some(PageId::Labels) => LABELS,
        Some(PageId::Blocks) => BLOCKS,
        Some(PageId::Aster) => ASTER,
        Some(PageId::Music) => MUSIC,
        Some(PageId::UmbraeCommunities) => UMBRAE_COMMUNITIES,
        Some(PageId::Umbrae) => UMBRAE,
        Some(PageId::ThreadLens | PageId::Verification | PageId::Private | PageId::Apps | PageId::Services | PageId::Profiles) => ONLY_SETTINGS,
        Some(PageId::Limits) => LIMITS,
        Some(PageId::PublicPage) => PUBLIC_PAGE,
        Some(PageId::AccountLookups) => LOOKUPS,
        Some(PageId::Indexing) => INDEXING,
        Some(PageId::Storage) => STORAGE,
        Some(PageId::Jobs) => JOBS,
        Some(PageId::Problems) => PROBLEMS,
        Some(PageId::Health) => HEALTH,
        Some(PageId::Settings) => SETTINGS_INDEX,
        _ => NONE,
    }
}

/// Whether the page at `path` has a block `id`.
#[must_use]
pub fn has(path: &str, id: &str) -> bool {
    id == "banners" || of(path).iter().any(|(b, _)| *b == id)
}
