//! The admin's pages, their names and where they live: one source for the
//! sidebar, each page's `<title>`, eyebrow and h1, the redirects from old
//! addresses, and where Cancel and Back may go.
//!
//! Every page has a [`PageId`] and a [`PAGES`] row. The pages in [`MENU`]
//! (and Appearance) exist: they are routed, linked and accepted as a way
//! back.

use std::fmt::Write as _;

/// A page of the admin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PageId {
    Home,
    Members,
    Operators,
    LookUp,
    Invites,
    Labels,
    Blocks,
    Communities,
    ThreadLens,
    Aster,
    Music,
    Verification,
    UmbraeCommunities,
    Indexing,
    Storage,
    Jobs,
    Problems,
    Private,
    Umbrae,
    Apps,
    Services,
    PublicPage,
    Relays,
    AccountLookups,
    Profiles,
    Limits,
    Health,
    Stats,
    About,
    Audit,
    Settings,
    Appearance,
}

/// A heading of the sidebar.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SectionKey {
    Overview,
    People,
    Moderation,
    Modules,
    Data,
    Private,
    Apps,
    Network,
    System,
}

/// A page: its address, its name, the product it belongs to, and the
/// sidebar heading it sits under (none for Appearance).
#[derive(Debug)]
pub struct Page {
    pub id: PageId,
    pub href: &'static str,
    pub name: &'static str,
    pub tag: Option<&'static str>,
    pub section: Option<SectionKey>,
}

/// The sidebar's headings in order: key (for element ids) and label.
pub const SECTIONS: &[(SectionKey, &str, &str)] = &[
    (SectionKey::Overview, "overview", "Overview"),
    (SectionKey::People, "people", "People"),
    (SectionKey::Moderation, "moderation", "Moderation"),
    (SectionKey::Modules, "modules", "Modules"),
    (SectionKey::Data, "data", "Data"),
    (SectionKey::Private, "private", "Kryphocron and Umbrae"),
    (SectionKey::Apps, "apps", "Apps"),
    (SectionKey::Network, "network", "Network"),
    (SectionKey::System, "system", "System"),
];

const fn page(id: PageId, href: &'static str, name: &'static str, tag: Option<&'static str>, section: Option<SectionKey>) -> Page {
    Page { id, href, name, tag, section }
}

/// Every page, in the sidebar's order, Appearance last.
pub const PAGES: &[Page] = &[
    page(PageId::Home, "/admin", "Home", None, Some(SectionKey::Overview)),
    page(PageId::Members, "/admin/members", "Members", None, Some(SectionKey::People)),
    page(PageId::Operators, "/admin/operators", "Operators", None, Some(SectionKey::People)),
    page(PageId::LookUp, "/admin/lookup", "Look up", None, Some(SectionKey::People)),
    page(PageId::Invites, "/admin/invites", "Invites", None, Some(SectionKey::People)),
    page(PageId::Labels, "/admin/labels", "Labels", Some("Cairn/Ozone"), Some(SectionKey::Moderation)),
    page(PageId::Blocks, "/admin/blocks", "Blocks", Some("Farsight"), Some(SectionKey::Moderation)),
    page(PageId::Communities, "/admin/communities", "Bans", Some("Refract"), Some(SectionKey::Moderation)),
    page(PageId::ThreadLens, "/admin/thread-lens", "Thread Lens", None, Some(SectionKey::Moderation)),
    page(PageId::Aster, "/admin/modules/aster", "Reveal (Moderation)", Some("Cairn"), Some(SectionKey::Modules)),
    page(PageId::Music, "/admin/modules/music", "Music", Some("Horizon Amp"), Some(SectionKey::Modules)),
    page(PageId::Verification, "/admin/modules/verification", "Verification", None, Some(SectionKey::Modules)),
    page(PageId::UmbraeCommunities, "/admin/modules/communities", "Communities", Some("umbrae"), Some(SectionKey::Modules)),
    page(PageId::Indexing, "/admin/indexing", "Indexing", None, Some(SectionKey::Data)),
    page(PageId::Storage, "/admin/storage", "Storage", None, Some(SectionKey::Data)),
    page(PageId::Jobs, "/admin/jobs", "Jobs", None, Some(SectionKey::Data)),
    page(PageId::Problems, "/admin/problems", "Problems", None, Some(SectionKey::Data)),
    page(PageId::Private, "/admin/private", "Kryphocron posts", Some("kryphocron"), Some(SectionKey::Private)),
    page(PageId::Umbrae, "/admin/private/umbrae", "Umbrae posts", Some("umbrae"), Some(SectionKey::Private)),
    page(PageId::Apps, "/admin/apps", "What apps see", None, Some(SectionKey::Apps)),
    page(PageId::Services, "/admin/services", "Extra services", None, Some(SectionKey::Apps)),
    page(PageId::PublicPage, "/admin/public-page", "Public page", None, Some(SectionKey::Apps)),
    page(PageId::Relays, "/admin/relays", "Relays", None, Some(SectionKey::Network)),
    page(PageId::AccountLookups, "/admin/account-lookups", "Account lookups", Some("lodestar"), Some(SectionKey::Network)),
    page(PageId::Profiles, "/admin/profiles", "Profiles and caching", None, Some(SectionKey::Network)),
    page(PageId::Limits, "/admin/limits", "Request limits", None, Some(SectionKey::Network)),
    page(PageId::Health, "/admin/health", "Health", None, Some(SectionKey::System)),
    page(PageId::Stats, "/admin/stats", "Stats", None, Some(SectionKey::System)),
    page(PageId::About, "/admin/about", "About this server", None, Some(SectionKey::System)),
    page(PageId::Audit, "/admin/audit", "Audit log", None, Some(SectionKey::System)),
    page(PageId::Settings, "/admin/settings", "All settings", None, Some(SectionKey::System)),
    page(PageId::Appearance, "/admin/appearance", "Appearance", None, None),
];

/// The sidebar: the pages built so far, under their headings, in order. A
/// heading with no built page is not drawn.
pub const MENU: &[(SectionKey, &[PageId])] = &[
    (SectionKey::Overview, &[PageId::Home]),
    (SectionKey::People, &[PageId::Members, PageId::Operators, PageId::LookUp, PageId::Invites]),
    (SectionKey::Moderation, &[PageId::Labels, PageId::Blocks, PageId::Communities, PageId::ThreadLens]),
    (SectionKey::Modules, &[PageId::Aster, PageId::Music, PageId::Verification, PageId::UmbraeCommunities]),
    (SectionKey::Data, &[PageId::Indexing, PageId::Storage, PageId::Jobs, PageId::Problems]),
    (SectionKey::Private, &[PageId::Private, PageId::Umbrae]),
    (SectionKey::Apps, &[PageId::Apps, PageId::Services, PageId::PublicPage]),
    (SectionKey::Network, &[PageId::Relays, PageId::AccountLookups, PageId::Profiles, PageId::Limits]),
    (SectionKey::System, &[PageId::Health, PageId::Stats, PageId::About, PageId::Audit, PageId::Settings]),
];

/// A tab of Bans · Refract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tab {
    Communities,
    Accounts,
    Pending,
}

/// The tabs built so far, in order.
pub const TABS: &[Tab] = &[Tab::Communities, Tab::Accounts, Tab::Pending];

impl Tab {
    #[must_use]
    pub fn href(self) -> &'static str {
        match self {
            Self::Communities => "/admin/communities",
            Self::Accounts => "/admin/communities/accounts",
            Self::Pending => "/admin/communities/pending",
        }
    }

    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Communities => "Communities",
            Self::Accounts => "Accounts",
            Self::Pending => "Pending ends",
        }
    }

    /// Whether the tab exists now.
    #[must_use]
    pub fn built(self) -> bool {
        TABS.contains(&self)
    }

    /// Its `<title>` text: the page's title, with the tab's name before it
    /// unless the two share the name.
    #[must_use]
    pub fn title(self) -> String {
        let page = PageId::Communities.title();
        match self {
            Self::Communities => page,
            other => format!("{} · {page}", other.name()),
        }
    }
}

/// How a sidebar item is marked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Current {
    /// Not the page shown.
    No,
    /// The page shown.
    Page,
    /// A sub-page of it is shown.
    Parent,
}

impl Current {
    /// The item's `aria-current` attribute, with its leading space.
    #[must_use]
    pub fn attr(self) -> &'static str {
        match self {
            Self::No => "",
            Self::Page => " aria-current=\"page\"",
            Self::Parent => " aria-current=\"true\"",
        }
    }
}

impl PageId {
    /// Its row of [`PAGES`].
    #[must_use]
    pub fn page(self) -> &'static Page {
        PAGES.iter().find(|p| p.id == self).unwrap_or(&PAGES[0])
    }

    /// Whether the page exists now: in [`MENU`], or Appearance.
    #[must_use]
    pub fn built(self) -> bool {
        self == Self::Appearance || MENU.iter().any(|(_, ids)| ids.contains(&self))
    }

    /// The label of the heading it sits under.
    #[must_use]
    pub fn section_label(self) -> Option<&'static str> {
        let key = self.page().section?;
        SECTIONS.iter().find(|(k, _, _)| *k == key).map(|(_, _, label)| *label)
    }

    /// Its name with its product: "Blocks · Farsight".
    #[must_use]
    pub fn title(self) -> String {
        let p = self.page();
        match p.tag {
            Some(tag) => format!("{} · {tag}", p.name),
            None => p.name.to_string(),
        }
    }

    /// The line above a page's h1: its heading, and its product.
    #[must_use]
    pub fn eyebrow(self) -> String {
        if self == Self::Appearance {
            return "Your account".to_string();
        }
        let label = self.section_label().unwrap_or_default();
        match self.page().tag {
            Some(tag) => format!("{label} · {tag}"),
            None => label.to_string(),
        }
    }

    /// The built page whose href is `path` exactly.
    #[must_use]
    pub fn at(path: &str) -> Option<Self> {
        PAGES.iter().find(|p| p.href == path && p.id.built()).map(|p| p.id)
    }
}

/// The settings groups' old page slugs, `/admin/settings/{slug}`.
pub const OLD_GROUP_SLUGS: &[&str] = &["access", "storage", "private", "blocks", "apps", "services", "limits", "profiles", "lookups"];

/// Old addresses that answer `308` with a new one: the old path, the new
/// path, and the fragment added after the query.
pub const REDIRECTS: &[(&str, &str, &str)] = &[
    ("/admin/farsight", "/admin/blocks", ""),
    ("/admin/refract", "/admin/communities/accounts", ""),
    ("/admin/instance", "/admin/about", ""),
    ("/admin/settings/appearance", "/admin/appearance", ""),
    ("/admin/activity", "/admin/audit", ""),
];

/// The old settings group pages, `/admin/settings/{slug}`: the slug, the
/// page holding most of what was there, and the fragment. They answer `308`
/// to a GET; a POST to one of the old slugs still saves.
pub const GROUP_REDIRECTS: &[(&str, &str, &str)] = &[
    ("communities", "/admin/communities", ""),
    ("blocks", "/admin/blocks", "settings"),
    ("access", "/admin/members", "settings"),
    ("storage", "/admin/storage", "settings"),
    ("private", "/admin/private", "settings"),
    ("apps", "/admin/apps", ""),
    ("services", "/admin/services", ""),
    ("limits", "/admin/limits", ""),
    ("profiles", "/admin/profiles", ""),
    ("lookups", "/admin/account-lookups", "settings"),
];

/// Where an old group slug's GET now goes.
#[must_use]
pub fn group_redirect(slug: &str) -> Option<(&'static str, &'static str)> {
    GROUP_REDIRECTS.iter().find(|(s, _, _)| *s == slug).map(|(_, to, fragment)| (*to, *fragment))
}

/// The old account pages, `/admin/refract/{did}`, redirected to
/// [`account_href`].
pub const OLD_ACCOUNT_PREFIX: &str = "/admin/refract/";

/// A DID with each `%` written `%25`: every other character of a valid DID
/// stands for itself in a path segment and a query value, but a `%` would
/// be decoded a second time.
fn escape_did(did: &str) -> String {
    did.replace('%', "%25")
}

/// An account's page on the Accounts tab.
#[must_use]
pub fn account_href(did: &str) -> String {
    format!("/admin/communities/accounts/{}", escape_did(did))
}

/// Look up's page for a DID.
#[must_use]
pub fn lookup_href(did: &str) -> String {
    format!("/admin/lookup?q={}", escape_did(did))
}

/// `%XX` sequences decoded; `None` when one is malformed or the bytes are
/// not UTF-8.
#[must_use]
pub fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Where a path is in the sidebar: the built page it is, or the page whose
/// sub-page it is, and the Communities tab it names. `None` for a path that
/// is neither.
#[must_use]
pub fn locate(path: &str) -> Option<(PageId, Current, Option<Tab>)> {
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    if let Some(tab) = TABS.iter().copied().find(|t| t.href() == path) {
        let mark = if tab == Tab::Communities { Current::Page } else { Current::Parent };
        return Some((PageId::Communities, mark, Some(tab)));
    }
    if let Some(id) = PageId::at(path) {
        return Some((id, Current::Page, None));
    }
    if path.starts_with("/admin/communities/accounts/") {
        return Some((PageId::Communities, Current::Parent, Some(Tab::Accounts)));
    }
    if path.starts_with("/admin/commands/") {
        return Some((PageId::Audit, Current::Parent, None));
    }
    if path.starts_with("/admin/settings/") {
        return Some((PageId::Settings, Current::Parent, None));
    }
    None
}

/// Whether `back` may be where Cancel and Back go: a page of this admin
/// that exists now, written as a plain relative path, with no way to step
/// out of `/admin` or to another site.
#[must_use]
pub fn safe_back(back: &str) -> bool {
    if back.len() > 512 || !back.starts_with("/admin") {
        return false;
    }
    if !matches!(back.as_bytes().get(6), None | Some(b'/' | b'?')) {
        return false;
    }
    if back.contains("//") || back.contains('\\') || back.contains('#') || back.bytes().any(|b| b.is_ascii_control() || b == b' ') {
        return false;
    }
    let lower = back.to_ascii_lowercase();
    if lower.contains("%2e") || lower.contains("%2f") {
        return false;
    }
    let path = back.split_once('?').map_or(back, |(p, _)| p);
    if path.split('/').any(|seg| seg == ".." || seg == ".") {
        return false;
    }
    if PageId::at(path).is_some() || TABS.iter().any(|t| t.href() == path) {
        return true;
    }
    if let Some(did) = path.strip_prefix("/admin/communities/accounts/") {
        return percent_decode(did).is_some_and(|d| proto_blue::syntax::Did::is_valid(&d));
    }
    if let Some(id) = path.strip_prefix("/admin/commands/") {
        return !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(slug) = path.strip_prefix("/admin/settings/") {
        return matches!(slug, "installed" | "running");
    }
    false
}

/// A step of a page's breadcrumb trail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Crumb {
    pub href: String,
    pub name: String,
}

fn crumb(href: &str, name: &str) -> Crumb {
    Crumb { href: href.to_string(), name: name.to_string() }
}

/// The ancestors of the page at `path` (query ignored), outermost first;
/// empty for a menu page, Appearance and the Communities tab.
#[must_use]
pub fn trail(path: &str) -> Vec<Crumb> {
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    // The page's own name: its first tab is named for what it lists.
    let communities = || crumb(Tab::Communities.href(), PageId::Communities.page().name);
    if TABS.iter().any(|t| *t != Tab::Communities && t.href() == path) {
        return vec![communities()];
    }
    if PageId::at(path).is_some() || path == Tab::Communities.href() {
        return Vec::new();
    }
    if path.starts_with("/admin/communities/accounts/") {
        return vec![communities(), crumb(Tab::Accounts.href(), Tab::Accounts.name())];
    }
    if path.starts_with("/admin/commands/") {
        let audit = PageId::Audit.page();
        return vec![crumb(audit.href, audit.name)];
    }
    if path.starts_with("/admin/settings/") {
        let settings = PageId::Settings.page();
        return vec![crumb(settings.href, settings.name)];
    }
    Vec::new()
}

/// A crumb's name for the page at `path` (query ignored): a page's or a
/// tab's name, "Account", "Command {id}", "Set at install" or "Running".
#[must_use]
pub fn name_of(path: &str) -> Option<String> {
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    if let Some(id) = PageId::at(path) {
        return Some(id.page().name.to_string());
    }
    if let Some(tab) = TABS.iter().find(|t| t.href() == path) {
        return Some(tab.name().to_string());
    }
    if path.strip_prefix("/admin/communities/accounts/").is_some_and(|d| !d.is_empty()) {
        return Some("Account".to_string());
    }
    if let Some(id) = path.strip_prefix("/admin/commands/").filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit())) {
        return Some(format!("Command {id}"));
    }
    match path {
        "/admin/settings/installed" => Some("Set at install".to_string()),
        "/admin/settings/running" => Some("Running".to_string()),
        _ => None,
    }
}

/// Whether `at`, a section's id, may name where a return lands:
/// `^[a-z][a-z0-9-]{0,63}$`.
#[must_use]
pub fn valid_at(at: &str) -> bool {
    let b = at.as_bytes();
    !b.is_empty() && b.len() <= 64 && b[0].is_ascii_lowercase() && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

/// `at` when it is [`valid_at`], else nothing.
#[must_use]
pub fn checked_at(at: Option<&str>) -> Option<String> {
    at.map(str::trim).filter(|a| valid_at(a)).map(str::to_string)
}

/// The query pairs of `query` whose name is not one of `names`, as they
/// were written.
fn other_pairs<'a>(query: &'a str, names: &[&str]) -> Vec<&'a str> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter(|pair| {
            let name = pair.split_once('=').map_or(*pair, |(n, _)| n);
            !names.contains(&name)
        })
        .collect()
}

/// `to` with the query pairs named `names` taken out; the others stay as
/// they were written.
#[must_use]
pub fn without_params(to: &str, names: &[&str]) -> String {
    let Some((path, query)) = to.split_once('?') else {
        return to.to_string();
    };
    let kept = other_pairs(query, names);
    if kept.is_empty() { path.to_string() } else { format!("{path}?{}", kept.join("&")) }
}

/// The first value named `name` in `to`'s query, decoded.
#[must_use]
pub fn query_value(to: &str, name: &str) -> Option<String> {
    let (_, query) = to.split_once('?')?;
    url::form_urlencoded::parse(query.as_bytes()).find(|(k, _)| k == name).map(|(_, v)| v.into_owned())
}

/// `to` (a checked path) with `pairs` added to its query, each value
/// form-encoded. A pair whose name is already in the query replaces it.
#[must_use]
pub fn with_params(to: &str, pairs: &[(&str, &str)]) -> String {
    let names: Vec<&str> = pairs.iter().map(|(n, _)| *n).collect();
    let (path, query) = to.split_once('?').unwrap_or((to, ""));
    let mut out: Vec<String> = other_pairs(query, &names).into_iter().map(str::to_string).collect();
    for (name, value) in pairs {
        let encoded: String = url::form_urlencoded::byte_serialize(value.as_bytes()).collect();
        out.push(format!("{name}={encoded}"));
    }
    if out.is_empty() { path.to_string() } else { format!("{path}?{}", out.join("&")) }
}

/// A redirect's `Location`: the new path, the request's own query, then the
/// fragment.
#[must_use]
pub fn location(to: &str, query: Option<&str>, fragment: &str) -> String {
    let mut out = to.to_string();
    if let Some(q) = query.filter(|q| !q.is_empty()) {
        let _ = write!(out, "?{q}");
    }
    if !fragment.is_empty() {
        let _ = write!(out, "#{fragment}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [PageId; 32] = [
        PageId::Home,
        PageId::Members,
        PageId::Operators,
        PageId::LookUp,
        PageId::Invites,
        PageId::Labels,
        PageId::Blocks,
        PageId::Communities,
        PageId::ThreadLens,
        PageId::Aster,
        PageId::Music,
        PageId::Verification,
        PageId::UmbraeCommunities,
        PageId::Indexing,
        PageId::Storage,
        PageId::Jobs,
        PageId::Problems,
        PageId::Private,
        PageId::Umbrae,
        PageId::Apps,
        PageId::Services,
        PageId::PublicPage,
        PageId::Relays,
        PageId::AccountLookups,
        PageId::Profiles,
        PageId::Limits,
        PageId::Health,
        PageId::Stats,
        PageId::About,
        PageId::Audit,
        PageId::Settings,
        PageId::Appearance,
    ];

    /// Every page has one row, in the sidebar's order, and no two hrefs
    /// differ by one letter.
    #[test]
    fn every_page_has_one_row() {
        assert_eq!(PAGES.len(), ALL.len());
        for (row, id) in PAGES.iter().zip(ALL) {
            assert_eq!(row.id, id);
            assert_eq!(id.page().id, id);
            assert!(row.href.starts_with("/admin"), "{}", row.href);
        }
        assert_eq!(PageId::Appearance.page().section, None);
        for a in PAGES {
            for b in PAGES {
                if a.id != b.id {
                    assert_ne!(a.href, b.href);
                    let (x, y) = (a.href.trim_end_matches('s'), b.href.trim_end_matches('s'));
                    assert_ne!(x, y, "{} and {}", a.href, b.href);
                }
            }
        }
        // The menu follows the pages' order.
        let menu: Vec<PageId> = MENU.iter().flat_map(|(_, ids)| ids.iter().copied()).collect();
        let order: Vec<PageId> = ALL.iter().copied().filter(|id| menu.contains(id)).collect();
        assert_eq!(menu, order);
        for (key, ids) in MENU {
            for id in *ids {
                assert_eq!(id.page().section, Some(*key), "{id:?}");
            }
        }
        assert_eq!(menu.len(), 31);
        // Every page is built.
        assert!(PAGES.iter().all(|p| p.id.built()));
    }

    #[test]
    fn names_titles_and_eyebrows() {
        assert_eq!(PageId::Blocks.title(), "Blocks · Farsight");
        assert_eq!(PageId::Blocks.eyebrow(), "Moderation · Farsight");
        assert_eq!(PageId::Members.title(), "Members");
        assert_eq!(PageId::Private.eyebrow(), "Kryphocron and Umbrae · kryphocron");
        assert_eq!(PageId::Settings.eyebrow(), "System");
        assert_eq!(PageId::Appearance.eyebrow(), "Your account");
        assert_eq!(Tab::Communities.title(), "Bans · Refract");
        assert_eq!(Tab::Accounts.title(), "Accounts · Bans · Refract");
        assert!(PageId::Blocks.built() && PageId::Appearance.built() && PageId::Relays.built() && PageId::Limits.built());
        assert_eq!(PageId::AccountLookups.title(), "Account lookups · lodestar");
        assert_eq!(PageId::AccountLookups.eyebrow(), "Network · lodestar");
        assert_eq!(PageId::Private.title(), "Kryphocron posts · kryphocron");
        assert!(Tab::Accounts.built() && Tab::Pending.built() && PageId::ThreadLens.built());
        assert_eq!((PageId::Aster.title(), PageId::Aster.eyebrow()), ("Reveal (Moderation) · Cairn".to_string(), "Modules · Cairn".to_string()));
        assert!(PageId::Aster.built());
        assert_eq!(Tab::Pending.title(), "Pending ends · Bans · Refract");
        // Communities first, where the menu's Bans lands.
        assert_eq!(TABS.iter().map(|t| t.name()).collect::<Vec<_>>(), ["Communities", "Accounts", "Pending ends"]);
        assert_eq!(TABS[0].href(), PageId::Communities.page().href);
    }

    #[test]
    fn dids_keep_their_percent() {
        assert_eq!(account_href("did:plc:abc"), "/admin/communities/accounts/did:plc:abc");
        assert_eq!(account_href("did:web:h%3A8080"), "/admin/communities/accounts/did:web:h%253A8080");
        assert_eq!(lookup_href("did:web:h%3A8080"), "/admin/lookup?q=did:web:h%253A8080");
        assert_eq!(lookup_href("did:plc:bbbb"), "/admin/lookup?q=did:plc:bbbb");
        assert_eq!(percent_decode("did%3Aplc%3Aabc").as_deref(), Some("did:plc:abc"));
        assert_eq!(percent_decode("did:web:%FF"), None);
        assert_eq!(percent_decode("%2"), None);
    }

    #[test]
    fn where_a_path_sits() {
        assert_eq!(locate("/admin/members?page=2"), Some((PageId::Members, Current::Page, None)));
        assert_eq!(locate("/admin/communities"), Some((PageId::Communities, Current::Page, Some(Tab::Communities))));
        assert_eq!(locate("/admin/communities/accounts?state=restored"), Some((PageId::Communities, Current::Parent, Some(Tab::Accounts))));
        assert_eq!(locate("/admin/communities/accounts/did:plc:abc"), Some((PageId::Communities, Current::Parent, Some(Tab::Accounts))));
        assert_eq!(locate("/admin/communities/pending"), Some((PageId::Communities, Current::Parent, Some(Tab::Pending))));
        assert_eq!(locate("/admin/thread-lens"), Some((PageId::ThreadLens, Current::Page, None)));
        assert_eq!(locate("/admin/modules/music"), Some((PageId::Music, Current::Page, None)));
        assert_eq!(locate("/admin/commands/12"), Some((PageId::Audit, Current::Parent, None)));
        assert_eq!(locate("/admin/settings/running"), Some((PageId::Settings, Current::Parent, None)));
        assert_eq!(locate("/admin/appearance"), Some((PageId::Appearance, Current::Page, None)));
        assert_eq!(locate("/admin/storage"), Some((PageId::Storage, Current::Page, None)));
        assert_eq!(locate("/admin/private"), Some((PageId::Private, Current::Page, None)));
        assert_eq!(locate("/admin/apps"), Some((PageId::Apps, Current::Page, None)));
        assert_eq!(locate("/admin/public-page"), Some((PageId::PublicPage, Current::Page, None)));
        assert_eq!(locate("/admin/relays"), Some((PageId::Relays, Current::Page, None)));
        assert_eq!(locate("/admin/account-lookups?open=advanced"), Some((PageId::AccountLookups, Current::Page, None)));
        assert_eq!(locate("/admin/nowhere"), None);
    }

    /// Cancel goes only to a page of this admin that exists now.
    #[test]
    fn safe_back_accepts_only_pages() {
        for ok in [
            "/admin",
            "/admin?x=1",
            "/admin/members?page=2",
            "/admin/communities/accounts/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa",
            "/admin/communities/accounts?state=restored",
            "/admin/commands/12",
            "/admin/settings/running",
            "/admin/relays",
            "/admin/account-lookups?open=advanced",
            "/admin/profiles",
            "/admin/limits",
            "/admin/apps",
            "/admin/services",
            "/admin/public-page?open=advanced",
            "/admin/appearance",
            "/admin/communities/pending",
            "/admin/thread-lens",
            "/admin/modules/music",
            "/admin/indexing",
            "/admin/storage?open=advanced",
            "/admin/private?open=advanced",
        ] {
            assert!(safe_back(ok), "{ok}");
        }
        let long = format!("/admin/members?{}", "a".repeat(600));
        for bad in [
            "//evil.example",
            "/\\evil",
            "/admin@evil.example",
            "/adminx",
            "/admin/../x",
            "/admin/%2e%2e/x",
            "/admin/%2E%2E/x",
            "https://evil.example/admin",
            "javascript:alert(1)",
            "/admin/members\r\nx",
            long.as_str(),
            "/admin/members/remove",
            "/admin/communities/accounts/..",
            "/admin/communities/accounts/not-a-did",
            "/admin/commands/12a",
            "/admin/commands/",
            "/admin/nowhere",
            "/admin/settings/limits",
            "/admin/settings/profiles",
            "/admin/settings/lookups",
            "/admin/settings/apps",
            "/admin/settings/services",
            "/admin/settings/private",
            "/admin/settings/storage",
            "/admin/settings/access",
            "/admin/settings/blocks",
            "/admin/settings/communities",
            "/admin/settings/nowhere",
            "/admin/members#x",
            "/admin//members",
            "/admin/members?back=//evil.example",
            "/admin/members/add",
            "/admin/login",
            "/admin/oauth/callback",
            "/admin/static/x.js",
            "",
        ] {
            assert!(!safe_back(bad), "{bad:?}");
        }
    }

    /// Every nested screen has its ancestors as its trail; no menu page,
    /// Appearance or the Communities tab has one.
    #[test]
    fn trails_follow_where_a_page_sits() {
        let names = |path: &str| trail(path).into_iter().map(|c| (c.href, c.name)).collect::<Vec<_>>();
        let pair = |h: &str, n: &str| (h.to_string(), n.to_string());
        for p in PAGES {
            assert!(trail(p.href).is_empty(), "{}", p.href);
            assert_eq!(name_of(p.href).as_deref(), Some(p.name), "{}", p.href);
        }
        assert!(trail("/admin/communities").is_empty());
        assert!(trail("/admin/members?page=2").is_empty());
        // Music's path looks nested, but it is a menu page.
        assert!(trail("/admin/modules/music").is_empty());
        assert_eq!(names("/admin/communities/accounts?state=restored"), [pair("/admin/communities", "Bans")]);
        assert_eq!(names("/admin/communities/pending"), [pair("/admin/communities", "Bans")]);
        assert_eq!(
            names("/admin/communities/accounts/did:plc:abc"),
            [pair("/admin/communities", "Bans"), pair("/admin/communities/accounts", "Accounts")]
        );
        assert_eq!(names("/admin/commands/12"), [pair("/admin/audit", "Audit log")]);
        assert_eq!(names("/admin/settings/installed"), [pair("/admin/settings", "All settings")]);
        assert_eq!(names("/admin/settings/running"), [pair("/admin/settings", "All settings")]);
        assert_eq!(name_of("/admin/communities/accounts/did:plc:abc").as_deref(), Some("Account"));
        assert_eq!(name_of("/admin/commands/12?back=/admin").as_deref(), Some("Command 12"));
        assert_eq!(name_of("/admin/settings/installed").as_deref(), Some("Set at install"));
        assert_eq!(name_of("/admin/settings/running").as_deref(), Some("Running"));
        assert_eq!(name_of("/admin/communities/pending").as_deref(), Some("Pending ends"));
        assert_eq!(name_of("/admin/nowhere"), None);
        // Every path a trail names is a way back.
        for path in ["/admin/communities/accounts/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "/admin/commands/3", "/admin/settings/running", "/admin/communities/pending"] {
            for c in trail(path) {
                assert!(safe_back(&c.href), "{}", c.href);
            }
        }
    }

    /// Only an id of the pattern names a section; query pairs are added
    /// encoded and replace their own names, and are taken out again.
    #[test]
    fn sections_and_query_pairs() {
        for ok in ["settings", "member-add", "a", "x9-y", &"a".repeat(64)] {
            assert!(valid_at(ok), "{ok}");
        }
        for bad in ["", "Settings", "9a", "-a", "a_b", "a b", "a#b", "a/b", &"a".repeat(65), "é"] {
            assert!(!valid_at(bad), "{bad:?}");
        }
        assert_eq!(checked_at(Some("member-add")).as_deref(), Some("member-add"));
        assert_eq!(checked_at(Some("x\"><script>")), None);
        assert_eq!(checked_at(None), None);
        assert_eq!(with_params("/admin/members", &[("done", "5"), ("at", "member-add")]), "/admin/members?done=5&at=member-add");
        assert_eq!(with_params("/admin/members?page=2", &[("done", "5")]), "/admin/members?page=2&done=5");
        assert_eq!(with_params("/admin/members?done=1&at=x&page=2", &[("done", "5"), ("at", "y")]), "/admin/members?page=2&done=5&at=y");
        assert_eq!(with_params("/admin/commands/4", &[("back", "/admin/members?page=2")]), "/admin/commands/4?back=%2Fadmin%2Fmembers%3Fpage%3D2");
        assert_eq!(with_params("/admin/lookup?q=did:web:h%253A8080", &[("at", "lookup-actions")]), "/admin/lookup?q=did:web:h%253A8080&at=lookup-actions");
        assert_eq!(without_params("/admin/members?page=2&done=5&at=x&draft=t", &["done", "at", "draft"]), "/admin/members?page=2");
        assert_eq!(without_params("/admin/members?done=5", &["done"]), "/admin/members");
        assert_eq!(without_params("/admin/members", &["done"]), "/admin/members");
        // A return built from a safe path stays a valid header value.
        for to in ["/admin/members", "/admin/communities/accounts/did:web:h%253A8080", "/admin/lookup?q=did:plc:bbbb"] {
            assert!(safe_back(to));
            let loc = with_params(to, &[("done", "12"), ("at", "member-add")]);
            assert!(axum::http::HeaderValue::try_from(format!("{loc}#member-add")).is_ok(), "{loc}");
        }
    }

    #[test]
    fn locations_keep_the_query() {
        assert_eq!(location("/admin/blocks", None, ""), "/admin/blocks");
        assert_eq!(location("/admin/blocks", Some(""), "settings"), "/admin/blocks#settings");
        assert_eq!(location("/admin/appearance", Some("saved=1"), ""), "/admin/appearance?saved=1");
        for (old, new, _) in REDIRECTS {
            assert!(PageId::at(old).is_none() && !TABS.iter().any(|t| t.href() == *old), "{old} is a page");
            assert!(PageId::at(new).is_some() || TABS.iter().any(|t| t.href() == *new), "{new} is not a built page");
        }
        for (slug, new, _) in GROUP_REDIRECTS {
            assert!(OLD_GROUP_SLUGS.contains(slug) || *slug == "communities", "{slug}");
            assert!(PageId::at(new).is_some(), "{new} is not a built page");
        }
        assert_eq!(group_redirect("blocks"), Some(("/admin/blocks", "settings")));
        assert_eq!(group_redirect("storage"), Some(("/admin/storage", "settings")));
        assert_eq!(group_redirect("private"), Some(("/admin/private", "settings")));
        assert_eq!(group_redirect("apps"), Some(("/admin/apps", "")));
        assert_eq!(group_redirect("services"), Some(("/admin/services", "")));
        assert_eq!(group_redirect("limits"), Some(("/admin/limits", "")));
        assert_eq!(group_redirect("profiles"), Some(("/admin/profiles", "")));
        assert_eq!(group_redirect("lookups"), Some(("/admin/account-lookups", "settings")));
        assert_eq!(group_redirect("nowhere"), None);
        // Every old group redirects.
        assert!(OLD_GROUP_SLUGS.iter().all(|s| group_redirect(s).is_some()));
    }
}
