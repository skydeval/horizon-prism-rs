//! Host bans: the operator bans whole servers, domains and address ranges
//! from this AppView.
//!
//! - One list, `host_bans`. An entry is a host (`pds.example.social`), a
//!   domain (`*.example.social`, which covers `example.social` itself too),
//!   or an address range (`203.0.113.0/24`), with three switches:
//!   **accounts** (accounts on, or claiming, a matching host are taken down
//!   here), **connections** (Prism never connects to it, drops relay events
//!   that came through it, and refuses requests from a matching range) and
//!   **links** (posts linking to it are hidden).
//! - An account ban can also block, for a while, the addresses the banned
//!   account called Prism from directly ([`addresses`]).
//! - The entries live in memory as one [`BanSet`] behind [`HostBans`],
//!   reloaded after every change; the banned accounts are a DID set shared
//!   with the scope sets (`ScopeSets.host_banned`).

pub mod addresses;
pub mod inbound;
pub mod links;
pub mod store;
pub mod upkeep;

pub use upkeep::{services_of, spawn_upkeep};

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use ipnet::IpNet;

use crate::aggregations::scope_state::ExcludedSet;

/// `prism_host_ban_refused_total{what}`: what a host ban refused.
pub const METRIC_REFUSED: &str = "prism_host_ban_refused_total";
/// `prism_host_ban_hidden_posts_total`: posts hidden for a banned link.
pub const METRIC_HIDDEN_POSTS: &str = "prism_host_ban_hidden_posts_total";
/// `prism_host_ban_accounts`: distinct banned accounts.
pub const METRIC_ACCOUNTS: &str = "prism_host_ban_accounts";
/// `prism_caller_addresses_dropped_total`: remembered addresses dropped on
/// a full channel.
pub const METRIC_ADDRESSES_DROPPED: &str = "prism_caller_addresses_dropped_total";

/// The host a ban matches: `raw` (an endpoint, a URL, a handle, a
/// `did:web`, a relay URL, a link or a pattern's host) parsed, lowercased
/// and IDNA-encoded, its port and one trailing dot dropped. A `did:web` is
/// percent-decoded first (`%3A` is `:`). `None` when there is no host.
#[must_use]
pub fn ban_host(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return None;
    }
    let lower = raw.to_ascii_lowercase();
    let candidate = match lower.strip_prefix("did:web:") {
        Some(rest) => rest.split(':').next().unwrap_or_default().replace("%3a", ":"),
        None => raw.to_string(),
    };
    let url = if candidate.contains("://") { candidate } else { format!("https://{candidate}") };
    let parsed = url::Url::parse(&url).ok()?;
    let host = parsed.host_str()?.to_ascii_lowercase();
    let host = host.strip_suffix('.').unwrap_or(&host);
    (!host.is_empty()).then(|| host.to_string())
}

/// A host pattern as stored and matched: a bare host, or `*.` and a host.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HostPattern {
    /// `*.host`: the host itself and everything under it.
    pub wildcard: bool,
    /// The host, as [`ban_host`] gives it.
    pub host: String,
}

impl HostPattern {
    /// Read a pattern the operator typed: trimmed, `*.` kept, the host run
    /// through [`ban_host`]. `None` when there is no host.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        let raw = raw.trim();
        let (wildcard, rest) = match raw.strip_prefix("*.") {
            Some(rest) => (true, rest),
            None => (false, raw),
        };
        if rest.contains('*') {
            return None;
        }
        ban_host(rest).map(|host| Self { wildcard, host })
    }

    /// The stored text: `host` or `*.host`.
    #[must_use]
    pub fn text(&self) -> String {
        if self.wildcard { format!("*.{}", self.host) } else { self.host.clone() }
    }

    /// Whether `host`, already normalised, matches: a bare pattern exactly;
    /// `*.b.c` both `b.c` and anything ending `.b.c`.
    #[must_use]
    pub fn matches_normalised(&self, host: &str) -> bool {
        if host == self.host {
            return true;
        }
        self.wildcard && host.len() > self.host.len() && host.ends_with(&self.host) && host.as_bytes()[host.len() - self.host.len() - 1] == b'.'
    }
}

/// Whether `pattern` bans `host`: both are normalised first ([`ban_host`]).
/// `*.b.c` covers `b.c` itself, unlike the allow-list matcher.
#[must_use]
pub fn ban_matches(pattern: &str, host: &str) -> bool {
    match (HostPattern::parse(pattern), ban_host(host)) {
        (Some(p), Some(h)) => p.matches_normalised(&h),
        _ => false,
    }
}

/// An address or a range as typed, read: a single address is a `/32` or a
/// `/128`; a range must have its host bits zero.
///
/// # Errors
///
/// The words a refused form shows.
pub fn parse_address(raw: &str) -> Result<IpNet, String> {
    let raw = raw.trim();
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return Ok(IpNet::from(unmap(ip)));
    }
    let net: IpNet = raw.parse().map_err(|_| "That is not an address or a range (203.0.113.7, 203.0.113.0/24, 2001:db8::/32).".to_string())?;
    if net.trunc() != net {
        return Err(format!("The range has host bits set. Did you mean {}?", net.trunc()));
    }
    Ok(net)
}

/// What the operator typed, read: a host pattern (normalised, then checked
/// as a hostname) or an address range.
///
/// # Errors
///
/// The words a refused form shows.
pub fn read_target(raw: &str) -> Result<Target, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err("Enter a server (pds.example.social), a domain (*.example.social), an address or a range.".to_string());
    }
    if looks_like_address(raw) {
        return parse_address(raw).map(Target::Address);
    }
    let p = HostPattern::parse(raw).ok_or_else(|| "That is not a server, a *.domain, an address or a range.".to_string())?;
    crate::config::pds_pattern(&p.text()).map_err(|e| format!("That is not a host Prism can match: {e}."))?;
    Ok(Target::Host(p))
}

/// The stored form of what the operator typed, when it reads.
#[must_use]
pub fn canonical(raw: &str) -> Option<String> {
    read_target(raw).ok().map(|t| match t {
        Target::Host(p) => p.text(),
        Target::Address(n) => n.to_string(),
    })
}

/// Whether the text the operator typed is an address entry rather than a
/// host pattern.
#[must_use]
pub fn looks_like_address(raw: &str) -> bool {
    raw.trim().split('/').next().is_some_and(|a| a.parse::<IpAddr>().is_ok())
}

/// An IPv4-mapped IPv6 address as the IPv4 address it carries.
#[must_use]
pub fn unmap(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

/// How many addresses a range covers, in words, and whether it is wide
/// (wider than a `/16` of IPv4 or a `/32` of IPv6).
#[must_use]
pub fn width(net: &IpNet) -> (String, bool) {
    match net {
        IpNet::V4(v4) => {
            let n = 1u64 << (32 - u32::from(v4.prefix_len()));
            (n.to_string(), v4.prefix_len() < 16)
        }
        IpNet::V6(v6) => {
            let bits = 128 - u32::from(v6.prefix_len());
            (format!("2^{bits}"), v6.prefix_len() < 32)
        }
    }
}

/// What an entry covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Switches {
    pub accounts: bool,
    pub connections: bool,
    pub links: bool,
}

impl Switches {
    /// The switches in words: "accounts, connections, links".
    #[must_use]
    pub fn words(self) -> String {
        let mut w = Vec::new();
        if self.accounts {
            w.push("accounts");
        }
        if self.connections {
            w.push("connections");
        }
        if self.links {
            w.push("links");
        }
        w.join(", ")
    }
}

/// What an entry names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Host(HostPattern),
    Address(IpNet),
}

/// One stored entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub id: i64,
    pub target: Target,
    /// The stored pattern text.
    pub pattern: String,
    pub switches: Switches,
    pub note: String,
    pub added_by: String,
    pub added_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    /// The banned account whose remembered addresses made this entry.
    pub source_did: Option<String>,
    /// When its add job last finished matching accounts.
    pub matched_at: Option<DateTime<Utc>>,
}

/// The entries in force, as every check reads them.
#[derive(Debug, Clone, Default)]
pub struct BanSet {
    /// Every entry, oldest first.
    pub entries: Vec<Entry>,
    /// Host patterns with each switch on.
    hosts_accounts: Vec<HostPattern>,
    hosts_connections: Vec<HostPattern>,
    hosts_links: Vec<HostPattern>,
    /// Typed address ranges with **connections** on.
    ranges_connections: Vec<IpNet>,
    /// Address ranges with **accounts** on.
    ranges_accounts: Vec<IpNet>,
    /// Address entries from account bans (**connections** only), with the
    /// banned account.
    from_bans: Vec<(IpNet, String)>,
    /// Hosts Prism uses (relays, configured services) with their
    /// addresses, resolved at reload and at the address refresh.
    service_addrs: HashMap<String, Vec<IpAddr>>,
    /// PDS hosts' addresses, while an address entry with **accounts** is
    /// in force.
    pds_addrs: HashMap<String, Vec<IpAddr>>,
}

impl BanSet {
    /// A set of `entries`.
    #[must_use]
    pub fn of(entries: Vec<Entry>) -> Self {
        let mut set = Self::default();
        for e in &entries {
            match &e.target {
                Target::Host(p) => {
                    if e.switches.accounts {
                        set.hosts_accounts.push(p.clone());
                    }
                    if e.switches.connections {
                        set.hosts_connections.push(p.clone());
                    }
                    if e.switches.links {
                        set.hosts_links.push(p.clone());
                    }
                }
                Target::Address(net) => {
                    if e.switches.accounts {
                        set.ranges_accounts.push(*net);
                    }
                    if e.switches.connections {
                        match &e.source_did {
                            Some(did) => set.from_bans.push((*net, did.clone())),
                            None => set.ranges_connections.push(*net),
                        }
                    }
                }
            }
        }
        set.ranges_connections.sort();
        set.ranges_accounts.sort();
        set.entries = entries;
        set
    }

    /// The same set, with these hosts' addresses.
    #[must_use]
    pub fn with_service_addrs(mut self, addrs: HashMap<String, Vec<IpAddr>>) -> Self {
        self.service_addrs = addrs;
        self
    }

    /// Whether nothing is banned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether an entry with **accounts** on exists.
    #[must_use]
    pub fn any_accounts(&self) -> bool {
        !self.hosts_accounts.is_empty() || !self.ranges_accounts.is_empty()
    }

    /// Whether an address entry with **accounts** on exists.
    #[must_use]
    pub fn any_address_accounts(&self) -> bool {
        !self.ranges_accounts.is_empty()
    }

    /// Whether an entry with **links** on exists.
    #[must_use]
    pub fn any_links(&self) -> bool {
        !self.hosts_links.is_empty()
    }

    /// Whether an entry with **connections** on exists.
    #[must_use]
    pub fn any_connections(&self) -> bool {
        !self.hosts_connections.is_empty() || !self.ranges_connections.is_empty() || !self.from_bans.is_empty()
    }

    /// The **connections** host pattern `raw`'s host matches.
    #[must_use]
    pub fn connection_host(&self, raw: &str) -> Option<&HostPattern> {
        if self.hosts_connections.is_empty() {
            return None;
        }
        let host = ban_host(raw)?;
        self.hosts_connections.iter().find(|p| p.matches_normalised(&host))
    }

    /// The **accounts** host pattern `raw`'s host matches.
    #[must_use]
    pub fn account_host(&self, raw: &str) -> Option<&HostPattern> {
        if self.hosts_accounts.is_empty() {
            return None;
        }
        let host = ban_host(raw)?;
        self.hosts_accounts.iter().find(|p| p.matches_normalised(&host))
    }

    /// The **links** host patterns.
    #[must_use]
    pub fn link_patterns(&self) -> &[HostPattern] {
        &self.hosts_links
    }

    /// Whether a typed **connections** range holds `ip`.
    #[must_use]
    pub fn connection_address(&self, ip: IpAddr) -> bool {
        let ip = unmap(ip);
        self.ranges_connections.iter().any(|n| n.contains(&ip))
    }

    /// The banned account whose address entry holds `ip`, when one does.
    #[must_use]
    pub fn from_ban_address(&self, ip: IpAddr) -> Option<&str> {
        let ip = unmap(ip);
        self.from_bans.iter().find(|(n, _)| n.contains(&ip)).map(|(_, d)| d.as_str())
    }

    /// Whether `ip` is blocked for outbound use: a **connections** range,
    /// typed or from a ban, holds it.
    #[must_use]
    pub fn outbound_address(&self, ip: IpAddr) -> bool {
        self.connection_address(ip) || self.from_ban_address(ip).is_some()
    }

    /// Whether an **accounts** range holds any of `ips`.
    #[must_use]
    pub fn account_addresses(&self, ips: &[IpAddr]) -> bool {
        ips.iter().any(|ip| {
            let ip = unmap(*ip);
            self.ranges_accounts.iter().any(|n| n.contains(&ip))
        })
    }

    /// Whether an **accounts** entry covers an account with this PDS
    /// endpoint, claimed handle and DID (`did:web` host), its PDS host's
    /// addresses as last resolved included.
    #[must_use]
    pub fn covers(&self, did: &str, pds_endpoint: Option<&str>, claimed: Option<&str>) -> bool {
        if !self.any_accounts() {
            return false;
        }
        let web = did.starts_with("did:web:").then_some(did);
        if [pds_endpoint, claimed, web].into_iter().flatten().any(|h| self.account_host(h).is_some()) {
            return true;
        }
        pds_endpoint.and_then(ban_host).and_then(|h| self.pds_addrs.get(&h)).is_some_and(|ips| self.account_addresses(ips))
    }

    /// The addresses of a PDS host, as last resolved.
    #[must_use]
    pub fn pds_addrs(&self, host: &str) -> Option<&[IpAddr]> {
        self.pds_addrs.get(host).map(Vec::as_slice)
    }

    /// The addresses of a host Prism uses, as last resolved.
    #[must_use]
    pub fn service_addrs(&self, host: &str) -> Option<&[IpAddr]> {
        self.service_addrs.get(host).map(Vec::as_slice)
    }

    /// Whether a host Prism uses is blocked: its name matches a
    /// **connections** host entry, or one of its resolved addresses is in a
    /// **connections** range.
    #[must_use]
    pub fn service_blocked(&self, raw: &str) -> bool {
        if self.connection_host(raw).is_some() {
            return true;
        }
        ban_host(raw).and_then(|h| self.service_addrs.get(&h)).is_some_and(|ips| ips.iter().any(|ip| self.outbound_address(*ip)))
    }
}

/// `[host_bans]`'s settings and what the executor needs for host bans.
#[derive(Clone)]
pub struct HostBanDeps {
    pub bans: HostBans,
    /// Prism's guarded lookup, for PDS hosts' addresses; none in tests
    /// that need none.
    pub lookup: Option<Arc<dyn crate::net::resolver::HostLookup>>,
    /// `http.trusted_proxy`: never blocked.
    pub trusted_proxy: Option<IpAddr>,
    pub settings: crate::config::HostBansConfig,
}

impl Default for HostBanDeps {
    fn default() -> Self {
        Self { bans: HostBans::new(), lookup: None, trusted_proxy: None, settings: crate::config::HostBansConfig::default() }
    }
}

/// Refill the accounts a lift left with no ban: those in the data scope (S,
/// members, Refract-restored accounts) get their jobs again; others need
/// nothing. How many were refilled.
///
/// # Errors
///
/// Database errors.
pub async fn refill_lifted(writer: &crate::firehose::writer::Writer, sync_min_interval_secs: u32, dids: &[String]) -> Result<usize, sqlx::Error> {
    use crate::moderation::takedown_worker::{Standing, refill_account, refill_after};
    let mut n = 0;
    for did in dids {
        let (standing, in_s) = {
            let sets = writer.scope().read_guard().await;
            (Standing::of(&sets, did), sets.in_scope(did))
        };
        if !(standing.member || standing.restored || in_s) {
            continue;
        }
        let pool = writer.pool();
        let mut tx = pool.begin().await?;
        refill_account(&mut tx, writer.private().as_ref(), did, standing, sync_min_interval_secs).await?;
        tx.commit().await?;
        refill_after(pool, None, did).await?;
        n += 1;
    }
    Ok(n)
}

/// Whether a dial to `url` outside `NetClient` (a label stream, a
/// Jetstream, the service proxy) is refused by a **connections** entry: by
/// its host's name, its literal address, or, with `resolve`, its host's
/// addresses through Prism's guarded lookup. The refusal's words, logged
/// once per reload and counted.
pub async fn dial_refused(bans: &HostBans, url: &str, resolve: bool) -> Option<String> {
    let set = bans.load();
    if !set.any_connections() {
        return None;
    }
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?.trim_start_matches('[').trim_end_matches(']').to_string();
    let mut hit = set.connection_host(&host).is_some();
    if !hit && let Ok(ip) = host.parse::<IpAddr>() {
        hit = set.outbound_address(ip);
    }
    if !hit
        && resolve
        && host.parse::<IpAddr>().is_err()
        && let Some(lookup) = bans.lookup.get()
        && let Some(ips) = addresses::resolve(lookup.as_ref(), &host).await
    {
        hit = ips.iter().any(|ip| set.outbound_address(*ip));
    }
    if !hit {
        return None;
    }
    bans.refused(Refused::Fetch);
    bans.log_once("dial", &host);
    Some(format!("host {host} {}", crate::net::client::HOST_BANNED))
}

/// Whether an **accounts** entry covers a caller Prism has not stored, by
/// its document in the identity cache (no network call): its PDS host, its
/// claimed handle, its `did:web` host and its PDS host's addresses. A
/// cache miss lets it through; it is caught once stored.
pub async fn caller_covered(bans: &HostBans, did: &str) -> bool {
    let set = bans.load();
    if !set.any_accounts() {
        return false;
    }
    if did.starts_with("did:web:") && set.account_host(did).is_some() {
        return true;
    }
    let Some(cache) = bans.identity.get() else { return false };
    let Ok(Some((doc, _))) = cache.lookup(did).await else { return false };
    let info = crate::identity::resolver::extract_info(&doc.doc, did);
    set.covers(did, info.pds_endpoint.as_deref(), info.claimed_handle.as_deref())
}

/// Counts since the start, beside the metrics, for the Blocks page.
#[derive(Debug, Default)]
pub struct HostBanTotals {
    pub fetch: AtomicU64,
    pub relay_event: AtomicU64,
    pub caller: AtomicU64,
    pub record: AtomicU64,
    pub enrol: AtomicU64,
    pub inbound: AtomicU64,
    pub hidden_posts: AtomicU64,
    pub addresses_dropped: AtomicU64,
}

/// What a host ban refused, for [`HostBans::refused`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    Fetch,
    RelayEvent,
    Caller,
    /// A like, repost or follow by a banned account.
    Record,
    Enrol,
    Inbound,
}

impl Refused {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fetch => "fetch",
            Self::RelayEvent => "relay_event",
            Self::Caller => "caller",
            Self::Record => "record",
            Self::Enrol => "enrol",
            Self::Inbound => "inbound",
        }
    }
}

/// The ban set in force, the banned accounts, and the counts. Cheap to
/// clone; clones share everything.
#[derive(Clone)]
pub struct HostBans {
    set: Arc<ArcSwap<BanSet>>,
    /// The banned accounts: the same set the scope sets hold.
    dids: Arc<ArcSwap<Arc<ExcludedSet>>>,
    totals: Arc<HostBanTotals>,
    /// Entries whose add job is running.
    finding: Arc<Mutex<HashSet<i64>>>,
    /// Logged dial refusals since the last reload, so each is logged once.
    logged: Arc<Mutex<HashSet<String>>>,
    /// Told at every reload: the upkeep resolves the hosts again.
    changed: Arc<tokio::sync::Notify>,
    /// What refills an account a recompute unbanned: `serve`'s writer and
    /// `lists.sync_min_interval_secs`.
    refiller: Arc<std::sync::OnceLock<(crate::firehose::writer::Writer, u32)>>,
    /// The remembered-address recorder, once `serve` starts it.
    recorder: Arc<std::sync::OnceLock<addresses::Recorder>>,
    /// Prism's identity cache, for callers Prism has not stored.
    identity: Arc<std::sync::OnceLock<crate::identity::DidCache>>,
    /// Prism's guarded lookup, for dials outside `NetClient`.
    lookup: Arc<std::sync::OnceLock<Arc<dyn crate::net::resolver::HostLookup>>>,
}

impl Default for HostBans {
    fn default() -> Self {
        Self {
            set: Arc::new(ArcSwap::from_pointee(BanSet::default())),
            dids: Arc::new(ArcSwap::from_pointee(Arc::new(ExcludedSet::default()))),
            totals: Arc::default(),
            finding: Arc::default(),
            logged: Arc::default(),
            changed: Arc::default(),
            refiller: Arc::default(),
            recorder: Arc::default(),
            identity: Arc::default(),
            lookup: Arc::default(),
        }
    }
}

impl std::fmt::Debug for HostBans {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostBans").field("entries", &self.set.load().entries.len()).field("accounts", &self.dids.load().len()).finish()
    }
}

impl PartialEq for HostBans {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.set, &other.set)
    }
}

impl Eq for HostBans {}

static GLOBAL: LazyLock<HostBans> = LazyLock::new(HostBans::default);

impl HostBans {
    /// A new, empty set of its own.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The process's set: what `serve` loads and every path without one
    /// of its own reads. Nothing but `serve` changes it, so tests see it
    /// empty.
    #[must_use]
    pub fn global() -> &'static Self {
        &GLOBAL
    }

    /// The set in force.
    #[must_use]
    pub fn load(&self) -> Arc<BanSet> {
        self.set.load_full()
    }

    /// Swap in `set`.
    pub fn store(&self, set: BanSet) {
        self.set.store(Arc::new(set));
        self.logged.lock().unwrap_or_else(PoisonError::into_inner).clear();
    }

    /// The banned accounts.
    #[must_use]
    pub fn dids(&self) -> Arc<ExcludedSet> {
        self.dids.load_full().as_ref().clone()
    }

    /// Share `dids` as the banned accounts (the scope sets' own).
    pub fn attach_dids(&self, dids: Arc<ExcludedSet>) {
        self.dids.store(Arc::new(dids));
    }

    /// Whether `did` is banned here by a host ban.
    #[must_use]
    pub fn is_banned(&self, did: &str) -> bool {
        let dids = self.dids.load();
        !dids.is_empty() && dids.contains(did)
    }

    /// The counts since the start.
    #[must_use]
    pub fn totals(&self) -> &HostBanTotals {
        &self.totals
    }

    /// Count one refusal, in the metric and the page's count.
    pub fn refused(&self, what: Refused) {
        metrics::counter!(METRIC_REFUSED, "what" => what.as_str()).increment(1);
        let t = &self.totals;
        let a = match what {
            Refused::Fetch => &t.fetch,
            Refused::RelayEvent => &t.relay_event,
            Refused::Caller => &t.caller,
            Refused::Record => &t.record,
            Refused::Enrol => &t.enrol,
            Refused::Inbound => &t.inbound,
        };
        a.fetch_add(1, Ordering::Relaxed);
    }

    /// Count posts hidden for a banned link.
    pub fn hidden_posts(&self, n: u64) {
        if n > 0 {
            metrics::counter!(METRIC_HIDDEN_POSTS).increment(n);
            self.totals.hidden_posts.fetch_add(n, Ordering::Relaxed);
        }
    }

    /// Log a refused dial once per reload.
    pub fn log_once(&self, what: &str, host: &str) {
        let key = format!("{what} {host}");
        if self.logged.lock().unwrap_or_else(PoisonError::into_inner).insert(key) {
            tracing::warn!(event = "host_ban_dial_refused", what, host, "a host ban stops Prism connecting here; it is tried again after the next change to the bans");
        }
    }

    /// Mark the add job of entry `id` running or done.
    pub fn set_finding(&self, id: i64, running: bool) {
        let mut f = self.finding.lock().unwrap_or_else(PoisonError::into_inner);
        if running {
            f.insert(id);
        } else {
            f.remove(&id);
        }
    }

    /// Whether entry `id`'s add job is running.
    #[must_use]
    pub fn finding(&self, id: i64) -> bool {
        self.finding.lock().unwrap_or_else(PoisonError::into_inner).contains(&id)
    }

    /// Check an outbound URL's host against the **connections** host
    /// entries: the pattern it matches, counted and logged at debug.
    #[must_use]
    pub fn refuse_url(&self, url: &url::Url) -> Option<String> {
        let set = self.set.load();
        if set.is_empty() {
            return None;
        }
        let host = url.host_str()?;
        let hit = set.connection_host(host).is_some()
            || match url.host() {
                Some(url::Host::Ipv4(v4)) => set.outbound_address(IpAddr::V4(v4)),
                Some(url::Host::Ipv6(v6)) => set.outbound_address(IpAddr::V6(v6)),
                _ => false,
            };
        if hit {
            self.refused(Refused::Fetch);
            tracing::debug!(event = "host_ban_fetch_refused", host, "a host ban refused an outbound call");
            return Some(host.to_string());
        }
        None
    }

    /// Whether any of a lookup's answers is in a **connections** range.
    #[must_use]
    pub fn refuse_answers(&self, ips: &[IpAddr]) -> bool {
        let set = self.set.load();
        if !set.any_connections() {
            return false;
        }
        ips.iter().any(|ip| set.outbound_address(*ip))
    }

    /// Store the resolved addresses of the hosts Prism uses.
    pub fn set_service_addrs(&self, addrs: HashMap<String, Vec<IpAddr>>) {
        let mut next = self.load().as_ref().clone();
        next.service_addrs = addrs;
        self.set.store(Arc::new(next));
    }

    /// Store the PDS hosts' addresses.
    pub fn set_pds_addrs(&self, addrs: HashMap<String, Vec<IpAddr>>) {
        let mut next = self.load().as_ref().clone();
        next.pds_addrs = addrs;
        self.set.store(Arc::new(next));
    }

    /// Read the entries again from the table, keeping the resolved
    /// addresses, and the banned accounts' gauge.
    ///
    /// # Errors
    ///
    /// Database errors; the set in force is kept.
    pub async fn reload(&self, pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
        let entries = store::entries(pool).await?;
        let mut next = BanSet::of(entries);
        let before = self.load();
        next.service_addrs = before.service_addrs.clone();
        if next.any_address_accounts() {
            next.pds_addrs = addresses::pds_addrs(pool).await?;
        }
        self.store(next);
        #[allow(clippy::cast_precision_loss)]
        metrics::gauge!(METRIC_ACCOUNTS).set(self.dids.load().len() as f64);
        self.changed.notify_one();
        Ok(())
    }

    /// Set what refills an account a recompute unbanned (once).
    pub fn set_refiller(&self, writer: crate::firehose::writer::Writer, sync_min_interval_secs: u32) {
        let _ = self.refiller.set((writer, sync_min_interval_secs));
    }

    /// What refills an account a recompute unbanned, once set.
    #[must_use]
    pub fn refiller(&self) -> Option<&(crate::firehose::writer::Writer, u32)> {
        self.refiller.get()
    }

    /// Set the remembered-address recorder (once).
    pub fn set_recorder(&self, recorder: addresses::Recorder) {
        let _ = self.recorder.set(recorder);
    }

    /// The remembered-address recorder, once set.
    #[must_use]
    pub fn recorder(&self) -> Option<&addresses::Recorder> {
        self.recorder.get()
    }

    /// Set the lookup dials outside `NetClient` resolve through (once).
    pub fn set_lookup(&self, lookup: Arc<dyn crate::net::resolver::HostLookup>) {
        let _ = self.lookup.set(lookup);
    }

    /// The lookup dials outside `NetClient` resolve through, once set.
    #[must_use]
    pub fn lookup(&self) -> Option<Arc<dyn crate::net::resolver::HostLookup>> {
        self.lookup.get().cloned()
    }

    /// Set the identity cache callers are read from (once).
    pub fn set_identity(&self, cache: crate::identity::DidCache) {
        let _ = self.identity.set(cache);
    }

    /// Resolves after the next reload (or at once, after one nobody waited
    /// for).
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    /// Read the banned accounts again from `host_banned_accounts`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn reload_dids(&self, pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
        let dids: Vec<String> = sqlx::query_scalar("SELECT did FROM host_banned_accounts").fetch_all(pool).await?;
        self.dids.load().replace(dids.into_iter().collect());
        #[allow(clippy::cast_precision_loss)]
        metrics::gauge!(METRIC_ACCOUNTS).set(self.dids.load().len() as f64);
        Ok(())
    }

    /// Patch the banned accounts after a change to one account's rows.
    pub fn patch(&self, did: &str, banned: bool) {
        let dids = self.dids.load();
        if banned {
            dids.insert(did);
        } else {
            dids.remove(did);
        }
        #[allow(clippy::cast_precision_loss)]
        metrics::gauge!(METRIC_ACCOUNTS).set(dids.len() as f64);
    }
}
