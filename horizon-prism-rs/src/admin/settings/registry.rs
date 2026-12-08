//! The settings the admin UI edits: every editable key, the page it
//! belongs on, its title and plain explanation, its kind, whether it
//! applies at once or after a restart, and whether a change needs a typed
//! confirmation. This list is the whole set of editable keys; anything not
//! here is read-only. The default shown is read from
//! `FileConfig::default()` at the key's path.

use serde_json::{Map, Number, Value};

use super::live::is_live;
use super::overlay::network_name_ok;
use crate::admin::menu::PageId;
use crate::config::{COMMUNITY_NETWORK, UtcTimeOfDay, pds_pattern};

/// What a setting holds, and how it is entered.
#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    /// On or off.
    Switch,
    /// One of `(value, label)`.
    Choice(&'static [(&'static str, &'static str)]),
    /// A network of the routing table (not the community's own).
    Network,
    /// An extra service's state: off, or on when an address was set at
    /// install.
    Service(&'static str),
    /// A whole number in a range, with its unit in words.
    Whole { min: i64, max: i64, unit: &'static str },
    /// A size in bytes, entered and shown in GB; empty means not set.
    Gigabytes,
    /// A number above 0.
    Decimal { max: f64, unit: &'static str },
    Text,
    /// Text; empty means Prism's own.
    OptionalText,
    /// `HH:MM`, UTC.
    TimeOfDay,
    /// Servers, one per line.
    Hosts,
    /// DIDs, one per line, at most this many.
    Dids { max: usize },
    /// Accounts, one per line, each a handle or a DID. The save resolves
    /// handles (both ways) before parsing, so only DIDs are stored.
    Accounts,
    /// `name: text`, one per line.
    Lines { left: &'static str },
    /// `did domain domain …`, one per line. The form takes a handle or a
    /// DID first and shows `handle · DID domain …`; the save resolves the
    /// handle, so only DIDs are stored.
    LiveNow,
    /// `topic | link | name | description`, one per line.
    Topics,
    /// The Refract communities list, one JSON value:
    /// edited on the Communities page, which saves the whole list.
    Communities,
    /// Verification badges, one JSON array (badge design v1 §4), edited
    /// by the designer on the Verification page. The old one-per-line
    /// `id | name | #RRGGBB | description | icon URL` is still read.
    Badges,
    /// Trusted verifiers, one per line: `handle-or-did | own|foreign |
    /// stockAs | theirId=ourId,…`, the last two optional. The save
    /// resolves the handle (as for [`Kind::Accounts`]), so only DIDs are
    /// stored.
    Verifiers,
}

impl Kind {
    /// Whether the form shows a box of several lines.
    #[must_use]
    pub fn multiline(&self) -> bool {
        matches!(self, Self::Hosts | Self::Dids { .. } | Self::Accounts | Self::Lines { .. } | Self::LiveNow | Self::Topics | Self::Communities | Self::Badges | Self::Verifiers)
    }
}

/// A typed confirmation for a change in one direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Typed {
    No,
    /// Turning the switch on needs this word.
    TurningOn(&'static str),
    /// Turning the switch off needs this word.
    TurningOff(&'static str),
    /// A list gaining an entry needs this word; removing one does not.
    Growing(&'static str),
}

/// One editable key.
#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub key: String,
    /// Its name on the form.
    pub label: String,
    pub kind: Kind,
    pub typed: Typed,
}

/// Settings explained together on a page.
#[derive(Debug, Clone, PartialEq)]
pub struct Section {
    /// The feature page it belongs on.
    pub home: PageId,
    /// Rarely changed: folded under Advanced on its page.
    pub advanced: bool,
    /// Changed only through its page's own forms, never the generic save.
    pub own_form: bool,
    pub title: String,
    /// The explanation.
    pub help: String,
    /// Applies at once; otherwise after a restart.
    pub live: bool,
    pub fields: Vec<Field>,
}

impl Section {
    /// Folded under Advanced.
    #[must_use]
    fn advanced(mut self) -> Self {
        self.advanced = true;
        self
    }

    /// Changed only through its page's own forms.
    #[must_use]
    fn own_form(mut self) -> Self {
        self.own_form = true;
        self
    }

    /// Its card's id on a page, without the `s-` before it.
    #[must_use]
    pub fn slug(&self) -> String {
        self.fields.first().map(|f| card_slug(&f.key)).unwrap_or_default()
    }
}

/// A key as an element id: every `.`, `[` and `]` turned into `-`. A fixed
/// key holds only lower-case letters, digits, `_` and `.`, and a network's
/// name, inside its brackets, only letters, digits, `_` and `-`, so two keys
/// never share a slug.
#[must_use]
pub fn card_slug(key: &str) -> String {
    key.replace(['.', '[', ']'], "-")
}

fn field(key: &str, label: &str, kind: Kind) -> Field {
    Field { key: key.to_string(), label: label.to_string(), kind, typed: Typed::No }
}

fn section(home: PageId, title: &str, help: &str, live: bool, fields: Vec<Field>) -> Section {
    Section { home, advanced: false, own_form: false, title: title.to_string(), help: help.to_string(), live, fields }
}

fn one(home: PageId, key: &str, title: &str, help: &str, kind: Kind) -> Section {
    section(home, title, help, is_live(key), vec![field(key, title, kind)])
}

fn many(home: PageId, title: &str, help: &str, fields: Vec<Field>) -> Section {
    let live = fields.first().is_some_and(|f| is_live(&f.key));
    section(home, title, help, live, fields)
}

const fn whole(min: i64, max: i64, unit: &'static str) -> Kind {
    Kind::Whole { min, max, unit }
}

/// Every whole number a `u32` key may take.
const U32: i64 = 4_294_967_295;

const ACCESS: &[(&str, &str)] = &[("members", "Members"), ("signed_in", "Anyone signed in")];
const AMP_ACCESS: &[(&str, &str)] = &[("off", "Nobody"), ("everyone", "Everyone, signed in or not"), ("signed_in", "Anyone signed in"), ("members", "Members"), ("list", "Only the Amp list")];
const BOOKMARK_COUNTS: &[(&str, &str)] = &[("never", "Never"), ("above_floor", "Only from a number up"), ("always", "Always")];
const PLAYBACK: &[(&str, &str)] = &[("bsky_cdn", "Bluesky's video service"), ("pds_blob", "The author's own server")];
const BLOCKS_SOURCE: &[(&str, &str)] = &[("local", "Every account's stored blocks"), ("farsight", "Farsight")];
const FULL_COUNTS: &[(&str, &str)] = &[("auto", "Stored counts once complete"), ("constellation", "Always Constellation")];
const SUSPENDED: &[(&str, &str)] = &[("refract_only", "Hidden unless Refract keeps them"), ("all", "Served")];
const FULL_LABELS: &[(&str, &str)] = &[("subscribe", "Subscribe and store them"), ("upstream", "Ask each labeler per request")];
const AT_BUDGET: &[(&str, &str)] = &[("pause_crawl", "Pause the history crawl"), ("none", "Nothing")];
const IDENTITY_SOURCE: &[(&str, &str)] = &[("per_did", "The directory, one account at a time"), ("plc_export", "The directory's export, in bulk")];

/// The twelve private reads with a timing floor, and their names on the form.
const FLOORS: [(&str, &str); 12] = [
    ("get_posts", "Posts"),
    ("get_post_thread", "Threads"),
    ("get_author_feed", "An account's posts"),
    ("get_timeline", "Timelines"),
    ("get_bookmarks", "Bookmarks"),
    ("get_likes", "Likes"),
    ("get_reposted_by", "Reposts"),
    ("get_quotes", "Quotes"),
    ("list_notifications", "Notifications"),
    ("get_unread_count", "Unread count"),
    ("get_replies", "Replies"),
    ("search_posts", "Search"),
];

/// The rate classes, with what each limits.
const RATE_CLASSES: [(&str, &str, &str); 14] = [
    ("anon_read", "Visitors not signed in", "Requests per second one visitor who is not signed in may make, and how many at once."),
    ("auth_read", "Signed-in accounts", "Requests per second one signed-in account may make to read, and how many at once."),
    ("search_anon", "Searches by visitors not signed in", "Searches per second one visitor who is not signed in may make, and how many at once."),
    ("search_auth", "Searches by signed-in accounts", "Searches per second one signed-in account may make, and how many at once."),
    ("write", "Changes", "Changes per second one account may make (likes, bookmarks, mutes and the like), and how many at once."),
    ("private", "Kryphocron posts", "Requests for kryphocron posts per second one account may make, and how many at once."),
    ("thread_lens", "Thread Lens", "Thread Lens requests per second one account may make, and how many at once."),
    ("index_request", "Fetching a missing post", "Requests per second to fetch a post Prism does not have yet, and how many at once."),
    ("resolve", "Account lookups", "Account lookups per second one visitor may ask for, and how many at once."),
    ("global", "Everything from one address", "Requests per second from one address in all, whatever they are, and how many at once."),
    ("service_proxy_member", "Extra services, members", "Requests per second one member may pass on to an extra service, and how many at once."),
    ("service_proxy_ip", "Extra services, others", "Requests per second one address may pass on to an extra service, and how many at once."),
    ("refract", "Accounts kept from other communities", "Requests per second one signed-in account may make for accounts other communities still host, and how many at once."),
    ("aster", "Reveal (Moderation)", "Reads per second one moderator may make past blocks, and how many at once."),
];

/// Every editable setting, in page order. `networks` are the routing
/// table's names; each but the community's has its own background rate.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn sections(networks: &[String]) -> Vec<Section> {
    let mut out = vec![
        // Members and Thread Lens.
        one(PageId::Members, "community.auto_enroll", "Auto-join", "Auto-join. When on, an account on one of the servers below becomes a member the first time it opens a Horizon app. When off, only the people you add are members.", Kind::Switch),
        one(PageId::Members, "community.enroll_pds_patterns", "Servers whose accounts may auto-join", "Servers whose accounts may auto-join. Empty means the servers of your own network. One per line: a server's name, or *. and a name for every server under it.", Kind::Hosts),
        one(PageId::Members, "community.max_members", "Member limit", "Auto-join and invites stop once Prism has this many members. Members you add yourself are always accepted and count toward it.", whole(0, U32, "members")),
        one(PageId::Members, "community.max_auto_enroll_per_hour", "Auto-joins per hour", "The most accounts that may join by auto-join or invite in one hour.", whole(0, U32, "accounts")),
        one(PageId::Members, "community.reindex_retry_secs", "When re-indexing members should try again", "When a member's indexing is interrupted after it was first finished (for example after Prism missed part of the network's stream), their app is told to try again after this many seconds. They stay members meanwhile.", whole(1, 3600, "seconds")).advanced(),
        one(PageId::Members, "community.never_ready_expiry_days", "Remove unfinished auto-joins after", "Auto-joined accounts that never finish their first sync are removed after this many days. 0 never removes them.", whole(0, 3650, "days")).advanced(),
        // Member invites.
        one(PageId::Invites, "invites.enabled", "Member invites", "Member invites. When on, members earn invite codes over time and hand them to people outside the membership; a code used in a Horizon app makes its user a member. Members start earning from the first time this is turned on.", Kind::Switch),
        many(
            PageId::Invites,
            "How members earn invites",
            "A member's first invite comes this many days after they first finished their first sync, then one every so many days, up to the most they may hold unspent. A code expires unused after its days and gives its invite back. Changes count from each member's last invite on.",
            vec![
                field("invites.first_after_days", "First invite after", whole(0, 3650, "days")),
                field("invites.every_days", "Then one every", whole(1, 3650, "days")),
                field("invites.max_unused", "Most held unspent", whole(0, 1000, "invites")),
                field("invites.code_days", "A code lasts", whole(1, 3650, "days")),
            ],
        ),
        one(PageId::Invites, "invites.max_per_hour", "Joins by invite per hour", "The most accounts that may join by invite in one hour, inside the hourly limit auto-join shares. 0 sets no limit of its own.", whole(0, U32, "accounts")),
        one(PageId::Invites, "invites.auto_disable_after", "Turn inviting off by itself after", "A member's inviting turns off by itself once this many of the people they invited were removed, denied, taken down or banned from Umbrae while members. 0 never turns it off.", whole(0, 1000, "people")),
        one(PageId::ThreadLens, "threadlens.access", "Who may use Thread Lens", "Who may use Thread Lens. 'Members' is only your members. 'Anyone signed in' also lets any account signed in to a Horizon app use it; their lookups use the part of Farsight's rate set aside for non-members.", Kind::Choice(ACCESS)),
        // Indexing and Storage (`indexing.public_scope` has its own form and command).
        one(PageId::Indexing, "indexing.fill_max_wait_hours", "Longest wait for a refill", "When public data is turned back on, how long Prism waits for the last accounts to refill before answering public requests anyway.", whole(0, 8760, "hours")),
        // Full network (the record groups it stores stay in the file).
        many(
            PageId::Indexing,
            "Full network: blocks, counts and suspended accounts",
            "How the full network is served. Blocks: every account's stored blocks, or Farsight's answers with only blocks involving a member stored. Counts: the stored counts once a group's history is complete, or always Constellation's. Accounts a takedown relay reports suspended: hidden unless Refract keeps them, or served.",
            vec![
                field("full.blocks_source", "Blocks from", Kind::Choice(BLOCKS_SOURCE)),
                field("full.counts", "Counts from", Kind::Choice(FULL_COUNTS)),
                field("full.suspended_accounts", "Suspended accounts", Kind::Choice(SUSPENDED)),
                field("full.suspended_purge_days", "Remove a suspended account's records after", whole(0, 3650, "days (0 never)")),
            ],
        ),
        many(
            PageId::Indexing,
            "Full network: labels from other labelers",
            "How labels from other labelers reach posts and accounts. Subscribing stores them as they are issued. Replaying a labeler's history first takes hours and several GB for a large labeler; without it, labels of older posts and of accounts are asked of the labeler.",
            vec![field("full.labels", "Labels", Kind::Choice(FULL_LABELS)), field("full.label_backfill", "Replay each labeler's history", Kind::Switch)],
        ),
        many(
            PageId::Indexing,
            "Full network: when the disk fills",
            "What happens when the database volume's free space falls under the floor. Live ingest never stops.",
            vec![field("full.at_budget", "Then", Kind::Choice(AT_BUDGET)), field("full.pause_free_percent", "Free-space floor", whole(0, 98, "percent"))],
        ),
        many(
            PageId::Indexing,
            "Full network: history crawl",
            "Whether the full network's history is crawled, account by account, and how fast. Off, the network is stored as it happens from now on.",
            vec![
                field("full_crawl.enabled", "Crawl history", Kind::Switch),
                field("full_crawl.repos_per_sec", "Accounts a second", whole(1, U32, "accounts")),
                field("full_crawl.concurrency", "At once", whole(1, 1000, "accounts")),
                field("full_crawl.per_pds_rate_per_sec", "Requests a second to one server", whole(1, U32, "requests")),
                field("full_crawl.identity_source", "Account details from", Kind::Choice(IDENTITY_SOURCE)),
                field("full_crawl.skip_older_than_days", "Skip records older than", whole(0, 36_500, "days (0 keeps all)")),
            ],
        )
        .advanced(),
        many(
            PageId::Indexing,
            "Full network trial",
            "The limits of a new trial: it ends after this long, when the database has grown this much, or when the volume's free space falls under the floor, whichever comes first. With history on, the trial also crawls accounts' history.",
            vec![
                field("full_trial.hours", "Ends after", Kind::Decimal { max: 87_600.0, unit: "hours" }),
                field("full_trial.max_added_gb", "Or when the database has grown by", Kind::Decimal { max: 1_000_000.0, unit: "GB" }),
                field("full_trial.end_below_free_percent", "Or when free space falls under", whole(0, 100, "percent")),
                field("full_trial.history", "Crawl history too", Kind::Switch),
            ],
        ),
        one(PageId::Storage, "retention.notification_days", "Keep notifications for", "Notifications older than this are deleted.", whole(1, 36_500, "days")),
        one(PageId::Storage, "retention.tombstone_days", "Remember deleted records for", "How long Prism remembers deleted records, so a late copy of one is not stored again.", whole(1, 3650, "days")).advanced(),
        one(PageId::Storage, "retention.max_age_days", "Delete public records older than", "Public records older than this are deleted, except those kept for members. 0 keeps them.", whole(0, 36_500, "days")),
        one(PageId::Storage, "retention.run_at_utc", "Daily clean-up time", "When the daily clean-up runs (UTC).", Kind::TimeOfDay),
        one(PageId::Storage, "storage.budget_bytes", "Storage budget", "The space the database may use, leaving room for the disk's other uses. Prism warns at 80% and 95% of it. Shown in GB. Empty means not set, and then nothing warns before the disk fills.", Kind::Gigabytes),
        one(PageId::Storage, "scope.reply_quote_days", "Keep accounts members replied to or quoted", "How long an account a member replied to or quoted stays indexed after the member's last reply or quote. 0: replies and quotes never keep an account indexed.", whole(0, 3650, "days")),
        one(PageId::Storage, "scope.like_repost_days", "Keep accounts members liked or reposted", "How long an account a member liked or reposted stays indexed after the member's last like or repost. 0: likes and reposts never keep an account indexed.", whole(0, 3650, "days")),
        one(PageId::Storage, "scope.rebuild_grace_days", "Extra days before an account is removed", "Extra days an account nobody follows, subscribes to or has interacted with recently stays indexed before it is removed. 0 removes it at the next nightly check.", whole(0, 30, "days")).advanced(),
        one(PageId::Storage, "scope.sweep_max_purges", "Most accounts removed per night", "The most accounts the nightly check removes at once; the rest go on later nights.", whole(1, 1_000_000, "accounts")).advanced(),
        // Private posts.
        one(PageId::Private, "private_read.max_chain", "How deep private threads go", "How many replies deep Prism follows a private thread (1–100). Deeper serves deeper replies but reads more under heavy use.", whole(1, 100, "replies")),
        many(
            PageId::Private,
            "Timing floors",
            "Timing floors. When on, private reads wait at least this long before answering, so the time taken does not hint at what exists. Off by default. Setting some but not all leaves the unset ones untimed; the page warns.",
            FLOORS
                .iter()
                .map(|(k, label)| field(&format!("private_read.floor_ms.{k}"), label, whole(0, 10_000, "milliseconds (0 is off)")))
                .collect(),
        )
        .advanced(),
        one(PageId::Private, "private_read.membership_valid_for_secs", "How long apps trust a membership answer", "How long a Horizon app may act on a member's membership answer before it asks again (1 minute to 1 hour). After you remove a member, their app may still offer private posting for up to this long; private reads stop at once either way.", whole(60, 3600, "seconds")).advanced(),
        one(PageId::Private, "sync.head_max_age_secs", "How fresh private reads must be", "How old Prism's knowledge of an account's latest change may be before a private read checks it again (at most 10 minutes).", whole(0, 600, "seconds")),
        one(PageId::Private, "private_read.head_fallback", "Keep kryphocron posts readable while a relay is behind", "When a relay Prism reads kryphocron posts from falls behind, still serve a kryphocron post if Prism has every change of every account it depends on, checked per read. When off, kryphocron posts are unavailable until the relay catches up.", Kind::Switch),
        many(
            PageId::Private,
            "When apps should try again",
            "When a relay is behind, Prism tells apps to try again after a quarter of how far behind it is, at least the first value and at most the second.",
            vec![
                field("private_read.degraded_retry_min_secs", "At least", whole(1, 3600, "seconds")),
                field("private_read.degraded_retry_max_secs", "At most", whole(1, 3600, "seconds")),
            ],
        )
        .advanced(),
        one(PageId::Private, "private_notify.backfill_max_age_hours", "Notify about late kryphocron posts for", "When Prism finds a kryphocron post while catching up rather than as it happens, it notifies people only if the post was made within this many hours, so an old post found late notifies nobody.", whole(0, 87_600, "hours")),
        one(PageId::Private, "private_search.max_age_days", "How far back private search reaches", "How far back a search of kryphocron posts reaches.", whole(1, 36_500, "days")),
        // Hidden posts (Umbrae); its keys stay in .env.
        one(
            PageId::Umbrae,
            "umbrae.enabled",
            "Umbrae posts",
            "When on, Prism reads the Umbrae labelers of the cairn below and shows their labels to members. With APP_UMBRAE_STATE_KEY_HEX in .env it also keeps the Umbrae posts of groups and only-me spaces that members share with it; keys are set there, never here. Changes apply after a restart.",
            Kind::Switch,
        ),
        one(
            PageId::Umbrae,
            "umbrae.labeler_service",
            "Umbrae labelers from",
            "The cairn whose Umbrae labelers Prism reads, by DID. Empty uses the service chosen under Send labels to on the Labels page; with neither, there are no Umbrae labelers. It must be one of the moderation services on the Labels page. Changes apply after a restart.",
            Kind::Text,
        ),
        section(
            PageId::Umbrae,
            "Who may read any Umbrae post",
            "Accounts, one per line, each a handle or a DID, that may open any Umbrae post Prism holds, for moderation; every opening is logged. Used only when Prism reads no cairn: neither Send labels to on the Labels page nor the Umbrae labeler service is set. With either set, that cairn decides. Changes apply after a restart.",
            false,
            vec![Field { typed: Typed::Growing("HIDDEN"), ..field("umbrae.hidden_post_readers", "Who may read any Umbrae post", Kind::Accounts) }],
        ),
        many(
            PageId::Umbrae,
            "When a space stops syncing",
            "Spaces Prism has not synced for a while. After the minutes, a space is shown to its author only and a private labeler's labels are not shown; after the days, the space is dropped (0 never drops one). Changes apply after a restart.",
            vec![
                field("umbrae.serve_stale_mins", "Author only after", whole(1, 525_600, "minutes")),
                field("umbrae.stale_days", "Drop it after", whole(0, 36_500, "days (0 never)")),
            ],
        )
        .advanced(),
        many(
            PageId::Umbrae,
            "Files in Umbrae posts",
            "The largest image or video Prism fetches for an Umbrae post, and how many it fetches at once. Changes apply after a restart.",
            vec![
                field("umbrae.blob_max_bytes", "Largest file", whole(1, i64::MAX, "bytes")),
                field("umbrae.blob_concurrency", "At once", whole(1, 1000, "files")),
            ],
        )
        .advanced(),
        many(
            PageId::Umbrae,
            "Syncing spaces",
            "The largest copy of one space Prism downloads, how many spaces it syncs at once, and the least time between two syncs of the same space. Changes apply after a restart.",
            vec![
                field("umbrae.repo_max_bytes", "Largest space", whole(1, i64::MAX, "bytes")),
                field("umbrae.sync_concurrency", "At once", whole(1, 1000, "spaces")),
                field("umbrae.min_sync_gap_secs", "Least time between syncs", whole(0, 86_400, "seconds")),
            ],
        )
        .advanced(),
        many(
            PageId::Umbrae,
            "Hidden statuses",
            "How long a hidden status that sets no duration of its own is shown. Changes apply after a restart.",
            vec![field("umbrae.status_default_mins", "Show it for", whole(1, 10_080, "minutes"))],
        )
        .advanced(),
        one(
            PageId::Umbrae,
            "umbrae.open_access.enabled",
            "Open Umbrae",
            "When on, any signed-in account whose PDS supports spaces may use this Prism as its Umbrae app, to post in its own spaces, without being a member. It reads only what each space's audience allows; in everyone spaces it counts as everyone with Umbrae. It gets no other member feature. Umbrae bans below still apply. Prism learns a non-member's blocks from Farsight (the Blocks page): without Farsight their Umbrae posts stay hidden, and the switch still turns on. Changes apply at once.",
            Kind::Switch,
        ),
        one(
            PageId::Umbrae,
            "umbrae.bans.mod_retention_days",
            "Keep a banned account's Umbrae posts for moderators",
            "How long Prism keeps a banned account's Umbrae posts for moderators only, then purges them. 0 purges them at the ban. Changes apply at once.",
            whole(0, 3650, "days (0 purges at once)"),
        ),
        many(
            PageId::Umbrae,
            "When open Umbrae is turned off",
            "After open Umbrae is turned off, how long Prism keeps the spaces only Umbrae users kept, then drops them; members' spaces stay. 0 keeps them until the usual stale drop. Changes apply at once.",
            vec![field("umbrae.open_access.retention_days", "Drop them after", whole(0, 3650, "days (0 never)"))],
        )
        .advanced(),
        many(
            PageId::Umbrae,
            "Umbrae records warning",
            "Health warns when Prism holds more Umbrae records than this. 0 never warns. Changes apply at once.",
            vec![field("umbrae.open_access.warn_records", "Warn past", whole(0, i64::MAX, "records (0 never)"))],
        )
        .advanced(),
        // Labels.
        section(
            PageId::Labels,
            "Moderation services",
            "Moderation services, by DID, one per line. A service in the first list may check memberships through Prism's moderation methods; Prism applies its labels to accounts and public records, and refuses a taken-down account's own requests. A service in the second list labels kryphocron records only; Prism reads its labels with its own service token; of Prism's moderation methods it may call only getRestoreStates. Prism hides what they take down, suspend or hide, removes what they take down, and fetches it again when the takedown ends, in every indexing mode. A DID belongs in one list. Moving a service between the lists ends the takedowns it made under the other, and its labels are read again from the start. With a service chosen under Send labels to, Prism applies no labels itself: it asks that service, which must have Prism on its team. Changes apply after a restart.",
            false,
            vec![
                Field { typed: Typed::Growing("moderation"), ..field("moderation.services", "Moderation services", Kind::Dids { max: usize::MAX }) },
                Field { typed: Typed::Growing("moderation"), ..field("moderation.kryphocron_services", "Kryphocron moderation services", Kind::Dids { max: usize::MAX }) },
                field("moderation.label_service", "Send labels to", Kind::Text),
            ],
        ),
        // Modules: Verification.
        one(
            PageId::Verification,
            "verification.enabled",
            "Verification",
            "When on, profile views carry the badges the trusted verifiers below give (verification and badges), app.nearhorizon.verification.getBadges lists the badges, and Prism indexes those verifiers' records. Turning it on lists every trusted verifier's records again from its PDS. Changes apply at once.",
            Kind::Switch,
        ),
        one(
            PageId::Verification,
            "verification.badges",
            "Badges",
            "The badges, in the order apps show them. Each has a name, a description and a design: a shape with its fill, an inner mark and an outline, or an uploaded image, and a dark-theme version if it differs. The default badge (id verified) is first: it can be redesigned and renamed, not deleted, and it is the one the stock verified check shows. A badge's id is fixed once saved. Changes apply at once.",
            Kind::Badges,
        ),
        section(
            PageId::Verification,
            "Verification",
            "Accounts Prism trusts to verify others, one per line: handle-or-did | own or foreign | stockAs | theirId=ourId,... (the last two optional). A handle is looked up when you save and kept as its account's DID. Their app.bsky.graph.verification records give the badge stockAs names (verified when left out). Their app.nearhorizon.verification.badge records give the badge they name: as named for own, and only through the theirId=ourId map for foreign. cairn's trusted verifier, when a label service is set, is own and wins over a line for the same account. Used only while Verification is on. Changes apply at once.",
            true,
            vec![Field { typed: Typed::Growing("VERIFY"), ..field("verification.trusted_verifiers", "Trusted verifiers", Kind::Verifiers) }],
        ),
        // Modules: Communities (Umbrae).
        one(
            PageId::UmbraeCommunities,
            "umbrae.communities.enabled",
            "Communities",
            "When on, Prism answers the PDS's access checks for the Umbrae communities it manages, takes joins and the other membership calls, and serves community posts and feeds to the members who may read them. Off, the PDS refuses every member of those communities. Needs Umbrae posts on, with APP_UMBRAE_STATE_KEY_HEX in .env. Changes apply at once.",
            Kind::Switch,
        ),
        one(
            PageId::UmbraeCommunities,
            "umbrae.communities.everyone",
            "Everyone with Umbrae",
            "When on, Prism answers the access checks for everyone spaces: every account Prism admits, and every Umbrae user while open Umbrae is on, may read one and reply in it, and the everyone-space labelers below may write labels into it. Changes apply at once.",
            Kind::Switch,
        ),
        one(
            PageId::UmbraeCommunities,
            "umbrae.private_accounts.enabled",
            "Private accounts",
            "When on, Prism is a serving app for Umbrae private accounts: it answers the PDS's access checks for the private spaces registered here, and serves their posts only to the people who pass each owner's rules. This Prism's moderators still see them through the moderation tools. Off, the PDS refuses every reader of those spaces. Needs Umbrae posts on, with APP_UMBRAE_STATE_KEY_HEX and APP_UMBRAE_CLIENT_KEY_HEX in .env. Changes apply at once.",
            Kind::Switch,
        ),
        one(
            PageId::UmbraeCommunities,
            "umbrae.private_accounts.takedowns",
            "Private accounts' takedowns",
            "When on, a private account's own !takedown label on a record in its private space hides that record from everyone, the record's author included, until the label is deleted. Off, those labels are ignored. Changes apply at once.",
            Kind::Switch,
        ),
        many(
            PageId::UmbraeCommunities,
            "Private accounts' approved followers",
            "How long Prism keeps using a private account's approved followers when it can't sync the account's followers space. Past this, approved followers see nothing until a sync succeeds; the account's other rules still apply. Changes apply after a restart.",
            vec![field("umbrae.private_accounts.followers_stale_hours", "Stop using them after", whole(1, 720, "hours"))],
        )
        .advanced(),
        many(
            PageId::UmbraeCommunities,
            "Missing spaces and re-syncs",
            "How long Prism waits before it tries a writer's community space again when the writer's PDS says it doesn't exist yet (registering the space tries at once), and how often each writer's space is synced in full. Changes apply after a restart.",
            vec![
                field("umbrae.communities.removal_retry_mins", "Try a missing space again after", whole(1, 1440, "minutes")),
                field("umbrae.communities.full_sync_days", "Full re-sync every", whole(1, 365, "days")),
            ],
        )
        .advanced(),
        // Modules: Music (Horizon Amp).
        one(
            PageId::Music,
            "music.access",
            "Who gets Horizon Amp",
            "Who may use Horizon Amp in a Horizon app. 'Everyone' includes visitors who are not signed in. The Amp list below adds its people at every level but 'Nobody', which ignores the list without emptying it. Music lists sync and Shared songs stay members-only whatever this says. Changes apply at once.",
            Kind::Choice(AMP_ACCESS),
        ),
        one(
            PageId::Music,
            "music.sync",
            "Music lists sync",
            "When on, a member's Horizon apps keep its own music lists in step between its devices (app.nearhorizon.music.getLists and putLists). Only the member reads or writes them. Changes apply at once.",
            Kind::Switch,
        ),
        section(
            PageId::Music,
            "Shared songs",
            "When on, other members of this Prism can see and play the songs a member ticked 'plays for others' (app.nearhorizon.music.getSharedSongs), unless either blocks the other. Prism keeps links only, never audio. Turning this on means handling reports and takedown requests about those links; in the US, register a DMCA agent first. Changes apply at once.",
            true,
            vec![Field { typed: Typed::TurningOn("SHARE"), ..field("music.share", "Shared songs", Kind::Switch) }],
        ),
        // Blocks.
        section(
            PageId::Blocks,
            "Fallback while Farsight is down",
            "When Farsight is down, ask another AppView which block lists apply. That AppView then learns which of your members' pages were loaded, while Farsight is down.",
            false,
            vec![
                Field { typed: Typed::TurningOn("ON"), ..field("farsight.fallback.enabled", "Use the fallback", Kind::Switch) },
                field("farsight.fallback.network", "Which AppView to ask", Kind::Network),
            ],
        ),
        section(
            PageId::Blocks,
            "Remember blocks",
            "Remember block-list blocks Farsight has reported, so they still apply while Farsight is down. Turning it off deletes what was remembered when Prism restarts.",
            false,
            vec![Field { typed: Typed::TurningOff("OFF"), ..field("farsight.memory.enabled", "Remember blocks", Kind::Switch) }],
        ),
        many(
            PageId::Blocks,
            "How much is remembered",
            "How long and how many remembered blocks are kept.",
            vec![
                field("farsight.memory.retention_hours", "Keep each for", whole(1, 720, "hours")),
                field("farsight.memory.max_per_viewer", "Most per member", whole(1, 10_000, "blocks")),
                field("farsight.memory.max_total", "Most in all", whole(1, 1_000_000, "blocks")),
            ],
        ),
        many(
            PageId::Blocks,
            "Farsight lookups",
            "How many Farsight lookups Prism makes per second. Raise it if many non-members use Thread Lens.",
            vec![
                field("farsight.rate_per_sec", "Per second", Kind::Decimal { max: 100_000.0, unit: "lookups a second" }),
                field("farsight.burst", "At once", whole(1, U32, "lookups")),
            ],
        )
        .advanced(),
        many(
            PageId::Blocks,
            "Farsight block checks",
            "How many Farsight calls per second Horizon's block checks and kryphocron posts' block checks may make, apart from the lookups above. Keep it high, at or below the key's limit on Farsight: it is only there so Prism cannot overload Farsight.",
            vec![
                field("farsight.blocks_check_rate_per_sec", "Per second", Kind::Decimal { max: 100_000.0, unit: "calls a second" }),
                field("farsight.blocks_check_burst", "At once", whole(1, U32, "calls")),
            ],
        )
        .advanced(),
        // What apps see.
        one(PageId::Apps, "unspecced.check_email_confirmed", "Ask users to confirm their email", "Tell apps to ask users to confirm their email.", Kind::Switch),
        one(PageId::Apps, "unspecced.live_now", "Who may show 'live now'", "Accounts allowed to show a 'live now' badge, and the sites their link may point to. One account per line: its handle or DID, then its sites, separated by spaces. A handle is looked up when you save and kept as its account's DID.", Kind::LiveNow),
        one(PageId::Apps, "trends.descriptions", "Descriptions of trending topics", "Your own description for a trending topic. One per line: the topic without #, a colon, then the description.", Kind::Lines { left: "topic" }),
        one(PageId::Apps, "trends.suggested_topics", "Suggested topics", "Topics always suggested, with their link and description. One per line: topic | link | name shown | description (the last two may be left out).", Kind::Topics),
        one(PageId::Apps, "honest_501.status_url", "Link for features Prism does not offer", "The link apps show when Prism does not offer something.", Kind::Text),
        one(PageId::Apps, "honest_501.messages", "Texts for features Prism does not offer", "Your own text for a feature Prism does not offer, per feature. One per line: the feature's technical name, a colon, then the text.", Kind::Lines { left: "feature" }),
        many(
            PageId::Apps,
            "Texts while public data is off",
            "The text apps show while public data is off, or refilling. Empty uses Prism's own text.",
            vec![
                field("honest_501.public_off_message", "While public data is off", Kind::OptionalText),
                field("honest_501.public_filling_message", "While public data refills", Kind::OptionalText),
            ],
        ),
        many(
            PageId::Apps,
            "Bookmark counts",
            "Whether apps see how many people bookmarked a post. In a small community a count of 1 can identify someone; 'above a floor' shows counts only from that number up.",
            vec![
                field("bookmarks.emit_count", "Show counts", Kind::Choice(BOOKMARK_COUNTS)),
                field("bookmarks.count_floor", "From this number up", whole(1, U32, "bookmarks")),
            ],
        ),
        one(PageId::Apps, "video.playback", "Where public videos play from", "Where apps play the videos of public posts from. 'Bluesky's video service' streams them from Bluesky, with a preview picture; 'the author's own server' plays the original file from the account's server, with no preview picture. Videos in kryphocron posts always play from the author's server, whatever this says.", Kind::Choice(PLAYBACK)),
        // Extra services.
        many(
            PageId::Services,
            "Extra services",
            "Whether Prism passes these requests on to the service set up for them at install ('on'), or answers that it does not offer them ('off'). 'On' is offered only when a service address was set at install.",
            vec![
                field("services.push.state", "Push notifications", Kind::Service("push")),
                field("services.age_assurance.state", "Age checks", Kind::Service("age_assurance")),
                field("services.contact.state", "Contact import", Kind::Service("contact")),
            ],
        ),
    ];
    // Request limits.
    for (class, title, help) in RATE_CLASSES {
        // Thread Lens's, Refract's and Reveal (Moderation)'s rates sit on
        // their own pages, folded.
        let home = match class {
            "thread_lens" => Some(PageId::ThreadLens),
            "refract" => Some(PageId::Communities),
            "aster" => Some(PageId::Aster),
            _ => None,
        };
        let s = many(
            home.unwrap_or(PageId::Limits),
            title,
            help,
            vec![
                field(&format!("rate_limits.{class}.per_sec"), "Per second", Kind::Decimal { max: 1_000_000.0, unit: "requests a second" }),
                field(&format!("rate_limits.{class}.burst"), "At once", whole(1, U32, "requests")),
            ],
        );
        out.push(if home.is_some() { s.advanced() } else { s });
    }
    out.push(one(
        PageId::Limits,
        "rate_limits.raised_factor",
        "Raised limits",
        "How many times the usual limits the accounts on the Raised limits list get: per second and at once, in every limit kept per account except the moderation services'. Limits kept per address, and the overall limit, stay the same. Changes apply at once.",
        whole(1, i64::from(crate::xrpc::rate_limit::MAX_RAISED_FACTOR), "times"),
    ));
    // Profiles and caching.
    out.push(many(
        PageId::Profiles,
        "Reusing profiles",
        "How long a profile from another network is reused before it is fetched again; and how long 'not found' is remembered.",
        vec![
            field("cache.profile_ttl_secs", "Reuse a profile for", whole(1, 2_592_000, "seconds")),
            field("cache.profile_negative_ttl_secs", "Remember 'not found' for", whole(1, 2_592_000, "seconds")),
        ],
    ));
    out.push(one(PageId::Profiles, "cache.profile_refresh_max", "Profiles waiting to be refreshed", "How many profiles may wait to be refreshed in the background.", whole(1, i64::MAX, "profiles")));
    for name in networks.iter().filter(|n| n.as_str() != COMMUNITY_NETWORK) {
        out.push(many(
            PageId::Profiles,
            &format!("Background refresh from {name}"),
            "How fast Prism refreshes profiles from this network in the background.",
            vec![
                field(&format!("constellation.networks[{name}].background_rate_per_sec"), "Per second", Kind::Decimal { max: 100_000.0, unit: "profiles a second" }),
                field(&format!("constellation.networks[{name}].background_burst"), "At once", whole(1, U32, "profiles")),
            ],
        ));
    }
    // Account lookups.
    out.push(one(
        PageId::AccountLookups,
        "identity.lodestar_url",
        "Lodestar",
        "Lodestar is a read-only copy of the PLC directory, where most accounts' details live, that also checks every account's handle. With its address set, Prism asks it first when apps look up accounts. Prism takes its word only for showing accounts: who an account is, its handle, and which server it is on. Sign-in, operator sign-in, membership, deletions and everything Prism stores still use the PLC directory, which also stays the fallback whenever lodestar is slow or behind. Empty turns it off.",
        Kind::Text,
    ));
    out.push(
        many(
            PageId::AccountLookups,
            "Lodestar lookups",
            "How many lodestar lookups Prism makes per second, and how many at once.",
            vec![
                field("identity.lodestar_request_rate_per_sec", "Per second", Kind::Decimal { max: 1_000_000.0, unit: "lookups a second" }),
                field("identity.lodestar_request_burst", "At once", whole(1, U32, "lookups")),
            ],
        )
        .advanced(),
    );
    // Refract.
    out.push(
        one(
            PageId::Communities,
            "refract.enabled",
            "Keep accounts other communities still host",
            "When on, an account Bluesky took down stays readable through Prism while a community listed below still hosts it on its own server and has not banned it. When off, those accounts are hidden at once and removed after a delay.",
            Kind::Switch,
        )
        .own_form(),
    );
    out.push(
        one(
            PageId::Communities,
            "refract.communities",
            "Communities",
            "The communities whose accounts are kept: their servers, how their decisions are read, and which labels end it. Saved as one list.",
            Kind::Communities,
        )
        .own_form(),
    );
    out.push(one(
        PageId::Communities,
        "refract.visitor_viewer_state",
        "Show visitors their own likes on kept accounts",
        "When on, a signed-in reader who is not a member sees their own likes, reposts and follows on accounts other communities still host. To find them, Prism sends the reader's account, with each such post and account on screen, to the backlink service (Constellation) set up at install. When off, no reader's account is sent there and those apps hide like, repost and follow on such accounts.",
        Kind::Switch,
    ));
    out.push(one(
        PageId::PublicPage,
        "public_page.enabled",
        "Public page",
        "When on, this instance's address shows a page with the live feed of events from the relays. When off, the page and its feed answer 'not found'.",
        Kind::Switch,
    ));
    out.push(one(
        PageId::PublicPage,
        "public_page.name",
        "Public page name",
        "The name at the top of the public page and in its browser tab. Empty uses this instance's address.",
        Kind::Text,
    ));
    out.push(one(
        PageId::LookUp,
        "lookup.labelers",
        "Labelers asked on Look up",
        "Labelers Look up asks about an account or post, by DID. Their labels are shown on Look up only; Prism applies none of them. At most 10, one per line.",
        Kind::Dids { max: crate::config::LOOKUP_LABELERS_MAX },
    ));
    out.push(one(PageId::LookUp, "lookup.bluesky_check", "Check Bluesky's view", "Offer Look up's check of how Bluesky's public AppView shows an account.", Kind::Switch));
    out.push(
        many(
            PageId::LookUp,
            "The AppView the check asks",
            "The public AppView the check asks, signed out, and the calls per second it makes to it at most.",
            vec![
                field("lookup.bluesky_appview", "AppView", Kind::Text),
                field("lookup.bluesky_rate_per_sec", "Calls a second at most", Kind::Decimal { max: 1000.0, unit: "calls a second" }),
            ],
        )
        .advanced(),
    );
    out.push(one(PageId::AccountLookups, "identity.lodestar_timeout_ms", "Longest wait for lodestar", "How long Prism waits for one lodestar answer before it asks the PLC directory instead (100 to 10,000).", whole(100, 10_000, "milliseconds")).advanced());
    out
}

/// The section and field of `key`, if it is an editable setting.
#[must_use]
pub fn lookup(key: &str, networks: &[String]) -> Option<(Section, Field)> {
    sections(networks).into_iter().find_map(|s| {
        let f = s.fields.iter().find(|f| f.key == key)?.clone();
        Some((s, f))
    })
}

/// Whether `key` names an editable setting, without knowing the routing
/// table: a network's key is accepted by its shape (the executor checks
/// the network exists).
#[must_use]
pub fn known(key: &str) -> bool {
    if let Some(rest) = key.strip_prefix("constellation.networks[")
        && let Some((name, field)) = rest.split_once("].")
    {
        return network_name_ok(name) && name != COMMUNITY_NETWORK && matches!(field, "background_rate_per_sec" | "background_burst");
    }
    lookup(key, &[]).is_some()
}

/// The unit a key is applied and set aside with: keys only valid
/// together.
#[must_use]
pub fn unit_of(key: &str) -> String {
    if key.starts_with("constellation.networks[")
        && let Some(end) = key.find(']')
    {
        return key[..=end].to_string();
    }
    for prefix in ["farsight.fallback.", "farsight.memory.", "private_read.floor_ms."] {
        if key.starts_with(prefix) {
            return prefix.trim_end_matches('.').to_string();
        }
    }
    if let Some(rest) = key.strip_prefix("rate_limits.")
        && let Some((class, _)) = rest.split_once('.')
    {
        return format!("rate_limits.{class}");
    }
    match key {
        "bookmarks.emit_count" | "bookmarks.count_floor" => "bookmarks".to_string(),
        "farsight.rate_per_sec" | "farsight.burst" => "farsight.rate".to_string(),
        "farsight.blocks_check_rate_per_sec" | "farsight.blocks_check_burst" => "farsight.blocks_check_rate".to_string(),
        "identity.lodestar_request_rate_per_sec" | "identity.lodestar_request_burst" => "identity.lodestar_rate".to_string(),
        other => other.to_string(),
    }
}

/// Every key of `unit`.
#[must_use]
pub fn unit_keys(unit: &str, networks: &[String]) -> Vec<String> {
    sections(networks).into_iter().flat_map(|s| s.fields).map(|f| f.key).filter(|k| unit_of(k) == unit).collect()
}

/// The value at `key` in a serialized configuration. A key the
/// configuration does not write out has its section's default: an extra
/// service with no block is off, a network's background rate its default.
#[must_use]
pub fn value_at(cfg: &Value, key: &str) -> Value {
    if let Some(v) = super::overlay::get(cfg, key) {
        return v.clone();
    }
    if key.starts_with("services.") && key.ends_with(".state") {
        return Value::String("disabled".to_string());
    }
    if key.starts_with("constellation.networks[") {
        if key.ends_with(".background_burst") {
            return Value::from(crate::config::background_burst());
        }
        if key.ends_with(".background_rate_per_sec") {
            return Number::from_f64(crate::config::background_rate_per_sec().0).map_or(Value::Null, Value::Number);
        }
    }
    Value::Null
}

/// Every editable key, in page order.
#[must_use]
pub fn keys(networks: &[String]) -> Vec<String> {
    sections(networks).into_iter().flat_map(|s| s.fields).map(|f| f.key).collect()
}

/// What a form needs beyond the field: the networks and the services set
/// up at install.
#[derive(Debug, Clone, Default)]
pub struct Context {
    pub networks: Vec<String>,
    /// Services with an address set at install.
    pub proxied: Vec<String>,
}

/// The choices a choice-like field offers, as `(value, label)`.
#[must_use]
pub fn options(kind: &Kind, ctx: &Context) -> Vec<(String, String)> {
    match kind {
        Kind::Switch => vec![("on".into(), "On".into()), ("off".into(), "Off".into())],
        Kind::Choice(choices) => choices.iter().map(|(v, l)| ((*v).to_string(), (*l).to_string())).collect(),
        Kind::Network => ctx.networks.iter().filter(|n| n.as_str() != COMMUNITY_NETWORK).map(|n| (n.clone(), n.clone())).collect(),
        Kind::Service(name) => {
            let mut out = vec![("disabled".to_string(), "Off".to_string())];
            if ctx.proxied.iter().any(|p| p == name) {
                out.push(("proxy".to_string(), "On".to_string()));
            }
            out
        }
        _ => Vec::new(),
    }
}

/// Whether the field is a choice on the form.
#[must_use]
pub fn is_choice(kind: &Kind) -> bool {
    matches!(kind, Kind::Switch | Kind::Choice(_) | Kind::Network | Kind::Service(_))
}

const GB: f64 = 1_073_741_824.0;

#[allow(clippy::cast_precision_loss)]
fn gigabytes(bytes: u64) -> String {
    let gb = bytes as f64 / GB;
    if (gb - gb.round()).abs() < 1e-9 { format!("{gb:.0}") } else { format!("{gb:.2}") }
}

fn decimal_text(v: &Value) -> String {
    match v.as_f64() {
        Some(f) if (f - f.round()).abs() < 1e-9 && f.abs() < 1e15 => format!("{f:.0}"),
        Some(f) => f.to_string(),
        None => String::new(),
    }
}

/// The value as the form's input holds it.
#[must_use]
pub fn form_text(kind: &Kind, v: &Value) -> String {
    let s = |v: &Value| v.as_str().unwrap_or_default().to_string();
    match kind {
        Kind::Switch => if v.as_bool() == Some(true) { "on" } else { "off" }.to_string(),
        Kind::Choice(_) | Kind::Network | Kind::Service(_) | Kind::Text | Kind::OptionalText | Kind::TimeOfDay => s(v),
        Kind::Whole { .. } => v.as_i64().map(|n| n.to_string()).or_else(|| v.as_u64().map(|n| n.to_string())).unwrap_or_default(),
        Kind::Gigabytes => v.as_u64().map(gigabytes).unwrap_or_default(),
        Kind::Decimal { .. } => decimal_text(v),
        Kind::Hosts | Kind::Dids { .. } | Kind::Accounts => v.as_array().map(|a| a.iter().map(s).collect::<Vec<_>>().join("\n")).unwrap_or_default(),
        Kind::Lines { .. } => v
            .as_object()
            .map(|o| o.iter().map(|(k, t)| format!("{k}: {}", s(t))).collect::<Vec<_>>().join("\n"))
            .unwrap_or_default(),
        Kind::LiveNow => v
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|e| {
                        let domains: Vec<String> = e.get("domains").and_then(Value::as_array).map(|d| d.iter().map(s).collect()).unwrap_or_default();
                        format!("{} {}", e.get("did").map(s).unwrap_or_default(), domains.join(" ")).trim().to_string()
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default(),
        Kind::Communities => serde_json::to_string_pretty(v).unwrap_or_default(),
        Kind::Badges => {
            let list: Vec<crate::config::BadgeConfig> = serde_json::from_value(v.clone()).unwrap_or_default();
            serde_json::to_string_pretty(&crate::verification::badges(&list)).unwrap_or_default()
        }
        Kind::Verifiers => {
            let list: Vec<crate::config::TrustedVerifier> = serde_json::from_value(v.clone()).unwrap_or_default();
            list.iter()
                .map(|t| {
                    let kind = match t.kind {
                        crate::config::VerifierKind::Own => "own",
                        crate::config::VerifierKind::Foreign => "foreign",
                    };
                    let stock = if t.stock_as == crate::verification::DEFAULT_BADGE { String::new() } else { t.stock_as.clone() };
                    let map = t.map.iter().map(|(a, b)| format!("{a}={b}")).collect::<Vec<_>>().join(",");
                    bar_line(vec![t.did.clone(), kind.to_string(), stock, map])
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        Kind::Topics => v
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|e| {
                        let part = |k: &str| e.get(k).map(s).unwrap_or_default();
                        let mut parts = vec![part("topic"), part("link"), part("display_name"), part("description")];
                        while parts.len() > 2 && parts.last().is_some_and(String::is_empty) {
                            parts.pop();
                        }
                        parts.join(" | ")
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default(),
    }
}

/// The value in words, for "current", "default" and "app.toml says".
#[must_use]
pub fn words(kind: &Kind, v: &Value, ctx: &Context) -> String {
    if is_choice(kind) {
        let text = form_text(kind, v);
        return options(kind, ctx)
            .into_iter()
            .find(|(value, _)| *value == text)
            .map_or_else(|| if text.is_empty() { "not set".to_string() } else { text.clone() }, |(_, label)| label);
    }
    let text = form_text(kind, v);
    match kind {
        Kind::Whole { unit, .. } => format!("{text} {unit}"),
        Kind::Gigabytes if v.is_null() => "not set".to_string(),
        Kind::Gigabytes => format!("{text} GB"),
        Kind::Decimal { unit, .. } => format!("{text} {unit}"),
        Kind::OptionalText if v.is_null() => "Prism's own text".to_string(),
        Kind::Communities => {
            let names: Vec<&str> = v.as_array().map(|a| a.iter().filter_map(|c| c.get("name").and_then(Value::as_str)).collect()).unwrap_or_default();
            if names.is_empty() { "none".to_string() } else { names.join(", ") }
        }
        Kind::Badges => {
            let list: Vec<crate::config::BadgeConfig> = serde_json::from_value(v.clone()).unwrap_or_default();
            crate::verification::badges(&list).iter().map(|b| b.name.as_str()).collect::<Vec<_>>().join(", ")
        }
        Kind::TimeOfDay => format!("{text} UTC"),
        _ if text.is_empty() => "none".to_string(),
        Kind::Hosts | Kind::Dids { .. } | Kind::Accounts | Kind::Lines { .. } | Kind::LiveNow | Kind::Topics | Kind::Verifiers => text.lines().collect::<Vec<_>>().join("; "),
        _ => text,
    }
}

fn number(text: &str) -> String {
    text.trim().replace([',', '_', ' '], "")
}

/// A form's text as the value to save, or what is wrong with it, in plain
/// words.
///
/// # Errors
///
/// What is wrong with the text.
#[allow(clippy::too_many_lines)]
pub fn parse(kind: &Kind, text: &str, ctx: &Context) -> Result<Value, String> {
    let lines = || text.lines().map(str::trim).filter(|l| !l.is_empty());
    match kind {
        Kind::Switch => match text.trim() {
            "on" => Ok(Value::Bool(true)),
            "off" => Ok(Value::Bool(false)),
            _ => Err("choose on or off".to_string()),
        },
        Kind::Choice(_) | Kind::Network | Kind::Service(_) => {
            let t = text.trim();
            if options(kind, ctx).iter().any(|(v, _)| v == t) {
                Ok(Value::String(t.to_string()))
            } else if matches!(kind, Kind::Service(_)) && t == "proxy" {
                Err("this service had no address set at install, so it cannot be turned on here".to_string())
            } else {
                Err("choose one of the choices offered".to_string())
            }
        }
        Kind::Whole { min, max, .. } => {
            let n: i64 = number(text).parse().map_err(|_| format!("enter a whole number from {min} to {max}"))?;
            if (*min..=*max).contains(&n) { Ok(Value::from(n)) } else { Err(format!("enter a whole number from {min} to {max}")) }
        }
        Kind::Gigabytes => {
            if number(text).is_empty() {
                return Ok(Value::Null);
            }
            let gb: f64 = number(text).parse().map_err(|_| "enter a size in GB, such as 900, or leave it empty for no budget".to_string())?;
            if !(gb.is_finite() && gb > 0.0 && gb <= 1_000_000.0) {
                return Err("enter a size in GB above 0".to_string());
            }
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let bytes = (gb * GB).round() as u64;
            Ok(Value::from(bytes))
        }
        Kind::Decimal { max, .. } => {
            let f: f64 = number(text).parse().map_err(|_| "enter a number, such as 10 or 2.5".to_string())?;
            if !(f.is_finite() && f > 0.0 && f <= *max) {
                return Err(format!("enter a number above 0 and at most {max}"));
            }
            Number::from_f64(f).map(Value::Number).ok_or_else(|| "enter a number".to_string())
        }
        Kind::Text => Ok(Value::String(text.trim().to_string())),
        Kind::OptionalText => {
            let t = text.trim();
            Ok(if t.is_empty() { Value::Null } else { Value::String(t.to_string()) })
        }
        Kind::TimeOfDay => {
            let t = text.trim().to_string();
            UtcTimeOfDay::try_from(t.clone()).map_err(|_| "enter a time as HH:MM, such as 04:00".to_string())?;
            Ok(Value::String(t))
        }
        Kind::Hosts => {
            let mut out = Vec::new();
            for line in lines().flat_map(|l| l.split([',', ' '])).map(str::trim).filter(|l| !l.is_empty()) {
                let host = line.to_ascii_lowercase();
                pds_pattern(&host).map_err(|_| format!("{line} is not a server's name (or *. and a name)"))?;
                out.push(Value::String(host));
            }
            Ok(Value::Array(out))
        }
        Kind::Dids { .. } | Kind::Accounts => {
            let max = if let Kind::Dids { max } = kind { *max } else { usize::MAX };
            let mut out: Vec<Value> = Vec::new();
            for did in lines().flat_map(|l| l.split([',', ' '])).map(str::trim).filter(|l| !l.is_empty()) {
                if !proto_blue::syntax::Did::is_valid(did) {
                    return Err(format!("{did} is not a DID"));
                }
                if !out.iter().any(|v| v.as_str() == Some(did)) {
                    out.push(Value::String(did.to_string()));
                }
            }
            if out.len() > max {
                return Err(format!("name at most {max}"));
            }
            Ok(Value::Array(out))
        }
        Kind::Lines { left } => {
            let mut out = Map::new();
            for line in lines() {
                let (k, t) = line.split_once(':').ok_or_else(|| format!("each line needs a {left}, a colon, then the text: {line}"))?;
                let (k, t) = (k.trim().trim_start_matches('#'), t.trim());
                if k.is_empty() || t.is_empty() {
                    return Err(format!("each line needs a {left}, a colon, then the text: {line}"));
                }
                out.insert(k.to_string(), Value::String(t.to_string()));
            }
            Ok(Value::Object(out))
        }
        Kind::LiveNow => {
            let mut out = Vec::new();
            for line in lines() {
                let mut parts = line.split_whitespace();
                let did = parts.next().unwrap_or_default();
                if !proto_blue::syntax::Did::is_valid(did) {
                    return Err(format!("each line starts with an account's handle or DID: {line}"));
                }
                let mut domains: Vec<Value> = Vec::new();
                for d in parts {
                    if crate::firehose::extract::normalize_domain(d).is_none() {
                        return Err(format!("{d} is not a site: {line}"));
                    }
                    domains.push(Value::String(d.to_ascii_lowercase()));
                }
                if domains.is_empty() {
                    return Err(format!("name at least one site after the account: {line}"));
                }
                out.push(serde_json::json!({ "did": did, "domains": domains }));
            }
            Ok(Value::Array(out))
        }
        Kind::Communities => {
            let v: Value = serde_json::from_str(text.trim()).map_err(|e| format!("enter the list as JSON: {e}"))?;
            if v.is_array() { Ok(v) } else { Err("enter the list as a JSON array".to_string()) }
        }
        Kind::Badges => parse_badges(text),
        Kind::Verifiers => parse_verifiers(text),
        Kind::Topics => {
            let mut out = Vec::new();
            for line in lines() {
                let parts: Vec<&str> = line.split('|').map(str::trim).collect();
                let (topic, link) = match parts.as_slice() {
                    [t, l, ..] if !t.is_empty() && !l.is_empty() => (*t, *l),
                    _ => return Err(format!("each line needs a topic and a link, separated by |: {line}")),
                };
                let mut entry = Map::new();
                entry.insert("topic".into(), Value::String(topic.to_string()));
                entry.insert("link".into(), Value::String(link.to_string()));
                for (k, i) in [("display_name", 2), ("description", 3)] {
                    if let Some(v) = parts.get(i).filter(|v| !v.is_empty()) {
                        entry.insert(k.into(), Value::String((*v).to_string()));
                    }
                }
                out.push(Value::Object(entry));
            }
            Ok(Value::Array(out))
        }
    }
}

/// The badges as the stored list, the default first (added as shipped
/// when not listed): a JSON array, each badge's colour from its fill when
/// left out; or the old lines.
fn parse_badges(text: &str) -> Result<Value, String> {
    let mut out: Vec<crate::config::BadgeConfig> = Vec::new();
    if text.trim_start().starts_with('[') {
        out = serde_json::from_str(text.trim()).map_err(|e| format!("the badges could not be read: {e}"))?;
        for b in &mut out {
            if let (true, Some(d)) = (b.color.is_empty(), &b.design) {
                b.color = crate::verification::designs::fill_color(&d.fill).to_string();
            }
        }
    } else {
        for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
            let parts: Vec<&str> = line.split('|').map(str::trim).collect();
            if parts.len() < 3 || parts.len() > 5 {
                return Err(format!("each line needs id | name | #RRGGBB, then description and icon URL if any: {line}"));
            }
            let part = |i: usize| parts.get(i).copied().unwrap_or_default().to_string();
            out.push(crate::config::BadgeConfig { id: part(0), name: part(1), color: part(2), description: part(3), icon: part(4), ..Default::default() });
        }
    }
    // The shipped default alone is no setting at all.
    let list = crate::verification::badges(&out);
    if list == [crate::verification::shipped_default()] {
        return Ok(Value::Array(Vec::new()));
    }
    serde_json::to_value(list).map_err(|e| e.to_string())
}

/// `parts` joined by ` | `, empty trailing parts left out.
fn bar_line(mut parts: Vec<String>) -> String {
    while parts.len() > 1 && parts.last().is_some_and(String::is_empty) {
        parts.pop();
    }
    parts.join(" | ")
}

/// Trusted-verifier lines as the stored list: `did | own|foreign |
/// stockAs | theirId=ourId,…`, `stockAs` `verified` when left out. The
/// badges named are checked with the whole configuration.
fn parse_verifiers(text: &str) -> Result<Value, String> {
    use crate::config::{TrustedVerifier, VerifierKind};
    let mut out: Vec<TrustedVerifier> = Vec::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let parts: Vec<&str> = line.split('|').map(str::trim).collect();
        if parts.len() < 2 || parts.len() > 4 {
            return Err(format!("each line needs handle-or-did | own or foreign, then stockAs and theirId=ourId,... if any: {line}"));
        }
        let did = parts[0].to_string();
        if !proto_blue::syntax::Did::is_valid(&did) {
            return Err(format!("{did} is not a DID"));
        }
        let kind = match parts[1] {
            "own" => VerifierKind::Own,
            "foreign" => VerifierKind::Foreign,
            other => return Err(format!("{did}: {other:?} is neither own nor foreign")),
        };
        let stock_as = parts.get(2).copied().filter(|s| !s.is_empty()).unwrap_or(crate::verification::DEFAULT_BADGE).to_string();
        let mut map = std::collections::BTreeMap::new();
        for pair in parts.get(3).copied().unwrap_or_default().split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let Some((theirs, ours)) = pair.split_once('=').map(|(a, b)| (a.trim(), b.trim())).filter(|(a, b)| !a.is_empty() && !b.is_empty()) else {
                return Err(format!("{did}: {pair:?} is not theirId=ourId"));
            };
            if map.insert(theirs.to_string(), ours.to_string()).is_some() {
                return Err(format!("{did}: {theirs} is mapped twice"));
            }
        }
        out.push(TrustedVerifier { did, kind, stock_as, map });
    }
    serde_json::to_value(out).map_err(|e| e.to_string())
}

/// The word a change needs typed, if any: turning a switch on (or off)
/// whose field asks for it, or a list gaining an entry it did not have.
#[must_use]
pub fn typed_word(field: &Field, from: &Value, to: &Value) -> Option<&'static str> {
    match field.typed {
        Typed::TurningOn(word) if to.as_bool() == Some(true) && from.as_bool() != Some(true) => Some(word),
        Typed::TurningOff(word) if to.as_bool() == Some(false) && from.as_bool() != Some(false) => Some(word),
        Typed::Growing(word) => {
            let had = from.as_array().map(Vec::as_slice).unwrap_or_default();
            to.as_array().is_some_and(|now| now.iter().any(|v| !had.contains(v))).then_some(word)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::super::overlay;
    use super::*;
    use crate::config::FileConfig;

    fn networks() -> Vec<String> {
        FileConfig::default().constellation.networks.iter().map(|n| n.name.clone()).collect()
    }

    /// Every registry key parses at its path, and its default
    /// is the one `FileConfig::default()` has. Each key's default is written
    /// alone (with the rest of its unit) into an empty file; the parsed
    /// configuration has that value and is otherwise the default.
    #[test]
    fn every_key_parses_at_its_path_with_its_default() {
        let defaults = FileConfig::default();
        let json = overlay::json(&defaults);
        let nets = networks();
        let all = keys(&nets);
        assert!(all.len() > 60, "{}", all.len());
        for key in &all {
            assert!(known(key), "{key} is known by its shape");
            let unit = unit_keys(&unit_of(key), &nets);
            assert!(unit.contains(key));
            let overrides: Vec<(String, Value)> = unit.iter().map(|k| (k.clone(), value_at(&json, k))).collect();
            let cfg = overlay::build(&toml::Table::new(), &overrides, &defaults).unwrap_or_else(|e| panic!("{key}: {e}"));
            let v = value_at(&json, key);
            assert!(!v.is_null() || key.starts_with("honest_501.public_") || key == "storage.budget_bytes", "{key} has a default");
            assert!(overlay::same(&value_at(&overlay::json(&cfg), key), &v), "{key}");
            // An extra service written out is a block of its own; every
            // other key leaves the configuration exactly the default.
            if !key.starts_with("services.") {
                assert_eq!(cfg, defaults, "{key}");
            }
            // The default reads back through the form unchanged.
            let (_, f) = lookup(key, &nets).expect("lookup");
            let ctx = Context { networks: nets.clone(), proxied: vec!["push".into(), "age_assurance".into(), "contact".into()] };
            let back = parse(&f.kind, &form_text(&f.kind, &v), &ctx).unwrap_or_else(|e| panic!("{key}: {e}"));
            assert!(overlay::same(&back, &v), "{key}: {back} != {v}");
        }
        // No duplicate keys, and none of the read-only ones.
        let mut sorted = all.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), all.len());
        for key in &all {
            for fixed in ["http.", "metrics.", "net.", "firehose.", "farsight.url", "admin.", "db.", "kryphocron.", "scope.policy", "indexing.public_scope"] {
                assert!(!key.starts_with(fixed), "{key} is not editable");
            }
        }
        assert!(!all.iter().any(|k| k.contains("[community]")), "the community network has no background rate");
        // The live keys are exactly those that apply at once.
        let live: Vec<&String> = all.iter().filter(|k| is_live(k)).collect();
        assert_eq!(live.len(), super::super::live::LIVE_KEYS.len());
    }

    /// Every fixed key's page and whether it is folded under Advanced.
    #[allow(clippy::too_many_lines)]
    fn expected_homes() -> Vec<(String, PageId, bool)> {
        let mut out: Vec<(String, PageId, bool)> = Vec::new();
        let mut add = |page: PageId, advanced: bool, keys: &[&str]| out.extend(keys.iter().map(|k| ((*k).to_string(), page, advanced)));
        add(PageId::Members, false, &["community.auto_enroll", "community.enroll_pds_patterns", "community.max_members", "community.max_auto_enroll_per_hour"]);
        add(PageId::Members, true, &["community.reindex_retry_secs", "community.never_ready_expiry_days"]);
        add(
            PageId::Invites,
            false,
            &[
                "invites.enabled",
                "invites.first_after_days",
                "invites.every_days",
                "invites.max_unused",
                "invites.code_days",
                "invites.max_per_hour",
                "invites.auto_disable_after",
            ],
        );
        add(PageId::ThreadLens, false, &["threadlens.access"]);
        add(PageId::ThreadLens, true, &["rate_limits.thread_lens.per_sec", "rate_limits.thread_lens.burst"]);
        add(PageId::Aster, true, &["rate_limits.aster.per_sec", "rate_limits.aster.burst"]);
        add(
            PageId::Blocks,
            false,
            &[
                "farsight.fallback.enabled",
                "farsight.fallback.network",
                "farsight.memory.enabled",
                "farsight.memory.retention_hours",
                "farsight.memory.max_per_viewer",
                "farsight.memory.max_total",
            ],
        );
        add(PageId::Blocks, true, &["farsight.rate_per_sec", "farsight.burst", "farsight.blocks_check_rate_per_sec", "farsight.blocks_check_burst"]);
        add(PageId::Labels, false, &["moderation.services", "moderation.kryphocron_services", "moderation.label_service"]);
        add(PageId::Verification, false, &["verification.enabled", "verification.badges", "verification.trusted_verifiers"]);
        add(PageId::Communities, false, &["refract.enabled", "refract.communities", "refract.visitor_viewer_state"]);
        add(PageId::Communities, true, &["rate_limits.refract.per_sec", "rate_limits.refract.burst"]);
        add(PageId::Music, false, &["music.access", "music.sync", "music.share"]);
        add(PageId::UmbraeCommunities, false, &["umbrae.communities.enabled", "umbrae.communities.everyone", "umbrae.private_accounts.enabled", "umbrae.private_accounts.takedowns"]);
        add(PageId::UmbraeCommunities, true, &["umbrae.private_accounts.followers_stale_hours", "umbrae.communities.removal_retry_mins", "umbrae.communities.full_sync_days"]);
        add(PageId::Umbrae, false, &["umbrae.enabled", "umbrae.labeler_service", "umbrae.hidden_post_readers", "umbrae.open_access.enabled", "umbrae.bans.mod_retention_days"]);
        add(PageId::Umbrae, true, &["umbrae.open_access.retention_days", "umbrae.open_access.warn_records"]);
        add(
            PageId::Umbrae,
            true,
            &[
                "umbrae.stale_days",
                "umbrae.serve_stale_mins",
                "umbrae.blob_max_bytes",
                "umbrae.blob_concurrency",
                "umbrae.repo_max_bytes",
                "umbrae.sync_concurrency",
                "umbrae.min_sync_gap_secs",
                "umbrae.status_default_mins",
            ],
        );
        add(
            PageId::Indexing,
            false,
            &[
                "indexing.fill_max_wait_hours",
                "full.blocks_source",
                "full.counts",
                "full.suspended_accounts",
                "full.suspended_purge_days",
                "full.labels",
                "full.label_backfill",
                "full.at_budget",
                "full.pause_free_percent",
                "full_trial.hours",
                "full_trial.max_added_gb",
                "full_trial.end_below_free_percent",
                "full_trial.history",
            ],
        );
        add(
            PageId::Indexing,
            true,
            &[
                "full_crawl.enabled",
                "full_crawl.repos_per_sec",
                "full_crawl.concurrency",
                "full_crawl.per_pds_rate_per_sec",
                "full_crawl.identity_source",
                "full_crawl.skip_older_than_days",
            ],
        );
        add(
            PageId::Storage,
            false,
            &["storage.budget_bytes", "retention.notification_days", "retention.max_age_days", "retention.run_at_utc", "scope.reply_quote_days", "scope.like_repost_days"],
        );
        add(PageId::Storage, true, &["retention.tombstone_days", "scope.rebuild_grace_days", "scope.sweep_max_purges"]);
        add(
            PageId::Private,
            false,
            &["private_read.max_chain", "sync.head_max_age_secs", "private_read.head_fallback", "private_notify.backfill_max_age_hours", "private_search.max_age_days"],
        );
        let floors: Vec<String> = FLOORS.iter().map(|(k, _)| format!("private_read.floor_ms.{k}")).collect();
        add(PageId::Private, true, &floors.iter().map(String::as_str).collect::<Vec<_>>());
        add(PageId::Private, true, &["private_read.degraded_retry_min_secs", "private_read.degraded_retry_max_secs", "private_read.membership_valid_for_secs"]);
        add(
            PageId::Apps,
            false,
            &[
                "unspecced.check_email_confirmed",
                "unspecced.live_now",
                "trends.descriptions",
                "trends.suggested_topics",
                "honest_501.status_url",
                "honest_501.messages",
                "honest_501.public_off_message",
                "honest_501.public_filling_message",
                "bookmarks.emit_count",
                "bookmarks.count_floor",
                "video.playback",
            ],
        );
        add(PageId::Services, false, &["services.push.state", "services.age_assurance.state", "services.contact.state"]);
        add(PageId::PublicPage, false, &["public_page.enabled", "public_page.name"]);
        add(PageId::AccountLookups, false, &["identity.lodestar_url"]);
        add(PageId::AccountLookups, true, &["identity.lodestar_request_rate_per_sec", "identity.lodestar_request_burst", "identity.lodestar_timeout_ms"]);
        add(PageId::LookUp, false, &["lookup.labelers", "lookup.bluesky_check"]);
        add(PageId::LookUp, true, &["lookup.bluesky_appview", "lookup.bluesky_rate_per_sec"]);
        add(PageId::Profiles, false, &["cache.profile_ttl_secs", "cache.profile_negative_ttl_secs", "cache.profile_refresh_max"]);
        for class in ["anon_read", "auth_read", "search_anon", "search_auth", "write", "private", "index_request", "resolve", "global", "service_proxy_member", "service_proxy_ip"] {
            add(PageId::Limits, false, &[format!("rate_limits.{class}.per_sec").as_str(), format!("rate_limits.{class}.burst").as_str()]);
        }
        add(PageId::Limits, false, &["rate_limits.raised_factor"]);
        out
    }

    /// Every key has one home, the one expected, and one card; only the
    /// Communities page's two keys have forms of their own.
    #[test]
    fn every_key_has_one_home() {
        let fixed = sections(&[]);
        let mut found: Vec<(String, PageId, bool)> = fixed.iter().flat_map(|s| s.fields.iter().map(|f| (f.key.clone(), s.home, s.advanced))).collect();
        let mut want = expected_homes();
        assert_eq!(want.len(), 162);
        found.sort_by(|a, b| a.0.cmp(&b.0));
        want.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(found, want);
        let own: Vec<&str> = fixed.iter().filter(|s| s.own_form).flat_map(|s| s.fields.iter().map(|f| f.key.as_str())).collect();
        assert_eq!(own, ["refract.enabled", "refract.communities"]);
        assert!(fixed.iter().filter(|s| s.own_form).all(|s| s.home == PageId::Communities));
        // A network's keys belong on Profiles, and every card's id is its
        // own, also for networks whose names differ only by `_` and `-`, or
        // by case.
        let nets: Vec<String> = ["a_b", "a-b", "Blue_sky", "blue_sky"].iter().map(|n| (*n).to_string()).collect();
        let all = sections(&nets);
        for s in all.iter().filter(|s| s.fields.iter().any(|f| f.key.starts_with("constellation.networks["))) {
            assert_eq!((s.home, s.advanced), (PageId::Profiles, false), "{}", s.title);
        }
        let mut slugs: Vec<String> = all.iter().map(Section::slug).collect();
        let n = slugs.len();
        slugs.sort();
        slugs.dedup();
        assert_eq!(slugs.len(), n, "two cards share an id");
        assert_eq!(card_slug("constellation.networks[Blue_sky].background_rate_per_sec"), "constellation-networks-Blue_sky--background_rate_per_sec");
        // No unit is split across pages or across the fold.
        for key in keys(&nets) {
            let (s, _) = lookup(&key, &nets).expect("key");
            for other in unit_keys(&unit_of(&key), &nets) {
                let (o, _) = lookup(&other, &nets).expect("key");
                assert_eq!((s.home, s.advanced), (o.home, o.advanced), "{key} and {other}");
            }
        }
    }

    #[test]
    fn units_group_the_keys_valid_only_together() {
        assert_eq!(unit_of("farsight.fallback.enabled"), unit_of("farsight.fallback.network"));
        assert_eq!(unit_of("farsight.memory.enabled"), unit_of("farsight.memory.max_total"));
        assert_eq!(unit_of("private_read.floor_ms.get_posts"), "private_read.floor_ms");
        assert_eq!(unit_keys("private_read.floor_ms", &[]).len(), 12);
        assert_eq!(unit_keys("rate_limits.anon_read", &[]), ["rate_limits.anon_read.per_sec", "rate_limits.anon_read.burst"]);
        assert_eq!(unit_of("constellation.networks[bluesky].background_burst"), "constellation.networks[bluesky]");
        assert_eq!(unit_of("community.auto_enroll"), "community.auto_enroll");
        assert!(known("constellation.networks[x].background_burst"));
        assert!(!known("constellation.networks[community].background_burst"));
        assert!(!known("constellation.networks[x].appview_url"));
        assert!(!known("http.bind"));
    }

    #[test]
    fn forms_parse_in_plain_words() {
        let ctx = Context { networks: networks(), proxied: vec!["push".into()] };
        let k = |key: &str| lookup(key, &ctx.networks).expect("key").1.kind;
        assert_eq!(parse(&k("private_read.max_chain"), "101", &ctx), Err("enter a whole number from 1 to 100".into()));
        assert_eq!(parse(&k("community.max_members"), "1,000", &ctx), Ok(json!(1000)));
        assert_eq!(parse(&k("storage.budget_bytes"), "200", &ctx), Ok(json!(214_748_364_800u64)));
        assert_eq!(form_text(&k("storage.budget_bytes"), &json!(214_748_364_800u64)), "200");
        assert_eq!(words(&k("storage.budget_bytes"), &json!(214_748_364_800u64), &ctx), "200 GB");
        // The budget may be left unset: empty is null, and null reads back
        // empty and is "not set".
        for empty in ["", "  "] {
            assert_eq!(parse(&k("storage.budget_bytes"), empty, &ctx), Ok(Value::Null));
        }
        assert_eq!(form_text(&k("storage.budget_bytes"), &Value::Null), "");
        assert_eq!(words(&k("storage.budget_bytes"), &Value::Null, &ctx), "not set");
        assert_eq!(parse(&k("storage.budget_bytes"), "0", &ctx), Err("enter a size in GB above 0".into()));
        assert!(parse(&k("storage.budget_bytes"), "lots", &ctx).is_err());
        assert_eq!(parse(&k("community.enroll_pds_patterns"), "PDS.example.com\n*.example.net", &ctx), Ok(json!(["pds.example.com", "*.example.net"])));
        assert!(parse(&k("community.enroll_pds_patterns"), "https://x", &ctx).is_err());
        assert_eq!(parse(&k("trends.descriptions"), "#rust: about Rust\n", &ctx), Ok(json!({"rust": "about Rust"})));
        assert_eq!(
            parse(&k("unspecced.live_now"), "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa twitch.tv YouTube.com", &ctx),
            Ok(json!([{"did": "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "domains": ["twitch.tv", "youtube.com"]}]))
        );
        assert_eq!(
            parse(&k("trends.suggested_topics"), "#x | /hashtag/x | X", &ctx),
            Ok(json!([{"topic": "#x", "link": "/hashtag/x", "display_name": "X"}]))
        );
        assert_eq!(parse(&k("honest_501.public_off_message"), "  ", &ctx), Ok(Value::Null));
        assert!(parse(&k("retention.run_at_utc"), "4am", &ctx).is_err());
        assert_eq!(parse(&k("services.push.state"), "proxy", &ctx), Ok(json!("proxy")));
        assert!(parse(&k("services.contact.state"), "proxy", &ctx).is_err(), "no address set at install");
        assert!(parse(&k("farsight.fallback.network"), "community", &ctx).is_err());
        assert_eq!(words(&k("threadlens.access"), &json!("signed_in"), &ctx), "Anyone signed in");
        let (_, fallback) = lookup("farsight.fallback.enabled", &ctx.networks).expect("key");
        assert_eq!(typed_word(&fallback, &json!(false), &json!(true)), Some("ON"));
        assert_eq!(typed_word(&fallback, &json!(true), &json!(false)), None);
    }

    /// The moderation services: DIDs one per line, each checked, repeats
    /// dropped; adding one needs the typed word, removing or reordering
    /// does not.
    #[test]
    fn moderation_services_take_dids_and_a_word_to_grow() {
        let ctx = Context { networks: networks(), proxied: Vec::new() };
        let (section, f) = lookup("moderation.services", &ctx.networks).expect("key");
        assert_eq!((section.home, section.advanced, section.live), (PageId::Labels, false, false));
        assert_eq!(f.kind, Kind::Dids { max: usize::MAX });
        assert!(f.kind.multiline());
        let a = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "did:web:moderation.community-a.example";
        assert_eq!(parse(&f.kind, &format!("{a}\n\n {b} \n{a}"), &ctx), Ok(json!([a, b])));
        assert_eq!(parse(&f.kind, "", &ctx), Ok(json!([])));
        assert_eq!(parse(&f.kind, "moderation.community-a.example", &ctx), Err("moderation.community-a.example is not a DID".into()));
        assert_eq!(form_text(&f.kind, &json!([a, b])), format!("{a}\n{b}"));
        assert_eq!(words(&f.kind, &json!([]), &ctx), "none");
        assert_eq!(typed_word(&f, &json!([]), &json!([a])), Some("moderation"));
        assert_eq!(typed_word(&f, &json!([a]), &json!([a, b])), Some("moderation"));
        assert_eq!(typed_word(&f, &json!([a, b]), &json!([b])), None);
        assert_eq!(typed_word(&f, &json!([a, b]), &json!([b, a])), None);
        assert_eq!(typed_word(&f, &json!([a]), &json!([])), None);
        // The kryphocron list beside it, the same way.
        let (k_section, k) = lookup("moderation.kryphocron_services", &ctx.networks).expect("key");
        assert_eq!(k_section.title, section.title);
        assert_eq!(k.kind, Kind::Dids { max: usize::MAX });
        assert_eq!(typed_word(&k, &json!([]), &json!([a])), Some("moderation"));
        assert_eq!(typed_word(&k, &json!([a]), &json!([])), None);
    }

    /// Umbrae's settings: every key of `[umbrae]` on its page, all after a
    /// restart; the labeler service a DID as text; adding a hidden-post
    /// reader needs the typed word.
    #[test]
    fn umbrae_settings_take_the_service_and_readers() {
        let ctx = Context { networks: networks(), proxied: Vec::new() };
        let all = keys(&ctx.networks);
        let fields = ["enabled", "labeler_service", "hidden_post_readers", "stale_days", "serve_stale_mins", "blob_max_bytes", "blob_concurrency", "repo_max_bytes", "sync_concurrency", "min_sync_gap_secs", "status_default_mins"];
        let file = overlay::json(&FileConfig::default());
        assert_eq!(file["umbrae"].as_object().map(|o| o.keys().filter(|k| !["communities", "private_accounts", "open_access", "bans"].contains(&k.as_str())).count()), Some(fields.len()), "every [umbrae] key is registered");
        // `[umbrae.communities]` lives on its own page: two live switches,
        // two folded knobs.
        assert_eq!(file["umbrae"]["communities"].as_object().map(|o| o.len()), Some(4));
        for (f, live) in [("enabled", true), ("everyone", true), ("removal_retry_mins", false), ("full_sync_days", false)] {
            let key = format!("umbrae.communities.{f}");
            let (s, _) = lookup(&key, &ctx.networks).expect("key");
            assert_eq!((s.home, s.live, s.advanced), (PageId::UmbraeCommunities, live, !live), "{key}");
        }
        // `[umbrae.private_accounts]`: two live switches and one folded knob.
        assert_eq!(file["umbrae"]["private_accounts"].as_object().map(|o| o.len()), Some(3));
        for (f, live) in [("enabled", true), ("takedowns", true), ("followers_stale_hours", false)] {
            let key = format!("umbrae.private_accounts.{f}");
            let (s, _) = lookup(&key, &ctx.networks).expect("key");
            assert_eq!((s.home, s.live, s.advanced), (PageId::UmbraeCommunities, live, !live), "{key}");
        }
        // `[umbrae.open_access]` and `[umbrae.bans]`: live, on this page.
        assert_eq!(file["umbrae"]["open_access"].as_object().map(|o| o.len()), Some(3));
        assert_eq!(file["umbrae"]["bans"].as_object().map(|o| o.len()), Some(1));
        for (key, advanced) in [("umbrae.open_access.enabled", false), ("umbrae.bans.mod_retention_days", false), ("umbrae.open_access.retention_days", true), ("umbrae.open_access.warn_records", true)] {
            let (s, _) = lookup(key, &ctx.networks).expect("key");
            assert_eq!((s.home, s.live, s.advanced), (PageId::Umbrae, true, advanced), "{key}");
            assert!(s.help.contains("Changes apply at once.") && !s.help.contains("hidden post"), "{key}");
        }
        for f in fields {
            let key = format!("umbrae.{f}");
            assert!(all.contains(&key), "{key}");
            let (s, _) = lookup(&key, &ctx.networks).expect("key");
            assert_eq!((s.home, s.live), (PageId::Umbrae, false), "{key}");
            assert!(s.help.contains("Changes apply after a restart."), "{key}");
            assert!(!s.help.contains("_HEX") || key == "umbrae.enabled", "{key}");
        }
        let (_, f) = lookup("umbrae.labeler_service", &ctx.networks).expect("key");
        assert_eq!(f.kind, Kind::Text);
        let a = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "did:web:cairn.community-a.example";
        // What the form saves is what `[umbrae] labeler_service` reads.
        let cfg = overlay::build(&toml::Table::new(), &[("umbrae.labeler_service".to_string(), json!(b))], &FileConfig::default()).expect("build");
        assert_eq!(cfg.umbrae.labeler_service, b);
        // The readers: handles or DIDs, a word to grow.
        let (_, r) = lookup("umbrae.hidden_post_readers", &ctx.networks).expect("key");
        assert_eq!(r.kind, Kind::Accounts);
        assert_eq!(typed_word(&r, &json!([]), &json!([a])), Some("HIDDEN"));
        assert_eq!(typed_word(&r, &json!([a]), &json!([])), None);
        // The tuning knobs are folded.
        for key in ["umbrae.stale_days", "umbrae.blob_max_bytes", "umbrae.min_sync_gap_secs"] {
            assert!(lookup(key, &ctx.networks).expect("key").0.advanced, "{key}");
        }
        assert!(!lookup("umbrae.enabled", &ctx.networks).expect("key").0.advanced);
    }
}
