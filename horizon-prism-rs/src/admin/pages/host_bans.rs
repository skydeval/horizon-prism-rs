//! The operator's own bans, at the top of Bans · Refract and Blocks ·
//! Farsight, above a page break and the products' own
//! content.
//!
//! - Bans · Refract: "Banned servers" (entries with **accounts** on),
//!   the add form, "Banned accounts" (the operator's account takedowns,
//!   with their address blocks) and "Possible returning accounts".
//! - Blocks · Farsight: "Blocked hosts" (host entries with **connections**
//!   or **links** on), the same add form, "Blocked addresses" (typed
//!   ranges, and an account ban's addresses grouped under it, never shown
//!   raw) and "Blocked now".
//! - One list behind both: an entry with every switch on shows on both
//!   pages, and lifting it from either removes it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;

use askama::Template;
use axum::Form;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use chrono::{DateTime, NaiveDate, Utc};
use serde::Deserialize;

use super::{Nav, Return, back_to, css, draft_back, enqueue_back, enqueue_wait, fields, problem, problem_with, render, typed_matches, typed_word, when};
use crate::admin::AdminState;
use crate::admin::auth::{Need, Operator, require};
use crate::admin_executor::AdminCommand;
use crate::host_bans::{Entry, Switches, Target};

/// The add form's section, on both pages.
pub const ADD: &str = "host-ban-add";
/// The Bans page's sections.
pub const SERVERS: &str = "host-bans";
pub const ACCOUNTS: &str = "account-bans";
pub const RETURNING: &str = "returning-accounts";
/// The Blocks page's sections.
pub const HOSTS: &str = "host-blocks";
pub const ADDRESSES: &str = "address-blocks";
pub const NOW: &str = "blocked-now";

/// Where the forms come back to without a `back`.
const BANS: &str = "/admin/communities";

/// One entry as a list shows it.
pub struct EntryView {
    pub id: i64,
    pub pattern: String,
    pub words: String,
    /// The accounts it covers now, "finding…", or empty for an entry
    /// without **accounts**.
    pub accounts: String,
    pub by: String,
    pub when: String,
    pub expires: String,
    pub note: String,
}

/// An account ban's addresses, as one row.
pub struct GroupView {
    pub did: String,
    pub who: String,
    pub count: usize,
    pub until: String,
    /// The account's own ban stands (a cairn may have refused it).
    pub in_force: bool,
}

impl GroupView {
    /// "3 addresses from @handle's ban, until 2027-01-20".
    #[must_use]
    pub fn line(&self) -> String {
        format!("{} address{} from {}'s ban, until {}", self.count, if self.count == 1 { "" } else { "es" }, self.who, self.until)
    }
}

/// One operator account ban.
pub struct AccountBanView {
    pub did: String,
    pub who: String,
    pub when: String,
    /// The remove form's `source`: `own` or `service`.
    pub source: &'static str,
    /// Its address blocks, in words, when it has some.
    pub addresses: Option<String>,
}

/// One possible returning account.
pub struct ReturningView {
    pub did: String,
    pub who: String,
    pub banned_did: String,
    pub banned: String,
    pub kind: &'static str,
    pub when: String,
}

/// The add form, as stored or as typed in a refused add.
pub struct AddForm {
    pub pattern: String,
    pub note: String,
    pub expires: String,
    pub accounts: bool,
    pub connections: bool,
    pub links: bool,
}

impl AddForm {
    #[must_use]
    pub fn of(op: &Operator) -> Self {
        match op.draft.as_ref().filter(|d| d.at.as_deref() == Some(ADD)) {
            Some(d) => Self {
                pattern: d.value("pattern").unwrap_or_default().to_string(),
                note: d.value("note").unwrap_or_default().to_string(),
                expires: d.value("expires").unwrap_or_default().to_string(),
                accounts: d.value("accounts").is_some(),
                connections: d.value("connections").is_some(),
                links: d.value("links").is_some(),
            },
            None => Self { pattern: String::new(), note: String::new(), expires: String::new(), accounts: true, connections: true, links: true },
        }
    }
}

/// The Bans page's operator sections.
pub struct BansSections {
    pub servers: Vec<EntryView>,
    pub accounts: Vec<AccountBanView>,
    /// The account ban form's field, as typed, or filled from a
    /// returning account's Ban.
    pub ban_input: String,
    pub ban_addresses: bool,
    pub days: u32,
    pub returning: Vec<ReturningView>,
}

/// The Blocks page's operator sections.
pub struct BlocksSections {
    pub hosts: Vec<EntryView>,
    pub addresses: Vec<EntryView>,
    pub groups: Vec<GroupView>,
    /// The configured things a **connections** entry blocks, by name.
    pub now: Vec<String>,
    pub counts: Vec<(String, u64)>,
}

fn until(t: Option<DateTime<Utc>>) -> String {
    t.map(|t| t.format("%Y-%m-%d").to_string()).unwrap_or_default()
}

async fn views(state: &AdminState, entries: &[&Entry]) -> Result<Vec<EntryView>, sqlx::Error> {
    let counts = crate::host_bans::store::counts(&state.pool).await?;
    let by: Vec<String> = entries.iter().map(|e| e.added_by.clone()).collect();
    let handles = crate::admin::people::handles(state, &by).await?;
    Ok(entries
        .iter()
        .map(|e| EntryView {
            id: e.id,
            pattern: e.pattern.clone(),
            words: e.switches.words(),
            accounts: if !e.switches.accounts {
                String::new()
            } else if state.host_bans.finding(e.id) || e.matched_at.is_none() {
                "finding…".to_string()
            } else {
                counts.get(&e.id).copied().unwrap_or(0).to_string()
            },
            by: handles.get(&e.added_by).map_or_else(|| e.added_by.clone(), |h| format!("@{h}")),
            when: when(e.added_at),
            expires: until(e.expires_at),
            note: e.note.clone(),
        })
        .collect())
}

/// The entries in force, from the table.
async fn entries(state: &AdminState) -> Result<Vec<Entry>, sqlx::Error> {
    crate::host_bans::store::entries(&state.pool).await
}

/// The address groups made from account bans.
async fn groups(state: &AdminState, entries: &[Entry]) -> Result<Vec<GroupView>, sqlx::Error> {
    let mut by: HashMap<String, (usize, Option<DateTime<Utc>>)> = HashMap::new();
    for e in entries.iter().filter(|e| e.source_did.is_some()) {
        let g = by.entry(e.source_did.clone().unwrap_or_default()).or_insert((0, None));
        g.0 += 1;
        g.1 = g.1.max(e.expires_at);
    }
    let dids: Vec<String> = by.keys().cloned().collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    let standing: Vec<String> = sqlx::query_scalar("SELECT DISTINCT subject FROM enforced_labels WHERE subject = ANY($1) AND val = '!takedown' AND origin = 'label'")
        .bind(&dids)
        .fetch_all(&state.pool)
        .await?;
    let mut out: Vec<GroupView> = by
        .into_iter()
        .map(|(did, (count, end))| GroupView {
            who: handles.get(&did).map_or_else(|| did.clone(), |h| format!("@{h}")),
            in_force: standing.contains(&did),
            did,
            count,
            until: until(end),
        })
        .collect();
    out.sort_by(|a, b| a.who.cmp(&b.who));
    Ok(out)
}

/// The operator's account bans: the Labels page's own reads, `!takedown`
/// on accounts, this Prism's and the label service's.
async fn account_bans(state: &AdminState, groups: &[GroupView]) -> Result<Vec<AccountBanView>, sqlx::Error> {
    use super::labels::{label_service, labels_of, service_labels_of};
    let mut rows: Vec<(String, String, &'static str)> = Vec::new();
    for r in labels_of(state, None, Some("!takedown"), 500, 0).await? {
        if r.kind == "account" {
            rows.push((r.subject, r.when, "own"));
        }
    }
    if let Some(ls) = label_service(state) {
        for r in service_labels_of(state, std::slice::from_ref(&ls.did), None, Some("!takedown"), 500).await? {
            if r.kind == "account" && !rows.iter().any(|(s, _, _)| *s == r.subject) {
                rows.push((r.subject, r.when, "service"));
            }
        }
    }
    let dids: Vec<String> = rows.iter().map(|(d, _, _)| d.clone()).collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    Ok(rows
        .into_iter()
        .map(|(did, at, source)| AccountBanView {
            who: handles.get(&did).map_or_else(|| did.clone(), |h| format!("@{h}")),
            addresses: groups.iter().find(|g| g.did == did).map(GroupView::line),
            did,
            when: at,
            source,
        })
        .collect())
}

/// The possible returning accounts not dismissed.
async fn returning(state: &AdminState) -> Result<Vec<ReturningView>, sqlx::Error> {
    let rows: Vec<(String, String, String, DateTime<Utc>)> = sqlx::query_as(
        "SELECT d.did, r.banned_did, r.kind, r.seen_at FROM returning_accounts r JOIN dids d ON d.id = r.did_id \
         WHERE r.dismissed_at IS NULL ORDER BY r.seen_at DESC LIMIT 200",
    )
    .fetch_all(&state.pool)
    .await?;
    let dids: Vec<String> = rows.iter().flat_map(|(a, b, _, _)| [a.clone(), b.clone()]).collect();
    let handles = crate::admin::people::handles(state, &dids).await?;
    let name = |d: &str| handles.get(d).map_or_else(|| d.to_string(), |h| format!("@{h}"));
    Ok(rows
        .into_iter()
        .map(|(did, banned_did, kind, at)| ReturningView {
            who: name(&did),
            banned: name(&banned_did),
            did,
            banned_did,
            kind: if kind == "blocked" { "blocked" } else { "same address" },
            when: when(at),
        })
        .collect())
}

/// The Bans page's operator sections. `prefill`: a returning account's
/// Ban, the DID to put in the account ban form.
///
/// # Errors
///
/// Database errors.
pub async fn bans_sections(state: &AdminState, op: &Operator, prefill: Option<&str>) -> Result<BansSections, sqlx::Error> {
    let all = entries(state).await?;
    let servers: Vec<&Entry> = all.iter().filter(|e| e.switches.accounts).collect();
    let servers = views(state, &servers).await?;
    let groups = groups(state, &all).await?;
    let accounts = account_bans(state, &groups).await?;
    let draft = op.draft.as_ref().filter(|d| d.at.as_deref() == Some(ACCOUNTS));
    Ok(BansSections {
        servers,
        accounts,
        ban_input: draft.and_then(|d| d.value("input")).or(prefill).unwrap_or_default().to_string(),
        ban_addresses: draft.is_none_or(|d| d.value("addresses").is_some()),
        days: state.settings.running.host_bans.ban_address_days,
        returning: returning(state).await?,
    })
}

/// The Blocks page's operator sections.
///
/// # Errors
///
/// Database errors.
pub async fn blocks_sections(state: &AdminState) -> Result<BlocksSections, sqlx::Error> {
    let all = entries(state).await?;
    let hosts: Vec<&Entry> = all.iter().filter(|e| matches!(e.target, Target::Host(_)) && (e.switches.connections || e.switches.links)).collect();
    let addresses: Vec<&Entry> = all.iter().filter(|e| matches!(e.target, Target::Address(_)) && e.switches.connections && e.source_did.is_none()).collect();
    let set = state.host_bans.load();
    let f = &state.settings.running;
    let mut now: Vec<String> = Vec::new();
    for (name, url) in crate::host_bans::upkeep::services_of(f) {
        if set.service_blocked(&url) && !now.contains(&name) {
            let private = name.strip_prefix("relay ").is_some_and(|l| f.firehose.private_relays.iter().any(|p| p == l));
            now.push(if private { format!("{name} (it gates private reads)") } else { name });
        }
    }
    let t = state.host_bans.totals();
    let counts = vec![
        ("Refused fetches".to_string(), t.fetch.load(Ordering::Relaxed)),
        ("Dropped relay events".to_string(), t.relay_event.load(Ordering::Relaxed)),
        ("Refused callers".to_string(), t.caller.load(Ordering::Relaxed)),
        ("Refused likes, reposts and follows".to_string(), t.record.load(Ordering::Relaxed)),
        ("Refused enrolments".to_string(), t.enrol.load(Ordering::Relaxed)),
        ("Refused inbound requests".to_string(), t.inbound.load(Ordering::Relaxed)),
        ("Hidden linking posts".to_string(), t.hidden_posts.load(Ordering::Relaxed)),
    ];
    Ok(BlocksSections {
        hosts: views(state, &hosts).await?,
        addresses: views(state, &addresses).await?,
        groups: groups(state, &all).await?,
        now,
        counts,
    })
}

/// The add and lift forms.
#[derive(Debug, Default, Deserialize)]
pub struct HostBanForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub pattern: String,
    pub accounts: Option<String>,
    pub connections: Option<String>,
    pub links: Option<String>,
    #[serde(default)]
    pub expires: String,
    #[serde(default)]
    pub note: String,
    /// Lift: the entry's id.
    pub id: Option<i64>,
    /// Lift a group: the banned account.
    #[serde(default)]
    pub did: String,
    pub confirm: Option<String>,
    pub typed: Option<String>,
    pub back: Option<String>,
    pub at: Option<String>,
}

fn ret(state: &AdminState, headers: &HeaderMap, back: Option<&str>, at: Option<&str>) -> Return {
    Return::new(state, headers, back, at, BANS)
}

/// A confirmation with its lines and its boxes.
#[derive(Template)]
#[template(path = "host_ban_confirm.html")]
pub struct HostBanConfirm {
    pub css: &'static str,
    pub nav: Option<Nav>,
    pub title: String,
    pub lines: Vec<String>,
    pub warnings: Vec<String>,
    pub undo: String,
    pub action: String,
    pub csrf: String,
    pub hidden: Vec<super::Hidden>,
    /// Boxes: name, label, checked.
    pub checks: Vec<(String, String, bool)>,
    pub typed: Option<String>,
    pub button: String,
    pub error: Option<String>,
    pub back: String,
    pub at: Option<String>,
}

impl HostBanConfirm {
    fn new(op: &Operator, back: &str, at: Option<&str>, title: &str, action: &str, button: &str) -> Self {
        Self {
            css: css(),
            nav: Some(Nav::at(op, back)),
            title: title.to_string(),
            lines: Vec::new(),
            warnings: Vec::new(),
            undo: String::new(),
            action: action.to_string(),
            csrf: op.csrf.clone(),
            hidden: Vec::new(),
            checks: Vec::new(),
            typed: None,
            button: button.to_string(),
            error: None,
            back: back.to_string(),
            at: crate::admin::menu::checked_at(at),
        }
    }

    /// The page, the first time or with a wrong typed word; `None` when
    /// confirmed.
    fn answer(mut self, confirm: Option<&str>, typed: Option<&str>) -> Option<Response> {
        if confirm != Some("yes") {
            return Some(render(StatusCode::OK, &self));
        }
        if let Some(word) = self.typed.clone()
            && !typed_matches(&word, typed)
        {
            self.error = Some(format!("Type {word} exactly to confirm."));
            return Some(render(StatusCode::BAD_REQUEST, &self));
        }
        None
    }
}

fn hidden(name: &str, value: &str) -> super::Hidden {
    super::hidden_field(name, value)
}

/// An expiry typed as a date: midnight UTC at its start, in the future.
fn read_expiry(raw: &str) -> Result<Option<DateTime<Utc>>, String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Ok(None);
    }
    let day = NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| "Give the expiry as a date (2027-01-31), or leave it empty.".to_string())?;
    let at = day.and_hms_opt(0, 0, 0).map(|t| t.and_utc()).ok_or_else(|| "That date cannot be used.".to_string())?;
    if at <= Utc::now() {
        return Err("The expiry must be in the future.".to_string());
    }
    Ok(Some(at))
}

/// How many stored accounts a host pattern covers now, counted within
/// three seconds; `None` when it took longer.
async fn known_now(state: &AdminState, pattern: &str) -> Option<i64> {
    let mut tx = state.pool.begin().await.ok()?;
    sqlx::query("SET LOCAL statement_timeout = '3s'").execute(&mut *tx).await.ok()?;
    sqlx::query_scalar(
        "SELECT count(DISTINCT a.id) FROM actors a JOIN dids d ON d.id = a.id \
         CROSS JOIN LATERAL (VALUES (ban_host_sql(a.pds_endpoint)), (ban_host_sql(a.handle)), \
           (CASE WHEN left(d.did, 8) = 'did:web:' THEN ban_host_sql(d.did) END)) r(h) \
         WHERE r.h IS NOT NULL AND CASE WHEN left($1, 2) = '*.' THEN (r.h = substr($1, 3) OR right(r.h, length($1) - 1) = substr($1, 2)) ELSE r.h = $1 END",
    )
    .bind(pattern)
    .fetch_one(&mut *tx)
    .await
    .ok()
}

/// `POST /admin/host-bans/add`: a server, domain or range banned, after a
/// typed confirmation. A bad pattern or a lock-out range stays on the page.
pub async fn add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<HostBanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref().or(Some(ADD)));
    let on = |v: &Option<String>| v.is_some();
    let switches = Switches { accounts: on(&form.accounts), connections: on(&form.connections), links: on(&form.links) };
    let typed = |pairs: &mut Vec<(String, String)>| {
        for (k, v) in [("accounts", &form.accounts), ("connections", &form.connections), ("links", &form.links)] {
            if v.is_some() {
                pairs.push((k.to_string(), "on".to_string()));
            }
        }
    };
    let refuse = |field: Option<&str>, text: &str| {
        let mut f = fields(&[("pattern", &form.pattern), ("note", &form.note), ("expires", &form.expires)]);
        typed(&mut f);
        let problems = field.map_or_else(|| problem(text), |n| problem_with(n, text));
        draft_back(&state, &op, &r, f, problems)
    };
    let target = match crate::host_bans::read_target(&form.pattern) {
        Ok(t) => t,
        Err(e) => return refuse(Some("pattern"), &e),
    };
    if !(switches.accounts || switches.connections || switches.links) {
        return refuse(None, "Choose at least one: accounts, connections or links.");
    }
    let address = matches!(target, Target::Address(_));
    if address && switches.links {
        return refuse(Some("links"), "Links are matched by server name only: untick links for an address or a range.");
    }
    if form.note.chars().count() > crate::admin_executor::commands::MAX_NOTE {
        return refuse(Some("note"), "The note is too long.");
    }
    let expires_at = match read_expiry(&form.expires) {
        Ok(t) => t,
        Err(e) => return refuse(Some("expires"), &e),
    };
    let pattern = crate::host_bans::canonical(&form.pattern).unwrap_or_default();
    let mut warnings: Vec<String> = Vec::new();
    if let Target::Address(net) = &target {
        let me = crate::host_bans::unmap(crate::admin::auth::request_ip(&state, &headers, peer));
        if switches.connections && net.contains(&me) {
            return refuse(Some("pattern"), "This would block you: the range holds the address you are using now.");
        }
        if switches.connections && net.contains(&crate::host_bans::unmap(state.trusted_proxy)) {
            return refuse(Some("pattern"), "This range holds http.trusted_proxy: every request would look blocked. Ban a narrower range.");
        }
        let (n, wide) = crate::host_bans::width(net);
        if wide {
            warnings.push(format!("It covers {n} addresses; shared networks such as mobile carriers and universities are inside ranges like this."));
        }
        let pds: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pds_host_addresses p, unnest(p.addrs) x WHERE x <<= $1::cidr)")
            .bind(net.to_string())
            .fetch_one(&state.pool)
            .await
            .unwrap_or(false);
        if pds && switches.connections {
            warnings.push("A known PDS's address is in this range: every request a PDS there proxies to Prism is refused too.".to_string());
        }
    }
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM host_bans WHERE pattern = $1 AND source_did IS NULL)").bind(&pattern).fetch_one(&state.pool).await.unwrap_or(false);
    if exists {
        return refuse(Some("pattern"), "Already banned; lift it first to change it.");
    }
    if switches.connections {
        let probe = crate::host_bans::BanSet::of(vec![Entry {
            id: 0,
            target: target.clone(),
            pattern: pattern.clone(),
            switches,
            note: String::new(),
            added_by: String::new(),
            added_at: Utc::now(),
            expires_at: None,
            source_did: None,
            matched_at: None,
        }]);
        let mut probe = probe;
        let current = state.host_bans.load();
        let addrs: HashMap<String, Vec<std::net::IpAddr>> = crate::host_bans::upkeep::services_of(&state.settings.running)
            .iter()
            .filter_map(|(_, u)| crate::host_bans::ban_host(u))
            .filter_map(|h| current.service_addrs(&h).map(|a| (h, a.to_vec())))
            .collect();
        probe = probe.with_service_addrs(addrs);
        let mut named: Vec<String> = Vec::new();
        for (name, url) in crate::host_bans::upkeep::services_of(&state.settings.running) {
            if probe.service_blocked(&url) && !named.contains(&name) {
                named.push(name);
            }
        }
        if !named.is_empty() {
            warnings.push(format!("This blocks {}, which Prism is set up to use.", named.join(", ")));
        }
    }
    let mut c = HostBanConfirm::new(&op, &back_to(&state, &headers, form.back.as_deref(), BANS), form.at.as_deref().or(Some(ADD)), "Ban a server", "/admin/host-bans/add", "Ban");
    if switches.accounts {
        let known = match &target {
            Target::Host(p) => known_now(&state, &p.text()).await.map_or_else(|| "counted once it is added".to_string(), |n| format!("{n} known now")),
            Target::Address(_) => "counted once their servers' addresses are looked up".to_string(),
        };
        c.lines.push(match &target {
            Target::Host(_) => format!("Bans every account on servers matching {pattern}, or whose handle is under it ({known})."),
            Target::Address(_) => format!("Bans every account whose server's address is in {pattern} ({known})."),
        });
    }
    if switches.connections {
        c.lines.push(match &target {
            Target::Host(_) => "Stops every connection to them, and drops relay events that came through them.".to_string(),
            Target::Address(_) => "Stops every connection to these addresses, and refuses requests coming from them.".to_string(),
        });
    }
    if switches.links {
        c.lines.push("Hides posts linking to them.".to_string());
    }
    if switches.connections && matches!(target, Target::Host(_)) {
        c.lines.push("Handles under it cannot be checked over HTTPS while it stands; the account rule uses the handle an account claims, so this unbans nobody.".to_string());
    }
    if let Some(at) = expires_at {
        c.lines.push(format!("It ends on its own on {}.", at.format("%Y-%m-%d")));
    }
    c.warnings = warnings;
    c.undo = "Nothing is deleted; lifting the ban brings it all back.".to_string();
    c.hidden = vec![hidden("pattern", &pattern), hidden("expires", &form.expires), hidden("note", &form.note)];
    for (k, v) in [("accounts", switches.accounts), ("connections", switches.connections), ("links", switches.links)] {
        if v {
            c.hidden.push(hidden(k, "on"));
        }
    }
    c.typed = Some(pattern.clone());
    if let Some(response) = c.answer(form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    let cmd = AdminCommand::HostBanAdd { pattern, accounts: switches.accounts, connections: switches.connections, links: switches.links, expires_at, note: form.note.trim().to_string() };
    enqueue_back(&state, &op, &cmd, r).await
}

/// `POST /admin/host-bans/remove`: one entry lifted, after a confirmation.
pub async fn remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<HostBanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref());
    let entry = match form.id {
        Some(id) => crate::host_bans::store::entry_by_id(&state.pool, id).await,
        None => Ok(None),
    };
    let entry = match entry {
        Ok(Some(e)) if e.source_did.is_none() => e,
        Ok(_) => return draft_back(&state, &op, &r, Vec::new(), problem("That ban is not there any more; reload the page.")),
        Err(e) => return super::internal_error(&state, &e),
    };
    let mut c = HostBanConfirm::new(&op, &back_to(&state, &headers, form.back.as_deref(), BANS), form.at.as_deref(), "Lift a ban", "/admin/host-bans/remove", "Lift");
    c.lines.push(format!("Lifts the ban on {} ({}). It goes from both the Bans and the Blocks pages.", entry.pattern, entry.switches.words()));
    if entry.switches.accounts {
        c.lines.push("Accounts it alone covered are shown again, and what they posted meanwhile is fetched again.".to_string());
    }
    c.undo = "Adding it again bans the same again.".to_string();
    c.hidden = vec![hidden("id", &entry.id.to_string())];
    if let Some(response) = c.answer(form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::HostBanRemove { id: entry.id, expired: false }, r).await
}

/// `POST /admin/host-bans/remove-group`: an account ban's address blocks
/// lifted, after a confirmation.
pub async fn remove_group(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<HostBanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref());
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &r, Vec::new(), problem("That row is not an account's; reload the page."));
    }
    let mut c = HostBanConfirm::new(&op, &back_to(&state, &headers, form.back.as_deref(), BANS), form.at.as_deref(), "Lift address blocks", "/admin/host-bans/remove-group", "Lift");
    c.lines.push("Lifts every address block made from this account's ban. The account ban itself stays.".to_string());
    c.undo = "Requests from those addresses are answered again at once.".to_string();
    c.hidden = vec![hidden("did", &did)];
    if let Some(response) = c.answer(form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::AccountBanAddressesRemove { did }, r).await
}

/// The account ban forms.
#[derive(Debug, Default, Deserialize)]
pub struct AccountBanForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub input: String,
    #[serde(default)]
    pub did: String,
    pub addresses: Option<String>,
    pub source: Option<String>,
    pub confirm: Option<String>,
    pub typed: Option<String>,
    pub back: Option<String>,
    pub at: Option<String>,
}

/// `POST /admin/account-bans/add`: an operator `!takedown` of an account,
/// as the Labels page adds it (to the label service when one is set), and
/// with the box ticked, the addresses it called from blocked for a while.
pub async fn account_add(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<AccountBanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref().or(Some(ACCOUNTS)));
    let refuse = |text: &str| {
        let mut f = fields(&[("input", &form.input)]);
        if form.addresses.is_some() {
            f.push(("addresses".to_string(), "on".to_string()));
        }
        draft_back(&state, &op, &r, f, problem_with("input", text))
    };
    let did = if proto_blue::syntax::Did::is_valid(form.did.trim()) {
        form.did.trim().to_string()
    } else {
        match super::members::account(&state, &form.input).await {
            Ok(did) => did,
            Err(text) => return refuse(&text),
        }
    };
    let word = match typed_word(&state, &did).await {
        Ok(w) => w,
        Err(e) => return super::internal_error(&state, &e),
    };
    let settings = &state.settings.running.host_bans;
    let days = settings.ban_address_days;
    let mut c = HostBanConfirm::new(&op, &back_to(&state, &headers, form.back.as_deref(), BANS), form.at.as_deref().or(Some(ACCOUNTS)), "Ban an account", "/admin/account-bans/add", "Ban");
    c.lines.push(match super::labels::label_service(&state) {
        Some(ls) => format!("Prism asks {} to take down the account {did}. When the service's label arrives, Prism hides it and all of its posts everywhere it answers apps.", ls.name),
        None => format!("Prism treats the account {did} and all of its posts as if they did not exist, everywhere it answers apps. Nothing is deleted."),
    });
    if form.addresses.is_some() {
        let found = match crate::host_bans::addresses::remembered(&state.pool, &did, settings).await {
            Ok(f) => f,
            Err(e) => return super::internal_error(&state, &e),
        };
        let proxy = crate::host_bans::unmap(state.trusted_proxy);
        let n = found.usable.iter().filter(|n| !n.contains(&proxy)).count();
        c.lines.push(format!("Also blocks the {n} address{} this account called Prism from directly in the last {} days, for {days} days.", if n == 1 { "" } else { "es" }, settings.address_retention_days));
        if found.shared > 0 {
            c.lines.push(format!("{} shared address{} left out.", found.shared, if found.shared == 1 { " is" } else { "es are" }));
        }
        c.warnings.push(format!("Mobile carriers and universities share addresses; a block can stop other people too. It ends on its own after {days} days."));
        c.hidden.push(hidden("addresses", "on"));
    }
    c.undo = "Lifting the ban brings the account back.".to_string();
    c.hidden.push(hidden("did", &did));
    c.typed = Some(word);
    if let Some(response) = c.answer(form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    let label = AdminCommand::LabelAdd { subject: did.clone(), val: "!takedown".to_string() };
    if form.addresses.is_none() {
        return enqueue_back(&state, &op, &label, r).await;
    }
    if let Err(response) = enqueue_wait(&state, &op, &label).await {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::AccountBanAddresses { did, days }, r).await
}

/// `POST /admin/account-bans/remove`: an account ban lifted, and with the
/// box ticked (as it is at first), its address blocks.
pub async fn account_remove(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<AccountBanForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref().or(Some(ACCOUNTS)));
    let did = form.did.trim().to_string();
    if !proto_blue::syntax::Did::is_valid(&did) {
        return draft_back(&state, &op, &r, Vec::new(), problem("That row is not an account's; reload the page."));
    }
    let word = match typed_word(&state, &did).await {
        Ok(w) => w,
        Err(e) => return super::internal_error(&state, &e),
    };
    let blocks: i64 = match sqlx::query_scalar("SELECT count(*) FROM host_bans WHERE source_did = $1").bind(&did).fetch_one(&state.pool).await {
        Ok(n) => n,
        Err(e) => return super::internal_error(&state, &e),
    };
    let source = match (form.source.as_deref(), super::labels::label_service(&state)) {
        (Some("service"), Some(_)) => Some("service"),
        (_, Some(_)) => Some("own"),
        (_, None) => None,
    };
    let mut c = HostBanConfirm::new(&op, &back_to(&state, &headers, form.back.as_deref(), BANS), form.at.as_deref().or(Some(ACCOUNTS)), "Lift an account ban", "/admin/account-bans/remove", "Lift");
    c.lines.push(format!("Lifts the takedown of the account {did}."));
    if blocks > 0 {
        let first = form.confirm.as_deref() != Some("yes");
        c.checks.push(("addresses".to_string(), format!("Also lift the {blocks} address block{} from this ban", if blocks == 1 { "" } else { "s" }), first || form.addresses.is_some()));
    }
    c.undo = "Apps see the account again at once.".to_string();
    c.hidden = vec![hidden("did", &did)];
    if let Some(s) = source {
        c.hidden.push(hidden("source", s));
    }
    c.typed = Some(word);
    if let Some(response) = c.answer(form.confirm.as_deref(), form.typed.as_deref()) {
        return response;
    }
    let label = AdminCommand::LabelRemove { subject: did.clone(), val: "!takedown".to_string(), source: source.map(str::to_string) };
    if blocks == 0 || form.addresses.is_none() {
        return enqueue_back(&state, &op, &label, r).await;
    }
    if let Err(response) = enqueue_wait(&state, &op, &label).await {
        return response;
    }
    enqueue_back(&state, &op, &AdminCommand::AccountBanAddressesRemove { did }, r).await
}

/// The dismiss form.
#[derive(Debug, Default, Deserialize)]
pub struct DismissForm {
    #[serde(default)]
    pub csrf: String,
    #[serde(default)]
    pub did: String,
    #[serde(default)]
    pub banned: String,
    pub back: Option<String>,
    pub at: Option<String>,
}

/// `POST /admin/returning/dismiss`: a flag set aside.
pub async fn dismiss(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Form(form): Form<DismissForm>) -> Response {
    let op = match require(&state, &headers, peer, Need::Change, Some(&form.csrf)).await {
        Ok(op) => op,
        Err(response) => return response,
    };
    let r = ret(&state, &headers, form.back.as_deref(), form.at.as_deref().or(Some(RETURNING)));
    let done = sqlx::query("UPDATE returning_accounts SET dismissed_at = now() WHERE did_id = (SELECT id FROM dids WHERE did = $1) AND banned_did = $2 AND dismissed_at IS NULL")
        .bind(form.did.trim())
        .bind(form.banned.trim())
        .execute(&state.pool)
        .await;
    match done {
        Ok(_) => {
            tracing::info!(event = "returning_account_dismissed", by = %op.did, "a possible returning account was dismissed");
            super::nothing_back(&state, &op, &r, "Dismissed.")
        }
        Err(e) => super::internal_error(&state, &e),
    }
}
