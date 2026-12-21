//! The mutating admin commands (design-v2 §3.3) and their handlers.
//!
//! A command is stored in `admin_commands` as `(command, args jsonb)`; the
//! CLI writes it ([`AdminCommand::to_row`]) and `serve`'s executor parses and
//! runs it ([`Handlers::execute`]) through the same code paths and locks as
//! the rest of `serve`.

use std::path::PathBuf;
use std::sync::Arc;

use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::admin::operators::{self, OperatorIdentity};
pub use crate::admin::operators::Actor;
use crate::admin::settings::live::is_live;
pub use crate::admin::settings::store::Change;
use crate::admin::settings::{LiveSettings, LiveValues, RestartHandle, store};
use crate::config::{EnvConfig, Float};

use crate::aggregations::membership::{self, AddOutcome, Denial, add_member, is_denied};
use crate::aggregations::purge::{PurgeError, RemovalContext};
use crate::aggregations::{MarkerGuard, MarkerOutcome, PurgeKind, Purger, Rebuild, ScopeState};
use crate::db::locks::{lock_did_exclusive, uri_author};
use crate::farsight::Farsight;
use crate::firehose::backfill::BackfillSource;
use crate::firehose::gap::{self, GapCause};
use crate::firehose::index_request::{IndexError, index_record};
use crate::firehose::jobs::{self, Depth};
use crate::firehose::writer::Writer;
use crate::indexing::{PublicIndexing, ScopeValue};
use crate::private_tier::PrivateTier;
use crate::subscriptions::references::{Budget, drop_member};
use crate::subscriptions::{jobs as list_sync, triggers};

/// Prism's own label values: `label add` takes these, and any value a
/// moderation service's kept definitions list.
pub const LABEL_VALUES: [&str; 6] = ["!takedown", "!hide", "porn", "sexual", "nudity", "graphic-media"];

/// One mutating command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminCommand {
    MemberAdd { did: String },
    /// `member remove <did> [--not-sanction]`: `not_sanction` records the
    /// removal as no sanction against the member's inviter. Rows queued
    /// before it existed parse as `false`.
    MemberRemove { did: String, not_sanction: bool },
    /// `member deny <did> [--reason]` (membership design §5.2).
    MemberDeny { did: String, reason: Option<String> },
    /// `member allow <did>` (membership design §5.3).
    MemberAllow { did: String },
    LabelAdd { subject: String, val: String },
    /// `source` is the page's row: `own` (this Prism's label) or `service`
    /// (the label service's); the CLI gives none and does both.
    LabelRemove { subject: String, val: String, source: Option<String> },
    /// `label service check`: whether the label service takes Prism's
    /// requests.
    LabelServiceCheck,
    ScopeRebuild { dry_run: bool },
    Backfill { did: String, depth: Option<Depth> },
    /// `resync --private-and-members`.
    Resync,
    DeadletterReplay { id: String },
    DeadletterDrop { id: String },
    /// `deadletter sweep [--dry-run]` (actionable-warnings design §6.6):
    /// remove the listed whole-entry dead letters the firehose would now
    /// drop.
    DeadletterSweep { dry_run: bool },
    /// `farsight status`: Farsight's own report, in brief.
    FarsightStatus,
    /// `farsight prime <did> [--force]`: ask Farsight to read a repository.
    FarsightPrime { did: String, force: bool },
    /// `farsight forget <viewer-did>`: drop one viewer's remembered blocks.
    FarsightForget { did: String },
    /// `music remove-song`: one member's song shared no more (Horizon Amp).
    MusicRemoveSong { did: String, song: String },
    /// `music sharing`: one member's sharing turned off, or on again.
    MusicSharing { did: String, off: bool },
    /// `music grant`: one account put on the Amp list.
    MusicGrant { did: String },
    /// `music revoke`: one account taken off the Amp list.
    MusicRevoke { did: String },
    /// `raised-limits add`: one account put on the raised request limits
    /// list (`rate_limits.raised`).
    RaisedLimitsAdd { did: String },
    /// `raised-limits remove`: one account taken off it.
    RaisedLimitsRemove { did: String },
    /// `umbrae ban`: one account may no longer use Umbrae here.
    UmbraeBan { did: String },
    /// `umbrae unban`: its ban lifted.
    UmbraeUnban { did: String },
    /// `lists sync <list-uri>`: sync a subscribed list's owner now.
    ListsSync { uri: String },
    /// `lists purge <did>`: delete the DID's list mutes and the list
    /// records it authored.
    ListsPurge { did: String },
    /// `indexing public-scope <kryphocron_only|community>`: the public-indexing
    /// switch (public-indexing design §3.4).
    IndexingPublicScope { value: ScopeValue },
    /// `indexing status`: the switch's row, mode, phase and progress.
    IndexingStatus,
    /// `indexing full-trial start`: full indexing for a bounded time, with
    /// a record of what it added; unset bounds take `[full_trial]`'s.
    FullTrialStart { hours: Option<Float>, max_added_gb: Option<Float>, end_below_free_percent: Option<u32>, history: bool, end_on_lag: Option<bool>, trim_margin_minutes: Option<u32> },
    /// `indexing full-trial end`: end a running trial now.
    FullTrialEnd,
    /// `indexing full-trial keep`: keep full for real; the record goes.
    FullTrialKeep,
    /// `indexing full-trial bounds`: change a running trial's bounds.
    FullTrialBounds { hours: Option<Float>, max_added_gb: Option<Float>, end_below_free_percent: Option<u32> },
    /// `indexing full-trial check`: run a failed trial's check again.
    FullTrialCheck,
    /// `indexing full-trial dismiss`: drop a failed trial's record.
    FullTrialDismiss,
    /// `indexing full-trial status`: the trial and the last result.
    FullTrialStatus,
    /// `indexing full-complete --incomplete [group]`: mark a group (or
    /// every one) Complete by hand; the accounts not crawled stay on today's
    /// sources.
    FullComplete { group: Option<String> },
    /// `firehose forget-cap <label>`: forget a relay's remembered
    /// capability, so a downgraded unfiltered relay reader counts as whole
    /// again.
    FirehoseForgetCap { label: String },
    /// `operator add <handle-or-did> [--note]` (admin-ui design §5.7): the
    /// account is resolved afresh here. With `add_host` (the CLI), its
    /// exact host is allowed unless a pattern covers it; without (the UI),
    /// a host the list does not allow fails the command.
    OperatorAdd { input: String, note: Option<String>, add_host: bool },
    /// `operator remove <did>`: never the last operator.
    OperatorRemove { did: String },
    /// `operator host add <pattern>`.
    OperatorHostAdd { pattern: String },
    /// `operator host remove <pattern>`: refused when no operator's last
    /// known host would stay allowed.
    OperatorHostRemove { pattern: String },
    /// `settings set` (admin-ui design §8.3): one group's changes, or one
    /// from the CLI, applied together or not at all.
    SettingsSet { changes: Vec<Change> },
    /// `restart` (admin-ui design §8.5): settled `done`, then `serve` shuts
    /// down as at SIGTERM and exits for its supervisor to start it again.
    Restart,
    /// `refract check <did>` (refract design §9): due now, or a candidate.
    RefractCheck { did: String },
    /// `refract end <did> [--reason]`: `restored` or `grace` → `ending`.
    RefractEnd { did: String, reason: Option<String> },
    /// `refract keep <scope>` / `unkeep <scope>` (§4.6): hold a pending end,
    /// or restart its clock.
    RefractKeep { scope: String, keep: bool },
    /// `invites disable <did>` / `enable <did>`: a member's inviting off,
    /// or on again (member or not).
    InvitesSet { did: String, off: bool },
    /// `invites invalidate <did> [--code]`: one unused code, or all.
    InvitesInvalidate { did: String, code: Option<String> },
    /// `invites grant <did> <count>`: bonus invites.
    InvitesGrant { did: String, count: u32 },
    /// `invites disable-branch <did> [--codes]`: inviting off for the
    /// member and everyone below them now; with `codes`, their unused codes
    /// invalidated too.
    InvitesDisableBranch { did: String, codes: bool },
    /// `host ban add`: a host, domain or address range banned here, with
    /// its switches.
    HostBanAdd { pattern: String, accounts: bool, connections: bool, links: bool, expires_at: Option<chrono::DateTime<chrono::Utc>>, note: String },
    /// `host ban remove`: one entry lifted; `expired` when the sweeper
    /// lifts it at its expiry.
    HostBanRemove { id: i64, expired: bool },
    /// `account ban addresses`: the addresses a banned account called from
    /// directly, blocked for `days`.
    AccountBanAddresses { did: String, days: u32 },
    /// `account ban addresses remove`: those blocks lifted.
    AccountBanAddressesRemove { did: String },
}

/// The most bonus invites one grant gives.
pub const MAX_GRANT: u32 = 1000;

/// The longest operator note accepted.
pub const MAX_NOTE: usize = 300;

/// A command that cannot be parsed or is invalid.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid admin command: {0}")]
pub struct InvalidCommand(pub String);

fn is_did(s: &str) -> bool {
    proto_blue::syntax::Did::is_valid(s)
}

fn is_stream_id(s: &str) -> bool {
    s.split_once('-')
        .is_some_and(|(a, b)| !a.is_empty() && !b.is_empty() && a.bytes().chain(b.bytes()).all(|c| c.is_ascii_digit()))
}

impl AdminCommand {
    /// The stored `(command, args)`.
    #[must_use]
    pub fn to_row(&self) -> (&'static str, Value) {
        match self {
            Self::MemberAdd { did } => ("member add", json!({ "did": did })),
            Self::MemberRemove { did, not_sanction } => ("member remove", json!({ "did": did, "not_sanction": not_sanction })),
            Self::MemberDeny { did, reason } => ("member deny", json!({ "did": did, "reason": reason })),
            Self::MemberAllow { did } => ("member allow", json!({ "did": did })),
            Self::LabelAdd { subject, val } => ("label add", json!({ "subject": subject, "val": val })),
            Self::LabelRemove { subject, val, source } => match source {
                Some(source) => ("label remove", json!({ "subject": subject, "val": val, "source": source })),
                None => ("label remove", json!({ "subject": subject, "val": val })),
            },
            Self::LabelServiceCheck => ("label service check", json!({})),
            Self::ScopeRebuild { dry_run } => ("scope rebuild", json!({ "dry_run": dry_run })),
            Self::Backfill { did, depth } => ("backfill", json!({ "did": did, "depth": depth.map(Depth::as_str) })),
            Self::Resync => ("resync", json!({ "private_and_members": true })),
            Self::DeadletterReplay { id } => ("deadletter replay", json!({ "id": id })),
            Self::DeadletterDrop { id } => ("deadletter drop", json!({ "id": id })),
            Self::DeadletterSweep { dry_run } => ("deadletter sweep", json!({ "dry_run": dry_run })),
            Self::FarsightStatus => ("farsight status", json!({})),
            Self::FarsightPrime { did, force } => ("farsight prime", json!({ "did": did, "force": force })),
            Self::FarsightForget { did } => ("farsight forget", json!({ "did": did })),
            Self::MusicRemoveSong { did, song } => ("music remove-song", json!({ "did": did, "song": song })),
            Self::MusicSharing { did, off } => ("music sharing", json!({ "did": did, "off": off })),
            Self::MusicGrant { did } => ("music grant", json!({ "did": did })),
            Self::MusicRevoke { did } => ("music revoke", json!({ "did": did })),
            Self::RaisedLimitsAdd { did } => ("raised-limits add", json!({ "did": did })),
            Self::RaisedLimitsRemove { did } => ("raised-limits remove", json!({ "did": did })),
            Self::UmbraeBan { did } => ("umbrae ban", json!({ "did": did })),
            Self::UmbraeUnban { did } => ("umbrae unban", json!({ "did": did })),
            Self::ListsSync { uri } => ("lists sync", json!({ "uri": uri })),
            Self::ListsPurge { did } => ("lists purge", json!({ "did": did })),
            Self::IndexingPublicScope { value } => ("indexing public-scope", json!({ "value": value.as_str() })),
            Self::IndexingStatus => ("indexing status", json!({})),
            Self::FullTrialStart { hours, max_added_gb, end_below_free_percent, history, end_on_lag, trim_margin_minutes } => (
                "indexing full-trial start",
                json!({ "hours": hours.map(|h| h.0), "max_added_gb": max_added_gb.map(|g| g.0), "end_below_free_percent": end_below_free_percent, "history": history, "end_on_lag": end_on_lag, "trim_margin_minutes": trim_margin_minutes }),
            ),
            Self::FullTrialEnd => ("indexing full-trial end", json!({})),
            Self::FullTrialKeep => ("indexing full-trial keep", json!({})),
            Self::FullTrialBounds { hours, max_added_gb, end_below_free_percent } => (
                "indexing full-trial bounds",
                json!({ "hours": hours.map(|h| h.0), "max_added_gb": max_added_gb.map(|g| g.0), "end_below_free_percent": end_below_free_percent }),
            ),
            Self::FullTrialCheck => ("indexing full-trial check", json!({})),
            Self::FullTrialDismiss => ("indexing full-trial dismiss", json!({})),
            Self::FullTrialStatus => ("indexing full-trial status", json!({})),
            Self::FullComplete { group } => ("indexing full-complete", json!({ "group": group })),
            Self::FirehoseForgetCap { label } => ("firehose forget-cap", json!({ "label": label })),
            Self::OperatorAdd { input, note, add_host } => {
                ("operator add", json!({ "input": input, "note": note, "add_host": add_host }))
            }
            Self::OperatorRemove { did } => ("operator remove", json!({ "did": did })),
            Self::OperatorHostAdd { pattern } => ("operator host add", json!({ "pattern": pattern })),
            Self::OperatorHostRemove { pattern } => ("operator host remove", json!({ "pattern": pattern })),
            Self::SettingsSet { changes } => {
                let changes: Vec<Value> = changes
                    .iter()
                    .map(|c| match &c.value {
                        Some(v) => json!({ "key": c.key, "value": v, "base_version": c.base_version }),
                        None => json!({ "key": c.key, "reset": true, "base_version": c.base_version }),
                    })
                    .collect();
                ("settings set", json!({ "changes": changes }))
            }
            Self::Restart => ("restart", json!({})),
            Self::RefractCheck { did } => ("refract check", json!({ "did": did })),
            Self::RefractEnd { did, reason } => ("refract end", json!({ "did": did, "reason": reason })),
            Self::RefractKeep { scope, keep } => ("refract keep", json!({ "scope": scope, "keep": keep })),
            Self::InvitesSet { did, off: true } => ("invites disable", json!({ "did": did })),
            Self::InvitesSet { did, off: false } => ("invites enable", json!({ "did": did })),
            Self::InvitesInvalidate { did, code } => ("invites invalidate", json!({ "did": did, "code": code })),
            Self::InvitesGrant { did, count } => ("invites grant", json!({ "did": did, "count": count })),
            Self::InvitesDisableBranch { did, codes } => ("invites disable-branch", json!({ "did": did, "codes": codes })),
            Self::HostBanAdd { pattern, accounts, connections, links, expires_at, note } => (
                "host ban add",
                json!({ "pattern": pattern, "accounts": accounts, "connections": connections, "links": links, "expires_at": expires_at.map(|t| t.to_rfc3339()), "note": note }),
            ),
            Self::HostBanRemove { id, expired } => ("host ban remove", json!({ "id": id, "expired": expired })),
            Self::AccountBanAddresses { did, days } => ("account ban addresses", json!({ "did": did, "days": days })),
            Self::AccountBanAddressesRemove { did } => ("account ban addresses remove", json!({ "did": did })),
        }
    }

    /// Parse and validate a stored row.
    ///
    /// # Errors
    ///
    /// [`InvalidCommand`] for an unknown command or invalid arguments.
    pub fn parse(command: &str, args: &Value) -> Result<Self, InvalidCommand> {
        let s = |k: &str| {
            args.get(k)
                .and_then(Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| InvalidCommand(format!("{command}: missing {k}")))
        };
        let did = || {
            let d = s("did")?;
            if is_did(&d) { Ok(d) } else { Err(InvalidCommand(format!("{command}: invalid did {d:?}"))) }
        };
        let label = || -> Result<(String, String), InvalidCommand> {
            let subject = s("subject")?;
            // Prism's own labels are served publicly by URI prefix: a hidden
            // post (either URI form) is labelled by the moderation service,
            // never here.
            if umbrae_core::uri::is_space_uri(&subject) {
                return Err(InvalidCommand(format!("{command}: Umbrae posts are labelled by the moderation service")));
            }
            if !(is_did(&subject) || uri_author(&subject).is_some_and(is_did)) {
                return Err(InvalidCommand(format!("{command}: subject must be a DID or an at-uri")));
            }
            let val = s("val")?;
            if !crate::moderation::profiles::valid_label_value(&val) {
                return Err(InvalidCommand(format!("{command}: {val:?} is not a label value (lowercase letters and hyphens, at most 128 bytes, with an optional leading !)")));
            }
            Ok((subject, val))
        };
        let id = || {
            let id = s("id")?;
            if is_stream_id(&id) { Ok(id) } else { Err(InvalidCommand(format!("{command}: invalid id {id:?}"))) }
        };
        Ok(match command {
            "member add" => Self::MemberAdd { did: did()? },
            "member remove" => Self::MemberRemove { did: did()?, not_sanction: args.get("not_sanction").and_then(Value::as_bool).unwrap_or(false) },
            "member deny" => Self::MemberDeny {
                did: did()?,
                reason: match args.get("reason") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(r)) => Some(r.clone()),
                    Some(_) => return Err(InvalidCommand(format!("{command}: reason must be a string"))),
                },
            },
            "member allow" => Self::MemberAllow { did: did()? },
            "label add" => {
                let (subject, val) = label()?;
                Self::LabelAdd { subject, val }
            }
            "label remove" => {
                let (subject, val) = label()?;
                let source = match args.get("source") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) if s == "own" || s == "service" => Some(s.clone()),
                    Some(_) => return Err(InvalidCommand(format!("{command}: source must be own or service"))),
                };
                Self::LabelRemove { subject, val, source }
            }
            "label service check" => Self::LabelServiceCheck,
            "scope rebuild" => Self::ScopeRebuild {
                dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(false),
            },
            "backfill" => {
                let depth = match args.get("depth").and_then(Value::as_str) {
                    None => None,
                    Some(d) => Some(Depth::parse(d).ok_or_else(|| InvalidCommand(format!("backfill: unknown depth {d:?}")))?),
                };
                Self::Backfill { did: did()?, depth }
            }
            "resync" => Self::Resync,
            "deadletter replay" => Self::DeadletterReplay { id: id()? },
            "deadletter drop" => Self::DeadletterDrop { id: id()? },
            "deadletter sweep" => Self::DeadletterSweep {
                dry_run: args.get("dry_run").and_then(Value::as_bool).unwrap_or(false),
            },
            "farsight status" => Self::FarsightStatus,
            "farsight prime" => Self::FarsightPrime {
                did: did()?,
                force: args.get("force").and_then(Value::as_bool).unwrap_or(false),
            },
            "farsight forget" => Self::FarsightForget { did: did()? },
            "music remove-song" => {
                let song = s("song")?;
                if song.is_empty() || song.chars().count() > crate::xrpc::handlers::music::MAX_FIELD {
                    return Err(InvalidCommand(format!("{command}: song must be a song id")));
                }
                Self::MusicRemoveSong { did: did()?, song }
            }
            "music sharing" => Self::MusicSharing {
                did: did()?,
                off: args.get("off").and_then(Value::as_bool).ok_or_else(|| InvalidCommand(format!("{command}: off must be true or false")))?,
            },
            "music grant" => Self::MusicGrant { did: did()? },
            "music revoke" => Self::MusicRevoke { did: did()? },
            "raised-limits add" => Self::RaisedLimitsAdd { did: did()? },
            "raised-limits remove" => Self::RaisedLimitsRemove { did: did()? },
            "umbrae ban" => Self::UmbraeBan { did: did()? },
            "umbrae unban" => Self::UmbraeUnban { did: did()? },
            "lists sync" => {
                let uri = s("uri")?;
                let is_list = uri_author(&uri).is_some_and(is_did) && uri.split('/').nth(3) == Some("app.bsky.graph.list");
                if !is_list {
                    return Err(InvalidCommand(format!("{command}: {uri:?} is not a list's at-uri")));
                }
                Self::ListsSync { uri }
            }
            "lists purge" => Self::ListsPurge { did: did()? },
            "indexing public-scope" => {
                let value = s("value")?;
                Self::IndexingPublicScope {
                    value: ScopeValue::parse(&value)
                        .ok_or_else(|| InvalidCommand(format!("{command}: {value:?} is not kryphocron_only or community")))?,
                }
            }
            "indexing status" => Self::IndexingStatus,
            "indexing full-trial start" | "indexing full-trial bounds" => {
                let n = |k: &str| -> Result<Option<u32>, InvalidCommand> {
                    match args.get(k) {
                        None | Some(Value::Null) => Ok(None),
                        Some(v) => v.as_u64().and_then(|n| u32::try_from(n).ok()).map(Some).ok_or_else(|| InvalidCommand(format!("{command}: {k} must be a whole number"))),
                    }
                };
                let f = |k: &str| -> Result<Option<Float>, InvalidCommand> {
                    match args.get(k) {
                        None | Some(Value::Null) => Ok(None),
                        Some(v) => v.as_f64().filter(|x| x.is_finite() && *x >= 0.0).map(|x| Some(Float(x))).ok_or_else(|| InvalidCommand(format!("{command}: {k} must be a number of at least 0"))),
                    }
                };
                let (hours, max_added_gb, end_below_free_percent) = (f("hours")?, f("max_added_gb")?, n("end_below_free_percent")?);
                if hours.is_some_and(|h| h.0 <= 0.0) {
                    return Err(InvalidCommand(format!("{command}: hours must be more than 0")));
                }
                if end_below_free_percent.is_some_and(|p| p > 100) {
                    return Err(InvalidCommand(format!("{command}: end_below_free_percent is a share of 0 to 100")));
                }
                let trim_margin_minutes = n("trim_margin_minutes")?;
                if trim_margin_minutes == Some(0) {
                    return Err(InvalidCommand(format!("{command}: trim_margin_minutes must be more than 0")));
                }
                if command == "indexing full-trial start" {
                    Self::FullTrialStart {
                        hours,
                        max_added_gb,
                        end_below_free_percent,
                        history: args.get("history").and_then(Value::as_bool).unwrap_or(false),
                        end_on_lag: args.get("end_on_lag").and_then(Value::as_bool),
                        trim_margin_minutes,
                    }
                } else {
                    Self::FullTrialBounds { hours, max_added_gb, end_below_free_percent }
                }
            }
            "indexing full-trial end" => Self::FullTrialEnd,
            "indexing full-trial keep" => Self::FullTrialKeep,
            "indexing full-trial check" => Self::FullTrialCheck,
            "indexing full-trial dismiss" => Self::FullTrialDismiss,
            "indexing full-trial status" => Self::FullTrialStatus,
            "indexing full-complete" => match args.get("group") {
                None | Some(Value::Null) => Self::FullComplete { group: None },
                Some(Value::String(g)) if crate::config::FullGroup::parse(g).is_some() => Self::FullComplete { group: Some(g.clone()) },
                Some(_) => return Err(InvalidCommand(format!("{command}: group must be a record group of full indexing"))),
            },
            "firehose forget-cap" => match args.get("label").and_then(Value::as_str) {
                Some(l) if !l.is_empty() && l.len() <= 200 && !l.chars().any(char::is_whitespace) => Self::FirehoseForgetCap { label: l.to_string() },
                _ => return Err(InvalidCommand(format!("{command}: label must be a relay label"))),
            },
            "operator add" => {
                let input = s("input")?;
                if !(is_did(&input) || (proto_blue::syntax::Handle::is_valid(&input) && input == input.to_ascii_lowercase())) {
                    return Err(InvalidCommand(format!("{command}: {input:?} is not a DID or a lowercase handle")));
                }
                let note = match args.get("note") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(n)) if n.chars().count() <= MAX_NOTE => Some(n.clone()),
                    Some(_) => return Err(InvalidCommand(format!("{command}: note must be text of at most {MAX_NOTE} characters"))),
                };
                Self::OperatorAdd {
                    input,
                    note,
                    add_host: args.get("add_host").and_then(Value::as_bool).unwrap_or(false),
                }
            }
            "operator remove" => Self::OperatorRemove { did: did()? },
            "operator host add" | "operator host remove" => {
                let pattern = s("pattern")?;
                if crate::admin::operators::parse_pattern(&pattern).as_deref() != Ok(pattern.as_str()) {
                    return Err(InvalidCommand(format!("{command}: {pattern:?} is not a lowercase host or *.host pattern")));
                }
                if command == "operator host add" { Self::OperatorHostAdd { pattern } } else { Self::OperatorHostRemove { pattern } }
            }
            "settings set" => Self::SettingsSet { changes: parse_changes(command, args)? },
            "restart" => Self::Restart,
            "refract check" => Self::RefractCheck { did: did()? },
            "refract end" => Self::RefractEnd {
                did: did()?,
                reason: match args.get("reason") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(r)) if !r.is_empty() && r.chars().count() <= MAX_NOTE => Some(r.clone()),
                    Some(_) => return Err(InvalidCommand(format!("{command}: reason must be text of 1 to {MAX_NOTE} characters"))),
                },
            },
            "refract keep" => {
                let scope = s("scope")?;
                let valid = scope == "feature"
                    || scope.strip_prefix("entry:").is_some_and(|h| !h.is_empty() && h.bytes().all(|b| b.is_ascii_hexdigit()));
                if !valid {
                    return Err(InvalidCommand(format!("{command}: {scope:?} is not feature or entry:<hash>")));
                }
                Self::RefractKeep { scope, keep: args.get("keep").and_then(Value::as_bool).unwrap_or(true) }
            }
            // An automatic pull is written finished; it parses as a disable.
            "invites disable" => Self::InvitesSet { did: did()?, off: true },
            "invites enable" => Self::InvitesSet { did: did()?, off: false },
            "invites invalidate" => Self::InvitesInvalidate {
                did: did()?,
                code: match args.get("code") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(c)) => Some(
                        crate::invites::code::normalize(c).ok_or_else(|| InvalidCommand(format!("{command}: {c:?} is not an invite code")))?,
                    ),
                    Some(_) => return Err(InvalidCommand(format!("{command}: code must be a string"))),
                },
            },
            "invites grant" => Self::InvitesGrant {
                did: did()?,
                count: args
                    .get("count")
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|n| (1..=MAX_GRANT).contains(n))
                    .ok_or_else(|| InvalidCommand(format!("{command}: count must be 1 to {MAX_GRANT}")))?,
            },
            "invites disable-branch" => Self::InvitesDisableBranch { did: did()?, codes: args.get("codes").and_then(Value::as_bool).unwrap_or(false) },
            "host ban add" => {
                let pattern = s("pattern")?;
                if crate::host_bans::canonical(&pattern).as_deref() != Some(pattern.as_str()) {
                    return Err(InvalidCommand(format!("{command}: {pattern:?} is not a host, *.host pattern or address range as stored")));
                }
                let flag = |k: &str| args.get(k).and_then(Value::as_bool).unwrap_or(false);
                let (accounts, connections, links) = (flag("accounts"), flag("connections"), flag("links"));
                if !(accounts || connections || links) {
                    return Err(InvalidCommand(format!("{command}: at least one of accounts, connections and links")));
                }
                if links && crate::host_bans::looks_like_address(&pattern) {
                    return Err(InvalidCommand(format!("{command}: links is for host entries only")));
                }
                let expires_at = match args.get("expires_at") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(t)) => Some(
                        chrono::DateTime::parse_from_rfc3339(t).map_err(|_| InvalidCommand(format!("{command}: expires_at must be an RFC 3339 time")))?.with_timezone(&chrono::Utc),
                    ),
                    Some(_) => return Err(InvalidCommand(format!("{command}: expires_at must be a time"))),
                };
                let note = match args.get("note") {
                    None | Some(Value::Null) => String::new(),
                    Some(Value::String(n)) if n.chars().count() <= MAX_NOTE => n.clone(),
                    Some(_) => return Err(InvalidCommand(format!("{command}: note must be text of at most {MAX_NOTE} characters"))),
                };
                Self::HostBanAdd { pattern, accounts, connections, links, expires_at, note }
            }
            "host ban remove" => Self::HostBanRemove {
                id: args.get("id").and_then(Value::as_i64).filter(|n| *n > 0).ok_or_else(|| InvalidCommand(format!("{command}: id must be an entry's id")))?,
                expired: args.get("expired").and_then(Value::as_bool).unwrap_or(false),
            },
            "account ban addresses" => Self::AccountBanAddresses {
                did: did()?,
                days: args
                    .get("days")
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok())
                    .filter(|n| (1..=3650).contains(n))
                    .ok_or_else(|| InvalidCommand(format!("{command}: days must be 1 to 3650")))?,
            },
            "account ban addresses remove" => Self::AccountBanAddressesRemove { did: did()? },
            other => return Err(InvalidCommand(format!("unknown command {other:?}"))),
        })
    }

    /// The DID whose per-DID ordering this command takes part in (§6.11.7).
    #[must_use]
    pub fn did(&self) -> Option<&str> {
        match self {
            Self::MemberAdd { did }
            | Self::MemberRemove { did, .. }
            | Self::MemberDeny { did, .. }
            | Self::MemberAllow { did }
            | Self::Backfill { did, .. }
            | Self::RefractCheck { did }
            | Self::RefractEnd { did, .. }
            | Self::MusicRemoveSong { did, .. }
            | Self::MusicSharing { did, .. }
            | Self::MusicGrant { did }
            | Self::MusicRevoke { did }
            | Self::UmbraeBan { did }
            | Self::UmbraeUnban { did }
            | Self::ListsPurge { did }
            | Self::InvitesSet { did, .. }
            | Self::InvitesInvalidate { did, .. }
            | Self::InvitesGrant { did, .. }
            | Self::InvitesDisableBranch { did, .. } => Some(did),
            Self::LabelAdd { subject, .. } | Self::LabelRemove { subject, .. } => {
                if is_did(subject) { Some(subject) } else { uri_author(subject) }
            }
            // Waits on a purge of the owner, whose end requests the sync
            // itself.
            Self::ListsSync { uri } => uri_author(uri),
            Self::ScopeRebuild { .. }
            | Self::Resync
            | Self::DeadletterReplay { .. }
            | Self::DeadletterDrop { .. }
            | Self::DeadletterSweep { .. }
            | Self::FarsightStatus
            | Self::IndexingPublicScope { .. }
            | Self::IndexingStatus
            | Self::FullTrialStart { .. }
            | Self::FullTrialEnd
            | Self::FullTrialKeep
            | Self::FullTrialBounds { .. }
            | Self::FullTrialCheck
            | Self::FullTrialDismiss
            | Self::FullTrialStatus
            | Self::FullComplete { .. }
            | Self::FirehoseForgetCap { .. }
            | Self::OperatorAdd { .. }
            | Self::OperatorRemove { .. }
            | Self::OperatorHostAdd { .. }
            | Self::OperatorHostRemove { .. }
            | Self::SettingsSet { .. }
            | Self::Restart
            | Self::RefractKeep { .. }
            | Self::LabelServiceCheck
            // The raised list holds no record of the account's.
            | Self::RaisedLimitsAdd { .. }
            | Self::RaisedLimitsRemove { .. }
            // Host bans hold no record of an account's; an account ban's
            // addresses are the operator's.
            | Self::HostBanAdd { .. }
            | Self::HostBanRemove { .. }
            | Self::AccountBanAddresses { .. }
            | Self::AccountBanAddressesRemove { .. }
            // A prime writes nothing here, so it waits on no purge.
            | Self::FarsightPrime { .. }
            // Its handler waits on a purge of the viewer itself.
            | Self::FarsightForget { .. } => None,
        }
    }
}

/// The most changes one `settings set` carries: a whole group's.
pub const MAX_CHANGES: usize = 200;

/// `settings set`'s changes: each a key of the registry, once, with a
/// value or `reset`, and the version it was made against.
fn parse_changes(command: &str, args: &Value) -> Result<Vec<Change>, InvalidCommand> {
    let bad = |why: &str| InvalidCommand(format!("{command}: {why}"));
    let list = args.get("changes").and_then(Value::as_array).ok_or_else(|| bad("missing changes"))?;
    if list.is_empty() || list.len() > MAX_CHANGES {
        return Err(bad("expected 1 to 200 changes"));
    }
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(list.len());
    for c in list {
        let key = c.get("key").and_then(Value::as_str).ok_or_else(|| bad("a change has no key"))?;
        if !crate::admin::settings::registry::known(key) {
            return Err(bad(&format!("{key:?} is not a setting that can be changed")));
        }
        if !seen.insert(key) {
            return Err(bad(&format!("{key:?} is changed twice")));
        }
        let base_version = c.get("base_version").and_then(Value::as_i64).filter(|v| *v >= 0).ok_or_else(|| bad("a change has no base_version"))?;
        let value = match (c.get("reset").and_then(Value::as_bool), c.get("value")) {
            (Some(true), None) => None,
            (None | Some(false), Some(v)) => Some(v.clone()),
            _ => return Err(bad(&format!("{key:?} needs a value or reset, not both"))),
        };
        out.push(Change { key: key.to_string(), value, base_version });
    }
    Ok(out)
}

/// An operator change's result: done, a plain-words refusal (the command
/// fails), or a database error.
fn settled<T: Into<Value>>(result: Result<T, Result<String, sqlx::Error>>) -> Result<Outcome, String> {
    match result {
        Ok(v) => Ok(Outcome::Done(v.into())),
        Err(Ok(refusal)) => Ok(Outcome::Failed(refusal)),
        Err(Err(e)) => Err(e.to_string()),
    }
}

/// What executing a command produced.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Done(Value),
    /// Leave the command `queued` (a purge of its DID is running).
    Defer,
    Failed(String),
    /// Failed, with a result of more than its words (`error` among them).
    FailedWith(Value),
}

/// Everything the handlers need from `serve`.
#[derive(Clone)]
pub struct Handlers {
    pub pool: PgPool,
    pub scope: ScopeState,
    pub private: Arc<dyn PrivateTier>,
    pub writer: Writer,
    pub purger: Purger,
    pub rebuild: Rebuild,
    pub redis: ConnectionManager,
    pub source: Arc<dyn BackfillSource>,
    pub dead_letter_stream: String,
    pub deterministic_attempts: u32,
    /// The block-list index, when `farsight.url` is set.
    pub farsight: Option<Farsight>,
    /// `lists.sync_min_interval_secs`.
    pub sync_min_interval_secs: u32,
    /// A member's budget of list references (design-v3 §4.3).
    pub list_budget: Budget,
    /// The public-indexing switch, which also spawns the task a phase
    /// change needs (public-indexing design §3.4).
    pub public: PublicIndexing,
    /// What the operator commands need (admin-ui design §5.7).
    pub operators: OperatorDeps,
    /// What `settings set` and `restart` need (admin-ui design §8.3, §8.5).
    pub settings: SettingsDeps,
    /// Refract, for `refract check` and `end` (refract design §9).
    pub refract: Option<crate::refract::Refract>,
    /// The label service, when `moderation.label_service` names one.
    pub labels: LabelDeps,
    /// Host bans: the set in force, the lookup and `[host_bans]`.
    pub host_bans: crate::host_bans::HostBanDeps,
}

/// What the label commands need: the label service, when one is set.
#[derive(Clone, Default)]
pub struct LabelDeps {
    pub service: Option<Arc<crate::moderation::label_service::LabelService>>,
}

/// What `settings set` and `restart` need: `app.toml`'s path, read fresh
/// at each change, the running environment to validate with, the live
/// values to swap, and the restart. Without a path and an environment
/// (tests that do not need them), `settings set` fails.
#[derive(Clone, Default)]
pub struct SettingsDeps {
    pub config_path: Option<PathBuf>,
    pub env: Option<EnvConfig>,
    pub live: Option<LiveSettings>,
    pub restart: RestartHandle,
    /// The limiter's raised accounts and factor, swapped at a change of
    /// either; `None` where no limiter runs (tests).
    pub raised: Option<crate::xrpc::rate_limit::Raised>,
    /// The Umbrae ban set, reloaded at a ban or a lift; `None` where
    /// nothing reads it (tests).
    pub umbrae_bans: Option<crate::private_tier::umbrae_bans::Bans>,
}

/// What the operator commands need: fresh resolution, and the setup code's
/// file, deleted when the first operator is added.
#[derive(Clone, Default)]
pub struct OperatorDeps {
    pub identity: Option<Arc<dyn OperatorIdentity>>,
    pub setup_code_file: Option<PathBuf>,
}

impl Handlers {
    /// Whether the DID is in `purging_dids`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn purging(&self, did: &str) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM purging_dids WHERE did = $1)")
            .bind(did)
            .fetch_one(&self.pool)
            .await
    }

    /// Run one command for `actor`, who is recorded as its writer
    /// (admin-ui design §5.8).
    pub async fn execute(&self, cmd: &AdminCommand, actor: &Actor) -> Outcome {
        self.execute_row(None, cmd, actor).await
    }

    /// [`Handlers::execute`] for the queue's row `id`, which a settings
    /// change records in its history.
    pub async fn execute_row(&self, id: Option<i64>, cmd: &AdminCommand, actor: &Actor) -> Outcome {
        let result = match cmd {
            AdminCommand::SettingsSet { changes } => self.settings_set(changes, actor, id).await,
            AdminCommand::Restart => Ok(self.restart(actor)),
            AdminCommand::MemberAdd { did } => self.member_add(did).await,
            AdminCommand::MemberRemove { did, not_sanction } => self.member_remove(did, *not_sanction, actor).await,
            AdminCommand::MemberDeny { did, reason } => self.member_deny(did, reason.as_deref(), actor).await,
            AdminCommand::MemberAllow { did } => self.member_allow(did).await,
            AdminCommand::LabelAdd { subject, val } => self.label_add(id, subject, val, actor).await,
            AdminCommand::LabelRemove { subject, val, source } => self.label_remove(id, subject, val, source.as_deref(), actor).await,
            AdminCommand::LabelServiceCheck => self.label_service_check().await,
            AdminCommand::ScopeRebuild { dry_run } => self.scope_rebuild(*dry_run).await,
            AdminCommand::Backfill { did, depth } => self.backfill(did, *depth).await,
            AdminCommand::Resync => self.resync().await,
            AdminCommand::DeadletterReplay { id } => self.deadletter_replay(id).await,
            AdminCommand::DeadletterDrop { id } => self.deadletter_drop(id).await,
            AdminCommand::DeadletterSweep { dry_run } => self.deadletter_sweep(*dry_run).await,
            AdminCommand::FarsightStatus => self.farsight_status().await,
            AdminCommand::FarsightPrime { did, force } => self.farsight_prime(did, *force).await,
            AdminCommand::FarsightForget { did } => self.farsight_forget(did).await,
            AdminCommand::MusicRemoveSong { did, song } => crate::xrpc::handlers::music::remove_song(&self.pool, did, song, actor.label())
                .await
                .map(|n| Outcome::Done(json!({ "did": did, "song": song, "removed": n })))
                .map_err(|e| e.to_string()),
            AdminCommand::MusicSharing { did, off } => crate::xrpc::handlers::music::set_sharing(&self.pool, did, *off, actor.label())
                .await
                .map(|n| Outcome::Done(json!({ "did": did, "off": off, "changed": n })))
                .map_err(|e| e.to_string()),
            AdminCommand::MusicGrant { did } => crate::xrpc::handlers::music::grant(&self.pool, did, actor.label())
                .await
                .map(|n| Outcome::Done(json!({ "did": did, "added": n })))
                .map_err(|e| e.to_string()),
            AdminCommand::MusicRevoke { did } => crate::xrpc::handlers::music::revoke(&self.pool, did)
                .await
                .map(|n| Outcome::Done(json!({ "did": did, "removed": n })))
                .map_err(|e| e.to_string()),
            AdminCommand::RaisedLimitsAdd { did } => self.raised_limits(did, Some(actor.label())).await,
            AdminCommand::RaisedLimitsRemove { did } => self.raised_limits(did, None).await,
            AdminCommand::UmbraeBan { did } => self.umbrae_ban(did, Some(actor.label())).await,
            AdminCommand::UmbraeUnban { did } => self.umbrae_ban(did, None).await,
            AdminCommand::ListsSync { uri } => self.lists_sync(uri).await,
            AdminCommand::ListsPurge { did } => self.lists_purge(did).await,
            AdminCommand::IndexingPublicScope { value } => self.indexing_public_scope(*value, actor).await,
            AdminCommand::IndexingStatus => self.public.status().await.map(Outcome::Done).map_err(|e| e.to_string()),
            AdminCommand::FullTrialStart { hours, max_added_gb, end_below_free_percent, history, end_on_lag, trim_margin_minutes } => {
                let d = self.public.trial_defaults();
                let bounds = crate::indexing::trial::Bounds {
                    hours: hours.map_or(d.hours, |h| h.0),
                    max_added_gb: max_added_gb.map_or(d.max_added_gb, |g| g.0),
                    end_below_free_percent: end_below_free_percent.unwrap_or(d.end_below_free_percent),
                    history: *history,
                    end_on_lag: end_on_lag.unwrap_or(d.end_on_lag),
                    trim_margin_minutes: trim_margin_minutes.unwrap_or(d.trim_margin_minutes),
                };
                match self.public.start_trial(bounds, actor.label()).await {
                    Ok(s) => Ok(Outcome::Done(json!({
                        "id": s.id,
                        "from": s.from.as_str(),
                        "ends_at": crate::indexing::public_mode::rfc3339(&s.ends_at),
                        "action": s.action,
                    }))),
                    Err(e) => Err(e.to_string()),
                }
            }
            AdminCommand::FullTrialEnd => match self.public.end_trial("manual").await {
                Ok(Some(applied)) => Ok(Outcome::Done(json!({ "action": applied.action, "mode": applied.mode.as_str() }))),
                Ok(None) => Err("No trial is running.".to_string()),
                Err(e) => Err(e.to_string()),
            },
            AdminCommand::FullTrialKeep => self.public.keep_trial(actor.label()).await.map(Outcome::Done).map_err(|e| e.to_string()),
            AdminCommand::FullTrialBounds { hours, max_added_gb, end_below_free_percent } => {
                self.public.trial_bounds(hours.map(|h| h.0), max_added_gb.map(|g| g.0), *end_below_free_percent).await.map(Outcome::Done).map_err(|e| e.to_string())
            }
            AdminCommand::FullTrialCheck => self.public.recheck_trial().await.map(Outcome::Done).map_err(|e| e.to_string()),
            AdminCommand::FullTrialDismiss => self.public.dismiss_trial().await.map(Outcome::Done).map_err(|e| e.to_string()),
            AdminCommand::FullTrialStatus => self.public.trial_status().await.map(Outcome::Done).map_err(|e| e.to_string()),
            AdminCommand::FullComplete { group } => self.public.complete_by_hand(group.as_deref()).await.map(Outcome::Done),
            AdminCommand::FirehoseForgetCap { label } => self.firehose_forget_cap(label).await,
            AdminCommand::OperatorAdd { input, note, add_host } => self.operator_add(input, note.as_deref(), *add_host, actor).await,
            AdminCommand::OperatorRemove { did } => settled(operators::remove(&self.pool, did).await),
            AdminCommand::OperatorHostAdd { pattern } => {
                operators::host_add(&self.pool, pattern, actor).await.map(Outcome::Done).map_err(|e| e.to_string())
            }
            AdminCommand::OperatorHostRemove { pattern } => settled(operators::host_remove(&self.pool, pattern).await),
            AdminCommand::RefractCheck { did } => self.refract_check(did).await,
            AdminCommand::RefractEnd { did, reason } => self.refract_end(did, reason.as_deref(), actor).await,
            AdminCommand::RefractKeep { scope, keep } => self.refract_keep(scope, *keep).await,
            AdminCommand::InvitesSet { did, off } => crate::invites::bank::set_disabled(&self.pool, did, *off, actor.label())
                .await
                .map(|changed| Outcome::Done(json!({ "did": did, "status": if *off { "disabled" } else { "enabled" }, "changed": changed })))
                .map_err(|e| e.to_string()),
            AdminCommand::InvitesInvalidate { did, code } => match crate::invites::bank::invalidate(&self.pool, did, code.as_deref(), actor.label()).await {
                Ok(Ok(codes)) => Ok(Outcome::Done(json!({ "did": did, "invalidated": codes.len() }))),
                Ok(Err(refusal)) => Ok(Outcome::Failed(refusal.to_string())),
                Err(e) => Err(e.to_string()),
            },
            AdminCommand::InvitesGrant { did, count } => match crate::invites::bank::grant(&self.pool, did, *count, actor.label()).await {
                Ok(Ok(bank)) => Ok(Outcome::Done(json!({ "did": did, "granted": count, "available": bank }))),
                Ok(Err(refusal)) => Ok(Outcome::Failed(refusal.to_string())),
                Err(e) => Err(e.to_string()),
            },
            AdminCommand::InvitesDisableBranch { did, codes } => crate::invites::bank::disable_branch(&self.pool, did, *codes, actor.label())
                .await
                .map(|b| Outcome::Done(json!({ "did": did, "accounts": b.accounts, "codes": b.codes, "cut": b.cut })))
                .map_err(|e| e.to_string()),
            AdminCommand::HostBanAdd { pattern, accounts, connections, links, expires_at, note } => {
                let switches = crate::host_bans::Switches { accounts: *accounts, connections: *connections, links: *links };
                self.host_ban_add(pattern, switches, *expires_at, note, actor).await
            }
            AdminCommand::HostBanRemove { id, expired } => self.host_ban_remove(*id, *expired).await,
            AdminCommand::AccountBanAddresses { did, days } => self.account_ban_addresses(did, *days, actor).await,
            AdminCommand::AccountBanAddressesRemove { did } => self.account_ban_addresses_remove(did).await,
        };
        result.unwrap_or_else(Outcome::Failed)
    }

    /// `host ban add`: the entry committed, the set
    /// reloaded so connections and links apply at once, then, with
    /// **accounts** on, the add job in the background (an address entry's
    /// PDS hosts resolved first).
    async fn host_ban_add(&self, pattern: &str, switches: crate::host_bans::Switches, expires_at: Option<chrono::DateTime<chrono::Utc>>, note: &str, actor: &Actor) -> Result<Outcome, String> {
        use crate::host_bans::{Target, read_target, store};
        let deps = &self.host_bans;
        let target = match read_target(pattern) {
            Ok(t) => t,
            Err(e) => return Ok(Outcome::Failed(e)),
        };
        if let (Target::Address(net), Some(proxy)) = (&target, deps.trusted_proxy)
            && switches.connections
            && net.contains(&crate::host_bans::unmap(proxy))
        {
            return Ok(Outcome::Failed("This range holds http.trusted_proxy: every request would look blocked. Ban a narrower range.".to_string()));
        }
        let new = store::NewEntry { target: target.clone(), switches, note: note.to_string(), added_by: actor.label().to_string(), expires_at, source_did: None };
        let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
        let Some(id) = store::insert(&mut conn, &new).await.map_err(|e| e.to_string())? else {
            return Ok(Outcome::Failed("Already banned; lift it first to change it.".to_string()));
        };
        drop(conn);
        deps.bans.reload(&self.pool).await.map_err(|e| e.to_string())?;
        if switches.accounts {
            deps.bans.set_finding(id, true);
            let (pool, bans, lookup, settings) = (self.pool.clone(), deps.bans.clone(), deps.lookup.clone(), deps.settings.clone());
            let address = matches!(target, Target::Address(_));
            tokio::spawn(async move {
                if address && let Some(lookup) = lookup {
                    let c = usize::try_from(settings.resolve_concurrency).unwrap_or(16);
                    if let Err(error) = crate::host_bans::addresses::fill_pds_hosts(&pool, lookup, c, settings.address_refresh_hours).await {
                        tracing::warn!(event = "host_ban_resolve_failed", %error, "resolving PDS hosts for an address ban failed");
                    }
                    let _ = bans.reload(&pool).await;
                }
                match store::add_job(&pool, &bans, id).await {
                    Ok(n) => tracing::info!(event = "host_ban_accounts_found", id, accounts = n, "a host ban's accounts are found"),
                    Err(error) => {
                        bans.set_finding(id, false);
                        tracing::warn!(event = "host_ban_add_job_failed", id, %error, "finding a host ban's accounts failed; the next start tries again");
                    }
                }
            });
        }
        tracing::info!(event = "host_ban_added", id, pattern = %new.pattern(), switches = %switches.words(), "a host ban was added");
        Ok(Outcome::Done(json!({ "id": id, "pattern": new.pattern(), "switches": switches.words(), "finding": switches.accounts })))
    }

    /// `host ban remove`: the entry and its rows gone, the set reloaded,
    /// and the accounts left with no ban refilled.
    async fn host_ban_remove(&self, id: i64, expired: bool) -> Result<Outcome, String> {
        use crate::host_bans::store;
        let deps = &self.host_bans;
        let removed = store::remove(&self.pool, &[id]).await.map_err(|e| e.to_string())?;
        deps.bans.reload(&self.pool).await.map_err(|e| e.to_string())?;
        let mut pattern = None;
        let mut lifted = Vec::new();
        for r in removed {
            if let Some(e) = r.entry {
                pattern = Some((e.pattern, e.source_did));
            }
            lifted.extend(r.lifted);
        }
        for did in &lifted {
            deps.bans.patch(did, false);
        }
        let refilled = crate::host_bans::refill_lifted(&self.writer, self.sync_min_interval_secs, &lifted).await.map_err(|e| e.to_string())?;
        let Some((pattern, source)) = pattern else {
            return Ok(Outcome::Done(json!({ "id": id, "removed": false, "expired": expired })));
        };
        tracing::info!(event = "host_ban_lifted", id, pattern = %if source.is_some() { "an address from an account ban".to_string() } else { pattern.clone() }, lifted = lifted.len(), expired, "a host ban was lifted");
        Ok(Outcome::Done(json!({ "id": id, "removed": true, "pattern": if source.is_some() { Value::Null } else { Value::String(pattern) }, "source_did": source, "lifted": lifted.len(), "refilled": refilled, "expired": expired })))
    }

    /// `account ban addresses`: one **connections** entry per address
    /// `did` called from directly, shared ones and the trusted proxy's left
    /// out, each ending after `days`.
    async fn account_ban_addresses(&self, did: &str, days: u32, actor: &Actor) -> Result<Outcome, String> {
        use crate::host_bans::{Switches, Target, addresses, store};
        let deps = &self.host_bans;
        let nets = addresses::remembered(&self.pool, did, &deps.settings).await.map_err(|e| e.to_string())?;
        let expires_at = chrono::Utc::now() + chrono::TimeDelta::days(i64::from(days));
        let mut blocked = 0u32;
        let mut skipped = 0u32;
        let mut tx = self.pool.begin().await.map_err(|e| e.to_string())?;
        for net in nets.usable {
            if deps.trusted_proxy.is_some_and(|p| net.contains(&crate::host_bans::unmap(p))) {
                skipped += 1;
                continue;
            }
            let new = store::NewEntry {
                target: Target::Address(net),
                switches: Switches { connections: true, ..Switches::default() },
                note: String::new(),
                added_by: actor.label().to_string(),
                expires_at: Some(expires_at),
                source_did: Some(did.to_string()),
            };
            if store::insert(&mut tx, &new).await.map_err(|e| e.to_string())?.is_some() {
                blocked += 1;
            } else {
                // Already blocked from this ban: its end moves.
                sqlx::query("UPDATE host_bans SET expires_at = greatest(expires_at, $3) WHERE source_did = $1 AND pattern = $2")
                    .bind(did)
                    .bind(net.to_string())
                    .bind(expires_at)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().await.map_err(|e| e.to_string())?;
        deps.bans.reload(&self.pool).await.map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({ "did": did, "blocked": blocked, "shared": nets.shared, "skipped": skipped, "days": days })))
    }

    /// `account ban addresses remove`: every entry from `did`'s ban gone.
    async fn account_ban_addresses_remove(&self, did: &str) -> Result<Outcome, String> {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM host_bans WHERE source_did = $1").bind(did).fetch_all(&self.pool).await.map_err(|e| e.to_string())?;
        crate::host_bans::store::remove(&self.pool, &ids).await.map_err(|e| e.to_string())?;
        self.host_bans.bans.reload(&self.pool).await.map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({ "did": did, "lifted": ids.len() })))
    }

    /// `settings set` (admin-ui design §8.3): the transaction of
    /// [`store::set`], then the live values swapped when a live key
    /// changed.
    async fn settings_set(&self, changes: &[Change], actor: &Actor, id: Option<i64>) -> Result<Outcome, String> {
        let (Some(path), Some(env)) = (&self.settings.config_path, &self.settings.env) else {
            return Ok(Outcome::Failed("settings cannot be changed by this process".to_string()));
        };
        match store::set(&self.pool, path, env, changes, actor.label(), id).await.map_err(|e| e.to_string())? {
            Ok(saved) => {
                if changes.iter().any(|c| is_live(&c.key))
                    && let Some(live) = &self.settings.live
                {
                    live.store(LiveValues::from_file(&saved.candidate));
                }
                if let Some(raised) = &self.settings.raised {
                    raised.set_factor(saved.candidate.rate_limits.raised_factor);
                }
                Ok(Outcome::Done(saved.result))
            }
            Err(refusal) => Ok(Outcome::Failed(refusal)),
        }
    }

    /// `raised-limits add` (with `by`) or `remove`: the row, then the
    /// limiter's list read again, so the change applies at once.
    async fn raised_limits(&self, did: &str, by: Option<&str>) -> Result<Outcome, String> {
        use crate::xrpc::rate_limit::{lower, raise};
        let result = match by {
            Some(by) => raise(&self.pool, did, by).await.map(|n| json!({ "did": did, "added": n })),
            None => lower(&self.pool, did).await.map(|n| json!({ "did": did, "removed": n })),
        }
        .map_err(|e| e.to_string())?;
        if let Some(raised) = &self.settings.raised {
            raised.reload(&self.pool).await.map_err(|e| e.to_string())?;
        }
        Ok(Outcome::Done(result))
    }

    /// `umbrae ban` (with `by`) or `umbrae unban`: the row, then the ban
    /// set read again, so every gate answers by it at once.
    async fn umbrae_ban(&self, did: &str, by: Option<&str>) -> Result<Outcome, String> {
        use crate::private_tier::umbrae_bans::{ban, unban};
        let result = match by {
            // The ban and, only when it is new, its sanction for the
            // account's inviter, in one transaction.
            Some(by) => async {
                let mut tx = self.pool.begin().await?;
                let banned = ban(&mut tx, did, by).await?;
                if banned {
                    let auto = self.purger.live().load().invites.auto_disable_after;
                    crate::invites::events::sanction(&mut tx, did, "umbrae_banned", Some(by), auto).await?;
                }
                tx.commit().await?;
                Ok::<_, sqlx::Error>(json!({ "did": did, "banned": banned }))
            }
            .await,
            None => unban(&self.pool, did).await.map(|n| json!({ "did": did, "lifted": n })),
        }
        .map_err(|e| e.to_string())?;
        if let Some(bans) = &self.settings.umbrae_bans {
            bans.reload(&self.pool).await.map_err(|e| e.to_string())?;
        }
        Ok(Outcome::Done(result))
    }

    /// `restart` (admin-ui design §8.5): refused unless a supervisor starts
    /// `serve` again. The executor triggers the shutdown once the row is
    /// settled.
    fn restart(&self, actor: &Actor) -> Outcome {
        if !self.settings.env.as_ref().is_some_and(|e| e.supervised) {
            return Outcome::Failed("Prism cannot restart itself on this server; ask whoever runs it to restart Prism".to_string());
        }
        tracing::warn!(event = "admin_restart_requested", by = actor.label(), "a restart was asked for; serve shuts down and its supervisor starts it again");
        Outcome::Done(json!({ "restarting": true }))
    }

    /// `operator add` (admin-ui design §5.7): the account is resolved
    /// afresh, then one transaction adds it (and, with no operator before
    /// it, closes setup); the setup code's file goes after the commit.
    async fn operator_add(&self, input: &str, note: Option<&str>, add_host: bool, actor: &Actor) -> Result<Outcome, String> {
        let identity = self.operators.identity.as_ref().ok_or_else(|| "identity resolution is not available".to_string())?;
        let did = if is_did(input) {
            input.to_string()
        } else {
            match identity.resolve_handle(input).await {
                Some(did) => did,
                None => return Ok(Outcome::Failed(format!("{input} could not be resolved to an account"))),
            }
        };
        let info = match identity.resolve_fresh(&did).await {
            Ok(info) => info,
            Err(e) => return Ok(Outcome::Failed(format!("{did} could not be resolved: {e}"))),
        };
        let Some(endpoint) = info.pds_endpoint.as_deref().and_then(operators::normalize_endpoint) else {
            return Ok(Outcome::Failed(format!("{did} names no server")));
        };
        let Some(host) = operators::endpoint_host(&endpoint) else {
            return Ok(Outcome::Failed(format!("{did}'s server address could not be read")));
        };
        let who = operators::Resolved { did, endpoint, host };
        match operators::add(&self.pool, &who, note, add_host, actor).await {
            Ok((result, closed)) => {
                if closed && let Some(path) = &self.operators.setup_code_file {
                    crate::admin::setup_code::delete_file(path);
                }
                tracing::info!(event = "operator_added", did = %who.did, host = %who.host, by = actor.label(), "admin operator added");
                Ok(Outcome::Done(result))
            }
            Err(failure) => settled::<Value>(Err(failure)),
        }
    }

    /// `firehose forget-cap`: the stored stamp is removed, then the running
    /// consumer forgets it before its next entry, so neither a restart nor
    /// its next save brings it back.
    async fn firehose_forget_cap(&self, label: &str) -> Result<Outcome, String> {
        let remembered = crate::firehose::tier::forget_cap(&self.pool, label).await.map_err(|e| e.to_string())?;
        self.public.tier_board().request_forget(label);
        Ok(Outcome::Done(json!({ "label": label, "remembered": remembered })))
    }

    /// `indexing public-scope` (public-indexing design §3.4): the command's
    /// transaction, then the task its phase change needs.
    async fn indexing_public_scope(&self, value: ScopeValue, actor: &Actor) -> Result<Outcome, String> {
        let applied = self.public.apply_scope(value, actor.label()).await.map_err(|e| e.to_string())?;
        let task = applied.spawn.map(|task| {
            let kind = task.kind();
            drop(self.public.spawn(task));
            kind
        });
        Ok(Outcome::Done(json!({
            "value": value.as_str(),
            "action": applied.action,
            "mode": applied.mode.as_str(),
            "generation": applied.generation,
            "task": task,
        })))
    }

    /// `lists purge` (design-v3 §14.3): deletes the DID's list mutes and
    /// the list records it authored (lists, list items, list blocks,
    /// opt-outs), and with them its references; the lists it referenced
    /// are marked, and the list phase releases those nobody else
    /// references. A local cleanup, not a takedown: records still in the
    /// DID's repository come back at its next re-sync.
    async fn lists_purge(&self, did: &str) -> Result<Outcome, String> {
        if self.purging(did).await.map_err(|e| e.to_string())? {
            return Ok(Outcome::Defer);
        }
        let db = |e: sqlx::Error| e.to_string();
        // §II-6.11.7: the read guard, then the DID's lock, before any row.
        let guard = self.scope.read_guard().await;
        let mut tx = self.pool.begin().await.map_err(db)?;
        lock_did_exclusive(&mut tx, did).await.map_err(db)?;
        let mut deleted = serde_json::Map::new();
        // The list records are keyed by ids; the mutes by DID text.
        for (table, column) in [
            ("list_mutes", "viewer_did"),
            ("list_blocks", "author"),
            ("list_optouts", "author"),
            ("list_items", "author"),
            ("lists", "author"),
        ] {
            let value = if table == "list_mutes" { "$1" } else { "(SELECT id FROM dids WHERE did = $1)" };
            let n = sqlx::query(&format!("DELETE FROM {table} WHERE {column} = {value}"))
                .bind(did)
                .execute(&mut *tx)
                .await
                .map_err(db)?
                .rows_affected();
            deleted.insert(table.to_string(), json!(n));
        }
        // Both kinds of reference lost their source rows.
        drop_member(&mut tx, did).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
        drop(guard);
        Ok(Outcome::Done(json!({ "did": did, "deleted": deleted })))
    }

    /// `lists sync` (design-v3 §4.3, §14.3): a high-priority list sync for
    /// the owner of a subscribed list, recorded on the owner's row so it
    /// runs even when nothing else shows a run is owed. It is still paced
    /// like any other run of that owner.
    async fn lists_sync(&self, uri: &str) -> Result<Outcome, String> {
        let owner = uri_author(uri).ok_or_else(|| "not an at-uri".to_string())?;
        if self.purging(owner).await.map_err(|e| e.to_string())? {
            return Ok(Outcome::Defer);
        }
        let mut tx = self.pool.begin().await.map_err(|e| e.to_string())?;
        let subscribed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM subscribed_lists WHERE list_uri = $1 AND state = 'active')")
            .bind(uri)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| e.to_string())?;
        if !subscribed {
            return Err("no member references this list".to_string());
        }
        triggers::request_if_active(&mut tx, owner, list_sync::HIGH, self.sync_min_interval_secs)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({ "uri": uri, "owner": owner, "requested": true })))
    }

    fn farsight(&self) -> Result<&Farsight, String> {
        self.farsight.as_ref().ok_or_else(|| "farsight.url is not set".to_string())
    }

    /// `farsight status` (design-v3 §5.14.11, §14.3). What this AppView
    /// holds itself is printed whether or not Farsight answers.
    async fn farsight_status(&self) -> Result<Outcome, String> {
        let farsight = self.farsight()?;
        let mut status = match farsight.status().await {
            Ok(Value::Object(brief)) => brief,
            Ok(_) => serde_json::Map::new(),
            Err(reason) => serde_json::Map::from_iter([("farsight_did_not_answer".to_string(), json!(reason))]),
        };
        status.extend(farsight.local_status());
        Ok(Outcome::Done(Value::Object(status)))
    }

    /// `farsight forget` (design-v3 §14.3): removes every remembered pair
    /// of one viewer, as a purge does for a removed member. It waits on a
    /// running purge of the viewer, and a failed delete fails the command:
    /// the pairs are pending by then, so the writer goes on deleting them.
    async fn farsight_forget(&self, did: &str) -> Result<Outcome, String> {
        let farsight = self.farsight()?;
        if self.purging(did).await.map_err(|e| e.to_string())? {
            return Ok(Outcome::Defer);
        }
        let forgotten = farsight.forget_memory(did).await?;
        Ok(Outcome::Done(json!({ "did": did, "forgotten": forgotten })))
    }

    /// `farsight prime`: for a member whose block state on Farsight is
    /// suspected stale.
    async fn farsight_prime(&self, did: &str, force: bool) -> Result<Outcome, String> {
        self.farsight()?
            .prime(did, force)
            .await
            .map_err(|reason| format!("Farsight was not primed: {reason}"))?;
        Ok(Outcome::Done(json!({ "did": did, "requested": true, "force": force })))
    }

    /// `member add` (§9.2, §6.11.1): under the write guard and the DID's
    /// shared lock, insert the member, put it in S (reason bit 1), enqueue a
    /// `member` backfill, and re-evaluate owner status; the in-memory sets
    /// follow after commit. A denied DID fails (membership design §5.4).
    async fn member_add(&self, did: &str) -> Result<Outcome, String> {
        match add_member(&self.pool, &self.scope, &self.private, did, "admin", self.list_budget)
            .await
            .map_err(|e| e.to_string())?
        {
            AddOutcome::Purging => Ok(Outcome::Defer),
            AddOutcome::Denied => Ok(Outcome::Failed("denied; `admin member allow` first".to_string())),
            AddOutcome::Refused(_) => Ok(Outcome::Failed("not admitted".to_string())),
            AddOutcome::AlreadyMember => Ok(Outcome::Done(json!({ "did": did, "status": "already_member" }))),
            AddOutcome::Added { became_owner } => {
                let mut jobs = vec![json!({ "did": did, "depth": "member" })];
                if became_owner {
                    jobs.push(json!({ "did": did, "depth": "private" }));
                }
                Ok(Outcome::Done(json!({ "did": did, "status": "added", "jobs": jobs })))
            }
        }
    }

    /// `member remove`: the `member_removed` marker step runs here (write
    /// guard); the batched deletion and purge end run in the background.
    /// Membership is the only private-owner eligibility (membership design
    /// §2.3), so the DID stops being an owner at the purge end.
    async fn member_remove(&self, did: &str, not_sanction: bool, actor: &Actor) -> Result<Outcome, String> {
        let is_member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)")
            .bind(did)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        if !is_member {
            return Ok(Outcome::Failed(format!("{did} is not a member")));
        }
        let ctx = if not_sanction { RemovalContext::not_sanction(Some(actor.label())) } else { RemovalContext::removed(Some(actor.label())) };
        match self.purger.marker_with(did, PurgeKind::MemberRemoved, &MarkerGuard::None, &ctx).await {
            Ok(_) => {}
            Err(PurgeError::Busy(_)) => return Ok(Outcome::Defer),
            Err(e) => return Err(e.to_string()),
        }
        self.finish_member_removed(did);
        Ok(Outcome::Done(json!({ "did": did, "status": "removed", "purge": "member_removed" })))
    }

    /// `member deny` (membership design §5.2): the denial and, for a member,
    /// the `member_removed` marker in one transaction (`MarkerGuard::Deny`),
    /// which decides whether the DID is a member. `Marked`: the batches and
    /// the end run in the background, as for `member remove`. `Skipped`:
    /// the denial alone was committed.
    async fn member_deny(&self, did: &str, reason: Option<&str>, actor: &Actor) -> Result<Outcome, String> {
        let db = |e: sqlx::Error| e.to_string();
        // A shortcut: the marker's own `Busy` check is the authority.
        if self.purging(did).await.map_err(db)? {
            return Ok(Outcome::Defer);
        }
        // Only the operator's commands write denials, so this read tells a
        // new denial from an existing one.
        let already = is_denied(&mut *self.pool.acquire().await.map_err(db)?, did).await.map_err(db)?;
        let denial = Denial {
            did: did.to_string(),
            reason: reason.map(str::to_string),
            denied_by: actor.label().to_string(),
        };
        let removed = match self.purger.marker_guarded(did, PurgeKind::MemberRemoved, &MarkerGuard::Deny(denial)).await {
            Ok(MarkerOutcome::Marked) => {
                self.finish_member_removed(did);
                true
            }
            Ok(MarkerOutcome::Skipped | MarkerOutcome::Held(_)) => false,
            Err(PurgeError::Busy(_)) => return Ok(Outcome::Defer),
            Err(e) => return Err(e.to_string()),
        };
        let status = if already { "already_denied" } else { "denied" };
        tracing::info!(event = "member_denied", did, status, removed, "member denied");
        Ok(Outcome::Done(json!({ "did": did, "status": status, "removed": removed })))
    }

    /// `member allow` (membership design §5.3): deletes the denial and adds
    /// nothing. Deferred while the DID is purged, as `member add` is, so
    /// `deny`, `allow` and `add` keep their order.
    async fn member_allow(&self, did: &str) -> Result<Outcome, String> {
        if self.purging(did).await.map_err(|e| e.to_string())? {
            return Ok(Outcome::Defer);
        }
        let allowed = membership::allow(&self.pool, did).await.map_err(|e| e.to_string())?;
        let status = if allowed { "allowed" } else { "not_denied" };
        tracing::info!(event = "member_allowed", did, status, "member denial lifted");
        Ok(Outcome::Done(json!({ "did": did, "status": status })))
    }

    /// The batched deletion and purge end of a `member_removed` purge whose
    /// marker committed, in the background.
    fn finish_member_removed(&self, did: &str) {
        let purger = self.purger.clone();
        let did_owned = did.to_string();
        tokio::spawn(async move {
            let result = async {
                purger.run_batches(&did_owned, PurgeKind::MemberRemoved).await?;
                purger.end(&did_owned).await
            }
            .await;
            if let Err(error) = result {
                tracing::error!(event = "member_remove_purge_failed", did = %did_owned, %error, "member_removed purge failed; it resumes at the next startup");
            }
        });
    }

    /// Whether `val` may be added: one of Prism's own, or listed by a
    /// moderation service's kept definitions, read now.
    async fn label_offered(&self, val: &str) -> Result<bool, String> {
        if LABEL_VALUES.contains(&val) {
            return Ok(true);
        }
        let kept = crate::moderation::profiles::read_kept(&self.pool).await.map_err(|e| e.to_string())?;
        Ok(kept.iter().any(|(_, k)| k.label_values().iter().any(|v| v == val)))
    }

    async fn label_add(&self, id: Option<i64>, subject: &str, val: &str, actor: &Actor) -> Result<Outcome, String> {
        use crate::moderation::label_service::{Event, Sent};

        if !self.label_offered(val).await? {
            return Ok(Outcome::Failed(format!("label value {val:?} is not one of Prism's labels or of the moderation services' labels")));
        }
        let Some(service) = &self.labels.service else {
            return self.label_add_here(subject, val).await;
        };
        if let Some(words) = service.refused_before(subject, val, true) {
            return Ok(Outcome::Failed(words));
        }
        Ok(match service.send(&self.pool, id.unwrap_or(0), actor.label(), Event::add(val), subject, val).await {
            Sent::Done(result) => Outcome::Done(result),
            Sent::Failed(result) => Outcome::FailedWith(result),
            Sent::OutOfScope(mut result) => {
                let Outcome::Done(local) = self.label_add_here(subject, val).await? else {
                    return Err("applying the label here failed".to_string());
                };
                result["added"] = local["added"].clone();
                Outcome::Done(result)
            }
        })
    }

    /// Prism's own label: its row, and Refract told.
    async fn label_add_here(&self, subject: &str, val: &str) -> Result<Outcome, String> {
        let n = sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, $2) ON CONFLICT (subject, val) DO NOTHING")
            .bind(subject)
            .bind(val)
            .execute(&self.pool)
            .await
            .map_err(|e| e.to_string())?
            .rows_affected();
        self.refract_label_changed(subject).await?;
        Ok(Outcome::Done(json!({ "subject": subject, "val": val, "added": n > 0 })))
    }

    async fn label_remove(&self, id: Option<i64>, subject: &str, val: &str, source: Option<&str>, actor: &Actor) -> Result<Outcome, String> {
        use crate::moderation::label_service::{Event, Sent};

        let service = match (&self.labels.service, source) {
            (None, _) | (Some(_), Some("own")) => return self.label_remove_here(subject, val).await,
            (Some(s), _) => s,
        };
        if let Some(words) = service.refused_before(subject, val, false) {
            return Ok(Outcome::Failed(words));
        }
        // The CLI has no row to choose by: Prism's own goes first, then the
        // request, and the result says both.
        let local = if source.is_none() {
            let Outcome::Done(v) = self.label_remove_here(subject, val).await? else {
                return Err("removing the label here failed".to_string());
            };
            Some(v["removed"].as_bool().unwrap_or(false))
        } else {
            None
        };
        let with_local = |mut v: Value| {
            if let Some(removed) = local {
                v["localRemoved"] = json!(removed);
            }
            v
        };
        Ok(match service.send(&self.pool, id.unwrap_or(0), actor.label(), Event::remove(val), subject, val).await {
            Sent::Done(result) => Outcome::Done(with_local(result)),
            Sent::Failed(result) | Sent::OutOfScope(result) => Outcome::FailedWith(with_local(result)),
        })
    }

    /// `label service check`: the check, run now.
    async fn label_service_check(&self) -> Result<Outcome, String> {
        let Some(service) = &self.labels.service else {
            return Ok(Outcome::Failed("No label service is set: Prism applies its own labels.".to_string()));
        };
        let state = service.check(&self.pool).await;
        let words = state.words(&service.name(), service.key.did());
        let value = serde_json::to_value(&state).map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({"check": value, "words": words})))
    }

    async fn label_remove_here(&self, subject: &str, val: &str) -> Result<Outcome, String> {
        let n = sqlx::query("DELETE FROM labels WHERE subject = $1 AND val = $2")
            .bind(subject)
            .bind(val)
            .execute(&self.pool)
            .await
            .map_err(|e| e.to_string())?
            .rows_affected();
        self.refract_label_changed(subject).await?;
        Ok(Outcome::Done(json!({ "subject": subject, "val": val, "removed": n > 0 })))
    }

    /// A local label on a DID makes its Refract row due now (refract design
    /// §4.4, §9): a local takedown takes it out of R at the next check.
    async fn refract_label_changed(&self, subject: &str) -> Result<(), String> {
        if !is_did(subject) {
            return Ok(());
        }
        let dids = [subject.to_string()];
        match &self.refract {
            Some(r) => r.make_due(&dids).await,
            None => crate::refract::make_due(&self.pool, &dids).await,
        }
        .map(|_| ())
        .map_err(|e| e.to_string())
    }

    /// `refract check <did>` (refract design §9): a DID with a row the
    /// checker checks is made due now; any other (a rejected one too) is
    /// made a candidate, when a listed community hosts it.
    async fn refract_check(&self, did: &str) -> Result<Outcome, String> {
        let Some(r) = &self.refract else {
            return Ok(Outcome::Failed("Refract is not running".to_string()));
        };
        if !r.enabled() {
            return Ok(Outcome::Failed("refract.enabled is off".to_string()));
        }
        if r.make_due(&[did.to_string()]).await.map_err(|e| e.to_string())? > 0 {
            return Ok(Outcome::Done(json!({ "did": did, "due": true })));
        }
        let info = match r.resolver().resolve_info(did, crate::identity::ResolveIntent::Lookup).await {
            Ok(info) => info,
            Err(e) => return Ok(Outcome::Failed(format!("{did} did not resolve: {e}"))),
        };
        let Some(host) = info.pds_endpoint.as_deref().and_then(crate::constellation::matcher::pds_host) else {
            return Ok(Outcome::Failed(format!("{did} has no PDS endpoint")));
        };
        if !r.insert_candidate(did, &host, "admin").await.map_err(|e| e.to_string())? {
            return Ok(Outcome::Failed(format!("no enabled community hosts {host}, or {did} is being purged")));
        }
        let state: Option<String> = sqlx::query_scalar("SELECT state FROM refract_dids WHERE did = $1")
            .bind(did)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({ "did": did, "state": state })))
    }

    /// `refract end <did> [--reason]` (refract design §9): the operator's
    /// removal. A restored account ends; a candidate or a rejected one is
    /// dropped. Either is remembered, so only an operator adds it again.
    async fn refract_end(&self, did: &str, reason: Option<&str>, actor: &Actor) -> Result<Outcome, String> {
        let Some(r) = &self.refract else {
            return Ok(Outcome::Failed("Refract is not running".to_string()));
        };
        match r.remove(did, reason.unwrap_or("admin"), actor.label()).await.map_err(|e| e.to_string())? {
            crate::refract::Removed::Ending => Ok(Outcome::Done(json!({ "did": did, "state": "ending" }))),
            crate::refract::Removed::Dropped => Ok(Outcome::Done(json!({ "did": did, "state": "removed" }))),
            crate::refract::Removed::AlreadyEnding => Ok(Outcome::Failed(format!("{did} is already being removed"))),
            crate::refract::Removed::Unknown => Ok(Outcome::Failed(format!("{did} is not known to Refract"))),
        }
    }

    /// `refract keep` / `unkeep <scope>` (refract design §4.6, §9).
    async fn refract_keep(&self, scope: &str, keep: bool) -> Result<Outcome, String> {
        if crate::refract::Refract::keep(&self.pool, scope, keep).await.map_err(|e| e.to_string())? {
            Ok(Outcome::Done(json!({ "scope": scope, "keep": keep })))
        } else {
            Ok(Outcome::Failed(format!("no pending scope {scope}")))
        }
    }

    /// `scope rebuild` (scope-recency design §3.3): a dry run computes the
    /// next sweep's counts inline (read-only); a real one runs one sweep,
    /// after any sweep already running and with the same cap and pacing,
    /// then the counts repair, as its own task, and the command is done at
    /// once.
    async fn scope_rebuild(&self, dry_run: bool) -> Result<Outcome, String> {
        if dry_run {
            let r = self.rebuild.sweep(true).await.map_err(|e| e.to_string())?;
            let by_reasons: serde_json::Map<String, serde_json::Value> =
                r.would_purge_by_reasons.iter().map(|(bits, n)| (bits.to_string(), json!(n))).collect();
            return Ok(Outcome::Done(json!({
                "dry_run": true, "justified": r.justified, "would_add": r.added, "would_purge": r.candidates,
                "would_purge_by_reasons": by_reasons, "sweeps": r.sweeps_needed(self.rebuild.max_purges()),
            })));
        }
        let rebuild = self.rebuild.clone();
        tokio::spawn(async move {
            if let Err(error) = rebuild.sweep(false).await {
                tracing::error!(event = "scope_sweep_failed", %error, "admin scope rebuild failed");
                return;
            }
            if let Err(error) = rebuild.repair_counts().await {
                tracing::error!(event = "scope_rebuild_failed", %error, "admin scope rebuild: counts repair failed");
            }
        });
        Ok(Outcome::Done(json!({ "dry_run": false, "scheduled": "scope_sweep" })))
    }

    /// `backfill <did> [--depth]`: enqueue and return the job key. The
    /// default depth is `member` for a member, `scope` otherwise.
    async fn backfill(&self, did: &str, depth: Option<Depth>) -> Result<Outcome, String> {
        let depth = match depth {
            Some(d) => d,
            None if self.scope.read_guard().await.is_member(did) => Depth::Member,
            None => Depth::Scope,
        };
        let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
        jobs::enqueue(&mut conn, did, depth).await.map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({ "jobs": [{ "did": did, "depth": depth.as_str() }] })))
    }

    /// `resync --private-and-members` records a gap and runs the §6.11.4 gap
    /// transaction: readiness cleared, `authz` for every tracked DID and
    /// `resync` for every member.
    async fn resync(&self) -> Result<Outcome, String> {
        let snapshot = self.scope.snapshot().await;
        let epoch = gap::run_gap_transaction(&self.pool, &self.scope, self.private.as_ref(), GapCause::Operator, false)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Outcome::Done(json!({
            "gap_epoch": epoch,
            "authz_jobs": snapshot.tracked().len(),
            "resync_jobs": snapshot.members.len()
        })))
    }

    /// `deadletter replay <id>`: re-fetch exactly that `repo`/`path` from the
    /// PDS (§5.9: `getLatestCommit` first, then `getRecord`) and run it through
    /// the normal write path. The dead letter stays listed; `drop` removes it.
    async fn deadletter_replay(&self, id: &str) -> Result<Outcome, String> {
        let mut redis = self.redis.clone();
        let entries: Vec<(String, Vec<(String, String)>)> = redis::cmd("XRANGE")
            .arg(&self.dead_letter_stream)
            .arg(id)
            .arg(id)
            .query_async(&mut redis)
            .await
            .map_err(|e| e.to_string())?;
        let Some((_, fields)) = entries.into_iter().next() else {
            return Ok(Outcome::Failed(format!("no dead letter {id}")));
        };
        let get = |k: &str| fields.iter().find(|(f, _)| f == k).map(|(_, v)| v.clone()).unwrap_or_default();
        let (repo, path) = (get("repo"), get("path"));
        let Some((collection, rkey)) = path.split_once('/').filter(|_| is_did(&repo)) else {
            return Ok(Outcome::Failed("unparseable entry: no repo/path to replay".to_string()));
        };
        let indexed = match index_record(self.source.as_ref(), &self.writer, &repo, collection, rkey, self.deterministic_attempts, true).await {
            Ok(i) => i,
            Err(e @ IndexError::Write(_)) => return Ok(Outcome::Failed(format!("replay failed: {e}"))),
            Err(e) => return Err(e.to_string()),
        };
        let (rev, status) = (indexed.rev, indexed.status.as_str());
        Ok(Outcome::Done(json!({ "id": id, "repo": repo, "path": path, "rev": rev, "status": status })))
    }

    async fn deadletter_drop(&self, id: &str) -> Result<Outcome, String> {
        let mut redis = self.redis.clone();
        let n: i64 = redis::cmd("XDEL")
            .arg(&self.dead_letter_stream)
            .arg(id)
            .query_async(&mut redis)
            .await
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(Outcome::Failed(format!("no dead letter {id}")));
        }
        Ok(Outcome::Done(json!({ "id": id, "dropped": true })))
    }

    /// `deadletter sweep [--dry-run]` (actionable-warnings design §6.6): read
    /// the dead-letter stream a page at a time and remove every whole-entry
    /// letter (no path) whose payload was kept whole and that the firehose
    /// would now drop, deciding as it does with the scope sets as they are
    /// now. Op letters, truncated and unreadable ones are kept.
    async fn deadletter_sweep(&self, dry_run: bool) -> Result<Outcome, String> {
        let mut redis = self.redis.clone();
        let (mut examined, mut removed, mut kept) = (0u64, 0u64, 0u64);
        let mut start = "-".to_string();
        loop {
            let reply: redis::Value = redis::cmd("XRANGE")
                .arg(&self.dead_letter_stream)
                .arg(&start)
                .arg("+")
                .arg("COUNT")
                .arg(SWEEP_PAGE)
                .query_async(&mut redis)
                .await
                .map_err(|e| e.to_string())?;
            let redis::Value::Array(items) = reply else {
                return Err("unexpected XRANGE reply".to_string());
            };
            let entries = items.into_iter().map(crate::firehose::stream::parse_entry).collect::<Result<Vec<_>, _>>()?;
            let Some(last) = entries.last().map(|e| e.id.clone()) else {
                break;
            };
            let mut gone = Vec::new();
            for e in &entries {
                examined += 1;
                if self.would_drop(e).await {
                    gone.push(e.id.clone());
                } else {
                    kept += 1;
                }
            }
            removed += gone.len() as u64;
            if !dry_run && !gone.is_empty() {
                let _: i64 = redis::cmd("XDEL").arg(&self.dead_letter_stream).arg(&gone).query_async(&mut redis).await.map_err(|e| e.to_string())?;
            }
            if entries.len() < SWEEP_PAGE {
                break;
            }
            start = format!("({last}");
        }
        Ok(Outcome::Done(json!({ "examined": examined, "removed": removed, "kept": kept, "dry_run": dry_run })))
    }

    /// Whether the firehose would now drop this dead letter's entry.
    async fn would_drop(&self, letter: &crate::firehose::stream::StreamEntry) -> bool {
        use crate::firehose::stream::{Readable, StreamEntry, decode, readable_despite};
        if !letter.field("path").unwrap_or_default().is_empty() {
            return false;
        }
        let Some(data) = letter.raw("data_prefix") else {
            return false;
        };
        if letter.field("data_len").and_then(|n| n.parse::<usize>().ok()) != Some(data.len()) {
            return false;
        }
        let entry = StreamEntry {
            id: letter.id.clone(),
            fields: Some(vec![
                ("type".to_string(), letter.raw("type").unwrap_or_default().to_vec()),
                ("data".to_string(), data.to_vec()),
            ]),
        };
        if decode(&entry).is_ok() {
            return false;
        }
        match readable_despite(&entry) {
            Some(Readable::NotADid) => true,
            Some(Readable::Commit { repo, ops }) => !self.writer.would_write(&repo, &ops).await,
            None => false,
        }
    }
}

/// Dead letters read per `XRANGE` by `deadletter sweep`.
pub const SWEEP_PAGE: usize = 500;

#[cfg(test)]
mod tests {
    use super::*;

    const DID: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn rows_round_trip() {
        for cmd in [
            AdminCommand::DeadletterSweep { dry_run: true },
            AdminCommand::DeadletterSweep { dry_run: false },
            AdminCommand::MemberAdd { did: DID.into() },
            AdminCommand::MemberRemove { did: DID.into(), not_sanction: false },
            AdminCommand::MemberRemove { did: DID.into(), not_sanction: true },
            AdminCommand::InvitesSet { did: DID.into(), off: true },
            AdminCommand::InvitesSet { did: DID.into(), off: false },
            AdminCommand::InvitesInvalidate { did: DID.into(), code: None },
            AdminCommand::InvitesInvalidate { did: DID.into(), code: Some("ABCD2345WXYZ".into()) },
            AdminCommand::InvitesGrant { did: DID.into(), count: 3 },
            AdminCommand::InvitesDisableBranch { did: DID.into(), codes: true },
            AdminCommand::MemberDeny { did: DID.into(), reason: Some("spam".into()) },
            AdminCommand::MemberDeny { did: DID.into(), reason: None },
            AdminCommand::MemberAllow { did: DID.into() },
            AdminCommand::LabelAdd {
                subject: format!("at://{DID}/app.bsky.feed.post/3k"),
                val: "!hide".into(),
            },
            AdminCommand::LabelRemove {
                subject: DID.into(),
                val: "porn".into(),
                source: None,
            },
            AdminCommand::LabelRemove {
                subject: DID.into(),
                val: "porn".into(),
                source: Some("service".into()),
            },
            AdminCommand::ScopeRebuild { dry_run: true },
            AdminCommand::Backfill {
                did: DID.into(),
                depth: Some(Depth::Authz),
            },
            AdminCommand::Backfill { did: DID.into(), depth: None },
            AdminCommand::Resync,
            AdminCommand::DeadletterReplay { id: "1-0".into() },
            AdminCommand::DeadletterDrop { id: "17-3".into() },
            AdminCommand::FirehoseForgetCap { label: "bsky".into() },
            AdminCommand::MusicRemoveSong { did: DID.into(), song: "s1".into() },
            AdminCommand::MusicSharing { did: DID.into(), off: true },
            AdminCommand::MusicGrant { did: DID.into() },
            AdminCommand::MusicRevoke { did: DID.into() },
            AdminCommand::RaisedLimitsAdd { did: DID.into() },
            AdminCommand::RaisedLimitsRemove { did: DID.into() },
            AdminCommand::UmbraeBan { did: DID.into() },
            AdminCommand::UmbraeUnban { did: DID.into() },
        ] {
            let (command, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(command, &args), Ok(cmd));
        }
        assert!(AdminCommand::parse("music sharing", &json!({"did": DID})).is_err());
        assert!(AdminCommand::parse("music remove-song", &json!({"did": DID, "song": ""})).is_err());
        assert!(AdminCommand::parse("firehose forget-cap", &json!({"label": ""})).is_err());
        assert!(AdminCommand::parse("firehose forget-cap", &json!({"label": "two words"})).is_err());
    }

    #[test]
    fn invalid_commands_are_rejected() {
        assert!(AdminCommand::parse("member add", &json!({"did": "bob"})).is_err());
        // The Farsight commands round-trip, and neither waits on a purge.
        for cmd in [
            AdminCommand::FarsightStatus,
            AdminCommand::FarsightPrime { did: DID.to_string(), force: true },
            AdminCommand::FarsightForget { did: DID.to_string() },
        ] {
            let (name, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(name, &args), Ok(cmd.clone()));
            assert_eq!(cmd.did(), None);
        }
        assert!(AdminCommand::parse("farsight prime", &json!({"did": "bob"})).is_err());
        // `lists sync` takes a list's at-uri and waits on its owner's purge.
        let sync = AdminCommand::ListsSync { uri: format!("at://{DID}/app.bsky.graph.list/3k") };
        let (name, args) = sync.to_row();
        assert_eq!(AdminCommand::parse(name, &args), Ok(sync.clone()));
        assert_eq!(sync.did(), Some(DID));
        assert!(AdminCommand::parse("lists sync", &json!({"uri": format!("at://{DID}/app.bsky.feed.post/3k")})).is_err());
        assert!(AdminCommand::parse("lists sync", &json!({"uri": DID})).is_err());
        // Any well-formed value parses; the run decides whether it may be
        // added.
        assert!(AdminCommand::parse("label add", &json!({"subject": DID, "val": "spam"})).is_ok());
        assert!(AdminCommand::parse("label add", &json!({"subject": DID, "val": "BAD!"})).is_err());
        assert!(AdminCommand::parse("label remove", &json!({"subject": DID, "val": "has space"})).is_err());
        assert!(AdminCommand::parse("label add", &json!({"subject": "https://x", "val": "porn"})).is_err());
        assert!(AdminCommand::parse("backfill", &json!({"did": DID, "depth": "deep"})).is_err());
        assert!(AdminCommand::parse("deadletter drop", &json!({"id": "x"})).is_err());
        assert!(AdminCommand::parse("purge everything", &json!({})).is_err());
        // The public-indexing commands round-trip, wait on no purge, and
        // refuse an unknown value.
        for cmd in [
            AdminCommand::IndexingPublicScope { value: ScopeValue::KryphocronOnly },
            AdminCommand::IndexingPublicScope { value: ScopeValue::Community },
            AdminCommand::IndexingPublicScope { value: ScopeValue::Full },
            AdminCommand::IndexingStatus,
            AdminCommand::FullTrialStart { hours: Some(Float(0.5)), max_added_gb: None, end_below_free_percent: Some(5), history: false, end_on_lag: Some(false), trim_margin_minutes: Some(20) },
            AdminCommand::FullTrialEnd,
            AdminCommand::FullTrialKeep,
            AdminCommand::FullTrialBounds { hours: None, max_added_gb: Some(Float(0.2)), end_below_free_percent: None },
            AdminCommand::FullTrialCheck,
            AdminCommand::FullTrialDismiss,
            AdminCommand::FullTrialStatus,
            AdminCommand::FullComplete { group: None },
            AdminCommand::FullComplete { group: Some("likes".into()) },
        ] {
            let (name, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(name, &args), Ok(cmd.clone()));
            assert_eq!(cmd.did(), None);
        }
        assert!(AdminCommand::parse("indexing full-trial start", &json!({"hours": 0})).is_err());
        assert!(AdminCommand::parse("indexing full-trial bounds", &json!({"end_below_free_percent": 101})).is_err());
        assert!(AdminCommand::parse("indexing full-complete", &json!({"group": "everything"})).is_err());
        assert!(AdminCommand::parse("indexing public-scope", &json!({"value": "everything"})).is_err());
        // The operator commands (admin-ui design §11) round-trip and wait
        // on no purge; arguments are checked as the design says.
        for cmd in [
            AdminCommand::OperatorAdd { input: DID.into(), note: Some("me".into()), add_host: true },
            AdminCommand::OperatorAdd { input: "alice.example.com".into(), note: None, add_host: false },
            AdminCommand::OperatorRemove { did: DID.into() },
            AdminCommand::OperatorHostAdd { pattern: "*.host.bsky.network".into() },
            AdminCommand::OperatorHostRemove { pattern: "pds.example.com".into() },
        ] {
            let (name, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(name, &args), Ok(cmd.clone()));
            assert_eq!(cmd.did(), None);
        }
        for (name, args) in [
            ("operator add", json!({"input": "https://pds.example.com"})),
            ("operator add", json!({"input": "Alice.Example.com"})),
            ("operator add", json!({"input": DID, "note": "x".repeat(MAX_NOTE + 1)})),
            ("operator remove", json!({"did": "alice"})),
            ("operator host add", json!({"pattern": "PDS.example.com"})),
            ("operator host add", json!({"pattern": "https://pds.example.com"})),
            ("operator host remove", json!({"pattern": "*.*.example"})),
        ] {
            assert!(AdminCommand::parse(name, &args).is_err(), "{name} {args}");
        }
        // `settings set` and `restart` (admin-ui design §11) round-trip and
        // wait on no purge; only registry keys, each once, with a version.
        for cmd in [
            AdminCommand::SettingsSet {
                changes: vec![
                    Change { key: "threadlens.access".into(), value: Some(json!("members")), base_version: 3 },
                    Change { key: "constellation.networks[bluesky].background_burst".into(), value: None, base_version: 1 },
                    Change { key: "honest_501.public_off_message".into(), value: Some(Value::Null), base_version: 0 },
                ],
            },
            AdminCommand::Restart,
        ] {
            let (name, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(name, &args), Ok(cmd.clone()));
            assert_eq!(cmd.did(), None);
        }
        for args in [
            json!({"changes": []}),
            json!({"changes": [{"key": "http.bind", "value": "0.0.0.0:1", "base_version": 0}]}),
            json!({"changes": [{"key": "indexing.public_scope", "value": "kryphocron_only", "base_version": 0}]}),
            json!({"changes": [{"key": "threadlens.access", "value": "members"}]}),
            json!({"changes": [{"key": "threadlens.access", "value": "members", "reset": true, "base_version": 0}]}),
            json!({"changes": [{"key": "threadlens.access", "value": "a", "base_version": 0}, {"key": "threadlens.access", "value": "b", "base_version": 0}]}),
        ] {
            assert!(AdminCommand::parse("settings set", &args).is_err(), "{args}");
        }
        // `refract` (refract design §9).
        for cmd in [
            AdminCommand::RefractCheck { did: DID.into() },
            AdminCommand::RefractEnd { did: DID.into(), reason: Some("operator".into()) },
            AdminCommand::RefractEnd { did: DID.into(), reason: None },
            AdminCommand::RefractKeep { scope: "feature".into(), keep: true },
            AdminCommand::RefractKeep { scope: "entry:0a1b".into(), keep: false },
        ] {
            let (name, args) = cmd.to_row();
            assert_eq!(AdminCommand::parse(name, &args), Ok(cmd.clone()));
        }
        assert_eq!(AdminCommand::RefractCheck { did: DID.into() }.did(), Some(DID));
        assert!(AdminCommand::parse("refract keep", &json!({"scope": "entry:xyz", "keep": true})).is_err());
        assert!(AdminCommand::parse("refract check", &json!({"did": "bob"})).is_err());
    }

    #[test]
    fn per_did_keys() {
        let label = AdminCommand::LabelAdd {
            subject: format!("at://{DID}/app.bsky.feed.post/3k"),
            val: "porn".into(),
        };
        assert_eq!(label.did(), Some(DID));
        assert_eq!(AdminCommand::Resync.did(), None);
        // `deny` and `allow` keep their order with `add` (membership
        // design §5.3).
        assert_eq!(AdminCommand::MemberDeny { did: DID.into(), reason: None }.did(), Some(DID));
        assert_eq!(AdminCommand::MemberAllow { did: DID.into() }.did(), Some(DID));
        assert!(AdminCommand::parse("member deny", &json!({"did": DID, "reason": 7})).is_err());
        assert!(AdminCommand::parse("member allow", &json!({"did": "bob"})).is_err());
    }
}
