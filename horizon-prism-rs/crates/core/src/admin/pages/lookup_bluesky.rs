//! Look up's check of how Bluesky's public AppView shows an account,
//! against what the account's own server holds. Bluesky can leave an
//! account out of its answers with no label anywhere, so Prism compares:
//! the server's repository status and recent posts; Bluesky's profile,
//! search, typeahead, posts and the threads of a few replies; Farsight for
//! blocks. Ordinary causes are ruled out first, and "appears hidden" is
//! always Prism's reading, never a fact Bluesky states.
//!
//! The check runs only from its own request, signed out, through its own
//! client: no account's sign-in or token, no header of any request. At most
//! 2 calls to the account's server, 9 to Bluesky and one to Farsight; two
//! checks at once; 20 seconds in all. Results are kept 10 minutes in
//! memory, by subject, and nothing is stored.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio::sync::Semaphore;
use tokio::time::Instant as Deadline;

use super::when;
use crate::appview_clients::{AppViewAuth, AppViewClient};
use crate::farsight::client::FarsightClient;
use crate::net::{BodyCap, NetClient, RequestOptions};
use crate::xrpc::pools::BackgroundBucket;

/// `lookup_bluesky_checks_total{verdict}`.
pub const METRIC_CHECKS: &str = "lookup_bluesky_checks_total";
/// `lookup_bluesky_calls_total{call, outcome}`: `ok`, `failed`, `limited`.
pub const METRIC_CALLS: &str = "lookup_bluesky_calls_total";
/// `lookup_bluesky_check_seconds`.
pub const METRIC_SECONDS: &str = "lookup_bluesky_check_seconds";

/// One call's timeout.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(5);
/// The whole check's limit.
pub const CHECK_LIMIT: Duration = Duration::from_secs(20);
/// How long a result is kept.
pub const KEPT_FOR: Duration = Duration::from_secs(600);
/// Results kept at most.
pub const KEPT_MAX: u64 = 1000;
/// "Check again" runs again only past this age.
pub const AGAIN_AFTER: Duration = Duration::from_secs(60);
/// Checks at once.
pub const AT_ONCE: usize = 2;
/// Bluesky calls in a burst.
const BURST: u32 = 10;
/// Replies whose threads are read, at most.
pub const REPLIES: usize = 5;
/// Other posts asked for, at most.
const OTHER_POSTS: usize = 5;
/// Thread reads at once.
const THREADS_AT_ONCE: usize = 3;
/// A thread with more replies than this is not counted.
const MAX_REPLY_COUNT: u64 = 100;

/// Whether blocks stand between an account and others: Farsight, in
/// Prism.
#[async_trait]
pub trait Blocks: Send + Sync {
    /// The accounts of `others` with a block between them and `actor`, in
    /// either direction.
    ///
    /// # Errors
    ///
    /// Why there was no answer.
    async fn between(&self, actor: &str, others: &[String]) -> Result<HashSet<String>, String>;
}

#[async_trait]
impl Blocks for FarsightClient {
    async fn between(&self, actor: &str, others: &[String]) -> Result<HashSet<String>, String> {
        let answer = self.check_blocks(actor, others, CALL_TIMEOUT).await.map_err(|e| format!("{e:?}"))?;
        if !answer.malformed.is_empty() {
            return Err("part of its answer could not be read".to_string());
        }
        Ok(answer.pairs.into_iter().filter(|(_, p)| p.any_block()).map(|(d, _)| d).collect())
    }
}

/// The account checked: its DID, its handle when checked both ways, its
/// server, and the record looked up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub did: String,
    pub handle: Option<String>,
    pub pds: Option<String>,
    pub record: Option<String>,
}

/// A probe's answer, or why there was none.
pub type Probe<T> = Result<T, String>;

/// What the account's server says of its repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repo {
    pub active: bool,
    pub status: Option<String>,
}

/// One of the account's own posts, from its server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Own {
    pub uri: String,
    pub time: Option<DateTime<Utc>>,
    pub parent: Option<String>,
    pub root: Option<String>,
}

/// How Bluesky answers for the profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Profile {
    Served { labels: Vec<String>, indexed: Option<DateTime<Utc>> },
    NotFound,
    Takedown,
    Deactivated,
}

/// A failed Bluesky call: its error, and whether Bluesky was limiting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub error: String,
    pub limited: bool,
}

/// What Bluesky returns of one post.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct View {
    pub labels: Vec<String>,
    pub reply_count: Option<u64>,
    /// The thread's reply rules: whether `allow` is set, and the replies
    /// its author hid.
    pub gate: Option<(bool, Vec<String>)>,
    pub parent: Option<String>,
    pub root: Option<String>,
}

/// A parent's thread as Bluesky returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thread {
    /// Whether the parent came back as a post.
    pub found: bool,
    pub reply_count: Option<u64>,
    /// Its replies: (URI, author).
    pub replies: Vec<(String, String)>,
}

/// Everything the probes found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub repo: Probe<Repo>,
    pub posts: Probe<Vec<Own>>,
    pub profile: Result<Profile, Failure>,
    /// `None` when not asked.
    pub search: Option<Probe<bool>>,
    pub typeahead: Option<Probe<bool>>,
    pub views: Probe<HashMap<String, View>>,
    /// By parent URI.
    pub threads: HashMap<String, Probe<Thread>>,
    /// `None` without Farsight, or when nothing needed it.
    pub blocks: Option<Probe<HashSet<String>>>,
    pub farsight: bool,
    /// The replies chosen, newest first.
    pub replies: Vec<Own>,
}

/// The verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Unknown,
    Explained,
    Withheld,
    Absent,
    AppearsHidden,
    Partly,
    Shown,
}

impl Verdict {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Explained => "explained",
            Self::Withheld => "withheld",
            Self::Absent => "absent",
            Self::AppearsHidden => "appears_hidden",
            Self::Partly => "partly",
            Self::Shown => "shown",
        }
    }

    /// The class the card's headline takes.
    #[must_use]
    pub fn class(self) -> &'static str {
        match self {
            Self::AppearsHidden | Self::Withheld => "bad",
            Self::Partly | Self::Absent => "warn",
            Self::Unknown | Self::Explained | Self::Shown => "",
        }
    }
}

/// What the check concluded and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub verdict: Verdict,
    pub headline: String,
    /// Under `appears_hidden` and `partly`: that this is Prism's reading.
    pub caveat: Option<String>,
    pub evidence: Vec<String>,
    pub counted: usize,
    pub missing: usize,
    /// The probes that had no answer.
    pub failed: Vec<&'static str>,
}

/// A result kept for its subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    pub at: DateTime<Utc>,
    pub host: String,
    pub outcome: Outcome,
}

impl Kept {
    /// The footer: when, through what, signed out.
    #[must_use]
    pub fn footer(&self) -> String {
        format!("Checked {} through {}, signed out. Prism sent no account's sign-in or token.", when(self.at), self.host)
    }
}

/// Why a check did not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Busy;

/// The time a post was made: its record key's TID time, else its
/// `createdAt`.
#[must_use]
pub fn post_time(rkey: &str, created_at: Option<&str>) -> Option<DateTime<Utc>> {
    tid_time(rkey).or_else(|| created_at.and_then(|t| DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&Utc)))
}

/// A TID's time, or `None` when `rkey` is not a TID.
#[must_use]
pub fn tid_time(rkey: &str) -> Option<DateTime<Utc>> {
    const ALPHABET: &[u8] = b"234567abcdefghijklmnopqrstuvwxyz";
    if rkey.len() != 13 {
        return None;
    }
    let mut v: u64 = 0;
    for (i, c) in rkey.bytes().enumerate() {
        let d = ALPHABET.iter().position(|a| *a == c)? as u64;
        if i == 0 && d >= 16 {
            return None;
        }
        v = (v << 5) | d;
    }
    let micros = i64::try_from(v >> 10).ok()?;
    DateTime::from_timestamp_micros(micros)
}

fn rkey_of(uri: &str) -> &str {
    uri.rsplit('/').next().unwrap_or_default()
}

fn author_of(uri: &str) -> Option<&str> {
    uri.strip_prefix("at://")?.split('/').next()
}

/// Why a reply was not counted.
fn not_counted(target: &Target, facts: &Facts, r: &Own) -> Option<&'static str> {
    let Ok(views) = &facts.views else {
        return Some("Bluesky's posts could not be read");
    };
    let Some(view) = views.get(&r.uri) else {
        return Some("Bluesky does not return it");
    };
    if view.labels.iter().any(|l| l.starts_with('!')) {
        return Some("Bluesky labels it");
    }
    let parent = r.parent.as_deref().or(view.parent.as_deref())?;
    let thread = match facts.threads.get(parent) {
        Some(Ok(t)) => t,
        Some(Err(_)) | None => return Some("its thread could not be read"),
    };
    if !thread.found {
        return Some("its parent is not shown");
    }
    let root = r.root.as_deref().or(view.root.as_deref()).unwrap_or(parent);
    let Some(root_view) = views.get(root) else {
        return Some("its thread's first post could not be read");
    };
    if let Some((allow, hidden)) = &root_view.gate {
        if *allow && author_of(root) != Some(target.did.as_str()) {
            return Some("its thread limits who may reply");
        }
        if hidden.contains(&r.uri) {
            return Some("the thread's author hid it");
        }
    }
    let others: Vec<&str> = [author_of(parent), author_of(root)].into_iter().flatten().filter(|a| *a != target.did).collect();
    if !others.is_empty() {
        match &facts.blocks {
            Some(Ok(blocked)) if others.iter().any(|o| blocked.contains(*o)) => return Some("a block stands between them"),
            Some(Ok(_)) => {}
            Some(Err(_)) | None => return Some("blocks could not be checked"),
        }
    }
    let parent_count = thread.reply_count.or_else(|| views.get(parent).and_then(|v| v.reply_count));
    if parent_count.is_some_and(|n| n > MAX_REPLY_COUNT) {
        return Some("its thread has over 100 replies");
    }
    None
}

/// Whether search was asked and may count, and why not.
fn search_counts(target: &Target, facts: &Facts, now: DateTime<Utc>) -> Result<(), &'static str> {
    if target.handle.is_none() {
        return Err("not asked: no handle checked both ways");
    }
    if let Ok(Profile::Served { indexed: Some(t), .. }) = &facts.profile
        && now - *t < chrono::Duration::hours(24)
    {
        return Err("not counted: too new for Bluesky's search");
    }
    Ok(())
}

/// The verdict and its words from what the probes found.
#[must_use]
#[allow(clippy::too_many_lines)]
pub fn assess(target: &Target, facts: &Facts, now: DateTime<Utc>) -> Outcome {
    let mut failed: Vec<&'static str> = Vec::new();
    let mut evidence: Vec<String> = Vec::new();
    // The account's server.
    match &facts.repo {
        Ok(r) if r.active => evidence.push("Its server: the account is active.".to_string()),
        Ok(r) => evidence.push(format!("Its server: the account is not active ({}).", r.status.as_deref().unwrap_or("no status given"))),
        Err(e) => {
            failed.push("getRepoStatus");
            evidence.push(format!("Its server's repository status: no answer ({e})"));
        }
    }
    if let Err(e) = &facts.posts {
        failed.push("listRecords");
        evidence.push(format!("Its server's posts: no answer ({e})"));
    }
    // The profile.
    match &facts.profile {
        Ok(Profile::Served { indexed, .. }) => evidence.push(match indexed {
            Some(t) => format!("Profile: served (indexed {})", when(*t)),
            None => "Profile: served".to_string(),
        }),
        Ok(Profile::NotFound) => evidence.push("Profile: not found".to_string()),
        Ok(Profile::Takedown) => evidence.push("Profile: Bluesky answers AccountTakedown".to_string()),
        Ok(Profile::Deactivated) => evidence.push("Profile: Bluesky answers AccountDeactivated".to_string()),
        Err(f) => {
            failed.push("getProfile");
            evidence.push(format!("Profile: no answer ({})", f.error));
        }
    }
    // Search.
    let handle = target.handle.clone().unwrap_or_default();
    let counts = search_counts(target, facts, now);
    let found = match (&facts.search, &facts.typeahead) {
        (Some(Ok(a)), Some(Ok(b))) => Some(*a || *b),
        (Some(Ok(true)), _) | (_, Some(Ok(true))) => Some(true),
        _ => None,
    };
    for (probe, name) in [(&facts.search, "searchActors"), (&facts.typeahead, "searchActorsTypeahead")] {
        if let Some(Err(e)) = probe {
            failed.push(name);
            evidence.push(format!("{name}: no answer ({e})"));
        }
    }
    let search_counted = counts.is_ok() && found.is_some();
    match (&counts, found) {
        (Err(why), _) => evidence.push(format!("Search: {why}")),
        (Ok(()), Some(true)) => evidence.push(format!("Search for @{handle}: found")),
        (Ok(()), Some(false)) => evidence.push(format!("Search for @{handle}: not among the first 25 results, nor in typeahead")),
        (Ok(()), None) => {}
    }
    // Posts.
    let theirs: Vec<&String> = facts.views.as_ref().map(|v| v.keys().filter(|u| author_of(u) == Some(target.did.as_str())).collect()).unwrap_or_default();
    if let Err(e) = &facts.views {
        failed.push("getPosts");
        evidence.push(format!("getPosts: no answer ({e})"));
    }
    // Replies.
    let mut reasons: Vec<(&'static str, usize)> = Vec::new();
    let (mut counted, mut with_control, mut without_control) = (0usize, 0usize, 0usize);
    for r in &facts.replies {
        if let Some(why) = not_counted(target, facts, r) {
            match reasons.iter_mut().find(|(w, _)| *w == why) {
                Some((_, n)) => *n += 1,
                None => reasons.push((why, 1)),
            }
            continue;
        }
        counted += 1;
        let parent = r.parent.as_deref().or_else(|| facts.views.as_ref().ok().and_then(|v| v.get(&r.uri)).and_then(|v| v.parent.as_deref())).unwrap_or_default();
        if let Some(Ok(t)) = facts.threads.get(parent)
            && !t.replies.iter().any(|(u, _)| *u == r.uri)
        {
            if t.replies.iter().any(|(_, a)| *a != target.did) {
                with_control += 1;
            } else {
                without_control += 1;
            }
        }
    }
    let missing = with_control + without_control;
    if facts.threads.values().any(Result::is_err) {
        failed.push("getPostThread");
    }
    if matches!(facts.blocks, Some(Err(_))) {
        failed.push("checkBlocks");
    }
    if counted > 0 {
        let mut line = format!("Replies: {missing} of {counted} checked replies are missing from their threads, though Bluesky returns each when asked for it");
        if without_control > 0 {
            line.push_str(&format!(" ({without_control} of them in threads that list no other reply)"));
        }
        evidence.push(line);
    }
    if !reasons.is_empty() {
        let n: usize = reasons.iter().map(|(_, n)| n).sum();
        let list: Vec<String> = reasons.iter().map(|(w, n)| format!("{w}: {n}")).collect();
        evidence.push(format!("Not counted: {n} {} ({})", if n == 1 { "reply" } else { "replies" }, list.join("; ")));
    }
    if !facts.farsight && !facts.replies.is_empty() {
        evidence.push("Farsight is not set up here, so only replies in the account's own threads count.".to_string());
    }

    // The verdict: the first that matches.
    let profile_labels: Vec<String> = match &facts.profile {
        Ok(Profile::Served { labels, .. }) => labels.clone(),
        _ => Vec::new(),
    };
    let active = matches!(&facts.repo, Ok(r) if r.active);
    let s_profile = matches!(facts.profile, Ok(Profile::NotFound)) && active && !theirs.is_empty();
    let s_search = search_counted && found == Some(false);
    let s_replies = counted >= 2 && with_control >= 2 && with_control * 2 >= counted;
    let s_one = missing >= 1;
    let (verdict, headline) = if let Err(f) = &facts.profile {
        let words = if f.limited {
            "Bluesky's AppView is limiting Prism's requests just now; try again in a few minutes.".to_string()
        } else {
            format!("Bluesky's AppView did not answer ({}). Nothing is known about how it shows this account; try again later.", f.error)
        };
        (Verdict::Unknown, words)
    } else if let (Err(e), Err(_)) = (&facts.repo, &facts.posts) {
        (Verdict::Unknown, format!("Its server did not answer ({e}), so there is nothing to compare."))
    } else if matches!(&facts.repo, Ok(r) if !r.active) || matches!(facts.profile, Ok(Profile::Deactivated)) {
        (Verdict::Explained, "Bluesky leaves it out for a usual reason: it is switched off or gone at its server.".to_string())
    } else if profile_labels.iter().any(|l| l == "!no-unauthenticated") {
        (Verdict::Explained, "Bluesky leaves it out for a usual reason: it asks apps not to show it to signed-out people, and Prism asks signed out.".to_string())
    } else if matches!(facts.profile, Ok(Profile::Takedown)) {
        (Verdict::Withheld, "Bluesky's AppView withholds it openly: it answers AccountTakedown.".to_string())
    } else if let Some(val) = profile_labels.iter().find(|l| *l == "!takedown" || *l == "!suspend") {
        (Verdict::Withheld, format!("Bluesky's AppView withholds it openly: it applies the label {val}."))
    } else if matches!(facts.profile, Ok(Profile::NotFound)) && facts.views.is_ok() && theirs.is_empty() {
        (Verdict::Absent, "Bluesky's AppView has nothing of this account: its server may not be one Bluesky reads, or it was never indexed.".to_string())
    } else if s_profile || (s_search && s_replies) || (counted >= 3 && with_control == counted) {
        (Verdict::AppearsHidden, "Appears hidden by Bluesky's AppView.".to_string())
    } else if s_search || s_one {
        (Verdict::Partly, "Some of Bluesky's public answers leave it out.".to_string())
    } else if (search_counted && found == Some(true)) || (counted >= 1 && missing == 0) {
        (Verdict::Shown, "Bluesky's AppView shows it as usual, as far as these checks see.".to_string())
    } else {
        let why = if search_counted { "there were no replies to compare" } else { "there were no replies to compare and search was not asked" };
        (Verdict::Unknown, format!("Prism could not tell: {why}."))
    };
    let caveat = matches!(verdict, Verdict::AppearsHidden | Verdict::Partly)
        .then(|| "This is Prism's reading of Bluesky's public answers. Bluesky does not say so, and no label marks it.".to_string());
    Outcome { verdict, headline, caveat, evidence, counted, missing, failed }
}

/// Bluesky's "not found" for a profile, read as Refract's rule 4 reads it.
fn profile_answer(status: u16, body: &Value) -> Option<Profile> {
    let error = body.get("error").and_then(Value::as_str).unwrap_or_default();
    let message = body.get("message").and_then(Value::as_str).unwrap_or_default().to_ascii_lowercase();
    match (status, error) {
        (200, _) => Some(Profile::Served {
            labels: labels_of(body),
            indexed: body.get("indexedAt").and_then(Value::as_str).and_then(|t| DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&Utc)),
        }),
        (400, "AccountTakedown") => Some(Profile::Takedown),
        (400, _) if message.contains("account has been suspended") => Some(Profile::Takedown),
        (400, "AccountDeactivated") => Some(Profile::Deactivated),
        (400, "InvalidRequest") if message.contains("profile not found") => Some(Profile::NotFound),
        (_, "ProfileNotFound") | (404, _) => Some(Profile::NotFound),
        _ => None,
    }
}

fn labels_of(v: &Value) -> Vec<String> {
    v.get("labels").and_then(Value::as_array).map(|ls| ls.iter().filter_map(|l| l.get("val").and_then(Value::as_str).map(str::to_string)).collect()).unwrap_or_default()
}

fn view_of(v: &Value) -> View {
    let reply = v.pointer("/record/reply");
    let gate = v.get("threadgate").map(|g| {
        let record = g.get("record");
        let allow = record.and_then(|r| r.get("allow")).is_some();
        let hidden = record.and_then(|r| r.get("hiddenReplies")).and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect()).unwrap_or_default();
        (allow, hidden)
    });
    View {
        labels: labels_of(v),
        reply_count: v.get("replyCount").and_then(Value::as_u64),
        gate,
        parent: reply.and_then(|r| r.pointer("/parent/uri")).and_then(Value::as_str).map(str::to_string),
        root: reply.and_then(|r| r.pointer("/root/uri")).and_then(Value::as_str).map(str::to_string),
    }
}

fn thread_of(body: &Value) -> Thread {
    let thread = body.get("thread");
    let found = thread.and_then(|t| t.get("$type")).and_then(Value::as_str) == Some("app.bsky.feed.defs#threadViewPost");
    let replies = thread
        .and_then(|t| t.get("replies"))
        .and_then(Value::as_array)
        .map(|rs| {
            rs.iter()
                .filter_map(|r| {
                    let post = r.get("post")?;
                    Some((post.get("uri")?.as_str()?.to_string(), post.pointer("/author/did")?.as_str()?.to_string()))
                })
                .collect()
        })
        .unwrap_or_default();
    Thread { found, reply_count: thread.and_then(|t| t.pointer("/post/replyCount")).and_then(Value::as_u64), replies }
}

/// The check: its own signed-out client, the account servers' transport,
/// Farsight when set up, and the results it keeps.
pub struct BlueskyCheck {
    appview: AppViewClient,
    pds: NetClient,
    blocks: Option<Arc<dyn Blocks>>,
    bucket: BackgroundBucket,
    limit: Duration,
    kept: moka::future::Cache<String, Arc<Kept>>,
    running: Arc<Semaphore>,
}

impl BlueskyCheck {
    /// The check of the AppView at `base`, always signed out; `net` carries
    /// its calls, `pds` the account servers'.
    #[must_use]
    pub fn new(base: &str, net: NetClient, pds: NetClient, blocks: Option<Arc<dyn Blocks>>, rate_per_sec: f64) -> Self {
        Self {
            appview: AppViewClient::new("lookup", base, AppViewAuth::Unauth, net),
            pds,
            blocks,
            bucket: BackgroundBucket::new(rate_per_sec, BURST),
            limit: CHECK_LIMIT,
            kept: moka::future::Cache::builder().max_capacity(KEPT_MAX).time_to_live(KEPT_FOR).build(),
            running: Arc::new(Semaphore::new(AT_ONCE)),
        }
    }

    /// The same check, stopping after `limit` (tests).
    #[must_use]
    pub fn with_limit(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    /// The AppView's host, as the footer names it.
    #[must_use]
    pub fn host(&self) -> String {
        url::Url::parse(self.appview.base_url()).ok().and_then(|u| u.host_str().map(str::to_string)).unwrap_or_else(|| self.appview.base_url().to_string())
    }

    /// The result kept for `key`, if any.
    pub async fn kept(&self, key: &str) -> Option<Arc<Kept>> {
        self.kept.get(key).await
    }

    /// Run the check for `target`, kept under `key`, or reuse the kept
    /// result: with `again`, only one older than a minute is run again.
    /// Checks of one subject share one run.
    ///
    /// # Errors
    ///
    /// [`Busy`] when two other checks are running; nothing is kept.
    pub async fn run_or_reuse(&self, key: &str, target: &Target, again: bool) -> Result<Arc<Kept>, Busy> {
        if let Some(k) = self.kept.get(key).await {
            let age = (Utc::now() - k.at).to_std().unwrap_or_default();
            if !again || age < AGAIN_AFTER {
                return Ok(k);
            }
            self.kept.invalidate(key).await;
        }
        let running = Arc::clone(&self.running);
        self.kept
            .try_get_with(key.to_string(), async move {
                let _permit = running.try_acquire_owned().map_err(|_| Busy)?;
                let outcome = self.run(target).await;
                Ok::<_, Busy>(Arc::new(Kept { at: Utc::now(), host: self.host(), outcome }))
            })
            .await
            .map_err(|e: Arc<Busy>| *e)
    }

    /// One Bluesky call, drawn from the bucket, under the check's deadline.
    async fn bluesky(&self, deadline: Deadline, call: &'static str, params: &[(&str, String)]) -> Result<(u16, Value), Failure> {
        let out = tokio::time::timeout_at(deadline, async {
            self.bucket.acquire().await;
            self.appview.query_within(call, params, CALL_TIMEOUT).await
        })
        .await;
        let (outcome, result) = match out {
            Err(_) => ("failed", Err(Failure { error: "the check's time ran out".to_string(), limited: false })),
            Ok(Err(e)) => ("failed", Err(Failure { error: e.to_string(), limited: false })),
            Ok(Ok(r)) if r.status.as_u16() == 429 => ("limited", Err(Failure { error: "status 429".to_string(), limited: true })),
            Ok(Ok(r)) if r.status.is_server_error() => ("failed", Err(Failure { error: format!("status {}", r.status.as_u16()), limited: false })),
            Ok(Ok(r)) => match serde_json::from_slice::<Value>(&r.body) {
                Ok(v) => ("ok", Ok((r.status.as_u16(), v))),
                Err(_) => ("failed", Err(Failure { error: format!("status {}, not JSON", r.status.as_u16()), limited: false })),
            },
        };
        metrics::counter!(METRIC_CALLS, "call" => call, "outcome" => outcome).increment(1);
        result
    }

    /// One call to the account's server, under the check's deadline.
    async fn server(&self, deadline: Deadline, url: &str) -> Probe<Value> {
        let out = tokio::time::timeout_at(deadline, self.pds.get(url, &RequestOptions::new(BodyCap::APPVIEW).timeout(CALL_TIMEOUT))).await;
        match out {
            Err(_) => Err("the check's time ran out".to_string()),
            Ok(Err(e)) => Err(e.to_string()),
            Ok(Ok(r)) if !r.status.is_success() => Err(format!("status {}", r.status.as_u16())),
            Ok(Ok(r)) => serde_json::from_slice(&r.body).map_err(|_| "its answer is not JSON".to_string()),
        }
    }

    /// Every probe for `target`, then the verdict.
    pub async fn run(&self, target: &Target) -> Outcome {
        let started = Instant::now();
        let deadline = Deadline::now() + self.limit;
        let facts = self.probe(target, deadline).await;
        let outcome = assess(target, &facts, Utc::now());
        let seconds = started.elapsed().as_secs_f64();
        metrics::counter!(METRIC_CHECKS, "verdict" => outcome.verdict.as_str()).increment(1);
        metrics::histogram!(METRIC_SECONDS).record(seconds);
        tracing::info!(
            event = "lookup_bluesky_check",
            verdict = outcome.verdict.as_str(),
            counted = outcome.counted,
            missing = outcome.missing,
            failed = outcome.failed.join(","),
            seconds,
            "a Look up check of Bluesky's view finished"
        );
        outcome
    }

    #[allow(clippy::too_many_lines)]
    async fn probe(&self, target: &Target, deadline: Deadline) -> Facts {
        let did = target.did.as_str();
        // P1 and P2: the account's own server.
        let (repo, posts) = match target.pds.as_deref().map(|p| p.trim_end_matches('/')) {
            None => (Err("its DID document names no server".to_string()), Err("its DID document names no server".to_string())),
            Some(pds) => {
                let status_url = url::Url::parse_with_params(&format!("{pds}/xrpc/com.atproto.sync.getRepoStatus"), &[("did", did)]);
                let list_url =
                    url::Url::parse_with_params(&format!("{pds}/xrpc/com.atproto.repo.listRecords"), &[("repo", did), ("collection", "app.bsky.feed.post"), ("limit", "50")]);
                match (status_url, list_url) {
                    (Ok(s), Ok(l)) => {
                        let (s, l) = tokio::join!(self.server(deadline, s.as_str()), self.server(deadline, l.as_str()));
                        let repo = s.map(|v| Repo {
                            active: v.get("active").and_then(Value::as_bool).unwrap_or(false),
                            status: v.get("status").and_then(Value::as_str).map(str::to_string),
                        });
                        let posts = l.map(|v| {
                            v.get("records")
                                .and_then(Value::as_array)
                                .map(|rs| {
                                    rs.iter()
                                        .filter_map(|r| {
                                            let uri = r.get("uri")?.as_str()?.to_string();
                                            let value = r.get("value")?;
                                            let time = post_time(rkey_of(&uri), value.get("createdAt").and_then(Value::as_str));
                                            let parent = value.pointer("/reply/parent/uri").and_then(Value::as_str).map(str::to_string);
                                            let root = value.pointer("/reply/root/uri").and_then(Value::as_str).map(str::to_string);
                                            Some(Own { uri, time, parent, root })
                                        })
                                        .collect()
                                })
                                .unwrap_or_default()
                        });
                        (repo, posts)
                    }
                    _ => (Err("its server's address is not a URL".to_string()), Err("its server's address is not a URL".to_string())),
                }
            }
        };
        // The replies to check: newest first, between 30 minutes and 30
        // days old; the looked-up post first when it is one.
        let now = Utc::now();
        let recent = |o: &Own| o.time.is_some_and(|t| now - t >= chrono::Duration::minutes(30) && now - t <= chrono::Duration::days(30));
        let own: Vec<Own> = posts.clone().unwrap_or_default();
        let mut replies: Vec<Own> = Vec::new();
        if let Some(r) = own.iter().find(|o| Some(&o.uri) == target.record.as_ref()).filter(|o| o.parent.is_some() && recent(o)) {
            replies.push(r.clone());
        }
        for o in own.iter().filter(|o| o.parent.is_some() && recent(o)) {
            if replies.len() >= REPLIES {
                break;
            }
            if !replies.iter().any(|r| r.uri == o.uri) {
                replies.push(o.clone());
            }
        }
        // P6's posts: the replies, their roots, other posts, the one
        // looked up.
        let mut uris: Vec<String> = Vec::new();
        let add = |u: &str, uris: &mut Vec<String>| {
            if uris.len() < 25 && !uris.iter().any(|x| x == u) {
                uris.push(u.to_string());
            }
        };
        for r in &replies {
            add(&r.uri, &mut uris);
            if let Some(root) = r.root.as_deref().or(r.parent.as_deref()) {
                add(root, &mut uris);
            }
        }
        for o in own.iter().filter(|o| o.parent.is_none()).take(OTHER_POSTS) {
            add(&o.uri, &mut uris);
        }
        if let Some(r) = &target.record {
            add(r, &mut uris);
        }
        // P3 to P6 at once.
        let search_ok = target.handle.is_some();
        let handle = target.handle.clone().unwrap_or_default();
        let actor = [("actor", did.to_string())];
        let profile_call = self.bluesky(deadline, "app.bsky.actor.getProfile", &actor);
        let search_call = async {
            if search_ok { Some(self.bluesky(deadline, "app.bsky.actor.searchActors", &[("q", handle.clone()), ("limit", "25".to_string())]).await) } else { None }
        };
        let typeahead_call = async {
            if search_ok { Some(self.bluesky(deadline, "app.bsky.actor.searchActorsTypeahead", &[("q", handle.clone()), ("limit", "10".to_string())]).await) } else { None }
        };
        let posts_call = async {
            if uris.is_empty() {
                return Ok((200, serde_json::json!({"posts": []})));
            }
            let params: Vec<(&str, String)> = uris.iter().map(|u| ("uris", u.clone())).collect();
            self.bluesky(deadline, "app.bsky.feed.getPosts", &params).await
        };
        let (profile, search, typeahead, views) = tokio::join!(profile_call, search_call, typeahead_call, posts_call);
        let profile = profile.and_then(|(status, body)| profile_answer(status, &body).ok_or_else(|| Failure { error: format!("status {status}"), limited: false }));
        let lists = |answer: Option<Result<(u16, Value), Failure>>| {
            answer.map(|a| match a {
                Ok((200, body)) => Ok(body.get("actors").and_then(Value::as_array).is_some_and(|a| a.iter().any(|x| x.get("did").and_then(Value::as_str) == Some(did)))),
                Ok((status, _)) => Err(format!("status {status}")),
                Err(f) => Err(f.error),
            })
        };
        let (search, typeahead) = (lists(search), lists(typeahead));
        let views: Probe<HashMap<String, View>> = match views {
            Ok((200, body)) => Ok(body
                .get("posts")
                .and_then(Value::as_array)
                .map(|ps| ps.iter().filter_map(|p| Some((p.get("uri")?.as_str()?.to_string(), view_of(p)))).collect())
                .unwrap_or_default()),
            Ok((status, _)) => Err(format!("status {status}")),
            Err(f) => Err(f.error),
        };
        // The looked-up post, when it is a reply the server's recent posts
        // did not hold.
        if let (Some(r), Ok(v)) = (&target.record, &views)
            && !replies.iter().any(|x| &x.uri == r)
            && author_of(r) == Some(did)
            && let Some(view) = v.get(r)
            && view.parent.is_some()
        {
            let o = Own { uri: r.clone(), time: tid_time(rkey_of(r)), parent: view.parent.clone(), root: view.root.clone() };
            if recent(&o) {
                replies.insert(0, o);
                replies.truncate(REPLIES);
            }
        }
        // P7: the parents' threads, three at a time, for replies Bluesky
        // returns unlabelled.
        let parents: Vec<String> = {
            let mut out: Vec<String> = Vec::new();
            if let Ok(v) = &views {
                for r in &replies {
                    let Some(view) = v.get(&r.uri) else { continue };
                    if view.labels.iter().any(|l| l.starts_with('!')) {
                        continue;
                    }
                    if let Some(p) = r.parent.clone().or_else(|| view.parent.clone())
                        && !out.contains(&p)
                    {
                        out.push(p);
                    }
                }
            }
            out
        };
        let mut threads: HashMap<String, Probe<Thread>> = HashMap::new();
        for chunk in parents.chunks(THREADS_AT_ONCE) {
            let calls = chunk.iter().map(|p| async move {
                let answer = self
                    .bluesky(deadline, "app.bsky.feed.getPostThread", &[("uri", p.clone()), ("depth", "1".to_string()), ("parentHeight", "0".to_string())])
                    .await;
                let thread = match answer {
                    Ok((200, body)) => Ok(thread_of(&body)),
                    Ok((400 | 404, _)) => Ok(Thread { found: false, reply_count: None, replies: Vec::new() }),
                    Ok((status, _)) => Err(format!("status {status}")),
                    Err(f) => Err(f.error),
                };
                (p.clone(), thread)
            });
            threads.extend(futures::future::join_all(calls).await);
        }
        // P8: blocks between the account and its threads' authors.
        let mut others: Vec<String> = Vec::new();
        for r in &replies {
            for u in [r.parent.as_deref(), r.root.as_deref()].into_iter().flatten() {
                if let Some(a) = author_of(u)
                    && a != did
                    && !others.iter().any(|o| o == a)
                {
                    others.push(a.to_string());
                }
            }
        }
        let blocks = match (&self.blocks, others.is_empty()) {
            (Some(b), false) => Some(match tokio::time::timeout_at(deadline, b.between(did, &others)).await {
                Ok(r) => r,
                Err(_) => Err("the check's time ran out".to_string()),
            }),
            (Some(_), true) => Some(Ok(HashSet::new())),
            (None, _) => None,
        };
        Facts { repo, posts, profile, search, typeahead, views, threads, blocks, farsight: self.blocks.is_some(), replies }
    }
}

#[cfg(test)]
#[path = "lookup_bluesky_tests.rs"]
pub(crate) mod tests;
