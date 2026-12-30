//! Whole `checkBlocks` answers per pair, for the two callers that read
//! every block and list (blocks-check plan):
//!
//! - `app.nearhorizon.blocks.check`, Horizon's block state per screen. No
//!   answer there is `partial: true`: Horizon falls back to the AppView.
//! - The private tier's block check for pairs with a non-member side. No
//!   answer there is a block: the post is hidden.
//!
//! What both share, and what this module holds:
//! - a budget of its own (`farsight.blocks_check_rate_per_sec` and
//!   `_burst`), apart from the ordinary lookup's bucket and with no
//!   per-requester shares: only overload protection;
//! - a per-viewer cache of answers, 60 s, that holds only answers Farsight
//!   did not flag;
//! - a hold after a 429 or 503 for as long as its `Retry-After` says (at
//!   most a minute), during which no call is made.
//!
//! Each call has about 1.5 s. Chunks of one lookup are asked at once.
//! Nothing here is stored, and nothing is ever read by another viewer.
//!
//! A list Bluesky's AppView no longer shows (taken down or deleted) blocks
//! no one: every answer given out has such lists taken out
//! ([`super::standing`]), so a side left with no direct block and no list
//! is no block. A list whose standing is not known stays. A flagged pair
//! stays flagged.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures::future::join_all;

use super::answer::{FullPair, read_full};
use super::chunks::chunks;
use super::client::{CallError, FarsightClient};
use super::did::canonical;
use super::standing::ListStanding;

/// One call's time limit.
pub const CALL_TIMEOUT: Duration = Duration::from_millis(1500);
/// How long an answer is reused for the same viewer.
pub const CACHE_TTL: Duration = Duration::from_secs(60);
/// Pairs held in the cache at most, across viewers.
const CACHE_ENTRIES: u64 = 500_000;
/// The longest hold a `Retry-After` starts.
const MAX_HOLD: Duration = Duration::from_secs(60);

/// `farsight_blocks_check_calls_total{outcome}`.
pub const METRIC_CALLS: &str = "farsight_blocks_check_calls_total";

/// What is known about one pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checked {
    /// Farsight answered for the pair (it may be flagged).
    Answered(FullPair),
    /// No answer: no call (the budget, a hold, an account Farsight's
    /// grammar refuses), a failed call, or a misshapen result.
    Unknown,
}

impl Checked {
    /// Whether this is enough to show content between the two accounts: an
    /// answer, not flagged, naming no block either way. Anything else is a
    /// block for content gating.
    #[must_use]
    pub fn clear(&self) -> bool {
        matches!(self, Self::Answered(p) if !p.flagged && !p.any_block())
    }
}

/// A token bucket that never waits.
#[derive(Debug)]
struct Budget {
    per_sec: f64,
    burst: f64,
    tokens: f64,
    at: Instant,
}

impl Budget {
    fn take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.at).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.per_sec).min(self.burst);
        self.at = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

struct Inner {
    client: FarsightClient,
    budget: Mutex<Budget>,
    hold_until: Mutex<Option<Instant>>,
    cache: moka::sync::Cache<(String, String), FullPair>,
    timeout: Duration,
    standing: ListStanding,
}

/// The engine. Cheap to clone.
#[derive(Clone)]
pub struct BlocksCheck {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for BlocksCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlocksCheck").finish_non_exhaustive()
    }
}

impl BlocksCheck {
    /// An engine over `client` with `per_sec` calls a second and `burst` at
    /// once (validated numbers).
    #[must_use]
    pub fn new(client: FarsightClient, per_sec: f64, burst: u32) -> Self {
        Self::with_timeout(client, per_sec, burst, CALL_TIMEOUT)
    }

    /// [`Self::new`] with another call time limit (tests).
    #[must_use]
    pub fn with_timeout(client: FarsightClient, per_sec: f64, burst: u32, timeout: Duration) -> Self {
        let burst = f64::from(burst.max(1));
        Self {
            inner: Arc::new(Inner {
                client,
                budget: Mutex::new(Budget { per_sec, burst, tokens: burst, at: Instant::now() }),
                hold_until: Mutex::new(None),
                cache: moka::sync::Cache::builder().max_capacity(CACHE_ENTRIES).time_to_live(CACHE_TTL).build(),
                timeout,
                standing: ListStanding::new(),
            }),
        }
    }

    /// The list-standing check its answers go through. Not enabled until
    /// [`ListStanding::enable`]: every list then stays.
    #[must_use]
    pub fn standing(&self) -> &ListStanding {
        &self.inner.standing
    }

    /// Whether a hold is on now.
    fn held(&self, now: Instant) -> bool {
        self.inner.hold_until.lock().unwrap_or_else(PoisonError::into_inner).is_some_and(|until| until > now)
    }

    /// Start (or lengthen) a hold of `wait`, at most [`MAX_HOLD`].
    fn hold(&self, wait: Duration) {
        let until = Instant::now() + wait.min(MAX_HOLD);
        let mut held = self.inner.hold_until.lock().unwrap_or_else(PoisonError::into_inner);
        if held.is_none_or(|h| h < until) {
            *held = Some(until);
        }
    }

    /// What Farsight says about `actor` and each of `others`, keyed as
    /// `others` spells them, with the lists that are gone taken out. Every
    /// entry of `others` but `actor` itself has an entry. Never fails: what
    /// has no answer is [`Checked::Unknown`].
    pub async fn check(&self, actor: &str, others: &[String]) -> HashMap<String, Checked> {
        let mut out = self.answers(actor, others).await;
        self.drop_gone(&mut out).await;
        out
    }

    /// Take the lists that are gone out of every answer in `out`: those
    /// Farsight marks `takenDown`, and those the AppView shows gone, each
    /// distinct list asked about once and a marked one not at all.
    async fn drop_gone(&self, out: &mut HashMap<String, Checked>) {
        let mut uris: Vec<String> = Vec::new();
        let mut flagged: HashSet<String> = HashSet::new();
        for checked in out.values() {
            if let Checked::Answered(p) = checked {
                for uri in p.blocking.lists.iter().chain(&p.blocked_by.lists) {
                    if !uris.contains(uri) {
                        uris.push(uri.clone());
                    }
                }
                flagged.extend(p.blocking.taken_down.iter().chain(&p.blocked_by.taken_down).cloned());
            }
        }
        if uris.is_empty() {
            return;
        }
        let gone = self.inner.standing.gone_flagged_within(&uris, &flagged, self.inner.timeout).await;
        if gone.is_empty() {
            return;
        }
        for checked in out.values_mut() {
            if let Checked::Answered(p) = checked {
                p.blocking.lists.retain(|l| !gone.contains(l));
                p.blocked_by.lists.retain(|l| !gone.contains(l));
            }
        }
    }

    /// [`Self::check`] before the lists' standing is applied.
    async fn answers(&self, actor: &str, others: &[String]) -> HashMap<String, Checked> {
        let mut out: HashMap<String, Checked> = HashMap::new();
        let Some(actor_c) = canonical(actor) else {
            out.extend(others.iter().filter(|o| *o != actor).map(|o| (o.clone(), Checked::Unknown)));
            return out;
        };
        // Canonical forms, once each, with how the caller spelled them.
        let mut spelled: HashMap<String, Vec<String>> = HashMap::new();
        let mut ask: Vec<String> = Vec::new();
        for other in others {
            if other == actor {
                continue;
            }
            let Some(c) = canonical(other) else {
                out.insert(other.clone(), Checked::Unknown);
                continue;
            };
            if c == actor_c {
                continue;
            }
            if let Some(hit) = self.inner.cache.get(&(actor_c.clone(), c.clone())) {
                out.insert(other.clone(), Checked::Answered(hit));
                continue;
            }
            let names = spelled.entry(c.clone()).or_default();
            if names.is_empty() {
                ask.push(c);
            }
            names.push(other.clone());
        }
        let plan = chunks(&actor_c, &ask);
        let answered: Vec<HashMap<String, Checked>> = join_all(plan.into_iter().map(|chunk| self.call(&actor_c, chunk))).await;
        for (c, checked) in answered.into_iter().flatten() {
            if let Checked::Answered(pair) = &checked
                && !pair.flagged
            {
                self.inner.cache.insert((actor_c.clone(), c.clone()), pair.clone());
            }
            for name in spelled.remove(&c).unwrap_or_default() {
                out.insert(name, checked.clone());
            }
        }
        // An account too long to fit a call is never asked.
        for name in spelled.into_values().flatten() {
            out.insert(name, Checked::Unknown);
        }
        out
    }

    /// One call for `chunk`: an entry per account of it.
    async fn call(&self, actor: &str, chunk: Vec<String>) -> HashMap<String, Checked> {
        let unknown = |chunk: Vec<String>, outcome: &'static str| -> HashMap<String, Checked> {
            metrics::counter!(METRIC_CALLS, "outcome" => outcome).increment(1);
            chunk.into_iter().map(|c| (c, Checked::Unknown)).collect()
        };
        let now = Instant::now();
        if self.held(now) {
            return unknown(chunk, "held");
        }
        if !self.inner.budget.lock().unwrap_or_else(PoisonError::into_inner).take(now) {
            return unknown(chunk, "no_budget");
        }
        match self.inner.client.check_blocks_body(actor, &chunk, self.inner.timeout).await {
            Ok(body) => match read_full(&body, &chunk) {
                Some(mut pairs) => {
                    metrics::counter!(METRIC_CALLS, "outcome" => "ok").increment(1);
                    chunk
                        .into_iter()
                        .map(|c| {
                            let checked = pairs.remove(&c).map_or(Checked::Unknown, Checked::Answered);
                            (c, checked)
                        })
                        .collect()
                }
                None => unknown(chunk, CallError::Parse.label()),
            },
            Err(failed) => {
                if matches!(failed.error, CallError::RateLimited | CallError::Overloaded | CallError::Status(429 | 503))
                    && let Some(wait) = failed.retry_after
                {
                    self.hold(wait);
                }
                unknown(chunk, failed.error.label())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::farsight::lookup::testing::{Fake, LIST, V, fake_client};

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "did:plc:cccccccccccccccccccccccc";

    fn dids(list: &[&str]) -> Vec<String> {
        list.iter().map(ToString::to_string).collect()
    }

    async fn engine(per_sec: f64, burst: u32) -> (BlocksCheck, Arc<Fake>) {
        let (client, fake) = fake_client().await;
        (BlocksCheck::with_timeout(client, per_sec, burst, Duration::from_millis(300)), fake)
    }

    /// Both directions and every list come back; a clean pair is clear; a
    /// second ask within the minute is answered from the cache.
    #[tokio::test]
    async fn answers_carry_both_directions_and_are_cached() {
        let (check, fake) = engine(100.0, 100).await;
        fake.blockers.lock().expect("blockers").insert(A.to_string());
        fake.direct_in.lock().expect("direct").insert(A.to_string());
        fake.blocked_through.lock().expect("through").insert(B.to_string(), vec![LIST.to_string()]);
        let got = check.check(V, &dids(&[A, B, C, V])).await;
        assert_eq!(got.len(), 3, "the viewer itself has no entry");
        let Checked::Answered(a) = &got[A] else { panic!("{got:?}") };
        assert!(a.blocked_by.direct && a.blocked_by.lists == [LIST] && !a.blocking.is_block());
        let Checked::Answered(b) = &got[B] else { panic!("{got:?}") };
        assert!(b.blocking.lists == [LIST] && !b.blocked_by.is_block());
        assert!(got[C].clear() && !got[A].clear() && !got[B].clear());
        let calls = fake.calls.load(Ordering::SeqCst);
        assert_eq!(calls, 1);
        assert_eq!(check.check(V, &dids(&[A, C])).await, [(A.to_string(), got[A].clone()), (C.to_string(), got[C].clone())].into_iter().collect());
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls, "from the cache");
        // Another viewer's answers are its own.
        check.check(A, &dids(&[C])).await;
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls + 1);
    }

    /// A gone list is taken out: a side left with nothing is no block, and
    /// a pair left with no block is clear. A list of unknown standing
    /// stays, and a flagged pair stays flagged.
    #[tokio::test]
    async fn a_gone_list_blocks_no_one() {
        use crate::farsight::standing::testing::{GONE, fake_appview};
        let (check, fake) = engine(100.0, 100).await;
        let (appview, lists) = fake_appview().await;
        check.standing().enable(appview);
        lists.gone.lock().expect("gone").insert(GONE.to_string());
        fake.blocked_through.lock().expect("through").insert(A.to_string(), vec![GONE.to_string()]);
        fake.blocked_through.lock().expect("through").insert(B.to_string(), vec![GONE.to_string(), LIST.to_string()]);
        fake.direct_in.lock().expect("direct").insert(C.to_string());
        fake.blocked_through.lock().expect("through").insert(C.to_string(), vec![GONE.to_string()]);
        let got = check.check(V, &dids(&[A, B, C])).await;
        assert!(got[A].clear(), "{got:?}");
        let Checked::Answered(b) = &got[B] else { panic!("{got:?}") };
        assert_eq!(b.blocking.lists, [LIST]);
        let Checked::Answered(c) = &got[C] else { panic!("{got:?}") };
        assert!(c.blocked_by.direct && c.blocking.lists.is_empty());
        assert_eq!(lists.calls.load(Ordering::SeqCst), 2, "each distinct list once");
        // Asked again from the cache, the lists are still taken out.
        assert!(check.check(V, &dids(&[A])).await[A].clear());
        assert_eq!(lists.calls.load(Ordering::SeqCst), 2);

        // Unknown standing keeps the block; a flagged pair stays flagged.
        let (check, fake) = engine(100.0, 100).await;
        let (appview, lists) = fake_appview().await;
        check.standing().enable(appview);
        *lists.status.lock().expect("status") = 503;
        fake.blocked_through.lock().expect("through").insert(A.to_string(), vec![LIST.to_string()]);
        fake.partial_for.lock().expect("partial").insert(A.to_string());
        let got = check.check(V, &dids(&[A])).await;
        assert!(matches!(&got[A], Checked::Answered(p) if p.flagged && p.blocking.lists == [LIST]));
    }

    /// A list Farsight marks `takenDown` blocks no one, with no `getList`
    /// call.
    #[tokio::test]
    async fn a_taken_down_list_blocks_no_one_without_a_call() {
        use crate::farsight::standing::testing::fake_appview;
        let (check, fake) = engine(100.0, 100).await;
        let (appview, lists) = fake_appview().await;
        check.standing().enable(appview);
        fake.blocked_through.lock().expect("through").insert(A.to_string(), vec![LIST.to_string()]);
        fake.taken_down.lock().expect("taken down").insert(LIST.to_string());
        let got = check.check(V, &dids(&[A])).await;
        assert!(got[A].clear(), "{got:?}");
        assert_eq!(lists.calls.load(Ordering::SeqCst), 0);
    }

    /// A pair in `partialFor` is answered but flagged, never clear, and not
    /// cached.
    #[tokio::test]
    async fn a_flagged_pair_is_not_clear_and_not_kept() {
        let (check, fake) = engine(100.0, 100).await;
        fake.partial_for.lock().expect("partial").insert(A.to_string());
        let got = check.check(V, &dids(&[A, B])).await;
        assert!(matches!(&got[A], Checked::Answered(p) if p.flagged) && !got[A].clear());
        assert!(got[B].clear());
        check.check(V, &dids(&[A])).await;
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2, "the flagged pair is asked again");
    }

    /// A failure, a timeout and an empty budget are unknown; a 503 with
    /// `Retry-After` holds every call until it has passed.
    #[tokio::test]
    async fn failures_are_unknown_and_retry_after_holds() {
        let (check, fake) = engine(100.0, 100).await;
        *fake.status.lock().expect("status") = 500;
        assert_eq!(check.check(V, &dids(&[A])).await[A], Checked::Unknown);
        *fake.status.lock().expect("status") = 0;
        *fake.delay_ms.lock().expect("delay") = 600;
        assert_eq!(check.check(V, &dids(&[B])).await[B], Checked::Unknown, "timeout");
        *fake.delay_ms.lock().expect("delay") = 0;
        *fake.status.lock().expect("status") = 503;
        *fake.error_name.lock().expect("name") = "Overloaded";
        *fake.retry_after.lock().expect("retry") = Some(1);
        assert_eq!(check.check(V, &dids(&[C])).await[C], Checked::Unknown);
        *fake.status.lock().expect("status") = 0;
        let calls = fake.calls.load(Ordering::SeqCst);
        assert_eq!(check.check(V, &dids(&[C])).await[C], Checked::Unknown, "held");
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls, "no call while held");
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(check.check(V, &dids(&[C])).await[C].clear(), "the hold is over");

        let (tight, fake) = engine(0.001, 1).await;
        assert!(tight.check(V, &dids(&[A])).await[A].clear());
        assert_eq!(tight.check(V, &dids(&[B])).await[B], Checked::Unknown, "no budget");
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        // An account outside Farsight's grammar is never asked.
        assert_eq!(tight.check(V, &dids(&["did:key:z6Mk"])).await["did:key:z6Mk"], Checked::Unknown);
    }
}
