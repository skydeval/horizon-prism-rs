//! Thread Lens verdicts (design-v3 §5.15.4 – §5.15.6).
//!
//! For the viewer and an author, a **verdict** says what the server knows
//! about blocks between them. Thread Lens adds content to the ordinary
//! thread view ("bridging") only for authors that are [`Verdict::Clear`]:
//! known to have no block with the viewer in either direction. Farsight
//! vouches for that; this AppView's own rows are used to conclude that an
//! author has no list block against the viewer only when full indexing
//! holds every account's blocks and lists, complete (the interaction rule's
//! inbound list blocks read locally): then the rounds read stored rows and
//! Farsight is not asked.
//!
//! **The switch.** Bridging is on for a request when Farsight is
//! configured and answered every call of the request's first round, at any
//! coverage level (only Farsight unreachable, refusing or overloaded
//! switches it off). An author is `Clear` when Farsight's
//! answer names no block and does not flag that pair. Otherwise nothing is
//! added to the ordinary view on that request.
//!
//! **Rounds.** Verdicts are fetched in rounds through the `farsight`
//! module, which holds the cache and the request's memo: an author is
//! sent at most once per request, and a cached block still applies when
//! Farsight gives no answer.
//!
//! **Hidden blocks.** Farsight knows public blocks only. Each round also
//! reads, in one statement, the Umbrae blocks Prism holds between the
//! viewer and the round's authors, either way: hidden block lists' pairs
//! and block spaces' (`registerBlocks`), held only while the owner is a
//! member. They count as local blocks, the viewer's own as a plain block
//! with no list named. Only the viewer's own pairs are read. When that read
//! fails, nobody of the round is `Clear`, and a failed baseline round
//! switches bridging off.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use sqlx::PgPool;

use crate::config::ThreadLensConfig;
use crate::farsight::lookup::{PairAnswers, PairBudget};
use crate::farsight::{Lookup, PairAnswer};
use crate::hydration::{APPLIES, KnownBlocks};

/// `threadlens_bridging_total{state, reason}`: each request's switch, and
/// why (`vouched`, `no_farsight`, `unanswered`, `partial`, `no_call`,
/// `hidden_failed`).
pub const METRIC_BRIDGING: &str = "threadlens_bridging_total";

/// What the server knows about blocks between the viewer and one author.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Verdict {
    /// The viewer blocks the author, directly or through a list.
    BlockedByYou,
    /// The author blocks the viewer, directly or through a list.
    BlockingYou,
    /// Farsight vouches that there is no block either way.
    Clear,
    /// The server cannot say. Nothing by such an author is bridged.
    Undetermined,
}

/// The verdict rules, in order (§5.15.5). `out_local` and `in_local` are
/// rule 2's local blocks; `pair` is the pair answer the request holds for
/// the author, if any.
///
/// Blocks are read from every source before a block verdict is given, and
/// a block in both directions is `BlockedByYou`: the half the viewer can
/// change. A block applies whether or not its pair answer vouches. With no
/// block, the author is `Clear` only if bridging is on and the pair answer
/// vouches.
#[must_use]
pub fn decide(is_viewer: bool, out_local: bool, in_local: bool, pair: Option<&PairAnswer>, bridging: bool) -> Verdict {
    if is_viewer {
        return Verdict::Clear;
    }
    if out_local || pair.is_some_and(|p| p.outbound.is_block()) {
        Verdict::BlockedByYou
    } else if in_local || pair.is_some_and(|p| p.inbound.is_block()) {
        Verdict::BlockingYou
    } else if bridging && pair.is_some_and(|p| p.vouched || p.unflagged) {
        Verdict::Clear
    } else {
        Verdict::Undetermined
    }
}

/// One request's verdicts.
pub struct Judge {
    pool: PgPool,
    viewer: String,
    /// `None` when Farsight is not configured: bridging is then off.
    lookup: Option<Lookup>,
    round_timeout: Duration,
    /// Distinct authors that may still be looked up for bridging, beyond
    /// the baseline round's (`threadlens.verdict_max_dids`).
    dids_left: usize,
    /// The part of the allowance candidate rounds leave for enforcement,
    /// fixed at the first one (thread outline design §5.3.1, N7).
    reserve_floor: Option<usize>,
    bridging: bool,
    baseline_done: bool,
    out_local: HashSet<String>,
    /// Of `out_local`, the authors the viewer blocks directly.
    out_direct: HashSet<String>,
    /// Of `out_local`, the smallest URI of the viewer's applying list-block
    /// references that cover each author.
    out_lists: HashMap<String, String>,
    in_local: HashSet<String>,
    pairs: HashMap<String, PairAnswer>,
    judged: HashSet<String>,
    /// Authors of a round whose hidden-block read failed: never `Clear`.
    unsure: HashSet<String>,
    /// The rounds read stored blocks and lists instead of Farsight.
    local_blocks: bool,
    /// Every block is set aside ([`Self::without_blocks`]).
    no_blocks: bool,
}

impl Judge {
    #[must_use]
    pub fn new(pool: PgPool, viewer: &str, lookup: Option<Lookup>, cfg: &ThreadLensConfig) -> Self {
        Self {
            pool,
            viewer: viewer.to_string(),
            lookup,
            round_timeout: Duration::from_millis(u64::from(cfg.verdict_round_timeout_ms)),
            dids_left: usize::try_from(cfg.verdict_max_dids).unwrap_or(usize::MAX),
            reserve_floor: None,
            bridging: false,
            baseline_done: false,
            out_local: HashSet::new(),
            out_direct: HashSet::new(),
            out_lists: HashMap::new(),
            in_local: HashSet::new(),
            pairs: HashMap::new(),
            judged: HashSet::new(),
            unsure: HashSet::new(),
            local_blocks: false,
            no_blocks: false,
        }
    }

    /// A judge for a request that sets every block aside
    /// (`Requester::without_blocks`, the Reveal reads): every author is
    /// `Clear` and bridging is on, so Thread Lens shows every post as
    /// though no account had blocked any other. No round reads a table or
    /// asks Farsight, and no allowance is spent.
    #[must_use]
    pub fn without_blocks(pool: PgPool, viewer: &str, cfg: &ThreadLensConfig) -> Self {
        let mut judge = Self::new(pool, viewer, None, cfg);
        judge.no_blocks = true;
        judge.bridging = true;
        judge.baseline_done = true;
        judge
    }

    /// Whether every block is set aside ([`Self::without_blocks`]).
    #[must_use]
    pub fn sets_blocks_aside(&self) -> bool {
        self.no_blocks
    }

    /// The rounds answer from stored blocks and lists, each author answered
    /// and vouched for, when full indexing holds every account's, complete.
    #[must_use]
    pub fn with_local_blocks(mut self, on: bool) -> Self {
        self.local_blocks = on;
        self
    }

    /// A judge that has already judged: the viewer blocks `by_viewer`,
    /// `of_viewer` block the viewer, and `others` have no known block and
    /// are not vouched for. It never reaches a database or Farsight.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn judged(viewer: &str, by_viewer: &[&str], of_viewer: &[&str], others: &[&str]) -> Self {
        let pool = PgPool::connect_lazy("postgres://nobody@127.0.0.1:1/none").expect("lazy pool");
        let mut judge = Self::new(pool, viewer, None, &ThreadLensConfig::default());
        let own = |dids: &[&str]| dids.iter().map(ToString::to_string).collect::<HashSet<String>>();
        judge.out_local = own(by_viewer);
        judge.out_direct = own(by_viewer);
        judge.in_local = own(of_viewer);
        judge.judged = own(by_viewer).into_iter().chain(own(of_viewer)).chain(own(others)).collect();
        judge.baseline_done = true;
        judge
    }

    /// As [`Self::judged`], with bridging on and Farsight vouching for
    /// `clear`: those are `Clear`, the `others` `Undetermined`.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn vouching(viewer: &str, by_viewer: &[&str], of_viewer: &[&str], clear: &[&str], others: &[&str]) -> Self {
        let mut judge = Self::judged(viewer, by_viewer, of_viewer, others);
        judge.bridging = true;
        for did in clear {
            judge.judged.insert((*did).to_string());
            judge.pairs.insert((*did).to_string(), PairAnswer::clean(true));
        }
        judge
    }

    /// The viewer the verdicts are for.
    #[must_use]
    pub fn viewer(&self) -> &str {
        &self.viewer
    }

    /// Whether bridging is on. False until the baseline round has run.
    #[must_use]
    pub fn bridging(&self) -> bool {
        self.bridging
    }

    /// The verdict for `did`, or `None` for an author no round has judged.
    #[must_use]
    pub fn verdict(&self, did: &str) -> Option<Verdict> {
        if did == self.viewer || self.no_blocks {
            return Some(Verdict::Clear);
        }
        self.judged
            .contains(did)
            .then(|| decide(false, self.out_local.contains(did), self.in_local.contains(did), self.pairs.get(did), self.bridging && !self.unsure.contains(did)))
    }

    /// Which way a block with `did` runs, as `(the author blocks the
    /// viewer, the viewer blocks the author)`: from the local rows and the
    /// pair answer's fields, not from which rule spoke first.
    #[must_use]
    pub fn directions(&self, did: &str) -> (bool, bool) {
        let pair = self.pairs.get(did);
        (
            self.in_local.contains(did) || pair.is_some_and(|p| p.inbound.is_block()),
            self.out_local.contains(did) || pair.is_some_and(|p| p.outbound.is_block()),
        )
    }

    /// For an author the viewer blocks through a list and not directly,
    /// one such list of the viewer's own: the smallest URI among its
    /// applying list-block references that cover the author and the list
    /// Farsight's `blockedByActor` named (Thread Lens amendment 1 §2A).
    /// `None` for a direct block, and when no list is known. Nothing of the
    /// author's own records is read.
    #[must_use]
    pub fn blocking_list(&self, did: &str) -> Option<String> {
        let pair = self.pairs.get(did);
        if self.out_direct.contains(did) || pair.is_some_and(|p| p.outbound.direct) {
            return None;
        }
        let farsight = pair.and_then(|p| p.outbound.list.as_ref());
        [self.out_lists.get(did), farsight].into_iter().flatten().min().cloned()
    }

    /// Every block the request knows so far, for the views it builds
    /// (§5.15.12).
    #[must_use]
    pub fn known_blocks(&self) -> KnownBlocks {
        let mut known = KnownBlocks::default();
        for did in &self.judged {
            let (inbound, outbound) = self.directions(did);
            if inbound {
                known.of_viewer.insert(did.clone());
            }
            if outbound {
                known.by_viewer.insert(did.clone());
            }
        }
        known
    }

    /// Rule 2 for `authors`: the viewer's direct blocks, its list-block
    /// references that apply, and direct blocks of the viewer; then the
    /// hidden blocks ([`Self::hidden`]). Returns false when the hidden ones
    /// could not be read.
    async fn local(&mut self, authors: &[String]) -> Result<bool, sqlx::Error> {
        // The third column names the list for a list block, and is NULL for
        // a direct one.
        let rows: Vec<(String, bool, Option<String>)> = sqlx::query_as(&format!(
            "SELECT bs.did, true, NULL::text FROM blocks b JOIN dids ba ON ba.id = b.author JOIN dids bs ON bs.id = b.subject \
               WHERE ba.did = $1 AND bs.did = ANY($2) \
             UNION ALL SELECT ba.did, false, NULL::text FROM blocks b JOIN dids ba ON ba.id = b.author JOIN dids bs ON bs.id = b.subject \
               WHERE bs.did = $1 AND ba.did = ANY($2) \
             UNION ALL SELECT i.subject_did, true, r.list_uri FROM list_references r \
               JOIN subscribed_lists l ON l.list_uri = r.list_uri \
               JOIN subscribed_list_items i ON i.list_uri = r.list_uri \
               WHERE r.member_did = $1 AND r.source = 'block' AND {APPLIES} AND i.subject_did = ANY($2) AND NOT {follows}",
            follows = crate::private_contract::sql::subscriber_follows("$1", "i.subject_did"),
        ))
        .bind(&self.viewer)
        .bind(authors)
        .fetch_all(&self.pool)
        .await?;
        for (did, outbound, list) in rows {
            if !outbound {
                self.in_local.insert(did);
                continue;
            }
            match list {
                Some(list) => {
                    let smallest = self.out_lists.entry(did.clone()).or_insert_with(|| list.clone());
                    if list < *smallest {
                        *smallest = list;
                    }
                }
                None => {
                    self.out_direct.insert(did.clone());
                }
            }
            self.out_local.insert(did);
        }
        Ok(self.hidden(authors).await)
    }

    /// The Umbrae blocks Prism holds between the viewer and `authors`,
    /// either way, in one statement: hidden block lists' pairs and block
    /// spaces' (a block space is held only while its owner is a member).
    /// A local block each; the viewer's is a plain block, naming no list.
    /// Only pairs with the viewer are read. On failure the round's authors
    /// are never `Clear`, and false is returned.
    async fn hidden(&mut self, authors: &[String]) -> bool {
        match crate::private_contract::blocklists::involving(&self.pool, &self.viewer, authors).await {
            Ok(rows) => {
                for (owner, blocked, _) in rows {
                    if owner == self.viewer {
                        self.out_local.insert(blocked);
                    } else if blocked == self.viewer {
                        self.in_local.insert(owner);
                    }
                }
                true
            }
            Err(error) => {
                tracing::warn!(event = "threadlens_hidden_blocks_failed", %error, "reading hidden blocks for Thread Lens failed; nobody of the round is bridged");
                self.unsure.extend(authors.iter().cloned());
                false
            }
        }
    }

    /// The authors of `authors` this request has not judged yet, once
    /// each, without the viewer.
    fn fresh(&self, authors: &[String]) -> Vec<String> {
        let mut seen = HashSet::new();
        authors
            .iter()
            .filter(|did| **did != self.viewer && !self.judged.contains(*did) && seen.insert(*did))
            .cloned()
            .collect()
    }

    async fn ask(&self, others: &[String], max_calls: u32, force: Option<&str>) -> PairAnswers {
        if self.local_blocks {
            return match crate::hydration::interactions::local_pair_blocks(&self.pool, &self.viewer, others).await {
                Ok(answers) => PairAnswers { answers, levels: Vec::new(), calls: 1, vouches: true, unanswered: false },
                Err(error) => {
                    tracing::warn!(event = "threadlens_local_blocks_failed", %error, "reading stored blocks for Thread Lens failed; nobody is vouched for");
                    PairAnswers { calls: 1, unanswered: true, ..PairAnswers::default() }
                }
            };
        }
        let budget = PairBudget { max_calls, timeout: self.round_timeout };
        match &self.lookup {
            Some(lookup) => {
                let mut got = lookup.pair_answers(&self.viewer, others, budget, force).await;
                crate::hydration::interactions::lift_followed_pairs(&self.pool, &self.viewer, &mut got.answers).await;
                got
            }
            None => PairAnswers::default(),
        }
    }

    fn take(&mut self, authors: Vec<String>, answers: HashMap<String, PairAnswer>) {
        self.pairs.extend(answers);
        self.judged.extend(authors);
    }

    /// The baseline round: every author of the ordinary view, however
    /// many. It always runs first, and it decides the switch. When every
    /// author is settled from the cache it still makes one call, to read
    /// the level of the viewer's side: for one author Farsight accepts,
    /// or else for the viewer itself.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn baseline(&mut self, authors: &[String]) -> Result<(), sqlx::Error> {
        if self.no_blocks {
            return Ok(());
        }
        let authors = self.fresh(authors);
        let hidden_read = self.local(&authors).await?;
        let mut got = self.ask(&authors, u32::MAX, None).await;
        if got.calls == 0 && self.lookup.is_some() && !self.local_blocks {
            let one = authors.iter().find(|did| crate::farsight::did::canonical(did).is_some()).cloned();
            let forced = match &one {
                Some(did) => self.ask(std::slice::from_ref(did), 1, Some(did)).await,
                None => self.ask(std::slice::from_ref(&self.viewer), 1, None).await,
            };
            got.vouches = forced.vouches;
            got.calls = forced.calls;
            got.unanswered = forced.unanswered;
            got.levels.extend(forced.levels);
            got.answers.extend(forced.answers);
        }
        // On whenever Farsight answered every call of the round, at any
        // coverage level: only Farsight unreachable,
        // refusing or overloaded switches it off. A flagged pair still
        // stays undetermined, author by author.
        // Hidden blocks unread: off, failing closed.
        self.bridging = (self.lookup.is_some() || self.local_blocks) && got.calls > 0 && !got.unanswered && hidden_read;
        // Why bridging is on or off for this request, so a client's "can't
        // see around blocks" notice can be traced to its cause.
        let reason = if !hidden_read {
            "hidden_failed"
        } else if self.local_blocks {
            if self.bridging { "local" } else { "local_failed" }
        } else if self.lookup.is_none() {
            "no_farsight"
        } else if self.bridging && got.vouches {
            "vouched"
        } else if self.bridging {
            "answered_partial"
        } else if got.unanswered {
            "unanswered"
        } else {
            "no_call"
        };
        metrics::counter!(METRIC_BRIDGING, "state" => if self.bridging { "on" } else { "off" }, "reason" => reason).increment(1);
        self.baseline_done = true;
        self.take(authors, got.answers);
        Ok(())
    }

    /// A later round, for authors found beyond the ordinary view. Returns
    /// false, judging nobody, when the request's allowance of authors is
    /// spent: an allowance running out is not a verdict. With bridging
    /// off no round runs, and local blocks alone are read.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn round(&mut self, authors: &[String]) -> Result<bool, sqlx::Error> {
        debug_assert!(self.baseline_done, "the baseline round runs first");
        let authors = self.fresh(authors);
        if authors.is_empty() || self.no_blocks {
            return Ok(true);
        }
        if authors.len() > self.dids_left {
            return Ok(false);
        }
        self.dids_left -= authors.len();
        self.local(&authors).await?;
        let answers = if self.bridging { self.ask(&authors, u32::MAX, None).await.answers } else { HashMap::new() };
        self.take(authors, answers);
        Ok(true)
    }

    /// Distinct authors that may still be looked up in this request.
    #[must_use]
    pub fn dids_left(&self) -> usize {
        self.dids_left
    }

    /// The candidate round (thread outline design §5.3.1, N3, N7): of
    /// `posts` (URIs, in order), the longest prefix whose authors not yet
    /// judged fit in the allowance less the part kept for enforcement,
    /// `min(reserve, dids_left / 2)` as it was at the request's first
    /// candidate round: later rounds keep the same floor. Those authors are judged in one round, as
    /// [`Self::round`] judges them. Returns the prefix's length. It never
    /// refuses the whole set: a prefix of posts by authors already judged
    /// is always covered. A URI decided by its form names no author.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn round_prefix(&mut self, posts: &[String], reserve: usize) -> Result<usize, sqlx::Error> {
        debug_assert!(self.baseline_done, "the baseline round runs first");
        if self.no_blocks {
            return Ok(posts.len());
        }
        let floor = *self.reserve_floor.get_or_insert(reserve.min(self.dids_left / 2));
        let allowance = self.dids_left.saturating_sub(floor);
        let mut fresh: Vec<String> = Vec::new();
        let mut taken: HashSet<&str> = HashSet::new();
        let mut covered = 0;
        for uri in posts {
            let author = if crate::threadlens::thread::gap_by_form(uri).is_none() { crate::db::locks::uri_author(uri) } else { None };
            if let Some(did) = author
                && did != self.viewer
                && !self.judged.contains(did)
                && !taken.contains(did)
            {
                if fresh.len() >= allowance {
                    break;
                }
                taken.insert(did);
                fresh.push(did.to_string());
            }
            covered += 1;
        }
        if !fresh.is_empty() {
            self.dids_left -= fresh.len();
            self.local(&fresh).await?;
            let answers = if self.bridging { self.ask(&fresh, u32::MAX, None).await.answers } else { HashMap::new() };
            self.take(fresh, answers);
        }
        Ok(covered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::farsight::Relation;
    use crate::farsight::lookup::testing::{LIST, V, engine};
    use crate::test_support::fresh_db;
    use crate::xrpc::pools::{ChargeKey, Requester};

    const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const C: &str = "did:plc:cccccccccccccccccccccccc";
    const D: &str = "did:plc:dddddddddddddddddddddddd";

    fn pair(inbound: bool, outbound: bool, vouched: bool) -> PairAnswer {
        let relation = |on: bool| Relation { direct: false, list: on.then(|| LIST.to_string()), lists: Vec::new(), excepted: Vec::new() };
        PairAnswer { inbound: relation(inbound), outbound: relation(outbound), vouched, unflagged: vouched }
    }

    #[test]
    fn the_rules_in_order() {
        use Verdict::{BlockedByYou, BlockingYou, Clear, Undetermined};
        // 1. The viewer is never its own blocker.
        assert_eq!(decide(true, true, true, None, false), Clear);
        // 2. Local blocks, whatever Farsight says.
        assert_eq!(decide(false, true, false, Some(&pair(false, false, true)), true), BlockedByYou);
        assert_eq!(decide(false, false, true, None, false), BlockingYou);
        // 3 and 4. A block in the pair answer, vouched or not.
        assert_eq!(decide(false, false, false, Some(&pair(true, false, false)), true), BlockingYou);
        assert_eq!(decide(false, false, false, Some(&pair(false, true, false)), false), BlockedByYou);
        // Both directions, by any mix of rules: the half the viewer can change.
        assert_eq!(decide(false, false, true, Some(&pair(false, true, true)), true), BlockedByYou);
        assert_eq!(decide(false, false, false, Some(&pair(true, true, true)), true), BlockedByYou);
        // 5. Clear needs bridging on and a vouching, clean answer.
        assert_eq!(decide(false, false, false, Some(&pair(false, false, true)), true), Clear);
        assert_eq!(decide(false, false, false, Some(&pair(false, false, true)), false), Undetermined);
        assert_eq!(decide(false, false, false, Some(&pair(false, false, false)), true), Undetermined);
        assert_eq!(decide(false, false, false, None, true), Undetermined);
    }

    fn dids(all: &[&str]) -> Vec<String> {
        all.iter().map(ToString::to_string).collect()
    }

    /// The baseline round decides the switch; later rounds judge more
    /// authors within the allowance; with Farsight not vouching, or not
    /// configured, nobody is `Clear` and local blocks still apply.
    #[tokio::test]
    async fn rounds_and_the_switch() {
        let Some(db) = fresh_db("threadlens_verdict").await else {
            return;
        };
        let p = &db.pool;
        let (farsight, fake) = engine("").await;
        fake.blockers.lock().expect("blockers").insert(A.to_string());
        // The viewer blocks C directly; D blocks the viewer.
        for (author, subject, rkey) in [(V, C, "1"), (D, V, "2")] {
            crate::test_support::graph::block(p, author, subject, rkey).await;
        }
        let cfg = ThreadLensConfig { verdict_max_dids: 2, ..ThreadLensConfig::default() };
        let lookup = || Some(farsight.request(&Requester::new(ChargeKey::member(V))));
        let calls = || fake.calls.load(std::sync::atomic::Ordering::SeqCst);

        let mut judge = Judge::new(p.clone(), V, lookup(), &cfg);
        assert_eq!(judge.verdict(A), None, "nobody is judged before a round");
        judge.baseline(&dids(&[A, B, V, A])).await.expect("baseline");
        assert!(judge.bridging());
        assert_eq!((judge.verdict(A), judge.verdict(B), judge.verdict(V)), (Some(Verdict::BlockingYou), Some(Verdict::Clear), Some(Verdict::Clear)));
        assert_eq!(judge.verdict(C), None);
        // A later round: local blocks win; an author already judged is not
        // sent again; the allowance of two authors is then spent.
        assert!(judge.round(&dids(&[C, D, A])).await.expect("round"));
        assert_eq!((judge.verdict(C), judge.verdict(D)), (Some(Verdict::BlockedByYou), Some(Verdict::BlockingYou)));
        assert_eq!(calls(), 2);
        let more = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
        assert!(!judge.round(&dids(&[more])).await.expect("round"));
        assert_eq!(judge.verdict(more), None, "an allowance running out is not a verdict");

        // Everything cached: the baseline still makes one call for the
        // level, and bridging is on.
        let mut again = Judge::new(p.clone(), V, lookup(), &cfg);
        again.baseline(&dids(&[A, B])).await.expect("baseline");
        assert!(again.bridging());
        assert_eq!(calls(), 3);
        // Nobody but the viewer: the viewer itself is sent.
        let mut alone = Judge::new(p.clone(), V, lookup(), &cfg);
        alone.baseline(&dids(&[V])).await.expect("baseline");
        assert!(alone.bridging());
        assert_eq!(fake.asked.lock().expect("asked").last().expect("asked"), &[V.to_string()]);

        // Farsight answers at level partial (a firehose gap being repaired):
        // bridging stays on; an unflagged author is
        // Clear, and a block Farsight names still applies.
        *fake.level.lock().expect("level") = "partial";
        let fresh = "did:plc:ffffffffffffffffffffffff";
        let mut partial = Judge::new(p.clone(), V, lookup(), &cfg);
        partial.baseline(&dids(&[A, fresh])).await.expect("baseline");
        assert!(partial.bridging());
        assert_eq!((partial.verdict(A), partial.verdict(fresh)), (Some(Verdict::BlockingYou), Some(Verdict::Clear)));

        // Farsight does not answer in time: bridging is off, nobody is
        // Clear, and no later round calls.
        *fake.level.lock().expect("level") = "complete";
        *fake.delay_ms.lock().expect("delay") = u64::from(cfg.verdict_round_timeout_ms) + 400;
        let slow_author = "did:plc:gggggggggggggggggggggggg";
        let mut slow = Judge::new(p.clone(), V, lookup(), &cfg);
        slow.baseline(&dids(&[slow_author])).await.expect("baseline");
        assert!(!slow.bridging());
        assert_eq!(slow.verdict(slow_author), Some(Verdict::Undetermined));
        let before = calls();
        assert!(slow.round(&dids(&[C])).await.expect("round"));
        assert_eq!((slow.verdict(C), calls()), (Some(Verdict::BlockedByYou), before));
        *fake.delay_ms.lock().expect("delay") = 0;

        // Farsight not configured: off, with local blocks only.
        let mut none = Judge::new(p.clone(), V, None, &cfg);
        none.baseline(&dids(&[B, C])).await.expect("baseline");
        assert!(!none.bridging());
        assert_eq!((none.verdict(B), none.verdict(C)), (Some(Verdict::Undetermined), Some(Verdict::BlockedByYou)));
        db.drop_db().await;
    }

    use crate::private_contract::blocklists::testing::test_hide as hide;

    /// Farsight vouches for every author here; Prism's hidden blocks still
    /// apply, either way, as local blocks: the viewer's own a plain block
    /// with no list. A pair without the viewer changes nothing for it.
    #[tokio::test]
    async fn umbrae_hidden_blocks_are_local_blocks() {
        let Some(db) = fresh_db("threadlens_verdict_hidden").await else {
            return;
        };
        let p = &db.pool;
        let (farsight, _fake) = engine("").await;
        // The viewer hides A in its block space and B on a hidden list; C
        // and D block the viewer the same two ways; A blocks E, a third
        // party's pair.
        hide(p, V, A, true).await;
        hide(p, V, B, false).await;
        hide(p, C, V, true).await;
        hide(p, D, V, false).await;
        let e = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
        hide(p, A, e, true).await;
        let cfg = ThreadLensConfig::default();
        let lookup = Some(farsight.request(&Requester::new(ChargeKey::member(V))));
        let mut judge = Judge::new(p.clone(), V, lookup, &cfg);
        judge.baseline(&dids(&[A, B, C, D, e])).await.expect("baseline");
        assert!(judge.bridging());
        assert_eq!((judge.verdict(A), judge.verdict(B)), (Some(Verdict::BlockedByYou), Some(Verdict::BlockedByYou)), "the viewer's hidden blocks");
        assert_eq!((judge.verdict(C), judge.verdict(D)), (Some(Verdict::BlockingYou), Some(Verdict::BlockingYou)), "hidden blocks of the viewer");
        assert_eq!(judge.verdict(e), Some(Verdict::Clear), "a third party's hidden pair is not the viewer's");
        assert_eq!((judge.blocking_list(A), judge.blocking_list(B)), (None, None), "no list named");
        assert_eq!(judge.directions(C), (true, false));
        let known = judge.known_blocks();
        assert!(known.by_viewer.contains(A) && known.of_viewer.contains(C) && !known.by_viewer.contains(e) && !known.of_viewer.contains(e));

        // The third party, viewing: its own pair with A applies, the
        // viewer's pairs don't.
        let lookup = Some(farsight.request(&Requester::new(ChargeKey::member(e))));
        let mut third = Judge::new(p.clone(), e, lookup, &cfg);
        third.baseline(&dids(&[A, B, C, D, V])).await.expect("baseline");
        assert!(third.bridging());
        assert_eq!(third.verdict(A), Some(Verdict::BlockingYou));
        for did in [B, C, D, V] {
            assert_eq!(third.verdict(did), Some(Verdict::Clear), "{did} is clear for a third party");
        }
        db.drop_db().await;
    }

    /// The hidden-block read failing fails closed: in the baseline round
    /// bridging is off; in a later round nobody of it is `Clear`. Stored
    /// public blocks still apply.
    #[tokio::test]
    async fn umbrae_hidden_block_read_failing_bridges_nothing() {
        let Some(db) = fresh_db("threadlens_verdict_hidden_failed").await else {
            return;
        };
        let p = &db.pool;
        let (farsight, _fake) = engine("").await;
        crate::test_support::graph::block(p, V, C, "1").await;
        let cfg = ThreadLensConfig::default();
        let lookup = || Some(farsight.request(&Requester::new(ChargeKey::member(V))));
        // A later round failing: the baseline's authors stay Clear.
        let mut later = Judge::new(p.clone(), V, lookup(), &cfg);
        later.baseline(&dids(&[A])).await.expect("baseline");
        assert!(later.bridging());
        assert_eq!(later.verdict(A), Some(Verdict::Clear));
        crate::private_contract::blocklists::testing::test_break_hidden(p).await;
        assert!(later.round(&dids(&[B, C])).await.expect("round"));
        assert_eq!((later.verdict(B), later.verdict(C)), (Some(Verdict::Undetermined), Some(Verdict::BlockedByYou)));
        assert_eq!(later.verdict(A), Some(Verdict::Clear));
        // The baseline failing: off for the request.
        let mut judge = Judge::new(p.clone(), V, lookup(), &cfg);
        judge.baseline(&dids(&[A, C])).await.expect("baseline");
        assert!(!judge.bridging());
        assert_eq!((judge.verdict(A), judge.verdict(C)), (Some(Verdict::Undetermined), Some(Verdict::BlockedByYou)));
        assert!(judge.round(&dids(&[D])).await.expect("round"));
        assert_eq!(judge.verdict(D), Some(Verdict::Undetermined));
        db.drop_db().await;
    }
}
