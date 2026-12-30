//! `ViewContext` for one viewer (design §11.2): a snapshot loaded before
//! the access checks for the viewer and the DIDs involved.
//!
//! - `is_active`: the viewer from `actors`; anyone else from the stored
//!   writer status, `active` → yes, another status → no, missing or over
//!   24 h old → unknown. For `wanted` the last known status counts at any
//!   age.
//! - `blocked(a, b)`: yes when a block either way is stored; no only when
//!   both directions are known, a direction `x → y` being known when `x`
//!   is a member (Prism indexes members' blocks and list blocks);
//!   otherwise unknown, which denies. A pair on an owner's hidden block
//!   list is a block too, and so is one in an owner's block space
//!   (Umbrae v0.10.6), kept apart. A list's pair, public or hidden, is
//!   loaded only while its subscriber doesn't follow the other account
//!   (the list follow exemption); a block of one account always is, so
//!   every check over this snapshot, the library's included, sees list
//!   blocks with the exemption applied. [`Ctx::lifted`] lifts the blocks of
//!   one pair: whether a viewer would see something but for a block.
//! - Farsight (open access): a viewer pair left unknown is asked of
//!   Farsight on every Umbrae read ([`super::Umbrae::ctx`]); a pair it
//!   shows clear is known not to block both ways ([`Ctx::mark_clear`]),
//!   after every block Prism holds. No answer leaves it unknown.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, TimeDelta, Utc};
use sqlx::PgPool;
use umbrae::{Tri, ViewContext};

/// A status older than this is unknown for serving.
pub(crate) const SERVE_AGE: TimeDelta = TimeDelta::hours(24);

/// The snapshot.
#[derive(Debug, Clone, Default)]
pub(crate) struct Ctx {
    viewer: Option<String>,
    viewer_active: bool,
    active: HashMap<String, Tri>,
    members: HashSet<String>,
    /// `(a, b)` → whether `a` blocks `b`, for the pairs loaded.
    blocks: HashMap<(String, String), bool>,
    /// `(owner, blocked)` from block spaces: a block, a notice only to its
    /// two accounts.
    hidden: HashSet<(String, String)>,
    /// `(a, b)` known not to block, whatever is stored: [`Ctx::lifted`].
    lifted: HashSet<(String, String)>,
    /// `(a, b)` Farsight shows clear: no block, unless Prism holds one.
    clear: HashSet<(String, String)>,
    /// The DIDs loaded besides the viewer.
    others: Vec<String>,
}

impl Ctx {
    /// Load the snapshot for `viewer` and `dids`; `any_age` counts the last
    /// known status whatever its age.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn load(pool: &PgPool, viewer: Option<&str>, dids: &[String], any_age: bool) -> Result<Self, sqlx::Error> {
        let mut all: Vec<String> = dids.to_vec();
        if let Some(v) = viewer {
            all.push(v.to_string());
        }
        all.sort();
        all.dedup();
        let rows: Vec<(String, String, DateTime<Utc>)> =
            sqlx::query_as("SELECT did, status, checked_at FROM private_space_writers WHERE did = ANY($1)").bind(&all).fetch_all(pool).await?;
        let now = Utc::now();
        let active = rows
            .into_iter()
            .map(|(did, status, at)| {
                let tri = match status.as_str() {
                    "active" if any_age || now - at <= SERVE_AGE => Tri::Yes,
                    "active" | "unknown" => Tri::Unknown,
                    _ => Tri::No,
                };
                (did, tri)
            })
            .collect();
        let members: HashSet<String> = sqlx::query_scalar("SELECT did FROM members WHERE did = ANY($1)").bind(&all).fetch_all(pool).await?.into_iter().collect();
        let others: Vec<String> = all.iter().filter(|d| Some(d.as_str()) != viewer).cloned().collect();
        let mut ctx = Self { viewer: viewer.map(str::to_string), viewer_active: false, active, members, blocks: HashMap::new(), hidden: HashSet::new(), lifted: HashSet::new(), clear: HashSet::new(), others };
        if let Some(v) = viewer {
            let status: Option<String> =
                sqlx::query_scalar("SELECT account_status FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1)").bind(v).fetch_optional(pool).await?;
            ctx.viewer_active = status.as_deref() == Some("active");
            // One statement for every DID, the same sources per pair.
            let others = ctx.others.clone();
            for (did, a, b) in super::super::schema::blocks_with(pool, v, &others).await? {
                ctx.blocks.insert((v.to_string(), did.clone()), a);
                ctx.blocks.insert((did, v.to_string()), b);
            }
            // Hidden block lists (§31.5): ORed in, only ever `true`,
            // so an unknown direction never becomes a known `false`.
            // Block spaces' pairs (Umbrae v0.10.6) apart, also only `true`.
            for (owner, blocked, hidden) in super::blocklists::involving(pool, v, &others).await? {
                if hidden {
                    ctx.hidden.insert((owner, blocked));
                } else {
                    ctx.blocks.insert((owner, blocked), true);
                }
            }
        }
        Ok(ctx)
    }

    /// A snapshot from fixed answers (tests).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn fixed(viewer: &str, active: &[(&str, Tri)], members: &[&str], blocks: &[(&str, &str)]) -> Self {
        let members: HashSet<String> = members.iter().map(|s| s.to_string()).collect();
        let mut out = Self {
            viewer: Some(viewer.to_string()),
            viewer_active: true,
            active: active.iter().map(|(d, t)| (d.to_string(), *t)).collect(),
            members,
            blocks: HashMap::new(),
            hidden: HashSet::new(),
            lifted: HashSet::new(),
            clear: HashSet::new(),
            others: active.iter().map(|(d, _)| d.to_string()).filter(|d| d != viewer).collect(),
        };
        for (a, b) in blocks {
            out.blocks.insert((a.to_string(), b.to_string()), true);
        }
        let dids: Vec<String> = out.active.keys().cloned().collect();
        for d in dids {
            out.blocks.entry((viewer.to_string(), d.clone())).or_insert(false);
            out.blocks.entry((d, viewer.to_string())).or_insert(false);
        }
        out
    }

    /// Whether `did` is a Prism member (loaded with the snapshot): an
    /// account Prism admits.
    pub(crate) fn is_member(&self, did: &str) -> bool {
        self.members.contains(did)
    }

    /// The same snapshot with every block between `a` and `b` lifted, both
    /// ways known not to block: whether one would see something but for a
    /// block with the other, of any kind.
    #[must_use]
    pub(crate) fn lifted(&self, a: &str, b: &str) -> Self {
        let mut out = self.clone();
        out.lifted.insert((a.to_string(), b.to_string()));
        out.lifted.insert((b.to_string(), a.to_string()));
        out
    }

    /// The viewer's pairs `(viewer, other)` whose block is unknown: those
    /// the Farsight step asks.
    pub(crate) fn unknown_pairs(&self) -> Vec<(String, String)> {
        let Some(v) = self.viewer.as_deref() else { return Vec::new() };
        self.others.iter().filter(|o| self.blocked(v, o) == Tri::Unknown).map(|o| (v.to_string(), o.clone())).collect()
    }

    /// Every banned DID in the snapshot not active (`Tri::No`), the
    /// viewer included: a banned account's spaces, posts, interactions and
    /// notifications are served to nobody, as a suspended account's.
    pub(crate) fn mark_banned(&mut self, banned: impl Fn(&str) -> bool) {
        if self.viewer.as_deref().is_some_and(&banned) {
            self.viewer_active = false;
        }
        for did in self.others.iter().filter(|d| banned(d)) {
            self.active.insert(did.clone(), Tri::No);
        }
    }

    /// `a` and `b` shown clear by Farsight: known not to block either way,
    /// unless Prism holds a block between them.
    pub(crate) fn mark_clear(&mut self, a: &str, b: &str) {
        self.clear.insert((a.to_string(), b.to_string()));
        self.clear.insert((b.to_string(), a.to_string()));
    }

    /// Whether the snapshot holds a block-space pair `owner` → `blocked`.
    pub(crate) fn hides(&self, owner: &str, blocked: &str) -> bool {
        self.hidden.contains(&(owner.to_string(), blocked.to_string()))
    }

    /// Whether `a` is known to block `b`, by any block: a public block, a
    /// list block, a hidden block list's pair or a block space's.
    pub(crate) fn blocks(&self, a: &str, b: &str) -> bool {
        self.direction(a, b) == Some(true)
    }

    /// One direction: `Some(blocks)` when known.
    fn direction(&self, x: &str, y: &str) -> Option<bool> {
        if self.lifted.contains(&(x.to_string(), y.to_string())) {
            return Some(false);
        }
        if self.hides(x, y) {
            return Some(true);
        }
        let key = (x.to_string(), y.to_string());
        match self.blocks.get(&key) {
            Some(true) => Some(true),
            _ if self.clear.contains(&key) => Some(false),
            Some(false) if self.members.contains(x) => Some(false),
            _ => None,
        }
    }
}

impl super::Umbrae {
    /// [`Ctx::load`] with Umbrae bans (a banned account not active) and
    /// the Farsight step: every viewer pair left unknown
    /// is asked through the private reads' `blocks.check` path
    /// ([`crate::private_tier::farsight_gate::not_clear`]), whatever the
    /// open access switch says; a pair shown clear is known not to block.
    /// Without Farsight, or with no answer, the pair stays unknown.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn ctx(&self, viewer: Option<&str>, dids: &[String], any_age: bool) -> Result<Ctx, sqlx::Error> {
        let mut ctx = Ctx::load(&self.pool, viewer, dids, any_age).await?;
        ctx.mark_banned(|d| self.banned(d));
        let unknown = ctx.unknown_pairs();
        if unknown.is_empty() {
            return Ok(ctx);
        }
        let Some(checks) = self.hydrator.get().and_then(|h| h.farsight()).map(|f| f.checks().clone()) else {
            return Ok(ctx);
        };
        let not_clear = crate::private_tier::farsight_gate::not_clear(&self.pool, &checks, &crate::private_tier::farsight_gate::Memo::default(), &unknown).await?;
        for (a, b) in unknown.iter().filter(|p| !not_clear.contains(*p)) {
            ctx.mark_clear(a, b);
        }
        Ok(ctx)
    }
}

impl ViewContext for Ctx {
    fn is_active(&self, did: &str) -> Tri {
        if self.viewer.as_deref() == Some(did) {
            return if self.viewer_active { Tri::Yes } else { Tri::No };
        }
        self.active.get(did).copied().unwrap_or(Tri::Unknown)
    }

    fn blocked(&self, a: &str, b: &str) -> Tri {
        match (self.direction(a, b), self.direction(b, a)) {
            (Some(true), _) | (_, Some(true)) => Tri::Yes,
            (Some(false), Some(false)) => Tri::No,
            _ => Tri::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A block either way is yes; no only with both directions known; an
    /// unknown status or an unloaded pair is unknown.
    #[test]
    fn blocks_and_statuses() {
        let ctx = Ctx::fixed("did:plc:v", &[("did:plc:m", Tri::Yes), ("did:plc:n", Tri::Yes), ("did:plc:b", Tri::Yes)], &["did:plc:v", "did:plc:m"], &[("did:plc:b", "did:plc:v")]);
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:m"), Tri::No, "both members");
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:n"), Tri::Unknown, "a non-member's direction is unknown");
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:b"), Tri::Yes, "a stored block, whoever made it");
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:z"), Tri::Unknown, "not loaded");
        assert_eq!(ctx.is_active("did:plc:v"), Tri::Yes);
        assert_eq!(ctx.is_active("did:plc:z"), Tri::Unknown);
    }

    /// A pair Farsight shows clear is known both ways; a block Prism holds
    /// still wins; the unknown pairs are the viewer's only.
    #[test]
    fn farsight_clear_after_held_blocks() {
        let mut ctx = Ctx::fixed("did:plc:v", &[("did:plc:n", Tri::Yes), ("did:plc:b", Tri::Yes), ("did:plc:m", Tri::Yes)], &["did:plc:v", "did:plc:m"], &[("did:plc:b", "did:plc:v")]);
        assert_eq!(ctx.unknown_pairs(), vec![("did:plc:v".to_string(), "did:plc:n".to_string())]);
        ctx.mark_clear("did:plc:v", "did:plc:n");
        ctx.mark_clear("did:plc:v", "did:plc:b");
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:n"), Tri::No, "shown clear");
        assert_eq!(ctx.blocked("did:plc:n", "did:plc:v"), Tri::No);
        assert_eq!(ctx.blocked("did:plc:v", "did:plc:b"), Tri::Yes, "a held block wins");
        assert!(ctx.unknown_pairs().is_empty());
    }
}
