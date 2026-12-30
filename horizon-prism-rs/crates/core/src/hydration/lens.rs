//! Thread Lens hydration (design-v3 §5.15; proposed locked decision 38).
//!
//! Thread Lens is for signed-in callers (ready members only, or every
//! signed-in account, by `threadlens.access`) and its responses are for the
//! caller:
//! - post views carry the caller's viewer state, as ordinary member views
//!   do. For a caller that is not a ready member (a visitor) that is
//!   `blockedBy` from the request's verdicts and nothing else;
//! - the blocks the request knows (its verdicts) are supplied to every
//!   hydration step through [`super::with_known_blocks`], so local and
//!   upstream views agree with the gaps the response shows;
//! - a node can carry continuation markers: a statement about work the
//!   response did not do, never about a block.
//!
//! Responses are sealed [`PublicEmit`]s built here (§7.2).

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::normalize::{NormalizeReport, is_private_uri};
use super::upstream::ViewSource;
use super::{CountMode, HydrationError, Hydrator, PublicEmit, Viewer};
use crate::db::locks::uri_author;
use crate::moderation::Gate;
use crate::threadlens::gaps::Gap;
use crate::xrpc::pools::Requester;

/// Where a response stopped short of a node's surroundings (§5.15.14).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Markers {
    /// The node has a parent the response does not include, because the
    /// walk stopped for `parentHeight`, the page budget or an allowance.
    pub more_parents: bool,
    /// The node's replies were not read to their end. The inner value is
    /// the position to resume from, absent when none was read.
    pub more_replies: Option<Option<String>>,
    /// The posts between this node and the next node of the parent chain
    /// are not known: the next node is a deleted or missing post whose own
    /// parent could not be read (`gapBelow`).
    pub gap_below: bool,
}

impl Markers {
    #[must_use]
    pub fn any(&self) -> bool {
        self.more_parents || self.more_replies.is_some()
    }
}

/// One `lensNode` (§5.15.15).
#[derive(Debug, Clone, PartialEq)]
pub enum LensNode {
    Post {
        uri: String,
        parent_uri: Option<String>,
        root_uri: Option<String>,
        post: Value,
        markers: Markers,
        /// The thread root's threadgate hides it from the caller
        /// (`hiddenByThreadgate`, Thread Lens amendment 1 §2).
        hidden: bool,
        /// The post view, its quote card included, is what the reader's own
        /// AppView would show, but for the reader's mutes (`embedWhole`,
        /// threadlens-quoted-posts design §2). Set last, before the
        /// response is serialized.
        embed_whole: bool,
    },
    Gap {
        uri: String,
        parent_uri: Option<String>,
        gap: Gap,
        markers: Markers,
        /// As on a post node.
        hidden: bool,
        /// On a `blocked-by-you` gap whose block comes through a list: one
        /// of the caller's own block lists that holds the author
        /// (`blockingByListUri`, Thread Lens amendment 1 §2A).
        blocking_list: Option<String>,
    },
}

impl LensNode {
    #[must_use]
    pub fn uri(&self) -> &str {
        match self {
            Self::Post { uri, .. } | Self::Gap { uri, .. } => uri,
        }
    }

    #[must_use]
    pub fn parent_uri(&self) -> Option<&str> {
        match self {
            Self::Post { parent_uri, .. } | Self::Gap { parent_uri, .. } => parent_uri.as_deref(),
        }
    }

    #[must_use]
    pub fn markers(&self) -> &Markers {
        match self {
            Self::Post { markers, .. } | Self::Gap { markers, .. } => markers,
        }
    }

    pub fn markers_mut(&mut self) -> &mut Markers {
        match self {
            Self::Post { markers, .. } | Self::Gap { markers, .. } => markers,
        }
    }

    /// Whether the thread root's threadgate hides the node from the caller.
    #[must_use]
    pub fn hidden_by_threadgate(&self) -> bool {
        match self {
            Self::Post { hidden, .. } | Self::Gap { hidden, .. } => *hidden,
        }
    }

    /// Name the caller's list on a `blocked-by-you` gap; nothing on any
    /// other node.
    pub fn set_blocking_list(&mut self, list: Option<String>) {
        if let Self::Gap { gap: Gap::BlockedByYou, blocking_list, .. } = self {
            *blocking_list = list;
        }
    }

    pub fn set_hidden_by_threadgate(&mut self, on: bool) {
        match self {
            Self::Post { hidden, .. } | Self::Gap { hidden, .. } => *hidden = on,
        }
    }

    /// A post node, taking the parent and root from the record's reply ref.
    #[must_use]
    pub fn post(post: Value) -> Self {
        let get = |p: &str| post.pointer(p).and_then(Value::as_str).map(str::to_string);
        Self::Post {
            uri: get("/uri").unwrap_or_default(),
            parent_uri: get("/record/reply/parent/uri"),
            root_uri: get("/record/reply/root/uri"),
            post,
            markers: Markers::default(),
            hidden: false,
            embed_whole: false,
        }
    }

    /// Whether the node carries `embedWhole`. Only a post node can.
    #[must_use]
    pub fn embed_whole(&self) -> bool {
        matches!(self, Self::Post { embed_whole: true, .. })
    }

    /// A gap with no markers.
    #[must_use]
    pub fn gap(uri: &str, parent_uri: Option<String>, gap: Gap) -> Self {
        Self::Gap {
            uri: uri.to_string(),
            parent_uri,
            gap,
            markers: Markers::default(),
            hidden: false,
            blocking_list: None,
        }
    }

    /// A post node, or a gap for a block between the viewer and its author:
    /// the walks go through either.
    #[must_use]
    pub fn walkable(&self) -> bool {
        match self {
            Self::Post { .. } => true,
            Self::Gap { gap, .. } => gap.known_block(),
        }
    }

    /// Whether the node's replies are known to be none: a post view whose
    /// `replyCount` is present and zero. A view with no count (one built
    /// from a bare record) says nothing, and counts as having some.
    #[must_use]
    pub fn no_replies(&self) -> bool {
        match self {
            Self::Post { post, .. } => post.get("replyCount").and_then(Value::as_u64) == Some(0),
            Self::Gap { .. } => false,
        }
    }

    fn to_json(&self) -> Value {
        let mut v = match self {
            Self::Post { uri, root_uri, post, embed_whole, .. } => {
                let mut v = json!({"$type": "app.nearhorizon.threadLens.defs#postNode", "uri": uri, "post": post});
                if let Some(r) = root_uri {
                    v["rootUri"] = json!(r);
                }
                // Only when true: absent says nothing (threadlens-quoted-posts
                // design §2).
                if *embed_whole {
                    v["embedWhole"] = json!(true);
                }
                v
            }
            Self::Gap { uri, gap, blocking_list, .. } => {
                let mut v = json!({"$type": "app.nearhorizon.threadLens.defs#gapNode", "uri": uri, "gap": gap.label()});
                // Only a `blocked-by-you` gap names a list: the caller's own.
                if *gap == Gap::BlockedByYou
                    && let Some(list) = blocking_list
                {
                    v["blockingByListUri"] = json!(list);
                }
                v
            }
        };
        if let Some(p) = self.parent_uri() {
            v["parentUri"] = json!(p);
        }
        // On any node kind: the flag reads only the URI and the thread's
        // gate (amendment 1 §2.2). No other part of the gate is set here.
        if self.hidden_by_threadgate() {
            v["hiddenByThreadgate"] = json!(true);
        }
        if self.markers().gap_below {
            v["gapBelow"] = json!(true);
        }
        // Only a post node or a known-block gap carries a marker.
        if self.walkable() {
            let markers = self.markers();
            if markers.more_parents {
                v["moreParents"] = json!(true);
            }
            if let Some(cursor) = &markers.more_replies {
                v["moreReplies"] = match cursor {
                    Some(c) => json!({ "cursor": c }),
                    None => json!({}),
                };
            }
        }
        v
    }
}

/// The DIDs a post record's facets mention.
fn mentions(record: &Value) -> HashSet<String> {
    record
        .get("facets")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|f| f.get("features").and_then(Value::as_array).cloned().unwrap_or_default())
        .filter(|f| f.get("$type").and_then(Value::as_str) == Some("app.bsky.richtext.facet#mention"))
        .filter_map(|f| f.get("did").and_then(Value::as_str).map(str::to_string))
        .collect()
}

/// A thread root's threadgate, as Thread Lens reads it: the replies it
/// hides and its `allow` rules (`None` when the field is absent: anyone
/// may reply).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LensGate {
    pub hidden: HashSet<String>,
    pub allow: Option<Vec<Value>>,
}

/// The state of bridging for one request (§5.15.16).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bridging {
    /// Off: the response is the ordinary view.
    Off,
    /// On, and at least one candidate was held back because the server
    /// could not check the viewer's blocks for its author.
    Limited,
    /// On, and nothing was held back for that reason.
    Full,
}

impl Bridging {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Limited => "limited",
            Self::Full => "full",
        }
    }
}

/// `threadLens.getThread` output. `truncated` says that some node carries
/// a continuation marker.
#[must_use]
pub fn lens_thread(anchor: &str, nodes: &[LensNode], bridging: Bridging, member: bool) -> PublicEmit<Value> {
    count_gaps("getThread", nodes);
    let truncated = nodes.iter().any(|n| n.walkable() && n.markers().any());
    PublicEmit::new(json!({
        "anchor": anchor,
        "nodes": nodes.iter().map(LensNode::to_json).collect::<Vec<_>>(),
        "truncated": truncated,
        "bridging": bridging.label(),
        "servedAs": served_as(member),
    }))
}

/// `servedAs` (threadlens-hydration design §3.2): whose viewer state the
/// post views carry. `member`: a ready member's, from its own records here;
/// `visitor`: none but the request's blocks.
fn served_as(member: bool) -> &'static str {
    if member { "member" } else { "visitor" }
}

/// `threadLens.resolve` output. Items carry no markers.
#[must_use]
pub fn lens_items(nodes: &[LensNode], bridging: Bridging, member: bool) -> PublicEmit<Value> {
    count_gaps("resolve", nodes);
    let items: Vec<Value> = nodes
        .iter()
        .map(|n| {
            let mut v = n.to_json();
            if let Some(m) = v.as_object_mut() {
                m.remove("moreParents");
                m.remove("moreReplies");
            }
            v
        })
        .collect();
    PublicEmit::new(json!({ "items": items, "bridging": bridging.label(), "servedAs": served_as(member) }))
}

/// `aster.getPostThread` output: `getThread`'s, without `bridging` and
/// `servedAs` (always a signed-out reader's, with every block set aside).
#[must_use]
pub fn aster_thread(anchor: &str, nodes: &[LensNode]) -> PublicEmit<Value> {
    count_gaps("aster.getPostThread", nodes);
    let truncated = nodes.iter().any(|n| n.walkable() && n.markers().any());
    PublicEmit::new(json!({
        "anchor": anchor,
        "nodes": nodes.iter().map(LensNode::to_json).collect::<Vec<_>>(),
        "truncated": truncated,
    }))
}

/// Gap nodes sent, by answer and gap kind.
pub const METRIC_GAPS: &str = "threadlens_gaps_total";

/// Count the gaps in an answer about to be sent.
fn count_gaps(answer: &'static str, nodes: &[LensNode]) {
    for node in nodes {
        if let LensNode::Gap { gap, .. } = node {
            metrics::counter!(METRIC_GAPS, "answer" => answer, "gap" => gap.label()).increment(1);
        }
    }
}

const BLOCKED_POST: &str = "app.bsky.feed.defs#blockedPost";
const VIEW_BLOCKED: &str = "app.bsky.embed.record#viewBlocked";

/// Whether `m` is a post an upstream AppView sent as blocked: a
/// `#blockedPost` (a thread node or a reply ref) or a `#viewBlocked` quote.
fn blocked_kind(m: &serde_json::Map<String, Value>) -> Option<&'static str> {
    match m.get("$type").and_then(Value::as_str) {
        Some(BLOCKED_POST) => Some(BLOCKED_POST),
        Some(VIEW_BLOCKED) => Some(VIEW_BLOCKED),
        _ => None,
    }
}

/// The URIs of every post `view` shows as blocked (`#blockedPost`,
/// `#viewBlocked`), once each, in the order met. For a request that sets
/// every block aside (the Reveal reads), which reads each again.
#[must_use]
pub fn blocked_refs(view: &Value) -> Vec<String> {
    fn go(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Array(items) => items.iter().for_each(|item| go(item, out)),
            Value::Object(m) => {
                if blocked_kind(m).is_some() {
                    if let Some(uri) = m.get("uri").and_then(Value::as_str)
                        && !out.iter().any(|u| u == uri)
                    {
                        out.push(uri.to_string());
                    }
                    return;
                }
                m.values().for_each(|child| go(child, out));
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    go(view, &mut out);
    out
}

/// Replace, anywhere in `view`, each post shown as blocked whose URI
/// `found` holds: with its `postView` (a `#blockedPost`) or its
/// `#viewRecord` (a `#viewBlocked` quote) when `found` has one, else with
/// the not-found form. `found`'s views were built by hydration for the same
/// request.
pub fn replace_blocked(view: &mut Value, found: &HashMap<String, Option<Value>>) {
    match view {
        Value::Array(items) => items.iter_mut().for_each(|item| replace_blocked(item, found)),
        Value::Object(m) => {
            if let Some(kind) = blocked_kind(m) {
                let uri = m.get("uri").and_then(Value::as_str).unwrap_or_default().to_string();
                let Some(post) = found.get(&uri) else {
                    return;
                };
                *view = match (kind, post) {
                    (BLOCKED_POST, Some(post)) => {
                        let mut post = post.clone();
                        post["$type"] = json!("app.bsky.feed.defs#postView");
                        post
                    }
                    (BLOCKED_POST, None) => json!({"$type": "app.bsky.feed.defs#notFoundPost", "uri": uri, "notFound": true}),
                    (_, Some(post)) => super::refract::view_record(post),
                    (_, None) => json!({"$type": "app.bsky.embed.record#viewNotFound", "uri": uri, "notFound": true}),
                };
                return;
            }
            m.values_mut().for_each(|child| replace_blocked(child, found));
        }
        _ => {}
    }
}

/// [`replace_blocked`] over a response body.
#[must_use]
pub fn unblocked(emit: PublicEmit<Value>, found: &HashMap<String, Option<Value>>) -> PublicEmit<Value> {
    let mut view = emit.inner().clone();
    replace_blocked(&mut view, found);
    PublicEmit::new(view)
}

/// Every account a view names: authors, creators and the authorities of
/// the at-uris in it (reply parents and roots, embedded records). These
/// are the authors a baseline round judges (§5.15.6).
#[must_use]
pub fn named_accounts(view: &Value) -> HashSet<String> {
    fn go(v: &Value, key: Option<&str>, out: &mut HashSet<String>) {
        match v {
            Value::Array(items) => items.iter().for_each(|item| go(item, None, out)),
            Value::Object(m) => m.iter().for_each(|(k, child)| go(child, Some(k), out)),
            Value::String(s) => {
                if key == Some("did") && s.starts_with("did:") {
                    out.insert(s.clone());
                } else if key == Some("uri")
                    && s.starts_with("at://")
                    && let Some(author) = uri_author(s)
                    && author.starts_with("did:")
                {
                    out.insert(author.to_string());
                }
            }
            _ => {}
        }
    }
    let mut out = HashSet::new();
    go(view, None, &mut out);
    out
}

impl Hydrator {
    /// The §7.10 gate for a lens URI: `Hidden` and `Collapsed` (`!hide`) are
    /// both not shown, and no source is consulted. The author's status is
    /// read only if it is in S or a member (§11 G-9).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_visible(&self, req: &Requester, uri: &str) -> Result<bool, sqlx::Error> {
        Ok(self.gate(req, uri).await? == Gate::Visible)
    }

    /// The baseline (§5.15.7): the tree the ordinary thread view returns
    /// for this viewer and anchor, or `None` where that view finds nothing.
    /// Run inside [`super::with_known_blocks`], it treats the request's
    /// blocks as it treats any other of the viewer's.
    ///
    /// Replies the root's threadgate hides are kept, with what is beneath
    /// them: Thread Lens flags them instead of leaving them out (amendment
    /// 1 §2.4). The second value is the gate view the ordinary assembly
    /// returned with the tree, read for its hidden replies; the response
    /// has no gate field.
    ///
    /// `memo` carries the upstream thread from the collect assembly to the
    /// emit assembly of one request, so it is fetched once.
    ///
    /// The third value is the source of the branch this call took
    /// (threadlens-quoted-posts design §4): only `Cascade` means the tree's
    /// top-level post views are an upstream AppView's answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_baseline(
        &self,
        viewer: &Viewer,
        req: &Requester,
        anchor: &str,
        depth: u32,
        parent_height: u32,
        memo: &super::thread::ThreadMemo,
    ) -> Result<Option<(Value, Option<Value>, ViewSource)>, HydrationError> {
        Ok(self
            .thread_tree_memo(viewer, req, anchor, depth, parent_height, true, Some(memo))
            .await?
            .ok()
            .map(|((tree, gate), source)| (tree, gate, source)))
    }

    /// The thread root a stored post names: its `reply_root_uri`, or the
    /// post itself when it is not a reply. `None` when it is not stored.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_stored_root(&self, uri: &str) -> Result<Option<String>, sqlx::Error> {
        let row: Option<(Option<String>,)> = sqlx::query_as(&format!(
            "SELECT {} FROM {}",
            crate::db::posts::ref_sql("p", crate::db::ids::Slot::Root),
            crate::db::posts::rows_named(1)
        ))
        .bind(std::slice::from_ref(&uri.to_string()))
            .fetch_optional(self.pool())
            .await?;
        Ok(row.map(|(root,)| root.unwrap_or_else(|| uri.to_string())))
    }

    /// The valid stored threadgate of each of `roots` that has one: its
    /// record key is the root's and its author the root's author
    /// (design-v4 §8.3). Public `threadgates` only.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_root_gates(&self, roots: &[String]) -> Result<HashMap<String, LensGate>, sqlx::Error> {
        if roots.is_empty() {
            return Ok(HashMap::new());
        }
        let gates = crate::db::gates::valid(self.pool(), crate::db::gates::Kind::Threadgate, roots).await?;
        Ok(gates
            .into_iter()
            .map(|(root, g)| {
                let gate = LensGate {
                    hidden: g.hidden_replies().into_iter().collect(),
                    allow: g.allow().and_then(|a| a.as_array().cloned()),
                };
                (root, gate)
            })
            .collect())
    }

    /// `viewer.replyDisabled` for the caller on the posts of the thread
    /// rooted at `root`, under `gate` (threadlens-hydration design §3.4).
    /// Read from this AppView's own rows only: no source is asked anything
    /// about the caller. `None` leaves the field out, when the answer
    /// cannot be known that way.
    ///
    /// - The root's author may always reply; with no `allow`, anyone may;
    ///   with an empty `allow`, nobody else may.
    /// - Beyond that, only a ready member's rules are read: a visitor's
    ///   follows and list memberships are not looked up (design-v4
    ///   §5.15.17). `followerRule` (the caller follows the author) reads
    ///   the caller's own follows, all stored; `followingRule` (the author
    ///   follows the caller) is known when the follow is stored, or when the
    ///   author is a ready member, whose own follows are all stored;
    ///   `listRule` is read only for a list a ready member owns, whose items
    ///   are stored; `mentionRule` from the root's record (`root_record`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_reply_disabled(&self, viewer: &Viewer, root: &str, gate: &LensGate, root_record: &Value) -> Result<Option<bool>, sqlx::Error> {
        let Some(me) = viewer.did.as_deref() else {
            return Ok(None);
        };
        let author = uri_author(root).unwrap_or_default();
        if me == author {
            return Ok(Some(false));
        }
        let Some(rules) = &gate.allow else {
            return Ok(Some(false));
        };
        if rules.is_empty() {
            return Ok(Some(true));
        }
        if viewer.state_did().is_none() {
            return Ok(None);
        }
        let mut complete = true;
        for rule in rules {
            let allowed = match rule.get("$type").and_then(Value::as_str).unwrap_or_default() {
                "app.bsky.feed.threadgate#mentionRule" => Some(mentions(root_record).contains(me)),
                "app.bsky.feed.threadgate#followerRule" => Some(self.lens_follows(me, author).await?),
                // A follow of the caller by a non-member is stored only from
                // the firehose since the caller joined: only a ready
                // member's own follows are all here.
                "app.bsky.feed.threadgate#followingRule" => {
                    if self.lens_follows(author, me).await? {
                        Some(true)
                    } else if self.is_ready_member(author).await? {
                        Some(false)
                    } else {
                        None
                    }
                }
                "app.bsky.feed.threadgate#listRule" => {
                    let list = rule.get("list").and_then(Value::as_str).unwrap_or_default();
                    if super::lists::is_list_uri(list) && self.is_ready_member(uri_author(list).unwrap_or_default()).await? {
                        Some(crate::db::lists::on_list(self.pool(), list, me).await?)
                    } else {
                        None
                    }
                }
                // A rule this version does not know.
                _ => None,
            };
            match allowed {
                Some(true) => return Ok(Some(false)),
                Some(false) => {}
                None => complete = false,
            }
        }
        Ok(complete.then_some(true))
    }

    /// Whether `follower` follows `subject`, from the stored `follows`.
    async fn lens_follows(&self, follower: &str, subject: &str) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM follows f WHERE f.author = (SELECT id FROM dids WHERE did = $1) AND f.subject = (SELECT id FROM dids WHERE did = $2))")
            .bind(follower)
            .bind(subject)
            .fetch_one(self.pool())
            .await
    }

    /// Local post views for `uris`, hydrated for the viewer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_local_posts(&self, viewer: &Viewer, req: &Requester, uris: &[String]) -> Result<HashMap<String, Value>, sqlx::Error> {
        let ctx = self.post_context_for(Some(viewer), req, uris, CountMode::List, &[], &[]).await?;
        Ok(uris
            .iter()
            .filter(|u| ctx.gates.get(*u).copied().unwrap_or(Gate::Visible) == Gate::Visible)
            .filter_map(|u| ctx.post_view(u).map(|v| (u.clone(), v)))
            .collect())
    }

    /// Normalize an upstream view for the viewer (§II-8.6): local viewer
    /// state and labels replace the upstream's, and counts are enriched
    /// (once: `normalized` does it).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_normalize(&self, viewer: &Viewer, req: &Requester, view: Value) -> Result<(Value, NormalizeReport), sqlx::Error> {
        let (view, report, _) = self.normalized(viewer, req, view).await?;
        Ok((view, report))
    }

    /// Whether `record_tombstones` holds the URI (§10.4 `deleted`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn tombstoned(&self, uri: &str) -> Result<bool, sqlx::Error> {
        Ok(!crate::db::tombstones::tombstoned(self.pool(), &[uri.to_string()]).await?.is_empty())
    }

    /// Of `uris`, those `record_tombstones` holds, in one read.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn tombstoned_many(&self, uris: &[String]) -> Result<HashSet<String>, sqlx::Error> {
        crate::db::tombstones::tombstoned(self.pool(), uris).await
    }

    /// Whether the author's account is locally known to be `active`, and no
    /// takedown relay's suspension hides it. "Locally known" needs the author in scope or a member: the row of any
    /// other DID (a private owner, the author of a private reply) is
    /// treated as absent (design-v3 §11 G-9, §II-10.4; R3-142).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn account_known_active(&self, did: &str) -> Result<bool, sqlx::Error> {
        if !self.in_scope_or_member(did).await {
            return Ok(false);
        }
        let sql = format!(
            "SELECT NOT {}",
            crate::moderation::hidden_status_sql(
                "NOT EXISTS (SELECT 1 FROM actors WHERE id = (SELECT id FROM dids WHERE did = $1) AND account_status = 'active')",
                "(SELECT id FROM dids WHERE did = $1)",
                "$1",
                "$2",
            )
        );
        let relays = self.hidden_relays().await;
        sqlx::query_scalar(&sql).bind(did).bind(relays).fetch_one(self.pool()).await
    }

    /// Of `uris`, the posts stored here, each with the parent its row
    /// names. A node "built from a local row" is one of these.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_local_rows(&self, uris: &[String]) -> Result<HashMap<String, Option<String>>, sqlx::Error> {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(&format!(
            "SELECT u.uri, {} FROM {}",
            crate::db::posts::ref_sql("p", crate::db::ids::Slot::Parent),
            crate::db::posts::rows_named(1)
        ))
        .bind(uris)
            .fetch_all(self.pool())
            .await?;
        Ok(rows.into_iter().collect())
    }

    /// The parent a known-block gap's record names: the record is read through the
    /// record source and only its `reply.parent.uri` is kept. Nothing else
    /// of it is returned, cached as a view, or emitted. `None` for a private
    /// or hidden URI, a record that is not a reply, or no answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_record_parent(&self, req: &Requester, uri: &str) -> Result<Option<String>, sqlx::Error> {
        if is_private_uri(uri) || self.gate(req, uri).await?.is_hidden() {
            return Ok(None);
        }
        let Some(record) = self.upstream().record(req, uri).await else {
            return Ok(None);
        };
        Ok(record.pointer("/value/reply/parent/uri").and_then(Value::as_str).map(str::to_string))
    }

    /// The local phase of a post's reply sequence (§5.15.14): the stored
    /// replies to `uri` after the position `after`, in `(created_at, author,
    /// rkey)` order, at most `limit`, each with its `created_at`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn lens_local_replies(&self, uri: &str, after: Option<(DateTime<Utc>, &str)>, limit: u32) -> Result<Vec<(String, DateTime<Utc>)>, sqlx::Error> {
        // The parent's key is read first and written into the query as
        // integers, so the planner sees how many replies it has.
        let Some((author, coll, rkey)) = self.whole_key(uri).await?.filter(|k| k.1 == crate::db::ids::COLL_POST) else {
            return Ok(Vec::new());
        };
        sqlx::query_as(&format!(
            "SELECT {}, p.created_at FROM posts p \
             WHERE $1::text IS NOT NULL AND p.parent_author = {author} AND p.parent_rkey = {rkey} AND p.parent_coll = {coll} AND {} \
             ORDER BY p.created_at, p.author, p.rkey LIMIT $4",
            crate::db::posts::uri_sql("p"),
            crate::db::posts::post_beyond("p", ">", 2, 3),
        ))
        .bind(uri)
        .bind(after.map(|(at, _)| at))
        .bind(after.map_or("", |(_, uri)| uri))
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
    }

    /// Whether a reply sequence has a Constellation phase: Constellation is
    /// configured.
    #[must_use]
    pub fn lists_replies(&self) -> bool {
        self.backlinks().is_some()
    }

    /// The Constellation phase of a post's reply sequence: one page of
    /// the replies its listing names from `cursor`, at most `limit`, and
    /// the listing's next cursor. `None` when the listing gave no answer
    /// (no budget, or Constellation did not respond). With no
    /// Constellation configured, or with full indexing holding every post
    /// (the interaction rule: the local rows are every reply), there is no
    /// such phase: an empty page.
    pub async fn lens_listed_replies(&self, req: &Requester, uri: &str, limit: u32, cursor: Option<&str>) -> Option<(Vec<String>, Option<String>)> {
        if self.backlinks().is_none() || self.interactions().await.local(crate::config::FullGroup::Posts) {
            return Some((Vec::new(), None));
        }
        let page = self.links_page(req, uri, super::feed::NSID_POST, ".reply.parent.uri", limit, cursor).await.ok()??;
        let replies = page.linking_records.into_iter().map(|r| format!("at://{}/{}/{}", r.did, r.collection, r.rkey)).collect();
        Some((replies, page.cursor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_shapes() {
        let post = json!({"uri": "at://did:plc:a/app.bsky.feed.post/2", "cid": "c", "author": {"did": "did:plc:a", "handle": "a", "viewer": {"blockedBy": false}},
                          "record": {"text": "r", "reply": {"root": {"uri": "at://did:plc:a/app.bsky.feed.post/0"}, "parent": {"uri": "at://did:plc:a/app.bsky.feed.post/1"}}}});
        let mut first = LensNode::post(post);
        first.markers_mut().more_parents = true;
        first.markers_mut().more_replies = Some(Some("sealed".into()));
        let mut hidden = LensNode::gap("at://did:plc:a/tools.kryphocron.feed.postPrivate/3", Some("at://did:plc:a/app.bsky.feed.post/2".into()), Gap::TierHidden);
        // A marker on a gap that is not a known block is never emitted.
        hidden.markers_mut().more_replies = Some(None);
        let mut blocked = LensNode::gap("at://did:plc:b/app.bsky.feed.post/4", None, Gap::BlockedByYou);
        blocked.markers_mut().more_replies = Some(None);
        // T-10 (amendment 1 §3.1): the flag on a post and on a gap.
        first.set_hidden_by_threadgate(true);
        blocked.set_hidden_by_threadgate(true);
        // T-11 (§2A): the list, on a `blocked-by-you` gap only.
        blocked.set_blocking_list(Some("at://did:plc:v/app.bsky.graph.list/l".into()));
        hidden.set_blocking_list(Some("at://did:plc:v/app.bsky.graph.list/l".into()));
        let nodes = [first, hidden, blocked];
        let out = lens_thread("at://did:plc:a/app.bsky.feed.post/2", &nodes, Bridging::Limited, true);
        let v = out.inner();
        assert_eq!(v["nodes"][0]["$type"], "app.nearhorizon.threadLens.defs#postNode");
        assert_eq!(v["nodes"][0]["parentUri"], "at://did:plc:a/app.bsky.feed.post/1");
        assert_eq!(v["nodes"][0]["rootUri"], "at://did:plc:a/app.bsky.feed.post/0");
        // Viewer state is the caller's, kept as hydrated.
        assert_eq!(v["nodes"][0]["post"]["author"]["viewer"], json!({"blockedBy": false}));
        assert_eq!((&v["nodes"][0]["moreParents"], &v["nodes"][0]["moreReplies"]), (&json!(true), &json!({"cursor": "sealed"})));
        assert_eq!(v["nodes"][1], json!({"$type": "app.nearhorizon.threadLens.defs#gapNode", "uri": "at://did:plc:a/tools.kryphocron.feed.postPrivate/3",
                                         "parentUri": "at://did:plc:a/app.bsky.feed.post/2", "gap": "tier-hidden"}));
        assert_eq!((&v["nodes"][2]["gap"], &v["nodes"][2]["moreReplies"]), (&json!("blocked-by-you"), &json!({})));
        assert_eq!((&v["truncated"], &v["bridging"]), (&json!(true), &json!("limited")));
        assert_eq!((&v["nodes"][0]["hiddenByThreadgate"], &v["nodes"][2]["hiddenByThreadgate"]), (&json!(true), &json!(true)));
        assert!(v["nodes"][1].get("hiddenByThreadgate").is_none());
        assert_eq!(v["nodes"][2]["blockingByListUri"], json!("at://did:plc:v/app.bsky.graph.list/l"));
        assert!(v["nodes"][1].get("blockingByListUri").is_none() && v["nodes"][0].get("blockingByListUri").is_none());
        let items = lens_items(&nodes, Bridging::Off, false);
        assert!(items.inner()["items"][0].get("moreReplies").is_none());
        // `resolve` items keep it while losing their markers.
        assert_eq!(items.inner()["items"][0]["hiddenByThreadgate"], json!(true));
        assert_eq!(items.inner()["bridging"], "off");
    }

    /// T-Q6 (threadlens-quoted-posts design §2): `embedWhole` is emitted
    /// only when true, on `getThread` nodes and `resolve` items alike, and
    /// never on a gap.
    #[test]
    fn embed_whole_is_emitted_only_when_true() {
        let post = |rkey: &str| json!({"uri": format!("at://did:plc:a/app.bsky.feed.post/{rkey}"), "cid": "c", "author": {"did": "did:plc:a", "handle": "a"}, "record": {"text": rkey}});
        let mut marked = LensNode::post(post("1"));
        if let LensNode::Post { embed_whole, .. } = &mut marked {
            *embed_whole = true;
        }
        let unmarked = LensNode::post(post("2"));
        let gap = LensNode::gap("at://did:plc:b/app.bsky.feed.post/3", None, Gap::Deleted);
        assert!(marked.embed_whole() && !unmarked.embed_whole() && !gap.embed_whole());
        let nodes = [marked, unmarked, gap];
        let thread = lens_thread("at://did:plc:a/app.bsky.feed.post/1", &nodes, Bridging::Full, true);
        let items = lens_items(&nodes, Bridging::Full, true);
        for list in [&thread.inner()["nodes"], &items.inner()["items"]] {
            assert_eq!(list[0]["embedWhole"], json!(true), "{list}");
            assert!(list[1].get("embedWhole").is_none(), "{list}");
            assert!(list[2].get("embedWhole").is_none(), "{list}");
        }
    }

    #[test]
    fn gaps_are_counted_by_answer_and_kind() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = metrics::set_default_local_recorder(&recorder);
        let post = LensNode::post(json!({"uri": "at://did:plc:a/app.bsky.feed.post/1", "cid": "c", "author": {"did": "did:plc:a", "handle": "a"}, "record": {"text": "1"}}));
        let nodes = [
            post,
            LensNode::gap("at://did:plc:b/app.bsky.feed.post/2", None, Gap::UpstreamUnavailable),
            LensNode::gap("at://did:plc:b/app.bsky.feed.post/3", None, Gap::UpstreamUnavailable),
            LensNode::gap("at://did:plc:c/app.bsky.feed.post/4", None, Gap::Deleted),
        ];
        let _ = lens_thread("at://did:plc:a/app.bsky.feed.post/1", &nodes, Bridging::Full, true);
        let _ = lens_items(&nodes[1..2], Bridging::Full, true);
        let text = handle.render();
        let of = |answer: &str, gap: &str| crate::test_support::series(&text, METRIC_GAPS, &[&format!("answer=\"{answer}\""), &format!("gap=\"{gap}\"")]);
        assert_eq!(of("getThread", "upstream-unavailable"), Some(2.0), "{text}");
        assert_eq!(of("getThread", "deleted"), Some(1.0), "{text}");
        assert_eq!(of("resolve", "upstream-unavailable"), Some(1.0), "{text}");
        assert_eq!(of("aster.getPostThread", "deleted"), None, "{text}");
    }

    #[test]
    fn the_accounts_a_view_names() {
        let view = json!({"post": {"uri": "at://did:plc:a/app.bsky.feed.post/2", "author": {"did": "did:plc:a"},
            "record": {"reply": {"parent": {"uri": "at://did:plc:b/app.bsky.feed.post/1"}}},
            "embed": {"record": {"uri": "at://did:plc:c/app.bsky.feed.post/9", "author": {"did": "did:plc:c"}, "creator": {"did": "did:plc:d"}}}},
            "replies": [{"uri": "at://did:plc:e/app.bsky.feed.post/5", "blocked": true}], "text": "did:plc:zzz"});
        let mut got: Vec<String> = named_accounts(&view).into_iter().collect();
        got.sort();
        assert_eq!(got, ["did:plc:a", "did:plc:b", "did:plc:c", "did:plc:d", "did:plc:e"]);
    }
}
