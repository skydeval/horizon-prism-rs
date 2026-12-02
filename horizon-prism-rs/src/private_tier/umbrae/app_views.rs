//! The views of the manager-neutral app methods (Umbrae v0.11.0, app APIs):
//! `tools.umbrae.community.defs` and `tools.umbrae.space.defs` post views,
//! list items, thread nodes and placeholders, built from the views Prism's
//! own reads build ([`Umbrae::views`], [`Umbrae::thread`], the feeds), so
//! who sees what, gates, blocks, labels and counts are decided once.
//!
//! - **Records** are `tools.umbrae.private.getRecords#record`: the value
//!   with every `at:space` reference the viewer can't follow removed
//!   (`umbrae::app::redact_value`), its root the one Prism holds.
//! - **Placeholders** carry no URI (`#unavailablePost`), or are the block
//!   notice where a block alone hides a post (`#blockedPost`).
//! - **A public reference** (a public quoted post, or the public parent of a
//!   post held from before Umbrae v0.11.0's rule on replies) has no node in
//!   a reply context or thread: the client hydrates it from the record. A
//!   public quote is `#detachedPost` while its postgate disables quoting or
//!   Prism doesn't know its postgate.
//! - **`sortAt`** is `umbrae::private::sort_at(createdAt, firstSeen)`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae_core::uri::{SpaceRecordUri, is_space_uri};

use super::serve::PostRow;
use super::{Kind, Umbrae};

/// A record view's `$type`.
pub(crate) const RECORD: &str = umbrae_lexicons::RECORD_VIEW;
/// A not-found item's `$type`.
pub(crate) const NOT_FOUND: &str = umbrae_lexicons::NOT_FOUND_VIEW;
/// Direct replies under one thread node at most.
pub(crate) const REPLIES_PER_NODE: usize = umbrae::app::MAX_REPLIES_PER_NODE;

/// Which family of methods a view is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Family {
    /// `tools.umbrae.community.*`: community spaces of the communities kept
    /// here.
    Community,
    /// `tools.umbrae.space.*`: groups, followers, only-me and everyone
    /// spaces.
    Space,
}

impl Family {
    pub(crate) fn post_view(self) -> &'static str {
        match self {
            Self::Community => umbrae_lexicons::POST_VIEW,
            Self::Space => umbrae_lexicons::SPACE_POST_VIEW,
        }
    }

    /// Whether a held space of `kind` belongs to this family.
    pub(crate) fn holds(self, kind: Kind) -> bool {
        match self {
            Self::Community => kind == Kind::Community,
            Self::Space => matches!(kind, Kind::Group | Kind::OnlyMe | Kind::Everyone),
        }
    }
}

/// `tools.umbrae.community.defs#unavailablePost`.
pub(crate) fn unavailable() -> Value {
    json!({"$type": umbrae_lexicons::UNAVAILABLE_POST})
}

/// `tools.umbrae.private.getRecords#notFound`, the URI as asked.
pub(crate) fn not_found(uri: &str) -> Value {
    json!({"$type": NOT_FOUND, "uri": uri})
}

/// `tools.umbrae.community.defs#detachedPost`.
fn detached(uri: &str) -> Value {
    json!({"$type": umbrae_lexicons::DETACHED_POST, "uri": uri, "detached": true})
}

/// A record view: `{uri, cid, author, value}`.
pub(crate) fn record_view(uri: &str, cid: &str, author: &str, value: Value) -> Value {
    json!({"$type": RECORD, "uri": uri, "cid": cid, "author": author, "value": value})
}

/// `sortAt` for a record created at `created` (its `createdAt`, if any),
/// first seen at `first`.
pub(crate) fn sort_at(created: Option<&str>, first: DateTime<Utc>) -> String {
    let first = first.timestamp_millis();
    umbrae::private::datetime_ms(created.map_or(first, |c| umbrae::private::sort_at(c, first)))
}

/// Every whole string in `v` that is an `at:space` URI.
pub(crate) fn space_refs(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::String(s) if is_space_uri(s) => out.push(s.clone()),
        Value::Array(a) => a.iter().for_each(|x| space_refs(x, out)),
        Value::Object(m) => m.values().for_each(|x| space_refs(x, out)),
        _ => {}
    }
}

/// `value` redacted for a viewer who may follow `visible`: `None` when a
/// reference it can't do without goes.
pub(crate) fn redacted(value: &Value, derived_root: Option<&str>, visible: &HashSet<String>) -> Option<Value> {
    let Ok(map) = umbrae_sync::json::to_map(value) else { return None };
    let out = umbrae::app::redact_value(&map, derived_root, |u| visible.contains(&u.to_string()))?;
    Some(super::json::to_json(&umbrae_core::drisl::Value::Map(out)))
}

/// A served threadgate's `allow` as `#replyGate.allow`: its rule kinds,
/// deduplicated in order, minus those that admit nobody in a community.
fn reply_gate(gate: &Value, community: bool) -> Option<Value> {
    let rules = gate.pointer("/record/allow")?.as_array()?;
    let mut allow: Vec<&str> = Vec::new();
    for r in rules {
        let kind = match r.get("$type").and_then(Value::as_str).and_then(|t| t.rsplit_once('#')).map(|(_, k)| k) {
            Some("mentionRule") => "mention",
            Some("followingRule") => "following",
            Some("followerRule") if !community => "follower",
            Some("listRule") if !community => "list",
            _ => continue,
        };
        if !allow.contains(&kind) {
            allow.push(kind);
        }
    }
    Some(json!({"allow": allow}))
}

/// What one batch of views reads ahead: first sightings, stored roots, the
/// referenced posts as Prism's views, block notices and public postgates.
#[derive(Debug, Default)]
pub(crate) struct Ahead {
    /// First sighting by URI, for `sortAt`.
    first: HashMap<String, DateTime<Utc>>,
    /// The stored root of each reply, by URI.
    roots: HashMap<String, String>,
    /// Referenced Umbrae posts the viewer may see, as Prism's views.
    seen: HashMap<String, Value>,
    /// Referenced Umbrae posts shown blocked to the viewer: the notice.
    blocked: HashMap<String, Value>,
    /// Other referenced records the viewer may see.
    others: HashSet<String>,
    /// Public quoted posts whose quotes are detached.
    detached_public: HashSet<String>,
    /// The spaces of the answer's posts the viewer may write in
    /// (`umbrae::access::can_write`), by URI.
    writes: HashSet<String>,
}

impl Ahead {
    fn visible(&self) -> HashSet<String> {
        self.seen.keys().chain(self.others.iter()).cloned().collect()
    }
}

/// A prism view's quote, its target and inner view.
fn quote_inner(view: &Value) -> Option<&Value> {
    let embed = view.get("embed")?;
    match embed.get("$type").and_then(Value::as_str)? {
        "app.bsky.embed.record#view" => embed.get("record"),
        "app.bsky.embed.recordWithMedia#view" => embed.pointer("/record/record"),
        _ => None,
    }
}

/// A post record's quoted URI.
fn quoted(record: &Value) -> Option<String> {
    let embed = record.get("embed")?;
    let uri = match embed.get("$type").and_then(Value::as_str)? {
        "app.bsky.embed.record" => embed.pointer("/record/uri"),
        "app.bsky.embed.recordWithMedia" => embed.pointer("/record/record/uri"),
        _ => None,
    }?;
    uri.as_str().map(str::to_string)
}

impl Umbrae {
    /// Read ahead for the prism `views` of one answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_ahead(&self, viewer: &str, views: &[Value]) -> Result<Ahead, sqlx::Error> {
        let mut ahead = Ahead::default();
        let uris: Vec<String> = views.iter().filter_map(|v| v["uri"].as_str().map(str::to_string)).collect();
        let mut refs: Vec<String> = Vec::new();
        let mut public_quotes: Vec<String> = Vec::new();
        for v in views {
            space_refs(&v["record"], &mut refs);
            if let Some(q) = quoted(&v["record"]) {
                if is_space_uri(&q) {
                    refs.push(q);
                } else {
                    public_quotes.push(q);
                }
            }
        }
        let rows: Vec<(String, DateTime<Utc>, Option<String>)> = sqlx::query_as("SELECT uri, first_at, reply_root FROM private_space_records WHERE checked = 'post' AND uri = ANY($1)")
            .bind(&uris)
            .fetch_all(&self.pool)
            .await?;
        for (uri, first, root) in rows {
            ahead.first.insert(uri.clone(), first);
            if let Some(r) = root {
                if is_space_uri(&r) {
                    refs.push(r.clone());
                }
                ahead.roots.insert(uri, r);
            }
        }
        refs.sort_unstable();
        refs.dedup();
        refs.retain(|r| !uris.contains(r));
        let post_rows = self.post_rows(&refs).await?;
        let posts: HashSet<String> = post_rows.iter().map(|r| r.uri.clone()).collect();
        for v in self.views(viewer, post_rows.clone(), false).await? {
            if let Some(u) = v["uri"].as_str() {
                ahead.seen.insert(u.to_string(), v.clone());
            }
        }
        // The answer's own posts stand for themselves as references too.
        for v in views {
            if let Some(u) = v["uri"].as_str() {
                ahead.seen.entry(u.to_string()).or_insert_with(|| v.clone());
            }
        }
        let hidden: Vec<PostRow> = post_rows.into_iter().filter(|r| !ahead.seen.contains_key(&r.uri)).collect();
        if !hidden.is_empty() {
            let notices = self.notices(viewer, &hidden, &[]).await?;
            for r in &hidden {
                if notices.blocks(&r.uri) {
                    ahead.blocked.insert(r.uri.clone(), notices.post(&r.uri, &r.repo));
                }
            }
        }
        // Referenced records other than posts: those the viewer may see.
        let others: Vec<String> = refs.iter().filter(|r| !posts.contains(*r)).cloned().collect();
        ahead.others = self.records_seen(viewer, &others).await?;
        // The seen posts' own first sightings too.
        let more: Vec<(String, DateTime<Utc>)> =
            sqlx::query_as("SELECT uri, first_at FROM private_space_records WHERE uri = ANY($1)").bind(ahead.seen.keys().cloned().collect::<Vec<_>>()).fetch_all(&self.pool).await?;
        ahead.first.extend(more);
        // Public quoted posts: detached unless their postgate is known and
        // leaves quoting on.
        public_quotes.sort_unstable();
        public_quotes.dedup();
        if !public_quotes.is_empty() {
            let gates = crate::db::gates::valid(&self.pool, crate::db::gates::Kind::Postgate, &public_quotes).await?;
            for q in public_quotes {
                let known = crate::db::ids::whole_key(&self.pool, &q).await?.is_some();
                let gate = match (known, gates.get(&q)) {
                    (false, _) => umbrae::app::PublicPostgate::Unknown,
                    (true, Some(g)) if g.embedding_disabled() => umbrae::app::PublicPostgate::Disabled,
                    _ => umbrae::app::PublicPostgate::None,
                };
                if gate.detaches() {
                    ahead.detached_public.insert(q);
                }
            }
        }
        // The posts' spaces the viewer may write in, for `replyDisabled`.
        let mut spaces: Vec<std::sync::Arc<super::Held>> = Vec::new();
        for v in views {
            if let Some(h) = v["space"].as_str().and_then(|s| self.held_space(s))
                && !spaces.iter().any(|x| x.id == h.id)
            {
                spaces.push(h);
            }
        }
        if !spaces.is_empty() {
            let dids: Vec<String> = spaces.iter().map(|h| h.space.authority().to_string()).collect();
            let ctx = self.ctx(Some(viewer), &dids, false).await?;
            ahead.writes = spaces.iter().filter(|h| umbrae::access::can_write(viewer, &self.seen_state(viewer, h), &ctx)).map(|h| h.space.to_string()).collect();
        }
        Ok(ahead)
    }

    /// Of `uris` (any records), the ones the viewer may see now: held,
    /// admitted by `can_view_record` in a space the viewer may see, and not
    /// withheld.
    pub(crate) async fn records_seen(&self, viewer: &str, uris: &[String]) -> Result<HashSet<String>, sqlx::Error> {
        let mut out = HashSet::new();
        if uris.is_empty() {
            return Ok(out);
        }
        let rows: Vec<PostRow> = sqlx::query_as("SELECT space_id, repo, uri, cid, cid_at FROM private_space_records WHERE uri = ANY($1) AND checked NOT IN ('invalid', 'withheld', 'other')")
            .bind(uris)
            .fetch_all(&self.pool)
            .await?;
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        for r in rows {
            if self.admit(viewer, &r, &ctx, now).is_some() {
                out.insert(r.uri);
            }
        }
        Ok(out)
    }

    /// A referenced post as `#embeddedPost`, `#blockedPost` or
    /// `#unavailablePost`; `None` for a public one.
    fn embedded(&self, uri: &str, ahead: &Ahead) -> Option<Value> {
        if !is_space_uri(uri) {
            return None;
        }
        if let Some(v) = ahead.seen.get(uri) {
            let visible = ahead.visible();
            let value = redacted(&v["record"], ahead.roots.get(uri).map(String::as_str), &visible).unwrap_or_else(|| json!({}));
            let created = v.pointer("/record/createdAt").and_then(Value::as_str);
            let first = ahead.first.get(uri).copied().unwrap_or_else(Utc::now);
            let mut out = json!({
                "$type": umbrae_lexicons::EMBEDDED_POST,
                "record": record_view(uri, v["cid"].as_str().unwrap_or_default(), v.pointer("/author/did").and_then(Value::as_str).unwrap_or_default(), value),
                "sortAt": sort_at(created, first),
                "labels": v.get("labels").cloned().unwrap_or_else(|| json!([])),
            });
            if let Some(c) = v.get("community") {
                out["community"] = c.clone();
            }
            return Some(out);
        }
        Some(ahead.blocked.get(uri).cloned().unwrap_or_else(unavailable))
    }

    /// A prism post view as the family's `#postView`.
    pub(crate) fn app_post_view(&self, viewer: &str, family: Family, v: &Value, ahead: &Ahead) -> Value {
        let uri = v["uri"].as_str().unwrap_or_default();
        let author = v.pointer("/author/did").and_then(Value::as_str).unwrap_or_default();
        let root = ahead.roots.get(uri).map(String::as_str);
        let visible = ahead.visible();
        let value = redacted(&v["record"], root, &visible).unwrap_or_else(|| json!({}));
        let created = v.pointer("/record/createdAt").and_then(Value::as_str);
        let first = ahead.first.get(uri).copied().unwrap_or_else(Utc::now);
        let mut out = json!({
            "$type": family.post_view(),
            "record": record_view(uri, v["cid"].as_str().unwrap_or_default(), author, value),
            "sortAt": sort_at(created, first),
            "replyCount": v.get("replyCount").cloned().unwrap_or(json!(0)),
            "likeCount": v.get("likeCount").cloned().unwrap_or(json!(0)),
            "repostCount": v.get("repostCount").cloned().unwrap_or(json!(0)),
            "quoteCount": v.get("quoteCount").cloned().unwrap_or(json!(0)),
            "labels": v.get("labels").cloned().unwrap_or_else(|| json!([])),
        });
        match family {
            Family::Community => out["community"] = v.get("community").cloned().unwrap_or(Value::Null),
            Family::Space => out["space"] = v.get("space").cloned().unwrap_or(Value::Null),
        }
        // The reply context: what stands as root and parent for the viewer.
        let parent = v.pointer("/record/reply/parent/uri").and_then(Value::as_str).map(str::to_string);
        let mut blocked_above = false;
        if let (Some(root), Some(parent)) = (root, parent.as_deref())
            && let (Some(r), Some(p)) = (self.embedded(root, ahead), self.embedded(parent, ahead))
        {
            blocked_above = [&r, &p].iter().any(|x| x["$type"] == umbrae_lexicons::BLOCKED_POST);
            out["reply"] = json!({"root": r, "parent": p});
        }
        // The quote.
        if let Some(target) = quoted(&v["record"]) {
            let inner = quote_inner(v);
            let ty = inner.and_then(|i| i.get("$type")).and_then(Value::as_str).unwrap_or_default();
            let q = if !is_space_uri(&target) {
                ahead.detached_public.contains(&target).then(|| detached(&target))
            } else if ty == "app.bsky.embed.record#viewDetached" {
                Some(detached(&target))
            } else if ty == umbrae_lexicons::BLOCKED_POST {
                inner.cloned()
            } else if ty == "app.bsky.embed.record#viewRecord" && ahead.seen.contains_key(&target) {
                self.embedded(&target, ahead)
            } else {
                Some(unavailable())
            };
            if let Some(q) = q {
                out["quote"] = q;
            }
        }
        // The viewer's own state.
        let mut state = json!({});
        for k in ["like", "repost", "embeddingDisabled"] {
            if let Some(x) = v.pointer(&format!("/viewer/{k}")) {
                state[k] = x.clone();
            }
        }
        let gate_refuses = v.pointer("/viewer/replyDisabled").and_then(Value::as_bool).unwrap_or(false);
        let reply_disabled = match family {
            Family::Community => {
                let role = SpaceRecordUri::parse(uri).ok().and_then(|u| self.kept().of_space(u.space()).and_then(|c| c.role(viewer)));
                umbrae::app::reply_disabled(role, gate_refuses, blocked_above)
            }
            // A viewer who can't write in the post's space (a reader, or an
            // everyone-space account admitted for read alone) can't reply.
            Family::Space => {
                let writes = v["space"].as_str().is_some_and(|s| ahead.writes.contains(s));
                !writes || gate_refuses || blocked_above
            }
        };
        state["replyDisabled"] = json!(reply_disabled);
        out["viewer"] = state;
        if family == Family::Community {
            let feeds: Vec<Value> = v.get("feeds").and_then(Value::as_array).into_iter().flatten().filter_map(|f| f.get("uri").or(Some(f)).and_then(Value::as_str).map(|s| json!(s))).collect();
            out["feeds"] = Value::Array(feeds);
        }
        // Who may reply, on a root governed by a threadgate with `allow`.
        if v.pointer("/record/reply").is_none()
            && let Some(g) = v.get("threadgate").and_then(|g| reply_gate(g, family == Family::Community))
        {
            out["replyGate"] = g;
        }
        out
    }

    /// Prism's post views as the family's post views, in order.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_post_views(&self, viewer: &str, family: Family, views: &[Value]) -> Result<Vec<Value>, sqlx::Error> {
        let ahead = self.app_ahead(viewer, views).await?;
        Ok(views.iter().map(|v| self.app_post_view(viewer, family, v, &ahead)).collect())
    }

    /// Prism's feed items (`{post, reason?}`) as `#item`s.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_items(&self, viewer: &str, family: Family, items: &[Value]) -> Result<Vec<Value>, sqlx::Error> {
        let views: Vec<Value> = items.iter().map(|i| i["post"].clone()).collect();
        let posts = self.app_post_views(viewer, family, &views).await?;
        let reposts: Vec<String> = items.iter().filter_map(|i| i.pointer("/reason/uri").and_then(Value::as_str).map(str::to_string)).collect();
        type RepostRow = (String, String, String, Vec<u8>, DateTime<Utc>);
        let rows: Vec<RepostRow> = sqlx::query_as("SELECT uri, cid, repo, value, first_at FROM private_space_records WHERE checked = 'repost' AND uri = ANY($1)")
            .bind(&reposts)
            .fetch_all(&self.pool)
            .await?;
        let by: HashMap<String, RepostRow> = rows.into_iter().map(|r| (r.0.clone(), r)).collect();
        let mut out = Vec::new();
        for (item, post) in items.iter().zip(posts) {
            let mut sort = post["sortAt"].clone();
            let mut entry = json!({"post": post});
            if let Some(r) = item.pointer("/reason/uri").and_then(Value::as_str) {
                let Some((uri, cid, repo, value, first)) = by.get(r) else { continue };
                let Some(value) = super::json::block_to_json(value) else { continue };
                sort = json!(sort_at(value.get("createdAt").and_then(Value::as_str), *first));
                entry["reason"] = json!({"$type": umbrae_lexicons::REASON_REPOST, "record": record_view(uri, cid, repo, value)});
            }
            entry["sortAt"] = sort;
            entry["$type"] = json!(match family {
                Family::Community => umbrae_lexicons::FEED_ITEM,
                Family::Space => umbrae_lexicons::SPACE_FEED_ITEM,
            });
            out.push(entry);
        }
        Ok(out)
    }

    /// Prism's thread (`threadViewPost` nodes) as the family's
    /// `#threadNode`, replies cut to [`REPLIES_PER_NODE`] with
    /// `moreReplies`. A public parent ends the chain.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn app_thread(&self, viewer: &str, family: Family, thread: &Value) -> Result<Value, sqlx::Error> {
        let mut views = Vec::new();
        collect_posts(thread, &mut views);
        let ahead = self.app_ahead(viewer, &views).await?;
        Ok(self.node(viewer, family, thread, &ahead, true, true))
    }

    fn node(&self, viewer: &str, family: Family, n: &Value, ahead: &Ahead, up: bool, down: bool) -> Value {
        let ty = n.get("$type").and_then(Value::as_str).unwrap_or_default();
        let post = match ty {
            "app.nearhorizon.umbrae.defs#threadViewPost" => self.app_post_view(viewer, family, &n["post"], ahead),
            t if t == umbrae_lexicons::BLOCKED_POST => n.clone(),
            _ => unavailable(),
        };
        let mut out = json!({"$type": match family {
            Family::Community => umbrae_lexicons::THREAD_NODE,
            Family::Space => umbrae_lexicons::SPACE_THREAD_NODE,
        }, "post": post});
        if let Some(obj) = out["post"].as_object_mut()
            && ty != "app.nearhorizon.umbrae.defs#threadViewPost"
        {
            obj.remove("parent");
            obj.remove("replies");
        }
        if up && let Some(p) = n.get("parent").filter(|p| p.is_object()) {
            out["parent"] = self.node(viewer, family, p, ahead, true, false);
        }
        if down && let Some(r) = n.get("replies").and_then(Value::as_array) {
            out["replies"] = Value::Array(r.iter().take(REPLIES_PER_NODE).map(|c| self.node(viewer, family, c, ahead, false, true)).collect());
            if r.len() > REPLIES_PER_NODE {
                out["moreReplies"] = json!(true);
            }
        }
        out
    }
}

/// Every post view in a prism thread, parents and replies.
fn collect_posts(n: &Value, out: &mut Vec<Value>) {
    if n.get("$type").and_then(Value::as_str) == Some("app.nearhorizon.umbrae.defs#threadViewPost") {
        out.push(n["post"].clone());
    }
    if let Some(p) = n.get("parent").filter(|p| p.is_object()) {
        collect_posts(p, out);
    }
    for r in n.get("replies").and_then(Value::as_array).into_iter().flatten() {
        collect_posts(r, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `#replyGate.allow`: kinds in order, deduplicated; follower and list
    /// left out in a community.
    #[test]
    fn reply_gates() {
        let gate = json!({"record": {"allow": [
            {"$type": "tools.umbrae.threadgate#listRule"}, {"$type": "tools.umbrae.threadgate#mentionRule"},
            {"$type": "tools.umbrae.threadgate#listRule"}, {"$type": "tools.umbrae.threadgate#followerRule"}, {"$type": "tools.umbrae.threadgate#laterRule"}]}});
        assert_eq!(reply_gate(&gate, false), Some(json!({"allow": ["list", "mention", "follower"]})));
        assert_eq!(reply_gate(&gate, true), Some(json!({"allow": ["mention"]})));
        assert_eq!(reply_gate(&json!({"record": {"allow": []}}), false), Some(json!({"allow": []})));
        assert_eq!(reply_gate(&json!({"record": {}}), false), None, "no allow: no gate");
    }

    /// A value's unfollowable references go; a visible one stays.
    #[test]
    fn values_are_redacted() {
        let here = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
        let cid = umbrae_core::Cid::for_drisl(b"x").to_string();
        let v = json!({"$type": "tools.umbrae.post", "text": "t", "createdAt": "2026-11-14T10:00:00.000Z",
            "reply": {"root": {"uri": here, "cid": cid}, "parent": {"uri": here, "cid": cid}},
            "embed": {"$type": "app.bsky.embed.record", "record": {"uri": here, "cid": cid}}});
        let none = HashSet::new();
        let got = redacted(&v, Some(here), &none).expect("a post");
        assert!(got.get("reply").is_none() && got.get("embed").is_none(), "{got}");
        let seen: HashSet<String> = [here.to_string()].into();
        let got = redacted(&v, Some(here), &seen).expect("a post");
        assert!(got.get("reply").is_some() && got.get("embed").is_some());
        assert!(redacted(&v, Some("at:space/x"), &seen).expect("a post").get("reply").is_none(), "another derived root");
    }
}
