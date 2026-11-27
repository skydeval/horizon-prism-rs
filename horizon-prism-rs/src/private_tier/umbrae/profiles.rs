//! The hidden profile and hidden follows (umbrae-sync §32.5, §32.6).
//!
//! - **The hidden profile** has one copy per audience (Umbrae v0.7.0): its
//!   owner's `tools.umbrae.profile` at `self` in a group, its followers
//!   space, a community or its everyone space. A viewer is shown the
//!   narrowest copy they may see (the space and the record),
//!   and passes the moderation gate; every other case leaves the actor
//!   out, alike. Images (the avatar, the banner, link icons) are bare
//!   CIDs; the bytes come only through `getProfileImage`, CID-checked,
//!   never public. No space or record URI is sent. Umbrae v0.6.0's fields
//!   (pronoun sets and mode, links, alt text) are checked again as served,
//!   since a row held before v0.6.0 was never checked for them: an entry
//!   that fails is left out, never the profile.
//! - **Hidden follows** are served to their owner only, from their own
//!   live only-me space, newest first by record key; a follow of a deleted
//!   account is left out. Blocks don't apply: it is the owner's own list.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use proto_blue::common::strings::grapheme_len;
use serde_json::{Value, json};
use umbrae_lexicons::{FOLLOW, MAX_LINK_TITLE, MAX_PROFILE_LINKS, MAX_PRONOUN_FORMS, MAX_PRONOUN_SETS, PROFILE, SELF_RKEY};

use super::context::Ctx;
use super::serve::{Admitted, MAX_LIMIT, Page, PostRow};
use super::{Held, Kind, Umbrae};
use crate::hydration::ts;

/// `getProfiles`' actors at most.
pub(crate) const MAX_ACTORS: usize = 25;
/// `getFollows`' default page.
pub(crate) const DEFAULT_FOLLOWS: u32 = 100;

/// One profile the viewer may see: its row, witness and value.
pub(in crate::private_tier) struct Seen {
    pub actor: String,
    pub held: Arc<Held>,
    pub row: PostRow,
    pub admitted: Admitted,
    pub value: Value,
}

/// A blob ref's CID as stored JSON: `{"ref": {"$link": cid}}`.
fn blob_cid(v: Option<&Value>) -> Option<String> {
    v?.pointer("/ref/$link").and_then(Value::as_str).map(str::to_string)
}

/// A string of 1 to `bytes` bytes and at most `graphemes` graphemes, as
/// Umbrae v0.6.0 checks the profile's new fields.
fn bounded(v: Option<&Value>, bytes: usize, graphemes: usize) -> Option<&str> {
    v?.as_str().filter(|s| !s.is_empty() && s.len() <= bytes && grapheme_len(s) <= graphemes)
}

/// An https URL, as Umbrae checks a profile link.
fn is_https(url: &str) -> bool {
    url.len() > "https://".len() && url.len() <= 2048 && url.starts_with("https://") && !url.contains(char::is_whitespace)
}

/// An image blob as Umbrae allows on a profile: png or jpeg, at most 1 MB.
/// Its CID and `mimeType`.
fn image_blob(v: Option<&Value>) -> Option<(String, String)> {
    let v = v?;
    let mime = v.get("mimeType")?.as_str()?;
    let size = v.get("size")?.as_i64()?;
    (v.get("$type")?.as_str()? == "blob" && ["image/png", "image/jpeg"].contains(&mime) && (0..=1_000_000).contains(&size)).then_some((blob_cid(Some(v))?, mime.to_string()))
}

/// One profile link as served.
struct Link {
    url: String,
    title: Option<String>,
    /// The icon's CID and `mimeType`.
    icon: Option<(String, String)>,
}

/// The profile's links that hold (Umbrae v0.6.0), the first 10: a link
/// with no https URL is left out; a bad title or icon is left off its
/// link. Shorteners and duplicates are Horizon's to hide.
fn links(v: &Value) -> Vec<Link> {
    let Some(links) = v.get("links").and_then(Value::as_array) else { return Vec::new() };
    links
        .iter()
        .filter_map(|l| {
            let url = bounded(l.get("url"), 2048, 2048).filter(|u| is_https(u))?;
            Some(Link { url: url.to_string(), title: bounded(l.get("title"), 300, MAX_LINK_TITLE).map(str::to_string), icon: image_blob(l.get("icon")) })
        })
        .take(MAX_PROFILE_LINKS)
        .collect()
}

/// The profile's pronoun sets that hold, the first 10: a set with 0 or
/// more than 12 forms, or a form over 24 graphemes, is left out. An empty
/// array is served as written (it hides the short form); one whose every
/// set is left out is not served.
fn pronoun_sets(v: &Value) -> Option<Value> {
    let sets = v.get("pronounSets")?.as_array()?;
    if sets.is_empty() {
        return Some(json!([]));
    }
    let kept: Vec<Value> = sets
        .iter()
        .filter_map(|s| {
            let forms = s.get("forms")?.as_array()?;
            if !(1..=MAX_PRONOUN_FORMS).contains(&forms.len()) {
                return None;
            }
            let forms: Vec<&str> = forms.iter().map(|f| bounded(Some(f), 64, 24)).collect::<Option<_>>()?;
            Some(json!({"forms": forms}))
        })
        .take(MAX_PRONOUN_SETS)
        .collect();
    (!kept.is_empty()).then_some(Value::Array(kept))
}

/// A profile copy's row: space, repo, URI, CID, `cid_at`, value.
type CopyRow = (i64, String, String, String, chrono::DateTime<Utc>, Vec<u8>);
/// The caller's own copy: space, URI, CID, `cid_at`, value.
type OwnCopy = (i64, String, String, chrono::DateTime<Utc>, Vec<u8>);
/// The best copy so far: rank, change time, row, space, witness, value.
type Best = (u8, String, PostRow, Arc<Held>, Admitted, Value);

/// A profile copy's audience by its space: how narrow (lower is
/// narrower) and its word. `None` where no profile belongs.
fn audience(held: &Held) -> Option<(u8, &'static str)> {
    match held.kind {
        Kind::Group if held.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY => Some((1, "followers")),
        Kind::Group => Some((0, "group")),
        Kind::Community => Some((2, "community")),
        Kind::Everyone => Some((3, "everyone")),
        Kind::OnlyMe | Kind::Labeler => None,
    }
}

impl Umbrae {
    /// The hidden profiles of `actors` the viewer may see, one copy each
    /// (Umbrae v0.7.0, umbrae-communities design §11): of the actor's own
    /// copies at `self` in the held spaces the viewer may see and may see
    /// the record in, the narrowest audience (a group, then followers, then
    /// a community, then everyone), ties to the latest `updatedAt` (else
    /// `createdAt`); the moderation gate passing on it and its author. One
    /// `Ctx` for all.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(in crate::private_tier) async fn seen_profiles(&self, viewer: &str, actors: &[String]) -> Result<Vec<Seen>, sqlx::Error> {
        self.seen_profile_copies(viewer, actors, false).await
    }

    /// The copies behind [`Self::seen_profiles`]: the best one per actor,
    /// or with `every` all of them the viewer may see (for
    /// `getProfileImage`, so an image in any visible copy is served, not
    /// only the chosen one's).
    async fn seen_profile_copies(&self, viewer: &str, actors: &[String], every: bool) -> Result<Vec<Seen>, sqlx::Error> {
        let mut wanted: Vec<String> = Vec::new();
        for a in actors {
            if !wanted.contains(a) {
                wanted.push(a.clone());
            }
        }
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<CopyRow> = sqlx::query_as(
            "SELECT space_id, repo, uri, cid, cid_at, value FROM private_space_records WHERE checked = 'profile' AND repo = ANY($1) AND collection = $2 AND rkey = $3",
        )
        .bind(&wanted)
        .bind(PROFILE)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut dids: Vec<String> = wanted.clone();
        dids.extend(rows.iter().filter_map(|r| self.held(r.0)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        // Per actor: (rank, change time, row, held, witness, value).
        let mut best: HashMap<String, Best> = HashMap::new();
        let mut all: Vec<(String, Best)> = Vec::new();
        for (space_id, repo, uri, cid, cid_at, value) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Some(rank) = audience(&held).map(|(r, _)| r) else { continue };
            let row = PostRow { space_id, repo: repo.clone(), uri, cid, cid_at };
            let Some(adm) = self.admit(viewer, &row, &ctx, now) else { continue };
            let Some(v) = super::json::block_to_json(&value) else { continue };
            let changed = v.get("updatedAt").or_else(|| v.get("createdAt")).and_then(Value::as_str).unwrap_or_default().to_string();
            if every {
                all.push((repo, (rank, changed, row, held, adm, v)));
                continue;
            }
            let better = best.get(&repo).is_none_or(|(r, at, ..)| rank < *r || (rank == *r && changed > *at));
            if better {
                best.insert(repo, (rank, changed, row, held, adm, v));
            }
        }
        if every {
            let items: Vec<(String, String)> = all.iter().map(|(a, (_, _, row, ..))| (row.uri.clone(), a.clone())).collect();
            let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
            return Ok(all
                .into_iter()
                .filter(|(_, (_, _, row, ..))| !gate.get(&row.uri).is_some_and(|g| g.is_hidden()))
                .map(|(actor, (_, _, row, held, admitted, value))| Seen { actor, held, row, admitted, value })
                .collect());
        }
        let items: Vec<(String, String)> = best.iter().map(|(a, (_, _, row, ..))| (row.uri.clone(), a.clone())).collect();
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for actor in wanted {
            let Some((_, _, row, held, admitted, value)) = best.remove(&actor) else { continue };
            if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            out.push(Seen { actor, held, row, admitted, value });
        }
        Ok(out)
    }

    /// `getMyProfileCopies` (design §11): the caller's own profile copies,
    /// one per audience space it wrote one in, as held.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn my_profile_copies(&self, viewer: &str) -> Result<Value, sqlx::Error> {
        let rows: Vec<OwnCopy> = sqlx::query_as(
            "SELECT space_id, uri, cid, cid_at, value FROM private_space_records WHERE checked = 'profile' AND repo = $1 AND collection = $2 AND rkey = $3 ORDER BY uri",
        )
        .bind(viewer)
        .bind(PROFILE)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut dids: Vec<String> = vec![viewer.to_string()];
        dids.extend(rows.iter().filter_map(|r| self.held(r.0)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut copies = Vec::new();
        for (space_id, uri, cid, cid_at, value) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Some((_, kind)) = audience(&held) else { continue };
            if self.admit(viewer, &PostRow { space_id, repo: viewer.to_string(), uri, cid, cid_at }, &ctx, now).is_none() {
                continue;
            }
            let v = super::json::block_to_json(&value).unwrap_or(Value::Null);
            let mut c = json!({"audience": {"kind": kind, "space": held.space.to_string()}, "createdAt": v.get("createdAt").cloned().unwrap_or(Value::Null), "indexedAt": ts(cid_at)});
            if let Some(u) = v.get("updatedAt").filter(|u| u.is_string()) {
                c["updatedAt"] = u.clone();
            }
            copies.push(c);
        }
        Ok(json!({"copies": copies}))
    }

    /// `getProfiles` (§32.5): the views of the hidden profiles of
    /// `actors` the viewer may see, by DID.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profiles(&self, viewer: &str, actors: &[String]) -> Result<HashMap<String, Value>, sqlx::Error> {
        let seen = self.seen_profiles(viewer, actors).await?;
        if seen.is_empty() {
            return Ok(HashMap::new());
        }
        let handles = self.handles(&seen.iter().map(|s| s.actor.clone()).collect::<Vec<_>>()).await?;
        let mut out = HashMap::new();
        for s in seen {
            let v = &s.value;
            let mut view = json!({
                "did": s.actor,
                "handle": handles.get(&s.actor).cloned().unwrap_or_else(|| "handle.invalid".to_string()),
                "createdAt": v.get("createdAt").cloned().unwrap_or(Value::Null),
                "indexedAt": ts(s.row.cid_at),
            });
            if let Some((_, kind)) = audience(&s.held) {
                view["audience"] = json!({"kind": kind, "space": s.held.space.to_string()});
            }
            if let Some(u) = v.get("updatedAt").filter(|u| u.is_string()) {
                view["updatedAt"] = u.clone();
            }
            for key in ["displayName", "description", "pronouns", "website"] {
                if let Some(x) = v.get(key).filter(|x| x.is_string()) {
                    view[key] = x.clone();
                }
            }
            for key in ["avatar", "banner"] {
                if let Some(cid) = blob_cid(v.get(key)) {
                    view[key] = json!(cid);
                }
            }
            // Umbrae v0.6.0: what holds is served, the rest left out.
            if let Some(sets) = pronoun_sets(v) {
                view["pronounSets"] = sets;
            }
            if let Some(mode) = v.get("pronounDisplayMode").and_then(Value::as_str) {
                view["pronounDisplayMode"] = json!(if mode == "firstOnly" { "firstOnly" } else { "all" });
            }
            let links: Vec<Value> = links(v)
                .into_iter()
                .map(|l| {
                    let mut x = json!({"url": l.url});
                    if let Some(t) = l.title {
                        x["title"] = json!(t);
                    }
                    if let Some((cid, _)) = l.icon {
                        x["icon"] = json!(cid);
                    }
                    x
                })
                .collect();
            if !links.is_empty() {
                view["links"] = Value::Array(links);
            }
            for key in ["avatarAlt", "bannerAlt"] {
                if let Some(alt) = bounded(v.get(key), 20_000, 2000) {
                    view[key] = json!(alt);
                }
            }
            out.insert(s.actor, view);
        }
        Ok(out)
    }

    /// For `getProfileImage`: the followers space's id and the image's
    /// `mimeType`, when the viewer may see `actor`'s hidden profile and
    /// `cid` is its avatar, its banner or a served link's icon.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profile_image(&self, viewer: &str, actor: &str, cid: &str) -> Result<Option<(i64, Option<String>)>, sqlx::Error> {
        for s in self.seen_profile_copies(viewer, &[actor.to_string()], true).await? {
            if let Some((_, mime)) = links(&s.value).into_iter().filter_map(|l| l.icon).find(|(c, _)| c == cid) {
                return Ok(Some((s.held.id, Some(mime))));
            }
            if let Some(mime) = self.referenced_blob(&s.admitted, "profile", cid).await? {
                return Ok(Some((s.held.id, mime)));
            }
        }
        Ok(None)
    }

    /// The subjects of the viewer's own hidden follows, from their live
    /// only-me space as `getFollows` reads it: distinct, a deleted account
    /// left out. Empty when the space isn't held, live or visible.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn hidden_follow_subjects(&self, viewer: &str) -> Result<Vec<String>, sqlx::Error> {
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(Vec::new()) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else {
            return Ok(Vec::new());
        };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(Vec::new());
        }
        sqlx::query_scalar(
            "SELECT DISTINCT r.reply_parent FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' AND r.reply_parent IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM private_space_gone sg WHERE sg.did = r.reply_parent)",
        )
        .bind(own.id)
        .bind(viewer)
        .bind(FOLLOW)
        .fetch_all(&self.pool)
        .await
    }

    /// Scope growth from an owner's hidden follows (hidden-following-feed
    /// design §3), after an apply of their only-me space: under a policy
    /// that grows on follows, a member's hidden follow subjects not in
    /// scope join it as a public follow's would, within what the member's
    /// follow cap leaves, and each is a hold. Scope holds the subject only.
    /// Nothing without the public views' state (tests).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn grow_hidden_follows(&self, owner: &str, space_id: i64) -> Result<usize, sqlx::Error> {
        let Some(hydrator) = self.hydrator.get() else { return Ok(0) };
        let scope = hydrator.scope();
        if !crate::aggregations::policy::grows_on_follow(scope.policy()) {
            return Ok(0);
        }
        let subjects: Vec<String> = sqlx::query_scalar(
            "SELECT r.reply_parent FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' AND left(r.reply_parent, 4) = 'did:' \
             GROUP BY r.reply_parent ORDER BY min(r.rkey COLLATE \"C\")",
        )
        .bind(space_id)
        .bind(owner)
        .bind(FOLLOW)
        .fetch_all(&self.pool)
        .await?;
        if subjects.is_empty() {
            return Ok(0);
        }
        let sets = scope.read_guard().await;
        if !sets.is_member(owner) {
            return Ok(0);
        }
        let public = sets.member_follows.get(owner).copied().unwrap_or(0);
        let room = usize::try_from(scope.max_follow_scope_per_member().saturating_sub(public)).unwrap_or(0);
        let holds: Vec<String> = subjects.into_iter().take(room).collect();
        let plan = crate::aggregations::growth::GrowthPlan {
            subjects: holds.iter().filter(|s| !sets.in_scope(s)).map(|s| (s.clone(), crate::aggregations::REASON_FOLLOWED)).collect(),
            holds: holds.clone(),
        };
        scope.touch(&plan.holds);
        if plan.is_empty() {
            return Ok(0);
        }
        let mut tx = self.pool.begin().await?;
        let mut locks = plan.lock_dids();
        locks.sort_unstable();
        crate::db::locks::lock_dids_shared(&mut tx, &locks).await?;
        let added = crate::aggregations::growth::apply(&mut tx, &plan).await?;
        tx.commit().await?;
        drop(sets);
        crate::aggregations::growth::commit_in_memory(scope, &added, None).await;
        Ok(added.len())
    }

    /// `getFollows` (§32.6): the caller's own hidden follows, from
    /// their own only-me space while it is live, newest first by record
    /// key, the newest follow of each subject only; a follow of a deleted
    /// account is left out. The next page starts
    /// after the last key read; none on an empty answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn follows(&self, viewer: &str, limit: u32, cursor: Option<String>) -> Result<Page<String>, sqlx::Error> {
        let mut page = Page::default();
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(page) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else {
            return Ok(page);
        };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let rows: Vec<(String, String, Option<String>, Vec<u8>)> = sqlx::query_as(&format!(
            "SELECT r.rkey, r.uri, r.reply_parent, r.value FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' \
               AND ($4::text IS NULL OR r.rkey COLLATE \"C\" < $4 COLLATE \"C\") \
               AND NOT EXISTS (SELECT 1 FROM private_space_gone sg WHERE sg.did = r.reply_parent) AND {} \
             ORDER BY r.rkey COLLATE \"C\" DESC LIMIT $5",
            super::serve::newest_for_subject("r")
        ))
        .bind(own.id)
        .bind(viewer)
        .bind(FOLLOW)
        .bind(cursor.as_deref())
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        page.next = if full { rows.last().map(|r| r.0.clone()) } else { None };
        for (_, uri, subject, value) in rows {
            let Some(subject) = subject else { continue };
            let created = super::json::block_to_json(&value).and_then(|v| v.get("createdAt").cloned()).unwrap_or(Value::Null);
            page.items.push(json!({"uri": uri, "subject": subject, "createdAt": created}));
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok(page)
    }
}
