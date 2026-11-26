//! The hidden profile and hidden follows (umbrae-sync §32.5, §32.6).
//!
//! - **The hidden profile** is its authority's `tools.umbrae.profile` at
//!   `self` in their followers space. It is shown to whoever may see that
//!   space (approved followers and the authority) and may see the record,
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

impl Umbrae {
    /// The followers space of `actor`, when held.
    pub(crate) fn followers_of(&self, actor: &str) -> Option<Arc<Held>> {
        let uri = umbrae::space::followers_space(actor).ok()?.to_string();
        self.held_space(&uri).filter(|h| h.kind == Kind::Group)
    }

    /// The hidden profiles of `actors` the viewer may see: the followers
    /// space held and `may_see`, the record admitted and held `profile`,
    /// and the moderation gate passing on it and its author. One `Ctx`
    /// for all.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(in crate::private_tier) async fn seen_profiles(&self, viewer: &str, actors: &[String]) -> Result<Vec<Seen>, sqlx::Error> {
        let mut wanted: Vec<(String, Arc<Held>, String)> = Vec::new();
        for a in actors {
            if wanted.iter().any(|(w, ..)| w == a) {
                continue;
            }
            let Some(held) = self.followers_of(a) else { continue };
            let Ok(uri) = held.space.record(a, PROFILE, SELF_RKEY) else { continue };
            wanted.push((a.clone(), held, uri.to_string()));
        }
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let uris: Vec<String> = wanted.iter().map(|(.., u)| u.clone()).collect();
        let rows: Vec<PostRow> =
            sqlx::query_as("SELECT space_id, repo, uri, cid, cid_at FROM private_space_records WHERE checked = 'profile' AND uri = ANY($1)").bind(&uris).fetch_all(&self.pool).await?;
        let dids: Vec<String> = wanted.iter().map(|(a, ..)| a.clone()).collect();
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut admitted = Vec::new();
        for (actor, held, uri) in wanted {
            let Some(row) = rows.iter().find(|r| r.uri == uri && r.space_id == held.id && r.repo == actor).cloned() else { continue };
            if let Some(adm) = self.admit(viewer, &row, &ctx, now) {
                admitted.push((actor, held, row, adm));
            }
        }
        let items: Vec<(String, String)> = admitted.iter().map(|(a, _, row, _)| (row.uri.clone(), a.clone())).collect();
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for (actor, held, row, adm) in admitted {
            if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let Some(value) = self.record_value(&adm, "profile").await? else { continue };
            out.push(Seen { actor, held, row, admitted: adm, value });
        }
        Ok(out)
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
        let Some(s) = self.seen_profiles(viewer, &[actor.to_string()]).await?.pop() else { return Ok(None) };
        if let Some((_, mime)) = links(&s.value).into_iter().filter_map(|l| l.icon).find(|(c, _)| c == cid) {
            return Ok(Some((s.held.id, Some(mime))));
        }
        Ok(self.referenced_blob(&s.admitted, "profile", cid).await?.map(|mime| (s.held.id, mime)))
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
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' AND r.reply_parent LIKE 'did:%' \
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
