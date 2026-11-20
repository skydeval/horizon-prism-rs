//! The hidden profile and hidden follows (umbrae-sync §32.5, §32.6).
//!
//! - **The hidden profile** is its authority's `tools.umbrae.profile` at
//!   `self` in their followers space. It is shown to whoever may see that
//!   space (approved followers and the authority) and may see the record,
//!   and passes the moderation gate; every other case leaves the actor
//!   out, alike. Images are bare CIDs; the bytes come only through
//!   `getProfileImage`, CID-checked, never public. No space or record URI
//!   is sent.
//! - **Hidden follows** are served to their owner only, from their own
//!   live only-me space, newest first by record key; a follow of a deleted
//!   account is left out. Blocks don't apply: it is the owner's own list.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use serde_json::{Value, json};
use umbrae_lexicons::{FOLLOW, PROFILE, SELF_RKEY};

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
            out.insert(s.actor, view);
        }
        Ok(out)
    }

    /// For `getProfileImage`: the followers space's id and the image's
    /// `mimeType`, when the viewer may see `actor`'s hidden profile and
    /// `cid` is its avatar or banner.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profile_image(&self, viewer: &str, actor: &str, cid: &str) -> Result<Option<(i64, Option<String>)>, sqlx::Error> {
        let Some(s) = self.seen_profiles(viewer, &[actor.to_string()]).await?.pop() else { return Ok(None) };
        Ok(self.referenced_blob(&s.admitted, "profile", cid).await?.map(|mime| (s.held.id, mime)))
    }

    /// `getFollows` (§32.6): the caller's own hidden follows, from
    /// their own only-me space while it is live, newest first by record
    /// key; a follow of a deleted account is left out. The next page starts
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
        let rows: Vec<(String, String, Option<String>, Vec<u8>)> = sqlx::query_as(
            "SELECT r.rkey, r.uri, r.reply_parent, r.value FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' \
               AND ($4::text IS NULL OR r.rkey COLLATE \"C\" < $4 COLLATE \"C\") \
               AND NOT EXISTS (SELECT 1 FROM private_space_gone sg WHERE sg.did = r.reply_parent) \
             ORDER BY r.rkey COLLATE \"C\" DESC LIMIT $5",
        )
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
