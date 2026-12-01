//! Moderation duty (design §15): every hidden post Prism holds, of
//! every space, whoever its members are, to the moderation services
//! through the moderation reads, and its blobs through `getUmbraeBlob`.
//!
//! - Only what is held now; a `withheld` row (taken down) is not held.
//! - `degraded`: the space's last sync is older than 15 minutes, or it has
//!   no live credential.
//! - `getRecordVersions` of a hidden post or repost carries `spaceLabels`
//!   (Umbrae v0.9.0): every writer's in-space labels in effect on it,
//!   `{space, writer, uri, cid?, val, cts, exp?, isLabelWriter, trusted}`.
//! - A record an Umbrae `!takedown` hides is still held, so still served
//!   here: the takedown is the community's or owner's, not Prism's.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use umbrae_core::uri::SpaceRecordUri;

use super::{Umbrae, unix_now};
use crate::hydration::ts;

/// A moderation read's freshness bound.
pub(crate) const FRESH: TimeDelta = TimeDelta::minutes(15);

/// Whether `uri` is a hidden post's URI: a `tools.umbrae.post` in a
/// `tools.umbrae.space`, or a private account's post (an
/// `app.bsky.feed.post` in its private space): the moderation paths are
/// the one bypass of its owner's rules (umbrae-private-accounts v1 §12).
#[must_use]
pub fn hidden_post(uri: &str) -> Option<SpaceRecordUri> {
    hidden_record(uri).filter(|(_, c)| matches!(*c, "post" | "pa_post")).map(|(u, _)| u)
}

/// Whether `uri` is a hidden post's, a hidden repost's or a hidden
/// profile's URI (a `tools.umbrae.post`, `tools.umbrae.repost` or
/// `tools.umbrae.profile` in a `tools.umbrae.space`), with the `checked`
/// word its held row carries. A hidden profile reaches moderation as a
/// hidden post does (Umbrae v0.7.4), its audiences in its value.
#[must_use]
pub fn hidden_record(uri: &str) -> Option<(SpaceRecordUri, &'static str)> {
    let u = super::space_uri::record(uri).ok()?;
    if super::private_accounts::is_private_space(u.space()) {
        let checked = match u.collection() {
            super::private_accounts::POST => "pa_post",
            super::private_accounts::REPOST => "pa_repost",
            _ => return None,
        };
        return Some((u, checked));
    }
    if u.space().space_type() != umbrae::SPACE_TYPE {
        return None;
    }
    let checked = match u.collection() {
        umbrae_lexicons::POST => "post",
        umbrae_lexicons::REPOST => "repost",
        umbrae_lexicons::PROFILE => "profile",
        _ => return None,
    };
    Some((u, checked))
}

/// A held hidden post, as the moderation reads take it.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct HeldPost {
    pub space_id: i64,
    pub uri: String,
    pub cid: String,
    pub value: Vec<u8>,
    pub created_at: Option<DateTime<Utc>>,
    pub cid_at: DateTime<Utc>,
}

/// What a hidden listing filters on.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ListBy<'a> {
    /// Posts by this DID.
    Author(&'a str),
    /// Replies to this URI.
    ReplyParent(&'a str),
    /// Posts quoting this URI.
    QuoteOf(&'a str),
}

/// A listing source's item: its key and the item.
pub(crate) type Item = (DateTime<Utc>, String, Value);

impl Umbrae {
    /// Whether a space's copy is degraded for a moderation read.
    pub(crate) async fn degraded(&self, space_uri: &str) -> Result<Option<bool>, sqlx::Error> {
        type Row = (i64, Option<DateTime<Utc>>, Option<Vec<u8>>);
        let row: Option<Row> =
            sqlx::query_as("SELECT id, synced_at, sealed_cred FROM private_spaces WHERE uri = $1 AND NOT deleted").bind(space_uri).fetch_optional(&self.pool).await?;
        Ok(row.map(|(id, synced, sealed)| {
            let live = self.credential(id, sealed.as_deref()).is_some_and(|c| !c.needs_renewal(unix_now(), 0));
            !live || synced.is_none_or(|t| Utc::now() - t > FRESH)
        }))
    }

    /// The held, not withheld, row of a hidden post.
    pub(crate) async fn held_post(&self, uri: &str) -> Result<Option<HeldPost>, sqlx::Error> {
        let checked = if hidden_record(uri).is_some_and(|(_, c)| c == "pa_post") { "pa_post" } else { "post" };
        self.held_record(uri, checked).await
    }

    /// The held, not withheld, row of a hidden record of kind `checked`
    /// (`post` or `repost`).
    async fn held_record(&self, uri: &str, checked: &str) -> Result<Option<HeldPost>, sqlx::Error> {
        sqlx::query_as("SELECT space_id, uri, cid, value, created_at, cid_at FROM private_space_records WHERE uri = $1 AND checked = $2")
            .bind(uri)
            .bind(checked)
            .fetch_optional(&self.pool)
            .await
    }

    /// `getRecordVersions` for a hidden post or repost (`checked`, as
    /// [`hidden_record`] names it): the body, or `None` (not held) with the
    /// space's `degraded` when the space is known.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn record_versions(&self, uri: &SpaceRecordUri, checked: &str, asked: Option<&str>, same: impl Fn(&str, &str) -> bool) -> Result<Result<Value, Option<bool>>, sqlx::Error> {
        let degraded = self.degraded(&uri.space().to_string()).await?;
        let text = uri.to_string();
        let Some(row) = self.held_record(&text, checked).await? else {
            return Ok(Err(degraded));
        };
        // The version as stored, so its value hashes to its CID.
        let value = super::json::block_to_json_exact(&row.value);
        let versions: Vec<Value> = match value {
            Some(v) if asked.is_none_or(|a| same(a, &row.cid)) => vec![json!({"cid": row.cid, "indexedAt": ts(row.cid_at), "value": v})],
            _ => Vec::new(),
        };
        // Umbrae v0.9.0: every writer's in-space labels on it, each marked
        // whether its writer counts there and whether Prism trusts it.
        let space_labels = self.duty_space_labels(&text).await?;
        Ok(Ok(json!({
            "uri": text,
            "versions": versions,
            "live": {"cid": row.cid, "at": ts(row.cid_at)},
            "degraded": degraded.unwrap_or(true),
            "spaceLabels": space_labels,
        })))
    }

    /// A listing page of hidden posts matching `by`, strictly after
    /// `(at, uri)`, newest first, URIs in byte order; each item without its
    /// text, facets or embed.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_hidden(&self, by: ListBy<'_>, after: (&str, &str), limit: u32) -> Result<Vec<Item>, sqlx::Error> {
        let (column, value) = match by {
            ListBy::Author(a) => ("repo", a),
            ListBy::ReplyParent(p) => ("reply_parent", p),
            // Quotes of a hidden post: only posts of its own space can
            // quote it (§29.2), and `quote` is nulled when withheld.
            ListBy::QuoteOf(q) => ("quote", q),
        };
        let rows: Vec<HeldPost> = sqlx::query_as(&format!(
            "SELECT space_id, uri, cid, value, created_at, cid_at FROM private_space_records \
             WHERE checked IN ('post', 'pa_post') AND {column} = $1 AND (created_at, uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
             ORDER BY created_at DESC, uri COLLATE \"C\" DESC LIMIT $4"
        ))
        .bind(value)
        .bind(after.0)
        .bind(after.1)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let at = r.created_at?;
                let mut v = super::json::block_to_json(&r.value)?;
                if let Some(o) = v.as_object_mut() {
                    for k in ["text", "facets", "embed"] {
                        o.remove(k);
                    }
                }
                Some((at, r.uri.clone(), json!({"uri": r.uri, "cid": r.cid, "createdAt": ts(at), "value": v, "verified": true})))
            })
            .collect())
    }

    /// For `getUmbraeBlob`: the held post's or profile's space, author and
    /// the blob's `mimeType`, when it references the blob.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn duty_blob(&self, uri: &str, cid: &str) -> Result<Option<(i64, String, Option<String>)>, sqlx::Error> {
        let Some((u, checked)) = hidden_record(uri).filter(|(_, c)| !matches!(*c, "repost" | "pa_repost")) else { return Ok(None) };
        let Some(row) = self.held_record(uri, checked).await? else { return Ok(None) };
        let Some(value) = umbrae_core::drisl::decode(&row.value).ok() else { return Ok(None) };
        Ok(super::json::blob_refs(&value).into_iter().find(|(c, _)| c == cid).map(|(_, m)| (row.space_id, u.author().to_string(), m)))
    }
}

impl Umbrae {
    /// A held hidden post's view for a reader of hidden posts: no access
    /// check (the permission is the check), the twins' labels, and private
    /// labelers' only when `member` (a ready member) is given.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn moderator_view(&self, row: &HeldPost, author: &str, member: Option<&str>) -> Result<Value, sqlx::Error> {
        let record = super::json::block_to_json(&row.value).unwrap_or(Value::Null);
        let handle: Option<String> =
            sqlx::query_scalar("SELECT a.handle FROM actors a WHERE a.id = (SELECT id FROM dids WHERE did = $1)").bind(author).fetch_optional(&self.pool).await?.flatten();
        let ctx = super::context::Ctx::load(&self.pool, member, &[author.to_string()], false).await?;
        let labels = self.hidden_post_labels(member, std::slice::from_ref(&row.uri), &ctx).await?;
        let space = self.held(row.space_id).map(|h| h.space.to_string()).unwrap_or_default();
        Ok(json!({
            "uri": row.uri,
            "cid": row.cid,
            "author": {"did": author, "handle": handle.unwrap_or_else(|| "handle.invalid".to_string())},
            "record": record,
            "indexedAt": ts(row.cid_at),
            "labels": labels.get(&row.uri).cloned().unwrap_or_default(),
            "space": space,
        }))
    }
}
