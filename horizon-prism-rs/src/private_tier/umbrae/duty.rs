//! Moderation duty (design §15): every hidden post Prism holds, of
//! every space, whoever its members are, to the moderation services
//! through the moderation reads, and its blobs through `getHiddenBlob`.
//!
//! - Only what is held now; a `withheld` row (taken down) is not held.
//! - `degraded`: the space's last sync is older than 15 minutes, or it has
//!   no live credential.

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use umbrae_core::uri::SpaceRecordUri;

use super::{Umbrae, unix_now};
use crate::hydration::ts;

/// A moderation read's freshness bound.
pub(crate) const FRESH: TimeDelta = TimeDelta::minutes(15);

/// Whether `uri` is a hidden post's URI: a `tools.umbrae.post` in a
/// `tools.umbrae.space`.
#[must_use]
pub fn hidden_post(uri: &str) -> Option<SpaceRecordUri> {
    let u = SpaceRecordUri::parse(uri).ok()?;
    (u.space().space_type() == umbrae::SPACE_TYPE && u.collection() == umbrae_lexicons::POST).then_some(u)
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
        sqlx::query_as("SELECT space_id, uri, cid, value, created_at, cid_at FROM private_space_records WHERE uri = $1 AND checked = 'post'").bind(uri).fetch_optional(&self.pool).await
    }

    /// `getRecordVersions` for a hidden post: the body, or `None` (not
    /// held) with the space's `degraded` when the space is known.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn record_versions(&self, uri: &SpaceRecordUri, asked: Option<&str>, same: impl Fn(&str, &str) -> bool) -> Result<Result<Value, Option<bool>>, sqlx::Error> {
        let degraded = self.degraded(&uri.space().to_string()).await?;
        let text = uri.to_string();
        let Some(row) = self.held_post(&text).await? else {
            return Ok(Err(degraded));
        };
        let value = super::json::block_to_json(&row.value);
        let versions: Vec<Value> = match value {
            Some(v) if asked.is_none_or(|a| same(a, &row.cid)) => vec![json!({"cid": row.cid, "indexedAt": ts(row.cid_at), "value": v})],
            _ => Vec::new(),
        };
        Ok(Ok(json!({
            "uri": text,
            "versions": versions,
            "live": {"cid": row.cid, "at": ts(row.cid_at)},
            "degraded": degraded.unwrap_or(true),
        })))
    }

    /// A listing page of hidden posts by `author` or replying to
    /// `reply_parent`, strictly after `(at, uri)`, newest first, URIs in
    /// byte order; each item without its text, facets or embed.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_hidden(&self, author: Option<&str>, reply_parent: Option<&str>, after: (&str, &str), limit: u32) -> Result<Vec<Item>, sqlx::Error> {
        let (column, value) = match (author, reply_parent) {
            (Some(a), _) => ("repo", a),
            (None, Some(p)) => ("reply_parent", p),
            (None, None) => return Ok(Vec::new()),
        };
        let rows: Vec<HeldPost> = sqlx::query_as(&format!(
            "SELECT space_id, uri, cid, value, created_at, cid_at FROM private_space_records \
             WHERE checked = 'post' AND {column} = $1 AND (created_at, uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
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

    /// For `getHiddenBlob`: the held post's space, author and the blob's
    /// `mimeType`, when it references the blob.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn duty_blob(&self, uri: &str, cid: &str) -> Result<Option<(i64, String, Option<String>)>, sqlx::Error> {
        let Some(u) = hidden_post(uri) else { return Ok(None) };
        let Some(row) = self.held_post(uri).await? else { return Ok(None) };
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
