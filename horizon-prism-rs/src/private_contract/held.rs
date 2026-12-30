//! The records this Prism holds now, by URI: the current CID of any, and a
//! public one's stored value.

use chrono::{DateTime, Utc};
use proto_blue::syntax::{Did, Nsid, RecordKey};
use serde_json::Value;
use sqlx::PgPool;

use crate::firehose::classifier::NSID_POST_PRIVATE;

/// The public collections whose tables keep the record, with the table and
/// how its row's live time is read. Records keyed `self` name no rkey row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Public {
    Post,
    Profile,
    /// A keyed table: its name, and whether only `self` names its record.
    Keyed { table: &'static str, only_self: bool },
}

#[must_use]
pub fn public_kind(collection: &str) -> Option<Public> {
    Some(match collection {
        "app.bsky.feed.post" => Public::Post,
        "app.bsky.actor.profile" => Public::Profile,
        "app.bsky.graph.list" => Public::Keyed { table: "lists", only_self: false },
        "app.bsky.graph.starterpack" => Public::Keyed { table: "starter_packs", only_self: false },
        "app.bsky.feed.threadgate" => Public::Keyed { table: "threadgates", only_self: false },
        "app.bsky.feed.postgate" => Public::Keyed { table: "postgates", only_self: false },
        "app.nearhorizon.poll.post" => Public::Keyed { table: "nearhorizon_poll_posts", only_self: false },
        "app.bsky.labeler.service" => Public::Keyed { table: "labeler_services", only_self: true },
        "app.bsky.notification.declaration" | "app.bsky.actor.status" | "app.bsky.actor.contentVisibilityDeclaration" => {
            Public::Keyed { table: "actor_self_records", only_self: true }
        }
        _ => return None,
    })
}

/// SQL: a keyed table's `(cid, record, live time)` for the key `$1`, `$2`
/// ([`crate::firehose::rows::key_where`]). The gates keep no index time:
/// their live time is the record's own `createdAt` until their CID first
/// changes.
pub(crate) fn keyed_sql(table: &str) -> Option<String> {
    let key = crate::firehose::rows::key_where(crate::firehose::rows::key_of(table)?);
    let first = if matches!(table, "threadgates" | "postgates") { "created_at" } else { "indexed_at" };
    Some(format!("SELECT cid, record, COALESCE(updated_at, {first}) FROM {table} WHERE {key}"))
}

/// A record URI's DID, collection and rkey; `None` for any other at-URI.
#[must_use]
pub fn record_parts(uri: &str) -> Option<(&str, &str, &str)> {
    let rest = uri.strip_prefix("at://")?;
    let mut parts = rest.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(did), Some(collection), Some(rkey), None) if Did::is_valid(did) && Nsid::is_valid(collection) && RecordKey::is_valid(rkey) => {
            Some((did, collection, rkey))
        }
        _ => None,
    }
}

/// The current CID of a record as this Prism holds it, with the reads
/// `getRecordVersions` uses: a kryphocron post's, or a stored public
/// record's; `None` for anything it does not hold.
///
/// # Errors
///
/// Database errors.
pub async fn held_cid(pool: &PgPool, uri: &str) -> Result<Option<String>, sqlx::Error> {
    let Some((did, collection, rkey)) = record_parts(uri) else {
        return Ok(None);
    };
    if collection == NSID_POST_PRIVATE {
        return sqlx::query_scalar("SELECT cid FROM private_posts WHERE uri = $1").bind(uri).fetch_optional(pool).await;
    }
    let Some(kind) = public_kind(collection) else {
        return Ok(None);
    };
    Ok(public_record(pool, kind, uri, did, rkey).await?.map(|r| r.0))
}

/// A public record this Prism stores: its CID, value and live time, read
/// by its keys, never by URI text.
///
/// # Errors
///
/// Database errors.
pub async fn public_record(pool: &PgPool, kind: Public, uri: &str, did: &str, rkey: &str) -> Result<Option<(String, Value, DateTime<Utc>)>, sqlx::Error> {
    let row: Option<(Vec<u8>, Vec<u8>, DateTime<Utc>)> = match kind {
        Public::Post => {
            sqlx::query_as(&format!("SELECT p.cid, p.record, COALESCE(p.updated_at, p.indexed_at) FROM {}", crate::db::posts::rows_named(1)))
                .bind(std::slice::from_ref(&uri.to_string()))
                .fetch_optional(pool)
                .await?
        }
        Public::Profile if rkey == "self" => {
            sqlx::query_as(
                "SELECT a.profile_cid, a.profile_record, COALESCE(a.updated_at, a.indexed_at) FROM actors a \
                 WHERE a.id = (SELECT id FROM dids WHERE did = $1) AND a.profile_cid IS NOT NULL AND a.profile_record IS NOT NULL",
            )
            .bind(did)
            .fetch_optional(pool)
            .await?
        }
        Public::Keyed { table, only_self } if !only_self || rkey == "self" => {
            let (Some(key), Some(sql)) = (crate::firehose::rows::key_of(table), keyed_sql(table)) else { return Ok(None) };
            let Some((author, k)) = crate::firehose::rows::key_for(pool, key, uri).await? else { return Ok(None) };
            sqlx::query_as(&sql).bind(author).bind(k).fetch_optional(pool).await?
        }
        Public::Profile | Public::Keyed { .. } => None,
    };
    match row {
        Some((cid, record, at)) => Ok(Some((crate::db::ids::cid_from_db(&cid), crate::db::records::decode_value(pool, &record).await?, at))),
        None => Ok(None),
    }
}
