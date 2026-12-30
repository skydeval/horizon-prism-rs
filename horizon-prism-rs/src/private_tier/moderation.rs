//! The moderation methods' record reads (`tools.cairn.appview.*`): the
//! version of a record this Prism holds now (`getRecordVersions`), and the
//! kryphocron posts it holds by author, reply parent or quote
//! (`listKryphocronPosts`), for a moderation service in `moderation.services`.
//!
//! - In this order: auth ([`authenticate_moderation`]: no token is `401
//!   AuthRequired`; a caller not in the method's caller list, a
//!   `kryphocron_services` entry included, is `401 InvalidToken` before
//!   anything is resolved or read); the charge (`moderation` class, per
//!   verified caller DID); the raw query (or `getRecordVersions`' POST JSON
//!   body) parsed, so a malformed request from an unauthenticated caller is
//!   `401`, never `400`; then the statement. `getRecordVersions` takes GET
//!   and POST alike, answered by one function.
//! - No read gate: served whatever the record's hiding state and its
//!   author's membership. A record taken down is not held, so it is not
//!   found. Only configured services reach this.
//! - Only what is held now: no older version, nothing deleted.
//! - `degraded`: the private watermark for a kryphocron post and for the
//!   listing; the freshest relay's watermark for a public record. A
//!   `RecordNotFound` for a collection this Prism holds carries
//!   `degraded: true` under the same condition; nothing otherwise.
//! - `Cache-Control: private, no-store`.

use std::collections::HashMap;
use std::net::SocketAddr;

use axum::Json;
use axum::extract::{ConnectInfo, RawQuery, State};
use axum::http::header::CACHE_CONTROL as CACHE_CONTROL_HEADER;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::AppendHeaders;
use base64::Engine;
use chrono::{DateTime, SecondsFormat, Utc};
use proto_blue::lex_data::Cid;
use proto_blue::syntax::{AtUri, Did, Nsid, RecordKey};
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use super::handlers::PrivateState;
use super::value;
use crate::firehose::classifier::NSID_POST_PRIVATE;
use crate::hydration::ts;
use crate::xrpc::auth::{Params, authenticate_moderation, request_ip};
use crate::xrpc::errors::XrpcError;
use crate::xrpc::handlers::moderation::{CACHE_CONTROL, ModerationResult};
use crate::xrpc::rate_limit::Family;

pub const GET_RECORD_VERSIONS: &str = "tools.cairn.appview.getRecordVersions";
pub const LIST_KRYPHOCRON_POSTS: &str = "tools.cairn.appview.listKryphocronPosts";

/// `listKryphocronPosts`' page size: at most, and by default.
pub const MAX_LIMIT: u32 = 25;

/// The fields a listing item's value never carries: the encoded content and
/// what it holds.
const NOT_LISTED: [&str; 4] = ["text", "facets", "embed", "encodedContent"];

/// One kryphocron post as `getRecordVersions` reads it.
const PRIVATE_SQL: &str = "SELECT cid, record, record_ok, cid_at FROM private_posts WHERE uri = $1";

/// [`PRIVATE_SQL`]'s row: the CID, the value, whether it is verified, and
/// when the CID became current.
type PrivateRow = (String, Option<Vec<u8>>, bool, DateTime<Utc>);

/// A listing page: newest `created_at` first, ties by URI, strictly after
/// the cursor `($2, $3)`; the first page binds `infinity` and `''`.
fn listing_sql(column: &str) -> String {
    format!(
        "SELECT uri, cid, created_at, record, record_ok, reply_root_uri, reply_root_cid, reply_parent_uri, reply_parent_cid, \
                quote_uri, audience_uri, encoded_codec, encoded_generation, langs, self_labels \
           FROM private_posts \
          WHERE {column} = $1 AND (created_at, uri) < ($2::text::timestamptz, $3) \
          ORDER BY created_at DESC, uri DESC \
          LIMIT $4"
    )
}

/// [`listing_sql`] with URIs compared byte-wise, so a page merges with
/// hidden posts' listing tie for tie (the `_c` indexes).
fn listing_sql_c(column: &str) -> String {
    format!(
        "SELECT uri, cid, created_at, record, record_ok, reply_root_uri, reply_root_cid, reply_parent_uri, reply_parent_cid, \
                quote_uri, audience_uri, encoded_codec, encoded_generation, langs, self_labels \
           FROM private_posts \
          WHERE {column} = $1 AND (created_at, uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
          ORDER BY created_at DESC, uri COLLATE \"C\" DESC \
          LIMIT $4"
    )
}

/// The listing's three filters: (parameter, column).
const FILTERS: [(&str, &str); 3] = [("author", "author_did"), ("replyParent", "reply_parent_uri"), ("quoteOf", "quote_uri")];

/// The public collections whose tables keep the record, with the table and
/// how its row's live time is read. Records keyed `self` name no rkey row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Public {
    Post,
    Profile,
    /// A keyed table: its name, and whether only `self` names its record.
    Keyed { table: &'static str, only_self: bool },
}

fn public_kind(collection: &str) -> Option<Public> {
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
fn keyed_sql(table: &str) -> Option<String> {
    let key = crate::firehose::rows::key_where(crate::firehose::rows::key_of(table)?);
    let first = if matches!(table, "threadgates" | "postgates") { "created_at" } else { "indexed_at" };
    Some(format!("SELECT cid, record, COALESCE(updated_at, {first}) FROM {table} WHERE {key}"))
}

/// The answer, with `Cache-Control`.
fn answer(body: Value) -> ModerationResult {
    Ok((AppendHeaders([(CACHE_CONTROL_HEADER, HeaderValue::from_static(CACHE_CONTROL))]), Json(body)))
}

/// `400 RecordNotFound`, the XRPC error a moderation service parses.
fn not_found() -> XrpcError {
    XrpcError::new(StatusCode::BAD_REQUEST, "RecordNotFound", "Could not locate record")
}

/// Whether two CIDs name the same version: parsed when both parse, else
/// the same text.
fn same_cid(a: &str, b: &str) -> bool {
    match (a.parse::<Cid>(), b.parse::<Cid>()) {
        (Ok(x), Ok(y)) => x == y,
        _ => a == b,
    }
}

/// A record URI's DID, collection and rkey; `None` for any other at-URI.
fn record_parts(uri: &str) -> Option<(&str, &str, &str)> {
    let rest = uri.strip_prefix("at://")?;
    let mut parts = rest.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(did), Some(collection), Some(rkey), None) if Did::is_valid(did) && Nsid::is_valid(collection) && RecordKey::is_valid(rkey) => {
            Some((did, collection, rkey))
        }
        _ => None,
    }
}

/// Whether the freshest relay's watermark is older than `bound` (or no
/// relay has reported): public records arrive from whichever relay
/// delivers them, so they are current while any relay is.
fn public_degraded(s: &PrivateState) -> bool {
    let bound = chrono::TimeDelta::from_std(s.env.freshness_bound).unwrap_or(chrono::TimeDelta::MAX);
    s.env.watermarks.freshest().is_none_or(|w| Utc::now() - w > bound)
}

/// What `getRecordVersions` asks: the URI, and the CID when given.
///
/// # Errors
///
/// `400 InvalidRequest` for a `uri` or `cid` that is malformed.
fn asked_version(uri: &str, cid: Option<&str>) -> Result<(String, Option<String>), XrpcError> {
    if !AtUri::is_valid(uri) {
        return Err(XrpcError::invalid("Error: uri must be an at-uri"));
    }
    let cid = match cid {
        None => None,
        Some(c) if c.parse::<Cid>().is_ok() => Some(c.to_string()),
        Some(_) => return Err(XrpcError::invalid("Error: cid must be a cid")),
    };
    Ok((uri.to_string(), cid))
}

/// One version, when the stored value is held and is the asked CID.
fn versions(cid: &str, at: DateTime<Utc>, value: Option<Value>, asked: Option<&str>) -> Vec<Value> {
    match value {
        Some(value) if asked.is_none_or(|a| same_cid(a, cid)) => vec![json!({"cid": cid, "indexedAt": ts(at), "value": value})],
        _ => Vec::new(),
    }
}

/// A verified stored value as JSON.
fn stored_value(record: Option<&[u8]>) -> Option<Value> {
    let text = crate::db::ids::decode_record(record?, &HashMap::new()).ok()?;
    serde_json::from_str(&text).ok()
}

/// `getRecordVersions`' POST body's cap.
const BODY_CAP: usize = 16 * 1024;

/// `getRecordVersions`' POST body: the same `uri` and `cid` as the GET's
/// parameters.
#[derive(serde::Deserialize)]
struct VersionsIn {
    uri: Option<String>,
    cid: Option<String>,
}

/// Auth and the charge, shared by both verbs: before any input is read.
async fn record_versions_caller(s: &PrivateState, headers: &HeaderMap, peer: SocketAddr) -> Result<(), XrpcError> {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate_moderation(&s.app, authorization, GET_RECORD_VERSIONS).await?;
    let ip = request_ip(&s.app, headers, peer);
    s.app.limits.charge(GET_RECORD_VERSIONS, Family::Moderation, Some(&caller.did), ip)?;
    Ok(())
}

/// `GET /xrpc/tools.cairn.appview.getRecordVersions?uri=…&cid=…`.
///
/// In this order: auth; the charge (one token); `uri` and `cid` parsed;
/// then [`record_versions`].
pub(super) async fn get_record_versions(State(s): State<PrivateState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(raw): RawQuery) -> ModerationResult {
    record_versions_caller(&s, &headers, peer).await?;
    let params = Params::parse(raw.as_deref());
    let uri = params.required("uri")?;
    record_versions(&s, uri, params.one("cid")).await
}

/// `POST /xrpc/tools.cairn.appview.getRecordVersions` with a JSON body
/// `{uri, cid?}`: answered exactly as the GET. In this order: auth; the
/// charge; the body parsed (at most [`BODY_CAP`] bytes; malformed or no
/// `uri` is `400 InvalidRequest`); then [`record_versions`].
pub(super) async fn post_record_versions(State(s): State<PrivateState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: axum::body::Bytes) -> ModerationResult {
    record_versions_caller(&s, &headers, peer).await?;
    if body.len() > BODY_CAP {
        return Err(XrpcError::invalid("Error: the body is too large"));
    }
    let input: VersionsIn = serde_json::from_slice(&body).map_err(|_| XrpcError::invalid("Error: the body must be a JSON object with uri"))?;
    let uri = input.uri.filter(|u| !u.is_empty()).ok_or_else(|| XrpcError::invalid("Error: uri is required"))?;
    record_versions(&s, &uri, input.cid.as_deref()).await
}

/// The versions of `uri` held now, for either verb: one statement for a
/// kryphocron post, a hidden post's held version for a space URI while
/// Umbrae runs, or the row of a stored public collection read by its keys;
/// nothing for anything else, which this Prism does not hold.
async fn record_versions(s: &PrivateState, given: &str, cid: Option<&str>) -> ModerationResult {
    // A space URI, while Umbrae runs: a hidden post or repost is answered;
    // any other space record is not held. Off, it is malformed below, as
    // before.
    if let Some(umbrae) = &s.umbrae
        && umbrae_core::uri::is_space_uri(given)
    {
        let Some((hidden, checked)) = super::umbrae::duty::hidden_record(given) else {
            return Err(not_found());
        };
        let asked = match cid {
            None => None,
            Some(c) if c.parse::<Cid>().is_ok() => Some(c.to_string()),
            Some(_) => return Err(XrpcError::invalid("Error: cid must be a cid")),
        };
        return match umbrae.record_versions(&hidden, checked, asked.as_deref(), same_cid).await? {
            Ok(body) => answer(body),
            Err(Some(degraded)) => Err(not_found().with_degraded(degraded)),
            Err(None) => Err(not_found()),
        };
    }
    let (uri, asked) = asked_version(given, cid)?;
    let Some((did, collection, rkey)) = record_parts(&uri) else {
        return Err(not_found());
    };
    let pool = s.app.hydrator.pool();
    if collection == NSID_POST_PRIVATE {
        let row: Option<PrivateRow> = sqlx::query_as(PRIVATE_SQL).bind(&uri).fetch_optional(pool).await?;
        let Some((cid, record, record_ok, cid_at)) = row else {
            return Err(not_found().with_degraded(!s.env.watermark_fresh()));
        };
        let held = if record_ok { stored_value(record.as_deref()) } else { None };
        return answer(json!({
            "uri": uri,
            "versions": versions(&cid, cid_at, held, asked.as_deref()),
            "live": {"cid": cid, "at": ts(cid_at)},
            "degraded": !s.env.watermark_fresh(),
        }));
    }
    // Other kryphocron records (audiences, gates) keep no value here.
    let Some(kind) = public_kind(collection) else {
        return Err(not_found());
    };
    let Some((cid, stored, at)) = public_record(pool, kind, &uri, did, rkey).await? else {
        return Err(not_found().with_degraded(public_degraded(s)));
    };
    // The stored value is checked against its CID now: one that does not
    // hash to it is left out, with the live state still given.
    let value = value::verify(&stored, &cid).and_then(|text| serde_json::from_str(&text).ok());
    let tracking = s.app.hydrator.in_scope_or_member(did).await;
    answer(json!({
        "uri": uri,
        "versions": versions(&cid, at, value, asked.as_deref()),
        "live": {"cid": cid, "at": ts(at), "tracking": tracking},
        "degraded": public_degraded(s),
    }))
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
        let row: Option<PrivateRow> = sqlx::query_as(PRIVATE_SQL).bind(uri).fetch_optional(pool).await?;
        return Ok(row.map(|r| r.0));
    }
    let Some(kind) = public_kind(collection) else {
        return Ok(None);
    };
    Ok(public_record(pool, kind, uri, did, rkey).await?.map(|r| r.0))
}

/// A public record this Prism stores: its CID, value and live time, read
/// by its keys, never by URI text.
async fn public_record(pool: &PgPool, kind: Public, uri: &str, did: &str, rkey: &str) -> Result<Option<(String, Value, DateTime<Utc>)>, sqlx::Error> {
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

/// A listing page's position: after the post at `(created_at, uri)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListCursor {
    pub created_at: DateTime<Utc>,
    pub uri: String,
}

impl ListCursor {
    /// base64url of `<created_at µs>:<uri>`.
    #[must_use]
    pub fn encode(&self) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("{}:{}", self.created_at.timestamp_micros(), self.uri))
    }

    /// The cursor `text` names; `None` when it is not one.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn decode(text: &str) -> Option<Self> {
        Self::decode_with(text, false)
    }

    /// [`Self::decode`], also taking a hidden post's URI when `hidden`.
    #[must_use]
    pub fn decode_with(text: &str, hidden: bool) -> Option<Self> {
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(text).ok()?;
        let text = String::from_utf8(bytes).ok()?;
        let (micros, uri) = text.split_once(':')?;
        let created_at = DateTime::from_timestamp_micros(micros.parse().ok()?)?;
        (AtUri::is_valid(uri) || (hidden && super::umbrae::duty::hidden_post(uri).is_some())).then(|| Self { created_at, uri: if hidden { super::umbrae::space_uri::accept(uri).into_owned() } else { uri.to_string() } })
    }
}

/// What `listKryphocronPosts` asks: the filter's column and value, the page
/// size, and the cursor.
#[derive(Debug)]
struct Listing {
    column: &'static str,
    value: String,
    limit: u32,
    cursor: Option<ListCursor>,
}

/// # Errors
///
/// `400 InvalidRequest` for not exactly one of `author`, `replyParent` and
/// `quoteOf`, a malformed DID or URI, a `limit` outside 1 to 25, or a
/// cursor that is not one.
fn asked_listing(params: &Params, hidden: bool) -> Result<Listing, XrpcError> {
    let given: Vec<(&str, &'static str, String)> =
        FILTERS.iter().filter_map(|&(param, column)| params.one(param).map(|v| (param, column, v.to_string()))).collect();
    let [(param, column, value)] = <[_; 1]>::try_from(given)
        .map_err(|_| XrpcError::invalid("Error: exactly one of author, replyParent and quoteOf is required"))?;
    let valid = match param {
        "author" => Did::is_valid(&value),
        // A hidden post's replies or quotes, while Umbrae runs.
        _ => AtUri::is_valid(&value) || (hidden && super::umbrae::duty::hidden_post(&value).is_some()),
    };
    if !valid {
        return Err(XrpcError::invalid(format!("Error: {param} must be {}", if param == "author" { "a did" } else { "an at-uri" })));
    }
    let limit = params.u32("limit")?.unwrap_or(MAX_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(XrpcError::invalid(format!("Error: limit must be between 1 and {MAX_LIMIT}")));
    }
    let cursor = match params.one("cursor").filter(|c| !c.is_empty()) {
        None => None,
        Some(c) => Some(ListCursor::decode_with(c, hidden).ok_or_else(|| XrpcError::invalid("Error: malformed cursor"))?),
    };
    // A hidden post's old-form URI is read as the new form.
    let value = if hidden { super::umbrae::space_uri::accept_owned(value) } else { value };
    Ok(Listing { column, value, limit, cursor })
}

/// One listed row.
#[derive(sqlx::FromRow)]
struct Listed {
    uri: String,
    cid: String,
    created_at: DateTime<Utc>,
    record: Option<Vec<u8>>,
    record_ok: bool,
    reply_root_uri: Option<String>,
    reply_root_cid: Option<String>,
    reply_parent_uri: Option<String>,
    reply_parent_cid: Option<String>,
    quote_uri: Option<String>,
    audience_uri: Option<String>,
    encoded_codec: Option<String>,
    encoded_generation: Option<String>,
    langs: Option<Vec<String>>,
    self_labels: Option<Value>,
}

/// A strong reference from its columns; the CID only when stored.
fn strong_ref(uri: &str, cid: Option<&str>) -> Value {
    let mut r = Map::new();
    r.insert("uri".into(), json!(uri));
    if let Some(c) = cid {
        r.insert("cid".into(), json!(c));
    }
    Value::Object(r)
}

impl Listed {
    /// The clear fields: from the verified value when held, else from the
    /// columns. Whether they came from the verified value.
    fn clear_value(&self) -> (Value, bool) {
        if self.record_ok
            && let Some(Value::Object(mut v)) = stored_value(self.record.as_deref())
        {
            for key in NOT_LISTED {
                v.remove(key);
            }
            return (Value::Object(v), true);
        }
        let mut v = Map::new();
        v.insert("$type".into(), json!(NSID_POST_PRIVATE));
        if let (Some(root), Some(parent)) = (&self.reply_root_uri, &self.reply_parent_uri) {
            v.insert(
                "reply".into(),
                json!({"root": strong_ref(root, self.reply_root_cid.as_deref()), "parent": strong_ref(parent, self.reply_parent_cid.as_deref())}),
            );
        }
        if let Some(q) = &self.quote_uri {
            v.insert("quote".into(), json!({"uri": q}));
        }
        if let Some(a) = &self.audience_uri {
            v.insert("audienceList".into(), json!(a));
        }
        if let Some(l) = &self.langs {
            v.insert("langs".into(), json!(l));
        }
        if let Some(l) = &self.self_labels {
            v.insert("labels".into(), l.clone());
        }
        if let Some(c) = &self.encoded_codec {
            v.insert("encodedContentCodec".into(), json!(c));
        }
        if let Some(g) = &self.encoded_generation {
            v.insert("encodedContentGeneration".into(), json!(g));
        }
        v.insert("createdAt".into(), json!(ts(self.created_at)));
        (Value::Object(v), false)
    }

    fn item(&self) -> Value {
        let (value, verified) = self.clear_value();
        json!({"uri": self.uri, "cid": self.cid, "createdAt": ts(self.created_at), "value": value, "verified": verified})
    }
}

/// `GET /xrpc/tools.cairn.appview.listKryphocronPosts?author=…|replyParent=…|quoteOf=…`.
///
/// In this order: auth; the charge (one token); the parameters parsed; then
/// one statement, whichever the page.
pub(super) async fn list_kryphocron_posts(State(s): State<PrivateState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, RawQuery(raw): RawQuery) -> ModerationResult {
    let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
    let caller = authenticate_moderation(&s.app, authorization, LIST_KRYPHOCRON_POSTS).await?;
    let ip = request_ip(&s.app, &headers, peer);
    s.app.limits.charge(LIST_KRYPHOCRON_POSTS, Family::Moderation, Some(&caller.did), ip)?;
    let Some(umbrae) = &s.umbrae else {
        return list_kryphocron(&s, &asked_listing(&Params::parse(raw.as_deref()), false)?).await;
    };
    let listing = asked_listing(&Params::parse(raw.as_deref()), true)?;
    let degraded = !s.env.watermark_fresh();
    let pool = s.app.hydrator.pool();
    let (at, after) = bound(listing.cursor.as_ref());
    let mut items: Vec<super::umbrae::duty::Item> = Vec::new();
    // A hidden reply parent or quoted post has no kryphocron replies or
    // quotes: one source only.
    if !umbrae_core::uri::is_space_uri(&listing.value) {
        let rows: Vec<Listed> = sqlx::query_as(&listing_sql_c(listing.column)).bind(&listing.value).bind(&at).bind(&after).bind(i64::from(listing.limit)).fetch_all(pool).await?;
        items.extend(rows.iter().map(|r| (r.created_at, r.uri.clone(), r.item())));
    }
    use super::umbrae::duty::ListBy;
    let hidden_by = match listing.column {
        "author_did" => Some(ListBy::Author(&listing.value)),
        "reply_parent_uri" => Some(ListBy::ReplyParent(&listing.value)),
        // Quotes of a hidden post: its own space's posts quoting it.
        _ if umbrae_core::uri::is_space_uri(&listing.value) => Some(ListBy::QuoteOf(&listing.value)),
        _ => None,
    };
    if let Some(by) = hidden_by {
        items.extend(umbrae.list_hidden(by, (&at, &after), listing.limit).await?);
    }
    // Newest first, URIs in byte order, as both statements sort.
    items.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.as_bytes().cmp(a.1.as_bytes())));
    items.truncate(usize::try_from(listing.limit).unwrap_or(usize::MAX));
    let cursor = (items.len() == usize::try_from(listing.limit).unwrap_or(usize::MAX))
        .then(|| items.last().map(|(t, u, _)| ListCursor { created_at: *t, uri: u.clone() }.encode()))
        .flatten();
    let mut body = json!({"posts": items.into_iter().map(|(_, _, v)| v).collect::<Vec<_>>(), "degraded": degraded});
    if let Some(c) = cursor {
        body["cursor"] = json!(c);
    }
    answer(body)
}

/// `listKryphocronPosts` with Umbrae off: today's single statement.
async fn list_kryphocron(s: &PrivateState, listing: &Listing) -> ModerationResult {
    let degraded = !s.env.watermark_fresh();
    let rows = page(s.app.hydrator.pool(), listing).await?;
    let cursor = (rows.len() == usize::try_from(listing.limit).unwrap_or(usize::MAX))
        .then(|| rows.last().map(|r| ListCursor { created_at: r.created_at, uri: r.uri.clone() }.encode()))
        .flatten();
    let mut body = json!({"posts": rows.iter().map(Listed::item).collect::<Vec<_>>(), "degraded": degraded});
    if let Some(c) = cursor {
        body["cursor"] = json!(c);
    }
    answer(body)
}

/// The cursor's binding: the first page is after `infinity` and `''`, so
/// every stored post passes and one statement serves every page.
fn bound(cursor: Option<&ListCursor>) -> (String, String) {
    cursor.map_or_else(
        || ("infinity".to_string(), String::new()),
        |c| (c.created_at.to_rfc3339_opts(SecondsFormat::Micros, true), c.uri.clone()),
    )
}

async fn page(pool: &PgPool, listing: &Listing) -> Result<Vec<Listed>, sqlx::Error> {
    let (at, uri) = bound(listing.cursor.as_ref());
    sqlx::query_as(&listing_sql(listing.column))
        .bind(&listing.value)
        .bind(at)
        .bind(uri)
        .bind(i64::from(listing.limit))
        .fetch_all(pool)
        .await
}

/// The listing's statement for `column` with the first page's binding or a
/// cursor's, for the plan checks.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn listing_for_tests(column: &str, cursor: Option<&ListCursor>) -> (String, String, String) {
    let (at, uri) = bound(cursor);
    (listing_sql(column), at, uri)
}

/// The listing's filter columns, by parameter.
#[cfg(any(test, feature = "testing"))]
pub(crate) const FILTERS_FOR_TESTS: [(&str, &str); 3] = FILTERS;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip_and_bad_ones_are_refused() {
        let c = ListCursor { created_at: DateTime::from_timestamp_micros(1_790_000_000_123_456).expect("t"), uri: "at://did:plc:x/tools.kryphocron.feed.postPrivate/3k".into() };
        assert_eq!(ListCursor::decode(&c.encode()), Some(c.clone()));
        for bad in ["", "!!", &base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("12:not a uri"), &base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("x:at://did:plc:x")] {
            assert_eq!(ListCursor::decode(bad), None, "{bad}");
        }
        assert_eq!(bound(None), ("infinity".to_string(), String::new()));
        assert_eq!(bound(Some(&c)).0, "2026-09-21T14:13:20.123456Z");
    }

    #[test]
    fn record_parts_and_coverage() {
        let did = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
        assert_eq!(record_parts(&format!("at://{did}/app.bsky.feed.post/3k")), Some((did, "app.bsky.feed.post", "3k")));
        for other in [format!("at://{did}"), format!("at://{did}/app.bsky.feed.post"), "at://alice.test/app.bsky.feed.post/3k".to_string(), format!("at://{did}/app.bsky.feed.post/3k/x")] {
            assert_eq!(record_parts(&other), None, "{other}");
        }
        for kept_none in ["app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.graph.block", "tools.kryphocron.policy.audience"] {
            assert_eq!(public_kind(kept_none), None, "{kept_none}");
        }
        for table in ["lists", "starter_packs", "threadgates", "postgates", "nearhorizon_poll_posts", "labeler_services", "actor_self_records"] {
            assert!(keyed_sql(table).is_some(), "{table}");
        }
        assert!(same_cid("bafyreidvmwdqkhkp2hubvkuatokbhnxyuu4fwqdxyhrkpzppl3ayxjzbka", "bafyreidvmwdqkhkp2hubvkuatokbhnxyuu4fwqdxyhrkpzppl3ayxjzbka"));
        assert!(!same_cid("bafyone", "bafytwo"));
    }

    /// With Umbrae on, `quoteOf` (as `replyParent`) takes a hidden
    /// post's URI; off, it is malformed as before; a hidden repost or like
    /// is never a quote target.
    #[test]
    fn quote_of_takes_a_hidden_post_while_umbrae_runs() {
        let space = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
        let post = format!("{space}/tools.umbrae.post/3mbaaaaaaaaa2");
        let enc = |v: &str| v.replace(':', "%3A").replace('/', "%2F");
        for param in ["quoteOf", "replyParent"] {
            let q = format!("{param}={}", enc(&post));
            let on = asked_listing(&Params::parse(Some(&q)), true).expect("on");
            assert_eq!(on.value, post);
            assert!(asked_listing(&Params::parse(Some(&q)), false).is_err(), "{param} off");
        }
        assert_eq!(asked_listing(&Params::parse(Some(&format!("quoteOf={}", enc(&post)))), true).expect("q").column, "quote_uri");
        for other in ["tools.umbrae.repost", "tools.umbrae.like"] {
            let q = format!("quoteOf={}", enc(&format!("{space}/{other}/3mbaaaaaaaaa2")));
            assert!(asked_listing(&Params::parse(Some(&q)), true).is_err(), "{other}");
        }
        // Umbrae v0.5.0: the old form is taken, and read as the new.
        let old = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
        let on = asked_listing(&Params::parse(Some(&format!("quoteOf={}", enc(old)))), true).expect("old form");
        assert_eq!(on.value, post);
    }
}
