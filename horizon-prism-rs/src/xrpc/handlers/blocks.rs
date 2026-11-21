//! `app.nearhorizon.blocks.check` (blocks-check plan): the block state
//! between the caller and up to 100 accounts,
//! both ways, with every list, from Farsight. Horizon asks once per screen;
//! Bluesky's AppView misses a non-member's subscribed list naming a member.
//!
//! - Procedure (POST), input `{others: did[]}` with 1 to 100 entries.
//! - A ready member only, by service JWT (`prepare_private`), charged to
//!   the `private` per-DID bucket. Kept in every public-indexing mode.
//! - Answer `{results: [{did, blocking?, blockedBy?, partial?}]}`, one per
//!   distinct DID in the order given, with `Cache-Control: private,
//!   no-store`:
//!   - `blocking`: `direct` (the URI of the caller's own block record,
//!     from this AppView's rows, which hold every member's blocks) and
//!     `lists` (the caller's list blocks naming the account);
//!   - `blockedBy`: `direct` (a bool: the record is the other account's)
//!     and `lists`;
//!   - a list Bluesky's AppView no longer shows (taken down or deleted)
//!     is left out, and a side left with no direct block and no list is
//!     no block (`farsight::standing`); a list whose standing is not known
//!     stays;
//!   - each list a `listViewBasic`, read from its owner's PDS and kept
//!     for an hour; one that cannot be read is given with an empty name and
//!     cid and the moderation-list purpose, never dropped;
//!   - `partial: true` when Farsight gave no answer for the pair (not
//!     configured, its budget or a `Retry-After` hold, a 429, a 503, a
//!     timeout of about 1.5 s, a misshapen result) or named it in
//!     `partialFor`. Such a result asserts only what Farsight did return,
//!     and the caller's own block record. Incomplete coverage is never
//!     treated as a block: the client falls back to the AppView.
//! - Farsight's answers are kept per caller for 60 s, on their own budget
//!   (`farsight.blocks_check_rate_per_sec`).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use futures::StreamExt;
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use crate::farsight::Checked;
use crate::farsight::answer::FullPair;
use crate::identity::IdentityResolver;
use crate::identity::resolver::extract_info;
use crate::net::{BodyCap, RequestOptions};
use crate::xrpc::AppState;
use crate::xrpc::auth::{prepare_private, request_ip};
use crate::xrpc::pools::Requester;
use crate::xrpc::errors::XrpcError;

pub const BLOCKS_CHECK: &str = "app.nearhorizon.blocks.check";
/// Accounts one call may ask about.
pub const MAX_OTHERS: usize = 100;
/// `Cache-Control` on every answer: it is the caller's own.
pub const CACHE_CONTROL: &str = "private, no-store";
/// The purpose a list that could not be read is given.
pub const MODLIST: &str = "app.bsky.graph.defs#modlist";
/// `blocks_check_results_total{state}`: results answered, by whether they
/// were whole or `partial`.
pub const METRIC_RESULTS: &str = "blocks_check_results_total";

/// How long a list view read from its owner's PDS is kept.
const LIST_TTL: Duration = Duration::from_secs(3600);
/// How long a list that could not be read is not asked for again.
const LIST_FAILED_TTL: Duration = Duration::from_secs(120);
/// Lists kept at most.
const LIST_ENTRIES: u64 = 50_000;
/// Lists one call reads from PDSes at most; the rest are given unread.
const LIST_FETCHES: usize = 25;
/// List reads in flight at once, and the time all of one call's may take.
const LIST_CONCURRENCY: usize = 8;
const LIST_ROUND: Duration = Duration::from_millis(1500);
/// One DID-document fetch, and one `getRecord`.
const LIST_CALL_TIMEOUT: Duration = Duration::from_millis(1200);

/// Where a list's `listViewBasic` is read from.
#[async_trait]
pub trait ListSource: Send + Sync {
    /// The view of the list `uri`, or `None` when it cannot be read, for
    /// the request `req`.
    async fn fetch(&self, req: &Requester, uri: &str) -> Option<Value>;
}

/// The production source: the owner's DID document, fetched fresh and not
/// cached, then `com.atproto.repo.getRecord` at the PDS it names, through
/// the transport of the request (the handler makes it viewer-private: no
/// reusable state per host).
pub struct PdsLists {
    resolver: IdentityResolver,
}

impl PdsLists {
    #[must_use]
    pub fn new(resolver: &IdentityResolver) -> Self {
        Self { resolver: resolver.clone() }
    }
}

#[async_trait]
impl ListSource for PdsLists {
    async fn fetch(&self, req: &Requester, uri: &str) -> Option<Value> {
        let (owner, collection, rkey) = list_parts(uri)?;
        let resolver = self.resolver.for_request(req);
        let doc = resolver.fetch_document_within(owner, LIST_CALL_TIMEOUT).await.ok()?;
        let pds = extract_info(&doc.doc, owner).pds_endpoint?;
        let url = url::Url::parse_with_params(
            &format!("{}/xrpc/com.atproto.repo.getRecord", pds.trim_end_matches('/')),
            &[("repo", owner), ("collection", collection), ("rkey", rkey)],
        )
        .ok()?;
        let response = resolver.net().get(url.as_str(), &RequestOptions::new(BodyCap::GET_RECORD).timeout(LIST_CALL_TIMEOUT)).await.ok()?;
        if !response.is_success() {
            return None;
        }
        list_view(uri, &response.json::<Value>().ok()?, Some(&pds))
    }
}

/// `(owner, collection, rkey)` of a list URI; `None` for anything else.
fn list_parts(uri: &str) -> Option<(&str, &str, &str)> {
    let mut parts = uri.strip_prefix("at://")?.splitn(3, '/');
    let (owner, collection, rkey) = (parts.next()?, parts.next()?, parts.next()?);
    (owner.starts_with("did:") && collection == crate::hydration::lists::NSID_LIST && !rkey.is_empty() && !rkey.contains('/')).then_some((owner, collection, rkey))
}

/// A `listViewBasic` from a `getRecord` answer for `uri`: `uri`, `cid`,
/// `name`, `purpose`, and `avatar` when the record has one and `pds` is
/// known.
#[must_use]
pub fn list_view(uri: &str, body: &Value, pds: Option<&str>) -> Option<Value> {
    let (owner, _, _) = list_parts(uri)?;
    let cid = body.get("cid")?.as_str()?;
    let value = body.get("value")?;
    let name = value.get("name")?.as_str()?;
    let purpose = value.get("purpose")?.as_str()?;
    let mut view = json!({"uri": uri, "cid": cid, "name": name, "purpose": purpose});
    if let Some(url) = value.get("avatar").and_then(crate::firehose::normalize::blob_cid).and_then(|c| crate::hydration::blob_url(pds, owner, &c)) {
        view["avatar"] = json!(url);
    }
    Some(view)
}

/// A list that could not be read: still named, never dropped.
#[must_use]
pub fn unread_list(uri: &str) -> Value {
    json!({"uri": uri, "cid": "", "name": "", "purpose": MODLIST})
}

/// The list views, kept in memory only. Cheap to clone.
#[derive(Clone)]
pub struct ListViews {
    source: Arc<dyn ListSource>,
    read: moka::sync::Cache<String, Value>,
    failed: moka::sync::Cache<String, ()>,
}

impl ListViews {
    #[must_use]
    pub fn new(source: Arc<dyn ListSource>) -> Self {
        Self {
            source,
            read: moka::sync::Cache::builder().max_capacity(LIST_ENTRIES).time_to_live(LIST_TTL).build(),
            failed: moka::sync::Cache::builder().max_capacity(LIST_ENTRIES).time_to_live(LIST_FAILED_TTL).build(),
        }
    }

    /// A view for every one of `uris`: kept, read now, or unread.
    pub async fn views(&self, req: &Requester, uris: &[String]) -> HashMap<String, Value> {
        let mut out: HashMap<String, Value> = HashMap::new();
        let mut fetch: Vec<String> = Vec::new();
        for uri in uris {
            if out.contains_key(uri) || fetch.contains(uri) {
                continue;
            }
            if let Some(view) = self.read.get(uri) {
                out.insert(uri.clone(), view);
            } else if self.failed.contains_key(uri) || fetch.len() >= LIST_FETCHES || list_parts(uri).is_none() {
                out.insert(uri.clone(), unread_list(uri));
            } else {
                fetch.push(uri.clone());
            }
        }
        let deadline = tokio::time::Instant::now() + LIST_ROUND;
        let source = Arc::clone(&self.source);
        let mut reads = futures::stream::iter(fetch.clone())
            .map(|uri| {
                let source = Arc::clone(&source);
                let req = req.clone();
                async move {
                    let view = source.fetch(&req, &uri).await;
                    (uri, view)
                }
            })
            .buffer_unordered(LIST_CONCURRENCY);
        while let Ok(Some((uri, view))) = tokio::time::timeout_at(deadline, reads.next()).await {
            match view {
                Some(view) => {
                    self.read.insert(uri.clone(), view.clone());
                    out.insert(uri, view);
                }
                None => self.failed.insert(uri, ()),
            }
        }
        // Reads still running at the deadline: given unread this time.
        for uri in fetch {
            out.entry(uri.clone()).or_insert_with(|| unread_list(&uri));
        }
        out
    }
}

/// Handler state.
#[derive(Clone)]
pub struct BlocksState {
    pub app: AppState,
    pub lists: ListViews,
}

/// The route, merged into the app by `serve`.
pub fn router(state: BlocksState) -> Router {
    Router::new()
        .route(&crate::admin::usage::path("blocks", BLOCKS_CHECK), post(check))
        .with_state(state)
}

/// The input's `others`: 1 to 100 DIDs, once each, in order.
fn others_of(body: &[u8]) -> Result<Vec<String>, XrpcError> {
    let v: Value = serde_json::from_slice(body).map_err(|_| XrpcError::invalid("Error: the input must be a JSON object"))?;
    let list = v.get("others").and_then(Value::as_array).ok_or_else(|| XrpcError::invalid("Error: others is required"))?;
    if list.is_empty() || list.len() > MAX_OTHERS {
        return Err(XrpcError::invalid(format!("Error: others must have between 1 and {MAX_OTHERS} items")));
    }
    let mut out: Vec<String> = Vec::with_capacity(list.len());
    for entry in list {
        let did = entry.as_str().filter(|d| proto_blue::syntax::Did::is_valid(d)).ok_or_else(|| XrpcError::invalid("Error: others must be DIDs"))?;
        if !out.iter().any(|d| d == did) {
            out.push(did.to_string());
        }
    }
    Ok(out)
}

/// The caller's own direct blocks of `others`: each with its record URI,
/// the oldest first.
async fn own_blocks(pool: &PgPool, me: &str, others: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT DISTINCT ON (s.did) s.did, at_uri(t.author, 5::smallint, t.rkey) FROM blocks t \
         JOIN dids a ON a.id = t.author JOIN dids s ON s.id = t.subject \
         WHERE a.did = $1 AND s.did = ANY($2) ORDER BY s.did, t.created_at, t.rkey",
    )
    .bind(me)
    .bind(others)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// One result. `checked` is Farsight's word on the pair, `None` when
/// Farsight is not configured or the account is the caller.
fn result(did: &str, me: &str, checked: Option<&Checked>, own: Option<&String>, views: &HashMap<String, Value>) -> Value {
    let lists = |uris: &[String]| -> Vec<Value> { uris.iter().map(|u| views.get(u).cloned().unwrap_or_else(|| unread_list(u))).collect() };
    let (pair, partial): (Option<&FullPair>, bool) = match checked {
        Some(Checked::Answered(p)) => (Some(p), p.flagged),
        Some(Checked::Unknown) => (None, true),
        None => (None, did != me),
    };
    let mut r = Map::new();
    r.insert("did".into(), json!(did));
    let mut blocking = Map::new();
    if let Some(uri) = own {
        blocking.insert("direct".into(), json!(uri));
    }
    if let Some(p) = pair.filter(|p| !p.blocking.lists.is_empty()) {
        blocking.insert("lists".into(), Value::Array(lists(&p.blocking.lists)));
    }
    if !blocking.is_empty() {
        r.insert("blocking".into(), Value::Object(blocking));
    }
    if let Some(p) = pair.filter(|p| p.blocked_by.is_block()) {
        let mut by = Map::new();
        by.insert("direct".into(), json!(p.blocked_by.direct));
        if !p.blocked_by.lists.is_empty() {
            by.insert("lists".into(), Value::Array(lists(&p.blocked_by.lists)));
        }
        r.insert("blockedBy".into(), Value::Object(by));
    }
    if partial {
        r.insert("partial".into(), json!(true));
    }
    Value::Object(r)
}

pub async fn check(State(s): State<BlocksState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, body: Bytes) -> Result<Response, XrpcError> {
    let caller = prepare_private(&s.app, &headers, peer, BLOCKS_CHECK).await?;
    let others = others_of(&body)?;
    let me = caller.did.as_str();
    let checks = s.app.hydrator.farsight().map(|f| f.checks().clone());
    let farsight = async {
        match &checks {
            Some(c) => c.check(me, &others).await,
            None => HashMap::new(),
        }
    };
    let (farsight, own) = futures::join!(farsight, own_blocks(s.app.hydrator.pool(), me, &others));
    let own = own?;
    let mut uris: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for checked in farsight.values() {
        if let Checked::Answered(p) = checked {
            for uri in p.blocking.lists.iter().chain(&p.blocked_by.lists) {
                if seen.insert(uri.as_str()) {
                    uris.push(uri.clone());
                }
            }
        }
    }
    // The lists' owners learn only that someone reads their list; their
    // PDSes are reached as a viewer-private fetch.
    let req = Requester::of(Some(me), request_ip(&s.app, &headers, peer)).viewer_private(me);
    let views = s.lists.views(&req, &uris).await;
    let results: Vec<Value> = others.iter().map(|d| result(d, me, farsight.get(d), own.get(d), &views)).collect();
    for r in &results {
        let state = if r.get("partial").is_some() { "partial" } else { "whole" };
        metrics::counter!(METRIC_RESULTS, "state" => state).increment(1);
    }
    Ok(([(header::CACHE_CONTROL, HeaderValue::from_static(CACHE_CONTROL))], Json(json!({"results": results}))).into_response())
}

#[cfg(test)]
mod tests;
