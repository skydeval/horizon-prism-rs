//! Whether a list still stands on Bluesky's AppView.
//!
//! Bluesky's moderators can take a block list down. Its record stays on the
//! owner's PDS and Farsight still names it, but the AppView no longer
//! enforces it. A list the AppView no longer shows (taken down or deleted)
//! blocks no one, here as there.
//!
//! The AppView is asked `app.bsky.graph.getList?list=<uri>&limit=1`, with no
//! authentication, at the base URL of the `bluesky` network:
//! - `200`: the list stands;
//! - `400` with `NotFound`, or the message "List not found": it is gone;
//! - anything else (a timeout, a `5xx`, a `429`, a transport error): not
//!   known.
//!
//! Farsight may flag a list itself: a URI in a `checkBlocks` relation's
//! `takenDown` is gone exactly as a `getList` answer would say, and is not
//! asked about.
//!
//! Standing and gone answers are kept for ten minutes; an unknown one is
//! never kept. Only a gone answer removes a list, so a caller that fails
//! closed keeps every list not shown gone. Each call has about 1.5 s; a
//! request asks about each distinct list once (calls for the same list in
//! flight at once are shared), at most [`MAX_ASKED`] lists, with at most
//! [`MAX_IN_FLIGHT`] calls out at once across requests. With no AppView
//! configured nothing is asked and every list is unknown.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use futures::future::join_all;
use serde_json::Value;
use tokio::sync::{OnceCell, Semaphore};

use super::memory::PLACEHOLDER_LIST;
use crate::appview_clients::AppViewClient;
use crate::hydration::lists::NSID_LIST;

/// The rule's switch: a list the AppView no longer shows blocks no one.
/// Off, nothing is asked and every list stays, at every site at once
/// (`blocks.check`, the private tier, the ordinary and second readers, the
/// fallback and the memory), and for both sources of a gone answer
/// (`getList`, and Farsight's `takenDown`), since each asks only
/// [`removes`].
pub const GONE_LISTS_BLOCK_NO_ONE: bool = true;

/// The one decision point: whether what is known of a list takes it out
/// of every block. Only a gone answer does, and only with the switch on.
/// Any other source of "gone" (such as a flag of Farsight's own) belongs
/// here too.
#[must_use]
pub fn removes(standing: Standing) -> bool {
    GONE_LISTS_BLOCK_NO_ONE && standing == Standing::Gone
}

/// One call's time limit.
pub const CALL_TIMEOUT: Duration = Duration::from_millis(1500);
/// How long a standing or gone answer is reused.
pub const CACHE_TTL: Duration = Duration::from_secs(600);
/// Lists one request asks about at most; the rest are unknown.
pub const MAX_ASKED: usize = 25;
/// Calls out at once, across requests; past it a list is unknown.
pub const MAX_IN_FLIGHT: usize = 16;
/// Lists held in the cache at most.
const CACHE_ENTRIES: u64 = 100_000;
/// The method asked.
const GET_LIST: &str = "app.bsky.graph.getList";

/// `list_standing_calls_total{outcome}`: `getList` calls by what they
/// said (`standing`, `gone`, `unknown`), and lists not asked because too
/// many calls were out (`busy`).
pub const METRIC_CALLS: &str = "list_standing_calls_total";

/// What the AppView says about one list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The AppView shows it.
    Standing,
    /// Taken down or deleted: it blocks no one.
    Gone,
    /// No answer.
    Unknown,
}

impl Standing {
    fn label(self) -> &'static str {
        match self {
            Self::Standing => "standing",
            Self::Gone => "gone",
            Self::Unknown => "unknown",
        }
    }
}

/// Read one `getList` answer.
#[must_use]
pub fn classify(status: u16, body: &[u8]) -> Standing {
    match status {
        200 => Standing::Standing,
        400 => {
            let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let error = v.get("error").and_then(Value::as_str);
            let message = v.get("message").and_then(Value::as_str).unwrap_or_default();
            if error == Some("NotFound") || message.contains("List not found") {
                Standing::Gone
            } else {
                Standing::Unknown
            }
        }
        _ => Standing::Unknown,
    }
}

/// Whether `uri` is a list the AppView can be asked about: the at-uri of an
/// `app.bsky.graph.list` record, and not the memory's placeholder.
fn askable(uri: &str) -> bool {
    if uri == PLACEHOLDER_LIST {
        return false;
    }
    let Some(rest) = uri.strip_prefix("at://") else {
        return false;
    };
    let mut parts = rest.split('/');
    matches!(
        (parts.next(), parts.next(), parts.next(), parts.next()),
        (Some(owner), Some(NSID_LIST), Some(rkey), None) if owner.starts_with("did:") && !rkey.is_empty()
    )
}

struct Inner {
    client: OnceLock<AppViewClient>,
    /// `true` standing, `false` gone.
    cache: moka::sync::Cache<String, bool>,
    /// Calls in flight, by list: a second asker waits on the first.
    flights: Mutex<HashMap<String, Arc<OnceCell<Standing>>>>,
    slots: Semaphore,
    timeout: Duration,
}

/// The list-standing check. Cheap to clone; clones share the cache.
#[derive(Clone)]
pub struct ListStanding {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ListStanding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListStanding").finish_non_exhaustive()
    }
}

impl Default for ListStanding {
    fn default() -> Self {
        Self::with_timeout(CALL_TIMEOUT)
    }
}

impl ListStanding {
    /// A check with no AppView yet: every list is unknown until
    /// [`Self::enable`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// [`Self::new`] with another call time limit (tests).
    #[must_use]
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            inner: Arc::new(Inner {
                client: OnceLock::new(),
                cache: moka::sync::Cache::builder().max_capacity(CACHE_ENTRIES).time_to_live(CACHE_TTL).build(),
                flights: Mutex::new(HashMap::new()),
                slots: Semaphore::new(MAX_IN_FLIGHT),
                timeout,
            }),
        }
    }

    /// Ask `client` (an unauthenticated client for Bluesky's AppView) from
    /// now on. Called at most once, at startup.
    pub fn enable(&self, client: AppViewClient) {
        let _ = self.inner.client.set(client);
    }

    /// Whether the cache holds `uri` as gone, so that it blocks no one
    /// ([`removes`]). Never asks.
    #[must_use]
    pub fn known_gone(&self, uri: &str) -> bool {
        removes(self.cached(uri))
    }

    /// What the cache holds of `uri`.
    fn cached(&self, uri: &str) -> Standing {
        match self.inner.cache.get(uri) {
            Some(true) => Standing::Standing,
            Some(false) => Standing::Gone,
            None => Standing::Unknown,
        }
    }

    /// Of `uris`, the lists that block no one ([`removes`]): those the
    /// AppView shows gone. Every other list, standing or unknown, is not in
    /// the answer.
    pub async fn gone(&self, uris: &[String]) -> HashSet<String> {
        self.gone_within(uris, self.inner.timeout).await
    }

    /// [`Self::gone`] with each call held to `limit` at most (and to the
    /// call time limit). With no time left only the cache answers.
    pub async fn gone_within(&self, uris: &[String], limit: Duration) -> HashSet<String> {
        self.gone_flagged_within(uris, &HashSet::new(), limit).await
    }

    /// [`Self::gone_within`], with `flagged` the lists Farsight marked
    /// `takenDown`: each is gone, as a `getList` answer would say, and is
    /// not asked about.
    pub async fn gone_flagged_within(&self, uris: &[String], flagged: &HashSet<String>, limit: Duration) -> HashSet<String> {
        let mut gone: HashSet<String> = HashSet::new();
        if !GONE_LISTS_BLOCK_NO_ONE {
            return gone;
        }
        let mut ask: Vec<&str> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for uri in uris {
            if !seen.insert(uri.as_str()) {
                continue;
            }
            let known = if flagged.contains(uri) { Standing::Gone } else { self.cached(uri) };
            match known {
                Standing::Unknown if askable(uri) => ask.push(uri),
                known if removes(known) => {
                    gone.insert(uri.clone());
                }
                _ => {}
            }
        }
        let timeout = limit.min(self.inner.timeout);
        if ask.is_empty() || timeout.is_zero() || self.inner.client.get().is_none() {
            return gone;
        }
        ask.truncate(MAX_ASKED);
        let answers = join_all(ask.into_iter().map(|uri| async move { (uri, self.ask(uri, timeout).await) })).await;
        gone.extend(answers.into_iter().filter(|(_, s)| removes(*s)).map(|(uri, _)| uri.to_string()));
        gone
    }

    /// What the AppView says of `uri`, sharing a call already in flight.
    pub async fn ask(&self, uri: &str, timeout: Duration) -> Standing {
        let known = self.cached(uri);
        if known != Standing::Unknown {
            return known;
        }
        let flight = {
            let mut flights = self.inner.flights.lock().unwrap_or_else(PoisonError::into_inner);
            Arc::clone(flights.entry(uri.to_string()).or_default())
        };
        let standing = *flight.get_or_init(|| self.call(uri, timeout)).await;
        let mut flights = self.inner.flights.lock().unwrap_or_else(PoisonError::into_inner);
        if flights.get(uri).is_some_and(|f| Arc::ptr_eq(f, &flight)) {
            flights.remove(uri);
        }
        standing
    }

    /// One `getList` call; a standing or gone answer is kept.
    async fn call(&self, uri: &str, timeout: Duration) -> Standing {
        let Some(client) = self.inner.client.get() else {
            return Standing::Unknown;
        };
        if !askable(uri) {
            return Standing::Unknown;
        }
        let Ok(_slot) = self.inner.slots.try_acquire() else {
            metrics::counter!(METRIC_CALLS, "outcome" => "busy").increment(1);
            return Standing::Unknown;
        };
        let params = [("list", uri.to_string()), ("limit", "1".to_string())];
        let standing = match client.query_within(GET_LIST, &params, timeout).await {
            Ok(response) => classify(response.status.as_u16(), &response.body),
            Err(_) => Standing::Unknown,
        };
        metrics::counter!(METRIC_CALLS, "outcome" => standing.label()).increment(1);
        match standing {
            Standing::Standing => self.inner.cache.insert(uri.to_string(), true),
            Standing::Gone => self.inner.cache.insert(uri.to_string(), false),
            Standing::Unknown => {}
        }
        standing
    }
}

#[cfg(any(test, feature = "testing"))]
pub(crate) mod testing {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::{RawQuery, State};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use serde_json::json;

    use super::*;
    use crate::appview_clients::AppViewAuth;
    use crate::net::NetClient;
    use crate::test_support::serve_fake;

    pub(crate) const GONE: &str = "at://did:plc:gggggggggggggggggggggggg/app.bsky.graph.list/3lkwnnbgp5f2w";

    /// A fake AppView answering `getList`.
    #[derive(Default)]
    pub(crate) struct FakeLists {
        /// Lists answered `400 NotFound`.
        pub gone: Mutex<HashSet<String>>,
        /// Lists answered `400 InvalidRequest` "List not found".
        pub gone_by_message: Mutex<HashSet<String>>,
        /// A status other than 200 for every other list.
        pub status: Mutex<u16>,
        pub delay_ms: Mutex<u64>,
        pub asked: Mutex<Vec<String>>,
        pub calls: AtomicUsize,
    }

    async fn get_list(State(fake): State<Arc<FakeLists>>, RawQuery(q): RawQuery) -> axum::response::Response {
        fake.calls.fetch_add(1, Ordering::SeqCst);
        let query = q.unwrap_or_default();
        let param = |name: &str| url::form_urlencoded::parse(query.as_bytes()).find(|(k, _)| k == name).map(|(_, v)| v.into_owned()).unwrap_or_default();
        let list = param("list");
        assert_eq!(param("limit"), "1");
        fake.asked.lock().expect("asked").push(list.clone());
        let delay = *fake.delay_ms.lock().expect("delay");
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if fake.gone.lock().expect("gone").contains(&list) {
            return (StatusCode::BAD_REQUEST, axum::Json(json!({"error": "NotFound", "message": "List not found"}))).into_response();
        }
        if fake.gone_by_message.lock().expect("gone").contains(&list) {
            return (StatusCode::BAD_REQUEST, axum::Json(json!({"error": "InvalidRequest", "message": "List not found"}))).into_response();
        }
        let status = *fake.status.lock().expect("status");
        if status != 0 && status != 200 {
            return (StatusCode::from_u16(status).expect("status"), axum::Json(json!({"error": "InternalServerError"}))).into_response();
        }
        axum::Json(json!({"list": {"uri": list}, "items": []})).into_response()
    }

    /// An unauthenticated client over a fresh fake AppView.
    pub(crate) async fn fake_appview() -> (AppViewClient, Arc<FakeLists>) {
        let fake = Arc::new(FakeLists::default());
        let base = serve_fake(Router::new().route("/xrpc/app.bsky.graph.getList", get(get_list)).with_state(Arc::clone(&fake))).await;
        (AppViewClient::new("bluesky", &base, AppViewAuth::Unauth, NetClient::loopback_for_tests()), fake)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use serde_json::json;

    use super::*;
    use super::testing::*;

    const UP: &str = "at://did:plc:llllllllllllllllllllllll/app.bsky.graph.list/2";

    async fn standing() -> (ListStanding, Arc<FakeLists>) {
        let (client, fake) = fake_appview().await;
        let s = ListStanding::with_timeout(Duration::from_millis(300));
        s.enable(client);
        (s, fake)
    }

    fn uris(list: &[&str]) -> Vec<String> {
        list.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn answers_are_classified() {
        let body = |v: Value| serde_json::to_vec(&v).expect("json");
        assert_eq!(classify(200, b"{}"), Standing::Standing);
        assert_eq!(classify(400, &body(json!({"error": "NotFound"}))), Standing::Gone);
        assert_eq!(classify(400, &body(json!({"error": "InvalidRequest", "message": "List not found"}))), Standing::Gone);
        assert_eq!(classify(400, &body(json!({"error": "InvalidRequest", "message": "bad uri"}))), Standing::Unknown);
        for status in [404, 429, 500, 502, 503] {
            assert_eq!(classify(status, &body(json!({"error": "NotFound"}))), Standing::Unknown, "{status}");
        }
        assert!(removes(Standing::Gone) && !removes(Standing::Unknown) && !removes(Standing::Standing));
        // Only a gone answer takes a list out, and only with the switch on.
        assert_eq!(removes(Standing::Gone), GONE_LISTS_BLOCK_NO_ONE);
        assert!(!removes(Standing::Unknown) && !removes(Standing::Standing));
        assert!(askable(GONE) && !askable(PLACEHOLDER_LIST));
        assert!(!askable("at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.graph.listblock/3k"));
        assert!(!askable("https://example.com/list") && !askable("at://did:plc:a/app.bsky.graph.list/"));
    }

    /// A gone list is named, a standing one is not; both are kept, and a
    /// list given twice is asked once.
    #[tokio::test]
    async fn gone_and_standing_are_kept_for_a_while() {
        let (s, fake) = standing().await;
        let by_message = "at://did:plc:mmmmmmmmmmmmmmmmmmmmmmmm/app.bsky.graph.list/9";
        fake.gone.lock().expect("gone").insert(GONE.to_string());
        fake.gone_by_message.lock().expect("gone").insert(by_message.to_string());
        let got = s.gone(&uris(&[GONE, UP, GONE, by_message])).await;
        assert_eq!(got, uris(&[GONE, by_message]).into_iter().collect());
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3, "each distinct list once");
        assert!(s.known_gone(GONE) && !s.known_gone(UP));
        assert_eq!(s.gone(&uris(&[GONE, UP])).await, uris(&[GONE]).into_iter().collect());
        assert_eq!(fake.calls.load(Ordering::SeqCst), 3, "from the cache");
    }

    /// No answer is unknown and never kept; what is not a list, and the
    /// memory's placeholder, are never asked; with no AppView nothing is.
    #[tokio::test]
    async fn unknown_is_never_kept_and_only_lists_are_asked() {
        let (s, fake) = standing().await;
        *fake.status.lock().expect("status") = 503;
        assert!(s.gone(&uris(&[UP])).await.is_empty());
        assert!(s.gone(&uris(&[UP])).await.is_empty());
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2, "an unknown answer is asked again");
        *fake.status.lock().expect("status") = 0;
        fake.gone.lock().expect("gone").insert(GONE.to_string());
        *fake.delay_ms.lock().expect("delay") = 600;
        assert!(s.gone(&uris(&[GONE])).await.is_empty(), "a timeout is unknown");
        assert!(!s.known_gone(GONE));
        *fake.delay_ms.lock().expect("delay") = 0;
        let listblock = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/app.bsky.graph.listblock/3k".to_string();
        let calls = fake.calls.load(Ordering::SeqCst);
        assert!(s.gone(&[listblock, PLACEHOLDER_LIST.to_string()]).await.is_empty());
        assert!(s.gone_within(&uris(&[GONE]), Duration::ZERO).await.is_empty(), "no time left: the cache only");
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls);
        assert_eq!(s.gone(&uris(&[GONE])).await.len(), 1);

        let off = ListStanding::new();
        assert!(off.gone(&uris(&[GONE])).await.is_empty());
    }

    /// A list Farsight flags is gone with no call; the rest are asked.
    #[tokio::test]
    async fn a_flagged_list_is_gone_without_a_call() {
        let (s, fake) = standing().await;
        let flagged: HashSet<String> = uris(&[GONE]).into_iter().collect();
        let got = s.gone_flagged_within(&uris(&[GONE, UP]), &flagged, CALL_TIMEOUT).await;
        assert_eq!(got, flagged);
        assert_eq!(*fake.asked.lock().expect("asked"), [UP]);
        // Flagged with no AppView configured: still gone.
        assert_eq!(ListStanding::new().gone_flagged_within(&uris(&[GONE]), &flagged, CALL_TIMEOUT).await, flagged);
    }

    /// Two askers of one list at once share one call.
    #[tokio::test]
    async fn concurrent_asks_share_a_call() {
        let (s, fake) = standing().await;
        fake.gone.lock().expect("gone").insert(GONE.to_string());
        *fake.delay_ms.lock().expect("delay") = 100;
        let one = uris(&[GONE]);
        let (a, b) = futures::join!(s.gone(&one), s.gone(&one));
        assert_eq!((a.len(), b.len()), (1, 1));
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    }
}
