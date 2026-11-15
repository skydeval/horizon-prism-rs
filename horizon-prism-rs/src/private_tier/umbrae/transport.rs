//! `umbrae_sync::Transport` over Prism's guarded client.
//!
//! - The client is the internal intent's, built never to follow a
//!   redirect: a credential-use signature can be replayed to its audience
//!   until the credential expires, so a request is never sent to another
//!   host. A 3xx is returned as the answer.
//! - `request_raw`, so the response's headers come back (MAC checks read
//!   them), lowercased. A JSON body gets `Content-Type: application/json`.
//!   Header values are marked sensitive.
//! - Caps: `umbrae.repo_max_bytes` for `getRepo`, 16 MiB for op logs and
//!   writer listings, the caller's cap for blobs, 256 KiB otherwise.
//!   Timeout 30 s.

use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue, Method};
use futures::future::BoxFuture;
use umbrae_sync::{Request, Response, TransportError};

use crate::net::client::{BodyCap, NetClient, NetError, RequestOptions};

/// The cap of an op log or writer listing page.
pub(crate) const LOG_CAP: usize = 16 * 1024 * 1024;
/// The cap of any other answer.
pub(crate) const SMALL_CAP: usize = 256 * 1024;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);

/// Sends one request with a body cap. Object-safe, so tests can stand in
/// a fake host.
pub(crate) trait Net: Send + Sync {
    fn send(&self, req: Request, cap: usize) -> BoxFuture<'_, Result<Response, TransportError>>;
}

/// The transport the sync crate is given. Cheap to clone.
#[derive(Clone)]
pub(crate) struct Wire {
    net: Arc<dyn Net>,
    repo_max: usize,
}

impl Wire {
    pub(crate) fn new(net: Arc<dyn Net>, repo_max: usize) -> Self {
        Self { net, repo_max }
    }

    /// The cap of a request by method.
    pub(crate) fn cap(&self, nsid: &str) -> usize {
        match nsid {
            "com.atproto.space.getRepo" => self.repo_max,
            "com.atproto.space.listRepoOps" | "com.atproto.space.listWriters" => LOG_CAP,
            _ => SMALL_CAP,
        }
    }

    /// A request with its own cap (a blob).
    pub(crate) async fn send_capped(&self, req: Request, cap: usize) -> Result<Response, TransportError> {
        self.net.send(req, cap).await
    }
}

impl umbrae_sync::Transport for Wire {
    async fn send(&self, req: Request) -> Result<Response, TransportError> {
        let cap = self.cap(req.nsid);
        self.net.send(req, cap).await
    }
}

/// [`Net`] over a [`NetClient`] that follows no redirect.
pub(crate) struct HttpNet {
    pub(crate) client: NetClient,
}

/// The URL of `req`, its query encoded.
pub(crate) fn url_of(req: &Request) -> String {
    let mut url = req.url();
    if !req.query.is_empty() {
        let q: String = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(req.query.iter().map(|(k, v)| (*k, v.as_str()))).finish();
        url.push('?');
        url.push_str(&q);
    }
    url
}

/// A transport error for a client failure.
pub(crate) fn error_of(e: &NetError) -> TransportError {
    match e {
        NetError::BodyTooLarge { .. } => TransportError::TooLarge,
        NetError::Timeout => TransportError::Timeout,
        NetError::BlockedAddress { .. } | NetError::SchemeNotAllowed { .. } | NetError::InvalidUrl { .. } => TransportError::Refused,
        NetError::Connect(_) => TransportError::Unreachable,
        _ => TransportError::Other,
    }
}

impl HttpNet {
    async fn call(&self, req: Request, cap: usize) -> Result<Response, TransportError> {
        let url = url_of(&req);
        let mut options = RequestOptions::new(BodyCap(cap)).timeout(TIMEOUT);
        for (name, value) in &req.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| TransportError::Other)?;
            let mut value = HeaderValue::from_str(value).map_err(|_| TransportError::Other)?;
            value.set_sensitive(true);
            options = options.header(name, value);
        }
        let body = match &req.body {
            Some(b) => {
                options = options.header(HeaderName::from_static("content-type"), HeaderValue::from_static("application/json"));
                Some(serde_json::to_vec(b).map_err(|_| TransportError::Other)?)
            }
            None => None,
        };
        let method = match req.method {
            umbrae_sync::Method::Get => Method::GET,
            umbrae_sync::Method::Post => Method::POST,
        };
        let (response, headers) = self.client.request_raw(method, &url, body, &options).await.map_err(|e| error_of(&e))?;
        let headers = headers
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str().to_ascii_lowercase(), v.to_string())))
            .collect();
        Ok(Response { status: response.status.as_u16(), headers, body: response.body })
    }
}

impl Net for HttpNet {
    fn send(&self, req: Request, cap: usize) -> BoxFuture<'_, Result<Response, TransportError>> {
        Box::pin(self.call(req, cap))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::RawQuery;
    use axum::http::HeaderMap;
    use axum::response::IntoResponse;
    use axum::routing::{get, post};

    use super::*;

    fn request(base: &str, nsid: &'static str) -> Request {
        Request {
            method: umbrae_sync::Method::Get,
            base: base.to_string(),
            nsid,
            query: vec![("space", "at://did:plc:a/space/tools.umbrae.space/3k a".to_string())],
            headers: vec![("Signature-Input", "sig=()".to_string())],
            body: None,
        }
    }

    /// T-1: the request's URL, query and headers reach the host; headers
    /// come back lowercased; a redirect is the answer and is not followed;
    /// caps and timeouts map to transport errors.
    #[tokio::test]
    async fn requests_map_and_redirects_are_not_followed() {
        static ELSEWHERE: AtomicUsize = AtomicUsize::new(0);
        let other = crate::test_support::serve_fake(Router::new().route(
            "/xrpc/com.atproto.space.listWriters",
            get(|| async {
                ELSEWHERE.fetch_add(1, Ordering::SeqCst);
                "{}"
            }),
        ))
        .await;
        let target = format!("{other}/xrpc/com.atproto.space.listWriters");
        let base = crate::test_support::serve_fake(
            Router::new()
                .route(
                    "/xrpc/com.atproto.space.getRecord",
                    get(|RawQuery(q): RawQuery, h: HeaderMap| async move {
                        let sig = h.get("signature-input").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
                        ([("X-Echo-Query", q.unwrap_or_default()), ("X-Echo-Sig", sig)], "{}")
                    }),
                )
                .route("/xrpc/com.atproto.space.listWriters", get(move || async move { axum::response::Redirect::temporary(&target).into_response() }))
                .route("/xrpc/com.atproto.space.getRepo", get(|| async { vec![0u8; 4096] }))
                .route(
                    "/xrpc/com.atproto.space.authorizeSpaceSync",
                    post(|h: HeaderMap, body: String| async move {
                        let ct = h.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
                        ([("X-Echo-Type", ct)], body)
                    }),
                ),
        )
        .await;
        let wire = Wire::new(Arc::new(HttpNet { client: NetClient::loopback_without_redirects_for_tests() }), 1024);
        use umbrae_sync::Transport as _;
        let got = wire.send(request(&base, "com.atproto.space.getRecord")).await.expect("answer");
        assert_eq!(got.status, 200);
        assert_eq!(got.header("x-echo-query"), Some("space=at%3A%2F%2Fdid%3Aplc%3Aa%2Fspace%2Ftools.umbrae.space%2F3k+a"));
        assert_eq!(got.header("x-echo-sig"), Some("sig=()"));
        assert!(got.headers.iter().all(|(k, _)| *k == k.to_ascii_lowercase()));
        let redirected = wire.send(request(&base, "com.atproto.space.listWriters")).await.expect("answer");
        assert_eq!(redirected.status, 307, "the redirect is the answer");
        assert_eq!(ELSEWHERE.load(Ordering::SeqCst), 0, "the other host was never asked");
        assert_eq!(wire.send(request(&base, "com.atproto.space.getRepo")).await, Err(TransportError::TooLarge), "over repo_max_bytes");
        let mut post_req = request(&base, "com.atproto.space.authorizeSpaceSync");
        post_req.method = umbrae_sync::Method::Post;
        post_req.body = Some(serde_json::json!({"space": "x"}));
        let posted = wire.send(post_req).await.expect("answer");
        assert_eq!(posted.header("x-echo-type"), Some("application/json"));
        assert_eq!(posted.body, br#"{"space":"x"}"#);
        assert_eq!(wire.cap("com.atproto.space.listRepoOps"), LOG_CAP);
        assert_eq!(wire.cap("com.atproto.space.getBlob"), SMALL_CAP);
        assert_eq!(error_of(&NetError::Timeout), TransportError::Timeout);
        assert_eq!(error_of(&NetError::BlockedAddress { host: "x".into() }), TransportError::Refused);
        assert_eq!(error_of(&NetError::Encode("x".into())), TransportError::Other);
    }
}
