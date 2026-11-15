//! Calls to a moderation service's own origin: the `#atproto_labeler`
//! endpoint of its DID document, scheme, host and port only, each call
//! carrying a fresh service token for the method. The token's header is
//! marked sensitive and never logged.

use std::time::Duration;

use async_trait::async_trait;
use axum::http::{HeaderName, HeaderValue};

use crate::kryphocron_glue::ServiceKey;
use crate::net::client::{BodyCap, NetClient, NetError, RequestOptions};

/// The base URL (`https://{host}{port}`) of a labeler's `endpoint`, with
/// the label stream's rules: `https` and a host, nothing else of the URL.
///
/// # Errors
///
/// Why the endpoint cannot be used: `no_endpoint`, `endpoint` or
/// `not_https`.
pub fn origin(endpoint: Option<&str>) -> Result<String, &'static str> {
    let endpoint = endpoint.ok_or("no_endpoint")?;
    let url = url::Url::parse(endpoint).map_err(|_| "endpoint")?;
    if url.scheme() != "https" {
        return Err("not_https");
    }
    let host = url.host_str().filter(|h| !h.is_empty()).ok_or("endpoint")?;
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    Ok(format!("https://{host}{port}"))
}

/// The path prefix of cairn's direct surface, where its Umbrae and
/// hidden-post methods are served (never under `/xrpc/` alone). The one
/// place the prefix is written.
pub const DIRECT_PREFIX: &str = "/direct";

/// The base of cairn's flat direct surface at `origin`:
/// `https://<host>/direct`, so a call's URL is `…/direct/xrpc/<nsid>`.
#[must_use]
pub fn direct_base(origin: &str) -> String {
    format!("{origin}{DIRECT_PREFIX}")
}

/// The base of one cairn labeler's direct surface at `origin`, by cairn's
/// numeric labeler id: `…/direct/l/<id>`, so a call's URL is
/// `…/direct/l/<id>/xrpc/<nsid>`.
#[must_use]
pub fn labeler_base(origin: &str, id: i64) -> String {
    format!("{origin}{DIRECT_PREFIX}/l/{id}")
}

/// One call.
#[derive(Debug, Clone)]
pub struct Call {
    /// `true` for a `POST` with a JSON body.
    pub post: bool,
    pub url: String,
    /// The service token, without `Bearer `.
    pub token: String,
    pub body: Option<Vec<u8>>,
    pub timeout: Duration,
    pub cap: usize,
}

impl Call {
    /// A `GET` of `method` at `base` with `query`, its token minted now for
    /// `aud`.
    #[must_use]
    pub fn get(key: &ServiceKey, aud: &str, base: &str, method: &str, query: &[(&str, &str)], timeout: Duration, cap: usize) -> Self {
        let mut url = format!("{base}/xrpc/{method}");
        if !query.is_empty() {
            let q: String = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(query).finish();
            url.push('?');
            url.push_str(&q);
        }
        Self { post: false, url, token: mint(key, aud, method), body: None, timeout, cap }
    }

    /// A `POST` of `method` at `base` with a JSON `body`, its token minted
    /// now for `aud`.
    #[must_use]
    pub fn post(key: &ServiceKey, aud: &str, base: &str, method: &str, body: &serde_json::Value, timeout: Duration, cap: usize) -> Self {
        Self {
            post: true,
            url: format!("{base}/xrpc/{method}"),
            token: mint(key, aud, method),
            body: Some(serde_json::to_vec(body).unwrap_or_default()),
            timeout,
            cap,
        }
    }
}

fn mint(key: &ServiceKey, aud: &str, method: &str) -> String {
    crate::appview_clients::jwt::mint(key, aud, method, chrono::Utc::now().timestamp())
}

/// A call's answer: its status and body, whatever the status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub status: u16,
    pub body: Vec<u8>,
}

/// A call that got no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// The body was over the call's cap.
    TooLarge,
    Timeout,
    /// Anything else, in words (never the request).
    Failed(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge => f.write_str("the answer was too large"),
            Self::Timeout => f.write_str("timed out"),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

/// How calls are made: [`NetClient`], or a stub in tests.
#[async_trait]
pub trait Calls: Send + Sync {
    async fn call(&self, call: Call) -> Result<Answer, CallError>;
}

#[async_trait]
impl Calls for NetClient {
    async fn call(&self, call: Call) -> Result<Answer, CallError> {
        let mut value = HeaderValue::from_str(&format!("Bearer {}", call.token)).map_err(|e| CallError::Failed(e.to_string()))?;
        value.set_sensitive(true);
        let options = RequestOptions::new(BodyCap(call.cap)).timeout(call.timeout).header(HeaderName::from_static("authorization"), value);
        let answer = if call.post {
            let body: serde_json::Value = call.body.as_deref().and_then(|b| serde_json::from_slice(b).ok()).unwrap_or_default();
            self.post_json(&call.url, &body, &options).await
        } else {
            self.get(&call.url, &options).await
        };
        match answer {
            Ok(r) => Ok(Answer { status: r.status.as_u16(), body: r.body }),
            Err(NetError::BodyTooLarge { .. }) => Err(CallError::TooLarge),
            Err(NetError::Timeout) => Err(CallError::Timeout),
            Err(e) => Err(CallError::Failed(e.to_string())),
        }
    }
}

/// An XRPC error answer's `error` and `message`, when the body is one.
#[must_use]
pub fn xrpc_error(body: &[u8]) -> (Option<String>, Option<String>) {
    let v: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let text = |k: &str| v.get(k).and_then(serde_json::Value::as_str).map(str::to_string);
    (text("error"), text("message"))
}

#[cfg(test)]
pub mod testing {
    //! A stub service: answers queued per method, every call recorded with
    //! its token's claims.

    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    use super::*;

    /// One recorded call.
    #[derive(Debug, Clone)]
    pub struct Seen {
        pub post: bool,
        pub url: String,
        pub claims: serde_json::Value,
        pub body: Option<serde_json::Value>,
    }

    /// Answers for a method: a queue, then the last one again.
    #[derive(Default)]
    pub struct Stub {
        answers: Mutex<HashMap<String, VecDeque<Result<Answer, CallError>>>>,
        last: Mutex<HashMap<String, Result<Answer, CallError>>>,
        pub seen: Mutex<Vec<Seen>>,
    }

    /// A JSON answer.
    pub fn json(status: u16, body: &serde_json::Value) -> Result<Answer, CallError> {
        Ok(Answer { status, body: body.to_string().into_bytes() })
    }

    /// An XRPC error answer.
    pub fn error(status: u16, name: &str, message: &str) -> Result<Answer, CallError> {
        json(status, &serde_json::json!({"error": name, "message": message}))
    }

    impl Stub {
        /// Queue `answer` for calls whose URL contains `method`.
        pub fn answer(&self, method: &str, answer: Result<Answer, CallError>) {
            self.answers.lock().expect("lock").entry(method.to_string()).or_default().push_back(answer);
        }

        /// The calls made, in order.
        #[must_use]
        pub fn calls(&self) -> Vec<Seen> {
            self.seen.lock().expect("lock").clone()
        }

        /// The calls of `method`.
        #[must_use]
        pub fn calls_of(&self, method: &str) -> Vec<Seen> {
            self.calls().into_iter().filter(|c| c.url.contains(&format!("/xrpc/{method}"))).collect()
        }
    }

    #[async_trait]
    impl Calls for Stub {
        async fn call(&self, call: Call) -> Result<Answer, CallError> {
            let claims = call
                .token
                .split('.')
                .nth(1)
                .and_then(|p| URL_SAFE_NO_PAD.decode(p).ok())
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            let body = call.body.as_deref().and_then(|b| serde_json::from_slice(b).ok());
            self.seen.lock().expect("lock").push(Seen { post: call.post, url: call.url.clone(), claims, body });
            let method = call.url.split("/xrpc/").nth(1).unwrap_or_default().split('?').next().unwrap_or_default().to_string();
            let queued = self.answers.lock().expect("lock").get_mut(&method).and_then(VecDeque::pop_front);
            match queued {
                Some(a) => {
                    self.last.lock().expect("lock").insert(method, a.clone());
                    a
                }
                None => self.last.lock().expect("lock").get(&method).cloned().unwrap_or(Err(CallError::Failed("no answer".into()))),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_origin_is_scheme_host_and_port_only() {
        assert_eq!(origin(Some("https://labeler.example/some/path?q=1")), Ok("https://labeler.example".to_string()));
        assert_eq!(origin(Some("https://labeler.example:8443/")), Ok("https://labeler.example:8443".to_string()));
        assert_eq!(origin(Some("http://labeler.example")), Err("not_https"));
        assert_eq!(origin(None), Err("no_endpoint"));
        assert_eq!(origin(Some("not a url")), Err("endpoint"));
    }
}
