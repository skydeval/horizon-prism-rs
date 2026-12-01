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

// cutover: cairn renamed the methods Prism calls (46f61f9) and keeps no
// aliases. Prism calls the new name first and falls back to the old one;
// drop this, and call the new names directly, once every cairn is renamed.

/// How long a base that only answered the old name is called by it alone.
const OLD_NAME_FOR: Duration = Duration::from_secs(60 * 60);

/// Whether an answer says the method is not served: `404`, `501` or
/// `MethodNotImplemented`.
#[must_use]
pub fn not_served(answer: &Result<Answer, CallError>) -> bool {
    // cutover: only the fallback below reads this.
    answer.as_ref().is_ok_and(|a| a.status == 404 || a.status == 501 || xrpc_error(&a.body).0.as_deref() == Some("MethodNotImplemented"))
}

/// The bases that answered only a method's old name, and since when, so
/// the new name is not asked again on every call. Clones share one map.
#[derive(Clone, Default)]
pub struct Renamed(std::sync::Arc<std::sync::Mutex<std::collections::HashMap<(String, &'static str), std::time::Instant>>>);

impl Renamed {
    /// `new` at `base` (the call [`Call`] `make` builds for a name, its
    /// token minted for that name); on a not-served answer, `old`. A base
    /// whose old name answered when the new one did not is called by the
    /// old name for an hour, then the new is tried again; if the old name
    /// stops being served before that, the new is called at once.
    pub async fn call(&self, calls: &dyn Calls, base: &str, new: &'static str, old: &'static str, make: impl Fn(&'static str) -> Call) -> Result<Answer, CallError> {
        let key = (base.to_string(), new);
        let cached = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key).is_some_and(|at| at.elapsed() < OLD_NAME_FOR);
        if cached {
            let answer = calls.call(make(old)).await;
            if !not_served(&answer) {
                return answer;
            }
            self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&key);
            return calls.call(make(new)).await;
        }
        let answer = calls.call(make(new)).await;
        if !not_served(&answer) {
            return answer;
        }
        let fallback = calls.call(make(old)).await;
        if !not_served(&fallback) && fallback.is_ok() {
            self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(key, std::time::Instant::now());
        }
        fallback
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

    /// cutover: the new name first; on 404 or `MethodNotImplemented` the
    /// old, each with its own `lxm`; a base that answered only the old name
    /// is called by it alone after, until the old name stops being served.
    #[tokio::test]
    async fn a_renamed_method_falls_back_to_its_old_name() {
        const NEW: &str = "tools.cairn.team.getNew";
        const OLD: &str = "tools.cairn.team.getOld";
        let key = ServiceKey::new("prism.example", &[7; 32]).expect("key");
        let key = &key;
        let make = |base: &'static str| move |m: &'static str| Call::get(key,"did:web:cairn.example", base, m, &[], Duration::from_secs(1), 1024);
        let ok = testing::json(200, &serde_json::json!({"ok": true}));

        // A renamed cairn: the new name answers; the old is never asked.
        let stub = testing::Stub::default();
        let renamed = Renamed::default();
        stub.answer(NEW, ok.clone());
        assert_eq!(renamed.call(&stub, "https://new.example", NEW, OLD, make("https://new.example")).await, ok);
        assert_eq!((stub.calls_of(NEW).len(), stub.calls_of(OLD).len()), (1, 0));
        assert_eq!(stub.calls_of(NEW)[0].claims["lxm"], NEW);

        // An old cairn: 404, then the old name, with its own lxm; after,
        // the old name alone.
        let stub = testing::Stub::default();
        stub.answer(NEW, testing::json(404, &serde_json::json!({})));
        stub.answer(OLD, ok.clone());
        assert_eq!(renamed.call(&stub, "https://old.example", NEW, OLD, make("https://old.example")).await, ok);
        assert_eq!(stub.calls_of(OLD)[0].claims["lxm"], OLD);
        assert_eq!(renamed.call(&stub, "https://old.example", NEW, OLD, make("https://old.example")).await, ok);
        assert_eq!((stub.calls_of(NEW).len(), stub.calls_of(OLD).len()), (1, 2));

        // MethodNotImplemented falls back too.
        let stub = testing::Stub::default();
        stub.answer(NEW, testing::error(501, "MethodNotImplemented", "no"));
        stub.answer(OLD, ok.clone());
        assert_eq!(Renamed::default().call(&stub, "https://b.example", NEW, OLD, make("https://b.example")).await, ok);
        let stub = testing::Stub::default();
        stub.answer(NEW, testing::error(400, "MethodNotImplemented", "no"));
        stub.answer(OLD, ok.clone());
        assert_eq!(Renamed::default().call(&stub, "https://b.example", NEW, OLD, make("https://b.example")).await, ok);

        // The old cairn renamed: the old name is not served, the new is
        // called at once and asked first from then on.
        let stub = testing::Stub::default();
        stub.answer(OLD, testing::json(404, &serde_json::json!({})));
        stub.answer(NEW, ok.clone());
        assert_eq!(renamed.call(&stub, "https://old.example", NEW, OLD, make("https://old.example")).await, ok);
        assert_eq!(renamed.call(&stub, "https://old.example", NEW, OLD, make("https://old.example")).await, ok);
        assert_eq!((stub.calls_of(NEW).len(), stub.calls_of(OLD).len()), (2, 1));

        // Another answer from the new name (a refusal) is final.
        let stub = testing::Stub::default();
        stub.answer(NEW, testing::json(401, &serde_json::json!({})));
        assert_eq!(Renamed::default().call(&stub, "https://c.example", NEW, OLD, make("https://c.example")).await.map(|a| a.status), Ok(401));
        assert!(stub.calls_of(OLD).is_empty());
    }
}
