//! `GET /invite/<code>`: the share page of a member's invite code. It says
//! how to join this Prism with a Horizon app: it names this Prism by its
//! host, says the code works only here, shows the code as text to select,
//! and links to each Horizon app the operator lists, the code and this
//! Prism's AppView DID added to the app's address.
//!
//! It says nothing of the code's owner, and nothing of whether the code is
//! still good: any well-formed code renders the page, and a malformed one
//! is a 404. It answers only while invites are on, whatever the public
//! page's own switch says. Charged `anon_read` per address. `Cache-Control:
//! no-store` and `Referrer-Policy: no-referrer`, so the code never leaves
//! in a `Referer`.

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, LazyLock};

use askama::Template;
use axum::extract::{ConnectInfo, Path, Request, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;

use super::{IMMUTABLE, NO_STORE, Switch, gated, headers, route};
use crate::invites::code;
use crate::xrpc::RateLimits;
use crate::xrpc::errors::XrpcError;
use crate::xrpc::rate_limit::{Class, client_ip};

/// The page's stylesheet: the admin stylesheet's bytes on a path of the
/// page's own, so it works with the public page and the admin UI off.
pub static CSS_HREF: LazyLock<String> =
    LazyLock::new(|| format!("/invite-static/site-{}.css", &blake3::hash(crate::admin::CSS.as_bytes()).to_hex()[..12]));

/// What the page needs: fixed at startup.
#[derive(Clone)]
pub struct InviteState {
    pub limits: RateLimits,
    pub trusted_proxy: IpAddr,
    /// This Prism's public hostname.
    pub host: String,
    /// The Horizon apps the operator lists (`public_page.clients`):
    /// `(name, url)`.
    pub clients: Arc<Vec<(String, String)>>,
}

/// An app's link for the code.
pub struct ClientLink {
    pub name: String,
    pub href: String,
}

#[derive(Template)]
#[template(path = "invite_page.html")]
struct InvitePage<'a> {
    css: &'a str,
    host: &'a str,
    code: String,
    clients: Vec<ClientLink>,
}

/// `url` with `invite=<code>` and `appview=did:web:<host>` added to the
/// query it already has; `None` for a URL that does not parse.
#[must_use]
pub fn app_link(url: &str, code: &str, host: &str) -> Option<String> {
    let mut u = url::Url::parse(url).ok()?;
    u.query_pairs_mut().append_pair("invite", code).append_pair("appview", &format!("did:web:{host}"));
    Some(u.to_string())
}

async fn page(State(s): State<InviteState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(input): Path<String>) -> Response {
    let xff = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok());
    if let Err(limited) = s.limits.check_ip(Class::AnonRead, client_ip(peer.ip(), xff, s.trusted_proxy)) {
        return XrpcError::from(limited).into_response();
    }
    let Some(stored) = code::normalize(&input) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let shown = code::shown(&stored);
    let clients = s
        .clients
        .iter()
        .filter_map(|(name, url)| app_link(url, &shown, &s.host).map(|href| ClientLink { name: name.clone(), href }))
        .collect();
    match (InvitePage { css: CSS_HREF.as_str(), host: &s.host, code: shown, clients }).render() {
        Ok(html) => {
            let mut r = Html(html).into_response();
            r.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static(NO_STORE));
            r
        }
        Err(error) => {
            tracing::error!(event = "invite_page_render_failed", %error, "the invite page failed to render");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn css() -> Response {
    ([(CONTENT_TYPE, HeaderValue::from_static("text/css; charset=utf-8")), (CACHE_CONTROL, HeaderValue::from_static(IMMUTABLE))], crate::admin::CSS).into_response()
}

/// After the public page's headers: no referrer at all.
async fn no_referrer(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(HeaderName::from_static("referrer-policy"), HeaderValue::from_static("no-referrer"));
    response
}

/// The page's routes, answered only while `on` (invites are on).
pub fn router(state: InviteState, on: Switch) -> Router {
    let routes = Router::new()
        .route("/invite/{code}", route(get(page)))
        .route(CSS_HREF.as_str(), route(get(css)))
        .with_state(state)
        .layer(middleware::from_fn(headers))
        .layer(middleware::from_fn(no_referrer));
    gated(routes, on)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn app_links_keep_their_query() {
        assert_eq!(
            app_link("https://app.example/join?lang=en", "ABCD-2345-WXYZ", "prism.example.com").as_deref(),
            Some("https://app.example/join?lang=en&invite=ABCD-2345-WXYZ&appview=did%3Aweb%3Aprism.example.com")
        );
        assert_eq!(app_link("not a url", "ABCD-2345-WXYZ", "h"), None);
    }

    /// Any well-formed code renders the same page, saying nothing of the
    /// code; a malformed one is a 404; the headers keep it from leaking;
    /// with invites off, nothing answers.
    #[tokio::test]
    async fn the_share_page() {
        let on = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let flag = Arc::clone(&on);
        let switch: Switch = Arc::new(move || flag.load(std::sync::atomic::Ordering::Relaxed));
        let state = InviteState {
            limits: RateLimits::new(),
            trusted_proxy: "172.30.0.10".parse().expect("ip"),
            host: "prism.example.com".into(),
            clients: Arc::new(vec![("Horizon".into(), "https://app.example/join".into())]),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let routes = router(state, switch);
        tokio::spawn(async move {
            axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve");
        });
        let client = reqwest::Client::new();
        let r = client.get(format!("{base}/invite/abcd-2345-wxyz")).send().await.expect("get");
        assert_eq!(r.status().as_u16(), 200);
        let h = r.headers().clone();
        assert_eq!(h.get("referrer-policy").and_then(|v| v.to_str().ok()), Some("no-referrer"));
        assert_eq!(h.get("cache-control").and_then(|v| v.to_str().ok()), Some(NO_STORE));
        assert!(h.get("content-security-policy").and_then(|v| v.to_str().ok()).is_some_and(|c| !c.contains("script-src")));
        let body = r.text().await.expect("text");
        assert!(body.contains("ABCD-2345-WXYZ") && body.contains("prism.example.com"), "{body}");
        assert!(body.contains("https://app.example/join?invite=ABCD-2345-WXYZ&#38;appview=did%3Aweb%3Aprism.example.com"), "{body}");
        assert!(!body.contains("<script"));
        // Another well-formed code: the same page but for the code.
        let other = client.get(format!("{base}/invite/ZZZZZZZZZZZZ")).send().await.expect("get").text().await.expect("text");
        assert_eq!(other.replace("ZZZZ-ZZZZ-ZZZZ", "ABCD-2345-WXYZ"), body);
        assert_eq!(client.get(format!("{base}/invite/nope")).send().await.expect("get").status().as_u16(), 404);
        assert_eq!(client.get(format!("{base}{}", CSS_HREF.as_str())).send().await.expect("get").status().as_u16(), 200);
        on.store(false, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(client.get(format!("{base}/invite/abcd-2345-wxyz")).send().await.expect("get").status().as_u16(), 404);
    }
}
