//! The label streams' connections: dialled through a transport's guarded
//! resolver, so the outbound address rules apply to them as to every HTTP
//! call, then TLS with the web's roots and the WebSocket handshake.
//!
//! A connection is opened ([`GuardedConnector::open`]: the guard, TCP, TLS)
//! and then upgraded ([`upgrade`]: the request and the handshake). Only the
//! upgrade can add an `authorization` header, so a token is minted after
//! TLS, leaving its whole lifetime for the handshake. [`AuthedConnector`]
//! mints a fresh service token for every connect; the header is marked
//! sensitive and never logged.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use proto_blue::ws::{WebSocketConnector, WebSocketTransport, WsError, WsFrame};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;

use crate::kryphocron_glue::ServiceKey;
use crate::net::Transport;

/// Each step of a connection (TCP, TLS, the handshake) is bounded by this.
const STEP_TIMEOUT: Duration = Duration::from_secs(10);

fn failed(e: impl std::fmt::Display) -> WsError {
    WsError::Transport(e.to_string())
}

/// What makes an `authorization` header's value, called once per upgrade.
pub type Auth<'a> = &'a (dyn Fn() -> String + Sync);

/// Dials `wss://` URLs only, to an address the guard allows.
pub struct GuardedConnector {
    transport: Transport,
    tls: TlsConnector,
    user_agent: String,
}

impl GuardedConnector {
    /// # Errors
    ///
    /// TLS setup failed.
    pub fn new(transport: Transport, user_agent: &str) -> Result<Self, String> {
        let roots = crate::net::extra_ca::root_store()?;
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self { transport, tls: TlsConnector::from(Arc::new(tls)), user_agent: user_agent.to_string() })
    }

    /// The guard, TCP and TLS. Takes no header: nothing secret is made
    /// before the stream is open.
    async fn open(&self, url: &str) -> Result<TlsStream<TcpStream>, WsError> {
        let parsed = url::Url::parse(url).map_err(failed)?;
        if parsed.scheme() != "wss" {
            return Err(failed("only wss:// is dialled"));
        }
        let host = parsed.host_str().ok_or_else(|| failed("no host"))?.trim_start_matches('[').trim_end_matches(']').to_string();
        let port = parsed.port_or_known_default().unwrap_or(443);
        // A host ban by name; an address ban fails the guarded lookup below.
        if let Some(why) = crate::host_bans::dial_refused(crate::host_bans::HostBans::global(), url, false).await {
            return Err(failed(why));
        }
        let addrs = self.transport.guarded_addrs(&host).await.map_err(failed)?;
        let mut tcp = None;
        let mut last = String::from("no address");
        for ip in addrs {
            match tokio::time::timeout(STEP_TIMEOUT, TcpStream::connect((ip, port))).await {
                Ok(Ok(stream)) => {
                    tcp = Some(stream);
                    break;
                }
                Ok(Err(e)) => last = format!("{ip}: {e}"),
                Err(_) => last = format!("{ip}: timed out"),
            }
        }
        let tcp = tcp.ok_or_else(|| failed(last))?;
        let name = rustls::pki_types::ServerName::try_from(host).map_err(failed)?;
        tokio::time::timeout(STEP_TIMEOUT, self.tls.connect(name, tcp)).await.map_err(|_| failed("TLS timed out"))?.map_err(failed)
    }

    /// Open `url`, then upgrade it, with an `authorization` header from
    /// `auth` when given.
    ///
    /// # Errors
    ///
    /// The connection or the handshake failed; a refused upgrade's error
    /// names its HTTP status.
    pub async fn dial(&self, url: &str, auth: Option<Auth<'_>>) -> Result<Box<dyn WebSocketTransport>, WsError> {
        let stream = self.open(url).await?;
        upgrade(stream, url, auth, &self.user_agent).await
    }
}

#[async_trait]
impl WebSocketConnector for GuardedConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WebSocketTransport>, WsError> {
        self.dial(url, None).await
    }
}

/// The upgrade request for `url`: the user agent, and `auth`'s header,
/// marked sensitive so no `Debug` of the request prints it.
fn request(url: &str, auth: Option<Auth<'_>>, user_agent: &str) -> Result<Request, String> {
    let mut request = url.into_client_request().map_err(|e| e.to_string())?;
    if let Ok(agent) = user_agent.parse() {
        request.headers_mut().insert("user-agent", agent);
    }
    if let Some(auth) = auth {
        let mut value = HeaderValue::from_str(&auth()).map_err(|_| "the authorization header is not a header value".to_string())?;
        value.set_sensitive(true);
        request.headers_mut().insert("authorization", value);
    }
    Ok(request)
}

/// The WebSocket handshake over an open `stream`. A refused upgrade's
/// error carries the response's status, never the request.
///
/// # Errors
///
/// The handshake failed or timed out.
pub async fn upgrade<S>(stream: S, url: &str, auth: Option<Auth<'_>>, user_agent: &str) -> Result<Box<dyn WebSocketTransport>, WsError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static,
{
    let request = request(url, auth, user_agent).map_err(failed)?;
    let (ws, _) = tokio::time::timeout(STEP_TIMEOUT, tokio_tungstenite::client_async(request, stream))
        .await
        .map_err(|_| failed("handshake timed out"))?
        .map_err(failed)?;
    Ok(Box::new(Stream { ws }))
}

/// A kryphocron labeler's connector: every connect carries a fresh service
/// token (`aud` the labeler's bare DID, `lxm` the stream's method), never
/// reused or cached.
pub struct AuthedConnector {
    inner: Arc<GuardedConnector>,
    key: ServiceKey,
    aud: String,
}

impl AuthedConnector {
    #[must_use]
    pub fn new(inner: Arc<GuardedConnector>, key: ServiceKey, aud: &str) -> Self {
        Self { inner, key, aud: aud.to_string() }
    }

    /// A fresh `Bearer` header value.
    fn authorization(&self) -> String {
        let token = crate::appview_clients::jwt::mint(&self.key, &self.aud, super::subscriber::SUBSCRIBE_LABELS, chrono::Utc::now().timestamp());
        format!("Bearer {token}")
    }
}

#[async_trait]
impl WebSocketConnector for AuthedConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WebSocketTransport>, WsError> {
        self.inner.dial(url, Some(&|| self.authorization())).await
    }
}

struct Stream<S> {
    ws: WebSocketStream<S>,
}

#[async_trait]
impl<S> WebSocketTransport for Stream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static,
{
    async fn recv(&mut self) -> Result<Option<WsFrame>, WsError> {
        loop {
            let message = match self.ws.next().await {
                None => return Ok(None),
                Some(Err(e)) => return Err(failed(e)),
                Some(Ok(m)) => m,
            };
            let frame = match message {
                Message::Binary(b) => WsFrame::Binary(b.to_vec()),
                Message::Text(t) => WsFrame::Text(t.to_string()),
                Message::Ping(b) => WsFrame::Ping(b.to_vec()),
                Message::Pong(b) => WsFrame::Pong(b.to_vec()),
                Message::Close(c) => WsFrame::Close { code: c.as_ref().map(|c| u16::from(c.code)), reason: c.map(|c| c.reason.to_string()) },
                Message::Frame(_) => continue,
            };
            return Ok(Some(frame));
        }
    }

    async fn send(&mut self, frame: WsFrame) -> Result<(), WsError> {
        let message = match frame {
            WsFrame::Binary(b) => Message::Binary(b.into()),
            WsFrame::Text(t) => Message::Text(t.into()),
            WsFrame::Ping(b) => Message::Ping(b.into()),
            WsFrame::Pong(b) => Message::Pong(b.into()),
            WsFrame::Close { .. } => Message::Close(None),
        };
        self.ws.send(message).await.map_err(failed)
    }

    async fn close(&mut self) -> Result<(), WsError> {
        self.ws.close(None).await.map_err(failed)
    }
}

#[cfg(test)]
mod tests;
