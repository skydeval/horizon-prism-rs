//! The label streams' connections: dialled through a transport's guarded
//! resolver, so the outbound address rules apply to them as to every HTTP
//! call, then TLS with the web's roots and the WebSocket handshake.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use proto_blue::ws::{WebSocketConnector, WebSocketTransport, WsError, WsFrame};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::net::Transport;

/// Each step of a connection (TCP, TLS, the handshake) is bounded by this.
const STEP_TIMEOUT: Duration = Duration::from_secs(10);

fn failed(e: impl std::fmt::Display) -> WsError {
    WsError::Transport(e.to_string())
}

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
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self { transport, tls: TlsConnector::from(Arc::new(tls)), user_agent: user_agent.to_string() })
    }
}

#[async_trait]
impl WebSocketConnector for GuardedConnector {
    async fn connect(&self, url: &str) -> Result<Box<dyn WebSocketTransport>, WsError> {
        let parsed = url::Url::parse(url).map_err(failed)?;
        if parsed.scheme() != "wss" {
            return Err(failed("only wss:// is dialled"));
        }
        let host = parsed.host_str().ok_or_else(|| failed("no host"))?.trim_start_matches('[').trim_end_matches(']').to_string();
        let port = parsed.port_or_known_default().unwrap_or(443);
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
        let tls = tokio::time::timeout(STEP_TIMEOUT, self.tls.connect(name, tcp)).await.map_err(|_| failed("TLS timed out"))?.map_err(failed)?;
        let mut request = url.into_client_request().map_err(failed)?;
        if let Ok(agent) = self.user_agent.parse() {
            request.headers_mut().insert("user-agent", agent);
        }
        let (ws, _) = tokio::time::timeout(STEP_TIMEOUT, tokio_tungstenite::client_async(request, tls))
            .await
            .map_err(|_| failed("handshake timed out"))?
            .map_err(failed)?;
        Ok(Box::new(Stream { ws }))
    }
}

struct Stream {
    ws: WebSocketStream<TlsStream<TcpStream>>,
}

#[async_trait]
impl WebSocketTransport for Stream {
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
mod tests {
    use super::*;
    use crate::net::Transports;

    /// Only `wss://` is dialled, and only to an address the guard allows:
    /// a loopback literal is refused before any connection.
    #[tokio::test]
    async fn the_guard_applies_before_any_connection() {
        let c = GuardedConnector::new(Transports::loopback_for_tests().internal().clone(), "test").expect("tls");
        for url in ["ws://labeler.example/xrpc/x", "https://labeler.example/", "wss://127.0.0.1/xrpc/x", "wss://[::1]:8443/xrpc/x", "wss://labeler.example/xrpc/x"] {
            assert!(c.connect(url).await.is_err(), "{url}");
        }
    }
}
