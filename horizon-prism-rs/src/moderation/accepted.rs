//! The public moderation services a request's `atproto-accept-labelers`
//! names, for the labels its public views carry. A layer on the public XRPC
//! router reads the header once, keeps only `moderation.services` DIDs, and
//! runs the handler inside the scope; outside a request (and in the
//! private and Thread Lens handlers) the scope is absent.
//!
//! This is its own scope, apart from Thread Lens's `LabelerScope`, whose
//! presence decides other things.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;

use crate::appview_clients::accept_labelers::AcceptLabelers;

tokio::task_local! {
    static SHOWN: Arc<Vec<String>>;
}

/// The moderation services the request being served names, when it is a
/// public XRPC request.
#[must_use]
pub fn shown_services() -> Option<Arc<Vec<String>>> {
    SHOWN.try_with(Arc::clone).ok()
}

/// Run `work` with `dids` as the request's named services.
pub async fn with_shown<F: std::future::Future>(dids: Vec<String>, work: F) -> F::Output {
    SHOWN.scope(Arc::new(dids), work).await
}

/// The layer: `services` are `moderation.services`.
pub async fn layer(State(services): State<Arc<[String]>>, request: Request, next: Next) -> Response {
    let named: Vec<String> = AcceptLabelers::from_headers(request.headers())
        .map(|a| a.entries().iter().map(|e| e.did.clone()).filter(|d| services.contains(d)).collect())
        .unwrap_or_default();
    with_shown(named, next.run(request)).await
}
