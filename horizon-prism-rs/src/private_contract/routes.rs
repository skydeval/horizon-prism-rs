//! What the router reads of Umbrae's routes: whether they are mounted, the
//! direct call's header, and the paths the space hosts call.

/// The header that marks a direct call.
pub const DIRECT_HEADER: &str = "atproto-umbrae-direct";
/// The notify routes' paths.
pub const CONFIRM_PATH: &str = "/xrpc/com.atproto.space.confirmRegistration";
pub const NOTIFY_PATH: &str = "/xrpc/com.atproto.space.notifySpaceUpdate";

static NOTIFY_MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static MOUNTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Umbrae's routes are mounted: its direct header is allowed.
pub(crate) fn set_mounted() {
    MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether Umbrae's routes are mounted (it runs).
#[must_use]
pub fn mounted() -> bool {
    MOUNTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The notify routes are mounted: they leave the per-IP backstop.
pub(crate) fn set_notify_mounted() {
    NOTIFY_MOUNTED.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// Whether the notify routes are mounted: Umbrae runs with its state key.
#[must_use]
pub fn notify_mounted() -> bool {
    NOTIFY_MOUNTED.load(std::sync::atomic::Ordering::Relaxed)
}

/// `com.atproto.managedspace.checkAccess`'s path, exempt from the per-IP
/// backstop while mounted: a PDS asks it for every member it hosts.
pub const CHECK_ACCESS_PATH: &str = "/xrpc/com.atproto.managedspace.checkAccess";

/// Whether a request is to a mounted route the space hosts call, exempt
/// from the per-IP global backstop as the health path is: one host sends
/// them for every space it keeps. Each matches the verb it is routed by:
/// `confirmRegistration` and `notifySpaceUpdate` by POST, `checkAccess` by
/// GET (and HEAD, which a GET route serves).
#[must_use]
pub fn notify_exempt(method: &axum::http::Method, path: &str) -> bool {
    use axum::http::Method;
    if !notify_mounted() {
        return false;
    }
    match *method {
        Method::POST => path == CONFIRM_PATH || path == NOTIFY_PATH,
        Method::GET | Method::HEAD => path == CHECK_ACCESS_PATH,
        _ => false,
    }
}
