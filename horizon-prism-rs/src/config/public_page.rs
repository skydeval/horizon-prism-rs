//! The checks of `[public_page]`.

use super::PublicPageConfig;

/// The longest `about`, in characters.
pub const ABOUT_MAX: usize = 4000;
/// The most `clients`.
pub const CLIENTS_MAX: usize = 20;
/// The longest one-line value (`name`, `contact`, a client's name).
pub const LINE_MAX: usize = 200;
/// The longest URL.
pub const URL_MAX: usize = 2000;

/// The problems of `[public_page]`, for config validation.
pub fn config_problems(p: &PublicPageConfig, out: &mut Vec<String>) {
    if !p.source_url.is_empty() && !is_https(&p.source_url) {
        out.push("public_page.source_url must be an https: URL".to_string());
    }
    if p.about.chars().count() > ABOUT_MAX {
        out.push(format!("public_page.about must be at most {ABOUT_MAX} characters"));
    }
    for (key, value) in [("name", &p.name), ("contact", &p.contact)] {
        if value.chars().count() > LINE_MAX || value.contains(['\n', '\r']) {
            out.push(format!("public_page.{key} must be one line of at most {LINE_MAX} characters"));
        }
    }
    if p.clients.len() > CLIENTS_MAX {
        out.push(format!("public_page.clients may list at most {CLIENTS_MAX} apps"));
    }
    for c in &p.clients {
        if c.name.trim().is_empty() || c.name.chars().count() > LINE_MAX || c.name.contains(['\n', '\r']) {
            out.push(format!("public_page.clients: every app needs a one-line name of 1 to {LINE_MAX} characters"));
        }
        if !is_https(&c.url) {
            out.push(format!("public_page.clients[{}]: url must be an https: URL", c.name));
        }
    }
    if p.live_max_viewers == 0 {
        out.push("public_page.live_max_viewers must be at least 1".to_string());
    }
}

/// An absolute `https:` URL with a host, of at most [`URL_MAX`] bytes.
#[must_use]
pub fn is_https(value: &str) -> bool {
    value.len() <= URL_MAX && url::Url::parse(value).is_ok_and(|u| u.scheme() == "https" && u.host_str().is_some_and(|h| !h.is_empty()))
}
