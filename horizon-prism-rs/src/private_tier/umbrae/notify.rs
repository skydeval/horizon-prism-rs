//! The notify endpoint (design §10): `confirmRegistration` and
//! `notifySpaceUpdate`, which space hosts call unauthenticated on
//! `https://<public hostname>`.
//!
//! - A notification is a prompt only: one whose token matches queues a
//!   sync of its space, whatever its kind; nothing in its body is used.
//! - Every notification is answered `200 {}` after the same work (parse,
//!   one indexed lookup, one unseal, a dummy one for an unknown space), so
//!   the endpoint tells nobody which spaces Prism knows. A confirmation
//!   echoes its challenge only on a match; anything else is the same
//!   `400 InvalidRequest`.
//! - No per-IP limit (one host sends every space's notifications from one
//!   address): past 200 notifications a second the rest are answered
//!   `200 {}` without the lookup. Confirmations are never dropped.
//! - Never logged: the body, the space, the token.

use std::sync::atomic::{AtomicU64, Ordering};

use umbrae_sync::notify;

use super::{Umbrae, metric, seal};

/// Notifications looked up per second at most.
pub(crate) const PER_SEC: u64 = 200;
/// The largest body read.
pub(crate) const BODY_CAP: usize = 16 * 1024;

/// A one-second window counter.
#[derive(Default)]
pub(crate) struct Window {
    second: AtomicU64,
    count: AtomicU64,
}

impl Window {
    /// Whether one more fits in this second.
    pub(crate) fn admit(&self, now_secs: u64, limit: u64) -> bool {
        if self.second.swap(now_secs, Ordering::Relaxed) != now_secs {
            self.count.store(0, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed) < limit
    }
}

/// What a confirmation gets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Confirmed {
    /// The reply, `{challenge}`.
    Reply(serde_json::Value),
    Refused,
}

impl Umbrae {
    /// The space's id and notify token, unsealed; a dummy unseal when the
    /// space is unknown, so both paths do the same work.
    async fn registration(&self, uri: &str) -> Result<Option<(i64, String)>, sqlx::Error> {
        let row: Option<(i64, Option<Vec<u8>>)> = sqlx::query_as("SELECT id, sealed_notify FROM private_spaces WHERE uri = $1 AND NOT deleted").bind(uri).fetch_optional(&self.pool).await?;
        Ok(match row {
            Some((id, Some(sealed))) => self.key.open_str(&seal::notify_aad(id), &sealed).map(|t| (id, t)),
            _ => {
                let _ = self.key.open_str(&seal::notify_aad(0), &[0u8; 64]);
                None
            }
        })
    }

    /// `confirmRegistration`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn confirm(&self, body: &[u8]) -> Result<Confirmed, sqlx::Error> {
        let Ok(c) = notify::parse_confirmation(body) else {
            let _ = self.registration("").await?;
            metrics::counter!(metric::NOTIFY, "kind" => "confirm", "matched" => "no").increment(1);
            return Ok(Confirmed::Refused);
        };
        let found = self.registration(&c.space.to_string()).await?;
        let matched = found.is_some_and(|(_, token)| notify::token_matches(&token, &c.token));
        metrics::counter!(metric::NOTIFY, "kind" => "confirm", "matched" => if matched { "yes" } else { "no" }).increment(1);
        Ok(if matched { Confirmed::Reply(c.reply()) } else { Confirmed::Refused })
    }

    /// `notifySpaceUpdate`: a sync queued on a match.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn notified(&self, body: &[u8]) -> Result<(), sqlx::Error> {
        let parsed = notify::parse_notification(body);
        let space = parsed.as_ref().map(|n| n.space.to_string()).unwrap_or_default();
        let found = self.registration(&space).await?;
        let matched = match (&parsed, found) {
            (Ok(n), Some((id, token))) if notify::token_matches(&token, &n.token) => {
                self.queue_sync(id);
                true
            }
            _ => false,
        };
        metrics::counter!(metric::NOTIFY, "kind" => "update", "matched" => if matched { "yes" } else { "no" }).increment(1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_admits_its_limit_per_second() {
        let w = Window::default();
        assert!((0..3).all(|_| w.admit(10, 3)));
        assert!(!w.admit(10, 3));
        assert!(w.admit(11, 3), "a new second");
    }
}
