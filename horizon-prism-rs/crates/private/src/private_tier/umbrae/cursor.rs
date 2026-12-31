//! Hidden-list cursors (umbrae-sync): sealed under the state key,
//! bound to the method, the viewer and the list's scope, padded to a fixed
//! length, so a cursor names nothing and opens nowhere else.
//!
//! - The plaintext is a keyset `<unix micros>:<uri>` or a bookmark rkey,
//!   NUL-padded to [`PAD`] bytes.
//! - The associated data is `umbrae-cursor`, the NSID, the viewer's DID and
//!   the scope (a space URI, the resolved actor DID, or empty), joined by
//!   `\n`.
//! - A cursor that does not open is `400 InvalidCursor`; Horizon reloads
//!   from the top on it.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};

use super::Umbrae;
use super::engine::MAX_URI;

/// The padded plaintext's length.
pub(crate) const PAD: usize = 1100;
/// A cursor string longer than this is refused before decoding.
pub(crate) const MAX_TEXT: usize = 2048;

/// The start of a community invitation's place in the notifications, in a
/// keyset's `uri`: then its id, as 20 digits.
pub(crate) const INVITE_KEY: &str = "invite:";
/// The start of an inline poll notification's place, likewise.
pub(crate) const POLL_KEY: &str = "poll:";

/// A keyset position: newest first by `(at, uri COLLATE "C")`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Keyset {
    pub at: DateTime<Utc>,
    pub uri: String,
}

impl Keyset {
    /// The plaintext; `None` for a URI too long to page by.
    pub(crate) fn text(&self) -> Option<String> {
        (self.uri.len() <= MAX_URI).then(|| format!("{}:{}", self.at.timestamp_micros(), self.uri))
    }

    /// A plaintext read strictly.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (micros, uri) = text.split_once(':')?;
        if micros.is_empty() || !micros.bytes().enumerate().all(|(i, b)| b.is_ascii_digit() || (i == 0 && b == b'-')) {
            return None;
        }
        let at = DateTime::from_timestamp_micros(micros.parse().ok()?)?;
        if uri.len() > MAX_URI {
            return None;
        }
        // A community invitation's or a poll notification's place: its
        // key, not a URI.
        if let Some(n) = uri.strip_prefix(INVITE_KEY).or_else(|| uri.strip_prefix(POLL_KEY))
            && n.len() == 20
            && n.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(Self { at, uri: uri.to_string() });
        }
        // A cursor sealed before v0.5.0 holds the old form: read as the new.
        let uri = super::space_uri::record(uri).ok()?.to_string();
        Some(Self { at, uri })
    }
}

/// The associated data for a cursor.
pub(crate) fn aad(nsid: &str, viewer: &str, scope: &str) -> String {
    format!("umbrae-cursor\n{nsid}\n{viewer}\n{scope}")
}

/// What failed: the cursor did not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BadCursor;

impl Umbrae {
    /// `plain` sealed as a cursor for `(nsid, viewer, scope)`; `None` when
    /// it would not fit the padding (never the case for a stored URI).
    pub(crate) fn seal_cursor(&self, nsid: &str, viewer: &str, scope: &str, plain: &str) -> Option<String> {
        if plain.len() > PAD || plain.as_bytes().contains(&0) {
            return None;
        }
        let mut padded = plain.as_bytes().to_vec();
        padded.resize(PAD, 0);
        Some(URL_SAFE_NO_PAD.encode(self.key.seal(&aad(nsid, viewer, scope), &padded)))
    }

    /// The plaintext of a cursor sealed for `(nsid, viewer, scope)`.
    ///
    /// # Errors
    ///
    /// [`BadCursor`] when it is too long, malformed, or does not open here.
    pub(crate) fn open_cursor(&self, nsid: &str, viewer: &str, scope: &str, text: &str) -> Result<String, BadCursor> {
        if text.len() > MAX_TEXT {
            return Err(BadCursor);
        }
        let sealed = URL_SAFE_NO_PAD.decode(text).map_err(|_| BadCursor)?;
        let plain = self.key.open(&aad(nsid, viewer, scope), &sealed).ok_or(BadCursor)?;
        if plain.len() != PAD {
            return Err(BadCursor);
        }
        let end = plain.iter().position(|b| *b == 0).unwrap_or(PAD);
        if plain[end..].iter().any(|b| *b != 0) {
            return Err(BadCursor);
        }
        String::from_utf8(plain[..end].to_vec()).map_err(|_| BadCursor)
    }

    /// A keyset cursor opened and parsed.
    ///
    /// # Errors
    ///
    /// [`BadCursor`].
    pub(crate) fn open_keyset(&self, nsid: &str, viewer: &str, scope: &str, text: &str) -> Result<Keyset, BadCursor> {
        Keyset::parse(&self.open_cursor(nsid, viewer, scope, text)?).ok_or(BadCursor)
    }

    /// A keyset sealed as a cursor; `None` for a URI over [`MAX_URI`].
    pub(crate) fn seal_keyset(&self, nsid: &str, viewer: &str, scope: &str, k: &Keyset) -> Option<String> {
        self.seal_cursor(nsid, viewer, scope, &k.text()?)
    }
}
