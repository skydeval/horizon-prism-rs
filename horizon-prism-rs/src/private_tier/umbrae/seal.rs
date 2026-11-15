//! Sealing at rest under `APP_UMBRAE_STATE_KEY_HEX`: XChaCha20-Poly1305
//! with a random 24-byte nonce, bound to associated data that names what
//! the value is and whose it is, so a sealed credential cannot be moved to
//! another space's row. A value that does not open (another key, another
//! binding, damage) is absent.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};

const NONCE_LEN: usize = 24;

/// The state key. `Debug` never shows it.
#[derive(Clone)]
pub(crate) struct StateKey {
    cipher: XChaCha20Poly1305,
}

impl std::fmt::Debug for StateKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StateKey(<redacted>)")
    }
}

/// What a sealed value is, and whose: its associated data.
pub(crate) fn credential_aad(space_id: i64) -> String {
    format!("umbrae-credential:{space_id}")
}

pub(crate) fn notify_aad(space_id: i64) -> String {
    format!("umbrae-notify:{space_id}")
}

pub(crate) const READER_AAD: &str = "umbrae-reader";

impl StateKey {
    pub(crate) fn new(key: &[u8; 32]) -> Self {
        Self { cipher: XChaCha20Poly1305::new(Key::from_slice(key)) }
    }

    /// `plain` sealed for `aad`: the nonce, then the ciphertext.
    pub(crate) fn seal(&self, aad: &str, plain: &[u8]) -> Vec<u8> {
        let nonce: [u8; NONCE_LEN] = rand::random();
        let sealed = self
            .cipher
            .encrypt(XNonce::from_slice(&nonce), Payload { msg: plain, aad: aad.as_bytes() })
            .unwrap_or_default();
        let mut out = nonce.to_vec();
        out.extend(sealed);
        out
    }

    /// The plaintext of `sealed` for `aad`; `None` when it does not open.
    pub(crate) fn open(&self, aad: &str, sealed: &[u8]) -> Option<Vec<u8>> {
        if sealed.len() <= NONCE_LEN {
            return None;
        }
        let (nonce, body) = sealed.split_at(NONCE_LEN);
        self.cipher.decrypt(XNonce::from_slice(nonce), Payload { msg: body, aad: aad.as_bytes() }).ok()
    }

    /// A string sealed for `aad`.
    pub(crate) fn seal_str(&self, aad: &str, plain: &str) -> Vec<u8> {
        self.seal(aad, plain.as_bytes())
    }

    /// A string sealed with [`Self::seal_str`].
    pub(crate) fn open_str(&self, aad: &str, sealed: &[u8]) -> Option<String> {
        String::from_utf8(self.open(aad, sealed)?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A sealed value opens only with its key and its binding; a changed
    /// key reads as absent.
    #[test]
    fn values_open_only_where_sealed() {
        let key = StateKey::new(&[7; 32]);
        let sealed = key.seal_str(&credential_aad(3), "secret");
        assert!(!sealed.windows(6).any(|w| w == b"secret"));
        assert_eq!(key.open_str(&credential_aad(3), &sealed).as_deref(), Some("secret"));
        assert_eq!(key.open_str(&credential_aad(4), &sealed), None, "another space's row");
        assert_eq!(key.open_str(&notify_aad(3), &sealed), None, "another kind of value");
        assert_eq!(StateKey::new(&[8; 32]).open_str(&credential_aad(3), &sealed), None, "another key");
        assert_eq!(key.open(READER_AAD, &[0; 10]), None);
        assert_ne!(key.seal_str(READER_AAD, "x"), key.seal_str(READER_AAD, "x"), "a fresh nonce each time");
        assert!(!format!("{key:?}").contains('7'));
    }
}
