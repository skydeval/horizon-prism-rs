//! Invite codes: 12 characters of Crockford base32 (no I, L, O or U), 60
//! random bits, stored upper-case without hyphens and shown as
//! `XXXX-XXXX-XXXX`.

/// Crockford's base32 alphabet.
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
/// Characters in a code.
pub const LEN: usize = 12;

/// A new random code, as stored.
#[must_use]
pub fn generate() -> String {
    let bits = rand::random::<u64>();
    (0..LEN).map(|i| char::from(ALPHABET[usize::try_from((bits >> (5 * i)) & 31).unwrap_or(0)])).collect()
}

/// A code as typed or pasted, as stored: upper-case, hyphens and spaces
/// taken out, O read as 0 and I or L as 1. `None` when what is left is not
/// 12 characters of the alphabet.
#[must_use]
pub fn normalize(input: &str) -> Option<String> {
    let out: String = input
        .chars()
        .filter(|c| !matches!(c, '-' | ' ' | '\t'))
        .map(|c| match c.to_ascii_uppercase() {
            'O' => '0',
            'I' | 'L' => '1',
            c => c,
        })
        .collect();
    (out.len() == LEN && out.bytes().all(|b| ALPHABET.contains(&b))).then_some(out)
}

/// A stored code as shown: `XXXX-XXXX-XXXX`.
#[must_use]
pub fn shown(code: &str) -> String {
    if code.len() != LEN || !code.is_ascii() {
        return code.to_string();
    }
    format!("{}-{}-{}", &code[..4], &code[4..8], &code[8..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_round_trip_and_normalise() {
        for _ in 0..200 {
            let c = generate();
            assert_eq!(c.len(), LEN);
            assert_eq!(normalize(&c).as_deref(), Some(c.as_str()));
            assert_eq!(normalize(&shown(&c)).as_deref(), Some(c.as_str()));
            assert_eq!(normalize(&shown(&c).to_lowercase()).as_deref(), Some(c.as_str()));
        }
        assert_eq!(shown("ABCD2345WXYZ"), "ABCD-2345-WXYZ");
        assert_eq!(normalize("abcd-o1il-wxyz").as_deref(), Some("ABCD0111WXYZ"));
        assert_eq!(normalize(" ABCD 2345 WXYZ "), Some("ABCD2345WXYZ".to_string()));
        for bad in ["", "ABCD-2345", "ABCD2345WXYZ1", "ABCD2345WXYU", "ABCD2345WXY!", "ÀBCD2345WXYZ"] {
            assert_eq!(normalize(bad), None, "{bad}");
        }
    }
}
