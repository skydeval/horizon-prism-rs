//! Space URIs as the rest of the crate reads them: either form taken, and
//! which records are Umbrae's.

use umbrae_core::uri::{SpaceRecordUri, SpaceRef, UriError, upgrade_legacy};
use umbrae_lexicons::{BSKY_POST, BSKY_REPOST, PRIVATE_SPACE_TYPE, SELF_RKEY};

/// A space record URI in either form.
///
/// # Errors
///
/// As [`SpaceRecordUri::parse`], never [`UriError::LegacyForm`].
pub fn record(input: &str) -> Result<SpaceRecordUri, UriError> {
    match SpaceRecordUri::parse(input) {
        Err(UriError::LegacyForm) => SpaceRecordUri::parse_legacy(input),
        other => other,
    }
}

/// `input` with an old-form space or space-record URI rewritten to the
/// new form; anything else as it is (`umbrae::space_uri::accept`'s owned form).
#[must_use]
pub fn accept_owned(input: String) -> String {
    upgrade_legacy(&input).unwrap_or(input)
}

/// Whether `space` is a private account's space: the type at `self`.
#[must_use]
pub fn is_private_space(space: &SpaceRef) -> bool {
    space.space_type() == PRIVATE_SPACE_TYPE && space.skey() == SELF_RKEY
}

/// Whether `uri` is a hidden post's, a hidden repost's or a hidden
/// profile's URI (a `tools.umbrae.post`, `tools.umbrae.repost` or
/// `tools.umbrae.profile` in a `tools.umbrae.space`), with the `checked`
/// word its held row carries. A hidden profile reaches moderation as a
/// hidden post does (Umbrae v0.7.4), its audiences in its value.
#[must_use]
pub fn hidden_record(uri: &str) -> Option<(SpaceRecordUri, &'static str)> {
    let u = record(uri).ok()?;
    if is_private_space(u.space()) {
        let checked = match u.collection() {
            BSKY_POST => "pa_post",
            BSKY_REPOST => "pa_repost",
            _ => return None,
        };
        return Some((u, checked));
    }
    if u.space().space_type() != umbrae::SPACE_TYPE {
        return None;
    }
    let checked = match u.collection() {
        umbrae_lexicons::POST => "post",
        umbrae_lexicons::REPOST => "repost",
        umbrae_lexicons::PROFILE => "profile",
        _ => return None,
    };
    Some((u, checked))
}
