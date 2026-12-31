//! Space blobs (design §11.5, §15.3): fetched from the author's host with
//! the space's credential presented to the author, checked against their
//! CID before a byte is answered, never stored.

use axum::http::header::{CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_SECURITY_POLICY, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;
use umbrae_sync::{Method, Request, TransportError};

use super::{Umbrae, metric, unix_now};

/// The types answered as themselves; anything else is a download.
pub(crate) const INLINE_TYPES: [&str; 6] = ["image/jpeg", "image/png", "image/webp", "image/gif", "video/mp4", "video/webm"];

/// Why a blob is not answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlobError {
    /// No live credential, or the host could not be reached.
    Unavailable,
    TooLarge,
    /// The bytes do not hash to the CID.
    Mismatch,
    /// The host has no such blob, or refused.
    NotFound,
}

impl BlobError {
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::TooLarge => "too_large",
            Self::Mismatch => "mismatch",
            Self::NotFound => "not_found",
        }
    }
}

impl Umbrae {
    /// Fetch blob `cid` of `author` in space `space_id` (`for_` the metric's
    /// word: `member`, `cairn`, `labeler`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn fetch_blob(&self, space_id: i64, author: &str, cid: &str, for_: &'static str) -> Result<Result<Vec<u8>, BlobError>, sqlx::Error> {
        let row: Option<(String, Option<Vec<u8>>)> = sqlx::query_as("SELECT uri, sealed_cred FROM private_spaces WHERE id = $1 AND NOT deleted").bind(space_id).fetch_optional(&self.pool).await?;
        let got = match row {
            None => Err(BlobError::NotFound),
            Some((uri, sealed)) => match (SpaceRef::parse(&uri), self.credential(space_id, sealed.as_deref()).filter(|c| !c.needs_renewal(unix_now(), 0))) {
                (Ok(space), Some(cred)) => self.fetch_with(&space, &cred, author, cid).await,
                _ => Err(BlobError::Unavailable),
            },
        };
        metrics::counter!(metric::BLOB_FETCHES, "for" => for_, "outcome" => got.as_ref().map_or_else(|e| e.word(), |_| "ok")).increment(1);
        Ok(got)
    }

    async fn fetch_with(&self, space: &SpaceRef, cred: &umbrae_sync::Credential, author: &str, cid: &str) -> Result<Vec<u8>, BlobError> {
        let Ok(want) = Cid::parse(cid) else { return Err(BlobError::NotFound) };
        let id = umbrae_sync::Directory::resolve(&self.dir, author, false).await.map_err(|_| BlobError::Unavailable)?;
        let req = Request {
            method: Method::Get,
            base: id.pds,
            nsid: "com.atproto.space.getBlob",
            query: vec![("space", space.to_string()), ("repo", author.to_string()), ("cid", cid.to_string())],
            headers: cred.headers(author),
            body: None,
        };
        let cap = usize::try_from(self.cfg.blob_max_bytes).unwrap_or(usize::MAX);
        let r = self.wire.send_capped(req, cap).await.map_err(|e| if e == TransportError::TooLarge { BlobError::TooLarge } else { BlobError::Unavailable })?;
        match r.status {
            200 => {}
            s if s >= 500 => return Err(BlobError::Unavailable),
            _ => return Err(BlobError::NotFound),
        }
        if Cid::for_raw(&r.body) != want {
            return Err(BlobError::Mismatch);
        }
        Ok(r.body)
    }
}

/// The blob as an answer: its type when inline-safe, else a download;
/// never cached, sniffed or run.
pub(crate) fn blob_response(bytes: Vec<u8>, mime: Option<&str>) -> Response {
    let inline = mime.filter(|m| INLINE_TYPES.contains(m));
    let len = u64::try_from(bytes.len()).ok();
    let mut r = (StatusCode::OK, bytes).into_response();
    let h = r.headers_mut();
    h.insert(CONTENT_TYPE, HeaderValue::from_str(inline.unwrap_or("application/octet-stream")).unwrap_or(HeaderValue::from_static("application/octet-stream")));
    if inline.is_none() {
        h.insert(CONTENT_DISPOSITION, HeaderValue::from_static("attachment"));
    }
    if let Some(n) = len {
        h.insert(CONTENT_LENGTH, HeaderValue::from(n));
    }
    h.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; sandbox"));
    r
}
