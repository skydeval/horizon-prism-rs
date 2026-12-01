//! The hidden-post read log: one row per `getHiddenPost` call by a holder
//! of the hidden-post read permission, written before the answer, and a
//! `tracing` line on the `audit` target with the caller, the outcome and
//! the CID, never the post. A row names a
//! hidden post by its local ids only ([`super::routes::opaque_subject`]),
//! or `hidden` when the input named none.
//!
//! The rows live in the `aster_views` table (migration `0067`, with the
//! `kind` column of `0077`), as `kind = 'hidden'`.

use sqlx::PgPool;

/// The longest subject kept, in bytes.
pub const MAX_SUBJECT_BYTES: usize = 512;

/// What a call answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The post.
    Shown,
    /// The moderation gate refused the post.
    Withheld,
    /// The input is not a hidden post's address.
    Invalid,
    NotFound,
}

impl Outcome {
    /// The stored value.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Shown => "shown",
            Self::Withheld => "withheld",
            Self::Invalid => "invalid",
            Self::NotFound => "not-found",
        }
    }
}

/// One row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read<'a> {
    pub viewer: &'a str,
    /// The opaque subject, or `hidden`.
    pub subject: &'a str,
    /// The post's author, when the input named a held post.
    pub author: Option<&'a str>,
    pub outcome: Outcome,
    /// The returned post's CID, on `shown`.
    pub cid: Option<&'a str>,
}

/// `s` cut to at most `max` bytes, on a character boundary.
fn cut(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Store `read` and log it.
///
/// # Errors
///
/// The insert's database error; nothing is logged then but the failure.
pub async fn record(pool: &PgPool, read: &Read<'_>) -> Result<(), sqlx::Error> {
    let subject = cut(read.subject, MAX_SUBJECT_BYTES);
    let result = sqlx::query("INSERT INTO aster_views (viewer_did, subject_uri, author_did, outcome, subject_cid, kind) VALUES ($1, $2, $3, $4, $5, 'hidden')")
        .bind(read.viewer)
        .bind(subject)
        .bind(read.author)
        .bind(read.outcome.label())
        .bind(read.cid)
        .execute(pool)
        .await;
    match result {
        Ok(_) => {
            tracing::info!(
                target: "audit",
                class = "umbrae",
                event = "hidden_post_read",
                viewer = read.viewer,
                outcome = read.outcome.label(),
                cid = read.cid,
                "audit"
            );
            Ok(())
        }
        Err(error) => {
            tracing::error!(target: "audit", class = "umbrae", event = "hidden_post_read_failed", viewer = read.viewer, outcome = read.outcome.label(), %error, "audit");
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fresh_db;

    const MODERATOR: &str = "did:plc:exampleaaaaaaaaaaaaaaaaa";
    const AUTHOR: &str = "did:plc:examplebbbbbbbbbbbbbbbbb";

    #[test]
    fn cuts_on_a_boundary() {
        assert_eq!(cut("abc", 2), "ab");
        assert_eq!(cut("aé", 2), "a");
        assert_eq!(cut("abc", 512), "abc");
    }

    /// Every outcome is stored as given, as a `hidden` row; a long subject
    /// is cut to 512 bytes.
    #[tokio::test]
    async fn rows_are_stored() {
        let Some(db) = fresh_db("umbrae_read_log_rows").await else {
            return;
        };
        let p = &db.pool;
        for outcome in [Outcome::Shown, Outcome::Withheld, Outcome::Invalid, Outcome::NotFound] {
            let shown = outcome == Outcome::Shown;
            record(p, &Read { viewer: MODERATOR, subject: "hidden:1:abc", author: Some(AUTHOR), outcome, cid: shown.then_some("bafyexample") }).await.expect("stored");
        }
        let long = "x".repeat(2000);
        record(p, &Read { viewer: MODERATOR, subject: &long, author: None, outcome: Outcome::Invalid, cid: None }).await.expect("stored");
        let rows: Vec<(String, String, Option<String>, String)> =
            sqlx::query_as("SELECT subject_uri, outcome, subject_cid, kind FROM aster_views ORDER BY id").fetch_all(p).await.expect("rows");
        let outcomes: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
        assert_eq!(outcomes, ["shown", "withheld", "invalid", "not-found", "invalid"]);
        assert_eq!(rows[0].2.as_deref(), Some("bafyexample"));
        assert!(rows.iter().all(|r| r.3 == "hidden"));
        assert_eq!(rows[4].0.len(), MAX_SUBJECT_BYTES);
        db.drop_db().await;
    }
}
