//! The aster log: one `aster_views` row per call by a listed account, and
//! a `tracing` line with the same facts on the `audit` target.

use sqlx::PgPool;

use crate::threadlens::Gap;

/// The longest `subject_uri` kept, in bytes.
pub const MAX_SUBJECT_BYTES: usize = 512;

/// What a call answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// A post node.
    Shown,
    /// The moderation gate refused the post.
    Withheld,
    /// The URI is not a post URI.
    Invalid,
    Deleted,
    NotFound,
    UpstreamUnavailable,
    ContentStripped,
}

impl Outcome {
    /// The outcome of a gap answer. A gap other than these four is answered
    /// as `not-found`.
    #[must_use]
    pub fn of_gap(gap: Gap) -> Self {
        match gap {
            Gap::Deleted => Self::Deleted,
            Gap::UpstreamUnavailable => Self::UpstreamUnavailable,
            Gap::ContentStripped => Self::ContentStripped,
            _ => Self::NotFound,
        }
    }

    /// The stored value.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Shown => "shown",
            Self::Withheld => "withheld",
            Self::Invalid => "invalid",
            Self::Deleted => "deleted",
            Self::NotFound => "not-found",
            Self::UpstreamUnavailable => "upstream-unavailable",
            Self::ContentStripped => "content-stripped",
        }
    }
}

/// One row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View<'a> {
    pub viewer: &'a str,
    /// The URI as given; cut to [`MAX_SUBJECT_BYTES`] when stored.
    pub subject_uri: &'a str,
    /// The URI's DID, when it names one.
    pub author: Option<&'a str>,
    pub outcome: Outcome,
    /// The returned post's CID, on `shown`.
    pub subject_cid: Option<&'a str>,
    /// The post URIs the returned post embeds.
    pub embedded: &'a [String],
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

/// Store `view` and log it.
///
/// # Errors
///
/// The insert's database error; nothing is logged then but the failure.
pub async fn record(pool: &PgPool, view: &View<'_>) -> Result<(), sqlx::Error> {
    record_as(pool, view, "post", None).await
}

/// [`record`] with the row's `kind` (`post`, or `hidden` for a read of a
/// hidden post) and the list that granted the caller (`None`: the label
/// service's, or the settings'; else an Umbrae labeler's local id).
///
/// # Errors
///
/// The insert's database error.
pub async fn record_as(pool: &PgPool, view: &View<'_>, kind: &str, granted_by: Option<i64>) -> Result<(), sqlx::Error> {
    let subject = cut(view.subject_uri, MAX_SUBJECT_BYTES);
    let result = sqlx::query(
        "INSERT INTO aster_views (viewer_did, subject_uri, author_did, outcome, subject_cid, embedded_uris, kind, granted_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(view.viewer)
    .bind(subject)
    .bind(view.author)
    .bind(view.outcome.label())
    .bind(view.subject_cid)
    .bind(view.embedded)
    .bind(kind)
    .bind(granted_by)
    .execute(pool)
    .await;
    match result {
        Ok(_) => {
            tracing::info!(
                target: "audit",
                class = "aster",
                event = "aster_view",
                kind,
                viewer = view.viewer,
                subject = subject,
                author = view.author,
                outcome = view.outcome.label(),
                cid = view.subject_cid,
                embedded = ?view.embedded,
                "audit"
            );
            Ok(())
        }
        Err(error) => {
            tracing::error!(target: "audit", class = "aster", event = "aster_view_failed", viewer = view.viewer, outcome = view.outcome.label(), %error, "audit");
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::db::retention::{PublicRetention, RetentionInputs, RetentionSettings, RetentionTask, ScopeGuard, ScopeReadGuard};
    use crate::test_support::fresh_db;

    /// `(subject_uri, author_did, outcome, subject_cid, embedded_uris)`.
    type Row = (String, Option<String>, String, Option<String>, Vec<String>);

    struct NoPrivate;

    #[async_trait::async_trait]
    impl RetentionInputs for NoPrivate {
        async fn private_row_authors(&self) -> Result<Vec<String>, sqlx::Error> {
            Ok(Vec::new())
        }
    }

    struct Unguarded;

    #[async_trait::async_trait]
    impl ScopeGuard for Unguarded {
        async fn read(&self) -> ScopeReadGuard {
            ScopeReadGuard::new(())
        }
    }

    const MODERATOR: &str = "did:plc:exampleaaaaaaaaaaaaaaaaa";
    const AUTHOR: &str = "did:plc:examplebbbbbbbbbbbbbbbbb";

    #[test]
    fn outcomes_and_cuts() {
        let labels: Vec<&str> = [Gap::Deleted, Gap::NotFound, Gap::UpstreamUnavailable, Gap::ContentStripped, Gap::TierHidden, Gap::BlockingYou]
            .into_iter()
            .map(|g| Outcome::of_gap(g).label())
            .collect();
        assert_eq!(labels, ["deleted", "not-found", "upstream-unavailable", "content-stripped", "not-found", "not-found"]);
        assert_eq!(cut("abc", 2), "ab");
        assert_eq!(cut("aé", 2), "a");
        assert_eq!(cut("abc", 512), "abc");
    }

    /// Every outcome is stored as given; a long URI is cut to 512 bytes;
    /// the retention step deletes rows past the window and keeps the rest.
    #[tokio::test]
    async fn rows_are_stored_and_aged_out() {
        let Some(db) = fresh_db("aster_audit_rows").await else {
            return;
        };
        let p = &db.pool;
        let uri = format!("at://{AUTHOR}/app.bsky.feed.post/3kexample222");
        let embedded = vec![format!("at://{MODERATOR}/app.bsky.feed.post/3kquoted2222")];
        for outcome in [Outcome::Shown, Outcome::Withheld, Outcome::Invalid, Outcome::Deleted, Outcome::NotFound, Outcome::UpstreamUnavailable, Outcome::ContentStripped] {
            let shown = outcome == Outcome::Shown;
            let view = View {
                viewer: MODERATOR,
                subject_uri: &uri,
                author: Some(AUTHOR),
                outcome,
                subject_cid: shown.then_some("bafyexample"),
                embedded: if shown { &embedded } else { &[] },
            };
            record(p, &view).await.expect("stored");
        }
        let long = "x".repeat(2000);
        record(p, &View { viewer: MODERATOR, subject_uri: &long, author: None, outcome: Outcome::Invalid, subject_cid: None, embedded: &[] }).await.expect("stored");
        let rows: Vec<Row> =
            sqlx::query_as("SELECT subject_uri, author_did, outcome, subject_cid, embedded_uris FROM aster_views ORDER BY id").fetch_all(p).await.expect("rows");
        let outcomes: Vec<&str> = rows.iter().map(|r| r.2.as_str()).collect();
        assert_eq!(outcomes, ["shown", "withheld", "invalid", "deleted", "not-found", "upstream-unavailable", "content-stripped", "invalid"]);
        assert_eq!((rows[0].3.as_deref(), rows[0].4.clone()), (Some("bafyexample"), embedded.clone()));
        assert_eq!((rows[1].3.as_deref(), rows[1].4.len()), (None, 0));
        assert_eq!((rows[7].0.len(), rows[7].1.as_deref()), (MAX_SUBJECT_BYTES, None));
        // The stored outcomes are exactly the CHECK's.
        assert!(sqlx::query("INSERT INTO aster_views (viewer_did, subject_uri, outcome) VALUES ($1, 'x', 'blocked')").bind(MODERATOR).execute(p).await.is_err());

        // Retention: one row past the window, the rest kept.
        sqlx::query("UPDATE aster_views SET at = now() - interval '31 days' WHERE id = (SELECT min(id) FROM aster_views)").execute(p).await.expect("age");
        let settings = RetentionSettings { tombstone_days: 7, notification_days: 90, max_age_days: 0, trend_aggregate_hours: 72, aster_log_days: 30 };
        let report = PublicRetention::new(Arc::new(NoPrivate)).run(p, &Unguarded, &settings).await.expect("retention");
        assert_eq!(report.deleted.iter().find(|(t, _)| *t == "aster_views").map(|(_, n)| *n), Some(1));
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM aster_views").fetch_one(p).await.expect("count");
        assert_eq!(left, 7);
        db.drop_db().await;
    }
}
