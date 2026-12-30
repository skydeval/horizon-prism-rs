//! No Umbrae reply under a public post (Umbrae v0.11.0): in every
//! `tools.umbrae.space` space a `tools.umbrae.post` whose `reply.root` or
//! `reply.parent` is a public `at://` record fails validation, so it's held
//! `invalid`: not served, not notified. A private account's space has its
//! own rules, unchanged.
//!
//! The posts Prism held before the rule are kept as they were, by their
//! exact `(uri, cid)`:
//! - **Recorded once**, at the first start on v0.11.0 ([`UPGRADE_KEY`] in
//!   `worker_state`): every held post the new rule refuses, and only those.
//! - **Served as before:** a listed record still reads as the post it was,
//!   its reply as written, so its stored root, gates and threads stay.
//! - **The list only shrinks:** a delete drops the entry, and so does a new
//!   CID at the URI, whose version then falls under the rule. Nothing is
//!   added after the upgrade, so a new post of that shape is refused even
//!   at a URI once listed.
//! - Purged with its author's account.
//!
//! Prism keeps no derived roots: a post's root is the one it names, which
//! validation now keeps inside its own space. A listed post keeps the root
//! it was held with.

use std::collections::{BTreeMap, HashMap};

use serde_json::json;
use sqlx::PgConnection;
use umbrae_core::Cid;
use umbrae_core::drisl::Value as D;
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::{Invalid, Post, Record, Reply, StrongRef, Target};

use super::Umbrae;

/// The one-time step's `worker_state` key.
pub(crate) const UPGRADE_KEY: &str = "umbrae_v0110_public_replies";

/// The library's refusal of a reply under a public post.
pub(crate) const PUBLIC_REPLY: &str = "a hidden post can't reply to a public one";

/// The listed records among some in hand: URI to CID.
#[derive(Debug, Default)]
pub(crate) struct Listed(HashMap<String, String>);

impl Listed {
    /// Whether the record at `uri` with `cid` is listed.
    pub(crate) fn holds(&self, uri: &str, cid: &str) -> bool {
        self.0.get(uri).is_some_and(|c| c == cid)
    }
}

/// The listed records among `uris`.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn listed(conn: &mut PgConnection, uris: &[String]) -> Result<Listed, sqlx::Error> {
    if uris.is_empty() {
        return Ok(Listed::default());
    }
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT uri, cid FROM private_umbrae_grandfathered WHERE uri = ANY($1)").bind(uris).fetch_all(conn).await?;
    Ok(Listed(rows.into_iter().collect()))
}

/// Whether the library refuses the post at `uri` for this reason alone: a
/// reply under a public post.
#[must_use]
pub(crate) fn refused_as_public_reply(uri: &SpaceRecordUri, value: &BTreeMap<String, D>) -> bool {
    matches!(umbrae_lexicons::validate_record(uri, value), Err(Invalid(why)) if why == PUBLIC_REPLY)
}

fn strong_ref(v: Option<&D>) -> Option<StrongRef> {
    let D::Map(m) = v? else { return None };
    let (Some(D::Text(uri)), Some(D::Text(cid))) = (m.get("uri"), m.get("cid")) else { return None };
    Some(StrongRef { target: Target::parse(uri).ok()?, cid: Cid::parse(cid).ok()? })
}

/// A listed record as the post it was held as: valid in every way but its
/// reply under a public post, with the reply as written. `None` for any
/// other record.
#[must_use]
pub(crate) fn listed_post(uri: &SpaceRecordUri, value: &BTreeMap<String, D>) -> Option<Box<Post>> {
    if !refused_as_public_reply(uri, value) {
        return None;
    }
    let D::Map(r) = value.get("reply")? else { return None };
    let reply = Reply { root: strong_ref(r.get("root"))?, parent: strong_ref(r.get("parent"))? };
    let mut rest = value.clone();
    rest.remove("reply");
    let Ok(Some(Record::Post(mut post))) = umbrae_lexicons::validate_record(uri, &rest) else { return None };
    post.reply = Some(reply);
    Some(post)
}

/// Drop every entry whose record is no longer held at its listed CID: it
/// was deleted, its space or account went, or a new version replaced it.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn prune(conn: &mut PgConnection) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "DELETE FROM private_umbrae_grandfathered g WHERE NOT EXISTS ( \
           SELECT 1 FROM private_space_records r WHERE r.space_id = g.space_id AND r.uri = g.uri AND r.cid = g.cid AND r.checked IN ('post', 'withheld'))",
    )
    .execute(conn)
    .await?
    .rows_affected())
}

impl Umbrae {
    /// Once, at the first start on v0.11.0: list every held post in a
    /// `tools.umbrae.space` space that the new rule refuses, by its exact
    /// `(uri, cid)`, and record the step as done in the same transaction.
    /// Returns the posts listed, `None` when it had already run.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_public_replies(&self) -> Result<Option<u64>, sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))").bind(UPGRADE_KEY).execute(&mut *tx).await?;
        let done: Option<serde_json::Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(UPGRADE_KEY).fetch_optional(&mut *tx).await?;
        if done.is_some() {
            return Ok(None);
        }
        // Only a reply naming a public record can be refused for it.
        let rows: Vec<(i64, String, String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT r.space_id, r.repo, r.uri, r.cid, r.value FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
             WHERE s.kind <> 'private' AND s.kind <> 'labeler' AND r.checked = 'post' \
               AND (left(r.reply_root, 5) = 'at://' OR left(r.reply_parent, 5) = 'at://') ORDER BY r.space_id, r.uri",
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut listed = 0;
        for (space_id, repo, uri, cid, value) in rows {
            let (Ok(parsed), Some(map)) = (SpaceRecordUri::parse(&uri), super::space_uri::decode_readable(&value)) else { continue };
            if !refused_as_public_reply(&parsed, &map) {
                continue;
            }
            listed += sqlx::query("INSERT INTO private_umbrae_grandfathered (uri, cid, space_id, repo) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
                .bind(&uri)
                .bind(&cid)
                .bind(space_id)
                .bind(&repo)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        }
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
            .bind(UPGRADE_KEY)
            .bind(json!({"listed": listed}))
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(listed))
    }
}
