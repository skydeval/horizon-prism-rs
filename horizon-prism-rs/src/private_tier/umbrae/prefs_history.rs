//! New-post notifications with no backfill (Umbrae v0.10.13, hidden posts,
//! "New-post notifications"): each account's `umbrae::notify::PrefsHistory`,
//! the versions of its `tools.umbrae.notificationPrefs` at `self` in its
//! only-me space that Prism has seen, one row per account.
//!
//! - Observed in the only-me space's apply, inside its transaction and
//!   under its lock: a new or changed version at Prism's sighting of it
//!   (`cid_at`), a deleted one (or a deleted space) at the apply, Prism's
//!   sighting of the deletion.
//! - A new record's first version may take effect at its stated boundary
//!   when that lies between Prism's first sighting of the space and of the
//!   record (`PrefsHistory::observe`).
//! - A record Prism held before it kept a history (or after it lost one)
//!   starts at its own sighting: one version, from then. The start's
//!   backfill does this for every such record at once.
//! - Umbrae v0.11.0: each version names its source (`Source`). Losing the
//!   only-me space hands the level to the `putPreferences` receipts
//!   (`PrefsHistory::set_source`), stored as `[effective_ms, "receipts"]`.
//! - Purged with the account (`super::writers`).

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use umbrae::notify::{NewPosts, PrefsHistory, Receipt, Receipts, Source};
use umbrae_lexicons::{NOTIFICATION_PREFS, NotificationPrefs, Record, SELF_RKEY};

use super::Umbrae;
use super::engine::lock_space;

/// A stored history: its floor, its versions, and the CID last observed.
#[derive(Debug, sqlx::FromRow)]
struct Stored {
    floor_ms: i64,
    versions: Value,
    cid: Option<String>,
}

/// The record as an only-me space holds it: its value, CID, Prism's
/// sighting, whether that was before this transaction, and the space's
/// first sighting.
type Held = (Vec<u8>, String, DateTime<Utc>, bool, DateTime<Utc>);

/// A stored history as `PrefsHistory`.
fn history_of(s: &Stored) -> PrefsHistory {
    let versions = s
        .versions
        .as_array()
        .map(|a| a.iter().filter_map(|v| Some((v.get(0)?.as_i64()?, source_of(v.get(1)?.as_str()?)))).collect())
        .unwrap_or_default();
    PrefsHistory::from_versions(s.floor_ms, versions)
}

/// The word a source is stored as: the record's level, or `receipts`.
const RECEIPTS: &str = "receipts";

fn source_of(word: &str) -> Source {
    if word == RECEIPTS { Source::Receipts } else { Source::Record(NewPosts::parse(Some(word))) }
}

fn source_word(s: Source) -> &'static str {
    match s {
        Source::Record(level) => level.as_str(),
        Source::Receipts => RECEIPTS,
    }
}

/// The versions as stored: `[[effective_ms, level or "receipts"], ...]`.
fn versions_json(h: &PrefsHistory) -> Value {
    Value::Array(h.versions().iter().map(|(at, source)| json!([at, source_word(*source)])).collect())
}

/// The owner's record from its stored bytes, through the validator.
fn prefs_of(owner: &str, bytes: &[u8]) -> Option<NotificationPrefs> {
    let uri = umbrae::space::only_me_space(owner).ok()?.record(owner, NOTIFICATION_PREFS, SELF_RKEY).ok()?;
    match umbrae_lexicons::validate_record(&uri, &super::space_uri::decode_readable(bytes)?) {
        Ok(Some(Record::NotificationPrefs(p))) => Some(p),
        _ => None,
    }
}

/// Observe `owner`'s record as their only-me space `space_id` holds it now
/// (`None`: the space is gone), in the caller's transaction, under the
/// space's lock. Nothing changes while the version last observed is the
/// one held.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn observe(conn: &mut PgConnection, owner: &str, space_id: Option<i64>) -> Result<(), sqlx::Error> {
    let held: Option<Held> = match space_id {
        Some(id) => {
            sqlx::query_as(
                "SELECT r.value, r.cid, r.cid_at, r.cid_at < now(), s.first_seen FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
                 WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.rkey = $4 AND r.checked = 'notify_prefs'",
            )
            .bind(id)
            .bind(owner)
            .bind(NOTIFICATION_PREFS)
            .bind(SELF_RKEY)
            .fetch_optional(&mut *conn)
            .await?
        }
        None => None,
    };
    let stored: Option<Stored> =
        sqlx::query_as("SELECT floor_ms, versions, cid FROM private_umbrae_prefs_history WHERE did = $1 FOR UPDATE").bind(owner).fetch_optional(&mut *conn).await?;
    let mut history = match (&held, &stored) {
        (None, None) => return Ok(()),
        (None, Some(s)) if s.cid.is_none() && (space_id.is_some() || history_of(s).current() == Source::Receipts) => return Ok(()),
        (Some(h), Some(s)) if s.cid.as_deref() == Some(h.1.as_str()) => return Ok(()),
        (_, Some(s)) => history_of(s),
        // Held before any history: from its own sighting.
        (Some((_, _, at, true, _)), None) => PrefsHistory::new(at.timestamp_millis()),
        // New: from when Prism began reading the space.
        (Some((_, _, at, false, space_seen)), None) => PrefsHistory::new(space_seen.timestamp_millis().min(at.timestamp_millis())),
    };
    let cid = match &held {
        Some((value, cid, at, _, _)) => {
            history.observe(prefs_of(owner, value).as_ref(), at.timestamp_millis());
            Some(cid.clone())
        }
        None => {
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(&mut *conn).await?;
            if space_id.is_some() {
                // The record deleted from a space still held: off.
                history.observe(None, now.timestamp_millis());
            } else {
                // The only-me copy dropped: the receipts govern from now.
                history.set_source(now.timestamp_millis());
            }
            None
        }
    };
    sqlx::query(
        "INSERT INTO private_umbrae_prefs_history (did, floor_ms, versions, cid, updated_at) VALUES ($1, $2, $3, $4, now()) \
         ON CONFLICT (did) DO UPDATE SET floor_ms = EXCLUDED.floor_ms, versions = EXCLUDED.versions, cid = EXCLUDED.cid, updated_at = now()",
    )
    .bind(owner)
    .bind(history.floor_ms())
    .bind(versions_json(&history))
    .bind(cid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// `did`'s history, when Prism has one.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn load(pool: &PgPool, did: &str) -> Result<Option<PrefsHistory>, sqlx::Error> {
    let stored: Option<Stored> = sqlx::query_as("SELECT floor_ms, versions, cid FROM private_umbrae_prefs_history WHERE did = $1").bind(did).fetch_optional(pool).await?;
    Ok(stored.as_ref().map(history_of))
}

/// Receipts as stored: `[[at_ms, level, expires_ms], ...]`, oldest first.
fn receipts_of(v: &Value) -> Receipts {
    let list = v
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|r| Some(Receipt { at_ms: r.get(0)?.as_i64()?, level: NewPosts::parse(r.get(1)?.as_str()), expires_ms: r.get(2)?.as_i64()? }))
                .collect()
        })
        .unwrap_or_default();
    Receipts::from_receipts(list)
}

/// `did`'s `putPreferences` receipts (none before any call).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn load_receipts(pool: &PgPool, did: &str) -> Result<Receipts, sqlx::Error> {
    let v: Option<Value> = sqlx::query_scalar("SELECT receipts FROM private_umbrae_prefs_history WHERE did = $1").bind(did).fetch_optional(pool).await?;
    Ok(v.as_ref().map(receipts_of).unwrap_or_default())
}

fn receipts_json(r: &Receipts) -> Value {
    Value::Array(r.receipts().iter().map(|r| json!([r.at_ms, r.level.as_str(), r.expires_ms])).collect())
}

/// A `putPreferences {newPosts}` call from `did`, received now, good until
/// `expires_ms`: kept in the receipts. With no history yet (Prism never
/// held their only-me), the history starts here with the receipts
/// governing. Returns the receipt time.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn receive(pool: &PgPool, did: &str, level: NewPosts, expires_ms: i64) -> Result<i64, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(&mut *tx).await?;
    let now_ms = now.timestamp_millis();
    let row: Option<(i64, Value, Value)> =
        sqlx::query_as("SELECT floor_ms, versions, receipts FROM private_umbrae_prefs_history WHERE did = $1 FOR UPDATE").bind(did).fetch_optional(&mut *tx).await?;
    let (history, mut receipts) = match &row {
        Some((floor, versions, r)) => (history_of(&Stored { floor_ms: *floor, versions: versions.clone(), cid: None }), receipts_of(r)),
        None => {
            let mut h = PrefsHistory::new(now_ms);
            h.set_source(now_ms);
            (h, Receipts::new())
        }
    };
    receipts.receive(now_ms, level, expires_ms);
    sqlx::query(
        "INSERT INTO private_umbrae_prefs_history (did, floor_ms, versions, cid, receipts, updated_at) VALUES ($1, $2, $3, NULL, $4, now()) \
         ON CONFLICT (did) DO UPDATE SET receipts = EXCLUDED.receipts, updated_at = now()",
    )
    .bind(did)
    .bind(history.floor_ms())
    .bind(versions_json(&history))
    .bind(receipts_json(&receipts))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(now_ms)
}

impl Umbrae {
    /// Every record held with no history yet gets one, from its own
    /// sighting: one version each. Returns the histories written.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn backfill_prefs_history(&self) -> Result<u64, sqlx::Error> {
        let owed: Vec<(i64, String)> = sqlx::query_as(
            "SELECT s.id, s.authority FROM private_spaces s JOIN private_space_records r \
               ON r.space_id = s.id AND r.repo = s.authority AND r.collection = $1 AND r.rkey = $2 AND r.checked = 'notify_prefs' \
             WHERE s.kind = 'only_me' AND NOT EXISTS (SELECT 1 FROM private_umbrae_prefs_history h WHERE h.did = s.authority) ORDER BY s.id",
        )
        .bind(NOTIFICATION_PREFS)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut written = 0;
        for (id, owner) in owed {
            let mut tx = self.pool.begin().await?;
            lock_space(&mut tx, id).await?;
            observe(&mut tx, &owner, Some(id)).await?;
            tx.commit().await?;
            written += 1;
        }
        Ok(written)
    }
}
