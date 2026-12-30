//! The `host_bans` rows and the accounts they cover.
//!
//! - Adding an entry commits its row first; with **accounts** on, the add
//!   job then matches `actors` in batches by id range, each one statement
//!   that locks its actor rows `FOR SHARE`, so a refresher's change made
//!   meanwhile is matched at its newest version. The job stops quietly once
//!   its entry is gone.
//! - An account's rows are recomputed when its endpoint or handle changes,
//!   in one transaction with its actor row locked.
//! - Matching in SQL uses `ban_host_sql`, which reads a host as
//!   [`super::ban_host`] does, and a suffix test, never `LIKE`.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use ipnet::IpNet;
use sqlx::{PgConnection, PgPool};

use super::{Entry, HostBans, HostPattern, Switches, Target};

/// The actor rows one batch of the add job reads.
pub const BATCH: i32 = 50_000;

/// `h` (a host) matches `p` (a stored host pattern), in SQL.
macro_rules! host_match {
    ($h:literal, $p:literal) => {
        concat!("CASE WHEN left(", $p, ", 2) = '*.' THEN (", $h, " = substr(", $p, ", 3) OR right(", $h, ", length(", $p, ") - 1) = substr(", $p, ", 2)) ELSE ", $h, " = ", $p, " END")
    };
}

/// An entry not yet stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntry {
    pub target: Target,
    pub switches: Switches,
    pub note: String,
    pub added_by: String,
    pub expires_at: Option<DateTime<Utc>>,
    pub source_did: Option<String>,
}

impl NewEntry {
    /// The stored pattern text.
    #[must_use]
    pub fn pattern(&self) -> String {
        match &self.target {
            Target::Host(p) => p.text(),
            Target::Address(n) => n.to_string(),
        }
    }
}

type EntryRow = (i64, String, String, Option<String>, bool, bool, bool, String, String, DateTime<Utc>, Option<DateTime<Utc>>, Option<String>, Option<DateTime<Utc>>);

const ENTRY_COLUMNS: &str = "id, kind, pattern, net::text, accounts, connections, links, note, added_by, added_at, expires_at, source_did, matched_at";

fn entry((id, kind, pattern, net, accounts, connections, links, note, added_by, added_at, expires_at, source_did, matched_at): EntryRow) -> Option<Entry> {
    let target = if kind == "address" {
        Target::Address(net.as_deref().and_then(|n| n.parse::<IpNet>().ok())?)
    } else {
        Target::Host(HostPattern::parse(&pattern)?)
    };
    Some(Entry { id, target, pattern, switches: Switches { accounts, connections, links }, note, added_by, added_at, expires_at, source_did, matched_at })
}

/// The entries in force (not expired), oldest first.
///
/// # Errors
///
/// Database errors.
pub async fn entries(pool: &PgPool) -> Result<Vec<Entry>, sqlx::Error> {
    let rows: Vec<EntryRow> = sqlx::query_as(&format!("SELECT {ENTRY_COLUMNS} FROM host_bans WHERE expires_at IS NULL OR expires_at > now() ORDER BY id")).fetch_all(pool).await?;
    Ok(rows.into_iter().filter_map(entry).collect())
}

/// One entry, expired or not.
///
/// # Errors
///
/// Database errors.
pub async fn entry_by_id(pool: &PgPool, id: i64) -> Result<Option<Entry>, sqlx::Error> {
    let row: Option<EntryRow> = sqlx::query_as(&format!("SELECT {ENTRY_COLUMNS} FROM host_bans WHERE id = $1")).bind(id).fetch_optional(pool).await?;
    Ok(row.and_then(entry))
}

/// Store `new`: its id, or `None` when the same pattern is already there.
///
/// # Errors
///
/// Database errors.
pub async fn insert(conn: &mut PgConnection, new: &NewEntry) -> Result<Option<i64>, sqlx::Error> {
    let (kind, net) = match &new.target {
        Target::Host(_) => ("host", None),
        Target::Address(n) => ("address", Some(n.to_string())),
    };
    let conflict = if new.source_did.is_some() { "(source_did, pattern) WHERE source_did IS NOT NULL" } else { "(pattern) WHERE source_did IS NULL" };
    sqlx::query_scalar(&format!(
        "INSERT INTO host_bans (kind, pattern, net, accounts, connections, links, note, added_by, expires_at, source_did, matched_at) \
         VALUES ($1, $2, $3::cidr, $4, $5, $6, $7, $8, $9, $10, CASE WHEN $4 THEN NULL ELSE now() END) \
         ON CONFLICT {conflict} DO NOTHING RETURNING id"
    ))
    .bind(kind)
    .bind(new.pattern())
    .bind(net)
    .bind(new.switches.accounts)
    .bind(new.switches.connections)
    .bind(new.switches.links)
    .bind(&new.note)
    .bind(&new.added_by)
    .bind(new.expires_at)
    .bind(&new.source_did)
    .fetch_optional(conn)
    .await
}

/// What a removal did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Removed {
    /// The entry, when it was there.
    pub entry: Option<Entry>,
    /// Accounts no longer banned by any entry.
    pub lifted: Vec<String>,
}

/// Remove entries `ids` (their rows cascade), and the banned accounts left
/// with no entry, in one transaction.
///
/// # Errors
///
/// Database errors.
pub async fn remove(pool: &PgPool, ids: &[i64]) -> Result<Vec<Removed>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let rows: Vec<EntryRow> = sqlx::query_as(&format!("DELETE FROM host_bans WHERE id = ANY($1) RETURNING {ENTRY_COLUMNS}")).bind(ids).fetch_all(&mut *tx).await?;
    let lifted: Vec<String> = sqlx::query_scalar(
        "DELETE FROM host_banned_accounts h WHERE NOT EXISTS (SELECT 1 FROM host_banned_dids x WHERE x.did_id = h.did_id) RETURNING did",
    )
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut out: Vec<Removed> = rows.into_iter().map(|r| Removed { entry: entry(r), lifted: Vec::new() }).collect();
    match out.first_mut() {
        Some(first) => first.lifted = lifted,
        None if !lifted.is_empty() => out.push(Removed { entry: None, lifted }),
        None => {}
    }
    Ok(out)
}

/// The add job of entry `id`: every account it covers, matched in batches
/// of [`BATCH`] actor ids. The newly banned accounts join `bans` as each
/// batch commits; `matched_at` is set at the end. It stops quietly when
/// the entry is gone. Returns how many accounts it banned.
///
/// # Errors
///
/// Database errors.
pub async fn add_job(pool: &PgPool, bans: &HostBans, id: i64) -> Result<u64, sqlx::Error> {
    bans.set_finding(id, true);
    let result = run_add_job(pool, bans, id).await;
    bans.set_finding(id, false);
    result
}

async fn run_add_job(pool: &PgPool, bans: &HostBans, id: i64) -> Result<u64, sqlx::Error> {
    let Some(e) = entry_by_id(pool, id).await? else { return Ok(0) };
    if !e.switches.accounts {
        return Ok(0);
    }
    let (lo, hi): (Option<i32>, Option<i32>) = sqlx::query_as("SELECT min(id), max(id) FROM actors").fetch_one(pool).await?;
    let mut banned = 0u64;
    if let (Some(lo), Some(hi)) = (lo, hi) {
        let mut from = lo;
        loop {
            let to = from.saturating_add(BATCH);
            let still: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM host_bans WHERE id = $1)").bind(id).fetch_one(pool).await?;
            if !still {
                return Ok(banned);
            }
            let dids = match batch(pool, &e, from, to).await {
                Ok(d) => d,
                // Lifted meanwhile: the entry's key is gone.
                Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("23503") => return Ok(banned),
                Err(err) => return Err(err),
            };
            banned += dids.len() as u64;
            for d in &dids {
                bans.patch(d, true);
            }
            if to > hi {
                break;
            }
            from = to;
        }
    }
    sqlx::query("UPDATE host_bans SET matched_at = now() WHERE id = $1").bind(id).execute(pool).await?;
    Ok(banned)
}

/// One batch of the add job: the accounts in `[from, to)` that `e`
/// covers, stored; the newly banned DIDs.
async fn batch(pool: &PgPool, e: &Entry, from: i32, to: i32) -> Result<Vec<String>, sqlx::Error> {
    const TAIL: &str = "), ins AS (INSERT INTO host_banned_dids (did_id, ban_id, reason) SELECT did_id, $1, reason FROM m ON CONFLICT DO NOTHING RETURNING did_id) \
         INSERT INTO host_banned_accounts (did, did_id) SELECT DISTINCT d.did, d.id FROM ins JOIN dids d ON d.id = ins.did_id \
         ON CONFLICT DO NOTHING RETURNING did";
    match &e.target {
        Target::Host(_) => {
            let sql = format!(
                "WITH m AS (SELECT a.id AS did_id, r.reason FROM actors a JOIN dids d ON d.id = a.id \
                 CROSS JOIN LATERAL (VALUES ('pds', ban_host_sql(a.pds_endpoint)), ('handle', ban_host_sql(a.handle)), \
                   ('did_web', CASE WHEN left(d.did, 8) = 'did:web:' THEN ban_host_sql(d.did) END)) r(reason, h) \
                 WHERE a.id >= $2 AND a.id < $3 AND r.h IS NOT NULL AND {} FOR SHARE OF a{TAIL}",
                host_match!("r.h", "$4::text")
            );
            sqlx::query_scalar(&sql).bind(e.id).bind(from).bind(to).bind(&e.pattern).fetch_all(pool).await
        }
        Target::Address(net) => {
            let sql = format!(
                "WITH m AS (SELECT a.id AS did_id, 'pds_address'::text AS reason FROM actors a \
                 JOIN pds_host_addresses p ON p.host = ban_host_sql(a.pds_endpoint) \
                 WHERE a.id >= $2 AND a.id < $3 AND EXISTS (SELECT 1 FROM unnest(p.addrs) x WHERE x <<= $4::cidr) FOR SHARE OF a{TAIL}"
            );
            sqlx::query_scalar(&sql).bind(e.id).bind(from).bind(to).bind(net.to_string()).fetch_all(pool).await
        }
    }
}

/// What a recompute changed for one account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Recomputed {
    pub before: bool,
    pub after: bool,
}

/// The entries covering an account now, computed in SQL, as
/// `(entry id, reason)`: `$1` its PDS host, `$2` its claimed handle's
/// host, `$3` its `did:web` host.
const WANTED_SQL: &str = concat!(
    "SELECT b.id, r.reason FROM host_bans b \
     CROSS JOIN (VALUES ('pds', $1::text), ('handle', $2::text), ('did_web', $3::text)) r(reason, h) \
     WHERE b.kind = 'host' AND b.accounts AND (b.expires_at IS NULL OR b.expires_at > now()) AND r.h IS NOT NULL AND ",
    host_match!("r.h", "b.pattern"),
    " UNION ALL \
     SELECT b.id, 'pds_address' FROM host_bans b JOIN pds_host_addresses p ON p.host = $1::text \
     WHERE b.kind = 'address' AND b.accounts AND (b.expires_at IS NULL OR b.expires_at > now()) \
       AND EXISTS (SELECT 1 FROM unnest(p.addrs) x WHERE x <<= b.net)"
);

/// Recompute `did`'s rows from the entries in the table, its actor row
/// locked: `claimed` is the handle its document claims (else the stored
/// one). Nothing is done for an account with no `actors` row.
///
/// # Errors
///
/// Database errors.
pub async fn recompute(pool: &PgPool, did: &str, claimed: Option<&str>) -> Result<Recomputed, sqlx::Error> {
    let mut tx = pool.begin().await?;
    type Hosts = (i32, Option<String>, Option<String>, Option<String>);
    let row: Option<Hosts> = sqlx::query_as(
        "SELECT a.id, ban_host_sql(a.pds_endpoint), ban_host_sql(COALESCE($2, a.handle)), \
                CASE WHEN left(d.did, 8) = 'did:web:' THEN ban_host_sql(d.did) END \
         FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1 FOR UPDATE OF a",
    )
    .bind(did)
    .bind(claimed)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((id, pds, handle, web)) = row else {
        return Ok(Recomputed::default());
    };
    let wanted: Vec<(i64, String)> = sqlx::query_as(WANTED_SQL).bind(&pds).bind(&handle).bind(&web).fetch_all(&mut *tx).await?;
    let before: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM host_banned_accounts WHERE did_id = $1)").bind(id).fetch_one(&mut *tx).await?;
    sqlx::query("DELETE FROM host_banned_dids WHERE did_id = $1").bind(id).execute(&mut *tx).await?;
    let (ids, reasons): (Vec<i64>, Vec<String>) = wanted.into_iter().unzip();
    if !ids.is_empty() {
        sqlx::query("INSERT INTO host_banned_dids (did_id, ban_id, reason) SELECT $1, b, r FROM unnest($2::bigint[], $3::text[]) AS w(b, r) ON CONFLICT DO NOTHING")
            .bind(id)
            .bind(&ids)
            .bind(&reasons)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO host_banned_accounts (did, did_id) VALUES ($1, $2) ON CONFLICT DO NOTHING").bind(did).bind(id).execute(&mut *tx).await?;
    } else if before {
        sqlx::query("DELETE FROM host_banned_accounts WHERE did_id = $1").bind(id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(Recomputed { before, after: !ids.is_empty() })
}

/// How many accounts each entry covers now.
///
/// # Errors
///
/// Database errors.
pub async fn counts(pool: &PgPool) -> Result<HashMap<i64, i64>, sqlx::Error> {
    let rows: Vec<(i64, i64)> = sqlx::query_as("SELECT ban_id, count(DISTINCT did_id) FROM host_banned_dids GROUP BY ban_id").fetch_all(pool).await?;
    Ok(rows.into_iter().collect())
}

/// Why `did` is banned here by a server: each entry's pattern and the
/// reason, for Look up.
///
/// # Errors
///
/// Database errors.
pub async fn reasons(pool: &PgPool, did: &str) -> Result<Vec<(String, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT b.pattern, x.reason FROM host_banned_dids x JOIN host_bans b ON b.id = x.ban_id \
         WHERE x.did_id = (SELECT id FROM dids WHERE did = $1) ORDER BY b.id, x.reason",
    )
    .bind(did)
    .fetch_all(pool)
    .await
}

/// A reason in words, for Look up.
#[must_use]
pub fn reason_words(pattern: &str, reason: &str) -> String {
    match reason {
        "pds" => format!("PDS host matches {pattern}"),
        "handle" => format!("claimed handle matches {pattern}"),
        "did_web" => format!("did:web host matches {pattern}"),
        "pds_address" => "PDS address is in a blocked range".to_string(),
        other => format!("{other} matches {pattern}"),
    }
}

/// The entries whose expiry has passed.
///
/// # Errors
///
/// Database errors.
pub async fn expired(pool: &PgPool) -> Result<Vec<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT id FROM host_bans WHERE expires_at <= now() ORDER BY id").fetch_all(pool).await
}

/// The entries with **accounts** on whose add job never finished.
///
/// # Errors
///
/// Database errors.
pub async fn unmatched(pool: &PgPool) -> Result<Vec<i64>, sqlx::Error> {
    sqlx::query_scalar("SELECT id FROM host_bans WHERE accounts AND matched_at IS NULL ORDER BY id").fetch_all(pool).await
}

/// Recompute `did` when an entry with **accounts** is in force or it is
/// banned now, and patch `bans`: what changed. Errors are logged; the
/// next identity event tries again.
pub async fn recompute_logged(pool: &PgPool, bans: &HostBans, did: &str, claimed: Option<&str>) -> Option<Recomputed> {
    if !bans.load().any_accounts() && !bans.is_banned(did) {
        return None;
    }
    // A PDS host not resolved yet, while an address entry with accounts
    // stands: resolved in the background, then the account matched again.
    if bans.load().any_address_accounts()
        && let Some(lookup) = bans.lookup()
        && let Ok(Some(host)) = sqlx::query_scalar::<_, Option<String>>(
            "SELECT ban_host_sql(a.pds_endpoint) FROM actors a JOIN dids d ON d.id = a.id \
             WHERE d.did = $1 AND NOT EXISTS (SELECT 1 FROM pds_host_addresses p WHERE p.host = ban_host_sql(a.pds_endpoint))",
        )
        .bind(did)
        .fetch_optional(pool)
        .await
        .map(Option::flatten)
    {
        let (pool, bans, did, claimed) = (pool.clone(), bans.clone(), did.to_string(), claimed.map(str::to_string));
        tokio::spawn(async move {
            let ips = super::addresses::resolve(lookup.as_ref(), &host).await;
            if super::addresses::store_lookup(&pool, &host, ips.as_deref()).await.is_ok()
                && let Ok(r) = recompute(&pool, &did, claimed.as_deref()).await
                && r.before != r.after
            {
                bans.patch(&did, r.after);
            }
        });
    }
    match recompute(pool, did, claimed).await {
        Ok(r) => {
            if r.before != r.after {
                bans.patch(did, r.after);
                tracing::info!(event = "host_ban_account_changed", did, banned = r.after, "an account's server ban changed");
                if r.before
                    && let Some((writer, secs)) = bans.refiller()
                    && let Err(error) = super::refill_lifted(writer, *secs, &[did.to_string()]).await
                {
                    tracing::warn!(event = "host_ban_refill_failed", did, %error, "refilling an account a server ban no longer covers failed");
                }
            }
            Some(r)
        }
        Err(error) => {
            tracing::warn!(event = "host_ban_recompute_failed", did, %error, "recomputing an account's server bans failed");
            None
        }
    }
}
