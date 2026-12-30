//! Addresses: each PDS host's, resolved per host (`pds_host_addresses`),
//! and the addresses accounts call Prism from directly (`caller_addresses`),
//! kept only so an account ban can block them.
//!
//! - A pair (account, address) is offered from `refuse_taken_down`, for
//!   every authenticated request; repeats within an hour and pairs on a
//!   known shared net are dropped there, and the rest go through a bounded
//!   channel (a full one drops and counts) to a writer task.
//! - The writer records a pair only once the caller's PDS host's addresses
//!   are known and the request's address is not among them: a request from
//!   them is PDS-proxied. A caller whose PDS host cannot be resolved is not
//!   recorded.
//! - An address remembered for more than `shared_address_dids` accounts is
//!   shared: never blocked from a ban, never flagging anyone, and its new
//!   pairs are not written. The shared nets are recomputed hourly.
//! - A new pair on an address a banned account used flags the new account
//!   as a possible returning account ("same address").
//! - Addresses are never in an API response, never on a page as raw
//!   addresses, and never logged with a DID.

use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use futures::StreamExt;
use ipnet::IpNet;
use sqlx::PgPool;
use tokio::sync::mpsc;

use crate::net::resolver::{HostLookup, is_blocked};

/// Pairs waiting for the writer.
const CHANNEL: usize = 4096;
/// The writer's batch: at most this many pairs, every few seconds.
const BATCH: usize = 500;
const FLUSH: Duration = Duration::from_secs(3);

/// The remembered-address recorder. Cheap to clone.
#[derive(Clone)]
pub struct Recorder {
    tx: mpsc::Sender<(String, IpNet)>,
    seen: moka::sync::Cache<(String, IpNet), ()>,
    shared: Arc<ArcSwap<HashSet<IpNet>>>,
}

/// The address an account is remembered by: an IPv4 address, or an IPv6
/// `/64` (`rate_limit::ip_key`).
#[must_use]
pub fn net_of(ip: IpAddr) -> IpNet {
    match crate::xrpc::rate_limit::ip_key(ip) {
        IpAddr::V4(v4) => IpNet::from(IpAddr::V4(v4)),
        IpAddr::V6(v6) => ipnet::Ipv6Net::new(v6, 64).map_or_else(|_| IpNet::from(IpAddr::V6(v6)), IpNet::V6),
    }
}

impl Recorder {
    /// A recorder and the receiving end its writer reads.
    #[must_use]
    pub fn new() -> (Self, mpsc::Receiver<(String, IpNet)>) {
        let (tx, rx) = mpsc::channel(CHANNEL);
        let seen = moka::sync::Cache::builder().max_capacity(200_000).time_to_live(Duration::from_secs(3600)).build();
        (Self { tx, seen, shared: Arc::default() }, rx)
    }

    /// Offer the pair (`did`, `ip`'s net); never waits.
    pub fn offer(&self, bans: &super::HostBans, did: &str, ip: IpAddr) {
        let net = net_of(ip);
        if self.shared.load().contains(&net) {
            return;
        }
        let key = (did.to_string(), net);
        if self.seen.contains_key(&key) {
            return;
        }
        self.seen.insert(key.clone(), ());
        if self.tx.try_send(key).is_err() {
            metrics::counter!(super::METRIC_ADDRESSES_DROPPED).increment(1);
            bans.totals().addresses_dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Whether `net` is shared.
    #[must_use]
    pub fn is_shared(&self, net: &IpNet) -> bool {
        self.shared.load().contains(net)
    }

    /// Read the shared nets again.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn reload_shared(&self, pool: &PgPool, settings: &crate::config::HostBansConfig) -> Result<usize, sqlx::Error> {
        let nets: Vec<String> = sqlx::query_scalar(
            "SELECT net::text FROM caller_addresses WHERE last_seen > now() - make_interval(days => $1) \
             GROUP BY net HAVING count(DISTINCT did_id) > $2",
        )
        .bind(i32::try_from(settings.address_retention_days).unwrap_or(i32::MAX))
        .bind(i64::from(settings.shared_address_dids))
        .fetch_all(pool)
        .await?;
        let set: HashSet<IpNet> = nets.iter().filter_map(|n| n.parse().ok()).collect();
        let n = set.len();
        self.shared.store(Arc::new(set));
        Ok(n)
    }
}

/// Offer the running request's caller: its address from the backstop's
/// selection. Nothing without a recorder or a selection.
pub fn remember(bans: &super::HostBans, did: &str) {
    if let (Some(r), Some(ip)) = (bans.recorder(), crate::xrpc::backstop::selected().and_then(|s| s.client_ip())) {
        r.offer(bans, did, ip);
    }
}

/// What the writer needs.
#[derive(Clone)]
pub struct WriterDeps {
    pub pool: PgPool,
    pub bans: super::HostBans,
    pub lookup: Option<Arc<dyn HostLookup>>,
    pub identity: Option<crate::identity::DidCache>,
}

/// Start the writer: batches from `rx` every few seconds, and the shared
/// nets read again hourly.
#[must_use]
pub fn spawn_writer(deps: WriterDeps, settings: crate::config::HostBansConfig, recorder: Recorder, mut rx: mpsc::Receiver<(String, IpNet)>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_shared: Option<std::time::Instant> = None;
        loop {
            if last_shared.is_none_or(|t| t.elapsed() >= Duration::from_secs(3600)) {
                if let Err(error) = recorder.reload_shared(&deps.pool, &settings).await {
                    tracing::warn!(event = "caller_addresses_shared_failed", %error, "reading the shared addresses failed");
                }
                last_shared = Some(std::time::Instant::now());
            }
            let mut batch = Vec::new();
            let first = tokio::time::timeout(FLUSH, rx.recv()).await;
            match first {
                Ok(Some(p)) => batch.push(p),
                Ok(None) => return,
                Err(_) => continue,
            }
            tokio::time::sleep(FLUSH).await;
            while batch.len() < BATCH {
                match rx.try_recv() {
                    Ok(p) => batch.push(p),
                    Err(_) => break,
                }
            }
            for (did, net) in batch {
                if recorder.is_shared(&net) {
                    continue;
                }
                if let Err(error) = record(&deps, &did, net).await {
                    tracing::warn!(event = "caller_address_write_failed", %error, "remembering a caller's address failed");
                }
            }
        }
    })
}

/// The caller's PDS host: stored, else from its cached document.
async fn pds_host_of(deps: &WriterDeps, did: &str) -> Result<Option<String>, sqlx::Error> {
    let stored: Option<Option<String>> = sqlx::query_scalar("SELECT ban_host_sql(a.pds_endpoint) FROM actors a JOIN dids d ON d.id = a.id WHERE d.did = $1").bind(did).fetch_optional(&deps.pool).await?;
    if let Some(Some(h)) = stored {
        return Ok(Some(h));
    }
    let Some(cache) = &deps.identity else { return Ok(None) };
    Ok(cache.lookup(did).await?.and_then(|(doc, _)| crate::identity::resolver::extract_info(&doc.doc, did).pds_endpoint).and_then(|e| super::ban_host(&e)))
}

/// A PDS host's addresses: stored, else resolved and stored now.
async fn host_addrs(deps: &WriterDeps, host: &str) -> Result<Vec<IpAddr>, sqlx::Error> {
    let stored: Option<Vec<String>> = sqlx::query_scalar("SELECT addrs::text[] FROM pds_host_addresses WHERE host = $1 AND resolved_at IS NOT NULL").bind(host).fetch_optional(&deps.pool).await?;
    if let Some(a) = stored {
        return Ok(a.iter().filter_map(|s| parse_inet(s)).collect());
    }
    let Some(lookup) = &deps.lookup else { return Ok(Vec::new()) };
    let ips = resolve(lookup.as_ref(), host).await;
    store_lookup(&deps.pool, host, ips.as_deref()).await?;
    Ok(ips.unwrap_or_default())
}

/// Record one pair, when the call was direct; flag a returning account.
/// Whether it was recorded.
///
/// # Errors
///
/// Database errors.
pub async fn record(deps: &WriterDeps, did: &str, net: IpNet) -> Result<bool, sqlx::Error> {
    let Some(host) = pds_host_of(deps, did).await? else { return Ok(false) };
    let addrs = host_addrs(deps, &host).await?;
    if addrs.is_empty() || addrs.iter().any(|a| net.contains(&super::unmap(*a))) {
        return Ok(false);
    }
    let Some(id) = crate::db::ids::intern_account(&deps.pool, did).await? else { return Ok(false) };
    let inserted: bool = sqlx::query_scalar(
        "INSERT INTO caller_addresses (did_id, net) VALUES ($1, $2::cidr) \
         ON CONFLICT (did_id, net) DO UPDATE SET last_seen = now() RETURNING (xmax = 0)",
    )
    .bind(id)
    .bind(net.to_string())
    .fetch_one(&deps.pool)
    .await?;
    if inserted {
        flag(&deps.pool, id, net, "same_address").await?;
    }
    Ok(true)
}

/// Flag account `id` as a possible return of every banned account that
/// called from `net` (an operator account ban standing): kind `kind`.
///
/// # Errors
///
/// Database errors.
pub async fn flag(pool: &PgPool, id: i32, net: IpNet, kind: &str) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(
        "INSERT INTO returning_accounts (did_id, banned_did, kind) \
         SELECT DISTINCT $1, d.did, $3 FROM caller_addresses c JOIN dids d ON d.id = c.did_id \
         WHERE c.net = $2::cidr AND c.did_id <> $1 \
           AND EXISTS (SELECT 1 FROM enforced_labels l WHERE l.subject = d.did AND l.val = '!takedown' AND l.origin = 'label') \
         ON CONFLICT (did_id, banned_did) DO UPDATE SET seen_at = now(), kind = EXCLUDED.kind, dismissed_at = NULL \
           WHERE returning_accounts.dismissed_at IS NULL",
    )
    .bind(id)
    .bind(net.to_string())
    .bind(kind)
    .execute(pool)
    .await?
    .rows_affected())
}

/// A deleted account's remembered addresses and flags, on both sides.
///
/// # Errors
///
/// Database errors.
pub async fn forget(conn: &mut sqlx::PgConnection, did: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM caller_addresses WHERE did_id = (SELECT id FROM dids WHERE did = $1)").bind(did).execute(&mut *conn).await?;
    sqlx::query("DELETE FROM returning_accounts WHERE did_id = (SELECT id FROM dids WHERE did = $1) OR banned_did = $1").bind(did).execute(&mut *conn).await?;
    Ok(())
}

/// Flag `did`, refused from an address entry of `banned`'s ban, as a
/// possible returning account ("blocked").
///
/// # Errors
///
/// Database errors.
pub async fn flag_blocked(pool: &PgPool, did: &str, banned: &str) -> Result<(), sqlx::Error> {
    if did == banned {
        return Ok(());
    }
    let Some(id) = crate::db::ids::intern_account(pool, did).await? else { return Ok(()) };
    sqlx::query(
        "INSERT INTO returning_accounts (did_id, banned_did, kind) VALUES ($1, $2, 'blocked') \
         ON CONFLICT (did_id, banned_did) DO UPDATE SET seen_at = now(), kind = 'blocked' WHERE returning_accounts.dismissed_at IS NULL",
    )
    .bind(id)
    .bind(banned)
    .execute(pool)
    .await?;
    Ok(())
}

/// An account's remembered addresses, as a ban would block them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Remembered {
    /// Not shared: what a ban blocks.
    pub usable: Vec<ipnet::IpNet>,
    /// Shared with more than `shared_address_dids` accounts: left out.
    pub shared: u32,
}

/// `did`'s remembered addresses within the retention window, the shared
/// ones counted apart.
///
/// # Errors
///
/// Database errors.
pub async fn remembered(pool: &PgPool, did: &str, settings: &crate::config::HostBansConfig) -> Result<Remembered, sqlx::Error> {
    let rows: Vec<(String, bool)> = sqlx::query_as(
        "SELECT c.net::text, (SELECT count(DISTINCT x.did_id) FROM caller_addresses x \
                              WHERE x.net = c.net AND x.last_seen > now() - make_interval(days => $2)) > $3 \
         FROM caller_addresses c WHERE c.did_id = (SELECT id FROM dids WHERE did = $1) \
           AND c.last_seen > now() - make_interval(days => $2) ORDER BY c.net",
    )
    .bind(did)
    .bind(i32::try_from(settings.address_retention_days).unwrap_or(i32::MAX))
    .bind(i64::from(settings.shared_address_dids))
    .fetch_all(pool)
    .await?;
    let mut out = Remembered::default();
    for (net, shared) in rows {
        if shared {
            out.shared += 1;
        } else if let Ok(n) = net.parse::<ipnet::IpNet>() {
            out.usable.push(n);
        }
    }
    Ok(out)
}

/// The accounts on PDS `host`, their `pds_address` rows matched again to
/// its addresses as stored now, in one transaction; then the banned
/// accounts are read again. How many accounts are on the host.
///
/// # Errors
///
/// Database errors.
pub async fn recompute_host(pool: &PgPool, bans: &super::HostBans, host: &str) -> Result<usize, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let ids: Vec<i32> = sqlx::query_scalar("SELECT a.id FROM actors a WHERE ban_host_sql(a.pds_endpoint) = $1 FOR SHARE").bind(host).fetch_all(&mut *tx).await?;
    sqlx::query("DELETE FROM host_banned_dids WHERE did_id = ANY($1) AND reason = 'pds_address'").bind(&ids).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO host_banned_dids (did_id, ban_id, reason) \
         SELECT a, b.id, 'pds_address' FROM unnest($1::int[]) a, host_bans b, pds_host_addresses p \
         WHERE p.host = $2 AND b.kind = 'address' AND b.accounts AND (b.expires_at IS NULL OR b.expires_at > now()) \
           AND EXISTS (SELECT 1 FROM unnest(p.addrs) x WHERE x <<= b.net) ON CONFLICT DO NOTHING",
    )
    .bind(&ids)
    .bind(host)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO host_banned_accounts (did, did_id) SELECT DISTINCT d.did, d.id FROM host_banned_dids x JOIN dids d ON d.id = x.did_id \
         WHERE x.did_id = ANY($1) ON CONFLICT DO NOTHING",
    )
    .bind(&ids)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM host_banned_accounts h WHERE h.did_id = ANY($1) AND NOT EXISTS (SELECT 1 FROM host_banned_dids x WHERE x.did_id = h.did_id)")
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    bans.reload_dids(pool).await?;
    Ok(ids.len())
}

/// Drop remembered addresses and returning-account flags last seen more
/// than `days` ago: how many rows went.
///
/// # Errors
///
/// Database errors.
pub async fn clean(pool: &PgPool, days: u32) -> Result<u64, sqlx::Error> {
    let days = i32::try_from(days).unwrap_or(i32::MAX);
    let a = sqlx::query("DELETE FROM caller_addresses WHERE last_seen < now() - make_interval(days => $1)").bind(days).execute(pool).await?.rows_affected();
    let b = sqlx::query("DELETE FROM returning_accounts WHERE seen_at < now() - make_interval(days => $1)").bind(days).execute(pool).await?.rows_affected();
    Ok(a + b)
}

/// Every PDS host's addresses as stored.
///
/// # Errors
///
/// Database errors.
pub async fn pds_addrs(pool: &PgPool) -> Result<HashMap<String, Vec<IpAddr>>, sqlx::Error> {
    let rows: Vec<(String, Vec<String>)> = sqlx::query_as("SELECT host, addrs::text[] FROM pds_host_addresses WHERE cardinality(addrs) > 0").fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(h, a)| (h, a.iter().filter_map(|s| parse_inet(s)).collect())).collect())
}

/// An `inet` as text (`203.0.113.7/32` or `203.0.113.7`) as an address.
#[must_use]
pub fn parse_inet(s: &str) -> Option<IpAddr> {
    s.split('/').next().and_then(|a| a.parse().ok())
}

/// Resolve `host` through Prism's guarded lookup: its public addresses,
/// or `None` when the lookup failed.
pub async fn resolve(lookup: &dyn HostLookup, host: &str) -> Option<Vec<IpAddr>> {
    match lookup.lookup(host.to_string()).await {
        Ok(ips) => Some(ips.into_iter().filter(|ip| !is_blocked(*ip)).map(super::unmap).collect()),
        Err(_) => None,
    }
}

/// Store `host`'s lookup: the addresses and when, or a failure that keeps
/// the last answer. Whether the addresses changed.
///
/// # Errors
///
/// Database errors.
pub async fn store_lookup(pool: &PgPool, host: &str, ips: Option<&[IpAddr]>) -> Result<bool, sqlx::Error> {
    match ips {
        Some(ips) => {
            let mut addrs: Vec<String> = ips.iter().map(ToString::to_string).collect();
            addrs.sort();
            addrs.dedup();
            let before: Option<Vec<String>> = sqlx::query_scalar("SELECT addrs::text[] FROM pds_host_addresses WHERE host = $1").bind(host).fetch_optional(pool).await?;
            sqlx::query(
                "INSERT INTO pds_host_addresses (host, addrs, resolved_at, failed_at) VALUES ($1, $2::inet[], now(), NULL) \
                 ON CONFLICT (host) DO UPDATE SET addrs = EXCLUDED.addrs, resolved_at = now(), failed_at = NULL",
            )
            .bind(host)
            .bind(&addrs)
            .execute(pool)
            .await?;
            let before: Vec<String> = before.unwrap_or_default().iter().filter_map(|s| parse_inet(s)).map(|ip| ip.to_string()).collect();
            let mut before = before;
            before.sort();
            Ok(before != addrs)
        }
        None => {
            sqlx::query("INSERT INTO pds_host_addresses (host, failed_at) VALUES ($1, now()) ON CONFLICT (host) DO UPDATE SET failed_at = now()")
                .bind(host)
                .execute(pool)
                .await?;
            Ok(false)
        }
    }
}

/// Resolve every distinct PDS host of `actors` with no fresh row (resolved
/// within `fresh_hours`), `concurrency` at a time. How many were resolved.
///
/// # Errors
///
/// Database errors.
pub async fn fill_pds_hosts(pool: &PgPool, lookup: Arc<dyn HostLookup>, concurrency: usize, fresh_hours: u32) -> Result<usize, sqlx::Error> {
    let hosts: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT ban_host_sql(a.pds_endpoint) AS h FROM actors a \
         WHERE a.pds_endpoint IS NOT NULL AND ban_host_sql(a.pds_endpoint) IS NOT NULL \
           AND NOT EXISTS (SELECT 1 FROM pds_host_addresses p WHERE p.host = ban_host_sql(a.pds_endpoint) \
                           AND p.resolved_at > now() - make_interval(hours => $1))",
    )
    .bind(i32::try_from(fresh_hours).unwrap_or(i32::MAX))
    .fetch_all(pool)
    .await?;
    let n = hosts.len();
    let results: Vec<Result<bool, sqlx::Error>> = futures::stream::iter(hosts)
        .map(|h| {
            let lookup = Arc::clone(&lookup);
            async move {
                let ips = resolve(lookup.as_ref(), &h).await;
                store_lookup(pool, &h, ips.as_deref()).await
            }
        })
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await;
    for r in results {
        r?;
    }
    Ok(n)
}
