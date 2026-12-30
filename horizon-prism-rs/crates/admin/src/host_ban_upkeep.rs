//! The host bans' background work: unfinished add jobs resumed at the
//! start, expired entries lifted (each through a `host ban remove` by the
//! system account, so the Audit log says so), the hosts Prism uses and the
//! PDS hosts resolved again at each change and every
//! `host_bans.address_refresh_hours`, and remembered addresses dropped
//! after `host_bans.address_retention_days`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use sqlx::PgPool;
use tokio::task::JoinHandle;

use crate::admin_executor::AdminCommand;
use crate::host_bans::{HostBanDeps, addresses, ban_host, store};

/// Who an expiry lift is recorded as.
pub const SYSTEM_EXPIRY: &str = "system:host-bans.expiry";

/// How often expiries are looked for.
const TICK: Duration = Duration::from_secs(60);

/// The hosts Prism is set up to use, by name, for "Blocked now" and their
/// addresses: relays, upstream AppViews,
/// Farsight, Lodestar, the PLC directory, `[services.*]`, and the
/// moderation services named by a `did:web`.
#[must_use]
pub fn services_of(f: &crate::config::FileConfig) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for (url, label) in &f.firehose.relay_labels {
        out.push((format!("relay {label}"), url.clone()));
    }
    for n in &f.constellation.networks {
        out.push((format!("upstream AppView {}", n.name), n.appview_url.clone()));
    }
    if let Some(url) = &f.farsight.url {
        out.push(("Farsight".to_string(), url.clone()));
    }
    if !f.identity.lodestar_url.is_empty() {
        out.push(("Lodestar".to_string(), f.identity.lodestar_url.clone()));
    }
    out.push(("the PLC directory".to_string(), f.identity.plc_url.clone()));
    for (name, s) in &f.services {
        if let Some(url) = &s.proxy_url {
            out.push((format!("service {name}"), url.clone()));
        }
    }
    let services = f.moderation.services.iter().chain(&f.moderation.kryphocron_services).chain(std::iter::once(&f.moderation.label_service));
    for did in services.filter(|d| d.starts_with("did:web:")) {
        let name = if *did == f.moderation.label_service { "the label service (cairn)" } else { "a labeler" };
        out.push((name.to_string(), did.clone()));
    }
    out
}

/// Start the upkeep.
#[must_use]
pub fn spawn_upkeep(pool: PgPool, deps: HostBanDeps, services: Vec<(String, String)>) -> JoinHandle<()> {
    tokio::spawn(async move {
        resume(&pool, &deps).await;
        let refresh = Duration::from_secs(u64::from(deps.settings.address_refresh_hours.max(1)) * 3600);
        let mut refreshed: Option<Instant> = None;
        let mut cleaned: Option<Instant> = None;
        let mut changed = true;
        loop {
            if let Err(error) = expire(&pool).await {
                tracing::warn!(event = "host_ban_expiry_failed", %error, "looking for expired host bans failed");
            }
            if changed || refreshed.is_none_or(|t| t.elapsed() >= refresh) {
                let stale = refreshed.is_none_or(|t| t.elapsed() >= refresh);
                resolve_services(&deps, &services).await;
                if stale && let Err(error) = refresh_pds_hosts(&pool, &deps).await {
                    tracing::warn!(event = "host_ban_address_refresh_failed", %error, "refreshing PDS hosts' addresses failed");
                }
                refreshed = Some(Instant::now());
            }
            if cleaned.is_none_or(|t| t.elapsed() >= Duration::from_secs(24 * 3600)) {
                match addresses::clean(&pool, deps.settings.address_retention_days).await {
                    Ok(n) if n > 0 => tracing::info!(event = "caller_addresses_cleaned", rows = n, "remembered addresses past their retention were dropped"),
                    Ok(_) => {}
                    Err(error) => tracing::warn!(event = "caller_addresses_clean_failed", %error, "dropping old remembered addresses failed"),
                }
                cleaned = Some(Instant::now());
            }
            changed = tokio::select! {
                () = tokio::time::sleep(TICK) => false,
                () = deps.bans.changed() => true,
            };
        }
    })
}

/// The add jobs a stop left unfinished, run again.
async fn resume(pool: &PgPool, deps: &HostBanDeps) {
    let ids = match store::unmatched(pool).await {
        Ok(ids) => ids,
        Err(error) => {
            tracing::warn!(event = "host_ban_resume_failed", %error, "reading unfinished host ban jobs failed");
            return;
        }
    };
    for id in ids {
        deps.bans.set_finding(id, true);
        let (pool, bans) = (pool.clone(), deps.bans.clone());
        tokio::spawn(async move {
            if let Err(error) = store::add_job(&pool, &bans, id).await {
                tracing::warn!(event = "host_ban_add_job_failed", id, %error, "finding a host ban's accounts failed; the next start tries again");
            }
        });
    }
}

/// Queue a `host ban remove` by the system account for each expired entry
/// with none waiting.
async fn expire(pool: &PgPool) -> Result<(), sqlx::Error> {
    for id in store::expired(pool).await? {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM admin_commands WHERE command = 'host ban remove' AND state IN ('queued', 'running') AND (args->>'id')::bigint = $1)",
        )
        .bind(id)
        .fetch_one(pool)
        .await?;
        if !waiting {
            crate::cli::dispatch::submit_as(pool, &AdminCommand::HostBanRemove { id, expired: true }, Some(SYSTEM_EXPIRY)).await?;
        }
    }
    Ok(())
}

/// Resolve the hosts Prism uses, for the address entries and "Blocked
/// now".
async fn resolve_services(deps: &HostBanDeps, services: &[(String, String)]) {
    let Some(lookup) = &deps.lookup else { return };
    if !deps.bans.load().any_connections() {
        return;
    }
    let mut addrs: HashMap<String, Vec<std::net::IpAddr>> = HashMap::new();
    for (_, url) in services {
        let Some(host) = ban_host(url) else { continue };
        if addrs.contains_key(&host) || host.parse::<std::net::IpAddr>().is_ok() {
            continue;
        }
        if let Some(ips) = addresses::resolve(lookup.as_ref(), &host).await {
            addrs.insert(host, ips);
        }
    }
    deps.bans.set_service_addrs(addrs);
}

/// Resolve again the PDS hosts whose addresses are older than the refresh
/// interval; for a host whose addresses changed while an address entry
/// with **accounts** is in force, its accounts are recomputed.
async fn refresh_pds_hosts(pool: &PgPool, deps: &HostBanDeps) -> Result<(), sqlx::Error> {
    let Some(lookup) = &deps.lookup else { return Ok(()) };
    let hosts: Vec<String> = sqlx::query_scalar("SELECT host FROM pds_host_addresses WHERE resolved_at IS NULL OR resolved_at < now() - make_interval(hours => $1)")
        .bind(i32::try_from(deps.settings.address_refresh_hours).unwrap_or(i32::MAX))
        .fetch_all(pool)
        .await?;
    let accounts = deps.bans.load().any_address_accounts();
    for host in hosts {
        let ips = addresses::resolve(lookup.as_ref(), &host).await;
        let moved = addresses::store_lookup(pool, &host, ips.as_deref()).await?;
        if moved && accounts {
            let n = addresses::recompute_host(pool, &deps.bans, &host).await?;
            tracing::info!(event = "host_ban_pds_moved", host, accounts = n, "a PDS host's addresses changed; its accounts' address bans were recomputed");
        }
    }
    if accounts {
        deps.bans.reload(pool).await?;
    }
    Ok(())
}
