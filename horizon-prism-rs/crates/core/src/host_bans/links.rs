//! Posts linking to a banned host: hidden as an operator
//! `!hide` hides a post.
//!
//! - The links read are the ones `post_search` keeps for every stored
//!   post: facet links and external embeds, `recordWithMedia`'s included,
//!   their hosts with every parent domain in `link_domains` (no leading
//!   `www.`) and the URLs in `link_urls`. No record is decoded.
//! - `*.x` matches a post whose `link_domains` holds `x`; a bare `a.x` only
//!   a link whose own host is `a.x`. A leading `www.` is stripped from
//!   patterns and link hosts alike.
//! - The gate collapses such a post; label hydration gives a direct fetch
//!   a synthetic `!hide`, so apps collapse it; search leaves out the `*.`
//!   patterns' posts. Kryphocron and Umbrae posts are not decoded at ingest,
//!   so their links are not checked.

use std::collections::HashSet;

use sqlx::PgPool;

use super::HostBans;

/// The **links** patterns: the `*.` patterns' hosts, and the bare hosts,
/// each without a leading `www.`.
#[must_use]
pub fn patterns(bans: &HostBans) -> (Vec<String>, Vec<String>) {
    let set = bans.load();
    let strip = |h: &str| h.strip_prefix("www.").unwrap_or(h).to_string();
    let wild = set.link_patterns().iter().filter(|p| p.wildcard).map(|p| strip(&p.host)).collect();
    let bare = set.link_patterns().iter().filter(|p| !p.wildcard).map(|p| strip(&p.host)).collect();
    (wild, bare)
}

/// The posts among `subjects` (any URIs; others are skipped) that link to
/// a host a **links** entry bans: one indexed read of `post_search`.
///
/// # Errors
///
/// Database errors.
pub async fn hidden_posts(pool: &PgPool, bans: &HostBans, subjects: &[String]) -> Result<HashSet<String>, sqlx::Error> {
    if !bans.load().any_links() {
        return Ok(HashSet::new());
    }
    let posts: Vec<String> = subjects.iter().filter(|s| s.starts_with("at://") && s.split('/').nth(3) == Some("app.bsky.feed.post")).cloned().collect();
    if posts.is_empty() {
        return Ok(HashSet::new());
    }
    let (wild, bare) = patterns(bans);
    let found: Vec<String> = sqlx::query_scalar(
        "SELECT u.uri FROM unnest($1::text[]) u(uri) CROSS JOIN LATERAL ref_of(u.uri) r \
         JOIN post_search s ON s.author = r.author AND s.rkey = r.rkey \
         WHERE r.coll = 1 AND (s.link_domains && $2::text[] \
            OR (cardinality($3::text[]) > 0 AND EXISTS (SELECT 1 FROM unnest(s.link_urls) l \
                WHERE regexp_replace(ban_host_sql(l), '^www\\.', '') = ANY($3::text[]))))",
    )
    .bind(posts)
    .bind(&wild)
    .bind(&bare)
    .fetch_all(pool)
    .await?;
    Ok(found.into_iter().collect())
}
