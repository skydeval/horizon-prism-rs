//! Host bans: matching, the address parser, and the stored rows.

use std::net::IpAddr;

use super::store::{self, NewEntry};
use super::*;
use crate::test_support::{actors, fresh_db};

/// A fixed DNS answer.
struct Fixed(Vec<IpAddr>);

impl crate::net::resolver::HostLookup for Fixed {
    fn lookup(&self, _host: String) -> futures::future::BoxFuture<'static, Result<Vec<IpAddr>, crate::net::resolver::BoxError>> {
        let v = self.0.clone();
        Box::pin(async move { Ok(v) })
    }
}

/// A set holding these entries, stored straight in memory.
fn set_of(entries: Vec<Entry>) -> HostBans {
    let bans = HostBans::new();
    bans.store(BanSet::of(entries));
    bans
}

fn conn() -> Switches {
    Switches { connections: true, ..Switches::default() }
}

/// Outbound: a banned host fails on its first hop and on a redirect; a
/// host with one answer in a banned range fails its lookup, whatever its
/// other answers.
#[tokio::test]
async fn net_client_refuses_banned_hosts_and_ranges() {
    use crate::net::{Intent, NetClient, NetConfig, NetError, RequestOptions, BodyCap};
    let bans = set_of(vec![
        entry_of(1, Target::Host(HostPattern::parse("*.example.social").expect("p")), conn()),
        entry_of(2, Target::Address(parse_address("203.0.113.0/24").expect("net")), conn()),
    ]);
    let mut config = NetConfig::new("appview.example.com", "https://plc.directory");
    config.bans = bans.clone();
    let lookup = Fixed(vec!["198.51.100.1".parse().expect("ip"), "203.0.113.9".parse().expect("ip")]);
    let client = NetClient::with_lookup(&config, Intent::Public, lookup).expect("client");
    let options = RequestOptions::new(BodyCap::GET_RECORD);
    let first = client.get("https://pds.example.social/xrpc/x", &options).await;
    assert!(matches!(first, Err(NetError::HostBanned { ref host }) if host == "pds.example.social"), "{first:?}");
    assert!(matches!(client.check_url("https://example.social/"), Err(NetError::HostBanned { .. })), "the apex too");
    assert!(matches!(client.check_url("https://203.0.113.7/"), Err(NetError::HostBanned { .. })), "a literal address in the range");
    let ranged = client.get("https://dual.test/xrpc/x", &options).await;
    assert!(matches!(ranged, Err(NetError::HostBanned { .. })), "{ranged:?}");
    assert!(!NetError::HostBanned { host: "x".into() }.is_transient(), "settled, never retried as transient");
    assert!(bans.totals().fetch.load(std::sync::atomic::Ordering::Relaxed) >= 3);
}

/// Inbound: a typed range refuses; an account ban's range refuses a
/// request without a token and marks one with a token.
#[test]
fn inbound_verdicts() {
    use inbound::{Verdict, token_fragment, verdict};
    let mut from_ban = entry_of(2, Target::Address(parse_address("198.51.100.7").expect("net")), conn());
    from_ban.source_did = Some("did:plc:banned".into());
    let bans = set_of(vec![entry_of(1, Target::Address(parse_address("203.0.113.0/24").expect("net")), conn()), from_ban]);
    let ip = |s: &str| s.parse::<IpAddr>().expect("ip");
    assert_eq!(verdict(&bans, ip("203.0.113.5"), true), Verdict::Refuse);
    assert_eq!(verdict(&bans, ip("198.51.100.7"), false), Verdict::Refuse);
    assert_eq!(verdict(&bans, ip("198.51.100.7"), true), Verdict::Mark("did:plc:banned".into()));
    assert_eq!(verdict(&bans, ip("192.0.2.1"), true), Verdict::Pass);
    assert_eq!(verdict(&HostBans::new(), ip("203.0.113.5"), false), Verdict::Pass);
    // aud "did:web:appview.example.com#bsky_appview".
    use base64::Engine as _;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"aud":"did:web:appview.example.com#bsky_appview"}"#);
    assert_eq!(token_fragment(&format!("Bearer x.{payload}.y")).as_deref(), Some("bsky_appview"));
    assert_eq!(token_fragment("Bearer garbage"), None);
}

#[test]
fn hosts_normalise_and_match_as_the_table_says() {
    for (pattern, host, banned) in [
        ("pds.example.social", "pds.example.social", true),
        ("pds.example.social", "pds2.example.social", false),
        ("pds.example.social", "https://PDS.Example.Social:443/", true),
        ("pds.example.social", "pds.example.social.", true),
        ("*.example.social", "example.social", true),
        ("*.example.social", "a.b.example.social", true),
        ("*.example.social", "notexample.social", false),
        ("*.example.social", "example.social.evil.test", false),
        ("*.example.social", "wss://relay.example.social/xrpc/com.atproto.sync.subscribeRepos", true),
        ("*.example.social", "did:web:pds.example.social", true),
        ("*.example.social", "did:web:pds.example.social%3A8080", true),
        ("*.example.social", "did:web:example.social:user:alice", true),
    ] {
        assert_eq!(ban_matches(pattern, host), banned, "{pattern} vs {host}");
    }
    assert_eq!(ban_host("did:web:Example.Social%3A3000"), Some("example.social".into()));
    assert_eq!(ban_host("https://user@pds.example.social:8443/x?y#z"), Some("pds.example.social".into()));
    assert_eq!(ban_host(""), None);
    assert_eq!(HostPattern::parse(" *.Example.Social. ").map(|p| p.text()), Some("*.example.social".into()));
    assert_eq!(HostPattern::parse("*.*.example.social"), None);
}

#[test]
fn addresses_parse_canonically() {
    assert_eq!(parse_address("203.0.113.7").map(|n| n.to_string()), Ok("203.0.113.7/32".into()));
    assert_eq!(parse_address("203.0.113.0/24").map(|n| n.to_string()), Ok("203.0.113.0/24".into()));
    assert_eq!(parse_address("2001:db8::/32").map(|n| n.to_string()), Ok("2001:db8::/32".into()));
    assert_eq!(parse_address("::ffff:203.0.113.7").map(|n| n.to_string()), Ok("203.0.113.7/32".into()));
    assert!(parse_address("203.0.113.7/24").expect_err("host bits").contains("Did you mean 203.0.113.0/24?"));
    assert!(parse_address("pds.example.social").is_err());
    assert!(looks_like_address("203.0.113.0/24") && looks_like_address("2001:db8::1") && !looks_like_address("*.example.social"));
    let ip: IpAddr = "::ffff:203.0.113.9".parse().expect("ip");
    let e = entry_of(1, Target::Address(parse_address("203.0.113.0/24").expect("net")), Switches { connections: true, ..Switches::default() });
    let set = BanSet::of(vec![e]);
    assert!(set.connection_address(ip), "an IPv4-mapped address matches as IPv4");
    assert!(!set.connection_address("198.51.100.1".parse().expect("ip")));
}

fn entry_of(id: i64, target: Target, switches: Switches) -> Entry {
    let pattern = match &target {
        Target::Host(p) => p.text(),
        Target::Address(n) => n.to_string(),
    };
    Entry { id, target, pattern, switches, note: String::new(), added_by: "did:plc:op".into(), added_at: Utc::now(), expires_at: None, source_did: None, matched_at: None }
}

fn host_entry(pattern: &str, switches: Switches) -> NewEntry {
    NewEntry {
        target: Target::Host(HostPattern::parse(pattern).expect("pattern")),
        switches,
        note: String::new(),
        added_by: "did:plc:op".into(),
        expires_at: None,
        source_did: None,
    }
}

const ALL: Switches = Switches { accounts: true, connections: true, links: true };

async fn add(pool: &sqlx::PgPool, new: &NewEntry) -> i64 {
    let mut conn = pool.acquire().await.expect("conn");
    store::insert(&mut conn, new).await.expect("insert").expect("new")
}

async fn banned(pool: &sqlx::PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT did FROM host_banned_accounts ORDER BY did").fetch_all(pool).await.expect("banned")
}

#[tokio::test]
async fn the_add_job_matches_pds_handle_and_did_web_and_a_lift_clears_them() {
    let Some(db) = fresh_db("host_bans_add_job").await else { return };
    let p = &db.pool;
    actors::put(p, "did:plc:a", &[("pds_endpoint", "'https://pds.example.social'"), ("handle", "'alice.test'")]).await;
    actors::put(p, "did:plc:b", &[("pds_endpoint", "'https://pds.other.test'"), ("handle", "'bob.example.social'")]).await;
    actors::put(p, "did:web:example.social", &[("pds_endpoint", "'https://pds.other.test'")]).await;
    actors::put(p, "did:plc:c", &[("pds_endpoint", "'https://pds.other.test'"), ("handle", "'carol.notexample.social'")]).await;
    let bans = HostBans::new();
    let id = add(p, &host_entry("*.example.social", ALL)).await;
    assert_eq!(store::add_job(p, &bans, id).await.expect("job"), 3);
    assert_eq!(banned(p).await, ["did:plc:a", "did:plc:b", "did:web:example.social"]);
    assert!(bans.is_banned("did:plc:a") && !bans.is_banned("did:plc:c"));
    let reasons = store::reasons(p, "did:plc:b").await.expect("reasons");
    assert_eq!(reasons, [("*.example.social".to_string(), "handle".to_string())]);
    // The view takes them down, marked as a host ban.
    let origin: Vec<(String, String)> = sqlx::query_as("SELECT val, origin FROM enforced_labels WHERE subject = 'did:plc:a'").fetch_all(p).await.expect("view");
    assert_eq!(origin, [("!takedown".to_string(), "host-ban".to_string())]);
    // A second entry covering one of them: the lift keeps it banned.
    let other = add(p, &host_entry("pds.example.social", Switches { accounts: true, ..Switches::default() })).await;
    store::add_job(p, &bans, other).await.expect("job");
    let removed = store::remove(p, &[id]).await.expect("remove");
    assert_eq!(removed[0].lifted, ["did:plc:b", "did:web:example.social"]);
    assert_eq!(banned(p).await, ["did:plc:a"]);
    db.drop_db().await;
}

#[tokio::test]
async fn a_recompute_follows_the_account_and_a_lift_stops_the_job() {
    let Some(db) = fresh_db("host_bans_recompute").await else { return };
    let p = &db.pool;
    actors::put(p, "did:plc:a", &[("pds_endpoint", "'https://pds.example.social'"), ("handle", "'handle.invalid'")]).await;
    let bans = HostBans::new();
    let id = add(p, &host_entry("pds.example.social", Switches { accounts: true, ..Switches::default() })).await;
    store::add_job(p, &bans, id).await.expect("job");
    bans.reload(p).await.expect("reload");
    assert!(bans.is_banned("did:plc:a"));
    // Moved away: no longer banned.
    sqlx::query(&actors::update_sql("did:plc:a", "pds_endpoint = 'https://pds.other.test'")).execute(p).await.expect("move");
    let r = store::recompute_logged(p, &bans, "did:plc:a", None).await.expect("recompute");
    assert_eq!(r, store::Recomputed { before: true, after: false });
    assert!(!bans.is_banned("did:plc:a") && banned(p).await.is_empty());
    // A claimed handle under a banned domain bans, verified or not.
    let wild = add(p, &host_entry("*.example.social", Switches { accounts: true, ..Switches::default() })).await;
    bans.reload(p).await.expect("reload");
    let r = store::recompute_logged(p, &bans, "did:plc:a", Some("alice.example.social")).await.expect("recompute");
    assert!(r.after && bans.is_banned("did:plc:a"));
    // A job whose entry is gone stops at once.
    store::remove(p, &[wild]).await.expect("remove");
    assert_eq!(store::add_job(p, &bans, wild).await.expect("job"), 0);
    db.drop_db().await;
}

#[tokio::test]
async fn the_batched_job_finds_what_one_query_finds() {
    let Some(db) = fresh_db("host_bans_batches").await else { return };
    let p = &db.pool;
    for i in 0..30 {
        let host = if i % 3 == 0 { "pds.example.social" } else { "pds.other.test" };
        actors::put(p, &format!("did:plc:x{i:02}"), &[("pds_endpoint", &format!("'https://{host}'"))]).await;
    }
    let id = add(p, &host_entry("*.example.social", Switches { accounts: true, ..Switches::default() })).await;
    store::add_job(p, &HostBans::new(), id).await.expect("job");
    let one: Vec<String> = sqlx::query_scalar("SELECT d.did FROM actors a JOIN dids d ON d.id = a.id WHERE ban_host_sql(a.pds_endpoint) = 'pds.example.social' ORDER BY d.did")
        .fetch_all(p)
        .await
        .expect("one");
    assert_eq!(banned(p).await, one);
    assert_eq!(one.len(), 10);
    let sql: Option<String> = sqlx::query_scalar("SELECT ban_host_sql('did:web:Pds.Example.Social%3A8080')").fetch_one(p).await.expect("fn");
    assert_eq!(sql.as_deref(), Some("pds.example.social"));
    let sql: Option<String> = sqlx::query_scalar("SELECT ban_host_sql('https://PDS.example.social.:443/xrpc')").fetch_one(p).await.expect("fn");
    assert_eq!(sql.as_deref(), Some("pds.example.social"));
    db.drop_db().await;
}

/// A caller Prism has never stored, on a banned PDS, is covered by its
/// cached document; a cache miss lets it through.
#[tokio::test]
async fn an_unstored_caller_is_read_from_the_identity_cache() {
    let Some(db) = fresh_db("host_bans_unstored_caller").await else { return };
    let p = &db.pool;
    let bans = HostBans::new();
    add(p, &host_entry("pds.example.social", Switches { accounts: true, ..Switches::default() })).await;
    bans.reload(p).await.expect("reload");
    let settings = crate::identity::IdentitySettings { plc_url: "https://plc.directory".into(), fresh: std::time::Duration::from_secs(3600), stale_max: std::time::Duration::from_secs(86_400) };
    let cache = crate::identity::DidCache::new(p.clone(), settings);
    let doc = serde_json::json!({
        "id": "did:plc:stranger",
        "alsoKnownAs": ["at://stranger.test"],
        "service": [{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": "https://pds.example.social"}]
    });
    cache.store("did:plc:stranger", crate::identity::CachedDoc { doc: std::sync::Arc::new(doc), fetched_at: Utc::now() }, false).await.expect("store");
    assert!(!caller_covered(&bans, "did:plc:stranger").await, "no cache set: let through");
    bans.set_identity(cache);
    assert!(caller_covered(&bans, "did:plc:stranger").await);
    assert!(!caller_covered(&bans, "did:plc:unknown").await, "a miss lets it through");
    db.drop_db().await;
}

/// Links: an external embed, a facet link and a `recordWithMedia` link to
/// a host under a `*.` pattern are found; a bare pattern matches only its
/// own host, `www.` ignored; other posts are not.
#[tokio::test]
async fn posts_linking_to_a_banned_host_are_found() {
    let Some(db) = fresh_db("host_bans_links").await else { return };
    let p = &db.pool;
    let a = "did:plc:linker";
    let at = "2026-09-26T12:00:00.000Z";
    let embed = serde_json::json!({"$type": "app.bsky.feed.post", "text": "look", "createdAt": at,
        "embed": {"$type": "app.bsky.embed.external", "external": {"uri": "https://sub.example.social/page", "title": "t", "description": "d"}}});
    let facet = serde_json::json!({"$type": "app.bsky.feed.post", "text": "here", "createdAt": at,
        "facets": [{"index": {"byteStart": 0, "byteEnd": 4}, "features": [{"$type": "app.bsky.richtext.facet#link", "uri": "https://www.blocked.test/x"}]}]});
    let media = serde_json::json!({"$type": "app.bsky.feed.post", "text": "rwm", "createdAt": at,
        "embed": {"$type": "app.bsky.embed.recordWithMedia",
                  "record": {"$type": "app.bsky.embed.record", "record": {"uri": "at://did:plc:x/app.bsky.feed.post/3kq", "cid": "bafyx"}},
                  "media": {"$type": "app.bsky.embed.external", "external": {"uri": "https://example.social", "title": "t", "description": "d"}}}});
    let other = serde_json::json!({"$type": "app.bsky.feed.post", "text": "fine", "createdAt": at,
        "embed": {"$type": "app.bsky.embed.external", "external": {"uri": "https://sub.blocked.test/", "title": "t", "description": "d"}}});
    let uris = [
        crate::test_support::posts::put(p, a, "3klinka22222", &embed, None).await,
        crate::test_support::posts::put(p, a, "3klinkb22222", &facet, None).await,
        crate::test_support::posts::put(p, a, "3klinkc22222", &media, None).await,
        crate::test_support::posts::put(p, a, "3klinkd22222", &other, None).await,
    ];
    let links = Switches { links: true, ..Switches::default() };
    let bans = set_of(vec![
        entry_of(1, Target::Host(HostPattern::parse("*.example.social").expect("p")), links),
        entry_of(2, Target::Host(HostPattern::parse("www.blocked.test").expect("p")), links),
    ]);
    let found = links::hidden_posts(p, &bans, &uris).await.expect("links");
    assert!(found.contains(&uris[0]) && found.contains(&uris[1]) && found.contains(&uris[2]), "{found:?}");
    assert!(!found.contains(&uris[3]), "a bare pattern is its own host only: {found:?}");
    assert!(links::hidden_posts(p, &HostBans::new(), &uris).await.expect("none").is_empty());
    assert_eq!(links::patterns(&bans), (vec!["example.social".to_string()], vec!["blocked.test".to_string()]));
    db.drop_db().await;
}

/// Remembered addresses: a direct call is recorded, one from the caller's
/// PDS address is not, nor one whose PDS host is unknown; a new account
/// on a banned account's address is flagged; shared nets are found; a
/// deleted account's rows go.
#[tokio::test]
async fn remembered_addresses_record_direct_calls_and_flag_returns() {
    use addresses::{Recorder, WriterDeps, net_of, record};
    let Some(db) = fresh_db("host_bans_remembered").await else { return };
    let p = &db.pool;
    let (banned, new) = ("did:plc:bannedaccount", "did:plc:newaccount");
    for d in [banned, new] {
        actors::put(p, d, &[("pds_endpoint", "'https://pds.example.social'")]).await;
    }
    let pds: Vec<IpAddr> = vec!["198.51.100.1".parse().expect("ip")];
    addresses::store_lookup(p, "pds.example.social", Some(pds.as_slice())).await.expect("pds");
    let deps = WriterDeps { pool: p.clone(), bans: HostBans::new(), lookup: None, identity: None };
    let ip = |s: &str| net_of(s.parse::<IpAddr>().expect("ip"));
    assert!(!record(&deps, banned, ip("198.51.100.1")).await.expect("proxied"), "from its PDS: proxied");
    assert!(!record(&deps, "did:plc:nobodyhere", ip("203.0.113.5")).await.expect("unknown"), "no PDS host known");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, '!takedown')").bind(banned).execute(p).await.expect("ban");
    assert!(record(&deps, banned, ip("203.0.113.5")).await.expect("direct"));
    assert!(record(&deps, new, ip("203.0.113.5")).await.expect("direct"));
    let flags: Vec<(String, String)> = sqlx::query_as("SELECT banned_did, kind FROM returning_accounts").fetch_all(p).await.expect("flags");
    assert_eq!(flags, [(banned.to_string(), "same_address".to_string())]);
    assert_eq!(net_of("2001:db8::1".parse().expect("v6")).to_string(), "2001:db8::/64");
    // Shared: more than five accounts on one net.
    for i in 0..6 {
        let d = format!("did:plc:crowd{i}");
        actors::put(p, &d, &[("pds_endpoint", "'https://pds.example.social'")]).await;
        record(&deps, &d, ip("192.0.2.9")).await.expect("crowd");
    }
    let (recorder, _rx) = Recorder::new();
    assert_eq!(recorder.reload_shared(p, &crate::config::HostBansConfig::default()).await.expect("shared"), 1);
    assert!(recorder.is_shared(&ip("192.0.2.9")) && !recorder.is_shared(&ip("203.0.113.5")));
    // Deleted: both sides go.
    let mut conn = p.acquire().await.expect("conn");
    addresses::forget(&mut conn, banned).await.expect("forget");
    drop(conn);
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM returning_accounts").fetch_one(p).await.expect("count");
    assert_eq!(left, 0);
    assert_eq!(addresses::clean(p, 30).await.expect("clean"), 0, "nothing old yet");
    db.drop_db().await;
}

#[tokio::test]
async fn an_address_entry_bans_the_accounts_whose_pds_resolves_into_it() {
    let Some(db) = fresh_db("host_bans_address_accounts").await else { return };
    let p = &db.pool;
    actors::put(p, "did:plc:a", &[("pds_endpoint", "'https://pds.example.social'")]).await;
    actors::put(p, "did:plc:b", &[("pds_endpoint", "'https://pds.other.test'")]).await;
    let a: Vec<IpAddr> = vec!["203.0.113.7".parse().expect("ip")];
    let b: Vec<IpAddr> = vec!["198.51.100.7".parse().expect("ip")];
    addresses::store_lookup(p, "pds.example.social", Some(a.as_slice())).await.expect("a");
    addresses::store_lookup(p, "pds.other.test", Some(b.as_slice())).await.expect("b");
    let bans = HostBans::new();
    let id = add(
        p,
        &NewEntry { target: Target::Address(parse_address("203.0.113.0/24").expect("net")), ..host_entry("x.test", Switches { accounts: true, ..Switches::default() }) },
    )
    .await;
    store::add_job(p, &bans, id).await.expect("job");
    assert_eq!(banned(p).await, ["did:plc:a"]);
    // Resolved elsewhere: a recompute unbans it.
    assert!(addresses::store_lookup(p, "pds.example.social", Some(b.as_slice())).await.expect("moved"));
    bans.reload(p).await.expect("reload");
    let r = store::recompute_logged(p, &bans, "did:plc:a", None).await.expect("recompute");
    assert!(!r.after);
    db.drop_db().await;
}
