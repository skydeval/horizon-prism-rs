//! The admin UI end to end over HTTP, with a stub identity
//! and a stub authorization server behind the `FetchHandler` seam, served
//! through `xrpc::router::finalize` as `serve` composes it.

// The live feed.
mod feed;
// The settings pages and All settings.
mod settings_pages;
// Health, Jobs, Problems, Blocks and Home's tiles.
mod health_pages;
// Stats and the fullest-disk tile.
mod stats_pages;
// Labels, Look up and the per-member actions.
mod s5_pages;
// Appearance, the menu's order and the product name.
mod appearance_pages;
// About this server and the lexicons it serves.
mod instance_pages;
// The sidebar, the page names, the redirects from old addresses, where
// Cancel goes, and the tables' cells.
mod frame_pages;
// Settings on their feature pages, the one save, and Look up's Refract
// state.
mod settings_homes;
// The moderation services on Labels, Health and Look up.
mod moderation_pages;
// Breadcrumbs and the way back, where every action lands, notices, drafts,
// sections and the sign-in's return.
mod nav_pages;
// The moderation services' label definitions on Labels.
mod definitions_pages;
// Look up's label cards.
mod lookup_labels_pages;
// Verification's badge designer.
mod badge_pages;
// Music's Amp list.
mod music_pages;
// Request limits' Raised limits list.
mod raised_limits_pages;
// The Umbrae page's ban list.
mod umbrae_bans_pages;
// Accounts by handle on every page.
mod handles_pages;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use proto_blue::common::fetch::{FetchError, FetchHandler, HttpHeaders, HttpMethod, HttpRequest, HttpResponse};
use reqwest::header::{HeaderMap as RHeaders, LOCATION, SET_COOKIE};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::net::TcpListener;

use super::operators::OperatorIdentity;
use super::*;
use crate::aggregations::ScopeSets;
use crate::config::ScopePolicy;
use crate::identity::DidDocInfo;
use crate::kryphocron_glue::jwt::tests::{StubFetcher, verifier};
use crate::test_support::{TestDb, fresh_db};
use crate::xrpc::router::{FinalConfig, finalize_with};
use crate::xrpc::{AppState, RateLimits};

const HOST: &str = "prism.example.com";
const AS: &str = "https://as.example.com";
const PDS: &str = "https://pds.example.com";
const OTHER_PDS: &str = "https://other.example.net";
const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const CAROL: &str = "did:plc:cccccccccccccccccccccccc";

/// DID documents and handles, changeable mid-test.
#[derive(Default)]
struct StubIdentity {
    endpoints: Mutex<HashMap<String, String>>,
    handles: Mutex<HashMap<String, String>>,
    /// The handle each DID's document claims.
    claims: Mutex<HashMap<String, String>>,
    fail: AtomicBool,
    fresh_calls: Mutex<usize>,
}

impl StubIdentity {
    fn set(&self, did: &str, endpoint: &str) {
        self.endpoints.lock().expect("lock").insert(did.to_string(), endpoint.to_string());
    }
    fn calls(&self) -> usize {
        *self.fresh_calls.lock().expect("lock")
    }
}

#[async_trait]
impl OperatorIdentity for StubIdentity {
    async fn resolve_handle(&self, handle: &str) -> Option<String> {
        self.handles.lock().expect("lock").get(handle).cloned()
    }
    async fn resolve_fresh(&self, did: &str) -> Result<DidDocInfo, String> {
        *self.fresh_calls.lock().expect("lock") += 1;
        if self.fail.load(Ordering::SeqCst) {
            return Err("resolution failed".into());
        }
        let endpoint = self.endpoints.lock().expect("lock").get(did).cloned().ok_or("not found")?;
        Ok(DidDocInfo { pds_endpoint: Some(endpoint), claimed_handle: self.claims.lock().expect("lock").get(did).cloned() })
    }
}

/// An authorization server for every PDS, answering in process. It
/// records every URL asked; the token's `sub` is set by the test.
#[derive(Default)]
struct StubAs {
    requests: Mutex<Vec<String>>,
    sub: Mutex<String>,
}

impl StubAs {
    fn asked(&self, prefix: &str) -> bool {
        self.requests.lock().expect("lock").iter().any(|u| u.starts_with(prefix))
    }
}

fn json_response(status: u16, body: &Value) -> HttpResponse {
    let mut headers = HttpHeaders::new();
    headers.insert("content-type".into(), "application/json".into());
    HttpResponse { status, headers, body: body.to_string().into_bytes() }
}

#[async_trait]
impl FetchHandler for StubAs {
    async fn fetch(&self, req: HttpRequest) -> Result<HttpResponse, FetchError> {
        self.requests.lock().expect("lock").push(req.url.clone());
        let url = req.url.as_str();
        if let Some(pds) = url.strip_suffix("/.well-known/oauth-protected-resource") {
            return Ok(json_response(200, &json!({ "resource": pds, "authorization_servers": [AS] })));
        }
        Ok(match (req.method, url.strip_prefix(AS)) {
            (HttpMethod::Get, Some("/.well-known/oauth-authorization-server")) => json_response(
                200,
                &json!({
                    "issuer": AS,
                    "authorization_endpoint": format!("{AS}/oauth/authorize"),
                    "token_endpoint": format!("{AS}/oauth/token"),
                    "pushed_authorization_request_endpoint": format!("{AS}/oauth/par"),
                    "revocation_endpoint": format!("{AS}/oauth/revoke"),
                    "authorization_response_iss_parameter_supported": true,
                }),
            ),
            (HttpMethod::Post, Some("/oauth/par")) => json_response(201, &json!({ "request_uri": "urn:ietf:params:oauth:request_uri:stub", "expires_in": 60 })),
            (HttpMethod::Post, Some("/oauth/token")) => json_response(
                200,
                &json!({ "access_token": "at", "token_type": "DPoP", "scope": "atproto", "sub": self.sub.lock().expect("lock").clone() }),
            ),
            (HttpMethod::Post, Some("/oauth/revoke")) => json_response(200, &json!({})),
            _ => json_response(404, &json!({ "error": "not_found" })),
        })
    }
}

struct Harness {
    db: TestDb,
    base: String,
    identity: Arc<StubIdentity>,
    oauth: Arc<StubAs>,
    code_file: PathBuf,
    hub: live::Hub,
    shutdown: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    served: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The endpoint counters the stats page reads.
    usage: usage::Usage,
    /// The live settings the pages read.
    live: settings::LiveSettings,
    /// The in-memory scope sets the pages read.
    scope: ScopeState,
    _drainer: Box<dyn Send>,
}

impl Harness {
    fn pool(&self) -> &PgPool {
        &self.db.pool
    }
}

/// The live feed's timings, shortened for tests.
fn quick() -> live::Timing {
    live::Timing {
        check: Duration::from_millis(300),
        renew: Duration::from_secs(1800),
        reserve: Duration::from_secs(10),
        batch: Duration::from_millis(100),
        counts: Duration::from_millis(500),
        keepalive: Duration::from_secs(15),
    }
}

async fn harness(name: &str) -> Option<Harness> {
    harness_with(name, quick(), true).await
}

async fn harness_with(name: &str, timing: live::Timing, snippets: bool) -> Option<Harness> {
    harness_full(name, timing, snippets, health::HealthInputs::default()).await
}

async fn harness_full(name: &str, timing: live::Timing, snippets: bool, inputs: health::HealthInputs) -> Option<Harness> {
    harness_config(name, timing, snippets, inputs, test_support::no_auto_join()).await
}

/// [`harness_full`] over the configuration `file`.
async fn harness_config(name: &str, timing: live::Timing, snippets: bool, inputs: health::HealthInputs, file: crate::config::FileConfig) -> Option<Harness> {
    harness_settings(name, timing, snippets, inputs, settings::SettingsContext::from_file(file)).await
}

/// [`harness`] for a Prism run under a supervisor, which can restart itself.
async fn harness_supervised(name: &str) -> Option<Harness> {
    let file = test_support::no_auto_join();
    let live = settings::LiveSettings::new(&file);
    let env = settings::EnvFacts { public_hostname: HOST.to_string(), supervised: true, secrets: Vec::new() };
    let ctx = settings::SettingsContext::new(file.clone(), file, toml::Table::new(), live, env, None);
    harness_settings(name, quick(), true, health::HealthInputs::default(), ctx).await
}

/// [`harness_full`] over the settings `ctx`.
async fn harness_settings(name: &str, timing: live::Timing, snippets: bool, inputs: health::HealthInputs, ctx: settings::SettingsContext) -> Option<Harness> {
    harness_waiting(name, timing, snippets, inputs, ctx, Duration::ZERO).await
}

/// [`harness_settings`], an action waiting up to `wait` for its command
/// (none: the tests have no executor).
async fn harness_waiting(name: &str, timing: live::Timing, snippets: bool, inputs: health::HealthInputs, ctx: settings::SettingsContext, wait: Duration) -> Option<Harness> {
    harness_built(name, timing, snippets, inputs, ctx, wait, |admin, _| admin).await
}

/// [`harness`], the admin state given what Look up asks outside Prism
/// (`build` adds it) before it is served.
async fn harness_lookup(name: &str, build: impl FnOnce(AdminState, &PgPool) -> AdminState) -> Option<Harness> {
    let ctx = settings::SettingsContext::from_file(test_support::no_auto_join());
    harness_built(name, quick(), true, health::HealthInputs::default(), ctx, Duration::ZERO, build).await
}

/// [`harness_waiting`], the admin state passed through `build`.
#[allow(clippy::too_many_arguments)]
async fn harness_built(
    name: &str,
    timing: live::Timing,
    snippets: bool,
    inputs: health::HealthInputs,
    ctx: settings::SettingsContext,
    wait: Duration,
    build: impl FnOnce(AdminState, &PgPool) -> AdminState,
) -> Option<Harness> {
    let db = fresh_db(name).await?;
    let identity = Arc::new(StubIdentity::default());
    let oauth = Arc::new(StubAs::default());
    let dir = std::env::temp_dir().join(format!("hprs-admin-{}", rand::random::<u32>()));
    std::fs::create_dir_all(&dir).expect("dir");
    let code_file = setup_code::file_path(&dir);
    let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000);
    let settings = AdminSettings {
        public_hostname: HOST.to_string(),
        // The test client is the "proxy", so forwarded addresses count.
        trusted_proxy: "127.0.0.1".parse().expect("ip"),
        session_idle: Duration::from_secs(28_800),
        session_max: Duration::from_secs(604_800),
        setup_code_file: code_file.clone(),
        settings: ctx,
        disks: stats::DiskPaths { data: dir.clone(), postgres: dir.clone(), redis: dir.join("no-redis-volume") },
    };
    let live_settings = settings.settings.live.clone();
    let hub = live::Hub::with_timing(snippets, timing);
    let usage = usage::Usage::default();
    let admin = AdminState::new(
        db.pool.clone(),
        scope.clone(),
        Arc::clone(&identity) as Arc<dyn OperatorIdentity>,
        Arc::clone(&oauth) as Arc<dyn FetchHandler>,
        settings,
        hub.clone(),
    )
    .with_health(inputs)
    .with_usage(usage.clone())
    .with_command_wait(wait);
    let admin = build(admin, &db.pool);
    let (auth, drainer) = verifier(StubFetcher::default(), 10, 4);
    let app = AppState {
        hydrator: crate::hydration::testing::hydrator(&db.pool, ScopeSets::default()),
        auth: Arc::new(auth),
        limits: RateLimits::new(),
        enroller: None,
        trusted_proxy: "127.0.0.1".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
    };
    let routes = finalize_with(router(admin), app, FinalConfig { not_ready_retry_secs: 5, public: Default::default() }, usage.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let closing = hub.clone();
    // As `serve` composes it: the hub closes when shutdown begins.
    let served = tokio::spawn(async move {
        axum::serve(listener, routes.into_make_service_with_connect_info::<SocketAddr>())
            .with_graceful_shutdown(async move {
                let _ = rx.await;
                closing.close();
            })
            .await
            .expect("serve");
    });
    Some(Harness {
        db,
        base: format!("http://{addr}"),
        identity,
        oauth,
        code_file,
        hub,
        shutdown: Mutex::new(Some(tx)),
        served: Mutex::new(Some(served)),
        usage,
        scope,
        live: live_settings,
        _drainer: Box::new(drainer),
    })
}

/// A browser: no redirects followed, cookies kept by hand.
struct Browser {
    http: reqwest::Client,
    cookies: Mutex<HashMap<String, String>>,
    forwarded_for: Option<String>,
}

struct Page {
    status: u16,
    headers: RHeaders,
    body: String,
}

/// A page's `Retry-After`, in seconds.
fn retry_after(page: &Page) -> Option<u64> {
    page.headers.get("retry-after")?.to_str().ok()?.parse().ok()
}

impl Browser {
    fn new() -> Self {
        Self::from_address(None)
    }

    fn from_address(addr: Option<&str>) -> Self {
        Self {
            http: reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build().expect("client"),
            cookies: Mutex::new(HashMap::new()),
            forwarded_for: addr.map(str::to_string),
        }
    }

    fn cookie_header(&self) -> String {
        self.cookies.lock().expect("lock").iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("; ")
    }

    fn cookie(&self, name: &str) -> Option<String> {
        self.cookies.lock().expect("lock").get(name).cloned()
    }

    fn keep(&self, headers: &RHeaders) {
        for v in headers.get_all(SET_COOKIE) {
            let v = v.to_str().expect("cookie");
            let pair = v.split(';').next().expect("pair");
            let (k, val) = pair.split_once('=').expect("k=v");
            let mut jar = self.cookies.lock().expect("lock");
            if val.is_empty() {
                jar.remove(k);
            } else {
                jar.insert(k.to_string(), val.to_string());
            }
        }
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Page {
        let mut req = req.header("cookie", self.cookie_header());
        if let Some(a) = &self.forwarded_for {
            req = req.header("x-forwarded-for", a);
        }
        let r = req.send().await.expect("request");
        let status = r.status().as_u16();
        let headers = r.headers().clone();
        self.keep(&headers);
        Page { status, headers, body: r.text().await.expect("body") }
    }

    async fn get(&self, url: &str) -> Page {
        self.send(self.http.get(url)).await
    }

    async fn post(&self, url: &str, form: &[(&str, &str)]) -> Page {
        self.send(self.http.post(url).form(form)).await
    }

    async fn post_with(&self, url: &str, form: &[(&str, &str)], origin: &str) -> Page {
        self.send(self.http.post(url).header("origin", origin).form(form)).await
    }
}

/// The value of a hidden field in a page.
fn field(body: &str, name: &str) -> Option<String> {
    let at = body.find(&format!("name=\"{name}\" value=\""))?;
    let rest = &body[at + name.len() + 15..];
    Some(rest[..rest.find('"')?].to_string())
}

async fn latest_state(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT state FROM admin_oauth_states ORDER BY created_at DESC LIMIT 1").fetch_one(pool).await.expect("state")
}

/// The newest command's own page: an action returns to its form's page,
/// so a test that reads the command page goes there itself.
async fn newest_command_page(pool: &PgPool) -> String {
    let id: i64 = sqlx::query_scalar("SELECT max(id) FROM admin_commands").fetch_one(pool).await.expect("id");
    format!("/admin/commands/{id}")
}

/// Where an action returned: its `Location` without the return's own pairs
/// and fragment.
fn returned_to(page: &Page) -> String {
    let loc = page.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default();
    menu::without_params(loc.split('#').next().unwrap_or_default(), crate::admin::auth::RETURN_PARAMS)
}

/// A refused form comes back to its page with a draft: that page, as the
/// browser follows it.
async fn refused_page(b: &Browser, base: &str, page: &Page) -> Page {
    assert_eq!(page.status, 303, "{}", page.body);
    let loc = page.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    assert!(loc.contains("draft="), "{loc}");
    tokio::time::sleep(Duration::from_millis(120)).await;
    b.get(&format!("{base}{}", loc.split('#').next().unwrap_or_default())).await
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect(sql)
}

/// Start setup with `code` as `input`; the continuation page.
async fn start_setup(h: &Harness, b: &Browser, code: &str, input: &str) -> Page {
    let form = b.get(&format!("{}/admin/setup", h.base)).await;
    assert_eq!(form.status, 200, "{}", form.body);
    let presession = field(&form.body, "presession").expect("presession");
    b.post(&format!("{}/admin/setup", h.base), &[("code", code), ("input", input), ("presession", &presession)]).await
}

async fn callback(h: &Harness, b: &Browser, state: &str, iss: &str) -> Page {
    b.get(&format!("{}/admin/oauth/callback?state={state}&code=c0de&iss={iss}", h.base)).await
}

/// Setup as `did` on `PDS`, completed; returns the signed-in browser.
async fn complete_setup(h: &Harness, did: &str) -> Browser {
    h.identity.set(did, PDS);
    let open = setup_code::at_startup(h.pool(), &h.code_file).await.expect("code").expect("open");
    let b = Browser::new();
    let page = start_setup(h, &b, &open.code, did).await;
    assert_eq!(page.status, 200, "{}", page.body);
    *h.oauth.sub.lock().expect("lock") = did.to_string();
    let state = latest_state(h.pool()).await;
    let done = callback(h, &b, &state, AS).await;
    assert_eq!(done.status, 200, "{}", done.body);
    b
}

/// Sign in as an operator `did`; the browser and the continuation page of
/// the login POST.
async fn sign_in(h: &Harness, did: &str) -> (Browser, Page) {
    let b = Browser::new();
    let form = b.get(&format!("{}/admin/login", h.base)).await;
    let presession = field(&form.body, "presession").expect("presession");
    let page = b.post(&format!("{}/admin/login", h.base), &[("input", did), ("presession", &presession)]).await;
    if page.status == 200 {
        *h.oauth.sub.lock().expect("lock") = did.to_string();
        let state = latest_state(h.pool()).await;
        let done = callback(h, &b, &state, AS).await;
        assert_eq!(done.status, 200, "{}", done.body);
    }
    (b, page)
}

fn csrf_of(page: &Page) -> String {
    field(&page.body, "csrf").expect("csrf")
}

/// The admin's headers, with [`CSP`].
fn assert_admin_headers(page: &Page, what: &str) {
    assert_headers_with(&page.headers, what, CSP);
}

/// The admin's headers, with the expected policy.
fn assert_headers_with(headers: &RHeaders, what: &str, csp: &str) {
    let h = |n: &str| headers.get(n).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    assert_eq!(h("content-security-policy"), csp, "{what}");
    assert_eq!(h("x-frame-options"), "DENY", "{what}");
    assert_eq!(h("referrer-policy"), "same-origin", "{what}");
    assert_eq!(h("x-content-type-options"), "nosniff", "{what}");
    assert!(headers.get("access-control-allow-credentials").is_none(), "{what}");
}

/// The code's life across starts. The first start writes the row
/// (hash only) and the 0600 file; a restart keeps the same code; an expired
/// row, or a missing, damaged or mismatched file, yields a new one; with an
/// operator, the row and the file go and nothing is returned.
#[tokio::test]
async fn t_a1_setup_code_across_starts() {
    let Some(db) = fresh_db("admin_t_a1").await else {
        return;
    };
    let p = &db.pool;
    let dir = std::env::temp_dir().join(format!("hprs-a1-{}", rand::random::<u32>()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = setup_code::file_path(&dir);
    let first = setup_code::at_startup(p, &path).await.expect("start").expect("open");
    let stored: Vec<u8> = sqlx::query_scalar("SELECT code_hash FROM admin_setup_code").fetch_one(p).await.expect("row");
    assert_eq!(stored, setup_code::hash(&first.code).to_vec());
    assert!(!String::from_utf8_lossy(&stored).contains(&setup_code::normalize(&first.code)), "only the hash is stored");
    assert_eq!(setup_code::read_file(&path).as_deref(), Some(first.code.as_str()));
    let again = setup_code::at_startup(p, &path).await.expect("start").expect("open");
    assert_eq!(again.code, first.code, "kept across a restart");
    // Expired: a new code, and the old hash is gone.
    sqlx::query("UPDATE admin_setup_code SET expires_at = now() - interval '1 second'").execute(p).await.expect("expire");
    let renewed = setup_code::at_startup(p, &path).await.expect("start").expect("open");
    assert_ne!(renewed.code, first.code);
    let stored: Vec<u8> = sqlx::query_scalar("SELECT code_hash FROM admin_setup_code").fetch_one(p).await.expect("row");
    assert_ne!(stored, setup_code::hash(&first.code).to_vec(), "the old code no longer matches");
    // Missing, damaged, or another code: a new code each time, never empty.
    for damage in [None, Some(""), Some("prs-ABC"), Some("prs-00000-00000-00000-00000-000000")] {
        let before = setup_code::read_file(&path).expect("code");
        match damage {
            None => setup_code::delete_file(&path),
            Some(text) => std::fs::write(&path, text).expect("damage"),
        }
        let next = setup_code::at_startup(p, &path).await.expect("start").expect("open");
        assert!(setup_code::well_formed(&next.code));
        assert_ne!(next.code, before, "{damage:?}");
        assert_ne!(setup_code::normalize(&next.code), setup_code::normalize("prs-00000-00000-00000-00000-000000"));
    }
    // With an operator: row and file deleted, nothing printed.
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(ALICE).execute(p).await.expect("operator");
    assert_eq!(setup_code::at_startup(p, &path).await.expect("start"), None);
    assert_eq!(count(p, "SELECT count(*) FROM admin_setup_code").await, 0);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(&dir);
    db.drop_db().await;
}

/// A log capture for the current thread.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

/// The code is printed at start and again while no operator exists,
/// only in `admin_setup_code` lines; once an operator exists the reprint
/// stops and the file goes.
#[tokio::test]
async fn t_a1_reprint_and_only_one_line_carries_the_code() {
    let Some(db) = fresh_db("admin_t_a1_print").await else {
        return;
    };
    let capture = Capture::default();
    let subscriber = tracing_subscriber::fmt().json().with_writer(capture.clone()).with_max_level(tracing::Level::DEBUG).finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let dir = std::env::temp_dir().join(format!("hprs-a1p-{}", rand::random::<u32>()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = setup_code::file_path(&dir);
    let open = setup_code::at_startup(&db.pool, &path).await.expect("start").expect("open");
    setup_code::print(&open, HOST);
    let task = setup_code::spawn_reprint_every(db.pool.clone(), path.clone(), HOST.to_string(), Duration::from_millis(50));
    tokio::time::sleep(Duration::from_millis(400)).await;
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(ALICE).execute(&db.pool).await.expect("operator");
    tokio::time::timeout(Duration::from_secs(5), task).await.expect("the reprint stops").expect("task");
    assert!(!path.exists(), "the file goes once an operator exists");
    let log = String::from_utf8(capture.0.lock().expect("lock").clone()).expect("utf8");
    let lines: Vec<&str> = log.lines().filter(|l| l.contains(&open.code) || l.contains(&setup_code::normalize(&open.code))).collect();
    assert!(lines.len() >= 3, "printed at start and again: {log}");
    assert!(lines.iter().all(|l| l.contains("\"event\":\"admin_setup_code\"")), "{lines:?}");
    let _ = std::fs::remove_dir_all(&dir);
    db.drop_db().await;
}

/// Setup end to end with the stub authorization server.
#[tokio::test]
async fn t_a2_setup_flow() {
    let Some(h) = harness("admin_t_a2").await else {
        return;
    };
    let p = h.pool();
    h.identity.set(ALICE, PDS);
    let open = setup_code::at_startup(p, &h.code_file).await.expect("code").expect("open");
    // Before any operator: pages go to setup; metadata and the callback answer.
    let b = Browser::new();
    let home = b.get(&format!("{}/admin", h.base)).await;
    assert_eq!((home.status, home.headers.get(LOCATION).and_then(|v| v.to_str().ok())), (303, Some("/admin/setup")));
    assert_admin_headers(&home, "redirect");
    let meta = b.get(&format!("{}/admin/oauth/client-metadata.json", h.base)).await;
    assert_eq!(meta.status, 200);
    let meta: Value = serde_json::from_str(&meta.body).expect("json");
    assert_eq!(meta["client_id"], format!("https://{HOST}/admin/oauth/client-metadata.json"));
    assert_eq!(meta["redirect_uris"], json!([format!("https://{HOST}/admin/oauth/callback")]));
    assert_eq!((meta["scope"].as_str(), meta["dpop_bound_access_tokens"].as_bool()), (Some("atproto"), Some(true)));
    let bare = b.get(&format!("{}/admin/oauth/callback", h.base)).await;
    assert_eq!(bare.status, 400, "a page, not a redirect");
    // The form, the stylesheet, and the headers.
    let form = b.get(&format!("{}/admin/setup", h.base)).await;
    assert_admin_headers(&form, "setup form");
    assert_eq!(form.headers.get("cache-control").and_then(|v| v.to_str().ok()), Some("no-store, no-transform"));
    let css = b.get(&format!("{}{}", h.base, *CSS_HREF)).await;
    assert_eq!(css.status, 200);
    assert!(css.headers.get("cache-control").and_then(|v| v.to_str().ok()).is_some_and(|v| v.contains("max-age=31536000")));
    assert!(!form.body.contains("style="), "no inline styles");
    // Without the pre-session token, or from a foreign Origin: refused, nothing started.
    let refused = b.post(&format!("{}/admin/setup", h.base), &[("code", &open.code), ("input", ALICE), ("presession", "nope")]).await;
    assert_eq!(refused.status, 403);
    let presession = field(&form.body, "presession").expect("presession");
    let foreign = b
        .post_with(&format!("{}/admin/setup", h.base), &[("code", &open.code), ("input", ALICE), ("presession", &presession)], "https://evil.example")
        .await;
    assert_eq!(foreign.status, 403);
    assert_eq!(count(p, "SELECT count(*) FROM admin_oauth_states").await, 0);
    // Two flows with the same code; the first to finish wins.
    let first = start_setup(&h, &b, &open.code, ALICE).await;
    assert_eq!(first.status, 200, "a continuation page, never a 3xx: {}", first.body);
    assert!(first.body.contains("http-equiv=\"refresh\"") && first.body.contains("as.example.com/oauth/authorize"));
    assert_admin_headers(&first, "continuation");
    let first_state = latest_state(p).await;
    let b2 = Browser::new();
    h.identity.set(BOB, PDS);
    let second = start_setup(&h, &b2, &open.code.to_lowercase().replace('-', ""), BOB).await;
    assert_eq!(second.status, 200, "{}", second.body);
    let second_state = latest_state(p).await;
    assert_ne!(first_state, second_state);
    *h.oauth.sub.lock().expect("lock") = ALICE.to_string();
    let done = callback(&h, &b, &first_state, AS).await;
    assert_eq!(done.status, 200, "{}", done.body);
    assert!(b.cookie(auth::SESSION_COOKIE).is_some());
    let (operators, hosts, code_rows): (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM admin_operators WHERE added_by = 'setup'), (SELECT count(*) FROM admin_operator_hosts WHERE pattern = 'pds.example.com'), (SELECT count(*) FROM admin_setup_code)",
    )
    .fetch_one(p)
    .await
    .expect("counts");
    assert_eq!((operators, hosts, code_rows), (1, 1, 0));
    assert!(!h.code_file.exists(), "the file goes after commit");
    assert_eq!(count(p, "SELECT count(*) FROM admin_logins WHERE outcome = 'setup'").await, 1);
    let home = b.get(&format!("{}/admin", h.base)).await;
    assert_eq!(home.status, 200, "signed in: {}", home.body);
    assert!(!home.body.contains(&open.code), "the code is in no page");
    *h.oauth.sub.lock().expect("lock") = BOB.to_string();
    let late = callback(&h, &b2, &second_state, AS).await;
    assert_eq!(late.status, 409, "the second flow finds no code: {}", late.body);
    assert_eq!(count(p, "SELECT count(*) FROM admin_operators").await, 1);
    // A replayed callback finds no state.
    let replay = callback(&h, &b, &first_state, AS).await;
    assert_eq!(replay.status, 400);
    // With an operator, setup is gone.
    assert_eq!(b.get(&format!("{}/admin/setup", h.base)).await.status, 404);
    assert_eq!(b.post(&format!("{}/admin/setup", h.base), &[("code", "x"), ("input", ALICE), ("presession", "x")]).await.status, 404);
    h.db.drop_db().await;
}

/// Wrong codes past five a minute from one address (an IPv6 /64 as
/// one) are delayed, and past the bound answered 429; a correct code is
/// never refused, even from a throttled address.
#[tokio::test]
async fn t_a2_wrong_codes_are_throttled_per_address() {
    let Some(h) = harness("admin_t_a2_throttle").await else {
        return;
    };
    h.identity.set(ALICE, PDS);
    let open = setup_code::at_startup(h.pool(), &h.code_file).await.expect("code").expect("open");
    let wrong = "prs-00000-00000-00000-00000-000000";
    let attacker = Browser::from_address(Some("2001:db8::1"));
    for _ in 0..5 {
        let started = Instant::now();
        assert_eq!(start_setup(&h, &attacker, wrong, ALICE).await.status, 400);
        assert!(started.elapsed() < auth::WRONG_CODE_DELAY);
    }
    // Same /64, another address: delayed.
    let neighbour = Browser::from_address(Some("2001:db8::2"));
    let started = Instant::now();
    assert_eq!(start_setup(&h, &neighbour, wrong, ALICE).await.status, 400);
    assert!(started.elapsed() >= auth::WRONG_CODE_DELAY, "the sixth wrong code is delayed");
    // Past the bound of delayed answers at once: 429.
    let attempts = (0..auth::MAX_DELAYED + 4).map(|_| async {
        let b = Browser::from_address(Some("2001:db8::3"));
        let page = start_setup(&h, &b, wrong, ALICE).await;
        (page.status, retry_after(&page))
    });
    let answers = futures::future::join_all(attempts).await;
    let statuses: Vec<u16> = answers.iter().map(|(s, _)| *s).collect();
    assert!(statuses.contains(&429), "{statuses:?}");
    // Each 429 names a retry: at least 1 second, at most the minute the
    // wrong codes are counted over.
    for (status, retry) in &answers {
        if *status == 429 {
            assert!(retry.is_some_and(|s| (1..=60).contains(&s)), "{answers:?}");
        }
    }
    // Another address is not slowed, and the correct code works from the
    // throttled one.
    let other = Browser::from_address(Some("198.51.100.7"));
    let started = Instant::now();
    assert_eq!(start_setup(&h, &other, wrong, ALICE).await.status, 400);
    assert!(started.elapsed() < auth::WRONG_CODE_DELAY);
    let started = Instant::now();
    let ok = start_setup(&h, &attacker, &open.code, ALICE).await;
    assert_eq!(ok.status, 200, "{}", ok.body);
    assert!(started.elapsed() < auth::WRONG_CODE_DELAY, "a correct code is checked first");
    h.db.drop_db().await;
}

/// Only an operator on an allowed host starts a flow, and a
/// refused one makes no request to its server; the token must name the
/// expected DID and come back from the stored issuer; a DID that moves
/// between start and callback is refused.
#[tokio::test]
async fn t_a3_host_check_at_login() {
    let Some(h) = harness("admin_t_a3").await else {
        return;
    };
    let p = h.pool();
    let _alice = complete_setup(&h, ALICE).await;
    // Not an operator: refused, no flow, no fetch.
    h.identity.set(BOB, PDS);
    h.oauth.requests.lock().expect("lock").clear();
    let (_, page) = sign_in(&h, BOB).await;
    assert_eq!(page.status, 403);
    assert!(page.body.contains("not an operator"));
    assert!(h.oauth.requests.lock().expect("lock").is_empty());
    // A PDS URL is refused.
    let (_, page) = sign_in(&h, "https://pds.example.com").await;
    assert_eq!(page.status, 400);
    // An operator on an unlisted host: refused before any request to it.
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(CAROL).execute(p).await.expect("carol");
    h.identity.set(CAROL, OTHER_PDS);
    let (_, page) = sign_in(&h, CAROL).await;
    assert_eq!(page.status, 403);
    assert!(page.body.contains("other.example.net, which is not on this Prism"), "{}", page.body);
    assert!(!h.oauth.asked(OTHER_PDS), "no request to the refused server");
    assert_eq!(count(p, "SELECT count(*) FROM admin_oauth_states").await, 0);
    assert_eq!(count(p, "SELECT count(*) FROM admin_logins WHERE outcome = 'host_not_allowed'").await, 1);
    // Listed: proceeds, and asks that server.
    sqlx::query("INSERT INTO admin_operator_hosts (pattern, added_by) VALUES ('*.example.net', 'cli')").execute(p).await.expect("host");
    let (carol, page) = sign_in(&h, CAROL).await;
    assert_eq!(page.status, 200);
    assert!(h.oauth.asked(OTHER_PDS));
    assert_eq!(carol.get(&format!("{}/admin", h.base)).await.status, 200);
    // A token for another DID, or from another issuer: no session.
    for (sub, iss) in [(BOB, AS), (CAROL, "https://evil.example.com")] {
        let b = Browser::new();
        let form = b.get(&format!("{}/admin/login", h.base)).await;
        let presession = field(&form.body, "presession").expect("presession");
        assert_eq!(b.post(&format!("{}/admin/login", h.base), &[("input", CAROL), ("presession", &presession)]).await.status, 200);
        *h.oauth.sub.lock().expect("lock") = sub.to_string();
        let state = latest_state(p).await;
        let page = callback(&h, &b, &state, iss).await;
        assert_eq!(page.status, 400, "sub {sub}, iss {iss}");
        assert!(b.cookie(auth::SESSION_COOKIE).is_none());
    }
    // The DID moves between start and callback: refused.
    let b = Browser::new();
    let form = b.get(&format!("{}/admin/login", h.base)).await;
    let presession = field(&form.body, "presession").expect("presession");
    assert_eq!(b.post(&format!("{}/admin/login", h.base), &[("input", CAROL), ("presession", &presession)]).await.status, 200);
    h.identity.set(CAROL, "https://moved.example.net");
    *h.oauth.sub.lock().expect("lock") = CAROL.to_string();
    let state = latest_state(p).await;
    let page = callback(&h, &b, &state, AS).await;
    assert_eq!(page.status, 400);
    assert!(page.body.contains("moved"));
    assert!(b.cookie(auth::SESSION_COOKIE).is_none());
    h.db.drop_db().await;
}

/// Sign-in starts are limited per client address, keyed on the
/// forwarded address from the trusted proxy. Every 429 names `Retry-After`.
#[tokio::test]
async fn t_m9_login_limit_keys_on_the_forwarded_address() {
    let Some(h) = harness("admin_t_m9_limit").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let one = Browser::from_address(Some("203.0.113.5"));
    let mut statuses = Vec::new();
    let mut last = None;
    for _ in 0..11 {
        let form = one.get(&format!("{}/admin/login", h.base)).await;
        let presession = field(&form.body, "presession").expect("presession");
        let page = one.post(&format!("{}/admin/login", h.base), &[("input", "did:plc:dddddddddddddddddddddddd"), ("presession", &presession)]).await;
        statuses.push(page.status);
        last = Some(page);
    }
    assert_eq!(statuses.last(), Some(&429), "{statuses:?}");
    // The 429 names a retry: one sign-in start comes back every 6 seconds.
    let retry = last.as_ref().and_then(retry_after);
    assert!(retry.is_some_and(|s| (1..=6).contains(&s)), "{retry:?}");
    // A session's page limit, 10 a second: its 429 names a retry too.
    let home = format!("{}/admin", h.base);
    let pages = (0..30).map(|_| alice.get(&home));
    let answers: Vec<(u16, Option<u64>)> = futures::future::join_all(pages).await.iter().map(|p| (p.status, retry_after(p))).collect();
    assert!(answers.iter().any(|(s, _)| *s == 429), "{answers:?}");
    for (status, retry) in &answers {
        if *status == 429 {
            assert_eq!(*retry, Some(1), "{answers:?}");
        }
    }
    let two = Browser::from_address(Some("203.0.113.6"));
    let form = two.get(&format!("{}/admin/login", h.base)).await;
    let presession = field(&form.body, "presession").expect("presession");
    assert_eq!(two.post(&format!("{}/admin/login", h.base), &[("input", "did:plc:dddddddddddddddddddddddd"), ("presession", &presession)]).await.status, 400);
    h.db.drop_db().await;
}

/// A PDS change ends the session at the next POST, or at the next
/// page after five minutes; a failed resolution refuses the request and
/// keeps the session; an operator removed loses the session.
#[tokio::test]
async fn t_a4_host_recheck() {
    let Some(h) = harness("admin_t_a4").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let members = alice.get(&format!("{}/admin/members", h.base)).await;
    assert_eq!(members.status, 200);
    let csrf = csrf_of(&members);
    // A failed resolution: refused, the session kept.
    h.identity.fail.store(true, Ordering::SeqCst);
    let page = alice.post(&format!("{}/admin/members/add", h.base), &[("csrf", &csrf), ("input", BOB)]).await;
    assert_eq!(page.status, 503);
    assert_eq!(count(p, "SELECT count(*) FROM admin_sessions").await, 1);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0);
    h.identity.fail.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // A page within five minutes does not resolve.
    let calls = h.identity.calls();
    assert_eq!(alice.get(&format!("{}/admin/members", h.base)).await.status, 200);
    assert_eq!(h.identity.calls(), calls, "no fresh resolution for a page inside five minutes");
    // A page past five minutes whose resolution fails: passes while the
    // last good check is under an hour old, and leaves `checked_at`.
    h.identity.fail.store(true, Ordering::SeqCst);
    sqlx::query("UPDATE admin_sessions SET checked_at = now() - interval '6 minutes'").execute(p).await.expect("age");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let calls = h.identity.calls();
    assert_eq!(alice.get(&format!("{}/admin/members", h.base)).await.status, 200, "inside the grace hour");
    assert!(h.identity.calls() > calls, "the page tried a fresh resolution");
    assert_eq!(count(p, "SELECT count(*) FROM admin_sessions WHERE checked_at < now() - interval '5 minutes'").await, 1, "checked_at kept");
    // A POST in the grace hour still needs a good resolution.
    let page = alice.post(&format!("{}/admin/members/add", h.base), &[("csrf", &csrf), ("input", BOB)]).await;
    assert_eq!(page.status, 503);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0);
    // Past the hour: refused, the session kept.
    sqlx::query("UPDATE admin_sessions SET checked_at = now() - interval '61 minutes'").execute(p).await.expect("age");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(alice.get(&format!("{}/admin/members", h.base)).await.status, 503, "past the grace hour");
    assert_eq!(count(p, "SELECT count(*) FROM admin_sessions").await, 1);
    h.identity.fail.store(false, Ordering::SeqCst);
    sqlx::query("UPDATE admin_sessions SET checked_at = now()").execute(p).await.expect("fresh");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // The PDS changes, even to another allowed host: the next POST cuts.
    sqlx::query("INSERT INTO admin_operator_hosts (pattern, added_by) VALUES ('*.example.com', 'cli')").execute(p).await.expect("host");
    h.identity.set(ALICE, "https://pds2.example.com");
    let page = alice.post(&format!("{}/admin/members/add", h.base), &[("csrf", &csrf), ("input", BOB)]).await;
    assert_eq!(page.status, 401, "{}", page.body);
    assert!(page.body.contains("moved"));
    assert_eq!(count(p, "SELECT count(*) FROM admin_sessions").await, 0);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0, "nothing was queued");
    assert_eq!(count(p, "SELECT count(*) FROM admin_logins WHERE outcome = 'session_cut:pds_changed'").await, 1);
    // A GET after five minutes re-checks too.
    h.identity.set(ALICE, PDS);
    let (alice, _) = sign_in(&h, ALICE).await;
    h.identity.set(ALICE, "https://pds3.example.com");
    assert_eq!(alice.get(&format!("{}/admin", h.base)).await.status, 200, "inside five minutes");
    sqlx::query("UPDATE admin_sessions SET checked_at = now() - interval '6 minutes'").execute(p).await.expect("age");
    assert_eq!(alice.get(&format!("{}/admin", h.base)).await.status, 401);
    assert_eq!(count(p, "SELECT count(*) FROM admin_sessions").await, 0);
    // Removed from the operators: cut at the next request.
    h.identity.set(ALICE, PDS);
    let (alice, _) = sign_in(&h, ALICE).await;
    sqlx::query("DELETE FROM admin_operators WHERE did = $1").bind(ALICE).execute(p).await.expect("remove");
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(BOB).execute(p).await.expect("bob");
    let page = alice.get(&format!("{}/admin", h.base)).await;
    assert_eq!(page.status, 401);
    assert!(page.body.contains("no longer an operator"));
    h.db.drop_db().await;
}

/// A POST without the session's token, with another session's token,
/// or from a foreign Origin changes nothing; a typed action without its
/// word changes nothing; with it, the command is queued with
/// `requested_by`.
#[tokio::test]
async fn t_a7_csrf_and_confirmation() {
    let Some(h) = harness("admin_t_a7").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(BOB).execute(p).await.expect("bob");
    h.identity.set(BOB, PDS);
    let (bob, _) = sign_in(&h, BOB).await;
    let alice_csrf = csrf_of(&alice.get(&format!("{}/admin/members", h.base)).await);
    let bob_csrf = csrf_of(&bob.get(&format!("{}/admin/members", h.base)).await);
    assert_ne!(alice_csrf, bob_csrf);
    let add = format!("{}/admin/members/add", h.base);
    for (form, origin) in [
        (vec![("input", CAROL)], None),
        (vec![("input", CAROL), ("csrf", bob_csrf.as_str())], None),
        (vec![("input", CAROL), ("csrf", alice_csrf.as_str())], Some("https://evil.example")),
    ] {
        let page = match origin {
            Some(o) => alice.post_with(&add, &form, o).await,
            None => alice.post(&add, &form).await,
        };
        assert_eq!(page.status, 403, "{form:?} {origin:?}");
    }
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0);
    // Removal: confirmation, then the typed word (no handle stored: the
    // DID's last eight characters).
    sqlx::query("INSERT INTO members (did, source) VALUES ($1, 'admin')").bind(CAROL).execute(p).await.expect("member");
    let remove = format!("{}/admin/members/remove", h.base);
    let confirm = alice.post(&remove, &[("csrf", &alice_csrf), ("did", CAROL)]).await;
    assert_eq!(confirm.status, 200);
    assert!(confirm.body.contains("cccccccc"), "{}", confirm.body);
    // Changes are limited to one a second per session.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let wrong = alice.post(&remove, &[("csrf", &alice_csrf), ("did", CAROL), ("confirm", "yes"), ("typed", "nope")]).await;
    assert_eq!(wrong.status, 400);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let missing = alice.post(&remove, &[("csrf", &alice_csrf), ("did", CAROL), ("confirm", "yes")]).await;
    assert_eq!(missing.status, 400);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let done = alice.post(&remove, &[("csrf", &alice_csrf), ("did", CAROL), ("confirm", "yes"), ("typed", "CCCCCCCC")]).await;
    assert_eq!(done.status, 303, "{}", done.body);
    let (command, by): (String, Option<String>) =
        sqlx::query_as("SELECT command, requested_by FROM admin_commands").fetch_one(p).await.expect("row");
    assert_eq!((command.as_str(), by.as_deref()), ("member remove", Some(ALICE)));
    // It returns to Members, saying it is still running, with a link to
    // the command's page.
    let location = done.headers.get(LOCATION).and_then(|v| v.to_str().ok()).expect("location").to_string();
    assert!(location.starts_with("/admin/members?done="), "{location}");
    let page = alice.get(&format!("{}{location}", h.base)).await;
    assert_eq!(page.status, 200);
    assert!(page.body.contains("Still running in the background.") && page.body.contains("See its progress"), "{}", page.body);
    // The audit log lists it, by who.
    let activity = alice.get(&format!("{}/admin/audit?what=member+remove", h.base)).await;
    assert_eq!(activity.status, 200);
    assert!(activity.body.contains("Remove member handle not found · did:plc:cccccccccccccccccccccccc"), "{}", activity.body);
    // Sign-out needs the token too.
    assert_eq!(alice.post(&format!("{}/admin/logout", h.base), &[("csrf", "x")]).await.status, 403);
    let out = alice.post(&format!("{}/admin/logout", h.base), &[("csrf", &alice_csrf)]).await;
    assert_eq!(out.status, 303);
    assert_eq!(alice.get(&format!("{}/admin", h.base)).await.headers.get(LOCATION).and_then(|v| v.to_str().ok()), Some("/admin/login?return_to=%2Fadmin"));
    h.db.drop_db().await;
}

/// Headers on every kind of `/admin` answer, a wrong verb, and an
/// unknown path; CORS never allows credentials.
#[tokio::test]
async fn t_a16_headers_everywhere() {
    let Some(h) = harness("admin_t_a16").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let js = JS_HREF.as_str();
    let css = CSS_HREF.as_str();
    for path in [
        "/admin",
        "/admin/members",
        "/admin/audit",
        "/admin/activity",
        "/admin/tiles",
        "/admin/operators",
        "/admin/settings",
        "/admin/settings/access",
        "/admin/settings/blocks",
        "/admin/settings/storage",
        "/admin/settings/private",
        "/admin/settings/apps",
        "/admin/settings/services",
        "/admin/settings/limits",
        "/admin/settings/profiles",
        "/admin/settings/lookups",
        "/admin/settings/installed",
        "/admin/settings/running",
        "/admin/health",
        "/admin/about",
        "/admin/instance",
        "/admin/lexicons/app/nearhorizon/actor/getMembership.json",
        "/admin/jobs",
        "/admin/problems",
        "/admin/blocks",
        "/admin/farsight",
        "/admin/communities",
        "/admin/communities/accounts",
        "/admin/communities/pending",
        "/admin/thread-lens",
        "/admin/modules/aster",
        "/admin/modules/music",
        "/admin/modules/verification",
        "/admin/modules/communities",
        "/admin/indexing",
        "/admin/storage",
        "/admin/private",
        "/admin/apps",
        "/admin/services",
        "/admin/public-page",
        "/admin/relays",
        "/admin/account-lookups",
        "/admin/profiles",
        "/admin/limits",
        "/admin/refract",
        "/admin/appearance",
        "/admin/settings/appearance",
        "/admin/labels",
        "/admin/lookup",
        "/admin/nowhere",
        "/admin/login",
        js,
        css,
    ] {
        // Under the ten-pages-a-second limit.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let page = alice.send(alice.http.get(format!("{}{path}", h.base)).header("origin", "https://elsewhere.example")).await;
        // A page that loads the admin script: every signed-in page.
        let csp = if page.body.contains(ADMIN_JS_HREF.as_str()) { CSP_LIVE } else { CSP };
        let html = page.headers.get("content-type").and_then(|v| v.to_str().ok()).is_some_and(|t| t.starts_with("text/html"));
        assert_eq!(page.status == 200 && html && !["/admin/login", "/admin/tiles"].contains(&path), page.body.contains(ADMIN_JS_HREF.as_str()), "{path}");
        assert_headers_with(&page.headers, path, csp);
        let cache = page.headers.get("cache-control").and_then(|v| v.to_str().ok()).unwrap_or_default();
        if path == js || path == css {
            assert_eq!(cache, "public, max-age=31536000, immutable, no-transform", "{path}");
        } else {
            assert_eq!(cache, NO_STORE, "{path}");
        }
        if path == "/admin/nowhere" {
            assert_eq!(page.status, 404);
        }
    }
    // The stream without a session: 401 with the headers, never a redirect.
    let stranger = Browser::new();
    let live = stranger.get(&format!("{}/admin/live?page={}", h.base, test_support::page_id())).await;
    assert_eq!(live.status, 401);
    assert!(live.headers.get(LOCATION).is_none());
    assert_admin_headers(&live, "/admin/live");
    let wrong_verb = alice.send(alice.http.delete(format!("{}/admin/members", h.base))).await;
    assert_eq!(wrong_verb.status, 405);
    assert_admin_headers(&wrong_verb, "wrong verb");
    h.db.drop_db().await;
}

/// Migration 0051 widened `admin_oauth_states.purpose` with `check`, for a
/// public self-check since removed: the callback takes only sign-in's own
/// rows, so such a row is refused and left alone.
#[tokio::test]
async fn the_callback_takes_only_sign_in_rows() {
    let Some(h) = harness("admin_callback_purpose").await else {
        return;
    };
    sqlx::query("INSERT INTO admin_oauth_states (state, did, issuer, verifier, dpop_jwk, purpose, pds_endpoint) VALUES ('other-row', $1, $2, 'v', '{}', 'check', $3)")
        .bind(ALICE)
        .bind(AS)
        .bind(PDS)
        .execute(h.pool())
        .await
        .expect("row");
    let b = Browser::new();
    let page = callback(&h, &b, "other-row", AS).await;
    assert_eq!(page.status, 400, "{}", page.body);
    assert!(page.body.contains("expired or was already used"), "{}", page.body);
    assert_eq!(count(h.pool(), "SELECT count(*) FROM admin_oauth_states WHERE state = 'other-row'").await, 1);
}
