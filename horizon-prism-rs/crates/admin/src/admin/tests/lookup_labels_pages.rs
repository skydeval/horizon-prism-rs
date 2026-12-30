//! Look up's label cards over HTTP: one card per labeler in its order, each
//! label's state, and Remove only on this Prism's own labels in force.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

const LABELER: &str = "did:plc:examplelabeler000000000a";

/// The text of the card whose heading is `name`, up to the next card.
fn card<'a>(body: &'a str, name: &str) -> &'a str {
    let Some(start) = body.find(&format!("<h3>{name}</h3>")) else {
        return "";
    };
    let rest = &body[start..];
    let end = rest[4..].find("<h3>").map_or(rest.len(), |e| e + 4);
    &rest[..end]
}

/// This Prism's labels, a community labeler's, and Refract's omission row:
/// one card each in order, the omission row never shown; each label's
/// state; Remove only on this Prism's labels in force.
#[tokio::test]
async fn cards_one_per_labeler_with_states_and_remove() {
    let Some(h) = harness("admin_lookup_cards").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    crate::test_support::actors::put(p, ALICE, &[("handle", "'alice.example.com'")]).await;
    crate::test_support::actors::put(p, LABELER, &[("display_name", "'Example labeler'")]).await;
    h.identity.set(BOB, PDS);
    let post = format!("at://{BOB}/app.bsky.feed.post/3kpost");
    sqlx::query("INSERT INTO labels (subject, val, created_at) VALUES ($1, 'porn', now() - interval '2 days')").bind(BOB).execute(p).await.expect("label");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(&post).execute(p).await.expect("label");
    // A label removed here, and one removed and added again.
    for (subject, val) in [(BOB, "sexual"), (BOB, "porn")] {
        sqlx::query("INSERT INTO admin_commands (command, args, state, finished_at, requested_by) VALUES ('label remove', $1, 'done', now() - interval '1 day', $2)")
            .bind(json!({"subject": subject, "val": val}))
            .bind(ALICE)
            .execute(p)
            .await
            .expect("removed");
    }
    // Removed long ago: forgotten.
    sqlx::query("INSERT INTO admin_commands (command, args, state, finished_at) VALUES ('label remove', $1, 'done', now() - interval '40 days')")
        .bind(json!({"subject": BOB, "val": "graphic-media"}))
        .execute(p)
        .await
        .expect("old removal");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source, since) VALUES ($1, 'community-a', 'pds.community-a.example', 'restored', 'admin', now())")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    for (subject, val, exp, verified) in [(BOB, "!hide", None, false), (BOB, "spam", Some("2026-01-01T00:00:00Z"), true), (BOB, "!refract-absent", None, true), (post.as_str(), "rude", None, true)] {
        sqlx::query("INSERT INTO refract_labels (labeler_did, subject, val, did, cts, exp, gone, verified) VALUES ($1, $2, $3, $4, now(), $5::timestamptz, false, $6)")
            .bind(LABELER)
            .bind(subject)
            .bind(val)
            .bind(BOB)
            .bind(exp)
            .bind(verified)
            .execute(p)
            .await
            .expect("refract label");
    }

    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let prism = card(labels, "This Prism");
    let community = card(labels, "Example labeler");
    assert!(labels.find("<h3>This Prism</h3>") < labels.find("<h3>Example labeler</h3>"), "this Prism first: {labels}");
    assert!(prism.contains("did:web:prism.example.com") && prism.contains("!takedown and !hide are enforced"), "{prism}");
    for text in ["the account", "Porn", "In force", "a post", &post, "Nudity (not sexual)", "Removed here", "by alice.example.com", "Sexually suggestive"] {
        assert!(prism.contains(text), "{text}: {prism}");
    }
    assert!(!prism.contains("graphic-media"), "a removal past 30 days is forgotten: {prism}");
    assert_eq!(prism.matches(">porn</span>").count(), 1, "removed and added again: in force only: {prism}");
    // Remove on the two labels in force, nowhere else.
    assert_eq!(prism.matches("action=\"/admin/labels/remove\"").count(), 2, "{prism}");
    assert_eq!(labels.matches("action=\"/admin/labels/remove\"").count(), 2, "{labels}");
    assert!(community.contains(LABELER) && community.contains("Community labeler (community-a), read by Refract."), "{community}");
    for text in ["Signature did not verify", "Expired 2026-01-01 00:00 UTC", "a post", "rude"] {
        assert!(community.contains(text), "{text}: {community}");
    }
    assert!(!labels.contains("!refract-absent"), "{labels}");

    // A post looked up: its own labels say "this post"; the record card no
    // longer lists them.
    let looked = get(&alice, &format!("{}/admin/lookup?q={}", h.base, url::form_urlencoded::byte_serialize(post.as_bytes()).collect::<String>())).await;
    assert_eq!(looked.status, 200, "{}", looked.body);
    assert!(card(&looked.body, "This Prism").contains("this post"), "{}", looked.body);
    assert!(!looked.body.contains("Its labels"), "{}", looked.body);

    // An account with no labels anywhere: no card, a line saying so.
    h.identity.set(CAROL, PDS);
    let carol = get(&alice, &format!("{}/admin/lookup?q={CAROL}", h.base)).await;
    assert!(carol.body.contains("No labels on this account or its posts.") && !carol.body.contains("<h3>This Prism</h3>"), "{}", carol.body);
    h.db.drop_db().await;
}

/// A `full_labels` row: uri, cid, val, neg, cts, exp, verified.
type FullRow<'a> = (&'a str, &'a str, &'a str, bool, &'a str, Option<&'a str>, bool);

const SUBSCRIBED: &str = "did:plc:examplesubscribed00000a";

/// A subscribed labeler's labels: its card between this Prism's and the
/// community labelers', each label's newest row with its state (negated,
/// expired, unverified), the record version it names, and the account's
/// posts read too.
#[tokio::test]
async fn subscribed_labelers_have_a_card_with_their_states() {
    let Some(h) = harness("admin_lookup_subscribed").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    let post = crate::test_support::posts::plain(p, BOB, "3kheld", "held").await;
    let unheld = format!("at://{BOB}/app.bsky.feed.post/3knotheld");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'porn')").bind(BOB).execute(p).await.expect("label");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source, since) VALUES ($1, 'community-a', 'pds.community-a.example', 'restored', 'admin', now())")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    sqlx::query("INSERT INTO refract_labels (labeler_did, subject, val, did, cts, gone, verified) VALUES ($1, $2, 'rude', $2, now(), false, true)")
        .bind(LABELER)
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract label");
    let rows: [FullRow; 6] = [
        (BOB, "bafyolderversion", "spam", false, "2026-11-01T00:00:00Z", None, true),
        (BOB, "", "spam", true, "2026-11-02T00:00:00Z", None, true),
        (BOB, "", "rude", false, "2026-11-01T00:00:00Z", Some("2026-11-05T00:00:00Z"), true),
        (BOB, "", "forged", false, "2026-11-03T00:00:00Z", None, false),
        (post.as_str(), "bafyreiversionaaaaaaaaaaaa", "gore", false, "2026-11-04T00:00:00Z", None, true),
        (unheld.as_str(), "", "never-read", false, "2026-11-04T00:00:00Z", None, true),
    ];
    for (uri, cid, val, neg, cts, exp, verified) in rows {
        sqlx::query("INSERT INTO full_labels (src, uri, cid, val, neg, cts, exp, verified) VALUES ($1, $2, $3, $4, $5, $6::timestamptz, $7::timestamptz, $8)")
            .bind(SUBSCRIBED)
            .bind(uri)
            .bind(cid)
            .bind(val)
            .bind(neg)
            .bind(cts)
            .bind(exp)
            .bind(verified)
            .execute(p)
            .await
            .expect("full label");
    }
    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let (prism, subscribed, community) = (labels.find("<h3>This Prism</h3>"), labels.find(&format!("<h3>{SUBSCRIBED}</h3>")), labels.find(&format!("<h3>{LABELER}</h3>")));
    assert!(prism.is_some() && prism < subscribed && subscribed < community, "{labels}");
    let card = card(labels, SUBSCRIBED);
    for text in ["Subscribed labeler (full indexing): its labels are on Prism&#x27;s views", "Negated 2026-11-02 00:00 UTC", "Expired 2026-11-05 00:00 UTC", "Signature did not verify", "a post", &post, "version bafyreiversi", "gore"] {
        assert!(card.contains(text) || card.contains(&text.replace("&#x27;", "&#39;")), "{text}: {card}");
    }
    assert_eq!(card.matches(">spam</span>").count(), 1, "one row per label, the newest: {card}");
    assert!(!card.contains("never-read"), "a post Prism does not hold is not read: {card}");
    assert!(!card.contains("action=\"/admin/labels/remove\""), "{card}");
    h.db.drop_db().await;
}

/// A labeler asked live, and the directory naming its key and address.
mod live {
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::extract::{Path, RawQuery, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::get;
    use base64::Engine;
    use proto_blue::crypto::{K256Keypair, Keypair, Signer};
    use serde_json::{Value, json};

    pub const LIVE: &str = "did:plc:examplelivelabelaaaaaaaa";
    pub const QUIET: &str = "did:plc:examplenoaddressaaaaaaaa";

    #[derive(Default)]
    pub struct Fake {
        pub base: String,
        pub key: String,
        /// `queryLabels`' answer: (status, labels).
        pub answer: (u16, Vec<Value>),
        /// Every `queryLabels` call's query and whether it carried
        /// `Authorization`.
        pub calls: Vec<(String, bool)>,
    }

    pub type Shared = Arc<Mutex<Fake>>;

    async fn plc(State(f): State<Shared>, Path(did): Path<String>) -> axum::response::Response {
        let f = f.lock().expect("fake");
        let mut doc = json!({"id": did, "verificationMethod": [{"id": "#atproto_label", "type": "Multikey", "publicKeyMultibase": f.key}]});
        if did == LIVE {
            doc["service"] = json!([{"id": "#atproto_labeler", "type": "AtprotoLabeler", "serviceEndpoint": f.base}]);
        }
        axum::Json(doc).into_response()
    }

    async fn query(State(f): State<Shared>, headers: HeaderMap, RawQuery(q): RawQuery) -> axum::response::Response {
        let mut f = f.lock().expect("fake");
        f.calls.push((q.unwrap_or_default(), headers.contains_key("authorization")));
        let (status, labels) = f.answer.clone();
        (StatusCode::from_u16(status).expect("status"), axum::Json(json!({"labels": labels}))).into_response()
    }

    /// The fake on a local port, and the key it signs with.
    pub async fn serve() -> (Shared, K256Keypair) {
        let fake: Shared = Arc::default();
        let key = K256Keypair::generate();
        let base = crate::test_support::serve_fake(
            Router::new().route("/xrpc/com.atproto.label.queryLabels", get(query)).route("/{did}", get(plc)).with_state(Arc::clone(&fake)),
        )
        .await;
        {
            let mut f = fake.lock().expect("fake");
            f.base = base;
            f.key = proto_blue::crypto::format_multikey("ES256K", &key.public_key_compressed());
        }
        (fake, key)
    }

    /// `label` signed with `key`.
    pub fn signed(key: &K256Keypair, label: Value) -> Value {
        let bytes = proto_blue::lex_cbor::encode(&proto_blue::lex_json::json_to_lex(&label)).expect("cbor");
        let sig = key.sign(&bytes).expect("sign");
        let mut out = label;
        out["sig"] = json!({"$bytes": base64::engine::general_purpose::STANDARD_NO_PAD.encode(sig)});
        out
    }

    struct NeverPersist;

    impl crate::identity::PersistencePolicy for NeverPersist {
        fn in_persistence_set(&self, _did: &str) -> bool {
            false
        }
    }

    /// The live reader over the fake directory.
    pub fn reader(pool: &sqlx::PgPool, plc: &str) -> crate::admin::pages::lookup_labels::LiveLabels {
        let settings = crate::identity::IdentitySettings { plc_url: plc.to_string(), fresh: std::time::Duration::from_secs(3600), stale_max: std::time::Duration::from_secs(86_400) };
        let resolver = crate::identity::IdentityResolver::new(crate::net::Transports::loopback_for_tests(), pool.clone(), settings, Arc::new(NeverPersist), crate::net::Intent::Internal);
        crate::admin::pages::lookup_labels::LiveLabels::new(crate::net::NetClient::loopback_for_tests(), crate::refract::labels::Labelers::new(resolver))
    }
}

/// Labelers asked live: one `queryLabels` with exactly the subjects and the
/// labeler as source, no `Authorization`; another labeler's labels and other
/// subjects dropped; a bad signature and an unsigned label shown so; a second
/// Look up within the minute asks nothing; a subscribed labeler asked live is
/// one card; a labeler with no address, or one that fails, says so and the
/// rest of the page stands.
#[tokio::test]
async fn labelers_asked_live() {
    let (fake, key) = live::serve().await;
    let base = fake.lock().expect("fake").base.clone();
    let Some(h) = harness_lookup("admin_lookup_live", move |admin, pool| admin.with_live_labels(live::reader(pool, &base))).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    h.live.update(|v| v.lookup_labelers = vec![live::LIVE.to_string(), live::QUIET.to_string()]);
    let profile = format!("at://{BOB}/app.bsky.actor.profile/self");
    let post = format!("at://{BOB}/app.bsky.feed.post/3kpost");
    let other = format!("at://{BOB}/app.bsky.feed.post/3kother");
    let now = "2026-11-13T00:00:00.000Z";
    let good = live::signed(&key, json!({"ver": 1, "src": live::LIVE, "uri": BOB, "val": "spam", "cts": now}));
    let mut forged = live::signed(&key, json!({"ver": 1, "src": live::LIVE, "uri": &profile, "val": "rude", "cts": now}));
    forged["val"] = json!("forged");
    fake.lock().expect("fake").answer = (
        200,
        vec![
            good,
            forged,
            json!({"ver": 1, "src": live::LIVE, "uri": BOB, "val": "unsigned", "cts": now}),
            json!({"ver": 1, "src": "did:plc:someoneelseaaaaaaaaaaaa", "uri": BOB, "val": "theirs", "cts": now}),
            json!({"ver": 1, "src": live::LIVE, "uri": &other, "val": "elsewhere", "cts": now}),
        ],
    );
    // The same labeler is also subscribed: its held label on another post
    // stays, the one on the account is replaced by the live answer.
    crate::test_support::posts::plain(p, BOB, "3kother", "held").await;
    for (uri, val) in [(other.as_str(), "held-elsewhere"), (BOB, "held-on-account")] {
        sqlx::query("INSERT INTO full_labels (src, uri, val, cts, verified) VALUES ($1, $2, $3, now(), true)").bind(live::LIVE).bind(uri).bind(val).execute(p).await.expect("full label");
    }

    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let calls = std::mem::take(&mut fake.lock().expect("fake").calls);
    assert_eq!(calls.len(), 1, "one call for the one labeler with an address: {calls:?}");
    let asked: Vec<(String, String)> = url::form_urlencoded::parse(calls[0].0.as_bytes()).map(|(k, v)| (k.to_string(), v.to_string())).collect();
    assert_eq!(
        asked,
        [
            ("uriPatterns".to_string(), BOB.to_string()),
            ("uriPatterns".to_string(), profile.clone()),
            ("sources".to_string(), live::LIVE.to_string()),
            ("limit".to_string(), "250".to_string()),
        ]
    );
    assert!(!calls[0].1, "no Authorization");
    let found = card(&page.body, live::LIVE);
    assert_eq!(page.body.matches(&format!("<h3>{}</h3>", live::LIVE)).count(), 1, "one card: {}", page.body);
    for text in ["Subscribed labeler (full indexing), asked just now", ">spam</span>", "In force", ">forged</span>", "Signature did not verify", ">unsigned</span>", "Not signed", "held-elsewhere"] {
        assert!(found.contains(text), "{text}: {found}");
    }
    for text in ["theirs", ">elsewhere</span>", "held-on-account"] {
        assert!(!found.contains(text), "{text}: {found}");
    }
    let quiet = card(&page.body, live::QUIET);
    assert!(quiet.contains("names no labeler address, so Prism cannot ask it.") && quiet.contains("Asked just now"), "{quiet}");
    assert!(page.body.find(&format!("<h3>{}</h3>", live::LIVE)) < page.body.find(&format!("<h3>{}</h3>", live::QUIET)), "in the list's order");

    // Within the minute: nothing asked again.
    let again = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert!(card(&again.body, live::LIVE).contains(">spam</span>"), "{}", again.body);
    assert!(fake.lock().expect("fake").calls.is_empty(), "answered from the cache");

    // A post: the post first, then the account and its profile. A failing
    // labeler says so; the rest of the page stands.
    fake.lock().expect("fake").answer = (500, Vec::new());
    let looked = get(&alice, &format!("{}/admin/lookup?q={}", h.base, url::form_urlencoded::byte_serialize(post.as_bytes()).collect::<String>())).await;
    assert_eq!(looked.status, 200, "{}", looked.body);
    let calls = std::mem::take(&mut fake.lock().expect("fake").calls);
    let patterns: Vec<String> = url::form_urlencoded::parse(calls[0].0.as_bytes()).filter(|(k, _)| k == "uriPatterns").map(|(_, v)| v.to_string()).collect();
    assert_eq!(patterns, [post.clone(), BOB.to_string(), profile.clone()]);
    assert!(card(&looked.body, live::LIVE).contains("did not answer (status 500): its labels are not shown."), "{}", looked.body);
    assert!(looked.body.contains("<h3>Who it is</h3>") && looked.body.contains("Add a label to this post"), "{}", looked.body);
    // A failure is not kept: the next look asks again.
    get(&alice, &format!("{}/admin/lookup?q={}", h.base, url::form_urlencoded::byte_serialize(post.as_bytes()).collect::<String>())).await;
    assert_eq!(fake.lock().expect("fake").calls.len(), 1);
    h.db.drop_db().await;
}

/// Look up of `q` with the check's flag, at its card.
fn flagged(q: &str, flag: &str) -> String {
    format!("{}#lookup-bluesky", crate::admin::menu::with_params("/admin/lookup", &[("q", q), ("bluesky", flag)]))
}

/// Where an answer sends the browser.
fn location_of(page: &Page) -> String {
    page.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string()
}

/// Bluesky's view: Look up never asks Bluesky, kept result or not; the
/// check's own request runs once and returns to Look up; a second within
/// ten minutes, and "Check again" within a minute, reuse it; an action
/// from Look up asks nothing; a post's Look up does not show the account's
/// result; a third check while two run is refused and keeps nothing; off
/// in the settings, nothing runs.
#[tokio::test]
async fn the_check_runs_only_from_its_own_request() {
    use crate::admin::pages::lookup_bluesky::tests as fake;
    let world: fake::Shared = Arc::default();
    fake::shown(&mut world.lock().expect("world"));
    let base = fake::serve(&world).await;
    let check = Arc::new(fake::check(&base, fake::no_blocks()));
    let held = Arc::clone(&check);
    let Some(h) = harness_lookup("admin_lookup_bluesky", move |admin, _| admin.with_bluesky(held)).await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    for did in [fake::ACCOUNT, fake::OTHER, fake::THIRD] {
        h.identity.set(did, &base);
    }
    h.identity.claims.lock().expect("lock").insert(fake::ACCOUNT.to_string(), fake::HANDLE.to_string());
    h.identity.handles.lock().expect("lock").insert(fake::HANDLE.to_string(), fake::ACCOUNT.to_string());
    let calls = || world.lock().expect("world").calls.len();
    let url = |path: &str| format!("{}{path}", h.base);
    let account = fake::ACCOUNT;

    // Nothing kept: Look up says so and asks nobody.
    let plain = get(&alice, &url(&format!("/admin/lookup?q={account}"))).await;
    assert!(plain.body.contains("Prism can compare what Bluesky&#x27;s public AppView shows") || plain.body.contains("Prism can compare what Bluesky&#39;s public AppView shows"), "{}", plain.body);
    assert!(plain.body.contains(&format!("action=\"/admin/lookup/bluesky\"><input type=\"hidden\" name=\"q\" value=\"{account}\">")), "{}", plain.body);
    let gone = get(&alice, &url(&format!("/admin/lookup?q={account}&bluesky=1"))).await;
    assert!(gone.body.contains("results are kept 10 minutes"), "{}", gone.body);
    assert_eq!(calls(), 0, "Look up never asks Bluesky");

    // The check's own request: runs, returns to Look up's card.
    let ran = get(&alice, &url(&format!("/admin/lookup/bluesky?q={account}"))).await;
    assert_eq!(ran.status, 303, "{}", ran.body);
    assert_eq!(location_of(&ran), flagged(account, "1"));
    let n = calls();
    assert!(n > 0);
    let shown = get(&alice, &url(location_of(&ran).split('#').next().unwrap_or_default())).await;
    for text in ["shows it as usual, as far as these checks see.", "through 127.0.0.1, signed out. Prism sent no account", "Check again", "name=\"again\" value=\"1\""] {
        assert!(shown.body.contains(text), "{text}: {}", shown.body);
    }
    assert!(shown.body.contains(&format!("Checked {}", chrono::Utc::now().format("%Y-%m-%d"))), "when it was taken: {}", shown.body);

    // Again within ten minutes, and "Check again" within a minute: reused.
    for again in ["", "&again=1"] {
        let reused = get(&alice, &url(&format!("/admin/lookup/bluesky?q={account}{again}"))).await;
        assert_eq!(reused.status, 303);
    }
    assert_eq!(calls(), n, "reused");

    // An action from Look up, its way back carrying the check's flag.
    let csrf = csrf_of(&shown);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let acted = alice.post(&url("/admin/members/resync"), &[("csrf", &csrf), ("did", account), ("back", &format!("/admin/lookup?q={account}&bluesky=1")), ("at", "lookup-actions")]).await;
    assert_eq!(acted.status, 303, "{}", acted.body);
    let landed = get(&alice, &url(location_of(&acted).split('#').next().unwrap_or_default())).await;
    assert!(landed.body.contains("shows it as usual"), "{}", landed.body);
    assert_eq!(calls(), n, "an action's return asks nothing");

    // A post of the account: not the account's result.
    let post = format!("at://{account}/app.bsky.feed.post/3kpost");
    let encoded: String = url::form_urlencoded::byte_serialize(post.as_bytes()).collect();
    let on_post = get(&alice, &url(&format!("/admin/lookup?q={encoded}&bluesky=1"))).await;
    assert!(on_post.body.contains("results are kept 10 minutes") && !on_post.body.contains("shows it as usual"), "{}", on_post.body);

    // Two checks running: a third is refused, and nothing is kept for it.
    world.lock().expect("world").delay = Some(Duration::from_millis(700));
    let (first, second) = (url(&format!("/admin/lookup/bluesky?q={}", fake::OTHER)), url(&format!("/admin/lookup/bluesky?q={}", fake::THIRD)));
    let (a, b, c) = tokio::join!(
        get(&alice, &first),
        get(&alice, &second),
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            get(&alice, &url(&format!("/admin/lookup/bluesky?q={encoded}"))).await
        }
    );
    assert!(location_of(&a).contains("bluesky=1") && location_of(&b).contains("bluesky=1"), "{} {}", location_of(&a), location_of(&b));
    assert_eq!(location_of(&c), flagged(&post, "busy"));
    assert!(check.kept(&post).await.is_none(), "a refused check keeps nothing");
    let busy = get(&alice, &url(location_of(&c).split('#').next().unwrap_or_default())).await;
    assert!(busy.body.contains("Another check was running when you asked; try again."), "{}", busy.body);
    world.lock().expect("world").delay = None;

    // Off: nothing runs, and the card says so.
    h.live.update(|v| v.lookup_bluesky_check = false);
    let n = calls();
    let off = get(&alice, &url(&format!("/admin/lookup/bluesky?q={encoded}"))).await;
    assert_eq!(location_of(&off), flagged(&post, "1"));
    assert_eq!(calls(), n);
    let page = get(&alice, &url(&format!("/admin/lookup?q={account}"))).await;
    assert!(page.body.contains("Turned off in this Prism") && !page.body.contains("shows it as usual"), "{}", page.body);
    h.db.drop_db().await;
}

/// The moderation services' cards, after this Prism's: each service's
/// kind in words, a replaying stream named, negations and record versions
/// kept; the label service's and the kryphocron source's standing labels
/// carry Remove with `source=service`, another service's none, and this
/// Prism's carry `source=own`; a service row's Remove asks the service.
#[tokio::test]
async fn moderation_services_have_cards_and_the_label_services_remove_asks_it() {
    use crate::admin::health::HealthInputs;
    use crate::moderation::subscriber::{Role, Statuses};

    const SERVICE: &str = "did:web:labels.example";
    const OTHER: &str = "did:web:other-service.example";
    const KRYPHOCRON: &str = "did:web:private-labeler.example";
    let roles = [(SERVICE.to_string(), Role::Public), (OTHER.to_string(), Role::Public), (KRYPHOCRON.to_string(), Role::Kryphocron)];
    let statuses = Statuses::new(&roles);
    statuses.set_for_tests(OTHER, |s| s.replaying = true);
    let inputs = HealthInputs { moderation: Some(statuses), ..HealthInputs::default() };
    let mut file = test_support::no_auto_join();
    file.moderation.services = vec![SERVICE.to_string(), OTHER.to_string()];
    file.moderation.kryphocron_services = vec![KRYPHOCRON.to_string()];
    file.moderation.label_service = SERVICE.to_string();
    let Some(h) = harness_config("admin_lookup_service_cards", quick(), true, inputs, file).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    crate::moderation::sources::sync(p, &roles).await.expect("bind");
    let post = format!("at://{BOB}/app.bsky.feed.post/3kpost");
    let private = format!("at://{BOB}/tools.kryphocron.feed.postPrivate/3kp");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(BOB).execute(p).await.expect("label");
    for (src, uri, cid, val, neg, verified) in [
        (SERVICE, BOB, "", "porn", false, true),
        (SERVICE, BOB, "", "spam", true, true),
        (SERVICE, post.as_str(), "bafyreiexampleversion0001", "!hide", false, true),
        (SERVICE, post.as_str(), "bafyreiexampleversion0000", "!hide", true, true),
        (OTHER, BOB, "", "!takedown", false, true),
        (KRYPHOCRON, private.as_str(), "", "!hide", false, false),
    ] {
        let age = if cid.ends_with("0000") { "2 days" } else { "1 hour" };
        sqlx::query("INSERT INTO external_labels (src, uri, cid, val, neg, cts, verified, seq) VALUES ($1, $2, $3, $4, $5, now() - $6::interval, $7, 1)")
            .bind(src)
            .bind(uri)
            .bind(cid)
            .bind(val)
            .bind(neg)
            .bind(age)
            .bind(verified)
            .execute(p)
            .await
            .expect("service label");
    }

    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let at = |name: &str| labels.find(&format!("<h3>{name}</h3>")).unwrap_or_else(|| panic!("{name}: {labels}"));
    assert!(at("This Prism") < at(SERVICE) && at(SERVICE) < at(OTHER) && at(OTHER) < at(KRYPHOCRON), "{labels}");

    let prism = card(labels, "This Prism");
    assert_eq!(prism.matches("name=\"source\" value=\"own\"").count(), 1, "{prism}");

    let service = card(labels, SERVICE);
    for text in [
        "Moderation service (public list): Prism sends its labels here; its labels are on Prism&#39;s views.",
        "Not applied: not a label Prism enforces",
        "Negated",
        "a post",
        "version bafyreiexamp",
        "In force",
    ] {
        assert!(service.contains(text) || service.contains(&text.replace("&#39;", "&#x27;")), "{text}: {service}");
    }
    assert_eq!(service.matches(">!hide</span>").count(), 1, "the newest row per value only: {service}");
    assert_eq!(service.matches("action=\"/admin/labels/remove\"").count(), 2, "the standing labels, not the negated one: {service}");
    assert_eq!(service.matches("name=\"source\" value=\"service\"").count(), 2, "{service}");

    let other = card(labels, OTHER);
    for text in ["its labels are on Prism", "for apps that ask for it", "Prism is still reading this service", "Take down", "In force"] {
        assert!(other.contains(text), "{text}: {other}");
    }
    assert!(!other.contains("action=\"/admin/labels/remove\""), "another service's labels are its own: {other}");

    let kryphocron = card(labels, KRYPHOCRON);
    for text in ["Moderation service (kryphocron list)", "a record", "Signature did not verify"] {
        assert!(kryphocron.contains(text), "{text}: {kryphocron}");
    }
    assert_eq!(kryphocron.matches("name=\"source\" value=\"service\"").count(), 1, "{kryphocron}");

    // The service row's Remove asks the service, and queues the request.
    let csrf = csrf_of(&page);
    let remove = format!("{}/admin/labels/remove", h.base);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let confirm = alice.post(&remove, &[("csrf", &csrf), ("subject", BOB), ("val", "porn"), ("source", "service")]).await;
    assert!(confirm.status == 200 && confirm.body.contains(&format!("Prism asks {SERVICE} to remove the label")), "{}", confirm.body);
    assert_eq!(field(&confirm.body, "source").as_deref(), Some("service"));
    let typed = &confirm.body[confirm.body.find("type <code>").expect("typed") + 11..];
    let typed = &typed[..typed.find("</code>").expect("end")];
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let done = alice.post(&remove, &[("csrf", &csrf), ("subject", BOB), ("val", "porn"), ("source", "service"), ("confirm", "yes"), ("typed", typed)]).await;
    assert_eq!(done.status, 303, "{}", done.body);
    let queued: (String, Value) = sqlx::query_as("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_one(p).await.expect("queued");
    assert_eq!(queued, ("label remove".to_string(), json!({"subject": BOB, "val": "porn", "source": "service"})));
    h.db.drop_db().await;
}

/// A labeler of `[lookup] labelers` that is a moderation service here is
/// not asked live: Prism holds its whole stream.
#[tokio::test]
async fn a_moderation_service_is_not_asked_live() {
    let (fake, _key) = live::serve().await;
    let base = fake.lock().expect("fake").base.clone();
    let mut file = test_support::no_auto_join();
    file.moderation.services = vec![live::LIVE.to_string()];
    let ctx = settings::SettingsContext::from_file(file);
    let Some(h) = harness_built("admin_lookup_not_live", quick(), true, crate::admin::health::HealthInputs::default(), ctx, Duration::ZERO, move |admin, pool| {
        admin.with_live_labels(live::reader(pool, &base))
    })
    .await
    else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    h.live.update(|v| v.lookup_labelers = vec![live::LIVE.to_string()]);
    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(fake.lock().expect("fake").calls.is_empty(), "nothing asked");
    assert!(!page.body.contains("Asked just now"), "{}", page.body);
    h.db.drop_db().await;
}
