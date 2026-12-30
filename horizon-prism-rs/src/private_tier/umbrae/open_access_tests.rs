//! Umbrae open access: Farsight blocks for
//! every viewer, the gate, Umbrae users, bans, the close sweep, discovery
//! and health.

use std::sync::Arc;

use super::super::Umbrae;
use super::super::fake::{Host, tid};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup, umbrae_over};
use super::serving::people;
use crate::farsight::lookup::testing::{Fake, engine};
use crate::test_support::TestDb;

/// Non-members, in Farsight's DID form (24 characters after `did:plc:`).
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const DAVE: &str = "did:plc:umbraedavedddddddddddddd";

/// Another subsystem over the same database and host, its hydrator asking
/// a fresh fake Farsight (each fake has a cache of its own), its spaces
/// loaded.
async fn with_farsight(db: &TestDb, host: &Host, setup: impl FnOnce(&Fake)) -> (Arc<Umbrae>, Arc<Fake>) {
    let (farsight, fake) = engine("").await;
    setup(&fake);
    let (wire, dir) = host.parts();
    let u = umbrae_over(db, wire, dir);
    let _ = u.hydrator.set(crate::hydration::testing::hydrator_with_farsight(&db.pool, crate::aggregations::ScopeSets::default(), farsight));
    u.load().await.expect("load");
    (u, fake)
}

fn uris(v: &serde_json::Value) -> Vec<String> {
    v["posts"].as_array().map(|a| a.iter().filter_map(|p| p["uri"].as_str().map(str::to_string)).collect()).unwrap_or_default()
}

async fn writer_active(pool: &sqlx::PgPool, did: &str) {
    sqlx::query("INSERT INTO private_space_writers (did, status, checked_at) VALUES ($1, 'active', now()) ON CONFLICT (did) DO UPDATE SET status = 'active', checked_at = now()")
        .bind(did)
        .execute(pool)
        .await
        .expect("writer");
}

/// With the switch off: a member sees a non-member writer's post in their
/// group once Farsight shows the pair clear; no Farsight, no answer, a
/// flagged pair, a Farsight block or a held block each deny; two members
/// are never asked; a non-member writer of unknown status stays hidden.
#[tokio::test]
async fn a_non_member_writer_is_seen_once_farsight_shows_the_pair_clear() {
    let Some((db, host, u, _)) = setup("umbrae_open_farsight_step").await else { return };
    // Alice's group: Erin, not a member, writes; Carol, a member, reads.
    let space = umbrae::space::group_space(ALICE, "3mcccccccccc2").expect("space");
    host.group(&space, &umbrae::space::group_policy(None), &[(ERIN, true, true), (CAROL, true, false)]);
    host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("by alice"));
    host.put(&space, ERIN, "tools.umbrae.post", &tid(101), &post("by erin, not a member"));
    let (_, id) = delegate(&host, &u, ALICE, &space).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    people(&u.pool, &[ALICE, CAROL]).await;
    writer_active(&u.pool, ERIN).await;
    let alice_post = space.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    let erin_post = space.record(ERIN, "tools.umbrae.post", &tid(101)).expect("u").to_string();
    let all = vec![alice_post.clone(), erin_post.clone()];
    let seen = async |u: &Umbrae| uris(&u.posts(CAROL, &all).await.expect("posts"));

    // No Farsight configured: today's answer exactly.
    assert_eq!(seen(&u).await, std::slice::from_ref(&alice_post), "without Farsight the non-member side is unknown");

    // Clear: Carol sees Erin's post; only the Carol–Erin pair is asked.
    let (clear, fake) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&clear).await, all, "shown clear");
    let asked = fake.asked.lock().expect("asked").clone();
    assert!(!asked.is_empty() && asked.iter().all(|o| o == &[ERIN.to_string()]), "two members are never asked: {asked:?}");

    // Erin list-blocks Carol, the pair flagged, Farsight overloaded: denied.
    let (blocked, _) = with_farsight(&db, &host, |f| {
        f.pair_blocks.lock().expect("pairs").insert((CAROL.to_string(), ERIN.to_string()));
    })
    .await;
    assert_eq!(seen(&blocked).await, std::slice::from_ref(&alice_post), "a Farsight block");
    let (flagged, _) = with_farsight(&db, &host, |f| {
        f.partial_for.lock().expect("partial").insert(ERIN.to_string());
    })
    .await;
    assert_eq!(seen(&flagged).await, std::slice::from_ref(&alice_post), "a flagged pair");
    let (down, _) = with_farsight(&db, &host, |f| {
        *f.status.lock().expect("status") = 503;
        *f.error_name.lock().expect("name") = "Overloaded";
    })
    .await;
    assert_eq!(seen(&down).await, std::slice::from_ref(&alice_post), "no answer");

    // Erin's status unknown: hidden even with the pair clear.
    sqlx::query("UPDATE private_space_writers SET checked_at = now() - interval '2 days' WHERE did = $1").bind(ERIN).execute(&u.pool).await.expect("age");
    let (stale, _) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&stale).await, std::slice::from_ref(&alice_post), "an author of unknown status");
    writer_active(&u.pool, ERIN).await;

    // A block Prism holds wins over Farsight's clear.
    crate::test_support::graph::block(&u.pool, CAROL, ERIN, "3kblockcarole2").await;
    let (held, _) = with_farsight(&db, &host, |_| {}).await;
    assert_eq!(seen(&held).await, std::slice::from_ref(&alice_post), "a held block");
    db.drop_db().await;
}


/// The live switches: communities, everyone and private accounts on, open
/// access as `open`.
fn switches(u: &Umbrae, open: bool) {
    let _ = u.live.set(crate::admin::settings::LiveSettings::default());
    u.live.get().expect("live").update(|v| {
        v.umbrae_communities_enabled = true;
        v.umbrae_communities_everyone = true;
        v.umbrae_private_accounts_enabled = true;
        v.umbrae_open_access = open;
    });
}

/// A non-member's actors row and writer status, active.
async fn non_member(pool: &sqlx::PgPool, did: &str) {
    crate::test_support::actors::put(pool, did, &[("account_status", "'active'"), ("status_checked_at", "now()")]).await;
    writer_active(pool, did).await;
}

async fn ban(u: &Umbrae, did: &str) {
    assert!(crate::private_tier::umbrae_bans::ban(&mut u.pool.acquire().await.expect("conn"), did, "did:plc:operator").await.expect("ban"));
    u.bans().reload(&u.pool).await.expect("reload");
}

/// The helper: a ban first, then membership, then the switch; `admitted`
/// is `is_member` with the switch off; a banned account never sees the
/// Umbrae labelers.
#[tokio::test]
async fn access_is_ban_then_member_then_open() {
    use super::super::access::UmbraeAccess;
    let Some((db, _host, u, _space)) = setup("umbrae_open_access_helper").await else { return };
    people(&u.pool, &[ALICE]).await;
    switches(&u, false);
    assert_eq!(u.access(ALICE).await.expect("a"), UmbraeAccess::Member);
    assert_eq!(u.access(DAVE).await.expect("a"), UmbraeAccess::Refused);
    assert!(!u.everyone_admitted(DAVE, false) && u.everyone_admitted(ALICE, true));
    assert!(!u.umbrae_viewer(DAVE).await.expect("v"));
    switches(&u, true);
    assert_eq!(u.access(DAVE).await.expect("a"), UmbraeAccess::Open);
    assert!(u.everyone_admitted(DAVE, false));
    assert!(u.umbrae_viewer(DAVE).await.expect("v") && u.umbrae_viewer(ALICE).await.expect("v"));
    ban(&u, DAVE).await;
    ban(&u, ALICE).await;
    assert_eq!(u.access(DAVE).await.expect("a"), UmbraeAccess::Banned);
    assert_eq!(u.access(ALICE).await.expect("a"), UmbraeAccess::Banned, "members alike");
    assert!(!u.everyone_admitted(DAVE, false));
    assert!(!u.umbrae_viewer(DAVE).await.expect("v") && !u.umbrae_viewer(ALICE).await.expect("v"));
    db.drop_db().await;
}

/// `checkAccess` on everyone spaces: off, a non-member gets `not_admitted`
/// and its own space `owner_not_admitted`; on, it reads and writes a
/// member's (`FULL`) and its own answers; banned, `NONE` (`banned`) as the
/// repo, and for every repo on a banned authority's space. A group is never
/// answered, whoever asks.
#[tokio::test]
async fn everyone_spaces_take_umbrae_users_while_open() {
    use super::super::communities::Answer;
    let Some((db, _host, u, space)) = setup("umbrae_open_check_access").await else { return };
    let sets = crate::aggregations::ScopeSets { members: [ALICE.to_string(), BOB.to_string()].into_iter().collect(), ..Default::default() };
    let _ = u.hydrator.set(crate::hydration::testing::hydrator(&u.pool, sets));
    let everyone = |owner: &str| umbrae_core::uri::SpaceRef::new(owner, umbrae::SPACE_TYPE, umbrae_lexicons::EVERYONE_SKEY).expect("space");
    let (alice, dave) = (everyone(ALICE), everyone(DAVE));
    switches(&u, false);
    assert_eq!(u.check_access(&alice, Some(BOB), None).await.0, Answer::FULL, "a member, as today");
    assert_eq!(u.check_access(&alice, Some(DAVE), None).await.1, "not_admitted");
    assert_eq!(u.check_access(&dave, Some(DAVE), None).await.1, "owner_not_admitted");
    switches(&u, true);
    let (a, why, _) = u.check_access(&alice, Some(DAVE), None).await;
    assert_eq!((a, why), (Answer::FULL, "admitted"));
    let (a, why, _) = u.check_access(&dave, Some(DAVE), None).await;
    assert_eq!((a, why), (Answer::FULL, "owner"));
    assert_eq!(u.check_access(&dave, Some(BOB), None).await.0, Answer::FULL, "a member in an Umbrae user's everyone space");
    assert_eq!(u.check_access(&space, Some(DAVE), None).await.0, Answer::NONE, "a group is never opened");
    ban(&u, DAVE).await;
    assert_eq!(u.check_access(&alice, Some(DAVE), None).await.1, "banned");
    assert_eq!(u.check_access(&dave, Some(BOB), None).await.1, "banned", "a banned authority's space");
    ban(&u, ALICE).await;
    assert_eq!(u.check_access(&alice, Some(BOB), None).await.1, "banned");
    db.drop_db().await;
}

/// Not a shortcut: with open access on, an Umbrae user not listed in a
/// members' group gets nothing from it on any read, while an Umbrae user
/// the group lists reads it (with Farsight showing the pairs clear).
#[tokio::test]
async fn open_access_opens_no_group() {
    let Some((db, host, u, space)) = setup("umbrae_open_no_shortcut").await else { return };
    host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("for the group"));
    let (_, id) = delegate(&host, &u, BOB, &space).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB]).await;
    non_member(&u.pool, CAROL).await;
    non_member(&u.pool, DAVE).await;
    let (u, _) = with_farsight(&db, &host, |_| {}).await;
    switches(&u, true);
    let p = space.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    assert_eq!(uris(&u.posts(CAROL, std::slice::from_ref(&p)).await.expect("posts")), std::slice::from_ref(&p), "a listed Umbrae user reads");
    assert!(uris(&u.posts(DAVE, std::slice::from_ref(&p)).await.expect("posts")).is_empty());
    assert!(u.spaces_view(DAVE).await.expect("spaces")["spaces"].as_array().expect("a").is_empty());
    assert!(u.feed(DAVE, None, 50, None).await.expect("feed").items.is_empty());
    assert!(u.thread(DAVE, &p, 6, 6).await.expect("thread").is_none());
    assert!(u.notifications(DAVE, 50, None).await.expect("n").0.items.is_empty());
    db.drop_db().await;
}

/// One call over HTTP: `(status, body)`.
async fn call(base: &str, method: &str, who: &str, key: u8, get: bool, body: serde_json::Value) -> (u16, serde_json::Value) {
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, mint, signing_key};
    let nsid = method.split('?').next().unwrap_or(method);
    let token = mint(&signing_key(key), who, &format!("did:web:{AUDIENCE_HOST}"), Some(nsid));
    let client = reqwest::Client::new();
    let url = format!("{base}/xrpc/{method}");
    let r = if get { client.get(url) } else { client.post(url).json(&body) };
    let r = r.header("authorization", format!("Bearer {token}")).header(super::super::routes::DIRECT_HEADER, "1").send().await.expect("request");
    (r.status().as_u16(), r.json().await.unwrap_or(serde_json::Value::Null))
}

/// A server over `u`, its private bucket `limits`.
async fn serve(u: &Arc<Umbrae>, keys: &[(&str, u8)], limits: crate::xrpc::RateLimits) -> String {
    use crate::kryphocron_glue::jwt::testing::{StubFetcher, signing_key, verifier};
    let fetcher = StubFetcher::default();
    for (did, key) in keys {
        fetcher.set_key(did, signing_key(*key));
    }
    let (auth, drainer) = verifier(fetcher, 10, 4);
    std::mem::forget(drainer);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits,
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(serde_json::json!({})),
        membership: Default::default(),
    };
    let state = super::super::routes::UmbraeState {
        app: app.clone(),
        umbrae: Arc::clone(u),
        window: Arc::default(),
        floors: crate::config::PrivateReadFloors::default(),
        blobs: Arc::new(tokio::sync::Semaphore::new(1)),
        blob_viewers: Arc::default(),
        readers: super::super::readers::Readers::new(None, Vec::new(), None),
    };
    let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
    let router = crate::xrpc::router::finalize(super::super::routes::router(state, true), app, cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<std::net::SocketAddr>()).await.expect("serve") });
    format!("http://{addr}")
}

/// Every gate over HTTP. Off: a non-member gets today's answers exactly.
/// On: it passes `putDelegations`, the direct reads and the community
/// methods; private-account `register` stays `NotAdmitted`. Banned, member
/// or not: 403 `Banned` on each, the private-account viewer methods too,
/// and empty labeler answers; a banned caller is still charged.
#[tokio::test]
async fn the_gates_over_http() {
    use serde_json::json;
    use umbrae_lexicons::{COMMUNITY_LIST_MINE, PRIVATE_GET_ACCESS, PRIVATE_REGISTER};
    use super::super::routes::{GET_LABELERS, GET_SPACES, PUT_DELEGATIONS};
    let Some((db, _host, u, _space)) = setup("umbrae_open_gates_http").await else { return };
    people(&u.pool, &[BOB]).await;
    switches(&u, false);
    let base = serve(&u, &[(BOB, 3), (DAVE, 4)], crate::xrpc::RateLimits::new()).await;
    let delegations = json!({"delegations": []});
    let not_enrolled = json!({"error": "NotEnrolled", "message": "Not enrolled in this AppView"});
    let not_admitted = |who: &str| json!({"error": "NotAdmitted", "message": format!("This {who} app does not admit the account")});
    let banned = json!({"error": "Banned", "message": "This account may not use Umbrae here"});

    // Off: today's answers.
    assert_eq!(call(&base, PUT_DELEGATIONS, DAVE, 4, false, delegations.clone()).await, (400, not_enrolled.clone()));
    assert_eq!(call(&base, GET_SPACES, DAVE, 4, true, json!(null)).await, (400, not_enrolled.clone()));
    assert_eq!(call(&base, COMMUNITY_LIST_MINE, DAVE, 4, true, json!(null)).await, (403, not_admitted("managing")));
    assert_eq!(call(&base, PRIVATE_REGISTER, DAVE, 4, false, json!({})).await, (403, not_admitted("serving")));
    assert_eq!(call(&base, GET_LABELERS, DAVE, 4, true, json!(null)).await, (200, json!({"labelers": []})));
    assert_eq!(call(&base, GET_SPACES, BOB, 3, true, json!(null)).await.0, 200, "a member");

    // On: an Umbrae user passes; an owner stays a member.
    switches(&u, true);
    assert_eq!(call(&base, PUT_DELEGATIONS, DAVE, 4, false, delegations.clone()).await.0, 200);
    let (status, body) = call(&base, GET_SPACES, DAVE, 4, true, json!(null)).await;
    assert_eq!((status, body["spaces"].as_array().map(Vec::len)), (200, Some(0)), "nothing it isn't listed in");
    assert_eq!(call(&base, COMMUNITY_LIST_MINE, DAVE, 4, true, json!(null)).await.0, 200);
    assert_eq!(call(&base, PRIVATE_REGISTER, DAVE, 4, false, json!({})).await, (403, not_admitted("serving")), "owners stay members");

    // Banned, member or not.
    ban(&u, DAVE).await;
    ban(&u, BOB).await;
    for (who, key) in [(DAVE, 4), (BOB, 3)] {
        assert_eq!(call(&base, PUT_DELEGATIONS, who, key, false, delegations.clone()).await, (403, banned.clone()), "{who}");
        assert_eq!(call(&base, GET_SPACES, who, key, true, json!(null)).await, (403, banned.clone()), "{who}");
        assert_eq!(call(&base, COMMUNITY_LIST_MINE, who, key, true, json!(null)).await, (403, banned.clone()), "{who}");
        assert_eq!(call(&base, PRIVATE_REGISTER, who, key, false, json!({})).await, (403, banned.clone()), "{who}");
        assert_eq!(call(&base, &format!("{PRIVATE_GET_ACCESS}?actor={ALICE}"), who, key, true, json!(null)).await.1, banned.clone(), "{who}: a viewer method");
        assert_eq!(call(&base, GET_LABELERS, who, key, true, json!(null)).await, (200, json!({"labelers": []})), "{who}");
    }

    // Still charged: past the private burst, 429 instead of 403.
    let tight = crate::config::RateLimitsConfig { private: crate::config::RateClassConfig::new(0.001, 2), ..crate::config::RateLimitsConfig::default() };
    let base = serve(&u, &[(DAVE, 4)], crate::xrpc::RateLimits::from_config(&tight)).await;
    let statuses: Vec<u16> = {
        let mut out = Vec::new();
        for _ in 0..3 {
            out.push(call(&base, GET_SPACES, DAVE, 4, true, json!(null)).await.0);
        }
        out
    };
    assert_eq!(statuses, [403, 403, 429]);
    db.drop_db().await;
}

/// `tools.umbrae.community.cancelInvitation` over HTTP: a POST taking
/// `{key, did}` on the private bucket; a moderator gets `{}`; a member who
/// moderates nothing 403 `NotAllowed`, as `invite` gives it; a pending
/// invitation no longer there, or a member, 400 `InvitationNotPending`.
/// Communities off: 503.
#[tokio::test]
async fn cancel_invitation_over_http() {
    use serde_json::json;
    use super::super::community_routes::{CANCEL_INVITATION, INVITE};
    let Some((db, _host, u, _space)) = setup("umbrae_cancel_invite_http").await else { return };
    people(&u.pool, &[ALICE, BOB]).await;
    switches(&u, false);
    let settings = |moderators: Vec<String>| super::super::communities::Settings {
        name: "Art".into(),
        description: None,
        join_mode: "invite".into(),
        default_role: umbrae::community::Role::Reader,
        labeler: None,
        listed: false,
        moderators,
    };
    let id = u.create_community("art", &settings(vec![]), "did:plc:operator").await.expect("db").expect("made");
    for who in [ALICE, BOB] {
        assert!(u.admin_set_member(id, who, umbrae::community::Role::Writer, "did:plc:operator").await.expect("db"));
    }
    assert!(u.save_community(id, &settings(vec![BOB.to_string()]), "did:plc:operator").await.expect("db"));
    let base = serve(&u, &[(ALICE, 2), (BOB, 3)], crate::xrpc::RateLimits::new()).await;
    let ask = json!({"key": "art", "did": CAROL});
    assert_eq!(call(&base, INVITE, BOB, 3, false, ask.clone()).await, (200, json!({"state": "invited"})));
    let refused = call(&base, INVITE, ALICE, 2, false, json!({"key": "art", "did": DAVE})).await;
    assert_eq!(refused.0, 403);
    assert_eq!(call(&base, CANCEL_INVITATION, ALICE, 2, false, ask.clone()).await, refused, "the refusal invite gives a non-moderator");
    assert_eq!(call(&base, CANCEL_INVITATION, BOB, 3, false, ask.clone()).await, (200, json!({})));
    let again = call(&base, CANCEL_INVITATION, BOB, 3, false, ask.clone()).await;
    assert_eq!((again.0, again.1["error"].as_str()), (400, Some("InvitationNotPending")), "{}", again.1);
    let member = call(&base, CANCEL_INVITATION, BOB, 3, false, json!({"key": "art", "did": ALICE})).await;
    assert_eq!((member.0, member.1["error"].as_str()), (400, Some("InvitationNotPending")));
    let unknown = call(&base, CANCEL_INVITATION, BOB, 3, false, json!({"key": "nope", "did": CAROL})).await;
    assert_eq!((unknown.0, unknown.1["error"].as_str()), (400, Some("CommunityNotFound")));
    let bad = call(&base, CANCEL_INVITATION, BOB, 3, false, json!({"key": "art", "did": "not a did"})).await;
    assert_eq!((bad.0, bad.1["error"].as_str()), (400, Some("InvalidRequest")));
    // `invite`'s `nameInviter` is kept with the invitation; absent, it's off.
    let named = |did: &'static str| {
        let pool = u.pool.clone();
        async move {
            sqlx::query_scalar::<_, bool>("SELECT name_inviter FROM private_umbrae_community_invites WHERE did = $1 ORDER BY id DESC LIMIT 1").bind(did).fetch_one(&pool).await.expect("row")
        }
    };
    assert!(!named(CAROL).await, "off by default");
    assert_eq!(call(&base, INVITE, BOB, 3, false, json!({"key": "art", "did": CAROL, "nameInviter": true})).await, (200, json!({"state": "invited"})));
    assert!(named(CAROL).await);
    assert!(crate::admin::usage::registered().iter().any(|(n, r)| n == CANCEL_INVITATION && *r == "private"));
    // Communities off: 503.
    u.live.get().expect("live").update(|v| v.umbrae_communities_enabled = false);
    assert_eq!(call(&base, CANCEL_INVITATION, BOB, 3, false, ask).await.0, 503);
    db.drop_db().await;
}

const FRANK: &str = "did:plc:umbraefrankfffffffffffff";

/// Posting end to end: an Umbrae user's group is synced from its own
/// delegation; a second Umbrae user it lists reads the post; a third it
/// doesn't list, and a ready member it doesn't list, get nothing, in
/// notifications either; the moderation path still holds it.
#[tokio::test]
async fn an_umbrae_users_group_reads_to_its_listed_members_only() {
    let Some((db, host, u, _)) = setup("umbrae_open_posting").await else { return };
    assert_eq!(FRANK.len(), 32);
    let space = umbrae::space::group_space(ERIN, "3mdddddddddd2").expect("space");
    host.account(ERIN);
    host.group(&space, &umbrae::space::group_policy(None), &[(DAVE, true, true)]);
    host.put(&space, ERIN, "tools.umbrae.post", &tid(100), &post("for my besties"));
    host.put(&space, DAVE, "tools.umbrae.post", &tid(101), &post("hi erin"));
    people(&u.pool, &[CAROL]).await;
    for d in [ERIN, DAVE, FRANK] {
        non_member(&u.pool, d).await;
    }
    let (u, _) = with_farsight(&db, &host, |_| {}).await;
    switches(&u, true);
    let (status, id) = delegate(&host, &u, ERIN, &space).await;
    assert_eq!(status.word(), "ok", "the Umbrae user's own delegation");
    u.sync_one(id.expect("id"), false).await.expect("sync");
    let p = space.record(ERIN, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    let reply = space.record(DAVE, "tools.umbrae.post", &tid(101)).expect("u").to_string();
    let both = vec![p.clone(), reply.clone()];
    assert_eq!(uris(&u.posts(DAVE, &both).await.expect("posts")), both, "a listed Umbrae user");
    assert_eq!(uris(&u.posts(ERIN, &both).await.expect("posts")), both, "its author");
    for outsider in [FRANK, CAROL] {
        assert!(uris(&u.posts(outsider, &both).await.expect("posts")).is_empty(), "{outsider}");
        assert!(u.spaces_view(outsider).await.expect("spaces")["spaces"].as_array().expect("a").is_empty(), "{outsider}");
        assert!(u.notifications(outsider, 50, None).await.expect("n").0.items.is_empty(), "{outsider}");
    }
    assert!(u.held_post(&p).await.expect("held").is_some(), "held for the moderation paths");
    db.drop_db().await;
}

/// An Umbrae user's use is written at most once an hour; without an
/// `actors` row its identity refresh is queued, and until the row exists
/// it reads nothing of its own group.
#[tokio::test]
async fn an_umbrae_user_is_noted_and_refreshed() {
    let Some((db, host, u, _)) = setup("umbrae_open_noted").await else { return };
    switches(&u, true);
    u.note_open_user(DAVE).await;
    let queued: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM identity_refresh WHERE did = $1)").bind(DAVE).fetch_one(&u.pool).await.expect("q");
    assert!(queued, "the refresh that makes its actors row");
    let first: i64 = sqlx::query_scalar("SELECT count(*) FROM umbrae_open_users WHERE did = $1").bind(DAVE).fetch_one(&u.pool).await.expect("row");
    assert_eq!(first, 1, "written");
    sqlx::query("DELETE FROM umbrae_open_users").execute(&u.pool).await.expect("clear");
    u.note_open_user(DAVE).await;
    let again: i64 = sqlx::query_scalar("SELECT count(*) FROM umbrae_open_users").fetch_one(&u.pool).await.expect("count");
    assert_eq!(again, 0, "not again within the hour");
    // No actors row: it reads nothing of its own group; then it does.
    let space = umbrae::space::group_space(DAVE, "3meeeeeeeeee2").expect("space");
    host.account(DAVE);
    host.group(&space, &umbrae::space::group_policy(None), &[]);
    host.put(&space, DAVE, "tools.umbrae.post", &tid(100), &post("mine"));
    let (_, id) = delegate(&host, &u, DAVE, &space).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    writer_active(&u.pool, DAVE).await;
    let p = space.record(DAVE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    assert!(uris(&u.posts(DAVE, std::slice::from_ref(&p)).await.expect("posts")).is_empty(), "no actors row: fail closed");
    crate::test_support::actors::put(&u.pool, DAVE, &[("account_status", "'active'"), ("status_checked_at", "now()")]).await;
    assert_eq!(uris(&u.posts(DAVE, std::slice::from_ref(&p)).await.expect("posts")), std::slice::from_ref(&p));
    db.drop_db().await;
}

/// A ban: every viewer loses the account's posts at once, the moderation
/// path keeps them; a sync while banned neither stores nor deletes its
/// records; a banned authority's space is hidden and survives the stale
/// sweep. A lift serves the copy again at once, and the next sync catches
/// up. After the retention (0 here), the copy is purged and `purged_at`
/// set; a banned member keeps its `members` row.
#[tokio::test]
async fn a_ban_freezes_then_purges() {
    let Some((db, host, u, _)) = setup("umbrae_open_bans").await else { return };
    let space = umbrae::space::group_space(ALICE, "3mffffffffff2").expect("space");
    host.group(&space, &umbrae::space::group_policy(None), &[(ERIN, true, true), (CAROL, true, false)]);
    host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("by alice"));
    host.put(&space, ERIN, "tools.umbrae.post", &tid(101), &post("by erin"));
    let (_, id) = delegate(&host, &u, ALICE, &space).await;
    let id = id.expect("id");
    u.sync_one(id, false).await.expect("sync");
    people(&u.pool, &[ALICE, CAROL]).await;
    writer_active(&u.pool, ERIN).await;
    let (u, _) = with_farsight(&db, &host, |_| {}).await;
    switches(&u, false);
    let alice_post = space.record(ALICE, "tools.umbrae.post", &tid(100)).expect("u").to_string();
    let erin_post = space.record(ERIN, "tools.umbrae.post", &tid(101)).expect("u").to_string();
    let newer = space.record(ERIN, "tools.umbrae.post", &tid(102)).expect("u").to_string();
    let all = vec![alice_post.clone(), erin_post.clone(), newer.clone()];
    let seen = async |u: &Umbrae| uris(&u.posts(CAROL, &all).await.expect("posts"));
    let erin_rows = async |u: &Umbrae| -> Vec<String> {
        super::engine::rows(u, id).await.into_iter().filter(|r| r.0 == ERIN).map(|r| r.2).collect()
    };
    assert_eq!(seen(&u).await, [alice_post.clone(), erin_post.clone()]);

    ban(&u, ERIN).await;
    assert_eq!(seen(&u).await, std::slice::from_ref(&alice_post), "hidden from everyone at once");
    assert!(u.held_post(&erin_post).await.expect("held").is_some(), "kept for moderators");
    host.delete(&space, ERIN, "tools.umbrae.post", &tid(101));
    host.put(&space, ERIN, "tools.umbrae.post", &tid(102), &post("while banned"));
    u.sync_one(id, false).await.expect("sync");
    assert_eq!(erin_rows(&u).await, [tid(101)], "frozen: nothing stored, nothing deleted");

    // A banned authority: its space is hidden, and the stale sweep keeps it.
    ban(&u, ALICE).await;
    assert!(seen(&u).await.is_empty());
    assert!(u.spaces_view(CAROL).await.expect("spaces")["spaces"].as_array().expect("a").is_empty());
    sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '400 days' WHERE id = $1").bind(id).execute(&u.pool).await.expect("age");
    u.sweep().await.expect("sweep");
    assert!(u.held(id).is_some(), "kept for moderators");
    assert!(crate::private_tier::umbrae_bans::unban(&u.pool, ALICE).await.expect("lift"));
    sqlx::query("UPDATE private_spaces SET synced_at = now() WHERE id = $1").bind(id).execute(&u.pool).await.expect("fresh");
    u.load().await.expect("reload");

    // Lifted inside the window: served at once, then caught up.
    assert!(crate::private_tier::umbrae_bans::unban(&u.pool, ERIN).await.expect("lift"));
    u.bans().reload(&u.pool).await.expect("reload");
    assert_eq!(seen(&u).await, [alice_post.clone(), erin_post.clone()], "the held copy again");
    u.sync_one(id, false).await.expect("sync");
    assert_eq!(erin_rows(&u).await, [tid(102)], "the next sync caught up");

    // Banned again with no retention: purged, the ban marked.
    u.live.get().expect("live").update(|v| v.umbrae_ban_retention_days = 0);
    ban(&u, ERIN).await;
    assert_eq!(u.purge_due_bans().await.expect("purge"), 1);
    assert!(erin_rows(&u).await.is_empty(), "its records in a member's space are gone");
    let purged: bool = sqlx::query_scalar("SELECT purged_at IS NOT NULL FROM umbrae_bans WHERE did = $1").bind(ERIN).fetch_one(&u.pool).await.expect("row");
    assert!(purged);
    assert_eq!(u.purge_due_bans().await.expect("purge"), 0, "once");
    // A banned member keeps its membership.
    ban(&u, CAROL).await;
    let member: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE did = $1)").bind(CAROL).fetch_one(&u.pool).await.expect("m");
    assert!(member);
    db.drop_db().await;
}

/// Turning open access off: within `retention_days` nothing is dropped;
/// past it, a space only an Umbrae user kept goes and one a member reads
/// stays; 0 drops nothing; on again before then keeps everything.
#[tokio::test]
async fn the_close_sweep_drops_only_what_umbrae_users_alone_kept() {
    let Some((db, host, u, _)) = setup("umbrae_open_close").await else { return };
    people(&u.pool, &[CAROL]).await;
    host.account(DAVE);
    let alone = umbrae::space::group_space(DAVE, "3mgggggggggg2").expect("space");
    let shared = umbrae::space::group_space(DAVE, "3mhhhhhhhhhh2").expect("space");
    host.group(&alone, &umbrae::space::group_policy(None), &[]);
    host.group(&shared, &umbrae::space::group_policy(None), &[(CAROL, true, false)]);
    let mut ids = Vec::new();
    for s in [&alone, &shared] {
        host.put(s, DAVE, "tools.umbrae.post", &tid(100), &post("x"));
        let (_, id) = delegate(&host, &u, DAVE, s).await;
        let id = id.expect("id");
        u.sync_one(id, false).await.expect("sync");
        ids.push(id);
    }
    sqlx::query("INSERT INTO umbrae_open_users (did) VALUES ($1)").bind(DAVE).execute(&u.pool).await.expect("user");
    switches(&u, true);
    u.open_switched(true).await.expect("on");
    switches(&u, false);
    u.open_switched(false).await.expect("off");
    let age = async |u: &Umbrae| {
        sqlx::query("UPDATE worker_state SET value = to_jsonb(now() - interval '31 days') WHERE key = $1").bind(super::super::open_close::CLOSED_KEY).execute(&u.pool).await.expect("age");
    };
    assert_eq!(u.close_sweep().await.expect("sweep"), 0, "within the window");
    // 0 keeps them until the usual stale drop.
    u.live.get().expect("live").update(|v| v.umbrae_open_retention_days = 0);
    age(&u).await;
    assert_eq!(u.close_sweep().await.expect("sweep"), 0, "0 drops nothing");
    // On again before the window: the close time goes, nothing is dropped.
    u.live.get().expect("live").update(|v| v.umbrae_open_retention_days = 30);
    u.open_switched(true).await.expect("on");
    assert_eq!(u.close_sweep().await.expect("sweep"), 0, "no close time");
    // Off for longer than the window: the space only it kept goes.
    u.open_switched(false).await.expect("off");
    age(&u).await;
    assert_eq!(u.close_sweep().await.expect("sweep"), 1);
    assert!(u.held(ids[0]).is_none(), "only the Umbrae user kept it");
    assert!(u.held(ids[1]).is_some(), "a member reads it");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM umbrae_open_users").fetch_one(&u.pool).await.expect("count");
    assert_eq!(left, 0, "its row goes");
    db.drop_db().await;
}

/// Health: the counts after a sweep's refresh, by authority; the records
/// warning past `warn_records` and never at 0; Farsight's absence shown.
#[tokio::test]
async fn health_counts_and_warnings() {
    use super::super::health::records_warning;
    let Some((db, host, u, space)) = setup("umbrae_open_health").await else { return };
    host.put(&space, ALICE, "tools.umbrae.post", &tid(100), &post("x"));
    let (_, id) = delegate(&host, &u, BOB, &space).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    people(&u.pool, &[ALICE]).await;
    host.account(DAVE);
    let mine = umbrae::space::group_space(DAVE, "3miiiiiiiiii2").expect("space");
    host.group(&mine, &umbrae::space::group_policy(None), &[]);
    host.put(&mine, DAVE, "tools.umbrae.post", &tid(100), &post("y"));
    host.put(&mine, DAVE, "tools.umbrae.post", &tid(101), &post("z"));
    let (_, id) = delegate(&host, &u, DAVE, &mine).await;
    u.sync_one(id.expect("id"), false).await.expect("sync");
    sqlx::query("INSERT INTO umbrae_open_users (did) VALUES ($1)").bind(DAVE).execute(&u.pool).await.expect("user");
    ban(&u, FRANK).await;
    switches(&u, true);
    assert_eq!(u.facts().await.expect("facts").open_counts.at, None, "nothing counted before a sweep");
    let c = u.refresh_open_counts().await.expect("counts");
    assert_eq!((c.users, c.bans_held, c.bans_purged, c.spaces_member, c.spaces_open), (1, 1, 0, 1, 1));
    let open_records: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id WHERE s.authority = $1").bind(DAVE).fetch_one(&u.pool).await.expect("n");
    assert!(open_records >= 2 && c.records_open == open_records && c.records_member >= 1, "{c:?}");
    let f = u.facts().await.expect("facts");
    assert_eq!(f.open_counts, c);
    assert!(f.open && !f.farsight, "no Farsight configured");
    let total = u64::try_from(c.records()).expect("n");
    assert!(records_warning(&c, total - 1).is_some_and(|w| w.contains(&format!("holds {total} Umbrae records"))));
    assert!(records_warning(&c, total).is_none() && records_warning(&c, 0).is_none());
    db.drop_db().await;
}
