//! Umbrae private accounts at their serving app (umbrae-private-accounts
//! v1): register, `checkAccess`, the rules checked live, follow requests,
//! the read surface with identical not-found answers, the moderator bypass
//! and unregister.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{followers_space, group_policy, managed_policy};
use umbrae_core::uri::SpaceRef;

use super::super::client::{ClientKeys, client_id};
use super::super::communities::Answer;
use super::super::fake::{Host, tid};
use super::super::private_accounts::{self as pa, POST, RULES};
use umbrae::space::private_space;
use umbrae_lexicons::PRIVATE_RULE_FOLLOWING as RULE_FOLLOWING;
use super::super::private_serve::Refusal;
use super::super::seal::StateKey;
use super::super::writers::Writers;
use super::super::{Kind, Umbrae};
use super::engine::{ALICE, BOB, CAROL, config};
use super::serving::people;
use crate::test_support::TestDb;

const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
const OWN: &str = "did:web:prism.example#umbrae_app";
const OTHER: &str = "did:web:other.example#umbrae_app";
const AT: &str = "2026-11-27T10:00:00.000Z";

struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    space: SpaceRef,
    followers: SpaceRef,
}

fn keys() -> ClientKeys {
    let mut bytes = [0u8; 32];
    bytes[31] = 7;
    ClientKeys::from_secrets(Some(&crate::config::Secret32::from_hex(&hex::encode(bytes)).expect("secret")), None, None).expect("keys")
}

fn post(text: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": AT})
}

fn reply(root: &str, parent: &str, cid: &str) -> Value {
    json!({"$type": POST, "text": "re", "createdAt": AT, "reply": {"root": {"uri": root, "cid": cid}, "parent": {"uri": parent, "cid": cid}}})
}

impl World {
    fn uri(&self, author: &str, n: u64) -> String {
        self.space.record(author, POST, &tid(n)).expect("uri").to_string()
    }

    /// Re-sync every held space.
    async fn sync_all(&self) {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM private_spaces WHERE NOT pending ORDER BY id").fetch_all(&self.u.pool).await.expect("ids");
        for id in ids {
            self.u.sync_one(id, false).await.expect("sync");
        }
    }

    async fn records(&self, viewer: &str) -> Vec<String> {
        let (items, _) = self.u.list_private_records(viewer, ALICE, POST, 50, None).await.expect("db").expect("served");
        items.iter().filter_map(|i| i["uri"].as_str().map(str::to_string)).collect()
    }
}

/// Alice private here: her private space names this app, holds two posts,
/// and Bob is her approved follower; Carol and Dan are not. The switch on.
async fn world(name: &str) -> Option<World> {
    let db = crate::test_support::fresh_db(name).await?;
    let host = Host::new();
    let (wire, dir) = host.parts();
    let u = Umbrae::new(db.pool.clone(), config(), "prism.example", Some(StateKey::new(&[9; 32])), wire, dir, Some(keys()), Writers::new(None, None));
    let live = crate::admin::settings::LiveSettings::default();
    live.update(|v| v.umbrae_private_accounts_enabled = true);
    let _ = u.live.set(live);
    people(&u.pool, &[ALICE, BOB, CAROL, DAN]).await;
    let space = private_space(ALICE).expect("space");
    host.account(ALICE);
    host.group(&space, &managed_policy(OWN), &[]);
    host.put(&space, ALICE, POST, &tid(1), &post("one"));
    host.put(&space, ALICE, POST, &tid(2), &post("two"));
    let followers = followers_space(ALICE).expect("followers");
    host.group(&followers, &group_policy(None), &[(BOB, true, false)]);
    let token = host.delegation(ALICE, &followers);
    let got = u.register_private(ALICE, Some(&token)).await.expect("db");
    assert_eq!(got, Ok("ok"), "registered, followers delegated");
    let w = World { db, host, u, space, followers };
    w.sync_all().await;
    Some(w)
}

/// `checkAccess` on a private space: nothing for an owner not registered;
/// read for Prism's own client only; for an account, never read, and write
/// only while it passes the rules. A hidden-post reader gets nothing more.
#[tokio::test]
async fn check_access_answers_by_the_rules() {
    let Some(w) = world("umbrae_pa_check_access").await else { return };
    let own = client_id("prism.example");
    assert_eq!(w.u.check_access(&w.space, None, Some(&own)).await.0, Answer::READ);
    assert_eq!(w.u.check_access(&w.space, None, Some("https://other.example/client.json")).await.0, Answer::NONE);
    assert_eq!(w.u.check_access(&w.space, Some(BOB), None).await.0, Answer { read: false, write: true });
    assert_eq!(w.u.check_access(&w.space, Some(CAROL), None).await.0, Answer::NONE);
    let carols = private_space(CAROL).expect("space");
    assert_eq!(w.u.check_access(&carols, None, Some(&own)).await.0, Answer::NONE, "not registered here");
    // A private space at another key is not one.
    let odd = SpaceRef::new(ALICE, pa::PRIVATE_SPACE_TYPE, "other").expect("space");
    assert_eq!(w.u.check_access(&odd, None, Some(&own)).await.0, Answer::NONE);
    w.db.drop_db().await;
}

/// The rules apply live: approved followers by default; a rules record
/// changes who sees at once, old posts included; an empty allow is the
/// owner alone. Not allowed and missing answer the same.
#[tokio::test]
async fn the_rules_apply_live_and_answers_match() {
    let Some(w) = world("umbrae_pa_rules_live").await else { return };
    let held = w.u.all_held().values().find(|h| h.kind == Kind::Private).cloned().expect("held");
    let rows: Vec<String> = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE space_id = $1 AND collection = $2").bind(held.id).bind(POST).fetch_all(&w.u.pool).await.expect("rows");
    assert_eq!(rows, ["pa_post", "pa_post"]);
    assert_eq!(w.records(ALICE).await.len(), 2, "the owner");
    assert_eq!(w.records(BOB).await, [w.uri(ALICE, 2), w.uri(ALICE, 1)], "an approved follower, newest first");
    assert!(w.records(CAROL).await.is_empty());
    // Not allowed and missing: one answer.
    let public = format!("at://{ALICE}/{POST}/{}", tid(1));
    let missing = format!("at://{ALICE}/{POST}/{}", tid(9));
    let carol = w.u.get_private_records(CAROL, &[public.clone(), missing.clone()]).await.expect("get");
    let nf = "tools.umbrae.private.getRecords#notFound";
    assert_eq!(carol, json!({"records": [{"$type": nf, "uri": public}, {"$type": nf, "uri": missing}]}));
    let bob = w.u.get_private_records(BOB, &[public.clone(), missing.clone()]).await.expect("get");
    assert_eq!(bob["records"][0]["uri"], json!(w.uri(ALICE, 1)), "either form names the record");
    assert_eq!(bob["records"][0]["$type"], json!("tools.umbrae.private.getRecords#record"));
    assert_eq!(bob["records"][1], json!({"$type": nf, "uri": missing}), "in order");
    // An account not private here.
    assert_eq!(w.u.list_private_records(BOB, CAROL, POST, 50, None).await.expect("db"), Err(Refusal::AccountNotFound));
    // A rules record that fails validation is the owner alone.
    w.host.put(&w.space, ALICE, RULES, "self", &json!({"$type": RULES, "allow": "everyone"}));
    w.sync_all().await;
    assert!(w.records(BOB).await.is_empty());
    // An empty allow: the owner alone, at once.
    w.host.put(&w.space, ALICE, RULES, "self", &json!({"$type": RULES, "allow": [], "createdAt": AT}));
    w.sync_all().await;
    assert!(w.records(BOB).await.is_empty());
    assert_eq!(w.records(ALICE).await.len(), 2);
    // An unknown rule grants nothing; following needs a follow.
    w.host.put(&w.space, ALICE, RULES, "self", &json!({"$type": RULES, "allow": [{"$type": "tools.umbrae.private.rules#later"}, {"$type": RULE_FOLLOWING}], "createdAt": AT}));
    w.sync_all().await;
    assert!(w.records(BOB).await.is_empty());
    w.db.drop_db().await;
}

/// The followers space unsynced: its last list keeps counting within
/// `followers_stale_hours`; past that `#approvedFollowers` admits nobody in
/// `checkAccess` and every read, while the other rules still apply; a sync
/// brings it back.
#[tokio::test]
async fn stale_followers_admit_nobody() {
    let Some(w) = world("umbrae_pa_stale_followers").await else { return };
    let rules = json!({"$type": RULES, "allow": [{"$type": umbrae_lexicons::PRIVATE_RULE_APPROVED_FOLLOWERS}, {"$type": RULE_FOLLOWING}], "createdAt": AT});
    w.host.put(&w.space, ALICE, RULES, "self", &rules);
    w.sync_all().await;
    crate::test_support::graph::follow(&w.u.pool, ALICE, CAROL, "3kfollowccc2").await;
    let fid: i64 = sqlx::query_scalar("SELECT id FROM private_spaces WHERE uri = $1").bind(w.followers.to_string()).fetch_one(&w.u.pool).await.expect("followers");
    let age = |hours: i32| {
        let pool = w.u.pool.clone();
        let u = Arc::clone(&w.u);
        async move {
            sqlx::query("UPDATE private_spaces SET synced_at = now() - make_interval(hours => $2) WHERE id = $1").bind(fid).bind(hours).execute(&pool).await.expect("age");
            u.load().await.expect("load");
        }
    };
    let public = format!("at://{ALICE}/{POST}/{}", tid(1));
    let write = |who: &'static str| {
        let u = Arc::clone(&w.u);
        let space = w.space.clone();
        async move { u.check_access(&space, Some(who), None).await.0 }
    };
    // Past serve_stale_mins but within the window: the last list counts.
    age(2).await;
    assert_eq!(write(BOB).await, Answer { read: false, write: true });
    assert_eq!(w.records(BOB).await.len(), 2);
    // Past the window: approved followers admit nobody, everywhere.
    age(25).await;
    assert_eq!(write(BOB).await, Answer::NONE);
    assert!(w.records(BOB).await.is_empty());
    assert_eq!(w.u.get_private_records(BOB, std::slice::from_ref(&public)).await.expect("get")["records"][0]["$type"], json!(pa::NOT_FOUND_DEF));
    assert_eq!(w.u.get_access(BOB, ALICE).await.expect("db"), Ok("none"));
    assert!(w.u.private_audience(BOB, &[ALICE.to_string()]).await.expect("db").is_empty());
    // The following rule still admits Carol.
    assert_eq!(write(CAROL).await, Answer { read: false, write: true });
    assert_eq!(w.records(CAROL).await.len(), 2);
    // A successful sync confirms the list again.
    w.sync_all().await;
    assert_eq!(write(BOB).await, Answer { read: false, write: true });
    assert_eq!(w.records(BOB).await.len(), 2);
    w.db.drop_db().await;
}

/// The authors of `subject`'s interactions `viewer` sees.
async fn authors(u: &Umbrae, viewer: &str, subject: &str) -> Vec<String> {
    match u.list_private_interactions(viewer, subject, None, 50, None).await.expect("db") {
        Ok((items, _)) => items.iter().filter_map(|i| i["author"].as_str().map(str::to_string)).collect(),
        Err(r) => {
            assert_eq!(r, Refusal::RecordNotFound);
            Vec::new()
        }
    }
}

/// Another account's in-boundary reply shows only while both the viewer
/// and the actor pass; a reply by someone who never passed is not even
/// shown to the owner.
#[tokio::test]
async fn interactions_need_the_actor_to_pass() {
    let Some(w) = world("umbrae_pa_interactions").await else { return };
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (CAROL, true, false)]);
    let root = format!("at://{ALICE}/{POST}/{}", tid(1));
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, BOB, POST, &tid(3), &reply(&root, &root, &cid));
    w.host.put(&w.space, DAN, POST, &tid(4), &reply(&root, &root, &cid));
    w.sync_all().await;
    assert_eq!(authors(&w.u, CAROL, &root).await, [BOB.to_string()], "Dan never passed");
    assert_eq!(authors(&w.u, ALICE, &root).await, [BOB.to_string()]);
    assert!(authors(&w.u, DAN, &root).await.is_empty());
    // Bob loses access: his reply hides at once.
    w.host.group(&w.followers, &group_policy(None), &[(CAROL, true, false)]);
    w.host.delete(&w.followers, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(BOB));
    w.sync_all().await;
    assert!(authors(&w.u, CAROL, &root).await.is_empty());
    w.db.drop_db().await;
}

/// Requests: refused for an actor not private here; `requested` until
/// approved, then dropped; `getAccess` follows; an owner dismisses with
/// `withdrawRequest`.
#[tokio::test]
async fn follow_requests_and_access() {
    let Some(w) = world("umbrae_pa_requests").await else { return };
    assert_eq!(w.u.request_follow(DAN, CAROL).await.expect("db"), Err(Refusal::AccountNotFound));
    assert_eq!(w.u.request_follow(BOB, ALICE).await.expect("db"), Ok("allowed"));
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db"), Ok("requested"));
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db"), Ok("requested"));
    assert_eq!(w.u.get_access(ALICE, ALICE).await.expect("db"), Ok("owner"));
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db"), Ok("none"));
    assert_eq!(w.u.get_access(ALICE, CAROL).await.expect("db"), Err(Refusal::AccountNotFound));
    let (list, _) = w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner");
    assert_eq!(list.iter().filter_map(|r| r["did"].as_str()).collect::<Vec<_>>(), [DAN]);
    assert_eq!(w.u.list_requests(BOB, 50, None).await.expect("db"), Err(Refusal::AccountNotFound));
    // Approved: allowed, and dropped from the list.
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (DAN, true, false)]);
    w.sync_all().await;
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db"), Ok("allowed"));
    assert!(w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").0.is_empty());
    // A dismissal by the owner.
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db"), Ok("requested"));
    assert_eq!(w.u.withdraw_request(ALICE, CAROL).await.expect("db"), Ok(()));
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db"), Ok("none"));
    w.db.drop_db().await;
}

/// The moderator bypass is the moderation paths only: a private post's
/// record versions are served to moderation whatever the rules, while
/// `checkAccess` and the reads know nothing of moderators.
#[tokio::test]
async fn moderation_reads_private_posts() {
    let Some(w) = world("umbrae_pa_moderation").await else { return };
    let uri = w.uri(ALICE, 1);
    let (parsed, checked) = super::super::duty::hidden_record(&uri).expect("a private post is a hidden record");
    assert_eq!(checked, "pa_post");
    let got = w.u.record_versions(&parsed, checked, None, |a, b| a == b).await.expect("db").expect("held");
    assert_eq!(got["versions"].as_array().map(Vec::len), Some(1));
    assert!(w.u.held_post(&uri).await.expect("db").is_some(), "Reveal finds it");
    w.db.drop_db().await;
}

/// A policy naming another app serves nothing; unregister drops it all.
#[tokio::test]
async fn another_app_and_unregister() {
    let Some(w) = world("umbrae_pa_unregister").await else { return };
    assert_eq!(w.records(BOB).await.len(), 2);
    w.host.group(&w.space, &managed_policy(OTHER), &[]);
    w.sync_all().await;
    assert!(w.records(BOB).await.is_empty(), "the policy names another app");
    assert!(w.records(ALICE).await.is_empty());
    w.u.unregister_private(ALICE).await.expect("db");
    assert!(!w.u.is_private_owner(ALICE));
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE uri = $1").bind(w.space.to_string()).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(held, 0);
    assert_eq!(w.u.check_access(&w.space, None, Some(&client_id("prism.example"))).await.0, Answer::NONE);
    w.db.drop_db().await;
}
