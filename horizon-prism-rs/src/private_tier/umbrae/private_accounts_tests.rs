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
use super::super::private_serve::{Access, Refusal};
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
    assert_eq!(w.u.get_access(BOB, ALICE).await.expect("db").map(|a| a.state), Ok("none"));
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

/// Umbrae v0.9.1 approvals: the owner's approval admits and drops the
/// pending request; another account's approval grants nothing; without
/// `approvalsInSpace` the followers space still counts, with it only the
/// approvals do; deleting the approval removes the follower. Neither the
/// rules nor approvals are ever served, to the owner neither.
#[tokio::test]
async fn approvals_in_the_private_space() {
    let Some(w) = world("umbrae_pa_approvals").await else { return };
    let approval = |subject: &str| json!({"$type": pa::APPROVAL, "subject": subject, "createdAt": AT});
    let write = |who: &'static str| {
        let u = Arc::clone(&w.u);
        let space = w.space.clone();
        async move { u.check_access(&space, Some(who), None).await.0 == Answer { read: false, write: true } }
    };
    let pending = |who: &'static str| {
        let pool = w.u.pool.clone();
        async move {
            sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2)")
                .bind(ALICE)
                .bind(who)
                .fetch_one(&pool)
                .await
                .expect("pending")
        }
    };
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!write(CAROL).await);
    // The owner approves Carol: admitted, her request dropped.
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(30), &approval(CAROL));
    // Bob, who passes, puts an approval of Dan there: it grants nothing.
    w.host.put(&w.space, BOB, pa::APPROVAL, &tid(31), &approval(DAN));
    w.sync_all().await;
    assert!(write(CAROL).await);
    assert!(!pending(CAROL).await);
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("allowed"));
    assert_eq!(w.records(CAROL).await.len(), 2);
    assert!(!write(DAN).await, "another account's approval");
    // No marker: Bob, a followers-space member, still passes.
    assert!(write(BOB).await);
    // The marker: the followers space no longer counts.
    let rules = json!({"$type": RULES, "allow": [{"$type": umbrae_lexicons::PRIVATE_RULE_APPROVED_FOLLOWERS}], "createdAt": AT, "approvalsInSpace": true});
    w.host.put(&w.space, ALICE, RULES, "self", &rules);
    w.sync_all().await;
    assert!(!write(BOB).await, "the followers space is ignored");
    assert!(w.records(BOB).await.is_empty());
    assert!(write(CAROL).await);
    // Removing the follower: her approval deleted.
    w.host.delete(&w.space, ALICE, pa::APPROVAL, &tid(30));
    w.sync_all().await;
    assert!(!write(CAROL).await);
    assert!(w.records(CAROL).await.is_empty());
    // Never served: the rules and approvals, to the owner neither.
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(32), &approval(CAROL));
    w.sync_all().await;
    for collection in [RULES, pa::APPROVAL] {
        let (items, _) = w.u.list_private_records(ALICE, ALICE, collection, 50, None).await.expect("db").expect("served");
        assert!(items.is_empty(), "{collection}");
    }
    let uris = [w.space.record(ALICE, RULES, "self").expect("uri").to_string(), w.space.record(ALICE, pa::APPROVAL, &tid(32)).expect("uri").to_string()];
    let got = w.u.get_private_records(ALICE, &uris).await.expect("get");
    for r in got["records"].as_array().expect("records") {
        assert_eq!(r["$type"], json!(pa::NOT_FOUND_DEF));
    }
    w.db.drop_db().await;
}

/// A failed renewal of Prism's own credential waits out its backoff before
/// the next try; a success clears it.
#[tokio::test]
async fn failed_renewals_back_off() {
    let Some(w) = world("umbrae_pa_renew_backoff").await else { return };
    let uri = w.space.to_string();
    assert!(w.u.renew_ready(&uri));
    w.u.renew_settled(&uri, false, Some(chrono::Utc::now() + chrono::TimeDelta::minutes(1)), "private");
    assert!(!w.u.renew_ready(&uri), "backing off");
    w.u.renew_settled(&uri, true, None, "private");
    assert!(w.u.renew_ready(&uri));
    w.db.drop_db().await;
}

/// The authors of `subject`'s interactions `viewer` sees.
async fn authors(u: &Umbrae, viewer: &str, subject: &str) -> Vec<String> {
    match u.list_private_interactions(viewer, subject, None, 50, None).await.expect("db") {
        Ok((items, _, _)) => items.iter().filter_map(|i| i["author"].as_str().map(str::to_string)).collect(),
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

fn quote(subject: &str, cid: &str) -> Value {
    json!({"$type": POST, "text": "q", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": {"uri": subject, "cid": cid}}})
}

/// Every item of `subject`'s interactions `viewer` sees, page by page.
async fn pages(u: &Umbrae, viewer: &str, subject: &str, collection: Option<&str>, limit: u32) -> Vec<Value> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..50 {
        let (items, _, next) = u.list_private_interactions(viewer, subject, collection, limit, cursor.as_deref()).await.expect("db").expect("served");
        assert!(items.len() <= limit as usize);
        out.extend(items);
        match next {
            Some(c) => cursor = Some(c),
            None => return out,
        }
    }
    panic!("the pages never end");
}

/// Old public replies, quotes, likes and reposts of a private post's
/// public alias are merged with the in-boundary ones in one stable order,
/// each shown only while its author passes the owner's rules; a like's
/// value is rebuilt with its own CID; nothing for a viewer who doesn't pass.
#[tokio::test]
async fn public_interactions_join_the_boundary() {
    let Some(w) = world("umbrae_pa_public_interactions").await else { return };
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (CAROL, true, false)]);
    let root = format!("at://{ALICE}/{POST}/{}", tid(1));
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, BOB, POST, &tid(3), &reply(&root, &root, &cid));
    w.sync_all().await;
    let p = &w.u.pool;
    let at = |mins: i64| Some(chrono::Utc::now() - chrono::TimeDelta::minutes(mins));
    let carol_reply = crate::test_support::posts::put(p, CAROL, &tid(20), &reply(&root, &root, &cid), at(30)).await;
    let bob_quote = crate::test_support::posts::put(p, BOB, &tid(21), &quote(&root, &cid), at(20)).await;
    let dan_reply = crate::test_support::posts::put(p, DAN, &tid(22), &reply(&root, &root, &cid), at(10)).await;
    let bob_like = crate::test_support::interactions::like(p, BOB, &tid(23), &root).await;
    let dan_like = crate::test_support::interactions::like(p, DAN, &tid(24), &root).await;
    let bob_repost = crate::test_support::interactions::repost(p, BOB, &tid(25), &root).await;
    let uris = |items: &[Value]| items.iter().filter_map(|i| i["uri"].as_str().map(str::to_string)).collect::<Vec<_>>();
    let all = pages(&w.u, CAROL, &root, None, 50).await;
    let mut got = uris(&all);
    got.sort();
    let mut want = vec![w.uri(BOB, 3), carol_reply.clone(), bob_quote.clone(), bob_like.clone(), bob_repost.clone()];
    want.sort();
    assert_eq!(got, want, "Dan never passed");
    assert!(!got.contains(&dan_reply) && !got.contains(&dan_like));
    // One stable order, page by page, whatever the page size.
    for limit in [1, 2, 3] {
        assert_eq!(uris(&pages(&w.u, CAROL, &root, None, limit).await), uris(&all), "limit {limit}");
    }
    // The same record shape: a like rebuilt from its row, its CID its own.
    let like = all.iter().find(|i| i["uri"] == json!(bob_like)).expect("like");
    assert_eq!(like["author"], json!(BOB));
    assert_eq!(like["value"]["$type"], json!(pa::LIKE));
    assert_eq!(like["value"]["subject"]["uri"], json!(root));
    assert!(like["cid"].as_str().is_some_and(|c| c.starts_with("bafyrei")));
    let reply_item = all.iter().find(|i| i["uri"] == json!(carol_reply)).expect("reply");
    assert_eq!(reply_item["value"]["reply"]["parent"]["uri"], json!(root));
    // The collection filter, and the in-boundary form of the subject.
    assert_eq!(uris(&pages(&w.u, CAROL, &w.uri(ALICE, 1), Some(pa::LIKE), 50).await), std::slice::from_ref(&bob_like));
    // Bob loses access: his public interactions hide with his in-boundary one.
    w.host.group(&w.followers, &group_policy(None), &[(CAROL, true, false)]);
    w.host.delete(&w.followers, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(BOB));
    w.sync_all().await;
    assert_eq!(uris(&pages(&w.u, CAROL, &root, None, 50).await), [carol_reply]);
    assert!(authors(&w.u, DAN, &root).await.is_empty());
    w.db.drop_db().await;
}

/// The owner's threadgate and postgate in its space, enforced when serving:
/// a hidden reply and one its `allow` doesn't admit leave the thread (but
/// not for their own author), a detached quote leaves the quotes and is
/// marked on a direct fetch, a malformed gate admits nobody; `checkAccess`
/// still follows the rules alone.
#[tokio::test]
async fn gates_apply_to_the_boundary() {
    let Some(w) = world("umbrae_pa_gates").await else { return };
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (CAROL, true, false), (DAN, true, false)]);
    let root = w.uri(ALICE, 1);
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, BOB, POST, &tid(3), &reply(&root, &root, &cid));
    w.host.put(&w.space, CAROL, POST, &tid(4), &reply(&root, &root, &cid));
    w.host.put(&w.space, DAN, POST, &tid(5), &reply(&root, &root, &cid));
    crate::test_support::graph::follow(&w.u.pool, ALICE, BOB, "3kfollowbbb2").await;
    let gate = |allow: Value, hidden: Vec<String>| json!({"$type": umbrae_lexicons::BSKY_THREADGATE, "post": root, "allow": allow, "hiddenReplies": hidden, "createdAt": AT});
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_THREADGATE, &tid(1), &gate(json!([{"$type": "app.bsky.feed.threadgate#followingRule"}]), vec![w.uri(CAROL, 4)]));
    w.sync_all().await;
    let replies = |viewer: &'static str| {
        let u = Arc::clone(&w.u);
        let root = root.clone();
        async move { authors(&u, viewer, &root).await }
    };
    assert_eq!(replies(BOB).await, [BOB.to_string()], "Carol's is hidden, Dan's not allowed");
    assert_eq!(replies(ALICE).await, [BOB.to_string()]);
    let mut dan = replies(DAN).await;
    dan.sort();
    assert_eq!(dan, [BOB.to_string(), DAN.to_string()], "a viewer's own reply stays");
    assert_eq!(replies(CAROL).await.len(), 2);
    // A write is still the rules' alone.
    assert_eq!(w.u.check_access(&w.space, Some(DAN), None).await.0, Answer { read: false, write: true });
    // A malformed gate: nobody may reply.
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_THREADGATE, &tid(1), &gate(json!("everyone"), Vec::new()));
    w.sync_all().await;
    assert!(replies(ALICE).await.is_empty());
    assert_eq!(replies(BOB).await, [BOB.to_string()]);
    assert_eq!(replies(CAROL).await, [CAROL.to_string()]);
    w.host.delete(&w.space, ALICE, umbrae_lexicons::BSKY_THREADGATE, &tid(1));
    // The postgate: Bob's quote detached; then quoting disabled.
    let bob_quote = w.uri(BOB, 7);
    w.host.put(&w.space, BOB, POST, &tid(7), &quote(&root, &cid));
    w.host.put(&w.space, CAROL, POST, &tid(8), &quote(&root, &cid));
    let postgate = |rules: Value, detached: Vec<String>| json!({"$type": umbrae_lexicons::BSKY_POSTGATE, "post": root, "embeddingRules": rules, "detachedEmbeddingUris": detached, "createdAt": AT});
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_POSTGATE, &tid(1), &postgate(json!([]), vec![bob_quote.clone()]));
    w.sync_all().await;
    let quotes = |viewer: &'static str| {
        let u = Arc::clone(&w.u);
        let root = root.clone();
        async move {
            let items = pages(&u, viewer, &root, None, 50).await;
            let mut q: Vec<String> = items.iter().filter(|i| i["value"]["embed"].is_object()).filter_map(|i| i["author"].as_str().map(str::to_string)).collect();
            q.sort();
            q
        }
    };
    assert_eq!(quotes(CAROL).await, [CAROL.to_string()], "Bob's quote is detached");
    assert_eq!(quotes(BOB).await, [BOB.to_string(), CAROL.to_string()], "not for its author");
    let got = w.u.get_private_records(CAROL, std::slice::from_ref(&bob_quote)).await.expect("get");
    assert_eq!(got["records"][0]["detached"], json!(true), "a direct fetch marks it");
    let own = w.u.get_private_records(BOB, std::slice::from_ref(&bob_quote)).await.expect("get");
    assert!(own["records"][0].get("detached").is_none());
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_POSTGATE, &tid(1), &postgate(json!([{"$type": "app.bsky.feed.postgate#disableRule"}]), Vec::new()));
    w.sync_all().await;
    assert!(quotes(DAN).await.is_empty(), "quoting disabled");
    assert_eq!(quotes(CAROL).await, [CAROL.to_string()]);
    w.db.drop_db().await;
}

/// Requests: refused for an actor not private here; `requested` until
/// approved, then dropped; `getAccess` follows; an owner dismisses with
/// `withdrawRequest`.
#[tokio::test]
async fn follow_requests_and_access() {
    let Some(w) = world("umbrae_pa_requests").await else { return };
    assert_eq!(w.u.request_follow(DAN, CAROL).await.expect("db").map(|a| a.state), Err(Refusal::AccountNotFound));
    assert_eq!(w.u.request_follow(BOB, ALICE).await.expect("db").map(|a| a.state), Ok("allowed"));
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.get_access(ALICE, ALICE).await.expect("db").map(|a| a.state), Ok("owner"));
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("none"));
    assert_eq!(w.u.get_access(ALICE, CAROL).await.expect("db").map(|a| a.state), Err(Refusal::AccountNotFound));
    let list = w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests;
    assert_eq!(list.iter().filter_map(|r| r["did"].as_str()).collect::<Vec<_>>(), [DAN]);
    assert_eq!(w.u.list_requests(BOB, 50, None).await.expect("db"), Err(Refusal::AccountNotFound));
    // Approved: allowed, and dropped from the list.
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (DAN, true, false)]);
    w.sync_all().await;
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("allowed"));
    assert!(w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests.is_empty());
    // A dismissal by the owner.
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.withdraw_request(ALICE, CAROL).await.expect("db"), Ok(()));
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("none"));
    w.db.drop_db().await;
}

/// Umbrae v0.10.6, as revised for v0.10.8: Alice blocks Bob (approved)
/// and Dan in hidden mode, and each is told. Bob gets no `write` and no
/// posts, and reads `blocked`; Dan's request is refused `BlockedByActor`
/// with nothing stored, and he reads `blocked`. Carol, a third party, sees
/// no change: her real request reads `requested`, and before it `none`.
/// Unblocked, Bob passes again.
#[tokio::test]
async fn hidden_blocks_lock_out_and_tell_the_blocked() {
    let Some(w) = world("umbrae_pa_hidden_blocks").await else { return };
    let bs = umbrae::space::blocks_space(ALICE).expect("blocks");
    w.host.group(&bs, &umbrae::space::only_me_policy(), &[]);
    let block = |s: &str| json!({"$type": "app.bsky.graph.block", "subject": s, "createdAt": AT});
    w.host.put(&bs, ALICE, "app.bsky.graph.block", &tid(50), &block(BOB));
    w.host.put(&bs, ALICE, "app.bsky.graph.block", &tid(51), &block(DAN));
    let token = w.host.delegation(ALICE, &bs);
    let answer = w.u.put_delegations(ALICE, vec![super::super::delegations::Entry { space: bs.to_string(), token }]).await.expect("call");
    assert_eq!(answer.results[0].1, super::super::delegations::Status::Ok);
    assert_eq!(w.u.check_access(&w.space, Some(BOB), None).await.0, Answer::NONE, "no write");
    assert_eq!(w.u.list_private_records(BOB, ALICE, POST, 50, None).await.expect("db"), Err(Refusal::BlockedByActor), "told, as getAuthorFeed tells");
    assert_eq!(w.u.get_access(BOB, ALICE).await.expect("db").map(|a| a.state), Ok("blocked"));
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db").map(|a| a.state), Err(Refusal::BlockedByActor));
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_follow_requests WHERE owner_did = $1").bind(ALICE).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(stored, 0, "nothing stored");
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("blocked"));
    // A request from before v0.10.8 is still never listed, and the blocked
    // account still reads `blocked`, not `requested`.
    sqlx::query("INSERT INTO private_umbrae_follow_requests (owner_did, requester_did) VALUES ($1, $2)").bind(ALICE).bind(DAN).execute(&w.u.pool).await.expect("legacy");
    assert_eq!(w.u.get_access(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("blocked"));
    // Carol: nothing new. `none`, then a real request reads `requested`.
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("none"));
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.get_access(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    let list = w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests;
    assert_eq!(list.iter().filter_map(|r| r["did"].as_str()).collect::<Vec<_>>(), [CAROL], "Dan's is never listed");
    w.host.delete(&bs, ALICE, "app.bsky.graph.block", &tid(50));
    w.sync_all().await;
    assert_eq!(w.u.check_access(&w.space, Some(BOB), None).await.0, Answer { read: false, write: true });
    assert_eq!(w.records(BOB).await.len(), 2);
    assert_eq!(w.u.get_access(BOB, ALICE).await.expect("db").map(|a| a.state), Ok("allowed"));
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

/// A private space's `policy_ok` is checked as serving checks it: true
/// for a published managed policy naming this app, false for another app.
#[test]
fn private_policy_ok_names_this_app() {
    use std::collections::BTreeMap;
    use umbrae_core::drisl::Value as D;
    use umbrae_core::policy::{POLICY_RECORD, POLICY_RECORD_RKEY};
    use super::super::engine::derive_state;
    let space = private_space(ALICE).expect("space");
    let derive = |app: &str| {
        let record: BTreeMap<String, D> = BTreeMap::from([("policy".to_string(), D::Map(managed_policy(app).to_map()))]);
        let records = vec![(POLICY_RECORD.to_string(), POLICY_RECORD_RKEY.to_string(), record)];
        derive_state(&space, Kind::Private, OWN, &records)
    };
    let (state, ok) = derive(OWN);
    assert_eq!(state.policy, Some(managed_policy(OWN)));
    assert!(ok, "names this app");
    let (state, ok) = derive(OTHER);
    assert!(state.policy.is_some());
    assert!(!ok, "names another app");
}

/// A policy naming another app serves nothing; unregister drops it all.
#[tokio::test]
async fn another_app_and_unregister() {
    let Some(w) = world("umbrae_pa_unregister").await else { return };
    assert_eq!(w.records(BOB).await.len(), 2);
    let policy_ok = || sqlx::query_scalar::<_, bool>("SELECT policy_ok FROM private_spaces WHERE uri = $1").bind(w.space.to_string()).fetch_one(&w.u.pool);
    assert!(policy_ok().await.expect("ok"), "the policy names this app");
    w.host.group(&w.space, &managed_policy(OTHER), &[]);
    w.sync_all().await;
    assert!(!policy_ok().await.expect("ok"), "the policy names another app");
    assert!(w.records(BOB).await.is_empty(), "the policy names another app");
    assert!(w.records(ALICE).await.is_empty());
    w.u.unregister_private(ALICE).await.expect("db");
    assert!(!w.u.is_private_owner(ALICE));
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE uri = $1").bind(w.space.to_string()).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(held, 0);
    assert_eq!(w.u.check_access(&w.space, None, Some(&client_id("prism.example"))).await.0, Answer::NONE);
    w.db.drop_db().await;
}

// Umbrae v0.10.7: unfollowing a private account.

fn approval_of(subject: &str, created_at: &str) -> Value {
    json!({"$type": pa::APPROVAL, "subject": subject, "createdAt": created_at})
}

const FOLLOWING: Access = Access { state: "allowed", following: true };
const NONE: Access = Access { state: "none", following: false };

impl World {
    /// Rules of approved followers only, with the marker, so the followers
    /// space no longer counts.
    async fn approvals_only(&self) {
        let rules = json!({"$type": RULES, "allow": [{"$type": umbrae_lexicons::PRIVATE_RULE_APPROVED_FOLLOWERS}], "createdAt": AT, "approvalsInSpace": true});
        self.host.put(&self.space, ALICE, RULES, "self", &rules);
        self.sync_all().await;
    }

    async fn approve(&self, n: u64, subject: &str) {
        self.host.put(&self.space, ALICE, pa::APPROVAL, &tid(n), &approval_of(subject, AT));
        self.sync_all().await;
    }

    async fn writes(&self, who: &str) -> bool {
        self.u.check_access(&self.space, Some(who), None).await.0 == Answer { read: false, write: true }
    }

    async fn access(&self, who: &str) -> Access {
        self.u.get_access(who, ALICE).await.expect("db").expect("served")
    }

    async fn pending(&self, who: &str) -> bool {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_umbrae_follow_requests WHERE owner_did = $1 AND requester_did = $2)").bind(ALICE).bind(who).fetch_one(&self.u.pool).await.expect("pending")
    }

    /// `listRequests`' departures on a call without a cursor, as (did, keys).
    async fn departures(&self, limit: u32) -> Vec<(String, Vec<String>)> {
        let got = self.u.list_requests(ALICE, limit, None).await.expect("db").expect("owner");
        got.departures
            .expect("a call without a cursor has departures")
            .iter()
            .map(|d| {
                let keys = d["approvals"].as_array().expect("keys").iter().filter_map(|k| k.as_str().map(str::to_string)).collect();
                (d["did"].as_str().expect("did").to_string(), keys)
            })
            .collect()
    }
}

fn rkeys(ns: &[u64]) -> Vec<String> {
    ns.iter().map(|n| tid(*n)).collect()
}

/// Carol, approved, unfollows: answered `none`, not following, her
/// approval a departure. The owner's unasked approval doesn't count. Asking
/// again counts nothing seen before; an approval seen after the request
/// counts and drops it. Deleting the departures leaves her in.
#[tokio::test]
async fn umbrae_unfollow_then_request_again() {
    let Some(w) = world("umbrae_pa_unfollow_rerequest").await else { return };
    w.approvals_only().await;
    w.approve(30, CAROL).await;
    assert_eq!(w.access(CAROL).await, FOLLOWING);
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db"), Ok(FOLLOWING), "a follower's request is not taken");
    assert!(!w.pending(CAROL).await);
    assert!(w.departures(50).await.is_empty());
    // The unfollow: recorded, answered, and nothing of hers counts.
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    assert!(!w.writes(CAROL).await);
    assert!(w.records(CAROL).await.is_empty());
    assert_eq!(w.access(CAROL).await, NONE);
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[30]))]);
    // Again, with nothing to undo: still accepted.
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.u.unfollow(ALICE, ALICE).await.expect("db"), Ok(Access { state: "owner", following: false }));
    assert_eq!(w.u.unfollow(CAROL, BOB).await.expect("db"), Err(Refusal::AccountNotFound));
    // The owner approves her again unasked: it doesn't count.
    w.approve(31, CAROL).await;
    assert!(!w.writes(CAROL).await);
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[30, 31]))]);
    // She asks again: nothing seen before counts yet.
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db"), Ok(Access { state: "requested", following: false }));
    assert!(!w.writes(CAROL).await);
    assert_eq!(w.access(CAROL).await, Access { state: "requested", following: false });
    // A re-sync of the old approvals drops nothing.
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(31), &approval_of(CAROL, "2026-11-28T10:00:00.000Z"));
    w.sync_all().await;
    assert!(w.pending(CAROL).await, "an approval that doesn't count leaves the request");
    // Approved anew, after the request: she's back, the request dropped.
    w.approve(32, CAROL).await;
    assert!(w.writes(CAROL).await);
    assert_eq!(w.access(CAROL).await, FOLLOWING);
    assert!(!w.pending(CAROL).await);
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[30, 31]))]);
    // The owner's client deletes exactly the departures: she stays in.
    w.host.delete(&w.space, ALICE, pa::APPROVAL, &tid(30));
    w.host.delete(&w.space, ALICE, pa::APPROVAL, &tid(31));
    w.sync_all().await;
    assert!(w.departures(50).await.is_empty());
    assert!(w.writes(CAROL).await);
    w.db.drop_db().await;
}

/// After a new request, an approval Prism first saw before it doesn't
/// count, and one it first sees after does, wherever each was written.
#[tokio::test]
async fn umbrae_unfollow_approval_seen_before_or_after_the_request() {
    let Some(w) = world("umbrae_pa_unfollow_seen").await else { return };
    w.approvals_only().await;
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(NONE));
    // Seen before the request.
    w.approve(40, DAN).await;
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!w.writes(DAN).await, "seen before the request");
    // Written before the request but first seen after it: counts.
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(41), &approval_of(DAN, AT));
    assert!(!w.writes(DAN).await, "not synced yet");
    w.sync_all().await;
    assert!(w.writes(DAN).await, "first seen after the request");
    assert_eq!(w.departures(50).await, [(DAN.to_string(), rkeys(&[40]))]);
    // A record that leaves a sync and comes back is seen afresh.
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!w.writes(DAN).await);
    w.host.delete(&w.space, ALICE, pa::APPROVAL, &tid(41));
    w.sync_all().await;
    w.approve(41, DAN).await;
    assert!(w.writes(DAN).await, "seen afresh");
    w.db.drop_db().await;
}

/// Withdrawing a still-pending request makes the unfollow stand again: an
/// approval seen after it counts nothing, until a new request.
#[tokio::test]
async fn umbrae_unfollow_withdraw_restores_it() {
    let Some(w) = world("umbrae_pa_unfollow_withdraw").await else { return };
    w.approvals_only().await;
    w.approve(50, CAROL).await;
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.withdraw_request(CAROL, ALICE).await.expect("db"), Ok(()));
    assert_eq!(w.access(CAROL).await, NONE);
    w.approve(51, CAROL).await;
    assert!(!w.writes(CAROL).await, "the unfollow stands again");
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[50, 51]))]);
    // Asking again: an approval seen after this request counts.
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!w.writes(CAROL).await);
    w.approve(52, CAROL).await;
    assert!(w.writes(CAROL).await);
    // A request no longer pending can't be withdrawn back to standing.
    assert_eq!(w.u.withdraw_request(CAROL, ALICE).await.expect("db"), Ok(()));
    assert!(w.writes(CAROL).await);
    // An owner's dismissal leaves the requester's unfollow as it was.
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert_eq!(w.u.withdraw_request(ALICE, DAN).await.expect("db"), Ok(()));
    w.approve(53, DAN).await;
    assert!(w.writes(DAN).await, "the owner approved after the request");
    w.db.drop_db().await;
}

/// Departures: on a call without a cursor only, by DID, up to `limit`
/// accounts; a hidden-blocked account's unfollow is answered `blocked` and
/// its departure listed, though its requests never are. Unregister drops the
/// unfollows.
#[tokio::test]
async fn umbrae_unfollow_departures() {
    let Some(w) = world("umbrae_pa_unfollow_departures").await else { return };
    w.approvals_only().await;
    w.approve(60, CAROL).await;
    w.approve(61, DAN).await;
    w.approve(62, DAN).await;
    let bs = umbrae::space::blocks_space(ALICE).expect("blocks");
    w.host.group(&bs, &umbrae::space::only_me_policy(), &[]);
    w.host.put(&bs, ALICE, "app.bsky.graph.block", &tid(63), &json!({"$type": "app.bsky.graph.block", "subject": DAN, "createdAt": AT}));
    let token = w.host.delegation(ALICE, &bs);
    let answer = w.u.put_delegations(ALICE, vec![super::super::delegations::Entry { space: bs.to_string(), token }]).await.expect("call");
    assert_eq!(answer.results[0].1, super::super::delegations::Status::Ok);
    assert_eq!(w.access(DAN).await.state, "blocked");
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(Access { state: "blocked", following: false }), "answered blocked (Umbrae v0.10.8)");
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[60])), (DAN.to_string(), rkeys(&[61, 62]))]);
    assert_eq!(w.departures(1).await, [(CAROL.to_string(), rkeys(&[60]))], "up to limit accounts");
    let next = w.u.list_requests(ALICE, 50, Some("0|x")).await.expect("db").expect("owner");
    assert_eq!(next.departures, None, "not on a later page");
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db"), Err(Refusal::BlockedByActor));
    assert!(w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests.is_empty());
    // Bob, who never unfollowed, departs nothing.
    w.approve(64, BOB).await;
    assert_eq!(w.departures(50).await.len(), 2);
    w.u.unregister_private(ALICE).await.expect("db");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_unfollows WHERE owner_did = $1").bind(ALICE).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(left, 0);
    w.db.drop_db().await;
}

/// The 0.8.1 window (no `approvalsInSpace`): a followers-space member who
/// unfollows no longer counts from the followers space, before or after
/// asking again; only an approval seen after the request brings it back.
/// Other members still count.
#[tokio::test]
async fn umbrae_unfollow_in_the_migration_window() {
    let Some(w) = world("umbrae_pa_unfollow_window").await else { return };
    w.host.group(&w.followers, &group_policy(None), &[(BOB, true, false), (DAN, true, false)]);
    w.sync_all().await;
    assert_eq!(w.access(BOB).await, FOLLOWING, "a followers-space member follows");
    assert_eq!(w.u.unfollow(BOB, ALICE).await.expect("db"), Ok(NONE));
    assert!(!w.writes(BOB).await);
    assert!(w.records(BOB).await.is_empty());
    assert!(w.writes(DAN).await, "another member still counts");
    assert_eq!(w.u.request_follow(BOB, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!w.writes(BOB).await, "the followers space doesn't count for him");
    let listed = w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests;
    assert_eq!(listed.iter().filter_map(|r| r["did"].as_str()).collect::<Vec<_>>(), [BOB]);
    w.approve(70, BOB).await;
    assert!(w.writes(BOB).await);
    assert_eq!(w.access(BOB).await, FOLLOWING);
    w.db.drop_db().await;
}

/// Order is Prism's own: an approval with a far-future `createdAt` and a
/// late key, seen before the request, doesn't count; one with an old
/// `createdAt` and an early key, seen after, does. Without its sighting an
/// approval fails closed.
#[tokio::test]
async fn umbrae_unfollow_order_ignores_created_at() {
    let Some(w) = world("umbrae_pa_unfollow_order").await else { return };
    w.approvals_only().await;
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(90), &approval_of(CAROL, "2099-01-01T00:00:00.000Z"));
    w.sync_all().await;
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    assert!(!w.writes(CAROL).await, "seen before the request, whatever its createdAt or key");
    w.host.put(&w.space, ALICE, pa::APPROVAL, &tid(80), &approval_of(CAROL, "2001-01-01T00:00:00.000Z"));
    w.sync_all().await;
    assert!(w.writes(CAROL).await, "seen after the request, whatever its createdAt or key");
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[90]))]);
    // The sighting gone: the approval fails closed.
    sqlx::query("DELETE FROM private_umbrae_approval_sightings WHERE rkey = $1").bind(tid(80)).execute(&w.u.pool).await.expect("delete");
    assert!(!w.writes(CAROL).await, "no sighting, no count");
    assert_eq!(w.departures(50).await, [(CAROL.to_string(), rkeys(&[80, 90]))]);
    w.db.drop_db().await;
}

/// `requestFollow` takes a request from a caller the owner's other rules
/// admit but who isn't following; `following` stays false for it.
#[tokio::test]
async fn umbrae_unfollow_requests_from_the_admitted() {
    let Some(w) = world("umbrae_pa_unfollow_admitted").await else { return };
    let rules = json!({"$type": RULES, "allow": [{"$type": umbrae_lexicons::PRIVATE_RULE_APPROVED_FOLLOWERS}, {"$type": RULE_FOLLOWING}], "createdAt": AT, "approvalsInSpace": true});
    w.host.put(&w.space, ALICE, RULES, "self", &rules);
    w.sync_all().await;
    crate::test_support::graph::follow(&w.u.pool, ALICE, CAROL, "3kfollowccc2").await;
    let allowed = Access { state: "allowed", following: false };
    assert_eq!(w.access(CAROL).await, allowed);
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db"), Ok(allowed));
    assert!(w.pending(CAROL).await, "taken");
    let listed = w.u.list_requests(ALICE, 50, None).await.expect("db").expect("owner").requests;
    assert_eq!(listed.iter().filter_map(|r| r["did"].as_str()).collect::<Vec<_>>(), [CAROL]);
    // Unfollowing keeps her admitted by the other rule, not following.
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(allowed));
    assert!(!w.pending(CAROL).await, "the pending request dropped");
    w.db.drop_db().await;
}

// Umbrae v0.10.8: hidden blocks tell the blocked party.

/// `tools.umbrae.community.defs#blockedPost` as the read surface gives it.
fn notice(uri: &str, author: &str, blocked_by: bool, blocking: bool) -> Value {
    json!({"$type": umbrae_lexicons::BLOCKED_POST, "uri": uri, "blocked": true, "author": {"did": author, "viewer": {"blockedBy": blocked_by, "blocking": blocking}}})
}

fn type_of(v: &Value) -> Option<String> {
    v["$type"].as_str().map(str::to_string)
}

impl World {
    /// Bob, Carol and Dan in Alice's followers space.
    async fn all_follow(&self) {
        self.host.group(&self.followers, &group_policy(None), &[(BOB, true, false), (CAROL, true, false), (DAN, true, false)]);
        self.sync_all().await;
    }

    /// `getRecords` of one URI.
    async fn get(&self, viewer: &str, uri: &str) -> Value {
        self.u.get_private_records(viewer, &[uri.to_string()]).await.expect("get")["records"][0].clone()
    }

    /// `owner` blocks `subject` in its block space, held here.
    async fn hidden_block(&self, owner: &str, subject: &str, n: u64) {
        let bs = umbrae::space::blocks_space(owner).expect("blocks");
        self.host.group(&bs, &umbrae::space::only_me_policy(), &[]);
        self.host.put(&bs, owner, "app.bsky.graph.block", &tid(n), &json!({"$type": "app.bsky.graph.block", "subject": subject, "createdAt": AT}));
        let token = self.host.delegation(owner, &bs);
        let answer = self.u.put_delegations(owner, vec![super::super::delegations::Entry { space: bs.to_string(), token }]).await.expect("call");
        assert_eq!(answer.results[0].1, super::super::delegations::Status::Ok);
    }

    async fn unblock_all(&self) {
        sqlx::query("DELETE FROM blocks").execute(&self.u.pool).await.expect("unblock");
    }
}

/// `getRecords` by `private_read`: a block either way between the viewer
/// and a record's author, public or hidden, is the block notice to the two
/// parties, its `at:space` URI whichever form was asked; a third party sees
/// nothing new; anything else hiding the record too (the viewer outside the
/// rules, the author blocked by the owner) is `notFound`.
#[tokio::test]
async fn umbrae_v0108_private_read_outcomes() {
    let Some(w) = world("umbrae_v0108_private_read").await else { return };
    w.all_follow().await;
    let root = w.uri(ALICE, 1);
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, BOB, POST, &tid(3), &reply(&root, &root, &cid));
    w.host.put(&w.space, CAROL, POST, &tid(4), &reply(&root, &root, &cid));
    w.sync_all().await;
    let (bobs, carols) = (w.uri(BOB, 3), w.uri(CAROL, 4));
    assert_eq!(type_of(&w.get(BOB, &root).await).as_deref(), Some(pa::RECORD_DEF));
    // Alice blocks Bob publicly: each is told, the other's record a notice.
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaab01").await;
    assert_eq!(w.get(BOB, &root).await, notice(&root, ALICE, true, false));
    let public = format!("at://{ALICE}/{POST}/{}", tid(1));
    assert_eq!(w.get(BOB, &public).await, notice(&root, ALICE, true, false), "either form");
    assert_eq!(w.get(ALICE, &bobs).await, notice(&bobs, BOB, false, true));
    // Carol, a third party: Alice's post, and Bob's reply gone as for any
    // author who no longer passes.
    assert_eq!(type_of(&w.get(CAROL, &root).await).as_deref(), Some(pa::RECORD_DEF));
    assert_eq!(type_of(&w.get(CAROL, &bobs).await).as_deref(), Some(pa::NOT_FOUND_DEF));
    // Bob outside the rules too: notFound, so the notice confirms nothing.
    w.host.group(&w.followers, &group_policy(None), &[(CAROL, true, false), (DAN, true, false)]);
    w.host.delete(&w.followers, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(BOB));
    w.sync_all().await;
    assert_eq!(type_of(&w.get(BOB, &root).await).as_deref(), Some(pa::NOT_FOUND_DEF));
    w.unblock_all().await;
    // Dan blocks Carol in hidden mode: her reply is a notice to him.
    w.hidden_block(DAN, CAROL, 70).await;
    assert_eq!(w.get(DAN, &carols).await, notice(&carols, CAROL, false, true));
    assert_eq!(w.get(CAROL, &w.uri(DAN, 9)).await, json!({"$type": pa::NOT_FOUND_DEF, "uri": w.uri(DAN, 9)}), "missing stays notFound");
    // Alice blocks Carol too: out for everyone, no notice to Dan.
    crate::test_support::graph::block(&w.u.pool, ALICE, CAROL, "3kblockaaab02").await;
    assert_eq!(type_of(&w.get(DAN, &carols).await).as_deref(), Some(pa::NOT_FOUND_DEF));
    w.db.drop_db().await;
}

/// `listInteractions`' `blocked`: replies and quotes hidden only by a block
/// between the viewer and their author, as notices; likes so hidden left
/// out; nothing for viewers without the block, and notices count toward a
/// page.
#[tokio::test]
async fn umbrae_v0108_list_interactions_blocked() {
    let Some(w) = world("umbrae_v0108_interactions").await else { return };
    w.all_follow().await;
    let root = w.uri(ALICE, 1);
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, BOB, POST, &tid(3), &reply(&root, &root, &cid));
    w.host.put(&w.space, BOB, POST, &tid(5), &quote(&root, &cid));
    w.host.put(&w.space, BOB, pa::LIKE, &tid(6), &json!({"$type": pa::LIKE, "subject": {"uri": root, "cid": cid}, "createdAt": AT}));
    w.host.put(&w.space, DAN, POST, &tid(7), &reply(&root, &root, &cid));
    w.sync_all().await;
    let page = |viewer: &'static str, limit: u32| {
        let u = Arc::clone(&w.u);
        let root = root.clone();
        async move { u.list_private_interactions(viewer, &root, None, limit, None).await.expect("db").expect("served") }
    };
    let uris = |items: &[Value]| {
        let mut v: Vec<String> = items.iter().filter_map(|i| i["uri"].as_str().map(str::to_string)).collect();
        v.sort();
        v
    };
    let (records, blocked, _) = page(CAROL, 50).await;
    assert_eq!(records.len(), 4);
    assert!(blocked.is_empty());
    // Carol blocks Bob: his reply and quote are notices, his like gone.
    crate::test_support::graph::block(&w.u.pool, CAROL, BOB, "3kblockaaab03").await;
    let (records, blocked, _) = page(CAROL, 50).await;
    assert_eq!(uris(&records), [w.uri(DAN, 7)]);
    let mut want = vec![w.uri(BOB, 3), w.uri(BOB, 5)];
    want.sort();
    assert_eq!(uris(&blocked), want);
    for b in &blocked {
        assert_eq!(*b, notice(b["uri"].as_str().expect("uri"), BOB, false, true));
    }
    // The owner and Dan: everything, no notices.
    for viewer in [ALICE, DAN] {
        let (records, blocked, _) = page(viewer, 50).await;
        assert_eq!((records.len(), blocked.len()), (4, 0), "{viewer}");
    }
    // Notices count toward the page.
    let (records, blocked, next) = page(CAROL, 1).await;
    assert_eq!(records.len() + blocked.len(), 1);
    assert!(next.is_some());
    w.db.drop_db().await;
}

/// `listRecords` refuses a block either way with the owner, public or
/// hidden, as `getAuthorFeed` does; others and the owner are served.
#[tokio::test]
async fn umbrae_v0108_list_records_blocked_either_way() {
    let Some(w) = world("umbrae_v0108_list_records").await else { return };
    let list = |viewer: &'static str| {
        let u = Arc::clone(&w.u);
        async move { u.list_private_records(viewer, ALICE, POST, 50, None).await.expect("db").map(|(items, _)| items.len()) }
    };
    assert_eq!(list(BOB).await, Ok(2));
    crate::test_support::graph::block(&w.u.pool, BOB, ALICE, "3kblockaaab04").await;
    assert_eq!(list(BOB).await, Err(Refusal::BlockedActor));
    assert_eq!(list(CAROL).await, Ok(0), "not allowed, not blocked");
    w.unblock_all().await;
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaab05").await;
    assert_eq!(list(BOB).await, Err(Refusal::BlockedByActor));
    assert_eq!(list(ALICE).await, Ok(2), "the owner");
    w.unblock_all().await;
    assert_eq!(list(BOB).await, Ok(2));
    w.hidden_block(BOB, ALICE, 71).await;
    assert_eq!(list(BOB).await, Err(Refusal::BlockedActor), "hidden, the caller's");
    w.db.drop_db().await;
}

/// `getAccess` and `requestFollow` tell only the owner's hidden block:
/// `blocked` and `BlockedByActor`; a public block, or the caller's own
/// hidden block of the owner, is `none` and `NotAllowed`. `unfollow`
/// answers as `getAccess`: `blocked` to a hidden-blocked caller.
#[tokio::test]
async fn umbrae_v0108_access_public_and_hidden_blocks() {
    let Some(w) = world("umbrae_v0108_access").await else { return };
    let blocked = Access { state: "blocked", following: false };
    // Carol's request pending, then Alice blocks her publicly: `none`.
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db").map(|a| a.state), Ok("requested"));
    crate::test_support::graph::block(&w.u.pool, ALICE, CAROL, "3kblockaaab06").await;
    assert_eq!(w.access(CAROL).await, NONE, "a public block is in the public graph");
    assert_eq!(w.u.request_follow(CAROL, ALICE).await.expect("db"), Err(Refusal::NotAllowed));
    assert_eq!(w.u.unfollow(CAROL, ALICE).await.expect("db"), Ok(NONE));
    // Dan blocks Alice in hidden mode: his own block, never `blocked`.
    w.hidden_block(DAN, ALICE, 72).await;
    assert_eq!(w.access(DAN).await, NONE);
    assert_eq!(w.u.request_follow(DAN, ALICE).await.expect("db"), Err(Refusal::NotAllowed));
    assert_eq!(w.u.unfollow(DAN, ALICE).await.expect("db"), Ok(NONE));
    // Alice blocks Bob, her approved follower, in hidden mode: told.
    assert_eq!(w.access(BOB).await, FOLLOWING);
    w.hidden_block(ALICE, BOB, 73).await;
    assert_eq!(w.access(BOB).await, blocked);
    assert_eq!(w.u.request_follow(BOB, ALICE).await.expect("db"), Err(Refusal::BlockedByActor));
    assert_eq!(w.u.unfollow(BOB, ALICE).await.expect("db"), Ok(blocked));
    assert_eq!(w.access(BOB).await, blocked);
    w.db.drop_db().await;
}

// `tools.umbrae.private.getAdmitting` and `getTimeline`.

impl World {
    /// `owner` private here too, with no rules record and no followers
    /// space: its approvals in its space admit.
    async fn also_private(&self, owner: &str) -> SpaceRef {
        let space = private_space(owner).expect("space");
        self.host.account(owner);
        self.host.group(&space, &managed_policy(OWN), &[]);
        assert_eq!(self.u.register_private(owner, None).await.expect("db"), Ok("none"));
        self.sync_all().await;
        space
    }

    /// Alice's rules: approved followers, and the accounts she follows.
    async fn following_too(&self) {
        let rules = json!({"$type": RULES, "allow": [{"$type": umbrae_lexicons::PRIVATE_RULE_APPROVED_FOLLOWERS}, {"$type": RULE_FOLLOWING}], "createdAt": AT});
        self.host.put(&self.space, ALICE, RULES, "self", &rules);
        self.sync_all().await;
    }

    async fn admitting(&self, caller: &str, actors: &[&str]) -> Vec<String> {
        let actors: Vec<String> = actors.iter().map(|a| (*a).to_string()).collect();
        self.u.admitting(caller, &actors).await.expect("db")
    }

    /// `getAdmitting` names exactly the actors `getAccess` answers `owner`
    /// or `allowed` for, for every caller.
    async fn admitting_matches_access(&self) {
        let all = [ALICE, BOB, CAROL, DAN];
        for caller in all {
            let mut want = Vec::new();
            for actor in all {
                if matches!(self.u.get_access(caller, actor).await.expect("db").map(|a| a.state), Ok("owner" | "allowed")) {
                    want.push(actor.to_string());
                }
            }
            assert_eq!(self.admitting(caller, &all).await, want, "{caller}");
        }
    }
}

/// `getAdmitting`: the private accounts the caller may see now, in the
/// order asked and each once: an approved follower's, one a rule admits it
/// to, its own; never one that doesn't admit it, one not private here, or
/// one with a block either way, public or hidden. As `getAccess` throughout.
#[tokio::test]
async fn umbrae_admitting_names_who_the_caller_may_see() {
    let Some(w) = world("umbrae_pa_admitting").await else { return };
    let carols = w.also_private(CAROL).await;
    w.host.put(&carols, CAROL, pa::APPROVAL, &tid(40), &approval_of(DAN, AT));
    w.sync_all().await;
    assert_eq!(w.admitting(BOB, &[ALICE, CAROL, DAN, ALICE]).await, [ALICE], "admitted; not admitted; not private; once");
    assert_eq!(w.admitting(DAN, &[CAROL, ALICE]).await, [CAROL]);
    assert_eq!(w.admitting(ALICE, &[BOB, ALICE, CAROL]).await, [ALICE], "the owner");
    assert_eq!(w.admitting(CAROL, &[CAROL, ALICE]).await, [CAROL]);
    assert!(w.admitting(BOB, &[DAN]).await.is_empty(), "nobody private");
    w.admitting_matches_access().await;
    // A rule admits Dan to Alice's: she follows him.
    w.following_too().await;
    crate::test_support::graph::follow(&w.u.pool, ALICE, DAN, "3kfollowadm1").await;
    assert_eq!(w.admitting(DAN, &[ALICE, CAROL]).await, [ALICE, CAROL]);
    w.admitting_matches_access().await;
    // A block either way leaves the account out: public, then hidden.
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockadm01").await;
    assert!(w.admitting(BOB, &[ALICE]).await.is_empty(), "the owner blocks the caller");
    w.unblock_all().await;
    crate::test_support::graph::block(&w.u.pool, DAN, CAROL, "3kblockadm02").await;
    assert_eq!(w.admitting(DAN, &[ALICE, CAROL]).await, [ALICE], "the caller blocks the owner");
    w.admitting_matches_access().await;
    w.unblock_all().await;
    assert_eq!(w.admitting(BOB, &[ALICE]).await, [ALICE]);
    w.hidden_block(ALICE, BOB, 74).await;
    w.hidden_block(DAN, ALICE, 75).await;
    assert!(w.admitting(BOB, &[ALICE]).await.is_empty(), "hidden, the owner's");
    assert_eq!(w.admitting(DAN, &[ALICE, CAROL]).await, [CAROL], "hidden, the caller's");
    w.admitting_matches_access().await;
    w.db.drop_db().await;
}

fn dated(text: &str, created_at: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": created_at})
}

fn repost_of(subject: &str, cid: &str, created_at: &str) -> Value {
    json!({"$type": pa::REPOST, "subject": {"uri": subject, "cid": cid}, "createdAt": created_at})
}

fn record_uris(items: &[Value]) -> Vec<String> {
    items.iter().filter_map(|i| i["record"]["uri"].as_str().map(str::to_string)).collect()
}

/// Every item of `caller`'s timeline, page by page.
async fn timeline(u: &Umbrae, caller: &str, limit: u32) -> Vec<Value> {
    let mut out = Vec::new();
    let mut cursor: Option<(i64, String)> = None;
    for _ in 0..50 {
        let (items, next) = u.private_timeline(caller, limit, cursor.take()).await.expect("db");
        assert!(items.len() <= limit as usize);
        assert_eq!(next.is_some(), items.len() == limit as usize, "a cursor exactly when the page is full");
        out.extend(items);
        match next {
            Some(c) => cursor = Some(super::super::private_timeline::cursor_place(&c).expect("a place")),
            None => return out,
        }
    }
    panic!("the pages never end");
}

impl World {
    /// The URIs of `caller`'s whole timeline, in order.
    async fn feed(&self, caller: &str) -> Vec<String> {
        record_uris(&timeline(&self.u, caller, 50).await)
    }

    /// Carol private here too, Bob her approved follower, with one post.
    async fn carol_too(&self) -> SpaceRef {
        let carols = self.also_private(CAROL).await;
        self.host.put(&carols, CAROL, pa::APPROVAL, &tid(40), &approval_of(BOB, AT));
        self.host.put(&carols, CAROL, POST, &tid(6), &dated("carol", "2026-11-25T10:00:00.000Z"));
        self.sync_all().await;
        carols
    }
}

/// Who feeds a timeline: an account the caller may see and follows. An
/// approved follower gets its posts, the raw items `listRecords` gives; so
/// does the owner; an account admitted only by another rule gets nothing
/// until it follows publicly; a public follower not admitted gets nothing;
/// an unfollow ends it.
#[tokio::test]
async fn umbrae_timeline_feeds_from_followed_accounts() {
    let Some(w) = world("umbrae_pa_timeline_feeds").await else { return };
    let both = [w.uri(ALICE, 2), w.uri(ALICE, 1)];
    let items = timeline(&w.u, BOB, 50).await;
    assert_eq!(record_uris(&items), both, "an approved follower, newest first");
    let (listed, _) = w.u.list_private_records(BOB, ALICE, POST, 50, None).await.expect("db").expect("served");
    assert_eq!(items.iter().map(|i| i["record"].clone()).collect::<Vec<_>>(), listed, "the items listRecords gives");
    assert!(items.iter().all(|i| i["sortAt"] == json!(AT)), "createdAt, the earlier time");
    assert_eq!(w.feed(ALICE).await, both, "the owner's own");
    assert!(w.feed(CAROL).await.is_empty());
    assert!(w.feed(DAN).await.is_empty());
    // Dan admitted by the following rule alone: he may see, and gets nothing.
    w.following_too().await;
    crate::test_support::graph::follow(&w.u.pool, ALICE, DAN, "3kfollowtml1").await;
    assert_eq!(w.access(DAN).await, Access { state: "allowed", following: false });
    assert!(w.feed(DAN).await.is_empty(), "admitted by a rule, not following");
    // He follows her publicly: her posts.
    crate::test_support::graph::follow(&w.u.pool, DAN, ALICE, "3kfollowtml2").await;
    assert_eq!(w.feed(DAN).await, both, "admitted, and a public follower");
    // Carol follows publicly and isn't admitted.
    crate::test_support::graph::follow(&w.u.pool, CAROL, ALICE, "3kfollowtml3").await;
    assert!(w.feed(CAROL).await.is_empty(), "a public follower not admitted");
    assert_eq!(w.feed(BOB).await, both, "the rules changed nothing for a follower");
    // Bob unfollows.
    assert_eq!(w.u.unfollow(BOB, ALICE).await.expect("db"), Ok(NONE));
    assert!(w.feed(BOB).await.is_empty(), "unfollowed");
    w.db.drop_db().await;
}

/// The order is the earlier of `createdAt` and Prism's first sighting,
/// across accounts: a post dated long ago sorts there though first seen now,
/// one dated in the future sorts at its sighting. Pages are stable whatever
/// their size, and a repost of a post the caller can't see is left out.
#[tokio::test]
async fn umbrae_timeline_orders_by_the_earlier_time_and_pages() {
    let Some(w) = world("umbrae_pa_timeline_order").await else { return };
    let carols = w.carol_too().await;
    w.host.put(&carols, CAROL, pa::APPROVAL, &tid(41), &approval_of(DAN, AT));
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&w.space, ALICE, POST, &tid(5), &dated("old", "2026-11-20T10:00:00.000Z"));
    w.host.put(&carols, CAROL, POST, &tid(7), &dated("ahead", "2099-01-01T00:00:00.000Z"));
    // Another space's record is named by its public alias.
    w.host.put(&carols, CAROL, pa::REPOST, &tid(8), &repost_of(&format!("at://{ALICE}/{POST}/{}", tid(1)), &cid, "2026-11-26T10:00:00.000Z"));
    // Alice, whom Carol approved, replies in Carol's space: any private
    // space served here, by a feeding account.
    let carol = |n: u64, collection: &str| carols.record(CAROL, collection, &tid(n)).expect("uri").to_string();
    let carol_cid = w.host.put(&carols, CAROL, POST, &tid(6), &dated("carol", "2026-11-25T10:00:00.000Z")).to_string();
    w.host.put(&carols, CAROL, pa::APPROVAL, &tid(43), &approval_of(ALICE, AT));
    let mut there = reply(&carol(6, POST), &carol(6, POST), &carol_cid);
    there["createdAt"] = json!("2026-11-22T10:00:00.000Z");
    w.host.put(&carols, ALICE, POST, &tid(11), &there);
    let alice_there = carols.record(ALICE, POST, &tid(11)).expect("uri").to_string();
    let before = chrono::Utc::now();
    w.sync_all().await;
    let want = [carol(7, POST), w.uri(ALICE, 2), w.uri(ALICE, 1), carol(8, pa::REPOST), carol(6, POST), alice_there.clone(), w.uri(ALICE, 5)];
    let all = timeline(&w.u, BOB, 50).await;
    assert_eq!(record_uris(&all), want);
    let at = |i: usize| chrono::DateTime::parse_from_rfc3339(all[i]["sortAt"].as_str().expect("sortAt")).expect("time").with_timezone(&chrono::Utc);
    assert!(at(0) >= before - chrono::TimeDelta::seconds(1) && at(0) <= chrono::Utc::now(), "a future date sorts at the first sighting");
    assert_eq!(all[6]["sortAt"], json!("2026-11-20T10:00:00.000Z"), "an old post keeps its place");
    assert_eq!(all[3]["sortAt"], json!("2026-11-26T10:00:00.000Z"), "a repost by its own createdAt");
    assert_eq!(all[3]["record"]["value"]["$type"], json!(pa::REPOST));
    for limit in [1, 2, 4, 7] {
        assert_eq!(record_uris(&timeline(&w.u, BOB, limit).await), want, "limit {limit}");
    }
    // Dan follows Carol alone: Alice's reply there isn't his to get.
    assert!(!w.feed(DAN).await.contains(&alice_there), "not by an account that feeds him");
    // Dan follows Carol alone: her repost of Alice's post is left out.
    assert_eq!(w.feed(DAN).await, [carol(7, POST), carol(6, POST)], "a repost of a post the caller can't see");
    w.db.drop_db().await;
}

/// Left out: an account the caller mutes through a subscribed list, one
/// with a block either way, a reply its root's threadgate gates, a quote
/// the quoted post's postgate detaches, and a taken-down record. Each for
/// that caller only where it is the caller's own doing.
#[tokio::test]
async fn umbrae_timeline_leaves_out_muted_blocked_gated_and_taken_down() {
    let Some(w) = world("umbrae_pa_timeline_filters").await else { return };
    let carols = w.carol_too().await;
    let carol = |n: u64| carols.record(CAROL, POST, &tid(n)).expect("uri").to_string();
    let all = [w.uri(ALICE, 2), w.uri(ALICE, 1), carol(6)];
    assert_eq!(w.feed(BOB).await, all);
    // A mute, one way.
    sqlx::query("INSERT INTO private_umbrae_mutes (space_id, owner, muted) VALUES ((SELECT min(id) FROM private_spaces), $1, $2)").bind(BOB).bind(CAROL).execute(&w.u.pool).await.expect("mute");
    assert_eq!(w.feed(BOB).await, all[..2], "muted");
    assert_eq!(w.feed(CAROL).await, [carol(6)], "her own");
    sqlx::query("DELETE FROM private_umbrae_mutes").execute(&w.u.pool).await.expect("unmute");
    // A block either way.
    crate::test_support::graph::block(&w.u.pool, BOB, CAROL, "3kblocktml01").await;
    assert_eq!(w.feed(BOB).await, all[..2], "the caller blocks the author");
    w.unblock_all().await;
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblocktml02").await;
    assert_eq!(w.feed(BOB).await, [carol(6)], "the author blocks the caller");
    w.unblock_all().await;
    assert_eq!(w.feed(BOB).await, all);
    // Carol replies to Alice's post and quotes it, in her own space; Alice
    // gates the thread and detaches the quote.
    // Named from Carol's space by its public alias.
    let root = format!("at://{ALICE}/{POST}/{}", tid(1));
    let cid = w.host.put(&w.space, ALICE, POST, &tid(1), &post("one")).to_string();
    w.host.put(&carols, CAROL, POST, &tid(9), &json!({"$type": POST, "text": "re", "createdAt": "2026-11-24T10:00:00.000Z", "reply": {"root": {"uri": root, "cid": cid}, "parent": {"uri": root, "cid": cid}}}));
    w.host.put(&carols, CAROL, POST, &tid(10), &json!({"$type": POST, "text": "q", "createdAt": "2026-11-23T10:00:00.000Z", "embed": {"$type": "app.bsky.embed.record", "record": {"uri": root, "cid": cid}}}));
    w.sync_all().await;
    let more = [w.uri(ALICE, 2), w.uri(ALICE, 1), carol(6), carol(9), carol(10)];
    assert_eq!(w.feed(BOB).await, more);
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_THREADGATE, &tid(1), &json!({"$type": umbrae_lexicons::BSKY_THREADGATE, "post": w.uri(ALICE, 1), "allow": [], "createdAt": AT}));
    w.host.put(&w.space, ALICE, umbrae_lexicons::BSKY_POSTGATE, &tid(1), &json!({"$type": umbrae_lexicons::BSKY_POSTGATE, "post": w.uri(ALICE, 1), "embeddingRules": [{"$type": "app.bsky.feed.postgate#disableRule"}], "detachedEmbeddingUris": [], "createdAt": AT}));
    w.sync_all().await;
    assert_eq!(w.feed(BOB).await, all, "the gated reply and the detached quote");
    assert_eq!(w.feed(CAROL).await, [carol(6), carol(9), carol(10)], "not for their author");
    // A repost of a public post is dropped only for a block with its
    // author that Prism knows of.
    let public = format!("at://{DAN}/{POST}/3kpublicpost1");
    w.host.put(&carols, CAROL, pa::REPOST, &tid(12), &repost_of(&public, &cid, "2026-11-22T10:00:00.000Z"));
    w.sync_all().await;
    let reposted = carols.record(CAROL, pa::REPOST, &tid(12)).expect("uri").to_string();
    assert_eq!(w.feed(BOB).await, [all.as_slice(), std::slice::from_ref(&reposted)].concat(), "a public subject shows");
    crate::test_support::graph::block(&w.u.pool, BOB, DAN, "3kblocktml03").await;
    assert_eq!(w.feed(BOB).await, all, "a block with the reposted author");
    // Alice takes her own post down.
    w.host.put(&w.space, ALICE, "com.atproto.label.record", &tid(60), &json!({"$type": "com.atproto.label.record", "uri": w.uri(ALICE, 2), "val": "!takedown", "cts": AT}));
    w.sync_all().await;
    assert_eq!(w.records(BOB).await, [w.uri(ALICE, 1)], "taken down");
    assert_eq!(w.feed(BOB).await, [w.uri(ALICE, 1), carol(6)], "taken down");
    assert_eq!(w.feed(ALICE).await, [w.uri(ALICE, 1)], "for its owner too");
    w.db.drop_db().await;
}

/// Over HTTP: both methods are GET with service auth for their own NSID at
/// this app, bare or `#umbrae_app`; `actors` takes 1 to 100 DIDs; a cursor
/// opens only for the caller it was sealed for; with the switch off both
/// answer 503.
#[tokio::test]
async fn umbrae_admitting_and_timeline_over_http() {
    use std::net::SocketAddr;

    use super::super::{readers, routes};
    use crate::kryphocron_glue::jwt::tests::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    use crate::xrpc::handlers::membership::MembershipSettings;

    let Some(w) = world("umbrae_pa_timeline_http").await else { return };
    let fetcher = StubFetcher::default();
    for did in [BOB, CAROL] {
        fetcher.set_key(did, signing_key(20));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: MembershipSettings::default(),
    };
    let state = routes::UmbraeState {
        app: app.clone(),
        umbrae: Arc::clone(&w.u),
        window: Arc::default(),
        floors: crate::config::PrivateReadFloors::default(),
        blobs: Arc::new(tokio::sync::Semaphore::new(1)),
        blob_viewers: Arc::default(),
        readers: readers::Readers::new(None, Vec::new(), None),
    };
    let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
    let router = crate::xrpc::router::finalize(routes::router(state, true), app, cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
    let aud = format!("did:web:{AUDIENCE_HOST}");
    let token = |who: &str, aud: &str, lxm: &str| mint(&signing_key(20), who, aud, Some(lxm));
    let get = |method: &'static str, query: String, token: Option<String>| async move {
        let mut r = reqwest::Client::new().get(format!("http://{addr}/xrpc/{method}?{query}"));
        if let Some(t) = token {
            r = r.header("authorization", format!("Bearer {t}"));
        }
        let r = r.send().await.expect("request");
        let cache = r.headers().get("cache-control").and_then(|v| v.to_str().ok()).map(str::to_string);
        (r.status().as_u16(), cache, r.json::<Value>().await.unwrap_or(Value::Null))
    };
    let (admitting, feed) = (pa::GET_ADMITTING, pa::GET_TIMELINE);
    assert_eq!((admitting, feed), ("tools.umbrae.private.getAdmitting", "tools.umbrae.private.getTimeline"));
    // getAdmitting.
    let (status, cache, v) = get(admitting, format!("actors={ALICE}&actors={CAROL}"), Some(token(BOB, &aud, admitting))).await;
    assert_eq!((status, cache.as_deref()), (200, Some("private, no-store")), "{v}");
    assert_eq!(v, json!({"admitting": [ALICE]}));
    let app_aud = format!("{aud}#umbrae_app");
    let (status, _, v) = get(admitting, format!("actors={ALICE}"), Some(token(CAROL, &app_aud, admitting))).await;
    assert_eq!((status, &v), (200, &json!({"admitting": []})), "at #umbrae_app");
    let many: Vec<String> = (0..101).map(|_| format!("actors={ALICE}")).collect();
    for bad in [String::new(), "actors=nope".to_string(), many.join("&")] {
        let (status, _, v) = get(admitting, bad, Some(token(BOB, &aud, admitting))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    }
    assert_eq!(get(admitting, format!("actors={ALICE}"), None).await.0, 401);
    assert_eq!(get(admitting, format!("actors={ALICE}"), Some(token(BOB, &aud, feed))).await.0, 401, "another method's token");
    // getTimeline: a page and its cursor, bound to the caller.
    let (status, cache, v) = get(feed, "limit=1".to_string(), Some(token(BOB, &aud, feed))).await;
    assert_eq!((status, cache.as_deref()), (200, Some("private, no-store")), "{v}");
    assert_eq!(v["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(v["items"][0]["record"]["uri"], json!(w.uri(ALICE, 2)));
    assert_eq!(v["items"][0]["sortAt"], json!(AT));
    let cursor = v["cursor"].as_str().expect("cursor").to_string();
    let (status, _, v) = get(feed, format!("limit=1&cursor={cursor}"), Some(token(BOB, &app_aud, feed))).await;
    assert_eq!((status, &v["items"][0]["record"]["uri"]), (200, &json!(w.uri(ALICE, 1))), "{v}");
    for (who, bad) in [(CAROL, cursor.clone()), (BOB, "nope".to_string())] {
        let (status, _, v) = get(feed, format!("cursor={bad}"), Some(token(who, &aud, feed))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "a cursor that doesn't open: {v}");
    }
    let (status, _, v) = get(feed, String::new(), Some(token(CAROL, &aud, feed))).await;
    assert_eq!((status, &v), (200, &json!({"items": []})), "nothing, and no cursor");
    for bad in ["limit=0", "limit=101"] {
        let (status, _, v) = get(feed, bad.to_string(), Some(token(BOB, &aud, feed))).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    }
    assert_eq!(get(feed, String::new(), None).await.0, 401);
    // The switch off: 503, before anything else.
    w.u.live.get().expect("live").update(|v| v.umbrae_private_accounts_enabled = false);
    for (method, query, lxm) in [(admitting, format!("actors={ALICE}"), admitting), (feed, String::new(), feed)] {
        let (status, _, v) = get(method, query, Some(token(BOB, &aud, lxm))).await;
        assert_eq!((status, v["error"].as_str()), (503, Some("Unavailable")), "{v}");
    }
    w.db.drop_db().await;
}
