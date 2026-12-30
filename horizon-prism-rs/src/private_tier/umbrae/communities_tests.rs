//! Umbrae communities v2 (Umbrae v0.8.0): communities kept here by key,
//! each writer's own space read only by Prism's attested client, serving
//! across members' spaces with placeholders, and the membership methods.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::community::Role;
use umbrae::space::{community_space, managed_policy};
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::CommunityRef;

use super::super::client::{ClientKeys, client_id};
use super::super::communities::{Answer, Settings};
use super::super::fake::{Host, tid};
use super::super::membership::Refusal;
use super::super::seal::StateKey;
use super::super::writers::Writers;
use super::super::{Kind, Umbrae};
use super::engine::{ALICE, BOB, CAROL, config, post};
use super::serving::people;
use crate::test_support::TestDb;

const DAN: &str = "did:plc:umbraedanddddddddddddddddd";
const EVE: &str = "did:plc:umbraeeveeeeeeeeeeeeeeeeee";
const OWN: &str = "did:web:prism.example#umbrae_app";
const OTHER: &str = "did:web:other.example#umbrae_app";
const POST: &str = "tools.umbrae.post";
const AT: &str = "2026-11-27T10:00:00.000Z";

struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    art: CommunityRef,
    id: i64,
}

fn keys() -> ClientKeys {
    let mut bytes = [0u8; 32];
    bytes[31] = 7;
    ClientKeys::from_secrets(Some(&crate::config::Secret32::from_hex(&hex::encode(bytes)).expect("secret")), None, None).expect("keys")
}

fn settings(join_mode: &str) -> Settings {
    Settings { name: "Art".into(), description: Some("Pictures".into()), join_mode: join_mode.into(), default_role: Role::Reader, labeler: None, listed: true, moderators: vec![] }
}

impl World {
    fn space(&self, who: &str) -> SpaceRef {
        community_space(who, &self.art).expect("space")
    }

    /// `who`'s space for the community, made on the host with a policy
    /// naming `app`.
    fn make(&self, who: &str, app: &str) -> SpaceRef {
        let s = self.space(who);
        self.host.account(who);
        self.host.group(&s, &managed_policy(app), &[]);
        s
    }

    async fn sees(&self, viewer: &str, uri: &str) -> bool {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().is_some_and(|a| !a.is_empty())
    }

    async fn view(&self, viewer: &str, uri: &str) -> Value {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"][0].clone()
    }

    /// Sync every held community space now.
    async fn sync_all(&self) {
        let ids: Vec<i64> = self.u.all_held().values().filter(|h| h.kind == Kind::Community).map(|h| h.id).collect();
        for id in ids {
            self.u.sync_one(id, false).await.expect("sync");
        }
    }
}

/// Prism's notify registration is confirmed while its `authorizeSpaceSync`
/// is in flight, as the reference PDS does it: the token is sealed on the
/// space's row before the call, so a first authorize succeeds.
#[tokio::test]
async fn the_registration_confirms_during_a_first_authorize() {
    let Some(w) = world("umbrae_cv2_confirm_in_flight").await else { return };
    let u = Arc::clone(&w.u);
    let hook: super::super::fake::ConfirmHook = Arc::new(move |body| {
        let u = Arc::clone(&u);
        Box::pin(async move { matches!(u.confirm(&body).await, Ok(super::super::notify::Confirmed::Reply(_))) })
    });
    w.host.0.lock().expect("lock").confirm = Some(hook);
    w.make(ALICE, OWN);
    w.make(BOB, OWN);
    assert_eq!(w.u.renew_communities().await.expect("renew"), 2, "both first authorizes confirmed");
    assert_eq!(w.host.0.lock().expect("lock").authorized.len(), 2);
}

/// The community `art` (by request), kept here; Alice and Bob writers,
/// Dan a reader, Bob a moderator; Carol outside; both switches on.
async fn world(name: &str) -> Option<World> {
    let db = crate::test_support::fresh_db(name).await?;
    let host = Host::new();
    let (wire, dir) = host.parts();
    let u = Umbrae::new(db.pool.clone(), config(), "prism.example", Some(StateKey::new(&[9; 32])), wire, dir, Some(keys()), Writers::new(None, None));
    let live = crate::admin::settings::LiveSettings::default();
    live.update(|v| {
        v.umbrae_communities_enabled = true;
        v.umbrae_communities_everyone = true;
    });
    let _ = u.live.set(live);
    people(&u.pool, &[ALICE, BOB, CAROL, DAN, EVE]).await;
    let id = u.create_community("art", &settings("request"), "did:plc:operator").await.expect("db").expect("made");
    for (who, role) in [(ALICE, Role::Writer), (BOB, Role::Writer), (DAN, Role::Reader)] {
        assert!(u.admin_set_member(id, who, role, "did:plc:operator").await.expect("db"));
    }
    let mut s = settings("request");
    s.moderators = vec![BOB.to_string()];
    assert!(u.save_community(id, &s, "did:plc:operator").await.expect("db"));
    let art = u.community_ref("art").expect("ref");
    Some(World { db, host, u, art, id })
}

/// `checkAccess` (v2 §4): nothing for any account; with none, read for
/// Prism's own client only, while the authority is a writer; never write.
#[tokio::test]
async fn check_access_answers_only_prisms_own_client() {
    let Some(w) = world("umbrae_cv2_check_access").await else { return };
    let own = client_id("prism.example");
    let a = w.space(ALICE);
    assert_eq!(Kind::of(&a), Some(Kind::Community));
    assert_eq!(w.u.check_access(&a, None, Some(&own)).await.0, Answer::READ);
    for repo in [ALICE, BOB, DAN, CAROL] {
        assert_eq!(w.u.check_access(&a, Some(repo), Some(&own)).await.0, Answer::NONE, "{repo}: never for an account");
    }
    assert_eq!(w.u.check_access(&a, None, None).await.0, Answer::NONE, "no client");
    assert_eq!(w.u.check_access(&a, None, Some("https://other.example/client-metadata.json")).await.0, Answer::NONE, "another client");
    assert_eq!(w.u.check_access(&w.space(DAN), None, Some(&own)).await.0, Answer::NONE, "a reader's space");
    assert_eq!(w.u.check_access(&w.space(CAROL), None, Some(&own)).await.0, Answer::NONE, "a non-member's space");
    let elsewhere = community_space(ALICE, &CommunityRef::new(OTHER, "art").expect("ref")).expect("space");
    assert_eq!(w.u.check_access(&elsewhere, None, Some(&own)).await.1, "not_kept", "another app's key");
    // The old fixed key is no community space.
    let old = SpaceRef::new(ALICE, umbrae::SPACE_TYPE, "community").expect("space");
    assert_ne!(Kind::of(&old), Some(Kind::Community));
    // Removal is immediate.
    w.u.admin_remove_member(w.id, ALICE, "did:plc:operator").await.expect("db");
    assert_eq!(w.u.check_access(&a, None, Some(&own)).await.0, Answer::NONE);
    w.db.drop_db().await;
}

/// Sync with Prism's own attestation and no delegation; serving across
/// members' spaces; a removal turns the removed writer's posts into the
/// placeholder at once, others' replies staying.
#[tokio::test]
async fn members_spaces_are_one_community() {
    let Some(w) = world("umbrae_cv2_serving").await else { return };
    let (a, b) = (w.make(ALICE, OWN), w.make(BOB, OWN));
    let pc = w.host.put(&a, ALICE, POST, &tid(100), &post("hello art"));
    let p = a.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let pref = json!({"uri": p, "cid": pc.to_string()});
    let target = umbrae_lexicons::Target::Hidden(a.record(ALICE, POST, &tid(100)).expect("u"));
    assert_eq!(umbrae::placement::reply_space(BOB, &target).expect("placed"), Some(b.clone()), "Bob replies in his own space");
    w.host.put(&b, BOB, POST, &tid(101), &json!({"$type": POST, "text": "lovely", "createdAt": AT, "reply": {"root": pref, "parent": pref}}));
    w.host.put(&b, BOB, "tools.umbrae.like", &tid(102), &json!({"$type": "tools.umbrae.like", "subject": pref, "createdAt": AT}));
    w.host.put(&b, BOB, "tools.umbrae.repost", &tid(103), &json!({"$type": "tools.umbrae.repost", "subject": pref, "createdAt": AT}));
    let r = b.record(BOB, POST, &tid(101)).expect("u").to_string();
    assert_eq!(w.u.renew_communities().await.expect("renew"), 2);
    // Prism's own request: an attestation for its client, no delegation.
    let bodies = w.host.0.lock().expect("lock").authorized.clone();
    assert_eq!(bodies.len(), 2);
    assert!(bodies.iter().all(|b| b.get("delegationToken").is_none() && b["clientAttestation"].is_string() && b["notify"]["token"].is_string()));
    let held = w.u.held_space(&a.to_string()).expect("held");
    assert_eq!(held.state.community.as_ref(), Some(&w.art));
    // A reader sees the post, its like, the reply in Bob's space and the
    // repost; an outsider nothing.
    assert!(w.sees(DAN, &p).await && w.sees(DAN, &r).await);
    assert!(!w.sees(CAROL, &p).await);
    let v = w.view(DAN, &p).await;
    assert_eq!((v["likeCount"].as_i64(), v["repostCount"].as_i64()), (Some(1), Some(1)));
    assert_eq!(v["community"], json!({"app": OWN, "key": "art"}));
    let (thread, _) = w.u.thread(DAN, &p, 6, 6).await.expect("thread").expect("seen");
    assert_eq!(thread["replies"][0]["post"]["uri"], r.as_str(), "a reply in another member's space");
    let feed = w.u.feed_with(DAN, None, Some("art"), false, 50, None).await.expect("feed");
    assert!(feed.items.iter().any(|i| i["reason"]["uri"].is_string() && i["post"]["uri"] == p.as_str()), "the repost across spaces");
    assert!(w.u.feed_with(DAN, None, None, false, 50, None).await.expect("feed").items.is_empty(), "left out by default");
    // Alice removed: her post is unavailable, Bob's reply stays without its
    // raw reference, and the thread keeps its shape.
    w.u.admin_remove_member(w.id, ALICE, "did:plc:operator").await.expect("db");
    assert!(!w.sees(DAN, &p).await, "at once, before any sync");
    let v = w.view(DAN, &r).await;
    assert!(v["record"].get("reply").is_none(), "no raw parent ref: {v}");
    let (thread, _) = w.u.thread(DAN, &r, 6, 6).await.expect("thread").expect("seen");
    assert_eq!(thread["parent"], json!({"$type": "tools.umbrae.community.defs#unavailablePost"}));
    let cred: Option<Vec<u8>> = sqlx::query_scalar("SELECT sealed_cred FROM private_spaces WHERE uri = $1").bind(a.to_string()).fetch_one(&w.u.pool).await.expect("row");
    assert!(cred.is_none(), "her credential is dropped");
    w.db.drop_db().await;
}

/// New Umbrae post notifications: a community's top-level posts notify a
/// reader whose preference record says `all`, not `groups`, from the
/// version's start; a reply in another member's space never does, nor a
/// post in a lookalike space of a community Prism doesn't manage.
#[tokio::test]
async fn new_posts_in_a_community_need_all() {
    use std::time::Duration;
    use umbrae_lexicons::NOTIFICATION_PREFS;
    // Placed at Prism's first sighting (`sort_at`).
    const LATER: &str = "2099-01-01T00:00:00.000Z";
    let fresh = |text: &str| json!({"$type": POST, "text": text, "createdAt": LATER});
    let Some(w) = world("umbrae_cv2_new_posts").await else { return };
    assert!(w.u.admin_set_member(w.id, EVE, Role::Writer, "did:plc:operator").await.expect("db"));
    let (a, b, e) = (w.make(ALICE, OWN), w.make(BOB, OWN), w.make(EVE, OTHER));
    let pc = w.host.put(&a, ALICE, POST, &tid(90), &fresh("alice was here"));
    w.host.put(&b, BOB, POST, &tid(91), &fresh("bob was here"));
    w.host.put(&e, EVE, POST, &tid(92), &fresh("eve was here"));
    w.u.renew_communities().await.expect("renew");
    assert!(w.u.held_space(&e.to_string()).expect("held").state.community.is_none(), "the lookalike is no community of Prism's");
    w.host.account(DAN);
    let om = umbrae::space::only_me_space(DAN).expect("only-me");
    w.host.group(&om, &umbrae::space::only_me_policy(), &[]);
    let (_, omid) = super::engine::delegate(&w.host, &w.u, DAN, &om).await;
    let omid = omid.expect("only-me");
    let set = |p: &str| {
        w.host.put(&om, DAN, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &json!({"$type": NOTIFICATION_PREFS, "newPosts": p, "createdAt": AT}));
        let u = Arc::clone(&w.u);
        async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let s = u.sync_one(omid, false).await.expect("sync");
            tokio::time::sleep(Duration::from_millis(5)).await;
            s
        }
    };
    w.u.unread_count(DAN).await.expect("seed");
    set("groups").await;
    w.host.put(&a, ALICE, POST, &tid(200), &fresh("new in art"));
    let pref = json!({"uri": a.record(ALICE, POST, &tid(90)).expect("u").to_string(), "cid": pc.to_string()});
    w.host.put(&b, BOB, POST, &tid(201), &json!({"$type": POST, "text": "a reply", "createdAt": LATER, "reply": {"root": pref, "parent": pref}}));
    w.sync_all().await;
    let p200 = a.record(ALICE, POST, &tid(200)).expect("u").to_string();
    assert!(w.sees(DAN, &p200).await);
    let posts = |u: Arc<Umbrae>| async move {
        let (page, _) = u.notifications(DAN, 50, None).await.expect("n");
        page.items.iter().filter(|n| n["reason"] == "post").map(|n| n["uri"].as_str().expect("uri").to_string()).collect::<Vec<_>>()
    };
    assert!(posts(Arc::clone(&w.u)).await.is_empty(), "groups: no community posts");
    // `all` from its change: the earlier post stays out.
    set("all").await;
    assert!(posts(Arc::clone(&w.u)).await.is_empty(), "posted before the change");
    w.host.put(&a, ALICE, POST, &tid(202), &fresh("newer in art"));
    w.host.put(&b, BOB, POST, &tid(203), &json!({"$type": POST, "text": "another reply", "createdAt": LATER, "reply": {"root": pref, "parent": pref}}));
    w.host.put(&e, EVE, POST, &tid(204), &fresh("in the lookalike"));
    w.sync_all().await;
    let p202 = a.record(ALICE, POST, &tid(202)).expect("u").to_string();
    assert_eq!(posts(Arc::clone(&w.u)).await, vec![p202], "all: the top-level post, not the reply or the lookalike");
    assert_eq!(w.u.unread_count(DAN).await.expect("unread"), 1);
    w.db.drop_db().await;
}

/// A lookalike: a writer's space at the community's key whose policy names
/// another app shows to nobody, a reply to it shows its parent as the
/// placeholder, and it is never renewed.
#[tokio::test]
async fn a_lookalike_fails_the_policy_check() {
    let Some(w) = world("umbrae_cv2_lookalike").await else { return };
    assert!(w.u.admin_set_member(w.id, EVE, Role::Writer, "did:plc:operator").await.expect("db"));
    let (e, b) = (w.make(EVE, OTHER), w.make(BOB, OWN));
    let ec = w.host.put(&e, EVE, POST, &tid(100), &post("in the lookalike"));
    let ep = e.record(EVE, POST, &tid(100)).expect("u").to_string();
    let eref = json!({"uri": ep, "cid": ec.to_string()});
    w.host.put(&b, BOB, POST, &tid(101), &json!({"$type": POST, "text": "replying", "createdAt": AT, "reply": {"root": eref, "parent": eref}}));
    let r = b.record(BOB, POST, &tid(101)).expect("u").to_string();
    w.u.renew_communities().await.expect("renew");
    let held = w.u.held_space(&e.to_string()).expect("held: the fake host grants it");
    assert!(held.state.community.is_none(), "the policy check failed");
    assert!(!w.sees(DAN, &ep).await, "shows to nobody");
    assert!(w.sees(DAN, &r).await);
    let (thread, _) = w.u.thread(DAN, &r, 6, 6).await.expect("thread").expect("seen");
    assert_eq!(thread["parent"], json!({"$type": "tools.umbrae.community.defs#unavailablePost"}));
    let c = w.u.kept_community("art").expect("kept");
    assert!(!w.u.sync_writer(&c, EVE).await.expect("db"), "never renewed");
    w.db.drop_db().await;
}

/// The moderation reads cover community posts and reposts in members' own spaces: the
/// moderation reads find them by URI and by author, as any hidden post.
#[tokio::test]
async fn e5_reads_members_community_spaces() {
    let Some(w) = world("umbrae_cv2_e5").await else { return };
    let (a, b) = (w.make(ALICE, OWN), w.make(BOB, OWN));
    let pc = w.host.put(&a, ALICE, POST, &tid(100), &post("for the moderators"));
    let p = a.record(ALICE, POST, &tid(100)).expect("u");
    w.host.put(&b, BOB, "tools.umbrae.repost", &tid(101), &json!({"$type": "tools.umbrae.repost", "subject": {"uri": p.to_string(), "cid": pc.to_string()}, "createdAt": AT}));
    let r = b.record(BOB, "tools.umbrae.repost", &tid(101)).expect("u");
    w.u.renew_communities().await.expect("renew");
    let same = |x: &str, y: &str| x == y;
    let body = w.u.record_versions(&p, "post", None, same).await.expect("read").expect("held");
    assert_eq!(body["versions"][0]["cid"], pc.to_string().as_str());
    assert!(w.u.record_versions(&r, "repost", None, same).await.expect("read").is_ok(), "the repost in Bob's space");
    let listed = w.u.list_hidden(crate::private_tier::umbrae::duty::ListBy::Author(ALICE), ("infinity", ""), 25).await.expect("list");
    assert!(listed.iter().any(|(_, uri, _)| *uri == p.to_string()));
    w.db.drop_db().await;
}

/// The membership methods by key: join modes, decisions, invitations with
/// a role, removals (not of a moderator), listMembers, getCommunity for an
/// unlisted community, listMyCommunities and getCommunities.
#[tokio::test]
async fn membership_methods_take_the_key() {
    let Some(w) = world("umbrae_cv2_membership").await else { return };
    let u = &w.u;
    assert_eq!(u.join(CAROL, "nope").await.expect("db"), Err(Refusal::CommunityNotFound));
    assert_eq!(u.join(CAROL, "art").await.expect("db"), Ok("requested"));
    assert_eq!(u.decide(DAN, "art", CAROL, true).await.expect("db"), Err(Refusal::NotAllowed), "Dan moderates nothing");
    assert_eq!(u.decide(BOB, "art", CAROL, true).await.expect("db"), Ok("member"));
    assert_eq!(u.kept().role(&w.art, CAROL), Some(Role::Reader), "the default role");
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"));
    assert_eq!(u.kept().role(&w.art, EVE), Some(Role::Writer), "the invitation's role");
    assert_eq!(u.remove(BOB, "art", ALICE).await.expect("db"), Ok(()));
    assert_eq!(u.join(ALICE, "art").await.expect("db"), Err(Refusal::Removed));
    assert_eq!(u.remove(EVE, "art", BOB).await.expect("db"), Err(Refusal::NotAllowed));
    assert!(u.kept().by_key["art"].moderates(BOB));
    let list = u.list_members(BOB, "art", Some("member"), 50, None).await.expect("db").expect("list");
    let m: Vec<(String, bool)> = list["members"].as_array().expect("a").iter().map(|m| (m["did"].as_str().unwrap_or_default().to_string(), m["moderator"].as_bool().unwrap_or_default())).collect();
    assert!(m.contains(&(BOB.to_string(), true)) && m.contains(&(EVE.to_string(), false)) && !m.iter().any(|(d, _)| d == ALICE));
    // getCommunity: the ref, the client ID, the viewer's standing.
    let got = u.get_community(EVE, "art").await.expect("db").expect("seen");
    assert_eq!(got["community"], json!({"app": OWN, "key": "art"}));
    assert_eq!(got["appClientId"], client_id("prism.example").as_str());
    assert_eq!(got["viewer"], json!({"state": "member", "role": "writer", "moderator": false}));
    assert_eq!(u.get_community(ALICE, "art").await.expect("db").expect("listed")["viewer"]["state"], "removed");
    let mut s = settings("invite");
    s.listed = false;
    s.moderators = vec![BOB.to_string()];
    assert!(u.save_community(w.id, &s, "did:plc:operator").await.expect("db"));
    assert_eq!(u.get_community(ALICE, "art").await.expect("db").err(), Some(Refusal::CommunityNotFound), "unlisted, to a non-member");
    assert!(u.get_community(EVE, "art").await.expect("db").is_ok());
    assert_eq!(u.join("did:plc:umbraefrankffffffffffffff", "art").await.expect("db"), Err(Refusal::CommunityNotFound), "unlisted, invite-only");
    // listMyCommunities and getCommunities.
    let mine = u.my_communities(EVE, None);
    assert_eq!(mine["communities"], json!([{"community": {"app": OWN, "key": "art"}, "name": "Art", "role": "writer", "moderator": false}]));
    let view = u.communities_view(EVE);
    assert_eq!(view["communities"][0]["space"], w.space(EVE).to_string().as_str());
    assert!(u.communities_view(ALICE)["communities"].as_array().expect("a").is_empty());
    // Leaving is at once too.
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    assert_eq!(u.kept().role(&w.art, EVE), None);
    w.db.drop_db().await;
}

/// `getCommunity` for an unlisted community: an account invited or asking
/// to join gets the answer a listed community gives it, its own state
/// shown; a removed account and a stranger get `CommunityNotFound`; a
/// member's answer is unchanged. A listed community answers them all.
#[tokio::test]
async fn unlisted_answers_the_invited_and_the_asking() {
    const FRANK: &str = "did:plc:umbraefrankffffffffffffff";
    let Some(w) = world("umbrae_cv2_unlisted_pending").await else { return };
    let u = &w.u;
    assert_eq!(u.join(CAROL, "art").await.expect("db"), Ok("requested"));
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    assert_eq!(u.remove(BOB, "art", ALICE).await.expect("db"), Ok(()));
    // Listed: everyone, each with its own state.
    let state = |v: &Value| v["viewer"]["state"].as_str().unwrap_or_default().to_string();
    let listed_eve = u.get_community(EVE, "art").await.expect("db").expect("listed");
    let listed_carol = u.get_community(CAROL, "art").await.expect("db").expect("listed");
    let listed_dan = u.get_community(DAN, "art").await.expect("db").expect("listed");
    assert_eq!(state(&listed_eve), "invited");
    assert_eq!(state(&listed_carol), "requested");
    assert_eq!(state(&u.get_community(ALICE, "art").await.expect("db").expect("listed")), "removed");
    assert_eq!(state(&u.get_community(FRANK, "art").await.expect("db").expect("listed")), "none");
    // Unlisted.
    let mut s = settings("request");
    s.listed = false;
    s.moderators = vec![BOB.to_string()];
    assert!(u.save_community(w.id, &s, "did:plc:operator").await.expect("db"));
    let unlisted = |mut v: Value| {
        assert_eq!(v["listed"], json!(false));
        v["listed"] = json!(true);
        v
    };
    let eve = u.get_community(EVE, "art").await.expect("db").expect("the invited account");
    assert_eq!(eve["viewer"], json!({"state": "invited", "moderator": false}));
    assert_eq!(unlisted(eve), listed_eve, "what a listed community gives it, no more");
    let carol = u.get_community(CAROL, "art").await.expect("db").expect("the asking account");
    assert_eq!(carol["viewer"], json!({"state": "requested", "moderator": false}));
    assert_eq!(unlisted(carol), listed_carol);
    assert_eq!(u.get_community(ALICE, "art").await.expect("db").err(), Some(Refusal::CommunityNotFound), "removed");
    assert_eq!(state(&u.get_community(FRANK, "art").await.expect("db").expect("by request: the key lets a stranger ask")), "none");
    let dan = u.get_community(DAN, "art").await.expect("db").expect("a member");
    assert_eq!(dan["viewer"], json!({"state": "member", "role": "reader", "moderator": false}));
    assert_eq!(unlisted(dan), listed_dan);
    w.db.drop_db().await;
}

/// `registerSpace`: writers only; the host's refusal is `SpaceNotFound`;
/// a space that exists is synced at once.
#[tokio::test]
async fn register_space_syncs_at_once() {
    let Some(w) = world("umbrae_cv2_register_space").await else { return };
    assert_eq!(w.u.register_space(DAN, "art").await.expect("db"), Err(Refusal::NotAllowed), "a reader");
    w.host.0.lock().expect("lock").refuse_authorize = Some("SpaceNotFound");
    assert_eq!(w.u.register_space(ALICE, "art").await.expect("db"), Err(Refusal::SpaceNotFound));
    assert!(w.u.held_space(&w.space(ALICE).to_string()).is_none());
    w.host.0.lock().expect("lock").refuse_authorize = None;
    let a = w.make(ALICE, OWN);
    w.host.put(&a, ALICE, POST, &tid(100), &post("first"));
    assert_eq!(w.u.register_space(ALICE, "art").await.expect("db"), Ok(()));
    assert!(w.sees(DAN, &a.record(ALICE, POST, &tid(100)).expect("u").to_string()).await);
    w.db.drop_db().await;
}

/// `registerSpace` refreshes a writer Prism hasn't indexed: an identity
/// refresh is queued for an admitted account (the refresher writes its
/// `actors` row), and the status is read at once, so the writer shows once
/// that row answers; with nothing to read it still answers. A writer Prism
/// doesn't admit gets nothing queued and stays hidden: its blocks aren't
/// known.
#[tokio::test]
async fn register_space_refreshes_a_new_writer() {
    const FRAN: &str = "did:plc:umbraefranfffffffffffffff";
    const GUS: &str = "did:plc:umbraegusggggggggggggggggg";
    let Some(w) = world("umbrae_cv2_register_refresh").await else { return };
    let queued = |did: &'static str| {
        let pool = w.u.pool.clone();
        async move { sqlx::query_scalar::<_, i16>("SELECT reasons FROM identity_refresh WHERE did = $1").bind(did).fetch_optional(&pool).await.expect("queue") }
    };
    let both = crate::identity::refresher::RefreshReason::IDENTITY | crate::identity::refresher::RefreshReason::ACCOUNT;
    // An admitted account, not indexed yet.
    sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())").bind(FRAN).execute(&w.u.pool).await.expect("member");
    assert!(w.u.admin_set_member(w.id, FRAN, Role::Writer, "did:plc:operator").await.expect("db"));
    let f = w.make(FRAN, OWN);
    w.host.put(&f, FRAN, POST, &tid(100), &post("new here"));
    let fp = f.record(FRAN, POST, &tid(100)).expect("u").to_string();
    assert_eq!(w.u.register_space(FRAN, "art").await.expect("db"), Ok(()), "answers with no status to read");
    assert_eq!(queued(FRAN).await, Some(both), "the identity refresh is queued");
    assert!(!w.sees(DAN, &fp).await, "no status yet");
    // The refresher's answer lands in `actors`; the next registration reads it.
    crate::test_support::actors::put(&w.u.pool, FRAN, &[("account_status", "'active'"), ("status_checked_at", "now()")]).await;
    assert_eq!(w.u.register_space(FRAN, "art").await.expect("db"), Ok(()));
    assert!(w.sees(DAN, &fp).await, "a fresh status from the actors row");
    // A community writer Prism doesn't admit (the route refuses it
    // `NotAdmitted`): nothing queued, hidden even with an active status.
    assert!(w.u.admin_set_member(w.id, GUS, Role::Writer, "did:plc:operator").await.expect("db"));
    let g = w.make(GUS, OWN);
    w.host.put(&g, GUS, POST, &tid(100), &post("outside"));
    w.u.put_status(GUS, "active", chrono::Utc::now(), true).await.expect("status");
    assert_eq!(w.u.register_space(GUS, "art").await.expect("db"), Ok(()));
    assert_eq!(queued(GUS).await, None);
    assert!(!w.sees(DAN, &g.record(GUS, POST, &tid(100)).expect("u").to_string()).await, "blocks unknown, fail closed");
    w.db.drop_db().await;
}

/// A threadgate in a community: followerRule, listRule and hidden follows
/// admit nobody; a mention admits.
#[tokio::test]
async fn community_gates_fail_closed() {
    let Some(w) = world("umbrae_cv2_gates").await else { return };
    let (a, b) = (w.make(ALICE, OWN), w.make(BOB, OWN));
    let pc = w.host.put(&a, ALICE, POST, &tid(100), &post("gated"));
    let p = a.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let pref = json!({"uri": p, "cid": pc.to_string()});
    let gate = |allow: Value| json!({"$type": "tools.umbrae.threadgate", "post": p, "allow": allow, "createdAt": AT});
    w.host.put(&a, ALICE, "tools.umbrae.threadgate", &tid(100), &gate(json!([{"$type": "tools.umbrae.threadgate#followerRule"}])));
    w.host.put(&b, BOB, POST, &tid(101), &json!({"$type": POST, "text": "a reply", "createdAt": AT, "reply": {"root": pref, "parent": pref}}));
    w.u.renew_communities().await.expect("renew");
    let community: bool = sqlx::query_scalar("SELECT community FROM private_umbrae_threadgates WHERE post_uri = $1").bind(&p).fetch_one(&w.u.pool).await.expect("gate");
    assert!(community);
    let replies = |t: Value| t["replies"].as_array().map_or(0, Vec::len);
    assert_eq!(replies(w.u.thread(DAN, &p, 6, 6).await.expect("t").expect("seen").0), 0, "followerRule admits nobody here");
    w.host.put(&a, ALICE, "tools.umbrae.threadgate", &tid(100), &gate(json!([{"$type": "tools.umbrae.threadgate#mentionRule"}])));
    w.host.put(&a, ALICE, POST, &tid(100), &json!({"$type": POST, "text": "gated @bob", "createdAt": AT, "facets": [{"index": {"byteStart": 6, "byteEnd": 10}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": BOB}]}]}));
    w.sync_all().await;
    w.u.mentions_ready.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(replies(w.u.thread(DAN, &p, 6, 6).await.expect("t").expect("seen").0), 1, "a mention admits");
    w.db.drop_db().await;
}

/// `registerProfile` and the community audience: a member's profile shows
/// to members while the owner is one, and to nobody else.
#[tokio::test]
async fn the_community_audience_is_served_here() {
    let Some(w) = world("umbrae_cv2_profile").await else { return };
    const PROFILE: &str = "tools.umbrae.profile";
    let ps = umbrae::space::profile_space(DAN).expect("profile space");
    w.host.account(DAN);
    w.host.group(&ps, &umbrae::space::group_policy(None), &[]);
    w.host.put(&ps, DAN, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "Dan", "createdAt": AT,
        "audiences": [{"$type": format!("{PROFILE}#communityAudience"), "community": {"app": OWN, "key": "art"}}]}));
    let token = w.host.delegation(CAROL, &ps);
    assert_eq!(w.u.register_profile(CAROL, "art", &token).await.expect("db"), Err(Refusal::NotAllowed), "not a member");
    let token = w.host.delegation(DAN, &ps);
    assert_eq!(w.u.register_profile(DAN, "art", &token).await.expect("db"), Ok(()));
    let sees = |v: &'static str| {
        let u = Arc::clone(&w.u);
        async move { !u.profiles(v, &[DAN.to_string()]).await.expect("profiles").is_empty() }
    };
    assert!(sees(BOB).await, "a member");
    assert!(!sees(CAROL).await, "not a member");
    w.u.admin_remove_member(w.id, DAN, "did:plc:operator").await.expect("db");
    assert!(!sees(BOB).await, "the owner is no longer a member");
    w.db.drop_db().await;
}

/// `registerBlocks` (Umbrae v0.10.6): a member's block space is synced on
/// its delegation and its blocks hide its community posts from the blocked
/// member, with no `checkAccess`; a non-member is `NotAllowed`; a block
/// token refused is `BlocksNotFound` and the list held stays. The blocked
/// member is told: Bob's quote of and reply to her post show it blocked to
/// Dan (`referenced_post` `Blocked`), never the placeholder; Bob sees it.
#[tokio::test]
async fn register_blocks_locks_out_in_the_community() {
    let Some(w) = world("umbrae_cv2_register_blocks").await else { return };
    let a = w.make(ALICE, OWN);
    let b = w.make(BOB, OWN);
    let pc = w.host.put(&a, ALICE, POST, &tid(1), &post("alice in art"));
    let p = a.record(ALICE, POST, &tid(1)).expect("uri").to_string();
    let sref = json!({"uri": p, "cid": pc.to_string()});
    w.host.put(&b, BOB, POST, &tid(2), &json!({"$type": POST, "text": "bob quotes", "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref}}));
    w.host.put(&b, BOB, POST, &tid(3), &json!({"$type": POST, "text": "bob replies", "createdAt": AT, "reply": {"root": sref, "parent": sref}}));
    let q = b.record(BOB, POST, &tid(2)).expect("uri").to_string();
    let r = b.record(BOB, POST, &tid(3)).expect("uri").to_string();
    w.u.renew_communities().await.expect("renew");
    w.sync_all().await;
    assert!(w.sees(BOB, &p).await && w.sees(DAN, &p).await);
    assert_eq!(w.view(DAN, &q).await["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    let bs = umbrae::space::blocks_space(ALICE).expect("blocks");
    w.host.group(&bs, &umbrae::space::only_me_policy(), &[]);
    w.host.put(&bs, ALICE, "app.bsky.graph.block", &tid(5), &json!({"$type": "app.bsky.graph.block", "subject": DAN, "createdAt": AT}));
    let token = w.host.delegation(CAROL, &umbrae::space::blocks_space(CAROL).expect("blocks"));
    assert_eq!(w.u.register_blocks(CAROL, "art", &token).await.expect("db"), Err(Refusal::NotAllowed), "not a member");
    assert_eq!(w.u.register_blocks(ALICE, "nope", &w.host.delegation(ALICE, &bs)).await.expect("db"), Err(Refusal::CommunityNotFound));
    assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(ALICE, &bs)).await.expect("db"), Ok(()));
    assert!(!w.sees(DAN, &p).await, "blocked in hidden mode");
    assert!(w.sees(BOB, &p).await);
    let blocked = json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": p, "blocked": true, "author": {"did": ALICE, "viewer": {"blockedBy": true, "blocking": false}}});
    assert_eq!(w.view(DAN, &q).await["embed"]["record"], blocked);
    let dans = w.u.thread(DAN, &r, 0, 5).await.expect("thread").expect("seen").0;
    assert_eq!(dans["parent"], json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": p, "blocked": true, "author": {"did": ALICE, "viewer": {"blockedBy": true, "blocking": false}}}));
    assert_eq!(w.view(DAN, &r).await["record"]["reply"]["parent"]["uri"], json!(p), "no placeholder: the reference stays");
    assert_eq!(w.view(BOB, &q).await["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "a third party sees no change");
    assert_eq!(w.u.thread(BOB, &r, 0, 5).await.expect("thread").expect("seen").0["parent"]["post"]["uri"], json!(p));
    // A refused re-registration never touches the held block space, as
    // with `putDelegations`: a token for another's block space and a
    // host's refusals are each BlocksNotFound, and Alice's list still
    // applies.
    let held = |pool: sqlx::PgPool, uri: String| async move {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM private_spaces WHERE uri = $1 AND NOT pending AND NOT deleted AND sealed_cred IS NOT NULL").bind(uri).fetch_one(&pool).await.expect("count")
    };
    assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(BOB, &bs)).await.expect("db"), Err(Refusal::BlocksNotFound));
    assert_eq!(held(w.u.pool.clone(), bs.to_string()).await, 1, "kept after an invalid token");
    assert!(!w.sees(DAN, &p).await, "still blocked after an invalid token");
    for refusal in ["InvalidToken", "SpaceNotFound"] {
        w.host.0.lock().expect("lock").refuse_authorize = Some(refusal);
        assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(ALICE, &bs)).await.expect("db"), Err(Refusal::BlocksNotFound), "{refusal}");
        assert_eq!(held(w.u.pool.clone(), bs.to_string()).await, 1, "kept after {refusal}");
        assert!(!w.sees(DAN, &p).await, "still blocked after {refusal}");
    }
    w.host.0.lock().expect("lock").refuse_authorize = None;
    assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(ALICE, &bs)).await.expect("db"), Ok(()));
    assert!(!w.sees(DAN, &p).await);
    // Dropped as `member_left` drops it, the blocks go with it.
    w.u.drop_blocks(ALICE).await.expect("db");
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE uri = $1").bind(bs.to_string()).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(held, 0);
    assert!(w.sees(DAN, &p).await);
    // The host says the block space is deleted: it goes, and unblocks.
    assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(ALICE, &bs)).await.expect("db"), Ok(()));
    assert!(!w.sees(DAN, &p).await);
    w.host.0.lock().expect("lock").spaces.get_mut(&bs.to_string()).expect("space").deleted = true;
    assert_eq!(w.u.register_blocks(ALICE, "art", &w.host.delegation(ALICE, &bs)).await.expect("db"), Err(Refusal::BlocksNotFound));
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_spaces WHERE uri = $1").bind(bs.to_string()).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(held, 0, "a deleted block space goes");
    assert!(w.sees(DAN, &p).await);
    w.db.drop_db().await;
}

/// `tools.cairn.appview.checkCommunityMembership` over HTTP: the same
/// moderation-service auth as the other cairn methods, first; then
/// `{member}` for a member in any role of a community naming the labeler,
/// false for a non-member, an unknown labeler, a malformed DID, a removed
/// member and while communities are off; a bad body is 400.
#[tokio::test]
async fn cairn_appview_check_community_membership() {
    use std::net::SocketAddr;

    use super::super::{readers, routes};
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    use crate::xrpc::handlers::membership::MembershipSettings;

    const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
    const STRANGER: &str = "did:plc:ssssssssssssssssssssssss";
    const LAB: &str = "did:web:cairn.example:labeler:art";
    let method = routes::CHECK_COMMUNITY_MEMBERSHIP;
    let Some(w) = world("umbrae_cv2_check_membership").await else { return };
    let mut s = settings("request");
    s.moderators = vec![BOB.to_string()];
    s.labeler = Some(LAB.into());
    assert!(w.u.save_community(w.id, &s, "did:plc:operator").await.expect("db"));
    let fetcher = StubFetcher::default();
    for did in [SERVICE, STRANGER] {
        fetcher.set_key(did, signing_key(20));
        fetcher.set_label_key(did, signing_key(21));
    }
    let (auth, _drainer) = verifier(fetcher, 100, 16);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: MembershipSettings::default().with_moderation_services(&[SERVICE.to_string()]).with_kryphocron_services(&[STRANGER.to_string()]),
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
    let labeler_token = |iss: &str, lxm: &str| mint(&signing_key(21), &format!("{iss}#atproto_labeler"), &aud, Some(lxm));
    let good = labeler_token(SERVICE, method);
    let call = |token: Option<String>, body: Vec<u8>| async move {
        let mut r = reqwest::Client::new().post(format!("http://{addr}/xrpc/{method}")).header("content-type", "application/json").body(body);
        if let Some(t) = token {
            r = r.header("authorization", format!("Bearer {t}"));
        }
        let r = r.send().await.expect("request");
        let cache = r.headers().get("cache-control").and_then(|v| v.to_str().ok()).map(str::to_string);
        (r.status().as_u16(), cache, r.json::<Value>().await.unwrap_or(Value::Null))
    };
    let ask = |labeler: &str, did: &str| {
        let (good, body) = (good.clone(), serde_json::to_vec(&json!({"labeler": labeler, "did": did})).expect("json"));
        async move {
            let (status, cache, v) = call(Some(good), body).await;
            assert_eq!((status, cache.as_deref()), (200, Some("private, no-store")), "{v}");
            v["member"].as_bool().expect("member")
        }
    };
    // Members in any role; not a non-member, an unknown labeler or a
    // malformed DID.
    for who in [ALICE, BOB, DAN] {
        assert!(ask(LAB, who).await, "{who}");
    }
    assert!(!ask(LAB, CAROL).await, "not a member");
    assert!(!ask("did:web:cairn.example:labeler:other", ALICE).await, "an unknown labeler");
    assert!(!ask(LAB, "nope").await, "a malformed DID");
    // A bare-issuer token signed with the repo key works as well.
    let bare = mint(&signing_key(20), SERVICE, &aud, Some(method));
    let (status, _, v) = call(Some(bare), serde_json::to_vec(&json!({"labeler": LAB, "did": ALICE})).expect("json")).await;
    assert_eq!((status, v["member"].as_bool()), (200, Some(true)));
    // A bad body.
    for bad in [b"{}".to_vec(), b"not json".to_vec(), br#"{"labeler": 1, "did": "did:plc:x"}"#.to_vec(), br#"{"labeler": "x"}"#.to_vec()] {
        let (status, _, v) = call(Some(good.clone()), bad).await;
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    }
    // Bad auth, before the body is read: none, a caller not in
    // `moderation.services` (a kryphocron service included), another
    // method's token, another key, an `#atproto_labeler` audience.
    let (status, _, v) = call(None, b"{}".to_vec()).await;
    assert_eq!((status, v["error"].as_str()), (401, Some("AuthRequired")));
    let refused = [
        labeler_token(STRANGER, method),
        labeler_token(SERVICE, "tools.cairn.appview.getMemberships"),
        mint(&signing_key(9), &format!("{SERVICE}#atproto_labeler"), &aud, Some(method)),
        mint(&signing_key(21), &format!("{SERVICE}#atproto_labeler"), &format!("{aud}#atproto_labeler"), Some(method)),
    ];
    for t in refused {
        let (status, _, v) = call(Some(t), b"{}".to_vec()).await;
        assert_eq!(status, 401, "{v}");
    }
    // A removed member.
    w.u.admin_remove_member(w.id, DAN, "did:plc:operator").await.expect("db");
    assert!(!ask(LAB, DAN).await, "removed");
    // Communities off: nobody.
    let live = w.u.live.get().expect("live");
    live.update(|v| v.umbrae_communities_enabled = false);
    assert!(!ask(LAB, ALICE).await, "communities off");
    live.update(|v| v.umbrae_communities_enabled = true);
    assert!(ask(LAB, ALICE).await, "on again");
    // `getUmbraeBlob`: the moderation-service auth first, its own `lxm`; a
    // body without uri and cid is then 400.
    let post = |name: &'static str, token: String| async move {
        let r = reqwest::Client::new()
            .post(format!("http://{addr}/xrpc/{name}"))
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(b"{}".to_vec())
            .send()
            .await
            .expect("request");
        (r.status().as_u16(), r.json::<Value>().await.unwrap_or(Value::Null))
    };
    let blob = routes::GET_UMBRAE_BLOB;
    let (status, v) = post(blob, labeler_token(SERVICE, blob)).await;
    assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "{v}");
    let (status, v) = post(blob, labeler_token(SERVICE, method)).await;
    assert_eq!(status, 401, "another method's lxm: {v}");
    let (status, v) = post(blob, labeler_token(STRANGER, blob)).await;
    assert_eq!(status, 401, "not a moderation service: {v}");
    // The old name is not served.
    let old = "tools.cairn.appview.getHiddenBlob";
    let (status, v) = post(old, labeler_token(SERVICE, old)).await;
    assert_eq!((status, v["error"].as_str()), (501, Some("MethodNotImplemented")), "{v}");
    w.db.drop_db().await;
}

/// The community labeler `LABELER`, held from cairn with its account
/// `ACCOUNT` signed in, named by the community `art`.
const LABELER: &str = "did:web:cairn.example:labeler:artlabels";
const ACCOUNT: &str = "did:plc:umbraeartlabelsaccountaaa";
const SPACE_LABEL: &str = "com.atproto.label.record";

async fn with_labeler(w: &World, listed: bool) -> Arc<super::super::labelers::Labeler> {
    let space = umbrae::labeler::labeler_space(LABELER).expect("space");
    sqlx::query(
        "INSERT INTO private_spaces (uri, authority, kind, labeler_kind, labeler_state, labeler_community, labeler_writer) \
         VALUES ($1, $2, 'labeler', 'moderation', 'active', true, $3)",
    )
    .bind(space.to_string())
    .bind(LABELER)
    .bind(ACCOUNT)
    .execute(&w.u.pool)
    .await
    .expect("labeler row");
    let l = Arc::new(super::super::labelers::Labelers::new(None, crate::aster::holders::RevealHolders::default()));
    let _ = w.u.labelers.set(Arc::clone(&l));
    w.u.load_labelers(&l).await.expect("load");
    let mut s = settings("request");
    s.moderators = vec![BOB.to_string()];
    s.labeler = Some(LABELER.to_string());
    s.listed = listed;
    assert!(w.u.save_community(w.id, &s, "did:plc:operator").await.expect("db"));
    l.by_id(LABELER).expect("held")
}

fn space_label(subject: &str, val: &str, cts: &str) -> Value {
    json!({"$type": SPACE_LABEL, "uri": subject, "val": val, "cts": cts})
}

/// Rule 4a (Umbrae v0.9.0): the community's labeler account, with no
/// client ID, writes; with one, or any other account, nothing. It is the
/// community's labeler in `getCommunity`, which it may read unlisted.
#[tokio::test]
async fn the_labeler_account_writes_and_is_named() {
    let Some(w) = world("umbrae_v090_rule_4a").await else { return };
    let own = client_id("prism.example");
    let a = w.space(ALICE);
    assert_eq!(w.u.check_access(&a, Some(ACCOUNT), None).await.0, Answer::NONE, "no labeler named yet");
    with_labeler(&w, false).await;
    assert_eq!(w.u.check_access(&a, Some(ACCOUNT), None).await, (Answer::WRITE, "labeler", Some(w.id)));
    assert_eq!(w.u.check_access(&a, Some(ACCOUNT), Some(&own)).await.0, Answer::NONE, "with a client ID");
    assert_eq!(w.u.check_access(&a, Some(LABELER), None).await.0, Answer::NONE, "the labeler's Umbrae id is no account");
    assert_eq!(w.u.check_access(&a, Some(BOB), None).await.0, Answer::NONE);
    assert_eq!(w.u.check_access(&w.space(DAN), Some(ACCOUNT), None).await.0, Answer::NONE, "a reader's space");
    let got = w.u.get_community(ACCOUNT, "art").await.expect("db").expect("the labeler reads it unlisted");
    assert_eq!(got["labeler"], json!(ACCOUNT));
    assert!(w.u.get_community(CAROL, "art").await.expect("db").is_ok(), "unlisted by request: the key is enough");
    assert_eq!(w.u.get_community(DAN, "art").await.expect("db").expect("a member")["labeler"], json!(ACCOUNT));
    w.db.drop_db().await;
}

/// `getCommunity`, `join` and the lists by join mode and listing, for a
/// stranger, an invited account, a requesting one, a member, a removed one
/// and the labeler account. A listed community answers everyone, and a
/// stranger's join to a listed invite-only one is a request; an unlisted
/// one answers a stranger only when it isn't invite-only, and never a
/// removed account; the lists name only a member's own communities.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn communities_answer_and_admit_by_mode_and_listing() {
    const FRANK: &str = "did:plc:umbraefrankffffffffffffff";
    let Some(w) = world("umbrae_cv2_mode_listing").await else { return };
    let u = &w.u;
    with_labeler(&w, true).await;
    assert_eq!(u.join(CAROL, "art").await.expect("db"), Ok("requested"));
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(u.remove(BOB, "art", ALICE).await.expect("db"), Ok(()));
    let state = |r: Result<Value, Refusal>| r.map(|v| v["viewer"]["state"].as_str().unwrap_or_default().to_string());
    let ok = |s: &str| -> Result<String, Refusal> { Ok(s.to_string()) };
    let gone: Result<String, Refusal> = Err(Refusal::CommunityNotFound);
    for mode in ["open", "request", "invite"] {
        for listed in [true, false] {
            let mut s = settings(mode);
            s.moderators = vec![BOB.to_string()];
            s.labeler = Some(LABELER.to_string());
            s.listed = listed;
            assert!(u.save_community(w.id, &s, "did:plc:operator").await.expect("db"));
            let at = format!("{mode}, listed {listed}");
            let hidden = !listed && mode == "invite";

            // getCommunity.
            assert_eq!(state(u.get_community(EVE, "art").await.expect("db")), ok("invited"), "{at}: invited");
            assert_eq!(state(u.get_community(CAROL, "art").await.expect("db")), ok("requested"), "{at}: requested");
            assert_eq!(state(u.get_community(DAN, "art").await.expect("db")), ok("member"), "{at}: member");
            assert_eq!(state(u.get_community(ACCOUNT, "art").await.expect("db")), ok("none"), "{at}: labeler");
            let removed = if listed { ok("removed") } else { gone.clone() };
            assert_eq!(state(u.get_community(ALICE, "art").await.expect("db")), removed, "{at}: removed");
            let stranger = if hidden { gone.clone() } else { ok("none") };
            assert_eq!(state(u.get_community(FRANK, "art").await.expect("db")), stranger, "{at}: stranger");

            // The lists: a member's own communities only.
            for who in [EVE, CAROL, ALICE, ACCOUNT, FRANK] {
                assert!(u.my_communities(who, None)["communities"].as_array().expect("a").is_empty(), "{at}: {who}");
                assert!(u.communities_view(who)["communities"].as_array().expect("a").is_empty(), "{at}: {who}");
            }
            assert_eq!(u.my_communities(DAN, None)["communities"].as_array().map(Vec::len), Some(1), "{at}");

            // join.
            assert_eq!(u.join(CAROL, "art").await.expect("db"), Ok("requested"), "{at}");
            assert_eq!(u.join(DAN, "art").await.expect("db"), Ok("member"), "{at}");
            assert_eq!(u.join(ALICE, "art").await.expect("db"), Err(Refusal::Removed), "{at}");
            let stranger = match (mode, listed) {
                ("open", _) => Ok("member"),
                ("request", _) | ("invite", true) => Ok("requested"),
                _ => Err(Refusal::CommunityNotFound),
            };
            assert_eq!(u.join(FRANK, "art").await.expect("db"), stranger, "{at}: stranger");
            if stranger == Ok("requested") {
                let asks = u.list_members(BOB, "art", Some("requested"), 50, None).await.expect("db").expect("list");
                assert!(asks["members"].as_array().expect("a").iter().any(|m| m["did"] == FRANK), "{at}: a request for the moderators");
            }
            let labeler = if hidden { Err(Refusal::JoinClosed) } else { stranger };
            assert_eq!(u.join(ACCOUNT, "art").await.expect("db"), labeler, "{at}: labeler");
            assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"), "{at}: the invitation");
            // Back to where each stood.
            for who in [FRANK, ACCOUNT] {
                assert_eq!(u.leave(who, "art").await.expect("db"), Ok(()));
            }
            assert_eq!(u.remove(BOB, "art", EVE).await.expect("db"), Ok(()));
            assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
        }
    }
    w.db.drop_db().await;
}

/// Community invitations in the invited account's Umbrae notifications:
/// pending, then joined, declined or withdrawn as the invitation is
/// answered; a new invitation is a new item; counted while unseen; left
/// out when the inviter and the account block each other; gone with a
/// purge and with the community.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn invitations_are_notifications() {
    use std::time::Duration;
    let Some(w) = world("umbrae_cv2_invite_notes").await else { return };
    let u = &w.u;
    let invites = |who: &'static str| {
        let u = Arc::clone(&w.u);
        async move {
            let (page, _) = u.notifications(who, 50, None).await.expect("n");
            page.items.into_iter().filter(|n| n["reason"] == "communityInvite").collect::<Vec<Value>>()
        }
    };
    let states = |items: &[Value]| items.iter().map(|n| n["invitation"]["state"].as_str().unwrap_or_default().to_string()).collect::<Vec<_>>();
    // Eve's seen time starts now; an invitation after it is unread.
    assert_eq!(u.unread_count(EVE).await.expect("unread"), 0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    let got = invites(EVE).await;
    assert_eq!(got.len(), 1);
    let n = &got[0];
    assert!(n.get("author").is_none(), "the inviter unnamed by default: {n}");
    assert_eq!(n["community"], json!({"app": OWN, "key": "art", "name": "Art"}));
    assert_eq!((n["invitation"]["role"].as_str(), n["invitation"]["state"].as_str(), n["isRead"].as_bool()), (Some("writer"), Some("pending"), Some(false)));
    assert!(n.get("uri").is_none() && n.get("record").is_none() && n["indexedAt"].is_string() && n["invitation"]["updatedAt"].is_string(), "{n}");
    assert_eq!(u.unread_count(EVE).await.expect("unread"), 1);
    assert!(invites(CAROL).await.is_empty(), "the invited account's alone");
    // Joined.
    assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"));
    assert_eq!(states(&invites(EVE).await), ["joined"]);
    // Out again, invited again: a second item; leaving declines it.
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(states(&invites(EVE).await), ["pending", "joined"]);
    assert_eq!(u.unread_count(EVE).await.expect("unread"), 2);
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    assert_eq!(states(&invites(EVE).await), ["declined", "joined"]);
    // Invited a third time; a moderator's removal withdraws it, and so
    // does the operator's.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(u.remove(BOB, "art", EVE).await.expect("db"), Ok(()));
    assert_eq!(states(&invites(EVE).await), ["withdrawn", "declined", "joined"]);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    u.admin_remove_member(w.id, EVE, "did:plc:operator").await.expect("db");
    assert_eq!(states(&invites(EVE).await), ["withdrawn", "withdrawn", "declined", "joined"]);
    // Inviting again while one is pending changes it, not a new item.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Reader), false).await.expect("db"), Ok("invited"));
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    let got = invites(EVE).await;
    assert_eq!(states(&got), ["pending", "withdrawn", "withdrawn", "declined", "joined"]);
    assert_eq!(got[0]["invitation"]["role"], "writer");

    // A blocked inviter's invitation is left out, and not counted.
    assert_eq!(u.unread_count(CAROL).await.expect("unread"), 0);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", CAROL, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(invites(CAROL).await.len(), 1);
    crate::test_support::graph::block(&u.pool, CAROL, BOB, "3kb").await;
    assert!(invites(CAROL).await.is_empty(), "blocked");
    assert_eq!(u.unread_count(CAROL).await.expect("unread"), 0);

    // Paging across reasons: Alice, a member here, has a reply, then an
    // invitation to a second community; one a page, newest first.
    let (a, b) = (w.make(ALICE, OWN), w.make(BOB, OWN));
    let pc = w.host.put(&a, ALICE, POST, &tid(100), &post("hello art"));
    let pref = json!({"uri": a.record(ALICE, POST, &tid(100)).expect("u").to_string(), "cid": pc.to_string()});
    w.host.put(&b, BOB, POST, &tid(101), &json!({"$type": POST, "text": "lovely", "createdAt": AT, "reply": {"root": pref, "parent": pref}}));
    let r = b.record(BOB, POST, &tid(101)).expect("u").to_string();
    w.u.renew_communities().await.expect("renew");
    let mut s = settings("invite");
    s.moderators = vec![BOB.to_string()];
    s.listed = false;
    let music = u.create_community("music", &s, "did:plc:operator").await.expect("db").expect("made");
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "music", ALICE, None, false).await.expect("db"), Ok("invited"));
    let (first, _) = u.notifications(ALICE, 1, None).await.expect("n");
    assert_eq!(first.items.len(), 1);
    assert_eq!((first.items[0]["reason"].as_str(), first.items[0]["community"]["key"].as_str()), (Some("communityInvite"), Some("music")));
    let next = first.next.expect("more");
    let text = next.text().expect("a cursor");
    assert_eq!(super::super::cursor::Keyset::parse(&text), Some(next.clone()), "an invitation's place reads back");
    let (second, _) = u.notifications(ALICE, 1, Some(next)).await.expect("n");
    assert_eq!((second.items.len(), second.items[0]["reason"].as_str(), second.items[0]["uri"].as_str()), (1, Some("reply"), Some(r.as_str())));
    if let Some(after) = second.next {
        assert!(u.notifications(ALICE, 1, Some(after)).await.expect("n").0.items.is_empty());
    }

    // Purged with the account, and with the community.
    let rows = |who: &'static str| {
        let pool = w.u.pool.clone();
        async move { sqlx::query_scalar::<_, i64>("SELECT count(*) FROM private_umbrae_community_invites WHERE did = $1").bind(who).fetch_one(&pool).await.expect("count") }
    };
    assert_eq!(rows(EVE).await, 5);
    u.purge_account(EVE).await.expect("purge");
    assert_eq!(rows(EVE).await, 0);
    assert!(invites(EVE).await.is_empty());
    assert_eq!(rows(ALICE).await, 1);
    sqlx::query("DELETE FROM private_umbrae_community_members WHERE community_id = $1").bind(music).execute(&u.pool).await.expect("members");
    sqlx::query("DELETE FROM private_umbrae_communities WHERE id = $1").bind(music).execute(&u.pool).await.expect("community");
    assert_eq!(rows(ALICE).await, 0);
    w.db.drop_db().await;
}

/// `who`'s invitations on `tools.umbrae.notification.listNotifications`.
async fn invite_items(u: &Umbrae, who: &str) -> Vec<Value> {
    let (items, _, _) = u.merged_notifications(who, None, 50, super::super::notification_routes::Places::default()).await.expect("n");
    items.into_iter().filter(|n| n["reason"] == "invite").collect()
}

/// Each item's `inviteState`, `absent` where it has none.
fn invite_states(items: &[Value]) -> Vec<String> {
    items.iter().map(|n| n["inviteState"].as_str().unwrap_or("absent").to_string()).collect()
}

/// Whether `n` carries an `updatedAt` datetime in UTC.
fn stamped(n: &Value) -> bool {
    n["updatedAt"].as_str().is_some_and(|t| t.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(t).is_ok())
}

/// `invite` on `tools.umbrae.notification.listNotifications`: the
/// community's name and the role offered; `inviteState` and `updatedAt`
/// only once the invitation is answered or withdrawn, staying listed in
/// every state: joined, declined (leaving), withdrawn (`cancelInvitation`,
/// or a removal before it's answered).
#[tokio::test]
async fn invite_notifications_keep_their_state() {
    use std::time::Duration;
    let Some(w) = world("umbrae_cv2_invite_states").await else { return };
    let u = &w.u;
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    let got = invite_items(u, EVE).await;
    assert_eq!(got.len(), 1, "{got:?}");
    let n = &got[0];
    let mut keys: Vec<&String> = n.as_object().expect("object").keys().collect();
    keys.sort();
    assert_eq!(keys, ["community", "communityName", "indexedAt", "isRead", "reason", "role"], "pending: no state, no time, no author: {n}");
    assert_eq!(n["community"], json!({"app": OWN, "key": "art"}));
    assert_eq!((n["communityName"].as_str(), n["role"].as_str()), (Some("Art"), Some("writer")));

    // Joined: still listed, with its state and when it changed.
    assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"));
    let got = invite_items(u, EVE).await;
    assert_eq!(invite_states(&got), ["joined"]);
    assert!(stamped(&got[0]), "{}", got[0]);

    // Out again, invited again: pending beside the joined one; declined by
    // leaving.
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    let got = invite_items(u, EVE).await;
    assert_eq!(invite_states(&got), ["absent", "joined"]);
    assert_eq!((got[0]["role"].as_str(), got[0].get("updatedAt")), (Some("reader"), None));
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    assert_eq!(invite_states(&invite_items(u, EVE).await), ["declined", "joined"]);

    // Withdrawn by cancelInvitation, and by a removal before it's answered.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(u.cancel_invitation(BOB, "art", EVE).await.expect("db"), Ok(()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(u.remove(BOB, "art", EVE).await.expect("db"), Ok(()));
    let got = invite_items(u, EVE).await;
    assert_eq!(invite_states(&got), ["withdrawn", "withdrawn", "declined", "joined"]);
    for n in &got {
        assert!(stamped(n) && n["communityName"] == "Art" && n["role"].is_string() && n.get("author").is_none(), "{n}");
    }
    w.db.drop_db().await;
}

/// `nameInviter`: the inviting moderator is named to the invitee, on both
/// notification surfaces, only when it asked to be; otherwise neither names
/// it. Inviting again while pending sets it afresh.
#[tokio::test]
async fn invitations_name_the_inviter_only_on_request() {
    use std::time::Duration;
    let Some(w) = world("umbrae_cv2_invite_named").await else { return };
    let u = &w.u;
    let older = |who: &'static str| {
        let u = Arc::clone(&w.u);
        async move {
            let (page, _) = u.notifications(who, 50, None).await.expect("n");
            page.items.into_iter().filter(|n| n["reason"] == "communityInvite").collect::<Vec<Value>>()
        }
    };
    // By default: no author on either surface; the rest of the older item
    // as it was.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    let old = older(EVE).await;
    assert!(old[0].get("author").is_none(), "{}", old[0]);
    assert_eq!(old[0]["community"], json!({"app": OWN, "key": "art", "name": "Art"}));
    assert_eq!((old[0]["invitation"]["role"].as_str(), old[0]["invitation"]["state"].as_str()), (Some("writer"), Some("pending")));
    assert!(old[0]["invitation"]["updatedAt"].is_string());
    assert!(invite_items(u, EVE).await[0].get("author").is_none());

    // Declined, then invited by a moderator that asks to be named: the
    // author on both surfaces, the earlier invitation still unnamed.
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, true).await.expect("db"), Ok("invited"));
    let old = older(EVE).await;
    assert_eq!((old[0]["author"]["did"].as_str(), old[0]["author"]["handle"].is_string()), (Some(BOB), true), "{}", old[0]);
    assert!(old[1].get("author").is_none(), "the earlier one stays unnamed");
    let got = invite_items(u, EVE).await;
    assert_eq!(got[0]["author"], json!({"did": BOB}));
    assert!(got[1].get("author").is_none());
    // Named while answered too.
    assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"));
    let got = invite_items(u, EVE).await;
    assert_eq!((invite_states(&got)[0].as_str(), &got[0]["author"]), ("joined", &json!({"did": BOB})));

    // Invited again while pending, without asking: unnamed again.
    assert_eq!(u.leave(EVE, "art").await.expect("db"), Ok(()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, true).await.expect("db"), Ok("invited"));
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert!(older(EVE).await[0].get("author").is_none());
    assert!(invite_items(u, EVE).await[0].get("author").is_none());
    w.db.drop_db().await;
}

/// `cancelInvitation`: a moderator undoes an invitation, leaving the
/// account as if never invited: its row gone (not `removed`), its
/// invitation item `withdrawn`; a stranger again to an unlisted invite-only
/// community; invited again as a new item; free to join an open one. A
/// non-moderator is refused; a member, a request, a removed account or no
/// row is `InvitationNotPending`, nothing changed.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_moderator_cancels_an_invitation() {
    use std::time::Duration;
    const FRANK: &str = "did:plc:umbraefrankffffffffffffff";
    const OP: &str = "did:plc:operator";
    let Some(w) = world("umbrae_cv2_cancel_invite").await else { return };
    let u = &w.u;
    people(&u.pool, &[FRANK]).await;
    let states = |who: &'static str| {
        let u = Arc::clone(&w.u);
        async move {
            let (page, _) = u.notifications(who, 50, None).await.expect("n");
            page.items.into_iter().filter(|n| n["reason"] == "communityInvite").map(|n| n["invitation"]["state"].as_str().unwrap_or_default().to_string()).collect::<Vec<_>>()
        }
    };
    let row = |who: &'static str| {
        let pool = w.u.pool.clone();
        let id = w.id;
        async move {
            sqlx::query_scalar::<_, String>("SELECT state FROM private_umbrae_community_members WHERE community_id = $1 AND did = $2").bind(id).bind(who).fetch_optional(&pool).await.expect("row")
        }
    };
    let mut s = settings("invite");
    s.listed = false;
    s.moderators = vec![BOB.to_string()];
    assert!(u.save_community(w.id, &s, OP).await.expect("db"));
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, Some(Role::Writer), false).await.expect("db"), Ok("invited"));
    assert!(u.get_community(EVE, "art").await.expect("db").is_ok(), "the invited account sees it");

    // Not a moderator: refused, nothing changed.
    assert_eq!(u.cancel_invitation(DAN, "art", EVE).await.expect("db"), Err(Refusal::NotAllowed));
    assert_eq!(u.cancel_invitation(EVE, "art", EVE).await.expect("db"), Err(Refusal::NotAllowed), "the invited account itself");
    assert_eq!(u.cancel_invitation(BOB, "nope", EVE).await.expect("db"), Err(Refusal::CommunityNotFound));
    assert_eq!(row(EVE).await.as_deref(), Some("invited"));
    assert_eq!(states(EVE).await, ["pending"]);

    // Cancelled: no row, the item withdrawn, a stranger again.
    assert_eq!(u.cancel_invitation(BOB, "art", EVE).await.expect("db"), Ok(()));
    assert_eq!(row(EVE).await, None, "no removal kept");
    assert_eq!(states(EVE).await, ["withdrawn"]);
    assert_eq!(u.get_community(EVE, "art").await.expect("db").err(), Some(Refusal::CommunityNotFound), "unlisted, invite-only");
    assert_eq!(u.join(EVE, "art").await.expect("db"), Err(Refusal::CommunityNotFound));
    assert_eq!(u.kept().role(&w.art, EVE), None);
    assert_eq!(u.cancel_invitation(BOB, "art", EVE).await.expect("db"), Err(Refusal::InvitationNotPending), "already cancelled");

    // Invited again: a new item, and it can join.
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(u.invite(BOB, "art", EVE, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(states(EVE).await, ["pending", "withdrawn"]);
    assert_eq!(u.join(EVE, "art").await.expect("db"), Ok("member"));

    // Not pending: a member, a request, a removed account, no row.
    assert_eq!(u.cancel_invitation(BOB, "art", EVE).await.expect("db"), Err(Refusal::InvitationNotPending), "a member");
    assert_eq!(u.cancel_invitation(BOB, "art", DAN).await.expect("db"), Err(Refusal::InvitationNotPending), "a member");
    assert_eq!(states(EVE).await, ["joined", "withdrawn"]);
    let mut by_request = settings("request");
    by_request.moderators = vec![BOB.to_string()];
    assert!(u.save_community(w.id, &by_request, OP).await.expect("db"));
    assert_eq!(u.join(CAROL, "art").await.expect("db"), Ok("requested"));
    assert_eq!(u.cancel_invitation(BOB, "art", CAROL).await.expect("db"), Err(Refusal::InvitationNotPending), "a request");
    assert_eq!(row(CAROL).await.as_deref(), Some("requested"));
    assert_eq!(u.remove(BOB, "art", ALICE).await.expect("db"), Ok(()));
    assert_eq!(u.cancel_invitation(BOB, "art", ALICE).await.expect("db"), Err(Refusal::InvitationNotPending), "removed");
    assert_eq!(row(ALICE).await.as_deref(), Some("removed"));
    assert_eq!(u.join(ALICE, "art").await.expect("db"), Err(Refusal::Removed), "the removal stands");
    assert_eq!(u.cancel_invitation(BOB, "art", FRANK).await.expect("db"), Err(Refusal::InvitationNotPending), "no row");
    assert_eq!(row(FRANK).await, None);

    // Open: a cancelled account joins as anyone does.
    let mut open = settings("open");
    open.moderators = vec![BOB.to_string()];
    assert!(u.save_community(w.id, &open, OP).await.expect("db"));
    assert_eq!(u.invite(BOB, "art", FRANK, None, false).await.expect("db"), Ok("invited"));
    assert_eq!(u.cancel_invitation(BOB, "art", FRANK).await.expect("db"), Ok(()));
    assert_eq!(states(FRANK).await, ["withdrawn"]);
    assert_eq!(u.join(FRANK, "art").await.expect("db"), Ok("member"));
    assert_eq!(states(FRANK).await, ["withdrawn"], "joining open is no answer to it");

    // The operator's path, the same function: by community id.
    let gus = "did:plc:umbraegusgggggggggggggggggg";
    assert_eq!(u.invite(BOB, "art", gus, None, false).await.expect("db"), Ok("invited"));
    assert!(u.cancel_invitation_in(w.id, gus).await.expect("db"));
    assert_eq!(row(gus).await, None);
    assert!(!u.cancel_invitation_in(w.id, gus).await.expect("db"), "not pending");
    assert!(!u.cancel_invitation_in(w.id, DAN).await.expect("db"), "a member");
    assert_eq!(row(DAN).await.as_deref(), Some("member"));
    w.db.drop_db().await;
}

/// Takedowns (Umbrae v0.9.0): the labeler account's in-space `!takedown`
/// hides a post from everyone, its author included, until deleted; the
/// labels outlive a `removeWriter`; a direct untimed `!takedown` from the
/// labeler counts too, a timed one doesn't; the authority's own counts.
#[tokio::test]
async fn community_takedowns_hide_and_come_back() {
    let Some(w) = world("umbrae_v090_community_takedowns").await else { return };
    let lab = with_labeler(&w, true).await;
    let a = w.make(ALICE, OWN);
    w.host.put(&a, ALICE, POST, &tid(100), &post("hello art"));
    w.host.put(&a, ALICE, POST, &tid(101), &post("second"));
    let p = a.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let q = a.record(ALICE, POST, &tid(101)).expect("u").to_string();
    assert_eq!(w.u.renew_communities().await.expect("renew"), 1);
    assert!(w.sees(DAN, &p).await && w.sees(ALICE, &p).await);
    w.host.put(&a, ACCOUNT, SPACE_LABEL, &tid(200), &space_label(&p, "!takedown", AT));
    w.sync_all().await;
    for who in [ALICE, BOB, DAN] {
        assert!(!w.sees(who, &p).await, "{who}: hidden");
    }
    assert!(w.sees(DAN, &q).await, "only that post");
    // Another member's !takedown is an ordinary label: nothing hidden.
    w.host.put(&a, BOB, SPACE_LABEL, &tid(201), &space_label(&q, "!takedown", AT));
    w.sync_all().await;
    assert!(w.sees(DAN, &q).await);
    // The writer removes the labeler from the writer set: kept.
    w.host.remove_repo(&a, ACCOUNT);
    w.sync_all().await;
    assert!(!w.sees(DAN, &p).await, "a removeWriter doesn't lift it");
    // Its next write brings the repo back whole, without the label.
    w.host.put(&a, ACCOUNT, SPACE_LABEL, &tid(202), &space_label(&q, "spoiler", AT));
    w.u.sync_one(w.u.held_space(&a.to_string()).expect("held").id, true).await.expect("sync");
    assert!(w.sees(DAN, &p).await, "deleting the label brings it back");
    // A direct `!takedown` from the labeler: untimed counts, timed doesn't.
    for (rkey, exp) in [("3mbaaaaaaatd2", Some("2099-01-01T00:00:00Z")), ("3mbaaaaaaatd3", None)] {
        sqlx::query("INSERT INTO private_space_labels (space_id, rkey, uri, val, cts, exp, verified) VALUES ($1, $2, $3, '!takedown', now(), $4::timestamptz, true)")
            .bind(lab.local)
            .bind(rkey)
            .bind(&p)
            .bind(exp)
            .execute(&w.u.pool)
            .await
            .expect("label");
        w.u.rederive_labeled(&[LABELER.to_string()]).await.expect("rederive");
        assert_eq!(w.sees(DAN, &p).await, exp.is_some(), "{exp:?}");
    }
    // Negated (removed from the kept labels): back.
    sqlx::query("DELETE FROM private_space_labels WHERE space_id = $1").bind(lab.local).execute(&w.u.pool).await.expect("neg");
    w.u.rederive_labeled(&[LABELER.to_string()]).await.expect("rederive");
    assert!(w.sees(DAN, &p).await);
    // The authority's own !takedown counts.
    w.host.put(&a, ALICE, SPACE_LABEL, &tid(203), &space_label(&q, "!takedown", AT));
    w.sync_all().await;
    assert!(!w.sees(DAN, &q).await && !w.sees(ALICE, &q).await);
    w.db.drop_db().await;
}

/// Label trust (Umbrae v0.9.0): the labeler account's in-space label shows
/// to members, merged with the labeler's direct copy as one label under its
/// Umbrae id; a member's label in the space is no label; cairn sees every
/// writer's, marked.
#[tokio::test]
async fn in_space_labels_merge_with_the_labelers() {
    let Some(w) = world("umbrae_v090_label_trust").await else { return };
    let lab = with_labeler(&w, true).await;
    let a = w.make(ALICE, OWN);
    w.host.put(&a, ALICE, POST, &tid(100), &post("hello art"));
    let p = a.record(ALICE, POST, &tid(100)).expect("u").to_string();
    w.host.put(&a, ACCOUNT, SPACE_LABEL, &tid(200), &space_label(&p, "spoiler", "2026-11-27T10:00:00Z"));
    w.host.put(&a, BOB, SPACE_LABEL, &tid(201), &space_label(&p, "rude", "2026-11-27T10:00:00Z"));
    // Bob has an account on the host now, so his (empty) space is authorized too.
    assert!(w.u.renew_communities().await.expect("renew") >= 1);
    let vals = |m: &std::collections::HashMap<String, Vec<Value>>| -> Vec<(String, String)> {
        let mut v: Vec<(String, String)> = m.get(&p).map(|l| l.iter().map(|x| (x["src"].as_str().unwrap_or_default().to_string(), x["val"].as_str().unwrap_or_default().to_string())).collect()).unwrap_or_default();
        v.sort();
        v
    };
    let got = w.u.labels_for(DAN, std::slice::from_ref(&p)).await.expect("labels");
    assert_eq!(vals(&got), [(LABELER.to_string(), "spoiler".to_string())], "the account is the labeler; Bob's counts for nothing");
    assert!(vals(&w.u.labels_for(CAROL, std::slice::from_ref(&p)).await.expect("labels")).is_empty(), "not a member");
    // The same label over the direct path: one label.
    sqlx::query("INSERT INTO private_space_labels (space_id, rkey, uri, val, cts, verified) VALUES ($1, '3mbaaaaaaasp2', $2, 'spoiler', '2026-11-27T10:00:00Z', true)")
        .bind(lab.local)
        .bind(&p)
        .execute(&w.u.pool)
        .await
        .expect("direct");
    w.u.labelers().expect("l").set_pull(super::super::labelers::PullState { complete_at: Some(chrono::Utc::now()), ..Default::default() });
    let got = w.u.labels_for(DAN, std::slice::from_ref(&p)).await.expect("labels");
    assert_eq!(vals(&got), [(LABELER.to_string(), "spoiler".to_string())], "both homes merge");
    // cairn gets both writers', marked.
    let duty = w.u.duty_space_labels(&p).await.expect("duty");
    let mut marks: Vec<(String, bool, bool)> = duty.iter().map(|d| (d["writer"].as_str().unwrap_or_default().to_string(), d["isLabelWriter"].as_bool().unwrap_or_default(), d["trusted"].as_bool().unwrap_or_default())).collect();
    marks.sort();
    let mut want = vec![(ACCOUNT.to_string(), true, true), (BOB.to_string(), false, false)];
    want.sort();
    assert_eq!(marks, want);
    w.db.drop_db().await;
}

/// Community lists (Umbrae v0.10.0): a writer's list in their community
/// space, its items and its webp picture reach members through `getLists
/// {community}`, `getList` and `getBlob`; an outsider sees none.
#[tokio::test]
async fn community_lists_reach_members() {
    let Some(w) = world("umbrae_v010_community_lists").await else { return };
    let a = w.make(ALICE, OWN);
    let picture = b"RIFF\x00\x00\x00\x00WEBPVP8 picture".to_vec();
    let pic = umbrae_core::Cid::for_raw(&picture);
    w.host.0.lock().expect("lock").blobs.insert(pic.to_string(), picture.clone());
    w.host.put(&a, ALICE, "tools.umbrae.list", &tid(10), &json!({
        "$type": "tools.umbrae.list", "purpose": "mod", "name": "Spam", "createdAt": AT,
        "avatar": {"$type": "blob", "ref": {"$link": pic.to_string()}, "mimeType": "image/webp", "size": picture.len()},
    }));
    w.host.put(&a, ALICE, "tools.umbrae.listitem", &tid(11), &json!({"$type": "tools.umbrae.listitem", "subject": CAROL, "list": tid(10), "createdAt": AT}));
    assert_eq!(w.u.renew_communities().await.expect("renew"), 1);
    let list = a.record(ALICE, "tools.umbrae.list", &tid(10)).expect("u").to_string();
    let page = w.u.lists(DAN, None, Some("art"), None, 50, None).await.expect("lists");
    assert_eq!(page.items.len(), 1);
    let v = &page.items[0];
    assert_eq!((v["uri"].as_str(), v["purpose"].as_str()), (Some(list.as_str()), Some("mod")));
    assert_eq!(v["community"], json!({"app": OWN, "key": "art"}));
    assert_eq!((v["avatar"]["cid"].as_str(), v["avatar"]["mimeType"].as_str()), (Some(pic.to_string().as_str()), Some("image/webp")));
    let got = w.u.list(DAN, &list, 50, None).await.expect("list").expect("seen");
    assert_eq!(got["items"][0]["subject"], json!(CAROL));
    let blob = w.u.member_blob(DAN, &list, &pic.to_string()).await.expect("blob").expect("the picture");
    assert_eq!(blob.2.as_deref(), Some("image/webp"));
    assert!(w.u.member_blob(CAROL, &list, &pic.to_string()).await.expect("blob").is_none(), "an outsider");
    assert!(w.u.lists(CAROL, None, Some("art"), None, 50, None).await.expect("lists").items.is_empty());
    assert!(w.u.lists(DAN, None, Some("other"), None, 50, None).await.expect("lists").items.is_empty(), "another key");
    w.db.drop_db().await;
}

/// A mention in a community post notifies members only: Carol, outside the
/// community, gets no item and no unread count; made a member, she gets it.
#[tokio::test]
async fn community_mentions_need_membership() {
    let Some(w) = world("umbrae_cv2_mentions").await else { return };
    w.u.mentions_ready.store(true, std::sync::atomic::Ordering::Relaxed);
    let notes = |who: &'static str| {
        let u = Arc::clone(&w.u);
        async move {
            let (page, _) = u.notifications(who, 100, None).await.expect("notifications");
            let unread = u.unread_count(who).await.expect("unread");
            (page.items.iter().map(|n| (n["reason"].as_str().unwrap_or_default().to_string(), n["uri"].as_str().unwrap_or_default().to_string())).collect::<Vec<_>>(), unread)
        }
    };
    assert_eq!(notes(CAROL).await, (Vec::new(), 0), "the first call seeds the seen time");
    let a = w.make(ALICE, OWN);
    // Dated ahead, so it is first seen now however it syncs.
    let facet = json!({"index": {"byteStart": 0, "byteEnd": 1}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": CAROL}]});
    w.host.put(&a, ALICE, POST, &tid(100), &json!({"$type": POST, "text": "@carol", "createdAt": "2099-01-01T00:00:00.000Z", "facets": [facet]}));
    w.u.renew_communities().await.expect("renew");
    w.sync_all().await;
    let p = a.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_mentions WHERE uri = $1 AND mentioned_did = $2").bind(&p).bind(CAROL).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(stored, 1, "stored");
    assert!(w.sees(DAN, &p).await, "a member sees the post");
    assert_eq!(notes(CAROL).await, (Vec::new(), 0), "not a member");
    assert!(w.u.admin_set_member(w.id, CAROL, Role::Reader, "did:plc:operator").await.expect("db"));
    assert_eq!(notes(CAROL).await, (vec![("mention".to_string(), p)], 1), "a member now");
    w.db.drop_db().await;
}

/// `registerSpace`, `registerProfile` and `registerBlocks` answer within
/// `putDelegations`' budget: with a host slower than it, each answers not
/// yet done at the deadline, before the host does, and its work runs on
/// to the host's answer and settles its row.
#[tokio::test]
async fn register_calls_answer_within_the_budget() {
    use std::time::Duration;

    use super::super::delegations::BUDGET;

    let Some(w) = world("umbrae_cv2_register_budget").await else { return };
    let slow = BUDGET + Duration::from_secs(4);
    let u = Arc::clone(&w.u);
    let hook: super::super::fake::ConfirmHook = Arc::new(move |body| {
        let u = Arc::clone(&u);
        Box::pin(async move {
            tokio::time::sleep(slow).await;
            matches!(u.confirm(&body).await, Ok(super::super::notify::Confirmed::Reply(_)))
        })
    });
    let a = w.make(ALICE, OWN);
    let bs = umbrae::space::blocks_space(ALICE).expect("blocks");
    w.host.group(&bs, &umbrae::space::only_me_policy(), &[]);
    let ps = umbrae::space::profile_space(DAN).expect("profile");
    w.host.account(DAN);
    w.host.group(&ps, &umbrae::space::group_policy(None), &[]);
    let (bt, pt) = (w.host.delegation(ALICE, &bs), w.host.delegation(DAN, &ps));
    w.host.0.lock().expect("lock").confirm = Some(hook);
    let started = tokio::time::Instant::now();
    let (space, blocks, profile) = tokio::join!(w.u.register_space(ALICE, "art"), w.u.register_blocks(ALICE, "art", &bt), w.u.register_profile(DAN, "art", &pt));
    let took = started.elapsed();
    assert!(took >= BUDGET && took < slow, "answered at the budget, before the host: {took:?}");
    assert_eq!(space.expect("db"), Err(Refusal::SpaceNotYet));
    assert_eq!(blocks.expect("db"), Err(Refusal::BlocksNotYet));
    assert_eq!(profile.expect("db"), Err(Refusal::ProfileNotYet));
    assert_eq!(Refusal::SpaceNotYet.word(), "SpaceNotFound", "the method's own error name");
    // The work ran on past the answers: each call reaches the host's
    // answer after the deadline, and its row's claim settles.
    let until = tokio::time::Instant::now() + Duration::from_secs(20);
    while w.host.0.lock().expect("lock").authorized.len() < 3 {
        assert!(tokio::time::Instant::now() < until, "the calls never reached the host's answer");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let unsettled = || {
        let pool = w.u.pool.clone();
        let uris = vec![a.to_string(), bs.to_string(), ps.to_string()];
        async move { sqlx::query_scalar::<_, i64>("SELECT count(*) FROM private_spaces WHERE uri = ANY($1) AND in_flight > 0").bind(uris).fetch_one(&pool).await.expect("count") }
    };
    while unsettled().await > 0 {
        assert!(tokio::time::Instant::now() < until, "a claim never settled");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    w.db.drop_db().await;
}

/// The routes space hosts call leave the per-IP global backstop: one host
/// asks `checkAccess` (a GET) for every space it keeps, and sends every
/// `confirmRegistration` and `notifySpaceUpdate` (POSTs), all from one IP.
/// A burst of each past the backstop is answered by its handler; another
/// method from the same IP is refused by the backstop.
#[tokio::test]
async fn space_host_calls_leave_the_ip_backstop() {
    use std::net::SocketAddr;

    use super::super::{readers, routes};
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    use crate::xrpc::handlers::membership::MembershipSettings;

    const BURST: usize = 12;
    let Some(w) = world("umbrae_cv2_host_backstop").await else { return };
    let fetcher = StubFetcher::default();
    fetcher.set_key(ALICE, signing_key(30));
    let (auth, _drainer) = verifier(fetcher, 1000, 64);
    // A backstop of 1 a second, burst 2, by IP; the private class roomy.
    let cfg = crate::config::FileConfig::parse(concat!("[rate_limits.private]\nper_sec = 1000.0\nburst = 10000\n", "[rate_limits.global]\nper_sec = 1.0\nburst = 2\n")).expect("parse");
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::from_config(&cfg.rate_limits),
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
    let fin = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
    let router = crate::xrpc::router::finalize(routes::router(state, true), app, fin);
    routes::set_notify_mounted();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
    let client = reqwest::Client::new();
    let aud = format!("did:web:{AUDIENCE_HOST}");
    let space = w.space(ALICE).to_string();
    let own = client_id("prism.example");
    // `checkAccess` by GET, past the backstop's burst: each answered.
    for n in 0..BURST {
        let token = mint(&signing_key(30), ALICE, &aud, Some(super::super::community_routes::CHECK_ACCESS));
        let r = client
            .get(format!("http://{addr}{}", super::super::community_routes::CHECK_ACCESS_PATH))
            .query(&[("space", space.as_str()), ("clientId", own.as_str())])
            .header("authorization", format!("Bearer {token}"))
            .send()
            .await
            .expect("request");
        let status = r.status().as_u16();
        let v = r.json::<Value>().await.unwrap_or(Value::Null);
        assert_eq!((status, v["read"].as_bool()), (200, Some(true)), "check {n}: {v}");
    }
    // The notify routes by POST: each answered by its handler.
    for n in 0..BURST {
        let r = client.post(format!("http://{addr}{}", routes::CONFIRM_PATH)).header("content-type", "application/json").body(b"{}".to_vec()).send().await.expect("request");
        let status = r.status().as_u16();
        let v = r.json::<Value>().await.unwrap_or(Value::Null);
        assert_eq!((status, v["error"].as_str()), (400, Some("InvalidRequest")), "confirm {n}: {v}");
        let r = client.post(format!("http://{addr}{}", routes::NOTIFY_PATH)).header("content-type", "application/json").body(b"{}".to_vec()).send().await.expect("request");
        assert_eq!(r.status().as_u16(), 200, "notify {n}");
    }
    // Any other call from the same IP meets the backstop.
    let mut limited = 0;
    for _ in 0..BURST {
        let r = client.get(format!("http://{addr}/xrpc/{}", routes::GET_SPACES)).send().await.expect("request");
        if r.status().as_u16() == 429 {
            limited += 1;
        }
    }
    assert!(limited > 0, "the backstop is live for other methods");
    w.db.drop_db().await;
}
