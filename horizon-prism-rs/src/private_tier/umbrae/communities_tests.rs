//! Umbrae communities (umbrae-communities design): the managing app's
//! answers, membership, and serving a community from its member table.

use std::sync::Arc;

use umbrae::space::{community_space, managed_policy};
use umbrae_core::uri::SpaceRef;

use super::super::communities::Answer;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::membership::Refusal;
use super::super::{Kind, Umbrae};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const COMM: &str = "did:plc:umbraecommunityccccccccc";
const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const OWN: &str = "did:web:prism.example#umbrae_app";
const POST: &str = "tools.umbrae.post";

struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    c: SpaceRef,
    cid: i64,
}

impl World {
    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.cid, false).await.expect("sync"), Synced::Done);
    }

    fn access(&self, repo: &str) -> futures::future::BoxFuture<'_, Answer> {
        let repo = repo.to_string();
        Box::pin(async move { self.u.check_access(&self.c, Some(&repo)).await.0 })
    }

    async fn sees(&self, viewer: &str, uri: &str) -> bool {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().is_some_and(|a| !a.is_empty())
    }
}

/// A community managed here (join by request), its space synced on the
/// community account's own delegation; communities and everyone spaces on.
async fn world(name: &str, own: &str) -> Option<World> {
    let (db, host, u, _) = setup(name).await?;
    let live = crate::admin::settings::LiveSettings::default();
    live.update(|v| {
        v.umbrae_communities_enabled = true;
        v.umbrae_communities_everyone = true;
    });
    let _ = u.live.set(live);
    let c = community_space(COMM).expect("space");
    host.account(COMM);
    host.group(&c, &managed_policy(own), &[]);
    sqlx::query("INSERT INTO private_umbrae_communities (did, space_uri, join_mode, state) VALUES ($1, $2, 'request', 'live')").bind(COMM).bind(c.to_string()).execute(&u.pool).await.expect("row");
    u.load_communities().await.expect("load");
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, COMM]).await;
    let (_, cid) = delegate(&host, &u, COMM, &c).await;
    let w = World { db, host, u, c, cid: cid.expect("id") };
    w.sync().await;
    Some(w)
}

/// Joining by request, a moderator's decision, an invitation, a removal:
/// each moves the access answer at once, and serving follows it, earlier
/// posts included; a removal is queued for `removeWriter`.
#[tokio::test]
async fn membership_moves_the_answer_and_serving() {
    let Some(w) = world("umbrae_communities_membership", OWN).await else { return };
    let held = w.u.held(w.cid).expect("held");
    assert_eq!(held.kind, Kind::Community);
    // The community account reads and writes; nobody else yet.
    assert_eq!(w.access(COMM).await, Answer::FULL);
    assert_eq!(w.access(ALICE).await, Answer::NONE);
    assert_eq!(w.u.check_access(&w.c, None).await.0, Answer::NONE, "no repo");
    // Alice asks; a request is no access.
    assert_eq!(w.u.join(ALICE, COMM).await.expect("db"), Ok("requested"));
    assert_eq!(w.access(ALICE).await, Answer::NONE);
    assert_eq!(w.u.decide(BOB, COMM, ALICE, true).await.expect("db"), Err(Refusal::NotAllowed), "Bob moderates nothing");
    assert_eq!(w.u.decide(COMM, COMM, ALICE, true).await.expect("db"), Ok("member"));
    assert_eq!(w.access(ALICE).await, Answer::FULL);
    assert_eq!(w.u.decide(COMM, COMM, ALICE, true).await.expect("db"), Err(Refusal::NoRequest));
    // Bob is invited and joins.
    assert_eq!(w.u.invite(COMM, COMM, BOB).await.expect("db"), Ok("invited"));
    assert_eq!(w.u.join(BOB, COMM).await.expect("db"), Ok("member"));
    // Alice posts; Bob sees it, Carol (no member) doesn't.
    w.host.put(&w.c, ALICE, POST, &tid(100), &post("hello community"));
    w.sync().await;
    let p = w.c.record(ALICE, POST, &tid(100)).expect("u").to_string();
    assert!(w.sees(BOB, &p).await && !w.sees(CAROL, &p).await);
    // Alice is removed: her access goes at once, and her post with it.
    assert_eq!(w.u.remove(COMM, COMM, ALICE).await.expect("db"), Ok(()));
    assert_eq!(w.access(ALICE).await, Answer::NONE);
    assert!(!w.sees(BOB, &p).await, "a removed member's posts drop out before any sync");
    let queued: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_community_removals WHERE did = $1").bind(ALICE).fetch_one(&w.u.pool).await.expect("count");
    assert_eq!(queued, 1);
    // A removed account can't rejoin until invited again.
    assert_eq!(w.u.join(ALICE, COMM).await.expect("db"), Err(Refusal::Removed));
    assert_eq!(w.u.remove(COMM, COMM, COMM).await.expect("db"), Err(Refusal::NotAllowed), "not the community account");
    assert_eq!(w.u.invite(COMM, COMM, ALICE).await.expect("db"), Ok("invited"));
    assert_eq!(w.u.join(ALICE, COMM).await.expect("db"), Ok("member"));
    assert_eq!(w.access(ALICE).await, Answer::FULL);
    // Leaving deletes the row and queues the removal.
    assert_eq!(w.u.leave(BOB, COMM).await.expect("db"), Ok(()));
    assert_eq!(w.access(BOB).await, Answer::NONE);
    // listMembers: moderators only, newest first.
    assert_eq!(w.u.list_members(ALICE, COMM, None, 50, None).await.expect("db").err(), Some(Refusal::NotAllowed));
    let list = w.u.list_members(COMM, COMM, Some("member"), 50, None).await.expect("db").expect("list");
    let dids: Vec<&str> = list["members"].as_array().expect("members").iter().filter_map(|m| m["did"].as_str()).collect();
    assert_eq!(dids, [ALICE]);
    // getCommunity: the viewer's state, the join mode, this Prism's ref.
    let got = w.u.get_community(ALICE, COMM).await.expect("db").expect("community");
    assert_eq!((got["viewer"]["state"].as_str(), got["joinMode"].as_str(), got["managingApp"].as_str()), (Some("member"), Some("request"), Some(OWN)));
    assert_eq!(w.u.get_community(ALICE, DAVE).await.expect("db").err(), Some(Refusal::CommunityNotFound));
    // getCommunities lists it, managed here, with Alice's role.
    let list = w.u.communities_view(ALICE).await.expect("view");
    assert_eq!(list["communities"][0]["did"], COMM);
    assert_eq!((list["communities"][0]["managedHere"].as_bool(), list["communities"][0]["role"].as_str()), (Some(true), Some("member")));
    assert!(w.u.communities_view(CAROL).await.expect("view")["communities"].as_array().expect("a").is_empty());
    w.db.drop_db().await;
}

/// Join modes: open makes a member, invite-only refuses without an
/// invitation; getFeed leaves communities out unless asked; with the
/// switch off nothing of a community is served.
#[tokio::test]
async fn join_modes_feed_and_the_switch() {
    let Some(w) = world("umbrae_communities_modes", OWN).await else { return };
    sqlx::query("UPDATE private_umbrae_communities SET join_mode = 'invite'").execute(&w.u.pool).await.expect("mode");
    assert_eq!(w.u.join(ALICE, COMM).await.expect("db"), Err(Refusal::JoinClosed));
    sqlx::query("UPDATE private_umbrae_communities SET join_mode = 'open'").execute(&w.u.pool).await.expect("mode");
    assert_eq!(w.u.join(ALICE, COMM).await.expect("db"), Ok("member"));
    assert_eq!(w.u.join(BOB, COMM).await.expect("db"), Ok("member"));
    w.host.put(&w.c, ALICE, POST, &tid(100), &post("in the community"));
    w.sync().await;
    let p = w.c.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let uris = |page: super::super::serve::Page<super::super::cursor::Keyset>| page.items.iter().filter_map(|i| i["post"]["uri"].as_str().map(str::to_string)).collect::<Vec<_>>();
    assert!(!uris(w.u.feed_with(BOB, None, false, 50, None).await.expect("feed")).contains(&p), "left out by default");
    assert!(uris(w.u.feed_with(BOB, None, true, 50, None).await.expect("feed")).contains(&p));
    assert!(uris(w.u.feed_with(BOB, Some(&w.c.to_string()), false, 50, None).await.expect("feed")).contains(&p), "asked by space");
    // getSpaces never lists a community's members.
    let spaces = w.u.spaces_view(BOB).await.expect("spaces");
    let listed = spaces["spaces"].as_array().expect("spaces").iter().find(|s| s["uri"] == w.c.to_string().as_str()).cloned().expect("listed");
    assert_eq!((listed["kind"].as_str(), listed["members"].as_array().map(Vec::len)), (Some("community"), Some(0)));
    // Off: not served.
    w.u.live.get().expect("live").update(|v| v.umbrae_communities_enabled = false);
    assert!(!w.sees(BOB, &p).await);
    w.db.drop_db().await;
}

/// A held community whose policy names another app is not this Prism's:
/// no access answer, whatever its member table says.
#[tokio::test]
async fn another_apps_space_answers_nothing() {
    let Some(w) = world("umbrae_communities_other_app", "did:web:other.example#umbrae_app").await else { return };
    sqlx::query("INSERT INTO private_umbrae_community_members (community_id, did, state) SELECT id, $1, 'member' FROM private_umbrae_communities").bind(ALICE).execute(&w.u.pool).await.expect("member");
    w.u.load_communities().await.expect("load");
    assert_eq!(w.access(ALICE).await, Answer::NONE);
    assert_eq!(w.u.check_access(&w.c, Some(ALICE)).await.1, "other_app");
    w.db.drop_db().await;
}

/// A feed: its current authors' first posts that name it, newest first;
/// a reply's `feeds` is ignored; the post views carry the feeds they show
/// in; an author taken off the list leaves the feed without a re-sync of
/// the posts.
#[tokio::test]
async fn feeds_follow_their_current_authors() {
    let Some(w) = world("umbrae_communities_feeds", OWN).await else { return };
    sqlx::query("UPDATE private_umbrae_communities SET join_mode = 'open'").execute(&w.u.pool).await.expect("mode");
    for who in [ALICE, BOB] {
        assert_eq!(w.u.join(who, COMM).await.expect("db"), Ok("member"));
    }
    const FEED: &str = "tools.umbrae.feed";
    let at = "2026-11-26T10:00:00.000Z";
    let feed = |authors: &[&str]| serde_json::json!({"$type": FEED, "name": "Art", "authors": authors, "createdAt": at});
    let fc = w.host.put(&w.c, BOB, FEED, &tid(10), &feed(&[ALICE]));
    let f = w.c.record(BOB, FEED, &tid(10)).expect("u").to_string();
    let sref = serde_json::json!({"uri": f, "cid": fc.to_string()});
    let pc = w.host.put(&w.c, ALICE, POST, &tid(100), &serde_json::json!({"$type": POST, "text": "to art", "feeds": [sref], "createdAt": at}));
    let p = w.c.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let reply = serde_json::json!({"$type": POST, "text": "a reply", "feeds": [sref], "createdAt": at, "reply": {"root": {"uri": p, "cid": pc.to_string()}, "parent": {"uri": p, "cid": pc.to_string()}}});
    w.host.put(&w.c, ALICE, POST, &tid(101), &reply);
    w.host.put(&w.c, BOB, POST, &tid(102), &serde_json::json!({"$type": POST, "text": "not an author", "feeds": [sref], "createdAt": at}));
    w.sync().await;
    let posts = |page: super::super::serve::Page<super::super::cursor::Keyset>| page.items.iter().filter_map(|i| i["post"]["uri"].as_str().map(str::to_string)).collect::<Vec<_>>();
    assert_eq!(posts(w.u.feed_posts(BOB, &f, 50, None).await.expect("posts")), std::slice::from_ref(&p), "the author's first post only");
    assert!(posts(w.u.feed_posts(CAROL, &f, 50, None).await.expect("posts")).is_empty(), "not a member");
    let view = w.u.posts(BOB, std::slice::from_ref(&p)).await.expect("posts")["posts"][0].clone();
    assert_eq!(view["feeds"], serde_json::json!([{"uri": f, "name": "Art"}]));
    let feeds = w.u.community_feeds(ALICE, None, true, 50, None).await.expect("feeds");
    assert_eq!((feeds.items.len(), feeds.items[0]["authorCount"].as_i64(), feeds.items[0]["viewer"]["author"].as_bool()), (1, Some(1), Some(true)));
    assert!(w.u.community_feeds(BOB, None, true, 50, None).await.expect("feeds").items.is_empty(), "Bob is not an author");
    assert_eq!(w.u.community_feed(BOB, &f).await.expect("feed").expect("seen")["authors"], serde_json::json!([ALICE]));
    // Alice off the author list, Bob on: out of the feed, no re-sync of her post.
    w.host.put(&w.c, BOB, FEED, &tid(10), &feed(&[BOB]));
    w.sync().await;
    // Bob, now its only author, has his own post there; Alice's is gone.
    let bobs = w.c.record(BOB, POST, &tid(102)).expect("u").to_string();
    assert_eq!(posts(w.u.feed_posts(BOB, &f, 50, None).await.expect("posts")), [bobs]);
    let view = w.u.posts(BOB, std::slice::from_ref(&p)).await.expect("posts")["posts"][0].clone();
    assert_eq!(view["feeds"], serde_json::json!([]));
    w.db.drop_db().await;
}

/// A list in a community: listed to its members with its items; a
/// member's subscription from their only-me space is theirs alone, and a
/// subscribed block list blocks its items for them. A member's own profile
/// copy in the community is the one another member sees.
#[tokio::test]
async fn lists_subscriptions_and_profile_copies() {
    let Some(w) = world("umbrae_communities_lists", OWN).await else { return };
    sqlx::query("UPDATE private_umbrae_communities SET join_mode = 'open'").execute(&w.u.pool).await.expect("mode");
    for who in [ALICE, BOB] {
        assert_eq!(w.u.join(who, COMM).await.expect("db"), Ok("member"));
    }
    let at = "2026-11-26T10:00:00.000Z";
    let lc = w.host.put(&w.c, ALICE, "tools.umbrae.list", &tid(20), &serde_json::json!({"$type": "tools.umbrae.list", "name": "Nope", "purpose": "block", "createdAt": at}));
    w.host.put(&w.c, ALICE, "tools.umbrae.listitem", &tid(21), &serde_json::json!({"$type": "tools.umbrae.listitem", "subject": DAVE, "list": tid(20), "createdAt": at}));
    w.host.put(&w.c, ALICE, "tools.umbrae.profile", "self", &serde_json::json!({"$type": "tools.umbrae.profile", "displayName": "Alice here", "createdAt": at}));
    w.sync().await;
    let list = w.c.record(ALICE, "tools.umbrae.list", &tid(20)).expect("u").to_string();
    let lists = w.u.lists(BOB, None, None, 50, None).await.expect("lists");
    assert_eq!(lists.items.len(), 1);
    assert_eq!((lists.items[0]["uri"].as_str(), lists.items[0]["itemCount"].as_i64(), lists.items[0]["audience"]["kind"].as_str()), (Some(list.as_str()), Some(1), Some("community")));
    assert!(w.u.lists(CAROL, None, None, 50, None).await.expect("lists").items.is_empty());
    let got = w.u.list(BOB, &list, 50, None).await.expect("list").expect("seen");
    assert_eq!(got["items"][0]["subject"], DAVE);
    // Bob subscribes from his only-me space.
    let om = umbrae::space::only_me_space(BOB).expect("only-me");
    w.host.group(&om, &umbrae::space::only_me_policy(), &[]);
    w.host.put(&om, BOB, "tools.umbrae.listSubscription", &tid(30), &serde_json::json!({"$type": "tools.umbrae.listSubscription", "list": {"uri": list, "cid": lc.to_string()}, "createdAt": at}));
    let (_, omid) = delegate(&w.host, &w.u, BOB, &om).await;
    assert_eq!(w.u.sync_one(omid.expect("id"), false).await.expect("sync"), Synced::Done);
    let subs = w.u.list_subscriptions(BOB, 50, None).await.expect("subs");
    assert_eq!(subs.items.len(), 1);
    assert_eq!(subs.items[0]["list"]["uri"], list.as_str());
    assert!(w.u.list_subscriptions(ALICE, 50, None).await.expect("subs").items.is_empty());
    let blocked: Vec<(String, String)> = sqlx::query_as("SELECT owner, blocked FROM private_umbrae_blocks").fetch_all(&w.u.pool).await.expect("blocks");
    assert_eq!(blocked, [(BOB.to_string(), DAVE.to_string())], "a subscribed block list blocks its items");
    // Profiles: Alice's community copy, to a member; her own copies list it.
    let views = w.u.profiles(BOB, &[ALICE.to_string()]).await.expect("profiles");
    assert_eq!((views[ALICE]["displayName"].as_str(), views[ALICE]["audience"]["kind"].as_str()), (Some("Alice here"), Some("community")));
    assert!(w.u.profiles(CAROL, &[ALICE.to_string()]).await.expect("profiles").is_empty());
    let copies = w.u.my_profile_copies(ALICE).await.expect("copies");
    assert_eq!(copies["copies"][0]["audience"]["kind"], "community");
    w.db.drop_db().await;
}

async fn sees_profile(u: &Umbrae, viewer: &str) -> bool {
    !u.profiles(viewer, &[ALICE.to_string()]).await.expect("profiles").is_empty()
}

/// Umbrae v0.7.3: the one profile to a community counts while its owner
/// still writes there; to everyone with Umbrae, any Prism member while the
/// everyone switch is on.
#[tokio::test]
async fn the_one_profile_to_a_community_and_everyone() {
    let Some(w) = world("umbrae_v073_community_profile", OWN).await else { return };
    sqlx::query("UPDATE private_umbrae_communities SET join_mode = 'open'").execute(&w.u.pool).await.expect("mode");
    for who in [ALICE, BOB] {
        assert_eq!(w.u.join(who, COMM).await.expect("db"), Ok("member"));
    }
    const PROFILE: &str = "tools.umbrae.profile";
    let at = "2026-11-27T10:00:00.000Z";
    let profile = |aud: serde_json::Value| serde_json::json!({"$type": PROFILE, "displayName": "Alice", "audiences": [aud], "createdAt": at});
    let ps = umbrae::space::profile_space(ALICE).expect("profile space");
    w.host.group(&ps, &umbrae::space::group_policy(None), &[]);
    w.host.put(&ps, ALICE, PROFILE, "self", &profile(serde_json::json!({"$type": format!("{PROFILE}#communityAudience"), "space": w.c.to_string()})));
    let (_, id) = delegate(&w.host, &w.u, ALICE, &ps).await;
    let id = id.expect("id");
    assert_eq!(w.u.sync_one(id, false).await.expect("sync"), Synced::Done);
    assert!(sees_profile(&w.u, BOB).await, "a member");
    assert!(!sees_profile(&w.u, CAROL).await, "not a member");
    // Alice leaves: the community no longer sees it.
    assert_eq!(w.u.leave(ALICE, COMM).await.expect("db"), Ok(()));
    assert!(!sees_profile(&w.u, BOB).await, "the owner left");
    // Everyone with Umbrae.
    w.host.put(&ps, ALICE, PROFILE, "self", &profile(serde_json::json!({"$type": format!("{PROFILE}#everyoneAudience")})));
    assert_eq!(w.u.sync_one(id, false).await.expect("sync"), Synced::Done);
    assert!(sees_profile(&w.u, CAROL).await, "a Prism member");
    w.u.live.get().expect("live").update(|v| v.umbrae_communities_everyone = false);
    assert!(!sees_profile(&w.u, CAROL).await, "the everyone switch is off");
    w.db.drop_db().await;
}
