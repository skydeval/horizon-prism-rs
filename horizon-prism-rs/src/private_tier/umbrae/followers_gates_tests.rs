//! umbrae-sync §32: followers spaces, hidden profiles, hidden
//! follows, gates.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{followers_space, group_policy, only_me_policy, only_me_space};
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;

use super::super::engine::{Synced, V042_RESYNC_KEY};
use super::super::fake::{Host, tid};
use super::super::gates;
use super::super::takedown::{Removal, withhold_author};
use super::super::{Umbrae, readers, routes};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

pub(super) const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const FRAN: &str = "did:plc:umbraefranffffffffffffff";
const GUS: &str = "did:plc:umbraegusggggggggggggggg";
const HAL: &str = "did:plc:umbraehalhhhhhhhhhhhhhhh";
const POST: &str = "tools.umbrae.post";
const LIKE: &str = "tools.umbrae.like";
const REPOST: &str = "tools.umbrae.repost";
const LIST: &str = "tools.umbrae.list";
const LISTITEM: &str = "tools.umbrae.listitem";
const PROFILE: &str = "tools.umbrae.profile";
const FOLLOW: &str = "tools.umbrae.follow";
const THREADGATE: &str = "tools.umbrae.threadgate";
const POSTGATE: &str = "tools.umbrae.postgate";
const BOOKMARK: &str = "tools.umbrae.bookmark";
const AT: &str = "2026-11-14T10:00:00.000Z";

fn later(min: u32) -> String {
    format!("2026-11-14T11:{min:02}:00.000Z")
}

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

fn reply(text: &str, parent: (&str, &Cid), root: (&str, &Cid), when: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": when, "reply": {"root": sref(root.0, root.1), "parent": sref(parent.0, parent.1)}})
}

fn quote(text: &str, target: (&str, &Cid), when: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": when, "embed": {"$type": "app.bsky.embed.record", "record": sref(target.0, target.1)}})
}

fn rule(name: &str) -> Value {
    json!({"$type": format!("{THREADGATE}#{name}")})
}

fn list_rule(rkey: &str) -> Value {
    json!({"$type": format!("{THREADGATE}#listRule"), "list": rkey})
}

fn threadgate(post: &str, allow: Option<Vec<Value>>, hidden: &[&str]) -> Value {
    let mut v = json!({"$type": THREADGATE, "post": post, "createdAt": AT});
    if let Some(a) = allow {
        v["allow"] = Value::Array(a);
    }
    if !hidden.is_empty() {
        v["hiddenReplies"] = json!(hidden);
    }
    v
}

fn postgate(post: &str, detached: &[&str], disable: bool) -> Value {
    let mut v = json!({"$type": POSTGATE, "post": post, "createdAt": AT, "detachedEmbeddingUris": detached});
    if disable {
        v["embeddingRules"] = json!([{"$type": format!("{POSTGATE}#disableRule")}]);
    }
    v
}

fn blob(cid: &Cid, size: usize) -> Value {
    json!({"$type": "blob", "ref": {"$link": cid.to_string()}, "mimeType": "image/png", "size": size})
}

pub(super) fn follow(subject: &str) -> Value {
    json!({"$type": FOLLOW, "subject": subject, "createdAt": AT})
}

/// Alice's group (Bob, Dave, Erin, Fran, Gus and Hal write, Carol reads),
/// her followers space (Bob and Erin), and her only-me space; everyone a
/// ready member.
pub(super) struct World {
    pub(super) db: TestDb,
    pub(super) host: Host,
    pub(super) u: Arc<Umbrae>,
    pub(super) g: SpaceRef,
    pub(super) gid: i64,
    pub(super) f: SpaceRef,
    pub(super) fid: i64,
    pub(super) am: SpaceRef,
    pub(super) amid: i64,
}

impl World {
    pub(super) async fn sync(&self, id: i64) {
        assert_eq!(self.u.sync_one(id, false).await.expect("sync"), Synced::Done);
    }

    async fn sync_all(&self) {
        for id in [self.gid, self.fid, self.amid] {
            self.sync(id).await;
        }
    }

    async fn checked(&self, uri: &str) -> String {
        sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&self.u.pool).await.expect("checked")
    }

    async fn view(&self, viewer: &str, uri: &str) -> Option<Value> {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().and_then(|a| a.first().cloned())
    }

    async fn replies(&self, viewer: &str, uri: &str) -> Vec<String> {
        tops(&self.u.get_replies(viewer, uri, 6).await.expect("replies"))
    }

    async fn thread(&self, viewer: &str, uri: &str) -> Vec<String> {
        let (node, _) = self.u.thread(viewer, uri, 6, 80).await.expect("thread").expect("found");
        tops(node["replies"].as_array().expect("replies"))
    }

    async fn count(&self, viewer: &str, uri: &str) -> usize {
        self.u.reply_counts(viewer, &[uri.to_string()]).await.expect("counts").get(uri).copied().unwrap_or(0)
    }

    /// The post view's `replyCount`, as `getPosts` gives it.
    async fn replied(&self, viewer: &str, uri: &str) -> Option<u64> {
        self.view(viewer, uri).await.expect("seen")["replyCount"].as_u64()
    }

    /// Post URIs and repost URIs of a feed's first page.
    async fn feed(&self, viewer: &str, actor: Option<&str>) -> Vec<String> {
        let page = match actor {
            Some(a) => self.u.author_feed(viewer, a, 100, None).await,
            None => self.u.feed(viewer, None, 100, None).await,
        }
        .expect("feed");
        page.items.iter().map(|i| i["reason"]["uri"].as_str().or(i["post"]["uri"].as_str()).expect("uri").to_string()).collect()
    }

    async fn notes(&self, who: &str) -> Vec<(String, String)> {
        let (page, _) = self.u.notifications(who, 100, None).await.expect("notifications");
        page.items.iter().map(|n| (n["reason"].as_str().expect("reason").to_string(), n["uri"].as_str().expect("uri").to_string())).collect()
    }

    async fn follows(&self, who: &str) -> Vec<String> {
        self.u.follows(who, 100, None).await.expect("follows").items.iter().map(|f| f["subject"].as_str().expect("subject").to_string()).collect()
    }
}

fn tops(nodes: &[Value]) -> Vec<String> {
    nodes.iter().map(|n| n["post"]["uri"].as_str().expect("uri").to_string()).collect()
}

pub(super) async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    let all = [(BOB, true, true), (CAROL, true, false), (DAVE, true, true), (ERIN, true, true), (FRAN, true, true), (GUS, true, true), (HAL, true, true)];
    host.group(&g, &group_policy(None), &all);
    let f = followers_space(ALICE).expect("followers");
    host.group(&f, &group_policy(None), &[(BOB, true, true), (ERIN, true, true)]);
    let am = only_me_space(ALICE).expect("only-me");
    host.group(&am, &only_me_policy(), &[]);
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let (_, fid) = delegate(&host, &u, ALICE, &f).await;
    let (_, amid) = delegate(&host, &u, ALICE, &am).await;
    let (gid, fid, amid) = (gid.expect("group"), fid.expect("followers"), amid.expect("only-me"));
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, ERIN, FRAN, GUS, HAL]).await;
    let w = World { db, host, u, g, gid, f, fid, am, amid };
    w.sync_all().await;
    w.u.backfill_mentions().await.expect("backfill");
    Some(w)
}

/// A followers space is a group: its read members see its posts, replies,
/// likes, reposts and quotes, get its notifications, and lose it when
/// removed; `listKryphocronPosts` reads it; `getSpaces` lists it as a group.
/// Any other non-TID key stays its authority's only, as v0.4.1 held a
/// followers space.
#[tokio::test]
async fn a_followers_space_is_a_group() {
    let Some(w) = world("umbrae_followers_gates_followers").await else { return };
    let f = &w.f;
    let pc = w.host.put(f, ALICE, POST, &tid(100), &post("for followers"));
    let p = f.record(ALICE, POST, &tid(100)).expect("u").to_string();
    w.host.put(f, BOB, POST, &tid(101), &reply("bob replies", (&p, &pc), (&p, &pc), &later(1)));
    w.host.put(f, BOB, LIKE, &tid(102), &json!({"$type": LIKE, "subject": sref(&p, &pc), "createdAt": later(2)}));
    w.host.put(f, BOB, REPOST, &tid(103), &json!({"$type": REPOST, "subject": sref(&p, &pc), "createdAt": later(3)}));
    w.host.put(f, BOB, POST, &tid(104), &quote("bob quotes", (&p, &pc), &later(4)));
    w.sync(w.fid).await;
    let at = |repo: &str, c: &str, n: u64| f.record(repo, c, &tid(n)).expect("u").to_string();
    let policy_ok: bool = sqlx::query_scalar("SELECT policy_ok FROM private_spaces WHERE id = $1").bind(w.fid).fetch_one(&w.u.pool).await.expect("policy");
    assert!(policy_ok);
    for viewer in [ALICE, BOB, ERIN] {
        let v = w.view(viewer, &p).await.expect("a follower sees it");
        assert_eq!((v["likeCount"].as_i64(), v["repostCount"].as_i64(), v["quoteCount"].as_i64()), (Some(1), Some(1), Some(1)), "{viewer}");
    }
    for viewer in [CAROL, DAVE] {
        assert!(w.view(viewer, &p).await.is_none(), "{viewer} is not a follower");
        assert!(w.feed(viewer, None).await.iter().all(|u| !u.contains("/followers/")));
    }
    assert_eq!(w.replies(ERIN, &p).await, vec![at(BOB, POST, 101)]);
    assert_eq!(w.count(ERIN, &p).await, 1);
    assert!(w.feed(ERIN, None).await.contains(&at(BOB, REPOST, 103)));
    let alice = w.notes(ALICE).await;
    for (reason, uri) in [("reply", at(BOB, POST, 101)), ("like", at(BOB, LIKE, 102)), ("repost", at(BOB, REPOST, 103)), ("quote", at(BOB, POST, 104))] {
        assert!(alice.contains(&(reason.to_string(), uri.clone())), "{reason} {alice:?}");
    }
    let spaces = w.u.spaces_view(BOB).await.expect("spaces");
    let listed = spaces["spaces"].as_array().expect("spaces").iter().find(|s| s["uri"] == f.to_string().as_str()).cloned().expect("listed");
    assert_eq!(listed["kind"], "group");
    let held = w.u.list_hidden(crate::private_tier::umbrae::duty::ListBy::Author(ALICE), ("infinity", ""), 50).await.expect("list");
    assert!(held.iter().any(|i| i.1 == p), "listKryphocronPosts reads it");
    // A follower removed loses it.
    w.host.delete(f, ALICE, MEMBER_RECORD, &did_to_record_key(ERIN));
    w.sync(w.fid).await;
    assert!(w.view(ERIN, &p).await.is_none() && w.view(BOB, &p).await.is_some());
    // Another non-TID key: the authority's only.
    let odd = SpaceRef::new(ALICE, umbrae::SPACE_TYPE, "friends").expect("space");
    w.host.group(&odd, &group_policy(None), &[(BOB, true, true)]);
    w.host.put(&odd, ALICE, POST, &tid(100), &post("odd"));
    let (_, oid) = delegate(&w.host, &w.u, ALICE, &odd).await;
    w.sync(oid.expect("id")).await;
    let op = odd.record(ALICE, POST, &tid(100)).expect("u").to_string();
    assert!(w.view(ALICE, &op).await.is_some() && w.view(BOB, &op).await.is_none());
    w.db.drop_db().await;
}

/// Each new record is held only where Umbrae places it; anywhere else it is
/// `invalid`. Gate rows come from valid gates, and closed ones from the
/// rest.
#[tokio::test]
async fn new_records_are_held_only_in_place() {
    let Some(w) = world("umbrae_followers_gates_placement").await else { return };
    let (g, f, am) = (&w.g, &w.f, &w.am);
    let profile = json!({"$type": PROFILE, "displayName": "Alice", "createdAt": AT});
    w.host.put(f, ALICE, PROFILE, "self", &profile);
    w.host.put(g, ALICE, PROFILE, "self", &profile);
    w.host.put(am, ALICE, PROFILE, "self", &profile);
    w.host.put(f, BOB, PROFILE, "self", &profile);
    w.host.put(f, ALICE, PROFILE, &tid(5), &profile);
    w.host.put(am, ALICE, FOLLOW, &tid(6), &follow(BOB));
    w.host.put(g, ALICE, FOLLOW, &tid(7), &follow(BOB));
    w.host.put(am, BOB, FOLLOW, &tid(8), &follow(DAVE));
    let p = g.record(BOB, POST, &tid(20)).expect("u").to_string();
    w.host.put(g, BOB, POST, &tid(20), &post("gated"));
    w.host.put(g, BOB, THREADGATE, &tid(20), &threadgate(&p, Some(vec![]), &[]));
    w.host.put(g, BOB, POSTGATE, &tid(20), &postgate(&p, &[], true));
    w.host.put(g, BOB, THREADGATE, &tid(21), &threadgate(&p, None, &[]));
    w.host.put(g, ERIN, THREADGATE, &tid(20), &threadgate(&p, None, &[]));
    let elsewhere = f.record(BOB, POST, &tid(22)).expect("u").to_string();
    w.host.put(g, BOB, THREADGATE, &tid(22), &threadgate(&elsewhere, None, &[]));
    let mine = am.record(ALICE, POST, &tid(23)).expect("u").to_string();
    w.host.put(am, ALICE, POST, &tid(23), &post("mine"));
    w.host.put(am, ALICE, THREADGATE, &tid(23), &threadgate(&mine, None, &[]));
    w.sync_all().await;
    let at = |s: &SpaceRef, repo: &str, c: &str, k: &str| s.record(repo, c, k).expect("u").to_string();
    assert_eq!(w.checked(&at(f, ALICE, PROFILE, "self")).await, "profile");
    // Umbrae v0.7.0: one copy per audience, a group's included.
    assert_eq!(w.checked(&at(g, ALICE, PROFILE, "self")).await, "profile");
    for (uri, why) in [
        (at(am, ALICE, PROFILE, "self"), "a profile in only-me"),
        (at(f, BOB, PROFILE, "self"), "someone else's profile"),
        (at(f, ALICE, PROFILE, &tid(5)), "not at self"),
        (at(g, ALICE, FOLLOW, &tid(7)), "a follow in a group"),
        (at(am, BOB, FOLLOW, &tid(8)), "a follow in someone else's only-me"),
        (at(g, BOB, THREADGATE, &tid(21)), "a gate at another key"),
        (at(g, ERIN, THREADGATE, &tid(20)), "a gate by another author"),
        (at(g, BOB, THREADGATE, &tid(22)), "a gate for a post in another space"),
        (at(am, ALICE, THREADGATE, &tid(23)), "a gate in only-me"),
    ] {
        assert_eq!(w.checked(&uri).await, "invalid", "{why}");
    }
    let follow_row: (String, Option<String>) =
        sqlx::query_as("SELECT checked, reply_parent FROM private_space_records WHERE uri = $1").bind(at(am, ALICE, FOLLOW, &tid(6))).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(follow_row, ("follow".to_string(), Some(BOB.to_string())));
    assert_eq!(w.checked(&at(g, BOB, THREADGATE, &tid(20))).await, "threadgate");
    assert_eq!(w.checked(&at(g, BOB, POSTGATE, &tid(20))).await, "postgate");
    // The gate rows: the valid gate's own, and closed ones for the posts the
    // misplaced gates sit at.
    let rows: Vec<(String, bool)> = sqlx::query_as("SELECT post_uri, has_allow FROM private_umbrae_threadgates ORDER BY post_uri").fetch_all(&w.u.pool).await.expect("gates");
    assert!(rows.contains(&(p.clone(), true)));
    assert!(rows.contains(&(at(g, BOB, POST, &tid(21)), true)), "a malformed gate closes its post: {rows:?}");
    assert!(rows.contains(&(at(g, ERIN, POST, &tid(20)), true)));
    let pg: Vec<(String, bool)> = sqlx::query_as("SELECT post_uri, disabled FROM private_umbrae_postgates").fetch_all(&w.u.pool).await.expect("postgates");
    assert_eq!(pg, vec![(p.clone(), true)]);
    // Gates and follows are never withheld; a profile is, with its author.
    assert!(withhold_author(&w.u.pool, Removal::for_lane(), BOB).await.expect("withhold") >= 1);
    assert_eq!(w.checked(&at(g, BOB, THREADGATE, &tid(20))).await, "threadgate");
    assert!(withhold_author(&w.u.pool, Removal::for_lane(), ALICE).await.expect("withhold") >= 1);
    assert_eq!(w.checked(&at(f, ALICE, PROFILE, "self")).await, "withheld");
    assert_eq!(w.checked(&at(am, ALICE, FOLLOW, &tid(6))).await, "follow");
    w.db.drop_db().await;
}

/// Alice's hidden profile, with an avatar and a banner.
fn alice_profile(avatar: &Cid, banner: &Cid) -> Value {
    json!({
        "$type": PROFILE,
        "displayName": "Alice Hidden",
        "description": "for followers",
        "pronouns": "she/her",
        "website": "https://alice.example",
        "avatar": blob(avatar, 12),
        "banner": blob(banner, 12),
        "createdAt": AT,
    })
}

/// `getProfiles`: a follower and the owner see it; a non-follower, an
/// actor with no followers space, a block, an inactive author, a stale
/// space, a missing profile and an author takedown all leave the actor out
/// alike. On followers-space posts, the owner's `author` carries the
/// hidden name and avatar for whoever sees the post.
#[tokio::test]
async fn hidden_profiles() {
    let Some(w) = world("umbrae_followers_gates_profiles").await else { return };
    let (avatar, banner) = (Cid::for_raw(b"avatar bytes"), Cid::for_raw(b"banner bytes"));
    w.host.put(&w.f, ALICE, PROFILE, "self", &alice_profile(&avatar, &banner));
    let fpc = w.host.put(&w.f, ALICE, POST, &tid(100), &post("by alice"));
    let fp = w.f.record(ALICE, POST, &tid(100)).expect("u").to_string();
    w.host.put(&w.f, BOB, POST, &tid(101), &post("by bob"));
    w.host.put(&w.g, ALICE, POST, &tid(102), &post("in the group"));
    let gp = w.g.record(ALICE, POST, &tid(102)).expect("u").to_string();
    // Bob quotes Alice's followers post in the followers space.
    w.host.put(&w.f, BOB, POST, &tid(103), &quote("bob quotes", (&fp, &fpc), &later(1)));
    w.sync_all().await;
    let one = |a: &str| vec![a.to_string()];
    let got = w.u.profiles(BOB, &one(ALICE)).await.expect("profiles");
    let view = got.get(ALICE).expect("a follower sees it");
    for (k, v) in [("did", ALICE), ("displayName", "Alice Hidden"), ("description", "for followers"), ("pronouns", "she/her"), ("website", "https://alice.example"), ("createdAt", AT)] {
        assert_eq!(view[k], v, "{k}");
    }
    assert_eq!((view["avatar"].as_str(), view["banner"].as_str()), (Some(avatar.to_string().as_str()), Some(banner.to_string().as_str())), "bare CIDs");
    assert!(view["indexedAt"].is_string() && view["handle"].is_string());
    assert!(view.get("uri").is_none() && view.get("space").is_none(), "no hidden URI: {view}");
    assert!(w.u.profiles(ALICE, &one(ALICE)).await.expect("profiles").contains_key(ALICE), "the owner");
    // The author of her followers-space posts, for those who see them.
    let v = w.view(BOB, &fp).await.expect("fp");
    assert_eq!((v["author"]["displayName"].as_str(), v["author"]["avatar"].as_str()), (Some("Alice Hidden"), Some(avatar.to_string().as_str())));
    let bobs = w.view(ERIN, &w.f.record(BOB, POST, &tid(101)).expect("u").to_string()).await.expect("bob's");
    assert!(bobs["author"].get("displayName").is_none(), "not a follower's own post");
    let q = w.view(ERIN, &w.f.record(BOB, POST, &tid(103)).expect("u").to_string()).await.expect("quote");
    assert_eq!(q["embed"]["record"]["author"]["displayName"], "Alice Hidden", "in a quote embed too");
    assert!(w.view(BOB, &gp).await.expect("group post")["author"].get("displayName").is_none(), "not in another group");
    // Every "no" is the same empty answer.
    let none = |viewer: &'static str, actor: &'static str| {
        let u = Arc::clone(&w.u);
        async move { u.profiles(viewer, &[actor.to_string()]).await.expect("profiles").is_empty() }
    };
    assert!(none(DAVE, ALICE).await, "a non-follower");
    assert!(none(BOB, ERIN).await, "no followers space");
    assert!(none(BOB, "did:plc:umbraenobodynnnnnnnnnnnn").await, "unknown");
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaaa23").await;
    assert!(none(BOB, ALICE).await, "blocked");
    sqlx::query("DELETE FROM blocks").execute(&w.u.pool).await.expect("unblock");
    sqlx::query("UPDATE private_space_writers SET status = 'deactivated' WHERE did = $1").bind(ALICE).execute(&w.u.pool).await.expect("status");
    assert!(none(BOB, ALICE).await, "an inactive author");
    sqlx::query("UPDATE private_space_writers SET status = 'active', checked_at = now() WHERE did = $1").bind(ALICE).execute(&w.u.pool).await.expect("status");
    sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '2 days' WHERE id = $1").bind(w.fid).execute(&w.u.pool).await.expect("stale");
    w.u.load().await.expect("load");
    assert!(none(BOB, ALICE).await, "a stale space");
    w.sync(w.fid).await;
    assert!(!none(BOB, ALICE).await, "fresh again");
    // An author takedown withholds the profile.
    withhold_author(&w.u.pool, Removal::for_lane(), ALICE).await.expect("withhold");
    assert!(none(BOB, ALICE).await, "taken down");
    w.host.delete(&w.f, ALICE, PROFILE, "self");
    w.sync(w.fid).await;
    w.sync(w.fid).await;
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records WHERE collection = $1").bind(PROFILE).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0);
    assert!(none(ALICE, ALICE).await, "no profile");
    w.db.drop_db().await;
}

/// `getFollows`: the owner's own hidden follows only, newest first by
/// key, the newest record of each subject, paged without repeats; nothing
/// from a group or for someone without
/// a held only-me space; a follow of a deleted account is not held or is
/// left out; a stale only-me space serves none; a follow URI over 1024
/// bytes is `invalid`.
#[tokio::test]
async fn hidden_follows() {
    let Some(w) = world("umbrae_followers_gates_follows").await else { return };
    let gone = "did:plc:umbraegoneggggggggggggg";
    sqlx::query("INSERT INTO private_space_gone (did) VALUES ($1)").bind(gone).execute(&w.u.pool).await.expect("gone");
    for (n, s) in [(1, BOB), (2, DAVE), (3, DAVE), (4, ERIN), (5, gone)] {
        w.host.put(&w.am, ALICE, FOLLOW, &tid(n), &follow(s));
    }
    w.host.put(&w.g, ALICE, FOLLOW, &tid(9), &follow(HAL));
    w.sync_all().await;
    assert_eq!(w.checked(&w.am.record(ALICE, FOLLOW, &tid(5)).expect("u").to_string()).await, "invalid", "a deleted account's follow is not held");
    assert_eq!(w.follows(ALICE).await, vec![ERIN, DAVE, BOB], "newest first, the newest of each subject");
    let first = w.u.follows(ALICE, 2, None).await.expect("page");
    assert_eq!(first.items.len(), 2);
    assert_eq!(first.items[0]["uri"], w.am.record(ALICE, FOLLOW, &tid(4)).expect("u").to_string().as_str());
    assert_eq!(first.items[0]["createdAt"], AT);
    assert_eq!(first.items[1]["uri"], w.am.record(ALICE, FOLLOW, &tid(3)).expect("u").to_string().as_str(), "Dave's newest");
    let next = first.next.clone().expect("next");
    let second = w.u.follows(ALICE, 2, Some(next.clone())).await.expect("page");
    let subjects: Vec<&str> = second.items.iter().filter_map(|f| f["subject"].as_str()).collect();
    assert_eq!(subjects, vec![BOB], "Dave's older follow is not repeated");
    assert!(second.next.is_none(), "a short page has no cursor");
    let last = w.u.follows(ALICE, 2, Some(tid(1))).await.expect("page");
    assert!(last.items.is_empty() && last.next.is_none(), "no cursor on an empty answer");
    // The cursor is sealed to the method, the caller and the scope.
    let sealed = w.u.seal_cursor(routes::GET_FOLLOWS, ALICE, "", &next).expect("sealed");
    assert_eq!(w.u.open_cursor(routes::GET_FOLLOWS, ALICE, "", &sealed), Ok(next.clone()));
    assert!(w.u.open_cursor(routes::GET_FOLLOWS, BOB, "", &sealed).is_err() && w.u.open_cursor(routes::GET_BOOKMARKS, ALICE, "", &sealed).is_err());
    // Nobody else's, and not from a group.
    assert!(w.follows(BOB).await.is_empty() && w.follows(HAL).await.is_empty());
    // An account purged after its follow was held is left out.
    w.u.purge_account(ERIN).await.expect("purge");
    assert_eq!(w.follows(ALICE).await, vec![DAVE, BOB]);
    let still: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records WHERE checked = 'follow' AND reply_parent = $1").bind(ERIN).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(still, 1, "other owners' follows stay under their own lock");
    // Unfollowing drops it.
    w.host.delete(&w.am, ALICE, FOLLOW, &tid(1));
    w.sync(w.amid).await;
    assert_eq!(w.follows(ALICE).await, vec![DAVE]);
    // Dave's newest follow removed: his older one stands in, once.
    w.host.delete(&w.am, ALICE, FOLLOW, &tid(3));
    w.sync(w.amid).await;
    let only = w.u.follows(ALICE, 100, None).await.expect("follows");
    assert_eq!(only.items.len(), 1);
    assert_eq!(only.items[0]["uri"], w.am.record(ALICE, FOLLOW, &tid(2)).expect("u").to_string().as_str());
    // A stale only-me space serves none.
    sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '2 days' WHERE id = $1").bind(w.amid).execute(&w.u.pool).await.expect("stale");
    w.u.load().await.expect("load");
    assert!(w.follows(ALICE).await.is_empty());
    // A follow URI over 1024 bytes is held invalid.
    let fixed = format!("at:space//tools.umbrae.space/self//{FOLLOW}/{}", tid(1)).len();
    let auth = format!("did:web:{}", "a".repeat((1026 - fixed) / 2 - "did:web:".len()));
    let long = only_me_space(&auth).expect("space");
    w.host.account(&auth);
    w.host.group(&long, &only_me_policy(), &[]);
    w.host.put(&long, &auth, FOLLOW, &tid(1), &follow(BOB));
    let lf = long.record(&auth, FOLLOW, &tid(1)).expect("u").to_string();
    assert!(lf.len() > 1024, "{}", lf.len());
    let (_, id) = delegate(&w.host, &w.u, &auth, &long).await;
    people(&w.u.pool, &[auth.as_str()]).await;
    w.u.sync_one(id.expect("id"), false).await.expect("sync");
    assert_eq!(w.checked(&lf).await, "invalid");
    w.db.drop_db().await;
}

/// An only-me space as the spaces host keeps it: its personal policy set
/// at createSpace, no policy record synced. Its owner still gets their
/// hidden follows and Following subjects; a member record in it admits
/// nobody else.
#[tokio::test]
async fn only_me_without_a_policy_record() {
    let Some(w) = world("umbrae_followers_gates_unpublished").await else { return };
    let bm = only_me_space(BOB).expect("only-me");
    w.host.put(&bm, BOB, FOLLOW, &tid(1), &follow(CAROL));
    w.host.put(&bm, BOB, FOLLOW, &tid(2), &follow(CAROL));
    w.host.put(&bm, BOB, MEMBER_RECORD, &did_to_record_key(CAROL), &json!({"$type": MEMBER_RECORD, "read": true, "write": false}));
    let (_, id) = delegate(&w.host, &w.u, BOB, &bm).await;
    let id = id.expect("only-me");
    w.sync(id).await;
    let policies: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records WHERE space_id = $1 AND collection = 'com.atproto.space.policy'").bind(id).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(policies, 0, "no policy record held");
    assert_eq!(w.follows(BOB).await, vec![CAROL], "the owner's own follows, the newest of each subject");
    assert_eq!(w.u.hidden_follow_subjects(BOB).await.expect("subjects"), vec![CAROL.to_string()]);
    // A restart derives it the same.
    w.u.load().await.expect("load");
    assert_eq!(w.follows(BOB).await, vec![CAROL]);
    // Nobody else reads it, member record or not.
    let vis = w.u.visible(CAROL, Some(&bm.to_string()), Some(BOB)).await.expect("visible");
    assert!(vis.spaces.is_empty() && !vis.allows(id, BOB));
    assert!(w.follows(CAROL).await.is_empty());
    let held = w.u.held_space(&bm.to_string()).expect("held");
    assert!(held.state.members.get(CAROL).is_none(), "a personal space has no members");
    w.db.drop_db().await;
}

/// Umbrae v0.10.9 reads an only-me or block space with no policy record
/// as personal and drops its member records; Prism's guard in
/// `derive_state` gives the same.
#[test]
fn personal_by_key_matches_the_library() {
    use std::collections::BTreeMap;
    use umbrae::SpaceState;
    use umbrae_core::drisl::Value as D;
    use super::super::Kind;
    use super::super::engine::derive_state;
    let member: BTreeMap<String, D> = BTreeMap::from([("read".to_string(), D::Bool(true)), ("write".to_string(), D::Bool(false))]);
    let records = vec![(MEMBER_RECORD.to_string(), did_to_record_key(CAROL), member)];
    for (space, kind) in [(only_me_space(BOB).expect("only-me"), Kind::OnlyMe), (umbrae::space::blocks_space(BOB).expect("blocks"), Kind::Blocks)] {
        let lib = SpaceState::from_authority_records(space.clone(), records.iter().map(|(c, k, m)| (c.as_str(), k.as_str(), m)));
        assert_eq!(lib.policy, Some(only_me_policy()), "the library reads it personal");
        assert!(lib.members.is_empty(), "the library drops its members");
        let (ours, ok) = derive_state(&space, kind, "did:web:prism.example#umbrae_app", &records);
        assert_eq!(ours.policy, lib.policy);
        assert!(ours.members.is_empty());
        assert!(ok, "a personal space's policy checks");
    }
}

/// The thread of the gate tests: Alice's root `a1` mentioning Bob, and a
/// reply to it by each of Bob (mentioned), Dave (hidden-followed), Erin (a
/// follower), Fran (on Alice's list), Gus (publicly followed), Hal (no
/// rule) and Alice herself; Bob's reply under Hal's.
struct Thread {
    a1: String,
    by: Vec<(&'static str, String)>,
    under_hal: String,
}

impl Thread {
    fn of(&self, who: &str) -> String {
        self.by.iter().find(|(d, _)| *d == who).map(|(_, u)| u.clone()).expect("a reply")
    }
}

async fn thread_world(w: &World) -> Thread {
    let g = &w.g;
    let root = json!({"$type": POST, "text": "@bob what do you think", "createdAt": AT,
        "facets": [{"index": {"byteStart": 0, "byteEnd": 4}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": BOB}]}]});
    let a1c = w.host.put(g, ALICE, POST, &tid(100), &root);
    let a1 = g.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let mut by = Vec::new();
    let mut halc = a1c;
    for (i, who) in [BOB, DAVE, ERIN, FRAN, GUS, HAL, ALICE].into_iter().enumerate() {
        let n = 200 + i as u64;
        let c = w.host.put(g, who, POST, &tid(n), &reply("replying", (&a1, &a1c), (&a1, &a1c), &later(u32::try_from(i).expect("small") + 1)));
        if who == HAL {
            halc = c;
        }
        by.push((who, g.record(who, POST, &tid(n)).expect("u").to_string()));
    }
    let hal = by.iter().find(|(d, _)| *d == HAL).map(|(_, u)| u.clone()).expect("hal");
    w.host.put(g, BOB, POST, &tid(300), &reply("under hal", (&hal, &halc), (&a1, &a1c), &later(30)));
    let under_hal = g.record(BOB, POST, &tid(300)).expect("u").to_string();
    // Alice hidden-follows Dave, publicly follows Gus, has Erin as a
    // follower (in the world) and Fran on a curate list.
    w.host.put(&w.am, ALICE, FOLLOW, &tid(1), &follow(DAVE));
    w.host.put(&w.am, ALICE, LIST, &tid(10), &json!({"$type": LIST, "purpose": "curate", "name": "friends", "createdAt": AT}));
    w.host.put(&w.am, ALICE, LISTITEM, &tid(11), &json!({"$type": LISTITEM, "subject": FRAN, "list": tid(10), "createdAt": AT}));
    crate::test_support::graph::follow(&w.u.pool, ALICE, GUS, "3kfollowaaa22").await;
    w.sync_all().await;
    w.u.backfill_mentions().await.expect("backfill");
    Thread { a1, by, under_hal }
}

impl World {
    /// Set Alice's threadgate on `a1` and sync.
    async fn gate(&self, t: &Thread, allow: Option<Vec<Value>>, hidden: &[&str]) {
        self.host.put(&self.g, ALICE, THREADGATE, &tid(100), &threadgate(&t.a1, allow, hidden));
        self.sync(self.gid).await;
    }

    /// The repliers whose reply Carol sees under `a1`, by every list and
    /// count, after checking they all agree and that SQL equals Rust.
    async fn admitted(&self, t: &Thread) -> Vec<&'static str> {
        let shown = self.replies(CAROL, &t.a1).await;
        assert_eq!(self.thread(CAROL, &t.a1).await, shown, "getPostThread");
        assert_eq!(self.count(CAROL, &t.a1).await, shown.len(), "getReplyCounts");
        assert_eq!(self.replied(CAROL, &t.a1).await, u64::try_from(shown.len()).ok(), "replyCount");
        let feed = self.feed(CAROL, None).await;
        let notes = self.notes(ALICE).await;
        let mut out = Vec::new();
        // SQL alone, and the rule in Rust, for Carol.
        let sql: HashSet<String> = sqlx::query_scalar(&format!(
            "SELECT r.uri FROM private_space_records r WHERE r.checked = 'post' AND r.reply_root = $1 AND NOT {}",
            gates::gated_sql("r.repo", "r.uri", "r.reply_root", "$2", 60)
        ))
        .bind(&t.a1)
        .bind(CAROL)
        .fetch_all(&self.u.pool)
        .await
        .expect("sql")
        .into_iter()
        .collect();
        let found = gates::gates_for(&self.u.pool, std::slice::from_ref(&t.a1)).await.expect("gates");
        let actors: Vec<String> = t.by.iter().map(|(d, _)| d.to_string()).collect();
        let refs: Vec<&gates::Gate> = found.values().collect();
        let inputs = gates::Inputs::load(&self.u.pool, &refs, &actors, 60).await.expect("inputs");
        for (who, uri) in &t.by {
            let listed = shown.contains(uri);
            let rust = found.get(&t.a1).is_none_or(|g| !gates::gated(who, uri, g, CAROL, &inputs));
            assert_eq!(sql.contains(uri), rust, "{who}: SQL and Rust agree");
            assert_eq!(listed, rust, "{who}: the lists and the rule agree");
            assert_eq!(feed.contains(uri), listed, "{who}: getFeed");
            assert_eq!(self.feed(CAROL, Some(who)).await.contains(uri), listed, "{who}: getAuthorFeed");
            if *who != ALICE {
                assert_eq!(notes.contains(&("reply".to_string(), uri.clone())), listed, "{who}: Alice's notification");
                // The replier sees their own; a direct fetch keeps it.
                assert!(self.replies(who, &t.a1).await.contains(uri), "{who} sees their own");
                assert!(self.view(CAROL, uri).await.is_some(), "getPosts keeps {who}'s");
            }
            if listed {
                out.push(*who);
            }
        }
        out
    }
}

/// Threadgates, each rule alone and together, across every list and
/// count; the root's author never gated; the replier sees their own; a
/// gated reply's subtree goes from threads but its children stay in feeds;
/// hidden replies; a list item removed; empty and absent `allow`; a
/// malformed gate is closed; deleting the gate lifts it.
#[tokio::test]
async fn threadgates() {
    let Some(w) = world("umbrae_followers_gates_threadgates").await else { return };
    let t = thread_world(&w).await;
    let everyone = vec![BOB, DAVE, ERIN, FRAN, GUS, HAL, ALICE];
    assert_eq!(w.admitted(&t).await, everyone, "no gate");
    w.gate(&t, Some(vec![rule("mentionRule")]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![BOB, ALICE]);
    // A gated reply's subtree is gone from the thread, not from feeds or
    // its parent's author's notifications; asked for directly it stays.
    assert!(!w.thread(CAROL, &t.a1).await.contains(&t.of(HAL)));
    assert!(w.feed(CAROL, None).await.contains(&t.under_hal), "children stay in feeds");
    assert_eq!(w.replies(CAROL, &t.of(HAL)).await, vec![t.under_hal.clone()]);
    assert!(w.notes(HAL).await.contains(&("reply".to_string(), t.under_hal.clone())));
    w.gate(&t, Some(vec![rule("followingRule")]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![DAVE, GUS, ALICE], "hidden and public follows");
    w.gate(&t, Some(vec![rule("followerRule")]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![BOB, ERIN, ALICE], "members of the followers space");
    w.gate(&t, Some(vec![list_rule(&tid(10))]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![FRAN, ALICE]);
    w.gate(&t, Some(vec![list_rule(&tid(12))]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![ALICE], "a list that isn't held admits nobody");
    w.gate(&t, Some(vec![rule("mentionRule"), rule("followingRule"), rule("followerRule"), list_rule(&tid(10))]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![BOB, DAVE, ERIN, FRAN, GUS, ALICE], "combined");
    // An item removed, a follow undone, a follower removed: at view time.
    w.host.delete(&w.am, ALICE, LISTITEM, &tid(11));
    w.host.delete(&w.am, ALICE, FOLLOW, &tid(1));
    w.host.delete(&w.f, ALICE, MEMBER_RECORD, &did_to_record_key(ERIN));
    w.sync_all().await;
    assert_eq!(w.admitted(&t).await, vec![BOB, GUS, ALICE]);
    // Gus's public follow isn't held: gated (the gap fails closed).
    sqlx::query("DELETE FROM follows").execute(&w.u.pool).await.expect("unfollow");
    assert_eq!(w.admitted(&t).await, vec![BOB, ALICE]);
    w.gate(&t, Some(vec![]), &[]).await;
    assert_eq!(w.admitted(&t).await, vec![ALICE], "an empty allow");
    let (dave, hal) = (t.of(DAVE), t.of(HAL));
    w.gate(&t, None, &[dave.as_str(), hal.as_str()]).await;
    assert_eq!(w.admitted(&t).await, vec![BOB, ERIN, FRAN, GUS, ALICE], "hidden replies, with no allow");
    // An unknown rule keeps the gate (Umbrae v0.11.0): it admits nobody,
    // the known rules beside it as ever.
    w.host.put(&w.g, ALICE, THREADGATE, &tid(100), &threadgate(&t.a1, Some(vec![rule("unknownRule")]), &[]));
    w.sync(w.gid).await;
    assert_eq!(w.checked(&w.g.record(ALICE, THREADGATE, &tid(100)).expect("u").to_string()).await, "threadgate");
    assert_eq!(w.admitted(&t).await, vec![ALICE], "nobody but the author may reply");
    w.host.put(&w.g, ALICE, THREADGATE, &tid(100), &threadgate(&t.a1, Some(vec![rule("unknownRule"), rule("mentionRule")]), &[]));
    w.sync(w.gid).await;
    assert_eq!(w.admitted(&t).await, vec![BOB, ALICE], "the known rule admits");
    // A malformed gate (a list rule naming no list) is closed.
    w.host.put(&w.g, ALICE, THREADGATE, &tid(100), &threadgate(&t.a1, Some(vec![rule("listRule")]), &[]));
    w.sync(w.gid).await;
    assert_eq!(w.checked(&w.g.record(ALICE, THREADGATE, &tid(100)).expect("u").to_string()).await, "invalid");
    assert_eq!(w.admitted(&t).await, vec![ALICE], "nobody may reply");
    // Deleting the gate lifts it.
    w.host.delete(&w.g, ALICE, THREADGATE, &tid(100));
    w.sync(w.gid).await;
    assert_eq!(w.admitted(&t).await, everyone);
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_threadgates").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0, "the gate row went with its record");
    w.db.drop_db().await;
}

/// A post view's `replyCount` is the number of top-level replies
/// `getReplies` and `getPostThread` list under it for the viewer, in every
/// read; 0 is emitted; a blocked author's reply isn't counted; a reply
/// held in another space counts for `getReplyCounts` only.
#[tokio::test]
async fn reply_counts_on_post_views() {
    let Some(w) = world("umbrae_followers_gates_reply_counts").await else { return };
    let (g, f) = (&w.g, &w.f);
    let pc = w.host.put(g, ALICE, POST, &tid(100), &post("root"));
    let p = g.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let bc = w.host.put(g, BOB, POST, &tid(201), &reply("bob", (&p, &pc), (&p, &pc), &later(1)));
    let b = g.record(BOB, POST, &tid(201)).expect("u").to_string();
    w.host.put(g, DAVE, POST, &tid(202), &reply("dave", (&p, &pc), (&p, &pc), &later(2)));
    let d = g.record(DAVE, POST, &tid(202)).expect("u").to_string();
    w.host.put(g, ERIN, POST, &tid(203), &reply("under bob", (&b, &bc), (&p, &pc), &later(3)));
    // In the followers space, to the group's post: not held as a reply by
    // sync, so the row is made one here.
    w.host.put(f, BOB, POST, &tid(204), &reply("elsewhere", (&p, &pc), (&p, &pc), &later(4)));
    w.sync_all().await;
    let elsewhere = f.record(BOB, POST, &tid(204)).expect("u").to_string();
    assert_eq!(w.checked(&elsewhere).await, "invalid");
    sqlx::query("UPDATE private_space_records SET checked = 'post', reply_parent = $1, reply_root = $1, created_at = now() WHERE uri = $2")
        .bind(&p)
        .bind(&elsewhere)
        .execute(&w.u.pool)
        .await
        .expect("held as a reply");
    for viewer in [ALICE, BOB, CAROL, ERIN, HAL] {
        let listed = w.replies(viewer, &p).await;
        assert_eq!(listed, vec![b.clone(), d.clone()], "{viewer}");
        assert_eq!(w.replied(viewer, &p).await, Some(2), "{viewer}: getPosts");
        assert_eq!(w.replied(viewer, &b).await, Some(1), "{viewer}: a reply's own");
        assert_eq!(w.replied(viewer, &d).await, Some(0), "{viewer}: 0 is emitted");
        let (node, _) = w.u.thread(viewer, &p, 6, 80).await.expect("thread").expect("found");
        assert_eq!(node["post"]["replyCount"], 2, "{viewer}: getPostThread");
        for n in node["replies"].as_array().expect("replies") {
            assert_eq!(n["post"]["replyCount"].as_u64(), u64::try_from(n["replies"].as_array().expect("nested").len()).ok(), "{viewer}: getReplies");
        }
        for page in [w.u.feed(viewer, None, 100, None).await.expect("feed"), w.u.author_feed(viewer, ALICE, 100, None).await.expect("author feed")] {
            let item = page.items.iter().find(|i| i["post"]["uri"] == p.as_str() && i.get("reason").is_none()).expect("in the feed");
            assert_eq!(item["post"]["replyCount"], 2, "{viewer}: feeds");
        }
    }
    // getReplyCounts reads every space the viewer sees; the view doesn't.
    assert_eq!(w.count(ERIN, &p).await, 3);
    assert_eq!(w.count(HAL, &p).await, 2);
    // Erin blocks Dave: his reply is neither listed nor counted, for her.
    crate::test_support::graph::block(&w.u.pool, ERIN, DAVE, "3kblockaaaa51").await;
    assert_eq!(w.replies(ERIN, &p).await, vec![b.clone()]);
    assert_eq!(w.replied(ERIN, &p).await, Some(1));
    assert_eq!(w.replied(HAL, &p).await, Some(2));
    w.db.drop_db().await;
}

/// A page of gated rows neither skips nor repeats: Carol's feed under an
/// empty `allow`, two at a time, is the unpaged feed.
#[tokio::test]
async fn gated_pages_neither_skip_nor_repeat() {
    let Some(w) = world("umbrae_followers_gates_pages").await else { return };
    let t = thread_world(&w).await;
    w.gate(&t, Some(vec![]), &[]).await;
    let all = w.feed(CAROL, None).await;
    let mut paged = Vec::new();
    let mut cursor = None;
    for _ in 0..20 {
        let page = w.u.feed(CAROL, None, 2, cursor).await.expect("page");
        paged.extend(page.items.iter().map(|i| i["post"]["uri"].as_str().expect("uri").to_string()));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(paged, all);
    assert!(!all.contains(&t.of(BOB)) && all.contains(&t.of(ALICE)) && all.contains(&t.a1));
    w.db.drop_db().await;
}

/// The gate fields on post views: `threadgate` on the root only, with its
/// list rules stripped and `lists: []`; `viewer.replyDisabled` on every
/// post of the thread by rule, false for the root's author, absent without
/// `allow`; a malformed gate gives no `threadgate` and disables replies.
#[tokio::test]
async fn gate_fields_on_post_views() {
    let Some(w) = world("umbrae_followers_gates_fields").await else { return };
    let t = thread_world(&w).await;
    let fields = |v: &Value| (v.get("threadgate").is_some(), v["viewer"].get("replyDisabled").and_then(Value::as_bool));
    let root = w.view(CAROL, &t.a1).await.expect("a1");
    assert_eq!(fields(&root), (false, None), "no gate");
    w.gate(&t, Some(vec![rule("mentionRule"), list_rule(&tid(10))]), &[]).await;
    let root = w.view(CAROL, &t.a1).await.expect("a1");
    let tg = &root["threadgate"];
    assert_eq!(tg["uri"], w.g.record(ALICE, THREADGATE, &tid(100)).expect("u").to_string().as_str());
    assert!(tg["cid"].is_string());
    assert_eq!(tg["lists"], json!([]));
    assert_eq!(tg["record"]["allow"], json!([rule("mentionRule"), {"$type": format!("{THREADGATE}#listRule")}]), "no list key served");
    assert_eq!(tg["record"]["post"], t.a1.as_str());
    assert_eq!(fields(&root).1, Some(true), "Carol isn't mentioned or listed");
    assert_eq!(fields(&w.view(BOB, &t.a1).await.expect("a1")).1, Some(false));
    assert_eq!(fields(&w.view(FRAN, &t.a1).await.expect("a1")).1, Some(false));
    assert_eq!(fields(&w.view(ALICE, &t.a1).await.expect("a1")).1, Some(false), "the root's author");
    let rv = w.view(CAROL, &t.of(BOB)).await.expect("a reply");
    assert_eq!(fields(&rv), (false, Some(true)), "on a reply: replyDisabled, no threadgate");
    let feed = w.u.feed(DAVE, None, 100, None).await.expect("feed");
    assert!(feed.items.iter().filter(|i| i["post"]["uri"] == t.a1.as_str()).all(|i| i["post"]["viewer"]["replyDisabled"] == true));
    w.gate(&t, None, &[]).await;
    let root = w.view(CAROL, &t.a1).await.expect("a1");
    assert_eq!(fields(&root), (true, None), "without allow: the gate, no replyDisabled");
    // A malformed gate.
    w.host.put(&w.g, ALICE, THREADGATE, &tid(100), &json!({"$type": THREADGATE, "post": t.a1, "allow": "everyone", "createdAt": AT}));
    w.sync(w.gid).await;
    assert_eq!(fields(&w.view(CAROL, &t.a1).await.expect("a1")), (false, Some(true)));
    assert_eq!(fields(&w.view(ALICE, &t.a1).await.expect("a1")), (false, Some(false)));
    // A gate on a reply is ignored: Bob gates his own reply.
    let rb = t.of(BOB);
    w.host.put(&w.g, BOB, THREADGATE, &tid(200), &threadgate(&rb, Some(vec![]), &[]));
    w.sync(w.gid).await;
    assert!(w.view(CAROL, &rb).await.expect("rb").get("threadgate").is_none());
    let found = gates::gates_for(&w.u.pool, std::slice::from_ref(&rb)).await.expect("gates");
    assert!(found.is_empty(), "a gate whose post is a reply does not apply");
    w.db.drop_db().await;
}

/// Postgates: a detached URI and `#disableRule` give `#viewDetached` to
/// everyone but the quote's author; the post author's own quote stays
/// under `#disableRule`; the quote count and quote notification drop;
/// the block notice wins, and a withheld quoted post is `#viewNotFound`
/// first; `viewer.embeddingDisabled`; a malformed postgate disables.
#[tokio::test]
async fn postgates() {
    let Some(w) = world("umbrae_followers_gates_postgates").await else { return };
    let g = &w.g;
    let tc = w.host.put(g, ALICE, POST, &tid(100), &post("quote me"));
    let t = g.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let at = |repo: &str, n: u64| g.record(repo, POST, &tid(n)).expect("u").to_string();
    w.host.put(g, BOB, POST, &tid(101), &quote("bob", (&t, &tc), &later(1)));
    w.host.put(g, DAVE, POST, &tid(102), &quote("dave", (&t, &tc), &later(2)));
    let mut media = quote("alice with media", (&t, &tc), &later(3));
    media["embed"] = json!({"$type": "app.bsky.embed.recordWithMedia", "record": {"record": sref(&t, &tc)}, "media": {"$type": "app.bsky.embed.external", "external": {"uri": "https://x.example", "title": "x", "description": ""}}});
    w.host.put(g, ALICE, POST, &tid(103), &media);
    w.sync(w.gid).await;
    let embed_type = |v: &Value| v["embed"]["record"]["$type"].as_str().map(str::to_string).or_else(|| v["embed"]["record"]["record"]["$type"].as_str().map(str::to_string));
    let quotes_of = |v: &Value| v["quoteCount"].as_i64();
    assert_eq!(quotes_of(&w.view(CAROL, &t).await.expect("t")), Some(3));
    assert!(w.view(CAROL, &t).await.expect("t")["viewer"].get("embeddingDisabled").is_none(), "no postgate");
    // Bob's quote detached.
    let bq = at(BOB, 101);
    w.host.put(g, ALICE, POSTGATE, &tid(100), &postgate(&t, &[bq.as_str()], false));
    w.sync(w.gid).await;
    let v = w.view(CAROL, &bq).await.expect("the quote stays");
    assert_eq!(v["embed"]["record"], json!({"$type": "app.bsky.embed.record#viewDetached", "uri": t, "detached": true}));
    assert_eq!(embed_type(&w.view(BOB, &bq).await.expect("his own")).as_deref(), Some("app.bsky.embed.record#viewRecord"), "unchanged for its author");
    assert_eq!(embed_type(&w.view(CAROL, &at(DAVE, 102)).await.expect("dave's")).as_deref(), Some("app.bsky.embed.record#viewRecord"));
    assert_eq!(quotes_of(&w.view(CAROL, &t).await.expect("t")), Some(2));
    assert_eq!(quotes_of(&w.view(BOB, &t).await.expect("t")), Some(3), "Bob still counts his own");
    let tv = w.view(CAROL, &t).await.expect("t");
    assert_eq!(tv["viewer"]["embeddingDisabled"], false);
    assert!(!w.notes(ALICE).await.contains(&("quote".to_string(), bq.clone())));
    assert!(w.notes(ALICE).await.contains(&("quote".to_string(), at(DAVE, 102))));
    // Quoting disabled: every other account's quote; the author's own stays.
    w.host.put(g, ALICE, POSTGATE, &tid(100), &postgate(&t, &[], true));
    w.sync(w.gid).await;
    for q in [at(BOB, 101), at(DAVE, 102)] {
        assert_eq!(embed_type(&w.view(CAROL, &q).await.expect("q")).as_deref(), Some("app.bsky.embed.record#viewDetached"), "{q}");
    }
    let own = w.view(CAROL, &at(ALICE, 103)).await.expect("alice's own");
    assert_eq!(own["embed"]["$type"], "app.bsky.embed.recordWithMedia#view");
    assert_eq!(own["embed"]["record"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    assert_eq!(quotes_of(&w.view(CAROL, &t).await.expect("t")), Some(1));
    assert_eq!(w.view(CAROL, &t).await.expect("t")["viewer"]["embeddingDisabled"], true);
    assert_eq!(w.view(ALICE, &t).await.expect("t")["viewer"]["embeddingDisabled"], false, "not for the author");
    let alice = w.notes(ALICE).await;
    assert!(!alice.iter().any(|(r, _)| r == "quote"), "{alice:?}");
    // The block notice wins: Alice lists Dave.
    w.host.put(&w.am, ALICE, LIST, &tid(10), &json!({"$type": LIST, "purpose": "block", "name": "b", "createdAt": AT}));
    w.host.put(&w.am, ALICE, LISTITEM, &tid(11), &json!({"$type": LISTITEM, "subject": DAVE, "list": tid(10), "createdAt": AT}));
    w.sync(w.amid).await;
    assert_eq!(embed_type(&w.view(CAROL, &at(DAVE, 102)).await.expect("dave's")).as_deref(), Some("tools.umbrae.community.defs#blockedPost"));
    // A withheld quoted post: #viewNotFound before #viewDetached.
    super::super::takedown::withhold(&w.u.pool, Removal::for_lane(), &t).await.expect("withhold");
    assert_eq!(embed_type(&w.view(CAROL, &at(BOB, 101)).await.expect("q")).as_deref(), Some("app.bsky.embed.record#viewNotFound"));
    // An unknown rule keeps the postgate and disables nothing (Umbrae
    // v0.11.0).
    let t2c = w.host.put(g, ERIN, POST, &tid(110), &post("erin"));
    let t2 = at(ERIN, 110);
    w.host.put(g, BOB, POST, &tid(111), &quote("bob", (&t2, &t2c), &later(10)));
    w.host.put(g, ERIN, POSTGATE, &tid(110), &json!({"$type": POSTGATE, "post": t2, "embeddingRules": [{"$type": "tools.umbrae.postgate#other"}], "createdAt": AT}));
    w.sync(w.gid).await;
    assert_eq!(w.checked(&g.record(ERIN, POSTGATE, &tid(110)).expect("u").to_string()).await, "postgate");
    assert_eq!(embed_type(&w.view(CAROL, &at(BOB, 111)).await.expect("q")).as_deref(), Some("app.bsky.embed.record#viewRecord"));
    // A malformed postgate (a disable rule carrying more) disables embedding.
    w.host.put(g, ERIN, POSTGATE, &tid(110), &json!({"$type": POSTGATE, "post": t2, "embeddingRules": [{"$type": "tools.umbrae.postgate#disableRule", "extra": true}], "createdAt": AT}));
    w.sync(w.gid).await;
    assert_eq!(w.checked(&g.record(ERIN, POSTGATE, &tid(110)).expect("u").to_string()).await, "invalid");
    assert_eq!(embed_type(&w.view(CAROL, &at(BOB, 111)).await.expect("q")).as_deref(), Some("app.bsky.embed.record#viewDetached"));
    w.db.drop_db().await;
}

/// The v0.4.2 re-sync runs once, for groups and only-me spaces; rows held
/// `other` become profiles, follows and gates with their gate rows; a post
/// turning valid keeps its earlier first-seen time, so it is not unread.
#[tokio::test]
async fn v042_resync() {
    let Some(w) = world("umbrae_followers_gates_resync").await else { return };
    let pc = w.host.put(&w.g, ALICE, POST, &tid(100), &post("root"));
    let p = w.g.record(ALICE, POST, &tid(100)).expect("u").to_string();
    w.host.put(&w.g, ALICE, THREADGATE, &tid(100), &threadgate(&p, Some(vec![]), &[]));
    w.host.put(&w.g, BOB, POST, &tid(101), &reply("old reply", (&p, &pc), (&p, &pc), &later(1)));
    w.host.put(&w.am, ALICE, FOLLOW, &tid(1), &follow(BOB));
    w.host.put(&w.f, ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "A", "createdAt": AT}));
    w.sync_all().await;
    let r = w.g.record(BOB, POST, &tid(101)).expect("u").to_string();
    // Alice has looked at her notifications; then, as v0.4.1 held them,
    // the new records are `other` and the reply `other` since a moment
    // after that.
    w.u.seen_at(ALICE).await.expect("seen");
    sqlx::query("UPDATE private_space_records SET checked = 'other' WHERE collection = ANY($1)")
        .bind(vec![THREADGATE.to_string(), FOLLOW.to_string(), PROFILE.to_string()])
        .execute(&w.u.pool)
        .await
        .expect("as v0.4.1");
    sqlx::query("DELETE FROM private_umbrae_threadgates").execute(&w.u.pool).await.expect("clear");
    sqlx::query("UPDATE private_space_records SET checked = 'other', first_at = now() + interval '1 minute' WHERE uri = $1").bind(&r).execute(&w.u.pool).await.expect("other");
    let mut want = vec![w.gid, w.fid, w.amid];
    want.sort_unstable();
    assert_eq!(w.u.resync_v042().await.expect("queue"), want, "every group and only-me space");
    assert!(w.u.resync_v042().await.expect("again").is_empty(), "once");
    let flag: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(V042_RESYNC_KEY).fetch_optional(&w.u.pool).await.expect("flag");
    assert_eq!(flag, Some(json!("done")));
    for id in [w.gid, w.fid, w.amid] {
        assert_eq!(w.u.sync_one(id, true).await.expect("full"), Synced::Done);
    }
    assert_eq!(w.checked(&w.g.record(ALICE, THREADGATE, &tid(100)).expect("u").to_string()).await, "threadgate");
    assert_eq!(w.checked(&w.am.record(ALICE, FOLLOW, &tid(1)).expect("u").to_string()).await, "follow");
    assert_eq!(w.checked(&w.f.record(ALICE, PROFILE, "self").expect("u").to_string()).await, "profile");
    let gates: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_threadgates").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(gates, 1, "the gate row is derived again");
    assert_eq!(w.checked(&r).await, "post");
    // Bob's reply turned valid; it took its record's earlier time, so it
    // is old history, not unread.
    w.host.delete(&w.g, ALICE, THREADGATE, &tid(100));
    w.sync(w.gid).await;
    let (page, _) = w.u.notifications(ALICE, 100, None).await.expect("notifications");
    let note = page.items.iter().find(|n| n["uri"] == r.as_str()).expect("the reply notifies");
    assert_eq!(note["isRead"], true);
    assert_eq!(w.u.unread_count(ALICE).await.expect("unread"), 0, "old history is not unread");
    w.db.drop_db().await;
}

/// Dropping a space cascades its gate rows and list items; a purged
/// account's list items are left out at the next recompute.
#[tokio::test]
async fn deletion_cascades() {
    let Some(w) = world("umbrae_followers_gates_deletion").await else { return };
    let t = thread_world(&w).await;
    w.gate(&t, Some(vec![list_rule(&tid(10))]), &[]).await;
    w.host.put(&w.f, ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "A", "createdAt": AT}));
    w.host.put(&w.am, ALICE, LISTITEM, &tid(12), &json!({"$type": LISTITEM, "subject": HAL, "list": tid(10), "createdAt": AT}));
    w.sync_all().await;
    let items = |pool: sqlx::PgPool| async move {
        sqlx::query_scalar::<_, String>("SELECT subject FROM private_umbrae_list_items ORDER BY subject").fetch_all(&pool).await.expect("items")
    };
    assert_eq!(items(w.u.pool.clone()).await, vec![FRAN.to_string(), HAL.to_string()]);
    w.u.purge_account(HAL).await.expect("purge");
    assert_eq!(items(w.u.pool.clone()).await, vec![FRAN.to_string(), HAL.to_string()], "another owner's rows stay until their apply");
    w.sync(w.amid).await;
    assert_eq!(items(w.u.pool.clone()).await, vec![FRAN.to_string()], "a deleted account is left out");
    w.u.delete_space(w.amid).await.expect("drop");
    assert!(items(w.u.pool.clone()).await.is_empty(), "list items go with the space");
    w.u.delete_space(w.fid).await.expect("drop");
    assert!(w.u.profiles(BOB, &[ALICE.to_string()]).await.expect("profiles").is_empty());
    w.u.delete_space(w.gid).await.expect("drop");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_threadgates").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0);
    w.db.drop_db().await;
}

/// Umbrae v0.6.0's profile fields: pronoun sets and mode, links (an icon
/// a bare CID, served by `getProfileImage`) and alt text pass through; on
/// a row held before v0.6.0 checked them, each entry that fails is left
/// out and the profile still served.
#[tokio::test]
async fn hidden_profile_v060_fields() {
    let Some(w) = world("umbrae_followers_gates_profile_v060").await else { return };
    let (avatar, banner, icon) = (Cid::for_raw(b"avatar bytes"), Cid::for_raw(b"banner bytes"), Cid::for_raw(b"icon bytes"));
    let mut p = alice_profile(&avatar, &banner);
    p["pronounSets"] = json!([{"forms": ["she", "her"]}, {"forms": ["they", "them"]}]);
    p["pronounDisplayMode"] = json!("firstOnly");
    p["links"] = json!([{"url": "https://alice.example/shop", "title": "Shop", "icon": blob(&icon, 10)}, {"url": "https://alice.example"}]);
    p["avatarAlt"] = json!("A cat on a keyboard");
    p["bannerAlt"] = json!("Mountains");
    w.host.put(&w.f, ALICE, PROFILE, "self", &p);
    w.sync_all().await;
    let one = vec![ALICE.to_string()];
    let got = w.u.profiles(BOB, &one).await.expect("profiles");
    let view = got.get(ALICE).expect("a follower sees it");
    assert_eq!(view["pronounSets"], json!([{"forms": ["she", "her"]}, {"forms": ["they", "them"]}]));
    assert_eq!(view["pronounDisplayMode"], "firstOnly");
    assert_eq!(view["links"], json!([{"url": "https://alice.example/shop", "title": "Shop", "icon": icon.to_string()}, {"url": "https://alice.example"}]));
    assert_eq!((view["avatarAlt"].as_str(), view["bannerAlt"].as_str()), (Some("A cat on a keyboard"), Some("Mountains")));
    let fid = w.fid;
    assert_eq!(w.u.profile_image(BOB, ALICE, &icon.to_string()).await.expect("image"), Some((fid, Some("image/png".to_string()))), "a link icon");
    assert_eq!(w.u.profile_image(DAVE, ALICE, &icon.to_string()).await.expect("image"), None, "a non-follower");
    // A row held before v0.6.0 checked these fields: only what holds.
    let (pdf, kept_icon, lost_icon) = (Cid::for_raw(b"pdf"), Cid::for_raw(b"kept"), Cid::for_raw(b"lost"));
    let mut pdf_blob = blob(&pdf, 10);
    pdf_blob["mimeType"] = json!("application/pdf");
    let mut old = alice_profile(&avatar, &banner);
    old["pronounSets"] = json!([{"forms": []}, {"forms": ["xe", "x".repeat(25)]}, {"forms": ["xe", "xem"]}, "not a set", {"forms": vec!["a"; 13]}]);
    old["pronounDisplayMode"] = json!("someday");
    let mut links = vec![
        json!({"url": "http://alice.example", "icon": blob(&lost_icon, 10)}),
        json!({"url": "javascript:alert(1)"}),
        json!({"url": "https://alice.example/a b"}),
        json!({"title": "no url"}),
        json!({"url": "https://ok.example", "title": "x".repeat(31), "icon": pdf_blob}),
        json!({"url": "https://kept.example", "title": "Kept", "icon": blob(&kept_icon, 10)}),
    ];
    links.extend((0..12).map(|i| json!({"url": format!("https://more.example/{i}")})));
    old["links"] = Value::Array(links);
    old["avatarAlt"] = json!("");
    old["bannerAlt"] = json!("x".repeat(2001));
    let uri = w.f.record(ALICE, PROFILE, "self").expect("u").to_string();
    let (bytes, _) = super::super::fake::encode(&old);
    sqlx::query("UPDATE private_space_records SET value = $1 WHERE uri = $2").bind(&bytes).bind(&uri).execute(&w.u.pool).await.expect("old row");
    let got = w.u.profiles(BOB, &one).await.expect("profiles");
    let view = got.get(ALICE).expect("the profile is still served");
    assert_eq!(view["displayName"], "Alice Hidden");
    assert_eq!(view["pronounSets"], json!([{"forms": ["xe", "xem"]}]));
    assert_eq!(view["pronounDisplayMode"], "all", "unknown reads as all");
    let links = view["links"].as_array().expect("links");
    assert_eq!(links.len(), 10, "the first 10 that hold");
    assert_eq!(links[0], json!({"url": "https://ok.example"}), "a bad title and icon are left off");
    assert_eq!(links[1], json!({"url": "https://kept.example", "title": "Kept", "icon": kept_icon.to_string()}));
    assert_eq!(links[9], json!({"url": "https://more.example/7"}));
    assert!(view.get("avatarAlt").is_none() && view.get("bannerAlt").is_none(), "{view}");
    assert!(w.u.profile_image(BOB, ALICE, &kept_icon.to_string()).await.expect("image").is_some());
    for c in [lost_icon, pdf] {
        assert_eq!(w.u.profile_image(BOB, ALICE, &c.to_string()).await.expect("image"), None, "not served: {c}");
    }
    // Every set left out: none served; an empty array is served as written.
    old["pronounSets"] = json!([{"forms": []}]);
    let (bytes, _) = super::super::fake::encode(&old);
    sqlx::query("UPDATE private_space_records SET value = $1 WHERE uri = $2").bind(&bytes).bind(&uri).execute(&w.u.pool).await.expect("old row");
    assert!(w.u.profiles(BOB, &one).await.expect("profiles")[ALICE].get("pronounSets").is_none());
    old["pronounSets"] = json!([]);
    let (bytes, _) = super::super::fake::encode(&old);
    sqlx::query("UPDATE private_space_records SET value = $1 WHERE uri = $2").bind(&bytes).bind(&uri).execute(&w.u.pool).await.expect("old row");
    assert_eq!(w.u.profiles(BOB, &one).await.expect("profiles")[ALICE]["pronounSets"], json!([]));
    w.db.drop_db().await;
}

/// Over HTTP: the shapes, headers and refusals of `getProfiles`,
/// `getProfileImage` and `getFollows`; the non-member answer; 501 while
/// hidden posts are off.
#[tokio::test]
async fn over_http() {
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    let Some(w) = world("umbrae_followers_gates_http").await else { return };
    let (avatar_bytes, banner_bytes) = (b"avatar bytes".to_vec(), b"banner bytes".to_vec());
    let (avatar, banner) = (Cid::for_raw(&avatar_bytes), Cid::for_raw(&banner_bytes));
    w.host.0.lock().expect("lock").blobs.insert(avatar.to_string(), avatar_bytes.clone());
    // The banner's bytes don't match its CID.
    w.host.0.lock().expect("lock").blobs.insert(banner.to_string(), b"something else".to_vec());
    w.host.put(&w.f, ALICE, PROFILE, "self", &alice_profile(&avatar, &banner));
    w.host.put(&w.am, ALICE, FOLLOW, &tid(1), &follow(BOB));
    w.host.put(&w.am, ALICE, FOLLOW, &tid(2), &follow(DAVE));
    w.host.put(&w.g, ALICE, POST, &tid(500), &post("gated"));
    let gp = w.g.record(ALICE, POST, &tid(500)).expect("u").to_string();
    w.host.put(&w.g, ALICE, POSTGATE, &tid(500), &postgate(&gp, &[], true));
    w.sync_all().await;
    let fetcher = StubFetcher::default();
    fetcher.set_key(ALICE, signing_key(2));
    fetcher.set_key(BOB, signing_key(3));
    fetcher.set_key(DAVE, signing_key(4));
    let (auth, _drainer) = verifier(fetcher, 10, 4);
    let app = crate::xrpc::AppState {
        hydrator: crate::hydration::testing::hydrator(&w.u.pool, crate::aggregations::ScopeSets::default()),
        auth: Arc::new(auth),
        limits: crate::xrpc::RateLimits::new(),
        enroller: None,
        trusted_proxy: "172.30.0.10".parse().expect("ip"),
        did_document: Arc::new(json!({})),
        membership: Default::default(),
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
    let serve = |hidden: bool| {
        let (state, app) = (state.clone(), app.clone());
        async move {
            let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
            let router = crate::xrpc::router::finalize(routes::router(state, hidden), app, cfg);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
            format!("http://{addr}")
        }
    };
    let raw = |base: String, nsid: &'static str, who: &'static str, key: u8, body: Value| async move {
        let token = mint(&signing_key(key), who, &format!("did:web:{AUDIENCE_HOST}"), Some(nsid));
        let r = reqwest::Client::new()
            .post(format!("{base}/xrpc/{nsid}"))
            .header("authorization", format!("Bearer {token}"))
            .header(routes::DIRECT_HEADER, "1")
            .json(&body)
            .send()
            .await
            .expect("request");
        let headers = r.headers().clone();
        (r.status().as_u16(), headers, r.bytes().await.expect("body").to_vec())
    };
    let call = |base: String, nsid: &'static str, who: &'static str, key: u8, body: Value| async move {
        let (status, headers, bytes) = raw(base, nsid, who, key, body).await;
        (status, headers, serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null))
    };
    let header = |h: &axum::http::HeaderMap, k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_string);
    let on = serve(true).await;
    // getProfiles: {profiles: [...]}, only those that pass, in order.
    let (status, headers, body) = call(on.clone(), routes::GET_PROFILES, BOB, 3, json!({"actors": [CAROL, ALICE, ALICE]})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(header(&headers, "cache-control").as_deref(), Some("private, no-store"));
    assert_eq!(header(&headers, "vary").as_deref(), Some("Authorization"));
    let profiles = body["profiles"].as_array().expect("profiles");
    assert_eq!(profiles.len(), 1, "{body}");
    assert_eq!((profiles[0]["did"].as_str(), profiles[0]["avatar"].as_str()), (Some(ALICE), Some(avatar.to_string().as_str())));
    let (status, _, empty) = call(on.clone(), routes::GET_PROFILES, DAVE, 4, json!({"actors": [ALICE]})).await;
    assert_eq!((status, empty), (200, json!({"profiles": []})), "a non-follower: the same empty answer");
    let many: Vec<String> = (0..26).map(|_| ALICE.to_string()).collect();
    for bad in [json!({"actors": []}), json!({"actors": many}), json!({"actors": ["nobody.example"]}), json!({})] {
        let (status, _, e) = call(on.clone(), routes::GET_PROFILES, BOB, 3, bad.clone()).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad} {e}");
    }
    // getProfileImage: the avatar's bytes, as an image, never cached.
    let (status, headers, bytes) = raw(on.clone(), routes::GET_PROFILE_IMAGE, BOB, 3, json!({"actor": ALICE, "cid": avatar.to_string()})).await;
    assert_eq!((status, bytes), (200, avatar_bytes.clone()));
    assert_eq!(header(&headers, "content-type").as_deref(), Some("image/png"));
    assert_eq!(header(&headers, "cache-control").as_deref(), Some("private, no-store"));
    assert_eq!(header(&headers, "x-content-type-options").as_deref(), Some("nosniff"));
    assert_eq!(header(&headers, "content-security-policy").as_deref(), Some("default-src 'none'; sandbox"));
    let (status, _, _) = raw(on.clone(), routes::GET_PROFILE_IMAGE, BOB, 3, json!({"actor": ALICE, "cid": banner.to_string()})).await;
    assert_eq!(status, 502, "a CID mismatch");
    let other = Cid::for_raw(b"not in the profile").to_string();
    let (status, _, e) = call(on.clone(), routes::GET_PROFILE_IMAGE, BOB, 3, json!({"actor": ALICE, "cid": other})).await;
    assert_eq!((status, e["error"].as_str()), (404, Some("NotFound")), "not referenced");
    let (status, _, e2) = call(on.clone(), routes::GET_PROFILE_IMAGE, DAVE, 4, json!({"actor": ALICE, "cid": avatar.to_string()})).await;
    assert_eq!((status, &e2), (404, &e), "a non-follower: the same 404");
    // getFollows: the caller's own, paged by a sealed cursor.
    let (status, headers, body) = call(on.clone(), routes::GET_FOLLOWS, ALICE, 2, json!({"limit": 1})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(header(&headers, "vary").as_deref(), Some("Authorization"));
    assert_eq!(body["follows"][0]["subject"], DAVE);
    assert_eq!(body["follows"][0]["uri"], w.am.record(ALICE, FOLLOW, &tid(2)).expect("u").to_string().as_str());
    assert_eq!(body["follows"][0]["createdAt"], AT);
    let cursor = body["cursor"].as_str().expect("cursor").to_string();
    let (_, _, next) = call(on.clone(), routes::GET_FOLLOWS, ALICE, 2, json!({"limit": 1, "cursor": cursor})).await;
    assert_eq!(next["follows"][0]["subject"], BOB);
    let (status, _, e) = call(on.clone(), routes::GET_FOLLOWS, BOB, 3, json!({"cursor": cursor})).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("InvalidCursor")), "sealed to its caller");
    let (status, _, none) = call(on.clone(), routes::GET_FOLLOWS, BOB, 3, json!({})).await;
    assert_eq!((status, none), (200, json!({"follows": []})));
    // getPostGates: {gates: [{uri, postgate}]}, the unseeable left out.
    let unseen = w.f.record(ALICE, POST, &tid(999)).expect("u").to_string();
    let (status, headers, body) = call(on.clone(), routes::GET_POST_GATES, BOB, 3, json!({"uris": [gp, unseen]})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(header(&headers, "cache-control").as_deref(), Some("private, no-store"));
    assert_eq!(header(&headers, "vary").as_deref(), Some("Authorization"));
    let gates = body["gates"].as_array().expect("gates");
    assert_eq!(gates.len(), 1, "{body}");
    assert_eq!(gates[0]["uri"], gp.as_str());
    assert_eq!(gates[0]["postgate"]["uri"], w.g.record(ALICE, POSTGATE, &tid(500)).expect("u").to_string().as_str());
    assert_eq!(gates[0]["postgate"]["record"]["embeddingRules"], json!([{"$type": format!("{POSTGATE}#disableRule")}]));
    assert!(gates[0].get("threadgate").is_none());
    let many: Vec<String> = (0..26).map(|_| gp.clone()).collect();
    for bad in [json!({"uris": []}), json!({"uris": many}), json!({})] {
        let (status, _, e) = call(on.clone(), routes::GET_POST_GATES, BOB, 3, bad.clone()).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad} {e}");
    }
    // A Prism non-member: the non-member answer.
    sqlx::query("DELETE FROM members WHERE did = $1").bind(DAVE).execute(&w.u.pool).await.expect("unmember");
    for nsid in [routes::GET_PROFILES, routes::GET_PROFILE_IMAGE, routes::GET_FOLLOWS, routes::GET_POST_GATES] {
        let (status, _, e) = call(on.clone(), nsid, DAVE, 4, json!({"actors": [ALICE], "actor": ALICE, "cid": avatar.to_string()})).await;
        assert!(status >= 400 && e.get("profiles").is_none() && e.get("follows").is_none() && e.get("gates").is_none(), "{nsid}: {status} {e}");
    }
    // Hidden posts off: 501.
    let off = serve(false).await;
    for nsid in [routes::GET_PROFILES, routes::GET_PROFILE_IMAGE, routes::GET_FOLLOWS, routes::GET_POST_GATES] {
        let (status, _, e) = call(off.clone(), nsid, BOB, 3, json!({"actors": [ALICE], "actor": ALICE, "cid": avatar.to_string()})).await;
        assert_eq!((status, e["error"].as_str()), (501, Some("MethodNotImplemented")), "{nsid}");
    }
    w.db.drop_db().await;
}

/// `viewer.bookmarked` on hidden post views: true for the viewer's own
/// hidden bookmark of the post, false otherwise and for anyone else; and
/// `getBookmarks` gives each subject once, at its newest bookmark, paged
/// without repeats.
#[tokio::test]
async fn viewer_bookmarked_and_bookmarks_once() {
    let Some(w) = world("umbrae_followers_gates_bookmarked").await else { return };
    let g = &w.g;
    let c1 = w.host.put(g, BOB, POST, &tid(100), &post("one"));
    let c2 = w.host.put(g, BOB, POST, &tid(101), &post("two"));
    w.host.put(g, BOB, POST, &tid(102), &post("three"));
    let at = |n: u64| g.record(BOB, POST, &tid(n)).expect("u").to_string();
    let (p1, p2, p3) = (at(100), at(101), at(102));
    let mark = |s: &str, c: &Cid| json!({"$type": BOOKMARK, "subject": sref(s, c), "createdAt": AT});
    w.host.put(&w.am, ALICE, BOOKMARK, &tid(50), &mark(&p1, &c1));
    w.host.put(&w.am, ALICE, BOOKMARK, &tid(51), &mark(&p2, &c2));
    w.host.put(&w.am, ALICE, BOOKMARK, &tid(52), &mark(&p1, &c1));
    w.sync_all().await;
    let marked = |v: &Value| v["viewer"]["bookmarked"].as_bool();
    assert_eq!(marked(&w.view(ALICE, &p1).await.expect("p1")), Some(true));
    assert_eq!(marked(&w.view(ALICE, &p3).await.expect("p3")), Some(false));
    assert_eq!(marked(&w.view(BOB, &p1).await.expect("p1")), Some(false), "not Bob's bookmark");
    // Feeds and threads too.
    let feed = w.u.feed(ALICE, None, 100, None).await.expect("feed");
    let by: Vec<(String, bool)> = feed.items.iter().filter_map(|i| Some((i["post"]["uri"].as_str()?.to_string(), i["post"]["viewer"]["bookmarked"].as_bool()?))).collect();
    for (u, want) in [(&p1, true), (&p2, true), (&p3, false)] {
        assert!(by.contains(&(u.clone(), want)), "{u} {by:?}");
    }
    let (node, _) = w.u.thread(ALICE, &p2, 6, 80).await.expect("thread").expect("found");
    assert_eq!(node["post"]["viewer"]["bookmarked"], true);
    // getBookmarks: each subject once, at its newest bookmark.
    let mark_uri = |n: u64| w.am.record(ALICE, BOOKMARK, &tid(n)).expect("u").to_string();
    let all = w.u.bookmarks(ALICE, 30, None).await.expect("bookmarks");
    let listed: Vec<(String, String)> = all.items.iter().map(|b| (b["subject"]["uri"].as_str().expect("s").to_string(), b["uri"].as_str().expect("u").to_string())).collect();
    assert_eq!(listed, vec![(p1.clone(), mark_uri(52)), (p2.clone(), mark_uri(51))]);
    assert!(all.items.iter().all(|b| b["post"]["viewer"]["bookmarked"] == true));
    // One at a time: no repeat, the cursor the last key read.
    let one = w.u.bookmarks(ALICE, 1, None).await.expect("page");
    assert_eq!(one.next.as_deref(), Some(tid(52).as_str()));
    let two = w.u.bookmarks(ALICE, 1, one.next).await.expect("page");
    assert_eq!(two.items[0]["subject"]["uri"], p2.as_str());
    let three = w.u.bookmarks(ALICE, 1, two.next).await.expect("page");
    assert!(three.items.is_empty() && three.next.is_none(), "p1's older bookmark is not repeated");
    // Unbookmarked: false.
    w.host.delete(&w.am, ALICE, BOOKMARK, &tid(50));
    w.host.delete(&w.am, ALICE, BOOKMARK, &tid(52));
    w.sync(w.amid).await;
    assert_eq!(marked(&w.view(ALICE, &p1).await.expect("p1")), Some(false));
    assert_eq!(marked(&w.view(ALICE, &p2).await.expect("p2")), Some(true));
    w.db.drop_db().await;
}

/// `getPostGates`: per post the viewer may read, in order and once, its
/// root threadgate (list rules stripped) and its postgate, the same objects
/// the post views carry; a reply's gate is none; an unseeable post is left
/// out; a postgate names only the viewer's own detached quotes unless the
/// viewer is the post's author; a malformed gate is not served.
#[tokio::test]
async fn post_gates_read_directly() {
    let Some(w) = world("umbrae_followers_gates_post_gates").await else { return };
    let g = &w.g;
    let tc = w.host.put(g, ALICE, POST, &tid(100), &post("root"));
    let t = g.record(ALICE, POST, &tid(100)).expect("u").to_string();
    let at = |repo: &str, n: u64| g.record(repo, POST, &tid(n)).expect("u").to_string();
    w.host.put(g, BOB, POST, &tid(101), &reply("bob", (&t, &tc), (&t, &tc), &later(1)));
    w.host.put(g, BOB, POST, &tid(102), &quote("bob quotes", (&t, &tc), &later(2)));
    w.host.put(g, DAVE, POST, &tid(103), &quote("dave quotes", (&t, &tc), &later(3)));
    let (r, bq, dq) = (at(BOB, 101), at(BOB, 102), at(DAVE, 103));
    w.host.put(g, ALICE, THREADGATE, &tid(100), &threadgate(&t, Some(vec![rule("mentionRule"), list_rule(&tid(10))]), &[]));
    w.host.put(g, ALICE, POSTGATE, &tid(100), &postgate(&t, &[bq.as_str(), dq.as_str()], false));
    w.host.put(g, BOB, THREADGATE, &tid(101), &threadgate(&r, Some(vec![]), &[]));
    w.host.put(&w.f, ALICE, POST, &tid(200), &post("for followers"));
    let hidden = w.f.record(ALICE, POST, &tid(200)).expect("u").to_string();
    w.sync_all().await;
    let gates_of = |b: Value| b["gates"].as_array().cloned().expect("gates");
    let got = gates_of(w.u.post_gates(CAROL, &[t.clone(), r.clone(), hidden.clone(), t.clone()]).await.expect("gates"));
    let uris: Vec<&str> = got.iter().filter_map(|x| x["uri"].as_str()).collect();
    assert_eq!(uris, vec![t.as_str(), r.as_str()], "in order, once, the unseeable left out");
    let tg = &got[0]["threadgate"];
    assert_eq!(tg["uri"], w.g.record(ALICE, THREADGATE, &tid(100)).expect("u").to_string().as_str());
    assert_eq!(tg["lists"], json!([]));
    assert_eq!(tg["record"]["allow"], json!([rule("mentionRule"), {"$type": format!("{THREADGATE}#listRule")}]), "no list key served");
    let pg = &got[0]["postgate"];
    assert_eq!(pg["uri"], w.g.record(ALICE, POSTGATE, &tid(100)).expect("u").to_string().as_str());
    assert!(pg["cid"].is_string());
    assert_eq!(pg["record"]["post"], t.as_str());
    assert_eq!(pg["record"]["detachedEmbeddingUris"], json!([]), "Carol's own quotes only");
    assert!(got[1].get("threadgate").is_none() && got[1].get("postgate").is_none(), "a reply's gate is none");
    // The views carry the same objects.
    let v = w.view(CAROL, &t).await.expect("t");
    assert_eq!((&v["threadgate"], &v["postgate"]), (tg, pg));
    assert!(w.view(CAROL, &r).await.expect("r").get("postgate").is_none());
    // The quoter sees their own detached quote; the author sees them all.
    let bob = gates_of(w.u.post_gates(BOB, std::slice::from_ref(&t)).await.expect("gates"));
    assert_eq!(bob[0]["postgate"]["record"]["detachedEmbeddingUris"], json!([bq]));
    assert_eq!(w.view(BOB, &t).await.expect("t")["postgate"], bob[0]["postgate"]);
    let alice = gates_of(w.u.post_gates(ALICE, std::slice::from_ref(&t)).await.expect("gates"));
    assert_eq!(alice[0]["postgate"]["record"]["detachedEmbeddingUris"], json!([bq, dq]));
    // A malformed postgate: none served, embedding still disabled.
    w.host.put(g, ALICE, POSTGATE, &tid(100), &json!({"$type": POSTGATE, "post": t, "embeddingRules": [{"$type": "tools.umbrae.postgate#disableRule", "extra": true}], "createdAt": AT}));
    w.sync(w.gid).await;
    let got = gates_of(w.u.post_gates(CAROL, std::slice::from_ref(&t)).await.expect("gates"));
    assert!(got[0].get("postgate").is_none() && got[0].get("threadgate").is_some());
    let v = w.view(CAROL, &t).await.expect("t");
    assert!(v.get("postgate").is_none());
    assert_eq!(v["viewer"]["embeddingDisabled"], true);
    // Carol removed from the group: nothing.
    w.host.delete(g, ALICE, MEMBER_RECORD, &did_to_record_key(CAROL));
    w.sync(w.gid).await;
    assert_eq!(w.u.post_gates(CAROL, std::slice::from_ref(&t)).await.expect("gates"), json!({"gates": []}));
    w.db.drop_db().await;
}

/// An Umbrae post dated ahead, so it is first seen now however it syncs,
/// mentioning `did`.
fn mention_of(text: &str, did: &str) -> Value {
    let facet = json!({"index": {"byteStart": 0, "byteEnd": 1}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": did}]});
    json!({"$type": POST, "text": text, "createdAt": "2099-01-01T00:00:00.000Z", "facets": [facet]})
}

/// A mention in an Umbrae post notifies only someone who reads its space:
/// Carol, mentioned in Bob's followers space she isn't in and in Alice's
/// only-me space, gets no item and no unread count; added to the followers
/// space, she gets that one.
#[tokio::test]
async fn mentions_notify_only_readers_of_the_space() {
    let Some(w) = world("umbrae_followers_gates_mention_spaces").await else { return };
    let unread = |who: &'static str| {
        let u = Arc::clone(&w.u);
        async move { u.unread_count(who).await.expect("unread") }
    };
    assert_eq!(unread(CAROL).await, 0, "the first call seeds the seen time");
    let bf = followers_space(BOB).expect("followers");
    w.host.account(BOB);
    w.host.group(&bf, &group_policy(None), &[(ERIN, true, true)]);
    w.host.put(&bf, BOB, POST, &tid(300), &mention_of("for followers", CAROL));
    let (_, bfid) = delegate(&w.host, &w.u, BOB, &bf).await;
    let bfid = bfid.expect("followers");
    w.sync(bfid).await;
    w.host.put(&w.am, ALICE, POST, &tid(301), &mention_of("a note", CAROL));
    w.sync(w.amid).await;
    let b300 = bf.record(BOB, POST, &tid(300)).expect("uri").to_string();
    let stored: Vec<String> = sqlx::query_scalar("SELECT uri FROM private_space_mentions WHERE mentioned_did = $1 ORDER BY uri COLLATE \"C\"").bind(CAROL).fetch_all(&w.u.pool).await.expect("rows");
    assert_eq!(stored.len(), 2, "both stored");
    assert!(w.notes(CAROL).await.is_empty(), "in neither space");
    assert_eq!(unread(CAROL).await, 0);
    // Erin reads the followers space and isn't mentioned.
    assert!(w.notes(ERIN).await.is_empty());
    // Carol is added to Bob's followers space.
    w.host.group(&bf, &group_policy(None), &[(ERIN, true, true), (CAROL, true, false)]);
    w.sync(bfid).await;
    assert_eq!(w.notes(CAROL).await, [("mention".to_string(), b300)], "the followers space's, never the only-me space's");
    assert_eq!(unread(CAROL).await, 1);
    w.db.drop_db().await;
}

/// An Umbrae reply whose parent is a public (`at://`) post by Bob gives Bob
/// no reply notification: refused under Umbrae v0.11.0, and, held from
/// before it, still none.
#[tokio::test]
async fn a_reply_to_a_public_post_notifies_nobody() {
    let Some(w) = world("umbrae_followers_gates_public_parent").await else { return };
    w.u.unread_count(BOB).await.expect("unread");
    let cid = w.host.put(&w.g, BOB, POST, &tid(320), &post("bob here"));
    let public = format!("at://{BOB}/app.bsky.feed.post/3kpublicpost1");
    let parent = sref(&public, &cid);
    let ecid = w.host.put(&w.g, ERIN, POST, &tid(321), &json!({"$type": POST, "text": "re", "createdAt": "2099-01-01T00:00:00.000Z", "reply": {"root": parent, "parent": parent}}));
    w.sync(w.gid).await;
    let e321 = w.g.record(ERIN, POST, &tid(321)).expect("uri").to_string();
    let held: (String, Option<String>) = sqlx::query_as("SELECT checked, reply_parent FROM private_space_records WHERE uri = $1").bind(&e321).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(held, ("invalid".to_string(), None), "refused under Umbrae v0.11.0");
    assert!(w.notes(BOB).await.is_empty(), "no reply item");
    // Held from before the rule: a reply to the public post, still no item.
    sqlx::query("INSERT INTO private_umbrae_grandfathered (uri, cid, space_id, repo) VALUES ($1, $2, $3, $4)").bind(&e321).bind(ecid.to_string()).bind(w.gid).bind(ERIN).execute(&w.u.pool).await.expect("list");
    assert_eq!(w.u.sync_one(w.gid, true).await.expect("sync"), super::super::engine::Synced::Done);
    let held: (String, Option<String>) = sqlx::query_as("SELECT checked, reply_parent FROM private_space_records WHERE uri = $1").bind(&e321).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(held, ("post".to_string(), Some(public)), "held as a reply to the public post");
    assert!(w.notes(BOB).await.is_empty(), "no reply item");
    assert_eq!(w.u.unread_count(BOB).await.expect("unread"), 0);
    w.db.drop_db().await;
}
