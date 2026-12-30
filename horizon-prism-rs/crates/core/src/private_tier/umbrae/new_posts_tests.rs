//! New Umbrae post notifications (Umbrae v0.10.13): the viewer's
//! preference record in their own only-me space, its history, and the
//! `post` reason in `listNotifications` and `getUnreadCount`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use umbrae::notify::NewPosts;
use umbrae::space::{followers_space, group_policy, only_me_policy, only_me_space};
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::{CommunityRef, NOTIFICATION_PREFS};

use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::notifications::covers;
use super::super::{Held, Kind, Umbrae};
use super::engine::{ALICE, BOB, CAROL, delegate, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeeee";
const POST: &str = "tools.umbrae.post";
const AT: &str = "2026-11-14T10:00:00.000Z";
/// A post's `createdAt` after any sighting: it is placed at Prism's first
/// sighting of it (`sort_at`).
const LATER: &str = "2099-01-01T00:00:00.000Z";

fn post_at(text: &str, created: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": created})
}

/// A post placed at Prism's sighting of it.
fn post(text: &str) -> Value {
    post_at(text, LATER)
}

fn reply(text: &str, parent: &str, cid: &Cid) -> Value {
    let r = json!({"uri": parent, "cid": cid.to_string()});
    json!({"$type": POST, "text": text, "createdAt": LATER, "reply": {"root": r, "parent": r}})
}

fn with_mention(mut v: Value, did: &str) -> Value {
    v["facets"] = json!([{"index": {"byteStart": 0, "byteEnd": 1}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": did}]}]);
    v
}

/// A preference record: `newPosts` when given.
pub(super) fn prefs(new_posts: Option<&str>) -> Value {
    let mut v = json!({"$type": NOTIFICATION_PREFS, "createdAt": AT});
    if let Some(p) = new_posts {
        v["newPosts"] = json!(p);
    }
    v
}

/// A preference record stating `updatedAt`.
fn prefs_updated(new_posts: &str, updated: &str) -> Value {
    json!({"$type": NOTIFICATION_PREFS, "newPosts": new_posts, "createdAt": AT, "updatedAt": updated})
}

/// Now as an atproto datetime, apart from Prism's sightings on either side
/// by a few milliseconds.
async fn instant() -> String {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let t = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    tokio::time::sleep(Duration::from_millis(5)).await;
    t
}

/// Alice's group (Bob, Dave and Erin write, Carol reads) and her followers
/// space (Bob and Erin), each writer holding a post before the first sync
/// so later posts arrive live; Bob's and Erin's only-me spaces held, Dave's
/// not; everyone a ready member.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    f: SpaceRef,
    fid: i64,
    /// Bob's and Erin's only-me spaces and their ids.
    own: Vec<(&'static str, SpaceRef, i64)>,
    /// Bob's post in the group, and its CID.
    b1: String,
    b1c: Cid,
}

impl World {
    async fn sync(&self) {
        for id in [self.gid, self.fid] {
            assert_eq!(self.u.sync_one(id, false).await.expect("sync"), Synced::Done);
        }
    }

    fn uri(&self, space: &SpaceRef, repo: &str, n: u64) -> String {
        space.record(repo, POST, &tid(n)).expect("uri").to_string()
    }

    /// `(reason, uri)` of every notification of `who`, newest first,
    /// across pages of 2.
    async fn notes(&self, who: &str) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let (page, _) = self.u.notifications(who, 2, cursor).await.expect("notifications");
            out.extend(page.items.iter().map(|n| (n["reason"].as_str().expect("reason").to_string(), n["uri"].as_str().expect("uri").to_string())));
            match page.next {
                Some(k) => cursor = Some(k),
                None => return out,
            }
        }
    }

    async fn posts(&self, who: &str) -> Vec<String> {
        self.notes(who).await.into_iter().filter(|(r, _)| r == "post").map(|(_, u)| u).collect()
    }

    async fn post_set(&self, who: &str) -> BTreeSet<String> {
        self.posts(who).await.into_iter().collect()
    }

    async fn unread(&self, who: &str) -> usize {
        self.u.unread_count(who).await.expect("unread")
    }

    async fn pref(&self, who: &str) -> NewPosts {
        self.u.notify_prefs(who).await.expect("prefs").map_or(NewPosts::Off, |h| match h.current() { umbrae::notify::Source::Record(l) => l, umbrae::notify::Source::Receipts => NewPosts::Off })
    }

    /// Write `who`'s preference record (`None`: delete it) and sync their
    /// only-me space, a few milliseconds apart from other sightings.
    async fn set(&self, who: &str, value: Option<Value>) {
        let (_, space, id) = self.own.iter().find(|(d, _, _)| *d == who).expect("an only-me space");
        tokio::time::sleep(Duration::from_millis(5)).await;
        match value {
            Some(v) => {
                self.host.put(space, who, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &v);
            }
            None => self.host.delete(space, who, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY),
        }
        assert_eq!(self.u.sync_one(*id, false).await.expect("sync"), Synced::Done);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// `who`'s stored history: its versions, as `(ms, level)`.
    async fn versions(&self, who: &str) -> Vec<(i64, String)> {
        let v: Option<Value> = sqlx::query_scalar("SELECT versions FROM private_umbrae_prefs_history WHERE did = $1").bind(who).fetch_optional(&self.u.pool).await.expect("history");
        v.and_then(|v| v.as_array().cloned())
            .unwrap_or_default()
            .iter()
            .map(|p| (p[0].as_i64().expect("ms"), p[1].as_str().expect("level").to_string()))
            .collect()
    }
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (DAVE, true, true), (ERIN, true, true)]);
    let f = followers_space(ALICE).expect("followers");
    host.group(&f, &group_policy(None), &[(BOB, true, true), (ERIN, true, true)]);
    let b1c = host.put(&g, BOB, POST, &tid(90), &post("bob was here"));
    for who in [ALICE, DAVE, ERIN] {
        host.put(&g, who, POST, &tid(91), &post("here too"));
    }
    for who in [ALICE, BOB, ERIN] {
        host.put(&f, who, POST, &tid(92), &post("followers here"));
    }
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let (_, fid) = delegate(&host, &u, ALICE, &f).await;
    let mut own = Vec::new();
    for who in [BOB, ERIN, DAVE] {
        host.account(who);
        let om = only_me_space(who).expect("only-me");
        host.group(&om, &only_me_policy(), &[]);
        if who != DAVE {
            let (_, id) = delegate(&host, &u, who, &om).await;
            own.push((who, om, id.expect("only-me")));
        } else {
            // Dave's preference is on his host, his space never held here.
            host.put(&om, DAVE, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &prefs(Some("all")));
        }
    }
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, ERIN]).await;
    let b1 = g.record(BOB, POST, &tid(90)).expect("uri").to_string();
    let w = World { db, host, u, g, gid: gid.expect("group"), f, fid: fid.expect("followers"), own, b1, b1c };
    w.sync().await;
    for (_, _, id) in &w.own {
        assert_eq!(w.u.sync_one(*id, false).await.expect("sync"), Synced::Done);
    }
    w.u.backfill_mentions().await.expect("backfill");
    // The first call seeds the seen time.
    for who in [BOB, DAVE, ERIN] {
        w.unread(who).await;
    }
    Some(w)
}

/// Off with no record, an invalid value or no `newPosts`; `groups`
/// notifies of new top-level posts in groups and the followers space,
/// never a reply, the viewer's own post, a post from before the version's
/// start, or a post that mentions the viewer (that is the mention); unread
/// counts them. A change never hides an earlier notification: groups to
/// all, off, on again and a deletion each act from their own time.
#[tokio::test]
async fn new_posts_follow_the_preference() {
    let Some(w) = world("umbrae_new_posts_pref").await else { return };
    assert_eq!(w.pref(BOB).await, NewPosts::Off, "no record");
    w.host.put(&w.g, ERIN, POST, &tid(150), &post("before it was on"));
    w.sync().await;
    assert!(w.posts(BOB).await.is_empty(), "off: no post items");
    for bad in [prefs(Some("everything")), prefs(None), json!({"$type": NOTIFICATION_PREFS, "newPosts": 1, "createdAt": AT})] {
        w.set(BOB, Some(bad.clone())).await;
        assert_eq!(w.pref(BOB).await, NewPosts::Off, "{bad}");
    }
    // A preference record anywhere else, or by anyone else, is refused.
    w.host.put(&w.g, BOB, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &prefs(Some("all")));
    w.sync().await;
    let word: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE space_id = $1 AND collection = $2").bind(w.gid).bind(NOTIFICATION_PREFS).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(word, "invalid", "refused by the validator");
    w.set(BOB, Some(prefs(Some("groups")))).await;
    assert_eq!(w.pref(BOB).await, NewPosts::Groups);
    assert!(w.posts(BOB).await.is_empty(), "posted before the version's start");
    w.host.put(&w.g, ERIN, POST, &tid(200), &post("erin in the group"));
    w.host.put(&w.g, ERIN, POST, &tid(201), &reply("erin replies", &w.b1, &w.b1c));
    w.host.put(&w.f, ALICE, POST, &tid(202), &post("alice to followers"));
    w.host.put(&w.g, BOB, POST, &tid(203), &post("bob's own"));
    w.host.put(&w.g, DAVE, POST, &tid(204), &with_mention(post("hi bob"), BOB));
    w.sync().await;
    let (e200, e201, a202, d204) = (w.uri(&w.g, ERIN, 200), w.uri(&w.g, ERIN, 201), w.uri(&w.f, ALICE, 202), w.uri(&w.g, DAVE, 204));
    let mut got = w.notes(BOB).await;
    got.sort();
    let mut want = vec![("mention".to_string(), d204.clone()), ("post".to_string(), a202.clone()), ("post".to_string(), e200.clone()), ("reply".to_string(), e201.clone())];
    want.sort();
    assert_eq!(got, want);
    let (page, _) = w.u.notifications(BOB, 50, None).await.expect("n");
    let item = page.items.iter().find(|n| n["uri"] == e200.as_str()).expect("the post");
    assert!(
        item.get("subject").is_none() && item["record"]["text"] == "erin in the group" && item["author"]["did"] == ERIN && item["cid"].is_string() && item["indexedAt"].is_string() && item["isRead"] == false,
        "{item}"
    );
    let mention = page.items.iter().find(|n| n["uri"] == d204.as_str()).expect("the mention");
    assert!(mention["record"]["facets"].is_array(), "{mention}");
    assert_eq!(w.unread(BOB).await, 4, "unread counts the posts");
    // Never the author's own; Carol has no record.
    assert!(w.posts(CAROL).await.is_empty());
    w.set(ERIN, Some(prefs(Some("all")))).await;
    w.host.put(&w.g, ERIN, POST, &tid(205), &post("erin again"));
    w.host.put(&w.g, DAVE, POST, &tid(206), &post("dave posts"));
    w.sync().await;
    assert_eq!(w.posts(ERIN).await, vec![w.uri(&w.g, DAVE, 206)], "never her own");
    // A space not held here: Dave's record counts for nothing.
    assert_eq!(w.pref(DAVE).await, NewPosts::Off);
    assert!(w.posts(DAVE).await.is_empty());
    let mut earlier: BTreeSet<String> = [e200.clone(), a202.clone(), w.uri(&w.g, ERIN, 205), w.uri(&w.g, DAVE, 206)].into_iter().collect();
    assert_eq!(w.post_set(BOB).await, earlier);
    // Groups to all: the earlier group posts stay.
    w.set(BOB, Some(prefs(Some("all")))).await;
    assert_eq!(w.pref(BOB).await, NewPosts::All);
    assert_eq!(w.post_set(BOB).await, earlier, "widening keeps them");
    // Off: the earlier items stay, other reasons too; nothing new.
    w.set(BOB, Some(prefs(Some("off")))).await;
    w.host.put(&w.g, ERIN, POST, &tid(207), &post("while off"));
    w.sync().await;
    assert_eq!(w.post_set(BOB).await, earlier, "off keeps the earlier ones");
    assert!(w.notes(BOB).await.iter().any(|(r, u)| r == "reply" && *u == e201), "other reasons stay");
    // On again: from its change; the post while off stays out.
    w.set(BOB, Some(prefs(Some("groups")))).await;
    w.host.put(&w.g, ERIN, POST, &tid(208), &post("after the change"));
    w.sync().await;
    earlier.insert(w.uri(&w.g, ERIN, 208));
    assert_eq!(w.post_set(BOB).await, earlier);
    // Deleted: off from Prism's sighting of the deletion. A post written
    // before it but synced after still counts; one after it doesn't.
    let before = instant().await;
    w.set(BOB, None).await;
    assert_eq!(w.pref(BOB).await, NewPosts::Off);
    w.host.put(&w.g, ERIN, POST, &tid(209), &post_at("written before the deletion", &before));
    w.host.put(&w.g, ERIN, POST, &tid(210), &post("after the deletion"));
    w.sync().await;
    earlier.insert(w.uri(&w.g, ERIN, 209));
    assert_eq!(w.post_set(BOB).await, earlier, "the deletion keeps the earlier ones");
    let levels: Vec<String> = w.versions(BOB).await.into_iter().map(|(_, l)| l).collect();
    assert_eq!(levels, ["groups", "all", "off", "groups", "off"]);
    w.db.drop_db().await;
}

/// A version takes effect at its stated boundary (`updatedAt`, else
/// `createdAt`) only when that lies between Prism's sighting of the version
/// before it and of this one; a stale boundary, or one in the future, takes
/// effect at Prism's sighting.
#[tokio::test]
async fn a_version_starts_at_its_boundary_inside_the_window() {
    let Some(w) = world("umbrae_new_posts_boundary").await else { return };
    // Inside: Bob's `groups` states a time after his `off` was seen and
    // before this version was. A post placed between counts.
    w.set(BOB, Some(prefs(Some("off")))).await;
    let t1 = instant().await;
    w.set(BOB, Some(prefs_updated("groups", &t1))).await;
    let stated = DateTime::parse_from_rfc3339(&t1).expect("t1").timestamp_millis();
    assert_eq!(w.versions(BOB).await, [(stated, "groups".to_string())], "at the stated boundary");
    w.host.put(&w.g, DAVE, POST, &tid(200), &post_at("between", &t1));
    // Outside: Erin's `groups` states a time before her `off` was seen.
    // A post placed between her two sightings stays out.
    w.set(ERIN, Some(prefs(Some("off")))).await;
    let t2 = instant().await;
    w.set(ERIN, Some(prefs_updated("groups", AT))).await;
    let erin = w.versions(ERIN).await;
    assert_eq!(erin.len(), 1);
    assert!(erin[0].0 > DateTime::parse_from_rfc3339(&t2).expect("t2").timestamp_millis(), "at the sighting: {erin:?}");
    w.host.put(&w.g, DAVE, POST, &tid(201), &post_at("between", &t2));
    w.sync().await;
    let (d200, d201) = (w.uri(&w.g, DAVE, 200), w.uri(&w.g, DAVE, 201));
    assert_eq!(w.posts(BOB).await, vec![d201.clone(), d200.clone()], "Bob's starts at its boundary");
    assert!(w.posts(ERIN).await.is_empty(), "Erin's starts at its sighting");
    // A boundary in the future takes effect at the sighting: Bob's `off`
    // stated for 2100 stops new posts now, and keeps the earlier ones.
    w.set(BOB, Some(prefs_updated("off", "2100-01-01T00:00:00.000Z"))).await;
    w.host.put(&w.g, DAVE, POST, &tid(202), &post("after the off"));
    w.sync().await;
    assert_eq!(w.posts(BOB).await, vec![d201, d200]);
    w.db.drop_db().await;
}

/// The history of a record held before Prism kept one starts at its own
/// sighting, one version; it goes with the account.
#[tokio::test]
async fn held_records_get_a_history_from_their_sighting() {
    let Some(w) = world("umbrae_new_posts_backfill").await else { return };
    w.set(BOB, Some(prefs_updated("groups", AT))).await;
    sqlx::query("DELETE FROM private_umbrae_prefs_history").execute(&w.u.pool).await.expect("forget");
    assert_eq!(w.pref(BOB).await, NewPosts::Off, "no history: off");
    assert_eq!(w.u.backfill_prefs_history().await.expect("backfill"), 1);
    let seen: DateTime<Utc> = sqlx::query_scalar("SELECT cid_at FROM private_space_records WHERE repo = $1 AND collection = $2").bind(BOB).bind(NOTIFICATION_PREFS).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(w.versions(BOB).await, [(seen.timestamp_millis(), "groups".to_string())]);
    assert_eq!(w.u.backfill_prefs_history().await.expect("again"), 0, "once");
    // An apply of the same version changes nothing.
    w.set(BOB, Some(prefs_updated("groups", AT))).await;
    assert_eq!(w.versions(BOB).await, [(seen.timestamp_millis(), "groups".to_string())]);
    w.u.purge_account(BOB).await.expect("purge");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_prefs_history WHERE did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0, "purged with the account");
    w.db.drop_db().await;
}

/// Coverage: `groups` covers groups and followers spaces; `all` adds the
/// community spaces of communities this Prism manages; never only-me,
/// profile, blocks, everyone, a community Prism doesn't manage, or a
/// private account's space.
#[test]
fn coverage_is_groups_followers_and_prisms_communities() {
    let held = |space: SpaceRef, community: Option<CommunityRef>| {
        let kind = Kind::of(&space).expect("kind");
        let mut state = umbrae::SpaceState::new(space.clone(), Some(group_policy(None)));
        state.community = community;
        Held { id: 1, space, kind, state, synced_at: None, cred_expires: None }
    };
    let sp = |skey: &str| SpaceRef::new(BOB, umbrae::SPACE_TYPE, skey).expect("space");
    let art = CommunityRef::new("did:web:prism.example#umbrae_app", "art").expect("ref");
    let ours = held(umbrae::space::community_space(BOB, &art).expect("space"), Some(art.clone()));
    let not_ours = held(umbrae::space::community_space(BOB, &art).expect("space"), None);
    for (h, groups, all) in [
        (held(sp(&tid(5)), None), true, true),
        (held(sp("followers"), None), true, true),
        (ours, false, true),
        (not_ours, false, false),
        (held(sp("everyone"), None), false, false),
        (held(sp("self"), None), false, false),
        (held(sp("profile"), None), false, false),
        (held(sp("blocks"), None), false, false),
        (held(SpaceRef::new(BOB, umbrae::PRIVATE_SPACE_TYPE, "self").expect("space"), None), false, false),
    ] {
        assert_eq!((covers(NewPosts::Groups, &h), covers(NewPosts::All, &h)), (groups, all), "{} {:?}", h.space, h.kind);
        assert!(!covers(NewPosts::Off, &h));
    }
}

/// Muted, blocked and blocking authors are left out; losing access to the
/// space removes its posts.
#[tokio::test]
async fn new_posts_follow_access() {
    let Some(w) = world("umbrae_new_posts_access").await else { return };
    w.set(BOB, Some(prefs(Some("groups")))).await;
    w.host.put(&w.g, ERIN, POST, &tid(200), &post("erin in the group"));
    w.host.put(&w.f, ALICE, POST, &tid(201), &post("alice to followers"));
    w.sync().await;
    let (e200, a201) = (w.uri(&w.g, ERIN, 200), w.uri(&w.f, ALICE, 201));
    assert_eq!(w.posts(BOB).await, vec![a201.clone(), e200.clone()]);
    // Muted through a subscribed list.
    sqlx::query("INSERT INTO private_umbrae_mutes (space_id, owner, muted) VALUES ($1, $2, $3)").bind(w.gid).bind(BOB).bind(ERIN).execute(&w.u.pool).await.expect("mute");
    assert_eq!(w.posts(BOB).await, vec![a201.clone()], "muted");
    assert_eq!(w.unread(BOB).await, 1);
    sqlx::query("DELETE FROM private_umbrae_mutes").execute(&w.u.pool).await.expect("unmute");
    // Blocks, either way.
    for (a, b) in [(BOB, ERIN), (ERIN, BOB)] {
        crate::test_support::graph::block(&w.u.pool, a, b, "3kblockaaaa22").await;
        assert_eq!(w.posts(BOB).await, vec![a201.clone()], "{a} blocks {b}");
        assert_eq!(w.unread(BOB).await, 1);
        sqlx::query("DELETE FROM blocks").execute(&w.u.pool).await.expect("unblock");
    }
    assert_eq!(w.posts(BOB).await.len(), 2);
    // Bob leaves the followers space: its post goes.
    w.host.delete(&w.f, ALICE, MEMBER_RECORD, &did_to_record_key(BOB));
    assert_eq!(w.u.sync_one(w.fid, true).await.expect("sync"), Synced::Done);
    assert_eq!(w.posts(BOB).await, vec![e200.clone()]);
    assert_eq!(w.unread(BOB).await, 1);
    w.db.drop_db().await;
}
