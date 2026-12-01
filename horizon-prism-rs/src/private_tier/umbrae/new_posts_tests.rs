//! New Umbrae post notifications: the viewer's preference record in their
//! own only-me space, and the `post` reason in `listNotifications` and
//! `getUnreadCount`.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::{followers_space, group_policy, only_me_policy, only_me_space};
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;

use super::super::Umbrae;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::notifications::NewPosts;
use umbrae_lexicons::NOTIFICATION_PREFS;
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const POST: &str = "tools.umbrae.post";
const AT: &str = "2026-11-14T10:00:00.000Z";

fn reply(text: &str, parent: &str, cid: &Cid) -> Value {
    let r = json!({"uri": parent, "cid": cid.to_string()});
    json!({"$type": POST, "text": text, "createdAt": AT, "reply": {"root": r, "parent": r}})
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

    async fn unread(&self, who: &str) -> usize {
        self.u.unread_count(who).await.expect("unread")
    }

    async fn pref(&self, who: &str) -> NewPosts {
        self.u.notify_prefs(who).await.expect("prefs").0
    }

    /// Write `who`'s preference record (`None`: delete it) and sync their
    /// only-me space.
    async fn set(&self, who: &str, value: Option<Value>) {
        let (_, space, id) = self.own.iter().find(|(d, _, _)| *d == who).expect("an only-me space");
        match value {
            Some(v) => {
                self.host.put(space, who, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &v);
            }
            None => self.host.delete(space, who, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY),
        }
        assert_eq!(self.u.sync_one(*id, false).await.expect("sync"), Synced::Done);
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
/// never a reply, the viewer's own post, a post first seen before the
/// record's current version, or a post that mentions the viewer (that is
/// the mention); unread counts them; off hides them, and a changed record
/// starts from its change.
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
    // A preference record anywhere else, or by anyone else, is another
    // app's record.
    w.host.put(&w.g, BOB, NOTIFICATION_PREFS, umbrae_lexicons::SELF_RKEY, &prefs(Some("all")));
    w.sync().await;
    let word: String = sqlx::query_scalar("SELECT checked FROM private_space_records WHERE space_id = $1 AND collection = $2").bind(w.gid).bind(NOTIFICATION_PREFS).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(word, "invalid", "refused by the validator");
    w.set(BOB, Some(prefs(Some("groups")))).await;
    assert_eq!(w.pref(BOB).await, NewPosts::Groups);
    assert!(w.posts(BOB).await.is_empty(), "first seen before the record");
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
    // Off hides them; other reasons stay.
    w.set(BOB, Some(prefs(Some("off")))).await;
    let notes = w.notes(BOB).await;
    assert!(!notes.iter().any(|(r, _)| r == "post"), "{notes:?}");
    assert!(notes.iter().any(|(r, u)| r == "reply" && *u == e201), "other reasons stay");
    // On again: only posts first seen from the change.
    w.set(BOB, Some(prefs(Some("groups")))).await;
    assert!(w.posts(BOB).await.is_empty(), "the cut-off moved");
    w.host.put(&w.g, ERIN, POST, &tid(207), &post("after the change"));
    w.sync().await;
    assert_eq!(w.posts(BOB).await, vec![w.uri(&w.g, ERIN, 207)]);
    // The record deleted: off.
    w.set(BOB, None).await;
    assert_eq!(w.pref(BOB).await, NewPosts::Off);
    assert!(w.posts(BOB).await.is_empty());
    w.db.drop_db().await;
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
