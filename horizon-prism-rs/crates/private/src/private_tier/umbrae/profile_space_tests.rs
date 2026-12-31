//! Umbrae v0.7.3 and v0.7.4: the one hidden profile in its owner's profile space,
//! shown to the audiences it lists; the legacy copies only without it.

use serde_json::{Value, json};
use umbrae::space::{group_policy, profile_space};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::Kind;
use super::super::engine::V073_RESYNC_KEY;
use super::followers_gates::{DAVE, World, world};
use super::engine::{ALICE, BOB, CAROL, delegate};

const PROFILE: &str = "tools.umbrae.profile";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const AT: &str = "2026-11-27T10:00:00.000Z";

fn blob(cid: &Cid) -> Value {
    json!({"$type": "blob", "ref": {"$link": cid.to_string()}, "mimeType": "image/png", "size": 12})
}

fn audience(name: &str, space: Option<&SpaceRef>) -> Value {
    let mut a = json!({"$type": format!("{PROFILE}#{name}Audience")});
    if let Some(s) = space {
        a["space"] = json!(s.to_string());
    }
    a
}

fn one(name: &str, avatar: &Cid, audiences: Vec<Value>) -> Value {
    json!({"$type": PROFILE, "displayName": name, "avatar": blob(avatar), "audiences": audiences, "createdAt": AT})
}

async fn name(w: &World, viewer: &str) -> Option<String> {
    let got = w.u.profiles(viewer, &[ALICE.to_string()]).await.expect("profiles");
    got.get(ALICE).and_then(|v| v["displayName"].as_str().map(str::to_string))
}

/// Alice's profile space, synced on her delegation, held as its own kind.
async fn add_profile_space(w: &World) -> (SpaceRef, i64) {
    let ps = profile_space(ALICE).expect("profile space");
    w.host.group(&ps, &group_policy(None), &[]);
    let (_, id) = delegate(&w.host, &w.u, ALICE, &ps).await;
    let id = id.expect("id");
    w.sync(id).await;
    (ps, id)
}

async fn profile_world(test: &str) -> Option<(World, SpaceRef, i64)> {
    let w = world(test).await?;
    let (ps, id) = add_profile_space(&w).await;
    Some((w, ps, id))
}

/// The one profile goes to the audiences it lists, the same record to
/// each; nobody else sees its audiences; its blobs come through the
/// profile space; once Alice has a profile space the copies are ignored,
/// with or without a record, and after the space is deleted too.
#[tokio::test]
async fn the_one_profile_and_its_audiences() {
    let Some(w) = world("umbrae_v073_one_profile").await else { return };
    // A legacy copy in the group, before any profile space.
    w.host.put(&w.g, ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "Old", "createdAt": AT}));
    w.sync(w.gid).await;
    assert_eq!(name(&w, CAROL).await.as_deref(), Some("Old"), "no profile space: the copy");
    // The one profile, to followers (Bob and Erin), written before the
    // delegation: the delegation syncs it at once.
    let ps = profile_space(ALICE).expect("profile space");
    w.host.group(&ps, &group_policy(None), &[]);
    let avatar = Cid::for_raw(b"one avatar");
    w.host.put(&ps, ALICE, PROFILE, "self", &one("New", &avatar, vec![audience("followers", None)]));
    let (_, psid) = delegate(&w.host, &w.u, ALICE, &ps).await;
    let psid = psid.expect("id");
    assert_eq!(name(&w, BOB).await.as_deref(), Some("New"), "synced on the delegation");
    assert_eq!(w.u.held(psid).expect("held").kind, Kind::Profile);
    let kind: String = sqlx::query_scalar("SELECT kind FROM private_spaces WHERE id = $1").bind(psid).fetch_one(&w.u.pool).await.expect("kind");
    assert_eq!(kind, "profile");
    for v in [BOB, ERIN] {
        assert_eq!(name(&w, v).await.as_deref(), Some("New"), "{v} follows");
    }
    assert_eq!(name(&w, CAROL).await, None, "the copy is ignored now");
    let bobs = w.u.profiles(BOB, &[ALICE.to_string()]).await.expect("profiles")[ALICE].clone();
    assert!(bobs.get("audiences").is_none() && bobs.get("audience").is_none(), "no audiences but to the owner: {bobs}");
    assert_eq!(bobs["avatar"], avatar.to_string());
    let own = w.u.profiles(ALICE, &[ALICE.to_string()]).await.expect("profiles")[ALICE].clone();
    assert_eq!(own["audiences"], json!([{"kind": "followers"}]));
    // tools.umbrae.actor.getProfile: the value with its blob refs, the
    // audiences to the owner only.
    let theirs = w.u.profile_record(BOB, ALICE).await.expect("record").expect("seen");
    assert!(theirs.get("audiences").is_none(), "{theirs}");
    assert_eq!(theirs["avatar"]["ref"]["$link"], avatar.to_string());
    let mine = w.u.profile_record(ALICE, ALICE).await.expect("record").expect("seen");
    assert_eq!(mine["audiences"][0]["$type"], format!("{PROFILE}#followersAudience"));
    assert!(w.u.profile_record(CAROL, ALICE).await.expect("record").is_none());
    // Its blob, through the profile space; nothing it doesn't name.
    assert_eq!(w.u.profile_image(BOB, ALICE, &avatar.to_string()).await.expect("image"), Some((psid, Some("image/png".to_string()))));
    assert_eq!(w.u.profile_image(CAROL, ALICE, &avatar.to_string()).await.expect("image"), None);
    assert_eq!(w.u.profile_image(BOB, ALICE, &Cid::for_raw(b"other").to_string()).await.expect("image"), None);
    // Moderation reads it as a hidden post, audiences included.
    let uri = ps.record(ALICE, PROFILE, "self").expect("uri").to_string();
    let (parsed, checked) = super::super::duty::hidden_record(&uri).expect("a hidden profile");
    assert_eq!(checked, "profile");
    let versions = w.u.record_versions(&parsed, checked, None, |a, b| a == b).await.expect("read").expect("held");
    assert_eq!(versions["versions"][0]["value"]["audiences"][0]["$type"], format!("{PROFILE}#followersAudience"));
    assert_eq!(w.u.duty_blob(&uri, &avatar.to_string()).await.expect("blob").map(|b| b.0), Some(psid));
    // getMyProfileCopies: the legacy copy only.
    let copies = w.u.my_profile_copies(ALICE).await.expect("copies");
    assert_eq!(copies["copies"].as_array().map(Vec::len), Some(1));
    assert_eq!(copies["copies"][0]["audience"]["kind"], "group");
    // To the group instead: its members, not a follower outside it.
    w.host.put(&ps, ALICE, PROFILE, "self", &one("New", &avatar, vec![audience("group", Some(&w.g))]));
    w.sync(psid).await;
    assert_eq!(name(&w, CAROL).await.as_deref(), Some("New"));
    assert_eq!(name(&w, DAVE).await.as_deref(), Some("New"));
    // Everyone with Umbrae: off with the everyone switch.
    w.host.put(&ps, ALICE, PROFILE, "self", &one("New", &avatar, vec![audience("everyone", None)]));
    w.sync(psid).await;
    assert_eq!(name(&w, BOB).await, None, "the everyone switch is off");
    // No audiences: the owner alone.
    w.host.put(&ps, ALICE, PROFILE, "self", &one("New", &avatar, vec![]));
    w.sync(psid).await;
    assert_eq!(name(&w, BOB).await, None);
    assert_eq!(name(&w, ALICE).await.as_deref(), Some("New"));
    // A record Umbrae refuses still hides the copies.
    w.host.put(&ps, ALICE, PROFILE, "self", &json!({"$type": PROFILE, "displayName": "No list", "createdAt": AT}));
    w.sync(psid).await;
    assert_eq!(name(&w, CAROL).await, None, "an invalid record: copies stay ignored");
    // No record, then no space (a tombstone): the copies stay ignored.
    w.host.delete(&ps, ALICE, PROFILE, "self");
    w.sync(psid).await;
    assert_eq!(name(&w, CAROL).await, None, "no record");
    w.u.delete_space(psid).await.expect("drop");
    assert_eq!(name(&w, CAROL).await, None, "a deleted profile space");
    let deleted: bool = sqlx::query_scalar("SELECT deleted FROM private_umbrae_profile_owners WHERE did = $1").bind(ALICE).fetch_one(&w.u.pool).await.expect("tombstone");
    assert!(deleted);
    w.db.drop_db().await;
}

/// A profile space with a member shows the profile to nobody, its owner
/// included; it's never a hidden-post space; a stale one shows to its
/// owner only; v0.7.3's re-sync takes in every held profile space once.
#[tokio::test]
async fn a_sound_profile_space_only() {
    let Some((w, ps, psid)) = profile_world("umbrae_v073_sound").await else { return };
    let avatar = Cid::for_raw(b"one avatar");
    w.host.put(&ps, ALICE, PROFILE, "self", &one("New", &avatar, vec![audience("followers", None)]));
    w.sync(psid).await;
    assert_eq!(name(&w, BOB).await.as_deref(), Some("New"));
    // Stale: the owner only.
    sqlx::query("UPDATE private_spaces SET synced_at = now() - interval '2 days' WHERE id = $1").bind(psid).execute(&w.u.pool).await.expect("stale");
    w.u.load().await.expect("load");
    assert_eq!(name(&w, BOB).await, None, "a stale profile space");
    assert_eq!(name(&w, ALICE).await.as_deref(), Some("New"));
    w.sync(psid).await;
    // Not listed by getSpaces, even to its owner.
    let spaces = w.u.spaces_view(ALICE).await.expect("spaces");
    assert!(spaces["spaces"].as_array().expect("spaces").iter().all(|s| s["uri"] != ps.to_string().as_str()));
    // A policy that fails check_policy (public read): nobody.
    let public = umbrae_core::policy::Policy::Member(umbrae_core::policy::MemberPolicy { public_read: true, public_write: false, allowed_apps: None, publish_policy: true, publish_members: true });
    w.host.group(&ps, &public, &[]);
    w.sync(psid).await;
    assert_eq!(name(&w, BOB).await, None, "a public profile space");
    assert_eq!(name(&w, ALICE).await, None, "not even the owner");
    assert!(w.u.profile_image(BOB, ALICE, &avatar.to_string()).await.expect("image").is_none());
    // A member: nobody.
    w.host.group(&ps, &group_policy(None), &[(BOB, true, false)]);
    w.sync(psid).await;
    assert_eq!(name(&w, BOB).await, None);
    assert_eq!(name(&w, ALICE).await, None, "not even the owner");
    // The re-sync, once.
    sqlx::query("DELETE FROM worker_state WHERE key = $1").bind(V073_RESYNC_KEY).execute(&w.u.pool).await.expect("reset");
    assert_eq!(w.u.resync_v073().await.expect("resync"), vec![psid]);
    assert!(w.u.resync_v073().await.expect("resync").is_empty());
    w.db.drop_db().await;
}
