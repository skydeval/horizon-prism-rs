//! Polls: votes counted from each voter's own only-me
//! space, by Prism's first sighting, and `getPolls`' views of them.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use serde_json::{Value, json};
use umbrae::space::{only_me_policy, only_me_space};
use umbrae_core::uri::SpaceRef;

use super::super::Umbrae;
use super::super::engine::Synced;
use super::super::fake::Host;
use super::engine::{ALICE, BOB, CAROL, delegate, setup};
use crate::aggregations::{ScopeSets, ScopeState};
use crate::config::ScopePolicy;
use crate::firehose::writer::{Action, ApplyOptions, OpOutcome, RawOp, WriteSource, Writer};
use crate::private_tier::KryphocronPrivateTier;
use crate::private_tier::poll_notices;
use crate::private_tier::polls::{self, NSID_POLL, NSID_VOTE, PollSource, Read, check, vote_rkey};
use crate::test_support::TestDb;
use crate::xrpc::pools::Requester;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";

fn poll_uri(rkey: &str) -> String {
    format!("at://{ALICE}/{NSID_POLL}/{rkey}")
}

/// A poll of three options, open for a day from now.
fn poll_value(options: &[&str]) -> Value {
    let now = Utc::now();
    json!({
        "$type": NSID_POLL,
        "question": "Which?",
        "options": options.iter().map(|t| json!({"text": t})).collect::<Vec<_>>(),
        "createdAt": now.to_rfc3339(),
        "endsAt": (now + chrono::TimeDelta::days(1)).to_rfc3339(),
    })
}

fn vote(uri: &str, option: i64) -> Value {
    json!({"$type": NSID_VOTE, "subject": {"uri": uri, "cid": "bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"}, "options": [option], "createdAt": "2026-12-13T10:00:00.000Z"})
}

struct World {
    _db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    /// Alice's group space, where Bob writes too.
    group: SpaceRef,
    gid: i64,
    /// Bob's, Carol's and Dave's only-me spaces and their ids.
    own: HashMap<&'static str, (SpaceRef, i64)>,
}

impl World {
    async fn new(name: &str) -> Option<Self> {
        let (db, host, u, group) = setup(name).await?;
        let (_, gid) = delegate(&host, &u, BOB, &group).await;
        let mut own = HashMap::new();
        for who in [BOB, CAROL, DAVE] {
            host.account(who);
            let space = only_me_space(who).expect("only-me");
            host.group(&space, &only_me_policy(), &[]);
            let (_, id) = delegate(&host, &u, who, &space).await;
            own.insert(who, (space, id.expect("only-me")));
        }
        Some(Self { _db: db, host, u, group, gid: gid.expect("group"), own })
    }

    async fn sync(&self, who: &str) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (_, id) = &self.own[who];
        assert_eq!(self.u.sync_one(*id, false).await.expect("sync"), Synced::Done);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// `who` votes `option` in `uri` (`None`: withdraws), and syncs.
    async fn vote(&self, who: &str, uri: &str, option: Option<i64>) {
        let (space, _) = &self.own[who];
        match option {
            Some(o) => {
                self.host.put(space, who, NSID_VOTE, &vote_rkey(uri), &vote(uri, o));
            }
            None => self.host.delete(space, who, NSID_VOTE, &vote_rkey(uri)),
        }
        self.sync(who).await;
    }

    /// Store `uri` as read now, from `value`.
    async fn learn(&self, uri: &str, value: &Value) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        polls::store(&self.u.pool, uri, "bafypoll", &check(value).expect("a poll"), Utc::now()).await.expect("store");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    async fn view(&self, uri: &str, viewer: Option<&str>) -> Option<Value> {
        polls::views(&self.u.pool, &[uri.to_string()], viewer, &HashSet::new(), &HashMap::new(), Utc::now()).await.expect("views").pop()
    }

    /// The counts as the creator sees them.
    async fn counts(&self, uri: &str) -> Vec<i64> {
        let v = self.view(uri, Some(ALICE)).await.expect("a poll");
        v["options"].as_array().expect("options").iter().map(|o| o["voteCount"].as_i64().expect("count")).collect()
    }
}

/// Counts are shown only to the creator, to a voter, or after the end; a
/// viewer's own option only to them; and no view names a voter.
#[tokio::test]
async fn counts_never_show_before_they_may() {
    let Some(w) = World::new("polls_counts_hidden").await else { return };
    let uri = poll_uri("3kpoll2222222");
    w.learn(&uri, &poll_value(&["red", "green", "blue"])).await;
    w.vote(BOB, &uri, Some(1)).await;

    let out = w.view(&uri, None).await.expect("signed out");
    assert!(out.get("totalVotes").is_none() && out.get("viewer").is_none(), "{out}");
    assert!(out["options"].as_array().expect("o").iter().all(|o| o.get("voteCount").is_none()));
    assert_eq!((out["question"].as_str(), out["options"][2]["text"].as_str(), out["options"][2]["index"].as_i64()), (Some("Which?"), Some("blue"), Some(2)));

    let carol = w.view(&uri, Some(CAROL)).await.expect("carol");
    assert!(carol.get("totalVotes").is_none(), "Carol has not voted: {carol}");
    assert_eq!(carol["viewer"], json!({"isCreator": false}));

    let alice = w.view(&uri, Some(ALICE)).await.expect("alice");
    assert_eq!((alice["totalVotes"].as_i64(), &alice["viewer"]), (Some(1), &json!({"isCreator": true})));
    assert_eq!(w.counts(&uri).await, [0, 1, 0]);

    let bob = w.view(&uri, Some(BOB)).await.expect("bob");
    assert_eq!((bob["totalVotes"].as_i64(), &bob["viewer"]), (Some(1), &json!({"isCreator": false, "votedOptions": [1]})));
    for v in [&out, &carol, &alice, &bob] {
        let text = v.to_string();
        assert!(!text.contains(BOB) && !text.contains(CAROL), "no voter is named: {text}");
    }

    // Carol votes: now she sees them too.
    w.vote(CAROL, &uri, Some(2)).await;
    assert_eq!(w.view(&uri, Some(CAROL)).await.expect("carol")["totalVotes"], 2);
    assert_eq!(w.counts(&uri).await, [0, 1, 1]);
}

/// Before the end: the latest version counts, an invalid change or a
/// delete withdraws the vote (and access to the counts), and a vote back
/// counts again.
#[tokio::test]
async fn before_the_end_the_latest_vote_counts() {
    let Some(w) = World::new("polls_before_end").await else { return };
    let uri = poll_uri("3kpoll2222223");
    w.learn(&uri, &poll_value(&["a", "b"])).await;
    w.vote(BOB, &uri, Some(0)).await;
    w.vote(BOB, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [0, 1], "changed");
    w.vote(BOB, &uri, Some(2)).await;
    assert_eq!(w.counts(&uri).await, [0, 0], "out of range: withdrawn");
    w.vote(BOB, &uri, Some(0)).await;
    assert_eq!(w.counts(&uri).await, [1, 0]);
    w.vote(BOB, &uri, None).await;
    assert_eq!(w.counts(&uri).await, [0, 0], "deleted: withdrawn");
    assert!(w.view(&uri, Some(BOB)).await.expect("bob").get("totalVotes").is_none(), "no vote, no counts");
    // A vote naming another poll at this key, or at another key, or in a
    // space that is not the voter's own only-me space, never counts.
    let (space, _) = &w.own[BOB];
    w.host.put(space, BOB, NSID_VOTE, &vote_rkey(&uri), &vote(&poll_uri("3kother222222"), 0));
    w.host.put(space, BOB, NSID_VOTE, &vote_rkey("at://elsewhere"), &vote(&uri, 0));
    w.sync(BOB).await;
    w.host.put(&w.group, BOB, NSID_VOTE, &vote_rkey(&uri), &vote(&uri, 1));
    assert_eq!(w.u.sync_one(w.gid, false).await.expect("sync"), Synced::Done);
    assert_eq!(w.counts(&uri).await, [0, 0]);
}

/// After the end (here an early close): a change or a delete leaves the
/// count as it was, a new vote does not count, and everyone sees the
/// counts. A close is final, and options and `endsAt` never change.
#[tokio::test]
async fn after_the_end_nothing_changes_the_count() {
    let Some(w) = World::new("polls_after_end").await else { return };
    let uri = poll_uri("3kpoll2222224");
    let open = poll_value(&["a", "b", "c"]);
    w.learn(&uri, &open).await;
    w.vote(BOB, &uri, Some(0)).await;
    w.vote(CAROL, &uri, Some(2)).await;
    let mut closed = open.clone();
    closed["closedAt"] = json!(Utc::now().to_rfc3339());
    w.learn(&uri, &closed).await;
    w.vote(BOB, &uri, Some(1)).await;
    w.vote(CAROL, &uri, None).await;
    w.vote(DAVE, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [1, 0, 1], "frozen at the close");
    let out = w.view(&uri, None).await.expect("signed out");
    let ends = out["endsAt"].clone();
    assert_eq!(out["totalVotes"], 2, "ended: counts for everyone");
    assert!(out.get("closedAt").is_some());
    assert!(w.view(&uri, Some(DAVE)).await.expect("dave")["viewer"].get("votedOptions").is_none(), "a late vote is not Dave's counted vote");
    // A later version reopening it, renumbering its options or moving its
    // end changes nothing.
    let mut changed = poll_value(&["x", "y"]);
    changed["createdAt"] = open["createdAt"].clone();
    w.learn(&uri, &changed).await;
    let again = w.view(&uri, None).await.expect("still closed");
    assert_eq!((again["options"][0]["text"].as_str(), &again["endsAt"]), (Some("a"), &ends));
    assert!(again.get("closedAt").is_some() && again["totalVotes"] == 2);
    assert_eq!(w.counts(&uri).await, [1, 0, 1]);
    // Re-settling the poll later changes nothing either.
    w.learn(&uri, &closed).await;
    assert_eq!(w.counts(&uri).await, [1, 0, 1]);
}

/// A backdated `closedAt` closes the poll no earlier than the last time
/// Prism saw it open, so it erases no vote.
#[tokio::test]
async fn a_backdated_close_erases_no_vote() {
    let Some(w) = World::new("polls_backdated_close").await else { return };
    let uri = poll_uri("3kpoll2222225");
    let open = poll_value(&["a", "b"]);
    w.learn(&uri, &open).await;
    w.vote(BOB, &uri, Some(1)).await;
    w.learn(&uri, &open).await;
    let mut backdated = open.clone();
    backdated["closedAt"] = open["createdAt"].clone();
    w.learn(&uri, &backdated).await;
    assert_eq!(w.counts(&uri).await, [0, 1]);
}

/// A vote synced before Prism knew its poll counts by its own sighting
/// once the poll is learned; a deleted poll is left out; a purged voter's
/// votes go; a deleted only-me space withdraws its owner's votes.
#[tokio::test]
async fn late_polls_purges_and_deleted_spaces() {
    let Some(w) = World::new("polls_late_and_purged").await else { return };
    let uri = poll_uri("3kpoll2222226");
    w.vote(BOB, &uri, Some(1)).await;
    w.vote(CAROL, &uri, Some(0)).await;
    assert!(w.view(&uri, Some(BOB)).await.is_none(), "unknown: left out");
    w.learn(&uri, &poll_value(&["a", "b"])).await;
    assert_eq!(w.counts(&uri).await, [1, 1], "counted at their own sightings");

    let mut tx = w.u.pool.begin().await.expect("tx");
    polls::purge_account(&mut tx, CAROL).await.expect("purge");
    tx.commit().await.expect("commit");
    assert_eq!(w.counts(&uri).await, [0, 1]);

    let (_, id) = &w.own[BOB];
    w.u.delete_space(*id).await.expect("delete");
    assert_eq!(w.counts(&uri).await, [0, 0], "deleted before the end: withdrawn");

    polls::forget(&w.u.pool, &uri).await.expect("forget");
    assert!(w.view(&uri, Some(ALICE)).await.is_none(), "deleted: left out");
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_poll_votes").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(left, 0, "its votes went with it");
}

/// A poll source that answers from a table and counts its reads.
#[derive(Default)]
struct Fake {
    answers: Mutex<HashMap<String, Read>>,
    reads: Mutex<Vec<String>>,
}

#[async_trait]
impl PollSource for Fake {
    async fn read(&self, _req: &Requester, uri: &str) -> Read {
        self.reads.lock().expect("reads").push(uri.to_string());
        self.answers.lock().expect("answers").get(uri).cloned().unwrap_or(Read::Failed)
    }
}

/// `getPolls`' reads: an unknown poll is read and stored; a fresh one is
/// not read again; a failed read keeps the stored poll; a poll that is
/// gone or not a poll by the spec is forgotten.
#[tokio::test]
async fn polls_are_read_on_demand() {
    let Some(w) = World::new("polls_read_on_demand").await else { return };
    let pool = &w.u.pool;
    let fake = Arc::new(Fake::default());
    let source: Arc<dyn PollSource> = fake.clone();
    let req = Requester::test();
    let (good, bad) = (poll_uri("3kpoll2222227"), poll_uri("3kpoll2222228"));
    fake.answers.lock().expect("a").insert(good.clone(), Read::Found("bafygood".into(), poll_value(&["a", "b"])));
    fake.answers.lock().expect("a").insert(bad.clone(), Read::Found("bafybad".into(), poll_value(&["only"])));
    let uris = [good.clone(), bad.clone()];
    polls::refresh(pool, &source, &req, &uris, &HashMap::new(), Utc::now()).await.expect("refresh");
    let got = polls::views(pool, &uris, None, &HashSet::new(), &HashMap::new(), Utc::now()).await.expect("views");
    assert_eq!(got.len(), 1, "the invalid one is left out");
    assert_eq!((got[0]["uri"].as_str(), got[0]["cid"].as_str()), (Some(good.as_str()), Some("bafygood")));

    // Fresh: not read again. Stale and failing: kept.
    fake.answers.lock().expect("a").insert(good.clone(), Read::Failed);
    fake.reads.lock().expect("r").clear();
    let held = stored_map(pool, &good).await;
    polls::refresh(pool, &source, &req, std::slice::from_ref(&good), &held, Utc::now()).await.expect("refresh");
    assert!(fake.reads.lock().expect("r").is_empty(), "fresh");
    polls::refresh(pool, &source, &req, std::slice::from_ref(&good), &HashMap::new(), Utc::now()).await.expect("refresh");
    assert_eq!(polls::views(pool, std::slice::from_ref(&good), None, &HashSet::new(), &HashMap::new(), Utc::now()).await.expect("v").len(), 1, "a failed read keeps it");
    // Gone: forgotten.
    fake.answers.lock().expect("a").insert(good.clone(), Read::Gone);
    polls::refresh(pool, &source, &req, std::slice::from_ref(&good), &HashMap::new(), Utc::now()).await.expect("refresh");
    assert!(polls::views(pool, std::slice::from_ref(&good), None, &HashSet::new(), &HashMap::new(), Utc::now()).await.expect("v").is_empty());
    // Hidden by moderation: left out.
    fake.answers.lock().expect("a").insert(good.clone(), Read::Found("bafygood".into(), poll_value(&["a", "b"])));
    polls::refresh(pool, &source, &req, std::slice::from_ref(&good), &HashMap::new(), Utc::now()).await.expect("refresh");
    let hidden: HashSet<String> = [ALICE.to_string()].into_iter().collect();
    assert!(polls::views(pool, std::slice::from_ref(&good), None, &hidden, &HashMap::new(), Utc::now()).await.expect("v").is_empty(), "a taken-down author");
}

/// The stored poll at `uri`, as `refresh` takes it: fetched just now.
async fn stored_map(pool: &sqlx::PgPool, uri: &str) -> HashMap<String, polls::StoredPoll> {
    polls::stored_polls(pool, &[uri.to_string()]).await.expect("stored")
}

/// `uris`: 1 to 25 poll URIs, deduplicated in order.
#[test]
fn the_uris_parameter() {
    let q = |s: &str| polls::uris_of(&crate::xrpc::auth::Params::parse(Some(s)));
    let a = poll_uri("3ka");
    let got = q(&format!("uris={a}&uris={a}")).expect("ok");
    assert_eq!(got, std::slice::from_ref(&a));
    assert!(q("").is_err());
    assert!(q("uris=at://did:plc:x/app.bsky.feed.like/1").is_err());
    // A post that may carry an inline poll: kryphocron, a Private
    // account's alias.
    assert!(q(&format!("uris=at://{ALICE}/tools.kryphocron.feed.postPrivate/3k")).is_ok());
    assert!(q(&format!("uris=at://{ALICE}/app.bsky.feed.post/3k")).is_ok());
    let many: Vec<String> = (0..26).map(|i| format!("uris={}", poll_uri(&format!("3k{i}")))).collect();
    assert!(q(&many.join("&")).is_err());
}

const UMBRAE_POST: &str = "tools.umbrae.post";

/// A group post carrying a poll inline, open for a day.
fn inline_post(options: &[&str]) -> Value {
    let now = Utc::now();
    json!({
        "$type": UMBRAE_POST,
        "text": "vote please",
        "createdAt": now.to_rfc3339(),
        polls::POLL_KEY: {
            "question": "Which?",
            "options": options.iter().map(|t| json!({"text": t})).collect::<Vec<_>>(),
            "createdAt": now.to_rfc3339(),
            "endsAt": (now + chrono::TimeDelta::days(1)).to_rfc3339(),
        },
    })
}

impl World {
    async fn sync_group(&self) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// `getPolls`' answer on `uri` for `viewer` (`None`: signed out), by
    /// its inline path: the viewer's read, then the voters'. Signed in, it
    /// is `app.nearhorizon.umbrae.getPolls`' answer, and the GET's must
    /// match it.
    async fn inline_view(&self, uri: &str, viewer: Option<&str>) -> Option<Value> {
        let uris = [uri.to_string()];
        let inline = match viewer {
            Some(v) => {
                let cids = super::super::routes::readable_post_cids(&self.u, v, true, &uris).await.expect("read");
                polls::eligible(&self.u.pool, v, &cids, Some(&self.u), None).await.expect("eligible")
            }
            None => HashMap::new(),
        };
        let view = polls::views(&self.u.pool, &uris, viewer, &HashSet::new(), &inline, Utc::now()).await.expect("views").pop();
        if let Some(v) = viewer {
            let direct = super::super::routes::poll_views(&self.u, v, &uris).await.expect("direct").pop();
            assert_eq!(direct, view, "umbrae.getPolls answers as getPolls does");
        }
        view
    }

    async fn inline_counts(&self, uri: &str, viewer: &str) -> Vec<i64> {
        let v = self.inline_view(uri, Some(viewer)).await.expect("a poll");
        v["options"].as_array().expect("options").iter().map(|o| o["voteCount"].as_i64().expect("count")).collect()
    }
}

/// An inline poll on a group post: served only to someone the post's read
/// shows it to, exactly as a missing poll otherwise; its votes count only
/// while their voters may see the post, rechecked at each read; frozen at
/// the post's first sighting.
#[tokio::test]
async fn inline_polls_follow_the_posts_read_rule() {
    let Some(w) = World::new("polls_inline_umbrae").await else { return };
    super::serving::people(&w.u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
    let cid = w.host.put(&w.group, ALICE, UMBRAE_POST, &super::super::fake::tid(500), &inline_post(&["a", "b"]));
    w.sync_group().await;
    let uri = w.group.record(ALICE, UMBRAE_POST, &super::super::fake::tid(500)).expect("uri").to_string();
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_inline_polls WHERE uri = $1 AND tier = 'umbrae'").bind(&uri).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(held, 1, "kept at the post's address");

    // Bob and Carol are in the group; Dave never was.
    w.vote(BOB, &uri, Some(0)).await;
    w.vote(CAROL, &uri, Some(1)).await;
    w.vote(DAVE, &uri, Some(1)).await;
    let bob = w.inline_view(&uri, Some(BOB)).await.expect("Bob sees it");
    assert_eq!((bob["cid"].as_str(), bob["question"].as_str(), &bob["viewer"]), (Some(cid.to_string().as_str()), Some("Which?"), &json!({"isCreator": false, "votedOptions": [0]})));
    assert_eq!(w.inline_counts(&uri, BOB).await, [1, 1], "Dave's vote never counts");
    assert_eq!(w.inline_counts(&uri, ALICE).await, [1, 1], "the creator sees the same");

    // Someone who can't see the post, and a signed-out caller, get exactly
    // what a post that does not exist gives: nothing.
    let missing = w.group.record(ALICE, UMBRAE_POST, &super::super::fake::tid(501)).expect("uri").to_string();
    assert_eq!(w.inline_view(&missing, Some(DAVE)).await, None);
    assert_eq!(w.inline_view(&uri, Some(DAVE)).await, None, "Dave voted, and still sees nothing");
    assert_eq!(w.inline_view(&uri, None).await, None);
    assert_eq!(w.inline_view(&missing, Some(BOB)).await, None);

    // Carol leaves the group: her vote stops counting at the next read.
    w.host.delete(&w.group, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(CAROL));
    w.sync_group().await;
    assert_eq!(w.inline_counts(&uri, BOB).await, [1, 0]);
    assert_eq!(w.inline_view(&uri, Some(CAROL)).await, None, "and she no longer sees the poll");

    // An edited post edits its poll while it runs; Bob's
    // vote keeps its index.
    w.host.put(&w.group, ALICE, UMBRAE_POST, &super::super::fake::tid(500), &inline_post(&["x", "y", "z"]));
    w.sync_group().await;
    let again = w.inline_view(&uri, Some(BOB)).await.expect("still there");
    assert_eq!(again["options"].as_array().map(Vec::len), Some(3));
    assert_eq!((again["options"][0]["text"].as_str(), again.get("editedAt").is_some()), (Some("x"), true));
    assert_eq!(w.inline_counts(&uri, BOB).await, [1, 0, 0]);

    // Bob withdraws before the end: Alice now sees none.
    w.vote(BOB, &uri, None).await;
    assert_eq!(w.inline_counts(&uri, ALICE).await, [0, 0, 0]);
    for v in [&bob, &again] {
        assert!(!v.to_string().contains(CAROL) && !v.to_string().contains(DAVE), "no voter is named");
    }
}

/// A poll created an hour ago, open for a day from now.
fn poll_since(created: chrono::DateTime<Utc>, options: Value) -> Value {
    json!({
        "$type": NSID_POLL,
        "question": "Which?",
        "options": options,
        "createdAt": created.to_rfc3339(),
        "endsAt": (Utc::now() + chrono::TimeDelta::days(1)).to_rfc3339(),
    })
}

/// Each new version while the poll runs is taken (question,
/// wording, an added option, a removed one); a vote for a removed option
/// is withdrawn and the others keep their index; `editedAt` and `removed`
/// are served; an invalid version is ignored; an `endsAt` moved earlier
/// is clamped to the last open sighting, so votes already cast stand.
#[tokio::test]
async fn edits_take_each_new_version() {
    let Some(w) = World::new("polls_edits").await else { return };
    let uri = poll_uri("3kpoll2222229");
    let created = Utc::now() - chrono::TimeDelta::hours(1);
    let first = poll_since(created, json!([{"text": "a"}, {"text": "b"}, {"text": "c"}]));
    w.learn(&uri, &first).await;
    assert!(w.view(&uri, None).await.expect("poll").get("editedAt").is_none(), "not edited yet");
    w.vote(BOB, &uri, Some(2)).await;
    w.vote(CAROL, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [0, 1, 1]);

    // Reworded, "c" removed in place, "d" added at the end.
    let mut edited = poll_since(created, json!([{"text": "a"}, {"text": "bee"}, {"text": "c", "removed": true}, {"text": "d"}]));
    edited["question"] = json!("Which one?");
    w.learn(&uri, &edited).await;
    let v = w.view(&uri, Some(ALICE)).await.expect("poll");
    assert_eq!(v["question"], "Which one?");
    assert!(v.get("editedAt").is_some());
    assert_eq!(v["options"][1]["text"], "bee");
    assert_eq!(v["options"][2], json!({"index": 2, "text": "c", "removed": true, "voteCount": 0}));
    assert_eq!(w.counts(&uri).await, [0, 1, 0, 0], "Bob's vote for the removed option is withdrawn");
    assert!(w.view(&uri, Some(BOB)).await.expect("bob")["viewer"].get("votedOptions").is_none());
    // Bob votes again, for the new option.
    w.vote(BOB, &uri, Some(3)).await;
    assert_eq!(w.counts(&uri).await, [0, 1, 0, 1]);
    // A vote for the removed index stays withdrawn.
    w.vote(DAVE, &uri, Some(2)).await;
    assert_eq!(w.counts(&uri).await, [0, 1, 0, 1]);

    // Invalid versions are refused by the check: one live option, two
    // live options worded alike, an end past 7 days of `createdAt`.
    assert!(check(&poll_since(created, json!([{"text": "a"}, {"text": "b", "removed": true}]))).is_none());
    assert!(check(&poll_since(created, json!([{"text": "a"}, {"text": "a "}, {"text": "a", "removed": true}]))).is_none());
    assert!(check(&poll_since(created, json!([{"text": "a"}, {"text": "b"}, {"text": "a", "removed": true}]))).is_some(), "a removed option may repeat a live one");
    let mut late = edited.clone();
    late["endsAt"] = json!((created + chrono::TimeDelta::days(8)).to_rfc3339());
    assert!(check(&late).is_none());

    // Seen open again, then moved to end before that sighting: the end is
    // clamped to the last open sighting, and the votes stand.
    w.learn(&uri, &edited).await;
    let mut sooner = edited.clone();
    sooner["endsAt"] = json!((created + chrono::TimeDelta::minutes(10)).to_rfc3339());
    w.learn(&uri, &sooner).await;
    let ended = w.view(&uri, None).await.expect("ended");
    assert_eq!(ended["totalVotes"], 2, "ended, and nothing lost");
    let ends: chrono::DateTime<Utc> = ended["endsAt"].as_str().and_then(|s| s.parse().ok()).expect("endsAt");
    assert!(ends > created + chrono::TimeDelta::minutes(30), "clamped, not backdated: {ends}");
    // Ended: a later version changes nothing.
    w.learn(&uri, &first).await;
    assert_eq!(w.view(&uri, None).await.expect("ended")["options"][1]["text"], "bee");
}

/// An edited hidden post carries `editedAt` (Prism's
/// sighting of the new version) and keeps its earlier versions, which only
/// a viewer of the post reads; an earlier version's `reply` and `embed`
/// are left out.
#[tokio::test]
async fn hidden_posts_keep_their_versions() {
    let Some(w) = World::new("edits_umbrae_versions").await else { return };
    super::serving::people(&w.u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
    let rkey = super::super::fake::tid(600);
    let first = json!({"$type": UMBRAE_POST, "text": "first", "createdAt": Utc::now().to_rfc3339(), "embed": {"$type": "app.bsky.embed.external", "external": {"uri": "https://example.com", "title": "t", "description": "d"}}});
    let first_cid = w.host.put(&w.group, ALICE, UMBRAE_POST, &rkey, &first);
    w.sync_group().await;
    let uri = w.group.record(ALICE, UMBRAE_POST, &rkey).expect("uri").to_string();
    let posts = w.u.posts(BOB, std::slice::from_ref(&uri)).await.expect("posts");
    assert!(posts["posts"][0].get("editedAt").is_none(), "not edited yet");
    let none = w.u.post_versions(BOB, &uri).await.expect("versions");
    assert_eq!(none["posts"].as_array().map(Vec::len), Some(1), "only the post itself");

    let second = json!({"$type": UMBRAE_POST, "text": "second", "createdAt": first["createdAt"]});
    w.host.put(&w.group, ALICE, UMBRAE_POST, &rkey, &second);
    w.sync_group().await;
    let posts = w.u.posts(BOB, std::slice::from_ref(&uri)).await.expect("posts");
    assert!(posts["posts"][0]["editedAt"].is_string(), "{posts}");
    let versions = w.u.post_versions(BOB, &uri).await.expect("versions");
    let list = versions["posts"].as_array().expect("posts");
    assert_eq!(list.len(), 2);
    assert_eq!((&list[0]["record"]["text"], &list[1]["record"]["text"]), (&json!("second"), &json!("first")));
    assert_eq!(list[1]["cid"], first_cid.to_string());
    assert!(list[1]["record"].get("embed").is_none() && list[1]["replacedAt"].is_string());
    // Dave isn't in the group: nothing, as for a missing post.
    assert_eq!(w.u.post_versions(DAVE, &uri).await.expect("versions"), json!({"posts": []}));
}

impl World {
    /// `who` writes a vote with `options` as given, and syncs.
    async fn vote_options(&self, who: &str, uri: &str, options: Value) {
        let (space, _) = &self.own[who];
        let mut v = vote(uri, 0);
        v["options"] = options;
        self.host.put(space, who, NSID_VOTE, &vote_rkey(uri), &v);
        self.sync(who).await;
    }
}

/// A multi-select poll counts each chosen option and
/// `totalVotes` counts people; an unsorted vote, or several options on a
/// single-choice poll, is no vote; `resultVisibility` decides who besides
/// the author sees counts; `votedOptions` is the viewer's own; the two
/// settings are fixed once posted.
#[tokio::test]
async fn v2_multi_select_and_result_visibility() {
    let Some(w) = World::new("polls_v2").await else { return };
    let with = |vis: &str, multi: bool| {
        let mut v = poll_value(&["a", "b", "c"]);
        v["resultVisibility"] = json!(vis);
        v["multiSelect"] = json!(multi);
        v
    };
    // Multi-select, counts after the end only.
    let multi = poll_uri("3kpollv2aaaa2");
    w.learn(&multi, &with("afterEnd", true)).await;
    w.vote_options(BOB, &multi, json!([0, 2])).await;
    w.vote_options(CAROL, &multi, json!([2])).await;
    w.vote_options(DAVE, &multi, json!([2, 0])).await;
    let alice = w.view(&multi, Some(ALICE)).await.expect("author");
    assert_eq!((alice["totalVotes"].as_i64(), alice["multiSelect"].as_bool(), alice["resultVisibility"].as_str()), (Some(2), Some(true), Some("afterEnd")), "people, not choices: {alice}");
    assert_eq!(w.counts(&multi).await, [1, 0, 2]);
    let bob = w.view(&multi, Some(BOB)).await.expect("voter");
    assert!(bob.get("totalVotes").is_none() && bob["options"][0].get("voteCount").is_none(), "afterEnd: not before the end, even to a voter");
    assert_eq!(bob["viewer"]["votedOptions"], json!([0, 2]));
    assert!(w.view(&multi, Some(DAVE)).await.expect("dave")["viewer"].get("votedOptions").is_none(), "an unsorted vote is no vote");
    // Settings are fixed once posted: a later version can't open the counts.
    w.learn(&multi, &with("always", false)).await;
    let still = w.view(&multi, None).await.expect("poll");
    assert_eq!((still["resultVisibility"].as_str(), still["multiSelect"].as_bool()), (Some("afterEnd"), Some(true)));
    assert!(still.get("totalVotes").is_none());

    // Single choice, counts for everyone, live.
    let always = poll_uri("3kpollv2bbbb2");
    w.learn(&always, &with("always", false)).await;
    w.vote_options(BOB, &always, json!([0, 1])).await;
    w.vote_options(CAROL, &always, json!([1])).await;
    let anyone = w.view(&always, None).await.expect("poll");
    assert_eq!(anyone["totalVotes"], 1, "Bob's two options on a single-choice poll are no vote: {anyone}");
    assert_eq!(anyone["options"][1]["voteCount"], 1);

    // The author only, ever: not even once it ends.
    let mine = poll_uri("3kpollv2cccc2");
    let open = with("creatorOnly", false);
    w.learn(&mine, &open).await;
    w.vote_options(BOB, &mine, json!([1])).await;
    assert!(w.view(&mine, Some(BOB)).await.expect("bob").get("totalVotes").is_none(), "not to a voter");
    let mut closed = open.clone();
    closed["closedAt"] = json!(Utc::now().to_rfc3339());
    w.learn(&mine, &closed).await;
    assert!(w.view(&mine, None).await.expect("ended").get("totalVotes").is_none(), "not after the end");
    assert_eq!(w.view(&mine, Some(ALICE)).await.expect("author")["totalVotes"], 1);

    // afterVote (the default): a voter, or anyone once it ends.
    let default = poll_uri("3kpollv2dddd2");
    w.learn(&default, &poll_value(&["a", "b"])).await;
    w.vote_options(BOB, &default, json!([0])).await;
    assert_eq!(w.view(&default, Some(BOB)).await.expect("bob")["resultVisibility"], "afterVote");
    assert_eq!(w.view(&default, Some(BOB)).await.expect("bob")["totalVotes"], 1);
    assert!(w.view(&default, Some(CAROL)).await.expect("carol").get("totalVotes").is_none());
}

/// An account with no only-me space.
const EVE: &str = "did:plc:umbraeeveeeeeeeeeeeeeeeee";

/// A public vote op at `key`'s derived record key: `value` written, or
/// `None` deleted.
fn public_op(key: &str, value: Option<Value>) -> RawOp {
    let cid = value.as_ref().map(|v| format!("bafyvote{}", v["options"]));
    RawOp { action: if value.is_some() { Action::Create } else { Action::Delete }, collection: NSID_VOTE.into(), rkey: vote_rkey(key), cid, record: value }
}

impl World {
    /// `who` writes `value` as a public vote at `key`'s derived key (`None`:
    /// deletes it), seen from the firehose now.
    async fn public_at(&self, who: &str, key: &str, value: Option<Value>) {
        tokio::time::sleep(Duration::from_millis(5)).await;
        polls::observe_public_votes(&self.u.pool, who, &[public_op(key, value)], Utc::now()).await.expect("observe");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    /// `who` votes `option` in `uri` with a public record (`None`:
    /// withdraws).
    async fn public(&self, who: &str, uri: &str, option: Option<i64>) {
        self.public_at(who, uri, option.map(|o| vote(uri, o))).await;
    }

    async fn public_rows(&self, who: &str) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM nearhorizon_poll_votes_public WHERE voter = $1").bind(who).fetch_one(&self.u.pool).await.expect("n")
    }

    async fn voted(&self, uri: &str, who: &str) -> Option<Value> {
        self.view(uri, Some(who)).await.expect("poll")["viewer"].get("votedOptions").cloned()
    }
}

/// A public vote record counts and is the voter's own `votedOptions`; a
/// change counts the latest; a delete by a voter with no only-me space
/// withdraws at once. A vote naming anything but a poll record at its
/// derived key never counts: an inline poll's post (kryphocron, an
/// `at:space` post, a Private account's alias), or a mismatched key; one
/// at a held vote's key naming another poll withdraws that vote.
#[tokio::test]
async fn public_votes_count_change_and_withdraw() {
    let Some(w) = World::new("polls_public_votes").await else { return };
    let uri = poll_uri("3kpollpub2222");
    w.learn(&uri, &poll_value(&["a", "b", "c"])).await;
    w.public(EVE, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [0, 1, 0]);
    let eve = w.view(&uri, Some(EVE)).await.expect("eve");
    assert_eq!((eve["totalVotes"].as_i64(), &eve["viewer"]), (Some(1), &json!({"isCreator": false, "votedOptions": [1]})));
    w.public(EVE, &uri, Some(2)).await;
    assert_eq!(w.counts(&uri).await, [0, 0, 1], "changed");
    w.public(EVE, &uri, None).await;
    assert_eq!(w.counts(&uri).await, [0, 0, 0], "deleted, no only-me space: withdrawn at once");
    assert_eq!(w.voted(&uri, EVE).await, None);

    // Inline polls' addresses never take a public vote.
    let kryphocron = format!("at://{ALICE}/tools.kryphocron.feed.postPrivate/3kinline2222");
    let alias = format!("at://{ALICE}/app.bsky.feed.post/3kinline2222");
    let space_post = w.group.record(ALICE, UMBRAE_POST, &super::super::fake::tid(700)).expect("uri").to_string();
    for inline in [&kryphocron, &alias, &space_post] {
        w.public(EVE, inline, Some(0)).await;
    }
    // A poll record's vote at another poll's key.
    w.public_at(EVE, "at://elsewhere", Some(vote(&uri, 0))).await;
    assert_eq!(w.public_rows(EVE).await, 1, "only the deleted vote's row is held");
    assert_eq!(w.counts(&uri).await, [0, 0, 0]);

    // A version at the poll's key naming another poll withdraws the vote.
    w.public(EVE, &uri, Some(0)).await;
    assert_eq!(w.counts(&uri).await, [1, 0, 0]);
    w.public_at(EVE, &uri, Some(vote(&poll_uri("3kpollother22"), 0))).await;
    assert_eq!(w.counts(&uri).await, [0, 0, 0]);
}

/// A public vote seen before its poll was read counts once the poll is
/// stored; one seen after the end never counts; a counted one changed or
/// deleted after the end stands.
#[tokio::test]
async fn public_votes_and_the_end() {
    let Some(w) = World::new("polls_public_end").await else { return };
    let uri = poll_uri("3kpollpub2223");
    w.public(EVE, &uri, Some(1)).await;
    assert!(w.view(&uri, Some(EVE)).await.is_none(), "unknown: left out");
    let open = poll_value(&["a", "b"]);
    w.learn(&uri, &open).await;
    assert_eq!(w.counts(&uri).await, [0, 1], "counted once the poll is stored");

    let mut closed = open.clone();
    closed["closedAt"] = json!(Utc::now().to_rfc3339());
    w.learn(&uri, &closed).await;
    w.public(EVE, &uri, Some(0)).await;
    assert_eq!(w.counts(&uri).await, [0, 1], "a change after the end");
    w.public(EVE, &uri, None).await;
    assert_eq!(w.counts(&uri).await, [0, 1], "a delete after the end");
    polls::sweep_moves(&w.u.pool, Utc::now() + polls::MOVE_GRACE + chrono::TimeDelta::minutes(1)).await.expect("sweep");
    assert_eq!(w.counts(&uri).await, [0, 1], "and swept");
    w.public(CAROL, &uri, Some(0)).await;
    assert_eq!(w.counts(&uri).await, [0, 1], "a vote after the end");
    assert_eq!(w.voted(&uri, CAROL).await, None);
}

/// A voter with both an only-me space vote and a public one is counted
/// once, by the space's.
#[tokio::test]
async fn space_vote_wins_over_public() {
    let Some(w) = World::new("polls_public_and_space").await else { return };
    let uri = poll_uri("3kpollpub2224");
    w.learn(&uri, &poll_value(&["a", "b"])).await;
    w.public(BOB, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [0, 1]);
    w.vote(BOB, &uri, Some(0)).await;
    assert_eq!(w.counts(&uri).await, [1, 0], "the space's");
    assert_eq!(w.view(&uri, Some(ALICE)).await.expect("poll")["totalVotes"], 1);
    w.public(BOB, &uri, Some(1)).await;
    assert_eq!(w.counts(&uri).await, [1, 0], "a later public change doesn't count over it");
    assert_eq!(w.voted(&uri, BOB).await, Some(json!([0])));
}

/// A move into the voter's only-me space, the copy first then the delete,
/// or the delete first then the copy within the grace: the count never
/// dips. Deleted with no copy, the vote is withdrawn after the grace.
#[tokio::test]
async fn moves_keep_the_vote() {
    let Some(w) = World::new("polls_public_moves").await else { return };
    let (a, b, c) = (poll_uri("3kpollmove222"), poll_uri("3kpollmove223"), poll_uri("3kpollmove224"));
    for uri in [&a, &b, &c] {
        w.learn(uri, &poll_value(&["a", "b"])).await;
    }
    // Copy first.
    w.public(BOB, &a, Some(1)).await;
    w.vote(BOB, &a, Some(1)).await;
    assert_eq!(w.counts(&a).await, [0, 1]);
    w.public(BOB, &a, None).await;
    assert_eq!(w.counts(&a).await, [0, 1]);

    // Delete first, the copy within the grace.
    w.public(CAROL, &b, Some(1)).await;
    w.public(CAROL, &b, None).await;
    assert_eq!(w.counts(&b).await, [0, 1], "held while it moves");
    polls::sweep_moves(&w.u.pool, Utc::now()).await.expect("sweep");
    assert_eq!(w.counts(&b).await, [0, 1], "not due yet");
    w.vote(CAROL, &b, Some(1)).await;
    assert_eq!(w.counts(&b).await, [0, 1]);

    // Deleted with no copy.
    w.public(DAVE, &c, Some(0)).await;
    w.public(DAVE, &c, None).await;
    assert_eq!(w.counts(&c).await, [1, 0], "held while it may move");

    let later = Utc::now() + polls::MOVE_GRACE + chrono::TimeDelta::minutes(1);
    assert_eq!(polls::sweep_moves(&w.u.pool, later).await.expect("sweep"), 3);
    assert_eq!(w.counts(&a).await, [0, 1]);
    assert_eq!(w.counts(&b).await, [0, 1]);
    assert_eq!(w.counts(&c).await, [0, 0], "no copy after the grace: withdrawn");
    for who in [BOB, CAROL, DAVE] {
        assert_eq!(w.public_rows(who).await, 0, "deleted rows go after the grace");
    }
}

/// The writer keeps public votes whatever the indexing scope: an account
/// in no set, its op skipped as unindexed, still votes. A purged account's
/// public votes go.
#[tokio::test]
async fn public_votes_are_scope_independent() {
    let Some(w) = World::new("polls_public_scope").await else { return };
    let uri = poll_uri("3kpollpub2225");
    w.learn(&uri, &poll_value(&["a", "b"])).await;
    let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000);
    let writer = Writer::new(w.u.pool.clone(), scope, Arc::new(KryphocronPrivateTier));
    let options = ApplyOptions { advance_applied_rev: true, dead_letter_readiness: true, attempts: 1, live: true, subscription_rules: true, source: WriteSource::Firehose };
    let report = writer.apply(EVE, &super::super::fake::tid(1), &[public_op(&uri, Some(vote(&uri, 1)))], options).await.expect("apply");
    assert_eq!(report.outcomes, [OpOutcome::Skipped("unindexed")]);
    assert_eq!(w.counts(&uri).await, [0, 1]);
    // Applied again: the first sighting stands.
    let seen = |p: sqlx::PgPool| async move { sqlx::query_scalar::<_, chrono::DateTime<Utc>>("SELECT seen_at FROM nearhorizon_poll_votes_public").fetch_one(&p).await.expect("row") };
    let first = seen(w.u.pool.clone()).await;
    writer.apply(EVE, &super::super::fake::tid(1), &[public_op(&uri, Some(vote(&uri, 1)))], options).await.expect("apply");
    assert_eq!(seen(w.u.pool.clone()).await, first);

    let mut tx = w.u.pool.begin().await.expect("tx");
    polls::purge_account(&mut tx, EVE).await.expect("purge");
    tx.commit().await.expect("commit");
    assert_eq!(w.counts(&uri).await, [0, 0]);
    assert_eq!(w.public_rows(EVE).await, 0);
}

impl World {
    /// `who`'s public poll notifications, as `listNotifications` gives them
    /// (no moderation hides any here).
    async fn poll_feed(&self, who: &str) -> Vec<Value> {
        let rows = poll_notices::public_rows(&self.u.pool, who, None, 50).await.expect("rows");
        let seen = poll_notices::public_seen(&self.u.pool, who).await.expect("seen");
        poll_notices::public_items(&rows, &HashSet::new(), seen)
    }

    /// The reasons of `who`'s public poll notifications on `uri`, newest
    /// first.
    async fn poll_reasons(&self, who: &str, uri: &str) -> Vec<String> {
        self.poll_feed(who).await.iter().filter(|i| i["poll"] == uri).map(|i| i["reason"].as_str().unwrap_or_default().to_string()).collect()
    }

    async fn poll_unread(&self, who: &str) -> usize {
        let rows = poll_notices::public_unread_rows(&self.u.pool, who).await.expect("rows");
        poll_notices::public_items(&rows, &HashSet::new(), None).len()
    }

    /// `who`'s item of `reason` on `uri` in the public feed.
    async fn poll_item(&self, who: &str, uri: &str, reason: &str) -> Option<Value> {
        self.poll_feed(who).await.into_iter().find(|i| i["poll"] == uri && i["reason"] == reason)
    }
}

/// `poll-vote`: to the author alone, one group per poll while unread
/// counting new voters (public and space voters alike), a changed vote and
/// the author's own adding nothing; a vote after the author saw the group
/// starts a new one; nothing after the end; and no item names a voter or
/// carries anything of one.
#[tokio::test]
async fn poll_vote_notifications_group_and_name_no_one() {
    let Some(w) = World::new("poll_notices_votes").await else { return };
    let uri = poll_uri("3kpollnote221");
    let open = poll_value(&["a", "b"]);
    w.learn(&uri, &open).await;
    w.public(EVE, &uri, Some(0)).await;
    w.vote(BOB, &uri, Some(1)).await;
    w.public(EVE, &uri, Some(1)).await;
    w.public(ALICE, &uri, Some(0)).await;
    let feed = w.poll_feed(ALICE).await;
    assert_eq!(feed.len(), 1, "{feed:?}");
    let item = &feed[0];
    assert_eq!((item["reason"].as_str(), item["voterCount"].as_i64(), item["isRead"].as_bool()), (Some("poll-vote"), Some(2), Some(false)), "{item}");
    assert_eq!((item["poll"].as_str(), item["reasonSubject"].as_str(), item["uri"].as_str()), (Some(uri.as_str()), Some(uri.as_str()), Some(uri.as_str())), "no post known: the poll");
    assert_eq!(item["question"], "Which?");
    assert!(item.get("isCreator").is_none() && item.get("author").is_none() && item.get("voters").is_none(), "{item}");
    let keys: Vec<&String> = item.as_object().expect("object").keys().collect();
    assert_eq!(keys.len(), 8, "uri, reason, reasonSubject, poll, question, voterCount, isRead, indexedAt: {keys:?}");
    for who in [BOB, EVE, CAROL, DAVE] {
        assert!(!item.to_string().contains(who), "no voter's DID: {item}");
    }
    assert!(w.poll_feed(EVE).await.is_empty() && w.poll_feed(BOB).await.is_empty(), "a voter is told nothing of a vote");
    assert_eq!(w.poll_unread(ALICE).await, 1);

    // Seen: the next voter starts a new group.
    poll_notices::update_public_seen(&w.u.pool, ALICE, Utc::now()).await.expect("seen");
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(w.poll_unread(ALICE).await, 0);
    assert_eq!(w.poll_feed(ALICE).await[0]["isRead"], true);
    w.vote(CAROL, &uri, Some(0)).await;
    let item = w.poll_item(ALICE, &uri, "poll-vote").await.expect("item");
    assert_eq!((item["voterCount"].as_i64(), item["isRead"].as_bool()), (Some(1), Some(false)));
    assert_eq!(w.poll_unread(ALICE).await, 1);
    // Once per voter: Carol changing her vote adds nobody.
    w.vote(CAROL, &uri, Some(1)).await;
    assert_eq!(w.poll_item(ALICE, &uri, "poll-vote").await.expect("item")["voterCount"], 1);

    // After the end, nothing.
    let mut closed = open.clone();
    closed["closedAt"] = json!(Utc::now().to_rfc3339());
    w.learn(&uri, &closed).await;
    w.vote(DAVE, &uri, Some(0)).await;
    w.public("did:plc:umbraefrankffffffffffffff", &uri, Some(0)).await;
    assert_eq!(w.poll_item(ALICE, &uri, "poll-vote").await.expect("item")["voterCount"], 1);

    // A deleted poll takes its notifications.
    polls::forget(&w.u.pool, &uri).await.expect("forget");
    assert!(w.poll_feed(ALICE).await.is_empty());
}

/// `poll-ending` an hour before the end and `poll-ended` at it, to the
/// author (`isCreator`) and every counted voter, each once; no
/// `poll-ending` for a poll running under 2 hours; on an early close, the
/// voters alone are told it ended.
#[tokio::test]
async fn poll_ending_and_ended() {
    let Some(w) = World::new("poll_notices_ending").await else { return };
    let now = Utc::now();
    let timed = |created: chrono::DateTime<Utc>, ends: chrono::DateTime<Utc>| {
        let mut v = poll_value(&["a", "b"]);
        v["createdAt"] = json!(created.to_rfc3339());
        v["endsAt"] = json!(ends.to_rfc3339());
        v
    };
    let (long, short) = (poll_uri("3kpollnote222"), poll_uri("3kpollnote223"));
    w.learn(&long, &timed(now - chrono::TimeDelta::hours(1), now + chrono::TimeDelta::minutes(90))).await;
    w.learn(&short, &timed(now - chrono::TimeDelta::minutes(10), now + chrono::TimeDelta::minutes(70))).await;
    w.public(EVE, &long, Some(0)).await;
    w.vote(BOB, &long, Some(1)).await;
    w.vote(BOB, &short, Some(1)).await;
    let pool = &w.u.pool;
    let count = |reason: &'static str| async move { sqlx::query_scalar::<_, i64>("SELECT count(*) FROM nearhorizon_poll_notifications WHERE reason = $1").bind(reason).fetch_one(pool).await.expect("n") };

    poll_notices::sweep(pool, now).await.expect("sweep");
    assert_eq!(count("poll-ending").await, 0, "not yet");
    poll_notices::sweep(pool, now + chrono::TimeDelta::minutes(31)).await.expect("sweep");
    assert_eq!(count("poll-ending").await, 3, "the long poll's author and two voters; the short poll none");
    let alice = w.poll_item(ALICE, &long, "poll-ending").await.expect("author");
    assert_eq!((alice["isCreator"].as_bool(), alice["question"].as_str(), alice["poll"].as_str()), (Some(true), Some("Which?"), Some(long.as_str())));
    assert!(alice.get("voterCount").is_none());
    for who in [BOB, EVE] {
        assert_eq!(w.poll_item(who, &long, "poll-ending").await.expect("voter")["isCreator"], false);
    }
    assert!(w.poll_item(BOB, &short, "poll-ending").await.is_none(), "under 2 hours");
    poll_notices::sweep(pool, now + chrono::TimeDelta::minutes(40)).await.expect("sweep");
    assert_eq!(count("poll-ending").await, 3, "once");

    poll_notices::sweep(pool, now + chrono::TimeDelta::minutes(91)).await.expect("sweep");
    poll_notices::sweep(pool, now + chrono::TimeDelta::minutes(92)).await.expect("sweep");
    assert_eq!(count("poll-ended").await, 5, "both polls' authors and voters, once");
    assert_eq!(w.poll_item(ALICE, &long, "poll-ended").await.expect("author")["isCreator"], true);
    assert_eq!(w.poll_item(EVE, &long, "poll-ended").await.expect("voter")["isCreator"], false);
    assert_eq!(w.poll_reasons(BOB, &short).await, ["poll-ended"]);

    // Closed early: the voters are told, the author is not, and nothing
    // was ever ending.
    let early = poll_uri("3kpollnote225");
    let open = poll_value(&["a", "b"]);
    w.learn(&early, &open).await;
    w.vote(CAROL, &early, Some(0)).await;
    let mut closed = open.clone();
    closed["closedAt"] = json!(Utc::now().to_rfc3339());
    w.learn(&early, &closed).await;
    poll_notices::sweep(pool, Utc::now() + chrono::TimeDelta::seconds(1)).await.expect("sweep");
    assert_eq!(w.poll_reasons(CAROL, &early).await, ["poll-ended"]);
    assert_eq!(w.poll_reasons(ALICE, &early).await, ["poll-vote"]);
}

/// A post links its poll: a public post by the poll's own account carrying
/// a strongRef to it, kept whatever the indexing scope, the first post
/// winning; another account's post never; a deleted post's link goes, and
/// the notifications fall back to the poll.
#[tokio::test]
async fn posts_link_their_polls() {
    let Some(w) = World::new("poll_notices_links").await else { return };
    let uri = poll_uri("3kpollnote224");
    w.learn(&uri, &poll_value(&["a", "b"])).await;
    w.public(EVE, &uri, Some(0)).await;
    let scope = ScopeState::new(ScopeSets::default(), ScopePolicy::MembersAndOneHop, 10_000);
    let writer = Writer::new(w.u.pool.clone(), scope, Arc::new(KryphocronPrivateTier));
    let options = ApplyOptions { advance_applied_rev: true, dead_letter_readiness: true, attempts: 1, live: true, subscription_rules: true, source: WriteSource::Firehose };
    let post = |rkey: &str, target: &str| RawOp {
        action: Action::Create,
        collection: "app.bsky.feed.post".into(),
        rkey: rkey.into(),
        cid: Some("bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a".into()),
        record: Some(json!({"$type": "app.bsky.feed.post", "text": "vote", "createdAt": Utc::now().to_rfc3339(), polls::POLL_KEY: {"uri": target, "cid": "bafypoll"}})),
    };
    let subject = |w: &World| {
        let pool = w.u.pool.clone();
        async move {
            let rows = poll_notices::public_rows(&pool, ALICE, None, 50).await.expect("rows");
            poll_notices::public_items(&rows, &HashSet::new(), None)[0]["reasonSubject"].as_str().expect("subject").to_string()
        }
    };
    assert_eq!(subject(&w).await, uri, "no post: the poll");
    // Another account's post naming Alice's poll links nothing.
    writer.apply(BOB, &super::super::fake::tid(10), &[post("3kbobpost2222", &uri)], options).await.expect("apply");
    assert_eq!(subject(&w).await, uri);
    // Alice's, in no indexing set: linked; her second post doesn't replace it.
    writer.apply(ALICE, &super::super::fake::tid(11), &[post("3kalicepost22", &uri)], options).await.expect("apply");
    writer.apply(ALICE, &super::super::fake::tid(12), &[post("3kalicepost23", &uri)], options).await.expect("apply");
    let first = format!("at://{ALICE}/app.bsky.feed.post/3kalicepost22");
    assert_eq!(subject(&w).await, first);
    let item = w.poll_item(ALICE, &uri, "poll-vote").await.expect("item");
    assert_eq!((item["uri"].as_str(), item["poll"].as_str()), (Some(first.as_str()), Some(uri.as_str())));
    // Deleted: the link stays (no write per deleted post on the network).
    let delete = RawOp { action: Action::Delete, collection: "app.bsky.feed.post".into(), rkey: "3kalicepost22".into(), cid: None, record: None };
    writer.apply(ALICE, &super::super::fake::tid(13), &[delete], options).await.expect("apply");
    assert_eq!(subject(&w).await, first);
    // An account's purge drops its links and its notifications.
    writer.apply(ALICE, &super::super::fake::tid(14), &[post("3kalicepost24", &uri)], options).await.expect("apply");
    let mut tx = w.u.pool.begin().await.expect("tx");
    polls::purge_public_votes(&mut tx, ALICE).await.expect("purge");
    tx.commit().await.expect("commit");
    let links: i64 = sqlx::query_scalar("SELECT count(*) FROM nearhorizon_poll_links").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(links, 0);
    assert!(w.poll_feed(ALICE).await.is_empty());
}

impl World {
    /// `who`'s poll items in the Umbrae notification feed, by the direct
    /// read and by the merged one (which must agree).
    async fn umbrae_polls(&self, who: &str) -> Vec<Value> {
        let (page, _) = self.u.notifications(who, 50, None).await.expect("notifications");
        let direct: Vec<Value> = page.items.into_iter().filter(|i| i["reason"].as_str().is_some_and(|r| r.starts_with("poll-"))).collect();
        let (merged, _, _) = self.u.merged_notifications(who, None, 50, super::super::notification_routes::Places::default()).await.expect("merged");
        let merged: Vec<Value> = merged.into_iter().filter(|i| i["reason"].as_str().is_some_and(|r| r.starts_with("poll-"))).collect();
        assert_eq!(direct, merged, "both lists give the same items");
        direct
    }
}

/// An Umbrae inline poll's notifications go to the Umbrae feed, each shown
/// only while its recipient may read the post; they name no voter; a
/// purged account's go.
#[tokio::test]
async fn umbrae_inline_poll_notifications() {
    let Some(w) = World::new("poll_notices_umbrae").await else { return };
    super::serving::people(&w.u.pool, &[ALICE, BOB, CAROL, DAVE]).await;
    w.host.put(&w.group, ALICE, UMBRAE_POST, &super::super::fake::tid(800), &inline_post(&["a", "b"]));
    w.sync_group().await;
    let uri = w.group.record(ALICE, UMBRAE_POST, &super::super::fake::tid(800)).expect("uri").to_string();
    w.vote(BOB, &uri, Some(0)).await;
    w.vote(CAROL, &uri, Some(1)).await;
    let alice = w.umbrae_polls(ALICE).await;
    assert_eq!(alice.len(), 1, "{alice:?}");
    assert_eq!((alice[0]["reason"].as_str(), alice[0]["voterCount"].as_i64()), (Some("poll-vote"), Some(2)));
    assert_eq!((alice[0]["poll"].as_str(), alice[0]["reasonSubject"].as_str(), alice[0]["question"].as_str()), (Some(uri.as_str()), Some(uri.as_str()), Some("Which?")));
    for who in [BOB, CAROL] {
        assert!(!alice[0].to_string().contains(who), "no voter named: {}", alice[0]);
    }
    let public: i64 = sqlx::query_scalar("SELECT count(*) FROM nearhorizon_poll_notifications").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(public, 0, "nothing in the public feed");

    // An hour before the end: the author and both voters.
    poll_notices::sweep(&w.u.pool, Utc::now() + chrono::TimeDelta::days(1) - chrono::TimeDelta::minutes(30)).await.expect("sweep");
    assert_eq!(w.u.unread_count(BOB).await.expect("unread"), 1, "unread until seen");
    let ending = |items: Vec<Value>| items.into_iter().find(|i| i["reason"] == "poll-ending");
    assert_eq!(ending(w.umbrae_polls(ALICE).await).expect("author")["isCreator"], true);
    assert_eq!(ending(w.umbrae_polls(BOB).await).expect("voter")["isCreator"], false);
    assert!(ending(w.umbrae_polls(CAROL).await).is_some());
    // Carol leaves the group: hers is left out; the row stays for a return.
    w.host.delete(&w.group, ALICE, umbrae_core::policy::MEMBER_RECORD, &umbrae_core::policy::did_to_record_key(CAROL));
    w.sync_group().await;
    assert!(w.umbrae_polls(CAROL).await.is_empty(), "she may no longer read the post");
    assert!(ending(w.umbrae_polls(BOB).await).is_some());

    let mut tx = w.u.pool.begin().await.expect("tx");
    polls::purge_account(&mut tx, BOB).await.expect("purge");
    tx.commit().await.expect("commit");
    let bobs: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_poll_notifications WHERE recipient_did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(bobs, 0);
}
