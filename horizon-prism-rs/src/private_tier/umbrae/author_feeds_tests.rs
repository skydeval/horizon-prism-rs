//! umbrae-sync §28: hidden author feeds and hidden notifications.

use std::net::SocketAddr;
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use umbrae::space::{group_policy, group_space, only_me_policy, only_me_space};
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;

use super::super::cursor::{Keyset, PAD};
use super::super::fake::{Host, tid};
use super::super::serve::Page;
use super::super::takedown::{Removal, withhold};
use super::super::{Umbrae, readers, routes};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const POST: &str = "tools.umbrae.post";
const LIKE: &str = "tools.umbrae.like";
const AT: &str = "2026-11-14T10:00:00.000Z";

fn reply(text: &str, parent: &str, cid: &Cid) -> Value {
    let r = json!({"uri": parent, "cid": cid.to_string()});
    json!({"$type": POST, "text": text, "createdAt": AT, "reply": {"root": r, "parent": r}})
}

fn with_mention(mut v: Value, did: &str) -> Value {
    let facet = json!({"index": {"byteStart": 0, "byteEnd": 1}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": did}]});
    match v.get_mut("facets").and_then(Value::as_array_mut) {
        Some(f) => f.push(facet),
        None => v["facets"] = json!([facet]),
    }
    v
}

fn like(subject: &str, cid: &Cid) -> Value {
    json!({"$type": LIKE, "subject": {"uri": subject, "cid": cid.to_string()}, "createdAt": AT})
}

/// The group (Alice's; Bob and Erin write, Carol reads), Bob's first post
/// synced in bulk, everyone a ready member, the mention source on.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    b1: String,
    b1c: Cid,
}

impl World {
    fn uri(&self, repo: &str, collection: &str, n: u64) -> String {
        self.g.record(repo, collection, &tid(n)).expect("uri").to_string()
    }

    /// A live sync (an op-log replay).
    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), super::super::engine::Synced::Done);
    }

    async fn full(&self) {
        assert_eq!(self.u.sync_one(self.gid, true).await.expect("sync"), super::super::engine::Synced::Done);
    }

    /// `(reason, uri)` of all the viewer's notifications, newest first.
    async fn notes(&self, who: &str) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let (page, _) = self.u.notifications(who, 100, cursor).await.expect("notifications");
            out.extend(reasons(&page));
            match page.next {
                Some(k) => cursor = Some(k),
                None => return out,
            }
        }
    }

    async fn unread(&self, who: &str) -> usize {
        self.u.unread_count(who).await.expect("unread")
    }

    async fn mentions(&self) -> Vec<(String, String, DateTime<Utc>)> {
        sqlx::query_as("SELECT uri, mentioned_did, first_at FROM private_space_mentions ORDER BY uri, mentioned_did").fetch_all(&self.u.pool).await.expect("mentions")
    }
}

fn reasons(page: &Page<Keyset>) -> Vec<(String, String)> {
    page.items.iter().map(|n| (n["reason"].as_str().expect("reason").to_string(), n["uri"].as_str().expect("uri").to_string())).collect()
}

fn post_uris(page: &Page<Keyset>) -> Vec<String> {
    page.items.iter().map(|i| i["post"]["uri"].as_str().expect("post uri").to_string()).collect()
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let b1c = host.put(&g, BOB, POST, &tid(100), &post("bob one"));
    // Every writer holds a record before the first sync, so later records
    // arrive as live ops (a new writer's first fetch is a bulk one).
    host.put(&g, ERIN, POST, &tid(90), &post("erin was here"));
    host.put(&g, CAROL, POST, &tid(91), &post("carol was here"));
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    u.sync_one(gid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, DAVE, ERIN]).await;
    u.backfill_mentions().await.expect("backfill");
    let b1 = g.record(BOB, POST, &tid(100)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, b1, b1c })
}

async fn exec(pool: &sqlx::PgPool, sql: &str) {
    sqlx::query(sql).execute(pool).await.expect(sql);
}

/// Replies, likes and mentions each appear once; the viewer's own actions,
/// a read-only member's, and a reply's own mention don't add items.
#[tokio::test]
async fn notification_kinds_and_self_actions() {
    let Some(w) = world("umbrae_author_feeds_kinds").await else { return };
    assert_eq!(w.unread(BOB).await, 0, "the first call seeds the seen time");
    w.host.put(&w.g, ALICE, POST, &tid(200), &reply("alice replies", &w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, LIKE, &tid(201), &like(&w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(202), &with_mention(post("hi bob"), BOB));
    w.host.put(&w.g, BOB, POST, &tid(203), &with_mention(reply("me again", &w.b1, &w.b1c), BOB));
    w.host.put(&w.g, BOB, LIKE, &tid(204), &like(&w.b1, &w.b1c));
    w.host.put(&w.g, ALICE, POST, &tid(206), &with_mention(reply("both", &w.b1, &w.b1c), BOB));
    w.host.put(&w.g, CAROL, POST, &tid(207), &with_mention(reply("read-only", &w.b1, &w.b1c), BOB));
    w.sync().await;
    let mut got = w.notes(BOB).await;
    got.sort();
    let mut want = vec![
        ("like".to_string(), w.uri(ERIN, LIKE, 201)),
        ("mention".to_string(), w.uri(ERIN, POST, 202)),
        ("reply".to_string(), w.uri(ALICE, POST, 200)),
        ("reply".to_string(), w.uri(ALICE, POST, 206)),
    ];
    want.sort();
    assert_eq!(got, want);
    let (page, seen) = w.u.notifications(BOB, 50, None).await.expect("n");
    assert!(page.next.is_none());
    for n in &page.items {
        assert_eq!(n["isRead"], false, "{n}");
        assert!(n["author"]["did"].is_string() && n["cid"].is_string() && n["indexedAt"].is_string());
        match n["reason"].as_str() {
            Some("like") => {
                assert_eq!(n["subject"], w.b1);
                assert_eq!(n["record"]["$type"], LIKE);
            }
            Some("reply") => assert_eq!(n["subject"], w.b1),
            _ => assert!(n.get("subject").is_none()),
        }
    }
    assert!(seen <= Utc::now());
    assert_eq!(w.unread(BOB).await, 4);
    // Someone in no space gets nothing; Erin is mentioned by nobody.
    let (none, _) = w.u.notifications(DAVE, 50, None).await.expect("n");
    assert!(none.items.is_empty() && none.next.is_none());
    assert_eq!(w.unread(DAVE).await, 0);
    w.db.drop_db().await;
}

/// Blocks either way, takedowns, withheld sources and subjects, and
/// leaving the group hide notifications; a mention shows when its reply
/// is dropped.
#[tokio::test]
async fn notifications_follow_access() {
    let Some(w) = world("umbrae_author_feeds_access").await else { return };
    w.unread(BOB).await;
    w.host.put(&w.g, ALICE, POST, &tid(206), &with_mention(reply("both", &w.b1, &w.b1c), BOB));
    w.host.put(&w.g, ERIN, POST, &tid(210), &reply("erin replies", &w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, LIKE, &tid(211), &like(&w.b1, &w.b1c));
    w.sync().await;
    let a206 = w.uri(ALICE, POST, 206);
    let e210 = w.uri(ERIN, POST, 210);
    assert_eq!(w.notes(BOB).await.len(), 3);
    // Blocks, either way.
    for (a, b) in [(BOB, ERIN), (ERIN, BOB)] {
        crate::test_support::graph::block(&w.u.pool, a, b, "3kblockaaaa22").await;
        assert_eq!(w.notes(BOB).await, vec![("reply".to_string(), a206.clone())], "{a} blocks {b}");
        assert_eq!(w.unread(BOB).await, 1);
        exec(&w.u.pool, "DELETE FROM blocks").await;
    }
    assert_eq!(w.notes(BOB).await.len(), 3);
    // A taken-down source.
    exec(&w.u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{a206}', '!takedown')")).await;
    assert!(!w.notes(BOB).await.iter().any(|(_, u)| *u == a206));
    exec(&w.u.pool, "DELETE FROM labels").await;
    // A withheld source.
    withhold(&w.u.pool, Removal::for_lane(), &e210).await.expect("withhold");
    assert!(!w.notes(BOB).await.iter().any(|(_, u)| *u == e210));
    // A withheld subject: the reply and like go; the mention stays.
    withhold(&w.u.pool, Removal::for_lane(), &w.b1).await.expect("withhold");
    assert_eq!(w.notes(BOB).await, vec![("mention".to_string(), a206.clone())]);
    // Bob leaves the group: nothing.
    w.host.delete(&w.g, ALICE, MEMBER_RECORD, &did_to_record_key(BOB));
    w.full().await;
    assert!(w.notes(BOB).await.is_empty());
    assert_eq!(w.unread(BOB).await, 0);
    w.db.drop_db().await;
}

/// Edits add and remove mentions without moving or re-unreading; an edit
/// moves `cid_at`; withholding deletes mentions and a restore brings them
/// back with `cid_at` kept; the backfill writes what apply writes, also
/// beside a sync; mentions of deleted accounts go.
#[tokio::test]
async fn mentions_follow_edits_withholding_and_backfill() {
    let Some(w) = world("umbrae_author_feeds_mentions").await else { return };
    w.unread(BOB).await;
    w.host.put(&w.g, ERIN, POST, &tid(300), &with_mention(post("hi bob"), BOB));
    w.sync().await;
    let e300 = w.uri(ERIN, POST, 300);
    let first = w.mentions().await;
    assert_eq!(first.iter().map(|m| (m.0.clone(), m.1.clone())).collect::<Vec<_>>(), vec![(e300.clone(), BOB.to_string())]);
    assert_eq!(w.unread(BOB).await, 1);
    w.u.update_seen(BOB, Utc::now()).await.expect("seen");
    assert_eq!(w.unread(BOB).await, 0);
    let at = |u: Arc<Umbrae>, uri: String| async move {
        sqlx::query_as::<_, (DateTime<Utc>, DateTime<Utc>)>("SELECT first_at, cid_at FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&u.pool).await.expect("at")
    };
    let (f0, c0) = at(Arc::clone(&w.u), e300.clone()).await;
    // An edit dropping the mention, then one adding it back.
    w.host.put(&w.g, ERIN, POST, &tid(300), &post("hi everyone"));
    w.sync().await;
    assert!(w.mentions().await.is_empty());
    w.host.put(&w.g, ERIN, POST, &tid(300), &with_mention(post("hi bob, again"), BOB));
    w.sync().await;
    let (f1, c1) = at(Arc::clone(&w.u), e300.clone()).await;
    assert_eq!(f1, f0, "an edit never moves first_at");
    assert!(c1 > c0, "an edit moves cid_at");
    assert_eq!(w.mentions().await.len(), 1);
    assert_eq!(w.unread(BOB).await, 0, "an edit does not re-unread");
    let (page, _) = w.u.notifications(BOB, 50, None).await.expect("n");
    assert_eq!(page.items[0]["isRead"], true);
    // Withheld: the mention goes; restored: it comes back, cid_at kept.
    exec(&w.u.pool, &format!("INSERT INTO takedowns (subject, state) VALUES ('{e300}', 'active')")).await;
    assert_eq!(withhold(&w.u.pool, Removal::for_lane(), &e300).await.expect("withhold"), 1, "the count is the rows withheld");
    assert!(w.mentions().await.is_empty(), "withholding deletes mentions");
    exec(&w.u.pool, "UPDATE takedowns SET state = 'restoring'").await;
    w.sync().await;
    w.sync().await;
    assert_eq!(w.mentions().await.len(), 1, "a restore re-derives them");
    let (f2, c2) = at(Arc::clone(&w.u), e300.clone()).await;
    assert_eq!((f2, c2), (f1, c1), "a restore keeps first_at and cid_at");
    // The backfill writes exactly what apply wrote, also beside a sync.
    w.host.put(&w.g, ALICE, POST, &tid(301), &with_mention(with_mention(post("two"), ERIN), BOB));
    w.sync().await;
    let applied = w.mentions().await;
    assert_eq!(applied.len(), 3);
    for _ in 0..2 {
        exec(&w.u.pool, "DELETE FROM private_space_mentions").await;
        exec(&w.u.pool, &format!("DELETE FROM worker_state WHERE key = '{}'", super::super::notifications::BACKFILL_KEY)).await;
        let (b, s) = tokio::join!(w.u.backfill_mentions(), w.u.sync_one(w.gid, true));
        b.expect("backfill");
        s.expect("sync");
        assert_eq!(w.mentions().await, applied, "the backfill matches apply");
    }
    assert_eq!(w.u.backfill_mentions().await.expect("again"), 0, "done once");
    // A mention of a deleted account goes at the sweep; a purge removes
    // mentions of the account and its seen row.
    exec(&w.u.pool, &format!("INSERT INTO private_space_gone (did) VALUES ('{ERIN}')")).await;
    w.u.sweep().await.expect("sweep");
    assert_eq!(w.mentions().await.iter().map(|m| m.1.as_str()).collect::<Vec<_>>(), [BOB, BOB], "only the deleted account's mention went");
    w.u.purge_account(BOB).await.expect("purge");
    assert!(w.mentions().await.is_empty());
    let seen: i64 = sqlx::query_scalar("SELECT count(*) FROM private_umbrae_seen WHERE did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(seen, 0);
    w.db.drop_db().await;
}

/// The merge across uneven sources pages in one order with no item lost
/// or repeated; the last page carries no cursor.
#[tokio::test]
async fn merge_order_and_cursor() {
    let Some(w) = world("umbrae_author_feeds_merge").await else { return };
    w.unread(BOB).await;
    let mut n = 400;
    for round in 0..3 {
        for _ in 0..(3 + round) {
            w.host.put(&w.g, ERIN, LIKE, &tid(n), &like(&w.b1, &w.b1c));
            n += 1;
        }
        w.host.put(&w.g, ALICE, POST, &tid(n), &reply("r", &w.b1, &w.b1c));
        n += 1;
        if round == 1 {
            w.host.put(&w.g, ALICE, POST, &tid(n), &with_mention(post("m"), BOB));
            n += 1;
        }
        w.sync().await;
    }
    let (all, _) = w.u.notifications(BOB, 100, None).await.expect("all");
    let all = reasons(&all);
    assert_eq!(all.len(), 3 + 4 + 5 + 3 + 1);
    // Newest first by (first_at, uri), as the rows say.
    let mut keyed: Vec<(DateTime<Utc>, String)> = Vec::new();
    for (_, uri) in &all {
        let at: DateTime<Utc> = sqlx::query_scalar("SELECT first_at FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&w.u.pool).await.expect("at");
        keyed.push((at, uri.clone()));
    }
    let mut sorted = keyed.clone();
    sorted.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.as_bytes().cmp(a.1.as_bytes())));
    assert_eq!(keyed, sorted);
    for limit in [1, 2, 5] {
        let mut paged = Vec::new();
        let mut cursor = None;
        loop {
            let (page, _) = w.u.notifications(BOB, limit, cursor.clone()).await.expect("page");
            assert!(!page.items.is_empty() || page.next.is_none(), "an empty page has no cursor");
            paged.extend(reasons(&page));
            match page.next {
                Some(k) => cursor = Some(k),
                None => break,
            }
        }
        assert_eq!(paged, all, "limit {limit}");
    }
    w.db.drop_db().await;
}

/// First-call seeding, `isRead`, the unread cap, `updateSeen`'s clamp and
/// monotony, bulk history and a re-added writer staying read, and a
/// mention in a space the viewer is not in counting nothing.
#[tokio::test]
async fn unread_seen_and_bulk_history() {
    let Some(w) = world("umbrae_author_feeds_unread").await else { return };
    // Old history synced before the first call: read.
    let before = Utc::now();
    assert_eq!(w.unread(BOB).await, 0);
    let seen: DateTime<Utc> = sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("seen");
    assert!(seen >= before - TimeDelta::seconds(1));
    for i in 0..120 {
        w.host.put(&w.g, ERIN, LIKE, &tid(500 + i), &like(&w.b1, &w.b1c));
    }
    w.sync().await;
    assert_eq!(w.unread(BOB).await, 100, "capped");
    // updateSeen: clamped to now, never backwards.
    w.u.update_seen(BOB, Utc::now() + TimeDelta::days(1)).await.expect("seen");
    let s1: DateTime<Utc> = sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("seen");
    assert!(s1 <= Utc::now(), "never in the future");
    w.u.update_seen(BOB, Utc::now() - TimeDelta::days(10)).await.expect("seen");
    let s2: DateTime<Utc> = sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("seen");
    assert_eq!(s2, s1, "never backwards");
    assert_eq!(w.unread(BOB).await, 0);
    let (page, seen_at) = w.u.notifications(BOB, 5, None).await.expect("n");
    assert!(page.items.iter().all(|n| n["isRead"] == true) && seen_at == s1);
    // A first updateSeen with an old time seeds now.
    let t = Utc::now();
    w.u.update_seen(CAROL, t - TimeDelta::days(30)).await.expect("seen");
    let carol: DateTime<Utc> = sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(CAROL).fetch_one(&w.u.pool).await.expect("seen");
    assert!(carol >= t - TimeDelta::seconds(1), "history can't be made unread");
    // A new space's first sync brings old replies in as read.
    let g2 = group_space(ALICE, "3mbbbbbbbbbc2").expect("space");
    w.host.group(&g2, &group_policy(None), &[(BOB, true, true)]);
    let c = w.host.put(&g2, BOB, POST, &tid(600), &post("bob in two"));
    let b600 = g2.record(BOB, POST, &tid(600)).expect("u").to_string();
    w.host.put(&g2, ALICE, POST, &tid(601), &reply("old reply", &b600, &c));
    let (_, id2) = delegate(&w.host, &w.u, BOB, &g2).await;
    w.u.sync_one(id2.expect("id"), false).await.expect("sync");
    assert_eq!(w.notes(BOB).await.iter().filter(|(r, _)| r == "reply").count(), 1, "listed");
    assert_eq!(w.unread(BOB).await, 0, "bulk history is not unread");
    // A writer removed and re-added does not re-unread.
    w.host.put(&w.g, ERIN, POST, &tid(700), &reply("erin", &w.b1, &w.b1c));
    w.sync().await;
    assert_eq!(w.unread(BOB).await, 1);
    w.u.update_seen(BOB, Utc::now()).await.expect("seen");
    let kept = w.host.0.lock().expect("l").spaces.get(&w.g.to_string()).and_then(|s| s.repos.get(ERIN).cloned()).expect("erin");
    w.host.remove_repo(&w.g, ERIN);
    w.sync().await;
    assert!(!w.notes(BOB).await.iter().any(|(_, u)| u.contains(ERIN)), "a removed writer's rows go");
    w.host.0.lock().expect("l").spaces.get_mut(&w.g.to_string()).expect("g").repos.insert(ERIN.to_string(), kept);
    w.sync().await;
    assert!(w.notes(BOB).await.iter().any(|(_, u)| u.contains(ERIN)), "back");
    assert_eq!(w.unread(BOB).await, 0, "a re-added writer's history is read");
    // A mention in a space Bob is not in: no item, no cursor, no count.
    let g3 = group_space(ERIN, "3mbbbbbbbbbd2").expect("space");
    w.host.account(ERIN);
    w.host.group(&g3, &group_policy(None), &[(ALICE, true, true)]);
    w.host.put(&g3, ALICE, POST, &tid(800), &with_mention(post("about bob"), BOB));
    let (_, id3) = delegate(&w.host, &w.u, ALICE, &g3).await;
    w.u.sync_one(id3.expect("id"), false).await.expect("sync");
    let mentioned: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_mentions WHERE mentioned_did = $1").bind(BOB).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(mentioned, 1, "stored");
    assert!(!w.notes(BOB).await.iter().any(|(r, _)| r == "mention"));
    assert_eq!(w.unread(BOB).await, 0);
    w.db.drop_db().await;
}

/// `getAuthorFeed` and `getFeed`: the actor's posts in shared spaces only;
/// the viewer's own and only-me posts to their owner; the authority's to a
/// member; a read-only member's and a removed writer's never; `!hide`
/// omitted; no shared group, unknown, held and deleted actors all empty.
#[tokio::test]
async fn author_feed_matrix() {
    let Some(w) = world("umbrae_author_feeds_author").await else { return };
    let u = &w.u;
    w.host.put(&w.g, ALICE, POST, &tid(101), &post("alice one"));
    w.host.put(&w.g, ALICE, POST, &tid(102), &post("alice two"));
    w.host.put(&w.g, CAROL, POST, &tid(103), &post("carol, read-only"));
    w.sync().await;
    let me = only_me_space(BOB).expect("only-me");
    w.host.group(&me, &only_me_policy(), &[]);
    w.host.put(&me, BOB, POST, &tid(104), &post("bob, only me"));
    let (_, me_id) = delegate(&w.host, u, BOB, &me).await;
    u.sync_one(me_id.expect("id"), false).await.expect("sync");
    // Alice also writes in Erin's group, which Bob is not in.
    let other = group_space(ERIN, "3mbbbbbbbbbe2").expect("space");
    w.host.group(&other, &group_policy(None), &[(ALICE, true, true)]);
    w.host.put(&other, ALICE, POST, &tid(105), &post("alice elsewhere"));
    let (_, other_id) = delegate(&w.host, u, ALICE, &other).await;
    u.sync_one(other_id.expect("id"), false).await.expect("sync");
    let (a1, a2, c1) = (w.uri(ALICE, POST, 101), w.uri(ALICE, POST, 102), w.uri(CAROL, POST, 103));
    let m1 = me.record(BOB, POST, &tid(104)).expect("u").to_string();
    let a_other = other.record(ALICE, POST, &tid(105)).expect("u").to_string();
    let feed = |viewer: &'static str, actor: &'static str| {
        let u = Arc::clone(u);
        async move { post_uris(&u.author_feed(viewer, actor, 30, None).await.expect("feed")) }
    };
    assert_eq!(feed(BOB, ALICE).await, vec![a2.clone(), a1.clone()], "the shared group only");
    assert_eq!(feed(ALICE, ALICE).await, vec![a_other.clone(), a2.clone(), a1.clone()], "the viewer's own, everywhere");
    assert_eq!(feed(BOB, BOB).await, vec![m1.clone(), w.b1.clone()], "only-me posts reach their owner");
    assert_eq!(feed(ALICE, BOB).await, vec![w.b1.clone()]);
    assert!(feed(BOB, CAROL).await.is_empty(), "a read-only member's posts");
    let page = u.author_feed(BOB, ALICE, 30, None).await.expect("feed");
    assert_eq!(page.items[0]["post"]["space"], w.g.to_string());
    assert_eq!(page.items[0]["post"]["record"]["text"], "alice two");
    // getFeed: the viewer's own and only-me posts, the authority's, never
    // a read-only member's.
    let all = post_uris(&u.feed(BOB, None, 30, None).await.expect("feed"));
    assert!(all.contains(&w.b1) && all.contains(&m1) && all.contains(&a1) && !all.contains(&c1) && !all.contains(&a_other), "{all:?}");
    assert_eq!(post_uris(&u.feed(BOB, Some(&me.to_string()), 30, None).await.expect("feed")), vec![m1.clone()]);
    // !hide omitted from lists.
    exec(&u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{a2}', '!hide')")).await;
    assert_eq!(feed(BOB, ALICE).await, vec![a1.clone()]);
    exec(&u.pool, "DELETE FROM labels").await;
    // The same empty answer for every kind of nothing.
    let empty = |p: &Page<Keyset>| p.items.is_empty() && p.next.is_none();
    assert!(empty(&u.author_feed(DAVE, ALICE, 30, None).await.expect("f")), "no shared group");
    assert!(empty(&u.author_feed(BOB, "did:plc:umbraenobodyzzzzzzzzzzzz", 30, None).await.expect("f")), "unknown");
    exec(&u.pool, &format!("UPDATE private_space_writers SET status = 'takendown' WHERE did = '{ALICE}'")).await;
    exec(&u.pool, &format!("UPDATE actors SET account_status = 'takendown' WHERE id = (SELECT id FROM dids WHERE did = '{ALICE}')")).await;
    assert!(empty(&u.author_feed(CAROL, BOB, 30, None).await.expect("f")), "the space's authority held: nothing in it");
    assert!(empty(&u.author_feed(ERIN, ALICE, 30, None).await.expect("f")), "a held actor");
    people(&u.pool, &[ALICE]).await;
    exec(&u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{ALICE}', '!takedown')")).await;
    assert!(empty(&u.author_feed(BOB, ALICE, 30, None).await.expect("f")), "a taken-down actor");
    exec(&u.pool, "DELETE FROM labels").await;
    // A removed writer: Bob's write revoked.
    w.host.group(&w.g, &group_policy(None), &[(BOB, true, false), (CAROL, true, false), (ERIN, true, true)]);
    w.full().await;
    assert!(feed(ALICE, BOB).await.is_empty(), "a removed writer's posts drop");
    assert!(feed(BOB, BOB).await == vec![m1.clone()], "his own only-me stays");
    u.purge_account(ALICE).await.expect("purge");
    assert!(empty(&u.author_feed(ERIN, ALICE, 30, None).await.expect("f")), "a deleted actor");
    w.db.drop_db().await;
}

/// Paging by `(created_at, uri)`; a page gating empties is refilled; an
/// answer left empty has no cursor.
#[tokio::test]
async fn author_feed_paging_and_refill() {
    let Some(w) = world("umbrae_author_feeds_paging").await else { return };
    let u = &w.u;
    for i in 0..5 {
        w.host.put(&w.g, ALICE, POST, &tid(110 + i), &post("alice"));
    }
    w.sync().await;
    let a = |i: u64| w.uri(ALICE, POST, 110 + i);
    let one = u.author_feed(BOB, ALICE, 2, None).await.expect("p");
    assert_eq!(post_uris(&one), vec![a(4), a(3)]);
    let two = u.author_feed(BOB, ALICE, 2, one.next.clone()).await.expect("p");
    assert_eq!(post_uris(&two), vec![a(2), a(1)]);
    let three = u.author_feed(BOB, ALICE, 2, two.next.clone()).await.expect("p");
    assert_eq!(post_uris(&three), vec![a(0)]);
    assert!(three.next.is_none());
    // The newest two taken down: the page refills.
    exec(&u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{}', '!takedown'), ('{}', '!takedown')", a(4), a(3))).await;
    let refilled = u.author_feed(BOB, ALICE, 2, None).await.expect("p");
    assert_eq!(post_uris(&refilled), vec![a(2), a(1)]);
    assert!(refilled.next.is_some());
    // Everything taken down: empty, and no cursor though rows remained.
    exec(&u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{ALICE}', '!takedown')")).await;
    let none = u.author_feed(BOB, ALICE, 1, None).await.expect("p");
    assert!(none.items.is_empty() && none.next.is_none());
    let feed = u.feed(BOB, Some(&w.g.to_string()), 1, None).await.expect("p");
    assert_eq!(post_uris(&feed), vec![w.uri(ERIN, POST, 90)], "getFeed still pages the space");
    w.db.drop_db().await;
}

/// A post URI of exactly 1024 bytes is listed and pages; 1025 is held
/// `invalid`, never listed; no cursor is made past 1024.
#[tokio::test]
async fn long_uris() {
    let Some(w) = world("umbrae_author_feeds_long").await else { return };
    let u = &w.u;
    let mut ids = Vec::new();
    for (extra, skey) in [(0usize, "3mbbbbbbbbbf2"), (1, "3mbbbbbbbbbg2")] {
        // at://<auth>/space/tools.umbrae.space/<skey>/<bob>/tools.umbrae.post/<tid>
        let fixed = format!("at:///space/tools.umbrae.space/{skey}/{BOB}/{POST}/{}", tid(1)).len();
        let auth = format!("did:web:{}", "a".repeat(1024 + extra - fixed - "did:web:".len()));
        let space = group_space(&auth, skey).expect("space");
        w.host.account(&auth);
        w.host.group(&space, &group_policy(None), &[(BOB, true, true)]);
        w.host.put(&space, BOB, POST, &tid(1), &post("long one"));
        w.host.put(&space, BOB, POST, &tid(2), &post("long two"));
        assert_eq!(space.record(BOB, POST, &tid(1)).expect("u").to_string().len(), 1024 + extra);
        let (_, id) = delegate(&w.host, u, BOB, &space).await;
        let id = id.expect("id");
        people(&u.pool, &[auth.as_str()]).await;
        u.sync_one(id, false).await.expect("sync");
        ids.push((id, space));
    }
    let checked = |id: i64| {
        let u = Arc::clone(u);
        async move { sqlx::query_scalar::<_, String>("SELECT checked FROM private_space_records WHERE space_id = $1 AND collection = $2 ORDER BY rkey").bind(id).bind(POST).fetch_all(&u.pool).await.expect("c") }
    };
    assert_eq!(checked(ids[0].0).await, ["post", "post"]);
    assert_eq!(checked(ids[1].0).await, ["invalid", "invalid"]);
    let s0 = ids[0].1.to_string();
    let one = u.feed(BOB, Some(&s0), 1, None).await.expect("p");
    assert_eq!(post_uris(&one).len(), 1);
    let k = one.next.clone().expect("a cursor");
    let sealed = u.seal_keyset(routes::GET_FEED, BOB, &s0, &k).expect("fits");
    assert_eq!(u.open_keyset(routes::GET_FEED, BOB, &s0, &sealed), Ok(k.clone()));
    let two = u.feed(BOB, Some(&s0), 1, Some(k)).await.expect("p");
    assert_eq!(post_uris(&two).len(), 1);
    assert_ne!(post_uris(&one), post_uris(&two));
    assert!(u.feed(BOB, Some(&ids[1].1.to_string()), 30, None).await.expect("p").items.is_empty());
    let too_long = Keyset { at: Utc::now(), uri: format!("{}x", ids[0].1.record(BOB, POST, &tid(1)).expect("u")) };
    assert_eq!(u.seal_keyset(routes::GET_FEED, BOB, "", &too_long), None, "no cursor past 1024 bytes");
    w.db.drop_db().await;
}

/// Sealed cursors: the same length whatever they hold, open only for
/// their method, viewer and scope, and never show their contents.
#[tokio::test]
async fn sealed_cursors() {
    let Some(w) = world("umbrae_author_feeds_cursors").await else { return };
    let u = &w.u;
    let k = Keyset { at: DateTime::from_timestamp_micros(Utc::now().timestamp_micros()).expect("t"), uri: w.b1.clone() };
    let s = u.seal_keyset(routes::LIST_NOTIFICATIONS, BOB, "", &k).expect("sealed");
    let short = u.seal_cursor(routes::GET_BOOKMARKS, BOB, "", "3mbaaaaaaaaa2").expect("sealed");
    assert_eq!(s.len(), short.len(), "padded to {PAD} bytes");
    assert!(!s.contains("did:plc") && !s.contains(&w.b1));
    assert_eq!(u.open_keyset(routes::LIST_NOTIFICATIONS, BOB, "", &s), Ok(k));
    assert!(u.open_cursor(routes::LIST_NOTIFICATIONS, ALICE, "", &s).is_err(), "another viewer");
    assert!(u.open_cursor(routes::GET_FEED, BOB, "", &s).is_err(), "another method");
    assert!(u.open_cursor(routes::LIST_NOTIFICATIONS, BOB, "x", &s).is_err(), "another scope");
    assert!(u.open_cursor(routes::LIST_NOTIFICATIONS, BOB, "", &"A".repeat(2049)).is_err(), "too long");
    assert!(u.open_cursor(routes::LIST_NOTIFICATIONS, BOB, "", "not a cursor").is_err());
    w.db.drop_db().await;
}

/// The like, parent-author and mention indexes serve their reads.
#[tokio::test]
async fn indexes_are_used() {
    let Some(w) = world("umbrae_author_feeds_indexes").await else { return };
    let mut conn = w.u.pool.acquire().await.expect("conn");
    sqlx::query("SET enable_seqscan = off").execute(&mut *conn).await.expect("set");
    for (sql, index) in [
        ("SELECT space_id FROM private_space_records WHERE checked = 'like' AND reply_parent = ANY(ARRAY['at://x'])", "private_space_records_like_subject"),
        (
            "SELECT uri FROM private_space_records WHERE split_part(reply_parent, '/', 7) = 'did:plc:x' AND checked = 'like' ORDER BY first_at DESC, uri COLLATE \"C\" DESC LIMIT 5",
            "private_space_records_parent_author",
        ),
        ("SELECT uri FROM private_space_mentions WHERE mentioned_did = 'did:plc:x' ORDER BY first_at DESC, uri COLLATE \"C\" DESC LIMIT 5", "private_space_mentions_did"),
    ] {
        let plan: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN {sql}")).fetch_all(&mut *conn).await.expect("explain");
        assert!(plan.iter().any(|l| l.contains(index)), "{index}: {plan:?}");
    }
    drop(conn);
    w.db.drop_db().await;
}

/// Over HTTP: the four methods and `getFeed`'s `{post}` items, POST,
/// direct and member only, `private, no-store` and `Vary`; sealed cursors
/// and `InvalidCursor`; a handle actor; all 501 while hidden posts are off.
#[tokio::test]
async fn methods_over_http() {
    use crate::kryphocron_glue::jwt::tests::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    let Some(w) = world("umbrae_author_feeds_http").await else { return };
    w.u.unread_count(BOB).await.expect("seed");
    w.host.put(&w.g, ALICE, POST, &tid(200), &reply("alice replies", &w.b1, &w.b1c));
    w.host.put(&w.g, ALICE, POST, &tid(201), &with_mention(post("hi"), BOB));
    w.sync().await;
    crate::test_support::actors::put(&w.u.pool, ALICE, &[("handle", "'alice.test'")]).await;
    let fetcher = StubFetcher::default();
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
    let call = |base: String, nsid: &'static str, who: &'static str, key: u8, body: Value| async move {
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
        (r.status().as_u16(), headers, r.json::<Value>().await.unwrap_or(Value::Null))
    };
    let on = serve(true).await;
    // getFeed: {post} items, a sealed cursor that pages.
    let (status, headers, body) = call(on.clone(), routes::GET_FEED, BOB, 3, json!({"limit": 1})).await;
    assert_eq!(status, 200, "{body}");
    assert!(body["feed"][0]["post"]["uri"].is_string(), "{body}");
    assert_eq!(headers.get("cache-control").and_then(|v| v.to_str().ok()), Some("private, no-store"));
    assert_eq!(headers.get("vary").and_then(|v| v.to_str().ok()), Some("Authorization"));
    let cursor = body["cursor"].as_str().expect("cursor").to_string();
    let (status, _, next) = call(on.clone(), routes::GET_FEED, BOB, 3, json!({"limit": 1, "cursor": cursor})).await;
    assert_eq!(status, 200);
    assert_ne!(next["feed"][0]["post"]["uri"], body["feed"][0]["post"]["uri"]);
    // Another method's cursor, or junk: InvalidCursor.
    for bad in [json!({"cursor": cursor}), json!({"cursor": "x".repeat(3000)})] {
        let (status, _, e) = call(on.clone(), routes::GET_AUTHOR_FEED, BOB, 3, json!({"actor": ALICE, "cursor": bad["cursor"]})).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidCursor")), "{e}");
    }
    // getAuthorFeed by DID and by handle; a bad actor is InvalidRequest.
    let (status, _, by_did) = call(on.clone(), routes::GET_AUTHOR_FEED, BOB, 3, json!({"actor": ALICE})).await;
    assert_eq!(status, 200, "{by_did}");
    assert_eq!(by_did["feed"].as_array().map(Vec::len), Some(2));
    let (_, _, by_handle) = call(on.clone(), routes::GET_AUTHOR_FEED, BOB, 3, json!({"actor": "alice.test"})).await;
    assert_eq!(by_handle, by_did);
    for bad in [json!({"actor": "nobody.test"}), json!({"actor": "did:"}), json!({}), json!({"actor": ALICE, "limit": 0})] {
        let (status, _, e) = call(on.clone(), routes::GET_AUTHOR_FEED, BOB, 3, bad.clone()).await;
        assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")), "{bad} {e}");
    }
    // Notifications, unread, seen.
    let (status, headers, n) = call(on.clone(), routes::LIST_NOTIFICATIONS, BOB, 3, json!({})).await;
    assert_eq!(status, 200, "{n}");
    assert_eq!(n["notifications"].as_array().map(Vec::len), Some(2));
    assert!(n["seenAt"].is_string() && n.get("cursor").is_none());
    assert_eq!(headers.get("vary").and_then(|v| v.to_str().ok()), Some("Authorization"));
    let (status, _, c) = call(on.clone(), routes::GET_UNREAD_COUNT, BOB, 3, json!({})).await;
    assert_eq!((status, c["count"].as_u64()), (200, Some(2)));
    let (status, _, s) = call(on.clone(), routes::UPDATE_SEEN, BOB, 3, json!({"seenAt": crate::hydration::ts(Utc::now())})).await;
    assert_eq!((status, s), (200, json!({})));
    let (_, _, c) = call(on.clone(), routes::GET_UNREAD_COUNT, BOB, 3, json!({})).await;
    assert_eq!(c["count"].as_u64(), Some(0));
    let (status, _, e) = call(on.clone(), routes::UPDATE_SEEN, BOB, 3, json!({"seenAt": "yesterday"})).await;
    assert_eq!((status, e["error"].as_str()), (400, Some("InvalidRequest")));
    // A non-member: the non-member answer for each.
    sqlx::query("DELETE FROM members WHERE did = $1").bind(DAVE).execute(&w.u.pool).await.expect("unmember");
    for nsid in [routes::GET_AUTHOR_FEED, routes::LIST_NOTIFICATIONS, routes::GET_UNREAD_COUNT, routes::UPDATE_SEEN] {
        let (status, _, e) = call(on.clone(), nsid, DAVE, 4, json!({"actor": ALICE, "seenAt": crate::hydration::ts(Utc::now())})).await;
        assert!(status >= 400 && e.get("notifications").is_none() && e.get("count").is_none(), "{nsid}: {status} {e}");
    }
    // Hidden posts off: 501.
    let off = serve(false).await;
    for nsid in [routes::GET_AUTHOR_FEED, routes::LIST_NOTIFICATIONS, routes::GET_UNREAD_COUNT, routes::UPDATE_SEEN] {
        let (status, _, e) = call(off.clone(), nsid, BOB, 3, json!({})).await;
        assert_eq!((status, e["error"].as_str()), (501, Some("MethodNotImplemented")), "{nsid}");
    }
    w.db.drop_db().await;
}
