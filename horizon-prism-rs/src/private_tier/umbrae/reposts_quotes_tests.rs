//! umbrae-sync §29: Umbrae v0.4.0, reposts and quotes.

use std::net::SocketAddr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use umbrae::space::{group_policy, group_space};
use umbrae_core::Cid;
use umbrae_core::policy::{MEMBER_RECORD, did_to_record_key};
use umbrae_core::uri::SpaceRef;

use super::super::cursor::Keyset;
use super::super::engine::{Synced, V040_RESYNC_KEY, known_changes};
use super::super::fake::{Host, tid};
use super::super::serve::Page;
use super::super::takedown::{Removal, withhold, withhold_author};
use super::super::{Kind, Umbrae, readers, routes};
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const PUBLIC: &str = "did:plc:umbraepublicpppppppppppp";
const POST: &str = "tools.umbrae.post";
const REPOST: &str = "tools.umbrae.repost";
const AT: &str = "2026-11-14T10:00:00.000Z";

/// A time after every plain post's.
fn later(min: u32) -> String {
    format!("2026-11-14T11:{min:02}:00.000Z")
}

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

fn repost(subject: &str, cid: &Cid, at: &str) -> Value {
    json!({"$type": REPOST, "subject": sref(subject, cid), "createdAt": at})
}

fn quote(text: &str, target: &str, cid: &Cid) -> Value {
    json!({"$type": POST, "text": text, "createdAt": AT, "embed": {"$type": "app.bsky.embed.record", "record": sref(target, cid)}})
}

fn quote_with_media(text: &str, target: &str, cid: &Cid) -> Value {
    json!({"$type": POST, "text": text, "createdAt": AT, "embed": {
        "$type": "app.bsky.embed.recordWithMedia",
        "record": {"record": sref(target, cid)},
        "media": {"$type": "app.bsky.embed.images", "images": []},
    }})
}

fn with_mention(mut v: Value, did: &str) -> Value {
    v["facets"] = json!([{"index": {"byteStart": 0, "byteEnd": 1}, "features": [{"$type": "app.bsky.richtext.facet#mention", "did": did}]}]);
    v
}

fn as_reply(mut v: Value, parent: &str, cid: &Cid) -> Value {
    v["reply"] = json!({"root": sref(parent, cid), "parent": sref(parent, cid)});
    v
}

/// The group (Alice's; Bob and Erin write, Carol reads), Bob's post `b1`,
/// everyone a ready member, the mention source on.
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

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn full(&self) {
        assert_eq!(self.u.sync_one(self.gid, true).await.expect("sync"), Synced::Done);
    }

    async fn checked(&self, uri: &str) -> String {
        sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&self.u.pool).await.expect("checked")
    }

    async fn view(&self, viewer: &str, uri: &str) -> Option<Value> {
        self.u.posts(viewer, &[uri.to_string()]).await.expect("posts")["posts"].as_array().and_then(|a| a.first().cloned())
    }

    /// `(reason, uri)` of all the viewer's notifications, newest first.
    async fn notes(&self, who: &str) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let (page, _) = self.u.notifications(who, 100, cursor).await.expect("notifications");
            out.extend(page.items.iter().map(|n| (n["reason"].as_str().expect("reason").to_string(), n["uri"].as_str().expect("uri").to_string())));
            match page.next {
                Some(k) => cursor = Some(k),
                None => return out,
            }
        }
    }

    /// `(post uri, repost uri or "")` of a feed, all pages at `limit`.
    async fn feed(&self, viewer: &str, actor: Option<&str>, limit: u32) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let page = match actor {
                Some(a) => self.u.author_feed(viewer, a, limit, cursor).await,
                None => self.u.feed(viewer, None, limit, cursor).await,
            }
            .expect("feed");
            assert!(!page.items.is_empty() || page.next.is_none(), "an empty page has no cursor");
            out.extend(items(&page));
            match page.next {
                Some(k) => cursor = Some(k),
                None => return out,
            }
        }
    }
}

fn items(page: &Page<Keyset>) -> Vec<(String, String)> {
    page.items.iter().map(|i| (i["post"]["uri"].as_str().expect("post").to_string(), i["reason"]["uri"].as_str().unwrap_or_default().to_string())).collect()
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let b1c = host.put(&g, BOB, POST, &tid(100), &post("bob one"));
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

/// The pin: an unknown repo change fails the whole sync, nothing written
/// and the cursor kept; known changes pass.
#[tokio::test]
async fn unknown_changes_fail_closed() {
    let Some(w) = world("umbrae_reposts_quotes_unknown").await else { return };
    assert!(known_changes(Vec::new()).is_some());
    let cursor = |u: Arc<Umbrae>, id: i64| async move { sqlx::query_scalar::<_, Option<Value>>("SELECT cursor FROM private_spaces WHERE id = $1").bind(id).fetch_one(&u.pool).await.expect("cursor") };
    let before = cursor(Arc::clone(&w.u), w.gid).await;
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records").fetch_one(&w.u.pool).await.expect("n");
    let got = w.u.settle(w.gid, &w.g, Kind::Group, umbrae_sync::SpaceCursor::default(), None).await.expect("settle");
    assert!(matches!(got, Synced::Failed(_)), "{got:?}");
    assert_eq!(cursor(Arc::clone(&w.u), w.gid).await, before, "the cursor is kept");
    let after: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_records").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(after, rows, "nothing written");
    let failing: bool = sqlx::query_scalar("SELECT failing_since IS NOT NULL FROM private_spaces WHERE id = $1").bind(w.gid).fetch_one(&w.u.pool).await.expect("f");
    assert!(failing);
    w.db.drop_db().await;
}

/// A repost is held only in its subject's space, keeps its subject, is
/// withheld with its author, and a 1025-byte repost URI is `invalid`.
#[tokio::test]
async fn reposts_are_held_in_their_subjects_space() {
    let Some(w) = world("umbrae_reposts_quotes_held").await else { return };
    let g2 = group_space(ALICE, "3mbbbbbbbbbc2").expect("space");
    let elsewhere = g2.record(BOB, POST, &tid(5)).expect("u").to_string();
    w.host.put(&w.g, ERIN, REPOST, &tid(200), &repost(&w.b1, &w.b1c, &later(1)));
    w.host.put(&w.g, ERIN, REPOST, &tid(201), &repost(&elsewhere, &w.b1c, &later(2)));
    w.host.put(&w.g, ERIN, REPOST, &tid(202), &repost(&format!("at://{PUBLIC}/app.bsky.feed.post/3kpublic"), &w.b1c, &later(3)));
    w.sync().await;
    let r200 = w.uri(ERIN, REPOST, 200);
    assert_eq!(w.checked(&r200).await, "repost");
    let (parent, created): (Option<String>, Option<DateTime<Utc>>) =
        sqlx::query_as("SELECT reply_parent, created_at FROM private_space_records WHERE uri = $1").bind(&r200).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!(parent.as_deref(), Some(w.b1.as_str()));
    assert!(created.is_some());
    assert_eq!(w.checked(&w.uri(ERIN, REPOST, 201)).await, "invalid", "a subject in another space");
    assert_eq!(w.checked(&w.uri(ERIN, REPOST, 202)).await, "invalid", "a public subject");
    // An author takedown withholds the repost: value emptied, subject nulled.
    assert!(withhold_author(&w.u.pool, Removal::for_lane(), ERIN).await.expect("withhold") >= 1);
    let (checked, value, parent): (String, Vec<u8>, Option<String>) =
        sqlx::query_as("SELECT checked, value, reply_parent FROM private_space_records WHERE uri = $1").bind(&r200).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!((checked.as_str(), value.is_empty(), parent), ("withheld", true, None));
    // A standing author takedown withholds a new repost at apply.
    exec(&w.u.pool, &format!("INSERT INTO takedowns (subject, state) VALUES ('{ERIN}', 'active')")).await;
    w.host.put(&w.g, ERIN, REPOST, &tid(203), &repost(&w.b1, &w.b1c, &later(4)));
    w.sync().await;
    assert_eq!(w.checked(&w.uri(ERIN, REPOST, 203)).await, "withheld");
    // A repost URI of 1025 bytes is held invalid; its 1023-byte subject is a post.
    let skey = "3mbbbbbbbbbg2";
    let fixed = format!("at:space//tools.umbrae.space/{skey}/{BOB}/{REPOST}/{}", tid(1)).len();
    let auth = format!("did:web:{}", "a".repeat(1025 - fixed - "did:web:".len()));
    let long = group_space(&auth, skey).expect("space");
    w.host.account(&auth);
    w.host.group(&long, &group_policy(None), &[(BOB, true, true)]);
    let c = w.host.put(&long, BOB, POST, &tid(1), &post("long"));
    let lp = long.record(BOB, POST, &tid(1)).expect("u").to_string();
    w.host.put(&long, BOB, REPOST, &tid(1), &repost(&lp, &c, &later(5)));
    let lr = long.record(BOB, REPOST, &tid(1)).expect("u").to_string();
    assert_eq!((lp.len(), lr.len()), (1023, 1025));
    let (_, id) = delegate(&w.host, &w.u, BOB, &long).await;
    people(&w.u.pool, &[auth.as_str()]).await;
    w.u.sync_one(id.expect("id"), false).await.expect("sync");
    assert_eq!(w.checked(&lp).await, "post");
    assert_eq!(w.checked(&lr).await, "invalid");
    w.db.drop_db().await;
}

/// `repostCount` and `viewer.repost`; reposts in `getFeed` and
/// `getAuthorFeed` as `reasonRepost` items merged in order and paged across
/// posts and reposts; a reposter who left, a blocked subject author, a
/// withheld or deleted subject drop the item.
#[tokio::test]
async fn repost_counts_and_feed_items() {
    let Some(w) = world("umbrae_reposts_quotes_feeds").await else { return };
    w.host.put(&w.g, ALICE, REPOST, &tid(200), &repost(&w.b1, &w.b1c, &later(1)));
    w.host.put(&w.g, ERIN, REPOST, &tid(201), &repost(&w.b1, &w.b1c, &later(2)));
    w.host.put(&w.g, BOB, REPOST, &tid(202), &repost(&w.b1, &w.b1c, &later(3)));
    w.host.put(&w.g, CAROL, REPOST, &tid(203), &repost(&w.b1, &w.b1c, &later(4)));
    w.sync().await;
    let (a200, e201, b202) = (w.uri(ALICE, REPOST, 200), w.uri(ERIN, REPOST, 201), w.uri(BOB, REPOST, 202));
    let v = w.view(BOB, &w.b1).await.expect("view");
    assert_eq!(v["repostCount"], 3, "a read-only member's repost is not counted");
    assert_eq!(v["viewer"]["repost"], b202.as_str());
    assert_eq!(v["quoteCount"], 0);
    let v = w.view(ALICE, &w.b1).await.expect("view");
    assert_eq!((v["repostCount"].as_i64(), v["viewer"]["repost"].as_str()), (Some(3), Some(a200.as_str())));
    let v = w.view(CAROL, &w.b1).await.expect("view");
    assert!(v["viewer"].get("repost").is_none());
    // getFeed: reposts newest first, then the posts, one order across pages.
    let e90 = w.uri(ERIN, POST, 90);
    let want = vec![
        (w.b1.clone(), b202.clone()),
        (w.b1.clone(), e201.clone()),
        (w.b1.clone(), a200.clone()),
        // The posts share a time: by URI, Erin's after Bob's.
        (e90.clone(), String::new()),
        (w.b1.clone(), String::new()),
    ];
    for limit in [1, 2, 3, 100] {
        assert_eq!(w.feed(ALICE, None, limit).await, want, "limit {limit}");
    }
    let page = w.u.feed(ALICE, None, 1, None).await.expect("feed");
    let reason = &page.items[0]["reason"];
    assert_eq!(reason["$type"], "app.bsky.feed.defs#reasonRepost");
    assert_eq!(reason["by"]["did"], BOB);
    assert!(reason["by"]["handle"].is_string() && reason["indexedAt"] == "2026-11-14T11:03:00.000Z", "{reason}");
    assert_eq!(page.items[0]["post"]["record"]["text"], "bob one");
    // getAuthorFeed: the actor's reposts and posts.
    assert_eq!(w.feed(ALICE, Some(ERIN), 1).await, vec![(w.b1.clone(), e201.clone()), (e90.clone(), String::new())]);
    assert_eq!(w.feed(ERIN, Some(ALICE), 30).await, vec![(w.b1.clone(), a200.clone())], "the authority's repost");
    // Alice blocks Bob: every item of his post goes, and his repost.
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaaa22").await;
    assert_eq!(w.feed(ALICE, None, 30).await, vec![(e90.clone(), String::new())]);
    exec(&w.u.pool, "DELETE FROM blocks").await;
    // Bob blocks Erin: her repost leaves his count.
    crate::test_support::graph::block(&w.u.pool, BOB, ERIN, "3kblockaaaa23").await;
    assert_eq!(w.view(BOB, &w.b1).await.expect("v")["repostCount"], 2);
    exec(&w.u.pool, "DELETE FROM blocks").await;
    // Erin's write revoked: her repost drops from counts and feeds.
    w.host.group(&w.g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, false)]);
    w.full().await;
    assert_eq!(w.view(ALICE, &w.b1).await.expect("v")["repostCount"], 2);
    assert!(!w.feed(ALICE, None, 30).await.iter().any(|(_, r)| *r == e201));
    // A withheld subject, then a deleted one: no repost item stays.
    withhold(&w.u.pool, Removal::for_lane(), &w.b1).await.expect("withhold");
    assert!(w.feed(ALICE, None, 30).await.iter().all(|(p, _)| *p != w.b1));
    w.host.delete(&w.g, BOB, POST, &tid(100));
    w.sync().await;
    assert!(w.feed(ALICE, None, 30).await.iter().all(|(p, _)| *p != w.b1), "a deleted subject");
    w.db.drop_db().await;
}

/// Quotes: a hidden quote outside its space is `invalid`; a visible one is
/// a `viewRecord`, an unseeable, withheld or missing one `viewNotFound`,
/// one hidden only by a block with its author the block notice;
/// `recordWithMedia` keeps its media; a public quote is left for the
/// route; `quoteCount` counts what the viewer may see.
#[tokio::test]
async fn quote_embeds_and_counts() {
    let Some(w) = world("umbrae_reposts_quotes_quotes").await else { return };
    let g2 = group_space(ALICE, "3mbbbbbbbbbc2").expect("space");
    let elsewhere = g2.record(BOB, POST, &tid(5)).expect("u").to_string();
    let missing = w.uri(BOB, POST, 999);
    let public = format!("at://{PUBLIC}/app.bsky.feed.post/3kpublic");
    w.host.put(&w.g, ERIN, POST, &tid(300), &quote("erin quotes", &w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(301), &quote("elsewhere", &elsewhere, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(302), &quote_with_media("with media", &w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(303), &quote("missing", &missing, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(304), &quote("public", &public, &w.b1c));
    w.host.put(&w.g, CAROL, POST, &tid(305), &quote("read-only", &w.b1, &w.b1c));
    w.sync().await;
    let q = |n: u64| w.uri(ERIN, POST, n);
    assert_eq!(w.checked(&q(301)).await, "invalid", "a hidden quote outside its space");
    let stored: Option<String> = sqlx::query_scalar("SELECT quote FROM private_space_records WHERE uri = $1").bind(q(300)).fetch_one(&w.u.pool).await.expect("q");
    assert_eq!(stored.as_deref(), Some(w.b1.as_str()));
    // Visible: a viewRecord in the same space.
    let v = w.view(ALICE, &q(300)).await.expect("view");
    assert_eq!(v["embed"]["$type"], "app.bsky.embed.record#view");
    let r = &v["embed"]["record"];
    assert_eq!(r["$type"], "app.bsky.embed.record#viewRecord", "{v}");
    assert_eq!((r["uri"].as_str(), r["value"]["text"].as_str(), r["space"].as_str()), (Some(w.b1.as_str()), Some("bob one"), Some(w.g.to_string().as_str())));
    assert_eq!(r["author"]["did"], BOB);
    assert!(r["cid"].is_string() && r["indexedAt"].is_string() && r["labels"].is_array());
    // recordWithMedia: the record inside, the media as stored.
    let m = w.view(ALICE, &q(302)).await.expect("view");
    assert_eq!(m["embed"]["$type"], "app.bsky.embed.recordWithMedia#view");
    assert_eq!(m["embed"]["media"]["$type"], "app.bsky.embed.images");
    assert_eq!(m["embed"]["record"]["$type"], "app.bsky.embed.record#view");
    assert_eq!(m["embed"]["record"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    // Missing, and public (for the route): viewNotFound.
    let not_found = |v: &Value, uri: &str| v["embed"]["record"] == json!({"$type": "app.bsky.embed.record#viewNotFound", "uri": uri, "notFound": true});
    assert!(not_found(&w.view(ALICE, &q(303)).await.expect("v"), &missing));
    assert!(not_found(&w.view(ALICE, &q(304)).await.expect("v"), &public));
    // quoteCount: Erin's two quotes of b1, not the read-only member's.
    assert_eq!(w.view(ALICE, &w.b1).await.expect("v")["quoteCount"], 2);
    // Alice blocks Bob, publicly: the block notice, in Bluesky.s shape.
    crate::test_support::graph::block(&w.u.pool, ALICE, BOB, "3kblockaaaa22").await;
    let blocked = json!({"$type": "tools.umbrae.community.defs#blockedPost", "uri": w.b1, "blocked": true, "author": {"did": BOB, "viewer": {"blockedBy": false, "blocking": true}}});
    assert_eq!(w.view(ALICE, &q(300)).await.expect("v")["embed"]["record"], blocked);
    assert_eq!(w.view(CAROL, &q(300)).await.expect("v")["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "a third party");
    exec(&w.u.pool, "DELETE FROM blocks").await;
    // A collapsed quoted post is kept, with its labels.
    exec(&w.u.pool, &format!("INSERT INTO labels (subject, val) VALUES ('{}', '!hide')", w.b1)).await;
    let collapsed = w.view(ALICE, &q(300)).await.expect("v");
    assert_eq!(collapsed["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    exec(&w.u.pool, "DELETE FROM labels").await;
    // Withheld: viewNotFound.
    withhold(&w.u.pool, Removal::for_lane(), &w.b1).await.expect("withhold");
    assert!(not_found(&w.view(ALICE, &q(300)).await.expect("v"), &w.b1));
    // One level: a quote of a quote carries no embed inside its viewRecord.
    w.host.put(&w.g, BOB, POST, &tid(306), &quote("quote of a quote", &q(302), &w.b1c));
    w.sync().await;
    let deep = w.view(ALICE, &w.uri(BOB, POST, 306)).await.expect("v");
    assert_eq!(deep["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord");
    assert!(deep["embed"]["record"].get("embeds").is_none() && deep["embed"]["record"]["value"]["embed"].is_object());
    w.db.drop_db().await;
}

/// Repost and quote notifications reach the subject's author, never for
/// their own; one post is one notification (reply, else quote, else
/// mention, after gating); a repost carries its record; leaving the group
/// hides them.
#[tokio::test]
async fn repost_and_quote_notifications() {
    let Some(w) = world("umbrae_reposts_quotes_notes").await else { return };
    w.u.unread_count(BOB).await.expect("seed");
    w.host.put(&w.g, ERIN, REPOST, &tid(400), &repost(&w.b1, &w.b1c, &later(1)));
    w.host.put(&w.g, BOB, REPOST, &tid(401), &repost(&w.b1, &w.b1c, &later(2)));
    w.host.put(&w.g, ALICE, POST, &tid(402), &with_mention(as_reply(quote("all three", &w.b1, &w.b1c), &w.b1, &w.b1c), BOB));
    w.host.put(&w.g, ERIN, POST, &tid(403), &with_mention(quote("quote and mention", &w.b1, &w.b1c), BOB));
    w.host.put(&w.g, BOB, POST, &tid(404), &quote("self quote", &w.b1, &w.b1c));
    w.sync().await;
    let (e400, a402, e403) = (w.uri(ERIN, REPOST, 400), w.uri(ALICE, POST, 402), w.uri(ERIN, POST, 403));
    let mut got = w.notes(BOB).await;
    got.sort();
    let mut want = vec![("quote".to_string(), e403.clone()), ("reply".to_string(), a402.clone()), ("repost".to_string(), e400.clone())];
    want.sort();
    assert_eq!(got, want);
    let (page, _) = w.u.notifications(BOB, 50, None).await.expect("n");
    for n in &page.items {
        assert_eq!(n["subject"], w.b1, "{n}");
        if n["reason"] == "repost" {
            assert_eq!(n["record"]["$type"], REPOST);
            assert_eq!(n["record"]["subject"]["uri"], w.b1);
        }
        if n["reason"] == "quote" {
            assert_eq!(n["record"]["text"], "quote and mention");
        }
    }
    assert_eq!(w.unread(BOB).await, 3);
    // The subject withheld: the reply, quote and repost go; the mentions stay.
    withhold(&w.u.pool, Removal::for_lane(), &w.b1).await.expect("withhold");
    let mut got = w.notes(BOB).await;
    got.sort();
    assert_eq!(got, vec![("mention".to_string(), a402.clone()), ("mention".to_string(), e403.clone())]);
    // Bob leaves the group: nothing.
    w.host.delete(&w.g, ALICE, MEMBER_RECORD, &did_to_record_key(BOB));
    w.full().await;
    assert!(w.notes(BOB).await.is_empty());
    assert_eq!(w.unread(BOB).await, 0);
    w.db.drop_db().await;
}

impl World {
    async fn unread(&self, who: &str) -> usize {
        self.u.unread_count(who).await.expect("unread")
    }
}

/// The v0.4.0 re-sync: queued once for every held space; it turns held
/// `other` reposts into `repost`, fills `quote`, and a post the stricter
/// rules refuse turns `invalid`, losing its mentions and notifications;
/// `first_at` is kept, but for a row turning valid.
#[tokio::test]
async fn v040_resync() {
    let Some(w) = world("umbrae_reposts_quotes_resync").await else { return };
    w.u.unread_count(BOB).await.expect("seed");
    w.host.put(&w.g, ERIN, REPOST, &tid(500), &repost(&w.b1, &w.b1c, &later(1)));
    w.host.put(&w.g, ERIN, POST, &tid(501), &quote("q", &w.b1, &w.b1c));
    // recordWithMedia without its media: refused from v0.4.0.
    let half = json!({"$type": POST, "text": "half", "createdAt": AT, "embed": {"$type": "app.bsky.embed.recordWithMedia", "record": {"record": sref(&format!("at://{PUBLIC}/app.bsky.feed.post/3kpublic"), &w.b1c)}}});
    w.host.put(&w.g, ERIN, POST, &tid(502), &with_mention(half, BOB));
    w.sync().await;
    let (r500, q501, h502) = (w.uri(ERIN, REPOST, 500), w.uri(ERIN, POST, 501), w.uri(ERIN, POST, 502));
    assert_eq!(w.checked(&h502).await, "invalid");
    // As v0.3.0 held them.
    exec(&w.u.pool, &format!("UPDATE private_space_records SET checked = 'other', created_at = NULL, reply_parent = NULL WHERE uri = '{r500}'")).await;
    exec(&w.u.pool, &format!("UPDATE private_space_records SET quote = NULL WHERE uri = '{q501}'")).await;
    exec(&w.u.pool, &format!("UPDATE private_space_records SET checked = 'post', created_at = '{AT}' WHERE uri = '{h502}'")).await;
    exec(&w.u.pool, &format!("DELETE FROM worker_state WHERE key = '{}'", super::super::notifications::BACKFILL_KEY)).await;
    w.u.backfill_mentions().await.expect("backfill");
    assert!(w.notes(BOB).await.contains(&("mention".to_string(), h502.clone())));
    let first = |u: Arc<Umbrae>| async move {
        sqlx::query_as::<_, (String, DateTime<Utc>)>("SELECT uri, first_at FROM private_space_records ORDER BY uri").fetch_all(&u.pool).await.expect("first")
    };
    let before = first(Arc::clone(&w.u)).await;
    // Queued once, for the held space.
    assert_eq!(w.u.resync_v040().await.expect("queue"), vec![w.gid]);
    assert!(w.u.resync_v040().await.expect("again").is_empty(), "once");
    let flag: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(V040_RESYNC_KEY).fetch_optional(&w.u.pool).await.expect("flag");
    assert_eq!(flag, Some(json!("done")));
    // The queued full sync.
    w.full().await;
    assert_eq!(w.checked(&r500).await, "repost");
    let (parent, quoted): (Option<String>, Option<String>) = sqlx::query_as(&format!(
        "SELECT (SELECT reply_parent FROM private_space_records WHERE uri = '{r500}'), (SELECT quote FROM private_space_records WHERE uri = '{q501}')"
    ))
    .fetch_one(&w.u.pool)
    .await
    .expect("row");
    assert_eq!((parent.as_deref(), quoted.as_deref()), (Some(w.b1.as_str()), Some(w.b1.as_str())));
    assert_eq!(w.checked(&h502).await, "invalid");
    let mentions: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_mentions WHERE uri = $1").bind(&h502).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(mentions, 0, "a post turning invalid loses its mentions");
    let notes = w.notes(BOB).await;
    assert!(!notes.iter().any(|(_, u)| *u == h502), "and its notifications");
    assert!(notes.contains(&("repost".to_string(), r500.clone())) && notes.contains(&("quote".to_string(), q501.clone())), "{notes:?}");
    // first_at is kept, but a row turning valid takes the earlier of its
    // own and its record's time (§32.9).
    let after = first(Arc::clone(&w.u)).await;
    let without = |rows: &[(String, DateTime<Utc>)]| rows.iter().filter(|(u, _)| *u != r500).cloned().collect::<Vec<_>>();
    assert_eq!(without(&after), without(&before), "first_at is kept");
    let at = |rows: &[(String, DateTime<Utc>)]| rows.iter().find(|(u, _)| *u == r500).map(|(_, t)| *t).expect("r500");
    assert!(at(&after) < at(&before), "the repost turning valid keeps its record's earlier time");
    w.db.drop_db().await;
}

/// The rebuilt parent-author index and the new repost, quote and widened
/// feed and author indexes serve their reads.
#[tokio::test]
async fn indexes_are_used() {
    let Some(w) = world("umbrae_reposts_quotes_indexes").await else { return };
    let mut conn = w.u.pool.acquire().await.expect("conn");
    sqlx::query("SET enable_seqscan = off").execute(&mut *conn).await.expect("set");
    for (sql, index) in [
        (
            "SELECT uri FROM private_space_records WHERE split_part(reply_parent, '/', 5) = 'did:plc:x' AND checked = 'repost' ORDER BY first_at DESC, uri COLLATE \"C\" DESC LIMIT 5",
            "private_space_records_parent_author",
        ),
        (
            "SELECT uri FROM private_space_records WHERE split_part(quote, '/', 5) = 'did:plc:x' AND checked = 'post' AND quote IS NOT NULL ORDER BY first_at DESC, uri COLLATE \"C\" DESC LIMIT 5",
            "private_space_records_quote_author",
        ),
        ("SELECT space_id FROM private_space_records WHERE checked = 'repost' AND reply_parent = ANY(ARRAY['at://x'])", "private_space_records_repost_subject"),
        ("SELECT space_id FROM private_space_records WHERE checked = 'post' AND quote IS NOT NULL AND quote = ANY(ARRAY['at://x'])", "private_space_records_quote"),
        (
            "SELECT uri FROM private_space_records WHERE checked IN ('post', 'repost') AND space_id = ANY(ARRAY[1]::bigint[]) ORDER BY created_at DESC, uri COLLATE \"C\" DESC LIMIT 5",
            "private_space_records_feed",
        ),
        (
            "SELECT uri FROM private_space_records WHERE checked IN ('post', 'repost') AND repo = 'did:plc:x' ORDER BY created_at DESC, uri COLLATE \"C\" DESC LIMIT 5",
            "private_space_records_author",
        ),
    ] {
        let plan: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN {sql}")).fetch_all(&mut *conn).await.expect("explain");
        assert!(plan.iter().any(|l| l.contains(index)), "{index}: {plan:?}");
    }
    let predicate: String = sqlx::query_scalar("SELECT pg_get_indexdef('private_space_records_parent_author'::regclass)").fetch_one(&mut *conn).await.expect("def");
    assert!(predicate.contains("'repost'"), "{predicate}");
    drop(conn);
    w.db.drop_db().await;
}

/// Over HTTP: `getFeed` carries repost items; a public quote is hydrated
/// through the public views (also inside `recordWithMedia`), a hidden one
/// is never sent there; `getPosts` and `getAuthorFeed` the same.
#[tokio::test]
async fn public_quotes_over_http() {
    use crate::kryphocron_glue::jwt::testing::{AUDIENCE_HOST, StubFetcher, mint, signing_key, verifier};
    let Some(w) = world("umbrae_reposts_quotes_http").await else { return };
    let public = crate::hydration::testing::post(&w.u.pool, PUBLIC, "3kpublic", "a public post", None, None).await;
    let gone = format!("at://{PUBLIC}/app.bsky.feed.post/3kgone");
    w.host.put(&w.g, ERIN, POST, &tid(600), &quote("quoting public", &public, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(601), &quote_with_media("public with media", &public, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(602), &quote("quoting gone", &gone, &w.b1c));
    w.host.put(&w.g, ERIN, POST, &tid(603), &quote("quoting hidden", &w.b1, &w.b1c));
    w.host.put(&w.g, ERIN, REPOST, &tid(604), &repost(&w.b1, &w.b1c, &later(1)));
    // A reply under the public post, held from before Umbrae v0.11.0's rule.
    let c605 = w.host.put(&w.g, ERIN, POST, &tid(605), &as_reply(post("replying to public"), &public, &w.b1c));
    sqlx::query("INSERT INTO private_umbrae_grandfathered (uri, cid, space_id, repo) VALUES ($1, $2, $3, $4)")
        .bind(w.uri(ERIN, POST, 605))
        .bind(c605.to_string())
        .bind(w.gid)
        .bind(ERIN)
        .execute(&w.u.pool)
        .await
        .expect("list");
    w.sync().await;
    // The slot finder skips hidden URIs: they never reach the public views.
    let mut hidden = w.view(BOB, &w.uri(ERIN, POST, 603)).await.expect("v");
    hidden["embed"]["record"] = super::super::serve::quote_not_found(&w.b1);
    assert!(routes::public_quote_slot(&mut hidden).is_none());
    let fetcher = StubFetcher::default();
    fetcher.set_key(BOB, signing_key(3));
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
    let cfg = crate::xrpc::router::FinalConfig { not_ready_retry_secs: 7, public: crate::honest_501::PublicMessages::default() };
    let router = crate::xrpc::router::finalize(routes::router(state, true), app, cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move { axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>()).await.expect("serve") });
    let call = |nsid: &'static str, body: Value| {
        let base = base.clone();
        async move {
            let token = mint(&signing_key(3), BOB, &format!("did:web:{AUDIENCE_HOST}"), Some(nsid));
            let r = reqwest::Client::new()
                .post(format!("{base}/xrpc/{nsid}"))
                .header("authorization", format!("Bearer {token}"))
                .header(routes::DIRECT_HEADER, "1")
                .json(&body)
                .send()
                .await
                .expect("request");
            (r.status().as_u16(), r.json::<Value>().await.unwrap_or(Value::Null))
        }
    };
    let (status, feed) = call(routes::GET_FEED, json!({})).await;
    assert_eq!(status, 200, "{feed}");
    let by_uri = |items: &Value, key: Option<&str>| -> std::collections::HashMap<String, Value> {
        items
            .as_array()
            .into_iter()
            .flatten()
            .filter(|i| i.get("reason").is_none())
            .map(|i| key.map_or(i, |k| &i[k]))
            .filter_map(|p| Some((p["uri"].as_str()?.to_string(), p.clone())))
            .collect()
    };
    let posts = by_uri(&feed["feed"], Some("post"));
    let p600 = &posts[&w.uri(ERIN, POST, 600)];
    assert_eq!(p600["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{p600}");
    assert_eq!((p600["embed"]["record"]["uri"].as_str(), p600["embed"]["record"]["value"]["text"].as_str()), (Some(public.as_str()), Some("a public post")));
    assert_eq!(p600["embed"]["record"]["author"]["did"], PUBLIC);
    let p601 = &posts[&w.uri(ERIN, POST, 601)];
    assert_eq!(p601["embed"]["record"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{p601}");
    assert_eq!(p601["embed"]["media"]["$type"], "app.bsky.embed.images");
    let p602 = &posts[&w.uri(ERIN, POST, 602)];
    assert_eq!(p602["embed"]["record"]["$type"], "app.bsky.embed.record#viewNotFound", "a public post that does not hydrate");
    let p603 = &posts[&w.uri(ERIN, POST, 603)];
    assert_eq!((p603["embed"]["record"]["$type"].as_str(), p603["embed"]["record"]["space"].as_str()), (Some("app.bsky.embed.record#viewRecord"), Some(w.g.to_string().as_str())));
    let reposts: Vec<&Value> = feed["feed"].as_array().into_iter().flatten().filter(|i| i.get("reason").is_some()).collect();
    assert_eq!(reposts.len(), 1);
    assert_eq!((reposts[0]["reason"]["uri"].as_str(), reposts[0]["post"]["uri"].as_str()), (Some(w.uri(ERIN, REPOST, 604).as_str()), Some(w.b1.as_str())));
    // getPosts and getAuthorFeed hydrate the same way.
    let (_, got) = call(routes::GET_POSTS, json!({"uris": [w.uri(ERIN, POST, 600)]})).await;
    assert_eq!(got["posts"][0]["embed"]["record"]["$type"], "app.bsky.embed.record#viewRecord", "{got}");
    let (_, author) = call(routes::GET_AUTHOR_FEED, json!({"actor": ERIN})).await;
    let posts = by_uri(&author["feed"], Some("post"));
    assert_eq!(posts[&w.uri(ERIN, POST, 601)]["embed"]["record"]["record"]["uri"], public.as_str());
    // The public parent: a threadViewPost; once Bob blocks its author,
    // Bluesky's own blockedPost, and the public quote `#viewBlocked`.
    let (status, thread) = call(routes::GET_POST_THREAD, json!({"uri": w.uri(ERIN, POST, 605)})).await;
    assert_eq!(status, 200, "{thread}");
    assert_eq!(thread["thread"]["parent"]["$type"], "app.bsky.feed.defs#threadViewPost", "{thread}");
    crate::test_support::graph::block(&w.u.pool, BOB, PUBLIC, "3kblockaaaa41").await;
    let (_, thread) = call(routes::GET_POST_THREAD, json!({"uri": w.uri(ERIN, POST, 605)})).await;
    let parent = &thread["thread"]["parent"];
    assert_eq!((parent["$type"].as_str(), parent["uri"].as_str(), parent["blocked"].as_bool()), (Some("app.bsky.feed.defs#blockedPost"), Some(public.as_str()), Some(true)), "{thread}");
    assert_eq!(parent["author"]["did"], PUBLIC);
    assert!(parent["author"]["viewer"]["blocking"].is_string(), "{parent}");
    assert!(parent.get("post").is_none());
    let (_, got) = call(routes::GET_POSTS, json!({"uris": [w.uri(ERIN, POST, 600)]})).await;
    let quoted = &got["posts"][0]["embed"]["record"];
    assert_eq!((quoted["$type"].as_str(), quoted["uri"].as_str(), quoted["author"]["did"].as_str()), (Some("app.bsky.embed.record#viewBlocked"), Some(public.as_str()), Some(PUBLIC)), "{got}");
    assert!(quoted.get("value").is_none());
    w.db.drop_db().await;
}
