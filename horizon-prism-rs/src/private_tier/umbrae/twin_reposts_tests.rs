//! umbrae-sync §33: hidden reposts for cairn (record versions,
//! twin takedowns), same-space quotes listed by `quoteOf`, and Umbrae
//! v0.4.3's labels on hidden reposts.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae::space::group_policy;
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::duty::{ListBy, hidden_record};
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::labelers::{LIST_LABELERS, Labelers, PULL_RECORDS};
use super::super::takedown::{Removal, Restore, restore_state, withhold};
use super::super::Umbrae;
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::labelers::{A, OnlyService, SERVICE, listed, page};
use super::serving::people;
use crate::aster::holders::RevealHolders;
use crate::moderation::cairn::Calls;
use crate::moderation::cairn::testing::Stub;
use crate::moderation::label_service::LabelService;
use crate::test_support::TestDb;

const DAVE: &str = "did:plc:umbraedaveddddddddddddddd";
const ERIN: &str = "did:plc:umbraeerineeeeeeeeeeeeee";
const POST: &str = "tools.umbrae.post";
const REPOST: &str = "tools.umbrae.repost";

fn sref(uri: &str, cid: &Cid) -> Value {
    json!({"uri": uri, "cid": cid.to_string()})
}

fn repost(subject: &str, cid: &Cid) -> Value {
    json!({"$type": REPOST, "subject": sref(subject, cid), "createdAt": "2026-11-14T11:00:00.000Z"})
}

fn quote(text: &str, target: &str, cid: &Cid, at: &str) -> Value {
    json!({"$type": POST, "text": text, "createdAt": at, "embed": {"$type": "app.bsky.embed.record", "record": sref(target, cid)}})
}

/// The group (Alice's; Bob and Erin write, Carol reads), Erin's post `e1`
/// and Bob's repost of it `r1`, everyone but Dave a ready member.
struct World {
    db: TestDb,
    host: Host,
    u: Arc<Umbrae>,
    g: SpaceRef,
    gid: i64,
    e1: String,
    e1c: Cid,
    r1: String,
}

impl World {
    fn uri(&self, repo: &str, collection: &str, n: u64) -> String {
        self.g.record(repo, collection, &tid(n)).expect("uri").to_string()
    }

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn checked(&self, uri: &str) -> String {
        sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&self.u.pool).await.expect("checked")
    }
}

async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &group_policy(None), &[(BOB, true, true), (CAROL, true, false), (ERIN, true, true)]);
    let e1c = host.put(&g, ERIN, POST, &tid(100), &post("erin one"));
    let e1 = g.record(ERIN, POST, &tid(100)).expect("uri").to_string();
    host.put(&g, BOB, REPOST, &tid(200), &repost(&e1, &e1c));
    let r1 = g.record(BOB, REPOST, &tid(200)).expect("uri").to_string();
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    u.sync_one(gid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, ERIN]).await;
    Some(World { db, host, u, g, gid, e1, e1c, r1 })
}

/// getRecordVersions answers a hidden repost as it does a post: its value
/// (the subject kept) and live state; withheld (a twin's takedown of the
/// repost URI) it is not held; the takedown's end brings it back.
#[tokio::test]
async fn record_versions_for_hidden_reposts() {
    let Some(w) = world("umbrae_twin_reposts_versions").await else { return };
    assert_eq!(w.checked(&w.r1).await, "repost");
    let (uri, kind) = hidden_record(&w.r1).expect("a hidden repost");
    assert_eq!(kind, "repost");
    assert_eq!(hidden_record(&w.e1).map(|(_, k)| k), Some("post"));
    assert!(hidden_record(&w.uri(BOB, "tools.umbrae.like", 1)).is_none(), "a like is neither");
    let same = |a: &str, b: &str| a == b;
    let body = w.u.record_versions(&uri, kind, None, same).await.expect("read").expect("held");
    assert_eq!(body["uri"], w.r1);
    assert_eq!(body["versions"][0]["value"]["$type"], REPOST);
    assert_eq!(body["versions"][0]["value"]["subject"]["uri"], w.e1);
    let cid = body["live"]["cid"].as_str().expect("cid").to_string();
    assert_eq!(body["versions"][0]["cid"], cid);
    assert_eq!(body["degraded"], false);
    // The asked CID filters; the post reader never answers a repost.
    let other = w.u.record_versions(&uri, kind, Some("bafyother"), same).await.expect("read").expect("held");
    assert!(other["versions"].as_array().expect("v").is_empty());
    assert!(w.u.record_versions(&uri, "post", None, same).await.expect("read").is_err(), "a repost is no post");
    // A twin's takedown of the repost URI withholds it: not held.
    sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(&w.r1).execute(&w.u.pool).await.expect("takedown");
    assert_eq!(withhold(&w.u.pool, Removal::for_lane(), &w.r1).await.expect("withhold"), 1);
    assert_eq!(w.checked(&w.r1).await, "withheld");
    assert!(w.u.record_versions(&uri, kind, None, same).await.expect("read").is_err(), "a withheld repost is not held");
    w.sync().await;
    assert_eq!(w.checked(&w.r1).await, "withheld", "a sync keeps it withheld");
    assert_ne!(restore_state(&w.u.pool, Some(&w.u), &w.r1).await.expect("s"), Restore::Found);
    // The takedown ends: two syncs fetch it back, and the restore is found.
    sqlx::query("UPDATE takedowns SET state = 'restoring' WHERE subject = $1").bind(&w.r1).execute(&w.u.pool).await.expect("end");
    w.sync().await;
    w.sync().await;
    assert_eq!(w.checked(&w.r1).await, "repost");
    assert_eq!(restore_state(&w.u.pool, Some(&w.u), &w.r1).await.expect("s"), Restore::Found);
    w.db.drop_db().await;
}

/// `quoteOf` a hidden post lists its own space's quoting posts, newest
/// first and paged, without text or embed; a withheld quote is not listed.
#[tokio::test]
async fn quotes_of_a_hidden_post_are_listed() {
    let Some(w) = world("umbrae_twin_reposts_quotes").await else { return };
    w.host.put(&w.g, BOB, POST, &tid(300), &quote("bob quotes", &w.e1, &w.e1c, "2026-11-14T12:00:00.000Z"));
    w.host.put(&w.g, ERIN, POST, &tid(301), &quote("erin quotes", &w.e1, &w.e1c, "2026-11-14T13:00:00.000Z"));
    w.host.put(&w.g, BOB, POST, &tid(302), &post("no quote"));
    w.sync().await;
    let (q1, q2) = (w.uri(BOB, POST, 300), w.uri(ERIN, POST, 301));
    let listed = w.u.list_hidden(ListBy::QuoteOf(&w.e1), ("infinity", ""), 25).await.expect("list");
    assert_eq!(listed.iter().map(|i| i.1.clone()).collect::<Vec<_>>(), [q2.clone(), q1.clone()]);
    for (_, _, item) in &listed {
        assert_eq!(item["verified"], true);
        assert!(item["value"].get("text").is_none() && item["value"].get("embed").is_none(), "no text or embed");
    }
    // Paged: after the first, the second.
    let first = &listed[0];
    let at = crate::hydration::ts(first.0);
    let next = w.u.list_hidden(ListBy::QuoteOf(&w.e1), (&at, &first.1), 1).await.expect("list");
    assert_eq!(next.iter().map(|i| i.1.clone()).collect::<Vec<_>>(), std::slice::from_ref(&q1));
    // A quote of another post, or of nothing held, lists nothing.
    assert!(w.u.list_hidden(ListBy::QuoteOf(&w.uri(BOB, POST, 302)), ("infinity", ""), 25).await.expect("list").is_empty());
    // Withheld: not listed.
    withhold(&w.u.pool, Removal::for_lane(), &q2).await.expect("withhold");
    let left = w.u.list_hidden(ListBy::QuoteOf(&w.e1), ("infinity", ""), 25).await.expect("list");
    assert_eq!(left.iter().map(|i| i.1.clone()).collect::<Vec<_>>(), [q1]);
    w.db.drop_db().await;
}

fn label(rkey: &str, uri: &str, val: &str) -> Value {
    json!({"labeler": A, "collection": "tools.umbrae.label", "rkey": rkey, "value": {
        "$type": "tools.umbrae.label", "ver": 1, "src": A, "uri": uri, "val": val, "cts": "2026-11-13T11:00:00.000Z"}})
}

fn vals(m: &std::collections::HashMap<String, Vec<Value>>, uri: &str) -> Vec<String> {
    let mut v: Vec<String> = m.get(uri).map(|l| l.iter().filter_map(|x| x["val"].as_str().map(str::to_string)).collect()).unwrap_or_default();
    v.sort();
    v
}

/// Umbrae v0.4.3: a label on a hidden repost is stored, and shown only to
/// viewers who may see the repost and the post it reposts
/// (`can_view_repost_label`); a withheld repost's label is shown to no
/// one; a post's label still follows `can_view_label`.
#[tokio::test]
async fn repost_labels_follow_the_repost_and_its_post() {
    let Some(w) = world("umbrae_twin_reposts_repost_labels").await else { return };
    let stub = Arc::new(Stub::default());
    let service = Arc::new(LabelService {
        did: SERVICE.into(),
        key: crate::moderation::profiles::tests::key(),
        docs: Arc::new(OnlyService),
        calls: Arc::clone(&stub) as Arc<dyn Calls>,
        records: Arc::new(crate::moderation::profiles::tests::Records::default()),
        kryphocron: Vec::new(),
        profiles: None,
    });
    let l = Arc::new(Labelers::new(Some(service), RevealHolders::new(None, None)));
    let _ = w.u.labelers.set(Arc::clone(&l));
    stub.answer(LIST_LABELERS, listed(&[(A, "labels_only", "active")]));
    // A label on a repost prism never held, beside the two.
    let never = w.uri(ERIN, REPOST, 999);
    stub.answer(PULL_RECORDS, page(vec![label("3mbaaaaaaacc2", &w.r1, "spam"), label("3mbaaaaaaacc3", &w.e1, "rude"), label("3mbaaaaaaacc4", &never, "spam")], "1"));
    stub.answer(PULL_RECORDS, page(vec![], "1"));
    w.u.labeler_round(&l).await;
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_labels WHERE uri = $1").bind(&w.r1).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(stored, 1, "the repost's label is valid at v0.4.3");
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_labels WHERE uri = $1").bind(&never).fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(held, 1, "stored: cairn sends raw records, prism filters");
    // Fail closed: no repost record held, so no subject: nobody sees it,
    // not even the space's owner.
    for viewer in [ALICE, BOB, CAROL, ERIN, DAVE] {
        assert!(w.u.labels_for(viewer, std::slice::from_ref(&never)).await.expect("labels").is_empty(), "{viewer}");
    }
    let asked = [w.r1.clone(), w.e1.clone()];
    // Members who may see both see both labels.
    for viewer in [ALICE, CAROL, ERIN] {
        let got = w.u.labels_for(viewer, &asked).await.expect("labels");
        assert_eq!((vals(&got, &w.r1), vals(&got, &w.e1)), (vec!["spam".to_string()], vec!["rude".to_string()]), "{viewer}");
    }
    // Not a member of the space: neither.
    assert!(w.u.labels_for(DAVE, &asked).await.expect("labels").is_empty());
    // Carol blocks Erin: Bob's repost she may see, Erin's post she may not,
    // so neither label.
    crate::test_support::graph::block(&w.u.pool, CAROL, ERIN, "3kblockaaaa22").await;
    let got = w.u.labels_for(CAROL, &asked).await.expect("labels");
    assert!(vals(&got, &w.r1).is_empty() && vals(&got, &w.e1).is_empty(), "{got:?}");
    sqlx::query("DELETE FROM blocks").execute(&w.u.pool).await.expect("unblock");
    // Carol blocks Bob, the reposter: the post's label stays, the repost's goes.
    crate::test_support::graph::block(&w.u.pool, CAROL, BOB, "3kblockaaaa23").await;
    let got = w.u.labels_for(CAROL, &asked).await.expect("labels");
    assert_eq!((vals(&got, &w.r1), vals(&got, &w.e1)), (Vec::<String>::new(), vec!["rude".to_string()]));
    sqlx::query("DELETE FROM blocks").execute(&w.u.pool).await.expect("unblock");
    // The getLabels subject check takes a hidden repost.
    assert!(matches!(umbrae_lexicons::label_subject(&w.r1), Some(umbrae_lexicons::LabelSubject::HiddenRepost(_))));
    // Withheld: its subject is gone from the row, so no one sees its label.
    withhold(&w.u.pool, Removal::for_lane(), &w.r1).await.expect("withhold");
    let got = w.u.labels_for(ALICE, &asked).await.expect("labels");
    assert_eq!((vals(&got, &w.r1), vals(&got, &w.e1)), (Vec::<String>::new(), vec!["rude".to_string()]));
    // The repost record gone entirely: still nobody.
    sqlx::query("DELETE FROM private_space_records WHERE uri = $1").bind(&w.r1).execute(&w.u.pool).await.expect("delete");
    for viewer in [ALICE, CAROL, ERIN] {
        assert!(vals(&w.u.labels_for(viewer, &asked).await.expect("labels"), &w.r1).is_empty(), "{viewer}");
    }
    w.db.drop_db().await;
}

/// The one-time v0.4.3 full pull: the first load makes the next pull full
/// and records it; a second load leaves the pull state alone.
#[tokio::test]
async fn v043_full_pull_runs_once() {
    let Some(w) = world("umbrae_twin_reposts_full_pull").await else { return };
    let l = Labelers::new(None, RevealHolders::new(None, None));
    w.u.load_labelers(&l).await.expect("load");
    assert!(l.pull_state().full_pending, "the next pull is full");
    let done: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1")
        .bind(super::super::labelers::V043_FULL_PULL_KEY)
        .fetch_optional(&w.u.pool)
        .await
        .expect("key");
    assert_eq!(done, Some(json!("done")));
    let mut p = l.pull_state();
    p.full_pending = false;
    sqlx::query("UPDATE worker_state SET value = $2 WHERE key = $1")
        .bind(super::super::labelers::CURSOR_KEY)
        .bind(sqlx::types::Json(&p))
        .execute(&w.u.pool)
        .await
        .expect("clear");
    let again = Labelers::new(None, RevealHolders::new(None, None));
    w.u.load_labelers(&again).await.expect("load");
    assert!(!again.pull_state().full_pending, "once only");
    w.db.drop_db().await;
}

/// A public twin: cairn lists a public moderation labeler's Umbrae side
/// under the labeler's public DID with `public: true`. It is held, shown to
/// every ready member in getLabelers with `public: true` (no other entry
/// carries the field), its labels reach hidden post views with `src` that
/// DID, and the marker survives a restart; an entry that is public and a
/// community labeler at once is left out, its records ignored.
#[tokio::test]
async fn public_twin_is_shown_to_every_ready_member() {
    use super::super::context::Ctx;
    const TWIN: &str = "did:plc:umbraetwinpppppppppppppp";
    const BOTH: &str = "did:plc:umbraetwinqqqqqqqqqqqqqq";
    const OWN: &str = "did:web:prism.example#umbrae_app";
    let Some(w) = world("umbrae_public_twin").await else { return };
    let stub = Arc::new(Stub::default());
    let service = Arc::new(LabelService {
        did: SERVICE.into(),
        key: crate::moderation::profiles::tests::key(),
        docs: Arc::new(OnlyService),
        calls: Arc::clone(&stub) as Arc<dyn Calls>,
        records: Arc::new(crate::moderation::profiles::tests::Records::default()),
        kryphocron: Vec::new(),
        profiles: None,
    });
    let l = Arc::new(Labelers::new(Some(service), RevealHolders::new(None, None)));
    let _ = w.u.labelers.set(Arc::clone(&l));
    stub.answer(
        LIST_LABELERS,
        crate::moderation::cairn::testing::json(
            200,
            &json!({"labelers": [
                {"id": TWIN, "kind": "moderation", "state": "active", "public": true},
                {"id": A, "kind": "labels_only", "state": "active"},
                {"id": BOTH, "kind": "moderation", "state": "active", "public": true, "community": {"app": OWN, "key": "art"},
                 "policy": {"$type": "com.atproto.managedspace.policy", "managingApp": OWN, "publishPolicy": true}},
            ]}),
        ),
    );
    let by = |labeler: &str, rkey: &str, uri: &str, val: &str| {
        json!({"labeler": labeler, "collection": "tools.umbrae.label", "rkey": rkey, "value": {
            "$type": "tools.umbrae.label", "ver": 1, "src": labeler, "uri": uri, "val": val, "cts": "2026-11-13T11:00:00.000Z"}})
    };
    stub.answer(
        PULL_RECORDS,
        page(vec![by(TWIN, "3mbaaaaaaacc2", &w.e1, "rude"), by(TWIN, "3mbaaaaaaacc3", &w.r1, "spam"), by(A, "3mbaaaaaaacc4", &w.e1, "spoiler"), by(BOTH, "3mbaaaaaaacc5", &w.e1, "gore")], "1"),
    );
    stub.answer(PULL_RECORDS, page(vec![], "1"));
    w.u.labeler_round(&l).await;
    assert_eq!(l.all().len(), 2, "the public community entry is left out");
    assert!(l.by_id(BOTH).is_none());
    let twin = l.by_id(TWIN).expect("held");
    assert!(twin.public && !twin.community && twin.writer.is_none());
    assert!(!l.by_id(A).expect("held").public);
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM private_space_labels").fetch_one(&w.u.pool).await.expect("n");
    assert_eq!(stored, 3, "the left-out entry's label is ignored");
    // getLabelers: every ready member sees it, marked; the other entry
    // carries no `public`.
    for viewer in [ALICE, BOB, CAROL, ERIN] {
        let view = w.u.labelers_view(viewer).await.expect("view");
        let ls = view["labelers"].as_array().expect("list");
        assert_eq!(ls.len(), 2, "{viewer}");
        let entry = |did: &str| ls.iter().find(|x| x["did"] == did).cloned().expect("listed");
        let t = entry(TWIN);
        assert_eq!((t["public"].as_bool(), t["kind"].as_str(), t["state"].as_str()), (Some(true), Some("moderation"), Some("active")), "{viewer}");
        assert!(entry(A).get("public").is_none(), "{viewer}");
    }
    // Hidden post views: its labels, `src` the public DID.
    let asked = [w.r1.clone(), w.e1.clone()];
    let from = |m: &std::collections::HashMap<String, Vec<Value>>, uri: &str| -> Vec<String> {
        let mut v: Vec<String> = m.get(uri).into_iter().flatten().filter(|x| x["src"] == TWIN).filter_map(|x| x["val"].as_str().map(str::to_string)).collect();
        v.sort();
        v
    };
    for viewer in [ALICE, CAROL, ERIN] {
        let got = w.u.hidden_post_labels(Some(viewer), &asked, &Ctx::default()).await.expect("labels");
        assert_eq!((from(&got, &w.e1), from(&got, &w.r1)), (vec!["rude".to_string()], vec!["spam".to_string()]), "{viewer}");
        assert_eq!(vals(&got, &w.e1), ["rude", "spoiler"], "{viewer}");
    }
    // Not a ready member: none of an Umbrae labeler's.
    let got = w.u.hidden_post_labels(Some(DAVE), &asked, &Ctx::default()).await.expect("labels");
    assert!(from(&got, &w.e1).is_empty() && from(&got, &w.r1).is_empty());
    // The marker survives a restart.
    let again = Labelers::new(None, RevealHolders::new(None, None));
    assert_eq!(w.u.load_labelers(&again).await.expect("load"), 2);
    assert!(again.by_id(TWIN).expect("held").public && !again.by_id(A).expect("held").public);
    // A row marked public and community at once is not held.
    sqlx::query("UPDATE private_spaces SET labeler_community = true WHERE authority = $1 AND kind = 'labeler'").bind(TWIN).execute(&w.u.pool).await.expect("mark");
    let closed = Labelers::new(None, RevealHolders::new(None, None));
    assert_eq!(w.u.load_labelers(&closed).await.expect("load"), 1);
    assert!(closed.by_id(TWIN).is_none());
    w.db.drop_db().await;
}
