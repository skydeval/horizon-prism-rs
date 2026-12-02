//! Umbrae v0.11.0: no Umbrae reply under a public post, and the posts held
//! before the rule, kept by their exact `(uri, cid)`.

use std::sync::Arc;

use serde_json::{Value, json};
use umbrae_core::Cid;
use umbrae_core::uri::SpaceRef;

use super::super::Umbrae;
use super::super::engine::Synced;
use super::super::fake::{Host, tid};
use super::super::public_replies::UPGRADE_KEY;
use super::engine::{ALICE, BOB, CAROL, delegate, post, setup};
use super::serving::people;
use crate::test_support::TestDb;

const PUBLIC: &str = "did:plc:umbraepublicpppppppppppp";
const POST: &str = "tools.umbrae.post";
const AT: &str = "2026-11-14T11:00:00.000Z";

fn public_post() -> String {
    format!("at://{PUBLIC}/app.bsky.feed.post/3kpublic")
}

fn reply(text: &str, root: &str, parent: &str, cid: &Cid) -> Value {
    json!({"$type": POST, "text": text, "createdAt": AT, "reply": {"root": {"uri": root, "cid": cid.to_string()}, "parent": {"uri": parent, "cid": cid.to_string()}}})
}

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
    fn uri(&self, repo: &str, n: u64) -> String {
        self.g.record(repo, POST, &tid(n)).expect("uri").to_string()
    }

    async fn sync(&self) {
        assert_eq!(self.u.sync_one(self.gid, false).await.expect("sync"), Synced::Done);
    }

    async fn full(&self) {
        assert_eq!(self.u.sync_one(self.gid, true).await.expect("sync"), Synced::Done);
    }

    async fn checked(&self, uri: &str) -> String {
        sqlx::query_scalar("SELECT checked FROM private_space_records WHERE uri = $1").bind(uri).fetch_one(&self.u.pool).await.expect("row")
    }

    async fn listed(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT uri, cid FROM private_umbrae_grandfathered ORDER BY uri").fetch_all(&self.u.pool).await.expect("listed")
    }

    async fn top(&self, viewer: &str, parent: &str) -> Vec<String> {
        self.u.get_replies(viewer, parent, 6).await.expect("replies").iter().map(|n| n["post"]["uri"].as_str().expect("uri").to_string()).collect()
    }

    /// The row as Prism held it before v0.11.0: a post, its reply as
    /// written.
    async fn as_held_before(&self, uri: &str, root: &str, parent: &str) {
        sqlx::query("UPDATE private_space_records SET checked = 'post', reply_root = $2, reply_parent = $3, created_at = $4::text::timestamptz WHERE uri = $1")
            .bind(uri)
            .bind(root)
            .bind(parent)
            .bind(AT)
            .execute(&self.u.pool)
            .await
            .expect("as before");
    }
}

/// Alice's group: Bob writes `b1`; Bob, Carol write too.
async fn world(name: &str) -> Option<World> {
    let (db, host, u, g) = setup(name).await?;
    host.group(&g, &umbrae::space::group_policy(None), &[(BOB, true, true), (CAROL, true, true)]);
    let b1c = host.put(&g, BOB, POST, &tid(100), &post("bob one"));
    let (_, gid) = delegate(&host, &u, BOB, &g).await;
    let gid = gid.expect("row");
    u.sync_one(gid, false).await.expect("sync");
    people(&u.pool, &[ALICE, BOB, CAROL, PUBLIC]).await;
    let b1 = g.record(BOB, POST, &tid(100)).expect("uri").to_string();
    Some(World { db, host, u, g, gid, b1, b1c })
}

/// Two replies under a public post held before the rule, a reply in the
/// space and a quote of the public post: the step lists exactly the two,
/// by URI and CID, and runs once.
async fn upgraded(name: &str) -> Option<(World, String, Cid, String, Cid)> {
    let w = world(name).await?;
    let p = public_post();
    let c1 = w.host.put(&w.g, CAROL, POST, &tid(200), &reply("under public", &p, &p, &w.b1c));
    let c2 = w.host.put(&w.g, BOB, POST, &tid(201), &reply("public root", &p, &w.b1, &w.b1c));
    w.host.put(&w.g, ALICE, POST, &tid(202), &reply("in the space", &w.b1, &w.b1, &w.b1c));
    let mut quote = post("quotes it");
    quote["embed"] = json!({"$type": "app.bsky.embed.record", "record": {"uri": p, "cid": w.b1c.to_string()}});
    w.host.put(&w.g, ALICE, POST, &tid(203), &quote);
    w.sync().await;
    let (r200, r201) = (w.uri(CAROL, 200), w.uri(BOB, 201));
    // Synced under v0.11.0's rule, both are refused; held as before.
    assert_eq!((w.checked(&r200).await, w.checked(&r201).await), ("invalid".to_string(), "invalid".to_string()));
    w.as_held_before(&r200, &p, &p).await;
    w.as_held_before(&r201, &p, &w.b1).await;
    Some((w, r200, c1, r201, c2))
}

#[tokio::test]
async fn the_step_lists_exactly_the_refused_posts_once() {
    let Some((w, r200, c1, r201, c2)) = upgraded("umbrae_pr_step").await else { return };
    assert_eq!(w.u.list_public_replies().await.expect("step"), Some(2));
    let mut want = vec![(r200.clone(), c1.to_string()), (r201.clone(), c2.to_string())];
    want.sort();
    assert_eq!(w.listed().await, want);
    let state: Value = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(UPGRADE_KEY).fetch_one(&w.u.pool).await.expect("state");
    assert_eq!(state, json!({"listed": 2}));
    // Once: a second start lists nothing more, even a post now held so.
    let p = public_post();
    let c3 = w.host.put(&w.g, CAROL, POST, &tid(204), &reply("later", &p, &p, &w.b1c));
    w.sync().await;
    w.as_held_before(&w.uri(CAROL, 204), &p, &p).await;
    assert_eq!(w.u.list_public_replies().await.expect("step"), None);
    assert!(!w.listed().await.iter().any(|(_, c)| *c == c3.to_string()));
    assert_eq!(w.listed().await.len(), 2);
    w.db.drop_db().await;
}

/// A listed post is served as before: held as a post through a full sync,
/// under the public post with its root as written.
#[tokio::test]
async fn a_listed_post_is_served_as_before() {
    let Some((w, r200, _, r201, _)) = upgraded("umbrae_pr_served").await else { return };
    w.u.list_public_replies().await.expect("step");
    w.full().await;
    w.sync().await;
    assert_eq!((w.checked(&r200).await, w.checked(&r201).await), ("post".to_string(), "post".to_string()));
    let (root, parent): (Option<String>, Option<String>) = sqlx::query_as("SELECT reply_root, reply_parent FROM private_space_records WHERE uri = $1").bind(&r201).fetch_one(&w.u.pool).await.expect("row");
    assert_eq!((root.as_deref(), parent.as_deref()), (Some(public_post().as_str()), Some(w.b1.as_str())));
    assert_eq!(w.top(ALICE, &public_post()).await, vec![r200.clone()]);
    assert_eq!(w.u.reply_counts(ALICE, &[public_post()]).await.expect("counts").get(&public_post()).copied(), Some(1));
    assert_eq!(w.listed().await.len(), 2);
    w.db.drop_db().await;
}

/// The same URI with a new CID is refused and leaves the list; a delete
/// leaves it too; nothing comes back at a URI once listed.
#[tokio::test]
async fn edits_and_deletes_leave_the_list() {
    let Some((w, r200, _, r201, c2)) = upgraded("umbrae_pr_shrink").await else { return };
    w.u.list_public_replies().await.expect("step");
    let p = public_post();
    w.host.put(&w.g, CAROL, POST, &tid(200), &reply("edited", &p, &p, &w.b1c));
    w.sync().await;
    assert_eq!(w.checked(&r200).await, "invalid");
    assert_eq!(w.listed().await, vec![(r201.clone(), c2.to_string())]);
    assert!(w.top(ALICE, &p).await.is_empty());
    w.host.delete(&w.g, BOB, POST, &tid(201));
    w.sync().await;
    assert!(w.listed().await.is_empty());
    // Written again at the URI once listed: refused.
    w.host.put(&w.g, BOB, POST, &tid(201), &reply("public root", &p, &w.b1, &w.b1c));
    w.sync().await;
    assert_eq!(w.checked(&r201).await, "invalid");
    assert!(w.listed().await.is_empty());
    w.db.drop_db().await;
}

/// After the upgrade a new reply under a public post is refused: never
/// held as a post, never served.
#[tokio::test]
async fn a_new_reply_under_a_public_post_is_refused() {
    let Some(w) = world("umbrae_pr_new").await else { return };
    assert_eq!(w.u.list_public_replies().await.expect("step"), Some(0));
    let p = public_post();
    w.host.put(&w.g, CAROL, POST, &tid(300), &reply("new", &p, &p, &w.b1c));
    w.host.put(&w.g, CAROL, POST, &tid(301), &reply("new root", &p, &w.b1, &w.b1c));
    w.sync().await;
    assert_eq!((w.checked(&w.uri(CAROL, 300)).await, w.checked(&w.uri(CAROL, 301)).await), ("invalid".to_string(), "invalid".to_string()));
    assert!(w.top(ALICE, &p).await.is_empty());
    assert!(w.listed().await.is_empty());
    w.db.drop_db().await;
}

/// Gone with the account: its listed posts leave the list.
#[tokio::test]
async fn the_list_goes_with_the_account() {
    let Some((w, _, _, r201, c2)) = upgraded("umbrae_pr_purge").await else { return };
    w.u.list_public_replies().await.expect("step");
    w.u.purge_account(CAROL).await.expect("purge");
    assert_eq!(w.listed().await, vec![(r201, c2.to_string())]);
    w.db.drop_db().await;
}
