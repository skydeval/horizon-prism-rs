//! `app.bsky.graph.getRelationships` (design-v3 §5.3): the public
//! relationships between one actor and up to 30 others.
//!
//! - **A ready member's** follows and blocks are held in full, in both
//!   directions, so local rows answer. `blockingByList` is the actor's
//!   `listblock` record whose list names the other account. It is computed
//!   only for a moderation list whose owner is a ready member (a list this
//!   AppView serves from its own rows), or any moderation list once full
//!   indexing holds every block and list, from the public `list_blocks`
//!   and `list_items` rows. It never reads the subscription tables, so it cannot
//!   depend on anyone's private list mutes.
//! - **Any other actor** is asked of an upstream AppView. When none
//!   answers, local rows answer what they can and
//!   `relationships_partial_total` counts it.
//!
//! **Rows read.** A local `blocks` row is used only when its author is in
//! scope or its subject is a member. A block stored only because its author
//! holds private posts is never read here: showing it would reveal that.
//!
//! `blockedByList` (another account's list block naming the actor) is read
//! from Farsight for a ready member (§5.14.8). It carries the list's URI.
//! `blockedByLists` names every such list (an array, left out when empty).
//!
//! **The list follow exemption.** A list block never applies while its
//! subscriber publicly follows the other account. Such lists are left out
//! of `blockingByList` / `blockedByList` and named instead, by list URI, in
//! `blockingByListExcepted` / `blockedByListExcepted` (arrays, left out
//! when empty). Only a public follow counts here: this endpoint answers
//! anyone, so it never reveals an Umbrae follow.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

use super::lists::PURPOSE_MOD;
use super::{Hydrator, ViewError, ViewResult};
use crate::xrpc::pools::Requester;

/// `others` holds at most this many entries.
pub const MAX_OTHERS: usize = 30;
/// `relationships_partial_total`: answers built from local rows because no
/// upstream answered.
pub const METRIC_PARTIAL: &str = "relationships_partial_total";

type Pairs = HashMap<String, String>;
/// List URIs whose block a public follow cancels, by the other party's DID.
type Excepted = HashMap<String, Vec<String>>;

impl Hydrator {
    /// Record URIs by the other party's DID: rows of `table` from `actor`
    /// to any of `others` (`outbound`), or from any of `others` to `actor`.
    async fn edges(&self, table: &str, actor: &str, others: &[String], outbound: bool) -> Result<Vec<(String, String, String)>, sqlx::Error> {
        let (from, to) = if outbound { ("a.did = $1", "s.did = ANY($2)") } else { ("s.did = $1", "a.did = ANY($2)") };
        let coll = if table == "follows" { 4 } else { 5 };
        sqlx::query_as(&format!(
            "SELECT a.did, s.did, at_uri(t.author, {coll}::smallint, t.rkey) FROM {table} t \
             JOIN dids a ON a.id = t.author JOIN dids s ON s.id = t.subject \
             WHERE {from} AND {to} ORDER BY t.created_at, t.author, t.rkey"
        ))
        .bind(actor)
        .bind(others)
        .fetch_all(self.pool())
        .await
    }

    /// `app.bsky.graph.getRelationships`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn get_relationships(&self, req: &Requester, actor: &str, others: &[String]) -> ViewResult<Value> {
        if others.len() > MAX_OTHERS {
            return Ok(Err(ViewError::new("InvalidRequest", "Error: others must not have more than 30 elements")));
        }
        let Some(actor) = self.resolve_actor(req, actor).await? else {
            return Ok(Err(ViewError::new("ActorNotFound", "Actor not found")));
        };
        // Each entry of `others`, as given, with the DID it resolves to.
        let mut resolved: Vec<(String, Option<String>)> = Vec::with_capacity(others.len());
        for other in others {
            resolved.push((other.clone(), self.resolve_actor(req, other).await?));
        }
        let dids: Vec<String> = resolved.iter().filter_map(|(_, d)| d.clone()).filter(|d| *d != actor).collect();

        let member = self.is_ready_member(&actor).await?;
        if !member
            && let Some(found) = self.upstream().relationships(req, &actor, &dids).await
        {
            return Ok(Ok(Self::emit(found)));
        }
        if !member {
            metrics::counter!(METRIC_PARTIAL).increment(1);
        }

        let mut following = Pairs::new();
        let mut followed_by = Pairs::new();
        for (_, subject, uri) in self.edges("follows", &actor, &dids, true).await? {
            following.entry(subject).or_insert(uri);
        }
        for (author, _, uri) in self.edges("follows", &actor, &dids, false).await? {
            followed_by.entry(author).or_insert(uri);
        }
        let mut blocking = Pairs::new();
        let mut blocked_by = Pairs::new();
        {
            let scope = self.scope().read_guard().await;
            // Rule M (member-blocks-only design §4.1): a block is read only
            // with a member side, which keeps rows stored before it out.
            let readable = |author: &str, subject: &str| scope.is_member(author) || scope.is_member(subject);
            for (author, subject, uri) in self.edges("blocks", &actor, &dids, true).await? {
                if readable(&author, &subject) {
                    blocking.entry(subject).or_insert(uri);
                }
            }
            for (author, subject, uri) in self.edges("blocks", &actor, &dids, false).await? {
                if readable(&author, &subject) {
                    blocked_by.entry(author).or_insert(uri);
                }
            }
        }
        // Once full indexing holds every block and list (the interaction
        // rule), every stored moderation list is complete.
        let local_lists = member && self.interactions().await.list_blocks();
        // The actor's list blocks, for moderation lists served locally: a
        // ready member's, or any once every list is held.
        let owner = if local_lists { "" } else { "JOIN dids ld ON ld.id = l.author JOIN members m ON m.did = ld.did AND m.ready_at IS NOT NULL" };
        let by_list: Pairs = if member {
            sqlx::query_as::<_, (String, String)>(&format!(
                "SELECT DISTINCT ON (i.subject) sd.did, at_uri(b.author, {}::smallint, b.rkey) \
                 FROM list_blocks b \
                 JOIN lists l ON b.subj_coll = {} AND l.author = b.subj_author AND l.rkey = b.subj_rkey AND l.purpose = $3 \
                 {owner} \
                 JOIN list_items i ON i.author = l.author AND i.list_rkey = l.rkey \
                 JOIN dids sd ON sd.id = i.subject \
                 WHERE b.author = (SELECT id FROM dids WHERE did = $1) \
                   AND i.subject IN (SELECT id FROM dids WHERE did = ANY($2)) \
                   AND NOT {follows} \
                 ORDER BY i.subject, b.created_at, b.rkey",
                crate::db::ids::COLL_LISTBLOCK,
                crate::db::ids::COLL_LIST,
                follows = crate::private_contract::sql::follow_edge("$1", "sd.did"),
            ))
            .bind(&actor)
            .bind(&dids)
            .bind(PURPOSE_MOD)
            .fetch_all(self.pool())
            .await?
            .into_iter()
            .collect()
        } else {
            Pairs::new()
        };
        // The same lists of the actor's whose block its public follow of
        // the other account cancels, by list URI.
        let blocking_excepted: Excepted = if member {
            sqlx::query_as::<_, (String, Vec<String>)>(&format!(
                "SELECT sd.did, array_agg(DISTINCT at_uri(l.author, {list}::smallint, l.rkey)) \
                 FROM list_blocks b \
                 JOIN lists l ON b.subj_coll = {list} AND l.author = b.subj_author AND l.rkey = b.subj_rkey AND l.purpose = $3 \
                 {owner} \
                 JOIN list_items i ON i.author = l.author AND i.list_rkey = l.rkey \
                 JOIN dids sd ON sd.id = i.subject \
                 WHERE b.author = (SELECT id FROM dids WHERE did = $1) \
                   AND i.subject IN (SELECT id FROM dids WHERE did = ANY($2)) \
                   AND {follows} \
                 GROUP BY sd.did",
                list = crate::db::ids::COLL_LIST,
                follows = crate::private_contract::sql::follow_edge("$1", "sd.did"),
            ))
            .bind(&actor)
            .bind(&dids)
            .bind(PURPOSE_MOD)
            .fetch_all(self.pool())
            .await?
            .into_iter()
            .collect()
        } else {
            Excepted::new()
        };

        // Inbound list blocks, for a ready member, from Farsight on the
        // caller's share: the list's URI, as the reference returns. With no
        // answer the field is left out and the response still goes out.
        // Once full indexing holds every block and list (the interaction
        // rule), from stored rows. Beside them, the lists whose block the
        // other account's public follow of the actor cancels: Farsight's
        // `exceptedLists` and those Prism's own follows lift.
        // `blockedByLists` names every list that applies; `blockedByList`
        // the first, as the reference does.
        let (blocked_by_list, blocked_lists, blocked_excepted): (Pairs, Excepted, Excepted) = match self.farsight().filter(|_| member) {
            _ if local_lists => (
                self.local_inbound_list_blocks_public(&actor, &dids).await?,
                self.local_inbound_lists_public(&actor, &dids).await?,
                self.local_inbound_excepted_public(&actor, &dids).await?,
            ),
            Some(farsight) => {
                let (pairs, complete) = farsight.request(req).relationship_pairs(&actor, &dids, self.cache()).await;
                if !complete {
                    metrics::counter!(METRIC_PARTIAL).increment(1);
                }
                let mut lists: Pairs = pairs.iter().filter_map(|(d, a)| Some((d.clone(), a.inbound.list.clone()?))).collect();
                let mut all: Excepted = pairs
                    .iter()
                    .map(|(d, a)| (d.clone(), a.inbound.block_lists().into_iter().filter(|l| l != crate::farsight::memory::PLACEHOLDER_LIST).collect::<Vec<_>>()))
                    .filter(|(_, l)| !l.is_empty())
                    .collect();
                let mut excepted: Excepted = pairs.into_iter().filter(|(_, a)| !a.inbound.excepted.is_empty()).map(|(d, a)| (d, a.inbound.excepted)).collect();
                // One follow lifts every list of that account's: it is the
                // subscriber of each.
                let lifted = super::interactions::lift_followed_inbound(self.pool(), &actor, &mut lists, super::interactions::Follows::Public).await;
                for (did, list) in lifted {
                    let entry = excepted.entry(did.clone()).or_default();
                    for list in all.remove(&did).unwrap_or_else(|| vec![list]) {
                        if !entry.contains(&list) {
                            entry.push(list);
                        }
                    }
                }
                (lists, all, excepted)
            }
            None => (Pairs::new(), Excepted::new(), Excepted::new()),
        };

        let relationships: Vec<Value> = resolved
            .iter()
            .map(|(given, did)| {
                let Some(did) = did else {
                    return json!({"$type": "app.bsky.graph.defs#notFoundActor", "actor": given, "notFound": true});
                };
                let mut r = Map::new();
                r.insert("$type".into(), json!("app.bsky.graph.defs#relationship"));
                r.insert("did".into(), json!(did));
                for (key, pairs) in [
                    ("following", &following),
                    ("followedBy", &followed_by),
                    ("blocking", &blocking),
                    ("blockedBy", &blocked_by),
                    ("blockingByList", &by_list),
                    ("blockedByList", &blocked_by_list),
                ] {
                    if let Some(uri) = pairs.get(did) {
                        r.insert(key.into(), json!(uri));
                    }
                }
                for (key, lists) in [("blockedByLists", &blocked_lists), ("blockingByListExcepted", &blocking_excepted), ("blockedByListExcepted", &blocked_excepted)] {
                    if let Some(lists) = lists.get(did).filter(|l| !l.is_empty()) {
                        let mut lists = lists.clone();
                        lists.sort();
                        r.insert(key.into(), json!(lists));
                    }
                }
                Value::Object(r)
            })
            .collect();
        Ok(Ok(Self::emit(json!({"actor": actor, "relationships": relationships}))))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::aggregations::ScopeSets;
    use crate::hydration::lists::PURPOSE_CURATE;
    use crate::hydration::testing::{FixedUpstream, actor, exec, hydrator, hydrator_with};
    use crate::test_support::fresh_db;

    const ALICE: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
    const BOB: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
    const CAROL: &str = "did:plc:cccccccccccccccccccccccc";
    const DAVE: &str = "did:plc:dddddddddddddddddddddddd";
    const OWNER: &str = "did:plc:oooooooooooooooooooooooo";

    async fn edge(p: &sqlx::PgPool, table: &str, author: &str, subject: &str, rkey: &str) -> String {
        let collection = if table == "follows" { "follow" } else { "block" };
        let uri = format!("at://{author}/app.bsky.graph.{collection}/{rkey}");
        if table == "follows" {
            crate::test_support::graph::follow(p, author, subject, rkey).await;
        } else {
            crate::test_support::graph::block(p, author, subject, rkey).await;
        }
        uri
    }

    async fn list_with(p: &sqlx::PgPool, owner: &str, rkey: &str, purpose: &str, subject: &str) -> String {
        let uri = crate::test_support::records::list(p, owner, rkey, "L", purpose).await;
        crate::test_support::records::list_item(p, owner, rkey, &uri, subject).await;
        uri
    }

    async fn list_block(p: &sqlx::PgPool, author: &str, rkey: &str, list: &str) -> String {
        crate::test_support::records::list_block(p, author, rkey, list).await
    }

    /// B-55: a ready member's relationships come from local rows.
    #[tokio::test]
    async fn a_ready_members_relationships_are_local() {
        let Some(db) = fresh_db("hydration_relationships").await else {
            return;
        };
        let p = &db.pool;
        for (d, h) in [(ALICE, "alice.test"), (BOB, "bob.test"), (CAROL, "carol.test"), (DAVE, "dave.test")] {
            actor(p, d, h, h).await;
        }
        exec(p, &format!("INSERT INTO members (did, source, ready_at) VALUES ('{ALICE}', 'admin', now()), ('{OWNER}', 'admin', now())")).await;
        let follows = edge(p, "follows", ALICE, BOB, "f1").await;
        let followed = edge(p, "follows", BOB, ALICE, "f2").await;
        let blocks = edge(p, "blocks", ALICE, CAROL, "b1").await;
        let blocked = edge(p, "blocks", DAVE, ALICE, "b2").await;
        // A moderation list of a ready member names Bob; a curate list of
        // the same owner names Carol; a moderation list of a non-member
        // names Dave. Alice list-blocks all three.
        let mods = list_with(p, OWNER, "3kmods2222222", PURPOSE_MOD, BOB).await;
        let curated = list_with(p, OWNER, "3kcur22222222", PURPOSE_CURATE, CAROL).await;
        let foreign = list_with(p, BOB, "3ktheirs22222", PURPOSE_MOD, DAVE).await;
        let by_list = list_block(p, ALICE, "3kblock22222a", &mods).await;
        list_block(p, ALICE, "3kblock22222b", &curated).await;
        list_block(p, ALICE, "3kblock22222c", &foreign).await;
        let mut sets = ScopeSets::default();
        sets.members.insert(ALICE.into());
        for d in [ALICE, BOB, CAROL, DAVE] {
            sets.scope.insert(d.into());
        }
        let h = hydrator(p, sets);
        let req = Requester::test();

        let others = vec!["bob.test".to_string(), CAROL.to_string(), DAVE.to_string(), "nobody.invalid".to_string()];
        let v = h.get_relationships(&req, ALICE, &others).await.expect("db").expect("view");
        let v = v.inner();
        assert_eq!(v["actor"], ALICE);
        let r = v["relationships"].as_array().expect("relationships");
        // Alice follows Bob, so her list block of him is lifted (the list
        // follow exemption) and named as excepted, by list URI.
        assert_eq!(r[0], json!({"$type": "app.bsky.graph.defs#relationship", "did": BOB, "following": follows, "followedBy": followed, "blockingByListExcepted": [mods]}));
        // A curate list does not block, and a list this AppView does not
        // serve locally is left out.
        assert_eq!(r[1], json!({"$type": "app.bsky.graph.defs#relationship", "did": CAROL, "blocking": blocks}));
        assert_eq!(r[2], json!({"$type": "app.bsky.graph.defs#relationship", "did": DAVE, "blockedBy": blocked}));
        assert_eq!(r[3], json!({"$type": "app.bsky.graph.defs#notFoundActor", "actor": "nobody.invalid", "notFound": true}));
        // Unfollowed, the list block applies again at once.
        exec(p, &format!("DELETE FROM follows WHERE author = (SELECT id FROM dids WHERE did = '{ALICE}')")).await;
        crate::counts::before_read(p).await;
        let v = h.get_relationships(&req, ALICE, &[BOB.to_string()]).await.expect("db").expect("view");
        assert_eq!(v.inner()["relationships"][0]["blockingByList"], json!(by_list));
        assert!(v.inner()["relationships"][0].get("blockingByListExcepted").is_none());

        let e = h.get_relationships(&req, "nobody.invalid", &[]).await.expect("db").expect_err("no actor");
        assert_eq!(e.error, "ActorNotFound");
        let many: Vec<String> = (0..31).map(|_| BOB.to_string()).collect();
        assert!(h.get_relationships(&req, ALICE, &many).await.expect("db").is_err());
        db.drop_db().await;
    }

    /// B-55, B-53, T-MB6 (member-blocks-only design §4.1): any other actor
    /// is asked upstream; with no answer, local rows answer, and only blocks
    /// with a member side are read.
    #[tokio::test]
    async fn other_actors_are_asked_upstream_then_answered_in_part() {
        let Some(db) = fresh_db("hydration_relationships_partial").await else {
            return;
        };
        let p = &db.pool;
        actor(p, BOB, "bob.test", "Bob").await;
        // Carol is in scope, not a member, and blocks Bob (a row left by the
        // old rule 1); Dave is out of scope and blocks Bob too. Bob blocks
        // Alice, a member, and Alice blocks Bob.
        edge(p, "blocks", CAROL, BOB, "b1").await;
        edge(p, "blocks", DAVE, BOB, "b2").await;
        let blocking = edge(p, "blocks", BOB, ALICE, "b3").await;
        let blocked = edge(p, "blocks", ALICE, BOB, "b4").await;
        let mut sets = ScopeSets::default();
        sets.scope.insert(BOB.into());
        sets.scope.insert(CAROL.into());
        sets.scope.insert(ALICE.into());
        sets.members.insert(ALICE.into());
        let others = vec![CAROL.to_string(), DAVE.to_string(), ALICE.to_string()];
        let req = Requester::test();

        let partial = hydrator(p, sets.clone());
        let v = partial.get_relationships(&req, BOB, &others).await.expect("db").expect("view");
        let r = v.inner()["relationships"].as_array().expect("relationships").clone();
        assert_eq!(r[0], json!({"$type": "app.bsky.graph.defs#relationship", "did": CAROL}));
        assert_eq!(r[1], json!({"$type": "app.bsky.graph.defs#relationship", "did": DAVE}));
        assert_eq!(
            r[2],
            json!({"$type": "app.bsky.graph.defs#relationship", "did": ALICE, "blocking": blocking, "blockedBy": blocked})
        );

        let mut up = FixedUpstream::default();
        let answer = json!({"actor": BOB, "relationships": [{"$type": "app.bsky.graph.defs#relationship", "did": CAROL, "followedBy": "at://x/app.bsky.graph.follow/1"}]});
        up.relationships.insert(BOB.to_string(), answer.clone());
        let asked = hydrator_with(p, sets, Arc::new(up));
        let v = asked.get_relationships(&req, BOB, &others).await.expect("db").expect("view");
        assert_eq!(v.inner(), &answer);
        db.drop_db().await;
    }
}
