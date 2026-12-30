//! Farsight in the private read rule (blocks-check plan, the kryphocron
//! gap). The SQL rule's [`super::schema`] `blocked` sees `blocks` rows and
//! members' own list blocks only, so a non-member who blocks a member
//! through a subscribed list is missed. For every pair the read rule tests
//! a block on with a **non-member** side, the pipeline asks Farsight (its
//! `blocks.check` budget), and a pair that is not shown clear is a block:
//! no answer (no budget, a hold, a 429, a 503, a timeout), a pair in
//! `partialFor`, or a block either way. Fail closed.
//!
//! A list Bluesky's AppView shows gone (taken down or deleted) blocks no
//! one: Farsight's answers come with such lists taken out
//! (`farsight::standing`). Only a gone answer removes a list; one whose
//! standing is not known is still a block.
//!
//! A side's list blocks are lifted while that side follows the other,
//! publicly or by an Umbrae follow (the list follow exemption,
//! [`super::schema::subscriber_follows`]), read on each request after the
//! answer, so the cache never holds a lift. A direct block is never lifted.
//!
//! A pair of two members is never asked: both sides' blocks and list
//! blocks are this AppView's own rows, which the SQL rule reads.
//!
//! The check only adds denials, after the SQL rule: the prefilter and fact
//! 8 stay as they are, and a post they pass that Farsight blocks is denied
//! by the oracle ([`super::oracle::OracleSnapshot::deny_by_farsight`]),
//! so kryphocron's bind refuses it. Without Farsight configured nothing
//! here runs.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use futures::future::join_all;
use sqlx::PgPool;

use crate::farsight::{BlocksCheck, Checked};

/// `private_read_farsight_total{result}`: pairs asked, by what Farsight
/// said: `clear`, `blocked` (a block, or a flagged pair) or `unknown`.
pub(super) const METRIC: &str = "private_read_farsight_total";

/// What one request has learned: who is a member, and each asked pair's
/// verdict, by `(member side, other side)`.
#[derive(Default)]
pub(super) struct Memo {
    members: Mutex<HashMap<String, bool>>,
    clear: Mutex<HashMap<(String, String), bool>>,
}

impl Memo {
    fn members(&self) -> std::sync::MutexGuard<'_, HashMap<String, bool>> {
        self.members.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn clear(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), bool>> {
        self.clear.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The pairs the read rule tests a block on for a read by `reader` of a
/// post by `author` under an audience of `owner`, whose walk visits rows by
/// `steps`: reader–author (rule 4), author–owner and reader–owner (rule 7),
/// and reader–step and step–owner for every step (the walk). Each once, in
/// either order, and never a DID with itself.
#[must_use]
pub(super) fn pairs(reader: &str, author: &str, owner: &str, steps: &[String]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut push = |x: &str, y: &str| {
        if x != y && !out.iter().any(|(a, b)| (a == x && b == y) || (a == y && b == x)) {
            out.push((x.to_string(), y.to_string()));
        }
    };
    push(reader, author);
    push(author, owner);
    push(reader, owner);
    for s in steps {
        push(reader, s);
        push(s, owner);
    }
    out
}

/// Of `pairs`, those Farsight does not show clear, as given. A pair with
/// both sides members is never among them, and never asked.
///
/// # Errors
///
/// Database errors (the membership read).
pub(super) async fn not_clear(pool: &PgPool, checks: &BlocksCheck, memo: &Memo, pairs: &[(String, String)]) -> Result<HashSet<(String, String)>, sqlx::Error> {
    let unseen: Vec<String> = {
        let members = memo.members();
        let mut unseen: Vec<String> = pairs.iter().flat_map(|(x, y)| [x, y]).filter(|d| !members.contains_key(*d)).cloned().collect();
        unseen.sort_unstable();
        unseen.dedup();
        unseen
    };
    if !unseen.is_empty() {
        let found: HashSet<String> = sqlx::query_scalar::<_, String>("SELECT did FROM members WHERE did = ANY($1)")
            .bind(&unseen)
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect();
        let mut members = memo.members();
        for did in unseen {
            let member = found.contains(&did);
            members.insert(did, member);
        }
    }
    // Each pair keyed by its member side (the actor Farsight is asked
    // about), when it has one.
    let mut keyed: Vec<((String, String), (String, String))> = Vec::new();
    let mut ask: HashMap<String, Vec<String>> = HashMap::new();
    {
        let members = memo.members();
        let clear = memo.clear();
        for (x, y) in pairs {
            let (mx, my) = (members.get(x).copied().unwrap_or(false), members.get(y).copied().unwrap_or(false));
            if x == y || (mx && my) {
                continue;
            }
            let key = if !mx && my { (y.clone(), x.clone()) } else { (x.clone(), y.clone()) };
            if !clear.contains_key(&key) {
                let others = ask.entry(key.0.clone()).or_default();
                if !others.contains(&key.1) {
                    others.push(key.1.clone());
                }
            }
            keyed.push(((x.clone(), y.clone()), key));
        }
    }
    let mut answers = join_all(ask.into_iter().map(|(actor, others)| async move {
        let got = checks.check(&actor, &others).await;
        (actor, others, got)
    }))
    .await;
    // The list follow exemption: a side's list blocks are lifted while that
    // side follows the other. Read now, never cached; direct blocks stay.
    let asked: Vec<(String, String)> = answers.iter().flat_map(|(actor, others, _)| others.iter().map(|o| (actor.clone(), o.clone()))).collect();
    let follows = follows_either_way(pool, &asked).await?;
    for (actor, _, got) in &mut answers {
        for (other, checked) in got.iter_mut() {
            if let Checked::Answered(p) = checked
                && let Some((actor_follows, other_follows)) = follows.get(&(actor.clone(), other.clone()))
            {
                if *actor_follows {
                    p.blocking.lists.clear();
                }
                if *other_follows {
                    p.blocked_by.lists.clear();
                }
            }
        }
    }
    {
        let mut clear = memo.clear();
        for (actor, others, got) in answers {
            for other in others {
                let checked = got.get(&other);
                let result = match checked {
                    Some(c) if c.clear() => "clear",
                    Some(Checked::Answered(_)) => "blocked",
                    _ => "unknown",
                };
                metrics::counter!(METRIC, "result" => result).increment(1);
                clear.insert((actor.clone(), other), checked.is_some_and(Checked::clear));
            }
        }
    }
    let clear = memo.clear();
    Ok(keyed.into_iter().filter(|(_, key)| !clear.get(key).copied().unwrap_or(false)).map(|(pair, _)| pair).collect())
}

/// For each pair `(x, y)`, `(x follows y, y follows x)` as the list follow
/// exemption counts a follow (`schema::subscriber_follows`): one statement.
async fn follows_either_way(pool: &PgPool, pairs: &[(String, String)]) -> Result<HashMap<(String, String), (bool, bool)>, sqlx::Error> {
    if pairs.is_empty() {
        return Ok(HashMap::new());
    }
    let (xs, ys): (Vec<String>, Vec<String>) = pairs.iter().cloned().unzip();
    let sql = format!(
        "SELECT u.x, u.y, {}, {} FROM unnest($1::text[], $2::text[]) AS u (x, y)",
        super::schema::subscriber_follows("u.x", "u.y"),
        super::schema::subscriber_follows("u.y", "u.x")
    );
    let rows: Vec<(String, String, bool, bool)> = sqlx::query_as(&sql).bind(&xs).bind(&ys).fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(x, y, xy, yx)| ((x, y), (xy, yx))).collect())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::*;
    use crate::farsight::lookup::testing::{Fake, fake_client};
    use crate::test_support::fresh_db;

    const M: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
    const O: &str = "did:plc:oooooooooooooooooooooooo";
    const N: &str = "did:plc:nnnnnnnnnnnnnnnnnnnnnnnn";
    const S: &str = "did:plc:ssssssssssssssssssssssss";

    fn pair(x: &str, y: &str) -> (String, String) {
        (x.to_string(), y.to_string())
    }

    #[test]
    fn the_pairs_are_the_rules_each_once() {
        assert_eq!(pairs(M, N, O, &[S.to_string(), N.to_string()]), [pair(M, N), pair(N, O), pair(M, O), pair(M, S), pair(S, O)]);
        // The author is the owner: reader–owner is reader–author.
        assert_eq!(pairs(M, O, O, &[]), [pair(M, O)]);
    }

    async fn setup(test: &str) -> Option<(crate::test_support::TestDb, BlocksCheck, Arc<Fake>)> {
        let db = fresh_db(test).await?;
        for did in [M, O] {
            sqlx::query("INSERT INTO members (did, source, ready_at) VALUES ($1, 'admin', now())").bind(did).execute(&db.pool).await.expect("member");
        }
        let (client, fake) = fake_client().await;
        Some((db, BlocksCheck::with_timeout(client, 100.0, 100, Duration::from_millis(300)), fake))
    }

    /// Members' pairs are never asked; a non-member's pair is asked with the
    /// member as the actor, once per request; a block either way, a flagged
    /// pair, and no answer each deny.
    #[tokio::test]
    async fn only_non_member_pairs_are_asked_and_they_fail_closed() {
        let Some((db, checks, fake)) = setup("private_farsight_gate").await else {
            return;
        };
        let memo = Memo::default();
        let all = pairs(M, N, O, &[]);
        assert!(not_clear(&db.pool, &checks, &memo, &all).await.expect("db").is_empty());
        let asked = fake.asked.lock().expect("asked").clone();
        assert_eq!(asked, [vec![N.to_string()], vec![N.to_string()]], "M and O each asked about N alone");
        // The memo answers the same pairs again with no call.
        not_clear(&db.pool, &checks, &memo, &all).await.expect("db");
        assert_eq!(fake.calls.load(Ordering::SeqCst), 2);

        // Q list-blocks M: the reader–author pair is denied.
        let q = "did:plc:qqqqqqqqqqqqqqqqqqqqqqqq";
        fake.pair_blocks.lock().expect("pairs").insert((M.to_string(), q.to_string()));
        let denied = not_clear(&db.pool, &checks, &Memo::default(), &[pair(M, q)]).await.expect("db");
        assert_eq!(denied, [pair(M, q)].into_iter().collect());
        // Flagged, and no answer: denied.
        fake.partial_for.lock().expect("partial").insert(S.to_string());
        assert_eq!(not_clear(&db.pool, &checks, &Memo::default(), &[pair(S, O)]).await.expect("db").len(), 1);
        *fake.status.lock().expect("status") = 503;
        *fake.error_name.lock().expect("name") = "Overloaded";
        let other = "did:plc:pppppppppppppppppppppppp";
        assert_eq!(not_clear(&db.pool, &checks, &Memo::default(), &[pair(O, other)]).await.expect("db").len(), 1);
        // Two members: never asked, whatever Farsight would say.
        let calls = fake.calls.load(Ordering::SeqCst);
        assert!(not_clear(&db.pool, &checks, &Memo::default(), &[pair(M, O)]).await.expect("db").is_empty());
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls);
        db.drop_db().await;
    }

    /// The list follow exemption: a side's list block is lifted while that
    /// side follows the other, publicly or by an Umbrae follow, and not
    /// while only the other follows; an unfollow denies again; a direct
    /// block is never lifted.
    #[tokio::test]
    async fn a_list_block_is_lifted_by_the_subscribers_follow() {
        use crate::farsight::lookup::testing::LIST;
        use crate::test_support::graph;
        let Some((db, checks, fake)) = setup("private_farsight_gate_follows").await else {
            return;
        };
        let denied = async |x: &str| not_clear(&db.pool, &checks, &Memo::default(), &[pair(M, x)]).await.expect("db").len();
        let unfollow = async |author: &str| {
            sqlx::query("DELETE FROM follows WHERE author = (SELECT id FROM dids WHERE did = $1)").bind(author).execute(&db.pool).await.expect("unfollow");
        };
        // Q list-blocks M (Q the subscriber).
        let q = "did:plc:qqqqqqqqqqqqqqqqqqqqqqqq";
        fake.pair_blocks.lock().expect("pairs").insert((M.to_string(), q.to_string()));
        assert_eq!(denied(q).await, 1);
        graph::follow(&db.pool, M, q, "3kfollowmq22").await;
        assert_eq!(denied(q).await, 1, "only M, the listed side, follows");
        graph::follow(&db.pool, q, M, "3kfollowqm22").await;
        assert_eq!(denied(q).await, 0, "Q follows M");
        unfollow(q).await;
        assert_eq!(denied(q).await, 1, "Q unfollowed");
        sqlx::raw_sql(&crate::private_tier::tests::umbrae_follow_sql(q, M)).execute(&db.pool).await.expect("Umbrae follow");
        assert_eq!(denied(q).await, 0, "Q's Umbrae follow");
        sqlx::query("DELETE FROM private_space_records").execute(&db.pool).await.expect("delete");
        assert_eq!(denied(q).await, 1, "Q's Umbrae follow deleted");
        // M list-blocks R (M the subscriber); M follows nobody yet but Q.
        let r = "did:plc:rrrrrrrrrrrrrrrrrrrrrrrr";
        fake.blocked_through.lock().expect("through").insert(r.to_string(), vec![LIST.to_string()]);
        graph::follow(&db.pool, r, M, "3kfollowrm22").await;
        assert_eq!(denied(r).await, 1, "only R, the listed side, follows");
        graph::follow(&db.pool, M, r, "3kfollowmr22").await;
        assert_eq!(denied(r).await, 0, "M follows R");
        // T blocks M directly: never lifted.
        let t = "did:plc:tttttttttttttttttttttttt";
        fake.direct_in.lock().expect("direct").insert(t.to_string());
        graph::follow(&db.pool, M, t, "3kfollowmt22").await;
        graph::follow(&db.pool, t, M, "3kfollowtm22").await;
        assert_eq!(denied(t).await, 1, "a direct block");
        db.drop_db().await;
    }

    /// A list block through a list the AppView shows gone denies nothing;
    /// one whose standing is not known still denies.
    #[tokio::test]
    async fn a_gone_list_does_not_deny_and_an_unknown_one_does() {
        use crate::farsight::lookup::testing::LIST;
        use crate::farsight::standing::testing::fake_appview;
        let Some((db, checks, fake)) = setup("private_farsight_gate_standing").await else {
            return;
        };
        let (appview, lists) = fake_appview().await;
        checks.standing().enable(appview);
        lists.gone.lock().expect("gone").insert(LIST.to_string());
        let q = "did:plc:qqqqqqqqqqqqqqqqqqqqqqqq";
        fake.pair_blocks.lock().expect("pairs").insert((M.to_string(), q.to_string()));
        assert!(not_clear(&db.pool, &checks, &Memo::default(), &[pair(M, q)]).await.expect("db").is_empty());

        let (client, fake) = fake_client().await;
        let unknown = BlocksCheck::with_timeout(client, 100.0, 100, Duration::from_millis(300));
        let (appview, lists) = fake_appview().await;
        unknown.standing().enable(appview);
        *lists.status.lock().expect("status") = 503;
        fake.pair_blocks.lock().expect("pairs").insert((M.to_string(), q.to_string()));
        assert_eq!(not_clear(&db.pool, &unknown, &Memo::default(), &[pair(M, q)]).await.expect("db").len(), 1);
        db.drop_db().await;
    }
}
