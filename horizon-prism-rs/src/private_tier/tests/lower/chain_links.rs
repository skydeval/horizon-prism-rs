//! A repository's commit chain goes when the account is untracked, which the
//! private tier's owner set decides.

use crate::firehose::writer::fixtures::{chain_of, rev, settle_at};
use crate::firehose::writer::{ChainStep, advance_applied_rev, chain_commit};
use crate::private_tier::owners;
use crate::test_support::fresh_db;

const AUTHOR: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";

/// T-DM1: untracking deletes the links, by the in-scope reset and by the
/// row's deletion.
#[tokio::test]
async fn untracking_deletes_the_chain_and_its_links() {
    let Some(db) = fresh_db("dm1_chain_untracked").await else {
        return;
    };
    let p = &db.pool;
    settle_at(p, AUTHOR, &rev(99)).await;
    // A chain at 100, and three links past it (every odd rev is missing).
    let mut tx = p.begin().await.expect("tx");
    for n in [102, 104, 106] {
        advance_applied_rev(&mut tx, AUTHOR, &rev(n), true).await.expect("advance");
        assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(n), &rev(n - 1)).await.expect("chain"), ChainStep::Linked);
    }
    assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(100), &rev(99)).await.expect("chain"), ChainStep::Chained);
    tx.commit().await.expect("commit");
    assert_eq!(chain_of(p, AUTHOR).await, (Some(rev(100)), Some(rev(106)), vec![rev(102), rev(104), rev(106)]));

    // Untracking a DID still in scope keeps its row, without its chain.
    sqlx::query("INSERT INTO scope_dids (did, reasons) VALUES ($1, 2)").bind(AUTHOR).execute(p).await.expect("scope");
    // In a transaction, as every caller holds one (the owner lock).
    let mut tx = p.begin().await.expect("tx");
    owners::reevaluate(&mut tx, AUTHOR).await.expect("reevaluate");
    tx.commit().await.expect("commit");
    assert_eq!(chain_of(p, AUTHOR).await, (None, None, vec![]));
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_state WHERE did = $1").bind(AUTHOR).fetch_one(p).await.expect("row");
    assert_eq!(rows, 1);
    // Out of scope: the row goes, and its links with it.
    sqlx::query("DELETE FROM scope_dids").execute(p).await.expect("scope");
    let mut tx = p.begin().await.expect("tx");
    advance_applied_rev(&mut tx, AUTHOR, &rev(200), true).await.expect("advance");
    assert_eq!(chain_commit(&mut tx, AUTHOR, &rev(200), &rev(199)).await.expect("chain"), ChainStep::Linked);
    tx.commit().await.expect("commit");
    assert_eq!(chain_of(p, AUTHOR).await.2, vec![rev(200)]);
    // In a transaction, as every caller holds one (the owner lock).
    let mut tx = p.begin().await.expect("tx");
    owners::reevaluate(&mut tx, AUTHOR).await.expect("reevaluate");
    tx.commit().await.expect("commit");
    let links: i64 = sqlx::query_scalar("SELECT count(*) FROM sync_chain_links").fetch_one(p).await.expect("links");
    assert_eq!(links, 0);
    db.drop_db().await;
}
