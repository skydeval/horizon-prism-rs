//! The scope sweep's test fixture: two members, a scope and a rebuild over a
//! fresh database.

use std::sync::Arc;

use super::*;
use crate::aggregations::ScopeSets;
use crate::config::ScopePolicy;
use crate::test_support::{TestDb, fresh_db};

pub const M: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
pub const M2: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
pub const A: &str = "did:plc:cccccccccccccccccccccccc";
pub const B: &str = "did:plc:dddddddddddddddddddddddd";
pub const C: &str = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
pub const D: &str = "did:plc:ffffffffffffffffffffffff";
pub const E: &str = "did:plc:gggggggggggggggggggggggg";
pub const X: &str = "did:plc:hhhhhhhhhhhhhhhhhhhhhhhh";
pub const Y: &str = "did:plc:iiiiiiiiiiiiiiiiiiiiiiii";
pub const Z: &str = "did:plc:jjjjjjjjjjjjjjjjjjjjjjjj";
pub const N: &str = "did:plc:kkkkkkkkkkkkkkkkkkkkkkkk";

pub struct T {
    pub db: TestDb,
    pub scope: ScopeState,
    pub rebuild: Rebuild,
}

impl T {
    pub fn p(&self) -> &PgPool {
        &self.db.pool
    }

    /// A `scope_dids` row justified a day ago, and the DID in memory.
    pub async fn row(&self, did: &str, reasons: i16) {
        sqlx::query("INSERT INTO scope_dids (did, reasons, justified_at) VALUES ($1, $2, now() - interval '1 day')")
            .bind(did)
            .bind(reasons)
            .execute(self.p())
            .await
            .expect("row");
        self.scope.write_guard().await.scope.insert(did.to_string());
    }

    pub async fn in_table(&self, did: &str) -> bool {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM scope_dids WHERE did = $1)")
            .bind(did)
            .fetch_one(self.p())
            .await
            .expect("row")
    }

    pub async fn reasons(&self, did: &str) -> i16 {
        sqlx::query_scalar("SELECT reasons FROM scope_dids WHERE did = $1").bind(did).fetch_one(self.p()).await.expect("reasons")
    }

    pub async fn in_memory(&self, did: &str) -> bool {
        self.scope.snapshot().await.in_scope(did)
    }

    pub async fn exec(&self, sql: &str) {
        sqlx::query(sql).execute(self.p()).await.expect(sql);
    }

    /// `author` follows `subject`, `minutes_ago` minutes ago.
    pub async fn follow(&self, author: &str, subject: &str, minutes_ago: i64) {
        crate::test_support::graph::Edge::follow(author, subject, &subject[8..16])
            .at(chrono::Utc::now() - chrono::TimeDelta::minutes(minutes_ago))
            .put(self.p())
            .await;
    }

    pub async fn unfollow(&self, author: &str, subject: &str) {
        self.exec(&format!(
            "DELETE FROM follows WHERE author = (SELECT id FROM dids WHERE did = '{author}') \
             AND subject = (SELECT id FROM dids WHERE did = '{subject}')"
        ))
        .await;
    }

    /// `author` liked a post of `subject` `days_ago` days ago.
    pub async fn like(&self, author: &str, subject: &str, days_ago: i64) {
        let post = format!("at://{subject}/app.bsky.feed.post/1");
        crate::test_support::interactions::Interaction::like(author, &subject[8..16], &post)
            .at(chrono::Utc::now() - chrono::TimeDelta::days(days_ago))
            .put(self.p())
            .await;
    }

    /// `author` replied to a post of `parent` `days_ago` days ago.
    pub async fn reply(&self, author: &str, parent: &str, days_ago: i64) {
        // A TID key per parent: its first letters spelled into the key.
        let rkey = format!("3k{}22222", &parent[8..14]);
        let uri = format!("at://{author}/app.bsky.feed.post/{rkey}");
        crate::test_support::records::post_ref(self.p(), &uri, "3kaaaaaaaaaaa", (Some(parent), Some(parent), None), &format!("now() - interval '{days_ago} days'"))
            .await;
    }

    pub async fn subscribe(&self, subscriber: &str, subject: &str) {
        self.exec(&format!(
            "INSERT INTO activity_subscriptions (subscriber_did, subject_did, post, reply) VALUES ('{subscriber}', '{subject}', true, false)"
        ))
        .await;
    }

    pub fn hook_key(&self) -> String {
        format!("{}/sweep", self.db.name())
    }
}

pub async fn setup(name: &str, policy: ScopePolicy, cap: u32, private: Arc<dyn PrivateTier>) -> Option<T> {
    let db = fresh_db(name).await?;
    let mut sets = ScopeSets::default();
    for m in [M, M2] {
        sqlx::query("INSERT INTO members (did, source) VALUES ($1, 'admin')").bind(m).execute(&db.pool).await.expect("member");
        sets.members.insert(m.into());
        sets.scope.insert(m.into());
    }
    let scope = ScopeState::new(sets, policy, cap);
    let rebuild = Rebuild::new(db.pool.clone(), scope.clone(), private, 0);
    Some(T { db, scope, rebuild })
}
