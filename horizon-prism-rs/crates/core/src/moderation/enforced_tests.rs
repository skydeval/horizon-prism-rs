//! The gate over the moderation services' labels: what each value hides,
//! on which subjects, the CID rows, `exp`, the bound services, and the
//! caller refusal's probe.

use super::*;
use crate::test_support::fresh_db;

const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
const A: &str = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "did:plc:bbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "did:plc:cccccccccccccccccccccccc";

/// A service's label row, verified, with `exp` given as SQL.
async fn put(pool: &PgPool, uri: &str, cid: &str, val: &str, neg: bool, exp: &str) {
    sqlx::query(&format!(
        "INSERT INTO external_labels (src, uri, cid, val, neg, cts, exp, verified, seq) VALUES ($1, $2, $3, $4, $5, now(), {exp}, true, 1) \
         ON CONFLICT (src, uri, cid, val) DO UPDATE SET neg = EXCLUDED.neg, exp = EXCLUDED.exp"
    ))
    .bind(SERVICE)
    .bind(uri)
    .bind(cid)
    .bind(val)
    .bind(neg)
    .execute(pool)
    .await
    .expect("label");
}

async fn gate_of(pool: &PgPool, subject: &str) -> Gate {
    gate(pool, subject, RefractView::empty()).await.expect("gate")
}

async fn refused(pool: &PgPool, did: &str) -> bool {
    sqlx::query_scalar(crate::xrpc::auth::CALLER_TAKEN_DOWN_SQL).bind(did).fetch_one(pool).await.expect("probe")
}

#[tokio::test]
async fn service_labels_hide_as_the_operators_do() {
    let Some(db) = fresh_db("moderation_enforced").await else {
        return;
    };
    let p = &db.pool;
    sources::sync(p, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind");
    let post_a = format!("at://{A}/app.bsky.feed.post/1");
    let post_b = format!("at://{B}/app.bsky.feed.post/1");
    let elsewhere = format!("at://{C}/app.bsky.feed.post/notstored");

    // `!takedown` on an account; `!suspend` on an account the same.
    put(p, A, "", "!takedown", false, "NULL").await;
    put(p, B, "", "!suspend", false, "NULL").await;
    for did in [A, B] {
        assert_eq!(gate_of(p, did).await, Gate::Hidden(HiddenReason::Takedown), "{did}");
        assert_eq!(gate_of(p, did).await.profile_error().map(|e| e.0), Some("AccountTakedown"));
        assert!(refused(p, did).await, "{did}");
    }
    assert_eq!(gate_of(p, &post_a).await, Gate::Hidden(HiddenReason::Takedown), "the account's post");
    assert_eq!(gate_of(p, &post_b).await, Gate::Hidden(HiddenReason::Takedown));
    put(p, B, "", "!suspend", true, "NULL").await;
    assert_eq!(gate_of(p, B).await, Gate::Visible, "a negated suspension");
    assert!(!refused(p, B).await);
    // `!suspend` on a record, and `!hide` on an account, do nothing.
    put(p, &post_b, "", "!suspend", false, "NULL").await;
    put(p, B, "", "!hide", false, "NULL").await;
    assert_eq!(gate_of(p, &post_b).await, Gate::Visible);
    assert_eq!(gate_of(p, B).await, Gate::Visible);
    // `!hide` on a public record collapses it.
    put(p, &post_b, "", "!hide", false, "NULL").await;
    assert_eq!(gate_of(p, &post_b).await, Gate::Collapsed);

    // A record label covers its URI whatever its CID, while any CID row of
    // it stands; a record Prism does not store is hidden wherever named.
    put(p, &elsewhere, "bafycida", "!takedown", false, "NULL").await;
    put(p, &elsewhere, "bafycidb", "!takedown", false, "NULL").await;
    assert_eq!(gate_of(p, &elsewhere).await, Gate::Hidden(HiddenReason::Takedown));
    put(p, &elsewhere, "bafycida", "!takedown", true, "NULL").await;
    assert_eq!(gate_of(p, &elsewhere).await, Gate::Hidden(HiddenReason::Takedown), "the other CID row stands");
    put(p, &elsewhere, "bafycidb", "!takedown", true, "NULL").await;
    assert_eq!(gate_of(p, &elsewhere).await, Gate::Visible);

    // `exp` in the past applies nothing; one passing between reads stops
    // hiding then.
    put(p, C, "", "!takedown", false, "now() - interval '1 second'").await;
    assert_eq!(gate_of(p, C).await, Gate::Visible);
    put(p, C, "", "!takedown", false, "now() + interval '1 second'").await;
    assert_eq!(gate_of(p, C).await, Gate::Hidden(HiddenReason::Takedown));
    tokio::time::sleep(std::time::Duration::from_millis(1300)).await;
    assert_eq!(gate_of(p, C).await, Gate::Visible);
    assert!(!refused(p, C).await);

    // An unverified label applies nothing.
    sqlx::query("UPDATE external_labels SET verified = false WHERE uri = $1").bind(A).execute(p).await.expect("unverify");
    assert_eq!(gate_of(p, A).await, Gate::Visible);
    sqlx::query("UPDATE external_labels SET verified = true WHERE uri = $1").bind(A).execute(p).await.expect("verify");

    // A service no longer configured at a start: its labels stop applying,
    // and apply again when it is named again, with nothing re-read.
    sources::sync(p, &[]).await.expect("unbind");
    assert_eq!(gate_of(p, A).await, Gate::Visible);
    assert_eq!(gate_of(p, &post_b).await, Gate::Visible);
    assert!(!refused(p, A).await);
    sources::sync(p, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind again");
    assert_eq!(gate_of(p, A).await, Gate::Hidden(HiddenReason::Takedown));

    // The operator's own labels read through the same view.
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, '!takedown')").bind(C).execute(p).await.expect("label");
    assert_eq!(gate_of(p, C).await, Gate::Hidden(HiddenReason::Takedown));
    assert!(refused(p, C).await);
    db.drop_db().await;
}

/// Look up's reads: the services' labels on an account and its records,
/// with why one does not apply, and who takes the account down.
#[tokio::test]
async fn look_up_reads_the_services_labels() {
    let Some(db) = fresh_db("moderation_look_up").await else {
        return;
    };
    let p = &db.pool;
    sources::sync(p, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind");
    let post_a = format!("at://{A}/app.bsky.feed.post/1");
    put(p, A, "", "!takedown", false, "NULL").await;
    put(p, &post_a, "", "!hide", false, "now() - interval '1 hour'").await;
    put(p, &post_a, "", "porn", false, "NULL").await;
    let labels = sources::labels_on(p, A, 50).await.expect("labels");
    let applies: Vec<(String, String, Result<(), &str>)> = {
        let mut v: Vec<_> = labels.into_iter().map(|l| (l.subject, l.val, l.applies)).collect();
        v.sort();
        v
    };
    assert_eq!(
        applies,
        [
            (post_a.clone(), "!hide".to_string(), Err("expired")),
            (post_a.clone(), "porn".to_string(), Err("not a label Prism enforces")),
            (A.to_string(), "!takedown".to_string(), Ok(())),
        ]
    );
    assert_eq!(sources::takedowns_of(p, A).await.expect("takedowns"), (false, vec![SERVICE.to_string()]));
    let figures = sources::figures(p, &[SERVICE.to_string()]).await.expect("figures");
    assert_eq!(figures[0].1, sources::Figures { in_force: 1, unverified: 0, unverified_day: 0 });
    sources::sync(p, &[]).await.expect("unbind");
    assert_eq!(sources::labels_on(p, A, 50).await.expect("labels").iter().find(|l| l.subject == A).map(|l| l.applies), Some(Err("the service is no longer configured")));
    assert_eq!(sources::takedowns_of(p, A).await.expect("takedowns"), (false, vec![]));
    db.drop_db().await;
}
