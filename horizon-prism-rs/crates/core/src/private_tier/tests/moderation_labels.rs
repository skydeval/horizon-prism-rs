//! Moderation services' labels in the private tier: the gate's SQL forms
//! (stage 1, a walked step, the quoted record, the author's own row), the
//! notifications' list, count and push, the public unread count, the
//! caller refusal at each private gate, and the label view's plans inside
//! the walk.

use super::*;
use crate::moderation::sources;
use crate::test_support::noted::Noted;

const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";

/// A moderation service's verified label on `subject`, the service bound in
/// the role that takes the subject: kryphocron for a kryphocron record,
/// public otherwise.
async fn service_label(pool: &PgPool, subject: &str, val: &str) {
    use crate::moderation::subscriber::{Role, kryphocron_subject};
    let role = if kryphocron_subject(subject) { Role::Kryphocron } else { Role::Public };
    service_label_as(pool, subject, val, role).await;
}

/// [`service_label`], the service bound as `role`.
async fn service_label_as(pool: &PgPool, subject: &str, val: &str, role: crate::moderation::subscriber::Role) {
    sources::sync(pool, &[(SERVICE.to_string(), role)]).await.expect("bind");
    sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, $3, false, now(), true, 1) ON CONFLICT DO NOTHING")
        .bind(SERVICE)
        .bind(subject)
        .bind(val)
        .execute(pool)
        .await
        .expect("label");
}

async fn operator_label(pool: &PgPool, subject: &str, val: &str) {
    exec(pool, &format!("INSERT INTO labels (subject, val) VALUES ('{subject}', '{val}')")).await;
}

async fn clear_labels(pool: &PgPool) {
    exec(pool, "DELETE FROM external_labels").await;
    exec(pool, "DELETE FROM labels").await;
}

/// A service's `!hide` or `!takedown` hides a private post from stage 1,
/// the walk (a reply under a hidden step), the quote embed and its author's
/// own reads, as the operator's does; `!suspend` on the author takes it
/// down; `!hide` on an account does nothing. In every public-indexing mode.
#[tokio::test]
async fn service_labels_hide_on_every_private_path_on() {
    service_labels_hide_in("moderation-labels-paths-on", PublicMode::On, Layout::SamePds).await;
}

#[tokio::test]
async fn service_labels_hide_on_every_private_path_off() {
    service_labels_hide_in("moderation-labels-paths-off", PublicMode::Off, Layout::OffPds).await;
}

async fn service_labels_hide_in(test: &str, public: PublicMode, layout: Layout) {
    let Some(mut w) = Walk::new_in(test, public, layout, Some("followers"), &[], &[], Arc::new(NoHeads)).await else {
        return;
    };
    let t = w.root.clone();
    let rb = w.reply(BOB, "3kmlbob22222", &t).await;
    let under = w.reply(CAROL, "3kmlunder222", &rb).await;
    let quote = w.f.post_with(CAROL, "3kmlquote222", &w.aud.clone(), quote_of(&rb)).await;
    w.f.ready_all().await;
    let pool = w.f.pool.clone();
    let embedded = |w: &Walk| {
        let base = w.base.clone();
        let quote = quote.clone();
        async move {
            let (_, q) = posts_of(&base, CAROL, &[&quote]).await;
            q.first().is_some_and(|q| q["embed"]["record"]["$type"] == "app.bsky.embed.record#viewRecord")
        }
    };
    w.expect("no label", DAVE, &rb, true).await;
    w.expect("no label, below", DAVE, &under, true).await;
    let shown = embedded(&w).await;
    w.check(shown, "no label: the quote embeds Bob's reply".into());
    for (subject, val) in [(rb.as_str(), "!hide"), (rb.as_str(), "!takedown"), (BOB, "!takedown"), (BOB, "!suspend")] {
        service_label(&pool, subject, val).await;
        let case = format!("service {val} on {subject}");
        w.expect(&case, DAVE, &rb, false).await;
        w.expect(&format!("{case}, below it"), DAVE, &under, false).await;
        let shown = embedded(&w).await;
        w.check(!shown, format!("{case}: the quote does not embed it"));
        if subject == BOB {
            w.expect_refused(&case, BOB, &rb).await;
        } else {
            w.expect_hidden_from_self(&case, BOB, &rb).await;
        }
        clear_labels(&pool).await;
    }
    service_label(&pool, BOB, "!hide").await;
    w.expect("service !hide on an account", DAVE, &rb, true).await;
    clear_labels(&pool).await;
    // Bound to the list that does not take the subject, a service hides
    // nothing: a public service on a kryphocron post, a kryphocron service
    // on its author.
    service_label_as(&pool, &rb, "!takedown", crate::moderation::subscriber::Role::Public).await;
    w.expect("a public service on a kryphocron post", DAVE, &rb, true).await;
    clear_labels(&pool).await;
    service_label_as(&pool, BOB, "!takedown", crate::moderation::subscriber::Role::Kryphocron).await;
    w.expect("a kryphocron service on an account", DAVE, &rb, true).await;
    clear_labels(&pool).await;
    // A service that is no longer bound hides nothing.
    service_label(&pool, &rb, "!takedown").await;
    sources::sync(&pool, &[]).await.expect("unbind");
    w.expect("an unbound service", DAVE, &rb, true).await;
    clear_labels(&pool).await;
    w.finish().await;
}

/// The private listing, unread count and push agree on a public reply to a
/// member's private post once its author, or the reply itself, is taken
/// down, by a service or by the operator: not listed, not counted, not
/// pushed. A row from a public post that no longer holds its record is
/// neither. A like by another account stays.
#[tokio::test]
async fn taken_down_notifications_are_not_listed_counted_or_pushed() {
    let test = "moderation-labels-notifications";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let aud = f.audience(ALICE, "3kaudience22", Some("list"), &[BOB, CAROL, DAVE]).await;
    let t = f.private_post(ALICE, "3ktpost22222", &aud, None).await;
    let at = "2026-10-01T10:00:00Z";
    f.ingest(BOB, PUBLIC_POST, "3kpubreply22", public_reply(&t, at, None)).await;
    f.ingest(CAROL, LIKE, "3klikecarol2", subject_record(LIKE, &t, at)).await;
    f.ready_all().await;
    let reply = format!("at://{BOB}/{PUBLIC_POST}/3kpubreply22");
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let reply_id: i64 = sqlx::query_scalar("SELECT id FROM private_notifications WHERE record_uri = $1").bind(&reply).fetch_one(&f.pool).await.expect("row");
    let reasons = |page: &Value| -> Vec<String> {
        let mut r: Vec<String> = page["notifications"].as_array().expect("list").iter().filter_map(|n| n["reason"].as_str().map(str::to_string)).collect();
        r.sort();
        r
    };
    let (page, _) = notifications_of(&base, ALICE, "").await;
    assert_eq!(reasons(&page), ["like", "reply"]);
    let (_, count, _) = json_of(&base, GET_UNREAD_COUNT, "", ALICE).await;
    assert_eq!(count["count"], 2);
    assert_eq!(schema::push_recipients(&f.pool, &[reply_id]).await.expect("push"), [ALICE]);

    for (case, label) in [("service, author", 0), ("service, record", 1), ("service suspension, author", 2), ("operator, author", 3), ("operator, record", 4)] {
        match label {
            0 => service_label(&f.pool, BOB, "!takedown").await,
            1 => service_label(&f.pool, &reply, "!takedown").await,
            2 => service_label(&f.pool, BOB, "!suspend").await,
            3 => operator_label(&f.pool, BOB, "!takedown").await,
            _ => operator_label(&f.pool, &reply, "!takedown").await,
        }
        let (page, _) = notifications_of(&base, ALICE, "").await;
        assert_eq!(reasons(&page), ["like"], "{case}");
        let (_, count, _) = json_of(&base, GET_UNREAD_COUNT, "", ALICE).await;
        assert_eq!(count["count"], 1, "{case}");
        assert!(schema::push_recipients(&f.pool, &[reply_id]).await.expect("push").is_empty(), "{case}");
        clear_labels(&f.pool).await;
    }
    // A row whose public record is gone.
    exec(&f.pool, &format!("UPDATE private_notifications SET public_record = NULL WHERE id = {reply_id}")).await;
    let (page, _) = notifications_of(&base, ALICE, "").await;
    assert_eq!(reasons(&page), ["like"]);
    let (_, count, _) = json_of(&base, GET_UNREAD_COUNT, "", ALICE).await;
    assert_eq!(count["count"], 1);
    assert!(schema::push_recipients(&f.pool, &[reply_id]).await.expect("push").is_empty());
    db.drop_db().await;
}

/// The public unread count leaves out a taken-down account's notifications,
/// as the list does, for a service's takedown and the operator's.
#[tokio::test]
async fn the_public_unread_count_leaves_out_taken_down_accounts() {
    let test = "moderation-labels-public-unread";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    let at = "2026-10-01T10:00:00Z";
    let carols = format!("at://{CAROL}/{PUBLIC_POST}/3kcarolpub22");
    f.ingest(CAROL, PUBLIC_POST, "3kcarolpub22", json!({"$type": PUBLIC_POST, "text": "hello", "createdAt": at})).await;
    f.ingest(BOB, PUBLIC_POST, "3kpubreply22", public_reply(&carols, at, Some(CAROL))).await;
    f.ready_all().await;
    let before = public_unread(&f, CAROL).await;
    assert!(before >= 1, "Bob's reply notifies Carol");
    for label in [0, 1] {
        if label == 0 {
            service_label(&f.pool, BOB, "!takedown").await;
        } else {
            operator_label(&f.pool, BOB, "!takedown").await;
        }
        assert_eq!(public_unread(&f, CAROL).await, 0, "label {label}");
        let listed = public_notifications(&f, CAROL).await;
        assert!(listed.iter().all(|n| n["author"]["did"] != BOB), "label {label}: not listed either: {listed:?}");
        clear_labels(&f.pool).await;
        assert_eq!(public_unread(&f, CAROL).await, before);
    }
    db.drop_db().await;
}

/// A caller its account's takedown names (a service's `!takedown` or
/// `!suspend`, or the operator's) is refused at each private gate, with one
/// probe statement per request; after the negation it is served.
#[tokio::test]
async fn a_taken_down_caller_is_refused_at_each_private_gate() {
    let test = "moderation-labels-callers";
    let Some(db) = fresh_db(test).await else {
        return;
    };
    let f = fixture(&db.pool, test).await;
    f.audience(BOB, "3kaudbob2222", Some("list"), &[ALICE]).await;
    f.ready_all().await;
    let base = serve_live(f.state_floored(Some(Duration::from_secs(1)), Duration::ZERO)).await;
    let gates = [LIST_NOTIFICATIONS, crate::private_tier::handlers::LIST_AUDIENCES, crate::private_tier::handlers::GET_APPEARANCE];
    let answer = |method: &'static str| {
        let base = base.clone();
        async move {
            let (status, body, _) = get(&base, method, "", BOB, key_of(BOB)).await;
            let v: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
            (status, v["error"].as_str().map(str::to_string))
        }
    };
    for method in gates {
        assert_ne!(answer(method).await.1.as_deref(), Some("AccountTakedown"), "{method}");
    }
    for label in 0..3 {
        match label {
            0 => service_label(&f.pool, BOB, "!takedown").await,
            1 => service_label(&f.pool, BOB, "!suspend").await,
            _ => operator_label(&f.pool, BOB, "!takedown").await,
        }
        for method in gates {
            let noted = Noted::start();
            assert_eq!(answer(method).await, (400, Some("AccountTakedown".to_string())), "label {label}: {method}");
            assert_eq!(noted.take().iter().filter(|n| **n == "caller_takedown_probe").count(), 1, "label {label}: {method}");
        }
        clear_labels(&f.pool).await;
        for method in gates {
            assert_ne!(answer(method).await.1.as_deref(), Some("AccountTakedown"), "after the negation: {method}");
        }
    }
    // Another account is served throughout.
    service_label(&f.pool, BOB, "!takedown").await;
    let (status, _, _) = get(&base, LIST_NOTIFICATIONS, "", ALICE, key_of(ALICE)).await;
    assert_eq!(status, 200);
    db.drop_db().await;
}

/// One scan of a relation in a plan.
#[derive(Debug)]
struct Scan {
    node: String,
    index: String,
    loops: u64,
    /// The nearest enclosing subplan or CTE.
    within: String,
}

/// Every scan of `relation` under `node`.
fn scans(node: &Value, relation: &str, within: &str, out: &mut Vec<Scan>) {
    let within = node["Subplan Name"].as_str().unwrap_or(within).to_string();
    if node["Relation Name"] == relation {
        out.push(Scan {
            node: node["Node Type"].as_str().unwrap_or_default().to_string(),
            index: node["Index Name"].as_str().unwrap_or_default().to_string(),
            loops: node["Actual Loops"].as_u64().unwrap_or(0),
            within: within.clone(),
        });
    }
    for child in node["Plans"].as_array().into_iter().flatten() {
        scans(child, relation, &within, out);
    }
}

/// The label view inside the walk: with both label tables at a realistic
/// size, the prefilter's statement (stage 1 and the walk) probes each of
/// them through an index, never a scan of the whole table.
#[tokio::test]
async fn the_label_view_is_probed_by_index_inside_the_walk() {
    let Some(w) = Walk::new("moderation-labels-plan", Layout::SamePds, Some("followers"), &[]).await else {
        return;
    };
    let t = w.root.clone();
    let mut uris = vec![t.clone()];
    let mut parent = t.clone();
    for (i, author) in [BOB, CAROL, DAVE, BOB, CAROL].iter().enumerate() {
        parent = w.reply(author, &format!("3kmlplan{i}2222"), &parent).await;
        uris.push(parent.clone());
    }
    w.f.ready_all().await;
    let pool = w.f.pool.clone();
    sources::sync(&pool, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind");
    exec(
        &pool,
        "INSERT INTO labels (subject, val) SELECT 'at://did:plc:filler' || g || '/app.bsky.feed.post/3k' || g, '!hide' FROM generate_series(1, 5000) g",
    )
    .await;
    exec(
        &pool,
        &format!(
            "INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) \
             SELECT '{SERVICE}', 'at://did:plc:filler' || g || '/app.bsky.feed.post/3k' || g, '!takedown', false, now(), true, g FROM generate_series(1, 5000) g"
        ),
    )
    .await;
    // And as many accounts a host ban covers.
    exec(&pool, "INSERT INTO host_banned_accounts (did, did_id) SELECT 'did:plc:hostbanned' || g, -g FROM generate_series(1, 5000) g").await;
    exec(&pool, "ANALYZE labels").await;
    exec(&pool, "ANALYZE external_labels").await;
    exec(&pool, "ANALYZE host_banned_accounts").await;
    exec(&pool, "ANALYZE moderation_sources").await;
    let explain = |sql: String| {
        let pool = pool.clone();
        let uris = uris.clone();
        async move {
            let plan: Value = sqlx::query_scalar(&format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}")).bind(DAVE).bind(&uris).fetch_one(&pool).await.expect("explain");
            plan[0]["Plan"].clone()
        }
    };
    let sql = schema::prefilter_uris_statement(CAP);
    let plan = explain(sql.clone()).await;
    // The same statement over the operator's table alone, as before the view.
    let before = explain(sql.replace("enforced_labels", "labels")).await;
    let mut old = Vec::new();
    scans(&before, "labels", "top", &mut old);
    eprintln!("over labels alone: {old:#?}");
    let whole = |found: &[Scan]| found.iter().filter(|s| s.node == "Seq Scan").map(|s| s.within.clone()).collect::<Vec<_>>();
    for relation in ["labels", "external_labels", "host_banned_accounts"] {
        let mut found = Vec::new();
        scans(&plan, relation, "top", &mut found);
        eprintln!("{relation}: {found:#?}");
        assert!(!found.is_empty(), "{relation} is read: {plan}");
        // Each probe is by index; a whole-table read runs once (a hashed
        // subplan), where the statement over `labels` alone has one too.
        assert!(found.iter().all(|s| s.node != "Seq Scan" || s.loops <= 1), "{relation}: no scan of the whole table per row: {found:?}");
        assert!(found.iter().filter(|s| s.node != "Seq Scan").all(|s| !s.index.is_empty()), "{relation}: {found:?}");
        assert!(whole(&found).iter().all(|w| whole(&old).contains(w)), "{relation}: no whole-table read the plain table did not have: {found:?} against {old:?}");
    }
    // And the walk still reads each post.
    let passing = schema::prefilter_uris(&pool, DAVE, &uris, CAP).await.expect("prefilter");
    assert_eq!(passing.len(), uris.len());
    w.finish().await;
}
