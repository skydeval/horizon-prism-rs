//! Host bans on Bans · Refract and Blocks · Farsight: the operator's own
//! sections above a page break, the products below it; the add form's
//! refusals stay on the page as typed; adding is typed; an account ban's
//! addresses are never shown raw.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

fn before(body: &str, a: &str, b: &str) -> bool {
    match (body.find(a), body.find(b)) {
        (Some(x), Some(y)) => x < y,
        _ => false,
    }
}

#[tokio::test]
async fn both_pages_put_the_operator_sections_above_the_break() {
    let Some(h) = harness("admin_host_bans_layout").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    // An entry with every switch, and an account ban's two addresses.
    sqlx::query("INSERT INTO host_bans (kind, pattern, accounts, connections, links, added_by, matched_at) VALUES ('host', '*.example.social', true, true, true, $1, now())")
        .bind(ALICE)
        .execute(p)
        .await
        .expect("entry");
    for net in ["198.51.100.7/32", "198.51.100.8/32"] {
        sqlx::query("INSERT INTO host_bans (kind, pattern, net, accounts, connections, links, added_by, expires_at, source_did) VALUES ('address', $1, $1::cidr, false, true, false, $2, now() + interval '30 days', $3)")
            .bind(net)
            .bind(ALICE)
            .bind(BOB)
            .execute(p)
            .await
            .expect("address");
    }
    crate::hydration::testing::actor(p, BOB, "bob.example.com", "Bob").await;

    let bans = get(&alice, &url("/admin/communities")).await;
    assert_eq!(bans.status, 200, "{}", bans.body);
    let body = &bans.body;
    assert!(body.contains("Bans · Refract"), "the title keeps its product: {body}");
    for (a, b) in [("Banned servers", "Banned accounts"), ("Banned accounts", "Possible returning accounts"), ("Possible returning accounts", "page-break"), ("page-break", "id=\"refract\""), ("id=\"refract\"", "id=\"tabs\"")] {
        assert!(before(body, a, b), "{a} before {b}: {body}");
    }
    assert!(body.contains("*.example.social"), "{body}");
    assert!(!body.contains("198.51.100.7"), "never a raw address: {body}");

    let blocks = get(&alice, &url("/admin/blocks")).await;
    assert_eq!(blocks.status, 200, "{}", blocks.body);
    let body = &blocks.body;
    assert!(body.contains("Blocks · Farsight"), "{body}");
    for (a, b) in [("Blocked hosts", "Blocked addresses"), ("Blocked addresses", "Blocked now"), ("Blocked now", "page-break"), ("page-break", "id=\"farsight\"")] {
        assert!(before(body, a, b), "{a} before {b}: {body}");
    }
    assert!(body.contains("*.example.social"), "an entry with every switch is on both pages: {body}");
    assert!(body.contains("2 addresses from @bob.example.com&#39;s ban") || body.contains("2 addresses from @bob.example.com's ban"), "{body}");
    assert!(body.contains("(account ban not in force)"), "Bob's own ban is not there: {body}");
    assert!(!body.contains("198.51.100.7"), "never a raw address: {body}");
    h.db.drop_db().await;
}

#[tokio::test]
async fn the_add_form_refuses_on_the_page_and_confirms_typed() {
    let Some(h) = harness("admin_host_bans_add").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let page = get(&alice, &url("/admin/blocks")).await;
    let csrf = csrf_of(&page);
    let last = || async {
        sqlx::query_as::<_, (String, Value)>("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands")
    };
    let before_any = last().await;

    // Host bits: refused on the page, as typed.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let bad = alice
        .post(&url("/admin/host-bans/add"), &[("csrf", &csrf), ("pattern", "203.0.113.7/24"), ("connections", "on"), ("note", "kept as typed"), ("at", "host-ban-add"), ("back", "/admin/blocks")])
        .await;
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("Did you mean 203.0.113.0/24?"), "{}", bad.body);
    assert!(bad.body.contains("value=\"203.0.113.7/24\""), "{}", bad.body);
    assert!(bad.body.contains("kept as typed"), "{}", bad.body);
    // The operator's own address: refused.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let me = alice.post(&url("/admin/host-bans/add"), &[("csrf", &csrf), ("pattern", "127.0.0.0/8"), ("connections", "on"), ("at", "host-ban-add"), ("back", "/admin/blocks")]).await;
    let me = refused_page(&alice, &h.base, &me).await;
    assert!(me.body.contains("This would block you"), "{}", me.body);
    // No switch: refused.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let none = alice.post(&url("/admin/host-bans/add"), &[("csrf", &csrf), ("pattern", "pds.example.social"), ("at", "host-ban-add"), ("back", "/admin/blocks")]).await;
    let none = refused_page(&alice, &h.base, &none).await;
    assert!(none.body.contains("Choose at least one"), "{}", none.body);
    assert_eq!(last().await, before_any, "nothing queued");

    // A good one: a typed confirmation first.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let form = [("csrf", csrf.as_str()), ("pattern", "*.Example.Social"), ("accounts", "on"), ("connections", "on"), ("links", "on"), ("back", "/admin/blocks"), ("at", "host-ban-add")];
    let confirm = alice.post(&url("/admin/host-bans/add"), &form).await;
    assert_eq!(confirm.status, 200, "{}", confirm.body);
    assert!(confirm.body.contains("To confirm, type <code>*.example.social</code>"), "{}", confirm.body);
    assert!(confirm.body.contains("Nothing is deleted"), "{}", confirm.body);
    assert_eq!(last().await, before_any, "nothing queued before the confirmation");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let mut yes: Vec<(&str, &str)> = vec![("csrf", csrf.as_str()), ("pattern", "*.example.social"), ("accounts", "on"), ("connections", "on"), ("links", "on"), ("back", "/admin/blocks"), ("at", "host-ban-add"), ("confirm", "yes"), ("typed", "*.example.social")];
    let done = alice.post(&url("/admin/host-bans/add"), &yes).await;
    assert_eq!(done.status, 303, "{}", done.body);
    let (command, args) = last().await.expect("queued");
    assert_eq!(command, "host ban add");
    assert_eq!(args["pattern"], "*.example.social");
    assert_eq!((args["accounts"].as_bool(), args["connections"].as_bool(), args["links"].as_bool()), (Some(true), Some(true), Some(true)));
    // Already there: refused.
    sqlx::query("INSERT INTO host_bans (kind, pattern, accounts, connections, links, added_by) VALUES ('host', '*.example.social', true, true, true, $1)").bind(ALICE).execute(p).await.expect("entry");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    yes.retain(|(k, _)| *k != "confirm" && *k != "typed");
    let again = alice.post(&url("/admin/host-bans/add"), &yes).await;
    let again = refused_page(&alice, &h.base, &again).await;
    assert!(again.body.contains("Already banned; lift it first to change it"), "{}", again.body);
    h.db.drop_db().await;
}
