//! Request limits' Raised limits list: a people list by handle, one row
//! each with its own Remove, an add field, and a fold with a count and a
//! filter; the factor's card beside the table.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

/// The rows show the current handle, else "handle not found" with the DID.
/// Adding takes a handle and queues `raised-limits add` with its DID; an
/// unknown handle queues nothing; Remove queues `raised-limits remove` for
/// that row alone. Past 20 rows the fold is closed.
#[tokio::test]
async fn the_raised_list_works_by_handle_one_row_at_a_time() {
    let Some(h) = harness("admin_raised_list").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let page = get(&alice, &url("/admin/limits")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(page.body.contains("Nobody has raised limits."), "{}", page.body);
    assert!(page.body.contains("Raised limits · 0 people"), "{}", page.body);
    assert!(page.body.contains("name=\"rate_limits.raised_factor\" value=\"10\""), "the factor, default 10: {}", page.body);
    let csrf = csrf_of(&page);
    let last = || async {
        sqlx::query_as::<_, (String, Value)>("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands")
    };

    // Bob by stored handle; Dave's doesn't resolve at all.
    let dave = "did:plc:dddddddddddddddddddddddd";
    crate::hydration::testing::actor(p, BOB, "bob.example.com", "Bob").await;
    for (did, at) in [(BOB, "now() - interval '2 minutes'"), (dave, "now() - interval '1 minute'")] {
        sqlx::query(&format!("INSERT INTO rate_limits_raised (did, added_by, added_at) VALUES ($1, 'cli', {at})")).bind(did).execute(p).await.expect("row");
    }
    let page = get(&alice, &url("/admin/limits")).await;
    let body = &page.body;
    assert!(body.contains("Raised limits · 2 people"), "{body}");
    assert!(body.contains("<details class=\"people\" id=\"raised-limits-fold\" open>"), "open while short: {body}");
    assert!(body.contains("<li data-name=\"bob.example.com\"><span class=\"who\">@bob.example.com</span>"), "{body}");
    assert!(body.contains(&format!("<span class=\"muted\">handle not found</span> · <small class=\"tech\">{dave}</small>")), "{body}");
    assert!(body.contains("data-filter=\"raised-limits-rows\""), "{body}");
    assert!(!body.contains(&format!("<small class=\"tech\">{BOB}")), "no DID where a handle is known");
    assert_eq!(body.matches("action=\"/admin/limits/raised/remove\"").count(), 2, "a Remove on every row");

    // An unknown handle: nothing queued, the problem on the add field.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let before = last().await;
    let bad = alice.post(&url("/admin/limits/raised/add"), &[("csrf", &csrf), ("input", "@nobody.example.com"), ("at", "raised-limits")]).await;
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("That handle could not be found"), "{}", bad.body);
    assert_eq!(last().await, before, "nothing queued");

    // A handle: queued as its DID.
    h.identity.handles.lock().expect("lock").insert("frank.example.com".to_string(), CAROL.to_string());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let added = alice.post(&url("/admin/limits/raised/add"), &[("csrf", &csrf), ("input", "@Frank.example.com"), ("at", "raised-limits")]).await;
    assert_eq!(added.status, 303, "{}", added.body);
    assert_eq!(last().await, Some(("raised-limits add".to_string(), json!({"did": CAROL}))));

    // Remove: that row alone.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let removed = alice.post(&url("/admin/limits/raised/remove"), &[("csrf", &csrf), ("did", dave), ("at", "raised-limits")]).await;
    assert_eq!(removed.status, 303, "{}", removed.body);
    assert_eq!(last().await, Some(("raised-limits remove".to_string(), json!({"did": dave}))));

    // Past 20 rows: folded, with the count.
    for i in 0..20 {
        sqlx::query("INSERT INTO rate_limits_raised (did, added_by) VALUES ($1, 'cli')").bind(format!("did:plc:many{i:020}")).execute(p).await.expect("row");
    }
    let page = get(&alice, &url("/admin/limits")).await;
    assert!(page.body.contains("<details class=\"people\" id=\"raised-limits-fold\">\n<summary>Raised limits · 22 people</summary>"), "{}", page.body);
    assert!(page.body.contains("id=\"raised-limits-add\""), "the add field stays outside the fold");
    h.db.drop_db().await;
}
