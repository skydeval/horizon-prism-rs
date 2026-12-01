//! The Umbrae page's ban list: a people list by handle, one row each with
//! its own lift, what is kept of each ban, an add field taking a handle.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

/// Rows show the handle and what is kept (moderators only until a date,
/// or purged); banning takes a handle and queues `umbrae ban` with its
/// DID; an unknown handle queues nothing; a lift queues `umbrae unban` for
/// that row alone.
#[tokio::test]
async fn the_ban_list_works_by_handle_one_row_at_a_time() {
    let Some(h) = harness("admin_umbrae_bans").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let page = get(&alice, &url("/admin/private/umbrae")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(page.body.contains("Nobody is banned from Umbrae."), "{}", page.body);
    assert!(page.body.contains("Umbrae bans · 0 people"), "{}", page.body);
    let csrf = csrf_of(&page);
    let last = || async {
        sqlx::query_as::<_, (String, Value)>("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands")
    };

    let dave = "did:plc:dddddddddddddddddddddddd";
    crate::hydration::testing::actor(p, BOB, "bob.example.com", "Bob").await;
    sqlx::query("INSERT INTO umbrae_bans (did, banned_by, banned_at) VALUES ($1, 'cli', '2026-11-01T00:00:00Z')").bind(BOB).execute(p).await.expect("row");
    sqlx::query("INSERT INTO umbrae_bans (did, banned_by, purged_at) VALUES ($1, 'cli', now())").bind(dave).execute(p).await.expect("row");
    let page = get(&alice, &url("/admin/private/umbrae")).await;
    let body = &page.body;
    assert!(body.contains("Umbrae bans · 2 people"), "{body}");
    assert!(body.contains("@bob.example.com"), "{body}");
    assert!(body.contains("moderators only until 2026-12-01"), "the default 30 days: {body}");
    assert!(body.contains("purged"), "{body}");
    assert_eq!(body.matches("action=\"/admin/private/umbrae/bans/remove\"").count(), 2, "a lift on every row");
    assert!(!body.contains("hidden posts are hidden"), "Umbrae posts, in words");

    // An unknown handle: nothing queued.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let before = last().await;
    let bad = alice.post(&url("/admin/private/umbrae/bans/add"), &[("csrf", &csrf), ("input", "@nobody.example.com"), ("at", "umbrae-bans")]).await;
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("That handle could not be found"), "{}", bad.body);
    assert_eq!(last().await, before, "nothing queued");

    // A handle: queued as its DID.
    h.identity.handles.lock().expect("lock").insert("frank.example.com".to_string(), CAROL.to_string());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let added = alice.post(&url("/admin/private/umbrae/bans/add"), &[("csrf", &csrf), ("input", "@Frank.example.com"), ("at", "umbrae-bans")]).await;
    assert_eq!(added.status, 303, "{}", added.body);
    assert_eq!(last().await, Some(("umbrae ban".to_string(), json!({"did": CAROL}))));

    // A lift: that row alone.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let removed = alice.post(&url("/admin/private/umbrae/bans/remove"), &[("csrf", &csrf), ("did", dave), ("at", "umbrae-bans")]).await;
    assert_eq!(removed.status, 303, "{}", removed.body);
    assert_eq!(last().await, Some(("umbrae unban".to_string(), json!({"did": dave}))));
    h.db.drop_db().await;
}
