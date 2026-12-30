//! Music's Amp list: a people list by handle, one row each with its own
//! Remove, an add field, and a fold with a count and a filter.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

/// The rows show the current handle: the stored one, else the DID
/// document's when it resolves back, else "handle not found" with the DID;
/// a plan's row its source and end. Adding takes a handle and queues
/// `music grant` with its DID; an unknown handle queues nothing; Remove
/// queues `music revoke` for that row alone. Past 20 rows the fold is
/// closed.
#[tokio::test]
async fn the_amp_list_works_by_handle_one_row_at_a_time() {
    let Some(h) = harness("admin_amp_list").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let page = get(&alice, &url("/admin/modules/music")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(page.body.contains("Nobody is on the Amp list."), "{}", page.body);
    assert!(page.body.contains("Amp list · 0 people"), "{}", page.body);
    assert!(page.body.contains("name=\"music.access\""), "the level is on the page");
    let csrf = csrf_of(&page);
    let last = || async {
        sqlx::query_as::<_, (String, Value)>("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands")
    };

    // Bob by stored handle; Carol's document claims a handle that resolves
    // back; Dave's doesn't resolve at all; Erin's row is a plan's.
    let dave = "did:plc:dddddddddddddddddddddddd";
    let erin = "did:plc:eeeeeeeeeeeeeeeeeeeeeeee";
    crate::hydration::testing::actor(p, BOB, "bob.example.com", "Bob").await;
    h.identity.set(CAROL, PDS);
    h.identity.claims.lock().expect("lock").insert(CAROL.to_string(), "carol.example.com".to_string());
    h.identity.handles.lock().expect("lock").insert("carol.example.com".to_string(), CAROL.to_string());
    crate::hydration::testing::actor(p, erin, "erin.example.com", "Erin").await;
    for (did, source, at) in [(BOB, "operator", "now() - interval '3 minutes'"), (CAROL, "operator", "now() - interval '2 minutes'"), (dave, "operator", "now() - interval '1 minute'")] {
        sqlx::query(&format!("INSERT INTO music_access_grants (did, source, granted_by, granted_at) VALUES ($1, $2, 'cli', {at})")).bind(did).bind(source).execute(p).await.expect("grant");
    }
    sqlx::query("INSERT INTO music_access_grants (did, source, granted_by, expires_at) VALUES ($1, 'plan', 'plan', '2099-03-01T00:00:00Z')").bind(erin).execute(p).await.expect("plan");
    let page = get(&alice, &url("/admin/modules/music")).await;
    let body = &page.body;
    assert!(body.contains("Amp list · 4 people"), "{body}");
    assert!(body.contains("<details class=\"people\" id=\"amp-list-fold\" open>"), "open while short: {body}");
    assert!(body.contains("<li data-name=\"bob.example.com\"><span class=\"who\">@bob.example.com</span>"), "{body}");
    assert!(body.contains("<li data-name=\"carol.example.com\"><span class=\"who\">@carol.example.com</span>"), "{body}");
    assert!(body.contains(&format!("<span class=\"muted\">handle not found</span> · <small class=\"tech\">{dave}</small>")), "{body}");
    assert!(body.contains("@erin.example.com <span class=\"pill\">plan · until 2099-03-01</span>"), "{body}");
    assert!(body.contains("data-filter=\"amp-list-rows\""), "{body}");
    assert!(!body.contains(&format!("@{BOB}")) && !body.contains(&format!("<small class=\"tech\">{BOB}")), "no DID where a handle is known");
    assert_eq!(body.matches("action=\"/admin/modules/music/amp/remove\"").count(), 4, "a Remove on every row");

    // An unknown handle: nothing queued, the problem on the add field.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let before = last().await;
    let bad = alice.post(&url("/admin/modules/music/amp/add"), &[("csrf", &csrf), ("input", "@nobody.example.com"), ("at", "amp-list")]).await;
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("That handle could not be found"), "{}", bad.body);
    assert_eq!(last().await, before, "nothing queued");

    // A handle: queued as its DID.
    h.identity.handles.lock().expect("lock").insert("frank.example.com".to_string(), ALICE.to_string());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let added = alice.post(&url("/admin/modules/music/amp/add"), &[("csrf", &csrf), ("input", "@Frank.example.com"), ("at", "amp-list")]).await;
    assert_eq!(added.status, 303, "{}", added.body);
    assert_eq!(last().await, Some(("music grant".to_string(), json!({"did": ALICE}))));

    // Remove: that row alone.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let removed = alice.post(&url("/admin/modules/music/amp/remove"), &[("csrf", &csrf), ("did", erin), ("at", "amp-list")]).await;
    assert_eq!(removed.status, 303, "{}", removed.body);
    assert_eq!(last().await, Some(("music revoke".to_string(), json!({"did": erin}))));

    // Past 20 rows: folded, with the count.
    for i in 0..20 {
        sqlx::query("INSERT INTO music_access_grants (did, source, granted_by) VALUES ($1, 'operator', 'cli')").bind(format!("did:plc:many{i:020}")).execute(p).await.expect("grant");
    }
    let page = get(&alice, &url("/admin/modules/music")).await;
    assert!(page.body.contains("<details class=\"people\" id=\"amp-list-fold\">\n<summary>Amp list · 24 people</summary>"), "{}", page.body);
    assert!(page.body.contains("id=\"amp-list-add\""), "the add field stays outside the fold");
    h.db.drop_db().await;
}
