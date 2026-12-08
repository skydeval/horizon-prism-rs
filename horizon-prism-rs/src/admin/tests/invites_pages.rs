//! The Invites page: the counts and settings, a member's view by handle
//! with their invitees as a list or a chart (remembered), every action
//! confirmed inline and queued, a non-member's grant refused on the page,
//! and Look up's invite facts.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

/// A change past the one-a-second limit.
async fn post(b: &Browser, url: &str, form: &[(&str, &str)]) -> Page {
    tokio::time::sleep(Duration::from_millis(1100)).await;
    b.post(url, form).await
}

const DAVE: &str = "did:plc:dddddddddddddddddddddddd";

#[tokio::test]
async fn the_invites_page_works_in_place() {
    let Some(h) = harness("admin_invites_page").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    crate::hydration::testing::actor(p, BOB, "bob.example.com", "Bob").await;
    crate::hydration::testing::actor(p, CAROL, "carol.example.com", "Carol").await;
    for (did, source) in [(BOB, "admin"), (CAROL, "invite")] {
        sqlx::query("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ($1, $2, now(), now() - interval '30 days')").bind(did).bind(source).execute(p).await.expect("member");
    }
    sqlx::query("INSERT INTO invite_codes (code, owner_did, expires_at, used_by, used_at) VALUES ('ABCD2345WXYZ', $1, now() + interval '9 days', $2, now())")
        .bind(BOB)
        .bind(CAROL)
        .execute(p)
        .await
        .expect("code");
    sqlx::query("INSERT INTO invite_codes (code, owner_did, expires_at) VALUES ('QRST6789ABCD', $1, now() + interval '9 days')").bind(BOB).execute(p).await.expect("open code");
    sqlx::query(
        "INSERT INTO member_invites (code, did, invited_by, redeemed_at, member_added_at, handle_at_redeem) \
         SELECT 'ABCD2345WXYZ', $1, $2, now() - interval '1 day', added_at, 'carol.old.example' FROM members WHERE did = $1",
    )
    .bind(CAROL)
    .bind(BOB)
    .execute(p)
    .await
    .expect("lineage");
    sqlx::query("INSERT INTO member_invite_events (did, kind) VALUES ($1, 'taken_down')").bind(CAROL).execute(p).await.expect("event");

    let page = get(&alice, &url("/admin/invites")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    for text in ["Codes outstanding", "Invites have never been on here", "id=\"invites-member\"", "Member invites", "Joins by invite per hour", "@bob.example.com"] {
        assert!(page.body.contains(text), "{text}: {}", page.body);
    }
    let csrf = csrf_of(&page);

    // Bob's view: by handle, the kept handle brought up to date, his
    // codes, his invitee in the list, the counts.
    let bob = format!("/admin/invites?did={BOB}");
    let view = get(&alice, &url(&bob)).await;
    for text in ["bob.example.com", "ABCD-2345-WXYZ", "QRST-6789-ABCD", "carol.example.com", "Invalidate…", "Turn off inviting", "<ul class=\"tree\">"] {
        assert!(view.body.contains(text), "{text}: {}", view.body);
    }
    assert!(!view.body.contains("carol.old.example"), "the stored handle wins");
    let kept: Option<String> = sqlx::query_scalar("SELECT handle_at_redeem FROM member_invites WHERE did = $1").bind(CAROL).fetch_one(p).await.expect("kept");
    assert_eq!(kept.as_deref(), Some("carol.example.com"));
    assert!(view.body.contains("Sanctioned, their direct invitees</span><span class=\"v\">1</span>"), "{}", view.body);

    // The chart, remembered by the browser; a box's invitees on request.
    let chart = get(&alice, &url(&format!("{bob}&view=chart"))).await;
    assert!(chart.body.contains("<ul class=\"chart\">") && chart.headers.get_all(SET_COOKIE).iter().any(|c| c.to_str().unwrap_or_default().starts_with("prism_invites_view=chart")), "{}", chart.body);
    let again = get(&alice, &url(&bob)).await;
    assert!(again.body.contains("<ul class=\"chart\">"), "remembered: {}", again.body);
    let boxes = get(&alice, &url(&format!("/admin/invites/children?did={BOB}"))).await;
    assert!(boxes.status == 200 && boxes.body.contains("carol.example.com") && !boxes.body.contains("<html"), "{}", boxes.body);

    // An action asks inline first; nothing is queued until Confirm.
    let last = || async { sqlx::query_as::<_, (String, Value)>("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands") };
    let before = last().await;
    let asked = post(&alice, &url("/admin/invites/act"), &[("csrf", &csrf), ("back", &bob), ("at", "invites-member"), ("did", BOB), ("action", "disable")]).await;
    assert_eq!(asked.status, 303, "{}", asked.body);
    let to = asked.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    assert!(to.contains("ask=disable"), "{to}");
    assert_eq!(last().await, before);
    let open = get(&alice, &url(to.split('#').next().unwrap_or_default())).await;
    for text in ["Turn off inviting for bob.example.com?", "name=\"confirm\" value=\"yes\"", ">Confirm</button>", "data-get>No</a>", "data-step"] {
        assert!(open.body.contains(text), "{text}: {}", open.body);
    }
    let done = post(&alice, &url("/admin/invites/act"), &[("csrf", &csrf), ("back", &to), ("at", "invites-member"), ("did", BOB), ("action", "disable"), ("confirm", "yes")]).await;
    assert_eq!(done.status, 303, "{}", done.body);
    assert!(!done.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default().contains("ask="), "the confirmation closes");
    assert_eq!(last().await, Some(("invites disable".to_string(), json!({"did": BOB}))));
    // The branch: the count of accounts it touches, and what it leaves out.
    let branch = get(&alice, &url(&format!("{bob}&ask=branch"))).await;
    assert!(branch.body.contains("2 accounts") && branch.body.contains("codes already out"), "{}", branch.body);
    // Remove, not a sanction.
    let ns = post(&alice, &url("/admin/invites/act"), &[("csrf", &csrf), ("back", &bob), ("at", "invites-member"), ("did", CAROL), ("action", "remove"), ("not_sanction", "1"), ("confirm", "yes")]).await;
    assert_eq!(ns.status, 303, "{}", ns.body);
    assert_eq!(last().await, Some(("member remove".to_string(), json!({"did": CAROL, "not_sanction": true}))));
    // A bonus for a non-member: refused on the page, as typed.
    let before = last().await;
    let refused = post(&alice, &url("/admin/invites/act"), &[("csrf", &csrf), ("back", &format!("/admin/invites?did={DAVE}")), ("at", "invites-member"), ("did", DAVE), ("action", "grant"), ("n", "3")]).await;
    let refused = refused_page(&alice, &h.base, &refused).await;
    assert!(refused.body.contains("not a member") && refused.body.contains("role=\"alert\""), "{}", refused.body);
    assert_eq!(last().await, before);
    // A bad count is refused with its field marked.
    let bad = post(&alice, &url("/admin/invites/act"), &[("csrf", &csrf), ("back", &bob), ("at", "invites-member"), ("did", BOB), ("action", "grant"), ("n", "0")]).await;
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("Give 1 to 1000 invites.") && bad.body.contains("aria-invalid=\"true\""), "{}", bad.body);
    h.db.drop_db().await;
}
