//! Accounts show by handle on every page: the handle first, the DID beside
//! it at most, and "handle not found" with the DID when none checks out;
//! never a DID alone.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

/// Members, denials and the Audit log: an account Prism stores no handle
/// for shows the handle its document claims when it checks out both ways,
/// else "handle not found" with its DID; who denied, and who asked for a
/// command, by handle too.
#[tokio::test]
async fn accounts_show_by_handle_or_say_none_was_found() {
    let Some(h) = harness("admin_handles").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    // Bob's handle is not stored, but his document claims one that points
    // back; Carol's checks out nowhere.
    h.identity.set(BOB, PDS);
    h.identity.claims.lock().expect("lock").insert(BOB.to_string(), "bob.example.com".to_string());
    h.identity.handles.lock().expect("lock").insert("bob.example.com".to_string(), BOB.to_string());
    for did in [BOB, CAROL] {
        sqlx::query("INSERT INTO members (did, source) VALUES ($1, 'admin')").bind(did).execute(p).await.expect("member");
    }
    let dave = "did:plc:dddddddddddddddddddddddd";
    sqlx::query("INSERT INTO member_denials (did, denied_by) VALUES ($1, $2)").bind(dave).bind(BOB).execute(p).await.expect("denial");

    let page = get(&alice, &url("/admin/members")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let body = &page.body;
    assert!(body.contains(&format!("<strong>bob.example.com</strong><br><code>{BOB}</code>")), "{body}");
    assert!(body.contains(&format!("<span class=\"muted\">handle not found</span> · <code>{CAROL}</code>")), "{body}");
    assert!(body.contains(&format!("<span class=\"muted\">handle not found</span> · <code>{dave}</code>")), "{body}");
    assert!(body.contains("<td class=\"name\">bob.example.com</td>"), "denied by Bob, by handle: {body}");

    // The Audit log: what and who by handle.
    sqlx::query("INSERT INTO admin_commands (command, args, state, result, finished_at, requested_by) VALUES ('member add', $1, 'done', '{}'::jsonb, now(), $2)")
        .bind(json!({"did": CAROL}))
        .bind(BOB)
        .execute(p)
        .await
        .expect("command");
    sqlx::query("INSERT INTO admin_commands (command, args, state, result, finished_at, requested_by) VALUES ('umbrae ban', $1, 'done', '{}'::jsonb, now(), $2)")
        .bind(json!({"did": BOB}))
        .bind(BOB)
        .execute(p)
        .await
        .expect("command");
    let audit = get(&alice, &url("/admin/audit")).await;
    let body = &audit.body;
    assert!(body.contains(&format!("Add member handle not found · {CAROL}")), "{body}");
    assert!(body.contains("Ban bob.example.com from Umbrae"), "{body}");
    assert!(!body.contains(&format!("Ban {BOB}")), "{body}");
    h.db.drop_db().await;
}
