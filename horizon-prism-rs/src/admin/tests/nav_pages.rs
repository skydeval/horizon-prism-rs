//! Where each screen is and how to get back over HTTP: the breadcrumbs
//! and back link of nested screens, and the way back every form carries.

use super::*;
use crate::admin::menu::{self, MENU, TABS, Tab};
use crate::admin::test_support::html::text_of;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(120)).await;
    b.get(url).await
}

/// A change past the one-a-second limit.
async fn post(b: &Browser, url: &str, form: &[(&str, &str)]) -> Page {
    tokio::time::sleep(Duration::from_millis(1100)).await;
    b.post(url, form).await
}

/// The breadcrumbs of a page: each link's href and name, then the current
/// page's name; `None` when it has none.
fn crumbs(body: &str) -> Option<(Vec<(String, String)>, String)> {
    let start = body.find("<nav class=\"crumbs\" aria-label=\"Breadcrumb\"><ol>")?;
    let nav = &body[start..start + body[start..].find("</nav>")?];
    let mut links = Vec::new();
    let mut rest = nav;
    while let Some(at) = rest.find("<li><a href=\"") {
        let after = &rest[at + "<li><a href=\"".len()..];
        let href = after[..after.find('"')?].to_string();
        let name = after[after.find('>')? + 1..after.find("</a>")?].to_string();
        links.push((href, name));
        rest = &after[after.find("</a>")?..];
    }
    let cur = &nav[nav.find("<li aria-current=\"page\">")? + "<li aria-current=\"page\">".len()..];
    Some((links, cur[..cur.find("</li>")?].to_string()))
}

/// The back link: its href and its text.
fn back_link(body: &str) -> Option<(String, String)> {
    let at = body.find("<p class=\"back\"><a href=\"")? + "<p class=\"back\"><a href=\"".len();
    let rest = &body[at..];
    let href = rest[..rest.find('"')?].to_string();
    let text = rest[rest.find('>')? + 1..rest.find("</a>")?].to_string();
    Some((href, text))
}

/// Every form of a page that posts: its action and its `back` field.
pub(super) fn post_forms(body: &str) -> Vec<(String, Option<String>, String)> {
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(at) = rest.find("<form") {
        let tail = &rest[at..];
        let end = tail.find("</form>").map_or(tail.len(), |e| e + "</form>".len());
        let form = &tail[..end];
        let head = &form[..form.find('>').unwrap_or(form.len())];
        if head.contains("method=\"post\"") {
            let action = head.split("action=\"").nth(1).and_then(|a| a.split('"').next()).unwrap_or_default().to_string();
            out.push((action, field(form, "back"), form.to_string()));
        }
        rest = &tail[end..];
    }
    out
}

/// Each nested screen has its trail and a back link to its parent; no
/// menu page, Appearance or the Communities tab has one. Every form a page
/// posts names the page as its way back.
#[tokio::test]
async fn nested_screens_have_trails() {
    let Some(h) = harness("admin_nav_trails").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source) VALUES ($1, 'community-a', 'pds.community-a.example', 'restored', 'admin')")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract row");
    let id: i64 = sqlx::query_scalar("INSERT INTO admin_commands (command, args, requested_by) VALUES ('resync', '{}', $1) RETURNING id")
        .bind(ALICE)
        .fetch_one(p)
        .await
        .expect("command");
    let menu_pages: Vec<&str> = MENU.iter().flat_map(|(_, ids)| ids.iter().map(|i| i.page().href)).chain(["/admin/appearance", Tab::Communities.href()]).collect();
    for path in menu_pages {
        let page = get(&alice, &format!("{}{path}", h.base)).await;
        assert_eq!(page.status, 200, "{path}: {}", page.body);
        assert_eq!(crumbs(&page.body), None, "{path}");
        assert_eq!(back_link(&page.body), None, "{path}");
        for (action, back, _) in post_forms(&page.body) {
            // Sign-out goes to sign-in; Appearance's save comes back to it.
            if action == "/admin/logout" || action == "/admin/appearance" {
                continue;
            }
            assert_eq!(back.as_deref(), Some(path), "{path}: {action}");
        }
    }
    let pair = |h: &str, n: &str| (h.to_string(), n.to_string());
    let account = menu::account_href(BOB);
    let command = format!("/admin/commands/{id}");
    for (path, trail, current) in [
        (Tab::Accounts.href().to_string(), vec![pair("/admin/communities", "Communities")], "Accounts"),
        (format!("{}?state=restored", Tab::Accounts.href()), vec![pair("/admin/communities", "Communities")], "Accounts"),
        (Tab::Pending.href().to_string(), vec![pair("/admin/communities", "Communities")], "Pending ends"),
        (account.clone(), vec![pair("/admin/communities", "Communities"), pair("/admin/communities/accounts", "Accounts")], BOB),
        (command.clone(), vec![pair("/admin/audit", "Audit log")], "Command"),
        ("/admin/settings/installed".to_string(), vec![pair("/admin/settings", "All settings")], "Set when Prism was installed"),
        ("/admin/settings/running".to_string(), vec![pair("/admin/settings", "All settings")], "Everything Prism is running with"),
    ] {
        let page = get(&alice, &format!("{}{path}", h.base)).await;
        assert_eq!(page.status, 200, "{path}: {}", page.body);
        let (links, cur) = crumbs(&page.body).unwrap_or_else(|| panic!("{path}: no trail: {}", page.body));
        assert_eq!(links, trail, "{path}");
        assert!(cur.starts_with(current), "{path}: {cur}");
        let last = trail.last().expect("parent");
        assert_eq!(back_link(&page.body), Some((last.0.clone(), format!("← {}", last.1))), "{path}");
        for (action, back, _) in post_forms(&page.body) {
            if action == "/admin/logout" || action == "/admin/operators/add" {
                continue;
            }
            assert_eq!(back.as_deref(), Some(path.as_str()), "{path}: {action}");
        }
    }
    // A confirmation with no page of its own: the trail of where it came
    // from, then that page.
    let asked = post(&alice, &format!("{}/admin/communities/accounts/end", h.base), &[("csrf", &csrf_of(&get(&alice, &format!("{}{account}", h.base)).await)), ("did", BOB), ("back", &account)]).await;
    assert_eq!(asked.status, 200, "{}", asked.body);
    let (links, cur) = crumbs(&asked.body).expect("trail");
    assert_eq!(links, [pair("/admin/communities", "Communities"), pair("/admin/communities/accounts", "Accounts"), pair(&account, "Account")]);
    assert_eq!(cur, "Remove a restored account");
    assert_eq!(back_link(&asked.body), Some((account.clone(), "← Account".to_string())));
    // The tabs keep their mark.
    for t in TABS {
        let page = get(&alice, &format!("{}{}", h.base, t.href())).await;
        assert!(page.body.contains(&format!("<a href=\"{}\" aria-current=\"page\">", t.href())), "{}", text_of(&page.body));
    }
    h.db.drop_db().await;
}
