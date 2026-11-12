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

/// A return's `Location`: its path and query, and its fragment.
fn split_location(page: &Page) -> (String, Option<String>) {
    let loc = page.headers.get(LOCATION).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    match loc.split_once('#') {
        Some((a, b)) => (a.to_string(), Some(b.to_string())),
        None => (loc, None),
    }
}

/// The marked block `id` of a page, from its opening marker to its
/// closing one.
pub(super) fn block<'a>(body: &'a str, id: &str) -> Option<&'a str> {
    for (open, close) in [(format!("<!--s:{id}-->"), format!("<!--/s:{id}-->")), (format!("<!--r:{id}-->"), format!("<!--/r:{id}-->"))] {
        if let Some(a) = body.find(&open) {
            let b = a + body[a..].find(&close)?;
            return Some(&body[a..b]);
        }
    }
    None
}

/// The newest command's id.
async fn newest_id(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT max(id) FROM admin_commands").fetch_one(pool).await.expect("id")
}

/// Command `id` settled as the executor would.
async fn settle(pool: &PgPool, id: i64, state: &str, result: Value) {
    sqlx::query("UPDATE admin_commands SET state = $2, result = $3, finished_at = now() WHERE id = $1")
        .bind(id)
        .bind(state)
        .bind(result)
        .execute(pool)
        .await
        .expect("settle");
}

/// One action as its form sends it: the page it is on, its section, its
/// fields, and where it lands.
struct Case {
    from: String,
    action: &'static str,
    at: Option<&'static str>,
    fields: Vec<(&'static str, String)>,
    lands: String,
}

fn case(from: &str, action: &'static str, at: &'static str, fields: &[(&'static str, &str)]) -> Case {
    Case { from: from.to_string(), action, at: Some(at), fields: fields.iter().map(|(k, v)| (*k, (*v).to_string())).collect(), lands: from.to_string() }
}

/// Send `c`, settle its command, follow the return: the page and section
/// it names, the notice there.
async fn returns(h: &Harness, b: &Browser, csrf: &str, c: &Case) {
    let mut form: Vec<(&str, &str)> = vec![("csrf", csrf), ("back", &c.from)];
    if let Some(at) = c.at {
        form.push(("at", at));
    }
    for (k, v) in &c.fields {
        form.push((k, v.as_str()));
    }
    let what = format!("{} from {} ({:?})", c.action, c.from, c.at);
    let page = post(b, &format!("{}{}", h.base, c.action), &form).await;
    assert_eq!(page.status, 303, "{what}: {}", page.body);
    let id = newest_id(h.pool()).await;
    let (to, fragment) = split_location(&page);
    let id_text = id.to_string();
    let mut want = vec![("done", id_text.as_str())];
    let lands_at = c.at.filter(|a| crate::admin::blocks::has(&c.lands, a) && c.lands == c.from);
    if let Some(at) = lands_at {
        want.push(("at", at));
    }
    assert_eq!(to, menu::with_params(&c.lands, &want), "{what}");
    assert_eq!(fragment.as_deref(), lands_at, "{what}");
    settle(h.pool(), id, "done", json!({})).await;
    let back = get(b, &format!("{}{to}", h.base)).await;
    assert_eq!(back.status, 200, "{what}: {}", back.body);
    let notice = "<p class=\"notice\" role=\"status\">";
    match lands_at {
        Some(at) => {
            let section = block(&back.body, at).unwrap_or_else(|| panic!("{what}: no section {at}: {}", back.body));
            let opened = &section[section.find('>').expect("open") + 1..];
            let inner = &opened[opened.find('>').expect("div") + 1..];
            assert!(inner.starts_with(notice), "{what}: {inner}");
            assert_eq!(back.body.matches(notice).count(), 1, "{what}");
        }
        None => {
            let top = &back.body[back.body.find("<p class=\"eyebrow\">").expect("eyebrow")..back.body.find("<h1>").expect("h1")];
            assert!(top.contains(notice), "{what}: {top}");
        }
    }
    // The page's own forms go back to it, not to the return's query.
    for (action, back_field, _) in post_forms(&back.body) {
        if action != "/admin/logout" && action != "/admin/operators/add" {
            assert!(!back_field.unwrap_or_default().contains("done="), "{what}: {action}");
        }
    }
}

/// The configuration of the return tests: a community listed, Refract on,
/// Farsight answering; an action waits up to `wait` for its command.
async fn returns_harness_with(name: &str, wait: Duration) -> Option<Harness> {
    let (farsight, _fake) = crate::farsight::lookup::tests::engine("").await;
    let inputs = health::HealthInputs { farsight: Some(farsight), ..health::HealthInputs::default() };
    let mut file = test_support::no_auto_join();
    file.constellation = crate::config::ConstellationConfig::with_example();
    file.refract.communities = vec![crate::config::RefractCommunity::example()];
    let h = harness_waiting(name, quick(), true, inputs, settings::SettingsContext::from_file(file), wait).await?;
    h.live.update(|v| v.refract_enabled = true);
    h.identity.set(BOB, "https://pds.bob.example");
    Some(h)
}

async fn returns_harness(name: &str) -> Option<Harness> {
    returns_harness_with(name, Duration::ZERO).await
}

async fn returns_harness_waiting(name: &str) -> Option<Harness> {
    returns_harness_with(name, Duration::from_secs(3)).await
}

/// Every action, sent as a plain form, ends on the page and section it
/// started from (or on the thing it made, or the parent of what it
/// removed), with its outcome there; never on the command's page.
#[tokio::test]
async fn every_action_returns_to_its_section() {
    let Some(h) = returns_harness("admin_nav_returns").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    crate::test_support::actors::put(p, BOB, &[("handle", "'bob.example.com'"), ("pds_endpoint", "'https://pds.bob.example'")]).await;
    sqlx::query("INSERT INTO members (did, source, ready_at, first_ready_at) VALUES ($1, 'admin', now(), now())").bind(BOB).execute(p).await.expect("member");
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(CAROL).execute(p).await.expect("operator");
    sqlx::query("INSERT INTO admin_operator_hosts (pattern, added_by) VALUES ('pds.other.example', 'cli')").execute(p).await.expect("host");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'porn')").bind(BOB).execute(p).await.expect("label");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source) VALUES ($1, 'community-a', 'community-a.example', 'restored', 'admin')")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    sqlx::query("INSERT INTO refract_pending (scope) VALUES ('feature')").execute(p).await.expect("pending");
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by) VALUES ('community.max_members', '900', 'cli')").execute(p).await.expect("setting");
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/members", h.base)).await);
    let lookup = menu::lookup_href(BOB);
    let account = menu::account_href(BOB);
    let yes = ("confirm", "yes");
    let mut cases = vec![
        case("/admin/members", "/admin/members/add", "member-add", &[("input", CAROL)]),
        case("/admin/members", "/admin/members/resync", "member-list", &[("did", BOB)]),
        case("/admin/members", "/admin/members/farsight-prime", "member-list", &[("did", BOB)]),
        case("/admin/members", "/admin/members/farsight-forget", "member-list", &[("did", BOB), yes, ("typed", "bob.example.com")]),
        case("/admin/members", "/admin/members/lists-purge", "member-list", &[("did", BOB), yes, ("typed", "bob.example.com")]),
        case("/admin/members", "/admin/members/deny", "member-list", &[("did", BOB), yes, ("typed", "bob.example.com")]),
        case("/admin/members", "/admin/members/deny", "member-deny", &[("did", CAROL), ("reason", "spam"), yes, ("typed", "cccccccc")]),
        case("/admin/members", "/admin/members/allow", "member-denials", &[("did", CAROL)]),
        case("/admin/members", "/admin/members/remove", "member-list", &[("did", BOB), yes, ("typed", "bob.example.com")]),
        case("/admin/members?page=1", "/admin/members/resync", "member-list", &[("did", BOB)]),
        case(&lookup, "/admin/members/resync", "lookup-actions", &[("did", BOB)]),
        case(&lookup, "/admin/members/add", "lookup-actions", &[("input", BOB)]),
        case(&lookup, "/admin/labels/remove", "lookup-labels", &[("subject", BOB), ("val", "porn"), yes, ("typed", "bob.example.com")]),
        case(&lookup, "/admin/labels/add", "lookup-label-add", &[("subject", BOB), ("val", "nudity")]),
        case("/admin/labels", "/admin/labels/add", "label-add", &[("subject", BOB), ("val", "porn")]),
        case("/admin/labels", "/admin/labels/add", "label-add", &[("subject", BOB), ("val", "!takedown"), yes, ("typed", "bob.example.com")]),
        case("/admin/labels", "/admin/labels/remove", "labels-list", &[("subject", BOB), ("val", "porn"), yes, ("typed", "bob.example.com")]),
        case("/admin/operators", "/admin/operators/add", "operator-add", &[("input", BOB), ("note", "b")]),
        case("/admin/operators", "/admin/operators/remove", "operator-list", &[("did", CAROL), yes, ("typed", "cccccccc")]),
        case("/admin/operators", "/admin/operators/hosts/add", "host-add", &[("pattern", "pds.bob.example")]),
        case("/admin/operators", "/admin/operators/hosts/remove", "host-list", &[("pattern", "pds.other.example"), yes]),
        case("/admin/members", "/admin/settings/save", "settings", &[("community.max_members", "500"), ("version:community.max_members", "1")]),
        case("/admin/members", "/admin/settings/reset", "settings", &[("key", "community.max_members"), ("version", "1")]),
        case("/admin/members", "/admin/settings/keep", "settings", &[("key", "community.max_members"), ("version", "1")]),
        case("/admin/health", "/admin/health/resync", "health-checks", &[yes, ("typed", "RESYNC")]),
        case("/admin/indexing", "/admin/indexing/switch", "indexing-switch", &[("value", "community")]),
        case("/admin/indexing", "/admin/indexing/trial", "indexing-trial", &[yes, ("typed", "FULL")]),
        case("/admin/indexing", "/admin/indexing/trial-end", "indexing-trial", &[yes, ("typed", "END")]),
        case("/admin/indexing", "/admin/indexing/trial-dismiss", "indexing-trial", &[yes, ("typed", "DISMISS")]),
        case("/admin/jobs", "/admin/jobs/retry", "jobs-failed", &[("did", BOB), ("depth", "member")]),
        case("/admin/jobs", "/admin/jobs/scope-check", "jobs-cleanup", &[]),
        case("/admin/jobs", "/admin/jobs/scope-rebuild", "jobs-cleanup", &[yes, ("typed", "REBUILD")]),
        case("/admin/problems", "/admin/problems/replay", "problems-records", &[("id", "1-0")]),
        case("/admin/problems", "/admin/problems/dismiss", "problems-records", &[("id", "1-0"), yes]),
        case("/admin/problems", "/admin/problems/sweep", "problems-records", &[yes]),
        case("/admin/communities", "/admin/communities/switch", "refract-switch", &[("enabled", "false"), yes]),
        case("/admin/communities", "/admin/communities/save", "refract-list", &[("name", "community-b"), ("tier", "1"), ("pds_patterns", "*.b.example"), ("appview_network", "example"), ("enabled", "on")]),
        case("/admin/communities", "/admin/communities/toggle", "refract-list", &[("name", "community-a"), yes]),
        case("/admin/communities", "/admin/communities/remove", "refract-list", &[("name", "community-a"), yes]),
        case("/admin/communities/pending", "/admin/communities/keep", "pending-list", &[("scope", "feature"), ("keep", "true")]),
        case("/admin/communities/accounts", "/admin/communities/accounts/add", "account-add", &[("input", CAROL)]),
        case(&account, "/admin/communities/accounts/check", "account-actions", &[("did", BOB)]),
    ];
    // Removing a kept account lands on the list it was on, the notice at
    // the top.
    cases.push(Case { lands: "/admin/communities/accounts".to_string(), at: Some("account-actions"), ..case(&account, "/admin/communities/accounts/end", "account-actions", &[("did", BOB), yes, ("typed", "bob.example.com")]) });
    for c in &cases {
        returns(&h, &alice, &csrf, c).await;
    }
    // A form with no section, or one that is not an id, returns to the top
    // of its page.
    for at in ["", "Not An Id", "x\"><b>"] {
        let page = post(&alice, &format!("{}/admin/members/resync", h.base), &[("csrf", &csrf), ("did", BOB), ("back", "/admin/members"), ("at", at)]).await;
        assert_eq!(page.status, 303, "{at:?}");
        let id = newest_id(p).await;
        assert_eq!(split_location(&page), (format!("/admin/members?done={id}"), None), "{at:?}");
    }
    // A tampered way back is refused for the action's own page.
    let page = post(&alice, &format!("{}/admin/members/resync", h.base), &[("csrf", &csrf), ("did", BOB), ("back", "https://evil.example/admin"), ("at", "member-list")]).await;
    let id = newest_id(p).await;
    assert_eq!(split_location(&page), (format!("/admin/members?done={id}&at=member-list"), Some("member-list".to_string())));
    // Another operator's command, or an old one, says nothing here.
    sqlx::query("UPDATE admin_commands SET requested_by = $2 WHERE id = $1").bind(id).bind(CAROL).execute(p).await.expect("other");
    let other = get(&alice, &format!("{}/admin/members?done={id}&at=member-list", h.base)).await;
    assert!(!other.body.contains("class=\"notice"), "{}", other.body);
    h.db.drop_db().await;
}

/// What a notice says: the outcome when done; "Not done" and the reason
/// when failed, with the host offer for an operator refused for their
/// server; "Still running" with a link to its progress, which links back.
#[tokio::test]
async fn notices_say_how_it_went() {
    let Some(h) = harness("admin_nav_notices").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/operators", h.base)).await);
    let add = post(&alice, &format!("{}/admin/operators/add", h.base), &[("csrf", &csrf), ("back", "/admin/operators"), ("at", "operator-add"), ("input", BOB), ("note", "bee")]).await;
    let (to, _) = split_location(&add);
    let id = newest_id(p).await;
    // Still running.
    let running = get(&alice, &format!("{}{to}", h.base)).await;
    let section = block(&running.body, "operator-add").expect("section");
    let progress = format!("<a href=\"/admin/commands/{id}?back=%2Fadmin%2Foperators\">See its progress</a>");
    assert!(section.contains("Still running in the background.") && section.contains(&progress), "{section}");
    let command = get(&alice, &format!("{}/admin/commands/{id}?back=%2Fadmin%2Foperators", h.base)).await;
    assert!(command.body.contains("<a class=\"button\" href=\"/admin/operators\">Back to Operators</a>"), "{}", command.body);
    // A tampered way back is not offered.
    let tampered = get(&alice, &format!("{}/admin/commands/{id}?back=https%3A%2F%2Fevil.example%2F", h.base)).await;
    assert!(!tampered.body.contains("evil.example"), "{}", tampered.body);
    // Failed for its host: the reason, and the offer to allow it.
    settle(p, id, "failed", json!({"error": "pds.bob.example is not on the allowed list of servers"})).await;
    let failed = get(&alice, &format!("{}{to}", h.base)).await;
    let section = block(&failed.body, "operator-add").expect("section");
    assert!(section.contains("<p class=\"notice bad\" role=\"alert\">Not done: pds.bob.example is not on the allowed list of servers</p>"), "{section}");
    for f in ["name=\"add_host\" value=\"yes\"", &format!("name=\"input\" value=\"{BOB}\""), "name=\"note\" value=\"bee\"", "name=\"at\" value=\"operator-add\"", "name=\"back\" value=\"/admin/operators\""] {
        assert!(section.contains(f), "{f}: {section}");
    }
    // Done: the outcome in words.
    settle(p, id, "done", json!({"status": "added", "host": "pds.bob.example"})).await;
    let done = get(&alice, &format!("{}{to}", h.base)).await;
    assert!(block(&done.body, "operator-add").expect("section").contains("<p class=\"notice\" role=\"status\">Added.</p>"), "{}", done.body);
    // The command page's own offer comes back to Operators too.
    settle(p, id, "failed", json!({"error": "pds.bob.example is not on the allowed list of servers"})).await;
    let page = get(&alice, &format!("{}/admin/commands/{id}", h.base)).await;
    let offer = post_forms(&page.body).into_iter().find(|(a, _, _)| a == "/admin/operators/add").expect("offer");
    assert_eq!((offer.1.as_deref(), field(&offer.2, "at").as_deref()), (Some("/admin/operators"), Some("operator-add")));
    h.db.drop_db().await;
}

/// Restart is a full navigation: its command page links back to where it
/// was asked.
#[tokio::test]
async fn restart_links_back() {
    let Some(h) = harness_supervised("admin_nav_restart").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/settings", h.base)).await);
    let done = post(&alice, &format!("{}/admin/restart", h.base), &[("csrf", &csrf), ("back", "/admin/members?page=2"), ("confirm", "yes")]).await;
    assert_eq!(done.status, 303, "{}", done.body);
    let id = newest_id(h.pool()).await;
    let (to, fragment) = split_location(&done);
    assert_eq!((to.as_str(), fragment), (format!("/admin/commands/{id}?back=%2Fadmin%2Fmembers%3Fpage%3D2").as_str(), None));
    let page = get(&alice, &format!("{}{to}", h.base)).await;
    assert!(page.body.contains("href=\"/admin/members?page=2\">Back to Members</a>"), "{}", page.body);
    h.db.drop_db().await;
}

/// Adding an account lands on its page once its check has run.
#[tokio::test]
async fn an_added_account_lands_on_its_page() {
    let Some(h) = returns_harness_waiting("admin_nav_created").await else {
        return;
    };
    let p = h.pool().clone();
    let alice = complete_setup(&h, ALICE).await;
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/communities/accounts", h.base)).await);
    // The executor's part: the check runs and makes the row.
    let runner = tokio::spawn(async move {
        loop {
            let queued: Option<i64> = sqlx::query_scalar("SELECT id FROM admin_commands WHERE command = 'refract check' AND state = 'queued'").fetch_optional(&p).await.expect("q");
            if let Some(id) = queued {
                sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source) VALUES ($1, 'community-a', 'community-a.example', 'candidate', 'admin')")
                    .bind(BOB)
                    .execute(&p)
                    .await
                    .expect("row");
                settle(&p, id, "done", json!({})).await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let added = post(&alice, &format!("{}/admin/communities/accounts/add", h.base), &[("csrf", &csrf), ("back", "/admin/communities/accounts"), ("at", "account-add"), ("input", BOB)]).await;
    runner.await.expect("runner");
    assert_eq!(added.status, 303, "{}", added.body);
    let id = newest_id(h.pool()).await;
    let account = menu::account_href(BOB);
    assert_eq!(split_location(&added), (format!("{account}?done={id}"), None));
    let page = get(&alice, &format!("{}{account}?done={id}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let top = &page.body[page.body.find("<p class=\"eyebrow\">").expect("eyebrow")..page.body.find("<h1>").expect("h1")];
    assert!(top.contains("<p class=\"notice\" role=\"status\">"), "{top}");
    h.db.drop_db().await;
}

/// The refusals before a handler runs say what happened and lead back to
/// the page the form was on; for the script, only a notice for its
/// section. Nothing is done.
#[tokio::test]
async fn refusals_lead_back() {
    let Some(h) = harness("admin_nav_refusals").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/members", h.base)).await);
    let add = format!("{}/admin/members/add", h.base);
    let from = format!("https://{HOST}/admin/members?page=2");
    let send = |form: Vec<(&'static str, String)>, target: bool| {
        let mut req = alice.http.post(&add).header("referer", &from).form(&form);
        if target {
            req = req.header("x-prism-target", "member-add");
        }
        alice.send(req)
    };
    let back = "<a class=\"button secondary\" href=\"/admin/members?page=2\">Back</a>";
    // Out of date.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let stale = send(vec![("csrf", "nope".to_string()), ("input", CAROL.to_string())], false).await;
    assert!(stale.status == 403 && stale.body.contains("Not done") && stale.body.contains(back), "{}", stale.body);
    let fragment = send(vec![("csrf", "nope".to_string()), ("input", CAROL.to_string())], true).await;
    assert_eq!((fragment.status, fragment.body.as_str()), (403, "<p class=\"notice bad\" role=\"alert\">This form is out of date. Reload the page and try again.</p>"));
    assert_eq!(fragment.headers.get("x-prism-section").and_then(|v| v.to_str().ok()), Some("member-add"));
    // Too fast.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let first = send(vec![("csrf", csrf.clone()), ("input", "not a handle!".to_string())], false).await;
    assert_ne!(first.status, 429, "{}", first.body);
    let fast = send(vec![("csrf", csrf.clone()), ("input", CAROL.to_string())], false).await;
    assert!(fast.status == 429 && fast.body.contains("Slow down") && fast.body.contains(back) && retry_after(&fast).is_some(), "{}", fast.body);
    let fast = send(vec![("csrf", csrf.clone()), ("input", CAROL.to_string())], true).await;
    assert_eq!((fast.status, fast.body.as_str()), (429, "<p class=\"notice bad\" role=\"alert\">Too many requests in a short time. Wait a moment and try again.</p>"));
    assert!(retry_after(&fast).is_some());
    assert_eq!(fast.headers.get("x-prism-section").and_then(|v| v.to_str().ok()), Some("member-add"));
    // The account could not be confirmed.
    h.identity.fail.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let unsure = send(vec![("csrf", csrf.clone()), ("input", CAROL.to_string())], false).await;
    assert!(unsure.status == 503 && unsure.body.contains("Try again") && unsure.body.contains(back), "{}", unsure.body);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let unsure = send(vec![("csrf", csrf.clone()), ("input", CAROL.to_string())], true).await;
    assert_eq!((unsure.status, unsure.body.as_str()), (503, "<p class=\"notice bad\" role=\"alert\">Prism could not confirm your account just now; try again.</p>"));
    h.identity.fail.store(false, Ordering::SeqCst);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, 0);
    h.db.drop_db().await;
}

/// No dead ends: every page of this admin a signed-in page links to
/// answers with a page that has a way on (the sidebar, a trail or a link),
/// one level of paging included.
#[tokio::test]
async fn no_dead_ends() {
    let Some(h) = returns_harness("admin_nav_crawl").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    sqlx::query("INSERT INTO members (did, source) VALUES ($1, 'admin')").bind(BOB).execute(p).await.expect("member");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source) VALUES ($1, 'community-a', 'community-a.example', 'restored', 'admin')")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    sqlx::query("INSERT INTO admin_commands (command, args, requested_by) VALUES ('resync', '{}', $1)").bind(ALICE).execute(p).await.expect("command");
    let mut seen = std::collections::BTreeSet::new();
    let mut queue: std::collections::VecDeque<String> = MENU.iter().flat_map(|(_, ids)| ids.iter().map(|i| i.page().href.to_string())).collect();
    while let Some(path) = queue.pop_front() {
        if !seen.insert(path.clone()) || seen.len() > 150 {
            continue;
        }
        let page = get(&alice, &format!("{}{path}", h.base)).await;
        assert_eq!(page.status, 200, "{path}: {}", page.body);
        assert!(page.body.contains("<nav class=\"sidebar\""), "{path}: no way on");
        let mut rest = page.body.as_str();
        while let Some(at) = rest.find("href=\"/admin") {
            let link = &rest[at + "href=\"".len()..];
            let link = link[..link.find('"').expect("end")].replace("&amp;", "&");
            rest = &rest[at + 6..];
            let link = link.split('#').next().unwrap_or_default().to_string();
            // One level of paging; pages of this admin only.
            let paged = link.contains("page=") && path.contains("page=");
            if menu::locate(&link).is_some() && !paged && !link.starts_with("/admin/static") {
                queue.push_back(link);
            }
        }
    }
    assert!(seen.len() > 30, "{seen:?}");
    // A signed-out page has a way on.
    let anonymous = Browser::new();
    for path in ["/admin/oauth/callback?state=nope", "/admin/nowhere"] {
        let page = anonymous.get(&format!("{}{path}", h.base)).await;
        assert!(page.body.contains("class=\"button secondary\" href=\"/admin"), "{path}: {}", page.body);
    }
    h.db.drop_db().await;
}

/// Send a form that is refused; the page it comes back to.
async fn refused_back(h: &Harness, b: &Browser, action: &str, form: &[(&str, &str)]) -> (String, Page) {
    let page = post(b, &format!("{}{action}", h.base), form).await;
    assert_eq!(page.status, 303, "{action}: {}", page.body);
    let (to, _) = split_location(&page);
    assert!(to.contains("draft="), "{action}: {to}");
    let back = get(b, &format!("{}{to}", h.base)).await;
    assert_eq!(back.status, 200, "{action}: {}", back.body);
    (to, back)
}

/// A refused form comes back on its page as it was typed, its problems in
/// its section and the field at fault marked; nobody else's session sees
/// it.
#[tokio::test]
async fn refused_forms_come_back_as_typed() {
    let Some(h) = returns_harness("admin_nav_drafts").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let csrf = csrf_of(&get(&alice, &format!("{}/admin/members", h.base)).await);
    let before = count(p, "SELECT count(*) FROM admin_commands").await;
    let alert = "<div class=\"banner bad\" role=\"alert\">";
    let mark = " aria-invalid=\"true\"";
    // Members: an account that is not one.
    let (to, back) = refused_back(&h, &alice, "/admin/members/add", &[("csrf", &csrf), ("back", "/admin/members"), ("at", "member-add"), ("input", "not a handle!")]).await;
    let section = block(&back.body, "member-add").expect("section");
    assert!(section.contains(alert) && section.contains("Enter a handle or a DID."), "{section}");
    assert!(section.contains(&format!("name=\"input\" value=\"not a handle!\"{mark}")), "{section}");
    assert_eq!(back.body.matches(alert).count(), 1);
    // The denial form keeps both its fields.
    let (_, back) = refused_back(&h, &alice, "/admin/members/deny", &[("csrf", &csrf), ("back", "/admin/members"), ("at", "member-deny"), ("did", "did:nope"), ("reason", "spam")]).await;
    let section = block(&back.body, "member-deny").expect("section");
    assert!(section.contains(&format!("name=\"did\" value=\"did:nope\"{mark}")) && section.contains("name=\"reason\" value=\"spam\""), "{section}");
    // Labels: a link it cannot read, the label kept.
    let (_, back) = refused_back(&h, &alice, "/admin/labels/add", &[("csrf", &csrf), ("back", "/admin/labels"), ("at", "label-add"), ("subject", "https://example.com/somewhere"), ("val", "nudity")]).await;
    let section = block(&back.body, "label-add").expect("section");
    assert!(section.contains("cannot read that link") && section.contains(&format!("value=\"https://example.com/somewhere\"{mark}")), "{section}");
    assert!(section.contains("<option value=\"nudity\" selected>"), "{section}");
    // Operators: a server name that is not one.
    let (_, back) = refused_back(&h, &alice, "/admin/operators/hosts/add", &[("csrf", &csrf), ("back", "/admin/operators"), ("at", "host-add"), ("pattern", "not a host")]).await;
    assert!(block(&back.body, "host-add").expect("section").contains(&format!("name=\"pattern\" value=\"not a host\"{mark}")), "{}", back.body);
    // The accounts tab.
    let (_, back) = refused_back(&h, &alice, "/admin/communities/accounts/add", &[("csrf", &csrf), ("back", "/admin/communities/accounts"), ("at", "account-add"), ("input", "nope nope")]).await;
    assert!(block(&back.body, "account-add").expect("section").contains(&format!("name=\"input\" value=\"nope nope\"{mark}")), "{}", back.body);
    // A community's edit: only its own card comes back as typed.
    let (_, back) = refused_back(
        &h,
        &alice,
        "/admin/communities/save",
        &[("csrf", &csrf), ("back", "/admin/communities"), ("at", "refract-list"), ("original", "community-a"), ("name", "community-a"), ("tier", "x"), ("pds_patterns", "typed.example")],
    )
    .await;
    let section = block(&back.body, "refract-list").expect("section");
    assert!(section.contains("Tier is 1 or 2.") && section.contains("value=\"typed.example\""), "{section}");
    assert!(section.contains(&format!("<select name=\"tier\"{mark}>")), "{section}");
    assert_eq!(section.matches("value=\"typed.example\"").count(), 1, "{section}");
    // Settings: the value as typed, marked, and nothing saved.
    let (_, back) = refused_back(&h, &alice, "/admin/settings/save", &[("csrf", &csrf), ("back", "/admin/members"), ("at", "settings"), ("community.max_members", "many"), ("version:community.max_members", "0")]).await;
    let section = block(&back.body, "settings").expect("section");
    assert!(section.contains("Nothing was saved.") && section.contains(&format!("name=\"community.max_members\" value=\"many\"{mark}")), "{section}");
    // Nothing changed: said where the form is.
    let limit = field(&get(&alice, &format!("{}/admin/members", h.base)).await.body, "community.max_members").expect("limit");
    let (_, back) = refused_back(&h, &alice, "/admin/settings/save", &[("csrf", &csrf), ("back", "/admin/members"), ("at", "settings"), ("community.max_members", &limit)]).await;
    assert!(block(&back.body, "settings").expect("section").contains("<p class=\"notice\" role=\"status\">Nothing to save.</p>"), "{}", back.body);
    // Indexing: a mode that is not one.
    let (_, back) = refused_back(&h, &alice, "/admin/indexing/switch", &[("csrf", &csrf), ("back", "/admin/indexing"), ("at", "indexing-switch"), ("value", "everything")]).await;
    assert!(block(&back.body, "indexing-switch").expect("section").contains(&format!("<select id=\"public-scope\" name=\"value\"{mark}>")), "{}", back.body);
    assert_eq!(count(p, "SELECT count(*) FROM admin_commands").await, before, "nothing was queued");
    // Another session cannot read the draft; neither can this one with
    // another token.
    sqlx::query("INSERT INTO admin_operators (did, added_by) VALUES ($1, 'cli')").bind(BOB).execute(p).await.expect("bob");
    h.identity.set(BOB, PDS);
    let (bob, _) = sign_in(&h, BOB).await;
    let theirs = get(&bob, &format!("{}{to}", h.base)).await;
    assert!(!theirs.body.contains("not a handle!") && !theirs.body.contains(alert), "{}", theirs.body);
    let forged = get(&alice, &format!("{}/admin/members?draft=00&at=member-add", h.base)).await;
    assert!(!forged.body.contains(alert), "{}", forged.body);
    h.db.drop_db().await;
}
