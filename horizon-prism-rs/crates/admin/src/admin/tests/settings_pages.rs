//! The settings pages over HTTP: every page that holds settings renders
//! them; a saved form queues one `settings set` with only the changed
//! fields and their versions; a value the form refuses, or an unconfirmed
//! typed change, queues nothing; public data off is typed; the restart is
//! refused without a supervisor; the two banners and Home's notice.

use serde_json::{Value, json};

use super::*;
use crate::admin::menu::MENU;
use crate::admin::settings::registry;

type Queued = (String, Value, Option<String>);

async fn queued(pool: &PgPool) -> Vec<Queued> {
    sqlx::query_as("SELECT command, args, requested_by FROM admin_commands ORDER BY id").fetch_all(pool).await.expect("commands")
}

/// A POST past the one-change-a-second limit.
async fn post(b: &Browser, url: &str, form: &[(&str, &str)]) -> Page {
    tokio::time::sleep(Duration::from_millis(1100)).await;
    b.post(url, form).await
}

#[tokio::test]
async fn settings_pages_and_their_forms() {
    let Some(h) = harness("admin_settings_pages").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let p = h.pool();
    let url = |path: &str| format!("{}{path}", h.base);
    // Every page that holds settings.
    let sections = registry::sections(&[]);
    let homes: Vec<(String, &str)> = MENU
        .iter()
        .flat_map(|(_, ids)| ids.iter())
        .filter(|id| sections.iter().any(|s| s.home == **id))
        .map(|id| (id.page().href.to_string(), id.page().name))
        .collect();
    // Labels holds the moderation services; Hidden posts the `[umbrae]`
    // settings; Music its two modules; Verification the trusted verifiers
    // and badges; Communities its two switches; Reveal (Moderation) its
    // request limit; Invites its own.
    assert_eq!(homes.len(), 21);
    for (path, title) in homes {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let page = alice.get(&url(&path)).await;
        assert_eq!(page.status, 200, "{path}: {}", page.body);
        assert!(page.body.contains(title) && page.body.contains("action=\"/admin/settings/save\""), "{path}");
    }
    // Past the ten-pages-a-second limit.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let index = alice.get(&url("/admin/settings")).await;
    assert!(index.body.contains("Set when Prism was installed") && !index.body.contains("What Prism stores") && !index.body.contains("Who can use Prism"), "{}", index.body);
    assert_eq!(alice.get(&url("/admin/settings/installed")).await.status, 200);
    let running = alice.get(&url("/admin/settings/running")).await;
    assert!(running.body.contains("[community]"), "{}", running.body);
    assert_eq!(alice.get(&url("/admin/settings/nowhere")).await.status, 404);

    // A live key, beside an unchanged field: one command with only the
    // change and the form's version, by the operator, through the old
    // group address, which still saves once its page redirects.
    assert_eq!(alice.get(&url("/admin/settings/access")).await.status, 308);
    let page = alice.get(&url("/admin/thread-lens")).await;
    assert!(page.body.contains("name=\"threadlens.access\"") && page.body.contains("Applies at once"), "{}", page.body);
    let csrf = csrf_of(&page);
    let saved = post(&alice, &url("/admin/settings/access"), &[("csrf", &csrf), ("threadlens.access", "members"), ("version:threadlens.access", "0"), ("community.max_members", "1000")]).await;
    assert_eq!(saved.status, 303, "{}", saved.body);
    assert!(saved.headers.get(LOCATION).and_then(|v| v.to_str().ok()).is_some_and(|l| l.starts_with("/admin/thread-lens?done=")));
    assert_eq!(
        queued(p).await.last(),
        Some(&("settings set".to_string(), json!({"changes": [{"key": "threadlens.access", "value": "members", "base_version": 0}]}), Some(ALICE.to_string())))
    );
    let before = queued(p).await.len();
    // A value the form refuses: nothing queued, the problem in words.
    let bad = post(&alice, &url("/admin/settings/private"), &[("csrf", &csrf), ("private_read.max_chain", "500")]).await;
    let shown = refused_page(&alice, &h.base, &bad).await;
    assert!(shown.body.contains("whole number from 1 to 100"), "{}", shown.body);
    // Nothing changed.
    let same = post(&alice, &url("/admin/settings/access"), &[("csrf", &csrf), ("threadlens.access", "signed_in")]).await;
    assert!(refused_page(&alice, &h.base, &same).await.body.contains("Nothing to save."));
    assert_eq!(queued(p).await.len(), before);

    // Typed: turning the fallback on needs ON.
    let form = [("csrf", csrf.as_str()), ("farsight.fallback.enabled", "on")];
    let confirm = post(&alice, &url("/admin/settings/blocks"), &form).await;
    assert_eq!(confirm.status, 200);
    assert!(confirm.body.contains("<code>ON</code>"), "{}", confirm.body);
    let wrong = post(&alice, &url("/admin/settings/blocks"), &[("csrf", &csrf), ("farsight.fallback.enabled", "on"), ("confirm", "yes"), ("typed", "nope")]).await;
    assert_eq!(wrong.status, 400);
    assert_eq!(queued(p).await.len(), before, "an unconfirmed typed change queues nothing");
    let typed = post(&alice, &url("/admin/settings/blocks"), &[("csrf", &csrf), ("farsight.fallback.enabled", "on"), ("confirm", "yes"), ("typed", "on")]).await;
    assert_eq!(typed.status, 303, "{}", typed.body);
    assert_eq!(queued(p).await.last().map(|q| q.1["changes"][0]["key"].clone()), Some(json!("farsight.fallback.enabled")));

    // Public data off: its own command, typed OFF, on Indexing; the old
    // address still takes the confirmed form.
    let confirm = post(&alice, &url("/admin/indexing/switch"), &[("csrf", &csrf), ("value", "kryphocron_only")]).await;
    assert!(confirm.body.contains("<code>OFF</code>") && confirm.body.contains("action=\"/admin/indexing/switch\""), "{}", confirm.body);
    let off = post(&alice, &url("/admin/settings/public-scope"), &[("csrf", &csrf), ("value", "kryphocron_only"), ("confirm", "yes"), ("typed", "OFF")]).await;
    assert_eq!(off.status, 303, "{}", off.body);
    assert_eq!(queued(p).await.last().map(|q| (q.0.clone(), q.1.clone())), Some(("indexing public-scope".to_string(), json!({"value": "kryphocron_only"}))));

    // No supervisor here: the restart is refused and nothing is queued.
    let before = queued(p).await.len();
    let restart = post(&alice, &url("/admin/restart"), &[("csrf", &csrf)]).await;
    assert_eq!(restart.status, 409);
    assert!(restart.body.contains("cannot restart itself"), "{}", restart.body);
    assert_eq!(queued(p).await.len(), before);

    // The banners: a saved restart key not in use yet, then a set-aside one.
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by) VALUES ('retention.tombstone_days', '3', 'cli')").execute(p).await.expect("row");
    let members = alice.get(&url("/admin/members")).await;
    assert!(members.body.contains("Changes waiting for a restart: 1 saved change"), "{}", members.body);
    assert!(!members.body.contains("Restart Prism"), "no restart button without a supervisor");
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by, set_aside) VALUES ('private_read.max_chain', '500', 'cli', '{\"problem\": \"private_read.max_chain must be 1 to 100\"}')")
        .execute(p)
        .await
        .expect("row");
    let members = alice.get(&url("/admin/members")).await;
    assert!(members.body.contains("Some saved settings could not be used: 1 saved setting"), "{}", members.body);
    let index = alice.get(&url("/admin/settings")).await;
    assert!(index.body.contains("must be 1 to 100") && index.body.contains("In use until a restart: 7 days"), "{}", index.body);
    // The setting's own page says both.
    let storage = alice.get(&url("/admin/storage")).await;
    assert!(storage.body.contains("In use until a restart") && storage.body.contains("Use the default (7 days)"), "{}", storage.body);

    // Reset: one change with no value.
    let reset = post(&alice, &url("/admin/settings/reset"), &[("csrf", &csrf), ("key", "retention.tombstone_days"), ("version", "1")]).await;
    assert_eq!(reset.status, 303, "{}", reset.body);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "retention.tombstone_days", "reset": true, "base_version": 1}]})));

    // app.toml changed under a saved value: Home says so, and the page
    // offers to keep it or take the file's.
    sqlx::query("UPDATE operator_settings SET file_notice = true, file_value = '{\"value\": 9, \"explicit\": true}' WHERE key = 'retention.tombstone_days'")
        .execute(p)
        .await
        .expect("notice");
    let home = alice.get(&url("/admin")).await;
    assert!(home.body.contains("app.toml now says 9 days; your saved value 3 days still applies."), "{}", home.body);
    let storage = alice.get(&url("/admin/storage")).await;
    assert!(storage.body.contains("Keep my value") && storage.body.contains("Use the file's value"), "{}", storage.body);
    let keep = post(&alice, &url("/admin/settings/keep"), &[("csrf", &csrf), ("key", "retention.tombstone_days"), ("version", "1")]).await;
    assert_eq!(keep.status, 303, "{}", keep.body);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "retention.tombstone_days", "value": 3, "base_version": 1}]})));

    // The storage budget is not set by default: an empty field is no
    // change, a size is saved in bytes, and emptying a saved size saves
    // "not set" (null).
    let storage = alice.get(&url("/admin/storage")).await;
    assert!(storage.body.contains("name=\"storage.budget_bytes\"") && storage.body.contains("not set"), "{}", storage.body);
    let unchanged = post(&alice, &url("/admin/settings/save"), &[("csrf", &csrf), ("storage.budget_bytes", "")]).await;
    assert!(refused_page(&alice, &h.base, &unchanged).await.body.contains("Nothing to save."));
    // Through the old group address, which still saves once it redirects.
    assert_eq!(alice.get(&url("/admin/settings/storage")).await.status, 308);
    let sized = post(&alice, &url("/admin/settings/storage"), &[("csrf", &csrf), ("storage.budget_bytes", "900"), ("version:storage.budget_bytes", "0")]).await;
    assert_eq!(sized.status, 303, "{}", sized.body);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "storage.budget_bytes", "value": 966_367_641_600u64, "base_version": 0}]})));
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by) VALUES ('storage.budget_bytes', '966367641600', 'cli')").execute(p).await.expect("row");
    let storage = alice.get(&url("/admin/storage")).await;
    assert!(storage.body.contains("900 GB") && storage.body.contains("Use the default (not set)"), "{}", storage.body);
    let emptied = post(&alice, &url("/admin/settings/save"), &[("csrf", &csrf), ("storage.budget_bytes", " "), ("version:storage.budget_bytes", "1")]).await;
    assert_eq!(emptied.status, 303, "{}", emptied.body);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "storage.budget_bytes", "value": null, "base_version": 1}]})));
    // A forged form changes nothing.
    let before = queued(p).await.len();
    let forged = post(&alice, &url("/admin/settings/access"), &[("csrf", "forged"), ("threadlens.access", "members")]).await;
    assert_eq!(forged.status, 403);
    assert_eq!(queued(p).await.len(), before);
    h.db.drop_db().await;
}

/// A file change under a Communities setting links to the Communities page,
/// which offers to keep the saved value, and keeping it queues the same value.
#[tokio::test]
async fn a_communities_file_change_links_to_its_page() {
    let Some(h) = harness("admin_settings_communities_notice").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let p = h.pool();
    let url = |path: &str| format!("{}{path}", h.base);
    sqlx::query(
        "INSERT INTO operator_settings (key, value, updated_by, file_notice, file_value) \
         VALUES ('refract.enabled', 'true', 'cli', true, '{\"value\": false, \"explicit\": true}')",
    )
    .execute(p)
    .await
    .expect("row");
    let home = alice.get(&url("/admin")).await;
    assert!(home.body.contains("href=\"/admin/communities#refract-switch\""), "{}", home.body);
    assert!(!home.body.contains("href=\"/admin/settings/communities\""), "{}", home.body);
    let page = alice.get(&url("/admin/communities")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(page.body.contains("app.toml now says off") && page.body.contains("Keep the saved value"), "{}", page.body);
    let csrf = csrf_of(&page);
    let keep = post(&alice, &url("/admin/settings/keep"), &[("csrf", &csrf), ("key", "refract.enabled"), ("version", "1")]).await;
    assert_eq!(keep.status, 303, "{}", keep.body);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "refract.enabled", "value": true, "base_version": 1}]})));
    h.db.drop_db().await;
}

/// Who may show "live now" takes a handle or a DID first on each line: a
/// handle is saved as its DID, with the line's sites; the page shows each
/// account as "handle · DID", or "handle not found · DID"; saving those
/// lines back is nothing to save; an unknown handle or a bad site is
/// refused, naming the line, with the box as typed.
#[tokio::test]
async fn live_now_takes_handles() {
    let Some(h) = harness("admin_live_now_handles").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let streamer = "did:plc:examplestreameraaaaaaaaa";
    let other = "did:plc:exampleotheraaaaaaaaaaaa";
    h.identity.handles.lock().expect("lock").insert("streamer.example.com".to_string(), streamer.to_string());
    crate::hydration::testing::actor(p, streamer, "streamer.example.com", "Streamer").await;
    let apps = "/admin/apps";
    let page = alice.get(&url(apps)).await;
    assert!(page.body.contains("name=\"unspecced.live_now\""), "{}", page.body);
    let csrf = csrf_of(&page);
    let save = |text: String| {
        let (alice, csrf, url) = (&alice, csrf.clone(), url("/admin/settings/save"));
        async move { post(alice, &url, &[("csrf", &csrf), ("back", apps), ("at", "settings"), ("unspecced.live_now", &text)]).await }
    };

    // A handle line and a DID line: both saved as DIDs with their sites.
    let saved = save(format!("@Streamer.example.com twitch.tv YouTube.com\n{other} kick.com")).await;
    assert_eq!(saved.status, 303, "{}", saved.body);
    let value = json!([{"did": streamer, "domains": ["twitch.tv", "youtube.com"]}, {"did": other, "domains": ["kick.com"]}]);
    assert_eq!(queued(p).await.last().map(|q| q.1.clone()), Some(json!({"changes": [{"key": "unspecced.live_now", "value": value, "base_version": 0}]})));

    // Saved: the box and the current value show the handle with the DID
    // beside it, "handle not found · DID" where none checks out.
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by) VALUES ('unspecced.live_now', $1, 'cli')").bind(&value).execute(p).await.expect("row");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let shown = alice.get(&url(apps)).await;
    let lines = format!("streamer.example.com · {streamer} twitch.tv youtube.com\nhandle not found · {other} kick.com");
    assert!(shown.body.contains(&format!("spellcheck=\"false\">{lines}</textarea>")), "{}", shown.body);
    assert!(shown.body.contains(&format!("streamer.example.com · {streamer} twitch.tv youtube.com; handle not found · {other} kick.com")), "{}", shown.body);

    // Those lines saved back unchanged: nothing to save, no lookup needed.
    h.identity.handles.lock().expect("lock").clear();
    let before = queued(p).await.len();
    let same = save(lines.clone()).await;
    assert!(refused_page(&alice, &h.base, &same).await.body.contains("Nothing to save."), "{}", same.body);
    assert_eq!(queued(p).await.len(), before);

    // An unknown handle: refused, the line named, the box as typed.
    let typed = format!("{lines}\nnobody.example.com twitch.tv");
    let bad = save(typed.clone()).await;
    assert_eq!(returned_to(&bad), apps);
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("role=\"alert\"") && bad.body.contains("nobody.example.com:") && bad.body.contains("on the line: nobody.example.com twitch.tv"), "{}", bad.body);
    assert!(bad.body.contains(&format!("aria-invalid=\"true\" spellcheck=\"false\">{typed}</textarea>")), "{}", bad.body);
    // A bad site, the same way.
    let typed = format!("{other} kick.com twitch|tv");
    let bad = refused_page(&alice, &h.base, &save(typed.clone()).await).await;
    assert!(bad.body.contains(&format!("twitch|tv is not a site: {typed}")), "{}", bad.body);
    assert!(bad.body.contains(&format!("aria-invalid=\"true\" spellcheck=\"false\">{typed}</textarea>")), "{}", bad.body);
    assert_eq!(queued(p).await.len(), before);
    h.db.drop_db().await;
}
