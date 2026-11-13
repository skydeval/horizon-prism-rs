//! The moderation services on the admin pages: the Labels page's card for
//! each, the Health check, and Look up's labels with their source.

use super::*;
use crate::admin::health::HealthInputs;
use crate::moderation::subscriber::{Connection, Role, Statuses};

const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";
const KRYPHOCRON: &str = "did:web:private-labeler.example";

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

#[tokio::test]
async fn labels_health_and_look_up_show_the_services() {
    let statuses = Statuses::new(&[(SERVICE.to_string(), Role::Public)]);
    let inputs = HealthInputs { moderation: Some(statuses.clone()), ..HealthInputs::default() };
    let Some(h) = harness_full("admin_moderation_pages", quick(), true, inputs).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    crate::moderation::sources::sync(p, &crate::moderation::sources::public(&[SERVICE])).await.expect("bind");
    for (uri, val, verified) in [(CAROL, "!takedown", true), (format!("at://{CAROL}/app.bsky.feed.post/3kp").as_str(), "!hide", false)] {
        sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, $3, false, now(), $4, 7)")
            .bind(SERVICE)
            .bind(uri)
            .bind(val)
            .bind(verified)
            .execute(p)
            .await
            .expect("label");
    }
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'porn')").bind(CAROL).execute(p).await.expect("label");
    statuses.set_for_tests(SERVICE, |s| {
        s.connection = Connection::Connected;
        s.disconnected_since = None;
        s.behind_since = None;
        s.last_seq = Some(7);
        s.lag_secs = Some(3);
        s.dropped = 2;
    });

    // Labels: the service's card above the operator's own labels.
    let labels = get(&alice, &url("/admin/labels")).await;
    assert_eq!(labels.status, 200, "{}", labels.body);
    let body = &labels.body;
    let card = body.find("<h2>Moderation services</h2>").expect("the card");
    assert!(card < body.find("<h2>Labels in use</h2>").expect("labels"), "above Labels in use");
    for text in [
        &format!("<code>{SERVICE}</code>"),
        "<h3>Public moderation services</h3>",
        "Label stream</span><span class=\"v\">connected",
        "Stream head</span><span class=\"v\">at its head",
        "Last position read</span><span class=\"v\">7",
        "Newest label's age at the last read</span><span class=\"v\">3 s",
        "Labels in force</span><span class=\"v\">1",
        "Signature did not verify</span><span class=\"v\">1 (1 in the last 24 hours)",
        "Dropped since the start</span><span class=\"v\">2",
    ] {
        assert!(body.contains(text), "{text}: {body}");
    }

    // Health: an unverified label in the last day fails the check, linked
    // to Labels; so does a stuck stream.
    let health = get(&alice, &url("/admin/health")).await;
    assert!(health.body.contains("Moderation labels") && health.body.contains("sent a label whose signature did not verify in the last 24 hours."), "{}", health.body);
    sqlx::query("DELETE FROM external_labels WHERE NOT verified").execute(p).await.expect("delete");
    let health = get(&alice, &url("/admin/health")).await;
    assert!(health.body.contains("Every moderation service&#39;s label stream is working.") || health.body.contains("Every moderation service&#x27;s label stream is working."), "{}", health.body);
    statuses.set_for_tests(SERVICE, |s| s.connection = Connection::Stuck { cursor: 7 });
    let health = get(&alice, &url("/admin/health")).await;
    assert!(health.body.contains("is stuck at cursor 7"), "{}", health.body);
    let stuck = get(&alice, &url("/admin/labels")).await;
    assert!(stuck.body.contains("stuck at cursor 7: a frame does not decode"), "{}", stuck.body);
    statuses.set_for_tests(SERVICE, |s| s.connection = Connection::Connected);

    // The takedowns, read from their table: one in force, one waiting on
    // its PDS (not a fault), one abandoned with its error; then one in work
    // for two hours that is not waiting fails Health.
    for (subject, state, waiting, error) in [
        (format!("at://{CAROL}/app.bsky.feed.post/3kin"), "active", false, None),
        (format!("at://{CAROL}/app.bsky.feed.post/3kwait"), "restoring", true, Some("RecordNotFound")),
        (format!("at://{CAROL}/app.bsky.feed.post/3kgave"), "abandoned", false, Some("repo inactive (takendown)")),
    ] {
        sqlx::query(
            "INSERT INTO takedowns (subject, state, waiting_since, last_error, changed_at) \
             VALUES ($1, $2, CASE WHEN $3 THEN now() END, $4, now() - interval '2 hours')",
        )
        .bind(subject)
        .bind(state)
        .bind(waiting)
        .bind(error)
        .execute(p)
        .await
        .expect("takedown");
    }
    let labels = get(&alice, &url("/admin/labels")).await;
    for text in [
        "<h3>Takedowns</h3>",
        "In force</span><span class=\"v\">1",
        "Restoring</span><span class=\"v\">1",
        "Waiting on the PDS</span><span class=\"v\">1",
        "Restores abandoned, last 24 hours</span><span class=\"v\">1",
        "3kgave",
        "repo inactive (takendown)",
    ] {
        assert!(labels.body.contains(text), "{text}: {}", labels.body);
    }
    let health = get(&alice, &url("/admin/health")).await;
    assert!(!health.body.contains("removing or restoring for over an hour"), "waiting on a PDS is not a fault: {}", health.body);
    sqlx::query("UPDATE takedowns SET waiting_since = NULL WHERE state = 'restoring'").execute(p).await.expect("not waiting");
    let health = get(&alice, &url("/admin/health")).await;
    assert!(health.body.contains("1 takedown has been removing or restoring for over an hour."), "{}", health.body);
    assert!(labels.body.contains("Failing over an hour</span><span class=\"v\">0"), "{}", labels.body);
    // Waiting on its PDS again, its latest attempt failed in Prism: failing,
    // counted once, on the card and in Health.
    sqlx::query("UPDATE takedowns SET waiting_since = now(), last_answer = 'failed', attempts = 4 WHERE state = 'restoring'").execute(p).await.expect("failing");
    let failing = "1 takedown removing or restoring for over an hour failed in Prism on its latest attempt.";
    let health = get(&alice, &url("/admin/health")).await;
    assert!(health.body.contains(failing), "{}", health.body);
    assert!(!health.body.contains("has been removing or restoring for over an hour"), "counted once: {}", health.body);
    let labels = get(&alice, &url("/admin/labels")).await;
    assert!(labels.body.contains("Failing over an hour</span><span class=\"v\">1"), "{}", labels.body);
    // Under an hour in its state, or answered otherwise since: not failing.
    sqlx::query("UPDATE takedowns SET changed_at = now() - interval '50 minutes' WHERE state = 'restoring'").execute(p).await.expect("young");
    let health = get(&alice, &url("/admin/health")).await;
    assert!(!health.body.contains(failing), "{}", health.body);
    sqlx::query("UPDATE takedowns SET changed_at = now() - interval '2 hours', last_answer = 'not_found' WHERE state = 'restoring'").execute(p).await.expect("answered");
    let health = get(&alice, &url("/admin/health")).await;
    assert!(!health.body.contains(failing) && !health.body.contains("for over an hour"), "{}", health.body);
    sqlx::query("DELETE FROM takedowns").execute(p).await.expect("clear");

    // Look up: each label with its source, the service's not removable
    // here, and whether the account is taken down.
    let look = get(&alice, &url(&format!("/admin/lookup?q={CAROL}"))).await;
    assert_eq!(look.status, 200, "{}", look.body);
    for text in [
        "<th class=\"name\">Source</th>",
        &format!("<td class=\"name\"><code>{SERVICE}</code><br><span class=\"muted\">public</span></td>"),
        "<td class=\"name\">This Prism</td>",
        "Taken down here</span><span class=\"v\">yes, by the moderation service",
    ] {
        assert!(look.body.contains(text), "{text}: {}", look.body);
    }
    assert_eq!(look.body.matches("Remove…").count(), 1, "only the operator's own label: {}", look.body);
    h.db.drop_db().await;
}

/// With only a kryphocron service configured: its own group on Labels, the
/// Takedowns card shown with nothing stored and split by subject kind, its
/// refused connect, how long it has been behind and its misrouted labels;
/// its own Health check; and Look up naming its role.
#[tokio::test]
async fn a_kryphocron_service_stands_apart() {
    let statuses = Statuses::new(&[(KRYPHOCRON.to_string(), Role::Kryphocron)]);
    let inputs = HealthInputs { moderation: Some(statuses.clone()), ..HealthInputs::default() };
    let Some(h) = harness_full("admin_moderation_kryphocron", quick(), true, inputs).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    crate::moderation::sources::sync(p, &[(KRYPHOCRON.to_string(), Role::Kryphocron)]).await.expect("bind");

    let labels = get(&alice, &url("/admin/labels")).await;
    assert_eq!(labels.status, 200, "{}", labels.body);
    for text in ["<h3>Takedowns</h3>", "<h3>Kryphocron moderation services</h3>", "In force</span><span class=\"v\">0 (0 on kryphocron records)"] {
        assert!(labels.body.contains(text), "{text}: {}", labels.body);
    }
    assert!(!labels.body.contains("<h3>Public moderation services</h3>"));

    let now = chrono::Utc::now();
    statuses.set_for_tests(KRYPHOCRON, |s| {
        s.connection = Connection::Reconnecting;
        s.disconnected_since = Some(now - chrono::TimeDelta::minutes(6));
        s.behind_since = Some(now - chrono::TimeDelta::minutes(6));
        s.last_error = Some("HTTP error: 401 Unauthorized".into());
        s.dropped = 12;
        s.misrouted = 3;
        s.last_misrouted_at = Some(now);
    });
    let post = format!("at://{CAROL}/tools.kryphocron.feed.postPrivate/3kp");
    sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(&post).execute(p).await.expect("takedown");
    sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ($1, $2, '!takedown', false, now(), true, 7)")
        .bind(KRYPHOCRON)
        .bind(&post)
        .execute(p)
        .await
        .expect("label");
    let labels = get(&alice, &url("/admin/labels")).await;
    for text in [
        "the last connect failed: HTTP error: 401 Unauthorized",
        "Stream head</span><span class=\"v\">behind for 6 minutes",
        "Dropped since the start</span><span class=\"v\">12 dropped, 3 misrouted",
        "Last misrouted label</span>",
        "Labels in force</span><span class=\"v\">1",
        "In force</span><span class=\"v\">1 (1 on kryphocron records)",
    ] {
        assert!(labels.body.contains(text), "{text}: {}", labels.body);
    }

    let health = get(&alice, &url("/admin/health")).await;
    for text in [
        "Kryphocron moderation labels",
        "has not been connected for 6 minutes",
        "sent 3 labels for subjects its list does not take",
        "No moderation service is configured.",
    ] {
        assert!(health.body.contains(text), "{text}: {}", health.body);
    }

    let look = get(&alice, &url(&format!("/admin/lookup?q={CAROL}"))).await;
    assert!(look.body.contains(&format!("<code>{KRYPHOCRON}</code><br><span class=\"muted\">kryphocron</span>")), "{}", look.body);
    h.db.drop_db().await;
}

/// Reveal's moderators take handles or DIDs: a handle is saved as the DID
/// it resolves to; one that does not resolve saves nothing; the page lists
/// the live moderators with their stored handles.
#[tokio::test]
async fn aster_moderators_take_handles_or_dids() {
    let Some(h) = harness("admin_aster_handles").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let moderator = "did:plc:examplemoderatoraaaaaaaa";
    let other = "did:plc:exampleotheraaaaaaaaaaaa";
    h.identity.handles.lock().expect("lock").insert("mod.example.com".to_string(), moderator.to_string());
    crate::hydration::testing::actor(p, moderator, "mod.example.com", "Mod").await;
    let page = alice.get(&url("/admin/modules/aster")).await;
    assert!(page.body.contains("No moderators yet"), "{}", page.body);
    let csrf = csrf_of(&page);
    let last = || async {
        sqlx::query_scalar::<_, Value>("SELECT args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_optional(p).await.expect("commands")
    };

    // An unknown handle: nothing queued, the handle named in the problem.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let bad = alice.post(&url("/admin/settings/save"), &[("csrf", &csrf), ("aster.moderators", "@nobody.example.com"), ("confirm", "yes"), ("typed", "REVEAL")]).await;
    assert_eq!(returned_to(&bad), "/admin/modules/aster");
    let bad = refused_page(&alice, &h.base, &bad).await;
    assert!(bad.body.contains("nobody.example.com:"), "{}", bad.body);
    assert!(last().await.is_none(), "nothing queued");

    // A handle (with @) and a DID: both saved as DIDs, in order.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let both = format!("@Mod.example.com\n{other}");
    let saved = alice.post(&url("/admin/settings/save"), &[("csrf", &csrf), ("aster.moderators", &both), ("confirm", "yes"), ("typed", "REVEAL")]).await;
    assert_eq!(saved.status, 303, "{}", saved.body);
    assert_eq!(
        last().await,
        Some(json!({"changes": [{"key": "aster.moderators", "value": [moderator, other], "base_version": 0}]}))
    );

    // The page lists the live moderators, by stored handle where known.
    h.live.update(|v| v.aster_moderators = vec![moderator.to_string(), other.to_string()]);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let listed = alice.get(&url("/admin/modules/aster")).await;
    assert!(listed.body.contains(&format!("<td class=\"name\">mod.example.com</td><td class=\"text\"><div class=\"cell-text\"><code>{moderator}</code>")), "{}", listed.body);
    assert!(listed.body.contains(&format!("not known here</span></td><td class=\"text\"><div class=\"cell-text\"><code>{other}</code>")), "{}", listed.body);

    // Saved, the box shows the list by stored handle, the DID where none
    // is stored; saving that box back is no change, and needs no lookup.
    sqlx::query("INSERT INTO operator_settings (key, value, updated_by) VALUES ('aster.moderators', $1, 'cli')")
        .bind(json!([moderator, other]))
        .execute(p)
        .await
        .expect("row");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let boxed = alice.get(&url("/admin/modules/aster")).await;
    assert!(boxed.body.contains(&format!("name=\"aster.moderators\" rows=\"4\" spellcheck=\"false\">mod.example.com\n{other}</textarea>")), "{}", boxed.body);
    h.identity.handles.lock().expect("lock").clear();
    let queued = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM admin_commands").fetch_one(p).await.expect("count");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let same = format!("mod.example.com\n{other}");
    let resaved = alice.post(&url("/admin/settings/save"), &[("csrf", &csrf), ("aster.moderators", &same)]).await;
    assert!(refused_page(&alice, &h.base, &resaved).await.body.contains("Nothing to save."), "{}", resaved.body);
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM admin_commands").fetch_one(p).await.expect("count"), queued);
    h.db.drop_db().await;
}

/// Reveal: the page lists the newest reveals, the moderator by stored
/// handle, else DID; the Audit page's Reveal section filters by moderator
/// (DID or handle) and by author.
#[tokio::test]
async fn reveals_show_on_their_page_and_the_audit_log() {
    let Some(h) = harness("admin_reveals").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let moderator = "did:plc:examplemoderatoraaaaaaaa";
    let other = "did:plc:exampleotheraaaaaaaaaaaa";
    crate::hydration::testing::actor(p, moderator, "mod.example.com", "Mod").await;
    let empty = get(&alice, &url("/admin/modules/aster")).await;
    assert!(empty.body.contains("<summary>Recent reveals</summary>") && empty.body.contains("No reveals yet."), "{}", empty.body);
    // Folded at the foot, after the settings.
    assert!(empty.body.find("<h2>Settings</h2>") < empty.body.find("<summary>Recent reveals</summary>"), "{}", empty.body);
    for (viewer, author, rkey, outcome) in [(moderator, CAROL, "3kone", "shown"), (other, BOB, "3ktwo", "withheld"), (moderator, BOB, "3kthree", "not-found")] {
        sqlx::query("INSERT INTO aster_views (viewer_did, subject_uri, author_did, outcome) VALUES ($1, $2, $3, $4)")
            .bind(viewer)
            .bind(format!("at://{author}/app.bsky.feed.post/{rkey}"))
            .bind(author)
            .bind(outcome)
            .execute(p)
            .await
            .expect("row");
    }
    let page = get(&alice, &url("/admin/modules/aster")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let body = &page.body;
    for (who, rkey, words) in [("mod.example.com", "3kone", "shown"), (other, "3ktwo", "withheld by moderation"), ("mod.example.com", "3kthree", "not found")] {
        assert!(body.contains(&format!("<td class=\"name\">{who}</td>")) && body.contains(&format!("/{rkey}</code>")) && body.contains(&format!("<div class=\"cell-text\">{words}</div>")), "{who} {rkey}: {body}");
    }
    assert!(body.find("3kthree") < body.find("3kone"), "newest first: {body}");
    // Only the last four on the page; the Audit page keeps them all.
    for rkey in ["3kfour", "3kfive"] {
        sqlx::query("INSERT INTO aster_views (viewer_did, subject_uri, author_did, outcome) VALUES ($1, $2, $3, 'shown')")
            .bind(moderator)
            .bind(format!("at://{BOB}/app.bsky.feed.post/{rkey}"))
            .bind(BOB)
            .execute(p)
            .await
            .expect("row");
    }
    let page = get(&alice, &url("/admin/modules/aster")).await;
    assert!(page.body.contains("/3kfive</code>") && page.body.contains("/3ktwo</code>") && !page.body.contains("/3kone</code>"), "{}", page.body);
    let audit = get(&alice, &url("/admin/audit")).await;
    assert!(audit.body.contains("/3kone</code>"), "{}", audit.body);
    assert!(audit.body.contains("<h2 id=\"reveal\">Reveal</h2>") && audit.body.contains("3ktwo"), "{}", audit.body);
    for (query, shown, hidden) in [
        ("moderator=mod.example.com", &["3kone", "3kthree"][..], &["3ktwo"][..]),
        (&format!("moderator={other}"), &["3ktwo"], &["3kone", "3kthree"]),
        (&format!("author={BOB}"), &["3ktwo", "3kthree"], &["3kone"]),
        (&format!("moderator={moderator}&author={BOB}"), &["3kthree"], &["3kone", "3ktwo"]),
    ] {
        let page = get(&alice, &url(&format!("/admin/audit?{query}"))).await;
        let section = &page.body[page.body.find("<h2 id=\"reveal\">").expect("section")..];
        for s in shown {
            assert!(section.contains(&format!("/{s}</code>")), "{query}: {s} in {section}");
        }
        for s in hidden {
            assert!(!section.contains(&format!("/{s}</code>")), "{query}: {s} not in {section}");
        }
    }
    h.db.drop_db().await;
}
