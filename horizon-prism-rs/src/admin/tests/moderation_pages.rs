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

    // Look up: a card for the service after this Prism's, its labels with
    // their states and not removable here, and whether the account is
    // taken down.
    let look = get(&alice, &url(&format!("/admin/lookup?q={CAROL}"))).await;
    assert_eq!(look.status, 200, "{}", look.body);
    let labels = &look.body[look.body.find("<h2>Labels</h2>").expect("labels")..];
    let service = &labels[labels.find(&format!("<p class=\"muted tech\">{SERVICE}</p>")).expect("the service's card")..];
    assert!(labels.find("<h3>This Prism</h3>").expect("this Prism") < labels.len() - service.len(), "this Prism first: {labels}");
    for text in ["Moderation service (public list): its labels are on Prism", "Take down", "In force", "the account"] {
        assert!(service.contains(text), "{text}: {service}");
    }
    assert!(look.body.contains("Taken down here</span><span class=\"v\">yes, by the moderation service"), "{}", look.body);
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
    assert!(look.body.contains(&format!("<p class=\"muted tech\">{KRYPHOCRON}</p>\n<p class=\"muted\">Moderation service (kryphocron list): ")), "{}", look.body);
    h.db.drop_db().await;
}
