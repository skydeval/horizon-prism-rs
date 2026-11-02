//! The moderation services on the admin pages: the Labels page's card for
//! each, the Health check, and Look up's labels with their source.

use super::*;
use crate::admin::health::HealthInputs;
use crate::moderation::subscriber::{Connection, Statuses};

const SERVICE: &str = "did:plc:mmmmmmmmmmmmmmmmmmmmmmmm";

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

#[tokio::test]
async fn labels_health_and_look_up_show_the_services() {
    let statuses = Statuses::new(&[SERVICE.to_string()]);
    let inputs = HealthInputs { moderation: Some(statuses.clone()), ..HealthInputs::default() };
    let Some(h) = harness_full("admin_moderation_pages", quick(), true, inputs).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    crate::moderation::sources::sync(p, &[SERVICE.to_string()]).await.expect("bind");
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
        "Label stream</span><span class=\"v\">connected",
        "Last position read</span><span class=\"v\">7",
        "Behind by</span><span class=\"v\">3 s",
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

    // Look up: each label with its source, the service's not removable
    // here, and whether the account is taken down.
    let look = get(&alice, &url(&format!("/admin/lookup?q={CAROL}"))).await;
    assert_eq!(look.status, 200, "{}", look.body);
    for text in [
        "<th class=\"name\">Source</th>",
        &format!("<td class=\"name\"><code>{SERVICE}</code></td>"),
        "<td class=\"name\">This Prism</td>",
        "Taken down here</span><span class=\"v\">yes, by the moderation service",
    ] {
        assert!(look.body.contains(text), "{text}: {}", look.body);
    }
    assert_eq!(look.body.matches("Remove…").count(), 1, "only the operator's own label: {}", look.body);
    h.db.drop_db().await;
}
