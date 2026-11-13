//! Look up's label cards over HTTP: one card per labeler in its order, each
//! label's state, and Remove only on this Prism's own labels in force.

use super::*;

/// A page past the ten-pages-a-second limit.
async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

const LABELER: &str = "did:plc:examplelabeler000000000a";

/// The text of the card whose heading is `name`, up to the next card.
fn card<'a>(body: &'a str, name: &str) -> &'a str {
    let Some(start) = body.find(&format!("<h3>{name}</h3>")) else {
        return "";
    };
    let rest = &body[start..];
    let end = rest[4..].find("<h3>").map_or(rest.len(), |e| e + 4);
    &rest[..end]
}

/// This Prism's labels, a community labeler's, and Refract's omission row:
/// one card each in order, the omission row never shown; each label's
/// state; Remove only on this Prism's labels in force.
#[tokio::test]
async fn cards_one_per_labeler_with_states_and_remove() {
    let Some(h) = harness("admin_lookup_cards").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    crate::test_support::actors::put(p, ALICE, &[("handle", "'alice.example.com'")]).await;
    crate::test_support::actors::put(p, LABELER, &[("display_name", "'Example labeler'")]).await;
    h.identity.set(BOB, PDS);
    let post = format!("at://{BOB}/app.bsky.feed.post/3kpost");
    sqlx::query("INSERT INTO labels (subject, val, created_at) VALUES ($1, 'porn', now() - interval '2 days')").bind(BOB).execute(p).await.expect("label");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(&post).execute(p).await.expect("label");
    // A label removed here, and one removed and added again.
    for (subject, val) in [(BOB, "sexual"), (BOB, "porn")] {
        sqlx::query("INSERT INTO admin_commands (command, args, state, finished_at, requested_by) VALUES ('label remove', $1, 'done', now() - interval '1 day', $2)")
            .bind(json!({"subject": subject, "val": val}))
            .bind(ALICE)
            .execute(p)
            .await
            .expect("removed");
    }
    // Removed long ago: forgotten.
    sqlx::query("INSERT INTO admin_commands (command, args, state, finished_at) VALUES ('label remove', $1, 'done', now() - interval '40 days')")
        .bind(json!({"subject": BOB, "val": "graphic-media"}))
        .execute(p)
        .await
        .expect("old removal");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source, since) VALUES ($1, 'community-a', 'pds.community-a.example', 'restored', 'admin', now())")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    for (subject, val, exp, verified) in [(BOB, "!hide", None, false), (BOB, "spam", Some("2026-01-01T00:00:00Z"), true), (BOB, "!refract-absent", None, true), (post.as_str(), "rude", None, true)] {
        sqlx::query("INSERT INTO refract_labels (labeler_did, subject, val, did, cts, exp, gone, verified) VALUES ($1, $2, $3, $4, now(), $5::timestamptz, false, $6)")
            .bind(LABELER)
            .bind(subject)
            .bind(val)
            .bind(BOB)
            .bind(exp)
            .bind(verified)
            .execute(p)
            .await
            .expect("refract label");
    }

    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let prism = card(labels, "This Prism");
    let community = card(labels, "Example labeler");
    assert!(labels.find("<h3>This Prism</h3>") < labels.find("<h3>Example labeler</h3>"), "this Prism first: {labels}");
    assert!(prism.contains("did:web:prism.example.com") && prism.contains("!takedown and !hide are enforced"), "{prism}");
    for text in ["the account", "Porn", "In force", "a post", &post, "Nudity (not sexual)", "Removed here", "by alice.example.com", "Sexually suggestive"] {
        assert!(prism.contains(text), "{text}: {prism}");
    }
    assert!(!prism.contains("graphic-media"), "a removal past 30 days is forgotten: {prism}");
    assert_eq!(prism.matches(">porn</span>").count(), 1, "removed and added again: in force only: {prism}");
    // Remove on the two labels in force, nowhere else.
    assert_eq!(prism.matches("action=\"/admin/labels/remove\"").count(), 2, "{prism}");
    assert_eq!(labels.matches("action=\"/admin/labels/remove\"").count(), 2, "{labels}");
    assert!(community.contains(LABELER) && community.contains("Community labeler (community-a), read by Refract."), "{community}");
    for text in ["Signature did not verify", "Expired 2026-01-01 00:00 UTC", "a post", "rude"] {
        assert!(community.contains(text), "{text}: {community}");
    }
    assert!(!labels.contains("!refract-absent"), "{labels}");

    // A post looked up: its own labels say "this post"; the record card no
    // longer lists them.
    let looked = get(&alice, &format!("{}/admin/lookup?q={}", h.base, url::form_urlencoded::byte_serialize(post.as_bytes()).collect::<String>())).await;
    assert_eq!(looked.status, 200, "{}", looked.body);
    assert!(card(&looked.body, "This Prism").contains("this post"), "{}", looked.body);
    assert!(!looked.body.contains("Its labels"), "{}", looked.body);

    // An account with no labels anywhere: no card, a line saying so.
    h.identity.set(CAROL, PDS);
    let carol = get(&alice, &format!("{}/admin/lookup?q={CAROL}", h.base)).await;
    assert!(carol.body.contains("No labels on this account or its posts.") && !carol.body.contains("<h3>This Prism</h3>"), "{}", carol.body);
    h.db.drop_db().await;
}

/// The moderation services' cards, after this Prism's: each service's
/// kind in words, a replaying stream named, negations and record versions
/// kept; the label service's and the kryphocron source's standing labels
/// carry Remove with `source=service`, another service's none, and this
/// Prism's carry `source=own`; a service row's Remove asks the service.
#[tokio::test]
async fn moderation_services_have_cards_and_the_label_services_remove_asks_it() {
    use crate::admin::health::HealthInputs;
    use crate::moderation::subscriber::{Role, Statuses};

    const SERVICE: &str = "did:web:labels.example";
    const OTHER: &str = "did:web:other-service.example";
    const KRYPHOCRON: &str = "did:web:private-labeler.example";
    let roles = [(SERVICE.to_string(), Role::Public), (OTHER.to_string(), Role::Public), (KRYPHOCRON.to_string(), Role::Kryphocron)];
    let statuses = Statuses::new(&roles);
    statuses.set_for_tests(OTHER, |s| s.replaying = true);
    let inputs = HealthInputs { moderation: Some(statuses), ..HealthInputs::default() };
    let mut file = test_support::no_auto_join();
    file.moderation.services = vec![SERVICE.to_string(), OTHER.to_string()];
    file.moderation.kryphocron_services = vec![KRYPHOCRON.to_string()];
    file.moderation.label_service = SERVICE.to_string();
    let Some(h) = harness_config("admin_lookup_service_cards", quick(), true, inputs, file).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    crate::moderation::sources::sync(p, &roles).await.expect("bind");
    let post = format!("at://{BOB}/app.bsky.feed.post/3kpost");
    let private = format!("at://{BOB}/tools.kryphocron.feed.postPrivate/3kp");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(BOB).execute(p).await.expect("label");
    for (src, uri, cid, val, neg, verified) in [
        (SERVICE, BOB, "", "porn", false, true),
        (SERVICE, BOB, "", "spam", true, true),
        (SERVICE, post.as_str(), "bafyreiexampleversion0001", "!hide", false, true),
        (SERVICE, post.as_str(), "bafyreiexampleversion0000", "!hide", true, true),
        (OTHER, BOB, "", "!takedown", false, true),
        (KRYPHOCRON, private.as_str(), "", "!hide", false, false),
    ] {
        let age = if cid.ends_with("0000") { "2 days" } else { "1 hour" };
        sqlx::query("INSERT INTO external_labels (src, uri, cid, val, neg, cts, verified, seq) VALUES ($1, $2, $3, $4, $5, now() - $6::interval, $7, 1)")
            .bind(src)
            .bind(uri)
            .bind(cid)
            .bind(val)
            .bind(neg)
            .bind(age)
            .bind(verified)
            .execute(p)
            .await
            .expect("service label");
    }

    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let at = |name: &str| labels.find(&format!("<h3>{name}</h3>")).unwrap_or_else(|| panic!("{name}: {labels}"));
    assert!(at("This Prism") < at(SERVICE) && at(SERVICE) < at(OTHER) && at(OTHER) < at(KRYPHOCRON), "{labels}");

    let prism = card(labels, "This Prism");
    assert_eq!(prism.matches("name=\"source\" value=\"own\"").count(), 1, "{prism}");

    let service = card(labels, SERVICE);
    for text in [
        "Moderation service (public list): Prism sends its labels here; its labels are on Prism&#39;s views.",
        "Not applied: not a label Prism enforces",
        "Negated",
        "a post",
        "version bafyreiexamp",
        "In force",
    ] {
        assert!(service.contains(text) || service.contains(&text.replace("&#39;", "&#x27;")), "{text}: {service}");
    }
    assert_eq!(service.matches(">!hide</span>").count(), 1, "the newest row per value only: {service}");
    assert_eq!(service.matches("action=\"/admin/labels/remove\"").count(), 2, "the standing labels, not the negated one: {service}");
    assert_eq!(service.matches("name=\"source\" value=\"service\"").count(), 2, "{service}");

    let other = card(labels, OTHER);
    for text in ["its labels are on Prism", "for apps that ask for it", "Prism is still reading this service", "Take down", "In force"] {
        assert!(other.contains(text), "{text}: {other}");
    }
    assert!(!other.contains("action=\"/admin/labels/remove\""), "another service's labels are its own: {other}");

    let kryphocron = card(labels, KRYPHOCRON);
    for text in ["Moderation service (kryphocron list)", "a record", "Signature did not verify"] {
        assert!(kryphocron.contains(text), "{text}: {kryphocron}");
    }
    assert_eq!(kryphocron.matches("name=\"source\" value=\"service\"").count(), 1, "{kryphocron}");

    // The service row's Remove asks the service, and queues the request.
    let csrf = csrf_of(&page);
    let remove = format!("{}/admin/labels/remove", h.base);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let confirm = alice.post(&remove, &[("csrf", &csrf), ("subject", BOB), ("val", "porn"), ("source", "service")]).await;
    assert!(confirm.status == 200 && confirm.body.contains(&format!("Prism asks {SERVICE} to remove the label")), "{}", confirm.body);
    assert_eq!(field(&confirm.body, "source").as_deref(), Some("service"));
    let typed = &confirm.body[confirm.body.find("type <code>").expect("typed") + 11..];
    let typed = &typed[..typed.find("</code>").expect("end")];
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let done = alice.post(&remove, &[("csrf", &csrf), ("subject", BOB), ("val", "porn"), ("source", "service"), ("confirm", "yes"), ("typed", typed)]).await;
    assert_eq!(done.status, 303, "{}", done.body);
    let queued: (String, Value) = sqlx::query_as("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_one(p).await.expect("queued");
    assert_eq!(queued, ("label remove".to_string(), json!({"subject": BOB, "val": "porn", "source": "service"})));
    h.db.drop_db().await;
}
