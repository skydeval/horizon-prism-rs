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

/// A `full_labels` row: uri, cid, val, neg, cts, exp, verified.
type FullRow<'a> = (&'a str, &'a str, &'a str, bool, &'a str, Option<&'a str>, bool);

const SUBSCRIBED: &str = "did:plc:examplesubscribed00000a";

/// A subscribed labeler's labels: its card between this Prism's and the
/// community labelers', each label's newest row with its state (negated,
/// expired, unverified), the record version it names, and the account's
/// posts read too.
#[tokio::test]
async fn subscribed_labelers_have_a_card_with_their_states() {
    let Some(h) = harness("admin_lookup_subscribed").await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    h.identity.set(BOB, PDS);
    let post = crate::test_support::posts::plain(p, BOB, "3kheld", "held").await;
    let unheld = format!("at://{BOB}/app.bsky.feed.post/3knotheld");
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'porn')").bind(BOB).execute(p).await.expect("label");
    sqlx::query("INSERT INTO refract_dids (did, community, pds_host, state, source, since) VALUES ($1, 'community-a', 'pds.community-a.example', 'restored', 'admin', now())")
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract");
    sqlx::query("INSERT INTO refract_labels (labeler_did, subject, val, did, cts, gone, verified) VALUES ($1, $2, 'rude', $2, now(), false, true)")
        .bind(LABELER)
        .bind(BOB)
        .execute(p)
        .await
        .expect("refract label");
    let rows: [FullRow; 6] = [
        (BOB, "bafyolderversion", "spam", false, "2026-11-01T00:00:00Z", None, true),
        (BOB, "", "spam", true, "2026-11-02T00:00:00Z", None, true),
        (BOB, "", "rude", false, "2026-11-01T00:00:00Z", Some("2026-11-05T00:00:00Z"), true),
        (BOB, "", "forged", false, "2026-11-03T00:00:00Z", None, false),
        (post.as_str(), "bafyreiversionaaaaaaaaaaaa", "gore", false, "2026-11-04T00:00:00Z", None, true),
        (unheld.as_str(), "", "never-read", false, "2026-11-04T00:00:00Z", None, true),
    ];
    for (uri, cid, val, neg, cts, exp, verified) in rows {
        sqlx::query("INSERT INTO full_labels (src, uri, cid, val, neg, cts, exp, verified) VALUES ($1, $2, $3, $4, $5, $6::timestamptz, $7::timestamptz, $8)")
            .bind(SUBSCRIBED)
            .bind(uri)
            .bind(cid)
            .bind(val)
            .bind(neg)
            .bind(cts)
            .bind(exp)
            .bind(verified)
            .execute(p)
            .await
            .expect("full label");
    }
    let page = get(&alice, &format!("{}/admin/lookup?q={BOB}", h.base)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let labels = &page.body[page.body.find("<h2>Labels</h2>").expect("labels")..];
    let (prism, subscribed, community) = (labels.find("<h3>This Prism</h3>"), labels.find(&format!("<h3>{SUBSCRIBED}</h3>")), labels.find(&format!("<h3>{LABELER}</h3>")));
    assert!(prism.is_some() && prism < subscribed && subscribed < community, "{labels}");
    let card = card(labels, SUBSCRIBED);
    for text in ["Subscribed labeler (full indexing): its labels are on Prism&#x27;s views", "Negated 2026-11-02 00:00 UTC", "Expired 2026-11-05 00:00 UTC", "Signature did not verify", "a post", &post, "version bafyreiversi", "gore"] {
        assert!(card.contains(text) || card.contains(&text.replace("&#x27;", "&#39;")), "{text}: {card}");
    }
    assert_eq!(card.matches(">spam</span>").count(), 1, "one row per label, the newest: {card}");
    assert!(!card.contains("never-read"), "a post Prism does not hold is not read: {card}");
    assert!(!card.contains("action=\"/admin/labels/remove\""), "{card}");
    h.db.drop_db().await;
}
