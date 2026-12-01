//! The moderation services' label definitions on the Labels page: the
//! offered set, its explanations, the services' cards, and Prism's own
//! labels whose value no service lists.

use super::*;
use crate::admin::health::HealthInputs;
use crate::moderation::profiles::{Kept, Profiles};
use crate::moderation::subscriber::{Role, Statuses};

const PUBLIC: &str = "did:web:cairn.example";
const TWIN: &str = "did:web:twin.cairn.example";

async fn get(b: &Browser, url: &str) -> Page {
    tokio::time::sleep(Duration::from_millis(150)).await;
    b.get(url).await
}

fn kept(role: Role, values: &[&str], name: Option<&str>) -> Kept {
    let defs: Vec<serde_json::Value> = values
        .iter()
        .filter(|v| !v.starts_with('!'))
        .map(|v| serde_json::json!({"identifier": v, "severity": "alert", "blurs": "content", "locales": [{"lang": "fr", "name": format!("FR {v}"), "description": "fr"}, {"lang": "en", "name": format!("Label {v}"), "description": format!("Says {v}")}]}))
        .collect();
    let mut answer = serde_json::json!({"policies": {"labelValues": values, "labelValueDefinitions": defs}, "indexedAt": "2026-11-12T00:00:00.000Z"});
    if let Some(n) = name {
        answer["displayName"] = serde_json::json!(n);
    }
    Kept {
        role,
        cid: Some(crate::moderation::profiles::answer_cid(&answer)),
        answer: Some(answer),
        fetched_at: Some(chrono::Utc::now()),
        checked_at: Some(chrono::Utc::now()),
        outcome: "ok".into(),
        failing_since: None,
    }
}

/// The form offers Prism's own two, then each service's values in config
/// order, each once, explained with the labeler's words and with what
/// Prism does; with nothing kept, today's six. A stored label whose value
/// no service lists is listed, noted and removable.
#[tokio::test]
async fn the_labels_page_offers_the_services_labels() {
    let sources = vec![(PUBLIC.to_string(), Role::Public), (TWIN.to_string(), Role::Kryphocron)];
    let statuses = Statuses::new(&sources);
    let profiles = Profiles::new(&sources);
    let inputs = HealthInputs { moderation: Some(statuses.clone()), profiles: Some(profiles.clone()), ..HealthInputs::default() };
    let Some(h) = harness_full("admin_definitions_pages", quick(), true, inputs).await else {
        return;
    };
    let p = h.pool();
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);

    // Nothing kept: today's six, in one list.
    let plain = get(&alice, &url("/admin/labels")).await;
    assert!(!plain.body.contains("<optgroup"), "{}", plain.body);
    for (val, name) in [("!takedown", "Take down"), ("!hide", "Hide"), ("porn", "Porn"), ("sexual", "Sexually suggestive"), ("nudity", "Nudity (not sexual)"), ("graphic-media", "Graphic (violence or gore)")] {
        assert!(plain.body.contains(&format!("<option value=\"{val}\">{name}</option>")), "{val}");
    }
    assert!(plain.body.contains("Definitions</span><span class=\"v\">not read yet"));

    profiles.set_for_tests(PUBLIC, kept(Role::Public, &["b", "c", "!hide"], None));
    profiles.set_for_tests(TWIN, kept(Role::Kryphocron, &["a", "b", "porn"], Some("Twin labels")));
    sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, 'nudity')").bind(CAROL).execute(p).await.expect("label");
    let page = get(&alice, &url("/admin/labels")).await;
    let body = &page.body.replace("&#39;", "&#x27;");
    let order: Vec<usize> = [
        "<optgroup label=\"Prism&#x27;s own\">",
        "<option value=\"!takedown\">",
        "<option value=\"!hide\">",
        &format!("<optgroup label=\"{PUBLIC}\">"),
        "<option value=\"b\">Label b</option>",
        "<option value=\"c\">Label c</option>",
        "<optgroup label=\"Twin labels\">",
        "<option value=\"a\">Label a</option>",
        "<option value=\"porn\">",
    ]
    .iter()
    .map(|t| body.find(t).unwrap_or_else(|| panic!("{t}: {body}")))
    .collect();
    assert!(order.windows(2).all(|w| w[0] < w[1]), "{order:?}");
    assert_eq!(body.matches("<option value=\"b\">").count(), 2, "once in the form, once in the filter");
    assert!(!body.contains("<option value=\"sexual\">"), "a value no service lists is not offered");
    assert!(body.contains("Says a. Prism adds it to the views it serves, as this Prism&#x27;s own label, and hides nothing. Apps apply it only if they know what this Prism means by it, which most do not."), "{body}");
    assert!(body.contains("Name</span><span class=\"v\">Twin labels"));
    assert!(body.contains("Definitions</span><span class=\"v\">3 labels, read"));
    // Prism's own `nudity`: listed with its note, still removable.
    assert!(body.contains("Not one of the labels of the moderation services set up here."), "{body}");
    assert!(body.contains("name=\"val\" value=\"nudity\""));
    // The filter takes a value only a service lists.
    let filtered = get(&alice, &url("/admin/labels?val=a")).await;
    assert!(filtered.body.contains("<option value=\"a\" selected>"), "{}", filtered.body);
    // A failing read shows on the card.
    let mut failing = kept(Role::Kryphocron, &["a"], Some("Twin labels"));
    failing.outcome = "refused".into();
    failing.failing_since = Some(chrono::Utc::now());
    profiles.set_for_tests(TWIN, failing);
    let page = get(&alice, &url("/admin/labels")).await;
    let body = page.body.replace("&#39;", "&#x27;");
    assert!(body.contains("Last read</span><span class=\"v\">the service refused Prism&#x27;s token (HTTP 401), since"), "{body}");
    h.db.drop_db().await;
}
