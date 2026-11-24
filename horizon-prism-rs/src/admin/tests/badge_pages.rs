//! The badge designer on Verification (badge design v1 §5): the page
//! carries the designer's script, the shapes and the badges as JSON; an
//! upload becomes a stored PNG and answers its URL; a save of the badges
//! is one settings change.

use serde_json::Value;

use super::*;
use crate::admin::{BADGES_JS, BADGES_JS_HREF, BADGES_JS_SRI};

/// Askama's escaping undone, enough to read an attribute or a box.
fn unescape(s: &str) -> String {
    s.replace("&#34;", "\"").replace("&quot;", "\"").replace("&#x27;", "'").replace("&#x2f;", "/").replace("&#39;", "'").replace("&lt;", "<").replace("&gt;", ">").replace("&#60;", "<").replace("&#62;", ">").replace("&#38;", "&").replace("&amp;", "&")
}

#[tokio::test]
async fn the_verification_page_shows_the_designer() {
    let Some(h) = harness("admin_badge_designer").await else {
        return;
    };
    let alice = complete_setup(&h, ALICE).await;
    let url = |path: &str| format!("{}{path}", h.base);
    let page = alice.get(&url("/admin/modules/verification")).await;
    assert_eq!(page.status, 200, "{}", page.body);
    let body = unescape(&page.body);
    assert!(body.contains(&format!("<script src=\"{}\" defer integrity=\"{}\"></script>", *BADGES_JS_HREF, *BADGES_JS_SRI)), "{body}");
    assert_eq!(page.headers.get("content-security-policy").and_then(|v| v.to_str().ok()), Some(CSP_LIVE), "the page may run its scripts");
    // The shapes the designer draws with are the table's.
    let at = body.find("data-shapes=\"").expect("shapes") + "data-shapes=\"".len();
    let shapes: Value = serde_json::from_str(&body[at..at + body[at..].find("\" data-upload").expect("end")]).expect("json");
    assert_eq!(shapes, crate::verification::designs::shapes_json());
    // The badges' box holds the designed list, the default first, under
    // the switch and before the trusted verifiers.
    let open = body.find("<textarea id=\"verification.badges\"").expect("the box");
    let start = open + body[open..].find('>').expect("tag") + 1;
    let list: Value = serde_json::from_str(&body[start..start + body[start..].find("</textarea>").expect("close")]).expect("json");
    assert_eq!(list[0]["id"], "verified");
    assert_eq!(list[0]["design"]["shape"], "seal");
    let pos = |needle: &str| body.find(needle).unwrap_or_else(|| panic!("{needle}"));
    assert!(pos("name=\"verification.enabled\"") < open && open < pos("name=\"verification.trusted_verifiers\""));

    // The script, as served: hashed, immutable, building every element
    // itself.
    let js = alice.get(&url(&BADGES_JS_HREF)).await;
    assert_eq!((js.status, js.body.as_str()), (200, BADGES_JS));
    assert!(!BADGES_JS.contains("innerHTML") && !BADGES_JS.contains("style=") && !BADGES_JS.contains(".style.") && !BADGES_JS.contains("eval("));

    // An SVG upload: a PNG stored, its URL answered.
    let csrf = csrf_of(&page);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let svg = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 2 2"><script>alert(1)</script><circle cx="1" cy="1" r="1" fill="#00AA00"/></svg>"##;
    let upload = |token: String| {
        alice.send(alice.http.post(url("/admin/modules/verification/badge-image")).header("x-prism-csrf", token).header("content-type", "image/svg+xml").body(svg))
    };
    let up = upload(csrf.clone()).await;
    assert_eq!(up.status, 200, "{}", up.body);
    let v: Value = serde_json::from_str(&up.body).expect("json");
    let image = v["url"].as_str().expect("url").to_string();
    let hash = crate::verification::designs::image_hash(&image).expect("ours").to_string();
    assert!(image.starts_with(&format!("https://{HOST}/badges/")));
    let png: Vec<u8> = sqlx::query_scalar("SELECT png FROM badge_images WHERE hash = $1").bind(&hash).fetch_one(h.pool()).await.expect("stored");
    assert!(png.starts_with(b"\x89PNG"));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(upload("nope".to_string()).await.status, 403, "the CSRF token is checked");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let gif = alice.send(alice.http.post(url("/admin/modules/verification/badge-image")).header("x-prism-csrf", csrf.clone()).body("GIF89a")).await;
    assert_eq!(gif.status, 400);
    assert!(gif.body.contains("not a PNG, WebP or SVG"), "{}", gif.body);

    // Saving the designer's list: one settings change of the badges.
    let mut designed = list.clone();
    designed.as_array_mut().expect("list").push(serde_json::json!({"id": "pic", "name": "Picture", "description": "", "order": 1, "design": {"shape": "image", "fill": {"kind": "solid", "color": "#00AA00"}, "image": image}}));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let text = designed.to_string();
    let saved = alice.post(&url("/admin/settings/save"), &[("csrf", &csrf), ("verification.badges", &text), ("version:verification.badges", "0")]).await;
    assert_eq!(saved.status, 303, "{}", saved.body);
    let (command, args): (String, Value) = sqlx::query_as("SELECT command, args FROM admin_commands ORDER BY id DESC LIMIT 1").fetch_one(h.pool()).await.expect("queued");
    assert_eq!(command, "settings set");
    assert_eq!(args["changes"][0]["key"], "verification.badges");
    assert_eq!(args["changes"][0]["value"][1]["design"]["image"], serde_json::json!(image));
    assert_eq!(args["changes"][0]["value"][1]["color"], "#00AA00", "the colour from the fill");
}
