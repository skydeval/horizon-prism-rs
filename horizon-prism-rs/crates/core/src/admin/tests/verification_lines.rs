//! The verification settings as their boxes read and show them.

use crate::admin::settings::registry::{self, Kind};
use crate::config::{BadgeConfig, TrustedVerifier, VerifierKind};
use crate::verification::DEFAULT_BADGE;

const V1: &str = "did:plc:verifier1aaaaaaaaaaaaaaa";
const V2: &str = "did:plc:verifier2aaaaaaaaaaaaaaa";

fn verifier(did: &str, kind: VerifierKind, stock_as: &str, map: &[(&str, &str)]) -> TrustedVerifier {
    TrustedVerifier { did: did.into(), kind, stock_as: stock_as.into(), map: map.iter().map(|(a, b)| ((*a).to_string(), (*b).to_string())).collect() }
}

/// The settings lines: verifiers as `did | own|foreign | stockAs |
/// theirId=ourId,…` and badges as `id | name | #RRGGBB | description |
/// icon URL`, both read back as written.
#[test]
fn setting_lines() {
    let ctx = registry::Context::default();
    let text = format!("{V1} | own\n{V2} | foreign | mods | staff=mods, helper=verified");
    let v = registry::parse(&Kind::Verifiers, &text, &ctx).expect("parsed");
    let list: Vec<TrustedVerifier> = serde_json::from_value(v.clone()).expect("list");
    assert_eq!(list, [verifier(V1, VerifierKind::Own, DEFAULT_BADGE, &[]), verifier(V2, VerifierKind::Foreign, "mods", &[("helper", "verified"), ("staff", "mods")])]);
    assert_eq!(registry::form_text(&Kind::Verifiers, &v), format!("{V1} | own\n{V2} | foreign | mods | helper=verified,staff=mods"));
    for bad in [V1.to_string(), format!("{V1} | mine"), format!("{V1} | own | verified | staff"), format!("{V1} | own | verified | a=b,a=c"), "alice | own".to_string()] {
        assert!(registry::parse(&Kind::Verifiers, &bad, &ctx).is_err(), "{bad}");
    }
    let b = registry::parse(&Kind::Badges, "verified | Checked | #000000\nmods | Mods | #112233 | Moderators | https://x.example/i.png", &ctx).expect("badges");
    let list: Vec<BadgeConfig> = serde_json::from_value(b.clone()).expect("list");
    assert_eq!((list[1].id.as_str(), list[1].color.as_str(), list[1].icon.as_str()), ("mods", "#112233", "https://x.example/i.png"));
    assert_eq!(registry::parse(&Kind::Badges, &registry::form_text(&Kind::Badges, &b), &ctx).expect("as JSON"), b, "the box shows JSON that reads back");
    assert!(registry::parse(&Kind::Badges, "mods | Mods | #112233 | d | https://x.example/i.png | did:plc:x", &ctx).is_err(), "no verifiers part");
}

/// Badge designs as the setting reads them.
#[test]
fn badge_designs_are_read() {
    // As the setting reads it: JSON, the colour from the fill when left
    // out; an unknown field or shape is refused.
    let ctx = registry::Context::default();
    let v = registry::parse(&Kind::Badges, r##"[{"id": "verified", "name": "V", "description": "", "design": {"shape": "seal", "fill": {"kind": "gradient", "from": "#AA0000", "to": "#0000AA", "angle": 45}}}]"##, &ctx).expect("json");
    assert_eq!(v[0]["color"], "#AA0000");
    assert!(registry::parse(&Kind::Badges, r#"[{"id": "verified", "design": {"shape": "blob"}}]"#, &ctx).is_err());
    assert!(registry::parse(&Kind::Badges, r##"[{"id": "verified", "colour": "#000000"}]"##, &ctx).is_err());
}

/// The old one-line badges, without a design, their icons kept.
#[test]
fn old_badge_lines_are_read() {
    let ctx = registry::Context::default();
    let text = "verified | Checked | #000000\nmods | Mods | #112233 | | https://icons.example/good.svg\nstaff | Staff | #445566 | | https://icons.example/gone.png\nplain | Plain | #778899";
    let v = registry::parse(&Kind::Badges, text, &ctx).expect("old lines");
    let list: Vec<BadgeConfig> = serde_json::from_value(v).expect("list");
    let old = |id: &str, name: &str, color: &str, icon: &str| BadgeConfig { id: id.into(), name: name.into(), color: color.into(), icon: icon.into(), ..BadgeConfig::default() };
    assert_eq!(
        list,
        [
            old("verified", "Checked", "#000000", ""),
            old("mods", "Mods", "#112233", "https://icons.example/good.svg"),
            old("staff", "Staff", "#445566", "https://icons.example/gone.png"),
            old("plain", "Plain", "#778899", ""),
        ]
    );
}
