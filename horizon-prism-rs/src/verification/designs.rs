//! Badge designs (badge design v1 §2, §4): the shapes' path data, the
//! checks the settings validator makes, and how a one-line badge from
//! before the designer is drawn.
//!
//! The path table [`SHAPES`] is the one the admin preview draws with and
//! the one Horizon is handed, so both draw the same badge.

use std::collections::{BTreeSet, HashMap};

use serde_json::{Value, json};

use crate::config::{BadgeConfig, BadgeDesign, BadgeFill, BadgeMark, BadgeMarkKind, BadgeOutline, BadgeShape, BadgeVariant};

/// One SVG path per shape, in a 24x24 viewBox; `image` has none (the
/// image fills the box).
pub const SHAPES: [(BadgeShape, &str, &str); 8] = [
    (BadgeShape::Check, "check", "M9.5 19.2 2.6 12.3l2.6-2.6 4.3 4.3L18.8 4.7l2.6 2.6z"),
    (
        BadgeShape::Seal,
        "seal",
        "M12 2.6Q15.16 0.22 16.7 3.86Q20.63 3.37 20.14 7.3Q23.78 8.84 21.4 12Q23.78 15.16 20.14 16.7Q20.63 20.63 16.7 20.14Q15.16 23.78 12 21.4Q8.84 23.78 7.3 20.14Q3.37 20.63 3.86 16.7Q0.22 15.16 2.6 12Q0.22 8.84 3.86 7.3Q3.37 3.37 7.3 3.86Q8.84 0.22 12 2.6z",
    ),
    (BadgeShape::Shield, "shield", "M12 1.8 3.5 5v6.2c0 5.3 3.6 10.1 8.5 11 4.9-.9 8.5-5.7 8.5-11V5z"),
    (BadgeShape::Star, "star", "M12 1.5l3.1 6.6 7.2.9-5.3 5 1.4 7.2L12 17.6l-6.4 3.6 1.4-7.2-5.3-5 7.2-.9z"),
    (BadgeShape::Circle, "circle", "M12 2a10 10 0 1 0 0 20a10 10 0 1 0 0-20z"),
    (
        BadgeShape::Heart,
        "heart",
        "M12 21.4l-1.5-1.3C5.4 15.4 2 12.3 2 8.5 2 5.4 4.4 3 7.5 3c1.7 0 3.4.8 4.5 2.1C13.1 3.8 14.8 3 16.5 3 19.6 3 22 5.4 22 8.5c0 3.8-3.4 6.9-8.5 11.5z",
    ),
    (BadgeShape::Diamond, "diamond", "M12 1.5 22.5 12 12 22.5 1.5 12z"),
    (BadgeShape::Image, "image", ""),
];

/// The check mark drawn inside a shape, in the same 24x24 box; drawn at
/// [`MARK_SCALE`] of the box, centred.
pub const MARK_CHECK: &str = "M9.2 16.6 4.6 12l1.8-1.8 2.8 2.8 8.4-8.4 1.8 1.8z";

/// The mark's size against the shape's.
pub const MARK_SCALE: f64 = 0.55;

/// An outline's narrowest and widest, in half px at the 16 px size.
pub const OUTLINE_WIDTH: (u8, u8) = (1, 8);

/// `shape`'s path.
#[must_use]
pub fn shape_path(shape: BadgeShape) -> &'static str {
    SHAPES.iter().find(|(s, _, _)| *s == shape).map_or("", |(_, _, p)| p)
}

/// The shapes as `{name: path}` plus the mark, as the preview script and
/// Horizon take them.
#[must_use]
pub fn shapes_json() -> Value {
    let shapes: serde_json::Map<String, Value> = SHAPES.iter().map(|(_, n, p)| ((*n).to_string(), json!(p))).collect();
    json!({"viewBox": "0 0 24 24", "shapes": shapes, "markCheck": MARK_CHECK, "markScale": MARK_SCALE})
}

/// Whether `url` is an image this Prism stores: `https://…/badges/<sha256
/// hex>.png`, nothing after.
#[must_use]
pub fn image_hash(url: &str) -> Option<&str> {
    let u = url.strip_prefix("https://")?;
    let (host, path) = u.split_once('/')?;
    let hash = path.strip_prefix("badges/")?.strip_suffix(".png")?;
    (!host.is_empty() && !host.contains(['?', '#', '@']) && hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))).then_some(hash)
}

/// The colour simple clients get from a fill: its own, or a gradient's
/// `from`.
#[must_use]
pub fn fill_color(fill: &BadgeFill) -> &str {
    match fill {
        BadgeFill::Solid { color } => color,
        BadgeFill::Gradient { from, .. } => from,
    }
}

fn fill_problems(id: &str, at: &str, fill: &BadgeFill, out: &mut Vec<String>) {
    let ok = match fill {
        BadgeFill::Solid { color } => super::valid_color(color),
        BadgeFill::Gradient { from, to, angle } => {
            if *angle > 359 {
                out.push(format!("verification.badges: {id}'s {at}gradient angle must be 0 to 359"));
            }
            super::valid_color(from) && super::valid_color(to)
        }
    };
    if !ok {
        out.push(format!("verification.badges: {id}'s {at}fill colours must be #RRGGBB"));
    }
}

fn mark_problems(id: &str, at: &str, mark: &BadgeMark, out: &mut Vec<String>) {
    if !super::valid_color(&mark.color) {
        out.push(format!("verification.badges: {id}'s {at}mark colour must be #RRGGBB"));
    }
    let value = mark.value.as_deref().unwrap_or_default();
    let chars = value.chars().count();
    let clean = !value.chars().any(|c| c.is_whitespace() || c.is_control());
    match mark.kind {
        BadgeMarkKind::Check if !value.is_empty() => out.push(format!("verification.badges: {id}'s {at}check mark takes no value")),
        BadgeMarkKind::Glyph if !(clean && (1..=8).contains(&chars) && value.len() <= 32) => {
            out.push(format!("verification.badges: {id}'s {at}glyph must be one emoji or character"));
        }
        BadgeMarkKind::Text if !(clean && (1..=2).contains(&chars)) => out.push(format!("verification.badges: {id}'s {at}text mark must be 1 or 2 characters")),
        _ => {}
    }
}

fn outline_problems(id: &str, at: &str, outline: &BadgeOutline, out: &mut Vec<String>) {
    if !super::valid_color(&outline.color) {
        out.push(format!("verification.badges: {id}'s {at}outline colour must be #RRGGBB"));
    }
    if !(OUTLINE_WIDTH.0..=OUTLINE_WIDTH.1).contains(&outline.width) {
        out.push(format!("verification.badges: {id}'s {at}outline width must be 1 to 8 half pixels (0.5 to 4 px)"));
    }
}

fn image_problems(id: &str, at: &str, shape: BadgeShape, image: Option<&str>, out: &mut Vec<String>) {
    match image {
        Some(_) if shape != BadgeShape::Image => out.push(format!("verification.badges: {id} has a {at}image but its shape is not image")),
        Some(url) if image_hash(url).is_none() => out.push(format!("verification.badges: {id}'s {at}image must be one uploaded to this Prism")),
        _ => {}
    }
}

/// `design`'s problems, for badge `id`: colours, the angle, the mark's
/// value, the outline's width, and an image exactly when the shape is
/// `image` (an uploaded one), the dark overrides alike.
pub fn design_problems(id: &str, design: &BadgeDesign, out: &mut Vec<String>) {
    fill_problems(id, "", &design.fill, out);
    if let Some(m) = &design.mark {
        mark_problems(id, "", m, out);
    }
    if let Some(o) = &design.outline {
        outline_problems(id, "", o, out);
    }
    if design.shape == BadgeShape::Image && design.image.is_none() {
        out.push(format!("verification.badges: {id}'s shape is image, so it needs an uploaded image"));
    }
    image_problems(id, "", design.shape, design.image.as_deref(), out);
    if let Some(d) = &design.dark {
        if let Some(f) = &d.fill {
            fill_problems(id, "dark ", f, out);
        }
        if let Some(m) = &d.mark {
            mark_problems(id, "dark ", m, out);
        }
        if let Some(o) = &d.outline {
            outline_problems(id, "dark ", o, out);
        }
        image_problems(id, "dark ", design.shape, d.image.as_deref(), out);
    }
}

/// The default badge's design as shipped: the stock look, a blue seal
/// with a white check.
#[must_use]
pub fn shipped_design(color: &str) -> BadgeDesign {
    BadgeDesign {
        shape: BadgeShape::Seal,
        fill: BadgeFill::Solid { color: color.to_string() },
        mark: Some(BadgeMark { kind: BadgeMarkKind::Check, value: None, color: "#FFFFFF".to_string() }),
        ..BadgeDesign::default()
    }
}

/// A one-line badge's icon URL, fetched once (§2): the stored image's
/// URL, or why it could not be stored.
pub type Imports = HashMap<String, Result<String, String>>;

/// How a one-line badge (no design) is drawn (§2): the default badge in
/// its stock look; another as a `check` filled with its colour; one with
/// an icon whose image was stored, as that image.
#[must_use]
pub fn legacy_design(b: &BadgeConfig, imports: &Imports) -> BadgeDesign {
    if let Some(Ok(url)) = (!b.icon.is_empty()).then(|| imports.get(&b.icon)).flatten() {
        return BadgeDesign { shape: BadgeShape::Image, fill: BadgeFill::Solid { color: b.color.clone() }, image: Some(url.clone()), ..BadgeDesign::default() };
    }
    if b.id == super::DEFAULT_BADGE {
        return shipped_design(&b.color);
    }
    BadgeDesign { shape: BadgeShape::Check, fill: BadgeFill::Solid { color: b.color.clone() }, ..BadgeDesign::default() }
}

/// The badges as served and edited: in order (the default first, then by
/// `order`, ties as listed), `order` their place, each with a design (a
/// one-line one's from [`legacy_design`]) and a colour (from the fill
/// when empty).
#[must_use]
pub fn designed(list: &[BadgeConfig], imports: &Imports) -> Vec<BadgeConfig> {
    let mut all = super::badges(list);
    let rest = all.split_off(1);
    let mut rest: Vec<(usize, BadgeConfig)> = rest.into_iter().enumerate().collect();
    rest.sort_by_key(|(i, b)| (b.order, *i));
    all.extend(rest.into_iter().map(|(_, b)| b));
    for (i, b) in all.iter_mut().enumerate() {
        b.order = i64::try_from(i).unwrap_or(i64::MAX);
        let design = b.design.take().unwrap_or_else(|| legacy_design(b, imports));
        if b.color.is_empty() {
            b.color = fill_color(&design.fill).to_string();
        }
        b.design = Some(design);
    }
    all
}

/// The badges as the designer edits them: [`designed`], except that a
/// one-line badge whose icon is not fetched yet keeps no design (so a save
/// before the fetch does not lose it), and a fetched one's icon URL is
/// dropped, its design holding the outcome.
#[must_use]
pub fn editable(list: &[BadgeConfig], imports: &Imports) -> Vec<BadgeConfig> {
    let waiting: BTreeSet<&str> = list.iter().filter(|b| b.design.is_none() && !b.icon.is_empty() && !imports.contains_key(&b.icon)).map(|b| b.id.as_str()).collect();
    designed(list, imports)
        .into_iter()
        .map(|mut b| {
            if waiting.contains(b.id.as_str()) {
                b.design = None;
            } else {
                b.icon.clear();
            }
            b
        })
        .collect()
}

/// The one-line badges whose icon could not be stored, with why, for the
/// admin page's note.
#[must_use]
pub fn failed_imports(list: &[BadgeConfig], imports: &Imports) -> Vec<(String, String, String)> {
    list.iter()
        .filter(|b| b.design.is_none() && !b.icon.is_empty())
        .filter_map(|b| match imports.get(&b.icon) {
            Some(Err(why)) => Some((b.id.clone(), b.icon.clone(), why.clone())),
            _ => None,
        })
        .collect()
}

/// The images `list` draws with: every design's (light and dark), and
/// each one-line badge's stored icon.
#[must_use]
pub fn referenced(list: &[BadgeConfig], imports: &Imports) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for b in list {
        let mut urls: Vec<&str> = Vec::new();
        match &b.design {
            Some(d) => {
                urls.extend(d.image.as_deref());
                urls.extend(d.dark.as_ref().and_then(|v: &BadgeVariant| v.image.as_deref()));
            }
            None => {
                if let Some(Ok(u)) = imports.get(&b.icon) {
                    urls.push(u);
                }
            }
        }
        out.extend(urls.into_iter().filter_map(image_hash).map(str::to_string));
    }
    out
}

/// A badge's `getBadges` view: `id`, `name`, `description`, `color`,
/// `default`, `order`, `design`, and `icon` (the image) when the shape is
/// `image`.
#[must_use]
pub fn view(b: &BadgeConfig) -> Value {
    let mut v = json!({"id": b.id, "name": b.name, "description": b.description, "color": b.color, "default": b.id == super::DEFAULT_BADGE, "order": b.order});
    if let Some(d) = &b.design {
        v["design"] = serde_json::to_value(d).unwrap_or(Value::Null);
        if let (BadgeShape::Image, Some(image)) = (d.shape, &d.image) {
            v["icon"] = json!(image);
        }
    }
    v
}
