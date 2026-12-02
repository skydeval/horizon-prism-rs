//! A page's settings as its settings block shows them: one card per section,
//! each with its explanation, whether it applies at once or after a
//! restart, the value saved now, the default, the value `app.toml` writes if
//! it writes one, and the last change. Rarely changed sections are folded
//! under Advanced. Request limits shows its settings as one table instead.
//! Also where each key is changed: its feature page.

use std::collections::BTreeMap;

use serde_json::Value;

use super::registry::{self, Kind, Section};
use super::store::{self, Row};
use super::{SettingsContext, overlay};
use crate::admin::AdminState;
use crate::admin::auth::{Draft, Operator};
use crate::admin::menu::PageId;
use crate::admin::pages::when;

/// A choice of a select.
pub struct Opt {
    pub value: String,
    pub label: String,
    pub selected: bool,
}

/// One setting on its page.
pub struct FieldView {
    pub key: String,
    pub label: String,
    /// `select`, `text` or `textarea`.
    pub input: &'static str,
    pub value: String,
    pub options: Vec<Opt>,
    /// The unit beside a number.
    pub unit: String,
    pub current: String,
    pub default: String,
    /// What `app.toml` writes, when it writes the key.
    pub file: Option<String>,
    pub version: i64,
    /// "by …, on …" when a value is saved.
    pub saved: Option<String>,
    /// Why the saved value could not be used at the last start.
    pub set_aside: Option<String>,
    /// `app.toml` changed under the saved value: its new value.
    pub file_notice: Option<String>,
    /// A restart key whose saved value is not in use yet: what is.
    pub running: Option<String>,
    /// The reset button's words, when a value is saved.
    pub reset: Option<String>,
    /// A refused save named it.
    pub invalid: bool,
}

/// Settings explained together: one card.
pub struct SectionView {
    /// The card's id, without the `s-` before it.
    pub slug: String,
    pub title: String,
    pub help: String,
    pub applies: &'static str,
    pub warning: Option<String>,
    pub fields: Vec<FieldView>,
}

/// Where a section renders.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// Its feature page.
    Page(PageId),
}

impl Place {
    /// The page's path.
    #[must_use]
    pub fn path(self) -> String {
        match self {
            Self::Page(id) => id.page().href.to_string(),
        }
    }

    /// The page's name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Page(id) => id.page().name,
        }
    }
}

/// Where `section` renders: its feature page.
#[must_use]
pub fn place(section: &Section) -> Place {
    Place::Page(section.home)
}

/// The sections a settings block at `at` shows, in the registry's order.
/// Sections with forms of their own are never in a block.
#[must_use]
pub fn sections_at(at: Place, networks: &[String]) -> Vec<Section> {
    registry::sections(networks).into_iter().filter(|s| !s.own_form && place(s) == at).collect()
}

/// Where `key` renders, if it is an editable setting.
#[must_use]
pub fn place_of(key: &str, ctx: &SettingsContext) -> Option<Place> {
    registry::lookup(key, &ctx.networks()).map(|(s, _)| place(&s))
}

/// A link to where `key` is changed: its card on the page it renders on,
/// with the Advanced fold opened for a folded one; a key with forms of its
/// own, to its form on its page.
#[must_use]
pub fn href(key: &str, ctx: &SettingsContext) -> String {
    let Some((section, _)) = registry::lookup(key, &ctx.networks()) else {
        return "/admin/settings".to_string();
    };
    let at = place(&section);
    if section.own_form {
        let anchor = match key {
            "refract.enabled" => "#refract-switch",
            "refract.communities" => "#refract-communities",
            _ => "",
        };
        return format!("{}{anchor}", at.path());
    }
    let open = if section.advanced { "?open=advanced" } else { "" };
    format!("{}{open}#s-{}", at.path(), section.slug())
}

/// Every saved row, by key.
///
/// # Errors
///
/// Database errors.
pub async fn saved_rows(state: &AdminState) -> Result<BTreeMap<String, Row>, sqlx::Error> {
    Ok(store::rows(&state.pool).await?.into_iter().map(|r| (r.key.clone(), r)).collect())
}

/// The saved value of `key`, else the file's.
#[must_use]
pub fn saved_value(key: &str, rows: &BTreeMap<String, Row>, ctx: &SettingsContext) -> Value {
    rows.get(key).map_or_else(|| registry::value_at(&ctx.file_json, key), |r| r.value.clone())
}

/// Who saved a value, in words.
#[must_use]
pub fn by(label: &str) -> String {
    match label {
        "cli" => "the command line".to_string(),
        "file" => "app.toml".to_string(),
        other => other.to_string(),
    }
}

/// One field as its card shows it.
#[must_use]
pub fn field_view(section: &Section, f: &registry::Field, rows: &BTreeMap<String, Row>, ctx: &SettingsContext) -> FieldView {
    let rctx = ctx.registry();
    let row = rows.get(&f.key);
    let current = saved_value(&f.key, rows, ctx);
    let default = registry::value_at(&overlay::json(&crate::config::FileConfig::default()), &f.key);
    let file_explicit = overlay::has(&ctx.file_table, &f.key);
    let file_value = registry::value_at(&ctx.file_json, &f.key);
    let running = registry::value_at(&ctx.running_json, &f.key);
    let words = |v: &Value| registry::words(&f.kind, v, &rctx);
    let mut options: Vec<Opt> = registry::options(&f.kind, &rctx)
        .into_iter()
        .map(|(value, label)| Opt { selected: value == registry::form_text(&f.kind, &current), value, label })
        .collect();
    // A saved or file value the choices do not offer stays selectable.
    if registry::is_choice(&f.kind) && !options.iter().any(|o| o.selected) {
        let text = registry::form_text(&f.kind, &current);
        options.push(Opt { label: text.clone(), value: text, selected: true });
    }
    let unit = match &f.kind {
        Kind::Whole { unit, .. } | Kind::Decimal { unit, .. } => (*unit).to_string(),
        Kind::Gigabytes => "GB".to_string(),
        Kind::TimeOfDay => "UTC".to_string(),
        _ => String::new(),
    };
    let set_aside = row.and_then(|r| r.set_aside.as_ref()).map(|a| a.get("problem").and_then(Value::as_str).unwrap_or("a problem").to_string());
    let waiting = !section.live && set_aside.is_none() && !overlay::same(&current, &running);
    FieldView {
        key: f.key.clone(),
        label: f.label.clone(),
        input: if registry::is_choice(&f.kind) {
            "select"
        } else if f.kind.multiline() {
            "textarea"
        } else {
            "text"
        },
        value: registry::form_text(&f.kind, &current),
        options,
        unit,
        current: words(&current),
        default: words(&default),
        file: file_explicit.then(|| words(&file_value)),
        version: row.map_or(0, |r| r.version),
        saved: row.map(|r| format!("saved by {}, {}", by(&r.updated_by), when(r.updated_at))),
        set_aside,
        file_notice: row.filter(|r| r.file_notice).map(|r| {
            let file = r.file_value.as_ref().and_then(|f| f.get("value")).cloned().unwrap_or(Value::Null);
            words(&file)
        }),
        running: waiting.then(|| words(&running)),
        reset: row.map(|_| if file_explicit { format!("Use app.toml's value ({})", words(&file_value)) } else { format!("Use the default ({})", words(&default)) }),
        invalid: false,
    }
}

/// A warning a section needs: floors set on only some reads.
#[must_use]
pub fn section_warning(section: &Section, rows: &BTreeMap<String, Row>, ctx: &SettingsContext) -> Option<String> {
    let floors: Vec<i64> = section
        .fields
        .iter()
        .filter(|f| f.key.starts_with("private_read.floor_ms."))
        .map(|f| saved_value(&f.key, rows, ctx).as_i64().unwrap_or(0))
        .collect();
    let set = floors.iter().filter(|ms| **ms > 0).count();
    (set > 0 && set < floors.len()).then(|| {
        "Only some floors are set. The reads without one still answer as soon as they can, so their timing can still hint at what the floors hide.".to_string()
    })
}

/// One section as its card shows it.
#[must_use]
pub fn section_view(s: &Section, rows: &BTreeMap<String, Row>, ctx: &SettingsContext) -> SectionView {
    SectionView {
        slug: s.slug(),
        title: s.title.clone(),
        help: s.help.clone(),
        applies: if s.live { "Applies at once" } else { "Applies after a restart" },
        warning: section_warning(s, rows, ctx),
        fields: s.fields.iter().map(|f| field_view(s, f, rows, ctx)).collect(),
    }
}

impl SectionView {
    /// A table row's state in words: the default, or who saved it and when.
    #[must_use]
    pub fn state(&self) -> String {
        let mut saved: Vec<&str> = self.fields.iter().filter_map(|f| f.saved.as_deref()).collect();
        saved.dedup();
        if saved.is_empty() { "default".to_string() } else { saved.join("; ") }
    }

    /// A table row's pills: a value waiting for a restart, one set aside,
    /// and `app.toml` changed under a saved one.
    #[must_use]
    pub fn pills(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.fields.iter().any(|f| f.running.is_some()) {
            out.push("Waits for a restart");
        }
        if self.fields.iter().any(|f| f.set_aside.is_some()) {
            out.push("Set aside");
        }
        if self.fields.iter().any(|f| f.file_notice.is_some()) {
            out.push("app.toml changed");
        }
        out
    }
}

/// How a settings block lays out its sections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    /// One card for each.
    Cards,
    /// One table row for each, its two numbers side by side.
    Table,
}

/// A page's settings block: one form for every card, the everyday ones
/// first, then the Advanced fold; or one table.
pub struct SettingsBlock {
    pub csrf: String,
    pub everyday: Vec<SectionView>,
    pub advanced: Vec<SectionView>,
    /// Whether the Advanced fold is open.
    pub open: bool,
    pub layout: Layout,
}

impl SettingsBlock {
    /// Every card, everyday first.
    #[must_use]
    pub fn cards(&self) -> Vec<&SectionView> {
        self.everyday.iter().chain(&self.advanced).collect()
    }

    /// The same block, as one table.
    #[must_use]
    pub fn table(mut self) -> Self {
        self.layout = Layout::Table;
        self
    }

    /// Whether the block is one table.
    #[must_use]
    pub fn is_table(&self) -> bool {
        self.layout == Layout::Table
    }

    /// A table's rows: the sections of two numbers side by side.
    #[must_use]
    pub fn rows(&self) -> Vec<&SectionView> {
        self.cards().into_iter().filter(|s| s.fields.len() == 2).collect()
    }

    /// A table's other sections, each a card below it.
    #[must_use]
    pub fn below(&self) -> Vec<&SectionView> {
        self.cards().into_iter().filter(|s| s.fields.len() != 2).collect()
    }

    /// When every row of a table applies the same way, how: said once
    /// above it.
    #[must_use]
    pub fn applies(&self) -> Option<&'static str> {
        let rows = self.rows();
        let first = rows.first()?.applies;
        rows.iter().all(|s| s.applies == first).then_some(first)
    }

    /// Whether every section applies at once.
    #[must_use]
    pub fn applies_now(&self) -> bool {
        self.applies() == Some("Applies at once")
    }
}

/// A refused save's draft over a field: the value as typed, the choice it
/// names, and its mark.
fn apply_draft(f: &mut FieldView, draft: &Draft) {
    if let Some(typed) = draft.value(&f.key) {
        f.value = typed.to_string();
        for o in &mut f.options {
            o.selected = o.value == typed;
        }
        if f.input == "select" && !f.options.iter().any(|o| o.selected) {
            f.options.push(Opt { label: typed.to_string(), value: typed.to_string(), selected: true });
        }
    }
    f.invalid = draft.names(&f.key);
}

/// The settings block of `sections`. The Advanced fold is open when the
/// page was asked for it open, when a folded setting has something to
/// say (a value set aside, a changed `app.toml`, or a value waiting for a
/// restart), or when the operator's refused save named one. That save's
/// values are shown as typed.
///
/// # Errors
///
/// Database errors.
pub async fn settings_block(state: &AdminState, op: &Operator, sections: &[Section], open_query: bool) -> Result<SettingsBlock, sqlx::Error> {
    let rows = saved_rows(state).await?;
    let ctx = &state.settings;
    let (advanced, everyday): (Vec<&Section>, Vec<&Section>) = sections.iter().partition(|s| s.advanced);
    let mut advanced: Vec<SectionView> = advanced.into_iter().map(|s| section_view(s, &rows, ctx)).collect();
    let mut everyday: Vec<SectionView> = everyday.into_iter().map(|s| section_view(s, &rows, ctx)).collect();
    let mut open = open_query || advanced.iter().flat_map(|s| &s.fields).any(|f| f.set_aside.is_some() || f.file_notice.is_some() || f.running.is_some());
    if let Some(draft) = op.draft.as_ref().filter(|d| d.at.as_deref() == Some(DRAFT_AT)) {
        // Every field of the block is sent; a folded one opens the fold when
        // it is at fault or was changed.
        open |= advanced.iter().flat_map(|s| &s.fields).any(|f| draft.names(&f.key) || draft.value(&f.key).is_some_and(|v| v != f.value));
        for f in everyday.iter_mut().chain(advanced.iter_mut()).flat_map(|s| s.fields.iter_mut()) {
            apply_draft(f, draft);
        }
    }
    let accounts: Vec<&str> = sections.iter().flat_map(|s| &s.fields).filter(|f| matches!(f.kind, Kind::Accounts | Kind::Verifiers)).map(|f| f.key.as_str()).collect();
    let lines: Vec<&str> = sections.iter().flat_map(|s| &s.fields).filter(|f| matches!(f.kind, Kind::LiveNow)).map(|f| f.key.as_str()).collect();
    // A refused save's boxes stay exactly as typed.
    let typed: Vec<&str> = match op.draft.as_ref().filter(|d| d.at.as_deref() == Some(DRAFT_AT)) {
        Some(d) => accounts.iter().chain(&lines).copied().filter(|k| d.value(k).is_some()).collect(),
        None => Vec::new(),
    };
    let fields = everyday.iter_mut().chain(advanced.iter_mut()).flat_map(|s| s.fields.iter_mut());
    let (beside, rest): (Vec<&mut FieldView>, Vec<&mut FieldView>) = fields.partition(|f| lines.contains(&f.key.as_str()));
    by_handle(state, rest.into_iter(), &accounts, &typed).await?;
    handle_beside(state, beside, &typed).await?;
    Ok(SettingsBlock { csrf: op.csrf.clone(), everyday, advanced, open, layout: Layout::Cards })
}

/// Lines that start with an account (`did site site`): the account shown
/// as "handle · DID", or "handle not found · DID", in the box (unless
/// `typed`) and in the saved, running and default values; its "saved by"
/// by handle. The save takes the DID after the dot.
async fn handle_beside(state: &AdminState, fields: Vec<&mut FieldView>, typed: &[&str]) -> Result<(), sqlx::Error> {
    let mut texts: Vec<&mut String> = Vec::new();
    let mut saved: Vec<&mut String> = Vec::new();
    for f in fields {
        saved.extend(f.saved.as_mut());
        if !typed.contains(&f.key.as_str()) {
            texts.push(&mut f.value);
        }
        texts.extend([&mut f.current, &mut f.default]);
        texts.extend(f.running.as_mut());
    }
    crate::admin::people::swap_dids(state, saved).await?;
    let mut people: Vec<(String, String)> = Vec::new();
    for t in &texts {
        for d in crate::admin::people::dids_in(t) {
            if !people.iter().any(|(x, _)| x == d) {
                people.push((d.to_string(), String::new()));
            }
        }
    }
    if people.is_empty() {
        return Ok(());
    }
    crate::admin::people::fill(state, people.iter_mut().map(|(d, h)| (d.as_str(), h)).collect()).await?;
    // Longest first, so a did:web never replaces part of a longer one.
    people.sort_by_key(|(d, _)| std::cmp::Reverse(d.len()));
    for t in texts {
        for (did, handle) in &people {
            let with = if handle.is_empty() { crate::admin::people::shown(did, None) } else { format!("{handle} · {did}") };
            *t = crate::admin::people::replace_word(t, did, &with);
        }
    }
    Ok(())
}

/// Accounts by handle: in an account field's box (unless `typed`: a
/// refused save's, kept as typed) and its saved, running and default
/// values, and in every field's "saved by"; an account with no
/// handle that checks out as "handle not found · DID", never a DID alone.
/// The save maps handles back, and takes the DID of such a line.
async fn by_handle<'a>(state: &AdminState, fields: impl Iterator<Item = &'a mut FieldView>, accounts: &[&str], typed: &[&str]) -> Result<(), sqlx::Error> {
    let mut texts: Vec<&mut String> = Vec::new();
    for f in fields {
        let account = accounts.contains(&f.key.as_str());
        texts.extend(f.saved.as_mut());
        if account {
            if !typed.contains(&f.key.as_str()) {
                texts.push(&mut f.value);
            }
            texts.extend([&mut f.current, &mut f.default]);
            texts.extend(f.running.as_mut());
        }
    }
    crate::admin::people::swap_dids(state, texts).await
}

/// The section a settings block's forms are in.
pub const DRAFT_AT: &str = "settings";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::menu::{OLD_GROUP_SLUGS, group_redirect};

    /// Every old settings group page redirects, and every key renders on a
    /// page that exists.
    #[test]
    fn every_old_group_redirects() {
        for slug in OLD_GROUP_SLUGS {
            assert!(group_redirect(slug).is_some(), "{slug}");
        }
        assert!(group_redirect("communities").is_some());
        for s in registry::sections(&["a".to_string()]) {
            assert!(place(&s) == Place::Page(s.home) && s.home.built(), "{}", s.title);
        }
    }

    /// A table row says who saved it, or that it is the default, and what
    /// waits.
    #[test]
    fn table_rows_in_words() {
        let field = |saved: Option<&str>, running: Option<&str>| FieldView {
            key: "k".into(),
            label: "l".into(),
            input: "text",
            value: String::new(),
            options: Vec::new(),
            unit: String::new(),
            current: String::new(),
            default: String::new(),
            file: None,
            version: 0,
            saved: saved.map(str::to_string),
            set_aside: None,
            file_notice: None,
            running: running.map(str::to_string),
            reset: None,
            invalid: false,
        };
        let row = |fields| SectionView { slug: "s".into(), title: "t".into(), help: "h".into(), applies: "Applies after a restart", warning: None, fields };
        let plain = row(vec![field(None, None), field(None, None)]);
        assert_eq!((plain.state(), plain.pills()), ("default".to_string(), Vec::new()));
        let saved = row(vec![field(Some("saved by cli, today"), Some("10")), field(Some("saved by cli, today"), None)]);
        assert_eq!((saved.state(), saved.pills()), ("saved by cli, today".to_string(), vec!["Waits for a restart"]));
    }

    /// Only whole DIDs are swapped for handles, and DIDs are found in
    /// lists and "saved by" lines.
    #[test]
    fn dids_become_handles_as_whole_words() {
        use crate::admin::people::{dids_in, replace_word};
        assert_eq!(replace_word("did:web:a.example; did:web:a.example:x", "did:web:a.example", "a.example"), "a.example; did:web:a.example:x");
        assert_eq!(replace_word("saved by did:plc:aaaaaaaaaaaaaaaaaaaaaaaa, 2026-11-16", "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "alice.test"), "saved by alice.test, 2026-11-16");
        assert_eq!(replace_word("did:web:a.example.org", "did:web:a.example", "a.example"), "did:web:a.example.org");
        let found: Vec<&str> = dids_in("saved by did:web:a.example, now\ndid:plc:aaaaaaaaaaaaaaaaaaaaaaaa; nope").collect();
        assert_eq!(found, vec!["did:web:a.example", "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"]);
    }
}
