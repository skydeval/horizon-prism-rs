//! The fill guard: no path may write a copy of a record a moderation
//! service took down. A source scan finds every non-test write of the
//! tables a takedown removes from, and requires each file that writes one
//! to be listed with its reason; in a file whose writers each check the
//! takedowns themselves, every writing function must call `refuses(` or
//! `clear(`, or take a `Cleared`. A takedown token is minted only in the
//! listed files, in a function that reads the live set.
//!
//! It lives here because it names the private tables.

use std::path::{Path, PathBuf};

use regex::Regex;

/// The tables a takedown removes from.
const TABLES: &[&str] = &[
    "feed_items",
    "posts",
    "member_post_refs",
    "likes",
    "reposts",
    "follows",
    "blocks",
    "lists",
    "list_items",
    "list_blocks",
    "list_optouts",
    "starter_packs",
    "labeler_services",
    "actor_self_records",
    "threadgates",
    "postgates",
    "nearhorizon_poll_posts",
    "starter_pack_counts",
    "plural_records",
    "subscribed_list_items",
    "subscribed_lists",
    "private_posts",
    "private_threadgates",
    "private_postgates",
    "private_quote_refs",
    "outline_posts",
    "actors",
    "private_notifications",
];

/// Files whose writes all go through admission.
const ADMISSION: &[(&str, &str)] = &[
    ("firehose/writer.rs", "every record write is admitted under the scope read guard"),
    ("private_tier/ingest.rs", "written by the writer after admission, each upsert with a token"),
    ("subscriptions/copy.rs", "the writer's copy rule, each upsert with a token"),
];

/// Files whose writing functions each check the takedowns, with the
/// functions that write no copy of a record and why.
const CHECKED: &[(&str, &[(&str, &str)])] = &[
    ("subscriptions/sync.rs", &[("complete", "counts and the run's state"), ("owner_gone", "empties a gone owner's lists")]),
    ("plural/fill.rs", &[]),
    ("thread_outline/flush.rs", &[]),
    ("private_tier/value.rs", &[]),
];

/// Files that write only clears, identity columns or bookkeeping.
const BOOKKEEPING: &[(&str, &str)] = &[
    ("aggregations/purge.rs", "deletes, and clears of profiles and list purposes"),
    ("refract/purge.rs", "clears a profile"),
    ("subscriptions/list_phase.rs", "an empty active row and state changes"),
    ("identity/refresher.rs", "handle, status, endpoint and deletion marks"),
    ("firehose/backfill.rs", "identity columns"),
    ("refract/checker.rs", "identity columns"),
    ("db/schema_backfill.rs", "rewrites stored rows in place, adds none"),
    ("aggregations/pack_counts.rs", "derived counts of the packs stored"),
    ("private_tier/schema.rs", "a stored private post's subscribed-post fan-out: pointers only"),
    ("private_tier/poll_notices.rs", "a stored kryphocron post's poll notifications: pointers only"),
    ("indexing/full.rs", "an account status a takedown relay reported"),
    ("indexing/narrowing.rs", "deletes, and clears of the profiles a full trial wrote"),
    ("indexing/trial_check.rs", "deletes, and clears of the profiles a full trial left"),
    ("indexing/full_check.rs", "synthetic rows in its own scratch database, dropped after the check"),
];

/// Where a takedown token may be minted.
const MINTS: &[&str] = &["firehose/writer.rs", "subscriptions/sync.rs", "plural/fill.rs", "thread_outline/flush.rs", "private_tier/value.rs"];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn test_only(relative: &str) -> bool {
    let file = relative.rsplit('/').next().unwrap_or_default();
    file == "tests.rs"
        || file.ends_with("_tests.rs")
        || relative.contains("/tests/")
        || file == "test_support.rs"
        || relative.starts_with("test_support/")
        // Modules declared only under `#[cfg(test)]`.
        || ["db/sql_guard.rs", "private_contract/test_rows.rs"].contains(&relative)
}

/// The code of `text` before its first inline test module, comment lines
/// left out.
fn code_of(text: &str) -> String {
    let mut code = String::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        let next = lines.peek().map_or("", |l| l.trim());
        if crate::test_support::source::is_gate(line) && next.contains("mod ") && next.ends_with('{') {
            break;
        }
        if !line.trim_start().starts_with("//") {
            code.push_str(line);
            code.push('\n');
        }
    }
    code
}

/// Every source file as `(path under src/, whole text)`.
fn tree() -> Vec<(String, String)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut out: Vec<(String, String)> = files
        .into_iter()
        .map(|path| {
            let relative = path.strip_prefix(&root).expect("under src").to_string_lossy().replace('\\', "/");
            let text = std::fs::read_to_string(&path).expect("source");
            (relative, text)
        })
        .collect();
    out.sort();
    assert!(out.len() > 50, "the source tree was not found");
    out
}

/// A file's non-test code, cut into its items: each function, const or
/// static from its header to the next one.
fn segments(code: &str) -> Vec<(String, String)> {
    let header = Regex::new(
        r"(?m)^[ \t]*(?:pub(?:\([^)]*\))?[ \t]+)?(?:(?:const|async|unsafe)[ \t]+)*(?:fn[ \t]+([A-Za-z_][A-Za-z0-9_]*)|(?:const|static)[ \t]+([A-Z_][A-Z0-9_]*)[ \t]*:)",
    )
    .expect("regex");
    let starts: Vec<(usize, String)> = header
        .captures_iter(code)
        .filter_map(|c| {
            let m = c.get(0)?;
            let name = c.get(1).or_else(|| c.get(2))?.as_str().to_string();
            Some((m.start(), name))
        })
        .collect();
    let mut out = vec![("(top)".to_string(), code[..starts.first().map_or(code.len(), |s| s.0)].to_string())];
    for (i, (start, name)) in starts.iter().enumerate() {
        let end = starts.get(i + 1).map_or(code.len(), |s| s.0);
        out.push((name.clone(), code[*start..end].to_string()));
    }
    out
}

/// The consts whose value is exactly a scanned table's name.
fn table_consts(sources: &[(String, String)]) -> Vec<String> {
    let re = Regex::new(r#"const[ \t]+([A-Z_][A-Z0-9_]*)[ \t]*:[ \t]*&(?:'static[ \t]+)?str[ \t]*=[ \t]*"([a-z_][a-z0-9_]*)"[ \t]*;"#).expect("regex");
    let mut out = Vec::new();
    for (_, code) in sources {
        for c in re.captures_iter(code) {
            if TABLES.contains(&&c[2]) && !out.contains(&c[1].to_string()) {
                out.push(c[1].to_string());
            }
        }
    }
    out
}

/// The scanned tables an item writes: SQL text that inserts into, updates
/// or copies into one; or, in an item with a writing `format!`, a string
/// literal that is exactly one, or a const naming one.
fn writes(item: &str, consts: &[String]) -> Vec<String> {
    let sql = Regex::new(r"\b(?:INSERT[ \t\n]+INTO|UPDATE|COPY)[ \t\n]+([a-z_][a-z0-9_]*)\b").expect("regex");
    let builder = Regex::new(r#"format!\(\s*"[^"]*\b(?:INSERT|UPDATE|COPY)\b[^"]*\{"#).expect("regex");
    let literal = Regex::new(r#""([a-z_][a-z0-9_]*)""#).expect("regex");
    let mut out: Vec<String> = sql.captures_iter(item).map(|c| c[1].to_string()).filter(|t| TABLES.contains(&t.as_str())).collect();
    if builder.is_match(item) {
        out.extend(literal.captures_iter(item).map(|c| c[1].to_string()).filter(|t| TABLES.contains(&t.as_str())));
        for name in consts {
            let used = Regex::new(&format!(r"\b{name}\b")).expect("regex");
            if used.find_iter(item).count() > usize::from(item.contains(&format!("const {name}"))) {
                out.push(name.clone());
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Every problem the guard finds in `sources` (`(path under src/, non-test
/// code)`), with `consts` the table-naming consts.
fn problems(sources: &[(String, String)], consts: &[String]) -> Vec<String> {
    // A method call with an argument: a set's clear, not a collection's.
    let mint = Regex::new(r"\.clear\([^)]").expect("regex");
    let mut out = Vec::new();
    for (file, code) in sources {
        // The takedown module clears only.
        let listed = ADMISSION.iter().any(|(f, _)| f == file) || BOOKKEEPING.iter().any(|(f, _)| f == file) || file.starts_with("moderation/takedown");
        let checked = CHECKED.iter().find(|(f, _)| f == file);
        for (name, item) in segments(code) {
            let tables = writes(&item, consts);
            if !tables.is_empty() {
                match checked {
                    Some((_, exempt)) => {
                        let checks = item.contains("refuses(") || mint.is_match(&item) || item.contains("Cleared");
                        if !checks && !exempt.iter().any(|(f, _)| *f == name) {
                            out.push(format!("{file}: {name} writes {} without checking the takedowns", tables.join(", ")));
                        }
                    }
                    None if !listed => out.push(format!("{file}: {name} writes {}, and the file is not listed", tables.join(", "))),
                    None => {}
                }
            }
            if mint.is_match(&item) {
                let reads_live = item.contains("sets.takedowns") || item.contains(".takedowns()");
                let stale = item.contains("snapshot()") || item.contains("ScopeSets::default()");
                if !MINTS.contains(&file.as_str()) && !file.starts_with("moderation/takedowns") {
                    out.push(format!("{file}: {name} clears a URI of takedowns, and the file may not"));
                } else if !file.starts_with("moderation/takedowns") && (!reads_live || stale) {
                    out.push(format!("{file}: {name} clears a URI without reading the live set"));
                }
            }
        }
    }
    out
}

/// The tree as it stands passes, every listed file still writes, the value
/// repair's write among them, and no token is built outside its module.
#[test]
fn every_write_of_a_removed_table_checks_the_takedowns() {
    let tree = tree();
    let sources: Vec<(String, String)> = tree.iter().filter(|(f, _)| !test_only(f)).map(|(f, t)| (f.clone(), code_of(t))).collect();
    let consts = table_consts(&sources);
    assert!(consts.contains(&"PLURAL_TABLE".to_string()), "{consts:?}");
    let found = problems(&sources, &consts);
    assert!(found.is_empty(), "{found:#?}");
    for file in ADMISSION.iter().chain(BOOKKEEPING).map(|(f, _)| *f).chain(CHECKED.iter().map(|(f, _)| *f)) {
        let code = sources.iter().find(|(f, _)| f == file).map(|(_, c)| c).unwrap_or_else(|| panic!("{file} is gone"));
        assert!(segments(code).iter().any(|(_, item)| !writes(item, &consts).is_empty()), "{file} is listed and writes none");
    }
    // The value repair writes `private_posts` only behind its check.
    let value = &sources.iter().find(|(f, _)| f == "private_tier/value.rs").expect("value.rs").1;
    let writers: Vec<(String, String)> = segments(value).into_iter().filter(|(_, item)| !writes(item, &consts).is_empty()).collect();
    assert!(!writers.is_empty() && writers.iter().all(|(_, item)| item.contains("refuses(")), "{writers:?}");
    // Tests included; the compile-fail examples are comments.
    let built = Regex::new(r"\bCleared[ \t]*\{").expect("regex");
    for (file, text) in &tree {
        let code: String = text.lines().filter(|l| !l.trim_start().starts_with("//")).collect::<Vec<_>>().join("\n");
        if file != "moderation/takedowns.rs" {
            assert!(!built.is_match(&code), "{file} builds a token");
        }
    }
}

/// The guard's controls: each synthetic writer fails the scan, and a JSON key
/// that is a table's name does not.
#[test]
fn the_guard_catches_each_kind_of_writer() {
    let consts = vec!["PLURAL_TABLE".to_string()];
    let one = |file: &str, code: &str| problems(&[(file.to_string(), code.to_string())], &consts);
    assert_eq!(one("new/fill.rs", "async fn fill(c: &mut C) {\n    sqlx::query(\"INSERT INTO plural_records (uri) VALUES ($1)\");\n}\n").len(), 1);
    let checked = "async fn first(c: &mut C, t: &Takedowns) {\n    if t.refuses(u) { return; }\n    sqlx::query(\"INSERT INTO plural_records (uri) VALUES ($1)\");\n}\n\
                   async fn second(c: &mut C) {\n    sqlx::query(\"UPDATE plural_records SET cid = $2 WHERE uri = $1\");\n}\n";
    assert_eq!(one("plural/fill.rs", checked), ["plural/fill.rs: second writes plural_records without checking the takedowns"]);
    let repair = "async fn write(c: &mut C) {\n    sqlx::query(\"UPDATE private_posts SET record = $2 WHERE uri = $1\");\n}\n";
    assert_eq!(one("private_tier/value.rs", repair), ["private_tier/value.rs: write writes private_posts without checking the takedowns"]);
    let built = "async fn copy(c: &mut C) {\n    for t in [\"subscribed_list_items\"] {\n        sqlx::query(&format!(\"INSERT INTO {t} (uri) VALUES ($1)\"));\n    }\n}\n";
    assert_eq!(one("new/copy.rs", built).len(), 1);
    let by_const = "async fn put(c: &mut C) {\n    sqlx::query(&format!(\"UPDATE {} SET cid = $1\", rows::PLURAL_TABLE));\n}\n";
    assert_eq!(one("new/put.rs", by_const).len(), 1);
    let minted = "fn write(sets: &ScopeSets, uri: &str) {\n    let t = sets.takedowns.clear(uri);\n}\n";
    assert_eq!(one("new/mint.rs", minted).len(), 1);
    let stale = "async fn write(s: &ScopeState, uri: &str) {\n    let t = s.snapshot().await.takedowns.clear(uri);\n}\n";
    assert_eq!(one("subscriptions/sync.rs", stale).len(), 1);
    assert!(one("new/view.rs", "fn view() -> Value {\n    json!({ \"posts\": [] })\n}\n").is_empty());
    assert!(one("new/view.rs", "fn reset(v: &mut Vec<u8>) {\n    v.clear();\n}\n").is_empty());
}
