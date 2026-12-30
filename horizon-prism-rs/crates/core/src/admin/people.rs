//! A people list on an admin page (`people_list.html`), by handle, never
//! by DID: the operator types a handle, Prism keeps the DID, and each row
//! shows the account's current handle, looked up from the DID when the page
//! is drawn. A DID with no handle that checks out shows "handle not found"
//! with the DID in small text, so it can still be removed. One row per
//! person with its own Remove, an add field outside the fold, and a fold
//! closed past [`FOLD_AT`] rows with the count and an in-page filter.
//!
//! The Amp list is the first.
//!
//! Everywhere else a person shows, the same rule: the handle first, the
//! DID beside it at most, and "handle not found · DID" when no handle
//! checks out; never a DID alone ([`shown`], [`fill`], [`swap_dids`]).

use std::collections::HashMap;
use std::time::Duration;

use super::AdminState;

/// A list longer than this is folded when the page is drawn.
pub const FOLD_AT: usize = 20;
/// The most DIDs without a stored handle looked up live for one page.
pub const LOOKUPS: usize = 20;
/// How long those lookups may take together.
pub const LOOKUP_DEADLINE: Duration = Duration::from_secs(3);

/// One person on a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Person {
    pub did: String,
    /// The current handle; `None` when none checks out.
    pub handle: Option<String>,
    /// A short tag after the handle ("plan · until 2027-03-01"); empty for
    /// none.
    pub note: String,
}

impl Person {
    /// What the in-page filter matches: the handle, lower-case, else
    /// the DID.
    #[must_use]
    pub fn filter_text(&self) -> String {
        self.handle.as_deref().unwrap_or(&self.did).to_ascii_lowercase()
    }
}

/// One list as the template draws it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeopleList {
    /// Its section's id; the fold, filter and rows ids start with it.
    pub id: &'static str,
    pub title: String,
    pub help: String,
    /// What an empty list says.
    pub empty: String,
    /// The add form's action: takes `input`, a handle.
    pub add_action: &'static str,
    /// Each row's Remove action: takes `did`.
    pub remove_action: &'static str,
    pub rows: Vec<Person>,
}

impl PeopleList {
    /// Open when it is short.
    #[must_use]
    pub fn open(&self) -> bool {
        self.rows.len() <= FOLD_AT
    }

    /// The count in words: "1 person", "342 people".
    #[must_use]
    pub fn count(&self) -> String {
        match self.rows.len() {
            1 => "1 person".to_string(),
            n => format!("{n} people"),
        }
    }
}

/// The current handle of each of `dids` that has one: the one Prism
/// stores, else, for up to [`LOOKUPS`] of the rest within
/// [`LOOKUP_DEADLINE`], the DID document's handle when it resolves back to
/// the same DID.
///
/// # Errors
///
/// Database errors.
pub async fn handles(state: &AdminState, dids: &[String]) -> Result<HashMap<String, String>, sqlx::Error> {
    let rows: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT d.did, a.handle FROM dids d JOIN actors a ON a.id = d.id WHERE d.did = ANY($1)").bind(dids).fetch_all(&state.pool).await?;
    let mut out: HashMap<String, String> = rows.into_iter().filter_map(|(d, h)| h.filter(|h| !h.is_empty() && h != "handle.invalid").map(|h| (d, h))).collect();
    let missing: Vec<&String> = dids.iter().filter(|d| !out.contains_key(*d)).take(LOOKUPS).collect();
    if missing.is_empty() {
        return Ok(out);
    }
    let lookups = futures::future::join_all(missing.into_iter().map(|did| async move {
        let handle = state.identity.resolve_fresh(did).await.ok()?.claimed_handle?;
        (state.identity.resolve_handle(&handle).await.as_deref() == Some(did.as_str())).then(|| (did.clone(), handle))
    }));
    if let Ok(found) = tokio::time::timeout(LOOKUP_DEADLINE, lookups).await {
        out.extend(found.into_iter().flatten());
    }
    Ok(out)
}

/// What shows when no handle checks out for an account.
pub const NOT_FOUND: &str = "handle not found";

/// A person as text: the handle, else "handle not found · DID".
#[must_use]
pub fn shown(did: &str, handle: Option<&str>) -> String {
    match handle.filter(|h| !h.is_empty()) {
        Some(h) => h.to_string(),
        None => format!("{NOT_FOUND} · {did}"),
    }
}

/// The account a line of a box of accounts names: the DID after a shown
/// "… · DID", else the line as typed.
#[must_use]
pub fn typed_account(line: &str) -> &str {
    line.rsplit_once(" · ").map_or(line, |(_, did)| did).trim()
}

/// Fill each empty handle of `rows` (a DID and its handle) by
/// [`handles`]: one batch for the page.
///
/// # Errors
///
/// Database errors.
pub async fn fill(state: &AdminState, rows: Vec<(&str, &mut String)>) -> Result<(), sqlx::Error> {
    let dids: Vec<String> = rows.iter().filter(|(d, h)| h.is_empty() && d.starts_with("did:")).map(|(d, _)| (*d).to_string()).collect();
    if dids.is_empty() {
        return Ok(());
    }
    let found = handles(state, &dids).await?;
    for (did, handle) in rows {
        if handle.is_empty()
            && let Some(h) = found.get(did)
        {
            handle.clone_from(h);
        }
    }
    Ok(())
}

/// The DIDs in `text`: its words that are DIDs, trailing punctuation off.
pub fn dids_in(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| c.is_whitespace() || c == ';' || c == ',' || c == '"' || c == '\'' || c == '(')
        .map(|w| w.trim_end_matches(['.', ':', ')', '\'']).trim_end_matches("'s"))
        .filter(|w| w.starts_with("did:") && proto_blue::syntax::Did::is_valid(w))
}

/// Each of `texts` with every account DID in it shown by its handle
/// ([`handles`], one batch); a `did:plc` with none as "handle not found ·
/// DID"; any other DID (a service's `did:web`) as it is.
///
/// # Errors
///
/// Database errors.
pub async fn swap_dids(state: &AdminState, texts: Vec<&mut String>) -> Result<(), sqlx::Error> {
    let mut dids: Vec<String> = Vec::new();
    for t in &texts {
        for d in dids_in(t) {
            if !dids.iter().any(|x| x == d) {
                dids.push(d.to_string());
            }
        }
    }
    if dids.is_empty() {
        return Ok(());
    }
    let found = handles(state, &dids).await?;
    // Longest first, so a did:web never replaces part of a longer one.
    dids.sort_by_key(|d| std::cmp::Reverse(d.len()));
    for t in texts {
        for d in &dids {
            let to = match found.get(d) {
                Some(h) => h.clone(),
                None if d.starts_with("did:plc:") => shown(d, None),
                None => continue,
            };
            *t = replace_word(t, d, &to);
        }
    }
    Ok(())
}

/// `text` with every whole-word `did` replaced by `with`.
#[must_use]
pub fn replace_word(text: &str, did: &str, with: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find(did) {
        let end = i + did.len();
        let tail = &rest[end..];
        let continues = match tail.chars().next() {
            None => false,
            Some('.') => tail[1..].starts_with(char::is_alphanumeric),
            Some(c) => c.is_alphanumeric() || matches!(c, ':' | '-' | '_' | '%'),
        };
        let before_ok = rest[..i].chars().next_back().is_none_or(|c| !(c.is_alphanumeric() || matches!(c, ':' | '-' | '_' | '.' | '/')));
        out.push_str(&rest[..i]);
        out.push_str(if continues || !before_ok { did } else { with });
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(n: usize) -> PeopleList {
        PeopleList {
            id: "amp-list",
            title: "Amp list".into(),
            help: String::new(),
            empty: String::new(),
            add_action: "/a",
            remove_action: "/r",
            rows: (0..n).map(|i| Person { did: format!("did:plc:{i}"), handle: (i % 2 == 0).then(|| format!("P{i}.example")), note: String::new() }).collect(),
        }
    }

    #[test]
    fn folds_past_twenty_and_counts_in_words() {
        assert!(list(FOLD_AT).open());
        assert!(!list(FOLD_AT + 1).open());
        assert_eq!((list(0).count(), list(1).count(), list(342).count()), ("0 people".to_string(), "1 person".to_string(), "342 people".to_string()));
        let l = list(2);
        assert_eq!((l.rows[0].filter_text(), l.rows[1].filter_text()), ("p0.example".to_string(), "did:plc:1".to_string()));
    }

    #[test]
    fn a_person_shows_by_handle_or_says_none_was_found() {
        assert_eq!(shown("did:plc:a", Some("a.example")), "a.example");
        assert_eq!(shown("did:plc:a", None), "handle not found · did:plc:a");
        assert_eq!(typed_account("handle not found · did:plc:a"), "did:plc:a");
        assert_eq!(typed_account(" a.example "), "a.example");
        let words: Vec<&str> = dids_in("Ban did:plc:abc from Umbrae; at://did:plc:xyz/app.bsky.feed.post/1 and did:plc:def's ban.").collect();
        assert_eq!(words, ["did:plc:abc", "did:plc:def"]);
        assert_eq!(replace_word("Ban did:plc:abc, not did:plc:abcd or at://did:plc:abc/x", "did:plc:abc", "a.example"), "Ban a.example, not did:plc:abcd or at://did:plc:abc/x");
    }
}
