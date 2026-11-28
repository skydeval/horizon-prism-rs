//! A people list on an admin page (`people_list.html`), by handle, never
//! by DID: the operator types a handle, Prism keeps the DID, and each row
//! shows the account's current handle, looked up from the DID when the page
//! is drawn. A DID with no handle that checks out shows "Handle not found"
//! with the DID in small text, so it can still be removed. One row per
//! person with its own Remove, an add field outside the fold, and a fold
//! closed past [`FOLD_AT`] rows with the count and an in-page filter.
//!
//! The Amp list is the first.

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
}
