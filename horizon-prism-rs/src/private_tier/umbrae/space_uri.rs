//! Space URIs across Umbrae v0.5.0's change of form: Prism builds, stores
//! and serves only `at:space/{did}/{type}/{skey}[/{author}/{collection}/{rkey}]`
//! (every URI it writes comes from `Display`), and takes the old
//! `at://{did}/space/…` form wherever one is given to it, read as the new.
//!
//! - Input: an XRPC parameter or body, a label's subject, a cursor's
//!   position. [`accept`] rewrites one string, [`body`] every whole string
//!   of a JSON body; [`record`] and [`space`] parse either form.
//! - Stored record values are never rewritten: their bytes are the
//!   author's, hashed to their CID. A value is read for its refs through
//!   [`readable`], which upgrades whole-string old-form URIs in a copy, so
//!   a record written before the change still validates as it did.

use std::borrow::Cow;
use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde_json::Value;
use umbrae_core::drisl::{self, Value as D};
use umbrae_core::uri::{SpaceRecordUri, SpaceRef, UriError, upgrade_legacy};
use umbrae_sync::{Checked, SyncedRecord};

/// A space record URI in either form.
///
/// # Errors
///
/// As [`SpaceRecordUri::parse`], never [`UriError::LegacyForm`].
pub(crate) fn record(input: &str) -> Result<SpaceRecordUri, UriError> {
    match SpaceRecordUri::parse(input) {
        Err(UriError::LegacyForm) => SpaceRecordUri::parse_legacy(input),
        other => other,
    }
}

/// A space URI in either form.
///
/// # Errors
///
/// As [`SpaceRef::parse`], never [`UriError::LegacyForm`].
pub(crate) fn space(input: &str) -> Result<SpaceRef, UriError> {
    match SpaceRef::parse(input) {
        Err(UriError::LegacyForm) => SpaceRef::parse_legacy(input),
        other => other,
    }
}

/// `input` with an old-form space or space-record URI rewritten to the
/// new form; anything else as it is.
#[must_use]
pub(crate) fn accept(input: &str) -> Cow<'_, str> {
    upgrade_legacy(input).map_or(Cow::Borrowed(input), Cow::Owned)
}

/// [`accept`] for an owned string.
#[must_use]
pub(crate) fn accept_owned(input: String) -> String {
    upgrade_legacy(&input).unwrap_or(input)
}

/// Every whole string of `v` that is an old-form space URI, rewritten in
/// place. Returns how many changed.
pub(crate) fn accept_json(v: &mut Value) -> usize {
    match v {
        Value::String(s) => match upgrade_legacy(s) {
            Some(new) => {
                *s = new;
                1
            }
            None => 0,
        },
        Value::Array(a) => a.iter_mut().map(accept_json).sum(),
        Value::Object(m) => m.values_mut().map(accept_json).sum(),
        _ => 0,
    }
}

/// A JSON request body, its old-form space URIs taken as the new form.
///
/// # Errors
///
/// The body is not JSON, or not a `T`.
pub(crate) fn body<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    let mut v: Value = serde_json::from_slice(bytes)?;
    accept_json(&mut v);
    serde_json::from_value(v)
}

/// A record value to read refs from: a copy with its old-form space URIs
/// upgraded when it holds any, else the value itself. The stored bytes
/// are never changed.
#[must_use]
pub(crate) fn readable(map: &BTreeMap<String, D>) -> Cow<'_, BTreeMap<String, D>> {
    let mut v = D::Map(map.clone());
    if umbrae_lexicons::upgrade_space_uris(&mut v) == 0 {
        return Cow::Borrowed(map);
    }
    match v {
        D::Map(m) => Cow::Owned(m),
        _ => Cow::Borrowed(map),
    }
}

/// A stored value's map, read through [`readable`]; `None` when it does
/// not decode to a map.
#[must_use]
pub(crate) fn decode_readable(bytes: &[u8]) -> Option<BTreeMap<String, D>> {
    let D::Map(m) = drisl::decode(bytes).ok()? else { return None };
    Some(readable(&m).into_owned())
}

/// A synced record's check, its value read through [`readable`]: a record
/// Umbrae refuses only for its old-form refs checks as it did before the
/// change. Any other outcome is Umbrae's own.
#[must_use]
pub(crate) fn checked(record: &SyncedRecord) -> Cow<'_, Checked> {
    if !matches!(record.checked, Checked::Invalid(_)) {
        return Cow::Borrowed(&record.checked);
    }
    match readable(&record.value) {
        Cow::Owned(up) => Cow::Owned(umbrae_sync::check(&record.uri, &up)),
        Cow::Borrowed(_) => Cow::Borrowed(&record.checked),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const OLD: &str = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
    const NEW: &str = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:bbbbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
    const OLD_SPACE: &str = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space/3mbbbbbbbbbb2";
    const NEW_SPACE: &str = "at:space/did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/3mbbbbbbbbbb2";
    const PUBLIC: &str = "at://did:plc:cccccccccccccccccccccccc/app.bsky.feed.post/3mbaaaaaaaaa2";

    /// Built URIs are the new form; either form parses to the same one.
    #[test]
    fn emits_the_new_form_and_reads_both() {
        let r = record(OLD).expect("old form");
        assert_eq!(r.to_string(), NEW);
        assert_eq!(record(NEW).expect("new form"), r);
        assert_eq!(space(OLD_SPACE).expect("old space").to_string(), NEW_SPACE);
        assert_eq!(space(NEW_SPACE).expect("new space").to_string(), NEW_SPACE);
        assert_eq!(r.space().to_string(), NEW_SPACE);
        assert!(record(PUBLIC).is_err());
        assert!(SpaceRecordUri::parse(OLD).is_err());
    }

    /// Legacy input is taken as the new form; anything else is untouched.
    #[test]
    fn accepts_legacy_input() {
        assert_eq!(accept(OLD), NEW);
        assert_eq!(accept(NEW), NEW);
        assert_eq!(accept(PUBLIC), PUBLIC);
        assert_eq!(accept_owned(OLD_SPACE.to_string()), NEW_SPACE);
        #[derive(serde::Deserialize)]
        struct In {
            uri: String,
            uris: Vec<String>,
            text: String,
        }
        let raw = json!({"uri": OLD, "uris": [OLD, PUBLIC, NEW], "text": format!("see {OLD}")}).to_string();
        let got: In = body(raw.as_bytes()).expect("body");
        assert_eq!(got.uri, NEW);
        assert_eq!(got.uris, [NEW, PUBLIC, NEW]);
        assert_eq!(got.text, format!("see {OLD}"), "prose is never rewritten");
    }

    /// A stored value is read with its refs upgraded; the map itself is
    /// left alone.
    #[test]
    fn stored_values_read_upgraded() {
        let value = json!({"$type": "tools.umbrae.post", "text": "hi", "createdAt": "2026-11-14T10:00:00.000Z",
            "reply": {"root": {"uri": OLD, "cid": "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5r2pq3cntjy7kye"},
                      "parent": {"uri": PUBLIC, "cid": "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5r2pq3cntjy7kye"}}});
        let map = umbrae_sync::json::to_map(&value).expect("map");
        let read = readable(&map);
        assert!(matches!(read, Cow::Owned(_)));
        let D::Map(reply) = &read["reply"] else { panic!("reply") };
        let D::Map(root) = &reply["root"] else { panic!("root") };
        assert_eq!(root["uri"].as_text(), Some(NEW));
        let D::Map(orig) = &map["reply"] else { panic!("reply") };
        let D::Map(orig_root) = &orig["root"] else { panic!("root") };
        assert_eq!(orig_root["uri"].as_text(), Some(OLD), "the stored value is not changed");
        let bytes = drisl::encode(&D::Map(map.clone())).expect("encode");
        assert_eq!(decode_readable(&bytes).as_ref(), Some(&read.into_owned()));
        let plain = umbrae_sync::json::to_map(&json!({"text": "x"})).expect("map");
        assert!(matches!(readable(&plain), Cow::Borrowed(_)));
    }

    /// Migration 0091: an old-form row becomes the new form, as
    /// `upgrade_legacy` makes it; a new-form row, a public at-URI, a DID
    /// and an odd shape are unchanged; arrays keep their order; record
    /// bytes are not touched.
    #[tokio::test]
    async fn migration_0091_rewrites_old_rows_only() {
        let Some(db) = crate::test_support::fresh_db("umbrae_migration_0091").await else { return };
        let p = &db.pool;
        let new_b = NEW.replace("3mbaaaaaaaaa2", "3mbaaaaaaaab2");
        let old_b = OLD.replace("3mbaaaaaaaaa2", "3mbaaaaaaaab2");
        let odd = "at://did:plc:aaaaaaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space";
        let value = b"stored bytes".to_vec();
        let id: i64 = sqlx::query_scalar("INSERT INTO private_spaces (uri, authority, kind) VALUES ($1, 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', 'group') RETURNING id")
            .bind(OLD_SPACE)
            .fetch_one(p)
            .await
            .expect("space");
        let row = "INSERT INTO private_space_records (space_id, repo, collection, rkey, uri, cid, value, checked, reply_root, reply_parent, quote) \
                   VALUES ($1, 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb', 'tools.umbrae.post', $2, $3, 'bafy', $4, 'post', $5, $6, $7)";
        for (rkey, uri, root, parent, quote) in [
            ("3mbaaaaaaaaa2", OLD, Some(OLD), Some(PUBLIC), None),
            ("3mbaaaaaaaab2", new_b.as_str(), Some(NEW), Some("did:plc:cccccccccccccccccccccccc"), Some(odd)),
        ] {
            sqlx::query(row).bind(id).bind(rkey).bind(uri).bind(&value).bind(root).bind(parent).bind(quote).execute(p).await.expect("row");
        }
        sqlx::query(
            "INSERT INTO private_umbrae_threadgates (space_id, repo, collection, rkey, post_uri, has_allow, hidden) \
             VALUES ($1, 'did:plc:bbbbbbbbbbbbbbbbbbbbbbbb', 'tools.umbrae.post', '3mbaaaaaaaaa2', $2, true, $3)",
        )
        .bind(id)
        .bind(OLD)
        .bind(vec![old_b.clone(), PUBLIC.to_string(), NEW.to_string()])
        .execute(p)
        .await
        .expect("gate");
        for subject in [OLD, PUBLIC] {
            sqlx::query("INSERT INTO labels (subject, val) VALUES ($1, '!hide')").bind(subject).execute(p).await.expect("label");
            sqlx::query("INSERT INTO takedowns (subject, state) VALUES ($1, 'active')").bind(subject).execute(p).await.expect("takedown");
            sqlx::query("INSERT INTO external_labels (src, uri, val, neg, cts, verified, seq) VALUES ('did:plc:dddddddddddddddddddddddd', $1, '!hide', false, now(), true, 1)")
                .bind(subject)
                .execute(p)
                .await
                .expect("external");
        }

        // 0130 appended a column to the view, which 0091's replace cannot drop.
        sqlx::query("DROP VIEW enforced_labels").execute(p).await.expect("drop view");
        sqlx::raw_sql(include_str!("../../../migrations/0091_umbrae_space_uris.sql")).execute(p).await.expect("0091 runs");

        let space: String = sqlx::query_scalar("SELECT uri FROM private_spaces WHERE id = $1").bind(id).fetch_one(p).await.expect("space");
        assert_eq!(space, NEW_SPACE);
        type Row = (String, Option<String>, Option<String>, Option<String>, Vec<u8>);
        let rows: Vec<Row> = sqlx::query_as("SELECT uri, reply_root, reply_parent, quote, value FROM private_space_records ORDER BY rkey").fetch_all(p).await.expect("rows");
        assert_eq!(rows[0], (NEW.to_string(), Some(NEW.to_string()), Some(PUBLIC.to_string()), None, value.clone()));
        assert_eq!(rows[1], (new_b.clone(), Some(NEW.to_string()), Some("did:plc:cccccccccccccccccccccccc".to_string()), Some(odd.to_string()), value.clone()));
        for (old, migrated) in [(OLD, &rows[0].0), (OLD_SPACE, &space)] {
            assert_eq!(upgrade_legacy(old).as_deref(), Some(migrated.as_str()), "as upgrade_legacy does");
        }
        assert_eq!(upgrade_legacy(odd), None, "an odd shape is no URI to upgrade");
        let (post, hidden): (String, Vec<String>) = sqlx::query_as("SELECT post_uri, hidden FROM private_umbrae_threadgates").fetch_one(p).await.expect("gate");
        assert_eq!(post, NEW);
        assert_eq!(hidden, [new_b, PUBLIC.to_string(), NEW.to_string()]);
        for sql in ["SELECT subject FROM labels ORDER BY subject COLLATE \"C\"", "SELECT subject FROM takedowns ORDER BY subject COLLATE \"C\"", "SELECT uri FROM external_labels ORDER BY uri COLLATE \"C\""] {
            let got: Vec<String> = sqlx::query_scalar(sql).fetch_all(p).await.expect(sql);
            assert_eq!(got, [PUBLIC, NEW], "{sql}");
        }
        // The view takes the new form: a public source's `!hide` of a
        // hidden post is not bound (the kryphocron role's), the public
        // post's is.
        sqlx::query("INSERT INTO moderation_sources (did, role) VALUES ('did:plc:dddddddddddddddddddddddd', 'public')").execute(p).await.expect("source");
        let enforced: Vec<String> = sqlx::query_scalar("SELECT subject FROM enforced_labels WHERE subject IN ($1, $2) ORDER BY subject COLLATE \"C\"")
            .bind(PUBLIC)
            .bind(NEW)
            .fetch_all(p)
            .await
            .expect("view");
        assert_eq!(enforced, [PUBLIC, PUBLIC, NEW], "the operator's two, the service's public one");
        db.drop_db().await;
    }
}
