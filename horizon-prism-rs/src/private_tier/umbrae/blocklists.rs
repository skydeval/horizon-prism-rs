//! Hidden block lists, enforced (umbrae-sync §31).
//!
//! - An owner's `tools.umbrae.list`, its `tools.umbrae.listitem`s and
//!   `#list` exemptions live in the owner's only-me space. A list blocks
//!   when `umbrae::list::list_action` says so (Umbrae v0.10.0): a mod list
//!   only by the owner's own `listSubscription` with `action: block`; a
//!   legacy block list by default, its subscription's action ruling once
//!   there is one; a curate list never. Each apply of that space recomputes the owner's
//!   blocked set into `private_umbrae_blocks`; the set goes with the space.
//! - **Both ways** ([`super::context::Ctx`]): a listed pair is a block for
//!   every access check, ORed in as `true` only.
//! - **Follows** (the list follow exemption): a list's pair, a block or a
//!   mute, is not in effect while its owner follows the listed account,
//!   publicly or by an Umbrae follow in its only-me space; lifted both
//!   ways, read with every pair. A block-space pair never is.
//! - **Interactions**: a reply by B under a post whose parent or root
//!   author lists B is dropped with its subtree; a like or repost of, and a
//!   quote embed of, such an author's post by B is dropped (the quote post
//!   stays, its embed the block notice: `tools.umbrae.community.defs#blockedPost`
//!   for a hidden post, `#viewBlocked` for a public one). In SQL before any page limit where
//!   a list is paged; batched by pair where it is counted.
//! - A subscribed mute list mutes one way (`super::lists`). The owner's
//!   own mute and curate lists unsubscribed, label and labeler exemptions
//!   and exemptions naming public or shared lists are left to Horizon. Shared list spaces
//!   are never synced. The lists themselves are never served.
//! - **Hidden blocks** (Umbrae v0.10.6): the native blocks in an owner's
//!   block space, held on the owner's delegation, go into the same table
//!   marked `hidden`, enforced alike. The two accounts are told, as with a
//!   public block (`getAccess` and `unfollow` `blocked`, `requestFollow`
//!   `BlockedByActor`, `getRelationships`, the block notice, Umbrae
//!   v0.10.8); nobody else ever is: to a third party a quote across a pair
//!   that is only hidden is `#viewNotFound`.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use sqlx::{PgConnection, PgPool};
use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae::list::{ListAction, list_action};
use umbrae_lexicons::{ExemptionKind, ListRef, ListSubscription, Record};

/// SQL: the author DID of the record URI in `col`: a hidden record's
/// author segment, a public record's authority.
pub(crate) fn author_sql(col: &str) -> String {
    format!("(CASE WHEN left({col}, 9) = '{}' THEN split_part({col}, '/', 5) ELSE split_part({col}, '/', 3) END)", umbrae_core::uri::SPACE_URI_PREFIX)
}

/// SQL: the row by `repo` is on no hidden block list of the author of any
/// of the URIs in `subjects`.
pub(crate) fn not_listed_by(repo: &str, subjects: &[&str]) -> String {
    let owners: Vec<String> = subjects.iter().map(|s| author_sql(s)).collect();
    format!("NOT EXISTS (SELECT 1 FROM private_umbrae_blocks ub WHERE ub.blocked = {repo} AND ub.owner IN ({}) AND {})", owners.join(", "), in_effect("ub"))
}

/// SQL: the held pair `ub` (an alias of `private_umbrae_blocks`) is in
/// effect. A block space's pair always is: a block of one account is never
/// lifted. A list's pair, by the owner's own list or one it subscribes to,
/// only while the owner doesn't follow the listed account: the list follow
/// exemption (`schema::subscriber_follows`), read with the pair, so an
/// unfollow applies the list again at once. Both ways: a pair is lifted by
/// its owner's follow whichever side the viewer is.
fn in_effect(ub: &str) -> String {
    format!("({ub}.hidden OR NOT {})", crate::private_tier::schema::subscriber_follows(&format!("{ub}.owner"), &format!("{ub}.blocked")))
}

/// The author DID of a record URI, as [`author_sql`] reads it.
pub(crate) fn uri_author(uri: &str) -> Option<String> {
    if umbrae_core::uri::is_space_uri(uri) {
        return super::space_uri::record(uri).ok().map(|u| u.author().to_string());
    }
    uri.strip_prefix("at://")?.split('/').next().filter(|d| !d.is_empty()).map(str::to_string)
}

/// Of `pairs` (`owner`, `actor`), the ones where `owner` lists `actor`:
/// one statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn listed(pool: &PgPool, pairs: &[(String, String)]) -> Result<HashSet<(String, String)>, sqlx::Error> {
    if pairs.is_empty() {
        return Ok(HashSet::new());
    }
    let (owners, actors): (Vec<String>, Vec<String>) = pairs.iter().cloned().unzip();
    let rows: Vec<(String, String)> =
        sqlx::query_as(&format!("SELECT ub.owner, ub.blocked FROM private_umbrae_blocks ub WHERE (ub.owner, ub.blocked) IN (SELECT * FROM unnest($1::text[], $2::text[])) AND {}", in_effect("ub")))
            .bind(&owners)
            .bind(&actors)
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().collect())
}

/// Of `pairs` (`owner`, `actor`), the ones where `owner` blocks `actor`
/// only in its block space (Umbrae v0.10.6): enforced, and never shown as
/// a block notice to anyone but the two accounts. One statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn hidden_only(pool: &PgPool, pairs: &[(String, String)]) -> Result<HashSet<(String, String)>, sqlx::Error> {
    if pairs.is_empty() {
        return Ok(HashSet::new());
    }
    let (owners, actors): (Vec<String>, Vec<String>) = pairs.iter().cloned().unzip();
    let rows: Vec<(String, String)> = sqlx::query_as(&format!(
        "SELECT ub.owner, ub.blocked FROM private_umbrae_blocks ub WHERE (ub.owner, ub.blocked) IN (SELECT * FROM unnest($1::text[], $2::text[])) AND {} \
         GROUP BY ub.owner, ub.blocked HAVING bool_and(ub.hidden)",
        in_effect("ub")
    ))
    .bind(&owners)
    .bind(&actors)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}

/// The listed pairs `(owner, blocked, hidden)` between `viewer` and any of
/// `others`, either way: one statement. `hidden`: from the owner's block
/// space (Umbrae v0.10.6), a notice only to the two accounts.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn involving(pool: &PgPool, viewer: &str, others: &[String]) -> Result<Vec<(String, String, bool)>, sqlx::Error> {
    if others.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(&format!(
        "SELECT ub.owner, ub.blocked, ub.hidden FROM private_umbrae_blocks ub WHERE ((ub.owner = $1 AND ub.blocked = ANY($2)) OR (ub.blocked = $1 AND ub.owner = ANY($2))) AND {}",
        in_effect("ub")
    ))
    .bind(viewer)
    .bind(others)
    .fetch_all(pool)
    .await
}

/// Tests outside the tier: `owner` blocks `blocked` by a held pair, a
/// block space's when `space`, else a hidden block list's.
#[cfg(any(test, feature = "testing"))]
pub(crate) async fn test_hide(pool: &PgPool, owner: &str, blocked: &str, space: bool) {
    let uri = format!("at:space/{owner}/tools.umbrae.space/{}", if space { "blocks" } else { "self" });
    let id: i64 = sqlx::query_scalar("INSERT INTO private_spaces (uri, authority, kind) VALUES ($1, $2, $3) ON CONFLICT (uri) DO UPDATE SET kind = EXCLUDED.kind RETURNING id")
        .bind(&uri)
        .bind(owner)
        .bind(if space { "blocks" } else { "only_me" })
        .fetch_one(pool)
        .await
        .expect("space");
    sqlx::query("INSERT INTO private_umbrae_blocks (space_id, owner, blocked, hidden) VALUES ($1, $2, $3, $4)").bind(id).bind(owner).bind(blocked).bind(space).execute(pool).await.expect("hidden block");
}

/// Tests outside the tier: the held pairs can't be read any more.
#[cfg(any(test, feature = "testing"))]
pub(crate) async fn test_break_hidden(pool: &PgPool) {
    sqlx::query("ALTER TABLE private_umbrae_blocks RENAME TO private_umbrae_blocks_gone").execute(pool).await.expect("rename");
}

/// `tools.umbrae.actor.getRelationships` (Umbrae v0.10.8): for each of
/// `actors`, in order, `(blocked_by, blocking)`: whether it blocks `viewer`
/// in its block space, and whether `viewer` blocks it in its own (false
/// when that space isn't held here), by `umbrae::access::hidden_relationship`
/// over the held pairs between them. Hidden blocks only. One statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn relationships(pool: &PgPool, viewer: &str, actors: &[String]) -> Result<Vec<(String, bool, bool)>, sqlx::Error> {
    let rows: Vec<(String, String)> = if actors.is_empty() {
        Vec::new()
    } else {
        sqlx::query_as("SELECT owner, blocked FROM private_umbrae_blocks WHERE hidden AND ((owner = $1 AND blocked = ANY($2)) OR (blocked = $1 AND owner = ANY($2)))")
            .bind(viewer)
            .bind(actors)
            .fetch_all(pool)
            .await?
    };
    let mut held: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (owner, blocked) in rows {
        held.entry(owner).or_default().insert(blocked);
    }
    Ok(actors
        .iter()
        .map(|a| {
            let r = umbrae::access::hidden_relationship(viewer, a, &held);
            (a.clone(), r.blocked_by, r.blocking)
        })
        .collect())
}

/// Whether `owner` blocks `other` in its block space (Umbrae v0.10.6).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn hides(pool: &PgPool, owner: &str, other: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_umbrae_blocks WHERE owner = $1 AND blocked = $2 AND hidden)").bind(owner).bind(other).fetch_one(pool).await
}

/// Recompute the owner's hidden blocks from block space `space_id`'s held
/// rows, inside its apply (Umbrae v0.10.6): the subjects of the owner's
/// valid blocks there (`umbrae::access::hidden_blocks`), a deleted account
/// left out. Applied whatever the space's policy or age: a block denies,
/// so it fails closed; the space's deletion drops them. Returns the
/// accounts blocked.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn recompute_hidden(conn: &mut PgConnection, space_id: i64, space: &SpaceRef) -> Result<usize, sqlx::Error> {
    let owner = space.authority();
    let rows: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'block'").bind(space_id).bind(owner).fetch_all(&mut *conn).await?;
    let parsed: Vec<(SpaceRecordUri, BTreeMap<String, umbrae_core::drisl::Value>)> =
        rows.iter().filter_map(|(uri, value)| Some((SpaceRecordUri::parse(uri).ok()?, super::space_uri::decode_readable(value)?))).collect();
    let mut blocked: Vec<String> = umbrae::access::hidden_blocks(space, parsed.iter().map(|(u, m)| (u, m))).into_iter().collect();
    if !blocked.is_empty() {
        let gone: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&blocked).fetch_all(&mut *conn).await?.into_iter().collect();
        blocked.retain(|b| !gone.contains(b));
    }
    sqlx::query("DELETE FROM private_umbrae_blocks WHERE (space_id = $1 OR owner = $2) AND hidden").bind(space_id).bind(owner).execute(&mut *conn).await?;
    if !blocked.is_empty() {
        sqlx::query("INSERT INTO private_umbrae_blocks (space_id, owner, blocked, hidden) SELECT $1, $2, b, true FROM unnest($3::text[]) AS u (b) ON CONFLICT DO NOTHING")
            .bind(space_id)
            .bind(owner)
            .bind(&blocked)
            .execute(&mut *conn)
            .await?;
    }
    Ok(blocked.len())
}

/// The accounts the owner of only-me `space` blocks by its held rows:
/// every item of a held block list, less those with a `#list` exemption
/// naming that same list, never the owner.
pub(crate) fn blocked_by(space: &SpaceRef, rows: &[(String, Vec<u8>)]) -> BTreeSet<String> {
    let owner = space.authority();
    let mut block_lists: HashSet<String> = HashSet::new();
    let mut items: Vec<(String, String)> = Vec::new();
    let mut exempt: HashSet<(String, String)> = HashSet::new();
    let subs = subscriptions(space, rows);
    for (uri, value) in rows {
        let Ok(u) = SpaceRecordUri::parse(uri) else { continue };
        if u.space() != space || u.author() != owner {
            continue;
        }
        let Some(m) = super::space_uri::decode_readable(value) else { continue };
        match umbrae_lexicons::validate_record(&u, &m) {
            Ok(Some(Record::List(l))) if list_action(owner, &u, &l, subs.iter(), false) == Some(ListAction::Block) => {
                block_lists.insert(u.rkey().to_string());
            }
            Ok(Some(Record::ListItem(i))) => {
                if let Some(list) = i.list {
                    items.push((list, i.subject));
                }
            }
            Ok(Some(Record::Exemption(e))) => {
                if let ExemptionKind::List(ListRef::Hidden(l)) = &e.kind
                    && l.space() == space
                    && l.author() == owner
                    && l.collection() == umbrae_lexicons::LIST
                {
                    exempt.insert((l.rkey().to_string(), e.subject.clone()));
                }
            }
            _ => {}
        }
    }
    items
        .into_iter()
        .filter(|(list, subject)| block_lists.contains(list) && subject != owner && !exempt.contains(&(list.clone(), subject.clone())))
        .map(|(_, subject)| subject)
        .collect()
}

/// The owner's own list subscriptions among only-me `space`'s held rows:
/// whatever the owner applies comes only from these (Umbrae v0.10.0).
pub(crate) fn subscriptions(space: &SpaceRef, rows: &[(String, Vec<u8>)]) -> Vec<ListSubscription> {
    let owner = space.authority();
    rows.iter()
        .filter_map(|(uri, value)| {
            let u = SpaceRecordUri::parse(uri).ok()?;
            if u.space() != space || u.author() != owner {
                return None;
            }
            match umbrae_lexicons::validate_record(&u, &super::space_uri::decode_readable(value)?) {
                Ok(Some(Record::ListSubscription(s))) => Some(s),
                _ => None,
            }
        })
        .collect()
}

/// The `(list rkey, subject)` items of the owner's held lists of any
/// purpose, for the threadgate's `#listRule` (§32.4): never the
/// owner. Exemptions are block-only and don't apply.
pub(crate) fn items_of(space: &SpaceRef, rows: &[(String, Vec<u8>)]) -> BTreeSet<(String, String)> {
    let owner = space.authority();
    let mut lists: HashSet<String> = HashSet::new();
    let mut items: Vec<(String, String)> = Vec::new();
    for (uri, value) in rows {
        let Ok(u) = SpaceRecordUri::parse(uri) else { continue };
        if u.space() != space || u.author() != owner {
            continue;
        }
        let Some(m) = super::space_uri::decode_readable(value) else { continue };
        match umbrae_lexicons::validate_record(&u, &m) {
            Ok(Some(Record::List(_))) => {
                lists.insert(u.rkey().to_string());
            }
            Ok(Some(Record::ListItem(i))) => {
                if let Some(list) = i.list {
                    items.push((list, i.subject));
                }
            }
            _ => {}
        }
    }
    items.into_iter().filter(|(list, subject)| lists.contains(list) && subject != owner).collect()
}

/// Recompute the owner's blocked set, muted set and list items from
/// only-me space `space_id`'s held rows, inside its apply; a deleted
/// account is left out of each (§32.E). Returns the accounts
/// blocked.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn recompute(conn: &mut PgConnection, space_id: i64, space: &SpaceRef) -> Result<usize, sqlx::Error> {
    let owner = space.authority();
    let rows: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked IN ('list', 'listitem', 'exemption', 'list_subscription')")
            .bind(space_id)
            .bind(owner)
            .fetch_all(&mut *conn)
            .await?;
    let mut blocked: Vec<String> = blocked_by(space, &rows).into_iter().collect();
    // The items of the lists the owner subscribes to and may still read
    // (umbrae-communities design §11): a block list's blocked, a mute
    // list's muted, block winning.
    let subs = subscriptions(space, &rows);
    let applied = super::lists::subscribed(conn, space_id, space, &subs).await?;
    for b in applied.blocks {
        if !blocked.contains(&b) {
            blocked.push(b);
        }
    }
    let mut muted: Vec<String> = applied.mutes.into_iter().filter(|m| !blocked.contains(m)).collect();
    let mut items: Vec<(String, String)> = items_of(space, &rows).into_iter().collect();
    let named: Vec<String> = blocked.iter().chain(muted.iter()).chain(items.iter().map(|(_, s)| s)).cloned().collect();
    let gone: HashSet<String> = if named.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&named).fetch_all(&mut *conn).await?.into_iter().collect()
    };
    blocked.retain(|b| !gone.contains(b));
    muted.retain(|m| !gone.contains(m));
    items.retain(|(_, s)| !gone.contains(s));
    sqlx::query("DELETE FROM private_umbrae_mutes WHERE space_id = $1 OR owner = $2").bind(space_id).bind(owner).execute(&mut *conn).await?;
    if !muted.is_empty() {
        sqlx::query("INSERT INTO private_umbrae_mutes (space_id, owner, muted) SELECT $1, $2, m FROM unnest($3::text[]) AS u (m) ON CONFLICT DO NOTHING")
            .bind(space_id)
            .bind(owner)
            .bind(&muted)
            .execute(&mut *conn)
            .await?;
    }
    sqlx::query("DELETE FROM private_umbrae_list_items WHERE space_id = $1 OR owner = $2").bind(space_id).bind(owner).execute(&mut *conn).await?;
    if !items.is_empty() {
        let (lists, subjects): (Vec<String>, Vec<String>) = items.into_iter().unzip();
        sqlx::query(
            "INSERT INTO private_umbrae_list_items (space_id, owner, list_rkey, subject) SELECT $1, $2, l, s FROM unnest($3::text[], $4::text[]) AS u (l, s) ON CONFLICT DO NOTHING",
        )
        .bind(space_id)
        .bind(owner)
        .bind(&lists)
        .bind(&subjects)
        .execute(&mut *conn)
        .await?;
    }
    sqlx::query("DELETE FROM private_umbrae_blocks WHERE (space_id = $1 OR owner = $2) AND NOT hidden").bind(space_id).bind(owner).execute(&mut *conn).await?;
    if !blocked.is_empty() {
        sqlx::query("INSERT INTO private_umbrae_blocks (space_id, owner, blocked) SELECT $1, $2, b FROM unnest($3::text[]) AS u (b) ON CONFLICT DO NOTHING")
            .bind(space_id)
            .bind(owner)
            .bind(&blocked)
            .execute(&mut *conn)
            .await?;
    }
    Ok(blocked.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uri_authors() {
        let hidden = "at:space/did:plc:aliceaaaaaaaaaaaaaaaaaaa/tools.umbrae.space/self/did:plc:bobbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
        assert_eq!(uri_author(hidden).as_deref(), Some("did:plc:bobbbbbbbbbbbbbbbbbbbbbb"));
        let old = "at://did:plc:aliceaaaaaaaaaaaaaaaaaaa/space/tools.umbrae.space/self/did:plc:bobbbbbbbbbbbbbbbbbbbbbb/tools.umbrae.post/3mbaaaaaaaaa2";
        assert_eq!(uri_author(old).as_deref(), Some("did:plc:bobbbbbbbbbbbbbbbbbbbbbb"));
        assert_eq!(uri_author("at://did:plc:c/app.bsky.feed.post/3k").as_deref(), Some("did:plc:c"));
        assert_eq!(uri_author("https://x"), None);
        assert!(author_sql("x").contains("'/', 5") && not_listed_by("r", &["p", "q"]).contains("ub.blocked = r"));
    }
}
