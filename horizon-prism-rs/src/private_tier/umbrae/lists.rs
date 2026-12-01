//! Shareable lists and list subscriptions (umbrae-communities design §11).
//!
//! - A `tools.umbrae.list` may live in any audience space (its audience is
//!   the space's); its items are `tools.umbrae.listitem`s by the same
//!   author in the same space naming it by key.
//! - A `tools.umbrae.listSubscription` lives in its owner's only-me space.
//!   It is served to its owner only, while they may still see the list.
//! - **Enforcement**: each of a subscriber's own subscriptions resolves by
//!   `umbrae::list::list_action` (Umbrae v0.10.0: matched by URI, block over
//!   mute; a legacy list by its default) for a list whose space they may
//!   still read, recomputed with their own lists and again when the list's
//!   space changes.
//!   - A **block** adds the list's items to the subscriber's blocked set,
//!     a block both ways.
//!   - A **mute** adds them to the subscriber's muted set
//!     (`private_umbrae_mutes`), one way: on Prism's hidden, community and
//!     private surfaces the subscriber's feeds and timelines (the hidden
//!     Following timeline too) leave out a muted author's posts and
//!     reposts, threads leave out a muted author's replies with their
//!     subtrees, and notifications from a muted account are dropped. The
//!     muted account sees the subscriber as before. Public timelines are
//!     the client's to mute.
//!   - Block wins: an account both blocked and muted is only blocked. The
//!     subscriber is never in either set.
//!   - Neither applies to an account the subscriber follows, publicly or by
//!     an Umbrae follow (the list follow exemption), read with each use.
//! - **Public mod lists** (Umbrae v0.10.3): a subscription may name a
//!   public `app.bsky.graph.list`; `umbrae::list::public_list_action`
//!   resolves it from the purpose Prism holds for that list, and a block
//!   or a mute takes the list's held items. A public list Prism doesn't
//!   hold applies nothing.
//! - **Community lists**: a writer's lists in their community space reach
//!   the community's members, a list's `avatar` through `getBlob`; only a
//!   writer has a community space, so a reader never has a shareable list.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae::list::{ListAction, list_action};
use umbrae_lexicons::{LIST, LISTITEM, ListSubscription, PublicUri, Purpose, Record};

use super::context::Ctx;
use super::cursor::Keyset;
use super::serve::{MAX_LIMIT, Page, PostRow, restricted};
use super::{Kind, Umbrae};

fn purpose_word(p: Purpose) -> &'static str {
    match p {
        Purpose::Block => "block",
        Purpose::Mute => "mute",
        Purpose::Mod => "mod",
        Purpose::Curate => "curate",
        // Umbrae v0.10.6: a starter pack's list; never applied.
        Purpose::Reference => "reference",
        // A purpose added later reads as nothing to apply.
        _ => "unknown",
    }
}

/// What the owner's subscriptions apply: the accounts blocked and the
/// accounts muted, never the owner, a blocked account never also muted.
#[derive(Debug, Clone, Default)]
pub(crate) struct Applied {
    pub blocks: BTreeSet<String>,
    pub mutes: BTreeSet<String>,
}

/// The subscriptions owner `space`'s held rows name, and the accounts the
/// subscribed lists the owner may still read hold, by how each applies,
/// inside the only-me apply: the subscriptions replaced, the accounts
/// returned for the blocked and muted sets.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn subscribed(conn: &mut PgConnection, space_id: i64, space: &SpaceRef, subs: &[ListSubscription]) -> Result<Applied, sqlx::Error> {
    let owner = space.authority();
    let rows: Vec<(String, Option<String>)> =
        sqlx::query_as("SELECT uri, reply_parent FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'list_subscription'").bind(space_id).bind(owner).fetch_all(&mut *conn).await?;
    sqlx::query("DELETE FROM private_umbrae_list_subscriptions WHERE space_id = $1 OR owner = $2").bind(space_id).bind(owner).execute(&mut *conn).await?;
    let mut out = Applied::default();
    for (sub, list) in rows {
        let Some(list) = list else { continue };
        sqlx::query("INSERT INTO private_umbrae_list_subscriptions (space_id, owner, sub_uri, list_uri) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING")
            .bind(space_id)
            .bind(owner)
            .bind(&sub)
            .bind(&list)
            .execute(&mut *conn)
            .await?;
        let applied = if list.starts_with("at://") { public_items(conn, owner, &list, subs).await? } else { held_items(conn, owner, &list, subs).await? };
        match applied {
            Some((ListAction::Block, items)) => out.blocks.extend(items),
            Some((ListAction::Mute, items)) => out.mutes.extend(items),
            None => {}
        }
    }
    out.blocks.remove(owner);
    out.mutes.remove(owner);
    // Block wins over mute.
    let blocks = out.blocks.clone();
    out.mutes.retain(|m| !blocks.contains(m));
    Ok(out)
}

/// How the reader's own subscriptions `subs` apply `list`, and its items,
/// when it is a held list in a space `reader` may still read (its
/// authority, a reading member, or an everyone space).
async fn held_items(conn: &mut PgConnection, reader: &str, list: &str, subs: &[ListSubscription]) -> Result<Option<(ListAction, Vec<String>)>, sqlx::Error> {
    let row: Option<(i64, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT r.space_id, r.repo, r.rkey, r.value FROM private_space_records r JOIN private_spaces s ON s.id = r.space_id \
         WHERE r.uri = $1 AND r.checked = 'list' AND NOT s.deleted \
           AND (s.authority = $2 OR s.kind = 'everyone' OR EXISTS (SELECT 1 FROM private_space_members m WHERE m.space_id = s.id AND m.did = $2 AND m.can_read)) \
         LIMIT 1",
    )
    .bind(list)
    .bind(reader)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((space_id, repo, rkey, value)) = row else { return Ok(None) };
    let Ok(uri) = SpaceRecordUri::parse(list) else { return Ok(None) };
    let Some(m) = super::space_uri::decode_readable(&value) else { return Ok(None) };
    let Ok(Some(Record::List(l))) = umbrae_lexicons::validate_record(&uri, &m) else { return Ok(None) };
    let Some(action) = list_action(reader, &uri, &l, subs.iter(), false) else { return Ok(None) };
    let items: Vec<(String, Vec<u8>)> =
        sqlx::query_as("SELECT uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'listitem'").bind(space_id).bind(&repo).fetch_all(&mut *conn).await?;
    let items = items
        .into_iter()
        .filter_map(|(u, v)| {
            let u = SpaceRecordUri::parse(&u).ok()?;
            match umbrae_lexicons::validate_record(&u, &super::space_uri::decode_readable(&v)?) {
                Ok(Some(Record::ListItem(i))) if i.list.as_deref() == Some(rkey.as_str()) => Some(i.subject),
                _ => None,
            }
        })
        .collect();
    Ok(Some((action, items)))
}

/// The purpose Prism holds for the public list at `list`, if it holds it.
async fn public_purpose(conn: &mut PgConnection, list: &str) -> Result<Option<String>, sqlx::Error> {
    let Some((author, rkey)) = crate::db::lists::key(&mut *conn, list).await? else { return Ok(None) };
    sqlx::query_scalar("SELECT purpose FROM lists WHERE author = $1 AND rkey = $2").bind(author).bind(rkey).fetch_optional(&mut *conn).await
}

/// How the reader's own subscriptions apply the public list at `list`
/// (`public_list_action`, Umbrae v0.10.3: a mod list only), and its held
/// items.
async fn public_items(conn: &mut PgConnection, reader: &str, list: &str, subs: &[ListSubscription]) -> Result<Option<(ListAction, Vec<String>)>, sqlx::Error> {
    let Some(parsed) = PublicUri::parse(list) else { return Ok(None) };
    if parsed.collection != umbrae_lexicons::BSKY_LIST {
        return Ok(None);
    }
    let Some(purpose) = public_purpose(conn, list).await? else { return Ok(None) };
    let Some(action) = umbrae::list::public_list_action(reader, &parsed, &purpose, subs.iter()) else { return Ok(None) };
    let Some((author, rkey)) = crate::db::lists::key(&mut *conn, list).await? else { return Ok(None) };
    let items = sqlx::query_scalar("SELECT s.did FROM (SELECT DISTINCT subject FROM list_items WHERE author = $1 AND list_rkey = $2) i JOIN dids s ON s.id = i.subject")
        .bind(author)
        .bind(rkey)
        .fetch_all(&mut *conn)
        .await?;
    Ok(Some((action, items)))
}

/// SQL: `viewer` (a placeholder) doesn't mute `did` (an SQL expression)
/// through a subscribed list. A list mutes no one `viewer` follows (the
/// list follow exemption, `schema::subscriber_follows`), read with it.
pub(crate) fn not_muted_sql(viewer: &str, did: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM private_umbrae_mutes um WHERE um.owner = {viewer} AND um.muted = {did} AND NOT {})",
        crate::private_tier::schema::subscriber_follows("um.owner", "um.muted")
    )
}

/// The accounts `viewer` mutes through subscribed lists, less those it
/// follows: one statement.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn muted_by(pool: &sqlx::PgPool, viewer: &str) -> Result<HashSet<String>, sqlx::Error> {
    let sql = format!("SELECT um.muted FROM private_umbrae_mutes um WHERE um.owner = $1 AND NOT {}", crate::private_tier::schema::subscriber_follows("um.owner", "um.muted"));
    Ok(sqlx::query_scalar(&sql).bind(viewer).fetch_all(pool).await?.into_iter().collect())
}

/// The subscribers of lists held in space `space_id`, with their only-me
/// spaces: whose blocks to recompute when that space changes.
///
/// # Errors
///
/// Database errors.
pub(crate) async fn subscribers_of(conn: &mut PgConnection, space_id: i64) -> Result<Vec<(i64, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT DISTINCT ls.space_id, ls.owner FROM private_umbrae_list_subscriptions ls \
         WHERE ls.list_uri IN (SELECT uri FROM private_space_records WHERE space_id = $1 AND checked = 'list')",
    )
    .bind(space_id)
    .fetch_all(conn)
    .await
}

/// One held list row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct ListRow {
    space_id: i64,
    repo: String,
    rkey: String,
    uri: String,
    cid: String,
    cid_at: DateTime<Utc>,
    created_at: Option<DateTime<Utc>>,
    value: Vec<u8>,
}

impl ListRow {
    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.space_id, repo: self.repo.clone(), uri: self.uri.clone(), cid: self.cid.clone(), cid_at: self.cid_at }
    }
}

const LIST_COLUMNS: &str = "r.space_id, r.repo, r.rkey, r.uri, r.cid, r.cid_at, r.created_at, r.value";

impl Umbrae {
    /// The list views of `rows` the viewer may see, by URI.
    async fn list_views(&self, viewer: &str, rows: Vec<ListRow>) -> Result<Vec<(String, Value)>, sqlx::Error> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut dids: Vec<String> = rows.iter().map(|r| r.repo.clone()).collect();
        dids.extend(rows.iter().filter_map(|r| self.held(r.space_id)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let handles = self.handles(&rows.iter().map(|r| r.repo.clone()).collect::<Vec<_>>()).await?;
        let mut out = Vec::new();
        for r in rows {
            if self.admit(viewer, &r.post_row(), &ctx, now).is_none() {
                continue;
            }
            let (Ok(uri), Some(held)) = (SpaceRecordUri::parse(&r.uri), self.held(r.space_id)) else { continue };
            let Some(m) = super::space_uri::decode_readable(&r.value) else { continue };
            let Ok(Some(Record::List(l))) = umbrae_lexicons::validate_record(&uri, &m) else { continue };
            let count = self.items_of(r.space_id, &r.repo, &r.rkey).await?.len();
            let kind = match held.kind {
                Kind::Group if held.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY => "followers",
                k => k.word(),
            };
            let mut v = json!({
                "uri": r.uri,
                "cid": r.cid,
                "space": held.space.to_string(),
                "audience": {"kind": kind},
                "creator": {"did": r.repo, "handle": handles.get(&r.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                "name": l.name,
                "purpose": purpose_word(l.purpose),
                "itemCount": count,
                "indexedAt": crate::hydration::ts(r.cid_at),
            });
            if let Some(d) = l.description {
                v["description"] = json!(d);
            }
            // Umbrae v0.10.0: its picture, read through `getBlob` with the
            // list's URI by whoever sees the list.
            if let Some(a) = &l.avatar {
                v["avatar"] = json!({"cid": a.cid.to_string(), "mimeType": a.mime_type, "size": a.size});
            }
            if let Some(c) = &held.state.community {
                v["community"] = json!({"app": c.app(), "key": c.key()});
            }
            out.push((r.uri, v));
        }
        Ok(out)
    }

    /// The `(item uri, subject)` of a list, newest first by key.
    async fn items_of(&self, space_id: i64, repo: &str, list_rkey: &str) -> Result<Vec<(String, String, String)>, sqlx::Error> {
        let rows: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT rkey, uri, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND checked = 'listitem' ORDER BY rkey COLLATE \"C\" DESC",
        )
        .bind(space_id)
        .bind(repo)
        .bind(LISTITEM)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|(rkey, u, v)| {
                let parsed = SpaceRecordUri::parse(&u).ok()?;
                match umbrae_lexicons::validate_record(&parsed, &super::space_uri::decode_readable(&v)?) {
                    Ok(Some(Record::ListItem(i))) if i.list.as_deref() == Some(list_rkey) => Some((rkey, u, i.subject)),
                    _ => None,
                }
            })
            .collect())
    }

    /// `getLists` (design §11): the lists in every space the viewer may see
    /// (one when `space`), by `actor` when given, the viewer's own only-me
    /// included; newest first by `(createdAt, uri)`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn lists(&self, viewer: &str, space: Option<&str>, community: Option<&str>, actor: Option<&str>, limit: u32, cursor: Option<Keyset>) -> Result<Page<Keyset>, sqlx::Error> {
        let mut page = Page::default();
        let mut vis = self.visible(viewer, space, actor).await?;
        // One community's lists, across its writers' spaces.
        if let Some(k) = community {
            let held = self.all_held();
            vis.retain(|id| held.get(&id).is_some_and(|h| h.kind == Kind::Community && h.state.community.as_ref().is_some_and(|c| c.key() == k)));
        }
        if vis.none_allowed() {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let (t, u) = cursor.as_ref().map_or_else(|| ("infinity".to_string(), String::new()), |k| (k.at.to_rfc3339_opts(SecondsFormat::Micros, true), k.uri.clone()));
        let rows: Vec<ListRow> = sqlx::query_as(&format!(
            "SELECT {LIST_COLUMNS} FROM private_space_records r WHERE r.checked = 'list' AND r.collection = $6 AND {} \
               AND (COALESCE(r.created_at, r.cid_at), r.uri COLLATE \"C\") < ($2::text::timestamptz, $3 COLLATE \"C\") \
             ORDER BY COALESCE(r.created_at, r.cid_at) DESC, r.uri COLLATE \"C\" DESC LIMIT $4",
            restricted("r.", "$1", "$5", "$7")
        ))
        .bind(&vis.spaces)
        .bind(t)
        .bind(u)
        .bind(i64::from(limit))
        .bind(&vis.pair_s)
        .bind(LIST)
        .bind(&vis.pair_r)
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        let last = rows.last().map(|r| Keyset { at: r.created_at.unwrap_or(r.cid_at), uri: r.uri.clone() });
        page.items = self.list_views(viewer, rows).await?.into_iter().map(|(_, v)| v).collect();
        page.next = if full { last } else { None };
        Ok(page)
    }

    /// `getList`: a list the viewer may see, and its items paged by key.
    /// `None` when unseen or missing, alike.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list(&self, viewer: &str, list: &str, limit: u32, cursor: Option<&str>) -> Result<Option<Value>, sqlx::Error> {
        let rows: Vec<ListRow> = sqlx::query_as(&format!("SELECT {LIST_COLUMNS} FROM private_space_records r WHERE r.checked = 'list' AND r.uri = $1")).bind(list).fetch_all(&self.pool).await?;
        let Some(row) = rows.first().cloned() else { return Ok(None) };
        let Some((_, view)) = self.list_views(viewer, rows).await?.pop() else { return Ok(None) };
        let limit = usize::try_from(limit.clamp(1, MAX_LIMIT)).unwrap_or(100);
        let items: Vec<(String, String, String)> = self.items_of(row.space_id, &row.repo, &row.rkey).await?.into_iter().filter(|(k, ..)| cursor.is_none_or(|c| k.as_str() < c)).collect();
        let page: Vec<&(String, String, String)> = items.iter().take(limit).collect();
        let mut out = json!({"list": view, "items": page.iter().map(|(_, u, s)| json!({"uri": u, "subject": s})).collect::<Vec<_>>()});
        if items.len() > limit
            && let Some((k, ..)) = page.last()
        {
            out["cursor"] = json!(k);
        }
        Ok(Some(out))
    }

    /// `getListSubscriptions` (design §11): the caller's own, from their
    /// live only-me space, each while they may still see its list
    /// (`can_view_list_subscription`'s rule); newest first by key.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn list_subscriptions(&self, viewer: &str, limit: u32, cursor: Option<&str>) -> Result<Page<String>, sqlx::Error> {
        let mut page = Page::default();
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(page) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else { return Ok(page) };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let rows: Vec<(String, String, Option<String>, Vec<u8>)> = sqlx::query_as(
            "SELECT rkey, uri, reply_parent, value FROM private_space_records \
             WHERE space_id = $1 AND repo = $2 AND checked = 'list_subscription' AND ($3::text IS NULL OR rkey COLLATE \"C\" < $3 COLLATE \"C\") \
             ORDER BY rkey COLLATE \"C\" DESC LIMIT $4",
        )
        .bind(own.id)
        .bind(viewer)
        .bind(cursor)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        page.next = if full { rows.last().map(|r| r.0.clone()) } else { None };
        let lists: Vec<String> = rows.iter().filter_map(|r| r.2.clone()).collect();
        let list_rows: Vec<ListRow> = sqlx::query_as(&format!("SELECT {LIST_COLUMNS} FROM private_space_records r WHERE r.checked = 'list' AND r.uri = ANY($1)")).bind(&lists).fetch_all(&self.pool).await?;
        let views: HashMap<String, Value> = self.list_views(viewer, list_rows).await?.into_iter().collect();
        for (_, uri, list, value) in rows {
            // Umbrae v0.10.3: a public list is the owner's to see; Horizon
            // hydrates it, with the purpose Prism holds for it if any.
            let public = list.as_deref().filter(|l| l.starts_with("at://")).map(str::to_string);
            let view = match public {
                Some(l) => {
                    let mut conn = self.pool.acquire().await?;
                    let purpose = public_purpose(&mut conn, &l).await?;
                    Some(json!({"uri": l, "public": true, "purpose": purpose}))
                }
                None => list.and_then(|l| views.get(&l).cloned()),
            };
            let Some(view) = view else { continue };
            let json = super::json::block_to_json(&value);
            let created = json.as_ref().and_then(|v| v.get("createdAt").cloned()).unwrap_or(Value::Null);
            let mut item = json!({"uri": uri, "list": view, "createdAt": created});
            // Umbrae v0.10.0: how the subscriber applies a mod list.
            if let Some(a) = json.as_ref().and_then(|v| v.get("action")).and_then(Value::as_str).filter(|a| matches!(*a, "mute" | "block")) {
                item["action"] = json!(a);
            }
            page.items.push(item);
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok(page)
    }
}
