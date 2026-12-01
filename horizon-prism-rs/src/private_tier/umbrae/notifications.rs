//! Hidden notifications (umbrae-sync §28.2–§28.8, §29.5):
//! replies to, quotes, likes and reposts of the viewer's hidden posts, and
//! hidden posts mentioning them.
//!
//! - Each source is restricted in SQL to `$visible` and the allow-list, so
//!   no page reads a row in a space the viewer cannot read.
//! - Time is first-seen (`first_at`): an edit neither moves a notification
//!   nor makes it unread, and history synced in bulk lands at its own time.
//! - Sources merge by one keyset `(first_at, uri)` behind a frontier: an
//!   item is emitted only when no full source could still hold a newer one.
//! - Every source record passes the post gates (`can_view_record`, the
//!   moderation gate, `!hide`), and a reply's or like's subject must be the
//!   viewer's post they may still see (so for a quote and a repost). One
//!   post is one notification: `reply`, else `quote`, else `mention`; a
//!   mention shows when its reply was dropped.
//! - An account the viewer mutes through a subscribed list notifies them
//!   of nothing (`super::lists`).
//! - Mentions come from a backfill until it has run once; until then the
//!   mention source is skipped.
//! - New Umbrae posts (`post`), opt-in by the viewer's preference record
//!   in their own only-me space (Prism stores none): top-level posts in
//!   the group spaces (`groups`), or the group, community and everyone
//!   spaces (`all`), the viewer can read, first seen after Prism first saw
//!   the record's current version. Decided on every read: changing the
//!   record to off hides them, and the post's own gates apply as a
//!   mention's do.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::atomic::Ordering as AtomicOrdering;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};

use super::blocklists;
use super::{Kind, Umbrae};
use super::gates;
use super::context::Ctx;
use super::cursor::Keyset;
use super::engine::{insert_mentions, lock_space, mentions_of};
use super::serve::{MAX_LIMIT, Page, PostRow, Visible, restricted};
use crate::hydration::ts;
use crate::moderation::Gate;

/// `listNotifications`' default page.
pub(crate) const DEFAULT_LIMIT: u32 = 50;
/// Rounds of the frontier merge at most.
const ROUNDS: usize = 4;
/// `getUnreadCount`: rows read per source, and the count's cap.
const UNREAD_READ: i64 = 300;
pub(crate) const UNREAD_CAP: usize = 100;
/// The backfill's `worker_state` key.
pub(crate) const BACKFILL_KEY: &str = "umbrae_mentions_backfill";

/// A held post as the backfill reads it: repo, collection, rkey, URI,
/// value, first-seen time.
type HeldPost = (String, String, String, String, Vec<u8>, DateTime<Utc>);

/// A notification's source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
/// The order is the tie-break at one key, and reply, then quote, then
/// mention, then a new post is the dedupe preference for one post (see
/// §29.7).
pub(crate) enum Reason {
    Reply,
    Quote,
    Mention,
    Like,
    Repost,
    Post,
}

impl Reason {
    fn word(self) -> &'static str {
        match self {
            Self::Reply => "reply",
            Self::Quote => "quote",
            Self::Mention => "mention",
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Post => "post",
        }
    }

    /// The stored `checked` word of this source's rows.
    fn checked(self) -> &'static str {
        match self {
            Self::Reply | Self::Quote | Self::Mention | Self::Post => "post",
            Self::Like => "like",
            Self::Repost => "repost",
        }
    }
}

/// The new-post preference record's collection (Umbrae v0.10.13), at
/// `self` in its owner's only-me space.
pub(crate) const NOTIFICATION_PREFS: &str = "tools.umbrae.notificationPrefs";

/// The viewer's new-post preference: which spaces' new top-level Umbrae
/// posts notify them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NewPosts {
    Off,
    Groups,
    All,
}

impl NewPosts {
    /// A record value's `newPosts`: no value, none or an unknown one is off.
    pub(crate) fn of(value: Option<&Value>) -> Self {
        match value.and_then(|v| v.get("newPosts")).and_then(Value::as_str) {
            Some("groups") => Self::Groups,
            Some("all") => Self::All,
            _ => Self::Off,
        }
    }

    /// Whether a space of `kind` is covered: groups (followers spaces are
    /// groups), and with `all` communities and everyone spaces. Never a
    /// private account's space or an only-me space.
    fn covers(self, kind: Kind) -> bool {
        match self {
            Self::Off => false,
            Self::Groups => kind == Kind::Group,
            Self::All => matches!(kind, Kind::Group | Kind::Community | Kind::Everyone),
        }
    }
}

/// The new-post source for one read: the covered spaces of the viewer's
/// readable ones, and Prism's first sighting of the preference's current
/// version.
struct PostSource {
    vis: Visible,
    since: DateTime<Utc>,
}

/// One source row.
#[derive(Debug, Clone, sqlx::FromRow)]
struct NoteRow {
    space_id: i64,
    repo: String,
    uri: String,
    cid: String,
    cid_at: DateTime<Utc>,
    first_at: DateTime<Utc>,
    subject: Option<String>,
}

#[derive(Debug, Clone)]
struct Note {
    reason: Reason,
    row: NoteRow,
}

impl Note {
    fn key(&self) -> Keyset {
        Keyset { at: self.row.first_at, uri: self.row.uri.clone() }
    }

    fn post_row(&self) -> PostRow {
        PostRow { space_id: self.row.space_id, repo: self.row.repo.clone(), uri: self.row.uri.clone(), cid: self.row.cid.clone(), cid_at: self.row.cid_at }
    }
}

/// Newest first by `(at, uri COLLATE "C")`.
fn newest_first(a: &Keyset, b: &Keyset) -> Ordering {
    b.at.cmp(&a.at).then_with(|| b.uri.as_bytes().cmp(a.uri.as_bytes()))
}

/// `a` is at or newer than `b`.
fn at_or_newer(a: &Keyset, b: &Keyset) -> bool {
    newest_first(a, b) != Ordering::Greater
}

impl Umbrae {
    /// Whether the mention source runs (the backfill has finished).
    pub(crate) fn mentions_ready(&self) -> bool {
        self.mentions_ready.load(AtomicOrdering::Relaxed)
    }

    /// The viewer's seen time, seeding `now()` on a first call.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn seen_at(&self, viewer: &str) -> Result<DateTime<Utc>, sqlx::Error> {
        sqlx::query("INSERT INTO private_umbrae_seen (did, seen_at) VALUES ($1, now()) ON CONFLICT DO NOTHING").bind(viewer).execute(&self.pool).await?;
        sqlx::query_scalar("SELECT seen_at FROM private_umbrae_seen WHERE did = $1").bind(viewer).fetch_one(&self.pool).await
    }

    /// `updateSeen`: seeds `now()`, then `GREATEST(seen_at, min(at, now()))`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn update_seen(&self, viewer: &str, at: DateTime<Utc>) -> Result<(), sqlx::Error> {
        sqlx::query("INSERT INTO private_umbrae_seen (did, seen_at) VALUES ($1, now()) ON CONFLICT DO NOTHING").bind(viewer).execute(&self.pool).await?;
        sqlx::query("UPDATE private_umbrae_seen SET seen_at = GREATEST(seen_at, LEAST($2, now())) WHERE did = $1").bind(viewer).bind(at).execute(&self.pool).await?;
        Ok(())
    }

    /// The viewer's new-post preference, from the record at `self` in
    /// their own only-me space while it is held and live, with Prism's
    /// first sighting of its current version (`cid_at`); off with no such
    /// record, no space held, or a value that is not `groups` or `all`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn notify_prefs(&self, viewer: &str) -> Result<(NewPosts, Option<DateTime<Utc>>), sqlx::Error> {
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok((NewPosts::Off, None)) };
        let Some(own) = self.held_space(&only_me.to_string()).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else {
            return Ok((NewPosts::Off, None));
        };
        let row: Option<(Vec<u8>, DateTime<Utc>)> = sqlx::query_as(
            "SELECT value, cid_at FROM private_space_records WHERE space_id = $1 AND repo = $2 AND collection = $3 AND rkey = $4 AND checked = 'notify_prefs'",
        )
        .bind(own.id)
        .bind(viewer)
        .bind(NOTIFICATION_PREFS)
        .bind(umbrae_lexicons::SELF_RKEY)
        .fetch_optional(&self.pool)
        .await?;
        let Some((value, at)) = row else { return Ok((NewPosts::Off, None)) };
        Ok((NewPosts::of(super::json::block_to_json(&value).as_ref()), Some(at)))
    }

    /// The new-post source for this read: `None` while the preference is
    /// off or covers none of the viewer's readable spaces.
    async fn post_source(&self, viewer: &str, vis: &Visible) -> Result<Option<PostSource>, sqlx::Error> {
        let (pref, since) = self.notify_prefs(viewer).await?;
        let Some(since) = since.filter(|_| pref != NewPosts::Off) else { return Ok(None) };
        let held = self.all_held();
        let mut vis = vis.clone();
        vis.retain(|id| held.get(&id).is_some_and(|h| pref.covers(h.kind)));
        Ok((!vis.none_allowed()).then_some(PostSource { vis, since }))
    }

    /// One source's rows newest first, older than `before`, newer than
    /// `after`, at most `n`.
    async fn source(&self, reason: Reason, viewer: &str, vis: &Visible, before: Option<&Keyset>, after: Option<DateTime<Utc>>, n: i64) -> Result<Vec<Note>, sqlx::Error> {
        let (t, u) = before.map_or_else(|| ("infinity".to_string(), String::new()), |k| (k.at.to_rfc3339_opts(SecondsFormat::Micros, true), k.uri.clone()));
        let lo = after.map_or_else(|| "-infinity".to_string(), |a| a.to_rfc3339_opts(SecondsFormat::Micros, true));
        // A reply the root's author lists its author for is dropped from
        // the thread, so it notifies no one; the parent's author is
        // the viewer, whose lists the allow-list already applies.
        let listed = if reason == Reason::Reply { format!(" AND {}", blocklists::not_listed_by("r.repo", &["r.reply_root"])) } else { String::new() };
        // A reply its root's threadgate gates or hides notifies nobody, as a
        // reply, a quote or a mention; a quote its quoted post's postgate
        // detaches gives no quote notification.
        // An account the viewer mutes through a subscribed list notifies
        // them of nothing.
        let stale = self.cfg.serve_stale_mins;
        let ungated = format!(" AND NOT {} AND {}", gates::gated_sql("r.repo", "r.uri", "r.reply_root", "$1", stale), super::lists::not_muted_sql("$1", "r.repo"));
        let unmuted = format!(" AND {}", super::lists::not_muted_sql("$1", "r.repo"));
        let sql = match reason {
            Reason::Reply | Reason::Like | Reason::Repost => format!(
                "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.first_at, r.reply_parent AS subject FROM private_space_records r \
                 WHERE split_part(r.reply_parent, '/', 5) = $1 AND left(r.reply_parent, 9) = 'at:space/' AND r.checked = '{}' AND r.repo <> $1 AND {}{listed}{} \
                   AND (r.first_at, r.uri COLLATE \"C\") < ($5::text::timestamptz, $6 COLLATE \"C\") AND r.first_at > $7::text::timestamptz \
                 ORDER BY r.first_at DESC, r.uri COLLATE \"C\" DESC LIMIT $8",
                reason.checked(),
                restricted("r.", "$2", "$3", "$4"),
                if reason == Reason::Reply { ungated.as_str() } else { unmuted.as_str() }
            ),
            Reason::Quote => format!(
                "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.first_at, r.quote AS subject FROM private_space_records r \
                 WHERE split_part(r.quote, '/', 5) = $1 AND left(r.quote, 9) = 'at:space/' AND r.checked = 'post' AND r.quote IS NOT NULL AND r.repo <> $1 AND {}{ungated} AND NOT {} \
                   AND (r.first_at, r.uri COLLATE \"C\") < ($5::text::timestamptz, $6 COLLATE \"C\") AND r.first_at > $7::text::timestamptz \
                 ORDER BY r.first_at DESC, r.uri COLLATE \"C\" DESC LIMIT $8",
                restricted("r.", "$2", "$3", "$4"),
                gates::detached_sql("r.repo", "r.uri", "r.quote", "$1")
            ),
            Reason::Mention => format!(
                "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, m.first_at, NULL::text AS subject \
                 FROM private_space_mentions m JOIN private_space_records r \
                   ON (r.space_id, r.repo, r.collection, r.rkey) = (m.space_id, m.repo, m.collection, m.rkey) \
                 WHERE m.mentioned_did = $1 AND r.checked = 'post' AND m.repo <> $1 AND {}{ungated} \
                   AND (m.first_at, m.uri COLLATE \"C\") < ($5::text::timestamptz, $6 COLLATE \"C\") AND m.first_at > $7::text::timestamptz \
                 ORDER BY m.first_at DESC, m.uri COLLATE \"C\" DESC LIMIT $8",
                restricted("m.", "$2", "$3", "$4")
            ),
            // A new top-level Umbrae post in a covered space (`vis` is the
            // covered part); a reply never.
            Reason::Post => format!(
                "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.first_at, NULL::text AS subject FROM private_space_records r \
                 WHERE r.checked = 'post' AND r.reply_parent IS NULL AND r.repo <> $1 AND {}{unmuted} \
                   AND (r.first_at, r.uri COLLATE \"C\") < ($5::text::timestamptz, $6 COLLATE \"C\") AND r.first_at > $7::text::timestamptz \
                 ORDER BY r.first_at DESC, r.uri COLLATE \"C\" DESC LIMIT $8",
                restricted("r.", "$2", "$3", "$4")
            ),
        };
        let rows: Vec<NoteRow> = sqlx::query_as(&sql)
            .bind(viewer)
            .bind(&vis.spaces)
            .bind(&vis.pair_s)
            .bind(&vis.pair_r)
            .bind(t)
            .bind(u)
            .bind(lo)
            .bind(n)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows.into_iter().map(|row| Note { reason, row }).collect())
    }

    /// The sources of this read, each with its spaces and lower bound: the
    /// new-post source only with `posts`, over its covered spaces, after
    /// both `after` and the preference's cut-off.
    fn reasons<'a>(&self, vis: &'a Visible, posts: Option<&'a PostSource>, after: Option<DateTime<Utc>>) -> Vec<(Reason, &'a Visible, Option<DateTime<Utc>>)> {
        let mut r: Vec<(Reason, &Visible, Option<DateTime<Utc>>)> = [Reason::Reply, Reason::Quote, Reason::Like, Reason::Repost].into_iter().map(|x| (x, vis, after)).collect();
        if self.mentions_ready() {
            r.push((Reason::Mention, vis, after));
        }
        if let Some(p) = posts {
            r.push((Reason::Post, &p.vis, Some(after.map_or(p.since, |a| a.max(p.since)))));
        }
        r
    }

    /// The notifications of `notes` (newest first) the viewer may see, as
    /// views, in order, with the reply+mention dedupe after gating. Uses a
    /// fresh `Ctx`.
    async fn gate(&self, viewer: &str, notes: Vec<Note>, seen: DateTime<Utc>) -> Result<Vec<(Keyset, Value)>, sqlx::Error> {
        if notes.is_empty() {
            return Ok(Vec::new());
        }
        let subjects: Vec<String> = notes.iter().filter_map(|n| n.row.subject.clone()).collect::<HashSet<_>>().into_iter().collect();
        let subject_rows = self.post_rows(&subjects).await?;
        let mut dids: Vec<String> = notes.iter().map(|n| n.row.repo.clone()).collect();
        for sid in notes.iter().map(|n| n.row.space_id).chain(subject_rows.iter().map(|r| r.space_id)) {
            if let Some(h) = self.held(sid) {
                dids.push(h.space.authority().to_string());
            }
        }
        dids.extend(subject_rows.iter().map(|r| r.repo.clone()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        // Subjects the viewer may see: theirs, held, not withheld, admitted.
        let subject_ok: HashSet<String> = subject_rows.iter().filter(|r| r.repo == viewer && self.admit(viewer, r, &ctx, now).is_some()).map(|r| r.uri.clone()).collect();
        let mut admitted = Vec::new();
        for n in notes {
            if n.row.subject.as_ref().is_some_and(|s| !subject_ok.contains(s)) || (!matches!(n.reason, Reason::Mention | Reason::Post) && n.row.subject.is_none()) {
                continue;
            }
            if let Some(a) = self.admit(viewer, &n.post_row(), &ctx, now) {
                admitted.push((n, a));
            }
        }
        let items: Vec<(String, String)> = admitted.iter().map(|(n, _)| (n.row.uri.clone(), n.row.repo.clone())).collect();
        let gates = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let uris: Vec<String> = admitted.iter().map(|(n, _)| n.row.uri.clone()).collect::<HashSet<_>>().into_iter().collect();
        let labels = self.hidden_post_labels(Some(viewer), &uris, &ctx).await?;
        let handles = self.handles(&admitted.iter().map(|(n, _)| n.row.repo.clone()).collect::<Vec<_>>()).await?;
        let mut kept: Vec<(Note, Value)> = Vec::new();
        for (n, adm) in admitted {
            if !matches!(gates.get(&n.row.uri).copied().unwrap_or(Gate::Visible), Gate::Visible) {
                continue;
            }
            if labels.get(&n.row.uri).is_some_and(|l| l.iter().any(|x| x["val"] == "!hide")) {
                continue;
            }
            let record = match n.reason {
                Reason::Like | Reason::Repost => self.record_value(&adm, n.reason.checked()).await?,
                Reason::Reply | Reason::Quote | Reason::Mention | Reason::Post => self.value(&adm).await?,
            };
            let Some(record) = record else { continue };
            kept.push((n, record));
        }
        // One post is one notification: a reply, else a quote, else a
        // mention, else a new post (after gating, so a dropped reply
        // leaves its quote).
        let of = |r: Reason| -> HashSet<String> { kept.iter().filter(|(n, _)| n.reason == r).map(|(n, _)| n.row.uri.clone()).collect() };
        let (replies, quotes, mentions) = (of(Reason::Reply), of(Reason::Quote), of(Reason::Mention));
        let mut out = Vec::new();
        for (n, record) in kept {
            let shadowed = match n.reason {
                Reason::Quote => replies.contains(&n.row.uri),
                Reason::Mention => replies.contains(&n.row.uri) || quotes.contains(&n.row.uri),
                Reason::Post => quotes.contains(&n.row.uri) || mentions.contains(&n.row.uri),
                _ => false,
            };
            if shadowed {
                continue;
            }
            let mut v = json!({
                "reason": n.reason.word(),
                "author": {"did": n.row.repo, "handle": handles.get(&n.row.repo).cloned().unwrap_or_else(|| "handle.invalid".to_string())},
                "uri": n.row.uri,
                "cid": n.row.cid,
                "record": record,
                "indexedAt": ts(n.row.first_at),
                "isRead": n.row.first_at <= seen,
            });
            if let Some(s) = &n.row.subject {
                v["subject"] = json!(s);
            }
            out.push((n.key(), v));
        }
        Ok(out)
    }

    /// `listNotifications`: newest first by `(first_at, uri)`, the three
    /// sources merged behind a frontier; with the viewer's `seenAt`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn notifications(&self, viewer: &str, limit: u32, cursor: Option<Keyset>) -> Result<(Page<Keyset>, DateTime<Utc>), sqlx::Error> {
        let seen = self.seen_at(viewer).await?;
        let limit = usize::try_from(limit.clamp(1, MAX_LIMIT)).unwrap_or(1);
        let w = i64::try_from(limit * 2).unwrap_or(200);
        let vis = self.visible(viewer, None, None).await?;
        let mut page = Page::default();
        if vis.none_allowed() {
            return Ok((page, seen));
        }
        let posts = self.post_source(viewer, &vis).await?;
        let mut key = cursor;
        let mut last_emitted: Option<Keyset> = None;
        for _ in 0..ROUNDS {
            let mut notes = Vec::new();
            let mut frontier: Option<Keyset> = None;
            for (reason, v, after) in self.reasons(&vis, posts.as_ref(), None) {
                let got = self.source(reason, viewer, v, key.as_ref(), after, w).await?;
                if got.len() == usize::try_from(w).unwrap_or(usize::MAX)
                    && let Some(last) = got.last().map(Note::key)
                    && frontier.as_ref().is_none_or(|f| newest_first(&last, f) == Ordering::Less)
                {
                    frontier = Some(last);
                }
                notes.extend(got);
            }
            if let Some(f) = &frontier {
                notes.retain(|n| at_or_newer(&n.key(), f));
            }
            notes.sort_by(|a, b| newest_first(&a.key(), &b.key()).then(a.reason.cmp(&b.reason)));
            for (k, v) in self.gate(viewer, notes, seen).await? {
                if page.items.len() == limit {
                    break;
                }
                page.items.push(v);
                last_emitted = Some(k);
            }
            if page.items.len() == limit {
                page.next = last_emitted.clone();
                break;
            }
            // Everything newer than the frontier is settled.
            match frontier {
                None => {
                    page.next = None;
                    break;
                }
                Some(f) => {
                    page.next = Some(f.clone());
                    key = Some(f);
                }
            }
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok((page, seen))
    }

    /// `getUnreadCount`: gated notifications newer than `seenAt`, at most
    /// [`UNREAD_CAP`]; each source reads at most 300 rows.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn unread_count(&self, viewer: &str) -> Result<usize, sqlx::Error> {
        let seen = self.seen_at(viewer).await?;
        let vis = self.visible(viewer, None, None).await?;
        if vis.none_allowed() {
            return Ok(0);
        }
        let posts = self.post_source(viewer, &vis).await?;
        let mut notes = Vec::new();
        for (reason, v, after) in self.reasons(&vis, posts.as_ref(), Some(seen)) {
            notes.extend(self.source(reason, viewer, v, None, after, UNREAD_READ).await?);
        }
        notes.sort_by(|a, b| newest_first(&a.key(), &b.key()).then(a.reason.cmp(&b.reason)));
        Ok(self.gate(viewer, notes, seen).await?.len().min(UNREAD_CAP))
    }

    /// Mentions of deleted accounts are removed; once, every held post's
    /// mentions are derived (per space, under its lock, existing rows
    /// kept), then the mention source runs. Returns the mention rows
    /// written.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn backfill_mentions(&self) -> Result<u64, sqlx::Error> {
        self.drop_gone_mentions().await?;
        let done: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(BACKFILL_KEY).fetch_optional(&self.pool).await?;
        if done.is_some() {
            self.mentions_ready.store(true, AtomicOrdering::Relaxed);
            return Ok(0);
        }
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM private_spaces WHERE kind <> 'labeler' ORDER BY id").fetch_all(&self.pool).await?;
        let mut written = 0;
        for id in ids {
            let mut tx = self.pool.begin().await?;
            lock_space(&mut tx, id).await?;
            let rows: Vec<HeldPost> =
                sqlx::query_as("SELECT repo, collection, rkey, uri, value, first_at FROM private_space_records WHERE space_id = $1 AND checked = 'post'")
                    .bind(id)
                    .fetch_all(&mut *tx)
                    .await?;
            let derived: Vec<(usize, Vec<String>)> =
                rows.iter().enumerate().map(|(i, r)| (i, super::json::block_to_json(&r.4).map(|v| mentions_of(&v, &r.0)).unwrap_or_default())).filter(|(_, d)| !d.is_empty()).collect();
            let all: Vec<String> = derived.iter().flat_map(|(_, d)| d.iter().cloned()).collect::<HashSet<_>>().into_iter().collect();
            let gone: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&all).fetch_all(&mut *tx).await?.into_iter().collect();
            for (i, dids) in derived {
                let r = &rows[i];
                let dids: Vec<String> = dids.into_iter().filter(|d| !gone.contains(d)).collect();
                written += dids.len() as u64;
                insert_mentions(&mut tx, id, &r.0, &r.1, &r.2, &r.3, r.5, &dids).await?;
            }
            tx.commit().await?;
        }
        sqlx::query("INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()")
            .bind(BACKFILL_KEY)
            .bind(json!("done"))
            .execute(&self.pool)
            .await?;
        self.mentions_ready.store(true, AtomicOrdering::Relaxed);
        Ok(written)
    }

    /// Delete mentions of accounts in `private_space_gone` (a purge racing
    /// a sync can leave one).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn drop_gone_mentions(&self) -> Result<u64, sqlx::Error> {
        Ok(sqlx::query("DELETE FROM private_space_mentions m USING private_space_gone g WHERE m.mentioned_did = g.did").execute(&self.pool).await?.rows_affected())
    }
}
