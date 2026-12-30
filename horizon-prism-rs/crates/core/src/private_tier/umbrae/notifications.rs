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
//! - New Umbrae posts (`post`, Umbrae v0.10.13 `umbrae::notify`), opt-in by
//!   the viewer's `tools.umbrae.notificationPrefs` in their own only-me
//!   space: top-level posts by others in the groups and followers spaces
//!   (`groups`), and with `all` the community spaces of the communities
//!   this Prism manages; never only-me, profile, blocks, everyone, list or
//!   private spaces. No backfill: a post counts under the level in effect
//!   at `sort_at(createdAt, firstSeen)` by the viewer's `PrefsHistory`
//!   (`super::prefs_history`), so a later change never hides an earlier
//!   notification. Each is checked on every read with `new_post_shown`
//!   (access, every block Prism holds, the mutes Prism holds), and the
//!   post's own gates apply as a mention's do.
//! - Community invitations (`communityInvite`), from the invitation log, to
//!   the invited account alone, whatever their state now, at the time of
//!   the invitation; with no URI or record, the inviter as the author only
//!   when it asked to be named, and left out when the inviter and the
//!   viewer block each other. They show whether or not the viewer can read
//!   any space.
//! - Inline polls' notifications (`poll-vote`, `poll-ending`, `poll-ended`;
//!   `crate::private_tier::poll_notices`), from their own table, at their
//!   time, while the poll is held and the viewer may read its post.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::atomic::Ordering as AtomicOrdering;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use umbrae::notify::{NewPosts, PrefsHistory, Receipts, Source};
use umbrae_core::uri::SpaceRecordUri;
use umbrae_lexicons::Record;

use super::blocklists;
use super::{Held, Kind, Umbrae};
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
    Invite,
    /// An inline poll's notification; its item names its own reason.
    Poll,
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
            Self::Invite => "communityInvite",
            Self::Poll => "poll",
        }
    }

    /// The stored `checked` word of this source's rows.
    fn checked(self) -> &'static str {
        match self {
            Self::Reply | Self::Quote | Self::Mention | Self::Post => "post",
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Invite => "invite",
            Self::Poll => "poll",
        }
    }
}

/// An inline poll's notification of the viewer's (`poll_notices`).
#[derive(Debug, Clone, sqlx::FromRow)]
struct PollNoteRow {
    key: String,
    reason: String,
    poll_uri: String,
    is_creator: bool,
    voter_count: Option<i32>,
    indexed_at: DateTime<Utc>,
    question: Option<String>,
    author_did: String,
}

/// A community invitation of the viewer's, from the invitation log.
#[derive(Debug, Clone, sqlx::FromRow)]
struct InviteRow {
    key: String,
    community_id: i64,
    by_did: String,
    role: String,
    state: String,
    invited_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    /// Whether the inviter asked to be named to the invitee.
    name_inviter: bool,
}

/// Whether `level` covers new posts in held space `h`: `NewPosts::covers`
/// by its type and key (a group or followers; with `all` a community
/// space), and a community space only when it belongs to a community this
/// Prism manages (kept here, its policy checked for the ref).
pub(crate) fn covers(level: NewPosts, h: &Held) -> bool {
    level.covers(&h.space) && (h.kind != Kind::Community || h.state.community.is_some())
}

/// The times, in Unix milliseconds, a set of levels was in effect:
/// `[lo, hi)` pairs, the last open.
#[derive(Debug, Clone, Default)]
struct Intervals {
    lo: Vec<i64>,
    hi: Vec<i64>,
}

impl Intervals {
    /// The spans of `history` whose level `keep` accepts; where the
    /// receipts govern, the spans of `receipts` whose level it accepts.
    fn of(history: &PrefsHistory, receipts: &Receipts, keep: impl Fn(NewPosts) -> bool) -> Self {
        let v = history.versions();
        let mut out = Self::default();
        for (i, (at, source)) in v.iter().enumerate() {
            let end = v.get(i + 1).map_or(i64::MAX, |(next, _)| *next);
            match source {
                Source::Record(level) => {
                    if keep(*level) {
                        out.lo.push(*at);
                        out.hi.push(end);
                    }
                }
                Source::Receipts => {
                    let r = receipts.receipts();
                    for (j, rc) in r.iter().enumerate() {
                        if !keep(rc.level) {
                            continue;
                        }
                        let next = r.get(j + 1).map_or(i64::MAX, |n| n.at_ms);
                        let (lo, hi) = (rc.at_ms.max(*at), next.min(rc.expires_ms).min(end));
                        if lo < hi {
                            out.lo.push(lo);
                            out.hi.push(hi);
                        }
                    }
                }
            }
        }
        out
    }

    fn is_empty(&self) -> bool {
        self.lo.is_empty()
    }
}

/// The new-post sources for one read: the viewer's history, and per part
/// the covered spaces of the viewer's readable ones with the spans their
/// level was in effect: groups and followers spaces under `groups` or
/// `all`, Prism's community spaces under `all` alone.
struct PostSource {
    history: PrefsHistory,
    receipts: Receipts,
    parts: Vec<(Visible, Intervals)>,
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
    /// A community invitation's own fields; its `row` holds the inviter
    /// as `repo`, its key as `uri` and its time.
    invite: Option<InviteRow>,
    /// An inline poll's notification's own fields; its `row` holds the
    /// poll's author as `repo`, its key as `uri`, its time and the poll.
    poll: Option<PollNoteRow>,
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

    /// The viewer's new-post preference history: while their only-me space
    /// is held and live, or while their `putPreferences` receipts govern
    /// (Umbrae v0.11.0); `None` otherwise or before Prism saw any version.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn notify_prefs(&self, viewer: &str) -> Result<Option<PrefsHistory>, sqlx::Error> {
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(None) };
        let live = self.held_space(&only_me.to_string()).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())).is_some();
        let history = super::prefs_history::load(&self.pool, viewer).await?;
        Ok(history.filter(|h| live || h.current() == Source::Receipts))
    }

    /// The new-post sources for this read: `None` while the history never
    /// covered any of the viewer's readable spaces.
    async fn post_source(&self, viewer: &str, vis: &Visible) -> Result<Option<PostSource>, sqlx::Error> {
        let Some(history) = self.notify_prefs(viewer).await? else { return Ok(None) };
        let receipts = super::prefs_history::load_receipts(&self.pool, viewer).await?;
        let held = self.all_held();
        let mut parts = Vec::new();
        // Groups and followers spaces, under `groups` or `all`; Prism's own
        // communities' spaces, under `all` alone.
        let groups = |h: &Held| covers(NewPosts::Groups, h);
        let communities = |h: &Held| covers(NewPosts::All, h) && !covers(NewPosts::Groups, h);
        for (part, levels) in [(&groups as &dyn Fn(&Held) -> bool, Intervals::of(&history, &receipts, |l| l != NewPosts::Off)), (&communities, Intervals::of(&history, &receipts, |l| l == NewPosts::All))] {
            if levels.is_empty() {
                continue;
            }
            let mut v = vis.clone();
            v.retain(|id| held.get(&id).is_some_and(|h| part(h)));
            if !v.none_allowed() {
                parts.push((v, levels));
            }
        }
        Ok((!parts.is_empty()).then_some(PostSource { history, receipts, parts }))
    }

    /// Whether a new-post row notifies `viewer` now (`new_post_shown`):
    /// its value a top-level post, the level in effect at its
    /// `sort_at(createdAt, firstSeen)` covering its space, not muted by a
    /// mute Prism holds, and `can_view_record` with every block Prism holds.
    async fn new_post_ok(&self, viewer: &str, row: &NoteRow, (history, receipts): (&PrefsHistory, &Receipts), ctx: &Ctx, muted: &HashSet<String>) -> Result<bool, sqlx::Error> {
        let Some(held) = self.held(row.space_id) else { return Ok(false) };
        let Ok(uri) = SpaceRecordUri::parse(&row.uri) else { return Ok(false) };
        let bytes: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND uri = $2 AND checked = 'post'")
            .bind(row.space_id)
            .bind(&row.uri)
            .fetch_optional(&self.pool)
            .await?;
        let Some(map) = bytes.as_deref().and_then(super::space_uri::decode_readable) else { return Ok(false) };
        let Ok(Some(Record::Post(post))) = umbrae_lexicons::validate_record(&uri, &map) else { return Ok(false) };
        let level = history.level_at(umbrae::private::sort_at(&post.created_at, row.first_at.timestamp_millis()), receipts);
        let level = if covers(level, &held) { level } else { NewPosts::Off };
        Ok(umbrae::notify::new_post_shown(viewer, &uri, &post, &self.seen_state(viewer, &held), ctx, level, muted.contains(&row.repo)))
    }

    /// One source's rows newest first, older than `before`, newer than
    /// `after`, at most `n`; a new post only with its place in `spans`.
    async fn source(&self, reason: Reason, viewer: &str, (vis, spans): (&Visible, Option<&Intervals>), before: Option<&Keyset>, after: Option<DateTime<Utc>>, n: i64) -> Result<Vec<Note>, sqlx::Error> {
        let (t, u) = before.map_or_else(|| ("infinity".to_string(), String::new()), |k| (k.at.to_rfc3339_opts(SecondsFormat::Micros, true), k.uri.clone()));
        let lo = after.map_or_else(|| "-infinity".to_string(), |a| a.to_rfc3339_opts(SecondsFormat::Micros, true));
        if reason == Reason::Invite {
            return self.invite_source(viewer, (t, u), lo, n).await;
        }
        if reason == Reason::Poll {
            return self.poll_source(viewer, (t, u), lo, n).await;
        }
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
            // covered part) placed, by `sort_at(createdAt, firstSeen)`, in a
            // span its level was in effect; a reply never.
            Reason::Post => format!(
                "SELECT r.space_id, r.repo, r.uri, r.cid, r.cid_at, r.first_at, NULL::text AS subject FROM private_space_records r \
                 WHERE r.checked = 'post' AND r.reply_parent IS NULL AND r.repo <> $1 AND {}{unmuted} \
                   AND EXISTS (SELECT 1 FROM unnest($9::bigint[], $10::bigint[]) AS iv (lo, hi) WHERE {sort} >= iv.lo AND {sort} < iv.hi) \
                   AND (r.first_at, r.uri COLLATE \"C\") < ($5::text::timestamptz, $6 COLLATE \"C\") AND r.first_at > $7::text::timestamptz \
                 ORDER BY r.first_at DESC, r.uri COLLATE \"C\" DESC LIMIT $8",
                restricted("r.", "$2", "$3", "$4"),
                sort = super::private_timeline::sort_sql()
            ),
            // Read by `invite_source` and `poll_source`, above.
            Reason::Invite | Reason::Poll => return Ok(Vec::new()),
        };
        let mut q = sqlx::query_as(&sql).bind(viewer).bind(&vis.spaces).bind(&vis.pair_s).bind(&vis.pair_r).bind(t).bind(u).bind(lo).bind(n);
        if reason == Reason::Post {
            let spans = spans.cloned().unwrap_or_default();
            q = q.bind(spans.lo).bind(spans.hi);
        }
        let rows: Vec<NoteRow> = q.fetch_all(&self.pool).await?;
        Ok(rows.into_iter().map(|row| Note { reason, row, invite: None, poll: None }).collect())
    }

    /// The viewer's inline poll notifications whose poll is still held,
    /// newest first by `(indexed_at, key)`, older than `(t, u)`, newer than
    /// `lo`, at most `n`. The key is [`super::cursor::POLL_KEY`] and the id.
    async fn poll_source(&self, viewer: &str, (t, u): (String, String), lo: String, n: i64) -> Result<Vec<Note>, sqlx::Error> {
        let rows: Vec<PollNoteRow> = sqlx::query_as(
            "SELECT i.key, i.reason, i.poll_uri, i.is_creator, i.voter_count, i.indexed_at, i.question, i.author_did FROM ( \
               SELECT $2::text || lpad(n.id::text, 20, '0') AS key, n.reason, n.poll_uri, n.is_creator, n.voter_count, n.indexed_at, p.question, p.author_did \
               FROM private_umbrae_poll_notifications n JOIN private_inline_polls p ON p.uri = n.poll_uri WHERE n.recipient_did = $1) i \
             WHERE (i.indexed_at, i.key COLLATE \"C\") < ($3::text::timestamptz, $4 COLLATE \"C\") AND i.indexed_at > $5::text::timestamptz \
             ORDER BY i.indexed_at DESC, i.key COLLATE \"C\" DESC LIMIT $6",
        )
        .bind(viewer)
        .bind(super::cursor::POLL_KEY)
        .bind(t)
        .bind(u)
        .bind(lo)
        .bind(n)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|p| {
                let row = NoteRow { space_id: 0, repo: p.author_did.clone(), uri: p.key.clone(), cid: String::new(), cid_at: p.indexed_at, first_at: p.indexed_at, subject: Some(p.poll_uri.clone()) };
                Note { reason: Reason::Poll, row, invite: None, poll: Some(p) }
            })
            .collect())
    }

    /// The inline poll notifications of `notes` the viewer is shown, as
    /// views: only while the viewer may still read the poll's post.
    async fn poll_items(&self, viewer: &str, notes: Vec<Note>, seen: DateTime<Utc>) -> Result<Vec<(Keyset, Value)>, sqlx::Error> {
        let mut out = Vec::new();
        for n in notes {
            let Some(p) = &n.poll else { continue };
            if !super::routes::voter_may_read(self, viewer, &p.poll_uri).await? {
                continue;
            }
            let v = crate::private_tier::poll_notices::item(&p.reason, &p.poll_uri, &p.poll_uri, p.question.as_deref(), p.is_creator, p.voter_count, p.indexed_at <= seen, p.indexed_at);
            out.push((n.key(), v));
        }
        Ok(out)
    }

    /// The viewer's community invitations, any state, newest first by
    /// `(invited_at, key)`, older than `(t, u)`, newer than `lo`, at most
    /// `n`. The key is [`super::cursor::INVITE_KEY`] and the id.
    async fn invite_source(&self, viewer: &str, (t, u): (String, String), lo: String, n: i64) -> Result<Vec<Note>, sqlx::Error> {
        let rows: Vec<InviteRow> = sqlx::query_as(
            "SELECT i.key, i.community_id, i.by_did, i.role, i.state, i.invited_at, i.updated_at, i.name_inviter FROM ( \
               SELECT $2::text || lpad(id::text, 20, '0') AS key, * FROM private_umbrae_community_invites WHERE did = $1) i \
             WHERE (i.invited_at, i.key COLLATE \"C\") < ($3::text::timestamptz, $4 COLLATE \"C\") AND i.invited_at > $5::text::timestamptz \
             ORDER BY i.invited_at DESC, i.key COLLATE \"C\" DESC LIMIT $6",
        )
        .bind(viewer)
        .bind(super::cursor::INVITE_KEY)
        .bind(t)
        .bind(u)
        .bind(lo)
        .bind(n)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|i| {
                let row = NoteRow { space_id: 0, repo: i.by_did.clone(), uri: i.key.clone(), cid: String::new(), cid_at: i.invited_at, first_at: i.invited_at, subject: None };
                Note { reason: Reason::Invite, row, invite: Some(i), poll: None }
            })
            .collect())
    }

    /// The community invitations of `notes` the viewer is shown, as
    /// views: any whose inviter and viewer block each other is left out,
    /// and any whose community is gone.
    async fn invite_items(&self, viewer: &str, notes: Vec<Note>, seen: DateTime<Utc>) -> Result<Vec<(Keyset, Value)>, sqlx::Error> {
        if notes.is_empty() {
            return Ok(Vec::new());
        }
        let mut inviters: Vec<String> = notes.iter().map(|n| n.row.repo.clone()).collect();
        inviters.sort_unstable();
        inviters.dedup();
        let ctx = self.ctx(Some(viewer), &inviters, false).await?;
        let named: Vec<String> = notes.iter().filter_map(|n| n.invite.as_ref().filter(|i| i.name_inviter).map(|i| i.by_did.clone())).collect();
        let handles = self.handles(&named).await?;
        let kept = self.kept();
        let mut out = Vec::new();
        for n in notes {
            let Some(i) = &n.invite else { continue };
            if ctx.blocks(viewer, &i.by_did) || ctx.blocks(&i.by_did, viewer) {
                continue;
            }
            let Some(c) = kept.by_key.values().find(|c| c.id == i.community_id) else { continue };
            let mut community = super::membership::ref_json(c);
            community["name"] = json!(c.name);
            let mut v = json!({
                "reason": Reason::Invite.word(),
                "indexedAt": ts(i.invited_at),
                "isRead": i.invited_at <= seen,
                "community": community,
                "invitation": {"role": i.role, "state": i.state, "updatedAt": ts(i.updated_at)},
            });
            // A moderator is named to the invitee only when it asked to be.
            if i.name_inviter {
                v["author"] = json!({"did": i.by_did, "handle": handles.get(&i.by_did).cloned().unwrap_or_else(|| "handle.invalid".to_string())});
            }
            out.push((n.key(), v));
        }
        Ok(out)
    }

    /// The sources of this read, each with its spaces: the new-post source
    /// only with `posts`, once per part, over its covered spaces and spans.
    /// Community invitations always; nothing else when the viewer can read
    /// no space.
    fn reasons<'a>(&self, vis: &'a Visible, posts: Option<&'a PostSource>) -> Vec<(Reason, &'a Visible, Option<&'a Intervals>)> {
        if vis.none_allowed() {
            return vec![(Reason::Invite, vis, None), (Reason::Poll, vis, None)];
        }
        let mut r: Vec<(Reason, &Visible, Option<&Intervals>)> =
            [Reason::Reply, Reason::Quote, Reason::Like, Reason::Repost, Reason::Invite, Reason::Poll].into_iter().map(|x| (x, vis, None)).collect();
        if self.mentions_ready() {
            r.push((Reason::Mention, vis, None));
        }
        for (v, spans) in posts.iter().flat_map(|p| p.parts.iter()) {
            r.push((Reason::Post, v, Some(spans)));
        }
        r
    }

    /// The notifications of `notes` (newest first) the viewer may see, as
    /// views, in order, with the reply+mention dedupe after gating. Uses a
    /// fresh `Ctx`; a new post also passes [`Umbrae::new_post_ok`] under
    /// `history`.
    async fn gate(&self, viewer: &str, notes: Vec<Note>, seen: DateTime<Utc>, history: Option<(&PrefsHistory, &Receipts)>) -> Result<Vec<(Keyset, Value)>, sqlx::Error> {
        let (invites, notes): (Vec<Note>, Vec<Note>) = notes.into_iter().partition(|n| n.reason == Reason::Invite);
        let (polls, notes): (Vec<Note>, Vec<Note>) = notes.into_iter().partition(|n| n.reason == Reason::Poll);
        let mut invites = self.invite_items(viewer, invites, seen).await?;
        invites.extend(self.poll_items(viewer, polls, seen).await?);
        if invites.is_empty() {
            return self.gate_posts(viewer, notes, seen, history).await;
        }
        let mut out = self.gate_posts(viewer, notes, seen, history).await?;
        out.extend(invites);
        // In order again: a stable sort keeps one key's reasons as they were.
        out.sort_by(|a, b| newest_first(&a.0, &b.0));
        Ok(out)
    }

    /// [`Umbrae::gate`] for every reason but a community invitation.
    async fn gate_posts(&self, viewer: &str, notes: Vec<Note>, seen: DateTime<Utc>, history: Option<(&PrefsHistory, &Receipts)>) -> Result<Vec<(Keyset, Value)>, sqlx::Error> {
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
        let ctx = self.ctx(Some(viewer), &dids, false).await?;
        let now = Utc::now();
        // Subjects the viewer may see: theirs, held, not withheld, admitted.
        let subject_ok: HashSet<String> = subject_rows.iter().filter(|r| r.repo == viewer && self.admit(viewer, r, &ctx, now).is_some()).map(|r| r.uri.clone()).collect();
        // The mutes Prism holds, read now, for the new posts.
        let muted = if notes.iter().any(|n| n.reason == Reason::Post) { super::lists::muted_by(&self.pool, viewer).await? } else { HashSet::new() };
        let mut admitted = Vec::new();
        for n in notes {
            if n.row.subject.as_ref().is_some_and(|s| !subject_ok.contains(s)) || (!matches!(n.reason, Reason::Mention | Reason::Post) && n.row.subject.is_none()) {
                continue;
            }
            if n.reason == Reason::Post {
                let Some(h) = history else { continue };
                if !self.new_post_ok(viewer, &n.row, h, &ctx, &muted).await? {
                    continue;
                }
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
                // Never here: `gate` takes them apart.
                Reason::Invite | Reason::Poll => None,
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
        let (items, next, seen) = self.notifications_keyed(viewer, limit, cursor).await?;
        Ok((Page { items: items.into_iter().map(|(_, v)| v).collect(), next }, seen))
    }

    /// [`Umbrae::notifications`] with each item's place, for the merged
    /// `tools.umbrae.notification.listNotifications` (Umbrae v0.11.0).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn notifications_keyed(&self, viewer: &str, limit: u32, cursor: Option<Keyset>) -> Result<(Vec<(Keyset, Value)>, Option<Keyset>, DateTime<Utc>), sqlx::Error> {
        let seen = self.seen_at(viewer).await?;
        let limit = usize::try_from(limit.clamp(1, MAX_LIMIT)).unwrap_or(1);
        let w = i64::try_from(limit * 2).unwrap_or(200);
        let vis = self.visible(viewer, None, None).await?;
        let mut items: Vec<(Keyset, Value)> = Vec::new();
        let mut next: Option<Keyset> = None;
        // With no space to read, community invitations alone.
        let posts = if vis.none_allowed() { None } else { self.post_source(viewer, &vis).await? };
        let mut key = cursor;
        let mut last_emitted: Option<Keyset> = None;
        for _ in 0..ROUNDS {
            let mut notes = Vec::new();
            let mut frontier: Option<Keyset> = None;
            for (reason, v, spans) in self.reasons(&vis, posts.as_ref()) {
                let got = self.source(reason, viewer, (v, spans), key.as_ref(), None, w).await?;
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
            for (k, v) in self.gate(viewer, notes, seen, posts.as_ref().map(|p| (&p.history, &p.receipts))).await? {
                if items.len() == limit {
                    break;
                }
                items.push((k.clone(), v));
                last_emitted = Some(k);
            }
            if items.len() == limit {
                next = last_emitted.clone();
                break;
            }
            // Everything newer than the frontier is settled.
            match frontier {
                None => {
                    next = None;
                    break;
                }
                Some(f) => {
                    next = Some(f.clone());
                    key = Some(f);
                }
            }
        }
        if items.is_empty() {
            next = None;
        }
        Ok((items, next, seen))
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
        let posts = if vis.none_allowed() { None } else { self.post_source(viewer, &vis).await? };
        let mut notes = Vec::new();
        for (reason, v, spans) in self.reasons(&vis, posts.as_ref()) {
            notes.extend(self.source(reason, viewer, (v, spans), None, Some(seen), UNREAD_READ).await?);
        }
        notes.sort_by(|a, b| newest_first(&a.key(), &b.key()).then(a.reason.cmp(&b.reason)));
        Ok(self.gate(viewer, notes, seen, posts.as_ref().map(|p| (&p.history, &p.receipts))).await?.len().min(UNREAD_CAP))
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
