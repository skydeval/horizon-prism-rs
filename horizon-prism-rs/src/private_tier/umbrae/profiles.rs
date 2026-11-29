//! The hidden profile and hidden follows (umbrae-sync §32.5, §32.6).
//!
//! - **The hidden profile** (Umbrae v0.7.3, v0.7.4) is one record, the owner's
//!   `tools.umbrae.profile` at `self` in its profile space, synced on the
//!   owner's delegation. It is shown to anyone in an audience it lists
//!   (`umbrae::profile::can_view_profile`): the owner's followers or one
//!   of its groups, as held and live; a community, while served, live and
//!   the owner still writes there; everyone with Umbrae, while the
//!   everyone switch is on and the viewer is a Prism member. The profile
//!   space must be sound (its synced policy passing `check_policy`, no
//!   members). The audience list goes to the owner only (and to
//!   moderation). Once the owner has, or has deleted, a profile space
//!   (`private_umbrae_profile_owners`), the legacy copies are ignored,
//!   with or without a record (Umbrae v0.7.4).
//! - **Legacy copies** (Umbrae v0.7.0 to v0.7.2), only for an owner who
//!   never had a profile space: its owner's `tools.umbrae.profile` at `self` in
//!   a group, its followers space, a community or its everyone space. A
//!   viewer is shown the narrowest copy they may see (the space and the
//!   record).
//! - Either passes the moderation gate; every other case leaves the actor
//!   out, alike. Images (the avatar, the banner, link icons) are bare
//!   CIDs; the bytes come only through `getProfileImage`, CID-checked,
//!   never public. No space or record URI is sent. Umbrae v0.6.0's fields
//!   (pronoun sets and mode, links, alt text) are checked again as served,
//!   since a row held before v0.6.0 was never checked for them: an entry
//!   that fails is left out, never the profile.
//! - **The hidden status** (Umbrae v0.10.6), the owner's
//!   `app.bsky.actor.status` at `self` in its profile space, goes with the
//!   one profile exactly where it shows (`can_view_status`), while current:
//!   `durationMinutes`, else `umbrae.status_default_mins`; its thumb through
//!   `getProfileBlob` (`can_view_status_blob`). A legacy copy has none.
//! - **The pinned post** (Umbrae v0.10.6) is served only to a viewer who may
//!   see that post (`can_view_pinned_post`); otherwise it's left out.
//! - **Hidden follows** are served to their owner only, from their own
//!   live only-me space, newest first by record key; a follow of a deleted
//!   account is left out. Blocks don't apply: it is the owner's own list.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use proto_blue::common::strings::grapheme_len;
use serde_json::{Value, json};
use umbrae::SpaceState;
use umbrae::profile::{AudienceSource, PinnedState, can_view_pinned_post, can_view_profile, can_view_profile_blob, can_view_status, can_view_status_blob};
use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae_lexicons::{Audience, BSKY_POST, BSKY_STATUS, FOLLOW, MAX_LINK_TITLE, MAX_PROFILE_LINKS, MAX_PRONOUN_FORMS, MAX_PRONOUN_SETS, PROFILE, Profile, Record, SELF_RKEY, Status, StrongRef, Target};

use super::context::Ctx;
use super::serve::{Admitted, MAX_LIMIT, Page, PostRow};
use super::{Held, Kind, Umbrae};
use crate::hydration::ts;

/// `getProfiles`' actors at most.
pub(crate) const MAX_ACTORS: usize = 25;
/// `getFollows`' default page.
pub(crate) const DEFAULT_FOLLOWS: u32 = 100;

/// One profile the viewer may see: its row, value and source.
pub(in crate::private_tier) struct Seen {
    pub actor: String,
    pub held: Arc<Held>,
    pub row: PostRow,
    pub value: Value,
    pub from: Origin,
    /// The one profile's hidden status while it shows to the viewer
    /// (Umbrae v0.10.6, `can_view_status`): its record value and record.
    pub status: Option<(Value, Box<Status>)>,
    /// The one profile's `pinnedPost` shows to the viewer
    /// (`can_view_pinned_post`); never for a legacy copy.
    pub pinned: bool,
}

/// Where a seen profile comes from.
pub(in crate::private_tier) enum Origin {
    /// A legacy copy, with its witness.
    Copy(Admitted),
    /// The one profile in the owner's profile space, as Umbrae reads it.
    One(Box<Profile>),
}

/// The audiences as Prism holds them, for `can_view_profile`: a group (the
/// followers space among them) held here, live and served; a community
/// kept here, by its table, while the communities switch is on
/// (umbrae-communities v2 §8); "everyone with Umbrae" while the everyone
/// switch is on and the viewer is a Prism member. Anything else grants
/// nothing.
struct Audiences {
    by_uri: HashMap<String, Arc<Held>>,
    everyone: bool,
    communities: Option<Arc<super::communities::Kept>>,
    /// The private accounts here whose rules admit this viewer
    /// (umbrae-private-accounts v1 §13); empty while the switch is off.
    private: std::collections::HashSet<String>,
}

impl AudienceSource for Audiences {
    fn state(&self, space: &SpaceRef) -> Option<&SpaceState> {
        self.by_uri.get(&space.to_string()).map(|h| &h.state)
    }

    fn admits(&self, _viewer: &str) -> bool {
        self.everyone
    }

    fn community_member(&self, community: &umbrae_lexicons::CommunityRef, did: &str) -> Option<umbrae::community::Role> {
        self.communities.as_ref()?.role(community, did)
    }

    fn private_viewer(&self, owner: &str, _viewer: &str) -> bool {
        self.private.contains(owner)
    }
}

/// The audience list as its owner sees it: `{kind, space?}` each.
fn audiences_view(p: &Profile) -> Value {
    let list: Vec<Value> = p
        .audiences
        .iter()
        .flatten()
        .filter_map(|a| match a {
            Audience::Followers => Some(json!({"kind": "followers"})),
            Audience::Group(g) => Some(json!({"kind": "group", "space": g.to_string()})),
            Audience::Community(c) => Some(json!({"kind": "community", "community": {"app": c.app(), "key": c.key()}})),
            Audience::Everyone => Some(json!({"kind": "everyone"})),
            Audience::Private => Some(json!({"kind": "private"})),
            _ => None,
        })
        .collect();
    Value::Array(list)
}

/// A one profile read: its space, row, URI, record and value.
type Found = (Arc<Held>, PostRow, SpaceRecordUri, Box<Profile>, Value);
/// A profile-space row: space, repo, URI, CID, `cid_at`, value, checked.
type OneRow = (i64, String, String, String, chrono::DateTime<Utc>, Vec<u8>, String);

/// A blob ref's CID as stored JSON: `{"ref": {"$link": cid}}`.
fn blob_cid(v: Option<&Value>) -> Option<String> {
    v?.pointer("/ref/$link").and_then(Value::as_str).map(str::to_string)
}

/// A string of 1 to `bytes` bytes and at most `graphemes` graphemes, as
/// Umbrae v0.6.0 checks the profile's new fields.
fn bounded(v: Option<&Value>, bytes: usize, graphemes: usize) -> Option<&str> {
    v?.as_str().filter(|s| !s.is_empty() && s.len() <= bytes && grapheme_len(s) <= graphemes)
}

/// An https URL, as Umbrae checks a profile link.
fn is_https(url: &str) -> bool {
    url.len() > "https://".len() && url.len() <= 2048 && url.starts_with("https://") && !url.contains(char::is_whitespace)
}

/// An image blob as Umbrae allows on a profile: png, jpeg or webp (Umbrae
/// v0.10.0), at most 1 MB.
/// Its CID and `mimeType`.
fn image_blob(v: Option<&Value>) -> Option<(String, String)> {
    let v = v?;
    let mime = v.get("mimeType")?.as_str()?;
    let size = v.get("size")?.as_i64()?;
    (v.get("$type")?.as_str()? == "blob" && ["image/png", "image/jpeg", "image/webp"].contains(&mime) && (0..=1_000_000).contains(&size)).then_some((blob_cid(Some(v))?, mime.to_string()))
}

/// One profile link as served.
struct Link {
    url: String,
    title: Option<String>,
    /// The icon's CID and `mimeType`.
    icon: Option<(String, String)>,
}

/// The profile's links that hold (Umbrae v0.6.0), the first 10: a link
/// with no https URL is left out; a bad title or icon is left off its
/// link. Shorteners and duplicates are Horizon's to hide.
fn links(v: &Value) -> Vec<Link> {
    let Some(links) = v.get("links").and_then(Value::as_array) else { return Vec::new() };
    links
        .iter()
        .filter_map(|l| {
            let url = bounded(l.get("url"), 2048, 2048).filter(|u| is_https(u))?;
            Some(Link { url: url.to_string(), title: bounded(l.get("title"), 300, MAX_LINK_TITLE).map(str::to_string), icon: image_blob(l.get("icon")) })
        })
        .take(MAX_PROFILE_LINKS)
        .collect()
}

/// The profile's pronoun sets that hold, the first 10: a set with 0 or
/// more than 12 forms, or a form over 24 graphemes, is left out. An empty
/// array is served as written (it hides the short form); one whose every
/// set is left out is not served.
fn pronoun_sets(v: &Value) -> Option<Value> {
    let sets = v.get("pronounSets")?.as_array()?;
    if sets.is_empty() {
        return Some(json!([]));
    }
    let kept: Vec<Value> = sets
        .iter()
        .filter_map(|s| {
            let forms = s.get("forms")?.as_array()?;
            if !(1..=MAX_PRONOUN_FORMS).contains(&forms.len()) {
                return None;
            }
            let forms: Vec<&str> = forms.iter().map(|f| bounded(Some(f), 64, 24)).collect::<Option<_>>()?;
            Some(json!({"forms": forms}))
        })
        .take(MAX_PRONOUN_SETS)
        .collect();
    (!kept.is_empty()).then_some(Value::Array(kept))
}

/// A profile copy's row: space, repo, URI, CID, `cid_at`, value.
type CopyRow = (i64, String, String, String, chrono::DateTime<Utc>, Vec<u8>);
/// The caller's own copy: space, URI, CID, `cid_at`, value.
type OwnCopy = (i64, String, String, chrono::DateTime<Utc>, Vec<u8>);
/// The best copy so far: rank, change time, row, space, witness, value.
type Best = (u8, String, PostRow, Arc<Held>, Admitted, Value);

/// A profile copy's audience by its space: how narrow (lower is
/// narrower) and its word. `None` where no profile belongs.
fn audience(held: &Held) -> Option<(u8, &'static str)> {
    match held.kind {
        Kind::Group if held.space.skey() == umbrae_lexicons::FOLLOWERS_SKEY => Some((1, "followers")),
        Kind::Group => Some((0, "group")),
        Kind::Everyone => Some((3, "everyone")),
        // A 0.7 community copy is never shown (Umbrae v0.8.0).
        Kind::Community | Kind::OnlyMe | Kind::Labeler | Kind::Profile | Kind::Private | Kind::Blocks => None,
    }
}

/// Record that `did` has a profile space, or (`deleted`) had one: either
/// way its legacy copies are never read again (Umbrae v0.7.4).
///
/// # Errors
///
/// Database errors.
pub(crate) async fn mark_profile_owner(pool: &sqlx::PgPool, did: &str, deleted: bool) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO private_umbrae_profile_owners (did, deleted) VALUES ($1, $2) ON CONFLICT (did) DO UPDATE SET deleted = EXCLUDED.deleted, at = now()")
        .bind(did)
        .bind(deleted)
        .execute(pool)
        .await?;
    Ok(())
}

impl Umbrae {
    /// `tools.umbrae.actor.getProfile` (Umbrae v0.7.4): `actor`'s hidden
    /// profile as the viewer may see it, the record value with its blob
    /// refs; `audiences` only for its owner. `None` alike for no profile,
    /// not allowed and not held.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profile_record(&self, viewer: &str, actor: &str) -> Result<Option<Value>, sqlx::Error> {
        Ok(self.profile_answer(viewer, actor).await?.map(|(v, _)| v))
    }

    /// `getProfile`'s `profile` and `status` (Umbrae v0.10.6): the record
    /// value as [`Self::profile_record`] serves it, its `pinnedPost` left
    /// out unless the viewer may see that post, and the status while it
    /// shows to the viewer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profile_answer(&self, viewer: &str, actor: &str) -> Result<Option<(Value, Option<Value>)>, sqlx::Error> {
        let Some(s) = self.seen(viewer, &[actor.to_string()], false, None).await?.pop() else { return Ok(None) };
        let mut v = s.value;
        if let Some(o) = v.as_object_mut() {
            if viewer != actor {
                o.remove("audiences");
            }
            if !s.pinned {
                o.remove("pinnedPost");
            }
        }
        Ok(Some((v, s.status.map(|(sv, _)| sv))))
    }

    /// The hidden profiles of `actors` the viewer may see, one copy each
    /// (Umbrae v0.7.0, umbrae-communities design §11): of the actor's own
    /// copies at `self` in the held spaces the viewer may see and may see
    /// the record in, the narrowest audience (a group, then followers, then
    /// a community, then everyone), ties to the latest `updatedAt` (else
    /// `createdAt`); the moderation gate passing on it and its author. One
    /// `Ctx` for all.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(in crate::private_tier) async fn seen_profiles(&self, viewer: &str, actors: &[String]) -> Result<Vec<Seen>, sqlx::Error> {
        self.seen(viewer, actors, false, None).await
    }

    /// Per actor, in order: the one profile when it has a profile-space
    /// record, else the legacy copies ([`Self::seen_profile_copies`]).
    async fn seen(&self, viewer: &str, actors: &[String], every: bool, blob: Option<&umbrae_core::Cid>) -> Result<Vec<Seen>, sqlx::Error> {
        let mut wanted: Vec<String> = Vec::new();
        for a in actors {
            if !wanted.contains(a) {
                wanted.push(a.clone());
            }
        }
        let (mut ones, moved) = self.one_profiles(viewer, &wanted, blob).await?;
        let legacy: Vec<String> = wanted.iter().filter(|a| !moved.contains(*a)).cloned().collect();
        let mut copies = self.seen_profile_copies(viewer, &legacy, every).await?;
        let mut out = Vec::new();
        for actor in &wanted {
            if let Some(s) = ones.remove(actor) {
                out.push(s);
                continue;
            }
            let (mine, rest): (Vec<Seen>, Vec<Seen>) = copies.into_iter().partition(|s| &s.actor == actor);
            copies = rest;
            out.extend(mine);
        }
        Ok(out)
    }

    /// The one profiles of `wanted` the viewer may see (Umbrae v0.7.4), and
    /// every actor known to have, or to have deleted, a profile space: their
    /// copies are never read, whether or not a record is there. With
    /// `blob`, only a profile whose blob it is (`can_view_profile_blob`).
    async fn one_profiles(&self, viewer: &str, wanted: &[String], blob: Option<&umbrae_core::Cid>) -> Result<(HashMap<String, Seen>, std::collections::HashSet<String>), sqlx::Error> {
        let mut moved: std::collections::HashSet<String> =
            sqlx::query_scalar::<_, String>("SELECT did FROM private_umbrae_profile_owners WHERE did = ANY($1)").bind(wanted).fetch_all(&self.pool).await?.into_iter().collect();
        let mut seen = HashMap::new();
        let held: Vec<Arc<Held>> = wanted
            .iter()
            .filter_map(|a| umbrae::space::profile_space(a).ok())
            .filter_map(|s| self.held_space(&s.to_string()))
            .filter(|h| h.kind == Kind::Profile)
            .collect();
        moved.extend(held.iter().map(|h| h.space.authority().to_string()));
        if held.is_empty() {
            return Ok((seen, moved));
        }
        let ids: Vec<i64> = held.iter().map(|h| h.id).collect();
        let rows: Vec<OneRow> = sqlx::query_as(
            "SELECT space_id, repo, uri, cid, cid_at, value, checked FROM private_space_records WHERE space_id = ANY($1) AND collection = $2 AND rkey = $3",
        )
        .bind(&ids)
        .bind(PROFILE)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let now = Utc::now();
        let mut found: Vec<Found> = Vec::new();
        for (space_id, repo, uri, cid, cid_at, value, checked) in rows {
            let Some(h) = held.iter().find(|h| h.id == space_id) else { continue };
            if repo != h.space.authority() {
                continue;
            }
            moved.insert(repo.clone());
            if checked != "profile" || !(h.live(self.cfg.serve_stale_mins, now) || viewer == repo) {
                continue;
            }
            let Ok(parsed) = SpaceRecordUri::parse(&uri) else { continue };
            let Some(m) = super::space_uri::decode_readable(&value) else { continue };
            let Ok(Some(Record::Profile(p))) = umbrae_lexicons::validate_record(&parsed, &m) else { continue };
            if p.audiences.is_none() {
                continue;
            }
            let Some(v) = super::json::block_to_json(&value) else { continue };
            found.push((Arc::clone(h), PostRow { space_id, repo, uri, cid, cid_at }, parsed, p, v));
        }
        if found.is_empty() {
            return Ok((seen, moved));
        }
        // The audiences as held: groups (followers among them), live and
        // served; communities by the table kept here.
        let by_uri: HashMap<String, Arc<Held>> = self
            .all_held()
            .values()
            .filter(|h| h.kind == Kind::Group && h.live(self.cfg.serve_stale_mins, now))
            .map(|h| (h.space.to_string(), Arc::clone(h)))
            .collect();
        let mut dids: Vec<String> = found.iter().map(|(_, row, ..)| row.repo.clone()).collect();
        for (_, _, _, p, _) in &found {
            for a in p.audiences.iter().flatten() {
                if let Audience::Group(s) = a {
                    dids.push(s.authority().to_string());
                }
            }
        }
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        // `#privateAudience`: served only by the private space's serving
        // app, to whoever passes its owner's rules here.
        let listing: Vec<String> = if self.private_on() {
            found.iter().filter(|(_, _, _, p, _)| p.audiences.iter().flatten().any(|a| matches!(a, Audience::Private))).map(|(_, row, ..)| row.repo.clone()).collect()
        } else {
            Vec::new()
        };
        let private = self.private_audience(viewer, &listing).await?;
        let source = Audiences { by_uri, everyone: self.switches().everyone && ctx.is_member(viewer), communities: self.switches().communities.then(|| self.kept()), private };
        // Umbrae v0.10.6: each profile space's status, shown exactly where
        // the profile is while current; the reader's own limit without a
        // duration.
        let statuses = self.statuses(&ids).await?;
        let now_text = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let minutes = i64::from(self.cfg.status_default_mins);
        let status_of = |h: &Held, uri: &SpaceRecordUri, p: &Profile| {
            statuses.get(&h.id).filter(|(su, st, _)| can_view_status(Some(viewer), su, st, uri, p, &h.state, &source, &ctx, &now_text, minutes))
        };
        let shown: Vec<_> = found
            .into_iter()
            .filter(|(h, _, uri, p, _)| match blob {
                Some(cid) => {
                    can_view_profile_blob(Some(viewer), cid, uri, p, &h.state, &source, &ctx)
                        || statuses.get(&h.id).is_some_and(|(su, st, _)| can_view_status_blob(Some(viewer), cid, su, st, uri, p, &h.state, &source, &ctx, &now_text, minutes))
                }
                None => can_view_profile(Some(viewer), uri, p, &h.state, &source, &ctx),
            })
            .collect();
        let mut items: Vec<(String, String)> = shown.iter().map(|(_, row, ..)| (row.uri.clone(), row.repo.clone())).collect();
        items.extend(shown.iter().filter_map(|(h, row, uri, p, _)| status_of(h, uri, p).map(|(su, ..)| (su.to_string(), row.repo.clone()))));
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        for (held, row, uri, p, value) in shown {
            if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            let status = status_of(&held, &uri, &p).filter(|(su, ..)| !gate.get(&su.to_string()).is_some_and(|g| g.is_hidden())).map(|(_, st, v)| (v.clone(), st.clone()));
            let pinned = match &p.pinned_post {
                Some(pin) => self.pinned_visible(viewer, &row.repo, pin, &ctx).await?,
                None => false,
            };
            let actor = row.repo.clone();
            seen.insert(actor.clone(), Seen { actor, held, row, value, from: Origin::One(p), status, pinned });
        }
        Ok((seen, moved))
    }

    /// The held statuses of profile spaces `ids` (Umbrae v0.10.6): the
    /// authority's `app.bsky.actor.status` at `self`, as Umbrae reads it,
    /// with its value, by space.
    async fn statuses(&self, ids: &[i64]) -> Result<HashMap<i64, (SpaceRecordUri, Box<Status>, Value)>, sqlx::Error> {
        let rows: Vec<(i64, String, String, Vec<u8>)> = sqlx::query_as(
            "SELECT space_id, repo, uri, value FROM private_space_records WHERE space_id = ANY($1) AND collection = $2 AND rkey = $3 AND checked = 'status'",
        )
        .bind(ids)
        .bind(BSKY_STATUS)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut out = HashMap::new();
        for (space_id, repo, uri, value) in rows {
            let Some(h) = self.held(space_id) else { continue };
            let Ok(parsed) = SpaceRecordUri::parse(&uri) else { continue };
            if repo != h.space.authority() {
                continue;
            }
            let Some(m) = super::space_uri::decode_readable(&value) else { continue };
            let Ok(Some(Record::Status(st))) = umbrae_lexicons::validate_record(&parsed, &m) else { continue };
            let Some(v) = super::json::block_to_json(&value) else { continue };
            out.insert(space_id, (parsed, st, v));
        }
        Ok(out)
    }

    /// Whether `viewer`, who sees `owner`'s profile, may see its pinned post
    /// (Umbrae v0.10.6, `can_view_pinned_post`): a hidden post held here, in
    /// a space the viewer may see now; the owner's private post (either
    /// form) by its rules here; any other public post. A hidden post not
    /// held, or a space not served, shows nothing.
    async fn pinned_visible(&self, viewer: &str, owner: &str, pin: &StrongRef, ctx: &Ctx) -> Result<bool, sqlx::Error> {
        let private_post = match &pin.target {
            Target::Hidden(u) if super::private_accounts::is_private_space(u.space()) => Some(u.to_string()),
            Target::Public(p) if p.did == owner && p.collection == BSKY_POST && self.is_private_owner(owner) => {
                super::private_accounts::as_private(&p.to_string()).map(|u| u.to_string())
            }
            _ => None,
        };
        let state_held;
        let state = match (&pin.target, private_post) {
            (Target::Hidden(_), Some(_)) => PinnedState::Private { viewer_passes: viewer == owner || self.admits(owner, viewer, &mut super::private_serve::Memo::default()).await? },
            (Target::Public(_), Some(alias)) => {
                let held: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM private_space_records WHERE uri = $1 AND checked = 'pa_post')").bind(&alias).fetch_one(&self.pool).await?;
                if held {
                    PinnedState::Private { viewer_passes: viewer == owner || self.admits(owner, viewer, &mut super::private_serve::Memo::default()).await? }
                } else {
                    PinnedState::Public
                }
            }
            (Target::Hidden(u), None) => {
                let row: Option<i64> = sqlx::query_scalar("SELECT space_id FROM private_space_records WHERE uri = $1 AND checked = 'post' LIMIT 1").bind(u.to_string()).fetch_optional(&self.pool).await?;
                let held = row.and_then(|id| self.held(id)).filter(|h| self.may_see(viewer, h, ctx, Utc::now()));
                state_held = held.map(|h| self.seen_state(viewer, &h).into_owned());
                PinnedState::Hidden(state_held.as_ref())
            }
            (Target::Public(_), None) => PinnedState::Public,
        };
        Ok(can_view_pinned_post(Some(viewer), owner, pin, state, ctx))
    }

    /// The copies behind [`Self::seen_profiles`]: the best one per actor,
    /// or with `every` all of them the viewer may see (for
    /// `getProfileImage`, so an image in any visible copy is served, not
    /// only the chosen one's).
    async fn seen_profile_copies(&self, viewer: &str, actors: &[String], every: bool) -> Result<Vec<Seen>, sqlx::Error> {
        let wanted: Vec<String> = actors.to_vec();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<CopyRow> = sqlx::query_as(
            "SELECT space_id, repo, uri, cid, cid_at, value FROM private_space_records WHERE checked = 'profile' AND repo = ANY($1) AND collection = $2 AND rkey = $3",
        )
        .bind(&wanted)
        .bind(PROFILE)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut dids: Vec<String> = wanted.clone();
        dids.extend(rows.iter().filter_map(|r| self.held(r.0)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        // Per actor: (rank, change time, row, held, witness, value).
        let mut best: HashMap<String, Best> = HashMap::new();
        let mut all: Vec<(String, Best)> = Vec::new();
        for (space_id, repo, uri, cid, cid_at, value) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Some(rank) = audience(&held).map(|(r, _)| r) else { continue };
            let row = PostRow { space_id, repo: repo.clone(), uri, cid, cid_at };
            let Some(adm) = self.admit(viewer, &row, &ctx, now) else { continue };
            let Some(v) = super::json::block_to_json(&value) else { continue };
            let changed = v.get("updatedAt").or_else(|| v.get("createdAt")).and_then(Value::as_str).unwrap_or_default().to_string();
            if every {
                all.push((repo, (rank, changed, row, held, adm, v)));
                continue;
            }
            let better = best.get(&repo).is_none_or(|(r, at, ..)| rank < *r || (rank == *r && changed > *at));
            if better {
                best.insert(repo, (rank, changed, row, held, adm, v));
            }
        }
        if every {
            let items: Vec<(String, String)> = all.iter().map(|(a, (_, _, row, ..))| (row.uri.clone(), a.clone())).collect();
            let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
            return Ok(all
                .into_iter()
                .filter(|(_, (_, _, row, ..))| !gate.get(&row.uri).is_some_and(|g| g.is_hidden()))
                .map(|(actor, (_, _, row, held, admitted, value))| Seen { actor, held, row, value, from: Origin::Copy(admitted), status: None, pinned: false })
                .collect());
        }
        let items: Vec<(String, String)> = best.iter().map(|(a, (_, _, row, ..))| (row.uri.clone(), a.clone())).collect();
        let gate = crate::moderation::gate_hidden(&self.pool, &items).await?;
        let mut out = Vec::new();
        for actor in wanted {
            let Some((_, _, row, held, admitted, value)) = best.remove(&actor) else { continue };
            if gate.get(&row.uri).is_some_and(|g| g.is_hidden()) {
                continue;
            }
            out.push(Seen { actor, held, row, value, from: Origin::Copy(admitted), status: None, pinned: false });
        }
        Ok(out)
    }

    /// `getMyProfileCopies` (design §11): the caller's own legacy profile
    /// copies, one per audience space it wrote one in, as held. The one
    /// profile is no copy: its audiences come with the owner's own
    /// `getProfiles`.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn my_profile_copies(&self, viewer: &str) -> Result<Value, sqlx::Error> {
        let rows: Vec<OwnCopy> = sqlx::query_as(
            "SELECT space_id, uri, cid, cid_at, value FROM private_space_records WHERE checked = 'profile' AND repo = $1 AND collection = $2 AND rkey = $3 ORDER BY uri",
        )
        .bind(viewer)
        .bind(PROFILE)
        .bind(SELF_RKEY)
        .fetch_all(&self.pool)
        .await?;
        let mut dids: Vec<String> = vec![viewer.to_string()];
        dids.extend(rows.iter().filter_map(|r| self.held(r.0)).map(|h| h.space.authority().to_string()));
        let ctx = Ctx::load(&self.pool, Some(viewer), &dids, false).await?;
        let now = Utc::now();
        let mut copies = Vec::new();
        for (space_id, uri, cid, cid_at, value) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Some((_, kind)) = audience(&held) else { continue };
            if self.admit(viewer, &PostRow { space_id, repo: viewer.to_string(), uri, cid, cid_at }, &ctx, now).is_none() {
                continue;
            }
            let v = super::json::block_to_json(&value).unwrap_or(Value::Null);
            let mut c = json!({"audience": {"kind": kind, "space": held.space.to_string()}, "createdAt": v.get("createdAt").cloned().unwrap_or(Value::Null), "indexedAt": ts(cid_at)});
            if let Some(u) = v.get("updatedAt").filter(|u| u.is_string()) {
                c["updatedAt"] = u.clone();
            }
            copies.push(c);
        }
        Ok(json!({"copies": copies}))
    }

    /// `getProfiles` (§32.5): the views of the hidden profiles of
    /// `actors` the viewer may see, by DID. A legacy copy carries its
    /// `audience`; the one profile carries none, and its `audiences` only
    /// for its owner.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profiles(&self, viewer: &str, actors: &[String]) -> Result<HashMap<String, Value>, sqlx::Error> {
        let seen = self.seen_profiles(viewer, actors).await?;
        if seen.is_empty() {
            return Ok(HashMap::new());
        }
        let handles = self.handles(&seen.iter().map(|s| s.actor.clone()).collect::<Vec<_>>()).await?;
        let mut out = HashMap::new();
        for s in seen {
            let v = &s.value;
            let mut view = json!({
                "did": s.actor,
                "handle": handles.get(&s.actor).cloned().unwrap_or_else(|| "handle.invalid".to_string()),
                "createdAt": v.get("createdAt").cloned().unwrap_or(Value::Null),
                "indexedAt": ts(s.row.cid_at),
            });
            match &s.from {
                Origin::Copy(_) => {
                    if let Some((_, kind)) = audience(&s.held) {
                        view["audience"] = json!({"kind": kind, "space": s.held.space.to_string()});
                    }
                }
                Origin::One(p) if s.actor == viewer => view["audiences"] = audiences_view(p),
                Origin::One(_) => {}
            }
            if let Some(u) = v.get("updatedAt").filter(|u| u.is_string()) {
                view["updatedAt"] = u.clone();
            }
            for key in ["displayName", "description", "pronouns", "website"] {
                if let Some(x) = v.get(key).filter(|x| x.is_string()) {
                    view[key] = x.clone();
                }
            }
            for key in ["avatar", "banner"] {
                if let Some(cid) = blob_cid(v.get(key)) {
                    view[key] = json!(cid);
                }
            }
            // Umbrae v0.6.0: what holds is served, the rest left out.
            if let Some(sets) = pronoun_sets(v) {
                view["pronounSets"] = sets;
            }
            if let Some(mode) = v.get("pronounDisplayMode").and_then(Value::as_str) {
                view["pronounDisplayMode"] = json!(if mode == "firstOnly" { "firstOnly" } else { "all" });
            }
            let links: Vec<Value> = links(v)
                .into_iter()
                .map(|l| {
                    let mut x = json!({"url": l.url});
                    if let Some(t) = l.title {
                        x["title"] = json!(t);
                    }
                    if let Some((cid, _)) = l.icon {
                        x["icon"] = json!(cid);
                    }
                    x
                })
                .collect();
            if !links.is_empty() {
                view["links"] = Value::Array(links);
            }
            for key in ["avatarAlt", "bannerAlt"] {
                if let Some(alt) = bounded(v.get(key), 20_000, 2000) {
                    view[key] = json!(alt);
                }
            }
            // Umbrae v0.10.6: the pin, only to a viewer who may see that
            // post; the status, while it shows; self-labels as stored.
            if s.pinned
                && let Some(pin) = v.get("pinnedPost").filter(|p| p.is_object())
            {
                view["pinnedPost"] = pin.clone();
            }
            if let Some((sv, _)) = &s.status {
                view["status"] = sv.clone();
            }
            if let Some(labels) = v.get("labels").filter(|l| l.is_object()) {
                view["labels"] = labels.clone();
            }
            out.insert(s.actor, view);
        }
        Ok(out)
    }

    /// For `getProfileImage`: the id of the space to fetch from and the
    /// image's `mimeType`, when the viewer may see `actor`'s hidden profile
    /// and `cid` is its avatar, its banner or a link's icon: of the one
    /// profile (`Profile::blobs`, fetched through the profile space), else
    /// of any legacy copy the viewer may see.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn profile_image(&self, viewer: &str, actor: &str, cid: &str) -> Result<Option<(i64, Option<String>)>, sqlx::Error> {
        // A CID that doesn't parse names no blob of a profile.
        let parsed = umbrae_core::Cid::parse(cid).ok();
        for s in self.seen(viewer, &[actor.to_string()], true, parsed.as_ref()).await? {
            let admitted = match &s.from {
                Origin::One(p) => {
                    if let Some(b) = p.blobs().find(|b| b.cid.to_string() == cid) {
                        return Ok(Some((s.held.id, Some(b.mime_type.clone()))));
                    }
                    // Umbrae v0.10.6: the status thumb, while it shows.
                    if let Some(b) = s.status.as_ref().and_then(|(_, st)| st.blobs().find(|b| b.cid.to_string() == cid)) {
                        return Ok(Some((s.held.id, Some(b.mime_type.clone()))));
                    }
                    continue;
                }
                Origin::Copy(a) => a,
            };
            if let Some((_, mime)) = links(&s.value).into_iter().filter_map(|l| l.icon).find(|(c, _)| c == cid) {
                return Ok(Some((s.held.id, Some(mime))));
            }
            if let Some(mime) = self.referenced_blob(admitted, "profile", cid).await? {
                return Ok(Some((s.held.id, mime)));
            }
        }
        Ok(None)
    }

    /// The subjects of the viewer's own hidden follows, from their live
    /// only-me space as `getFollows` reads it: distinct, a deleted account
    /// left out. Empty when the space isn't held, live or visible.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn hidden_follow_subjects(&self, viewer: &str) -> Result<Vec<String>, sqlx::Error> {
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(Vec::new()) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else {
            return Ok(Vec::new());
        };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(Vec::new());
        }
        sqlx::query_scalar(
            "SELECT DISTINCT r.reply_parent FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' AND r.reply_parent IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM private_space_gone sg WHERE sg.did = r.reply_parent)",
        )
        .bind(own.id)
        .bind(viewer)
        .bind(FOLLOW)
        .fetch_all(&self.pool)
        .await
    }

    /// Scope growth from an owner's hidden follows (hidden-following-feed
    /// design §3), after an apply of their only-me space: under a policy
    /// that grows on follows, a member's hidden follow subjects not in
    /// scope join it as a public follow's would, within what the member's
    /// follow cap leaves, and each is a hold. Scope holds the subject only.
    /// Nothing without the public views' state (tests).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn grow_hidden_follows(&self, owner: &str, space_id: i64) -> Result<usize, sqlx::Error> {
        let Some(hydrator) = self.hydrator.get() else { return Ok(0) };
        let scope = hydrator.scope();
        if !crate::aggregations::policy::grows_on_follow(scope.policy()) {
            return Ok(0);
        }
        let subjects: Vec<String> = sqlx::query_scalar(
            "SELECT r.reply_parent FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' AND left(r.reply_parent, 4) = 'did:' \
             GROUP BY r.reply_parent ORDER BY min(r.rkey COLLATE \"C\")",
        )
        .bind(space_id)
        .bind(owner)
        .bind(FOLLOW)
        .fetch_all(&self.pool)
        .await?;
        if subjects.is_empty() {
            return Ok(0);
        }
        let sets = scope.read_guard().await;
        if !sets.is_member(owner) {
            return Ok(0);
        }
        let public = sets.member_follows.get(owner).copied().unwrap_or(0);
        let room = usize::try_from(scope.max_follow_scope_per_member().saturating_sub(public)).unwrap_or(0);
        let holds: Vec<String> = subjects.into_iter().take(room).collect();
        let plan = crate::aggregations::growth::GrowthPlan {
            subjects: holds.iter().filter(|s| !sets.in_scope(s)).map(|s| (s.clone(), crate::aggregations::REASON_FOLLOWED)).collect(),
            holds: holds.clone(),
        };
        scope.touch(&plan.holds);
        if plan.is_empty() {
            return Ok(0);
        }
        let mut tx = self.pool.begin().await?;
        let mut locks = plan.lock_dids();
        locks.sort_unstable();
        crate::db::locks::lock_dids_shared(&mut tx, &locks).await?;
        let added = crate::aggregations::growth::apply(&mut tx, &plan).await?;
        tx.commit().await?;
        drop(sets);
        crate::aggregations::growth::commit_in_memory(scope, &added, None).await;
        Ok(added.len())
    }

    /// `getFollows` (§32.6): the caller's own hidden follows, from
    /// their own only-me space while it is live, newest first by record
    /// key, the newest follow of each subject only; a follow of a deleted
    /// account is left out. The next page starts
    /// after the last key read; none on an empty answer.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn follows(&self, viewer: &str, limit: u32, cursor: Option<String>) -> Result<Page<String>, sqlx::Error> {
        let mut page = Page::default();
        let Ok(only_me) = umbrae::space::only_me_space(viewer) else { return Ok(page) };
        let only_me = only_me.to_string();
        let Some(own) = self.held_space(&only_me).filter(|h| h.kind == Kind::OnlyMe && h.live(self.cfg.serve_stale_mins, Utc::now())) else {
            return Ok(page);
        };
        let vis = self.visible(viewer, Some(&only_me), Some(viewer)).await?;
        if !vis.allows(own.id, viewer) {
            return Ok(page);
        }
        let limit = limit.clamp(1, MAX_LIMIT);
        let rows: Vec<(String, String, Option<String>, Vec<u8>)> = sqlx::query_as(&format!(
            "SELECT r.rkey, r.uri, r.reply_parent, r.value FROM private_space_records r \
             WHERE r.space_id = $1 AND r.repo = $2 AND r.collection = $3 AND r.checked = 'follow' \
               AND ($4::text IS NULL OR r.rkey COLLATE \"C\" < $4 COLLATE \"C\") \
               AND NOT EXISTS (SELECT 1 FROM private_space_gone sg WHERE sg.did = r.reply_parent) AND {} \
             ORDER BY r.rkey COLLATE \"C\" DESC LIMIT $5",
            super::serve::newest_for_subject("r")
        ))
        .bind(own.id)
        .bind(viewer)
        .bind(FOLLOW)
        .bind(cursor.as_deref())
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        let full = rows.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        page.next = if full { rows.last().map(|r| r.0.clone()) } else { None };
        for (_, uri, subject, value) in rows {
            let Some(subject) = subject else { continue };
            let created = super::json::block_to_json(&value).and_then(|v| v.get("createdAt").cloned()).unwrap_or(Value::Null);
            page.items.push(json!({"uri": uri, "subject": subject, "createdAt": created}));
        }
        if page.items.is_empty() {
            page.next = None;
        }
        Ok(page)
    }
}
