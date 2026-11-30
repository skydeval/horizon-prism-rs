//! Umbrae labelers' labels (design §12, §26.4): derivation,
//! audiences, and who sees which label.
//!
//! - No keys and no signatures: cairn's authenticated channel is the
//!   authentication. Every valid `tools.umbrae.label` of a labeler is an
//!   input to `current_labels`.
//! - An account subject is normalized to the bare DID before
//!   `current_labels`, so an `at://did` application and a bare-DID
//!   negation meet. A deleted account's subjects are left out.
//! - Shown only to a ready member on a direct call, only from a held
//!   labeler (active or retired) while the set-wide pull is live, never
//!   expired, and only when `can_view_label` holds with the labeler's own
//!   `Audiences` (`can_view_repost_label` for a hidden repost's, with the
//!   post it reposts from its held row: none held, none shown). `labels_only` labelers' `!` values are dropped;
//!   `!takedown` and `!suspend` are never shown.
//! - A community labeler's labels, profile and images show only to the
//!   members of the communities kept here that name it as their labeler
//!   (`sees_labeler`), never to other members.
//! - A labeler's id is never resolved: labels whose `src` is one are built
//!   here and never pass through the public labels' hydration.
//! - Umbrae v0.9.0: in-space labels on hidden posts and reposts
//!   (`space_labels`) join them, from a label writer the viewer or Prism
//!   trusts, merged with the direct ones (`merge_label_homes`); a community
//!   labeler's account is that labeler, named by its Umbrae id.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae::labeler::{Audiences, can_view_label, can_view_repost_label, can_view_space_label, can_view_space_repost_label, current_labels, merge_label_homes};
use umbrae_core::drisl;
use umbrae_core::uri::{SpaceRecordUri, SpaceRef};
use umbrae_lexicons::{Label, LabelSubject, LabelerRecord, label_subject, validate_labeler_record};

use super::context::Ctx;
use super::labelers::{Labeler, LabelerKind, Labelers};
use super::{Held, Kind, Umbrae};

/// The DID a label is about: its account, or its hidden post's author or
/// hidden repost's reposter. `None` for a public record's label.
pub(crate) fn subject_of(uri: &str) -> Option<String> {
    match label_subject(uri)? {
        LabelSubject::Account(did) => Some(did),
        LabelSubject::HiddenPost(u) | LabelSubject::HiddenRepost(u) => Some(u.author().to_string()),
        LabelSubject::Record(_) => None,
        // A subject kind added later is dropped (§29.1).
        _ => None,
    }
}

/// A labeler's records, validated.
pub(crate) async fn labeler_records(conn: &mut PgConnection, space_id: i64, space: &SpaceRef) -> Result<Vec<(String, LabelerRecord)>, sqlx::Error> {
    let rows: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT collection, rkey, value FROM private_space_records WHERE space_id = $1 AND repo = $2 \
         AND checked IN ('label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience')",
    )
    .bind(space_id)
    .bind(space.authority())
    .fetch_all(conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(collection, rkey, value)| {
            let m = super::space_uri::decode_readable(&value)?;
            let uri = space.record(space.authority(), &collection, &rkey).ok()?;
            validate_labeler_record(&uri, &m).ok()?.map(|r| (rkey, r))
        })
        .collect())
}

/// One labeler's audiences from its records.
pub(crate) fn audiences_of(labeler: &str, records: &[(String, LabelerRecord)]) -> Audiences {
    let list: Vec<&umbrae_lexicons::LabelerAudience> = records.iter().filter_map(|(_, r)| if let LabelerRecord::Audience(a) = r { Some(a) } else { None }).collect();
    Audiences::from_records(labeler, list)
}

/// The labels in effect from `records`: `(rkey, label)`, account subjects
/// as bare DIDs, `gone` DIDs' subjects left out.
pub(crate) fn in_effect(records: &[(String, LabelerRecord)], gone: &HashSet<String>, now_ms: i64) -> Vec<(String, Label)> {
    let mut inputs: Vec<(String, Label)> = Vec::new();
    for (rkey, r) in records {
        let LabelerRecord::Label(l) = r else { continue };
        let mut copy = (**l).clone();
        if let Some(LabelSubject::Account(did)) = label_subject(&copy.uri) {
            copy.uri = did;
        }
        if subject_of(&copy.uri).is_some_and(|d| gone.contains(&d)) {
            continue;
        }
        inputs.push((rkey.clone(), copy));
    }
    let current = current_labels(inputs.iter().map(|(k, l)| (k.as_str(), l)), now_ms);
    current
        .into_iter()
        .filter_map(|l| inputs.iter().find(|(_, v)| std::ptr::eq(v, l)).map(|(k, v)| (k.clone(), v.clone())))
        .collect()
}

fn datetime(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
}

/// A value never shown as a label: `!takedown` and `!suspend` (a takedown
/// hides its subject instead); another `!` value unless from a held
/// moderation labeler (`kind`).
pub(crate) fn hidden_value(val: &str, kind: Option<LabelerKind>) -> bool {
    val == "!takedown" || val == "!suspend" || (val.starts_with('!') && kind != Some(LabelerKind::Moderation))
}

impl Umbrae {
    /// Re-derive a labeler's labels and audiences.
    pub(crate) async fn derive_labels(&self, tx: &mut PgConnection, lab: &Labeler) -> Result<(), sqlx::Error> {
        let records = labeler_records(tx, lab.local, &lab.space).await?;
        let subjects: Vec<String> = records.iter().filter_map(|(_, r)| if let LabelerRecord::Label(l) = r { subject_of(&l.uri) } else { None }).collect();
        let gone: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&subjects).fetch_all(&mut *tx).await?.into_iter().collect();
        let labels = in_effect(&records, &gone, Utc::now().timestamp_millis());
        sqlx::query("DELETE FROM private_space_labels WHERE space_id = $1").bind(lab.local).execute(&mut *tx).await?;
        for (rkey, l) in &labels {
            let Some(cts) = datetime(&l.cts) else { continue };
            sqlx::query("INSERT INTO private_space_labels (space_id, rkey, uri, cid, val, cts, exp, audience, verified) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, true)")
                .bind(lab.local)
                .bind(rkey)
                .bind(&l.uri)
                .bind(l.cid.map(|c| c.to_string()))
                .bind(&l.val)
                .bind(cts)
                .bind(l.exp.as_deref().and_then(datetime))
                .bind(&l.audience)
                .execute(&mut *tx)
                .await?;
        }
        metrics::gauge!(super::metric::LABELS, "state" => "in_effect").set(f64::from(u32::try_from(labels.len()).unwrap_or(u32::MAX)));
        let audiences = Arc::new(audiences_of(&lab.id, &records));
        let id = lab.id.clone();
        self.audiences.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.insert(id.clone(), Arc::clone(&audiences));
            m
        });
        Ok(())
    }

    /// Load every held labeler's audiences.
    pub(crate) async fn load_audiences(&self, l: &Labelers) -> Result<(), sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        let mut map = HashMap::new();
        for lab in l.all().values() {
            let records = labeler_records(&mut conn, lab.local, &lab.space).await?;
            map.insert(lab.id.clone(), Arc::new(audiences_of(&lab.id, &records)));
        }
        self.audiences.store(Arc::new(map));
        Ok(())
    }

    /// A held labeler whose labels may show now: the set-wide pull live.
    pub(crate) fn serving_labeler(&self, local: i64, now: DateTime<Utc>) -> Option<Arc<Labeler>> {
        let l = self.labelers()?;
        l.live(self.cfg.serve_stale_mins, now).then(|| l.get(local))?
    }

    /// Whether `viewer` (a ready member) may see labeler `lab` at all: any
    /// ready member for a Horizon labeler; for a community labeler, only a
    /// member of a community kept here whose labeler setting names it,
    /// while communities are served. Its labels then still pass
    /// `can_view_label` or `can_view_repost_label`.
    pub(crate) fn sees_labeler(&self, viewer: &str, lab: &Labeler) -> bool {
        !lab.community || self.community_labeler_member(&lab.id, viewer)
    }

    /// Whether `did` is a member, in any role, of a community kept here
    /// whose labeler setting names `labeler`, while communities are served.
    /// `checkCommunityMembership` answers this.
    pub(crate) fn community_labeler_member(&self, labeler: &str, did: &str) -> bool {
        self.kind_served(Kind::Community) && self.kept().by_labeler.get(labeler).is_some_and(|cs| cs.iter().any(|c| c.members.contains_key(did)))
    }

    /// The Umbrae labels on `subjects` that `viewer` (a ready member, on a
    /// direct call) may see, by subject: the labelers' direct labels and,
    /// on hidden posts and reposts, the in-space ones (Umbrae v0.9.0), as
    /// one list (`merge_label_homes`).
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labels_for(&self, viewer: &str, subjects: &[String]) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
        let now = Utc::now();
        if subjects.is_empty() {
            return Ok(HashMap::new());
        }
        let direct_on = self.labelers().is_some_and(|l| !l.all().is_empty() && l.live(self.cfg.serve_stale_mins, now));
        type Row = (i64, String, Option<String>, String, DateTime<Utc>, Option<DateTime<Utc>>, Option<String>);
        let rows: Vec<Row> = if direct_on {
            sqlx::query_as("SELECT space_id, uri, cid, val, cts, exp, audience FROM private_space_labels WHERE verified AND uri = ANY($1)").bind(subjects).fetch_all(&self.pool).await?
        } else {
            Vec::new()
        };
        let in_space = self.kept_space_labels(subjects).await?;
        if rows.is_empty() && in_space.is_empty() {
            return Ok(HashMap::new());
        }
        // A hidden repost's label needs the post it reposts: its held,
        // not withheld, row's subject (a withheld row's is nulled).
        let reposts: Vec<String> =
            rows.iter().map(|r| &r.1).chain(in_space.iter().map(|k| &k.uri)).filter(|u| super::duty::hidden_record(u).is_some_and(|(_, c)| c == "repost")).cloned().collect();
        let mut reposted: HashMap<String, SpaceRecordUri> = HashMap::new();
        if !reposts.is_empty() {
            let held: Vec<(String, Option<String>)> = sqlx::query_as("SELECT uri, reply_parent FROM private_space_records WHERE uri = ANY($1) AND checked = 'repost'")
                .bind(&reposts)
                .fetch_all(&self.pool)
                .await?;
            for (uri, subject) in held {
                if let Some(subject) = subject.as_deref().and_then(super::duty::hidden_post) {
                    reposted.insert(uri, subject);
                }
            }
        }
        // The hidden posts and reposts among the subjects need their
        // spaces' context.
        let mut hidden_spaces: BTreeMap<String, Arc<Held>> = BTreeMap::new();
        let mut dids: Vec<String> = Vec::new();
        for uri in rows.iter().map(|r| &r.1).chain(in_space.iter().map(|k| &k.uri)) {
            if let Some((u, _)) = super::duty::hidden_record(uri) {
                dids.push(u.author().to_string());
                dids.push(u.space().authority().to_string());
                if let Some(subject) = reposted.get(uri) {
                    dids.push(subject.author().to_string());
                }
                if let Some(h) = self.held_space(&u.space().to_string()) {
                    hidden_spaces.insert(u.space().to_string(), h);
                }
            }
        }
        dids.sort();
        dids.dedup();
        let ctx = if dids.is_empty() { Ctx::default() } else { Ctx::load(&self.pool, Some(viewer), &dids, false).await? };
        let audiences = self.audiences.load();
        let mut direct: Vec<Label> = Vec::new();
        for (space_id, uri, cid, val, cts, exp, audience) in rows {
            let Some(lab) = self.serving_labeler(space_id, now).filter(|lab| self.sees_labeler(viewer, lab)) else { continue };
            if exp.is_some_and(|e| e <= now) || hidden_value(&val, Some(lab.kind)) {
                continue;
            }
            let src = lab.id.clone();
            let Some(aud) = audiences.get(&src) else { continue };
            let label = Label {
                ver: Some(1),
                src: src.clone(),
                uri: uri.clone(),
                cid: cid.as_deref().and_then(|c| umbrae_core::Cid::parse(c).ok()),
                val: val.clone(),
                neg: false,
                cts: crate::hydration::ts(cts),
                exp: exp.map(crate::hydration::ts),
                sig: None,
                audience,
            };
            let hidden = super::duty::hidden_record(&uri);
            let seen_space = hidden.as_ref().and_then(|(u, _)| hidden_spaces.get(&u.space().to_string()).map(|h| self.seen_state(viewer, h)));
            let space = seen_space.as_deref();
            let seen = match hidden {
                // Umbrae v0.4.3: `can_view_label` never shows a repost's
                // label; it needs the reposted post as well.
                // Umbrae v0.8.0: with the subject's own state, another
                // member's space in a community.
                Some((_, "repost")) => reposted.get(&uri).is_some_and(|subject| {
                    let subject_held = self.held_space(&subject.space().to_string());
                    let subject_space = subject_held.as_ref().map(|h| self.seen_state(viewer, h));
                    can_view_repost_label(Some(viewer), &label, subject, space, subject_space.as_deref(), aud, &ctx)
                }),
                _ => can_view_label(Some(viewer), &label, space, aud, &ctx),
            };
            if seen {
                direct.push(label);
            }
        }
        // The in-space labels the viewer may see: from a label writer there
        // whom the viewer or Prism trusts, on a post (or a repost and its
        // post) the viewer may see.
        let mut moved: Vec<(SpaceRecordUri, umbrae_lexicons::SpaceLabel)> = Vec::new();
        for k in &in_space {
            let Some(held) = self.held(k.space_id).filter(|h| self.kind_served(h.kind)) else { continue };
            let lab = self.labeler_of_account(&k.writer);
            if k.exp.is_some_and(|e| e <= now) || hidden_value(&k.val, lab.as_ref().map(|l| l.kind)) {
                continue;
            }
            // A community labeler's account counts as that labeler, which
            // the viewer must see at all.
            if lab.as_ref().is_some_and(|l| !self.sees_labeler(viewer, l)) {
                continue;
            }
            let (Some(label), Some(record)) = (k.label(), k.record_uri(&held)) else { continue };
            // A private space (as an everyone space, Prism's labelers
            // only): a label writer Prism trusts, on a record of the space
            // the viewer may see by the owner's rules.
            if held.kind == Kind::Private {
                let subject = label.record().filter(|s| s.space() == &held.space).cloned();
                let seen = match subject {
                    Some(s) if self.private_on() && umbrae::access::is_label_writer(&k.writer, &held.state) && self.private_trusted().contains(&k.writer) => {
                        self.sees_private(held.space.authority(), s.author(), viewer).await?
                    }
                    _ => false,
                };
                if seen {
                    moved.push((record, label));
                }
                continue;
            }
            let trusted = self.trusted(&held);
            let state = self.seen_state(viewer, &held);
            let seen = match label.record().map(SpaceRecordUri::collection) {
                Some(umbrae_lexicons::REPOST) => reposted.get(&k.uri).is_some_and(|subject| {
                    let Some(subject_held) = self.held_space(&subject.space().to_string()) else { return false };
                    let subject_state = self.seen_state(viewer, &subject_held);
                    can_view_space_repost_label(Some(viewer), &label, &k.writer, subject, &state, &subject_state, &trusted, &ctx)
                }),
                _ => can_view_space_label(Some(viewer), &label, &k.writer, &state, &trusted, &ctx),
            };
            if seen {
                moved.push((record, label));
            }
        }
        // One labeler, two homes: a community labeler's direct labels are
        // merged under its account, then named by its Umbrae id again.
        let alias = super::space_labels::aliases(&self.labelers().map(|l| l.all().values().cloned().collect::<Vec<_>>()).unwrap_or_default());
        let back: HashMap<&String, &String> = alias.iter().map(|(w, id)| (id, w)).collect();
        for l in &mut direct {
            if let Some(w) = back.get(&l.src) {
                l.src = (*w).clone();
            }
        }
        let merged = merge_label_homes(direct.iter(), moved.iter().map(|(u, l)| (u, l)));
        let mut out: HashMap<String, Vec<Value>> = HashMap::new();
        for l in merged {
            let src = alias.get(&l.src).cloned().unwrap_or_else(|| l.src.clone());
            let mut v = json!({"src": src, "uri": l.uri, "val": l.val, "cts": l.cts});
            if let Some(c) = l.cid {
                v["cid"] = json!(c.to_string());
            }
            if let Some(e) = &l.exp {
                v["exp"] = json!(e);
            }
            out.entry(l.uri.clone()).or_default().push(v);
        }
        Ok(out)
    }

    /// Whether `did` is a ready member: who may see Umbrae labelers.
    pub(crate) async fn ready_member(&self, did: &str) -> Result<bool, sqlx::Error> {
        let ready: Option<bool> = sqlx::query_scalar("SELECT ready_at IS NOT NULL FROM members WHERE did = $1").bind(did).fetch_optional(&self.pool).await?;
        Ok(ready == Some(true))
    }

    /// The labels on hidden posts a viewer may see: the twins' (shown to
    /// anyone who may see the post), and, for a ready member, the Umbrae
    /// labelers'.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn hidden_post_labels(&self, viewer: Option<&str>, uris: &[String], _ctx: &Ctx) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
        let mut out = self.twin_labels(uris).await?;
        if let Some(v) = viewer
            && self.ready_member(v).await?
        {
            for (k, labels) in self.labels_for(v, uris).await? {
                out.entry(k).or_default().extend(labels);
            }
        }
        Ok(out)
    }

    /// `getLabelers` for a ready member: each held labeler (active or
    /// retired) `viewer` may see ([`Self::sees_labeler`]) while the pull is
    /// live, by its id as opaque text, with its kind, state, profile
    /// (images as bare CIDs), policies and reasons. A public twin carries
    /// `public: true`; no other entry carries the field.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labelers_view(&self, viewer: &str) -> Result<Value, sqlx::Error> {
        let now = Utc::now();
        let mut out = Vec::new();
        let Some(l) = self.labelers().filter(|l| l.live(self.cfg.serve_stale_mins, now)) else { return Ok(json!({"labelers": out})) };
        let mut conn = self.pool.acquire().await?;
        for lab in l.all().values().filter(|lab| self.sees_labeler(viewer, lab)) {
            let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
                "SELECT checked, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked IN ('labeler_profile', 'labeler_policies', 'labeler_reasons')",
            )
            .bind(lab.local)
            .bind(&lab.id)
            .fetch_all(&mut *conn)
            .await?;
            let mut v = json!({"did": lab.id, "kind": lab.kind.as_str(), "state": lab.state.as_str()});
            if lab.public {
                v["public"] = json!(true);
            }
            for (checked, value) in rows {
                let Some(mut j) = super::json::block_to_json(&value) else { continue };
                match checked.as_str() {
                    "labeler_profile" => {
                        for field in ["avatar", "banner"] {
                            if let Some(cid) = j.pointer(&format!("/{field}/ref/$link")).and_then(Value::as_str).map(str::to_string) {
                                j[field] = json!(cid);
                            }
                        }
                        v["profile"] = j;
                    }
                    "labeler_policies" => {
                        if let Some(o) = j.as_object_mut() {
                            o.remove("labelKey");
                            o.remove("previousLabelKeys");
                        }
                        v["policies"] = j;
                    }
                    _ => v["reasons"] = j,
                }
            }
            out.push(v);
        }
        Ok(json!({"labelers": out}))
    }

    /// For `getLabelerImage`: the held labeler of id `labeler` and the
    /// image's declared type, when `viewer` may see the labeler, `cid` is
    /// its profile's avatar or banner and the pull is live.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labeler_image(&self, viewer: &str, labeler: &str, cid: &str) -> Result<Option<(Arc<Labeler>, Option<String>)>, sqlx::Error> {
        let now = Utc::now();
        let Some(lab) = self.labelers().filter(|l| l.live(self.cfg.serve_stale_mins, now)).and_then(|l| l.by_id(labeler)).filter(|lab| self.sees_labeler(viewer, lab)) else {
            return Ok(None);
        };
        let value: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'labeler_profile'")
            .bind(lab.local)
            .bind(&lab.id)
            .fetch_optional(&self.pool)
            .await?;
        let Some(v) = value.and_then(|b| drisl::decode(&b).ok()) else { return Ok(None) };
        Ok(super::json::blob_refs(&v).into_iter().find(|(c, _)| c == cid).map(|(_, m)| (lab, m)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LABELER: &str = "did:web:cairn.example:labeler:aaa";

    fn label(uri: &str, val: &str, cts: &str) -> Label {
        Label { ver: Some(1), src: LABELER.into(), uri: uri.into(), cid: None, val: val.into(), neg: false, cts: cts.into(), exp: None, sig: None, audience: None }
    }

    /// In effect without keys: negation and expiry; an `at://did`
    /// application meets a bare-DID negation (T-31); a deleted account's
    /// subjects are left out.
    #[test]
    fn negation_expiry_and_normalizing() {
        let post = "at://did:plc:carolcccccccccccccccccccc/app.bsky.feed.post/3mbaaaaaaaaa5";
        let recs: Vec<(String, LabelerRecord)> = [
            ("3mbaaaaaaacc2", label(post, "spam", "2026-11-13T10:00:00Z")),
            ("3mbaaaaaaacc4", label(post, "nudity", "2026-11-13T11:00:00Z")),
            ("3mbaaaaaaacc5", label("at://did:plc:dave", "porn", "2026-11-13T11:00:00Z")),
            ("3mbaaaaaaacc6", Label { neg: true, ..label("did:plc:dave", "porn", "2026-11-13T12:00:00Z") }),
            ("3mbaaaaaaacc7", Label { exp: Some("2026-11-13T12:00:00Z".into()), ..label(post, "graphic-media", "2026-11-13T11:00:00Z") }),
            ("3mbaaaaaaacc8", label("did:plc:gone", "rude", "2026-11-13T11:00:00Z")),
        ]
        .into_iter()
        .map(|(k, l)| (k.to_string(), LabelerRecord::Label(Box::new(l))))
        .collect();
        let gone = HashSet::from(["did:plc:gone".to_string()]);
        let now_ms = 1_794_650_400_000; // 2026-11-14T10:00:00Z
        let mut vals: Vec<String> = in_effect(&recs, &gone, now_ms).into_iter().map(|(_, l)| l.val).collect();
        vals.sort();
        assert_eq!(vals, ["nudity", "spam"], "negation; expiry; gone");
    }

    /// T-31: an audience opens only its own labeler's labels; an unknown
    /// audience opens nothing.
    #[test]
    fn t31_audiences_per_labeler() {
        let a = umbrae_lexicons::LabelerAudience {
            id: "3mbaaaaaaace2".into(),
            name: None,
            members: std::collections::BTreeSet::from(["did:plc:mod".to_string()]),
            created_at: "2026-11-13T00:00:00Z".into(),
        };
        let recs = vec![("3mbaaaaaaace2".to_string(), LabelerRecord::Audience(a))];
        let mine = audiences_of(LABELER, &recs);
        let theirs = audiences_of("did:web:other.example", &recs);
        let restricted = Label { audience: Some("3mbaaaaaaace2".into()), ..label("did:plc:dave", "rude", "2026-11-13T11:00:00Z") };
        let ctx = Ctx::default();
        assert!(can_view_label(Some("did:plc:mod"), &restricted, None, &mine, &ctx));
        assert!(!can_view_label(Some("did:plc:other"), &restricted, None, &mine, &ctx), "not in the audience");
        assert!(!can_view_label(Some("did:plc:mod"), &restricted, None, &theirs, &ctx), "another labeler's audience of the same key");
        let unknown = Label { audience: Some("3mbaaaaaaace3".into()), ..restricted.clone() };
        assert!(!can_view_label(Some("did:plc:mod"), &unknown, None, &mine, &ctx), "an unknown audience hides it from all");
    }
}
