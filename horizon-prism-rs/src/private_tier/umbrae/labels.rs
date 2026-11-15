//! Umbrae labelers' labels (design §12): derivation with the group's keys,
//! audiences, and who sees which label.
//!
//! - Keys: the policies record's `labelKey` and retired keys
//!   (`LabelKeys::from_policies`), else the DID document's
//!   `#atproto_label`. Every held label is re-verified at every apply, so
//!   a key change takes effect at once.
//! - An account subject is normalized to the bare DID before
//!   `current_labels`, so an `at://did` application and a bare-DID
//!   negation meet. A deleted account's subjects are left out.
//! - Shown only to a ready member on a direct call, only from a configured
//!   labeler whose group passes its policy and synced within
//!   `serve_stale_mins`, never expired, and only when `can_view_label`
//!   holds with the labeler's own `Audiences`. `labels_only` labelers'
//!   `!` values are dropped; `!takedown` and `!suspend` are never shown.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::PgConnection;
use umbrae::labeler::{Audiences, LabelKeys, can_view_label, current_labels, verify_label_with};
use umbrae_core::drisl::{self, Value as D};
use umbrae_core::uri::SpaceRef;
use umbrae_lexicons::{Label, LabelSubject, LabelerRecord, label_subject, validate_labeler_record};

use super::context::Ctx;
use super::{Held, Kind, Umbrae};
use crate::config::UmbraeLabelerKind;

/// The DID a label is about: its account, or its hidden post's author.
/// `None` for a public record's label.
pub(crate) fn subject_of(uri: &str) -> Option<String> {
    match label_subject(uri)? {
        LabelSubject::Account(did) => Some(did),
        LabelSubject::HiddenPost(u) => Some(u.author().to_string()),
        LabelSubject::Record(_) => None,
    }
}

/// A labeler group's authority records, validated.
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
            let D::Map(m) = drisl::decode(&value).ok()? else { return None };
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

/// The labels in effect from `records`, verified with `keys`: `(rkey,
/// label)`, account subjects as bare DIDs, `gone` DIDs' subjects left out.
pub(crate) fn in_effect(records: &[(String, LabelerRecord)], keys: &LabelKeys, gone: &HashSet<String>, now_ms: i64) -> Vec<(String, Label)> {
    let mut verified: Vec<(String, Label)> = Vec::new();
    for (rkey, r) in records {
        let LabelerRecord::Label(l) = r else { continue };
        if !verify_label_with(l, keys) {
            continue;
        }
        let mut copy = (**l).clone();
        if let Some(LabelSubject::Account(did)) = label_subject(&copy.uri) {
            copy.uri = did;
        }
        if subject_of(&copy.uri).is_some_and(|d| gone.contains(&d)) {
            continue;
        }
        verified.push((rkey.clone(), copy));
    }
    let current = current_labels(verified.iter().map(|(k, l)| (k.as_str(), l)), now_ms);
    current
        .into_iter()
        .filter_map(|l| verified.iter().find(|(_, v)| std::ptr::eq(v, l)).map(|(k, v)| (k.clone(), v.clone())))
        .collect()
}

fn datetime(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
}

impl Umbrae {
    /// The key set of labeler group `space`: its policies, else its DID
    /// document's `#atproto_label`.
    async fn label_keys(&self, space: &SpaceRef, records: &[(String, LabelerRecord)]) -> LabelKeys {
        let from_policies = records.iter().find_map(|(_, r)| if let LabelerRecord::Policies(p) = r { Some(LabelKeys::from_policies(p)) } else { None });
        if let Some(k) = from_policies.filter(|k| !k.is_empty()) {
            return k;
        }
        match umbrae_sync::Directory::resolve(&self.dir, space.authority(), false).await {
            Ok(id) => id.label_key.and_then(|k| umbrae_core::didkey::parse_any(&k).ok()).map(LabelKeys::single).unwrap_or_default(),
            Err(_) => LabelKeys::default(),
        }
    }

    /// Re-derive a labeler group's labels and audiences, inside the apply.
    pub(crate) async fn derive_labels(&self, tx: &mut PgConnection, id: i64, space: &SpaceRef) -> Result<(), sqlx::Error> {
        let records = labeler_records(tx, id, space).await?;
        let keys = self.label_keys(space, &records).await;
        let subjects: Vec<String> = records.iter().filter_map(|(_, r)| if let LabelerRecord::Label(l) = r { subject_of(&l.uri) } else { None }).collect();
        let gone: HashSet<String> = sqlx::query_scalar("SELECT did FROM private_space_gone WHERE did = ANY($1)").bind(&subjects).fetch_all(&mut *tx).await?.into_iter().collect();
        let labels = in_effect(&records, &keys, &gone, Utc::now().timestamp_millis());
        sqlx::query("DELETE FROM private_space_labels WHERE space_id = $1").bind(id).execute(&mut *tx).await?;
        for (rkey, l) in &labels {
            let Some(cts) = datetime(&l.cts) else { continue };
            sqlx::query("INSERT INTO private_space_labels (space_id, rkey, uri, cid, val, cts, exp, audience, verified) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, true)")
                .bind(id)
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
        let audiences = audiences_of(space.authority(), &records);
        let did = space.authority().to_string();
        let audiences = Arc::new(audiences);
        self.audiences.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.insert(did.clone(), Arc::clone(&audiences));
            m
        });
        Ok(())
    }

    /// Load every labeler group's audiences at the start.
    pub(crate) async fn load_audiences(&self) -> Result<(), sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        let mut map = HashMap::new();
        for h in self.all_held().values().filter(|h| h.kind == Kind::Labeler) {
            let records = labeler_records(&mut conn, h.id, &h.space).await?;
            map.insert(h.space.authority().to_string(), Arc::new(audiences_of(h.space.authority(), &records)));
        }
        self.audiences.store(Arc::new(map));
        Ok(())
    }

    /// The configured kind of labeler `did`, when it is configured.
    pub(crate) fn labeler_kind(&self, did: &str) -> Option<UmbraeLabelerKind> {
        self.cfg.labelers.iter().find(|l| l.did == did).map(|l| l.kind)
    }

    /// A labeler group that may show its labels now: configured, its
    /// policy passing, synced within `serve_stale_mins`.
    pub(crate) fn live_labeler(&self, held: &Held, now: DateTime<Utc>) -> Option<UmbraeLabelerKind> {
        (held.kind == Kind::Labeler && held.policy_ok && held.live(self.cfg.serve_stale_mins, now)).then_some(())?;
        self.labeler_kind(held.space.authority())
    }

    /// The Umbrae labels on `subjects` that `viewer` (a ready member, on a
    /// direct call) may see, by subject.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labels_for(&self, viewer: &str, subjects: &[String]) -> Result<HashMap<String, Vec<Value>>, sqlx::Error> {
        if subjects.is_empty() || self.cfg.labelers.is_empty() {
            return Ok(HashMap::new());
        }
        type Row = (i64, String, Option<String>, String, DateTime<Utc>, Option<DateTime<Utc>>, Option<String>);
        let rows: Vec<Row> = sqlx::query_as("SELECT space_id, uri, cid, val, cts, exp, audience FROM private_space_labels WHERE verified AND uri = ANY($1)")
            .bind(subjects)
            .fetch_all(&self.pool)
            .await?;
        // The hidden posts among the subjects need their spaces' context.
        let mut hidden_spaces: BTreeMap<String, Arc<Held>> = BTreeMap::new();
        let mut dids: Vec<String> = Vec::new();
        for (_, uri, ..) in &rows {
            if let Some(u) = super::duty::hidden_post(uri) {
                dids.push(u.author().to_string());
                dids.push(u.space().authority().to_string());
                if let Some(h) = self.all_held().values().find(|h| h.space == *u.space()) {
                    hidden_spaces.insert(u.space().to_string(), Arc::clone(h));
                }
            }
        }
        let ctx = if dids.is_empty() { Ctx::default() } else { Ctx::load(&self.pool, Some(viewer), &dids, false).await? };
        let now = Utc::now();
        let audiences = self.audiences.load();
        let mut out: HashMap<String, Vec<Value>> = HashMap::new();
        for (space_id, uri, cid, val, cts, exp, audience) in rows {
            let Some(held) = self.held(space_id) else { continue };
            let Some(kind) = self.live_labeler(&held, now) else { continue };
            if exp.is_some_and(|e| e <= now) || val == "!takedown" || val == "!suspend" || (kind == UmbraeLabelerKind::LabelsOnly && val.starts_with('!')) {
                continue;
            }
            let src = held.space.authority().to_string();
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
            let post_space = super::duty::hidden_post(&uri).and_then(|u| hidden_spaces.get(&u.space().to_string()).map(|h| &h.state));
            if !can_view_label(Some(viewer), &label, post_space, aud, &ctx) {
                continue;
            }
            let mut v = json!({"src": src, "uri": uri, "val": val, "cts": label.cts});
            if let Some(c) = cid {
                v["cid"] = json!(c);
            }
            if let Some(e) = &label.exp {
                v["exp"] = json!(e);
            }
            out.entry(uri).or_default().push(v);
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

    /// `getLabelers` for a ready member: each configured, live labeler
    /// whose policy passes, with its profile, policies (no keys) and
    /// reasons; images as Prism URLs by the group's local id.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labelers_view(&self) -> Result<Value, sqlx::Error> {
        let now = Utc::now();
        let mut out = Vec::new();
        let mut conn = self.pool.acquire().await?;
        for l in &self.cfg.labelers {
            let Ok(space) = umbrae::labeler::labeler_space(&l.did) else { continue };
            let Some(held) = self.all_held().values().find(|h| h.space == space).cloned() else { continue };
            if self.live_labeler(&held, now).is_none() {
                continue;
            }
            let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(
                "SELECT checked, value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked IN ('labeler_profile', 'labeler_policies', 'labeler_reasons')",
            )
            .bind(held.id)
            .bind(&l.did)
            .fetch_all(&mut *conn)
            .await?;
            let mut v = json!({"did": l.did, "kind": l.kind.as_str()});
            for (checked, value) in rows {
                let Some(mut j) = super::json::block_to_json(&value) else { continue };
                match checked.as_str() {
                    "labeler_profile" => {
                        for field in ["avatar", "banner"] {
                            if let Some(cid) = j.pointer(&format!("/{field}/ref/$link")).and_then(Value::as_str).map(str::to_string) {
                                j[field] = json!(format!("/xrpc/app.nearhorizon.umbrae.getLabelerImage?labeler={}&cid={cid}", held.id));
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

    /// For `getLabelerImage`: the labeler group's authority, when `cid` is
    /// its profile's avatar or banner and the group is live.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub(crate) async fn labeler_image(&self, id: i64, cid: &str) -> Result<Option<(String, Option<String>)>, sqlx::Error> {
        let Some(held) = self.held(id) else { return Ok(None) };
        if self.live_labeler(&held, Utc::now()).is_none() {
            return Ok(None);
        }
        let value: Option<Vec<u8>> = sqlx::query_scalar("SELECT value FROM private_space_records WHERE space_id = $1 AND repo = $2 AND checked = 'labeler_profile'")
            .bind(id)
            .bind(held.space.authority())
            .fetch_optional(&self.pool)
            .await?;
        let Some(v) = value.and_then(|b| drisl::decode(&b).ok()) else { return Ok(None) };
        Ok(super::json::blob_refs(&v).into_iter().find(|(c, _)| c == cid).map(|(_, m)| (held.space.authority().to_string(), m)))
    }
}

#[cfg(test)]
mod tests {
    use umbrae_core::tokens::Signer;
    use umbrae_lexicons::{LabelerPolicies, RetiredKey};

    use super::*;

    const LABELER: &str = "did:web:labels.example";

    fn label(uri: &str, val: &str, cts: &str) -> Label {
        Label { ver: Some(1), src: LABELER.into(), uri: uri.into(), cid: None, val: val.into(), neg: false, cts: cts.into(), exp: None, sig: None, audience: None }
    }

    fn signed(mut l: Label, by: &Signer) -> Label {
        l.sig = Some(umbrae::labeler::sign_label(&l, by));
        l
    }

    fn policies(current: &Signer, retired: Option<(&Signer, &str)>) -> LabelerPolicies {
        LabelerPolicies {
            label_values: vec![],
            policies: BTreeMap::new(),
            reason_types: None,
            subject_types: None,
            subject_collections: None,
            label_key: Some(current.did_key()),
            previous_label_keys: retired.map(|(k, at)| vec![RetiredKey { key: k.did_key(), retired_at: at.into() }]).unwrap_or_default(),
            created_at: "2026-11-13T00:00:00Z".into(),
        }
    }

    fn key() -> Signer {
        Signer::K256(k256::ecdsa::SigningKey::random(&mut p256::elliptic_curve::rand_core::OsRng))
    }

    /// T-7: key windows (current; previous before and after its
    /// retirement); a key change drops what no longer verifies; negation
    /// and expiry; an `at://did` application meets a bare-DID negation
    /// (T-31); a deleted account's subjects are left out.
    #[test]
    fn t7_keys_negation_and_normalizing() {
        let (now_key, old_key) = (key(), key());
        let keys = LabelKeys::from_policies(&policies(&now_key, Some((&old_key, "2026-11-13T10:30:00Z"))));
        let post = "at://did:plc:carolcccccccccccccccccccc/app.bsky.feed.post/3mbaaaaaaaaa5";
        let recs: Vec<(String, LabelerRecord)> = [
            ("3mbaaaaaaacc2", signed(label(post, "spam", "2026-11-13T10:00:00Z"), &old_key)),
            ("3mbaaaaaaacc3", signed(label(post, "rude", "2026-11-13T11:00:00Z"), &old_key)),
            ("3mbaaaaaaacc4", signed(label(post, "nudity", "2026-11-13T11:00:00Z"), &now_key)),
            ("3mbaaaaaaacc5", signed(label("at://did:plc:dave", "porn", "2026-11-13T11:00:00Z"), &now_key)),
            ("3mbaaaaaaacc6", signed(Label { neg: true, ..label("did:plc:dave", "porn", "2026-11-13T12:00:00Z") }, &now_key)),
            ("3mbaaaaaaacc7", signed(Label { exp: Some("2026-11-13T12:00:00Z".into()), ..label(post, "graphic-media", "2026-11-13T11:00:00Z") }, &now_key)),
            ("3mbaaaaaaacc8", signed(label("did:plc:gone", "rude", "2026-11-13T11:00:00Z"), &now_key)),
        ]
        .into_iter()
        .map(|(k, l)| (k.to_string(), LabelerRecord::Label(Box::new(l))))
        .collect();
        let gone = HashSet::from(["did:plc:gone".to_string()]);
        let now_ms = 1_794_650_400_000; // 2026-11-14T10:00:00Z
        let vals = |labels: Vec<(String, Label)>| -> Vec<String> { labels.into_iter().map(|(_, l)| l.val).collect() };
        assert_eq!(vals(in_effect(&recs, &keys, &gone, now_ms)), ["nudity", "spam"], "old key before retiredAt; negation; expiry; gone");
        // A compromise: the old key dropped; only the current key's stand.
        let rotated = LabelKeys::from_policies(&policies(&now_key, None));
        assert_eq!(vals(in_effect(&recs, &rotated, &gone, now_ms)), ["nudity"]);
        // Another key altogether: nothing verifies, nothing applies.
        assert!(in_effect(&recs, &LabelKeys::from_policies(&policies(&key(), None)), &gone, now_ms).is_empty());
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
