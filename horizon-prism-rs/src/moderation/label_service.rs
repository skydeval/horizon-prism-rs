//! The label service (`moderation.label_service`): the moderation service
//! Prism asks to apply and remove its labels and takedowns, instead of
//! applying them itself.
//!
//! - A request is `tools.ozone.moderation.emitEvent` on the service's own
//!   origin, with Prism's service token, `modTool` naming the admin who
//!   asked (`cli` for the CLI). Nothing is written here for it: the label
//!   arrives on the service's label stream and applies from there.
//! - `!takedown` is a takedown event and its removal a reversal; any other
//!   value a label event.
//! - Every answer is final: nothing is retried. An add the service refuses
//!   as outside its scope (`SubjectOutOfScope`) is applied by Prism itself.
//! - The check reads `tools.cairn.team.getMyPermissions`, which writes
//!   nothing: whether Prism's role there holds what the requests need.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;

use super::cairn::{Call, CallError, Calls, origin, xrpc_error};
use super::profiles::Profiles;
use super::records::RecordReader;
use super::subscriber::{LabelerDocs, kryphocron_subject};
use crate::kryphocron_glue::ServiceKey;

/// The request's method.
pub const EMIT_EVENT: &str = "tools.ozone.moderation.emitEvent";
/// The check's method.
pub const GET_MY_PERMISSIONS: &str = "tools.cairn.team.getMyPermissions";
/// The permissions the requests need.
pub const NEEDED: [&str; 3] = ["labels.apply", "labels.system", "takedowns"];
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
const SEND_CAP: usize = 256 * 1024;
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const CHECK_CAP: usize = 64 * 1024;
/// The longest part of a service's message shown.
const MESSAGE_MAX: usize = 300;
/// The `modTool` name.
pub const MOD_TOOL: &str = "horizon-prism";

/// `label_requests_total{event, outcome}`.
pub const METRIC_REQUESTS: &str = "label_requests_total";
/// `label_request_seconds`.
pub const METRIC_SECONDS: &str = "label_request_seconds";
/// `label_service_check{outcome}`: 1 for the current outcome.
pub const METRIC_CHECK: &str = "label_service_check";

/// What a request asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// `modEventLabel` creating the value.
    Label,
    /// `modEventLabel` negating the value.
    Negate,
    Takedown,
    Reverse,
}

impl Event {
    /// The metric's word.
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Label => "label",
            Self::Negate => "negate",
            Self::Takedown => "takedown",
            Self::Reverse => "reverse",
        }
    }

    /// The event's `$type` name.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Label | Self::Negate => "modEventLabel",
            Self::Takedown => "modEventTakedown",
            Self::Reverse => "modEventReverseTakedown",
        }
    }

    /// Whether it adds something.
    #[must_use]
    pub fn adds(self) -> bool {
        matches!(self, Self::Label | Self::Takedown)
    }

    /// The event for adding `val`.
    #[must_use]
    pub fn add(val: &str) -> Self {
        if val == "!takedown" { Self::Takedown } else { Self::Label }
    }

    /// The event for removing `val`.
    #[must_use]
    pub fn remove(val: &str) -> Self {
        if val == "!takedown" || val == "!suspend" { Self::Reverse } else { Self::Negate }
    }

    fn body(self, val: &str) -> Value {
        let t = format!("tools.ozone.moderation.defs#{}", self.name());
        match self {
            Self::Label => json!({"$type": t, "createLabelVals": [val], "negateLabelVals": []}),
            Self::Negate => json!({"$type": t, "createLabelVals": [], "negateLabelVals": [val]}),
            Self::Takedown | Self::Reverse => json!({"$type": t}),
        }
    }
}

/// How a request ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Sent {
    /// The command is done: `result`.
    Done(Value),
    /// The command failed: `result` holds `error`, the words.
    Failed(Value),
    /// The service refused an add as outside its scope: Prism applies it
    /// itself. `result` is the command's, `appliedBy: "prism"` and
    /// `added` still to set.
    OutOfScope(Value),
}

/// The label service and what talking to it needs.
pub struct LabelService {
    pub did: String,
    pub key: ServiceKey,
    pub docs: Arc<dyn LabelerDocs>,
    pub calls: Arc<dyn Calls>,
    pub records: Arc<dyn RecordReader>,
    /// `moderation.kryphocron_services`.
    pub kryphocron: Vec<String>,
    /// The kept profiles, for the service's name.
    pub profiles: Option<Profiles>,
}

/// `s` cut at `MESSAGE_MAX` characters.
fn cut(s: &str) -> String {
    s.chars().take(MESSAGE_MAX).collect()
}

impl LabelService {
    /// The service's name: its kept profile's, else its DID.
    #[must_use]
    pub fn name(&self) -> String {
        self.profiles.as_ref().and_then(|p| p.get(&self.did)).and_then(|k| k.display_name().map(str::to_string)).unwrap_or_else(|| self.did.clone())
    }

    /// Why a request on `subject` is refused before anything is sent.
    #[must_use]
    pub fn refused_before(&self, subject: &str, val: &str, adding: bool) -> Option<String> {
        if kryphocron_subject(subject) && self.kryphocron.is_empty() {
            return Some(format!(
                "No kryphocron moderation service is set up here, so Prism would never receive {}'s label for a kryphocron record. Add the service's kryphocron labeler under Kryphocron moderation services first.",
                self.name()
            ));
        }
        if adding && val == "!hide" && !super::record_subject(subject) {
            return Some("Prism hides posts, not accounts: take the account down, or hide its posts.".to_string());
        }
        None
    }

    /// The service's origin (`https://{host}{port}`) and its host, from
    /// its DID document.
    ///
    /// # Errors
    ///
    /// The document names no usable endpoint.
    #[allow(clippy::result_unit_err)]
    pub async fn base(&self) -> Result<(String, String), ()> {
        let doc = self.docs.doc(&self.did, false).await;
        let base = origin(doc.as_ref().and_then(|d| d.endpoint.as_deref())).map_err(|_| ())?;
        let host = base.trim_start_matches("https://").to_string();
        Ok((base, host))
    }

    /// The record's current CID, to name it to the service: a stored label
    /// row's (for a removal), else the version Prism holds, else the
    /// author's PDS's.
    ///
    /// # Errors
    ///
    /// The command's words when none is found.
    pub async fn record_cid(&self, pool: &PgPool, uri: &str, val: &str, removing: bool) -> Result<String, String> {
        let lost = || "Prism cannot find this record's current version, so it cannot name it to the service.".to_string();
        if removing {
            let mut srcs = vec![self.did.clone()];
            srcs.extend(self.kryphocron.iter().cloned());
            if let Some(cid) = super::shown::service_label_cid(pool, uri, val, &srcs).await.map_err(|e| e.to_string())? {
                return Ok(cid);
            }
        }
        if let Some(cid) = crate::private_tier::moderation::held_cid(pool, uri).await.map_err(|e| e.to_string())? {
            return Ok(cid);
        }
        let mut parts = uri.trim_start_matches("at://").splitn(3, '/');
        let (Some(did), Some(collection), Some(rkey)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(lost());
        };
        match self.records.record(did, collection, rkey).await {
            Ok(Some(r)) if !r.cid.is_empty() => Ok(r.cid),
            _ => Err(lost()),
        }
    }

    /// Send one request for the command `command_id` asked by `actor`.
    pub async fn send(&self, pool: &PgPool, command_id: i64, actor: &str, event: Event, subject: &str, val: &str) -> Sent {
        let service = self.name();
        let fail = |words: String, status: Option<u16>, error: Option<&str>| Sent::Failed(json!({"error": words, "service": self.did, "status": status, "xrpcError": error}));
        let subject_json = if subject.starts_with("did:") {
            json!({"$type": "com.atproto.admin.defs#repoRef", "did": subject})
        } else {
            match self.record_cid(pool, subject, val, !event.adds()).await {
                Ok(cid) => json!({"$type": "com.atproto.repo.strongRef", "uri": subject, "cid": cid}),
                Err(words) => return fail(words, None, None),
            }
        };
        let Ok((base, host)) = self.base().await else {
            metrics::counter!(METRIC_REQUESTS, "event" => event.word(), "outcome" => "unknown").increment(1);
            return fail(format!("{service}'s DID document has no usable address."), None, None);
        };
        let external_id = format!("{MOD_TOOL}:{command_id}:{}", hex::encode(rand::random::<[u8; 8]>()));
        let body = json!({
            "event": event.body(val),
            "subject": subject_json,
            "createdBy": self.key.did(),
            "modTool": {"name": MOD_TOOL, "meta": {"actor": actor}},
            "externalId": external_id,
        });
        let started = Instant::now();
        let answer = self.calls.call(Call::post(&self.key, &self.did, &base, EMIT_EVENT, &body, SEND_TIMEOUT, SEND_CAP)).await;
        metrics::histogram!(METRIC_SECONDS).record(started.elapsed().as_secs_f64());
        let (status, error, message, event_id) = match &answer {
            Ok(a) => {
                let (error, message) = xrpc_error(&a.body);
                let id = serde_json::from_slice::<Value>(&a.body).ok().and_then(|v| v.get("id").and_then(Value::as_i64));
                (Some(a.status), error, message.map(|m| cut(&m)).unwrap_or_default(), id)
            }
            Err(_) => (None, None, String::new(), None),
        };
        tracing::info!(
            event = "label_request",
            service = %self.did,
            request = event.name(),
            subject = %subject,
            val = %val,
            status = status.unwrap_or(0),
            xrpc_error = error.as_deref().unwrap_or(""),
            "a label request was sent"
        );
        let done = |words: String, outcome: &'static str| {
            metrics::counter!(METRIC_REQUESTS, "event" => event.word(), "outcome" => outcome).increment(1);
            Sent::Done(json!({
                "service": self.did, "event": event.name(), "subject": subject, "val": val, "status": status,
                "eventId": event_id, "externalId": external_id, "appliedBy": "service", "words": words,
            }))
        };
        let failed = |words: String, outcome: &'static str| {
            metrics::counter!(METRIC_REQUESTS, "event" => event.word(), "outcome" => outcome).increment(1);
            fail(words, status, error.as_deref())
        };
        match (status, error.as_deref()) {
            (Some(200..=299), _) => done(format!("Sent to {service}. It shows here when the service's label stream brings it."), "sent"),
            (Some(400), Some("InvalidRequest")) if message == "the subject is already taken down" => done(format!("{service} already has a takedown on it."), "already"),
            (Some(400), Some("InvalidRequest")) if message == "the subject is not taken down" => done(format!("{service} has no takedown on it: nothing to remove."), "already"),
            (Some(400), Some("DuplicateExternalId")) => failed(format!("{service} says it already has a request with this one's id, which Prism never repeats: nothing was done. Try again."), "refused"),
            (Some(400), Some("SubjectOutOfScope")) if event.adds() => {
                metrics::counter!(METRIC_REQUESTS, "event" => event.word(), "outcome" => "fallback").increment(1);
                Sent::OutOfScope(json!({
                    "service": self.did, "event": event.name(), "subject": subject, "val": val, "status": 400,
                    "xrpcError": "SubjectOutOfScope", "message": message, "externalId": external_id, "appliedBy": "prism",
                    "words": format!("Applied by Prism: outside {service}'s scope ({message})."),
                }))
            }
            (Some(400), Some("SubjectOutOfScope")) => failed(format!("{service} does not moderate this: {message}"), "refused"),
            (Some(400), Some("LabelerRetired")) => failed(format!("{service}'s labeler is retired: it takes no moderation actions."), "refused"),
            (Some(400), Some(e @ ("UseTakedownEvent" | "UnsupportedEvent"))) => failed(format!("{service} refused the request's form ({e}): {message}"), "refused"),
            (Some(400), _) => failed(format!("{service} refused it: {message}"), "refused"),
            (Some(401), _) => match permission_named(&message) {
                Some(p) => failed(format!("Prism's role on {service} lacks `{p}`: ask its operator to add it."), "unauthorized"),
                None => failed(not_member_words(&service, self.key.did()), "unauthorized"),
            },
            (Some(404 | 501), _) => failed(format!("{service} does not take moderation requests at {host}."), "refused"),
            (Some(503), e) => failed(format!("{service} could not do it now ({}): {message}. Try again.", e.unwrap_or("unavailable")), "unavailable"),
            _ => failed(format!("{service} did not answer. Whether it acted is not known: if it did, the label shows here soon. Try again if it does not."), "unknown"),
        }
    }

    /// The check: `getMyPermissions` on the service's origin, kept.
    pub async fn check(&self, pool: &PgPool) -> CheckState {
        let now = Utc::now();
        let outcome = match self.base().await {
            Err(()) => CheckOutcome::Failed("no usable endpoint".to_string()),
            Ok((base, _)) => {
                let call = Call::get(&self.key, &self.did, &base, GET_MY_PERMISSIONS, &[], CHECK_TIMEOUT, CHECK_CAP);
                read_check(self.calls.call(call).await, &self.did, self.key.did())
            }
        };
        let before = read_check_state(pool, &self.did).await.ok().flatten();
        let since = match (&outcome, before) {
            (CheckOutcome::Ok(_), _) => None,
            (_, Some(b)) if !matches!(b.outcome, CheckOutcome::Ok(_)) => b.since.or(Some(b.at)),
            _ => Some(now),
        };
        let state = CheckState { service: self.did.clone(), outcome, at: now, since };
        for word in CheckOutcome::WORDS {
            metrics::gauge!(METRIC_CHECK, "outcome" => word).set(if state.outcome.word() == word { 1.0 } else { 0.0 });
        }
        if let Err(error) = save_check(pool, &state).await {
            tracing::warn!(event = "label_service_check_save_failed", %error, "keeping the label service's check failed");
        }
        state
    }
}

/// The permission a `401`'s message names, as cairn words it.
fn permission_named(message: &str) -> Option<String> {
    let rest = message.split("does not include `").nth(1)?;
    Some(rest.split('`').next()?.to_string())
}

fn not_member_words(service: &str, prism: &str) -> String {
    format!("{service} did not accept Prism's request. Its operator adds Prism ({prism}) to the team with a role holding labels.apply, labels.system and takedowns.")
}

/// The check's outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", content = "detail", rename_all = "snake_case")]
pub enum CheckOutcome {
    /// The role holds everything needed; the optional permissions held.
    Ok(Vec<String>),
    /// These needed permissions are missing.
    Missing(Vec<String>),
    NotMember,
    Refused,
    NotServed,
    /// No usable answer, in words.
    Failed(String),
}

impl CheckOutcome {
    const WORDS: [&'static str; 6] = ["ok", "missing", "not_member", "refused", "not_served", "failed"];

    #[must_use]
    pub fn word(&self) -> &'static str {
        match self {
            Self::Ok(_) => "ok",
            Self::Missing(_) => "missing",
            Self::NotMember => "not_member",
            Self::Refused => "refused",
            Self::NotServed => "not_served",
            Self::Failed(_) => "failed",
        }
    }
}

/// The last check of the label service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckState {
    pub service: String,
    #[serde(flatten)]
    pub outcome: CheckOutcome,
    pub at: DateTime<Utc>,
    /// The first of the checks in a row that did not end `ok`.
    #[serde(default)]
    pub since: Option<DateTime<Utc>>,
}

impl CheckState {
    /// The card's words for it, `service` its name and `prism` Prism's DID.
    #[must_use]
    pub fn words(&self, service: &str, prism: &str) -> String {
        match &self.outcome {
            CheckOutcome::Ok(_) => format!("Prism can send labels and takedowns ({}).", crate::admin::pages::when(self.at)),
            CheckOutcome::Missing(names) => format!("Prism's role on {service} lacks {}: ask its operator to add them.", names.join(", ")),
            CheckOutcome::NotMember => not_member_words(service, prism),
            CheckOutcome::Refused => format!("{service} did not accept Prism's token. Check that {prism}'s document is reachable and Prism's clock is right."),
            CheckOutcome::NotServed => format!("{service} does not serve its permissions list yet, so Prism cannot check its role. Labels and takedowns are still sent; a refusal names what is missing."),
            CheckOutcome::Failed(why) => format!("The check got no usable answer ({why})."),
        }
    }
}

/// A `getMyPermissions` answer read.
#[must_use]
pub fn read_check(answer: Result<super::cairn::Answer, CallError>, service: &str, prism: &str) -> CheckOutcome {
    let a = match answer {
        Ok(a) => a,
        Err(e) => return CheckOutcome::Failed(e.to_string()),
    };
    match a.status {
        200 => {}
        401 => return CheckOutcome::Refused,
        404 | 501 => return CheckOutcome::NotServed,
        s => return CheckOutcome::Failed(format!("HTTP {s}")),
    }
    let Ok(v) = serde_json::from_slice::<Value>(&a.body) else {
        return CheckOutcome::Failed("not JSON".to_string());
    };
    let (Some(labeler), Some(did), Some(member), Some(perms)) = (v["labeler"].as_str(), v["did"].as_str(), v["member"].as_bool(), v["permissions"].as_array()) else {
        return CheckOutcome::Failed("the answer did not check".to_string());
    };
    if labeler != service || did != prism || perms.iter().any(|p| !p.is_string()) {
        return CheckOutcome::Failed("the answer did not check".to_string());
    }
    if !member {
        return CheckOutcome::NotMember;
    }
    let held: Vec<&str> = perms.iter().filter_map(Value::as_str).collect();
    let missing: Vec<String> = NEEDED.iter().filter(|n| !held.contains(n)).map(|n| (*n).to_string()).collect();
    if missing.is_empty() {
        CheckOutcome::Ok(held.iter().filter(|p| **p == "takedowns.feedgen").map(|p| (*p).to_string()).collect())
    } else {
        CheckOutcome::Missing(missing)
    }
}

/// The `worker_state` key prefix of the check.
pub const CHECK_PREFIX: &str = "label_service_check:";

async fn save_check(pool: &PgPool, state: &CheckState) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO worker_state (key, value, updated_at) VALUES ($1, $2, now()) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
    )
    .bind(format!("{CHECK_PREFIX}{}", state.service))
    .bind(sqlx::types::Json(state))
    .execute(pool)
    .await?;
    Ok(())
}

/// At the start: the checks of any service other than `service` are
/// deleted.
///
/// # Errors
///
/// Database errors.
pub async fn forget_other_checks(pool: &PgPool, service: &str) -> Result<(), sqlx::Error> {
    sqlx::query("DELETE FROM worker_state WHERE left(key, 20) = 'label_service_check:' AND key <> $1")
        .bind(format!("{CHECK_PREFIX}{service}"))
        .execute(pool)
        .await?;
    Ok(())
}

/// The kept check of `service`.
///
/// # Errors
///
/// Database errors.
pub async fn read_check_state(pool: &PgPool, service: &str) -> Result<Option<CheckState>, sqlx::Error> {
    let v: Option<Value> = sqlx::query_scalar("SELECT value FROM worker_state WHERE key = $1").bind(format!("{CHECK_PREFIX}{service}")).fetch_optional(pool).await?;
    Ok(v.and_then(|v| serde_json::from_value(v).ok()))
}

/// The check's task: once after the start (when the service's stream
/// first connects, or after 60 s), then every hour.
pub async fn run_checks(service: Arc<LabelService>, pool: PgPool, mut connected: tokio::sync::mpsc::UnboundedReceiver<String>) {
    let first = tokio::time::sleep(Duration::from_secs(60));
    tokio::pin!(first);
    loop {
        tokio::select! {
            got = connected.recv() => match got {
                Some(did) if did == service.did => break,
                Some(_) => {}
                None => {
                    first.as_mut().await;
                    break;
                }
            },
            () = &mut first => break,
        }
    }
    loop {
        service.check(&pool).await;
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

#[cfg(test)]
mod tests;
