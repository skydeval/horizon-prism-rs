//! What a PDS's answer means when a takedown ends and Prism fetches the
//! subject again. The classification is one function, [`restore_answer`],
//! so it can be adjusted in one place against what PDSes really answer.
//!
//! What it assumes of a PDS:
//! - a record that exists: `com.atproto.repo.getRecord` answers it;
//! - a record that does not, or that the PDS itself took down: `getRecord`
//!   answers `RecordNotFound`, the two alike;
//! - an account the PDS took down or suspended:
//!   `com.atproto.sync.getRepoStatus` answers `active: false` with `status`
//!   `takendown` or `suspended`, or `com.atproto.sync.getLatestCommit` or
//!   `getRecord` fails with the error `RepoTakendown` or `AccountTakedown`;
//! - an account deactivated, deleted, missing or tombstoned: any other
//!   definitive answer of `getRepoStatus` or of the DID's resolution.

use chrono::{DateTime, TimeDelta, Utc};

/// Account statuses that mean the PDS still takes the account down.
pub const TAKEDOWN_STATUSES: [&str; 2] = ["takendown", "suspended"];
/// XRPC error names that mean the PDS still takes the account down.
pub const TAKEDOWN_ERRORS: [&str; 2] = ["RepoTakendown", "AccountTakedown"];

/// What a restore's fetch found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fetched {
    /// The record; for an account, an active repo.
    Found,
    /// `getRecord` answered `RecordNotFound`.
    RecordNotFound,
    /// The repo's PDS gave a definitive answer: `account` is the account
    /// status of an inactive repo, `None` for any other answer.
    Negative { account: Option<String> },
    /// A call failed, with the PDS's status and error name when given.
    Failed { call: &'static str, status: Option<u16>, error: Option<String>, message: String },
}

/// What the answer means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreAnswer {
    /// Write it back.
    Found,
    /// The author deleted it during the takedown: finished.
    Deleted,
    /// The PDS still takes it down: wait, up to the takedown window.
    TakedownWait,
    /// A plain not-found: wait, up to the not-found window, then finished
    /// as deleted.
    NotFoundWait,
    /// The account is inactive or gone: finished as deleted.
    Gone,
    /// No answer: back off and try again.
    Transient,
}

impl RestoreAnswer {
    /// The word kept in `takedowns.last_answer`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Found => "found",
            Self::Deleted => "deleted",
            Self::TakedownWait => "takedown",
            Self::NotFoundWait => "not_found",
            Self::Gone => "gone",
            Self::Transient => "transient",
        }
    }
}

/// Classify a restore's fetch, in this order: found; not found with an
/// author's delete remembered (`tombstone`); a takedown answer; a plain not
/// found; any other definitive answer; any other failure.
#[must_use]
pub fn restore_answer(fetched: &Fetched, tombstone: bool) -> RestoreAnswer {
    match fetched {
        Fetched::Found => RestoreAnswer::Found,
        Fetched::RecordNotFound if tombstone => RestoreAnswer::Deleted,
        Fetched::Negative { account: Some(status) } if TAKEDOWN_STATUSES.contains(&status.as_str()) => RestoreAnswer::TakedownWait,
        Fetched::Failed { error: Some(name), .. } if TAKEDOWN_ERRORS.contains(&name.as_str()) => RestoreAnswer::TakedownWait,
        Fetched::RecordNotFound => RestoreAnswer::NotFoundWait,
        Fetched::Negative { .. } => RestoreAnswer::Gone,
        Fetched::Failed { .. } => RestoreAnswer::Transient,
    }
}

/// How long a restore waits on the PDS, from its first waiting answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Waits {
    /// `moderation.restore_wait_hours`: on a takedown answer.
    pub takedown: TimeDelta,
    /// `moderation.restore_notfound_hours`: on a plain not-found.
    pub not_found: TimeDelta,
}

impl Default for Waits {
    fn default() -> Self {
        Self { takedown: TimeDelta::hours(24), not_found: TimeDelta::hours(1) }
    }
}

/// What a restore does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Write the record back (or queue the account's jobs).
    Write,
    /// Finished as deleted.
    Deleted,
    /// Gave up on the PDS.
    Abandon,
    /// Try again later, with this `waiting_since`.
    Retry { waiting_since: Option<DateTime<Utc>> },
}

/// The next step for `answer`, given the row's `waiting_since` and the time
/// now. A waiting answer starts the window when none is running; the window
/// is the latest answer's; a transient failure keeps the window as it is.
#[must_use]
pub fn next_step(answer: RestoreAnswer, waiting_since: Option<DateTime<Utc>>, now: DateTime<Utc>, waits: Waits) -> Step {
    match answer {
        RestoreAnswer::Found => Step::Write,
        RestoreAnswer::Deleted | RestoreAnswer::Gone => Step::Deleted,
        RestoreAnswer::Transient => Step::Retry { waiting_since },
        RestoreAnswer::TakedownWait | RestoreAnswer::NotFoundWait => {
            let since = waiting_since.unwrap_or(now);
            let window = if answer == RestoreAnswer::TakedownWait { waits.takedown } else { waits.not_found };
            match (since + window <= now, answer) {
                (true, RestoreAnswer::TakedownWait) => Step::Abandon,
                (true, _) => Step::Deleted,
                (false, _) => Step::Retry { waiting_since: Some(since) },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(error: Option<&str>) -> Fetched {
        Fetched::Failed { call: "getRecord", status: Some(400), error: error.map(str::to_string), message: String::new() }
    }

    #[test]
    fn each_answer_is_classified_in_order() {
        let negative = |s: Option<&str>| Fetched::Negative { account: s.map(str::to_string) };
        assert_eq!(restore_answer(&Fetched::Found, true), RestoreAnswer::Found);
        assert_eq!(restore_answer(&Fetched::RecordNotFound, true), RestoreAnswer::Deleted);
        assert_eq!(restore_answer(&Fetched::RecordNotFound, false), RestoreAnswer::NotFoundWait);
        assert_eq!(restore_answer(&negative(Some("takendown")), false), RestoreAnswer::TakedownWait);
        assert_eq!(restore_answer(&negative(Some("suspended")), false), RestoreAnswer::TakedownWait);
        assert_eq!(restore_answer(&negative(Some("deactivated")), false), RestoreAnswer::Gone);
        assert_eq!(restore_answer(&negative(None), false), RestoreAnswer::Gone);
        assert_eq!(restore_answer(&failed(Some("RepoTakendown")), false), RestoreAnswer::TakedownWait);
        assert_eq!(restore_answer(&failed(Some("AccountTakedown")), false), RestoreAnswer::TakedownWait);
        assert_eq!(restore_answer(&failed(Some("InternalServerError")), false), RestoreAnswer::Transient);
        assert_eq!(restore_answer(&failed(None), false), RestoreAnswer::Transient);
    }

    #[test]
    fn the_windows_run_from_the_first_waiting_answer() {
        let now = Utc::now();
        let waits = Waits::default();
        assert_eq!(next_step(RestoreAnswer::NotFoundWait, None, now, waits), Step::Retry { waiting_since: Some(now) });
        let earlier = now - TimeDelta::minutes(30);
        assert_eq!(next_step(RestoreAnswer::NotFoundWait, Some(earlier), now, waits), Step::Retry { waiting_since: Some(earlier) });
        assert_eq!(next_step(RestoreAnswer::Transient, Some(earlier), now, waits), Step::Retry { waiting_since: Some(earlier) });
        let hours = now - TimeDelta::hours(2);
        assert_eq!(next_step(RestoreAnswer::NotFoundWait, Some(hours), now, waits), Step::Deleted);
        assert_eq!(next_step(RestoreAnswer::TakedownWait, Some(hours), now, waits), Step::Retry { waiting_since: Some(hours) });
        let day = now - TimeDelta::hours(25);
        assert_eq!(next_step(RestoreAnswer::TakedownWait, Some(day), now, waits), Step::Abandon);
        // The latest answer's window: a takedown wait that turns into a
        // plain not-found ends at the shorter window.
        assert_eq!(next_step(RestoreAnswer::NotFoundWait, Some(hours), now, waits), Step::Deleted);
        assert_eq!(next_step(RestoreAnswer::Found, Some(day), now, waits), Step::Write);
        assert_eq!(next_step(RestoreAnswer::Gone, None, now, waits), Step::Deleted);
    }
}
