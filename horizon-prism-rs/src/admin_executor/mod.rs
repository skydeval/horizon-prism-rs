//! The CLI-to-`serve` command queue (design-v2 §3.3). Mutating admin
//! commands are inserted into `admin_commands` by the CLI
//! (`crate::cli::dispatch`) and executed here, inside `serve`, so the
//! in-memory `ScopeState`, the job workers and the §6.11.7 lock discipline
//! stay authoritative.

pub mod commands;
pub mod executor;
#[cfg(test)]
mod label_requests_tests;

pub use commands::{Actor, AdminCommand, Change, Handlers, InvalidCommand, LABEL_VALUES, LabelDeps, OperatorDeps, Outcome, SettingsDeps};
pub use executor::{AdminExecutor, CHANNEL};
