//! horizon-prism-rs's admin UI, its commands and their executor, and the
//! public page.

// Built with the test helpers but without the tests that call them.
#![cfg_attr(all(feature = "testing", not(test)), allow(dead_code, unused_imports))]

// The crates below, under the paths they have there.
use horizon_prism_rs_core::*;
use horizon_prism_rs_private::private_tier;

pub mod admin;
pub mod admin_executor;
pub mod cli;
pub mod host_ban_upkeep;
pub mod public_page;
