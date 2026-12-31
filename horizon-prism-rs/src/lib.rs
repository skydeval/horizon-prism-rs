//! horizon-prism-rs: a Rust-native ATProto AppView with kryphocron private-tier
//! reads and Constellation-aware multi-AppView routing (design-v2 §1).
//!
//! The server: `serve` starts what the crates under `crates/` hold. Their
//! modules keep their paths here.

pub use horizon_prism_rs_admin::{admin, admin_executor, cli, host_ban_upkeep, public_page};
pub use horizon_prism_rs_core::*;
pub use horizon_prism_rs_private::{aster, private_tier};

pub mod serve;
