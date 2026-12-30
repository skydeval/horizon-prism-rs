//! horizon-prism-rs: a Rust-native ATProto AppView with kryphocron private-tier
//! reads and Constellation-aware multi-AppView routing (design-v2 §1).
//!
//! The server: `serve` starts what the crates under `crates/` hold. Their
//! modules keep their paths here.

pub use horizon_prism_rs_core::*;

pub mod serve;
