//! horizon-prism-rs's private tier, the only crate that decodes private
//! content, and the Cairn Mod Reveal reads, which use it.

// Built with the test helpers but without the tests that call them.
#![cfg_attr(all(feature = "testing", not(test)), allow(dead_code, unused_imports))]

// The crate below, under the paths it has there.
use horizon_prism_rs_core::*;

pub mod aster;
pub mod private_tier;
