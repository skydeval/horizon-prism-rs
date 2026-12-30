//! What serve warns about at the start.

use super::warn_head_fallback_bound;
use crate::config::FileConfig;

/// T-DM5: a head age above the oracles' freshness bound is warned about,
/// while the fallback that reads such heads is on.
#[test]
fn a_head_age_over_the_bound_is_warned_about() {
    assert!(!warn_head_fallback_bound(&FileConfig::default()));
    let mut file = FileConfig::default();
    file.sync.head_max_age_secs = 600;
    assert!(warn_head_fallback_bound(&file));
    file.private_read.head_fallback = false;
    assert!(!warn_head_fallback_bound(&file));
}
