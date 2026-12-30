//! Whether this build carries the `testing` feature's helpers.

/// In a binary built with `testing`, and in no other. `docker/Dockerfile`
/// refuses a binary that holds it.
#[cfg(feature = "testing")]
const MARKER: &str = "HPRS_TESTING_FEATURE_BUILD";

/// The marker, when this build has the test helpers. `serve` prints it, so
/// the text stays in the binary.
#[must_use]
pub fn marker() -> Option<&'static str> {
    #[cfg(feature = "testing")]
    {
        Some(MARKER)
    }
    #[cfg(not(feature = "testing"))]
    {
        None
    }
}
