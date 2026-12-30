//! How full a filesystem is.

use std::path::Path;

/// Where the shipped compose mounts the Postgres volume, read-only.
pub const POSTGRES_MOUNT: &str = "/app/volumes/postgres";

/// One filesystem's space, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    pub total: u64,
    pub used: u64,
    /// Free for an ordinary user (`f_bavail`), as `df` shows it.
    pub free: u64,
    /// The filesystem's identity: `f_fsid` with its size, so two paths on
    /// one filesystem are shown once.
    pub id: (u64, u64, u64),
}

impl Space {
    /// The share in use, as `df` reckons it: used over used plus free.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn used_ratio(&self) -> f64 {
        let seen = self.used + self.free;
        if seen == 0 { 0.0 } else { self.used as f64 / seen as f64 }
    }
}

/// `statvfs` of `path`; `None` when the path is not there or not readable.
#[must_use]
pub fn space(path: &Path) -> Option<Space> {
    let s = rustix::fs::statvfs(path).ok()?;
    let unit = s.f_frsize.max(1);
    Some(Space {
        total: s.f_blocks.saturating_mul(unit),
        used: s.f_blocks.saturating_sub(s.f_bfree).saturating_mul(unit),
        free: s.f_bavail.saturating_mul(unit),
        id: (s.f_fsid, s.f_blocks, unit),
    })
}
