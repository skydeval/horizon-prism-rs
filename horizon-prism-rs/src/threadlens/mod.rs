//! Thread Lens (design-v2 §10): `getThread` and `resolve`, the per-URI fetch
//! ladder, and the server gap taxonomy.
//!
//! **Blocks.** A post by an author the viewer has a block with, either
//! way, is never shown; content is added to the ordinary view ("bridged")
//! only for authors known to have none (`verdict`).
//! - Each round judges its authors for the caller: Farsight's answer for
//!   the pair (public blocks and list blocks), or the stored rows when
//!   full indexing holds them all; Prism's own stored blocks and the
//!   viewer's applying list blocks; and the Umbrae hidden blocks Prism
//!   holds (hidden block lists, block spaces), read for the viewer's own
//!   pairs only and never named to anyone else.
//! - Bridging is off when Farsight is not configured or does not answer,
//!   or when the hidden blocks can't be read: then nothing is added.
//! - The request's known blocks apply to every view it builds: a blocked
//!   author's post is a gap, an embed by one `#viewBlocked`.
//! - Upstream structure is fetched `unauth` or with the AppView's
//!   `service_jwt`, never a user identity.
//! - Private-tier URIs are `tier-hidden` before any lookup (§10.5).

pub mod cursor;
pub mod gaps;
pub mod handlers;
pub mod labelers;
pub mod ladder;
pub mod outline;
pub mod thread;
pub mod verdict;

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;

pub use gaps::Gap;
pub use handlers::{ThreadLensState, router};
pub use ladder::{Ladder, Mode, Resolved};
