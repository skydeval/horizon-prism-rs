//! The last pass of every Reveal read: a post an upstream AppView sent as
//! blocked (a `#blockedPost` reply ref or thread node, a `#viewBlocked`
//! quote), for a block between any two accounts, is read again through the
//! Thread Lens ladder for a signed-out reader with every block set aside,
//! and shown: a `postView`, or a quote's `#viewRecord`. The moderation
//! gate, deletions and the private tier apply as on the ladder: a post it
//! does not find is the not-found form. A view read again can quote
//! another post sent as blocked; that one is read in the next round, up to
//! [`ROUNDS`].

use std::collections::HashMap;

use serde_json::Value;

use crate::hydration::lens::{LensNode, blocked_refs, replace_blocked, unblocked};
use crate::hydration::{PublicEmit, Viewer};
use crate::threadlens::Ladder;
use crate::threadlens::ladder::{Mode, Resolved};
use crate::threadlens::thread::is_post_uri;
use crate::xrpc::pools::Requester;

/// Rounds of reading again: a quote inside a quote, one level each.
pub const ROUNDS: usize = 3;

/// Each of `uris` through the ladder: its post view, or `None` where the
/// ladder finds no post.
async fn read_again(ladder: &Ladder, req: &Requester, uris: Vec<String>) -> Result<HashMap<String, Option<Value>>, sqlx::Error> {
    let posts: Vec<String> = uris.iter().filter(|u| is_post_uri(u)).cloned().collect();
    let mut resolved = if posts.is_empty() { HashMap::new() } else { ladder.resolve_many(&Viewer::anonymous(), req, &posts, Mode::Full).await? };
    Ok(uris
        .into_iter()
        .map(|uri| {
            let view = match resolved.remove(&uri) {
                Some(Resolved::Post(view, _) | Resolved::RecordPost(view)) => Some(view),
                _ => None,
            };
            (uri, view)
        })
        .collect())
}

/// A response body with every post it shows as blocked read again.
///
/// # Errors
///
/// Database errors.
pub async fn body(ladder: &Ladder, req: &Requester, mut emit: PublicEmit<Value>) -> Result<PublicEmit<Value>, sqlx::Error> {
    let mut tried: Vec<String> = Vec::new();
    for _ in 0..ROUNDS {
        let fresh: Vec<String> = blocked_refs(emit.inner()).into_iter().filter(|u| !tried.contains(u)).collect();
        if fresh.is_empty() {
            break;
        }
        tried.extend(fresh.iter().cloned());
        let found = read_again(ladder, req, fresh).await?;
        emit = unblocked(emit, &found);
    }
    Ok(emit)
}

/// The same over a thread's post nodes.
///
/// # Errors
///
/// Database errors.
pub async fn nodes(ladder: &Ladder, req: &Requester, nodes: &mut [LensNode]) -> Result<(), sqlx::Error> {
    let mut tried: Vec<String> = Vec::new();
    for _ in 0..ROUNDS {
        let mut fresh: Vec<String> = Vec::new();
        for node in nodes.iter() {
            if let LensNode::Post { post, .. } = node {
                for uri in blocked_refs(post) {
                    if !tried.contains(&uri) && !fresh.contains(&uri) {
                        fresh.push(uri);
                    }
                }
            }
        }
        if fresh.is_empty() {
            break;
        }
        tried.extend(fresh.iter().cloned());
        let found = read_again(ladder, req, fresh).await?;
        for node in nodes.iter_mut() {
            if let LensNode::Post { post, .. } = node {
                replace_blocked(post, &found);
            }
        }
    }
    Ok(())
}
