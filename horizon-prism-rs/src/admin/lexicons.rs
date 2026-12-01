//! The custom lexicons, compiled in from `lexicons/` at the repository root
//! by `build.rs`, so they always match the running version. The Instance
//! page lists them and `/admin/lexicons/<path>` serves each one's JSON.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};

use super::AdminState;
use super::auth::{Need, require};

include!(concat!(env!("OUT_DIR"), "/lexicons.rs"));

/// One compiled-in lexicon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lexicon {
    /// Its path under `lexicons/`, as served.
    pub path: &'static str,
    /// Its NSID, from the path.
    pub nsid: String,
}

/// Every lexicon, in path order.
#[must_use]
pub fn all() -> Vec<Lexicon> {
    FILES
        .iter()
        .map(|(path, _)| Lexicon { path, nsid: path.trim_end_matches(".json").replace('/', ".") })
        .collect()
}

/// The text of the lexicon at `path`.
#[must_use]
pub fn get(path: &str) -> Option<&'static str> {
    FILES.iter().find(|(p, _)| *p == path).map(|(_, text)| *text)
}

/// `GET /admin/lexicons/{*path}`: one lexicon's JSON, for a signed-in
/// operator; any other path is a 404.
pub async fn serve(State(state): State<AdminState>, ConnectInfo(peer): ConnectInfo<SocketAddr>, headers: HeaderMap, Path(path): Path<String>) -> Response {
    if let Err(response) = require(&state, &headers, peer, Need::Page, None).await {
        return response;
    }
    match get(&path) {
        Some(text) => ([(CONTENT_TYPE, HeaderValue::from_static("application/json"))], text).into_response(),
        None => super::pages::not_found().await,
    }
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};

    use super::*;

    /// The moderation lexicons, vendored from their publisher: each file's
    /// SHA-256 as committed here. A change to a vendored file fails the pin
    /// below; the copy must stay byte for byte what was published.
    const VENDORED_MODERATION_SHA256: [(&str, &str); 10] = [
        ("tools/cairn/appview/checkCommunityMembership.json", "7e4b726c7c4f64eff61cb790afd39c680dc32ce83861765b54293b71e2f6166d"),
        ("tools/cairn/appview/defs.json", "facb29f2504ac3d9f11c82108143284bfb74960c8cd8ad8897c31f6afbb35ec6"),
        ("tools/cairn/appview/getMemberships.json", "940f8cf5c60b4d5dab7f4f982fb4117b8fefb9146ea5578063f3a5f174c7d2e7"),
        ("tools/cairn/appview/getRecordVersions.json", "d1cd1e172712b3de6088bef101f92eb738d738c1e929193adf29e4b480d5e834"),
        ("tools/cairn/appview/getRestoreStates.json", "d47ff5533d0cc8337db40c0f7491d743b593c894c947a636d89c908354e1b6db"),
        ("tools/cairn/appview/listKryphocronPosts.json", "83b1814f0735f67da722039c520da0aeb1c32283640588b7d2702a92eac50eae"),
        // cutover: the old name's file (cairn before 46f61f9), kept while both
        // names are served; defs.json no longer has the #privatePostItem it refs.
        ("tools/cairn/appview/listPrivatePosts.json", "a5e92155b20efb0dab148a49366a7938d10bce142fa61b10fca11b48fd0ea87f"),
        ("tools/cairn/team/defs.json", "82e2e4ce15ed2d1b58f30a1d54ede4c467accdcfcce30ae490f59d3257043888"),
        ("tools/cairn/team/getMyPermissions.json", "4d499558736d21ac0f6e6d0a01c1a371733bd7530832815d390cb2266647da92"),
        ("tools/cairn/team/getRevealHolders.json", "b2c62a48c9927987cbc987c47f1b955ee34e7b56f6ced3d33b38403e8bee151e"),
    ];

    /// The SHA-256 of each lexicon file as cairn publishes it (cairn-mod
    /// commits f5d8967, 15ef761, 539c410, 413ebfc, 406040d and 46f61f9). `None` is not yet
    /// published; each `Some` must equal the vendored copy's hash.
    const CAIRN_PUBLISHED_SHA256: [(&str, Option<&str>); 10] = [
        ("tools/cairn/appview/checkCommunityMembership.json", Some("7e4b726c7c4f64eff61cb790afd39c680dc32ce83861765b54293b71e2f6166d")),
        ("tools/cairn/appview/defs.json", Some("facb29f2504ac3d9f11c82108143284bfb74960c8cd8ad8897c31f6afbb35ec6")),
        ("tools/cairn/appview/getMemberships.json", Some("940f8cf5c60b4d5dab7f4f982fb4117b8fefb9146ea5578063f3a5f174c7d2e7")),
        ("tools/cairn/appview/getRecordVersions.json", Some("d1cd1e172712b3de6088bef101f92eb738d738c1e929193adf29e4b480d5e834")),
        ("tools/cairn/appview/getRestoreStates.json", Some("d47ff5533d0cc8337db40c0f7491d743b593c894c947a636d89c908354e1b6db")),
        ("tools/cairn/appview/listKryphocronPosts.json", Some("83b1814f0735f67da722039c520da0aeb1c32283640588b7d2702a92eac50eae")),
        // cutover: the old name's file.
        ("tools/cairn/appview/listPrivatePosts.json", Some("a5e92155b20efb0dab148a49366a7938d10bce142fa61b10fca11b48fd0ea87f")),
        ("tools/cairn/team/defs.json", Some("82e2e4ce15ed2d1b58f30a1d54ede4c467accdcfcce30ae490f59d3257043888")),
        ("tools/cairn/team/getMyPermissions.json", Some("4d499558736d21ac0f6e6d0a01c1a371733bd7530832815d390cb2266647da92")),
        ("tools/cairn/team/getRevealHolders.json", Some("b2c62a48c9927987cbc987c47f1b955ee34e7b56f6ced3d33b38403e8bee151e")),
    ];

    fn sha256_hex(text: &str) -> String {
        hex::encode(Sha256::digest(text.as_bytes()))
    }

    /// The vendored moderation lexicons are compiled in, served under their
    /// paths, byte for byte the pinned copy, and equal to cairn's published
    /// files wherever cairn's hash is filled in. No other file sits under
    /// `tools/`.
    #[test]
    fn the_moderation_lexicons_are_the_pinned_copy() {
        let vendored: Vec<&str> = FILES.iter().map(|(p, _)| *p).filter(|p| p.starts_with("tools/")).collect();
        let pinned: Vec<&str> = VENDORED_MODERATION_SHA256.iter().map(|(p, _)| *p).collect();
        assert_eq!(vendored, pinned);
        for (path, want) in VENDORED_MODERATION_SHA256 {
            let text = get(path).unwrap_or_else(|| panic!("{path} is compiled in"));
            assert_eq!(sha256_hex(text), want, "{path} changed: the vendored copy must stay the published bytes");
        }
        for ((path, published), (vendored_path, vendored)) in CAIRN_PUBLISHED_SHA256.iter().zip(VENDORED_MODERATION_SHA256) {
            assert_eq!(*path, vendored_path);
            if let Some(published) = published {
                assert_eq!(*published, vendored, "{path} differs from cairn's published file");
            }
        }
    }

    /// The compiled-in set is every `.json` file under `lexicons/`, by path,
    /// and each one parses and names the NSID its path gives.
    #[test]
    fn the_compiled_set_is_the_folder() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join("lexicons");
        assert!(root.is_dir(), "the lexicons/ folder must sit beside the crate for this test");
        fn walk(dir: &std::path::Path, base: &std::path::Path, out: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).expect("dir").flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk(&p, base, out);
                } else if p.extension().is_some_and(|e| e == "json") {
                    out.push(p.strip_prefix(base).expect("under").to_string_lossy().replace('\\', "/"));
                }
            }
        }
        let mut on_disk = Vec::new();
        walk(&root, &root, &mut on_disk);
        on_disk.sort();
        let compiled: Vec<&str> = FILES.iter().map(|(p, _)| *p).collect();
        assert!(!compiled.is_empty());
        assert_eq!(compiled, on_disk);
        for lex in all() {
            let v: serde_json::Value = serde_json::from_str(get(lex.path).expect("text")).expect(lex.path);
            assert_eq!(v["id"].as_str(), Some(lex.nsid.as_str()), "{}", lex.path);
        }
    }
}
