//! DRISL to lexicon JSON (design §15.4), the inverse of
//! `umbrae_sync::json::to_drisl`: bytes as `{"$bytes": base64}`, links as
//! `{"$link": cid}`. A stored value converts to JSON whose DRISL encoding
//! is the same block, so a reader can recompute its CID.

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use serde_json::{Map, Number, Value, json};
use umbrae_core::drisl::{self, Value as D};

/// `v` as lexicon JSON. A float that JSON cannot hold is `null`.
#[must_use]
pub(crate) fn to_json(v: &D) -> Value {
    match v {
        D::Null => Value::Null,
        D::Bool(b) => Value::Bool(*b),
        D::Integer(i) => Value::Number((*i).into()),
        D::Float(f) => Number::from_f64(*f).map_or(Value::Null, Value::Number),
        D::Text(s) => Value::String(s.clone()),
        D::Bytes(b) => json!({"$bytes": STANDARD_NO_PAD.encode(b)}),
        D::Link(c) => json!({"$link": c.to_string()}),
        D::Array(a) => Value::Array(a.iter().map(to_json).collect()),
        D::Map(m) => Value::Object(m.iter().map(|(k, x)| (k.clone(), to_json(x))).collect::<Map<String, Value>>()),
    }
}

/// A stored DRISL block as lexicon JSON, as served: its old-form space
/// URIs (a record written before Umbrae v0.5.0) read as the new form, so
/// only the new form is served. Such a record's JSON no longer hashes to
/// its CID; [`block_to_json_exact`] is the block as stored. `None` when it
/// does not decode.
#[must_use]
pub(crate) fn block_to_json(bytes: &[u8]) -> Option<Value> {
    let mut v = block_to_json_exact(bytes)?;
    super::space_uri::accept_json(&mut v);
    Some(v)
}

/// A stored DRISL block as lexicon JSON, exactly: its DRISL encoding is
/// the same block. `None` when it does not decode.
#[must_use]
pub(crate) fn block_to_json_exact(bytes: &[u8]) -> Option<Value> {
    drisl::decode(bytes).ok().map(|v| to_json(&v))
}

/// The blob CIDs a record value references, with their `mimeType`: every
/// `{"$type": "blob", "ref": {"$link": …}}` anywhere in it.
#[must_use]
pub(crate) fn blob_refs(v: &D) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    fn walk(v: &D, out: &mut Vec<(String, Option<String>)>) {
        match v {
            D::Map(m) => {
                if m.get("$type").and_then(D::as_text) == Some("blob")
                    && let Some(D::Link(c)) = m.get("ref")
                {
                    out.push((c.to_string(), m.get("mimeType").and_then(D::as_text).map(str::to_string)));
                }
                for x in m.values() {
                    walk(x, out);
                }
            }
            D::Array(a) => a.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    walk(v, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use umbrae_core::Cid;

    use super::*;

    /// T-15: every stored post shape converts to JSON whose DRISL encoding
    /// is the same block, so its CID is the same: blobs, facets, replies.
    #[test]
    fn t15_round_trips_keep_the_cid() {
        let image = Cid::for_raw(b"image bytes");
        let parent = "at:space/did:plc:a/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:b/tools.umbrae.post/3mbaaaaaaaaa2";
        let shapes = [
            json!({"$type": "tools.umbrae.post", "text": "plain", "createdAt": "2026-11-14T10:00:00.000Z"}),
            json!({"$type": "tools.umbrae.post", "text": "with a link", "createdAt": "2026-11-14T10:00:00.000Z",
                "facets": [{"index": {"byteStart": 0, "byteEnd": 4}, "features": [{"$type": "app.bsky.richtext.facet#link", "uri": "https://example.com"}]}]}),
            json!({"$type": "tools.umbrae.post", "text": "a reply", "createdAt": "2026-11-14T10:00:00.000Z",
                "reply": {"root": {"uri": parent, "cid": image.to_string()}, "parent": {"uri": parent, "cid": image.to_string()}}}),
            json!({"$type": "tools.umbrae.post", "text": "", "createdAt": "2026-11-14T10:00:00.000Z",
                "embed": {"$type": "app.bsky.embed.images", "images": [{"alt": "x", "image": {"$type": "blob", "ref": {"$link": image.to_string()}, "mimeType": "image/png", "size": 11}}]}}),
            json!({"$type": "tools.umbrae.post", "text": "bytes", "createdAt": "2026-11-14T10:00:00.000Z", "extra": {"$bytes": "AAEC"}, "n": -3, "ok": true, "none": null}),
        ];
        for shape in shapes {
            let map = umbrae_sync::json::to_map(&shape).expect("map");
            let block = drisl::encode(&D::Map(map)).expect("encode");
            let back = block_to_json(&block).expect("decodes");
            let again = drisl::encode(&umbrae_sync::json::to_drisl(&back).expect("drisl")).expect("encode");
            assert_eq!(Cid::for_drisl(&again), Cid::for_drisl(&block), "{shape}");
        }
        let with_blob = umbrae_sync::json::to_drisl(&json!({"embed": {"image": {"$type": "blob", "ref": {"$link": image.to_string()}, "mimeType": "image/png", "size": 1}}})).expect("d");
        assert_eq!(blob_refs(&with_blob), vec![(image.to_string(), Some("image/png".to_string()))]);
    }

    /// Umbrae v0.5.0: a record stored with an old-form ref is served with
    /// the new form; the exact read is the block as stored.
    #[test]
    fn served_values_hold_only_the_new_form() {
        let old = "at://did:plc:a/space/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:b/tools.umbrae.post/3mbaaaaaaaaa2";
        let new = "at:space/did:plc:a/tools.umbrae.space/3mbbbbbbbbbb2/did:plc:b/tools.umbrae.post/3mbaaaaaaaaa2";
        let cid = Cid::for_raw(b"x").to_string();
        let shape = json!({"$type": "tools.umbrae.post", "text": format!("not {old}"), "createdAt": "2026-11-14T10:00:00.000Z",
            "reply": {"root": {"uri": old, "cid": cid}, "parent": {"uri": old, "cid": cid}}});
        let block = drisl::encode(&umbrae_sync::json::to_drisl(&shape).expect("drisl")).expect("encode");
        let served = block_to_json(&block).expect("decodes");
        assert_eq!(served["reply"]["root"]["uri"], new);
        assert_eq!(served["reply"]["parent"]["uri"], new);
        assert_eq!(served["text"], format!("not {old}"), "prose is never rewritten");
        assert_eq!(block_to_json_exact(&block).expect("decodes"), shape);
    }
}
