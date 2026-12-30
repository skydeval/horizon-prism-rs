//! The keys and PDS endpoint a DID document names, for the spaces protocol:
//! `#atproto_pds`, and the `publicKeyMultibase` of the `#atproto`,
//! `#atproto_kem` and `#atproto_label` verification methods (bare or full
//! id, type `Multikey`), each as a `did:key`.

use serde_json::Value;

use super::resolver::extract_info;

/// What [`extract`] finds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DocKeys {
    pub pds: Option<String>,
    pub signing: Option<String>,
    pub kem: Option<String>,
    pub label: Option<String>,
}

/// The verification method `fragment` (`atproto`, `atproto_kem`,
/// `atproto_label`) of `did`'s document as a `did:key`.
#[must_use]
pub fn method_key(doc: &Value, did: &str, fragment: &str) -> Option<String> {
    let bare = format!("#{fragment}");
    let full = format!("{did}#{fragment}");
    doc.get("verificationMethod")?.as_array()?.iter().find_map(|m| {
        let id = m.get("id").and_then(Value::as_str)?;
        if id != bare && id != full {
            return None;
        }
        if m.get("type").and_then(Value::as_str) != Some("Multikey") {
            return None;
        }
        let multibase = m.get("publicKeyMultibase").and_then(Value::as_str).filter(|k| k.starts_with('z') && k.len() > 1)?;
        Some(format!("did:key:{multibase}"))
    })
}

/// Everything the spaces protocol reads from `did`'s document.
#[must_use]
pub fn extract(doc: &Value, did: &str) -> DocKeys {
    DocKeys {
        pds: extract_info(doc, did).pds_endpoint,
        signing: method_key(doc, did, "atproto"),
        kem: method_key(doc, did, "atproto_kem"),
        label: method_key(doc, did, "atproto_label"),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const DID: &str = "did:plc:exampleaaaaaaaaaaaaaaaaa";

    /// T-2: every key, bare and full ids; another type or a missing
    /// multibase is no key.
    #[test]
    fn keys_by_bare_and_full_id() {
        let doc = json!({
            "id": DID,
            "verificationMethod": [
                {"id": "#atproto", "type": "Multikey", "controller": DID, "publicKeyMultibase": "zQ3shSigning"},
                {"id": format!("{DID}#atproto_kem"), "type": "Multikey", "controller": DID, "publicKeyMultibase": "zDnaeKem"},
                {"id": "#atproto_label", "type": "EcdsaSecp256k1VerificationKey2019", "publicKeyMultibase": "zQ3shLabel"},
            ],
            "service": [{"id": "#atproto_pds", "type": "AtprotoPersonalDataServer", "serviceEndpoint": "https://pds.example/"}],
        });
        let keys = extract(&doc, DID);
        assert_eq!(keys.pds.as_deref(), Some("https://pds.example"));
        assert_eq!(keys.signing.as_deref(), Some("did:key:zQ3shSigning"));
        assert_eq!(keys.kem.as_deref(), Some("did:key:zDnaeKem"));
        assert_eq!(keys.label, None, "not a Multikey");
        let other = json!({"verificationMethod": [{"id": "did:plc:other#atproto", "type": "Multikey", "publicKeyMultibase": "zX"}]});
        assert_eq!(extract(&other, DID).signing, None, "another DID's method");
        let empty = json!({"verificationMethod": [{"id": "#atproto", "type": "Multikey", "publicKeyMultibase": ""}]});
        assert_eq!(extract(&empty, DID), DocKeys::default());
    }
}
