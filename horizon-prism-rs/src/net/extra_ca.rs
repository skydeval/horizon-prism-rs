//! A test-only extra trust root for every outbound TLS client (the HTTP
//! clients and the label streams' connectors).
//!
//! Only a build with the `test-extra-ca` feature reads [`ENV`]: it names a
//! PEM file whose certificates are trusted alongside the webpki roots, for
//! an interop harness whose hosts carry a private CA's certificates. A
//! build without the feature never reads the variable and trusts the
//! webpki roots alone. The address guard is the same in both builds.

use rustls::pki_types::CertificateDer;

/// The variable a `test-extra-ca` build reads the extra CA's PEM path from.
pub const ENV: &str = "APP_TEST_EXTRA_CA_PEM";

/// The extra roots this build trusts: those of [`ENV`]'s file under
/// `test-extra-ca`, read once; none otherwise.
///
/// # Errors
///
/// Under `test-extra-ca`, [`ENV`] names a file that cannot be read or
/// holds no certificate.
#[cfg(feature = "test-extra-ca")]
pub fn extra_roots() -> Result<Vec<CertificateDer<'static>>, String> {
    static ROOTS: std::sync::OnceLock<Result<Vec<CertificateDer<'static>>, String>> = std::sync::OnceLock::new();
    ROOTS
        .get_or_init(|| {
            let roots = roots_from(std::env::var_os(ENV).as_deref().map(std::path::Path::new));
            match &roots {
                Ok(r) if !r.is_empty() => tracing::warn!(
                    event = "test_extra_ca_trusted",
                    count = r.len(),
                    "TEST BUILD (test-extra-ca): every outbound TLS client trusts the CA in APP_TEST_EXTRA_CA_PEM beside the webpki roots; never deploy this binary"
                ),
                Ok(_) => {}
                Err(e) => tracing::error!(event = "test_extra_ca_unreadable", error = %e, "the extra test CA could not be read"),
            }
            roots
        })
        .clone()
}

/// The extra roots this build trusts: none, as it lacks `test-extra-ca`.
///
/// # Errors
///
/// Never.
#[cfg(not(feature = "test-extra-ca"))]
pub fn extra_roots() -> Result<Vec<CertificateDer<'static>>, String> {
    Ok(Vec::new())
}

/// The certificates of the PEM file at `path` under `test-extra-ca`; none
/// when no path is given.
#[cfg(feature = "test-extra-ca")]
fn roots_from(path: Option<&std::path::Path>) -> Result<Vec<CertificateDer<'static>>, String> {
    use rustls::pki_types::pem::PemObject;
    let Some(path) = path else { return Ok(Vec::new()) };
    let pem = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let certs = CertificateDer::pem_slice_iter(&pem).collect::<Result<Vec<_>, _>>().map_err(|e| format!("{}: {e}", path.display()))?;
    if certs.is_empty() {
        return Err(format!("{}: no certificate", path.display()));
    }
    Ok(certs)
}

/// Without `test-extra-ca`, no file is ever trusted.
#[cfg(not(feature = "test-extra-ca"))]
#[cfg_attr(not(test), allow(dead_code))]
fn roots_from(_path: Option<&std::path::Path>) -> Result<Vec<CertificateDer<'static>>, String> {
    Ok(Vec::new())
}

/// The webpki roots, plus [`extra_roots`].
///
/// # Errors
///
/// As [`extra_roots`], or an extra root rustls refuses.
pub fn root_store() -> Result<rustls::RootCertStore, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    for cert in extra_roots()? {
        roots.add(cert).map_err(|e| e.to_string())?;
    }
    Ok(roots)
}

/// `builder` trusting [`extra_roots`] too (reqwest's own TLS keeps the
/// webpki roots).
///
/// # Errors
///
/// As [`extra_roots`], or an extra root reqwest refuses.
pub fn trust_extra(mut builder: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder, String> {
    for cert in extra_roots()? {
        builder = builder.add_root_certificate(reqwest::Certificate::from_der(&cert).map_err(|e| e.to_string())?);
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A throwaway self-signed CA certificate (no key is kept anywhere).
    const TEST_CA: &str = "-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIURrF8YQe1QpQKQIPsw1XP5Ht47EkwCgYIKoZIzj0EAwIw
IjEgMB4GA1UEAwwXaHBycyBleHRyYS1jYSB0ZXN0IHJvb3QwIBcNMjYxMTI3MTkx
OTI3WhgPMjEyNjExMDMxOTE5MjdaMCIxIDAeBgNVBAMMF2hwcnMgZXh0cmEtY2Eg
dGVzdCByb290MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEoCF3M6XQJp6pDzvW
aY4kAPETEfsxJLqWNUk5OPOrtXatc+Dm2nimsW69KQbXNKJwUGSfvxYRCpi/C9T4
4Gtt7aNTMFEwHQYDVR0OBBYEFNTKtRq7BvXDZ7v/7KhZUupUKd5jMB8GA1UdIwQY
MBaAFNTKtRq7BvXDZ7v/7KhZUupUKd5jMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZI
zj0EAwIDSAAwRQIhAJvP77u4qsHPBOq+zvrIhGOb3VgC9sjwc9k7RADCXp1oAiBu
9TjVzVMT7yUOyrEBNZGnq4K9hM+NDDiemht7nkbR1Q==
-----END CERTIFICATE-----
";

    fn ca_file(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("hprs-extra-ca-{name}-{}.pem", std::process::id()));
        std::fs::write(&path, TEST_CA).expect("write the test CA");
        path
    }

    /// A build without `test-extra-ca` (every deploy build) trusts no extra
    /// CA, whatever file it is pointed at, and its clients' code never
    /// reads the variable.
    #[cfg(not(feature = "test-extra-ca"))]
    #[test]
    fn a_default_build_trusts_no_extra_ca() {
        let path = ca_file("default");
        assert!(roots_from(Some(&path)).expect("roots").is_empty());
        assert!(extra_roots().expect("roots").is_empty());
        assert_eq!(root_store().expect("store").len(), webpki_roots::TLS_SERVER_ROOTS.len());
        std::fs::remove_file(path).ok();
        let source = include_str!("extra_ca.rs");
        let read_at = source.find("std::env::var_os(ENV)").expect("the read");
        let gate = source[..read_at].rfind("#[cfg(").expect("a gate");
        assert!(source[gate..read_at].starts_with("#[cfg(feature = \"test-extra-ca\")]"), "the read is gated by the feature");
    }

    /// Under `test-extra-ca`, the file's certificates are trusted.
    #[cfg(feature = "test-extra-ca")]
    #[test]
    fn a_test_build_trusts_the_named_ca() {
        let path = ca_file("feature");
        assert_eq!(roots_from(Some(&path)).expect("roots").len(), 1);
        assert!(roots_from(None).expect("roots").is_empty());
        std::fs::remove_file(path).ok();
    }
}
