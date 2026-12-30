//! Environments for tests that need a whole configuration.

use super::EnvConfig;

/// An environment for validation; `supervised` and a Farsight token as
/// asked.
pub(crate) fn env_lookup(supervised: bool, farsight: bool) -> impl Fn(&str) -> Option<String> {
    move |var: &str| match var {
        "APP_PUBLIC_HOSTNAME" => Some("prism.example.com".to_string()),
        "APP_DATABASE_URL" => Some("postgres://prism@localhost/prism".to_string()),
        "APP_REDIS_URL" => Some("redis://localhost".to_string()),
        "APP_SERVICE_SIGNING_KEY_HEX" | "APP_CORRELATION_KEY_HEX" | "APP_PRIVATE_CURSOR_KEY_HEX" => Some("11".repeat(32)),
        "APP_SUPERVISED" if supervised => Some("1".to_string()),
        "FARSIGHT_TOKEN" if farsight => Some("token".to_string()),
        _ => None,
    }
}

/// [`env_lookup`]'s environment.
pub(crate) fn env(supervised: bool, farsight: bool) -> EnvConfig {
    EnvConfig::from_lookup(&env_lookup(supervised, farsight)).expect("env")
}
