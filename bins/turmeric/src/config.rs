//! `turmeric.toml`: the per-deployment configuration every role reads.
//!
//! [`Config::load`] parses and validates the whole file, so a `Config` value is
//! always valid. Role-specific tables are added by the tasks that build those
//! roles.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;
use turmeric_token::decode_key;
use url::Url;

const DEFAULT_RETENTION_DAYS: u32 = 365;

#[derive(Debug)]
pub struct Config {
    pub project: ProjectConfig,
}

#[derive(Debug)]
pub struct ProjectConfig {
    pub id: String,
    pub allowed_origins: Vec<String>,
    pub active_kid: String,
    pub signing_keys: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {source}")]
    Read {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid config: {0}")]
    Invalid(String),
}

#[derive(Deserialize)]
struct RawConfig {
    project: RawProject,
}

#[derive(Deserialize)]
struct RawProject {
    id: String,
    allowed_origins: Vec<String>,
    api_token: String,
    retention_days: Option<u32>,
    active_kid: String,
    signing_keys: BTreeMap<String, String>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.display().to_string(),
            source,
        })?;
        Self::parse(&text, &path.display().to_string())
    }

    fn parse(text: &str, path: &str) -> Result<Self, ConfigError> {
        let raw: RawConfig = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: path.to_owned(),
            source,
        })?;
        Ok(Self {
            project: ProjectConfig::validate(raw.project)?,
        })
    }
}

impl ProjectConfig {
    fn validate(raw: RawProject) -> Result<Self, ConfigError> {
        if !valid_project_id(&raw.id) {
            return Err(invalid(format!(
                "project.id {:?} must match ^[a-z0-9_-]{{1,64}}$",
                raw.id
            )));
        }
        if raw.allowed_origins.is_empty() {
            return Err(invalid("project.allowed_origins must not be empty".into()));
        }
        for origin in &raw.allowed_origins {
            if !valid_origin(origin) {
                return Err(invalid(format!(
                    "project.allowed_origins entry {origin:?} must be scheme://host[:port] as a browser sends it: http or https, lowercase, no trailing slash, default port omitted"
                )));
            }
        }
        if raw.api_token.is_empty() {
            return Err(invalid("project.api_token must not be empty".into()));
        }
        let retention_days = raw.retention_days.unwrap_or(DEFAULT_RETENTION_DAYS);
        if retention_days < 1 {
            return Err(invalid("project.retention_days must be at least 1".into()));
        }
        let mut signing_keys = BTreeMap::new();
        for (kid, b64) in &raw.signing_keys {
            let key = decode_key(b64).map_err(|e| {
                invalid(format!(
                    "project.signing_keys.{kid} is not a valid key: {e}"
                ))
            })?;
            signing_keys.insert(kid.clone(), key);
        }
        if !signing_keys.contains_key(&raw.active_kid) {
            return Err(invalid(format!(
                "project.active_kid {:?} is not in project.signing_keys",
                raw.active_kid
            )));
        }
        Ok(Self {
            id: raw.id,
            allowed_origins: raw.allowed_origins,
            active_kid: raw.active_kid,
            signing_keys,
        })
    }
}

fn invalid(message: String) -> ConfigError {
    ConfigError::Invalid(message)
}

fn valid_project_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

/// Accepts only an http(s) origin that the URL parser serializes back to the
/// same string. A browser sends its serialized origin in the `Origin` header,
/// and token verification is an exact match, so an entry that serializes
/// differently (trailing space, backslash, default or zero-padded port,
/// uppercase) could never match and would mint a token that is unusable.
fn valid_origin(origin: &str) -> bool {
    Url::parse(origin).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https") && url.origin().ascii_serialization() == origin
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> String {
        "BQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQU".to_owned()
    }

    fn project(id: &str, origins: &str, kid: &str, key: &str) -> String {
        format!(
            "[project]\nid = \"{id}\"\nallowed_origins = [{origins}]\napi_token = \"t\"\nactive_kid = \"{kid}\"\n\n[project.signing_keys]\n{kid} = \"{key}\"\n"
        )
    }

    fn invalid_message(text: &str) -> String {
        match Config::parse(text, "test.toml") {
            Err(ConfigError::Invalid(msg)) => msg,
            other => panic!("expected Invalid, got {other:?}"),
        }
    }

    #[test]
    fn valid_project_loads_with_its_keys() {
        let text = project("dev", "\"http://127.0.0.1:4173\"", "k1", &key());
        let config = Config::parse(&text, "test.toml").expect("loads");
        assert_eq!(config.project.id, "dev");
        assert_eq!(config.project.signing_keys["k1"].len(), 32);
    }

    #[test]
    fn project_id_outside_the_subject_safe_charset_is_rejected() {
        let msg = invalid_message(&project("Bad.Id", "\"http://a.test\"", "k1", &key()));
        assert!(msg.contains("project.id"), "{msg}");
    }

    #[test]
    fn empty_allowed_origins_are_rejected() {
        let msg = invalid_message(&project("dev", "", "k1", &key()));
        assert!(msg.contains("allowed_origins must not be empty"), "{msg}");
    }

    #[test]
    fn origin_with_a_path_is_rejected() {
        let msg = invalid_message(&project("dev", "\"http://a.test/app\"", "k1", &key()));
        assert!(msg.contains("scheme://host"), "{msg}");
    }

    #[test]
    fn origins_that_are_not_scheme_host_port_are_rejected() {
        for origin in [
            "http://:80",
            "http://host:",
            "http://host:abc",
            "http://ho[st",
            "http://a.test/",
            "http://u@a.test",
            "http://a.test?x",
            "http://a.test#x",
            "http://a.test ",
            "http://a.te\tst",
            "http://a.test\\evil.test",
            "http://a.test:080",
            "http://a.test:80",
            "https://a.test:443",
            "HTTP://a.test",
            "http://A.test",
            "javascript://a.test",
            "ftp://a.test",
        ] {
            let msg = invalid_message(&project("dev", &format!("'{origin}'"), "k1", &key()));
            assert!(msg.contains("scheme://host"), "{origin}: {msg}");
        }
    }

    #[test]
    fn origins_in_scheme_host_port_form_load() {
        let origins = "\"http://127.0.0.1:4173\", \"http://localhost\", \"http://a.test:8080\", \"http://[::1]:4173\"";
        Config::parse(&project("dev", origins, "k1", &key()), "test.toml").expect("loads");
    }

    #[test]
    fn signing_key_shorter_than_32_bytes_is_rejected() {
        let msg = invalid_message(&project("dev", "\"http://a.test\"", "k1", "AAAA"));
        assert!(msg.contains("k1"), "{msg}");
    }

    #[test]
    fn active_kid_missing_from_signing_keys_is_rejected() {
        let text = project("dev", "\"http://a.test\"", "k9", &key()).replace("k9 = ", "k1 = ");
        let msg = invalid_message(&text);
        assert!(msg.contains("active_kid"), "{msg}");
    }

    #[test]
    fn empty_api_token_is_rejected() {
        let text = project("dev", "\"http://a.test\"", "k1", &key())
            .replace("api_token = \"t\"", "api_token = \"\"");
        let msg = invalid_message(&text);
        assert!(msg.contains("api_token"), "{msg}");
    }

    #[test]
    fn zero_retention_days_is_rejected() {
        let text = project("dev", "\"http://a.test\"", "k1", &key())
            .replace("active_kid", "retention_days = 0\nactive_kid");
        let msg = invalid_message(&text);
        assert!(msg.contains("retention_days"), "{msg}");
    }
}
