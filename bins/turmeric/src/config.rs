//! `turmeric.toml`: the per-deployment configuration every role reads.
//!
//! [`Config::load`] parses and validates the whole file, so a `Config` value is
//! always valid. Role-specific tables are added by the tasks that build those
//! roles.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;

use serde::Deserialize;
use turmeric_token::decode_key;
use url::Url;

const DEFAULT_RETENTION_DAYS: u32 = 365;
const NATS_URL_ENV: &str = "TURMERIC_NATS_URL";
const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_STREAM_REPLICAS: usize = 3;
const DEFAULT_DUPLICATE_WINDOW_SECS: u64 = 86_400;
const DEFAULT_MAX_AGE_SECS: u64 = 259_200;
const DEFAULT_LISTEN: &str = "127.0.0.1:8081";
const DEFAULT_API_LISTEN: &str = "127.0.0.1:8082";
const DEFAULT_MAX_RAW_BYTES: usize = 524_288;
const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 4_194_304;
const DEFAULT_MAX_EVENTS_PER_BATCH: usize = 500;
const DEFAULT_MAX_JSON_DEPTH: usize = 32;
const DEFAULT_BODY_TIMEOUT_MS: u64 = 10_000;
const CLICKHOUSE_URL_ENV: &str = "TURMERIC_CLICKHOUSE_URL";
const DEFAULT_CLICKHOUSE_URL: &str = "http://127.0.0.1:8123";
const DEFAULT_CLICKHOUSE_USER: &str = "default";

#[derive(Debug)]
pub struct Config {
    pub project: ProjectConfig,
    pub nats: NatsConfig,
    pub ingest: IngestConfig,
    pub clickhouse: ClickhouseConfig,
    pub api: ApiConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiConfig {
    pub listen: SocketAddr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClickhouseConfig {
    pub url: String,
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsConfig {
    pub url: String,
    pub stream_replicas: usize,
    pub duplicate_window_secs: u64,
    pub max_age_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestConfig {
    pub listen: SocketAddr,
    pub max_raw_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_events_per_batch: usize,
    pub max_json_depth: usize,
    pub body_timeout_ms: u64,
}

#[derive(Debug)]
pub struct ProjectConfig {
    pub id: String,
    pub api_token: String,
    pub allowed_origins: Vec<String>,
    pub active_kid: String,
    pub signing_keys: BTreeMap<String, Vec<u8>>,
    pub retention_days: u32,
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
    #[serde(default)]
    nats: RawNats,
    #[serde(default)]
    ingest: RawIngest,
    #[serde(default)]
    clickhouse: RawClickhouse,
    #[serde(default)]
    api: RawApi,
}

#[derive(Deserialize, Default)]
struct RawApi {
    listen: Option<SocketAddr>,
}

#[derive(Deserialize, Default)]
struct RawClickhouse {
    url: Option<String>,
    user: Option<String>,
    password: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawNats {
    url: Option<String>,
    stream_replicas: Option<usize>,
    duplicate_window_secs: Option<u64>,
    max_age_secs: Option<u64>,
}

#[derive(Deserialize, Default)]
struct RawIngest {
    listen: Option<SocketAddr>,
    max_raw_bytes: Option<usize>,
    max_decompressed_bytes: Option<usize>,
    max_events_per_batch: Option<usize>,
    max_json_depth: Option<usize>,
    body_timeout_ms: Option<u64>,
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
    /// `TURMERIC_NATS_URL` overrides `nats.url` from the file, so one deployment
    /// file serves hosts that reach NATS at different addresses.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.display().to_string(),
            source,
        })?;
        let mut config = Self::parse(&text, &path.display().to_string())?;
        if let Ok(url) = std::env::var(NATS_URL_ENV) {
            config.nats.url = NatsConfig::validate_url(url)?;
        }
        if let Ok(url) = std::env::var(CLICKHOUSE_URL_ENV) {
            config.clickhouse.url = ClickhouseConfig::validate_url(url)?;
        }
        Ok(config)
    }

    fn parse(text: &str, path: &str) -> Result<Self, ConfigError> {
        let raw: RawConfig = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: path.to_owned(),
            source,
        })?;
        Ok(Self {
            project: ProjectConfig::validate(raw.project)?,
            nats: NatsConfig::validate(raw.nats)?,
            ingest: IngestConfig::validate(raw.ingest)?,
            clickhouse: ClickhouseConfig::validate(raw.clickhouse)?,
            api: ApiConfig::validate(raw.api),
        })
    }
}

impl NatsConfig {
    fn validate(raw: RawNats) -> Result<Self, ConfigError> {
        let url = Self::validate_url(raw.url.unwrap_or_else(|| DEFAULT_NATS_URL.to_owned()))?;
        let stream_replicas = raw.stream_replicas.unwrap_or(DEFAULT_STREAM_REPLICAS);
        if stream_replicas < 1 {
            return Err(invalid("nats.stream_replicas must be at least 1".into()));
        }
        let duplicate_window_secs = raw
            .duplicate_window_secs
            .unwrap_or(DEFAULT_DUPLICATE_WINDOW_SECS);
        if duplicate_window_secs < 1 {
            return Err(invalid(
                "nats.duplicate_window_secs must be at least 1".into(),
            ));
        }
        let max_age_secs = raw.max_age_secs.unwrap_or(DEFAULT_MAX_AGE_SECS);
        if max_age_secs < 1 {
            return Err(invalid("nats.max_age_secs must be at least 1".into()));
        }
        Ok(Self {
            url,
            stream_replicas,
            duplicate_window_secs,
            max_age_secs,
        })
    }

    fn validate_url(url: String) -> Result<String, ConfigError> {
        if !Url::parse(&url).is_ok_and(|u| matches!(u.scheme(), "nats" | "tls")) {
            return Err(invalid(format!(
                "nats.url {url:?} must be a nats:// or tls:// URL"
            )));
        }
        Ok(url)
    }
}

impl ApiConfig {
    fn validate(raw: RawApi) -> Self {
        Self {
            listen: raw.listen.unwrap_or_else(|| {
                DEFAULT_API_LISTEN
                    .parse()
                    .expect("DEFAULT_API_LISTEN is a socket address")
            }),
        }
    }
}

impl ClickhouseConfig {
    fn validate(raw: RawClickhouse) -> Result<Self, ConfigError> {
        Ok(Self {
            url: Self::validate_url(raw.url.unwrap_or_else(|| DEFAULT_CLICKHOUSE_URL.to_owned()))?,
            user: raw
                .user
                .unwrap_or_else(|| DEFAULT_CLICKHOUSE_USER.to_owned()),
            password: raw.password.unwrap_or_default(),
        })
    }

    fn validate_url(url: String) -> Result<String, ConfigError> {
        if !Url::parse(&url).is_ok_and(|u| matches!(u.scheme(), "http" | "https")) {
            return Err(invalid(format!(
                "clickhouse.url {url:?} must be an http:// or https:// URL"
            )));
        }
        Ok(url)
    }
}

impl IngestConfig {
    fn validate(raw: RawIngest) -> Result<Self, ConfigError> {
        let listen = match raw.listen {
            Some(addr) => addr,
            None => DEFAULT_LISTEN
                .parse()
                .expect("DEFAULT_LISTEN is a socket address"),
        };
        let config = Self {
            listen,
            max_raw_bytes: raw.max_raw_bytes.unwrap_or(DEFAULT_MAX_RAW_BYTES),
            max_decompressed_bytes: raw
                .max_decompressed_bytes
                .unwrap_or(DEFAULT_MAX_DECOMPRESSED_BYTES),
            max_events_per_batch: raw
                .max_events_per_batch
                .unwrap_or(DEFAULT_MAX_EVENTS_PER_BATCH),
            max_json_depth: raw.max_json_depth.unwrap_or(DEFAULT_MAX_JSON_DEPTH),
            body_timeout_ms: raw.body_timeout_ms.unwrap_or(DEFAULT_BODY_TIMEOUT_MS),
        };
        let positive = [
            ("ingest.max_raw_bytes", config.max_raw_bytes as u64),
            (
                "ingest.max_decompressed_bytes",
                config.max_decompressed_bytes as u64,
            ),
            (
                "ingest.max_events_per_batch",
                config.max_events_per_batch as u64,
            ),
            ("ingest.max_json_depth", config.max_json_depth as u64),
            ("ingest.body_timeout_ms", config.body_timeout_ms),
        ];
        for (name, value) in positive {
            if value < 1 {
                return Err(invalid(format!("{name} must be at least 1")));
            }
        }
        Ok(config)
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
            api_token: raw.api_token,
            allowed_origins: raw.allowed_origins,
            active_kid: raw.active_kid,
            signing_keys,
            retention_days,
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

    fn with_tables(tables: &str) -> String {
        format!(
            "{}\n{tables}",
            project("dev", "\"http://a.test\"", "k1", &key())
        )
    }

    #[test]
    fn nats_and_ingest_tables_default_to_the_spec_values() {
        let config =
            Config::parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t").expect("loads");
        assert_eq!(config.nats.url, "nats://127.0.0.1:4222");
        assert_eq!(config.nats.stream_replicas, 3);
        assert_eq!(config.nats.duplicate_window_secs, 86_400);
        assert_eq!(config.nats.max_age_secs, 259_200);
        assert_eq!(config.ingest.listen.to_string(), "127.0.0.1:8081");
        assert_eq!(config.ingest.max_raw_bytes, 524_288);
        assert_eq!(config.ingest.max_decompressed_bytes, 4_194_304);
        assert_eq!(config.ingest.max_events_per_batch, 500);
        assert_eq!(config.ingest.max_json_depth, 32);
        assert_eq!(config.ingest.body_timeout_ms, 10_000);
    }

    #[test]
    fn nats_url_that_is_not_a_nats_url_is_rejected() {
        let msg = invalid_message(&with_tables("[nats]\nurl = \"http://127.0.0.1:4222\""));
        assert!(msg.contains("nats.url"), "{msg}");
    }

    #[test]
    fn zero_ingest_cap_is_rejected() {
        let msg = invalid_message(&with_tables("[ingest]\nmax_raw_bytes = 0"));
        assert!(msg.contains("ingest.max_raw_bytes"), "{msg}");
    }

    #[test]
    fn clickhouse_table_defaults_to_the_local_server_and_default_user() {
        let config =
            Config::parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t").expect("loads");
        assert_eq!(config.clickhouse.url, "http://127.0.0.1:8123");
        assert_eq!(config.clickhouse.user, "default");
        assert_eq!(config.clickhouse.password, "");
    }

    #[test]
    fn clickhouse_url_that_is_not_http_is_rejected() {
        let msg = invalid_message(&with_tables(
            "[clickhouse]\nurl = \"nats://127.0.0.1:8123\"",
        ));
        assert!(msg.contains("clickhouse.url"), "{msg}");
    }

    #[test]
    fn zero_stream_replicas_is_rejected() {
        let msg = invalid_message(&with_tables("[nats]\nstream_replicas = 0"));
        assert!(msg.contains("nats.stream_replicas"), "{msg}");
    }
}
