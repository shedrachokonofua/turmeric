//! `turmeric.toml`: the per-deployment configuration every role reads.
//!
//! [`Config::load`] parses, merges the `TURMERIC_*` overrides and validates the
//! whole file, so a `Config` value is always valid. Role-specific tables are
//! added by the tasks that build those roles.

use std::collections::BTreeMap;
use std::fmt;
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
const DEFAULT_TOKEN_TTL_SECS: u32 = 3600;
const DEFAULT_EDGE_CONFIG_MAX_AGE_SECS: u32 = 60;
const DEFAULT_REMOTE_CONFIG_VERSION: u32 = 1;
const DEFAULT_SAMPLE_RATE: f64 = 1.0;
const DEFAULT_FLUSH_INTERVAL_MS: u64 = 3000;

const API_TOKEN_ENV: &str = "TURMERIC_API_TOKEN";
const SIGNING_KEYS_ENV: &str = "TURMERIC_SIGNING_KEYS";
const ACTIVE_KID_ENV: &str = "TURMERIC_ACTIVE_KID";
const EDGE_CREDENTIALS_ENV: &str = "TURMERIC_EDGE_CREDENTIALS";
const CLICKHOUSE_USER_ENV: &str = "TURMERIC_CLICKHOUSE_USER";
const CLICKHOUSE_PASSWORD_ENV: &str = "TURMERIC_CLICKHOUSE_PASSWORD";
const DATABASE_URL_ENV: &str = "TURMERIC_DATABASE_URL";
const S3_ENDPOINT_ENV: &str = "TURMERIC_S3_ENDPOINT";
const S3_BUCKET_ENV: &str = "TURMERIC_S3_BUCKET";
const S3_REGION_ENV: &str = "TURMERIC_S3_REGION";

const S3_ACCESS_KEY_ID_ENV: &str = "TURMERIC_S3_ACCESS_KEY_ID";
const S3_SECRET_ACCESS_KEY_ENV: &str = "TURMERIC_S3_SECRET_ACCESS_KEY";
const REPLAY_KEKS_ENV: &str = "TURMERIC_REPLAY_KEKS";
const REPLAY_ACTIVE_KID_ENV: &str = "TURMERIC_REPLAY_ACTIVE_KID";
/// A replay chunk carries a DOM snapshot, so its decompressed cap is above
/// the batch cap. The raw cap stays the batch cap: both ride the same body.
const DEFAULT_REPLAY_MAX_DECOMPRESSED_BYTES: usize = 8 * 1024 * 1024;
const DEFAULT_REPLAY_ASSET_MIN_BYTES: usize = 256;
const MIN_CREDENTIAL_LEN: usize = 16;

/// How the edge starts sessions before the browser consents.
///
/// The consent contract has exactly two entry points: no `turmeric_consent`
/// cookie means undecided (or a cookieless browser) and analytics is off;
/// a cookie granting `analytics` turns full mode on for that session. A cookie
/// that names only `none` or other features, or analytics without the cookie,
/// never enables injection. There is no opt-out mode and no cookieless full
/// mode, even in dev and e2e.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsentMode {
    OptIn,
    Full,
}

impl ConsentMode {
    /// The wire string the edge config endpoint ships.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OptIn => "opt_in",
            Self::Full => "full",
        }
    }
}

#[derive(Debug)]
pub struct Config {
    pub project: ProjectConfig,
    pub retention: RetentionConfig,
    pub nats: NatsConfig,
    pub ingest: IngestConfig,
    pub clickhouse: ClickhouseConfig,
    pub api: ApiConfig,
    /// None when the deployment stores no objects; every role that reads or
    /// writes replay chunks, assets or sourcemaps requires it at startup.
    pub object_storage: Option<ObjectStorageConfig>,
    /// Replay caps and KEKs. `None` when no KEK is configured: the chunk
    /// endpoint then refuses every upload instead of storing it in the clear.
    pub replay: Option<ReplayConfig>,
    /// `None` when the file has no `[control]` table: the edge config endpoint
    /// then keeps serving the static project from this file.
    pub control: Option<ControlConfig>,
}

#[derive(Debug, Deserialize)]
pub struct RetentionConfig {
    #[serde(default = "default_network_days")]
    pub network_days: u32,
}

fn default_network_days() -> u32 {
    30
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            network_days: default_network_days(),
        }
    }
}

/// `[object_storage]`: an S3-compatible endpoint (Ceph RGW in production,
/// MinIO in CI and dev).
///
/// The table carries connection settings only. Credentials come from
/// `TURMERIC_S3_ACCESS_KEY_ID` and `TURMERIC_S3_SECRET_ACCESS_KEY`, so a
/// `turmeric.toml` in a ConfigMap never holds a secret (spec §19).
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectStorageConfig {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub path_style: bool,
}

impl fmt::Debug for ObjectStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("path_style", &self.path_style)
            .field("access_key_id", &"<redacted>")
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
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

/// `[replay]`: caps for one chunk and the project KEKs that wrap session DEKs.
///
/// KEKs come from `TURMERIC_REPLAY_KEKS` and `TURMERIC_REPLAY_ACTIVE_KID`, the
/// same shape as the signing keys, so a `turmeric.toml` in a ConfigMap never
/// holds one (spec §19). `None` when the deployment stores no replay.
#[derive(Clone, PartialEq, Eq)]
pub struct ReplayConfig {
    pub max_raw_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub asset_min_bytes: usize,
    pub keks: BTreeMap<String, Vec<u8>>,
    pub active_kid: String,
}

impl fmt::Debug for ReplayConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayConfig")
            .field("max_raw_bytes", &self.max_raw_bytes)
            .field("max_decompressed_bytes", &self.max_decompressed_bytes)
            .field("asset_min_bytes", &self.asset_min_bytes)
            .field("active_kid", &self.active_kid)
            .field("keks", &self.keks.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// `tmc1` remote-config policy the edge ships the browser. Signed, so no secret.
#[derive(Debug, Clone, PartialEq)]
pub struct RemoteConfigSettings {
    pub version: u32,
    pub sample_rate: f64,
    pub flush_interval_ms: u64,
    pub autocapture: bool,
    pub canvas: bool,
    pub console: bool,
    pub errors: bool,
    pub frustration: bool,
    pub mask_all_text: bool,
    pub navigation: bool,
    pub network: bool,
    pub network_bodies: bool,
    pub profiling: bool,
    pub replay: bool,
    pub vitals: bool,
}

#[derive(Debug)]
pub struct ProjectConfig {
    pub id: String,
    pub allowed_origins: Vec<String>,
    pub active_kid: Option<String>,
    pub signing_keys: BTreeMap<String, Vec<u8>>,
    pub retention_days: u32,
    /// None only before `Config::load` validation: the field is required at load.
    pub api_token: Option<String>,
    pub edge_credentials: Vec<String>,
    pub token_ttl_secs: u32,
    pub edge_config_max_age_secs: u32,
    pub consent_mode: ConsentMode,
    pub remote_config: RemoteConfigSettings,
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
    retention: RetentionConfig,
    #[serde(default)]
    nats: RawNats,
    #[serde(default)]
    ingest: RawIngest,
    #[serde(default)]
    clickhouse: RawClickhouse,
    #[serde(default)]
    api: RawApi,
    object_storage: Option<RawObjectStorage>,
    control: Option<RawControl>,
    #[serde(default)]
    replay: RawReplay,
}
#[derive(Deserialize, Default)]
struct RawReplay {
    max_raw_bytes: Option<usize>,
    max_decompressed_bytes: Option<usize>,
    asset_min_bytes: Option<usize>,
    /// Skipped by serde: a `[replay]` table in a file cannot carry KEKs, and
    /// `apply_env` is the only writer.
    #[serde(skip)]
    keks: BTreeMap<String, String>,
    #[serde(skip)]
    active_kid: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawObjectStorage {
    endpoint: Option<String>,
    bucket: Option<String>,
    region: Option<String>,
    path_style: Option<bool>,
    /// Skipped by serde: a `[object_storage]` table in a file cannot carry
    /// credentials, and `apply_env` is the only writer.
    #[serde(skip)]
    access_key_id: Option<String>,
    #[serde(skip)]
    secret_access_key: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawControl {
    database_url: Option<String>,
}

/// `[control]`: the Postgres database holding orgs, projects, edge
/// credentials and signing keys.
///
/// The URL may come from `TURMERIC_DATABASE_URL` instead of the file, so a
/// chart's ConfigMap never carries the password. Its `Debug` redacts the URL
/// because a URL can hold one.
#[derive(Clone, PartialEq, Eq)]
pub struct ControlConfig {
    pub database_url: String,
}

impl fmt::Debug for ControlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlConfig")
            .field("database_url", &"<redacted>")
            .finish()
    }
}

impl ControlConfig {
    fn validate(raw: RawControl) -> Result<Self, ConfigError> {
        let Some(database_url) = raw.database_url.filter(|url| !url.is_empty()) else {
            return Err(invalid(
                "control.database_url must be set in [control] or TURMERIC_DATABASE_URL".into(),
            ));
        };
        if !Url::parse(&database_url)
            .is_ok_and(|url| matches!(url.scheme(), "postgres" | "postgresql"))
        {
            return Err(invalid(
                "control.database_url must be a postgres:// or postgresql:// URL".into(),
            ));
        }
        Ok(Self { database_url })
    }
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
    api_token: Option<String>,
    retention_days: Option<u32>,
    active_kid: Option<String>,
    #[serde(default)]
    signing_keys: BTreeMap<String, String>,
    edge_credentials: Option<Vec<String>>,
    token_ttl_secs: Option<u32>,
    edge_config_max_age_secs: Option<u32>,
    consent: Option<RawConsent>,
    remote_config: Option<RawRemoteConfig>,
}

#[derive(Deserialize, Default)]
struct RawConsent {
    mode: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawRemoteConfig {
    version: Option<u32>,
    sample_rate: Option<f64>,
    flush_interval_ms: Option<u64>,
    autocapture: Option<bool>,
    canvas: Option<bool>,
    console: Option<bool>,
    errors: Option<bool>,
    frustration: Option<bool>,
    mask_all_text: Option<bool>,
    navigation: Option<bool>,
    network: Option<bool>,
    network_bodies: Option<bool>,
    profiling: Option<bool>,
    replay: Option<bool>,
    vitals: Option<bool>,
}

impl Config {
    /// `TURMERIC_*` variables override secrets and endpoints from the file, so
    /// one deployment file serves hosts that reach NATS at different addresses
    /// and the chart can keep secrets out of its ConfigMap. Overrides are placed
    /// on the raw table fields, so `ConfigError` covers every source of an
    /// invalid value and [`Config::from_raw`] is the single path producing a
    /// valid [`Config`].
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.display().to_string(),
            source,
        })?;
        let var = |name: &str| std::env::var(name).ok();
        Self::load_with_env(&text, &var)
    }

    /// The `std::env` seam [`load`] runs through: edition 2024 makes
    /// `std::env::set_var` unsafe, so tests inject the overrides instead.
    pub fn load_with_env(
        text: &str,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let mut raw: RawConfig = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: "config".to_owned(),
            source,
        })?;
        apply_env(&mut raw, env);
        Self::from_raw(raw)
    }

    fn from_raw(raw: RawConfig) -> Result<Self, ConfigError> {
        if raw.retention.network_days == 0 {
            return Err(invalid("retention.network_days must be at least 1".into()));
        }
        let ingest = IngestConfig::validate(raw.ingest)?;
        Ok(Self {
            retention: raw.retention,
            project: ProjectConfig::validate(raw.project)?,
            nats: NatsConfig::validate(raw.nats)?,
            clickhouse: ClickhouseConfig::validate(raw.clickhouse)?,
            api: ApiConfig::validate(raw.api),
            control: raw.control.map(ControlConfig::validate).transpose()?,
            object_storage: raw
                .object_storage
                .map(ObjectStorageConfig::validate)
                .transpose()?,
            replay: ReplayConfig::validate(raw.replay, &ingest)?,
            ingest,
        })
    }
}

/// Applies the operator-facing overrides. A variable that presents in the
/// environment replaces the raw field inline; one that is absent keeps the
/// file value. Values are only parsed, not validated here, so an invalid
/// override fails validation with the same message a bad file value gets.
fn apply_env(config: &mut RawConfig, env: &dyn Fn(&str) -> Option<String>) {
    for (name, url) in [
        (NATS_URL_ENV, &mut config.nats.url),
        (CLICKHOUSE_URL_ENV, &mut config.clickhouse.url),
    ] {
        if let Some(value) = env(name) {
            *url = Some(value);
        }
    }
    if let Some(user) = env(CLICKHOUSE_USER_ENV) {
        config.clickhouse.user = Some(user);
    }
    // Present-but-empty is an override, not absence: an empty password is a
    // valid value and must not fall back to the file's password.
    if let Some(password) = env(CLICKHOUSE_PASSWORD_ENV) {
        config.clickhouse.password = Some(password);
    }
    if let Some(token) = env(API_TOKEN_ENV) {
        config.project.api_token = Some(token);
    }
    if let Some(list) = env(SIGNING_KEYS_ENV) {
        config.project.signing_keys = list
            .split(',')
            .map(|pair| match pair.split_once('=') {
                Some((kid, key)) => (kid.trim().to_owned(), key.trim().to_owned()),
                // No `=`: keep an entry `validate` refuses with the file-value
                // message instead of silently dropping a typo'd key.
                None => (format!("<malformed {pair:?}>"), pair.to_owned()),
            })
            .collect();
    }
    if let Some(kid) = env(ACTIVE_KID_ENV) {
        config.project.active_kid = Some(kid);
    }
    if let Some(list) = env(EDGE_CREDENTIALS_ENV) {
        config.project.edge_credentials = Some(
            list.split(',')
                .filter_map(|entry| {
                    let entry = entry.trim();
                    (!entry.is_empty()).then(|| entry.to_owned())
                })
                .collect(),
        );
    }
    // Object-storage settings are overridden only when the table exists: a
    // deployment that stores no objects must not gain one from stray CI
    // variables.
    if let Some(storage) = config.object_storage.as_mut() {
        for (name, field) in [
            (S3_ENDPOINT_ENV, &mut storage.endpoint),
            (S3_BUCKET_ENV, &mut storage.bucket),
            (S3_REGION_ENV, &mut storage.region),
        ] {
            if let Some(value) = env(name) {
                *field = Some(value);
            }
        }
        storage.access_key_id = env(S3_ACCESS_KEY_ID_ENV);
        storage.secret_access_key = env(S3_SECRET_ACCESS_KEY_ENV);
    }
    // Like object storage, the database is enabled by its table: a stray
    // `TURMERIC_DATABASE_URL` in CI must not switch the API off the static
    // edge path. Inside a present table it overrides the file's URL.
    if let Some(control) = config.control.as_mut() {
        if let Some(database_url) = env(DATABASE_URL_ENV) {
            control.database_url = Some(database_url);
        }
    }
    if let Some(list) = env(REPLAY_KEKS_ENV) {
        config.replay.keks = list
            .split(',')
            .map(|pair| match pair.split_once('=') {
                Some((kid, key)) => (kid.trim().to_owned(), key.trim().to_owned()),
                None => (format!("<malformed {pair:?}>"), pair.to_owned()),
            })
            .collect();
    }
    if let Some(kid) = env(REPLAY_ACTIVE_KID_ENV) {
        config.replay.active_kid = Some(kid);
    }
}

impl ObjectStorageConfig {
    fn validate(raw: RawObjectStorage) -> Result<Self, ConfigError> {
        let endpoint = raw
            .endpoint
            .ok_or_else(|| invalid("object_storage.endpoint is required".into()))?;
        if !Url::parse(&endpoint).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
            return Err(invalid(format!(
                "object_storage.endpoint {endpoint:?} must be an http:// or https:// URL"
            )));
        }
        let bucket = raw
            .bucket
            .ok_or_else(|| invalid("object_storage.bucket is required".into()))?;
        let bucket_ok = (3..=63).contains(&bucket.len())
            && bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
            && bucket
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && bucket
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric)
            && !bucket.contains("..");
        if !bucket_ok {
            return Err(invalid(format!(
                "object_storage.bucket {bucket:?} must be 3 to 63 characters of lowercase letters, digits, '.' or '-', starting and ending with a letter or digit"
            )));
        }
        let region = raw
            .region
            .ok_or_else(|| invalid("object_storage.region is required".into()))?;
        if !(1..=64).contains(&region.len())
            || !region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(invalid(format!(
                "object_storage.region {region:?} must be 1 to 64 lowercase letters, digits or '-'"
            )));
        }
        let access_key_id = raw
            .access_key_id
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                invalid(format!(
                    "{S3_ACCESS_KEY_ID_ENV} must be set in the environment"
                ))
            })?;
        let secret_access_key = raw
            .secret_access_key
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                invalid(format!(
                    "{S3_SECRET_ACCESS_KEY_ENV} must be set in the environment"
                ))
            })?;
        Ok(Self {
            endpoint,
            bucket,
            region,
            access_key_id,
            secret_access_key,
            path_style: raw.path_style.unwrap_or(true),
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

impl ReplayConfig {
    /// `None` when no KEK is configured: replay is off and the chunk endpoint
    /// refuses uploads. A KEK that is present but not a 32-byte key, or an
    /// active kid that names none of them, is a config error.
    fn validate(raw: RawReplay, ingest: &IngestConfig) -> Result<Option<Self>, ConfigError> {
        if raw.keks.is_empty() {
            return Ok(None);
        }
        let mut keks = BTreeMap::new();
        for (kid, b64) in &raw.keks {
            let key = decode_key(b64)
                .map_err(|e| invalid(format!("replay kek {kid:?} is not a valid key: {e}")))?;
            keks.insert(kid.clone(), key);
        }
        let Some(active_kid) = raw
            .active_kid
            .clone()
            .filter(|kid| !kid.trim().is_empty() && keks.contains_key(kid.trim()))
        else {
            return Err(invalid(format!(
                "replay active kid {:?} is not in TURMERIC_REPLAY_KEKS",
                raw.active_kid.as_deref().unwrap_or("")
            )));
        };
        let config = Self {
            max_raw_bytes: raw.max_raw_bytes.unwrap_or(ingest.max_raw_bytes),
            max_decompressed_bytes: raw
                .max_decompressed_bytes
                .unwrap_or(DEFAULT_REPLAY_MAX_DECOMPRESSED_BYTES),
            asset_min_bytes: raw
                .asset_min_bytes
                .unwrap_or(DEFAULT_REPLAY_ASSET_MIN_BYTES),
            keks,
            active_kid: active_kid.trim().to_owned(),
        };
        if config.max_raw_bytes == 0 || config.max_decompressed_bytes == 0 {
            return Err(invalid("replay caps must be at least 1 byte".into()));
        }
        Ok(Some(config))
    }

    /// The KEK new sessions are wrapped with.
    pub fn active(&self) -> Result<turmeric_protocol::replay_crypto::Kek, ConfigError> {
        let key = self.keks.get(&self.active_kid).ok_or_else(|| {
            invalid(format!(
                "replay active kid {:?} is not configured",
                self.active_kid
            ))
        })?;
        let key: [u8; 32] = key
            .as_slice()
            .try_into()
            .map_err(|_| invalid(format!("replay kek {:?} is not 32 bytes", self.active_kid)))?;
        Ok(turmeric_protocol::replay_crypto::Kek {
            kid: self.active_kid.clone(),
            key,
        })
    }
}

impl ConsentMode {
    fn parse(mode: Option<String>) -> Result<Option<Self>, ConfigError> {
        match mode.as_deref() {
            None => Ok(None),
            Some("opt_in") => Ok(Some(Self::OptIn)),
            Some("full") => Ok(Some(Self::Full)),
            Some(other) => Err(invalid(format!(
                "project.consent.mode {other:?} must be opt_in or full"
            ))),
        }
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
        let Some(api_token) = raw.api_token.filter(|token| !token.is_empty()) else {
            return Err(invalid("project.api_token must not be empty".into()));
        };
        if raw.signing_keys.is_empty() {
            return Err(invalid(
                "project.signing_keys must have at least one key".into(),
            ));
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
        let Some(active_kid) = raw.active_kid.clone().filter(|kid| {
            !kid.trim().is_empty() && {
                let kid = kid.trim();
                signing_keys.contains_key(kid)
            }
        }) else {
            return Err(invalid(format!(
                "project.active_kid {:?} is not in project.signing_keys",
                raw.active_kid.as_deref().unwrap_or("")
            )));
        };
        let active_kid = active_kid.trim().to_owned();
        if raw
            .edge_credentials
            .as_ref()
            .is_some_and(|list| list.iter().any(|entry| entry.len() < MIN_CREDENTIAL_LEN))
        {
            return Err(invalid(
                "project.edge_credentials entries must be at least 16 characters".into(),
            ));
        }
        let token_ttl_secs = raw.token_ttl_secs.unwrap_or(DEFAULT_TOKEN_TTL_SECS);
        if !(10..=86_400).contains(&token_ttl_secs) {
            return Err(invalid(
                "project.token_ttl_secs must be between 10 and 86400".into(),
            ));
        }
        let edge_config_max_age_secs = raw
            .edge_config_max_age_secs
            .unwrap_or(DEFAULT_EDGE_CONFIG_MAX_AGE_SECS);
        if !(1..=3_600).contains(&edge_config_max_age_secs) {
            return Err(invalid(
                "project.edge_config_max_age_secs must be between 1 and 3600".into(),
            ));
        }
        let consent_mode = match ConsentMode::parse(raw.consent.unwrap_or_default().mode)? {
            Some(mode) => mode,
            None => ConsentMode::OptIn,
        };
        let remote_config = RemoteConfigSettings::validate(raw.remote_config.unwrap_or_default())?;
        Ok(Self {
            id: raw.id,
            api_token: Some(api_token),
            allowed_origins: raw.allowed_origins,
            active_kid: Some(active_kid),
            signing_keys,
            retention_days,
            edge_credentials: raw.edge_credentials.unwrap_or_default(),
            token_ttl_secs,
            edge_config_max_age_secs,
            consent_mode,
            remote_config,
        })
    }
}

impl RemoteConfigSettings {
    fn validate(raw: RawRemoteConfig) -> Result<Self, ConfigError> {
        let sample_rate = raw.sample_rate.unwrap_or(DEFAULT_SAMPLE_RATE);
        if !(0.0..=1.0).contains(&sample_rate) {
            return Err(invalid(
                "project.remote_config.sample_rate must be between 0 and 1".into(),
            ));
        }
        let flush_interval_ms = raw.flush_interval_ms.unwrap_or(DEFAULT_FLUSH_INTERVAL_MS);
        if flush_interval_ms < 100 {
            return Err(invalid(
                "project.remote_config.flush_interval_ms must be at least 100".into(),
            ));
        }
        Ok(Self {
            version: raw.version.unwrap_or(DEFAULT_REMOTE_CONFIG_VERSION),
            sample_rate,
            flush_interval_ms,
            autocapture: raw.autocapture.unwrap_or(true),
            canvas: raw.canvas.unwrap_or(false),
            console: raw.console.unwrap_or(true),
            errors: raw.errors.unwrap_or(true),
            frustration: raw.frustration.unwrap_or(true),
            mask_all_text: raw.mask_all_text.unwrap_or(false),
            navigation: raw.navigation.unwrap_or(true),
            network: raw.network.unwrap_or(true),
            network_bodies: raw.network_bodies.unwrap_or(true),
            profiling: raw.profiling.unwrap_or(false),
            replay: raw.replay.unwrap_or(true),
            vitals: raw.vitals.unwrap_or(true),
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

    #[cfg(test)]
    fn parse(text: &str, path: &str) -> Result<Config, ConfigError> {
        let raw: RawConfig = toml::from_str(text).map_err(|source| ConfigError::Parse {
            path: path.to_owned(),
            source,
        })?;
        Config::from_raw(raw)
    }

    fn invalid_message(text: &str) -> String {
        match parse(text, "test.toml") {
            Err(ConfigError::Invalid(msg)) => msg,
            other => panic!("expected Invalid, got {other:?}"),
        }
    }

    fn load_with(pairs: Vec<(&'static str, String)>) -> impl Fn(&str) -> Option<String> {
        move |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.clone())
        }
    }

    /// A file with no project secrets at all: what a chart's ConfigMap holds
    /// when the operator puts everything else in the environment.
    fn secretless() -> String {
        "[project]\nid = \"dev\"\nallowed_origins = [\"http://a.test\"]\n".to_owned()
    }

    /// A key that decodes to exactly 32 bytes: `key()` is the canonical
    /// base64url of `[0u8; 32]`.
    fn env_key() -> String {
        key()
    }

    #[test]
    fn env_supplies_the_project_secrets_an_empty_file_lacks() {
        let env = load_with(vec![
            (API_TOKEN_ENV, "env-api-token".to_owned()),
            (SIGNING_KEYS_ENV, format!("env-k1={}", env_key())),
            (ACTIVE_KID_ENV, "env-k1".to_owned()),
        ]);
        let config = Config::load_with_env(&secretless(), &env).expect("loads");
        assert_eq!(config.project.api_token.as_deref(), Some("env-api-token"));
        assert_eq!(config.project.active_kid.as_deref(), Some("env-k1"));
        assert_eq!(config.project.signing_keys["env-k1"].len(), 32);
    }

    #[test]
    fn env_replaces_credentials_and_overrides_edge_settings() {
        let text = with_tables(
            "[project.consent]\nmode = \"full\"\n\n[project.remote_config]\nversion = 7\nsample_rate = 0.5\n",
        );
        let env = load_with(vec![(
            EDGE_CREDENTIALS_ENV,
            "cred-one-16chars-x ,  cred-two-16chars-y".to_owned(),
        )]);
        let config = Config::load_with_env(&text, &env).expect("loads");
        assert_eq!(
            config.project.edge_credentials,
            vec!["cred-one-16chars-x", "cred-two-16chars-y"],
        );
        assert_eq!(config.project.consent_mode, ConsentMode::Full);
        assert_eq!(config.project.remote_config.version, 7);
        assert_eq!(config.project.remote_config.sample_rate, 0.5);
    }

    #[test]
    fn empty_clickhouse_password_from_env_is_set_but_empty() {
        let text = with_tables("[clickhouse]\npassword = \"file-password\"\n");
        let config = Config::load_with_env(
            &text,
            &load_with(vec![(CLICKHOUSE_PASSWORD_ENV, "".to_owned())]),
        )
        .expect("loads");
        assert_eq!(config.clickhouse.password, "");
    }

    #[test]
    fn edge_and_remote_defaults_match_the_contract() {
        let config = parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t").expect("loads");
        assert!(config.project.edge_credentials.is_empty());
        assert_eq!(config.project.token_ttl_secs, 3600);
        assert_eq!(config.project.edge_config_max_age_secs, 60);
        assert_eq!(config.project.consent_mode, ConsentMode::OptIn);
        assert_eq!(config.project.remote_config.version, 1);
        assert_eq!(config.project.remote_config.sample_rate, 1.0);
        assert_eq!(config.project.remote_config.flush_interval_ms, 3000);
        assert!(config.project.remote_config.autocapture);
        assert!(!config.project.remote_config.canvas);
        assert!(config.project.remote_config.console);
        assert!(config.project.remote_config.errors);
        assert!(config.project.remote_config.frustration);
        assert!(!config.project.remote_config.mask_all_text);
        assert!(config.project.remote_config.navigation);
        assert!(config.project.remote_config.network);
        assert!(config.project.remote_config.network_bodies);
        assert!(!config.project.remote_config.profiling);
        assert!(config.project.remote_config.replay);
        assert!(config.project.remote_config.vitals);
    }

    #[test]
    fn remote_config_parses_every_capture_switch() {
        let text = format!(
            "{}\n[project.remote_config]\nversion = 9\nsample_rate = 0.25\nflush_interval_ms = 2500\nautocapture = false\ncanvas = true\nconsole = false\nerrors = false\nfrustration = false\nmask_all_text = true\nnavigation = false\nnetwork = false\nnetwork_bodies = false\nprofiling = true\nreplay = false\nvitals = false\n",
            project("dev", "\"http://a.test\"", "k1", &key())
        );
        let remote = parse(&text, "test.toml")
            .expect("loads")
            .project
            .remote_config;
        assert_eq!(remote.version, 9);
        assert_eq!(remote.sample_rate, 0.25);
        assert_eq!(remote.flush_interval_ms, 2500);
        assert!(!remote.autocapture);
        assert!(remote.canvas);
        assert!(!remote.console);
        assert!(!remote.errors);
        assert!(!remote.frustration);
        assert!(remote.mask_all_text);
        assert!(!remote.navigation);
        assert!(!remote.network);
        assert!(!remote.network_bodies);
        assert!(remote.profiling);
        assert!(!remote.replay);
        assert!(!remote.vitals);
    }

    #[test]
    fn each_new_range_violation_is_rejected() {
        let into_project = |injection: &str| {
            project("dev", "\"http://a.test\"", "k1", &key())
                .replace("active_kid", &format!("{injection}\nactive_kid"))
        };
        let appended = |table: &str| {
            format!(
                "{}\n{table}",
                project("dev", "\"http://a.test\"", "k1", &key())
            )
        };
        let cases = [
            (into_project("token_ttl_secs = 9"), "token_ttl_secs"),
            (into_project("token_ttl_secs = 86401"), "token_ttl_secs"),
            (
                into_project("edge_config_max_age_secs = 0"),
                "edge_config_max_age_secs",
            ),
            (
                into_project("edge_config_max_age_secs = 3601"),
                "edge_config_max_age_secs",
            ),
            (
                into_project("edge_credentials = [\"short\"]"),
                "edge_credentials",
            ),
            (
                appended("[project.remote_config]\nsample_rate = 1.5"),
                "sample_rate",
            ),
            (
                appended("[project.remote_config]\nsample_rate = -0.5"),
                "sample_rate",
            ),
            (
                appended("[project.remote_config]\nflush_interval_ms = 99"),
                "flush_interval_ms",
            ),
            (
                appended("[project.consent]\nmode = \"opt_out\""),
                "consent.mode",
            ),
        ];
        for (text, needle) in cases {
            let msg = match parse(&text, "test.toml") {
                Err(ConfigError::Invalid(msg)) => msg,
                other => panic!("{needle}: expected Invalid, got {other:?}"),
            };
            assert!(msg.contains(needle), "{needle}: {msg}");
        }
    }

    #[test]
    fn valid_project_loads_with_its_keys() {
        let text = project("dev", "\"http://127.0.0.1:4173\"", "k1", &key());
        let config = parse(&text, "test.toml").expect("loads");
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
        parse(&project("dev", origins, "k1", &key()), "test.toml").expect("loads");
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
        let config = parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t").expect("loads");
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
        let config = parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t").expect("loads");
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

    fn storage_table(extra: &str) -> String {
        with_tables(&format!(
            "[object_storage]\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"turmeric-dev\"\nregion = \"us-east-1\"\n{extra}"
        ))
    }

    fn storage_env(extra: Vec<(&'static str, String)>) -> impl Fn(&str) -> Option<String> {
        let mut pairs = vec![
            (S3_ACCESS_KEY_ID_ENV, "minio".to_owned()),
            (S3_SECRET_ACCESS_KEY_ENV, "minio-secret".to_owned()),
        ];
        pairs.extend(extra);
        load_with(pairs)
    }

    #[test]
    fn object_storage_defaults_to_path_style_and_takes_credentials_from_env() {
        let config =
            Config::load_with_env(&storage_table(""), &storage_env(vec![])).expect("loads");
        let storage = config.object_storage.expect("configured");
        assert_eq!(storage.endpoint, "http://127.0.0.1:9000");
        assert_eq!(storage.bucket, "turmeric-dev");
        assert_eq!(storage.region, "us-east-1");
        assert_eq!(storage.access_key_id, "minio");
        assert_eq!(storage.secret_access_key, "minio-secret");
        assert!(storage.path_style);
    }

    #[test]
    fn file_can_turn_off_path_style_but_cannot_carry_credentials() {
        let config =
            Config::load_with_env(&storage_table("path_style = false\n"), &storage_env(vec![]))
                .expect("loads");
        assert!(!config.object_storage.expect("configured").path_style);

        let text =
            storage_table("access_key_id = \"file-key\"\nsecret_access_key = \"file-secret\"\n");
        let msg = match Config::load_with_env(&text, &load_with(vec![])) {
            Err(ConfigError::Invalid(msg)) => msg,
            other => panic!("expected Invalid, got {other:?}"),
        };
        assert!(msg.contains(S3_ACCESS_KEY_ID_ENV), "{msg}");
    }

    #[test]
    fn missing_object_storage_table_needs_no_credentials() {
        let config = Config::load_with_env(
            &project("dev", "\"http://a.test\"", "k1", &key()),
            &load_with(vec![]),
        )
        .expect("loads");
        assert!(config.object_storage.is_none());
    }

    #[test]
    fn empty_or_missing_storage_credentials_are_rejected() {
        for pairs in [
            vec![(S3_SECRET_ACCESS_KEY_ENV, "secret".to_owned())],
            vec![
                (S3_ACCESS_KEY_ID_ENV, "".to_owned()),
                (S3_SECRET_ACCESS_KEY_ENV, "secret".to_owned()),
            ],
            vec![
                (S3_ACCESS_KEY_ID_ENV, "key".to_owned()),
                (S3_SECRET_ACCESS_KEY_ENV, "".to_owned()),
            ],
        ] {
            let msg = match Config::load_with_env(&storage_table(""), &load_with(pairs)) {
                Err(ConfigError::Invalid(msg)) => msg,
                other => panic!("expected Invalid, got {other:?}"),
            };
            assert!(
                msg.contains(S3_ACCESS_KEY_ID_ENV) || msg.contains(S3_SECRET_ACCESS_KEY_ENV),
                "{msg}"
            );
        }
    }

    #[test]
    fn invalid_object_storage_values_are_rejected() {
        for (table, needle) in [
            (
                storage_table("").replace("http://127.0.0.1:9000", "nats://127.0.0.1:9000"),
                "object_storage.endpoint",
            ),
            (
                storage_table("").replace("turmeric-dev", "Turmeric_Dev"),
                "object_storage.bucket",
            ),
            (
                storage_table("").replace("turmeric-dev", ".."),
                "object_storage.bucket",
            ),
            (
                storage_table("").replace("us-east-1", "US-East-1"),
                "object_storage.region",
            ),
            (
                storage_table("").replace("bucket = \"turmeric-dev\"\n", ""),
                "object_storage.bucket",
            ),
        ] {
            let msg = match Config::load_with_env(&table, &storage_env(vec![])) {
                Err(ConfigError::Invalid(msg)) => msg,
                other => panic!("{needle}: expected Invalid, got {other:?}"),
            };
            assert!(msg.contains(needle), "{needle}: {msg}");
        }
    }

    #[test]
    fn env_overrides_storage_endpoint_bucket_and_region() {
        let config = Config::load_with_env(
            &storage_table(""),
            &storage_env(vec![
                (S3_ENDPOINT_ENV, "http://rgw.test:7480".to_owned()),
                (S3_BUCKET_ENV, "prod-bucket".to_owned()),
                (S3_REGION_ENV, "eu-west-1".to_owned()),
            ]),
        )
        .expect("loads");
        let storage = config.object_storage.expect("configured");
        assert_eq!(storage.endpoint, "http://rgw.test:7480");
        assert_eq!(storage.bucket, "prod-bucket");
        assert_eq!(storage.region, "eu-west-1");
    }

    #[test]
    fn replay_keks_come_from_env_and_caps_default() {
        let kek = format!("rk1={}", env_key());
        let config = Config::load_with_env(
            &secretless(),
            &load_with(vec![
                (API_TOKEN_ENV, "env-api-token".to_owned()),
                (SIGNING_KEYS_ENV, format!("env-k1={}", env_key())),
                (ACTIVE_KID_ENV, "env-k1".to_owned()),
                (REPLAY_KEKS_ENV, kek),
                (REPLAY_ACTIVE_KID_ENV, "rk1".to_owned()),
            ]),
        )
        .expect("loads");
        let replay = config.replay.expect("replay configured");
        assert_eq!(replay.max_raw_bytes, config.ingest.max_raw_bytes);
        assert_eq!(replay.max_decompressed_bytes, 8 * 1024 * 1024);
        assert_eq!(replay.asset_min_bytes, 256);
        assert_eq!(replay.active().unwrap().kid, "rk1");
        assert!(!format!("{replay:?}").contains(&env_key()));
    }

    #[test]
    fn replay_caps_override_and_unknown_active_kid_fails() {
        let secrets = vec![
            (API_TOKEN_ENV, "env-api-token".to_owned()),
            (SIGNING_KEYS_ENV, format!("env-k1={}", env_key())),
            (ACTIVE_KID_ENV, "env-k1".to_owned()),
            (REPLAY_KEKS_ENV, format!("rk1={}", env_key())),
        ];
        let mut missing = secrets.clone();
        missing.push((REPLAY_ACTIVE_KID_ENV, "missing".to_owned()));
        let err = Config::load_with_env(
            &format!("{}\n[replay]\nmax_raw_bytes = 1024\n", secretless()),
            &load_with(missing),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("not in TURMERIC_REPLAY_KEKS"), "{err}");
        let mut present = secrets;
        present.push((REPLAY_ACTIVE_KID_ENV, "rk1".to_owned()));
        let loaded = Config::load_with_env(
            &format!(
                "{}\n[replay]\nmax_raw_bytes = 1024\nmax_decompressed_bytes = 2048\nasset_min_bytes = 64\n",
                secretless()
            ),
            &load_with(present),
        )
        .expect("caps load");
        let replay = loaded.replay.expect("replay");
        assert_eq!(
            (
                replay.max_raw_bytes,
                replay.max_decompressed_bytes,
                replay.asset_min_bytes
            ),
            (1024, 2048, 64)
        );
        assert!(config_without_replay_env().replay.is_none());
    }

    fn config_without_replay_env() -> Config {
        Config::load_with_env(
            &secretless(),
            &load_with(vec![
                (API_TOKEN_ENV, "env-api-token".to_owned()),
                (SIGNING_KEYS_ENV, format!("env-k1={}", env_key())),
                (ACTIVE_KID_ENV, "env-k1".to_owned()),
            ]),
        )
        .expect("loads without replay")
    }

    #[test]
    fn control_table_takes_its_url_from_the_file_then_the_environment() {
        let text = format!(
            "{}\n[control]\ndatabase_url = \"postgres://file/turmeric\"\n",
            project("dev", "\"http://a.test\"", "k1", &key())
        );
        let config = parse(&text, "test.toml").expect("loads");
        assert_eq!(
            config.control.as_ref().expect("control").database_url,
            "postgres://file/turmeric"
        );
        let config = Config::load_with_env(
            &text,
            &load_with(vec![(
                DATABASE_URL_ENV,
                "postgresql://env/turmeric".to_owned(),
            )]),
        )
        .expect("loads with the override");
        assert_eq!(
            config.control.expect("control").database_url,
            "postgresql://env/turmeric"
        );
    }

    #[test]
    fn control_table_without_a_url_needs_the_environment() {
        let text = format!(
            "{}\n[control]\n",
            project("dev", "\"http://a.test\"", "k1", &key())
        );
        let err = invalid_message(&text);
        assert!(err.contains("TURMERIC_DATABASE_URL"), "{err}");
        let config = Config::load_with_env(
            &text,
            &load_with(vec![(
                DATABASE_URL_ENV,
                "postgres://env/turmeric".to_owned(),
            )]),
        )
        .expect("loads from the environment");
        assert!(config.control.is_some());
        assert!(
            parse(&project("dev", "\"http://a.test\"", "k1", &key()), "t")
                .expect("loads")
                .control
                .is_none()
        );
    }

    #[test]
    fn control_url_must_be_postgres_and_is_redacted_from_debug() {
        let text = format!(
            "{}\n[control]\ndatabase_url = \"http://user:hunter2@db/turmeric\"\n",
            project("dev", "\"http://a.test\"", "k1", &key())
        );
        let err = invalid_message(&text);
        assert!(err.contains("postgres://"), "{err}");
        let text = format!(
            "{}\n[control]\ndatabase_url = \"postgres://user:hunter2@db/turmeric\"\n",
            project("dev", "\"http://a.test\"", "k1", &key())
        );
        let config = parse(&text, "test.toml").expect("loads");
        let debug = format!("{config:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
    }
}
