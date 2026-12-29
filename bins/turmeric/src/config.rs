//! `turmeric.toml`: the per-deployment configuration every role reads.
//!
//! [`Config::load`] parses, merges the `TURMERIC_*` overrides and validates the
//! whole file, so a `Config` value is always valid. Role-specific tables are
//! added by the tasks that build those roles.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use turmeric_token::decode_key;
use url::Url;

const NATS_URL_ENV: &str = "TURMERIC_NATS_URL";
const NATS_CA_FILE_ENV: &str = "TURMERIC_NATS_CA_FILE";
const NATS_CLIENT_CERT_FILE_ENV: &str = "TURMERIC_NATS_CLIENT_CERT_FILE";
const NATS_CLIENT_KEY_FILE_ENV: &str = "TURMERIC_NATS_CLIENT_KEY_FILE";
const NATS_MAX_BYTES_ENV: &str = "TURMERIC_NATS_MAX_BYTES";
const DEFAULT_NATS_URL: &str = "nats://127.0.0.1:4222";
const DEFAULT_STREAM_REPLICAS: usize = 3;
const DEFAULT_DUPLICATE_WINDOW_SECS: u64 = 86_400;
const DEFAULT_LEGACY_PROBE: bool = true;
const DEFAULT_MAX_AGE_SECS: u64 = 259_200;
/// `nats.max_bytes` when unset: 3 GiB per stream copy.
const DEFAULT_MAX_BYTES: u64 = 3 * 1024 * 1024 * 1024;
/// Storage quota of the `TURMERIC` NATS account, 12 GiB: `max_file` of
/// `TURMERIC` in so/aether `tofu/k8s-platform/events_nats.tf`. The old 3 GiB
/// quota was raised on 2026-12-23. The server reserves each stream's byte limit
/// times its replicas against it.
const NATS_ACCOUNT_QUOTA_BYTES: u64 = 12 * 1024 * 1024 * 1024;
const DEFAULT_LISTEN: &str = "127.0.0.1:8081";
const DEFAULT_API_LISTEN: &str = "127.0.0.1:8082";
const DEFAULT_MAX_RAW_BYTES: usize = 524_288;
const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 4_194_304;
const DEFAULT_MAX_EVENTS_PER_BATCH: usize = 500;
const DEFAULT_MAX_JSON_DEPTH: usize = 32;
const DEFAULT_BODY_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_QUOTA_RETENTION_BYTES: usize = 64 * 1024 * 1024;
const CLICKHOUSE_URL_ENV: &str = "TURMERIC_CLICKHOUSE_URL";
const DEFAULT_CLICKHOUSE_URL: &str = "http://127.0.0.1:8123";
const DEFAULT_CLICKHOUSE_USER: &str = "default";
const CLICKHOUSE_USER_ENV: &str = "TURMERIC_CLICKHOUSE_USER";
const CLICKHOUSE_PASSWORD_ENV: &str = "TURMERIC_CLICKHOUSE_PASSWORD";
const CLICKHOUSE_READERS_ENV: &str = "TURMERIC_CLICKHOUSE_READERS";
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
const DEFAULT_REPLAY_MAX_JSON_DEPTH: usize = turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH;

#[derive(Debug)]
pub struct Config {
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
    /// Required Postgres control plane for every runtime role.
    pub control: ControlConfig,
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
    pub agent_runtime: turmeric_api::agent::Config,
    pub listen: SocketAddr,
    /// Off-peak window for event deletes, minutes from UTC midnight, the end
    /// exclusive. `None` uses the API's 02:00–06:00 default.
    pub erasure_window: Option<(u16, u16)>,
    /// Trusted OIDC / workload Bearer JWT issuers (`[[api.jwt_issuers]]`).
    pub jwt_issuers: Vec<turmeric_api::jwt::JwtIssuerConfig>,
}

/// The deployment ClickHouse endpoint.
///
/// `user` and `password` authenticate the writer (ingest, worker, migrate,
/// bootstrap). They are never a project reader. `readers` is the filesystem
/// path of the aether-mounted project-reader manifest the API role loads;
/// `None` when this process does not serve project queries. A changed file is
/// revalidated before the next project read, so replacement does not require
/// a restart. The path is an operator setting: a query cannot select it.
/// `Debug` redacts `password`.
#[derive(Clone, PartialEq, Eq)]
pub struct ClickhouseConfig {
    pub url: String,
    pub user: String,
    pub password: String,
    pub readers: Option<PathBuf>,
}

impl fmt::Debug for ClickhouseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickhouseConfig")
            .field("url", &self.url)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("readers", &self.readers)
            .finish()
    }
}

/// `[nats]`: the broker every production role connects to.
///
/// The configured URL may carry role credentials. Validation moves userinfo
/// into [`NatsConfig::options`] and keeps `url` credential-free, so every log
/// and error that formats the endpoint is safe.
#[derive(Clone)]
pub struct NatsConfig {
    pub url: String,
    /// Client authentication parsed from the URL userinfo.
    pub options: async_nats::ConnectOptions,
    pub stream_replicas: usize,
    pub duplicate_window_secs: u64,
    pub max_age_secs: u64,
    /// Byte limit of each stream copy. Times `stream_replicas` it is below the
    /// account quota.
    pub max_bytes: i64,
}

impl fmt::Debug for NatsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsConfig")
            .field("url", &self.url)
            .field("stream_replicas", &self.stream_replicas)
            .field("duplicate_window_secs", &self.duplicate_window_secs)
            .field("max_age_secs", &self.max_age_secs)
            .field("max_bytes", &self.max_bytes)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestConfig {
    pub listen: SocketAddr,
    pub max_raw_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_events_per_batch: usize,
    pub max_json_depth: usize,
    /// Accounted bytes of retained quota decisions the ingest process may
    /// hold. Request and replay decisions expire after 48 hours; record
    /// identities at charge day + 3; byte pressure evicts the least recently
    /// used sooner.
    pub quota_retention_bytes: usize,
    pub body_timeout_ms: u64,
    /// Whether this process looks up pre-scoping message ids (spec §7 step 4).
    /// On by default. Off is the downgrade fence: a replica that never claims
    /// a pre-scoping id lets an older release run once the claims expire.
    pub legacy_probe: bool,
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
    pub max_json_depth: usize,
    pub keks: turmeric_protocol::replay::KekMap,
    pub active_kid: String,
}

impl fmt::Debug for ReplayConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplayConfig")
            .field("max_raw_bytes", &self.max_raw_bytes)
            .field("max_decompressed_bytes", &self.max_decompressed_bytes)
            .field("asset_min_bytes", &self.asset_min_bytes)
            .field("max_json_depth", &self.max_json_depth)
            .field("active_kid", &self.active_kid)
            .field("keks", &self.keks.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {source}")]
    Read {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse {path}: {message}")]
    Parse { path: String, message: String },
    #[error("invalid config: {0}")]
    Invalid(String),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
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
    max_json_depth: Option<usize>,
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
    acquire_timeout_secs: Option<u64>,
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
    /// How long a pool connection attempt may wait. `None` keeps the driver's
    /// default; set only by tests that expect an unreachable database.
    pub acquire_timeout: Option<Duration>,
}

impl fmt::Debug for ControlConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlConfig")
            .field("database_url", &"<redacted>")
            .field("acquire_timeout", &self.acquire_timeout)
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
        if raw.acquire_timeout_secs == Some(0) {
            return Err(invalid(
                "control.acquire_timeout_secs must be greater than zero".into(),
            ));
        }
        Ok(Self {
            database_url,
            acquire_timeout: raw.acquire_timeout_secs.map(Duration::from_secs),
        })
    }
}

#[derive(Deserialize, Default)]
struct RawApi {
    #[serde(default)]
    agent_runtime: turmeric_api::agent::Config,
    listen: Option<SocketAddr>,
    /// `"HH:MM-HH:MM"` in UTC. Absent uses the default window.
    erasure_window: Option<String>,
    #[serde(default)]
    jwt_issuers: Vec<turmeric_api::jwt::JwtIssuerConfig>,
}

#[derive(Deserialize, Default)]
struct RawClickhouse {
    url: Option<String>,
    user: Option<String>,
    password: Option<String>,
    readers: Option<PathBuf>,
}

#[derive(Deserialize, Default)]
struct RawNats {
    url: Option<String>,
    ca_file: Option<PathBuf>,
    client_cert_file: Option<PathBuf>,
    client_key_file: Option<PathBuf>,
    stream_replicas: Option<usize>,
    duplicate_window_secs: Option<u64>,
    max_age_secs: Option<u64>,
    max_bytes: Option<u64>,
    /// `TURMERIC_NATS_MAX_BYTES` as set, unparsed, so validation can reject
    /// text that is not a number.
    #[serde(skip)]
    max_bytes_env: Option<String>,
}

#[derive(Deserialize, Default)]
struct RawIngest {
    listen: Option<SocketAddr>,
    max_raw_bytes: Option<usize>,
    max_decompressed_bytes: Option<usize>,
    max_events_per_batch: Option<usize>,
    max_json_depth: Option<usize>,
    body_timeout_ms: Option<u64>,
    quota_retention_bytes: Option<usize>,
    legacy_probe: Option<bool>,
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
            message: parse_error_message(text, &source),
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
            nats: NatsConfig::validate(raw.nats)?,
            clickhouse: ClickhouseConfig::validate(raw.clickhouse)?,
            api: ApiConfig::validate(raw.api)?,
            control: ControlConfig::validate(raw.control.ok_or_else(|| {
                invalid(
                    "[control] is required; set control.database_url or TURMERIC_DATABASE_URL"
                        .into(),
                )
            })?)?,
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
    for (name, path) in [
        (NATS_CA_FILE_ENV, &mut config.nats.ca_file),
        (NATS_CLIENT_CERT_FILE_ENV, &mut config.nats.client_cert_file),
        (NATS_CLIENT_KEY_FILE_ENV, &mut config.nats.client_key_file),
    ] {
        if let Some(value) = env(name) {
            *path = Some(PathBuf::from(value));
        }
    }
    config.nats.max_bytes_env = env(NATS_MAX_BYTES_ENV);
    if let Some(user) = env(CLICKHOUSE_USER_ENV) {
        config.clickhouse.user = Some(user);
    }
    // Present-but-empty is an override, not absence: an empty password is a
    // valid value and must not fall back to the file's password.
    if let Some(password) = env(CLICKHOUSE_PASSWORD_ENV) {
        config.clickhouse.password = Some(password);
    }
    if let Some(readers) = env(CLICKHOUSE_READERS_ENV) {
        config.clickhouse.readers = Some(PathBuf::from(readers));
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
    // The environment supplies the required table's secret URL.
    if let Some(control) = config.control.as_mut()
        && let Some(database_url) = env(DATABASE_URL_ENV)
    {
        control.database_url = Some(database_url);
    }
    if let Some(list) = env(REPLAY_KEKS_ENV) {
        config.replay.keks = list
            .split(',')
            .enumerate()
            .map(|(index, pair)| {
                let label = format!("<malformed entry {}>", index + 1);
                // Only a separator-less entry cannot be decoded; its whole
                // value is the key material, so keep neither half. A kid may
                // be any UTF-8 identifier, including a UUID, up to the format
                // limit, and validation reports only its position.
                let Some((kid, key)) = pair.split_once('=') else {
                    return (label, String::new());
                };
                let kid = kid.trim();
                if kid.is_empty() {
                    return (label, key.trim().to_owned());
                }
                (kid.to_owned(), key.trim().to_owned())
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
        let (url, mut options) =
            Self::validate_url(raw.url.unwrap_or_else(|| DEFAULT_NATS_URL.to_owned()))?;
        let ca_file = Self::validate_tls_path("nats.ca_file", raw.ca_file)?;
        let client_cert_file =
            Self::validate_tls_path("nats.client_cert_file", raw.client_cert_file)?;
        let client_key_file = Self::validate_tls_path("nats.client_key_file", raw.client_key_file)?;
        if client_cert_file.is_some() != client_key_file.is_some() {
            return Err(invalid(
                "nats.client_cert_file and nats.client_key_file must be set together".into(),
            ));
        }
        if ca_file.is_some() || client_cert_file.is_some() {
            options = options.require_tls(true);
        }
        if let Some(ca_file) = ca_file {
            options = options.add_root_certificates(ca_file);
        }
        if let (Some(cert_file), Some(key_file)) = (client_cert_file, client_key_file) {
            options = options.add_client_certificate(cert_file, key_file);
        }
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
        let max_bytes =
            Self::validate_max_bytes(raw.max_bytes, raw.max_bytes_env, stream_replicas)?;
        Ok(Self {
            url,
            options,
            stream_replicas,
            duplicate_window_secs,
            max_age_secs,
            max_bytes,
        })
    }

    /// The environment text wins over the file value. The limit must be at
    /// least 1, and all `replicas` copies together must fit below the account
    /// quota.
    fn validate_max_bytes(
        file: Option<u64>,
        env: Option<String>,
        replicas: usize,
    ) -> Result<i64, ConfigError> {
        let requested = match env {
            Some(text) => text.parse().ok(),
            None => Some(file.unwrap_or(DEFAULT_MAX_BYTES)),
        };
        requested
            .filter(|&bytes: &u64| {
                let reserved = u64::try_from(replicas)
                    .ok()
                    .and_then(|replicas| bytes.checked_mul(replicas));
                bytes > 0 && reserved.is_some_and(|total| total < NATS_ACCOUNT_QUOTA_BYTES)
            })
            .and_then(|bytes| i64::try_from(bytes).ok())
            .ok_or_else(|| {
                invalid(format!(
                    "nats.max_bytes must be a whole number of bytes, at least 1, and \
                     nats.max_bytes times nats.stream_replicas ({replicas}) must be below \
                     {NATS_ACCOUNT_QUOTA_BYTES} bytes (the TURMERIC account quota)"
                ))
            })
    }

    fn validate_tls_path(
        field: &str,
        value: Option<PathBuf>,
    ) -> Result<Option<PathBuf>, ConfigError> {
        match value {
            None => Ok(None),
            Some(path) if path.as_os_str().is_empty() => {
                Err(invalid(format!("{field} must not be empty")))
            }
            Some(path) => Ok(Some(path)),
        }
    }

    fn validate_url(url: String) -> Result<(String, async_nats::ConnectOptions), ConfigError> {
        let mut parsed = Url::parse(&url).map_err(|error| {
            invalid(format!(
                "nats.url must be a valid nats:// or tls:// URL with a host: {error}"
            ))
        })?;
        if !matches!(parsed.scheme(), "nats" | "tls") {
            return Err(invalid(
                "nats.url must use the nats:// or tls:// scheme".into(),
            ));
        }
        if parsed.host_str().is_none() {
            return Err(invalid(
                "nats.url must name a host, optionally with a port".into(),
            ));
        }
        let username = percent_decode(parsed.username());
        let password = parsed.password().map(percent_decode);
        if username.is_empty() && password.is_some() {
            return Err(invalid(
                "nats.url userinfo must name a user before its password".into(),
            ));
        }
        // A tls:// URL must stay TLS after reconnect. async-nats 0.50 treats a
        // discovered connect_urls entry with no scheme as nats:// and only
        // upgrades it when the selected address, the server INFO, or this
        // global option requires TLS, so credentials would otherwise leave in
        // a plaintext CONNECT frame.
        let mut options = async_nats::ConnectOptions::new();
        if parsed.scheme() == "tls" {
            options = options.require_tls(true);
        }
        let options = if username.is_empty() {
            options
        } else if let Some(password) = password {
            options.user_and_password(username, password)
        } else {
            options.token(username)
        };
        parsed
            .set_username("")
            .map_err(|()| invalid("nats.url userinfo could not be removed".into()))?;
        parsed
            .set_password(None)
            .map_err(|()| invalid("nats.url password could not be removed".into()))?;
        parsed.set_path("");
        parsed.set_query(None);
        parsed.set_fragment(None);
        Ok((parsed.to_string(), options))
    }
}

/// Decode the percent escapes a URL uses for userinfo. Invalid escapes stay
/// literal, matching how the URL parser treats them.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (
                bytes.get(index + 1).and_then(|byte| hex_value(*byte)),
                bytes.get(index + 2).and_then(|byte| hex_value(*byte)),
            )
        {
            decoded.push(high << 4 | low);
            index += 3;
            continue;
        }
        decoded.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

impl ApiConfig {
    fn validate(raw: RawApi) -> Result<Self, ConfigError> {
        for issuer in &raw.jwt_issuers {
            issuer.validate().map_err(invalid)?;
        }
        Ok(Self {
            listen: raw.listen.unwrap_or_else(|| {
                DEFAULT_API_LISTEN
                    .parse()
                    .expect("DEFAULT_API_LISTEN is a socket address")
            }),
            erasure_window: raw
                .erasure_window
                .map(|window| parse_window(&window))
                .transpose()?,
            jwt_issuers: raw.jwt_issuers,
            agent_runtime: raw.agent_runtime,
        })
    }
}

/// `"HH:MM-HH:MM"` into minutes from UTC midnight. The two bounds may be
/// equal only when the window is the whole day written as `00:00-00:00`.
fn parse_window(text: &str) -> Result<(u16, u16), ConfigError> {
    let Some((start, end)) = text.split_once('-') else {
        return Err(invalid(format!(
            "api.erasure_window {text:?} must be HH:MM-HH:MM"
        )));
    };
    let start = parse_minute(start)?;
    let end = parse_minute(end)?;
    if start == end && start != 0 {
        return Err(invalid(
            "api.erasure_window must not be empty; use 00:00-00:00 for the whole day".into(),
        ));
    }
    Ok((start, end))
}

fn parse_minute(text: &str) -> Result<u16, ConfigError> {
    let Some((hour, minute)) = text.split_once(':') else {
        return Err(invalid(format!(
            "api.erasure_window time {text:?} must be HH:MM"
        )));
    };
    let hour: u16 = hour
        .parse()
        .ok()
        .filter(|hour| *hour < 24)
        .ok_or_else(|| invalid(format!("api.erasure_window hour {hour:?} is out of range")))?;
    let minute: u16 = minute
        .parse()
        .ok()
        .filter(|minute| *minute < 60)
        .ok_or_else(|| {
            invalid(format!(
                "api.erasure_window minute {minute:?} is out of range"
            ))
        })?;
    Ok(hour * 60 + minute)
}

impl ClickhouseConfig {
    fn validate(raw: RawClickhouse) -> Result<Self, ConfigError> {
        if raw
            .readers
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(invalid(
                "clickhouse.readers must be a non-empty file path".into(),
            ));
        }
        Ok(Self {
            url: Self::validate_url(raw.url.unwrap_or_else(|| DEFAULT_CLICKHOUSE_URL.to_owned()))?,
            user: raw
                .user
                .unwrap_or_else(|| DEFAULT_CLICKHOUSE_USER.to_owned()),
            password: raw.password.unwrap_or_default(),
            readers: raw.readers,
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
            quota_retention_bytes: raw
                .quota_retention_bytes
                .unwrap_or(DEFAULT_QUOTA_RETENTION_BYTES),
            body_timeout_ms: raw.body_timeout_ms.unwrap_or(DEFAULT_BODY_TIMEOUT_MS),
            legacy_probe: raw.legacy_probe.unwrap_or(DEFAULT_LEGACY_PROBE),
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
            (
                "ingest.quota_retention_bytes",
                config.quota_retention_bytes as u64,
            ),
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
        for (index, (kid, b64)) in raw.keks.iter().enumerate() {
            let key = decode_key(b64).map_err(|e| {
                invalid(format!(
                    "replay kek entry {} is not a valid key: {e}",
                    index + 1
                ))
            })?;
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
            max_json_depth: raw.max_json_depth.unwrap_or(DEFAULT_REPLAY_MAX_JSON_DEPTH),
            keks: turmeric_protocol::replay::KekMap::new(keks),
            active_kid: active_kid.trim().to_owned(),
        };
        if config.max_raw_bytes == 0 || config.max_decompressed_bytes == 0 {
            return Err(invalid("replay caps must be at least 1 byte".into()));
        }
        if config.max_json_depth == 0 {
            return Err(invalid("replay.max_json_depth must be at least 1".into()));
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
        Ok(turmeric_protocol::replay_crypto::Kek {
            kid: self.active_kid.clone(),
            key,
        })
    }
}

/// A TOML error's location and cause without the source line, which can hold a
/// credential-bearing value.
fn parse_error_message(text: &str, source: &toml::de::Error) -> String {
    let Some(span) = source.span() else {
        return source.message().to_owned();
    };
    let before = text.get(..span.start).unwrap_or(text);
    let line = before.matches('\n').count() + 1;
    let column = before
        .rsplit('\n')
        .next()
        .map_or(0, |line| line.chars().count())
        + 1;
    format!(
        "line {line}, column {column}: {}",
        sanitize_toml_message(source.message())
    )
}

/// Replace values in a TOML/serde message that can carry credentials. Serde
/// quotes unexpected values in double quotes and wraps an unknown field name
/// in one pair of backticks. That name can itself be a credential-bearing URL,
/// and a backtick inside the name is not escaped, so the field name is
/// everything from the opening backtick to the end of the message.
fn sanitize_toml_message(message: &str) -> String {
    let trimmed = message.trim_start();
    let message = if let Some(rest) = trimmed.strip_prefix("unknown field `") {
        let (_, tail) = rest.rsplit_once('`').unwrap_or((rest, ""));
        let mut redacted = trimmed[.."unknown field ".len()].to_owned();
        redacted.push_str("`<redacted>`");
        redacted.push_str(&sanitize_quoted(tail));
        redacted
    } else {
        sanitize_quoted(message)
    };
    redact_url_userinfo(&message)
}

/// Replace every double-quoted value, and every backtick-quoted value that
/// looks like a URL or userinfo, with `<redacted>`.
fn sanitize_quoted(message: &str) -> String {
    let mut sanitized = String::with_capacity(message.len());
    let mut chars = message.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                sanitized.push('"');
                sanitized.push_str("<redacted>");
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        chars.next();
                    } else if c == '"' {
                        sanitized.push('"');
                        break;
                    }
                }
            }
            '`' => {
                let mut value = String::new();
                for c in chars.by_ref() {
                    if c == '`' {
                        break;
                    }
                    value.push(c);
                }
                sanitized.push('`');
                if value.contains("://") || value.contains('@') {
                    sanitized.push_str("<redacted>");
                } else {
                    sanitized.push_str(&value);
                }
                sanitized.push('`');
            }
            _ => sanitized.push(c),
        }
    }
    sanitized
}

/// A credential can survive a scanner that closed a quote early. Drop any
/// remaining userinfo and any leftover URL-shaped text.
fn redact_url_userinfo(message: &str) -> String {
    let mut sanitized = String::new();
    let mut rest = message;
    while let Some(at) = rest.find('@') {
        let start = rest[..at]
            .rfind(|c: char| c.is_whitespace())
            .map_or(0, |i| {
                rest[..at]
                    .char_indices()
                    .find(|(index, _)| *index > i)
                    .map_or(at, |(index, _)| index)
            });
        sanitized.push_str(&rest[..start]);
        sanitized.push_str("<redacted>");
        rest = &rest[at + 1..];
    }
    sanitized.push_str(rest);
    let mut without_urls = String::with_capacity(sanitized.len());
    let mut rest = sanitized.as_str();
    while let Some(scheme) = rest.find("://") {
        let start = rest[..scheme]
            .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '+' && c != '-' && c != '.')
            .map_or(0, |i| {
                rest[..scheme]
                    .char_indices()
                    .find(|(index, _)| *index > i)
                    .map_or(scheme, |(index, _)| index)
            });
        without_urls.push_str(&rest[..start]);
        without_urls.push_str("<redacted>");
        let after = scheme + 3;
        let end = rest[after..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '`' | '\'' | ',' | ';' | ')'))
            .map_or(rest.len(), |i| after + i);
        rest = &rest[end..];
    }
    without_urls.push_str(rest);
    without_urls
}

fn invalid(message: String) -> ConfigError {
    ConfigError::Invalid(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_table_is_required_even_with_database_environment() {
        let err = Config::load_with_env("", &|name| {
            (name == DATABASE_URL_ENV).then(|| "postgres://localhost/turmeric".into())
        })
        .unwrap_err();
        assert!(err.to_string().contains("[control] is required"), "{err}");
    }

    #[test]
    fn control_requires_postgres_url_and_redacts_secrets() {
        for text in [
            "[control]",
            "[control]\ndatabase_url = 'http://localhost/db'",
        ] {
            assert!(Config::load_with_env(text, &|_| None).is_err());
        }
        let config = Config::load_with_env("[control]", &|name| {
            (name == DATABASE_URL_ENV).then(|| "postgres://user:secret@localhost/db".into())
        })
        .unwrap();
        assert_eq!(
            config.control.database_url,
            "postgres://user:secret@localhost/db"
        );
        assert!(!format!("{config:?}").contains("secret"));
        assert_eq!(config.control.acquire_timeout, None);
    }

    #[test]
    fn control_acquire_timeout_is_optional_and_nonzero() {
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'\nacquire_timeout_secs = 2",
            &|_| None,
        )
        .unwrap();
        assert_eq!(config.control.acquire_timeout, Some(Duration::from_secs(2)));
        assert!(
            Config::load_with_env(
                "[control]\ndatabase_url = 'postgres://localhost/db'\nacquire_timeout_secs = 0",
                &|_| None,
            )
            .is_err()
        );
    }

    #[test]
    fn removed_project_table_is_rejected() {
        assert!(
            Config::load_with_env(
                "[project]\nid = 'dev'\n[control]\ndatabase_url = 'postgres://localhost/db'",
                &|_| None
            )
            .is_err()
        );
    }

    #[test]
    fn zero_retention_and_ingest_caps_are_rejected() {
        for table in [
            "[retention]\nnetwork_days = 0",
            "[ingest]\nmax_raw_bytes = 0",
            "[ingest]\nquota_retention_bytes = 0",
        ] {
            let text = format!("[control]\ndatabase_url = 'postgres://localhost/db'\n{table}");
            assert!(Config::load_with_env(&text, &|_| None).is_err());
        }
    }

    #[test]
    fn legacy_probe_is_on_by_default_and_the_downgrade_fence_can_turn_it_off() {
        let base = "[control]\ndatabase_url = 'postgres://localhost/db'\n";
        let on = Config::load_with_env(base, &|_| None).unwrap();
        assert!(on.ingest.legacy_probe);
        let fenced = format!("{base}[ingest]\nlegacy_probe = false");
        let off = Config::load_with_env(&fenced, &|_| None).unwrap();
        assert!(!off.ingest.legacy_probe);
        let not_a_bool = format!("{base}[ingest]\nlegacy_probe = 0");
        assert!(
            Config::load_with_env(&not_a_bool, &|_| None).is_err(),
            "a non-boolean fence value is a config error"
        );
    }

    #[test]
    fn clickhouse_readers_path_comes_from_the_environment_and_password_is_redacted() {
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'\n[clickhouse]\npassword = 'writer-secret'",
            &|name| (name == CLICKHOUSE_READERS_ENV).then(|| "/etc/turmeric/readers/credentials.json".into()),
        )
        .unwrap();
        assert_eq!(
            config.clickhouse.readers.as_deref(),
            Some(Path::new("/etc/turmeric/readers/credentials.json"))
        );
        assert_eq!(config.clickhouse.password, "writer-secret");
        assert!(!format!("{config:?}").contains("writer-secret"));
        let err = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|name| (name == CLICKHOUSE_READERS_ENV).then(String::new),
        )
        .unwrap_err();
        assert!(err.to_string().contains("clickhouse.readers"), "{err}");
    }

    #[test]
    fn nats_url_credentials_are_split_out_of_the_displayed_url() {
        let credential_url = "nats://sentinel-user:sentinel-password@nats.example.test:4222/tenant?token=sentinel-token#sentinel-fragment";
        let text = format!(
            "[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\nurl = {credential_url:?}"
        );
        let config = Config::load_with_env(&text, &|_| None).unwrap();
        assert!(
            config.nats.url.starts_with("nats://nats.example.test:4222"),
            "{}",
            config.nats.url
        );

        for rendered in [
            config.nats.url.clone(),
            format!("{:?}", config.nats),
            format!("{config:?}"),
        ] {
            for secret in [
                "sentinel-user",
                "sentinel-password",
                "tenant",
                "sentinel-token",
                "sentinel-fragment",
            ] {
                assert!(!rendered.contains(secret), "{rendered}");
            }
        }
    }

    #[test]
    fn a_malformed_replay_kek_entry_does_not_echo_key_material() {
        // No `=` separator, the unpadded blob, one padding `=`, and the two
        // a 32-byte key carries. Only the position may appear in the error.
        let secret = "c2VjcmV0LXJlcGxheS1rZWstbWF0ZXJpYWw";
        for entry in [
            format!("nokid{secret}"),
            secret.to_string(),
            format!("{secret}="),
            format!("{secret}=="),
        ] {
            let err = Config::load_with_env(
                "[control]\ndatabase_url = 'postgres://localhost/db'",
                &|name| match name {
                    REPLAY_KEKS_ENV => Some(entry.clone()),
                    REPLAY_ACTIVE_KID_ENV => Some("active".into()),
                    _ => None,
                },
            )
            .unwrap_err();
            let text = format!("{err} {err:?}");
            assert!(!text.contains(secret), "entry {entry:?} leaked into {text}");
            assert!(
                text.contains("replay kek entry 1"),
                "label missing in {text}"
            );
        }
    }

    #[test]
    fn nats_url_environment_override_is_redacted() {
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|name| {
                (name == NATS_URL_ENV)
                    .then(|| "nats://sentinel-user:sentinel-password@nats.example.test:4222".into())
            },
        )
        .unwrap();
        assert!(
            config.nats.url.starts_with("nats://nats.example.test:4222"),
            "{}",
            config.nats.url
        );
        assert!(!config.nats.url.contains("sentinel"));
        assert!(!format!("{config:?}").contains("sentinel"));
    }

    #[test]
    fn nats_url_errors_name_the_requirement_without_echoing_the_value() {
        for (url, expected) in [
            (
                "nats://sentinel-user:sentinel-password@",
                "valid nats:// or tls:// URL",
            ),
            (
                "http://sentinel-user:sentinel-password@nats.example.test:4222",
                "scheme",
            ),
            ("nats:path-sentinel-password", "host"),
            (
                "nats://:sentinel-password@nats.example.test:4222",
                "userinfo",
            ),
        ] {
            let text = format!(
                "[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\nurl = {url:?}"
            );
            let err = Config::load_with_env(&text, &|_| None).unwrap_err();
            let rendered = err.to_string();
            assert!(!rendered.contains("sentinel"), "{rendered}");
            assert!(rendered.contains(expected), "{rendered}");
        }
    }

    #[test]
    fn tls_url_requires_tls_for_every_connection() {
        for url in [
            "tls://nats.example.test:4222",
            "tls://sentinel-user:sentinel-password@nats.example.test:4222",
            "tls://sentinel-token@nats.example.test:4222",
        ] {
            let text = format!(
                "[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\nurl = {url:?}"
            );
            let config = Config::load_with_env(&text, &|_| None).unwrap();
            assert!(
                config.nats.url.starts_with("tls://nats.example.test:4222"),
                "{}",
                config.nats.url
            );
            assert!(
                format!("{:?}", config.nats.options).contains("\"tls_required\": true"),
                "{:?}",
                config.nats.options
            );
            assert!(!format!("{:?}", config.nats.options).contains("sentinel"));
        }
        let plain = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\nurl = 'nats://nats.example.test:4222'",
            &|_| None,
        )
        .unwrap();
        assert!(format!("{:?}", plain.nats.options).contains("\"tls_required\": false"));
    }

    #[test]
    fn nats_mtls_paths_require_tls_and_validate_pairing() {
        let from_toml = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'\n\
             [nats]\n\
             url = 'nats://nats.example.test:4222'\n\
             ca_file = '/etc/turmeric/nats-tls/ca.crt'\n\
             client_cert_file = '/etc/turmeric/nats-tls/tls.crt'\n\
             client_key_file = '/etc/turmeric/nats-tls/tls.key'",
            &|_| None,
        )
        .unwrap();
        let debug = format!("{:?}", from_toml.nats.options);
        assert!(debug.contains("\"tls_required\": true"), "{debug}");

        let from_env = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|name| match name {
                NATS_CA_FILE_ENV => Some("/etc/turmeric/nats-tls/ca.crt".into()),
                NATS_CLIENT_CERT_FILE_ENV => Some("/etc/turmeric/nats-tls/tls.crt".into()),
                NATS_CLIENT_KEY_FILE_ENV => Some("/etc/turmeric/nats-tls/tls.key".into()),
                _ => None,
            },
        )
        .unwrap();
        let debug = format!("{:?}", from_env.nats.options);
        assert!(debug.contains("\"tls_required\": true"), "{debug}");

        for env_only in [NATS_CLIENT_CERT_FILE_ENV, NATS_CLIENT_KEY_FILE_ENV] {
            let err = Config::load_with_env(
                "[control]\ndatabase_url = 'postgres://localhost/db'",
                &|name| (name == env_only).then(|| "/tmp/file.pem".into()),
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("must be set together"),
                "{env_only}: {err}"
            );
        }

        let empty = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|name| (name == NATS_CA_FILE_ENV).then(String::new),
        )
        .unwrap_err();
        assert!(empty.to_string().contains("nats.ca_file"), "{empty}");
    }

    fn load_nats(nats: &str, max_bytes_env: Option<&str>) -> Result<NatsConfig, ConfigError> {
        let text = format!("[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\n{nats}");
        Config::load_with_env(&text, &|name| {
            max_bytes_env
                .filter(|_| name == NATS_MAX_BYTES_ENV)
                .map(str::to_owned)
        })
        .map(|config| config.nats)
    }

    #[test]
    fn nats_max_bytes_defaults_below_the_account_quota() {
        let nats = load_nats("", None).unwrap();
        assert_eq!(nats.max_bytes, 3_221_225_472);
        assert_eq!(nats.stream_replicas, 3);
        assert!(nats.max_bytes.unsigned_abs() * 3 < 12_884_901_888);
    }

    #[test]
    fn nats_max_bytes_takes_the_environment_over_the_file() {
        let file = "max_bytes = 1000000";
        assert_eq!(load_nats(file, None).unwrap().max_bytes, 1_000_000);
        assert_eq!(
            load_nats(file, Some("2000000")).unwrap().max_bytes,
            2_000_000
        );
    }

    #[test]
    fn nats_max_bytes_rejects_what_cannot_fit_the_account() {
        for (nats, env) in [
            ("max_bytes = 0", None),
            // Three copies of 4 GiB equal the quota exactly.
            ("max_bytes = 4294967296", None),
            ("max_bytes = 5000000000", None),
            // Three copies overflow u64.
            ("max_bytes = 9223372036854775807", None),
            ("", Some("18446744073709551615")),
            ("", Some("0")),
            ("", Some("3GiB")),
            ("", Some("")),
        ] {
            let error = load_nats(nats, env).unwrap_err().to_string();
            for part in ["nats.max_bytes", "(3)", "12884901888"] {
                assert!(error.contains(part), "{nats:?} {env:?}: {error}");
            }
        }
    }

    #[test]
    fn nats_max_bytes_bound_counts_the_configured_replicas() {
        let nats = load_nats("stream_replicas = 1\nmax_bytes = 5000000000", None).unwrap();
        assert_eq!(nats.max_bytes, 5_000_000_000);
    }

    #[test]
    fn nats_userinfo_percent_escapes_are_decoded() {
        assert_eq!(percent_decode("sentinel%40user"), "sentinel@user");
        assert_eq!(percent_decode("p%3Ass%2Fword"), "p:ss/word");
        assert_eq!(percent_decode("100%"), "100%");
    }

    #[test]
    fn toml_parse_errors_omit_the_credential_line() {
        let text = "[control]\ndatabase_url = 'postgres://localhost/db'\n[nats]\nurl = 'nats://sentinel-user:sentinel-password@nats.example.test:4222\n";
        let err = Config::load_with_env(text, &|_| None).unwrap_err();
        let rendered = err.to_string();
        assert!(!rendered.contains("sentinel"), "{rendered}");
        assert!(rendered.contains("line 4"), "{rendered}");
        assert!(rendered.contains("invalid literal string"), "{rendered}");
    }

    #[test]
    fn toml_type_errors_do_not_echo_credential_values() {
        let text = "nats = 'nats://sentinel-user:sentinel-password@nats.example.test:4222'\n[control]\ndatabase_url = 'postgres://localhost/db'";
        let err = Config::load_with_env(text, &|_| None).unwrap_err();
        let rendered = err.to_string();
        assert!(!rendered.contains("sentinel"), "{rendered}");
        assert!(rendered.contains("invalid type"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    #[test]
    fn toml_unknown_field_keys_do_not_echo_credentials() {
        let text = "\"nats://sentinel-user:sentinel-password@nats.example.test:4222\" = 1\n[control]\ndatabase_url = 'postgres://localhost/db'";
        let err = Config::load_with_env(text, &|_| None).unwrap_err();
        let rendered = err.to_string();
        assert!(!rendered.contains("sentinel"), "{rendered}");
        assert!(rendered.contains("unknown field"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    #[test]
    fn toml_unknown_field_keys_with_an_embedded_backtick_do_not_echo_credentials() {
        let text = "\"nats://sentinel-user:before`sentinel-password@nats.example.test:4222\" = 1\n[control]\ndatabase_url = 'postgres://localhost/db'";
        let err = Config::load_with_env(text, &|_| None).unwrap_err();
        let rendered = err.to_string();
        for secret in ["sentinel", "before", "nats.example.test", "4222"] {
            assert!(!rendered.contains(secret), "{rendered}");
        }
        assert!(rendered.contains("unknown field"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    #[test]
    fn erasure_window_defaults_and_parses() {
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|_| None,
        )
        .unwrap();
        assert_eq!(config.api.erasure_window, None);
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'\n[api]\nerasure_window = '22:30-01:00'",
            &|_| None,
        )
        .unwrap();
        assert_eq!(config.api.erasure_window, Some((22 * 60 + 30, 60)));
        for window in ["2am-6am", "24:00-06:00", "02:00-02:00"] {
            let text = format!(
                "[control]\ndatabase_url = 'postgres://localhost/db'\n[api]\nerasure_window = '{window}'"
            );
            assert!(Config::load_with_env(&text, &|_| None).is_err(), "{window}");
        }
    }

    #[test]
    fn a_uuid_replay_kek_id_still_loads() {
        let kid = "123e4567-e89b-12d3-a456-426614174000";
        let key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        let config = Config::load_with_env(
            "[control]\ndatabase_url = 'postgres://localhost/db'",
            &|name| match name {
                REPLAY_KEKS_ENV => Some(format!("{kid}={key}")),
                REPLAY_ACTIVE_KID_ENV => Some(kid.into()),
                _ => None,
            },
        )
        .unwrap();
        assert_eq!(config.replay.unwrap().active_kid, kid);
    }

    #[test]
    fn jwt_issuers_and_agent_grants_parse_and_validate() {
        let toml = r#"
[control]
database_url = "postgres://localhost/db"

[api]
listen = "0.0.0.0:8082"

[[api.jwt_issuers]]
issuer = "https://auth.shdr.ch/realms/aether"
audience = "turmeric"
kind = "oidc_user"
clients = ["meridian-exchange", "turmeric"]
catalog_service_accounts = ["service-account-meridian-exchange"]

[[api.jwt_issuers]]
issuer = "https://daimyo.home.shdr.ch/orgs/personal"
audience = "turmeric"
kind = "workload"
orgs = ["*"]
default_role = "viewer"
default_scopes = ["projects:read", "events:read", "replay:read"]

[api.jwt_issuers.agent_grants."orion-molecule"]
role = "member"
scopes = ["projects:read", "events:read", "query:write"]
"#;
        let config = Config::load_with_env(toml, &|_| None).expect("valid jwt_issuers config");
        assert_eq!(config.api.jwt_issuers.len(), 2);
        assert_eq!(
            config.api.jwt_issuers[0].catalog_service_accounts,
            vec!["service-account-meridian-exchange"]
        );
        let orion = &config.api.jwt_issuers[1].agent_grants["orion-molecule"];
        assert_eq!(orion.role, "member");
        assert_eq!(
            orion.scopes,
            vec!["projects:read", "events:read", "query:write"]
        );

        // Invalid scope is rejected at startup.
        let bad_scope = r#"
[control]
database_url = "postgres://localhost/db"
[[api.jwt_issuers]]
issuer = "https://daimyo.home.shdr.ch/orgs/personal"
audience = "turmeric"
kind = "workload"
default_scopes = ["bogus:scope"]
"#;
        assert!(Config::load_with_env(bad_scope, &|_| None).is_err());

        // bound_claims parses and validates cleanly.
        let with_bound_claims = r#"
[control]
database_url = "postgres://localhost/db"

[[api.jwt_issuers]]
issuer = "https://gitlab.home.shdr.ch"
audience = "turmeric"
kind = "workload"
orgs = ["seven30"]
default_role = "admin"
default_scopes = ["projects:read", "projects:write"]

[api.jwt_issuers.bound_claims]
"project_path" = ["seven30/infra"]
"ref_protected" = ["true"]
"#;
        let parsed =
            Config::load_with_env(with_bound_claims, &|_| None).expect("valid bound_claims config");
        assert_eq!(
            parsed.api.jwt_issuers[0].bound_claims["project_path"],
            vec!["seven30/infra"]
        );
        assert_eq!(
            parsed.api.jwt_issuers[0].bound_claims["ref_protected"],
            vec!["true"]
        );

        let bad_bound = r#"
[control]
database_url = "postgres://localhost/db"

[[api.jwt_issuers]]
issuer = "https://gitlab.home.shdr.ch"
audience = "turmeric"
kind = "workload"

[api.jwt_issuers.bound_claims]
"project_path" = []
"#;
        assert!(Config::load_with_env(bad_bound, &|_| None).is_err());
    }
}
