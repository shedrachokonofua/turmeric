//! `turmeric`: the single binary behind every Turmeric role (spec §4).
//!
//! Roles (`ingest`, `worker`, `api`, `migrate`, ...) are subcommands added as
//! each is built. Subcommands that need deployment settings read `turmeric.toml`
//! through `--config`; `--help` and `--version` never read it.
#![warn(missing_docs)]

mod config;
mod identity;

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use turmeric_control::{Actor, Control, NewProject, ProjectSettings};
use turmeric_token::{Claims, mint};
use uuid::Uuid;

use crate::config::Config;

const DEFAULT_TTL_SECS: i64 = 86_400;

/// Self-hosted product analytics and session intelligence (docs/spec.md).
#[derive(Parser)]
#[command(name = "turmeric", version, about)]
struct Cli {
    /// Deployment config file.
    #[arg(
        long,
        global = true,
        env = "TURMERIC_CONFIG",
        default_value = "turmeric.toml"
    )]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Operator tools for ingest tokens.
    Token {
        #[command(subcommand)]
        command: TokenCommand,
    },
    /// Serve SDK event batches over HTTP and publish them to NATS JetStream.
    Ingest,
    /// Serve the read API and the embedded UI over ClickHouse.
    Api,
    /// Create the first org, project, signing key or edge credential (spec §4).
    Bootstrap {
        #[command(subcommand)]
        command: BootstrapCommand,
    },
    /// Apply the ClickHouse schema. Safe to run again.
    Migrate,
    /// Write batches from NATS JetStream into ClickHouse until shutdown.
    Worker,
}

#[derive(Subcommand)]
enum TokenCommand {
    /// Print a signed ingest token for one browser origin.
    Mint(MintArgs),
}

#[derive(Args)]
struct MintArgs {
    /// Browser origin the token is valid for; must be in allowed_origins.
    #[arg(long)]
    origin: String,
    /// Session the token is minted in.
    #[arg(long)]
    session_id: String,
    /// Authenticated user to embed in the token.
    #[arg(long)]
    user: Option<String>,
    /// Signing key to use; defaults to project.active_kid.
    #[arg(long)]
    kid: Option<String>,
    /// Token lifetime in seconds.
    #[arg(long, default_value_t = DEFAULT_TTL_SECS)]
    ttl_secs: i64,
}

#[derive(Subcommand)]
enum BootstrapCommand {
    Member {
        #[command(subcommand)]
        command: identity::MemberCommand,
    },
    ApiToken {
        #[command(subcommand)]
        command: identity::ApiTokenCommand,
    },
    Audit {
        #[command(subcommand)]
        command: identity::AuditCommand,
    },
    /// Create an organisation.
    Org {
        #[command(subcommand)]
        command: OrgCommand,
    },
    Project {
        #[command(subcommand)]
        command: ProjectCommand,
    },
    /// Create an edge credential and print its secret once.
    EdgeCredential {
        #[command(subcommand)]
        command: EdgeCredentialCommand,
    },
    /// Rotate the project's active signing key; earlier keys keep verifying.
    SigningKey {
        #[command(subcommand)]
        command: SigningKeyCommand,
    },
    /// Ensure every project's ClickHouse read-only user, row policies, profile
    /// and quota, printing each password once (spec §10).
    ClickhouseSync,
}

#[derive(Subcommand)]
enum OrgCommand {
    /// Create an organisation.
    Create(OrgCreateArgs),
}

#[derive(Subcommand)]
enum ProjectCommand {
    /// Create a project with its origins, settings and first signing key.
    Create(ProjectCreateArgs),
}

#[derive(Subcommand)]
enum EdgeCredentialCommand {
    /// Create an edge credential and print its secret once.
    Create(EdgeCredentialCreateArgs),
}

#[derive(Subcommand)]
enum SigningKeyCommand {
    /// Generate a new active key and retire the previous active one.
    Rotate(SigningKeyRotateArgs),
}

#[derive(Args)]
struct OrgCreateArgs {
    /// Stable organisation identifier, `^[a-z0-9_-]{1,64}$`.
    #[arg(long)]
    slug: String,
    /// Display name; defaults to the slug.
    #[arg(long)]
    name: Option<String>,
}

#[derive(Args)]
struct ProjectCreateArgs {
    /// Organisation slug, as `bootstrap org create` prints it.
    #[arg(long)]
    org: String,
    /// Stable project identifier, `^[a-z0-9_-]{1,64}$`.
    #[arg(long)]
    slug: String,
    /// Display name.
    #[arg(long)]
    name: String,
    /// Browser origin, repeatable. `--origins` is an alias.
    #[arg(long = "origin", alias = "origins", required = true)]
    origins: Vec<String>,
    /// ClickHouse `project_id`; defaults to the slug.
    #[arg(long)]
    ch_project_id: Option<String>,
}

#[derive(Args)]
struct EdgeCredentialCreateArgs {
    /// Project UUID, as `bootstrap project create` prints it.
    #[arg(long)]
    project: Uuid,
    /// Operator-facing credential name.
    #[arg(long, default_value = "default")]
    name: String,
}

#[derive(Args)]
struct SigningKeyRotateArgs {
    /// Project UUID.
    #[arg(long)]
    project: Uuid,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Token {
            command: TokenCommand::Mint(args),
        } => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let token = mint_token(&config, &args, now_unix())?;
            println!("{token}");
            Ok(())
        }
        Command::Ingest => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let _telemetry = init_telemetry("ingest");
            run_ingest(&config)
        }
        Command::Api => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let _telemetry = init_telemetry("api");
            run_api(&config)
        }
        Command::Bootstrap { command } => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let _telemetry = init_telemetry("bootstrap");
            run_bootstrap(&config, command)
        }
        Command::Migrate => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let _telemetry = init_telemetry("migrate");
            run_migrate(&config)
        }
        Command::Worker => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let _telemetry = init_telemetry("worker");
            run_worker(&config)
        }
    }
}

/// Installs JSON stderr logs and, when `OTEL_*` names an endpoint, the OTLP
/// exporters (spec §18). The returned guard flushes them when the role exits.
fn init_telemetry(role: &str) -> turmeric_telemetry::Guard {
    // OTLP constructs its HTTP client before storage can install the TLS provider.
    turmeric_objects::ensure_crypto_provider();
    turmeric_telemetry::init(&turmeric_telemetry::Config::from_env(role))
}

fn run_api(config: &Config) -> Result<()> {
    use std::sync::Arc;
    let keks = config
        .replay
        .as_ref()
        .map(|replay| Arc::new(replay.keks.clone()));
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let settings = turmeric_api::ServeSettings {
                listen: config.api.listen,
                project_id: config.project.id.clone(),
                api_token: config.project.api_token.clone().unwrap_or_default(),
                clickhouse: clickhouse_client(config),
                edge: edge_settings(config).await?,
                objects: object_storage(config)?,
                kek_lookup: keks.map(turmeric_api::replay::kek_lookup),
            };
            turmeric_api::serve(settings, shutdown_signal()).await
        })
}

/// The edge's static project state from the config, plus the control-plane
/// pool when `[control]` is configured. With the pool, the route reads every
/// project field from Postgres; without it, it keeps the static path.
async fn edge_settings(config: &Config) -> Result<turmeric_api::EdgeSettings> {
    use turmeric_ingest::sdk_asset::sdk_asset;

    let project = &config.project;
    let active_key = project
        .active_kid
        .as_ref()
        .and_then(|kid| project.signing_keys.get(kid))
        .cloned()
        .unwrap_or_default();
    let control = match &config.control {
        Some(control) => Some(
            Control::connect(&control.database_url)
                .await
                .context("connecting to the control-plane database")?,
        ),
        None => None,
    };
    Ok(turmeric_api::EdgeSettings {
        credentials: project.edge_credentials.clone(),
        active_kid: project.active_kid.clone().unwrap_or_default(),
        active_key,
        allowed_origins: project.allowed_origins.clone(),
        token_ttl_secs: project.token_ttl_secs,
        max_age_secs: project.edge_config_max_age_secs,
        consent_mode: project.consent_mode.as_str().to_owned(),
        sdk: sdk_asset().map(|asset| (asset.path.clone(), asset.integrity.clone())),
        remote_config_version: project.remote_config.version,
        remote_config: serde_json::json!({
            "autocapture": project.remote_config.autocapture,
            "canvas": project.remote_config.canvas,
            "console": project.remote_config.console,
            "errors": project.remote_config.errors,
            "flush_interval_ms": project.remote_config.flush_interval_ms,
            "frustration": project.remote_config.frustration,
            "mask_all_text": project.remote_config.mask_all_text,
            "navigation": project.remote_config.navigation,
            "network": project.remote_config.network,
            "network_bodies": project.remote_config.network_bodies,
            "profiling": project.remote_config.profiling,
            "replay": project.remote_config.replay,
            "sample_rate": project.remote_config.sample_rate,
            "vitals": project.remote_config.vitals,
        }),
        control,
    })
}

/// Postgres control-plane migrations run before the ClickHouse schema, so the
/// edge config endpoint can read its first rows as soon as the API starts.
fn run_migrate(config: &Config) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            if let Some(control) = &config.control {
                let control = Control::connect(&control.database_url)
                    .await
                    .context("connecting to the control-plane database")?;
                control
                    .migrate()
                    .await
                    .context("applying the Postgres control-plane schema")?;
                tracing::info!(event = "control.migrate", "control-plane schema is current");
            }
            let client = clickhouse_client(config);
            turmeric_store::migrate(&client)
                .await
                .context("applying the ClickHouse schema")
        })
}

/// Runs one operator bootstrap action. Values go to stdout because an edge
/// credential's secret is shown exactly once and must not enter logs.
fn run_bootstrap(config: &Config, command: BootstrapCommand) -> Result<()> {
    let control = config
        .control
        .as_ref()
        .context("bootstrap needs [control] database_url or TURMERIC_DATABASE_URL")?;
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let control = Control::connect(&control.database_url)
                .await
                .context("connecting to the control-plane database")?;
            match command {
                BootstrapCommand::Member { command } => identity::member(&control, command).await?,
                BootstrapCommand::ApiToken { command } => {
                    identity::token(&control, command).await?
                }
                BootstrapCommand::Audit { command } => identity::audit(&control, command).await?,
                BootstrapCommand::Org {
                    command: OrgCommand::Create(args),
                } => {
                    let name = args.name.unwrap_or_else(|| args.slug.clone());
                    let org = control
                        .create_org(&args.slug, &name, &Actor::Platform)
                        .await?;
                    tracing::info!(
                        event = "bootstrap.org.created",
                        org_id = %org.id,
                        slug = %org.slug,
                        "created organisation"
                    );
                    println!("org_id={}", org.id);
                    println!("slug={}", org.slug);
                    println!("name={}", org.name);
                }
                BootstrapCommand::Project {
                    command: ProjectCommand::Create(args),
                } => {
                    let org = control
                        .org_by_slug(&args.org)
                        .await
                        .with_context(|| format!("looking up org {:?}", args.org))?;
                    let ch_project_id = args.ch_project_id.unwrap_or_else(|| args.slug.clone());
                    let created = control
                        .create_project(
                            NewProject {
                                org_id: org.id,
                                slug: args.slug,
                                name: args.name,
                                ch_project_id,
                                origins: args.origins,
                                settings: ProjectSettings::default(),
                            },
                            &Actor::Platform,
                        )
                        .await?;
                    tracing::info!(
                        event = "bootstrap.project.created",
                        project_id = %created.project.id,
                        org_id = %created.project.org_id,
                        slug = %created.project.slug,
                        "created project"
                    );
                    println!("project_id={}", created.project.id);
                    println!("org_id={}", created.project.org_id);
                    println!("slug={}", created.project.slug);
                    println!("ch_project_id={}", created.project.ch_project_id);
                    println!("signing_kid={}", created.signing_key.kid);
                }
                BootstrapCommand::EdgeCredential {
                    command: EdgeCredentialCommand::Create(args),
                } => {
                    let created = control
                        .create_edge_credential(args.project, &args.name, &Actor::Platform)
                        .await?;
                    tracing::info!(
                        event = "bootstrap.edge_credential.created",
                        edge_credential_id = %created.credential.id,
                        project_id = %created.credential.project_id,
                        "created edge credential"
                    );
                    println!("edge_credential_id={}", created.credential.id);
                    println!("project_id={}", created.credential.project_id);
                    println!("secret={}", created.secret);
                }
                BootstrapCommand::SigningKey {
                    command: SigningKeyCommand::Rotate(args),
                } => {
                    let key = control
                        .rotate_signing_key(args.project, &Actor::Platform)
                        .await?;
                    tracing::info!(
                        event = "bootstrap.signing_key.rotated",
                        project_id = %key.project_id,
                        kid = %key.kid,
                        "rotated signing key"
                    );
                    println!("signing_kid={}", key.kid);
                }
                BootstrapCommand::ClickhouseSync => {
                    clickhouse_sync(config, &control).await?;
                }
            }
            Ok(())
        })
}

/// Applies the ClickHouse schema, then ensures every project's read-only user,
/// row policies, profile and quota. The ClickHouse schema runs first so a table
/// added by a migration is enumerated and covered in the same call. Each
/// project's password is printed once; re-running rotates it, so the operator
/// hands the output to aether's secret store (spec §19) rather than a file here.
async fn clickhouse_sync(config: &Config, control: &Control) -> Result<()> {
    let client = clickhouse_client(config);
    turmeric_store::migrate(&client)
        .await
        .context("applying the ClickHouse schema")?;
    let projects = control.all_projects().await.context("listing projects")?;
    for project in &projects {
        let credentials = turmeric_chaccess::ensure_project(&client, project)
            .await
            .with_context(|| format!("provisioning project {}", project.ch_project_id))?;
        tracing::info!(
            event = "bootstrap.clickhouse.synced",
            project_id = %project.id,
            ch_project_id = %project.ch_project_id,
            user = %credentials.user,
            "ensured ClickHouse read-only user"
        );
        println!("project_id={}", project.id);
        println!("ch_project_id={}", project.ch_project_id);
        println!("clickhouse_user={}", credentials.user);
        println!("clickhouse_password={}", credentials.password);
    }
    eprintln!("synced {} project(s)", projects.len());
    Ok(())
}

/// Connects to NATS, makes sure the ingest stream exists with the configured
/// settings, then runs the ClickHouse writer until SIGINT or SIGTERM.
fn run_worker(config: &Config) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let client = async_nats::connect(&config.nats.url)
                .await
                .with_context(|| format!("connecting to NATS at {}", config.nats.url))?;
            let storage = object_storage(config)?;
            if let Some(storage) = &storage {
                storage
                    .verify_bucket()
                    .await
                    .context("verifying the object storage bucket")?;
            }
            let js = async_nats::jetstream::new(client);
            turmeric_ingest::stream::ensure_stream(&js, &stream_settings(config))
                .await
                .context("ensuring the ingest stream")?;
            let symbolicator = std::sync::Arc::new(tokio::sync::Mutex::new(
                turmeric_symbolicate::Symbolicator::new(
                    turmeric_symbolicate::DEFAULT_CACHE_BYTES,
                    turmeric_telemetry::metrics(),
                ),
            ));
            let control = match &config.control {
                Some(control) => Some(Control::connect(&control.database_url).await?),
                None => None,
            };
            let projects = control
                .clone()
                .map(|control| std::sync::Arc::new(turmeric_control::RetentionCache::new(control)));
            let (stop, stopped) = tokio::sync::watch::channel(false);
            let mirror = control.map(|control| {
                let client = clickhouse_client(config);
                tokio::spawn(turmeric_store::definitions::run(
                    control,
                    client,
                    async move {
                        let mut stopped = stopped;
                        let _ = stopped.changed().await;
                    },
                ))
            });
            let result = turmeric_store::writer::run(
                js,
                clickhouse_client(config),
                turmeric_store::writer::WriterSettings {
                    consumer_name: turmeric_protocol::CONSUMER_CH_WRITER.to_owned(),
                    network_days: config.retention.network_days,
                    retention_days: config.project.retention_days,
                    projects,
                    metrics: turmeric_telemetry::metrics(),
                    object_storage: storage,
                    symbolicator,
                },
                shutdown_signal(),
            )
            .await;
            let _ = stop.send(true);
            if let Some(mirror) = mirror {
                mirror.await?;
            }
            result
        })
}

fn clickhouse_client(config: &Config) -> clickhouse::Client {
    turmeric_store::client(
        &config.clickhouse.url,
        &config.clickhouse.user,
        &config.clickhouse.password,
    )
}
/// Builds the object-storage client for roles that store replay chunks,
/// assets or sourcemaps. `None` when the deployment configures no
/// `[object_storage]` table.
fn object_storage(config: &Config) -> Result<Option<turmeric_objects::Storage>> {
    let Some(storage) = &config.object_storage else {
        return Ok(None);
    };
    let storage = turmeric_objects::Storage::new(&turmeric_objects::StorageConfig {
        endpoint: storage.endpoint.clone(),
        bucket: storage.bucket.clone(),
        region: storage.region.clone(),
        path_style: storage.path_style,
        access_key_id: storage.access_key_id.clone(),
        secret_access_key: storage.secret_access_key.clone(),
    })
    .context("configuring object storage")?;
    Ok(Some(storage))
}

fn stream_settings(config: &Config) -> turmeric_ingest::stream::StreamSettings {
    use std::time::Duration;
    turmeric_ingest::stream::StreamSettings {
        replicas: config.nats.stream_replicas,
        duplicate_window: Duration::from_secs(config.nats.duplicate_window_secs),
        max_age: Duration::from_secs(config.nats.max_age_secs),
    }
}

/// Runs the ingest role until SIGINT or SIGTERM. The runtime is built here,
/// not in `main`, so the synchronous subcommands never start one.
fn run_ingest(config: &Config) -> Result<()> {
    let mut settings = ingest_settings(config)?;
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            if let Some(control) = &config.control {
                settings.projects = Some(std::sync::Arc::new(turmeric_control::ProjectCache::new(
                    Control::connect(&control.database_url).await?,
                )));
            }
            turmeric_ingest::serve::serve(settings, shutdown_signal()).await
        })
}

/// Resolves on Ctrl-C or, on Unix, SIGTERM: the signal a supervisor sends
/// before it kills the process. A failed handler leaves the server running
/// with no shutdown path, so installing one is a startup error, not ignored.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("installing the Ctrl-C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing the SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

fn ingest_settings(config: &Config) -> Result<turmeric_ingest::serve::ServeSettings> {
    use std::sync::Arc;
    use std::time::Duration;
    use turmeric_ingest::pipeline::Limits;
    use turmeric_ingest::serve::ServeSettings;
    use turmeric_ingest::stream::StreamSettings;

    let ingest = &config.ingest;
    let objects = object_storage(config)?;
    let replay = match &config.replay {
        Some(replay) => {
            let keks = replay.keks.clone();
            Some(turmeric_ingest::handler::ReplayState {
                limits: turmeric_ingest::replay::ReplayLimits {
                    max_raw_bytes: replay.max_raw_bytes,
                    max_decompressed_bytes: replay.max_decompressed_bytes,
                    asset_min_bytes: replay.asset_min_bytes,
                },
                active: replay.active()?,
                lookup: Arc::new(move |kid: &str| {
                    keks.get(kid).and_then(|key| key.as_slice().try_into().ok())
                }),
            })
        }
        None => None,
    };
    Ok(ServeSettings {
        nats_url: config.nats.url.clone(),
        listen: ingest.listen,
        stream: StreamSettings {
            replicas: config.nats.stream_replicas,
            duplicate_window: Duration::from_secs(config.nats.duplicate_window_secs),
            max_age: Duration::from_secs(config.nats.max_age_secs),
        },
        limits: Limits {
            project_id: config.project.id.clone(),
            allowed_origins: config.project.allowed_origins.clone(),
            max_raw_bytes: ingest.max_raw_bytes,
            max_decompressed_bytes: ingest.max_decompressed_bytes,
            max_events_per_batch: ingest.max_events_per_batch,
            max_json_depth: ingest.max_json_depth,
        },
        body_timeout: Duration::from_millis(ingest.body_timeout_ms),
        keys: config.project.signing_keys.clone(),
        projects: None,
        objects,
        replay,
    })
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Mints a token for `args` against `config`. Pure given `now`, so the CLI
/// output is testable without reading the clock.
fn mint_token(config: &Config, args: &MintArgs, now: i64) -> Result<String> {
    let project = &config.project;
    if !project.allowed_origins.contains(&args.origin) {
        bail!("origin {} is not in project.allowed_origins", args.origin);
    }
    if args.ttl_secs < 1 {
        bail!("--ttl-secs must be at least 1");
    }
    let Some(exp) = now.checked_add(args.ttl_secs) else {
        bail!("--ttl-secs {} overflows the token expiry", args.ttl_secs);
    };
    let kid = args
        .kid
        .clone()
        .unwrap_or_else(|| project.active_kid.clone().unwrap_or_default());
    let Some(key) = project.signing_keys.get(&kid) else {
        bail!("kid {kid} is not in project.signing_keys");
    };
    let claims = Claims {
        kid,
        project: project.id.clone(),
        origin: args.origin.clone(),
        session_id: args.session_id.clone(),
        user: args.user.clone(),
        iat: now,
        exp,
    };
    Ok(mint(&claims, key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    const NOW: i64 = 1_792_454_400;
    const ORIGIN: &str = "http://127.0.0.1:4173";

    fn config() -> Config {
        let key = vec![5u8; 32];
        Config {
            retention: config::RetentionConfig::default(),
            project: config::ProjectConfig {
                id: "dev".into(),
                api_token: Some("dev-api-token".into()),
                allowed_origins: vec![ORIGIN.into()],
                active_kid: Some("k1".into()),
                signing_keys: BTreeMap::from([("k1".into(), key)]),
                retention_days: 365,
                edge_credentials: vec!["dev-edge-credential-0001".into()],
                token_ttl_secs: 3600,
                edge_config_max_age_secs: 60,
                consent_mode: config::ConsentMode::OptIn,
                remote_config: config::RemoteConfigSettings {
                    version: 1,
                    sample_rate: 1.0,
                    flush_interval_ms: 3000,
                    autocapture: true,
                    canvas: false,
                    console: true,
                    errors: true,
                    frustration: true,
                    mask_all_text: false,
                    navigation: true,
                    network: true,
                    network_bodies: true,
                    profiling: false,
                    replay: true,
                    vitals: true,
                },
            },
            nats: config::NatsConfig {
                url: "nats://127.0.0.1:4222".into(),
                stream_replicas: 1,
                duplicate_window_secs: 86_400,
                max_age_secs: 259_200,
            },
            ingest: config::IngestConfig {
                listen: "127.0.0.1:8081".parse().expect("socket address"),
                max_raw_bytes: 524_288,
                max_decompressed_bytes: 4_194_304,
                max_events_per_batch: 500,
                max_json_depth: 32,
                body_timeout_ms: 10_000,
            },
            clickhouse: config::ClickhouseConfig {
                url: "http://127.0.0.1:8123".into(),
                user: "default".into(),
                password: String::new(),
            },
            api: config::ApiConfig {
                listen: "127.0.0.1:8082".parse().expect("socket address"),
            },
            object_storage: None,
            replay: None,
            control: None,
        }
    }

    fn args(origin: &str) -> MintArgs {
        MintArgs {
            origin: origin.into(),
            session_id: "s1".into(),
            user: None,
            kid: None,
            ttl_secs: DEFAULT_TTL_SECS,
        }
    }

    fn lookup(kid: &str) -> Option<Vec<u8>> {
        (kid == "k1").then(|| vec![5u8; 32])
    }

    #[test]
    fn minted_token_verifies_with_the_project_key() {
        let token = mint_token(&config(), &args(ORIGIN), NOW).expect("mints");
        let claims = turmeric_token::verify(&token, &lookup, NOW, Some(ORIGIN)).expect("verifies");
        assert_eq!(claims.project, "dev");
        assert_eq!(claims.session_id, "s1");
        assert_eq!(claims.exp - claims.iat, DEFAULT_TTL_SECS);
    }

    #[test]
    fn ttl_that_overflows_the_expiry_is_refused() {
        let oversized = MintArgs {
            ttl_secs: i64::MAX,
            ..args(ORIGIN)
        };
        let err = mint_token(&config(), &oversized, NOW).unwrap_err();
        assert!(err.to_string().contains("--ttl-secs"), "{err}");
    }

    #[test]
    fn origin_outside_allowed_origins_is_refused() {
        let err = mint_token(&config(), &args("https://evil.example"), NOW).unwrap_err();
        assert!(err.to_string().contains("allowed_origins"), "{err}");
    }
}
