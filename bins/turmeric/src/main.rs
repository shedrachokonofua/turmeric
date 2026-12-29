//! `turmeric`: the single binary behind every Turmeric role (spec §4).
//!
//! Roles (`ingest`, `worker`, `api`, `migrate`, ...) are subcommands added as
//! each is built. Subcommands that need deployment settings read `turmeric.toml`
//! through `--config`; `--help` and `--version` never read it.
#![warn(missing_docs)]

mod clickhouse_sync;
mod config;
mod identity;
mod ux;

use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use turmeric_control::{Actor, Control, NewProject, ProjectSettings};
use turmeric_token::{Claims, mint};
use uuid::Uuid;

use crate::config::Config;

const DEFAULT_TTL_SECS: i64 = 86_400;
const CONNECTING_CONTROL: &str = "connecting to the required Postgres control-plane database";
/// How long `migrate` waits for Postgres, counted from its first attempt.
const MIGRATE_CONNECT_DEADLINE: Duration = Duration::from_secs(60);
const MIGRATE_RETRY_DELAY: Duration = Duration::from_secs(2);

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
    /// Project UUID or globally unique slug.
    #[arg(long)]
    project: String,
    /// Browser origin the token is valid for; must be in allowed_origins.
    #[arg(long)]
    origin: String,
    /// Session the token is minted in.
    #[arg(long)]
    session_id: String,
    /// Authenticated user to embed in the token.
    #[arg(long)]
    user: Option<String>,
    /// Signing key to use; defaults to the active database key.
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
    /// and quota. Existing passwords are preserved; a newly created user's
    /// password is printed once. `--rotate --project` replaces one project's
    /// password instead (spec §10).
    ClickhouseSync {
        /// Rotate one project's reader and restricted-surface passwords instead
        /// of preserving them. Requires `--project`, so a per-project cutover is
        /// always bounded.
        #[arg(long, requires = "project")]
        rotate: bool,
        /// The `ch_project_id` to process; with `--rotate`, the only project
        /// whose credentials are replaced.
        #[arg(long, value_name = "CH_PROJECT_ID")]
        project: Option<String>,
        /// Read, merge and atomically write the versioned mounted reader
        /// document. Without it, new credentials are printed as `key=value`
        /// lines for aether's secret store.
        #[arg(long, value_name = "PATH")]
        manifest: Option<PathBuf>,
        /// Replace an obsolete or unversioned reader document with version 2 by
        /// rotating every selected project's credentials. Requires
        /// `--manifest` and processes every project, because the old document's
        /// passwords cannot be recovered.
        #[arg(long, requires = "manifest")]
        cutover: bool,
        /// Drop ClickHouse surfaces that the new document no longer carries.
        /// Run after the new document is published; omission revokes the
        /// mounted credential immediately but leaves the native objects.
        #[arg(long, requires = "manifest")]
        prune: bool,
        /// Withdraw and stop serving the credentials of restricted surfaces
        /// this provisioner no longer builds — a layout or enforcement revision
        /// change gives the same authority a new username — without
        /// provisioning their replacements. Publishes that withdrawal, and with
        /// `--prune` deletes the withdrawn native surfaces, which frees their
        /// capacity slots. Provisioning and publishing the new layout is a
        /// later run, after the readers that used the withdrawn credential are
        /// quiesced. Restricted reads of a withdrawn authority fail closed
        /// until then, so this is the explicit incompatible-layout cutover of
        /// the runbook, not a routine sync. It conflicts with `--cutover`:
        /// that flag replaces an unreadable or obsolete document with an empty
        /// one, so the withdrawal would publish nothing and provision nothing,
        /// dropping every mounted credential.
        #[arg(long, requires = "manifest", conflicts_with_all = ["rotate", "cutover"])]
        withdraw_stale: bool,
        /// Provision only projects that have no project-reader entry in
        /// `--manifest`, skipping ClickHouse schema migration and existing
        /// readers. Exits without touching ClickHouse or rewriting the file
        /// when every selected project is already present.
        #[arg(long, requires = "manifest", conflicts_with_all = ["rotate", "cutover", "prune", "withdraw_stale"])]
        missing_only: bool,
    },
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
    /// Owner marker when the project or its active key is managed by an IaC tool.
    #[arg(long)]
    managed_by: Option<String>,
}

fn main() -> Result<()> {
    turmeric_objects::ensure_crypto_provider();
    let cli = Cli::parse();
    match cli.command {
        Command::Token {
            command: TokenCommand::Mint(args),
        } => {
            let config = Config::load(&cli.config)
                .with_context(|| format!("loading {}", cli.config.display()))?;
            let token = tokio::runtime::Runtime::new()?.block_on(async {
                mint_token(&connect_control(&config).await?, &args, now_unix()).await
            })?;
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
    let keks = config.replay.as_ref().map(|replay| replay.keks.clone());
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let settings = turmeric_api::ServeSettings {
                listen: config.api.listen,
                clickhouse: clickhouse_client(config),
                readers: project_readers(config)?,
                control: connect_control(config).await?,
                sdk: turmeric_ingest::sdk_asset::sdk_asset()
                    .map(|asset| (asset.path.clone(), asset.integrity.clone())),
                objects: object_storage(config)?,
                kek_lookup: keks.map(|keks| keks.lookup()),
                nats_url: config.nats.url.clone(),
                nats_options: config.nats.options.clone(),
                erasure_window: config.api.erasure_window,
                jwt_issuers: config.api.jwt_issuers.clone(),
                agent_runtime: config.api.agent_runtime.clone(),
            };
            turmeric_api::serve(settings, shutdown_signal()).await
        })
}

async fn connect_control(config: &Config) -> Result<Control> {
    let control = match config.control.acquire_timeout {
        Some(timeout) => {
            Control::connect_with_acquire_timeout(&config.control.database_url, timeout).await
        }
        None => Control::connect(&config.control.database_url).await,
    };
    control.context(CONNECTING_CONTROL)
}

/// A rollout or a node reboot can start `migrate` before Postgres answers, and
/// its Job has no retry of its own. Only connecting is retried: nothing has
/// touched a schema yet.
async fn connect_control_for_migrate(config: &Config) -> Result<Control> {
    let deadline = tokio::time::Instant::now() + MIGRATE_CONNECT_DEADLINE;
    while let Ok(attempt) = tokio::time::timeout_at(deadline, connect_control(config)).await {
        match attempt {
            Err(error)
                if postgres_not_ready(&error)
                    && tokio::time::Instant::now() + MIGRATE_RETRY_DELAY < deadline =>
            {
                tracing::warn!(
                    error = format!("{error:#}"),
                    "Postgres is not ready; retrying"
                );
                tokio::time::sleep(MIGRATE_RETRY_DELAY).await;
            }
            done => return done,
        }
    }
    Err(anyhow::anyhow!(
        "no connection within {} seconds of the first attempt",
        MIGRATE_CONNECT_DEADLINE.as_secs()
    ))
    .context(CONNECTING_CONTROL)
}

/// Whether a failed connection says the server is not serving yet, as opposed
/// to a setting that waiting cannot repair (credentials, database name, TLS).
/// sqlx itself waits out a refused connection and "starting up" replies, then
/// reports them as a pool timeout.
fn postgres_not_ready(error: &anyhow::Error) -> bool {
    use std::io::ErrorKind;
    let Some(turmeric_control::Error::Database(error)) = error.downcast_ref() else {
        return false;
    };
    match error.as_ref() {
        sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Io(io) => matches!(
            io.kind(),
            ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
        ),
        // sqlx has no variant for this; `tests/migrate.rs` pins the wording.
        sqlx::Error::Protocol(message) => message.contains("SSLRequest"),
        _ => false,
    }
}

/// Postgres control-plane migrations run before the ClickHouse schema, so the
/// edge config endpoint can read its first rows as soon as the API starts.
fn run_migrate(config: &Config) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let control = connect_control_for_migrate(config).await?;
            control
                .migrate()
                .await
                .context("applying the Postgres control-plane schema")?;
            let client = clickhouse_client(config);
            turmeric_store::migrate(&client, &control)
                .await
                .context("applying the ClickHouse schema")
        })
}

/// Runs one operator bootstrap action. Values go to stdout because an edge
/// credential's secret is shown exactly once and must not enter logs.
fn run_bootstrap(config: &Config, command: BootstrapCommand) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let control = connect_control(config).await?;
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
                                settings: ProjectSettings {
                                    network_retention_days: config.retention.network_days,
                                    ..ProjectSettings::default()
                                },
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
                    let pre = match args.managed_by {
                        Some(owner) => {
                            turmeric_control::Precondition::unconditional().with_marker(&owner)
                        }
                        None => turmeric_control::Precondition::unconditional(),
                    };
                    let key = control
                        .rotate_signing_key(args.project, None, &pre, &Actor::Platform)
                        .await?;
                    tracing::info!(
                        event = "bootstrap.signing_key.rotated",
                        project_id = %key.project_id,
                        kid = %key.kid,
                        "rotated signing key"
                    );
                    println!("signing_kid={}", key.kid);
                }
                BootstrapCommand::ClickhouseSync {
                    rotate,
                    project,
                    manifest,
                    cutover,
                    prune,
                    withdraw_stale,
                    missing_only,
                } => {
                    clickhouse_sync::run(
                        config,
                        &control,
                        project.as_deref(),
                        manifest.as_deref(),
                        clickhouse_sync::SyncMode {
                            rotate,
                            cutover,
                            prune,
                            withdraw_stale,
                            missing_only,
                        },
                    )
                    .await?;
                }
            }
            Ok(())
        })
}

/// Connects to NATS, makes sure the ingest stream exists with the configured
/// settings, then runs the ClickHouse writer until SIGINT or SIGTERM.
fn run_worker(config: &Config) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let control = connect_control(config).await?;
            let client = config
                .nats
                .options
                .clone()
                .connect(&config.nats.url)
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
            let projects =
                std::sync::Arc::new(turmeric_control::RetentionCache::new(control.clone()));
            let (stop, mut stopped) = tokio::sync::watch::channel(false);
            tokio::spawn(ux::run(control.clone(), clickhouse_client(config)));
            let mirror = tokio::spawn(turmeric_store::definitions::run(
                control,
                clickhouse_client(config),
                async move {
                    let _ = stopped.changed().await;
                },
            ));
            let result = turmeric_store::writer::run(
                js,
                clickhouse_client(config),
                turmeric_store::writer::WriterSettings {
                    consumer_name: turmeric_protocol::CONSUMER_CH_WRITER.to_owned(),
                    project: None,
                    projects,
                    metrics: turmeric_telemetry::metrics(),
                    object_storage: storage,
                    symbolicator,
                },
                shutdown_signal(),
            )
            .await;
            let _ = stop.send(true);
            mirror.await?;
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

/// Loads the API role's project-reader factory from the mounted manifest.
///
/// `None` when no path is configured: project queries then fail closed. The
/// factory revalidates the mounted file when it changes, so credential
/// replacement does not require an API restart. The writer client is not a
/// substitute, and this never calls `ensure_project` or `rotate_password`.
fn project_readers(config: &Config) -> Result<Option<turmeric_chaccess::ReaderFactory>> {
    let Some(path) = &config.clickhouse.readers else {
        return Ok(None);
    };
    let readers =
        turmeric_chaccess::ReaderFactory::mounted(config.clickhouse.url.clone(), path.as_path())
            .with_context(|| {
                format!("loading project-reader credentials from {}", path.display())
            })?;
    tracing::info!(
        event = "api.clickhouse.readers_loaded",
        projects = readers.len(),
        "loaded project-reader credentials"
    );
    Ok(Some(readers))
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
        max_bytes: config.nats.max_bytes,
    }
}

/// Runs the ingest role until SIGINT or SIGTERM. The runtime is built here,
/// not in `main`, so the synchronous subcommands never start one.
fn run_ingest(config: &Config) -> Result<()> {
    // Resolve the required database before opening any ingest dependencies.
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let projects = std::sync::Arc::new(turmeric_control::ProjectCache::new(
                connect_control(config).await?,
            ));
            let settings = ingest_settings(config, projects)?;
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

fn ingest_settings(
    config: &Config,
    projects: std::sync::Arc<turmeric_control::ProjectCache>,
) -> Result<turmeric_ingest::serve::ServeSettings> {
    use std::sync::Arc;
    use std::time::Duration;
    use turmeric_ingest::pipeline::Limits;
    use turmeric_ingest::serve::ServeSettings;

    let ingest = &config.ingest;
    let objects = object_storage(config)?;
    let quota_source = Arc::new(turmeric_store::quota::DatabaseSource {
        control: projects.control(),
        clickhouse: clickhouse_client(config),
    });
    let replay = match &config.replay {
        Some(replay) => Some(turmeric_ingest::handler::ReplayState {
            limits: turmeric_ingest::replay::ReplayLimits {
                max_raw_bytes: replay.max_raw_bytes,
                max_decompressed_bytes: replay.max_decompressed_bytes,
                asset_min_bytes: replay.asset_min_bytes,
                max_json_depth: replay.max_json_depth,
            },
            active: replay.active()?,
            lookup: replay.keks.lookup(),
        }),
        None => None,
    };
    Ok(ServeSettings {
        nats_url: config.nats.url.clone(),
        nats_options: config.nats.options.clone(),
        listen: ingest.listen,
        stream: stream_settings(config),
        limits: Limits {
            max_raw_bytes: ingest.max_raw_bytes,
            max_decompressed_bytes: ingest.max_decompressed_bytes,
            max_events_per_batch: ingest.max_events_per_batch,
            max_json_depth: ingest.max_json_depth,
        },
        body_timeout: Duration::from_millis(ingest.body_timeout_ms),
        projects,
        objects,
        replay,
        quota_source,
        quota_retention_bytes: ingest.quota_retention_bytes,
        legacy_probe: ingest.legacy_probe,
    })
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Resolve the database identity before minting a token for its ClickHouse id.
async fn mint_token(control: &Control, args: &MintArgs, now: i64) -> Result<String> {
    let projects = control.all_projects().await?;
    let project = match Uuid::parse_str(&args.project) {
        Ok(id) => projects.into_iter().find(|project| project.id == id),
        Err(_) => {
            let mut matches = projects
                .into_iter()
                .filter(|project| project.slug == args.project);
            let project = matches.next();
            if matches.next().is_some() {
                bail!("project slug is ambiguous; use --project UUID");
            }
            project
        }
    }
    .context("--project does not resolve to a database project")?;
    let details = control.read_project(project.id).await?;
    if !details.origins.contains(&args.origin) {
        bail!("origin is not in project.allowed_origins");
    }
    if args.ttl_secs < 1 {
        bail!("--ttl-secs must be at least 1");
    }
    let exp = now
        .checked_add(args.ttl_secs)
        .context("--ttl-secs overflows the token expiry")?;
    let key = match &args.kid {
        Some(kid) => control
            .signing_keys(project.id)
            .await?
            .into_iter()
            .find(|key| &key.kid == kid)
            .context("--kid is not a project signing key")?,
        None => details.signing_key,
    };
    Ok(mint(
        &Claims {
            kid: key.kid,
            project: project.ch_project_id,
            origin: args.origin.clone(),
            session_id: args.session_id.clone(),
            user: args.user.clone(),
            iat: now,
            exp,
        },
        &key.key_bytes,
    ))
}
