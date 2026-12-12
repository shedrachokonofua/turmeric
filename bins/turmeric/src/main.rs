//! `turmeric`: the single binary behind every Turmeric role (spec §4).
//!
//! Roles (`ingest`, `worker`, `api`, `migrate`, ...) are subcommands added as
//! each is built. Subcommands that need deployment settings read `turmeric.toml`
//! through `--config`; `--help` and `--version` never read it.
#![warn(missing_docs)]

mod config;
mod identity;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use turmeric_chaccess::{
    Credentials, ReaderManifest, RestrictedDescriptor, deprovision_restricted_descriptor,
    ensure_project_once, ensure_restricted, restricted_descriptor, restricted_surface_name,
    user_name,
};
use turmeric_control::{Actor, Control, NewProject, Project, ProjectSettings};
use turmeric_query::EffectiveScope;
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
    control.context("connecting to the required Postgres control-plane database")
}

/// Postgres control-plane migrations run before the ClickHouse schema, so the
/// edge config endpoint can read its first rows as soon as the API starts.
fn run_migrate(config: &Config) -> Result<()> {
    tokio::runtime::Runtime::new()
        .context("starting the async runtime")?
        .block_on(async {
            let control = connect_control(config).await?;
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
                } => {
                    clickhouse_sync(
                        config,
                        &control,
                        project.as_deref(),
                        manifest.as_deref(),
                        SyncMode {
                            rotate,
                            cutover,
                            prune,
                            withdraw_stale,
                        },
                    )
                    .await?;
                }
            }
            Ok(())
        })
}

/// The mode flags of one `clickhouse-sync` invocation: which of the mutually
/// constrained behaviours the run performs.
#[derive(Clone, Copy)]
struct SyncMode {
    rotate: bool,
    cutover: bool,
    prune: bool,
    withdraw_stale: bool,
}

/// Applies the ClickHouse schema, then ensures each selected project's
/// read-only user, row policies, profile and quota, and provisions every
/// recorded restricted access context. The ClickHouse schema runs first so a
/// table added by a migration is enumerated and covered in the same call.
///
/// A routine run preserves every existing password: onboarding a project or
/// covering a new table prints only the new user's password and leaves running
/// readers valid. `--rotate --project` replaces one project's reader and
/// restricted-surface passwords instead, so the cutover aether performs is
/// bounded. `--manifest` writes the versioned document the API mounts; without
/// it, newly created or rotated credentials are printed once as `key=value`
/// lines.
///
/// `--withdraw-stale` is the first stage of an incompatible restricted-layout
/// cutover and provisions nothing: it unpublishes the surfaces this
/// provisioner no longer builds, publishes that withdrawal and, with `--prune`,
/// deletes their native objects so their capacity slots are actually free.
async fn clickhouse_sync(
    config: &Config,
    control: &Control,
    only: Option<&str>,
    manifest: Option<&Path>,
    mode: SyncMode,
) -> Result<()> {
    if mode.rotate && only.is_none() {
        bail!("clickhouse-sync --rotate requires --project <ch_project_id>");
    }
    if mode.cutover && only.is_some() {
        bail!("clickhouse-sync --cutover replaces the whole document; omit --project");
    }
    let client = clickhouse_client(config);
    turmeric_store::migrate(&client, control)
        .await
        .context("applying the ClickHouse schema")?;
    let projects = control.all_projects().await.context("listing projects")?;
    let selected: Vec<Project> = projects
        .into_iter()
        .filter(|project| only.is_none_or(|id| project.ch_project_id == id))
        .collect();
    if selected.is_empty() {
        bail!(
            "no project matches ch_project_id {:?}",
            only.unwrap_or_default()
        );
    }
    let mut document = match manifest {
        Some(path) if path.exists() => match ReaderManifest::load(path) {
            Ok(document) => document,
            Err(error) if mode.cutover => {
                eprintln!(
                    "replacing the existing reader document because --cutover was requested: \
                     {error}"
                );
                ReaderManifest::empty()
            }
            Err(error) => bail!(
                "{error}; run `turmeric bootstrap clickhouse-sync --cutover --manifest {}` to \
                 replace every reader credential",
                path.display()
            ),
        },
        _ => ReaderManifest::empty(),
    };
    let replace = mode.rotate || mode.cutover;
    let published = manifest.is_some();
    // `before` is the document last written, so an unchanged run does not
    // rewrite the mount. Each project is published as soon as its own
    // credentials are merged; every write is atomic.
    let mut before = if published {
        document.to_bytes().ok()
    } else {
        None
    };
    let mut wrote = false;
    let mut failures = Vec::new();
    let mut restricted_total = 0usize;
    // The staged withdrawal of an incompatible restricted layout. A layout or
    // enforcement revision change gives the same authority a new surface name,
    // and the withdrawn surface keeps its native capacity slot until it is
    // deleted, so a project at the ceiling cannot provision the replacement
    // first. This stage unpublishes the credentials of the surfaces this
    // provisioner no longer builds and records them for pruning. Publication
    // happens before any native deletion below, so a still-published surface is
    // never dropped; the replacement is provisioned and published by a later
    // run, once the readers of the withdrawn credential are quiesced.
    if mode.withdraw_stale {
        let path = manifest.expect("--withdraw-stale requires --manifest");
        for project in &selected {
            let current = current_surface_names(control, project).await?;
            for descriptor in document.restricted_descriptors(&project.ch_project_id) {
                if current.contains(&descriptor.user) {
                    continue;
                }
                let withdrawn = document
                    .withdraw_surface(&project.ch_project_id, &descriptor.user)?
                    .expect("the descriptor was just read from this document");
                eprintln!(
                    "withdrew restricted surface {} of project {} (authority {})",
                    withdrawn.user, project.ch_project_id, withdrawn.authority_id
                );
            }
        }
        publish_document(path, &document, &mut before, &mut wrote)?;
    }
    for project in &selected {
        if mode.withdraw_stale {
            // The withdrawal stage provisions nothing: a replacement published
            // here would serve a credential the withdrawn readers still hold,
            // and at the ceiling there is no free slot yet.
            break;
        }
        let mut state = DocumentState {
            manifest,
            document: &mut document,
            before: &mut before,
            wrote: &mut wrote,
        };
        match sync_project(
            &client,
            &config.clickhouse.url,
            control,
            project,
            replace,
            &mut state,
        )
        .await
        {
            Ok(restricted) => restricted_total += restricted,
            Err(error) => {
                eprintln!("project {}: {error:#}", project.ch_project_id);
                failures.push(format!("project {}: {error}", project.ch_project_id));
            }
        }
    }
    if mode.prune {
        let kept: BTreeSet<(String, String)> = document
            .retired_descriptors()
            .iter()
            .filter(|descriptor| {
                document
                    .restricted_descriptors(&descriptor.project)
                    .iter()
                    .any(|live| live.user == descriptor.user)
            })
            .map(|descriptor| (descriptor.project.clone(), descriptor.user.clone()))
            .collect();
        // The mounted file, not the in-memory document, decides what a reader
        // can still use. `ReaderManifest::write` is atomic, so a publication
        // that failed inside `sync_project` left the previous document in
        // place, and the in-memory copy may already have unpublished a
        // credential that file still serves. Prune re-reads it and refuses to
        // delete a surface whose user that published document still carries.
        let published = manifest.and_then(|path| path.exists().then(|| ReaderManifest::load(path)));
        let published = match published {
            Some(Ok(document)) => Some(document),
            Some(Err(error)) => {
                bail!(
                    "clickhouse-sync --prune refused to deprovision: the published reader \
                     document could not be read ({error})"
                );
            }
            None => None,
        };
        let pending = document.retired_descriptors();
        for descriptor in pending {
            if kept.contains(&(descriptor.project.clone(), descriptor.user.clone())) {
                continue;
            }
            if published.as_ref().is_some_and(|published| {
                published
                    .restricted_descriptors(&descriptor.project)
                    .iter()
                    .any(|live| live.user == descriptor.user)
            }) {
                eprintln!(
                    "retiring restricted surface {}: the published document still carries the \
                     credential; the replacement must be published first",
                    descriptor.user
                );
                failures.push(format!(
                    "retiring restricted surface {}: the published document still carries the \
                     credential; the replacement must be published first",
                    descriptor.user
                ));
                continue;
            }
            let project = selected
                .iter()
                .find(|project| {
                    project.ch_project_id == descriptor.project
                        || project.id == descriptor.project_id
                })
                .cloned();
            let Some(project) = project else {
                failures.push(format!(
                    "retiring restricted surface {}: its project was not selected",
                    descriptor.user
                ));
                continue;
            };
            match deprovision_restricted_descriptor(&client, &project, &descriptor).await {
                Ok(()) => document.forget_retired(&descriptor),
                Err(error) => {
                    eprintln!("retiring restricted surface {}: {error:#}", descriptor.user);
                    failures.push(format!(
                        "retiring restricted surface {}: {error}",
                        descriptor.user
                    ));
                }
            }
        }
    }
    if let Some(path) = manifest {
        publish_document(path, &document, &mut before, &mut wrote)?;
        if wrote {
            eprintln!(
                "wrote {}: {} project reader(s), {} restricted credential(s), {} retired",
                path.display(),
                document.len(),
                document.restricted_len(),
                document.retired_descriptors().len()
            );
        } else {
            eprintln!(
                "{} unchanged: {} project reader(s), {} restricted credential(s)",
                path.display(),
                document.len(),
                document.restricted_len()
            );
        }
    } else {
        eprintln!(
            "synced {} project(s), {} restricted credential(s)",
            selected.len(),
            restricted_total
        );
    }
    if !failures.is_empty() {
        bail!(
            "clickhouse-sync failed for {} step(s): {}",
            failures.len(),
            failures.join("; ")
        );
    }
    Ok(())
}

/// The mounted document and the bytes last written to it.
struct DocumentState<'a> {
    manifest: Option<&'a Path>,
    document: &'a mut ReaderManifest,
    before: &'a mut Option<Vec<u8>>,
    wrote: &'a mut bool,
}

/// Writes the merged document when it changed, remembering the bytes so the
/// next project does not rewrite an identical mount.
fn publish_document(
    path: &Path,
    document: &ReaderManifest,
    before: &mut Option<Vec<u8>>,
    wrote: &mut bool,
) -> Result<()> {
    let next = document.to_bytes()?;
    if before.as_deref() != Some(next.as_slice()) {
        let written = document
            .write(path)
            .with_context(|| format!("writing {}", path.display()))?;
        *before = Some(written);
        *wrote = true;
    }
    Ok(())
}

/// Whether ClickHouse rejects a mounted password as unauthenticated.
///
/// A transport, server or DDL error is not a rejected credential: it fails the
/// sync instead of silently rotating. The error text never contains the
/// attempted password.
async fn credential_rejected(url: &str, credentials: &Credentials) -> Result<bool> {
    let client = turmeric_store::client(url, &credentials.user, &credentials.password);
    match client.query("SELECT 1").fetch_one::<u8>().await {
        Ok(_) => Ok(false),
        Err(error) => {
            let text = error.to_string();
            if text.contains("Code: 516") || text.contains("Authentication failed") {
                Ok(true)
            } else {
                Err(error).with_context(|| {
                    format!(
                        "verifying the ClickHouse credential for {}",
                        credentials.user
                    )
                })
            }
        }
    }
}

async fn ready_restricted_descriptors(
    admin: &clickhouse::Client,
    project: &Project,
    surface: &str,
    accesses: &[&turmeric_query::EffectiveAccess],
) -> Result<Vec<RestrictedDescriptor>> {
    let mut descriptors = Vec::with_capacity(accesses.len());
    for access in accesses {
        let Some(descriptor) = restricted_descriptor(admin, project, access)
            .await
            .with_context(|| format!("verifying restricted surface {surface}"))?
        else {
            bail!(
                "restricted surface {surface} is not ready for authority {}",
                access.authority.id
            );
        };
        descriptors.push(descriptor);
    }
    Ok(descriptors)
}

/// The surface names this provisioner builds for one project's current access
/// contexts. A published surface whose username is absent was built by an older
/// layout, or for an authority that no longer exists; `--withdraw-stale`
/// unpublishes exactly those.
async fn current_surface_names(control: &Control, project: &Project) -> Result<BTreeSet<String>> {
    let contexts = control
        .project_access_contexts(project.id)
        .await
        .with_context(|| {
            format!(
                "resolving effective access contexts for project {}",
                project.ch_project_id
            )
        })?;
    let mut names = BTreeSet::new();
    for access in &contexts {
        let EffectiveScope::Restricted(restrictions) = &access.scope else {
            continue;
        };
        let (surface, _) = restricted_surface_name(&project.ch_project_id, restrictions)?;
        names.insert(surface);
    }
    Ok(names)
}

/// Provisions one project's reader and every distinct restricted surface in
/// its current access contexts.
///
/// Every fallible readiness check for an existing surface runs before its
/// password is replaced. A rotated password is merged into `document` and
/// published before the next credential is touched, so a later project's
/// failure cannot discard a credential this project already rotated.
async fn sync_project(
    admin: &clickhouse::Client,
    ch_url: &str,
    control: &Control,
    project: &Project,
    replace: bool,
    state: &mut DocumentState<'_>,
) -> Result<usize> {
    let DocumentState {
        manifest,
        document,
        before,
        wrote,
    } = state;
    let manifest = *manifest;
    let document = &mut **document;
    let before = &mut **before;
    let wrote = &mut **wrote;
    let published = manifest.is_some();
    let contexts = control
        .project_access_contexts(project.id)
        .await
        .with_context(|| {
            format!(
                "resolving effective access contexts for project {}",
                project.ch_project_id
            )
        })?;
    let mut groups: BTreeMap<String, Vec<&turmeric_query::EffectiveAccess>> = BTreeMap::new();
    for access in &contexts {
        let EffectiveScope::Restricted(restrictions) = &access.scope else {
            continue;
        };
        let (surface, _) = restricted_surface_name(&project.ch_project_id, restrictions)?;
        groups.entry(surface).or_default().push(access);
    }

    // A published surface is rotated only after its native enforcement is
    // complete, so a readiness failure never invalidates a live credential.
    // Re-assert first: a provisioner change that only tightens a sanitizer
    // expression upgrades the existing surface in place, keeping its name,
    // grants and credential, and must finish before the rotation below.
    let mut prechecked = BTreeMap::new();
    if replace {
        for (surface, accesses) in &groups {
            if document
                .restricted_password_for_surface(&project.ch_project_id, surface)
                .is_none()
            {
                continue;
            }
            ensure_restricted(admin, project, accesses[0])
                .await
                .with_context(|| format!("re-asserting restricted surface {surface}"))?;
            let descriptors =
                ready_restricted_descriptors(admin, project, surface, accesses).await?;
            prechecked.insert(surface.clone(), descriptors);
        }
    }

    let project_password = document
        .project_password(&project.ch_project_id)
        .map(str::to_owned);
    let project_credentials = if replace {
        document.ensure_room_for_project(&project.ch_project_id)?;
        let password = turmeric_chaccess::generate_password();
        if let Some(path) = manifest {
            *before =
                Some(document.stage_project_rotation(path, &project.ch_project_id, &password)?);
        }
        Some(
            turmeric_chaccess::ensure_project_password(admin, project, &password)
                .await
                .with_context(|| format!("rotating project {}", project.ch_project_id))?,
        )
    } else if let Some(password) = project_password {
        match ensure_project_once(admin, project)
            .await
            .with_context(|| format!("provisioning project {}", project.ch_project_id))?
        {
            Some(credentials) => Some(credentials),
            None => {
                let credentials = Credentials {
                    user: user_name(&project.ch_project_id)?,
                    password,
                };
                if published && credential_rejected(ch_url, &credentials).await? {
                    let password = turmeric_chaccess::generate_password();
                    document.ensure_room_for_project(&project.ch_project_id)?;
                    if let Some(path) = manifest {
                        *before = Some(document.stage_project_rotation(
                            path,
                            &project.ch_project_id,
                            &password,
                        )?);
                    }
                    Some(
                        turmeric_chaccess::ensure_project_password(admin, project, &password)
                            .await
                            .with_context(|| {
                                format!("rotating project {}", project.ch_project_id)
                            })?,
                    )
                } else {
                    None
                }
            }
        }
    } else {
        match ensure_project_once(admin, project)
            .await
            .with_context(|| format!("provisioning project {}", project.ch_project_id))?
        {
            Some(credentials) => Some(credentials),
            None if published => {
                let password = turmeric_chaccess::generate_password();
                document.ensure_room_for_project(&project.ch_project_id)?;
                if let Some(path) = manifest {
                    *before = Some(document.stage_project_rotation(
                        path,
                        &project.ch_project_id,
                        &password,
                    )?);
                }
                Some(
                    turmeric_chaccess::ensure_project_password(admin, project, &password)
                        .await
                        .with_context(|| format!("rotating project {}", project.ch_project_id))?,
                )
            }
            None => None,
        }
    };
    if let Some(credentials) = &project_credentials {
        document.set_project(&project.ch_project_id, &credentials.password)?;
        if manifest.is_none() {
            println!("project_id={}", project.id);
            println!("ch_project_id={}", project.ch_project_id);
            println!("clickhouse_user={}", credentials.user);
            println!("clickhouse_password={}", credentials.password);
        }
    }
    if let Some(path) = manifest {
        publish_document(path, document, before, wrote)?;
    }

    let mut keep = BTreeSet::new();
    let mut restricted_count = 0usize;
    // Surfaces this run no longer provisions are retired after provisioning,
    // by authority. A layout change that keeps the authority but changes the
    // username is not retired here: it needs the staged `--withdraw-stale`
    // cutover, because the old surface still holds its native capacity slot
    // until prune deletes it.
    for (surface, accesses) in groups {
        let representative = accesses[0];
        let (descriptors, password, new_credentials) = if replace {
            let staged = if let Some(descriptors) = prechecked.remove(&surface) {
                document.ensure_room_for_restricted(&descriptors)?;
                let password = turmeric_chaccess::generate_password();
                if let Some(path) = manifest
                    && let Some(bytes) = document.stage_restricted_rotation(
                        path,
                        &project.ch_project_id,
                        &surface,
                        &password,
                    )?
                {
                    *before = Some(bytes);
                }
                Some(password)
            } else {
                None
            };
            let credentials = turmeric_chaccess::rotate_restricted_password(
                admin,
                project,
                representative,
                staged,
            )
            .await
            .with_context(|| format!("rotating restricted surface {surface}"))?;
            let descriptors =
                ready_restricted_descriptors(admin, project, &surface, &accesses).await?;
            (descriptors, credentials.password.clone(), Some(credentials))
        } else {
            let existing = document
                .restricted_password_for_surface(&project.ch_project_id, &surface)
                .map(str::to_owned);
            match ensure_restricted(admin, project, representative)
                .await
                .with_context(|| format!("provisioning restricted surface {surface}"))?
            {
                Some(credentials) => {
                    let descriptors =
                        ready_restricted_descriptors(admin, project, &surface, &accesses).await?;
                    // A new surface is native now and only recoverable through
                    // the document, so the publication must be known to fit
                    // before anything else depends on it. A refusal here drops
                    // the surface this run just created; one that cannot be
                    // dropped fails the run naming it, rather than leaving it
                    // outside the retirement queue prune reads.
                    if let Err(error) = document.ensure_room_for_restricted(&descriptors) {
                        for descriptor in &descriptors {
                            if let Err(dropped) =
                                turmeric_chaccess::deprovision_restricted_descriptor(
                                    admin, project, descriptor,
                                )
                                .await
                            {
                                return Err(dropped).with_context(|| {
                                    format!(
                                        "the manifest cannot carry surface {surface}, and dropping it failed: {error}"
                                    )
                                });
                            }
                        }
                        return Err(error).with_context(|| {
                            format!("the manifest cannot carry surface {surface}; it was dropped")
                        });
                    }
                    (descriptors, credentials.password.clone(), Some(credentials))
                }
                None => {
                    let rejected = match existing.as_deref() {
                        Some(password) => {
                            credential_rejected(
                                ch_url,
                                &Credentials {
                                    user: surface.clone(),
                                    password: password.to_owned(),
                                },
                            )
                            .await?
                        }
                        None => published,
                    };
                    if rejected {
                        let descriptors =
                            ready_restricted_descriptors(admin, project, &surface, &accesses)
                                .await?;
                        document.ensure_room_for_restricted(&descriptors)?;
                        let password = turmeric_chaccess::generate_password();
                        if let Some(path) = manifest
                            && let Some(bytes) = document.stage_restricted_rotation(
                                path,
                                &project.ch_project_id,
                                &surface,
                                &password,
                            )?
                        {
                            *before = Some(bytes);
                        }
                        let credentials = turmeric_chaccess::rotate_restricted_password(
                            admin,
                            project,
                            representative,
                            Some(password),
                        )
                        .await
                        .with_context(|| format!("rotating restricted surface {surface}"))?;
                        (descriptors, credentials.password.clone(), Some(credentials))
                    } else if let Some(password) = existing {
                        let descriptors =
                            ready_restricted_descriptors(admin, project, &surface, &accesses)
                                .await?;
                        (descriptors, password, None)
                    } else {
                        // No mounted document and no recoverable password:
                        // leave the running reader alone rather than rotate it
                        // on every routine sync.
                        continue;
                    }
                }
            }
        };
        for descriptor in &descriptors {
            // A replacement under the same authority with a different username
            // displaces the published surface. Record it before the overwrite,
            // or `--prune` never learns the username it has to drop.
            if let Some(previous) = document
                .restricted_descriptors(&project.ch_project_id)
                .into_iter()
                .find(|previous| {
                    previous.authority_id == descriptor.authority_id
                        && previous.user != descriptor.user
                })
            {
                document.retire_displaced(&previous)?;
            }
            document.set_restricted(descriptor, &password)?;
            keep.insert(descriptor.authority_id.clone());
            if manifest.is_none()
                && let Some(credentials) = &new_credentials
            {
                println!("restricted_ch_project_id={}", project.ch_project_id);
                println!("restricted_authority_id={}", descriptor.authority_id);
                println!(
                    "restricted_authority_revision={}",
                    descriptor.authority_revision
                );
                println!(
                    "restricted_restriction_digest={}",
                    descriptor.restriction_digest
                );
                println!("restricted_schema_revision={}", descriptor.schema_revision);
                println!("restricted_user={}", credentials.user);
                println!("restricted_password={}", credentials.password);
            }
        }
        if let Some(path) = manifest {
            publish_document(path, document, before, wrote)?;
        }
        restricted_count += descriptors.len();
    }
    // Removed descriptors stay in the document's retired queue, so a later
    // invocation with `--prune` still knows what to drop. A document already
    // at the bound refuses the move and the live entry stays selectable.
    let retired = document.retain_restricted(&project.ch_project_id, &keep);
    let removed = document
        .restricted_descriptors(&project.ch_project_id)
        .into_iter()
        .filter(|descriptor| !keep.contains(&descriptor.authority_id))
        .count();
    if removed > 0 && retired.is_empty() {
        bail!(
            "reader manifest cannot record the retired descriptors for project {}; \
             prune published retirements before removing more authorities",
            project.ch_project_id
        );
    }
    if let Some(path) = manifest {
        publish_document(path, document, before, wrote)?;
    }
    Ok(restricted_count)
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
