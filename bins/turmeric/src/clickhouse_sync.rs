//! ClickHouse reader user, row-policy, and restricted-surface sync (`turmeric bootstrap clickhouse-sync`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, bail};
use turmeric_chaccess::{
    Credentials, ReaderManifest, RestrictedDescriptor, deprovision_restricted_descriptor,
    ensure_project_once, ensure_restricted, restricted_descriptor, restricted_surface_name,
    user_name,
};
use turmeric_control::{Control, Project};
use turmeric_query::EffectiveScope;

use crate::clickhouse_client;
use crate::config::Config;

/// The mode flags of one `clickhouse-sync` invocation: which of the mutually
/// constrained behaviours the run performs.
#[derive(Clone, Copy)]
pub(crate) struct SyncMode {
    pub(crate) rotate: bool,
    pub(crate) cutover: bool,
    pub(crate) prune: bool,
    pub(crate) withdraw_stale: bool,
    pub(crate) missing_only: bool,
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
pub(crate) async fn run(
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
    if mode.missing_only && (mode.rotate || mode.cutover || mode.prune || mode.withdraw_stale) {
        bail!(
            "clickhouse-sync --missing-only conflicts with --rotate, --cutover, --prune and \
             --withdraw-stale"
        );
    }
    if mode.missing_only && manifest.is_none() {
        bail!("clickhouse-sync --missing-only requires --manifest <path>");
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
    let projects = control.all_projects().await.context("listing projects")?;
    let mut selected: Vec<Project> = projects
        .into_iter()
        .filter(|project| only.is_none_or(|id| project.ch_project_id == id))
        .collect();
    if selected.is_empty() {
        bail!(
            "no project matches ch_project_id {:?}",
            only.unwrap_or_default()
        );
    }
    if mode.missing_only {
        selected.retain(|project| document.project_password(&project.ch_project_id).is_none());
        if selected.is_empty() {
            let path = manifest.expect("--missing-only requires --manifest");
            eprintln!(
                "{} unchanged: {} project reader(s), {} restricted credential(s), 0 missing",
                path.display(),
                document.len(),
                document.restricted_len()
            );
            return Ok(());
        }
    }
    let client = clickhouse_client(config);
    if !mode.missing_only {
        turmeric_store::migrate(&client, control)
            .await
            .context("applying the ClickHouse schema")?;
    }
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
