//! Externally supplied ClickHouse reader credentials and the trusted read
//! capability (spec §10, §11, §19).
//!
//! `bootstrap clickhouse-sync` prints newly created (or explicitly rotated)
//! reader passwords once and can write the mounted document directly. Aether
//! stores those passwords and mounts one versioned JSON object. This module
//! loads that object and turns a server-derived effective access context plus
//! its ready [`RestrictedDescriptor`] into the client a read uses. It does not
//! create users, rotate passwords, or talk to the writer.
//!
//! # Document
//!
//! ```json
//! {
//!   "version": 2,
//!   "projects": {
//!     "acme-web": {"password": "<project reader password>"}
//!   },
//!   "restricted": {
//!     "acme-web": {
//!       "<authority id>": {
//!         "project_id": "<control-plane project UUID>",
//!         "user": "turmeric_r_<surface>",
//!         "authority_revision": 7,
//!         "restriction_digest": "<64 lowercase hex>",
//!         "schema_revision": 8,
//!         "sources": {
//!           "events": "turmeric_r_<surface>.events",
//!           "identity": "person_identity_acme-web",
//!           "replay": "turmeric_r_<surface>.replay_index"
//!         },
//!         "password": "<restricted reader password>"
//!       }
//!     }
//!   }
//! }
//! ```
//!
//! - `version` is required and must be exactly [`MANIFEST_VERSION`]. The
//!   unversioned `{"projects":{...}}` document from before this version is
//!   retired: [`ReaderManifest::parse`] rejects it with an actionable cutover
//!   message instead of reading it as an empty restriction set.
//! - `projects` is keyed by the authenticated `ch_project_id`
//!   (`^[a-z0-9_-]{1,64}$`, the same rule as [`crate::user_name`]) and carries
//!   exactly one `password`.
//! - `restricted` is keyed by `ch_project_id`, then by the effective authority
//!   id from [`EffectiveAccess`]. Its entry repeats the nonsecret descriptor
//!   that selected the credential plus that credential's password. The
//!   factory accepts an entry only when every field equals a freshly verified
//!   [`RestrictedDescriptor`]; the user, sources, project and revisions cannot
//!   be chosen by request data. An entry written under an older enforcement
//!   revision loads and keeps its password, but never matches: the surface is
//!   unavailable until sync has re-asserted it and republished the descriptor.
//! - A password is a nonempty string of at most [`MAX_PASSWORD_BYTES`] bytes.
//!   The document holds at most [`MAX_PROJECTS`] project entries,
//!   [`MAX_RESTRICTED_ENTRIES`] restricted entries and [`MAX_MANIFEST_BYTES`]
//!   bytes, the last checked before parsing.
//! - Unknown fields are rejected. [`ReaderManifest::write`] writes the same
//!   documented shape atomically with mode `0600`.
//!
//! # Ownership, reload and lifecycle
//!
//! Aether owns the file (an existing Secret projected to a volume). The API
//! validates it at startup and again whenever the mounted file's metadata
//! changes; a query never chooses the path. Replacing a password, adding a
//! project or restricted binding, or removing one therefore takes effect
//! before the next read without a process restart. A malformed replacement
//! fails closed until a valid document is mounted. A project absent from the
//! current file has no reader: that is the revocation.
//!
//! [`ReaderFactory::capability`] is the one trusted selection path. It takes
//! the server-derived [`Project`] and [`EffectiveAccess`], plus the ready
//! [`RestrictedDescriptor`] when the context is restricted. An unrestricted
//! context uses the project reader deliberately; a restricted context without
//! a matching ready descriptor fails. [`ReaderFactory::project_capability`]
//! is the explicit no-policy entry point for callers that have already
//! established that the subject has no assignments. Neither path substitutes
//! the writer client.
//!
//! A [`ReadCapability`] remembers a fingerprint of the credential it was
//! issued with, not the version of the whole document. [`ReadCapability::check`]
//! re-reads a changed mounted document and refuses the capability when its own
//! entry was removed or its password was replaced, or when the effective
//! authority no longer matches. Another project's onboarding, rotation,
//! restricted publication or prune leaves this capability usable. Execution
//! and result-delivery owners call it before and after a read, so an
//! already-issued client cannot bypass a later authority, revocation or
//! replacement. A capability is not a password holder: it wraps the
//! `clickhouse::Client` the read needs, keeps only a one-way fingerprint and
//! exposes only nonsecret metadata.
//!
//! # Failure
//!
//! A missing file, an obsolete or malformed document, one over the size or
//! count bound, a bad key, a missing/revoked project, a stale authority, or a
//! missing restricted credential returns [`crate::Error`] whose `Display` and
//! `Debug` contain no password and no file path.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use clickhouse::Client;
use serde::{Deserialize, Serialize};
use turmeric_control::Project;
use turmeric_query::{ColumnSelector, EffectiveAccess, EffectiveScope, Restrictions};
use uuid::Uuid;

use crate::restricted::{RestrictedDescriptor, RestrictedSources};
use crate::{Error, Result, SURFACE_PREFIX, identity_dictionary_name, user_name};

/// The only reader-document version this binary loads.
pub const MANIFEST_VERSION: u64 = 2;
/// Maximum raw manifest size, checked before parsing. This matches the
/// Kubernetes Secret payload limit; larger deployments must split credentials
/// outside this single mounted document.
pub const MAX_MANIFEST_BYTES: usize = 1024 * 1024;
/// Maximum project-reader entries in one manifest.
pub const MAX_PROJECTS: usize = 10_000;
/// Maximum restricted credential entries in one manifest.
pub const MAX_RESTRICTED_ENTRIES: usize = 10_000;
/// Maximum password length, in bytes.
pub const MAX_PASSWORD_BYTES: usize = 4096;
/// Maximum authority id length, in bytes.
const MAX_AUTHORITY_BYTES: usize = 128;
/// Maximum ClickHouse surface name length, in bytes.
const MAX_SURFACE_BYTES: usize = 128;
/// Maximum safe source or dictionary name length, in bytes.
const MAX_SOURCE_BYTES: usize = 256;

#[derive(Deserialize)]
struct VersionProbe {
    version: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    version: u64,
    #[serde(default)]
    projects: BTreeMap<String, ProjectEntry>,
    #[serde(default)]
    restricted: BTreeMap<String, BTreeMap<String, RestrictedEntry>>,
    #[serde(default)]
    retired: BTreeMap<String, BTreeMap<String, RetiredEntry>>,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct ProjectEntry {
    password: String,
}

#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct RestrictedEntry {
    project_id: Uuid,
    user: String,
    authority_revision: i64,
    restriction_digest: String,
    schema_revision: u64,
    sources: RestrictedSources,
    password: String,
}

impl RestrictedEntry {
    /// Every field must equal the freshly verified descriptor. A descriptor
    /// from another revision, restriction set or provisioner schema is stale.
    fn matches(&self, descriptor: &RestrictedDescriptor) -> bool {
        self.project_id == descriptor.project_id
            && self.user == descriptor.user
            && self.authority_revision == descriptor.authority_revision
            && self.restriction_digest == descriptor.restriction_digest
            && self.schema_revision == descriptor.schema_revision
            && self.sources == descriptor.sources
    }

    fn descriptor(&self, project: &str, authority_id: &str) -> RestrictedDescriptor {
        RestrictedDescriptor {
            project: project.to_owned(),
            project_id: self.project_id,
            user: self.user.clone(),
            authority_id: authority_id.to_owned(),
            authority_revision: self.authority_revision,
            restriction_digest: self.restriction_digest.clone(),
            schema_revision: self.schema_revision,
            sources: self.sources.clone(),
        }
    }
}

/// A restricted descriptor removed from the live map and waiting for
/// `--prune`. It carries no password: retirement only needs the native
/// surface identity.
#[derive(Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
struct RetiredEntry {
    project_id: Uuid,
    user: String,
    authority_revision: i64,
    restriction_digest: String,
    schema_revision: u64,
    sources: RestrictedSources,
}

impl RetiredEntry {
    fn from_entry(entry: &RestrictedEntry) -> Self {
        Self {
            project_id: entry.project_id,
            user: entry.user.clone(),
            authority_revision: entry.authority_revision,
            restriction_digest: entry.restriction_digest.clone(),
            schema_revision: entry.schema_revision,
            sources: entry.sources.clone(),
        }
    }

    fn from_descriptor(descriptor: &RestrictedDescriptor) -> Self {
        Self {
            project_id: descriptor.project_id,
            user: descriptor.user.clone(),
            authority_revision: descriptor.authority_revision,
            restriction_digest: descriptor.restriction_digest.clone(),
            schema_revision: descriptor.schema_revision,
            sources: descriptor.sources.clone(),
        }
    }

    fn descriptor(&self, project: &str, authority_id: &str) -> RestrictedDescriptor {
        RestrictedDescriptor {
            project: project.to_owned(),
            project_id: self.project_id,
            user: self.user.clone(),
            authority_id: authority_id.to_owned(),
            authority_revision: self.authority_revision,
            restriction_digest: self.restriction_digest.clone(),
            schema_revision: self.schema_revision,
            sources: self.sources.clone(),
        }
    }
}

#[derive(Serialize)]
struct Document<'a> {
    version: u64,
    projects: &'a BTreeMap<String, ProjectEntry>,
    restricted: &'a BTreeMap<String, BTreeMap<String, RestrictedEntry>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired: &'a BTreeMap<String, BTreeMap<String, RetiredEntry>>,
}

/// Passwords for project readers and restricted surfaces, keyed by trusted
/// selectors.
///
/// `Debug` prints counts only.
pub struct ReaderManifest {
    projects: BTreeMap<String, ProjectEntry>,
    restricted: BTreeMap<String, BTreeMap<String, RestrictedEntry>>,
    /// Descriptors removed from `restricted` that still need native
    /// deprovisioning. Nonsecret; survives a later `--prune` invocation.
    retired: BTreeMap<String, BTreeMap<String, RetiredEntry>>,
}

impl std::fmt::Debug for ReaderManifest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderManifest")
            .field("projects", &self.projects.len())
            .field("restricted", &self.restricted_len())
            .finish()
    }
}

impl ReaderManifest {
    /// An empty, valid versioned document. It grants no reader.
    pub fn empty() -> Self {
        Self {
            projects: BTreeMap::new(),
            restricted: BTreeMap::new(),
            retired: BTreeMap::new(),
        }
    }

    /// Parses `bytes` as the mounted JSON document.
    ///
    /// `bytes` must already be within [`MAX_MANIFEST_BYTES`]; callers that
    /// read a file use [`load`], which enforces that before parsing.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(Error::Readers(format!(
                "reader manifest is {} bytes; the limit is {MAX_MANIFEST_BYTES}",
                bytes.len()
            )));
        }
        let probe: VersionProbe = serde_json::from_slice(bytes)
            .map_err(|_| Error::Readers("reader manifest is not the documented JSON".into()))?;
        match probe.version {
            Some(MANIFEST_VERSION) => {}
            Some(version) => {
                return Err(Error::Readers(format!(
                    "reader manifest version {version} is not supported; this binary reads version \
                     {MANIFEST_VERSION}; run `turmeric bootstrap clickhouse-sync --cutover \
                     --manifest <path>` to replace it"
                )));
            }
            None => {
                return Err(Error::Readers(
                    "reader manifest is unversioned; the retired project-only document must be \
                     replaced with version 2 by `turmeric bootstrap clickhouse-sync --cutover \
                     --manifest <path>`"
                        .into(),
                ));
            }
        }
        let raw: RawManifest = serde_json::from_slice(bytes)
            .map_err(|_| Error::Readers("reader manifest is not the documented JSON".into()))?;
        if raw.version != MANIFEST_VERSION {
            return Err(Error::Readers(
                "reader manifest version changed while parsing".into(),
            ));
        }
        if raw.projects.len() > MAX_PROJECTS {
            return Err(Error::Readers(format!(
                "reader manifest has {} project readers; the limit is {MAX_PROJECTS}",
                raw.projects.len()
            )));
        }
        let restricted_len: usize = raw.restricted.values().map(BTreeMap::len).sum();
        let retired_len: usize = raw.retired.values().map(BTreeMap::len).sum();
        if restricted_len + retired_len > MAX_RESTRICTED_ENTRIES {
            return Err(Error::Readers(format!(
                "reader manifest has {} restricted and retired descriptors; the limit is \
                 {MAX_RESTRICTED_ENTRIES}",
                restricted_len + retired_len
            )));
        }
        for (ch_project_id, entry) in &raw.projects {
            user_name(ch_project_id)
                .map_err(|_| Error::Readers("reader manifest key is not a ch_project_id".into()))?;
            validate_password(&entry.password)?;
        }
        let mut credentials_by_surface: BTreeMap<(String, String), String> = BTreeMap::new();
        for (ch_project_id, entries) in &raw.restricted {
            validate_project_authorities(ch_project_id, entries)?;
            for entry in entries.values() {
                validate_surface(&entry.user)?;
                validate_password(&entry.password)?;
                validate_descriptor_fields(
                    entry.authority_revision,
                    entry.schema_revision,
                    &entry.restriction_digest,
                )?;
                validate_sources(&entry.user, &entry.sources)?;
                let key = (ch_project_id.clone(), entry.user.clone());
                match credentials_by_surface.get(&key) {
                    Some(password) if password != &entry.password => {
                        return Err(Error::Readers(
                            "reader manifest has conflicting passwords for one surface".into(),
                        ));
                    }
                    Some(_) => {}
                    None => {
                        credentials_by_surface.insert(key, entry.password.clone());
                    }
                }
            }
        }
        for (ch_project_id, entries) in &raw.retired {
            validate_project_authorities(ch_project_id, entries)?;
            for entry in entries.values() {
                validate_surface(&entry.user)?;
                validate_descriptor_fields(
                    entry.authority_revision,
                    entry.schema_revision,
                    &entry.restriction_digest,
                )?;
                validate_sources(&entry.user, &entry.sources)?;
            }
        }
        Ok(Self {
            projects: raw.projects,
            restricted: raw.restricted,
            retired: raw.retired,
        })
    }

    /// Reads the mounted file and parses it.
    ///
    /// The size bound is applied to the read, so an oversized file is never
    /// parsed. The path is an operator setting, never a request field.
    pub fn load(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).map_err(|_| {
            Error::Readers("reader manifest is not readable; check the mounted document".into())
        })?;
        let mut bytes = Vec::new();
        file.take((MAX_MANIFEST_BYTES as u64) + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| {
                Error::Readers("reader manifest is not readable; check the mounted document".into())
            })?;
        Self::parse(&bytes)
    }

    /// Writes the versioned document to `path` atomically with mode `0600`.
    ///
    /// The staging file lives beside the destination so the rename is atomic.
    /// A failed write removes its staging file and leaves the old document in
    /// place. This is the operational producer used by `clickhouse-sync`; the
    /// API only reads the document.
    pub fn write(&self, path: &Path) -> Result<Vec<u8>> {
        let bytes = self.to_bytes()?;
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::Readers("reader manifest destination is not a file".into()))?;
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        let staging = path.with_file_name(format!(".{file_name}.{unique}.tmp"));
        let written = (|| -> std::io::Result<()> {
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                options.mode(0o600);
            }
            let mut file = options.open(&staging)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&staging, path)
        })();
        if let Err(error) = written {
            let _ = std::fs::remove_file(&staging);
            return Err(Error::Readers(format!(
                "reader manifest could not be written atomically: {error}"
            )));
        }
        Ok(bytes)
    }

    /// The canonical versioned bytes, bounded like [`Self::parse`].
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = match serde_json::to_vec(&Document {
            version: MANIFEST_VERSION,
            projects: &self.projects,
            restricted: &self.restricted,
            retired: &self.retired,
        }) {
            Ok(bytes) => bytes,
            Err(_) => {
                return Err(Error::Readers(
                    "reader manifest could not be encoded".into(),
                ));
            }
        };
        bytes.push(b'\n');
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(Error::Readers(format!(
                "reader manifest would be {} bytes; the limit is {MAX_MANIFEST_BYTES}",
                bytes.len()
            )));
        }
        Ok(bytes)
    }

    /// Whether this manifest holds a project-reader password for
    /// `ch_project_id`.
    pub fn contains(&self, ch_project_id: &str) -> bool {
        self.projects.contains_key(ch_project_id)
    }

    /// The number of project readers in the manifest.
    pub fn len(&self) -> usize {
        self.projects.len()
    }

    /// Descriptors waiting for `--prune`, counted with live credentials
    /// against [`MAX_RESTRICTED_ENTRIES`].
    pub fn retired_len(&self) -> usize {
        self.retired.values().map(BTreeMap::len).sum()
    }

    /// The number of restricted credential entries in the manifest.
    pub fn restricted_len(&self) -> usize {
        self.restricted.values().map(BTreeMap::len).sum()
    }

    /// Whether the manifest carries no credentials at all.
    pub fn is_empty(&self) -> bool {
        self.projects.is_empty() && self.restricted.is_empty()
    }

    /// The project-reader password, or `None` when the project is absent.
    pub fn project_password(&self, ch_project_id: &str) -> Option<&str> {
        self.projects
            .get(ch_project_id)
            .map(|entry| entry.password.as_str())
    }

    /// Adds or replaces one project-reader credential.
    pub fn set_project(&mut self, ch_project_id: &str, password: &str) -> Result<()> {
        user_name(ch_project_id)?;
        validate_password(password)?;
        if !self.projects.contains_key(ch_project_id) && self.projects.len() >= MAX_PROJECTS {
            return Err(Error::Readers(format!(
                "reader manifest already has {MAX_PROJECTS} project readers"
            )));
        }
        self.projects.insert(
            ch_project_id.to_owned(),
            ProjectEntry {
                password: password.to_owned(),
            },
        );
        self.check_total_bound()
    }

    /// Adds or replaces the credential for one ready restricted descriptor.
    ///
    /// The descriptor's project, authority id, user, revisions, digest and
    /// sources are stored verbatim; a later [`ReaderFactory::capability`]
    /// accepts the entry only when a fresh descriptor equals every field.
    pub fn set_restricted(
        &mut self,
        descriptor: &RestrictedDescriptor,
        password: &str,
    ) -> Result<()> {
        user_name(&descriptor.project)?;
        validate_authority_id(&descriptor.authority_id)?;
        validate_surface(&descriptor.user)?;
        validate_password(password)?;
        let expected_events = format!("{}.events", descriptor.user);
        let expected_replay = format!("{}.replay_index", descriptor.user);
        if descriptor.sources.events != expected_events
            || descriptor.sources.replay != expected_replay
            || !valid_source(&descriptor.sources.identity)
        {
            return Err(Error::Readers(
                "restricted descriptor names non-canonical sources".into(),
            ));
        }
        let existing = self.restricted_len() + self.retired_len();
        let entries = self
            .restricted
            .entry(descriptor.project.clone())
            .or_default();
        if !entries.contains_key(&descriptor.authority_id) && existing >= MAX_RESTRICTED_ENTRIES {
            return Err(Error::Readers(format!(
                "reader manifest already has {MAX_RESTRICTED_ENTRIES} restricted and retired \
                 descriptors"
            )));
        }
        entries.insert(
            descriptor.authority_id.clone(),
            RestrictedEntry {
                project_id: descriptor.project_id,
                user: descriptor.user.clone(),
                authority_revision: descriptor.authority_revision,
                restriction_digest: descriptor.restriction_digest.clone(),
                schema_revision: descriptor.schema_revision,
                sources: descriptor.sources.clone(),
                password: password.to_owned(),
            },
        );
        self.check_total_bound()
    }

    /// Checks that rotating `ch_project_id` to a generated password can still
    /// be published, without mutating this manifest or minting a credential.
    pub fn ensure_room_for_project(&self, ch_project_id: &str) -> Result<()> {
        let mut trial = self.duplicate();
        trial.set_project(ch_project_id, &"x".repeat(crate::GENERATED_PASSWORD_BYTES))?;
        trial.to_bytes().map(|_| ())
    }

    /// Checks that publishing all of `descriptors` with one generated
    /// password can still fit the document, without mutating this manifest or
    /// minting a credential. The check is cumulative: several authorities of
    /// one surface must fit together, not one at a time. The trial carries
    /// both sides of a replacement: a live entry for the same project and
    /// authority whose username differs is retired before the new descriptor
    /// is set, exactly as `sync_project` publishes it.
    pub fn ensure_room_for_restricted(&self, descriptors: &[RestrictedDescriptor]) -> Result<()> {
        let mut trial = self.duplicate();
        let password = "x".repeat(crate::GENERATED_PASSWORD_BYTES);
        for descriptor in descriptors {
            if let Some(previous) = trial
                .restricted_descriptors(&descriptor.project)
                .into_iter()
                .find(|previous| {
                    previous.authority_id == descriptor.authority_id
                        && previous.user != descriptor.user
                })
            {
                trial.retire_displaced(&previous)?;
            }
            trial.set_restricted(descriptor, &password)?;
        }
        trial.to_bytes().map(|_| ())
    }

    /// Publishes `password` for `ch_project_id` before a native rotation.
    ///
    /// The caller rotates only after this returns. A document that cannot
    /// carry the new password is left unchanged, so the still-valid native
    /// credential stays the one the mount names.
    pub fn stage_project_rotation(
        &mut self,
        path: &Path,
        ch_project_id: &str,
        password: &str,
    ) -> Result<Vec<u8>> {
        let mut staged = self.duplicate();
        staged.set_project(ch_project_id, password)?;
        let bytes = staged.write(path)?;
        *self = staged;
        Ok(bytes)
    }

    /// Publishes one restricted surface's new password for every authority
    /// already naming it, before the native rotation.
    ///
    /// Returns whether any entry was staged. Authorities not yet in the
    /// document are published after readiness. A failed write never retires a
    /// password the mount still carries.
    pub fn stage_restricted_rotation(
        &mut self,
        path: &Path,
        ch_project_id: &str,
        surface: &str,
        password: &str,
    ) -> Result<Option<Vec<u8>>> {
        let Some(entries) = self.restricted.get(ch_project_id) else {
            return Ok(None);
        };
        let authorities: Vec<String> = entries
            .iter()
            .filter(|(_, entry)| entry.user == surface)
            .map(|(authority_id, _)| authority_id.clone())
            .collect();
        if authorities.is_empty() {
            return Ok(None);
        }
        let mut staged = self.duplicate();
        {
            let entries = staged
                .restricted
                .get_mut(ch_project_id)
                .expect("the project map was copied");
            for authority_id in &authorities {
                let entry = entries
                    .get_mut(authority_id)
                    .expect("the authority entry was copied");
                validate_password(password)?;
                entry.password = password.to_owned();
            }
        }
        let bytes = staged.write(path)?;
        *self = staged;
        Ok(Some(bytes))
    }

    /// The password already published for one surface of a project, if any.
    ///
    /// Every authority entry for one surface shares a password; parsing
    /// rejects a conflicting artifact.
    pub fn restricted_password_for_surface(
        &self,
        ch_project_id: &str,
        surface: &str,
    ) -> Option<&str> {
        self.restricted
            .get(ch_project_id)?
            .values()
            .find_map(|entry| (entry.user == surface).then_some(entry.password.as_str()))
    }

    /// All nonsecret restricted descriptors for one project, in authority
    /// order.
    pub fn restricted_descriptors(&self, ch_project_id: &str) -> Vec<RestrictedDescriptor> {
        self.restricted
            .get(ch_project_id)
            .map(|entries| {
                entries
                    .iter()
                    .map(|(authority_id, entry)| entry.descriptor(ch_project_id, authority_id))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Retains only the listed authority ids for one project and returns the
    /// descriptors that were removed.
    ///
    /// A removal that would push live plus retired descriptors past
    /// [`MAX_RESTRICTED_ENTRIES`] changes nothing and returns no descriptors,
    /// so the caller does not deprovision a surface the document still names.
    pub fn retain_restricted(
        &mut self,
        ch_project_id: &str,
        keep: &BTreeSet<String>,
    ) -> Vec<RestrictedDescriptor> {
        let Some(entries) = self.restricted.get(ch_project_id) else {
            return Vec::new();
        };
        let removed: Vec<_> = entries
            .iter()
            .filter(|(authority_id, _)| !keep.contains(*authority_id))
            .map(|(authority_id, entry)| ((*authority_id).clone(), RetiredEntry::from_entry(entry)))
            .collect();
        if removed.is_empty() {
            return Vec::new();
        }
        let already_retired = self
            .retired
            .get(ch_project_id)
            .map(|entries| {
                removed
                    .iter()
                    .filter(|(authority_id, _)| entries.contains_key(authority_id))
                    .count()
            })
            .unwrap_or(0);
        if self.restricted_len() + self.retired_len() + removed.len() - already_retired
            > MAX_RESTRICTED_ENTRIES
        {
            return Vec::new();
        }
        let entries = self
            .restricted
            .get_mut(ch_project_id)
            .expect("the project map was present");
        entries.retain(|authority_id, _| keep.contains(authority_id));
        if entries.is_empty() {
            self.restricted.remove(ch_project_id);
        }
        let retired = self.retired.entry(ch_project_id.to_owned()).or_default();
        let mut descriptors = Vec::with_capacity(removed.len());
        for (authority_id, entry) in removed {
            descriptors.push(entry.descriptor(ch_project_id, &authority_id));
            retired.insert(authority_id, entry);
        }
        if retired.is_empty() {
            self.retired.remove(ch_project_id);
        }
        descriptors
    }

    /// Every descriptor still waiting for native deprovisioning, in project
    /// and authority order.
    pub fn retired_descriptors(&self) -> Vec<RestrictedDescriptor> {
        self.retired
            .iter()
            .flat_map(|(project, entries)| {
                entries
                    .iter()
                    .map(|(authority_id, entry)| entry.descriptor(project, authority_id))
            })
            .collect()
    }

    /// Drops one retired descriptor after its native surface was deprovisioned.
    pub fn forget_retired(&mut self, descriptor: &RestrictedDescriptor) {
        let Some(entries) = self.retired.get_mut(&descriptor.project) else {
            return;
        };
        // A displaced surface is keyed by its username; one removed with its
        // authority is keyed by that authority id.
        entries.remove(&descriptor.authority_id);
        entries.remove(&descriptor.user);
        if entries.is_empty() {
            self.retired.remove(&descriptor.project);
        }
    }

    /// Records the surface a replacement displaces, so `--prune` can drop it.
    ///
    /// A schema-revision change keeps the authority id and gives the
    /// restriction a new username. The live entry is then overwritten by that
    /// id, which would lose the old username. The retired queue keeps it under
    /// the username, the identity prune drops, rather than the authority id it
    /// shares with the replacement.
    pub fn retire_displaced(&mut self, descriptor: &RestrictedDescriptor) -> Result<()> {
        let existing = self.restricted_len() + self.retired_len();
        let retired = self.retired.entry(descriptor.project.clone()).or_default();
        if !retired.contains_key(&descriptor.user) && existing >= MAX_RESTRICTED_ENTRIES {
            return Err(Error::Readers(format!(
                "reader manifest already has {MAX_RESTRICTED_ENTRIES} restricted and retired \
                 descriptors"
            )));
        }
        retired.insert(
            descriptor.user.clone(),
            RetiredEntry::from_descriptor(descriptor),
        );
        self.check_total_bound()
    }

    /// Withdraws one published surface: its credential stops being served and
    /// the surface moves to the retired queue, keyed by its username.
    ///
    /// This is the controlled first stage of replacing a surface the running
    /// provisioner no longer builds — a layout or enforcement revision change
    /// gives the same authority a new username. The native objects are left
    /// alone, so the surface still occupies its capacity slot until `--prune`
    /// deletes it; nothing here frees capacity or deletes a credential that is
    /// still published. The bound is checked before the live entry is removed,
    /// so a full document changes nothing. `None` means no published entry had
    /// that username.
    pub fn withdraw_surface(
        &mut self,
        ch_project_id: &str,
        user: &str,
    ) -> Result<Option<RestrictedDescriptor>> {
        let found = self.restricted.get(ch_project_id).and_then(|entries| {
            entries
                .iter()
                .find(|(_, entry)| entry.user == user)
                .map(|(authority_id, entry)| (authority_id.clone(), entry.clone()))
        });
        let Some((authority_id, entry)) = found else {
            return Ok(None);
        };
        let descriptor = entry.descriptor(ch_project_id, &authority_id);
        let already_retired = self
            .retired
            .get(ch_project_id)
            .is_some_and(|entries| entries.contains_key(user));
        if !already_retired && self.restricted_len() + self.retired_len() >= MAX_RESTRICTED_ENTRIES
        {
            return Err(Error::Readers(format!(
                "reader manifest already has {MAX_RESTRICTED_ENTRIES} restricted and retired \
                 descriptors"
            )));
        }
        let entries = self
            .restricted
            .get_mut(ch_project_id)
            .expect("the project map was present");
        entries.remove(&authority_id);
        if entries.is_empty() {
            self.restricted.remove(ch_project_id);
        }
        self.retired
            .entry(ch_project_id.to_owned())
            .or_default()
            .insert(user.to_owned(), RetiredEntry::from_entry(&entry));
        Ok(Some(descriptor))
    }

    /// The nonsecret descriptor bootstrap published for this exact access
    /// context, if the mounted document still carries its credential.
    ///
    /// Runtime roles use this instead of re-running the admin readiness
    /// checks: the writer grant cannot see the private registry, and the API
    /// must not gain bootstrap privileges. A missing entry is unready, not a
    /// fallback.
    pub fn published_descriptor(
        &self,
        ch_project_id: &str,
        access: &EffectiveAccess,
    ) -> Option<RestrictedDescriptor> {
        self.restricted_descriptors(ch_project_id)
            .into_iter()
            .find(|descriptor| descriptor.matches(ch_project_id, access))
    }

    fn duplicate(&self) -> Self {
        Self {
            projects: self.projects.clone(),
            restricted: self.restricted.clone(),
            retired: self.retired.clone(),
        }
    }

    fn check_total_bound(&self) -> Result<()> {
        if self.restricted_len() + self.retired_len() > MAX_RESTRICTED_ENTRIES {
            return Err(Error::Readers(format!(
                "reader manifest has more than {MAX_RESTRICTED_ENTRIES} restricted and retired \
                 descriptors"
            )));
        }
        Ok(())
    }

    fn restricted_entry(&self, descriptor: &RestrictedDescriptor) -> Option<&RestrictedEntry> {
        self.restricted
            .get(&descriptor.project)?
            .get(&descriptor.authority_id)
            .filter(|entry| entry.matches(descriptor))
    }
}

fn validate_password(password: &str) -> Result<()> {
    if password.is_empty() || password.len() > MAX_PASSWORD_BYTES {
        return Err(Error::Readers(
            "reader password is empty or longer than the limit".into(),
        ));
    }
    if password.chars().any(char::is_control) {
        return Err(Error::Readers(
            "reader password contains a control character".into(),
        ));
    }
    Ok(())
}

fn validate_authority_id(authority_id: &str) -> Result<()> {
    if authority_id.is_empty()
        || authority_id.len() > MAX_AUTHORITY_BYTES
        || !authority_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b':'))
    {
        return Err(Error::Readers(
            "reader manifest authority id is not a bounded opaque id".into(),
        ));
    }
    Ok(())
}

fn validate_surface(surface: &str) -> Result<()> {
    let Some(suffix) = surface.strip_prefix(SURFACE_PREFIX) else {
        return Err(Error::Readers(
            "reader manifest restricted user is not a turmeric surface".into(),
        ));
    };
    if suffix.is_empty()
        || surface.len() > MAX_SURFACE_BYTES
        || !suffix
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(Error::Readers(
            "reader manifest restricted user is not a valid surface name".into(),
        ));
    }
    Ok(())
}

fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn validate_descriptor_fields(
    authority_revision: i64,
    schema_revision: u64,
    digest: &str,
) -> Result<()> {
    if authority_revision < 0 || schema_revision == 0 || !valid_digest(digest) {
        return Err(Error::Readers(
            "reader manifest restricted entry has an invalid revision or digest".into(),
        ));
    }
    Ok(())
}

fn validate_sources(user: &str, sources: &RestrictedSources) -> Result<()> {
    if sources.events != format!("{user}.events") || !valid_source(&sources.identity) {
        return Err(Error::Readers(
            "reader manifest restricted entry names non-canonical sources".into(),
        ));
    }
    // A document written before the replay source existed carries no value.
    // It still parses so the rest of the mount stays usable, but the entry
    // never matches a fresh descriptor: the expected replay source is
    // nonempty, so the capability fails closed until sync republishes it.
    if !sources.replay.is_empty()
        && (sources.replay != format!("{user}.replay_index") || !valid_source(&sources.replay))
    {
        return Err(Error::Readers(
            "reader manifest restricted entry names a non-canonical replay source".into(),
        ));
    }
    Ok(())
}

fn validate_project_authorities<T>(
    ch_project_id: &str,
    entries: &BTreeMap<String, T>,
) -> Result<()> {
    user_name(ch_project_id)
        .map_err(|_| Error::Readers("reader manifest project key is not a ch_project_id".into()))?;
    for authority_id in entries.keys() {
        validate_authority_id(authority_id)?;
    }
    Ok(())
}
fn valid_source(source: &str) -> bool {
    !source.is_empty()
        && source.len() <= MAX_SOURCE_BYTES
        && source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

struct ReaderState {
    manifest: ReaderManifest,
    stamp: Option<(SystemTime, u64)>,
}

/// Shared manifest state. A capability holds the same store so its lifecycle
/// check observes the same reloads as the factory.
struct ReaderStore {
    path: Option<PathBuf>,
    state: RwLock<ReaderState>,
}

/// The metadata a reload compares. The path is never included in the error.
fn stamp(path: &Path) -> Result<(SystemTime, u64)> {
    let unreadable =
        || Error::Readers("reader manifest is not readable; check the mounted document".into());
    let metadata = std::fs::metadata(path).map_err(|_| unreadable())?;
    let modified = metadata.modified().map_err(|_| unreadable())?;
    Ok((modified, metadata.len()))
}

fn digest_bytes(bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

/// The mounted bytes, bounded before they are parsed.
fn read_bounded(path: &Path) -> Result<Vec<u8>> {
    let file = std::fs::File::open(path).map_err(|_| {
        Error::Readers("reader manifest is not readable; check the mounted document".into())
    })?;
    let mut bytes = Vec::new();
    file.take((MAX_MANIFEST_BYTES as u64) + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| {
            Error::Readers("reader manifest is not readable; check the mounted document".into())
        })?;
    Ok(bytes)
}

/// The error for a poisoned manifest lock. It names no path or password.
fn unavailable() -> Error {
    Error::Readers("reader manifest is unavailable".into())
}

impl ReaderStore {
    fn new(manifest: ReaderManifest) -> Self {
        Self {
            path: None,
            state: RwLock::new(ReaderState {
                manifest,
                stamp: None,
            }),
        }
    }

    fn mounted(path: PathBuf) -> Result<Self> {
        // Stamp first: a replacement racing this load leaves the old stamp in
        // place, so the next lookup reloads instead of serving stale
        // credentials under a new stamp.
        let stamp = stamp(&path)?;
        let bytes = read_bounded(&path)?;
        let manifest = ReaderManifest::parse(&bytes)?;
        Ok(Self {
            path: Some(path),
            state: RwLock::new(ReaderState {
                manifest,
                stamp: Some(stamp),
            }),
        })
    }

    /// Runs `lookup` against the manifest current for this request.
    ///
    /// A mounted file is checked by stamp. A changed stamp is reloaded while
    /// the write lock is held, and `lookup` runs under that same guard. Loads
    /// and publishes are serialized, so a read started before a replacement
    /// cannot publish over a newer document, and no request pairs a stamp check
    /// from one document with a lookup in another. A failed reload leaves the
    /// previous document in memory but fails this request closed; the next
    /// request retries.
    fn lookup<T>(&self, lookup: impl FnOnce(&ReaderManifest) -> Result<T>) -> Result<T> {
        let Some(path) = &self.path else {
            let state = self.state.read().map_err(|_| unavailable())?;
            return lookup(&state.manifest);
        };
        let current = stamp(path)?;
        {
            let state = self.state.read().map_err(|_| unavailable())?;
            if state.stamp == Some(current) {
                return lookup(&state.manifest);
            }
        }
        let mut state = self.state.write().map_err(|_| unavailable())?;
        // Re-stat under the write lock: the stamp must describe the bytes read
        // below, and another request may already have published this document.
        let current = stamp(path)?;
        if state.stamp != Some(current) {
            let bytes = read_bounded(path)?;
            state.manifest = ReaderManifest::parse(&bytes)?;
            state.stamp = Some(current);
        }
        lookup(&state.manifest)
    }
}

/// Builds ClickHouse clients for project readers and restricted surfaces.
///
/// The URL is the deployment's ClickHouse HTTP endpoint. The user and
/// password come only from a mounted manifest entry selected by trusted
/// server-side values. There is no writer client to fall back to.
#[derive(Clone)]
pub struct ReaderFactory {
    url: String,
    store: Arc<ReaderStore>,
}

impl std::fmt::Debug for ReaderFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderFactory")
            .field("url", &self.url)
            .field("projects", &self.len())
            .field("restricted", &self.restricted_len())
            .finish()
    }
}

impl ReaderFactory {
    /// A factory for `url` using the credentials in `manifest`.
    pub fn new(url: impl Into<String>, manifest: ReaderManifest) -> Self {
        Self {
            url: url.into(),
            store: Arc::new(ReaderStore::new(manifest)),
        }
    }

    /// A factory that reloads `path` before a read when its metadata changes.
    /// The initial load is fallible, so a bad or obsolete mount fails startup.
    pub fn mounted(url: impl Into<String>, path: impl Into<PathBuf>) -> Result<Self> {
        Ok(Self {
            url: url.into(),
            store: Arc::new(ReaderStore::mounted(path.into())?),
        })
    }

    /// The number of project readers currently loaded.
    pub fn len(&self) -> usize {
        self.store
            .state
            .read()
            .map_or(0, |state| state.manifest.len())
    }

    /// The number of restricted credentials currently loaded.
    pub fn restricted_len(&self) -> usize {
        self.store
            .state
            .read()
            .map_or(0, |state| state.manifest.restricted_len())
    }

    /// Whether the current document carries no credentials.
    pub fn is_empty(&self) -> bool {
        self.len() == 0 && self.restricted_len() == 0
    }

    /// The explicit no-policy project-reader path.
    ///
    /// The caller must already have established that the subject has no
    /// policy assignments in the project (`EffectiveScope::Unrestricted`),
    /// or be the operator path for a platform token, which cannot carry a
    /// binding. Missing, revoked and invalid project ids fail closed. The error
    /// does not contain the password or the file path.
    /// The descriptor bootstrap published for `access`, reloaded from the
    /// current mount. `None` when the context is unready, stale or absent.
    pub fn published_descriptor(
        &self,
        ch_project_id: &str,
        access: &EffectiveAccess,
    ) -> Option<RestrictedDescriptor> {
        self.store
            .lookup(|manifest| Ok(manifest.published_descriptor(ch_project_id, access)))
            .ok()
            .flatten()
    }

    pub fn project_capability(&self, ch_project_id: &str) -> Result<ReadCapability> {
        let user = user_name(ch_project_id)?;
        self.store.lookup(|manifest| {
            let Some(entry) = manifest.projects.get(ch_project_id) else {
                return Err(Error::Readers(
                    "no project-reader credential for this project".into(),
                ));
            };
            Ok(ReadCapability {
                client: Client::default()
                    .with_url(&self.url)
                    .with_user(user.as_str())
                    .with_password(entry.password.as_str()),
                project: ch_project_id.to_owned(),
                project_id: None,
                descriptor: None,
                sources: project_sources(ch_project_id),
                hidden_columns: Vec::new(),
                credential: digest_bytes(entry.password.as_bytes()),
                restrictions: None,
                store: Arc::clone(&self.store),
            })
        })
    }

    /// The one trusted read capability selection.
    ///
    /// `project` and `access` are server-derived. `descriptor` is the ready
    /// descriptor [`crate::restricted_descriptor`] returned for exactly that
    /// context; an unrestricted context passes `None`. Every mismatch fails:
    /// a restricted context without a ready descriptor, a stale descriptor, a
    /// descriptor for another project, or an unrestricted context carrying a
    /// restricted descriptor. No path falls back to the project reader or the
    /// writer.
    pub fn capability(
        &self,
        project: &Project,
        access: &EffectiveAccess,
        descriptor: Option<&RestrictedDescriptor>,
    ) -> Result<ReadCapability> {
        if access.project_id != project.id {
            return Err(Error::Readers(
                "effective access belongs to another project".into(),
            ));
        }
        match (&access.scope, descriptor) {
            (EffectiveScope::Unrestricted, None) => {
                self.project_for(Some(project.id), &project.ch_project_id)
            }
            (EffectiveScope::Unrestricted, Some(_)) => Err(Error::Readers(
                "a restricted descriptor was supplied for an unrestricted access context".into(),
            )),
            (EffectiveScope::Restricted(_), None) => Err(Error::Readers(
                "restricted access has no ready descriptor".into(),
            )),
            (EffectiveScope::Restricted(_), Some(descriptor)) => {
                if !descriptor.matches(&project.ch_project_id, access) {
                    return Err(Error::Readers(
                        "restricted descriptor is stale for the effective access context".into(),
                    ));
                }
                self.restricted_for(project, access, descriptor)
            }
        }
    }

    fn project_for(&self, project_id: Option<Uuid>, ch_project_id: &str) -> Result<ReadCapability> {
        let user = user_name(ch_project_id)?;
        self.store.lookup(|manifest| {
            let Some(entry) = manifest.projects.get(ch_project_id) else {
                return Err(Error::Readers(
                    "no project-reader credential for this project".into(),
                ));
            };
            Ok(ReadCapability {
                client: Client::default()
                    .with_url(&self.url)
                    .with_user(user.as_str())
                    .with_password(entry.password.as_str()),
                project: ch_project_id.to_owned(),
                project_id,
                descriptor: None,
                sources: project_sources(ch_project_id),
                hidden_columns: Vec::new(),
                credential: digest_bytes(entry.password.as_bytes()),
                restrictions: None,
                store: Arc::clone(&self.store),
            })
        })
    }

    fn restricted_for(
        &self,
        project: &Project,
        access: &EffectiveAccess,
        descriptor: &RestrictedDescriptor,
    ) -> Result<ReadCapability> {
        if descriptor.project != project.ch_project_id || descriptor.project_id != project.id {
            return Err(Error::Readers(
                "restricted descriptor belongs to another project".into(),
            ));
        }
        self.store.lookup(|manifest| {
            let Some(entry) = manifest.restricted_entry(descriptor) else {
                return Err(Error::Readers(
                    "no restricted-reader credential matches the ready descriptor".into(),
                ));
            };
            Ok(ReadCapability {
                client: Client::default()
                    .with_url(&self.url)
                    .with_user(entry.user.as_str())
                    .with_password(entry.password.as_str()),
                project: descriptor.project.clone(),
                project_id: Some(descriptor.project_id),
                descriptor: Some(descriptor.clone()),
                sources: entry.sources.clone(),
                hidden_columns: access.hidden_columns().to_vec(),
                credential: digest_bytes(entry.password.as_bytes()),
                restrictions: match &access.scope {
                    EffectiveScope::Restricted(restrictions) => Some(restrictions.clone()),
                    EffectiveScope::Unrestricted => None,
                },
                store: Arc::clone(&self.store),
            })
        })
    }
}

fn project_sources(ch_project_id: &str) -> RestrictedSources {
    RestrictedSources {
        events: format!("{}.events", crate::DATABASE),
        identity: identity_dictionary_name(ch_project_id),
        replay: format!("{}.replay_index", crate::DATABASE),
    }
}

/// One already-issued reader client with the trusted context it was issued
/// for.
///
/// A capability is not a password container and its `Debug` omits the client.
/// [`ReadCapability::client`] is the only handoff to a query; use
/// [`ReadCapability::check`] before execution and before delivering a result
/// so a replaced document, revoked entry or changed effective authority is
/// observed by an already-issued client.
#[derive(Clone)]
pub struct ReadCapability {
    client: Client,
    project: String,
    project_id: Option<Uuid>,
    descriptor: Option<RestrictedDescriptor>,
    sources: RestrictedSources,
    /// The effective restriction this capability enforces, or `None` for the
    /// deliberate no-policy project reader. The compiler uses it only to
    /// refuse analyses that require a hidden structural column; native
    /// enforcement remains the surface's.
    restrictions: Option<Restrictions>,
    store: Arc<ReaderStore>,
    /// Hidden physical columns of the effective restriction. The compiler
    /// masks them in the surface view and the replay route fails closed when
    /// one it structurally needs (the session id) is hidden.
    hidden_columns: Vec<ColumnSelector>,
    /// SHA-256 of the password this capability was issued with. It is not
    /// printed and is compared only against the capability's own entry.
    credential: [u8; 32],
}

impl std::fmt::Debug for ReadCapability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadCapability")
            .field("project", &self.project)
            .field("restricted", &self.descriptor.is_some())
            .field(
                "authority",
                &self
                    .descriptor
                    .as_ref()
                    .map(|descriptor| descriptor.authority_id.as_str()),
            )
            .finish()
    }
}

impl ReadCapability {
    /// The authenticated client. It is the only reader handoff; there is no
    /// writer fallback.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// The authenticated `ch_project_id`.
    pub fn project(&self) -> &str {
        &self.project
    }

    /// The event view a restricted reader compiles against, or `None` for the
    /// project reader's base-table leaf.
    pub fn events_view(&self) -> Option<String> {
        self.descriptor
            .as_ref()
            .map(|descriptor| descriptor.events_view())
    }

    /// The authorized control-plane project id when the capability was issued
    /// through [`ReaderFactory::capability`].
    pub fn project_id(&self) -> Option<Uuid> {
        self.project_id
    }

    /// The ready restricted descriptor, or `None` for the deliberate no-policy
    /// project reader.
    pub fn descriptor(&self) -> Option<&RestrictedDescriptor> {
        self.descriptor.as_ref()
    }

    /// Whether this capability must enforce a restricted surface.
    pub fn is_restricted(&self) -> bool {
        self.descriptor.is_some()
    }

    /// The canonical safe event source and identity dictionary for this
    /// capability. A project reader uses `turmeric.events`; a restricted
    /// reader uses the surface view prepared by the provisioner.
    pub fn sources(&self) -> &RestrictedSources {
        &self.sources
    }

    /// Whether the effective restriction hides `selector` from this reader.
    /// A hidden projected column is a typed NULL in the surface view; a route
    /// whose output structure depends on it must fail closed instead.
    pub fn hides(&self, selector: ColumnSelector) -> bool {
        self.hidden_columns.contains(&selector)
    }

    /// Refuses this capability unless it still belongs to `access` and the
    /// mounted document still carries exactly that credential.
    ///
    /// A changed document is re-read first, so replacing, removing or
    /// malforming the mount is observed here even by a client issued before
    /// the change. The error contains no password or path.
    pub fn check(&self, access: &EffectiveAccess) -> Result<()> {
        self.store
            .lookup(|manifest| match (&self.descriptor, &access.scope) {
                (None, EffectiveScope::Unrestricted) => {
                    if self.project_id.is_some_and(|id| id != access.project_id) {
                        return Err(Error::Readers(
                            "read capability belongs to another effective access context".into(),
                        ));
                    }
                    let Some(entry) = manifest.projects.get(&self.project) else {
                        return Err(Error::Readers(
                            "project-reader credential was revoked".into(),
                        ));
                    };
                    if digest_bytes(entry.password.as_bytes()) != self.credential {
                        return Err(Error::Readers(
                            "reader credential was replaced; the in-flight read must restart"
                                .into(),
                        ));
                    }
                    Ok(())
                }
                (Some(descriptor), EffectiveScope::Restricted(_)) => {
                    if !descriptor.matches(&self.project, access) {
                        return Err(Error::Readers(
                            "effective authority changed; the read capability is stale".into(),
                        ));
                    }
                    let Some(entry) = manifest.restricted_entry(descriptor) else {
                        return Err(Error::Readers(
                            "restricted-reader credential was revoked or replaced".into(),
                        ));
                    };
                    if digest_bytes(entry.password.as_bytes()) != self.credential {
                        return Err(Error::Readers(
                            "restricted-reader credential was replaced; the in-flight read must \
                             restart"
                                .into(),
                        ));
                    }
                    Ok(())
                }
                _ => Err(Error::Readers(
                    "read capability does not match the effective access context".into(),
                )),
            })
    }

    /// Refuses this capability when the mounted document no longer carries it.
    ///
    /// This is the project-reader lifecycle check for callers that do not have
    /// an [`EffectiveAccess`] to compare (the operator path).
    pub fn check_current(&self) -> Result<()> {
        self.store.lookup(|manifest| {
            let Some(entry) = manifest.projects.get(&self.project) else {
                return Err(Error::Readers(
                    "project-reader credential was revoked".into(),
                ));
            };
            if digest_bytes(entry.password.as_bytes()) != self.credential {
                return Err(Error::Readers(
                    "reader credential was replaced; the in-flight read must restart".into(),
                ));
            }
            Ok(())
        })
    }
}

/// The query compiler's trusted capability seam. The project reader uses the
/// canonical project mapping and stored property columns; a restricted reader
/// uses its surface view, has no stored columns, and carries the normalized
/// restriction so compilation can refuse a hidden structural input.
impl turmeric_query::ReadCapability for ReadCapability {
    fn client(&self) -> &Client {
        &self.client
    }

    fn ch_project_id(&self) -> &str {
        &self.project
    }

    fn event_source(&self) -> &str {
        &self.sources.events
    }

    fn identity_source(&self) -> &str {
        &self.sources.identity
    }

    fn has_materialized_properties(&self) -> bool {
        self.descriptor.is_none()
    }

    fn restrictions(&self) -> Option<&Restrictions> {
        self.restrictions.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use turmeric_query::{
        AccessSubject, Authority, FilterOperator, FilterSource, FilterValue, PropertyFilter,
        Restrictions,
    };

    fn project(id: Uuid) -> Project {
        Project {
            id,
            org_id: Uuid::new_v4(),
            slug: "acme".into(),
            name: "Acme".into(),
            ch_project_id: "acme-web".into(),
            version: 1,
            managed_by: None,
            created_at: chrono::Utc::now(),
        }
    }

    fn access(project_id: Uuid, revision: i64) -> EffectiveAccess {
        EffectiveAccess {
            project_id,
            subject: AccessSubject::Member(Uuid::new_v4()),
            authority: Authority {
                id: format!("authority-{revision}"),
                revision,
            },
            scope: EffectiveScope::Restricted(Restrictions {
                predicates: vec![PropertyFilter {
                    source: FilterSource::Event,
                    group_type: None,
                    key: "environment".into(),
                    operator: FilterOperator::Is,
                    values: vec![FilterValue::String("production".into())],
                }],
                hidden_columns: Vec::new(),
                hidden_keys: Vec::new(),
            }),
            policies: Vec::new(),
        }
    }

    fn descriptor(project_id: Uuid, access: &EffectiveAccess) -> RestrictedDescriptor {
        let EffectiveScope::Restricted(restrictions) = &access.scope else {
            panic!("restricted")
        };
        let (surface, digest) =
            crate::restricted_surface_name("acme-web", restrictions).expect("surface");
        RestrictedDescriptor {
            project: "acme-web".into(),
            project_id,
            user: surface.clone(),
            authority_id: access.authority.id.clone(),
            authority_revision: access.authority.revision,
            restriction_digest: digest,
            schema_revision: crate::RESTRICTED_SCHEMA_REVISION,
            sources: RestrictedSources {
                events: format!("{surface}.events"),
                identity: "person_identity_acme-web".into(),
                replay: format!("{surface}.replay_index"),
            },
        }
    }

    fn document(projects: &str, restricted: &str) -> String {
        format!(r#"{{"version":2,"projects":{{{projects}}},"restricted":{{{restricted}}}}}"#)
    }

    #[test]
    fn parses_the_one_versioned_document_and_reports_counts_without_secrets() {
        let manifest = ReaderManifest::parse(
            document(
                r#""acme-web":{"password":"project-secret"}"#,
                r#""acme-web":{"authority-1":{"project_id":"00000000-0000-0000-0000-000000000001","user":"turmeric_r_abc123","authority_revision":7,"restriction_digest":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","schema_revision":5,"sources":{"events":"turmeric_r_abc123.events","identity":"person_identity_acme-web"},"password":"restricted-secret"}}"#,
            )
            .as_bytes(),
        )
        .expect("manifest");
        assert_eq!(manifest.len(), 1);
        assert_eq!(manifest.restricted_len(), 1);
        assert!(manifest.contains("acme-web"));
        assert_eq!(
            manifest.project_password("acme-web"),
            Some("project-secret")
        );
        assert_eq!(
            manifest.restricted_password_for_surface("acme-web", "turmeric_r_abc123"),
            Some("restricted-secret")
        );
        let rendered = format!("{manifest:?}");
        assert!(!rendered.contains("project-secret"));
        assert!(!rendered.contains("restricted-secret"));
    }

    #[test]
    fn rejects_the_retired_unversioned_document_with_an_actionable_cutover() {
        for bytes in [
            br#"{"projects":{"acme-web":{"password":"secret"}}}"#.as_slice(),
            br#"{"version":1,"projects":{"acme-web":{"password":"secret"}}}"#.as_slice(),
            br#"{"version":3,"projects":{}}"#.as_slice(),
        ] {
            let error = ReaderManifest::parse(bytes).unwrap_err().to_string();
            assert!(
                error.contains("version") || error.contains("unversioned"),
                "{error}"
            );
            assert!(
                error.contains("bootstrap") || error.contains("version"),
                "{error}"
            );
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[test]
    fn rejects_unknown_fields_bad_keys_and_bounds() {
        let too_large = vec![b'x'; MAX_MANIFEST_BYTES + 1];
        assert!(ReaderManifest::parse(&too_large).is_err());

        let unknown = document(
            r#""acme-web":{"password":"secret","path":"/etc/passwd"}"#,
            "",
        );
        assert!(ReaderManifest::parse(unknown.as_bytes()).is_err());

        let bad_key = document(r#""Acme Web":{"password":"secret"}"#, "");
        assert!(ReaderManifest::parse(bad_key.as_bytes()).is_err());

        let empty_password = document(r#""acme-web":{"password":""}"#, "");
        assert!(ReaderManifest::parse(empty_password.as_bytes()).is_err());

        let too_many = (0..=MAX_PROJECTS)
            .map(|index| format!(r#""p{index}":{{"password":"secret"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        assert!(ReaderManifest::parse(document(&too_many, "").as_bytes()).is_err());

        let non_canonical = document(
            "",
            r#""acme-web":{"authority-1":{"project_id":"00000000-0000-0000-0000-000000000001","user":"turmeric_r_abc123","authority_revision":7,"restriction_digest":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","schema_revision":5,"sources":{"events":"other.events","identity":"person_identity_acme-web"},"password":"secret"}}"#,
        );
        assert!(ReaderManifest::parse(non_canonical.as_bytes()).is_err());

        let bad_digest = document(
            "",
            r#""acme-web":{"authority-1":{"project_id":"00000000-0000-0000-0000-000000000001","user":"turmeric_r_abc123","authority_revision":7,"restriction_digest":"digest","schema_revision":5,"sources":{"events":"turmeric_r_abc123.events","identity":"person_identity_acme-web"},"password":"secret"}}"#,
        );
        let error = ReaderManifest::parse(bad_digest.as_bytes())
            .expect_err("a non-hex digest is rejected")
            .to_string();
        assert!(error.contains("digest"), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }

    #[test]
    fn retired_entries_share_the_live_bound_and_the_descriptor_shape() {
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let retired = format!(
            r#"{{"version":2,"projects":{{}},"restricted":{{}},"retired":{{"acme-web":{{"authority-1":{{"project_id":"00000000-0000-0000-0000-000000000001","user":"turmeric_r_abc123","authority_revision":7,"restriction_digest":"{digest}","schema_revision":5,"sources":{{"events":"turmeric_r_abc123.events","identity":"person_identity_acme-web"}}}}}}}}}}"#
        );
        let manifest = ReaderManifest::parse(retired.as_bytes()).expect("retired entry");
        assert_eq!(manifest.retired_len(), 1);
        assert_eq!(manifest.restricted_len(), 0);

        let malformed = retired.replace(digest, "digest");
        let error = ReaderManifest::parse(malformed.as_bytes())
            .expect_err("a retired entry uses the same digest shape")
            .to_string();
        assert!(error.contains("digest"), "{error}");

        // A retired descriptor counts even though it carries no password.
        let mut manifest = ReaderManifest::parse(retired.as_bytes()).expect("retired entry");
        let project_id = Uuid::new_v4();
        let effective = access(project_id, 1);
        let entry = descriptor(project_id, &effective);
        manifest
            .set_restricted(&entry, "secret")
            .expect("one retired entry leaves room");
        assert_eq!(
            manifest.restricted_len() + manifest.retired_len(),
            2,
            "a retired descriptor counts toward the same ceiling as a live one"
        );
        let keep = BTreeSet::from([entry.authority_id.clone()]);
        assert!(manifest.retain_restricted("acme-web", &keep).is_empty());
        assert_eq!(manifest.retired_len(), 1);
    }

    #[test]
    fn rotation_preflight_refuses_a_full_document_before_a_password_is_lost() {
        let mut count_full = ReaderManifest::empty();
        for index in 0..MAX_PROJECTS {
            count_full
                .set_project(&format!("p{index}"), "secret")
                .unwrap();
        }
        assert!(count_full.ensure_room_for_project("fresh").is_err());
        // Replacing an existing entry does not grow the project map.
        count_full
            .ensure_room_for_project("p0")
            .expect("replacing an existing entry fits");

        let mut byte_full = ReaderManifest::empty();
        let password = "x".repeat(MAX_PASSWORD_BYTES);
        for index in 0..256 {
            byte_full
                .set_project(&format!("p{index:03}"), &password)
                .unwrap();
        }
        assert!(
            byte_full.to_bytes().is_err(),
            "the document is over its byte limit"
        );
        let error = byte_full
            .ensure_room_for_project("fresh")
            .expect_err("a new project cannot fit")
            .to_string();
        assert!(error.contains("limit"), "{error}");
        assert!(!error.contains(&password), "{error}");

        let project_id = Uuid::new_v4();
        let effective = access(project_id, 3);
        let descriptor = descriptor(project_id, &effective);
        assert!(byte_full.ensure_room_for_restricted(&[descriptor]).is_err());
    }

    /// A same-authority replacement publishes the retired entry as well as the
    /// new one. The preflight must count both: a document where the
    /// replacement alone still fits, but the replacement plus the retired
    /// entry does not, has to refuse before any native surface is created.
    #[test]
    fn replacement_preflight_counts_the_retired_entry_it_publishes() {
        let project_id = Uuid::new_v4();
        let effective = access(project_id, 3);
        let replacement = descriptor(project_id, &effective);
        let mut displaced = replacement.clone();
        displaced.schema_revision = crate::RESTRICTED_SCHEMA_REVISION - 1;
        displaced.user = "turmeric_r_previous".into();
        displaced.sources.events = "turmeric_r_previous.events".into();
        displaced.sources.replay = "turmeric_r_previous.replay_index".into();
        assert_ne!(displaced.user, replacement.user);
        assert_eq!(displaced.authority_id, replacement.authority_id);

        // The retired entry a replacement adds is small, so project-password
        // padding (one entry per project) cannot land inside its width. The
        // digest is serialized verbatim and is not re-checked on the way out,
        // so lengthening it places the document a few bytes under the limit:
        // the replacement, which overwrites the displaced entry, still fits,
        // and the retired copy of that entry pushes it over.
        let mut manifest = ReaderManifest::empty();
        manifest
            .set_restricted(&displaced, "secret")
            .expect("the displaced entry fits on its own");
        let room = MAX_MANIFEST_BYTES - manifest.to_bytes().expect("baseline").len();
        displaced
            .restriction_digest
            .push_str(&"ab".repeat(room / 2));
        let mut manifest = ReaderManifest::empty();
        manifest
            .set_restricted(&displaced, "secret")
            .expect("the padded displaced entry fits");
        let slack = MAX_MANIFEST_BYTES - manifest.to_bytes().expect("padded").len();
        assert!(
            slack < 64,
            "the padding should leave only a few spare bytes, left {slack}"
        );

        let replacement_only = ReaderManifest::empty();
        replacement_only
            .ensure_room_for_restricted(std::slice::from_ref(&replacement))
            .expect("the replacement alone still fits");
        let error = manifest
            .ensure_room_for_restricted(std::slice::from_ref(&replacement))
            .expect_err("the replacement plus its retired entry does not fit")
            .to_string();
        assert!(error.contains("limit"), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }

    #[test]
    fn selection_requires_a_ready_matching_descriptor_and_never_falls_back() {
        let project_id = Uuid::new_v4();
        let project = project(project_id);
        let effective = access(project_id, 3);
        let descriptor = descriptor(project_id, &effective);
        let mut manifest = ReaderManifest::empty();
        manifest.set_project("acme-web", "project-secret").unwrap();
        manifest
            .set_restricted(&descriptor, "restricted-secret")
            .unwrap();
        let factory = ReaderFactory::new("http://127.0.0.1:8123", manifest);

        let restricted = factory
            .capability(&project, &effective, Some(&descriptor))
            .expect("restricted capability");
        assert!(restricted.is_restricted());
        assert_eq!(restricted.descriptor(), Some(&descriptor));
        assert_eq!(restricted.sources(), &descriptor.sources);
        restricted
            .check(&effective)
            .expect("current restricted capability");

        assert!(factory.capability(&project, &effective, None).is_err());
        let older = access(project_id, 2);
        assert!(
            factory
                .capability(&project, &older, Some(&descriptor))
                .is_err()
        );

        let unrestricted = EffectiveAccess {
            project_id,
            subject: AccessSubject::Member(Uuid::new_v4()),
            authority: Authority {
                id: "unrestricted".into(),
                revision: 3,
            },
            scope: EffectiveScope::Unrestricted,
            policies: Vec::new(),
        };
        assert!(
            factory
                .capability(&project, &unrestricted, Some(&descriptor))
                .is_err()
        );
        let project_reader = factory
            .capability(&project, &unrestricted, None)
            .expect("project capability");
        assert!(!project_reader.is_restricted());
        assert_eq!(project_reader.sources().events, "turmeric.events");
        project_reader
            .check(&unrestricted)
            .expect("current project capability");
    }

    #[test]
    fn a_previous_enforcement_revision_is_refused_until_the_document_is_republished() {
        let project_id = Uuid::new_v4();
        let project = project(project_id);
        let access = access(project_id, 3);
        let descriptor = descriptor(project_id, &access);
        // A mount written under the previous enforcement revision still loads
        // and keeps every other credential usable, but publishes no ready
        // descriptor: the stored values predate the current expression, so the
        // surface fails closed until sync backfills and republishes it.
        let legacy = document(
            r#""acme-web":{"password":"project-secret"}"#,
            &format!(
                r#""acme-web":{{"{}":{{"project_id":"{}","user":"{}","authority_revision":{},"restriction_digest":"{}","schema_revision":{},"sources":{{"events":"{}.events","identity":"person_identity_acme-web"}},"password":"restricted-secret"}}}}"#,
                descriptor.authority_id,
                project_id,
                descriptor.user,
                descriptor.authority_revision,
                descriptor.restriction_digest,
                descriptor.schema_revision - 1,
                descriptor.user
            ),
        );
        let manifest = ReaderManifest::parse(legacy.as_bytes()).expect("legacy document");
        assert_eq!(manifest.restricted_len(), 1);
        let factory = ReaderFactory::new("http://127.0.0.1:8123", manifest);
        assert!(factory.published_descriptor("acme-web", &access).is_none());
        let error = factory
            .capability(&project, &access, Some(&descriptor))
            .expect_err("a previous-revision entry never matches the current contract")
            .to_string();
        assert!(!error.contains("restricted-secret"), "{error}");
        assert!(factory.project_capability("acme-web").is_ok());
    }

    #[test]
    fn an_issued_capability_observes_its_own_credential_not_unrelated_rewrites() {
        let dir = std::env::temp_dir().join(format!("turmeric-readers-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        let project_id = Uuid::new_v4();
        let project = project(project_id);
        let access = access(project_id, 3);
        let descriptor = descriptor(project_id, &access);

        let mut manifest = ReaderManifest::empty();
        manifest.set_project("acme-web", "project-secret").unwrap();
        manifest.set_project("other-web", "other-secret").unwrap();
        manifest
            .set_restricted(&descriptor, "restricted-secret")
            .unwrap();
        manifest.write(&path).unwrap();

        let factory = ReaderFactory::mounted("http://127.0.0.1:8123", &path).unwrap();
        let restricted = factory
            .capability(&project, &access, Some(&descriptor))
            .unwrap();
        let other = factory.project_capability("other-web").unwrap();
        assert!(!format!("{restricted:?}").contains("restricted-secret"));

        // Onboarding another project rewrites the document but keeps this
        // capability's own entry. An already-issued project or restricted
        // client must survive it; only its own credential is authoritative.
        let mut unrelated = ReaderManifest::empty();
        unrelated.set_project("other-web", "other-secret").unwrap();
        unrelated.set_project("third-web", "third-secret").unwrap();
        unrelated
            .set_restricted(&descriptor, "restricted-secret")
            .unwrap();
        unrelated.write(&path).unwrap();
        other.check_current().expect("unrelated project rewrite");
        restricted
            .check(&access)
            .expect("unrelated restricted rewrite");
        assert!(
            factory
                .capability(&project, &access, Some(&descriptor))
                .is_ok()
        );

        // Replacing this capability's own password, or removing its entry,
        // stops the already-issued client.
        let mut replaced = ReaderManifest::empty();
        replaced.set_project("other-web", "other-secret").unwrap();
        replaced
            .set_restricted(&descriptor, "restricted-secret-2")
            .unwrap();
        replaced.write(&path).unwrap();
        restricted
            .check(&access)
            .expect_err("restricted replacement");
        other.check_current().expect("unrelated rewrite again");

        let mut project_rewritten = ReaderManifest::empty();
        project_rewritten
            .set_project("other-web", "other-secret")
            .unwrap();
        project_rewritten
            .set_project("acme-web", "project-secret-2")
            .unwrap();
        project_rewritten.write(&path).unwrap();
        assert!(factory.capability(&project, &access, None).is_err());
        let unrestricted = EffectiveAccess {
            project_id,
            subject: AccessSubject::Member(Uuid::new_v4()),
            authority: Authority {
                id: "unrestricted".into(),
                revision: 3,
            },
            scope: EffectiveScope::Unrestricted,
            policies: Vec::new(),
        };
        let old_project = factory.capability(&project, &unrestricted, None).unwrap();
        let mut changed_again = ReaderManifest::empty();
        changed_again
            .set_project("acme-web", "project-secret-3")
            .unwrap();
        changed_again.write(&path).unwrap();
        old_project
            .check(&unrestricted)
            .expect_err("project password replacement");

        // Malformed and removed documents fail closed; a fresh valid document
        // restores only what it actually carries.
        std::fs::write(&path, b"{not json").unwrap();
        other.check_current().expect_err("malformed document");
        std::fs::remove_file(&path).unwrap();
        assert!(factory.project_capability("other-web").is_err());

        let mut restored = ReaderManifest::empty();
        restored.set_project("other-web", "other-secret").unwrap();
        restored.write(&path).unwrap();
        factory.project_capability("other-web").unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_is_bounded_and_round_trips() {
        let dir = std::env::temp_dir().join(format!("turmeric-readers-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        let mut manifest = ReaderManifest::empty();
        manifest.set_project("acme-web", "project-secret").unwrap();
        manifest.write(&path).unwrap();
        let loaded = ReaderManifest::load(&path).unwrap();
        assert_eq!(loaded.project_password("acme-web"), Some("project-secret"));
        assert!(ReaderManifest::load(Path::new("/no/such/readers.json")).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A schema-revision change keeps the authority id and changes the
    /// username. Publishing the new descriptor must keep the old username in
    /// the retired queue, keyed so `--prune` can drop that surface.
    #[test]
    fn a_revision_bump_retires_the_displaced_surface() {
        let project_id = Uuid::new_v4();
        let effective = access(project_id, 3);
        let mut previous = descriptor(project_id, &effective);
        previous.schema_revision = crate::RESTRICTED_SCHEMA_REVISION - 1;
        previous.user = "turmeric_r_previous".into();
        previous.sources.events = "turmeric_r_previous.events".into();
        previous.sources.replay = "turmeric_r_previous.replay_index".into();
        let current = descriptor(project_id, &effective);
        assert_ne!(
            previous.user, current.user,
            "the revision changes the username"
        );
        assert_eq!(previous.authority_id, current.authority_id);

        let mut manifest = ReaderManifest::empty();
        manifest.set_restricted(&previous, "old-secret").unwrap();
        manifest.retire_displaced(&previous).unwrap();
        manifest.set_restricted(&current, "new-secret").unwrap();

        let retired = manifest.retired_descriptors();
        assert!(
            retired
                .iter()
                .any(|descriptor| descriptor.user == "turmeric_r_previous"),
            "the displaced surface stays recorded: {retired:?}"
        );
        let live = manifest.restricted_descriptors("acme-web");
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].user, current.user);
        manifest.forget_retired(&previous);
        assert!(
            manifest
                .retired_descriptors()
                .iter()
                .all(|descriptor| descriptor.user != "turmeric_r_previous")
        );
    }
}
