//! Externally supplied ClickHouse project-reader credentials (spec §10, §11, §19).
//!
//! `bootstrap clickhouse-sync` prints a newly created (or explicitly rotated)
//! `turmeric_ro_<ch_project_id>` password once. Aether stores those passwords
//! and mounts them back as one JSON object. This module loads that object and
//! builds the reader client a query uses. It does not create users, rotate
//! passwords, or talk to the writer.
//!
//! # Document
//!
//! ```json
//! {"projects":{"acme-web":{"password":"<password printed by clickhouse-sync>"}}}
//! ```
//!
//! - The only key is `projects`. Unknown fields are rejected.
//! - Each entry is keyed by the authenticated `ch_project_id`
//!   (`^[a-z0-9_-]{1,64}$`, the same rule as [`crate::user_name`]).
//! - Each entry has exactly one field, `password`, a nonempty string of at
//!   most [`MAX_PASSWORD_BYTES`] bytes.
//! - The document cannot name a ClickHouse user, a URL, a filesystem path, or
//!   which project a request selects. The user is always
//!   `turmeric_ro_<ch_project_id>`, derived here.
//! - At most [`MAX_PROJECTS`] entries. The raw document is at most
//!   [`MAX_MANIFEST_BYTES`] bytes, checked before it is parsed.
//!
//! # Ownership and reload
//!
//! Aether owns the file (an existing Secret projected to a volume). The API
//! validates it at startup and again whenever the mounted file's metadata
//! changes; a query never chooses the path. Replacing a password, adding a
//! project, or removing one therefore takes effect before the next project
//! read without a process restart. A malformed replacement fails closed until
//! a valid document is mounted. A project absent from the current file has no
//! reader: that is the revocation. A client already handed to a running query
//! keeps working until that query ends; dropping the ClickHouse user is
//! [`crate::deprovision`]'s job.
//!
//! Routine `clickhouse-sync` preserves existing passwords, so adding a table
//! or onboarding a project does not invalidate a running API.
//! `--rotate --project` is the deliberate cutover: ClickHouse applies the new
//! password immediately, so publish it to the mounted file straight away (the
//! API's next read uses it). The old password is retired by the same ALTER;
//! there is no overlap window.
//!
//! # Failure
//!
//! A missing file, a document over the size or count bound, a bad key, or a
//! missing/revoked project returns [`crate::Error`] whose `Display` and
//! `Debug` contain no password. [`ReaderFactory::reader`] returns that
//! project's client or the error; it never substitutes the writer client.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use clickhouse::Client;
use serde::Deserialize;

use crate::{Error, Result, user_name};

/// Maximum raw manifest size, checked before parsing. This matches the
/// Kubernetes Secret payload limit; larger deployments must split credentials
/// outside this single mounted document.
pub const MAX_MANIFEST_BYTES: usize = 1024 * 1024;
/// Maximum projects in one manifest. Large enough for a 1 MiB document of
/// ordinary entries (the byte bound remains authoritative for long passwords).
pub const MAX_PROJECTS: usize = 10_000;
/// Maximum password length, in bytes.
pub const MAX_PASSWORD_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    projects: BTreeMap<String, RawEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEntry {
    password: String,
}

/// Passwords for project readers, keyed by authenticated `ch_project_id`.
///
/// `Debug` prints the key count only.
pub struct ReaderManifest {
    passwords: BTreeMap<String, String>,
}

impl std::fmt::Debug for ReaderManifest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderManifest")
            .field("projects", &self.passwords.len())
            .finish()
    }
}

impl ReaderManifest {
    /// Parses `bytes` as the mounted JSON document.
    ///
    /// `bytes` must already be within [`MAX_MANIFEST_BYTES`]; callers that
    /// read a file use [`load`], which enforces that before parsing.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(Error::Readers(format!(
                "project-reader manifest is {} bytes; the limit is {MAX_MANIFEST_BYTES}",
                bytes.len()
            )));
        }
        let raw: RawManifest = serde_json::from_slice(bytes).map_err(|_| {
            Error::Readers("project-reader manifest is not the documented JSON".into())
        })?;
        if raw.projects.len() > MAX_PROJECTS {
            return Err(Error::Readers(format!(
                "project-reader manifest has {} projects; the limit is {MAX_PROJECTS}",
                raw.projects.len()
            )));
        }
        let mut passwords = BTreeMap::new();
        for (ch_project_id, entry) in raw.projects {
            // The user name is the validation: a key that cannot be
            // `turmeric_ro_<id>` never enters the map, and the key text is
            // not repeated when it fails the character rule.
            user_name(&ch_project_id).map_err(|_| {
                Error::Readers("project-reader manifest key is not a ch_project_id".into())
            })?;
            if entry.password.is_empty() || entry.password.len() > MAX_PASSWORD_BYTES {
                return Err(Error::Readers(
                    "project-reader password is empty or longer than the limit".into(),
                ));
            }
            passwords.insert(ch_project_id, entry.password);
        }
        Ok(Self { passwords })
    }

    /// Reads the mounted file and parses it.
    ///
    /// The size bound is applied to the read, so an oversized file is never
    /// parsed. The path is an operator setting, never a request field.
    pub fn load(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)
            .map_err(|_| Error::Readers("project-reader manifest is not readable".into()))?;
        let mut bytes = Vec::new();
        file.take((MAX_MANIFEST_BYTES as u64) + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| Error::Readers("project-reader manifest is not readable".into()))?;
        Self::parse(&bytes)
    }

    /// Whether this manifest holds a password for `ch_project_id`.
    ///
    /// An invalid id is absent, not an error: the caller still fails closed
    /// when it asks for a client.
    pub fn contains(&self, ch_project_id: &str) -> bool {
        self.passwords.contains_key(ch_project_id)
    }

    /// The number of projects in the manifest.
    pub fn len(&self) -> usize {
        self.passwords.len()
    }

    /// Whether the manifest carries no projects.
    pub fn is_empty(&self) -> bool {
        self.passwords.is_empty()
    }
}

struct ReaderState {
    manifest: ReaderManifest,
    stamp: Option<(SystemTime, u64)>,
}

/// The metadata a reload compares. The path is never included in the error.
fn stamp(path: &Path) -> Result<(SystemTime, u64)> {
    let unreadable = || Error::Readers("project-reader manifest is not readable".into());
    let metadata = std::fs::metadata(path).map_err(|_| unreadable())?;
    let modified = metadata.modified().map_err(|_| unreadable())?;
    Ok((modified, metadata.len()))
}

/// The error for a poisoned manifest lock. It names no path or password.
fn unavailable() -> Error {
    Error::Readers("project-reader manifest is unavailable".into())
}

/// Builds ClickHouse clients for project readers.
///
/// The URL is the deployment's ClickHouse HTTP endpoint. The user and
/// password come only from [`user_name`] and the manifest. There is no
/// writer client to fall back to.
#[derive(Clone)]
pub struct ReaderFactory {
    url: String,
    state: Arc<RwLock<ReaderState>>,
    path: Option<PathBuf>,
}

impl std::fmt::Debug for ReaderFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderFactory")
            .field("url", &self.url)
            .field("projects", &self.len())
            .finish()
    }
}

impl ReaderFactory {
    /// A factory for `url` using the passwords in `manifest`.
    pub fn new(url: impl Into<String>, manifest: ReaderManifest) -> Self {
        Self {
            url: url.into(),
            state: Arc::new(RwLock::new(ReaderState {
                manifest,
                stamp: None,
            })),
            path: None,
        }
    }

    /// A factory that reloads `path` before a project read when its metadata
    /// changes. The initial load is fallible, so a bad mount fails startup.
    pub fn mounted(url: impl Into<String>, path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        // Stamp first: a replacement racing this load leaves the old stamp in
        // place, so the next reader call reloads instead of serving stale
        // credentials under a new stamp.
        let stamp = stamp(&path)?;
        let manifest = ReaderManifest::load(&path)?;
        Ok(Self {
            url: url.into(),
            state: Arc::new(RwLock::new(ReaderState {
                manifest,
                stamp: Some(stamp),
            })),
            path: Some(path),
        })
    }

    /// The number of projects currently loaded.
    pub fn len(&self) -> usize {
        self.state.read().map_or(0, |state| state.manifest.len())
    }

    /// Whether the current document carries no projects.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Runs `lookup` against the manifest current for this request.
    ///
    /// A mounted file is checked by stamp. A changed stamp is reloaded while
    /// the write lock is held, and `lookup` runs under that same guard. Loads
    /// and publishes are serialized, so a read started before a replacement
    /// cannot publish over a newer document, and no request pairs a stamp check
    /// from one generation with a lookup in another. A failed reload leaves the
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
        // below, and another request may already have published this generation.
        let current = stamp(path)?;
        if state.stamp != Some(current) {
            state.manifest = ReaderManifest::load(path)?;
            state.stamp = Some(current);
        }
        lookup(&state.manifest)
    }

    /// The client authenticated as `turmeric_ro_<ch_project_id>`.
    ///
    /// Missing, revoked (absent), and invalid project ids fail closed. The
    /// error does not contain the password or the file path.
    pub fn reader(&self, ch_project_id: &str) -> Result<Client> {
        let user = user_name(ch_project_id)?;
        self.lookup(|manifest| {
            let Some(password) = manifest.passwords.get(ch_project_id) else {
                return Err(Error::Readers(
                    "no project-reader credential for this project".into(),
                ));
            };
            Ok(Client::default()
                .with_url(&self.url)
                .with_user(user)
                .with_password(password.as_str()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SENTINEL: &str = "sentinel-password-do-not-leak";

    fn document(projects: &str) -> String {
        format!(r#"{{"projects":{projects}}}"#)
    }

    #[test]
    fn parses_a_bounded_document_and_hides_the_password() {
        let manifest = ReaderManifest::parse(
            document(&format!(r#"{{"acme-web":{{"password":"{SENTINEL}"}}}}"#)).as_bytes(),
        )
        .unwrap();
        assert!(manifest.contains("acme-web"));
        assert_eq!(manifest.len(), 1);
        let rendered = format!("{manifest:?}");
        assert!(rendered.contains("projects: 1"), "{rendered}");
        assert!(!rendered.contains(SENTINEL), "{rendered}");
        let factory = ReaderFactory::new("http://127.0.0.1:8123", manifest);
        assert!(!format!("{factory:?}").contains(SENTINEL));
        assert!(factory.reader("acme-web").is_ok());
    }

    #[test]
    fn rejects_user_names_paths_and_request_fields() {
        for body in [
            format!(
                r#"{{"projects":{{"acme-web":{{"password":"{SENTINEL}","user":"default"}}}}}}"#
            ),
            format!(r#"{{"projects":{{"acme-web":{{"password":"{SENTINEL}"}}}},"path":"/tmp/x"}}"#),
            r#"{"url":"http://127.0.0.1:8123","projects":{}}"#.to_owned(),
            format!(r#"{{"projects":{{"NOT-AN-ID":{{"password":"{SENTINEL}"}}}}}}"#),
            r#"{"projects":{"acme-web":{"password":""}}}"#.to_owned(),
        ] {
            let err = ReaderManifest::parse(body.as_bytes()).unwrap_err();
            let rendered = format!("{err} {err:?}");
            assert!(!rendered.contains(SENTINEL), "{rendered}");
            assert!(!rendered.contains("default"), "{rendered}");
            assert!(!rendered.contains("/tmp"), "{rendered}");
            assert!(!rendered.contains("NOT-AN-ID"), "{rendered}");
        }
    }

    #[test]
    fn missing_and_invalid_projects_fail_closed() {
        let manifest = ReaderManifest::parse(
            document(&format!(r#"{{"acme-web":{{"password":"{SENTINEL}"}}}}"#)).as_bytes(),
        )
        .unwrap();
        let factory = ReaderFactory::new("http://127.0.0.1:8123", manifest);
        for id in ["other-web", "A", ""] {
            let err = factory.reader(id).unwrap_err();
            let rendered = format!("{err} {err:?}");
            assert!(!rendered.contains(SENTINEL), "{rendered}");
            assert!(!rendered.contains("default"), "{rendered}");
        }
    }

    #[test]
    fn a_manifest_with_257_projects_is_accepted() {
        let projects = (0..257)
            .map(|i| format!(r#""p{i}":{{"password":"x"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let manifest = ReaderManifest::parse(document(&format!("{{{projects}}}")).as_bytes())
            .expect("an existing deployment above the old 256-project bound must load");
        assert_eq!(manifest.len(), 257);
    }

    #[test]
    fn a_mounted_factory_reloads_and_fails_closed_on_a_bad_document() {
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }

        let path = std::env::temp_dir().join(format!(
            "turmeric-readers-{}.json",
            uuid::Uuid::new_v4().simple()
        ));
        let _cleanup = Cleanup(path.clone());
        std::fs::write(
            &path,
            document(&format!(r#"{{"acme-web":{{"password":"{SENTINEL}"}}}}"#)),
        )
        .unwrap();
        let factory = ReaderFactory::mounted("http://127.0.0.1:8123", path.as_path()).unwrap();
        assert!(factory.reader("acme-web").is_ok());

        std::fs::write(
            &path,
            document(r#"{"acme-web":{"password":"replacement-password"}}"#),
        )
        .unwrap();
        assert!(factory.reader("acme-web").is_ok());

        std::fs::write(&path, b"not the documented JSON").unwrap();
        let err = factory.reader("acme-web").unwrap_err();
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(SENTINEL), "{rendered}");
        assert!(!rendered.contains("replacement-password"), "{rendered}");

        std::fs::write(
            &path,
            document(r#"{"acme-web":{"password":"after-repair"}}"#),
        )
        .unwrap();
        assert!(factory.reader("acme-web").is_ok());
    }

    #[test]
    fn a_removed_project_fails_on_the_next_request_and_a_re_added_one_resumes() {
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }

        let path = std::env::temp_dir().join(format!(
            "turmeric-readers-removed-{}.json",
            uuid::Uuid::new_v4().simple()
        ));
        let _cleanup = Cleanup(path.clone());
        let both = document(&format!(
            r#"{{"acme-web":{{"password":"{SENTINEL}"}},"other-web":{{"password":"other-password"}}}}"#
        ));
        std::fs::write(&path, &both).unwrap();
        let factory = ReaderFactory::mounted("http://127.0.0.1:8123", path.as_path()).unwrap();
        assert!(factory.reader("acme-web").is_ok());

        std::fs::write(
            &path,
            document(r#"{"other-web":{"password":"other-password"}}"#),
        )
        .unwrap();
        let err = factory.reader("acme-web").unwrap_err();
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(SENTINEL), "{rendered}");
        assert!(factory.reader("other-web").is_ok());

        std::fs::write(&path, &both).unwrap();
        assert!(factory.reader("acme-web").is_ok());
    }

    #[test]
    fn over_limit_documents_fail_before_use() {
        let too_many = (0..MAX_PROJECTS + 1)
            .map(|i| format!(r#""p{i}":{{"password":"x"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let err =
            ReaderManifest::parse(document(&format!("{{{too_many}}}")).as_bytes()).unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");
        assert!(!err.to_string().contains(SENTINEL));

        let long = "x".repeat(MAX_PASSWORD_BYTES + 1);
        let err = ReaderManifest::parse(
            document(&format!(r#"{{"acme-web":{{"password":"{long}"}}}}"#)).as_bytes(),
        )
        .unwrap_err();
        assert!(!err.to_string().contains(&long[..32]), "{err}");

        let mut huge =
            document(&format!(r#"{{"acme-web":{{"password":"{SENTINEL}"}}}}"#)).into_bytes();
        huge.resize(MAX_MANIFEST_BYTES + 1, b' ');
        let err = ReaderManifest::parse(&huge).unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");
        assert!(!err.to_string().contains(SENTINEL), "{err}");

        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let path = std::env::temp_dir().join(format!(
            "turmeric-readers-oversized-{}.json",
            uuid::Uuid::new_v4().simple()
        ));
        let _cleanup = Cleanup(path.clone());
        std::fs::write(&path, &huge).unwrap();
        for error in [
            ReaderManifest::load(&path).unwrap_err(),
            ReaderFactory::mounted("http://127.0.0.1:8123", path.as_path()).unwrap_err(),
        ] {
            let rendered = error.to_string();
            assert!(rendered.contains("limit"), "{rendered}");
            assert!(!rendered.contains(SENTINEL), "{rendered}");
        }
    }

    #[test]
    fn load_rejects_an_unreadable_path_without_echoing_it() {
        let err = ReaderManifest::load(Path::new("/no/such/readers.json")).unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.contains("not readable"), "{rendered}");
        assert!(!rendered.contains("/no/such"), "{rendered}");
    }
}
