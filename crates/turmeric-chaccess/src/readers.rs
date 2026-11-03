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
//! Aether owns the file (an existing Secret projected to a volume). Turmeric
//! reads it once when the API role starts. Replacing a password, adding a
//! project, or removing one takes effect on the next process start; nothing in
//! query execution re-reads the file, and a request cannot point at another
//! path. A project absent from the current file has no reader: that is the
//! revocation.
//!
//! Routine `clickhouse-sync` preserves existing passwords, so adding a table
//! or onboarding a project does not invalidate a running API.
//! `--rotate --project` is the deliberate, bounded cutover: rotate that one
//! project, publish the new password, then restart the API processes.
//!
//! # Failure
//!
//! A missing file, a document over the size or count bound, a bad key, or a
//! missing/revoked project returns [`crate::Error`] whose `Display` and
//! `Debug` contain no password. [`ReaderFactory::reader`] returns that
//! project's client or the error; it never substitutes the writer client.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;

use clickhouse::Client;
use serde::Deserialize;

use crate::{Error, Result, user_name};

/// Maximum raw manifest size, checked before parsing.
pub const MAX_MANIFEST_BYTES: usize = 1024 * 1024;
/// Maximum projects in one manifest.
pub const MAX_PROJECTS: usize = 256;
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

/// Builds ClickHouse clients for project readers.
///
/// The URL is the deployment's ClickHouse HTTP endpoint. The user and
/// password come only from [`user_name`] and the manifest. There is no
/// writer client to fall back to.
#[derive(Clone)]
pub struct ReaderFactory {
    url: String,
    manifest: std::sync::Arc<ReaderManifest>,
}

impl std::fmt::Debug for ReaderFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderFactory")
            .field("url", &self.url)
            .field("projects", &self.manifest.len())
            .finish()
    }
}

impl ReaderFactory {
    /// A factory for `url` using the passwords in `manifest`.
    pub fn new(url: impl Into<String>, manifest: ReaderManifest) -> Self {
        Self {
            url: url.into(),
            manifest: std::sync::Arc::new(manifest),
        }
    }

    /// The client authenticated as `turmeric_ro_<ch_project_id>`.
    ///
    /// Missing, revoked (absent), and invalid project ids fail closed. The
    /// error does not contain the password or the file path.
    pub fn reader(&self, ch_project_id: &str) -> Result<Client> {
        let user = user_name(ch_project_id)?;
        let Some(password) = self.manifest.passwords.get(ch_project_id) else {
            return Err(Error::Readers(
                "no project-reader credential for this project".into(),
            ));
        };
        Ok(Client::default()
            .with_url(&self.url)
            .with_user(user)
            .with_password(password))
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

        let huge = vec![b' '; MAX_MANIFEST_BYTES + 1];
        let err = ReaderManifest::parse(&huge).unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");
    }

    #[test]
    fn load_rejects_an_unreadable_path_without_echoing_it() {
        let err = ReaderManifest::load(Path::new("/no/such/readers.json")).unwrap_err();
        let rendered = err.to_string();
        assert!(rendered.contains("not readable"), "{rendered}");
        assert!(!rendered.contains("/no/such"), "{rendered}");
    }
}
