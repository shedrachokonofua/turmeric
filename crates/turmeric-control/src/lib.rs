//! The Postgres control plane: orgs, projects, signing keys, edge credentials
//! and the project settings the edge config endpoint serves, and durable query jobs.
//!
//! Runtime queries only: the binary must build offline, so there are no
//! compile-time SQLx macros and no checked-in `.sqlx` metadata.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Postgres, Row as _, Transaction};
use uuid::Uuid;

mod access;
pub use access::*;
mod definition_mirror;
pub use definition_mirror::MirrorDefinition;
mod definitions;
pub use definitions::*;
mod edge_credentials;
pub use edge_credentials::*;
mod iac;
pub use iac::*;
mod identity;

pub use identity::*;
mod migrate;
pub use migrate::MigrationLock;
mod orgs;
pub use orgs::*;
mod project_cache;
pub use project_cache::{ProjectCache, ProjectVerification};
mod projects;
pub use projects::*;
mod query_jobs;
pub use query_jobs::*;
mod erasures;
pub use erasures::*;
mod data_marks;
pub use data_marks::*;
pub use sqlx::postgres::PgListener;
mod resources;
mod retention_cache;
pub use retention_cache::{Retention, RetentionCache};
mod signing_keys;
pub mod workspace;
pub use signing_keys::*;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("database: {0}")]
    Database(Arc<sqlx::Error>),
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Invalid(String),
    #[error("unauthorized")]
    Unauthorized,
    #[error("unavailable")]
    Unavailable,
    #[error("access restrictions unavailable: {0}")]
    AccessUnavailable(String),
    #[error("the query lease is no longer held")]
    LeaseLost,
    #[error("precondition failed: the resource changed since it was read")]
    PreconditionFailed,
    #[error("If-Match is required to change an existing resource")]
    PreconditionRequired,
    #[error("resource is managed by {0}")]
    ManagedBy(String),
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(Arc::new(error))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A connection pool for the control-plane database. Cloning shares the pool.
#[derive(Clone)]
pub struct Control {
    pool: PgPool,
    /// How long after an attempt's lease ended its orphan stays
    /// unacknowledgeable. `ORPHAN_FENCE` unless `with_orphan_fence` changed it.
    orphan_fence: Duration,
}

impl fmt::Debug for Control {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // PgPool's own Debug can print connection options; the URL carries the
        // password.
        f.debug_struct("Control").finish_non_exhaustive()
    }
}

/// A project-object mutation's audit row, committed only with its mutation.
/// Dropping the guard rolls the row back.
pub struct ProjectAudit<'a> {
    tx: Transaction<'a, Postgres>,
}

impl ProjectAudit<'_> {
    /// Commits the audit row after the external mutation succeeded.
    pub async fn commit(self) -> Result<()> {
        self.tx.commit().await?;
        Ok(())
    }
}

impl Control {
    /// Connects to the URL from `[control] database_url` (or
    /// `TURMERIC_DATABASE_URL`). Fails when the database is unreachable, so
    /// `serve` refuses to start on a broken control plane.
    pub async fn connect(database_url: &str) -> Result<Self> {
        Self::connect_with(PgPoolOptions::new().max_connections(8), database_url).await
    }

    /// Like [`Control::connect`] but waits at most `acquire_timeout` for a
    /// connection instead of sqlx's default. Lets a caller that expects an
    /// unreachable database fail fast.
    pub async fn connect_with_acquire_timeout(
        database_url: &str,
        acquire_timeout: Duration,
    ) -> Result<Self> {
        Self::connect_with(
            PgPoolOptions::new()
                .max_connections(8)
                .acquire_timeout(acquire_timeout),
            database_url,
        )
        .await
    }

    async fn connect_with(options: PgPoolOptions, database_url: &str) -> Result<Self> {
        let pool = options.connect(database_url).await?;
        Ok(Self {
            pool,
            orphan_fence: ORPHAN_FENCE,
        })
    }

    /// The pool, for callers that need to verify storage invariants.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Replaces the orphan fence that expiry recovery and cancellation stamp on
    /// orphans (default `ORPHAN_FENCE`, the value every constructor uses).
    /// Production keeps the default: the fence covers clock skew between
    /// Postgres and ClickHouse. Tests that wait out the fence shorten it.
    #[must_use]
    pub fn with_orphan_fence(mut self, orphan_fence: Duration) -> Self {
        self.orphan_fence = orphan_fence;
        self
    }

    /// Applies every embedded migration not yet recorded. Safe to run again
    /// and from several callers at once; a recorded version whose file changed
    /// is an error.
    pub async fn migrate(&self) -> Result<()> {
        migrate::migrate_schema(&self.pool).await
    }

    /// Acquires the session-level advisory lock `migrate` takes, on a
    /// connection detached from the pool. The lock is held until
    /// `MigrationLock::unlock` or until that connection's backend is gone;
    /// `MigrationLock::ensure` reports which.
    pub async fn lock_migrations(&self) -> Result<MigrationLock> {
        migrate::lock(&self.pool).await
    }
}

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

pub(crate) fn conflict(error: sqlx::Error) -> Error {
    if let sqlx::Error::Database(database) = &error
        && database.code().as_deref() == Some("23505")
    {
        // The database message names the index, the columns and the values. A client
        // sent the key, so a fixed sentence is actionable and leaks nothing.
        return Error::Conflict("a resource with that key already exists".to_owned());
    }
    error.into()
}

/// Slugs and ClickHouse project IDs share one rule: they must be safe as a
/// NATS subject token, an object-key segment and a SQL identifier suffix.
pub(crate) fn validate_slug(value: &str, field: &str) -> Result<()> {
    if turmeric_protocol::valid_project_id(value) {
        Ok(())
    } else {
        Err(invalid(format!(
            "{field} {value:?} must match ^[a-z0-9_-]{{1,64}}$"
        )))
    }
}

pub(crate) fn u32_from(row: &sqlx::postgres::PgRow, name: &str) -> Result<u32> {
    let value: i32 = row.try_get(name)?;
    u32::try_from(value).map_err(|_| invalid(format!("database column {name} is negative")))
}

pub(crate) async fn project_org(tx: &mut Transaction<'_, Postgres>, project: Uuid) -> Result<Uuid> {
    sqlx::query_scalar("SELECT org_id FROM projects WHERE id = $1 FOR UPDATE")
        .bind(project)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NotFound("project"))
}

/// 32 bytes from two v4 UUIDs: 244 random bits, ample for a signing key.
pub(crate) fn random_bytes() -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes
}

pub(crate) fn generate_key() -> (String, Vec<u8>) {
    (
        format!("k-{}", Uuid::new_v4().simple()),
        random_bytes().to_vec(),
    )
}

pub use workspace::{
    AiScanner, AiScannerResult, AlertEvent, AlertRule, Annotation, Cohort, Dashboard,
    OidcSessionInfo, SavedInsight,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugs_reject_subject_and_path_escapes() {
        assert!(validate_slug("project-1_2", "slug").is_ok());
        assert!(validate_slug(&"a".repeat(64), "slug").is_ok());
        for invalid in ["", "Has-Upper", "a.b", "a/b", "a*", &"a".repeat(65)] {
            assert!(validate_slug(invalid, "slug").is_err(), "{invalid:?}");
        }
    }
}
