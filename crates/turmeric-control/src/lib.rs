//! The Postgres control plane: orgs, projects, signing keys, edge credentials
//! and the project settings the edge config endpoint serves.
//!
//! Runtime queries only: the binary must build offline, so there are no
//! compile-time SQLx macros and no checked-in `.sqlx` metadata.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Postgres, Row as _, Transaction};
use uuid::Uuid;

mod definition_mirror;
pub use definition_mirror::MirrorDefinition;
mod definitions;
pub use definitions::*;
mod identity;
mod migrate;
mod project_cache;
mod resources;
mod retention_cache;
pub use identity::*;
pub use project_cache::{ProjectCache, ProjectVerification};
pub use resources::*;
pub use retention_cache::{Retention, RetentionCache};
/// The exact remote-configuration keys `spec/edge.md` defines.
pub const REMOTE_CONFIG_KEYS: [&str; 14] = [
    "autocapture",
    "canvas",
    "console",
    "errors",
    "flush_interval_ms",
    "frustration",
    "mask_all_text",
    "navigation",
    "network",
    "network_bodies",
    "profiling",
    "replay",
    "sample_rate",
    "vitals",
];

/// The remote configuration the configuration file defaults to: a new project
/// must serialize to the same fourteen keys.
pub fn default_remote_config() -> Value {
    json!({
        "autocapture": true,
        "canvas": false,
        "console": true,
        "errors": true,
        "flush_interval_ms": 3000,
        "frustration": true,
        "mask_all_text": false,
        "navigation": true,
        "network": true,
        "network_bodies": true,
        "profiling": false,
        "replay": true,
        "sample_rate": 1.0,
        "vitals": true,
    })
}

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
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    /// The pool, for callers that need to verify storage invariants.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Applies every embedded migration not yet recorded. Safe to run again
    /// and from several callers at once; a recorded version whose file changed
    /// is an error.
    pub async fn migrate(&self) -> Result<()> {
        migrate::migrate_schema(&self.pool).await
    }

    pub async fn create_org(&self, slug: &str, name: &str, actor: &Actor) -> Result<Org> {
        validate_slug(slug, "org.slug")?;
        if name.trim().is_empty() {
            return Err(invalid("org.name must not be empty"));
        }
        let id = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "INSERT INTO orgs (id, slug, name) VALUES ($1, $2, $3) RETURNING created_at",
        )
        .bind(id)
        .bind(slug)
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(conflict)?;
        emit(
            &mut tx,
            AuditEvent {
                org: id,
                project: None,
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::OrgCreated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Org {
            id,
            slug: slug.to_owned(),
            name: name.to_owned(),
            created_at: row.get("created_at"),
        })
    }

    pub async fn org_by_slug(&self, slug: &str) -> Result<Org> {
        let row = sqlx::query("SELECT id, slug, name, created_at FROM orgs WHERE slug = $1")
            .bind(slug)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else {
            return Err(Error::NotFound("org"));
        };
        Ok(Org {
            id: row.get("id"),
            slug: row.get("slug"),
            name: row.get("name"),
            created_at: row.get("created_at"),
        })
    }

    /// Creates the project, its origins, settings and first (active) signing
    /// key in one transaction.
    pub async fn create_project(&self, new: NewProject, actor: &Actor) -> Result<CreatedProject> {
        validate_slug(&new.slug, "project.slug")?;
        validate_slug(&new.ch_project_id, "project.ch_project_id")?;
        if new.name.trim().is_empty() {
            return Err(invalid("project.name must not be empty"));
        }
        new.settings.validate()?;
        let origins = validate_origins(&new.origins)?;
        let (kid, key_bytes) = generate_key();

        let project_id = Uuid::new_v4();
        let mut transaction = self.pool.begin().await?;
        let org: Option<Uuid> = sqlx::query_scalar("SELECT id FROM orgs WHERE id = $1")
            .bind(new.org_id)
            .fetch_optional(&mut *transaction)
            .await?;
        if org.is_none() {
            return Err(Error::NotFound("org"));
        }
        let row = sqlx::query(
            "INSERT INTO projects (id, org_id, slug, name, ch_project_id)
             VALUES ($1, $2, $3, $4, $5) RETURNING created_at",
        )
        .bind(project_id)
        .bind(new.org_id)
        .bind(&new.slug)
        .bind(&new.name)
        .bind(&new.ch_project_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(conflict)?;
        for origin in &origins {
            sqlx::query("INSERT INTO project_origins (project_id, origin) VALUES ($1, $2)")
                .bind(project_id)
                .bind(origin)
                .execute(&mut *transaction)
                .await?;
        }
        insert_settings(&mut transaction, project_id, &new.settings).await?;
        sqlx::query(
            "INSERT INTO signing_keys (project_id, kid, key_bytes, active)
             VALUES ($1, $2, $3, true)",
        )
        .bind(project_id)
        .bind(&kid)
        .bind(&key_bytes)
        .execute(&mut *transaction)
        .await?;
        emit(
            &mut transaction,
            AuditEvent {
                org: new.org_id,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::ProjectCreated,
            },
        )
        .await?;
        transaction.commit().await?;

        let project = Project {
            id: project_id,
            org_id: new.org_id,
            slug: new.slug,
            name: new.name,
            ch_project_id: new.ch_project_id,
            created_at: row.get("created_at"),
        };
        Ok(CreatedProject {
            project,
            origins,
            settings: new.settings,
            signing_key: SigningKey {
                project_id,
                kid,
                key_bytes,
                active: true,
                created_at: Utc::now(),
            },
        })
    }

    pub async fn read_project(&self, project_id: Uuid) -> Result<ProjectDetails> {
        let row = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, created_at
             FROM projects WHERE id = $1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(Error::NotFound("project"));
        };
        let project = Project {
            id: row.get("id"),
            org_id: row.get("org_id"),
            slug: row.get("slug"),
            name: row.get("name"),
            ch_project_id: row.get("ch_project_id"),
            created_at: row.get("created_at"),
        };
        let origins = self.origins(project_id).await?;
        let settings = self.settings(project_id).await?;
        let signing_key = self
            .signing_keys(project_id)
            .await?
            .into_iter()
            .find(|key| key.active)
            .ok_or(Error::NotFound("active signing key"))?;
        Ok(ProjectDetails {
            project,
            origins,
            settings,
            signing_key,
        })
    }

    pub async fn origins(&self, project_id: Uuid) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT origin FROM project_origins WHERE project_id = $1 ORDER BY origin",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn settings(&self, project_id: Uuid) -> Result<ProjectSettings> {
        let row = sqlx::query(
            "SELECT retention_days, network_retention_days, token_ttl_secs,
                    edge_config_max_age_secs, consent_mode, remote_config_version,
                    remote_config, max_events_per_day, max_replay_bytes_per_day,
                    max_network_body_bytes_per_day, max_console_records_per_day, timezone
             FROM project_settings WHERE project_id = $1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(Error::NotFound("project settings"));
        };
        settings_from_row(&row)
    }

    /// Every key, active or not; rotation never deletes old keys.
    pub async fn signing_keys(&self, project_id: Uuid) -> Result<Vec<SigningKey>> {
        let rows = sqlx::query(
            "SELECT project_id, kid, key_bytes, active, created_at
             FROM signing_keys WHERE project_id = $1 ORDER BY created_at, kid",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| SigningKey {
                project_id: row.get("project_id"),
                kid: row.get("kid"),
                key_bytes: row.get("key_bytes"),
                active: row.get("active"),
                created_at: row.get("created_at"),
            })
            .collect())
    }

    /// Adds an inactive key that will verify once a later rotation makes it
    /// active.
    pub async fn add_signing_key(
        &self,
        project_id: Uuid,
        kid: &str,
        key_bytes: Vec<u8>,
        actor: &Actor,
    ) -> Result<SigningKey> {
        if kid.trim().is_empty() {
            return Err(invalid("signing key kid must not be empty"));
        }
        if key_bytes.len() < 32 {
            return Err(invalid("signing key must be at least 32 bytes"));
        }
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let row = sqlx::query(
            "INSERT INTO signing_keys (project_id, kid, key_bytes, active)
             VALUES ($1, $2, $3, false) RETURNING created_at",
        )
        .bind(project_id)
        .bind(kid)
        .bind(&key_bytes)
        .fetch_one(&mut *tx)
        .await
        .map_err(conflict)?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::SigningKeyAdded,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(SigningKey {
            project_id,
            kid: kid.to_owned(),
            key_bytes,
            active: false,
            created_at: row.get("created_at"),
        })
    }

    /// Inserts a new active key and marks the previous one inactive. The
    /// project row lock serializes concurrent rotations.
    pub async fn rotate_signing_key(&self, project_id: Uuid, actor: &Actor) -> Result<SigningKey> {
        let (kid, key_bytes) = generate_key();
        let mut transaction = self.pool.begin().await?;
        let locked: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM projects WHERE id = $1 FOR UPDATE")
                .bind(project_id)
                .fetch_optional(&mut *transaction)
                .await?;
        if locked.is_none() {
            return Err(Error::NotFound("project"));
        }
        sqlx::query("UPDATE signing_keys SET active = false WHERE project_id = $1 AND active")
            .bind(project_id)
            .execute(&mut *transaction)
            .await?;
        let row = sqlx::query(
            "INSERT INTO signing_keys (project_id, kid, key_bytes, active)
             VALUES ($1, $2, $3, true) RETURNING created_at",
        )
        .bind(project_id)
        .bind(&kid)
        .bind(&key_bytes)
        .fetch_one(&mut *transaction)
        .await?;
        let org = project_org(&mut transaction, project_id).await?;
        emit(
            &mut transaction,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::SigningKeyRotated,
            },
        )
        .await?;
        transaction.commit().await?;
        Ok(SigningKey {
            project_id,
            kid,
            key_bytes,
            active: true,
            created_at: row.get("created_at"),
        })
    }

    /// Deletes an inactive key. The active key must be rotated first, so a
    /// project always has exactly one key that verifies.
    pub async fn revoke_signing_key(
        &self,
        project_id: Uuid,
        kid: &str,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let active: Option<bool> = sqlx::query_scalar(
            "SELECT active FROM signing_keys WHERE project_id = $1 AND kid = $2",
        )
        .bind(project_id)
        .bind(kid)
        .fetch_optional(&mut *tx)
        .await?;
        match active {
            None => Err(Error::NotFound("signing key")),
            Some(true) => Err(invalid("rotate before revoking the active signing key")),
            Some(false) => {
                sqlx::query("DELETE FROM signing_keys WHERE project_id = $1 AND kid = $2")
                    .bind(project_id)
                    .bind(kid)
                    .execute(&mut *tx)
                    .await?;
                emit(
                    &mut tx,
                    AuditEvent {
                        org,
                        project: Some(project_id),
                        actor: actor.clone(),
                        resource_id: project_id,
                        details: AuditDetails::SigningKeyRevoked,
                    },
                )
                .await?;
                tx.commit().await?;
                Ok(())
            }
        }
    }

    /// Creates a credential and returns its secret exactly once. Only the
    /// SHA-256 of the secret bytes is stored.
    pub async fn create_edge_credential(
        &self,
        project_id: Uuid,
        name: &str,
        actor: &Actor,
    ) -> Result<CreatedEdgeCredential> {
        if name.trim().is_empty() {
            return Err(invalid("edge credential name must not be empty"));
        }
        let secret = generate_secret();
        let secret_hash = Sha256::digest(secret.as_bytes()).to_vec();
        let id = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let row = sqlx::query(
            "INSERT INTO edge_credentials (id, project_id, name, secret_hash)
             SELECT $1, project.id, $3, $4 FROM projects project WHERE project.id = $2
             RETURNING created_at",
        )
        .bind(id)
        .bind(project_id)
        .bind(name)
        .bind(&secret_hash)
        .fetch_optional(&mut *tx)
        .await
        .map_err(conflict)?;
        let Some(row) = row else {
            return Err(Error::NotFound("project"));
        };
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::EdgeCredentialCreated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(CreatedEdgeCredential {
            credential: EdgeCredential {
                id,
                project_id,
                name: name.to_owned(),
                created_at: row.get("created_at"),
                revoked_at: None,
            },
            secret,
        })
    }

    pub async fn edge_credentials(&self, project_id: Uuid) -> Result<Vec<EdgeCredential>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, created_at, revoked_at
             FROM edge_credentials WHERE project_id = $1 ORDER BY created_at, id",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| EdgeCredential {
                id: row.get("id"),
                project_id: row.get("project_id"),
                name: row.get("name"),
                created_at: row.get("created_at"),
                revoked_at: row.get("revoked_at"),
            })
            .collect())
    }

    /// Revokes a credential; already-revoked credentials stay revoked. The
    /// next `edge_authenticate` with that secret fails without a restart.
    pub async fn revoke_edge_credential(
        &self,
        project_id: Uuid,
        credential_id: Uuid,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let result = sqlx::query(
            "UPDATE edge_credentials SET revoked_at = COALESCE(revoked_at, now())
             WHERE id = $1 AND project_id = $2",
        )
        .bind(credential_id)
        .bind(project_id)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 0 {
            return Err(Error::NotFound("edge credential"));
        }
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: credential_id,
                details: AuditDetails::EdgeCredentialRevoked,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Starts the audit transaction for a project object mutation whose bytes
    /// live outside Postgres (object storage, ClickHouse). The caller commits
    /// only after the external mutation succeeded; dropping the guard rolls
    /// the audit row back.
    pub async fn begin_project_audit(
        &self,
        project_id: Uuid,
        actor: &Actor,
        details: AuditDetails,
    ) -> Result<ProjectAudit<'_>> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details,
            },
        )
        .await?;
        Ok(ProjectAudit { tx })
    }

    /// Hash-looks up the presented secret, then loads the active key, origins
    /// and settings for the edge config response. A wrong project id, revoke
    /// or secret is indistinguishable: `Error::Unauthorized`.
    pub async fn edge_authenticate(
        &self,
        project_id: Uuid,
        presented: &str,
    ) -> Result<EdgeProjectConfig> {
        if presented.is_empty() {
            return Err(Error::Unauthorized);
        }
        let secret_hash = Sha256::digest(presented.as_bytes()).to_vec();
        let found: Option<Uuid> = sqlx::query_scalar(
            "SELECT project_id FROM edge_credentials
             WHERE project_id = $1 AND secret_hash = $2 AND revoked_at IS NULL",
        )
        .bind(project_id)
        .bind(&secret_hash)
        .fetch_optional(&self.pool)
        .await?;
        if found.is_none() {
            return Err(Error::Unauthorized);
        }
        let row = sqlx::query(
            "SELECT project.ch_project_id,
                    settings.token_ttl_secs, settings.edge_config_max_age_secs,
                    settings.consent_mode, settings.remote_config_version,
                    settings.remote_config,
                    signing_key.kid, signing_key.key_bytes,
                    ARRAY(
                        SELECT origin.origin FROM project_origins origin
                        WHERE origin.project_id = project.id ORDER BY origin.origin
                    ) AS origins
             FROM projects project
             JOIN project_settings settings ON settings.project_id = project.id
             JOIN signing_keys signing_key
               ON signing_key.project_id = project.id AND signing_key.active
             WHERE project.id = $1
             LIMIT 1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            // The credential matched but the project vanished between the two
            // statements.
            return Err(Error::Unauthorized);
        };
        Ok(EdgeProjectConfig {
            ch_project_id: row.get("ch_project_id"),
            active_kid: row.get("kid"),
            active_key: row.get("key_bytes"),
            allowed_origins: row.get("origins"),
            token_ttl_secs: u32_from(&row, "token_ttl_secs")?,
            edge_config_max_age_secs: u32_from(&row, "edge_config_max_age_secs")?,
            consent_mode: row.get("consent_mode"),
            remote_config_version: u32_from(&row, "remote_config_version")?,
            remote_config: row.get("remote_config"),
        })
    }
}
#[derive(Debug, Clone)]
pub struct Org {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct Project {
    pub id: Uuid,
    pub org_id: Uuid,
    pub slug: String,
    pub name: String,
    /// The exact string stored in ClickHouse `project_id`.
    pub ch_project_id: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewProject {
    pub org_id: Uuid,
    pub slug: String,
    pub name: String,
    pub ch_project_id: String,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
}

#[derive(Debug, Clone)]
pub struct CreatedProject {
    pub project: Project,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
    pub signing_key: SigningKey,
}

#[derive(Debug, Clone)]
pub struct ProjectDetails {
    pub project: Project,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
    pub signing_key: SigningKey,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProjectSettings {
    /// IANA timezone used for query buckets; quota and usage days remain UTC.
    pub timezone: String,
    pub retention_days: u32,
    pub network_retention_days: u32,
    pub token_ttl_secs: u32,
    pub edge_config_max_age_secs: u32,
    /// `opt_in` or `full`, the values `spec/edge.md` defines.
    pub consent_mode: String,
    pub remote_config_version: u32,
    pub remote_config: Value,
    /// `None` is unlimited.
    pub max_events_per_day: Option<i64>,
    pub max_replay_bytes_per_day: Option<i64>,
    pub max_network_body_bytes_per_day: Option<i64>,
    pub max_console_records_per_day: Option<i64>,
}

impl Default for ProjectSettings {
    fn default() -> Self {
        Self {
            timezone: "UTC".to_owned(),
            retention_days: 30,
            network_retention_days: 30,
            token_ttl_secs: 3600,
            edge_config_max_age_secs: 60,
            consent_mode: "opt_in".to_owned(),
            remote_config_version: 1,
            remote_config: default_remote_config(),
            max_events_per_day: None,
            max_replay_bytes_per_day: None,
            max_network_body_bytes_per_day: None,
            max_console_records_per_day: None,
        }
    }
}

impl ProjectSettings {
    pub fn validate(&self) -> Result<()> {
        self.timezone
            .parse::<chrono_tz::Tz>()
            .map_err(|_| invalid("project settings timezone must be a known IANA timezone"))?;
        if self.retention_days < 1 {
            return Err(invalid(
                "project settings retention_days must be at least 1",
            ));
        }
        if self.network_retention_days < 1 {
            return Err(invalid(
                "project settings network_retention_days must be at least 1",
            ));
        }
        if !(10..=86_400).contains(&self.token_ttl_secs) {
            return Err(invalid(
                "project settings token_ttl_secs must be between 10 and 86400",
            ));
        }
        if !(1..=3_600).contains(&self.edge_config_max_age_secs) {
            return Err(invalid(
                "project settings edge_config_max_age_secs must be between 1 and 3600",
            ));
        }
        if !matches!(self.consent_mode.as_str(), "opt_in" | "full") {
            return Err(invalid(
                "project settings consent_mode must be opt_in or full",
            ));
        }
        validate_remote_config(&self.remote_config)?;
        for (name, value) in [
            ("max_events_per_day", self.max_events_per_day),
            ("max_replay_bytes_per_day", self.max_replay_bytes_per_day),
            (
                "max_network_body_bytes_per_day",
                self.max_network_body_bytes_per_day,
            ),
            (
                "max_console_records_per_day",
                self.max_console_records_per_day,
            ),
        ] {
            if value.is_some_and(|value| value < 0) {
                return Err(invalid(format!(
                    "project settings {name} must be at least 0 or NULL"
                )));
            }
        }
        for (name, value) in [
            ("retention_days", self.retention_days),
            ("network_retention_days", self.network_retention_days),
            ("token_ttl_secs", self.token_ttl_secs),
            ("edge_config_max_age_secs", self.edge_config_max_age_secs),
            ("remote_config_version", self.remote_config_version),
        ] {
            i32::try_from(value)
                .map_err(|_| invalid(format!("project settings {name} is too large")))?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct SigningKey {
    pub project_id: Uuid,
    pub kid: String,
    pub key_bytes: Vec<u8>,
    pub active: bool,
    pub created_at: DateTime<Utc>,
}

impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigningKey")
            .field("project_id", &self.project_id)
            .field("kid", &self.kid)
            .field(
                "key_bytes",
                &format_args!("<{} bytes>", self.key_bytes.len()),
            )
            .field("active", &self.active)
            .field("created_at", &self.created_at)
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct EdgeCredential {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

pub struct CreatedEdgeCredential {
    pub credential: EdgeCredential,
    /// Returned once at creation; never stored and never readable again.
    pub secret: String,
}

impl fmt::Debug for CreatedEdgeCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedEdgeCredential")
            .field("credential", &self.credential)
            .field("secret", &"<redacted>")
            .finish()
    }
}

/// Everything `GET /api/v1/edge/config` needs for one authenticated project.
#[derive(Debug, Clone)]
pub struct EdgeProjectConfig {
    /// The ClickHouse `project_id` string, served as the response's `project`.
    pub ch_project_id: String,
    pub active_kid: String,
    pub active_key: Vec<u8>,
    pub allowed_origins: Vec<String>,
    pub token_ttl_secs: u32,
    pub edge_config_max_age_secs: u32,
    pub consent_mode: String,
    pub remote_config_version: u32,
    pub remote_config: Value,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

fn conflict(error: sqlx::Error) -> Error {
    if let sqlx::Error::Database(database) = &error
        && database.code().as_deref() == Some("23505")
    {
        return Error::Conflict(database.message().to_owned());
    }
    error.into()
}

fn validate_slug(value: &str, field: &str) -> Result<()> {
    if (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte))
    {
        Ok(())
    } else {
        Err(invalid(format!(
            "{field} {value:?} must match ^[a-z0-9_-]{{1,64}}$"
        )))
    }
}

fn validate_origins(origins: &[String]) -> Result<Vec<String>> {
    if origins.is_empty() {
        return Err(invalid("project origins must not be empty"));
    }
    let mut unique = BTreeSet::new();
    for origin in origins {
        if !valid_origin(origin) {
            return Err(invalid(format!(
                "project origin {origin:?} must be scheme://host[:port] as a browser sends it: http or https, lowercase, no trailing slash, default port omitted"
            )));
        }
        unique.insert(origin.clone());
    }
    Ok(unique.into_iter().collect())
}

/// Accepts only an http(s) origin the URL parser serializes back to the same
/// string, matching the configuration file's rule.
fn valid_origin(origin: &str) -> bool {
    url::Url::parse(origin).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https") && url.origin().ascii_serialization() == origin
    })
}

fn validate_remote_config(value: &Value) -> Result<()> {
    let Some(object) = value.as_object() else {
        return Err(invalid(
            "project settings remote_config must be a JSON object",
        ));
    };
    if object.len() != REMOTE_CONFIG_KEYS.len()
        || REMOTE_CONFIG_KEYS
            .iter()
            .any(|key| !object.contains_key(*key))
    {
        return Err(invalid(format!(
            "project settings remote_config must have exactly the keys {}",
            REMOTE_CONFIG_KEYS.join(", ")
        )));
    }
    for key in [
        "autocapture",
        "canvas",
        "console",
        "errors",
        "frustration",
        "mask_all_text",
        "navigation",
        "network",
        "network_bodies",
        "profiling",
        "replay",
        "vitals",
    ] {
        if !object[key].is_boolean() {
            return Err(invalid(format!(
                "project settings remote_config.{key} must be a boolean"
            )));
        }
    }
    let sample_rate = object["sample_rate"]
        .as_f64()
        .ok_or_else(|| invalid("project settings remote_config.sample_rate must be a number"))?;
    if !(0.0..=1.0).contains(&sample_rate) {
        return Err(invalid(
            "project settings remote_config.sample_rate must be between 0 and 1",
        ));
    }
    let flush_interval_ms = object["flush_interval_ms"].as_u64().ok_or_else(|| {
        invalid("project settings remote_config.flush_interval_ms must be a number")
    })?;
    if flush_interval_ms < 100 {
        return Err(invalid(
            "project settings remote_config.flush_interval_ms must be at least 100",
        ));
    }
    Ok(())
}

async fn insert_settings(
    transaction: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    settings: &ProjectSettings,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO project_settings (
             project_id, retention_days, network_retention_days, token_ttl_secs,
             edge_config_max_age_secs, consent_mode, remote_config_version,
             remote_config, max_events_per_day, max_replay_bytes_per_day,
             max_network_body_bytes_per_day, max_console_records_per_day, timezone
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
    )
    .bind(project_id)
    .bind(settings.retention_days as i32)
    .bind(settings.network_retention_days as i32)
    .bind(settings.token_ttl_secs as i32)
    .bind(settings.edge_config_max_age_secs as i32)
    .bind(&settings.consent_mode)
    .bind(settings.remote_config_version as i32)
    .bind(&settings.remote_config)
    .bind(settings.max_events_per_day)
    .bind(settings.max_replay_bytes_per_day)
    .bind(settings.max_network_body_bytes_per_day)
    .bind(settings.max_console_records_per_day)
    .bind(&settings.timezone)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

fn settings_from_row(row: &sqlx::postgres::PgRow) -> Result<ProjectSettings> {
    Ok(ProjectSettings {
        timezone: row.get("timezone"),
        retention_days: u32_from(row, "retention_days")?,
        network_retention_days: u32_from(row, "network_retention_days")?,
        token_ttl_secs: u32_from(row, "token_ttl_secs")?,
        edge_config_max_age_secs: u32_from(row, "edge_config_max_age_secs")?,
        consent_mode: row.get("consent_mode"),
        remote_config_version: u32_from(row, "remote_config_version")?,
        remote_config: row.get("remote_config"),
        max_events_per_day: row.get("max_events_per_day"),
        max_replay_bytes_per_day: row.get("max_replay_bytes_per_day"),
        max_network_body_bytes_per_day: row.get("max_network_body_bytes_per_day"),
        max_console_records_per_day: row.get("max_console_records_per_day"),
    })
}

fn u32_from(row: &sqlx::postgres::PgRow, name: &str) -> Result<u32> {
    let value: i32 = row.try_get(name)?;
    u32::try_from(value).map_err(|_| invalid(format!("database column {name} is negative")))
}

async fn project_org(tx: &mut Transaction<'_, Postgres>, project: Uuid) -> Result<Uuid> {
    sqlx::query_scalar("SELECT org_id FROM projects WHERE id = $1 FOR UPDATE")
        .bind(project)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NotFound("project"))
}

/// 32 bytes from two v4 UUIDs: 244 random bits, ample for a signing key.
fn random_bytes() -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    bytes
}

fn generate_key() -> (String, Vec<u8>) {
    (
        format!("k-{}", Uuid::new_v4().simple()),
        random_bytes().to_vec(),
    )
}

fn generate_secret() -> String {
    URL_SAFE_NO_PAD.encode(random_bytes())
}
