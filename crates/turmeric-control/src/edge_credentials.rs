//! Edge credentials: the secret the edge presents for project configuration.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use uuid::Uuid;

use crate::*;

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

impl Control {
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

fn generate_secret() -> String {
    URL_SAFE_NO_PAD.encode(random_bytes())
}
