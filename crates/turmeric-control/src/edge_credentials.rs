//! Edge credentials: the secret the edge presents for project configuration.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction, postgres::PgRow};
use uuid::Uuid;

use crate::iac::{check_absent, check_etag, check_owner, etag_tag, validate_owner};
use crate::*;

#[derive(Debug, Clone)]
pub struct EdgeCredential {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub created_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
    /// The strong ETag source.
    pub version: i64,
    pub managed_by: Option<String>,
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

/// A PUT replaces a credential's document. The id is the key, and a PUT with a
/// UUID creates the credential with that id.
#[derive(Debug)]
pub struct EdgeCredentialPut {
    pub name: String,
    pub managed_by: OwnerUpdate,
}

/// The result of a credential PUT. The secret is present only when this request
/// created the credential, so an identical replay returns none.
pub struct EdgeCredentialWrite {
    pub written: Written<EdgeCredential>,
    pub secret: Option<String>,
}

impl fmt::Debug for EdgeCredentialWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EdgeCredentialWrite")
            .field("written", &self.written)
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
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

/// One project entry returned by the internal edge snapshot endpoint used by
/// `aether-edge-telemetry` to sync active configs and credential hashes to CF KV.
#[derive(Debug, Clone)]
pub struct EdgeSnapshotEntry {
    pub project_id: Uuid,
    /// Lowercase hex SHA-256 hashes of every non-revoked edge credential for this project.
    pub credential_hashes: Vec<String>,
    pub config: EdgeProjectConfig,
}

const CREDENTIAL_COLUMNS: &str =
    "id, project_id, name, created_at, revoked_at, version, managed_by";

fn credential_row(row: PgRow) -> EdgeCredential {
    EdgeCredential {
        id: row.get("id"),
        project_id: row.get("project_id"),
        name: row.get("name"),
        created_at: row.get("created_at"),
        revoked_at: row.get("revoked_at"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
    }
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
        let (secret, secret_hash) = mint_secret();
        let id = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let row = insert_credential(&mut tx, id, project_id, name, &secret_hash, None).await?;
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
                version: 1,
                managed_by: None,
            },
            secret,
        })
    }

    /// Creates the credential with the given id, or replaces the stored
    /// document. A replay that changes nothing returns no secret. A revoked
    /// credential cannot be changed.
    pub async fn put_edge_credential(
        &self,
        project_id: Uuid,
        id: Uuid,
        put: EdgeCredentialPut,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<EdgeCredentialWrite> {
        if put.name.trim().is_empty() {
            return Err(invalid("edge credential name must not be empty"));
        }
        if let Some(Some(owner)) = &put.managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let stored = lock_credential(&mut tx, project_id, id).await?;
        let Some(current) = stored else {
            check_absent(pre)?;
            check_owner(None, &put.managed_by, pre.marker.as_deref())?;
            let (secret, secret_hash) = mint_secret();
            let owner = put.managed_by.clone().flatten();
            let row = insert_credential(
                &mut tx,
                id,
                project_id,
                &put.name,
                &secret_hash,
                owner.as_deref(),
            )
            .await?;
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
            return Ok(EdgeCredentialWrite {
                written: Written::Created(EdgeCredential {
                    id,
                    project_id,
                    name: put.name,
                    created_at: row.get("created_at"),
                    revoked_at: None,
                    version: 1,
                    managed_by: owner,
                }),
                secret: Some(secret),
            });
        };
        check_owner(
            current.managed_by.as_deref(),
            &put.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        if current.revoked_at.is_some() {
            return Err(Error::Conflict("the edge credential is revoked".to_owned()));
        }
        let next = EdgeCredential {
            name: put.name,
            managed_by: match put.managed_by {
                None => current.managed_by.clone(),
                Some(owner) => owner,
            },
            ..current.clone()
        };
        if next.name == current.name && next.managed_by == current.managed_by {
            return Ok(EdgeCredentialWrite {
                written: Written::Unchanged(current),
                secret: None,
            });
        }
        sqlx::query(
            "UPDATE edge_credentials SET name = $3, managed_by = $4, version = version + 1
             WHERE project_id = $1 AND id = $2",
        )
        .bind(project_id)
        .bind(id)
        .bind(&next.name)
        .bind(&next.managed_by)
        .execute(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::EdgeCredentialUpdated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(EdgeCredentialWrite {
            written: Written::Updated(EdgeCredential {
                version: current.version + 1,
                ..next
            }),
            secret: None,
        })
    }

    pub async fn edge_credentials(&self, project_id: Uuid) -> Result<Vec<EdgeCredential>> {
        let rows = sqlx::query(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM edge_credentials
             WHERE project_id = $1 ORDER BY created_at, id"
        ))
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(credential_row).collect())
    }

    /// One credential's metadata, for reads and imports. The secret is never
    /// readable after creation.
    pub async fn edge_credential(&self, project_id: Uuid, id: Uuid) -> Result<EdgeCredential> {
        let row = sqlx::query(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM edge_credentials WHERE project_id = $1 AND id = $2"
        ))
        .bind(project_id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("edge credential"))?;
        Ok(credential_row(row))
    }

    /// Revokes a credential. Revoking a revoked credential is a no-op: no version
    /// bump and no audit row. The next `edge_authenticate` with that secret fails
    /// without a restart.
    pub async fn revoke_edge_credential(
        &self,
        project_id: Uuid,
        credential_id: Uuid,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        let current = lock_credential(&mut tx, project_id, credential_id)
            .await?
            .ok_or(Error::NotFound("edge credential"))?;
        check_owner(current.managed_by.as_deref(), &None, pre.marker.as_deref())?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        if current.revoked_at.is_some() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE edge_credentials SET revoked_at = now(), version = version + 1
             WHERE id = $1 AND project_id = $2",
        )
        .bind(credential_id)
        .bind(project_id)
        .execute(&mut *tx)
        .await?;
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
                        WHERE origin.project_id = project.id ORDER BY origin.origin COLLATE \"C\"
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

    /// Lists every project that has an active signing key and at least one
    /// non-revoked edge credential, together with lowercase hex SHA-256 hashes
    /// of those credentials. Intended strictly for cluster-internal sync
    /// gated by mTLS / network policy.
    pub async fn edge_snapshot(&self) -> Result<Vec<EdgeSnapshotEntry>> {
        let rows = sqlx::query(
            "SELECT project.id AS project_id,
                    project.ch_project_id,
                    settings.token_ttl_secs, settings.edge_config_max_age_secs,
                    settings.consent_mode, settings.remote_config_version,
                    settings.remote_config,
                    signing_key.kid, signing_key.key_bytes,
                    ARRAY(
                        SELECT origin.origin FROM project_origins origin
                        WHERE origin.project_id = project.id ORDER BY origin.origin COLLATE \"C\"
                    ) AS origins,
                    ARRAY(
                        SELECT encode(cred.secret_hash, 'hex') FROM edge_credentials cred
                        WHERE cred.project_id = project.id AND cred.revoked_at IS NULL
                        ORDER BY encode(cred.secret_hash, 'hex') COLLATE \"C\"
                    ) AS credential_hashes
             FROM projects project
             JOIN project_settings settings ON settings.project_id = project.id
             JOIN signing_keys signing_key
               ON signing_key.project_id = project.id AND signing_key.active
             WHERE EXISTS (
                 SELECT 1 FROM edge_credentials cred
                 WHERE cred.project_id = project.id AND cred.revoked_at IS NULL
             )
             ORDER BY project.id",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            entries.push(EdgeSnapshotEntry {
                project_id: row.get("project_id"),
                credential_hashes: row.get("credential_hashes"),
                config: EdgeProjectConfig {
                    ch_project_id: row.get("ch_project_id"),
                    active_kid: row.get("kid"),
                    active_key: row.get("key_bytes"),
                    allowed_origins: row.get("origins"),
                    token_ttl_secs: u32_from(&row, "token_ttl_secs")?,
                    edge_config_max_age_secs: u32_from(&row, "edge_config_max_age_secs")?,
                    consent_mode: row.get("consent_mode"),
                    remote_config_version: u32_from(&row, "remote_config_version")?,
                    remote_config: row.get("remote_config"),
                },
            });
        }
        Ok(entries)
    }
}

/// Mints a secret and returns it with the hash the database keeps.
fn mint_secret() -> (String, Vec<u8>) {
    let secret = URL_SAFE_NO_PAD.encode(random_bytes());
    let hash = Sha256::digest(secret.as_bytes()).to_vec();
    (secret, hash)
}

async fn insert_credential(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    project_id: Uuid,
    name: &str,
    secret_hash: &[u8],
    managed_by: Option<&str>,
) -> Result<PgRow> {
    sqlx::query(
        "INSERT INTO edge_credentials (id, project_id, name, secret_hash, managed_by)
         SELECT $1, project.id, $3, $4, $5 FROM projects project WHERE project.id = $2
         RETURNING created_at",
    )
    .bind(id)
    .bind(project_id)
    .bind(name)
    .bind(secret_hash)
    .bind(managed_by)
    .fetch_optional(&mut **tx)
    .await
    .map_err(conflict)?
    .ok_or(Error::NotFound("project"))
}

async fn lock_credential(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    id: Uuid,
) -> Result<Option<EdgeCredential>> {
    let row = sqlx::query(&format!(
        "SELECT {CREDENTIAL_COLUMNS} FROM edge_credentials
         WHERE project_id = $1 AND id = $2 FOR UPDATE"
    ))
    .bind(project_id)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(credential_row))
}
