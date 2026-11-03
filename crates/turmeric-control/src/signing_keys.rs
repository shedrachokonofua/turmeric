//! Signing keys: the HMAC keys the edge mints tokens with.

use std::fmt;

use chrono::{DateTime, Utc};
use sqlx::Row as _;
use uuid::Uuid;

use crate::*;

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

impl Control {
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
}
