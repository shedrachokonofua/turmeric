//! Signing keys: the HMAC keys the edge mints tokens with.

use std::fmt;

use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction, postgres::PgRow};
use uuid::Uuid;

use crate::iac::{check_absent, check_etag, check_owner, etag_tag, validate_owner};
use crate::*;

#[derive(Clone)]
pub struct SigningKey {
    pub project_id: Uuid,
    pub kid: String,
    pub key_bytes: Vec<u8>,
    pub active: bool,
    pub created_at: DateTime<Utc>,
    /// The strong ETag source. Bumped when `active` changes or the owner does.
    pub version: i64,
    pub managed_by: Option<String>,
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
            .field("version", &self.version)
            .field("managed_by", &self.managed_by)
            .finish()
    }
}

const KEY_COLUMNS: &str =
    "project_id, kid, key_bytes, active, created_at, version, managed_by, revoked_at";

fn key_row(row: PgRow) -> SigningKey {
    SigningKey {
        project_id: row.get("project_id"),
        kid: row.get("kid"),
        key_bytes: row.get("key_bytes"),
        active: row.get("active"),
        created_at: row.get("created_at"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
    }
}

impl Control {
    /// Every key, active or not; rotation never deletes old keys.
    pub async fn signing_keys(&self, project_id: Uuid) -> Result<Vec<SigningKey>> {
        signing_keys_on(&self.pool, project_id).await
    }

    /// One key by its `kid`, for reads and imports. Key bytes are never exposed
    /// by the API; the `Debug` impl elides them too.
    pub async fn signing_key(&self, project_id: Uuid, kid: &str) -> Result<SigningKey> {
        let row = sqlx::query(&format!(
            "SELECT {KEY_COLUMNS} FROM signing_keys
             WHERE project_id = $1 AND kid = $2 AND revoked_at IS NULL"
        ))
        .bind(project_id)
        .bind(kid)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("signing key"))?;
        Ok(key_row(row))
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
            version: 1,
            managed_by: None,
        })
    }

    /// Inserts a new active key and marks the previous one inactive. The
    /// project row lock serializes concurrent rotations, and the project's
    /// version moves because its read embeds the active key.
    ///
    /// The owner of the key being deactivated must be presented as the marker,
    /// and a `managed_by` in the request claims the new key for that owner, so it
    /// needs the same marker. The project's owner is not consulted: the key is a
    /// separate resource with its own owner. `If-Match` is optional for this
    /// action.
    pub async fn rotate_signing_key(
        &self,
        project_id: Uuid,
        managed_by: Option<String>,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<SigningKey> {
        if let Some(owner) = &managed_by {
            validate_owner(owner)?;
        }
        let (kid, key_bytes) = generate_key();
        let mut transaction = self.pool.begin().await?;
        let project: Option<(i64, Option<String>, Uuid)> = sqlx::query_as(
            "SELECT version, managed_by, org_id FROM projects WHERE id = $1 FOR UPDATE",
        )
        .bind(project_id)
        .fetch_optional(&mut *transaction)
        .await?;
        let Some((version, _, org)) = project else {
            return Err(Error::NotFound("project"));
        };
        check_owner(None, &managed_by.clone().map(Some), pre.marker.as_deref())?;
        check_etag(&etag_tag(project_id, version), version, pre, false)?;
        let active_owner: Option<Option<String>> = sqlx::query_scalar(
            "SELECT managed_by FROM signing_keys WHERE project_id = $1 AND active FOR UPDATE",
        )
        .bind(project_id)
        .fetch_optional(&mut *transaction)
        .await?;
        if let Some(active_owner) = active_owner {
            check_owner(active_owner.as_deref(), &None, pre.marker.as_deref())?;
        }
        sqlx::query(
            "UPDATE signing_keys SET active = false, version = version + 1
             WHERE project_id = $1 AND active",
        )
        .bind(project_id)
        .execute(&mut *transaction)
        .await?;
        let row = sqlx::query(
            "INSERT INTO signing_keys (project_id, kid, key_bytes, active, managed_by)
             VALUES ($1, $2, $3, true, $4) RETURNING created_at",
        )
        .bind(project_id)
        .bind(&kid)
        .bind(&key_bytes)
        .bind(&managed_by)
        .fetch_one(&mut *transaction)
        .await?;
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
            version: 1,
            managed_by,
        })
    }

    /// Sets or releases a key's owner. Requires `If-Match`, like every update. The
    /// project's owner must be presented too: the key is part of the project document.
    pub async fn update_signing_key(
        &self,
        project_id: Uuid,
        kid: &str,
        managed_by: OwnerUpdate,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<SigningKey> {
        if let Some(Some(owner)) = &managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let (org, _) = lock_project_owner(&mut tx, project_id).await?;
        let (current, revoked) = lock_key(&mut tx, project_id, kid).await?;
        if revoked {
            return Err(Error::NotFound("signing key"));
        }
        check_owner(
            current.managed_by.as_deref(),
            &managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(format!("{project_id}/{kid}"), current.version),
            current.version,
            pre,
            true,
        )?;
        let owner = match managed_by {
            None => current.managed_by.clone(),
            Some(owner) => owner,
        };
        if owner == current.managed_by {
            return Ok(current);
        }
        sqlx::query(
            "UPDATE signing_keys SET managed_by = $3, version = version + 1
             WHERE project_id = $1 AND kid = $2",
        )
        .bind(project_id)
        .bind(kid)
        .bind(&owner)
        .execute(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::SigningKeyUpdated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(SigningKey {
            managed_by: owner,
            version: current.version + 1,
            ..current
        })
    }

    /// Creates the key `kid` as the active key, or reconciles that key: the idempotent
    /// PUT. Creating retires the active key, as rotation does, and claims the new key
    /// for `managed_by`. An existing key is unchanged when `managed_by` matches, and
    /// claiming or releasing it moves its owner. A retired key is a conflict, because a
    /// retired key is never reactivated. The key's own owner governs it; the
    /// project's owner is not consulted.
    pub async fn put_signing_key(
        &self,
        project_id: Uuid,
        kid: &str,
        managed_by: OwnerUpdate,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Written<SigningKey>> {
        validate_slug(kid, "signing_key.kid")?;
        if let Some(Some(owner)) = &managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let (org, _) = lock_project_owner(&mut tx, project_id).await?;
        let Some((current, revoked)) = lock_key_if_present(&mut tx, project_id, kid).await? else {
            check_absent(pre)?;
            check_owner(None, &managed_by, pre.marker.as_deref())?;
            let active: Option<Option<String>> = sqlx::query_scalar(
                "SELECT managed_by FROM signing_keys WHERE project_id = $1 AND active FOR UPDATE",
            )
            .bind(project_id)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(active_owner) = active {
                check_owner(active_owner.as_deref(), &None, pre.marker.as_deref())?;
            }
            sqlx::query(
                "UPDATE signing_keys SET active = false, version = version + 1
                 WHERE project_id = $1 AND active",
            )
            .bind(project_id)
            .execute(&mut *tx)
            .await?;
            let (_, key_bytes) = generate_key();
            let owner = managed_by.flatten();
            let row = sqlx::query(
                "INSERT INTO signing_keys (project_id, kid, key_bytes, active, managed_by)
                 VALUES ($1, $2, $3, true, $4) RETURNING created_at",
            )
            .bind(project_id)
            .bind(kid)
            .bind(&key_bytes)
            .bind(&owner)
            .fetch_one(&mut *tx)
            .await?;
            emit(
                &mut tx,
                AuditEvent {
                    org,
                    project: Some(project_id),
                    actor: actor.clone(),
                    resource_id: project_id,
                    details: AuditDetails::SigningKeyRotated,
                },
            )
            .await?;
            tx.commit().await?;
            return Ok(Written::Created(SigningKey {
                project_id,
                kid: kid.to_owned(),
                key_bytes,
                active: true,
                created_at: row.get("created_at"),
                version: 1,
                managed_by: owner,
            }));
        };
        if revoked {
            return Err(Error::Conflict(
                "a revoked signing key is never reused".to_owned(),
            ));
        }
        check_owner(
            current.managed_by.as_deref(),
            &managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(format!("{project_id}/{kid}"), current.version),
            current.version,
            pre,
            true,
        )?;
        if !current.active {
            return Err(Error::Conflict(
                "a retired signing key is never reactivated".to_owned(),
            ));
        }
        let owner = match managed_by {
            None => current.managed_by.clone(),
            Some(owner) => owner,
        };
        if owner == current.managed_by {
            return Ok(Written::Unchanged(current));
        }
        sqlx::query(
            "UPDATE signing_keys SET managed_by = $3, version = version + 1
             WHERE project_id = $1 AND kid = $2",
        )
        .bind(project_id)
        .bind(kid)
        .bind(&owner)
        .execute(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::SigningKeyUpdated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(Written::Updated(SigningKey {
            managed_by: owner,
            version: current.version + 1,
            ..current
        }))
    }

    /// Deletes an inactive key. The active key must be rotated first, so a
    /// project always has exactly one key that verifies. The key's own owner
    /// governs it; the project's owner is not consulted.
    pub async fn revoke_signing_key(
        &self,
        project_id: Uuid,
        kid: &str,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let (org, _) = lock_project_owner(&mut tx, project_id).await?;
        let (current, revoked) = lock_key(&mut tx, project_id, kid).await?;
        check_owner(current.managed_by.as_deref(), &None, pre.marker.as_deref())?;
        check_etag(
            &etag_tag(format!("{project_id}/{kid}"), current.version),
            current.version,
            pre,
            true,
        )?;
        if revoked {
            // Revocation is idempotent: a replay naming the current version changes nothing.
            return Ok(());
        }
        if current.active {
            return Err(invalid("rotate before revoking the active signing key"));
        }
        sqlx::query(
            "UPDATE signing_keys SET revoked_at = now(), version = version + 1
             WHERE project_id = $1 AND kid = $2 AND revoked_at IS NULL",
        )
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

/// Every key of a project, read through `executor`. The project document passes its own
/// transaction, so its keys share the snapshot of the rest of the document.
pub(crate) async fn signing_keys_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    project_id: Uuid,
) -> Result<Vec<SigningKey>> {
    let rows = sqlx::query(&format!(
        "SELECT {KEY_COLUMNS} FROM signing_keys
         WHERE project_id = $1 AND revoked_at IS NULL ORDER BY created_at, kid"
    ))
    .bind(project_id)
    .fetch_all(executor)
    .await?;
    Ok(rows.into_iter().map(key_row).collect())
}

async fn lock_key_if_present(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    kid: &str,
) -> Result<Option<(SigningKey, bool)>> {
    let row = sqlx::query(&format!(
        "SELECT {KEY_COLUMNS} FROM signing_keys WHERE project_id = $1 AND kid = $2 FOR UPDATE"
    ))
    .bind(project_id)
    .bind(kid)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|row| {
        let revoked = row.get::<Option<DateTime<Utc>>, _>("revoked_at").is_some();
        (key_row(row), revoked)
    }))
}

async fn lock_key(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    kid: &str,
) -> Result<(SigningKey, bool)> {
    let row = sqlx::query(&format!(
        "SELECT {KEY_COLUMNS} FROM signing_keys WHERE project_id = $1 AND kid = $2 FOR UPDATE"
    ))
    .bind(project_id)
    .bind(kid)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("signing key"))?;
    let revoked = row.get::<Option<DateTime<Utc>>, _>("revoked_at").is_some();
    Ok((key_row(row), revoked))
}

/// The project's org and owner, locked for a key write. A key is part of the project
/// document its owner manages, so the project owner is checked as well as the key's own.
async fn lock_project_owner(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
) -> Result<(Uuid, Option<String>)> {
    sqlx::query_as::<_, (Uuid, Option<String>)>(
        "SELECT org_id, managed_by FROM projects WHERE id = $1 FOR UPDATE",
    )
    .bind(project_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("project"))
}
