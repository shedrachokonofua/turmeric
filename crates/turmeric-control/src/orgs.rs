//! Orgs: the tenant root every project belongs to.

use chrono::{DateTime, Utc};
use sqlx::{Postgres, Transaction, postgres::PgRow};
use uuid::Uuid;

use crate::*;

#[derive(Debug, Clone)]
pub struct Org {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    /// The strong ETag source; bumped by every change to this representation.
    pub version: i64,
    pub managed_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Default)]
pub struct OrgPatch {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub managed_by: OwnerUpdate,
}

/// A PUT replaces the document. The slug is the natural key: it is taken from
/// the path, or from the body when the path names the UUID.
#[derive(Debug, Default)]
pub struct OrgPut {
    pub slug: Option<String>,
    pub name: String,
    pub managed_by: OwnerUpdate,
}

impl Control {
    pub async fn create_org(&self, slug: &str, name: &str, actor: &Actor) -> Result<Org> {
        validate_slug(slug, "org.slug")?;
        validate_natural_key(slug, "org.slug")?;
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
            version: 1,
            managed_by: None,
            created_at: row.get("created_at"),
        })
    }

    pub async fn org_by_slug(&self, slug: &str) -> Result<Org> {
        self.org_by_reference(&Reference::parse(slug)).await
    }

    /// Reads the org a reference names: the UUID when one matches, else the slug.
    pub async fn org_by_reference(&self, reference: &Reference) -> Result<Org> {
        let row = sqlx::query(
            "SELECT id, slug, name, version, managed_by, created_at FROM orgs
             WHERE id = $1 OR slug = $2
             ORDER BY (id = $1) DESC NULLS LAST LIMIT 1",
        )
        .bind(reference.id)
        .bind(&reference.natural)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("org"))?;
        Ok(org_row(row))
    }

    pub async fn read_org(&self, id: Uuid) -> Result<Org> {
        let row = sqlx::query(
            "SELECT id, slug, name, version, managed_by, created_at FROM orgs WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("org"))?;
        Ok(org_row(row))
    }

    /// Partial update. A request that changes nothing writes nothing and
    /// returns the stored org at its current version.
    pub async fn patch_org(
        &self,
        id: Uuid,
        patch: OrgPatch,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Org> {
        if let Some(slug) = &patch.slug {
            validate_slug(slug, "org.slug")?;
        }
        if patch
            .name
            .as_ref()
            .is_some_and(|name| name.trim().is_empty())
        {
            return Err(invalid("org.name must not be empty"));
        }
        if let Some(Some(owner)) = &patch.managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let current = lock_org_by_id(&mut tx, id).await?;
        check_owner(
            current.managed_by.as_deref(),
            &patch.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        let next = Org {
            slug: patch.slug.unwrap_or_else(|| current.slug.clone()),
            name: patch.name.unwrap_or_else(|| current.name.clone()),
            managed_by: match patch.managed_by {
                None => current.managed_by.clone(),
                Some(owner) => owner,
            },
            ..current.clone()
        };
        if next.slug != current.slug {
            validate_natural_key(&next.slug, "org.slug")?;
        }
        if same_org(&next, &current) {
            return Ok(current);
        }
        let written = write_org(&mut tx, &current, next, actor).await?;
        tx.commit().await?;
        Ok(written)
    }

    /// Creates the org a reference names, or replaces the stored document. Only
    /// the caller decides who may create (platform only); this checks the
    /// stored state, the precondition and the ownership rule. `authorized` is the
    /// org the caller's access was checked against, or `None` when the caller may
    /// only create. The reference is kept as the caller sent it, so the natural-key
    /// rename rule sees how the org was reached.
    pub async fn put_org(
        &self,
        reference: &Reference,
        authorized: Option<Uuid>,
        put: OrgPut,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Written<Org>> {
        if put.name.trim().is_empty() {
            return Err(invalid("org.name must not be empty"));
        }
        if let Some(Some(owner)) = &put.managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        // Refuse a write to any org but the one the caller was checked against: a natural
        // key can change hands between that check and this lock.
        let locked = lock_org_by_reference(&mut tx, reference).await?;
        if locked.as_ref().map(|org| org.id) != authorized {
            return Err(match authorized {
                Some(_) => Error::NotFound("org"),
                None => Error::Conflict("org created concurrently; retry".to_owned()),
            });
        }
        let Some(current) = locked else {
            check_absent(pre)?;
            check_owner(None, &put.managed_by, pre.marker.as_deref())?;
            let (id, slug) = create_key(reference, put.slug.as_deref(), "org.slug")?;
            validate_slug(&slug, "org.slug")?;
            validate_natural_key(&slug, "org.slug")?;
            let managed_by = put.managed_by.flatten();
            let row = sqlx::query(
                "INSERT INTO orgs (id, slug, name, managed_by) VALUES ($1, $2, $3, $4)
                 RETURNING created_at",
            )
            .bind(id)
            .bind(&slug)
            .bind(&put.name)
            .bind(&managed_by)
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
            return Ok(Written::Created(Org {
                id,
                slug,
                name: put.name,
                version: 1,
                managed_by,
                created_at: row.get("created_at"),
            }));
        };
        let matched_by_id = reference.id == Some(current.id);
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
        let slug = update_natural(
            reference,
            matched_by_id,
            &current.slug,
            put.slug.as_deref(),
            "org.slug",
        )?;
        if slug != current.slug {
            validate_natural_key(&slug, "org.slug")?;
        }
        let next = Org {
            slug,
            name: put.name,
            managed_by: match put.managed_by {
                None => current.managed_by.clone(),
                Some(owner) => owner,
            },
            ..current.clone()
        };
        if same_org(&next, &current) {
            return Ok(Written::Unchanged(current));
        }
        let written = write_org(&mut tx, &current, next, actor).await?;
        tx.commit().await?;
        Ok(Written::Updated(written))
    }
}

fn same_org(next: &Org, current: &Org) -> bool {
    next.slug == current.slug && next.name == current.name && next.managed_by == current.managed_by
}

/// Writes a changed org, bumps its version and records the audit row in the
/// same transaction. The caller holds the row lock.
async fn write_org(
    tx: &mut Transaction<'_, Postgres>,
    current: &Org,
    next: Org,
    actor: &Actor,
) -> Result<Org> {
    sqlx::query(
        "UPDATE orgs SET slug = $2, name = $3, managed_by = $4, version = version + 1
         WHERE id = $1",
    )
    .bind(current.id)
    .bind(&next.slug)
    .bind(&next.name)
    .bind(&next.managed_by)
    .execute(&mut **tx)
    .await
    .map_err(conflict)?;
    emit(
        tx,
        AuditEvent {
            org: current.id,
            project: None,
            actor: actor.clone(),
            resource_id: current.id,
            details: AuditDetails::OrgUpdated,
        },
    )
    .await?;
    Ok(Org {
        version: current.version + 1,
        ..next
    })
}

async fn lock_org_by_id(tx: &mut Transaction<'_, Postgres>, id: Uuid) -> Result<Org> {
    let row = sqlx::query(
        "SELECT id, slug, name, version, managed_by, created_at FROM orgs
         WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("org"))?;
    Ok(org_row(row))
}

/// The org a reference names, locked. `None` when nothing matches.
async fn lock_org_by_reference(
    tx: &mut Transaction<'_, Postgres>,
    reference: &Reference,
) -> Result<Option<Org>> {
    let row = sqlx::query(
        "SELECT id, slug, name, version, managed_by, created_at FROM orgs
         WHERE id = $1 OR slug = $2
         ORDER BY (id = $1) DESC NULLS LAST LIMIT 1 FOR UPDATE",
    )
    .bind(reference.id)
    .bind(&reference.natural)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(org_row))
}

pub(crate) fn org_row(row: PgRow) -> Org {
    Org {
        id: row.get("id"),
        slug: row.get("slug"),
        name: row.get("name"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
        created_at: row.get("created_at"),
    }
}
