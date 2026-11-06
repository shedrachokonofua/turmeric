//! Orgs: the tenant root every project belongs to.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::*;

#[derive(Debug, Clone)]
pub struct Org {
    pub id: Uuid,
    pub slug: String,
    pub name: String,
    pub created_at: DateTime<Utc>,
}

impl Control {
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
}
