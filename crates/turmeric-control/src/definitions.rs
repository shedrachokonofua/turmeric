//! Authoritative definitions. Project locks serialize mutations and polling watermarks.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;

use serde::{Deserialize, Serialize};

use crate::*;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum DefinitionKind {
    #[serde(rename = "virtual-events")]
    VirtualEvents,
    #[serde(rename = "property-rules")]
    PropertyRules,
    #[serde(rename = "lookup-tables")]
    LookupTables,
    #[serde(rename = "endpoint-patterns")]
    EndpointPatterns,
}
impl DefinitionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::VirtualEvents => "virtual-events",
            Self::PropertyRules => "property-rules",
            Self::LookupTables => "lookup-tables",
            Self::EndpointPatterns => "endpoint-patterns",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Definition {
    pub id: Uuid,
    pub project_id: Uuid,
    pub kind: DefinitionKind,
    /// Endpoint patterns use the pattern itself as their name/key.
    pub name: String,
    pub definition: Value,
    pub rows: BTreeMap<String, Value>,
    pub version: i64,
    pub updated_at: DateTime<Utc>,
}

impl Control {
    pub async fn list_definitions(
        &self,
        project: Uuid,
        kind: DefinitionKind,
    ) -> Result<Vec<Definition>> {
        let rows = sqlx::query("SELECT d.*, COALESCE((SELECT jsonb_object_agg(r.key, r.value) FROM definition_lookup_rows r WHERE r.definition_id = d.id AND NOT r.deleted), '{}'::jsonb) AS rows FROM definitions d WHERE project_id = $1 AND kind = $2 AND NOT deleted ORDER BY name")
            .bind(project).bind(kind.as_str()).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| definition_row(row, kind))
            .collect()
    }

    pub async fn read_definition(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        name: &str,
    ) -> Result<Definition> {
        let row = sqlx::query("SELECT d.*, COALESCE((SELECT jsonb_object_agg(r.key, r.value) FROM definition_lookup_rows r WHERE r.definition_id = d.id AND NOT r.deleted), '{}'::jsonb) AS rows FROM definitions d WHERE project_id = $1 AND kind = $2 AND name = $3 AND NOT deleted")
            .bind(project).bind(kind.as_str()).bind(name).fetch_optional(&self.pool).await?.ok_or(Error::NotFound("definition"))?;
        definition_row(row, kind)
    }
    /// Versions of the named definitions, including tombstones. A name with
    /// no row is absent. The query cache keys on these versions and no others.
    pub async fn definition_versions(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        names: &[String],
    ) -> Result<std::collections::BTreeMap<String, u64>> {
        if names.is_empty() {
            return Ok(std::collections::BTreeMap::new());
        }
        let rows = sqlx::query(
            "SELECT name, version FROM definitions WHERE project_id = $1 AND kind = $2 AND name = ANY($3)",
        )
        .bind(project)
        .bind(kind.as_str())
        .bind(names)
        .fetch_all(&self.pool)
        .await?;
        let mut versions = std::collections::BTreeMap::new();
        for row in rows {
            let name: String = row.try_get("name")?;
            let version: i64 = row.try_get("version")?;
            let version = u64::try_from(version)
                .map_err(|_| crate::invalid("definition version is negative"))?;
            versions.insert(name, version);
        }
        Ok(versions)
    }


    /// PUT replaces the document and lookup rows. Deletion retains tombstones.
    pub async fn put_definition(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        name: &str,
        definition: Value,
        rows: BTreeMap<String, Value>,
        actor: &Actor,
    ) -> Result<Definition> {
        if name.trim().is_empty() || !definition.is_object() {
            return Err(invalid(
                "name must not be empty and definition must be a JSON object",
            ));
        }
        if !matches!(kind, DefinitionKind::LookupTables) && !rows.is_empty() {
            return Err(invalid("rows are only allowed for lookup tables"));
        }
        let mut tx = self.pool.begin().await?;
        let org = lock_project(&mut tx, project).await?;
        let row = sqlx::query("INSERT INTO definitions (id, project_id, kind, name, definition, version, updated_at) VALUES ($1, $2, $3, $4, $5, 1, GREATEST(clock_timestamp(), COALESCE((SELECT max(updated_at) + interval '1 microsecond' FROM definitions WHERE project_id = $2), clock_timestamp()))) ON CONFLICT (project_id, kind, name) DO UPDATE SET definition = EXCLUDED.definition, version = definitions.version + 1, updated_at = EXCLUDED.updated_at, deleted = false RETURNING *")
            .bind(Uuid::new_v4()).bind(project).bind(kind.as_str()).bind(name).bind(&definition).fetch_one(&mut *tx).await?;
        let id: Uuid = row.get("id");
        let version: i64 = row.get("version");
        sqlx::query("UPDATE definition_lookup_rows SET deleted = true, version = $2 WHERE definition_id = $1")
            .bind(id).bind(version).execute(&mut *tx).await?;
        for (key, value) in &rows {
            sqlx::query("INSERT INTO definition_lookup_rows (definition_id, key, value, version) VALUES ($1, $2, $3, $4) ON CONFLICT (definition_id, key) DO UPDATE SET value = EXCLUDED.value, version = EXCLUDED.version, deleted = false")
                .bind(id).bind(key).bind(value).bind(version).execute(&mut *tx).await?;
        }
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::DefinitionStored { kind, version },
            },
        )
        .await?;
        crate::data_marks::advance_mark(&mut tx, project, crate::DataMark::Definitions).await?;
        tx.commit().await?;
        Ok(Definition {
            id,
            project_id: project,
            kind,
            name: name.into(),
            definition,
            rows,
            version,
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn delete_definition(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        name: &str,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let org = lock_project(&mut tx, project).await?;
        let row = sqlx::query("UPDATE definitions SET deleted = true, definition = '{}'::jsonb, version = version + 1, updated_at = GREATEST(clock_timestamp(), (SELECT max(updated_at) + interval '1 microsecond' FROM definitions WHERE project_id = $1)) WHERE project_id = $1 AND kind = $2 AND name = $3 AND NOT deleted RETURNING id, version")
            .bind(project).bind(kind.as_str()).bind(name).fetch_optional(&mut *tx).await?.ok_or(Error::NotFound("definition"))?;
        let id: Uuid = row.get("id");
        let version: i64 = row.get("version");
        sqlx::query("UPDATE definition_lookup_rows SET deleted = true, version = $2 WHERE definition_id = $1")
            .bind(id).bind(version).execute(&mut *tx).await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::DefinitionDeleted { kind, version },
            },
        )
        .await?;
        crate::data_marks::advance_mark(&mut tx, project, crate::DataMark::Definitions).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn lock_project(tx: &mut Transaction<'_, Postgres>, project: Uuid) -> Result<Uuid> {
    sqlx::query_scalar("SELECT org_id FROM projects WHERE id = $1 FOR UPDATE")
        .bind(project)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NotFound("project"))
}

fn definition_row(row: sqlx::postgres::PgRow, kind: DefinitionKind) -> Result<Definition> {
    let rows: Value = row.get("rows");
    Ok(Definition {
        id: row.get("id"),
        project_id: row.get("project_id"),
        kind,
        name: row.get("name"),
        definition: row.get("definition"),
        rows: rows
            .as_object()
            .expect("jsonb_object_agg returns an object")
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        version: row.get("version"),
        updated_at: row.get("updated_at"),
    })
}
