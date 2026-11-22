//! Authoritative definitions. Project locks serialize mutations and polling watermarks.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;

use serde::{Deserialize, Serialize};

use turmeric_protocol::{
    MAX_ENDPOINT_PATTERN_BYTES, MAX_ENDPOINT_PATTERN_HISTORY, MAX_ENDPOINT_PATTERNS,
};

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
        if matches!(kind, DefinitionKind::EndpointPatterns) {
            let others: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2 AND name <> $3 AND NOT deleted",
            )
            .bind(project)
            .bind(kind.as_str())
            .bind(name)
            .fetch_one(&mut *tx)
            .await?;
            if others >= MAX_ENDPOINT_PATTERNS as i64 {
                return Err(invalid(format!(
                    "a project keeps at most {MAX_ENDPOINT_PATTERNS} endpoint patterns"
                )));
            }
            // Tombstones stay in the mirror so a deleted name resolves as
            // deleted. They are one row per distinct name and every Paths
            // submission scans the project's FINAL mirror, so the history of
            // names is capped too. The cap applies to a name the project does
            // not already hold: a project that stored more names before the
            // cap can still update or resurrect each of them, and reusing a
            // name updates its row instead of adding one.
            let known: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2 AND name = $3",
            )
            .bind(project)
            .bind(kind.as_str())
            .bind(name)
            .fetch_one(&mut *tx)
            .await?;
            if known == 0 {
                let history: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2",
                )
                .bind(project)
                .bind(kind.as_str())
                .fetch_one(&mut *tx)
                .await?;
                if history >= MAX_ENDPOINT_PATTERN_HISTORY as i64 {
                    return Err(invalid(format!(
                        "a project keeps at most {MAX_ENDPOINT_PATTERN_HISTORY} endpoint pattern names, live or deleted"
                    )));
                }
            }
            // The name becomes a ClickHouse RE2 `match` in every later Paths
            // query of the project, compiled on the API worker before the job
            // is queued, so an uncapped name stalls that worker and the shared
            // ClickHouse process. Replacing a stored name is checked too.
            if name.len() > MAX_ENDPOINT_PATTERN_BYTES {
                return Err(invalid(format!(
                    "an endpoint pattern is at most {MAX_ENDPOINT_PATTERN_BYTES} bytes"
                )));
            }
        }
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
