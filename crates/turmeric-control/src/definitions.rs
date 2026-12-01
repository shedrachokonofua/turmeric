//! Authoritative definitions. Project locks serialize mutations and polling watermarks.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;

use serde::{Deserialize, Serialize};

use crate::iac::{check_absent, check_etag, check_owner, etag_tag, validate_owner};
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

#[derive(Debug, Clone, Serialize)]
pub struct Definition {
    pub id: Uuid,
    pub project_id: Uuid,
    pub kind: DefinitionKind,
    /// Endpoint patterns use the pattern itself as their name/key.
    pub name: String,
    pub definition: Value,
    pub rows: BTreeMap<String, Value>,
    /// The strong ETag source: bumped by every change, including tombstoning.
    pub version: i64,
    pub updated_at: DateTime<Utc>,
    pub managed_by: Option<String>,
}

/// The document a PUT replaces: the definition, its lookup rows and the owner
/// claim. An absent `managed_by` keeps the owner, `null` releases it.
#[derive(Debug)]
pub struct DefinitionPut {
    pub definition: Value,
    pub rows: BTreeMap<String, Value>,
    pub managed_by: OwnerUpdate,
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

    /// The definition a reference names within one kind: the UUID when one
    /// matches, else the name. Tombstones are absent, as for `read_definition`.
    pub async fn definition_by_reference(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        reference: &Reference,
    ) -> Result<Definition> {
        let row = sqlx::query("SELECT d.*, COALESCE((SELECT jsonb_object_agg(r.key, r.value) FROM definition_lookup_rows r WHERE r.definition_id = d.id AND NOT r.deleted), '{}'::jsonb) AS rows FROM definitions d WHERE project_id = $1 AND kind = $2 AND NOT deleted AND (id = $3 OR name = $4) ORDER BY (id = $3) DESC LIMIT 1")
            .bind(project)
            .bind(kind.as_str())
            .bind(reference.id)
            .bind(&reference.natural)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(Error::NotFound("definition"))?;
        definition_row(row, kind)
    }

    /// PUT replaces the document and lookup rows. Deletion retains tombstones.
    /// A PUT that restates the stored document writes nothing. A tombstoned name
    /// is absent: it is recreated at the next version, and it keeps its owner. The
    /// reference resolves like a read: the UUID first, else the name.
    pub async fn put_definition(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        reference: &Reference,
        put: DefinitionPut,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Written<Definition>> {
        let DefinitionPut {
            definition,
            rows,
            managed_by,
        } = put;
        if reference.natural.trim().is_empty() || !definition.is_object() {
            return Err(invalid(
                "name must not be empty and definition must be a JSON object",
            ));
        }
        if !matches!(kind, DefinitionKind::LookupTables) && !rows.is_empty() {
            return Err(invalid("rows are only allowed for lookup tables"));
        }
        if let Some(Some(owner)) = &managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let org = lock_project(&mut tx, project).await?;
        let stored = lock_definition(&mut tx, project, kind, reference).await?;
        let live = stored.as_ref().filter(|stored| !stored.deleted_flag);
        let stored_owner = stored
            .as_ref()
            .and_then(|stored| stored.definition.managed_by.clone());
        check_owner(stored_owner.as_deref(), &managed_by, pre.marker.as_deref())?;
        let owner = match &managed_by {
            None => stored_owner,
            Some(owner) => owner.clone(),
        };
        let Some(current) = live else {
            check_absent(pre)?;
            // A tombstoned name is recreated in place, keeping its id and its version
            // sequence. This also restores legacy UUID-shaped names that `create_key`
            // would refuse as a creation key.
            let (id, name) = match &stored {
                Some(tombstone) => (tombstone.definition.id, tombstone.definition.name.clone()),
                None => create_key(reference, None, "definition.name")?,
            };
            check_endpoint_patterns(&mut tx, project, kind, &name).await?;
            let written = write_definition(
                &mut tx,
                WriteDefinition {
                    org,
                    project,
                    kind,
                    id,
                    name: &name,
                    definition: &definition,
                    rows: &rows,
                    owner: owner.as_deref(),
                    actor,
                },
            )
            .await?;
            tx.commit().await?;
            return Ok(Written::Created(written));
        };
        check_etag(
            &etag_tag(current.definition.id, current.definition.version),
            current.definition.version,
            pre,
            true,
        )?;
        let stored_rows = current.definition.rows.clone();
        if current.definition.definition == definition
            && stored_rows == rows
            && current.definition.managed_by == owner
        {
            return Ok(Written::Unchanged(current.definition.clone()));
        }
        check_endpoint_patterns(&mut tx, project, kind, &current.definition.name).await?;
        if current.definition.definition == definition
            && stored_rows == rows
            && current.definition.managed_by != owner
        {
            // An ownership-only change moves no lookup value, and it does not move
            // `updated_at`: the mirror keys on that timestamp, and replaying 13,000 rows
            // for an owner tag would delay every later change in the project.
            let version: i64 = sqlx::query_scalar(
                "UPDATE definitions SET managed_by = $2, version = version + 1
                 WHERE id = $1 RETURNING version",
            )
            .bind(current.definition.id)
            .bind(owner.as_deref())
            .fetch_one(&mut *tx)
            .await?;
            let next = Definition {
                version,
                managed_by: owner,
                ..current.definition.clone()
            };
            emit(
                &mut tx,
                AuditEvent {
                    org,
                    project: Some(project),
                    actor: actor.clone(),
                    resource_id: next.id,
                    details: AuditDetails::DefinitionStored {
                        kind,
                        version: next.version,
                    },
                },
            )
            .await?;
            tx.commit().await?;
            return Ok(Written::Updated(next));
        }
        let written = write_definition(
            &mut tx,
            WriteDefinition {
                org,
                project,
                kind,
                id: current.definition.id,
                name: &current.definition.name,
                definition: &definition,
                rows: &rows,
                owner: owner.as_deref(),
                actor,
            },
        )
        .await?;

        tx.commit().await?;
        Ok(Written::Updated(written))
    }

    /// Tombstones a definition. The stored owner must be presented, and `If-Match`
    /// is required.
    pub async fn delete_definition(
        &self,
        project: Uuid,
        kind: DefinitionKind,
        reference: &Reference,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let org = lock_project(&mut tx, project).await?;
        let stored = lock_definition(&mut tx, project, kind, reference)
            .await?
            .filter(|stored| !stored.deleted_flag)
            .ok_or(Error::NotFound("definition"))?;
        check_owner(
            stored.definition.managed_by.as_deref(),
            &None,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(stored.definition.id, stored.definition.version),
            stored.definition.version,
            pre,
            true,
        )?;
        let row = sqlx::query("UPDATE definitions SET deleted = true, definition = '{}'::jsonb, version = version + 1, updated_at = GREATEST(clock_timestamp(), (SELECT max(updated_at) + interval '1 microsecond' FROM definitions WHERE project_id = $1)) WHERE project_id = $1 AND kind = $2 AND name = $3 AND NOT deleted RETURNING id, version")
            .bind(project).bind(kind.as_str()).bind(&stored.definition.name).fetch_optional(&mut *tx).await?.ok_or(Error::NotFound("definition"))?;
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

/// Caps a project's endpoint patterns: at most `MAX_ENDPOINT_PATTERNS` live
/// names, at most `MAX_ENDPOINT_PATTERN_HISTORY` distinct names live or
/// deleted, and `MAX_ENDPOINT_PATTERN_BYTES` bytes per name. Every other kind
/// is uncapped.
async fn check_endpoint_patterns(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    kind: DefinitionKind,
    name: &str,
) -> Result<()> {
    if !matches!(kind, DefinitionKind::EndpointPatterns) {
        return Ok(());
    }
    let others: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2 AND name <> $3 AND NOT deleted",
    )
    .bind(project)
    .bind(kind.as_str())
    .bind(name)
    .fetch_one(&mut **tx)
    .await?;
    if others >= MAX_ENDPOINT_PATTERNS as i64 {
        return Err(invalid(format!(
            "a project keeps at most {MAX_ENDPOINT_PATTERNS} endpoint patterns"
        )));
    }
    // Tombstones stay in the mirror so a deleted name resolves as deleted. They
    // are one row per distinct name and every Paths submission scans the
    // project's FINAL mirror, so the history of names is capped too. The cap
    // applies to a name the project does not already hold: a project that stored
    // more names before the cap can still update or resurrect each of them, and
    // reusing a name updates its row instead of adding one.
    let known: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2 AND name = $3",
    )
    .bind(project)
    .bind(kind.as_str())
    .bind(name)
    .fetch_one(&mut **tx)
    .await?;
    if known == 0 {
        let history: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM definitions WHERE project_id = $1 AND kind = $2",
        )
        .bind(project)
        .bind(kind.as_str())
        .fetch_one(&mut **tx)
        .await?;
        if history >= MAX_ENDPOINT_PATTERN_HISTORY as i64 {
            return Err(invalid(format!(
                "a project keeps at most {MAX_ENDPOINT_PATTERN_HISTORY} endpoint pattern names, live or deleted"
            )));
        }
    }
    // The name becomes a ClickHouse RE2 `match` in every later Paths query of
    // the project, compiled on the API worker before the job is queued, so an
    // uncapped name stalls that worker and the shared ClickHouse process.
    // Replacing a stored name is checked too.
    if name.len() > MAX_ENDPOINT_PATTERN_BYTES {
        return Err(invalid(format!(
            "an endpoint pattern is at most {MAX_ENDPOINT_PATTERN_BYTES} bytes"
        )));
    }
    Ok(())
}

/// A definition row as stored, tombstones included. `deleted_flag` is the row's
/// tombstone bit; `definition` carries the public shape.
struct StoredDefinition {
    definition: Definition,
    deleted_flag: bool,
}

struct WriteDefinition<'a> {
    org: Uuid,
    project: Uuid,
    kind: DefinitionKind,
    id: Uuid,
    name: &'a str,
    definition: &'a Value,
    rows: &'a BTreeMap<String, Value>,
    owner: Option<&'a str>,
    actor: &'a Actor,
}

/// Upserts the document and its lookup rows, bumps the version and records the
/// audit row. The project row lock is held by the caller.
async fn write_definition(
    tx: &mut Transaction<'_, Postgres>,
    write: WriteDefinition<'_>,
) -> Result<Definition> {
    let row = sqlx::query("INSERT INTO definitions (id, project_id, kind, name, definition, version, updated_at, managed_by) VALUES ($1, $2, $3, $4, $5, 1, GREATEST(clock_timestamp(), COALESCE((SELECT max(updated_at) + interval '1 microsecond' FROM definitions WHERE project_id = $2), clock_timestamp())), $6) ON CONFLICT (project_id, kind, name) DO UPDATE SET definition = EXCLUDED.definition, version = definitions.version + 1, updated_at = EXCLUDED.updated_at, deleted = false, managed_by = EXCLUDED.managed_by RETURNING *")
        .bind(write.id).bind(write.project).bind(write.kind.as_str()).bind(write.name).bind(write.definition).bind(write.owner).fetch_one(&mut **tx).await?;
    let id: Uuid = row.get("id");
    let version: i64 = row.get("version");
    sqlx::query(
        "UPDATE definition_lookup_rows SET deleted = true, version = $2 WHERE definition_id = $1",
    )
    .bind(id)
    .bind(version)
    .execute(&mut **tx)
    .await?;
    for (key, value) in write.rows {
        sqlx::query("INSERT INTO definition_lookup_rows (definition_id, key, value, version) VALUES ($1, $2, $3, $4) ON CONFLICT (definition_id, key) DO UPDATE SET value = EXCLUDED.value, version = EXCLUDED.version, deleted = false")
            .bind(id).bind(key).bind(value).bind(version).execute(&mut **tx).await?;
    }
    emit(
        tx,
        AuditEvent {
            org: write.org,
            project: Some(write.project),
            actor: write.actor.clone(),
            resource_id: id,
            details: AuditDetails::DefinitionStored {
                kind: write.kind,
                version,
            },
        },
    )
    .await?;
    Ok(Definition {
        id,
        project_id: write.project,
        kind: write.kind,
        name: write.name.into(),
        definition: write.definition.clone(),
        rows: write.rows.clone(),
        version,
        updated_at: row.get("updated_at"),
        managed_by: write.owner.map(str::to_owned),
    })
}

/// The definition row a reference names, locked, tombstone included. The live rows'
/// lookup rows are read too, so an unchanged PUT can be recognized.
async fn lock_definition(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    kind: DefinitionKind,
    reference: &Reference,
) -> Result<Option<StoredDefinition>> {
    let row = sqlx::query("SELECT d.*, COALESCE((SELECT jsonb_object_agg(r.key, r.value) FROM definition_lookup_rows r WHERE r.definition_id = d.id AND NOT r.deleted), '{}'::jsonb) AS rows FROM definitions d WHERE project_id = $1 AND kind = $2 AND (id = $3 OR name = $4) ORDER BY (id = $3) DESC NULLS LAST LIMIT 1 FOR UPDATE")
        .bind(project).bind(kind.as_str()).bind(reference.id).bind(&reference.natural).fetch_optional(&mut **tx).await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let deleted_flag: bool = row.get("deleted");
    Ok(Some(StoredDefinition {
        definition: definition_row(row, kind)?,
        deleted_flag,
    }))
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
        managed_by: row.get("managed_by"),
    })
}
