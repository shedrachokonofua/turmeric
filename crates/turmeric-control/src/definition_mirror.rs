//! Bounded, commit-ordered snapshots for the ClickHouse definition mirror.
use crate::*;
use chrono::{DateTime, Utc};
use serde_json::Value;

/// One parent and all retained lookup keys, from the same SQL snapshot.
pub struct MirrorDefinition {
    pub id: Uuid,
    pub ch_project_id: String,
    pub kind: String,
    pub name: String,
    pub definition: Value,
    pub version: i64,
    pub updated_at: DateTime<Utc>,
    pub deleted: bool,
    pub rows: Value,
}

impl Control {
    /// Reads a page while holding the mutation lock. A writer cannot commit a
    /// timestamp behind this page after it has been observed by the poller.
    pub async fn definition_mirror_page(
        &self,
        project: Uuid,
        after: (DateTime<Utc>, Uuid),
        limit: i64,
    ) -> Result<Vec<MirrorDefinition>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM projects WHERE id = $1 FOR UPDATE")
            .bind(project)
            .execute(&mut *tx)
            .await?;
        let rows = sqlx::query("SELECT d.*, p.ch_project_id, COALESCE((SELECT jsonb_agg(jsonb_build_object('key', r.key, 'value', r.value, 'version', r.version, 'deleted', r.deleted)) FROM definition_lookup_rows r WHERE r.definition_id = d.id), '[]'::jsonb) AS rows FROM definitions d JOIN projects p ON p.id = d.project_id WHERE d.project_id = $1 AND (d.updated_at, d.id) > ($2, $3) ORDER BY d.updated_at, d.id LIMIT $4")
            .bind(project).bind(after.0).bind(after.1).bind(limit)
            .fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(rows
            .into_iter()
            .map(|r| MirrorDefinition {
                id: r.get("id"),
                ch_project_id: r.get("ch_project_id"),
                kind: r.get("kind"),
                name: r.get("name"),
                definition: r.get("definition"),
                version: r.get("version"),
                updated_at: r.get("updated_at"),
                deleted: r.get("deleted"),
                rows: r.get("rows"),
            })
            .collect())
    }
}
