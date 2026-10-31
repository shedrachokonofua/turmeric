//! Eventually consistent definition mirrors. Cursors advance only after all
//! parent and lookup inserts succeed; restarting replays retained PG state.
use std::{collections::HashMap, future::Future, time::Duration};

use anyhow::Result;
use chrono::{DateTime, Utc};
use clickhouse::Client;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use turmeric_control::{Control, MirrorDefinition};
use uuid::Uuid;

/// Maximum delay between polls. No telemetry retention applies to definitions.
pub const POLL_INTERVAL: Duration = Duration::from_secs(60);
const PAGE_SIZE: i64 = 128;

/// Worker-local watermarks; a fresh worker safely rebuilds every mirror.
#[derive(Default)]
pub struct Mirror {
    watermarks: HashMap<Uuid, DateTime<Utc>>,
}

impl Mirror {
    /// Polls all projects, using bounded pages and inclusive timestamp replay.
    pub async fn poll(&mut self, control: &Control, client: &Client) -> Result<()> {
        for project in control.all_projects().await? {
            let mut cursor = (
                self.watermarks
                    .get(&project.id)
                    .copied()
                    .unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
                Uuid::nil(),
            );
            loop {
                let page = control
                    .definition_mirror_page(project.id, cursor, PAGE_SIZE)
                    .await?;
                if page.is_empty() {
                    break;
                }
                for row in page {
                    insert(client, &row).await?;
                    cursor = (row.updated_at, row.id);
                    self.watermarks.insert(project.id, row.updated_at);
                }
            }
        }
        Ok(())
    }
}

/// Runs alongside the telemetry consumers; failures retain the cursor and retry.
pub async fn run(control: Control, client: Client, shutdown: impl Future<Output = ()>) {
    let mut mirror = Mirror::default();
    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = interval.tick() => {
                if mirror.poll(&control, &client).await.is_err() {
                    // Do not log database errors: they can contain definition values.
                    tracing::warn!(event = "definitions.sync_failed", "definition mirror poll failed; retrying next interval");
                }
            }
        }
    }
}

async fn insert(client: &Client, row: &MirrorDefinition) -> Result<()> {
    let (table, key) = match row.kind.as_str() {
        "virtual-events" => ("virtual_events", "name"),
        "property-rules" => ("property_rules", "name"),
        "lookup-tables" => ("lookup_tables", "name"),
        "endpoint-patterns" => ("endpoint_patterns", "pattern"),
        _ => anyhow::bail!("unknown definition kind"),
    };
    let mut value = json!({
        "project_id": row.ch_project_id, (key): row.name,
        "version": row.version, "deleted": u8::from(row.deleted),
        "updated_at": row.updated_at.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
    });
    if matches!(table, "virtual_events" | "property_rules" | "lookup_tables") {
        value["definition"] = json!(row.definition.to_string());
    }
    insert_rows(
        client,
        &format!("INSERT INTO turmeric.{table} FORMAT JSONEachRow"),
        &value,
    )
    .await?;
    if table == "lookup_tables" {
        for entry in row.rows.as_array().expect("snapshot rows are an array") {
            let value = json!({
                "project_id": row.ch_project_id, "name": row.name,
                "key": entry["key"], "value": entry["value"].to_string(),
                "version": entry["version"], "deleted": u8::from(entry["deleted"].as_bool().expect("deleted is boolean")),
            });
            insert_rows(
                client,
                "INSERT INTO turmeric.lookup_rows FORMAT JSONEachRow",
                &value,
            )
            .await?;
        }
    }
    Ok(())
}

/// Sends the JSON body separately from the statement, so definition values are
/// data for the server and never client-side `?`-placeholders.
async fn insert_rows(client: &Client, sql: &str, value: &serde_json::Value) -> Result<()> {
    let mut insert = client.insert_formatted_with(sql).buffered();
    insert.write_all(value.to_string().as_bytes()).await?;
    insert.end().await?;
    Ok(())
}
