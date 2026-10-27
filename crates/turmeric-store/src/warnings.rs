use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use turmeric_protocol::warnings::IngestionWarning;

#[derive(clickhouse::Row, Serialize)]
struct Row<'a> {
    project_id: &'a str,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: DateTime<Utc>,
    channel: &'static str,
    reason: &'static str,
    #[serde(with = "clickhouse::serde::uuid")]
    batch_id: uuid::Uuid,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

pub async fn insert(
    client: &clickhouse::Client,
    warning: &IngestionWarning,
    token: &str,
    days: u32,
) -> Result<()> {
    let row = Row {
        project_id: &warning.project_id,
        ts: warning.ts,
        channel: warning.channel.as_str(),
        reason: warning.reason.as_str(),
        batch_id: warning.batch_id,
        expire_at: warning
            .ts
            .checked_add_signed(TimeDelta::days(i64::from(days)))
            .context("warning expiry overflow")?,
    };
    let mut insert = client
        .insert_unescaped::<Row<'_>>("turmeric.ingestion_warnings")
        .await?
        .with_setting("insert_deduplication_token", token)
        .with_setting("async_insert", "0");
    insert.write(&row).await?;
    insert.end().await?;
    Ok(())
}
