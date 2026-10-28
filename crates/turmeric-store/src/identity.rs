//! Read-time identity. Writes require a cross-process project lock, not dictionary
//! reads: dictionaries are eventually refreshed and cannot enforce merge guards.
use anyhow::{Context as _, Result};
use chrono::{TimeDelta, Utc};
use clickhouse::Client;
use serde::{Deserialize, Serialize};
use turmeric_protocol::ingested::IngestedBatch;
use turmeric_telemetry::Metrics;

/// Maximum anonymous aliases, excluding the person's self mapping.
pub const MAX_ALIASES: u64 = 100;

/// Compiler inputs are SQL expressions, not literals. Tenant execution must use
/// its project-filtered dictionary; project identifiers are validated here.
pub fn resolution_sql(project: &str, distinct_id_sql: &str) -> Result<String> {
    anyhow::ensure!(
        !project.is_empty()
            && project
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-'),
        "invalid project identifier"
    );
    Ok(format!(
        "dictGetOrDefault('turmeric.person_identity_{project}', 'person_id', tuple({distinct_id_sql}), {distinct_id_sql})"
    ))
}

fn placeholder(id: &str) -> bool {
    let id = id.trim();
    id.is_empty()
        || ["null", "undefined", "0", "guest"]
            .iter()
            .any(|bad| id.eq_ignore_ascii_case(bad))
}

#[derive(clickhouse::Row, Deserialize)]
struct Mapping {
    distinct_id: String,
    person_id: String,
}

#[derive(clickhouse::Row, Serialize)]
struct Row<'a> {
    project_id: &'a str,
    distinct_id: &'a str,
    person_id: &'a str,
    version: u64,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: chrono::DateTime<Utc>,
}

pub(crate) async fn process(
    client: &Client,
    pool: &sqlx::PgPool,
    batch: &IngestedBatch,
    retention_days: u32,
    metrics: &Metrics,
) -> Result<()> {
    for event in &batch.events {
        if event
            .properties
            .get("$process_person_profile")
            .and_then(serde_json::Value::as_bool)
            == Some(false)
        {
            continue;
        }
        if batch.token_user.is_none() && event.event != "$identify" {
            continue;
        }
        let person = event.distinct_id.as_str();
        let edge_anon = batch.token_user.as_ref().and_then(|_| {
            event
                .properties
                .get("$edge_anon_distinct_id")
                .and_then(serde_json::Value::as_str)
        });
        let sdk_anon = (event.event == "$identify")
            .then(|| {
                event
                    .properties
                    .get("$anon_distinct_id")
                    .and_then(serde_json::Value::as_str)
            })
            .flatten();
        // Establish the identified ID even without an alias or when an alias is rejected.
        // SDK and edge aliases can both be present and must be guarded independently.
        for anon in std::iter::once(person)
            .chain(edge_anon)
            .chain(sdk_anon.filter(|id| Some(*id) != edge_anon))
        {
            if placeholder(anon) || placeholder(person) {
                metrics.record_identity_rejected("placeholder");
                continue;
            }
            let mut tx = pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 127))")
                .bind(&batch.project_id)
                .execute(&mut *tx)
                .await?;
            // Fresh FINAL reads under the lock include every prior committed insert,
            // including redelivery after a crash between ClickHouse and Postgres.
            let mappings = client.query("SELECT distinct_id, person_id FROM turmeric.person_distinct_id FINAL WHERE project_id = ? AND expire_at > now() AND (distinct_id IN (?, ?) OR person_id = ?)")
            .bind(&batch.project_id).bind(anon).bind(person).bind(person).fetch_all::<Mapping>().await?;
            let existing = mappings.iter().find(|row| row.distinct_id == anon);
            let target = mappings.iter().find(|row| row.distinct_id == person);
            let reason = if (anon != person
                && existing.is_some_and(|row| row.person_id == row.distinct_id))
                || target.is_some_and(|row| row.person_id != person)
            {
                Some("already_person")
            } else if existing.is_some_and(|row| row.person_id != person) {
                Some("already_aliased")
            } else if anon != person
                && existing.is_none()
                && mappings
                    .iter()
                    .filter(|row| row.person_id == person && row.distinct_id != person)
                    .count() as u64
                    >= MAX_ALIASES
            {
                Some("merge_cap")
            } else {
                None
            };
            if let Some(reason) = reason {
                metrics.record_identity_rejected(reason);
                continue;
            }
            let expire_at = event
                .ts
                .checked_add_signed(TimeDelta::days(i64::from(retention_days)))
                .context("identity expiry out of range")?;
            let version = u64::try_from(Utc::now().timestamp_micros())?;
            let mut insert = client
                .insert_unescaped::<Row<'_>>("turmeric.person_distinct_id")
                .await?;
            for id in std::iter::once(person).chain((anon != person).then_some(anon)) {
                insert
                    .write(&Row {
                        project_id: &batch.project_id,
                        distinct_id: id,
                        person_id: person,
                        version,
                        expire_at,
                    })
                    .await?;
            }
            insert.end().await?;
            tx.commit().await?;
        }
    }
    Ok(())
}
