//! The one INSERT that stores an SDK batch. ClickHouse drops a repeated insert
//! that carries the same deduplication token, so a redelivered batch writes
//! nothing the second time. The token must therefore be identical on every
//! delivery of a batch; see `writer::dedup_token`.

use std::collections::BTreeMap;

use anyhow::{Context as _, Result};
use chrono::{DateTime, TimeDelta, Utc};
use clickhouse::Client;
use serde::Serialize;
use turmeric_protocol::ingested::{IngestedBatch, IngestedEvent};
use uuid::Uuid;

#[derive(clickhouse::Row, Serialize)]
struct EventRow {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    sent_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    properties: String,
    groups: BTreeMap<String, String>,
    person_properties: String,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

/// Writes every event in `batch` as one INSERT. The sessions view is fed by the
/// same insert, and the MV-dedup setting keeps a repeated insert from being
/// counted twice there.
pub async fn insert_batch(
    client: &Client,
    batch: &IngestedBatch,
    dedup_token: &str,
    retention_days: u32,
) -> Result<()> {
    let retention = TimeDelta::try_days(i64::from(retention_days))
        .context("project.retention_days is out of range")?;
    let rows = batch
        .events
        .iter()
        .map(|event| event_row(batch, event, retention))
        .collect::<Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = client
        .insert_unescaped::<EventRow>("turmeric.events")
        .await?
        .with_setting("insert_deduplication_token", dedup_token)
        .with_setting("deduplicate_blocks_in_dependent_materialized_views", "1")
        // Async insert buffers the block and fails the repeat with
        // WaitForAsyncInsert; the token guarantee needs a synchronous insert.
        .with_setting("async_insert", "0");
    for row in &rows {
        insert.write(row).await?;
    }
    insert.end().await?;
    Ok(())
}

fn event_row(
    batch: &IngestedBatch,
    event: &IngestedEvent,
    retention: TimeDelta,
) -> Result<EventRow> {
    let expire_at = event
        .ts
        .checked_add_signed(retention)
        .context("event expire_at is out of range")?;
    Ok(EventRow {
        project_id: batch.project_id.clone(),
        uuid: event.uuid,
        event: event.event.clone(),
        distinct_id: event.distinct_id.clone(),
        session_id: event.session_id.clone(),
        ts: event.ts,
        client_ts: event.client_ts,
        sent_at: batch.sent_at,
        received_at: batch.received_at,
        properties: serde_json::to_string(&event.properties)?,
        groups: event.groups.clone(),
        person_properties: person_properties(event)?,
        release: event.release.clone(),
        trace_id: event.trace_id.clone(),
        span_id: event.span_id.clone(),
        batch_id: batch.batch_id.clone(),
        expire_at,
    })
}

/// The person snapshot for one row.
///
/// The SDK sends identify traits on the `$identify` event and ingest keeps no
/// separate profile, so that event's properties are the person's latest
/// snapshot; reader identity plumbing stays out of it. Every other row keeps
/// the schema default, which is what person filters read as "no snapshot".
fn person_properties(event: &IngestedEvent) -> Result<String> {
    if event.event != "$identify" {
        return Ok("{}".to_owned());
    }
    let mut traits = event.properties.clone();
    traits.remove("$anon_distinct_id");
    traits.remove("$edge_anon_distinct_id");
    Ok(serde_json::to_string(&traits)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn batch() -> IngestedBatch {
        let ts: DateTime<Utc> = "2026-10-20T12:00:00.123Z".parse().expect("timestamp");
        IngestedBatch {
            batch_id: "b-1".into(),
            project_id: "dev".into(),
            received_at: ts,
            sent_at: ts,
            skew_ms: 0,
            attempt: 1,
            token_session_id: "s-1".into(),
            token_user: None,
            events: vec![IngestedEvent {
                uuid: Uuid::nil(),
                event: "$pageview".into(),
                distinct_id: "anon-1".into(),
                session_id: "sdk-1".into(),
                client_ts: ts,
                ts,
                properties: json!({"$current_url": "https://app.test/home"})
                    .as_object()
                    .expect("object")
                    .clone(),
                groups: BTreeMap::from([("company".into(), "acme".into())]),
                release: "1.2.3".into(),
                trace_id: String::new(),
                span_id: String::new(),
            }],
        }
    }

    #[test]
    fn expire_at_is_the_event_ts_plus_the_retention_window() {
        let batch = batch();
        let retention = TimeDelta::days(365);
        let row = event_row(&batch, &batch.events[0], retention).expect("maps");
        assert_eq!(row.expire_at, batch.events[0].ts + retention);
    }

    #[test]
    fn properties_are_stored_as_the_json_object() {
        let batch = batch();
        let row = event_row(&batch, &batch.events[0], TimeDelta::days(1)).expect("maps");
        let stored: serde_json::Value = serde_json::from_str(&row.properties).expect("json");
        assert_eq!(stored, json!({"$current_url": "https://app.test/home"}));
    }

    #[test]
    fn identify_traits_become_person_properties_without_identity_plumbing() {
        let mut batch = batch();
        {
            let event = &mut batch.events[0];
            event.event = "$identify".into();
            event
                .properties
                .insert("$anon_distinct_id".into(), json!("anon-0"));
            event.properties.insert("plan".into(), json!("internal"));
        }
        let row = event_row(&batch, &batch.events[0], TimeDelta::days(1)).expect("maps");
        let stored: serde_json::Value = serde_json::from_str(&row.person_properties).expect("json");
        assert_eq!(stored, json!({"plan": "internal"}));
    }

    #[test]
    fn other_events_keep_the_empty_person_snapshot() {
        let batch = batch();
        let row = event_row(&batch, &batch.events[0], TimeDelta::days(1)).expect("maps");
        assert_eq!(row.person_properties, "{}");
    }

    #[test]
    fn batch_fields_are_copied_onto_each_row() {
        let batch = batch();
        let row = event_row(&batch, &batch.events[0], TimeDelta::days(1)).expect("maps");
        assert_eq!(row.project_id, "dev");
        assert_eq!(row.batch_id, "b-1");
        assert_eq!(row.sent_at, batch.sent_at);
        assert_eq!(row.received_at, batch.received_at);
        assert_eq!(row.groups["company"], "acme");
    }
}
