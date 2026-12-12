//! ClickHouse reads for quota evidence and operational usage reporting.
//!
//! The shared day range, counters and quota document live in
//! [`turmeric_protocol::usage`]. Always sum counters and merge session states;
//! neither SummingMergeTree nor AggregatingMergeTree requires OPTIMIZE to read.

use std::collections::HashMap;

use anyhow::{Result, ensure};
use chrono::NaiveDate;
use clickhouse::Client;
use turmeric_protocol::usage::{Contribution, DayRange, Evidence, Usage, VisibleContribution};

/// Project-scoped totals for quota evaluation or operational reporting.
/// Channel counters come from `usage_daily`; exact session counts come from
/// `usage_session_daily`, which merges the `sessions` aggregate. Sessions
/// belong to the UTC day of their earliest observed timestamp across all
/// channels. Late records may move that day; merge before date filtering.
pub async fn read(client: &Client, project: &str, range: DayRange) -> Result<Usage> {
    ensure!(range.start < range.end, "usage range must be nonempty");
    let start = range.start.to_string();
    let end = range.end.to_string();
    Ok(client
        .query(
            "SELECT sum(events) AS events, sum(network_records) AS network_records, \
         sum(network_body_bytes) AS network_body_bytes, sum(errors) AS errors, \
         sum(console_records) AS console_records, sum(vitals) AS vitals, \
         sum(replay_bytes_stored) AS replay_bytes_stored, sum(sessions) AS sessions FROM (\
         SELECT events, network_records, network_body_bytes, errors, console_records, \
         vitals, replay_bytes_stored, toUInt64(0) AS sessions FROM turmeric.usage_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?) \
         UNION ALL SELECT toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), \
         toUInt64(0), toUInt64(0), toUInt64(0), sessions FROM turmeric.usage_session_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?))",
        )
        .bind(project)
        .bind(&start)
        .bind(&end)
        .bind(project)
        .bind(&start)
        .bind(&end)
        .fetch_one::<Usage>()
        .await?)
}

/// One UTC day's channel counters plus its exact session count.
///
/// Days with no channel rows and no sessions are omitted. `sessions` comes
/// from `usage_session_daily`, never from the physical `usage_daily.sessions`
/// column, which stays zero.
#[derive(Debug, Clone, PartialEq, Eq, clickhouse::Row, serde::Deserialize, serde::Serialize)]
pub struct DailyUsage {
    pub day: NaiveDate,
    pub events: u64,
    pub network_records: u64,
    pub network_body_bytes: u64,
    pub errors: u64,
    pub console_records: u64,
    pub vitals: u64,
    pub replay_bytes_stored: u64,
    pub sessions: u64,
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct DailyUsageRow {
    #[serde(rename = "day_text")]
    day: String,
    events: u64,
    network_records: u64,
    network_body_bytes: u64,
    errors: u64,
    console_records: u64,
    vitals: u64,
    replay_bytes_stored: u64,
    sessions: u64,
}

/// Per-day rows for operational reporting over the same half-open UTC range
/// as [`read`]. Channel counters are summed from `usage_daily`; sessions are
/// the merged earliest-day counts from `usage_session_daily`. A late event can
/// move a session off a day that still has channel counters. No OPTIMIZE is
/// required: both sources are summed or merged at read time.
pub async fn read_daily(
    client: &Client,
    project: &str,
    range: DayRange,
) -> Result<Vec<DailyUsage>> {
    ensure!(range.start < range.end, "usage range must be nonempty");
    let start = range.start.to_string();
    let end = range.end.to_string();
    let rows = client
        .query(
            "SELECT toString(day) AS day_text, sum(events) AS events, \
         sum(network_records) AS network_records, \
         sum(network_body_bytes) AS network_body_bytes, sum(errors) AS errors, \
         sum(console_records) AS console_records, sum(vitals) AS vitals, \
         sum(replay_bytes_stored) AS replay_bytes_stored, sum(sessions) AS sessions \
         FROM (\
         SELECT day, events, network_records, network_body_bytes, errors, \
         console_records, vitals, replay_bytes_stored, toUInt64(0) AS sessions \
         FROM turmeric.usage_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?) \
         UNION ALL \
         SELECT day, toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), \
         toUInt64(0), toUInt64(0), toUInt64(0), sessions \
         FROM turmeric.usage_session_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?)) \
         GROUP BY day ORDER BY day",
        )
        .bind(project)
        .bind(&start)
        .bind(&end)
        .bind(project)
        .bind(&start)
        .bind(&end)
        .fetch_all::<DailyUsageRow>()
        .await?;
    rows.into_iter()
        .map(|row| {
            Ok(DailyUsage {
                day: row.day.parse()?,
                events: row.events,
                network_records: row.network_records,
                network_body_bytes: row.network_body_bytes,
                errors: row.errors,
                console_records: row.console_records,
                vitals: row.vitals,
                replay_bytes_stored: row.replay_bytes_stored,
                sessions: row.sessions,
            })
        })
        .collect()
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct EvidenceRow {
    #[serde(rename = "day_text")]
    day: String,
    #[serde(rename = "identity")]
    contribution: String,
    events: u64,
    network_records: u64,
    network_body_bytes: u64,
    errors: u64,
    console_records: u64,
    vitals: u64,
    replay_bytes_stored: u64,
}

/// Read durable quota counters and exactly their included local contributions.
/// A single table scan supplies both; never join source rows or read evidence
/// after totals. Missing identities (including historical anonymous rows) prove
/// nothing. Callers freeze their candidate ledger before starting this read.
pub async fn read_evidence(
    client: &Client,
    project: &str,
    range: DayRange,
    candidates: &[Contribution],
) -> Result<Evidence> {
    ensure!(range.start < range.end, "usage range must be nonempty");
    // Binding the candidate list in SQL used to exceed max_query_size as the
    // ledger grew. Stream groups in the table's sort key instead. With no
    // candidates we only need a single total per day.
    let keys: HashMap<_, _> = candidates.iter().map(|c| (c.key(), c)).collect();
    let mut rows = client
        .query(
            "SELECT toString(day) AS day_text, if(?, contribution, '') AS identity, \
         sum(events) AS events, sum(network_records) AS network_records, \
         sum(network_body_bytes) AS network_body_bytes, sum(errors) AS errors, \
         sum(console_records) AS console_records, sum(vitals) AS vitals, \
         sum(replay_bytes_stored) AS replay_bytes_stored FROM turmeric.usage_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?) \
         GROUP BY day, identity",
        )
        .bind(u8::from(!keys.is_empty()))
        .bind(project)
        .bind(range.start.to_string())
        .bind(range.end.to_string())
        .fetch::<EvidenceRow>()?;
    let mut evidence = Evidence {
        usage: Usage::default(),
        visible: Vec::new(),
    };
    while let Some(row) = rows.next().await? {
        let usage = Usage {
            events: row.events,
            network_records: row.network_records,
            network_body_bytes: row.network_body_bytes,
            errors: row.errors,
            console_records: row.console_records,
            vitals: row.vitals,
            replay_bytes_stored: row.replay_bytes_stored,
            sessions: 0,
        };
        evidence.usage.checked_add(&usage)?;
        if let Some(&candidate) = keys.get(&row.contribution) {
            evidence.visible.push(VisibleContribution {
                contribution: candidate.clone(),
                day: row.day.parse()?,
                usage,
            });
        }
    }
    Ok(evidence)
}
