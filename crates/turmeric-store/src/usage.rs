//! UTC calendar-day accounting. Always sum counters and merge session states;
//! neither SummingMergeTree nor AggregatingMergeTree requires OPTIMIZE to read.
use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate, Utc};
use clickhouse::Client;

/// Half-open UTC calendar-day range. Trailing N days includes today's partial day.
#[derive(Debug, Clone, Copy)]
pub struct DayRange {
    pub start: NaiveDate,
    pub end: NaiveDate,
}

impl DayRange {
    pub fn trailing(now: DateTime<Utc>, days: u64) -> Result<Self> {
        ensure!(days > 0, "trailing days must be positive");
        let end = now.date_naive().checked_add_days(Days::new(1))
            .ok_or_else(|| anyhow::anyhow!("day range overflow"))?;
        let start = end.checked_sub_days(Days::new(days))
            .ok_or_else(|| anyhow::anyhow!("day range overflow"))?;
        Ok(Self { start, end })
    }
}

/// Logical records (including coalesced error/console occurrences), not rows on disk.
#[derive(Debug, Default, PartialEq, Eq, clickhouse::Row, serde::Deserialize)]
pub struct Usage {
    pub events: u64,
    pub network_records: u64,
    pub network_body_bytes: u64,
    pub errors: u64,
    pub console_records: u64,
    pub vitals: u64,
    pub replay_bytes_stored: u64,
    pub sessions: u64,
}

/// Project-scoped totals for quota evaluation or operational reporting.
/// Sessions belong to the UTC day of their earliest observed timestamp across
/// all channels. Late records may move that day; merge before date filtering.
pub async fn read(client: &Client, project: &str, range: DayRange) -> Result<Usage> {
    ensure!(range.start < range.end, "usage range must be nonempty");
    let start = range.start.to_string();
    let end = range.end.to_string();
    Ok(client.query(
        "SELECT sum(events) AS events, sum(network_records) AS network_records, \
         sum(network_body_bytes) AS network_body_bytes, sum(errors) AS errors, \
         sum(console_records) AS console_records, sum(vitals) AS vitals, \
         sum(replay_bytes_stored) AS replay_bytes_stored, sum(sessions) AS sessions FROM (\
         SELECT events, network_records, network_body_bytes, errors, console_records, \
         vitals, replay_bytes_stored, toUInt64(0) AS sessions FROM turmeric.usage_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?) \
         UNION ALL SELECT toUInt64(0), toUInt64(0), toUInt64(0), toUInt64(0), \
         toUInt64(0), toUInt64(0), toUInt64(0), sessions FROM turmeric.usage_session_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?))")
        .bind(project).bind(&start).bind(&end)
        .bind(project).bind(&start).bind(&end)
        .fetch_one::<Usage>().await?)
}
