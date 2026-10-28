//! UTC calendar-day accounting. Always sum counters and merge session states;
//! neither SummingMergeTree nor AggregatingMergeTree requires OPTIMIZE to read.
use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate, Utc};
use clickhouse::Client;
use turmeric_control::ProjectSettings;

/// Half-open UTC calendar-day range. Trailing N days includes today's partial day.
#[derive(Debug, Clone, Copy)]
pub struct DayRange {
    pub start: NaiveDate,
    pub end: NaiveDate,
}

impl DayRange {
    pub fn trailing(now: DateTime<Utc>, days: u64) -> Result<Self> {
        ensure!(days > 0, "trailing days must be positive");
        let end = now
            .date_naive()
            .checked_add_days(Days::new(1))
            .ok_or_else(|| anyhow::anyhow!("day range overflow"))?;
        let start = end
            .checked_sub_days(Days::new(days))
            .ok_or_else(|| anyhow::anyhow!("day range overflow"))?;
        Ok(Self { start, end })
    }

    /// The UTC calendar day containing `now`, the unit of daily quotas.
    pub fn today(now: DateTime<Utc>) -> Result<Self> {
        Self::trailing(now, 1)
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


/// Stable, project-scoped identity of one accepted record, not a batch or attempt.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Contribution {
    Event(uuid::Uuid),
    Network(uuid::Uuid),
    Error(uuid::Uuid),
    Vital(uuid::Uuid),
    /// Chunk object key: owns ciphertext and assets first created for this chunk.
    Replay(String),
}

impl Contribution {
    pub fn key(&self) -> String {
        match self {
            Self::Event(id) => format!("events:{id}"),
            Self::Network(id) => format!("network:{id}"),
            Self::Error(id) => format!("errors:{id}"),
            Self::Vital(id) => format!("vitals:{id}"),
            Self::Replay(key) => format!("replay:{key}"),
        }
    }
}

/// Counters already included for a requested identity on this UTC day.
/// May be smaller than a local reservation; subtract amounts, not identities.
#[derive(Debug)]
pub struct VisibleContribution {
    pub contribution: Contribution,
    pub day: NaiveDate,
    pub usage: Usage,
}

/// One usage_daily snapshot. Sessions are deliberately zero: session states are
/// independently materialized and are not admission quota counters.
#[derive(Debug)]
pub struct Evidence {
    pub usage: Usage,
    pub visible: Vec<VisibleContribution>,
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

impl Usage {
    fn checked_add(&mut self, other: &Self) -> Result<()> {
        macro_rules! add {
            ($($field:ident),*) => {$(
                self.$field = self.$field.checked_add(other.$field)
                    .ok_or_else(|| anyhow::anyhow!("usage overflow: {}", stringify!($field)))?;
            )*};
        }
        add!(
            events,
            network_records,
            network_body_bytes,
            errors,
            console_records,
            vitals,
            replay_bytes_stored,
            sessions
        );
        Ok(())
    }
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
    let keys: Vec<String> = candidates.iter().map(Contribution::key).collect();
    let rows = client.query(
        "SELECT toString(day) AS day_text, if(has(?, contribution), contribution, '') AS identity, \
         sum(events) AS events, sum(network_records) AS network_records, \
         sum(network_body_bytes) AS network_body_bytes, sum(errors) AS errors, \
         sum(console_records) AS console_records, sum(vitals) AS vitals, \
         sum(replay_bytes_stored) AS replay_bytes_stored FROM turmeric.usage_daily \
         WHERE project_id = ? AND day >= toDate(?) AND day < toDate(?) \
         GROUP BY day, identity",
    ).bind(&keys).bind(project).bind(range.start.to_string()).bind(range.end.to_string())
        .fetch_all::<EvidenceRow>().await?;
    let mut evidence = Evidence {
        usage: Usage::default(),
        visible: Vec::new(),
    };
    for row in rows {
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
        if !row.contribution.is_empty() {
            let index = keys
                .iter()
                .position(|key| key == &row.contribution)
                .ok_or_else(|| anyhow::anyhow!("unexpected contribution"))?;
            evidence.visible.push(VisibleContribution {
                contribution: candidates[index].clone(),
                day: row.day.parse()?,
                usage,
            });
        }
    }
    Ok(evidence)
}

/// Per-UTC-day limits from project settings; `None` is unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Quota {
    pub events: Option<u64>,
    pub replay_bytes_stored: Option<u64>,
    pub network_body_bytes: Option<u64>,
    pub console_records: Option<u64>,
}

/// A daily limit that recorded usage has reached, in §8.1 degradation order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaLimit {
    ReplayBytes,
    NetworkBodyBytes,
    ConsoleRecords,
    Events,
}

impl From<&ProjectSettings> for Quota {
    fn from(settings: &ProjectSettings) -> Self {
        // Settings validation rejects negative limits; a negative value here
        // means zero, never unlimited.
        let limit = |value: Option<i64>| value.map(|value| u64::try_from(value).unwrap_or(0));
        Self {
            events: limit(settings.max_events_per_day),
            replay_bytes_stored: limit(settings.max_replay_bytes_per_day),
            network_body_bytes: limit(settings.max_network_body_bytes_per_day),
            console_records: limit(settings.max_console_records_per_day),
        }
    }
}

impl Quota {
    /// Limits the day's recorded usage has reached. Acceptance compares
    /// against the current UTC day ([`DayRange::today`]) before admitting
    /// more data, so equality already blocks: admitting more would exceed
    /// the cap. Order matches the §8.1 degradation order.
    #[must_use]
    pub fn exceeded(&self, usage: &Usage) -> Vec<QuotaLimit> {
        [
            (
                QuotaLimit::ReplayBytes,
                self.replay_bytes_stored,
                usage.replay_bytes_stored,
            ),
            (
                QuotaLimit::NetworkBodyBytes,
                self.network_body_bytes,
                usage.network_body_bytes,
            ),
            (
                QuotaLimit::ConsoleRecords,
                self.console_records,
                usage.console_records,
            ),
            (QuotaLimit::Events, self.events, usage.events),
        ]
        .into_iter()
        .filter_map(|(limit, cap, used)| cap.filter(|cap| used >= *cap).map(|_| limit))
        .collect()
    }

    #[must_use]
    pub fn over_quota(&self, usage: &Usage) -> bool {
        !self.exceeded(usage).is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> DateTime<Utc> {
        "2026-10-27T09:47:53Z".parse().expect("timestamp")
    }

    fn usage() -> Usage {
        Usage {
            events: 10,
            network_records: 2,
            network_body_bytes: 10,
            errors: 1,
            console_records: 3,
            vitals: 4,
            replay_bytes_stored: 1,
            sessions: 5,
        }
    }

    #[test]
    fn trailing_days_are_utc_calendar_days_including_today() {
        let range = DayRange::trailing(now(), 3).expect("range");
        assert_eq!(range.start.to_string(), "2026-10-25");
        assert_eq!(range.end.to_string(), "2026-10-28");
        assert!(DayRange::trailing(now(), 0).is_err());
    }

    #[test]
    fn today_is_exactly_the_current_utc_day() {
        let range = DayRange::today(now()).expect("range");
        assert_eq!(range.start.to_string(), "2026-10-27");
        assert_eq!(range.end.to_string(), "2026-10-28");
        let late: DateTime<Utc> = "2026-10-27T23:59:59Z".parse().expect("timestamp");
        assert_eq!(
            DayRange::today(late).expect("range").start.to_string(),
            "2026-10-27"
        );
    }

    #[test]
    fn quota_blocks_at_the_cap_in_degradation_order() {
        let usage = usage();
        assert!(Quota::default().exceeded(&usage).is_empty());
        assert!(!Quota::default().over_quota(&usage));

        let quota = Quota {
            events: Some(11),
            replay_bytes_stored: Some(1),
            network_body_bytes: Some(10),
            console_records: Some(3),
        };
        assert_eq!(
            quota.exceeded(&usage),
            vec![
                QuotaLimit::ReplayBytes,
                QuotaLimit::NetworkBodyBytes,
                QuotaLimit::ConsoleRecords,
            ],
            "events 10 is below 11; equality blocks the rest"
        );
        assert!(quota.over_quota(&usage));

        let at_cap = Quota {
            events: Some(10),
            ..Quota::default()
        };
        assert_eq!(at_cap.exceeded(&usage), vec![QuotaLimit::Events]);
    }

    #[test]
    fn quota_from_settings_maps_every_daily_limit() {
        let settings = ProjectSettings {
            max_events_per_day: Some(1),
            max_replay_bytes_per_day: Some(2),
            max_network_body_bytes_per_day: Some(3),
            max_console_records_per_day: Some(4),
            ..ProjectSettings::default()
        };
        assert_eq!(
            Quota::from(&settings),
            Quota {
                events: Some(1),
                replay_bytes_stored: Some(2),
                network_body_bytes: Some(3),
                console_records: Some(4),
            }
        );
        let invalid = ProjectSettings {
            max_events_per_day: Some(-1),
            ..ProjectSettings::default()
        };
        assert_eq!(
            Quota::from(&invalid).events,
            Some(0),
            "a negative limit is zero, never unlimited"
        );
    }
}
