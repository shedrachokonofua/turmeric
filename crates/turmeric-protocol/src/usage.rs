//! Quota and usage contracts shared by ingest, the ClickHouse store and the
//! API. UTC calendar-day accounting; reads always sum counters and merge
//! session states, so neither SummingMergeTree nor AggregatingMergeTree
//! requires OPTIMIZE.
use std::pin::Pin;

use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate, Utc};
use uuid::Uuid;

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

/// A future returned by [`Source`], which must stay object safe.
pub type ReadFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The reads one quota decision needs. Implementations own transport; the
/// evaluator owns caching and serialization.
pub trait Source: Send + Sync {
    fn settings(&self, project: Uuid) -> ReadFuture<'_, Quota>;

    fn evidence<'a>(
        &'a self,
        ch_project: &'a str,
        range: DayRange,
        candidates: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence>;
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

impl Usage {
    /// Adds every counter, refusing overflow instead of wrapping a quota.
    pub fn checked_add(&mut self, other: &Self) -> Result<()> {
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
    fn checked_add_refuses_overflow() {
        let mut total = Usage {
            events: u64::MAX,
            ..Usage::default()
        };
        assert!(total.checked_add(&usage()).is_err());
        assert_eq!(total.events, u64::MAX);
    }
}
