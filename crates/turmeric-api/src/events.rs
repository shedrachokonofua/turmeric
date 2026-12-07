//! `GET /api/v1/events` and `GET /api/v1/events/counts`: the minimal read API
//! over `turmeric.events`. Every query is bound to the configured project id.

use axum::{
    Extension, Json,
    extract::{Query, State},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, TimeDelta, Utc};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{AppState, Problem};
use turmeric_control::Principal;

const DEFAULT_LIMIT: u32 = 50;
const MAX_LIMIT: u32 = 500;
const DEFAULT_COUNTS_WINDOW: TimeDelta = TimeDelta::hours(24);

#[derive(Debug, Deserialize)]
pub struct ListParams {
    project: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
    event: Option<String>,
    session_id: Option<String>,
    since: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CountsParams {
    project: Option<String>,
    interval: Option<String>,
    from: Option<String>,
    to: Option<String>,
}

/// The position a page ends at. Events sort by `(ts, uuid)` descending, so the
/// next page starts strictly below this pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cursor {
    ts_millis: i64,
    uuid: Uuid,
}

impl Cursor {
    fn encode(self) -> String {
        let mut bytes = Vec::with_capacity(24);
        bytes.extend_from_slice(&self.ts_millis.to_be_bytes());
        bytes.extend_from_slice(self.uuid.as_bytes());
        URL_SAFE_NO_PAD.encode(bytes)
    }

    fn decode(raw: &str) -> Result<Self, Problem> {
        let invalid = || Problem::bad_request("cursor is not a valid cursor");
        let bytes = URL_SAFE_NO_PAD.decode(raw).map_err(|_| invalid())?;
        let (ts, uuid) = bytes.split_at_checked(8).ok_or_else(invalid)?;
        Ok(Self {
            ts_millis: i64::from_be_bytes(ts.try_into().map_err(|_| invalid())?),
            uuid: Uuid::from_slice(uuid).map_err(|_| invalid())?,
        })
    }
}

#[derive(Debug, Row, Deserialize)]
struct EventRow {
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
    received_at: DateTime<Utc>,
    properties: String,
    groups: std::collections::BTreeMap<String, String>,
    release: String,
    trace_id: String,
    span_id: String,
}

#[derive(Debug, Serialize)]
struct EventView {
    uuid: Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    ts: DateTime<Utc>,
    client_ts: DateTime<Utc>,
    received_at: DateTime<Utc>,
    properties: Value,
    groups: std::collections::BTreeMap<String, String>,
    release: String,
    trace_id: String,
    span_id: String,
}

#[derive(Debug, Serialize)]
pub struct EventsPage {
    events: Vec<EventView>,
    next_cursor: Option<String>,
}

#[derive(Debug, Default)]
pub(crate) struct EventsFilter {
    pub event: Option<String>,
    pub session_id: Option<String>,
    pub distinct_id: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

pub(crate) async fn query_events(
    state: &AppState,
    principal: &Principal,
    project_id: uuid::Uuid,
    params: &EventsFilter,
) -> Result<EventsPage, Problem> {
    let project = state
        .control
        .resolve_project(
            project_id,
            principal,
            turmeric_control::Role::Viewer,
            turmeric_control::Scope::EventsRead,
        )
        .await?;
    let reader = state.read_capability(&project, principal).await?;
    let limit = parse_limit(params.limit)?;
    let cursor = params.cursor.as_deref().map(Cursor::decode).transpose()?;
    let since = params.since.as_deref().map(parse_time).transpose()?;
    let until = params.until.as_deref().map(parse_time).transpose()?;

    let mut filters = vec!["project_id = ?"];
    if params.event.is_some() {
        filters.push("event = ?");
    }
    if params.session_id.is_some() {
        filters.push("session_id = ?");
    }
    if params.distinct_id.is_some() {
        filters.push("distinct_id = ?");
    }
    if since.is_some() {
        filters.push("ts >= fromUnixTimestamp64Milli(?)");
    }
    if until.is_some() {
        filters.push("ts <= fromUnixTimestamp64Milli(?)");
    }
    if cursor.is_some() {
        filters.push("(toUnixTimestamp64Milli(ts), uuid) < (?, ?)");
    }

    let sql = format!(
        "SELECT uuid, event, distinct_id, session_id, ts, client_ts, received_at, \
         properties, groups, release, trace_id, span_id \
         FROM {} WHERE {} ORDER BY ts DESC, uuid DESC LIMIT {}",
        reader.sources().events,
        filters.join(" AND "),
        limit + 1,
    );
    let mut query = reader
        .client()
        .query(&sql)
        .bind(project.ch_project_id.as_str());
    if let Some(event) = &params.event {
        query = query.bind(event.as_str());
    }
    if let Some(session_id) = &params.session_id {
        query = query.bind(session_id.as_str());
    }
    if let Some(distinct_id) = &params.distinct_id {
        query = query.bind(distinct_id.as_str());
    }
    if let Some(since) = since {
        query = query.bind(since.timestamp_millis());
    }
    if let Some(until) = until {
        query = query.bind(until.timestamp_millis());
    }
    if let Some(cursor) = cursor {
        query = query.bind(cursor.ts_millis).bind(cursor.uuid);
    }
    state.revalidate_read(&project, principal, &reader).await?;
    let mut rows: Vec<EventRow> = query.fetch_all().await.map_err(|err| {
        tracing::error!(error = %err, "api: events query failed");
        Problem::internal()
    })?;

    let next_cursor = if rows.len() > limit as usize {
        rows.truncate(limit as usize);
        rows.last().map(|row| {
            Cursor {
                ts_millis: row.ts.timestamp_millis(),
                uuid: row.uuid,
            }
            .encode()
        })
    } else {
        None
    };
    let events = rows
        .into_iter()
        .map(EventView::from_row)
        .collect::<Result<_, _>>()?;
    state.revalidate_read(&project, principal, &reader).await?;
    Ok(EventsPage {
        events,
        next_cursor,
    })
}

pub async fn list(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    Query(params): Query<ListParams>,
) -> Result<Json<EventsPage>, Problem> {
    let project =
        crate::access::events_project(&state, principal.as_ref(), params.project.as_deref())
            .await?;
    let principal = principal
        .as_ref()
        .ok_or_else(Problem::unauthorized)?
        .0
        .clone();
    let reader = state.read_capability(&project, &principal).await?;
    let limit = parse_limit(params.limit)?;
    let cursor = params.cursor.as_deref().map(Cursor::decode).transpose()?;
    let since = params.since.as_deref().map(parse_time).transpose()?;

    let mut filters = vec!["project_id = ?"];
    if params.event.is_some() {
        filters.push("event = ?");
    }
    if params.session_id.is_some() {
        filters.push("session_id = ?");
    }
    if since.is_some() {
        filters.push("ts >= fromUnixTimestamp64Milli(?)");
    }
    if cursor.is_some() {
        filters.push("(toUnixTimestamp64Milli(ts), uuid) < (?, ?)");
    }

    let sql = format!(
        "SELECT uuid, event, distinct_id, session_id, ts, client_ts, received_at, \
         properties, groups, release, trace_id, span_id \
         FROM turmeric.events WHERE {} ORDER BY ts DESC, uuid DESC LIMIT {}",
        filters.join(" AND "),
        limit + 1,
    );
    let mut query = reader
        .client()
        .query(&sql)
        .bind(project.ch_project_id.as_str());
    if let Some(event) = &params.event {
        query = query.bind(event.as_str());
    }
    if let Some(session_id) = &params.session_id {
        query = query.bind(session_id.as_str());
    }
    if let Some(since) = since {
        query = query.bind(since.timestamp_millis());
    }
    if let Some(cursor) = cursor {
        query = query.bind(cursor.ts_millis).bind(cursor.uuid);
    }
    // Execution and result delivery re-verify the issued capability (spec
    // §10): a withdrawal or replacement between the read's start and its
    // delivery must not deliver rows of the old access boundary.
    state.revalidate_read(&project, &principal, &reader).await?;
    let mut rows: Vec<EventRow> = query.fetch_all().await.map_err(|err| {
        tracing::error!(error = %err, "api: events query failed");
        Problem::internal()
    })?;

    let next_cursor = if rows.len() > limit as usize {
        rows.truncate(limit as usize);
        rows.last().map(|row| {
            Cursor {
                ts_millis: row.ts.timestamp_millis(),
                uuid: row.uuid,
            }
            .encode()
        })
    } else {
        None
    };
    let events = rows
        .into_iter()
        .map(EventView::from_row)
        .collect::<Result<_, _>>()?;
    state.revalidate_read(&project, &principal, &reader).await?;
    Ok(Json(EventsPage {
        events,
        next_cursor,
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Interval {
    Minute,
    Hour,
    Day,
}

impl Interval {
    fn parse(raw: Option<&str>) -> Result<Self, Problem> {
        match raw {
            None | Some("hour") => Ok(Self::Hour),
            Some("minute") => Ok(Self::Minute),
            Some("day") => Ok(Self::Day),
            Some(other) => Err(Problem::bad_request(format!(
                "interval must be minute, hour or day, not {other:?}"
            ))),
        }
    }

    /// Truncates to the bucket start in ClickHouse. `ts` is stored in UTC, so
    /// these truncations are UTC buckets.
    fn bucket_sql(self) -> &'static str {
        match self {
            Self::Minute => "toStartOfMinute(ts)",
            Self::Hour => "toStartOfHour(ts)",
            Self::Day => "toStartOfDay(ts)",
        }
    }
}

#[derive(Debug, Row, Deserialize)]
struct CountRow {
    event: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    bucket: DateTime<Utc>,
    count: u64,
}

#[derive(Debug, Serialize)]
pub struct CountsResponse {
    interval: Interval,
    series: Vec<CountSeries>,
}

#[derive(Debug, Serialize)]
struct CountSeries {
    event: String,
    points: Vec<CountPoint>,
}

#[derive(Debug, Serialize)]
struct CountPoint {
    t: DateTime<Utc>,
    count: u64,
}

pub async fn counts(
    State(state): State<AppState>,
    principal: Option<Extension<Principal>>,
    Query(params): Query<CountsParams>,
) -> Result<Json<CountsResponse>, Problem> {
    let project =
        crate::access::events_project(&state, principal.as_ref(), params.project.as_deref())
            .await?;
    let principal = principal
        .as_ref()
        .ok_or_else(Problem::unauthorized)?
        .0
        .clone();
    let reader = state.read_capability(&project, &principal).await?;
    let interval = Interval::parse(params.interval.as_deref())?;
    let to = match params.to.as_deref() {
        Some(raw) => parse_time(raw)?,
        None => Utc::now(),
    };
    let from = match params.from.as_deref() {
        Some(raw) => parse_time(raw)?,
        None => to - DEFAULT_COUNTS_WINDOW,
    };
    if from >= to {
        return Err(Problem::bad_request("from must be before to"));
    }

    let sql = format!(
        "SELECT event, toDateTime64({bucket}, 3, 'UTC') AS bucket, count() AS count \
         FROM turmeric.events \
         WHERE project_id = ? AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
         GROUP BY event, bucket ORDER BY event, bucket",
        bucket = interval.bucket_sql(),
    );
    state.revalidate_read(&project, &principal, &reader).await?;
    let rows: Vec<CountRow> = reader
        .client()
        .query(&sql)
        .bind(project.ch_project_id.as_str())
        .bind(from.timestamp_millis())
        .bind(to.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "api: counts query failed");
            Problem::internal()
        })?;

    state.revalidate_read(&project, &principal, &reader).await?;
    Ok(Json(CountsResponse {
        interval,
        series: group_series(rows),
    }))
}

/// Rows arrive ordered by event then bucket, so each event's points are one
/// contiguous run.
fn group_series(rows: Vec<CountRow>) -> Vec<CountSeries> {
    let mut series: Vec<CountSeries> = Vec::new();
    for row in rows {
        let point = CountPoint {
            t: row.bucket,
            count: row.count,
        };
        match series.last_mut() {
            Some(current) if current.event == row.event => current.points.push(point),
            _ => series.push(CountSeries {
                event: row.event,
                points: vec![point],
            }),
        }
    }
    series
}

fn parse_limit(raw: Option<u32>) -> Result<u32, Problem> {
    let limit = raw.unwrap_or(DEFAULT_LIMIT);
    if (1..=MAX_LIMIT).contains(&limit) {
        Ok(limit)
    } else {
        Err(Problem::bad_request(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )))
    }
}

fn parse_time(raw: &str) -> Result<DateTime<Utc>, Problem> {
    DateTime::parse_from_rfc3339(raw)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|_| Problem::bad_request(format!("{raw:?} is not an RFC 3339 timestamp")))
}

impl EventView {
    fn from_row(row: EventRow) -> Result<Self, Problem> {
        let properties: Map<String, Value> =
            serde_json::from_str(&row.properties).map_err(|err| {
                tracing::error!(uuid = %row.uuid, error = %err, "api: stored properties are not a JSON object");
                Problem::internal()
            })?;
        Ok(Self {
            uuid: row.uuid,
            event: row.event,
            distinct_id: row.distinct_id,
            session_id: row.session_id,
            ts: row.ts,
            client_ts: row.client_ts,
            received_at: row.received_at,
            properties: Value::Object(properties),
            groups: row.groups,
            release: row.release,
            trace_id: row.trace_id,
            span_id: row.span_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    fn cursor() -> Cursor {
        Cursor {
            ts_millis: 1_792_454_400_123,
            uuid: Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
        }
    }

    #[test]
    fn cursor_round_trips_through_its_encoding() {
        assert_eq!(
            Cursor::decode(&cursor().encode()).expect("decodes"),
            cursor()
        );
    }

    #[test]
    fn cursor_encodes_as_url_safe_text_without_padding() {
        let encoded = cursor().encode();
        assert!(!encoded.contains(['+', '/', '=']), "{encoded}");
    }

    #[test]
    fn a_cursor_that_is_not_base64_is_a_bad_request() {
        let problem = Cursor::decode("not base64!").expect_err("rejected");
        assert_eq!(problem.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn a_cursor_of_the_wrong_length_is_a_bad_request() {
        let short = URL_SAFE_NO_PAD.encode([0u8; 20]);
        assert!(Cursor::decode(&short).is_err());
        let long = URL_SAFE_NO_PAD.encode([0u8; 25]);
        assert!(Cursor::decode(&long).is_err());
    }

    #[test]
    fn limit_defaults_to_fifty() {
        assert_eq!(parse_limit(None).expect("default"), 50);
    }

    #[test]
    fn limit_outside_one_to_five_hundred_is_a_bad_request() {
        assert!(parse_limit(Some(0)).is_err());
        assert!(parse_limit(Some(501)).is_err());
        assert_eq!(parse_limit(Some(500)).expect("max"), 500);
        assert_eq!(parse_limit(Some(1)).expect("min"), 1);
    }

    #[test]
    fn interval_defaults_to_hour_and_rejects_unknown_values() {
        assert_eq!(Interval::parse(None).expect("default"), Interval::Hour);
        assert_eq!(
            Interval::parse(Some("minute")).expect("minute"),
            Interval::Minute
        );
        assert_eq!(Interval::parse(Some("day")).expect("day"), Interval::Day);
        assert!(Interval::parse(Some("week")).is_err());
    }

    #[test]
    fn since_must_be_rfc_3339() {
        assert!(parse_time("2026-10-20T12:00:00Z").is_ok());
        assert!(parse_time("2026-10-20 12:00:00").is_err());
    }

    #[test]
    fn group_series_keeps_each_event_as_one_run() {
        let at =
            |h: i64| DateTime::<Utc>::from_timestamp(1_792_454_400 + h * 3600, 0).expect("time");
        let row = |event: &str, h: i64, count: u64| CountRow {
            event: event.into(),
            bucket: at(h),
            count,
        };
        let series = group_series(vec![row("a", 0, 1), row("a", 1, 2), row("b", 0, 3)]);
        assert_eq!(series.len(), 2);
        assert_eq!(series[0].event, "a");
        assert_eq!(series[0].points.len(), 2);
        assert_eq!(series[1].event, "b");
        assert_eq!(series[1].points[0].count, 3);
    }
}
