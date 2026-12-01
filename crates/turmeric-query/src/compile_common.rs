use std::borrow::Cow;

use chrono::{DateTime, Utc};

use crate::{DateRange, InsightError, RangeUnit};

/// Trusted request context, never taken from the insight document. `project_id`
/// is the authenticated project's ch_project_id, `timezone` its stored setting,
/// and `test_account_filters` the project's stored test-account rules. `now`
/// is captured once by the caller and makes relative windows reproducible.
/// `leaf` is the events leaf the compiled statement reads: the base table for
/// the project reader, the surface view of a restricted reader.
/// `filter_test_accounts` on the document only chooses whether those rules
/// apply; it never supplies them.
pub struct CompileContext<'a> {
    pub project_id: &'a str,
    pub timezone: &'a str,
    pub now: DateTime<Utc>,
    /// Property filters that mark a person or event as a test account. Empty
    /// for a project that has configured none, which excludes nobody.
    pub test_account_filters: &'a [crate::PropertyFilter],
    pub leaf: ReadLeaf,
}

/// The events leaf a compiled statement reads. The project reader reads the
/// base table with the compiler-owned stored property columns; a restricted
/// reader is granted neither, and reads its surface view, which exposes the
/// sanitized `properties` under the canonical name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadLeaf {
    /// The qualified surface view, quoted for SQL, of a restricted reader.
    pub surface: Option<String>,
}

impl ReadLeaf {
    /// The leaf of a restricted reader whose surface view is `view`.
    pub fn surface(view: String) -> Self {
        Self {
            surface: Some(view),
        }
    }

    /// Whether the leaf carries the stored property columns.
    pub(crate) fn stored(&self) -> bool {
        self.surface.is_none()
    }
}

/// Typed named parameters. Timestamps are epoch milliseconds, not SQL literals.
#[derive(Debug, Clone, PartialEq)]
pub enum Parameter {
    String(String),
    Int64(i64),
    UInt32(u32),
    UInt64(u64),
    Float64(f64),
    Bool(bool),
}

impl Parameter {
    pub(super) fn transport(&self) -> String {
        match self {
            Self::String(value) => value
                .replace('\\', "\\\\")
                .replace('\t', "\\t")
                .replace('\n', "\\n")
                .replace('\r', "\\r")
                .replace('\0', "\\0"),
            Self::Int64(value) => value.to_string(),
            Self::UInt32(value) => value.to_string(),
            Self::UInt64(value) => value.to_string(),
            Self::Float64(value) => value.to_string(),
            Self::Bool(value) => u8::from(*value).to_string(),
        }
    }
}
fn context_error(detail: &str) -> InsightError {
    InsightError::CompileContext {
        detail: detail.to_owned(),
    }
}
pub(super) fn bind(parameters: &mut Vec<(String, Parameter)>, value: Parameter) -> String {
    let name = format!("p{}", parameters.len());
    let ty = match &value {
        Parameter::String(_) => "String",
        Parameter::Int64(_) => "Int64",
        Parameter::UInt32(_) => "UInt32",
        Parameter::UInt64(_) => "UInt64",
        Parameter::Float64(_) => "Float64",
        Parameter::Bool(_) => "Bool",
    };
    let placeholder = format!("{{{name}:{ty}}}");
    parameters.push((name, value));
    placeholder
}

/// Binds `{sample_kept:UInt64}`, the kept-slot count that the sampled leaf
/// and every SQL extrapolation read. Exact requests bind nothing, so an
/// unsampled statement has no unused parameter.
pub(super) fn bind_sampling(
    parameters: &mut Vec<(String, Parameter)>,
    sampling: Option<&crate::Sampling>,
) {
    let Some(estimate) = crate::SamplingEstimate::from_request(sampling) else {
        return;
    };
    if parameters
        .iter()
        .any(|(name, _)| name == crate::sampling::KEPT_PARAMETER)
    {
        return;
    }
    parameters.push((
        crate::sampling::KEPT_PARAMETER.to_owned(),
        Parameter::UInt64(estimate.kept_slots),
    ));
}

/// ClickHouse counts as one row of `system.one`. The summary includes it.
const LEASE_GUARD_ROWS: u64 = 1;

/// Message of the lease guard's ClickHouse error.
const LEASE_EXPIRED_MESSAGE: &str = "lease expired";

/// Wraps `sql` so that ClickHouse refuses to start it after `not_after`. The
/// check is a scalar subquery, which ClickHouse evaluates during analysis,
/// before any scan, so a late start fails without reading. The outer `WHERE`
/// references it, since an unreferenced `WITH` alias is never evaluated. The
/// wrapper keeps the inner columns, rows and order. `None` returns `sql` as is.
///
/// The message is a string literal in the wrapper, never a query parameter, so
/// a value from the insight cannot change it. A refusal begins the body with
/// [`LEASE_REFUSAL_PREFIX`]; [`is_lease_expired`] matches only that.
pub(super) fn guarded_sql(sql: &str, not_after: Option<DateTime<Utc>>) -> Cow<'_, str> {
    let Some(not_after) = not_after else {
        return Cow::Borrowed(sql);
    };
    Cow::Owned(format!(
        "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > {}, '{LEASE_EXPIRED_MESSAGE}')) AS lease_guard \
         SELECT * FROM ({sql}) WHERE lease_guard = 0",
        not_after.timestamp_millis()
    ))
}

/// The first line of a refusal by the lease guard, as ClickHouse 26.6 writes
/// it: the code, then the exception text, then the function that threw. The
/// body echoes the statement's values in later text, so only a body that
/// begins with this line is the guard.
const LEASE_REFUSAL_PREFIX: &str =
    "Code: 395. DB::Exception: lease expired: while executing 'FUNCTION throwIf(";

/// Whether `error` is the lease guard refusing a start. The runner ends such an
/// attempt as lost: its lease ended, so the job is recovered rather than failed.
///
/// Matches only a `BadResponse` body that begins with [`LEASE_REFUSAL_PREFIX`].
/// Substring matching is not enough: a value bound into the statement can be
/// echoed anywhere in an analysis error's body, including inside a different
/// error's text. A value cannot change the start of the body.
pub fn is_lease_expired(error: &clickhouse::error::Error) -> bool {
    matches!(
        error,
        clickhouse::error::Error::BadResponse(body) if body.starts_with(LEASE_REFUSAL_PREFIX)
    )
}

/// Runs `query` and calls `on_row` with each row.
///
/// `on_row`'s error stops the read before the next row, including a compact-JSON
/// budget refusal. One row may still be decoded, because the client yields a
/// whole row. There is no separate byte cap on the response: a breakdown
/// dimension is repeated on every bucket row and then stored once, so a wire
/// cap either rejects a legal result or misses the expanded one. The callback
/// charges the compact result instead. `lease_guarded` removes the guard's own
/// row from the count; see [`guarded_sql`].
pub(super) async fn for_each_row<T, F>(
    query: clickhouse::query::Query,
    lease_guarded: bool,
    mut on_row: F,
) -> Result<Option<u64>, clickhouse::error::Error>
where
    for<'a> T: clickhouse::Row<Value<'a> = T> + serde::Deserialize<'a>,
    F: FnMut(T) -> Result<(), clickhouse::error::Error>,
{
    let mut cursor = query.with_setting("wait_end_of_query", "1").fetch::<T>()?;
    while let Some(row) = cursor.next().await? {
        on_row(row)?;
    }
    let read_rows = cursor.summary().and_then(|summary| summary.read_rows());
    let read_rows = match (read_rows, lease_guarded) {
        (Some(count), true) => Some(count.saturating_sub(LEASE_GUARD_ROWS)),
        (count, _) => count,
    };
    Ok(read_rows)
}

/// A local refusal: the compact result would exceed the API job cap. The
/// runner maps this error to `result_too_large` without reading ClickHouse's
/// text. The message is stable and contains no query or tenant data.
pub(super) fn result_too_large() -> clickhouse::error::Error {
    clickhouse::error::Error::Custom("result exceeds the job result cap".to_owned())
}

/// Whether `error` is [`result_too_large`]. Matched on the custom message this
/// crate emits, not on a ClickHouse code.
pub fn is_result_too_large(error: &clickhouse::error::Error) -> bool {
    matches!(error, clickhouse::error::Error::Custom(message) if message == "result exceeds the job result cap")
}

/// SQL expressions for adjacent half-open windows in the project timezone.
pub(super) struct DateWindows {
    pub since: String,
    pub until: String,
    pub previous_since: String,
    pub previous_until: String,
    pub shift: String,
}

pub(super) fn date_windows(
    range: &DateRange,
    now: DateTime<Utc>,
    compare_previous: bool,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<DateWindows, InsightError> {
    // The selected window and, when requested, the immediately preceding
    // window of the same elapsed length. Relative starts retain project-timezone
    // calendar semantics; comparison duration is measured from that start to now.
    // Both windows are half-open and adjacent.
    let (since, until, previous_since, previous_until, shift) = match range {
        DateRange::Absolute { since, until } => {
            let millis = |value: &str| {
                DateTime::parse_from_rfc3339(value)
                    .map(|v| v.timestamp_millis())
                    .map_err(|_| InsightError::InvalidInstant {
                        value: value.to_owned(),
                    })
            };
            let since_ms = millis(since)?;
            let until_ms = millis(until)?;
            parameters.push(("since".to_owned(), Parameter::Int64(since_ms)));
            parameters.push(("until".to_owned(), Parameter::Int64(until_ms)));
            let (previous_since, shift) = if compare_previous {
                let span = until_ms.saturating_sub(since_ms);
                parameters.push(("span".to_owned(), Parameter::Int64(span)));
                parameters.push((
                    "previous_since".to_owned(),
                    Parameter::Int64(since_ms.saturating_sub(span)),
                ));
                (
                    "fromUnixTimestamp64Milli({previous_since:Int64})".to_owned(),
                    "bucket + {span:Int64}".to_owned(),
                )
            } else {
                (String::new(), String::new())
            };
            (
                "fromUnixTimestamp64Milli({since:Int64})".to_owned(),
                "fromUnixTimestamp64Milli({until:Int64})".to_owned(),
                previous_since,
                "fromUnixTimestamp64Milli({since:Int64})".to_owned(),
                shift,
            )
        }
        DateRange::Relative { count, unit } => {
            let unit = match unit {
                RangeUnit::Hour => "HOUR",
                RangeUnit::Day => "DAY",
                RangeUnit::Week => "WEEK",
                RangeUnit::Month => "MONTH",
            };
            parameters.push(("now".to_owned(), Parameter::Int64(now.timestamp_millis())));
            parameters.push(("offset".to_owned(), Parameter::UInt32(count - 1)));
            let current = format!(
                "toStartOfInterval(toTimeZone(fromUnixTimestamp64Milli({{now:Int64}}), {{timezone:String}}), INTERVAL 1 {unit}, {{timezone:String}}) - INTERVAL {{offset:UInt32}} {unit}"
            );
            let span =
                format!("({{now:Int64}} - toUnixTimestamp64Milli(toDateTime64({current}, 3)))");
            (
                current.clone(),
                "fromUnixTimestamp64Milli({now:Int64})".to_owned(),
                format!(
                    "fromUnixTimestamp64Milli(toUnixTimestamp64Milli(toDateTime64({current}, 3)) - {span})"
                ),
                current,
                format!("bucket + {span}"),
            )
        }
    };
    Ok(DateWindows {
        since,
        until,
        previous_since,
        previous_until,
        shift,
    })
}

/// Epoch-millisecond key of the project-timezone `unit` bucket that holds
/// `instant`. Every time-series kind buckets through this expression, so the
/// keys agree across kinds.
pub(super) fn bucket_key(instant: &str, unit: &str) -> String {
    // WEEK and MONTH return a Date, which toDateTime64 reads as UTC midnight
    // unless it is given the zone. DAY and finer return a DateTime that already
    // holds its instant, so their SQL is unchanged.
    let zone = if matches!(unit, "WEEK" | "MONTH") {
        ", {timezone:String}"
    } else {
        ""
    };
    format!(
        "toUnixTimestamp64Milli(toDateTime64(toStartOfInterval({instant}, INTERVAL 1 {unit}, {{timezone:String}}), 3{zone}))"
    )
}

impl CompileContext<'_> {
    pub(super) fn validate(&self) -> Result<String, InsightError> {
        let identity = turmeric_protocol::identity::resolution_sql(self.project_id, "distinct_id")
            .map_err(|_| context_error("invalid project identifier"))?;
        self.timezone
            .parse::<chrono_tz::Tz>()
            .map_err(|_| context_error("unknown project timezone"))?;
        Ok(identity)
    }
}
