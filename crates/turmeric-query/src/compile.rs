//! Event Trends compilation. SQL text and parameter storage are immutable after
//! compilation; execution must use the authenticated project's reader client.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    DateRange, FilterOperator, FilterSource, FilterValue, Insight, InsightError, InsightKind, Math,
    PropertyFilter, RangeUnit, Series,
};

/// Trusted request context, never taken from the insight document. `project_id`
/// is the authenticated project's ch_project_id, `timezone` its stored setting.
/// `now` is captured once by the caller and makes relative windows reproducible.
pub struct CompileContext<'a> {
    pub project_id: &'a str,
    pub timezone: &'a str,
    pub now: DateTime<Utc>,
}

/// Typed named parameters. Timestamps are epoch milliseconds, not SQL literals.
#[derive(Debug, Clone, PartialEq)]
pub enum Parameter {
    String(String),
    Int64(i64),
    UInt32(u32),
    Float64(f64),
    Bool(bool),
}

impl Parameter {
    fn transport(&self) -> String {
        match self {
            Self::String(value) => value
                .replace('\\', "\\\\")
                .replace('\t', "\\t")
                .replace('\n', "\\n")
                .replace('\r', "\\r")
                .replace('\0', "\\0"),
            Self::Int64(value) => value.to_string(),
            Self::UInt32(value) => value.to_string(),
            Self::Float64(value) => value.to_string(),
            Self::Bool(value) => u8::from(*value).to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bucket {
    /// UTC epoch milliseconds of the timezone-aligned bucket start.
    pub start_ms: i64,
    pub value: Option<serde_json::Number>,
}

/// A typed property value, or the synthetic folded remainder. Missing and JSON
/// null are separate dimensions; JSON values retain their original type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BreakdownDimension {
    Missing,
    Value { value: serde_json::Value },
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesResult {
    /// Stable zero-based position in the input series list.
    pub index: usize,
    /// Original event name, or the original formula text.
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub breakdown: Option<BreakdownDimension>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub breakdown_label: Option<String>,
    /// Selected window. With `compare_previous`, `previous` is the aligned
    /// immediately preceding window; absent comparison omits it.
    pub buckets: Vec<Bucket>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub previous: Option<Vec<Bucket>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrendsResult {
    pub series: Vec<SeriesResult>,
}

/// An immutable compiler product. Missing buckets are omitted, not zero-filled,
/// except a formula's outer alignment, which fills absent count-like series
/// with zero and keeps undefined numeric aggregates null. Values retain integer
/// counts and fractional math; undefined math, including division by zero, is
/// null. A formula aligns inside each window; cumulative totals follow, and
/// previous-window alignment is last.
#[derive(Debug)]
pub struct CompiledTrends {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    labels: Vec<String>,
    breakdown: bool,
    /// Original formula text when the result is one computed series.
    formula: Option<String>,
    compare_previous: bool,
}

#[derive(clickhouse::Row, Deserialize)]
struct Row {
    series: u32,
    window: u8,
    bucket: i64,
    value: String,
}

#[derive(clickhouse::Row, Deserialize)]
struct BreakdownRow {
    series: u32,
    window: u8,
    bucket: i64,
    value: String,
    dimension: String,
}

impl CompiledTrends {
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    /// Run with the existing reader client (tenant row policy and resource limits
    /// remain defense in depth). Parameters use HTTP `param_*` options, never
    /// client-side positional substitution. No caching or background job is used.
    ///
    /// A formula returns one series at index 0, labelled with the original
    /// formula text. Each window aligns independently: buckets are the union
    /// of that window's input buckets, and with a breakdown dimensions are the
    /// union of its observed dimensions, ordered as the breakdown contract
    /// orders them. An absent count or sum is zero and an absent avg, min, max
    /// or quantile stays null. Null propagates, and a bucket whose formula is
    /// null is omitted. A breakdown dimension that is null in every aligned
    /// bucket of both windows is omitted.
    ///
    /// `cumulative` then replaces each window's values with a running total.
    /// It restarts for every output series, breakdown and window, retains null,
    /// and continues across omitted gaps. `compare_previous` aligns last: it
    /// shifts each previous bucket forward by the window length (calendar units
    /// in the project timezone, or the exact absolute duration) and omits a
    /// previous bucket whose shifted instant is not a current bucket of the
    /// same series and breakdown. That omission does not change totals already
    /// accumulated. Without `compare_previous`, `previous` is absent.
    pub async fn execute(
        &self,
        reader: &clickhouse::Client,
    ) -> Result<TrendsResult, clickhouse::error::Error> {
        // toJSONString must preserve UInt64 aggregates as JSON numbers, not strings.
        let mut query = reader
            .query(&self.sql)
            .with_setting("output_format_json_quote_64bit_integers", "0");
        for (name, value) in &self.parameters {
            query = query.with_setting(format!("param_{name}"), value.transport());
        }
        let parse_value =
            |raw: &str| -> Result<Option<serde_json::Number>, clickhouse::error::Error> {
                serde_json::from_str(raw)
                    .map_err(|e| clickhouse::error::Error::Custom(e.to_string()))
            };
        if self.breakdown {
            let rows = query.fetch_all::<BreakdownRow>().await?;
            let mut series: Vec<SeriesResult> = Vec::new();
            for row in rows {
                let value = parse_value(&row.value)?;
                // A formula null in every bucket of a dimension is an absent
                // category, not a plotted series. Comparison keeps a dimension
                // that is defined in either window.
                if self.formula.is_some() && value.is_none() {
                    continue;
                }
                let dimension = match row.dimension.as_str() {
                    "m" => BreakdownDimension::Missing,
                    "o" => BreakdownDimension::Other,
                    raw => BreakdownDimension::Value {
                        value: serde_json::from_str(&raw[1..])
                            .map_err(|e| clickhouse::error::Error::Custom(e.to_string()))?,
                    },
                };
                let index = if self.formula.is_some() {
                    0
                } else {
                    row.series as usize
                };
                if series
                    .last()
                    .is_none_or(|s| s.index != index || s.breakdown.as_ref() != Some(&dimension))
                {
                    let label = match &dimension {
                        BreakdownDimension::Missing => "(missing)".to_owned(),
                        BreakdownDimension::Other => "other".to_owned(),
                        BreakdownDimension::Value { value } => value.to_string(),
                    };
                    series.push(SeriesResult {
                        index,
                        label: if let Some(formula) = &self.formula {
                            formula.clone()
                        } else {
                            self.labels[row.series as usize].clone()
                        },
                        breakdown: Some(dimension),
                        breakdown_label: Some(label),
                        buckets: Vec::new(),
                        previous: self.compare_previous.then(Vec::new),
                    });
                }
                let target = series.last_mut().unwrap();
                let buckets = if row.window == 0 {
                    &mut target.buckets
                } else {
                    target.previous.as_mut().unwrap()
                };
                buckets.push(Bucket {
                    start_ms: row.bucket,
                    value,
                });
            }
            return Ok(TrendsResult { series });
        }
        let rows = query.fetch_all::<Row>().await?;
        if let Some(formula) = &self.formula {
            let mut result = SeriesResult {
                index: 0,
                label: formula.clone(),
                breakdown: None,
                breakdown_label: None,
                buckets: Vec::new(),
                previous: self.compare_previous.then(Vec::new),
            };
            for row in rows {
                let value = parse_value(&row.value)?;
                if value.is_none() {
                    continue;
                }
                let buckets = if row.window == 0 {
                    &mut result.buckets
                } else {
                    result.previous.as_mut().unwrap()
                };
                buckets.push(Bucket {
                    start_ms: row.bucket,
                    value,
                });
            }
            return Ok(TrendsResult {
                series: vec![result],
            });
        }
        let mut series: Vec<_> = self
            .labels
            .iter()
            .enumerate()
            .map(|(index, label)| SeriesResult {
                index,
                label: label.clone(),
                breakdown: None,
                breakdown_label: None,
                buckets: Vec::new(),
                previous: self.compare_previous.then(Vec::new),
            })
            .collect();
        for row in rows {
            let buckets = if row.window == 0 {
                &mut series[row.series as usize].buckets
            } else {
                series[row.series as usize].previous.as_mut().unwrap()
            };
            buckets.push(Bucket {
                start_ms: row.bucket,
                value: parse_value(&row.value)?,
            });
        }
        Ok(TrendsResult { series })
    }
}

// Table names and all expressions are private compiler-owned tokens. There is
// deliberately no raw SQL source constructor: subqueries and future joins must
// compose Sources, preserving the guard on each leaf, not on the outer query.
#[derive(Clone, Copy)]
enum Table {
    Events,
}
enum Source {
    Table { table: Table, project_guard: bool },
    Subquery(Box<Source>),
}
impl Source {
    fn events() -> Self {
        Self::Subquery(Box::new(Self::Table {
            table: Table::Events,
            project_guard: true,
        }))
    }
    fn guarded(&self) -> bool {
        match self {
            Self::Table { project_guard, .. } => *project_guard,
            Self::Subquery(source) => source.guarded(),
        }
    }
    fn render(&self) -> String {
        assert!(self.guarded(), "unguarded table source");
        match self {
            Self::Table {
                table: Table::Events,
                ..
            } => "SELECT * FROM turmeric.events WHERE project_id = {project:String}".to_owned(),
            Self::Subquery(source) => format!("({})", source.render()),
        }
    }
}

include!("compile_properties.rs");
include!("compile_breakdown.rs");
#[path = "compile_formula.rs"]
mod compile_formula;

fn unsupported(feature: &str) -> InsightError {
    InsightError::Unsupported {
        feature: feature.to_owned(),
    }
}
fn context_error(detail: &str) -> InsightError {
    InsightError::CompileContext {
        detail: detail.to_owned(),
    }
}

/// Validate even publicly constructed Insights, then compile the supported
/// event-based Trends subset. Unsupported semantics fail explicitly. Absolute
/// bounds are instants; relative count N begins at the local calendar start of
/// the current unit minus N-1 units, ending at `now` (weeks start Monday).
/// `toStartOfInterval` performs calendar arithmetic in the project's timezone.
pub fn compile(
    insight: &Insight,
    context: CompileContext<'_>,
) -> Result<CompiledTrends, InsightError> {
    crate::validate(insight)?;
    if !(1..=64).contains(&context.project_id.len()) {
        return Err(context_error("invalid project identifier"));
    }
    let identity = turmeric_store::identity::resolution_sql(context.project_id, "distinct_id")
        .map_err(|_| context_error("invalid project identifier"))?;
    context
        .timezone
        .parse::<chrono_tz::Tz>()
        .map_err(|_| context_error("unknown project timezone"))?;
    let InsightKind::Trends(trends) = &insight.insight else {
        return Err(unsupported("non-Trends insights"));
    };
    for (present, name) in [
        (insight.filter_test_accounts, "test account filtering"),
        (!insight.bots.is_include(), "bot filtering"),
        (insight.sampling.is_some(), "sampling"),
    ] {
        if present {
            return Err(unsupported(name));
        }
    }
    let formula = trends
        .formula
        .as_deref()
        .map(|formula| crate::formula::parse(formula, trends.series.len()))
        .transpose()?;
    if let Some(breakdown) = &trends.breakdown {
        if !matches!(
            breakdown,
            crate::Breakdown::Event { .. } | crate::Breakdown::Person { .. }
        ) {
            return Err(unsupported("group/cohort breakdowns"));
        }
    } else if insight.limit.is_some() {
        return Err(unsupported("top-N without breakdown"));
    }
    if trends.series.is_empty() || trends.series.len() > 26 {
        return Err(unsupported("series count outside 1..=26"));
    }
    let mut parameters = vec![
        (
            "project".to_owned(),
            Parameter::String(context.project_id.to_owned()),
        ),
        (
            "timezone".to_owned(),
            Parameter::String(context.timezone.to_owned()),
        ),
    ];
    // The selected window and, when requested, the immediately preceding
    // window of the same length. Relative length is N calendar units in the
    // project timezone; absolute length is the exact `[since, until)` duration.
    // Both windows are half-open and adjacent.
    let (since, until, previous_since, previous_until, shift) = match &insight.date_range {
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
            let (previous_since, shift) = if trends.compare_previous {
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
            parameters.push((
                "now".to_owned(),
                Parameter::Int64(context.now.timestamp_millis()),
            ));
            parameters.push(("offset".to_owned(), Parameter::UInt32(count - 1)));
            if trends.compare_previous {
                parameters.push(("length".to_owned(), Parameter::UInt32(*count)));
            }
            let current = format!(
                "toStartOfInterval(toTimeZone(fromUnixTimestamp64Milli({{now:Int64}}), {{timezone:String}}), INTERVAL 1 {unit}, {{timezone:String}}) - INTERVAL {{offset:UInt32}} {unit}"
            );
            (
                current.clone(),
                "fromUnixTimestamp64Milli({now:Int64})".to_owned(),
                format!("{current} - INTERVAL {{length:UInt32}} {unit}"),
                current,
                format!(
                    "toUnixTimestamp64Milli(toDateTime64(toDateTime(bucket / 1000, {{timezone:String}}) + INTERVAL {{length:UInt32}} {unit}, 3))"
                ),
            )
        }
    };
    let interval = insight.interval.as_str().to_ascii_uppercase();
    let windows = if trends.compare_previous {
        vec![
            (0_u8, since.as_str(), until.as_str()),
            (1, previous_since.as_str(), previous_until.as_str()),
        ]
    } else {
        vec![(0, since.as_str(), until.as_str())]
    };
    let source = Source::events().render();
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let mut queries = Vec::with_capacity(trends.series.len() * windows.len());
    let mut zero_fill = Vec::with_capacity(trends.series.len());
    let mut labels = Vec::with_capacity(trends.series.len());
    for (index, series) in trends.series.iter().enumerate() {
        let Series::Event { name, math } = series else {
            return Err(unsupported("definition expansion"));
        };
        let (aggregation, fills_zero) = match math {
            Math::Total => ("count()".to_owned(), true),
            Math::UniquePersons => (format!("uniqExact({identity})"), true),
            Math::UniqueSessions => ("uniqExact(session_id)".to_owned(), true),
            Math::UniqueProperty { key } => {
                let key = bind(&mut parameters, Parameter::String(key.clone()));
                (
                    format!(
                        "uniqExactIf(JSONExtractRaw(properties, {key}), JSONHas(properties, {key}) AND JSONType(properties, {key}) != 'Null')"
                    ),
                    true,
                )
            }
            math => {
                let (key, function, fills_zero) = match math {
                    Math::Sum { key } => (key, "sum".to_owned(), true),
                    Math::Avg { key } => (key, "avgOrNull".to_owned(), false),
                    Math::Min { key } => (key, "minOrNull".to_owned(), false),
                    Math::Max { key } => (key, "maxOrNull".to_owned(), false),
                    Math::Median { key } => {
                        (key, "quantileExactInclusiveOrNull(0.5)".to_owned(), false)
                    }
                    Math::Percentile { key, p } => {
                        let p = bind(&mut parameters, Parameter::Float64(f64::from(*p) / 100.0));
                        (key, format!("quantileExactInclusiveOrNull({p})"), false)
                    }
                    _ => unreachable!(),
                };
                let key = bind(&mut parameters, Parameter::String(key.clone()));
                let number = numeric("properties", &key);
                let aggregate = format!("{function}({number})");
                let aggregation = if matches!(math, Math::Sum { .. }) {
                    format!("ifNull({aggregate}, 0)")
                } else {
                    aggregate
                };
                (aggregation, fills_zero)
            }
        };
        zero_fill.push(fills_zero);
        parameters.push((format!("event_{index}"), Parameter::String(name.clone())));
        labels.push(name.clone());
        for (window, since, until) in &windows {
            let bucket = format!(
                "toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 {interval}, {{timezone:String}}), 3))"
            );
            if let Some(breakdown) = &trends.breakdown {
                queries.push(
                    BreakdownQuery {
                        breakdown,
                        limit: insight.limit.as_ref(),
                        index,
                        window: *window,
                        aggregation: &aggregation,
                        source: &source,
                        identity: &identity,
                        since,
                        until,
                        filters: &filters,
                        bucket: &bucket,
                    }
                    .render(&mut parameters),
                );
            } else {
                queries.push(format!("SELECT toUInt32({index}) AS series, toUInt8({window}) AS window, {bucket} AS bucket, ifNull(toJSONString({aggregation}), 'null') AS value\nFROM {source}\nWHERE event = {{event_{index}:String}} AND ts >= {since} AND ts < {until}{filters}\nGROUP BY bucket"));
            }
        }
    }
    let breakdown = trends.breakdown.is_some();
    let union = queries.join("\nUNION ALL\n");
    let dimension = if breakdown { ", dimension" } else { "" };
    let partition = format!(
        "series{}window",
        if breakdown { ", dimension, " } else { ", " }
    );
    let order = format!(
        "series, {}window, bucket",
        if breakdown { "dimension, " } else { "" }
    );
    // Formula alignment happens inside each window. Cumulative then totals
    // those values before a previous bucket is shifted onto the current
    // timeline, so a gap inside one window still carries the running total.
    let base = if let Some(formula) = &formula {
        let expression = compile_formula::render(formula, &mut parameters);
        let columns = (0..trends.series.len())
            .map(|index| {
                let absent = if zero_fill[index] { "0" } else { "NULL" };
                // Repeat the aggregate. A named alias would be substituted
                // back into this SELECT by ClickHouse and could recurse.
                let present =
                    format!("anyIf(JSONExtract(value, 'Nullable(Float64)'), series = {index})");
                format!("if(countIf(series = {index}) = 0, {absent}, {present}) AS s{index}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "SELECT toUInt32(0) AS series, window, bucket, ifNull(toJSONString(({expression})), 'null') AS value{dimension} FROM (SELECT window, bucket{dimension}, {columns} FROM (\n{union}\n) GROUP BY window, bucket{dimension})"
        )
    } else {
        union
    };
    // Null stays null and the following number resumes from the last total.
    let values = if trends.cumulative {
        format!(
            "SELECT series, window, bucket, if(JSONExtract(value, 'Nullable(Float64)') IS NULL, value, ifNull(toJSONString(sum(JSONExtract(value, 'Nullable(Float64)')) OVER (PARTITION BY {partition} ORDER BY bucket ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)), 'null')) AS value{dimension} FROM (\n{base}\n)"
        )
    } else {
        base
    };
    let aligned = if trends.compare_previous {
        // Shift the previous window onto current bucket instants, then keep a
        // previous bucket only when that instant exists in the current window.
        // The shifted value is a separate column so ClickHouse's alias
        // substitution in WHERE cannot re-expand it through `bucket`.
        format!(
            "SELECT series, window, aligned AS bucket, value{dimension} FROM (SELECT series, window, bucket, if(window = 0, bucket, {shift}) AS aligned, value{dimension} FROM (\n{values}\n)) WHERE window = 0 OR (series, aligned{dimension}) IN (SELECT series, bucket{dimension} FROM (\n{values}\n) WHERE window = 0)"
        )
    } else {
        values
    };
    let sql = format!(
        "SELECT series, window, bucket, value{dimension} FROM (\n{aligned}\n) ORDER BY {order}"
    );
    Ok(CompiledTrends {
        sql,
        parameters,
        labels,
        breakdown,
        formula: trends.formula.clone().filter(|_| formula.is_some()),
        compare_previous: trends.compare_previous,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[should_panic(expected = "unguarded table source")]
    fn rejects_nested_unguarded_source() {
        Source::Subquery(Box::new(Source::Table {
            table: Table::Events,
            project_guard: false,
        }))
        .render();
    }
}
