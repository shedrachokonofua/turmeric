//! Insight compilation. SQL text and parameter storage are immutable after
//! compilation; execution uses the trusted read capability the SQL was
//! compiled against. Definitions (virtual events, actions, property rules,
//! lookup tables) are resolved by [`crate::resolve`] and expanded here by
//! [`compile_with`], the single expansion path every insight kind shares.
use super::compile_common::{
    CompileContext, DateWindows, Parameter, bind, bind_sampling, bucket_key, date_windows,
    for_each_row, guarded_sql, result_too_large,
};
use super::policy_sql::{numeric, predicate_on};
use super::result_budget::{BudgetError, ResultBudget, json_len, sampling_suffix};
use serde::{Deserialize, Serialize};

use crate::capability::{ReadBinding, ReadPlan, capability_mismatch};
use crate::resolve::{Definitions, References};
use crate::source::Source;
use crate::{
    Aggregation, ColumnSelector, DateRange, DurationUnit, FilterOperator, FilterSource,
    FunnelOrder, FunnelStep, Funnels, Insight, InsightError, InsightKind, Math, PropertyFilter,
    ReadCapability, RetentionEvent, Series, Trends,
};

/// Immutable per-kind compiler product. Each variant owns its SQL and decoder.
#[derive(Debug)]
pub enum Compiled {
    Trends(CompiledTrends),
    Funnels(CompiledFunnels),
    Retention(CompiledRetention),
    Stickiness(CompiledStickiness),
    Lifecycle(CompiledLifecycle),
}

/// Per-kind execution result. The wire shape has no envelope or kind tag:
/// Trends returns `series`, Funnels returns `steps`, Retention returns
/// `cohorts`, Stickiness returns `intervals` plus `buckets`, and Lifecycle
/// returns `intervals`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum QueryResult {
    Trends(TrendsResult),
    Funnels(FunnelsResult),
    Retention(RetentionResult),
    Stickiness(StickinessResult),
    Lifecycle(LifecycleResult),
}

/// A compiled insight's result and the rows ClickHouse read to produce it.
#[derive(Debug, Clone, PartialEq)]
pub struct Measured {
    pub result: QueryResult,
    /// ClickHouse `read_rows` from the response summary. `None` when the
    /// response carried no summary.
    pub read_rows: Option<u64>,
}

impl Compiled {
    pub fn sql(&self) -> &str {
        match self {
            Self::Trends(compiled) => compiled.sql(),
            Self::Funnels(compiled) => compiled.sql(),
            Self::Retention(compiled) => compiled.sql(),
            Self::Stickiness(compiled) => compiled.sql(),
            Self::Lifecycle(compiled) => compiled.sql(),
        }
    }

    pub fn parameters(&self) -> &[(String, Parameter)] {
        match self {
            Self::Trends(compiled) => compiled.parameters(),
            Self::Funnels(compiled) => compiled.parameters(),
            Self::Retention(compiled) => compiled.parameters(),
            Self::Stickiness(compiled) => compiled.parameters(),
            Self::Lifecycle(compiled) => compiled.parameters(),
        }
    }

    fn binding(&self) -> &ReadBinding {
        match self {
            Self::Trends(compiled) => &compiled.binding,
            Self::Funnels(compiled) => &compiled.binding,
            Self::Retention(compiled) => &compiled.binding,
            Self::Stickiness(compiled) => &compiled.binding,
            Self::Lifecycle(compiled) => &compiled.binding,
        }
    }

    /// Execute with the trusted read capability the statement was compiled
    /// against and keep only the result. The statement is unguarded and uses
    /// the capability client's own settings. See
    /// [`Compiled::execute_measured`].
    pub async fn execute(
        &self,
        reader: &(dyn ReadCapability + Send + Sync),
    ) -> Result<QueryResult, clickhouse::error::Error> {
        self.execute_measured(reader, None, None, None, None)
            .await
            .map(|measured| measured.result)
    }

    /// As [`Compiled::execute`], and also returns the rows ClickHouse read for
    /// the insight query, from its response summary. The count is `None` when
    /// the response carried no summary, which an error response never does.
    ///
    /// `query_id`, when set, is this attempt's stable ClickHouse id
    /// (`turmeric-` plus the lease token). `max_execution_time` is the
    /// server-side cap in seconds; `None` leaves the reader's own profile. A
    /// `readonly = 1` reader refuses any value that differs from its profile
    /// (ClickHouse code 164), so the API runner sends `None`. Both are client
    /// settings, so every compiled kind sends them without the caller matching
    /// on the kind.
    ///
    /// `lease_not_after` is the lease deadline the attempt holds. ClickHouse
    /// refuses to start the statement after it, before any scan, and the rows
    /// reported exclude the guard's own read. `None` sends the statement
    /// unguarded, as [`Compiled::execute`] does.
    ///
    /// `budget`, when set, is the compact JSON cap of the result. Each kind
    /// charges that JSON as it appends a series, step, cohort or interval and
    /// drops the piece that does not fit. A trends series and a retention
    /// cohort are reserved before their next bucket or value is stored. The
    /// same charge stops the row read, so the tree never holds the piece that
    /// crossed the cap. `None` is the direct compiler path: no extra limit.
    pub async fn execute_measured(
        &self,
        reader: &(dyn ReadCapability + Send + Sync),
        query_id: Option<&str>,
        max_execution_time: Option<u64>,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<Measured, clickhouse::error::Error> {
        if !self.binding().matches(reader) {
            return Err(capability_mismatch());
        }
        let mut reader = reader.client().clone();
        if let Some(query_id) = query_id {
            reader = reader.with_setting("query_id", query_id);
        }
        if let Some(seconds) = max_execution_time {
            reader = reader.with_setting("max_execution_time", seconds.to_string());
        }
        let (result, read_rows) = match self {
            Self::Trends(compiled) => {
                let (result, read_rows) =
                    compiled.execute(&reader, lease_not_after, budget).await?;
                (QueryResult::Trends(result), read_rows)
            }
            Self::Funnels(compiled) => {
                let (result, read_rows) =
                    compiled.execute(&reader, lease_not_after, budget).await?;
                (QueryResult::Funnels(result), read_rows)
            }
            Self::Retention(compiled) => {
                let (result, read_rows) =
                    compiled.execute(&reader, lease_not_after, budget).await?;
                (QueryResult::Retention(result), read_rows)
            }
            Self::Stickiness(compiled) => {
                let (result, read_rows) =
                    compiled.execute(&reader, lease_not_after, budget).await?;
                (QueryResult::Stickiness(result), read_rows)
            }
            Self::Lifecycle(compiled) => {
                let (result, read_rows) =
                    compiled.execute(&reader, lease_not_after, budget).await?;
                (QueryResult::Lifecycle(result), read_rows)
            }
        };
        Ok(Measured { result, read_rows })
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrendsResult {
    pub series: Vec<SeriesResult>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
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
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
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
    /// shifts each previous bucket forward by the selected elapsed duration
    /// (including partial relative units and DST) and omits a
    /// previous bucket whose shifted instant is not a current bucket of the
    /// same series and breakdown. That omission does not change totals already
    /// accumulated. Without `compare_previous`, `previous` is absent.
    async fn execute(
        &self,
        reader: &clickhouse::Client,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<(TrendsResult, Option<u64>), clickhouse::error::Error> {
        // toJSONString must preserve UInt64 aggregates as JSON numbers, not strings.
        let sql = guarded_sql(&self.sql, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let mut query = reader
            .query(&sql)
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
            let mut series: Vec<SeriesResult> = Vec::new();
            let sampling = self.sampling.clone();
            let mut charge = Charge::new(budget, "{\"series\":[", &sampling_suffix(&sampling));
            let read_rows = for_each_row(query, lease_guarded, |row: BreakdownRow| {
                let value = parse_value(&row.value)?;
                // A formula null in every bucket of a dimension is an absent
                // category, not a plotted series. Comparison keeps a dimension
                // that is defined in either window.
                if self.formula.is_some() && value.is_none() {
                    return Ok(());
                }
                let dimension = match row.dimension.as_str() {
                    "m" => BreakdownDimension::Missing,
                    "o" => BreakdownDimension::Other,
                    raw => BreakdownDimension::Value {
                        value: serde_json::from_str(&raw[1..])
                            .map_err(|error| clickhouse::error::Error::Custom(error.to_string()))?,
                    },
                };
                let index = if self.formula.is_some() {
                    0
                } else {
                    row.series as usize
                };
                let starts = series.last().is_none_or(|current| {
                    current.index != index || current.breakdown.as_ref() != Some(&dimension)
                });
                if starts {
                    // The series just finished. Close it before another label,
                    // in particular a repeated formula, is kept.
                    if let Some(done) = series.last_mut() {
                        charge.finish(done)?;
                    }
                    let label = match &dimension {
                        BreakdownDimension::Missing => "(missing)".to_owned(),
                        BreakdownDimension::Other => "other".to_owned(),
                        BreakdownDimension::Value { value } => value.to_string(),
                    };
                    let shell = SeriesResult {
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
                    };
                    // The label is charged before the series is stored, so a
                    // shell that does not fit is dropped with the row.
                    charge.open_series(&shell)?;
                    series.push(shell);
                }
                let window = row.window;
                let bucket = Bucket {
                    start_ms: row.bucket,
                    value,
                };
                let target = series.last_mut().unwrap();
                // The bucket is charged before it is stored. A repeated
                // dimension stays in the shell and is not charged again.
                charge.bucket(target, window, &bucket)?;
                let buckets = if window == 0 {
                    &mut target.buckets
                } else {
                    target.previous.as_mut().unwrap()
                };
                buckets.push(bucket);
                Ok(())
            })
            .await?;
            if let Some(done) = series.last_mut() {
                charge.finish(done)?;
            }
            return Ok((TrendsResult { series, sampling }, read_rows));
        }
        if let Some(formula) = &self.formula {
            let sampling = self.sampling.clone();
            let mut charge = Charge::new(budget, "{\"series\":[", &sampling_suffix(&sampling));
            let mut result = SeriesResult {
                index: 0,
                label: formula.clone(),
                breakdown: None,
                breakdown_label: None,
                buckets: Vec::new(),
                previous: self.compare_previous.then(Vec::new),
            };
            charge.open_series(&result)?;
            let read_rows = for_each_row(query, lease_guarded, |row: Row| {
                let value = parse_value(&row.value)?;
                if value.is_none() {
                    return Ok(());
                }
                let bucket = Bucket {
                    start_ms: row.bucket,
                    value,
                };
                charge.bucket(&mut result, row.window, &bucket)?;
                let buckets = if row.window == 0 {
                    &mut result.buckets
                } else {
                    result.previous.as_mut().unwrap()
                };
                buckets.push(bucket);
                Ok(())
            })
            .await?;
            charge.finish(&result)?;
            return Ok((
                TrendsResult {
                    series: vec![result],
                    sampling,
                },
                read_rows,
            ));
        }
        let sampling = self.sampling.clone();
        let mut charge = Charge::new(budget, "{\"series\":[", &sampling_suffix(&sampling));
        let mut series: Vec<_> = Vec::with_capacity(self.labels.len());
        for (index, label) in self.labels.iter().enumerate() {
            let shell = SeriesResult {
                index,
                label: label.clone(),
                breakdown: None,
                breakdown_label: None,
                buckets: Vec::new(),
                previous: self.compare_previous.then(Vec::new),
            };
            // An insight of many empty series still has to fit. Each shell is
            // stored only after its compact JSON is charged.
            charge.open_series(&shell)?;
            series.push(shell);
        }
        let read_rows = for_each_row(query, lease_guarded, |row: Row| {
            let bucket = Bucket {
                start_ms: row.bucket,
                value: parse_value(&row.value)?,
            };
            let target = series.get_mut(row.series as usize).ok_or_else(|| {
                clickhouse::error::Error::Custom("trends series index".to_owned())
            })?;
            charge.bucket(target, row.window, &bucket)?;
            let buckets = if row.window == 0 {
                &mut target.buckets
            } else {
                target.previous.as_mut().unwrap()
            };
            buckets.push(bucket);
            Ok(())
        })
        .await?;
        for item in &mut series {
            charge.finish(item)?;
        }
        Ok((TrendsResult { series, sampling }, read_rows))
    }
}
/// Compact-JSON cursor for one result array. A direct execution has no budget
/// and charges nothing. The caller stores an element only after `charge`
/// returns `Ok`. A trends series is reserved as its compact JSON before the
/// series or its next bucket is stored, and that reservation is replaced by
/// the finished element's charge.
pub(super) struct Charge {
    budget: Option<ResultBudget>,
    opened: bool,
    prefix: String,
    suffix: String,
    /// Compact bytes reserved for the piece that is still open: a trends
    /// series or a retention cohort. `None` once that piece is charged.
    open_piece: Option<usize>,
}

impl Charge {
    fn new(budget: Option<ResultBudget>, prefix: &str, suffix: &str) -> Self {
        Self {
            budget,
            opened: false,
            prefix: prefix.to_owned(),
            suffix: suffix.to_owned(),
            open_piece: None,
        }
    }

    fn charge<T: Serialize>(&mut self, element: &T) -> Result<(), clickhouse::error::Error> {
        let Some(budget) = self.budget.as_mut() else {
            return Ok(());
        };
        if !self.opened {
            budget
                .begin(&self.prefix, &self.suffix)
                .map_err(budget_error)?;
            self.opened = true;
        }
        budget.charge(element).map_err(budget_error)
    }

    /// Reserves the compact JSON of a trends series that has no buckets yet.
    /// The caller stores the shell only after this returns `Ok`.
    fn open_series(&mut self, shell: &SeriesResult) -> Result<(), clickhouse::error::Error> {
        debug_assert!(shell.buckets.is_empty());
        debug_assert!(shell.previous.as_ref().is_none_or(Vec::is_empty));
        self.hold(shell)
    }

    /// Reserves the series with `bucket` appended, before the caller stores
    /// the bucket. The added bytes are the bucket's compact JSON and a comma
    /// after the first one. A refusal leaves the stored series unchanged.
    fn bucket(
        &mut self,
        series: &mut SeriesResult,
        window: u8,
        bucket: &Bucket,
    ) -> Result<(), clickhouse::error::Error> {
        if self.budget.is_none() {
            return Ok(());
        }
        let count = if window == 0 {
            series.buckets.len()
        } else {
            series
                .previous
                .as_ref()
                .ok_or_else(|| clickhouse::error::Error::Custom("trends window".to_owned()))?
                .len()
        };
        let mut added = json_len(bucket).map_err(budget_error)?;
        if count > 0 {
            added += 1;
        }
        let len = json_len(series)
            .map_err(budget_error)?
            .saturating_add(added);
        self.hold_len(len)
    }

    /// Replaces the open reservation with the finished series, charged once
    /// as a result element.
    fn finish(&mut self, series: &SeriesResult) -> Result<(), clickhouse::error::Error> {
        self.finish_piece(series)
    }

    /// Reserves a retention cohort that has no values yet. The caller stores
    /// the cohort only after this returns `Ok`.
    fn open_cohort(
        &mut self,
        cohort: &crate::RetentionCohort,
    ) -> Result<(), clickhouse::error::Error> {
        debug_assert!(cohort.values.is_empty());
        self.hold(cohort)
    }

    /// Reserves the cohort with `value` appended, before the caller stores it.
    /// A refusal leaves the stored cohort unchanged.
    fn cohort_value(
        &mut self,
        cohort: &mut crate::RetentionCohort,
        value: &crate::RetentionValue,
    ) -> Result<(), clickhouse::error::Error> {
        if self.budget.is_none() {
            return Ok(());
        }
        let mut added = json_len(value).map_err(budget_error)?;
        if !cohort.values.is_empty() {
            added += 1;
        }
        let len = json_len(cohort)
            .map_err(budget_error)?
            .saturating_add(added);
        self.hold_len(len)
    }

    /// Replaces the open reservation with the finished cohort.
    fn finish_cohort(
        &mut self,
        cohort: &crate::RetentionCohort,
    ) -> Result<(), clickhouse::error::Error> {
        self.finish_piece(cohort)
    }

    fn finish_piece<T: Serialize>(&mut self, piece: &T) -> Result<(), clickhouse::error::Error> {
        if self.budget.is_none() {
            return Ok(());
        }
        if let Some(reserved) = self.open_piece.take() {
            self.release(reserved);
        }
        self.charge(piece)
    }

    /// Reserves `piece` as it would serialize now. The previous reservation
    /// is released first, and put back when the new one does not fit.
    fn hold<T: Serialize>(&mut self, piece: &T) -> Result<(), clickhouse::error::Error> {
        if self.budget.is_none() {
            return Ok(());
        }
        let len = json_len(piece).map_err(budget_error)?;
        self.hold_len(len)
    }

    fn hold_len(&mut self, len: usize) -> Result<(), clickhouse::error::Error> {
        let previous = self.open_piece.take().unwrap_or(0);
        self.release(previous);
        if let Err(error) = self.reserve(len) {
            if previous > 0 {
                self.reserve(previous).map_err(|_| result_too_large())?;
            }
            self.open_piece = (previous > 0).then_some(previous);
            return Err(error);
        }
        self.open_piece = Some(len);
        Ok(())
    }

    /// Adds `bytes` to the open reservation. The result prefix is opened on
    /// the first reservation, before any series is stored.
    fn reserve(&mut self, bytes: usize) -> Result<(), clickhouse::error::Error> {
        let Some(budget) = self.budget.as_mut() else {
            return Ok(());
        };
        if !self.opened {
            budget
                .begin(&self.prefix, &self.suffix)
                .map_err(budget_error)?;
            self.opened = true;
        }
        budget.reserve(bytes).map_err(budget_error)
    }

    fn release(&mut self, bytes: usize) {
        if let Some(budget) = self.budget.as_mut() {
            budget.release(bytes);
        }
    }
}

fn budget_error(error: BudgetError) -> clickhouse::error::Error {
    match error {
        BudgetError::ResultTooLarge => result_too_large(),
    }
}
#[cfg(test)]
mod budget_tests {
    use super::*;
    use crate::SamplingEstimate;
    use crate::is_result_too_large;
    use serde_json::json;

    fn estimate() -> SamplingEstimate {
        SamplingEstimate::from_request(Some(&crate::Sampling { factor: 0.5 })).unwrap()
    }

    fn charge(result: &QueryResult, limit: usize) -> Result<usize, BudgetError> {
        let mut budget = ResultBudget::new(limit);
        budget.charge_json(result)?;
        Ok(budget.used())
    }

    #[test]
    fn every_kind_charges_its_compact_json_and_refuses_one_byte_over() {
        let sampling = Some(estimate());
        let results = vec![
            QueryResult::Trends(TrendsResult {
                series: vec![SeriesResult {
                    index: 0,
                    label: "viewed \"x\"".into(),
                    breakdown: Some(BreakdownDimension::Value {
                        value: json!({"plan": "a\nb"}),
                    }),
                    breakdown_label: Some("{\"plan\":\"a\\nb\"}".into()),
                    buckets: vec![
                        Bucket {
                            start_ms: -1,
                            value: Some(1.into()),
                        },
                        Bucket {
                            start_ms: 1_700_000_000_000,
                            value: None,
                        },
                    ],
                    previous: Some(vec![Bucket {
                        start_ms: 0,
                        value: serde_json::Number::from_f64(0.1),
                    }]),
                }],
                sampling: sampling.clone(),
            }),
            QueryResult::Funnels(FunnelsResult {
                steps: vec![FunnelStepResult {
                    index: 0,
                    label: "A\"B".into(),
                    persons: u64::MAX,
                    conversion_rate: Some(0.5),
                    drop_off: 0,
                    breakdown: Some(BreakdownDimension::Value {
                        value: json!("x\u{0000}"),
                    }),
                    breakdown_label: Some("\"x\\u0000\"".into()),
                    average_time_seconds: FunnelTiming::Seconds(1.5),
                    median_time_seconds: FunnelTiming::Missing,
                }],
                sampling: sampling.clone(),
            }),
            QueryResult::Retention(RetentionResult {
                cohorts: vec![RetentionCohort {
                    start_ms: -1,
                    size: u64::MAX,
                    values: vec![RetentionValue {
                        bracket: 0,
                        persons: 1,
                    }],
                }],
                sampling: sampling.clone(),
            }),
            QueryResult::Stickiness(StickinessResult {
                intervals: 4,
                buckets: vec![StickinessBucket {
                    periods: 2,
                    persons: 10,
                }],
                sampling: None,
            }),
            QueryResult::Lifecycle(LifecycleResult {
                intervals: vec![LifecycleInterval {
                    start_ms: 1,
                    new: estimate().scale_signed(1),
                    returning: 0,
                    resurrecting: -3,
                    dormant: i64::MIN,
                }],
                sampling: sampling.clone(),
            }),
        ];
        for result in results {
            let len = serde_json::to_vec(&result).unwrap().len();
            assert_eq!(charge(&result, len).unwrap(), len);
            assert_eq!(charge(&result, len - 1), Err(BudgetError::ResultTooLarge));
        }
    }

    #[test]
    fn a_scaled_count_crosses_the_unscaled_byte_bound() {
        // factor 0.1 keeps 100_000 slots, so 1 scales to 10 and gains a digit.
        // factor 0.5 scales 1 to 2, which is the same number of JSON bytes.
        let sampling = SamplingEstimate::from_request(Some(&crate::Sampling { factor: 0.1 }));
        let sampling = sampling.unwrap();
        let unscaled = QueryResult::Lifecycle(LifecycleResult {
            intervals: vec![LifecycleInterval {
                start_ms: 0,
                new: 1,
                returning: 0,
                resurrecting: 0,
                dormant: 0,
            }],
            sampling: Some(sampling.clone()),
        });
        let scaled_count = sampling.scale_signed(1);
        assert!(scaled_count > 9, "the scaled count must gain a digit");
        let scaled = QueryResult::Lifecycle(LifecycleResult {
            intervals: vec![LifecycleInterval {
                start_ms: 0,
                new: scaled_count,
                returning: 0,
                resurrecting: 0,
                dormant: 0,
            }],
            sampling: Some(sampling),
        });
        let unscaled_len = serde_json::to_vec(&unscaled).unwrap().len();
        let scaled_len = serde_json::to_vec(&scaled).unwrap().len();
        assert!(scaled_len > unscaled_len);
        assert_eq!(
            charge(&scaled, unscaled_len),
            Err(BudgetError::ResultTooLarge)
        );
    }

    /// Accounts `pieces` the way execution does and returns the charged length.
    fn account<T: Serialize>(prefix: &str, suffix: &str, pieces: &[T]) -> usize {
        let mut charge = Charge::new(Some(ResultBudget::new(usize::MAX)), prefix, suffix);
        for piece in pieces {
            charge.charge(piece).unwrap();
        }
        charge.budget.unwrap().used()
    }

    #[test]
    fn incremental_charge_matches_the_compact_document() {
        let sampling = Some(estimate());
        let suffix = sampling_suffix(&sampling);
        let series = vec![
            SeriesResult {
                index: 0,
                label: "view".into(),
                breakdown: Some(BreakdownDimension::Value {
                    value: json!("a\"b"),
                }),
                breakdown_label: Some("\"a\\\"b\"".into()),
                buckets: vec![Bucket {
                    start_ms: 1,
                    value: Some(1.into()),
                }],
                previous: Some(vec![Bucket {
                    start_ms: 0,
                    value: None,
                }]),
            },
            SeriesResult {
                index: 0,
                label: "view".into(),
                breakdown: Some(BreakdownDimension::Other),
                breakdown_label: Some("other".into()),
                buckets: vec![Bucket {
                    start_ms: 1,
                    value: Some(2.into()),
                }],
                previous: None,
            },
        ];
        let trends = TrendsResult {
            series: series.clone(),
            sampling: sampling.clone(),
        };
        assert_eq!(
            account("{\"series\":[", &suffix, &series),
            serde_json::to_vec(&trends).unwrap().len()
        );
        let step = FunnelStepResult {
            index: 1,
            label: "A".into(),
            persons: 3,
            conversion_rate: None,
            drop_off: 1,
            breakdown: Some(BreakdownDimension::Missing),
            breakdown_label: Some("(missing)".into()),
            average_time_seconds: FunnelTiming::Unspecified,
            median_time_seconds: FunnelTiming::Unspecified,
        };
        let funnels = FunnelsResult {
            steps: vec![step.clone()],
            sampling: sampling.clone(),
        };
        assert_eq!(
            account("{\"steps\":[", &suffix, &[step]),
            serde_json::to_vec(&funnels).unwrap().len()
        );
        let cohort = RetentionCohort {
            start_ms: 5,
            size: 2,
            values: vec![RetentionValue {
                bracket: 0,
                persons: 2,
            }],
        };
        let retention = RetentionResult {
            cohorts: vec![cohort.clone()],
            sampling: sampling.clone(),
        };
        assert_eq!(
            account("{\"cohorts\":[", &suffix, &[cohort]),
            serde_json::to_vec(&retention).unwrap().len()
        );
        let interval = LifecycleInterval {
            start_ms: 5,
            new: 1,
            returning: 0,
            resurrecting: 0,
            dormant: 0,
        };
        let lifecycle = LifecycleResult {
            intervals: vec![interval.clone()],
            sampling: sampling.clone(),
        };
        assert_eq!(
            account("{\"intervals\":[", &suffix, &[interval]),
            serde_json::to_vec(&lifecycle).unwrap().len()
        );
        let bucket = StickinessBucket {
            periods: 2,
            persons: 10,
        };
        let stickiness = StickinessResult {
            intervals: 4,
            buckets: vec![bucket.clone()],
            sampling: sampling.clone(),
        };
        assert_eq!(
            account("{\"intervals\":4,\"buckets\":[", &suffix, &[bucket]),
            serde_json::to_vec(&stickiness).unwrap().len()
        );
    }

    #[test]
    fn a_repeated_dimension_is_charged_once_and_fits() {
        // 600 bucket rows of one 8 KB dimension. Charging the dimension once
        // per row would pass 1 MiB and refuse a legal series; the series stores
        // the dimension once.
        let dimension = "x".repeat(8 * 1024);
        let series = SeriesResult {
            index: 0,
            label: "view".into(),
            breakdown: Some(BreakdownDimension::Value {
                value: json!(dimension),
            }),
            breakdown_label: Some(format!("\"{dimension}\"")),
            buckets: (0..600)
                .map(|start_ms| Bucket {
                    start_ms,
                    value: Some(1.into()),
                })
                .collect(),
            previous: None,
        };
        let result = TrendsResult {
            series: vec![series.clone()],
            sampling: None,
        };
        let len = serde_json::to_vec(&result).unwrap().len();
        assert!(len < ResultBudget::job().limit());
        assert!(len < dimension.len() * 600);
        assert_eq!(account("{\"series\":[", "]}", &[series]), len);
        assert_eq!(
            charge(&QueryResult::Trends(result), ResultBudget::job().limit()).unwrap(),
            len
        );
    }

    #[test]
    fn a_series_stops_before_the_bucket_that_crosses_the_cap() {
        // The dimension is repeated on every input row and stored once. The
        // series is reserved before each bucket is kept, so the bucket that
        // crosses the cap is not in the tree and the kept buckets stay under it.
        let dimension = "q".repeat(4 * 1024);
        let mut charge = Charge::new(Some(ResultBudget::new(12 * 1024)), "{\"series\":[", "]}");
        let mut series = Vec::new();
        let shell = SeriesResult {
            index: 0,
            label: "view".into(),
            breakdown: Some(BreakdownDimension::Value {
                value: json!(dimension),
            }),
            breakdown_label: Some(format!("\"{dimension}\"")),
            buckets: Vec::new(),
            previous: None,
        };
        charge.open_series(&shell).unwrap();
        series.push(shell);
        let mut kept = 0_usize;
        let error = loop {
            let bucket = Bucket {
                start_ms: kept as i64,
                value: Some(1.into()),
            };
            let target = series.last_mut().unwrap();
            if let Err(error) = charge.bucket(target, 0, &bucket) {
                break error;
            }
            target.buckets.push(bucket);
            kept += 1;
            assert!(kept < 1_000, "the series did not stop");
        };
        assert!(is_result_too_large(&error), "{error:?}");
        let stored = series.last().unwrap();
        assert_eq!(stored.buckets.len(), kept);
        assert!(kept > 0, "the shell itself fits, so some buckets are kept");
        let refused = Bucket {
            start_ms: kept as i64,
            value: Some(1.into()),
        };
        assert!(
            !stored.buckets.contains(&refused),
            "the bucket that crossed the cap was stored"
        );
        let kept_json = serde_json::to_vec(&TrendsResult {
            series: series.clone(),
            sampling: None,
        })
        .unwrap()
        .len();
        assert!(kept_json <= 12 * 1024);
        let mut over = stored.clone();
        over.buckets.push(Bucket {
            start_ms: kept as i64,
            value: Some(1.into()),
        });
        let over_json = serde_json::to_vec(&TrendsResult {
            series: vec![over],
            sampling: None,
        })
        .unwrap()
        .len();
        assert!(over_json > 12 * 1024);
    }

    #[test]
    fn the_funnel_entry_cap_cannot_fit_in_the_job_cap() {
        let step = FunnelStepResult {
            index: 0,
            label: "A".into(),
            persons: 0,
            conversion_rate: None,
            drop_off: 0,
            breakdown: None,
            breakdown_label: None,
            average_time_seconds: FunnelTiming::Unspecified,
            median_time_seconds: FunnelTiming::Unspecified,
        };
        let step_len = serde_json::to_vec(&step).unwrap().len();
        assert!(step_len * MAX_RESULT_ENTRIES as usize > ResultBudget::job().limit());
    }
}
include!("compile_properties.rs");
include!("compile_breakdown.rs");
include!("compile_funnels.rs");
include!("compile_retention.rs");
#[path = "compile_formula.rs"]
mod compile_formula;
#[path = "derived.rs"]
mod derived;

fn unsupported(feature: &str) -> InsightError {
    InsightError::Unsupported {
        feature: feature.to_owned(),
    }
}

/// Refuse a requested analysis that genuinely needs a hidden physical column.
/// Hidden JSON keys are deliberately not checked: the restricted surface
/// sanitizes both JSON documents, so the compiler's existing missing/null/
/// negative semantics are the documented masked behavior. A hidden structural
/// column is different: time, event name, identity, session, row UUID and the
/// two JSON columns cannot be synthesized from safe values.
fn require_visible_inputs(
    insight: &Insight,
    references: &References,
    definitions: &Definitions,
    derived: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<(), InsightError> {
    if read.restrictions().is_none() || matches!(insight.insight, InsightKind::Paths(_)) {
        return Ok(());
    }
    let mut event_properties = false;
    let mut person_properties = false;
    let mut identity = false;
    let mut uuid = false;
    let mut session = false;

    fn scan_filters(
        filters: &[PropertyFilter],
        event_properties: &mut bool,
        person_properties: &mut bool,
        identity: &mut bool,
        uuid: &mut bool,
    ) {
        for filter in filters {
            match filter.source {
                FilterSource::Event => {
                    if !filter.key.starts_with(crate::resolve::DERIVED_PREFIX) {
                        *event_properties = true;
                    }
                }
                FilterSource::Person => {
                    *person_properties = true;
                    *identity = true;
                    *uuid = true;
                }
                FilterSource::Group => {}
            }
        }
    }
    scan_filters(
        &insight.filters,
        &mut event_properties,
        &mut person_properties,
        &mut identity,
        &mut uuid,
    );
    if crate::SamplingEstimate::from_request(insight.sampling.as_ref()).is_some() {
        identity = true;
    }

    match &insight.insight {
        InsightKind::Trends(trends) => {
            for series in &trends.series {
                let (Series::Event { math, .. }
                | Series::VirtualEvent { math, .. }
                | Series::Action { math, .. }) = series;
                {
                    match math {
                        Math::UniquePersons => identity = true,
                        Math::UniqueSessions => session = true,
                        Math::Sum { key }
                        | Math::Avg { key }
                        | Math::Min { key }
                        | Math::Max { key }
                        | Math::Median { key }
                        | Math::Percentile { key, .. }
                        | Math::UniqueProperty { key } => {
                            if !key.starts_with(crate::resolve::DERIVED_PREFIX) {
                                event_properties = true;
                            }
                        }
                        Math::Total => {}
                    }
                }
            }
            if let Some(breakdown) = &trends.breakdown {
                match breakdown {
                    crate::Breakdown::Event { key } => {
                        if !key.starts_with(crate::resolve::DERIVED_PREFIX) {
                            event_properties = true;
                        }
                    }
                    crate::Breakdown::Person { .. } => {
                        person_properties = true;
                        identity = true;
                        uuid = true;
                    }
                    _ => {}
                }
            }
        }
        InsightKind::Funnels(funnels) => {
            identity = true;
            uuid = true;
            if let Some(held) = &funnels.hold_constant
                && !held.key.starts_with(crate::resolve::DERIVED_PREFIX)
            {
                event_properties = true;
            }
            if let Some(breakdown) = &funnels.breakdown {
                match breakdown {
                    crate::Breakdown::Event { key } => {
                        if !key.starts_with(crate::resolve::DERIVED_PREFIX) {
                            event_properties = true;
                        }
                    }
                    crate::Breakdown::Person { .. } => {
                        person_properties = true;
                        identity = true;
                        uuid = true;
                    }
                    _ => {}
                }
            }
        }
        InsightKind::Retention(_) | InsightKind::Stickiness(_) | InsightKind::Lifecycle(_) => {
            identity = true;
        }
        InsightKind::Paths(_) => {}
    }

    if derived.reads_event() {
        event_properties = true;
    }
    if derived.reads_person() {
        person_properties = true;
        identity = true;
        uuid = true;
    }
    for name in &references.virtual_events {
        let Some(definition) = definitions.virtual_event(name) else {
            continue;
        };
        for matcher in &definition.matchers {
            scan_filters(
                &matcher.filters,
                &mut event_properties,
                &mut person_properties,
                &mut identity,
                &mut uuid,
            );
        }
    }

    read.require_visible(
        &[ColumnSelector::EventsTs, ColumnSelector::EventsEvent],
        "this insight's time and event grouping",
    )?;
    if session {
        read.require_visible(&[ColumnSelector::EventsSessionId], "distinct-session math")?;
    }
    if identity {
        read.require_visible(&[ColumnSelector::EventsDistinctId], "identity resolution")?;
    }
    if uuid {
        read.require_visible(
            &[ColumnSelector::EventsUuid],
            "the row order of this insight",
        )?;
    }
    if event_properties {
        read.require_visible(&[ColumnSelector::EventsProperties], "event property reads")?;
    }
    if person_properties {
        read.require_visible(
            &[ColumnSelector::EventsPersonProperties],
            "person property reads and snapshots",
        )?;
    }
    Ok(())
}

/// Compile without project definitions: any virtual event, action or derived
/// property reference is an unknown-definition error. This is the explicit
/// project-reader mapping; callers with a read capability use
/// [`crate::compile_resolved`].
pub fn compile(insight: &Insight, context: CompileContext<'_>) -> Result<Compiled, InsightError> {
    compile_with(insight, context, Definitions::none())
}

/// Validate even publicly constructed Insights, then compile the supported
/// Trends, Funnels, Retention, Stickiness and Lifecycle insights against
/// already-resolved `definitions`, including virtual-event and action events.
/// Unsupported semantics fail explicitly. Absolute bounds are instants;
/// relative count N begins at the local calendar start of the current unit
/// minus N-1 units, ending at `now` (weeks start Monday). `toStartOfInterval`
/// performs calendar arithmetic in the project's timezone.
///
/// Expansion is compiler-owned: only closed expression grammar reaches SQL
/// text and every name, key and value is a bound parameter. This entry uses
/// the project-reader source mapping; [`compile_with_capability`] uses the
/// trusted capability's mapping.
pub fn compile_with(
    insight: &Insight,
    context: CompileContext<'_>,
    definitions: &Definitions,
) -> Result<Compiled, InsightError> {
    let read = ReadPlan::project(context.project_id)?;
    compile_with_read(insight, context, definitions, &read)
}

/// Compile against a trusted read capability's sources and restrictions.
/// Callers holding only resolved definitions but no client use this when they
/// must keep the effective access context. Resolution and execution use the
/// same capability in [`crate::compile_resolved`].
pub fn compile_with_capability(
    insight: &Insight,
    context: CompileContext<'_>,
    definitions: &Definitions,
    capability: &(dyn ReadCapability + Send + Sync),
) -> Result<Compiled, InsightError> {
    let read = ReadPlan::from_capability(capability, context.project_id)?;
    compile_with_read(insight, context, definitions, &read)
}

pub(crate) fn compile_with_read(
    insight: &Insight,
    context: CompileContext<'_>,
    definitions: &Definitions,
    read: &ReadPlan<'_>,
) -> Result<Compiled, InsightError> {
    crate::validate(insight)?;
    let identity = context.validate(read)?;
    let references = References::of_insight(insight)?;
    let plan = derived::DerivedPlan::build(&references, definitions)?;
    require_visible_inputs(insight, &references, definitions, &plan, read)?;
    match &insight.insight {
        InsightKind::Trends(trends) => {
            compile_trends(insight, trends, context, identity, definitions, &plan, read)
                .map(Compiled::Trends)
        }
        InsightKind::Funnels(funnels) => compile_funnels(
            insight,
            funnels,
            context,
            identity,
            definitions,
            &plan,
            read,
        )
        .map(Compiled::Funnels),
        InsightKind::Retention(retention) => compile_retention(
            insight,
            retention,
            context,
            identity,
            definitions,
            &plan,
            read,
        )
        .map(Compiled::Retention),
        InsightKind::Stickiness(stickiness) => compile_stickiness(
            insight,
            stickiness,
            context,
            identity,
            definitions,
            &plan,
            read,
        )
        .map(Compiled::Stickiness),
        InsightKind::Lifecycle(lifecycle) => compile_lifecycle(
            insight,
            lifecycle,
            context,
            identity,
            definitions,
            &plan,
            read,
        )
        .map(Compiled::Lifecycle),
        InsightKind::Paths(_) => Err(unsupported("paths insights")),
    }
}

fn compile_trends(
    insight: &Insight,
    trends: &Trends,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledTrends, InsightError> {
    for (present, name) in [
        (insight.filter_test_accounts, "test account filtering"),
        (!insight.bots.is_include(), "bot filtering"),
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
    let DateWindows {
        since,
        until,
        previous_since,
        previous_until,
        shift,
    } = date_windows(
        &insight.date_range,
        context.now,
        trends.compare_previous,
        &mut parameters,
    )?;
    let interval = insight.interval.as_str().to_ascii_uppercase();
    let windows = if trends.compare_previous {
        vec![
            (0_u8, since.as_str(), until.as_str()),
            (1, previous_since.as_str(), previous_until.as_str()),
        ]
    } else {
        vec![(0, since.as_str(), until.as_str())]
    };
    let estimate = crate::SamplingEstimate::from_request(insight.sampling.as_ref());
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    let sampled = estimate.is_some();
    let source = plan.source(&identity, &mut parameters, insight.sampling.as_ref(), read)?;
    let filters = predicates(
        &insight.filters,
        &identity,
        insight.sampling.as_ref(),
        read,
        &mut parameters,
    )?;
    let mut queries = Vec::with_capacity(trends.series.len() * windows.len());
    let mut zero_fill = Vec::with_capacity(trends.series.len());
    let mut labels = Vec::with_capacity(trends.series.len());
    for (index, series) in trends.series.iter().enumerate() {
        let (name, math, is_virtual) = match series {
            Series::Event { name, math } => (name, math, false),
            Series::VirtualEvent { name, math } | Series::Action { name, math } => {
                (name, math, true)
            }
        };
        let (aggregation, fills_zero) = match math {
            Math::Total => ("count()".to_owned(), true),
            Math::UniquePersons => (format!("uniqExact({identity})"), true),
            Math::UniqueSessions => ("uniqExact(session_id)".to_owned(), true),
            Math::UniqueProperty { key } => {
                let (json, property) = property_ref(FilterSource::Event, key)?;
                let bound = bind(&mut parameters, Parameter::String(property.to_owned()));
                (
                    format!(
                        "uniqExactIf({}, JSONHas({json}, {bound}) AND JSONType({json}, {bound}) != 'Null')",
                        crate::materialized::present_raw_expr(
                            json,
                            property,
                            &bound,
                            FilterSource::Event,
                            read.property_access(),
                        )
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
                let (json, property) = property_ref(FilterSource::Event, key)?;
                let key = bind(&mut parameters, Parameter::String(property.to_owned()));
                let number = numeric(json, &key);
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
        // Additive counts are extrapolated here, in SQL, so a formula and a
        // cumulative total read estimates. Distinct sessions and distinct
        // property values are not additive over actors and stay unscaled.
        let aggregation =
            if sampled && matches!(math, Math::Total | Math::UniquePersons | Math::Sum { .. }) {
                crate::sampling::extrapolate_sql(&aggregation)
            } else {
                aggregation
            };
        let event_predicate = if is_virtual {
            derived::matcher_predicate(name, definitions, &identity, &mut parameters, read)?
        } else {
            parameters.push((format!("event_{index}"), Parameter::String(name.clone())));
            format!("event = {{event_{index}:String}}")
        };
        labels.push(name.clone());
        for (window, since, until) in &windows {
            let bucket = bucket_key("ts", &interval);
            if let Some(breakdown) = &trends.breakdown {
                queries.push(
                    BreakdownQuery {
                        breakdown,
                        event_predicate: &event_predicate,
                        limit: insight.limit.as_ref(),
                        index,
                        window: *window,
                        aggregation: &aggregation,
                        source: &source,
                        identity: &identity,
                        sampling: insight.sampling.as_ref(),
                        since,
                        until,
                        filters: &filters,
                        bucket: &bucket,
                    }
                    .render(read, &mut parameters)?,
                );
            } else {
                queries.push(format!("SELECT toUInt32({index}) AS series, toUInt8({window}) AS window, {bucket} AS bucket, ifNull(toJSONString({aggregation}), 'null') AS value\nFROM {source}\nWHERE {event_predicate} AND ts >= {since} AND ts < {until}{filters}\nGROUP BY bucket"));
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
        sampling: estimate,
        binding: read.binding(),
    })
}
