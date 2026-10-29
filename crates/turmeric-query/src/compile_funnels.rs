//! Event funnel compilation (spec §11). Steps are captured event names; a
//! person converts when the ordered step sequence fits the conversion window.
//!
//! `ordered` and `strict` use ClickHouse `windowFunnel`, whose aggregate
//! processes rows in arrival order, so the input is ordered per person by
//! `(funnel second, uuid)` and execution is single-threaded. `unordered`
//! ignores order and is compiled from per-person step timestamp arrays: every
//! occurrence of any step is a candidate window start, and the level is the
//! largest prefix of steps present inside one half-open conversion window.
//! All modes group by the identity dictionary's resolved person, use the same
//! guarded source and typed filters as Trends, and count each person once per
//! reached step.
use serde::{Deserialize, Serialize};

/// An immutable compiled funnel. Missing rows mean no person reached a step.
#[derive(Debug)]
pub struct CompiledFunnels {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    labels: Vec<String>,
    /// Ordered and strict depend on the chronological row stream.
    sequential: bool,
}

/// Per-step funnel counts, overall conversion and the loss from the previous
/// step. `conversion_rate` is relative to the entrant (step 1) count and is
/// null when nobody entered; `drop_off` is zero for the entry step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelsResult {
    pub steps: Vec<FunnelStepResult>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelStepResult {
    /// Stable zero-based input step index.
    pub index: usize,
    /// Original event name.
    pub label: String,
    /// Persons that reached this step and every earlier one.
    pub persons: u64,
    /// `persons / entry persons`; null when no person entered.
    pub conversion_rate: Option<f64>,
    /// Entry persons minus this step's persons; zero for the entry step.
    pub drop_off: u64,
}

#[derive(clickhouse::Row, Deserialize)]
struct FunnelRow {
    step: u32,
    persons: u64,
}

impl CompiledFunnels {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    /// Run with the existing reader client. `windowFunnel` is order-sensitive,
    /// so ordered and strict execute single-threaded: the explicit per-person
    /// chronological order must reach the aggregate as one stream. Everything
    /// else is typed named parameters; no user value enters SQL text.
    async fn execute(
        &self,
        reader: &clickhouse::Client,
    ) -> Result<FunnelsResult, clickhouse::error::Error> {
        let mut query = reader.query(&self.sql);
        if self.sequential {
            query = query.with_setting("max_threads", "1");
        }
        for (name, value) in &self.parameters {
            query = query.with_setting(format!("param_{name}"), value.transport());
        }
        let rows = query.fetch_all::<FunnelRow>().await?;
        let mut counts = vec![0_u64; self.labels.len()];
        for row in rows {
            let index = row
                .step
                .checked_sub(1)
                .and_then(|step| usize::try_from(step).ok())
                .filter(|index| *index < counts.len())
                .ok_or_else(|| {
                    clickhouse::error::Error::Custom(format!(
                        "unexpected funnel step {}",
                        row.step
                    ))
                })?;
            counts[index] = row.persons;
        }
        let entry = counts[0];
        let steps = counts
            .iter()
            .enumerate()
            .map(|(index, persons)| FunnelStepResult {
                index,
                label: self.labels[index].clone(),
                persons: *persons,
                conversion_rate: (entry > 0).then(|| *persons as f64 / entry as f64),
                drop_off: if index == 0 {
                    0
                } else {
                    counts[index - 1].saturating_sub(*persons)
                },
            })
            .collect();
        Ok(FunnelsResult { steps })
    }
}

fn compile_funnels(
    insight: &Insight,
    funnels: &Funnels,
    context: CompileContext<'_>,
    identity: String,
) -> Result<CompiledFunnels, InsightError> {
    for (present, name) in [
        (insight.filter_test_accounts, "test account filtering"),
        (!insight.bots.is_include(), "bot filtering"),
        (insight.sampling.is_some(), "sampling"),
        (!funnels.exclusions.is_empty(), "funnel exclusion steps"),
        (funnels.hold_constant.is_some(), "funnel hold constant"),
        (funnels.breakdown.is_some(), "funnel breakdowns"),
        (funnels.time_to_convert, "funnel time to convert"),
        (insight.limit.is_some(), "top-N for funnels"),
    ] {
        if present {
            return Err(unsupported(name));
        }
    }
    if !(2..=26).contains(&funnels.steps.len()) {
        return Err(unsupported("funnel step count outside 2..=26"));
    }
    let mut labels = Vec::with_capacity(funnels.steps.len());
    for step in &funnels.steps {
        let FunnelStep::Event { name } = step else {
            return Err(unsupported("definition expansion"));
        };
        labels.push(name.clone());
    }
    // Elapsed-time units, not project-timezone calendar arithmetic.
    let unit_seconds = match funnels.conversion_window.unit {
        DurationUnit::Minute => 60,
        DurationUnit::Hour => 3_600,
        DurationUnit::Day => 86_400,
        DurationUnit::Week => 604_800,
        DurationUnit::Month => return Err(unsupported("calendar-month conversion windows")),
    };
    let window = u64::from(funnels.conversion_window.count) * unit_seconds;
    if window == 0 {
        return Err(unsupported("zero-length conversion window"));
    }
    let mut parameters = vec![(
        "project".to_owned(),
        Parameter::String(context.project_id.to_owned()),
    )];
    if matches!(insight.date_range, DateRange::Relative { .. }) {
        parameters.push((
            "timezone".to_owned(),
            Parameter::String(context.timezone.to_owned()),
        ));
    }
    let DateWindows { since, until, .. } = date_windows(
        &insight.date_range,
        context.now,
        false,
        &mut parameters,
    )?;
    let conditions = labels
        .iter()
        .enumerate()
        .map(|(index, label)| {
            parameters.push((format!("step_{index}"), Parameter::String(label.clone())));
            format!("event = {{step_{index}:String}}")
        })
        .collect::<Vec<_>>();
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let source = Source::events().render();
    let sequential = matches!(funnels.order, FunnelOrder::Ordered | FunnelOrder::Strict);
    // windowFunnel's window includes its upper bound, so pass one second less
    // to make the documented half-open [entry, entry + W) exact at the
    // whole-second resolution events are compared at. The unordered matcher
    // compares with its own exclusive bound and needs the full window.
    let window = if sequential {
        window.saturating_sub(1)
    } else {
        window
    };
    parameters.push(("funnel_window".to_owned(), Parameter::UInt64(window)));
    let sql = match funnels.order {
        FunnelOrder::Ordered | FunnelOrder::Strict => {
            let mode = match funnels.order {
                FunnelOrder::Ordered => "",
                FunnelOrder::Strict => ", 'strict'",
                FunnelOrder::Unordered => unreachable!(),
            };
            let conditions = conditions.join(", ");
            let rows = format!(
                "SELECT {identity} AS person, toDateTime(ts) AS funnel_ts, uuid, event\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}\nORDER BY person, funnel_ts, uuid"
            );
            format!(
                "SELECT toUInt32(step) AS step, count() AS persons\nFROM (\nSELECT person, windowFunnel({{funnel_window:UInt64}}{mode})(funnel_ts, {conditions}) AS level\nFROM (\n{rows}\n)\nGROUP BY person\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY step\nORDER BY step"
            )
        }
        FunnelOrder::Unordered => {
            let count = labels.len();
            let rows = format!(
                "SELECT {identity} AS person, toUnixTimestamp(toDateTime(ts)) AS step_ts, event\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}"
            );
            let arrays = conditions
                .iter()
                .enumerate()
                .map(|(index, condition)| {
                    format!("arraySort(groupArrayIf(step_ts, {condition})) AS t{index}")
                })
                .collect::<Vec<_>>()
                .join(", ");
            let timestamps = (0..count)
                .map(|index| format!("t{index}"))
                .collect::<Vec<_>>();
            let timestamps = timestamps.join(", ");
            // Alias the step arrays in a wrapper so arrayConcat reads columns,
            // never recursively substituted aliases of its own SELECT.
            let grouped = format!(
                "SELECT person, {arrays}\nFROM (\n{rows}\n)\nGROUP BY person"
            );
            let grouped = format!(
                "SELECT person, {timestamps}, arrayConcat({timestamps}) AS candidates\nFROM (\n{grouped}\n)"
            );
            let checks = (0..count)
                .map(|index| {
                    format!(
                        "arrayExists(x -> x >= candidate AND x < candidate + {{funnel_window:UInt64}}, t{index}) AS b{index}"
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            let expanded = format!(
                "SELECT person, candidate, {timestamps}, {checks}\nFROM (\n{grouped}\n)\nARRAY JOIN candidates AS candidate"
            );
            let mut level = format!("b{}", count - 1);
            for index in (1..count - 1).rev() {
                level = format!("if(b{index} = 0, 0, 1 + {level})");
            }
            let level = format!("if(b0 = 0, 0, 1 + {level})");
            format!(
                "SELECT toUInt32(step) AS step, count() AS persons\nFROM (\nSELECT person, toUInt8(max({level})) AS level\nFROM (\n{expanded}\n)\nGROUP BY person\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY step\nORDER BY step"
            )
        }
    };
    Ok(CompiledFunnels {
        sql,
        parameters,
        labels,
        sequential,
    })
}
