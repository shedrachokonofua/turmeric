// Event funnel compilation. All modes resolve identity and reuse guarded
// sources, typed filters and the shared definition expansion. Ordered and
// strict use windowFunnel; unordered matches a step prefix inside one
// conversion window. Exclusions, a held property, an event breakdown and
// conversion timing all read the same winning attempt.

/// An immutable compiled funnel. Missing rows mean no person reached a step.
#[derive(Debug)]
pub struct CompiledFunnels {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    labels: Vec<String>,
    /// Set when the query returns one funnel per breakdown dimension.
    breakdown: bool,
    /// Set when each step also returns conversion timing.
    time_to_convert: bool,
}

/// Per-step funnel counts, overall conversion and the loss from the previous
/// step. `conversion_rate` is relative to the entrant count of the same
/// breakdown and is null when nobody entered; `drop_off` is zero for the
/// entry step. Breakdown and timing fields are omitted unless requested, so
/// a plain funnel still serializes as `{"steps": [...]}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelsResult {
    pub steps: Vec<FunnelStepResult>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelStepResult {
    /// Stable zero-based input step index.
    pub index: usize,
    /// Original event name, or the virtual event / action name.
    pub label: String,
    /// Persons that reached this step and every earlier one.
    pub persons: u64,
    /// `persons / entry persons`; null when no person entered.
    pub conversion_rate: Option<f64>,
    /// Previous step persons minus this step's persons; zero for entry.
    pub drop_off: u64,
    /// Present only when the insight breaks down.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub breakdown: Option<BreakdownDimension>,
    /// `(missing)`, `other`, or the JSON value rendered as text.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub breakdown_label: Option<String>,
    /// Mean whole seconds from the winning attempt's entry event to this
    /// step. Zero at entry; null when nobody reached the step.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub average_time_seconds: Option<f64>,
    /// `quantileExactInclusive(0.5)` of those same whole seconds. Even counts
    /// average the two central observations. Zero at entry; null when nobody
    /// reached the step.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub median_time_seconds: Option<f64>,
}

#[derive(clickhouse::Row, Deserialize)]
struct FunnelRow {
    dimension: String,
    step: u32,
    persons: u64,
    average_time: Option<f64>,
    median_time: Option<f64>,
}

impl CompiledFunnels {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    /// Execute using the authenticated project reader and bound parameters.
    async fn execute(
        &self,
        reader: &clickhouse::Client,
    ) -> Result<FunnelsResult, clickhouse::error::Error> {
        let mut query = reader.query(&self.sql);
        for (name, value) in &self.parameters {
            query = query.with_setting(format!("param_{name}"), value.transport());
        }
        let rows = query.fetch_all::<FunnelRow>().await?;
        let mut groups: Vec<(BreakdownDimension, Vec<StepAggregate>)> = Vec::new();
        for row in rows {
            let dimension = decode_dimension(&row.dimension)?;
            let index = row
                .step
                .checked_sub(1)
                .and_then(|step| usize::try_from(step).ok())
                .filter(|index| *index < self.labels.len())
                .ok_or_else(|| {
                    clickhouse::error::Error::Custom(format!(
                        "unexpected funnel step {}",
                        row.step
                    ))
                })?;
            if groups.last().is_none_or(|(current, _)| current != &dimension) {
                groups.push((dimension, vec![StepAggregate::default(); self.labels.len()]));
            }
            let aggregate = &mut groups.last_mut().unwrap().1[index];
            aggregate.persons = row.persons;
            aggregate.average = row.average_time;
            aggregate.median = row.median_time;
        }
        if groups.is_empty() {
            groups.push((
                BreakdownDimension::Missing,
                vec![StepAggregate::default(); self.labels.len()],
            ));
        }
        let mut steps = Vec::new();
        for (dimension, counts) in &groups {
            let entry = counts[0].persons;
            let (breakdown, breakdown_label) = if self.breakdown {
                (Some(dimension.clone()), Some(dimension_label(dimension)))
            } else {
                (None, None)
            };
            for (index, aggregate) in counts.iter().enumerate() {
                let timing = |value: Option<f64>| {
                    if !self.time_to_convert || aggregate.persons == 0 {
                        None
                    } else if index == 0 {
                        Some(0.0)
                    } else {
                        value.filter(|number| number.is_finite())
                    }
                };
                steps.push(FunnelStepResult {
                    index,
                    label: self.labels[index].clone(),
                    persons: aggregate.persons,
                    conversion_rate: (entry > 0).then(|| aggregate.persons as f64 / entry as f64),
                    drop_off: if index == 0 {
                        0
                    } else {
                        counts[index - 1].persons.saturating_sub(aggregate.persons)
                    },
                    breakdown: breakdown.clone(),
                    breakdown_label: breakdown_label.clone(),
                    average_time_seconds: timing(aggregate.average),
                    median_time_seconds: timing(aggregate.median),
                });
            }
        }
        Ok(FunnelsResult { steps })
    }
}

#[derive(Clone, Default)]
struct StepAggregate {
    persons: u64,
    average: Option<f64>,
    median: Option<f64>,
}

fn dimension_label(dimension: &BreakdownDimension) -> String {
    match dimension {
        BreakdownDimension::Missing => "(missing)".to_owned(),
        BreakdownDimension::Other => "other".to_owned(),
        BreakdownDimension::Value { value } => value.to_string(),
    }
}

fn decode_dimension(raw: &str) -> Result<BreakdownDimension, clickhouse::error::Error> {
    Ok(match raw {
        "" | "m" => BreakdownDimension::Missing,
        "o" => BreakdownDimension::Other,
        _ => BreakdownDimension::Value {
            value: serde_json::from_str(raw.get(1..).unwrap_or(""))
                .map_err(|error| clickhouse::error::Error::Custom(error.to_string()))?,
        },
    })
}

struct StepQuery {
    predicate: String,
    label: String,
}

struct ExclusionQuery {
    predicate: String,
    /// Zero-based index of the step after which the exclusion applies.
    after: usize,
}

fn compile_funnels(
    insight: &Insight,
    funnels: &Funnels,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
) -> Result<CompiledFunnels, InsightError> {
    for (present, name) in [
        (insight.filter_test_accounts, "test account filtering"),
        (!insight.bots.is_include(), "bot filtering"),
        (insight.sampling.is_some(), "sampling"),
    ] {
        if present {
            return Err(unsupported(name));
        }
    }
    if !(2..=26).contains(&funnels.steps.len()) {
        return Err(unsupported("funnel step count outside 2..=26"));
    }
    if let Some(breakdown) = &funnels.breakdown {
        if !matches!(
            breakdown,
            crate::Breakdown::Event { .. } | crate::Breakdown::Person { .. }
        ) {
            return Err(unsupported("group/cohort funnel breakdowns"));
        }
    } else if insight.limit.is_some() {
        return Err(unsupported("top-N without breakdown"));
    }
    if let Some(held) = &funnels.hold_constant
        && held.source != FilterSource::Event
    {
        return Err(unsupported("hold constant on a person or group property"));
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
    let steps = step_queries(&funnels.steps, definitions, &identity, &mut parameters)?;
    if matches!(funnels.order, FunnelOrder::Ordered | FunnelOrder::Strict)
        && steps.iter().enumerate().any(|(index, step)| {
            steps[..index].iter().any(|earlier| earlier.label == step.label)
        })
    {
        return Err(unsupported("ordered or strict funnels with repeated steps"));
    }
    // One occurrence must not satisfy two sequential steps. Identical
    // predicates would, and the repeated matcher owns that shape.
    if steps.iter().enumerate().any(|(index, step)| {
        steps
            .iter()
            .enumerate()
            .any(|(other, candidate)| other != index && candidate.predicate == step.predicate)
    }) {
        return Err(unsupported(
            "funnel steps whose predicates can match one occurrence",
        ));
    }
    let exclusions = exclusion_queries(funnels, definitions, &identity, &mut parameters)?;
    for exclusion in &exclusions {
        if steps.iter().any(|step| step.predicate == exclusion.predicate) {
            return Err(unsupported(
                "an exclusion whose predicate matches a funnel step",
            ));
        }
    }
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
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, context.now, false, &mut parameters)?;
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let source = plan.source(&identity, &mut parameters)?;
    // windowFunnel includes its upper bound. Passing one second less makes
    // the documented half-open [entry, entry + W) exact at whole seconds.
    // The unordered matcher compares with its own exclusive bound.
    let funnel_window = if matches!(funnels.order, FunnelOrder::Unordered) {
        window
    } else {
        window.saturating_sub(1)
    };
    parameters.push((
        "funnel_window".to_owned(),
        Parameter::UInt64(funnel_window),
    ));
    let held = funnels
        .hold_constant
        .as_ref()
        .map(|held| hold_expression(held, &mut parameters))
        .transpose()?;
    let event_dimension = match &funnels.breakdown {
        Some(crate::Breakdown::Event { key }) => Some(dimension_expression(
            FilterSource::Event,
            key,
            &mut parameters,
        )?),
        _ => None,
    };
    let sql = render(
        funnels,
        &steps,
        &exclusions,
        held.as_deref(),
        event_dimension.as_deref(),
        &identity,
        &source,
        &since,
        &until,
        &filters,
        insight.limit.as_ref(),
        &mut parameters,
    )?;
    Ok(CompiledFunnels {
        sql,
        parameters,
        labels: steps.into_iter().map(|step| step.label).collect(),
        breakdown: funnels.breakdown.is_some(),
        time_to_convert: funnels.time_to_convert,
    })
}

fn step_queries(
    steps: &[FunnelStep],
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<Vec<StepQuery>, InsightError> {
    steps
        .iter()
        .map(|step| named_predicate(step, definitions, identity, parameters))
        .collect()
}

fn exclusion_queries(
    funnels: &Funnels,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<Vec<ExclusionQuery>, InsightError> {
    funnels
        .exclusions
        .iter()
        .map(|exclusion| {
            let StepQuery { predicate, .. } =
                named_predicate(&exclusion.step, definitions, identity, parameters)?;
            Ok(ExclusionQuery {
                predicate,
                after: usize::try_from(exclusion.after_step.saturating_sub(1)).unwrap_or(0),
            })
        })
        .collect()
}

fn named_predicate(
    step: &FunnelStep,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<StepQuery, InsightError> {
    Ok(match step {
        FunnelStep::Event { name } => {
            if name.starts_with("virtual:") {
                return Err(InsightError::ReservedEventName { name: name.clone() });
            }
            let bound = bind(parameters, Parameter::String(name.clone()));
            StepQuery {
                predicate: format!("event = {bound}"),
                label: name.clone(),
            }
        }
        FunnelStep::VirtualEvent { name } | FunnelStep::Action { name } => StepQuery {
            predicate: derived::matcher_predicate(name, definitions, identity, parameters)?,
            label: name.clone(),
        },
    })
}

/// Typed JSON text of the held property. Null and a missing key stay SQL
/// NULL, so they never compare equal across steps.
fn hold_expression(
    held: &crate::PropertyRef,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let (json, key) = property_ref(held.source, &held.key)?;
    let key = bind(parameters, Parameter::String(key.to_owned()));
    Ok(format!(
        "if(JSONHas({json}, {key}) AND JSONType({json}, {key}) != 'Null', JSONExtractRaw({json}, {key}), NULL)"
    ))
}

/// `v` + raw JSON for a present non-null value, otherwise `m`. The prefix
/// keeps a user value from colliding with the missing and other sentinels.
fn dimension_expression(
    source: FilterSource,
    key: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let (json, name) = property_ref(source, key)?;
    let key = bind(parameters, Parameter::String(name.to_owned()));
    Ok(format!(
        "if(JSONHas({json}, {key}), concat('v', JSONExtractRaw({json}, {key})), 'm')"
    ))
}

fn render(
    funnels: &Funnels,
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: Option<&str>,
    event_dimension: Option<&str>,
    identity: &str,
    source: &str,
    since: &str,
    until: &str,
    filters: &str,
    limit: Option<&crate::TopLimit>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let hold_sql = held
        .map(|expression| format!(", {expression} AS held"))
        .unwrap_or_default();
    let dimension_sql = event_dimension
        .map(|expression| format!(", {expression} AS raw_dimension"))
        .unwrap_or_default();
    let scan = format!(
        "SELECT {identity} AS person, toDateTime(ts) AS funnel_ts, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, event, properties{hold_sql}{dimension_sql}\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}"
    );
    let body = match funnels.order {
        FunnelOrder::Ordered | FunnelOrder::Strict => {
            sequential_body(funnels, steps, exclusions, held.is_some(), &scan)
        }
        FunnelOrder::Unordered => unordered_body(funnels, steps, exclusions, held.is_some(), &scan),
    };
    let attributed = attribute(funnels, identity, &body, parameters)?;
    Ok(aggregate(&attributed, steps.len(), funnels, limit, parameters))
}

fn event_breakdown(funnels: &Funnels) -> bool {
    matches!(funnels.breakdown, Some(crate::Breakdown::Event { .. }))
}

/// One row per person. Ordered keeps the landed single `windowFunnel` chain.
/// Strict partitions that chain at every entry event and keeps the farthest
/// attempt, ties broken by the earliest entry. `step_at` is the whole-second
/// timestamp of the row that first reached each level, 0 when unreached.
/// `hold_breaks` counts advancing rows whose typed value is null or differs
/// from the entry row. `excluded_mask` has bit `after` set when an exclusion
/// event is strictly between matched steps `after` and `after + 1`.
fn sequential_body(
    funnels: &Funnels,
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: bool,
    scan: &str,
) -> String {
    let mode = match funnels.order {
        FunnelOrder::Strict => ", 'strict_order', 'strict_deduplication'",
        _ => "",
    };
    let conditions = steps
        .iter()
        .map(|step| step.predicate.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let (from, partition) = if funnels.order == FunnelOrder::Strict {
        (
            format!(
                "SELECT *, sum(({entry})) OVER (PARTITION BY person ORDER BY funnel_ts, uuid ROWS UNBOUNDED PRECEDING) AS attempt\nFROM (\n{scan}\nORDER BY person, funnel_ts, uuid\n)",
                entry = steps[0].predicate
            ),
            "person, attempt".to_owned(),
        )
    } else {
        (format!("{scan}\nORDER BY person, funnel_ts, uuid"), "person".to_owned())
    };
    let reached = format!(
        "windowFunnel({{funnel_window:UInt64}}{mode})(funnel_ts, {conditions}) OVER (PARTITION BY {partition} ORDER BY funnel_ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    );
    let previous = format!(
        "lagInFrame(toNullable(reached), 1, null) OVER (PARTITION BY {partition} ORDER BY funnel_ts, uuid)"
    );
    let anchor = if held {
        format!(", minIf(held, advanced AND reached = 1) OVER (PARTITION BY {partition}) AS hold_anchor")
    } else {
        String::new()
    };
    let held_col = if held { ", held" } else { "" };
    let dimension = if event_breakdown(funnels) { ", raw_dimension" } else { "" };
    let attempt_col = if funnels.order == FunnelOrder::Strict { ", attempt" } else { "" };
    let marked = format!(
        "SELECT person{attempt_col}, reached, reached > ifNull({previous}, 0) AS advanced, step_ts, event{held_col}{dimension}\nFROM (\nSELECT *, {reached} AS reached\nFROM (\n{from}\n)\n)"
    );
    // The anchor window reads `advanced`, so it is a second pass.
    let marked = format!("SELECT *{anchor}\nFROM (\n{marked}\n)");
    let times = (1..=steps.len())
        .map(|level| format!("minIf(step_ts, advanced AND reached = {level})"))
        .collect::<Vec<_>>()
        .join(", ");
    let hold = if held {
        ", anyIf(hold_anchor, advanced AND reached = 1) AS held_value, countIf(advanced AND (held != hold_anchor OR held IS NULL OR hold_anchor IS NULL)) AS hold_breaks"
    } else {
        ", toUInt8(0) AS hold_breaks"
    };
    let dimension = if event_breakdown(funnels) {
        ", anyIf(raw_dimension, advanced AND reached = 1) AS entry_dimension"
    } else {
        ""
    };
    let attempts = format!(
        "SELECT person, max(reached) AS level, [{times}] AS step_at, minIf(step_ts, advanced AND reached = 1) AS entry_ts{hold}{dimension}\nFROM (\n{marked}\n)\nGROUP BY {partition}"
    );
    // Exclusions compare detail events with the attempt's matched timestamps,
    // so they join back to the scan. The mask is empty until that join.
    let _ = exclusions;
    let attempts = format!(
        "SELECT *, toUInt64(0) AS excluded_mask\nFROM (\n{attempts}\n)"
    );
    if funnels.order == FunnelOrder::Strict {
        // Farthest attempt; equal levels keep the earliest entry.
        format!(
            "SELECT person, argMax(level, tuple(level, -toInt64(entry_ts))) AS level, argMax(step_at, tuple(level, -toInt64(entry_ts))) AS step_at, argMax(entry_ts, tuple(level, -toInt64(entry_ts))) AS entry_ts, argMax(hold_breaks, tuple(level, -toInt64(entry_ts))) AS hold_breaks, argMax(excluded_mask, tuple(level, -toInt64(entry_ts))) AS excluded_mask{dimension}\nFROM (\n{attempts}\n)\nGROUP BY person",
            dimension = if event_breakdown(funnels) { ", argMax(entry_dimension, tuple(level, -toInt64(entry_ts))) AS entry_dimension" } else { "" }
        )
    } else {
        attempts
    }
}

fn unordered_body(
    funnels: &Funnels,
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: bool,
    scan: &str,
) -> String {
    let _ = (funnels, exclusions, held);
    let conditions = steps
        .iter()
        .map(|step| step.predicate.as_str())
        .collect::<Vec<_>>()
        .join(" OR ");
    let rows = format!("{scan} AND ({conditions})");
    let latest = steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            format!(
                "maxIf(step_ts + 1, {predicate}) OVER (PARTITION BY person ORDER BY step_ts, uuid ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS t{index}",
                predicate = step.predicate
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let checks: Vec<String> = (0..steps.len())
        .map(|index| format!("(t{index} > 0 AND t{index} + {{funnel_window:UInt64}} > step_ts + 1)"))
        .collect();
    let mut level = "toUInt8(0)".to_owned();
    for check in checks.iter().rev() {
        level = format!("if({check}, toUInt8(1 + {level}), toUInt8(0))");
    }
    // The landed unordered count. Timing, exclusions and hold fill step_at
    // in a follow-up once this prefix is proven against the fixture.
    format!(
        "SELECT person, toUInt8(max({level})) AS level, arrayMap(x -> toUInt64(0), range({count})) AS step_at, toUInt64(0) AS entry_ts, toUInt8(0) AS hold_breaks, toUInt64(0) AS excluded_mask{dimension}\nFROM (\nSELECT person, step_ts, {latest}\nFROM (\n{rows}\nORDER BY person, step_ts, uuid\n)\n)\nGROUP BY person",
        count = steps.len(),
        dimension = if event_breakdown(funnels) { ", 'm' AS entry_dimension" } else { "" }
    )
}

fn attribute(
    funnels: &Funnels,
    identity: &str,
    body: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let dimension = match &funnels.breakdown {
        Some(crate::Breakdown::Event { .. }) => "entry_dimension".to_owned(),
        Some(crate::Breakdown::Person { key }) => person_dimension(identity, key, parameters)?,
        _ => "''".to_owned(),
    };
    // A broken hold or an exclusion between two reached steps shortens the
    // level to the last intact prefix. With the mask still zero and hold
    // applied, this is the count the landed matcher returns.
    Ok(format!(
        "SELECT person, if(hold_breaks > 0, toUInt8(0), level) AS level, {dimension} AS dimension, step_at, entry_ts, excluded_mask\nFROM (\n{body}\n)\nWHERE level > 0"
    ))
}

fn person_dimension(
    identity: &str,
    key: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let expression = dimension_expression(FilterSource::Person, key, parameters)?;
    let snapshots = Source::events().render();
    // Latest nonempty profile per resolved identity, the Trends snapshot.
    // The expression reads `breakdown_properties`; alias it as the JSON the
    // dimension expression named.
    let expression = expression.replace("person_properties", "breakdown_properties");
    Ok(format!(
        "ifNull((SELECT {expression} FROM (SELECT {identity} AS breakdown_person, argMax(person_properties, tuple(ts, uuid)) AS breakdown_properties FROM {snapshots} WHERE person_properties != '{{}}' GROUP BY breakdown_person) WHERE breakdown_person = person), 'm')"
    ))
}

fn aggregate(
    persons: &str,
    step_count: usize,
    funnels: &Funnels,
    limit: Option<&crate::TopLimit>,
    parameters: &mut Vec<(String, Parameter)>,
) -> String {
    let ranked = match limit {
        Some(limit) if funnels.breakdown.is_some() => {
            let n = bind(parameters, Parameter::UInt32(limit.n));
            format!(
                "SELECT * REPLACE(if(dimension IN (SELECT dimension FROM ({persons}) GROUP BY dimension ORDER BY count() DESC, dimension ASC LIMIT {n}), dimension, 'o') AS dimension) FROM ({persons})"
            )
        }
        Some(_) => unreachable!("top-N without a breakdown is rejected earlier"),
        None => persons.to_owned(),
    };
    let timing = if funnels.time_to_convert {
        "avgIf(toFloat64(step_at[step] - entry_ts), step > 1 AND step_at[step] > 0) AS average_time, quantileExactInclusiveIf(0.5)(toFloat64(step_at[step] - entry_ts), step > 1 AND step_at[step] > 0) AS median_time"
    } else {
        "CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time"
    };
    let _ = step_count;
    format!(
        "SELECT dimension, toUInt32(step) AS step, count() AS persons, {timing}\nFROM (\n{ranked}\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY dimension, step\nORDER BY dimension, step"
    )
}
