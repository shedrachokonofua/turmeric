// Event funnel compilation. All modes resolve identity and reuse guarded
// sources, typed filters and the shared definition expansion. Ordered assigns
// each sequential position a distinct physical occurrence: one window per
// level takes the latest prior completion of the previous level, every
// occurrence fills every position it can extend from the chains as they stood
// before it, and it also opens its own entry. Repeated and overlapping steps
// therefore need distinct occurrences, while unrelated and intervening events
// do not break a chain. Strict matches a contiguous run of each person's
// canonical history: level k is live at a row when the previous k-1 rows match
// steps 1..=k-1 and the row matches step k inside that attempt's entry window,
// so repeated and overlapping steps work and one event fills one position. The
// state is one chain flag per level, read through `lagInFrame`; the detailed
// path keeps only the winning row's last step-count values in its aggregate,
// so no per-person event history is buffered.
// Unordered matches a step prefix inside one conversion window.
// Exclusions, a held property, an event breakdown and conversion timing read
// the same winning attempt.
//
// A funnel without those options keeps the aggregate shape of its mode: plain
// ordered keeps one window per level, plain strict the same level ends as the
// option path, and plain unordered its running-prefix matcher. Rows are
// ordered by whole second, then step index, then UUID, the equal-time order
// all matching shares, and that order also locates the winning attempt:
// ordered keeps the earliest completion of the farthest chain, strict the
// farthest level and, on a tie, the earliest entry, and unordered its
// earliest-end window. Exclusions, the held value, attribution and timing all
// read those located events.
//
// Unordered does not collect an unordered timestamp array. Each step keeps a
// per-person running latest timestamp (`maxIf` of `step_ts + 1` over rows
// from the start of the person through the current row), and the prefix at
// the current event is how many of those latest timestamps still satisfy
// `t + window > step_ts + 1` (docs/spec.md §11).

/// Most step entries one funnel result may hold: dimensions times steps. The
/// query asks ClickHouse for one row past this, and the executor refuses a
/// larger breakdown before expanding it. A top-N `limit` folds the remainder.
const MAX_RESULT_ENTRIES: u64 = 100_000;

fn too_large() -> clickhouse::error::Error {
    clickhouse::error::Error::Custom(format!(
        "funnel result exceeds {MAX_RESULT_ENTRIES} step entries; add a top-N limit"
    ))
}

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
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
}

/// Conversion timing for one step. The field is absent when the insight did
/// not request `time_to_convert`; when requested it is an explicit null for a
/// step nobody reached and a number of whole seconds otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum FunnelTiming {
    /// The insight did not request conversion timing.
    #[default]
    Unspecified,
    /// Requested, but no person reached the step.
    Missing,
    Seconds(f64),
}

impl FunnelTiming {
    /// The number when the step was timed.
    pub fn seconds(self) -> Option<f64> {
        match self {
            Self::Seconds(value) => Some(value),
            Self::Unspecified | Self::Missing => None,
        }
    }

    fn is_unspecified(&self) -> bool {
        matches!(self, Self::Unspecified)
    }
}

impl Serialize for FunnelTiming {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Seconds(value) => serializer.serialize_f64(*value),
            Self::Unspecified | Self::Missing => serializer.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for FunnelTiming {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Option::<f64>::deserialize(deserializer)
            .map(|value| value.map_or(Self::Missing, Self::Seconds))
    }
}

/// Per-step funnel counts, overall conversion and the loss from the previous
/// step. `conversion_rate` is relative to the entrant count of the same
/// breakdown and is null when nobody entered; `drop_off` is zero for the
/// entry step. Breakdown and timing fields are omitted unless requested, so
/// a plain funnel still serializes as `{"steps": [...]}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FunnelsResult {
    pub steps: Vec<FunnelStepResult>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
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
    /// Mean whole seconds from the winning attempt's entry to this step.
    /// Ordered and strict funnels measure from matched step 1, so their entry
    /// step is zero; an unordered funnel measures from its earliest matched
    /// occurrence in the winning window.
    #[serde(skip_serializing_if = "FunnelTiming::is_unspecified", default)]
    pub average_time_seconds: FunnelTiming,
    /// `quantileExactInclusive(0.5)` of the same whole seconds. With an even
    /// count this averages the two central observations.
    #[serde(skip_serializing_if = "FunnelTiming::is_unspecified", default)]
    pub median_time_seconds: FunnelTiming,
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
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<(FunnelsResult, Option<u64>), clickhouse::error::Error> {
        // One row past the bound is enough to prove the result too large, so
        // the client never materializes more than that. The query is read-only
        // for the project reader, so the bound is a trailing LIMIT, not a setting.
        let bounded = format!("{} LIMIT {}", self.sql, MAX_RESULT_ENTRIES + 1);
        let sql = guarded_sql(&bounded, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let mut query = reader.query(&sql);
        for (name, value) in &self.parameters {
            query = query.with_setting(format!("param_{name}"), value.transport());
        }
        let mut steps = Vec::new();
        let mut open: Option<(BreakdownDimension, Vec<StepAggregate>)> = None;
        let mut groups: u64 = 0;
        let sampling = self.sampling.clone();
        let mut charge = Charge::new(budget, "{\"steps\":[", &sampling_suffix(&sampling));
        let read_rows = for_each_row(query, lease_guarded, |row: FunnelRow| {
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
            let starts = open
                .as_ref()
                .is_none_or(|(current, _)| current != &dimension);
            if starts {
                // Charge the group that just finished before keeping another
                // dimension. Expansion clones the dimension into every step, so
                // the charge has to happen here rather than after all groups.
                if let Some((done, counts)) = open.take() {
                    emit_funnel_group(
                        &mut charge,
                        &mut steps,
                        self,
                        &sampling,
                        true,
                        &done,
                        &counts,
                    )?;
                }
                if (groups + 1).saturating_mul(self.labels.len() as u64) > MAX_RESULT_ENTRIES {
                    return Err(too_large());
                }
                groups += 1;
                open = Some((
                    dimension,
                    vec![StepAggregate::default(); self.labels.len()],
                ));
            }
            let aggregate = &mut open.as_mut().unwrap().1[index];
            aggregate.persons = row.persons;
            aggregate.average = row.average_time;
            aggregate.median = row.median_time;
            Ok(())
        })
        .await?;
        if let Some((done, counts)) = open.take() {
            emit_funnel_group(
                &mut charge,
                &mut steps,
                self,
                &sampling,
                true,
                &done,
                &counts,
            )?;
        } else if groups == 0 {
            let counts = vec![StepAggregate::default(); self.labels.len()];
            emit_funnel_group(
                &mut charge,
                &mut steps,
                self,
                &sampling,
                false,
                &BreakdownDimension::Missing,
                &counts,
            )?;
        }
        Ok((FunnelsResult { steps, sampling }, read_rows))
    }
}
fn emit_funnel_group(
    charge: &mut Charge,
    steps: &mut Vec<FunnelStepResult>,
    funnel: &CompiledFunnels,
    sampling: &Option<crate::SamplingEstimate>,
    observed: bool,
    dimension: &BreakdownDimension,
    counts: &[StepAggregate],
) -> Result<(), clickhouse::error::Error> {
    let entry = counts.first().map(|count| count.persons).unwrap_or(0);
    let (breakdown, breakdown_label) = if funnel.breakdown && observed {
        (Some(dimension.clone()), Some(dimension_label(dimension)))
    } else {
        (None, None)
    };
    for (index, aggregate) in counts.iter().enumerate() {
        let timing = |value: Option<f64>| {
            if !funnel.time_to_convert {
                FunnelTiming::Unspecified
            } else if aggregate.persons == 0 {
                FunnelTiming::Missing
            } else {
                value
                    .filter(|number| number.is_finite())
                    .map_or(FunnelTiming::Missing, FunnelTiming::Seconds)
            }
        };
        let mut persons = aggregate.persons;
        let mut drop_off = if index == 0 {
            0
        } else {
            counts[index - 1]
                .persons
                .saturating_sub(aggregate.persons)
        };
        if let Some(sampling) = sampling {
            persons = sampling.scale_count(persons);
            drop_off = sampling.scale_count(drop_off);
        }
        let step = FunnelStepResult {
            index,
            label: funnel.labels[index].clone(),
            persons,
            conversion_rate: (entry > 0).then(|| aggregate.persons as f64 / entry as f64),
            drop_off,
            breakdown: breakdown.clone(),
            breakdown_label: breakdown_label.clone(),
            average_time_seconds: timing(aggregate.average),
            median_time_seconds: timing(aggregate.median),
        };
        // Scale first: the capped JSON is the number the job stores. The step
        // is not kept when it does not fit, so later steps are not cloned.
        charge.charge(&step)?;
        steps.push(step);
    }
    Ok(())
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

#[cfg(test)]
mod expansion_tests {
    use super::*;
    use crate::is_result_too_large;
    use serde_json::json;

    #[test]
    fn a_funnel_stops_expanding_when_the_next_step_does_not_fit() {
        let dimension = "y".repeat(8 * 1024);
        let funnel = CompiledFunnels {
            sql: String::new(),
            parameters: Vec::new(),
            labels: vec!["A".into(), "B".into()],
            breakdown: true,
            time_to_convert: false,
            sampling: None,
            binding: crate::capability::ReadPlan::project("project-a")
                .expect("project plan")
                .binding(),
        };
        let counts = vec![
            StepAggregate {
                persons: 4,
                average: None,
                median: None,
            },
            StepAggregate {
                persons: 2,
                average: None,
                median: None,
            },
        ];
        let mut steps = Vec::new();
        let mut charge = Charge::new(Some(ResultBudget::job()), "{\"steps\":[", "]}");
        let mut groups = 0_u32;
        let error = loop {
            if let Err(error) = emit_funnel_group(
                &mut charge,
                &mut steps,
                &funnel,
                &None,
                true,
                &BreakdownDimension::Value {
                    value: json!(dimension),
                },
                &counts,
            ) {
                break error;
            }
            groups += 1;
            assert!(groups < 100, "expansion did not stop");
        };
        assert!(is_result_too_large(&error), "{error:?}");
        let kept: usize = steps
            .iter()
            .map(|step| step.breakdown_label.as_ref().map(|label| label.len()).unwrap_or(0))
            .sum();
        assert!(kept <= ResultBudget::job().limit());
        assert!(steps.len() < (groups as usize + 1) * funnel.labels.len());
        assert!(steps.len() > groups as usize * funnel.labels.len());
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

/// One raw-event matcher of a step or exclusion. The filters are ANDed.
struct MatcherConstraint {
    event: String,
    filters: Vec<crate::PropertyFilter>,
}

struct StepQuery {
    predicate: String,
    label: String,
    matchers: Vec<MatcherConstraint>,
}

struct ExclusionQuery {
    predicate: String,
    matchers: Vec<MatcherConstraint>,
    /// Zero-based index of the step the exclusion follows.
    after: usize,
}

fn compile_funnels(
    insight: &Insight,
    funnels: &Funnels,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledFunnels, InsightError> {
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
    let steps = step_queries(&funnels.steps, definitions, &identity, &mut parameters, read)?;
    let exclusions = exclusion_queries(funnels, definitions, &identity, &mut parameters, read)?;
    // An exclusion is accepted only when each of its matchers is provably
    // disjoint from every step matcher on the same raw event (see
    // `filter_overlap`). Any other pair could share one occurrence, so the
    // funnel is rejected rather than guessed.
    for exclusion in &exclusions {
        if steps
            .iter()
            .any(|step| can_share_occurrence(&step.matchers, &exclusion.matchers))
        {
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
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    let filters = predicates(
        &insight.filters,
        &identity,
        insight.sampling.as_ref(),
        read,
        &mut parameters,
    )?;
    let audience = audience(
        insight,
        context.test_account_filters,
        &identity,
        insight.sampling.as_ref(),
        read,
        &mut parameters,
    )?;
    let filters = format!("{filters}{audience}");
    let source = plan.source(
        &identity,
        &mut parameters,
        insight.sampling.as_ref(),
        read,
    )?;
    // Strict's landed chain adds the missing second back (`< entry + W + 1`
    // against `W - 1`), while ordered and unordered compare an exclusive
    // bound at the full window. Every mode therefore uses the documented
    // half-open [entry, entry + W) at whole seconds.
    let funnel_window = if matches!(funnels.order, FunnelOrder::Strict) {
        window.saturating_sub(1)
    } else {
        window
    };
    parameters.push((
        "funnel_window".to_owned(),
        Parameter::UInt64(funnel_window),
    ));
    let held = funnels
        .hold_constant
        .as_ref()
        .map(|held| hold_columns(held, &mut parameters, read))
        .transpose()?;
    let event_dimension = match &funnels.breakdown {
        Some(crate::Breakdown::Event { key }) => {
            Some(json_dimension(FilterSource::Event, key, &mut parameters, read)?)
        }
        _ => None,
    };
    let detailed = !exclusions.is_empty()
        || held.is_some()
        || funnels.breakdown.is_some()
        || funnels.time_to_convert;
    let sql_ctx = FunnelSqlCtx {
        funnels,
        steps: &steps,
        identity: &identity,
        source: &source,
        since: &since,
        until: &until,
        filters: &filters,
        read,
    };
    let sql = if detailed {
        detailed_sql(
            &sql_ctx,
            &exclusions,
            held.as_deref(),
            event_dimension.as_deref(),
            insight.limit.as_ref(),
            insight.sampling.as_ref(),
            &mut parameters,
        )?
    } else {
        fast_sql(&sql_ctx)
    };
    Ok(CompiledFunnels {
        sql,
        parameters,
        labels: steps.into_iter().map(|step| step.label).collect(),
        breakdown: funnels.breakdown.is_some(),
        time_to_convert: funnels.time_to_convert,
        sampling: crate::SamplingEstimate::from_request(insight.sampling.as_ref()),
        binding: read.binding(),
    })
}

fn step_queries(
    steps: &[FunnelStep],
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<Vec<StepQuery>, InsightError> {
    steps
        .iter()
        .map(|step| named_predicate(step, definitions, identity, parameters, read))
        .collect()
}

fn exclusion_queries(
    funnels: &Funnels,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<Vec<ExclusionQuery>, InsightError> {
    funnels
        .exclusions
        .iter()
        .map(|exclusion| {
            let StepQuery {
                predicate,
                matchers,
                ..
            } = named_predicate(&exclusion.step, definitions, identity, parameters, read)?;
            Ok(ExclusionQuery {
                predicate,
                matchers,
                after: exclusion.after_step.saturating_sub(1) as usize,
            })
        })
        .collect()
}

fn named_predicate(
    step: &FunnelStep,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<StepQuery, InsightError> {
    Ok(match step {
        FunnelStep::Event { name } => {
            if name.starts_with("virtual:") {
                return Err(InsightError::ReservedEventName { name: name.clone() });
            }
            let bound = bind(parameters, Parameter::String(name.clone()));
            let name = name.clone();
            StepQuery {
                predicate: format!("event = {bound}"),
                matchers: vec![MatcherConstraint {
                    event: name.clone(),
                    filters: Vec::new(),
                }],
                label: name,
            }
        }
        FunnelStep::VirtualEvent { name } | FunnelStep::Action { name } => {
            let matchers = definition_matchers(name, definitions)?;
            StepQuery {
                predicate: derived::matcher_predicate(name, definitions, identity, parameters, read)?,
                label: name.clone(),
                matchers,
            }
        }
    })
}

/// Every raw event matcher of a definition, with its ANDed filters.
fn definition_matchers(
    name: &str,
    definitions: &Definitions,
) -> Result<Vec<MatcherConstraint>, InsightError> {
    let definition =
        definitions
            .virtual_event(name)
            .ok_or_else(|| InsightError::UnknownDefinition {
                kind: "virtual event".into(),
                name: name.to_owned(),
            })?;
    Ok(definition
        .matchers
        .iter()
        .map(|matcher| MatcherConstraint {
            event: matcher.event.clone(),
            filters: matcher.filters.clone(),
        })
        .collect())
}

/// Whether two matcher lists can both be true of one raw occurrence. Event
/// names must match and no filter pair may be provably unsatisfiable.
fn can_share_occurrence(left: &[MatcherConstraint], right: &[MatcherConstraint]) -> bool {
    left.iter().any(|left| {
        right.iter().any(|right| {
            left.event == right.event && !crate::filter_overlap::disjoint(&left.filters, &right.filters)
        })
    })
}

/// Held value of the event property, as aliased columns ending in `held`.
/// Null and a missing key stay SQL NULL, so they never compare equal across
/// steps. A JSON number becomes its exact decimal (sign, significant digits
/// and power of ten), so `1`, `1.0` and `1e3` are one value while integers
/// that Float64 cannot tell apart stay distinct. A Double that is integral
/// and below 2^64 is first read as its exact integer, so it equals the same
/// integer written in JSON. Any other type keeps its raw JSON text under a
/// prefix, so it cannot equal a number. A number that does not parse, or an
/// exponent outside ±10^12, falls back to its raw text.
fn hold_columns(
    held: &crate::PropertyRef,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    let (json, name) = property_ref(held.source, &held.key)?;
    let key = bind(parameters, Parameter::String(name.to_owned()));
    let kind = format!("JSONType({json}, {key})");
    let number = format!("JSONExtractFloat({json}, {key})");
    let raw = crate::materialized::present_raw_expr(
        json,
        name,
        &key,
        held.source,
        read.property_access(),
    );
    let columns = [
        format!(
            "if(JSONHas({json}, {key}) AND {kind} != 'Null', if({kind} = 'Double' AND floor({number}) = {number} AND abs({number}) < 18446744073709551616.0, toString(toInt128(greatest(least({number}, 18446744073709551616.0), -18446744073709551616.0))), {raw}), NULL) AS held_text"
        ),
        // Groups: sign, integer digits, fraction with its dot, fraction digits,
        // exponent with its `e`. Alternation stands in for optional parts: the
        // query client reads a bare question mark in SQL as an unbound argument.
        "extractGroups(held_text, '^(|-)([0-9]+)(|[.]([0-9]+))(|[eE][+-][0-9]+|[eE][0-9]+)$') AS held_parts".to_owned(),
        "concat(held_parts[2], held_parts[4]) AS held_digits".to_owned(),
        // Leading and trailing zeros do not change the value.
        "replaceRegexpOne(held_digits, '^0+', '') AS held_unpadded".to_owned(),
        "replaceRegexpOne(held_unpadded, '0+$', '') AS held_significand".to_owned(),
        "if(held_parts[5] = '', toInt64(0), toInt64OrNull(replaceRegexpOne(held_parts[5], '^[eE]', ''))) AS held_exponent_raw".to_owned(),
        "if(held_exponent_raw >= -1000000000000 AND held_exponent_raw <= 1000000000000, held_exponent_raw, NULL) AS held_exponent".to_owned(),
        "toInt64(length(held_parts[2])) + held_exponent - toInt64(length(held_digits)) + toInt64(length(held_unpadded)) - toInt64(length(held_significand)) AS held_scale".to_owned(),
        format!(
            "if(held_text IS NULL, NULL, if({kind} IN ('Int64', 'UInt64', 'Double'), if(held_parts[2] = '' OR held_scale IS NULL, concat('r', held_text), if(held_significand = '', 'n0', concat('n', if(held_parts[1] = '-', '-', ''), held_significand, 'E', toString(held_scale)))), concat('x', held_text))) AS held"
        ),
    ];
    Ok(columns.join(", "))
}

/// `v` + raw JSON for a present value, `m` otherwise. The prefix keeps a
/// user value from colliding with the missing and other sentinels.
fn json_dimension(
    source: FilterSource,
    key: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    let (json, name) = property_ref(source, key)?;
    let bound = bind(parameters, Parameter::String(name.to_owned()));
    let raw = crate::materialized::present_raw_expr(
        json,
        name,
        &bound,
        source,
        read.property_access(),
    );
    Ok(format!(
        "if(JSONHas({json}, {bound}), concat('v', {raw}), 'm')"
    ))
}

struct FunnelSqlCtx<'a> {
    funnels: &'a Funnels,
    steps: &'a [StepQuery],
    identity: &'a str,
    source: &'a str,
    since: &'a str,
    until: &'a str,
    filters: &'a str,
    read: &'a ReadPlan<'a>,
}

fn fast_sql(ctx: &FunnelSqlCtx<'_>) -> String {
    let &FunnelSqlCtx {
        funnels,
        steps,
        identity,
        source,
        since,
        until,
        filters,
        read,
    } = ctx;
    match funnels.order {
        FunnelOrder::Ordered => {
            // The plain path shares the occurrence assignment with the
            // option path: one window per level over the person's canonical
            // occurrence order, so an option never changes who converted.
            let input = ScanInput {
                identity,
                source,
                since,
                until,
                filters,
                held: None,
                event_dimension: None,
            };
            let rows = ordered_scan(steps, &[], &input);
            let assigned = ordered_person_levels(steps.len(), &rows);
            format!(
                "SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time\nFROM (\nSELECT person, level\nFROM (\n{assigned}\n)\nWHERE level > 0\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY dimension, step\nORDER BY dimension, step"
            )
        }
        FunnelOrder::Strict => {
            // Same per-row chain state as the option path, so the plain
            // result and the located attempt cannot disagree.
            let scan = strict_event_scan(steps, identity, source, since, until, filters);
            let chain = strict_chain_sql(steps, &scan);
            format!(
                "SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time\nFROM (\nSELECT person, level\nFROM (\n{chain}\n)\nWHERE level > 0\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY dimension, step\nORDER BY dimension, step"
            )
        }
        FunnelOrder::Unordered => {
            let disjunction = steps
                .iter()
                .map(|step| step.predicate.as_str())
                .collect::<Vec<_>>()
                .join(" OR ");
            let rows = format!(
                "SELECT {identity} AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, event, properties, distinct_id{columns}\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters} AND ({disjunction})",
                columns = read.property_access().clause()
            );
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
            let checks = (0..steps.len())
                .map(|index| {
                    format!("(t{index} > 0 AND t{index} + {{funnel_window:UInt64}} > step_ts + 1)")
                })
                .collect::<Vec<_>>();
            let mut level = "0".to_owned();
            for check in checks.iter().rev() {
                level = format!("if({check}, 1 + {level}, 0)");
            }
            format!(
                "SELECT '' AS dimension, toUInt32(step) AS step, count() AS persons, CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time\nFROM (\nSELECT person, toUInt8(max({level})) AS level\nFROM (\nSELECT person, step_ts, {latest}\nFROM (\n{rows}\n)\n)\nGROUP BY person\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY dimension, step\nORDER BY dimension, step"
            )
        }
    }
}

/// Per-person detail: the winning attempt's level, the matched timestamp of
/// every step, its entry timestamp, and optionally the held values, entrant
/// dimension and exclusion mask.
struct PersonRows {
    sql: String,
    /// Held value of the attempt's entry as an SQL expression.
    hold_entry: Option<String>,
    /// The attempt's breakdown dimension as an SQL expression.
    dimension: Option<String>,
    /// A bit per exclusion gap; bit `after` means the gap was crossed.
    mask: Option<String>,
}

fn detailed_sql(
    ctx: &FunnelSqlCtx<'_>,
    exclusions: &[ExclusionQuery],
    held: Option<&str>,
    event_dimension: Option<&str>,
    limit: Option<&crate::TopLimit>,
    sampling: Option<&crate::Sampling>,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let &FunnelSqlCtx {
        funnels,
        steps,
        identity,
        source,
        since,
        until,
        filters,
        read,
    } = ctx;
    // Ordered's plain and option paths share `ordered_scan`, so an option
    // never changes which occurrences match. Strict keeps nonmatching rows:
    // an unrelated event between two steps occupies its ordinal, so the later
    // step no longer immediately follows the chain. Unordered keeps every
    // matching row with the capability's property projection.
    let held_columns = held.map(|hold| format!(", {hold}")).unwrap_or_default();
    let dimension_column = event_dimension
        .map(|dimension| format!(", {dimension} AS raw_dim"))
        .unwrap_or_default();
    let exclusion_columns = exclusions
        .iter()
        .enumerate()
        .map(|(index, exclusion)| format!(", ({}) AS x{}", exclusion.predicate, index + 1))
        .collect::<String>();
    let scan = match funnels.order {
        FunnelOrder::Ordered => ordered_scan(
            steps,
            exclusions,
            &ScanInput {
                identity,
                source,
                since,
                until,
                filters,
                held,
                event_dimension,
            },
        ),
        FunnelOrder::Strict => {
            let matches = (1..=steps.len())
                .map(|index| format!("({}) AS m{index}", steps[index - 1].predicate))
                .collect::<Vec<_>>()
                .join(", ");
            let mut step_idx = "0".to_owned();
            for index in (1..=steps.len()).rev() {
                step_idx = format!("if(m{index}, {index}, {step_idx})");
            }
            format!(
                "SELECT {identity} AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, {matches}, {step_idx} AS step_idx{held_columns}{dimension_column}\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}\nORDER BY person, step_ts, step_idx, uuid"
            )
        }
        FunnelOrder::Unordered => format!(
            "SELECT {identity} AS person, toDateTime(ts) AS funnel_ts, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, event, properties, distinct_id{columns}{held_columns}{dimension_column}{exclusion_columns}\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}\nORDER BY person, funnel_ts, uuid",
            columns = read.property_access().clause(),
        ),
    };
    let rows = match funnels.order {
        FunnelOrder::Ordered => ordered_rows(
            steps,
            exclusions,
            held.is_some(),
            event_dimension.is_some(),
            &scan,
        ),
        FunnelOrder::Strict => strict_rows(
            steps,
            exclusions,
            held.is_some(),
            event_dimension.is_some(),
            &scan,
        ),
        FunnelOrder::Unordered => unordered_rows(
            steps,
            exclusions,
            held.is_some(),
            event_dimension.is_some(),
            &scan,
            read,
        ),
    };
    let attributed = attribute(funnels, identity, sampling, &rows, parameters, read)?;
    Ok(aggregate(&attributed, funnels, limit, parameters))
}

/// Columns shared by an ordered or strict event scan.
struct ScanInput<'a> {
    identity: &'a str,
    source: &'a str,
    since: &'a str,
    until: &'a str,
    filters: &'a str,
    held: Option<&'a str>,
    event_dimension: Option<&'a str>,
}

/// Ordered scan of the rows that can change a chain. `step_idx` is the
/// earliest matching step, the equal-time order shared with strict. An
/// overlapping row still has one occurrence identity: its UUID.
fn ordered_scan(
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    input: &ScanInput<'_>,
) -> String {
    let ScanInput {
        identity,
        source,
        since,
        until,
        filters,
        held,
        event_dimension,
    } = input;
    let mut columns = format!(
        "{identity} AS person, toDateTime(ts) AS funnel_ts, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid"
    );
    for (index, step) in steps.iter().enumerate() {
        columns.push_str(&format!(", ({}) AS m{}", step.predicate, index + 1));
    }
    let mut step_idx = "0".to_owned();
    for index in (1..=steps.len()).rev() {
        step_idx = format!("if(m{index}, {index}, {step_idx})");
    }
    columns.push_str(&format!(", {step_idx} AS step_idx"));
    if let Some(held) = held {
        columns.push_str(&format!(", {held}"));
    }
    if let Some(dimension) = event_dimension {
        columns.push_str(&format!(", {dimension} AS raw_dim"));
    }
    for (index, exclusion) in exclusions.iter().enumerate() {
        columns.push_str(&format!(", ({}) AS x{}", exclusion.predicate, index + 1));
    }
    let matching = steps
        .iter()
        .map(|step| step.predicate.clone())
        .chain(exclusions.iter().map(|exclusion| exclusion.predicate.clone()))
        .collect::<Vec<_>>();
    format!(
        "SELECT {columns}\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}\nAND ({})\nORDER BY person, funnel_ts, step_idx, uuid",
        matching.join(" OR ")
    )
}

/// Ordered assignment shared by the plain and option paths. Each level reads
/// the latest prior occurrence that completed the previous level, so one
/// occurrence fills each level from the state before it and also opens its
/// own entry. `lvl` is the farthest level completed at this occurrence; the
/// person's level is its maximum. An optioned funnel additionally records,
/// for every level completion, the ordinal of the previous level's latest
/// completion, so it can walk the winning chain without a per-event fold.
fn ordered_stages(count: usize, scan: &str, detailed: bool) -> String {
    let order = "PARTITION BY person ORDER BY funnel_ts, step_idx, uuid";
    let ordinal = format!("SELECT *, row_number() OVER ({order}) AS ordinal\nFROM (\n{scan}\n)");
    let matches = (1..=count)
        .map(|index| format!("m{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let base = format!("person, ordinal, step_ts, {matches}");
    let mut definitions = vec![format!("e AS (SELECT {base}\nFROM (\n{ordinal}\n))")];
    definitions.push(format!(
        "l1 AS (SELECT {base}, if(m1, step_ts, toUInt64(0)) AS e1, toUInt8(m1) AS x1, toUInt16(if(m1, 1, 0)) AS lvl FROM e)"
    ));
    let window = "PARTITION BY person ORDER BY ordinal ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING";
    let mut pointers: Vec<String> = Vec::new();
    let mut previous = 1;
    for level in 2..=count {
        let carried = pointers.join(", ");
        let carried = if carried.is_empty() {
            String::new()
        } else {
            format!("{carried}, ")
        };
        definitions.push(format!(
            "l{level}a AS (SELECT {base}, e{previous}, x{previous}, lvl, {carried}maxIf(ordinal, x{previous} = 1) OVER ({window}) AS lp{level}, maxIf(e{previous}, x{previous} = 1) OVER ({window}) AS le{level} FROM l{previous})"
        ));
        let extends =
            format!("m{level} AND lp{level} > 0 AND le{level} + {{funnel_window:UInt64}} > step_ts");
        let pointer = if detailed {
            format!(", if({extends}, toUInt32(lp{level}), toUInt32(0)) AS p{level}")
        } else {
            String::new()
        };
        let retained = if detailed && !pointers.is_empty() {
            format!(", {}", pointers.join(", "))
        } else {
            String::new()
        };
        definitions.push(format!(
            "l{level} AS (SELECT {base}, if({extends}, le{level}, toUInt64(0)) AS e{level}, toUInt8({extends}) AS x{level}, toUInt16(if({extends}, {level}, lvl)) AS lvl{pointer}{retained} FROM l{level}a)"
        ));
        if detailed {
            pointers.push(format!("p{level}"));
        }
        previous = level;
    }
    definitions.join(",\n")
}

/// Plain ordered aggregation needs only each person's farthest level.
fn ordered_person_levels(count: usize, scan: &str) -> String {
    let stages = ordered_stages(count, scan, false);
    format!("WITH {stages}\nSELECT person, max(lvl) AS level\nFROM l{count}\nGROUP BY person")
}

/// Optioned ordered aggregation. The farthest level is the maximum `lvl` and
/// its earliest completion ordinal wins. `ps` maps an occurrence ordinal to
/// that occurrence's per-level previous pointers; walking those pointers
/// reconstructs the winning chain in at most `steps` recursive rows per
/// person, never per event.
fn ordered_levels(count: usize, scan: &str) -> String {
    let stages = ordered_stages(count, scan, true);
    let pointers = (2..=count)
        .map(|level| format!("p{level}"))
        .collect::<Vec<_>>()
        .join(", ");
    let ptrs = format!("[toUInt32(0), {pointers}]");
    let winners = format!(
        "w AS (SELECT person, argMin(tuple(lvl, ordinal), tuple(-toInt64(lvl), ordinal)) AS best, arraySort(row -> tupleElement(row, 1), groupArray(tuple(toUInt32(ordinal), {ptrs}))) AS ps\nFROM l{count}\nGROUP BY person)"
    );
    let winners2 = "w2 AS (SELECT person, toUInt16(tupleElement(best, 1)) AS level, toUInt32(tupleElement(best, 2)) AS completion, arrayMap(row -> tupleElement(row, 2), ps) AS ptrs\nFROM w)".to_owned();
    let chain = format!(
        "chain AS (\nSELECT person, level, completion AS cur, toUInt32(1) AS depth, arrayMap(x -> toUInt32(0), range(1, {})) AS positions\nFROM w2\nUNION ALL\nSELECT c.person, c.level, arrayElement(arrayElement(w.ptrs, c.cur), c.level - c.depth + 1) AS cur, c.depth + 1 AS depth, arrayMap((pos, i) -> if(i = c.level - c.depth + 1, c.cur, pos), c.positions, arrayEnumerate(c.positions)) AS positions\nFROM chain c INNER JOIN w2 w ON w.person = c.person\nWHERE c.depth < c.level\n)",
        count + 1
    );
    let final_positions = "SELECT person, level, if(level = 0, positions, arrayMap((pos, i) -> if(i = level - depth + 1, cur, pos), positions, arrayEnumerate(positions))) AS positions\nFROM chain\nWHERE depth = greatest(level, toUInt16(1))";
    let selected = (1..=count)
        .map(|index| format!("arrayElement(positions, {index})"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "WITH RECURSIVE {stages},\n{winners},\n{winners2},\n{chain}\nSELECT person, tuple(tuple({selected}), level) AS winner\nFROM (\n{final_positions}\n)"
    )
}

/// Ordered detail. The plain and option paths share `ordered_stages`, so a
/// held value, exclusion, breakdown or timing request locates the same chain
/// the count used. Each position is a distinct ordinal.
fn ordered_rows(
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: bool,
    event_breakdown: bool,
    scan: &str,
) -> PersonRows {
    let count = steps.len();
    let order = "PARTITION BY person ORDER BY funnel_ts, step_idx, uuid";
    let assigned = ordered_levels(count, scan);
    let ordinal = format!("SELECT *, row_number() OVER ({order}) AS ordinal\nFROM (\n{scan}\n)");
    let mut fields = vec!["ordinal".to_owned(), "step_ts".to_owned()];
    if held {
        fields.push("held".to_owned());
    }
    if event_breakdown {
        fields.push("raw_dim".to_owned());
    }
    let mut aggregates = vec![format!(
        "arraySort(groupArray(tuple({}))) AS rows",
        fields.join(", ")
    )];
    for index in 0..exclusions.len() {
        aggregates.push(format!(
            "groupArrayIf(step_ts, x{}) AS excl{}",
            index + 1,
            index + 1
        ));
    }
    let events = format!(
        "SELECT person, {}\nFROM (\n{ordinal}\n)\nGROUP BY person",
        aggregates.join(", ")
    );
    let exclusion_columns = (1..=exclusions.len())
        .map(|index| format!(", e.excl{index} AS excl{index}"))
        .collect::<String>();
    let joined = format!(
        "SELECT e.person AS person, w.winner AS winner, e.rows AS rows{exclusion_columns}\nFROM (\n{events}\n) AS e\nINNER JOIN (\n{assigned}\n) AS w ON e.person = w.person"
    );
    let mut payload = 2;
    let held_field = held.then(|| {
        payload += 1;
        payload
    });
    let dimension_field = event_breakdown.then(|| {
        payload += 1;
        payload
    });
    let positions = (1..=count)
        .map(|index| format!("tupleElement(tupleElement(winner, 1), {index})"))
        .collect::<Vec<_>>();
    let mut selected = vec![
        "person".to_owned(),
        "winner".to_owned(),
        "tupleElement(winner, 2) AS level".to_owned(),
        "arrayMap(t -> tupleElement(t, 2), rows) AS ts_at".to_owned(),
    ];
    if let Some(held_field) = held_field {
        selected.push(format!(
            "arrayMap(t -> tupleElement(t, {held_field}), rows) AS held_at"
        ));
    }
    if let Some(dimension_field) = dimension_field {
        selected.push(format!(
            "arrayMap(t -> tupleElement(t, {dimension_field}), rows) AS dim_at"
        ));
    }
    for index in 1..=exclusions.len() {
        selected.push(format!("excl{index}"));
    }
    let mapped = format!("SELECT {}\nFROM (\n{joined}\n)", selected.join(", "));
    let step_at = positions
        .iter()
        .map(|position| format!("if({position} = 0, toUInt64(0), arrayElement(ts_at, {position}))"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut outputs = vec![
        "person".to_owned(),
        "level".to_owned(),
        format!("[{step_at}] AS step_at"),
        format!(
            "if({entry} = 0, toUInt64(0), arrayElement(ts_at, {entry})) AS entry_ts",
            entry = positions[0]
        ),
    ];
    if held {
        let hold_at = positions
            .iter()
            .map(|position| {
                format!("if({position} = 0, NULL, arrayElement(held_at, {position}))")
            })
            .collect::<Vec<_>>()
            .join(", ");
        outputs.push(format!("[{hold_at}] AS hold_at"));
    }
    if event_breakdown {
        outputs.push(format!(
            "if({entry} = 0, 'm', arrayElement(dim_at, {entry})) AS entry_dim",
            entry = positions[0]
        ));
    }
    if !exclusions.is_empty() {
        let mut mask = "toUInt64(0)".to_owned();
        for after in 0..count - 1 {
            let mut seconds = Vec::new();
            for (index, exclusion) in exclusions.iter().enumerate() {
                if exclusion.after == after {
                    seconds.push(format!("excl{}", index + 1));
                }
            }
            if seconds.is_empty() {
                continue;
            }
            let seconds = if seconds.len() == 1 {
                seconds[0].clone()
            } else {
                format!("arrayConcat({})", seconds.join(", "))
            };
            mask = format!(
                "bitOr({mask}, if(arrayExists(x -> x > arrayElement(step_at, {}) AND arrayElement(step_at, {}) > 0 AND x < arrayElement(step_at, {}), {seconds}), toUInt64({}), toUInt64(0)))",
                after + 1,
                after + 2,
                after + 2,
                1_u64 << after
            );
        }
        outputs.push(format!("{mask} AS excluded_mask"));
    }
    PersonRows {
        sql: format!("SELECT {}\nFROM (\n{mapped}\n)", outputs.join(", ")),
        hold_entry: held.then(|| "hold_at[1]".to_owned()),
        dimension: event_breakdown.then(|| "entry_dim".to_owned()),
        mask: (!exclusions.is_empty()).then(|| "excluded_mask".to_owned()),
    }
}

/// Events in canonical order, with one flag per step predicate. Strict keeps
/// non-matching rows: an unrelated event between two steps occupies its
/// ordinal, so the later step no longer immediately follows the chain.
fn strict_event_scan(
    steps: &[StepQuery],
    identity: &str,
    source: &str,
    since: &str,
    until: &str,
    filters: &str,
) -> String {
    let matches = (1..=steps.len())
        .map(|index| format!("({}) AS m{index}", steps[index - 1].predicate))
        .collect::<Vec<_>>()
        .join(", ");
    let mut step_idx = "0".to_owned();
    for index in (1..=steps.len()).rev() {
        step_idx = format!("if(m{index}, {index}, {step_idx})");
    }
    format!(
        "SELECT {identity} AS person, toUInt64(toUnixTimestamp(toDateTime(ts))) AS step_ts, uuid, {matches}, {step_idx} AS step_idx\nFROM {source}\nWHERE ts >= {since} AND ts < {until}{filters}\nORDER BY person, step_ts, step_idx, uuid"
    )
}

/// One running chain flag per step level, computed for every canonical row.
/// Level `k` at a row continues level `k-1` from the row before: `lagInFrame`
/// supplies the matched flags and the entry second, so a person's ordered
/// history is folded with fixed per-level state instead of being collected
/// into an array. `level_row` is the farthest chain ending at the row.
///
/// `positioned` adds the canonical row number and the current and preceding
/// `count - 1` step seconds and payloads. The detailed path then keeps only
/// the winning row in its aggregate instead of buffering the partition for a
/// window.
fn strict_levels(
    steps: &[StepQuery],
    payload: &[&str],
    positioned: bool,
    scan: &str,
) -> String {
    let count = steps.len();
    let order = "PARTITION BY person ORDER BY step_ts, step_idx, uuid";
    let flags = (1..=count)
        .map(|index| format!("m{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let extra = if payload.is_empty() {
        String::new()
    } else {
        format!(", {}", payload.join(", "))
    };
    let position = if positioned {
        format!(", row_number() OVER ({order}) AS pos")
    } else {
        String::new()
    };
    let base = format!(
        "SELECT person, step_ts, uuid, {flags}, step_idx{extra}{position}\nFROM (\n{scan}\n)"
    );
    let mut lags = Vec::new();
    if positioned {
        for offset in 0..count {
            lags.push(format!(
                "lagInFrame(step_ts, {offset}) OVER ({order}) AS t{offset}"
            ));
        }
        for (index, name) in payload.iter().enumerate() {
            for offset in 0..count {
                lags.push(format!(
                    "lagInFrame({name}, {offset}) OVER ({order}) AS p{index}_{offset}"
                ));
            }
        }
    }
    let lags = if lags.is_empty() {
        String::new()
    } else {
        format!("{},\n", lags.join(",\n"))
    };
    let mut chains = vec!["if(m1, toUInt8(1), toUInt8(0)) AS c1".to_owned()];
    for index in 2..=count {
        let mut conditions = Vec::with_capacity(index + 1);
        for previous in 1..index {
            conditions.push(format!(
                "lagInFrame(m{previous}, {}) OVER ({order}) = 1",
                index - previous
            ));
        }
        conditions.push(format!("m{index} = 1"));
        // The prefix's entry is the first matched second, `index - 1` rows
        // back; the half-open window is `ts < entry + W + 1`.
        conditions.push(format!(
            "step_ts < lagInFrame(step_ts, {}) OVER ({order}) + {{funnel_window:UInt64}} + 1",
            index - 1
        ));
        chains.push(format!(
            "if({}, toUInt8(1), toUInt8(0)) AS c{index}",
            conditions.join(" AND ")
        ));
    }
    let chains = chains.join(",\n");
    // Test the farthest chain first; a step-1 match must not shadow it.
    let mut level = "toUInt8(0)".to_owned();
    for index in 1..=count {
        level = format!("if(c{index} = 1, toUInt8({index}), {level})");
    }
    format!(
        "SELECT *, {level} AS level_row\nFROM (\nSELECT *,\n{lags}{chains}\nFROM (\n{base}\n)\n)"
    )
}

/// The plain strict result: the farthest chain each person reached.
fn strict_chain_sql(steps: &[StepQuery], scan: &str) -> String {
    format!(
        "SELECT person, max(level_row) AS level\nFROM (\n{}\n)\nGROUP BY person",
        strict_levels(steps, &[], false, scan)
    )
}

/// Strict detail. The chain flags and the current and preceding step values
/// are per-row windows; the person's aggregate keeps only the winning row's
/// fixed-width window, so a long history is never buffered. The winning row's
/// last `level` values are the attempt's steps in order.
fn strict_rows(
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: bool,
    event_breakdown: bool,
    scan: &str,
) -> PersonRows {
    let count = steps.len();
    let mut payload = Vec::new();
    if held {
        payload.push("held");
    }
    if event_breakdown {
        payload.push("raw_dim");
    }
    let levels = strict_levels(steps, &payload, true, scan);
    // The value tuple is the winning row's last `count` step seconds and
    // payloads; the key maximizes level and then takes the earliest row.
    let mut fields = (0..count)
        .map(|offset| format!("t{offset}"))
        .collect::<Vec<_>>();
    for index in 0..payload.len() {
        fields.extend((0..count).map(|offset| format!("p{index}_{offset}")));
    }
    let grouped = format!(
        "SELECT person, max(level_row) AS level,\nargMin(tuple({}), tuple(-toInt64(level_row), pos)) AS winner\nFROM (\n{levels}\n)\nGROUP BY person",
        fields.join(", ")
    );
    let times = (0..count)
        .map(|offset| format!("tupleElement(winner, {})", offset + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let mut extracted = vec![format!("[{times}] AS times")];
    let mut next = count + 1;
    if held {
        let holds = (0..count)
            .map(|offset| {
                let value = format!("tupleElement(winner, {})", next + offset);
                format!("if({value} IS NULL, '', {value})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        extracted.push(format!("[{holds}] AS holds"));
        next += count;
    }
    if event_breakdown {
        let dims = (0..count)
            .map(|offset| format!("tupleElement(winner, {})", next + offset))
            .collect::<Vec<_>>()
            .join(", ");
        extracted.push(format!("[{dims}] AS dims"));
    }
    let selected = format!(
        "SELECT person, level, {}\nFROM (\n{grouped}\n)\nWHERE level > 0",
        extracted.join(", ")
    );
    let mut outputs = vec![
        "person".to_owned(),
        "level".to_owned(),
        format!(
            "arrayResize(arrayReverse(arraySlice(times, 1, level)), {count}, toUInt64(0)) AS step_at"
        ),
        "arrayElement(times, level) AS entry_ts".to_owned(),
    ];
    if held {
        outputs.push(format!(
            "arrayResize(arrayMap(x -> if(x = '', CAST(NULL AS Nullable(String)), x), arrayReverse(arraySlice(holds, 1, level))), {count}, CAST(NULL AS Nullable(String))) AS hold_at"
        ));
    }
    if event_breakdown {
        outputs.push("arrayElement(dims, level) AS entry_dim".to_owned());
    }
    if !exclusions.is_empty() {
        // Exact contiguity puts the matched steps on consecutive canonical
        // rows, so no event can sit strictly between two matched seconds
        // without already breaking the chain. The mask is empty by
        // construction and kept only for the result shape.
        outputs.push("toUInt64(0) AS excluded_mask".to_owned());
    }
    PersonRows {
        sql: format!("SELECT {}\nFROM (\n{selected}\n)", outputs.join(", ")),
        hold_entry: held.then(|| "hold_at[1]".to_owned()),
        dimension: event_breakdown.then(|| "entry_dim".to_owned()),
        mask: (!exclusions.is_empty()).then(|| "excluded_mask".to_owned()),
    }
}

fn unordered_rows(
    steps: &[StepQuery],
    exclusions: &[ExclusionQuery],
    held: bool,
    event_breakdown: bool,
    scan: &str,
    read: &ReadPlan<'_>,
) -> PersonRows {
    let count = steps.len();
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
    let mut level = "0".to_owned();
    for index in (0..count).rev() {
        level = format!(
            "if(t{index} > 0 AND t{index} + {{funnel_window:UInt64}} > step_ts + 1, 1 + {level}, 0)"
        );
    }
    let exclusions_projection = (1..=exclusions.len())
        .map(|index| format!(", x{index}"))
        .collect::<String>();
    let scanned = format!(
        "SELECT person, step_ts, uuid, event, properties, distinct_id{columns}{held}{dimension}{exclusions_projection}, {latest}\nFROM (\n{scan}\n) AS s",
        columns = read.property_access().clause(),
        held = if held { ", held" } else { "" },
        dimension = if event_breakdown { ", raw_dim" } else { "" },
    );
    let levels = format!("SELECT *, toUInt8({level}) AS funnel_level\nFROM (\n{scanned}\n)");
    // The winning end is the earliest event that reaches the person's
    // farthest level; argMin's tuple key maximizes level, then minimizes
    // (step_ts, uuid).
    let persons = format!(
        "SELECT person, max(funnel_level) AS max_level, argMin(tuple(step_ts, uuid), tuple(-toInt16(funnel_level), step_ts, uuid)) AS end_pair\nFROM (\n{levels}\n)\nGROUP BY person"
    );
    let ends = format!(
        "SELECT person, max_level AS level, tupleElement(end_pair, 1) AS end_ts\nFROM (\n{persons}\n)\nWHERE max_level > 0"
    );
    // The matched occurrence of step k is its earliest occurrence inside the
    // winning window [end - W + 1, end]. The occurrence key keeps the
    // timestamp and UUID together, so the held value, the breakdown dimension
    // and the entry all describe that exact event; a missing held value stays
    // NULL instead of borrowing a later occurrence's value.
    let mut windows = Vec::new();
    for (index, step) in steps.iter().enumerate() {
        let condition = format!(
            "({predicate}) AND s.step_ts <= p.end_ts AND s.step_ts + {{funnel_window:UInt64}} > p.end_ts",
            predicate = step.predicate
        );
        windows.push(format!(
            "minIf(s.step_ts, {condition}) OVER (PARTITION BY s.person) AS m{index}"
        ));
        windows.push(format!(
            "argMinIf(tuple(s.step_ts, s.uuid), tuple(s.step_ts, s.uuid), {condition}) OVER (PARTITION BY s.person) AS k{index}"
        ));
        if held {
            windows.push(format!(
                "argMinIf(tuple(s.step_ts, s.uuid, s.held), tuple(s.step_ts, s.uuid), {condition}) OVER (PARTITION BY s.person) AS h{index}"
            ));
        }
        if event_breakdown {
            windows.push(format!(
                "argMinIf(tuple(s.step_ts, s.uuid, s.raw_dim), tuple(s.step_ts, s.uuid), {condition}) OVER (PARTITION BY s.person) AS d{index}"
            ));
        }
    }
    let joined = format!(
        "SELECT s.person AS person, p.level AS level, s.step_ts AS step_ts, s.event AS event, s.properties AS properties, {windows}{exclusions_projection}\nFROM (\n{levels}\n) AS s\nINNER JOIN (\n{ends}\n) AS p ON s.person = p.person",
        windows = windows.join(", "),
    );
    let with_mask = if exclusions.is_empty() {
        joined
    } else {
        let mask = exclusions
            .iter()
            .enumerate()
            .fold("toUInt64(0)".to_owned(), |mask, (index, exclusion)| {
                let after = exclusion.after;
                format!(
                    "bitOr({mask}, if(x{} AND step_ts > m{after} AND m{next} > 0 AND step_ts < m{next}, toUInt64({bit}), toUInt64(0)))",
                    index + 1,
                    next = after + 1,
                    bit = 1_u64 << after,
                )
            });
        format!("SELECT *, {mask} AS excluded_mask\nFROM (\n{joined}\n)")
    };
    // Window results are plain columns of the subquery now; they are constant
    // per person, so `any` preserves them across the aggregate.
    let mut aggregate = vec![
        "any(level) AS level".to_owned(),
        format!(
            "[{}] AS keys",
            (0..count)
                .map(|index| format!("any(k{index})"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        format!(
            "[{}] AS step_at",
            (0..count)
                .map(|index| format!("tupleElement(any(k{index}), 1)"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    ];
    if held {
        aggregate.push(format!(
            "[{}] AS hold_at",
            (0..count)
                .map(|index| format!("tupleElement(any(h{index}), 3)"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if event_breakdown {
        aggregate.push(format!(
            "[{}] AS dim_at",
            (0..count)
                .map(|index| format!("tupleElement(any(d{index}), 3)"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !exclusions.is_empty() {
        aggregate.push("groupBitOr(excluded_mask) AS excluded_mask".to_owned());
    }
    let per_person = format!(
        "SELECT person, {}\nFROM (\n{with_mask}\n)\nGROUP BY person",
        aggregate.join(", ")
    );
    let mut carried = vec![
        "person".to_owned(),
        "level".to_owned(),
        "step_at".to_owned(),
        "keys".to_owned(),
    ];
    if held {
        carried.push("hold_at".to_owned());
    }
    if event_breakdown {
        carried.push("dim_at".to_owned());
    }
    if !exclusions.is_empty() {
        carried.push("excluded_mask".to_owned());
    }
    // The entry is the earliest matched occurrence, ordered by (second, UUID):
    // the key decides which step's occurrence is chronologically first, even
    // when several steps share one second.
    carried.push("arrayMin(arraySlice(keys, 1, level)) AS entry_key".to_owned());
    let with_entry = format!("SELECT {}\nFROM (\n{per_person}\n)", carried.join(", "));
    let with_index = format!(
        "SELECT *, tupleElement(entry_key, 1) AS entry_ts, arrayFirstIndex(x -> x = entry_key, arraySlice(keys, 1, level)) AS entry_index\nFROM (\n{with_entry}\n)"
    );
    let sql = format!(
        "SELECT person, level, step_at, entry_ts, entry_index{hold}{dimension}{mask}\nFROM (\n{with_index}\n)",
        hold = if held { ", hold_at" } else { "" },
        dimension = if event_breakdown { ", dim_at" } else { "" },
        mask = if exclusions.is_empty() {
            ""
        } else {
            ", excluded_mask"
        },
    );
    PersonRows {
        sql,
        hold_entry: held.then(|| "hold_at[entry_index]".to_owned()),
        dimension: event_breakdown.then(|| "dim_at[entry_index]".to_owned()),
        mask: (!exclusions.is_empty()).then(|| "excluded_mask".to_owned()),
    }
}

/// Apply the held property and exclusions, then attribute the entrant.
fn attribute(
    funnels: &Funnels,
    identity: &str,
    sampling: Option<&crate::Sampling>,
    rows: &PersonRows,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<String, InsightError> {
    // Each cut is evaluated against the original level and the smallest one
    // wins. An array keeps the SQL linear in the step count; nesting the
    // previous expression twice per gap grew it exponentially.
    let mut cuts = vec!["level".to_owned()];
    if let Some(entry) = &rows.hold_entry {
        // Every matched step, including the chronological entry of an
        // unordered funnel, must carry the entry value.
        cuts.push(format!("if({entry} IS NULL, toUInt8(0), level)"));
        for step in 1..=funnels.steps.len() {
            cuts.push(format!(
                "if(hold_at[{step}] IS NULL OR hold_at[{step}] != {entry}, toUInt8({previous}), level)",
                previous = step - 1
            ));
        }
    }
    if let Some(mask) = &rows.mask {
        for after in 0..funnels.steps.len() - 1 {
            cuts.push(format!(
                "if(bitTest({mask}, {after}) AND level > {step}, toUInt8({step}), level)",
                step = after + 1
            ));
        }
    }
    let level = if cuts.len() == 1 {
        "level".to_owned()
    } else {
        format!("arrayMin([{}])", cuts.join(", "))
    };
    if matches!(funnels.breakdown, Some(crate::Breakdown::Person { .. })) {
        let crate::Breakdown::Person { key } = funnels.breakdown.as_ref().unwrap() else {
            unreachable!()
        };
        let dimension = person_dimension(key, parameters)?;
        // Join the latest profile after the per-person level so entrant
        // ranking counts whole funnels.
        return Ok(format!(
            "SELECT a.person AS person, a.level AS level, a.entry_ts AS entry_ts, a.step_at AS step_at, {dimension} AS dimension\nFROM (\nSELECT person, {level} AS level, step_at, entry_ts\nFROM (\n{sql}\n)\nWHERE level > 0\n) AS a\nLEFT JOIN {snapshot} AS s ON a.person = s.breakdown_person",
            sql = rows.sql,
            snapshot = person_snapshot(identity, sampling, read),
        ));
    }
    let dimension = match &funnels.breakdown {
        Some(crate::Breakdown::Event { .. }) => rows
            .dimension
            .clone()
            .unwrap_or_else(|| "'m'".to_owned()),
        _ => "''".to_owned(),
    };
    Ok(format!(
        "SELECT person, {level} AS level, {dimension} AS dimension, step_at, entry_ts\nFROM (\n{sql}\n)\nWHERE level > 0",
        sql = rows.sql
    ))
}

/// The latest nonempty person profile per resolved identity, the same
/// snapshot Trends reads.
fn person_snapshot(
    identity: &str,
    sampling: Option<&crate::Sampling>,
    read: &ReadPlan<'_>,
) -> String {
    let events = Source::sampled_events(sampling, identity).render(read);
    format!(
        "(SELECT {identity} AS breakdown_person, argMax(person_properties, tuple(ts, uuid)) AS breakdown_properties FROM {events} WHERE person_properties != '{{}}' GROUP BY breakdown_person)"
    )
}

fn person_dimension(
    key: &str,
    parameters: &mut Vec<(String, Parameter)>,
) -> Result<String, InsightError> {
    let (_, name) = property_ref(FilterSource::Person, key)?;
    let key = bind(parameters, Parameter::String(name.to_owned()));
    Ok(format!(
        "if(s.breakdown_properties IS NULL OR NOT JSONHas(s.breakdown_properties, {key}), 'm', concat('v', JSONExtractRaw(s.breakdown_properties, {key})))"
    ))
}

fn aggregate(
    persons: &str,
    funnels: &Funnels,
    limit: Option<&crate::TopLimit>,
    parameters: &mut Vec<(String, Parameter)>,
) -> String {
    let ranked = match (limit, funnels.breakdown.is_some()) {
        (Some(limit), true) => {
            let n = bind(parameters, Parameter::UInt32(limit.n));
            format!(
                "SELECT person, level, step_at, entry_ts, if(dimension IN (SELECT dimension FROM ({persons}) GROUP BY dimension ORDER BY count() DESC, dimension ASC LIMIT {n}), dimension, 'o') AS dimension\nFROM ({persons})"
            )
        }
        (Some(_), false) => unreachable!("top-N without a breakdown is rejected earlier"),
        (None, _) => persons.to_owned(),
    };
    // The ARRAY JOIN already selects only reached steps, so the timing
    // statistics need no timestamp sentinel: an entry at the Unix epoch is a
    // real zero-second conversion.
    let timing = if funnels.time_to_convert {
        "toNullable(avg(toFloat64(step_at[step] - entry_ts))) AS average_time, toNullable(quantileExactInclusive(0.5)(toFloat64(step_at[step] - entry_ts))) AS median_time"
    } else {
        "CAST(NULL AS Nullable(Float64)) AS average_time, CAST(NULL AS Nullable(Float64)) AS median_time"
    };
    format!(
        "SELECT dimension, toUInt32(step) AS step, count() AS persons, {timing}\nFROM (\n{ranked}\n)\nARRAY JOIN range(1, level + 1) AS step\nGROUP BY dimension, step\nORDER BY dimension, step"
    )
}
