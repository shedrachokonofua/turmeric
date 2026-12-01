// Retention, stickiness and lifecycle compilation. All three resolve identity,
// reuse guarded sources, typed filters and the shared virtual-event expansion.
// Cohorting and buckets use the project timezone. Group aggregation has no
// store yet and is an explicit error.

/// Bracket 0 is the start unit; the next 63 cover one unit through this many
/// units later. The SQL builds a fixed 64-entry offset array per person, so
/// this cap bounds that width.
const MAX_BRACKET: u32 = 63;

/// One compiled retention query. Empty `brackets` report every unit from the
/// cohort through its horizon, which compilation bounds to `MAX_BRACKET` units.
/// A nonempty list is those custom offsets, always after bracket 0.
#[derive(Debug)]
pub struct CompiledRetention {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    brackets: Vec<u32>,
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
}

/// One compiled stickiness query. The interval count, including a partial
/// trailing interval, is computed by the query and attached to every row.
#[derive(Debug)]
pub struct CompiledStickiness {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
}

/// One compiled lifecycle query. Every interval that begins inside the window
/// is returned, including a partial trailing one, with dormant stored negative.
#[derive(Debug)]
pub struct CompiledLifecycle {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    sampling: Option<crate::SamplingEstimate>,
    binding: ReadBinding,
}

/// Cohorts ordered by their start. Bracket 0 is the start unit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetentionResult {
    pub cohorts: Vec<RetentionCohort>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionCohort {
    /// UTC epoch milliseconds of the project-timezone unit containing the start.
    pub start_ms: i64,
    /// Actors with a start event in that unit.
    pub size: u64,
    pub values: Vec<RetentionValue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionValue {
    /// Offset from the cohort unit, in the retention unit.
    pub bracket: u32,
    pub persons: u64,
}

/// Persons by how many distinct intervals inside the range contained the event.
/// `intervals` counts every interval that begins before the window ends,
/// including a partial current one. A count of zero is omitted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StickinessResult {
    pub intervals: u32,
    pub buckets: Vec<StickinessBucket>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickinessBucket {
    /// Distinct intervals, from 1 through `intervals`.
    pub periods: u32,
    pub persons: u64,
}

/// Exactly one lifecycle status per actor per interval. `dormant` is negative.
/// An interval nobody occupied is present with every count zero.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LifecycleResult {
    pub intervals: Vec<LifecycleInterval>,
    /// Present only when an explicit factor below 1 sampled actors.
    /// Absence is an exact, unsampled result.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sampling: Option<crate::SamplingEstimate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleInterval {
    /// UTC epoch milliseconds of the project-timezone interval start.
    pub start_ms: i64,
    pub new: i64,
    pub returning: i64,
    pub resurrecting: i64,
    /// Actors active in the previous interval and absent now, stored negative.
    pub dormant: i64,
}

#[derive(clickhouse::Row, Deserialize)]
struct RetentionRow {
    start_ms: i64,
    size: u64,
    offsets: Vec<u32>,
    counts: Vec<u64>,
    horizon: u32,
}

#[derive(clickhouse::Row, Deserialize)]
struct StickinessRow {
    intervals: u32,
    periods: Vec<u64>,
    persons: Vec<u64>,
}

#[derive(clickhouse::Row, Deserialize)]
struct LifecycleRow {
    start_ms: i64,
    new: i64,
    returning: i64,
    resurrecting: i64,
    dormant: i64,
}

impl CompiledRetention {
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    async fn execute(
        &self,
        reader: &clickhouse::Client,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<(RetentionResult, Option<u64>), clickhouse::error::Error> {
        let sql = guarded_sql(&self.sql, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let sampling = self.sampling.clone();
        let mut charge = Charge::new(budget, "{\"cohorts\":[", &sampling_suffix(&sampling));
        let mut cohorts = Vec::new();
        let read_rows = for_each_row(
            reader_query(reader, &sql, &self.parameters),
            lease_guarded,
            |row: RetentionRow| {
                if self.brackets.is_empty() && row.horizon > MAX_BRACKET {
                    return Err(clickhouse::error::Error::Custom(format!(
                        "retention horizon of {} units exceeds the {MAX_BRACKET}-unit cap; pass explicit brackets",
                        row.horizon
                    )));
                }
                let brackets: Vec<u32> = if self.brackets.is_empty() {
                    (0..=row.horizon).collect()
                } else {
                    std::iter::once(0)
                        .chain(self.brackets.iter().copied())
                        .collect()
                };
                let mut size = row.size;
                if let Some(sampling) = &sampling {
                    size = sampling.scale_count(size);
                }
                let mut cohort = RetentionCohort {
                    start_ms: row.start_ms,
                    size,
                    values: Vec::new(),
                };
                // The shell is reserved before it is stored, and each scaled
                // value is reserved before it is appended. A value that does
                // not fit is not in the cohort.
                charge.open_cohort(&cohort)?;
                for bracket in brackets {
                    let mut persons = row
                        .offsets
                        .iter()
                        .position(|offset| *offset == bracket)
                        .map(|index| row.counts.get(index).copied().unwrap_or(0))
                        .unwrap_or(0);
                    if let Some(sampling) = &sampling {
                        persons = sampling.scale_count(persons);
                    }
                    let value = RetentionValue { bracket, persons };
                    charge.cohort_value(&mut cohort, &value)?;
                    cohort.values.push(value);
                }
                charge.finish_cohort(&cohort)?;
                cohorts.push(cohort);
                Ok(())
            },
        )
        .await?;
        Ok((RetentionResult { cohorts, sampling }, read_rows))
    }
}

impl CompiledStickiness {
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    async fn execute(
        &self,
        reader: &clickhouse::Client,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<(StickinessResult, Option<u64>), clickhouse::error::Error> {
        // The window aggregate always yields one row, so an empty window still
        // reports its interval count with no buckets.
        let sql = guarded_sql(&self.sql, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let sampling = self.sampling.clone();
        let mut fetched: Option<StickinessRow> = None;
        let read_rows = for_each_row(
            reader_query(reader, &sql, &self.parameters),
            lease_guarded,
            |row: StickinessRow| {
                fetched = Some(row);
                Ok(())
            },
        )
        .await?;
        let Some(row) = fetched else {
            return Err(clickhouse::error::Error::Custom(
                "stickiness query returned no row".to_owned(),
            ));
        };
        let intervals = row.intervals;
        let prefix = format!("{{\"intervals\":{intervals},\"buckets\":[");
        let mut charge = Charge::new(budget, &prefix, &sampling_suffix(&sampling));
        let mut buckets = Vec::new();
        for (periods, persons) in row.periods.into_iter().zip(row.persons) {
            let persons = sampling
                .as_ref()
                .map(|estimate| estimate.scale_count(persons))
                .unwrap_or(persons);
            let bucket = StickinessBucket {
                periods: u32::try_from(periods).unwrap_or(u32::MAX),
                persons,
            };
            charge.charge(&bucket)?;
            buckets.push(bucket);
        }
        let result = StickinessResult {
            intervals,
            buckets,
            sampling,
        };
        Ok((result, read_rows))
    }
}

impl CompiledLifecycle {
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn parameters(&self) -> &[(String, Parameter)] {
        &self.parameters
    }

    async fn execute(
        &self,
        reader: &clickhouse::Client,
        lease_not_after: Option<chrono::DateTime<chrono::Utc>>,
        budget: Option<ResultBudget>,
    ) -> Result<(LifecycleResult, Option<u64>), clickhouse::error::Error> {
        let sql = guarded_sql(&self.sql, lease_not_after);
        let lease_guarded = lease_not_after.is_some();
        let sampling = self.sampling.clone();
        let mut charge = Charge::new(budget, "{\"intervals\":[", &sampling_suffix(&sampling));
        let mut intervals = Vec::new();
        let read_rows = for_each_row(
            reader_query(reader, &sql, &self.parameters),
            lease_guarded,
            |row: LifecycleRow| {
                let scale = |count: i64| {
                    sampling
                        .as_ref()
                        .map(|estimate| estimate.scale_signed(count))
                        .unwrap_or(count)
                };
                let interval = LifecycleInterval {
                    start_ms: row.start_ms,
                    new: scale(row.new),
                    returning: scale(row.returning),
                    resurrecting: scale(row.resurrecting),
                    dormant: scale(row.dormant),
                };
                charge.charge(&interval)?;
                intervals.push(interval);
                Ok(())
            },
        )
        .await?;
        Ok((LifecycleResult { intervals, sampling }, read_rows))
    }
}

fn reader_query(
    reader: &clickhouse::Client,
    sql: &str,
    parameters: &[(String, Parameter)],
) -> clickhouse::query::Query {
    let mut query = reader.query(sql);
    for (name, value) in parameters {
        query = query.with_setting(format!("param_{name}"), value.transport());
    }
    query
}

fn reject_common(insight: &Insight) -> Result<(), InsightError> {
    if insight.limit.is_some() {
        return Err(unsupported("top-N without breakdown"));
    }
    Ok(())
}

fn require_person(aggregation: &Aggregation) -> Result<(), InsightError> {
    match aggregation {
        Aggregation::Person => Ok(()),
        Aggregation::Group { .. } => Err(unsupported("group aggregation (no group store yet)")),
    }
}

struct ActorQuery {
    predicate: String,
}

fn actor_query(
    event: &RetentionEvent,
    definitions: &Definitions,
    identity: &str,
    parameters: &mut Vec<(String, Parameter)>,
    read: &ReadPlan<'_>,
) -> Result<ActorQuery, InsightError> {
    match event {
        RetentionEvent::Event { name } => {
            let bound = bind(parameters, Parameter::String(name.clone()));
            Ok(ActorQuery {
                predicate: format!("event = {bound}"),
            })
        }
        RetentionEvent::VirtualEvent { name } | RetentionEvent::Action { name } => {
            Ok(ActorQuery {
                predicate: derived::matcher_predicate(
                    name,
                    definitions,
                    identity,
                    parameters,
                    read,
                )?,
            })
        }
    }
}

fn base_parameters(project_id: &str, timezone: &str) -> Vec<(String, Parameter)> {

    vec![
        ("project".to_owned(), Parameter::String(project_id.to_owned())),
        (
            "timezone".to_owned(),
            Parameter::String(timezone.to_owned()),
        ),
    ]
}

/// A calendar unit of the project-timezone wall clock.
#[derive(Clone, Copy)]
enum CalendarUnit {
    Minute,
    Hour,
    Day,
    Week,
    Month,
}

impl CalendarUnit {
    /// The name `INTERVAL` and `dateDiff` take.
    fn sql(self) -> &'static str {
        match self {
            Self::Minute => "MINUTE",
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Week => "WEEK",
            Self::Month => "MONTH",
        }
    }

    /// The function that moves a bucket key by whole units. Minutes and hours
    /// move elapsed time; days, weeks and months move calendar dates.
    fn add(self) -> &'static str {
        match self {
            Self::Minute => "addMinutes",
            Self::Hour => "addHours",
            Self::Day => "addDays",
            Self::Week => "addWeeks",
            Self::Month => "addMonths",
        }
    }
}

impl From<crate::Interval> for CalendarUnit {
    fn from(interval: crate::Interval) -> Self {
        match interval {
            crate::Interval::Minute => Self::Minute,
            crate::Interval::Hour => Self::Hour,
            crate::Interval::Day => Self::Day,
            crate::Interval::Week => Self::Week,
            crate::Interval::Month => Self::Month,
        }
    }
}

impl From<crate::RetentionUnit> for CalendarUnit {
    fn from(unit: crate::RetentionUnit) -> Self {
        match unit {
            crate::RetentionUnit::Day => Self::Day,
            crate::RetentionUnit::Week => Self::Week,
            crate::RetentionUnit::Month => Self::Month,
        }
    }
}

/// The Trends bucket key of the project-timezone `unit` holding `instant`, in
/// epoch milliseconds. Every kind buckets through it, so boundaries, DST days
/// and midnight gaps agree with Trends.
fn bucket_ms(instant: &str, unit: CalendarUnit) -> String {
    bucket_key(instant, unit.sql())
}

/// `instant` as a DateTime64 in the project timezone. A Date, which a week or
/// month relative start is, becomes the project-timezone midnight it names.
fn zoned(instant: &str) -> String {
    format!("toDateTime64({instant}, 3, {{timezone:String}})")
}

/// `until - 1ms`. The unit holding it is the last one that begins before `until`.
fn last_instant(until: &str) -> String {
    format!("fromUnixTimestamp64Milli(toUnixTimestamp64Milli({}) - 1)", zoned(until))
}

/// The bucket key `count` units after the bucket keyed `key`. Minutes and hours
/// step elapsed time. Days, weeks and months step the local calendar date and
/// re-anchor at local noon, so a DST gap at midnight cannot land on the
/// previous day: noon is at least 11 hours from any midnight gap.
fn bucket_step(key: &str, unit: CalendarUnit, count: &str) -> String {
    match unit {
        CalendarUnit::Minute | CalendarUnit::Hour => format!(
            "toUnixTimestamp64Milli(toDateTime64(toStartOfInterval({add}(toTimeZone(fromUnixTimestamp64Milli({key}), {{timezone:String}}), {count}), INTERVAL 1 {unit}, {{timezone:String}}), 3, {{timezone:String}}))",
            add = unit.add(),
            unit = unit.sql(),
        ),
        CalendarUnit::Day | CalendarUnit::Week | CalendarUnit::Month => format!(
            "toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(addHours(toDateTime64({add}(toDate(toTimeZone(fromUnixTimestamp64Milli({key}), {{timezone:String}})), {count}), 3, {{timezone:String}}), 12), INTERVAL 1 {unit}, {{timezone:String}}), 3, {{timezone:String}}))",
            add = unit.add(),
            unit = unit.sql(),
        ),
    }
}

/// Whole units from the bucket keyed `first` to the one keyed `last`, counted on
/// the project-timezone calendar.
fn units_between(first: &str, last: &str, unit: CalendarUnit) -> String {
    format!(
        "dateDiff('{unit}', fromUnixTimestamp64Milli({first}), fromUnixTimestamp64Milli({last}), {{timezone:String}})",
        unit = unit.sql(),
    )
}

fn compile_retention(
    insight: &Insight,
    retention: &crate::Retention,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledRetention, InsightError> {
    reject_common(insight)?;
    require_person(&retention.aggregation)?;
    if retention
        .brackets
        .iter()
        .any(|bracket| *bracket > MAX_BRACKET)
    {
        return Err(unsupported(
            "retention brackets beyond 63 units from the cohort",
        ));
    }
    // Empty brackets reach every unit up to the cohort's horizon, which is at
    // most the window's unit count. Offsets past MAX_BRACKET are not counted, so
    // a longer window must name its brackets.
    let window = crate::validate::retention_window_buckets(&insight.date_range, retention.unit)?;
    if retention.brackets.is_empty() && window > u64::from(MAX_BRACKET) {
        return Err(unsupported(
            "default retention over more than 63 units; pass explicit brackets",
        ));
    }
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let start = actor_query(
        &retention.start,
        definitions,
        &identity,
        &mut parameters,
        read,
    )?;
    let returning = actor_query(
        &retention.returning,
        definitions,
        &identity,
        &mut parameters,
        read,
    )?;
    let filters = predicates(
        &insight.filters,
        &identity,
        insight.sampling.as_ref(),
        read,
        &mut parameters,
    )?;
    let source = plan.source(
        &identity,
        &mut parameters,
        insight.sampling.as_ref(),
        read,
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
    let unit = CalendarUnit::from(retention.unit);
    let bucket = bucket_ms("ts", unit);
    let last = bucket_ms(&last_instant(&until), unit);
    let since_at = zoned(&since);
    let until_at = zoned(&until);
    let width = MAX_BRACKET + 1;
    let horizon = units_between("cohort", "last_bucket", unit);
    let returned_offset = units_between("cohort", "u", unit);
    // Cohorts and offsets are whole units of the project-timezone calendar, keyed
    // by the Trends bucket. A return counts at its unit distance from the cohort.
    // Offset 0 is the cohort itself, which bracket 0 already counts. Starts and
    // returns are read only inside [since, until), so events at or after `until`
    // cannot change a cohort.
    let sql = format!(
        "WITH {last} AS last_bucket\nSELECT cohort AS start_ms, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32({width}))) AS offsets, sumForEach(arrayMap(offset -> toUInt64(offset = 0 OR has(returned, toInt64(offset))), range(toUInt32(0), toUInt32({width})))) AS counts, toUInt32(greatest({horizon}, 0)) AS horizon\nFROM (\nSELECT starts.cohort AS cohort, arrayFilter(x -> x > 0 AND x <= {max}, arrayMap(u -> {returned_offset}, returns.units)) AS returned\nFROM (\nSELECT {identity} AS person, {bucket} AS cohort\nFROM {source}\nWHERE {start} AND ts >= {since_at} AND ts < {until_at}{filters}\nGROUP BY person, cohort\n) AS starts\nLEFT JOIN (\nSELECT {identity} AS person, groupUniqArray({bucket}) AS units\nFROM {source}\nWHERE {returning} AND ts >= {since_at} AND ts < {until_at}{filters}\nGROUP BY person\n) AS returns ON returns.person = starts.person\n)\nGROUP BY cohort\nORDER BY cohort",
        max = MAX_BRACKET,
        identity = identity.as_str(),
        source = source.as_str(),
        filters = filters.as_str(),
        start = start.predicate,
        returning = returning.predicate,
    );
    Ok(CompiledRetention {
        sql,
        parameters,
        brackets: retention.brackets.clone(),
        sampling: crate::SamplingEstimate::from_request(insight.sampling.as_ref()),
        binding: read.binding(),
    })
}

fn compile_stickiness(
    insight: &Insight,
    stickiness: &crate::Stickiness,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledStickiness, InsightError> {
    reject_common(insight)?;
    require_person(&stickiness.aggregation)?;
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let event = actor_query(
        &stickiness.event,
        definitions,
        &identity,
        &mut parameters,
        read,
    )?;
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
    let unit = CalendarUnit::from(insight.interval);
    let bucket = bucket_ms("ts", unit);
    // `intervals` counts every interval from the one holding `since` through the
    // one holding `until - 1ms`. The histogram is an aggregate, so the query
    // yields one row even for an empty window and the count is still reported.
    let first = bucket_ms(&zoned(&since), unit);
    let last = bucket_ms(&last_instant(&until), unit);
    let span = units_between("first_bucket", "last_bucket", unit);
    let sql = format!(
        "WITH {first} AS first_bucket, {last} AS last_bucket\nSELECT toUInt32({span} + 1) AS intervals, arrayMap(pair -> pair.1, pairs) AS periods, arrayMap(pair -> pair.2, pairs) AS persons\nFROM (\nSELECT arraySort(pair -> pair.1, arrayZip(groupArray(periods), groupArray(persons))) AS pairs\nFROM (\nSELECT periods, count() AS persons\nFROM (\nSELECT person, uniqExactIf(bucket, bucket >= first_bucket AND bucket <= last_bucket) AS periods\nFROM (\nSELECT {identity} AS person, {bucket} AS bucket\nFROM {source}\nWHERE {event} AND ts >= {since_at} AND ts < {until_at}{filters}\n)\nGROUP BY person\n)\nWHERE periods > 0\nGROUP BY periods\n)\n)",
        identity = identity.as_str(),
        source = source.as_str(),
        since_at = zoned(&since),
        until_at = zoned(&until),
        filters = filters.as_str(),
        event = event.predicate,
    );
    Ok(CompiledStickiness {
        sql,
        parameters,
        sampling: crate::SamplingEstimate::from_request(insight.sampling.as_ref()),
        binding: read.binding(),
    })
}

fn compile_lifecycle(
    insight: &Insight,
    lifecycle: &crate::Lifecycle,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
    read: &ReadPlan<'_>,
) -> Result<CompiledLifecycle, InsightError> {
    reject_common(insight)?;
    require_person(&lifecycle.aggregation)?;
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    bind_sampling(&mut parameters, insight.sampling.as_ref());
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let event = actor_query(
        &lifecycle.event,
        definitions,
        &identity,
        &mut parameters,
        read,
    )?;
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
    let unit = CalendarUnit::from(insight.interval);
    let bucket = bucket_ms("ts", unit);
    let window_start = bucket_ms(&zoned(&since), unit);
    // The first interval beginning inside [since, until). The interval holding
    // `since` begins before the window unless `since` is a unit boundary. It is
    // read as the interval before the first displayed one, but never displayed.
    let first_inside = format!(
        "if(window_start = toUnixTimestamp64Milli({since_at}), window_start, {next})",
        since_at = zoned(&since),
        next = bucket_step("window_start", unit, "1"),
    );
    let last_bucket = bucket_ms(&last_instant(&until), unit);
    let span = units_between("first_inside", "last_bucket", unit);
    // One pass over each person's history builds `first_bucket` (the interval of
    // the first matching event ever, so lookback is unbounded), `seen` (every
    // interval with a matching event before `until`) and `active` (every interval
    // from `window_start` on with a matching event, so events before `since` in
    // the leading interval count as its activity). An active interval whose
    // predecessor is active is returning; a later-than-first interval whose
    // predecessor is not is resurrecting. A predecessor before `window_start` is
    // read from `seen`. Dormant is emitted at each inactive interval that follows
    // an active one and begins inside [first_inside, last_bucket].
    let statuses = format!(
        "arrayMap(b -> (b, multiIf(b = first_bucket, 'new', if({previous} < window_start, has(seen, {previous}), has(active, {previous})), 'returning', 'resurrecting')), arrayFilter(s -> s >= first_inside, active))",
        previous = bucket_step("b", unit, "-1"),
    );
    let dormant = format!(
        "arrayMap(p -> ({next}, 'dormant'), arrayFilter(p -> {next} >= first_inside AND {next} <= last_bucket AND NOT has(active, {next}), arrayConcat(active, arrayFilter(q -> q = {before_window}, seen))))",
        next = bucket_step("p", unit, "1"),
        before_window = bucket_step("window_start", unit, "-1"),
    );
    let series = bucket_step("first_inside", unit, "toInt64(i)");
    let sql = format!(
        "WITH {window_start} AS window_start, {first_inside} AS first_inside, {last_bucket} AS last_bucket\nSELECT series.bucket AS start_ms, counts.new AS new, counts.returning AS returning, counts.resurrecting AS resurrecting, counts.dormant AS dormant\nFROM (\nSELECT arrayJoin(arrayMap(i -> {series}, range(toUInt64(greatest({span} + 1, 0))))) AS bucket\n) AS series\nLEFT JOIN (\nSELECT change.1 AS bucket, toInt64(countIf(change.2 = 'new')) AS new, toInt64(countIf(change.2 = 'returning')) AS returning, toInt64(countIf(change.2 = 'resurrecting')) AS resurrecting, -toInt64(countIf(change.2 = 'dormant')) AS dormant\nFROM (\nSELECT arrayJoin(arrayConcat({statuses}, {dormant})) AS change\nFROM (\nSELECT person, min(bucket) AS first_bucket, groupUniqArray(bucket) AS seen, groupUniqArrayIf(bucket, bucket >= window_start) AS active\nFROM (\nSELECT {identity} AS person, {bucket} AS bucket, ts\nFROM {source}\nWHERE {event} AND ts < {until_at}{filters}\n)\nGROUP BY person\n)\n)\nGROUP BY bucket\n) AS counts ON counts.bucket = series.bucket\nORDER BY start_ms",
        identity = identity.as_str(),
        source = source.as_str(),
        until_at = zoned(&until),
        filters = filters.as_str(),
        event = event.predicate,
    );
    Ok(CompiledLifecycle {
        sql,
        parameters,
        sampling: crate::SamplingEstimate::from_request(insight.sampling.as_ref()),
        binding: read.binding(),
    })
}
