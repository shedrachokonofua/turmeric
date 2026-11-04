// Retention, stickiness and lifecycle compilation. All three resolve identity,
// reuse guarded sources, typed filters and the shared virtual-event expansion.
// Cohorting and buckets use the project timezone. Group aggregation has no
// store yet and is an explicit error.

/// Bracket 0 is the start unit; the next 63 cover one unit through this many
/// units later. The SQL builds a fixed 64-entry offset array per person, so
/// this cap bounds that width.
const MAX_BRACKET: u32 = 63;

/// One compiled retention query. An empty `brackets` list means the result
/// reports every unit from the cohort through the last unit that begins inside
/// the window. A nonempty list is those custom offsets, always after bracket 0.
#[derive(Debug)]
pub struct CompiledRetention {
    sql: String,
    parameters: Vec<(String, Parameter)>,
    brackets: Vec<u32>,
}

/// One compiled stickiness query. The interval count, including a partial
/// trailing interval, is computed by the query and attached to every row.
#[derive(Debug)]
pub struct CompiledStickiness {
    sql: String,
    parameters: Vec<(String, Parameter)>,
}

/// One compiled lifecycle query. Every interval that begins inside the window
/// is returned, including a partial trailing one, with dormant stored negative.
#[derive(Debug)]
pub struct CompiledLifecycle {
    sql: String,
    parameters: Vec<(String, Parameter)>,
}

/// Cohorts ordered by their start. Bracket 0 is the start unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionResult {
    pub cohorts: Vec<RetentionCohort>,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickinessResult {
    pub intervals: u32,
    pub buckets: Vec<StickinessBucket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StickinessBucket {
    /// Distinct intervals, from 1 through `intervals`.
    pub periods: u32,
    pub persons: u64,
}

/// Exactly one lifecycle status per actor per interval. `dormant` is negative.
/// An interval nobody occupied is present with every count zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleResult {
    pub intervals: Vec<LifecycleInterval>,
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
    ) -> Result<RetentionResult, clickhouse::error::Error> {
        let rows = reader_query(reader, &self.sql, &self.parameters)
            .fetch_all::<RetentionRow>()
            .await?;
        let mut cohorts = Vec::with_capacity(rows.len());
        for row in rows {
            // Custom brackets are the named offsets. The default is every unit
            // from the cohort through the last unit that begins before `until`.
            let brackets: Vec<u32> = if self.brackets.is_empty() {
                (0..=row.horizon).filter(|offset| *offset <= MAX_BRACKET).collect()
            } else {
                std::iter::once(0)
                    .chain(self.brackets.iter().copied())
                    .collect()
            };
            let mut values = Vec::with_capacity(brackets.len());
            for bracket in brackets {
                let persons = row
                    .offsets
                    .iter()
                    .position(|offset| *offset == bracket)
                    .map(|index| row.counts.get(index).copied().unwrap_or(0))
                    .unwrap_or(0);
                values.push(RetentionValue { bracket, persons });
            }
            cohorts.push(RetentionCohort {
                start_ms: row.start_ms,
                size: row.size,
                values,
            });
        }
        Ok(RetentionResult { cohorts })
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
    ) -> Result<StickinessResult, clickhouse::error::Error> {
        // The window aggregate always yields one row, so an empty window still
        // reports its interval count with no buckets.
        let row = reader_query(reader, &self.sql, &self.parameters)
            .fetch_one::<StickinessRow>()
            .await?;
        let buckets = row
            .periods
            .into_iter()
            .zip(row.persons)
            .map(|(periods, persons)| StickinessBucket {
                periods: u32::try_from(periods).unwrap_or(u32::MAX),
                persons,
            })
            .collect();
        Ok(StickinessResult {
            intervals: row.intervals,
            buckets,
        })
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
    ) -> Result<LifecycleResult, clickhouse::error::Error> {
        let rows = reader_query(reader, &self.sql, &self.parameters)
            .fetch_all::<LifecycleRow>()
            .await?;
        Ok(LifecycleResult {
            intervals: rows
                .into_iter()
                .map(|row| LifecycleInterval {
                    start_ms: row.start_ms,
                    new: row.new,
                    returning: row.returning,
                    resurrecting: row.resurrecting,
                    dormant: row.dormant,
                })
                .collect(),
        })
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
    for (present, name) in [
        (insight.filter_test_accounts, "test account filtering"),
        (!insight.bots.is_include(), "bot filtering"),
        (insight.sampling.is_some(), "sampling"),
        (insight.limit.is_some(), "top-N without breakdown"),
    ] {
        if present {
            return Err(unsupported(name));
        }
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
                predicate: derived::matcher_predicate(name, definitions, identity, parameters)?,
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

    /// Calendar arithmetic that adds whole units to a naive wall-clock value.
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

/// Naive project-timezone wall clock of an instant: the instant shifted by the
/// zone's offset at that instant, carried as a UTC-typed DateTime64. Calendar
/// arithmetic on it follows local dates and never sees DST.
fn local_wall_clock(instant: &str) -> String {
    format!(
        "toDateTime64(fromUnixTimestamp64Milli(toUnixTimestamp64Milli({instant}) + timeZoneOffset(toDateTime({instant}, {{timezone:String}})) * 1000), 3, 'UTC')"
    )
}

/// Start of the calendar unit containing a naive wall-clock value. Weeks start
/// Monday, which is `toStartOfInterval`'s alignment.
fn unit_start(local: &str, unit: CalendarUnit) -> String {
    format!("toStartOfInterval({local}, INTERVAL 1 {})", unit.sql())
}

/// Whole calendar units added to a naive wall-clock value.
fn unit_add(local: &str, unit: CalendarUnit, count: &str) -> String {
    format!("{}({local}, {count})", unit.add())
}

/// `until - 1ms`. The unit holding it is the last one that begins before `until`.
fn last_instant(until: &str) -> String {
    format!("fromUnixTimestamp64Milli(toUnixTimestamp64Milli({until}) - 1)")
}

/// UTC epoch milliseconds of a naive project-timezone wall-clock value.
/// ClickHouse resolves the wall time in the project timezone, so DST gaps and
/// folds follow its rules. Only aggregated rows reach this, never raw events.
fn instant_ms(local: &str) -> String {
    format!(
        "toUnixTimestamp64Milli(toDateTime64(toDateTime(toString(toDateTime({local}, 'UTC')), {{timezone:String}}), 3))"
    )
}

fn compile_retention(
    insight: &Insight,
    retention: &crate::Retention,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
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
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let start = actor_query(&retention.start, definitions, &identity, &mut parameters)?;
    let returning = actor_query(
        &retention.returning,
        definitions,
        &identity,
        &mut parameters,
    )?;
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let source = plan.source(&identity, &mut parameters)?;
    let unit = CalendarUnit::from(retention.unit);
    let cohort = unit_start(&local_wall_clock("ts"), unit);
    let last = unit_start(&local_wall_clock(&last_instant(&until)), unit);
    let width = MAX_BRACKET + 1;
    // Cohorts and offsets are calendar units of the project-timezone wall clock.
    // A return counts at its unit distance from the cohort. Offset 0 is the
    // cohort itself, which bracket 0 already counts. Returns are read only inside
    // [since, until), so events at or after `until` cannot change a cohort.
    let sql = format!(
        "WITH {last} AS last_bucket\nSELECT {ms} AS start_ms, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32({width}))) AS offsets, sumForEach(arrayMap(offset -> toUInt64(offset = 0 OR has(returned, toInt64(offset))), range(toUInt32(0), toUInt32({width})))) AS counts, toUInt32(greatest(dateDiff('{unit}', cohort, last_bucket, 'UTC'), 0)) AS horizon\nFROM (\nSELECT starts.cohort AS cohort, arrayFilter(x -> x > 0 AND x <= {max}, arrayMap(u -> dateDiff('{unit}', cohort, u, 'UTC'), returns.units)) AS returned\nFROM (\nSELECT {identity} AS person, {cohort} AS cohort\nFROM {source}\nWHERE {start} AND ts >= {since} AND ts < {until}{filters}\nGROUP BY person, cohort\n) AS starts\nLEFT JOIN (\nSELECT {identity} AS person, groupUniqArray({cohort}) AS units\nFROM {source}\nWHERE {returning} AND ts >= {since} AND ts < {until}{filters}\nGROUP BY person\n) AS returns ON returns.person = starts.person\n)\nGROUP BY cohort\nORDER BY cohort",
        ms = instant_ms(&cohort),
        unit = unit.sql(),
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        start = start.predicate,
        returning = returning.predicate,
        max = MAX_BRACKET,
    );
    Ok(CompiledRetention {
        sql,
        parameters,
        brackets: retention.brackets.clone(),
    })
}

fn compile_stickiness(
    insight: &Insight,
    stickiness: &crate::Stickiness,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
) -> Result<CompiledStickiness, InsightError> {
    reject_common(insight)?;
    require_person(&stickiness.aggregation)?;
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let event = actor_query(&stickiness.event, definitions, &identity, &mut parameters)?;
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let source = plan.source(&identity, &mut parameters)?;
    let unit = CalendarUnit::from(insight.interval);
    let bucket = unit_start(&local_wall_clock("ts"), unit);
    // `intervals` counts every interval from the one holding `since` through the
    // one holding `until - 1ms`. The histogram is an aggregate, so the query
    // yields one row even for an empty window and the count is still reported.
    let first = unit_start(&local_wall_clock(&since), unit);
    let last = unit_start(&local_wall_clock(&last_instant(&until)), unit);
    let sql = format!(
        "WITH {first} AS first_bucket, {last} AS last_bucket\nSELECT toUInt32(dateDiff('{unit}', first_bucket, last_bucket, 'UTC') + 1) AS intervals, arrayMap(pair -> pair.1, pairs) AS periods, arrayMap(pair -> pair.2, pairs) AS persons\nFROM (\nSELECT arraySort(pair -> pair.1, arrayZip(groupArray(periods), groupArray(persons))) AS pairs\nFROM (\nSELECT periods, count() AS persons\nFROM (\nSELECT person, uniqExactIf(bucket, bucket >= first_bucket AND bucket <= last_bucket) AS periods\nFROM (\nSELECT {identity} AS person, {bucket} AS bucket\nFROM {source}\nWHERE {event} AND ts >= {since} AND ts < {until}{filters}\n)\nGROUP BY person\n)\nWHERE periods > 0\nGROUP BY periods\n)\n)",
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        event = event.predicate,
        unit = unit.sql(),
    );
    Ok(CompiledStickiness { sql, parameters })
}

fn compile_lifecycle(
    insight: &Insight,
    lifecycle: &crate::Lifecycle,
    context: CompileContext<'_>,
    identity: String,
    definitions: &Definitions,
    plan: &derived::DerivedPlan,
) -> Result<CompiledLifecycle, InsightError> {
    reject_common(insight)?;
    require_person(&lifecycle.aggregation)?;
    let now = context.now;
    let mut parameters = base_parameters(context.project_id, context.timezone);
    let DateWindows { since, until, .. } =
        date_windows(&insight.date_range, now, false, &mut parameters)?;
    let event = actor_query(&lifecycle.event, definitions, &identity, &mut parameters)?;
    let filters = predicates(&insight.filters, &identity, &mut parameters)?;
    let source = plan.source(&identity, &mut parameters)?;
    let unit = CalendarUnit::from(insight.interval);
    let bucket = unit_start(&local_wall_clock("ts"), unit);
    let window_start = unit_start(&local_wall_clock(&since), unit);
    let last_bucket = unit_start(&local_wall_clock(&last_instant(&until)), unit);
    // One pass over each person's history builds `first_bucket` (the interval of
    // the first matching event ever, so lookback is unbounded), `seen` (every
    // interval with a matching event before `until`) and `active` (intervals
    // with an event inside the window). An active interval whose predecessor is
    // active is returning; a later-than-first interval whose predecessor is not
    // is resurrecting. The predecessor of the first displayed interval is read
    // from `seen`, so it can be dormant or returning. Dormant is emitted at each
    // inactive interval that follows an active one and begins inside the window.
    let statuses = format!(
        "arrayMap(b -> (b, multiIf(b = first_bucket, 'new', if({previous} < window_start, has(seen, {previous}), has(active, {previous})), 'returning', 'resurrecting')), active)",
        previous = unit_add("b", unit, "-1"),
    );
    let dormant = format!(
        "arrayMap(p -> ({next}, 'dormant'), arrayFilter(p -> {next} <= last_bucket AND NOT has(active, {next}), arrayConcat(active, arrayFilter(q -> q = {before_window}, seen))))",
        next = unit_add("p", unit, "1"),
        before_window = unit_add("window_start", unit, "-1"),
    );
    let sql = format!(
        "WITH {window_start} AS window_start, {last_bucket} AS last_bucket\nSELECT {ms} AS start_ms, counts.new AS new, counts.returning AS returning, counts.resurrecting AS resurrecting, counts.dormant AS dormant\nFROM (\nSELECT arrayJoin(arrayMap(i -> {series}, range(toUInt64(dateDiff('{unit}', window_start, last_bucket, 'UTC') + 1)))) AS bucket\n) AS series\nLEFT JOIN (\nSELECT change.1 AS bucket, toInt64(countIf(change.2 = 'new')) AS new, toInt64(countIf(change.2 = 'returning')) AS returning, toInt64(countIf(change.2 = 'resurrecting')) AS resurrecting, -toInt64(countIf(change.2 = 'dormant')) AS dormant\nFROM (\nSELECT arrayJoin(arrayConcat({statuses}, {dormant})) AS change\nFROM (\nSELECT {identity} AS person, min(bucket) AS first_bucket, groupUniqArray(bucket) AS seen, groupUniqArrayIf(bucket, ts >= {since}) AS active\nFROM (\nSELECT {identity} AS person, {bucket} AS bucket, ts\nFROM {source}\nWHERE {event} AND ts < {until}{filters}\n)\nGROUP BY person\n)\n)\nGROUP BY bucket\n) AS counts ON counts.bucket = series.bucket\nORDER BY start_ms",
        ms = instant_ms("series.bucket"),
        series = unit_add("window_start", unit, "toInt64(i)"),
        unit = unit.sql(),
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        event = event.predicate,
    );
    Ok(CompiledLifecycle { sql, parameters })
}
