// Retention, stickiness and lifecycle compilation. All three resolve identity,
// reuse guarded sources, typed filters and the shared virtual-event expansion.
// Cohorting and buckets use the project timezone. Group aggregation has no
// store yet and is an explicit error.

/// `retention()` takes a fixed condition list. Bracket 0 is its first
/// condition; the next 63 cover one unit through this many units later.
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
    cohort: i64,
    size: u64,
    offsets: Vec<u32>,
    counts: Vec<u64>,
    horizon: u32,
}

#[derive(clickhouse::Row, Deserialize)]
struct StickinessRow {
    periods: u64,
    persons: u64,
    intervals: u32,
}

#[derive(clickhouse::Row, Deserialize)]
struct LifecycleRow {
    bucket: i64,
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
                start_ms: row.cohort,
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
        let rows = reader_query(reader, &self.sql, &self.parameters)
            .fetch_all::<StickinessRow>()
            .await?;
        let mut intervals = 0;
        let mut buckets = Vec::with_capacity(rows.len());
        for row in rows {
            intervals = row.intervals;
            buckets.push(StickinessBucket {
                periods: u32::try_from(row.periods).unwrap_or(u32::MAX),
                persons: row.persons,
            });
        }
        Ok(StickinessResult { intervals, buckets })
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
        if std::env::var("TURMERIC_DEBUG_LIFECYCLE").is_ok() {
            eprintln!("LIFECYCLE_SQL {}", self.sql);
        }
        let rows = reader_query(reader, &self.sql, &self.parameters)
            .fetch_all::<LifecycleRow>()
            .await?;
        Ok(LifecycleResult {
            intervals: rows
                .into_iter()
                .map(|row| LifecycleInterval {
                    start_ms: row.bucket,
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

/// Project-timezone unit start as UTC epoch milliseconds. Weeks start Monday,
/// which is ClickHouse's default for `toStartOfInterval`.
fn bucket(timestamp: &str, unit: &str) -> String {
    format!(
        "toUnixTimestamp64Milli(toDateTime64(toStartOfInterval({timestamp}, INTERVAL 1 {unit}, {{timezone:String}}), 3))"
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
    let unit = retention.unit.as_str().to_ascii_uppercase();
    let cohort = bucket("ts", &unit);
    // Bracket 0 is the constant first condition: `retention()` reports it for
    // every grouped row. Each later condition names the returning event at
    // that exact unit offset. A returning event before the actor's first start
    // in the cohort does not count, because the join keeps events at or after
    // that start.
    let width = MAX_BRACKET + 1;
    let returning_predicate = returning.predicate.clone();
    let returning = ActorQuery { predicate: returning_predicate.clone() };
    // Recurring cohorts: every start occurrence opens the cohort of its own
    // unit, so one person can belong to several. The actor's first start in
    // the unit is the anchor later events are measured against.
    let sql = format!(
        "SELECT cohort, count() AS size, arrayMap(i -> toUInt32(i), range(toUInt32(0), toUInt32({width}))) AS offsets, arrayMap(i -> countIf(bitTest(mask, i)), range(toUInt32(0), toUInt32({width}))) AS counts, toUInt32(greatest(dateDiff('{unit}', toDateTime(fromUnixTimestamp64Milli(cohort)), toDateTime({until})), 0)) AS horizon\nFROM (\nSELECT person, cohort, retention(arrayFlatten([[toUInt8(1)], arrayMap(offset -> toUInt8(has(returned, toInt64(offset))), range(toUInt32(1), toUInt32({width})))])) AS mask FROM (SELECT person, cohort, arraySort(arrayFilter(x -> x > 0, arrayMap(ts -> dateDiff('{unit}', toDateTime(fromUnixTimestamp64Milli(cohort)), toDateTime(ts)), groupArrayIf(ts, captured_returning)))) AS returned\nFROM (\nSELECT {identity} AS person, {cohort} AS cohort, min(ts) AS start_ts\nFROM {source}\nWHERE {start} AND ts >= {since} AND ts < {until}{filters}\nGROUP BY person, cohort\n) AS starts\nINNER JOIN (\nSELECT {identity} AS person, ts, toUInt8({returning_predicate}) AS captured_returning\nFROM {source}\nWHERE (({start}) OR ({returning_predicate})) AND ts >= {since}{filters}\n) AS events ON events.person = starts.person AND events.ts >= starts.start_ts\nGROUP BY person, cohort) AS returns\n)\nGROUP BY cohort\nORDER BY cohort",
        start = start.predicate,
        returning_predicate = returning.predicate,
        cohort = cohort,
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        unit = unit.as_str(),
        width = width,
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
    let unit = insight.interval.as_str().to_ascii_uppercase();
    let interval = bucket("ts", &unit);
    // Every interval that begins before the window ends, including the partial
    // current one. The count is computed, not a literal. `window_start` is
    // named once so the interval expression is not nested into itself.
    let window_start = bucket(&since, &unit);
    let sql = format!(
        "WITH {window_start} AS window_start\nSELECT periods, persons, toUInt32(dateDiff('{unit}', toDateTime(fromUnixTimestamp64Milli(window_start)), toDateTime({until})) + 1) AS intervals FROM (\nSELECT periods, count() AS persons\nFROM (\nSELECT person, uniqExact(interval_of) AS periods\nFROM (\nSELECT {identity} AS person, {interval} AS interval_of\nFROM {source}\nWHERE {event} AND ts >= {since} AND ts < {until}{filters}\n)\nGROUP BY person\n)\nGROUP BY periods\n)\nORDER BY periods",
        event = event.predicate,
        interval = interval.as_str(),
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        unit = unit.as_str(),
        window_start = window_start.as_str(),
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
    let unit = insight.interval.as_str().to_ascii_uppercase();
    let interval = bucket("ts", &unit);
    let window_start = bucket(&since, &unit);
    let first_bucket = bucket("first_ts", &unit);
    // Lookback is the person's first matching event in the whole project, not
    // the chart window. `new` is that first event's own interval. Activity in
    // the interval immediately before the window makes the first displayed
    // interval dormant or returning; anything earlier is resurrecting.
    //
    // Bucket numbers are whole milliseconds, so the previous interval is one
    // calendar unit earlier, not `bucket - 1`. The dormant arm emits the
    // following interval and only while that interval begins inside the window.
    
    let sql = format!(
        "WITH {window_start} AS window_start\nSELECT bucket, toInt64(countIf(status = 'new')) AS new, toInt64(countIf(status = 'returning')) AS returning, toInt64(countIf(status = 'resurrecting')) AS resurrecting, -toInt64(countIf(status = 'dormant')) AS dormant\nFROM (\nSELECT person, bucket, multiIf(bucket = first_bucket, 'new', has(seen, prev), 'returning', 'resurrecting') AS status\nFROM (\nSELECT person, bucket, toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli(bucket) - INTERVAL 1 {unit}, 3)) AS prev\nFROM (\nSELECT {identity} AS person, {interval} AS bucket\nFROM {source}\nWHERE {event} AND ts >= {since} AND ts < {until}{filters}\n)\nGROUP BY person, bucket\n) AS active\nINNER JOIN (\nSELECT person, {first_bucket} AS first_bucket, groupArray(bucket) AS seen\nFROM (\nSELECT {identity} AS person, {interval} AS bucket, min(ts) OVER (PARTITION BY {identity}) AS first_ts\nFROM {source}\nWHERE {event} AND ts < {until}{filters}\n)\nGROUP BY person, first_bucket\n) AS history ON history.person = active.person\nUNION ALL\nSELECT person, next_bucket AS bucket, 'dormant' AS status\nFROM (\nSELECT person, bucket, toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli(bucket) + INTERVAL 1 {unit}, 3)) AS next_bucket\nFROM (\nSELECT {identity} AS person, {interval} AS bucket\nFROM {source}\nWHERE {event} AND ts >= toUnixTimestamp64Milli(toDateTime64(fromUnixTimestamp64Milli(window_start) - INTERVAL 1 {unit}, 3)) AND ts < {until}{filters}\n)\nGROUP BY person, bucket\n) AS previous\nANTI LEFT JOIN (\nSELECT person, bucket\nFROM (\nSELECT {identity} AS person, {interval} AS bucket\nFROM {source}\nWHERE {event} AND ts >= {since} AND ts < {until}{filters}\n)\nGROUP BY person, bucket\n) AS current ON current.person = previous.person AND current.bucket = previous.next_bucket\nWHERE next_bucket >= window_start AND next_bucket < toUnixTimestamp64Milli(toDateTime64({until}, 3))\n)\nGROUP BY bucket\nORDER BY bucket",
        event = event.predicate,
        interval = interval.as_str(),
        identity = identity.as_str(),
        source = source.as_str(),
        since = since.as_str(),
        until = until.as_str(),
        filters = filters.as_str(),
        unit = unit.as_str(),
        window_start = window_start.as_str(),
        first_bucket = first_bucket.as_str(),
    );
    Ok(CompiledLifecycle { sql, parameters })
}
