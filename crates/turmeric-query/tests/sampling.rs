//! Opt-in actor sampling against real ClickHouse (spec §11).
//!
//! One seeded population feeds every executed insight variant. Each expected
//! value is computed from the seeded events of the actors the predicate keeps,
//! per day, so no expectation depends on which actors the hash picks. Additive
//! counts are the sample times `1_000_000 / kept_slots`. Averages, ratios of
//! counts and funnel timings are measured on the sample and are not multiplied.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use turmeric_query::{
    FunnelStepResult, Insight, LifecycleInterval, QueryResult, RetentionCohort, SamplingEstimate,
    SeriesResult, StickinessBucket, compile,
};

#[path = "support.rs"]
mod support;

static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const SINCE: &str = "2026-06-01T00:00:00Z";
const UNTIL: &str = "2026-06-04T00:00:00Z";
const FACTOR: f64 = 0.25;
const PEOPLE: usize = 40;
/// Events with no distinct id share the empty identity: one actor.
const ANON: &str = "anon-session";
const ANON_N: i64 = 9;
const DAY_MS: i64 = 86_400_000;
/// The insight variants this file executes. Paths is refused as unsupported
/// before any sampling applies.
const NAMES: [&str; 6] = [
    "trends",
    "ratio",
    "funnel",
    "retention",
    "stickiness",
    "lifecycle",
];

fn context(project: &str) -> turmeric_query::CompileContext<'_> {
    turmeric_query::CompileContext {
        project_id: project,
        timezone: "UTC",
        now: "2026-06-04T00:00:00Z".parse().unwrap(),
    }
}

fn base(kind: Value) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "insight": kind,
    }))
    .unwrap()
}

fn with_factor(mut insight: Insight, factor: Option<f64>) -> Insight {
    insight.sampling = factor.map(|factor| turmeric_query::Sampling { factor });
    insight
}

fn trends() -> Insight {
    base(json!({
        "kind": "trends",
        "series": [
            {"source": "event", "name": "view", "math": {"type": "total"}},
            {"source": "event", "name": "view", "math": {"type": "unique_persons"}},
            {"source": "event", "name": "view", "math": {"type": "unique_sessions"}},
            {"source": "event", "name": "view", "math": {"type": "sum", "key": "n"}},
            {"source": "event", "name": "view", "math": {"type": "avg", "key": "n"}},
            {"source": "event", "name": "view", "math": {"type": "unique_property", "key": "n"}}
        ],
        "display": "line"
    }))
}

fn ratio() -> Insight {
    base(json!({
        "kind": "trends",
        "series": [
            {"source": "event", "name": "buy", "math": {"type": "total"}},
            {"source": "event", "name": "view", "math": {"type": "total"}}
        ],
        "formula": "A / B",
        "display": "line"
    }))
}

fn funnel() -> Insight {
    base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 1, "unit": "day"},
        "time_to_convert": true
    }))
}

fn retention() -> Insight {
    base(json!({
        "kind": "retention",
        "start": {"source": "event", "name": "view"},
        "returning": {"source": "event", "name": "buy"},
        "unit": "day",
        "aggregation": {"by": "person"},
        "brackets": [1]
    }))
}

fn stickiness() -> Insight {
    base(json!({
        "kind": "stickiness",
        "event": {"source": "event", "name": "view"},
        "aggregation": {"by": "person"}
    }))
}

fn lifecycle() -> Insight {
    base(json!({
        "kind": "lifecycle",
        "event": {"source": "event", "name": "view"},
        "aggregation": {"by": "person"}
    }))
}

fn insight(name: &str) -> Insight {
    match name {
        "trends" => trends(),
        "ratio" => ratio(),
        "funnel" => funnel(),
        "retention" => retention(),
        "stickiness" => stickiness(),
        "lifecycle" => lifecycle(),
        other => panic!("unknown insight {other}"),
    }
}

#[derive(clickhouse::Row, serde::Serialize)]
struct Seed {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: uuid::Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    sent_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    properties: String,
    person_properties: String,
    groups: std::collections::BTreeMap<String, String>,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

/// One seeded event. An empty `person` is the empty identity, which is one actor
/// shared by every event with no distinct id. `hours` is the offset from `SINCE`.
#[derive(Clone, Debug)]
struct Ev {
    person: String,
    session: String,
    hours: i64,
    event: &'static str,
    n: i64,
}

impl Ev {
    fn actor(&self) -> &str {
        &self.person
    }

    fn day(&self) -> i64 {
        self.hours.div_euclid(24)
    }
}

fn ev(person: &str, session: &str, hours: i64, event: &'static str, n: i64) -> Ev {
    Ev {
        person: person.to_owned(),
        session: session.to_owned(),
        hours,
        event,
        n,
    }
}

/// Identified actor `i` views on day 0 and day 1 and buys an hour after its
/// day-1 view, so it enters a funnel, converts, returns and is sticky. The
/// anonymous actor views and buys on day 0 with no distinct id.
fn population() -> Vec<Ev> {
    let mut events = Vec::new();
    for index in 0..PEOPLE {
        let person = format!("p{index:02}");
        let n = (index % 5) as i64 + 1;
        let second = format!("s{index}b");
        events.push(ev(&person, &format!("s{index}a"), 1, "view", n));
        events.push(ev(&person, &second, 26, "view", n));
        events.push(ev(&person, &second, 27, "buy", n));
    }
    events.push(ev("", ANON, 4, "view", ANON_N));
    events.push(ev("", ANON, 5, "buy", ANON_N));
    events
}

fn population_keys() -> Vec<String> {
    (0..PEOPLE)
        .map(|index| format!("p{index:02}"))
        .chain([String::new()])
        .collect()
}

fn kept_slots() -> u64 {
    (FACTOR * 1_000_000.0).round() as u64
}

fn seed_row(project: &str, id: u128, event: &Ev) -> Seed {
    let ts = SINCE.parse::<DateTime<Utc>>().unwrap() + chrono::Duration::hours(event.hours);
    Seed {
        project_id: project.to_owned(),
        uuid: uuid::Uuid::from_u128(id),
        event: event.event.to_owned(),
        distinct_id: event.person.clone(),
        session_id: event.session.clone(),
        ts,
        client_ts: ts,
        sent_at: ts,
        received_at: ts,
        properties: json!({"n": event.n}).to_string(),
        person_properties: "{}".to_owned(),
        groups: std::collections::BTreeMap::new(),
        release: String::new(),
        trace_id: String::new(),
        span_id: String::new(),
        batch_id: String::new(),
        expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
    }
}

async fn insert(admin: &clickhouse::Client, rows: &[Seed]) {
    let mut insert = admin
        .insert_unescaped::<Seed>("turmeric.events")
        .await
        .unwrap();
    for row in rows {
        insert.write(row).await.unwrap();
    }
    insert.end().await.unwrap();
}

async fn provision(admin: &clickhouse::Client, url: &str, id: &str) -> clickhouse::Client {
    let project = turmeric_control::Project {
        id: uuid::Uuid::new_v4(),
        org_id: uuid::Uuid::new_v4(),
        slug: id.to_owned(),
        name: id.to_owned(),
        ch_project_id: id.to_owned(),
        created_at: Utc::now(),
    };
    let credentials = turmeric_chaccess::ensure_project(admin, &project)
        .await
        .unwrap();
    turmeric_store::client(url, &credentials.user, &credentials.password)
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Actor {
    actor: String,
}

/// The keys in `keys` that the predicate keeps for `project` at the test
/// factor, hashed the way the source leaf hashes an actor key.
async fn membership(
    admin: &clickhouse::Client,
    project: &str,
    keys: &[String],
) -> BTreeSet<String> {
    let listed = keys
        .iter()
        .map(|key| format!("'{key}'"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT actor FROM (SELECT arrayJoin([{listed}]) AS actor) \
         WHERE cityHash64({{project:String}}, actor) % 1000000 < {}",
        kept_slots()
    );
    admin
        .query(&sql)
        .with_setting("param_project", project)
        .fetch_all::<Actor>()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.actor)
        .collect()
}

/// A project id whose sample keeps the anonymous actor and between five and
/// thirty-five identified actors, so every actor path is exercised. The id is
/// random per run, so the search retries until a candidate qualifies.
async fn pick_project(admin: &clickhouse::Client) -> String {
    let keys = population_keys();
    for _ in 0..64 {
        let id = format!("sample-{}", uuid::Uuid::new_v4().simple());
        let kept = membership(admin, &id, &keys).await;
        let people = kept.iter().filter(|key| key.starts_with('p')).count();
        if (5..=35).contains(&people) && kept.contains("") {
            return id;
        }
    }
    panic!("no project id kept a usable sample in 64 tries");
}

/// The actors of the stored views that the predicate keeps, using the same
/// actor expression and hash as the source leaf.
async fn kept_actors(admin: &clickhouse::Client, project: &str) -> BTreeSet<String> {
    let sql = format!(
        "SELECT DISTINCT dictGetOrDefault('turmeric.person_identity_{project}', 'person_id', tuple(distinct_id), distinct_id) AS actor \
         FROM turmeric.events \
         WHERE project_id = {{project:String}} AND event = 'view' \
         AND cityHash64(project_id, actor) % 1000000 < toUInt32(round({{factor:Float64}} * 1000000)) \
         ORDER BY actor"
    );
    admin
        .query(&sql)
        .with_setting("param_project", project)
        .with_setting("param_factor", FACTOR.to_string())
        .fetch_all::<Actor>()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.actor)
        .collect()
}

fn day_ms(day: i64) -> i64 {
    SINCE.parse::<DateTime<Utc>>().unwrap().timestamp_millis() + day * DAY_MS
}

fn number(value: &Option<serde_json::Number>) -> f64 {
    value
        .as_ref()
        .and_then(serde_json::Number::as_f64)
        .expect("numeric bucket")
}

/// The value of the bucket starting at `start_ms`. An omitted bucket is zero.
fn at_day(series: &SeriesResult, start_ms: i64) -> f64 {
    series
        .buckets
        .iter()
        .find(|bucket| bucket.start_ms == start_ms)
        .map_or(0.0, |bucket| number(&bucket.value))
}

fn assert_close(label: &str, actual: f64, expected: f64) {
    let tolerance = (expected.abs() * 1e-9).max(1e-9);
    assert!(
        (actual - expected).abs() <= tolerance,
        "{label}: {actual} != {expected}"
    );
}

fn estimate_of(result: &QueryResult) -> Option<&SamplingEstimate> {
    match result {
        QueryResult::Trends(result) => result.sampling.as_ref(),
        QueryResult::Funnels(result) => result.sampling.as_ref(),
        QueryResult::Retention(result) => result.sampling.as_ref(),
        QueryResult::Stickiness(result) => result.sampling.as_ref(),
        QueryResult::Lifecycle(result) => result.sampling.as_ref(),
    }
}

async fn run(insight: &Insight, project: &str, reader: &clickhouse::Client) -> QueryResult {
    compile(insight, context(project))
        .unwrap()
        .execute(reader)
        .await
        .unwrap()
}

/// What the kept actors did on `day`.
#[derive(Default)]
struct Day {
    views: u64,
    buys: u64,
    persons: BTreeSet<String>,
    sessions: BTreeSet<String>,
    sum: i64,
    values: BTreeSet<i64>,
}

fn tally(events: &[Ev], kept: &BTreeSet<String>, day: i64) -> Day {
    let mut out = Day::default();
    for event in events
        .iter()
        .filter(|event| event.day() == day && kept.contains(event.actor()))
    {
        match event.event {
            "view" => {
                out.views += 1;
                out.persons.insert(event.actor().to_owned());
                out.sessions.insert(event.session.clone());
                out.sum += event.n;
                out.values.insert(event.n);
            }
            "buy" => out.buys += 1,
            other => unreachable!("unexpected event {other}"),
        }
    }
    out
}

/// For each kept actor, the days on which it has `event`.
fn active_days(
    events: &[Ev],
    kept: &BTreeSet<String>,
    event: &str,
) -> BTreeMap<String, BTreeSet<i64>> {
    let mut out: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    for found in events
        .iter()
        .filter(|found| found.event == event && kept.contains(found.actor()))
    {
        out.entry(found.actor().to_owned())
            .or_default()
            .insert(found.day());
    }
    out
}

/// Actors with a buy one to 24 hours after one of their views: the one-day
/// conversion window of the funnel in this file.
fn converted_actors(events: &[Ev], kept: &BTreeSet<String>) -> BTreeSet<String> {
    events
        .iter()
        .filter(|buy| buy.event == "buy" && kept.contains(buy.actor()))
        .filter(|buy| {
            events.iter().any(|view| {
                view.event == "view"
                    && view.actor() == buy.actor()
                    && (1..=24).contains(&(buy.hours - view.hours))
            })
        })
        .map(|buy| buy.actor().to_owned())
        .collect()
}

fn expect_trends(series: &[SeriesResult], events: &[Ev], kept: &BTreeSet<String>, scale: f64) {
    for day in 0..=1 {
        let t = tally(events, kept, day);
        let start = day_ms(day);
        let got = |index: usize| at_day(&series[index], start);
        assert_close(&format!("views {day}"), got(0), t.views as f64 * scale);
        assert_close(
            &format!("unique persons {day}"),
            got(1),
            t.persons.len() as f64 * scale,
        );
        // A session can span actors, so its sample count is not additive.
        assert_close(
            &format!("distinct sessions {day}"),
            got(2),
            t.sessions.len() as f64,
        );
        assert_close(&format!("sum n {day}"), got(3), t.sum as f64 * scale);
        // An average is the sample mean and is never multiplied by the scale.
        assert_close(
            &format!("avg n {day}"),
            got(4),
            t.sum as f64 / t.views as f64,
        );
        // Distinct values are not additive over actors: unscaled, a lower bound.
        assert_close(
            &format!("distinct n values {day}"),
            got(5),
            t.values.len() as f64,
        );
    }
}

fn expect_ratio(series: &SeriesResult, events: &[Ev], kept: &BTreeSet<String>) {
    for day in 0..=1 {
        let t = tally(events, kept, day);
        assert_close(
            &format!("buys over views {day}"),
            at_day(series, day_ms(day)),
            t.buys as f64 / t.views as f64,
        );
    }
}

fn expect_funnel(steps: &[FunnelStepResult], events: &[Ev], kept: &BTreeSet<String>, scale: f64) {
    let entrants = active_days(events, kept, "view").len() as f64;
    let converted = converted_actors(events, kept).len() as f64;
    assert_close("entry persons", steps[0].persons as f64, entrants * scale);
    assert_close(
        "converted persons",
        steps[1].persons as f64,
        converted * scale,
    );
    assert_close(
        "conversion rate",
        steps[1].conversion_rate.unwrap(),
        converted / entrants,
    );
    assert_close(
        "drop-off",
        steps[1].drop_off as f64,
        (entrants - converted) * scale,
    );
    assert_eq!(steps[0].drop_off, 0);
    // Every converting attempt in this population takes one hour, so the mean
    // over the sample is one hour. It is a time, not a count, and is not scaled.
    assert_close(
        "mean seconds to convert",
        steps[1].average_time_seconds.seconds().unwrap(),
        3600.0,
    );
}

fn expect_retention(
    cohorts: &[RetentionCohort],
    events: &[Ev],
    kept: &BTreeSet<String>,
    scale: f64,
) {
    let views = active_days(events, kept, "view");
    let buys = active_days(events, kept, "buy");
    for day in 0..=1 {
        let size = views.values().filter(|days| days.contains(&day)).count();
        let returned = views
            .iter()
            .filter(|(actor, days)| {
                days.contains(&day) && buys.get(*actor).is_some_and(|b| b.contains(&(day + 1)))
            })
            .count();
        let cohort = cohorts.iter().find(|cohort| cohort.start_ms == day_ms(day));
        let got_size = cohort.map_or(0, |cohort| cohort.size);
        let got_returned = cohort
            .and_then(|cohort| cohort.values.iter().find(|value| value.bracket == 1))
            .map_or(0, |value| value.persons);
        assert_close(
            &format!("cohort {day} size"),
            got_size as f64,
            size as f64 * scale,
        );
        assert_close(
            &format!("cohort {day} returned"),
            got_returned as f64,
            returned as f64 * scale,
        );
    }
}

fn expect_stickiness(
    intervals: u32,
    buckets: &[StickinessBucket],
    events: &[Ev],
    kept: &BTreeSet<String>,
    scale: f64,
) {
    // The window holds three daily intervals; the last one is not partial.
    assert_eq!(intervals, 3, "daily intervals in the window");
    let mut expected: BTreeMap<u32, f64> = BTreeMap::new();
    for days in active_days(events, kept, "view").values() {
        *expected.entry(days.len() as u32).or_default() += scale;
    }
    for periods in 1..=intervals {
        let got = buckets
            .iter()
            .find(|bucket| bucket.periods == periods)
            .map_or(0.0, |bucket| bucket.persons as f64);
        let want = expected.get(&periods).copied().unwrap_or(0.0);
        assert_close(&format!("persons active {periods} intervals"), got, want);
    }
}

fn expect_lifecycle(
    intervals: &[LifecycleInterval],
    events: &[Ev],
    kept: &BTreeSet<String>,
    scale: f64,
) {
    let active = active_days(events, kept, "view");
    for day in 0..=2 {
        let (mut new, mut returning, mut resurrecting, mut dormant) = (0.0, 0.0, 0.0, 0.0);
        for days in active.values() {
            let now = days.contains(&day);
            let before = days.contains(&(day - 1));
            if now && days.first() == Some(&day) {
                new += scale;
            }
            if now && before {
                returning += scale;
            }
            if now && !before && days.iter().any(|&earlier| earlier < day) {
                resurrecting += scale;
            }
            if !now && before {
                dormant -= scale;
            }
        }
        let found = intervals
            .iter()
            .find(|interval| interval.start_ms == day_ms(day));
        let got = |field: fn(&LifecycleInterval) -> i64| {
            found.map_or(0.0, |interval| field(interval) as f64)
        };
        assert_close(&format!("new {day}"), got(|i| i.new), new);
        assert_close(&format!("returning {day}"), got(|i| i.returning), returning);
        assert_close(
            &format!("resurrecting {day}"),
            got(|i| i.resurrecting),
            resurrecting,
        );
        assert_close(&format!("dormant {day}"), got(|i| i.dormant), dormant);
    }
}

/// Checks one executed result against the seeded events of the `kept` actors.
/// Additive counts are multiplied by `scale`; averages and ratios are not.
fn check(name: &str, result: &QueryResult, events: &[Ev], kept: &BTreeSet<String>, scale: f64) {
    match (name, result) {
        ("trends", QueryResult::Trends(result)) => {
            expect_trends(&result.series, events, kept, scale)
        }
        ("ratio", QueryResult::Trends(result)) => expect_ratio(&result.series[0], events, kept),
        ("funnel", QueryResult::Funnels(result)) => {
            expect_funnel(&result.steps, events, kept, scale)
        }
        ("retention", QueryResult::Retention(result)) => {
            expect_retention(&result.cohorts, events, kept, scale)
        }
        ("stickiness", QueryResult::Stickiness(result)) => {
            expect_stickiness(result.intervals, &result.buckets, events, kept, scale)
        }
        ("lifecycle", QueryResult::Lifecycle(result)) => {
            expect_lifecycle(&result.intervals, events, kept, scale)
        }
        _ => panic!("{name}: unexpected result kind"),
    }
}

#[tokio::test]
async fn real_clickhouse_actor_sampling_extrapolates_every_kind() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();

    let project = pick_project(&admin).await;
    let reader = provision(&admin, &url, &project).await;
    let other = format!("sample-b-{}", uuid::Uuid::new_v4().simple());
    let other_reader = provision(&admin, &url, &other).await;

    let events = population();
    let mut rows: Vec<Seed> = events
        .iter()
        .enumerate()
        .map(|(index, event)| seed_row(&project, index as u128 + 1, event))
        .collect();
    // Project B has its own view by one of A's actor keys. A must not see it.
    rows.push(seed_row(
        &other,
        events.len() as u128 + 1,
        &ev("p00", "foreign", 1, "view", 100),
    ));
    insert(&admin, &rows).await;

    let kept = kept_actors(&admin, &project).await;
    assert_eq!(
        kept,
        membership(&admin, &project, &population_keys()).await,
        "stored rows keep the same actors as the hash of each key"
    );
    let people = kept.iter().filter(|key| key.starts_with('p')).count();
    assert!(
        (5..=35).contains(&people) && kept.contains(""),
        "the sample keeps {people} people and anon={}",
        kept.contains("")
    );

    // Omitted and factor 1 are exact: no estimate, the same result, and the
    // seeded counts with every actor kept.
    let everyone: BTreeSet<String> = population_keys().into_iter().collect();
    for name in NAMES {
        let omitted = run(&insight(name), &project, &reader).await;
        let one = run(&with_factor(insight(name), Some(1.0)), &project, &reader).await;
        assert!(
            estimate_of(&omitted).is_none(),
            "{name}: an omitted factor is exact"
        );
        assert!(estimate_of(&one).is_none(), "{name}: factor 1 is exact");
        assert_eq!(
            serde_json::to_value(&omitted).unwrap(),
            serde_json::to_value(&one).unwrap(),
            "{name}: factor 1 must equal the omitted result"
        );
        check(name, &omitted, &events, &everyone, 1.0);
    }

    // Sampled: the same actors on repeated runs, estimate metadata that
    // describes the predicate, and counts that match the kept actors.
    let scale = 1_000_000.0 / kept_slots() as f64;
    for name in NAMES {
        let compiled =
            compile(&with_factor(insight(name), Some(FACTOR)), context(&project)).unwrap();
        let first = compiled.execute(&reader).await.unwrap();
        let again = compiled.execute(&reader).await.unwrap();
        assert_eq!(
            serde_json::to_value(&first).unwrap(),
            serde_json::to_value(&again).unwrap(),
            "{name}: a repeated run keeps the same actors"
        );
        let estimate = estimate_of(&first)
            .unwrap_or_else(|| panic!("{name}: sampled result has no estimate"))
            .clone();
        assert_eq!(estimate.method, "actor");
        assert_eq!(estimate.kept_slots, kept_slots());
        assert_close("requested factor", estimate.requested_factor, FACTOR);
        assert_close(
            "effective factor",
            estimate.effective_factor,
            kept_slots() as f64 / 1_000_000.0,
        );
        check(name, &first, &events, &kept, scale);
    }

    // Project B never reaches A's reader, sampled or not.
    let leaked = run(&with_factor(trends(), Some(FACTOR)), &other, &reader).await;
    let QueryResult::Trends(leaked) = leaked else {
        panic!("trends")
    };
    assert!(
        leaked.series.iter().all(|series| series.buckets.is_empty()),
        "A's reader saw project B"
    );

    // B is sampled by its own keys: its one view counts only if B keeps p00.
    let kept_b = kept_actors(&admin, &other).await;
    let own = run(&with_factor(trends(), Some(FACTOR)), &other, &other_reader).await;
    let QueryResult::Trends(own) = own else {
        panic!("trends")
    };
    let expected = if kept_b.contains("p00") { scale } else { 0.0 };
    assert_close("B's own view", at_day(&own.series[0], day_ms(0)), expected);
}
