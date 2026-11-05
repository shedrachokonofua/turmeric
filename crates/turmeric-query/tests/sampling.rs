//! Opt-in actor sampling against real ClickHouse (spec §11).
//!
//! One seeded population feeds every compiled insight kind. Absence and
//! `factor = 1` return the exact result with no estimate metadata. An explicit
//! factor below 1 keeps whole actors, the same actors on a second run, and
//! never an actor of another project. Membership is whatever ClickHouse's
//! `cityHash64(project_id, actor)` keeps; additive counts are that sample
//! scaled by `1_000_000 / kept_slots`. Ratios and numeric averages stay on
//! the sample.

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use turmeric_query::{Insight, QueryResult, SamplingEstimate, compile};

#[path = "support.rs"]
mod support;

static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const SINCE: &str = "2026-06-01T00:00:00Z";
const UNTIL: &str = "2026-06-04T00:00:00Z";
const FACTOR: f64 = 0.25;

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

fn trends(avg: bool) -> Insight {
    let mut series = vec![
        json!({"source": "event", "name": "view", "math": {"type": "total"}}),
        json!({"source": "event", "name": "view", "math": {"type": "unique_persons"}}),
        json!({"source": "event", "name": "view", "math": {"type": "unique_sessions"}}),
        json!({"source": "event", "name": "view", "math": {"type": "sum", "key": "n"}}),
    ];
    if avg {
        series.push(json!({"source": "event", "name": "view", "math": {"type": "avg", "key": "n"}}));
    }
    base(json!({"kind": "trends", "series": series, "display": "line"}))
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

fn at(day: i64, hour: i64) -> DateTime<Utc> {
    "2026-06-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()
        + chrono::Duration::days(day)
        + chrono::Duration::hours(hour)
}

fn row(
    project: &str,
    person: &str,
    session: &str,
    id: u128,
    event: &str,
    day: i64,
    hour: i64,
    n: i64,
) -> Seed {
    Seed {
        project_id: project.to_owned(),
        uuid: uuid::Uuid::from_u128(id),
        event: event.to_owned(),
        distinct_id: person.to_owned(),
        session_id: session.to_owned(),
        ts: at(day, hour),
        client_ts: at(day, hour),
        sent_at: at(day, hour),
        received_at: at(day, hour),
        properties: json!({"n": n}).to_string(),
        person_properties: "{}".to_owned(),
        groups: std::collections::BTreeMap::new(),
        release: String::new(),
        trace_id: String::new(),
        span_id: String::new(),
        batch_id: String::new(),
        expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
    }
}

async fn provision(
    admin: &clickhouse::Client,
    url: &str,
    prefix: &str,
) -> (String, clickhouse::Client) {
    let id = format!("{prefix}-{}", uuid::Uuid::new_v4().simple());
    let project = turmeric_control::Project {
        id: uuid::Uuid::new_v4(),
        org_id: uuid::Uuid::new_v4(),
        slug: id.clone(),
        name: id.clone(),
        ch_project_id: id.clone(),
        created_at: Utc::now(),
    };
    let credentials = turmeric_chaccess::ensure_project(admin, &project)
        .await
        .unwrap();
    (
        id,
        turmeric_store::client(url, &credentials.user, &credentials.password),
    )
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Actor {
    actor: String,
}

/// Actors the compiler's predicate keeps, read back from the seeded events.
async fn kept_actors(admin: &clickhouse::Client, project: &str, factor: f64) -> Vec<String> {
    let sql = format!(
        "SELECT DISTINCT if(empty(dictGetOrDefault('turmeric.person_identity_{project}', 'person_id', tuple(distinct_id), distinct_id)), session_id, dictGetOrDefault('turmeric.person_identity_{project}', 'person_id', tuple(distinct_id), distinct_id)) AS actor \
         FROM turmeric.events \
         WHERE project_id = {{project:String}} AND event = 'view' \
         AND cityHash64(project_id, actor) % 1000000 < toUInt32(round({{factor:Float64}} * 1000000)) \
         ORDER BY actor"
    );
    admin
        .query(&sql)
        .with_setting("param_project", project)
        .with_setting("param_factor", factor.to_string())
        .fetch_all::<Actor>()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.actor)
        .collect()
}

fn number(value: &Option<serde_json::Number>) -> f64 {
    value.as_ref().map(|value| value.as_f64().unwrap_or_else(|| value.as_u64().unwrap() as f64)).unwrap()
}

fn series_sum(series: &turmeric_query::SeriesResult) -> f64 {
    series.buckets.iter().map(|bucket| number(&bucket.value)).sum()
}

fn assert_close(label: &str, actual: f64, expected: f64) {
    let tolerance = (expected.abs() * 1e-6).max(1e-6);
    assert!((actual - expected).abs() <= tolerance, "{label}: {actual} != {expected}");
}

fn scale(count: f64, estimate: &SamplingEstimate) -> f64 {
    count * 1_000_000.0 / estimate.kept_slots as f64
}

async fn execute(insight: &Insight, project: &str, reader: &clickhouse::Client) -> QueryResult {
    compile(insight, context(project)).unwrap().execute(reader).await.unwrap()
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
    let (project, reader) = provision(&admin, &url, "sample").await;
    let (other, _) = provision(&admin, &url, "sample-b").await;

    let mut rows = Vec::new();
    let mut id = 1_u128;
    let mut actors = Vec::new();
    // Each identified actor views on two days (two sessions) and buys once,
    // an hour after the second view. A kept actor therefore converts, returns
    // one day later and is sticky for two intervals.
    for actor in 0..40 {
        let person = format!("p{actor:02}");
        actors.push(person.clone());
        let n = (actor % 5) as i64 + 1;
        rows.push(row(&project, &person, &format!("s{actor}a"), id, "view", 0, 1, n));
        id += 1;
        rows.push(row(&project, &person, &format!("s{actor}b"), id, "view", 1, 2, n));
        id += 1;
        rows.push(row(&project, &person, &format!("s{actor}b"), id, "buy", 1, 3, n));
        id += 1;
    }
    // No distinct id: the session is the actor, and both events share it.
    actors.push("anon-session".to_owned());
    rows.push(row(&project, "", "anon-session", id, "view", 0, 4, 9));
    id += 1;
    rows.push(row(&project, "", "anon-session", id, "buy", 0, 5, 9));
    id += 1;
    // Same person name in another project. A's predicate includes the project.
    rows.push(row(&other, "p00", "foreign", id, "view", 0, 1, 100));

    let mut insert = admin.insert_unescaped::<Seed>("turmeric.events").await.unwrap();
    for row in &rows {
        insert.write(row).await.unwrap();
    }
    insert.end().await.unwrap();

    let kept = kept_actors(&admin, &project, FACTOR).await;
    let anon_kept = kept.iter().any(|actor| actor == "anon-session");
    let people: Vec<_> = kept.iter().filter(|actor| actor.starts_with('p')).cloned().collect();

    let QueryResult::Trends(exact) = execute(&trends(true), &project, &reader).await else { panic!("trends") };
    assert!(exact.sampling.is_none());
    let QueryResult::Trends(ones) = execute(&with_factor(trends(true), Some(1.0)), &project, &reader).await else { panic!("trends") };
    assert!(ones.sampling.is_none());
    assert_eq!(
        exact.series.iter().map(series_sum).collect::<Vec<_>>(),
        ones.series.iter().map(series_sum).collect::<Vec<_>>()
    );
    // 40 actors × 2 views, plus one anonymous view.
    assert_close("exact views", series_sum(&exact.series[0]), 81.0);

    let compiled = compile(&with_factor(trends(true), Some(FACTOR)), context(&project)).unwrap();
    assert!(!compiled.sql().contains("SAMPLE "), "sampling is an actor predicate");
    assert!(compiled.sql().contains("cityHash64(project_id, if(empty("));
    let first = compiled.execute(&reader).await.unwrap();
    let again = compiled.execute(&reader).await.unwrap();
    assert_eq!(serde_json::to_value(&first).unwrap(), serde_json::to_value(&again).unwrap());
    let QueryResult::Trends(sampled) = first else { panic!("trends") };
    let estimate = sampled.sampling.clone().expect("estimate metadata");
    assert_eq!(estimate.method, "actor");
    assert_eq!(estimate.requested_factor, FACTOR);
    assert_eq!(estimate.kept_slots, (FACTOR * 1_000_000.0).round() as u64);
    assert_eq!(estimate.effective_factor, estimate.kept_slots as f64 / 1_000_000.0);

    let views = people.len() as f64 * 2.0 + if anon_kept { 1.0 } else { 0.0 };
    let actor_count = people.len() as f64 + if anon_kept { 1.0 } else { 0.0 };
    let sessions = people.len() as f64 * 2.0 + if anon_kept { 1.0 } else { 0.0 };
    let sum_n = people
        .iter()
        .map(|person| person[1..].parse::<f64>().unwrap() % 5.0 + 1.0)
        .map(|n| n * 2.0)
        .sum::<f64>()
        + if anon_kept { 9.0 } else { 0.0 };
    for series in &sampled.series[..4] {
        for bucket in &series.buckets {
            let expected = match series.index {
                0 => scale(views / 2.0, &estimate),
                1 => scale(actor_count, &estimate),
                2 => scale(sessions / 2.0, &estimate),
                3 => scale(sum_n / 2.0, &estimate),
                _ => unreachable!(),
            };
            assert_close(&format!("series {}", series.index), number(&bucket.value), expected);
        }
    }
    assert_close("avg", number(&sampled.series[4].buckets[0].value), sum_n / views);
    let QueryResult::Trends(ratio) = execute(&with_factor(ratio(), Some(FACTOR)), &project, &reader).await else { panic!("ratio") };
    let buys = people.len() as f64 + if anon_kept { 1.0 } else { 0.0 };
    let mut checked = false;
    eprintln!("ratio {} views {:?}", serde_json::to_string(&ratio.series[0].buckets).unwrap(), sampled.series[0].buckets.iter().map(|bucket| (bucket.start_ms, number(&bucket.value))).collect::<Vec<_>>());
    for bucket in &ratio.series[0].buckets {
        let day = sampled.series[0]
            .buckets
            .iter()
            .find(|view| view.start_ms == bucket.start_ms)
            .map(|view| number(&view.value));
        let Some(day_views) = day.filter(|views| *views > 0.0) else { continue };
        let day_buys = if anon_kept && bucket.start_ms == sampled.series[0].buckets[0].start_ms {
            buys
        } else {
            people.len() as f64
        };
        assert_close("ratio", number(&bucket.value), scale(day_buys, &estimate) / day_views);
        checked = true;
    }
    assert!(checked, "the ratio had no day with views");

    let QueryResult::Funnels(funnel) = execute(&with_factor(funnel(), Some(FACTOR)), &project, &reader).await else { panic!("funnel") };
    let converted = people.len() as u64 + u64::from(anon_kept);
    assert_eq!(funnel.steps[0].persons, estimate.scale_count(converted));
    assert_eq!(funnel.steps[1].persons, estimate.scale_count(converted));
    assert!((funnel.steps[1].conversion_rate.unwrap() - 1.0).abs() < 1e-9);
    assert_eq!(funnel.steps[1].drop_off, 0);
    // One hour, measured on the sample, not multiplied.
    assert!((funnel.steps[1].average_time_seconds.seconds().unwrap() - 3600.0).abs() < 1.0);

    let QueryResult::Retention(retention) = execute(&with_factor(retention(), Some(FACTOR)), &project, &reader).await else { panic!("retention") };
    let size: u64 = retention.cohorts.iter().map(|cohort| cohort.size).sum();
    let returned: u64 = retention
        .cohorts
        .iter()
        .map(|cohort| cohort.values.iter().find(|value| value.bracket == 1).unwrap().persons)
        .sum();
    assert_eq!(size, estimate.scale_count(actor_count as u64));
    // The anonymous actor buys inside its start day, so only identified actors
    // return on the next day.
    assert_eq!(returned, estimate.scale_count(people.len() as u64));

    let QueryResult::Stickiness(stickiness) = execute(&with_factor(stickiness(), Some(FACTOR)), &project, &reader).await else { panic!("stickiness") };
    let two_days = stickiness.buckets.iter().find(|bucket| bucket.periods == 2).map(|bucket| bucket.persons).unwrap_or(0);
    let one_day = stickiness.buckets.iter().find(|bucket| bucket.periods == 1).map(|bucket| bucket.persons).unwrap_or(0);
    assert_eq!(two_days, estimate.scale_count(people.len() as u64));
    assert_eq!(one_day, estimate.scale_count(u64::from(anon_kept)));

    let QueryResult::Lifecycle(lifecycle) = execute(&with_factor(lifecycle(), Some(FACTOR)), &project, &reader).await else { panic!("lifecycle") };
    let new: i64 = lifecycle.intervals.iter().map(|interval| interval.new).sum();
    let returning: i64 = lifecycle.intervals.iter().map(|interval| interval.returning).sum();
    assert_eq!(new, estimate.scale_signed(actor_count as i64));
    assert_eq!(returning, estimate.scale_signed(people.len() as i64));

    let QueryResult::Trends(foreign) = execute(&with_factor(trends(false), Some(FACTOR)), &other, &reader).await else { panic!("foreign") };
    assert!(foreign.series.iter().all(|series| series.buckets.is_empty()), "project B leaked into A's reader: {foreign:?}");
}
