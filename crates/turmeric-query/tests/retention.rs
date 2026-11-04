//! Retention, stickiness and lifecycle compilation and real-service acceptance
//! (spec §11).
//!
//! Retention cohorts are recurring: each start opens the project-timezone unit
//! it falls in, and custom brackets count a return at that exact offset.
//! Stickiness is the histogram of distinct intervals. Lifecycle assigns exactly
//! one of new, returning, resurrecting or dormant (negative) per interval, with
//! `new` against the person's first matching event in the whole project.

use std::future::Future;

use chrono::{DateTime, Utc};
use serde_json::json;
use turmeric_query::{
    CompileContext, DefinitionDocument, Definitions, Insight, InsightError, LifecycleResult,
    Parameter, QueryResult, RetentionResult, StickinessResult, compile, compile_with,
};

#[path = "support.rs"]
mod support;

/// Provisioning revokes and regrants the shared read-only role, which the
/// bootstrap contract serializes. Real-service tests hold this for their whole
/// body so one test's provisioning cannot revoke another test's grants.
static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn context<'a>(project_id: &'a str, timezone: &'a str, now: &'a str) -> CompileContext<'a> {
    CompileContext {
        project_id,
        timezone,
        now: now.parse().unwrap(),
    }
}

fn berlin<'a>(project_id: &'a str) -> CompileContext<'a> {
    context(project_id, "Europe/Berlin", "2026-04-01T12:00:00Z")
}

fn document(kind: serde_json::Value, since: &str, until: &str, interval: &str) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": since, "until": until},
        "interval": interval,
        "insight": kind,
    }))
    .unwrap()
}

fn retention(
    start: &str,
    returning: &str,
    brackets: Option<Vec<u32>>,
    unit: &str,
) -> serde_json::Value {
    let mut insight = json!({
        "kind": "retention",
        "start": {"source": "event", "name": start},
        "returning": {"source": "event", "name": returning},
        "unit": unit,
        "aggregation": {"by": "person"},
    });
    if let Some(brackets) = brackets {
        insight["brackets"] = json!(brackets);
    }
    insight
}

fn stickiness(event: &str) -> serde_json::Value {
    json!({
        "kind": "stickiness",
        "event": {"source": "event", "name": event},
        "aggregation": {"by": "person"},
    })
}

fn lifecycle(event: &str) -> serde_json::Value {
    json!({
        "kind": "lifecycle",
        "event": {"source": "event", "name": event},
        "aggregation": {"by": "person"},
    })
}

fn golden(name: &str, actual: &str) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, format!("{actual}\n")).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(actual, expected.trim_end(), "{name}");
}

fn assert_guarded(sql: &str) {
    let guarded = "SELECT * FROM turmeric.events WHERE project_id = {project:String}";
    assert!(sql.contains(guarded), "{sql}");
    for (offset, _) in sql.match_indices("FROM ") {
        let rest = &sql[offset + "FROM ".len()..];
        assert!(
            rest.starts_with('(') || rest.starts_with("turmeric.events WHERE project_id"),
            "{rest}"
        );
    }
    for (offset, _) in sql.match_indices("JOIN ") {
        let rest = &sql[offset + "JOIN ".len()..];
        assert!(rest.starts_with('('), "{rest}");
    }
}

#[test]
fn golden_sql_per_kind() {
    let retention = document(
        retention("signup", "return", Some(vec![1, 3, 7]), "week"),
        "2026-03-23T00:00:00Z",
        "2026-04-20T00:00:00Z",
        "week",
    );
    golden(
        "retention.sql",
        compile(&retention, berlin("project-a")).unwrap().sql(),
    );
    let stickiness = document(
        stickiness("opened"),
        "2026-03-23T00:00:00Z",
        "2026-04-20T00:00:00Z",
        "week",
    );
    golden(
        "stickiness.sql",
        compile(&stickiness, berlin("project-a")).unwrap().sql(),
    );
    let lifecycle = document(
        lifecycle("$pageview"),
        "2026-03-23T00:00:00Z",
        "2026-04-20T00:00:00Z",
        "week",
    );
    golden(
        "lifecycle.sql",
        compile(&lifecycle, berlin("project-a")).unwrap().sql(),
    );
}

#[test]
fn structural_project_guards() {
    for input in [
        document(
            retention("signup", "return", None, "day"),
            "2026-03-01T00:00:00Z",
            "2026-03-08T00:00:00Z",
            "day",
        ),
        document(
            stickiness("opened"),
            "2026-03-01T00:00:00Z",
            "2026-03-08T00:00:00Z",
            "day",
        ),
        document(
            lifecycle("$pageview"),
            "2026-03-01T00:00:00Z",
            "2026-03-08T00:00:00Z",
            "day",
        ),
    ] {
        assert_guarded(compile(&input, berlin("project-a")).unwrap().sql());
    }
}

#[test]
fn unsupported_options_fail_explicitly() {
    let base = document(
        retention("signup", "return", Some(vec![1]), "day"),
        "2026-03-01T00:00:00Z",
        "2026-03-08T00:00:00Z",
        "day",
    );
    for (path, value, feature) in [
        (
            "insight.aggregation",
            json!({"by": "group", "group_type": "company"}),
            "group aggregation (no group store yet)",
        ),
        (
            "filter_test_accounts",
            json!(true),
            "test account filtering",
        ),
        ("bots", json!("exclude"), "bot filtering"),
        ("sampling", json!({"factor": 0.5}), "sampling"),
        (
            "limit",
            json!({"n": 3, "other": "other"}),
            "top-N without breakdown",
        ),
    ] {
        let mut document = serde_json::to_value(&base).unwrap();
        let mut target = &mut document;
        for key in path.split('.') {
            target = &mut target[key];
        }
        *target = value;
        let input: Insight = serde_json::from_value(document).unwrap();
        match compile(&input, berlin("project-a")) {
            Err(InsightError::Unsupported { feature: found }) => assert_eq!(found, feature),
            other => panic!("expected Unsupported for {path}, got {other:?}"),
        }
    }

    let mut grouped = serde_json::to_value(document(
        stickiness("opened"),
        "2026-03-01T00:00:00Z",
        "2026-03-08T00:00:00Z",
        "day",
    ))
    .unwrap();
    grouped["insight"]["aggregation"] = json!({"by": "group", "group_type": "company"});
    let grouped: Insight = serde_json::from_value(grouped).unwrap();
    assert!(matches!(
        compile(&grouped, berlin("project-a")),
        Err(InsightError::Unsupported { .. })
    ));

    let far = document(
        retention("signup", "return", Some(vec![64]), "day"),
        "2026-03-01T00:00:00Z",
        "2026-03-08T00:00:00Z",
        "day",
    );
    assert!(matches!(
        compile(&far, berlin("project-a")),
        Err(InsightError::Unsupported { feature }) if feature.contains("63")
    ));

    let mut virtual_event = serde_json::to_value(&base).unwrap();
    virtual_event["insight"]["start"] = json!({"source": "virtual_event", "name": "saved"});
    let virtual_event: Insight = serde_json::from_value(virtual_event).unwrap();
    assert!(matches!(
        compile(&virtual_event, berlin("project-a")),
        Err(InsightError::UnknownDefinition { name, .. }) if name == "saved"
    ));
}

#[test]
fn hostile_values_are_bound() {
    let hostile = "x' OR 1=1 -- ?fields\n\t\\";
    let mut document = serde_json::to_value(document(
        retention(hostile, "return", Some(vec![1, 4]), "week"),
        "2026-03-23T00:00:00Z",
        "2026-04-20T00:00:00Z",
        "week",
    ))
    .unwrap();
    document["filters"] = json!([
        {"source": "event", "key": hostile, "operator": "is", "values": [{"type": "string", "value": hostile}]},
        {"source": "person", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]},
    ]);
    let input: Insight = serde_json::from_value(document).unwrap();
    let compiled = compile(&input, berlin("project-a")).unwrap();
    assert!(!compiled.sql().contains(hostile));
    assert!(
        compiled
            .parameters()
            .iter()
            .filter(|(_, parameter)| parameter == &Parameter::String(hostile.to_owned()))
            .count()
            >= 2
    );
    assert_guarded(compiled.sql());
}

#[test]
fn result_wire_shapes() {
    let retention = QueryResult::Retention(RetentionResult {
        cohorts: vec![turmeric_query::RetentionCohort {
            start_ms: 1_711_670_400_000,
            size: 3,
            values: vec![
                turmeric_query::RetentionValue {
                    bracket: 0,
                    persons: 3,
                },
                turmeric_query::RetentionValue {
                    bracket: 1,
                    persons: 1,
                },
            ],
        }],
    });
    assert_eq!(
        serde_json::to_value(&retention).unwrap(),
        json!({"cohorts": [{
            "start_ms": 1_711_670_400_000_i64,
            "size": 3,
            "values": [{"bracket": 0, "persons": 3}, {"bracket": 1, "persons": 1}],
        }]})
    );
    let stickiness = QueryResult::Stickiness(StickinessResult {
        intervals: 4,
        buckets: vec![turmeric_query::StickinessBucket {
            periods: 2,
            persons: 5,
        }],
    });
    assert_eq!(
        serde_json::to_value(&stickiness).unwrap(),
        json!({"intervals": 4, "buckets": [{"periods": 2, "persons": 5}]})
    );
    let lifecycle = QueryResult::Lifecycle(LifecycleResult {
        intervals: vec![turmeric_query::LifecycleInterval {
            start_ms: 1,
            new: 2,
            returning: 3,
            resurrecting: 4,
            dormant: -5,
        }],
    });
    assert_eq!(
        serde_json::to_value(&lifecycle).unwrap(),
        json!({"intervals": [{
            "start_ms": 1, "new": 2, "returning": 3, "resurrecting": 4, "dormant": -5,
        }]})
    );
}

// ---------------------------------------------------------------------------
// Real ClickHouse
// ---------------------------------------------------------------------------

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

fn seeded(
    project: &str,
    person: &str,
    id: u128,
    name: &str,
    ts: DateTime<Utc>,
    properties: &serde_json::Value,
    person_properties: &serde_json::Value,
) -> Seed {
    Seed {
        project_id: project.to_owned(),
        uuid: uuid::Uuid::from_u128(id),
        event: name.to_owned(),
        distinct_id: person.to_owned(),
        session_id: "s".to_owned(),
        ts,
        client_ts: ts,
        sent_at: ts,
        received_at: ts,
        properties: properties.to_string(),
        person_properties: person_properties.to_string(),
        groups: std::collections::BTreeMap::new(),
        release: String::new(),
        trace_id: String::new(),
        span_id: String::new(),
        batch_id: String::new(),
        expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
    }
}

async fn seed(admin: &clickhouse::Client, rows: &[Seed]) {
    let mut insert = admin
        .insert_unescaped::<Seed>("turmeric.events")
        .await
        .unwrap();
    for row in rows {
        insert.write(row).await.unwrap();
    }
    insert.end().await.unwrap();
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
    let reader = turmeric_store::client(url, &credentials.user, &credentials.password);
    (id, reader)
}

fn execute<'a>(
    input: &'a Insight,
    project: &'a str,
    reader: &'a clickhouse::Client,
    timezone: &'a str,
) -> impl Future<Output = QueryResult> + 'a {
    let compiled = compile(input, context(project, timezone, "2026-04-06T10:00:00Z")).unwrap();
    async move { compiled.execute(reader).await.unwrap() }
}

fn definitions(documents: &[(&str, serde_json::Value)]) -> Definitions {
    let mut definitions = Definitions::default();
    for (name, document) in documents {
        let document: DefinitionDocument = serde_json::from_value(document.clone()).unwrap();
        definitions = definitions.with(*name, document).unwrap();
    }
    definitions
}

async fn services() -> Option<(String, clickhouse::Client)> {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return None,
    };
    let admin = turmeric_store::client(&url, "default", "");
    let control = support::migration_control().await?;
    turmeric_store::migrate(&admin, &control).await.unwrap();
    Some((url, admin))
}

#[tokio::test]
async fn real_clickhouse_retention_dst_brackets_identity_isolation() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (a, reader_a) = provision(&admin, &url, "retain-a").await;
    let (b, reader_b) = provision(&admin, &url, "retain-b").await;
    let (merged, reader_m) = provision(&admin, &url, "retain-m").await;

    // Europe/Berlin spring-forward is 2026-03-29 02:00 CET. The weeks are
    // Monday 2026-03-23, 2026-03-30 and 2026-04-06, so the DST week is the
    // middle cohort and is 167 hours long.
    let week = |day: &str| -> DateTime<Utc> { day.parse().unwrap() };
    let none = json!({});
    let rows = vec![
        // Cohort Mon 2026-03-23. ada returns on week 1 only; ben on week 1 and 2.
        seeded(
            &a,
            "ada",
            1,
            "signup",
            week("2026-03-23T00:30:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "ada",
            2,
            "return",
            week("2026-03-30T01:00:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "ben",
            3,
            "signup",
            week("2026-03-25T12:00:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "ben",
            4,
            "return",
            week("2026-03-31T22:00:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "ben",
            5,
            "return",
            week("2026-04-08T08:00:00Z"),
            &none,
            &none,
        ),
        // A return before the cohort anchor does not count, even same unit.
        seeded(
            &a,
            "cy",
            6,
            "return",
            week("2026-03-23T00:15:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "cy",
            7,
            "signup",
            week("2026-03-23T00:45:00Z"),
            &none,
            &none,
        ),
        // DST week cohort. The return is 6 days and 23 hours later, still week +1.
        seeded(
            &a,
            "dora",
            8,
            "signup",
            week("2026-03-30T08:00:00Z"),
            &none,
            &none,
        ),
        seeded(
            &a,
            "dora",
            9,
            "return",
            week("2026-04-06T07:00:00Z"),
            &none,
            &none,
        ),
        // Partial last week: only bracket 0 fits before the window ends.
        seeded(
            &a,
            "ed",
            10,
            "signup",
            week("2026-04-06T09:00:00Z"),
            &none,
            &none,
        ),
        // Recurring: ada starts again in week 2, a second cohort.
        seeded(
            &a,
            "ada",
            11,
            "signup",
            week("2026-04-07T09:00:00Z"),
            &none,
            &none,
        ),
        // Project B has its own one-person cohort.
        seeded(
            &b,
            "foreign",
            12,
            "signup",
            week("2026-03-23T00:30:00Z"),
            &none,
            &none,
        ),
        seeded(
            &b,
            "foreign",
            13,
            "return",
            week("2026-03-30T00:30:00Z"),
            &none,
            &none,
        ),
        // Identity: the anonymous and identified ids are one person after reload.
        seeded(
            &merged,
            "merge-anon",
            14,
            "signup",
            week("2026-03-23T00:30:00Z"),
            &none,
            &none,
        ),
        seeded(
            &merged,
            "merge-identified",
            15,
            "return",
            week("2026-03-30T00:30:00Z"),
            &none,
            &none,
        ),
    ];
    seed(&admin, &rows).await;

    // Monday 2026-03-23 00:00 through Sunday 2026-04-12 24:00, Europe/Berlin.
    let since = "2026-03-22T23:00:00Z";
    let until = "2026-04-12T22:00:00Z";
    let custom = document(
        retention("signup", "return", Some(vec![1, 2]), "week"),
        since,
        until,
        "week",
    );
    let QueryResult::Retention(result) = execute(&custom, &a, &reader_a, "Europe/Berlin").await
    else {
        panic!("expected retention")
    };
    let matrix: Vec<(i64, u64, Vec<u64>)> = result
        .cohorts
        .iter()
        .map(|cohort| {
            (
                cohort.start_ms,
                cohort.size,
                cohort.values.iter().map(|value| value.persons).collect(),
            )
        })
        .collect();
    let monday = |day: &str| -> i64 { week(day).timestamp_millis() };
    // toStartOfInterval returns the UTC midnight of the Berlin Monday.
    assert_eq!(
        matrix,
        vec![
            (monday("2026-03-23T00:00:00Z"), 3, vec![3, 2, 1]),
            (monday("2026-03-30T00:00:00Z"), 1, vec![1, 1, 0]),
            (monday("2026-04-06T00:00:00Z"), 2, vec![2, 0, 0]),
        ]
    );

    let default = document(
        retention("signup", "return", None, "week"),
        since,
        until,
        "week",
    );
    let QueryResult::Retention(result) = execute(&default, &a, &reader_a, "Europe/Berlin").await
    else {
        panic!("expected retention")
    };
    let brackets: Vec<Vec<u32>> = result
        .cohorts
        .iter()
        .map(|cohort| cohort.values.iter().map(|value| value.bracket).collect())
        .collect();
    assert_eq!(brackets, vec![vec![0, 1, 2], vec![0, 1], vec![0]]);

    let QueryResult::Retention(isolated) = execute(&custom, &b, &reader_b, "Europe/Berlin").await
    else {
        panic!("expected retention")
    };
    assert_eq!(isolated.cohorts.len(), 1);
    assert_eq!(isolated.cohorts[0].size, 1);
    assert_eq!(
        isolated.cohorts[0]
            .values
            .iter()
            .map(|value| value.persons)
            .collect::<Vec<_>>(),
        vec![1, 1, 0]
    );

    let QueryResult::Retention(before) =
        execute(&custom, &merged, &reader_m, "Europe/Berlin").await
    else {
        panic!("expected retention")
    };
    assert_eq!(before.cohorts[0].size, 1);
    assert_eq!(before.cohorts[0].values[1].persons, 0);
    admin
        .query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'merge-anon', 'merge-identified', 1, now() + INTERVAL 1 DAY)")
        .bind(&merged)
        .execute()
        .await
        .unwrap();
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{merged}`"
        ))
        .execute()
        .await
        .unwrap();
    let QueryResult::Retention(after) = execute(&custom, &merged, &reader_m, "Europe/Berlin").await
    else {
        panic!("expected retention")
    };
    assert_eq!(after.cohorts[0].size, 1);
    assert_eq!(after.cohorts[0].values[1].persons, 1);
}

#[tokio::test]
async fn real_clickhouse_stickiness_histogram_and_isolation() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (a, reader_a) = provision(&admin, &url, "stick-a").await;
    let (b, reader_b) = provision(&admin, &url, "stick-b").await;
    let at = |day: &str| -> DateTime<Utc> { day.parse().unwrap() };
    let none = json!({});
    seed(
        &admin,
        &[
            seeded(
                &a,
                "ada",
                1,
                "opened",
                at("2026-03-23T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "ada",
                2,
                "opened",
                at("2026-03-24T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "ada",
                3,
                "opened",
                at("2026-03-30T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "ben",
                4,
                "opened",
                at("2026-03-25T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "cy",
                5,
                "opened",
                at("2026-04-06T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "cy",
                6,
                "opened",
                at("2026-04-07T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &b,
                "foreign",
                7,
                "opened",
                at("2026-03-23T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &b,
                "foreign",
                8,
                "opened",
                at("2026-03-30T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &b,
                "foreign",
                9,
                "opened",
                at("2026-04-06T08:00:00Z"),
                &none,
                &none,
            ),
        ],
    )
    .await;
    let since = "2026-03-22T23:00:00Z";
    let until = "2026-04-12T22:00:00Z";
    let input = document(stickiness("opened"), since, until, "week");
    let QueryResult::Stickiness(result) = execute(&input, &a, &reader_a, "Europe/Berlin").await
    else {
        panic!("expected stickiness")
    };
    assert_eq!(result.intervals, 3);
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| (bucket.periods, bucket.persons))
            .collect::<Vec<_>>(),
        vec![(1, 2), (2, 1)]
    );
    let QueryResult::Stickiness(isolated) = execute(&input, &b, &reader_b, "Europe/Berlin").await
    else {
        panic!("expected stickiness")
    };
    assert_eq!(isolated.intervals, 3);
    assert_eq!(
        isolated
            .buckets
            .iter()
            .map(|bucket| (bucket.periods, bucket.persons))
            .collect::<Vec<_>>(),
        vec![(3, 1)]
    );
}

#[tokio::test]
async fn real_clickhouse_lifecycle_four_statuses_and_isolation() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (a, reader_a) = provision(&admin, &url, "life-a").await;
    let (b, reader_b) = provision(&admin, &url, "life-b").await;
    let at = |day: &str| -> DateTime<Utc> { day.parse().unwrap() };
    let none = json!({});
    // Window is the two weeks starting Monday 2026-03-30. `old` was active
    // only before the previous interval, so week 1 is resurrecting. `back`
    // was active in the previous interval and absent in week 1 (dormant),
    // then returns in week 2 (returning). `fresh` is new in week 1 and
    // returning in week 2. `gone` is active only in week 1, so week 2 is
    // dormant.
    seed(
        &admin,
        &[
            seeded(
                &a,
                "old",
                1,
                "seen",
                at("2026-03-10T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "old",
                2,
                "seen",
                at("2026-03-31T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "back",
                3,
                "seen",
                at("2026-03-24T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "back",
                4,
                "seen",
                at("2026-04-07T08:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "fresh",
                5,
                "seen",
                at("2026-03-31T09:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "fresh",
                6,
                "seen",
                at("2026-04-07T09:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &a,
                "gone",
                7,
                "seen",
                at("2026-03-31T10:00:00Z"),
                &none,
                &none,
            ),
            seeded(
                &b,
                "foreign",
                8,
                "seen",
                at("2026-03-31T08:00:00Z"),
                &none,
                &none,
            ),
        ],
    )
    .await;
    let since = "2026-03-29T22:00:00Z";
    let until = "2026-04-12T22:00:00Z";
    let input = document(lifecycle("seen"), since, until, "week");
    let QueryResult::Lifecycle(result) = execute(&input, &a, &reader_a, "Europe/Berlin").await
    else {
        panic!("expected lifecycle")
    };
    let rows: Vec<(i64, i64, i64, i64, i64)> = result
        .intervals
        .iter()
        .map(|interval| {
            (
                interval.start_ms,
                interval.new,
                interval.returning,
                interval.resurrecting,
                interval.dormant,
            )
        })
        .collect();
    let week1 = at("2026-03-30T00:00:00Z").timestamp_millis();
    let week2 = at("2026-04-06T00:00:00Z").timestamp_millis();
    assert_eq!(rows, vec![(week1, 2, 0, 1, -1), (week2, 0, 1, 1, -2)]);
    let QueryResult::Lifecycle(isolated) = execute(&input, &b, &reader_b, "Europe/Berlin").await
    else {
        panic!("expected lifecycle")
    };
    assert_eq!(isolated.intervals.len(), 2);
    assert_eq!(isolated.intervals[0].new, 1);
    assert_eq!(isolated.intervals[0].dormant, 0);
    assert_eq!(isolated.intervals[1].new, 0);
    assert_eq!(isolated.intervals[1].dormant, -1);
}

#[tokio::test]
async fn real_clickhouse_virtual_and_action_actors() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "actor-a").await;
    let (other, other_reader) = provision(&admin, &url, "actor-b").await;
    let at = |day: &str| -> DateTime<Utc> { day.parse().unwrap() };
    let none = json!({});
    let paid = json!({"plan": "paid"});
    seed(
        &admin,
        &[
            seeded(
                &project,
                "ada",
                1,
                "signup",
                at("2026-03-23T08:00:00Z"),
                &paid,
                &none,
            ),
            seeded(
                &project,
                "ada",
                2,
                "active",
                at("2026-03-30T08:00:00Z"),
                &paid,
                &none,
            ),
            seeded(
                &project,
                "ben",
                3,
                "signup",
                at("2026-03-23T08:00:00Z"),
                &json!({"plan": "free"}),
                &none,
            ),
            seeded(
                &project,
                "ben",
                4,
                "active",
                at("2026-03-30T08:00:00Z"),
                &paid,
                &none,
            ),
            seeded(
                &other,
                "foreign",
                5,
                "signup",
                at("2026-03-23T08:00:00Z"),
                &paid,
                &none,
            ),
            seeded(
                &other,
                "foreign",
                6,
                "active",
                at("2026-03-30T08:00:00Z"),
                &paid,
                &none,
            ),
        ],
    )
    .await;
    let definitions = definitions(&[
        (
            "paid-signup",
            json!({"matchers": [{"event": "signup", "filters": [
                {"source": "event", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]}
            ]}]}),
        ),
        ("any-active", json!({"matchers": [{"event": "active"}]})),
    ]);
    let since = "2026-03-22T23:00:00Z";
    let until = "2026-04-12T22:00:00Z";
    let mut kind = retention("signup", "active", Some(vec![1]), "week");
    kind["start"] = json!({"source": "virtual_event", "name": "paid-signup"});
    kind["returning"] = json!({"source": "action", "name": "any-active"});
    let input = document(kind, since, until, "week");
    let compiled = compile_with(
        &input,
        context(&project, "Europe/Berlin", "2026-04-06T10:00:00Z"),
        &definitions,
    )
    .unwrap();
    let QueryResult::Retention(result) = compiled.execute(&reader).await.unwrap() else {
        panic!("expected retention")
    };
    assert_eq!(result.cohorts.len(), 1);
    assert_eq!(result.cohorts[0].size, 1);
    assert_eq!(result.cohorts[0].values[1].persons, 1);

    let mut sticky = stickiness("active");
    sticky["event"] = json!({"source": "action", "name": "any-active"});
    let sticky = document(sticky, since, until, "week");
    let compiled = compile_with(
        &sticky,
        context(&project, "Europe/Berlin", "2026-04-06T10:00:00Z"),
        &definitions,
    )
    .unwrap();
    let QueryResult::Stickiness(result) = compiled.execute(&reader).await.unwrap() else {
        panic!("expected stickiness")
    };
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| bucket.persons)
            .sum::<u64>(),
        2
    );

    let mut life = lifecycle("seen");
    life["event"] = json!({"source": "virtual_event", "name": "paid-signup"});
    let life = document(life, since, until, "week");
    let compiled = compile_with(
        &life,
        context(&project, "Europe/Berlin", "2026-04-06T10:00:00Z"),
        &definitions,
    )
    .unwrap();
    let QueryResult::Lifecycle(result) = compiled.execute(&reader).await.unwrap() else {
        panic!("expected lifecycle")
    };
    assert_eq!(result.intervals[0].new, 1);

    let isolated = compile_with(
        &input,
        context(&other, "Europe/Berlin", "2026-04-06T10:00:00Z"),
        &definitions,
    )
    .unwrap();
    let QueryResult::Retention(isolated) = isolated.execute(&other_reader).await.unwrap() else {
        panic!("expected retention")
    };
    assert_eq!(isolated.cohorts[0].size, 1);
}
