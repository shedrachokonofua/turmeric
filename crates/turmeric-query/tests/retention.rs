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
    Parameter, ProjectReadCapability, QueryResult, RetentionResult, StickinessResult, compile,
    compile_with,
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
        test_account_filters: &[],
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
    let guarded = "SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}";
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

    // Bots and test-account exclusion share the guarded event read of every
    // compiled kind. An empty project list excludes nobody.
    for (label, kind) in [
        (
            "retention",
            retention("signup", "return", Some(vec![1]), "day"),
        ),
        ("stickiness", stickiness("opened")),
        ("lifecycle", lifecycle("$pageview")),
    ] {
        let mut excluded = serde_json::to_value(document(
            kind.clone(),
            "2026-03-01T00:00:00Z",
            "2026-03-08T00:00:00Z",
            "day",
        ))
        .unwrap();
        excluded["bots"] = json!("exclude");
        let excluded: Insight = serde_json::from_value(excluded).unwrap();
        assert!(
            compile(&excluded, berlin("project-a"))
                .unwrap()
                .parameters()
                .iter()
                .any(
                    |(_, value)| matches!(value, Parameter::String(text) if text == "$device_type")
                ),
            "{label} exclude must bind the device type"
        );
        let mut only = serde_json::to_value(document(
            kind,
            "2026-03-01T00:00:00Z",
            "2026-03-08T00:00:00Z",
            "day",
        ))
        .unwrap();
        only["bots"] = json!("only");
        only["filter_test_accounts"] = json!(true);
        let only: Insight = serde_json::from_value(only).unwrap();
        let empty = compile(&only, berlin("project-a")).unwrap();
        assert!(
            empty.parameters().iter().any(
                |(_, value)| matches!(value, Parameter::String(text) if text == "$device_type")
            ),
            "{label} only must bind the device type"
        );
        assert!(
            !empty
                .parameters()
                .iter()
                .any(|(_, value)| matches!(value, Parameter::String(text) if text == "email")),
            "{label} empty project list excludes nobody"
        );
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

    // Empty brackets reach every offset up to the horizon, which the 64-entry
    // array counts only through 63: a 90-day window must name its brackets.
    let long_default = document(
        retention("signup", "return", None, "day"),
        "2026-01-01T00:00:00Z",
        "2026-04-01T00:00:00Z",
        "week",
    );
    assert!(matches!(
        compile(&long_default, berlin("project-a")),
        Err(InsightError::Unsupported { feature }) if feature.contains("63")
    ));
    let boundary = document(
        retention("signup", "return", None, "day"),
        "2026-01-01T00:00:00Z",
        "2026-03-05T00:00:00Z",
        "week",
    );
    compile(&boundary, berlin("project-a")).unwrap();
    let long_explicit = document(
        retention("signup", "return", Some(vec![1, 63]), "day"),
        "2026-01-01T00:00:00Z",
        "2026-04-01T00:00:00Z",
        "week",
    );
    compile(&long_explicit, berlin("project-a")).unwrap();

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
        sampling: None,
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
        sampling: None,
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
        sampling: None,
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
) -> (String, ProjectReadCapability) {
    let id = format!("{prefix}-{}", uuid::Uuid::new_v4().simple());
    let project = turmeric_control::Project {
        id: uuid::Uuid::new_v4(),
        org_id: uuid::Uuid::new_v4(),
        slug: id.clone(),
        name: id.clone(),
        ch_project_id: id.clone(),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    };
    let credentials = turmeric_chaccess::ensure_project(admin, &project)
        .await
        .unwrap();
    let reader = ProjectReadCapability::new(
        turmeric_store::client(url, &credentials.user, &credentials.password),
        id.clone(),
    );
    (id, reader)
}

fn execute<'a>(
    input: &'a Insight,
    project: &'a str,
    reader: &'a ProjectReadCapability,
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
    let matrix = retention_matrix(&result);
    // Cohort starts are the instants of the Berlin Mondays: CET before the
    // 2026-03-29 switch, CEST after it.
    assert_eq!(
        matrix,
        vec![
            (ms("2026-03-22T23:00:00Z"), 3, vec![3, 2, 1]),
            (ms("2026-03-29T22:00:00Z"), 1, vec![1, 1, 0]),
            (ms("2026-04-05T22:00:00Z"), 2, vec![2, 0, 0]),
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
    // then returns in week 2: resurrecting, since it was seen before week 1.
    // `fresh` is new in week 1 and returning in week 2. `gone` is active only
    // in week 1, so week 2 is dormant.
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
    let rows = lifecycle_rows(&result);
    // Berlin Monday midnights: CEST for both 2026-03-30 and 2026-04-06.
    let week1 = ms("2026-03-29T22:00:00Z");
    let week2 = ms("2026-04-05T22:00:00Z");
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

const BERLIN: &str = "Europe/Berlin";
const LOS_ANGELES: &str = "America/Los_Angeles";

fn row(project: &str, person: &str, id: u128, name: &str, ts: &str) -> Seed {
    seeded(
        project,
        person,
        id,
        name,
        ts.parse().unwrap(),
        &json!({}),
        &json!({}),
    )
}

fn ms(instant: &str) -> i64 {
    instant.parse::<DateTime<Utc>>().unwrap().timestamp_millis()
}

fn retention_matrix(result: &RetentionResult) -> Vec<(i64, u64, Vec<u64>)> {
    result
        .cohorts
        .iter()
        .map(|cohort| {
            (
                cohort.start_ms,
                cohort.size,
                cohort.values.iter().map(|value| value.persons).collect(),
            )
        })
        .collect()
}

fn lifecycle_rows(result: &LifecycleResult) -> Vec<(i64, i64, i64, i64, i64)> {
    result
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
        .collect()
}

fn stickiness_buckets(result: &StickinessResult) -> Vec<(u32, u64)> {
    result
        .buckets
        .iter()
        .map(|bucket| (bucket.periods, bucket.persons))
        .collect()
}

async fn retention_result(
    input: &Insight,
    project: &str,
    reader: &ProjectReadCapability,
    timezone: &str,
) -> RetentionResult {
    let QueryResult::Retention(result) = execute(input, project, reader, timezone).await else {
        panic!("expected retention")
    };
    result
}

async fn lifecycle_result(
    input: &Insight,
    project: &str,
    reader: &ProjectReadCapability,
    timezone: &str,
) -> LifecycleResult {
    let QueryResult::Lifecycle(result) = execute(input, project, reader, timezone).await else {
        panic!("expected lifecycle")
    };
    result
}

async fn stickiness_result(
    input: &Insight,
    project: &str,
    reader: &ProjectReadCapability,
    timezone: &str,
) -> StickinessResult {
    let QueryResult::Stickiness(result) = execute(input, project, reader, timezone).await else {
        panic!("expected stickiness")
    };
    result
}

#[tokio::test]
async fn real_clickhouse_retention_local_calendar_offsets() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (berlin, berlin_reader) = provision(&admin, &url, "cal-berlin").await;
    let (la, la_reader) = provision(&admin, &url, "cal-la").await;
    seed(
        &admin,
        &[
            // Europe/Berlin weekly cohorts. p1 returns Monday 00:30 local, which is
            // Sunday 22:30Z: one week after a Monday 00:30 start.
            row(&berlin, "p1", 1, "signup", "2026-03-22T23:30:00Z"),
            row(&berlin, "p1", 2, "return", "2026-03-29T22:30:00Z"),
            // p2 returns Sunday 23:30 local, still in the cohort week: offset 0.
            row(&berlin, "p2", 3, "signup", "2026-03-23T11:00:00Z"),
            row(&berlin, "p2", 4, "return", "2026-03-29T21:30:00Z"),
            // p3 returns Monday 00:30 local two weeks after its start.
            row(&berlin, "p3", 5, "signup", "2026-03-22T23:10:00Z"),
            row(&berlin, "p3", 6, "return", "2026-04-05T22:30:00Z"),
            // p4 returns Monday Apr 13 00:30 local, after `until`: outside the window.
            row(&berlin, "p4", 7, "signup", "2026-03-23T08:00:00Z"),
            row(&berlin, "p4", 8, "return", "2026-04-12T22:30:00Z"),
            // p5 starts Monday Mar 30 00:30 local and returns one week later.
            row(&berlin, "p5", 9, "signup", "2026-03-29T22:30:00Z"),
            row(&berlin, "p5", 10, "return", "2026-04-05T22:20:00Z"),
            // Los Angeles daily cohorts (PDT, UTC-7).
            // q1 returns at 17:00 local on its start day, the next UTC day.
            row(&la, "q1", 11, "signup", "2026-03-10T16:00:00Z"),
            row(&la, "q1", 12, "return", "2026-03-11T00:00:00Z"),
            // q2 returns at 00:30 local the next day.
            row(&la, "q2", 13, "signup", "2026-03-10T17:00:00Z"),
            row(&la, "q2", 14, "return", "2026-03-11T07:30:00Z"),
            // q3 returns at 23:30 local three days later, before `until`.
            row(&la, "q3", 15, "signup", "2026-03-10T18:00:00Z"),
            row(&la, "q3", 16, "return", "2026-03-14T06:30:00Z"),
            // q4 starts 22:00 local Mar 13, which is Mar 14 UTC: cohort Mar 13.
            row(&la, "q4", 17, "signup", "2026-03-14T05:00:00Z"),
            // q5 starts Mar 14 00:30 local, after `until`: outside the window.
            row(&la, "q5", 18, "signup", "2026-03-14T07:30:00Z"),
        ],
    )
    .await;

    let berlin_since = "2026-03-22T23:00:00Z";
    let berlin_until = "2026-04-12T22:00:00Z";
    let custom = document(
        retention("signup", "return", Some(vec![1, 2, 3]), "week"),
        berlin_since,
        berlin_until,
        "week",
    );
    let result = retention_result(&custom, &berlin, &berlin_reader, BERLIN).await;
    assert_eq!(
        retention_matrix(&result),
        vec![
            (ms("2026-03-22T23:00:00Z"), 4, vec![4, 1, 1, 0]),
            (ms("2026-03-29T22:00:00Z"), 1, vec![1, 1, 0, 0]),
        ]
    );

    // Default brackets stop at the last unit that begins before `until`.
    let default = document(
        retention("signup", "return", None, "week"),
        berlin_since,
        berlin_until,
        "week",
    );
    let result = retention_result(&default, &berlin, &berlin_reader, BERLIN).await;
    assert_eq!(
        retention_matrix(&result),
        vec![
            (ms("2026-03-22T23:00:00Z"), 4, vec![4, 1, 1]),
            (ms("2026-03-29T22:00:00Z"), 1, vec![1, 1]),
        ]
    );

    let la_since = "2026-03-10T07:00:00Z";
    let la_until = "2026-03-14T07:00:00Z";
    let daily = document(
        retention("signup", "return", None, "day"),
        la_since,
        la_until,
        "day",
    );
    let result = retention_result(&daily, &la, &la_reader, LOS_ANGELES).await;
    assert_eq!(
        retention_matrix(&result),
        vec![
            (ms(la_since), 3, vec![3, 1, 0, 1]),
            (ms("2026-03-13T07:00:00Z"), 1, vec![1]),
        ]
    );
}

#[tokio::test]
async fn real_clickhouse_lifecycle_local_calendar_dst_gaps_and_lookback() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (dst, dst_reader) = provision(&admin, &url, "life-dst").await;
    let (gap, gap_reader) = provision(&admin, &url, "life-gap").await;
    seed(
        &admin,
        &[
            // dan is active at 10:00 local on Mar 28, 29 and 30. The DST switch is
            // on Mar 29, which changes the day's UTC length, not its local interval.
            row(&dst, "dan", 1, "seen", "2026-03-28T09:00:00Z"),
            row(&dst, "dan", 2, "seen", "2026-03-29T08:00:00Z"),
            row(&dst, "dan", 3, "seen", "2026-03-30T08:00:00Z"),
            // old1 was active only before the window: Monday Mar 23 00:30 local.
            row(&gap, "old1", 4, "seen", "2026-03-22T23:30:00Z"),
            // gap1 is active once, in the second week of the window.
            row(&gap, "gap1", 5, "seen", "2026-04-07T08:00:00Z"),
        ],
    )
    .await;

    // Berlin days Mar 28 through Mar 31.
    let daily = document(
        lifecycle("seen"),
        "2026-03-27T23:00:00Z",
        "2026-03-31T22:00:00Z",
        "day",
    );
    let result = lifecycle_result(&daily, &dst, &dst_reader, BERLIN).await;
    assert_eq!(
        lifecycle_rows(&result),
        vec![
            (ms("2026-03-27T23:00:00Z"), 1, 0, 0, 0),
            (ms("2026-03-28T23:00:00Z"), 0, 1, 0, 0),
            (ms("2026-03-29T22:00:00Z"), 0, 1, 0, 0),
            (ms("2026-03-30T22:00:00Z"), 0, 0, 0, -1),
        ]
    );

    // Berlin weeks Mar 30 through Apr 27: every interval is present, empty or not.
    let weekly = document(
        lifecycle("seen"),
        "2026-03-29T22:00:00Z",
        "2026-05-03T22:00:00Z",
        "week",
    );
    let result = lifecycle_result(&weekly, &gap, &gap_reader, BERLIN).await;
    assert_eq!(
        lifecycle_rows(&result),
        vec![
            (ms("2026-03-29T22:00:00Z"), 0, 0, 0, -1),
            (ms("2026-04-05T22:00:00Z"), 1, 0, 0, 0),
            (ms("2026-04-12T22:00:00Z"), 0, 0, 0, -1),
            (ms("2026-04-19T22:00:00Z"), 0, 0, 0, 0),
            (ms("2026-04-26T22:00:00Z"), 0, 0, 0, 0),
        ]
    );
}

#[tokio::test]
async fn real_clickhouse_lifecycle_unaligned_since_leading_interval() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (lead, lead_reader) = provision(&admin, &url, "life-lead").await;
    seed(
        &admin,
        &[
            // The Berlin week of Monday 2026-03-23 00:00 local starts at
            // 2026-03-22T23:00Z. p and r are active in it, before `since` below.
            row(&lead, "p", 1, "seen", "2026-03-22T23:30:00Z"),
            row(&lead, "r", 2, "seen", "2026-03-22T23:30:00Z"),
            // p is active again in the week of Mar 30, where s is new.
            row(&lead, "p", 3, "seen", "2026-03-31T10:00:00Z"),
            row(&lead, "s", 4, "seen", "2026-03-31T11:00:00Z"),
        ],
    )
    .await;
    // The week of Mar 30 is the first displayed interval. p is returning there
    // because the unaligned leading week is its previous interval. r is dormant
    // there. p and s are dormant in the week of Apr 6.
    let expected = vec![
        (ms("2026-03-29T22:00:00Z"), 1, 1, 0, -1),
        (ms("2026-04-05T22:00:00Z"), 0, 0, 0, -2),
    ];
    let unaligned = document(
        lifecycle("seen"),
        "2026-03-23T00:00:00Z",
        "2026-04-06T00:00:00Z",
        "week",
    );
    let result = lifecycle_result(&unaligned, &lead, &lead_reader, BERLIN).await;
    assert_eq!(lifecycle_rows(&result), expected);

    // Aligned `since` at the Mar 30 boundary reads the same statuses from `seen`.
    let aligned = document(
        lifecycle("seen"),
        "2026-03-29T22:00:00Z",
        "2026-04-06T00:00:00Z",
        "week",
    );
    let result = lifecycle_result(&aligned, &lead, &lead_reader, BERLIN).await;
    assert_eq!(lifecycle_rows(&result), expected);

    // A window that begins and ends inside the Mar 23 week starts no interval.
    let inside = document(
        lifecycle("seen"),
        "2026-03-23T00:00:00Z",
        "2026-03-23T12:00:00Z",
        "week",
    );
    let result = lifecycle_result(&inside, &lead, &lead_reader, BERLIN).await;
    assert!(result.intervals.is_empty());
}

#[tokio::test]
async fn real_clickhouse_stickiness_local_calendar_bounds() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (la, la_reader) = provision(&admin, &url, "stick-la").await;
    let (berlin, berlin_reader) = provision(&admin, &url, "stick-berlin").await;
    let (empty, empty_reader) = provision(&admin, &url, "stick-empty").await;
    seed(
        &admin,
        &[
            // Los Angeles days (PDT). s1 is active Mar 10 and Mar 11 local. s2 is
            // active at 23:00 local Mar 12, which is Mar 13 UTC. s3 is active on all
            // three days. s4 is at 01:00 local Mar 13, after `until`.
            row(&la, "s1", 1, "opened", "2026-03-10T16:00:00Z"),
            row(&la, "s1", 2, "opened", "2026-03-12T00:00:00Z"),
            row(&la, "s2", 3, "opened", "2026-03-13T06:00:00Z"),
            row(&la, "s3", 4, "opened", "2026-03-10T17:00:00Z"),
            row(&la, "s3", 5, "opened", "2026-03-11T17:00:00Z"),
            row(&la, "s3", 6, "opened", "2026-03-12T17:00:00Z"),
            row(&la, "s4", 7, "opened", "2026-03-13T08:00:00Z"),
            // Berlin weeks. t1 is active in both weeks, its second event at Monday
            // 00:45 local before `until`. t2 is active in the first week only.
            row(&berlin, "t1", 8, "opened", "2026-03-23T11:00:00Z"),
            row(&berlin, "t1", 9, "opened", "2026-03-29T22:45:00Z"),
            row(&berlin, "t2", 10, "opened", "2026-03-23T09:00:00Z"),
        ],
    )
    .await;

    let la_since = "2026-03-10T07:00:00Z";
    let la_until = "2026-03-13T07:00:00Z";
    let days = document(stickiness("opened"), la_since, la_until, "day");
    let result = stickiness_result(&days, &la, &la_reader, LOS_ANGELES).await;
    assert_eq!(result.intervals, 3);
    assert_eq!(stickiness_buckets(&result), vec![(1, 1), (2, 1), (3, 1)]);

    let weeks = document(
        stickiness("opened"),
        "2026-03-22T23:00:00Z",
        "2026-03-29T23:30:00Z",
        "week",
    );
    let result = stickiness_result(&weeks, &berlin, &berlin_reader, BERLIN).await;
    assert_eq!(result.intervals, 2);
    assert_eq!(stickiness_buckets(&result), vec![(1, 1), (2, 1)]);

    // An empty window still reports its calendar interval count.
    let result = stickiness_result(&days, &empty, &empty_reader, LOS_ANGELES).await;
    assert_eq!(result.intervals, 3);
    assert!(result.buckets.is_empty());
}

#[tokio::test]
async fn real_clickhouse_lifecycle_mid_week_since_matches_monday_since() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (mid, mid_reader) = provision(&admin, &url, "life-mid").await;
    seed(
        &admin,
        &[
            // The Berlin week of Monday 2026-03-02 holds p, q and r. The week of
            // Monday 2026-03-09 holds p and q again.
            row(&mid, "p", 5, "seen", "2026-03-02T10:00:00Z"),
            row(&mid, "q", 6, "seen", "2026-03-02T10:00:00Z"),
            row(&mid, "r", 7, "seen", "2026-03-02T10:00:00Z"),
            row(&mid, "p", 8, "seen", "2026-03-10T10:00:00Z"),
            row(&mid, "q", 9, "seen", "2026-03-10T10:00:00Z"),
        ],
    )
    .await;
    // since is Wednesday 2026-03-04 local, inside the Mar 2 week, which is read
    // as the previous interval but not displayed. The result must match the
    // Monday since that starts the Mar 9 week.
    let expected = vec![
        (ms("2026-03-08T23:00:00Z"), 0, 2, 0, -1),
        (ms("2026-03-15T23:00:00Z"), 0, 0, 0, -2),
    ];
    let mid_week = document(
        lifecycle("seen"),
        "2026-03-03T23:00:00Z",
        "2026-03-18T12:00:00Z",
        "week",
    );
    let result = lifecycle_result(&mid_week, &mid, &mid_reader, BERLIN).await;
    assert_eq!(lifecycle_rows(&result), expected);

    let monday = document(
        lifecycle("seen"),
        "2026-03-08T23:00:00Z",
        "2026-03-18T12:00:00Z",
        "week",
    );
    let result = lifecycle_result(&monday, &mid, &mid_reader, BERLIN).await;
    assert_eq!(lifecycle_rows(&result), expected);
}

#[tokio::test]
async fn real_clickhouse_trends_week_buckets_start_at_local_midnight() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "trends-week").await;

    // Trends week keys are the project-timezone Monday midnight. Europe/Berlin
    // Monday 2026-03-23 00:00 CET is 2026-03-22T23:00Z; Monday 2026-03-30
    // 00:00 CEST, after the DST change, is 2026-03-29T22:00Z. UTC midnight of
    // those dates is a different instant.
    let rows = [
        row(&project, "ada", 1, "visit", "2026-03-29T21:30:00Z"),
        row(&project, "ben", 2, "visit", "2026-03-30T10:00:00Z"),
    ];
    seed(&admin, &rows).await;
    let kind = json!({
        "kind": "trends",
        "series": [{"source": "event", "name": "visit", "math": {"type": "total"}}],
        "display": "line",
    });
    let input = document(kind, "2026-03-22T23:00:00Z", "2026-04-12T22:00:00Z", "week");
    let result = execute(&input, &project, &reader, "Europe/Berlin").await;
    let QueryResult::Trends(trends) = result else {
        unreachable!()
    };
    let buckets: Vec<(i64, Option<f64>)> = trends.series[0]
        .buckets
        .iter()
        .map(|bucket| {
            (
                bucket.start_ms,
                bucket.value.as_ref().and_then(|n| n.as_f64()),
            )
        })
        .collect();
    assert_eq!(
        buckets,
        vec![
            (ms("2026-03-22T23:00:00Z"), Some(1.0)),
            (ms("2026-03-29T22:00:00Z"), Some(1.0)),
        ]
    );
}

fn relative_document(kind: serde_json::Value, count: u32, unit: &str, interval: &str) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "relative", "count": count, "unit": unit},
        "interval": interval,
        "insight": kind,
    }))
    .unwrap()
}

/// Relative windows resolve to the same instants as their absolute spelling,
/// and every kind must execute on a Date-typed week start.
#[tokio::test]
async fn real_clickhouse_relative_windows_bucket_like_absolute_ones() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "relative-windows").await;
    // `execute` fixes now at 2026-04-06T10:00Z. Two week units ending then run
    // from Berlin Monday 2026-03-30 00:00 (2026-03-29T22:00Z), and the current
    // week starts Monday 2026-04-06 (2026-04-05T22:00Z).
    let rows = [
        row(&project, "ada", 1, "signup", "2026-03-30T09:00:00Z"),
        row(&project, "ada", 2, "visit", "2026-03-31T09:00:00Z"),
        row(&project, "ada", 3, "visit", "2026-04-06T08:00:00Z"),
        row(&project, "ben", 4, "signup", "2026-03-31T09:00:00Z"),
        row(&project, "ben", 5, "visit", "2026-04-01T09:00:00Z"),
        // Before the window: lifecycle lookback only, outside every window count.
        row(&project, "ben", 6, "visit", "2026-03-20T09:00:00Z"),
    ];
    seed(&admin, &rows).await;
    let first_week = ms("2026-03-29T22:00:00Z");
    let second_week = ms("2026-04-05T22:00:00Z");

    let retention_doc = relative_document(
        retention("signup", "visit", None, "week"),
        2,
        "week",
        "week",
    );
    let result = retention_result(&retention_doc, &project, &reader, "Europe/Berlin").await;
    // The W1 cohort holds ada and ben. ada returns in W2, offset 1.
    assert_eq!(retention_matrix(&result), vec![(first_week, 2, vec![2, 1])]);

    let sticky_doc = relative_document(stickiness("visit"), 2, "week", "week");
    let result = stickiness_result(&sticky_doc, &project, &reader, "Europe/Berlin").await;
    assert_eq!(result.intervals, 2);
    assert_eq!(stickiness_buckets(&result), vec![(1, 1), (2, 1)]);

    let life_doc = relative_document(lifecycle("visit"), 2, "week", "week");
    let result = lifecycle_result(&life_doc, &project, &reader, "Europe/Berlin").await;
    // ada is new in W1 and returning in W2. ben was seen the week before the
    // window, so his W1 visit resurrects him and his W2 absence is dormant.
    assert_eq!(
        lifecycle_rows(&result),
        vec![(first_week, 1, 0, 1, 0), (second_week, 0, 1, 0, -1)]
    );
}

/// Hour buckets are elapsed hours and day buckets are local days, including the
/// DST switches that Berlin and Havana make inside the windows.
#[tokio::test]
async fn real_clickhouse_hour_and_day_buckets_follow_the_zone() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "zone-buckets").await;
    let rows = [
        // Berlin springs forward at 02:00 CET on 2026-03-29, so the real hours
        // 00:00Z, 01:00Z and 02:00Z are consecutive. hal returns in the second.
        row(&project, "hal", 1, "spring", "2026-03-29T00:30:00Z"),
        row(&project, "hal", 2, "spring", "2026-03-29T01:30:00Z"),
        // Berlin falls back on 2026-10-25: 00:00Z and 01:00Z both read 02:xx
        // local and are two distinct hours.
        row(&project, "ivy", 3, "fall", "2026-10-25T00:30:00Z"),
        row(&project, "ivy", 4, "fall", "2026-10-25T01:30:00Z"),
        // Havana switches at midnight, so 2026-03-08 starts at 01:00 CDT (05:00Z).
        row(&project, "hal", 5, "havana", "2026-03-08T16:00:00Z"),
    ];
    seed(&admin, &rows).await;

    let spring = document(
        lifecycle("spring"),
        "2026-03-28T23:00:00Z",
        "2026-03-29T03:00:00Z",
        "hour",
    );
    let result = lifecycle_result(&spring, &project, &reader, "Europe/Berlin").await;
    assert_eq!(
        lifecycle_rows(&result),
        vec![
            (ms("2026-03-28T23:00:00Z"), 0, 0, 0, 0),
            (ms("2026-03-29T00:00:00Z"), 1, 0, 0, 0),
            (ms("2026-03-29T01:00:00Z"), 0, 1, 0, 0),
            (ms("2026-03-29T02:00:00Z"), 0, 0, 0, -1),
        ]
    );
    let spring_sticky = document(
        stickiness("spring"),
        "2026-03-28T23:00:00Z",
        "2026-03-29T03:00:00Z",
        "hour",
    );
    let result = stickiness_result(&spring_sticky, &project, &reader, "Europe/Berlin").await;
    assert_eq!(result.intervals, 4);
    assert_eq!(stickiness_buckets(&result), vec![(2, 1)]);

    let fall = document(
        lifecycle("fall"),
        "2026-10-24T22:00:00Z",
        "2026-10-25T04:00:00Z",
        "hour",
    );
    let result = lifecycle_result(&fall, &project, &reader, "Europe/Berlin").await;
    assert_eq!(
        lifecycle_rows(&result),
        vec![
            (ms("2026-10-24T22:00:00Z"), 0, 0, 0, 0),
            (ms("2026-10-24T23:00:00Z"), 0, 0, 0, 0),
            (ms("2026-10-25T00:00:00Z"), 1, 0, 0, 0),
            (ms("2026-10-25T01:00:00Z"), 0, 1, 0, 0),
            (ms("2026-10-25T02:00:00Z"), 0, 0, 0, -1),
            (ms("2026-10-25T03:00:00Z"), 0, 0, 0, 0),
        ]
    );
    let fall_sticky = document(
        stickiness("fall"),
        "2026-10-24T22:00:00Z",
        "2026-10-25T04:00:00Z",
        "hour",
    );
    let result = stickiness_result(&fall_sticky, &project, &reader, "Europe/Berlin").await;
    assert_eq!(result.intervals, 6);
    assert_eq!(stickiness_buckets(&result), vec![(2, 1)]);

    let havana = document(
        lifecycle("havana"),
        "2026-03-07T05:00:00Z",
        "2026-03-10T04:00:00Z",
        "day",
    );
    let result = lifecycle_result(&havana, &project, &reader, "America/Havana").await;
    assert_eq!(
        lifecycle_rows(&result),
        vec![
            (ms("2026-03-07T05:00:00Z"), 0, 0, 0, 0),
            (ms("2026-03-08T05:00:00Z"), 1, 0, 0, 0),
            (ms("2026-03-09T04:00:00Z"), 0, 0, 0, -1),
        ]
    );
    let havana_sticky = document(
        stickiness("havana"),
        "2026-03-07T05:00:00Z",
        "2026-03-10T04:00:00Z",
        "day",
    );
    let result = stickiness_result(&havana_sticky, &project, &reader, "America/Havana").await;
    assert_eq!(result.intervals, 3);
    assert_eq!(stickiness_buckets(&result), vec![(1, 1)]);
}
