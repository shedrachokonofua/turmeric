//! Focused secured-insight acceptance (spec §10, §11): every compiled kind
//! resolves, compiles and executes through the same provisioned restricted
//! native read capability.
//!
//! One sequential test owns the file: it seeds events, definitions and identity
//! aliases, provisions a restricted surface per restriction set, then drives
//! `compile_resolved` and `Compiled::execute` with the capability that was
//! provisioned for that exact access context. It also submits one insight
//! through the real API route and executes the stored job through the real
//! runner, so the restricted path is the runnable one rather than a helper.
//!
//! The fixture separates visible from hidden values and permitted from excluded
//! rows so an accidentally unrestricted read changes every asserted number. It
//! skips unless `TURMERIC_DATABASE_URL` and `TURMERIC_CLICKHOUSE_URL` are set;
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing service into a failure.

use std::collections::BTreeMap;
use std::time::Duration;

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
};
use chrono::{DateTime, Utc};
use clickhouse::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Connection as _;
use tower::ServiceExt as _;
use turmeric_api::runner::{self, Runner};
use turmeric_api::{AppState, router};
use turmeric_chaccess::{
    ReaderFactory, ReaderManifest, deprovision, deprovision_restricted, ensure_project,
    ensure_restricted, release_test_materializations, restricted_descriptor,
    restricted_surface_name,
};
use turmeric_control::{
    Actor, Control, NewApiToken, NewProject, Project, ProjectSettings, Role, Scope,
};
use turmeric_query::{
    AccessSubject, Authority, BreakdownDimension, ColumnSelector, CompileContext, EffectiveAccess,
    EffectiveScope, Insight, InsightError, KeySelector, QueryResult, ResolveError, Restrictions,
    SeriesResult, TrendsResult, compile_resolved,
};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

const SINCE: &str = "2026-04-01T00:00:00Z";
const UNTIL: &str = "2026-04-08T00:00:00Z";
const NOW: &str = "2026-04-08T00:00:00Z";
const LEASE_TTL: Duration = Duration::from_secs(60);

fn required() -> bool {
    std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1")
}

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if required() => panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1"),
        Err(_) => None,
    }
}

fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "UTC",
        now: NOW.parse().expect("now"),
        test_account_filters: &[],
    }
}

/// Midnight UTC of a fixture day, as epoch milliseconds.
fn day(day: u32) -> i64 {
    format!("2026-04-{day:02}T00:00:00Z")
        .parse::<DateTime<Utc>>()
        .expect("day")
        .timestamp_millis()
}

fn instant(value: &str) -> DateTime<Utc> {
    value.parse().expect("instant")
}

fn base(kind: Value) -> Value {
    json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "insight": kind,
    })
}

fn event_series(name: &str, math: Value) -> Value {
    json!({"source": "event", "name": name, "math": math})
}

fn total() -> Value {
    json!({"type": "total"})
}

fn unique_persons() -> Value {
    json!({"type": "unique_persons"})
}

fn unique_sessions() -> Value {
    json!({"type": "unique_sessions"})
}

fn filter(source: &str, key: &str, operator: &str, values: Value) -> Value {
    json!({"source": source, "key": key, "operator": operator, "values": values})
}

fn string(value: &str) -> Value {
    json!({"type": "string", "value": value})
}

fn number(value: f64) -> Value {
    json!({"type": "number", "value": value})
}

fn with_filters(mut insight: Value, filters: Value) -> Value {
    insight["filters"] = filters;
    insight
}

fn event_is(key: &str, value: &str) -> Value {
    filter("event", key, "is", json!([string(value)]))
}

fn event_is_not_set(key: &str) -> Value {
    filter("event", key, "is_not_set", json!([]))
}

fn person_is(key: &str, value: &str) -> Value {
    filter("person", key, "is", json!([string(value)]))
}

fn person_is_not_set(key: &str) -> Value {
    filter("person", key, "is_not_set", json!([]))
}

fn dimension_is(value: &str) -> BreakdownDimension {
    BreakdownDimension::Value {
        value: json!(value),
    }
}

fn series_values(series: &SeriesResult) -> Vec<(i64, f64)> {
    series
        .buckets
        .iter()
        .map(|bucket| {
            (
                bucket.start_ms,
                bucket
                    .value
                    .as_ref()
                    .and_then(serde_json::Number::as_f64)
                    .unwrap_or_else(|| panic!("bucket value is not numeric: {bucket:?}")),
            )
        })
        .collect()
}

fn expected(pairs: &[(u32, f64)]) -> Vec<(i64, f64)> {
    pairs
        .iter()
        .map(|(day, value)| (self::day(*day), *value))
        .collect()
}

fn trends(result: &QueryResult) -> &TrendsResult {
    match result {
        QueryResult::Trends(trends) => trends,
        other => panic!("expected trends, got {other:?}"),
    }
}

fn one_series(result: &QueryResult) -> &SeriesResult {
    let trends = trends(result);
    assert_eq!(trends.series.len(), 1, "{trends:?}");
    &trends.series[0]
}

fn assert_trends(result: &QueryResult, pairs: &[(u32, f64)]) {
    assert_eq!(
        series_values(one_series(result)),
        expected(pairs),
        "{}",
        serde_json::to_string(&result).expect("result json")
    );
}

fn assert_dimension(result: &QueryResult, dimension: &BreakdownDimension, pairs: &[(u32, f64)]) {
    let trends = trends(result);
    let series = trends
        .series
        .iter()
        .find(|series| series.breakdown.as_ref() == Some(dimension))
        .unwrap_or_else(|| panic!("no series for {dimension:?}: {trends:?}"));
    assert_eq!(
        series_values(series),
        expected(pairs),
        "{dimension:?}: {}",
        serde_json::to_string(&result).expect("result json")
    );
}

/// The exact breakdown dimensions and buckets in a serialized result.
fn json_breakdowns(value: &Value) -> BTreeMap<String, Vec<(i64, f64)>> {
    let mut result = BTreeMap::new();
    for series in value["series"].as_array().expect("series") {
        let breakdown = &series["breakdown"];
        assert_eq!(breakdown["kind"], "value", "{breakdown}");
        let key = breakdown["value"]
            .as_str()
            .expect("string breakdown")
            .to_owned();
        let buckets = series["buckets"]
            .as_array()
            .expect("buckets")
            .iter()
            .map(|bucket| {
                (
                    bucket["start_ms"].as_i64().expect("start"),
                    bucket["value"].as_f64().expect("value"),
                )
            })
            .collect();
        result.insert(key, buckets);
    }
    result
}

/// One fixture event, written the same way the store writes events.
#[derive(Serialize, clickhouse::Row)]
struct FixtureEvent {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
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
    groups: std::collections::BTreeMap<String, String>,
    person_properties: String,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

struct Event<'a> {
    event: &'a str,
    distinct_id: &'a str,
    session_id: &'a str,
    at: DateTime<Utc>,
    properties: Value,
    person_properties: Value,
    release: &'a str,
}

impl<'a> Event<'a> {
    fn new(
        event: &'a str,
        distinct_id: &'a str,
        session_id: &'a str,
        at: DateTime<Utc>,
        properties: Value,
        person_properties: Value,
    ) -> Self {
        Self {
            event,
            distinct_id,
            session_id,
            at,
            properties,
            person_properties,
            release: "REL-SENTRY",
        }
    }
}

async fn insert_events(admin: &Client, project_id: &str, events: &[Event<'_>]) {
    let mut insert = admin
        .insert_unescaped::<FixtureEvent>("turmeric.events")
        .await
        .expect("events insert");
    for event in events {
        insert
            .write(&FixtureEvent {
                project_id: project_id.to_owned(),
                uuid: Uuid::new_v4(),
                event: event.event.to_owned(),
                distinct_id: event.distinct_id.to_owned(),
                session_id: event.session_id.to_owned(),
                ts: event.at,
                client_ts: event.at,
                sent_at: event.at,
                received_at: event.at,
                properties: event.properties.to_string(),
                groups: std::collections::BTreeMap::new(),
                person_properties: event.person_properties.to_string(),
                release: event.release.to_owned(),
                trace_id: String::new(),
                span_id: String::new(),
                batch_id: String::new(),
                expire_at: instant("2099-01-01T00:00:00Z"),
            })
            .await
            .expect("event row");
    }
    insert.end().await.expect("events end");
}

/// Permitted `env=prod` rows, excluded rows that would change every asserted
/// number, a pre-window permitted history row (dave) and a pre-window excluded
/// history row (eve) that separate the lifecycle lookback from authorization.
fn fixture() -> Vec<Event<'static>> {
    vec![
        Event::new(
            "view",
            "anon-a1",
            "s1",
            instant("2026-04-01T10:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 10, "tier": 1,
                "tier_name": "gold", "coupon": "TRIAL", "$host": "a.example",
                "$pathname": "/hidden-1", "email": "EV-SENTRY-1"
            }),
            json!({"plan": "pro", "email": "alice@example.test", "ssn": "SSN-A1"}),
        ),
        Event::new(
            "view",
            "anon-a2",
            "s2",
            instant("2026-04-01T11:00:00Z"),
            json!({
                "env": "prod", "country": "DE", "amount": 5, "tier": 2,
                "tier_name": "silver", "$host": "b.example", "note": ""
            }),
            json!({"plan": "pro", "email": "alice2@example.test", "ssn": "SSN-A2"}),
        ),
        Event::new(
            "view",
            "anon-b1",
            "s3",
            instant("2026-04-02T10:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 20, "tier": 1,
                "tier_name": "gold", "coupon": "SAVE", "$host": "a.example"
            }),
            json!({"plan": "free", "email": "bob@example.test", "ssn": "SSN-B"}),
        ),
        Event::new(
            "buy",
            "anon-a1",
            "s1",
            instant("2026-04-02T10:05:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 15, "tier": 1,
                "tier_name": "gold", "$host": "a.example"
            }),
            json!({"plan": "pro", "email": "alice@example.test", "ssn": "SSN-A1"}),
        ),
        Event::new(
            "buy",
            "anon-b1",
            "s3",
            instant("2026-04-03T09:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 30, "tier": 1,
                "tier_name": "gold", "$host": "a.example"
            }),
            json!({"plan": "free", "email": "bob@example.test", "ssn": "SSN-B"}),
        ),
        Event::new(
            "buy",
            "anon-c1",
            "s4",
            instant("2026-04-03T12:00:00Z"),
            json!({
                "env": "prod", "country": "FR", "amount": 8, "tier": "2",
                "tier_name": "silver", "$host": "c.example"
            }),
            json!({"plan": "free"}),
        ),
        Event::new(
            "view",
            "anon-a1",
            "s1",
            instant("2026-04-04T10:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 1, "tier": 1,
                "tier_name": "gold", "$host": "a.example"
            }),
            json!({"plan": "pro", "email": "alice@example.test", "ssn": "SSN-A1"}),
        ),
        Event::new(
            "view",
            "anon-d1",
            "s5",
            instant("2026-04-05T10:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 3, "tier": 2,
                "tier_name": "silver", "$host": "a.example"
            }),
            json!({"plan": "free", "email": "dave@example.test"}),
        ),
        Event::new(
            "buy",
            "anon-d1",
            "s5",
            instant("2026-04-05T10:30:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 4, "tier": 2,
                "tier_name": "silver", "$host": "a.example"
            }),
            json!({"plan": "free", "email": "dave@example.test"}),
        ),
        // Pre-window permitted history: dave is resurrecting, not new.
        Event::new(
            "buy",
            "anon-d1",
            "s5",
            instant("2026-03-30T09:00:00Z"),
            json!({
                "env": "prod", "country": "US", "amount": 2, "tier": 2,
                "tier_name": "silver", "$host": "a.example"
            }),
            json!({"plan": "free", "email": "dave@example.test"}),
        ),
        // Excluded rows: env != prod. None may affect a result.
        Event::new(
            "view",
            "anon-a1",
            "s1",
            instant("2026-04-01T09:00:00Z"),
            json!({
                "env": "dev", "country": "US", "amount": 100, "tier": 1,
                "tier_name": "gold", "$host": "a.example",
                "$pathname": "/hidden-excluded", "email": "EV-OUT-1"
            }),
            json!({"plan": "pro", "email": "alice@example.test", "ssn": "SSN-OUT"}),
        ),
        // Latest person snapshot overall, excluded: alice stays `pro` in view.
        Event::new(
            "view",
            "anon-a1",
            "s1",
            instant("2026-04-06T10:00:00Z"),
            json!({
                "env": "dev", "country": "US", "amount": 200, "tier": 1,
                "tier_name": "gold"
            }),
            json!({"plan": "free", "email": "alice@example.test", "ssn": "SSN-LATEST"}),
        ),
        Event::new(
            "buy",
            "anon-b1",
            "s3",
            instant("2026-04-03T15:00:00Z"),
            json!({"env": "dev", "country": "US", "amount": 50, "tier": 1}),
            json!({"plan": "free", "email": "bob@example.test"}),
        ),
        // Eve: excluded view and buy inside the window, excluded buy before it.
        Event::new(
            "view",
            "anon-e1",
            "s6",
            instant("2026-04-02T08:00:00Z"),
            json!({"env": "dev", "country": "US", "amount": 70, "tier": 2}),
            json!({"plan": "free"}),
        ),
        Event::new(
            "buy",
            "anon-e1",
            "s6",
            instant("2026-04-02T09:00:00Z"),
            json!({"env": "dev", "country": "US", "amount": 80, "tier": 2}),
            json!({"plan": "free"}),
        ),
        Event::new(
            "buy",
            "anon-e1",
            "s6",
            instant("2026-03-29T09:00:00Z"),
            json!({"env": "dev", "country": "US", "amount": 90, "tier": 2}),
            json!({"plan": "free"}),
        ),
        // Eve's only permitted event: she is new, not resurrecting.
        Event::new(
            "buy",
            "anon-e1",
            "s7",
            instant("2026-04-02T12:00:00Z"),
            json!({
                "env": "prod", "country": "GB", "amount": 12, "tier": 2,
                "tier_name": "silver", "$host": "e.example"
            }),
            json!({"plan": "free"}),
        ),
        // Carol's permitted view carries an explicit JSON null.
        Event::new(
            "view",
            "anon-c1",
            "s4",
            instant("2026-04-06T10:00:00Z"),
            json!({
                "env": "prod", "country": null, "amount": 7, "tier": 2,
                "tier_name": "silver", "$host": "c.example"
            }),
            json!({"plan": "free"}),
        ),
        // Frank: an excluded dev row whose only profile is `pro`. A surface
        // whose mandatory data view is `person:plan is pro` keeps him and
        // nobody else, because every permitted identity's latest raw profile
        // is `free`.
        Event::new(
            "view",
            "anon-f1",
            "s8",
            instant("2026-04-03T08:00:00Z"),
            json!({"env": "dev", "country": "US", "amount": 60, "tier": 2}),
            json!({"plan": "pro"}),
        ),
        // Gina: a permitted pre-window view. Comparison shifts it by the range
        // span onto the current day-4 bucket; it is outside every
        // current-window assertion, and her profile is `free`, so the person
        // data-view surface still keeps only frank.
        Event::new(
            "view",
            "anon-g1",
            "s9",
            instant("2026-03-28T00:00:00Z"),
            json!({"env": "prod", "country": "US", "amount": 9, "tier": 1}),
            json!({"plan": "free"}),
        ),
        // Helen's newest permitted snapshot has only a hidden key, so its
        // visible projection is empty. It must still win the latest-nonempty
        // selection: masking cannot resurrect her older visible `plan`.
        Event::new(
            "profile",
            "anon-h1",
            "s10",
            instant("2026-04-02T12:00:00Z"),
            json!({"env": "prod"}),
            json!({"plan": "pro"}),
        ),
        Event::new(
            "profile",
            "anon-h1",
            "s10",
            instant("2026-04-04T12:00:00Z"),
            json!({"env": "prod"}),
            json!({"ssn": "SSN-H"}),
        ),
        // Iris's newest snapshot is raw empty, so the documented nonempty
        // fallback still selects her older visible `plan`.
        Event::new(
            "profile",
            "anon-i1",
            "s11",
            instant("2026-04-02T13:00:00Z"),
            json!({"env": "prod"}),
            json!({"plan": "free"}),
        ),
        Event::new(
            "profile",
            "anon-i1",
            "s11",
            instant("2026-04-04T13:00:00Z"),
            json!({"env": "prod"}),
            json!({}),
        ),
    ]
}

/// Project B's row: visible to its own project, never to A's restricted read.
fn project_b_fixture() -> Event<'static> {
    Event::new(
        "view",
        "anon-b-ob",
        "s-b",
        instant("2026-04-01T10:00:00Z"),
        json!({"env": "prod", "country": "US", "amount": 999}),
        json!({"plan": "pro"}),
    )
}

/// The policy a restricted principal is assigned. It is the canonical source
/// of both the effective access the test provisions and the restrictions the
/// surface enforces.
fn policy_document() -> Value {
    json!({
        "version": 1,
        "data_view": [event_is("env", "prod")],
        "hidden_columns": ["events.release"],
        "hidden_keys": ["event.email", "event.$pathname", "person.ssn"],
    })
}

/// One definition mirror row. The mirror worker writes the same shape.
async fn mirror(
    admin: &Client,
    project: &str,
    table: &str,
    name: &str,
    definition: &Value,
    version: u64,
    deleted: u8,
) {
    admin
        .query(&format!(
            "INSERT INTO turmeric.{table} \
             (project_id, name, definition, version, updated_at, deleted) \
             VALUES (?, ?, ?, ?, now64(6), ?)"
        ))
        .bind(project)
        .bind(name)
        .bind(definition.to_string())
        .bind(version)
        .bind(deleted)
        .execute()
        .await
        .expect("definition mirror row");
}

async fn lookup_row(
    admin: &Client,
    project: &str,
    table: &str,
    key: &str,
    value: &Value,
    version: u64,
) {
    admin
        .query(
            "INSERT INTO turmeric.lookup_rows \
             (project_id, name, key, value, version, deleted) \
             VALUES (?, ?, ?, ?, ?, 0)",
        )
        .bind(project)
        .bind(table)
        .bind(key)
        .bind(value.to_string())
        .bind(version)
        .execute()
        .await
        .expect("lookup row");
}

fn virtual_event(event: &str, filters: Value) -> Value {
    json!({"matchers": [{"event": event, "filters": filters}]})
}

fn lower_property(key: &str) -> Value {
    json!({"expression": {
        "op": "lower",
        "value": {
            "op": "property",
            "property": {"source": "event", "key": key},
            "value_type": "string"
        }
    }})
}

async fn seed_definitions(admin: &Client, project: &str) {
    for (name, document) in [
        (
            "checkout",
            virtual_event("buy", json!([event_is("country", "US")])),
        ),
        (
            "host_a",
            virtual_event("view", json!([event_is("$host", "a.example")])),
        ),
        (
            "leak_path",
            virtual_event("view", json!([event_is("$pathname", "/hidden-1")])),
        ),
    ] {
        mirror(admin, project, "virtual_events", name, &document, 1, 0).await;
    }
    for (name, key) in [("country_name", "country"), ("path_leak", "$pathname")] {
        mirror(
            admin,
            project,
            "property_rules",
            name,
            &lower_property(key),
            1,
            0,
        )
        .await;
    }
    // A derived property whose source is the resolved person profile: the
    // restricted compile must read the surface's sanitized person snapshot,
    // not a privileged one.
    mirror(
        admin,
        project,
        "property_rules",
        "person_plan",
        &json!({"expression": {
            "op": "lower",
            "value": {
                "op": "property",
                "property": {"source": "person", "key": "plan"},
                "value_type": "string"
            }
        }}),
        1,
        0,
    )
    .await;
    for (name, source, value_type) in [
        ("tier_name", "tier_name", "string"),
        ("tier_score", "tier_name", "number"),
    ] {
        mirror(
            admin,
            project,
            "lookup_tables",
            name,
            &json!({"source": {"source": "event", "key": source}, "value_type": value_type}),
            1,
            0,
        )
        .await;
    }
    for (key, value) in [
        ("gold", json!({"type": "string", "value": "Gold"})),
        ("silver", json!({"type": "string", "value": "Silver"})),
    ] {
        lookup_row(admin, project, "tier_name", key, &value, 1).await;
    }
    for (key, value) in [
        ("gold", json!({"type": "number", "value": 10})),
        ("silver", json!({"type": "number", "value": 20})),
    ] {
        lookup_row(admin, project, "tier_score", key, &value, 1).await;
    }
}

fn manual_access(
    project: &Project,
    restrictions: Restrictions,
    authority: &str,
) -> EffectiveAccess {
    EffectiveAccess {
        project_id: project.id,
        subject: AccessSubject::Member(Uuid::new_v4()),
        authority: Authority {
            id: authority.to_owned(),
            revision: 1,
        },
        scope: EffectiveScope::Restricted(restrictions),
        policies: Vec::new(),
    }
}

fn hidden_columns(columns: &[ColumnSelector]) -> Restrictions {
    Restrictions {
        predicates: vec![
            serde_json::from_value(event_is("env", "prod")).expect("data-view predicate"),
        ],
        hidden_columns: columns.to_vec(),
        hidden_keys: Vec::new(),
    }
}

async fn run(
    capability: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: Value,
) -> QueryResult {
    let insight: Insight = serde_json::from_value(insight).expect("insight");
    let compiled = compile_resolved(capability, &insight, context(project))
        .await
        .expect("restricted compile");
    compiled
        .execute(capability)
        .await
        .expect("restricted execute")
}

/// Compile without executing, so a test can inspect the SQL the restricted
/// capability produces (for example, that it names no stored `prop_*` column).
async fn compiled_sql(
    capability: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: Value,
) -> String {
    let insight: Insight = serde_json::from_value(insight).expect("insight");
    compile_resolved(capability, &insight, context(project))
        .await
        .expect("restricted compile")
        .sql()
        .to_owned()
}

async fn failure(
    capability: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: Value,
) -> ResolveError {
    let insight: Insight = serde_json::from_value(insight).expect("insight");
    compile_resolved(capability, &insight, context(project))
        .await
        .expect_err("compile must be refused")
}

fn restricted_input(error: ResolveError, selector: &str) -> InsightError {
    match error {
        ResolveError::Insight(error @ InsightError::RestrictedInput { .. }) => {
            let InsightError::RestrictedInput {
                selector: found,
                feature,
            } = &error
            else {
                unreachable!()
            };
            assert_eq!(found.as_str(), selector, "{error}");
            assert!(!feature.is_empty(), "{error}");
            error
        }
        other => panic!("expected restricted input {selector}, got {other:?}"),
    }
}

/// Denies a direct read of a raw source the restricted reader must not reach.
async fn expect_denied(client: &Client, sql: &str, what: &str) {
    let error = client
        .query(sql)
        .execute()
        .await
        .expect_err(&format!("{what} must be denied"));
    let text = error.to_string();
    assert!(
        text.contains("ACCESS_DENIED")
            || text.contains("Not enough privileges")
            || text.contains("necessary to have")
            || text.contains("UNKNOWN_TABLE")
            || text.contains("UNKNOWN_DATABASE"),
        "{what}: {text}"
    );
}

/// Removes every native fixture this test provisioned, including when an
/// assertion panics: each restricted surface (user, database, policies,
/// dictionary, sanitizer columns and rolling ledger rows) and each project
/// reader with its identity dictionary. The surface ceiling (64 globally) and
/// the materialization ledger (16 per rolling hour) are shared with every
/// service test, so a successful run that left eight surfaces behind would
/// make the ninth run fail before it reached a single assertion.
///
/// `Drop` runs inside the test's runtime, which cannot be blocked on, so the
/// guard owns a dedicated thread and runtime with its own admin client. The
/// test's client drives its connections on the test runtime and must not be
/// reused here.
struct NativeCleanup {
    ch_url: String,
    project: Project,
    readers: Vec<Project>,
    restrictions: Vec<Restrictions>,
}

impl NativeCleanup {
    fn surface(&mut self, restrictions: &Restrictions) {
        if !self.restrictions.contains(restrictions) {
            self.restrictions.push(restrictions.clone());
        }
    }

    fn reader(&mut self, project: &Project) {
        if !self.readers.iter().any(|known| known.id == project.id) {
            self.readers.push(project.clone());
        }
    }
}

impl Drop for NativeCleanup {
    fn drop(&mut self) {
        let restrictions = std::mem::take(&mut self.restrictions);
        let readers = std::mem::take(&mut self.readers);
        let url = self.ch_url.clone();
        let project = self.project.clone();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            runtime.block_on(async move {
                let admin = turmeric_store::client(&url, "default", "");
                for restrictions in restrictions {
                    if let Ok((surface, _)) =
                        restricted_surface_name(&project.ch_project_id, &restrictions)
                    {
                        let _ = deprovision_restricted(&admin, &project, &restrictions).await;
                        let _ = release_test_materializations(&admin, &surface).await;
                    }
                }
                let _ = deprovision(&admin, &project).await;
                for reader in readers {
                    let _ = deprovision(&admin, &reader).await;
                }
            });
        });
        if thread.join().is_err() {
            eprintln!("restricted insights cleanup panicked");
        }
    }
}

#[derive(clickhouse::Row, Deserialize)]
struct Slot {
    slot: u32,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restricted_insights() {
    let Some(pg) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };

    // A private control database keeps the job claim and policy fixtures out
    // of every other service test.
    let name = format!("tres_{}", Uuid::new_v4().simple());
    let mut admin_pg = sqlx::PgConnection::connect(&pg).await.expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin_pg)
        .await
        .expect("create database");
    let mut url = url::Url::parse(&pg).expect("database url");
    url.set_path(&name);
    let control = Control::connect(url.as_str()).await.expect("control");
    control.migrate().await.expect("control migrate");

    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");

    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(
            &format!("restricted-{suffix}"),
            "Restricted",
            &Actor::Platform,
        )
        .await
        .expect("org");
    let project = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("r-{}", &suffix[..12]),
                name: "Restricted".into(),
                ch_project_id: format!("ria{}", &suffix[..13]),
                origins: vec!["https://restricted.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project;
    let mut cleanup = NativeCleanup {
        ch_url: ch_url.clone(),
        project: project.clone(),
        readers: Vec::new(),
        restrictions: Vec::new(),
    };
    let member = control
        .add_member(
            org.id,
            "restricted",
            "restricted@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let policy = control
        .create_access_policy(project.id, policy_document(), &Actor::Platform)
        .await
        .expect("policy");
    control
        .assign_access_policy(
            project.id,
            AccessSubject::Member(member.id),
            policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");
    let access = control
        .resolve_subject_access(project.id, AccessSubject::Member(member.id))
        .await
        .expect("effective access");
    let EffectiveScope::Restricted(restrictions) = &access.scope else {
        panic!("the assigned member is restricted");
    };
    cleanup.surface(restrictions);
    assert_eq!(restrictions.predicates.len(), 1);
    assert_eq!(
        restrictions.hidden_columns,
        vec![ColumnSelector::EventsRelease]
    );
    assert_eq!(
        restrictions.hidden_keys,
        vec![
            KeySelector::Event("$pathname".into()),
            KeySelector::Event("email".into()),
            KeySelector::Person("ssn".into()),
        ]
    );

    // Fixtures. Raw sentinels are proven present as admin before any surface
    // is provisioned, so "not visible" below is not "not stored".
    insert_events(&admin, &project.ch_project_id, &fixture()).await;
    let b_project = Project {
        id: Uuid::new_v4(),
        org_id: Uuid::new_v4(),
        slug: format!("rb-{}", &suffix[..12]),
        name: "B".into(),
        ch_project_id: format!("rib{}", &suffix[..13]),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    };
    insert_events(&admin, &b_project.ch_project_id, &[project_b_fixture()]).await;
    for (distinct_id, person_id) in [
        ("anon-a1", "alice"),
        ("anon-a2", "alice"),
        ("anon-b1", "bob"),
    ] {
        admin
            .query(
                "INSERT INTO turmeric.person_distinct_id \
                 (project_id, distinct_id, person_id, version, expire_at) \
                 VALUES (?, ?, ?, 1, now() + INTERVAL 1 DAY)",
            )
            .bind(&project.ch_project_id)
            .bind(distinct_id)
            .bind(person_id)
            .execute()
            .await
            .expect("identity alias");
    }
    seed_definitions(&admin, &project.ch_project_id).await;

    let stored: u64 = admin
        .query("SELECT count() AS rows FROM turmeric.events WHERE project_id = ? AND release LIKE 'REL-SENTRY%'")
        .bind(&project.ch_project_id)
        .fetch_one::<Count>()
        .await
        .expect("stored rows")
        .rows;
    assert_eq!(stored, 24, "all fixture rows exist before restriction");
    let hidden_event: u64 = admin
        .query("SELECT count() AS rows FROM turmeric.events WHERE project_id = ? AND JSONExtractString(properties, 'email') LIKE 'EV-SENTRY%'")
        .bind(&project.ch_project_id)
        .fetch_one::<Count>()
        .await
        .expect("hidden event sentinels")
        .rows;
    assert_eq!(hidden_event, 1);
    let hidden_person: u64 = admin
        .query("SELECT count() AS rows FROM turmeric.events WHERE project_id = ? AND JSONExtractString(person_properties, 'ssn') LIKE 'SSN-%'")
        .bind(&project.ch_project_id)
        .fetch_one::<Count>()
        .await
        .expect("hidden person sentinels")
        .rows;
    assert!(hidden_person >= 5);

    // The project reader and identity dictionary must be real before the
    // restricted reader claims what it cannot see.
    let project_credentials = ensure_project(&admin, &project)
        .await
        .expect("project reader");
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{}`",
            project.ch_project_id
        ))
        .execute()
        .await
        .expect("reload identity");
    let main_credentials = ensure_restricted(&admin, &project, &access)
        .await
        .expect("provision main surface")
        .expect("main credentials");
    let main_descriptor = restricted_descriptor(&admin, &project, &access)
        .await
        .expect("main readiness")
        .expect("main descriptor");

    // One surface per structural restriction so a permitted count can keep
    // working while the denied analysis carries a typed error.
    let structural = [
        (
            "no_identity",
            hidden_columns(&[ColumnSelector::EventsDistinctId]),
        ),
        ("no_uuid", hidden_columns(&[ColumnSelector::EventsUuid])),
        (
            "no_session",
            hidden_columns(&[ColumnSelector::EventsSessionId]),
        ),
        ("no_event", hidden_columns(&[ColumnSelector::EventsEvent])),
        ("no_ts", hidden_columns(&[ColumnSelector::EventsTs])),
        (
            "no_properties",
            hidden_columns(&[
                ColumnSelector::EventsProperties,
                ColumnSelector::EventsPersonProperties,
            ]),
        ),
    ];
    let mut structural_surfaces = Vec::new();
    for (authority, restrictions) in structural {
        cleanup.surface(&restrictions);
        let access = manual_access(&project, restrictions, &format!("sha256:{authority}"));
        let credentials = ensure_restricted(&admin, &project, &access)
            .await
            .unwrap_or_else(|error| panic!("provision {authority}: {error}"))
            .unwrap_or_else(|| panic!("{authority} credentials"));
        let descriptor = restricted_descriptor(&admin, &project, &access)
            .await
            .unwrap_or_else(|error| panic!("{authority} readiness: {error}"))
            .unwrap_or_else(|| panic!("{authority} descriptor"));
        structural_surfaces.push((authority, access, credentials, descriptor));
    }

    // A data-view predicate over the person profile. The surface's membership
    // dictionary must keep alice's rows and exclude the free-plan identities,
    // including alice's latest out-of-view snapshot, which is excluded by the
    // same data view and so cannot demote her.
    let people = Restrictions {
        predicates: vec![
            serde_json::from_value(person_is("plan", "pro")).expect("person data-view predicate"),
        ],
        ..Restrictions::default()
    };
    cleanup.surface(&people);
    let people_access = manual_access(&project, people, "sha256:people-view");
    let people_credentials = ensure_restricted(&admin, &project, &people_access)
        .await
        .expect("provision person surface")
        .expect("person credentials");
    let people_descriptor = restricted_descriptor(&admin, &project, &people_access)
        .await
        .expect("person readiness")
        .expect("person descriptor");

    let mut manifest = ReaderManifest::empty();
    manifest
        .set_project(&project.ch_project_id, &project_credentials.password)
        .expect("project entry");
    manifest
        .set_restricted(&main_descriptor, &main_credentials.password)
        .expect("main restricted entry");
    manifest
        .set_restricted(&people_descriptor, &people_credentials.password)
        .expect("person restricted entry");
    for (authority, _, credentials, descriptor) in &structural_surfaces {
        manifest
            .set_restricted(descriptor, &credentials.password)
            .unwrap_or_else(|error| panic!("{authority} manifest entry: {error}"));
    }
    let readers = ReaderFactory::new(ch_url.clone(), manifest);
    let main = readers
        .capability(&project, &access, Some(&main_descriptor))
        .expect("main capability");
    assert!(main.is_restricted());
    assert_eq!(
        main.sources().events,
        format!("{}.events", main_descriptor.user)
    );
    assert!(
        !<turmeric_chaccess::ReadCapability as turmeric_query::ReadCapability>::has_materialized_properties(&main)
    );
    let project_reader = readers
        .project_capability(&project.ch_project_id)
        .expect("project reader capability");
    let mut structural_capabilities = Vec::new();
    for (authority, access, _, descriptor) in &structural_surfaces {
        let capability = readers
            .capability(&project, access, Some(descriptor))
            .unwrap_or_else(|error| panic!("{authority} capability: {error}"));
        structural_capabilities.push((*authority, capability));
    }
    let structural = |name: &str| -> &turmeric_chaccess::ReadCapability {
        &structural_capabilities
            .iter()
            .find(|(authority, _)| *authority == name)
            .expect("structural capability")
            .1
    };
    let people_capability = readers
        .capability(&project, &people_access, Some(&people_descriptor))
        .expect("person capability");

    // ------------------------------------------------------------------
    // Compiled read paths. Every expectation is exact and changes if the
    // surface's row population or sanitized JSON is bypassed.
    // ------------------------------------------------------------------
    let view_total = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, view_total.clone()).await;
    assert_trends(&result, &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)]);
    assert!(trends(&result).sampling.is_none());

    let view_unique_persons = base(json!({
        "kind": "trends",
        "series": [event_series("view", unique_persons())],
        "display": "line"
    }));
    assert_trends(
        &run(&main, &project.ch_project_id, view_unique_persons.clone()).await,
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    let view_unique_sessions = base(json!({
        "kind": "trends",
        "series": [event_series("view", unique_sessions())],
        "display": "line"
    }));
    assert_trends(
        &run(&main, &project.ch_project_id, view_unique_sessions.clone()).await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );

    let view_sum = base(json!({
        "kind": "trends",
        "series": [event_series("view", json!({"type": "sum", "key": "amount"}))],
        "display": "line"
    }));
    assert_trends(
        &run(&main, &project.ch_project_id, view_sum).await,
        &[(1, 15.0), (2, 20.0), (4, 1.0), (5, 3.0), (6, 7.0)],
    );

    // Same-named hidden event key and visible person key.
    let event_email = with_filters(
        view_total.clone(),
        json!([event_is("email", "EV-SENTRY-1")]),
    );
    assert_trends(&run(&main, &project.ch_project_id, event_email).await, &[]);
    let event_email_missing = with_filters(view_total.clone(), json!([event_is_not_set("email")]));
    assert_trends(
        &run(&main, &project.ch_project_id, event_email_missing).await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    let person_email = with_filters(
        view_total.clone(),
        json!([person_is("email", "alice@example.test")]),
    );
    assert_trends(
        &run(&main, &project.ch_project_id, person_email).await,
        &[(1, 2.0), (4, 1.0)],
    );
    // The latest person snapshot overall is excluded from the surface, so it
    // cannot turn alice into `free`.
    let person_plan = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "person", "key": "plan"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, person_plan.clone()).await;
    assert_dimension(&result, &dimension_is("pro"), &[(1, 2.0), (4, 1.0)]);
    assert_dimension(
        &result,
        &dimension_is("free"),
        &[(2, 1.0), (5, 1.0), (6, 1.0)],
    );

    let person_ssn = with_filters(view_total.clone(), json!([person_is("ssn", "SSN-A1")]));
    assert_trends(&run(&main, &project.ch_project_id, person_ssn).await, &[]);
    let person_ssn_missing = with_filters(view_total.clone(), json!([person_is_not_set("ssn")]));
    assert_trends(
        &run(&main, &project.ch_project_id, person_ssn_missing).await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );

    // Masked snapshot selection: the newest raw profile wins even when every
    // key is hidden, while a raw empty newest profile still falls back.
    let profile_total = base(json!({
        "kind": "trends",
        "series": [event_series("profile", total())],
        "display": "line"
    }));
    assert_trends(
        &run(&main, &project.ch_project_id, profile_total.clone()).await,
        &[(2, 2.0), (4, 2.0)],
    );
    let profile_plan = base(json!({
        "kind": "trends",
        "series": [event_series("profile", total())],
        "breakdown": {"by": "person", "key": "plan"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, profile_plan).await;
    assert_dimension(&result, &dimension_is("free"), &[(2, 1.0), (4, 1.0)]);
    assert_dimension(&result, &BreakdownDimension::Missing, &[(2, 1.0), (4, 1.0)]);
    for (filter, expected_pairs) in [
        (person_is("plan", "pro"), Vec::<(u32, f64)>::new()),
        (person_is_not_set("plan"), vec![(2u32, 1.0), (4, 1.0)]),
        (person_is("plan", "free"), vec![(2u32, 1.0), (4, 1.0)]),
    ] {
        assert_trends(
            &run(
                &main,
                &project.ch_project_id,
                with_filters(profile_total.clone(), json!([filter])),
            )
            .await,
            &expected_pairs,
        );
    }
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                profile_total.clone(),
                json!([event_is("derived:person_plan", "pro")]),
            ),
        )
        .await,
        &[],
    );

    // The same hidden namespaces are masked through breakdowns.
    let hidden_event_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "email"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, hidden_event_breakdown).await;
    assert_dimension(
        &result,
        &BreakdownDimension::Missing,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    let hidden_person_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "person", "key": "ssn"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, hidden_person_breakdown).await;
    assert_dimension(
        &result,
        &BreakdownDimension::Missing,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );

    // Hidden physical alias: `$pathname` has a stored prop_pathname column on
    // turmeric.events, but the restricted compiler may not name it.
    let pathname = with_filters(
        view_total.clone(),
        json!([event_is("$pathname", "/hidden-1")]),
    );
    let pathname_compiled = {
        let insight: Insight = serde_json::from_value(pathname.clone()).expect("insight");
        compile_resolved(&main, &insight, context(&project.ch_project_id))
            .await
            .expect("pathname compile")
    };
    assert!(
        !pathname_compiled.sql().contains("prop_pathname"),
        "a restricted compilation must not name the physical alias: {}",
        pathname_compiled.sql()
    );
    assert!(
        pathname_compiled
            .sql()
            .contains("JSONExtractString(properties, {p"),
        "the restricted compilation reads sanitized properties: {}",
        pathname_compiled.sql()
    );
    assert_trends(&run(&main, &project.ch_project_id, pathname).await, &[]);
    let pathname_missing = with_filters(view_total.clone(), json!([event_is_not_set("$pathname")]));
    assert_trends(
        &run(&main, &project.ch_project_id, pathname_missing).await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    // The physical column is real: the unrestricted project reader sees it.
    assert_trends(
        &run(
            &project_reader,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([event_is("$pathname", "/hidden-1")]),
            ),
        )
        .await,
        &[(1, 1.0)],
    );

    // Visible materialized keys work through JSON on the surface.
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(view_total.clone(), json!([event_is("$host", "a.example")])),
        )
        .await,
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    let host_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "$host"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, host_breakdown).await;
    assert_dimension(
        &result,
        &dimension_is("a.example"),
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_dimension(&result, &dimension_is("b.example"), &[(1, 1.0)]);
    assert_dimension(&result, &dimension_is("c.example"), &[(6, 1.0)]);

    // Missing, null, empty, wrong-type, presence and negative comparisons.
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(view_total.clone(), json!([event_is("note", "")])),
        )
        .await,
        &[(1, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "tier", "gte", json!([number(2.0)]))]),
            ),
        )
        .await,
        &[(1, 1.0), (5, 1.0), (6, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "country", "is_not", json!([string("US")]))]),
            ),
        )
        .await,
        &[(1, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "country", "is_set", json!([]))]),
            ),
        )
        .await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "country", "is_not_set", json!([]))]),
            ),
        )
        .await,
        &[(6, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "coupon", "is_set", json!([]))]),
            ),
        )
        .await,
        &[(1, 1.0), (2, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "coupon", "is_not_set", json!([]))]),
            ),
        )
        .await,
        &[(1, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([filter("event", "coupon", "is_not", json!([string("SAVE")]))]),
            ),
        )
        .await,
        &[(1, 1.0)],
    );

    // Derived rule, lookup and physical-alias reads.
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([event_is("derived:country_name", "us")]),
            ),
        )
        .await,
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([event_is("derived:tier_name", "Gold")]),
            ),
        )
        .await,
        &[(1, 1.0), (2, 1.0), (4, 1.0)],
    );
    let rule_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "derived:country_name"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, rule_breakdown).await;
    assert_dimension(
        &result,
        &dimension_is("us"),
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_dimension(&result, &dimension_is("de"), &[(1, 1.0)]);
    assert_dimension(&result, &BreakdownDimension::Missing, &[(6, 1.0)]);
    let lookup_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "derived:tier_name"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, lookup_breakdown).await;
    assert_dimension(
        &result,
        &dimension_is("Gold"),
        &[(1, 1.0), (2, 1.0), (4, 1.0)],
    );
    assert_dimension(
        &result,
        &dimension_is("Silver"),
        &[(1, 1.0), (5, 1.0), (6, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("view", json!({"type": "sum", "key": "derived:tier_score"}))],
                "display": "line"
            })),
        )
        .await,
        &[(1, 30.0), (2, 10.0), (4, 10.0), (5, 20.0), (6, 20.0)],
    );
    // A person-sourced rule reads the surface's sanitized person snapshot: the
    // excluded latest `free` snapshot must not turn alice non-`pro`.
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                view_total.clone(),
                json!([event_is("derived:person_plan", "pro")]),
            ),
        )
        .await,
        &[(1, 2.0), (4, 1.0)],
    );
    // A derived alias reads the same sanitized document: it cannot recover
    // the hidden `$pathname` raw input.
    let leak_breakdown = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "derived:path_leak"},
        "display": "line"
    }));
    let result = run(&main, &project.ch_project_id, leak_breakdown.clone()).await;
    assert_dimension(
        &result,
        &BreakdownDimension::Missing,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    // The same derived reference reads the stored column for the project
    // reader, so the sanitized result above is not vacuous.
    let result = run(&project_reader, &project.ch_project_id, leak_breakdown).await;
    assert_dimension(&result, &dimension_is("/hidden-1"), &[(1, 1.0)]);

    // Top-N fold: US is the head; DE and the null dimension are `other`.
    let mut top = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "country"},
        "display": "line"
    }));
    top["limit"] = json!({"n": 1, "other": "other"});
    let result = run(&main, &project.ch_project_id, top).await;
    assert_dimension(
        &result,
        &dimension_is("US"),
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_dimension(&result, &BreakdownDimension::Other, &[(1, 1.0), (6, 1.0)]);

    // Formula and cumulative read the same guarded series.
    let mut formula = base(json!({
        "kind": "trends",
        "series": [
            event_series("view", total()),
            event_series("buy", total())
        ],
        "formula": "A + B",
        "display": "line"
    }));
    formula["interval"] = json!("day");
    assert_trends(
        &run(&main, &project.ch_project_id, formula).await,
        &[(1, 2.0), (2, 3.0), (3, 2.0), (4, 1.0), (5, 2.0), (6, 1.0)],
    );
    let mut cumulative = view_total.clone();
    cumulative["insight"]["cumulative"] = json!(true);
    assert_trends(
        &run(&main, &project.ch_project_id, cumulative).await,
        &[(1, 2.0), (2, 3.0), (4, 4.0), (5, 5.0), (6, 6.0)],
    );
    // Comparison compiles the same masked series over the previous window. The
    // hidden `$pathname` breakdown is the missing dimension in both windows,
    // and gina's pre-window view aligns onto the current day-4 bucket.
    let mut compared = base(json!({
        "kind": "trends",
        "series": [event_series("view", total())],
        "breakdown": {"by": "event", "key": "$pathname"},
        "display": "line"
    }));
    compared["insight"]["compare_previous"] = json!(true);
    let result = run(&main, &project.ch_project_id, compared).await;
    let series = one_series(&result);
    assert_eq!(
        series.breakdown,
        Some(BreakdownDimension::Missing),
        "{result:?}"
    );
    assert_eq!(
        series_values(series),
        expected(&[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)]),
        "{}",
        serde_json::to_string(&result).expect("result json")
    );
    let previous = series.previous.as_ref().expect("comparison window");
    assert_eq!(
        previous
            .iter()
            .map(|bucket| (
                bucket.start_ms,
                bucket
                    .value
                    .as_ref()
                    .and_then(serde_json::Number::as_f64)
                    .expect("numeric previous bucket"),
            ))
            .collect::<Vec<_>>(),
        expected(&[(4, 1.0)]),
        "{}",
        serde_json::to_string(&result).expect("result json")
    );

    // Buy paths and typed math on the same population.
    let buy_total = base(json!({
        "kind": "trends",
        "series": [event_series("buy", total())],
        "display": "line"
    }));
    assert_trends(
        &run(&main, &project.ch_project_id, buy_total.clone()).await,
        &[(2, 2.0), (3, 2.0), (5, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("buy", json!({"type": "sum", "key": "amount"}))],
                "display": "line"
            })),
        )
        .await,
        &[(2, 27.0), (3, 38.0), (5, 4.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            with_filters(
                buy_total.clone(),
                json!([filter("event", "tier", "gte", json!([number(2.0)]))]),
            ),
        )
        .await,
        &[(2, 1.0), (5, 1.0)],
    );

    // Virtual event and action definitions, including matchers on a visible
    // materialized key and on the hidden `$pathname`.
    for source in ["virtual_event", "action"] {
        assert_trends(
            &run(
                &main,
                &project.ch_project_id,
                base(json!({
                    "kind": "trends",
                    "series": [json!({
                        "source": source, "name": "checkout", "math": total()
                    })],
                    "display": "line"
                })),
            )
            .await,
            &[(2, 1.0), (3, 1.0), (5, 1.0)],
        );
    }
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [json!({
                    "source": "virtual_event", "name": "host_a", "math": total()
                })],
                "display": "line"
            })),
        )
        .await,
        &[(1, 1.0), (2, 1.0), (4, 1.0), (5, 1.0)],
    );
    assert_trends(
        &run(
            &main,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [json!({
                    "source": "virtual_event", "name": "leak_path", "math": total()
                })],
                "display": "line"
            })),
        )
        .await,
        &[],
    );

    // ------------------------------------------------------------------
    // Every landed result kind on the same capability.
    // ------------------------------------------------------------------
    let funnel = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 1, "unit": "day"}
    }));
    let steps = match run(&main, &project.ch_project_id, funnel).await {
        QueryResult::Funnels(result) => result
            .steps
            .into_iter()
            .map(|step| (step.index, step.label, step.persons, step.drop_off))
            .collect::<Vec<_>>(),
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(
        steps,
        vec![(0, "view".to_owned(), 4, 0), (1, "buy".to_owned(), 3, 1)]
    );
    let virtual_funnel = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "virtual_event", "name": "host_a"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 2, "unit": "day"}
    }));
    let steps = match run(&main, &project.ch_project_id, virtual_funnel).await {
        QueryResult::Funnels(result) => result
            .steps
            .into_iter()
            .map(|step| (step.persons, step.drop_off))
            .collect::<Vec<_>>(),
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(steps, vec![(3, 0), (3, 0)]);

    // Hold and dimension read the same surface JSON. `env` is a visible key
    // every matched row of an attempt agrees on, and the person breakdown
    // reads the sanitized snapshot. The hidden materialized hold below proves
    // the mask and the absence of `prop_*`.
    let holding = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 2, "unit": "day"},
        "hold_constant": {"source": "event", "key": "env"},
        "breakdown": {"by": "person", "key": "plan"}
    }));
    let holding_sql = compiled_sql(&main, &project.ch_project_id, holding.clone()).await;
    assert!(
        !holding_sql.contains("prop_"),
        "a restricted held value must not name a stored column: {holding_sql}"
    );
    assert!(
        holding_sql.contains("JSONExtractRaw(properties, {p"),
        "the held value reads sanitized properties: {holding_sql}"
    );
    let steps = match run(&main, &project.ch_project_id, holding).await {
        QueryResult::Funnels(result) => result.steps,
        other => panic!("expected funnels, got {other:?}"),
    };
    let persons = |dimension: &BreakdownDimension, index: usize| -> u64 {
        steps
            .iter()
            .find(|step| step.index == index && step.breakdown.as_ref() == Some(dimension))
            .unwrap_or_else(|| panic!("no step {index} for {dimension:?}: {steps:?}"))
            .persons
    };
    let pro = BreakdownDimension::Value {
        value: json!("pro"),
    };
    let free = BreakdownDimension::Value {
        value: json!("free"),
    };
    assert_eq!((persons(&pro, 0), persons(&pro, 1)), (1, 1), "{steps:?}");
    assert_eq!((persons(&free, 0), persons(&free, 1)), (3, 2), "{steps:?}");

    // A held hidden materialized key is the masked NULL on every step. The
    // documented hold contract fails a funnel whose entry value is NULL, so
    // the masked result is empty — never alice's stored `/hidden-1`.
    let hidden_hold = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 2, "unit": "day"},
        "hold_constant": {"source": "event", "key": "$pathname"}
    }));
    let hidden_hold_sql = compiled_sql(&main, &project.ch_project_id, hidden_hold.clone()).await;
    assert!(
        !hidden_hold_sql.contains("prop_pathname"),
        "a hidden held key must not read the stored column: {hidden_hold_sql}"
    );
    assert!(
        hidden_hold_sql.contains("JSONExtractRaw(properties, {p"),
        "the hidden held key reads sanitized properties: {hidden_hold_sql}"
    );
    let held_persons = match run(&main, &project.ch_project_id, hidden_hold).await {
        QueryResult::Funnels(result) => result
            .steps
            .into_iter()
            .map(|step| step.persons)
            .collect::<Vec<_>>(),
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(
        held_persons,
        vec![0, 0],
        "a held masked NULL cannot hold a funnel"
    );

    // An event breakdown on the hidden key is the missing dimension, never the
    // stored value.
    let hidden_dimension = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "ordered",
        "conversion_window": {"count": 2, "unit": "day"},
        "breakdown": {"by": "event", "key": "$pathname"}
    }));
    let steps = match run(&main, &project.ch_project_id, hidden_dimension).await {
        QueryResult::Funnels(result) => result.steps,
        other => panic!("expected funnels, got {other:?}"),
    };
    assert!(
        steps
            .iter()
            .all(|step| step.breakdown == Some(BreakdownDimension::Missing)),
        "{steps:?}"
    );
    assert_eq!(
        steps
            .iter()
            .map(|step| (step.index, step.persons))
            .collect::<Vec<_>>(),
        vec![(0, 4), (1, 3)],
        "{steps:?}"
    );

    // Strict order runs item 186's per-row chain matcher on the same surface.
    // The chain reads only the scan's own columns, so the restricted leaf
    // keeps its sanitized JSON access and names no stored `prop_*` alias.
    let strict = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "strict",
        "conversion_window": {"count": 1, "unit": "day"}
    }));
    let strict_sql = compiled_sql(&main, &project.ch_project_id, strict.clone()).await;
    assert!(
        !strict_sql.contains("prop_"),
        "a restricted strict funnel must not name a stored column: {strict_sql}"
    );
    assert!(
        strict_sql.contains("lagInFrame"),
        "the strict chain matcher compiled: {strict_sql}"
    );
    let steps = match run(&main, &project.ch_project_id, strict).await {
        QueryResult::Funnels(result) => result
            .steps
            .into_iter()
            .map(|step| (step.index, step.label, step.persons, step.drop_off))
            .collect::<Vec<_>>(),
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(
        steps,
        vec![(0, "view".to_owned(), 4, 0), (1, "buy".to_owned(), 3, 1)]
    );

    // The detailed strict path carries the payload columns through the same
    // chain: conversion timing is computed over the surface, not the table.
    let strict_timed = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "event", "name": "view"},
            {"source": "event", "name": "buy"}
        ],
        "order": "strict",
        "conversion_window": {"count": 1, "unit": "day"},
        "time_to_convert": true
    }));
    let timed_sql = compiled_sql(&main, &project.ch_project_id, strict_timed.clone()).await;
    assert!(
        !timed_sql.contains("prop_"),
        "a restricted timed strict funnel must not name a stored column: {timed_sql}"
    );
    let timed = match run(&main, &project.ch_project_id, strict_timed).await {
        QueryResult::Funnels(result) => result.steps,
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(
        timed
            .iter()
            .map(|step| (step.index, step.persons))
            .collect::<Vec<_>>(),
        vec![(0, 4), (1, 3)],
        "{timed:?}"
    );
    assert_eq!(
        timed
            .iter()
            .map(|step| {
                (
                    step.index,
                    step.average_time_seconds.seconds(),
                    step.median_time_seconds.seconds(),
                )
            })
            .collect::<Vec<_>>(),
        // The three winning strict attempts convert 83100 s, 82800 s and
        // 1800 s after their matched entry; the entry step is zero.
        vec![
            (0, Some(0.0), Some(0.0)),
            (1, Some(55_900.0), Some(82_800.0))
        ],
        "{timed:?}"
    );

    // A step matcher on a hidden key never matches through the strict chain
    // either: the mask holds and the result is empty, never `/hidden-1`.
    let strict_leak = base(json!({
        "kind": "funnels",
        "steps": [
            {"source": "virtual_event", "name": "leak_path"},
            {"source": "event", "name": "buy"}
        ],
        "order": "strict",
        "conversion_window": {"count": 1, "unit": "day"}
    }));
    let leak_steps = match run(&main, &project.ch_project_id, strict_leak).await {
        QueryResult::Funnels(result) => result
            .steps
            .into_iter()
            .map(|step| step.persons)
            .collect::<Vec<_>>(),
        other => panic!("expected funnels, got {other:?}"),
    };
    assert_eq!(
        leak_steps,
        vec![0, 0],
        "a hidden step matcher cannot match a strict funnel"
    );

    let retention = base(json!({
        "kind": "retention",
        "start": {"source": "event", "name": "view"},
        "returning": {"source": "event", "name": "buy"},
        "unit": "day",
        "brackets": [1],
        "aggregation": {"by": "person"}
    }));
    let cohorts = match run(&main, &project.ch_project_id, retention).await {
        QueryResult::Retention(result) => result
            .cohorts
            .into_iter()
            .map(|cohort| {
                (
                    cohort.start_ms,
                    cohort.size,
                    cohort
                        .values
                        .into_iter()
                        .map(|value| (value.bracket, value.persons))
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>(),
        other => panic!("expected retention, got {other:?}"),
    };
    assert_eq!(
        cohorts,
        vec![
            (day(1), 1, vec![(0, 1), (1, 1)]),
            (day(2), 1, vec![(0, 1), (1, 1)]),
            (day(4), 1, vec![(0, 1), (1, 0)]),
            (day(5), 1, vec![(0, 1), (1, 0)]),
            (day(6), 1, vec![(0, 1), (1, 0)]),
        ]
    );

    let stickiness = base(json!({
        "kind": "stickiness",
        "event": {"source": "event", "name": "view"},
        "aggregation": {"by": "person"}
    }));
    let (intervals, buckets) = match run(&main, &project.ch_project_id, stickiness).await {
        QueryResult::Stickiness(result) => (
            result.intervals,
            result
                .buckets
                .into_iter()
                .map(|bucket| (bucket.periods, bucket.persons))
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected stickiness, got {other:?}"),
    };
    assert_eq!(intervals, 7);
    assert_eq!(buckets, vec![(1, 3), (2, 1)]);

    let lifecycle = base(json!({
        "kind": "lifecycle",
        "event": {"source": "event", "name": "buy"},
        "aggregation": {"by": "person"}
    }));
    let intervals = match run(&main, &project.ch_project_id, lifecycle).await {
        QueryResult::Lifecycle(result) => result
            .intervals
            .into_iter()
            .map(|interval| {
                (
                    interval.start_ms,
                    interval.new,
                    interval.returning,
                    interval.resurrecting,
                    interval.dormant,
                )
            })
            .collect::<Vec<_>>(),
        other => panic!("expected lifecycle, got {other:?}"),
    };
    assert_eq!(
        intervals,
        vec![
            (day(1), 0, 0, 0, 0),
            (day(2), 2, 0, 0, 0),
            (day(3), 2, 0, 0, -2),
            (day(4), 0, 0, 0, -2),
            (day(5), 0, 0, 1, 0),
            (day(6), 0, 0, 0, -1),
            (day(7), 0, 0, 0, 0),
        ]
    );

    // Paths is compiled on restricted capabilities too and must read only from
    // the secured surface view, never raw `turmeric.events`.
    let paths = base(json!({
        "kind": "paths",
        "direction": "forward",
        "start": {"source": "event", "name": "view"},
        "max_steps": 5
    }));
    let paths_sql = compiled_sql(&main, &project.ch_project_id, paths.clone()).await;
    assert!(
        paths_sql.contains(main.sources().events.as_str()),
        "paths SQL must query the restricted surface view: {paths_sql}"
    );
    let paths_result = run(&main, &project.ch_project_id, paths).await;
    assert!(
        matches!(paths_result, QueryResult::Paths(_)),
        "expected Paths result, got {paths_result:?}"
    );

    // ------------------------------------------------------------------
    // A person data-view predicate restricts the underlying population before
    // any insight filter. Membership is the latest nonempty profile per
    // resolved identity (the documented 60-120 s dictionary semantics), so the
    // only identity whose latest profile is `pro` is frank, whose single row
    // is excluded by every other surface's event data view. Alice's later
    // out-of-view `free` snapshot is a different assertion, on the main
    // surface.
    // ------------------------------------------------------------------
    assert_trends(
        &run(
            &people_capability,
            &project.ch_project_id,
            view_total.clone(),
        )
        .await,
        &[(3, 1.0)],
    );
    assert_trends(
        &run(
            &people_capability,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("buy", total())],
                "display": "line"
            })),
        )
        .await,
        &[],
    );
    // Neither helen's hidden-only newest profile nor iris's raw empty newest
    // profile resurrects an older visible `plan` into the mandatory membership.
    assert_trends(
        &run(
            &people_capability,
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("profile", total())],
                "display": "line"
            })),
        )
        .await,
        &[],
    );
    assert_trends(
        &run(
            &people_capability,
            &project.ch_project_id,
            with_filters(view_total.clone(), json!([event_is("country", "US")])),
        )
        .await,
        &[(3, 1.0)],
    );
    assert_trends(
        &run(
            &people_capability,
            &project.ch_project_id,
            with_filters(view_total.clone(), json!([event_is("country", "DE")])),
        )
        .await,
        &[],
    );

    // ------------------------------------------------------------------
    // Sampling: exact factor 1 and a real actor sample below 1.
    // ------------------------------------------------------------------
    let mut exact = view_total.clone();
    exact["sampling"] = json!({"factor": 1});
    let exact_result = run(&main, &project.ch_project_id, exact).await;
    assert_trends(
        &exact_result,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    assert!(trends(&exact_result).sampling.is_none());

    let view_actors = ["alice", "bob", "anon-c1", "anon-d1"];
    let mut sampled = None;
    for factor in [0.5_f64, 0.6, 0.4, 0.7, 0.3, 0.8, 0.2, 0.9] {
        let kept_slots = ((factor * 1_000_000.0).round() as u64).clamp(1, 999_999);
        let mut kept = Vec::new();
        for actor in view_actors {
            let slot: Slot = admin
                .query("SELECT cityHash64(?, ?) % 1000000 AS slot")
                .bind(&project.ch_project_id)
                .bind(actor)
                .fetch_one()
                .await
                .expect("actor slot");
            if u64::from(slot.slot) < kept_slots {
                kept.push(actor);
            }
        }
        if !kept.is_empty() && kept.len() < view_actors.len() {
            sampled = Some((factor, kept_slots, kept));
            break;
        }
    }
    let (factor, kept_slots, kept) = sampled.expect("a factor keeps a proper subset of actors");
    let mut per_day = std::collections::BTreeMap::<u32, f64>::new();
    for (actor, days) in [
        ("alice", vec![1u32, 1, 4]),
        ("bob", vec![2]),
        ("anon-c1", vec![6]),
        ("anon-d1", vec![5]),
    ] {
        if kept.contains(&actor) {
            for day in days {
                *per_day.entry(day).or_default() += 1.0;
            }
        }
    }
    let scale = 1_000_000.0 / kept_slots as f64;
    let expected_sampled = per_day
        .iter()
        .map(|(day, count)| (self::day(*day), count * scale))
        .collect::<Vec<_>>();
    let mut sampled_insight = view_total.clone();
    sampled_insight["sampling"] = json!({"factor": factor});
    let sampled_result = run(&main, &project.ch_project_id, sampled_insight).await;
    assert_eq!(
        series_values(one_series(&sampled_result)),
        expected_sampled,
        "kept {kept:?} at {kept_slots}"
    );
    let estimate = trends(&sampled_result)
        .sampling
        .as_ref()
        .expect("a sampled result carries its estimate");
    assert_eq!(estimate.requested_factor, factor);
    assert_eq!(estimate.kept_slots, kept_slots);
    assert_eq!(estimate.method, "actor");
    assert_eq!(estimate.effective_factor, kept_slots as f64 / 1_000_000.0);

    // ------------------------------------------------------------------
    // One compiled product is bound to the capability it was compiled
    // against; a project reader or another surface is refused before SQL.
    // ------------------------------------------------------------------
    let insight: Insight = serde_json::from_value(view_total.clone()).expect("insight");
    let restricted_compiled = compile_resolved(&main, &insight, context(&project.ch_project_id))
        .await
        .expect("compile");
    let error = restricted_compiled
        .execute(&project_reader)
        .await
        .expect_err("a project reader cannot execute restricted SQL");
    assert!(
        error.to_string().contains("different read capability"),
        "{error}"
    );
    let error = restricted_compiled
        .execute(structural("no_identity"))
        .await
        .expect_err("another surface cannot execute restricted SQL");
    assert!(
        error.to_string().contains("different read capability"),
        "{error}"
    );
    let project_compiled =
        compile_resolved(&project_reader, &insight, context(&project.ch_project_id))
            .await
            .expect("project compile");
    let error = project_compiled
        .execute(&main)
        .await
        .expect_err("a restricted reader cannot execute project SQL");
    assert!(
        error.to_string().contains("different read capability"),
        "{error}"
    );

    // ------------------------------------------------------------------
    // Hidden structural inputs: a typed refusal for the denied analysis and a
    // working permitted count on the same surface. No unmasking occurs.
    // ------------------------------------------------------------------
    let total_insight = view_total.clone();
    assert_trends(
        &run(
            structural("no_identity"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    restricted_input(
        failure(
            structural("no_identity"),
            &project.ch_project_id,
            view_unique_persons.clone(),
        )
        .await,
        "events.distinct_id",
    );
    restricted_input(
        failure(
            structural("no_identity"),
            &project.ch_project_id,
            with_filters(total_insight.clone(), json!([person_is("plan", "pro")])),
        )
        .await,
        "events.distinct_id",
    );
    let mut sampled = total_insight.clone();
    sampled["sampling"] = json!({"factor": 0.5});
    restricted_input(
        failure(structural("no_identity"), &project.ch_project_id, sampled).await,
        "events.distinct_id",
    );
    let mut exact = total_insight.clone();
    exact["sampling"] = json!({"factor": 1});
    assert_trends(
        &run(structural("no_identity"), &project.ch_project_id, exact).await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );

    // Ordering, deduplication and earliest-completion selection need the row
    // id: every funnel order is a typed refusal, never a funnel coerced onto
    // masked NULLs.
    for order in ["ordered", "unordered", "strict"] {
        restricted_input(
            failure(
                structural("no_uuid"),
                &project.ch_project_id,
                base(json!({
                    "kind": "funnels",
                    "steps": [
                        {"source": "event", "name": "view"},
                        {"source": "event", "name": "buy"}
                    ],
                    "order": order,
                    "conversion_window": {"count": 1, "unit": "day"}
                })),
            )
            .await,
            "events.uuid",
        );
    }
    restricted_input(
        failure(
            structural("no_uuid"),
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("view", unique_persons())],
                "breakdown": {"by": "person", "key": "plan"},
                "display": "line"
            })),
        )
        .await,
        "events.uuid",
    );
    // Every identity-bearing kind is refused on the surface that hides the
    // distinct id, and each still runs as a plain count on its own surface.
    for document in [
        base(json!({
            "kind": "retention",
            "start": {"source": "event", "name": "view"},
            "returning": {"source": "event", "name": "buy"},
            "unit": "day",
            "brackets": [1],
            "aggregation": {"by": "person"}
        })),
        base(json!({
            "kind": "stickiness",
            "event": {"source": "event", "name": "view"},
            "aggregation": {"by": "person"}
        })),
        base(json!({
            "kind": "lifecycle",
            "event": {"source": "event", "name": "buy"},
            "aggregation": {"by": "person"}
        })),
    ] {
        restricted_input(
            failure(structural("no_identity"), &project.ch_project_id, document).await,
            "events.distinct_id",
        );
    }
    assert_trends(
        &run(
            structural("no_uuid"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    restricted_input(
        failure(
            structural("no_session"),
            &project.ch_project_id,
            view_unique_sessions.clone(),
        )
        .await,
        "events.session_id",
    );
    assert_trends(
        &run(
            structural("no_session"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    restricted_input(
        failure(
            structural("no_event"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        "events.event",
    );
    restricted_input(
        failure(
            structural("no_ts"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        "events.ts",
    );
    // A hidden JSON column is a required input for a property analysis but not
    // for a plain count on the same surface.
    assert_trends(
        &run(
            structural("no_properties"),
            &project.ch_project_id,
            total_insight.clone(),
        )
        .await,
        &[(1, 2.0), (2, 1.0), (4, 1.0), (5, 1.0), (6, 1.0)],
    );
    restricted_input(
        failure(
            structural("no_properties"),
            &project.ch_project_id,
            with_filters(
                total_insight.clone(),
                json!([filter("event", "amount", "gt", json!([number(0.0)]))]),
            ),
        )
        .await,
        "events.properties",
    );
    restricted_input(
        failure(
            structural("no_properties"),
            &project.ch_project_id,
            with_filters(total_insight.clone(), json!([person_is("plan", "pro")])),
        )
        .await,
        "events.person_properties",
    );
    restricted_input(
        failure(
            structural("no_properties"),
            &project.ch_project_id,
            base(json!({
                "kind": "trends",
                "series": [event_series("view", total())],
                "breakdown": {"by": "event", "key": "derived:country_name"},
                "display": "line"
            })),
        )
        .await,
        "events.properties",
    );

    // ------------------------------------------------------------------
    // Project B and unsafe raw sources stay inaccessible.
    // ------------------------------------------------------------------
    let error = failure(&main, &b_project.ch_project_id, view_total.clone()).await;
    assert!(
        matches!(
            error,
            ResolveError::Insight(InsightError::CompileContext { .. })
        ),
        "an A capability cannot compile project B: {error:?}"
    );
    ensure_project(&admin, &b_project)
        .await
        .expect("project B reader");
    cleanup.reader(&b_project);
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{}`",
            b_project.ch_project_id
        ))
        .execute()
        .await
        .expect("reload B identity");
    expect_denied(
        main.client(),
        "SELECT * FROM turmeric.events",
        "raw events row",
    )
    .await;
    expect_denied(
        main.client(),
        "SELECT properties FROM turmeric.events",
        "raw event JSON",
    )
    .await;
    expect_denied(
        main.client(),
        "SELECT count() FROM turmeric.sessions",
        "sessions",
    )
    .await;
    expect_denied(
        main.client(),
        &format!(
            "SELECT dictGet('turmeric.person_identity_{}', 'person_id', tuple('anon-b-ob'))",
            b_project.ch_project_id
        ),
        "another project's identity dictionary",
    )
    .await;
    // The private key registry, the stored physical copies, and the person
    // membership objects stay outside both restricted surfaces' grants.
    expect_denied(
        main.client(),
        "SELECT dictGet('turmeric.hidden_keys', 'hidden', ('x', 'event', 'email'))",
        "hidden key registry",
    )
    .await;
    expect_denied(
        main.client(),
        "SELECT prop_host FROM turmeric.events",
        "stored property column",
    )
    .await;
    expect_denied(
        people_capability.client(),
        &format!("SELECT * FROM {}.person_pass", people_descriptor.user),
        "person membership enumeration",
    )
    .await;
    expect_denied(
        people_capability.client(),
        &format!(
            "SELECT * FROM {}.person_pass_secret",
            people_descriptor.user
        ),
        "person membership secret",
    )
    .await;

    // ------------------------------------------------------------------
    // Real API submit + real runner compiled path with the stored fixture
    // assignment. The breakdown proves the run used the restricted surface:
    // the project reader would put alice under `free` from the excluded latest
    // snapshot and count the excluded view rows.
    // ------------------------------------------------------------------
    let member_token = control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Member(member.id),
                scopes: Scope::ALL.to_vec(),
                project: Some(project.id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("member token")
        .plaintext;
    let app: Router = router(AppState {
        control: control.clone(),
        sdk: None,
        clickhouse: admin.clone(),
        readers: Some(readers.clone()),
        metrics: Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    });
    let submitted = person_plan.clone();
    let request = Request::builder()
        .method("POST")
        .uri(format!("/api/v1/projects/{}/queries", project.id))
        .header(header::AUTHORIZATION, format!("Bearer {member_token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(submitted.to_string()))
        .expect("request");
    let response = app.clone().oneshot(request).await.expect("submit");
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&body).expect("job json");
    let job_id = body["id"]
        .as_str()
        .expect("job id")
        .parse::<Uuid>()
        .expect("uuid");
    assert_eq!(body["state"], "queued");

    let lease = control
        .claim_query_job("restricted-insights", LEASE_TTL)
        .await
        .expect("claim")
        .expect("a lease");
    assert_eq!(lease.job_id, job_id);
    assert_eq!(lease.principal, format!("member:{}", member.id));
    let runner = Runner::new(
        control.clone(),
        admin.clone(),
        readers,
        Metrics::in_memory(),
        "restricted-insights",
        LEASE_TTL,
    );
    let job = runner::execute_lease(&runner, lease)
        .await
        .expect("runner executes the restricted job");
    assert_eq!(job.state, turmeric_control::QueryJobState::Succeeded);
    let stored = job.result.expect("persisted result");
    let direct = run(&main, &project.ch_project_id, person_plan.clone()).await;
    assert_eq!(stored, serde_json::to_value(&direct).expect("result json"));
    assert_dimension(&direct, &dimension_is("pro"), &[(1, 2.0), (4, 1.0)]);
    assert_dimension(
        &direct,
        &dimension_is("free"),
        &[(2, 1.0), (5, 1.0), (6, 1.0)],
    );
    let mut expected_breakdowns = BTreeMap::new();
    expected_breakdowns.insert("pro".to_owned(), vec![(day(1), 2.0), (day(4), 1.0)]);
    expected_breakdowns.insert(
        "free".to_owned(),
        vec![(day(2), 1.0), (day(5), 1.0), (day(6), 1.0)],
    );
    assert_eq!(json_breakdowns(&stored), expected_breakdowns);

    // A stored job reads back through the authenticated route with the same
    // result.
    let request = Request::builder()
        .method("GET")
        .uri(format!("/api/v1/projects/{}/queries/{job_id}", project.id))
        .header(header::AUTHORIZATION, format!("Bearer {member_token}"))
        .body(Body::empty())
        .expect("request");
    let response = app.oneshot(request).await.expect("read job");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&body).expect("job json");
    assert_eq!(body["state"], "succeeded");
    assert_eq!(body["result"], stored);
}

#[derive(clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}
