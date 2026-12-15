//! Retroactive definitions end to end (spec §8.3, §11): events are stored
//! before any definition exists, definitions are PUT through the authenticated
//! API, the mirror worker's poll reconciles them into ClickHouse, and the
//! project's provisioned reader compiles and executes Trends queries. Every
//! expectation is exact, computed by hand from the seeded rows. Two projects
//! reuse every definition name with different meaning.
mod support;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use chrono::Utc;
use clickhouse::Client;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{AppState, router};
use turmeric_control::{Actor, Control, NewApiToken, NewProject, ProjectSettings, Role, Scope};
use turmeric_query::{
    BreakdownDimension, CompileContext, Insight, InsightError, QueryResult, ResolveError,
    TrendsResult, compile_resolved,
};
use turmeric_store::definitions::Mirror;
use uuid::Uuid;

/// Closes the SQL string literal and widens the predicate if it reached SQL text.
const HOSTILE_VALUE: &str = "v'}) OR 1=1 -- \\";
/// Drops the events table if it reached SQL text as an event name.
const HOSTILE_EVENT: &str = "click'); DROP TABLE turmeric.events; --";
/// Drops the events table if it reached SQL text as a definition name.
const HOSTILE_NAME: &str = "x'; DROP TABLE turmeric.events; --";
/// `HOSTILE_NAME` percent-encoded for the definition URL path.
const HOSTILE_NAME_PATH: &str = "x%27%3B%20DROP%20TABLE%20turmeric.events%3B%20--";

struct Tenant {
    id: Uuid,
    ch: String,
    token: String,
}

struct Harness {
    control: Control,
    admin: Client,
    app: Router,
    mirror: Mirror,
}

impl Harness {
    /// One mirror worker poll: reconciles every project's Postgres state.
    async fn reconcile(&mut self) {
        self.mirror.poll(&self.control, &self.admin).await.unwrap();
    }
}

async fn tenant(control: &Control, org: Uuid, slug: &str, suffix: &str) -> Tenant {
    let ch = format!("defs-{slug}-{suffix}");
    let project = control
        .create_project(
            NewProject {
                org_id: org,
                slug: slug.into(),
                name: slug.into(),
                ch_project_id: ch.clone(),
                origins: vec!["https://example.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .project;
    let token = control
        .create_api_token(
            NewApiToken {
                org,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(project.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    Tenant {
        id: project.id,
        ch,
        token,
    }
}

fn path(tenant: &Tenant, kind: &str, name: &str) -> String {
    format!("/api/v1/projects/{}/definitions/{kind}/{name}", tenant.id)
}

/// Sends one request; returns the status, content type and JSON body.
async fn send(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, String, Value) {
    send_with(app, method, path, token, None, body).await
}

/// [`send`] with `If-Match: *`, for an update or delete of a live definition.
async fn send_if_match(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, String, Value) {
    send_with(app, method, path, token, Some("*"), body).await
}

async fn send_with(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    if_match: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, String, Value) {
    let body = body.map_or_else(String::new, |body| body.to_string());
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(if_match) = if_match {
        request = request.header(header::IF_MATCH, if_match);
    }
    let request = request.body(Body::from(body)).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map_or_else(String::new, |value| value.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, content_type, body)
}

/// PUTs a definition that is absent (never created, or deleted) and checks the
/// version it stores. Creation answers `201` and carries no `If-Match`: a
/// precondition on an absent definition never holds.
async fn store(
    h: &Harness,
    tenant: &Tenant,
    kind: &str,
    name: &str,
    definition: Value,
    rows: Value,
    version: i64,
) {
    let uri = path(tenant, kind, name);
    let body = json!({"definition": definition, "rows": rows});
    let (status, _, stored) = send(&h.app, "PUT", &uri, &tenant.token, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{kind}/{name}: {stored}");
    assert_eq!(stored["version"], version, "{kind}/{name}");
}

/// PUTs a new document for a live definition and checks the version it stores.
/// Replacing it needs `If-Match`; `*` names the current version.
async fn update(
    h: &Harness,
    tenant: &Tenant,
    kind: &str,
    name: &str,
    definition: Value,
    rows: Value,
    version: i64,
) {
    let uri = path(tenant, kind, name);
    let body = json!({"definition": definition, "rows": rows});
    let (status, _, stored) = send_if_match(&h.app, "PUT", &uri, &tenant.token, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{kind}/{name}: {stored}");
    assert_eq!(stored["version"], version, "{kind}/{name}");
}

/// DELETEs a definition through the API; the tombstone is stored at once.
async fn remove(h: &Harness, tenant: &Tenant, kind: &str, name: &str) {
    let uri = path(tenant, kind, name);
    let (status, _, _) = send_if_match(&h.app, "DELETE", &uri, &tenant.token, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{kind}/{name}");
}

fn matcher(event: &str, filters: Value) -> Value {
    json!({"event": event, "filters": filters})
}

fn op(key: &str, operator: &str, value: Value) -> Value {
    json!({"source": "event", "key": key, "operator": operator, "values": [value]})
}

fn is(key: &str, value: Value) -> Value {
    op(key, "is", value)
}

fn text(value: &str) -> Value {
    json!({"type": "string", "value": value})
}

fn number(value: f64) -> Value {
    json!({"type": "number", "value": value})
}

fn property(key: &str, value_type: &str) -> Value {
    json!({"op": "property", "property": {"source": "event", "key": key}, "value_type": value_type})
}

fn literal(value: Value) -> Value {
    json!({"op": "literal", "value": value})
}

fn rule(expression: Value) -> Value {
    json!({"expression": expression})
}

fn lookup(key: &str, value_type: &str) -> Value {
    json!({"source": {"source": "event", "key": key}, "value_type": value_type})
}

fn total() -> Value {
    json!({"type": "total"})
}

fn sum(key: &str) -> Value {
    json!({"type": "sum", "key": key})
}

fn series_of(source: &str, name: &str, math: Value) -> Value {
    json!([{"source": source, "name": name, "math": math}])
}

fn by_event(key: &str) -> Value {
    json!({"by": "event", "key": key})
}

fn insight(series: Value, filters: Value, breakdown: Option<Value>) -> Insight {
    let mut trends = json!({"kind": "trends", "series": series, "display": "line"});
    if let Some(breakdown) = breakdown {
        trends["breakdown"] = breakdown;
    }
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "filters": filters,
        "insight": trends
    }))
    .unwrap()
}

/// A total over one series with no filters or breakdown.
fn count_of(source: &str, name: &str) -> Insight {
    insight(series_of(source, name, total()), json!([]), None)
}

/// Compiles through the mirrors with `reader`, then executes on it.
async fn trends(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: &Insight,
) -> Result<TrendsResult, ResolveError> {
    let context = CompileContext {
        project_id: project,
        timezone: "Europe/Berlin",
        now: Utc::now(),
        test_account_filters: &[],
    };
    let compiled = compile_resolved(reader, insight, context).await?;
    let QueryResult::Trends(result) = compiled.execute(reader).await? else {
        panic!("expected a trends result");
    };
    Ok(result)
}

/// The typed definition error a query fails with.
async fn failure(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: Insight,
) -> InsightError {
    match trends(reader, project, &insight).await {
        Err(ResolveError::Insight(error)) => error,
        other => panic!("expected a typed definition error, got {other:?}"),
    }
}

/// Each series' total over every bucket, keyed by its breakdown dimension.
fn totals(result: &TrendsResult) -> Vec<(String, f64)> {
    let mut rows: Vec<(String, f64)> = result
        .series
        .iter()
        .map(|series| {
            let key = match &series.breakdown {
                None => "-".to_owned(),
                Some(BreakdownDimension::Missing) => "(missing)".to_owned(),
                Some(BreakdownDimension::Other) => "other".to_owned(),
                Some(BreakdownDimension::Value { value }) => value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned),
            };
            let total: f64 = series
                .buckets
                .iter()
                .map(|bucket| {
                    bucket
                        .value
                        .as_ref()
                        .and_then(serde_json::Number::as_f64)
                        .expect("numeric bucket")
                })
                .sum();
            (key, total)
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn expected(pairs: &[(&str, f64)]) -> Vec<(String, f64)> {
    let mut rows: Vec<(String, f64)> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), *value))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

async fn check(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    insight: Insight,
    pairs: &[(&str, f64)],
) {
    let result = trends(reader, project, &insight)
        .await
        .unwrap_or_else(|error| panic!("trends query failed: {error:?}"));
    assert_eq!(totals(&result), expected(pairs), "{insight:?}");
}

/// Events for project A. Stored before any definition exists.
fn project_a_events() -> Vec<(&'static str, &'static str, u32, Value)> {
    vec![
        (
            "visit",
            "u1",
            1,
            json!({"email": "Alice@Example.com", "country_code": "US", "plan": "pro", "score": 3}),
        ),
        (
            "visit",
            "u2",
            2,
            json!({"email": "bob@example.com", "country_code": "DE", "plan": "free", "score": 5}),
        ),
        // A string score is a type mismatch: the number rule yields null.
        (
            "visit",
            "u3",
            3,
            json!({"email": "ALICE@example.com", "country_code": "US", "plan": "free", "score": "7"}),
        ),
        (
            "visit",
            "u4",
            4,
            json!({"country_code": "FR", "plan": "pro", "score": 2.5}),
        ),
        (
            "visit",
            "u5",
            5,
            json!({"email": "carol@example.com", "country_code": "XX", "plan": "pro", "score": 4}),
        ),
        (
            "click",
            "u1",
            6,
            json!({"path": "/buy/1", "email": "Alice@Example.com"}),
        ),
        ("click", "u2", 7, json!({"path": "/home"})),
        ("click", "u3", 8, json!({"path": "/buy/2"})),
    ]
}

/// Events for project B, which reuses every definition name of project A.
fn project_b_events() -> Vec<(&'static str, &'static str, u32, Value)> {
    vec![
        (
            "visit",
            "b1",
            1,
            json!({"email": "b@example.test", "country_code": "US", "plan": "pro"}),
        ),
        (
            "visit",
            "b2",
            2,
            json!({"country_code": "US", "plan": "free"}),
        ),
        (
            "visit",
            "b3",
            3,
            json!({"country_code": "DE", "plan": "free", "score": 1}),
        ),
        ("click", "b1", 4, json!({"path": "/buy/1"})),
    ]
}

async fn seed(admin: &Client, project: &str, events: &[(&str, &str, u32, Value)]) {
    for (event, person, second, properties) in events {
        admin
            .query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), ?, ?, ?, toDateTime64('2026-03-29 12:00:00', 3, 'UTC') + ?, ?, '{}', toDateTime('2099-01-01 00:00:00')")
            .bind(project)
            .bind(*event)
            .bind(*person)
            .bind(format!("s-{person}"))
            .bind(*second)
            .bind(properties.to_string())
            .execute()
            .await
            .unwrap();
    }
}

async fn stored_events(admin: &Client, project: &str) -> u64 {
    admin
        .query("SELECT count() FROM turmeric.events WHERE project_id = ?")
        .bind(project)
        .fetch_one::<u64>()
        .await
        .unwrap()
}

async fn define_a(h: &Harness, a: &Tenant) {
    let pro_or_us = json!({"matchers": [
        matcher("visit", json!([is("plan", text("pro"))])),
        matcher("visit", json!([is("country_code", text("US"))])),
    ]});
    store(h, a, "virtual-events", "pro_or_us", pro_or_us, json!({}), 1).await;
    let buy_click = json!({"matchers": [
        matcher("click", json!([op("path", "contains", text("/buy"))])),
    ]});
    store(h, a, "virtual-events", "buy_click", buy_click, json!({}), 1).await;
    let hostile = json!({"matchers": [matcher(HOSTILE_EVENT, json!([]))]});
    store(
        h,
        a,
        "virtual-events",
        "hostile_matcher",
        hostile,
        json!({}),
        1,
    )
    .await;
    let named = json!({"matchers": [matcher("visit", json!([]))]});
    store(
        h,
        a,
        "virtual-events",
        HOSTILE_NAME_PATH,
        named,
        json!({}),
        1,
    )
    .await;
    let email_lower = rule(json!({"op": "lower", "value": property("email", "string")}));
    store(
        h,
        a,
        "property-rules",
        "email_lower",
        email_lower,
        json!({}),
        1,
    )
    .await;
    let score_plus = rule(json!({
        "op": "add",
        "left": property("score", "number"),
        "right": literal(number(10.0)),
    }));
    store(
        h,
        a,
        "property-rules",
        "score_plus",
        score_plus,
        json!({}),
        1,
    )
    .await;
    let rows = json!({
        "US": text("United States"),
        "DE": text("Germany"),
        "FR": text("France"),
        "XX": text(HOSTILE_VALUE),
    });
    let country = lookup("country_code", "string");
    store(h, a, "lookup-tables", "country_name", country, rows, 1).await;
    let rows = json!({"US": number(10.0), "DE": number(2.5)});
    let seats = lookup("country_code", "number");
    store(h, a, "lookup-tables", "seats", seats, rows, 1).await;
}

async fn define_b(h: &Harness, b: &Tenant) {
    let buy_click = json!({"matchers": [matcher("visit", json!([]))]});
    store(h, b, "virtual-events", "buy_click", buy_click, json!({}), 1).await;
    let email_lower = rule(literal(text("x")));
    store(
        h,
        b,
        "property-rules",
        "email_lower",
        email_lower,
        json!({}),
        1,
    )
    .await;
    let rows = json!({"US": text("B-US")});
    let country = lookup("country_code", "string");
    store(h, b, "lookup-tables", "country_name", country, rows, 1).await;
    // The same name as project A's lookup table, with the other kind.
    let seats = rule(literal(number(99.0)));
    store(h, b, "property-rules", "seats", seats, json!({}), 1).await;
}

/// Exact results for project A's definitions over its seeded events.
async fn assert_project_a(reader: &turmeric_chaccess::ReadCapability, project: &str) {
    check(
        reader,
        project,
        count_of("action", "buy_click"),
        &[("-", 2.0)],
    )
    .await;
    let alias = count_of("virtual_event", "buy_click");
    check(reader, project, alias, &[("-", 2.0)]).await;
    let pro_or_us = count_of("virtual_event", "pro_or_us");
    check(reader, project, pro_or_us, &[("-", 4.0)]).await;
    // Rule filter on a raw visit.
    let filtered = insight(
        series_of("event", "visit", total()),
        json!([is("derived:email_lower", text("alice@example.com"))]),
        None,
    );
    check(reader, project, filtered, &[("-", 2.0)]).await;
    // Lookup filter on a virtual event.
    let by_country = insight(
        series_of("virtual_event", "pro_or_us", total()),
        json!([is("derived:country_name", text("United States"))]),
        None,
    );
    check(reader, project, by_country, &[("-", 2.0)]).await;
    // Rule breakdown over a virtual event: the missing email is its own bucket.
    let by_email = insight(
        series_of("virtual_event", "pro_or_us", total()),
        json!([]),
        Some(by_event("derived:email_lower")),
    );
    let rows = [
        ("(missing)", 1.0),
        ("alice@example.com", 2.0),
        ("carol@example.com", 1.0),
    ];
    check(reader, project, by_email, &rows).await;
    // Action semantics: an action is a virtual event, so derived filters and
    // breakdowns apply to it. The click without an email is missing.
    let action_alice = insight(
        series_of("action", "buy_click", total()),
        json!([is("derived:email_lower", text("alice@example.com"))]),
        None,
    );
    check(reader, project, action_alice, &[("-", 1.0)]).await;
    let action_by_email = insight(
        series_of("action", "buy_click", total()),
        json!([]),
        Some(by_event("derived:email_lower")),
    );
    let rows = [("(missing)", 1.0), ("alice@example.com", 1.0)];
    check(reader, project, action_by_email, &rows).await;
    // Lookup breakdown: the hostile mapped value is returned as data.
    let by_name = insight(
        series_of("event", "visit", total()),
        json!([]),
        Some(by_event("derived:country_name")),
    );
    let rows = [
        ("France", 1.0),
        ("Germany", 1.0),
        ("United States", 2.0),
        (HOSTILE_VALUE, 1.0),
    ];
    check(reader, project, by_name, &rows).await;
    // Typed numeric lookup: fractional and integral values sum exactly.
    let seats = insight(
        series_of("event", "visit", sum("derived:seats")),
        json!([]),
        None,
    );
    check(reader, project, seats, &[("-", 22.5)]).await;
    // Rule math under a raw breakdown; a string score contributes nothing.
    let score = insight(
        series_of("event", "visit", sum("derived:score_plus")),
        json!([]),
        Some(by_event("plan")),
    );
    check(reader, project, score, &[("free", 15.0), ("pro", 39.5)]).await;
    // Typed numeric lookup filter.
    let ten = insight(
        series_of("event", "visit", total()),
        json!([is("derived:seats", number(10.0))]),
        None,
    );
    check(reader, project, ten, &[("-", 2.0)]).await;
    // A hostile mapped value is bound: it matches exactly its own row.
    let hostile = insight(
        series_of("event", "visit", total()),
        json!([is("derived:country_name", text(HOSTILE_VALUE))]),
        None,
    );
    check(reader, project, hostile, &[("-", 1.0)]).await;
    // A hostile matcher name is bound: it matches no stored event.
    let matched = trends(
        reader,
        project,
        &count_of("virtual_event", "hostile_matcher"),
    )
    .await
    .unwrap();
    assert!(
        totals(&matched).iter().all(|(_, value)| *value == 0.0),
        "{matched:?}"
    );
    // A hostile definition name is bound as data: it resolves like any name.
    let named = count_of("virtual_event", HOSTILE_NAME);
    check(reader, project, named, &[("-", 5.0)]).await;
    // A name nobody defined is a typed error, never a raw event or null.
    let unknown = insight(
        series_of("event", "visit", total()),
        json!([is("derived:nope", text("x"))]),
        None,
    );
    let error = failure(reader, project, unknown).await;
    assert!(
        matches!(error, InsightError::UnknownDefinition { .. }),
        "{error:?}"
    );
}

/// Exact results for project B's same-named definitions.
async fn assert_project_b(reader: &turmeric_chaccess::ReadCapability, project: &str) {
    check(
        reader,
        project,
        count_of("action", "buy_click"),
        &[("-", 3.0)],
    )
    .await;
    let email = insight(
        series_of("event", "visit", total()),
        json!([is("derived:email_lower", text("x"))]),
        None,
    );
    check(reader, project, email, &[("-", 3.0)]).await;
    let by_name = insight(
        series_of("event", "visit", total()),
        json!([]),
        Some(by_event("derived:country_name")),
    );
    check(
        reader,
        project,
        by_name,
        &[("(missing)", 1.0), ("B-US", 2.0)],
    )
    .await;
    let seats = insight(
        series_of("event", "visit", sum("derived:seats")),
        json!([]),
        None,
    );
    check(reader, project, seats, &[("-", 297.0)]).await;
}

#[tokio::test]
async fn retroactive_definitions_through_api_mirror_and_reader() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let Some(control) = support::control().await else {
        return;
    };
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin, &control).await.unwrap();

    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("defs-{suffix}"), "Definitions", &Actor::Platform)
        .await
        .unwrap();
    let a = tenant(&control, org.id, "a", &suffix).await;
    let b = tenant(&control, org.id, "b", &suffix).await;
    let readers = support::readers(&[a.ch.as_str(), b.ch.as_str()])
        .await
        .expect("ClickHouse URL");
    let capability_a = readers.project_capability(&a.ch).unwrap();
    let capability_b = readers.project_capability(&b.ch).unwrap();
    let reader_a = capability_a.client().clone();
    let reader_b = capability_b.client().clone();
    let app = router(AppState {
        control: control.clone(),
        sdk: None,
        clickhouse: admin.clone(),
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    });
    let mut h = Harness {
        control,
        admin,
        app,
        mirror: Mirror::default(),
    };

    // Stored events come first: definitions must apply to them retroactively.
    seed(&h.admin, &a.ch, &project_a_events()).await;
    seed(&h.admin, &b.ch, &project_b_events()).await;
    assert_eq!(stored_events(&h.admin, &a.ch).await, 8);
    assert_eq!(stored_events(&h.admin, &b.ch).await, 4);
    check(
        &capability_a,
        &a.ch,
        count_of("event", "click"),
        &[("-", 3.0)],
    )
    .await;
    let error = failure(&capability_a, &a.ch, count_of("action", "buy_click")).await;
    assert!(
        matches!(error, InsightError::UnknownDefinition { .. }),
        "{error:?}"
    );

    // The API stores the definitions; the worker has not run, so the mirrors
    // still hold nothing for project A.
    define_a(&h, &a).await;
    let error = failure(&capability_a, &a.ch, count_of("action", "buy_click")).await;
    assert!(
        matches!(error, InsightError::UnknownDefinition { .. }),
        "{error:?}"
    );
    h.reconcile().await;
    assert_project_a(&capability_a, &a.ch).await;

    // B's same-named definitions never apply to A, and A-only names are unknown
    // to B.
    define_b(&h, &b).await;
    h.reconcile().await;
    assert_project_b(&capability_b, &b.ch).await;
    assert_project_a(&capability_a, &a.ch).await;
    let error = failure(&capability_b, &b.ch, count_of("virtual_event", "pro_or_us")).await;
    assert!(
        matches!(error, InsightError::UnknownDefinition { .. }),
        "{error:?}"
    );

    // Updates: a lookup table drops two keys and renames one value, and a
    // virtual event changes its matcher. Until the worker runs, queries serve
    // the previous versions.
    let rows = json!({"US": text("USA"), "DE": text("Germany")});
    let country = lookup("country_code", "string");
    update(&h, &a, "lookup-tables", "country_name", country, rows, 2).await;
    let changed = json!({"matchers": [
        matcher("click", json!([op("path", "contains", text("/buy/1"))])),
    ]});
    update(&h, &a, "virtual-events", "buy_click", changed, json!({}), 2).await;
    check(
        &capability_a,
        &a.ch,
        count_of("action", "buy_click"),
        &[("-", 2.0)],
    )
    .await;
    h.reconcile().await;
    check(
        &capability_a,
        &a.ch,
        count_of("action", "buy_click"),
        &[("-", 1.0)],
    )
    .await;
    let by_name = insight(
        series_of("event", "visit", total()),
        json!([]),
        Some(by_event("derived:country_name")),
    );
    let rows = [("(missing)", 2.0), ("Germany", 1.0), ("USA", 2.0)];
    check(&capability_a, &a.ch, by_name, &rows).await;
    check(
        &capability_a,
        &a.ch,
        count_of("virtual_event", "pro_or_us"),
        &[("-", 4.0)],
    )
    .await;

    // A rule and a lookup table with one name are ambiguous, not resolved by
    // precedence. Deleting the rule restores the lookup.
    let clash = rule(literal(text("clash")));
    store(
        &h,
        &a,
        "property-rules",
        "country_name",
        clash,
        json!({}),
        1,
    )
    .await;
    h.reconcile().await;
    let ambiguous = insight(
        series_of("event", "visit", total()),
        json!([]),
        Some(by_event("derived:country_name")),
    );
    let error = failure(&capability_a, &a.ch, ambiguous).await;
    assert!(
        matches!(error, InsightError::AmbiguousDefinition { .. }),
        "{error:?}"
    );
    remove(&h, &a, "property-rules", "country_name").await;
    h.reconcile().await;
    let restored = insight(
        series_of("event", "visit", total()),
        json!([]),
        Some(by_event("derived:country_name")),
    );
    let rows = [("(missing)", 2.0), ("Germany", 1.0), ("USA", 2.0)];
    check(&capability_a, &a.ch, restored, &rows).await;

    // Rejected documents answer problem+json and store nothing.
    let rejected = [
        ("virtual-events", json!({"matchers": []}), json!({})),
        (
            "lookup-tables",
            lookup("country_code", "number"),
            json!({"US": text("ten")}),
        ),
        (
            "property-rules",
            rule(property("derived:email", "string")),
            json!({}),
        ),
        (
            "virtual-events",
            json!({"matchers": [matcher("visit", json!([]))], "sql": "1 = 1"}),
            json!({}),
        ),
        (
            "property-rules",
            json!({"matchers": [matcher("visit", json!([]))]}),
            json!({}),
        ),
        (
            "property-rules",
            rule(json!({"op": "sql", "value": "1 = 1"})),
            json!({}),
        ),
    ];
    for (kind, definition, rows) in rejected {
        let body = json!({"definition": definition, "rows": rows});
        let uri = path(&a, kind, "broken");
        let (status, content_type, body) = send(&h.app, "PUT", &uri, &a.token, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{kind}: {body}");
        assert_eq!(content_type, "application/problem+json", "{kind}");
        assert_eq!(body["status"], 400);
    }
    let uri = path(&a, "virtual-events", "broken");
    let (status, _, _) = send(&h.app, "GET", &uri, &a.token, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let uri = path(&a, "virtual-events", "buy_click");
    let (status, _, body) = send(&h.app, "GET", &uri, &a.token, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["version"], 2);
    // Project B's token cannot address project A: the pin is concealed.
    let (status, _, _) = send(&h.app, "GET", &uri, &b.token, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Deletion: the tombstone is visible only after the worker's poll.
    remove(&h, &a, "virtual-events", "buy_click").await;
    check(
        &capability_a,
        &a.ch,
        count_of("action", "buy_click"),
        &[("-", 1.0)],
    )
    .await;
    h.reconcile().await;
    for kind in ["action", "virtual_event"] {
        let error = failure(&capability_a, &a.ch, count_of(kind, "buy_click")).await;
        assert!(
            matches!(error, InsightError::DeletedDefinition { .. }),
            "{kind}: {error:?}"
        );
    }
    // B's same-named definition is untouched by A's deletion.
    assert_project_b(&capability_b, &b.ch).await;
    check(
        &capability_a,
        &a.ch,
        count_of("virtual_event", "pro_or_us"),
        &[("-", 4.0)],
    )
    .await;
    // Recreating a deleted definition revives it at the next version.
    let revived = json!({"matchers": [
        matcher("click", json!([op("path", "contains", text("/buy"))])),
    ]});
    store(&h, &a, "virtual-events", "buy_click", revived, json!({}), 4).await;
    h.reconcile().await;
    check(
        &capability_a,
        &a.ch,
        count_of("action", "buy_click"),
        &[("-", 2.0)],
    )
    .await;

    // Deleted rules and lookup tables give typed errors on their references too.
    remove(&h, &a, "property-rules", "score_plus").await;
    remove(&h, &a, "lookup-tables", "seats").await;
    h.reconcile().await;
    let score = insight(
        series_of("event", "visit", sum("derived:score_plus")),
        json!([]),
        None,
    );
    let error = failure(&capability_a, &a.ch, score).await;
    assert!(
        matches!(error, InsightError::DeletedDefinition { .. }),
        "{error:?}"
    );
    let seats = insight(
        series_of("event", "visit", sum("derived:seats")),
        json!([]),
        None,
    );
    let error = failure(&capability_a, &a.ch, seats).await;
    assert!(
        matches!(error, InsightError::DeletedDefinition { .. }),
        "{error:?}"
    );

    // Mirror reads are structurally guarded: another project's reader sees
    // none of A's definition rows, and A's own reader sees its live virtual
    // events (pro_or_us, buy_click, hostile_matcher and the hostile name).
    let own: u64 = reader_a
        .query("SELECT count() FROM turmeric.virtual_events FINAL WHERE project_id = ?")
        .bind(&a.ch)
        .fetch_one()
        .await
        .unwrap();
    assert_eq!(own, 4);
    for table in [
        "virtual_events",
        "property_rules",
        "lookup_tables",
        "lookup_rows",
    ] {
        let foreign: u64 = reader_b
            .query(&format!(
                "SELECT count() FROM turmeric.{table} FINAL WHERE project_id = ?"
            ))
            .bind(&a.ch)
            .fetch_one()
            .await
            .unwrap();
        assert_eq!(foreign, 0, "{table}");
    }
    // Hostile names and values never touched the stored events.
    assert_eq!(stored_events(&h.admin, &a.ch).await, 8);
    assert_eq!(stored_events(&h.admin, &b.ch).await, 4);
}
