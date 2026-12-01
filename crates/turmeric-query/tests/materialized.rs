//! Materialized event-property substitution against a real ClickHouse.
//!
//! A private server is migrated twice: once through version 11, where the
//! rows are inserted, and then through version 12, which adds the columns.
//! The same rows are inserted again afterwards through the writer column list.
//! Each insight is executed by the provisioned reader once on the allowlisted
//! key and once on `twin_<leaf>`, an arbitrary JSON key holding the same
//! value. The two results must be identical. Person snapshots and a derived
//! property that reuse an allowlisted name must not read the event column.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use turmeric_query::{
    CompileContext, DefinitionDocument, Definitions, Insight, ProjectReadCapability, QueryResult,
    TrendsResult, compile_with,
};
use uuid::Uuid;

#[path = "support.rs"]
mod support;

const SINCE: &str = "2026-03-28T00:00:00Z";
const UNTIL: &str = "2026-03-31T00:00:00Z";

struct PrivateClickHouse {
    child: Child,
    directory: PathBuf,
    http_port: u16,
}

impl PrivateClickHouse {
    fn start() -> Option<Self> {
        let directory =
            std::env::temp_dir().join(format!("turmeric-mat-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(directory.join("data")).expect("private data directory");
        let log = fs::File::create(directory.join("clickhouse.log")).expect("log");
        let (tcp_port, http_port, interserver_port, mysql_port, postgresql_port) = free_ports();
        let child = match Command::new("clickhouse")
            .arg("server")
            .arg("--")
            .arg(format!("--path={}", directory.join("data").display()))
            .arg(format!("--tcp_port={tcp_port}"))
            .arg(format!("--http_port={http_port}"))
            .arg(format!("--interserver_http_port={interserver_port}"))
            .arg(format!("--mysql_port={mysql_port}"))
            .arg(format!("--postgresql_port={postgresql_port}"))
            .arg("--listen_host=127.0.0.1")
            .current_dir(&directory)
            .stdout(Stdio::from(log.try_clone().expect("clones the log")))
            .stderr(Stdio::from(log))
            .spawn()
        {
            Ok(child) => child,
            Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
                panic!("clickhouse must be on PATH when TURMERIC_REQUIRE_SERVICES=1")
            }
            Err(_) => {
                eprintln!("skipping: clickhouse is not on PATH");
                let _ = fs::remove_dir_all(&directory);
                return None;
            }
        };
        let mut server = Self {
            child,
            directory,
            http_port,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if ready(http_port) {
                return Some(server);
            }
            if let Some(status) = server.child.try_wait().expect("checks clickhouse") {
                panic!(
                    "private clickhouse exited with {status}; log: {}",
                    fs::read_to_string(server.directory.join("clickhouse.log")).unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!(
            "private clickhouse did not become ready; log: {}",
            fs::read_to_string(server.directory.join("clickhouse.log")).unwrap_or_default()
        );
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.http_port)
    }
}

impl Drop for PrivateClickHouse {
    fn drop(&mut self) {
        if let Ok(status) = fs::read_to_string(self.directory.join("data/status"))
            && let Some(pid) = status.lines().find_map(|line| line.strip_prefix("PID: "))
        {
            let _ = Command::new("kill").arg(pid).status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn free_ports() -> (u16, u16, u16, u16, u16) {
    let mut ports = Vec::new();
    while ports.len() < 5 {
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("ephemeral port")
            .local_addr()
            .expect("address")
            .port();
        if !ports.contains(&port) {
            ports.push(port);
        }
    }
    (ports[0], ports[1], ports[2], ports[3], ports[4])
}

fn ready(port: u16) -> bool {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
    let _ = stream.write_all(b"GET /ping HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    let mut response = String::new();
    stream.read_to_string(&mut response).is_ok() && response.contains("200 OK")
}

/// Applies the shipped schema, then returns the private server to the
/// pre-column schema. The test inserts rows there and migrates again, which
/// is the upgrade that fills the columns. Both mutations are lightweight and
/// waited on, so the following insert cannot race them.
async fn migrate_before_columns(client: &clickhouse::Client, control: &turmeric_control::Control) {
    turmeric_store::migrate(client, control).await.unwrap();
    client
        .query(
            "ALTER TABLE turmeric.events \
             DROP COLUMN IF EXISTS prop_current_url, \
             DROP COLUMN IF EXISTS prop_pathname, \
             DROP COLUMN IF EXISTS prop_host, \
             DROP COLUMN IF EXISTS prop_event_type \
             SETTINGS mutations_sync = 2",
        )
        .execute()
        .await
        .unwrap();
    client
        .query(
            "ALTER TABLE turmeric.schema_migrations DELETE WHERE version = 12 \
             SETTINGS mutations_sync = 2",
        )
        .execute()
        .await
        .unwrap();
}

fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "UTC",
        now: Utc::now(),
        test_account_filters: &[],
    }
}

fn trends(math: Value, filters: Value, breakdown: Value, factor: Option<f64>) -> Insight {
    let mut document = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "filters": filters,
        "insight": {"kind": "trends", "series": [
            {"source": "event", "name": "visit", "math": math},
            {"source": "virtual_event", "name": "priced", "math": {"type": "total"}}
        ], "display": "line"}
    });
    if !breakdown.is_null() {
        document["insight"]["breakdown"] = breakdown;
    }
    if let Some(factor) = factor {
        document["sampling"] = json!({"factor": factor});
    }
    serde_json::from_value(document).unwrap()
}

fn definitions() -> Definitions {
    Definitions::default()
        .with(
            "priced",
            serde_json::from_value(json!({"matchers": [{"event": "visit", "filters": [
                {
                    "source": "event",
                    "key": "$pathname",
                    "operator": "is",
                    "values": [{"type": "string", "value": "/pricing"}]
                }
            ]}]}))
            .unwrap(),
        )
        .unwrap()
        .with(
            "$pathname",
            serde_json::from_value::<DefinitionDocument>(json!({"expression": {
                "op": "property",
                "property": {"source": "event", "key": "plan"},
                "value_type": "string"
            }}))
            .unwrap(),
        )
        .unwrap()
        .with(
            "country",
            serde_json::from_value::<DefinitionDocument>(json!({
                "source": {"source": "event", "key": "$host"},
                "value_type": "string"
            }))
            .unwrap(),
        )
        .unwrap()
        .with(
            "path_copy",
            serde_json::from_value::<DefinitionDocument>(json!({"expression": {
                "op": "property",
                "property": {"source": "event", "key": "$pathname"},
                "value_type": "string"
            }}))
            .unwrap(),
        )
        .unwrap()
}

/// One stored event. `properties` is the JSON object. The twin keys are added
/// by the caller so the substituted and arbitrary reads see equal values.
#[derive(Clone)]
struct Row {
    project: String,
    person: String,
    event: String,
    properties: Value,
    person_properties: Value,
}

fn paired(project: &str, person: &str, properties: Value, person_properties: Value) -> Row {
    let mut properties = properties;
    let object = properties.as_object_mut().unwrap();
    for key in ["$current_url", "$pathname", "$host", "$event_type"] {
        if let Some(value) = object.get(key).cloned() {
            object.insert(format!("twin_{}", key.trim_start_matches('$')), value);
        }
    }
    Row {
        project: project.to_owned(),
        person: person.to_owned(),
        event: "visit".to_owned(),
        properties,
        person_properties,
    }
}

fn with_event(mut row: Row, event: &str) -> Row {
    row.event = event.to_owned();
    row
}

async fn insert_rows(client: &clickhouse::Client, rows: &[Row]) {
    #[derive(clickhouse::Row, Serialize)]
    struct Seed {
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
        person_properties: String,
        groups: BTreeMap<String, String>,
        release: String,
        trace_id: String,
        span_id: String,
        batch_id: String,
        #[serde(with = "clickhouse::serde::chrono::datetime")]
        expire_at: DateTime<Utc>,
    }
    let mut insert = client
        .insert_unescaped::<Seed>("turmeric.events")
        .await
        .unwrap()
        .with_setting("async_insert", "0");
    let ts: DateTime<Utc> = "2026-03-29T12:00:00Z".parse().unwrap();
    for row in rows {
        insert
            .write(&Seed {
                project_id: row.project.clone(),
                uuid: Uuid::new_v4(),
                event: row.event.clone(),
                distinct_id: row.person.clone(),
                session_id: format!("s-{}", row.person),
                ts,
                client_ts: ts,
                sent_at: ts,
                received_at: ts,
                properties: row.properties.to_string(),
                person_properties: row.person_properties.to_string(),
                groups: BTreeMap::new(),
                release: String::new(),
                trace_id: String::new(),
                span_id: String::new(),
                batch_id: "materialized".into(),
                expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
            })
            .await
            .unwrap();
    }
    insert.end().await.unwrap();
}

/// The post-migration row goes through the production column list, which
/// omits `person_properties` and the stored property copies.
async fn insert_writer(client: &clickhouse::Client, row: &Row) {
    let ts: DateTime<Utc> = "2026-03-29T12:00:00Z".parse().unwrap();
    let properties = row.properties.as_object().expect("properties").clone();
    let batch = turmeric_protocol::ingested::IngestedBatch {
        batch_id: format!("writer-{}", row.person),
        project_id: row.project.clone(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: format!("s-{}", row.person),
        token_user: None,
        events: vec![turmeric_protocol::ingested::IngestedEvent {
            uuid: Uuid::new_v4(),
            event: row.event.clone(),
            distinct_id: row.person.clone(),
            session_id: format!("s-{}", row.person),
            client_ts: ts,
            ts,
            properties,
            groups: BTreeMap::new(),
            release: String::new(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    };
    turmeric_store::insert_batch(client, &batch, &format!("writer-{}", row.person), 365)
        .await
        .unwrap();
}

/// A pre-migration row whose stored JSON keeps a non-canonical escape
/// spelling, which only a direct insert can produce.
async fn insert_escaped(
    client: &clickhouse::Client,
    project: &str,
    person: &str,
    properties: &str,
) {
    client
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, \
              person_properties, expire_at) \
             VALUES (?, generateUUIDv4(), 'escaped', ?, ?, \
                     toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), ?, '{}', \
                     toDateTime('2099-01-01 00:00:00'))",
        )
        .bind(project)
        .bind(person)
        .bind(format!("s-{person}"))
        .bind(properties)
        .execute()
        .await
        .unwrap();
}

async fn run(
    reader: &ProjectReadCapability,
    project: &str,
    insight: &Insight,
    definitions: &Definitions,
) -> TrendsResult {
    let compiled = compile_with(insight, context(project), definitions).unwrap();
    match compiled.execute(reader).await.unwrap() {
        QueryResult::Trends(result) => result,
        other => panic!("expected trends, got {other:?}"),
    }
}

fn assert_same(label: &str, substituted: &TrendsResult, raw: &TrendsResult) {
    assert_eq!(
        serde_json::to_value(substituted).unwrap(),
        serde_json::to_value(raw).unwrap(),
        "{label}"
    );
}

fn swap(insight: &Insight, from: &str, to: &str) -> Insight {
    let value = serde_json::to_value(insight).unwrap();
    let from = format!("\"{from}\"");
    let to = format!("\"{to}\"");
    let text = value.to_string().replace(&from, &to);
    serde_json::from_str(&text).unwrap()
}
fn swap_definitions(definitions: &Definitions) -> Definitions {
    let _ = definitions;
    let mut swapped = Definitions::default();
    for (name, document) in [
        (
            "priced",
            json!({"matchers": [{"event": "visit", "filters": [
                {
                    "source": "event",
                    "key": "twin_pathname",
                    "operator": "is",
                    "values": [{"type": "string", "value": "/pricing"}]
                }
            ]}]}),
        ),
        (
            "$pathname",
            json!({"expression": {
                "op": "property",
                "property": {"source": "event", "key": "plan"},
                "value_type": "string"
            }}),
        ),
        (
            "country",
            json!({"source": {"source": "event", "key": "twin_host"}, "value_type": "string"}),
        ),
        (
            "path_copy",
            json!({"expression": {
                "op": "property",
                "property": {"source": "event", "key": "twin_pathname"},
                "value_type": "string"
            }}),
        ),
    ] {
        swapped = swapped
            .with(
                name,
                serde_json::from_value::<DefinitionDocument>(document).unwrap(),
            )
            .unwrap();
    }
    swapped
}

fn event_is(key: &str, value: Value) -> Value {
    json!([{
        "source": "event",
        "key": key,
        "operator": "is",
        "values": [tagged(value)]
    }])
}

/// `FilterValue` is `{type, value}`. A bare JSON datum is the stored property,
/// not a filter.
fn tagged(value: Value) -> Value {
    let type_name = match &value {
        Value::String(_) => "string",
        Value::Number(_) => "number",
        Value::Bool(_) => "bool",
        Value::Null => panic!("a filter value cannot be null"),
        _ => panic!("unsupported filter value {value}"),
    };
    json!({"type": type_name, "value": value})
}

fn props(entries: &[(&str, Value)]) -> Value {
    Value::Object(
        entries
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

fn case(
    label: &str,
    math: Value,
    filters: Value,
    breakdown: Value,
    factor: Option<f64>,
) -> (&str, Insight) {
    (label, trends(math, filters, breakdown, factor))
}

#[tokio::test]
async fn materialized_columns_match_raw_json_across_upgrade() {
    let Some(control) = support::migration_control().await else {
        return;
    };
    let Some(server) = PrivateClickHouse::start() else {
        return;
    };
    let url = server.url();
    let admin = turmeric_store::client(&url, "default", "");
    migrate_before_columns(&admin, &control).await;

    let a = format!("mat-{}", Uuid::new_v4().simple());
    let b = format!("mat-{}", Uuid::new_v4().simple());
    let hostile = "key'; DROP TABLE turmeric.events; --";
    let before = [
        paired(
            &a,
            "ada",
            props(&[
                ("$current_url", json!("https://app.test/pricing?x=1")),
                ("$pathname", json!("/pricing")),
                ("$host", json!("app.test")),
                ("$event_type", json!("click")),
                ("plan", json!("free")),
                ("n", json!(2)),
                ("flag", json!(true)),
                ("when", json!("2026-03-29T00:00:00Z")),
                (hostile, json!("kept")),
            ]),
            props(&[("$pathname", json!("/from-person")), ("plan", json!("old"))]),
        ),
        paired(
            &a,
            "bea",
            props(&[
                ("$current_url", json!("")),
                ("$pathname", Value::Null),
                ("$host", json!(4)),
                ("$event_type", json!(false)),
                ("plan", json!("paid")),
                ("n", json!("8")),
                ("flag", json!(false)),
            ]),
            props(&[("$pathname", json!("/pricing"))]),
        ),
        paired(
            &a,
            "cy",
            props(&[
                ("plan", json!("free")),
                ("n", Value::Null),
                ("empty", json!("")),
            ]),
            json!({}),
        ),
        paired(
            &a,
            "dee",
            props(&[
                ("$pathname", json!("/pricing")),
                ("$host", json!("app.test")),
                ("$event_type", json!("")),
                ("plan", json!("")),
                ("n", json!(0)),
            ]),
            props(&[("$host", json!("person.test"))]),
        ),
        paired(
            &b,
            "foe",
            props(&[
                ("$pathname", json!("/pricing")),
                ("$host", json!("foreign.test")),
                ("$event_type", json!("click")),
                ("plan", json!("free")),
                ("n", json!(99)),
            ]),
            props(&[("$pathname", json!("/pricing"))]),
        ),
        with_event(
            paired(&a, "ivy", props(&[("$pathname", json!("/a/"))]), json!({})),
            "tie",
        ),
        with_event(
            paired(&a, "joe", props(&[("$pathname", json!("/aA"))]), json!({})),
            "tie",
        ),
    ];
    insert_rows(&admin, &before).await;
    insert_escaped(
        &admin,
        &a,
        "esc-z",
        "{\"$pathname\":\"\\u007a\",\"twin_pathname\":\"\\u007a\"}",
    )
    .await;
    insert_escaped(
        &admin,
        &a,
        "esc-a",
        "{\"$pathname\":\"a\",\"twin_pathname\":\"a\"}",
    )
    .await;
    let before_count: u64 = admin
        .query("SELECT count() FROM turmeric.events")
        .fetch_one()
        .await
        .unwrap();
    assert_eq!(before_count, 9, "pre-upgrade insert did not land on {url}");

    // The upgrade fills the columns from properties. The shared database is
    // untouched: this server exists only for the test.
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let after = [paired(
        &a,
        "ed",
        props(&[
            ("$current_url", json!("https://app.test/home")),
            ("$pathname", json!("/home")),
            ("$host", json!("app.test")),
            ("$event_type", json!("page")),
            ("plan", json!("free")),
            ("n", json!(5)),
        ]),
        props(&[("$pathname", json!("/home"))]),
    )];
    insert_writer(&admin, &after[0]).await;
    let all: u64 = admin
        .query("SELECT count() FROM turmeric.events")
        .fetch_one()
        .await
        .unwrap();
    let seeded: u64 = admin
        .query("SELECT count() FROM turmeric.events WHERE project_id = ?")
        .bind(&a)
        .fetch_one()
        .await
        .unwrap();
    assert_eq!((all, seeded), (10, 9), "seed missing on {url}; project {a}");

    let project = turmeric_control::Project {
        id: Uuid::new_v4(),
        org_id: Uuid::new_v4(),
        slug: a.clone(),
        name: a.clone(),
        ch_project_id: a.clone(),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    };
    let credentials = turmeric_chaccess::ensure_project(&admin, &project)
        .await
        .unwrap();
    let reader = ProjectReadCapability::new(
        turmeric_store::client(&url, &credentials.user, &credentials.password),
        a.clone(),
    );
    let foreign_reader = ProjectReadCapability::new(
        turmeric_store::client(&url, &credentials.user, &credentials.password),
        b.clone(),
    );

    let total = json!({"type": "total"});
    let none = Value::Null;
    let cases = [
        case(
            "filter",
            total.clone(),
            event_is("$pathname", json!("/pricing")),
            none.clone(),
            None,
        ),
        case(
            "missing",
            total.clone(),
            json!([{"source": "event", "key": "$pathname", "operator": "is_not_set"}]),
            none.clone(),
            None,
        ),
        case(
            "empty",
            total.clone(),
            event_is("$current_url", json!("")),
            none.clone(),
            None,
        ),
        case(
            "type",
            total.clone(),
            event_is("$host", json!(4)),
            none.clone(),
            None,
        ),
        case(
            "negative",
            total.clone(),
            json!([{
                "source": "event",
                "key": "$event_type",
                "operator": "is_not",
                "values": [{"type": "string", "value": "click"}]
            }]),
            none.clone(),
            None,
        ),
        case(
            "unique",
            json!({"type": "unique_property", "key": "$host"}),
            json!([]),
            none.clone(),
            None,
        ),
        case(
            "breakdown",
            total.clone(),
            json!([]),
            json!({"by": "event", "key": "$event_type"}),
            None,
        ),
        case(
            "top",
            total.clone(),
            json!([]),
            json!({"by": "event", "key": "$pathname"}),
            None,
        ),
        case("virtual", total.clone(), json!([]), none.clone(), None),
        case(
            "sampled",
            total.clone(),
            json!([{
                "source": "event",
                "key": "$pathname",
                "operator": "contains",
                "values": [{"type": "string", "value": "pricing"}]
            }]),
            none,
            Some(0.999999),
        ),
        case(
            "hostile",
            total,
            event_is(hostile, json!("kept")),
            Value::Null,
            None,
        ),
    ];
    for (label, insight) in cases {
        let definitions = definitions();
        let (raw, raw_definitions) = if label == "hostile" {
            (insight.clone(), definitions.clone())
        } else {
            let raw = swap(&insight, "$current_url", "twin_current_url");
            let raw = swap(&raw, "$pathname", "twin_pathname");
            let raw = swap(&raw, "$host", "twin_host");
            (
                swap(&raw, "$event_type", "twin_event_type"),
                swap_definitions(&definitions),
            )
        };

        if label == "top" {
            let mut limited = insight.clone();
            limited.limit = Some(turmeric_query::TopLimit {
                n: 1,
                other: turmeric_query::OtherBucket::Other,
            });
            let mut raw_limited = raw.clone();
            raw_limited.limit = Some(turmeric_query::TopLimit {
                n: 1,
                other: turmeric_query::OtherBucket::Other,
            });
            assert_same(
                label,
                &run(&reader, &a, &limited, &definitions).await,
                &run(&reader, &a, &raw_limited, &raw_definitions).await,
            );
        } else if label == "sampled" {
            let substituted = run(&reader, &a, &insight, &definitions).await;
            let raw_result = run(&reader, &a, &raw, &raw_definitions).await;
            assert_eq!(
                serde_json::to_value(&substituted).unwrap(),
                serde_json::to_value(&raw_result).unwrap(),
                "{}\n{}",
                compile_with(&insight, context(&a), &definitions)
                    .unwrap()
                    .sql(),
                compile_with(&raw, context(&a), &raw_definitions)
                    .unwrap()
                    .sql()
            );
            assert!(
                derived_total(&substituted) > 0.0,
                "sampled draw kept no row"
            );
        } else {
            assert_same(
                label,
                &run(&reader, &a, &insight, &definitions).await,
                &run(&reader, &a, &raw, &raw_definitions).await,
            );
        }
    }

    // A person filter and a derived property that reuse an allowlisted name
    // read their own JSON, not the event column. The person value and the
    // derived value disagree with the event value on these rows.
    let person = trends(
        json!({"type": "total"}),
        json!([
            {
                "source": "person",
                "key": "$pathname",
                "operator": "is",
                "values": [{"type": "string", "value": "/pricing"}]
            }
        ]),
        Value::Null,
        None,
    );
    let shared = definitions();
    let person_result = run(&reader, &a, &person, &shared).await;
    let event = trends(
        json!({"type": "total"}),
        json!([
            {
                "source": "event",
                "key": "$pathname",
                "operator": "is",
                "values": [{"type": "string", "value": "/pricing"}]
            }
        ]),
        Value::Null,
        None,
    );
    let event_result = run(&reader, &a, &event, &shared).await;
    // bea is the only person whose snapshot is `/pricing`, and that event's
    // own pathname is null. ada and dee have the event pathname and a
    // different snapshot, so the two reads must not agree.
    assert_eq!(
        series_total(&person_result, "visit"),
        1.0,
        "person snapshot {}",
        serde_json::to_string(&person_result).unwrap()
    );
    assert_eq!(series_total(&person_result, "priced"), 0.0, "person priced");
    assert_eq!(
        series_total(&event_result, "visit"),
        2.0,
        "event pathname {}",
        serde_json::to_string(&event_result).unwrap()
    );
    assert_eq!(
        series_total(&event_result, "priced"),
        2.0,
        "virtual matcher {}",
        serde_json::to_string(&event_result).unwrap()
    );
    let derived = trends(
        json!({"type": "total"}),
        json!([
            {
                "source": "event",
                "key": "derived:$pathname",
                "operator": "is",
                "values": [{"type": "string", "value": "free"}]
            }
        ]),
        Value::Null,
        None,
    );
    let derived_result = run(&reader, &a, &derived, &shared).await;
    assert!(
        derived_total(&derived_result) > 0.0,
        "derived read returned nothing"
    );

    let copied = trends(
        json!({"type": "total"}),
        json!([
            {
                "source": "event",
                "key": "derived:path_copy",
                "operator": "is",
                "values": [{"type": "string", "value": "/pricing"}]
            }
        ]),
        Value::Null,
        None,
    );
    let copied_defs = definitions();
    let copied_result = run(&reader, &a, &copied, &copied_defs).await;
    assert_same(
        "derived input",
        &copied_result,
        &run(&reader, &a, &copied, &swap_definitions(&copied_defs)).await,
    );
    assert_eq!(
        series_total(&copied_result, "visit"),
        2.0,
        "derived pathname"
    );

    let mut tie = trends(
        json!({"type": "total"}),
        json!([]),
        json!({"by": "event", "key": "$pathname"}),
        None,
    );
    tie.insight = serde_json::from_value(json!({
        "kind": "trends",
        "series": [{"source": "event", "name": "tie", "math": {"type": "total"}}],
        "breakdown": {"by": "event", "key": "$pathname"},
        "display": "line"
    }))
    .unwrap();
    let tie_compiled = compile_with(&tie, context(&a), &shared).unwrap();
    let tie_sql = tie_compiled.sql();
    assert!(
        tie_sql.contains("replaceAll(toJSONString(prop_pathname)"),
        "{tie_sql}"
    );
    tie.limit = Some(turmeric_query::TopLimit {
        n: 1,
        other: turmeric_query::OtherBucket::Other,
    });
    let tie_raw = swap(&tie, "$pathname", "twin_pathname");
    let tie_result = run(&reader, &a, &tie, &shared).await;
    assert_same(
        "slash tie",
        &tie_result,
        &run(&reader, &a, &tie_raw, &shared).await,
    );
    let tie_json = serde_json::to_string(&tie_result).unwrap();
    assert!(
        tie_json.contains("\"/a/\""),
        "slash bytes lost the tie: {tie_json}"
    );
    assert!(
        !tie_json.contains("\"/aA\""),
        "escaped slash won the tie: {tie_json}"
    );

    // A pre-migration row may spell an escape non-canonically. ClickHouse's
    // JSONExtractRaw re-serializes it, so the canonical re-encoding of the
    // stored column keeps the same bytes and the same top-1 winner.
    let mut escaped = trends(
        json!({"type": "total"}),
        json!([]),
        json!({"by": "event", "key": "$pathname"}),
        None,
    );
    escaped.insight = serde_json::from_value(json!({
        "kind": "trends",
        "series": [{"source": "event", "name": "escaped", "math": {"type": "total"}}],
        "breakdown": {"by": "event", "key": "$pathname"},
        "display": "line"
    }))
    .unwrap();
    escaped.limit = Some(turmeric_query::TopLimit {
        n: 1,
        other: turmeric_query::OtherBucket::Other,
    });
    let escaped_raw = swap(&escaped, "$pathname", "twin_pathname");
    let escaped_result = run(&reader, &a, &escaped, &shared).await;
    assert_same(
        "escaped spelling",
        &escaped_result,
        &run(&reader, &a, &escaped_raw, &shared).await,
    );
    let escaped_json = serde_json::to_string(&escaped_result).unwrap();
    assert!(
        escaped_json.contains("\"a\""),
        "canonical winner: {escaped_json}"
    );
    assert!(
        !escaped_json.contains("\"z\""),
        "z stayed in the result: {escaped_json}"
    );

    let funnel: Insight = serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "insight": {
            "kind": "funnels",
            "steps": [
                {"source": "virtual_event", "name": "priced"},
                {"source": "event", "name": "tie"}
            ],
            "order": "unordered",
            "conversion_window": {"count": 1, "unit": "day"}
        }
    }))
    .unwrap();
    let funnel_defs = definitions();
    let substituted = compile_with(&funnel, context(&a), &funnel_defs).unwrap();
    let raw_funnel = compile_with(&funnel, context(&a), &swap_definitions(&funnel_defs)).unwrap();
    let substituted = substituted.execute(&reader).await.unwrap();
    let raw_funnel = raw_funnel.execute(&reader).await.unwrap();
    assert_eq!(
        serde_json::to_value(&substituted).unwrap(),
        serde_json::to_value(&raw_funnel).unwrap(),
        "unordered virtual matcher"
    );

    // Project B's rows are invisible to A's reader, substituted or not.
    let foreign = run(&foreign_reader, &b, &event, &shared).await;
    assert_eq!(
        derived_total(&foreign),
        0.0,
        "project B leaked into A's reader"
    );

    // The physical columns exist and were filled for both generations.
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Filled {
        rows: u64,
    }
    let filled: Filled = admin
        .query(
            "SELECT count() AS rows FROM turmeric.events \
             WHERE project_id = ? AND prop_pathname = '/pricing'",
        )
        .bind(&a)
        .fetch_one()
        .await
        .unwrap();
    assert!(filled.rows >= 2, "pre-migration rows were not materialized");
    let written: String = admin
        .query(
            "SELECT prop_pathname FROM turmeric.events \
             WHERE project_id = ? AND distinct_id = 'ed'",
        )
        .bind(&a)
        .fetch_one()
        .await
        .unwrap();
    assert_eq!(
        written, "/home",
        "writer insert did not fill the stored column"
    );

    // SQL inspection is supporting evidence, not the acceptance.
    let compiled = compile_with(&event, context(&a), &shared).unwrap();
    assert!(
        compiled.sql().contains("prop_pathname"),
        "{}",
        compiled.sql()
    );
    let _ = control;
}

fn derived_total(result: &TrendsResult) -> f64 {
    result
        .series
        .iter()
        .flat_map(|series| &series.buckets)
        .filter_map(|bucket| bucket.value.as_ref().and_then(serde_json::Number::as_f64))
        .sum()
}

fn series_total(result: &TrendsResult, name: &str) -> f64 {
    result
        .series
        .iter()
        .filter(|series| series.label == name)
        .flat_map(|series| &series.buckets)
        .filter_map(|bucket| bucket.value.as_ref().and_then(serde_json::Number::as_f64))
        .sum()
}
