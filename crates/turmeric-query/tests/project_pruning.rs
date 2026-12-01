//! Project equality prunes `turmeric.events` at representative scale (spec §11).
//!
//! `read_rows` in `X-ClickHouse-Summary` counts every row in each granule the
//! primary-key index selects. A CI-size table (a few thousand rows) is one
//! `index_granularity` (8192 rows) granule, so every project filter selects the
//! whole granule and reports the table size, including an absent project that
//! sorts between existing keys. That is granule resolution, not a lost
//! predicate: this fixture is deliberately larger than one granule.
//!
//! The derived source subquery, the `String` transport parameter compared with
//! the `LowCardinality(String)` key, and the reader row-policy wrapper all keep
//! the equality in the primary-key condition; the EXPLAIN assertions below pin
//! the condition text for each.
//!
//! The fixture is a private ClickHouse instance with the shipped migrations and
//! one insert of 20 contiguous project ranges in one month, 10,000 rows each
//! (200,000 rows, 25 granules, 26 marks, one active part). The project is the
//! first `ORDER BY` key, so:
//!
//! - a present project reads only its boundary granules (at most
//!   `ceil(10_000 / 8192) + 1 = 3` granules), and its result is exactly its
//!   10,000 rows, not the table's 200,000;
//! - an absent id between two projects reads at most one boundary granule and
//!   no rows logically;
//! - an absent id outside every key selects no granule and reads no rows.
//!
//! Both the compiled statement and the equivalent direct guarded statement are
//! explained as admin and as a `turmeric-chaccess` project reader. The reader's
//! row-policy predicate also selects the same ranges when it is the only
//! project predicate. The measured Trends insight has no identity dictionary,
//! person snapshot, duplicate scan or lease guard, so `read_rows` is the event
//! table's project read alone. Funnels, retention, stickiness, lifecycle and
//! paths are explained the same way: each events leaf carries the project
//! equality, and paths reads that leaf once. Query caches are emptied before
//! every measured statement; `use_query_condition_cache` defaults on and a
//! warm cache can report zero reads without the index being involved.
//!
//! The shared CI ClickHouse is never touched: the private server has its own
//! data directory and ports, and this test never drops or optimizes a table.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Deserialize;
use serde_json::json;
use turmeric_control::Project;
use turmeric_query::{
    CompileContext, Compiled, Insight, Measured, Parameter, ProjectReadCapability, QueryResult,
    compile,
};

#[path = "support.rs"]
mod support;

const PROJECTS: u64 = 20;
const ROWS_PER_PROJECT: u64 = 10_000;
const TOTAL_ROWS: u64 = PROJECTS * ROWS_PER_PROJECT;
const INDEX_GRANULARITY: u64 = 8192;
const TOTAL_GRANULES: u64 = TOTAL_ROWS.div_ceil(INDEX_GRANULARITY);
/// A project range can touch one partial granule at each end.
const MAX_PRESENT_GRANULES: u64 = ROWS_PER_PROJECT.div_ceil(INDEX_GRANULARITY) + 1;
const MAX_PRESENT_ROWS: u64 = MAX_PRESENT_GRANULES * INDEX_GRANULARITY;
const SINCE: &str = "2026-03-01T00:00:00Z";
const UNTIL: &str = "2026-04-01T00:00:00Z";
const DIRECT: &str = "SELECT count() FROM turmeric.events WHERE project_id = {project:String}";

/// The private-server pattern of `turmeric-store`'s migration test. The
/// migrator and compiler hardcode database `turmeric`, so an isolated instance
/// is the only way to get a controlled part layout without touching the shared
/// CI database.
struct PrivateClickHouse {
    child: Child,
    directory: PathBuf,
    http_port: u16,
}

impl PrivateClickHouse {
    async fn start() -> Option<Self> {
        let directory = std::env::temp_dir().join(format!(
            "turmeric-query-pruning-{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(directory.join("data")).expect("creates the private data directory");
        let log = fs::File::create(directory.join("clickhouse.log")).expect("creates the log");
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
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "private clickhouse did not become ready; log: {}",
            fs::read_to_string(server.directory.join("clickhouse.log")).unwrap_or_default()
        );
    }
}

impl Drop for PrivateClickHouse {
    fn drop(&mut self) {
        // `clickhouse server` runs a watchdog parent and the server child. The
        // server writes its own pid to `data/status`; terminate both.
        if let Ok(status) = fs::read_to_string(self.directory.join("data/status"))
            && let Some(pid) = status
                .lines()
                .find_map(|line| line.strip_prefix("PID: "))
                .map(str::to_owned)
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
            .expect("binds an ephemeral port")
            .local_addr()
            .expect("reads the ephemeral address")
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

fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "UTC",
        now: "2026-03-31T00:00:00Z".parse().expect("clock"),
        test_account_filters: &[],
    }
}

fn base(kind: serde_json::Value) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": SINCE, "until": UNTIL},
        "interval": "day",
        "insight": kind,
    }))
    .expect("valid insight")
}

fn trends() -> Insight {
    base(json!({
        "kind": "trends",
        "series": [{"source": "event", "name": "visit", "math": {"type": "total"}}],
        "display": "line"
    }))
}

fn all_kinds() -> Vec<(&'static str, Insight)> {
    vec![
        ("trends", trends()),
        (
            "funnels",
            base(json!({
                "kind": "funnels",
                "steps": [
                    {"source": "event", "name": "visit"},
                    {"source": "event", "name": "signup"}
                ],
                "order": "ordered",
                "conversion_window": {"count": 1, "unit": "day"}
            })),
        ),
        (
            "retention",
            base(json!({
                "kind": "retention",
                "start": {"source": "event", "name": "visit"},
                "returning": {"source": "event", "name": "visit"},
                "unit": "day",
                "aggregation": {"by": "person"},
                "brackets": [1]
            })),
        ),
        (
            "stickiness",
            base(json!({
                "kind": "stickiness",
                "event": {"source": "event", "name": "visit"},
                "aggregation": {"by": "person"}
            })),
        ),
        (
            "lifecycle",
            base(json!({
                "kind": "lifecycle",
                "event": {"source": "event", "name": "visit"},
                "aggregation": {"by": "person"}
            })),
        ),
        (
            "paths",
            base(json!({
                "kind": "paths",
                "direction": "forward",
                "start": {"source": "event", "name": "visit"},
                "max_steps": 2
            })),
        ),
    ]
}

const FIXTURE: &str = include_str!("project-pruning-fixture.sql");

async fn seed(admin: &clickhouse::Client) {
    admin
        .query(FIXTURE)
        .execute()
        .await
        .expect("seeds the fixture");
}

#[derive(clickhouse::Row, Deserialize)]
struct Part {
    partition: String,
    rows: u64,
    marks: u64,
}

async fn assert_layout(admin: &clickhouse::Client) {
    let parts: Vec<Part> = admin
        .query(
            "SELECT partition, rows, marks FROM system.parts \
             WHERE database = 'turmeric' AND table = 'events' AND active",
        )
        .fetch_all()
        .await
        .expect("reads the fixture layout");
    assert_eq!(parts.len(), 1, "the fixture is one active part");
    assert_eq!(parts[0].rows, TOTAL_ROWS);
    assert_eq!(parts[0].marks, TOTAL_GRANULES + 1);
    assert_eq!(parts[0].partition, "202603");
    let granularity: String = admin
        .query("SELECT value FROM system.merge_tree_settings WHERE name = 'index_granularity'")
        .fetch_one()
        .await
        .expect("reads index_granularity");
    assert_eq!(granularity, INDEX_GRANULARITY.to_string());
}

async fn provision(
    admin: &clickhouse::Client,
    url: &str,
    ids: &[&str],
) -> BTreeMap<String, clickhouse::Client> {
    let mut readers = BTreeMap::new();
    for id in ids {
        let project = Project {
            id: uuid::Uuid::new_v4(),
            org_id: uuid::Uuid::new_v4(),
            slug: (*id).to_owned(),
            name: (*id).to_owned(),
            ch_project_id: (*id).to_owned(),
            version: 1,
            managed_by: None,
            created_at: Utc::now(),
        };
        let credentials = turmeric_chaccess::ensure_project(admin, &project)
            .await
            .expect("provisions a project reader");
        readers.insert(
            (*id).to_owned(),
            turmeric_store::client(url, &credentials.user, &credentials.password),
        );
    }
    readers
}

async fn explain(
    client: &clickhouse::Client,
    sql: &str,
    parameters: &[(String, Parameter)],
) -> String {
    #[derive(clickhouse::Row, Deserialize)]
    struct Plan {
        explain: String,
    }
    let mut query = client.query(&format!("EXPLAIN indexes=1 {sql}"));
    for (name, value) in parameters {
        query = bind_parameter(query, name, value);
    }
    let rows: Vec<Plan> = query.fetch_all().await.expect("explains the statement");
    rows.into_iter()
        .map(|row| row.explain)
        .collect::<Vec<_>>()
        .join("\n")
}

fn bind_parameter(
    query: clickhouse::query::Query,
    name: &str,
    value: &Parameter,
) -> clickhouse::query::Query {
    let value = match value {
        Parameter::String(value) => value.clone(),
        Parameter::Int64(value) => value.to_string(),
        Parameter::UInt32(value) => value.to_string(),
        Parameter::UInt64(value) => value.to_string(),
        Parameter::Float64(value) => value.to_string(),
        Parameter::Bool(value) => u8::from(*value).to_string(),
    };
    query.with_setting(format!("param_{name}"), value)
}

fn events_blocks(plan: &str) -> Vec<&str> {
    const MARKER: &str = "ReadFromMergeTree (turmeric.events)";
    let mut blocks = Vec::new();
    let mut rest = plan;
    while let Some(start) = rest.find(MARKER) {
        let tail = &rest[start..];
        let end = tail[MARKER.len()..]
            .find("ReadFromMergeTree")
            .map(|offset| MARKER.len() + offset)
            .unwrap_or(tail.len());
        blocks.push(&tail[..end]);
        rest = &tail[end..];
    }
    blocks
}

fn primary_key(block: &str) -> &str {
    let start = block
        .find("PrimaryKey")
        .expect("an events leaf has a primary-key section");
    let tail = &block[start..];
    let end = tail.find("Ranges:").unwrap_or(tail.len());
    &tail[..end]
}

fn pair(section: &str, label: &str) -> (u64, u64) {
    let line = section
        .lines()
        .find_map(|line| line.trim().strip_prefix(label))
        .unwrap_or_else(|| panic!("no {label} line in:\n{section}"));
    let (selected, total) = line
        .trim()
        .split_once('/')
        .unwrap_or_else(|| panic!("not a selected/total pair: {line:?}"));
    (
        selected.parse().expect("selected count"),
        total.parse().expect("total count"),
    )
}

fn assert_project_plan(plan: &str, project: &str, expected_parts: (u64, u64), max_granules: u64) {
    let blocks = events_blocks(plan);
    assert!(!blocks.is_empty(), "no events leaf in plan:\n{plan}");
    for block in blocks {
        let key = primary_key(block);
        assert!(
            key.contains(&format!("(project_id in ['{project}', '{project}'])")),
            "project predicate absent from the primary key:\n{block}"
        );
        assert_eq!(
            pair(key, "Parts: "),
            expected_parts,
            "selected parts:\n{block}"
        );
        let (selected, total) = pair(key, "Granules: ");
        assert_eq!(total, TOTAL_GRANULES, "granule count:\n{block}");
        assert!(
            selected <= max_granules,
            "selected {selected} granules, at most {max_granules}:\n{block}"
        );
        if expected_parts.0 == 0 {
            assert_eq!(selected, 0, "an outside key selects no granule:\n{block}");
        } else {
            assert!(
                selected >= 1,
                "a present or between key reads at least a boundary:\n{block}"
            );
            assert!(
                selected < total,
                "the project read is not the table:\n{block}"
            );
        }
    }
}

async fn direct_count(client: &clickhouse::Client, project: &str) -> u64 {
    client
        .query(DIRECT)
        .with_setting("param_project", project)
        .fetch_one()
        .await
        .expect("counts the project")
}

fn direct_parameters(project: &str) -> Vec<(String, Parameter)> {
    vec![("project".to_owned(), Parameter::String(project.to_owned()))]
}

async fn execute_cold(
    admin: &clickhouse::Client,
    project: &str,
    reader: &clickhouse::Client,
    compiled: &Compiled,
) -> Measured {
    admin
        .query("SYSTEM DROP QUERY CACHE")
        .execute()
        .await
        .expect("drops the query cache");
    admin
        .query("SYSTEM DROP QUERY CONDITION CACHE")
        .execute()
        .await
        .expect("drops the query-condition cache");
    compiled
        .execute_measured(
            &ProjectReadCapability::new(reader.clone(), project),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("executes the insight")
}

fn read_rows(measured: &Measured) -> u64 {
    measured
        .read_rows
        .expect("the response carries a read_rows summary")
}

fn assert_present_read(rows: u64) {
    assert!(
        rows >= ROWS_PER_PROJECT,
        "a present project reads at least its own rows: {rows}"
    );
    assert!(
        rows <= MAX_PRESENT_ROWS,
        "a present project reads at most {MAX_PRESENT_ROWS} rows: {rows}"
    );
    assert!(
        rows * 4 < TOTAL_ROWS,
        "the project read is not the table: {rows} of {TOTAL_ROWS}"
    );
}

fn assert_absent_read(rows: u64) {
    assert!(
        rows <= INDEX_GRANULARITY,
        "an absent project reads at most one boundary granule: {rows}"
    );
    assert!(
        rows * 10 < TOTAL_ROWS,
        "the absent project read is not the table: {rows} of {TOTAL_ROWS}"
    );
}

fn assert_trends_value(measured: &Measured, expected: Option<u64>) {
    let QueryResult::Trends(result) = &measured.result else {
        panic!("expected a Trends result");
    };
    assert_eq!(result.series.len(), 1);
    let buckets = &result.series[0].buckets;
    match expected {
        Some(value) => {
            assert_eq!(buckets.len(), 1);
            assert_eq!(
                buckets[0].start_ms,
                "2026-03-15T00:00:00Z"
                    .parse::<chrono::DateTime<Utc>>()
                    .expect("bucket timestamp")
                    .timestamp_millis()
            );
            assert_eq!(
                buckets[0].value.as_ref().map(ToString::to_string),
                Some(value.to_string())
            );
        }
        None => assert!(buckets.is_empty(), "absent project returned buckets"),
    }
}

#[tokio::test]
async fn project_equality_prunes_events_at_granule_scale() {
    let Some(control) = support::migration_control().await else {
        return;
    };
    let Some(server) = PrivateClickHouse::start().await else {
        return;
    };
    let url = format!("http://127.0.0.1:{}", server.http_port);
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("migrates the private instance");
    seed(&admin).await;
    assert_layout(&admin).await;

    let present = "prune-05";
    let between = "prune-04b";
    let outside = "aaa";
    let readers = provision(&admin, &url, &[present, between, outside]).await;

    // Measured insight: the same present-project query twice, each with cold
    // caches. Both read the project's granules, not the table.
    let present_trends = compile(&trends(), context(present)).expect("compiles present trends");
    let reader = readers.get(present).expect("present reader");
    let first = execute_cold(&admin, present, reader, &present_trends).await;
    assert_trends_value(&first, Some(ROWS_PER_PROJECT));
    assert_present_read(read_rows(&first));
    let second = execute_cold(&admin, present, reader, &present_trends).await;
    assert_trends_value(&second, Some(ROWS_PER_PROJECT));
    assert_present_read(read_rows(&second));
    assert_eq!(
        read_rows(&first),
        read_rows(&second),
        "the same project reads the same rows on the next cold query"
    );
    let as_admin = execute_cold(&admin, present, &admin, &present_trends).await;
    assert_trends_value(&as_admin, Some(ROWS_PER_PROJECT));
    assert_present_read(read_rows(&as_admin));

    // An absent id between keys has no logical rows but may touch one boundary
    // granule. An absent id outside every key selects none.
    for (project, expected) in [(between, None), (outside, None)] {
        let compiled = compile(&trends(), context(project)).expect("compiles ghost trends");
        for client in [&admin, readers.get(project).expect("ghost reader")] {
            let measured = execute_cold(&admin, project, client, &compiled).await;
            assert_trends_value(&measured, expected);
            assert_absent_read(read_rows(&measured));
        }
    }

    // The direct guarded statement and the reader's row policy alone select the
    // same ranges as the compiled query.
    let direct_cases = [
        (present, ROWS_PER_PROJECT, (1, 1), MAX_PRESENT_GRANULES),
        (between, 0, (1, 1), 1),
        (outside, 0, (0, 1), 0),
    ];
    for (project, expected_count, expected_parts, max_granules) in direct_cases {
        let parameters = direct_parameters(project);
        for client in [&admin, readers.get(project).expect("direct reader")] {
            let plan = explain(client, DIRECT, &parameters).await;
            assert_project_plan(&plan, project, expected_parts, max_granules);
            assert_eq!(
                direct_count(client, project).await,
                expected_count,
                "direct count for {project}"
            );
        }
        let policy_plan = explain(
            readers.get(project).expect("policy reader"),
            "SELECT count() FROM turmeric.events",
            &[],
        )
        .await;
        assert_project_plan(&policy_plan, project, expected_parts, max_granules);
        let policy_count: u64 = readers
            .get(project)
            .expect("policy reader")
            .query("SELECT count() FROM turmeric.events")
            .fetch_one()
            .await
            .expect("counts through the row policy");
        assert_eq!(policy_count, expected_count, "row policy for {project}");
    }

    // Each compiled kind has the same guarded events leaf; explain each as
    // admin and as the provisioned reader. Present and between-key projects
    // exercise both selected and empty logical reads.
    for (project, expected_parts, max_granules) in [
        (present, (1, 1), MAX_PRESENT_GRANULES),
        (between, (1, 1), 1),
    ] {
        for client in [&admin, readers.get(project).expect("kind reader")] {
            for (kind, insight) in all_kinds() {
                let compiled = compile(&insight, context(project))
                    .unwrap_or_else(|error| panic!("{kind} for {project}: {error}"));
                let plan = explain(client, compiled.sql(), compiled.parameters()).await;
                assert_project_plan(&plan, project, expected_parts, max_granules);
            }
        }
    }

    // Additional projects are present in the same part and do not leak into
    // the per-project result; the first and last project ranges also prune.
    for project in ["prune-00", "prune-19"] {
        let parameters = direct_parameters(project);
        let plan = explain(&admin, DIRECT, &parameters).await;
        assert_project_plan(&plan, project, (1, 1), MAX_PRESENT_GRANULES);
        assert_eq!(direct_count(&admin, project).await, ROWS_PER_PROJECT);
    }
}
