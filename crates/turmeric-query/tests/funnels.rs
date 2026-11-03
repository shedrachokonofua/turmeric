//! Funnel compilation and real-service acceptance (spec §11).
//!
//! The fixture below is one deterministic project whose persons exercise each
//! order mode, both window boundaries, repeated attempts, equal timestamps and
//! non-entrants. A second project isolates project-scoped reads, a third proves
//! anonymous-to-identified merge through the identity dictionary, and a fourth
//! pins the conversion-window boundary.
use chrono::{DateTime, Utc};
use serde_json::json;
use turmeric_query::{
    CompileContext, FunnelStepResult, FunnelsResult, Insight, InsightError, Parameter, QueryResult,
    compile,
};

const SINCE: &str = "2026-05-01T00:00:00Z";
const UNTIL: &str = "2026-05-02T00:00:00Z";

fn context(project_id: &str) -> CompileContext<'_> {
    CompileContext {
        project_id,
        timezone: "Europe/Berlin",
        now: "2026-05-01T12:00:00Z".parse().unwrap(),
    }
}

fn insight(
    steps: &[&str],
    order: &str,
    count: u32,
    unit: &str,
    since: &str,
    until: &str,
) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": since, "until": until},
        "interval": "day",
        "insight": {
            "kind": "funnels",
            "steps": steps
                .iter()
                .map(|name| json!({"source": "event", "name": name}))
                .collect::<Vec<_>>(),
            "order": order,
            "conversion_window": {"count": count, "unit": unit},
        }
    }))
    .unwrap()
}

fn main_funnel(order: &str) -> Insight {
    insight(&["A", "B", "C"], order, 1, "minute", SINCE, UNTIL)
}

fn filtered(input: &Insight) -> Insight {
    let mut document = serde_json::to_value(input).unwrap();
    document["filters"] = json!([
        {"source": "event", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]},
        {"source": "person", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]},
    ]);
    serde_json::from_value(document).unwrap()
}

fn persons(result: &FunnelsResult) -> Vec<u64> {
    result.steps.iter().map(|step| step.persons).collect()
}

fn unsupported(input: &Insight) -> String {
    match compile(input, context("project-a")) {
        Err(InsightError::Unsupported { feature }) => feature,
        other => panic!("expected Unsupported, got {other:?}"),
    }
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

#[test]
fn golden_order_modes() {
    let ordered = compile(&main_funnel("ordered"), context("project-a")).unwrap();
    golden("funnels-ordered.sql", ordered.sql());
    let strict = compile(&main_funnel("strict"), context("project-a")).unwrap();
    golden("funnels-strict.sql", strict.sql());
    let unordered = compile(&main_funnel("unordered"), context("project-a")).unwrap();
    golden("funnels-unordered.sql", unordered.sql());
    let filtered = filtered(&main_funnel("ordered"));
    let compiled = compile(&filtered, context("project-a")).unwrap();
    golden("funnels-filtered.sql", compiled.sql());
}

#[test]
fn structural_project_guards() {
    for input in [
        main_funnel("ordered"),
        main_funnel("strict"),
        main_funnel("unordered"),
        filtered(&main_funnel("ordered")),
    ] {
        let compiled = compile(&input, context("project-a")).unwrap();
        let sql = compiled.sql();
        let guarded = "SELECT * FROM turmeric.events WHERE project_id = {project:String}";
        let people_filters = input
            .filters
            .iter()
            .filter(|f| f.source == turmeric_query::FilterSource::Person)
            .count();
        assert_eq!(sql.matches(guarded).count(), 1 + people_filters, "{sql}");
        // Every physical FROM is either a guarded leaf or a parenthesized
        // subquery; no raw table source can appear.
        for (offset, _) in sql.match_indices("FROM ") {
            let rest = &sql[offset + "FROM ".len()..];
            assert!(
                rest.starts_with('(') || rest.starts_with("turmeric.events WHERE project_id"),
                "{sql}"
            );
        }
    }
}

#[test]
fn unsupported_funnel_options_fail_explicitly() {
    // Virtual events and actions resolve through the shared definition path.
    // Without definitions they are unknown, never a silent empty count.
    for (index, step) in [
        (0, json!({"source": "virtual_event", "name": "saved"})),
        (1, json!({"source": "action", "name": "saved"})),
    ] {
        let mut document = serde_json::to_value(main_funnel("ordered")).unwrap();
        document["insight"]["steps"][index] = step;
        let input: Insight = serde_json::from_value(document).unwrap();
        assert!(matches!(
            compile(&input, context("project-a")),
            Err(InsightError::UnknownDefinition { name, .. }) if name == "saved"
        ));
    }

    for (path, value, feature) in [
        (
            "insight.breakdown",
            json!({"by": "group", "group_type": "company", "key": "k"}),
            "group/cohort funnel breakdowns",
        ),
        (
            "insight.breakdown",
            json!({"by": "cohort", "name": "c"}),
            "group/cohort funnel breakdowns",
        ),
        (
            "insight.hold_constant",
            json!({"source": "person", "key": "k"}),
            "hold constant on a person or group property",
        ),
        (
            "limit",
            json!({"n": 3, "other": "other"}),
            "top-N without breakdown",
        ),
        (
            "filter_test_accounts",
            json!(true),
            "test account filtering",
        ),
        ("bots", json!("exclude"), "bot filtering"),
        ("sampling", json!({"factor": 0.5}), "sampling"),
    ] {
        let mut document = serde_json::to_value(main_funnel("ordered")).unwrap();
        let mut target = &mut document;
        for key in path.split('.') {
            target = &mut target[key];
        }
        *target = value;
        let input: Insight = serde_json::from_value(document).unwrap();
        assert_eq!(unsupported(&input), feature, "{path}");
    }

    // An exclusion that names a step event would always drop its own gap.
    let mut document = serde_json::to_value(main_funnel("ordered")).unwrap();
    document["insight"]["exclusions"] =
        json!([{"step": {"source": "event", "name": "B"}, "after_step": 1}]);
    let input: Insight = serde_json::from_value(document).unwrap();
    assert_eq!(
        unsupported(&input),
        "an exclusion whose predicate matches a funnel step"
    );

    let long = vec!["A"; 27];
    assert_eq!(
        unsupported(&insight(&long, "ordered", 1, "minute", SINCE, UNTIL)),
        "funnel step count outside 2..=26"
    );
    assert_eq!(
        unsupported(&insight(&["A", "B"], "ordered", 1, "month", SINCE, UNTIL)),
        "calendar-month conversion windows"
    );
    assert_eq!(
        unsupported(&insight(&["A", "B"], "ordered", 0, "minute", SINCE, UNTIL)),
        "zero-length conversion window"
    );
    for order in ["ordered", "strict"] {
        for steps in [
            &["A", "A"][..],
            &["A", "B", "B"],
            &["A", "B", "A"],
            &["A", "B", "A", "C"],
            &["A", "B", "C", "B"],
        ] {
            assert_eq!(
                unsupported(&insight(steps, order, 1, "minute", SINCE, UNTIL)),
                "ordered or strict funnels with repeated steps"
            );
        }
    }
}

#[test]
fn supported_funnel_options_compile_and_bind_keys() {
    let hostile = "x' OR 1=1 -- ?fields\n\t\\";
    let mut document = serde_json::to_value(main_funnel("ordered")).unwrap();
    document["insight"]["exclusions"] = json!([
        {"step": {"source": "event", "name": "X"}, "after_step": 1}
    ]);
    document["insight"]["hold_constant"] = json!({"source": "event", "key": hostile});
    document["insight"]["breakdown"] = json!({"by": "event", "key": hostile});
    document["insight"]["time_to_convert"] = json!(true);
    document["limit"] = json!({"n": 3, "other": "other"});
    let input: Insight = serde_json::from_value(document).unwrap();
    let compiled = compile(&input, context("project-a")).unwrap();
    assert!(!compiled.sql().contains(hostile));
    assert!(
        compiled
            .parameters()
            .iter()
            .any(|(_, parameter)| parameter == &Parameter::String(hostile.to_owned()))
    );
    assert!(compiled.sql().contains("count() DESC, dimension ASC LIMIT {p"));
}

#[test]
fn result_wire_shape() {
    let result = QueryResult::Funnels(FunnelsResult {
        steps: vec![
            FunnelStepResult {
                index: 0,
                label: "A".into(),
                persons: 8,
                conversion_rate: Some(1.0),
                drop_off: 0,
                breakdown: None,
                breakdown_label: None,
                average_time_seconds: None,
                median_time_seconds: None,
            },
            FunnelStepResult {
                index: 1,
                label: "B".into(),
                persons: 0,
                conversion_rate: None,
                drop_off: 8,
                breakdown: None,
                breakdown_label: None,
                average_time_seconds: None,
                median_time_seconds: None,
            },
        ],
    });
    assert_eq!(
        serde_json::to_value(&result).unwrap(),
        json!({"steps": [
            {"index": 0, "label": "A", "persons": 8, "conversion_rate": 1.0, "drop_off": 0},
            {"index": 1, "label": "B", "persons": 0, "conversion_rate": null, "drop_off": 8},
        ]})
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

fn at(offset: i64) -> DateTime<Utc> {
    "2026-05-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + chrono::Duration::seconds(offset)
}

fn event(project: &str, person: &str, uuid: u128, name: &str, offset: i64) -> Seed {
    Seed {
        project_id: project.to_owned(),
        uuid: uuid::Uuid::from_u128(uuid),
        event: name.to_owned(),
        distinct_id: person.to_owned(),
        session_id: "s".to_owned(),
        ts: at(offset),
        client_ts: at(offset),
        sent_at: at(offset),
        received_at: at(offset),
        properties: "{}".to_owned(),
        person_properties: "{}".to_owned(),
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

async fn run(input: &Insight, project: &str, reader: &clickhouse::Client) -> FunnelsResult {
    let compiled = compile(input, context(project)).unwrap();
    match compiled.execute(reader).await.unwrap() {
        QueryResult::Funnels(result) => result,
        QueryResult::Trends(result) => panic!("expected funnels, got trends: {result:?}"),
    }
}

#[tokio::test]
async fn real_clickhouse_funnels_modes_window_identity_merge_isolation() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin).await.unwrap();
    let (a, reader_a) = provision(&admin, &url, "funnel-a").await;
    let (b, reader_b) = provision(&admin, &url, "funnel-b").await;
    let (m, reader_m) = provision(&admin, &url, "funnel-m").await;
    let (edge, reader_edge) = provision(&admin, &url, "funnel-edge").await;
    let (strict_project, strict_reader) = provision(&admin, &url, "funnel-strict").await;

    let mut rows = Vec::new();
    // p_all: unrelated events between ordered steps; only ordered counts all 3.
    rows.extend([
        event(&a, "p_all", 1, "A", 0),
        event(&a, "p_all", 2, "X", 10),
        event(&a, "p_all", 3, "B", 20),
        event(&a, "p_all", 4, "C", 30),
    ]);
    // p_gap: the last step is outside a 60s window from the entry.
    rows.extend([
        event(&a, "p_gap", 10, "A", 100),
        event(&a, "p_gap", 11, "B", 130),
        event(&a, "p_gap", 12, "C", 170),
    ]);
    // p_in / p_out: just inside and just outside the window.
    rows.extend([
        event(&a, "p_in", 20, "A", 200),
        event(&a, "p_in", 21, "B", 259),
        event(&a, "p_out", 22, "A", 300),
        event(&a, "p_out", 23, "B", 361),
    ]);
    // p_unordered: order-free semantics still converts.
    rows.extend([
        event(&a, "p_unordered", 30, "B", 400),
        event(&a, "p_unordered", 31, "A", 410),
        event(&a, "p_unordered", 32, "C", 420),
    ]);
    // p_reentry: a second entry attempt and an intervening repeat.
    rows.extend([
        event(&a, "p_reentry", 40, "A", 500),
        event(&a, "p_reentry", 41, "B", 510),
        event(&a, "p_reentry", 42, "A", 520),
        event(&a, "p_reentry", 43, "C", 530),
    ]);
    // p_same: equal timestamps order by uuid, so strict still sees A, B, C.
    rows.extend([
        event(&a, "p_same", 601, "A", 600),
        event(&a, "p_same", 602, "B", 600),
        event(&a, "p_same", 603, "C", 600),
    ]);
    // p_dup_entry: consecutive entries do not block the second step.
    rows.extend([
        event(&a, "p_dup_entry", 70, "A", 700),
        event(&a, "p_dup_entry", 71, "A", 710),
        event(&a, "p_dup_entry", 72, "B", 720),
    ]);
    // p_b_only never enters, so it appears in no step count.
    rows.push(event(&a, "p_b_only", 80, "B", 800));
    // Hostile step names and filter values survive parameter transport.
    let hostile_name = "h' OR 1=1 -- ?fields\n\t\\";
    let hostile_next = "h' OR 1=1 -- next\n\t\\";
    let hostile_value = "v' OR 1=1 -- ?fields\n\t\\";
    for (index, offset, name) in [(91_u128, 900_i64, hostile_name), (92, 901, hostile_next)] {
        let mut row = event(&a, "hostile", index, name, offset);
        row.properties = json!({"k": hostile_value, "plan": "paid"}).to_string();
        row.person_properties = json!({"plan": "paid"}).to_string();
        rows.push(row);
    }

    // Isolation: a different project with its own reader and dictionary.
    rows.extend([
        event(&b, "b_person", 100, "A", 0),
        event(&b, "b_person", 101, "B", 10),
        event(&b, "b_person", 102, "C", 20),
    ]);
    // Identity merge: anon and identified are separate persons until the
    // dictionary maps them together.
    rows.extend([
        event(&m, "merge-anon", 110, "A", 0),
        event(&m, "merge-anon", 111, "B", 10),
        event(&m, "merge-identified", 112, "C", 20),
    ]);
    // Window boundary: exactly 60s after entry must not convert.
    rows.extend([
        event(&edge, "inside", 120, "A", 0),
        event(&edge, "inside", 121, "B", 59),
        event(&edge, "exact", 122, "A", 0),
        event(&edge, "exact", 123, "B", 60),
        event(&edge, "outside", 124, "A", 0),
        event(&edge, "outside", 125, "B", 61),
    ]);
    // Repeating an already reached intermediate step interrupts the chain.
    rows.extend([
        event(&strict_project, "clean", 200, "A", 0),
        event(&strict_project, "clean", 201, "B", 1),
        event(&strict_project, "clean", 202, "C", 2),
        event(&strict_project, "clean", 203, "D", 3),
        event(&strict_project, "backtrack", 210, "A", 0),
        event(&strict_project, "backtrack", 211, "B", 1),
        event(&strict_project, "backtrack", 212, "C", 2),
        event(&strict_project, "backtrack", 213, "B", 3),
        event(&strict_project, "backtrack", 214, "D", 4),
    ]);
    // A large identity must not produce one copy of all timestamps per event.
    for index in 0..20_000_u128 {
        rows.push(event(
            &edge,
            "heavy",
            10_000 + index,
            match index % 3 {
                0 => "A",
                1 => "B",
                _ => "C",
            },
            1_000 + (index % 60) as i64,
        ));
    }
    seed(&admin, &rows).await;

    let ordered = run(&main_funnel("ordered"), &a, &reader_a).await;
    assert_eq!(persons(&ordered), [8, 6, 3], "ordered");
    assert_eq!(ordered.steps[0].conversion_rate, Some(1.0));
    assert_eq!(ordered.steps[1].conversion_rate, Some(0.75));
    assert_eq!(ordered.steps[2].conversion_rate, Some(0.375));
    assert_eq!(
        ordered.steps.iter().map(|s| s.drop_off).collect::<Vec<_>>(),
        [0, 2, 3]
    );

    let strict = run(&main_funnel("strict"), &a, &reader_a).await;
    assert_eq!(persons(&strict), [8, 5, 1], "strict");
    let four_steps = insight(&["A", "B", "C", "D"], "strict", 1, "minute", SINCE, UNTIL);
    let strict_backtrack = run(&four_steps, &strict_project, &strict_reader).await;
    assert_eq!(persons(&strict_backtrack), [2, 2, 2, 1]);
    assert_eq!(strict_backtrack.steps[3].conversion_rate, Some(0.5));
    assert_eq!(strict_backtrack.steps[3].drop_off, 1);

    let unordered = run(&main_funnel("unordered"), &a, &reader_a).await;
    assert_eq!(persons(&unordered), [8, 7, 4], "unordered");

    // Exactly 60 seconds after entry is outside the half-open window in every
    // mode; 59 seconds is inside.
    let boundary = insight(&["A", "B"], "ordered", 1, "minute", SINCE, UNTIL);
    let edge_ordered = run(&boundary, &edge, &reader_edge).await;
    assert_eq!(persons(&edge_ordered), [4, 2], "ordered boundary");
    let boundary = insight(&["A", "B"], "unordered", 1, "minute", SINCE, UNTIL);
    let edge_unordered = run(&boundary, &edge, &reader_edge).await;
    assert_eq!(persons(&edge_unordered), [4, 2], "unordered boundary");
    let heavy = insight(&["A", "B", "C"], "unordered", 1, "minute", SINCE, UNTIL);
    assert_eq!(persons(&run(&heavy, &edge, &reader_edge).await), [4, 2, 1]);
    let repeated = insight(
        &["A", "B", "C", "A"],
        "unordered",
        1,
        "minute",
        SINCE,
        UNTIL,
    );
    assert_eq!(persons(&run(&repeated, &a, &reader_a).await), [8, 7, 4, 4]);

    // Zero entrants: the same project outside any event's range.
    let empty = insight(
        &["A", "B", "C"],
        "ordered",
        1,
        "minute",
        "2020-01-01T00:00:00Z",
        "2020-01-02T00:00:00Z",
    );
    let empty = run(&empty, &a, &reader_a).await;
    assert_eq!(persons(&empty), [0, 0, 0]);
    assert!(empty.steps.iter().all(|s| s.conversion_rate.is_none()));
    assert_eq!(empty.steps[0].drop_off, 0);

    // Project isolation: B's reader sees only B's person.
    let isolated = run(&main_funnel("ordered"), &b, &reader_b).await;
    assert_eq!(persons(&isolated), [1, 1, 1]);

    // Identity merge changes the per-person counts after a dictionary reload.
    let before = run(&main_funnel("ordered"), &m, &reader_m).await;
    assert_eq!(persons(&before), [1, 1, 0]);
    admin
        .query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'merge-anon', 'merge-identified', 1, now() + INTERVAL 1 DAY)")
        .bind(&m)
        .execute()
        .await
        .unwrap();
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{m}`"
        ))
        .execute()
        .await
        .unwrap();
    let after = run(&main_funnel("ordered"), &m, &reader_m).await;
    assert_eq!(persons(&after), [1, 1, 1]);

    // Hostile event names, event-property values and person filters stay data.
    let hostile = insight(
        &[hostile_name, hostile_next],
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
    );
    let mut document = serde_json::to_value(hostile).unwrap();
    document["filters"] = json!([
        {"source": "event", "key": "k", "operator": "is", "values": [{"type": "string", "value": hostile_value}]},
        {"source": "person", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "paid"}]},
    ]);
    let hostile: Insight = serde_json::from_value(document).unwrap();
    let compiled = compile(&hostile, context(&a)).unwrap();
    assert!(!compiled.sql().contains(hostile_name));
    assert!(!compiled.sql().contains(hostile_next));
    assert!(!compiled.sql().contains(hostile_value));
    for value in [hostile_name, hostile_next, hostile_value] {
        assert!(
            compiled
                .parameters()
                .iter()
                .any(|(_, parameter)| *parameter == Parameter::String(value.to_owned())),
            "{value}"
        );
    }
    let hostile = run(&hostile, &a, &reader_a).await;
    assert_eq!(persons(&hostile), [1, 1]);
}
