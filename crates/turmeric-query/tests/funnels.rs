//! Funnel compilation and real-service acceptance (spec §11).
//!
//! The fixture below is one deterministic project whose persons exercise each
//! order mode, both window boundaries, repeated attempts, equal timestamps and
//! non-entrants. A second project isolates project-scoped reads, a third proves
//! anonymous-to-identified merge through the identity dictionary, and a fourth
//! pins the conversion-window boundary. Option projects pin exclusion gap
//! boundaries, typed held values, winning-attempt timing, top-N attribution
//! and virtual-event/action expansion.
use chrono::{DateTime, Utc};
use serde_json::json;
use turmeric_query::{
    BreakdownDimension, CompileContext, DefinitionDocument, Definitions, FunnelStepResult,
    FunnelTiming, FunnelsResult, Insight, InsightError, Parameter, ProjectReadCapability,
    QueryResult, compile, compile_with,
};

#[path = "support.rs"]
mod support;

const SINCE: &str = "2026-05-01T00:00:00Z";
const UNTIL: &str = "2026-05-02T00:00:00Z";
/// Provisioning revokes and regrants the shared read-only role, which the
/// bootstrap contract serializes (one operator process walking projects).
/// Real-service tests hold this for their whole body so one test's
/// provisioning cannot revoke another test's grants mid-query.
static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn context(project_id: &str) -> CompileContext<'_> {
    CompileContext {
        project_id,
        timezone: "Europe/Berlin",
        now: "2026-05-01T12:00:00Z".parse().unwrap(),
        test_account_filters: &[],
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

/// A FROM operand is safe when it is a subquery, the single guarded project
/// leaf, or an internal CTE (`e`, `lN`, `lNa`, `w`, `w2`, `chain`).
fn from_is_guarded(rest: &str) -> bool {
    if rest.starts_with('(') || rest.starts_with("turmeric.events WHERE project_id") {
        return true;
    }
    let name: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    if matches!(name.as_str(), "e" | "w" | "w2" | "chain") {
        return true;
    }
    let Some(digits) = name.strip_prefix('l') else {
        return false;
    };
    let digits = digits.strip_suffix('a').unwrap_or(digits);
    !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit())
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
        let guarded = "SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}";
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
            assert!(from_is_guarded(rest), "{sql}");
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

    // Bots and test-account exclusion share the guarded event read. An empty
    // project list excludes nobody; the document never supplies the filters.
    let mut excluded = serde_json::to_value(main_funnel("ordered")).unwrap();
    excluded["bots"] = json!("exclude");
    let excluded: Insight = serde_json::from_value(excluded).unwrap();
    let compiled = compile(&excluded, context("project-a")).unwrap();
    assert!(
        compiled
            .parameters()
            .iter()
            .any(|(_, value)| matches!(value, Parameter::String(text) if text == "$device_type")),
        "exclude must bind the device type"
    );
    let mut only = serde_json::to_value(main_funnel("ordered")).unwrap();
    only["bots"] = json!("only");
    let only: Insight = serde_json::from_value(only).unwrap();
    assert!(
        compile(&only, context("project-a"))
            .unwrap()
            .parameters()
            .iter()
            .any(|(_, value)| matches!(value, Parameter::String(text) if text == "$device_type"))
    );
    let mut filter = serde_json::to_value(main_funnel("ordered")).unwrap();
    filter["filter_test_accounts"] = json!(true);
    let filter: Insight = serde_json::from_value(filter).unwrap();
    let empty = compile(&filter, context("project-a")).unwrap();
    assert!(
        !empty
            .parameters()
            .iter()
            .any(|(_, value)| matches!(value, Parameter::String(text) if text == "email")),
        "an empty project list excludes nobody"
    );
    let rule: turmeric_query::PropertyFilter = serde_json::from_value(json!({
        "source": "event",
        "key": "email",
        "operator": "is",
        "values": [{"type": "string", "value": "qa@example.test"}]
    }))
    .unwrap();
    let filters = vec![rule];
    let mut ctx = context("project-a");
    ctx.test_account_filters = filters.as_slice();
    let compiled = compile(&filter, ctx).unwrap();
    assert!(
        compiled.parameters().iter().any(|(_, value)| {
            matches!(value, Parameter::String(text) if text == "email" || text == "qa@example.test")
        }),
        "the project's test-account filter must reach the funnel read"
    );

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
    for steps in [
        &["A", "A"][..],
        &["A", "B", "B"],
        &["A", "B", "A"],
        &["A", "B", "A", "C"],
        &["A", "B", "C", "B"],
    ] {
        // Repeated steps compile in both modes. Ordered consumes a distinct
        // physical occurrence per position; strict fills one position per
        // canonical row, so neither needs a temporary guard.
        for order in ["ordered", "strict"] {
            assert!(
                compile(
                    &insight(steps, order, 1, "minute", SINCE, UNTIL),
                    context("project-a")
                )
                .is_ok(),
                "{order} {steps:?} compiles"
            );
        }
    }
}

/// Both arms of a mixed person rule set read the same latest snapshot. Emitting
/// two subqueries would rescan the project's retained history per branch.
#[test]
fn mixed_person_test_account_rules_read_one_snapshot() {
    let filters: Vec<turmeric_query::PropertyFilter> = serde_json::from_value(json!([
        {
            "source": "person",
            "key": "email",
            "operator": "is",
            "values": [{"type": "string", "value": "qa@example.test"}]
        },
        {
            "source": "person",
            "key": "plan",
            "operator": "is_not_set",
            "values": []
        }
    ]))
    .unwrap();
    let context = CompileContext {
        project_id: "project-a",
        timezone: "Europe/Berlin",
        now: "2026-05-01T12:00:00Z".parse().unwrap(),
        test_account_filters: &filters,
    };
    let mut document = serde_json::to_value(main_funnel("ordered")).unwrap();
    document["filter_test_accounts"] = json!(true);
    let insight: Insight = serde_json::from_value(document).unwrap();
    let compiled = compile(&insight, context).unwrap();
    assert_eq!(
        compiled.sql().matches("argMax(person_properties").count(),
        1,
        "mixed rules scan the snapshot once: {}",
        compiled.sql()
    );
    assert!(
        compiled.sql().contains("NOT IN (SELECT person FROM"),
        "mixed rules exclude the people who are provably not test accounts: {}",
        compiled.sql()
    );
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
    assert!(
        compiled
            .sql()
            .contains("count() DESC, dimension ASC LIMIT {p")
    );
}

#[test]
fn result_wire_shape() {
    let plain = QueryResult::Funnels(FunnelsResult {
        steps: vec![
            FunnelStepResult {
                index: 0,
                label: "A".into(),
                persons: 8,
                conversion_rate: Some(1.0),
                drop_off: 0,
                breakdown: None,
                breakdown_label: None,
                average_time_seconds: FunnelTiming::Unspecified,
                median_time_seconds: FunnelTiming::Unspecified,
            },
            FunnelStepResult {
                index: 1,
                label: "B".into(),
                persons: 0,
                conversion_rate: None,
                drop_off: 8,
                breakdown: None,
                breakdown_label: None,
                average_time_seconds: FunnelTiming::Unspecified,
                median_time_seconds: FunnelTiming::Unspecified,
            },
        ],
        sampling: None,
    });
    assert_eq!(
        serde_json::to_value(&plain).unwrap(),
        json!({"steps": [
            {"index": 0, "label": "A", "persons": 8, "conversion_rate": 1.0, "drop_off": 0},
            {"index": 1, "label": "B", "persons": 0, "conversion_rate": null, "drop_off": 8},
        ]})
    );
    // Requested timing is present: a reached step carries seconds and an
    // unreached one carries an explicit null.
    let timed = QueryResult::Funnels(FunnelsResult {
        steps: vec![FunnelStepResult {
            index: 0,
            label: "A".into(),
            persons: 1,
            conversion_rate: Some(1.0),
            drop_off: 0,
            breakdown: None,
            breakdown_label: None,
            average_time_seconds: FunnelTiming::Seconds(0.0),
            median_time_seconds: FunnelTiming::Seconds(0.0),
        }],
        sampling: None,
    });
    assert_eq!(
        serde_json::to_value(&timed).unwrap(),
        json!({"steps": [{
            "index": 0, "label": "A", "persons": 1, "conversion_rate": 1.0,
            "drop_off": 0, "average_time_seconds": 0.0, "median_time_seconds": 0.0,
        }]})
    );
    let missing = serde_json::to_value(QueryResult::Funnels(FunnelsResult {
        steps: vec![FunnelStepResult {
            index: 1,
            label: "B".into(),
            persons: 0,
            conversion_rate: None,
            drop_off: 1,
            breakdown: None,
            breakdown_label: None,
            average_time_seconds: FunnelTiming::Missing,
            median_time_seconds: FunnelTiming::Missing,
        }],
        sampling: None,
    }))
    .unwrap();
    assert_eq!(missing["steps"][0]["average_time_seconds"], json!(null));
    assert_eq!(missing["steps"][0]["median_time_seconds"], json!(null));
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

async fn run(input: &Insight, project: &str, reader: &ProjectReadCapability) -> FunnelsResult {
    let compiled = compile(input, context(project)).unwrap();
    match compiled.execute(reader).await.unwrap() {
        QueryResult::Funnels(result) => result,
        other => panic!("expected funnels, got {other:?}"),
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
    let _services = SERVICES.lock().await;
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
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
        seeded(
            &m,
            "merge-anon",
            110,
            "A",
            0,
            &json!({"plan": "paid"}),
            &json!({"plan": "paid"}),
        ),
        seeded(
            &m,
            "merge-anon",
            111,
            "B",
            10,
            &json!({"plan": "paid"}),
            &json!({"plan": "paid"}),
        ),
        seeded(
            &m,
            "merge-identified",
            112,
            "C",
            20,
            &json!({"plan": "paid"}),
            &json!({"plan": "paid"}),
        ),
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

    // The detailed path groups by the same dictionary identity: the merged
    // person is one entrant, attributed by the entry event's plan.
    let merged_breakdown = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"breakdown": {"by": "event", "key": "plan"}}),
    );
    let merged = run(&merged_breakdown, &m, &reader_m).await;
    let groups = grouped(&merged);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [1, 1, 1]
    );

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

// ---------------------------------------------------------------------------
// Options: exclusions, hold constant, breakdown, timing and definitions
// ---------------------------------------------------------------------------

fn event_steps(names: &[&str]) -> serde_json::Value {
    json!(
        names
            .iter()
            .map(|name| json!({"source": "event", "name": name}))
            .collect::<Vec<_>>()
    )
}

fn funnel_document(
    steps: serde_json::Value,
    order: &str,
    count: u32,
    unit: &str,
    since: &str,
    until: &str,
    options: serde_json::Value,
) -> Insight {
    let mut insight = json!({
        "kind": "funnels",
        "steps": steps,
        "order": order,
        "conversion_window": {"count": count, "unit": unit},
    });
    let mut document = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": since, "until": until},
        "interval": "day",
    });
    if let Some(options) = options.as_object() {
        for (key, value) in options {
            if key == "limit" {
                document[key] = value.clone();
            } else {
                insight[key] = value.clone();
            }
        }
    }
    document["insight"] = insight;
    serde_json::from_value(document).unwrap()
}

fn seeded(
    project: &str,
    person: &str,
    id: u128,
    name: &str,
    offset: i64,
    properties: &serde_json::Value,
    person_properties: &serde_json::Value,
) -> Seed {
    let mut row = event(project, person, id, name, offset);
    row.properties = properties.to_string();
    row.person_properties = person_properties.to_string();
    row
}

fn definitions(documents: &[(&str, serde_json::Value)]) -> Definitions {
    let mut definitions = Definitions::default();
    for (name, document) in documents {
        let document: DefinitionDocument = serde_json::from_value(document.clone()).unwrap();
        definitions = definitions.with(*name, document).unwrap();
    }
    definitions
}

async fn run_with(
    input: &Insight,
    project: &str,
    reader: &ProjectReadCapability,
    definitions: &Definitions,
) -> FunnelsResult {
    let compiled = compile_with(input, context(project), definitions).unwrap();
    match compiled.execute(reader).await.unwrap() {
        QueryResult::Funnels(result) => result,
        other => panic!("expected funnel result, got {other:?}"),
    }
}

/// One entry per breakdown dimension, each holding every step's persons.
fn grouped(result: &FunnelsResult) -> Vec<(BreakdownDimension, Vec<u64>)> {
    let mut groups: Vec<(BreakdownDimension, Vec<u64>)> = Vec::new();
    for step in &result.steps {
        if step.index == 0 {
            groups.push((
                step.breakdown.clone().expect("breakdown dimension"),
                Vec::new(),
            ));
        }
        groups.last_mut().unwrap().1.push(step.persons);
    }
    groups
}

fn group_for<'a>(
    groups: &'a [(BreakdownDimension, Vec<u64>)],
    dimension: &BreakdownDimension,
) -> &'a [u64] {
    &groups
        .iter()
        .find(|(current, _)| current == dimension)
        .unwrap_or_else(|| panic!("missing dimension {dimension:?}"))
        .1
}

fn close(actual: FunnelTiming, expected: f64) {
    let actual = actual.seconds().expect("timing present");
    assert!(
        (actual - expected).abs() < 1e-9,
        "expected {expected}, got {actual}"
    );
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
    // `migrate` takes the control plane since R11, and the clippy gate compiles
    // this target. Resolve it the way the other migrate call in this file does.
    let control = support::migration_control().await?;
    turmeric_store::migrate(&admin, &control).await.unwrap();
    Some((url, admin))
}

#[tokio::test]
async fn real_clickhouse_funnel_breakdown_timing_topn_isolation() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (opt, reader_opt) = provision(&admin, &url, "funnel-opt").await;
    let (iso, reader_iso) = provision(&admin, &url, "funnel-iso").await;
    let free = json!({"plan": "free"});
    let paid = json!({"plan": "paid"});
    let trial = json!({"plan": "trial"});
    let none = json!({});
    let free_person = json!({"plan": "free"});
    let paid_person = json!({"plan": "paid"});
    let trial_person = json!({"plan": "trial"});
    let rows = vec![
        seeded(&opt, "c1", 1, "A", 0, &free, &free_person),
        seeded(&opt, "c1", 2, "B", 10, &free, &free_person),
        seeded(&opt, "c1", 3, "C", 20, &free, &free_person),
        // c2's entry is paid and its latest profile is paid; an earlier
        // profile says free, so the latest snapshot must win.
        seeded(&opt, "c2", 11, "A", 0, &paid, &free_person),
        seeded(&opt, "c2", 12, "B", 20, &paid, &paid_person),
        seeded(&opt, "c2", 13, "C", 59, &paid, &paid_person),
        seeded(&opt, "c3", 21, "A", 0, &free, &free_person),
        seeded(&opt, "c3", 22, "B", 30, &free, &free_person),
        seeded(&opt, "c3", 23, "C", 40, &free, &free_person),
        seeded(&opt, "c4", 31, "A", 0, &paid, &paid_person),
        seeded(&opt, "c4", 32, "B", 40, &paid, &paid_person),
        seeded(&opt, "c5", 41, "A", 0, &trial, &trial_person),
        seeded(&opt, "c5", 42, "B", 5, &trial, &trial_person),
        seeded(&opt, "c5", 43, "C", 10, &trial, &trial_person),
        seeded(&opt, "c6", 51, "A", 0, &none, &none),
        seeded(&opt, "c6", 52, "B", 5, &none, &none),
        seeded(&opt, "c6", 53, "C", 10, &none, &none),
        seeded(&iso, "i1", 61, "A", 0, &paid, &paid_person),
        seeded(&iso, "i1", 62, "B", 10, &paid, &paid_person),
        seeded(&iso, "i1", 63, "C", 20, &paid, &paid_person),
    ];
    seed(&admin, &rows).await;

    // Timing: all six entrants reach B; five reach C. Elapsed seconds are
    // [10, 20, 30, 40, 5, 5] for B and [20, 59, 40, 10, 10] for C.
    let timing = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let timed = run(&timing, &opt, &reader_opt).await;
    assert_eq!(persons(&timed), [6, 6, 5]);
    close(timed.steps[0].average_time_seconds, 0.0);
    close(timed.steps[0].median_time_seconds, 0.0);
    close(timed.steps[1].average_time_seconds, 110.0 / 6.0);
    close(timed.steps[1].median_time_seconds, 15.0);
    close(timed.steps[2].average_time_seconds, 139.0 / 5.0);
    close(timed.steps[2].median_time_seconds, 20.0);

    // Unordered measures from the earliest matched occurrence. Every step of
    // this fixture is inside one window from A, so counts and timing agree.
    let unordered = funnel_document(
        event_steps(&["A", "B", "C"]),
        "unordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let unordered = run(&unordered, &opt, &reader_opt).await;
    assert_eq!(persons(&unordered), [6, 6, 5]);
    close(unordered.steps[1].median_time_seconds, 15.0);
    close(unordered.steps[2].median_time_seconds, 20.0);

    // Top-2 event breakdown, remainder folded into `other`; entrant counts
    // conserve at every step.
    let by_event_input = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "breakdown": {"by": "event", "key": "plan"},
            "limit": {"n": 2, "other": "other"},
            "time_to_convert": true,
        }),
    );
    let by_event = run(&by_event_input, &opt, &reader_opt).await;
    let groups = grouped(&by_event);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("free")
            }
        ),
        [2, 2, 2]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [2, 2, 1]
    );
    assert_eq!(group_for(&groups, &BreakdownDimension::Other), [2, 2, 2]);
    for step in 0..3 {
        let total: u64 = groups.iter().map(|(_, counts)| counts[step]).sum();
        assert_eq!(
            total,
            [6, 6, 5][step],
            "step {step} conserves entrant counts"
        );
    }
    let paid_steps: Vec<_> = by_event
        .steps
        .iter()
        .filter(|step| {
            step.breakdown
                == Some(BreakdownDimension::Value {
                    value: json!("paid"),
                })
        })
        .collect();
    assert_eq!(paid_steps[0].conversion_rate, Some(1.0));
    assert_eq!(paid_steps[2].conversion_rate, Some(0.5));
    assert_eq!(paid_steps[2].drop_off, 1);
    assert_eq!(paid_steps[0].drop_off, 0);

    // Person breakdown reads the latest nonempty profile per resolved
    // identity, so c2 is paid despite its older free snapshot.
    let by_person = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "breakdown": {"by": "person", "key": "plan"},
            "limit": {"n": 2, "other": "other"},
        }),
    );
    let by_person = run(&by_person, &opt, &reader_opt).await;
    let groups = grouped(&by_person);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("free")
            }
        ),
        [2, 2, 2]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [2, 2, 1]
    );
    assert_eq!(group_for(&groups, &BreakdownDimension::Other), [2, 2, 2]);

    // Project isolation: the same breakdown sees only the other project.
    let isolated = run(&by_event_input, &iso, &reader_iso).await;
    let groups = grouped(&isolated);
    assert_eq!(groups.len(), 1);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [1, 1, 1]
    );

    // Zero entrants keep every count zero, every rate null, every drop-off
    // zero, and omit a dimension nobody was attributed to.
    let empty = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        "2020-01-01T00:00:00Z",
        "2020-01-02T00:00:00Z",
        json!({"breakdown": {"by": "event", "key": "plan"}, "time_to_convert": true}),
    );
    let empty = run(&empty, &opt, &reader_opt).await;
    assert_eq!(persons(&empty), [0, 0, 0]);
    assert!(
        empty
            .steps
            .iter()
            .all(|step| step.conversion_rate.is_none())
    );
    assert!(empty.steps.iter().all(|step| step.drop_off == 0));
    assert!(empty.steps.iter().all(|step| {
        step.breakdown.is_none()
            && step.average_time_seconds == FunnelTiming::Missing
            && step.median_time_seconds == FunnelTiming::Missing
    }));
}

#[tokio::test]
async fn real_clickhouse_funnel_exclusions_all_modes() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-excl").await;
    let none = json!({});
    let rows = vec![
        seeded(&project, "clean", 1, "A", 0, &none, &none),
        seeded(&project, "clean", 2, "B", 10, &none, &none),
        seeded(&project, "clean", 3, "C", 20, &none, &none),
        seeded(&project, "gap1", 11, "A", 0, &none, &none),
        seeded(&project, "gap1", 12, "X", 5, &none, &none),
        seeded(&project, "gap1", 13, "B", 10, &none, &none),
        seeded(&project, "gap1", 14, "C", 20, &none, &none),
        seeded(&project, "gap2", 21, "A", 0, &none, &none),
        seeded(&project, "gap2", 22, "B", 10, &none, &none),
        seeded(&project, "gap2", 23, "X", 15, &none, &none),
        seeded(&project, "gap2", 24, "C", 20, &none, &none),
        // The exclusion shares B's whole second, so it is not strictly after
        // the matched step and cannot drop the conversion.
        seeded(&project, "edge", 31, "A", 0, &none, &none),
        seeded(&project, "edge", 32, "B", 10, &none, &none),
        seeded(&project, "edge", 33, "X", 10, &none, &none),
        seeded(&project, "edge", 34, "C", 20, &none, &none),
        // After the last step and before the entry, neither gap applies.
        seeded(&project, "after", 41, "A", 0, &none, &none),
        seeded(&project, "after", 42, "B", 10, &none, &none),
        seeded(&project, "after", 43, "C", 20, &none, &none),
        seeded(&project, "after", 44, "X", 30, &none, &none),
        seeded(&project, "before", 51, "X", 0, &none, &none),
        seeded(&project, "before", 52, "A", 10, &none, &none),
        seeded(&project, "before", 53, "B", 20, &none, &none),
        seeded(&project, "before", 54, "C", 30, &none, &none),
        // Both gaps excluded: the earliest break wins.
        seeded(&project, "both", 61, "A", 0, &none, &none),
        seeded(&project, "both", 62, "X", 5, &none, &none),
        seeded(&project, "both", 63, "B", 10, &none, &none),
        seeded(&project, "both", 64, "Y", 15, &none, &none),
        seeded(&project, "both", 65, "C", 20, &none, &none),
        seeded(&project, "only_a", 71, "A", 0, &none, &none),
        seeded(&project, "outside", 81, "A", 0, &none, &none),
        seeded(&project, "outside", 82, "B", 10, &none, &none),
        seeded(&project, "outside", 83, "C", 20, &none, &none),
        seeded(&project, "outside", 84, "X", 100, &none, &none),
    ];
    seed(&admin, &rows).await;
    let exclusions = json!([
        {"step": {"source": "event", "name": "X"}, "after_step": 1},
        {"step": {"source": "event", "name": "X"}, "after_step": 2},
    ]);
    let plain = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    assert_eq!(persons(&run(&plain, &project, &reader).await), [9, 8, 8]);
    for (order, expected) in [
        ("ordered", [9_u64, 6, 5]),
        ("unordered", [9, 6, 5]),
        // A same-second unrelated event interrupts strict matching, so `edge`
        // stops at the entry step even though its X shares B's second.
        ("strict", [9, 5, 4]),
    ] {
        let input = funnel_document(
            event_steps(&["A", "B", "C"]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"exclusions": exclusions}),
        );
        assert_eq!(
            persons(&run(&input, &project, &reader).await),
            expected,
            "{order}"
        );
    }
    // Strict mode already refuses an interrupted chain, so exclusions change
    // nothing there; the same fixture without them must agree.
    let strict_plain = funnel_document(
        event_steps(&["A", "B", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    assert_eq!(
        persons(&run(&strict_plain, &project, &reader).await),
        [9, 5, 4]
    );

    // Every physical source in the option SQL is guarded or parenthesized.
    for order in ["ordered", "unordered", "strict"] {
        let input = funnel_document(
            event_steps(&["A", "B", "C"]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({
                "exclusions": exclusions,
                "hold_constant": {"source": "event", "key": "acct"},
                "breakdown": {"by": "person", "key": "plan"},
                "time_to_convert": true,
                "limit": {"n": 2, "other": "other"},
            }),
        );
        let compiled = compile(&input, context(&project)).unwrap();
        let sql = compiled.sql();
        assert_eq!(
            sql.matches("FROM turmeric.events").count(),
            sql.matches("FROM turmeric.events WHERE project_id = {project:String}")
                .count(),
            "{order}"
        );
        for (offset, _) in sql.match_indices("FROM ") {
            let rest = &sql[offset + "FROM ".len()..];
            assert!(from_is_guarded(rest), "{order}: {sql}");
        }
    }
}

#[tokio::test]
async fn real_clickhouse_funnel_hold_constant_typed_values() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-hold").await;
    let one = json!({"acct": 1});
    let two = json!({"acct": 2});
    let text = json!({"acct": "1"});
    let float = json!({"acct": 1.0});
    let empty = json!({});
    let null = json!({"acct": null});
    let rows = vec![
        seeded(&project, "clean", 1, "A", 0, &one, &empty),
        seeded(&project, "clean", 2, "B", 10, &one, &empty),
        seeded(&project, "clean", 3, "C", 20, &one, &empty),
        seeded(&project, "diff", 11, "A", 0, &one, &empty),
        seeded(&project, "diff", 12, "B", 10, &two, &empty),
        seeded(&project, "diff", 13, "C", 20, &two, &empty),
        seeded(&project, "mid_missing", 21, "A", 0, &one, &empty),
        seeded(&project, "mid_missing", 22, "B", 10, &empty, &empty),
        seeded(&project, "mid_missing", 23, "C", 20, &one, &empty),
        seeded(&project, "entry_missing", 31, "A", 0, &empty, &empty),
        seeded(&project, "entry_missing", 32, "B", 10, &one, &empty),
        seeded(&project, "entry_missing", 33, "C", 20, &one, &empty),
        seeded(&project, "nulls", 41, "A", 0, &null, &empty),
        seeded(&project, "nulls", 42, "B", 10, &null, &empty),
        seeded(&project, "nulls", 43, "C", 20, &null, &empty),
        // A JSON string "1" is not the number 1.
        seeded(&project, "typed", 51, "A", 0, &one, &empty),
        seeded(&project, "typed", 52, "B", 10, &text, &empty),
        seeded(&project, "typed", 53, "C", 20, &text, &empty),
        seeded(&project, "no_b", 61, "A", 0, &one, &empty),
        // JSON numbers compare numerically: 1 and 1.0 are one held value.
        seeded(&project, "numeric", 71, "A", 0, &one, &empty),
        seeded(&project, "numeric", 72, "B", 10, &float, &empty),
        seeded(&project, "numeric", 73, "C", 20, &float, &empty),
    ];
    seed(&admin, &rows).await;
    for order in ["ordered", "unordered", "strict"] {
        let input = funnel_document(
            event_steps(&["A", "B", "C"]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"hold_constant": {"source": "event", "key": "acct"}}),
        );
        assert_eq!(
            persons(&run(&input, &project, &reader).await),
            [6, 2, 2],
            "{order}"
        );
    }
    // With a breakdown the entrant is attributed by the entry event's value;
    // the held constant keeps whole funnels together.
    let input = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "hold_constant": {"source": "event", "key": "acct"},
            "breakdown": {"by": "event", "key": "acct"},
        }),
    );
    let result = run(&input, &project, &reader).await;
    let groups = grouped(&result);
    assert_eq!(
        group_for(&groups, &BreakdownDimension::Value { value: json!(1) }),
        [6, 2, 2]
    );
}
/// The winning attempt is the one that actually completes: a stale earlier
/// entry must not supply the entry time, the held value, the breakdown
/// dimension or a gap boundary. Equal-second steps convert in step order
/// (the canonical whole-second, step-index, UUID order), so their timing is
/// zero and an event sharing that second is not strictly inside a gap.
#[tokio::test]
async fn real_clickhouse_funnel_winning_attempt_boundaries() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-attempt").await;
    let first = json!({"acct": "first", "plan": "free"});
    let second = json!({"acct": "second", "plan": "paid"});
    let one = json!({"acct": "one", "plan": "free"});
    let tie = json!({"acct": "tie", "plan": "paid"});
    let late = json!({"acct": "late", "plan": "paid"});
    let none = json!({});
    let rows = vec![
        // The first entry is abandoned; the second attempt converts.
        seeded(&project, "stale", 1, "A", 0, &first, &none),
        seeded(&project, "stale", 2, "X", 5, &none, &none),
        seeded(&project, "stale", 3, "A", 50, &second, &none),
        seeded(&project, "stale", 4, "B", 60, &second, &none),
        seeded(&project, "stale", 5, "C", 70, &second, &none),
        // The exclusion sits inside the winning gap.
        seeded(&project, "gap", 11, "A", 0, &one, &none),
        seeded(&project, "gap", 12, "A", 50, &one, &none),
        seeded(&project, "gap", 13, "X", 55, &none, &none),
        seeded(&project, "gap", 14, "B", 60, &one, &none),
        seeded(&project, "gap", 15, "C", 70, &one, &none),
        // Equal-second steps in reverse UUID order still convert in step
        // order; X shares that second and is not strictly inside a gap.
        seeded(&project, "tie", 21, "C", 600, &tie, &none),
        seeded(&project, "tie", 22, "X", 600, &none, &none),
        seeded(&project, "tie", 23, "B", 600, &tie, &none),
        seeded(&project, "tie", 24, "A", 600, &tie, &none),
        // A stale entry followed by a converting attempt: timing measures 50
        // seconds, not 100 from the abandoned entry.
        seeded(&project, "late", 31, "A", 900, &late, &none),
        seeded(&project, "late", 32, "A", 950, &late, &none),
        seeded(&project, "late", 33, "B", 1000, &late, &none),
    ];
    seed(&admin, &rows).await;

    let plain = |order: &str| {
        funnel_document(
            event_steps(&["A", "B", "C"]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({}),
        )
    };
    assert_eq!(
        persons(&run(&plain("ordered"), &project, &reader).await),
        [4, 4, 3]
    );
    assert_eq!(
        persons(&run(&plain("unordered"), &project, &reader).await),
        [4, 4, 3]
    );
    assert_eq!(
        persons(&run(&plain("strict"), &project, &reader).await),
        [4, 3, 2]
    );

    // Timing reads the winning chain: stale 10/20, gap 10/20, tie 0/0 and
    // late 50 for step 2 (not 100 from the abandoned entry at 900).
    let timing = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let timed = run(&timing, &project, &reader).await;
    assert_eq!(persons(&timed), [4, 4, 3]);
    close(timed.steps[0].average_time_seconds, 0.0);
    close(timed.steps[0].median_time_seconds, 0.0);
    close(timed.steps[1].average_time_seconds, 70.0 / 4.0);
    close(timed.steps[1].median_time_seconds, 10.0);
    close(timed.steps[2].average_time_seconds, 40.0 / 3.0);
    close(timed.steps[2].median_time_seconds, 20.0);

    // The winning attempt's held values, not the abandoned entry's, decide
    // whether the chain holds.
    let held = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"hold_constant": {"source": "event", "key": "acct"}}),
    );
    assert_eq!(persons(&run(&held, &project, &reader).await), [4, 4, 3]);

    // The stale X before the winning entry and the tie-second X are outside
    // every gap; only `gap`'s X inside the winning gap drops a conversion.
    let excluded = |order: &str| {
        funnel_document(
            event_steps(&["A", "B", "C"]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"exclusions": [
                {"step": {"source": "event", "name": "X"}, "after_step": 1}
            ]}),
        )
    };
    assert_eq!(
        persons(&run(&excluded("ordered"), &project, &reader).await),
        [4, 3, 2]
    );
    // Unordered reads the same gaps from its earliest matched occurrences;
    // the tie-second chain converts because its matched occurrences share one
    // second inside the window.
    assert_eq!(
        persons(&run(&excluded("unordered"), &project, &reader).await),
        [4, 3, 2]
    );
    // Strict already stops at every intervening event, so the exclusion does
    // not change its counts.
    assert_eq!(
        persons(&run(&excluded("strict"), &project, &reader).await),
        [4, 3, 2]
    );

    // The entrant is attributed by the winning entry event's value.
    let by_plan = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"breakdown": {"by": "event", "key": "plan"}}),
    );
    let groups = grouped(&run(&by_plan, &project, &reader).await);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [3, 3, 2]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("free")
            }
        ),
        [1, 1, 1]
    );

    // Strict attributes the winning attempt partition's entry event; the
    // abandoned stale entry and the pre-entry X must not change it.
    let strict_by_plan = funnel_document(
        event_steps(&["A", "B", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"breakdown": {"by": "event", "key": "plan"}}),
    );
    let groups = grouped(&run(&strict_by_plan, &project, &reader).await);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [3, 3, 2]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("free")
            }
        ),
        [1, 0, 0]
    );

    // An option never changes who converted in any mode.
    for order in ["ordered", "unordered", "strict"] {
        let plain = run(&plain(order), &project, &reader).await;
        let timed = run(
            &funnel_document(
                event_steps(&["A", "B", "C"]),
                order,
                1,
                "minute",
                SINCE,
                UNTIL,
                json!({"time_to_convert": true}),
            ),
            &project,
            &reader,
        )
        .await;
        assert_eq!(persons(&plain), persons(&timed), "{order}");
    }
}

#[tokio::test]
async fn real_clickhouse_funnel_definitions_and_derived_properties() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (derived_project, derived_reader) = provision(&admin, &url, "funnel-derived").await;
    let (virtual_project, virtual_reader) = provision(&admin, &url, "funnel-virtual").await;
    let none = json!({});
    let rows = vec![
        // Derived rule lowercases plan: Free/free/FREE all hold.
        seeded(
            &derived_project,
            "ok",
            1,
            "A",
            0,
            &json!({"plan": "Free"}),
            &none,
        ),
        seeded(
            &derived_project,
            "ok",
            2,
            "B",
            10,
            &json!({"plan": "free"}),
            &none,
        ),
        seeded(
            &derived_project,
            "ok",
            3,
            "C",
            20,
            &json!({"plan": "FREE"}),
            &none,
        ),
        // Entry is Paid, so the derived value changes at step 2.
        seeded(
            &derived_project,
            "diff",
            11,
            "A",
            0,
            &json!({"plan": "Paid"}),
            &none,
        ),
        seeded(
            &derived_project,
            "diff",
            12,
            "B",
            10,
            &json!({"plan": "free"}),
            &none,
        ),
        seeded(
            &derived_project,
            "diff",
            13,
            "C",
            20,
            &json!({"plan": "Paid"}),
            &none,
        ),
        seeded(&virtual_project, "clean", 21, "A", 0, &none, &none),
        seeded(&virtual_project, "clean", 22, "B", 10, &none, &none),
        seeded(&virtual_project, "clean", 23, "C", 20, &none, &none),
        seeded(&virtual_project, "abandon", 31, "A", 0, &none, &none),
        seeded(&virtual_project, "abandon", 32, "B", 10, &none, &none),
        seeded(&virtual_project, "abandon", 33, "X", 15, &none, &none),
        seeded(&virtual_project, "abandon", 34, "C", 20, &none, &none),
        // An intervening X is allowed by ordered funnels; the exclusion only
        // names the gap after the last step.
        seeded(&virtual_project, "interrupt", 41, "A", 0, &none, &none),
        seeded(&virtual_project, "interrupt", 42, "X", 5, &none, &none),
        seeded(&virtual_project, "interrupt", 43, "B", 10, &none, &none),
        seeded(&virtual_project, "interrupt", 44, "C", 20, &none, &none),
    ];
    seed(&admin, &rows).await;

    let derived = definitions(&[(
        "plan_lc",
        json!({"expression": {
            "op": "lower",
            "value": {"op": "property", "property": {"source": "event", "key": "plan"}, "value_type": "string"}
        }}),
    )]);
    let held = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"hold_constant": {"source": "event", "key": "derived:plan_lc"}}),
    );
    assert_eq!(
        persons(&run_with(&held, &derived_project, &derived_reader, &derived).await),
        [2, 1, 1]
    );
    let by_derived = funnel_document(
        event_steps(&["A", "B", "C"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "hold_constant": {"source": "event", "key": "derived:plan_lc"},
            "breakdown": {"by": "event", "key": "derived:plan_lc"},
        }),
    );
    let result = run_with(&by_derived, &derived_project, &derived_reader, &derived).await;
    let groups = grouped(&result);
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("free")
            }
        ),
        [1, 1, 1]
    );
    // The held constant breaks at step 2 for `diff`, so it never reaches it.
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("paid")
            }
        ),
        [1, 0, 0]
    );

    let virtual_definitions = definitions(&[
        ("signup", json!({"matchers": [{"event": "A"}]})),
        ("checkout", json!({"matchers": [{"event": "B"}]})),
        ("abandon", json!({"matchers": [{"event": "X"}]})),
    ]);
    let virtual_steps = json!([
        {"source": "virtual_event", "name": "signup"},
        {"source": "action", "name": "checkout"},
        {"source": "event", "name": "C"},
    ]);
    let with_exclusion = funnel_document(
        virtual_steps.clone(),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "virtual_event", "name": "abandon"}, "after_step": 2}
        ]}),
    );
    assert_eq!(
        persons(
            &run_with(
                &with_exclusion,
                &virtual_project,
                &virtual_reader,
                &virtual_definitions
            )
            .await
        ),
        [3, 3, 2]
    );

    // A missing definition is a typed error, not a zero-filled funnel.
    let unknown = funnel_document(
        json!([
            {"source": "virtual_event", "name": "nope"},
            {"source": "event", "name": "B"},
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    let compiled = compile_with(&unknown, context(&virtual_project), &virtual_definitions);
    assert!(matches!(
        compiled,
        Err(InsightError::UnknownDefinition { name, .. }) if name == "nope"
    ));
}

#[tokio::test]
async fn real_clickhouse_funnel_filtered_definition_steps() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-filtered-def").await;
    let paid = json!({"plan": "paid"});
    let free = json!({"plan": "free"});
    let paid_person = json!({"plan": "paid"});
    let rows = vec![
        seeded(&project, "p1", 1, "A", 0, &paid, &paid_person),
        seeded(&project, "p1", 2, "B", 10, &paid, &paid_person),
        seeded(&project, "p1", 3, "C", 20, &paid, &paid_person),
        seeded(&project, "p2", 11, "A", 0, &free, &paid_person),
        seeded(&project, "p2", 12, "B", 10, &paid, &paid_person),
        seeded(&project, "p2", 13, "C", 20, &paid, &paid_person),
    ];
    seed(&admin, &rows).await;
    let definitions = definitions(&[
        (
            "paid_signup",
            json!({"matchers": [{"event": "A", "filters": [
                {"source": "event", "key": "plan", "operator": "is",
                 "values": [{"type": "string", "value": "paid"}]}
            ]}]}),
        ),
        (
            "paid_click",
            json!({"matchers": [{"event": "B", "filters": [
                {"source": "person", "key": "plan", "operator": "is",
                 "values": [{"type": "string", "value": "paid"}]}
            ]}]}),
        ),
    ]);
    // Filtered event matchers read `properties`; filtered person matchers read
    // `distinct_id` through the identity expression. Both plain paths and the
    // detailed unordered scan must keep those columns.
    for order in ["ordered", "unordered"] {
        let signup = funnel_document(
            json!([
                {"source": "virtual_event", "name": "paid_signup"},
                {"source": "event", "name": "B"}
            ]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({}),
        );
        assert_eq!(
            persons(&run_with(&signup, &project, &reader, &definitions).await),
            [1, 1],
            "{order} signup"
        );
        let click = funnel_document(
            json!([
                {"source": "virtual_event", "name": "paid_click"},
                {"source": "event", "name": "C"}
            ]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"time_to_convert": true}),
        );
        assert_eq!(
            persons(&run_with(&click, &project, &reader, &definitions).await),
            [2, 2],
            "{order} click"
        );
    }
}

/// An unordered step re-evaluates its matcher after the scan's explicit
/// column list. An allowlisted `$pathname` predicate therefore needs the
/// stored column in that projection, and the same stored value attributes
/// the entrant breakdown. `/pricing` matches both steps; `/docs` enters and
/// stops at the priced step.
#[tokio::test]
async fn real_clickhouse_funnel_unordered_materialized_matcher() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-unordered-prop").await;
    let none = json!({});
    let rows = vec![
        seeded(
            &project,
            "priced",
            1,
            "visit",
            0,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
        seeded(
            &project,
            "priced",
            2,
            "buy",
            10,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
        seeded(
            &project,
            "other",
            3,
            "visit",
            0,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
        seeded(
            &project,
            "other",
            4,
            "buy",
            10,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
    ];
    seed(&admin, &rows).await;
    let definitions = definitions(&[(
        "priced",
        json!({"matchers": [{"event": "buy", "filters": [
            {"source": "event", "key": "$pathname", "operator": "is",
             "values": [{"type": "string", "value": "/pricing"}]}
        ]}]}),
    )]);
    let input = funnel_document(
        json!([
            {"source": "event", "name": "visit"},
            {"source": "virtual_event", "name": "priced"}
        ]),
        "unordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "time_to_convert": true,
            "breakdown": {"by": "event", "key": "$pathname"},
        }),
    );
    let result = run_with(&input, &project, &reader, &definitions).await;
    let groups = grouped(&result);
    for (pathname, expected) in [("/pricing", [1_u64, 1]), ("/docs", [1, 0])] {
        assert_eq!(
            group_for(
                &groups,
                &BreakdownDimension::Value {
                    value: json!(pathname)
                }
            ),
            expected,
            "{pathname}"
        );
    }
    let converted = result
        .steps
        .iter()
        .find(|step| {
            step.index == 1
                && step.breakdown
                    == Some(BreakdownDimension::Value {
                        value: json!("/pricing"),
                    })
        })
        .expect("priced step 2");
    close(converted.average_time_seconds, 10.0);
}

/// Item 185's guarded leaf names the projected `prop_*` columns. A virtual
/// matcher, a held constant and an event breakdown that read `$pathname` must
/// use that stored value, not JSON the writer never put in `properties`.
#[tokio::test]
async fn real_clickhouse_funnel_unordered_materialized_property() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-materialized").await;
    let none = json!({});
    let rows = vec![
        seeded(
            &project,
            "same",
            1,
            "visit",
            0,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
        seeded(
            &project,
            "same",
            2,
            "buy",
            10,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
        // The virtual matcher reads the buy's stored pathname, not the visit's.
        seeded(
            &project,
            "diff",
            3,
            "visit",
            0,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
        seeded(
            &project,
            "diff",
            4,
            "buy",
            10,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
        seeded(
            &project,
            "docs",
            5,
            "visit",
            0,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
        seeded(
            &project,
            "docs",
            6,
            "buy",
            10,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
        // The matching second step carries a different value from the entry,
        // so a held `$pathname` cuts this chain to step 1.
        seeded(
            &project,
            "switch",
            7,
            "visit",
            0,
            &json!({"$pathname": "/docs"}),
            &none,
        ),
        seeded(
            &project,
            "switch",
            8,
            "buy",
            10,
            &json!({"$pathname": "/pricing"}),
            &none,
        ),
    ];
    seed(&admin, &rows).await;
    let definitions = definitions(&[(
        "priced",
        json!({"matchers": [{"event": "buy", "filters": [
            {"source": "event", "key": "$pathname", "operator": "is",
             "values": [{"type": "string", "value": "/pricing"}]}
        ]}]}),
    )]);
    let steps = json!([
        {"source": "event", "name": "visit"},
        {"source": "virtual_event", "name": "priced"},
    ]);
    let input = |options: serde_json::Value| {
        funnel_document(
            steps.clone(),
            "unordered",
            1,
            "minute",
            SINCE,
            UNTIL,
            options,
        )
    };
    assert_eq!(
        persons(&run_with(&input(json!({})), &project, &reader, &definitions).await),
        [4, 2]
    );
    let held = run_with(
        &input(json!({"hold_constant": {"source": "event", "key": "$pathname"}})),
        &project,
        &reader,
        &definitions,
    )
    .await;
    assert_eq!(persons(&held), [4, 1]);
    // `switch` converts without the hold, so its entry is /docs; `same` is
    // the only /pricing entrant that reaches the virtual step.
    let groups = grouped(
        &run_with(
            &input(json!({
                "hold_constant": {"source": "event", "key": "$pathname"},
                "breakdown": {"by": "event", "key": "$pathname"},
            })),
            &project,
            &reader,
            &definitions,
        )
        .await,
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("/pricing")
            }
        ),
        [2, 1]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("/docs")
            }
        ),
        [2, 0]
    );
}

#[tokio::test]
async fn real_clickhouse_funnel_disjoint_filtered_exclusion() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-filtered-excl").await;
    let paid = json!({"plan": "paid"});
    let free = json!({"plan": "free"});
    let none = json!({});
    let rows = vec![
        seeded(&project, "p1", 1, "A", 0, &paid, &none),
        seeded(&project, "p1", 2, "A", 5, &free, &none),
        seeded(&project, "p1", 3, "B", 10, &none, &none),
    ];
    seed(&admin, &rows).await;
    let matcher = |plan: &str| {
        json!({"matchers": [{"event": "A", "filters": [
            {"source": "event", "key": "plan", "operator": "is",
             "values": [{"type": "string", "value": plan}]}
        ]}]})
    };
    let definitions = definitions(&[("paid_a", matcher("paid")), ("free_a", matcher("free"))]);
    // Both predicates read raw event A, but their filters cannot match the
    // same occurrence. The free A between the paid entry and B drops the
    // conversion; the compiler must not reject the request as overlapping.
    let excluded = funnel_document(
        json!([
            {"source": "virtual_event", "name": "paid_a"},
            {"source": "event", "name": "B"}
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "virtual_event", "name": "free_a"}, "after_step": 1}
        ]}),
    );
    assert_eq!(
        persons(&run_with(&excluded, &project, &reader, &definitions).await),
        [1, 0]
    );
    let open = funnel_document(
        json!([
            {"source": "virtual_event", "name": "paid_a"},
            {"source": "event", "name": "B"}
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    assert_eq!(
        persons(&run_with(&open, &project, &reader, &definitions).await),
        [1, 1]
    );
}

#[tokio::test]
async fn real_clickhouse_strict_same_second_attempt_order() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-strict-second").await;
    let none = json!({});
    // Step 2's UUID sorts before step 1's at the same whole second. The
    // canonical order puts the step-index match first, so both steps convert.
    let rows = vec![
        seeded(&project, "p1", 2, "A", 0, &none, &none),
        seeded(&project, "p1", 1, "B", 0, &none, &none),
        // Two entry events in one second: the first attempt by canonical
        // order owns the entry dimension, and no winner field is mixed.
        seeded(&project, "p2", 3, "A", 0, &json!({"plan": "first"}), &none),
        seeded(&project, "p2", 4, "A", 0, &json!({"plan": "second"}), &none),
    ];
    seed(&admin, &rows).await;
    for timing in [false, true] {
        let input = funnel_document(
            event_steps(&["A", "B"]),
            "strict",
            1,
            "minute",
            SINCE,
            UNTIL,
            if timing {
                json!({"time_to_convert": true})
            } else {
                json!({})
            },
        );
        let result = run(&input, &project, &reader).await;
        assert_eq!(persons(&result), [2, 1], "timing {timing}");
        if timing {
            assert_eq!(
                result.steps[1].average_time_seconds,
                FunnelTiming::Seconds(0.0)
            );
            assert_eq!(
                result.steps[1].median_time_seconds,
                FunnelTiming::Seconds(0.0)
            );
        }
    }
    let attributed = funnel_document(
        event_steps(&["A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "breakdown": {"by": "event", "key": "plan"},
            "time_to_convert": true,
        }),
    );
    let result = run(&attributed, &project, &reader).await;
    let steps = grouped(&result);
    assert_eq!(
        group_for(
            &steps,
            &BreakdownDimension::Value {
                value: json!("first")
            }
        ),
        [1, 0],
        "canonical first entry"
    );
    assert!(
        steps.iter().all(|(dimension, _)| dimension
            != &BreakdownDimension::Value {
                value: json!("second")
            }),
        "later same-second entry must not win"
    );
}

/// Recurring and overlapping strict steps. One occurrence fills one position.
/// A failed attempt is followed by a later successful one; an unrelated event
/// and a repeated step that is not the expected step both break the chain.
/// The heavy history is one person, so the walk stays one array rather than
/// one candidate history per entry.
#[tokio::test]
async fn real_clickhouse_strict_recurring_and_overlapping_steps() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-strict-recur").await;
    let (other, other_reader) = provision(&admin, &url, "funnel-strict-recur-b").await;
    let none = json!({});
    let mut rows = vec![
        // [A, B, A, C]: the second A is the expected third step.
        seeded(&project, "abac", 1, "A", 0, &json!({"plan": "one"}), &none),
        seeded(&project, "abac", 2, "B", 10, &json!({"plan": "one"}), &none),
        seeded(&project, "abac", 3, "A", 20, &json!({"plan": "one"}), &none),
        seeded(&project, "abac", 4, "C", 30, &json!({"plan": "one"}), &none),
        // [A, A, B]: the repeated entry is the expected second step.
        seeded(&project, "aab", 11, "A", 0, &json!({"plan": "two"}), &none),
        seeded(&project, "aab", 12, "A", 10, &json!({"plan": "two"}), &none),
        seeded(&project, "aab", 13, "B", 20, &json!({"plan": "two"}), &none),
        // Failed [A, B], then a converting attempt. The abandoned entry must
        // not supply the timestamp or the breakdown.
        seeded(
            &project,
            "retry",
            21,
            "A",
            0,
            &json!({"plan": "stale", "acct": "old"}),
            &none,
        ),
        seeded(
            &project,
            "retry",
            22,
            "B",
            10,
            &json!({"plan": "stale", "acct": "old"}),
            &none,
        ),
        seeded(&project, "retry", 23, "X", 15, &none, &none),
        seeded(
            &project,
            "retry",
            24,
            "A",
            40,
            &json!({"plan": "fresh", "acct": "new"}),
            &none,
        ),
        seeded(
            &project,
            "retry",
            25,
            "B",
            50,
            &json!({"plan": "fresh", "acct": "new"}),
            &none,
        ),
        seeded(
            &project,
            "retry",
            26,
            "A",
            60,
            &json!({"plan": "fresh", "acct": "new"}),
            &none,
        ),
        seeded(
            &project,
            "retry",
            27,
            "C",
            70,
            &json!({"plan": "fresh", "acct": "new"}),
            &none,
        ),
        // [A, B, C, B, D] against [A, B, C, D] stops at C. The repeated B is
        // not the expected D, and the following D belongs to no open chain.
        seeded(&project, "back", 31, "A", 0, &none, &none),
        seeded(&project, "back", 32, "B", 1, &none, &none),
        seeded(&project, "back", 33, "C", 2, &none, &none),
        seeded(&project, "back", 34, "B", 3, &none, &none),
        seeded(&project, "back", 35, "D", 4, &none, &none),
        // A clean [A, B, C, D] converts. Together with `back` this is the
        // non-repeated regression: two entrants, one completion.
        seeded(&project, "clean", 41, "A", 0, &none, &none),
        seeded(&project, "clean", 42, "B", 1, &none, &none),
        seeded(&project, "clean", 43, "C", 2, &none, &none),
        seeded(&project, "clean", 44, "D", 3, &none, &none),
        // The repeated A is outside the 60s window, so the chain stops at B.
        seeded(&project, "window", 51, "A", 0, &none, &none),
        seeded(&project, "window", 52, "B", 10, &none, &none),
        seeded(&project, "window", 53, "A", 70, &none, &none),
        // 59s is inside the window. X sits between B and the later A, so that
        // A does not extend the chain that reached B.
        seeded(
            &project,
            "inside",
            61,
            "A",
            0,
            &json!({"acct": "held"}),
            &none,
        ),
        seeded(
            &project,
            "inside",
            62,
            "B",
            10,
            &json!({"acct": "held"}),
            &none,
        ),
        seeded(&project, "inside", 63, "X", 20, &none, &none),
        seeded(
            &project,
            "inside",
            64,
            "A",
            59,
            &json!({"acct": "held"}),
            &none,
        ),
        // Same second, reverse UUID: step order still converts A then A.
        seeded(&project, "tie", 72, "A", 0, &json!({"plan": "tie"}), &none),
        seeded(&project, "tie", 71, "A", 0, &json!({"plan": "tie"}), &none),
        // An intervening non-step between the two A's drops the repeat.
        seeded(&project, "gap", 81, "A", 0, &none, &none),
        seeded(&project, "gap", 82, "Z", 5, &none, &none),
        seeded(&project, "gap", 83, "A", 10, &none, &none),
        // Project B must stay invisible to the first reader.
        seeded(&other, "foreign", 91, "A", 0, &none, &none),
        seeded(&other, "foreign", 92, "B", 10, &none, &none),
        seeded(&other, "foreign", 93, "A", 20, &none, &none),
        seeded(&other, "foreign", 94, "C", 30, &none, &none),
    ];
    // One identity and 4,004 events, folded once. The first four rows convert.
    // The rest match no step, so they must not split that chain or add
    // another candidate history.
    for (index, name) in ["A", "B", "A", "C"].into_iter().enumerate() {
        rows.push(seeded(
            &project,
            "heavy",
            1_000 + index as u128,
            name,
            index as i64,
            &none,
            &none,
        ));
    }
    for index in 0..4_000_u128 {
        rows.push(seeded(
            &project,
            "heavy",
            2_000 + index,
            "X",
            10 + index as i64,
            &none,
            &none,
        ));
    }
    seed(&admin, &rows).await;

    let recur = funnel_document(
        event_steps(&["A", "B", "A", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true, "breakdown": {"by": "event", "key": "plan"}}),
    );
    let result = run(&recur, &project, &reader).await;
    let groups = grouped(&result);
    // abac and retry finish under their own plan. heavy finishes too and is
    // the missing-plan conversion. back, clean, window and inside reach B.
    // aab restarts on its second A and reaches B. tie and gap stop at entry.
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("one")
            }
        ),
        [1, 1, 1, 1]
    );
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("fresh")
            }
        ),
        [1, 1, 1, 1]
    );
    assert_eq!(
        group_for(&groups, &BreakdownDimension::Missing),
        [6, 5, 1, 1]
    );
    let totals: Vec<u64> = (0..4)
        .map(|step| groups.iter().map(|(_, counts)| counts[step]).sum())
        .collect();
    assert_eq!(totals, [10, 8, 3, 3]);
    let one: Vec<_> = result
        .steps
        .iter()
        .filter(|step| {
            step.breakdown
                == Some(BreakdownDimension::Value {
                    value: json!("one"),
                })
        })
        .collect();
    assert_eq!(one[0].conversion_rate, Some(1.0));
    assert_eq!(one[3].drop_off, 0);
    close(one[0].average_time_seconds, 0.0);
    close(one[2].average_time_seconds, 20.0);
    close(one[3].average_time_seconds, 30.0);
    // The abandoned attempt's plan is not an entrant dimension.
    assert!(groups.iter().all(|(dimension, _)| dimension
        != &BreakdownDimension::Value {
            value: json!("stale")
        }));
    // Rates stay the sample ratio. This fixture is unsampled, so the rate is
    // the exact person ratio and the timing is the exact elapsed seconds.
    assert!(result.sampling.is_none());

    let adjacent = funnel_document(
        event_steps(&["A", "A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let adjacent = run(&adjacent, &project, &reader).await;
    // Ten entrants. aab and tie reach the repeated A. heavy's B breaks the
    // chain before its later A. Only aab continues to B. Times are 10s and 0s.
    assert_eq!(adjacent.steps[0].persons, 10);
    assert_eq!(adjacent.steps[1].persons, 2);
    assert_eq!(adjacent.steps[2].persons, 1);
    close(adjacent.steps[1].average_time_seconds, 5.0);
    close(adjacent.steps[2].average_time_seconds, 20.0);

    let repeated_middle = funnel_document(
        event_steps(&["A", "B", "C", "D"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    assert_eq!(
        persons(&run(&repeated_middle, &project, &reader).await),
        [10, 8, 2, 1]
    );

    let excluded = funnel_document(
        event_steps(&["A", "B", "A"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "event", "name": "X"}, "after_step": 2}
        ], "hold_constant": {"source": "event", "key": "acct"}}),
    );
    // X breaks `inside` before its repeated A, so the chain stops at B and
    // the exclusion has no completed gap to close. `retry`'s later chain is
    // A, B, A with one acct and no X inside it, so it completes.
    assert_eq!(persons(&run(&excluded, &project, &reader).await), [2, 2, 1]);

    let isolated = run(&recur, &other, &other_reader).await;
    assert_eq!(
        group_for(&grouped(&isolated), &BreakdownDimension::Missing),
        [1, 1, 1, 1]
    );

    // Anonymous and identified events are one person after the dictionary
    // reload, so the recurring A on the identified id completes the chain.
    let (merged_project, merged_reader) = provision(&admin, &url, "funnel-strict-merge").await;
    seed(
        &admin,
        &[
            seeded(
                &merged_project,
                "anon",
                201,
                "A",
                0,
                &none,
                &json!({"plan": "paid"}),
            ),
            seeded(
                &merged_project,
                "anon",
                202,
                "B",
                10,
                &none,
                &json!({"plan": "paid"}),
            ),
            seeded(
                &merged_project,
                "identified",
                203,
                "A",
                20,
                &none,
                &json!({"plan": "paid"}),
            ),
            seeded(
                &merged_project,
                "identified",
                204,
                "C",
                30,
                &none,
                &json!({"plan": "paid"}),
            ),
        ],
    )
    .await;
    let before = run(&recur, &merged_project, &merged_reader).await;
    assert_eq!(persons(&before), [2, 1, 0, 0]);
    admin
        .query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'anon', 'identified', 1, now() + INTERVAL 1 DAY)")
        .bind(&merged_project)
        .execute()
        .await
        .unwrap();
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{merged_project}`"
        ))
        .execute()
        .await
        .unwrap();
    let after = run(&recur, &merged_project, &merged_reader).await;
    assert_eq!(persons(&after), [1, 1, 1, 1]);

    // Overlapping virtual and action predicates still take two occurrences.
    // The paid A is the entry; the later unqualified A is the repeated step.
    let definitions = definitions(&[
        (
            "paid_a",
            json!({"matchers": [{"event": "A", "filters": [
                {"source": "event", "key": "plan", "operator": "is",
                 "values": [{"type": "string", "value": "one"}]}
            ]}]}),
        ),
        ("any_a", json!({"matchers": [{"event": "A"}]})),
    ]);
    let overlapping = funnel_document(
        json!([
            {"source": "virtual_event", "name": "paid_a"},
            {"source": "event", "name": "B"},
            {"source": "action", "name": "any_a"},
            {"source": "event", "name": "C"}
        ]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let overlapping = run_with(&overlapping, &project, &reader, &definitions).await;
    assert_eq!(persons(&overlapping), [1, 1, 1, 1]);
    close(overlapping.steps[2].average_time_seconds, 20.0);
    close(overlapping.steps[3].median_time_seconds, 30.0);
    // The same overlapping predicates compile for ordered mode and consume
    // two distinct occurrences: abac's first `plan = one` A, then its later
    // A. One A alone would fill only the first position.
    let ordered = funnel_document(
        json!([
            {"source": "virtual_event", "name": "paid_a"},
            {"source": "action", "name": "any_a"}
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let ordered = run_with(&ordered, &project, &reader, &definitions).await;
    assert_eq!(persons(&ordered), [1, 1]);
    close(ordered.steps[1].average_time_seconds, 20.0);

    // Factor 1 is exact and agrees with the unsampled recurring funnel,
    // including the unscaled rate and timing.
    let mut exact_request = recur.clone();
    exact_request.sampling = Some(turmeric_query::Sampling { factor: 1.0 });
    let exact = run(&exact_request, &project, &reader).await;
    assert!(exact.sampling.is_none());
    assert_eq!(persons(&exact), persons(&result));
    assert_eq!(
        exact.steps[2].conversion_rate,
        result.steps[2].conversion_rate
    );

    // A factor below 1 samples actors before the chain walk. Counts and
    // drop-off scale once; the rate and the conversion time stay the sample
    // measurements. These actors live on their own project, so the kept set
    // is the whole result.
    let (sample_project, sample_reader) = provision(&admin, &url, "funnel-strict-sample").await;
    let factor = 0.5;
    let kept_slots = ((factor * 1_000_000.0_f64).round() as u64).clamp(1, 999_999);
    let mut sampled_rows = Vec::new();
    let mut kept_converters = 0_u64;
    let mut kept_entrants = 0_u64;
    for index in 0..64_u64 {
        let actor = format!("sample-{index}");
        let kept: u8 = admin
            .query("SELECT cityHash64({project:String}, {actor:String}) % 1000000 < {kept:UInt64}")
            .with_setting("param_project", &sample_project)
            .with_setting("param_actor", &actor)
            .with_setting("param_kept", kept_slots.to_string())
            .fetch_one()
            .await
            .unwrap();
        let kept = kept == 1;
        if kept {
            kept_entrants += 1;
        }
        let base = 10_000 + index * 10;
        sampled_rows.push(seeded(
            &sample_project,
            &actor,
            10_000 + index as u128,
            "A",
            base as i64,
            &none,
            &none,
        ));
        sampled_rows.push(seeded(
            &sample_project,
            &actor,
            20_000 + index as u128,
            "B",
            base as i64 + 10,
            &none,
            &none,
        ));
        // Half the actors stop after B. A kept actor of either kind counts
        // once, so the sample rate stays one half.
        if index % 2 == 0 {
            if kept {
                kept_converters += 1;
            }
            sampled_rows.push(seeded(
                &sample_project,
                &actor,
                30_000 + index as u128,
                "A",
                base as i64 + 20,
                &none,
                &none,
            ));
            sampled_rows.push(seeded(
                &sample_project,
                &actor,
                40_000 + index as u128,
                "C",
                base as i64 + 30,
                &none,
                &none,
            ));
        }
    }
    seed(&admin, &sampled_rows).await;
    let mut sampled = funnel_document(
        event_steps(&["A", "B", "A", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    sampled.sampling = Some(turmeric_query::Sampling { factor });
    let sampled_result = run(&sampled, &sample_project, &sample_reader).await;
    let estimate = sampled_result.sampling.clone().expect("sampled metadata");
    assert_eq!(estimate.requested_factor, factor);
    assert_eq!(estimate.kept_slots, kept_slots);
    assert!((estimate.effective_factor - kept_slots as f64 / 1_000_000.0).abs() < 1e-12);
    let scale = |count: u64| estimate.scale_count(count);
    assert_eq!(sampled_result.steps[0].persons, scale(kept_entrants));
    assert_eq!(sampled_result.steps[1].persons, scale(kept_entrants));
    assert_eq!(sampled_result.steps[2].persons, scale(kept_converters));
    assert_eq!(sampled_result.steps[3].persons, scale(kept_converters));
    assert_eq!(sampled_result.steps[0].drop_off, 0);
    assert_eq!(
        sampled_result.steps[2].drop_off,
        scale(kept_entrants - kept_converters)
    );
    assert_eq!(
        sampled_result.steps[3].conversion_rate,
        Some(kept_converters as f64 / kept_entrants as f64)
    );
    close(sampled_result.steps[3].average_time_seconds, 30.0);
    close(sampled_result.steps[3].median_time_seconds, 30.0);

    // The same population at factor 1 counts every actor and omits metadata.
    let mut unsampled = funnel_document(
        event_steps(&["A", "B", "A", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    unsampled.sampling = Some(turmeric_query::Sampling { factor: 1.0 });
    let unsampled = run(&unsampled, &sample_project, &sample_reader).await;
    assert!(unsampled.sampling.is_none());
    assert_eq!(unsampled.steps[0].persons, 64);
    assert_eq!(unsampled.steps[3].persons, 32);
    assert_eq!(unsampled.steps[3].conversion_rate, Some(0.5));
    close(unsampled.steps[3].median_time_seconds, 30.0);
}

/// A chain that starts inside an earlier attempt still completes, the strict
/// window rejects 60 seconds, and a few thousand entries do not make the scan
/// read a quadratic number of rows.
#[tokio::test]
async fn real_clickhouse_strict_nested_window_and_history() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-strict-nested").await;
    let none = json!({});
    let mut rows = Vec::new();
    for (offset, name) in [0, 1, 2, 3, 4, 5]
        .into_iter()
        .zip(["A", "B", "A", "B", "A", "C"])
    {
        rows.push(seeded(
            &project,
            "inner",
            offset,
            name,
            offset as i64,
            &none,
            &none,
        ));
    }
    for (offset, name) in [0, 1, 2, 3].into_iter().zip(["A", "A", "A", "B"]) {
        rows.push(seeded(
            &project,
            "triple",
            10 + offset,
            name,
            offset as i64,
            &none,
            &none,
        ));
    }
    rows.push(seeded(&project, "at59", 20, "A", 0, &none, &none));
    rows.push(seeded(&project, "at59", 21, "B", 59, &none, &none));
    rows.push(seeded(&project, "at60", 22, "A", 0, &none, &none));
    rows.push(seeded(&project, "at60", 23, "B", 60, &none, &none));
    rows.push(seeded(&project, "at61", 24, "A", 0, &none, &none));
    rows.push(seeded(&project, "at61", 25, "B", 61, &none, &none));
    seed(&admin, &rows).await;

    let nested = funnel_document(
        event_steps(&["A", "B", "A", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let nested = run(&nested, &project, &reader).await;
    // Five entrants. `inner` converts on events 3 through 6: the second A
    // advances the attempt the first A opened to step 3 and opens its own,
    // and C follows the attempt the second A opened. `triple` reaches B (step
    // 2) on its fourth event and stops; its third A is not the expected step.
    // `at59` reaches B. `at60` and `at61` stay at the entry. `inner` finishes
    // three seconds after its second A.
    assert_eq!(persons(&nested), [5, 3, 1, 1]);
    close(nested.steps[3].average_time_seconds, 3.0);

    let repeated = funnel_document(
        event_steps(&["A", "A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    // `triple` converts on its last three events: the second and third A
    // advance the repeated step and B follows. `inner` and every other person
    // stop at the entry.
    assert_eq!(persons(&run(&repeated, &project, &reader).await), [5, 1, 1]);

    let window = funnel_document(
        event_steps(&["A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    // 59s converts. 60s and 61s are outside the half-open window. `inner`
    // and `triple` also reach B inside the window.
    assert_eq!(persons(&run(&window, &project, &reader).await), [5, 3]);

    let (fork_project, fork_reader) = provision(&admin, &url, "funnel-strict-fork").await;
    let mut fork = Vec::new();
    // A A A A B against [A, A, A, B]. Each A advances every chain it follows
    // and opens the next entry, so events 2 through 5 are one contiguous
    // conversion. The entry is the second A.
    for (offset, name) in [0, 1, 2, 3, 4].into_iter().zip(["A", "A", "A", "A", "B"]) {
        fork.push(seeded(
            &fork_project,
            "quad",
            offset,
            name,
            offset as i64,
            &json!({"plan": "quad", "acct": "one"}),
            &none,
        ));
    }
    // A B A B A B C against [A, B, A, B, C]. Each later pair advances the
    // chain the previous entry opened, so events 3 through 7 convert.
    for (offset, name) in [0, 1, 2, 3, 4, 5, 6]
        .into_iter()
        .zip(["A", "B", "A", "B", "A", "B", "C"])
    {
        fork.push(seeded(
            &fork_project,
            "shared",
            10 + offset,
            name,
            offset as i64,
            &none,
            &none,
        ));
    }
    // A B X B C against [A, B, C]. X matches no next step, so the chain that
    // reached B is dropped and the later B, C never started at A.
    for (offset, name) in [0, 1, 2, 3, 4].into_iter().zip(["A", "B", "X", "B", "C"]) {
        fork.push(seeded(
            &fork_project,
            "closed",
            20 + offset,
            name,
            offset as i64,
            &none,
            &none,
        ));
    }
    seed(&admin, &fork).await;
    let quad = funnel_document(
        event_steps(&["A", "A", "A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let quad = run(&quad, &fork_project, &fork_reader).await;
    // `quad` converts. The entry is its second A, three seconds before B.
    // `shared` and `closed` enter and stop: neither is four contiguous A's.
    assert_eq!(persons(&quad), [3, 1, 1, 1]);
    close(quad.steps[3].average_time_seconds, 3.0);
    close(quad.steps[1].average_time_seconds, 1.0);
    let shared = funnel_document(
        event_steps(&["A", "B", "A", "B", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let shared = run(&shared, &fork_project, &fork_reader).await;
    // `shared` converts on events 3 through 7. `quad` and `closed` reach B
    // and stop.
    assert_eq!(persons(&shared), [3, 3, 1, 1, 1]);
    close(shared.steps[4].average_time_seconds, 4.0);
    let interrupted = funnel_document(
        event_steps(&["A", "B", "C"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    // `shared` converts: its last B follows the A at event 5, and C follows
    // that B. `quad` reaches B on its second A and stops: the following A is
    // not C. `closed` stops at its first B because X sits between that B and C.
    assert_eq!(
        persons(&run(&interrupted, &fork_project, &fork_reader).await),
        [3, 3, 1]
    );
    // The same conversion through the option path: timing, a held value, the
    // entry breakdown and an exclusion that never fires all read events 2-5.
    let options = funnel_document(
        event_steps(&["A", "A", "A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "time_to_convert": true,
            "hold_constant": {"source": "event", "key": "acct"},
            "breakdown": {"by": "event", "key": "plan"},
            "exclusions": [
                {"step": {"source": "event", "name": "X"}, "after_step": 3}
            ]
        }),
    );
    let optioned = run(&options, &fork_project, &fork_reader).await;
    assert_eq!(
        group_for(
            &grouped(&optioned),
            &BreakdownDimension::Value {
                value: json!("quad")
            }
        ),
        [1, 1, 1, 1]
    );
    let converted = optioned
        .steps
        .iter()
        .find(|step| {
            step.index == 3
                && step.breakdown
                    == Some(BreakdownDimension::Value {
                        value: json!("quad"),
                    })
        })
        .expect("optioned quad");
    close(converted.average_time_seconds, 3.0);
    close(converted.median_time_seconds, 3.0);
    assert_eq!(converted.drop_off, 0);

    // V covers A, so [A, V, V, B] over A A A A B is the same contiguous
    // conversion: the virtual steps take the third and fourth A, and B follows.
    let definitions = definitions(&[("visit", json!({"matchers": [{"event": "A"}]}))]);
    let overlapping = funnel_document(
        json!([
            {"source": "event", "name": "A"},
            {"source": "virtual_event", "name": "visit"},
            {"source": "action", "name": "visit"},
            {"source": "event", "name": "B"}
        ]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let overlapping = run_with(&overlapping, &fork_project, &fork_reader, &definitions).await;
    assert_eq!(persons(&overlapping), [3, 1, 1, 1]);
    close(overlapping.steps[3].average_time_seconds, 3.0);

    let (heavy_project, heavy_reader) = provision(&admin, &url, "funnel-strict-rows").await;
    let events = 2_000_u128;
    let mut heavy = Vec::with_capacity(events as usize + 1);
    for index in 0..events {
        heavy.push(seeded(
            &heavy_project,
            "many",
            100 + index,
            "A",
            (index % 60) as i64,
            &none,
            &none,
        ));
    }
    // The completing B follows the last A inside the same minute. The walk
    // keeps one flag and entry second per level on each row; it never folds
    // a per-entry candidate history.
    heavy.push(seeded(
        &heavy_project,
        "many",
        100 + events,
        "B",
        59,
        &none,
        &none,
    ));
    seed(&admin, &heavy).await;
    let history = funnel_document(
        event_steps(&["A", "A", "A", "B"]),
        "strict",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    let compiled = compile(&history, context(&heavy_project)).unwrap();
    let measured = compiled
        .execute_measured(&heavy_reader, None, None, None, None)
        .await
        .unwrap();
    let QueryResult::Funnels(result) = measured.result else {
        panic!("expected funnels");
    };
    // The last four events convert. One minute holds 60 of the A's, so the
    // person also reaches the repeated steps from earlier entries.
    assert_eq!(persons(&result), [1, 1, 1, 1]);
    let read = measured.read_rows.expect("read_rows summary");
    // One pass over the events, not one candidate history per entry. The
    // square of this history is four million rows.
    assert!(
        read < events as u64 * 100,
        "read_rows {read} expanded with the entry count"
    );
}

/// A supported 26-step repeated Strict funnel over a long single-identity
/// history: the first 26 contiguous events complete it. The matcher folds
/// per-row state, so the rest of the history cannot change the result and no
/// per-person event array is materialized.
#[tokio::test]
async fn real_clickhouse_strict_long_history_completes_26_steps() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-strict-long").await;
    let none = json!({});
    // Every event carries one held and breakdown value, so the option path
    // exercises the payload lag columns as well as the step seconds.
    let plan = json!({"plan": "long"});
    let events = 150_000_i64;
    let mut rows = Vec::with_capacity(events as usize);
    for index in 0..events {
        rows.push(seeded(
            &project,
            "many",
            1_000_000 + index as u128,
            "A",
            index,
            &plan,
            &none,
        ));
    }
    seed(&admin, &rows).await;
    let names = ["A"; 26];
    // The history spans nearly two days. One-minute windows keep only the
    // first 26 one-second events contiguous inside a single attempt.
    let since = "2026-05-01T00:00:00Z";
    let until = "2026-05-03T00:00:00Z";
    let plain = funnel_document(
        event_steps(&names),
        "strict",
        1,
        "minute",
        since,
        until,
        json!({}),
    );
    assert_eq!(
        persons(&run(&plain, &project, &reader).await),
        vec![1_u64; 26]
    );
    let timed = funnel_document(
        event_steps(&names),
        "strict",
        1,
        "minute",
        since,
        until,
        json!({
            "time_to_convert": true,
            "hold_constant": {"source": "event", "key": "plan"},
            "breakdown": {"by": "event", "key": "plan"}
        }),
    );
    let compiled = compile(&timed, context(&project)).unwrap();
    // The removed matcher folded a per-person array of every scanned event.
    assert!(
        !compiled.sql().contains("arrayFold("),
        "strict must not fold a per-person event array"
    );
    // A full-partition window would keep the person's whole scanned history
    // until the winner is known. Every remaining window is ordered per row.
    assert!(
        !compiled.sql().contains("OVER (PARTITION BY person)"),
        "detailed strict must not buffer the person partition"
    );
    let measured = compiled
        .execute_measured(&reader, None, None, None, None)
        .await
        .unwrap();
    let QueryResult::Funnels(result) = measured.result else {
        panic!("expected funnels");
    };
    assert_eq!(persons(&result), vec![1_u64; 26]);
    // Entry at second 0 and step 26 at second 25; the rest of the history is
    // not folded into the attempt.
    close(result.steps[25].average_time_seconds, 25.0);
    let read = measured.read_rows.expect("read_rows summary");
    assert!(
        read < events as u64 * 100,
        "read_rows {read} expanded with the history"
    );
}

#[tokio::test]
async fn real_clickhouse_funnel_unordered_occurrence_boundaries() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-occurrence").await;
    let none = json!({});
    let rows = vec![
        // B is the chronological entry and its held value differs from A's.
        seeded(
            &project,
            "held_order",
            1,
            "B",
            100,
            &json!({"acct": "b", "plan": "early"}),
            &none,
        ),
        seeded(
            &project,
            "held_order",
            2,
            "A",
            110,
            &json!({"acct": "a", "plan": "late"}),
            &none,
        ),
        // The matched A occurrence has no acct; a later A must not supply it.
        seeded(
            &project,
            "held_null",
            11,
            "A",
            200,
            &json!({"plan": "old"}),
            &none,
        ),
        seeded(
            &project,
            "held_null",
            12,
            "A",
            205,
            &json!({"acct": "x", "plan": "new"}),
            &none,
        ),
        seeded(
            &project,
            "held_null",
            13,
            "B",
            210,
            &json!({"acct": "x", "plan": "new"}),
            &none,
        ),
        // Same second: B's UUID sorts before A's, so B is the entrant.
        seeded(
            &project,
            "same_second",
            21,
            "B",
            300,
            &json!({"acct": "same", "plan": "b"}),
            &none,
        ),
        seeded(
            &project,
            "same_second",
            22,
            "A",
            300,
            &json!({"acct": "same", "plan": "a"}),
            &none,
        ),
    ];
    seed(&admin, &rows).await;
    let steps = event_steps(&["A", "B"]);
    let order = |options: serde_json::Value| {
        funnel_document(
            steps.clone(),
            "unordered",
            1,
            "minute",
            SINCE,
            UNTIL,
            options,
        )
    };
    assert_eq!(
        persons(&run(&order(json!({})), &project, &reader).await),
        [3, 3]
    );
    // Every matched step must equal the chronological entry's value. The
    // first two persons therefore stop at step 0; the same-second pair holds.
    let held = order(json!({"hold_constant": {"source": "event", "key": "acct"}}));
    assert_eq!(persons(&run(&held, &project, &reader).await), [1, 1]);
    // The entrant is the earliest matched occurrence by (second, UUID): the
    // same-second pair is attributed to B's plan, not A's.
    let groups = grouped(
        &run(
            &order(json!({"breakdown": {"by": "event", "key": "plan"}})),
            &project,
            &reader,
        )
        .await,
    );
    for (plan, expected) in [("b", [1_u64, 1]), ("early", [1, 1]), ("old", [1, 1])] {
        assert_eq!(
            group_for(&groups, &BreakdownDimension::Value { value: json!(plan) }),
            expected,
            "{plan}"
        );
    }
}

#[test]
fn overlapping_definition_steps_compile() {
    let signup = definitions(&[("signup", json!({"matchers": [{"event": "A"}]}))]);
    for steps in [
        json!([
            {"source": "event", "name": "A"},
            {"source": "virtual_event", "name": "signup"}
        ]),
        json!([
            {"source": "virtual_event", "name": "signup"},
            {"source": "event", "name": "A"},
            {"source": "event", "name": "B"}
        ]),
    ] {
        // Both matchers consume one occurrence per position, so two steps
        // over the same raw event need two occurrences instead of a guard.
        for order in ["ordered", "strict"] {
            let input = funnel_document(steps.clone(), order, 1, "minute", SINCE, UNTIL, json!({}));
            assert!(
                compile_with(&input, context("project-a"), &signup).is_ok(),
                "{order} {steps}"
            );
        }
    }
    // A filtered matcher on the same event still overlaps: the filters are
    // not proven disjoint, so the shape keeps two occurrences in both modes.
    let filtered = definitions(&[(
        "paid_a",
        json!({"matchers": [{"event": "A", "filters": [
            {"source": "event", "key": "plan", "operator": "is",
             "values": [{"type": "string", "value": "paid"}]}
        ]}]}),
    )]);
    for order in ["ordered", "strict"] {
        let input = funnel_document(
            json!([
                {"source": "event", "name": "A"},
                {"source": "virtual_event", "name": "paid_a"}
            ]),
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({}),
        );
        assert!(
            compile_with(&input, context("project-a"), &filtered).is_ok(),
            "{order}"
        );
    }
    // An exclusion that can share an occurrence with a step stays rejected.
    let input = funnel_document(
        event_steps(&["A", "B"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "virtual_event", "name": "signup"}, "after_step": 1}
        ]}),
    );
    assert!(matches!(
        compile_with(&input, context("project-a"), &signup),
        Err(InsightError::Unsupported { feature })
            if feature == "an exclusion whose predicate matches a funnel step"
    ));
}

/// A 26-step plain ordered funnel computes each level with a window over the
/// prior occurrences. It must not regroup a person's history or run a fold
/// per event; the real-service ordered test executes a 26-step identity.
#[test]
fn ordered_plain_uses_per_level_windows() {
    let names: Vec<String> = (0..26).map(|index| format!("E{index}")).collect();
    let steps: Vec<&str> = names.iter().map(String::as_str).collect();
    let compiled = compile(
        &insight(&steps, "ordered", 1, "minute", SINCE, UNTIL),
        context("project-a"),
    )
    .unwrap();
    let sql = compiled.sql();
    assert!(!sql.contains("arrayFold"), "{sql}");
    assert!(!sql.contains("groupArray("), "{sql}");
    assert_eq!(
        sql.matches("ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING")
            .count(),
        50,
        "{sql}"
    );
}

#[test]
fn long_funnels_stay_linear_with_exclusions() {
    let names: Vec<String> = (0..26).map(|index| format!("E{index}")).collect();
    let steps: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut document =
        serde_json::to_value(insight(&steps, "ordered", 1, "minute", SINCE, UNTIL)).unwrap();
    document["insight"]["exclusions"] =
        json!([{"step": {"source": "event", "name": "X"}, "after_step": 1}]);
    document["insight"]["hold_constant"] = json!({"source": "event", "key": "acct"});
    document["insight"]["breakdown"] = json!({"by": "event", "key": "plan"});
    document["insight"]["time_to_convert"] = json!(true);
    let input: Insight = serde_json::from_value(document).unwrap();
    let compiled = compile(&input, context("project-a")).unwrap();
    // The level reduction is linear; nesting it per gap used to reach
    // gigabytes for supported step counts.
    assert!(
        compiled.sql().len() < 100_000,
        "SQL grew to {} bytes",
        compiled.sql().len()
    );
}

fn one_filter(
    event: &str,
    key: &str,
    operator: &str,
    value: serde_json::Value,
) -> serde_json::Value {
    json!({"matchers": [{"event": event, "filters": [
        {"source": "event", "key": key, "operator": operator, "values": [value]}
    ]}]})
}

#[test]
fn filter_overlap_is_proven_per_value() {
    let definitions = definitions(&[
        (
            "high_a",
            one_filter("A", "score", "gt", json!({"type": "number", "value": 10})),
        ),
        (
            "mid_a",
            one_filter("A", "score", "gte", json!({"type": "number", "value": 10})),
        ),
        (
            "low_a",
            one_filter("A", "score", "lte", json!({"type": "number", "value": 10})),
        ),
        (
            "exact_a",
            one_filter(
                "A",
                "at",
                "is",
                json!({"type": "date_time", "value": "2026-01-01T00:00:00Z"}),
            ),
        ),
        (
            "offset_a",
            one_filter(
                "A",
                "at",
                "is",
                json!({"type": "date_time", "value": "2025-12-31T19:00:00-05:00"}),
            ),
        ),
    ]);
    let compile_excluding = |entry: &str, exclusion: &str| {
        let input = funnel_document(
            json!([
                {"source": "virtual_event", "name": entry},
                {"source": "event", "name": "B"}
            ]),
            "ordered",
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"exclusions": [
                {"step": {"source": "virtual_event", "name": exclusion}, "after_step": 1}
            ]}),
        );
        compile_with(&input, context("project-a"), &definitions)
    };
    // Score above 10 and score at most 10 share no value.
    assert!(compile_excluding("high_a", "low_a").is_ok());
    // Score above 10 and score at least 10 share 10.1.
    assert!(matches!(
        compile_excluding("high_a", "mid_a"),
        Err(InsightError::Unsupported { feature })
            if feature == "an exclusion whose predicate matches a funnel step"
    ));
    // The same instant written with two offsets is one value.
    assert!(matches!(
        compile_excluding("exact_a", "offset_a"),
        Err(InsightError::Unsupported { feature })
            if feature == "an exclusion whose predicate matches a funnel step"
    ));
}

fn presence_filter(event: &str, key: &str, operator: &str) -> serde_json::Value {
    json!({"matchers": [{"event": event, "filters": [
        {"source": "event", "key": key, "operator": operator, "values": []}
    ]}]})
}

#[test]
fn presence_filters_prove_only_is_not_set_disjointness() {
    let free = json!({"type": "string", "value": "free"});
    let definitions = definitions(&[
        ("plan_set", presence_filter("checkout", "plan", "is_set")),
        (
            "plan_unset",
            presence_filter("checkout", "plan", "is_not_set"),
        ),
        ("free", one_filter("checkout", "plan", "is", free.clone())),
        ("not_free", one_filter("checkout", "plan", "is_not", free)),
    ]);
    let compile_between = |entry: &str, exclusion: &str| {
        let input = funnel_document(
            json!([
                {"source": "event", "name": "A"},
                {"source": "virtual_event", "name": entry},
                {"source": "event", "name": "C"}
            ]),
            "ordered",
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"exclusions": [
                {"step": {"source": "virtual_event", "name": exclusion}, "after_step": 1}
            ]}),
        );
        compile_with(&input, context("project-a"), &definitions)
    };
    let overlaps = |entry: &str, exclusion: &str| {
        matches!(
            compile_between(entry, exclusion),
            Err(InsightError::Unsupported { feature })
                if feature == "an exclusion whose predicate matches a funnel step"
        )
    };
    // `is_set` holds for every present value, so it overlaps each filter that
    // admits one, including itself. Only `is_not_set` is disjoint from it.
    assert!(overlaps("plan_set", "plan_set"));
    assert!(overlaps("plan_set", "free"));
    assert!(overlaps("plan_set", "not_free"));
    assert!(overlaps("free", "plan_set"));
    assert!(overlaps("not_free", "plan_set"));
    // Two `is_not_set` filters hold for the same absent value.
    assert!(overlaps("plan_unset", "plan_unset"));
    assert!(compile_between("plan_set", "plan_unset").is_ok());
    assert!(compile_between("plan_unset", "plan_set").is_ok());
    assert!(compile_between("plan_unset", "free").is_ok());
    // `is_not free` admits no value that `is free` admits.
    assert!(compile_between("not_free", "free").is_ok());
}

#[tokio::test]
async fn real_clickhouse_funnel_presence_exclusion() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-presence-excl").await;
    let planned = json!({"plan": "pro"});
    let none = json!({});
    let rows = vec![
        // The unplanned checkout at 3 sits between A and the first planned step.
        seeded(&project, "p1", 1, "A", 0, &none, &none),
        seeded(&project, "p1", 2, "checkout", 3, &none, &none),
        seeded(&project, "p1", 3, "checkout", 5, &planned, &none),
        seeded(&project, "p1", 4, "C", 10, &none, &none),
        // No unplanned checkout in the gap: the conversion stands.
        seeded(&project, "p2", 5, "A", 0, &none, &none),
        seeded(&project, "p2", 6, "checkout", 5, &planned, &none),
        seeded(&project, "p2", 7, "C", 10, &none, &none),
        // The unplanned checkout at 5 follows the planned step at 3, so it is
        // outside the A-to-step gap.
        seeded(&project, "p3", 8, "A", 0, &none, &none),
        seeded(&project, "p3", 9, "checkout", 3, &planned, &none),
        seeded(&project, "p3", 10, "checkout", 5, &none, &none),
        seeded(&project, "p3", 11, "C", 10, &none, &none),
    ];
    seed(&admin, &rows).await;
    let definitions = definitions(&[
        (
            "planned_checkout",
            presence_filter("checkout", "plan", "is_set"),
        ),
        (
            "unplanned_checkout",
            presence_filter("checkout", "plan", "is_not_set"),
        ),
    ]);
    let steps = json!([
        {"source": "event", "name": "A"},
        {"source": "virtual_event", "name": "planned_checkout"},
        {"source": "event", "name": "C"}
    ]);
    let open = funnel_document(
        steps.clone(),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({}),
    );
    assert_eq!(
        persons(&run_with(&open, &project, &reader, &definitions).await),
        [3, 3, 3]
    );
    let excluded = funnel_document(
        steps,
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "virtual_event", "name": "unplanned_checkout"}, "after_step": 1}
        ]}),
    );
    // p1's unplanned checkout drops its conversion to the planned step; p2 and
    // p3 have no unplanned event in the gap and keep theirs.
    assert_eq!(
        persons(&run_with(&excluded, &project, &reader, &definitions).await),
        [3, 2, 2]
    );
}

#[tokio::test]
async fn real_clickhouse_funnel_disjoint_range_exclusion() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-range-excl").await;
    let high = json!({"score": 20});
    let low = json!({"score": 5});
    let none = json!({});
    let rows = vec![
        seeded(&project, "p1", 1, "A", 0, &high, &none),
        seeded(&project, "p1", 2, "A", 5, &low, &none),
        seeded(&project, "p1", 3, "B", 10, &none, &none),
        seeded(&project, "p2", 4, "A", 0, &high, &none),
        seeded(&project, "p2", 5, "B", 10, &none, &none),
    ];
    seed(&admin, &rows).await;
    let definitions = definitions(&[
        (
            "high_a",
            one_filter("A", "score", "gt", json!({"type": "number", "value": 10})),
        ),
        (
            "low_a",
            one_filter("A", "score", "lte", json!({"type": "number", "value": 10})),
        ),
    ]);
    for order in ["ordered", "unordered"] {
        let steps = json!([
            {"source": "virtual_event", "name": "high_a"},
            {"source": "event", "name": "B"}
        ]);
        let open = funnel_document(steps.clone(), order, 1, "minute", SINCE, UNTIL, json!({}));
        assert_eq!(
            persons(&run_with(&open, &project, &reader, &definitions).await),
            [2, 2],
            "{order} open"
        );
        // p1's low score sits between its entry and B and drops the
        // conversion; p2 has no such event and keeps it.
        let excluded = funnel_document(
            steps,
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"exclusions": [
                {"step": {"source": "virtual_event", "name": "low_a"}, "after_step": 1}
            ]}),
        );
        assert_eq!(
            persons(&run_with(&excluded, &project, &reader, &definitions).await),
            [2, 1],
            "{order} excluded"
        );
    }
}

#[tokio::test]
async fn real_clickhouse_funnel_hold_large_integers_exact() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-hold-big").await;
    let none = json!({});
    // 2^53 and 2^53 + 1 are distinct integers that Float64 cannot tell apart.
    let below = json!({"acct": 9007199254740992_u64});
    let above = json!({"acct": 9007199254740993_u64});
    // 2^60 is one value as an integer and as the Double ingest stores for it.
    let power = json!({"acct": 1152921504606846976_u64});
    let mut double = seeded(&project, "same_double", 22, "B", 10, &none, &none);
    double.properties = r#"{"acct":1.152921504606847e18}"#.to_owned();
    let rows = vec![
        seeded(&project, "distinct", 1, "A", 0, &below, &none),
        seeded(&project, "distinct", 2, "B", 10, &above, &none),
        seeded(&project, "same_int", 11, "A", 0, &above, &none),
        seeded(&project, "same_int", 12, "B", 10, &above, &none),
        seeded(&project, "same_double", 21, "A", 0, &power, &none),
        double,
    ];
    seed(&admin, &rows).await;
    for order in ["ordered", "unordered", "strict"] {
        let steps = event_steps(&["A", "B"]);
        let plain = funnel_document(steps.clone(), order, 1, "minute", SINCE, UNTIL, json!({}));
        assert_eq!(
            persons(&run(&plain, &project, &reader).await),
            [3, 3],
            "{order} plain"
        );
        let held = funnel_document(
            steps,
            order,
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"hold_constant": {"source": "event", "key": "acct"}}),
        );
        assert_eq!(
            persons(&run(&held, &project, &reader).await),
            [3, 2],
            "{order} held"
        );
    }
}

#[tokio::test]
async fn real_clickhouse_funnel_breakdown_result_bound() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-result-bound").await;
    let names: Vec<String> = (0..10).map(|index| format!("E{index}")).collect();
    let steps: Vec<&str> = names.iter().map(String::as_str).collect();
    // Each person has its own plan and reaches step 1 only, so the result has
    // 10,001 dimensions times 10 steps, one more than the bound allows.
    let rows: Vec<Seed> = (0..10_001_u128)
        .map(|index| {
            seeded(
                &project,
                &format!("person{index}"),
                index + 1,
                "E0",
                0,
                &json!({"plan": format!("plan{index}")}),
                &json!({}),
            )
        })
        .collect();
    seed(&admin, &rows).await;
    let unlimited = funnel_document(
        event_steps(&steps),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"breakdown": {"by": "event", "key": "plan"}}),
    );
    let error = compile(&unlimited, context(&project))
        .unwrap()
        .execute(&reader)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, clickhouse::error::Error::Custom(message) if message.contains("step entries")),
        "{error:?}"
    );
    // A top-N limit folds the remainder into `other`, which stays in bounds.
    let limited = funnel_document(
        event_steps(&steps),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({
            "breakdown": {"by": "event", "key": "plan"},
            "limit": {"n": 2, "other": "other"},
        }),
    );
    let result = run(&limited, &project, &reader).await;
    assert_eq!(result.steps.len(), 30);
    let groups = grouped(&result);
    assert_eq!(group_for(&groups, &BreakdownDimension::Other)[0], 9_999);
}

/// Ordered funnels with a repeated or overlapping step consume one physical
/// occurrence per position. One event cannot advance two positions; enough
/// distinct occurrences can, including a virtual event that matches the same
/// raw event, a failed attempt followed by a successful one, and equal-time
/// events ordered by step index then UUID. A 20,000-event identity and a
/// 26-step identity execute the same per-level assignment: each step reads
/// the latest prior completion with a window, and an optioned funnel walks at
/// most one pointer per step for the winning person. No per-event fold or
/// candidate-history fan-out is used.
#[tokio::test]
async fn real_clickhouse_ordered_repeated_and_overlapping_steps() {
    let Some((url, admin)) = services().await else {
        return;
    };
    let _services = SERVICES.lock().await;
    let (project, reader) = provision(&admin, &url, "funnel-ordered-repeat").await;
    let (other, other_reader) = provision(&admin, &url, "funnel-ordered-other").await;
    let (edges, edges_reader) = provision(&admin, &url, "funnel-ordered-edges").await;
    let (merged, merged_reader) = provision(&admin, &url, "funnel-ordered-merge").await;
    let (many, many_reader) = provision(&admin, &url, "funnel-ordered-many").await;
    let none = json!({});
    let mut rows = Vec::new();
    // [A, A]: one occurrence reaches only the entry. Two distinct occurrences
    // convert, and an intervening non-step does not reset the chain.
    rows.extend([
        seeded(&project, "one", 1, "A", 0, &none, &none),
        seeded(&project, "one", 2, "X", 10, &none, &none),
        seeded(&project, "two", 3, "A", 0, &none, &none),
        seeded(&project, "two", 4, "X", 5, &none, &none),
        seeded(&project, "two", 5, "A", 20, &none, &none),
    ]);
    // [A, B, B]: the first B fills only step 2. A failed B before a successful
    // pair still converts on the later occurrences.
    rows.extend([
        seeded(&project, "bb_short", 10, "A", 100, &none, &none),
        seeded(&project, "bb_short", 11, "B", 110, &none, &none),
        seeded(&project, "bb_full", 12, "A", 100, &none, &none),
        seeded(&project, "bb_full", 13, "B", 105, &none, &none),
        seeded(&project, "bb_full", 14, "Z", 110, &none, &none),
        seeded(&project, "bb_full", 15, "B", 120, &none, &none),
    ]);
    // [A, B, A]: the entry occurrence cannot also be the last step. A later A
    // completes, and a re-entry while the first chain is still valid does not
    // discard it.
    rows.extend([
        seeded(&project, "aba_open", 20, "A", 200, &none, &none),
        seeded(&project, "aba_open", 21, "B", 210, &none, &none),
        seeded(
            &project,
            "aba_done",
            22,
            "A",
            200,
            &json!({"plan": "first"}),
            &none,
        ),
        seeded(
            &project,
            "aba_done",
            23,
            "B",
            210,
            &json!({"plan": "mid"}),
            &none,
        ),
        seeded(
            &project,
            "aba_done",
            24,
            "A",
            250,
            &json!({"plan": "last"}),
            &none,
        ),
        seeded(
            &project,
            "aba_done",
            25,
            "A",
            255,
            &json!({"plan": "later"}),
            &none,
        ),
    ]);
    // [A, B, A, C]: four positions, the repeated A in the middle.
    rows.extend([
        seeded(&project, "abac", 30, "A", 300, &none, &none),
        seeded(&project, "abac", 31, "B", 310, &none, &none),
        seeded(&project, "abac", 32, "A", 320, &none, &none),
        seeded(&project, "abac", 33, "C", 330, &none, &none),
    ]);
    // [A, B, C, B]: the closing B is a different occurrence from step 2.
    rows.extend([
        seeded(&project, "abcb", 40, "A", 400, &none, &none),
        seeded(&project, "abcb", 41, "B", 410, &none, &none),
        seeded(&project, "abcb", 42, "C", 420, &none, &none),
        seeded(&project, "abcb", 43, "B", 430, &none, &none),
    ]);
    // Equal time: step index orders A before B before the repeated A. UUIDs
    // are the reverse of that step order, so identity rather than UUID wins.
    rows.extend([
        seeded(&project, "tied", 53, "A", 500, &none, &none),
        seeded(&project, "tied", 52, "B", 500, &none, &none),
        seeded(&project, "tied", 51, "A", 500, &none, &none),
    ]);
    // The second A is one second outside the minute window of the entry.
    rows.extend([
        seeded(&project, "edge", 60, "A", 600, &none, &none),
        seeded(&project, "edge", 61, "A", 660, &none, &none),
        seeded(&project, "inside", 62, "A", 700, &none, &none),
        seeded(&project, "inside", 63, "A", 759, &none, &none),
    ]);
    // Overlap: the virtual event matches the same raw A. One A fills only the
    // first position; a paid A after a free A fills both.
    rows.extend([
        seeded(
            &project,
            "overlap_one",
            70,
            "A",
            800,
            &json!({"plan": "paid"}),
            &none,
        ),
        seeded(
            &project,
            "overlap_two",
            71,
            "A",
            800,
            &json!({"plan": "free"}),
            &none,
        ),
        seeded(
            &project,
            "overlap_two",
            72,
            "A",
            820,
            &json!({"plan": "paid"}),
            &none,
        ),
    ]);
    // Exclusion between the two A's drops the conversion; one outside the
    // gap does not. Hold-constant keeps only the chain with one plan.
    rows.extend([
        seeded(
            &project,
            "excluded",
            80,
            "A",
            900,
            &json!({"plan": "one"}),
            &none,
        ),
        seeded(&project, "excluded", 81, "X", 910, &none, &none),
        seeded(
            &project,
            "excluded",
            82,
            "A",
            920,
            &json!({"plan": "one"}),
            &none,
        ),
        seeded(
            &project,
            "kept",
            83,
            "A",
            900,
            &json!({"plan": "one"}),
            &none,
        ),
        seeded(&project, "kept", 84, "X", 890, &none, &none),
        seeded(
            &project,
            "kept",
            85,
            "A",
            920,
            &json!({"plan": "one"}),
            &none,
        ),
    ]);
    // Same second as the entry, but the repeated step's UUID sorts first.
    // Step index still places the entry occurrence first.
    rows.push(seeded(&project, "uuid_tie", 91, "A", 1000, &none, &none));
    rows.push(seeded(&project, "uuid_tie", 90, "A", 1000, &none, &none));
    // The first entry's window expires before B, so the later entry converts.
    rows.extend([
        seeded(&edges, "late_entry", 110, "A", 0, &none, &none),
        seeded(&edges, "late_entry", 111, "A", 30, &none, &none),
        seeded(&edges, "late_entry", 112, "B", 65, &none, &none),
    ]);
    // A repeated step outside the first attempt's window fails; the later
    // entry and its two B's convert.
    rows.extend([
        seeded(&edges, "retry", 120, "A", 0, &none, &none),
        seeded(&edges, "retry", 121, "B", 10, &none, &none),
        seeded(&edges, "retry", 122, "B", 70, &none, &none),
        seeded(&edges, "retry", 123, "A", 100, &none, &none),
        seeded(&edges, "retry", 124, "B", 110, &none, &none),
        seeded(&edges, "retry", 125, "B", 120, &none, &none),
    ]);
    // Two devices are separate identities until the dictionary merges them.
    // The identified B then supplies the repeated step of the chain the
    // anonymous A and B opened.
    rows.extend([
        seeded(&merged, "anon", 130, "A", 0, &none, &none),
        seeded(&merged, "anon", 131, "B", 10, &none, &none),
        seeded(&merged, "identified", 132, "B", 20, &none, &none),
    ]);
    // Project B has the same shape and must stay invisible to A's reader.
    rows.extend([
        seeded(&other, "foreign", 100, "A", 0, &none, &none),
        seeded(&other, "foreign", 101, "A", 10, &none, &none),
    ]);
    // An occurrence that extends an older chain also opens its own entry.
    // The older window expires before the last step, so only the later entry
    // converts; counting the occurrence only at its farthest position would
    // stop one step short.
    rows.extend([
        seeded(&edges, "absorbed", 140, "A", 0, &none, &none),
        seeded(&edges, "absorbed", 141, "A", 50, &none, &none),
        seeded(&edges, "absorbed", 142, "A", 70, &none, &none),
        seeded(&edges, "absorbed", 143, "B", 80, &none, &none),
    ]);
    rows.extend([
        seeded(&edges, "nested", 150, "A", 0, &none, &none),
        seeded(&edges, "nested", 151, "B", 5, &none, &none),
        seeded(&edges, "nested", 152, "A", 50, &none, &none),
        seeded(&edges, "nested", 153, "B", 70, &none, &none),
        seeded(&edges, "nested", 154, "A", 75, &none, &none),
        seeded(&edges, "nested", 155, "C", 80, &none, &none),
    ]);
    // Twenty thousand alternating events. The latest A, B, A inside one
    // minute is the only complete chain; earlier candidates are not copied.
    for index in 0..20_000_u128 {
        rows.push(seeded(
            &project,
            "heavy",
            10_000 + index,
            if index % 2 == 0 { "A" } else { "B" },
            2_000 + (index % 50) as i64,
            &none,
            &none,
        ));
    }
    // One identity executes all 26 steps in order across 25 seconds.
    for index in 0..26_u128 {
        let event = format!("E{index}");
        rows.push(seeded(
            &many,
            "many",
            30_000 + index,
            &event,
            index as i64,
            &none,
            &none,
        ));
    }
    seed(&admin, &rows).await;

    let shape = async |steps: &[&str]| {
        let input = insight(steps, "ordered", 1, "minute", SINCE, UNTIL);
        run(&input, &project, &reader).await
    };
    let check = |result: &FunnelsResult, expected: &[u64], rates: &[f64], drop_off: &[u64]| {
        assert_eq!(persons(result), expected);
        for (index, step) in result.steps.iter().enumerate() {
            let rate = step.conversion_rate.expect("conversion rate");
            assert!(
                (rate - rates[index]).abs() < 1e-12,
                "step {index} rate {rate}"
            );
            assert_eq!(step.drop_off, drop_off[index], "step {index} drop-off");
        }
    };
    // Every seeded person has an A, so step 1 counts 17 in each shape.
    // Conversions: A,A takes two distinct occurrences, A,B,B needs the
    // second B after the first, and same-second steps order by step index.
    check(
        &shape(&["A", "A"]).await,
        &[17, 10],
        &[1.0, 10.0 / 17.0],
        &[0, 7],
    );
    check(
        &shape(&["A", "B", "B"]).await,
        &[17, 8, 3],
        &[1.0, 8.0 / 17.0, 3.0 / 17.0],
        &[0, 9, 5],
    );
    check(
        &shape(&["A", "B", "A"]).await,
        &[17, 8, 3],
        &[1.0, 8.0 / 17.0, 3.0 / 17.0],
        &[0, 9, 5],
    );
    check(
        &shape(&["A", "B", "A", "C"]).await,
        &[17, 8, 3, 1],
        &[1.0, 8.0 / 17.0, 3.0 / 17.0, 1.0 / 17.0],
        &[0, 9, 5, 2],
    );
    check(
        &shape(&["A", "B", "C", "B"]).await,
        &[17, 8, 2, 1],
        &[1.0, 8.0 / 17.0, 2.0 / 17.0, 1.0 / 17.0],
        &[0, 9, 6, 1],
    );

    let definitions = definitions(&[
        (
            "paid_a",
            json!({"matchers": [{"event": "A", "filters": [
                {"source": "event", "key": "plan", "operator": "is",
                 "values": [{"type": "string", "value": "paid"}]}
            ]}]}),
        ),
        ("any_a", json!({"matchers": [{"event": "A"}]})),
    ]);
    let overlap = funnel_document(
        json!([
            {"source": "event", "name": "A"},
            {"source": "virtual_event", "name": "paid_a"}
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let overlap = run_with(&overlap, &project, &reader, &definitions).await;
    // overlap_one converts on its single paid A only as the entry; overlap_two
    // converts. The other repeated-A persons have no `plan`, so they miss the
    // second step. Timing is the unscaled 20 seconds of that one conversion.
    assert_eq!(persons(&overlap), [17, 1]);
    close(overlap.steps[1].average_time_seconds, 20.0);
    assert!(overlap.sampling.is_none());

    // An action and a virtual event that can both match raw A still take two
    // occurrences: overlap_one's single paid A fills only the entry, while
    // overlap_two's free A enters and its later paid A fills the virtual step.
    let action_overlap = funnel_document(
        json!([
            {"source": "action", "name": "any_a"},
            {"source": "virtual_event", "name": "paid_a"}
        ]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let action_overlap = run_with(&action_overlap, &project, &reader, &definitions).await;
    assert_eq!(persons(&action_overlap), [17, 1]);
    close(action_overlap.steps[1].average_time_seconds, 20.0);

    let excluded = funnel_document(
        event_steps(&["A", "A"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"exclusions": [
            {"step": {"source": "event", "name": "X"}, "after_step": 1}
        ], "hold_constant": {"source": "event", "key": "plan"}}),
    );
    // Five chains carry a plan. `kept` holds one value across its two As
    // with no X inside the gap; `excluded` is cut by X and the other three
    // do not hold one value or lack a second step.
    assert_eq!(persons(&run(&excluded, &project, &reader).await), [5, 1]);

    let attributed = funnel_document(
        event_steps(&["A", "B", "A"]),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"breakdown": {"by": "event", "key": "plan"}, "time_to_convert": true}),
    );
    let attributed = run(&attributed, &project, &reader).await;
    let groups = grouped(&attributed);
    // The winning entry is the first A, not the repeated one.
    assert_eq!(
        group_for(
            &groups,
            &BreakdownDimension::Value {
                value: json!("first")
            }
        ),
        [1, 1, 1]
    );
    let first = attributed
        .steps
        .iter()
        .find(|step| step.index == 2 && step.breakdown_label.as_deref() == Some("\"first\""))
        .unwrap();
    close(first.average_time_seconds, 50.0);

    // Project B's conversion is invisible to A's reader and visible to its own.
    let error = compile(
        &insight(&["A", "A"], "ordered", 1, "minute", SINCE, UNTIL),
        context(&other),
    )
    .unwrap()
    .execute(&reader)
    .await
    .expect_err("A's reader cannot execute project B's SQL");
    assert!(
        error.to_string().contains("different read capability"),
        "{error}"
    );
    assert_eq!(
        persons(
            &run(
                &insight(&["A", "A"], "ordered", 1, "minute", SINCE, UNTIL),
                &other,
                &other_reader,
            )
            .await
        ),
        [1, 1]
    );

    let timed = |steps: &[&str]| {
        funnel_document(
            event_steps(steps),
            "ordered",
            1,
            "minute",
            SINCE,
            UNTIL,
            json!({"time_to_convert": true}),
        )
    };
    // Every edges person converts: later entries open their own window after
    // the first expires, including the ones that also filled an older chain.
    let boundary = run(&timed(&["A", "B"]), &edges, &edges_reader).await;
    assert_eq!(persons(&boundary), [4, 4]);
    assert_eq!(boundary.steps[1].conversion_rate, Some(1.0));
    assert_eq!(boundary.steps[1].drop_off, 0);
    // late_entry takes 35 seconds from its second A, retry and absorbed take
    // 10 from their latest entries and nested takes 5.
    close(boundary.steps[1].average_time_seconds, 15.0);
    close(boundary.steps[1].median_time_seconds, 10.0);

    // The failed first attempt at a repeated B does not consume the retry.
    let retried = run(&timed(&["A", "B", "B"]), &edges, &edges_reader).await;
    assert_eq!(persons(&retried), [4, 4, 1]);
    assert_eq!(retried.steps[2].conversion_rate, Some(0.25));
    assert_eq!(retried.steps[2].drop_off, 3);
    close(retried.steps[2].average_time_seconds, 20.0);
    close(retried.steps[2].median_time_seconds, 20.0);

    // The entry that also filled an older chain converts on its own window.
    let absorbed = run(&timed(&["A", "A", "B"]), &edges, &edges_reader).await;
    assert_eq!(persons(&absorbed), [4, 3, 1]);
    let nested = run(&timed(&["A", "B", "A", "C"]), &edges, &edges_reader).await;
    assert_eq!(persons(&nested), [4, 4, 1, 1]);

    // The dictionary joins the devices into one identity, whose anonymous A
    // and B and identified B form the repeated chain.
    let merge_shape = timed(&["A", "B", "B"]);
    let before = run(&merge_shape, &merged, &merged_reader).await;
    assert_eq!(persons(&before), [1, 1, 0]);
    admin
        .query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'anon', 'identified', 1, now() + INTERVAL 1 DAY)")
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
    let after = run(&merge_shape, &merged, &merged_reader).await;
    assert_eq!(persons(&after), [1, 1, 1]);
    assert_eq!(after.steps[2].conversion_rate, Some(1.0));
    close(after.steps[1].average_time_seconds, 10.0);
    close(after.steps[2].average_time_seconds, 20.0);

    // The heavy identity converts [A, B, A] at 2000, 2001 and 2002, so its
    // conversion time is 2 seconds and the project keeps its 17/8/3 counts.
    // Measured rows stay on the order of the history: one chain per level,
    // not one history per entry candidate.
    let heavy = insight(&["A", "B", "A"], "ordered", 1, "minute", SINCE, UNTIL);
    let compiled = compile(&heavy, context(&project)).unwrap();
    let measured = compiled
        .execute_measured(&reader, None, None, None, None)
        .await
        .unwrap();
    let QueryResult::Funnels(heavy_result) = measured.result else {
        panic!("funnels");
    };
    assert_eq!(persons(&heavy_result), [17, 8, 3]);
    let read = measured.read_rows.expect("summary");
    assert!(
        read < 20_000 * 40,
        "read_rows {read} copied the 20000-event history per candidate"
    );

    // A 26-step optioned funnel executes the same per-level assignment:
    // every step is one distinct occurrence and timing walks the winning
    // chain across the whole sequence.
    let many_steps: Vec<String> = (0..26).map(|index| format!("E{index}")).collect();
    let many_refs: Vec<&str> = many_steps.iter().map(String::as_str).collect();
    let many_input = funnel_document(
        event_steps(&many_refs),
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
        json!({"time_to_convert": true}),
    );
    let many_result = run(&many_input, &many, &many_reader).await;
    assert_eq!(persons(&many_result), vec![1_u64; 26]);
    assert_eq!(many_result.steps[25].conversion_rate, Some(1.0));
    close(many_result.steps[25].average_time_seconds, 25.0);
    // Factor 1 is exact: the same counts, no sampling metadata, and timing
    // is not scaled.
    let mut exact = serde_json::to_value(insight(
        &["A", "B", "A"],
        "ordered",
        1,
        "minute",
        SINCE,
        UNTIL,
    ))
    .unwrap();
    exact["sampling"] = json!({"factor": 1.0});
    exact["insight"]["time_to_convert"] = json!(true);
    let exact: Insight = serde_json::from_value(exact).unwrap();
    let exact = run(&exact, &project, &reader).await;
    assert_eq!(persons(&exact), [17, 8, 3]);
    assert!(exact.sampling.is_none());
    // (50 from aba_done + 20 from abac + 2 from heavy) / 3.
    close(exact.steps[2].average_time_seconds, 24.0);

    // Search distinct ids until one is kept. A kept actor's two occurrences
    // scale from 1 to 2 at both steps, the drop-off stays 0, the rate stays
    // 1 and the 20-second conversion is not multiplied. A dropped id is an
    // exact zero with the same metadata, and the search continues.
    let mut sampled =
        serde_json::to_value(insight(&["A", "A"], "ordered", 1, "minute", SINCE, UNTIL)).unwrap();
    sampled["sampling"] = json!({"factor": 0.6});
    sampled["insight"]["time_to_convert"] = json!(true);
    let sampled: Insight = serde_json::from_value(sampled).unwrap();
    let (solo_project, solo_reader) = provision(&admin, &url, "funnel-ordered-solo").await;
    let mut kept = false;
    for index in 0..32_u128 {
        let person = format!("solo-{index}");
        seed(
            &admin,
            &[
                seeded(&solo_project, &person, index * 2 + 1, "A", 0, &none, &none),
                seeded(&solo_project, &person, index * 2 + 2, "A", 20, &none, &none),
            ],
        )
        .await;
        let sampled_result = run(&sampled, &solo_project, &solo_reader).await;
        let estimate = sampled_result.sampling.clone().expect("sampling metadata");
        assert_eq!(estimate.method, "actor");
        assert_eq!(estimate.kept_slots, 600_000);
        assert!((estimate.effective_factor - 0.6).abs() < 1e-12);
        if sampled_result.steps[0].persons > 0 {
            assert_eq!(persons(&sampled_result), [2, 2]);
            assert_eq!(sampled_result.steps[1].drop_off, 0);
            assert_eq!(sampled_result.steps[1].conversion_rate, Some(1.0));
            close(sampled_result.steps[1].average_time_seconds, 20.0);
            close(sampled_result.steps[1].median_time_seconds, 20.0);
            kept = true;
            break;
        }
        assert_eq!(persons(&sampled_result), [0, 0]);
        assert!(sampled_result.steps[1].conversion_rate.is_none());
    }
    assert!(kept, "no searched actor was kept by factor 0.6");
}
