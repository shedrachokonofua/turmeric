//! Project-scoped definition resolution against real ClickHouse mirrors:
//! virtual events and actions, derived properties (rules and lookup tables) in
//! filters, breakdowns and math, typed unknown/deleted errors, hostile bound
//! values, same-name isolation between projects, and the project guard on
//! every mirror read.
use chrono::Utc;
use clickhouse::Client;
use serde_json::{Value, json};
use turmeric_query::{
    BreakdownDimension, CompileContext, Definitions, Insight, InsightError, ProjectReadCapability,
    QueryResult, References, ResolveError, TrendsResult, compile, compile_resolved, mirror_reads,
};

#[path = "support.rs"]
mod support;

const HOSTILE_KEY: &str = "x'; DROP TABLE a; --";
const HOSTILE_VALUE: &str = "v'}) OR 1=1 -- \\";

fn insight(series: Value, filters: Value, breakdown: Value) -> Insight {
    let mut trends = json!({"kind":"trends","series":series,"display":"line"});
    if !breakdown.is_null() {
        trends["breakdown"] = breakdown;
    }
    serde_json::from_value(json!({
        "version":1,
        "date_range":{"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
        "interval":"day",
        "filters":filters,
        "insight":trends
    }))
    .unwrap()
}

fn event_series(name: &str, math: Value) -> Value {
    json!([{"source":"event","name":name,"math":math}])
}

fn is(key: &str, value: &str) -> Value {
    json!({"source":"event","key":key,"operator":"is","values":[{"type":"string","value":value}]})
}

fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "Europe/Berlin",
        now: Utc::now(),
        test_account_filters: &[],
    }
}

struct Project {
    id: String,
    reader: ProjectReadCapability,
}

async fn project(admin: &Client, url: &str) -> Project {
    let id = format!("resolve-{}", uuid::Uuid::new_v4().simple());
    let credentials = turmeric_chaccess::ensure_project(
        admin,
        &turmeric_control::Project {
            id: uuid::Uuid::new_v4(),
            org_id: uuid::Uuid::new_v4(),
            slug: id.clone(),
            name: id.clone(),
            ch_project_id: id.clone(),
            version: 1,
            managed_by: None,
            created_at: Utc::now(),
        },
    )
    .await
    .unwrap();
    Project {
        reader: ProjectReadCapability::new(
            turmeric_store::client(url, &credentials.user, &credentials.password),
            id.clone(),
        ),
        id,
    }
}

async fn event(
    admin: &Client,
    project: &str,
    name: &str,
    person: &str,
    second: u32,
    properties: Value,
    person_properties: Value,
) {
    admin.query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), ?, ?, ?, toDateTime64('2026-03-29 12:00:00', 3, 'UTC') + ?, ?, ?, toDateTime('2099-01-01 00:00:00')")
        .bind(project).bind(name).bind(person).bind(format!("s-{person}")).bind(second)
        .bind(properties.to_string()).bind(person_properties.to_string())
        .execute().await.unwrap();
}

async fn definition(
    admin: &Client,
    table: &str,
    project: &str,
    name: &str,
    document: Value,
    version: u64,
    deleted: bool,
) {
    admin.query(&format!("INSERT INTO turmeric.{table} (project_id, name, definition, version, updated_at, deleted) VALUES (?, ?, ?, ?, now64(6), ?)"))
        .bind(project).bind(name).bind(document.to_string()).bind(version).bind(u8::from(deleted))
        .execute().await.unwrap();
}

async fn lookup_row(
    admin: &Client,
    project: &str,
    table: &str,
    key: &str,
    value: &str,
    version: u64,
    deleted: bool,
) {
    admin.query("INSERT INTO turmeric.lookup_rows (project_id, name, key, value, version, deleted) VALUES (?, ?, ?, ?, ?, ?)")
        .bind(project).bind(table).bind(key)
        .bind(json!({"type":"string","value":value}).to_string())
        .bind(version).bind(u8::from(deleted))
        .execute().await.unwrap();
}

fn property(source: &str, key: &str, value_type: &str) -> Value {
    json!({"op":"property","property":{"source":source,"key":key},"value_type":value_type})
}

fn matcher(event: &str, filters: Value) -> Value {
    json!({"event":event,"filters":filters})
}

async fn run(project: &Project, insight: &Insight) -> Result<TrendsResult, ResolveError> {
    let compiled = compile_resolved(&project.reader, insight, context(&project.id)).await?;
    let QueryResult::Trends(result) = compiled.execute(&project.reader).await? else {
        panic!("expected trends result");
    };
    Ok(result)
}

/// Total over the one bucket window, keyed by breakdown label.
fn by_dimension(result: &TrendsResult) -> Vec<(String, f64)> {
    let mut rows = result
        .series
        .iter()
        .map(|series| {
            let key = match &series.breakdown {
                None => "-".to_owned(),
                Some(BreakdownDimension::Missing) => "<missing>".to_owned(),
                Some(BreakdownDimension::Other) => "<other>".to_owned(),
                Some(BreakdownDimension::Value { value }) => value
                    .as_str()
                    .map_or_else(|| value.to_string(), str::to_owned),
            };
            let total = series
                .buckets
                .iter()
                .map(|bucket| bucket.value.as_ref().unwrap().as_f64().unwrap())
                .sum();
            (key, total)
        })
        .collect::<Vec<_>>();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn scalar(result: &TrendsResult) -> f64 {
    assert_eq!(result.series.len(), 1, "{result:?}");
    by_dimension(result)[0].1
}

fn expect(rows: &[(&str, f64)]) -> Vec<(String, f64)> {
    let mut rows = rows
        .iter()
        .map(|(key, value)| ((*key).to_owned(), *value))
        .collect::<Vec<_>>();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[tokio::test]
async fn definitions_resolve_retroactively_per_project() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let a = project(&admin, &url).await;
    let b = project(&admin, &url).await;

    // Project A: five visits and two clicks.
    let gold = json!({"tier":"GOLD"});
    let none = json!({});
    event(
        &admin,
        &a.id,
        "visit",
        "u1",
        1,
        json!({"plan":"PRO","n":1,"region":"de"}),
        gold.clone(),
    )
    .await;
    event(
        &admin,
        &a.id,
        "visit",
        "u2",
        2,
        json!({"plan":"free","n":2,"region":"fr"}),
        none.clone(),
    )
    .await;
    event(
        &admin,
        &a.id,
        "visit",
        "u3",
        3,
        json!({"plan":"Pro","n":3,"region":"zz"}),
        none.clone(),
    )
    .await;
    event(
        &admin,
        &a.id,
        "visit",
        "u4",
        4,
        json!({"n":4}),
        none.clone(),
    )
    .await;
    event(
        &admin,
        &a.id,
        "visit",
        "u5",
        5,
        json!({"plan":"free","n":5,"region":HOSTILE_KEY}),
        none.clone(),
    )
    .await;
    event(
        &admin,
        &a.id,
        "click",
        "u1",
        6,
        json!({"path":"/buy/1"}),
        gold,
    )
    .await;
    event(
        &admin,
        &a.id,
        "click",
        "u2",
        7,
        json!({"path":"/home"}),
        none.clone(),
    )
    .await;
    // Project B reuses every name with different meaning and larger numbers.
    for second in 1..=3 {
        event(
            &admin,
            &b.id,
            "visit",
            &format!("b{second}"),
            second,
            json!({"plan":"PRO","tier":"VIP","n":1000,"region":"de"}),
            none.clone(),
        )
        .await;
    }
    event(
        &admin,
        &b.id,
        "click",
        "b1",
        4,
        json!({"path":"/buy/1"}),
        none.clone(),
    )
    .await;

    let ve = "virtual_events";
    let pr = "property_rules";
    let lt = "lookup_tables";
    // Virtual event: free visitors OR any click.
    let free_or_click = json!({"matchers":[
        matcher("visit", json!([is("plan", "free")])),
        matcher("click", json!([])),
    ]});
    definition(&admin, ve, &a.id, "free_or_click", free_or_click, 1, false).await;
    definition(&admin, ve, &a.id, "buy_action", json!({"matchers":[matcher("click", json!([{"source":"event","key":"path","operator":"contains","values":[{"type":"string","value":"/buy"}]}]))]}), 1, false).await;
    definition(
        &admin,
        ve,
        &a.id,
        "removed_event",
        json!({"matchers":[matcher("visit", json!([]))]}),
        1,
        false,
    )
    .await;
    definition(
        &admin,
        ve,
        &a.id,
        "removed_event",
        json!({"matchers":[matcher("visit", json!([]))]}),
        2,
        true,
    )
    .await;
    definition(
        &admin,
        ve,
        &b.id,
        "free_or_click",
        json!({"matchers":[matcher("visit", json!([]))]}),
        1,
        false,
    )
    .await;
    definition(
        &admin,
        ve,
        &b.id,
        "b_only",
        json!({"matchers":[matcher("click", json!([]))]}),
        1,
        false,
    )
    .await;
    // Property rules.
    let lower = |source: &str, key: &str| json!({"expression":{"op":"lower","value":property(source, key, "string")}});
    definition(
        &admin,
        pr,
        &a.id,
        "plan_lc",
        lower("event", "plan"),
        1,
        false,
    )
    .await;
    definition(
        &admin,
        pr,
        &a.id,
        "tier_lc",
        lower("person", "tier"),
        1,
        false,
    )
    .await;
    definition(&admin, pr, &a.id, "n_plus", json!({"expression":{"op":"add","left":property("event", "n", "number"),"right":{"op":"literal","value":{"type":"number","value":10}}}}), 1, false).await;
    definition(
        &admin,
        pr,
        &a.id,
        "gone_rule",
        lower("event", "plan"),
        1,
        false,
    )
    .await;
    definition(
        &admin,
        pr,
        &a.id,
        "gone_rule",
        lower("event", "plan"),
        2,
        true,
    )
    .await;
    definition(
        &admin,
        pr,
        &b.id,
        "plan_lc",
        lower("event", "tier"),
        1,
        false,
    )
    .await;
    definition(
        &admin,
        pr,
        &b.id,
        "b_only",
        lower("event", "tier"),
        1,
        false,
    )
    .await;
    // Lookup tables: zz was live then tombstoned; the hostile key maps to a
    // hostile value.
    let region = json!({"source":{"source":"event","key":"region"},"value_type":"string"});
    definition(&admin, lt, &a.id, "region_name", region.clone(), 1, false).await;
    lookup_row(&admin, &a.id, "region_name", "de", "Germany", 1, false).await;
    lookup_row(&admin, &a.id, "region_name", "fr", "France", 1, false).await;
    lookup_row(&admin, &a.id, "region_name", "zz", "Zedland", 1, false).await;
    lookup_row(&admin, &a.id, "region_name", "zz", "Zedland", 2, true).await;
    lookup_row(
        &admin,
        &a.id,
        "region_name",
        HOSTILE_KEY,
        HOSTILE_VALUE,
        1,
        false,
    )
    .await;
    definition(&admin, lt, &b.id, "region_name", region, 1, false).await;
    lookup_row(&admin, &b.id, "region_name", "de", "Deutschland", 1, false).await;
    // A foreign row under A's table name never leaks into A.
    lookup_row(&admin, &b.id, "region_name", "fr", "Frankreich", 1, false).await;

    // Virtual events and actions as series.
    let series =
        |kind: &str, name: &str, math: Value| json!([{"source":kind,"name":name,"math":math}]);
    let total = json!({"type":"total"});
    let virtual_total = run(
        &a,
        &insight(
            series("virtual_event", "free_or_click", total.clone()),
            json!([]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        scalar(&virtual_total),
        4.0,
        "free visits u2,u5 plus two clicks"
    );
    let action_total = run(
        &a,
        &insight(
            series("action", "buy_action", total.clone()),
            json!([]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&action_total), 1.0);
    let b_total = run(
        &b,
        &insight(
            series("virtual_event", "free_or_click", total.clone()),
            json!([]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        scalar(&b_total),
        3.0,
        "project B's same-named virtual event is its own"
    );
    // Virtual events honor insight filters and unique math.
    let filtered = run(
        &a,
        &insight(
            series(
                "virtual_event",
                "free_or_click",
                json!({"type":"unique_persons"}),
            ),
            json!([is("path", "/buy/1")]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&filtered), 1.0);

    // Derived properties in filters (rule, lookup, person-sourced rule).
    let visits = |math: Value| event_series("visit", math);
    let pro = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([is("derived:plan_lc", "pro")]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&pro), 2.0, "PRO and Pro lowercase to pro");
    // A derived filter must be materialized for funnels as well as trends.
    let funnel: Insight = serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
        "interval": "day",
        "filters": [is("derived:plan_lc", "pro")],
        "insight": {"kind":"funnels", "steps":[{"source":"event","name":"visit"},{"source":"event","name":"click"}], "order":"ordered", "conversion_window":{"count":1,"unit":"minute"}}
    })).unwrap();
    let compiled = compile_resolved(&a.reader, &funnel, context(&a.id))
        .await
        .unwrap();
    let QueryResult::Funnels(result) = compiled.execute(&a.reader).await.unwrap() else {
        panic!("expected funnels result");
    };
    assert_eq!(
        result
            .steps
            .iter()
            .map(|step| step.persons)
            .collect::<Vec<_>>(),
        [2, 0]
    );
    let germany = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([is("derived:region_name", "Germany")]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&germany), 1.0);
    let gold = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([is("derived:tier_lc", "gold")]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&gold), 1.0, "person property feeds a derived rule");
    let not_set = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([{"source":"event","key":"derived:plan_lc","operator":"is_not_set","values":[]}]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        scalar(&not_set),
        1.0,
        "a null derived value reads as absent"
    );
    // Person and event property filters still mean what they meant.
    let person = run(&a, &insight(visits(total.clone()), json!([{"source":"person","key":"tier","operator":"is","values":[{"type":"string","value":"GOLD"}]}, is("derived:plan_lc", "pro")]), Value::Null)).await.unwrap();
    assert_eq!(scalar(&person), 1.0);

    // Breakdowns.
    let breakdown = |key: &str| json!({"by":"event","key":key});
    let plans = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([]),
            breakdown("derived:plan_lc"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        by_dimension(&plans),
        expect(&[("<missing>", 1.0), ("free", 2.0), ("pro", 2.0)])
    );
    let regions = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([]),
            breakdown("derived:region_name"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        by_dimension(&regions),
        expect(&[
            ("<missing>", 2.0),
            ("France", 1.0),
            ("Germany", 1.0),
            (HOSTILE_VALUE, 1.0)
        ]),
        "deleted zz row and unmatched events are missing; hostile value is data"
    );

    // Numeric and unique math over derived properties.
    for (math, expected) in [
        (json!({"type":"sum","key":"derived:n_plus"}), 65.0),
        (json!({"type":"avg","key":"derived:n_plus"}), 13.0),
        (json!({"type":"min","key":"derived:n_plus"}), 11.0),
        (json!({"type":"max","key":"derived:n_plus"}), 15.0),
        (
            json!({"type":"unique_property","key":"derived:n_plus"}),
            5.0,
        ),
        (
            json!({"type":"unique_property","key":"derived:plan_lc"}),
            2.0,
        ),
    ] {
        let result = run(&a, &insight(visits(math.clone()), json!([]), Value::Null))
            .await
            .unwrap();
        assert_eq!(scalar(&result), expected, "{math}");
    }
    // Derived math under a derived breakdown and a derived filter at once.
    let combined = run(
        &a,
        &insight(
            visits(json!({"type":"sum","key":"derived:n_plus"})),
            json!([is("derived:plan_lc", "free")]),
            breakdown("derived:region_name"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        by_dimension(&combined),
        expect(&[("France", 12.0), (HOSTILE_VALUE, 15.0)])
    );

    // Same names in project B resolve to B's definitions and B's rows.
    let b_plans = run(
        &b,
        &insight(
            visits(total.clone()),
            json!([]),
            breakdown("derived:plan_lc"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(by_dimension(&b_plans), expect(&[("vip", 3.0)]));
    let b_regions = run(
        &b,
        &insight(
            visits(total.clone()),
            json!([]),
            breakdown("derived:region_name"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(by_dimension(&b_regions), expect(&[("Deutschland", 3.0)]));
    let a_again = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([]),
            breakdown("derived:plan_lc"),
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        by_dimension(&a_again),
        by_dimension(&plans),
        "B changed nothing in A"
    );

    // Typed errors; definitions that exist only in B are unknown to A.
    let error = |result: Result<TrendsResult, ResolveError>| match result.unwrap_err() {
        ResolveError::Insight(error) => error,
        other => panic!("{other}"),
    };
    assert!(matches!(
        error(run(&a, &insight(series("virtual_event", "never_defined", total.clone()), json!([]), Value::Null)).await),
        InsightError::UnknownDefinition { name, .. } if name == "never_defined"
    ));
    assert!(matches!(
        error(run(&a, &insight(series("virtual_event", "b_only", total.clone()), json!([]), Value::Null)).await),
        InsightError::UnknownDefinition { name, .. } if name == "b_only"
    ));
    assert!(matches!(
        error(run(&a, &insight(visits(total.clone()), json!([is("derived:b_only", "x")]), Value::Null)).await),
        InsightError::UnknownDefinition { name, .. } if name == "b_only"
    ));
    assert!(matches!(
        error(run(&a, &insight(visits(total.clone()), json!([is("derived:nope", "x")]), Value::Null)).await),
        InsightError::UnknownDefinition { name, .. } if name == "nope"
    ));
    assert!(matches!(
        error(run(&a, &insight(series("virtual_event", "removed_event", total.clone()), json!([]), Value::Null)).await),
        InsightError::DeletedDefinition { name, .. } if name == "removed_event"
    ));
    assert!(matches!(
        error(run(&a, &insight(visits(total.clone()), json!([]), breakdown("derived:gone_rule"))).await),
        InsightError::DeletedDefinition { name, .. } if name == "gone_rule"
    ));
    // Person and group positions cannot reference derived properties.
    assert!(matches!(
        error(run(&a, &insight(visits(total.clone()), json!([{"source":"person","key":"derived:plan_lc","operator":"is_set","values":[]}]), Value::Null)).await),
        InsightError::DerivedReference { .. }
    ));
    // A name live as both a rule and a lookup is ambiguous, never guessed.
    definition(
        &admin,
        pr,
        &a.id,
        "region_name",
        lower("event", "region"),
        1,
        false,
    )
    .await;
    assert!(matches!(
        error(run(&a, &insight(visits(total.clone()), json!([]), breakdown("derived:region_name"))).await),
        InsightError::AmbiguousDefinition { name } if name == "region_name"
    ));
    // A name deleted as a rule but live as a lookup resolves to the lookup.
    definition(
        &admin,
        pr,
        &a.id,
        "region_name",
        lower("event", "region"),
        2,
        true,
    )
    .await;
    let resolved = run(
        &a,
        &insight(
            visits(total.clone()),
            json!([is("derived:region_name", "France")]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&resolved), 1.0);

    // Hostile definition names and filter values are bound data.
    let hostile_name = "n'}); DROP TABLE x; --";
    assert!(matches!(
        error(run(&a, &insight(series("virtual_event", hostile_name, total.clone()), json!([]), Value::Null)).await),
        InsightError::UnknownDefinition { name, .. } if name == hostile_name
    ));
    definition(
        &admin,
        ve,
        &a.id,
        hostile_name,
        json!({"matchers":[matcher(HOSTILE_KEY, json!([is(HOSTILE_KEY, HOSTILE_VALUE)]))]}),
        1,
        false,
    )
    .await;
    event(
        &admin,
        &a.id,
        HOSTILE_KEY,
        "u9",
        9,
        json!({HOSTILE_KEY: HOSTILE_VALUE}),
        none.clone(),
    )
    .await;
    let hostile = run(
        &a,
        &insight(
            series("virtual_event", hostile_name, total.clone()),
            json!([]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&hostile), 1.0);
    let hostile_filter = insight(
        visits(total.clone()),
        json!([is("derived:plan_lc", HOSTILE_VALUE)]),
        Value::Null,
    );
    assert_eq!(scalar(&run(&a, &hostile_filter).await.unwrap()), 0.0);

    // Retroactive: a new definition version changes what already-ingested
    // events mean, and a tombstone takes it away.
    definition(
        &admin,
        ve,
        &a.id,
        "buy_action",
        json!({"matchers":[matcher("click", json!([]))]}),
        2,
        false,
    )
    .await;
    let widened = run(
        &a,
        &insight(
            series("action", "buy_action", total.clone()),
            json!([]),
            Value::Null,
        ),
    )
    .await
    .unwrap();
    assert_eq!(scalar(&widened), 2.0);
    definition(
        &admin,
        ve,
        &a.id,
        "buy_action",
        json!({"matchers":[matcher("click", json!([]))]}),
        3,
        true,
    )
    .await;
    assert!(matches!(
        error(
            run(
                &a,
                &insight(
                    series("action", "buy_action", total.clone()),
                    json!([]),
                    Value::Null
                )
            )
            .await
        ),
        InsightError::DeletedDefinition { .. }
    ));
}

/// Every mirror read, and every table read in the final compiled SQL, carries
/// the authenticated-project guard on its own leaf.
#[test]
fn every_mirror_and_event_read_is_project_guarded() {
    let everything = insight(
        json!([
            {"source":"virtual_event","name":"v","math":{"type":"total"}},
            {"source":"action","name":"a","math":{"type":"sum","key":"derived:rule"}},
        ]),
        json!([is("derived:rule", "x"), is("derived:lookup", "y")]),
        json!({"by":"event","key":"derived:lookup"}),
    );
    let references = References::of_insight(&everything, &[]).unwrap();
    let reads = mirror_reads(&references, "project-a");
    let tables = reads.iter().map(|read| read.table).collect::<Vec<_>>();
    assert_eq!(
        tables,
        ["virtual_events", "property_rules", "lookup_tables"]
    );
    for read in &reads {
        assert!(read.sql.contains("FINAL"), "{}", read.sql);
        assert!(
            read.sql
                .contains("WHERE project_id = {project:String} AND name IN ("),
            "{}",
            read.sql
        );
        assert!(!read.sql.contains("project-a"), "project is bound");
        assert!(read.parameters.iter().any(|(name, value)| name == "project"
            && value == &turmeric_query::Parameter::String("project-a".into())));
        assert!(
            !read.sql.contains("deleted = 0"),
            "tombstones must be visible to classify"
        );
    }

    // Compile with every definition kind live and inspect each physical read.
    let definitions = Definitions::default()
        .with(
            "v",
            serde_json::from_value(json!({"matchers":[matcher("visit", json!([]))]})).unwrap(),
        )
        .unwrap()
        .with(
            "a",
            serde_json::from_value(json!({"matchers":[matcher("click", json!([]))]})).unwrap(),
        )
        .unwrap()
        .with(
            "rule",
            serde_json::from_value(
                json!({"expression":{"op":"lower","value":property("person", "tier", "string")}}),
            )
            .unwrap(),
        )
        .unwrap()
        .with(
            "lookup",
            serde_json::from_value(
                json!({"source":{"source":"event","key":"region"},"value_type":"string"}),
            )
            .unwrap(),
        )
        .unwrap();
    let compiled =
        turmeric_query::compile_with(&everything, context("project-a"), &definitions).unwrap();
    let sql = compiled.sql();
    let reads = sql.split("FROM turmeric.").skip(1).collect::<Vec<_>>();
    assert!(
        reads.len() >= 5,
        "events, person snapshot, lookup rows, breakdown scans: {sql}"
    );
    for read in &reads {
        let table = read.split_whitespace().next().unwrap();
        assert!(matches!(table, "events" | "lookup_rows"), "{table}");
        let predicate = read.split(" WHERE ").nth(1).unwrap_or_default();
        assert!(
            predicate.starts_with("project_id = {project:String}"),
            "unguarded read of {table}: {read}"
        );
    }
    assert!(
        reads
            .iter()
            .any(|read| read.starts_with("lookup_rows FINAL WHERE project_id = {project:String}"))
    );
    assert!(
        sql.contains("deleted = 0"),
        "lookup tombstones are excluded"
    );
    // Definition names, keys and values are bound, never text.
    for needle in [
        "derived:rule",
        "derived:lookup",
        "tier",
        "region",
        "visit",
        "click",
    ] {
        assert!(!sql.contains(needle), "{needle} leaked into SQL: {sql}");
    }

    // Without definitions, a reference is the typed unknown error.
    assert!(matches!(
        compile(&everything, context("project-a")).unwrap_err(),
        InsightError::UnknownDefinition { .. }
    ));
}

/// Number lookup rows reach ClickHouse the way the store mirror writes them
/// (`serde_json` prints an f64 as `49.0`), and ClickHouse types such a JSON
/// number as `Double`; fractional rule results and raw properties read back
/// too.
#[tokio::test]
async fn numeric_lookup_rows_and_fractional_values_resolve() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("ClickHouse required")
        }
        Err(_) => return,
    };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let a = project(&admin, &url).await;
    let none = json!({});
    for (second, (region, n)) in [("de", 10), ("fr", 20), ("xx", 30)].into_iter().enumerate() {
        event(
            &admin,
            &a.id,
            "visit",
            &format!("u{second}"),
            second as u32 + 1,
            json!({"region":region,"n":n,"m":1.5}),
            none.clone(),
        )
        .await;
    }
    definition(
        &admin,
        "lookup_tables",
        &a.id,
        "rank",
        json!({"source":{"source":"event","key":"region"},"value_type":"number"}),
        1,
        false,
    )
    .await;
    for (key, value) in [("de", 49.0), ("fr", 2.5)] {
        let stored = json!({"type":"number","value":value}).to_string();
        if value == 49.0 {
            assert!(stored.contains("49.0"), "{stored}");
        }
        admin.query("INSERT INTO turmeric.lookup_rows (project_id, name, key, value, version, deleted) VALUES (?, 'rank', ?, ?, 1, 0)")
            .bind(&a.id).bind(key).bind(stored).execute().await.unwrap();
    }
    definition(
        &admin,
        "property_rules",
        &a.id,
        "half",
        json!({"expression":{"op":"add","left":property("event", "n", "number"),"right":{"op":"literal","value":{"type":"number","value":0.5}}}}),
        1,
        false,
    )
    .await;
    let sum = |key: &str, math: &str| {
        insight(
            event_series("visit", json!({"type":math,"key":key})),
            json!([]),
            Value::Null,
        )
    };
    let value = |result: Result<TrendsResult, ResolveError>| scalar(&result.unwrap());
    assert_eq!(
        value(run(&a, &sum("derived:rank", "sum")).await),
        51.5,
        "unmatched xx is null"
    );
    assert_eq!(value(run(&a, &sum("derived:rank", "avg")).await), 25.75);
    assert_eq!(value(run(&a, &sum("derived:rank", "max")).await), 49.0);
    assert_eq!(value(run(&a, &sum("derived:half", "sum")).await), 61.5);
    assert_eq!(value(run(&a, &sum("m", "sum")).await), 4.5);
    let filtered = insight(
        event_series("visit", json!({"type":"total"})),
        json!([{"source":"event","key":"derived:rank","operator":"is","values":[{"type":"number","value":49}]}]),
        Value::Null,
    );
    assert_eq!(value(run(&a, &filtered).await), 1.0);
    let breakdown = insight(
        event_series("visit", json!({"type":"total"})),
        json!([]),
        json!({"by":"event","key":"derived:rank"}),
    );
    let result = run(&a, &breakdown).await.unwrap();
    assert_eq!(result.series.len(), 3, "49, 2.5 and missing: {result:?}");
}

/// `virtual:` is reserved; a raw event series cannot silently count nothing.
#[test]
fn virtual_prefixed_raw_event_series_is_a_typed_error() {
    let reserved = insight(
        event_series("virtual:signup", json!({"type":"total"})),
        json!([]),
        Value::Null,
    );
    assert!(matches!(
        References::of_insight(&reserved, &[]).unwrap_err(),
        InsightError::ReservedEventName { name } if name == "virtual:signup"
    ));
    assert!(matches!(
        compile(&reserved, context("project-a")).unwrap_err(),
        InsightError::ReservedEventName { .. }
    ));
}

#[test]
fn test_account_references_are_collected_only_when_applied() {
    let rules: Vec<turmeric_query::PropertyFilter> =
        serde_json::from_value(json!([is("derived:team", "core")])).unwrap();
    let mut applied = insight(
        event_series("visit", json!({"type":"total"})),
        json!([]),
        Value::Null,
    );
    applied.filter_test_accounts = true;
    let references = References::of_insight(&applied, &rules).unwrap();
    assert!(references.derived.contains("team"));
    assert_eq!(references.derived.len(), 1);

    // Unapplied rules add nothing, so a deleted definition they name cannot
    // fail a query that never reads them.
    let unapplied = insight(
        event_series("visit", json!({"type":"total"})),
        json!([]),
        Value::Null,
    );
    assert!(
        References::of_insight(&unapplied, &rules)
            .unwrap()
            .derived
            .is_empty()
    );
}
