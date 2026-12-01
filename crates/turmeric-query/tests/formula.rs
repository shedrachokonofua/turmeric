use chrono::Utc;
use serde_json::{Number, json};
use turmeric_query::{
    BreakdownDimension, Bucket, CompileContext, Insight, InsightError, Parameter, SeriesResult,
    compile,
};

#[path = "support.rs"]
mod support;

fn document(formula: &str, series: serde_json::Value, breakdown: Option<&str>) -> Insight {
    let mut value = json!({
        "version": 1,
        "date_range": {"type":"absolute", "since":"2026-03-28T00:00:00Z", "until":"2026-03-31T00:00:00Z"},
        "interval":"day",
        "insight":{"kind":"trends", "series": series, "formula": formula, "display":"line"}
    });
    if let Some(key) = breakdown {
        value["insight"]["breakdown"] = json!({"by":"event", "key": key});
    }
    serde_json::from_value(value).unwrap()
}

fn totals(names: &[&str]) -> serde_json::Value {
    json!(
        names
            .iter()
            .map(|name| json!({"source":"event", "name": name, "math":{"type":"total"}}))
            .collect::<Vec<_>>()
    )
}

fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "Europe/Berlin",
        now: Utc::now(),
        test_account_filters: &[],
        leaf: Default::default(),
    }
}

fn number(value: f64) -> Option<Number> {
    Some(if value.fract() == 0.0 {
        Number::from(value as i64)
    } else {
        Number::from_f64(value).unwrap()
    })
}

fn at(day: &str, value: Option<Number>) -> Bucket {
    Bucket {
        start_ms: (day
            .parse::<chrono::NaiveDate>()
            .unwrap()
            .succ_opt()
            .unwrap())
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_local_timezone(chrono_tz::Europe::Berlin)
        .single()
        .unwrap()
        .timestamp_millis(),
        value,
    }
}

#[test]
fn golden_formula_binds_constants_and_rejects_hostile_text() {
    let hostile = "A + 1; DROP TABLE events -- {p0:String}";
    assert!(matches!(
        compile(
            &document(hostile, totals(&["visit"]), None),
            context("project-a")
        ),
        Err(InsightError::FormulaSyntax { .. })
    ));
    for hostile in [
        "(".repeat(100_000),
        format!("{}A", "-".repeat(100_000)),
        vec!["A"; 100_000].join("+"),
    ] {
        assert!(matches!(
            compile(
                &document(&hostile, totals(&["visit"]), None),
                context("project-a")
            ),
            Err(InsightError::FormulaSyntax { .. })
        ));
    }
    let formula = "(A + B) / 2.5";
    let compiled = compile(
        &document(formula, totals(&["visit", "signup"]), None),
        context("project-a"),
    )
    .unwrap();
    assert_eq!(
        compiled.sql(),
        include_str!("golden/formula.sql").trim_end()
    );
    assert!(
        compiled
            .parameters()
            .contains(&("p6".into(), Parameter::Float64(2.5)))
    );
    assert!(!compiled.sql().contains("2.5"));
    assert!(!compiled.sql().contains(formula));
    // Unary, parentheses and precedence stay tree-shaped, never text copies.
    let compiled = compile(
        &document("((A)) * -B + .25", totals(&["visit", "signup"]), None),
        context("project-a"),
    )
    .unwrap();
    assert!(compiled.sql().contains("((s0) * (-(s1)))"));
    assert!(compiled.sql().contains("+ (toFloat64({"));
    assert!(!compiled.sql().contains(".25"));
    assert!(matches!(
        compile(
            &document("A + C", totals(&["visit", "signup"]), None),
            context("project-a")
        ),
        Err(InsightError::UnknownSeries { letter: 'C', .. })
    ));
}

#[tokio::test]
async fn real_formula_precedence_sparse_series_and_breakdown_alignment() {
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
    let a = format!("formula-{}", uuid::Uuid::new_v4().simple());
    let b = format!("formula-{}", uuid::Uuid::new_v4().simple());
    let project = turmeric_control::Project {
        id: uuid::Uuid::new_v4(),
        org_id: uuid::Uuid::new_v4(),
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
    let reader = turmeric_store::client(&url, &credentials.user, &credentials.password);
    assert!(matches!(
        compile(
            &document("1 OR 1; SELECT {p0:String} --", totals(&["visit"]), None),
            context(&a)
        ),
        Err(InsightError::FormulaSyntax { .. })
    ));
    // visit: day1 plan=a n=2, day1 plan=b n=4, day2 plan=a n=null (nonnumeric).
    // signup: day2 plan=b n=6, day3 plan=c n=8. Project B never contributes.
    let rows = [
        (
            &a,
            "visit",
            "2026-03-29 00:00:00",
            json!({"plan":"a","n":2}),
        ),
        (
            &a,
            "visit",
            "2026-03-29 01:00:00",
            json!({"plan":"b","n":4}),
        ),
        (
            &a,
            "visit",
            "2026-03-30 00:00:00",
            json!({"plan":"a","n":"no"}),
        ),
        (
            &a,
            "signup",
            "2026-03-30 01:00:00",
            json!({"plan":"b","n":6}),
        ),
        (
            &a,
            "signup",
            "2026-03-30 22:00:00",
            json!({"plan":"c","n":8}),
        ),
        (
            &b,
            "visit",
            "2026-03-29 00:00:00",
            json!({"plan":"foreign","n":999}),
        ),
    ];
    for (project_id, event, ts, properties) in rows {
        admin
            .query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), ?, 'person', 'session', parseDateTime64BestEffort(?, 3, 'UTC'), ?, '{}', toDateTime('2099-01-01 00:00:00')")
            .bind(project_id)
            .bind(event)
            .bind(ts)
            .bind(properties.to_string())
            .execute()
            .await
            .unwrap();
    }
    let run = |formula: &str, series: serde_json::Value, breakdown: Option<&str>| {
        compile(&document(formula, series, breakdown), context(&a))
    };
    let result = run("(A + B) / 2", totals(&["visit", "signup"]), None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(result.series.len(), 1);
    assert_eq!(result.series[0].index, 0);
    assert_eq!(result.series[0].label, "(A + B) / 2");
    assert_eq!(result.series[0].breakdown, None);
    // Day1: (2 + 0) / 2 = 1. Day2: (1 + 1) / 2 = 1. Day3: (0 + 1) / 2 = 0.5.
    assert_eq!(
        result.series[0].buckets,
        vec![
            at("2026-03-28", number(1.0)),
            at("2026-03-29", number(1.0)),
            at("2026-03-30", number(0.5))
        ]
    );
    // Multiplication precedes addition: 2*0 + 1 = 1, not (2+0)*1.
    let precedence = run("A * B + 1", totals(&["visit", "signup"]), None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        precedence.series[0]
            .buckets
            .iter()
            .map(|bucket| bucket.value.as_ref().unwrap().as_f64())
            .collect::<Vec<_>>(),
        [Some(1.0), Some(2.0), Some(1.0)]
    );
    let unary = run("-(A) + +.5", totals(&["visit"]), None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        unary.series[0].buckets,
        vec![
            at("2026-03-28", number(-1.5)),
            at("2026-03-29", number(-0.5))
        ]
    );
    // Division by zero and by an undefined average are omitted, not errors.
    let divided = run("A / B", totals(&["signup", "visit"]), None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        divided.series[0].buckets,
        vec![at("2026-03-28", number(0.0)), at("2026-03-29", number(1.0))]
    );
    let average = json!([
        {"source":"event", "name":"visit", "math":{"type":"avg","key":"n"}},
        {"source":"event", "name":"signup", "math":{"type":"total"}}
    ]);
    let undefined = run("A + B", average, None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    // Day2 average is null (nonnumeric only), so the sum is omitted.
    assert_eq!(
        undefined.series[0].buckets,
        vec![at("2026-03-28", number(3.0))]
    );
    let key = "plan";
    let broken = run("(B / A) * 100", totals(&["visit", "signup"]), Some(key))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert!(
        broken
            .series
            .iter()
            .all(|series| series.label == "(B / A) * 100")
    );
    let labels: Vec<_> = broken
        .series
        .iter()
        .map(|series| series.breakdown_label.as_deref().unwrap())
        .collect();
    // a is visit-only (100 * 0/2 = 0), b is shared, c is signup-only (100 * 1/0 = null, omitted).
    assert_eq!(labels, ["\"a\"", "\"b\""]);
    assert_eq!(
        broken.series[0].breakdown,
        Some(BreakdownDimension::Value { value: json!("a") })
    );
    assert_eq!(
        broken.series[0].buckets,
        vec![at("2026-03-28", number(0.0)), at("2026-03-29", number(0.0))]
    );
    assert_eq!(
        broken.series[1].buckets,
        vec![at("2026-03-28", number(0.0))]
    );
    let isolated = compile(
        &document("(A + B) / 2", totals(&["visit", "signup"]), None),
        context(&b),
    )
    .unwrap()
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    assert!(
        isolated
            .series
            .iter()
            .all(|series: &SeriesResult| series.buckets.is_empty())
    );
    let zero = run("A / 0", totals(&["visit"]), None)
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert!(zero.series[0].buckets.is_empty());
    turmeric_chaccess::deprovision(&admin, &project)
        .await
        .unwrap();
}

/// A right-nested division re-emits its right subtree three times per level,
/// so a short formula can expand into megabytes of SQL. The compiler must
/// reject a formula whose rendered SQL would exceed its size bound instead of
/// materializing it.
#[test]
fn formula_sql_length_is_bounded() {
    let mut formula = "1".to_owned();
    for _ in 0..10 {
        formula = format!("A / ({formula})");
    }
    match compile(
        &document(&formula, totals(&["visit"]), None),
        context("project-a"),
    ) {
        Ok(compiled) => assert!(
            compiled.sql().len() <= 64 * 1024,
            "compiled formula SQL is {} bytes, over the 64 KiB bound",
            compiled.sql().len()
        ),
        Err(error) => assert!(
            matches!(error, InsightError::FormulaTooLarge),
            "unexpected formula error: {error:?}"
        ),
    }
}
