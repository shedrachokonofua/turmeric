use chrono::{DateTime, Utc};
use serde_json::{Number, json};
use turmeric_query::{
    BreakdownDimension, Bucket, CompileContext, DateRange, Insight, Parameter, RangeUnit, compile,
};

#[path = "support.rs"]
mod support;

fn document(flags: serde_json::Value) -> Insight {
    let mut value = json!({
        "version": 1,
        "date_range": {"type":"absolute", "since":"2026-03-29T00:00:00Z", "until":"2026-03-31T00:00:00Z"},
        "interval":"day",
        "insight":{"kind":"trends", "series":[{"source":"event","name":"visit","math":{"type":"total"}}], "display":"line"}
    });
    value["insight"]
        .as_object_mut()
        .unwrap()
        .extend(flags.as_object().cloned().unwrap_or_default());
    serde_json::from_value(value).unwrap()
}

fn context<'a>(project: &'a str, timezone: &'a str) -> CompileContext<'a> {
    CompileContext {
        project_id: project,
        timezone,
        now: "2026-03-31T12:34:56Z".parse().unwrap(),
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

fn instant(value: &str) -> i64 {
    value.parse::<DateTime<Utc>>().unwrap().timestamp_millis()
}

fn bucket(start: &str, value: f64) -> Bucket {
    Bucket {
        start_ms: instant(start),
        value: number(value),
    }
}

#[test]
fn golden_previous_window_and_cumulative_sql() {
    let compiled = compile(
        &document(json!({"compare_previous": true})),
        context("project-a", "Europe/Berlin"),
    )
    .unwrap();
    assert_eq!(
        compiled.sql(),
        include_str!("golden/compare.sql").trim_end()
    );
    assert!(compiled.parameters().contains(&(
        "previous_since".into(),
        Parameter::Int64(instant("2026-03-27T00:00:00Z"))
    )));
    assert!(
        compiled
            .parameters()
            .contains(&("span".into(), Parameter::Int64(2 * 24 * 60 * 60 * 1000)))
    );
    assert!(!compiled.sql().contains("visit"));

    let cumulative = compile(
        &document(json!({"cumulative": true})),
        context("project-a", "Europe/Berlin"),
    )
    .unwrap();
    assert_eq!(
        cumulative.sql(),
        include_str!("golden/cumulative.sql").trim_end()
    );

    let mut relative = document(json!({"compare_previous": true, "cumulative": true}));
    relative.date_range = DateRange::Relative {
        count: 2,
        unit: RangeUnit::Day,
    };
    let relative = compile(&relative, context("project-a", "Europe/Berlin")).unwrap();
    let current = "toStartOfInterval(toTimeZone(fromUnixTimestamp64Milli({now:Int64}), {timezone:String}), INTERVAL 1 DAY, {timezone:String}) - INTERVAL {offset:UInt32} DAY";
    let span = format!("({{now:Int64}} - toUnixTimestamp64Milli(toDateTime64({current}, 3)))");
    assert!(relative.sql().contains(&format!(
        "ts >= fromUnixTimestamp64Milli(toUnixTimestamp64Milli(toDateTime64({current}, 3)) - {span}) AND ts < {current}"
    )));
    assert!(relative.sql().contains(&format!("bucket + {span}")));
    assert!(relative.sql().contains(
        "sum(JSONExtract(value, 'Nullable(Float64)')) OVER (PARTITION BY series, window ORDER BY bucket"
    ));
    assert!(
        relative
            .parameters()
            .contains(&("offset".into(), Parameter::UInt32(1)))
    );
}

#[test]
fn every_physical_source_in_previous_ranking_and_person_branches_is_guarded() {
    let hostile = "key'\\{p0:String} OR 1=1 --";
    let mut input = document(json!({"compare_previous": true, "cumulative": true}));
    let turmeric_query::InsightKind::Trends(trends) = &mut input.insight else {
        unreachable!()
    };
    trends.breakdown = Some(turmeric_query::Breakdown::Person {
        key: hostile.into(),
    });
    input.limit = Some(turmeric_query::TopLimit {
        n: 1,
        other: turmeric_query::OtherBucket::Other,
    });
    let compiled = compile(&input, context("project-a", "Europe/Berlin")).unwrap();
    // Current and previous each read events and the identity snapshot once.
    // Ranking repeats both scans, and previous-window alignment reads that
    // whole query again. Every repeated leaf keeps its own project guard.
    assert_eq!(compiled.sql().matches("FROM turmeric.events").count(), 16);
    assert_eq!(
        compiled.sql().matches("FROM turmeric.events").count(),
        compiled
            .sql()
            .matches("WHERE project_id = {project:String}")
            .count()
    );
    assert!(!compiled.sql().contains(hostile));
    assert!(
        compiled
            .parameters()
            .iter()
            .any(|(_, value)| value == &Parameter::String(hostile.into()))
    );
}

#[tokio::test]
async fn real_previous_and_cumulative_alignment() {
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
    let a = format!("compare-{}", uuid::Uuid::new_v4().simple());
    let b = format!("compare-{}", uuid::Uuid::new_v4().simple());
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
    // Absolute window is [Mar 29, Mar 31). Previous is therefore [Mar 27, Mar 29).
    // Berlin spring-forward is Mar 29 and fall-back is Oct 25. Counts below are
    // chosen so sparse buckets, breakdowns and both DST transitions disagree
    // with a fixed 24-hour shift.
    let rows = [
        (&a, "2026-03-27 00:30:00", json!({"plan":"a","n":1}), "old"),
        (&a, "2026-03-28 12:00:00", json!({"plan":"b","n":2}), "kept"),
        (&a, "2026-03-29 00:30:00", json!({"plan":"a","n":4}), "kept"),
        (
            &a,
            "2026-03-29 22:30:00",
            json!({"plan":"a","n":"no"}),
            "kept",
        ),
        (&a, "2026-03-30 01:00:00", json!({"plan":"b","n":8}), "kept"),
        (
            &a,
            "2026-10-24 00:30:00",
            json!({"plan":"fall","n":1}),
            "kept",
        ),
        (
            &a,
            "2026-10-24 23:30:00",
            json!({"plan":"fall","n":1}),
            "kept",
        ),
        (
            &a,
            "2026-10-25 00:30:00",
            json!({"plan":"fall","n":1}),
            "kept",
        ),
        (
            &a,
            "2026-10-25 23:30:00",
            json!({"plan":"fall","n":1}),
            "kept",
        ),
        (
            &a,
            "2026-10-26 00:30:00",
            json!({"plan":"fall","n":1}),
            "kept",
        ),
        (
            &b,
            "2026-03-29 00:30:00",
            json!({"plan":"foreign","n":999}),
            "foreign",
        ),
        (&a, "2026-04-01 11:00:00", json!({}), "kept"),
        (&a, "2026-04-01 18:00:00", json!({}), "kept"),
        (&a, "2026-04-02 06:00:00", json!({}), "kept"),
    ];
    for (project_id, ts, properties, person) in rows {
        admin
            .query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), 'visit', ?, 'session', parseDateTime64BestEffort(?, 3, 'UTC'), ?, '{}', toDateTime('2099-01-01 00:00:00')")
            .bind(project_id)
            .bind(person)
            .bind(ts)
            .bind(properties.to_string())
            .execute()
            .await
            .unwrap();
    }
    let run = |flags: serde_json::Value, timezone: &str| {
        compile(&document(flags), context(&a, timezone)).unwrap()
    };

    let compared = run(json!({"compare_previous": true}), "Europe/Berlin")
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(compared.series[0].label, "visit");
    // Shifting the previous local days by the exact two-day duration moves the
    // Mar 27 local bucket onto the first current bucket; the Mar 28 local
    // bucket lands after the current range, so it is dropped.
    assert_eq!(
        compared.series[0].previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 1.0)])
    );
    assert_eq!(
        compared.series[0].buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 1.0),
            bucket("2026-03-29T22:00:00Z", 2.0)
        ]
    );

    let cumulative = run(json!({"cumulative": true}), "Europe/Berlin")
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(cumulative.series[0].previous, None);
    assert_eq!(
        cumulative.series[0].buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 1.0),
            bucket("2026-03-29T22:00:00Z", 3.0)
        ]
    );

    let both = run(
        json!({"compare_previous": true, "cumulative": true}),
        "Europe/Berlin",
    )
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    // Previous running totals are 1 then 2. The first shifted instant lands on
    // the first current bucket and carries 1; the second lands past the range.
    assert_eq!(
        both.series[0].previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 1.0)])
    );
    assert_eq!(
        both.series[0].buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 1.0),
            bucket("2026-03-29T22:00:00Z", 3.0),
        ]
    );

    let broken = run(
        json!({"compare_previous": true, "cumulative": true, "breakdown": {"by":"event","key":"plan"}, "formula":"(A + B) / 2", "series":[
            {"source":"event","name":"visit","math":{"type":"total"}},
            {"source":"event","name":"signup","math":{"type":"total"}}
        ]}),
        "Europe/Berlin",
    )
    .execute(&reader)
    .await
    .map(|r| match r { turmeric_query::QueryResult::Trends(r) => r, _ => panic!("expected Trends") })
    .unwrap();
    assert!(
        broken
            .series
            .iter()
            .all(|series| series.label == "(A + B) / 2" && series.index == 0)
    );
    let plan_a = broken
        .series
        .iter()
        .find(|series| series.breakdown == Some(BreakdownDimension::Value { value: json!("a") }))
        .unwrap();
    // Only visit exists, so each side of the formula is count/2. The Mar 27
    // local previous bucket shifts onto the first current bucket with its
    // window-local running total of 0.5.
    assert_eq!(
        plan_a.buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 0.5),
            bucket("2026-03-29T22:00:00Z", 1.0)
        ]
    );
    assert_eq!(
        plan_a.previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 0.5)])
    );

    let mut ranked =
        document(json!({"compare_previous": true, "breakdown": {"by":"event","key":"plan"}}));
    ranked.limit = Some(turmeric_query::TopLimit {
        n: 1,
        other: turmeric_query::OtherBucket::Other,
    });
    let ranked = compile(&ranked, context(&a, "Europe/Berlin"))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    let head = ranked
        .series
        .iter()
        .find(|series| series.breakdown == Some(BreakdownDimension::Value { value: json!("a") }))
        .unwrap();
    let other = ranked
        .series
        .iter()
        .find(|series| series.breakdown == Some(BreakdownDimension::Other))
        .unwrap();
    // Plan `a` has two current events and plan `b` one, so top-1 keeps `a`
    // and folds the current `b` row into `other`. The previous plan `a`
    // bucket shifts onto the first current bucket; the previous `other`
    // bucket lands after the current range.
    assert_eq!(
        head.buckets
            .iter()
            .map(|bucket| bucket.value.as_ref().unwrap().as_u64().unwrap())
            .sum::<u64>(),
        2
    );
    assert_eq!(
        other
            .buckets
            .iter()
            .map(|bucket| bucket.value.as_ref().unwrap().as_u64().unwrap())
            .sum::<u64>(),
        1
    );
    assert_eq!(
        head.previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 1.0)])
    );
    assert!(other.previous.as_ref().unwrap().is_empty());
    // Keep ranking, formula, running totals and comparison in one execution:
    // ranking sees raw current aggregates, formula halves them, then each
    // dimension accumulates independently before previous-window alignment.
    let mut integrated = document(json!({
        "compare_previous": true,
        "cumulative": true,
        "formula": "A / 2",
        "breakdown": {"by":"event", "key":"plan"}
    }));
    integrated.limit = Some(turmeric_query::TopLimit {
        n: 1,
        other: turmeric_query::OtherBucket::Other,
    });
    let integrated = compile(&integrated, context(&a, "Europe/Berlin"))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(integrated.series.len(), 2);
    let head = integrated
        .series
        .iter()
        .find(|series| series.breakdown == Some(BreakdownDimension::Value { value: json!("a") }))
        .unwrap();
    let other = integrated
        .series
        .iter()
        .find(|series| series.breakdown == Some(BreakdownDimension::Other))
        .unwrap();
    assert_eq!(head.label, "A / 2");
    assert_eq!(
        head.buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 0.5),
            bucket("2026-03-29T22:00:00Z", 1.0)
        ]
    );
    assert_eq!(
        head.previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 0.5)])
    );
    assert_eq!(other.buckets, vec![bucket("2026-03-29T22:00:00Z", 0.5)]);
    assert_eq!(other.previous, Some(vec![]));

    // Spring forward is Mar 29 in Berlin. An absolute window shifts by its
    // exact duration, so the previous Mar 28 local bucket lands on the first
    // current bucket even though that local day is shorter than 24 hours.
    let mut spring = document(json!({"compare_previous": true}));
    spring.date_range = DateRange::Absolute {
        since: "2026-03-29T00:00:00Z".into(),
        until: "2026-03-30T00:00:00Z".into(),
    };
    let spring = compile(&spring, context(&a, "Europe/Berlin"))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        spring.series[0].buckets,
        vec![
            bucket("2026-03-28T23:00:00Z", 1.0),
            bucket("2026-03-29T22:00:00Z", 1.0)
        ]
    );
    assert_eq!(
        spring.series[0].previous,
        Some(vec![bucket("2026-03-28T23:00:00Z", 1.0)])
    );
    assert_ne!(
        spring.series[0].buckets[0].start_ms,
        instant("2026-03-29T00:00:00Z")
    );

    // Fall back is Oct 25 in Berlin: the current local day is longer than 24
    // hours and contains two UTC events, both in its one bucket. Shifting the
    // previous buckets by the exact two-day duration misses both current
    // instants, so no previous value aligns.
    let mut fall = document(json!({"compare_previous": true, "cumulative": true}));
    fall.date_range = DateRange::Absolute {
        since: "2026-10-25T00:00:00Z".into(),
        until: "2026-10-27T00:00:00Z".into(),
    };
    let fall = compile(&fall, context(&a, "Europe/Berlin"))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(fall.series[0].buckets.len(), 2);
    assert_eq!(fall.series[0].buckets[0].value, Some(1.into()));
    assert_eq!(fall.series[0].buckets[1].value, Some(3.into()));
    assert!(
        fall.series[0].buckets[1].start_ms - fall.series[0].buckets[0].start_ms
            > 24 * 60 * 60 * 1000
    );
    assert_eq!(fall.series[0].previous, Some(Vec::new()));

    // An absolute window shifts by its exact duration, not by calendar days.
    // The current five-hour window has events at 22:30 and 01:00; the preceding
    // five hours contain none, so no previous value aligns.
    let mut exact = document(json!({"compare_previous": true}));
    exact.interval = turmeric_query::Interval::Hour;
    exact.date_range = DateRange::Absolute {
        since: "2026-03-29T22:00:00Z".into(),
        until: "2026-03-30T03:00:00Z".into(),
    };
    let exact = compile(&exact, context(&a, "Europe/Berlin"))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        exact.series[0].buckets,
        vec![
            bucket("2026-03-29T22:00:00Z", 1.0),
            bucket("2026-03-30T01:00:00Z", 1.0)
        ]
    );
    assert_eq!(exact.series[0].previous, Some(Vec::new()));

    // Relative starts remain local midnight, but the comparison uses the
    // actual 26-hour exposure, not two complete calendar days. Shifting the
    // previous local bucket starts by 26 hours misses the current midnight.
    let mut spring_relative = document(json!({"compare_previous": true, "cumulative": true}));
    spring_relative.date_range = DateRange::Relative {
        count: 2,
        unit: RangeUnit::Day,
    };
    let spring_relative = compile(
        &spring_relative,
        CompileContext {
            project_id: &a,
            timezone: "Europe/Berlin",
            now: "2026-03-31T00:00:00Z".parse().unwrap(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .unwrap()
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    assert_eq!(
        spring_relative.series[0].buckets,
        vec![bucket("2026-03-29T22:00:00Z", 2.0)]
    );
    assert_eq!(spring_relative.series[0].previous, Some(Vec::new()));

    // The 25-hour exposure starts at Oct 25 23:00Z. The previous local day
    // starts at Oct 24 22:00Z and shifts exactly 25 hours onto that bucket.
    let mut fall_relative = document(json!({"compare_previous": true, "cumulative": true}));
    fall_relative.date_range = DateRange::Relative {
        count: 2,
        unit: RangeUnit::Day,
    };
    let fall_relative = compile(
        &fall_relative,
        CompileContext {
            project_id: &a,
            timezone: "Europe/Berlin",
            now: "2026-10-27T00:00:00Z".parse().unwrap(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .unwrap()
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    assert_eq!(
        fall_relative.series[0].buckets,
        vec![bucket("2026-10-25T23:00:00Z", 2.0)]
    );
    assert_eq!(
        fall_relative.series[0].previous,
        Some(vec![bucket("2026-10-25T23:00:00Z", 2.0)])
    );
    assert_eq!(
        fall_relative.series[0].buckets[0].start_ms,
        instant("2026-10-25T23:00:00Z")
    );

    // Noon, UTC: [Apr 2 00:00, 12:00) compares with [Apr 1 12:00, Apr 2 00:00).
    // The 11:00 event is excluded; the 18:00 event aligns onto current 06:00.
    let mut partial = document(json!({"compare_previous": true}));
    partial.interval = turmeric_query::Interval::Hour;
    partial.date_range = DateRange::Relative {
        count: 1,
        unit: RangeUnit::Day,
    };
    let partial = compile(
        &partial,
        CompileContext {
            project_id: &a,
            timezone: "UTC",
            now: "2026-04-02T12:00:00Z".parse().unwrap(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .unwrap()
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    assert_eq!(
        partial.series[0].buckets,
        vec![bucket("2026-04-02T06:00:00Z", 1.0)]
    );
    assert_eq!(
        partial.series[0].previous,
        Some(vec![bucket("2026-04-02T06:00:00Z", 1.0)])
    );

    let isolated = compile(
        &document(json!({"compare_previous": true, "cumulative": true})),
        context(&b, "Europe/Berlin"),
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
            .all(|series| series.buckets.is_empty()
                && series.previous.as_ref().is_some_and(Vec::is_empty))
    );
    turmeric_chaccess::deprovision(&admin, &project)
        .await
        .unwrap();
}
