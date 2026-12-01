#[path = "support.rs"]
mod support;

use chrono::Utc;
use serde_json::json;
use turmeric_query::{
    BreakdownDimension, CompileContext, Insight, Parameter, ProjectReadCapability, compile,
};

fn input(by: &str, math: serde_json::Value, limit: Option<u32>, key: &str) -> Insight {
    serde_json::from_value(json!({
        "version":1,
        "date_range":{"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
        "interval":"day",
        "limit":limit.map(|n| json!({"n":n,"other":"other"})),
        "insight":{"kind":"trends","series":[{"source":"event","name":"visit","math":math}],"display":"line","breakdown":{"by":by,"key":key}}
    })).unwrap()
}
fn context(project: &str) -> CompileContext<'_> {
    CompileContext {
        project_id: project,
        timezone: "Europe/Berlin",
        now: Utc::now(),
        test_account_filters: &[],
    }
}

/// docs/spec.md §11: `breakdown` is tagged by `kind` with `missing`, `value`
/// (carrying the original JSON value, including null) and `other`. Serde's
/// default external tagging would make a client reading `breakdown.kind` see
/// nothing, so this pins the wire shape independently of the Rust enum.
#[test]
fn breakdown_dimension_wire_shape() {
    for (dimension, expected) in [
        (BreakdownDimension::Missing, json!({"kind": "missing"})),
        (
            BreakdownDimension::Value { value: json!("US") },
            json!({"kind": "value", "value": "US"}),
        ),
        (
            BreakdownDimension::Value { value: json!(null) },
            json!({"kind": "value", "value": null}),
        ),
        (BreakdownDimension::Other, json!({"kind": "other"})),
    ] {
        assert_eq!(serde_json::to_value(&dimension).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<BreakdownDimension>(expected.clone()).unwrap(),
            dimension
        );
        let series = turmeric_query::SeriesResult {
            index: 0,
            label: "visit".into(),
            breakdown: Some(dimension),
            breakdown_label: Some("US".into()),
            buckets: Vec::new(),
            previous: None,
        };
        assert_eq!(
            serde_json::to_value(&series).unwrap()["breakdown"],
            expected
        );
    }
}

#[test]
fn golden_breakdown_sources_and_bound_ranking() {
    for by in ["event", "person"] {
        let hostile = "key'\\{p0:String} OR 1=1 --";
        let compiled = compile(
            &input(by, json!({"type":"total"}), Some(u32::MAX), hostile),
            context("project-a"),
        )
        .unwrap();
        assert!(!compiled.sql().contains(hostile));
        assert!(
            compiled
                .parameters()
                .iter()
                .any(|(_, p)| p == &Parameter::String(hostile.into()))
        );
        assert!(
            compiled
                .parameters()
                .iter()
                .any(|(_, p)| p == &Parameter::UInt32(u32::MAX))
        );
        // Each physical table leaf is guarded at its own boundary. ClickHouse
        // cannot see the outer scan from the ranking subquery, so that guarded
        // scan is repeated: an event breakdown reads events twice, and a person
        // breakdown reads events and the identity snapshot twice each.
        assert_eq!(
            compiled.sql().matches("FROM turmeric.events").count(),
            if by == "person" { 4 } else { 2 }
        );
        assert_eq!(
            compiled.sql().matches("FROM turmeric.events").count(),
            compiled
                .sql()
                .matches("WHERE project_id = {project:String}")
                .count()
        );
        assert!(
            compiled
                .sql()
                .contains("ORDER BY count() DESC NULLS LAST, raw_dimension ASC LIMIT {p6:UInt32}")
        );
        if by == "person" {
            assert!(
                compiled
                    .sql()
                    .contains("argMax(person_properties, tuple(ts, uuid)) AS breakdown_properties")
            );
            assert!(compiled.sql().contains("ON dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id) = snapshots.breakdown_person"));
        }
    }
    let compiled = compile(
        &input("event", json!({"type":"total"}), None, "k"),
        context("project-a"),
    )
    .unwrap();
    assert_eq!(
        compiled.sql(),
        include_str!("golden/breakdown-event.sql").trim_end()
    );
    let compiled = compile(
        &input("person", json!({"type":"total"}), Some(1), "k"),
        context("project-a"),
    )
    .unwrap();

    assert_eq!(
        compiled.sql(),
        include_str!("golden/breakdown-person-top.sql").trim_end()
    );
}

#[tokio::test]
async fn real_breakdown_reaggregation_and_person_identity() {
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
    let a = format!("breakdown-{}", uuid::Uuid::new_v4().simple());
    let b = format!("breakdown-{}", uuid::Uuid::new_v4().simple());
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
    let reader = ProjectReadCapability::new(
        turmeric_store::client(&url, &credentials.user, &credentials.password),
        a.clone(),
    );
    // Head has three rows; the remainder has overlapping session/person IDs,
    // unequal group sizes and numeric values that expose preaggregate folding.
    let hostile = "key'\\{p0:String} OR 1=1 --";
    let rows = [
        (
            json!({hostile:"head", "n":100}),
            "anon",
            "s",
            "2026-03-29 00:00:00",
            json!({hostile:"old"}),
        ),
        (
            json!({hostile:"head", "n":100}),
            "identified",
            "s",
            "2026-03-29 00:01:00",
            json!({hostile:"paid"}),
        ),
        (
            json!({hostile:"head", "n":100}),
            "identified",
            "s",
            "2026-03-29 00:02:00",
            json!({}),
        ),
        (
            json!({hostile:"other", "n":2}),
            "tail",
            "tail",
            "2026-03-29 00:03:00",
            json!({hostile:"free"}),
        ),
        (
            json!({hostile:"other", "n":4}),
            "tail",
            "tail",
            "2026-03-29 00:04:00",
            json!({}),
        ),
        (
            json!({hostile:"z", "n":30}),
            "tail",
            "tail",
            "2026-03-29 00:05:00",
            json!({}),
        ),
        (
            json!({"n":8}),
            "tail",
            "tail",
            "2026-03-29 00:06:00",
            json!({}),
        ),
        (
            json!({hostile:null, "n":6}),
            "tail",
            "tail",
            "2026-03-29 00:07:00",
            json!({}),
        ),
    ];
    for (properties, person, session, ts, person_properties) in rows {
        admin.query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), 'visit', ?, ?, parseDateTime64BestEffort(?, 3, 'UTC'), ?, ?, toDateTime('2099-01-01 00:00:00')")
            .bind(&a).bind(person).bind(session).bind(ts).bind(properties.to_string()).bind(person_properties.to_string()).execute().await.unwrap();
    }
    // Foreign rows must influence neither ranking nor latest person snapshots.
    admin.query("INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) SELECT ?, generateUUIDv4(), 'visit', 'identified', 'foreign', toDateTime64('2026-03-30 00:00:00', 3, 'UTC'), ?, ?, toDateTime('2099-01-01 00:00:00') FROM numbers(20)")
        .bind(&b).bind(json!({hostile:"foreign", "n":999}).to_string()).bind(json!({hostile:"foreign"}).to_string()).execute().await.unwrap();
    admin.query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'anon', 'identified', 1, now() + INTERVAL 1 DAY)").bind(&a).execute().await.unwrap();
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{a}`"
        ))
        .execute()
        .await
        .unwrap();
    let run =
        |by: &str, math, limit| compile(&input(by, math, limit, hostile), context(&a)).unwrap();
    let total = run("event", json!({"type":"total"}), Some(1))
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(total.series.len(), 2);
    assert_eq!(
        total
            .series
            .iter()
            .map(|s| s.buckets[0].value.as_ref().unwrap().as_u64().unwrap())
            .sum::<u64>(),
        8
    );
    let other = total
        .series
        .iter()
        .find(|s| s.breakdown == Some(BreakdownDimension::Other))
        .unwrap();
    assert_eq!(other.buckets[0].value, Some(5.into()));
    assert_eq!(
        other.buckets[0].start_ms,
        "2026-03-28T23:00:00Z"
            .parse::<chrono::DateTime<Utc>>()
            .unwrap()
            .timestamp_millis()
    );
    for (math, expected) in [
        (json!({"type":"sum","key":"n"}), 50.0),
        (json!({"type":"avg","key":"n"}), 10.0),
        (json!({"type":"min","key":"n"}), 2.0),
        (json!({"type":"max","key":"n"}), 30.0),
        (json!({"type":"median","key":"n"}), 6.0),
        (json!({"type":"percentile","key":"n","p":75}), 8.0),
    ] {
        let result = run("event", math, Some(1))
            .execute(&reader)
            .await
            .map(|r| match r {
                turmeric_query::QueryResult::Trends(r) => r,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        let other = result
            .series
            .iter()
            .find(|s| s.breakdown == Some(BreakdownDimension::Other))
            .unwrap();
        assert_eq!(
            other.buckets[0].value.as_ref().unwrap().as_f64(),
            Some(expected)
        );
    }
    // All unique-session dimensions tie at one; missing sorts first, and the
    // remaining rows share two sessions across multiple raw dimensions.
    for math in [
        json!({"type":"unique_sessions"}),
        json!({"type":"unique_persons"}),
    ] {
        let result = run("event", math, Some(1))
            .execute(&reader)
            .await
            .map(|r| match r {
                turmeric_query::QueryResult::Trends(r) => r,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        assert_eq!(
            result.series[0].breakdown,
            Some(BreakdownDimension::Missing)
        );
        let other = result
            .series
            .iter()
            .find(|s| s.breakdown == Some(BreakdownDimension::Other))
            .unwrap();
        assert_eq!(other.buckets[0].value, Some(2.into()));
    }
    let unique = run(
        "event",
        json!({"type":"unique_property","key":"n"}),
        Some(1),
    )
    .execute(&reader)
    .await
    .map(|r| match r {
        turmeric_query::QueryResult::Trends(r) => r,
        _ => panic!("expected Trends"),
    })
    .unwrap();
    assert_eq!(unique.series[0].breakdown, Some(BreakdownDimension::Other));
    assert_eq!(unique.series[0].buckets[0].value, Some(4.into()));
    assert_eq!(
        unique.series[1].breakdown,
        Some(BreakdownDimension::Value {
            value: json!("other")
        })
    );
    assert_eq!(unique.series[1].buckets[0].value, Some(2.into()));
    let all = run("event", json!({"type":"total"}), None)
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(all.series.len(), 5);
    assert!(
        all.series
            .iter()
            .any(|s| s.breakdown == Some(BreakdownDimension::Missing))
    );
    assert!(
        all.series
            .iter()
            .any(|s| s.breakdown == Some(BreakdownDimension::Value { value: json!(null) }))
    );
    let real_other = all
        .series
        .iter()
        .find(|s| {
            s.breakdown
                == Some(BreakdownDimension::Value {
                    value: json!("other"),
                })
        })
        .unwrap();
    assert_eq!(real_other.breakdown_label.as_deref(), Some("\"other\""));
    let person = run("person", json!({"type":"total"}), None)
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(person.series.len(), 2);
    let paid = person
        .series
        .iter()
        .find(|s| {
            s.breakdown
                == Some(BreakdownDimension::Value {
                    value: json!("paid"),
                })
        })
        .unwrap();
    assert_eq!(paid.buckets[0].value, Some(3.into()));
    let person_top = run("person", json!({"type":"total"}), Some(1))
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert!(person_top.series.iter().any(|s| s.breakdown
        == Some(BreakdownDimension::Value {
            value: json!("free")
        })
        && s.buckets[0].value == Some(5.into())));
    assert_eq!(
        person_top,
        run("person", json!({"type":"total"}), Some(1))
            .execute(&ProjectReadCapability::new(admin.clone(), a.clone()))
            .await
            .map(|r| match r {
                turmeric_query::QueryResult::Trends(r) => r,
                _ => panic!("expected Trends"),
            })
            .unwrap()
    );
    assert_eq!(
        total,
        run("event", json!({"type":"total"}), Some(1))
            .execute(&ProjectReadCapability::new(admin.clone(), a.clone()))
            .await
            .map(|r| match r {
                turmeric_query::QueryResult::Trends(r) => r,
                _ => panic!("expected Trends"),
            })
            .unwrap()
    );
    let mut ungrouped = input("event", json!({"type":"total"}), None, hostile);
    let turmeric_query::InsightKind::Trends(trends) = &mut ungrouped.insight else {
        unreachable!()
    };
    trends.breakdown = None;
    let ungrouped = compile(&ungrouped, context(&a))
        .unwrap()
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(ungrouped.series[0].buckets[0].value, Some(8.into()));
    let unlimited = run("event", json!({"type":"total"}), Some(u32::MAX))
        .execute(&reader)
        .await
        .map(|r| match r {
            turmeric_query::QueryResult::Trends(r) => r,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(unlimited, all);
    turmeric_chaccess::deprovision(&admin, &project)
        .await
        .unwrap();
}
