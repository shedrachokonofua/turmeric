#[path = "support.rs"]
mod support;

use chrono::Utc;
use serde_json::json;
use turmeric_query::{
    CompileContext, DateRange, Insight, InsightError, Parameter, ProjectReadCapability, compile,
};

fn insight(event: &str) -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type":"absolute", "since":"2026-03-28T00:00:00Z", "until":"2026-03-31T00:00:00Z"},
        "interval":"day",
        "insight":{"kind":"trends", "series":[{"source":"event", "name":event, "math":{"type":"total"}}], "display":"line"}
    })).unwrap()
}
fn context(project_id: &str) -> CompileContext<'_> {
    CompileContext {
        project_id,
        timezone: "Europe/Berlin",
        now: "2026-03-30T10:00:00Z".parse().unwrap(),
        test_account_filters: &[],
    }
}

#[test]
fn golden_base_and_injection_boundary() {
    let event = "x' OR 1=1 -- ? ?? ?fields\n\t\\";
    let compiled = compile(&insight(event), context("project-a")).unwrap();
    assert_eq!(
        compiled.sql(),
        "SELECT series, window, bucket, value FROM (\nSELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {timezone:String}), 3)) AS bucket, ifNull(toJSONString(count()), 'null') AS value\nFROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String})\nWHERE event = {event_0:String} AND ts >= fromUnixTimestamp64Milli({since:Int64}) AND ts < fromUnixTimestamp64Milli({until:Int64})\nGROUP BY bucket\n) ORDER BY series, window, bucket"
    );
    assert_eq!(
        compiled.parameters().last().unwrap(),
        &("event_0".into(), Parameter::String(event.into()))
    );
    assert!(matches!(
        compile(&insight(event), context("x'; DROP TABLE events --")),
        Err(InsightError::CompileContext { .. })
    ));
    let mut invalid = insight(event);
    invalid.version = 99;
    assert!(matches!(
        compile(&invalid, context("a")),
        Err(InsightError::Version { .. })
    ));
}

#[test]
fn golden_identity_and_calendar_window() {
    let mut input = insight("visit");
    input.date_range = DateRange::Relative {
        count: 2,
        unit: turmeric_query::RangeUnit::Day,
    };
    let turmeric_query::InsightKind::Trends(trends) = &mut input.insight else {
        unreachable!()
    };
    trends.series = vec![turmeric_query::Series::Event {
        name: "visit".into(),
        math: turmeric_query::Math::UniquePersons,
    }];
    let compiled = compile(&input, context("project-a")).unwrap();
    assert!(compiled.sql().contains("uniqExact(dictGetOrDefault('turmeric.person_identity_project-a', 'person_id', tuple(distinct_id), distinct_id))"));
    assert!(compiled.sql().contains("ts >= toStartOfInterval(toTimeZone(fromUnixTimestamp64Milli({now:Int64}), {timezone:String}), INTERVAL 1 DAY, {timezone:String}) - INTERVAL {offset:UInt32} DAY AND ts < fromUnixTimestamp64Milli({now:Int64})"));
    assert!(
        compiled
            .parameters()
            .contains(&("offset".into(), Parameter::UInt32(1)))
    );
    assert!(compiled.parameters().contains(&(
        "now".into(),
        Parameter::Int64(context("a").now.timestamp_millis())
    )));
}

#[tokio::test]
async fn real_clickhouse_trends_identity_isolation_dst_and_transport() {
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
    let a = format!("query-{}", uuid::Uuid::new_v4().simple());
    let b = format!("query-{}", uuid::Uuid::new_v4().simple());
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
    // Event text must survive HTTP named-parameter transport unchanged.
    let event = "visit' ? ?? ?fields\n\t\\";
    let hostile = "key'\\{p0:String} OR 1=1 --";
    for (project_id, person, session, ts) in [
        (&a, "anon", "s1", "2026-03-28 23:30:00"),
        (&a, "identified", "s1", "2026-03-29 01:30:00"),
        (&a, "identified", "s2", "2026-03-29 22:30:00"),
        (&b, "other", "s3", "2026-03-29 01:30:00"),
    ] {
        // Use the typed insert API so event data never enters query text.
        #[derive(clickhouse::Row, serde::Serialize)]
        struct Seed<'a> {
            project_id: &'a str,
            #[serde(with = "clickhouse::serde::uuid")]
            uuid: uuid::Uuid,
            event: &'a str,
            distinct_id: &'a str,
            session_id: &'a str,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            ts: chrono::DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            client_ts: chrono::DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            sent_at: chrono::DateTime<Utc>,
            #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
            received_at: chrono::DateTime<Utc>,
            properties: String,
            person_properties: String,
            groups: std::collections::BTreeMap<String, String>,
            release: &'a str,
            trace_id: &'a str,
            span_id: &'a str,
            batch_id: &'a str,
            #[serde(with = "clickhouse::serde::chrono::datetime")]
            expire_at: chrono::DateTime<Utc>,
        }
        let mut insert = admin
            .insert_unescaped::<Seed<'_>>("turmeric.events")
            .await
            .unwrap();
        let ts = format!("{}Z", ts.replace(' ', "T")).parse().unwrap();
        insert
            .write(&Seed {
                project_id,
                uuid: uuid::Uuid::new_v4(),
                event,
                distinct_id: person,
                session_id: session,
                ts,
                client_ts: ts,
                sent_at: ts,
                received_at: ts,
                properties: if person == "anon" {
                    json!({"n":2,"s":"first","flag":true,"when":"2026-03-29T00:00:00Z", (hostile):hostile}).to_string()
                } else {
                    json!({"n":8,"s":"second","flag":false,"when":"2026-03-30T00:00:00Z", (hostile):hostile}).to_string()
                },
                person_properties: if person == "anon" {
                    json!({"plan":"old", "nullable":null}).to_string()
                } else if project_id == &b {
                    json!({"plan":"foreign", "foreign_only":true}).to_string()
                } else {
                    json!({"plan":"paid", "score":8, "flag":true, "when":"2026-03-30T00:00:00Z", "nullable":null, (hostile):hostile}).to_string()
                },
                groups: std::collections::BTreeMap::new(),
                release: "",
                trace_id: "",
                span_id: "",
                batch_id: "",
                expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
            })
            .await
            .unwrap();
        insert.end().await.unwrap();
    }
    let mut input = insight(event);
    let turmeric_query::InsightKind::Trends(trends) = &mut input.insight else {
        unreachable!()
    };
    trends.series = [
        turmeric_query::Math::Total,
        turmeric_query::Math::UniqueSessions,
        turmeric_query::Math::UniquePersons,
    ]
    .into_iter()
    .map(|math| turmeric_query::Series::Event {
        name: event.into(),
        math,
    })
    .collect();
    let compiled = compile(&input, context(&a)).unwrap();
    let output = compiled.execute(&reader).await.unwrap();
    let turmeric_query::QueryResult::Trends(before) = &output else {
        panic!("expected Trends")
    };
    assert_eq!(
        serde_json::to_value(&output).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    let starts: Vec<_> = ["2026-03-28T23:00:00Z", "2026-03-29T22:00:00Z"]
        .into_iter()
        .map(|v| {
            v.parse::<chrono::DateTime<Utc>>()
                .unwrap()
                .timestamp_millis()
        })
        .collect();
    assert_eq!(
        before.series[0].buckets,
        vec![
            turmeric_query::Bucket {
                start_ms: starts[0],
                value: Some(2.into())
            },
            turmeric_query::Bucket {
                start_ms: starts[1],
                value: Some(1.into())
            }
        ]
    );
    assert_eq!(
        before.series[1]
            .buckets
            .iter()
            .map(|b| b.value.clone())
            .collect::<Vec<_>>(),
        [Some(1.into()), Some(1.into())]
    );
    assert_eq!(
        before.series[2]
            .buckets
            .iter()
            .map(|b| b.value.clone())
            .collect::<Vec<_>>(),
        [Some(2.into()), Some(1.into())]
    );
    admin.query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'anon', 'identified', 1, now() + INTERVAL 1 DAY)").bind(&a).execute().await.unwrap();
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{a}`"
        ))
        .execute()
        .await
        .unwrap();
    let after = compiled
        .execute(&reader)
        .await
        .map(|result| match result {
            turmeric_query::QueryResult::Trends(result) => result,
            _ => panic!("expected Trends"),
        })
        .unwrap();
    assert_eq!(
        after.series[2]
            .buckets
            .iter()
            .map(|b| b.value.clone())
            .collect::<Vec<_>>(),
        [Some(1.into()), Some(1.into())]
    );
    // Even a mismatched authenticated reader cannot read the other project.
    let turmeric_query::InsightKind::Trends(trends) = &mut input.insight else {
        unreachable!()
    };
    trends.series = vec![turmeric_query::Series::Event {
        name: event.into(),
        math: turmeric_query::Math::Total,
    }];
    let error = compile(&input, context(&b))
        .unwrap()
        .execute(&reader)
        .await
        .expect_err("a project-A reader cannot execute project-B SQL");
    assert!(
        error.to_string().contains("different read capability"),
        "{error}"
    );
    for (kind, expected) in [
        ("sum", 10.0),
        ("avg", 5.0),
        ("min", 2.0),
        ("max", 8.0),
        ("median", 5.0),
        ("percentile", 6.5),
        ("unique_property", 2.0),
    ] {
        let mut document = serde_json::to_value(insight(event)).unwrap();
        document["insight"]["series"][0]["math"] = if kind == "percentile" {
            json!({"type":kind,"key":"n","p":75})
        } else {
            json!({"type":kind,"key":"n"})
        };
        let input: Insight = serde_json::from_value(document).unwrap();
        let result = compile(&input, context(&a))
            .unwrap()
            .execute(&reader)
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        assert_eq!(
            result.series[0].buckets[0].value.as_ref().unwrap().as_f64(),
            Some(expected),
            "{kind}"
        );
    }
    for (key, operator, values, expected) in [
        (
            "s",
            "is",
            json!([{"type":"string","value":"first"},{"type":"string","value":"other"}]),
            1,
        ),
        ("s", "is_not", json!([{"type":"string","value":"first"}]), 2),
        ("s", "contains", json!([{"type":"string","value":"irs"}]), 1),
        (
            "s",
            "not_contains",
            json!([{"type":"string","value":"irs"}]),
            2,
        ),
        ("s", "regex", json!([{"type":"string","value":"^fir"}]), 1),
        (
            "s",
            "not_regex",
            json!([{"type":"string","value":"^fir"}]),
            2,
        ),
        ("n", "gt", json!([{"type":"number","value":2}]), 2),
        ("n", "gte", json!([{"type":"number","value":2}]), 3),
        ("n", "lt", json!([{"type":"number","value":8}]), 1),
        ("n", "lte", json!([{"type":"number","value":8}]), 3),
        ("flag", "is", json!([{"type":"bool","value":true}]), 1),
        (
            "when",
            "lt",
            json!([{"type":"date_time","value":"2026-03-30T00:00:00Z"}]),
            1,
        ),
        ("absent", "is_set", json!([]), 0),
        ("absent", "is_not_set", json!([]), 3),
        ("n", "is", json!([{"type":"string","value":"2"}]), 0),
    ] {
        let mut document = serde_json::to_value(insight(event)).unwrap();
        document["filters"] =
            json!([{"source":"event","key":key,"operator":operator,"values":values}]);
        let input: Insight = serde_json::from_value(document).unwrap();
        let result = compile(&input, context(&a))
            .unwrap()
            .execute(&reader)
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        let total: u64 = result.series[0]
            .buckets
            .iter()
            .map(|b| b.value.as_ref().unwrap().as_u64().unwrap())
            .sum();
        assert_eq!(total, expected, "{key} {operator}");
    }
    for kind in ["sum", "avg", "min", "max", "median", "percentile"] {
        let mut document = serde_json::to_value(insight(event)).unwrap();
        document["insight"]["series"][0]["math"] = if kind == "percentile" {
            json!({"type":kind,"key":"absent","p":75})
        } else {
            json!({"type":kind,"key":"absent"})
        };
        let input: Insight = serde_json::from_value(document).unwrap();
        let result = compile(&input, context(&a))
            .unwrap()
            .execute(&reader)
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        assert_eq!(result.series[0].buckets.len(), 2);
        for bucket in &result.series[0].buckets {
            if kind == "sum" {
                assert_eq!(bucket.value.as_ref().and_then(|v| v.as_f64()), Some(0.0));
            } else {
                assert_eq!(bucket.value, None, "{kind}");
            }
        }
    }
    // Latest snapshots follow identity resolution, including the earlier anonymous event.
    for (key, operator, values, expected) in [
        ("plan", "is", json!([{"type":"string","value":"paid"}]), 3),
        ("plan", "is", json!([{"type":"string","value":"old"}]), 0),
        (
            "plan",
            "is_not",
            json!([{"type":"string","value":"old"},{"type":"string","value":"paid"}]),
            0,
        ),
        (
            "plan",
            "contains",
            json!([{"type":"string","value":"ai"}]),
            3,
        ),
        (
            "plan",
            "not_contains",
            json!([{"type":"string","value":"ai"}]),
            0,
        ),
        ("plan", "regex", json!([{"type":"string","value":"^pa"}]), 3),
        (
            "plan",
            "not_regex",
            json!([{"type":"string","value":"^pa"}]),
            0,
        ),
        ("score", "gt", json!([{"type":"number","value":7}]), 3),
        ("score", "gte", json!([{"type":"number","value":8}]), 3),
        ("score", "lt", json!([{"type":"number","value":8}]), 0),
        ("score", "lte", json!([{"type":"number","value":8}]), 3),
        ("flag", "is", json!([{"type":"bool","value":true}]), 3),
        (
            "when",
            "gte",
            json!([{"type":"date_time","value":"2026-03-30T00:00:00Z"}]),
            3,
        ),
        ("plan", "is_set", json!([]), 3),
        ("nullable", "is_set", json!([]), 0),
        ("nullable", "is_not_set", json!([]), 3),
        ("absent", "is_not_set", json!([]), 3),
        ("foreign_only", "is_set", json!([]), 0),
        ("score", "is", json!([{"type":"string","value":"8"}]), 0),
        ("flag", "is", json!([{"type":"number","value":1}]), 0),
        (
            "plan",
            "lt",
            json!([{"type":"date_time","value":"2026-03-30T00:00:00Z"}]),
            0,
        ),
    ] {
        let mut document = serde_json::to_value(insight(event)).unwrap();
        document["filters"] =
            json!([{"source":"person","key":key,"operator":operator,"values":values}]);
        let input: Insight = serde_json::from_value(document).unwrap();
        let compiled = compile(&input, context(&a)).unwrap();
        assert_eq!(compiled.sql().matches("FROM turmeric.events").count(), 2);
        assert_eq!(
            compiled
                .sql()
                .matches("WHERE project_id = {project:String}")
                .count(),
            2
        );
        let result = compiled
            .execute(&reader)
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        let total: u64 = result.series[0]
            .buckets
            .iter()
            .map(|b| b.value.as_ref().unwrap().as_u64().unwrap())
            .sum();
        assert_eq!(total, expected, "person {key} {operator}");
        // The nested profile source is guarded even without tenant row policies.
        let result = compiled
            .execute(&ProjectReadCapability::new(admin.clone(), a.clone()))
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        let total: u64 = result.series[0]
            .buckets
            .iter()
            .map(|b| b.value.as_ref().unwrap().as_u64().unwrap())
            .sum();
        assert_eq!(total, expected, "admin person {key} {operator}");
    }
    for source in ["event", "person"] {
        let mut document = serde_json::to_value(insight(event)).unwrap();
        document["filters"] = json!([{"source":source,"key":hostile,"operator":"is","values":[{"type":"string","value":hostile}]}]);
        let input: Insight = serde_json::from_value(document.clone()).unwrap();
        let compiled = compile(&input, context(&a)).unwrap();
        assert!(!compiled.sql().contains(hostile));
        let result = compiled
            .execute(&ProjectReadCapability::new(admin.clone(), a.clone()))
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        let total: u64 = result.series[0]
            .buckets
            .iter()
            .map(|b| b.value.as_ref().unwrap().as_u64().unwrap())
            .sum();
        assert_eq!(total, 3, "injected {source} property");
        document["filters"] = json!([]);
        document["insight"]["series"][0]["math"] = json!({"type":"unique_property","key":hostile});
        let input: Insight = serde_json::from_value(document).unwrap();
        let result = compile(&input, context(&a))
            .unwrap()
            .execute(&reader)
            .await
            .map(|result| match result {
                turmeric_query::QueryResult::Trends(result) => result,
                _ => panic!("expected Trends"),
            })
            .unwrap();
        assert_eq!(result.series[0].buckets[0].value, Some(1.into()));
    }
    turmeric_chaccess::deprovision(&admin, &project)
        .await
        .unwrap();
}
