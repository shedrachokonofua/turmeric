use chrono::Utc;
use serde_json::json;
use turmeric_query::{CompileContext, Insight, compile};

#[test]
fn aggregate_sql_goldens() {
    for (math, expression) in [
        (json!({"type":"total"}), "count()".to_owned()),
        (json!({"type":"unique_sessions"}), "uniqExact(session_id)".to_owned()),
        (json!({"type":"unique_persons"}), "uniqExact(dictGetOrDefault('turmeric.person_identity_a', 'person_id', tuple(distinct_id), distinct_id))".to_owned()),
        (json!({"type":"unique_property","key":"n"}), "uniqExactIf(JSONExtractRaw(properties, {p4:String}), JSONHas(properties, {p4:String}) AND JSONType(properties, {p4:String}) != 'Null')".to_owned()),
    ].into_iter().chain([
        ("sum", "sum"), ("avg", "avgOrNull"), ("min", "minOrNull"),
        ("max", "maxOrNull"), ("median", "quantileExactInclusiveOrNull(0.5)"),
        ("percentile", "quantileExactInclusiveOrNull({p4:Float64})"),
    ].into_iter().map(|(kind, function)| {
        let key = if kind == "percentile" { "{p5:String}" } else { "{p4:String}" };
        let aggregate = format!("{function}(if(toString(JSONType(properties, {key})) IN ('Int64', 'UInt64', 'Double'), JSONExtract(properties, {key}, 'Nullable(Float64)'), NULL))");
        let aggregate = if kind == "sum" { format!("ifNull({aggregate}, 0)") } else { aggregate };
        (json!({"type":kind,"key":"n","p":75}), aggregate)
    })) {
        let mut math = math;
        if math["type"] != "percentile" { math.as_object_mut().unwrap().remove("p"); }
        let input: Insight = serde_json::from_value(json!({
            "version":1,"date_range":{"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
            "interval":"day","insight":{"kind":"trends","series":[{"source":"event","name":"visit","math":math}],"display":"line"}
        })).unwrap();
        let compiled = compile(&input, CompileContext { project_id:"a", timezone:"UTC", now:Utc::now(), test_account_filters: &[], leaf: Default::default() }).unwrap();
        assert_eq!(compiled.sql(), format!("SELECT series, window, bucket, value FROM (\nSELECT toUInt32(0) AS series, toUInt8(0) AS window, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {{timezone:String}}), 3)) AS bucket, ifNull(toJSONString({expression}), 'null') AS value\nFROM (SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {{project:String}})\nWHERE event = {{event_0:String}} AND ts >= fromUnixTimestamp64Milli({{since:Int64}}) AND ts < fromUnixTimestamp64Milli({{until:Int64}})\nGROUP BY bucket\n) ORDER BY series, window, bucket"));
    }
}

#[test]
fn predicate_sql_goldens() {
    for (operator, value, comparison) in [
        (
            "is",
            json!({"type":"string","value":"x"}),
            "JSONExtractString(properties, {p4:String}) = {p5:String}",
        ),
        (
            "contains",
            json!({"type":"string","value":"x"}),
            "position(JSONExtractString(properties, {p4:String}), {p5:String}) > 0",
        ),
        (
            "regex",
            json!({"type":"string","value":"x"}),
            "match(JSONExtractString(properties, {p4:String}), {p5:String})",
        ),
        (
            "is",
            json!({"type":"bool","value":true}),
            "JSONExtractBool(properties, {p4:String}) = {p5:Bool}",
        ),
        (
            "gte",
            json!({"type":"date_time","value":"2026-03-30T00:00:00Z"}),
            "parseDateTime64BestEffortOrNull(JSONExtractString(properties, {p4:String}), 3, 'UTC') >= fromUnixTimestamp64Milli({p5:Int64})",
        ),
    ] {
        let input: Insight = serde_json::from_value(json!({
            "version":1,"date_range":{"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
            "filters":[{"source":"event","key":"k","operator":operator,"values":[value]}],
            "interval":"day","insight":{"kind":"trends","series":[{"source":"event","name":"visit","math":{"type":"total"}}],"display":"line"}
        })).unwrap();
        let compiled = compile(
            &input,
            CompileContext {
                project_id: "a",
                timezone: "UTC",
                now: Utc::now(),
                test_account_filters: &[],
                leaf: Default::default(),
            },
        )
        .unwrap();
        let guard = if value["type"] == "bool" {
            "Bool"
        } else {
            "String"
        };
        let expected = format!(
            " AND ((JSONHas(properties, {{p4:String}}) AND JSONType(properties, {{p4:String}}) != 'Null') AND (ifNull((JSONType(properties, {{p4:String}}) = '{guard}') AND ({comparison}), 0)))"
        );
        assert!(compiled.sql().contains(&expected), "{}", compiled.sql());
    }
}

#[test]
fn allowlisted_event_keys_substitute_and_other_reads_do_not() {
    let input: Insight = serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "filters": [
            {"source": "event", "key": "$pathname", "operator": "is", "values": [{"type": "string", "value": "/pricing"}]},
            {"source": "event", "key": "plan", "operator": "is", "values": [{"type": "string", "value": "free"}]},
            {"source": "person", "key": "$pathname", "operator": "is", "values": [{"type": "string", "value": "/pricing"}]},
            {"source": "event", "key": "$host", "operator": "is_set"}
        ],
        "interval": "day",
        "sampling": {"factor": 0.5},
        "insight": {"kind": "trends", "series": [
            {"source": "event", "name": "visit", "math": {"type": "unique_property", "key": "$host"}},
            {"source": "event", "name": "visit", "math": {"type": "sum", "key": "n"}},
            {"source": "event", "name": "visit", "math": {"type": "unique_property", "key": "n"}}
        ], "breakdown": {"by": "event", "key": "$event_type"}, "display": "line"}
    }))
    .unwrap();
    let compiled = compile(
        &input,
        CompileContext {
            project_id: "a",
            timezone: "UTC",
            now: Utc::now(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .unwrap();
    let sql = compiled.sql();
    assert!(
        sql.contains(
            "SELECT *, prop_current_url, prop_pathname, prop_host, prop_event_type FROM turmeric.events WHERE project_id = {project:String}"
        ),
        "{sql}"
    );
    assert!(
        sql.contains(
            ") WHERE cityHash64(project_id, dictGetOrDefault('turmeric.person_identity_a', 'person_id', tuple(distinct_id), distinct_id)) % 1000000 < {sample_kept:UInt64}"
        ),
        "{sql}"
    );
    assert!(sql.contains("prop_pathname = {"), "{sql}");
    assert!(sql.contains("JSONExtractString(properties, {"), "{sql}");
    assert!(sql.contains("replaceAll(toJSONString(prop_host)"), "{sql}");
    assert!(
        sql.contains("replaceAll(toJSONString(prop_event_type)"),
        "{sql}"
    );
    assert!(
        sql.contains("uniqExactIf(JSONExtractRaw(properties, {"),
        "{sql}"
    );
    assert!(
        sql.contains("argMax(person_properties, tuple(ts, uuid)) AS properties"),
        "{sql}"
    );
    assert!(!sql.contains("prop_plan"), "{sql}");
    let predicate = sql.split("GROUP BY person) WHERE ").nth(1).unwrap();
    let predicate = predicate.split(" AND (JSONHas(properties").next().unwrap();
    assert!(
        predicate.contains("JSONExtractString(properties,"),
        "{predicate}"
    );
    assert!(!predicate.contains("prop_"), "{predicate}");
}
