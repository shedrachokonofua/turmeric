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
        (json!({"type":kind,"key":"n","p":75}), format!("{function}(if(toString(JSONType(properties, {key})) IN ('Int64', 'UInt64', 'Float64'), JSONExtract(properties, {key}, 'Nullable(Float64)'), NULL))"))
    })) {
        let mut math = math;
        if math["type"] != "percentile" { math.as_object_mut().unwrap().remove("p"); }
        let input: Insight = serde_json::from_value(json!({
            "version":1,"date_range":{"type":"absolute","since":"2026-03-28T00:00:00Z","until":"2026-03-31T00:00:00Z"},
            "interval":"day","insight":{"kind":"trends","series":[{"source":"event","name":"visit","math":math}],"display":"line"}
        })).unwrap();
        let compiled = compile(&input, CompileContext { project_id:"a", timezone:"UTC", now:Utc::now() }).unwrap();
        assert_eq!(compiled.sql(), format!("SELECT series, bucket, value FROM (\nSELECT toUInt32(0) AS series, toUnixTimestamp64Milli(toDateTime64(toStartOfInterval(ts, INTERVAL 1 DAY, {{timezone:String}}), 3)) AS bucket, ifNull(toJSONString({expression}), 'null') AS value\nFROM (SELECT * FROM turmeric.events WHERE project_id = {{project:String}})\nWHERE event = {{event_0:String}} AND ts >= fromUnixTimestamp64Milli({{since:Int64}}) AND ts < fromUnixTimestamp64Milli({{until:Int64}})\nGROUP BY bucket\n) ORDER BY series, bucket"));
    }
}
