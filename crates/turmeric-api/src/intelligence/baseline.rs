//! Compare complete UTC hours. Keep session exposure paired with its outcome.
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) const QUERY: &str = r#"
WITH toDateTime(?) AS stop, ? AS product
SELECT category,toInt64(toUnixTimestamp(bucket)) AS hour,
 count() AS total,countIf(moment>toDateTime(0)) AS affected,
 if(uniqExact(ver)=1,any(ver),'') AS build,
 argMaxIf(session_id,moment,moment>toDateTime(0)) AS sid,
 toUnixTimestamp64Milli(max(moment)) AS at_ms,
 quantileExact(0.75)(latency) AS p75
FROM (
 SELECT session_id,toStartOfHour(ts) AS bucket,argMax(release,ts) AS ver,
 maxIf(ts,event IN ('$error_click','$api_error_click','$exception')) AS errors,
 maxIf(ts,event IN ('$rageclick','$dead_click','$slow_click')) AS friction,
 countIf(event='$outcome')>0 AS attempted,
 maxIf(ts,event='$outcome' AND JSONHas(properties,'ok') AND NOT JSONExtractBool(properties,'ok')) AS failed,
 maxIf(ts,event='$responsive_issue') AS responsive,
 maxIf(ts,event IN ('$coverage','$replay_blocked') OR empty(release)) AS degraded,
 maxIf(ts,event='$lcp') AS measured,max(duration) AS latency,
 countIf(event!='$lcp')>0 AS exposed
 FROM (
 SELECT session_id,ts,event,properties,release,0. AS duration FROM turmeric.events
 WHERE project_id=product AND ts>=stop-INTERVAL 673 HOUR AND ts<stop
 UNION ALL SELECT session_id,ts,'$exception','{}',release,0. FROM turmeric.errors
 WHERE project_id=product AND ts>=stop-INTERVAL 673 HOUR AND ts<stop AND (kind!='console' OR level='error')
 UNION ALL SELECT session_id,ts,'$lcp','{}',release,value FROM turmeric.vitals
 WHERE project_id=product AND ts>=stop-INTERVAL 673 HOUR AND ts<stop AND lower(name)='lcp' AND isFinite(value) AND value>0)
 WHERE session_id!='' GROUP BY session_id,bucket)
 ARRAY JOIN ['error_spike','frustration_spike','action_failure','responsive','instrumentation','lcp_latency'] AS category,
 [errors,friction,failed,responsive,degraded,measured] AS moment
 WHERE if(category='lcp_latency',latency>0,exposed) AND (category!='action_failure' OR attempted)
 GROUP BY category,bucket"#;

#[derive(clickhouse::Row, serde::Deserialize, Default)]
pub(super) struct Hour {
    category: String,
    hour: i64,
    total: u64,
    affected: u64,
    build: String,
    sid: String,
    at_ms: i64,
    p75: f64,
}
pub(super) struct Assessment {
    pub category: String,
    pub affected: u64,
    pub sid: String,
    pub release: String,
    pub active: bool,
    pub enough: bool,
    pub impact: Value,
}
fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values.get(values.len() / 2).copied().unwrap_or_default()
}
pub(super) fn assess(history: Vec<Hour>, window: i64) -> Vec<Assessment> {
    let pivot = window - 3600;
    let mut groups = BTreeMap::<String, Vec<Hour>>::new();
    for row in history {
        groups.entry(row.category.clone()).or_default().push(row)
    }
    let mut results = vec![];
    for (category, mut rows) in groups {
        let current = rows
            .iter()
            .position(|r| r.hour == pivot)
            .map(|i| rows.swap_remove(i))
            .unwrap_or_default();
        let mut period = "28d";
        let mut sample: Vec<_> = rows.iter().collect();
        for (label, seconds) in [("weekday_hour", 604800), ("hour", 86400), ("7d", 0)] {
            let candidate: Vec<_> = rows
                .iter()
                .filter(|r| {
                    if seconds == 0 {
                        pivot - r.hour <= 604800
                    } else {
                        (pivot - r.hour) % seconds == 0
                    }
                })
                .collect();
            if candidate.len() >= 3 && candidate.iter().map(|r| r.total).sum::<u64>() >= 30 {
                period = label;
                sample = candidate;
                break;
            }
        }
        let previous = rows
            .iter()
            .filter(|r| !r.build.is_empty() && r.build != current.build)
            .max_by_key(|r| r.hour)
            .map(|r| &r.build);
        if let Some(release) = previous
            && !current.build.is_empty()
        {
            let prior_release: Vec<_> = rows.iter().filter(|r| r.build == *release).collect();
            if prior_release.len() >= 3 && prior_release.iter().map(|r| r.total).sum::<u64>() >= 30
            {
                sample = prior_release;
                period = "previous_release";
            }
        }
        let total = sample.iter().map(|r| r.total).sum::<u64>();
        let prior = sample.iter().map(|r| r.affected).sum::<u64>();
        let baseline = (prior as f64 + 0.5) / (total as f64 + 1.);
        let rate = (current.affected as f64 + 5. * baseline) / (current.total as f64 + 5.);
        let latency = category == "lcp_latency";
        let center = median(sample.iter().map(|r| r.p75).collect());
        let mad = median(sample.iter().map(|r| (r.p75 - center).abs()).collect());
        let enough = current.total >= 5 && total >= 30 && sample.len() >= 3;
        let active = enough
            && if latency {
                current.p75 > center + (4.45 * mad).max(250.)
            } else {
                current.affected >= 3 && rate > 1.5 * baseline && rate - baseline > 0.02
            };
        let impact = json!({"window_end":window,"baseline":period,"affected":current.affected,"exposed":current.total,"baseline_affected":prior,"baseline_exposed":total,"at_ms":current.at_ms,"previous_release":previous,"smoothed_rate":rate,"baseline_rate":baseline,"p75_ms":latency.then_some(current.p75),"median_ms":latency.then_some(center),"mad_ms":latency.then_some(mad)});
        if category == "error_spike" {
            let same: Vec<_> = rows
                .iter()
                .filter(|r| (pivot - r.hour) % 86400 == 0)
                .collect();
            let expected = median(same.iter().map(|r| r.total as f64).collect());
            let reliable = same.len() >= 21 && expected >= 5.;
            results.push(Assessment{category:"telemetry_gap".into(),affected:expected as u64,sid:String::new(),release:current.build.clone(),active:reliable&&current.total==0,enough:reliable,impact:json!({"window_end":window,"expected_sessions":expected,"exposed":current.total,"affected":0,"baseline_exposed":total,"baseline_affected":0,"baseline":"hour"})});
        }
        results.push(Assessment {
            category,
            affected: current.affected,
            sid: current.sid,
            release: current.build,
            active,
            enough,
            impact,
        })
    }
    results
}
#[test]
fn low_volume_spike_and_gap() {
    let make = |n: i64| Hour {
        category: "error_spike".into(),
        hour: 3600 - n * 86400,
        total: 10,
        affected: if n == 0 { 4 } else { 0 },
        ..Default::default()
    };
    let history = (0..=28).map(make).collect();
    let rows = assess(history, 7200);
    assert!(rows.iter().any(|r| r.category == "error_spike" && r.active));
    assert!(
        assess((1..=28).map(make).collect(), 7200)
            .iter()
            .any(|r| r.category == "telemetry_gap" && r.active)
    );
}
