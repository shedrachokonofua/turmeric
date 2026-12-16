//! Closed-minute product aggregates. No raw record is sent to the collector.
use anyhow::Result;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use turmeric_control::Control;
use uuid::Uuid;

const QUERY: &str = r#"
WITH ? AS project, toDateTime(?) AS stop, stop - INTERVAL 1 MINUTE AS ux_window_start,
versions AS (SELECT session_id,argMax(release,ts) AS rev FROM turmeric.events
WHERE project_id=project AND ts>=ux_window_start AND ts<stop GROUP BY session_id),
allowed AS (SELECT rev FROM versions WHERE match(rev,'^[A-Za-z0-9_.-]{1,48}$') GROUP BY rev ORDER BY count() DESC,rev LIMIT 8)
SELECT metric,if(ver IN (SELECT rev FROM allowed),ver,'') AS version,label,count() AS n,sum(x) AS total,
 countIf(x<=0.1) AS a,countIf(x<=1) AS b,countIf(x<=100) AS c,countIf(x<=500) AS d,countIf(x<=2500) AS e
FROM (
SELECT 'sessions' AS metric,rev AS ver,'' AS label,0. AS x FROM versions WHERE session_id!='' AND session_id IN
 (SELECT session_id FROM turmeric.sessions AS s WHERE project_id=project
  AND session_id IN (SELECT session_id FROM versions) GROUP BY session_id
  HAVING minMerge(s.start)>=ux_window_start AND minMerge(s.start)<stop)
UNION ALL
SELECT if(event IN ('$coverage','$replay_blocked'),'capture.coverage','frustration.signals'),release,
 multiIf(event='$replay_blocked','replay_blocked',event!='$coverage',event,
 JSONExtractString(properties,'reason') IN ('replay_blocked','idle_paused','network_body_truncated','errors_rate_capped'),JSONExtractString(properties,'reason'),'other'),0.
 FROM turmeric.events WHERE project_id=project AND ts>=ux_window_start AND ts<stop AND event IN ('$coverage','$replay_blocked','$rageclick','$dead_click','$slow_click','$error_click','$api_error_click','$responsive_issue','$mouse_thrash','$excessive_scroll','$hover_thrash','$field_thrash','$zero_click_page','$inactivity','$back_and_forth')
UNION ALL
SELECT 'errors',release,if(kind IN ('exception','console','unhandledrejection'),kind,'other'),0. FROM turmeric.errors WHERE project_id=project AND ts>=ux_window_start AND ts<stop
UNION ALL
SELECT 'network.duration',rev,if(ifNull(status,0) BETWEEN 100 AND 599,concat(toString(intDiv(ifNull(status,0),100)),'xx'),'unknown'),duration
 FROM turmeric.network LEFT ANY JOIN versions USING(session_id) WHERE project_id=project AND ts>=ux_window_start AND ts<stop AND isFinite(duration)
UNION ALL
SELECT concat('vitals.',lower(name)),release,'',value FROM turmeric.vitals WHERE project_id=project AND ts>=ux_window_start AND ts<stop AND lower(name) IN ('lcp','inp','cls','ttfb') AND isFinite(value)
) GROUP BY metric,version,label"#;

#[derive(clickhouse::Row, serde::Deserialize)]
struct Point {
    metric: String,
    version: String,
    label: String,
    n: u64,
    total: f64,
    a: u64,
    b: u64,
    c: u64,
    d: u64,
    e: u64,
}
fn attr(k: &str, v: &str) -> Value {
    json!({"key":k,"value":{"stringValue":v}})
}
fn payload(id: Uuid, cfg: &Value, end: i64, rows: Vec<Point>) -> Value {
    let mut groups = BTreeMap::<String, BTreeMap<String, Value>>::new();
    for r in rows {
        let metrics = groups.entry(r.version.clone()).or_default();
        let key = match r.metric.as_str() {
            "errors" => "error.kind",
            "frustration.signals" => "signal.kind",
            "network.duration" => "http.response.status_class",
            "capture.coverage" => "coverage.reason",
            _ => "",
        };
        let mut attrs = vec![];
        if !key.is_empty() {
            attrs.push(attr(key, &r.label))
        }
        if !r.version.is_empty() {
            attrs.push(attr("service.version", &r.version))
        }
        let mut add = |name: &str, hist: bool| {
            let field = if hist { "histogram" } else { "sum" };
            let m=metrics.entry(name.to_string()).or_insert_with(||{
 let mut v=json!({"name":format!("turmeric.ux.{name}"),"unit":if hist&&name!="vitals.cls"{"ms"}else{"1"}});
 v[field]=json!({"aggregationTemporality":1,"dataPoints":[]});
 if !hist{v[field]["isMonotonic"]=true.into()}v
 });
            let mut point = json!({"attributes":attrs,"startTimeUnixNano":format!("{}000000000",end-60),"timeUnixNano":format!("{end}000000000")});
            if hist {
                point["count"] = json!(r.n.to_string());
                point["sum"] = json!(r.total);
                point["explicitBounds"] = json!([0.1, 1, 100, 500, 2500]);
                point["bucketCounts"] = json!(
                    [r.a, r.b - r.a, r.c - r.b, r.d - r.c, r.e - r.d, r.n - r.e]
                        .map(|n| n.to_string())
                );
            } else {
                point["asInt"] = json!(r.n.to_string())
            }
            m[field]["dataPoints"].as_array_mut().unwrap().push(point)
        };
        if r.metric == "network.duration" {
            add("network.requests", false)
        }
        add(
            &r.metric,
            r.metric.starts_with("vitals.") || r.metric == "network.duration",
        );
    }
    let mut resources = Vec::new();
    for (version, metrics) in groups {
        let mut attributes = vec![
            attr("turmeric.project_id", &id.to_string()),
            attr("telemetry.sdk.name", "turmeric"),
        ];
        for (key, field) in [
            ("service.name", "service_name"),
            ("service.namespace", "service_namespace"),
            ("deployment.environment.name", "deployment_environment"),
        ] {
            attributes.push(attr(key, cfg[field].as_str().unwrap_or_default()));
        }
        if !version.is_empty() {
            attributes.push(attr("service.version", &version));
        }
        resources.push(json!({
            "resource":{"attributes":attributes},
            "scopeMetrics":[{
                "scope":{"name":"turmeric.ux"},
                "metrics":metrics.into_values().collect::<Vec<_>>()
            }]
        }));
    }
    json!({"resourceMetrics":resources})
}
pub async fn run(control: Control, ch: clickhouse::Client) {
    let Ok(endpoint) = std::env::var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").or_else(|_| {
        std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|v| format!("{}/v1/metrics", v.trim_end_matches('/')))
    }) else {
        return;
    };
    let Ok(http) = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    else {
        return;
    };
    loop {
        let end = chrono::Utc::now().timestamp() / 60 * 60 - 60;
        let ids = sqlx::query_scalar::<_, Uuid>(
            "SELECT project_id FROM otel_export WHERE settings->>'enabled'='true'",
        )
        .fetch_all(control.pool())
        .await;
        match ids {
            Err(e) => tracing::warn!(error=%e,"product settings unavailable"),
            Ok(ids) => {
                for id in ids {
                    let result = export(&control, &ch, &http, &endpoint, id, end).await;
                    if let Err(e) = result {
                        tracing::warn!(error=%e,project=%id,"UX metrics export failed")
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(20)).await;
    }
}
async fn export(
    control: &Control,
    ch: &clickhouse::Client,
    http: &reqwest::Client,
    endpoint: &str,
    id: Uuid,
    end: i64,
) -> Result<()> {
    // Serialize a project's exporters across replicas. Never advance on rejection.
    let mut tx = control.pool().begin().await?;
    let Some((cfg, project, mut counters)) = sqlx::query_as::<_, (Value, String,Value)>(
        "SELECT settings,ch_project_id,counters FROM otel_export JOIN projects ON projects.id=project_id
         WHERE project_id=$1 AND settings->>'enabled'='true'
         AND (last_window IS NULL OR last_window<to_timestamp($2))
         FOR UPDATE OF otel_export SKIP LOCKED",
    )
    .bind(id)
    .bind(end as f64)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(());
    };
    let rows = tokio::time::timeout(
        Duration::from_secs(15),
        ch.query(QUERY).bind(project).bind(end).fetch_all::<Point>(),
    )
    .await??;
    if !rows.is_empty() {
        let mut data = payload(id, &cfg, end, rows);
        accumulate(&mut data, &mut counters, end);
        http.post(endpoint)
            .json(&data)
            .send()
            .await?
            .error_for_status()?;
    }
    sqlx::query(
        "UPDATE otel_export SET last_window=to_timestamp($2),counters=$3 WHERE project_id=$1",
    )
    .bind(id)
    .bind(end as f64)
    .bind(counters)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

// Augur differences monotonic sums. Keep histogram buckets as minute deltas.
fn accumulate(data: &mut Value, counters: &mut Value, end: i64) {
    for resource in data["resourceMetrics"].as_array_mut().into_iter().flatten() {
        for metric in resource["scopeMetrics"][0]["metrics"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            let name = metric["name"].clone();
            let Some(sum) = metric.get_mut("sum") else {
                continue;
            };
            sum["aggregationTemporality"] = json!(2);
            for point in sum["dataPoints"].as_array_mut().into_iter().flatten() {
                let key = json!([name, point["attributes"]]).to_string();
                let state = &mut counters[&key];
                let n = state["n"].as_u64().unwrap_or(0).saturating_add(
                    point["asInt"]
                        .as_str()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0),
                );
                let start = state["start"].as_i64().unwrap_or(end - 60);
                *state = json!({"n":n,"start":start,"seen":end});
                point["startTimeUnixNano"] = json!(format!("{start}000000000"));
                point["asInt"] = json!(n.to_string());
            }
        }
    }
    if let Some(map) = counters.as_object_mut() {
        map.retain(|_, v| v["seen"].as_i64().unwrap_or_default() > end - 86400);
        if map.len() > 2048 {
            map.retain(|_, v| v["seen"] == end)
        }
    }
}

#[test]
fn product_resource_and_delta_buckets() {
    let p = payload(
        Uuid::nil(),
        &json!({"service_name":"orion","service_namespace":"home","deployment_environment":"prod"}),
        120,
        vec![Point {
            metric: "network.duration".into(),
            version: "v2".into(),
            label: "2xx".into(),
            n: 3,
            total: 500.,
            a: 0,
            b: 0,
            c: 1,
            d: 3,
            e: 3,
        }],
    );
    let r = &p["resourceMetrics"][0];
    assert!(r.to_string().contains("orion"));
    let m = &r["scopeMetrics"][0]["metrics"];
    assert_eq!(m.as_array().unwrap().len(), 2);
    assert_eq!(
        m[0]["histogram"]["dataPoints"][0]["bucketCounts"],
        json!(["0", "0", "1", "2", "0", "0"])
    );
    assert!(!p.to_string().contains("session_id"));
    let mut state = json!({});
    let mut first = p.clone();
    accumulate(&mut first, &mut state, 120);
    let mut second = p;
    accumulate(&mut second, &mut state, 180);
    let metrics = &second["resourceMetrics"][0]["scopeMetrics"][0]["metrics"];
    assert_eq!(metrics[1]["sum"]["aggregationTemporality"], 2);
    assert_eq!(metrics[1]["sum"]["dataPoints"][0]["asInt"], "6");
    assert_eq!(metrics[0]["histogram"]["dataPoints"][0]["count"], "3");
    assert!(!QUERY.contains("AS start"));
}
