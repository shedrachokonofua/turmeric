//! Throwaway evidence for the compact-JSON read bound. Removed before the
//! merge. With the CI services up:
//!
//! ```text
//! TURMERIC_CLICKHOUSE_URL=http://127.0.0.1:8123 \
//!   cargo run -p turmeric-query --example budget_probe --release -- 40000
//! ```
//!
//! Seeds one project with that many distinct `plan` labels, then runs the same
//! trends breakdown with the 1 MiB job budget and without one, printing the
//! resident set after each.
use serde_json::json;


use turmeric_query::{CompileContext, Insight, QueryResult, ResultBudget, compile, is_result_too_large};

fn insight() -> Insight {
    serde_json::from_value(json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-04-01T00:00:00Z", "until": "2026-04-08T00:00:00Z"},
        "interval": "day",
        "insight": {
            "kind": "trends",
            "series": [{"source": "event", "name": "$pageview", "math": {"type": "total"}}],
            "breakdown": {"by": "event", "key": "plan"},
            "display": "line"
        }
    }))
    .unwrap()
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("VmRSS:")?
                    .split_whitespace()
                    .next()?
                    .parse()
                    .ok()
            })
        })
        .unwrap_or(0)
}

#[tokio::main]
async fn main() {
    let url = std::env::var("TURMERIC_CLICKHOUSE_URL").expect("TURMERIC_CLICKHOUSE_URL");
    let labels: u64 = std::env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(40_000);
    let admin = clickhouse::Client::default().with_url(&url);
    for statement in include_str!("../../../../schema/001_initial.sql")
        .split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
    {
        admin.query(statement).execute().await.expect("schema");
    }
    let project = format!("probe-{}", uuid::Uuid::new_v4().simple());
    seed(&admin, &project, labels).await;
    let compiled = compile(
        &insight(),
        CompileContext {
            project_id: &project,
            timezone: "UTC",
            now: "2026-04-08T00:00:00Z".parse().unwrap(),
        },
    )
    .expect("compiles");
    let reader = clickhouse::Client::default().with_url(url);
    println!("labels {labels} rss before {} KiB", rss_kib());

    let capped = compiled
        .execute_measured(&reader, None, None, None, Some(ResultBudget::job()))
        .await;
    match &capped {
        Ok(measured) => {
            let QueryResult::Trends(result) = &measured.result else {
                unreachable!()
            };
            println!(
                "capped ok series {} json {} rss {} KiB",
                result.series.len(),
                serde_json::to_vec(&measured.result).unwrap().len(),
                rss_kib()
            );
        }
        Err(error) => println!(
            "capped refused too_large {} ({error}) rss {} KiB",
            is_result_too_large(error),
            rss_kib()
        ),
    }

    let open = compiled.execute(&reader).await;
    match &open {
        Ok(result) => {
            let QueryResult::Trends(trends) = result else {
                unreachable!()
            };
            println!(
                "uncapped ok series {} json {} rss {} KiB",
                trends.series.len(),
                serde_json::to_vec(result).unwrap().len(),
                rss_kib()
            );
        }
        Err(error) => println!("uncapped error {error} rss {} KiB", rss_kib()),
    }
}

async fn seed(admin: &clickhouse::Client, project: &str, labels: u64) {
    let ts = "2026-04-02 12:00:00.000";
    let sql = format!(
        "INSERT INTO turmeric.events \
         (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, received_at, \
          properties, person_properties, release, trace_id, span_id, batch_id, expire_at) \
         SELECT '{project}', generateUUIDv4(), '$pageview', toString(number), '', \
         toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), \
         toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), \
         concat('{{\"plan\":', toJSONString(concat('label-', toString(number))), '}}'), \
         '{{}}', '', '', '', 'probe', now() + INTERVAL 1 DAY \
         FROM numbers({labels})"
    );
    admin.query(&sql).execute().await.expect("seed");
}
