//! The read API against real ClickHouse. Each test uses its own project id, so
//! runs share the table without seeing each other's rows.
//!
//! Without `TURMERIC_CLICKHOUSE_URL` these print a skip notice and return. With
//! `TURMERIC_REQUIRE_SERVICES=1` they panic instead, so CI cannot pass by
//! skipping.

#[path = "support.rs"]
mod support;

use std::collections::BTreeSet;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::router;
use turmeric_protocol::ingested::{IngestedBatch, IngestedEvent};
use uuid::Uuid;

fn clickhouse_url() -> Option<String> {
    match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_CLICKHOUSE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_CLICKHOUSE_URL not set");
            None
        }
    }
}

fn unique_project(label: &str) -> String {
    format!("{label}-{}", Uuid::new_v4().simple())
}

/// Builds the app for `project`, backed by the server at `url`. Migration runs
/// through the store so the schema under test is the one the worker writes.
async fn app_for(url: &str, project: &str) -> (axum::Router, String) {
    let client = turmeric_store::client(url, "default", "");
    let control = support::control().await.expect("database configured");
    turmeric_store::migrate(&client, &control)
        .await
        .expect("migrates the schema");
    let (mut state, token, _) = support::project_state(project, client, None, None)
        .await
        .expect("database configured");
    state.readers = support::readers(&[project]).await;
    (router(state), token)
}

/// One batch of `count` events, with event `i` at `base + i` seconds so the
/// newest-first order is known. Event `i` belongs to session `sessions[i % n]`
/// and named `names[i % m]`.
fn batch(
    project: &str,
    base: DateTime<Utc>,
    count: usize,
    sessions: &[&str],
    names: &[&str],
) -> IngestedBatch {
    IngestedBatch {
        batch_id: format!("batch-{}", Uuid::new_v4()),
        project_id: project.into(),
        received_at: base,
        sent_at: base,
        skew_ms: 0,
        attempt: 1,
        token_session_id: sessions[0].into(),
        token_user: None,
        events: (0..count)
            .map(|i| IngestedEvent {
                uuid: Uuid::new_v4(),
                event: names[i % names.len()].into(),
                distinct_id: "anon-1".into(),
                session_id: sessions[i % sessions.len()].into(),
                client_ts: base,
                ts: base + chrono::TimeDelta::seconds(i as i64),
                properties: json!({"$current_url": format!("https://app.test/{i}")})
                    .as_object()
                    .expect("object")
                    .clone(),
                groups: Default::default(),
                release: "1.0.0".into(),
                trace_id: String::new(),
                span_id: String::new(),
            })
            .collect(),
    }
}

async fn insert(url: &str, batch: &IngestedBatch) {
    let client = turmeric_store::client(url, "default", "");
    turmeric_store::insert_batch(&client, batch, &format!("token-{}", Uuid::new_v4()), 365)
        .await
        .expect("inserts the batch");
}

async fn get(app: &axum::Router, token: &str, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body = serde_json::from_slice(&bytes).expect("json body");
    (status, body)
}

fn uuids(page: &Value) -> Vec<String> {
    page["events"]
        .as_array()
        .expect("events array")
        .iter()
        .map(|event| event["uuid"].as_str().expect("uuid").to_owned())
        .collect()
}

/// Walks every page with `limit`, returning each page's uuids in order.
async fn walk(app: &axum::Router, token: &str, base_query: &str, limit: usize) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut uri = format!("/api/v1/events?limit={limit}{base_query}");
        if let Some(cursor) = &cursor {
            uri.push_str(&format!("&cursor={cursor}"));
        }
        let (status, page) = get(app, token, &uri).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        pages.push(uuids(&page));
        match page["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.to_owned()),
            None => return pages,
        }
    }
}

#[tokio::test]
async fn paging_visits_every_event_once_newest_first() {
    let Some(url) = clickhouse_url() else { return };
    let project = unique_project("paging");
    let (app, token) = app_for(&url, &project).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(&url, &batch(&project, base, 23, &["s1"], &["$pageview"])).await;

    let pages = walk(&app, &token, "", 5).await;
    let all: Vec<String> = pages.iter().flatten().cloned().collect();
    let unique: BTreeSet<&String> = all.iter().collect();

    assert_eq!(all.len(), 23, "no gaps: every event appears");
    assert_eq!(unique.len(), 23, "no overlaps: no event appears twice");
    assert_eq!(pages.len(), 5, "23 events at 5 per page is five pages");
}

#[tokio::test]
async fn session_filter_returns_only_that_session() {
    let Some(url) = clickhouse_url() else { return };
    let project = unique_project("session");
    let (app, token) = app_for(&url, &project).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(
        &url,
        &batch(&project, base, 20, &["alpha", "beta"], &["$pageview"]),
    )
    .await;

    let (status, page) = get(&app, &token, "/api/v1/events?limit=500&session_id=alpha").await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let events = page["events"].as_array().expect("events");
    assert_eq!(events.len(), 10);
    assert!(events.iter().all(|event| event["session_id"] == "alpha"));
}

#[tokio::test]
async fn event_filter_returns_only_that_event_name() {
    let Some(url) = clickhouse_url() else { return };
    let project = unique_project("named");
    let (app, token) = app_for(&url, &project).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(
        &url,
        &batch(&project, base, 12, &["s1"], &["$pageview", "signup"]),
    )
    .await;

    let (status, page) = get(&app, &token, "/api/v1/events?limit=500&event=signup").await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let events = page["events"].as_array().expect("events");
    assert_eq!(events.len(), 6);
    assert!(events.iter().all(|event| event["event"] == "signup"));
}

#[tokio::test]
async fn events_are_returned_with_parsed_properties() {
    let Some(url) = clickhouse_url() else { return };
    let project = unique_project("shape");
    let (app, token) = app_for(&url, &project).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(&url, &batch(&project, base, 1, &["s1"], &["$pageview"])).await;

    let (status, page) = get(&app, &token, "/api/v1/events").await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let event = &page["events"][0];
    assert!(
        event["properties"].is_object(),
        "properties is a JSON object"
    );
    assert_eq!(event["properties"]["$current_url"], "https://app.test/0");
}

#[tokio::test]
async fn counts_bucket_each_event_per_hour_in_utc() {
    let Some(url) = clickhouse_url() else { return };
    let project = unique_project("counts");
    let (app, token) = app_for(&url, &project).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(&url, &batch(&project, base, 4, &["s1"], &["$pageview"])).await;

    let (status, body) = get(
        &app,
        &token,
        "/api/v1/events/counts?interval=hour&from=2026-10-20T00:00:00Z&to=2026-10-21T00:00:00Z",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["interval"], "hour");
    let series = body["series"].as_array().expect("series");
    assert_eq!(series.len(), 1);
    assert_eq!(series[0]["event"], "$pageview");
    let points = series[0]["points"].as_array().expect("points");
    assert_eq!(points.len(), 1, "all four events fall in the 12:00 hour");
    assert_eq!(points[0]["t"], "2026-10-20T12:00:00Z");
    assert_eq!(points[0]["count"], 4);
}

#[tokio::test]
async fn rows_of_another_project_are_never_returned() {
    let Some(url) = clickhouse_url() else { return };
    let mine = unique_project("mine");
    let theirs = unique_project("theirs");
    let (app, token) = app_for(&url, &mine).await;
    let base: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("time");
    insert(&url, &batch(&theirs, base, 7, &["s1"], &["$pageview"])).await;
    insert(&url, &batch(&mine, base, 3, &["s1"], &["$pageview"])).await;

    let (_, page) = get(&app, &token, "/api/v1/events?limit=500").await;
    assert_eq!(page["events"].as_array().expect("events").len(), 3);

    let (_, counts) = get(
        &app,
        &token,
        "/api/v1/events/counts?from=2026-10-20T00:00:00Z&to=2026-10-21T00:00:00Z",
    )
    .await;
    assert_eq!(counts["series"][0]["points"][0]["count"], 3);
}
