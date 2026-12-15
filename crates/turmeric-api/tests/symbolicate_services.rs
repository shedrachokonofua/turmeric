//! Authenticated sourcemap upload, then the errors worker, then the ClickHouse row.
//!
//! Skips unless MinIO, NATS and ClickHouse are configured. `TURMERIC_REQUIRE_SERVICES=1`
//! turns a missing service into a failure.

#[path = "support.rs"]
mod support;

use std::time::Duration;

use async_nats::jetstream;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use futures_util::StreamExt as _;
use serde::Deserialize;
use tower::ServiceExt as _;
use turmeric_api::router;
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::{
    STREAM_NAME,
    ingested::{IngestedErrorRecord, IngestedErrors, IngestedStackFrame},
};
use turmeric_store::writer::{self, WriterSettings};
use uuid::Uuid;

const MAP: &[u8] = include_bytes!("../../turmeric-symbolicate/tests/fixtures/a/app.js.map");
const JS: &str = include_str!("../../turmeric-symbolicate/tests/fixtures/a/app.js");

/// Parsed-map cache age for this test; production keeps `CACHE_MAX_AGE`
/// (30 s). It must outlast the first insert so the redelivered store still
/// hits the cache (asserted via the `hit` counter), then the test sleeps past it.
const SHORT_CACHE_AGE: Duration = Duration::from_secs(5);

fn require(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

fn storage() -> Storage {
    Storage::new(&StorageConfig {
        endpoint: std::env::var("TURMERIC_S3_ENDPOINT").unwrap(),
        bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
        region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
            .unwrap_or_else(|_| "minio".into()),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
            .unwrap_or_else(|_| "minio-secret".into()),
    })
    .unwrap()
}

#[tokio::test]
async fn uploaded_map_symbolicates_the_inserted_error_row() {
    let (Some(_), Some(nats), Some(clickhouse_url)) = (
        require("TURMERIC_S3_ENDPOINT"),
        require("TURMERIC_NATS_URL"),
        require("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping upload-to-row symbolication");
        return;
    };
    let storage = storage();
    let client = turmeric_store::client(&clickhouse_url, "default", "");
    let control = support::control().await.expect("database configured");
    turmeric_store::migrate(&client, &control).await.unwrap();
    let nats = async_nats::connect(nats).await.unwrap();
    let js = jetstream::new(nats);
    let _ = js
        .get_or_create_stream(jetstream::stream::Config {
            name: STREAM_NAME.to_owned(),
            subjects: vec!["turmeric.ingest.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();

    let project = format!("sym-{}", Uuid::new_v4().simple());
    let release = "rel-a";
    let (state, token, _) = support::project_state(
        &project,
        clickhouse::Client::default(),
        Some(storage.clone()),
        None,
    )
    .await
    .expect("database configured");
    let app = router(state.clone());
    let path =
        format!("/api/v1/projects/{project}/releases/{release}/sourcemaps/assets%2Fapp.js.map");
    let uploaded = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(&path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::from(MAP))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploaded.status(), StatusCode::NO_CONTENT);
    let broken =
        format!("/api/v1/projects/{project}/releases/{release}/sourcemaps/assets%2Fbroken.js.map");
    let invalid = router(state.clone())
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(broken)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::from("not a sourcemap"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::NO_CONTENT);

    let column = (JS.find("checkout").unwrap() + 1) as u32;
    let now = Utc::now();
    let record = |uuid: Uuid, message: &str, stack: Vec<IngestedStackFrame>| IngestedErrorRecord {
        interaction_id: String::new(),
        uuid,
        distinct_id: "anon".into(),
        session_id: "sdk-session".into(),
        client_ts: now,
        ts: now,
        kind: "exception".into(),
        level: None,
        count: 2,
        message: message.into(),
        type_name: "TypeError".into(),
        stack,
        args: Vec::new(),
        url: "https://app.test/checkout".into(),
        release: release.into(),
    };
    let frame = IngestedStackFrame {
        url: "https://app.test/assets/app.js?v=3#x".into(),
        function: "minified".into(),
        line: Some(1),
        column: Some(column),
    };
    let batch = IngestedErrors {
        batch_id: "sym-batch".into(),
        project_id: project.clone(),
        received_at: now,
        sent_at: now,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "sdk-session".into(),
        token_user: None,
        records: vec![
            record(Uuid::new_v4(), "cannot read total", vec![frame.clone()]),
            record(
                Uuid::new_v4(),
                "bad map",
                vec![IngestedStackFrame {
                    url: "https://app.test/assets/broken.js".into(),
                    function: "minified".into(),
                    line: Some(1),
                    column: Some(1),
                }],
            ),
            record(
                Uuid::new_v4(),
                "missing map",
                vec![IngestedStackFrame {
                    url: "https://app.test/assets/missing.js".into(),
                    function: "minified".into(),
                    line: Some(1),
                    column: Some(1),
                }],
            ),
        ],
    };
    js.publish(
        format!("turmeric.ingest.{project}.errors"),
        serde_json::to_vec(&batch).unwrap().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("sym-{project}")),
            filter_subject: format!("turmeric.ingest.{project}.errors"),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: format!("sym-{project}"),
        project: None,
        projects: std::sync::Arc::new(turmeric_control::RetentionCache::new(state.control.clone())),
        metrics: metrics.clone(),
        object_storage: Some(storage),
        symbolicator: std::sync::Arc::new(tokio::sync::Mutex::new(
            turmeric_symbolicate::Symbolicator::new(
                turmeric_symbolicate::DEFAULT_CACHE_BYTES,
                metrics.clone(),
            )
            .with_cache_max_age(SHORT_CACHE_AGE),
        )),
    };
    let mut messages = consumer.messages().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(10), messages.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    // Storing the same stream sequence again is the redelivery path: the dedup
    // token must keep the row count at two.
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    message.ack().await.unwrap();

    #[derive(clickhouse::Row, Deserialize)]
    struct Row {
        fingerprint: String,
        symbolicated_stack: String,
        count: u32,
    }
    let rows: Vec<Row> = client
        .query("SELECT fingerprint, symbolicated_stack, count FROM turmeric.errors WHERE project_id = ? ORDER BY message")
        .bind(&project)
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(rows.len(), 3, "count is a column, not extra rows");
    assert!(rows.iter().all(|row| row.count == 2));
    let symbolicated = rows
        .iter()
        .find(|row| row.symbolicated_stack.contains("checkout"))
        .expect("symbolicated frame");
    let frames: serde_json::Value = serde_json::from_str(&symbolicated.symbolicated_stack).unwrap();
    assert_eq!(frames[0]["original"]["source"], "app.js");
    assert_eq!(frames[0]["original"]["function"], "checkout");
    assert_eq!(frames[0]["original"]["line"], 1);
    assert_eq!(frames[0]["original"]["column"], 17);
    assert!(frames[0]["in_app"].as_bool().unwrap());
    assert_eq!(
        symbolicated.fingerprint,
        "v1:3dbbdb614f0e28d733f58a60c03d8ecfb575afcc8fa1cd7e208f9cfba6fd2841"
    );
    let missing = rows
        .iter()
        .find(|row| row.symbolicated_stack.contains("invalid_map"))
        .unwrap();
    assert!(missing.symbolicated_stack.contains("invalid_map"));
    assert!(missing.fingerprint.starts_with("v1:"));
    assert_ne!(symbolicated.fingerprint, missing.fingerprint);
    let missing = rows
        .iter()
        .find(|row| row.symbolicated_stack.contains("missing_map"))
        .unwrap();
    assert!(missing.fingerprint.starts_with("v1:"));

    let summed: u64 = client
        .query("SELECT sumMerge(error_count) FROM turmeric.sessions WHERE project_id = ?")
        .bind(&project)
        .fetch_one()
        .await
        .unwrap();
    assert_eq!(summed, 6, "three coalesced records of count 2");
    let snapshot = metrics.snapshot();
    assert!(snapshot.counter("turmeric.symbolicate.cache", &[("result", "miss")]) >= 1);
    assert!(snapshot.counter("turmeric.symbolicate.cache", &[("result", "hit")]) >= 1);

    // Reuse the running worker's settings/cache across API mutations.
    for (method, body, expected_source) in [
        (
            "PUT",
            std::str::from_utf8(MAP)
                .unwrap()
                .replace("app.js", "replacement.js"),
            Some("replacement.js"),
        ),
        ("DELETE", String::new(), None),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(&path)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        tokio::time::sleep(SHORT_CACHE_AGE + Duration::from_millis(50)).await;
        let mut next = batch.clone();
        next.records = vec![record(
            Uuid::new_v4(),
            "cannot read total",
            vec![frame.clone()],
        )];
        let uuid = next.records[0].uuid;
        js.publish(
            format!("turmeric.ingest.{project}.errors"),
            serde_json::to_vec(&next).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
        let message = tokio::time::timeout(Duration::from_secs(10), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            writer::store(&client, &settings, created, &message)
                .await
                .unwrap(),
            writer::Disposition::Ack
        );
        message.ack().await.unwrap();
        let row: Row = client.query("SELECT fingerprint, symbolicated_stack, count FROM turmeric.errors WHERE project_id = ? AND uuid = ?")
            .bind(&project).bind(uuid).fetch_one().await.unwrap();
        let frames: serde_json::Value = serde_json::from_str(&row.symbolicated_stack).unwrap();
        if let Some(source) = expected_source {
            assert_eq!(frames[0]["original"]["source"], source);
            assert_eq!(frames[0]["original"]["function"], "checkout");
            assert_eq!(frames[0]["original"]["line"], 1);
            assert_eq!(frames[0]["original"]["column"], 17);
        } else {
            assert!(frames[0]["original"].is_null());
            assert_eq!(frames[0]["reason"], "missing_map");
            assert_eq!(frames[0]["raw"]["url"], frame.url);
        }
        assert_ne!(row.fingerprint, symbolicated.fingerprint);
        assert_eq!(row.count, 2);
    }
}
