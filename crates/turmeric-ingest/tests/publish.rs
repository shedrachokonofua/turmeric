//! Publishes through the real router into a real JetStream stream. Each publish
//! test uses its own project id, so runs stay isolated on the shared stream.
//!
//! The race test deletes `TURMERIC_INGEST` to recreate it under concurrent
//! callers. Cargo runs test binaries in parallel, so the race lives in this
//! binary and every stream-touching test takes [`STREAM`], which serializes them
//! within it. A delete can then never land between a publish and its read-back.
//!
//! Without `TURMERIC_NATS_URL` these print a skip notice and return. With
//! `TURMERIC_REQUIRE_SERVICES=1` they panic instead, so CI cannot pass by
//! skipping.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream;
use axum::body::Body;
use axum::http::{HeaderValue, Request, StatusCode, header};
use futures_util::TryStreamExt;
use serde_json::json;
use tokio::sync::Mutex;
use tower::ServiceExt;
use turmeric_ingest::batch_quota::Adapter;
use turmeric_ingest::handler::{self, AppState};
use turmeric_ingest::pipeline::Limits;
use turmeric_ingest::quota::{Clock, Evaluator, Unlimited, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_ingest::stream::{self, StreamSettings};

#[path = "../src/test_support.rs"]
mod test_support;

static STREAM: Mutex<()> = Mutex::const_new(());

const ORIGIN: &str = "http://127.0.0.1:4173";
const KEY: &[u8] = &[7u8; 32];

/// Batch and replay admission on the real adapters with an unlimited,
/// in-memory source, so every request runs the production admission path.
fn unlimited_adapters(
    metrics: turmeric_telemetry::Metrics,
) -> (Arc<Adapter>, Arc<ReplayAdapter>) {
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, metrics));
    (
        Arc::new(Adapter::new(
            evaluator.clone(),
            clock.clone(),
            retention.clone(),
        )),
        Arc::new(ReplayAdapter::new(evaluator, clock, retention)),
    )
}

fn token(project: &str, now: i64) -> String {
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: project.into(),
            origin: ORIGIN.into(),
            session_id: "session-1".into(),
            user: None,
            iat: now - 10,
            exp: now + 3600,
        },
        KEY,
    )
}

fn batch(batch_id: &str, sent_at: &str) -> String {
    batch_for_session(batch_id, sent_at, "session-1")
}

fn batch_for_session(batch_id: &str, sent_at: &str, session_id: &str) -> String {
    json!({
        "batch_id": batch_id,
        "sent_at": sent_at,
        "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
            "event": "$pageview",
            "ts": sent_at,
            "distinct_id": "anon-1",
            "session_id": session_id,
            "properties": {"$current_url": "https://app.test/home"}
        }]
    })
    .to_string()
}

async fn connect() -> Option<async_nats::Client> {
    match std::env::var("TURMERIC_NATS_URL") {
        Ok(url) => Some(async_nats::connect(url).await.expect("connects to NATS")),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_NATS_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            None
        }
    }
}

/// Builds the stream with the spec settings and a unique database project.
async fn harness() -> Option<(
    axum::Router,
    jetstream::Context,
    turmeric_telemetry::Metrics,
    String,
)> {
    let (state, js, metrics, project) = harness_state().await?;
    Some((handler::router(state), js, metrics, project))
}

/// The same harness without a router, for tests that drive the warning
/// response helper directly.
async fn harness_state() -> Option<(
    AppState,
    jetstream::Context,
    turmeric_telemetry::Metrics,
    String,
)> {
    let client = connect().await?;
    let js = jetstream::new(client.clone());
    stream::ensure_stream(
        &js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
        },
    )
    .await
    .expect("ensure_stream");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let (projects, project) = test_support::projects(ORIGIN, KEY).await?;
    let (quota, replay_quota) = unlimited_adapters(metrics.clone());
    let state = AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects,
        jetstream: js.clone(),
        body_timeout: Duration::from_secs(10),
        max_raw_bytes: 524_288,
        max_payload: client.server_info().max_payload,
        metrics: metrics.clone(),
        objects: None,
        replay: None,
        quota,
        replay_quota,
    };
    Some((state, js, metrics, project))
}

/// The response helper is the quota child's only path: a degraded 200 or 429
/// must follow every warning's durable PubAck, and a warning the wire cap
/// refuses must be a retryable 503 instead of a response with the warning
/// silently dropped.
#[tokio::test]
async fn warning_responses_wait_for_durable_publication_and_quote_retry_semantics() {
    let _stream = STREAM.lock().await;
    let Some((mut state, _js, metrics, project)) = harness_state().await else {
        return;
    };
    use turmeric_protocol::warnings::{IngestResponse, WarningReason};
    let warning = turmeric_ingest::warnings::decision(
        project.clone(),
        uuid::Uuid::new_v4(),
        chrono::Utc::now(),
        WarningReason::EventsRejected,
    );
    let origins = vec![ORIGIN.to_string()];
    let origin = HeaderValue::from_static(ORIGIN);
    let labels = [("project", project.as_str()), ("reason", "events_rejected")];

    let max_payload = state.max_payload;
    state.max_payload = 1;
    let failed = turmeric_ingest::warnings::respond(
        &state,
        &origins,
        Some(&origin),
        std::slice::from_ref(&warning),
        true,
    )
    .await;
    assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        failed.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&origin)
    );
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.ingest.warnings", &labels),
        0
    );

    state.max_payload = max_payload;
    for (rejected, status) in [
        (true, StatusCode::TOO_MANY_REQUESTS),
        (false, StatusCode::OK),
    ] {
        let response = turmeric_ingest::warnings::respond(
            &state,
            &origins,
            Some(&origin),
            std::slice::from_ref(&warning),
            rejected,
        )
        .await;
        assert_eq!(response.status(), status);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&origin)
        );
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .expect("reads the body");
        let parsed: IngestResponse = serde_json::from_slice(&body).expect("response contract");
        let expected = if rejected {
            IngestResponse::Rejected {
                error: "quota_exceeded".into(),
                warnings: vec![WarningReason::EventsRejected],
            }
        } else {
            IngestResponse::Accepted {
                ok: true,
                warnings: vec![WarningReason::EventsRejected],
            }
        };
        assert_eq!(parsed, expected);
    }
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.counter("turmeric.ingest.warnings", &labels), 2);
    assert_eq!(
        snapshot.counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "quota_exceeded")]
        ),
        1
    );
}

async fn post(app: axum::Router, token: &str, body: String) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri(format!("/_turmeric/e?t={token}"))
            .header(header::ORIGIN, ORIGIN)
            .header(header::CONTENT_TYPE, "text/plain")
            .body(Body::from(body))
            .expect("request builds"),
    )
    .await
    .expect("responds")
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn sent_at_now() -> String {
    chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

#[tokio::test]
async fn a_valid_post_is_200_and_lands_on_the_stream_with_its_subject_and_msg_id() {
    let _stream = STREAM.lock().await;
    let Some((app, js, metrics, project)) = harness().await else {
        return;
    };
    let batch_id = format!("batch-{}", uuid::Uuid::new_v4());
    let response = post(
        app,
        &token(&project, now()),
        batch(&batch_id, &sent_at_now()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let subject = format!("turmeric.ingest.{project}.events");
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let stored = stream
        .get_last_raw_message_by_subject(&subject)
        .await
        .expect("message is stored");
    assert_eq!(stored.subject.as_str(), subject);
    assert_eq!(
        stored.headers.get("Nats-Msg-Id").map(|v| v.as_str()),
        Some(format!("{batch_id}:events").as_str()),
    );
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.counter("turmeric.ingest.batches_accepted", &[]), 1);
    assert_eq!(snapshot.counter("turmeric.ingest.events_accepted", &[]), 1);
    assert_eq!(
        snapshot
            .histogram("turmeric.nats.publish_duration", &[("stage", "submit")])
            .0,
        1
    );
    assert_eq!(
        snapshot
            .histogram("turmeric.nats.publish_duration", &[("stage", "puback")])
            .0,
        1
    );
    assert_eq!(
        snapshot
            .histogram("turmeric.ingest.request_duration", &[])
            .0,
        1
    );
}

#[tokio::test]
async fn an_event_on_another_session_is_403_session_mismatch_with_allow_origin() {
    let _stream = STREAM.lock().await;
    let Some((app, _js, metrics, project)) = harness().await else {
        return;
    };
    let batch_id = format!("batch-{}", uuid::Uuid::new_v4());
    let response = post(
        app,
        &token(&project, now()),
        batch_for_session(&batch_id, &sent_at_now(), "session-other"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static(ORIGIN)),
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("reads body");
    let parsed: serde_json::Value = serde_json::from_slice(&body).expect("json body");
    assert_eq!(parsed, json!({"error": "session_mismatch"}));
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "session_mismatch")]
        ),
        1
    );
    assert_eq!(snapshot.counter("turmeric.ingest.batches_accepted", &[]), 0);
    assert_eq!(
        snapshot
            .histogram("turmeric.ingest.request_duration", &[])
            .0,
        1
    );
}

#[tokio::test]
async fn posting_the_same_batch_twice_is_200_both_times_and_stores_one_message() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = format!("batch-{}", uuid::Uuid::new_v4());
    let body = batch(&batch_id, &sent_at_now());
    let token_text = token(&project, now());

    let first = post(app.clone(), &token_text, body.clone()).await;
    let second = post(app, &token_text, body).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);

    let subject = format!("turmeric.ingest.{project}.events");
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let mut per_subject = stream
        .info_with_subjects(&subject)
        .await
        .expect("subject info");
    let mut stored = 0;
    while let Some((name, count)) = per_subject.try_next().await.expect("subject entry") {
        if name == subject {
            stored += count;
        }
    }
    assert_eq!(stored, 1, "two posts of one batch_id store one message");
}

fn mixed_batch(batch_id: &str, sent_at: &str) -> String {
    json!({
        "batch_id": batch_id,
        "sent_at": sent_at,
        "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
            "event": "$pageview",
            "ts": sent_at,
            "distinct_id": "anon-1",
            "session_id": "session-1",
            "properties": {}
        }],
        "network": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e12",
            "ts": sent_at,
            "session_id": "session-1",
            "distinct_id": "anon-1",
            "method": "GET",
            "url": "https://api.example/v1?token=abc",
            "status": 200,
            "initiator": "fetch",
            "start": 1.0,
            "duration": 2.0,
            "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
            "request_headers": {"Authorization": "Bearer secret"},
            "response_headers": {},
            "request_body": {"body": "ada@example.com", "truncated": false, "original_size": 15},
            "response_body": {"body": "{\"access_token\":\"opaque-secret\",\"refresh_token\":\"refresh-secret\"}", "truncated": false, "original_size": 65},
            "trace_id": null,
            "span_id": null,
            "error": null
        }],
        "errors": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e13",
            "ts": sent_at,
            "session_id": "session-1",
            "distinct_id": "anon-1",
            "kind": "exception",
            "level": null,
            "message": "boom ada@example.com",
            "type": "TypeError",
            "stack": [],
            "args": [],
            "url": "https://app.example/",
            "release": ""
        }],
        "vitals": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e14",
            "ts": sent_at,
            "session_id": "session-1",
            "distinct_id": "anon-1",
            "name": "lcp",
            "value": 100.0,
            "rating": "good",
            "navigation_type": "navigate",
            "attribution": {
                "input_delay": null, "processing_duration": null, "presentation_delay": null,
                "interaction_target": null, "time_to_first_byte": null, "resource_load_delay": null,
                "resource_load_duration": null, "element_render_delay": null, "element": null,
                "resource_url": null, "largest_shift_target": null, "largest_shift_value": null,
                "load_state": null, "dns_duration": null, "connection_duration": null,
                "request_duration": null, "waiting_duration": null, "cache_duration": null
            },
            "loaf_scripts": [],
            "profile": null
        }]
    })
    .to_string()
}

async fn stored_on(js: &jetstream::Context, subject: &str) -> usize {
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let mut per_subject = stream
        .info_with_subjects(subject)
        .await
        .expect("subject info");
    let mut stored = 0;
    while let Some((name, count)) = per_subject.try_next().await.expect("subject entry") {
        if name == subject {
            stored += count;
        }
    }
    stored
}

#[tokio::test]
async fn a_mixed_batch_lands_one_message_on_each_channel_and_a_retry_dedupes() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = format!("batch-{}", uuid::Uuid::new_v4());
    let body = mixed_batch(&batch_id, &sent_at_now());
    let token_text = token(&project, now());

    let first = post(app.clone(), &token_text, body.clone()).await;
    let second = post(app, &token_text, body).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);

    for channel in ["events", "network", "errors", "vitals"] {
        let subject = format!("turmeric.ingest.{project}.{channel}");
        assert_eq!(
            stored_on(&js, &subject).await,
            1,
            "{subject} stores one message across a retry"
        );
    }

    let network = format!("turmeric.ingest.{project}.network");
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let stored = stream
        .get_last_raw_message_by_subject(&network)
        .await
        .expect("network message");
    let payload: serde_json::Value = serde_json::from_slice(&stored.payload).expect("json");
    assert_eq!(
        payload["records"][0]["url"],
        "https://api.example/v1?token=[REDACTED:oauth]"
    );
    assert_eq!(
        payload["records"][0]["request_headers"]["Authorization"],
        "[REDACTED:header]"
    );
    assert_eq!(
        payload["records"][0]["request_body"]["body"],
        "[REDACTED:email]"
    );
    assert_eq!(
        payload["records"][0]["response_body"]["body"],
        "{\"access_token\":\"[REDACTED:oauth]\",\"refresh_token\":\"[REDACTED:oauth]\"}"
    );
}

const CALLERS: usize = 8;
const ROUNDS: usize = 25;

fn race_settings(index: usize) -> StreamSettings {
    StreamSettings {
        replicas: 1,
        duplicate_window: Duration::from_secs(86_400 + index as u64),
        max_age: Duration::from_secs(259_200),
    }
}

#[tokio::test]
async fn concurrent_callers_on_a_missing_stream_all_succeed_and_leave_one_stream() {
    let _stream = STREAM.lock().await;
    let Some(client) = connect().await else {
        return;
    };
    let js = jetstream::new(client);
    for round in 0..ROUNDS {
        if js.get_stream(turmeric_protocol::STREAM_NAME).await.is_ok() {
            js.delete_stream(turmeric_protocol::STREAM_NAME)
                .await
                .expect("clearing the stream");
        }

        let mut callers = Vec::new();
        for index in 0..CALLERS {
            let url = std::env::var("TURMERIC_NATS_URL").expect("url");
            let client = async_nats::connect(url).await.expect("connect");
            let js = jetstream::new(client);
            callers.push(async move { stream::ensure_stream(&js, &race_settings(index)).await });
        }
        let results = futures_util::future::join_all(callers).await;
        for (index, result) in results.iter().enumerate() {
            assert!(
                result.is_ok(),
                "round {round} caller {index} failed: {result:?}"
            );
        }
    }

    let info = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists after the race");
    assert_eq!(
        info.cached_info().config.name,
        turmeric_protocol::STREAM_NAME
    );
}
