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
use turmeric_ingest::pipeline::{self, Limits, Outbound};
use turmeric_ingest::quota::{Clock, Evaluator, Unlimited, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_ingest::stream::{self, StreamSettings};
use turmeric_protocol::SubjectKind;

#[path = "../src/test_support.rs"]
mod test_support;

static STREAM: Mutex<()> = Mutex::const_new(());

const ORIGIN: &str = "http://127.0.0.1:4173";
const KEY: &[u8] = &[7u8; 32];

/// Batch and replay admission on the real adapters with an unlimited,
/// in-memory source, so every request runs the production admission path.
fn unlimited_adapters(retention: Arc<Retention>) -> (Arc<Adapter>, Arc<ReplayAdapter>) {
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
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

/// A batch the shipped SDK replays after an unload: still at attempt 1,
/// because transport.ts increments the attempt only after a retryable fetch
/// outcome, which the sendBeacon path never gets. The probe must find a
/// pre-scoping copy for it anyway.
fn replay_batch(batch_id: &str, sent_at: &str) -> String {
    batch(batch_id, sent_at)
}

fn batch_for_session(batch_id: &str, sent_at: &str, session_id: &str) -> String {
    batch_attempt(batch_id, sent_at, session_id, 1)
}

fn batch_attempt(batch_id: &str, sent_at: &str, session_id: &str, attempt: u32) -> String {
    json!({
        "batch_id": batch_id,
        "sent_at": sent_at,
        "attempt": attempt,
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
    let (state, js, metrics, project, _retention) = harness_state().await?;
    Some((handler::router(state), js, metrics, project))
}

/// The same harness without a router, for tests that drive the warning
/// response helper directly.
async fn harness_state() -> Option<(
    AppState,
    jetstream::Context,
    turmeric_telemetry::Metrics,
    String,
    Arc<Retention>,
)> {
    let client = connect().await?;
    let js = jetstream::new(client.clone());
    let stream = stream::ensure_stream(
        &js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .expect("ensure_stream");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
    let (projects, project) = test_support::projects(ORIGIN, KEY).await?;
    let (quota, replay_quota) = unlimited_adapters(retention.clone());
    let probe = Arc::new(std::sync::Mutex::new(Some(stream)));
    quota.set_legacy_probe(js.clone(), Arc::clone(&probe));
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
        legacy_probe: probe,
        batch_gate: Default::default(),
    };
    Some((state, js, metrics, project, retention))
}

/// The response helper is the quota child's only path: a degraded 200 or 429
/// must follow every warning's durable PubAck, and a warning the wire cap
/// refuses must be a retryable 503 instead of a response with the warning
/// silently dropped.
#[tokio::test]
async fn warning_responses_wait_for_durable_publication_and_quote_retry_semantics() {
    let _stream = STREAM.lock().await;
    let Some((mut state, _js, metrics, project, _retention)) = harness_state().await else {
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
    let batch_id = uuid::Uuid::new_v4().to_string();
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
        Some(format!("{project}:{batch_id}:events:v2").as_str()),
    );
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.counter("turmeric.ingest.batches_accepted", &[]), 1);
    assert_eq!(snapshot.counter("turmeric.ingest.events_accepted", &[]), 1);
    assert_eq!(
        snapshot
            .histogram("turmeric.nats.publish_duration", &[("stage", "publish")])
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
    let batch_id = uuid::Uuid::new_v4().to_string();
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
    let batch_id = uuid::Uuid::new_v4().to_string();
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

/// The stream is shared across projects with a stream-wide 24 h duplicate
/// window, so the message id carries the project: two projects posting the
/// same batch UUID must each store their own copy.
#[tokio::test]
async fn the_same_batch_uuid_in_two_projects_stores_one_message_in_each() {
    let _stream = STREAM.lock().await;
    let Some((app_a, js, _metrics, project_a)) = harness().await else {
        return;
    };
    let Some((app_b, _js, _metrics_b, project_b)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    for (app, project) in [(&app_a, &project_a), (&app_b, &project_b)] {
        let response = post(
            app.clone(),
            &token(project, now()),
            batch(&batch_id, &sent_at),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
    for project in [&project_a, &project_b] {
        let subject = format!("turmeric.ingest.{project}.events");
        assert_eq!(
            stored_on(&js, &subject).await,
            1,
            "{subject} stores its own copy of the shared batch id"
        );
    }
    for project in [&project_a, &project_b] {
        assert_eq!(
            stored_id_on(&js, &format!("turmeric.ingest.{project}.events")).await,
            Some(format!("{project}:{batch_id}:events:v2")),
            "{project} stores its own copy under its scoped id"
        );
    }
}

/// Pre-scoping ingest accepted any visible-ASCII batch id, so a project could
/// have stored the unscoped id `<victim>:<uuid>:events` for a batch literally
/// named `<victim>:<uuid>`. The scoped id ends in `:v2`, so that historical id
/// can never equal the victim's scoped id and the victim's channel still
/// stores.
#[tokio::test]
async fn a_historical_unscoped_id_cannot_occupy_a_victims_scoped_channel() {
    let _stream = STREAM.lock().await;
    let Some((app_victim, js, _metrics, project_victim)) = harness().await else {
        return;
    };
    let Some((_app_other, _js_other, _metrics_other, project_other)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let other_events = format!("turmeric.ingest.{project_other}.events");
    publish_with_id(
        &js,
        &other_events,
        &format!("{project_victim}:{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;

    let victim_events = format!("turmeric.ingest.{project_victim}.events");
    let response = post(
        app_victim,
        &token(&project_victim, now()),
        batch(&batch_id, &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_id_on(&js, &victim_events).await,
        Some(format!("{project_victim}:{batch_id}:events:v2")),
        "the victim's channel stores under its own scoped id"
    );
    assert_eq!(
        stored_on(&js, &other_events).await,
        1,
        "the historical message is untouched"
    );
}

/// The old deployment stored the channel under the spelling the client sent.
/// A retry in another spelling is not found: the probe covers only the
/// spellings a request carried, because guessing the other forms stores a
/// marker per channel for every fresh batch. The result is a second copy,
/// metered as usage, which the spec accepts for a client that changes
/// spelling between attempts.
#[tokio::test]
async fn a_legacy_copy_in_another_spelling_is_stored_again() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id.to_uppercase(), &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        2,
        "a changed spelling is not probed, so the retry stores its own copy"
    );
}

/// An evicted acceptance whose legacy copy was stored in uppercase is
/// recovered from the evaluator. The replay sends the same spelling, so the
/// probe finds the copy and stores no second channel.
#[tokio::test]
async fn an_evicted_uppercase_legacy_copy_is_found_on_recovery() {
    let _stream = STREAM.lock().await;
    let Some((state, js, _metrics, project, retention)) = harness_state().await else {
        return;
    };
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let spelling = batch_id.to_uppercase();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{spelling}:events"),
        &batch(&spelling, &sent_at),
    )
    .await;
    let token_text = token(&project, now());
    let first = post(app.clone(), &token_text, replay_batch(&spelling, &sent_at)).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);

    retention.shrink(0, chrono::Utc::now());
    let replay = post(app, &token_text, replay_batch(&spelling, &sent_at)).await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        1,
        "recovery finds the uppercase legacy copy instead of storing a second channel"
    );
}

/// A channel that landed under its pre-scoping id is skipped before the
/// longer scoped header is size-checked, so a retry of a partially published
/// pre-upgrade batch is not refused while its remaining channels fit.
#[tokio::test]
async fn a_landed_channel_is_skipped_before_the_scoped_size_check() {
    let _stream = STREAM.lock().await;
    let Some((_app, js, _metrics, project)) = harness().await else {
        return;
    };
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let batch_id = uuid::Uuid::new_v4().to_string();
    let subject = format!("turmeric.ingest.{project}.events");
    let payload = vec![b'x'; 200];
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", format!("{batch_id}:events").as_str());
    js.publish_with_headers(subject.clone(), headers, payload.clone().into())
        .await
        .expect("legacy publish submits")
        .await
        .expect("legacy publish is acknowledged");

    let message = Outbound {
        kind: SubjectKind::Events,
        msg_id: format!("{project}:{batch_id}:events:v2"),
        payload,
    };
    let max_payload = message.payload.len() + 27 + message.msg_id.len() - 1;
    let spellings = [batch_id.clone()];
    pipeline::publish_channel(
        &js,
        subject.clone(),
        &project,
        &message,
        Some((&stream, &spellings)),
        max_payload,
    )
    .await
    .expect("the landed channel is skipped without the scoped size check");
    assert_eq!(stored_on(&js, &subject).await, 1);

    let error = pipeline::publish_channel(&js, subject, &project, &message, None, max_payload)
        .await
        .expect_err("a channel that must be published does not fit");
    assert_eq!(error.to_string(), "payload_too_large");
}

/// A fresh batch with a channel that cannot fit the scoped header is refused
/// 413 before admission and before any earlier channel is published.
#[tokio::test]
async fn a_fresh_oversize_channel_is_413_before_any_channel_is_stored() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1;
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let response = post(
        app,
        &token(&project, now()),
        mixed_batch(&batch_id, &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.events")).await,
        0,
        "the earlier events channel was never stored"
    );
}

/// A partially published pre-upgrade batch whose stored channel used the
/// uppercase spelling is found by a lowercase retry: the size probe covers
/// every colon-free form of the UUID, so the retry is answered from the copy
/// instead of refused 413, and the batch's remaining channels still publish.
#[tokio::test]
async fn an_uppercase_legacy_copy_is_found_by_a_lowercase_retry() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1;
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let spelling = batch_id.to_uppercase();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{spelling}:events"),
        &batch(&spelling, &sent_at),
    )
    .await;
    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id, &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);
    assert_eq!(
        stored_id_on(&js, &subject).await,
        Some(format!("{spelling}:events")),
        "the retry stored no second copy"
    );
}

/// A pre-upgrade retry whose stored events channel used a spelling the size
/// probe does not enumerate (uppercase 32-hex) must not lose the batch's other
/// channel: the network channel fits, publishes, and only the unproven events
/// channel is refused, with the request answered 413 because its data was not
/// stored. A retry repeats that answer without a second copy.
#[tokio::test]
async fn an_unprobed_spelling_refuses_only_the_oversize_channel() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1500;
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let spelling = batch_id.replace('-', "").to_uppercase();
    let sent_at = sent_at_now();
    let events = format!("turmeric.ingest.{project}.events");
    let network = format!("turmeric.ingest.{project}.network");
    publish_with_id(
        &js,
        &events,
        &format!("{spelling}:events"),
        &padded_batch(&spelling, &sent_at, 2000),
    )
    .await;
    let token_text = token(&project, now());
    let response = post(
        app.clone(),
        &token_text,
        padded_batch(&batch_id, &sent_at, 2000),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        stored_on(&js, &network).await,
        1,
        "the channel that fits still publishes"
    );
    assert_eq!(
        stored_id_on(&js, &events).await,
        Some(format!("{spelling}:events")),
        "the refused channel stores nothing and keeps its pre-scoping copy"
    );
    let retry = post(app, &token_text, padded_batch(&batch_id, &sent_at, 2000)).await;
    assert_eq!(retry.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(stored_on(&js, &network).await, 1, "no second network copy");
}

/// The same partial outcome for a mixed-case spelling: `parse_str` accepts it,
/// the size probe does not generate it, and the fitting channel must still
/// publish instead of the whole batch being refused.
#[tokio::test]
async fn a_mixed_case_legacy_copy_refuses_only_the_oversize_channel() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1500;
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let upper = batch_id.to_uppercase();
    let spelling = format!("{}{}", upper[..8].to_lowercase(), &upper[8..]);
    let sent_at = sent_at_now();
    let events = format!("turmeric.ingest.{project}.events");
    let network = format!("turmeric.ingest.{project}.network");
    publish_with_id(
        &js,
        &events,
        &format!("{spelling}:events"),
        &padded_batch(&spelling, &sent_at, 2000),
    )
    .await;
    let response = post(
        app,
        &token(&project, now()),
        padded_batch(&batch_id, &sent_at, 2000),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(stored_on(&js, &network).await, 1);
    assert_eq!(stored_on(&js, &events).await, 1);
    assert_eq!(
        stored_id_on(&js, &events).await,
        Some(format!("{spelling}:events"))
    );
}

/// One events channel padded past the scoped cap and one network channel that
/// fits it, so a retry can exercise the partial outcome.
fn padded_batch(batch_id: &str, sent_at: &str, pad: usize) -> String {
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
            "properties": {"pad": "x".repeat(pad)}
        }],
        "network": [{
            "uuid": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e12",
            "ts": sent_at,
            "session_id": "session-1",
            "distinct_id": "anon-1",
            "method": "GET",
            "url": "https://api.example/v1",
            "status": 200,
            "initiator": "fetch",
            "start": 1.0,
            "duration": 2.0,
            "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
            "request_headers": {},
            "response_headers": {},
            "request_body": null,
            "response_body": null,
            "trace_id": null,
            "span_id": null,
            "error": null
        }]
    })
    .to_string()
}

/// A retained published acceptance with an oversize landed channel must not
/// turn its replay into 413 before the warning path runs. The posts are at
/// attempt 1: that is how the shipped SDK replays a batch after an unload.
#[tokio::test]
async fn a_retained_published_oversize_landed_channel_does_not_413() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1;
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let token_text = token(&project, now());
    let first = post(app.clone(), &token_text, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);
    let retry = post(app, &token_text, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(retry.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);
}

/// The state a process with `legacy_probe` off builds: no probe slot on its
/// quota adapter or on the handler, sharing the retention the probing process
/// filled.
fn fenced(mut state: AppState, retention: Arc<Retention>) -> AppState {
    let (quota, _) = unlimited_adapters(retention);
    state.quota = quota;
    state.legacy_probe = Arc::new(std::sync::Mutex::new(None));
    state
}

/// A fenced process never claims a pre-scoping id, so a retry of a batch the
/// previous release stored under its unscoped id is stored again under the
/// scoped id: the metered duplicate the downgrade section documents. No marker
/// is written to the migration subject.
#[tokio::test]
async fn a_fenced_process_stores_a_legacy_retry_again_and_writes_no_marker() {
    let _stream = STREAM.lock().await;
    let Some((state, js, _metrics, project, retention)) = harness_state().await else {
        return;
    };
    let app = handler::router(fenced(state, retention));
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let response = post(app, &token(&project, now()), batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 2);
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.migration")).await,
        0
    );
}

/// The duplicate window closes while a retained acceptance lives for 48 h, so
/// the shared probe slot can be empty when its retry arrives. A published
/// acceptance's oversize channel was landed before the window closed: the retry
/// must be 200 with no second copy, not a 413 that drops its warnings.
#[tokio::test]
async fn a_retained_published_oversize_acceptance_survives_the_probe_window_closing() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1;
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let token_text = token(&project, now());
    let app = handler::router(state.clone());
    let first = post(app, &token_text, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);
    // The slot is shared by the handler and the quota adapter: clearing it
    // closes the window for both.
    *state.legacy_probe.lock().expect("legacy probe lock") = None;
    let app = handler::router(state);
    let retry = post(app, &token_text, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(retry.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &subject).await, 1);
}

/// A fenced process cannot probe an oversize channel, so a new oversize batch
/// is refused 413 before it reserves quota or stores anything.
#[tokio::test]
async fn a_fenced_process_refuses_a_new_oversize_batch_before_storing() {
    let _stream = STREAM.lock().await;
    let Some((mut state, js, _metrics, project, retention)) = harness_state().await else {
        return;
    };
    state.max_payload = 1;
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    let response = post(
        handler::router(fenced(state, retention)),
        &token(&project, now()),
        batch(&batch_id, &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(stored_on(&js, &subject).await, 0);
}

/// A batch id that is not a UUID is refused before any probe, so it can never
/// store a marker under a string that names another project's warning id. The
/// hostile id here is exactly the shape the cross-project claim would need.
#[tokio::test]
async fn a_non_uuid_batch_id_stores_no_probe_marker() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let victim = uuid::Uuid::new_v4().to_string();
    let hostile = format!("{project}:{victim}:events:events_rejected");
    let response = post(
        app,
        &token(&project, now()),
        batch(&hostile, &sent_at_now()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.migration")).await,
        0,
        "a refused batch stored a probe marker"
    );
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.events")).await,
        0
    );
}

/// The probe id of a batch is `<wire spelling>:<channel>`; a channel's scoped
/// id is `<project>:<canonical uuid>:<channel>`. No spelling `Uuid::parse_str`
/// accepts can equal `<project>:<canonical uuid>`: the only accepted form with
/// a colon is `urn:uuid:<uuid>`, and a project id is `^[a-z0-9_-]{1,64}$`
/// (001_control.sql), so it cannot supply the `urn:uuid` prefix. A URN-spelled
/// batch in one project therefore cannot claim another project's stored
/// channel, and the scoped publish always stores under this project's id.
#[tokio::test]
async fn a_urn_spelled_batch_in_one_project_cannot_claim_another_projects_channel() {
    let _stream = STREAM.lock().await;
    let Some((app_b, js, _metrics_b, project_b)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let response = post(app_b, &token(&project_b, now()), batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let subject_b = format!("turmeric.ingest.{project_b}.events");
    assert_eq!(
        stored_id_on(&js, &subject_b).await,
        Some(format!("{project_b}:{batch_id}:events:v2")),
        "the first project stores its channel before the second posts"
    );

    let Some((app_a, _js, _metrics_a, project_a)) = harness().await else {
        return;
    };
    let response = post(
        app_a,
        &token(&project_a, now()),
        replay_batch(&format!("urn:uuid:{batch_id}"), &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_id_on(&js, &format!("turmeric.ingest.{project_a}.events")).await,
        Some(format!("{project_a}:{batch_id}:events:v2")),
        "the second project stores its channel under its own scoped id"
    );
    assert_eq!(
        stored_on(&js, &subject_b).await,
        1,
        "the first project's stored channel is untouched"
    );
}

/// Another project's probe claims the unscoped id `<batch>:<channel>` stream-wide,
/// on its own migration subject. The claim must not suppress the victim's
/// channel: the victim's lookup sees a duplicate naming another subject, so the
/// channel counts as unstored and stores under the victim's own scoped id.
#[tokio::test]
async fn another_projects_claim_on_a_legacy_id_does_not_suppress_the_victims_channel() {
    let _stream = STREAM.lock().await;
    let Some((app_other, js, _metrics, project_other)) = harness().await else {
        return;
    };
    let Some((app_victim, _js, _metrics_victim, project_victim)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let other_token = token(&project_other, now());
    let response = post(app_other, &other_token, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let victim_token = token(&project_victim, now());
    let response = post(app_victim, &victim_token, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let victim_events = format!("turmeric.ingest.{project_victim}.events");
    assert_eq!(
        stored_id_on(&js, &victim_events).await,
        Some(format!("{project_victim}:{batch_id}:events:v2")),
        "the victim's channel stores under its own scoped id"
    );
    assert_eq!(stored_on(&js, &victim_events).await, 1);
}

/// A channel the old release stored under the unscoped id must not be stored
/// again after another project claimed that id: the victim's retry finds its
/// own copy as landed and stores nothing new.
#[tokio::test]
async fn another_projects_claim_cannot_duplicate_a_victims_stored_legacy_copy() {
    let _stream = STREAM.lock().await;
    let Some((app_victim, js, _metrics, project_victim)) = harness().await else {
        return;
    };
    let Some((app_other, _js, _metrics_other, project_other)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let victim_events = format!("turmeric.ingest.{project_victim}.events");
    publish_with_id(
        &js,
        &victim_events,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let other_token = token(&project_other, now());
    let response = post(app_other, &other_token, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let victim_token = token(&project_victim, now());
    let response = post(app_victim, &victim_token, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(stored_on(&js, &victim_events).await, 1);
}

/// A batch stored under the pre-scoping message id must still dedupe when the
/// SDK's durable outbox retries it after the deploy: one subject, one message.
#[tokio::test]
async fn a_retry_of_a_batch_stored_under_the_legacy_message_id_stores_nothing_new() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let subject = format!("turmeric.ingest.{project}.events");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", format!("{batch_id}:events").as_str());
    js.publish_with_headers(
        subject.clone(),
        headers,
        batch(&batch_id, &sent_at_now()).into(),
    )
    .await
    .expect("legacy publish submits")
    .await
    .expect("legacy publish is acknowledged");

    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id, &sent_at_now()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        1,
        "the retried batch reuses the message stored under the legacy id"
    );
}

/// Publishes one message with an explicit id, as the pre-scoping ingest and a
/// newer client would.
async fn publish_with_id(js: &jetstream::Context, subject: &str, msg_id: &str, payload: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", msg_id);
    js.publish_with_headers(subject.to_owned(), headers, payload.to_owned().into())
        .await
        .expect("publish submits")
        .await
        .expect("publish is acknowledged");
}

/// A pre-scoping copy can be pushed out of last place by a newer message. The
/// stream's dedupe window still knows its id, so the retry must store nothing.
#[tokio::test]
async fn a_legacy_message_that_is_not_last_still_deduplicates() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at_now()),
    )
    .await;
    let newer = uuid::Uuid::new_v4().to_string();
    publish_with_id(
        &js,
        &subject,
        &format!("{project}:{newer}:events:v2"),
        &batch(&newer, &sent_at_now()),
    )
    .await;

    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id, &sent_at_now()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        2,
        "the two published messages and no third copy"
    );
    assert_eq!(
        stored_id_on(&js, &format!("turmeric.ingest.{project}.migration")).await,
        Some(format!("{project}:{batch_id}:events:v2")),
        "the landed legacy channel is claimed under its scoped id"
    );
}

/// Pre-scoping replicas built the id from the request's exact spelling, so an
/// uppercase UUID was stored under an uppercase id. A retry that sends the
/// same spelling must find it even when a newer message hides it.
#[tokio::test]
async fn an_uppercase_legacy_message_id_is_found_on_retry() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string().to_uppercase();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at_now()),
    )
    .await;
    let newer = uuid::Uuid::new_v4().to_string();
    publish_with_id(
        &js,
        &subject,
        &format!("{project}:{newer}:events:v2"),
        &batch(&newer, &sent_at_now()),
    )
    .await;

    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id, &sent_at_now()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        2,
        "the legacy copy is found under the wire spelling; no canonical-spelling copy is stored"
    );
}

/// The legacy copy never landed: the probe claims its id and the scoped copy
/// is stored once, so a second retry still stores nothing.
#[tokio::test]
async fn a_probe_claims_a_missing_legacy_id_and_a_second_retry_dedupes() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let subject = format!("turmeric.ingest.{project}.events");
    let newer = uuid::Uuid::new_v4().to_string();
    publish_with_id(
        &js,
        &subject,
        &format!("{project}:{newer}:events:v2"),
        &batch(&newer, &sent_at_now()),
    )
    .await;
    let body = replay_batch(&batch_id, &sent_at_now());
    let token_text = token(&project, now());

    let first = post(app.clone(), &token_text, body.clone()).await;
    let second = post(app, &token_text, body).await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        2,
        "the newer message and one copy of the retried batch"
    );
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.migration")).await,
        1,
        "the probe claims only the spelling the request carried"
    );
}

/// A first delivery probes its pre-scoping ids, because the shipped SDK
/// replays an unload batch still at attempt 1 and the attempt says nothing
/// about whether a pre-scoping copy exists. A later retry of the same batch
/// is a retained retry: its channels are already stored under the scoped id,
/// so it looks up nothing and stores no further marker. Each spelling would
/// otherwise add a marker per channel to the shared stream without a quota
/// charge.
#[tokio::test]
async fn a_retry_of_an_acknowledged_batch_in_another_spelling_stores_no_marker() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let token_text = token(&project, now());
    let migration = format!("turmeric.ingest.{project}.migration");

    let first = post(app.clone(), &token_text, batch(&batch_id, &sent_at)).await;
    assert_eq!(first.status(), StatusCode::OK);
    let markers = stored_on(&js, &migration).await;
    assert!(
        markers > 0,
        "a first delivery probes its pre-scoping ids and claims them"
    );

    for spelling in [batch_id.to_uppercase(), batch_id.replace('-', "")] {
        let retry = post(app.clone(), &token_text, replay_batch(&spelling, &sent_at)).await;
        assert_eq!(retry.status(), StatusCode::OK);
    }
    assert_eq!(
        stored_on(&js, &migration).await,
        markers,
        "a retained retry looks up no pre-scoping id, so it claims none"
    );
}

/// An attempt-1 replay of a batch stored under its pre-scoping id is the
/// shipped SDK's unload path: the outbox keeps the batch at attempt 1 and the
/// next page load resends it unchanged. The probe must claim it, so the
/// replay stores nothing new.
#[tokio::test]
async fn an_attempt_one_replay_of_a_legacy_copy_stores_nothing_new() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let response = post(
        app,
        &token(&project, now()),
        replay_batch(&batch_id, &sent_at),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &subject).await,
        1,
        "the attempt-1 replay reuses the pre-scoping copy"
    );
}

/// A channel stored under its pre-scoping id is claimed under its scoped id by
/// the first retry. Later retries, including one in another spelling, publish
/// the scoped id as a duplicate, so nothing is stored a second time.
#[tokio::test]
async fn a_legacy_copy_found_on_retry_is_claimed_so_later_retries_store_nothing() {
    let _stream = STREAM.lock().await;
    let Some((state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let subject = format!("turmeric.ingest.{project}.events");
    publish_with_id(
        &js,
        &subject,
        &format!("{batch_id}:events"),
        &batch(&batch_id, &sent_at),
    )
    .await;
    let token_text = token(&project, now());

    let first = post(app.clone(), &token_text, replay_batch(&batch_id, &sent_at)).await;
    let second = post(app.clone(), &token_text, replay_batch(&batch_id, &sent_at)).await;
    let third = post(
        app,
        &token_text,
        replay_batch(&batch_id.to_uppercase(), &sent_at),
    )
    .await;
    for response in [first, second, third] {
        assert_eq!(response.status(), StatusCode::OK);
    }
    assert_eq!(
        stored_on(&js, &subject).await,
        1,
        "only the pre-scoping copy is stored; no retry publishes the scoped id"
    );
}

/// An evicted acceptance is recovered from the evaluator, which keeps no
/// record of the spelling it was admitted under. A replay in another spelling
/// probes only its own, so it does not find the first copy and stores its own.
/// That is the accepted residual for a client that changes spelling after the
/// acceptance was evicted.
#[tokio::test]
async fn an_evicted_batch_replayed_in_another_spelling_stores_nothing_more() {
    let _stream = STREAM.lock().await;
    let Some((state, js, _metrics, project, retention)) = harness_state().await else {
        return;
    };
    let app = handler::router(state);
    let batch_id = uuid::Uuid::new_v4().to_string();
    let sent_at = sent_at_now();
    let token_text = token(&project, now());

    let first = post(app.clone(), &token_text, replay_batch(&batch_id, &sent_at)).await;
    assert_eq!(first.status(), StatusCode::OK);

    retention.shrink(0, chrono::Utc::now());
    let replay = post(
        app,
        &token_text,
        replay_batch(&batch_id.to_uppercase(), &sent_at),
    )
    .await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(
        stored_on(&js, &format!("turmeric.ingest.{project}.events")).await,
        1,
        "the first publish claimed the scoped id, so the replay is a duplicate"
    );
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

/// The dedupe id of the last message on `subject`.
async fn stored_id_on(js: &jetstream::Context, subject: &str) -> Option<String> {
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let stored = stream.get_last_raw_message_by_subject(subject).await.ok()?;
    stored
        .headers
        .get("Nats-Msg-Id")
        .map(|value| value.as_str().to_owned())
}

#[tokio::test]
async fn a_mixed_batch_lands_one_message_on_each_channel_and_a_retry_dedupes() {
    let _stream = STREAM.lock().await;
    let Some((app, js, _metrics, project)) = harness().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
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
        max_bytes: 3_221_225_472,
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

/// Three `nats-server` nodes that form one JetStream cluster, so a stream can
/// have three replicas. The shared test stream has one, which hides replica
/// state that a rejected publish leaves behind.
struct Cluster {
    directory: std::path::PathBuf,
    servers: Vec<std::process::Child>,
    port: u16,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for server in &mut self.servers {
            let _ = server.kill();
            let _ = server.wait();
        }
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn start_cluster(suffix: &str) -> Cluster {
    let directory = std::env::temp_dir().join(format!("publish-cluster-{suffix}"));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let mut ports = Vec::new();
    for _ in 0..6 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        ports.push(listener.local_addr().unwrap().port());
        drop(listener);
    }
    let (client_ports, route_ports) = ports.split_at(3);
    let mut servers = Vec::new();
    for node in 0..3 {
        let routes = (0..3)
            .filter(|other| *other != node)
            .map(|other| format!("nats-route://127.0.0.1:{}", route_ports[other]))
            .collect::<Vec<_>>()
            .join(", ");
        let config = format!(
            "port: {}\nserver_name: n{node}\njetstream {{ store_dir: \"{}\" }}\n\
             cluster {{\n  name: TURMERIC_TEST\n  port: {}\n  routes: [{routes}]\n}}\n",
            client_ports[node],
            directory.join(format!("n{node}")).display(),
            route_ports[node],
        );
        let path = directory.join(format!("n{node}.conf"));
        std::fs::write(&path, config).unwrap();
        servers.push(
            std::process::Command::new("nats-server")
                .arg("-c")
                .arg(&path)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    Cluster {
        directory,
        servers,
        port: client_ports[0],
    }
}

/// A retried batch's pre-scoping id is probed, never offered with
/// `Nats-Expected-Last-Msg-Id`: a rejected offer records the scoped id as in
/// flight on a replicated stream, and every later publish of that id fails as
/// a duplicate, so the batch and a second project reusing its batch id become
/// 503s forever. A one-replica stream keeps no such state, so the shared test
/// stream cannot see the regression.
#[tokio::test]
async fn a_retry_and_a_second_project_stay_publishable_on_a_replicated_stream() {
    let Some(_gate) = connect().await else {
        return;
    };
    let suffix = uuid::Uuid::new_v4().to_string();
    let cluster = start_cluster(&suffix);
    let url = format!("127.0.0.1:{}", cluster.port);
    let client = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(client) = async_nats::connect(&url).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the cluster starts");
    let js = jetstream::new(client);
    let stream = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(mut stream) = js
                .get_or_create_stream(async_nats::jetstream::stream::Config {
                    name: turmeric_protocol::STREAM_NAME.into(),
                    subjects: vec!["turmeric.ingest.>".into()],
                    num_replicas: 3,
                    ..Default::default()
                })
                .await
            {
                let info = stream.info().await.unwrap();
                if info
                    .cluster
                    .as_ref()
                    .is_some_and(|cluster| cluster.leader.is_some())
                {
                    break stream;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the replicated stream elects a leader");

    let batch_id = uuid::Uuid::new_v4().to_string();
    let spellings = [batch_id.clone()];
    let message = |project: &str| Outbound {
        kind: SubjectKind::Events,
        msg_id: format!("{project}:{batch_id}:events:v2"),
        payload: batch(&batch_id, "2026-10-20T12:00:00.000Z").into_bytes(),
    };
    let subject = |project: &str| format!("turmeric.ingest.{project}.events");
    pipeline::publish_channel(
        &js,
        subject("cluster-a"),
        "cluster-a",
        &message("cluster-a"),
        Some((&stream, &spellings)),
        1_048_576,
    )
    .await
    .expect("the first publish is acknowledged");
    pipeline::publish_channel(
        &js,
        subject("cluster-a"),
        "cluster-a",
        &message("cluster-a"),
        Some((&stream, &spellings)),
        1_048_576,
    )
    .await
    .expect("the retry of the same batch is acknowledged");
    pipeline::publish_channel(
        &js,
        subject("cluster-b"),
        "cluster-b",
        &message("cluster-b"),
        Some((&stream, &spellings)),
        1_048_576,
    )
    .await
    .expect("the same batch id in a second project is acknowledged");
    for project in ["cluster-a", "cluster-b"] {
        assert_eq!(
            stored_on(&js, &subject(project)).await,
            1,
            "{project} stores one copy and the retry stored nothing new"
        );
    }
}

/// A duplicate acknowledgement is success only when the message holding the id
/// is this channel's own, on this subject. A marker that claims the scoped id
/// proves the data landed elsewhere or not at all; recording success on it
/// answers 200 with no channel data, and every later retry repeats that 200.
#[tokio::test]
async fn a_duplicate_ack_naming_a_marker_is_not_a_channel() {
    let _stream = STREAM.lock().await;
    let Some((_state, js, _metrics, project, _retention)) = harness_state().await else {
        return;
    };
    let batch_id = uuid::Uuid::new_v4().to_string();
    let events = format!("turmeric.ingest.{project}.events");
    let migration = format!("turmeric.ingest.{project}.migration");
    let claimed = format!("{project}:{batch_id}:events:v2");
    let message = Outbound {
        kind: SubjectKind::Events,
        msg_id: claimed.clone(),
        payload: b"{\"events\":[]}".to_vec(),
    };
    publish_with_id(&js, &migration, &claimed, "claim").await;
    let error = pipeline::publish_channel(&js, events.clone(), &project, &message, None, 65_536)
        .await
        .expect_err("a marker does not prove the channel stored");
    assert_eq!(
        error.to_string(),
        "duplicate message id does not name this channel"
    );
    assert_eq!(stored_on(&js, &events).await, 0);
    // A duplicate naming this subject is the channel itself: the first publish
    // stores it and the second is acknowledged as the same message.
    let other = uuid::Uuid::new_v4().to_string();
    let own = Outbound {
        kind: SubjectKind::Events,
        msg_id: format!("{project}:{other}:events:v2"),
        payload: b"{\"network\":[]}".to_vec(),
    };
    pipeline::publish_channel(&js, events.clone(), &project, &own, None, 65_536)
        .await
        .expect("the channel fits and stores");
    pipeline::publish_channel(&js, events.clone(), &project, &own, None, 65_536)
        .await
        .expect("a duplicate naming this subject is this channel");
    assert_eq!(stored_on(&js, &events).await, 1);
}
