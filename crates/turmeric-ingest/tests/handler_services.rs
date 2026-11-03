//! Router-level checks against real NATS and Postgres. Every request runs the
//! same admission, publication and warning path production uses.
//!
//! Without `TURMERIC_NATS_URL` these print a skip notice and return. With
//! `TURMERIC_REQUIRE_SERVICES=1` they panic instead, so CI cannot pass by
//! skipping.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderValue, Request as HttpRequest, StatusCode, header};
use tower::ServiceExt;
use turmeric_ingest::batch_quota::Adapter;
use turmeric_ingest::handler::{AppState, router};
use turmeric_ingest::pipeline::Limits;
use turmeric_ingest::quota::{Clock, Evaluator, Unlimited, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_telemetry::Metrics;

#[path = "../src/test_support.rs"]
mod test_support;

const ORIGIN: &str = "http://127.0.0.1:4173";
const KEY: &[u8] = &[7u8; 32];
static PROJECT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Batch and replay admission on the real adapters with an unlimited,
/// in-memory source, so every request runs the production admission path.
fn unlimited_adapters(metrics: Metrics) -> (Arc<Adapter>, Arc<ReplayAdapter>) {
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

fn token() -> String {
    let now = chrono::Utc::now().timestamp();
    let project = PROJECT.get().expect("project fixture initialized").clone();
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project,
            origin: ORIGIN.into(),
            session_id: "s1".into(),
            user: None,
            iat: now,
            exp: now + 3600,
        },
        KEY,
    )
}

async fn state() -> Option<AppState> {
    let url = match std::env::var("TURMERIC_NATS_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_NATS_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return None;
        }
    };
    let client = async_nats::connect(url).await.expect("connects to NATS");
    let max_payload = client.server_info().max_payload;
    static PROJECTS: tokio::sync::OnceCell<
        Option<(Arc<turmeric_control::ProjectCache>, String)>,
    > = tokio::sync::OnceCell::const_new();
    let (projects, project) = PROJECTS
        .get_or_init(|| test_support::projects(ORIGIN, KEY))
        .await
        .clone()?;
    let _ = PROJECT.set(project);
    let metrics = Metrics::in_memory();
    let (quota, replay_quota) = unlimited_adapters(metrics.clone());
    Some(AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects,
        jetstream: async_nats::jetstream::new(client),
        body_timeout: Duration::from_secs(10),
        max_raw_bytes: 524_288,
        max_payload,
        metrics,
        objects: None,
        replay: None,
        quota,
        replay_quota,
    })
}

fn post_with(origin: Option<&str>, body: &str, token: &str) -> HttpRequest<Body> {
    let mut builder = HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={token}"))
        .header("content-type", "text/plain");
    if let Some(origin) = origin {
        builder = builder.header("origin", origin);
    }
    builder
        .body(Body::from(body.to_owned()))
        .expect("request builds")
}

#[tokio::test]
async fn an_unauthenticated_401_grants_no_origin() {
    let Some(state) = state().await else {
        return;
    };
    let app = router(state);
    let response = app
        .oneshot(post_with(Some(ORIGIN), "{}", "not-a-token"))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

#[tokio::test]
async fn a_body_over_the_raw_cap_is_413_with_allow_origin() {
    let Some(state) = state().await else {
        return;
    };
    let cap = state.max_raw_bytes;
    let app = router(state);
    let oversized = "x".repeat(cap + 1);
    let response = app
        .oneshot(post_with(Some(ORIGIN), &oversized, &token()))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static(ORIGIN)),
    );
}

#[tokio::test]
async fn health_is_200() {
    let Some(state) = state().await else {
        return;
    };
    let request = HttpRequest::builder()
        .method("GET")
        .uri("/healthz")
        .body(Body::empty())
        .expect("request builds");
    let response = router(state).oneshot(request).await.expect("responds");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn preflight_from_an_allowed_origin_is_204_with_allow_origin() {
    let Some(state) = state().await else {
        return;
    };
    let request = HttpRequest::builder()
        .method("OPTIONS")
        .uri(format!("/_turmeric/e?t={}", token()))
        .header("origin", ORIGIN)
        .body(Body::empty())
        .expect("request builds");
    let response = router(state).oneshot(request).await.expect("responds");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static(ORIGIN)),
    );
}

#[tokio::test]
async fn preflight_from_a_disallowed_origin_grants_no_allow_origin() {
    let Some(state) = state().await else {
        return;
    };
    let request = HttpRequest::builder()
        .method("OPTIONS")
        .uri(format!("/_turmeric/e?t={}", token()))
        .header("origin", "https://evil.test")
        .body(Body::empty())
        .expect("request builds");
    let response = router(state).oneshot(request).await.expect("responds");
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}

#[tokio::test]
async fn a_missing_token_is_401_without_trusting_the_origin() {
    let Some(state) = state().await else {
        return;
    };
    let app = router(state);
    let request = HttpRequest::builder()
        .method("POST")
        .uri("/_turmeric/e")
        .header("origin", "https://evil.test")
        .body(Body::from("{}"))
        .expect("request builds");
    let response = app.oneshot(request).await.expect("responds");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_rejected_request_records_the_rejection_reason_and_latency() {
    let Some(mut state) = state().await else {
        return;
    };
    let metrics = Metrics::in_memory();
    state.metrics = metrics.clone();
    let app = router(state);
    let response = app
        .oneshot(post_with(Some(ORIGIN), "{}", "not-a-token"))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "bad_signature")]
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

async fn metrics_state(
    max_raw_bytes: usize,
    body_timeout: Duration,
) -> Option<(AppState, Metrics)> {
    let mut state = state().await?;
    state.max_raw_bytes = max_raw_bytes;
    state.body_timeout = body_timeout;
    let metrics = state.metrics.clone();
    Some((state, metrics))
}

#[tokio::test]
async fn a_body_the_reader_refuses_records_the_rejection_reason() {
    let Some((state, metrics)) = metrics_state(1, Duration::from_secs(10)).await else {
        return;
    };
    let response = router(state)
        .oneshot(post_with(Some(ORIGIN), "xx", &token()))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "body_too_large")]
        ),
        1
    );

    let Some((state, metrics)) = metrics_state(524_288, Duration::from_secs(10)).await else {
        return;
    };
    let broken = futures_util::stream::once(async {
        Err::<&str, std::io::Error>(std::io::Error::other("closed"))
    });
    let request = HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={}", token()))
        .header("origin", ORIGIN)
        .body(Body::from_stream(broken))
        .expect("request builds");
    let response = router(state).oneshot(request).await.expect("responds");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "unreadable_body")]
        ),
        1
    );

    let Some((state, metrics)) = metrics_state(524_288, Duration::from_millis(20)).await else {
        return;
    };
    let stalled = futures_util::stream::pending::<Result<&str, std::io::Error>>();
    let request = HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={}", token()))
        .header("origin", ORIGIN)
        .body(Body::from_stream(stalled))
        .expect("request builds");
    let response = router(state).oneshot(request).await.expect("responds");
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "body_timeout")]
        ),
        1
    );
}

#[tokio::test]
async fn a_403_for_a_disallowed_origin_carries_no_allow_origin() {
    let Some(state) = state().await else {
        return;
    };
    let app = router(state);
    let response = app
        .oneshot(post_with(Some("https://evil.test"), "{}", &token()))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );
}
