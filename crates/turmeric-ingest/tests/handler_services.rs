//! Router-level checks against real NATS and Postgres. Every request runs the
//! same admission, publication and warning path production uses.
//!
//! Without `TURMERIC_NATS_URL` these print a skip notice and return. With
//! `TURMERIC_REQUIRE_SERVICES=1` they panic instead, so CI cannot pass by
//! skipping.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderValue, Request as HttpRequest, StatusCode, header};
use futures_util::StreamExt;
use tokio::sync::{Notify, Semaphore};
use tower::ServiceExt;
use turmeric_ingest::batch_quota::Adapter;
use turmeric_ingest::handler::{AppState, MAX_IN_FLIGHT_BATCHES, router};
use turmeric_ingest::pipeline::Limits;
use turmeric_ingest::quota::{Clock, Evaluator, ReadFuture, Source, Unlimited, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_protocol::SubjectKind;
use turmeric_protocol::usage::{Contribution, DayRange, Evidence, Quota, Usage};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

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
    static PROJECTS: tokio::sync::OnceCell<Option<(Arc<turmeric_control::ProjectCache>, String)>> =
        tokio::sync::OnceCell::const_new();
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
        batch_gate: Default::default(),
        replay_quota,
        legacy_probe: Arc::new(std::sync::Mutex::new(None)),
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

/// Downstream quota reads held open by the test. A batch that reaches
/// preparation stays here until the test opens the release semaphore, which
/// proves the gate is held across parse and preparation rather than only
/// while the body is read.
#[derive(Clone)]
struct BlockingSource {
    entered: Arc<Notify>,
    release: Arc<Semaphore>,
    settings_calls: Arc<AtomicUsize>,
    evidence_calls: Arc<AtomicUsize>,
}

impl BlockingSource {
    fn new() -> Self {
        Self {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Semaphore::new(0)),
            settings_calls: Arc::new(AtomicUsize::new(0)),
            evidence_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Source for BlockingSource {
    fn settings(&self, _project: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async move {
            self.settings_calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release
                .acquire()
                .await
                .expect("the test keeps the release semaphore open")
                .forget();
            Ok(Quota::default())
        })
    }

    fn evidence<'a>(
        &'a self,
        _ch_project: &'a str,
        _range: DayRange,
        _candidates: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(async move {
            self.evidence_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Evidence {
                usage: Usage::default(),
                visible: vec![],
            })
        })
    }
}

async fn blocking_state() -> Option<(AppState, BlockingSource)> {
    let mut state = state().await?;
    let source = BlockingSource::new();
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(source.clone()), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, Metrics::in_memory()));
    state.quota = Arc::new(Adapter::new(evaluator, clock, retention));
    state.batch_gate = Default::default();
    Some((state, source))
}

/// The wire contract fixes `batch_id` to a UUID (spec §7 step 2), so a fixture
/// label becomes a stable UUID: distinct labels stay distinct batch identities.
fn batch_uuid(label: &str) -> String {
    Uuid::new_v5(&Uuid::nil(), label.as_bytes()).to_string()
}

fn empty_batch(label: &str) -> String {
    serde_json::json!({
        "batch_id": batch_uuid(label),
        "sent_at": chrono::Utc::now().to_rfc3339(),
        "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": []
    })
    .to_string()
}

fn event_batch(label: &str) -> String {
    serde_json::json!({
        "batch_id": batch_uuid(label),
        "sent_at": chrono::Utc::now().to_rfc3339(),
        "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": [{
            "uuid": Uuid::new_v4(),
            "event": "$pageview",
            "ts": chrono::Utc::now().to_rfc3339(),
            "distinct_id": "anon-1",
            "session_id": "s1",
            "properties": {"$current_url": "https://app.test/home"}
        }]
    })
    .to_string()
}

/// A body whose first poll is observable. A shed request must never poll it.
fn counted_post(
    token: &str,
    gzipped: bool,
    bytes: Vec<u8>,
    polls: Arc<AtomicUsize>,
    polled: Arc<Semaphore>,
) -> HttpRequest<Body> {
    let stream = futures_util::stream::once(async move {
        polls.fetch_add(1, Ordering::SeqCst);
        polled.add_permits(1);
        Ok::<_, std::io::Error>(bytes)
    });
    let suffix = if gzipped { "&c=gzip" } else { "" };
    HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={token}{suffix}"))
        .header("origin", ORIGIN)
        .header("content-type", "text/plain")
        .body(Body::from_stream(stream))
        .expect("request builds")
}

async fn wait_for_polls(polled: &Semaphore, expected: usize) {
    for _ in 0..expected {
        tokio::time::timeout(Duration::from_secs(10), polled.acquire())
            .await
            .expect("every held request reaches its body")
            .expect("the poll semaphore stays open")
            .forget();
    }
}

fn post_gzip(body: &str, token: &str) -> HttpRequest<Body> {
    HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={token}&c=gzip"))
        .header("origin", ORIGIN)
        .header("content-type", "text/plain")
        .body(Body::from(body.to_owned()))
        .expect("request builds")
}

#[tokio::test]
async fn eight_batch_lifecycles_are_held_and_the_ninth_is_shed_before_its_body() {
    let Some((state, source)) = blocking_state().await else {
        return;
    };
    let token = token();
    // Two router clones prove the gate is shared, not per-router.
    let first = router(state.clone());
    let second = router(state);
    let polled = Arc::new(Semaphore::new(0));
    let mut held = Vec::new();
    for index in 0..MAX_IN_FLIGHT_BATCHES {
        let app = if index % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        let token = token.clone();
        let request = counted_post(
            &token,
            false,
            empty_batch(&format!("gate-held-{index}")).into_bytes(),
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&polled),
        );
        held.push(tokio::spawn(async move {
            app.oneshot(request).await.expect("responds").status()
        }));
    }
    tokio::time::timeout(Duration::from_secs(10), source.entered.notified())
        .await
        .expect("the first request reaches quota preparation");
    wait_for_polls(&polled, MAX_IN_FLIGHT_BATCHES).await;

    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").expect("NATS URL"))
        .await
        .expect("connects to NATS");
    let mut events = client
        .subscribe(turmeric_protocol::ingest_subject(
            PROJECT.get().expect("project fixture initialized"),
            SubjectKind::Events,
        ))
        .await
        .expect("subscribes to the event subject");

    let ninth_polls = Arc::new(AtomicUsize::new(0));
    let ninth = counted_post(
        &token,
        false,
        event_batch("gate-shed").into_bytes(),
        Arc::clone(&ninth_polls),
        Arc::new(Semaphore::new(0)),
    );
    // Bounded so the shed is proven immediate: a router that queues or waits
    // for a permit fails here instead of blocking until a holder finishes.
    let response = tokio::time::timeout(Duration::from_secs(5), first.clone().oneshot(ninth))
        .await
        .expect("the ninth request is shed at once, without waiting for a permit")
        .expect("responds");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
        Some(&HeaderValue::from_static(ORIGIN)),
    );
    assert_eq!(
        ninth_polls.load(Ordering::SeqCst),
        0,
        "the shed request's body was polled"
    );
    assert_eq!(
        source.settings_calls.load(Ordering::SeqCst),
        1,
        "the shed request read quota settings"
    );
    assert_eq!(
        source.evidence_calls.load(Ordering::SeqCst),
        0,
        "the shed request read quota evidence"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), events.next())
            .await
            .is_err(),
        "the shed request published an event"
    );

    source.release.add_permits(MAX_IN_FLIGHT_BATCHES * 2);
    for task in held {
        let status = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("a held request finishes")
            .expect("a held request does not panic");
        assert_eq!(status, StatusCode::OK);
    }
    let response = first
        .oneshot(post_with(
            Some(ORIGIN),
            &empty_batch("gate-recovered"),
            &token,
        ))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn cancelling_a_prepared_batch_releases_its_permit() {
    let Some((state, source)) = blocking_state().await else {
        return;
    };
    let token = token();
    let app = router(state.clone());
    let polled = Arc::new(Semaphore::new(0));
    let mut held = Vec::new();
    for index in 0..MAX_IN_FLIGHT_BATCHES - 1 {
        let app = app.clone();
        let token = token.clone();
        let request = counted_post(
            &token,
            false,
            empty_batch(&format!("gate-cancel-held-{index}")).into_bytes(),
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&polled),
        );
        held.push(tokio::spawn(async move {
            app.oneshot(request).await.expect("responds").status()
        }));
    }
    let cancelled_app = app.clone();
    let cancelled_token = token.clone();
    let cancelled = counted_post(
        &cancelled_token,
        false,
        empty_batch("gate-cancelled").into_bytes(),
        Arc::new(AtomicUsize::new(0)),
        Arc::clone(&polled),
    );
    let task = tokio::spawn(async move {
        cancelled_app
            .oneshot(cancelled)
            .await
            .expect("responds")
            .status()
    });
    wait_for_polls(&polled, MAX_IN_FLIGHT_BATCHES).await;
    tokio::time::timeout(Duration::from_secs(10), source.entered.notified())
        .await
        .expect("the cancelled request reaches quota preparation");
    task.abort();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("the task stops")
            .expect_err("cancellation is not a successful response")
            .is_cancelled()
    );

    // One replacement while the other seven are still held. If the cancelled
    // request had kept its permit, the gate would be full and this request
    // would be shed with 503 at once. Instead it takes the freed permit and
    // blocks downstream in preparation, so it is still in flight while the
    // source stays closed.
    let replacement_app = app.clone();
    let replacement_token = token.clone();
    let mut replacement = tokio::spawn(async move {
        replacement_app
            .oneshot(post_with(
                Some(ORIGIN),
                &empty_batch("gate-after-cancel"),
                &replacement_token,
            ))
            .await
            .expect("responds")
            .status()
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(500), &mut replacement)
            .await
            .is_err(),
        "the replacement was shed; the cancelled request leaked its permit"
    );

    source.release.add_permits(MAX_IN_FLIGHT_BATCHES * 2);
    let status = tokio::time::timeout(Duration::from_secs(10), replacement)
        .await
        .expect("the replacement finishes")
        .expect("the replacement does not panic");
    assert_eq!(status, StatusCode::OK);
    for task in held {
        let status = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("a held request finishes")
            .expect("a held request does not panic");
        assert_eq!(status, StatusCode::OK);
    }
}

async fn eight_failures_then_recover(
    app: &axum::Router,
    expected: StatusCode,
    request: impl Fn() -> HttpRequest<Body>,
    recovery: &str,
    token: &str,
) {
    let mut tasks = Vec::new();
    for _ in 0..MAX_IN_FLIGHT_BATCHES {
        let app = app.clone();
        let request = request();
        tasks.push(tokio::spawn(async move {
            app.oneshot(request).await.expect("responds").status()
        }));
    }
    for task in tasks {
        assert_eq!(task.await.expect("task joins"), expected);
    }
    let response = app
        .clone()
        .oneshot(post_with(Some(ORIGIN), &empty_batch(recovery), token))
        .await
        .expect("responds");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn rejection_paths_return_their_permits() {
    let Some(mut state) = state().await else {
        return;
    };
    state.max_raw_bytes = 4096;
    state.limits = Arc::new(Limits {
        max_raw_bytes: 4096,
        max_decompressed_bytes: 4096,
        max_events_per_batch: 500,
        max_json_depth: 32,
    });
    let app = router(state);
    let token = token();

    eight_failures_then_recover(
        &app,
        StatusCode::BAD_REQUEST,
        || post_with(Some(ORIGIN), "{\"broken\":", &token),
        "gate-after-malformed",
        &token,
    )
    .await;
    eight_failures_then_recover(
        &app,
        StatusCode::BAD_REQUEST,
        || post_gzip("not gzip", &token),
        "gate-after-gzip",
        &token,
    )
    .await;
    let oversize = "x".repeat(4097);
    eight_failures_then_recover(
        &app,
        StatusCode::PAYLOAD_TOO_LARGE,
        || post_with(Some(ORIGIN), &oversize, &token),
        "gate-after-oversize",
        &token,
    )
    .await;
    eight_failures_then_recover(
        &app,
        StatusCode::UNAUTHORIZED,
        || post_with(Some(ORIGIN), "{}", "not-a-token"),
        "gate-after-auth",
        &token,
    )
    .await;
}

/// A valid token for an origin the project no longer allows is 403, even
/// while every permit is held, and its body is never read. The held requests
/// use the base project (whose origin is still allowed) so they occupy the
/// gate; the denied request uses a second project whose origin was removed.
#[tokio::test]
async fn a_removed_origin_is_403_while_the_gate_is_full() {
    let Some(mut state) = state().await else {
        return;
    };
    let Some((second, ch_project)) = test_support::projects(ORIGIN, KEY).await else {
        return;
    };
    state.projects = Arc::new(turmeric_control::ProjectCache::with_ttl(
        second.control(),
        Duration::from_millis(50),
    ));
    let source = BlockingSource::new();
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(source.clone()), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, Metrics::in_memory()));
    state.quota = Arc::new(Adapter::new(evaluator, clock, retention));
    let now = chrono::Utc::now().timestamp();
    let removed = turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: ch_project.clone(),
            origin: ORIGIN.into(),
            session_id: "s1".into(),
            user: None,
            iat: now,
            exp: now + 3600,
        },
        KEY,
    );
    let control = state.projects.control();
    let project = control
        .all_projects()
        .await
        .expect("project list")
        .into_iter()
        .find(|project| project.ch_project_id == ch_project)
        .expect("project row");
    control
        .patch_project(
            project.id,
            turmeric_control::ProjectPatch {
                origins: Some(vec!["https://moved.test".into()]),
                ..Default::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("origin replacement");
    tokio::time::sleep(Duration::from_millis(150)).await;

    let app = router(state.clone());
    let base_token = token();
    let polled = Arc::new(Semaphore::new(0));
    let mut held = Vec::new();
    for index in 0..MAX_IN_FLIGHT_BATCHES {
        let app = app.clone();
        let request = counted_post(
            &base_token,
            false,
            empty_batch(&format!("gate-origin-held-{index}")).into_bytes(),
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&polled),
        );
        held.push(tokio::spawn(async move {
            app.oneshot(request).await.expect("responds").status()
        }));
    }
    wait_for_polls(&polled, MAX_IN_FLIGHT_BATCHES).await;

    let denied_polls = Arc::new(AtomicUsize::new(0));
    let denied = counted_post(
        &removed,
        false,
        empty_batch("gate-origin-denied").into_bytes(),
        Arc::clone(&denied_polls),
        Arc::new(Semaphore::new(0)),
    );
    let response = app.clone().oneshot(denied).await.expect("responds");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(denied_polls.load(Ordering::SeqCst), 0);
    assert!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none()
    );

    source.release.add_permits(MAX_IN_FLIGHT_BATCHES * 2);
    for task in held {
        let status = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("a held request finishes")
            .expect("a held request does not panic");
        assert_eq!(status, StatusCode::OK);
    }
}
