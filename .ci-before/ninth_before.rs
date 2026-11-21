//! Temporary comparison: the same scenario as
//! `eight_batch_lifecycles_are_held_and_the_ninth_is_shed_before_its_body`
//! compiled against the router before the batch gate existed. It is not part
//! of the suite; the failed-before run copies it over the test module.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use tokio::sync::{Notify, Semaphore};
use tower::ServiceExt;
use turmeric_ingest::batch_quota::Adapter;
use turmeric_ingest::handler::{AppState, router};
use turmeric_ingest::pipeline::Limits;
use turmeric_ingest::quota::{Clock, Evaluator, ReadFuture, Source, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_protocol::usage::{Contribution, DayRange, Evidence, Quota, Usage};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

#[path = "../src/test_support.rs"]
mod test_support;

const ORIGIN: &str = "http://127.0.0.1:4173";
const KEY: &[u8] = &[7u8; 32];
static PROJECT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

#[derive(Clone)]
struct BlockingSource {
    entered: Arc<Notify>,
    release: Arc<Semaphore>,
}

impl Source for BlockingSource {
    fn settings(&self, _project: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release
                .acquire()
                .await
                .expect("release stays open")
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
            Ok(Evidence {
                usage: Usage::default(),
                visible: vec![],
            })
        })
    }
}

async fn state() -> Option<AppState> {
    let url = match std::env::var("TURMERIC_NATS_URL") {
        Ok(url) => url,
        Err(_) => return None,
    };
    let client = async_nats::connect(url).await.expect("connects to NATS");
    let max_payload = client.server_info().max_payload;
    let (projects, project) = test_support::projects(ORIGIN, KEY).await?;
    let _ = PROJECT.set(project);
    let metrics = Metrics::in_memory();
    let source = BlockingSource {
        entered: Arc::new(Notify::new()),
        release: Arc::new(Semaphore::new(0)),
    };
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(source.clone()), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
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
        quota: Arc::new(Adapter::new(evaluator, clock, retention)),
        replay_quota: Arc::new(ReplayAdapter::new(
            Arc::new(Evaluator::new(Arc::new(turmeric_ingest::quota::Unlimited), Arc::new(UtcClock))),
            Arc::new(UtcClock),
            Arc::new(Retention::new(1 << 20, Metrics::in_memory())),
        )),
    })
}

fn token() -> String {
    let now = chrono::Utc::now().timestamp();
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: PROJECT.get().expect("project").clone(),
            origin: ORIGIN.into(),
            session_id: "s1".into(),
            user: None,
            iat: now,
            exp: now + 3600,
        },
        KEY,
    )
}

fn batch(id: &str) -> String {
    serde_json::json!({
        "batch_id": id,
        "sent_at": chrono::Utc::now().to_rfc3339(),
        "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": []
    })
    .to_string()
}

#[tokio::test]
async fn ninth_request_reads_its_body_when_eight_are_held() {
    let Some(state) = state().await else {
        panic!("services are required");
    };
    let token = token();
    let app = router(state);
    let mut held = Vec::new();
    for index in 0..8 {
        let app = app.clone();
        let token = token.clone();
        let body = batch(&format!("before-{index}"));
        held.push(tokio::spawn(async move {
            let request = HttpRequest::builder()
                .method("POST")
                .uri(format!("/_turmeric/e?t={token}"))
                .header("origin", ORIGIN)
                .body(Body::from(body))
                .expect("request builds");
            app.oneshot(request).await.expect("responds").status()
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let ninth = HttpRequest::builder()
        .method("POST")
        .uri(format!("/_turmeric/e?t={token}"))
        .header("origin", ORIGIN)
        .body(Body::from(batch("before-ninth")))
        .expect("request builds");
    let started = std::time::Instant::now();
    let response = tokio::time::timeout(Duration::from_secs(5), app.clone().oneshot(ninth)).await;
    for task in held {
        task.abort();
    }
    match response {
        Ok(Ok(response)) => assert_ne!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "the pre-change router shed the ninth request"
        ),
        Ok(Err(error)) => panic!("ninth request failed: {error}"),
        Err(_) => assert!(
            started.elapsed() >= Duration::from_secs(5),
            "the pre-change router answered before reading the body"
        ),
    }
}
