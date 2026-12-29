//! Original `POST /_turmeric/e` acceptance with the process batch adapter.
//!
//! Postgres settings travel through the real project PATCH. Ingest admits
//! through `pipeline::validate` and the one shared adapter, publishes accepted
//! channels, and answers every degraded or rejected outcome with
//! `warnings::respond`. The writer consumes the same stream into ClickHouse.
//! Tests skip without service environment variables and panic when
//! `TURMERIC_REQUIRE_SERVICES=1`.

use std::{sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use chrono::{DateTime, Utc};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tower::ServiceExt as _;
use turmeric_control::{
    Actor, Control, NewApiToken, NewProject, ProjectCache, ProjectSettings, RetentionCache, Role,
    Scope,
};
use turmeric_ingest::{
    batch_quota::Adapter,
    handler::{self, AppState},
    normalize::RequestFacts,
    pipeline::{self, Limits, ProjectIdentity},
    quota::{Decision, Evaluator, Outcome, UtcClock},
    stream::{self, StreamSettings},
};
use turmeric_protocol::SubjectKind;
use turmeric_store::{
    quota::DatabaseSource,
    writer::{self, WriterSettings},
};
use uuid::Uuid;

const ORIGIN: &str = "https://q.test";
const KEY: &[u8] = &[7u8; 32];

/// The default `[ingest] quota_retention_bytes`.
const DEFAULT_RETENTION: usize = 64 * 1024 * 1024;

fn required(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

struct World {
    api: axum::Router,
    ingest: axum::Router,
    token: String,
    project_id: Uuid,
    ch_project: String,
    clickhouse: clickhouse::Client,
    // Held so the control connection outlives the test.
    _control: Control,
    metrics: turmeric_telemetry::Metrics,
    evaluator: Arc<Evaluator>,
    quota: Arc<Adapter>,
    retention: Arc<turmeric_ingest::retention::Retention>,
    writer: Option<oneshot::Sender<()>>,
    writer_task: Option<tokio::task::JoinHandle<()>>,
}

impl World {
    /// Stops the writer and waits until it has deleted its project consumers.
    /// Drop only signals shutdown; joining waits until this world's consumers
    /// are gone before the next test creates its own.
    async fn close(mut self) {
        if let Some(stop) = self.writer.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.writer_task.take() {
            let _ = task.await;
        }
    }
}

async fn world(settings: ProjectSettings) -> Option<World> {
    world_with(settings, None).await
}

async fn world_with(
    settings: ProjectSettings,
    objects: Option<turmeric_objects::Storage>,
) -> Option<World> {
    let (Some(database), Some(nats), Some(clickhouse_url)) = (
        required("TURMERIC_DATABASE_URL"),
        required("TURMERIC_NATS_URL"),
        required("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: HTTP quota services are not configured");
        return None;
    };
    let control = Control::connect(&database).await.expect("postgres");
    control.migrate().await.expect("postgres schema");
    let clickhouse = turmeric_store::client(&clickhouse_url, "default", "");
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .expect("clickhouse schema");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("hq-{suffix}"), "HTTP quota", &Actor::Platform)
        .await
        .expect("org");
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "quota".into(),
                name: "Quota".into(),
                ch_project_id: format!("hq-{suffix}"),
                origins: vec![ORIGIN.into()],
                settings,
            },
            &Actor::Platform,
        )
        .await
        .expect("project");
    control
        .add_signing_key(created.project.id, "k1", KEY.to_vec(), &Actor::Platform)
        .await
        .expect("signing key");
    let api_token = control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(created.project.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("api token");
    let projects = Arc::new(ProjectCache::with_ttl(
        control.clone(),
        Duration::from_millis(50),
    ));
    let client = async_nats::connect(nats).await.expect("nats");
    let js = async_nats::jetstream::new(client);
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
    .expect("stream");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let (stop, shutdown) = oneshot::channel();
    let writer = writer::run(
        js.clone(),
        clickhouse.clone(),
        WriterSettings {
            consumer_name: format!("http-quota-{suffix}"),
            project: Some(created.project.ch_project_id.clone()),
            projects: Arc::new(RetentionCache::new(control.clone())),
            metrics: metrics.clone(),
            object_storage: None,
            symbolicator: Arc::new(tokio::sync::Mutex::new(
                turmeric_symbolicate::Symbolicator::new(256, metrics.clone()),
            )),
        },
        async move {
            let _ = shutdown.await;
        },
    );
    let writer_task = tokio::spawn(async move {
        if let Err(error) = writer.await {
            tracing::error!(%error, "http quota writer stopped");
        }
    });
    let clock = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let retention = Arc::new(turmeric_ingest::retention::Retention::new(
        DEFAULT_RETENTION,
        metrics.clone(),
    ));
    let quota = Arc::new(Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention.clone(),
    ));
    let ingest = handler::router(AppState {
        legacy_probe: Arc::new(std::sync::Mutex::new(Some(stream))),
        ..state(StateParts {
            projects: &projects,
            jetstream: js.clone(),
            max_payload: 1024 * 1024,
            metrics: metrics.clone(),
            quota: quota.clone(),
            objects,
            evaluator: evaluator.clone(),
            clock,
            retention: retention.clone(),
        })
    });
    let api = turmeric_api::router(turmeric_api::AppState {
        control: control.clone(),
        sdk: None,
        clickhouse: clickhouse.clone(),
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    });
    Some(World {
        api,
        ingest,
        token: api_token.plaintext,
        project_id: created.project.id,
        ch_project: created.project.ch_project_id,
        clickhouse,
        _control: control,
        metrics,
        evaluator,
        quota,
        retention,
        writer: Some(stop),
        writer_task: Some(writer_task),
    })
}

struct StateParts<'a> {
    projects: &'a Arc<ProjectCache>,
    jetstream: async_nats::jetstream::Context,
    max_payload: usize,
    metrics: turmeric_telemetry::Metrics,
    quota: Arc<Adapter>,
    objects: Option<turmeric_objects::Storage>,
    evaluator: Arc<Evaluator>,
    clock: Arc<dyn turmeric_ingest::quota::Clock>,
    retention: Arc<turmeric_ingest::retention::Retention>,
}

fn state(parts: StateParts<'_>) -> AppState {
    let StateParts {
        projects,
        jetstream,
        max_payload,
        metrics,
        quota,
        objects,
        evaluator,
        clock,
        retention,
    } = parts;
    let replay = objects
        .is_some()
        .then(|| turmeric_ingest::handler::ReplayState {
            limits: turmeric_ingest::replay::ReplayLimits {
                max_raw_bytes: 64 * 1024,
                max_decompressed_bytes: 256 * 1024,
                asset_min_bytes: 1024,
                max_json_depth: turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH,
            },
            active: turmeric_protocol::replay_crypto::Kek {
                kid: "rk1".into(),
                key: [9u8; 32],
            },
            lookup: Arc::new(|kid: &str| (kid == "rk1").then_some([9u8; 32])),
        });
    AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects: projects.clone(),
        jetstream,
        body_timeout: Duration::from_secs(5),
        max_raw_bytes: 524_288,
        max_payload,
        metrics,
        objects,
        replay,
        quota,
        replay_quota: Arc::new(turmeric_ingest::replay_quota::Adapter::new(
            evaluator, clock, retention,
        )),
        legacy_probe: Arc::new(std::sync::Mutex::new(None)),
        batch_gate: Default::default(),
    }
}

fn token(project: &str) -> String {
    let now = Utc::now().timestamp();
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: project.into(),
            origin: ORIGIN.into(),
            session_id: "s".into(),
            user: None,
            iat: now - 10,
            exp: now + 3600,
        },
        KEY,
    )
}

fn event(id: Uuid, ts: DateTime<Utc>) -> Value {
    json!({
        "uuid": id, "event": "click", "ts": ts.to_rfc3339(),
        "session_id": "s", "distinct_id": "a", "properties": {}
    })
}

fn network(id: Uuid, ts: DateTime<Utc>, body: &str) -> Value {
    json!({
        "uuid": id, "ts": ts.to_rfc3339(), "session_id": "s", "distinct_id": "a",
        "method": "POST", "url": "https://q.test/orders", "status": 201,
        "initiator": "fetch", "start": 0.0, "duration": 1.0,
        "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
        "request_headers": {"content-type": "application/json"},
        "response_headers": {"x-request-id": "abc"},
        "request_body": {"body": body, "truncated": false, "original_size": body.len()},
        "response_body": null, "trace_id": null, "span_id": null, "error": null
    })
}

fn error_record(id: Uuid, ts: DateTime<Utc>, kind: &str) -> Value {
    json!({
        "uuid": id, "ts": ts.to_rfc3339(), "session_id": "s", "distinct_id": "a",
        "kind": kind, "level": "error", "count": 1, "message": kind,
        "type": "Error", "stack": [], "args": [], "url": "https://q.test/app.js",
        "release": "1"
    })
}

fn batch(
    id: &str,
    sent: DateTime<Utc>,
    events: Vec<Value>,
    network: Vec<Value>,
    errors: Vec<Value>,
) -> String {
    json!({
        "batch_id": id, "sent_at": sent.to_rfc3339(), "attempt": 1,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": events, "network": network, "errors": errors
    })
    .to_string()
}

async fn post(app: &axum::Router, project: &str, body: String) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/_turmeric/e?t={}", token(project)))
                .header(header::ORIGIN, ORIGIN)
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn patch_cap(world: &World, cap: i64) {
    let settings = ProjectSettings {
        max_events_per_day: Some(cap),
        ..ProjectSettings::default()
    };
    let response = world
        .api
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/api/v1/projects/{}", world.project_id))
                .header(header::AUTHORIZATION, format!("Bearer {}", world.token))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::IF_MATCH, "*")
                .body(Body::from(json!({"settings": settings}).to_string()))
                .expect("patch"),
        )
        .await
        .expect("patch response");
    assert_eq!(response.status(), StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(80)).await;
}

async fn count(world: &World, table: &str) -> u64 {
    world
        .clickhouse
        .query(&format!(
            "SELECT count() FROM turmeric.{table} WHERE project_id = ?"
        ))
        .bind(&world.ch_project)
        .fetch_one()
        .await
        .expect("count")
}

async fn wait_count(world: &World, table: &str, expected: u64) -> u64 {
    let mut seen = 0;
    // The writer filters to this project, so another test's batches are not
    // in its deliveries. The bound covers insert lag, not a latency assertion.
    for _ in 0..200 {
        seen = count(world, table).await;
        if seen >= expected {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    seen
}

async fn warning_rows(world: &World, batch: &str, reason: &str) -> u64 {
    let mut seen = 0;
    for _ in 0..50 {
        seen = world
            .clickhouse
            .query(
                "SELECT count() FROM turmeric.ingestion_warnings WHERE project_id = ? AND batch_id = ? AND reason = ?",
            )
            .bind(&world.ch_project)
            .bind(Uuid::parse_str(batch).expect("batch uuid"))
            .bind(reason)
            .fetch_one()
            .await
            .expect("warning rows");
        if seen > 0 {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    seen
}

fn warning_metric(world: &World, reason: &str) -> u64 {
    world.metrics.snapshot().counter(
        "turmeric.ingest.warnings",
        &[("project", &world.ch_project), ("reason", reason)],
    )
}

#[tokio::test]
async fn http_day_cap_rejects_the_eleventh_event_without_publication() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(10),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let first: Vec<_> = (0..10).map(|_| event(Uuid::new_v4(), at)).collect();
    let first_id = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(&first_id.to_string(), at, first, vec![], vec![]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("warnings").is_none(), "{body}");
    assert_eq!(wait_count(&world, "events", 10).await, 10);

    let second_id = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &second_id.to_string(),
            at,
            vec![event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"], "quota_exceeded");
    assert_eq!(body["warnings"], json!(["events_rejected"]));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(count(&world, "events").await, 10);
    assert_eq!(
        warning_rows(&world, &second_id.to_string(), "events_rejected").await,
        1
    );
    assert_eq!(warning_metric(&world, "events_rejected"), 1);
    world.close().await;
}

/// R5: a non-SDK client that numbers its batches "1", "2", … used to get a
/// 200 for a quota-rejected batch with its warning silently lost. The UUID
/// rule refuses it 400 before quota runs.
#[tokio::test]
async fn a_non_uuid_batch_id_over_quota_is_400_malformed_batch() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(0),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch("1", at, vec![event(Uuid::new_v4(), at)], vec![], vec![]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "malformed_batch");
    assert_eq!(count(&world, "events").await, 0);
    assert_eq!(count(&world, "ingestion_warnings").await, 0);
    world.close().await;
}

/// A second spelling of an admitted batch UUID is the same request: it must
/// not reserve again, and its retry must not store a second channel.
#[tokio::test]
async fn a_second_spelling_of_an_admitted_batch_uuid_adds_nothing() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let canonical = Uuid::new_v4().to_string();
    let records = vec![event(Uuid::new_v4(), at)];
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(&canonical, at, records.clone(), vec![], vec![]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(wait_count(&world, "events", 1).await, 1);

    // The 32-hex spelling is the same UUID, so it is the retained request:
    // no second reservation, and its channel dedupes against the first.
    let simple = canonical.replace('-', "");
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(&simple, at, records, vec![], vec![]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(count(&world, "events").await, 1);
    world.close().await;
}

#[tokio::test]
async fn http_network_cap_keeps_metadata_and_drops_bodies() {
    let Some(world) = world(ProjectSettings {
        max_network_body_bytes_per_day: Some(4),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let id = Uuid::new_v4();
    let batch_id = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &batch_id.to_string(),
            at,
            vec![],
            vec![network(id, at, "abcdef")],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["warnings"], json!(["network_bodies_removed"]));
    assert_eq!(wait_count(&world, "network", 1).await, 1);
    let stored: String = world
        .clickhouse
        .query("SELECT request_body FROM turmeric.network WHERE project_id = ? AND uuid = ?")
        .bind(&world.ch_project)
        .bind(id)
        .fetch_one()
        .await
        .expect("network row");
    assert_eq!(stored, "null");
    let method: String = world
        .clickhouse
        .query("SELECT method FROM turmeric.network WHERE project_id = ? AND uuid = ?")
        .bind(&world.ch_project)
        .bind(id)
        .fetch_one()
        .await
        .expect("method");
    assert_eq!(method, "POST");
    assert_eq!(
        warning_rows(&world, &batch_id.to_string(), "network_bodies_removed").await,
        1
    );
    assert_eq!(warning_metric(&world, "network_bodies_removed"), 1);
    world.close().await;
}

#[tokio::test]
async fn http_console_cap_keeps_non_console_errors() {
    let Some(world) = world(ProjectSettings {
        max_console_records_per_day: Some(0),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let batch_id = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &batch_id.to_string(),
            at,
            vec![],
            vec![],
            vec![
                error_record(Uuid::new_v4(), at, "console"),
                error_record(Uuid::new_v4(), at, "exception"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["warnings"], json!(["console_dropped"]));
    assert_eq!(wait_count(&world, "errors", 1).await, 1);
    let kinds: u64 = world
        .clickhouse
        .query("SELECT count() FROM turmeric.errors WHERE project_id = ? AND kind = 'exception'")
        .bind(&world.ch_project)
        .fetch_one()
        .await
        .expect("exceptions");
    assert_eq!(kinds, 1);
    let console: u64 = world
        .clickhouse
        .query("SELECT count() FROM turmeric.errors WHERE project_id = ? AND kind = 'console'")
        .bind(&world.ch_project)
        .fetch_one()
        .await
        .expect("console");
    assert_eq!(console, 0);
    assert_eq!(
        warning_rows(&world, &batch_id.to_string(), "console_dropped").await,
        1
    );
    assert_eq!(warning_metric(&world, "console_dropped"), 1);
    world.close().await;
}

#[tokio::test]
async fn http_settings_patch_and_concurrent_requests_share_one_cap() {
    let Some(world) = world(ProjectSettings::default()).await else {
        return;
    };
    patch_cap(&world, 2).await;
    let at = Utc::now();
    let posts = (0..3).map(|_| {
        let app = world.ingest.clone();
        let project = world.ch_project.clone();
        async move {
            post(
                &app,
                &project,
                batch(
                    &Uuid::new_v4().to_string(),
                    at,
                    vec![event(Uuid::new_v4(), at)],
                    vec![],
                    vec![],
                ),
            )
            .await
            .0
        }
    });
    let statuses = futures_util::future::join_all(posts).await;
    let accepted = statuses
        .iter()
        .filter(|status| **status == StatusCode::OK)
        .count();
    let rejected = statuses
        .iter()
        .filter(|status| **status == StatusCode::TOO_MANY_REQUESTS)
        .count();
    assert_eq!(accepted, 2, "{statuses:?}");
    assert_eq!(rejected, 1, "{statuses:?}");
    assert_eq!(wait_count(&world, "events", 2).await, 2);
    world.close().await;
}

#[tokio::test]
async fn http_rollover_charges_the_record_day_not_receipt_day() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let now = Utc::now();
    let noon = now.date_naive().and_hms_opt(12, 0, 0).unwrap().and_utc();
    let receipt = if now >= noon { now } else { noon };
    // sent_at stays at receipt so skew correction preserves the client day.
    // 24h earlier is inside the 25h horizon and on the previous UTC day.
    let yesterday = receipt - chrono::Duration::hours(24);
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &Uuid::new_v4().to_string(),
            receipt,
            vec![event(Uuid::new_v4(), yesterday)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &Uuid::new_v4().to_string(),
            receipt,
            vec![event(Uuid::new_v4(), receipt)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(wait_count(&world, "events", 2).await, 2);
    world.close().await;
}

#[tokio::test]
async fn http_publish_failure_retries_without_double_charge() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let id = Uuid::new_v4();
    let batch_id = Uuid::new_v4();
    let body = batch(
        &batch_id.to_string(),
        at,
        vec![event(id, at)],
        vec![],
        vec![],
    );
    let validated = pipeline::validate(
        &Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        },
        &ProjectIdentity {
            project_id: world.ch_project.clone(),
            allowed_origins: vec![ORIGIN.into()],
        },
        &|kid: &str| (kid == "k1").then(|| KEY.to_vec()),
        pipeline::Request {
            token: &token(&world.ch_project),
            origin: ORIGIN,
            body: body.as_bytes(),
            gzipped: false,
            facts: RequestFacts::default(),
            received_at: at,
        },
    )
    .expect("valid");
    let prepared = world
        .quota
        .prepare(
            world.project_id,
            validated,
            RequestFacts::default(),
            at,
            1024 * 1024,
        )
        .await
        .expect("admitted");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    let directory = std::env::temp_dir().join(format!("http-quota-nats-{batch_id}"));
    let mut server = std::process::Command::new("nats-server")
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(&directory)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("nats-server");
    let client = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(client) = async_nats::connect(format!("127.0.0.1:{port}")).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("isolated nats");
    let mut failing = async_nats::jetstream::new(client);
    failing.set_timeout(Duration::from_millis(200));
    failing
        .create_stream(async_nats::jetstream::stream::Config {
            name: "FAILURES".into(),
            subjects: vec!["turmeric.ingest.other.>".into()],
            ..Default::default()
        })
        .await
        .expect("empty stream");
    assert!(
        world
            .quota
            .publish(world.project_id, &prepared, &failing, 1024 * 1024, None)
            .await
            .is_err()
    );
    server.kill().ok();
    server.wait().ok();
    let _ = std::fs::remove_dir_all(directory);
    let (status, response) = post(&world.ingest, &world.ch_project, body).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(wait_count(&world, "events", 1).await, 1);
    let (status, response) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &Uuid::new_v4().to_string(),
            at,
            vec![event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{response}");
    world.close().await;
}

#[tokio::test]
async fn http_evicted_batch_retry_stores_one_row() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(32),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now()
        .date_naive()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc();
    let id = Uuid::new_v4();
    let batch_id = Uuid::new_v4();
    let body = batch(
        &batch_id.to_string(),
        at,
        vec![event(id, at)],
        vec![],
        vec![],
    );
    let (status, response) = post(&world.ingest, &world.ch_project, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let key = turmeric_ingest::retention::Key::batch(
        world.project_id,
        &world.ch_project,
        &batch_id.to_string(),
    );
    assert!(world.retention.batch(&key, Utc::now()).is_some());
    // Drop the adapter's metadata while the evaluator keeps the request
    // decision and its reservation.
    world.retention.shrink(0, Utc::now());
    assert!(world.retention.batch(&key, Utc::now()).is_none());
    assert_eq!(world.retention.retained_bytes(), 0);
    // The retry recovers the evaluator's finished decision instead of
    // admitting again; its channel message id is unchanged, so the stream's
    // duplicate window keeps the original stored row.
    let (status, response) = post(&world.ingest, &world.ch_project, body).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let mut rows: u64 = 0;
    for _ in 0..50 {
        rows = world
            .clickhouse
            .query("SELECT count() FROM turmeric.events WHERE project_id = ? AND uuid = ?")
            .bind(&world.ch_project)
            .bind(id)
            .fetch_one()
            .await
            .expect("event rows");
        if rows > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(rows, 1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let rows: u64 = world
        .clickhouse
        .query("SELECT count() FROM turmeric.events WHERE project_id = ? AND uuid = ?")
        .bind(&world.ch_project)
        .bind(id)
        .fetch_one()
        .await
        .expect("event rows");
    assert_eq!(rows, 1);
    world.close().await;
}
#[tokio::test]
async fn http_partial_publication_keeps_the_reservation() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let batch_id = Uuid::new_v4();
    let body = batch(
        &batch_id.to_string(),
        at,
        vec![event(Uuid::new_v4(), at)],
        vec![],
        vec![error_record(Uuid::new_v4(), at, "exception")],
    );
    let validated = pipeline::validate(
        &Limits {
            max_raw_bytes: 524_288,
            max_decompressed_bytes: 4_194_304,
            max_events_per_batch: 500,
            max_json_depth: 32,
        },
        &ProjectIdentity {
            project_id: world.ch_project.clone(),
            allowed_origins: vec![ORIGIN.into()],
        },
        &|kid: &str| (kid == "k1").then(|| KEY.to_vec()),
        pipeline::Request {
            token: &token(&world.ch_project),
            origin: ORIGIN,
            body: body.as_bytes(),
            gzipped: false,
            facts: RequestFacts::default(),
            received_at: at,
        },
    )
    .expect("valid");
    let prepared = world
        .quota
        .prepare(
            world.project_id,
            validated,
            RequestFacts::default(),
            at,
            1024 * 1024,
        )
        .await
        .expect("admitted");
    assert_eq!(prepared.decision(), Decision::Accepted);
    // Events publish; the later error channel is proven unattempted.
    world
        .quota
        .finish(
            world.project_id,
            &prepared,
            SubjectKind::Events,
            Outcome::Published,
        )
        .await
        .expect("published events");
    world
        .quota
        .finish(
            world.project_id,
            &prepared,
            SubjectKind::Errors,
            Outcome::DefiniteFailure,
        )
        .await
        .expect("unattempted errors");
    assert!(!world.quota.publishable(world.project_id, &prepared).await);
    let (status, response) = post(&world.ingest, &world.ch_project, body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{response}");
    let (status, response) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &Uuid::new_v4().to_string(),
            at,
            vec![event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{response}");
    assert_eq!(count(&world, "events").await, 0);
    let _ = world
        .evaluator
        .projected(world.project_id, &world.ch_project)
        .await;
    world.close().await;
}

#[tokio::test]
async fn http_malformed_batch_is_rejected_before_quota() {
    let Some(world) = world(ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    })
    .await
    else {
        return;
    };
    let at = Utc::now();
    let (status, body) = post(&world.ingest, &world.ch_project, "{".into()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.get("warnings").is_none(), "{body}");
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &Uuid::new_v4().to_string(),
            at,
            vec![event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    world.close().await;
}

fn replay_chunk(session: &str, id: Uuid, sent: DateTime<Utc>) -> String {
    let stamp = sent.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    json!({
        "session_id": session, "seq": 0, "chunk_id": id, "first_ts": stamp,
        "last_ts": stamp, "sent_at": stamp,
        "events": [{"type": 2, "data": {"source": 1}}]
    })
    .to_string()
}

async fn post_replay(app: &axum::Router, project: &str, body: String) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/_turmeric/r?t={}", token(project)))
                .header(header::ORIGIN, ORIGIN)
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::from(body))
                .expect("replay request"),
        )
        .await
        .expect("replay response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("replay body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn storage() -> Option<turmeric_objects::Storage> {
    let endpoint = required("TURMERIC_S3_ENDPOINT")?;
    Some(
        turmeric_objects::Storage::new(&turmeric_objects::StorageConfig {
            endpoint,
            bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
            region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
            path_style: true,
            access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
                .unwrap_or_else(|_| "minio".into()),
            secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
                .unwrap_or_else(|_| "minio-secret".into()),
        })
        .expect("object storage client"),
    )
}

/// Events, network bodies, console and replay degrade together on one project.
/// Replay rejection stores nothing and does not consume the event cap.
#[tokio::test]
async fn http_replay_cap_rejects_while_events_still_accept() {
    let Some(objects) = storage() else {
        eprintln!("skipping: replay object storage is not configured");
        return;
    };
    let Some(world) = world_with(
        ProjectSettings {
            max_events_per_day: Some(1),
            max_network_body_bytes_per_day: Some(1),
            max_console_records_per_day: Some(0),
            max_replay_bytes_per_day: Some(1),
            ..ProjectSettings::default()
        },
        Some(objects),
    )
    .await
    else {
        return;
    };
    let at = Utc::now();
    let rejected = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &rejected.to_string(),
            at,
            vec![event(Uuid::new_v4(), at), event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"], "quota_exceeded", "{body}");
    assert_eq!(body["warnings"], json!(["events_rejected"]), "{body}");
    assert_eq!(
        warning_rows(&world, &rejected.to_string(), "events_rejected").await,
        1
    );
    let accepted = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &accepted.to_string(),
            at,
            vec![event(Uuid::new_v4(), at)],
            vec![],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(wait_count(&world, "events", 1).await, 1);
    let network_batch = Uuid::new_v4();
    let network_id = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &network_batch.to_string(),
            at,
            vec![],
            vec![network(network_id, at, "abcdef")],
            vec![],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["warnings"],
        json!(["network_bodies_removed"]),
        "{body}"
    );
    assert_eq!(wait_count(&world, "network", 1).await, 1);
    let stored: String = world
        .clickhouse
        .query("SELECT request_body FROM turmeric.network WHERE project_id = ? AND uuid = ?")
        .bind(&world.ch_project)
        .bind(network_id)
        .fetch_one()
        .await
        .expect("stripped body");
    assert_eq!(stored, "null");
    let console_batch = Uuid::new_v4();
    let (status, body) = post(
        &world.ingest,
        &world.ch_project,
        batch(
            &console_batch.to_string(),
            at,
            vec![],
            vec![],
            vec![
                error_record(Uuid::new_v4(), at, "console"),
                error_record(Uuid::new_v4(), at, "exception"),
            ],
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["warnings"], json!(["console_dropped"]), "{body}");
    assert_eq!(wait_count(&world, "errors", 1).await, 1);
    let console: u64 = world
        .clickhouse
        .query("SELECT count() FROM turmeric.errors WHERE project_id = ? AND kind = 'console'")
        .bind(&world.ch_project)
        .fetch_one()
        .await
        .expect("console rows");
    assert_eq!(console, 0);
    let chunk = Uuid::new_v4();
    let (status, body) = post_replay(
        &world.ingest,
        &world.ch_project,
        replay_chunk("s", chunk, at),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"], "quota_exceeded", "{body}");
    assert_eq!(body["warnings"], json!(["replay_disabled"]), "{body}");
    assert_eq!(
        warning_rows(&world, &chunk.to_string(), "replay_disabled").await,
        1
    );
    assert_eq!(
        world.metrics.snapshot().counter(
            "turmeric.ingest.warnings",
            &[
                ("project", world.ch_project.as_str()),
                ("reason", "replay_disabled"),
            ],
        ),
        1
    );
    assert_eq!(count(&world, "replay_index").await, 0);
    assert_eq!(count(&world, "events").await, 1);
    world.close().await;
}

/// Two ~800-byte chunks with distinct past `first_ts` values on the receipt
/// UTC day share one day's budget. With `max_replay_bytes_per_day = 1000` the
/// second is 429. Both stamps stay inside the 25 h horizon, so skew correction
/// (`sent_at` = receipt) preserves them and cannot charge a different day.
#[tokio::test]
async fn http_replay_cap_rejects_second_chunk_sharing_utc_day() {
    let Some(objects) = storage() else {
        eprintln!("skipping: replay object storage is not configured");
        return;
    };
    let Some(world) = world_with(
        ProjectSettings {
            max_replay_bytes_per_day: Some(1000),
            ..ProjectSettings::default()
        },
        Some(objects),
    )
    .await
    else {
        return;
    };

    // Receipt is the server clock. Stamps sit after today's UTC midnight and
    // no later than receipt, so a run just after midnight still charges today.
    let now = Utc::now();
    let today_midnight = now.date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc();
    let earliest = (now - chrono::Duration::hours(1)).max(today_midnight);
    let first_ts_1 = earliest + (now - earliest) / 3;
    let first_ts_2 = earliest + (now - earliest) * 2 / 3;
    assert_ne!(first_ts_1, first_ts_2);
    assert!(first_ts_1 >= today_midnight && first_ts_2 <= now);

    // Chunks around 800 bytes each
    let chunk_body =
        |id: Uuid, first_ts: DateTime<Utc>, last_ts: DateTime<Utc>, sent_at: DateTime<Utc>| {
            let stamp_fn = |ts: DateTime<Utc>| ts.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            json!({
                "session_id": "s",
                "seq": 0,
                "chunk_id": id,
                "first_ts": stamp_fn(first_ts),
                "last_ts": stamp_fn(last_ts),
                "sent_at": stamp_fn(sent_at),
                "events": [{"type": 2, "data": {"source": 1, "payload": "x".repeat(700)}}]
            })
            .to_string()
        };

    let chunk1_id = Uuid::new_v4();
    let body1 = chunk_body(chunk1_id, first_ts_1, first_ts_1, now);
    assert!(
        body1.len() >= 800,
        "chunk is {len} bytes",
        len = body1.len()
    );

    let (status1, res1) = post_replay(&world.ingest, &world.ch_project, body1).await;
    assert_eq!(status1, StatusCode::OK, "{res1}");

    let chunk2_id = Uuid::new_v4();
    let body2 = chunk_body(chunk2_id, first_ts_2, first_ts_2, now);
    let (status2, res2) = post_replay(&world.ingest, &world.ch_project, body2).await;
    assert_eq!(status2, StatusCode::TOO_MANY_REQUESTS, "{res2}");
    assert_eq!(res2["error"], "quota_exceeded", "{res2}");
    world.close().await;
}
