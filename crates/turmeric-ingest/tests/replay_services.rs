//! Real NATS, MinIO and ClickHouse checks for replay chunk ingest.
//!
//! A duplicate post stores one chunk and one index row. A second session with
//! the same stylesheet stores no extra asset. Shredding leaves the first chunk
//! undecryptable and rejects a late retry. Tests skip without service
//! environment variables and panic when `TURMERIC_REQUIRE_SERVICES=1`.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, AckKind};
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use clickhouse::Client;
use futures_util::StreamExt as _;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use tower::ServiceExt;
use turmeric_ingest::batch_quota;
use turmeric_ingest::handler::{self, AppState, ReplayState};
use turmeric_ingest::pipeline::Limits;
use turmeric_ingest::quota::{Clock, Evaluator, Unlimited, UtcClock};
use turmeric_ingest::replay::ReplayLimits;
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_ingest::stream::{self, StreamSettings};
use turmeric_objects::replay;
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::replay::SessionKey;
use turmeric_protocol::replay_crypto::{DEK_LEN, Kek};
use turmeric_protocol::usage::DayRange;
use turmeric_protocol::{STREAM_NAME, SubjectKind, ingest_subject};
use turmeric_store::quota::DatabaseSource;
use turmeric_store::writer::{self, WriterSettings};
use uuid::Uuid;

static STREAM: Mutex<()> = Mutex::const_new(());
const ORIGIN: &str = "http://127.0.0.1:4173";
const SIGNING_KEY: &[u8] = &[7u8; 32];
const KEK_KEY: [u8; DEK_LEN] = [9u8; DEK_LEN];

fn required(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

fn token(project: &str, session: &str) -> String {
    let now = chrono::Utc::now().timestamp();
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: project.into(),
            origin: ORIGIN.into(),
            session_id: session.into(),
            user: None,
            iat: now - 10,
            exp: now + 3600,
        },
        SIGNING_KEY,
    )
}

fn chunk(session: &str, id: Uuid, stylesheet: &str) -> String {
    let sent = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    json!({
        "session_id": session, "seq": 0, "chunk_id": id, "first_ts": sent,
        "last_ts": sent, "sent_at": sent,
        "events": [{"type": 2, "data": {"_cssText": stylesheet}}]
    })
    .to_string()
}

fn storage_from_env(endpoint: String) -> Storage {
    Storage::new(&StorageConfig {
        endpoint,
        bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
        region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
            .unwrap_or_else(|_| "minio".into()),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
            .unwrap_or_else(|_| "minio-secret".into()),
    })
    .expect("object storage client")
}

async fn services() -> Option<(Storage, jetstream::Context, Client)> {
    let (Some(endpoint), Some(nats), Some(clickhouse), Some(database)) = (
        required("TURMERIC_S3_ENDPOINT"),
        required("TURMERIC_NATS_URL"),
        required("TURMERIC_CLICKHOUSE_URL"),
        required("TURMERIC_DATABASE_URL"),
    ) else {
        eprintln!("skipping: replay services are not configured");
        return None;
    };
    let storage = storage_from_env(endpoint);
    storage.verify_bucket().await.expect("bucket is reachable");
    let client = async_nats::connect(nats).await.expect("NATS connects");
    let js = jetstream::new(client);
    stream::ensure_stream(
        &js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .expect("stream exists");
    let clickhouse = turmeric_store::client(&clickhouse, "default", "");
    let control = turmeric_control::Control::connect(&database)
        .await
        .expect("connects control");
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .expect("schema migrates");
    Some((storage, js, clickhouse))
}

#[path = "../src/test_support.rs"]
mod test_support;

fn state(
    projects: Arc<turmeric_control::ProjectCache>,
    storage: Storage,
    js: jetstream::Context,
    max_payload: usize,
    metrics: turmeric_telemetry::Metrics,
) -> AppState {
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
    let retention = Arc::new(Retention::new(64 * 1024 * 1024, metrics.clone()));
    let quota = Arc::new(batch_quota::Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention.clone(),
    ));
    AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 512,
            max_decompressed_bytes: 4096,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects,
        jetstream: js,
        body_timeout: Duration::from_secs(10),
        max_raw_bytes: 512,
        max_payload,
        metrics,
        objects: Some(storage),
        replay: Some(ReplayState {
            limits: ReplayLimits {
                max_raw_bytes: 1024,
                max_decompressed_bytes: 4096,
                asset_min_bytes: 256,
                max_json_depth: turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH,
            },
            active: Kek {
                kid: "rk1".into(),
                key: KEK_KEY,
            },
            lookup: Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY)),
        }),
        quota,
        replay_quota: Arc::new(ReplayAdapter::new(evaluator, clock, retention)),
        legacy_probe: Arc::new(std::sync::Mutex::new(None)),
        batch_gate: Default::default(),
    }
}

async fn router(
    storage: Storage,
    js: jetstream::Context,
    metrics: turmeric_telemetry::Metrics,
) -> (axum::Router, axum::Router, String) {
    let (projects, project) = test_support::projects(ORIGIN, SIGNING_KEY)
        .await
        .expect("database configured");
    let state = state(projects, storage, js, 1024 * 1024, metrics);
    let app = handler::router(state.clone());
    // The same adapter and evaluator, but an index this wire cannot carry:
    // the store succeeds and only the publication fails.
    let unpublishable = handler::router(AppState {
        max_payload: 1,
        ..state
    });
    (app, unpublishable, project)
}

async fn post(app: &axum::Router, token: &str, body: String) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/_turmeric/r?t={token}"))
                .header(header::ORIGIN, ORIGIN)
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("response")
}

#[derive(clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

async fn index_rows(client: &Client, project: &str) -> u64 {
    client
        .query("SELECT count() AS rows FROM turmeric.replay_index WHERE project_id = ?")
        .bind(project)
        .fetch_one::<Count>()
        .await
        .expect("counts index rows")
        .rows
}

async fn consume_index(js: &jetstream::Context, clickhouse: &Client, project: &str) {
    let stream = js.get_stream(STREAM_NAME).await.expect("stream");
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("usage-{project}")),
            filter_subject: ingest_subject(project, SubjectKind::ReplayIndex),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("consumer");
    let mut messages = consumer.messages().await.expect("messages");
    let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
        .await
        .expect("index arrives")
        .expect("stream open")
        .expect("message");
    let disposition = writer::store(
        clickhouse,
        &WriterSettings {
            consumer_name: "replay-it".into(),
            project: None,
            projects: std::sync::Arc::new(turmeric_control::RetentionCache::new(
                turmeric_control::Control::connect(
                    &required("TURMERIC_DATABASE_URL").expect("database configured"),
                )
                .await
                .expect("control connects"),
            )),
            metrics: turmeric_telemetry::Metrics::in_memory(),
            object_storage: None,
            symbolicator: std::sync::Arc::new(tokio::sync::Mutex::new(
                turmeric_symbolicate::Symbolicator::new(
                    turmeric_symbolicate::DEFAULT_CACHE_BYTES,
                    turmeric_telemetry::Metrics::in_memory(),
                ),
            )),
        },
        created,
        &message,
    )
    .await
    .expect("stores index");
    assert_eq!(disposition, writer::Disposition::Ack);
    message.ack_with(AckKind::Ack).await.expect("acks index");
}

fn lookup() -> turmeric_protocol::replay::KekLookup {
    Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY))
}

/// A retry after a lost response can land on another replica that never saw the
/// chunk. The SDK restamps `sent_at`, so each attempt corrects the clocks
/// differently; the durable fingerprint must still match the stored object.
#[tokio::test]
async fn a_retry_on_a_fresh_replica_matches_its_stored_object() {
    let _stream = STREAM.lock().await;
    let Some((storage, js, _clickhouse)) = services().await else {
        return;
    };
    let (projects, project) = test_support::projects(ORIGIN, SIGNING_KEY)
        .await
        .expect("database configured");
    let session = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let now = chrono::Utc::now();
    let first_ts = now - Duration::from_secs(30);
    let last_ts = first_ts + Duration::from_secs(2);
    let first = first_ts.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    let last = last_ts.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    let id = Uuid::new_v4();
    let body_at = |sent: chrono::DateTime<chrono::Utc>| {
        json!({
            "session_id": session, "seq": 0, "chunk_id": id, "first_ts": first,
            "last_ts": last, "sent_at": sent.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
            "events": [{"type": 2, "data": {"_cssText": "a".repeat(300)}}]
        })
        .to_string()
    };
    let metrics = turmeric_telemetry::Metrics::in_memory();
    // The first attempt stores the chunk, then cannot publish its index
    // because the message exceeds the configured wire cap.
    let first_attempt = state(
        projects.clone(),
        storage.clone(),
        js.clone(),
        1,
        metrics.clone(),
    );
    assert_eq!(
        post(
            &handler::router(first_attempt),
            &token(&project, &session),
            body_at(first_ts + Duration::from_secs(1))
        )
        .await
        .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    // A different replica recomputes the correction from its own delivery clock.
    let retry = state(projects, storage, js, 1024 * 1024, metrics);
    assert_eq!(
        post(
            &handler::router(retry),
            &token(&project, &session),
            body_at(chrono::Utc::now())
        )
        .await
        .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn duplicate_retry_shared_asset_and_shred_are_durable() {
    let _stream = STREAM.lock().await;
    let Some((storage, js, clickhouse)) = services().await else {
        return;
    };
    let first = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let second = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let stylesheet = "a".repeat(300);
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let (app, unpublishable, project) = router(storage.clone(), js.clone(), metrics.clone()).await;
    let id = Uuid::new_v4();
    let body = chunk(&first, id, &stylesheet);
    // Persist objects without publishing an index. The connected retry must
    // recover asset ownership; there is no earlier message for NATS to dedupe.
    assert_eq!(
        post(&unpublishable, &token(&project, &first), body.clone())
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let key = replay::chunk_key(&project, &first, 0, &id.to_string()).expect("key");
    let assets = storage.list(&format!("assets/{project}/")).await.unwrap();
    assert_eq!(assets.len(), 1);
    let asset = storage.head(&assets[0].key).await.unwrap();
    assert_eq!(asset.accounting_owner.as_deref(), Some(key.as_str()));
    let durable_bytes = storage.head(&key).await.unwrap().size + asset.size;
    assert_eq!(asset.size, stylesheet.len() as u64);
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.replay.bytes_stored", &[]),
        durable_bytes
    );
    assert_eq!(
        post(&app, &token(&project, &first), body.clone())
            .await
            .status(),
        StatusCode::OK
    );
    let stored_before = metrics
        .snapshot()
        .counter("turmeric.replay.bytes_stored", &[]);
    let raw_before = metrics.snapshot().counter("turmeric.replay.bytes_raw", &[]);
    let deduped_before = metrics
        .snapshot()
        .counter("turmeric.replay.bytes_deduped", &[]);
    assert!(stored_before > 0 && raw_before > 0);
    assert_eq!(
        post(&app, &token(&project, &first), body).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.replay.bytes_stored", &[]),
        stored_before,
        "a retry must not inflate stored bytes"
    );
    assert_eq!(
        metrics.snapshot().counter("turmeric.replay.bytes_raw", &[]),
        raw_before
    );
    let name = replay::chunk_name(0, &id.to_string());
    let key = replay::chunk_key(&project, &first, 0, &id.to_string()).expect("key");
    let session_objects = storage
        .list(&format!("replay/{project}/{first}/"))
        .await
        .expect("session objects");
    assert_eq!(
        session_objects
            .iter()
            .filter(|entry| entry.key == key)
            .count(),
        1
    );
    consume_index(&js, &clickhouse, &project).await;
    assert_eq!(index_rows(&clickhouse, &project).await, 1);
    let recovered = turmeric_store::usage::read(
        &clickhouse,
        &project,
        DayRange::today(chrono::Utc::now()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.replay_bytes_stored, durable_bytes);
    assert_eq!(recovered.sessions, 1);
    let assets = storage
        .list(&format!("assets/{project}/"))
        .await
        .expect("assets");
    assert_eq!(assets.len(), 1);
    assert_eq!(
        storage.get(&assets[0].key).await.expect("asset bytes"),
        Bytes::from(stylesheet.clone())
    );
    assert_eq!(
        post(
            &app,
            &token(&project, &second),
            chunk(&second, Uuid::new_v4(), &stylesheet)
        )
        .await
        .status(),
        StatusCode::OK
    );
    let second_stored = metrics
        .snapshot()
        .counter("turmeric.replay.bytes_stored", &[]);
    let second_deduped = metrics
        .snapshot()
        .counter("turmeric.replay.bytes_deduped", &[]);
    let second_raw = metrics.snapshot().counter("turmeric.replay.bytes_raw", &[]);
    assert!(second_stored > stored_before);
    assert!(second_stored - stored_before < stylesheet.len() as u64);
    assert_eq!(second_deduped - deduped_before, stylesheet.len() as u64);
    assert!(second_raw > raw_before);
    consume_index(&js, &clickhouse, &project).await;
    for table in ["replay_index", "sessions", "usage_daily"] {
        clickhouse
            .query(&format!("OPTIMIZE TABLE turmeric.{table} FINAL"))
            .execute()
            .await
            .unwrap();
    }
    let usage = turmeric_store::usage::read(
        &clickhouse,
        &project,
        DayRange::trailing(chrono::Utc::now(), 365).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(usage.replay_bytes_stored, second_stored);
    assert_eq!(usage.sessions, 2);
    assert_eq!(
        storage
            .list(&format!("assets/{project}/"))
            .await
            .expect("assets")
            .len(),
        1
    );
    let opened = replay::load_chunk(&storage, &project, &first, &name, &lookup())
        .await
        .expect("load")
        .expect("chunk");
    let plaintext: serde_json::Value = serde_json::from_slice(&opened).expect("plaintext");
    assert_eq!(
        plaintext[0]["data"]["_cssRef"].as_str(),
        Some(assets[0].key.as_str()),
        "the chunk stores a reference, not the stylesheet"
    );
    replay::shred_session(&storage, &project, &first)
        .await
        .expect("shred");
    assert!(
        replay::load_chunk(&storage, &project, &first, &name, &lookup())
            .await
            .is_err()
    );
    assert_eq!(
        post(
            &app,
            &token(&project, &first),
            chunk(&first, Uuid::new_v4(), &stylesheet)
        )
        .await
        .status(),
        StatusCode::GONE
    );
    assert!(matches!(
        replay::open_session(
            &storage,
            &project,
            &first,
            &Kek {
                kid: "rk1".into(),
                key: KEK_KEY
            },
            &lookup()
        )
        .await
        .expect("open"),
        SessionKey::Shredded
    ));
    assert_eq!(
        post(&app, &token(&project, &second), "x".repeat(1100))
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    let snapshot = metrics.snapshot();
    let stored = snapshot.counter("turmeric.replay.bytes_stored", &[]);
    let deduped = snapshot.counter("turmeric.replay.bytes_deduped", &[]);
    assert!(stored > stored_before);
    assert!(deduped >= stylesheet.len() as u64);
    js.get_stream(STREAM_NAME)
        .await
        .unwrap()
        .delete_consumer(&format!("usage-{project}"))
        .await
        .unwrap();
}

struct ReplayClock(std::sync::atomic::AtomicI64);
impl turmeric_ingest::quota::Clock for ReplayClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(self.0.load(std::sync::atomic::Ordering::SeqCst), 0)
            .unwrap()
    }
}

#[tokio::test]
async fn quota_adapter_storage_ownership_and_index_failure() {
    use turmeric_control::{Actor, Control, NewProject, ProjectSettings};
    use turmeric_ingest::{quota::*, replay_quota::Adapter};
    let _stream = STREAM.lock().await;
    let Some((storage, js, clickhouse)) = services().await else {
        return;
    };
    let control = Control::connect(&required("TURMERIC_DATABASE_URL").unwrap())
        .await
        .unwrap();
    control.migrate().await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(
            &format!("replay-{suffix}"),
            "Replay quota",
            &Actor::Platform,
        )
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "quota".into(),
                name: "Quota".into(),
                ch_project_id: format!("quota-{suffix}"),
                origins: vec![ORIGIN.into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let clock = Arc::new(ReplayClock(std::sync::atomic::AtomicI64::new(
        chrono::Utc::now().timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let retention = || {
        Arc::new(turmeric_ingest::retention::Retention::new(
            64 * 1024 * 1024,
            turmeric_telemetry::Metrics::in_memory(),
        ))
    };
    let adapter = Adapter::new(evaluator.clone(), clock.clone(), retention());
    let identity = turmeric_ingest::pipeline::ProjectIdentity {
        project_id: ch.clone(),
        allowed_origins: vec![ORIGIN.into()],
    };
    let limits = Limits {
        max_raw_bytes: 4096,
        max_decompressed_bytes: 4096,
        max_events_per_batch: 500,
        max_json_depth: 32,
    };
    let replay_limits = ReplayLimits {
        max_raw_bytes: 4096,
        max_decompressed_bytes: 4096,
        asset_min_bytes: 256,
        max_json_depth: turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH,
    };
    let keys = |kid: &str| (kid == "k1").then(|| SIGNING_KEY.to_vec());
    let accept = |session: &str, id, css: &str| {
        let body = chunk(session, id, css);
        turmeric_ingest::replay::accept(
            &limits,
            &identity,
            &replay_limits,
            &keys,
            turmeric_ingest::replay::ChunkRequest {
                token: &token(&ch, session),
                origin: ORIGIN,
                body: body.as_bytes(),
                gzipped: false,
                received_at: chrono::Utc::now(),
            },
        )
        .unwrap()
    };
    let css = "q".repeat(300);
    let first = accept("quota-first", Uuid::new_v4(), &css);
    let second = accept("quota-second", Uuid::new_v4(), &css);
    // Both reserve before either conditional asset write: only the winner owns it.
    let (a, b) = tokio::join!(
        adapter.prepare(project, first.clone(), &storage),
        adapter.prepare(project, second.clone(), &storage)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.decision(), Decision::Accepted);
    let upper = first.plaintext.len() as u64 + second.plaintext.len() as u64 + 56 + 600;
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        upper
    );
    control
        .patch_project(
            project,
            turmeric_control::ProjectPatch {
                settings: Some(ProjectSettings {
                    max_replay_bytes_per_day: Some(0),
                    ..ProjectSettings::default()
                }),
                ..turmeric_control::ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
    clock
        .0
        .fetch_add(86400, std::sync::atomic::Ordering::SeqCst);
    evaluator.refresh(project, &ch).await.unwrap();
    let mut moved = first.clone();
    moved.received_at += chrono::Duration::days(1);
    let retained = adapter.prepare(project, moved, &storage).await.unwrap();
    assert_eq!(retained.decision(), Decision::Accepted);
    assert_eq!(retained.chunk().first_ts, first.first_ts);
    let rejected_input = accept("quota-rejected", Uuid::new_v4(), "");
    let rejected = adapter
        .prepare(project, rejected_input.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(rejected.decision(), Decision::Rejected);
    control
        .patch_project(
            project,
            turmeric_control::ProjectPatch {
                settings: Some(ProjectSettings::default()),
                ..turmeric_control::ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
    clock
        .0
        .fetch_sub(86400, std::sync::atomic::Ordering::SeqCst);
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(
        adapter
            .prepare(project, rejected_input, &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    let active = Kek {
        kid: "rk1".into(),
        key: KEK_KEY,
    };
    let kek_lookup = lookup();
    let sink = turmeric_ingest::replay_quota::ReplaySink {
        objects: &storage,
        active: &active,
        lookup: &kek_lookup,
        js: &js,
        max_payload: 65536,
    };
    // A real storage success followed by a rejected oversized index must retain usage.
    assert!(
        adapter
            .store_and_publish(
                project,
                &a,
                &turmeric_ingest::replay_quota::ReplaySink {
                    max_payload: 1,
                    ..sink
                },
            )
            .await
            .is_err()
    );
    assert!(adapter.cancel(project, &a).await.is_err());
    adapter.store_and_publish(project, &b, &sink).await.unwrap();
    consume_index(&js, &clickhouse, &ch).await;
    adapter.store_and_publish(project, &a, &sink).await.unwrap();
    let exact = upper - 300;
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact
    );
    consume_index(&js, &clickhouse, &ch).await;
    let fresh_retry = Adapter::new(evaluator.clone(), clock.clone(), retention());
    let recovered = fresh_retry
        .prepare(project, second.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(recovered.decision(), Decision::Accepted);
    assert_eq!(recovered.chunk().first_ts, second.first_ts);
    fresh_retry
        .store_and_publish(project, &recovered, &sink)
        .await
        .unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact
    );
    let retry = adapter
        .prepare(project, first.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(retry.chunk().first_ts, first.first_ts);
    let mut conflict = first.clone();
    conflict.plaintext.push(b' ');
    assert!(
        adapter
            .prepare(project, conflict.clone(), &storage)
            .await
            .is_err()
    );
    // A fresh process must also refuse a durable key with another logical payload.
    let fresh = Adapter::new(evaluator.clone(), clock.clone(), retention());
    conflict.chunk_id = first.chunk_id;
    assert!(fresh.prepare(project, conflict, &storage).await.is_err());
    let cancel = adapter
        .prepare(
            project,
            accept("quota-cancel", Uuid::new_v4(), ""),
            &storage,
        )
        .await
        .unwrap();
    adapter.cancel(project, &cancel).await.unwrap();
    assert!(
        adapter
            .store_and_publish(project, &cancel, &sink)
            .await
            .is_err()
    );
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact
    );
    let partial = accept("quota-partial", Uuid::new_v4(), &"p".repeat(301));
    let prepared = adapter
        .prepare(project, partial.clone(), &storage)
        .await
        .unwrap();
    let key = replay::chunk_key(
        &ch,
        &partial.session_id,
        partial.seq,
        &partial.chunk_id.to_string(),
    )
    .unwrap();
    let asset = partial.dedupe.assets.values().next().unwrap();
    // The real object store contains the first asset of an interrupted upload.
    storage
        .put_if_absent_owned(
            &asset.key,
            Bytes::from(asset.bytes.clone()),
            None,
            Some(&key),
        )
        .await
        .unwrap();
    let recovering = Adapter::new(evaluator.clone(), clock.clone(), retention());
    let recovered = recovering
        .prepare(project, partial.clone(), &storage)
        .await
        .unwrap();
    assert!(recovering.cancel(project, &recovered).await.is_err());
    let offline = storage_from_env("http://127.0.0.1:1".into());
    assert!(
        adapter
            .store_and_publish(
                project,
                &prepared,
                &turmeric_ingest::replay_quota::ReplaySink {
                    objects: &offline,
                    ..sink
                },
            )
            .await
            .is_err()
    );
    assert!(adapter.cancel(project, &prepared).await.is_err());
    js.delete_stream(STREAM_NAME).await.unwrap();
    assert!(
        adapter
            .store_and_publish(project, &prepared, &sink)
            .await
            .is_err()
    );
    assert!(adapter.cancel(project, &prepared).await.is_err());
    let durable = storage.head(&key).await.unwrap();
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact + durable.size + 301
    );
    stream::ensure_stream(
        &js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86400),
            max_age: Duration::from_secs(259200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .unwrap();
    adapter
        .store_and_publish(project, &prepared, &sink)
        .await
        .unwrap();
    let meta = storage.head(&key).await.unwrap();
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact + meta.size + 301
    );
    // Recover after a chunk PUT whose success was not observed by its caller.
    adapter
        .store_and_publish(project, &prepared, &sink)
        .await
        .unwrap();
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        exact + meta.size + 301
    );
    let settled = exact + meta.size + 301;
    // A shared asset can be won by another chunk while the loser's reservation
    // still holds its pre-storage upper bound. A fresh adapter must recover the
    // loser at the proven smaller charge instead of failing admission.
    let shared = "s".repeat(280);
    let winner_input = accept("quota-winner", Uuid::new_v4(), &shared);
    let loser_input = accept("quota-loser", Uuid::new_v4(), &shared);
    let (winner, loser) = tokio::join!(
        adapter.prepare(project, winner_input.clone(), &storage),
        adapter.prepare(project, loser_input.clone(), &storage)
    );
    let (winner, loser) = (winner.unwrap(), loser.unwrap());
    assert_eq!(loser.decision(), Decision::Accepted);
    adapter
        .store_and_publish(project, &winner, &sink)
        .await
        .unwrap();
    let loser_offline = storage_from_env("http://127.0.0.1:1".into());
    assert!(
        adapter
            .store_and_publish(
                project,
                &loser,
                &turmeric_ingest::replay_quota::ReplaySink {
                    objects: &loser_offline,
                    ..sink
                },
            )
            .await
            .is_err()
    );
    let winner_bytes = winner_input.plaintext.len() as u64 + 28 + 280;
    let loser_bytes = loser_input.plaintext.len() as u64 + 28;
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        settled + winner_bytes + loser_bytes + 280
    );
    let recovered = Adapter::new(evaluator.clone(), clock.clone(), retention());
    let loser = recovered
        .prepare(project, loser_input.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(loser.decision(), Decision::Accepted);
    recovered
        .store_and_publish(project, &loser, &sink)
        .await
        .unwrap();
    let total = settled + winner_bytes + loser_bytes;
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        total
    );
    assert_eq!(
        Adapter::new(evaluator.clone(), clock.clone(), retention())
            .prepare(project, loser_input, &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Accepted
    );
    assert_eq!(
        evaluator
            .projected(project, &ch)
            .await
            .unwrap()
            .1
            .replay_bytes_stored,
        total
    );
}

/// Two matching retries publish concurrently while the retained entry is
/// evicted between their admissions: publication stays serialized per chunk,
/// exactly one durable write happens, and both settle the same accounted
/// bytes.
#[tokio::test]
async fn concurrent_publication_after_eviction_is_serialized() {
    use turmeric_ingest::{
        quota::{Clock, Evaluator},
        replay_quota::Adapter,
        retention::Retention,
    };
    let _stream = STREAM.lock().await;
    let Some((storage, js, _clickhouse)) = services().await else {
        return;
    };
    let ch = format!("replay-serial-{}", Uuid::new_v4().simple());
    let session = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let clock = Arc::new(ReplayClock(std::sync::atomic::AtomicI64::new(
        chrono::Utc::now().timestamp(),
    )));
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
    let adapter = Arc::new(Adapter::new(
        Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone())),
        clock.clone(),
        retention.clone(),
    ));
    let project = Uuid::new_v4();
    let identity = turmeric_ingest::pipeline::ProjectIdentity {
        project_id: ch.clone(),
        allowed_origins: vec![ORIGIN.into()],
    };
    let limits = Limits {
        max_raw_bytes: 4096,
        max_decompressed_bytes: 4096,
        max_events_per_batch: 500,
        max_json_depth: 32,
    };
    let replay_limits = ReplayLimits {
        max_raw_bytes: 4096,
        max_decompressed_bytes: 4096,
        asset_min_bytes: 256,
        max_json_depth: turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH,
    };
    let id = Uuid::new_v4();
    let css = "z".repeat(300);
    // The SDK restamps `sent_at` on a retry, so each attempt corrects its own
    // clocks; the logical pair and payload stay identical.
    let stamp = |offset: i64| {
        (chrono::Utc::now() + chrono::Duration::seconds(offset))
            .format("%Y-%m-%dT%H:%M:%S%.3fZ")
            .to_string()
    };
    let logical = stamp(0);
    let accepted = |sent: String| {
        turmeric_ingest::replay::accept(
            &limits,
            &identity,
            &replay_limits,
            &|kid: &str| (kid == "k1").then(|| SIGNING_KEY.to_vec()),
            turmeric_ingest::replay::ChunkRequest {
                token: &token(&ch, &session),
                origin: ORIGIN,
                body: json!({
                    "session_id": session, "seq": 0, "chunk_id": id,
                    "first_ts": logical, "last_ts": logical, "sent_at": sent,
                    "events": [{"type": 2, "data": {"_cssText": css}}]
                })
                .to_string()
                .as_bytes(),
                gzipped: false,
                received_at: chrono::Utc::now(),
            },
        )
        .expect("chunk accepted")
    };
    let first = adapter
        .prepare(project, accepted(stamp(0)), &storage)
        .await
        .unwrap();
    // The retained admission is evicted between the two admissions; the
    // publication lock is not, because the first Prepared still holds it.
    retention.shrink(0, clock.now());
    let retry = adapter
        .prepare(project, accepted(stamp(1)), &storage)
        .await
        .unwrap();
    let active = Kek {
        kid: "rk1".into(),
        key: KEK_KEY,
    };
    let publish = |prepared: turmeric_ingest::replay_quota::Prepared| {
        let adapter = adapter.clone();
        let storage = storage.clone();
        let js = js.clone();
        let active = active.clone();
        async move {
            let kek_lookup = lookup();
            adapter
                .store_and_publish(
                    project,
                    &prepared,
                    &turmeric_ingest::replay_quota::ReplaySink {
                        objects: &storage,
                        active: &active,
                        lookup: &kek_lookup,
                        js: &js,
                        max_payload: 65536,
                    },
                )
                .await
        }
    };
    let (a, b) = tokio::join!(publish(first), publish(retry));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.accounted, b.accounted);
    assert_eq!(a.written.max(b.written), a.written + b.written);
    assert!(a.written + b.written > 0, "one request wrote the chunk");
    let key = replay::chunk_key(&ch, &session, 0, &id.to_string()).unwrap();
    let meta = storage.head(&key).await.unwrap();
    assert_eq!(a.accounted, meta.size + css.len() as u64);
    assert_eq!(
        storage.list(&format!("assets/{ch}/")).await.unwrap().len(),
        1,
        "one asset written once"
    );
}

/// `DELETE …/replay` runs in the API. Two ingest adapters, each with its own
/// retention budget, subscribe to the shred notice and drop only that
/// session. A chunk admitted on one replica while the notice is published is
/// dropped too, and the other session's entry stays.
#[tokio::test]
async fn shred_evicts_retained_replay_on_every_ingest_replica() {
    let _stream = STREAM.lock().await;
    let Some((storage, js, _clickhouse)) = services().await else {
        return;
    };
    let nats_url = std::env::var("TURMERIC_NATS_URL").expect("nats");
    let database = std::env::var("TURMERIC_DATABASE_URL").expect("database");
    let control = turmeric_control::Control::connect(&database)
        .await
        .expect("control");
    control.migrate().await.expect("migrate");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(
            &format!("shred-{suffix}"),
            "shred",
            &turmeric_control::Actor::Platform,
        )
        .await
        .unwrap();
    let ch = format!("shred-{suffix}");
    let created = control
        .create_project(
            turmeric_control::NewProject {
                org_id: org.id,
                slug: "shred".into(),
                name: "shred".into(),
                ch_project_id: ch.clone(),
                origins: vec![ORIGIN.into()],
                settings: turmeric_control::ProjectSettings::default(),
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .unwrap();
    let api_token = control
        .create_api_token(
            turmeric_control::NewApiToken {
                org: org.id,
                actor: turmeric_control::Actor::Platform,
                scopes: vec![turmeric_control::Scope::ReplayShred],
                project: Some(created.project.id),
                min_role: turmeric_control::Role::Member,
                expires_at: None,
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let session = format!("sess-{suffix}");
    let other = format!("other-{suffix}");
    let clock: Arc<dyn turmeric_ingest::quota::Clock> = Arc::new(turmeric_ingest::quota::UtcClock);
    let evaluator = Arc::new(turmeric_ingest::quota::Evaluator::new(
        Arc::new(Unlimited),
        clock.clone(),
    ));
    let evaluator_probe = evaluator.clone();
    let metrics_a = turmeric_telemetry::Metrics::in_memory();
    let metrics_b = turmeric_telemetry::Metrics::in_memory();
    let retention_a = Arc::new(turmeric_ingest::retention::Retention::new(
        1 << 20,
        metrics_a.clone(),
    ));
    let retention_b = Arc::new(turmeric_ingest::retention::Retention::new(
        1 << 20,
        metrics_b.clone(),
    ));
    let adapter_a = Arc::new(turmeric_ingest::replay_quota::Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention_a.clone(),
    ));
    let adapter_b = Arc::new(turmeric_ingest::replay_quota::Adapter::new(
        evaluator,
        clock.clone(),
        retention_b.clone(),
    ));
    let (stop_tx, stop_a) = tokio::sync::watch::channel(false);
    let stop_b = stop_tx.subscribe();
    let client_a = async_nats::connect(&nats_url).await.unwrap();
    let client_b = async_nats::connect(&nats_url).await.unwrap();
    let listen_a = tokio::spawn(turmeric_ingest::replay_shred::listen(
        client_a,
        adapter_a.clone(),
        stop_a,
    ));
    let listen_b = tokio::spawn(turmeric_ingest::replay_shred::listen(
        client_b,
        adapter_b.clone(),
        stop_b,
    ));
    // Subscriptions are racy against the first publish; a short pause is the
    // same window production has between process start and the first shred.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let limits = Limits {
        max_raw_bytes: 64 * 1024,
        max_decompressed_bytes: 256 * 1024,
        max_events_per_batch: 500,
        max_json_depth: 32,
    };
    let identity = turmeric_ingest::pipeline::ProjectIdentity {
        project_id: ch.clone(),
        allowed_origins: vec![ORIGIN.into()],
    };
    let replay_limits = ReplayLimits {
        max_raw_bytes: 64 * 1024,
        max_decompressed_bytes: 256 * 1024,
        asset_min_bytes: 1024,
        max_json_depth: turmeric_ingest::replay::DEFAULT_MAX_JSON_DEPTH,
    };
    let css = "x".repeat(1200);
    // The fingerprint covers the logical chunk and its client timestamps. One
    // stamp for the whole test keeps a retry on the second replica the same
    // payload; a per-call `now()` would make it a conflict.
    let sent = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    let accept = |session: &str, id: Uuid| {
        turmeric_ingest::replay::accept(
            &limits,
            &identity,
            &replay_limits,
            &|kid: &str| (kid == "k1").then(|| SIGNING_KEY.to_vec()),
            turmeric_ingest::replay::ChunkRequest {
                token: &token(&ch, session),
                origin: ORIGIN,
                body: json!({
                    "session_id": session, "seq": 0, "chunk_id": id,
                    "first_ts": sent, "last_ts": sent, "sent_at": sent,
                    "events": [{"type": 2, "data": {"_cssText": css}}]
                })
                .to_string()
                .as_bytes(),
                gzipped: false,
                received_at: chrono::Utc::now(),
            },
        )
        .expect("chunk accepted")
    };
    let chunk_a = Uuid::new_v4();
    let chunk_b = Uuid::new_v4();
    let chunk_other = Uuid::new_v4();
    adapter_a
        .prepare(project, accept(&session, chunk_a), &storage)
        .await
        .unwrap();
    adapter_b
        .prepare(project, accept(&session, chunk_b), &storage)
        .await
        .unwrap();
    adapter_a
        .prepare(project, accept(&other, chunk_other), &storage)
        .await
        .unwrap();
    adapter_b
        .prepare(project, accept(&other, chunk_other), &storage)
        .await
        .unwrap();
    let before_a = retention_a.retained_bytes();
    let before_b = retention_b.retained_bytes();
    assert!(before_a > 0 && before_b > 0);

    let kek = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY));
    let api_nats = async_nats::connect(&nats_url).await.unwrap();
    let api = turmeric_api::router(turmeric_api::AppState {
        control,
        sdk: None,
        clickhouse: turmeric_store::client("http://127.0.0.1:1", "default", ""),
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(storage.clone()),
        kek_lookup: Some(kek),
        nats: Some(api_nats),
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    });
    let racing = Uuid::new_v4();
    let racing_chunk = accept(&session, racing);
    let adapter_race = adapter_a.clone();
    let storage_race = storage.clone();
    let upload = tokio::spawn(async move {
        adapter_race
            .prepare(project, racing_chunk, &storage_race)
            .await
            .unwrap();
    });
    // Run the shred while the upload is registered, so the notice flags an
    // in-flight admission; if the admission finishes first, its entry is
    // already there for the notice's eviction. Both orders must drop it.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while adapter_a.debug_inflight() == 0 && !upload.is_finished() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the racing upload never started"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let response = api
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/v1/projects/{ch}/sessions/{session}/replay"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", api_token.plaintext),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    upload.await.unwrap();

    let key = |id: Uuid| turmeric_ingest::retention::Key::replay(project, &ch, id);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let gone = retention_a.replay(&key(chunk_a), clock.now()).is_none()
            && retention_a.replay(&key(racing), clock.now()).is_none()
            && retention_b.replay(&key(chunk_b), clock.now()).is_none();
        if gone || tokio::time::Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(retention_a.replay(&key(chunk_a), clock.now()).is_none());
    assert!(retention_a.replay(&key(racing), clock.now()).is_none());
    assert!(retention_b.replay(&key(chunk_b), clock.now()).is_none());
    assert!(retention_a.replay(&key(chunk_other), clock.now()).is_some());
    assert!(retention_b.replay(&key(chunk_other), clock.now()).is_some());
    assert!(retention_a.retained_bytes() < before_a);
    assert!(retention_b.retained_bytes() < before_b);
    assert_eq!(
        metrics_a
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[]),
        retention_a.retained_bytes() as u64
    );
    assert_eq!(
        metrics_b
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[]),
        retention_b.retained_bytes() as u64
    );
    let dump = format!(
        "{:?} {:?}",
        retention_a.debug_entries(),
        retention_b.debug_entries()
    );
    assert!(!dump.contains(&css), "plaintext survived a shred");

    // A chunk admitted after the notice was not in flight when it landed, so
    // no flag covers it. Its entry is inserted before the storage check that
    // finds the shred, and that check must drop it.
    let late = Uuid::new_v4();
    let late_prepared = adapter_a
        .prepare(project, accept(&session, late), &storage)
        .await
        .unwrap();
    let reserved_before = evaluator_probe
        .projected(project, &ch)
        .await
        .unwrap()
        .1
        .replay_bytes_stored;
    assert!(retention_a.replay(&key(late), clock.now()).is_some());
    let active = Kek {
        kid: "rk1".into(),
        key: KEK_KEY,
    };
    let kek_lookup = lookup();
    let sink = turmeric_ingest::replay_quota::ReplaySink {
        objects: &storage,
        active: &active,
        lookup: &kek_lookup,
        js: &js,
        max_payload: 65536,
    };
    let Err(error) = adapter_a
        .store_and_publish(project, &late_prepared, &sink)
        .await
    else {
        panic!("a shredded session was stored");
    };
    assert_eq!(error.to_string(), "session shredded");
    let reserved_after = evaluator_probe
        .projected(project, &ch)
        .await
        .unwrap()
        .1
        .replay_bytes_stored;
    assert!(
        reserved_after < reserved_before,
        "a shredded-unattempted chunk kept its replay reservation: {reserved_before} -> {reserved_after}"
    );
    assert!(retention_a.replay(&key(late), clock.now()).is_none());
    // The release is terminal for the quota, but a retry of the same chunk
    // must still see the tombstone and answer 410, not a retryable 503.
    let Err(retry) = adapter_a
        .store_and_publish(project, &late_prepared, &sink)
        .await
    else {
        panic!("a shredded retry was stored");
    };
    assert_eq!(retry.to_string(), "session shredded");
    assert!(retention_a.replay(&key(chunk_other), clock.now()).is_some());
    assert_eq!(
        metrics_a
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[]),
        retention_a.retained_bytes() as u64
    );

    let _ = stop_tx.send(true);
    let _ = listen_a.await;
    let _ = listen_b.await;
}
