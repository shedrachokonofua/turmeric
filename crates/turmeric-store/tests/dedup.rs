//! Exactly-once storage against real ClickHouse and JetStream. Each test uses
//! its own project id so runs stay isolated on the shared stream and tables.
//!
//! Without `TURMERIC_CLICKHOUSE_URL` (and `TURMERIC_NATS_URL` for the stream
//! tests) these print a skip notice and return. With `TURMERIC_REQUIRE_SERVICES=1`
//! they panic instead, so CI cannot pass by skipping.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream;
use chrono::{DateTime, Utc};
use clickhouse::Client;
use futures_util::StreamExt as _;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use turmeric_control::{Actor, Control, NewProject, ProjectSettings, RetentionCache};
use turmeric_ingest::batch_quota::Adapter;
use turmeric_ingest::quota::{Clock, Evaluator, Unlimited, UtcClock};
use turmeric_ingest::replay_quota::Adapter as ReplayAdapter;
use turmeric_ingest::retention::Retention;
use turmeric_ingest::stream::{self, StreamSettings};
use turmeric_protocol::{
    STREAM_NAME, SubjectKind, ingest_subject,
    ingested::{
        IngestedBatch, IngestedEvent, IngestedNetwork, IngestedNetworkRecord, IngestedTiming,
    },
};
use turmeric_store::writer::{self, WriterSettings};
use uuid::Uuid;

#[path = "support.rs"]
mod support;

async fn project_retention(project: &str) -> std::sync::Arc<RetentionCache> {
    project_retention_days(project, RETENTION_DAYS).await
}

async fn project_retention_days(
    project: &str,
    retention_days: u32,
) -> std::sync::Arc<RetentionCache> {
    let url = std::env::var("TURMERIC_DATABASE_URL").expect("database configured");
    let control = Control::connect(&url).await.expect("connects control");
    control.migrate().await.expect("migrates control");
    let org = control
        .create_org(
            &format!("org-{}", Uuid::new_v4().simple()),
            "test",
            &Actor::Platform,
        )
        .await
        .expect("creates org");
    control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: project.into(),
                name: "test".into(),
                ch_project_id: project.into(),
                origins: vec!["https://app.test".into()],
                settings: ProjectSettings {
                    retention_days,
                    ..Default::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .expect("creates project");
    std::sync::Arc::new(RetentionCache::new(control))
}

#[derive(clickhouse::Row, Deserialize)]
struct Expiry {
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

#[tokio::test]
async fn worker_uses_project_retention_and_dead_letters_unknown_projects() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            return;
        }
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let control = Control::connect(&url).await.expect("connects");
    control.migrate().await.expect("migrates control");
    let org = control
        .create_org(
            &format!("org-{}", Uuid::new_v4().simple()),
            "test",
            &Actor::Platform,
        )
        .await
        .expect("creates org");
    let mut made = Vec::new();
    for (label, days, network) in [("alpha", 7, 3), ("beta", 11, 5)] {
        let ch = unique_project(label);
        let settings = ProjectSettings {
            retention_days: days,
            network_retention_days: network,
            ..Default::default()
        };
        let created = control
            .create_project(
                NewProject {
                    org_id: org.id,
                    slug: ch.clone(),
                    name: "test".into(),
                    ch_project_id: ch.clone(),
                    origins: vec!["https://app.test".into()],
                    settings,
                },
                &Actor::Platform,
            )
            .await
            .expect("creates project");
        made.push((ch, created.project.id, days, network));
    }
    let cache = std::sync::Arc::new(RetentionCache::with_ttl(
        control.clone(),
        Duration::from_millis(50),
    ));
    let stream = js.get_stream(STREAM_NAME).await.expect("stream");
    let created_nanos = stream.cached_info().created.unix_timestamp_nanos();
    let expiry = |project: String| {
        let client = client.clone();
        async move {
            client
                .query("SELECT expire_at FROM turmeric.events WHERE project_id = ? ORDER BY expire_at DESC LIMIT 1")
                .bind(project)
                .fetch_one::<Expiry>()
                .await
                .expect("reads event")
                .expire_at
        }
    };
    let base = DateTime::from_timestamp(Utc::now().timestamp(), 0).expect("current timestamp");
    let retention_batch = |project: &str, id: &str| {
        let mut batch = batch(project, id, 1);
        batch.received_at = base;
        batch.sent_at = base;
        for event in &mut batch.events {
            event.ts = base;
            event.client_ts = base;
        }
        batch
    };
    for (index, (project_name, _, days, network_days)) in made.clone().into_iter().enumerate() {
        for channel in [SubjectKind::Events, SubjectKind::Network] {
            let subject = ingest_subject(&project_name, channel);
            let consumer = stream
                .create_consumer(jetstream::consumer::pull::Config {
                    durable_name: Some(format!(
                        "retention-{index}-{}-{}",
                        channel.as_str(),
                        Uuid::new_v4().simple()
                    )),
                    filter_subject: subject.clone(),
                    ack_policy: jetstream::consumer::AckPolicy::Explicit,
                    ..Default::default()
                })
                .await
                .expect("creates consumer");
            let settings = WriterSettings {
                consumer_name: "retention".into(),
                project: None,
                projects: cache.clone(),
                metrics: turmeric_telemetry::Metrics::in_memory(),
                object_storage: None,
                symbolicator: test_symbolicator(),
            };
            let payload = if channel == SubjectKind::Events {
                serde_json::to_vec(&retention_batch(&project_name, "retention")).expect("encodes")
            } else {
                let ts = base;
                serde_json::to_vec(&IngestedNetwork {
                    batch_id: "network".into(),
                    project_id: project_name.clone(),
                    received_at: ts,
                    sent_at: ts,
                    skew_ms: 0,
                    attempt: 1,
                    token_session_id: "session".into(),
                    token_user: None,
                    records: vec![IngestedNetworkRecord {
                        interaction_id: String::new(),
                        uuid: Uuid::new_v4(),
                        distinct_id: "anon".into(),
                        session_id: "session".into(),
                        client_ts: ts,
                        ts,
                        method: "GET".into(),
                        url: "https://app.test/api".into(),
                        status: Some(200),
                        initiator: "fetch".into(),
                        start: 0.0,
                        duration: 1.0,
                        timing: IngestedTiming {
                            dns: None,
                            connect: None,
                            tls: None,
                            request: None,
                            response: None,
                        },
                        request_headers: Default::default(),
                        response_headers: Default::default(),
                        request_body: None,
                        response_body: None,
                        trace_id: String::new(),
                        span_id: String::new(),
                        error: None,
                    }],
                })
                .expect("encodes network")
            };
            js.publish(subject, payload.into())
                .await
                .expect("publishes")
                .await
                .expect("acked");
            let mut messages = consumer.messages().await.expect("messages");
            let message = messages.next().await.expect("delivery").expect("ok");
            assert_eq!(
                writer::store(&client, &settings, created_nanos, &message)
                    .await
                    .expect("stores"),
                writer::Disposition::Ack
            );
            if channel == SubjectKind::Events {
                assert_eq!(
                    expiry(project_name.clone()).await - base,
                    chrono::TimeDelta::days(i64::from(days))
                );
            } else {
                let row: Expiry = client.query("SELECT expire_at FROM turmeric.network WHERE project_id = ? ORDER BY expire_at DESC LIMIT 1").bind(&project_name).fetch_one().await.expect("reads network");
                assert_eq!(
                    row.expire_at - base,
                    chrono::TimeDelta::days(i64::from(network_days))
                );
            }
        }
    }

    let unknown = unique_project("unknown");
    let subject = ingest_subject(&unknown, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("retention-unknown-{}", Uuid::new_v4().simple())),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("creates unknown consumer");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: "retention".into(),
        project: None,
        projects: cache.clone(),
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    js.publish(
        subject,
        serde_json::to_vec(&batch(&unknown, "unknown", 1))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes")
    .await
    .expect("acked");
    let mut messages = consumer.messages().await.expect("messages");
    let message = messages.next().await.expect("delivery").expect("ok");
    assert_eq!(
        writer::store(&client, &settings, created_nanos, &message)
            .await
            .expect("dead-letters"),
        writer::Disposition::Term
    );
    assert_eq!(event_rows(&client, &unknown).await, 0);
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.ch_writer.resolution_errors",
            &[("reason", "unknown_project")]
        ),
        1
    );

    // After the test-scale TTL, changed project settings must be observed.
    let (project_name, project_id, _, _) = made[0].clone();
    let url_for_update = url.clone();
    // Project settings have no control-plane update API yet; write the row this cache reads.
    let pool = sqlx::PgPool::connect(&url_for_update)
        .await
        .expect("connects directly");
    sqlx::query("UPDATE project_settings SET retention_days = 9 WHERE project_id = $1")
        .bind(project_id)
        .execute(&pool)
        .await
        .expect("updates retention");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let subject = ingest_subject(&project_name, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("retention-changed-{}", Uuid::new_v4().simple())),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            deliver_policy: jetstream::consumer::DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .expect("creates changed consumer");
    js.publish(
        subject,
        serde_json::to_vec(&retention_batch(&project_name, "changed"))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes")
    .await
    .expect("acked");
    let mut messages = consumer.messages().await.expect("messages");
    let message = messages.next().await.expect("delivery").expect("ok");
    assert_eq!(
        writer::store(&client, &settings, created_nanos, &message)
            .await
            .expect("stores changed"),
        writer::Disposition::Ack
    );
    assert_eq!(
        expiry(project_name.clone()).await - base,
        chrono::TimeDelta::days(9)
    );
    assert_eq!(event_rows(&client, &project_name).await, 2);
}

/// The stream is shared by every test in this binary, so the stream tests take
/// this lock. ClickHouse-only tests do not touch the stream.
static STREAM: Mutex<()> = Mutex::const_new(());

const RETENTION_DAYS: u32 = 365;

fn unique_project(label: &str) -> String {
    format!("{label}-{}", Uuid::new_v4().simple())
}
fn test_symbolicator() -> std::sync::Arc<tokio::sync::Mutex<turmeric_symbolicate::Symbolicator>> {
    std::sync::Arc::new(tokio::sync::Mutex::new(
        turmeric_symbolicate::Symbolicator::new(
            turmeric_symbolicate::DEFAULT_CACHE_BYTES,
            turmeric_telemetry::Metrics::in_memory(),
        ),
    ))
}

/// A dedup token no earlier run has used. ClickHouse keeps tokens in its dedup
/// window, so a fixed token would silently drop an insert from a later run.
fn fresh_token() -> String {
    writer::dedup_token(Uuid::new_v4().as_u128() as i128, 1, 1)
}

fn clickhouse_client() -> Option<Client> {
    match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => Some(turmeric_store::client(&url, "default", "")),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_CLICKHOUSE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_CLICKHOUSE_URL not set");
            None
        }
    }
}

/// Every migration runs under the control-plane advisory lock; the shared
/// ClickHouse instance is migrated by several test binaries at once.
async fn migrate(client: &Client) {
    let control = support::migration_control()
        .await
        .expect("TURMERIC_DATABASE_URL is required for ClickHouse migrations");
    turmeric_store::migrate(client, &control)
        .await
        .expect("migrates");
}

async fn nats_context() -> Option<jetstream::Context> {
    match std::env::var("TURMERIC_NATS_URL") {
        Ok(url) => {
            let client = async_nats::connect(url).await.expect("connects to NATS");
            Some(jetstream::new(client))
        }
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_NATS_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            None
        }
    }
}

async fn ensure_stream(js: &jetstream::Context) {
    stream::ensure_stream(
        js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .expect("ensure_stream");
}

/// Deletes one of this test's own consumers after its subscription is stopped.
///
/// A pull request still in flight when the server removes a consumer's store can
/// make the store's own state flush land between the file removals and the
/// directory removal. JetStream answers that race with its general stream error
/// (10051) carrying the store's `directory not empty` text. Retry only that
/// class, a bounded number of times. Any other error, and that one once the
/// attempts are spent, panics with the broker's text, so a real store failure
/// stays visible instead of being swallowed.
async fn delete_consumer(stream: &jetstream::stream::Stream, name: &str) {
    const ATTEMPTS: u32 = 5;
    for attempt in 0..ATTEMPTS {
        match stream.delete_consumer(name).await {
            Ok(_) => return,
            Err(err) => {
                let raced = matches!(
                    err.kind(),
                    jetstream::stream::ConsumerErrorKind::JetStream(api)
                        if api.error_code().0 == 10051
                ) && err.to_string().contains("directory not empty");
                if !raced || attempt + 1 == ATTEMPTS {
                    panic!("deletes consumer {name}: {err}");
                }
                tokio::time::sleep(Duration::from_millis(25u64 << attempt)).await;
            }
        }
    }
}

fn batch(project: &str, batch_id: &str, event_count: usize) -> IngestedBatch {
    let ts: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("timestamp");
    IngestedBatch {
        batch_id: batch_id.into(),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "session-1".into(),
        token_user: None,
        events: (0..event_count)
            .map(|i| IngestedEvent {
                uuid: Uuid::new_v4(),
                event: "$pageview".into(),
                distinct_id: "anon-1".into(),
                session_id: format!("sdk-{project}"),
                client_ts: ts,
                ts,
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

#[derive(clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

#[derive(clickhouse::Row, Deserialize)]
struct SessionCount {
    events: u64,
}

async fn event_rows(client: &Client, project: &str) -> u64 {
    client
        .query("SELECT count() AS rows FROM turmeric.events WHERE project_id = ?")
        .bind(project)
        .fetch_one::<Count>()
        .await
        .expect("counts events")
        .rows
}

async fn session_events(client: &Client, project: &str) -> u64 {
    client
        .query(
            "SELECT countMerge(event_count) AS events FROM turmeric.sessions WHERE project_id = ? GROUP BY project_id",
        )
        .bind(project)
        .fetch_one::<SessionCount>()
        .await
        .expect("counts session events")
        .events
}

#[tokio::test]
async fn migrate_twice_succeeds_and_records_each_version_once() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    migrate(&client).await;
    let recorded: Count = client
        .query("SELECT count() AS rows FROM turmeric.schema_migrations FINAL WHERE version = 1")
        .fetch_one()
        .await
        .expect("counts recorded versions");
    assert_eq!(recorded.rows, 1);
}

#[tokio::test]
async fn inserting_the_same_batch_twice_with_one_token_stores_it_once() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let project = unique_project("twice");
    let batch = batch(&project, "b-1", 3);
    let token = fresh_token();
    turmeric_store::insert_batch(&client, &batch, &token, RETENTION_DAYS)
        .await
        .expect("first insert");
    turmeric_store::insert_batch(&client, &batch, &token, RETENTION_DAYS)
        .await
        .expect("second insert");
    assert_eq!(event_rows(&client, &project).await, 3);
    assert_eq!(session_events(&client, &project).await, 3);
}

#[tokio::test]
async fn a_repeated_token_drops_a_batch_whose_contents_differ() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let project = unique_project("token-only");
    let token = fresh_token();
    turmeric_store::insert_batch(&client, &batch(&project, "t-1", 2), &token, RETENTION_DAYS)
        .await
        .expect("first insert");
    turmeric_store::insert_batch(&client, &batch(&project, "t-2", 5), &token, RETENTION_DAYS)
        .await
        .expect("second insert with different contents");
    assert_eq!(event_rows(&client, &project).await, 2);
}

/// Person filters read `person_properties`; the SDK sends identify traits on
/// the `$identify` event, so the writer must keep them there for the snapshot.
#[tokio::test]
async fn identify_events_store_person_properties_for_the_snapshot() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let project = unique_project("identify");
    let mut events = batch(&project, "identify-1", 0);
    let ts = events.sent_at;
    let identify = IngestedEvent {
        uuid: Uuid::new_v4(),
        event: "$identify".into(),
        distinct_id: "person-1".into(),
        session_id: "sdk-identify".into(),
        client_ts: ts,
        ts,
        properties: json!({"plan": "internal", "$anon_distinct_id": "anon-1"})
            .as_object()
            .expect("object")
            .clone(),
        groups: Default::default(),
        release: String::new(),
        trace_id: String::new(),
        span_id: String::new(),
    };
    let mut pageview = identify.clone();
    pageview.uuid = Uuid::new_v4();
    pageview.event = "$pageview".into();
    pageview.properties = json!({"page": "home"}).as_object().expect("object").clone();
    events.events = vec![identify, pageview];
    turmeric_store::insert_batch(&client, &events, &fresh_token(), RETENTION_DAYS)
        .await
        .expect("inserts identify");
    #[derive(clickhouse::Row, Deserialize)]
    struct PersonRow {
        event: String,
        person_properties: String,
    }
    let rows: Vec<PersonRow> = client
        .query(
            "SELECT event, person_properties FROM turmeric.events WHERE project_id = ? ORDER BY event",
        )
        .bind(&project)
        .fetch_all()
        .await
        .expect("reads rows");
    let stored: BTreeMap<_, _> = rows
        .into_iter()
        .map(|row| (row.event, row.person_properties))
        .collect();
    assert_eq!(stored["$identify"], json!({"plan": "internal"}).to_string());
    assert_eq!(stored["$pageview"], "{}");
}

#[tokio::test]
async fn a_redelivered_stream_message_creates_no_duplicates() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("redeliver");
    let created_nanos = js
        .get_stream(STREAM_NAME)
        .await
        .expect("stream")
        .cached_info()
        .created
        .unix_timestamp_nanos();

    let subject = ingest_subject(&project, SubjectKind::Events);
    let payload = serde_json::to_vec(&batch(&project, "redeliver-1", 2)).expect("encodes");
    js.publish(subject.clone(), payload.into())
        .await
        .expect("publishes")
        .await
        .expect("acknowledged by the stream");

    let consumer = js
        .get_stream(STREAM_NAME)
        .await
        .expect("stream")
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("redeliver-{project}")),
            filter_subject: subject,
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("creates a consumer with a short ack wait");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: format!("redeliver-{project}"),
        project: None,
        projects: project_retention(&project).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };

    let mut messages = consumer.messages().await.expect("messages");
    let first = messages.next().await.expect("a delivery").expect("ok");
    // A real transport failure must NAK without inserting; redelivery then uses
    // the same database retention and deduplication token against ClickHouse.
    let unavailable = turmeric_store::client("http://127.0.0.1:1", "default", "");
    let failed = writer::store(&unavailable, &settings, created_nanos, &first)
        .await
        .expect("a rejected insert is settled, not fatal");
    assert!(matches!(failed, writer::Disposition::Nak(_)));
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.clickhouse.insert_errors", &[]),
        1
    );

    let first_disposition = writer::store(&client, &settings, created_nanos, &first)
        .await
        .expect("first delivery stores");
    assert_eq!(first_disposition, writer::Disposition::Ack);
    drop(first);

    let second = messages.next().await.expect("a redelivery").expect("ok");
    assert_eq!(
        second.info().expect("info").delivered,
        2,
        "the message must come back as a redelivery"
    );
    let second_disposition = writer::store(&client, &settings, created_nanos, &second)
        .await
        .expect("redelivery stores");
    assert_eq!(second_disposition, writer::Disposition::Ack);

    assert_eq!(event_rows(&client, &project).await, 2);
    assert_eq!(session_events(&client, &project).await, 2);
}

#[tokio::test]
async fn durable_warnings_survive_retries_without_payload_or_duplicate_rows() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("warning");
    let database = std::env::var("TURMERIC_DATABASE_URL").expect("database configured");
    let projects = project_retention(&project).await;
    let projects_cache = std::sync::Arc::new(turmeric_control::ProjectCache::new(
        Control::connect(&database).await.expect("connects control"),
    ));
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
    let mut state = turmeric_ingest::handler::AppState {
        limits: Arc::new(turmeric_ingest::pipeline::Limits {
            max_raw_bytes: 1024,
            max_decompressed_bytes: 1024,
            max_events_per_batch: 10,
            max_json_depth: 32,
        }),
        projects: projects_cache,
        jetstream: js.clone(),
        body_timeout: Duration::from_secs(1),
        max_raw_bytes: 1024,
        max_payload: 1,
        metrics: metrics.clone(),
        objects: None,
        replay: None,
        quota: Arc::new(Adapter::new(
            evaluator.clone(),
            clock.clone(),
            retention.clone(),
        )),
        replay_quota: Arc::new(ReplayAdapter::new(evaluator, clock, retention)),
        legacy_probe: std::sync::Arc::new(std::sync::Mutex::new(None)),
        batch_gate: Default::default(),
    };
    let warning = turmeric_ingest::warnings::decision(
        project.clone(),
        Uuid::new_v4(),
        Utc::now(),
        turmeric_protocol::warnings::WarningReason::EventsRejected,
    );
    let labels = [("project", project.as_str()), ("reason", "events_rejected")];

    assert!(
        turmeric_ingest::warnings::emit(&state, &warning)
            .await
            .is_err(),
        "a warning over the wire cap must fail the decision"
    );
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.ingest.warnings", &labels),
        0
    );

    // Two attempts of the same logical decision: telemetry counts both, the
    // stream's message id keeps one message, so the worker stores one row.
    state.max_payload = 1024;
    for _ in 0..2 {
        turmeric_ingest::warnings::emit(&state, &warning)
            .await
            .expect("publishes and awaits PubAck");
    }
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.ingest.warnings", &labels),
        2
    );

    let stream = js.get_stream(STREAM_NAME).await.expect("stream");
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let name = format!("warnings-{project}");
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(name.clone()),
            filter_subject: ingest_subject(&project, SubjectKind::Warnings),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("creates a consumer");
    let settings = WriterSettings {
        consumer_name: name.clone(),
        project: None,
        projects,
        metrics,
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let mut messages = consumer.messages().await.expect("messages");
    let first = tokio::time::timeout(Duration::from_secs(10), messages.next())
        .await
        .expect("a delivery")
        .expect("stream open")
        .expect("ok");
    let payload: serde_json::Value = serde_json::from_slice(&first.payload).expect("json");
    let mut keys: Vec<_> = payload
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["batch_id", "channel", "project_id", "reason", "ts"]);
    assert_eq!(
        writer::store(&client, &settings, created, &first)
            .await
            .expect("stores"),
        writer::Disposition::Ack
    );
    drop(first);

    let retry = tokio::time::timeout(Duration::from_secs(10), messages.next())
        .await
        .expect("a redelivery")
        .expect("stream open")
        .expect("ok");
    assert_eq!(
        retry.info().expect("info").delivered,
        2,
        "the unacked delivery must come back"
    );
    writer::deliver(&client, &settings, created, &retry)
        .await
        .expect("redelivery stores");

    let count = client
        .query(
            "SELECT count() AS rows FROM turmeric.ingestion_warnings \
             WHERE project_id = ? AND reason = 'events_rejected' AND channel = 'events'",
        )
        .bind(&project)
        .fetch_one::<Count>()
        .await
        .expect("counts");
    assert_eq!(count.rows, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(1200), messages.next())
            .await
            .is_err(),
        "the publish retry must not add another stream message"
    );
    drop(messages);
    delete_consumer(&stream, &name).await;
}

#[tokio::test]
async fn an_undecodable_payload_is_terminated_not_redelivered() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("garbage");
    let subject = ingest_subject(&project, SubjectKind::Events);
    js.publish(subject.clone(), b"not a batch".to_vec().into())
        .await
        .expect("publishes")
        .await
        .expect("acknowledged by the stream");
    let consumer = js
        .get_stream(STREAM_NAME)
        .await
        .expect("stream")
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(format!("garbage-{project}")),
            filter_subject: subject,
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            ..Default::default()
        })
        .await
        .expect("creates a consumer");
    let created_nanos = js
        .get_stream(STREAM_NAME)
        .await
        .expect("stream")
        .cached_info()
        .created
        .unix_timestamp_nanos();
    let settings = WriterSettings {
        consumer_name: format!("garbage-{project}"),
        project: None,
        projects: project_retention(&project).await,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let mut messages = consumer.messages().await.expect("messages");
    let message = messages.next().await.expect("a delivery").expect("ok");
    let disposition = writer::store(&client, &settings, created_nanos, &message)
        .await
        .expect("classifies the payload");
    assert_eq!(disposition, writer::Disposition::Term);
}

#[tokio::test]
async fn starting_the_writer_updates_an_existing_consumer_to_its_settings() {
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    ensure_stream(&js).await;
    let project = unique_project("converge");
    let consumer_name = format!("converge-{project}");
    let stream = js.get_stream(STREAM_NAME).await.expect("stream");
    stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(consumer_name.clone()),
            filter_subject: "turmeric.ingest.stale.events".into(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(5),
            ..Default::default()
        })
        .await
        .expect("creates the stale consumer");

    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let settings = WriterSettings {
        consumer_name: consumer_name.clone(),
        project: None,
        projects: project_retention(&project).await,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let writer = tokio::spawn(writer::run(js.clone(), client, settings, async move {
        let _ = stopped.await;
    }));
    // The writer keeps consuming the bare consumer while it exists, and
    // converges its filter onto the channel subject.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let expected = ingest_subject("*", SubjectKind::Events);
    let filter = loop {
        let filter = stream
            .get_consumer::<jetstream::consumer::pull::Config>(&consumer_name)
            .await
            .expect("consumer exists")
            .cached_info()
            .config
            .filter_subject
            .clone();
        if filter == expected || tokio::time::Instant::now() >= deadline {
            break filter;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let _ = stop.send(());
    writer
        .await
        .expect("writer task joins")
        .expect("writer exits cleanly");
    assert_eq!(filter, expected);
    // The converged filter is the production wildcard. This process is done
    // with the consumer; leaving it would make the next run's own writer wait
    // behind every earlier project's events on the shared stream.
    delete_consumer(&stream, &consumer_name).await;
    let mut names = stream.consumer_names();
    while let Some(found) = names.next().await {
        let found = found.expect("lists consumers");
        let Some(suffix) = found.strip_prefix(&format!("{consumer_name}-")) else {
            continue;
        };
        if !suffix.is_empty()
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || byte == b'-')
            && suffix.bytes().any(|byte| byte.is_ascii_digit())
        {
            delete_consumer(&stream, &found).await;
        }
    }
}

#[tokio::test]
async fn the_writer_stores_a_published_batch_end_to_end() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    // This writer filters to its own project. A wildcard durable would also
    // deliver every earlier project's events, and purging the stream would
    // drop messages those tests still read.
    let project = unique_project("e2e");
    let payload = serde_json::to_vec(&batch(&project, "e2e-1", 4)).expect("encodes");
    js.publish(
        ingest_subject(&project, SubjectKind::Events),
        payload.into(),
    )
    .await
    .expect("publishes")
    .await
    .expect("acknowledged by the stream");

    let metrics = turmeric_telemetry::Metrics::in_memory();
    let consumer_name = format!("e2e-{project}");
    let projects = project_retention(&project).await;
    let control = projects.control().clone();
    let project_id = control
        .ingest_project_id(&project)
        .await
        .expect("control lookup")
        .expect("the project exists");
    assert_eq!(
        control.data_marks(project_id).await.expect("marks").events,
        0,
        "no batch is stored yet"
    );
    let settings = WriterSettings {
        consumer_name: consumer_name.clone(),
        project: Some(project.clone()),
        projects,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let writer = tokio::spawn(writer::run(
        js.clone(),
        client.clone(),
        settings,
        async move {
            let _ = stopped.await;
        },
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while event_rows(&client, &project).await < 4 {
        assert!(tokio::time::Instant::now() < deadline, "rows never arrived");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = stop.send(());
    writer
        .await
        .expect("writer task joins")
        .expect("writer exits cleanly on shutdown");
    assert_eq!(event_rows(&client, &project).await, 4);
    assert_eq!(session_events(&client, &project).await, 4);
    // The writer commits the events mark before it acks the batch, so a
    // cached query result cannot survive the write.
    assert_eq!(
        control.data_marks(project_id).await.expect("marks").events,
        1,
        "the stored events batch advanced the mark"
    );
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.counter("turmeric.clickhouse.insert_errors", &[]),
        0
    );
}

#[tokio::test]
async fn capture_channels_redeliver_once_and_aggregate_one_session() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("capture");
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("capture-fixtures.json")).unwrap();
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let settings = WriterSettings {
        consumer_name: format!("capture-{project}"),
        project: None,
        projects: project_retention(&project).await,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(settings.consumer_name.clone()),
            filter_subject: format!("turmeric.ingest.{project}.*"),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();
    for channel in ["network", "errors", "vitals", "replay_index"] {
        let mut payload = fixtures[channel].clone();
        payload["project_id"] = json!(project);
        payload["batch_id"] = json!("capture-batch");
        payload["received_at"] = json!(Utc::now());
        payload["sent_at"] = payload["received_at"].clone();
        payload["skew_ms"] = json!(0);
        payload["attempt"] = json!(1);
        payload["token_session_id"] = json!("sdk-session");
        for r in payload["records"].as_array_mut().unwrap() {
            r["uuid"] = json!(Uuid::new_v4());
            r["session_id"] = json!("sdk-session");
            r["distinct_id"] = json!("anon");
            r["ts"] = json!(Utc::now());
            r["client_ts"] = r["ts"].clone();
            if channel == "replay_index" {
                r["first_ts"] = r["ts"].clone();
                r["last_ts"] = r["ts"].clone();
                r["received_at"] = r["ts"].clone();
            }
        }
        if channel == "errors" {
            // A coalesced record stands for two occurrences, which the session
            // view must sum rather than count as one row.
            payload["records"][0]["count"] = json!(2);
        }
        if channel == "network" {
            // Both retained body strings count, in UTF-8 bytes: the fixture's
            // response body is 10 bytes and this request body is 6.
            payload["records"][0]["request_body"] =
                json!({"body": "ééé", "truncated": false, "original_size": 6});
        }
        js.publish(
            format!("turmeric.ingest.{project}.{channel}"),
            serde_json::to_vec(&payload).unwrap().into(),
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
            writer::Disposition::Ack,
            "{channel}"
        );
        message
            .ack_with(jetstream::AckKind::Nak(None))
            .await
            .unwrap();
        let again = tokio::time::timeout(Duration::from_secs(10), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            again.info().unwrap().stream_sequence,
            message.info().unwrap().stream_sequence
        );
        writer::deliver(&client, &settings, created, &again)
            .await
            .unwrap();
        let count: Count = client
            .query(&format!(
                "SELECT count() AS rows FROM turmeric.{channel} WHERE project_id = ?"
            ))
            .bind(&project)
            .fetch_one()
            .await
            .unwrap();
        assert_eq!(
            count.rows,
            match channel {
                "errors" => 2,
                "vitals" => 3,
                _ => 1,
            }
        );
    }
    let now = Utc::now();
    let today = now.date_naive();
    let mut events = batch(&project, "events", 1);
    events.events[0].session_id = "sdk-session".into();
    events.events[0].ts = now;
    events.events[0].client_ts = now;
    events.received_at = now;
    events.sent_at = now;
    turmeric_store::insert_batch(&client, &events, &fresh_token(), 365)
        .await
        .unwrap();
    #[derive(clickhouse::Row, Deserialize, Debug, PartialEq)]
    struct Health {
        events: u64,
        errors: u64,
        console: u64,
        network: u64,
        failed: u64,
        lcp: f64,
        inp: f64,
        cls: f64,
        chunks: u64,
        bytes: u64,
    }
    let health: Health = client.query("SELECT countMerge(event_count) AS events, sumMerge(error_count) AS errors, sumMerge(console_error_count) AS console, sumMerge(network_count) AS network, sumMerge(network_error_count) AS failed, maxMerge(worst_lcp) AS lcp, maxMerge(worst_inp) AS inp, maxMerge(worst_cls) AS cls, sumMerge(replay_chunks) AS chunks, sumMerge(replay_bytes) AS bytes FROM turmeric.sessions WHERE project_id = ? AND session_id = 'sdk-session'").bind(&project).fetch_one().await.unwrap();
    assert_eq!(
        health,
        Health {
            events: 1,
            errors: 2,
            console: 1,
            network: 1,
            failed: 1,
            lcp: 2500.0,
            inp: 350.0,
            cls: 0.25,
            chunks: 1,
            bytes: 100
        }
    );
    let range = turmeric_protocol::usage::DayRange::trailing(Utc::now(), 365).unwrap();
    let expected = turmeric_protocol::usage::Usage {
        events: 1,
        network_records: 1,
        network_body_bytes: 16,
        errors: 2,
        console_records: 1,
        vitals: 3,
        replay_bytes_stored: 120,
        sessions: 1,
    };
    assert_eq!(
        turmeric_store::usage::read(&client, &project, range)
            .await
            .unwrap(),
        expected
    );
    for table in [
        "events",
        "network",
        "errors",
        "vitals",
        "replay_index",
        "sessions",
        "usage_daily",
    ] {
        client
            .query(&format!("OPTIMIZE TABLE turmeric.{table} FINAL"))
            .execute()
            .await
            .unwrap();
    }
    assert_eq!(
        turmeric_store::usage::read(&client, &project, range)
            .await
            .unwrap(),
        expected
    );
    // A separate batch for the same session must not add a session. An older
    // event moves its start day, even after aggregate parts have been merged.
    let yesterday = today.pred_opt().unwrap();
    let mut late = batch(&project, "late", 1);
    late.events[0].session_id = "sdk-session".into();
    late.events[0].ts = yesterday.and_hms_opt(12, 0, 0).unwrap().and_utc();
    let token = fresh_token();
    turmeric_store::insert_batch(&client, &late, &token, 365)
        .await
        .unwrap();
    turmeric_store::insert_batch(&client, &late, &token, 365)
        .await
        .unwrap();
    let previous = turmeric_protocol::usage::DayRange {
        start: yesterday,
        end: today,
    };
    let current = turmeric_protocol::usage::DayRange {
        start: today,
        end: today.succ_opt().unwrap(),
    };
    assert_eq!(
        turmeric_store::usage::read(&client, &project, previous)
            .await
            .unwrap()
            .sessions,
        1
    );
    assert_eq!(
        turmeric_store::usage::read(&client, &project, current)
            .await
            .unwrap()
            .sessions,
        0
    );
    let today_usage = turmeric_store::usage::read(&client, &project, current)
        .await
        .unwrap();
    assert_eq!(today_usage.events, 1, "the late event belongs to yesterday");
    for table in ["events", "sessions", "usage_daily"] {
        client
            .query(&format!("OPTIMIZE TABLE turmeric.{table} FINAL"))
            .execute()
            .await
            .unwrap();
    }
    let all_usage = turmeric_store::usage::read(&client, &project, range)
        .await
        .unwrap();
    assert_eq!(all_usage.events, 2, "a repeated event insert counts once");
    assert_eq!(all_usage.sessions, 1, "one session across both batches");
    assert_eq!(
        turmeric_store::usage::read(&client, &project, previous)
            .await
            .unwrap()
            .sessions,
        1,
        "merged session state still belongs to the earlier day"
    );
    assert_eq!(
        turmeric_store::usage::read(&client, &project, current)
            .await
            .unwrap()
            .sessions,
        0
    );
    let quota = turmeric_protocol::usage::Quota::from(&ProjectSettings {
        max_events_per_day: Some(1),
        max_replay_bytes_per_day: Some(120),
        max_network_body_bytes_per_day: Some(10),
        max_console_records_per_day: Some(100),
        ..ProjectSettings::default()
    });
    assert_eq!(
        quota.exceeded(&today_usage),
        vec![
            turmeric_protocol::usage::QuotaLimit::ReplayBytes,
            turmeric_protocol::usage::QuotaLimit::NetworkBodyBytes,
            turmeric_protocol::usage::QuotaLimit::Events,
        ]
    );
    assert!(quota.over_quota(&today_usage));
    drop(messages);
    delete_consumer(&stream, &settings.consumer_name).await;
}

/// `redact_url` can leave a relative callback path or a redacted authority,
/// which `Url::parse` rejects. The writer must still store that row and its
/// siblings and ack the batch instead of retrying it forever.
#[tokio::test]
async fn an_unparseable_network_url_does_not_block_or_retry_its_batch() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let Some(js) = nats_context().await else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("network-url");
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("capture-fixtures.json")).unwrap();
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let settings = WriterSettings {
        consumer_name: format!("network-url-{project}"),
        project: None,
        projects: project_retention(&project).await,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(settings.consumer_name.clone()),
            filter_subject: format!("turmeric.ingest.{project}.network"),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();
    let mut payload = fixtures["network"].clone();
    payload["project_id"] = json!(project);
    payload["batch_id"] = json!("network-url-batch");
    payload["received_at"] = json!(Utc::now());
    payload["sent_at"] = payload["received_at"].clone();
    payload["skew_ms"] = json!(0);
    payload["attempt"] = json!(1);
    payload["token_session_id"] = json!("sdk-session");
    let records = payload["records"].as_array_mut().unwrap();
    let mut valid = records[0].clone();
    valid["uuid"] = json!(Uuid::new_v4());
    valid["session_id"] = json!("sdk-session");
    valid["distinct_id"] = json!("anon");
    valid["ts"] = json!(Utc::now());
    valid["client_ts"] = valid["ts"].clone();
    let mut relative = valid.clone();
    relative["uuid"] = json!(Uuid::new_v4());
    relative["url"] = json!("/callback?code=[REDACTED:oauth]");
    records.clear();
    records.push(valid);
    records.push(relative);
    js.publish(
        format!("turmeric.ingest.{project}.network"),
        serde_json::to_vec(&payload).unwrap().into(),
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

    #[derive(clickhouse::Row, Deserialize, Debug, PartialEq)]
    struct StoredNetwork {
        url: String,
        host: String,
        path: String,
    }
    let stored: Vec<StoredNetwork> = client
        .query("SELECT url, host, path FROM turmeric.network WHERE project_id = ? ORDER BY url")
        .bind(&project)
        .fetch_all()
        .await
        .unwrap();
    assert_eq!(
        stored,
        [
            StoredNetwork {
                url: "/callback?code=[REDACTED:oauth]".into(),
                host: String::new(),
                path: "/callback".into(),
            },
            StoredNetwork {
                url: "https://app.test/api/items?secret=redacted".into(),
                host: "app.test".into(),
                path: "/api/items".into(),
            },
        ]
    );

    #[derive(clickhouse::Row, Deserialize)]
    struct Health {
        network: u64,
        failed: u64,
    }
    let health: Health = client
        .query("SELECT sumMerge(network_count) AS network, sumMerge(network_error_count) AS failed FROM turmeric.sessions WHERE project_id = ? AND session_id = 'sdk-session' GROUP BY project_id, session_id")
        .bind(&project)
        .fetch_one()
        .await
        .unwrap();
    // Both rows kept the fixture's 503 status.
    assert_eq!((health.network, health.failed), (2, 2));

    drop(messages);
    delete_consumer(&stream, &settings.consumer_name).await;
}

#[tokio::test]
async fn capture_migration_upgrades_an_existing_001_database_idempotently() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    let database = format!("upgrade_{}", Uuid::new_v4().simple());
    for sql in [
        include_str!("../../../schema/001_initial.sql"),
        include_str!("../../../schema/002_capture.sql"),
        include_str!("../../../schema/002_capture.sql"),
    ] {
        for statement in sql
            .replace("turmeric", &database)
            .split(";\n")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            client
                .query(statement)
                .execute()
                .await
                .expect("migration statement");
        }
    }
    let columns: Count = client.query("SELECT count() AS rows FROM system.columns WHERE database = ? AND table = 'sessions' AND name IN ('error_count', 'console_error_count', 'network_count', 'network_error_count', 'worst_lcp', 'worst_inp', 'worst_cls', 'replay_chunks', 'replay_bytes', 'last_replay_ts')").bind(&database).fetch_one().await.unwrap();
    assert_eq!(columns.rows, 10);
    client
        .query(&format!("DROP DATABASE {database} SYNC"))
        .execute()
        .await
        .unwrap();
}

/// The SDK emits `$pageview`, but 001 counted a different name, so every
/// session reported zero pageviews. 005 recreates the sessions view with the
/// producer's name. A pageleave in the same batch proves the counter does not
/// count every event.
#[tokio::test]
async fn pageview_events_are_counted_on_the_session_row() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let project = unique_project("pageviews");
    let mut events = batch(&project, "pageviews-1", 6);
    for (i, event) in events.events.iter_mut().enumerate() {
        event.event = if i < 5 { "$pageview" } else { "$pageleave" }.into();
    }
    turmeric_store::insert_batch(&client, &events, &fresh_token(), RETENTION_DAYS)
        .await
        .expect("inserts pageviews");

    #[derive(clickhouse::Row, Deserialize, Debug)]
    struct Pageviews {
        pageviews: u64,
        events: u64,
    }
    let session = format!("sdk-{project}");
    let row: Pageviews = client
        .query(
            "SELECT sumMerge(pageview_count) AS pageviews, countMerge(event_count) AS events \
             FROM turmeric.sessions WHERE project_id = ? AND session_id = ?",
        )
        .bind(&project)
        .bind(&session)
        .fetch_one()
        .await
        .expect("reads the session row");
    assert_eq!(row.pageviews, 5, "five SDK pageviews");
    assert_eq!(
        row.events, 6,
        "the pageleave is an event but not a pageview"
    );
}

#[tokio::test]
async fn frustration_scores_merge_across_blocks_and_rank_sessions() {
    let Some(client) = clickhouse_client() else {
        return;
    };
    migrate(&client).await;
    let project = unique_project("frustration");
    for (session, names) in [
        ("calm", vec!["$pageview"]),
        (
            "frustrated",
            vec!["$rageclick", "$dead_click", "$mouse_thrash"],
        ),
        ("capped", vec!["$api_error_click"; 5]),
    ] {
        for name in names {
            let mut events = batch(&project, "frustration", 1);
            events.events[0].session_id = session.into();
            events.events[0].event = name.into();
            turmeric_store::insert_batch(&client, &events, &fresh_token(), 365)
                .await
                .unwrap();
        }
    }
    // Coalesced errors contribute occurrences, never physical rows.
    client.query("INSERT INTO turmeric.errors (project_id, session_id, distinct_id, ts, client_ts, received_at, kind, level, count, expire_at) VALUES (?, 'broken', 'anon', now64(3), now64(3), now64(3), 'exception', 'error', 3, now() + INTERVAL 1 DAY)")
        .bind(&project).execute().await.unwrap();
    client.query("INSERT INTO turmeric.network (project_id, session_id, ts, status, expire_at) VALUES (?, 'broken', now64(3), 500, now() + INTERVAL 1 DAY)")
        .bind(&project).execute().await.unwrap();
    client.query("INSERT INTO turmeric.vitals (project_id, session_id, ts, name, rating, expire_at) VALUES (?, 'broken', now64(3), 'lcp', 'poor', now() + INTERVAL 1 DAY)")
        .bind(&project).execute().await.unwrap();
    #[derive(clickhouse::Row, Deserialize, Debug, PartialEq)]
    struct Score {
        session_id: String,
        frustration_score: u64,
        notability: u64,
    }
    let scores = client.query("SELECT session_id, frustration_score, notability FROM turmeric.session_frustration WHERE project_id = ? ORDER BY notability DESC")
        .bind(&project).fetch_all::<Score>().await.unwrap();
    assert_eq!(
        scores,
        vec![
            Score {
                session_id: "capped".into(),
                frustration_score: 100,
                notability: 100
            },
            Score {
                session_id: "broken".into(),
                frustration_score: 0,
                notability: 80
            },
            Score {
                session_id: "frustrated".into(),
                frustration_score: 40,
                notability: 40
            },
            Score {
                session_id: "calm".into(),
                frustration_score: 0,
                notability: 0
            },
        ]
    );
    #[derive(clickhouse::Row, Deserialize)]
    struct Counts {
        rage: u64,
        dead: u64,
        mouse: u64,
    }
    let counts = client.query("SELECT sumMerge(rageclick_count) AS rage, sumMerge(dead_click_count) AS dead, sumMerge(mouse_thrash_count) AS mouse FROM turmeric.sessions WHERE project_id = ? AND session_id = 'frustrated'")
        .bind(&project).fetch_one::<Counts>().await.unwrap();
    assert_eq!((counts.rage, counts.dead, counts.mouse), (1, 1, 1));
}

#[tokio::test]
async fn identity_links_are_guarded_and_project_scoped() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    for (label, person) in [("identity-a", "alice"), ("identity-b", "bob")] {
        let project = unique_project(label);
        let metrics = turmeric_telemetry::Metrics::in_memory();
        let settings = WriterSettings {
            consumer_name: project.clone(),
            project: None,
            projects: project_retention(&project).await,
            metrics: metrics.clone(),
            object_storage: None,
            symbolicator: test_symbolicator(),
        };
        let subject = ingest_subject(&project, SubjectKind::Events);
        let consumer = stream
            .create_consumer(jetstream::consumer::pull::Config {
                durable_name: Some(project.clone()),
                filter_subject: subject.clone(),
                ack_policy: jetstream::consumer::AckPolicy::Explicit,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut messages = consumer.messages().await.unwrap();
        let mut payload = batch(&project, &project, 1);
        payload.events[0].ts = Utc::now();
        let mut events = Vec::new();
        let mut anon = payload.events[0].clone();
        anon.distinct_id = "shared-anon".into();
        events.push(anon);
        for i in 0..=turmeric_store::identity::MAX_ALIASES {
            let mut event = payload.events[0].clone();
            event.uuid = Uuid::new_v4();
            event.event = "$identify".into();
            event.distinct_id = person.into();
            event.properties.insert(
                "$anon_distinct_id".into(),
                json!(if i == 0 {
                    "shared-anon".into()
                } else {
                    format!("anon-{i}")
                }),
            );
            events.push(event);
        }
        for (alias, target, anonymous) in [
            ("GUEST", person, false),
            (person, "other", false),
            ("ignored", person, true),
        ] {
            let mut event = payload.events[0].clone();
            event.uuid = Uuid::new_v4();
            event.event = "$identify".into();
            event.distinct_id = target.into();
            event
                .properties
                .insert("$anon_distinct_id".into(), json!(alias));
            if anonymous {
                event
                    .properties
                    .insert("$process_person_profile".into(), json!(false));
            }
            events.push(event);
        }
        payload.events = events;
        js.publish(
            subject.clone(),
            serde_json::to_vec(&payload).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
        let message = messages.next().await.unwrap().unwrap();
        assert_eq!(
            writer::store(&client, &settings, created, &message)
                .await
                .unwrap(),
            writer::Disposition::Ack
        );
        message.ack().await.unwrap();
        payload.events.truncate(1);
        payload.token_user = Some(person.into());
        payload.events[0].distinct_id = person.into();
        // Existing alias: edge delivery must be idempotent even at the cap.
        payload.events[0]
            .properties
            .insert("$edge_anon_distinct_id".into(), json!("shared-anon"));
        js.publish(subject, serde_json::to_vec(&payload).unwrap().into())
            .await
            .unwrap()
            .await
            .unwrap();
        let message = messages.next().await.unwrap().unwrap();
        assert_eq!(
            writer::store(&client, &settings, created, &message)
                .await
                .unwrap(),
            writer::Disposition::Ack
        );
        message.ack().await.unwrap();
        client
            .query("SYSTEM RELOAD DICTIONARY turmeric.person_identity")
            .execute()
            .await
            .unwrap();
        #[derive(clickhouse::Row, Deserialize)]
        struct Person {
            value: String,
        }
        for (id, expected) in [
            ("shared-anon", person),
            (person, person),
            ("ignored", "ignored"),
            ("anon-100", "anon-100"),
        ] {
            let resolved = client.query("SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple(?, ?), ?) AS value")
                .bind(&project).bind(id).bind(id).fetch_one::<Person>().await.unwrap();
            assert_eq!(resolved.value, expected);
        }
        for reason in ["placeholder", "already_person", "merge_cap"] {
            assert_eq!(
                metrics
                    .snapshot()
                    .counter("turmeric.identity.rejected", &[("reason", reason)]),
                1
            );
        }
        drop(messages);
        delete_consumer(&stream, &project).await;
    }
}

#[tokio::test]
async fn normalized_identified_events_preserve_sdk_aliases_and_person_ids() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("normalized-identity");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: project.clone(),
        project: None,
        projects: project_retention(&project).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let subject = ingest_subject(&project, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(project.clone()),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();
    for (user, event, id, properties) in [
        (None, "click", "anon-1", json!({})),
        (
            Some("alice"),
            "$identify",
            "alice",
            json!({"$anon_distinct_id": "anon-1"}),
        ),
        (Some("standalone"), "click", "standalone", json!({})),
        (
            None,
            "$identify",
            "bob",
            json!({"$anon_distinct_id": "standalone"}),
        ),
        (
            None,
            "$identify",
            "self-only",
            json!({"$anon_distinct_id": "self-only"}),
        ),
        (
            None,
            "$identify",
            "bob",
            json!({"$anon_distinct_id": "self-only"}),
        ),
        (
            Some("carol"),
            "$identify",
            "edge-anon",
            json!({"$anon_distinct_id": "sdk-anon"}),
        ),
    ] {
        let now = Utc::now();
        let claims = serde_json::from_value(json!({
            "kid": "k1",
            "project": project,
            "origin": "https://test.local",
            "session_id": "s",
            "user": user,
            "iat": now.timestamp(),
            "exp": now.timestamp() + 3600
        }))
        .unwrap();
        let wire = serde_json::from_value(json!({
            "batch_id": Uuid::new_v4().to_string(),
            "sent_at": now.to_rfc3339(),
            "attempt": 0,
            "sdk": {"name": "turmeric-browser", "version": "0.1.0"},
            "events": [{
                "uuid": Uuid::new_v4(),
                "event": event,
                "distinct_id": id,
                "session_id": "s",
                "ts": now.to_rfc3339(),
                "properties": properties
            }]
        }))
        .unwrap();
        let normalized =
            turmeric_ingest::normalize::normalize_batch(wire, &claims, Default::default(), now)
                .unwrap();
        js.publish(
            subject.clone(),
            serde_json::to_vec(&normalized.events).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
        let message = messages.next().await.unwrap().unwrap();
        assert_eq!(
            writer::store(&client, &settings, created, &message)
                .await
                .unwrap(),
            writer::Disposition::Ack
        );
        message.ack().await.unwrap();
    }
    client
        .query("SYSTEM RELOAD DICTIONARY turmeric.person_identity")
        .execute()
        .await
        .unwrap();
    #[derive(clickhouse::Row, Deserialize)]
    struct Person {
        value: String,
    }
    for (id, expected) in [
        ("anon-1", "alice"),
        ("alice", "alice"),
        ("standalone", "standalone"),
        ("self-only", "self-only"),
        ("edge-anon", "carol"),
        ("sdk-anon", "carol"),
    ] {
        let resolved = client
            .query("SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple(?, ?), ?) AS value")
            .bind(&project)
            .bind(id)
            .bind(id)
            .fetch_one::<Person>()
            .await
            .unwrap();
        assert_eq!(resolved.value, expected, "resolution for {id}");
    }
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.identity.rejected",
            &[("reason", "already_person")]
        ),
        2
    );
    drop(messages);
    delete_consumer(&stream, &project).await;
}

#[derive(clickhouse::Row, Deserialize)]
struct PartCount {
    parts: u64,
}

async fn active_parts(client: &Client) -> u64 {
    client
        .query("SELECT count() AS parts FROM system.parts WHERE table = 'person_distinct_id' AND active")
        .fetch_one::<PartCount>()
        .await
        .expect("counts person_distinct_id parts")
        .parts
}

#[derive(clickhouse::Row, Deserialize)]
struct StoredMapping {
    version: u64,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

async fn stored_mapping(client: &Client, project: &str, distinct_id: &str) -> StoredMapping {
    client
        .query("SELECT version, expire_at FROM turmeric.person_distinct_id FINAL WHERE project_id = ? AND distinct_id = ?")
        .bind(project)
        .bind(distinct_id)
        .fetch_one::<StoredMapping>()
        .await
        .expect("reads the identity mapping")
}

#[derive(clickhouse::Row, Deserialize)]
struct LiveMapping {
    distinct_id: String,
    person_id: String,
}

async fn live_mappings(client: &Client, project: &str) -> BTreeMap<String, String> {
    client
        .query("SELECT distinct_id, person_id FROM turmeric.person_distinct_id FINAL WHERE project_id = ? AND expire_at > now()")
        .bind(project)
        .fetch_all::<LiveMapping>()
        .await
        .expect("reads the live identity mappings")
        .into_iter()
        .map(|row| (row.distinct_id, row.person_id))
        .collect()
}

/// One authenticated 50-event batch takes one project lock, one FINAL read and
/// one ClickHouse insert. A redelivery rewrites no mapping and adds no part.
#[tokio::test]
async fn identity_writes_one_part_per_authenticated_batch() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("identity-batch");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: project.clone(),
        project: None,
        projects: project_retention(&project).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let subject = ingest_subject(&project, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(project.clone()),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();

    let mut payload = batch(&project, &project, 1);
    payload.token_user = Some("u1".into());
    let mut base = payload.events[0].clone();
    // Fractional seconds exercise the second-precision expire_at column.
    base.ts = "2026-10-20T12:00:00.123Z".parse::<DateTime<Utc>>().unwrap();
    base.client_ts = base.ts;
    let mut events = Vec::with_capacity(50);
    for i in 0..50 {
        let mut event = base.clone();
        event.uuid = Uuid::new_v4();
        event.event = "click".into();
        event.distinct_id = "u1".into();
        event.properties.clear();
        match i {
            20 => event
                .properties
                .insert("$edge_anon_distinct_id".into(), json!("guest")),
            21 => {
                event
                    .properties
                    .insert("$process_person_profile".into(), json!(false));
                event
                    .properties
                    .insert("$edge_anon_distinct_id".into(), json!("ignored"))
            }
            22 => event
                .properties
                .insert("$edge_anon_distinct_id".into(), json!("u1")),
            30..=39 => event
                .properties
                .insert("$edge_anon_distinct_id".into(), json!("anon-30")),
            _ => event
                .properties
                .insert("$edge_anon_distinct_id".into(), json!(format!("anon-{i}"))),
        };
        events.push(event);
    }
    payload.events = events;
    assert_eq!(payload.events.len(), 50);
    let payload_bytes = serde_json::to_vec(&payload).unwrap();
    js.publish(subject.clone(), payload_bytes.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();

    let before = active_parts(&client).await;
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    let after = active_parts(&client).await;
    assert!(
        after <= before + 1,
        "50 events must add at most one person_distinct_id part: {before} -> {after}"
    );
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.identity.rejected", &[("reason", "placeholder")]),
        1
    );
    let first = stored_mapping(&client, &project, "u1").await;
    assert_eq!(
        first.expire_at,
        "2027-10-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap(),
        "expiry is written at the column's second precision"
    );

    // Redelivery: the events insert is deduplicated and every mapping already
    // has its target and enough expiry, so identity writes nothing.
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    let redelivered = active_parts(&client).await;
    assert!(
        redelivered <= before + 1,
        "a redelivered batch must not add a person_distinct_id part: {before} -> {redelivered}"
    );
    message.ack().await.unwrap();

    // A fresh message with the same payload has a different stream token, so
    // ClickHouse cannot hide a redundant insert by deduplication. The identity
    // skip must still see the stored mapping and write nothing.
    js.publish(subject, payload_bytes.into())
        .await
        .unwrap()
        .await
        .unwrap();
    let duplicate = messages.next().await.unwrap().unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &duplicate)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    let repeated = active_parts(&client).await;
    assert!(
        repeated <= before + 1,
        "an identical fresh batch must not add a person_distinct_id part: {before} -> {repeated}"
    );
    let second = stored_mapping(&client, &project, "u1").await;
    assert_eq!(
        second.version, first.version,
        "an identical fresh batch must not rewrite the identity mapping"
    );
    let mut expected_live = BTreeMap::from([
        ("u1".to_string(), "u1".to_string()),
        ("anon-30".to_string(), "u1".to_string()),
    ]);
    for i in (0..20).chain(23..30).chain(40..50) {
        expected_live.insert(format!("anon-{i}"), "u1".into());
    }
    assert_eq!(
        live_mappings(&client, &project).await,
        expected_live,
        "stored identity mappings"
    );
    let mut expected_dictionary: Vec<(String, &str)> = expected_live
        .iter()
        .map(|(id, target)| (id.clone(), target.as_str()))
        .collect();
    expected_dictionary.push(("guest".into(), "guest"));
    expected_dictionary.push(("ignored".into(), "ignored"));
    #[derive(clickhouse::Row, Deserialize)]
    struct Person {
        value: String,
    }
    // Dictionaries are eventually visible; force a reload and then poll
    // instead of assuming read-your-writes.
    client
        .query("SYSTEM RELOAD DICTIONARY turmeric.person_identity")
        .execute()
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let mut wrong = Vec::new();
        for (id, target) in &expected_dictionary {
            let resolved = client
                .query("SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple(?, ?), ?) AS value")
                .bind(&project)
                .bind(id.as_str())
                .bind(id.as_str())
                .fetch_one::<Person>()
                .await
                .unwrap();
            if resolved.value.as_str() != *target {
                wrong.push((id.clone(), resolved.value));
            }
        }
        if wrong.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "dictionary did not resolve {wrong:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Each delivery re-scans the batch, so the placeholder attempt counts
    // again even though no mapping row is written.
    assert_eq!(
        metrics
            .snapshot()
            .counter("turmeric.identity.rejected", &[("reason", "placeholder")]),
        3,
    );
    drop(messages);
    delete_consumer(&stream, &project).await;
}

/// Expired mappings accepted earlier in one batch stay invisible to later
/// guards, and repeated attempts keep their place in event order.
#[tokio::test]
async fn identity_ignores_expired_mappings_staged_earlier_in_the_batch() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("identity-expiry");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: project.clone(),
        project: None,
        projects: project_retention_days(&project, 1).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let subject = ingest_subject(&project, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(project.clone()),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();

    let now = Utc::now();
    let expired = now - chrono::TimeDelta::hours(24) - chrono::TimeDelta::minutes(30);
    let live = now - chrono::TimeDelta::hours(23);
    let mut payload = batch(&project, &project, 1);
    payload.token_user = None;
    let base = payload.events[0].clone();
    let mut events = Vec::new();
    for (person, alias, ts) in [
        // P aliased X so long ago that the mapping expires at now - 30m.
        ("p", Some("x"), expired),
        // X must still be able to establish its own live self mapping.
        ("x", None, now),
        // An expired u1<-a attempt must not pre-empt a later live u2<-a.
        ("u1", Some("a"), expired),
        ("u2", Some("a"), live),
        // The repeated u1<-a is now refused because a is already u2.
        ("u1", Some("a"), now),
    ] {
        let mut event = base.clone();
        event.uuid = Uuid::new_v4();
        event.event = "$identify".into();
        event.distinct_id = person.into();
        event.ts = ts;
        event.client_ts = ts;
        event.properties.clear();
        if let Some(alias) = alias {
            event
                .properties
                .insert("$anon_distinct_id".into(), json!(alias));
        }
        events.push(event);
    }
    payload.events = events;
    js.publish(subject, serde_json::to_vec(&payload).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    let before = active_parts(&client).await;
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    assert!(
        active_parts(&client).await <= before + 1,
        "one batch must still add at most one person_distinct_id part"
    );
    message.ack().await.unwrap();

    client
        .query("SYSTEM RELOAD DICTIONARY turmeric.person_identity")
        .execute()
        .await
        .unwrap();
    #[derive(clickhouse::Row, Deserialize)]
    struct Person {
        value: String,
    }
    for (id, expected) in [
        ("p", "p"),
        ("x", "x"),
        ("a", "u2"),
        ("u1", "u1"),
        ("u2", "u2"),
    ] {
        let resolved = client
            .query("SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple(?, ?), ?) AS value")
            .bind(&project)
            .bind(id)
            .bind(id)
            .fetch_one::<Person>()
            .await
            .unwrap();
        assert_eq!(resolved.value, expected, "resolution for {id}");
    }
    #[derive(clickhouse::Row, Deserialize)]
    struct LivePerson {
        person_id: String,
    }
    let live = client
        .query("SELECT person_id FROM turmeric.person_distinct_id FINAL WHERE project_id = ? AND distinct_id = 'x' AND expire_at > now()")
        .bind(&project)
        .fetch_all::<LivePerson>()
        .await
        .unwrap();
    assert_eq!(live.len(), 1, "x must have one live self mapping");
    assert_eq!(live[0].person_id, "x");
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.identity.rejected",
            &[("reason", "already_person")]
        ),
        0
    );
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.identity.rejected",
            &[("reason", "already_aliased")]
        ),
        1
    );
    drop(messages);
    delete_consumer(&stream, &project).await;
}

/// An attempt whose own expiry is already past writes no row, so redelivering
/// its batch cannot add an identity part.
#[tokio::test]
async fn identity_redelivery_of_expired_attempt_writes_no_rows() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("identity-expired-redelivery");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: project.clone(),
        project: None,
        projects: project_retention_days(&project, 1).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let subject = ingest_subject(&project, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(project.clone()),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();
    let now = Utc::now();
    let mut payload = batch(&project, &project, 1);
    payload.token_user = None;
    let mut event = payload.events[0].clone();
    event.uuid = Uuid::new_v4();
    event.event = "$identify".into();
    event.distinct_id = "expired-person".into();
    event.ts = now - chrono::TimeDelta::hours(25);
    event.client_ts = event.ts;
    event.properties.clear();
    event
        .properties
        .insert("$anon_distinct_id".into(), json!("expired-anon"));
    payload.events = vec![event];
    let payload_bytes = serde_json::to_vec(&payload).unwrap();
    js.publish(subject.clone(), payload_bytes.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    let before = active_parts(&client).await;
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    assert!(
        active_parts(&client).await <= before,
        "an already-expired attempt must write no identity row"
    );
    message.ack().await.unwrap();

    js.publish(subject, payload_bytes.into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    assert!(
        active_parts(&client).await <= before,
        "redelivering an already-expired attempt must add no identity part"
    );
    message.ack().await.unwrap();
    drop(messages);
    delete_consumer(&stream, &project).await;
}

/// A valid large batch must not turn into an oversized identity SELECT. Both
/// the 500-event / 300-byte case and the 50-event / 3000-byte case exceed the
/// default 256 KiB query-size limit if raw IDs are bound into the IN lists.
#[tokio::test]
async fn identity_reads_long_and_numerous_candidates_by_hash() {
    let (Some(client), Some(js)) = (clickhouse_client(), nats_context().await) else {
        return;
    };
    let _serial = STREAM.lock().await;
    migrate(&client).await;
    ensure_stream(&js).await;
    let project = unique_project("identity-large-ids");
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let settings = WriterSettings {
        consumer_name: project.clone(),
        project: None,
        projects: project_retention(&project).await,
        metrics: metrics.clone(),
        object_storage: None,
        symbolicator: test_symbolicator(),
    };
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    let created = stream.cached_info().created.unix_timestamp_nanos();
    let subject = ingest_subject(&project, SubjectKind::Events);
    let consumer = stream
        .create_consumer(jetstream::consumer::pull::Config {
            durable_name: Some(project.clone()),
            filter_subject: subject.clone(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = consumer.messages().await.unwrap();
    let now = Utc::now();
    let mut expected = BTreeMap::new();

    // 1000 candidate IDs (2 hash chunks), valid under the 500-event limit.
    let mut payload = batch(&project, &project, 1);
    payload.token_user = Some("t".into());
    let base = payload.events[0].clone();
    let mut events = Vec::with_capacity(500);
    for i in 0..500 {
        let person = format!("p{i}-{}", "p".repeat(300));
        let alias = format!("a{i}-{}", "a".repeat(300));
        expected.insert(person.clone(), person.clone());
        expected.insert(alias.clone(), person.clone());
        let mut event = base.clone();
        event.uuid = Uuid::new_v4();
        event.event = "click".into();
        event.distinct_id = person;
        event.ts = now;
        event.client_ts = now;
        event.properties.clear();
        event
            .properties
            .insert("$edge_anon_distinct_id".into(), json!(alias));
        events.push(event);
    }
    payload.events = events;
    let probe_person = payload.events[400].distinct_id.clone();
    let payload_bytes = serde_json::to_vec(&payload).unwrap();
    js.publish(subject.clone(), payload_bytes.clone().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    message.ack().await.unwrap();
    let first_probe = stored_mapping(&client, &project, &probe_person).await;
    // A fresh message has a different stream token, so a read failure cannot
    // be hidden by ClickHouse insert deduplication. The probe is in the second
    // hash chunk, proving both chunks read the stored mappings.
    js.publish(subject.clone(), payload_bytes.into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    message.ack().await.unwrap();
    let second_probe = stored_mapping(&client, &project, &probe_person).await;
    assert_eq!(
        second_probe.version, first_probe.version,
        "the second hash chunk must read the stored mapping"
    );
    // 3000-byte aliases: a single direct IN list would exceed 256 KiB.
    let mut payload = batch(&project, &project, 1);
    payload.token_user = Some("u2".into());
    let base = payload.events[0].clone();
    let mut events = Vec::with_capacity(50);
    for i in 0..50 {
        let alias = format!("b{i}-{}", "b".repeat(3000));
        expected.insert(alias.clone(), "u2".to_string());
        let mut event = base.clone();
        event.uuid = Uuid::new_v4();
        event.event = "click".into();
        event.distinct_id = "u2".into();
        event.ts = now;
        event.client_ts = now;
        event.properties.clear();
        event
            .properties
            .insert("$edge_anon_distinct_id".into(), json!(alias));
        events.push(event);
    }
    expected.insert("u2".into(), "u2".into());
    payload.events = events;
    js.publish(subject, serde_json::to_vec(&payload).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let message = messages.next().await.unwrap().unwrap();
    assert_eq!(
        writer::store(&client, &settings, created, &message)
            .await
            .unwrap(),
        writer::Disposition::Ack
    );
    message.ack().await.unwrap();

    assert_eq!(
        live_mappings(&client, &project).await,
        expected,
        "long and numerous identity mappings"
    );
    drop(messages);
    delete_consumer(&stream, &project).await;
}
