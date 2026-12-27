//! Cross-adapter quota acceptance on real Postgres, ClickHouse, NATS and MinIO.
//!
//! One project and one UTC day carry batch and replay charges at the same
//! time. The two adapters share one evaluator, so retries, settings changes and
//! durable evidence must reconcile both dimensions together. A second project
//! proves that a replay chunk's corrected `first_ts` attributes usage and
//! reservation to its own UTC day. That day can be the previous UTC day when
//! it still sits inside the 25 h horizon; today's projection stays empty.
//! Tests skip without service environment variables and panic when
//! `TURMERIC_REQUIRE_SERVICES=1`.

#[path = "batch_quota_support/mod.rs"]
mod batch;

use std::{sync::Arc, time::Duration};

use async_nats::jetstream::{self, AckKind};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use clickhouse::Client;
use futures_util::StreamExt as _;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use turmeric_control::{Actor, AuditFilter, Control, NewProject, ProjectPatch, ProjectSettings};
use turmeric_ingest::{
    batch_quota::Adapter as BatchAdapter,
    normalize::RequestFacts,
    pipeline::{Limits, ProjectIdentity},
    quota::*,
    replay::{self, AcceptedChunk, ChunkRequest, ReplayLimits},
    replay_quota::Adapter as ReplayAdapter,
};
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::{
    STREAM_NAME, SubjectKind,
    replay::KekLookup,
    replay_crypto::{DEK_LEN, Kek},
};
use turmeric_store::{
    quota::DatabaseSource,
    writer::{self, WriterSettings},
};
use uuid::Uuid;

/// Migrations and the JetStream stream are shared by this binary's tests.
static SERVICES: Mutex<()> = Mutex::const_new(());
const ORIGIN: &str = "http://127.0.0.1:4173";
const BATCH_ORIGIN: &str = "https://q.test";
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

/// A fresh process-local retention budget for one adapter pair. Fresh adapters
/// in these tests model another replica, so each gets its own.
fn replay_retention() -> Arc<turmeric_ingest::retention::Retention> {
    Arc::new(turmeric_ingest::retention::Retention::new(
        64 * 1024 * 1024,
        turmeric_telemetry::Metrics::in_memory(),
    ))
}

async fn services() -> Option<(Storage, jetstream::Context, Client, String)> {
    let (Some(endpoint), Some(nats), Some(clickhouse), Some(database)) = (
        required("TURMERIC_S3_ENDPOINT"),
        required("TURMERIC_NATS_URL"),
        required("TURMERIC_CLICKHOUSE_URL"),
        required("TURMERIC_DATABASE_URL"),
    ) else {
        eprintln!("skipping: quota adapter services are not configured");
        return None;
    };
    let storage = storage_from_env(endpoint);
    storage.verify_bucket().await.expect("bucket is reachable");
    let client = async_nats::connect(nats).await.expect("NATS connects");
    let js = jetstream::new(client);
    turmeric_ingest::stream::ensure_stream(
        &js,
        &turmeric_ingest::stream::StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .expect("stream exists");
    let clickhouse = turmeric_store::client(&clickhouse, "default", "");
    let control = Control::connect(&database).await.expect("connects control");
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .expect("schema migrates");
    Some((storage, js, clickhouse, database))
}

fn token(project: &str, session: &str, at: DateTime<Utc>) -> String {
    turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k1".into(),
            project: project.into(),
            origin: ORIGIN.into(),
            session_id: session.into(),
            user: None,
            iat: at.timestamp() - 10,
            exp: at.timestamp() + 3600,
        },
        SIGNING_KEY,
    )
}

fn chunk_body(
    session: &str,
    id: Uuid,
    first_ts: DateTime<Utc>,
    sent_at: DateTime<Utc>,
    stylesheet: &str,
) -> String {
    let stamp = |ts: DateTime<Utc>| ts.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    json!({
        "session_id": session, "seq": 0, "chunk_id": id,
        "first_ts": stamp(first_ts), "last_ts": stamp(first_ts), "sent_at": stamp(sent_at),
        "events": [{"type": 2, "data": {"_cssText": stylesheet}}]
    })
    .to_string()
}

fn accepted(
    ch: &str,
    session: &str,
    id: Uuid,
    first_ts: DateTime<Utc>,
    received_at: DateTime<Utc>,
    stylesheet: &str,
) -> AcceptedChunk {
    let body = chunk_body(session, id, first_ts, received_at, stylesheet);
    replay::accept(
        &Limits {
            max_raw_bytes: 4096,
            max_decompressed_bytes: 4096,
            max_events_per_batch: 500,
            max_json_depth: 32,
        },
        &ProjectIdentity {
            project_id: ch.into(),
            allowed_origins: vec![ORIGIN.into(), BATCH_ORIGIN.into()],
        },
        &ReplayLimits {
            max_raw_bytes: 4096,
            max_decompressed_bytes: 4096,
            asset_min_bytes: 256,
            max_json_depth: replay::DEFAULT_MAX_JSON_DEPTH,
        },
        &|kid| (kid == "k1").then(|| SIGNING_KEY.to_vec()),
        ChunkRequest {
            token: &token(ch, session, received_at),
            origin: ORIGIN,
            body: body.as_bytes(),
            gzipped: false,
            received_at,
        },
    )
    .expect("chunk accepted")
}

fn lookup() -> KekLookup {
    Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY))
}

async fn create_project(
    control: &Control,
    org: Uuid,
    suffix: &str,
    slug: &str,
    settings: ProjectSettings,
) -> (Uuid, String) {
    let created = control
        .create_project(
            NewProject {
                org_id: org,
                slug: slug.into(),
                name: slug.into(),
                ch_project_id: format!("{slug}-{suffix}"),
                origins: vec![BATCH_ORIGIN.into(), ORIGIN.into()],
                settings,
            },
            &Actor::Platform,
        )
        .await
        .expect("project created");
    (created.project.id, created.project.ch_project_id)
}

async fn patch(control: &Control, project: Uuid, settings: ProjectSettings) {
    control
        .patch_project(
            project,
            ProjectPatch {
                settings: Some(settings),
                ..ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .expect("settings patched");
}

fn advance(clock: &batch::Time, seconds: i64) {
    clock
        .0
        .fetch_add(seconds, std::sync::atomic::Ordering::SeqCst);
}

fn day_stamp(day: chrono::NaiveDate) -> String {
    day.format("%Y-%m-%d").to_string()
}

async fn insert_event(client: &Client, ch: &str, id: Uuid, ts: DateTime<Utc>) {
    client
        .query(
            "INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) \
             VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 1 DAY)",
        )
        .bind(ch)
        .bind(id.to_string())
        .bind(ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .execute()
        .await
        .expect("event inserts");
}

async fn insert_anonymous_replay_usage(client: &Client, ch: &str, day: &str, bytes: u64) {
    client
        .query(
            "INSERT INTO turmeric.usage_daily (project_id, day, contribution, replay_bytes_stored) \
             VALUES (?, toDate(?), '', ?)",
        )
        .bind(ch)
        .bind(day)
        .bind(bytes)
        .execute()
        .await
        .expect("anonymous replay usage inserts");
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
            filter_subject: turmeric_protocol::ingest_subject(project, SubjectKind::ReplayIndex),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("consumer");
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .expect("messages");
    let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
        .await
        .expect("index arrives")
        .expect("stream open")
        .expect("message");
    let disposition = writer::store(
        clickhouse,
        &WriterSettings {
            consumer_name: "quota-adapters-it".into(),
            project: None,
            projects: Arc::new(turmeric_control::RetentionCache::new(
                turmeric_control::Control::connect(
                    &required("TURMERIC_DATABASE_URL").expect("database configured"),
                )
                .await
                .expect("control connects"),
            )),
            metrics: turmeric_telemetry::Metrics::in_memory(),
            object_storage: None,
            symbolicator: Arc::new(tokio::sync::Mutex::new(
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

async fn store_replay(
    adapter: &ReplayAdapter,
    project: Uuid,
    prepared: &turmeric_ingest::replay_quota::Prepared,
    storage: &Storage,
    kex: (Kek, KekLookup),
    js: &jetstream::Context,
) {
    adapter
        .store_and_publish(
            project,
            prepared,
            &turmeric_ingest::replay_quota::ReplaySink {
                objects: storage,
                active: &kex.0,
                lookup: &kex.1,
                js,
                max_payload: 1024 * 1024,
            },
        )
        .await
        .expect("replay stores and publishes");
}

fn kek() -> (Kek, KekLookup) {
    (
        Kek {
            kid: "rk1".into(),
            key: KEK_KEY,
        },
        lookup(),
    )
}

/// One project and day: batch and replay reservations share one evaluator,
/// real settings changes and one evidence snapshot. Retries recover the same
/// amounts after visibility retires the residuals, and unrelated durable usage
/// only grows totals.
#[tokio::test]
async fn batch_and_replay_share_project_day_accounting() {
    let _services = SERVICES.lock().await;
    let Some((storage, js, clickhouse, database)) = services().await else {
        return;
    };
    let control = Control::connect(&database).await.expect("control connects");
    control.migrate().await.expect("control migrates");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("adapters-{suffix}"), "Adapters", &Actor::Platform)
        .await
        .expect("org created");
    let (project, ch) = create_project(
        &control,
        org.id,
        &suffix,
        "adapters",
        ProjectSettings::default(),
    )
    .await;
    let start = Utc::now()
        .date_naive()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        start.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let retention = replay_retention();
    let batches = Arc::new(BatchAdapter::new(
        evaluator.clone(),
        clock.clone(),
        retention.clone(),
    ));
    let replay = Arc::new(ReplayAdapter::new(
        evaluator.clone(),
        clock.clone(),
        retention,
    ));

    // Sizes are exact before storage: an upper bound reserves ciphertext plus
    // every absent asset, so a shared stylesheet is charged once per chunk
    // until one of them stores it.
    let big = "a".repeat(300);
    let first = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let second = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let third = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let fourth = format!("s-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let chunk_one = accepted(&ch, &first, Uuid::new_v4(), start, start, &big);
    let chunk_two = accepted(&ch, &second, Uuid::new_v4(), start, start, &big);
    let chunk_three = accepted(&ch, &third, Uuid::new_v4(), start, start, "");
    let chunk_four = accepted(&ch, &fourth, Uuid::new_v4(), start, start, "");
    assert_eq!(chunk_one.dedupe.assets.len(), 1);
    assert_eq!(chunk_three.dedupe.assets.len(), 0);
    let cap_one = chunk_one.plaintext.len() as u64 + 28 + 300;
    let cap_three = chunk_three.plaintext.len() as u64 + 28;
    let cap_shared = i64::try_from(cap_one).unwrap();
    let cap_both = i64::try_from(cap_one + cap_three).unwrap();

    // Absent evidence on one day: the two adapters admit concurrently and
    // their dimensions add on the same day.
    patch(
        &control,
        project,
        ProjectSettings {
            max_events_per_day: Some(3),
            max_replay_bytes_per_day: Some(cap_shared),
            ..ProjectSettings::default()
        },
    )
    .await;
    let event_one = Uuid::new_v4();
    let batch_one = Uuid::new_v4().to_string();
    let (batch_prepared, replay_prepared) = tokio::join!(
        batches.prepare(
            project,
            batch::validated(&ch, &batch_one, event_one, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        ),
        replay.prepare(project, chunk_one.clone(), &storage),
    );
    let batch_prepared = batch_prepared.expect("batch prepares");
    let replay_prepared = replay_prepared.expect("replay prepares");
    assert_eq!(batch_prepared.decision(), Decision::Accepted);
    assert_eq!(replay_prepared.decision(), Decision::Accepted);
    evaluator.refresh(project, &ch).await.unwrap();
    let (quota, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(quota.events, Some(3));
    assert_eq!(quota.replay_bytes_stored, Some(cap_one));
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (1, cap_one)
    );

    // The tighter replay dimension rejects a second chunk while the events
    // dimension still admits its second record.
    assert_eq!(
        replay
            .prepare(project, chunk_two.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    let event_two = Uuid::new_v4();
    let batch_two = Uuid::new_v4().to_string();
    assert_eq!(
        batches
            .prepare(
                project,
                batch::validated(&ch, &batch_two, event_two, "a", start, start, 1),
                RequestFacts::default(),
                start,
                65536,
            )
            .await
            .unwrap()
            .decision(),
        Decision::Accepted
    );

    // A changed payload under a retained batch id or chunk id is a conflict in
    // both adapters, and a fresh adapter cannot revive the rejected variant.
    assert!(
        batches
            .prepare(
                project,
                batch::validated(&ch, &batch_one, event_one, "changed", start, start, 2),
                RequestFacts::default(),
                start,
                65536,
            )
            .await
            .is_err()
    );
    let changed = accepted(&ch, &first, chunk_one.chunk_id, start, start, "changed");
    assert!(replay.prepare(project, changed, &storage).await.is_err());
    assert_eq!(
        ReplayAdapter::new(evaluator.clone(), clock.clone(), replay_retention())
            .prepare(project, chunk_two.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );

    // A real PATCH raises the replay cap and the 60 s window expires. The next
    // chunk reserves the raised amount; an offline store attempt leaves it
    // ambiguous, so a fourth chunk cannot reserve the same day.
    patch(
        &control,
        project,
        ProjectSettings {
            max_events_per_day: Some(3),
            max_replay_bytes_per_day: Some(cap_both),
            ..ProjectSettings::default()
        },
    )
    .await;
    advance(&clock, 61);
    evaluator.refresh(project, &ch).await.unwrap();
    let replay_three = replay
        .prepare(project, chunk_three.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(replay_three.decision(), Decision::Accepted);
    let offline = storage_from_env("http://127.0.0.1:1".into());
    let (kek_active, kek_lookup) = kek();
    assert!(
        replay
            .store_and_publish(
                project,
                &replay_three,
                &turmeric_ingest::replay_quota::ReplaySink {
                    objects: &offline,
                    active: &kek_active,
                    lookup: &kek_lookup,
                    js: &js,
                    max_payload: 1024 * 1024,
                },
            )
            .await
            .is_err()
    );
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (2, cap_one + cap_three)
    );
    assert_eq!(
        replay
            .prepare(project, chunk_four.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    let event_three = Uuid::new_v4();
    let batch_three = Uuid::new_v4().to_string();
    let prepared_three = batches
        .prepare(
            project,
            batch::validated(&ch, &batch_three, event_three, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(prepared_three.decision(), Decision::Accepted);
    let event_four = Uuid::new_v4();
    let batch_four = Uuid::new_v4().to_string();
    assert_eq!(
        batches
            .prepare(
                project,
                batch::validated(&ch, &batch_four, event_four, "a", start, start, 1),
                RequestFacts::default(),
                start,
                65536,
            )
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );

    // Lowering both caps takes effect on the next window. Retained decisions
    // do not change and new first attempts are refused without discarding the
    // ambiguous replay residual.
    patch(
        &control,
        project,
        ProjectSettings {
            max_events_per_day: Some(0),
            max_replay_bytes_per_day: Some(0),
            ..ProjectSettings::default()
        },
    )
    .await;
    advance(&clock, 61);
    evaluator.refresh(project, &ch).await.unwrap();
    let event_five = Uuid::new_v4();
    assert_eq!(
        batches
            .prepare(
                project,
                batch::validated(
                    &ch,
                    &batch::batch_uuid(&format!("bbbbb-{suffix}")),
                    event_five,
                    "a",
                    start,
                    clock.now(),
                    1,
                ),
                RequestFacts::default(),
                clock.now(),
                65536,
            )
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    let chunk_five = accepted(&ch, &fourth, Uuid::new_v4(), start, start, "");
    assert_eq!(
        replay
            .prepare(project, chunk_five, &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    assert_eq!(
        replay
            .prepare(project, chunk_one.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Accepted
    );
    assert_eq!(
        replay
            .prepare(project, chunk_two.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    patch(
        &control,
        project,
        ProjectSettings {
            max_events_per_day: Some(3),
            max_replay_bytes_per_day: Some(cap_both),
            ..ProjectSettings::default()
        },
    )
    .await;
    advance(&clock, 61);
    evaluator.refresh(project, &ch).await.unwrap();

    // Batch publication and its real event row retire only the events
    // residual; the replay residual stays until the chunk stores.
    let stream = js.get_stream(STREAM_NAME).await.unwrap();
    batches
        .publish(project, &batch_prepared, &js, 65536, Some(&stream))
        .await
        .unwrap();
    let subject = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
    let stored = stream
        .get_last_raw_message_by_subject(&subject)
        .await
        .unwrap();
    assert_eq!(
        stored
            .headers
            .get("Nats-Msg-Id")
            .map(|value| value.as_str()),
        Some(format!("{ch}:{batch_one}:events:v2").as_str())
    );
    insert_event(
        &clickhouse,
        &ch,
        event_one,
        batch_prepared.channels().events.events[0].ts,
    )
    .await;
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (3, cap_one + cap_three)
    );

    // Real MinIO storage, real index publication and the real writer retire
    // both replay residuals at their settled ciphertext-plus-owned-assets
    // amounts.
    store_replay(&replay, project, &replay_prepared, &storage, kek(), &js).await;
    store_replay(&replay, project, &replay_three, &storage, kek(), &js).await;
    consume_index(&js, &clickhouse, &ch).await;
    consume_index(&js, &clickhouse, &ch).await;
    assert_eq!(index_rows(&clickhouse, &ch).await, 2);
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (3, cap_one + cap_three)
    );

    // A fresh adapter recovers the owned ciphertext and asset from metadata,
    // not from its own writes, and cannot exceed the retained reservation. The
    // duplicate index publication is deduplicated by its message id.
    let recovered = ReplayAdapter::new(evaluator.clone(), clock.clone(), replay_retention())
        .prepare(project, chunk_one.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(recovered.decision(), Decision::Accepted);
    assert_eq!(recovered.chunk().first_ts, start);
    store_replay(
        &ReplayAdapter::new(evaluator.clone(), clock.clone(), replay_retention()),
        project,
        &recovered,
        &storage,
        kek(),
        &js,
    )
    .await;
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(projected.replay_bytes_stored, cap_one + cap_three);

    // Unrelated durable usage, including an anonymous replay row, grows totals
    // without retiring residuals or changing decisions.
    insert_event(
        &clickhouse,
        &ch,
        Uuid::new_v4(),
        start + ChronoDuration::hours(1),
    )
    .await;
    insert_anonymous_replay_usage(&clickhouse, &ch, &day_stamp(start.date_naive()), 777).await;
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (4, cap_one + cap_three + 777)
    );
    let retried = batches
        .prepare(
            project,
            batch::validated(&ch, &batch_one, event_one, "a", start, clock.now(), 2),
            RequestFacts::default(),
            clock.now(),
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retried.decision(), batch_prepared.decision());
    assert_eq!(retried.reasons(), batch_prepared.reasons());
    assert_eq!(retried.received_at(), batch_prepared.received_at());
    assert_eq!(
        retried.channels().events.events[0].ts,
        batch_prepared.channels().events.events[0].ts
    );
    assert_eq!(
        replay
            .prepare(project, chunk_one.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Accepted
    );

    // Every settings change above was audited with the project mutation.
    let audit = control
        .list_audit(&AuditFilter {
            project: Some(project),
            ..AuditFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(
        audit
            .iter()
            .filter(|row| row.action == "project.update")
            .count(),
        4
    );
    println!(
        "quota adapters: same project/day; concurrent batch+replay accepted; replay cap rejects while events admits; retained conflicts and fresh-adapter stability; audited PATCH raise/lower/restore; offline store keeps ambiguous residual; batch PubAck+CH visible; MinIO recovery settles cap={cap_one}+{cap_three}; unrelated usage; audit=4"
    );
}

/// A replay chunk's `first_ts`, not its receipt time, selects the UTC day.
/// The day is the previous UTC day and still inside the 25 h horizon, and the
/// exact cap arithmetic proves the refresh read and retired it there.
#[tokio::test]
async fn replay_first_ts_attributes_its_own_utc_day() {
    let _services = SERVICES.lock().await;
    let Some((storage, js, clickhouse, database)) = services().await else {
        return;
    };
    let control = Control::connect(&database).await.expect("control connects");
    control.migrate().await.expect("control migrates");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("day-{suffix}"), "Day", &Actor::Platform)
        .await
        .expect("org created");
    let start = Utc::now()
        .date_naive()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc();
    let (project, ch) =
        create_project(&control, org.id, &suffix, "day", ProjectSettings::default()).await;
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        start.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let replay = ReplayAdapter::new(evaluator.clone(), clock.clone(), replay_retention());

    let old_first = start - ChronoDuration::hours(20);
    let old_second = old_first + ChronoDuration::hours(1);
    let session = |name: &str| format!("{name}-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let chunk_one = accepted(
        &ch,
        &session("old"),
        Uuid::new_v4(),
        old_first,
        start,
        &"a".repeat(300),
    );
    let chunk_two = accepted(&ch, &session("old"), Uuid::new_v4(), old_second, start, "");
    let chunk_three = accepted(&ch, &session("old"), Uuid::new_v4(), old_second, start, "");
    let cap_one = chunk_one.plaintext.len() as u64 + 28 + 300;
    let cap_two = chunk_two.plaintext.len() as u64 + 28;
    patch(
        &control,
        project,
        ProjectSettings {
            max_replay_bytes_per_day: Some(i64::try_from(cap_one + cap_two).unwrap()),
            ..ProjectSettings::default()
        },
    )
    .await;

    let first = replay
        .prepare(project, chunk_one.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (0, 0),
        "an old first_ts must not reserve against today"
    );

    store_replay(&replay, project, &first, &storage, kek(), &js).await;
    consume_index(&js, &clickhouse, &ch).await;
    evaluator.refresh(project, &ch).await.unwrap();
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (0, 0),
        "visible old-day bytes must not land on today"
    );

    // The settled first chunk exactly fills its own day's baseline. A second
    // chunk fits only because the refresh retired the first residual on that
    // old day; without the refresh it would be rejected.
    let second = replay
        .prepare(project, chunk_two.clone(), &storage)
        .await
        .unwrap();
    assert_eq!(second.decision(), Decision::Accepted);
    assert_eq!(second.chunk().first_ts, old_second);
    assert_eq!(
        replay
            .prepare(project, chunk_three.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Rejected
    );
    assert_eq!(
        replay
            .prepare(project, chunk_two.clone(), &storage)
            .await
            .unwrap()
            .decision(),
        Decision::Accepted
    );
    let (_, projected) = evaluator.projected(project, &ch).await.unwrap();
    assert_eq!(
        (projected.events, projected.replay_bytes_stored),
        (0, 0),
        "old-day residuals must stay off today's projection"
    );
    println!(
        "quota adapters: replay first_ts={} charges day {}, inside the 25 h horizon; today stays 0; exact old-day cap after evidence retirement",
        old_first.to_rfc3339(),
        old_first.date_naive()
    );
}
