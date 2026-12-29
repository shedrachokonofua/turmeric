#[path = "batch_quota_support/mod.rs"]
mod batch;
use chrono::{Duration, Utc};
use futures_util::TryStreamExt;
use serde_json::Value;
use std::sync::Arc;
use turmeric_control::{Actor, AuditFilter, Control, NewProject, ProjectPatch, ProjectSettings};
use turmeric_ingest::{batch_quota::Adapter, normalize::RequestFacts, quota::*};
use turmeric_protocol::SubjectKind;
use turmeric_store::quota::DatabaseSource;
use uuid::Uuid;

/// Migrations and the JetStream stream are shared by this binary's tests.
static SERVICES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn batch_adapter_real_settings_evidence_and_nats() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let _services = SERVICES.lock().await;
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse =
        clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();
    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").unwrap())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    turmeric_ingest::stream::ensure_stream(
        &js,
        &turmeric_ingest::stream::StreamSettings {
            replicas: 1,
            duplicate_window: std::time::Duration::from_secs(86400),
            max_age: std::time::Duration::from_secs(259200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("batch-{suffix}"), "Batch", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "batch".into(),
                name: "Batch".into(),
                ch_project_id: format!("batch-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    // The stream outlives the test; a fresh batch id keeps this run's message
    // ids out of the 24 h duplicate window of an earlier run.
    let batch = Uuid::new_v4().to_string();
    let now = Utc::now();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        now.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let adapter = Arc::new(Adapter::new(
        evaluator.clone(),
        clock.clone(),
        batch::retention(batch::DEFAULT_RETENTION),
    ));
    let settings = ProjectSettings {
        max_events_per_day: Some(1),
        ..ProjectSettings::default()
    };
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
        .unwrap();
    let id = Uuid::new_v4();
    let accepted = adapter
        .prepare(
            project,
            batch::validated(&ch, &batch, id, "a", now, now, 1),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(accepted.decision(), Decision::Accepted);
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    let reject_id = Uuid::new_v4();
    let rejected_batch = Uuid::new_v4().to_string();
    let rejected = adapter
        .prepare(
            project,
            batch::validated(&ch, &rejected_batch, reject_id, "a", now, now, 1),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(rejected.decision(), Decision::Rejected);
    assert!(
        adapter
            .publish(project, &rejected, &js, 65536, None)
            .await
            .is_err()
    );
    // A retried batch and a repacked record keep their retained logical
    // payload, so changed content is a conflict against real settings.
    assert!(
        adapter
            .prepare(
                project,
                batch::validated(&ch, &batch, id, "changed", now, now, 2),
                RequestFacts::default(),
                now,
                65536
            )
            .await
            .is_err()
    );
    assert!(
        adapter
            .prepare(
                project,
                batch::validated(&ch, &Uuid::new_v4().to_string(), id, "changed", now, now, 1),
                RequestFacts::default(),
                now,
                65536
            )
            .await
            .is_err()
    );
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
    adapter
        .publish(project, &accepted, &js, 65536, Some(&stream))
        .await
        .unwrap();
    let subject = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
    let stored = stream
        .get_last_raw_message_by_subject(&subject)
        .await
        .unwrap();
    let message_id = format!("{ch}:{batch}:events:v2");
    assert_eq!(
        stored
            .headers
            .get("Nats-Msg-Id")
            .map(|value| value.as_str()),
        Some(message_id.as_str())
    );
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 1 DAY)")
        .bind(&ch).bind(id.to_string()).bind(accepted.channels().events.events[0].ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), now64(3), now() + INTERVAL 1 DAY)")
        .bind(&ch).bind(Uuid::new_v4().to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 2);
    control
        .patch_project(
            project,
            ProjectPatch {
                settings: Some(ProjectSettings::default()),
                ..ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
    clock.0.fetch_add(
        Duration::seconds(61).num_seconds(),
        std::sync::atomic::Ordering::SeqCst,
    );
    evaluator.refresh(project, &ch).await.unwrap();
    let retry = adapter
        .prepare(
            project,
            batch::validated(&ch, &rejected_batch, reject_id, "a", now, clock.now(), 2),
            RequestFacts::default(),
            clock.now(),
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Rejected);
    let retry = adapter
        .prepare(
            project,
            batch::validated(&ch, &batch, id, "a", now, clock.now(), 2),
            RequestFacts::default(),
            clock.now(),
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), accepted.decision());
    assert_eq!(retry.reasons(), accepted.reasons());
    assert_eq!(retry.received_at(), accepted.received_at());
    assert_eq!(
        retry.channels().events.events[0].ts,
        accepted.channels().events.events[0].ts
    );
    // Exercise ordered projections through the production database source and
    // publication path, not a separately constructed evaluator variant.
    control
        .patch_project(
            project,
            ProjectPatch {
                settings: Some(ProjectSettings {
                    max_network_body_bytes_per_day: Some(0),
                    max_console_records_per_day: Some(0),
                    ..ProjectSettings::default()
                }),
                ..ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    let mut net = batch::network(
        Uuid::new_v4(),
        now,
        "https://q.test/api",
        Some("secret@example.test"),
    );
    net["request_headers"] =
        serde_json::json!({"content-type": "application/json", "authorization": "secret"});
    net["response_body"] = net["request_body"].clone();
    let mut exception = batch::error(Uuid::new_v4(), now);
    exception["kind"] = Value::String("exception".into());
    let degraded_body = batch::batch(
        &Uuid::new_v4().to_string(),
        now,
        1,
        vec![batch::event(Uuid::new_v4(), now, "kept")],
        vec![net],
        vec![batch::error(Uuid::new_v4(), now), exception],
    );
    let prepare = || {
        adapter.prepare(
            project,
            batch::validated_json(&ch, "s", now, degraded_body.clone()),
            RequestFacts::default(),
            now,
            65536,
        )
    };
    let (first, concurrent) = tokio::join!(prepare(), prepare());
    let first = first.unwrap();
    let concurrent = concurrent.unwrap();
    use turmeric_protocol::warnings::WarningReason::*;
    assert_eq!(first.reasons(), &[NetworkBodiesRemoved, ConsoleDropped]);
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels(), concurrent.channels());
    assert_eq!(first.reasons(), concurrent.reasons());
    assert_eq!(
        first.batch_id(),
        degraded_body["batch_id"].as_str().unwrap()
    );
    assert_eq!(first.received_at(), now);
    let network = &first.channels().network.records[0];
    assert!(network.request_body.is_none() && network.response_body.is_none());
    assert_eq!(network.url, "https://q.test/api");
    assert_eq!(
        network.request_headers.get("content-type").unwrap(),
        "application/json"
    );
    assert_eq!(
        network.request_headers.get("authorization").unwrap(),
        "[REDACTED:header]"
    );
    assert_eq!(first.channels().errors.records.len(), 1);
    assert_eq!(first.channels().errors.records[0].kind, "exception");
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
    adapter
        .publish(project, &first, &js, 65536, Some(&stream))
        .await
        .unwrap();
    let mut body_only = degraded_body.clone();
    body_only["batch_id"] = Value::String(Uuid::new_v4().to_string());
    body_only["events"] = serde_json::json!([]);
    body_only["errors"] = serde_json::json!([]);
    body_only["network"][0]["uuid"] = Value::String(Uuid::new_v4().to_string());
    let body_only = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, body_only),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(body_only.decision(), Decision::Accepted);
    assert_eq!(body_only.reasons(), &[NetworkBodiesRemoved]);
    adapter
        .finish(
            project,
            &body_only,
            SubjectKind::Network,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    assert!(!adapter.publishable(project, &body_only).await);
    control
        .patch_project(
            project,
            ProjectPatch {
                settings: Some(ProjectSettings {
                    max_events_per_day: Some(0),
                    ..ProjectSettings::default()
                }),
                ..ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    let retained = prepare().await.unwrap();
    assert_eq!(retained.channels(), first.channels());
    assert_eq!(retained.reasons(), first.reasons());
    let mut rejected_body = degraded_body.clone();
    rejected_body["batch_id"] = Value::String(Uuid::new_v4().to_string());
    rejected_body["events"][0]["uuid"] = Value::String(Uuid::new_v4().to_string());
    rejected_body["network"][0]["uuid"] = Value::String(Uuid::new_v4().to_string());
    rejected_body["errors"][0]["uuid"] = Value::String(Uuid::new_v4().to_string());
    rejected_body["errors"][1]["uuid"] = Value::String(Uuid::new_v4().to_string());
    let final_rejection = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, rejected_body),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(
        final_rejection.reasons(),
        &[NetworkBodiesRemoved, ConsoleDropped, EventsRejected]
    );
    assert!(!adapter.publishable(project, &final_rejection).await);
    assert!(
        adapter
            .outbound(project, &final_rejection, 65536)
            .await
            .is_err()
    );
    // Both PATCHes are audited with the project mutation.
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
    // Concurrent admission through real settings: distinct first attempts
    // reserve additively, same-batch first attempts share one decision.
    let start = clock.now();
    let concurrent = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "concurrent".into(),
                name: "Concurrent".into(),
                ch_project_id: format!("concurrent-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings {
                    max_events_per_day: Some(1),
                    ..ProjectSettings::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let concurrent_project = concurrent.project.id;
    let concurrent_ch = concurrent.project.ch_project_id;
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let adapter = adapter.clone();
        let ch = concurrent_ch.clone();
        tasks.push(tokio::spawn(async move {
            adapter
                .prepare(
                    concurrent_project,
                    batch::validated(
                        &ch,
                        &Uuid::new_v4().to_string(),
                        Uuid::new_v4(),
                        "a",
                        start,
                        start,
                        1,
                    ),
                    RequestFacts::default(),
                    start,
                    65536,
                )
                .await
                .unwrap()
                .decision()
        }));
    }
    let mut accepted_count = 0;
    for task in tasks {
        accepted_count += usize::from(task.await.unwrap() == Decision::Accepted);
    }
    assert_eq!(accepted_count, 1);
    let same = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "same".into(),
                name: "Same".into(),
                ch_project_id: format!("same-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings {
                    max_events_per_day: Some(1),
                    ..ProjectSettings::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let same_project = same.project.id;
    let same_ch = same.project.ch_project_id;
    let same_batch = Uuid::new_v4().to_string();
    let event = Uuid::new_v4();
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let adapter = adapter.clone();
        let batch = same_batch.clone();
        let ch = same_ch.clone();
        tasks.push(tokio::spawn(async move {
            adapter
                .prepare(
                    same_project,
                    batch::validated(&ch, batch.as_str(), event, "a", start, start, 1),
                    RequestFacts::default(),
                    start,
                    65536,
                )
                .await
                .unwrap()
                .decision()
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap(), Decision::Accepted);
    }
    assert_eq!(
        evaluator
            .projected(same_project, &same_ch)
            .await
            .unwrap()
            .1
            .events,
        1
    );
    println!(
        "batch adapter: PG PATCH 1 -> NULL audited twice; absent evidence residual=1; NATS PubAck; CH visible total=1; unrelated total=2; accepted/rejected retries stable; conflicts; concurrent distinct=1/4 and same-batch=1 reservation"
    );
}

#[tokio::test]
async fn batch_adapter_multichannel_publication_and_partial_outcomes() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let _services = SERVICES.lock().await;
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse =
        clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();
    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").unwrap())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    turmeric_ingest::stream::ensure_stream(
        &js,
        &turmeric_ingest::stream::StreamSettings {
            replicas: 1,
            duplicate_window: std::time::Duration::from_secs(86400),
            max_age: std::time::Duration::from_secs(259200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("multi-{suffix}"), "Multi", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "multi".into(),
                name: "Multi".into(),
                ch_project_id: format!("multi-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let multi = Uuid::new_v4().to_string();
    let now = Utc::now();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        now.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse,
        }),
        clock.clone(),
    ));
    let adapter = Adapter::new(evaluator, clock, batch::retention(batch::DEFAULT_RETENTION));
    let channels = |batch_id: &str| {
        batch::validated_json(
            &ch,
            "s",
            now,
            batch::batch(
                batch_id,
                now,
                1,
                vec![batch::event(Uuid::new_v4(), now, "a")],
                vec![batch::network(Uuid::new_v4(), now, "https://q.test/", None)],
                vec![batch::error(Uuid::new_v4(), now)],
            ),
        )
    };
    let published = adapter
        .prepare(
            project,
            channels(&multi),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(published.decision(), Decision::Accepted);
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
    adapter
        .publish(project, &published, &js, 65536, Some(&stream))
        .await
        .unwrap();
    for kind in [
        SubjectKind::Events,
        SubjectKind::Network,
        SubjectKind::Errors,
    ] {
        let subject = turmeric_protocol::ingest_subject(&ch, kind);
        let stored = stream
            .get_last_raw_message_by_subject(&subject)
            .await
            .unwrap();
        let message_id = format!("{ch}:{multi}:{}:v2", kind.as_str());
        assert_eq!(
            stored
                .headers
                .get("Nats-Msg-Id")
                .map(|value| value.as_str()),
            Some(message_id.as_str())
        );
        let payload: Value = serde_json::from_slice(&stored.payload).unwrap();
        assert_eq!(payload["batch_id"].as_str(), Some(multi.as_str()));
        assert!(payload["records"].is_array() || payload["events"].is_array());
    }
    // An isolated real server lets us inject stream routing and PubAck loss
    // without changing the shared service stream used by other test binaries.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let directory = std::env::temp_dir().join(format!("batch-nats-{suffix}"));
    let mut server = std::process::Command::new("nats-server")
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(&directory)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let result = async {
        let client = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Ok(client) = async_nats::connect(format!("127.0.0.1:{port}")).await {
                    break client;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let mut failing = async_nats::jetstream::new(client);
        failing.set_timeout(std::time::Duration::from_millis(200));
        let mut isolated = failing
            .create_stream(async_nats::jetstream::stream::Config {
                name: "FAILURES".into(),
                subjects: vec![turmeric_protocol::ingest_subject(&ch, SubjectKind::Events)],
                ..Default::default()
            })
            .await
            .unwrap();
        let partial_id = Uuid::new_v4().to_string();
        let partial = adapter
            .prepare(
                project,
                channels(&partial_id),
                RequestFacts::default(),
                now,
                65536,
            )
            .await
            .unwrap();
        // Events land, network has no stream and fails, errors are never sent.
        assert!(
            adapter
                .publish(project, &partial, &failing, 65536, None)
                .await
                .is_err()
        );
        let subject = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
        let stored = isolated
            .get_last_raw_message_by_subject(&subject)
            .await
            .unwrap();
        let payload: Value = serde_json::from_slice(&stored.payload).unwrap();
        assert_eq!(payload["batch_id"], partial_id);
        assert!(
            adapter
                .finish(
                    project,
                    &partial,
                    SubjectKind::Events,
                    Outcome::DefiniteFailure
                )
                .await
                .is_err()
        );
        assert!(
            adapter
                .finish(
                    project,
                    &partial,
                    SubjectKind::Network,
                    Outcome::DefiniteFailure
                )
                .await
                .is_err()
        );
        // The later channel is proven unattempted by serial publication.
        adapter
            .finish(
                project,
                &partial,
                SubjectKind::Errors,
                Outcome::DefiniteFailure,
            )
            .await
            .unwrap();
        assert!(!adapter.publishable(project, &partial).await);
        assert!(
            adapter
                .publish(project, &partial, &failing, 65536, None)
                .await
                .is_err()
        );
        assert_eq!(isolated.info().await.unwrap().state.messages, 1);

        failing
            .update_stream(async_nats::jetstream::stream::Config {
                name: "FAILURES".into(),
                subjects: vec![format!("turmeric.ingest.{ch}.>")],
                no_ack: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let lost_id = Uuid::new_v4().to_string();
        let lost = adapter
            .prepare(
                project,
                channels(&lost_id),
                RequestFacts::default(),
                now,
                65536,
            )
            .await
            .unwrap();
        // The lookup is disabled on a fresh stream, as the ingest process
        // does, and a `no_ack` stream still stores the channel.
        assert!(
            adapter
                .publish(project, &lost, &failing, 65536, None)
                .await
                .is_err()
        );
        let stored = isolated
            .get_last_raw_message_by_subject(&subject)
            .await
            .unwrap();
        let payload: Value = serde_json::from_slice(&stored.payload).unwrap();
        assert_eq!(payload["batch_id"], lost_id);
        assert!(adapter.publishable(project, &lost).await);
        assert!(
            adapter
                .finish(
                    project,
                    &lost,
                    SubjectKind::Events,
                    Outcome::DefiniteFailure
                )
                .await
                .is_err()
        );
        assert_eq!(isolated.info().await.unwrap().state.messages, 2);
    };
    result.await;
    server.kill().unwrap();
    server.wait().unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    println!(
        "batch adapter: actual partial submission, unattempted definite failure, and stored message with lost PubAck"
    );
}

#[tokio::test]
async fn batch_adapter_utc_reset_keeps_late_records_on_their_day() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let _services = SERVICES.lock().await;
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse =
        clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("reset-{suffix}"), "Reset", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "reset".into(),
                name: "Reset".into(),
                ch_project_id: format!("reset-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings {
                    max_events_per_day: Some(1),
                    ..ProjectSettings::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let start = (Utc::now() + Duration::days(1))
        .date_naive()
        .and_hms_opt(23, 59, 30)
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
    let adapter = Adapter::new(
        evaluator.clone(),
        clock.clone(),
        batch::retention(batch::DEFAULT_RETENTION),
    );
    let id = Uuid::new_v4();
    let late = adapter
        .prepare(
            project,
            batch::validated(&ch, &Uuid::new_v4().to_string(), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(late.decision(), Decision::Accepted);
    assert_eq!(late.channels().events.events[0].ts, start);
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 3 DAY)")
        .bind(&ch).bind(id.to_string()).bind(late.channels().events.events[0].ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    // Cross UTC midnight. A repacked retry of the late record keeps day D,
    // while fresh usage on day D+1 gets its own day's limit.
    clock.0.fetch_add(31, std::sync::atomic::Ordering::SeqCst);
    let after = clock.now();
    assert_eq!(after.date_naive(), start.date_naive() + Duration::days(1));
    let repacked = adapter
        .prepare(
            project,
            batch::validated(&ch, &Uuid::new_v4().to_string(), id, "a", after, after, 1),
            RequestFacts::default(),
            after,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(repacked.decision(), Decision::Accepted);
    assert_eq!(repacked.channels().events.events[0].ts, start);
    let fresh_id = Uuid::new_v4();
    let fresh = adapter
        .prepare(
            project,
            batch::validated(
                &ch,
                &Uuid::new_v4().to_string(),
                fresh_id,
                "a",
                after,
                after,
                1,
            ),
            RequestFacts::default(),
            after,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(fresh.decision(), Decision::Accepted);
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 3 DAY)")
        .bind(&ch).bind(fresh_id.to_string()).bind(fresh.channels().events.events[0].ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    println!(
        "batch adapter: UTC reset; retained late ts stays on day D; day D+1 admits and counts only its own event"
    );
}

/// `Published` is monotonic: a retry marks every channel it is about to
/// republish `Ambiguous`, and when its own acknowledgement is lost that mark
/// used to erase the proof of an earlier PubAck. The retry then could not tell
/// the channel was stored: with the serialization grown past a smaller cap and
/// the probe window closed (retention outlives it), the whole retry was
/// refused 413 and the batch's remaining channel was never published. The
/// proof must survive, so the retry recovers: the acknowledged channel is not
/// duplicated and the remaining channel stores once.
#[tokio::test]
async fn a_lost_later_ack_cannot_unstore_an_acknowledged_channel() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let _services = SERVICES.lock().await;
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse =
        clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();
    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").unwrap())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    turmeric_ingest::stream::ensure_stream(
        &js,
        &turmeric_ingest::stream::StreamSettings {
            replicas: 1,
            duplicate_window: std::time::Duration::from_secs(86400),
            max_age: std::time::Duration::from_secs(259200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(
            &format!("monotonic-{suffix}"),
            "Monotonic",
            &Actor::Platform,
        )
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "monotonic".into(),
                name: "Monotonic".into(),
                ch_project_id: format!("monotonic-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let now = Utc::now();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        now.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    // No probe slot is installed: this adapter serves with the window closed,
    // which is the state a retained acceptance meets once duplicate_window
    // has elapsed while retention (48 h) is still live.
    let adapter = Arc::new(Adapter::new(
        evaluator.clone(),
        clock.clone(),
        batch::retention(batch::DEFAULT_RETENTION),
    ));
    let batch_id = Uuid::new_v4().to_string();
    let mut padded = batch::event(Uuid::new_v4(), now, "$pageview");
    padded["properties"]["pad"] = Value::String("x".repeat(2000));
    // A record identity is part of the logical payload, so the retry reuses
    // the first attempt's records; only the attempt counter differs.
    let network_record = batch::network(Uuid::new_v4(), now, "https://api.example/v1", None);
    let wire = |attempt: u32| {
        batch::batch(
            &batch_id,
            now,
            attempt,
            vec![padded.clone()],
            vec![network_record.clone()],
            vec![],
        )
    };
    // The first attempt fits the default cap: events publishes and its PubAck
    // is observed; the network channel never gets that far in this scenario.
    let first = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, wire(9)),
            RequestFacts::default(),
            now,
            1_048_576,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    let events = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
    let scoped = format!("{ch}:{batch_id}:events:v2");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", scoped.as_str());
    js.publish_with_headers(
        events.clone(),
        headers,
        serde_json::to_vec(&wire(9)).unwrap().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    adapter
        .finish(project, &first, SubjectKind::Events, Outcome::Published)
        .await
        .unwrap();
    // A retry marks the channel Ambiguous before republishing it and then
    // loses its own acknowledgement.
    adapter
        .finish(project, &first, SubjectKind::Events, Outcome::Ambiguous)
        .await
        .unwrap();
    // DefiniteFailure accounting is unchanged: a publication cannot become
    // one, whether or not a later uncertainty intervened.
    assert!(
        adapter
            .finish(
                project,
                &first,
                SubjectKind::Events,
                Outcome::DefiniteFailure
            )
            .await
            .is_err()
    );
    // The retry's serialization has grown past a smaller cap while the probe
    // window is closed. The acknowledged channel must still count as stored,
    // so the retry prepares instead of refusing the whole batch.
    let retry = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, wire(10)),
            RequestFacts::default(),
            now,
            1500,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    adapter
        .publish(project, &retry, &js, 1500, None)
        .await
        .unwrap();
    let network = turmeric_protocol::ingest_subject(&ch, SubjectKind::Network);
    let count = |subject: String| {
        let js = js.clone();
        async move {
            let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
            let mut per_subject = stream.info_with_subjects(&subject).await.unwrap();
            let mut stored = 0;
            while let Some((name, count)) = per_subject.try_next().await.unwrap() {
                if name == subject {
                    stored += count;
                }
            }
            stored
        }
    };
    assert_eq!(
        count(events.clone()).await,
        1,
        "the acknowledged channel is claimed, not duplicated"
    );
    assert_eq!(
        count(network).await,
        1,
        "the remaining channel stored once on the recovery"
    );
}

/// A retry that cannot fit its channel must not claim the channel's scoped
/// id: a fitting delivery of the same batch that is still in flight would get
/// a duplicate acknowledgement, record the channel `Published`, and answer
/// success with no data stored. The scoped lookup is therefore a conditional
/// publish that stores nothing. The scenario is driven in the order that
/// matters: the grown retry prepares (and refuses its channel) while the
/// fitting delivery has not published yet, then that delivery publishes.
#[tokio::test]
async fn a_grown_retry_leaves_the_scoped_id_to_the_fitting_delivery() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let _services = SERVICES.lock().await;
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse =
        clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse, &control)
        .await
        .unwrap();
    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").unwrap())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    turmeric_ingest::stream::ensure_stream(
        &js,
        &turmeric_ingest::stream::StreamSettings {
            replicas: 1,
            duplicate_window: std::time::Duration::from_secs(86400),
            max_age: std::time::Duration::from_secs(259200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("window-{suffix}"), "Window", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "window".into(),
                name: "Window".into(),
                ch_project_id: format!("window-{suffix}"),
                origins: vec!["https://q.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let now = Utc::now();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(
        now.timestamp(),
    )));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(DatabaseSource {
            control: control.clone(),
            clickhouse: clickhouse.clone(),
        }),
        clock.clone(),
    ));
    let adapter = Arc::new(Adapter::new(
        evaluator.clone(),
        clock.clone(),
        batch::retention(batch::DEFAULT_RETENTION),
    ));
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
    let slot = Arc::new(std::sync::Mutex::new(Some(stream.clone())));
    adapter.set_legacy_probe(js.clone(), Arc::clone(&slot));
    let batch_id = Uuid::new_v4().to_string();
    let mut padded = batch::event(Uuid::new_v4(), now, "$pageview");
    padded["properties"]["pad"] = Value::String("x".repeat(2000));
    let network_record = batch::network(Uuid::new_v4(), now, "https://api.example/v1", None);
    let wire = |attempt: u32| {
        batch::batch(
            &batch_id,
            now,
            attempt,
            vec![padded.clone()],
            vec![network_record.clone()],
            vec![],
        )
    };
    // The fitting delivery: admitted, not published yet.
    let first = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, wire(9)),
            RequestFacts::default(),
            now,
            1_048_576,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    // Its retry serializes one byte more per digit of the attempt number and
    // no longer fits a smaller cap. The scoped lookup runs with the window
    // open and must find nothing without claiming the id.
    let grown = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, wire(10)),
            RequestFacts::default(),
            now,
            1500,
        )
        .await
        .unwrap();
    assert_eq!(grown.decision(), Decision::Accepted);
    assert_eq!(grown.refused(), &[SubjectKind::Events]);
    // The fitting delivery publishes after the lookup: it must store the
    // channel, not be deduplicated by a claim.
    adapter
        .publish(project, &first, &js, 1_048_576, Some(&stream))
        .await
        .unwrap();
    let events = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
    let network = turmeric_protocol::ingest_subject(&ch, SubjectKind::Network);
    assert_eq!(stored_on(&js, &events).await, 1, "the channel stored once");
    let scoped = format!("{ch}:{batch_id}:events:v2");
    assert_eq!(
        stored_id_on(&js, &events).await.as_deref(),
        Some(scoped.as_str())
    );
    // A later retry finds the recorded acknowledgement: landed, no refusal,
    // and no second data message.
    let retry = adapter
        .prepare(
            project,
            batch::validated_json(&ch, "s", now, wire(11)),
            RequestFacts::default(),
            now,
            1500,
        )
        .await
        .unwrap();
    assert!(retry.refused().is_empty());
    adapter
        .publish(project, &retry, &js, 1500, Some(&stream))
        .await
        .unwrap();
    assert_eq!(stored_on(&js, &events).await, 1, "no duplicate channel");
    assert_eq!(
        stored_on(&js, &network).await,
        1,
        "the remaining channel stored"
    );
}

async fn stored_on(js: &async_nats::jetstream::Context, subject: &str) -> usize {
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

async fn stored_id_on(js: &async_nats::jetstream::Context, subject: &str) -> Option<String> {
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream exists");
    let stored = stream
        .get_last_raw_message_by_subject(subject)
        .await
        .expect("stored message");
    stored
        .headers
        .get("Nats-Msg-Id")
        .map(|value| value.as_str().to_string())
}
