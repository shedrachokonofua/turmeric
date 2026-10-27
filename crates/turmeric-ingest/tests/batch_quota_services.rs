#[path = "batch_quota.rs"]
mod batch;
use chrono::{Duration, Utc};
use serde_json::Value;
use std::sync::Arc;
use turmeric_control::{Actor, AuditFilter, Control, NewProject, ProjectPatch, ProjectSettings};
use turmeric_ingest::{batch_quota::Adapter, normalize::RequestFacts, quota::*};
use turmeric_protocol::SubjectKind;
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
    turmeric_store::migrate(&clickhouse).await.unwrap();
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
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&suffix, "Batch", &Actor::Platform)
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
    let batch = format!("b-{suffix}");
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
    let adapter = Arc::new(Adapter::new(evaluator.clone(), clock.clone()));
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
    let rejected = adapter
        .prepare(
            project,
            batch::validated(&ch, "r", reject_id, "a", now, now, 1),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(rejected.decision(), Decision::Rejected);
    assert!(
        adapter
            .publish(project, &rejected, &js, 65536)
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
                batch::validated(&ch, "repacked", id, "changed", now, now, 1),
                RequestFacts::default(),
                now,
                65536
            )
            .await
            .is_err()
    );
    adapter
        .publish(project, &accepted, &js, 65536)
        .await
        .unwrap();
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
    let subject = turmeric_protocol::ingest_subject(&ch, SubjectKind::Events);
    let stored = stream
        .get_last_raw_message_by_subject(&subject)
        .await
        .unwrap();
    let message_id = format!("{batch}:events");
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
            batch::validated(&ch, "r", reject_id, "a", now, clock.now(), 2),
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
    assert_eq!(retry.channels(), accepted.channels());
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
        2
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
    let event = Uuid::new_v4();
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let adapter = adapter.clone();
        let ch = same_ch.clone();
        tasks.push(tokio::spawn(async move {
            adapter
                .prepare(
                    same_project,
                    batch::validated(&ch, "same", event, "a", start, start, 1),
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
    turmeric_store::migrate(&clickhouse).await.unwrap();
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
        },
    )
    .await
    .unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&suffix, "Multi", &Actor::Platform)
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
    let multi = format!("multi-{suffix}");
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
    let adapter = Adapter::new(evaluator, clock);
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
    adapter
        .publish(project, &published, &js, 65536)
        .await
        .unwrap();
    let stream = js.get_stream(turmeric_protocol::STREAM_NAME).await.unwrap();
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
        let message_id = format!("{multi}:{}", kind.as_str());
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
    // Channels report independently: an uncertain network attempt keeps its
    // usage publishable, while a definite failure on one channel blocks the
    // whole retained batch and never publishes the other channels again.
    let partial = adapter
        .prepare(
            project,
            channels("partial"),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(partial.decision(), Decision::Accepted);
    assert_eq!(
        adapter
            .outbound(project, &partial, 65536)
            .await
            .unwrap()
            .len(),
        3
    );
    adapter
        .finish(project, &partial, SubjectKind::Network, Outcome::Ambiguous)
        .await
        .unwrap();
    assert!(adapter.publishable(project, &partial).await);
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
            .publish(project, &partial, &js, 65536)
            .await
            .is_err()
    );
    println!(
        "batch adapter: multichannel NATS PubAck per subject; partial channel outcomes; definite failure blocks republish"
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
    turmeric_store::migrate(&clickhouse).await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&suffix, "Reset", &Actor::Platform)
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
    let adapter = Adapter::new(evaluator.clone(), clock.clone());
    let id = Uuid::new_v4();
    let late = adapter
        .prepare(
            project,
            batch::validated(&ch, "late", id, "a", start, start, 1),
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
            batch::validated(&ch, "repacked", id, "a", after, after, 1),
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
            batch::validated(&ch, "fresh", fresh_id, "a", after, after, 1),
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
