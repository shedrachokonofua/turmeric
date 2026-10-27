#[path = "batch_quota.rs"]
mod batch;
use std::sync::Arc;
use chrono::{Duration, Utc};
use turmeric_control::{Actor, Control, NewProject, ProjectPatch, ProjectSettings};
use turmeric_ingest::{batch_quota::Adapter, normalize::RequestFacts, quota::*};
use turmeric_protocol::SubjectKind;
use uuid::Uuid;

#[tokio::test]
async fn batch_adapter_real_settings_evidence_and_nats() {
    let Ok(url) = std::env::var("TURMERIC_DATABASE_URL") else {
        assert_ne!(std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(), Ok("1"));
        return;
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let clickhouse = clickhouse::Client::default().with_url(std::env::var("TURMERIC_CLICKHOUSE_URL").unwrap());
    turmeric_store::migrate(&clickhouse).await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control.create_org(&suffix, "Batch", &Actor::Platform).await.unwrap();
    let created = control.create_project(NewProject { org_id: org.id, slug: "batch".into(), name: "Batch".into(), ch_project_id: format!("batch-{suffix}"), origins: vec!["https://q.test".into()], settings: ProjectSettings::default() }, &Actor::Platform).await.unwrap();
    let project = created.project.id;
    let ch = created.project.ch_project_id;
    let now = Utc::now();
    let clock = Arc::new(batch::Time(std::sync::atomic::AtomicI64::new(now.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(DatabaseSource { control: control.clone(), clickhouse: clickhouse.clone() }), clock.clone()));
    let adapter = Adapter::new(evaluator.clone(), clock.clone());
    let settings = ProjectSettings { max_events_per_day: Some(1), ..ProjectSettings::default() };
    control.patch_project(project, ProjectPatch { settings: Some(settings), ..ProjectPatch::default() }, &Actor::Platform).await.unwrap();
    let id = Uuid::new_v4();
    let accepted = adapter.prepare(project, batch::validated(&ch, "b", id, "a", now, now, 1), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(accepted.decision, Decision::Accepted);
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    let reject_id = Uuid::new_v4();
    let rejected = adapter.prepare(project, batch::validated(&ch, "r", reject_id, "a", now, now, 1), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(rejected.decision, Decision::Rejected);
    let client = async_nats::connect(std::env::var("TURMERIC_NATS_URL").unwrap()).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let stream = turmeric_ingest::stream::ensure_stream(&js, &turmeric_ingest::stream::StreamSettings {
        replicas: 1,
        duplicate_window: std::time::Duration::from_secs(86400),
        max_age: std::time::Duration::from_secs(259200),
    }).await.unwrap();
    drop(stream);
    adapter.finish(project, &accepted, SubjectKind::Events, Outcome::Ambiguous).await.unwrap();
    for message in accepted.outbound(65536).unwrap() {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, message.msg_id.as_str());
        js.publish_with_headers(format!("turmeric.ingest.{ch}.events"), headers, message.payload.into()).await.unwrap().await.unwrap();
    }
    adapter.finish(project, &accepted, SubjectKind::Events, Outcome::Published).await.unwrap();
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), toDateTime64(?, 3, 'UTC'), now() + INTERVAL 1 DAY)")
        .bind(&ch).bind(id.to_string()).bind(accepted.channels.events.events[0].ts.format("%Y-%m-%d %H:%M:%S%.3f").to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 1);
    clickhouse.query("INSERT INTO turmeric.events (project_id, uuid, ts, expire_at) VALUES (?, toUUID(?), now64(3), now() + INTERVAL 1 DAY)")
        .bind(&ch).bind(Uuid::new_v4().to_string()).execute().await.unwrap();
    evaluator.refresh(project, &ch).await.unwrap();
    assert_eq!(evaluator.projected(project, &ch).await.unwrap().1.events, 2);
    control.patch_project(project, ProjectPatch { settings: Some(ProjectSettings::default()), ..ProjectPatch::default() }, &Actor::Platform).await.unwrap();
    clock.0.fetch_add(Duration::seconds(61).num_seconds(), std::sync::atomic::Ordering::SeqCst);
    evaluator.refresh(project, &ch).await.unwrap();
    let retry = adapter.prepare(project, batch::validated(&ch, "r", reject_id, "a", now, clock.now(), 2), RequestFacts::default(), clock.now(), 65536).await.unwrap();
    assert_eq!(retry.decision, Decision::Rejected);
    let retry = adapter.prepare(project, batch::validated(&ch, "b", id, "a", now, clock.now(), 2), RequestFacts::default(), clock.now(), 65536).await.unwrap();
    assert_eq!(retry.channels, accepted.channels);
    println!("batch adapter: PG PATCH 1 -> NULL; absent evidence residual=1; NATS PubAck; CH visible total=1; unrelated total=2; accepted/rejected retries stable");
}
