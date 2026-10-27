use std::sync::{Arc, atomic::{AtomicI64, Ordering}};
use chrono::{DateTime, Duration, Utc};
use turmeric_ingest::{batch_quota::Adapter, normalize::RequestFacts, pipeline::{self, Limits, ProjectIdentity}, quota::*};
use turmeric_protocol::SubjectKind;
use turmeric_store::usage::{DayRange, Evidence, Quota, Usage};
use uuid::Uuid;

pub struct Time(pub AtomicI64);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> { DateTime::from_timestamp(self.0.load(Ordering::SeqCst), 0).unwrap() }
}
struct Data;
impl Source for Data {
    fn settings(&self, _: Uuid) -> ReadFuture<'_, Quota> {
        Box::pin(async { Ok(Quota { events: Some(1), ..Quota::default() }) })
    }
    fn evidence<'a>(&'a self, _: &'a str, _: DayRange, _: &'a [turmeric_store::usage::Contribution]) -> ReadFuture<'a, Evidence> {
        Box::pin(async { Ok(Evidence { usage: Usage::default(), visible: vec![] }) })
    }
}

pub fn validated(project: &str, batch: &str, id: Uuid, event: &str, sent: DateTime<Utc>, received: DateTime<Utc>, attempt: u32) -> pipeline::Validated {
    let body = serde_json::to_vec(&serde_json::json!({
        "batch_id": batch, "sent_at": sent.to_rfc3339(), "attempt": attempt,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": [{"uuid": id, "event": event, "ts": sent.to_rfc3339(), "distinct_id": "a", "session_id": "s", "properties": {}}]
    })).unwrap();
    let token = turmeric_token::mint(&turmeric_token::Claims {
        kid: "k".into(), project: project.into(), origin: "https://q.test".into(), session_id: "s".into(), user: None,
        iat: received.timestamp() - 1, exp: received.timestamp() + 3600,
    }, &[7; 32]);
    pipeline::validate(&Limits { max_raw_bytes: 65536, max_decompressed_bytes: 65536, max_events_per_batch: 500, max_json_depth: 32 },
        &ProjectIdentity { project_id: project.into(), allowed_origins: vec!["https://q.test".into()] },
        &|_| Some(vec![7; 32]), pipeline::Request { token: &token, origin: "https://q.test", body: &body, gzipped: false, facts: RequestFacts::default(), received_at: received }).unwrap()
}

#[tokio::test]
async fn retained_retries_conflicts_rollover_and_outcomes() {
    let start: DateTime<Utc> = "2026-10-27T23:59:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(Data), clock.clone()));
    let adapter = Arc::new(Adapter::new(evaluator.clone(), clock.clone()));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter.prepare(project, validated("p", "b", id, "a", start, start, 1), RequestFacts::default(), start, 65536).await.unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    let rejected_id = Uuid::new_v4();
    let rejected = adapter.prepare(project, validated("p", "r", rejected_id, "a", start, start, 1), RequestFacts::default(), start, 65536).await.unwrap();
    assert_eq!(rejected.decision(), Decision::Rejected);
    assert!(adapter.outbound(project, &rejected, 65536).await.is_err());
    adapter.finish(project, &first, SubjectKind::Events, Outcome::Ambiguous).await.unwrap();
    assert!(adapter.finish(project, &first, SubjectKind::Events, Outcome::DefiniteFailure).await.is_err());
    clock.0.fetch_add(120, Ordering::SeqCst);
    evaluator.refresh(project, "p").await.unwrap();
    let now = clock.now();
    let retry = adapter.prepare(project, validated("p", "b", id, "a", start, now, 2), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(retry.channels(), first.channels());
    assert_eq!(adapter.outbound(project, &retry, 65536).await.unwrap(), adapter.outbound(project, &first, 65536).await.unwrap());
    let rejected_retry = adapter.prepare(project, validated("p", "r", rejected_id, "a", start, now, 2), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(rejected_retry.decision(), Decision::Rejected);
    assert!(adapter.prepare(project, validated("p", "b", id, "changed", start, now, 2), RequestFacts::default(), now, 65536).await.is_err());
    assert!(adapter.prepare(project, validated("p", "other", id, "changed", start, now, 2), RequestFacts::default(), now, 65536).await.is_err());
    let repacked = adapter.prepare(project, validated("p", "repacked", id, "a", start, now, 2), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(repacked.channels().events.events[0].ts, start);
    let fresh = adapter.prepare(project, validated("p", "fresh", Uuid::new_v4(), "a", now, now, 1), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(fresh.decision(), Decision::Accepted);
    adapter.finish(project, &fresh, SubjectKind::Events, Outcome::DefiniteFailure).await.unwrap();
    assert!(!adapter.publishable(project, &fresh).await);
    assert!(adapter.outbound(project, &fresh, 65536).await.is_err());
    assert!(adapter.publishable(project, &first).await);
    clock.0.fetch_add(Duration::hours(49).num_seconds(), Ordering::SeqCst);
    let now = clock.now();
    let expired = adapter.prepare(project, validated("p", "b", id, "changed", now, now, 1), RequestFacts::default(), now, 65536).await.unwrap();
    assert_eq!(expired.decision(), Decision::Accepted);
}

#[tokio::test]
async fn concurrent_batches_reserve_additively() {
    let start = Utc::now();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(Data), clock.clone()));
    let adapter = Arc::new(Adapter::new(evaluator, clock));
    let project = Uuid::new_v4();
    let mut tasks = Vec::new();
    for _ in 0..10 {
        let adapter = adapter.clone();
        tasks.push(tokio::spawn(async move {
            adapter.prepare(project, validated("p", &Uuid::new_v4().to_string(), Uuid::new_v4(), "a", start, start, 1), RequestFacts::default(), start, 65536).await.unwrap().decision()
        }));
    }
    let mut accepted = 0;
    for task in tasks { accepted += usize::from(task.await.unwrap() == Decision::Accepted); }
    assert_eq!(accepted, 1);
}
