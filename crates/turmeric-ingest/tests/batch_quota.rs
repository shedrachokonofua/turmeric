use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use turmeric_ingest::{
    batch_quota::Adapter,
    normalize::RequestFacts,
    pipeline::{self, Limits, ProjectIdentity},
    quota::*,
    replay::AcceptedChunk,
    replay_quota::{Adapter as ReplayAdapter, Head, HeadFuture},
    retention::Retention,
};
use turmeric_protocol::SubjectKind;
use turmeric_protocol::usage::{Contribution, DayRange, Evidence, Quota, Usage};
use uuid::Uuid;

/// The default `[ingest] quota_retention_bytes`, isolated per test.
pub fn retention(capacity: usize) -> Arc<Retention> {
    Arc::new(Retention::new(
        capacity,
        turmeric_telemetry::Metrics::in_memory(),
    ))
}

pub const DEFAULT_RETENTION: usize = 64 * 1024 * 1024;

pub struct Time(pub AtomicI64);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(self.0.load(Ordering::SeqCst), 0).unwrap()
    }
}

pub struct Data(pub Quota);
impl Source for Data {
    fn settings(&self, _: Uuid) -> ReadFuture<'_, Quota> {
        let quota = self.0;
        Box::pin(async move { Ok(quota) })
    }
    fn evidence<'a>(
        &'a self,
        _: &'a str,
        _: DayRange,
        _: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(async {
            Ok(Evidence {
                usage: Usage::default(),
                visible: vec![],
            })
        })
    }
}

pub fn events_limited() -> Data {
    Data(Quota {
        events: Some(1),
        ..Quota::default()
    })
}

pub fn validated_json(
    project: &str,
    session: &str,
    received: DateTime<Utc>,
    body: Value,
) -> pipeline::Validated {
    let body = serde_json::to_vec(&body).unwrap();
    let token = turmeric_token::mint(
        &turmeric_token::Claims {
            kid: "k".into(),
            project: project.into(),
            origin: "https://q.test".into(),
            session_id: session.into(),
            user: None,
            iat: received.timestamp() - 1,
            exp: received.timestamp() + 3600,
        },
        &[7; 32],
    );
    pipeline::validate(
        &Limits {
            max_raw_bytes: 65536,
            max_decompressed_bytes: 65536,
            max_events_per_batch: 500,
            max_json_depth: 32,
        },
        &ProjectIdentity {
            project_id: project.into(),
            allowed_origins: vec!["https://q.test".into()],
        },
        &|_| Some(vec![7; 32]),
        pipeline::Request {
            token: &token,
            origin: "https://q.test",
            body: &body,
            gzipped: false,
            facts: RequestFacts::default(),
            received_at: received,
        },
    )
    .unwrap()
}

pub fn event(id: Uuid, ts: DateTime<Utc>, name: &str) -> Value {
    json!({
        "uuid": id, "event": name, "ts": ts.to_rfc3339(), "distinct_id": "a",
        "session_id": "s", "properties": {}
    })
}

pub fn network(id: Uuid, ts: DateTime<Utc>, url: &str, body: Option<&str>) -> Value {
    json!({
        "uuid": id, "ts": ts.to_rfc3339(), "session_id": "s", "distinct_id": "a",
        "method": "GET", "url": url, "status": 200, "initiator": "fetch",
        "start": 0.0, "duration": 1.0,
        "timing": {"dns": null, "connect": null, "tls": null, "request": null, "response": null},
        "request_headers": {}, "response_headers": {},
        "request_body": body.map(|body| json!({
            "body": body, "truncated": false, "original_size": body.len()
        })),
        "response_body": null, "trace_id": null, "span_id": null, "error": null
    })
}

pub fn error(id: Uuid, ts: DateTime<Utc>) -> Value {
    json!({
        "uuid": id, "ts": ts.to_rfc3339(), "session_id": "s", "distinct_id": "a",
        "kind": "console", "level": "log", "count": 1, "message": "hello",
        "type": "", "stack": [], "args": [], "url": "https://q.test/app.js",
        "release": "1"
    })
}

pub fn batch(
    batch: &str,
    sent: DateTime<Utc>,
    attempt: u32,
    events: Vec<Value>,
    network: Vec<Value>,
    errors: Vec<Value>,
) -> Value {
    json!({
        "batch_id": batch, "sent_at": sent.to_rfc3339(), "attempt": attempt,
        "sdk": {"name": "turmeric-js", "version": "0.1.0"},
        "events": events, "network": network, "errors": errors
    })
}

/// Wire batch ids must be UUIDs, so a test label maps to the UUIDv5 of its
/// bytes: the same label keeps one batch identity across retries and different
/// labels differ. Services tests build run-unique ids instead.
pub fn batch_uuid(label: &str) -> String {
    Uuid::new_v5(&Uuid::nil(), label.as_bytes()).to_string()
}

pub fn validated(
    project: &str,
    batch_id: &str,
    id: Uuid,
    name: &str,
    sent: DateTime<Utc>,
    received: DateTime<Utc>,
    attempt: u32,
) -> pipeline::Validated {
    validated_json(
        project,
        "s",
        received,
        batch(
            batch_id,
            sent,
            attempt,
            vec![event(id, sent, name)],
            vec![],
            vec![],
        ),
    )
}

/// Sent and receipt time differ, so the receipt-time skew correction is
/// attempt-dependent while the logical fingerprint is not.
pub fn validated_wire(
    project: &str,
    batch_id: &str,
    id: Uuid,
    name: &str,
    times: [DateTime<Utc>; 3],
    attempt: u32,
) -> pipeline::Validated {
    let [wire_ts, sent, received] = times;
    validated_json(
        project,
        "s",
        received,
        batch(
            &batch_uuid(batch_id),
            sent,
            attempt,
            vec![event(id, wire_ts, name)],
            vec![],
            vec![],
        ),
    )
}

#[tokio::test]
async fn retained_retries_conflicts_rollover_and_outcomes() {
    let start: DateTime<Utc> = "2026-10-27T23:59:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Arc::new(Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    let rejected_id = Uuid::new_v4();
    let rejected = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("r"), rejected_id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(rejected.decision(), Decision::Rejected);
    assert!(adapter.outbound(project, &rejected, 65536).await.is_err());
    adapter
        .finish(project, &first, SubjectKind::Events, Outcome::Ambiguous)
        .await
        .unwrap();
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
    clock.0.fetch_add(120, Ordering::SeqCst);
    evaluator.refresh(project, "p").await.unwrap();
    let now = clock.now();
    let retry = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, now, 2),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    // The retry re-normalizes its own attempt and body; the retained
    // decision, reasons, receipt time and record timestamp stay unchanged.
    assert_eq!(retry.decision(), first.decision());
    assert_eq!(retry.reasons(), first.reasons());
    assert_eq!(retry.received_at(), first.received_at());
    assert_eq!(
        retry.channels().events.events[0].ts,
        first.channels().events.events[0].ts
    );
    assert_eq!(
        retry.channels().events.events[0].properties["$delivery_attempt"],
        json!(2)
    );
    let first_out = adapter.outbound(project, &first, 65536).await.unwrap();
    let retry_out = adapter.outbound(project, &retry, 65536).await.unwrap();
    assert_eq!(retry_out.len(), first_out.len());
    assert!(
        retry_out
            .iter()
            .zip(&first_out)
            .all(|(retry, first)| retry.kind == first.kind && retry.msg_id == first.msg_id)
    );
    let rejected_retry = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("r"), rejected_id, "a", start, now, 2),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(rejected_retry.decision(), Decision::Rejected);
    assert!(
        adapter
            .prepare(
                project,
                validated("p", &batch_uuid("b"), id, "changed", start, now, 2),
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
                validated("p", &batch_uuid("other"), id, "changed", start, now, 2),
                RequestFacts::default(),
                now,
                65536
            )
            .await
            .is_err()
    );
    let repacked = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("repacked"), id, "a", start, now, 2),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(repacked.channels().events.events[0].ts, start);
    let fresh_id = Uuid::new_v4();
    let fresh = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("fresh"), fresh_id, "a", now, now, 1),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(fresh.decision(), Decision::Accepted);
    adapter
        .finish(
            project,
            &fresh,
            SubjectKind::Events,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    assert!(!adapter.publishable(project, &fresh).await);
    assert!(adapter.outbound(project, &fresh, 65536).await.is_err());
    assert!(adapter.publishable(project, &first).await);
    clock
        .0
        .fetch_add(Duration::hours(49).num_seconds(), Ordering::SeqCst);
    let now = clock.now();
    let expired = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "changed", now, now, 1),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(expired.decision(), Decision::Accepted);
}

#[tokio::test]
async fn attempts_and_receipt_skew_keep_one_logical_identity() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let adapter = Arc::new(Adapter::new(
        Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone())),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    // Retry two hours later: a new attempt, a new `sent_at`, a new receipt
    // time and a new skew correction, but the same logical event.
    clock.0.fetch_add(2 * 3600, Ordering::SeqCst);
    let sent = clock.now();
    let retry = adapter
        .prepare(
            project,
            validated_wire("p", "b", id, "a", [start, sent, sent], 7),
            RequestFacts::default(),
            sent,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    // The retry's own attempt and receipt time are re-normalized, while the
    // retained record timestamp still names the first charge day.
    assert_eq!(
        retry.channels().events.events[0].properties["$delivery_attempt"],
        json!(7)
    );
    assert_eq!(
        retry.channels().events.events[0].ts,
        first.channels().events.events[0].ts
    );
}

#[tokio::test]
async fn request_enrichment_is_not_part_of_the_logical_identity() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let adapter = Adapter::new(
        Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone())),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    );
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let chrome = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts {
                user_agent: Some(chrome),
                country: Some("CH"),
            },
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(
        first.channels().events.events[0].properties["$browser"],
        "Chrome"
    );
    // Another request's User-Agent and geo header are enrichment, not payload:
    // the retry re-applies this attempt's enrichment, while the retained
    // decision, charges and timestamp stay.
    let retry = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 2),
            RequestFacts {
                user_agent: Some(
                    "Mozilla/5.0 (X11; Linux x86_64; rv:120.0) Gecko/20100101 Firefox/120.0",
                ),
                country: None,
            },
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(
        retry.channels().events.events[0].properties["$browser"],
        "Firefox"
    );
    assert!(
        retry.channels().events.events[0]
            .properties
            .get("$country")
            .is_none()
    );
    assert_eq!(retry.channels().events.events[0].ts, start);
}

#[tokio::test]
async fn an_unpublishable_channel_size_refuses_before_reserving() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    );
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    assert!(
        adapter
            .prepare(
                project,
                validated("p", &batch_uuid("too-big"), id, "a", start, start, 1),
                RequestFacts::default(),
                start,
                1
            )
            .await
            .is_err()
    );
    assert_eq!(evaluator.projected(project, "p").await.unwrap().1.events, 0);
    let admitted = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("fits"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(admitted.decision(), Decision::Accepted);
}

#[tokio::test]
async fn retained_record_identity_keeps_its_day_through_day_plus_two() {
    let start: DateTime<Utc> = "2026-10-27T00:30:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Arc::new(Adapter::new(
        evaluator,
        clock.clone(),
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels().events.events[0].ts, start);
    // Late on day + 2 the record identity is still retained, so a repacked
    // retry with a fresh client timestamp keeps the original charge day.
    clock.0.fetch_add(70 * 3600 + 1800, Ordering::SeqCst);
    let late = clock.now();
    assert_eq!(late.date_naive().to_string(), "2026-10-29");
    let repacked = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("repacked"), id, "a", late, late, 1),
            RequestFacts::default(),
            late,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(repacked.decision(), Decision::Accepted);
    assert_eq!(repacked.channels().events.events[0].ts, start);
    // From day + 3 the identity is re-evaluated against durable usage under
    // the new day, which the evaluator pruned its reservations for.
    clock.0.fetch_add(3601, Ordering::SeqCst);
    let after = clock.now();
    assert_eq!(after.date_naive().to_string(), "2026-10-30");
    let fresh = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("after"), id, "a", after, after, 1),
            RequestFacts::default(),
            after,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(fresh.decision(), Decision::Accepted);
    assert_eq!(fresh.channels().events.events[0].ts, after);
}

#[tokio::test]
async fn network_body_projection_and_redaction_keep_one_identity() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let adapter = Arc::new(Adapter::new(
        Arc::new(Evaluator::new(
            Arc::new(Data(Quota {
                network_body_bytes: Some(0),
                ..Quota::default()
            })),
            clock.clone(),
        )),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let full = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                start,
                batch(
                    &batch_uuid("full"),
                    start,
                    1,
                    vec![],
                    vec![network(
                        id,
                        start,
                        "https://q.test/api?access_token=one",
                        Some("hello"),
                    )],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(full.decision(), Decision::Accepted);
    assert_eq!(
        full.reasons(),
        &[turmeric_protocol::warnings::WarningReason::NetworkBodiesRemoved]
    );
    assert!(full.channels().network.records[0].request_body.is_none());
    // Body-free repacking and a different redacted secret keep one identity.
    let stripped = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                start,
                batch(
                    &batch_uuid("stripped"),
                    start,
                    1,
                    vec![],
                    vec![network(
                        id,
                        start,
                        "https://q.test/api?access_token=two",
                        None,
                    )],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(stripped.decision(), Decision::Accepted);
    assert_eq!(stripped.channels().network.records[0].ts, start);
    // A changed path is a changed record payload, not a retry.
    assert!(
        adapter
            .prepare(
                project,
                validated_json(
                    "p",
                    "s",
                    start,
                    batch(
                        &batch_uuid("changed"),
                        start,
                        1,
                        vec![],
                        vec![network(
                            id,
                            start,
                            "https://q.test/other?access_token=one",
                            None
                        )],
                        vec![],
                    ),
                ),
                RequestFacts::default(),
                start,
                65536,
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn concurrent_first_retries_share_one_decision() {
    let start = Utc::now();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Arc::new(Adapter::new(
        evaluator.clone(),
        clock,
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let adapter = adapter.clone();
        tasks.push(tokio::spawn(async move {
            adapter
                .prepare(
                    project,
                    validated("p", &batch_uuid("same"), id, "a", start, start, 1),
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
    assert_eq!(evaluator.projected(project, "p").await.unwrap().1.events, 1);
}

/// `parse_str` folds hyphenated, 32-hex, braced and URN spellings into one
/// UUID. Quota must key on that form: a second spelling is the same request,
/// not a second reservation.
#[tokio::test]
async fn equivalent_uuid_spellings_are_one_batch() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator.clone(), clock, retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let canonical = "6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14";
    let first = adapter
        .prepare(
            project,
            validated("p", canonical, id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.batch_id(), canonical);
    for spelling in [
        "6F1C3A9E-2B7D-4C1A-8E5F-0D9A7B3C2E14",
        "6f1c3a9e2b7d4c1a8e5f0d9a7b3c2e14",
        "{6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14}",
        "urn:uuid:6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14",
    ] {
        let retry = adapter
            .prepare(
                project,
                validated("p", spelling, id, "a", start, start, 2),
                RequestFacts::default(),
                start,
                65536,
            )
            .await
            .unwrap();
        // A retry re-normalizes its own attempt, so the payloads differ
        // there. The batch identity, the decision and the reservation do not.
        assert_eq!(retry.batch_id(), canonical, "{spelling}");
        assert_eq!(retry.decision(), Decision::Accepted, "{spelling}");
        assert_eq!(retry.channels().events.events.len(), 1, "{spelling}");
    }
    assert_eq!(evaluator.projected(project, "p").await.unwrap().1.events, 1);
}

#[tokio::test]
async fn channel_outcomes_are_independent_and_terminal_failures_block() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let adapter = Arc::new(Adapter::new(
        Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone())),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    ));
    let project = Uuid::new_v4();
    let prepare = |batch_id: &str| {
        validated_json(
            "p",
            "s",
            start,
            batch(
                &batch_uuid(batch_id),
                start,
                1,
                vec![event(Uuid::new_v4(), start, "a")],
                vec![network(Uuid::new_v4(), start, "https://q.test/", None)],
                vec![error(Uuid::new_v4(), start)],
            ),
        )
    };
    let batch = adapter
        .prepare(
            project,
            prepare(&batch_uuid("b")),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(batch.decision(), Decision::Accepted);
    let kinds = adapter
        .outbound(project, &batch, 65536)
        .await
        .unwrap()
        .into_iter()
        .map(|message| message.kind)
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        vec![
            SubjectKind::Events,
            SubjectKind::Network,
            SubjectKind::Errors
        ]
    );
    adapter
        .finish(project, &batch, SubjectKind::Network, Outcome::Published)
        .await
        .unwrap();
    adapter
        .finish(project, &batch, SubjectKind::Errors, Outcome::Ambiguous)
        .await
        .unwrap();
    adapter
        .finish(
            project,
            &batch,
            SubjectKind::Events,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    assert!(!adapter.publishable(project, &batch).await);
    assert!(adapter.outbound(project, &batch, 65536).await.is_err());
    assert!(
        adapter
            .finish(project, &batch, SubjectKind::Events, Outcome::Published)
            .await
            .is_err()
    );
    // A definite failure releases the retained residual, so a new request on
    // the same day is admitted again; its own channels still fail closed.
    let other = adapter
        .prepare(
            project,
            prepare(&batch_uuid("other")),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(other.decision(), Decision::Accepted);
    adapter
        .finish(
            project,
            &other,
            SubjectKind::Network,
            Outcome::DefiniteFailure,
        )
        .await
        .unwrap();
    adapter
        .finish(project, &other, SubjectKind::Events, Outcome::Published)
        .await
        .unwrap();
    adapter
        .finish(project, &other, SubjectKind::Errors, Outcome::Published)
        .await
        .unwrap();
    assert!(!adapter.publishable(project, &other).await);
}

#[tokio::test]
async fn retained_retry_survives_normalization_horizon() {
    let now = Utc::now();
    let clock = Arc::new(Time(AtomicI64::new(now.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    for name in ["accepted", "rejected"] {
        let mut body = batch(
            &batch_uuid(name),
            now,
            1,
            vec![event(Uuid::new_v4(), now - Duration::hours(2), "a")],
            vec![network(
                Uuid::new_v4(),
                now - Duration::hours(2),
                "https://q.test/",
                None,
            )],
            vec![error(Uuid::new_v4(), now - Duration::hours(2))],
        );
        let first = adapter
            .prepare(
                project,
                validated_json("p", "s", now, body.clone()),
                RequestFacts::default(),
                now,
                65536,
            )
            .await
            .unwrap();
        let retry_at = now + Duration::hours(23) + Duration::seconds(1);
        clock.0.store(retry_at.timestamp(), Ordering::SeqCst);
        body["sent_at"] = json!(retry_at.to_rfc3339());
        body["attempt"] = json!(2);
        let retry = adapter
            .prepare(
                project,
                validated_json("p", "s", retry_at, body.clone()),
                RequestFacts::default(),
                retry_at,
                65536,
            )
            .await
            .unwrap();
        assert_eq!(retry.decision(), first.decision());
        // Every record survives the retry even though its retained time is
        // now older than the first-delivery horizon.
        assert_eq!(
            retry.channels().events.events.len(),
            first.channels().events.events.len()
        );
        assert_eq!(
            retry.channels().events.events[0].ts,
            first.channels().events.events[0].ts
        );
        assert_eq!(
            retry.channels().network.records[0].ts,
            first.channels().network.records[0].ts
        );
        // A rejected variant has already dropped its console record, so both
        // sides are empty there and both carry the exception otherwise.
        assert_eq!(
            retry
                .channels()
                .errors
                .records
                .iter()
                .map(|record| (record.uuid, record.ts))
                .collect::<Vec<_>>(),
            first
                .channels()
                .errors
                .records
                .iter()
                .map(|record| (record.uuid, record.ts))
                .collect::<Vec<_>>()
        );
        body["events"][0]["event"] = json!("changed");
        assert!(
            adapter
                .prepare(
                    project,
                    validated_json("p", "s", retry_at, body),
                    RequestFacts::default(),
                    retry_at,
                    65536
                )
                .await
                .is_err()
        );
        clock.0.store(now.timestamp(), Ordering::SeqCst);
    }
}

#[tokio::test]
async fn repacked_network_at_exact_cap_reuses_reservation() {
    let now: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(now.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(5),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let adapter = Adapter::new(evaluator.clone(), clock, retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    for (name, mixed) in [("first", false), ("repacked", false), ("mixed", true)] {
        let mut records = vec![network(id, now, "https://q.test/api", Some("hello"))];
        if mixed {
            records.push(network(
                Uuid::new_v4(),
                now,
                "https://q.test/new",
                Some("world"),
            ));
        }
        let prepared = adapter
            .prepare(
                project,
                validated_json(
                    "p",
                    "s",
                    now,
                    batch(&batch_uuid(name), now, 1, vec![], records, vec![]),
                ),
                RequestFacts::default(),
                now,
                65536,
            )
            .await
            .unwrap();
        assert_eq!(prepared.decision(), Decision::Accepted);
        assert_eq!(
            prepared.channels().network.records[0]
                .request_body
                .as_ref()
                .unwrap()
                .body
                .as_deref(),
            Some("hello")
        );
        if mixed {
            assert!(
                prepared.channels().network.records[1]
                    .request_body
                    .is_none()
            );
            assert_eq!(
                prepared.reasons(),
                &[turmeric_protocol::warnings::WarningReason::NetworkBodiesRemoved]
            );
        } else {
            assert!(prepared.reasons().is_empty());
        }
        assert_eq!(
            evaluator
                .projected(project, "p")
                .await
                .unwrap()
                .1
                .network_body_bytes,
            5
        );
    }
}

#[tokio::test]
async fn matching_retries_reapply_the_retained_degraded_projection() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(0),
            console_records: Some(0),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let event_id = Uuid::new_v4();
    let network_id = Uuid::new_v4();
    let console_id = Uuid::new_v4();
    let exception_id = Uuid::new_v4();
    let mut exception = error(exception_id, start);
    exception["kind"] = json!("exception");
    let degraded = |attempt: u32| {
        validated_json(
            "p",
            "s",
            start,
            batch(
                &batch_uuid("degraded"),
                start,
                attempt,
                vec![event(event_id, start, "a")],
                vec![network(
                    network_id,
                    start,
                    "https://q.test/api",
                    Some("hello"),
                )],
                vec![error(console_id, start), exception.clone()],
            ),
        )
    };
    let first = adapter
        .prepare(project, degraded(1), RequestFacts::default(), start, 65536)
        .await
        .unwrap();
    use turmeric_protocol::warnings::WarningReason::*;
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.reasons(), &[NetworkBodiesRemoved, ConsoleDropped]);
    assert!(first.channels().network.records[0].request_body.is_none());
    assert_eq!(first.channels().errors.records.len(), 1);
    assert_eq!(first.channels().errors.records[0].uuid, exception_id);
    // The retry carries bodies and the console record again. Re-normalizing
    // must re-apply the retained projection: those records and bodies stay
    // out, the retained timestamp and reasons stay.
    clock.0.fetch_add(120, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(project, degraded(2), RequestFacts::default(), now, 65536)
        .await
        .unwrap();
    assert_eq!(retry.decision(), first.decision());
    assert_eq!(retry.reasons(), first.reasons());
    assert_eq!(retry.received_at(), first.received_at());
    assert!(retry.channels().network.records[0].request_body.is_none());
    assert_eq!(retry.channels().errors.records.len(), 1);
    assert_eq!(retry.channels().errors.records[0].uuid, exception_id);
    assert_eq!(
        retry.channels().network.records[0].ts,
        first.channels().network.records[0].ts
    );
}

#[tokio::test]
async fn a_request_decision_expires_at_48_hours() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    // One second before the boundary the retained projection still refuses a
    // batch that adds a logical contribution.
    clock.0.fetch_add(48 * 3600 - 1, Ordering::SeqCst);
    let last = clock.now();
    assert!(
        adapter
            .prepare(
                project,
                validated_json(
                    "p",
                    "s",
                    last,
                    batch(
                        &batch_uuid("b"),
                        last,
                        2,
                        vec![event(id, start, "a"), event(Uuid::new_v4(), last, "b")],
                        vec![],
                        vec![],
                    ),
                ),
                RequestFacts::default(),
                last,
                65536
            )
            .await
            .is_err()
    );
    clock.0.fetch_add(1, Ordering::SeqCst);
    let after = clock.now();
    assert!(
        retention
            .batch(
                &turmeric_ingest::retention::Key::batch(project, "p", &batch_uuid("b")),
                after
            )
            .is_none()
    );
    // Both the adapter's request decision and the evaluator's request
    // retention are gone: the same batch id is a new admission.
    let fresh = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                after,
                batch(
                    &batch_uuid("b"),
                    after,
                    2,
                    vec![event(id, after, "a"), event(Uuid::new_v4(), after, "b")],
                    vec![],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            after,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(fresh.decision(), Decision::Accepted);
    assert_eq!(fresh.channels().events.events.len(), 2);
}

#[tokio::test]
async fn byte_eviction_recovers_the_evaluators_finished_decision() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator.clone(), clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    let key = turmeric_ingest::retention::Key::batch(project, "p", &batch_uuid("b"));
    assert!(retention.batch(&key, start).is_some());
    // Drop the adapter's metadata while the evaluator keeps the request
    // decision and its reservation.
    retention.shrink(0, start);
    assert!(retention.batch(&key, start).is_none());
    assert_eq!(retention.retained_bytes(), 0);
    // Eviction drops only the adapter's copy; the retry recovers the
    // evaluator's finished decision instead of admitting again, so one
    // logical record keeps one charge.
    let retry = adapter
        .prepare(
            project,
            validated("p", &batch_uuid("b"), id, "a", start, start, 2),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(evaluator.projected(project, "p").await.unwrap().1.events, 1);
}

#[tokio::test]
async fn ten_thousand_large_batches_stay_within_the_byte_budget() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let capacity = 128 * 1024;
    let retention = retention(capacity);
    let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let padding = "p".repeat(60_000);
    for n in 0..10_000 {
        let at = clock.now();
        let body = batch(
            &batch_uuid(&format!("large-{n}")),
            at,
            1,
            vec![json!({
                "uuid": Uuid::new_v4(), "event": "a", "ts": at.to_rfc3339(),
                "distinct_id": "a", "session_id": "s",
                "properties": {"padding": padding}
            })],
            vec![],
            vec![],
        );
        adapter
            .prepare(
                project,
                validated_json("p", "s", at, body),
                RequestFacts::default(),
                at,
                65536,
            )
            .await
            .unwrap();
        assert!(
            retention.retained_bytes() <= capacity,
            "iteration {n}: retained {} bytes",
            retention.retained_bytes()
        );
        clock.0.fetch_add(1, Ordering::SeqCst);
    }
    assert!(retention.retained_bytes() <= capacity);
}

#[tokio::test]
async fn the_adapter_updates_the_retained_bytes_gauge() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let retention = Arc::new(Retention::new(1 << 20, metrics.clone()));
    let adapter = Adapter::new(evaluator, clock, retention.clone());
    adapter
        .prepare(
            Uuid::new_v4(),
            validated("p", &batch_uuid("b"), Uuid::new_v4(), "a", start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    let gauge = metrics
        .snapshot()
        .gauge("turmeric.ingest.quota_retained_bytes", &[]);
    assert_eq!(gauge, retention.retained_bytes() as u64);
    assert!(gauge > 0);
}

#[tokio::test]
async fn a_retained_retry_cannot_grow_its_network_body_charge() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(1),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let adapter = Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    );
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                start,
                batch(
                    &batch_uuid("b"),
                    start,
                    1,
                    vec![],
                    vec![network(id, start, "https://q.test/api", Some("a"))],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(
        evaluator
            .projected(project, "p")
            .await
            .unwrap()
            .1
            .network_body_bytes,
        1
    );
    // Twenty-five hours later the retained decision is still valid and the
    // stream's duplicate window has not closed, but the retry brings a body
    // far larger than the reserved byte.
    // Stay on the charged UTC day: the reservation is per day, and the
    // stream's duplicate window is still open.
    clock.0.fetch_add(6 * 3600, Ordering::SeqCst);
    let later = clock.now();
    let retry = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                later,
                batch(
                    &batch_uuid("b"),
                    later,
                    2,
                    vec![],
                    vec![network(
                        id,
                        start,
                        "https://q.test/api",
                        Some(&"b".repeat(50_000)),
                    )],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            later,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert!(retry.channels().network.records[0].request_body.is_none());
    assert_eq!(
        evaluator
            .projected(project, "p")
            .await
            .unwrap()
            .1
            .network_body_bytes,
        1
    );
}

#[tokio::test]
async fn evicted_record_metadata_keeps_the_reserved_network_charge() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(5),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    // Room for the first record's metadata, not the second's.
    let retention = retention(1 << 20);
    let adapter = Adapter::new(evaluator.clone(), clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let body = |batch_id: &str| {
        validated_json(
            "p",
            "s",
            start,
            batch(
                &batch_uuid(batch_id),
                start,
                1,
                vec![],
                vec![network(id, start, "https://q.test/api", Some("hello"))],
                vec![],
            ),
        )
    };
    let first = adapter
        .prepare(project, body("b"), RequestFacts::default(), start, 65536)
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(
        first.channels().network.records[0]
            .request_body
            .as_ref()
            .unwrap()
            .body
            .as_deref(),
        Some("hello")
    );
    // Evict the retained metadata while the evaluator's reservation survives.
    retention.shrink(0, start);
    assert_eq!(retention.retained_bytes(), 0);
    // The record key is gone: the adapter must still honour the reservation.
    let retry = adapter
        .prepare(
            project,
            body("repacked"),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(
        retry.channels().network.records[0]
            .request_body
            .as_ref()
            .unwrap()
            .body
            .as_deref(),
        Some("hello")
    );
    assert_eq!(
        evaluator
            .projected(project, "p")
            .await
            .unwrap()
            .1
            .network_body_bytes,
        5
    );
    let fresh = adapter
        .prepare(
            project,
            validated_json(
                "p",
                "s",
                start,
                batch(
                    &batch_uuid("fresh"),
                    start,
                    1,
                    vec![],
                    vec![network(
                        Uuid::new_v4(),
                        start,
                        "https://q.test/new",
                        Some("world"),
                    )],
                    vec![],
                ),
            ),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert!(fresh.channels().network.records[0].request_body.is_none());
    assert_eq!(
        fresh.reasons(),
        &[turmeric_protocol::warnings::WarningReason::NetworkBodiesRemoved]
    );
}

#[tokio::test]
async fn a_retained_batch_keeps_record_timestamps_after_record_expiry() {
    let received: DateTime<Utc> = "2026-10-27T00:30:00Z".parse().unwrap();
    let record_ts: DateTime<Utc> = "2026-10-25T23:45:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(received.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated_wire("p", "b", id, "a", [record_ts, received, received], 1),
            RequestFacts::default(),
            received,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.channels().events.events[0].ts, record_ts);
    // The record's metadata expires at charge day + 3; the batch decision
    // lives 48 hours. Retry in the gap between them.
    let retry_at: DateTime<Utc> = "2026-10-29T00:01:00Z".parse().unwrap();
    clock.0.store(retry_at.timestamp(), Ordering::SeqCst);
    let retry = adapter
        .prepare(
            project,
            validated_wire("p", "b", id, "a", [record_ts, retry_at, retry_at], 2),
            RequestFacts::default(),
            retry_at,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), first.decision());
    assert_eq!(retry.channels().events.events[0].ts, record_ts);
}

#[test]
fn a_charge_is_equal_across_attempt_timestamps() {
    let day: DateTime<Utc> = "2026-10-27T00:00:00Z".parse().unwrap();
    let amount = Counters {
        events: 1,
        ..Counters::default()
    };
    let first = Charge::at(
        Contribution::Event(Uuid::new_v4()),
        Fingerprint::of(b"payload"),
        day,
        amount,
    );
    // The second attempt's receipt skew moved the record time; the logical
    // charge, which is what the evaluator decided, did not.
    let later = Charge::at(
        first.identity.clone(),
        first.payload,
        day + Duration::seconds(120),
        amount,
    );
    assert_eq!(first, later);
    let mut decided = std::collections::HashSet::new();
    decided.insert(first);
    assert!(decided.contains(&later));
}

#[tokio::test]
async fn an_evicted_degraded_batch_is_accepted_again_with_new_skew() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(0),
            console_records: Some(0),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let event_id = Uuid::new_v4();
    let network_id = Uuid::new_v4();
    let console_id = Uuid::new_v4();
    // The wire timestamps stay put; only the delivery's sent/received times
    // change, as they do when the SDK restamps `sent_at` on every send.
    let body = |sent: DateTime<Utc>, received: DateTime<Utc>, attempt: u32| {
        validated_json(
            "p",
            "s",
            received,
            batch(
                &batch_uuid("degraded"),
                sent,
                attempt,
                vec![event(event_id, start, "a")],
                vec![network(
                    network_id,
                    start,
                    "https://q.test/api",
                    Some("hello"),
                )],
                vec![error(console_id, start)],
            ),
        )
    };
    let first = adapter
        .prepare(
            project,
            body(start, start, 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    use turmeric_protocol::warnings::WarningReason::*;
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.reasons(), &[NetworkBodiesRemoved, ConsoleDropped]);
    // Byte pressure evicts the adapter's retained projection. The console
    // record it dropped has neither metadata nor a reservation, so the retry
    // derives a different timestamp for it; admission must still recognise
    // the batches the first attempt was decided on.
    retention.shrink(0, start);
    clock.0.fetch_add(120, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(
            project,
            body(start + Duration::seconds(7), now, 2),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.reasons(), &[NetworkBodiesRemoved, ConsoleDropped]);
    assert_eq!(retry.channels().events.events.len(), 1);
    assert_eq!(retry.channels().events.events[0].ts, start);
    assert!(retry.channels().network.records[0].request_body.is_none());
    assert!(retry.channels().errors.records.is_empty());
}

#[tokio::test]
async fn an_evicted_batch_retry_keeps_records_past_the_age_horizon() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let young = start - Duration::hours(2);
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator.clone(), clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated_wire("p", "b", id, "a", [young, start, start], 1),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels().events.events[0].ts, young);
    // A day later the record is 26 h old, past the first-delivery horizon.
    // The retained decision still names it, so the retry must not drop it.
    retention.shrink(0, start);
    clock.0.fetch_add(24 * 3600, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(
            project,
            validated_wire("p", "b", id, "a", [young, now, now], 2),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.channels().events.events.len(), 1);
    assert_eq!(retry.channels().events.events[0].ts, young);
    // The record keeps its own charge day; the retry adds no reservation.
}

#[tokio::test]
async fn a_retained_retry_keeps_its_own_timestamp_after_the_record_is_replaced() {
    let received: DateTime<Utc> = "2026-10-27T00:30:00Z".parse().unwrap();
    let record_ts: DateTime<Utc> = "2026-10-25T23:45:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(received.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let first = adapter
        .prepare(
            project,
            validated_wire("p", "a", id, "a", [record_ts, received, received], 1),
            RequestFacts::default(),
            received,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    // The record entry expires at charge day + 3 and the reservation is
    // pruned once its day is older than two days. Any admission prunes it.
    let later: DateTime<Utc> = "2026-10-28T12:00:00Z".parse().unwrap();
    clock.0.store(later.timestamp(), Ordering::SeqCst);
    adapter
        .prepare(
            project,
            validated(
                "p",
                &batch_uuid("prune"),
                Uuid::new_v4(),
                "a",
                later,
                later,
                1,
            ),
            RequestFacts::default(),
            later,
            65536,
        )
        .await
        .unwrap();
    // Another batch now gives the same event identity a current record entry.
    adapter
        .prepare(
            project,
            validated_wire("p", "other", id, "a", [later, later, later], 1),
            RequestFacts::default(),
            later,
            65536,
        )
        .await
        .unwrap();
    // The first batch is still retained and keeps its own record time.
    let retry = adapter
        .prepare(
            project,
            validated_wire("p", "a", id, "a", [record_ts, later, later], 2),
            RequestFacts::default(),
            later,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), first.decision());
    assert_eq!(retry.channels().events.events[0].ts, record_ts);
}

#[tokio::test]
async fn a_changed_network_payload_after_eviction_is_a_conflict() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            network_body_bytes: Some(5),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let body = |batch_id: &str, url: &str| {
        validated_json(
            "p",
            "s",
            start,
            batch(
                &batch_uuid(batch_id),
                start,
                1,
                vec![],
                vec![network(id, start, url, Some("hello"))],
                vec![],
            ),
        )
    };
    let first = adapter
        .prepare(
            project,
            body("b", "https://q.test/api"),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    // With the metadata evicted, a retry may not reuse the surviving
    // reservation for a different logical record.
    retention.shrink(0, start);
    assert!(
        adapter
            .prepare(
                project,
                body("b2", "https://q.test/changed"),
                RequestFacts::default(),
                start,
                65536
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_retained_retry_drops_the_age_filtered_duplicate() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let stale = start - Duration::hours(26);
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let body = |sent: DateTime<Utc>| {
        validated_json(
            "p",
            "s",
            sent,
            batch(
                &batch_uuid("dup"),
                sent,
                1,
                vec![event(id, start, "a"), event(id, stale, "a")],
                vec![],
                vec![],
            ),
        )
    };
    let first = adapter
        .prepare(project, body(start), RequestFacts::default(), start, 65536)
        .await
        .unwrap();
    // The 26 h old duplicate is dropped by the first-delivery horizon.
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels().events.events.len(), 1);
    assert_eq!(first.channels().events.events[0].ts, start);
    // The retry re-normalizes without the horizon: the projection still names
    // one record, so the duplicate must not be resurrected.
    clock.0.fetch_add(60, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(project, body(now), RequestFacts::default(), now, 65536)
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.channels().events.events.len(), 1);
    assert_eq!(retry.channels().events.events[0].ts, start);
}

#[tokio::test]
async fn a_retained_retry_keeps_the_admitted_console_count() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let live = start - Duration::hours(1);
    let stale = start - Duration::hours(26);
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            console_records: Some(1),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let adapter = Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention(DEFAULT_RETENTION),
    );
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let console = |ts: DateTime<Utc>, count: u64| {
        json!({
            "uuid": id, "ts": ts.to_rfc3339(), "session_id": "s", "distinct_id": "a",
            "kind": "console", "level": "log", "count": count, "message": "hello",
            "type": "", "stack": [], "args": [], "url": "https://q.test/app.js",
            "release": "1"
        })
    };
    let body = |sent: DateTime<Utc>| {
        validated_json(
            "p",
            "s",
            sent,
            batch(
                &batch_uuid("console-dup"),
                sent,
                1,
                vec![],
                vec![],
                vec![console(stale, 1000), console(live, 1)],
            ),
        )
    };
    let first = adapter
        .prepare(project, body(start), RequestFacts::default(), start, 65536)
        .await
        .unwrap();
    // The 26 h record is dropped by the first-delivery horizon, so the
    // retained charge is the one-count record, not the thousand-count one.
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels().errors.records.len(), 1);
    assert_eq!(first.channels().errors.records[0].count, 1);
    // A restamped retry shifts both timestamps off the retained one. The
    // larger duplicate shares the identity but not the admitted payload.
    clock.0.fetch_add(120, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(project, body(now), RequestFacts::default(), now, 65536)
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.channels().errors.records.len(), 1);
    assert_eq!(retry.channels().errors.records[0].count, 1);
    assert_eq!(retry.channels().errors.records[0].ts, live);
    assert_eq!(
        evaluator
            .projected(project, "p")
            .await
            .unwrap()
            .1
            .console_records,
        1
    );
}

#[tokio::test]
async fn an_evicted_rejected_batch_stays_rejected_after_the_quota_rises() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota {
            events: Some(0),
            ..Quota::default()
        })),
        clock.clone(),
    ));
    let retention = retention(DEFAULT_RETENTION);
    let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let body = |sent: DateTime<Utc>| {
        validated_json(
            "p",
            "s",
            sent,
            batch(
                &batch_uuid("rejected"),
                sent,
                1,
                vec![event(id, sent, "a")],
                vec![],
                vec![],
            ),
        )
    };
    let first = adapter
        .prepare(project, body(start), RequestFacts::default(), start, 65536)
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Rejected);
    retention.shrink(0, start);

    clock.0.fetch_add(120, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(project, body(now), RequestFacts::default(), now, 65536)
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Rejected);
    assert_eq!(retry.channels().events.events.len(), 1);
}

struct FailingReload {
    clock: Arc<Time>,
    calls: std::sync::atomic::AtomicUsize,
}

impl Source for FailingReload {
    fn settings(&self, _: Uuid) -> ReadFuture<'_, Quota> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let clock = self.clock.clone();
        Box::pin(async move {
            let quota = Quota {
                events: Some(1),
                network_body_bytes: Some(1),
                ..Quota::default()
            };
            if call == 0 {
                // The body-free admission must reload: the cached baseline is
                // already past its 60 s window.
                clock.0.fetch_add(61, Ordering::SeqCst);
                Ok(quota)
            } else if call == 1 {
                anyhow::bail!("baseline unavailable")
            } else {
                Ok(quota)
            }
        })
    }

    fn evidence<'a>(
        &'a self,
        _: &'a str,
        _: DayRange,
        _: &'a [Contribution],
    ) -> ReadFuture<'a, Evidence> {
        Box::pin(async {
            Ok(Evidence {
                usage: Usage::default(),
                visible: vec![],
            })
        })
    }
}

#[tokio::test]
async fn an_unfinished_degradation_resumes_on_retry() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(FailingReload {
            clock: clock.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
        }),
        clock.clone(),
    ));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let event_id = Uuid::new_v4();
    let network_id = Uuid::new_v4();
    let body = |sent: DateTime<Utc>| {
        validated_json(
            "p",
            "s",
            sent,
            batch(
                &batch_uuid("unfinished"),
                sent,
                1,
                vec![event(event_id, sent, "a")],
                vec![network(
                    network_id,
                    sent,
                    "https://q.test/api",
                    Some("hello"),
                )],
                vec![],
            ),
        )
    };
    // The full variant is rejected and recorded. The body-free admission
    // reloads and its read fails, before the adapter retains anything.
    assert!(
        adapter
            .prepare(project, body(start), RequestFacts::default(), start, 65536)
            .await
            .is_err()
    );
    let now = clock.now();
    let retry = adapter
        .prepare(project, body(now), RequestFacts::default(), now, 65536)
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.channels().events.events.len(), 1);
    assert_eq!(retry.channels().network.records.len(), 1);
    assert!(retry.channels().network.records[0].request_body.is_none());
}

#[tokio::test]
async fn a_retained_retry_keeps_the_admitted_network_body() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let stale = start - Duration::hours(26);
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(Arc::new(events_limited()), clock.clone()));
    let adapter = Adapter::new(evaluator, clock.clone(), retention(DEFAULT_RETENTION));
    let project = Uuid::new_v4();
    let id = Uuid::new_v4();
    let body = |sent: DateTime<Utc>, stale_body: &str| {
        validated_json(
            "p",
            "s",
            sent,
            batch(
                &batch_uuid("body-dup"),
                sent,
                1,
                vec![],
                vec![
                    network(id, start, "https://q.test/api", Some("live")),
                    network(id, stale, "https://q.test/api", Some(stale_body)),
                ],
                vec![],
            ),
        )
    };
    let first = adapter
        .prepare(
            project,
            body(start, "stale"),
            RequestFacts::default(),
            start,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(first.decision(), Decision::Accepted);
    assert_eq!(first.channels().network.records.len(), 1);
    assert_eq!(
        first.channels().network.records[0]
            .request_body
            .as_ref()
            .and_then(|body| body.body.as_deref()),
        Some("live")
    );
    clock.0.fetch_add(120, Ordering::SeqCst);
    let now = clock.now();
    let retry = adapter
        .prepare(
            project,
            body(now, "other"),
            RequestFacts::default(),
            now,
            65536,
        )
        .await
        .unwrap();
    assert_eq!(retry.decision(), Decision::Accepted);
    assert_eq!(retry.channels().network.records.len(), 1);
    assert_eq!(retry.channels().network.records[0].ts, start);
    assert_eq!(
        retry.channels().network.records[0]
            .request_body
            .as_ref()
            .and_then(|body| body.body.as_deref()),
        Some("live")
    );
}

/// Admission HEADs against an endpoint with no objects: every key is absent,
/// so the replay upper bound is plaintext length + 28.
struct Absent;

impl Head for Absent {
    fn head<'a>(&'a self, key: &'a str) -> HeadFuture<'a> {
        Box::pin(async move {
            Err(turmeric_objects::Error::NotFound {
                target: key.to_owned(),
            })
        })
    }
}

fn replay_chunk(
    ch: &str,
    id: Uuid,
    session: &str,
    at: DateTime<Utc>,
    plaintext: Vec<u8>,
) -> AcceptedChunk {
    AcceptedChunk {
        project_id: ch.into(),
        session_id: session.into(),
        distinct_id: String::new(),
        seq: 0,
        chunk_id: id,
        raw_bytes: plaintext.len() as u64,
        logical_first_ts: at,
        logical_last_ts: at,
        first_ts: at,
        last_ts: at,
        received_at: at,
        dedupe: turmeric_protocol::replay_assets::DedupeOutcome {
            events: Value::Array(vec![]),
            assets: Default::default(),
            extracted_bytes: 0,
        },
        plaintext,
    }
}

/// Both adapters account into one process-wide bound. Ten thousand 64 KiB
/// replay chunks and ten thousand batches must keep the combined byte
/// accounting within `capacity`, and the retained entries must hold no
/// plaintext.
#[tokio::test]
async fn retained_state_is_byte_bounded() {
    let start: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
    let clock = Arc::new(Time(AtomicI64::new(start.timestamp())));
    let evaluator = Arc::new(Evaluator::new(
        Arc::new(Data(Quota::default())),
        clock.clone(),
    ));
    let capacity = 1024 * 1024;
    let retention = retention(capacity);
    let batches = Adapter::new(evaluator.clone(), clock.clone(), retention.clone());
    let replay = ReplayAdapter::new(evaluator, clock.clone(), retention.clone());
    // Rotate a bounded set of projects so the evaluator's per-project state
    // stays small; the retention and its byte bound remain process-wide.
    let projects = (0..64)
        .map(|n| (Uuid::new_v4(), format!("p-{n}")))
        .collect::<Vec<_>>();
    let marker = "retained-plaintext-marker-91bd";
    let padding = "p".repeat(64);
    for n in 0..10_000 {
        let (project, ch) = &projects[n % projects.len()];
        let at = clock.now();
        let body = batch(
            &batch_uuid(&format!("large-{n}")),
            at,
            1,
            vec![json!({
                "uuid": Uuid::new_v4(), "event": "a", "ts": at.to_rfc3339(),
                "distinct_id": "a", "session_id": "s",
                "properties": {"padding": padding}
            })],
            vec![],
            vec![],
        );
        batches
            .prepare(
                *project,
                validated_json(ch, "s", at, body),
                RequestFacts::default(),
                at,
                65536,
            )
            .await
            .unwrap();
        let mut plaintext = vec![b'r'; 64 * 1024];
        plaintext[..marker.len()].copy_from_slice(marker.as_bytes());
        let prepared = replay
            .prepare(
                *project,
                replay_chunk(ch, Uuid::new_v4(), &format!("s-{n}"), at, plaintext),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(prepared.decision(), Decision::Accepted);
        // Advance slowly enough that every project's settings cache stays
        // fresh: the test measures retention pressure, not evaluator refresh.
        if n % 256 == 255 {
            clock.0.fetch_add(1, Ordering::SeqCst);
        }
        assert!(
            retention.retained_bytes() <= capacity,
            "iteration {n}: retained {} bytes",
            retention.retained_bytes()
        );
    }
    assert!(retention.retained_bytes() > 0);
    assert!(retention.retained_bytes() <= capacity);
    let dump = retention.debug_entries().join("\n");
    assert!(dump.contains("BatchRetained"), "the budget is shared");
    assert!(dump.contains("ReplayRetained"), "the budget is shared");
    assert!(!dump.contains(marker), "retained payload escaped");
}
