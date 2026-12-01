//! Fixtures shared by `batch_quota.rs`, `batch_quota_services.rs` and
//! `quota_adapters_services.rs`. They live in a module directory, not a
//! `tests/*.rs` file, so Cargo builds no test target for them and the tests
//! in `batch_quota.rs` run once, in that binary only.
#![allow(dead_code)]

use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use turmeric_ingest::{
    normalize::RequestFacts,
    pipeline::{self, Limits, ProjectIdentity},
    quota::*,
    retention::Retention,
};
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
            &batch_uuid(batch_id),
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
            batch_id,
            sent,
            attempt,
            vec![event(id, wire_ts, name)],
            vec![],
            vec![],
        ),
    )
}
