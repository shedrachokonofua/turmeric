//! The Rust-only contract between ingest and the worker, published on NATS as
//! serde JSON. It is deliberately not part of `spec/wire.schema.json`: the SDK
//! never sees these fields.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedBatch {
    pub batch_id: String,
    pub project_id: String,
    pub received_at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    /// Client clock offset from ingest in milliseconds, positive when the
    /// client is ahead.
    pub skew_ms: i64,
    pub attempt: u32,
    /// Session from the ingest token. Event `session_id` is SDK-managed and
    /// is not checked against this until M2 renewal.
    pub token_session_id: String,
    pub token_user: Option<String>,
    pub events: Vec<IngestedEvent>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedEvent {
    pub uuid: Uuid,
    pub event: String,
    pub distinct_id: String,
    pub session_id: String,
    pub client_ts: DateTime<Utc>,
    /// `client_ts` corrected by the batch's `skew_ms`.
    pub ts: DateTime<Utc>,
    pub properties: Map<String, Value>,
    pub groups: BTreeMap<String, String>,
    pub release: String,
    /// 32 lowercase hex characters, or empty when the event has no trace.
    pub trace_id: String,
    /// 16 lowercase hex characters, or empty when the event has no trace.
    pub span_id: String,
}
