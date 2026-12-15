//! The Rust-only contract between ingest and the worker, published on NATS as
//! serde JSON. It is deliberately not part of `spec/wire.schema.json`: the SDK
//! never sees these fields. One accepted SDK batch becomes one message per
//! non-empty channel, each carrying this envelope and only its own records.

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

/// The network channel. Published on `turmeric.ingest.<project>.network`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedNetwork {
    pub batch_id: String,
    pub project_id: String,
    pub received_at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    pub skew_ms: i64,
    pub attempt: u32,
    pub token_session_id: String,
    pub token_user: Option<String>,
    pub records: Vec<IngestedNetworkRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedNetworkRecord {
    #[serde(default)]
    pub interaction_id: String,
    pub uuid: Uuid,
    pub distinct_id: String,
    pub session_id: String,
    pub client_ts: DateTime<Utc>,
    /// `client_ts` corrected by the batch's `skew_ms`.
    pub ts: DateTime<Utc>,
    pub method: String,
    pub url: String,
    pub status: Option<u16>,
    pub initiator: String,
    pub start: f64,
    pub duration: f64,
    pub timing: IngestedTiming,
    pub request_headers: BTreeMap<String, String>,
    pub response_headers: BTreeMap<String, String>,
    pub request_body: Option<IngestedBody>,
    pub response_body: Option<IngestedBody>,
    /// 32 lowercase hex characters, or empty when the request has no trace.
    pub trace_id: String,
    /// 16 lowercase hex characters, or empty when the request has no trace.
    pub span_id: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedTiming {
    pub dns: Option<f64>,
    pub connect: Option<f64>,
    pub tls: Option<f64>,
    pub request: Option<f64>,
    pub response: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedBody {
    pub body: Option<String>,
    pub truncated: bool,
    pub original_size: u64,
}

/// The errors channel: exceptions, unhandled rejections and console calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedErrors {
    pub batch_id: String,
    pub project_id: String,
    pub received_at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    pub skew_ms: i64,
    pub attempt: u32,
    pub token_session_id: String,
    pub token_user: Option<String>,
    pub records: Vec<IngestedErrorRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedErrorRecord {
    #[serde(default)]
    pub interaction_id: String,
    pub uuid: Uuid,
    pub distinct_id: String,
    pub session_id: String,
    pub client_ts: DateTime<Utc>,
    /// `client_ts` corrected by the batch's `skew_ms`.
    pub ts: DateTime<Utc>,
    pub kind: String,
    pub level: Option<String>,
    /// Occurrences the SDK coalesced into this record, at least 1.
    #[serde(default = "count_default")]
    pub count: u32,
    pub message: String,
    pub type_name: String,
    pub stack: Vec<IngestedStackFrame>,
    pub args: Vec<String>,
    pub url: String,
    pub release: String,
}

fn count_default() -> u32 {
    1
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedStackFrame {
    pub url: String,
    pub function: String,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

/// The vitals channel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedVitals {
    pub batch_id: String,
    pub project_id: String,
    pub received_at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    pub skew_ms: i64,
    pub attempt: u32,
    pub token_session_id: String,
    pub token_user: Option<String>,
    pub records: Vec<IngestedVitalRecord>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedVitalRecord {
    pub uuid: Uuid,
    pub distinct_id: String,
    pub session_id: String,
    pub client_ts: DateTime<Utc>,
    /// `client_ts` corrected by the batch's `skew_ms`.
    pub ts: DateTime<Utc>,
    pub name: String,
    pub value: f64,
    pub rating: Option<String>,
    pub navigation_type: Option<String>,
    pub attribution: IngestedAttribution,
    pub loaf_scripts: Vec<IngestedLoafScript>,
    pub profile: Option<String>,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub release: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedAttribution {
    pub input_delay: Option<f64>,
    pub processing_duration: Option<f64>,
    pub presentation_delay: Option<f64>,
    pub interaction_target: Option<String>,
    pub time_to_first_byte: Option<f64>,
    pub resource_load_delay: Option<f64>,
    pub resource_load_duration: Option<f64>,
    pub element_render_delay: Option<f64>,
    pub element: Option<String>,
    pub resource_url: Option<String>,
    pub largest_shift_target: Option<String>,
    pub largest_shift_value: Option<f64>,
    pub load_state: Option<String>,
    pub dns_duration: Option<f64>,
    pub connection_duration: Option<f64>,
    pub request_duration: Option<f64>,
    pub waiting_duration: Option<f64>,
    pub cache_duration: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedLoafScript {
    pub source_url: String,
    pub function: String,
    pub invoker: String,
    pub invoker_type: String,
    pub start: f64,
    pub duration: f64,
    pub forced_style_and_layout_duration: f64,
}
