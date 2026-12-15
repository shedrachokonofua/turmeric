//! Shared telemetry input types for derived analyses.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Aggregated session metadata (from `turmeric.sessions`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugSessionSummary {
    pub session_id: String,
    pub distinct_id: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub duration_ms: i64,
    pub event_count: u64,
    pub pageview_count: u64,
    pub autocapture_count: u64,
    pub error_count: u64,
    pub console_error_count: u64,
    pub network_count: u64,
    pub network_error_count: u64,
    pub frustration_score: u64,
    pub notability: u64,
    pub rageclick_count: u64,
    pub dead_click_count: u64,
    pub slow_click_count: u64,
    pub error_click_count: u64,
    pub api_error_click_count: u64,
    pub worst_lcp: f64,
    pub worst_inp: f64,
    pub worst_cls: f64,
    pub replay_chunks: u64,
    pub replay_bytes: u64,
    pub entry_url: String,
    pub exit_url: String,
    pub in_progress: bool,
}

/// One product/autocapture/frustration event in a session.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugEvent {
    pub uuid: Uuid,
    pub event: String,
    pub distinct_id: String,
    pub session_id: String,
    pub ts: DateTime<Utc>,
    pub properties: Value,
    pub release: String,
    pub trace_id: String,
    pub span_id: String,
}

/// One captured browser network request (`turmeric.network`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugNetwork {
    #[serde(default)]
    pub interaction_id: String,
    pub uuid: Uuid,
    pub ts: DateTime<Utc>,
    pub method: String,
    pub url: String,
    pub host: String,
    pub path: String,
    pub status: Option<u16>,
    pub initiator: String,
    pub duration_ms: f64,
    pub request_headers: BTreeMap<String, String>,
    pub response_headers: BTreeMap<String, String>,
    pub request_body: String,
    pub response_body: String,
    pub trace_id: String,
    pub span_id: String,
    pub error: String,
}

/// One captured error or console entry (`turmeric.errors`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugError {
    #[serde(default)]
    pub interaction_id: String,
    pub uuid: Uuid,
    pub ts: DateTime<Utc>,
    pub kind: String,
    pub level: String,
    pub error_type: String,
    pub message: String,
    pub raw_stack: String,
    pub symbolicated_stack: String,
    pub fingerprint: String,
    pub args: String,
    pub release: String,
    pub url: String,
    pub trace_id: String,
}

/// One captured Web Vital / LoAF entry (`turmeric.vitals`).
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugVital {
    pub uuid: Uuid,
    pub ts: DateTime<Utc>,
    pub name: String,
    pub value: f64,
    pub rating: String,
    pub navigation_type: String,
    pub attribution: String,
    pub loaf_scripts: String,
    pub url: String,
    pub release: String,
}

/// One backend OpenTelemetry span joined from `otel.otel_traces`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DebugTraceSpan {
    pub timestamp: DateTime<Utc>,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub service_name: String,
    pub span_name: String,
    pub span_kind: String,
    pub duration_ms: f64,
    pub status_code: String,
    pub status_message: String,
    pub attributes: BTreeMap<String, String>,
}

/// Complete telemetry input for one session's derived analyses.
#[derive(Debug, Clone)]
pub struct SessionBundleInput {
    pub project_id: Uuid,
    pub project_slug: String,
    pub summary: DebugSessionSummary,
    pub events: Vec<DebugEvent>,
    pub network: Vec<DebugNetwork>,
    pub errors: Vec<DebugError>,
    pub vitals: Vec<DebugVital>,
    pub traces: Vec<DebugTraceSpan>,
}
