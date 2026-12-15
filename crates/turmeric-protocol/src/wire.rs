//! The batch the SDK posts to ingest. `spec/wire.schema.json` is generated from
//! these types; `cargo test -p turmeric-protocol wire_schema_is_current` fails
//! when the checked-in schema drifts, and `UPDATE_SPEC=1` rewrites it.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Batch {
    /// SDK-generated UUID, reused on every retry of the same batch.
    #[schemars(schema_with = "uuid_schema")]
    pub batch_id: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at send time.
    pub sent_at: String,
    /// Delivery attempt of this batch, starting at 1.
    #[schemars(range(min = 1))]
    pub attempt: u32,
    pub sdk: SdkInfo,
    pub events: Vec<Event>,
    /// Absent on an old SDK batch, which is the same as an empty channel.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub network: Vec<NetworkRecord>,
    /// Absent on an old SDK batch, which is the same as an empty channel.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<ErrorRecord>,
    /// Absent on an old SDK batch, which is the same as an empty channel.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vitals: Vec<VitalRecord>,
}

fn uuid_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "string",
        "format": "uuid"
    })
}

/// One captured request. Resource timing carries no headers or bodies; a
/// fetch or XHR does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct NetworkRecord {
    #[serde(
        default,
        rename = "$interaction_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub interaction_id: Option<String>,
    /// UUID of the record, unique within the project.
    pub uuid: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at capture time.
    pub ts: String,
    pub session_id: String,
    pub distinct_id: String,
    pub method: String,
    pub url: String,
    /// HTTP status, or null when the request failed before a response.
    pub status: Option<u16>,
    pub initiator: Initiator,
    /// `PerformanceResourceTiming.startTime`, milliseconds.
    pub start: f64,
    /// `PerformanceResourceTiming.duration`, milliseconds.
    pub duration: f64,
    pub timing: ResourceTiming,
    pub request_headers: BTreeMap<String, String>,
    pub response_headers: BTreeMap<String, String>,
    pub request_body: Option<CapturedBody>,
    pub response_body: Option<CapturedBody>,
    /// W3C trace ID: 32 lowercase hex characters.
    #[schemars(regex(pattern = r"^[0-9a-f]{32}$"))]
    pub trace_id: Option<String>,
    /// W3C span ID: 16 lowercase hex characters.
    #[schemars(regex(pattern = r"^[0-9a-f]{16}$"))]
    pub span_id: Option<String>,
    /// Why the request failed, or null when it completed.
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Initiator {
    Fetch,
    Xhr,
    Resource,
}

/// Resource-timing phases, in milliseconds. A phase the browser did not
/// report is null.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResourceTiming {
    pub dns: Option<f64>,
    pub connect: Option<f64>,
    pub tls: Option<f64>,
    pub request: Option<f64>,
    pub response: Option<f64>,
}

/// A captured body, sliced at the SDK's cap. `original_size` is the size
/// before that slice.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CapturedBody {
    pub body: Option<String>,
    pub truncated: bool,
    pub original_size: u64,
}

/// One exception, rejection or console call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ErrorRecord {
    #[serde(
        default,
        rename = "$interaction_id",
        skip_serializing_if = "Option::is_none"
    )]
    pub interaction_id: Option<String>,
    /// UUID of the record, unique within the project.
    pub uuid: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at capture time.
    pub ts: String,
    pub session_id: String,
    pub distinct_id: String,
    pub kind: ErrorKind,
    /// Console level. Null for an exception or a rejection.
    pub level: Option<ConsoleLevel>,
    /// Number of identical occurrences the SDK coalesced into this record,
    /// at least 1. An older SDK omits the field, which means one occurrence.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    #[schemars(range(min = 1))]
    pub count: u32,
    pub message: String,
    /// Error constructor name, or empty for a console call.
    #[serde(rename = "type")]
    pub type_name: String,
    /// Frames parsed in the browser. Symbolication happens server-side.
    pub stack: Vec<StackFrame>,
    /// Console arguments, each already capped by the SDK.
    pub args: Vec<String>,
    pub url: String,
    pub release: String,
}

fn one() -> u32 {
    1
}

fn is_one(count: &u32) -> bool {
    *count == 1
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ErrorKind {
    Exception,
    Unhandledrejection,
    Console,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ConsoleLevel {
    Log,
    Info,
    Warn,
    Error,
    Debug,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StackFrame {
    pub url: String,
    pub function: String,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

/// One web vital, long animation frame or RAF jank sample.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VitalRecord {
    /// UUID of the record, unique within the project.
    pub uuid: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at capture time.
    pub ts: String,
    pub session_id: String,
    pub distinct_id: String,
    pub name: VitalName,
    pub value: f64,
    pub rating: Option<VitalRating>,
    pub navigation_type: Option<String>,
    /// Attribution-build fields, including the metric's sub-parts.
    pub attribution: VitalAttribution,
    /// Scripts attributed to a long animation frame.
    pub loaf_scripts: Vec<LoafScript>,
    /// Reference to a JS self-profile, or null when none was taken.
    pub profile: Option<String>,
    /// Page URL where the vital was measured (redacted).
    #[serde(default)]
    pub url: String,
    /// Application release identifier.
    #[serde(default)]
    pub release: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum VitalName {
    Lcp,
    Inp,
    Cls,
    Ttfb,
    Fcp,
    Loaf,
    Jank,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum VitalRating {
    Good,
    #[serde(rename = "needs-improvement")]
    NeedsImprovement,
    Poor,
}

/// web-vitals attribution fields. A field that does not apply to the metric
/// is null.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct VitalAttribution {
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

/// One script invoker on a long animation frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct LoafScript {
    pub source_url: String,
    pub function: String,
    pub invoker: String,
    pub invoker_type: String,
    pub start: f64,
    pub duration: f64,
    pub forced_style_and_layout_duration: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SdkInfo {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Event {
    /// UUID of the event, unique within the project.
    pub uuid: String,
    pub event: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at capture time.
    pub ts: String,
    pub distinct_id: String,
    pub session_id: String,
    pub properties: EventProperties,
}

/// Known property keys are named here so the schema documents them. Anything
/// else travels in `extra`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventProperties {
    #[serde(
        rename = "$current_url",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub current_url: Option<String>,
    #[serde(rename = "$host", default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(rename = "$pathname", default, skip_serializing_if = "Option::is_none")]
    pub pathname: Option<String>,
    #[serde(rename = "$referrer", default, skip_serializing_if = "Option::is_none")]
    pub referrer: Option<String>,
    #[serde(rename = "$title", default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(
        rename = "$viewport_width",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub viewport_width: Option<u32>,
    #[serde(
        rename = "$viewport_height",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub viewport_height: Option<u32>,
    #[serde(
        rename = "$screen_width",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub screen_width: Option<u32>,
    #[serde(
        rename = "$screen_height",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub screen_height: Option<u32>,
    #[serde(rename = "$lib", default, skip_serializing_if = "Option::is_none")]
    pub lib: Option<String>,
    #[serde(
        rename = "$lib_version",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub lib_version: Option<String>,
    #[serde(
        rename = "$event_type",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub event_type: Option<EventType>,
    #[serde(rename = "$elements", default, skip_serializing_if = "Option::is_none")]
    pub elements: Option<Vec<Element>>,
    #[serde(rename = "$el_name", default, skip_serializing_if = "Option::is_none")]
    pub el_name: Option<String>,
    #[serde(rename = "$el_text", default, skip_serializing_if = "Option::is_none")]
    pub el_text: Option<String>,
    /// Maximum scroll depth as a percentage, 0 to 100.
    #[serde(
        rename = "$scroll_depth",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(range(min = 0, max = 100))]
    pub scroll_depth: Option<u8>,
    #[serde(
        rename = "$scroll_depth_px",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub scroll_depth_px: Option<u32>,
    #[serde(
        rename = "$anon_distinct_id",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub anon_distinct_id: Option<String>,
    /// Group type to group key.
    #[serde(rename = "$groups", default, skip_serializing_if = "Option::is_none")]
    pub groups: Option<BTreeMap<String, String>>,
    #[serde(rename = "$release", default, skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    /// W3C trace ID: 32 lowercase hex characters.
    #[serde(rename = "$trace_id", default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^[0-9a-f]{32}$"))]
    pub trace_id: Option<String>,
    /// W3C span ID: 16 lowercase hex characters.
    #[serde(rename = "$span_id", default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^[0-9a-f]{16}$"))]
    pub span_id: Option<String>,
    /// Custom properties, passed through as sent.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum EventType {
    Click,
    Change,
    Submit,
    Copy,
    Cut,
    Paste,
}

/// One DOM element in an autocapture path. `elements[0]` is the target; later
/// entries are its ancestors up to `body`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Element {
    pub tag: String,
    pub nth_child: u32,
    pub nth_of_type: u32,
    pub id: Option<String>,
    pub classes: Vec<String>,
    pub attributes: BTreeMap<String, String>,
    pub text: Option<String>,
}
