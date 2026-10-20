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
    pub batch_id: String,
    /// RFC 3339 UTC with milliseconds, from the client clock at send time.
    pub sent_at: String,
    /// Delivery attempt of this batch, starting at 1.
    #[schemars(range(min = 1))]
    pub attempt: u32,
    pub sdk: SdkInfo,
    pub events: Vec<Event>,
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
