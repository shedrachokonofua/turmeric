//! Privacy-safe ingestion decisions. No free-form reason, URL, identity or payload.
use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WarningChannel {
    Replay,
    Network,
    Console,
    Events,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WarningReason {
    ReplayDisabled,
    NetworkBodiesRemoved,
    ConsoleDropped,
    EventsRejected,
}
impl WarningReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReplayDisabled => "replay_disabled",
            Self::NetworkBodiesRemoved => "network_bodies_removed",
            Self::ConsoleDropped => "console_dropped",
            Self::EventsRejected => "events_rejected",
        }
    }
    pub fn channel(self) -> WarningChannel {
        match self {
            Self::ReplayDisabled => WarningChannel::Replay,
            Self::NetworkBodiesRemoved => WarningChannel::Network,
            Self::ConsoleDropped => WarningChannel::Console,
            Self::EventsRejected => WarningChannel::Events,
        }
    }
}
impl WarningChannel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Replay => "replay",
            Self::Network => "network",
            Self::Console => "console",
            Self::Events => "events",
        }
    }
}

/// Internal NATS record; reject unknown fields rather than accidentally storing payloads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestionWarning {
    pub project_id: String,
    pub ts: DateTime<Utc>,
    pub channel: WarningChannel,
    pub reason: WarningReason,
    pub batch_id: Uuid,
}
impl IngestionWarning {
    pub fn valid(&self) -> bool {
        crate::valid_project_id(&self.project_id) && self.channel == self.reason.channel()
    }
    pub fn message_id(&self) -> String {
        format!(
            "{}:{}:warnings:{}:{}",
            self.project_id,
            self.batch_id,
            self.channel.as_str(),
            self.reason.as_str()
        )
    }
}

/// Existing success/error bodies remain valid: warnings are optional and additive.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum IngestResponse {
    Accepted {
        ok: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        warnings: Vec<WarningReason>,
    },
    Rejected {
        error: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        warnings: Vec<WarningReason>,
    },
}
/// Stable error for HTTP 429. HTTP 503 remains `unavailable` on warning publish failure.
pub const QUOTA_EXCEEDED: &str = "quota_exceeded";
