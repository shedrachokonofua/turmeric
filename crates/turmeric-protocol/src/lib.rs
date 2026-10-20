//! Contracts shared by the Turmeric SDK edge, ingest and worker.
//!
//! - [`wire`]: the batch the SDK posts. `spec/wire.schema.json` is generated
//!   from it. Regenerate after changing it with
//!   `UPDATE_SPEC=1 cargo test -p turmeric-protocol wire_schema_is_current`.
//! - [`ingested`]: the internal NATS contract between ingest and the worker.
//! - [`redact`]: the redaction floor applied before any data is stored.

pub mod ingested;
pub mod redact;
pub mod wire;

/// JetStream stream that carries accepted batches from ingest to the workers.
pub const STREAM_NAME: &str = "TURMERIC_INGEST";

/// Durable consumer that writes events into ClickHouse.
pub const CONSUMER_CH_WRITER: &str = "ch-writer";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Events,
    Network,
    Errors,
    Vitals,
    ReplayIndex,
}

impl SubjectKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Network => "network",
            Self::Errors => "errors",
            Self::Vitals => "vitals",
            Self::ReplayIndex => "replay_index",
        }
    }
}

/// `turmeric.ingest.<project_id>.<kind>`. The caller passes a validated
/// project ID: a `.` or `*` in it would change the subject's token structure.
pub fn ingest_subject(project_id: &str, kind: SubjectKind) -> String {
    format!("turmeric.ingest.{project_id}.{}", kind.as_str())
}
