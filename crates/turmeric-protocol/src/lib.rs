//! Contracts shared by the Turmeric SDK edge, ingest and worker.
//!
//! - [`wire`]: the batch the SDK posts. `spec/wire.schema.json` is generated
//!   from it. Regenerate after changing it with
//!   `UPDATE_SPEC=1 cargo test -p turmeric-protocol wire_schema_is_current`.
//! - [`ingested`]: the internal NATS contract between ingest and the worker.
//! - [`usage`]: quota accounting shared by ingest, the store and the API.
//! - [`replay`]: the KEK map and session state shared by ingest and the API.
//! - [`redact`]: the redaction floor applied before any data is stored.

pub mod bots;
pub mod identity;
pub mod ingested;
pub mod present;
pub mod redact;
pub mod replay;
pub mod replay_assets;
pub mod replay_crypto;
pub mod replay_index;
pub mod replay_shred;
pub mod usage;
pub mod warnings;
pub mod wire;

/// JetStream stream that carries accepted batches from ingest to the workers.
pub const STREAM_NAME: &str = "TURMERIC_INGEST";

/// Most live endpoint patterns one project keeps. Every Paths query applies all
/// of them, so the count bounds each path statement. The control plane refuses
/// the write that would exceed it, and the query side refuses a project over it
/// too, which covers patterns stored before the rule.
pub const MAX_ENDPOINT_PATTERNS: usize = 32;

/// Most endpoint-pattern names one project may ever store, live plus
/// tombstones. A deleted name keeps one row in the ClickHouse mirror so it
/// still resolves as deleted; without a history bound an editor could create
/// and delete distinct names forever while staying under the live cap and grow
/// that project's `FINAL` mirror read on every Paths submission. The cap
/// refuses a name the project does not already hold; updating or resurrecting
/// a stored name stays allowed, which is what an upgrade of a project past the
/// cap needs. Reusing a live or deleted name updates its row instead of adding
/// one.
pub const MAX_ENDPOINT_PATTERN_HISTORY: usize = 4 * MAX_ENDPOINT_PATTERNS;

/// Most bytes one endpoint-pattern name may hold. A saved name is compiled
/// into a ClickHouse RE2 `match` on every Paths query of its project, so an
/// uncapped name would stall the shared API compile and the shared ClickHouse
/// process. The escaped form of a name this long stays far under the 1 MiB
/// regex size cap the cleaning rules use.
pub const MAX_ENDPOINT_PATTERN_BYTES: usize = 1024;

/// Most bytes one Paths step label may carry. The bound is the query's, not
/// ingest's: a Paths statement replaces a longer `$pathname` or event name
/// with an empty label and fails the query only when that step is one the
/// requested path actually carries, so unrelated stored data cannot poison
/// another analysis and no window stage holds an unbounded label. Ingest
/// stores a longer value unchanged — dropping the event would lose a
/// pageview, click or identify the sender validly captured, and cutting the
/// value would merge two distinct URLs into one path step and break exact
/// anchors and equality filters. Anchor values are refused at validation
/// instead, because a longer anchor could never match a step.
pub const MAX_PATH_LABEL_BYTES: usize = 1024;

/// Durable consumer that writes events into ClickHouse.
pub const CONSUMER_CH_WRITER: &str = "ch-writer";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Events,
    Network,
    Errors,
    Vitals,
    ReplayIndex,
    Warnings,
}

impl SubjectKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Events => "events",
            Self::Network => "network",
            Self::Errors => "errors",
            Self::Vitals => "vitals",
            Self::ReplayIndex => "replay_index",
            Self::Warnings => "warnings",
        }
    }
}

/// `turmeric.ingest.<project_id>.<kind>`. The caller passes a validated
/// project ID: a `.` or `*` in it would change the subject's token structure.
pub fn ingest_subject(project_id: &str, kind: SubjectKind) -> String {
    format!("turmeric.ingest.{project_id}.{}", kind.as_str())
}

/// Whether `id` is a project ID that a `turmeric.toml`, a NATS subject and an
/// object key can all carry unquoted: `^[a-z0-9_-]{1,64}$`.
///
/// Config validation, subject builders and object-key builders share this
/// rule. A `/` or `..` in an ID would escape an object-key prefix, and a `.`
/// would split a NATS subject.
pub fn valid_project_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_id_accepts_config_ids_and_rejects_path_and_subject_escapes() {
        for valid in ["a", "dev", "project-1_2", &"a".repeat(64)] {
            assert!(valid_project_id(valid), "{valid:?}");
        }
        for invalid in ["", "..", "../x", "a/b", "A", "a.b", "a*", &"a".repeat(65)] {
            assert!(!valid_project_id(invalid), "{invalid:?}");
        }
    }
}
