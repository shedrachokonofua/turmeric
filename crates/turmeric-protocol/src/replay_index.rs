//! Object-writer to ClickHouse contract; published only after a chunk is durable.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IngestedReplayIndex {
    pub project_id: String,
    pub records: Vec<ReplayChunk>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayChunk {
    pub session_id: String,
    /// The token user the chunk was authenticated as. Empty for a chunk with
    /// no token user, and for an index message queued before this field.
    #[serde(default)]
    pub distinct_id: String,
    pub seq: u64,
    pub object_key: String,
    pub first_ts: DateTime<Utc>,
    pub last_ts: DateTime<Utc>,
    pub bytes: u64,
    /// Ciphertext plus assets first stored on behalf of this chunk, stable on
    /// retries. Older queued messages lack the field and default to zero;
    /// the writer then counts their ciphertext bytes instead.
    #[serde(default)]
    pub bytes_stored: u64,
    pub raw_bytes: u64,
    pub asset_refs: Vec<String>,
    pub key_ref: String,
    pub received_at: DateTime<Utc>,
}
