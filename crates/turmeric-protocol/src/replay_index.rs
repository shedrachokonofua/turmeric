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
    pub seq: u64,
    pub object_key: String,
    pub first_ts: DateTime<Utc>,
    pub last_ts: DateTime<Utc>,
    pub bytes: u64,
    /// Ciphertext plus assets first stored on behalf of this chunk, stable on retries.
    pub bytes_stored: u64,
    pub raw_bytes: u64,
    pub asset_refs: Vec<String>,
    pub key_ref: String,
    pub received_at: DateTime<Utc>,
}
