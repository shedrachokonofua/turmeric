//! Cross-role notice that a session was crypto-shredded.
//!
//! `DELETE …/replay` runs in the API role. Retained replay quota metadata is
//! local to each ingest process, so the API cannot drop it in process. After
//! the tombstone and key delete succeed, the API publishes one
//! [`ReplayShredded`] on [`SUBJECT`]. Every ingest replica subscribes and
//! evicts that session's retained replay entries from its own budget.
//!
//! The payload names the session, never a chunk body, fingerprint, or DEK.
//! Core NATS (not JetStream): a replica that is down keeps its entries until
//! they expire, which is the same admission as an ordinary eviction.

use serde::{Deserialize, Serialize};

/// `turmeric.replay.shred`. One token, so a subscriber of this subject cannot
/// observe ingest traffic and a subscriber of `turmeric.ingest.>` cannot
/// observe a shred.
pub const SUBJECT: &str = "turmeric.replay.shred";

/// One successful shred. `project_id` is the ClickHouse project id the object
/// key and the retention index use, not the control-plane UUID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayShredded {
    pub project_id: String,
    pub session_id: String,
}
