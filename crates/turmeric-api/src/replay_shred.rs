//! Publishes a shred so every ingest replica can drop its retained replay
//! metadata. The API does not hold that metadata: each ingest process does.

use anyhow::{Context, Result};
use async_nats::Client;
use turmeric_protocol::replay_shred::{self, ReplayShredded};

/// Publishes one shred after the tombstone and key delete succeed. The payload
/// is the project and session ids; a fingerprint, chunk body or DEK never
/// appears in it.
pub async fn publish(client: &Client, project_id: &str, session_id: &str) -> Result<()> {
    let payload = serde_json::to_vec(&ReplayShredded {
        project_id: project_id.to_owned(),
        session_id: session_id.to_owned(),
    })
    .context("encoding the replay shred notice")?;
    client
        .publish(replay_shred::SUBJECT.to_owned(), payload.into())
        .await
        .context("publishing the replay shred notice")?;
    client
        .flush()
        .await
        .context("flushing the replay shred notice")
}
