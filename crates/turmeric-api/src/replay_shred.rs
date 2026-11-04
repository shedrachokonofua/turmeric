//! Publishes a shred so every ingest replica can drop its retained replay
//! metadata. The API does not hold that metadata: each ingest process does.

use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use async_nats::Client;
use turmeric_protocol::replay_shred::{self, ReplayShredded};

/// The notice is best-effort, so its publish is bounded. A disconnected
/// client's `flush` waits for a reconnect that may never come; a shred must
/// not hang the route (or, before the audit commit, hold the audit
/// transaction's row lock and pooled connection) on that wait.
const NOTICE_TIMEOUT: Duration = Duration::from_secs(2);

/// Publishes one shred after the tombstone and key delete succeed. The payload
/// is the project and session ids; a fingerprint, chunk body or DEK never
/// appears in it. Returns an error on a publish failure or on exceeding
/// [`NOTICE_TIMEOUT`]; the caller logs it and still returns `204`.
pub async fn publish(client: &Client, project_id: &str, session_id: &str) -> Result<()> {
    let payload = serde_json::to_vec(&ReplayShredded {
        project_id: project_id.to_owned(),
        session_id: session_id.to_owned(),
    })
    .context("encoding the replay shred notice")?;
    tokio::time::timeout(NOTICE_TIMEOUT, async {
        client
            .publish(replay_shred::SUBJECT.to_owned(), payload.into())
            .await
            .context("publishing the replay shred notice")?;
        client
            .flush()
            .await
            .context("flushing the replay shred notice")
    })
    .await
    .map_err(|_| anyhow!("the replay shred notice timed out after {NOTICE_TIMEOUT:?}"))?
}
