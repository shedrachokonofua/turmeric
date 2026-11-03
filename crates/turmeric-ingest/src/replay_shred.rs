//! Applies a replay shred published by the API role.
//!
//! Retention is process-local, and `DELETE …/replay` does not run here, so
//! each ingest replica subscribes to [`turmeric_protocol::replay_shred::SUBJECT`]
//! and drops that session's retained replay entries from its own budget. It
//! also flags admissions already preparing for that session; each such
//! admission drops its own entry after inserting, so the drop does not depend
//! on anything the retention budget could evict. The notice carries the
//! project and session ids only. A replica that misses it keeps the entries
//! until they expire, which is the same admission as an ordinary eviction:
//! the evaluator's reservation is not released.

use std::sync::Arc;

use async_nats::Client;
use futures_util::StreamExt as _;
use tokio::sync::watch;
use turmeric_protocol::replay_shred::{self, ReplayShredded};

use crate::replay_quota::Adapter;

/// Subscribes this process to shred notices and evicts matching replay entries
/// until `shutdown` closes. One subscription per replica: core NATS delivers
/// the notice to every subscriber, so two ingest processes each drop their own
/// copy.
pub async fn listen(client: Client, adapter: Arc<Adapter>, mut shutdown: watch::Receiver<bool>) {
    let mut messages = match client.subscribe(replay_shred::SUBJECT.to_owned()).await {
        Ok(messages) => messages,
        Err(error) => {
            tracing::error!(error = %error, "ingest: replay shred subscription failed");
            return;
        }
    };
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            message = messages.next() => {
                let Some(message) = message else {
                    break;
                };
                apply(&adapter, &message.payload);
            }
        }
    }
}

/// Evicts one notice. A payload that is not a shred is ignored: the subject is
/// internal, and a bad message must not drop an unrelated session.
fn apply(adapter: &Adapter, payload: &[u8]) {
    let Ok(notice) = serde_json::from_slice::<ReplayShredded>(payload) else {
        tracing::warn!("ingest: replay shred notice is not a session id");
        return;
    };
    if notice.project_id.is_empty() || notice.session_id.is_empty() {
        return;
    }
    adapter.note_shredded(&notice.project_id, &notice.session_id, chrono::Utc::now());
}
