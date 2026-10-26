//! Startup for the ingest role: connect, ensure the stream, then serve until a
//! shutdown signal. Takes plain values rather than the deployment config, so
//! the binary owns config parsing and this crate owns the running service.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream;

use crate::handler::{self, AppState};
use crate::pipeline::Limits;
use crate::stream::{self, StreamSettings};

/// Everything the ingest role needs to start.
pub struct ServeSettings {
    pub nats_url: String,
    pub listen: SocketAddr,
    pub stream: StreamSettings,
    pub limits: Limits,
    pub body_timeout: Duration,
    /// Verified-key lookup by token `kid`. `None` means the kid is unknown.
    pub keys: BTreeMap<String, Vec<u8>>,
    pub projects: Option<Arc<turmeric_control::ProjectCache>>,
    /// Object storage and the replay KEKs. `None` keeps the chunk route
    /// answering 503, which is how a deployment without replay runs.
    pub objects: Option<turmeric_objects::Storage>,
    pub replay: Option<handler::ReplayState>,
}

/// Connects, ensures the stream, and serves until `shutdown` resolves.
///
/// `max_payload` is read after connecting, because the client only learns the
/// server's limit from the INFO handshake.
pub async fn serve(
    settings: ServeSettings,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let client = async_nats::connect(&settings.nats_url)
        .await
        .with_context(|| format!("connecting to NATS at {}", settings.nats_url))?;
    let max_payload = client.server_info().max_payload;
    let js = jetstream::new(client);
    stream::ensure_stream(&js, &settings.stream)
        .await
        .context("ensuring the ingest stream")?;

    let max_raw_bytes = settings.limits.max_raw_bytes;
    let state = AppState {
        limits: Arc::new(settings.limits),
        keys: Arc::new(move |kid: &str| settings.keys.get(kid).cloned()),
        projects: settings.projects,
        jetstream: Some(js),
        body_timeout: settings.body_timeout,
        max_raw_bytes,
        max_payload,
        metrics: turmeric_telemetry::metrics(),
        objects: settings.objects,
        replay: settings.replay,
    };
    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .with_context(|| format!("binding {}", settings.listen))?;
    axum::serve(listener, handler::router(state))
        .with_graceful_shutdown(shutdown)
        .await
        .context("serving HTTP")
}
