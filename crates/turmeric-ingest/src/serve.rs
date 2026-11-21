//! Startup for the ingest role: connect, ensure the stream, then serve until a
//! shutdown signal. Takes plain values rather than the deployment config, so
//! the binary owns config parsing and this crate owns the running service.

use std::future::Future;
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
    /// Client authentication parsed from the URL userinfo.
    pub nats_options: async_nats::ConnectOptions,
    pub listen: SocketAddr,
    pub stream: StreamSettings,
    pub limits: Limits,
    pub body_timeout: Duration,
    /// The control-plane cache. Required: every request resolves its project
    /// and signing keys from the database.
    pub projects: Arc<turmeric_control::ProjectCache>,
    /// Object storage and the replay KEKs. `None` keeps the chunk route
    pub objects: Option<turmeric_objects::Storage>,
    pub replay: Option<handler::ReplayState>,
    /// Settings and usage reads for the process-scoped quota evaluator.
    pub quota_source: Arc<dyn crate::quota::Source>,
    /// Byte bound for the process-wide retained quota decisions
    /// (`[ingest] quota_retention_bytes`).
    pub quota_retention_bytes: usize,
}

/// Connects, ensures the stream, and serves until `shutdown` resolves.
///
/// `max_payload` is read after connecting, because the client only learns the
/// server's limit from the INFO handshake.
pub async fn serve(
    settings: ServeSettings,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let client = settings
        .nats_options
        .connect(&settings.nats_url)
        .await
        .with_context(|| format!("connecting to NATS at {}", settings.nats_url))?;
    let max_payload = client.server_info().max_payload;
    let js = jetstream::new(client.clone());
    stream::ensure_stream(&js, &settings.stream)
        .await
        .context("ensuring the ingest stream")?;

    let max_raw_bytes = settings.limits.max_raw_bytes;
    let clock = Arc::new(crate::quota::UtcClock);
    let evaluator = Arc::new(crate::quota::Evaluator::new(
        settings.quota_source,
        clock.clone(),
    ));
    let metrics = turmeric_telemetry::metrics();
    let retention = Arc::new(crate::retention::Retention::new(
        settings.quota_retention_bytes,
        metrics.clone(),
    ));
    let quota = Arc::new(crate::batch_quota::Adapter::new(
        evaluator.clone(),
        clock.clone(),
        retention.clone(),
    ));
    let replay_quota = Arc::new(crate::replay_quota::Adapter::new(
        evaluator, clock, retention,
    ));
    // The API role publishes shreds; this process drops its own retained
    // replay entries. The task ends with the HTTP server.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let shreds = tokio::spawn(crate::replay_shred::listen(
        client,
        Arc::clone(&replay_quota),
        shutdown_rx,
    ));
    // One gate per process, shared by every router clone. The capacity is a
    // fixed ingest contract, not a config value.
    let batch_gate = handler::BatchGate::new();
    let state = AppState {
        limits: Arc::new(settings.limits),
        projects: settings.projects,
        jetstream: js,
        body_timeout: settings.body_timeout,
        max_raw_bytes,
        max_payload,
        metrics,
        objects: settings.objects,
        replay: settings.replay,
        quota,
        batch_gate,
        replay_quota,
    };
    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .with_context(|| format!("binding {}", settings.listen))?;
    let served = axum::serve(listener, handler::router(state))
        .with_graceful_shutdown(shutdown)
        .await
        .context("serving HTTP");
    let _ = shutdown_tx.send(true);
    let _ = shreds.await;
    served
}
