//! Startup for the ingest role: connect, ensure the stream, then serve until a
//! shutdown signal. Takes plain values rather than the deployment config, so
//! the binary owns config parsing and this crate owns the running service.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream;

use crate::handler::{self, AppState};
use crate::pipeline::Limits;
use crate::stream::{self, StreamSettings};

/// The shared pre-scoping probe slot: `Some` while the window is open.
type ProbeSlot = Arc<Mutex<Option<async_nats::jetstream::stream::Stream>>>;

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
    /// Whether this process looks up pre-scoping message ids (spec §7 step 4).
    /// Off makes it a downgrade fence: it never claims a pre-scoping id, so an
    /// older release can run once the claims of probing replicas have expired.
    pub legacy_probe: bool,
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
    let stream = stream::ensure_stream(&js, &settings.stream)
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
    // A pre-scoping id belongs to a message stored before this process
    // started, and the stream's message count at startup says nothing about
    // whether an older replica is still publishing. A probing process therefore
    // runs the lookup for one duplicate window, which covers the dedupe lifetime
    // of every message that predates it. A process with `legacy_probe` off
    // never claims a pre-scoping id: that is the downgrade fence (spec §7
    // step 4). The slot stays empty, the quota hook is not installed, and the
    // prepare-time preflight refuses an oversize channel without probing it.
    let probe_legacy = Arc::new(Mutex::new(None));
    if settings.legacy_probe {
        *probe_legacy.lock().expect("legacy probe lock") = Some(stream.clone());
        // The quota adapter runs the prepare-time size preflight against the
        // same slot the request path uses, so a closed window stops both.
        quota.set_legacy_probe(js.clone(), Arc::clone(&probe_legacy));
        tokio::spawn(hold_probe_window(stream, Arc::clone(&probe_legacy)));
    }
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
        // Empty while this process does not probe: every channel then goes
        // straight to its scoped id, and the window closes after duplicate_window.
        legacy_probe: Arc::clone(&probe_legacy),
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

/// Keeps the probe slot open while the stream's duplicate window is live. The
/// stream's window is authoritative: ingest and the worker both converge the
/// shared stream onto their config, so another role can widen it after this
/// process starts. Re-reading it every 30 s makes the probe cover the window
/// the stream actually enforces, and re-arms it if the window grows.
async fn hold_probe_window(mut stream: async_nats::jetstream::stream::Stream, slot: ProbeSlot) {
    let started = tokio::time::Instant::now();
    let mut refresh = tokio::time::interval(Duration::from_secs(30));
    loop {
        refresh.tick().await;
        let Ok(info) = stream.info().await else {
            continue;
        };
        let open = probe_open(started.elapsed(), info.config.duplicate_window);
        let mut probe = slot.lock().expect("legacy probe lock");
        if open {
            if probe.is_none() {
                *probe = Some(stream.clone());
            }
        } else {
            *probe = None;
        }
    }
}

/// Whether a process started `elapsed` ago still needs the pre-scoping probe:
/// it must cover the duplicate window the stream currently enforces.
fn probe_open(elapsed: Duration, window: Duration) -> bool {
    elapsed < window
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_probe_covers_the_stream_window() {
        assert!(probe_open(
            Duration::from_secs(3599),
            Duration::from_secs(3600)
        ));
        assert!(!probe_open(
            Duration::from_secs(3600),
            Duration::from_secs(3600)
        ));
        assert!(probe_open(
            Duration::from_secs(3600),
            Duration::from_secs(7200)
        ));
    }
}
