//! Turmeric's own telemetry (spec §18): structured logs and spans via
//! `tracing`, exported as OTLP traces and metrics when configured, following
//! daimyo's `daimyo-telemetry` pattern. Product events never go through
//! telemetry (decision 5); this crate only observes Turmeric itself.
//!
//! # Roles and initialisation
//!
//! `bins/turmeric` calls [`init`] once per role (`ingest`, `worker`, `api`,
//! `migrate`) before any other work and holds the returned [`Guard`] until
//! the role exits, so buffered spans and metrics flush on shutdown. The
//! process-wide [`Metrics`] are obtained from [`metrics`] after `init`, or
//! constructed with [`Metrics::in_memory`] in tests.
//!
//! Logs always go to stderr as one JSON object per line, filtered by
//! `RUST_LOG` (default `info`). Each signal exports with the standard
//! OTLP/HTTP batch exporters when `OTEL_EXPORTER_OTLP_ENDPOINT` or its own
//! `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `..._METRICS_ENDPOINT` is set;
//! otherwise nothing leaves the process and only the stderr logs remain.
//! The resource is
//! `service.name = turmeric-<role>` and `service.version` from this crate;
//! `OTEL_RESOURCE_ATTRIBUTES` adds attributes but cannot rename the service.
//! `OTEL_TRACES_SAMPLER` is honoured by the SDK.
//!
//! The OTLP exporters stay small (§23: idle RSS under ~100 MiB per role):
//! `BatchSpanProcessor` (queue 2048, batch 512) and `PeriodicReader` (60s,
//! the SDK default, overridable with `OTEL_METRIC_EXPORT_INTERVAL`) on the
//! SDK's own threads — never one task per span or metric.
//!
//! # Metrics
//!
//! Instruments are `turmeric.*` (OTLP carries the dotted names; a backend
//! may normalize them, e.g. to `turmeric_ingest_batches_accepted_total`).
//! Recording methods on [`Metrics`] are cheap no-ops until a recorder is
//! installed, so call sites never branch on whether telemetry is enabled.
//!
//! Query jobs record lifecycle through the same handle: queued and run
//! duration, rows read, and cancellations. Labels are the bounded outcome
//! only. Project, principal, insight and query id never become labels.
//!
//! | Instrument | Kind | Labels | Recorded by |
//! |---|---|---|---|
//! | `turmeric.ingest.batches_accepted` | counter | — | ingest: batch published + `PubAck` |
//! | `turmeric.ingest.events_accepted` | counter | — | ingest: events in the accepted batch |
//! | `turmeric.ingest.batches_rejected` | counter | `reason` = `Rejection::error_key()` | ingest: every rejection |
//! | `turmeric.ingest.warnings` | counter | `project`, `reason` | ingest: warning PubAck received (request attempts, including retries) |
//! | `turmeric.ingest.request_duration` | histogram (s) | — | ingest: `POST /_turmeric/e` handling |
//! | `turmeric.nats.publish_duration` | histogram (s) | `stage` = `publish` | ingest: accepted batch publish + `PubAck` waits |
//! | `turmeric.ingest.quota_retained_bytes` | gauge | — | ingest: accounted bytes in the process-wide quota retention budget |
//! | `turmeric.ch_writer.consumer_lag` | gauge | `consumer` | worker: pending (`num_pending`) polled from consumer info |
//! | `turmeric.clickhouse.insert_duration` | histogram (s) | — | worker: one `insert_batch` call |
//! | `turmeric.clickhouse.insert_errors` | counter | — | worker: failed `insert_batch` calls |
//! | `turmeric.worker.dead_lettered` | counter | `channel` | worker: batches that failed every delivery and were terminated |
//! | `turmeric.query.job.queued_duration` | histogram (s) | `outcome` = `succeeded`\|`failed`\|`cancelled`\|`lease_lost` | api runner: enqueue to the attempt's start |
//! | `turmeric.query.job.run_duration` | histogram (s) | `outcome` | api runner: the attempt's start to its end |
//! | `turmeric.query.job.rows_read` | counter | — | api runner: ClickHouse `read_rows` of a succeeded attempt's insight query; failed and cancelled attempts add nothing |
//! | `turmeric.query.job.cancelled` | counter | — | api runner: an attempt stopped by cancellation or expiry |
//! | `turmeric.sql.duration` | histogram (s) | `outcome` = `ok`\|`readonly`\|`timeout`\|`too_many_rows`\|`memory_limit`\|`quota`\|`query_failed` | api: one raw SQL statement. No project, principal or statement text |
//! | `turmeric.query.cache` | counter | `result` = `hit`\|`miss` | api: an insight submission served from the in-process result cache, or not |
//!
//! Tests record against [`Snapshot`] instead of an exporter: build
//! [`Metrics::in_memory`] (or `init` with `Config::in_memory()` in the
//! telemetry crate's own tests) and assert exact counter values, histogram
//! counts and label sets after driving the real code path.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider as _, ObservableGauge};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{BatchConfigBuilder, BatchSpanProcessor, SdkTracerProvider};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::FilterFn;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// Standard endpoint env var; per-signal `OTEL_EXPORTER_OTLP_*_ENDPOINT`
/// variants are read by the OTLP exporter itself.
const ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
/// Bounds the span exporter's queue (§23): a stalled collector drops spans
/// instead of growing the role's RSS.
const MAX_SPAN_QUEUE: usize = 2048;
const MAX_SPAN_BATCH: usize = 512;

// ---------------------------------------------------------------------------
// Configuration

/// Where telemetry goes for one role. Built from the environment with
/// [`Config::from_env`]; tests use [`Config::in_memory`].
#[derive(Debug, Clone)]
pub struct Config {
    /// `turmeric-<role>`, e.g. `turmeric-ingest`.
    pub service_name: String,
    /// Crate/binary version, recorded as `service.version`.
    pub version: String,
    /// Export spans. On when `OTEL_EXPORTER_OTLP_ENDPOINT` or
    /// `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set; the exporter reads the
    /// endpoint and protocol from the environment itself.
    pub export_traces: bool,
    /// Export metrics. On when `OTEL_EXPORTER_OTLP_ENDPOINT` or
    /// `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` is set.
    pub export_metrics: bool,
}

impl Config {
    /// Builds the config for `role`. Each signal exports when the generic
    /// `OTEL_EXPORTER_OTLP_ENDPOINT` or its own
    /// `OTEL_EXPORTER_OTLP_{TRACES,METRICS}_ENDPOINT` is set.
    pub fn from_env(role: &str) -> Self {
        let set = |name: &str| {
            std::env::var(name)
                .ok()
                .is_some_and(|value| !value.is_empty())
        };
        let endpoint = set(ENDPOINT_ENV);
        Self {
            service_name: format!("turmeric-{role}"),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            export_traces: endpoint || set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"),
            export_metrics: endpoint || set("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"),
        }
    }

    /// No export: spans go nowhere, metrics aggregate in memory and are
    /// read back through the [`Metrics`] handle from [`init`].
    pub fn in_memory(role: &str) -> Self {
        Self {
            service_name: format!("turmeric-{role}"),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            export_traces: false,
            export_metrics: false,
        }
    }

    fn resource(&self) -> Resource {
        // Env first, identity last: `with_*` merges in call order and a later
        // value wins, so `OTEL_RESOURCE_ATTRIBUTES` cannot rename the service.
        Resource::builder_empty()
            .with_detector(Box::new(
                opentelemetry_sdk::resource::EnvResourceDetector::new(),
            ))
            .with_attribute(KeyValue::new("service.version", self.version.clone()))
            .with_service_name(self.service_name.clone())
            .build()
    }
}

// ---------------------------------------------------------------------------
// Initialisation

/// Flushes providers on drop. Dropping it early loses buffered telemetry,
/// so a role holds it for its whole lifetime.
#[must_use = "dropping the guard flushes OTLP exporters; hold it until the role exits"]
pub struct Guard {
    tracer_provider: Option<SdkTracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
    metrics: Metrics,
}

impl Guard {
    fn flush(&self) {
        if let Some(provider) = &self.tracer_provider {
            let _ = provider.force_flush();
        }
        if let Some(provider) = &self.meter_provider {
            let _ = provider.force_flush();
        }
    }

    /// The metrics this init installed. [`metrics`] returns the same handle
    /// until a later init replaces the process-wide one.
    pub fn metrics(&self) -> Metrics {
        self.metrics.clone()
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.flush();
        if let Some(provider) = self.tracer_provider.take() {
            let _ = provider.shutdown();
        }
        if let Some(provider) = self.meter_provider.take() {
            let _ = provider.shutdown();
        }
    }
}

static GLOBAL: std::sync::RwLock<Option<Metrics>> = std::sync::RwLock::new(None);

/// The process-wide metrics handle. After [`init`] it is the handle that
/// init installed (the latest one, if init ran again). Before `init` it is
/// a no-op, so library crates can record unconditionally.
pub fn metrics() -> Metrics {
    GLOBAL
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .unwrap_or_else(|| Metrics {
            recorder: Arc::new(Recorder::Noop),
        })
}

/// Installs the JSON stderr logger and, for each signal whose export flag is
/// set, the matching OTLP batch exporter and global provider. Returns the
/// flush [`Guard`]; its [`Guard::metrics`] is the handle this call installed.
///
/// With neither flag set nothing leaves the process: there is no tracer, so
/// spans stay on stderr only, and metrics aggregate in memory. A second call
/// replaces the process-wide metrics handle (so a restarted role records into
/// the new one). The tracing subscriber is first-wins: `try_init` leaves the
/// subscriber from the first call in place. An enabled initialization still
/// calls `global::set_tracer_provider` and `global::set_meter_provider` on
/// every call, including a repeat, so those globals follow the latest enabled
/// init rather than staying on the first one.
pub fn init(config: &Config) -> Guard {
    let resource = config.resource();
    let tracer_provider = config
        .export_traces
        .then(|| build_tracer_provider(&resource));
    let meter_provider = config
        .export_metrics
        .then(|| build_meter_provider(&resource));
    let instruments = Arc::new(Instruments::new(match &meter_provider {
        Some(provider) => MeterProviderHandle::Otlp(provider.clone()),
        None => MeterProviderHandle::InMemory,
    }));
    let recorder: Arc<Recorder> = if tracer_provider.is_some() {
        Arc::new(Recorder::Otlp(instruments))
    } else {
        Arc::new(Recorder::InMemory(instruments))
    };
    let metrics_handle = Metrics {
        recorder: recorder.clone(),
    };
    *GLOBAL
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(metrics_handle.clone());

    // async-nats 0.50 traces the CONNECT frame, including user, password and
    // token, at this target. The directive reduces its callsite interest;
    // allow_async_nats_event is the hard cap because RUST_LOG field filters
    // can otherwise re-enable the event.
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"))
        .add_directive(
            "async_nats::connection=info"
                .parse()
                .expect("static EnvFilter directive"),
        );
    let fmt_layer = tracing_subscriber::fmt::layer()
        .json()
        .with_writer(std::io::stderr);
    // A repeated init (tests, embedded use) must not panic on the already
    // installed subscriber; the first subscriber wins.
    match &tracer_provider {
        Some(provider) => {
            let tracer = provider.tracer(config.service_name.clone());
            let _ = tracing_subscriber::registry()
                .with(FilterFn::new(allow_async_nats_event))
                .with(filter)
                .with(fmt_layer)
                .with(tracing_opentelemetry::layer().with_tracer(tracer))
                .try_init();
            global::set_tracer_provider(provider.clone());
        }
        None => {
            let _ = tracing_subscriber::registry()
                .with(FilterFn::new(allow_async_nats_event))
                .with(filter)
                .with(fmt_layer)
                .try_init();
        }
    }
    if let Some(provider) = &meter_provider {
        global::set_meter_provider(provider.clone());
    }
    Guard {
        tracer_provider,
        meter_provider,
        metrics: metrics_handle,
    }
}

/// Drop the pinned NATS client's protocol traces, which include the CONNECT
/// frame with the user, password or token. EnvFilter field directives can
/// re-enable the target, so this layer is the hard cap.
fn allow_async_nats_event(metadata: &tracing::Metadata<'_>) -> bool {
    !(metadata.target().starts_with("async_nats::connection")
        && *metadata.level() > tracing::Level::INFO)
}

fn build_tracer_provider(resource: &Resource) -> SdkTracerProvider {
    let exporter = SpanExporter::builder()
        .with_http()
        .build()
        .expect("OTLP span exporter builds from the OTEL environment");
    SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_span_processor(
            BatchSpanProcessor::builder(exporter)
                .with_batch_config(
                    BatchConfigBuilder::default()
                        .with_max_queue_size(MAX_SPAN_QUEUE)
                        .with_max_export_batch_size(MAX_SPAN_BATCH)
                        .build(),
                )
                .build(),
        )
        .build()
}

fn build_meter_provider(resource: &Resource) -> SdkMeterProvider {
    let exporter = MetricExporter::builder()
        .with_http()
        .build()
        .expect("OTLP metric exporter builds from the OTEL environment");
    let reader = PeriodicReader::builder(exporter).build();
    SdkMeterProvider::builder()
        .with_resource(resource.clone())
        .with_reader(reader)
        .build()
}

// ---------------------------------------------------------------------------
// Recorders: where a recording lands. Exactly three backends, chosen at init.

enum MeterProviderHandle {
    InMemory,
    Otlp(SdkMeterProvider),
}

enum Recorder {
    /// Before `init`: recordings are dropped.
    Noop,
    /// SDK instruments plus an owned in-memory aggregation, so tests assert
    /// exact values without an exporter round-trip. No OTLP export.
    InMemory(Arc<Instruments>),
    /// Instruments attached to at least one OTLP provider.
    Otlp(Arc<Instruments>),
}
impl Recorder {
    fn instruments(&self) -> Option<&Instruments> {
        match self {
            Recorder::Noop => None,
            Recorder::InMemory(instruments) | Recorder::Otlp(instruments) => Some(instruments),
        }
    }
}

/// OTel instruments plus the in-memory view of the same recordings. The OTel
/// counter/histogram/gauge and the snapshot entries are updated from the
/// same call, so a test snapshot can never disagree with what would export.
struct Instruments {
    batches_accepted: Counter<u64>,
    events_accepted: Counter<u64>,
    batches_rejected: Counter<u64>,
    ingest_warnings: Counter<u64>,
    replay_bytes_raw: Counter<u64>,
    replay_bytes_stored: Counter<u64>,
    replay_bytes_deduped: Counter<u64>,
    ingest_request_duration: Histogram<f64>,
    nats_publish_duration: Histogram<f64>,
    clickhouse_insert_duration: Histogram<f64>,
    clickhouse_insert_errors: Counter<u64>,
    worker_resolution_errors: Counter<u64>,
    identity_rejected: Counter<u64>,
    worker_dead_lettered: Counter<u64>,
    http_request_duration: Histogram<f64>,
    symbolication_cache: Counter<u64>,
    symbolication_duration: Histogram<f64>,
    query_job_queued_duration: Histogram<f64>,
    query_job_run_duration: Histogram<f64>,
    query_job_rows_read: Counter<u64>,
    query_job_cancelled: Counter<u64>,
    sql_duration: Histogram<f64>,
    query_cache: Counter<u64>,
    /// The gauge handles; the meter provider owns their callbacks.
    _consumer_lag: ObservableGauge<u64>,
    lag: Arc<Mutex<BTreeMap<String, u64>>>,
    _quota_retained: ObservableGauge<u64>,
    quota_retained: Arc<AtomicU64>,
    snapshot: Arc<Mutex<SnapshotData>>,
}

impl Instruments {
    fn new(handle: MeterProviderHandle) -> Self {
        let provider = match &handle {
            // A provider with no reader never exports; its instruments only
            // need to exist so recording calls are uniform. Aggregation for
            // tests lives in `snapshot`, not in SDK collection.
            MeterProviderHandle::InMemory => SdkMeterProvider::builder().build(),
            MeterProviderHandle::Otlp(provider) => provider.clone(),
        };
        let meter: Meter = provider.meter("turmeric");
        let lag = Arc::new(Mutex::new(BTreeMap::<String, u64>::new()));
        let callback_lag = Arc::clone(&lag);
        let consumer_lag = meter
            .u64_observable_gauge("turmeric.ch_writer.consumer_lag")
            .with_unit("{message}")
            .with_callback(move |observer| {
                if let Ok(values) = callback_lag.lock() {
                    for (consumer, pending) in values.iter() {
                        observer.observe(
                            *pending,
                            &[KeyValue::new("consumer", consumer.as_str().to_owned())],
                        );
                    }
                }
            })
            .build();
        let quota_retained = Arc::new(AtomicU64::new(0));
        let callback_retained = Arc::clone(&quota_retained);
        let quota_gauge = meter
            .u64_observable_gauge("turmeric.ingest.quota_retained_bytes")
            .with_unit("By")
            .with_callback(move |observer| {
                observer.observe(callback_retained.load(Ordering::Relaxed), &[]);
            })
            .build();
        Self {
            ingest_warnings: meter
                .u64_counter("turmeric.ingest.warnings")
                .with_unit("{warning}")
                .build(),
            batches_accepted: meter
                .u64_counter("turmeric.ingest.batches_accepted")
                .with_unit("{batch}")
                .build(),
            events_accepted: meter
                .u64_counter("turmeric.ingest.events_accepted")
                .with_unit("{event}")
                .build(),
            batches_rejected: meter
                .u64_counter("turmeric.ingest.batches_rejected")
                .with_unit("{batch}")
                .build(),
            ingest_request_duration: meter
                .f64_histogram("turmeric.ingest.request_duration")
                .with_unit("s")
                .build(),
            nats_publish_duration: meter
                .f64_histogram("turmeric.nats.publish_duration")
                .with_unit("s")
                .build(),
            clickhouse_insert_duration: meter
                .f64_histogram("turmeric.clickhouse.insert_duration")
                .with_unit("s")
                .build(),
            clickhouse_insert_errors: meter
                .u64_counter("turmeric.clickhouse.insert_errors")
                .with_unit("{error}")
                .build(),
            worker_resolution_errors: meter
                .u64_counter("turmeric.ch_writer.resolution_errors")
                .with_unit("{error}")
                .build(),
            worker_dead_lettered: meter
                .u64_counter("turmeric.worker.dead_lettered")
                .with_unit("{batch}")
                .build(),
            identity_rejected: meter
                .u64_counter("turmeric.identity.rejected")
                .with_unit("{mapping}")
                .build(),
            replay_bytes_raw: meter
                .u64_counter("turmeric.replay.bytes_raw")
                .with_unit("By")
                .build(),
            replay_bytes_stored: meter
                .u64_counter("turmeric.replay.bytes_stored")
                .with_unit("By")
                .build(),
            replay_bytes_deduped: meter
                .u64_counter("turmeric.replay.bytes_deduped")
                .with_unit("By")
                .build(),
            http_request_duration: meter
                .f64_histogram("turmeric.http.request_duration")
                .with_unit("s")
                .build(),
            symbolication_cache: meter.u64_counter("turmeric.symbolicate.cache").build(),
            symbolication_duration: meter
                .f64_histogram("turmeric.symbolicate.duration")
                .with_unit("s")
                .build(),
            query_job_queued_duration: meter
                .f64_histogram("turmeric.query.job.queued_duration")
                .with_unit("s")
                .build(),
            query_job_run_duration: meter
                .f64_histogram("turmeric.query.job.run_duration")
                .with_unit("s")
                .build(),
            query_job_rows_read: meter
                .u64_counter("turmeric.query.job.rows_read")
                .with_unit("{row}")
                .build(),
            query_job_cancelled: meter
                .u64_counter("turmeric.query.job.cancelled")
                .with_unit("{query}")
                .build(),
            sql_duration: meter
                .f64_histogram("turmeric.sql.duration")
                .with_unit("s")
                .build(),
            query_cache: meter
                .u64_counter("turmeric.query.cache")
                .with_unit("{lookup}")
                .build(),
            _consumer_lag: consumer_lag,
            lag,
            _quota_retained: quota_gauge,
            quota_retained,
            snapshot: Arc::new(Mutex::new(SnapshotData::default())),
        }
    }
}

// ---------------------------------------------------------------------------
// Snapshot: the in-memory view tests assert against.

#[derive(Default)]
struct SnapshotData {
    counters: BTreeMap<(String, Labels), u64>,
    histograms: BTreeMap<(String, Labels), HistogramData>,
    gauges: BTreeMap<(String, Labels), u64>,
}

#[derive(Default)]
struct HistogramData {
    count: u64,
    sum: f64,
}

/// Sorted label set identifying one series. Order is canonicalised so
/// `snapshot` lookups do not depend on call-site label order.
pub type Labels = Vec<(String, String)>;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut out: Labels = pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    out.sort();
    out
}

/// An exact, point-in-time view of everything recorded through a
/// [`Metrics`] handle: counter totals, histogram `(count, sum)` and gauge
/// values keyed by `(instrument, labels)`.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    counters: BTreeMap<(String, Labels), u64>,
    histograms: BTreeMap<(String, Labels), (u64, f64)>,
    gauges: BTreeMap<(String, Labels), u64>,
}

impl Snapshot {
    /// Total of counter `name` with exactly `label_pairs`, or 0.
    pub fn counter(&self, name: &str, label_pairs: &[(&str, &str)]) -> u64 {
        self.counters
            .get(&(name.to_owned(), labels(label_pairs)))
            .copied()
            .unwrap_or(0)
    }

    /// `(count, sum)` of histogram `name` with exactly `label_pairs`.
    pub fn histogram(&self, name: &str, label_pairs: &[(&str, &str)]) -> (u64, f64) {
        self.histograms
            .get(&(name.to_owned(), labels(label_pairs)))
            .copied()
            .unwrap_or((0, 0.0))
    }

    /// Current value of gauge `name` with exactly `label_pairs`, or 0.
    pub fn gauge(&self, name: &str, label_pairs: &[(&str, &str)]) -> u64 {
        self.gauges
            .get(&(name.to_owned(), labels(label_pairs)))
            .copied()
            .unwrap_or(0)
    }
}

// ---------------------------------------------------------------------------
// Metrics: the handle every role records through.

/// The metrics recorded by every role (table in the crate docs). Cheap to
/// clone; all clones record into the same instruments.
#[derive(Clone)]
pub struct Metrics {
    recorder: Arc<Recorder>,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let recorder = match self.recorder.as_ref() {
            Recorder::Noop => "noop",
            Recorder::InMemory(_) => "in-memory",
            Recorder::Otlp(_) => "otlp",
        };
        f.debug_struct("Metrics")
            .field("recorder", &recorder)
            .finish()
    }
}

/// Two handles are equal when they record into the same instruments (clones
/// of one handle, or the one process-wide handle), never by contents: a
/// snapshot is a point-in-time view, not the handle's identity.
impl PartialEq for Metrics {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.recorder, &other.recorder)
    }
}

impl Eq for Metrics {}

impl Metrics {
    /// A handle whose recordings aggregate in memory only. Two calls give
    /// independent handles; recordings never cross between them.
    pub fn in_memory() -> Self {
        Self {
            recorder: Arc::new(Recorder::InMemory(Arc::new(Instruments::new(
                MeterProviderHandle::InMemory,
            )))),
        }
    }

    /// Everything recorded through this handle so far.
    pub fn snapshot(&self) -> Snapshot {
        let Some(instruments) = self.recorder.instruments() else {
            return Snapshot::default();
        };
        let data = instruments
            .snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Snapshot {
            counters: data.counters.clone(),
            histograms: data
                .histograms
                .iter()
                .map(|(key, value)| (key.clone(), (value.count, value.sum)))
                .collect(),
            gauges: data.gauges.clone(),
        }
    }

    fn counter(
        &self,
        name: &'static str,
        instrument: &Counter<u64>,
        value: u64,
        label_pairs: Labels,
    ) {
        instrument.add(value, &otel_attrs(&label_pairs));
        if let Some(instruments) = self.recorder.instruments() {
            let mut data = instruments
                .snapshot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *data
                .counters
                .entry((name.to_owned(), label_pairs))
                .or_insert(0) += value;
        }
    }

    fn histogram(
        &self,
        name: &'static str,
        instrument: &Histogram<f64>,
        value: Duration,
        label_pairs: Labels,
    ) {
        let seconds = value.as_secs_f64();
        instrument.record(seconds, &otel_attrs(&label_pairs));
        if let Some(instruments) = self.recorder.instruments() {
            let mut data = instruments
                .snapshot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let entry = data
                .histograms
                .entry((name.to_owned(), label_pairs))
                .or_default();
            entry.count += 1;
            entry.sum += seconds;
        }
    }

    /// One batch was published and its `PubAck` received: `events` events.
    pub fn record_batch_accepted(&self, events: u64) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.ingest.batches_accepted",
            &instruments.batches_accepted,
            1,
            Vec::new(),
        );
        self.counter(
            "turmeric.ingest.events_accepted",
            &instruments.events_accepted,
            events,
            Vec::new(),
        );
    }
    /// One accepted replay chunk. `raw` is the decompressed JSON size before
    /// redaction and dedupe (zero on a retry). `stored` is ciphertext plus asset
    /// bytes this request wrote (zero when a retry stored nothing). `deduped` is
    /// extracted asset bytes already present; a retry adds nothing.
    pub fn record_replay_chunk(&self, raw: u64, stored: u64, deduped: u64) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.replay.bytes_raw",
            &instruments.replay_bytes_raw,
            raw,
            Vec::new(),
        );
        self.counter(
            "turmeric.replay.bytes_stored",
            &instruments.replay_bytes_stored,
            stored,
            Vec::new(),
        );
        self.counter(
            "turmeric.replay.bytes_deduped",
            &instruments.replay_bytes_deduped,
            deduped,
            Vec::new(),
        );
    }

    /// One parsed-map lookup. Labels are bounded: hit or miss, never tenant/URL.
    pub fn record_symbolication_cache(&self, hit: bool) {
        let Some(i) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.symbolicate.cache",
            &i.symbolication_cache,
            1,
            labels(&[("result", if hit { "hit" } else { "miss" })]),
        );
    }

    /// End-to-end error symbolication, including raw-frame fallbacks.
    pub fn record_symbolication(&self, duration: Duration) {
        let Some(i) = self.recorder.instruments() else {
            return;
        };
        self.histogram(
            "turmeric.symbolicate.duration",
            &i.symbolication_duration,
            duration,
            Vec::new(),
        );
    }

    /// One batch was refused; `reason` is `Rejection::error_key()`.
    pub fn record_batch_rejected(&self, reason: &str) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.ingest.batches_rejected",
            &instruments.batches_rejected,
            1,
            labels(&[("reason", reason)]),
        );
    }

    /// A privacy-safe warning reached JetStream. Counts attempts, not unique batches.
    pub fn record_ingest_warning(&self, project: &str, reason: &str) {
        let Some(i) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.ingest.warnings",
            &i.ingest_warnings,
            1,
            labels(&[("project", project), ("reason", reason)]),
        );
    }

    /// Wall time of one ingest request, accepted or rejected.
    pub fn record_ingest_request(&self, duration: Duration) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.histogram(
            "turmeric.ingest.request_duration",
            &instruments.ingest_request_duration,
            duration,
            Vec::new(),
        );
    }

    /// One accepted batch's serial NATS publication and `PubAck` waits.
    /// `stage` is `"publish"`.
    pub fn record_nats_publish(&self, stage: &str, duration: Duration) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.histogram(
            "turmeric.nats.publish_duration",
            &instruments.nats_publish_duration,
            duration,
            labels(&[("stage", stage)]),
        );
    }

    /// Pending messages for the `ch-writer` consumer, from consumer info.
    pub fn record_consumer_lag(&self, consumer: &str, pending: u64) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        if let Ok(mut lag) = instruments.lag.lock() {
            lag.insert(consumer.to_owned(), pending);
        }
        let mut data = instruments
            .snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        data.gauges.insert(
            (
                "turmeric.ch_writer.consumer_lag".to_owned(),
                labels(&[("consumer", consumer)]),
            ),
            pending,
        );
    }

    /// Accounted bytes currently held by the process-wide quota retention
    /// budget. A gauge: each call replaces the previous value.
    pub fn record_quota_retained_bytes(&self, bytes: u64) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        instruments.quota_retained.store(bytes, Ordering::Relaxed);
        let mut data = instruments
            .snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        data.gauges.insert(
            (
                "turmeric.ingest.quota_retained_bytes".to_owned(),
                Vec::new(),
            ),
            bytes,
        );
    }

    /// One ClickHouse insert attempt: its duration, and whether it failed.
    pub fn record_clickhouse_insert(&self, duration: Duration, failed: bool) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.histogram(
            "turmeric.clickhouse.insert_duration",
            &instruments.clickhouse_insert_duration,
            duration,
            Vec::new(),
        );
        if failed {
            self.counter(
                "turmeric.clickhouse.insert_errors",
                &instruments.clickhouse_insert_errors,
                1,
                Vec::new(),
            );
        }
    }

    /// A mapping refused by a bounded identity guard reason.
    pub fn record_identity_rejected(&self, reason: &str) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.identity.rejected",
            &instruments.identity_rejected,
            1,
            labels(&[("reason", reason)]),
        );
    }

    /// One fail-closed retention decision; `reason` is bounded to known lookup outcomes.
    pub fn record_worker_resolution_error(&self, reason: &str) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.ch_writer.resolution_errors",
            &instruments.worker_resolution_errors,
            1,
            labels(&[("reason", reason)]),
        );
    }

    /// One batch the worker dead-lettered after exhausting its redelivery
    /// budget. `channel` is the ingest channel (`events`, `network`, ...).
    pub fn record_worker_dead_lettered(&self, channel: &str) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.worker.dead_lettered",
            &instruments.worker_dead_lettered,
            1,
            labels(&[("channel", channel)]),
        );
    }

    /// One HTTP request to the api role. `route` is the matched route
    /// template (never the raw path, which would explode label cardinality),
    /// `status` the response status code.
    pub fn record_http_request(&self, route: &str, status: u16, duration: Duration) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        let status = status.to_string();
        self.histogram(
            "turmeric.http.request_duration",
            &instruments.http_request_duration,
            duration,
            labels(&[("route", route), ("status", status.as_str())]),
        );
    }

    /// One query-job attempt that reached a terminal observation.
    ///
    /// `outcome` is one of `succeeded`, `failed`, `cancelled`, `lease_lost`.
    /// `queued` is enqueue to the attempt's start; `ran` is that start to the
    /// observation. Neither duration nor `rows_read` carries a project,
    /// principal, insight or query id.
    pub fn record_query_job(&self, outcome: &str, queued: Duration, ran: Duration, rows_read: u64) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        let outcome_labels = labels(&[("outcome", outcome)]);
        self.histogram(
            "turmeric.query.job.queued_duration",
            &instruments.query_job_queued_duration,
            queued,
            outcome_labels.clone(),
        );
        self.histogram(
            "turmeric.query.job.run_duration",
            &instruments.query_job_run_duration,
            ran,
            outcome_labels,
        );
        self.counter(
            "turmeric.query.job.rows_read",
            &instruments.query_job_rows_read,
            rows_read,
            Vec::new(),
        );
    }

    /// One attempt stopped because it was cancelled or its lease expired.
    /// Counted without labels: the query id is not a metric dimension.
    pub fn record_query_cancelled(&self) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.query.job.cancelled",
            &instruments.query_job_cancelled,
            1,
            Vec::new(),
        );
    }

    /// One raw SQL statement. `outcome` is the bounded class in the crate
    /// table. The statement, the project and the principal are not labels.
    pub fn record_sql(&self, duration: Duration, outcome: &str) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.histogram(
            "turmeric.sql.duration",
            &instruments.sql_duration,
            duration,
            labels(&[("outcome", outcome)]),
        );
    }

    /// One in-process query-result lookup. `hit` served the stored JSON and
    /// did not compile; `miss` continued to compilation. The label is only
    /// that outcome: no project, insight or principal.
    pub fn record_query_cache(&self, hit: bool) {
        let Some(instruments) = self.recorder.instruments() else {
            return;
        };
        self.counter(
            "turmeric.query.cache",
            &instruments.query_cache,
            1,
            labels(&[("result", if hit { "hit" } else { "miss" })]),
        );
    }
}

fn otel_attrs(label_pairs: &[(String, String)]) -> Vec<KeyValue> {
    label_pairs
        .iter()
        .map(|(key, value)| KeyValue::new(key.clone(), value.clone()))
        .collect()
}
