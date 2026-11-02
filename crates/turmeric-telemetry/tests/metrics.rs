//! Behaviour tests for the crate's own aggregation: exact values after
//! known recordings, label separation, and init's no-export path. Exporter
//! wiring is not asserted — only what callers will observe.

use std::time::Duration;

use turmeric_telemetry::{Config, Metrics};

#[test]
fn counters_accumulate_per_label_set() {
    let metrics = Metrics::in_memory();
    metrics.record_batch_accepted(3);
    metrics.record_batch_accepted(2);
    metrics.record_batch_rejected("expired");
    metrics.record_batch_rejected("expired");
    metrics.record_batch_rejected("session_mismatch");

    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.counter("turmeric.ingest.batches_accepted", &[]), 2);
    assert_eq!(snapshot.counter("turmeric.ingest.events_accepted", &[]), 5);
    assert_eq!(
        snapshot.counter("turmeric.ingest.batches_rejected", &[("reason", "expired")]),
        2
    );
    assert_eq!(
        snapshot.counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "session_mismatch")]
        ),
        1
    );
    assert_eq!(
        snapshot.counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "bad_gzip")]
        ),
        0
    );
}

#[test]
fn an_in_memory_handle_records_nothing_into_another() {
    let first = Metrics::in_memory();
    let second = Metrics::in_memory();
    first.record_batch_accepted(4);
    assert_eq!(
        first
            .snapshot()
            .counter("turmeric.ingest.events_accepted", &[]),
        4
    );
    assert_eq!(
        second
            .snapshot()
            .counter("turmeric.ingest.events_accepted", &[]),
        0
    );
}

#[test]
fn histograms_count_and_sum_durations_per_label_set() {
    let metrics = Metrics::in_memory();
    metrics.record_ingest_request(Duration::from_millis(100));
    metrics.record_ingest_request(Duration::from_millis(300));
    metrics.record_nats_publish("submit", Duration::from_millis(10));
    metrics.record_nats_publish("puback", Duration::from_millis(50));
    metrics.record_nats_publish("puback", Duration::from_millis(50));

    let snapshot = metrics.snapshot();
    let (count, sum) = snapshot.histogram("turmeric.ingest.request_duration", &[]);
    assert_eq!(count, 2);
    assert!((sum - 0.4).abs() < 1e-9, "sum {sum}");
    let (count, sum) = snapshot.histogram("turmeric.nats.publish_duration", &[("stage", "puback")]);
    assert_eq!(count, 2);
    assert!((sum - 0.1).abs() < 1e-9, "sum {sum}");
    assert_eq!(
        snapshot.histogram("turmeric.nats.publish_duration", &[("stage", "submit")]),
        (1, 0.01)
    );
}

#[test]
fn clickhouse_insert_records_duration_and_only_counts_failures_as_errors() {
    let metrics = Metrics::in_memory();
    metrics.record_clickhouse_insert(Duration::from_millis(20), false);
    metrics.record_clickhouse_insert(Duration::from_millis(30), true);
    metrics.record_clickhouse_insert(Duration::from_millis(40), true);

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .histogram("turmeric.clickhouse.insert_duration", &[])
            .0,
        3
    );
    assert_eq!(
        snapshot.counter("turmeric.clickhouse.insert_errors", &[]),
        2
    );
}

#[test]
fn consumer_lag_gauge_keeps_the_latest_pending_per_consumer() {
    let metrics = Metrics::in_memory();
    metrics.record_consumer_lag("ch-writer", 17);
    metrics.record_consumer_lag("ch-writer", 3);
    metrics.record_consumer_lag("triggers", 9);

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.gauge(
            "turmeric.ch_writer.consumer_lag",
            &[("consumer", "ch-writer")]
        ),
        3
    );
    assert_eq!(
        snapshot.gauge(
            "turmeric.ch_writer.consumer_lag",
            &[("consumer", "triggers")]
        ),
        9
    );
}

#[test]
fn quota_retained_bytes_gauge_reports_the_latest_value() {
    let metrics = Metrics::in_memory();
    metrics.record_quota_retained_bytes(1024);
    assert_eq!(
        metrics
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[]),
        1024
    );
    metrics.record_quota_retained_bytes(7);
    assert_eq!(
        metrics
            .snapshot()
            .gauge("turmeric.ingest.quota_retained_bytes", &[]),
        7
    );
}

#[test]
fn dead_lettered_batches_are_counted_per_channel() {
    let metrics = Metrics::in_memory();
    metrics.record_worker_dead_lettered("events");
    metrics.record_worker_dead_lettered("events");
    metrics.record_worker_dead_lettered("network");

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.counter("turmeric.worker.dead_lettered", &[("channel", "events")]),
        2
    );
    assert_eq!(
        snapshot.counter("turmeric.worker.dead_lettered", &[("channel", "network")]),
        1
    );
    assert_eq!(
        snapshot.counter("turmeric.worker.dead_lettered", &[("channel", "vitals")]),
        0
    );
}

#[test]
fn http_requests_are_separated_by_route_and_status_not_raw_path() {
    let metrics = Metrics::in_memory();
    metrics.record_http_request("/api/v1/events", 200, Duration::from_millis(10));
    metrics.record_http_request("/api/v1/events", 200, Duration::from_millis(30));
    metrics.record_http_request("/api/v1/events", 401, Duration::from_millis(5));

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot.histogram(
            "turmeric.http.request_duration",
            &[("route", "/api/v1/events"), ("status", "200")]
        ),
        (2, 0.04)
    );
    assert_eq!(
        snapshot
            .histogram(
                "turmeric.http.request_duration",
                &[("route", "/api/v1/events"), ("status", "401")]
            )
            .0,
        1
    );
}

#[test]
fn init_without_an_endpoint_installs_in_memory_metrics_and_flushes() {
    let first = turmeric_telemetry::init(&Config::in_memory("ingest"));
    let metrics = turmeric_telemetry::metrics();
    assert_eq!(metrics, first.metrics());
    metrics.record_batch_rejected("origin_not_allowed");
    assert_eq!(
        metrics.snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "origin_not_allowed")]
        ),
        1
    );
    // A second init must not panic (the subscriber is already installed)
    // and replaces the process-wide handle. The first handle keeps its own
    // recordings.
    let second = turmeric_telemetry::init(&Config::in_memory("api"));
    assert_eq!(turmeric_telemetry::metrics(), second.metrics());
    assert_ne!(turmeric_telemetry::metrics(), first.metrics());
    turmeric_telemetry::metrics().record_batch_rejected("origin_not_allowed");
    assert_eq!(
        first.metrics().snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "origin_not_allowed")]
        ),
        1
    );
    assert_eq!(
        second.metrics().snapshot().counter(
            "turmeric.ingest.batches_rejected",
            &[("reason", "origin_not_allowed")]
        ),
        1
    );
}
