//! W3C Trace Context propagation over NATS JetStream headers (`turmeric-ingest`
//! producer → `turmeric-worker` consumer).
//!
//! - On publish (`turmeric-ingest`), creates a `PRODUCER` span and injects
//!   `traceparent` / `tracestate` into the NATS [`HeaderMap`] (respecting NATS's
//!   `max_payload` budget so boundary-sized batches are never rejected).
//! - On consume (`turmeric-worker`), creates a `CONSUMER` span: first delivery
//!   (`delivered <= 1`) parents directly to the producer context, while retries
//!   (`delivered > 1`) start a bounded root trace linked back to the originating
//!   producer [`SpanContext`](opentelemetry::trace::SpanContext) via an OTel span
//!   link.

use async_nats::header::HeaderMap;
pub use otel_kit_nats::{extract_context, inject_headers, inject_headers_bounded};

/// Creates a `PRODUCER` span for publishing a Turmeric ingest message to NATS
/// JetStream on `channel` (bounded channel name such as `"events"`, `"errors"`,
/// `"replay_index"`, `"warnings"`).
pub fn producer_span(channel: &str) -> tracing::Span {
    let destination = format!("turmeric.ingest.{channel}");
    otel_kit_nats::producer_span(channel, &destination)
}

/// Creates a `CONSUMER` span for processing a delivered JetStream message on
/// `channel`.
///
/// - On first delivery (`delivered <= 1`), attaches the extracted W3C context
///   as the direct parent span.
/// - On retry redelivery (`delivered > 1`), starts a fresh root span and adds
///   the originating producer span context as an OpenTelemetry span link so
///   retries stay bounded while preserving causality.
pub fn consumer_span(channel: &str, headers: Option<&HeaderMap>, delivered: i64) -> tracing::Span {
    let destination = format!("turmeric.ingest.{channel}");
    otel_kit_nats::consumer_span(channel, &destination, headers, delivered)
}

#[cfg(test)]
mod tests {
    use super::*;

    use opentelemetry::trace::{SpanId, SpanKind, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing_subscriber::filter::filter_fn;
    use tracing_subscriber::prelude::*;

    #[test]
    fn producer_injects_and_consumer_parents_first_delivery_and_links_retries() {
        otel_kit::install_global_propagator(&otel_kit::PropagatorConfig::default());
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("turmeric-nats-test"))
                .with_filter(filter_fn(|meta| meta.is_span())),
        );

        let mut headers = HeaderMap::new();
        tracing::subscriber::with_default(subscriber, || {
            let prod = producer_span("events");
            let _entered = prod.enter();
            assert!(inject_headers_bounded(&mut headers, 512));
            assert!(
                headers.get("traceparent").is_some(),
                "W3C traceparent must be injected into NATS headers"
            );
            drop(_entered);
            drop(prod);

            // First delivery: direct parent-child relationship.
            let first_consume = consumer_span("events", Some(&headers), 1);
            let _first_guard = first_consume.enter();
            drop(_first_guard);
            drop(first_consume);

            // Retry redelivery: fresh root trace with span link to originating producer.
            let retry_consume = consumer_span("events", Some(&headers), 2);
            let _retry_guard = retry_consume.enter();
            drop(_retry_guard);
            drop(retry_consume);
        });

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 3);

        let producer = spans
            .iter()
            .find(|s| s.name == "nats.publish events")
            .expect("producer span");
        assert_eq!(producer.span_kind, SpanKind::Producer);

        let consumers: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "nats.process events")
            .collect();
        assert_eq!(consumers.len(), 2);

        let first = consumers
            .iter()
            .find(|s| s.parent_span_id == producer.span_context.span_id())
            .expect("first delivery consumer must parent to producer");
        assert_eq!(first.span_kind, SpanKind::Consumer);
        assert_eq!(
            first.span_context.trace_id(),
            producer.span_context.trace_id()
        );
        assert!(first.links.links.is_empty());

        let retry = consumers
            .iter()
            .find(|s| s.parent_span_id == SpanId::INVALID)
            .expect("retry consumer must start a fresh bounded root span");
        assert_eq!(retry.span_kind, SpanKind::Consumer);
        assert_ne!(
            retry.span_context.trace_id(),
            producer.span_context.trace_id()
        );
        assert_eq!(retry.links.links.len(), 1);
        assert_eq!(
            retry.links.links[0].span_context.trace_id(),
            producer.span_context.trace_id()
        );
        assert_eq!(
            retry.links.links[0].span_context.span_id(),
            producer.span_context.span_id()
        );
    }

    #[test]
    fn bounded_injection_skips_when_payload_budget_is_tight() {
        otel_kit::install_global_propagator(&otel_kit::PropagatorConfig::default());
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("turmeric-nats-test"))
                .with_filter(filter_fn(|meta| meta.is_span())),
        );

        let mut headers = HeaderMap::new();
        tracing::subscriber::with_default(subscriber, || {
            let prod = producer_span("events");
            let _entered = prod.enter();
            assert!(
                !inject_headers_bounded(&mut headers, 10),
                "must skip traceparent when remaining max_payload budget is insufficient"
            );
            assert!(headers.get("traceparent").is_none());
        });
    }
}
