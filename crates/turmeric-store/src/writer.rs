//! Drives the durable `ch-writer` consumer. Each JetStream message is one SDK
//! batch: it is inserted under a dedup token derived from its stream sequence,
//! acked once the insert lands, and naked with backoff when it does not.

use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, pull},
};
use clickhouse::Client;
use futures_util::StreamExt as _;
use turmeric_protocol::{
    STREAM_NAME, SubjectKind, ingest_subject, ingested::IngestedBatch,
};

use crate::insert::insert_batch;

/// Long enough that a slow insert is not redelivered while it is still running.
const ACK_WAIT: Duration = Duration::from_secs(30);
const MAX_NAK_DELAY: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterSettings {
    pub consumer_name: String,
    pub project_id: String,
    pub retention_days: u32,
}

/// Identifies one stored batch for ClickHouse's insert deduplication. The
/// creation time of the stream is included so a stream that is deleted and
/// recreated can never produce a token that matches an old insert.
pub fn dedup_token(stream_created_unix_nanos: i128, first_seq: u64, last_seq: u64) -> String {
    format!("{STREAM_NAME}@{stream_created_unix_nanos}:{first_seq}-{last_seq}")
}

/// Consumes batches for `settings.project_id` until `shutdown` resolves. The
/// stream must already exist; the caller creates it with
/// `turmeric_ingest::stream::ensure_stream`.
pub async fn run(
    js: jetstream::Context,
    client: Client,
    settings: WriterSettings,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let stream = js
        .get_stream(STREAM_NAME)
        .await
        .context("looking up the ingest stream")?;
    let created_nanos = stream.cached_info().created.unix_timestamp_nanos();
    let consumer = stream
        .get_or_create_consumer(
            &settings.consumer_name,
            pull::Config {
                durable_name: Some(settings.consumer_name.clone()),
                filter_subject: ingest_subject(&settings.project_id, SubjectKind::Events),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                ..Default::default()
            },
        )
        .await
        .with_context(|| format!("creating consumer {}", settings.consumer_name))?;
    let mut messages = consumer
        .messages()
        .await
        .context("starting the consumer's message stream")?;
    tokio::pin!(shutdown);
    loop {
        let next = tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            next = messages.next() => next,
        };
        let message = next
            .ok_or_else(|| anyhow!("consumer {} stopped delivering", settings.consumer_name))?
            .context("receiving from the consumer")?;
        write(&client, &settings, created_nanos, message).await?;
    }
}

async fn write(
    client: &Client,
    settings: &WriterSettings,
    created_nanos: i128,
    message: jetstream::Message,
) -> Result<()> {
    let (sequence, delivered) = {
        let info = message
            .info()
            .map_err(|err| anyhow!("reading the message metadata: {err}"))?;
        (info.stream_sequence, info.delivered)
    };
    let batch: IngestedBatch = match serde_json::from_slice(&message.payload) {
        Ok(batch) => batch,
        Err(err) => {
            // Permanent: ingest only publishes valid batches, so this payload
            // can never be written and retrying it would never succeed.
            eprintln!("ch-writer: terminating undecodable batch at sequence {sequence}: {err}");
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(|err| anyhow!("terminating an undecodable batch: {err}"))?;
            return Ok(());
        }
    };
    let token = dedup_token(created_nanos, sequence, sequence);
    match insert_batch(client, &batch, &token, settings.retention_days).await {
        Ok(()) => message
            .ack()
            .await
            .map_err(|err| anyhow!("acking a written batch: {err}"))?,
        Err(err) => {
            eprintln!("ch-writer: batch {token} not written, retrying: {err:#}");
            message
                .ack_with(AckKind::Nak(Some(nak_delay(delivered))))
                .await
                .map_err(|err| anyhow!("naking a batch that was not written: {err}"))?;
        }
    }
    Ok(())
}

/// Backoff for the nth delivery: 1 s, then doubling, capped at 60 s.
fn nak_delay(delivered: i64) -> Duration {
    let exponent = delivered.clamp(1, 7) - 1;
    Duration::from_secs(1u64 << exponent).min(MAX_NAK_DELAY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_token_names_the_stream_creation_and_the_sequence_range() {
        assert_eq!(
            dedup_token(1_700_000_000_000_000_000, 42, 42),
            "TURMERIC_INGEST@1700000000000000000:42-42"
        );
    }

    #[test]
    fn dedup_token_differs_when_the_stream_is_recreated() {
        assert_ne!(dedup_token(1, 7, 7), dedup_token(2, 7, 7));
    }

    #[test]
    fn nak_delay_doubles_then_caps_at_a_minute() {
        let delays: Vec<u64> = (1..=8).map(|n| nak_delay(n).as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60]);
    }

    #[test]
    fn nak_delay_treats_an_out_of_range_delivery_count_as_the_nearest_bound() {
        assert_eq!(nak_delay(0), Duration::from_secs(1));
        assert_eq!(nak_delay(i64::MAX), Duration::from_secs(60));
    }
}
