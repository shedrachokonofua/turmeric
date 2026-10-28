//! Drives the durable `ch-writer` consumer. Each JetStream message is one SDK
//! batch: it is inserted under a dedup token derived from its stream sequence,
//! acked once the insert lands, naked with backoff when it fails, and
//! terminated when its payload can never decode.

use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow};
use async_nats::jetstream::{
    self, AckKind, ErrorCode,
    consumer::{AckPolicy, PullConsumer, pull},
    stream::{ConsumerError, ConsumerErrorKind},
};
use clickhouse::Client;
use futures_util::{FutureExt as _, StreamExt as _};
use turmeric_protocol::{
    STREAM_NAME, SubjectKind, ingest_subject, ingested::*, replay_index::IngestedReplayIndex,
};
use turmeric_telemetry::Metrics;

use crate::insert::insert_batch;

/// Long enough that a slow insert is not redelivered while it is still running.
const ACK_WAIT: Duration = Duration::from_secs(30);
/// Lag is a gauge for the exporter, not a per-batch signal: polling
/// `consumer.info()` once per delivery would add two JetStream round trips to
/// every insert and grow with ingest rate.
const LAG_POLL: Duration = Duration::from_secs(5);
const MAX_NAK_DELAY: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct WriterSettings {
    pub consumer_name: String,
    pub projects: std::sync::Arc<turmeric_control::RetentionCache>,
    pub metrics: Metrics,
    pub object_storage: Option<turmeric_objects::Storage>,
    pub symbolicator: std::sync::Arc<tokio::sync::Mutex<turmeric_symbolicate::Symbolicator>>,
}

/// How a delivered message must be settled once its batch has been handled.
#[derive(Debug, PartialEq, Eq)]
pub enum Disposition {
    /// The batch is stored.
    Ack,
    /// The insert failed; JetStream redelivers the message after this delay.
    Nak(Duration),
    /// The payload can never be stored, so redelivering it would never help.
    Term,
}

/// The server's code for a consumer name already in use, which means the
/// consumer must be updated rather than created.
const CONSUMER_ALREADY_EXISTS: ErrorCode = ErrorCode(10148);

fn is_consumer_exists(err: &ConsumerError) -> bool {
    matches!(
        err.kind(),
        ConsumerErrorKind::JetStream(err) if err.kind() == CONSUMER_ALREADY_EXISTS
    )
}

/// Identifies one stored batch for ClickHouse's insert deduplication. The
/// creation time of the stream is included so a stream that is deleted and
/// recreated can never produce a token that matches an old insert.
pub fn dedup_token(stream_created_unix_nanos: i128, first_seq: u64, last_seq: u64) -> String {
    format!("{STREAM_NAME}@{stream_created_unix_nanos}:{first_seq}-{last_seq}")
}

/// Consumes all projects on one durable pull consumer per channel.
pub async fn run(
    js: jetstream::Context,
    client: Client,
    settings: WriterSettings,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let shutdown = shutdown.shared();
    futures_util::future::try_join_all(
        [
            SubjectKind::Events,
            SubjectKind::Network,
            SubjectKind::Errors,
            SubjectKind::Vitals,
            SubjectKind::ReplayIndex,
            SubjectKind::Warnings,
        ]
        .into_iter()
        .map(|channel| {
            let mut settings = settings.clone();
            if channel != SubjectKind::Events {
                settings.consumer_name = format!("{}-{}", settings.consumer_name, channel.as_str());
            }
            run_channel(
                js.clone(),
                client.clone(),
                settings,
                channel,
                shutdown.clone(),
            )
        }),
    )
    .await?;
    Ok(())
}

async fn run_channel(
    js: jetstream::Context,
    client: Client,
    settings: WriterSettings,
    channel: SubjectKind,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let stream = js
        .get_stream(STREAM_NAME)
        .await
        .context("looking up the ingest stream")?;
    let created_nanos = stream.cached_info().created.unix_timestamp_nanos();
    let config = pull::Config {
        durable_name: Some(settings.consumer_name.clone()),
        filter_subject: ingest_subject("*", channel),
        ack_policy: AckPolicy::Explicit,
        ack_wait: ACK_WAIT,
        ..Default::default()
    };
    let mut consumer = match stream.create_consumer(config.clone()).await {
        Ok(consumer) => consumer,
        Err(err) if is_consumer_exists(&err) => stream
            .update_consumer(config)
            .await
            .with_context(|| format!("updating consumer {}", settings.consumer_name))?,
        Err(err) => {
            return Err(err)
                .with_context(|| format!("creating consumer {}", settings.consumer_name));
        }
    };
    // One API call per poll, not per batch. `interval`'s first tick is
    // immediate, so lag is recorded as soon as the consumer exists; Delay
    // keeps a slow insert from bunching missed ticks into a burst.
    let mut lag_poll = tokio::time::interval(LAG_POLL);
    lag_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut messages = consumer
        .messages()
        .await
        .context("starting the consumer's message stream")?;
    tokio::pin!(shutdown);
    loop {
        let next = tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            _ = lag_poll.tick() => {
                record_lag(&mut consumer, &settings).await;
                continue;
            }
            next = messages.next() => next,
        };
        let message = next
            .ok_or_else(|| anyhow!("consumer {} stopped delivering", settings.consumer_name))?
            .context("receiving from the consumer")?;
        deliver(&client, &settings, created_nanos, &message).await?;
    }
}

async fn record_lag(consumer: &mut PullConsumer, settings: &WriterSettings) {
    match consumer.info().await {
        Ok(info) => settings
            .metrics
            .record_consumer_lag(&settings.consumer_name, info.num_pending),
        Err(err) => tracing::debug!(error = %err, "ch-writer: consumer info for lag failed"),
    }
}

/// Stores the batch in `message` and settles the delivery accordingly.
pub async fn deliver(
    client: &Client,
    settings: &WriterSettings,
    created_nanos: i128,
    message: &jetstream::Message,
) -> Result<()> {
    let disposition = store(client, settings, created_nanos, message).await?;
    let kind = match disposition {
        Disposition::Ack => AckKind::Ack,
        Disposition::Nak(delay) => AckKind::Nak(Some(delay)),
        Disposition::Term => AckKind::Term,
    };
    message
        .ack_with(kind)
        .await
        .map_err(|err| anyhow!("settling a delivered batch: {err}"))
}

/// Inserts the batch in `message` and reports how the delivery should be
/// settled. It does not settle the message: [`deliver`] does that.
pub async fn store(
    client: &Client,
    settings: &WriterSettings,
    created_nanos: i128,
    message: &jetstream::Message,
) -> Result<Disposition> {
    let info = message
        .info()
        .map_err(|err| anyhow!("reading the message metadata: {err}"))?;
    let sequence = info.stream_sequence;
    macro_rules! decode {
        ($ty:ty) => {
            match serde_json::from_slice::<$ty>(&message.payload) {
                Ok(batch) => {
                    let retention = match settings.projects.resolve(&batch.project_id).await {
                        Ok(Some(retention)) => retention,
                        Ok(None) => {
                            settings.metrics.record_worker_resolution_error("unknown_project");
                            tracing::error!(sequence, project = %batch.project_id, "ch-writer: unknown project, dead-lettering batch");
                            return Ok(Disposition::Term);
                        }
                        Err(_) => {
                            settings.metrics.record_worker_resolution_error("database");
                            tracing::error!(sequence, project = %batch.project_id, "ch-writer: project lookup failed, retrying batch");
                            return Ok(Disposition::Nak(nak_delay(info.delivered)));
                        }
                    };
                    (batch, retention)
                },
                Err(err) => {
                    tracing::warn!(sequence, error = %err, "ch-writer: terminating undecodable batch");
                    return Ok(Disposition::Term);
                }
            }
        };
    }
    let token = dedup_token(created_nanos, sequence, sequence);
    let insert_started = Instant::now();
    let result = match message.subject.rsplit('.').next() {
        Some("events") => {
            let (batch, retention) = decode!(IngestedBatch);
            match insert_batch(client, &batch, &token, retention.retention_days).await {
                Ok(()) => {
                    crate::identity::process(
                        client,
                        settings.projects.pool(),
                        &batch,
                        retention.retention_days,
                        &settings.metrics,
                    )
                    .await
                }
                Err(err) => Err(err),
            }
        }
        Some("network") => {
            let (batch, retention) = decode!(IngestedNetwork);
            crate::capture::insert_network(client, &batch, &token, retention.network_days).await
        }
        Some("errors") => {
            let (batch, retention) = decode!(IngestedErrors);
            let mut symbolicator = settings.symbolicator.lock().await;
            let mut artifacts =
                crate::symbolicate::StoredMaps::new(settings.object_storage.clone());
            crate::capture::insert_errors(
                client,
                &batch,
                &token,
                retention.retention_days,
                &mut symbolicator,
                &mut artifacts,
            )
            .await
        }
        Some("vitals") => {
            let (batch, retention) = decode!(IngestedVitals);
            crate::capture::insert_vitals(client, &batch, &token, retention.retention_days).await
        }
        Some("replay_index") => {
            let (batch, retention) = decode!(IngestedReplayIndex);
            crate::capture::insert_replay(client, &batch, &token, retention.retention_days).await
        }
        Some("warnings") => {
            let (warning, retention) = decode!(turmeric_protocol::warnings::IngestionWarning);
            if !warning.valid()
                || message.subject.as_str()
                    != ingest_subject(&warning.project_id, SubjectKind::Warnings)
            {
                return Ok(Disposition::Term);
            }
            crate::warnings::insert(client, &warning, &token, retention.retention_days).await
        }
        _ => return Ok(Disposition::Term),
    };
    settings
        .metrics
        .record_clickhouse_insert(insert_started.elapsed(), result.is_err());
    match result {
        Ok(()) => Ok(Disposition::Ack),
        Err(err) => {
            tracing::warn!(token = %token, error = %format!("{err:#}"), "ch-writer: batch not written, retrying");
            Ok(Disposition::Nak(nak_delay(info.delivered)))
        }
    }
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
