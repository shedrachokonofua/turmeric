//! Drives the durable `ch-writer` consumer. Each JetStream message is one SDK
//! batch: it is inserted under a dedup token derived from its stream sequence,
//! acked once the insert lands, naked with backoff while it fails, and
//! terminated when its payload can never decode or when it has used its whole
//! redelivery budget (spec §7, "dead-letter").
//!
//! A channel survives transport failures. A NATS restart ends the message
//! stream; the channel logs it, backs off and recreates the stream instead of
//! returning, so one broken lane cannot stall the other five.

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
/// Deliveries one batch may take before it is dead-lettered. The consumer's
/// `max_deliver` uses the same value, so the final attempt is settled by
/// [`disposition`] — after that JetStream would drop the message silently.
pub const MAX_DELIVER: i64 = 20;
/// Deliveries the server may leave outstanding to one consumer. Above the
/// server default of 1000 so a burst of NAK-delayed batches cannot stop the
/// consumer from fetching new messages for every project on the channel.
pub const MAX_ACK_PENDING: i64 = 2000;
/// Pause before recreating a message stream after a transport error. Short: a
/// restarted server is the usual cause and the backlog is waiting behind it.
const RETRY_DELAY: Duration = Duration::from_secs(1);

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
    let config = pull::Config {
        filter_subject: ingest_subject("*", channel),
        ack_policy: AckPolicy::Explicit,
        ack_wait: ACK_WAIT,
        max_deliver: MAX_DELIVER,
        max_ack_pending: MAX_ACK_PENDING,
        ..Default::default()
    };
    // The generation is fixed before the pull opens, and the consumer is
    // claimed for it. A delivery this pull buffers keeps that creation time
    // for its whole insert-and-settle. Any transport error rebinds rather than
    // reusing it: the pull is addressed by name, so after a gap it can come
    // back serving a stream recreated underneath.
    let mut generation = bind(&js, &config, &settings.consumer_name).await?;
    // One API call per poll, not per batch. `interval`'s first tick is
    // immediate, so lag is recorded as soon as the consumer exists; Delay
    // keeps a slow insert from bunching missed ticks into a burst.
    let mut lag_poll = tokio::time::interval(LAG_POLL);
    lag_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    // Every gap rebinds, not only a deleted consumer. A heartbeat miss or a
    // dropped subscription is long enough for the stream to be replaced, and
    // the pull that resumes is addressed by name, so it would deliver the new
    // generation under this one's token.
    loop {
        let mut messages = match generation.consumer.messages().await {
            Ok(messages) => messages,
            Err(err) => {
                tracing::warn!(
                    consumer = %settings.consumer_name,
                    error = %err,
                    "ch-writer: message stream failed to start, retrying"
                );
                tokio::select! {
                    biased;
                    () = &mut shutdown => return Ok(()),
                    () = tokio::time::sleep(RETRY_DELAY) => continue,
                }
            }
        };
        loop {
            let next = tokio::select! {
                biased;
                () = &mut shutdown => return Ok(()),
                _ = lag_poll.tick() => {
                    record_lag(&mut generation.consumer, &settings).await;
                    continue;
                }
                next = messages.next() => next,
            };
            let Some(delivered) = next else {
                tracing::warn!(
                    consumer = %settings.consumer_name,
                    "ch-writer: message stream ended, recreating it"
                );
                break;
            };
            let message = match delivered {
                Ok(message) => message,
                Err(err) => {
                    tracing::warn!(
                        consumer = %settings.consumer_name,
                        error = %err,
                        "ch-writer: receiving from the consumer failed, rebinding"
                    );
                    // The name can come back: a recreated stream has a new
                    // consumer of the same name. Keep asking until it does, or
                    // until shutdown — a stream that is merely deleted and not
                    // yet replaced must not end the channel.
                    loop {
                        match bind(&js, &config, &settings.consumer_name).await {
                            Ok(bound) => {
                                generation = bound;
                                break;
                            }
                            Err(rebind_err) => {
                                tracing::warn!(
                                    consumer = %settings.consumer_name,
                                    error = %format!("{rebind_err:#}"),
                                    "ch-writer: waiting to rebind"
                                );
                                tokio::select! {
                                    biased;
                                    () = &mut shutdown => return Ok(()),
                                    () = tokio::time::sleep(RETRY_DELAY) => {}
                                }
                            }
                        }
                    }
                    break;
                }
            };
            if let Err(err) = deliver(&client, &settings, generation.created_nanos, &message).await
            {
                tracing::warn!(
                    consumer = %settings.consumer_name,
                    error = %format!("{err:#}"),
                    "ch-writer: settling a batch failed, retrying"
                );
                break;
            }
        }
        tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            () = tokio::time::sleep(RETRY_DELAY) => {}
        }
    }
}

/// One stream generation: the creation time its dedup tokens use, and the
/// durable consumer claimed for it. Both are fixed before the pull opens, so
/// every delivery the pull buffers belongs to this generation.
struct Generation {
    created_nanos: i128,
    consumer: PullConsumer,
}

/// The consumer description that records which stream generation it consumes.
/// A description is not part of the ack subject, so it can change; the durable
/// name cannot, because a restart must update the consumer it already owns.
fn generation_description(created_nanos: i128) -> String {
    format!("generation:{created_nanos}")
}

/// Binds `name` to the stream that exists now. The consumer keeps that name —
/// so a restarted writer converges the one it already owns — and its
/// description records the generation. A consumer whose description names
/// another generation is deleted before this one is created: it is what a
/// stream recreated under `TURMERIC_INGEST` leaves behind, and removing it
/// retires the ack subject an in-flight delivery from that generation would
/// still settle on.
async fn bind(js: &jetstream::Context, config: &pull::Config, name: &str) -> Result<Generation> {
    let mut stream = js
        .get_stream(STREAM_NAME)
        .await
        .context("looking up the ingest stream")?;
    // Ask the server rather than trusting the handle's cache: a recreated
    // stream answers `get_stream` by name, and only this call says which
    // generation that name points at now.
    let info = stream
        .info()
        .await
        .context("reading the ingest stream info")?;
    let created_nanos = info.created.unix_timestamp_nanos();
    let mut config = config.clone();
    config.durable_name = Some(name.to_owned());
    config.description = Some(generation_description(created_nanos));
    let consumer = ensure_consumer(&stream, &config, created_nanos).await?;
    Ok(Generation {
        created_nanos,
        consumer,
    })
}

/// Creates the durable consumer, or converges one this generation already
/// owns. A consumer with no recorded generation is the one a writer from
/// before this claim owned: it is updated, never deleted, because deleting it
/// would drop its ack floor and replay the stream's retained backlog. Only a
/// consumer recorded for a *different* generation is deleted and recreated,
/// which retires the ack subject an in-flight delivery from that generation
/// would still settle on. A lookup that fails is returned, not treated as
/// "the wrong generation": a timeout must retry, not destroy the consumer.
async fn ensure_consumer(
    stream: &jetstream::stream::Stream,
    config: &pull::Config,
    created_nanos: i128,
) -> Result<PullConsumer> {
    let name = config.durable_name.clone().unwrap_or_default();
    match stream.create_consumer(config.clone()).await {
        Ok(consumer) => Ok(consumer),
        Err(err) if is_consumer_exists(&err) => match generation_of(stream, &name).await? {
            // This generation, or a consumer that predates the claim: converge
            // it. The description is part of the update, so the claim sticks.
            None => update(stream, config, &name).await,
            Some(recorded) if recorded == created_nanos => update(stream, config, &name).await,
            Some(_) => {
                stream.delete_consumer(&name).await.with_context(|| {
                    format!("removing consumer {name} from another stream generation")
                })?;
                stream
                    .create_consumer(config.clone())
                    .await
                    .with_context(|| {
                        format!("recreating consumer {name} for this stream generation")
                    })
            }
        },
        Err(err) => Err(err).with_context(|| format!("creating consumer {name}")),
    }
}

/// Converges an existing consumer onto this generation's config. The
/// description is part of the update, so the claim sticks.
async fn update(
    stream: &jetstream::stream::Stream,
    config: &pull::Config,
    name: &str,
) -> Result<PullConsumer> {
    stream
        .update_consumer(config.clone())
        .await
        .with_context(|| format!("updating consumer {name}"))
}

/// The generation a consumer was claimed for, read from its description.
/// `Ok(None)` when it has none — a consumer from before the claim — or when
/// the consumer is gone. A failed lookup is an error, so the caller retries
/// instead of deleting.
async fn generation_of(stream: &jetstream::stream::Stream, name: &str) -> Result<Option<i128>> {
    use async_nats::jetstream::context::ConsumerInfoErrorKind;

    let info = match stream.get_consumer::<pull::Config>(name).await {
        Ok(consumer) => match consumer.get_info().await {
            Ok(info) => info,
            Err(err) if err.kind() == ConsumerInfoErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(anyhow!("reading consumer {name}: {err}")),
        },
        Err(err) => return Err(anyhow!("reading consumer {name}: {err}")),
    };
    Ok(info
        .config
        .description
        .as_deref()
        .and_then(|description| description.strip_prefix("generation:"))
        .and_then(|nanos| nanos.parse().ok()))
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

/// Settles one delivery from its insert result and delivery count. A batch
/// that has spent its whole redelivery budget is dead-lettered on the spot:
/// JetStream will not redeliver it, so leaving the settlement to the server
/// would drop it without a log line or the `dead_lettered` counter.
pub fn disposition(
    result: &Result<()>,
    delivered: i64,
    channel: &str,
    token: &str,
    metrics: &Metrics,
) -> Disposition {
    match result {
        Ok(()) => Disposition::Ack,
        Err(err) if delivered >= MAX_DELIVER => {
            metrics.record_worker_dead_lettered(channel);
            tracing::error!(
                token = %token,
                channel,
                error = %format!("{err:#}"),
                "ch-writer: batch failed every delivery, dead-lettering"
            );
            Disposition::Term
        }
        Err(err) => {
            tracing::warn!(
                token = %token,
                channel,
                error = %format!("{err:#}"),
                "ch-writer: batch not written, retrying"
            );
            Disposition::Nak(nak_delay(delivered))
        }
    }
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
    let token = dedup_token(created_nanos, sequence, sequence);
    let channel = message.subject.rsplit('.').next().unwrap_or("unknown");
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
                        Err(err) => {
                            settings.metrics.record_worker_resolution_error("database");
                            return Ok(disposition(
                                &Err(anyhow!("project lookup failed: {err}")),
                                info.delivered,
                                channel,
                                &token,
                                &settings.metrics,
                            ));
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
    Ok(disposition(
        &result,
        info.delivered,
        channel,
        &token,
        &settings.metrics,
    ))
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
    fn a_consumer_records_the_generation_it_was_claimed_for() {
        let first = generation_description(1_700_000_000_000_000_000);
        let recreated = generation_description(1_700_000_000_000_000_001);
        assert_eq!(first, "generation:1700000000000000000");
        assert_ne!(
            first, recreated,
            "a recreated stream must not match the generation its consumer records"
        );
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

    #[test]
    fn store_terminates_after_max_deliver() {
        let metrics = Metrics::in_memory();
        let rejected = Err(anyhow!("ClickHouse rejected the batch"));

        assert_eq!(
            disposition(&rejected, 1, "events", "token", &metrics),
            Disposition::Nak(nak_delay(1)),
            "the first failure must be retried"
        );
        assert_eq!(
            disposition(&rejected, MAX_DELIVER - 1, "events", "token", &metrics),
            Disposition::Nak(nak_delay(MAX_DELIVER - 1)),
            "the last retry before the budget is still a NAK"
        );
        assert_eq!(
            metrics
                .snapshot()
                .counter("turmeric.worker.dead_lettered", &[("channel", "events")]),
            0
        );
        assert_eq!(
            disposition(&rejected, MAX_DELIVER, "events", "token", &metrics),
            Disposition::Term,
            "the batch is dead-lettered once the budget is spent"
        );
        assert_eq!(
            metrics
                .snapshot()
                .counter("turmeric.worker.dead_lettered", &[("channel", "events")]),
            1
        );
        assert_eq!(
            disposition(&Ok(()), MAX_DELIVER, "events", "token", &metrics),
            Disposition::Ack,
            "a batch stored on the last attempt is acknowledged, not dead-lettered"
        );
    }
}
