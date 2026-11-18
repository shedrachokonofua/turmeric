//! Batch preparation, admission and publication. One adapter per ingest
//! process, sharing its evaluator and retention budget with the replay path.
//!
//! The adapter is the service-usable API that endpoint wiring (a dependent
//! item) calls: `prepare` turns already-authenticated input into retained
//! channels plus one admission decision, `publish` writes the non-empty
//! channels and records their outcomes, and `finish`/`publishable` expose the
//! per-channel lifecycle. No usage lookup happens before authentication; the
//! input is a [`Validated`] token proof.
//!
//! Logical fingerprints follow `docs/spec.md` §7: SHA-256 over the redacted,
//! normalized records with the delivery attempt, raw and receipt-corrected
//! timestamps, request enrichment and network bodies removed. A transport
//! retry, a moved receipt time, a changed User-Agent or quota body stripping
//! therefore keep one identity, while a changed record payload conflicts.
//!
//! Retention keeps only that fingerprint, the decision, the ordered charges,
//! the warning reasons and the retained timestamps, inside the process-wide
//! [`Retention`] budget. A matching retry re-normalizes its own body against
//! that projection; the normalized channels and payload are never retained.
//! Eviction drops the adapter's copy only: while the evaluator still retains
//! the request's decision, the retry recovers the accepted or final-rejected
//! projection without admitting again, so byte pressure never turns it into a
//! conflict. An interrupted preparation resumes the degradation ladder; a
//! plain new admission happens after that decision expires too.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::Instant,
};

/// Diagnostic timing for the runtime budget: prepare lock and work split.
static TIMING_ENABLED: LazyLock<bool> =
    LazyLock::new(|| std::env::var_os("TURMERIC_INGEST_TIMING").is_some());

use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate, NaiveTime, Utc};
use serde_json::Value;
use tokio::sync::Mutex;
use turmeric_protocol::usage::Contribution;
use turmeric_protocol::warnings::WarningReason;
use turmeric_protocol::{SubjectKind, wire::Batch};
use turmeric_token::Claims;
use uuid::Uuid;

use crate::{
    normalize::{self, Channels, RequestFacts},
    pipeline::{self, Validated},
    quota::{
        Charge, Clock, Counters, Decision, Evaluator, Fingerprint, Outcome, RETENTION, RequestId,
    },
    retention::{BatchRetained, Entry, Key, RecordRetained, Retained, Retention},
};

/// One admitted batch. Its channels are the first preparation's normalized
/// payload, or a matching retry's re-normalization under the retained
/// projection, so callers may not alter them after admission.
#[derive(Clone)]
pub struct Prepared {
    channels: Channels,
    decision: Decision,
    charges: Vec<Charge>,
    reasons: Vec<WarningReason>,
    received_at: DateTime<Utc>,
}

impl Prepared {
    pub fn channels(&self) -> &Channels {
        &self.channels
    }

    pub fn decision(&self) -> Decision {
        self.decision
    }

    pub fn reasons(&self) -> &[WarningReason] {
        &self.reasons
    }

    pub fn batch_id(&self) -> &str {
        &self.channels.events.batch_id
    }

    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }
}

/// One preparation lock per `(project, ch_project)`.
type Projects = HashMap<(Uuid, String), Arc<Mutex<()>>>;

/// Serializes preparation within each project, including concurrent first
/// retries. Retention is process-wide and byte-bounded: a request decision
/// expires 48 hours after first preparation, a record identity at charge day
/// + 3, and either may be evicted earlier by byte pressure.
pub struct Adapter {
    evaluator: Arc<Evaluator>,
    clock: Arc<dyn Clock>,
    retention: Arc<Retention>,
    /// One preparation lock per project. The evaluator serializes admission;
    /// this keeps a first preparation and its retained insertion one step.
    projects: Mutex<Projects>,
}

/// The charges and decision a matching retry rebuilds its projection from.
enum Projection {
    /// The adapter's retained entry: exact reasons and receipt time.
    Retained(BatchRetained),
    /// The evaluator's last decision for this request, recovered after the
    /// retained entry was evicted. Reasons are re-derived from the projection.
    Recovered {
        charges: Vec<Charge>,
        decision: Decision,
    },
}

impl Adapter {
    pub fn new(
        evaluator: Arc<Evaluator>,
        clock: Arc<dyn Clock>,
        retention: Arc<Retention>,
    ) -> Self {
        Self {
            evaluator,
            clock,
            retention,
            projects: Mutex::new(HashMap::new()),
        }
    }

    /// Call only with pipeline-validated input. `prepare` never reads usage
    /// before authentication; projection/admission use the shared evaluator.
    ///
    /// The first preparation retains its decision and ordered projection. A
    /// retry with the same logical fingerprint re-normalizes its own body
    /// under that projection and returns the retained decision, charges,
    /// record timestamps and reasons; a changed logical payload is a
    /// conflict.
    ///
    /// Eviction ends the adapter's copy, not the evaluator's decision: while
    /// the evaluator still retains this request's decision (its own 48 h
    /// window), the retry recovers the accepted or final-rejected projection
    /// without admitting again, so byte pressure cannot turn an admitted batch
    /// into a conflict or re-decide a rejection. An interrupted preparation
    /// resumes the degradation ladder; once the evaluator's decision is gone
    /// too, the retry is a plain new admission.
    pub async fn prepare(
        &self,
        project: Uuid,
        input: Validated,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
        max_payload: usize,
    ) -> Result<Prepared> {
        let ch_project = input.claims.project.clone();
        let batch_id = input.batch.batch_id.clone();
        let timing_batch_id = batch_id.clone();
        let fingerprint_started = Instant::now();
        let fingerprint = logical_fingerprint(&input.batch, &input.claims)?;
        let fingerprint_us =
            u64::try_from(fingerprint_started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let prepare = self
            .projects
            .lock()
            .await
            .entry((project, ch_project.clone()))
            .or_default()
            .clone();
        let lock_started = Instant::now();
        let _prepare = prepare.lock().await;
        let lock_wait_us = u64::try_from(lock_started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let locked_started = Instant::now();
        let now = self.clock.now();
        let result = match self
            .retention
            .batch(&Key::batch(project, &ch_project, &batch_id), now)
        {
            Some(retained) => {
                ensure!(
                    retained.fingerprint == fingerprint,
                    "batch payload conflict"
                );
                self.rebuild(
                    input,
                    facts,
                    received_at,
                    max_payload,
                    Projection::Retained(retained),
                )
            }
            None => {
                let request = RequestId::Batch(batch_id.clone());
                match self
                    .evaluator
                    .retained_variant(project, &ch_project, &request, fingerprint)
                    .await
                {
                    Some((charges, decision)) => self.rebuild(
                        input,
                        facts,
                        received_at,
                        max_payload,
                        Projection::Recovered { charges, decision },
                    ),
                    None => {
                        self.admit_new(
                            project,
                            &ch_project,
                            input,
                            facts,
                            received_at,
                            max_payload,
                            fingerprint,
                            batch_id,
                            now,
                        )
                        .await
                    }
                }
            }
        };
        if *TIMING_ENABLED {
            tracing::info!(
                event = "ingest.prepare.timing",
                batch_id = %timing_batch_id,
                fingerprint_us,
                lock_wait_us,
                locked_us = u64::try_from(locked_started.elapsed().as_micros()).unwrap_or(u64::MAX),
                "batch prepare timing"
            );
        }
        result
    }

    /// A first preparation, or a retry whose retained projection and
    /// evaluator decision are both gone: normalize under the first-delivery
    /// horizon, order the projection from the day's limits, and admit it.
    #[allow(clippy::too_many_arguments)]
    async fn admit_new(
        &self,
        project: Uuid,
        ch_project: &str,
        input: Validated,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
        max_payload: usize,
        fingerprint: Fingerprint,
        batch_id: String,
        now: DateTime<Utc>,
    ) -> Result<Prepared> {
        let (limits, usage) = self.evaluator.projected(project, ch_project).await?;
        // A surviving reservation is the first attempt's charge for a logical
        // record, and it outlives both the record metadata and the retained
        // batch projection. `collect!` looks it up with this attempt's own
        // fingerprint, so a changed record can never reuse it.
        let mut reserved_network = HashMap::new();
        let exhausted = limits
            .network_body_bytes
            .is_some_and(|limit| usage.network_body_bytes >= limit);
        let mut reasons = Vec::new();
        let mut input = input;
        // Bodies are measured separately, never passed through normalization.
        let mut bodies = HashMap::new();
        let mut delivery_ts = HashMap::new();
        for record in &input.batch.network {
            let Ok(uuid) = Uuid::parse_str(&record.uuid) else {
                continue;
            };
            let Ok(client_ts) = DateTime::parse_from_rfc3339(&record.ts) else {
                continue;
            };
            bodies.insert(
                (uuid, client_ts.with_timezone(&Utc)),
                (
                    record.request_body.as_ref().map(redacted_body),
                    record.response_body.as_ref().map(redacted_body),
                ),
            );
        }
        for record in &mut input.batch.network {
            record.request_body = None;
            record.response_body = None;
        }
        // Decide projections on metadata-only normalized input. Bodies are
        // measured separately, never passed through normalization when removed.
        let mut channels = input
            .project(false, true)
            .normalize(facts, received_at)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let mut charges: Vec<Charge> = Vec::new();
        let mut records = Vec::new();
        let mut seen = HashSet::new();
        macro_rules! collect {
            ($records:expr, $variant:ident, $amount:expr) => {
                for record in $records {
                    let identity = Contribution::$variant(record.uuid);
                    ensure!(seen.insert(identity.clone()), "duplicate contribution");
                    let payload = record_fingerprint(&*record)?;
                    let key = Key::record(project, ch_project, identity.clone());
                    let known = self.retention.record(&key, now);
                    if let Some(known) = &known {
                        ensure!(known.payload == payload, "record payload conflict");
                        record.ts = known.ts;
                    }
                    // Snapshot this record's own raw timestamp before a
                    // retained reservation replaces `client_ts`. A later
                    // duplicate UUID has a different timestamp, so a map keyed
                    // only by UUID would attach its body instead.
                    let offered_at = record.client_ts;
                    if matches!(identity, Contribution::Network(_)) {
                        delivery_ts.insert(record.uuid, offered_at);
                    }
                    let reserved = self
                        .evaluator
                        .retained_reservation(project, ch_project, &identity, payload)
                        .await;
                    if let Some(reserved) = &reserved {
                        // Keep the reserved day and amount: the record was
                        // already charged, so a retry must not charge it again.
                        record.ts = reserved
                            .retained_ts
                            .unwrap_or_else(|| reserved.day.and_time(NaiveTime::MIN).and_utc());
                        if let Contribution::Network(id) = &identity {
                            reserved_network.insert(*id, reserved.clone());
                        }
                        if let Some(client_ts) = reserved.client_ts {
                            record.client_ts = client_ts;
                        }
                    }
                    let amount = ($amount)(&*record, offered_at);
                    let mut charge = Charge::at(identity.clone(), payload, record.ts, amount);
                    charge.client_ts = Some(record.client_ts);
                    charges.push(charge);
                    let ts = record.ts;
                    let expires = known
                        .map_or_else(|| identity_expiry(ts.date_naive()), |known| known.expires);
                    records.push(Entry {
                        key,
                        value: Retained::Record(RecordRetained {
                            payload,
                            ts,
                            expires,
                        }),
                        expires,
                    });
                }
            };
        }
        collect!(&mut channels.events.events, Event, |_, _| Counters {
            events: 1,
            ..Counters::default()
        });
        collect!(
            &mut channels.network.records,
            Network,
            |record: &turmeric_protocol::ingested::IngestedNetworkRecord, delivery_ts| Counters {
                network_bytes: bodies
                    .get(&(record.uuid, delivery_ts))
                    .map(|(request, response)| body_bytes(request.as_ref(), response.as_ref()))
                    .unwrap_or(0),
                ..Counters::default()
            }
        );
        collect!(
            &mut channels.errors.records,
            Error,
            |record: &turmeric_protocol::ingested::IngestedErrorRecord, _| Counters {
                console: if record.kind == "console" {
                    u64::from(record.count)
                } else {
                    0
                },
                ..Counters::default()
            }
        );
        collect!(&mut channels.vitals.records, Vital, |_, _| {
            Counters::default()
        });
        // A body is published only when the charge that will be admitted
        // covers it. An exhausted day strips new identities; a surviving
        // reservation keeps its own amount, so an evicted record's retry
        // cannot change it.
        let mut stripped = false;
        for record in &mut channels.network.records {
            let offered_at = delivery_ts.get(&record.uuid).copied();
            let reserved = reserved_network.get(&record.uuid).cloned();
            let offered = offered_at
                .and_then(|ts| bodies.get(&(record.uuid, ts)))
                .map(|(request, response)| body_bytes(request.as_ref(), response.as_ref()))
                .unwrap_or(0);
            let covered = reserved
                .as_ref()
                .is_some_and(|charge| offered <= charge.amount.network_bytes);
            let publish = if reserved.is_some() {
                covered
            } else {
                !exhausted && offered > 0
            };
            if offered > 0 && !publish {
                stripped = true;
            }
            if publish
                && let Some(ts) = offered_at
                && let Some((request, response)) = bodies.get(&(record.uuid, ts))
            {
                record.request_body = request.clone();
                record.response_body = response.clone();
            }
            if let Some(reserved) = reserved {
                if let Some(charge) = charges
                    .iter_mut()
                    .find(|charge| charge.identity == Contribution::Network(record.uuid))
                {
                    *charge = reserved;
                }
            } else if !publish
                && let Some(charge) = charges
                    .iter_mut()
                    .find(|charge| charge.identity == Contribution::Network(record.uuid))
            {
                charge.amount.network_bytes = 0;
            }
        }
        if stripped {
            reasons.push(WarningReason::NetworkBodiesRemoved);
        }
        // The projection that will be admitted is the one that would be
        // published, so it must fit the NATS cap before any reservation.
        pipeline::outbound(&channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let mut decision = self
            .evaluator
            .admit(
                project,
                ch_project,
                RequestId::Batch(batch_id.clone()),
                fingerprint,
                charges.clone(),
            )
            .await?;
        if decision == Decision::Rejected
            && charges.iter().any(|charge| matches!(&charge.identity, Contribution::Network(id) if !reserved_network.contains_key(id)) && charge.amount.network_bytes > 0)
        {
            reasons.push(WarningReason::NetworkBodiesRemoved);
            for record in &mut channels.network.records {
                if !reserved_network.contains_key(&record.uuid) {
                    record.request_body = None;
                    record.response_body = None;
                }
            }
            for charge in &mut charges {
                if matches!(&charge.identity, Contribution::Network(id) if !reserved_network.contains_key(id)) {
                    charge.amount.network_bytes = 0;
                }
            }
            decision = self
                .evaluator
                .admit(
                    project,
                    ch_project,
                    RequestId::Batch(batch_id.clone()),
                    fingerprint,
                    charges.clone(),
                )
                .await?;
        }
        if decision == Decision::Rejected
            && channels
                .errors
                .records
                .iter()
                .any(|record| record.kind == "console")
        {
            reasons.push(WarningReason::ConsoleDropped);
            let console: HashSet<_> = channels
                .errors
                .records
                .iter()
                .filter(|record| record.kind == "console")
                .map(|record| Contribution::Error(record.uuid))
                .collect();
            channels
                .errors
                .records
                .retain(|record| record.kind != "console");
            charges.retain(|charge| !console.contains(&charge.identity));
            decision = self
                .evaluator
                .admit(
                    project,
                    ch_project,
                    RequestId::Batch(batch_id.clone()),
                    fingerprint,
                    charges.clone(),
                )
                .await?;
        }
        if decision == Decision::Rejected {
            reasons.push(WarningReason::EventsRejected);
        }
        let prepared = Prepared {
            channels,
            decision,
            charges,
            reasons,
            received_at,
        };
        records.push(Entry {
            key: Key::batch(project, ch_project, &batch_id),
            value: Retained::Batch(BatchRetained {
                fingerprint,
                decision,
                charges: prepared.charges.clone(),
                reasons: prepared.reasons.clone(),
                received_at,
            }),
            expires: now + RETENTION,
        });
        self.retention.retain(records, now);
        Ok(prepared)
    }

    /// Answer a matching retry from a retained projection. The body is
    /// normalized again so its attempt, enrichment and bodies come from this
    /// delivery, while the projection (dropped records, stripped bodies),
    /// charges, days, record timestamps and decision stay as first admitted.
    fn rebuild(
        &self,
        input: Validated,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
        max_payload: usize,
        projection: Projection,
    ) -> Result<Prepared> {
        let (charges, decision, reasons, received_at) = match projection {
            Projection::Retained(retained) => (
                retained.charges,
                retained.decision,
                Some(retained.reasons),
                retained.received_at,
            ),
            Projection::Recovered { charges, decision } => (charges, decision, None, received_at),
        };
        let by_identity: HashMap<_, _> = charges
            .iter()
            .map(|charge| (charge.identity.clone(), charge.clone()))
            .collect();
        ensure!(
            by_identity.len() == charges.len(),
            "duplicate retained charge"
        );
        let mut input = input;
        let mut bodies = HashMap::new();
        for record in &input.batch.network {
            let Ok(uuid) = Uuid::parse_str(&record.uuid) else {
                continue;
            };
            let Ok(client_ts) = DateTime::parse_from_rfc3339(&record.ts) else {
                continue;
            };
            bodies.insert(
                (uuid, client_ts.with_timezone(&Utc)),
                (
                    record.request_body.as_ref().map(redacted_body),
                    record.response_body.as_ref().map(redacted_body),
                ),
            );
        }
        let measured: HashMap<_, _> = bodies
            .iter()
            .map(|(key, (request, response))| {
                (*key, body_bytes(request.as_ref(), response.as_ref()))
            })
            .collect();
        for record in &mut input.batch.network {
            record.request_body = None;
            record.response_body = None;
        }
        let mut channels = input
            .normalize_retained(facts, received_at)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        // Only the adapter's own entry carries the first attempt's reasons.
        // A recovered projection re-derives them from what it drops.
        let reasons =
            reasons.unwrap_or_else(|| recovered_reasons(&channels, &charges, &measured, decision));
        let kept = apply_projection(&mut channels, &by_identity, &bodies, &measured)?;
        ensure!(
            kept == by_identity.len(),
            "retained batch cannot be rebuilt"
        );
        pipeline::outbound(&channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        Ok(Prepared {
            channels,
            decision,
            charges,
            reasons,
            received_at,
        })
    }

    /// Serial publication with per-channel outcomes. Each non-empty channel is
    /// marked `Ambiguous` before submitting, so cancellation or a lost PubAck
    /// conservatively retains its usage, and `Published` after its PubAck.
    /// The next channel is submitted only after this PubAck: a missing stream
    /// is reported on the acknowledgement, so only this order leaves every
    /// later channel proven unattempted. A definite failure is terminal and
    /// rejects the whole retry.
    pub async fn publish(
        &self,
        project: Uuid,
        batch: &Prepared,
        js: &async_nats::jetstream::Context,
        max_payload: usize,
    ) -> Result<()> {
        for message in self.outbound(project, batch, max_payload).await? {
            self.finish(project, batch, message.kind, Outcome::Ambiguous)
                .await?;
            let mut headers = async_nats::HeaderMap::new();
            headers.insert(async_nats::header::NATS_MESSAGE_ID, message.msg_id.as_str());
            js.publish_with_headers(
                turmeric_protocol::ingest_subject(&batch.channels.project_id, message.kind),
                headers,
                message.payload.into(),
            )
            .await?
            .await?;
            self.finish(project, batch, message.kind, Outcome::Published)
                .await?;
        }
        Ok(())
    }

    /// Serializes each non-empty channel only while every retained
    /// contribution is still publishable. A definite failure therefore blocks
    /// publishing the retained acceptance again.
    pub async fn outbound(
        &self,
        project: Uuid,
        batch: &Prepared,
        max_payload: usize,
    ) -> Result<Vec<pipeline::Outbound>> {
        ensure!(
            self.publishable(project, batch).await,
            "batch is not publishable"
        );
        pipeline::outbound(&batch.channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))
    }

    /// Mark each channel independently. Before attempting publication, mark it
    /// `Ambiguous`: cancellation or a lost PubAck must never release its usage.
    /// `DefiniteFailure` is terminal and only valid for proven unattempted data.
    pub async fn finish(
        &self,
        project: Uuid,
        batch: &Prepared,
        channel: SubjectKind,
        outcome: Outcome,
    ) -> Result<()> {
        ensure!(batch.decision == Decision::Accepted, "batch was rejected");
        let identities = channel_identities(batch, channel);
        if identities.is_empty() {
            return Ok(());
        }
        self.evaluator
            .finish_channel(project, &batch.channels.project_id, &identities, outcome)
            .await
    }

    /// A retained acceptance cannot revive terminal, definitely unpublished
    /// data.
    pub async fn publishable(&self, project: Uuid, batch: &Prepared) -> bool {
        if batch.decision != Decision::Accepted {
            return false;
        }
        let identities: Vec<_> = batch
            .charges
            .iter()
            .map(|charge| (charge.identity.clone(), charge.day))
            .collect();
        self.evaluator
            .channel_publishable(project, &batch.channels.project_id, &identities)
            .await
    }
}

fn channel_identities(batch: &Prepared, channel: SubjectKind) -> Vec<(Contribution, NaiveDate)> {
    batch
        .charges
        .iter()
        .filter(|charge| {
            matches!(
                (&charge.identity, channel),
                (Contribution::Event(_), SubjectKind::Events)
                    | (Contribution::Network(_), SubjectKind::Network)
                    | (Contribution::Error(_), SubjectKind::Errors)
                    | (Contribution::Vital(_), SubjectKind::Vitals)
            )
        })
        .map(|charge| (charge.identity.clone(), charge.day))
        .collect()
}

/// A retry's captured bodies, keyed by the raw record: its UUID and the
/// client timestamp, which receipt skew does not change.
type CapturedBodies = HashMap<
    (Uuid, DateTime<Utc>),
    (
        Option<turmeric_protocol::ingested::IngestedBody>,
        Option<turmeric_protocol::ingested::IngestedBody>,
    ),
>;

/// Apply a retained projection to freshly normalized channels.
///
/// The projection's charge identities decide which records were admitted:
/// records the first attempt dropped (an exhausted console quota, the age
/// horizon) are dropped again, and each retained identity keeps one record.
/// Two records can share an identity and fingerprint but not a timestamp;
/// the one dated at the retained time is the admitted one.
fn apply_projection(
    channels: &mut Channels,
    by_identity: &HashMap<Contribution, Charge>,
    bodies: &CapturedBodies,
    measured: &HashMap<(Uuid, DateTime<Utc>), u64>,
) -> Result<usize> {
    let mut kept = keep_retained(
        &mut channels.events.events,
        by_identity,
        |record| Contribution::Event(record.uuid),
        record_fingerprint,
        |record| record.ts,
    )?;
    for record in &mut channels.events.events {
        let charge = &by_identity[&Contribution::Event(record.uuid)];
        record.ts = retained_ts(charge);
        if let Some(client_ts) = charge.client_ts {
            record.client_ts = client_ts;
        }
    }
    kept += keep_retained(
        &mut channels.network.records,
        by_identity,
        |record| Contribution::Network(record.uuid),
        record_fingerprint,
        |record| record.ts,
    )?;
    for record in &mut channels.network.records {
        let charge = &by_identity[&Contribution::Network(record.uuid)];
        record.ts = retained_ts(charge);
        // A retry may not grow the retained body charge: the retained
        // decision is not re-decided, so a larger body would publish bytes
        // the quota never reserved. The body is the admitted record's own:
        // a duplicate that shares its UUID but not its payload cannot donate
        // one, and the first attempt's body, or none, stays. The lookup uses
        // this attempt's client_ts; the retained one is pinned afterwards so
        // the stored timestamp columns stay unchanged.
        if charge.amount.network_bytes > 0
            && measured
                .get(&(record.uuid, record.client_ts))
                .copied()
                .unwrap_or(0)
                <= charge.amount.network_bytes
            && let Some((request, response)) = bodies.get(&(record.uuid, record.client_ts))
        {
            record.request_body = request.clone();
            record.response_body = response.clone();
        }
        if let Some(client_ts) = charge.client_ts {
            record.client_ts = client_ts;
        }
    }
    kept += keep_retained(
        &mut channels.errors.records,
        by_identity,
        |record| Contribution::Error(record.uuid),
        record_fingerprint,
        |record| record.ts,
    )?;
    for record in &mut channels.errors.records {
        let charge = &by_identity[&Contribution::Error(record.uuid)];
        record.ts = retained_ts(charge);
        if let Some(client_ts) = charge.client_ts {
            record.client_ts = client_ts;
        }
    }
    kept += keep_retained(
        &mut channels.vitals.records,
        by_identity,
        |record| Contribution::Vital(record.uuid),
        record_fingerprint,
        |record| record.ts,
    )?;
    for record in &mut channels.vitals.records {
        let charge = &by_identity[&Contribution::Vital(record.uuid)];
        record.ts = retained_ts(charge);
        if let Some(client_ts) = charge.client_ts {
            record.client_ts = client_ts;
        }
    }
    Ok(kept)
}

/// Keep at most one record per retained charge and drop the rest. The
/// retained charge names the admitted payload, so a duplicate that shares the
/// identity but not that payload (an age-filtered console record whose count
/// differs, for instance) cannot replace it. Receipt skew moves every
/// timestamp, so the timestamp only breaks a tie between payload matches.
fn keep_retained<T>(
    records: &mut Vec<T>,
    by_identity: &HashMap<Contribution, Charge>,
    identity: impl Fn(&T) -> Contribution,
    payload: impl Fn(&T) -> Result<Fingerprint>,
    ts: impl Fn(&T) -> DateTime<Utc>,
) -> Result<usize> {
    let mut admitted: HashMap<Contribution, (usize, bool)> = HashMap::new();
    for (index, record) in records.iter().enumerate() {
        let id = identity(record);
        let Some(charge) = by_identity.get(&id) else {
            continue;
        };
        if payload(record)? != charge.payload {
            continue;
        }
        let exact = charge.retained_ts == Some(ts(record));
        match admitted.get_mut(&id) {
            None => {
                admitted.insert(id, (index, exact));
            }
            Some((_, true)) => {}
            Some(slot) => {
                if exact {
                    *slot = (index, true);
                }
            }
        }
    }
    let keep: HashSet<usize> = admitted.into_values().map(|(index, _)| index).collect();
    let mut index = 0;
    records.retain(|_| {
        let kept = keep.contains(&index);
        index += 1;
        kept
    });
    Ok(keep.len())
}

/// The first attempt's record time. The charge carries it, so a matching
/// retry keeps it after the record's own metadata expires, another batch
/// replaces the entry, or the metadata is evicted.
fn retained_ts(charge: &Charge) -> DateTime<Utc> {
    charge
        .retained_ts
        .unwrap_or_else(|| charge.day.and_time(NaiveTime::MIN).and_utc())
}

/// Warnings for a projection recovered from the evaluator, which no longer
/// holds the adapter's retained reasons: the records and bodies the first
/// attempt dropped.
fn recovered_reasons(
    channels: &Channels,
    charges: &[Charge],
    measured: &HashMap<(Uuid, DateTime<Utc>), u64>,
    decision: Decision,
) -> Vec<WarningReason> {
    let reserved: HashMap<&Contribution, u64> = charges
        .iter()
        .map(|charge| (&charge.identity, charge.amount.network_bytes))
        .collect();
    let mut reasons = Vec::new();
    let withheld = channels.network.records.iter().any(|record| {
        let Some(bytes) = reserved.get(&Contribution::Network(record.uuid)) else {
            return false;
        };
        // A recovered charge of zero bytes is a body the first attempt
        // removed. The rebuilt record no longer carries it, so the warning
        // comes from this delivery still offering one for that raw record.
        measured
            .get(&(record.uuid, record.client_ts))
            .copied()
            .unwrap_or(0)
            > 0
            && *bytes == 0
    });
    if withheld {
        reasons.push(WarningReason::NetworkBodiesRemoved);
    }
    let dropped_console = channels.errors.records.iter().any(|record| {
        record.kind == "console" && !reserved.contains_key(&Contribution::Error(record.uuid))
    });
    if dropped_console {
        reasons.push(WarningReason::ConsoleDropped);
    }
    if decision == Decision::Rejected {
        reasons.push(WarningReason::EventsRejected);
    }
    reasons
}

/// The floor redaction a captured network body takes before publication.
fn redacted_body(
    body: &turmeric_protocol::wire::CapturedBody,
) -> turmeric_protocol::ingested::IngestedBody {
    turmeric_protocol::ingested::IngestedBody {
        body: body
            .body
            .as_deref()
            .map(turmeric_protocol::redact::redact_text),
        truncated: body.truncated,
        original_size: body.original_size,
    }
}

/// Redacted stored bytes of one record's request and response bodies.
fn body_bytes(
    request: Option<&turmeric_protocol::ingested::IngestedBody>,
    response: Option<&turmeric_protocol::ingested::IngestedBody>,
) -> u64 {
    [request, response]
        .into_iter()
        .flatten()
        .filter_map(|body| body.body.as_ref())
        .map(|body| body.len() as u64)
        .sum()
}

/// Normalize redaction and payload validation without attempt-dependent age
/// filtering. Valid timestamps are replaced before normalization; malformed
/// timestamps remain malformed and are consistently excluded on every retry.
fn logical_fingerprint(batch: &Batch, claims: &Claims) -> Result<Fingerprint> {
    DateTime::parse_from_rfc3339(&batch.sent_at)?;
    let mut batch = batch.clone();
    for record in &mut batch.network {
        record.request_body = None;
        record.response_body = None;
    }
    let epoch = DateTime::<Utc>::UNIX_EPOCH;
    batch.sent_at = epoch.to_rfc3339();
    for ts in batch
        .events
        .iter_mut()
        .map(|record| &mut record.ts)
        .chain(batch.network.iter_mut().map(|record| &mut record.ts))
        .chain(batch.errors.iter_mut().map(|record| &mut record.ts))
        .chain(batch.vitals.iter_mut().map(|record| &mut record.ts))
    {
        if DateTime::parse_from_rfc3339(ts).is_ok() {
            *ts = batch.sent_at.clone();
        }
    }
    let channels = normalize::normalize_batch(batch, claims, RequestFacts::default(), epoch)?;
    let mut records = [
        serde_json::to_value(&channels.events.events)?,
        serde_json::to_value(&channels.network.records)?,
        serde_json::to_value(&channels.errors.records)?,
        serde_json::to_value(&channels.vitals.records)?,
    ];
    for record in records
        .iter_mut()
        .flat_map(|records| records.as_array_mut().into_iter().flatten())
    {
        canonical_record(record);
    }
    Ok(Fingerprint::of(&serde_json::to_vec(&records)?))
}

/// One normalized record's logical fingerprint, using the same canonical form
/// as [`logical_fingerprint`].
fn record_fingerprint(record: &impl serde::Serialize) -> Result<Fingerprint> {
    let mut value = serde_json::to_value(record)?;
    canonical_record(&mut value);
    Ok(Fingerprint::of(&serde_json::to_vec(&value)?))
}

/// Removes the parts of a normalized record that identify an attempt rather
/// than its logical payload: raw and corrected timestamps, the delivery
/// attempt, server request enrichment (whose property names are reserved) and
/// network bodies, which quota body stripping removes while keeping identity.
fn canonical_record(record: &mut Value) {
    let Some(record) = record.as_object_mut() else {
        return;
    };
    for key in ["ts", "client_ts", "request_body", "response_body"] {
        record.remove(key);
    }
    if let Some(properties) = record.get_mut("properties").and_then(Value::as_object_mut) {
        for key in [
            "$delivery_attempt",
            "$browser",
            "$browser_version",
            "$os",
            "$device_type",
            "$country",
        ] {
            properties.remove(key);
        }
    }
}

/// A retained record identity lives through its charge day + 2, exactly the
/// evaluator's reservation retention: a repacked retry inside the window
/// keeps the retained timestamp and day, and one after it is re-evaluated
/// against durable usage.
fn identity_expiry(day: NaiveDate) -> DateTime<Utc> {
    day.checked_add_days(Days::new(3))
        .map_or(DateTime::<Utc>::MAX_UTC, |day| {
            day.and_time(NaiveTime::MIN).and_utc()
        })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use serde_json::json;
    use turmeric_telemetry::Metrics;

    use super::*;
    use crate::quota::Unlimited;

    struct Time(AtomicI64);
    impl Clock for Time {
        fn now(&self) -> DateTime<Utc> {
            DateTime::from_timestamp(self.0.load(Ordering::SeqCst), 0).unwrap()
        }
    }

    fn validated(at: DateTime<Utc>, body: &Value) -> Validated {
        let body = serde_json::to_vec(body).unwrap();
        let token = turmeric_token::mint(
            &Claims {
                kid: "k".into(),
                project: "p".into(),
                origin: "https://q.test".into(),
                session_id: "s".into(),
                user: None,
                iat: at.timestamp() - 1,
                exp: at.timestamp() + 3600,
            },
            &[7; 32],
        );
        pipeline::validate(
            &pipeline::Limits {
                max_raw_bytes: 65536,
                max_decompressed_bytes: 65536,
                max_events_per_batch: 500,
                max_json_depth: 32,
            },
            &pipeline::ProjectIdentity {
                project_id: "p".into(),
                allowed_origins: vec!["https://q.test".into()],
            },
            &|_| Some(vec![7; 32]),
            pipeline::Request {
                token: &token,
                origin: "https://q.test",
                body: &body,
                gzipped: false,
                facts: RequestFacts::default(),
                received_at: at,
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn retained_metadata_holds_no_plaintext() {
        let at: DateTime<Utc> = "2026-10-27T12:00:00Z".parse().unwrap();
        let clock = Arc::new(Time(AtomicI64::new(at.timestamp())));
        let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
        let retention = Arc::new(Retention::new(1 << 20, Metrics::in_memory()));
        let adapter = Adapter::new(evaluator, clock, retention.clone());
        let marker = "plaintext-marker-4a8ff1";
        let body = json!({
            "batch_id": "b", "sent_at": at.to_rfc3339(), "attempt": 1,
            "sdk": {"name": "test", "version": "1"},
            "events": [{
                "uuid": Uuid::new_v4(), "event": marker, "ts": at.to_rfc3339(),
                "distinct_id": "a", "session_id": "s",
                "properties": {"secret": marker}
            }],
            "network": [{
                "uuid": Uuid::new_v4(), "ts": at.to_rfc3339(), "session_id": "s",
                "distinct_id": "a", "method": "POST", "url": "https://q.test/api",
                "status": 200, "initiator": "fetch", "start": 0.0, "duration": 1.0,
                "timing": {"dns": null, "connect": null, "tls": null,
                           "request": null, "response": null},
                "request_headers": {}, "response_headers": {},
                "request_body": {"body": marker, "truncated": false, "original_size": 19},
                "response_body": null, "trace_id": null, "span_id": null, "error": null
            }]
        });
        let prepared = adapter
            .prepare(
                Uuid::new_v4(),
                validated(at, &body),
                RequestFacts::default(),
                at,
                65536,
            )
            .await
            .unwrap();
        assert_eq!(prepared.decision(), Decision::Accepted);
        assert!(retention.retained_bytes() > 0);
        let dump = retention.debug_entries().join("\n");
        assert!(!dump.contains(marker), "retained payload escaped: {dump}");
    }
}
