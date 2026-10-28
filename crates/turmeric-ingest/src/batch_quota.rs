//! Batch preparation, admission and publication. One adapter per ingest
//! process, sharing its evaluator with the replay path.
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

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Result, ensure};
use chrono::{DateTime, Days, NaiveDate, NaiveTime, Utc};
use serde_json::Value;
use tokio::sync::Mutex;
use turmeric_protocol::warnings::WarningReason;
use turmeric_protocol::{SubjectKind, wire::Batch};
use turmeric_store::usage::Contribution;
use turmeric_token::Claims;
use uuid::Uuid;

use crate::{
    normalize::{self, Channels, RequestFacts},
    pipeline::{self, Validated},
    quota::{
        Charge, Clock, Counters, Decision, Evaluator, Fingerprint, Outcome, RETENTION, RequestId,
    },
};

/// One admitted batch. The first normalized payload is retained for every
/// retry of the batch, so callers may not alter it after admission.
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

/// The first logical payload and charge day of one retained contribution
/// identity. `expires` is aligned with the evaluator's reservation retention.
struct RetainedRecord {
    payload: Fingerprint,
    ts: DateTime<Utc>,
    expires: DateTime<Utc>,
}

struct Retained {
    fingerprint: Fingerprint,
    prepared: Prepared,
    expires: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    requests: HashMap<String, Retained>,
    records: HashMap<Contribution, RetainedRecord>,
}

type Projects = HashMap<(Uuid, String), Arc<Mutex<State>>>;

/// Serializes preparation within each project, including concurrent first
/// retries. State is process-local: request decisions expire 48 hours after
/// first preparation, record identities after their charge day + 2.
pub struct Adapter {
    evaluator: Arc<Evaluator>,
    clock: Arc<dyn Clock>,
    projects: Mutex<Projects>,
}

impl Adapter {
    pub fn new(evaluator: Arc<Evaluator>, clock: Arc<dyn Clock>) -> Self {
        Self {
            evaluator,
            clock,
            projects: Mutex::new(HashMap::new()),
        }
    }

    /// Call only with pipeline-validated input. `prepare` never reads usage
    /// before authentication; projection/admission use the shared evaluator.
    ///
    /// The first normalized payload is retained so a transport retry cannot
    /// move its day or gain new contributions. A retry with the same logical
    /// fingerprint returns that payload and decision unchanged; a changed
    /// logical payload is a conflict.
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
        let fingerprint = logical_fingerprint(&input.batch, &input.claims)?;
        let state = self
            .projects
            .lock()
            .await
            .entry((project, ch_project.clone()))
            .or_default()
            .clone();
        let mut state = state.lock().await;
        let now = self.clock.now();
        state.requests.retain(|_, known| known.expires > now);
        state.records.retain(|_, known| known.expires > now);
        if let Some(known) = state.requests.get(&batch_id) {
            ensure!(known.fingerprint == fingerprint, "batch payload conflict");
            return Ok(known.prepared.clone());
        }
        let (limits, usage) = self.evaluator.projected(project, &ch_project).await?;
        let mut reserved_network = HashMap::new();
        for record in &input.batch.network {
            let Ok(uuid) = Uuid::parse_str(&record.uuid) else {
                continue;
            };
            let identity = Contribution::Network(uuid);
            if let Some(known) = state.records.get(&identity) {
                let charge = Charge::at(identity, known.payload, known.ts, Counters::default());
                if let Some(charge) = self
                    .evaluator
                    .retained_charge(project, &ch_project, &charge)
                    .await
                {
                    reserved_network.insert(uuid, charge);
                }
            }
        }
        let remove_bodies = limits
            .network_body_bytes
            .is_some_and(|limit| usage.network_body_bytes >= limit)
            && input.batch.network.iter().any(|record| {
                !Uuid::parse_str(&record.uuid).is_ok_and(|id| reserved_network.contains_key(&id))
                    && (record.request_body.is_some() || record.response_body.is_some())
            });
        let mut reasons = Vec::new();
        if remove_bodies {
            reasons.push(WarningReason::NetworkBodiesRemoved);
        }
        let mut input = input;
        if remove_bodies
            || reserved_network
                .values()
                .any(|charge| charge.amount.network_bytes == 0)
        {
            for record in &mut input.batch.network {
                let retained = Uuid::parse_str(&record.uuid)
                    .ok()
                    .and_then(|id| reserved_network.get(&id));
                if retained.is_some_and(|charge| charge.amount.network_bytes == 0)
                    || (remove_bodies && retained.is_none())
                {
                    record.request_body = None;
                    record.response_body = None;
                }
            }
        }
        // Decide projections on metadata-only normalized input. Bodies are
        // measured separately, never passed through normalization when removed.
        let mut channels = input
            .project(false, true)
            .normalize(facts, received_at)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let bodies: HashMap<_, _> = input
            .batch
            .network
            .iter()
            .filter_map(|record| {
                let id = Uuid::parse_str(&record.uuid).ok()?;
                let body = |body: &turmeric_protocol::wire::CapturedBody| {
                    turmeric_protocol::ingested::IngestedBody {
                        body: body
                            .body
                            .as_deref()
                            .map(turmeric_protocol::redact::redact_text),
                        truncated: body.truncated,
                        original_size: body.original_size,
                    }
                };
                Some((
                    id,
                    (
                        record.request_body.as_ref().map(body),
                        record.response_body.as_ref().map(body),
                    ),
                ))
            })
            .collect();
        let mut charges = Vec::new();
        let mut records = Vec::new();
        let mut seen = HashSet::new();
        macro_rules! collect {
            ($records:expr, $variant:ident, $amount:expr) => {
                for record in $records {
                    let identity = Contribution::$variant(record.uuid);
                    ensure!(seen.insert(identity.clone()), "duplicate contribution");
                    let payload = record_fingerprint(&*record)?;
                    if let Some(known) = state.records.get(&identity) {
                        ensure!(known.payload == payload, "record payload conflict");
                        record.ts = known.ts;
                    }
                    let amount = ($amount)(&*record);
                    charges.push(Charge::at(identity.clone(), payload, record.ts, amount));
                    let expires = state.records.get(&identity).map_or_else(
                        || identity_expiry(record.ts.date_naive()),
                        |known| known.expires,
                    );
                    records.push((
                        identity,
                        RetainedRecord {
                            payload,
                            ts: record.ts,
                            expires,
                        },
                    ));
                }
            };
        }
        collect!(&mut channels.events.events, Event, |_| Counters {
            events: 1,
            ..Counters::default()
        });
        collect!(
            &mut channels.network.records,
            Network,
            |record: &turmeric_protocol::ingested::IngestedNetworkRecord| Counters {
                network_bytes: bodies.get(&record.uuid).map_or(0, |(request, response)| {
                    [request, response]
                        .into_iter()
                        .flatten()
                        .filter_map(|body| body.body.as_ref())
                        .map(|body| body.len() as u64)
                        .sum()
                }),
                ..Counters::default()
            }
        );
        collect!(
            &mut channels.errors.records,
            Error,
            |record: &turmeric_protocol::ingested::IngestedErrorRecord| Counters {
                console: if record.kind == "console" {
                    u64::from(record.count)
                } else {
                    0
                },
                ..Counters::default()
            }
        );
        collect!(&mut channels.vitals.records, Vital, |_| {
            Counters::default()
        });
        for record in &mut channels.network.records {
            if let Some((request, response)) = bodies.get(&record.uuid) {
                record.request_body = request.clone();
                record.response_body = response.clone();
            }
        }
        // Refuse before reserving when the batch cannot be published whole.
        pipeline::outbound(&channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        for charge in &mut charges {
            if let Contribution::Network(id) = &charge.identity
                && let Some(retained) = reserved_network.get(id)
            {
                *charge = retained.clone();
            }
        }
        let mut decision = self
            .evaluator
            .admit(
                project,
                &ch_project,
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
                    &ch_project,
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
                    &ch_project,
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
        state.records.extend(records);
        state.requests.insert(
            batch_id,
            Retained {
                fingerprint,
                prepared: prepared.clone(),
                expires: now + RETENTION,
            },
        );
        Ok(prepared)
    }

    /// Serial publication with per-channel outcomes. Each non-empty channel is
    /// marked `Ambiguous` before submitting, so cancellation or a lost PubAck
    /// conservatively retains its usage, and `Published` after its PubAck.
    /// Submits are outstanding together; PubAcks are awaited after every
    /// channel has been submitted. A definite failure is terminal and rejects
    /// the whole retry.
    pub async fn publish(
        &self,
        project: Uuid,
        batch: &Prepared,
        js: &async_nats::jetstream::Context,
        max_payload: usize,
    ) -> Result<()> {
        let mut pending = Vec::new();
        for message in self.outbound(project, batch, max_payload).await? {
            self.finish(project, batch, message.kind, Outcome::Ambiguous)
                .await?;
            let mut headers = async_nats::HeaderMap::new();
            headers.insert(async_nats::header::NATS_MESSAGE_ID, message.msg_id.as_str());
            pending.push((
                message.kind,
                js.publish_with_headers(
                    turmeric_protocol::ingest_subject(&batch.channels.project_id, message.kind),
                    headers,
                    message.payload.into(),
                )
                .await?,
            ));
        }
        for (kind, ack) in pending {
            ack.await?;
            self.finish(project, batch, kind, Outcome::Published)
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
