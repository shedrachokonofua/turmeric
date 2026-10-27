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
}

impl Prepared {
    pub fn channels(&self) -> &Channels {
        &self.channels
    }

    pub fn decision(&self) -> Decision {
        self.decision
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
    /// before authentication; admission is the first database access.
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
        let mut channels = input
            .normalize(facts, received_at)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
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
                network_bytes: [&record.request_body, &record.response_body]
                    .into_iter()
                    .flatten()
                    .filter_map(|body| body.body.as_ref())
                    .map(|body| body.len() as u64)
                    .sum(),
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
        // Refuse before reserving when the batch cannot be published whole.
        pipeline::outbound(&channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let decision = self
            .evaluator
            .admit(
                project,
                &ch_project,
                RequestId::Batch(batch_id.clone()),
                fingerprint,
                charges.clone(),
            )
            .await?;
        let prepared = Prepared {
            channels,
            decision,
            charges,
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
    /// A definite failure is terminal and rejects the whole retry.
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
        for charge in batch.charges.iter().filter(|charge| {
            matches!(
                (&charge.identity, channel),
                (Contribution::Event(_), SubjectKind::Events)
                    | (Contribution::Network(_), SubjectKind::Network)
                    | (Contribution::Error(_), SubjectKind::Errors)
                    | (Contribution::Vital(_), SubjectKind::Vitals)
            )
        }) {
            self.evaluator
                .finish(
                    project,
                    &batch.channels.project_id,
                    &charge.identity,
                    charge.day,
                    outcome,
                )
                .await?;
        }
        Ok(())
    }

    /// A retained acceptance cannot revive terminal, definitely unpublished
    /// data.
    pub async fn publishable(&self, project: Uuid, batch: &Prepared) -> bool {
        if batch.decision != Decision::Accepted {
            return false;
        }
        for charge in &batch.charges {
            if !self
                .evaluator
                .publishable(
                    project,
                    &batch.channels.project_id,
                    &charge.identity,
                    charge.day,
                )
                .await
            {
                return false;
            }
        }
        true
    }
}

/// Normalize redaction and payload validation without attempt-dependent age
/// filtering. Valid timestamps are replaced before normalization; malformed
/// timestamps remain malformed and are consistently excluded on every retry.
fn logical_fingerprint(batch: &Batch, claims: &Claims) -> Result<Fingerprint> {
    DateTime::parse_from_rfc3339(&batch.sent_at)?;
    let mut batch = batch.clone();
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
