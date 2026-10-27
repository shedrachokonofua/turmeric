//! Batch preparation and admission. One adapter per ingest process, sharing its evaluator.
use std::{collections::HashMap, sync::Arc};

use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use turmeric_protocol::SubjectKind;
use turmeric_store::usage::Contribution;
use uuid::Uuid;

use crate::{
    normalize::{Channels, RequestFacts},
    pipeline::{self, Validated},
    quota::{Charge, Clock, Counters, Decision, Evaluator, Fingerprint, Outcome, RequestId, RETENTION},
};

#[derive(Clone)]
pub struct Prepared {
    channels: Channels,
    decision: Decision,
    charges: Vec<Charge>,
}

impl Prepared {
    pub fn channels(&self) -> &Channels { &self.channels }

    pub fn decision(&self) -> Decision { self.decision }
}

struct Retained {
    fingerprint: Fingerprint,
    prepared: Prepared,
    expires: DateTime<Utc>,
}

#[derive(Default)]
struct State {
    requests: HashMap<String, Retained>,
    records: HashMap<Contribution, (Fingerprint, DateTime<Utc>, DateTime<Utc>)>,
}

type Projects = HashMap<(Uuid, String), Arc<Mutex<State>>>;
/// Serializes preparation within each project, including concurrent first retries.
/// State is process-local and expires 48 hours after first preparation, not last retry.
pub struct Adapter {
    evaluator: Arc<Evaluator>,
    clock: Arc<dyn Clock>,
    projects: Mutex<Projects>,
}

impl Adapter {
    /// Serial publication with per-channel outcomes. Mark before submitting so
    /// cancellation conservatively retains usage, including a lost PubAck.
    pub async fn publish(&self, project: Uuid, batch: &Prepared, js: &async_nats::jetstream::Context, max_payload: usize) -> Result<()> {
        ensure!(self.publishable(project, batch).await, "batch is not publishable");
        for message in self.outbound(project, batch, max_payload).await? {
            self.finish(project, batch, message.kind, Outcome::Ambiguous).await?;
            let mut headers = async_nats::HeaderMap::new();
            headers.insert(async_nats::header::NATS_MESSAGE_ID, message.msg_id.as_str());
            js.publish_with_headers(turmeric_protocol::ingest_subject(&batch.channels.project_id, message.kind), headers, message.payload.into()).await?.await?;
            self.finish(project, batch, message.kind, Outcome::Published).await?;
        }
        Ok(())
    }
    pub fn new(evaluator: Arc<Evaluator>, clock: Arc<dyn Clock>) -> Self {
        Self { evaluator, clock, projects: Mutex::new(HashMap::new()) }
    }
    /// Serialize only while every retained contribution remains publishable.
    pub async fn outbound(&self, project: Uuid, batch: &Prepared, max_payload: usize) -> Result<Vec<pipeline::Outbound>> {
        ensure!(self.publishable(project, batch).await, "batch is not publishable");
        pipeline::outbound(&batch.channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))
    }

    /// Call only with pipeline-validated input. No usage lookup precedes authentication.
    /// The first normalized payload is retained so a transport retry cannot move its day.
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
        // Fingerprint redacted logical records at client time, before receipt-time
        // correction. Transport metadata and request enrichment are not identity.
        let logical_time = DateTime::parse_from_rfc3339(&input.batch.sent_at)?.with_timezone(&Utc);
        let logical_batch = serde_json::from_value(serde_json::to_value(&input.batch)?)?;
        let logical_channels = crate::normalize::normalize_batch(logical_batch, &input.claims, RequestFacts::default(), logical_time)?;
        let mut logical = serde_json::to_value(&logical_channels.events)?;
        logical.as_object_mut().unwrap().remove("attempt");
        for record in logical["events"].as_array_mut().unwrap() {
            record["properties"].as_object_mut().unwrap().remove("$delivery_attempt");
        }
        let mut other = Vec::new();
        for records in [serde_json::to_value(&logical_channels.network.records)?, serde_json::to_value(&logical_channels.errors.records)?, serde_json::to_value(&logical_channels.vitals.records)?] {
            other.push(records);
        }
        let fingerprint = Fingerprint::of(&serde_json::to_vec(&(logical, other))?);
        let mut channels = input.normalize(facts, received_at)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let state = self.projects.lock().await.entry((project, ch_project.clone())).or_default().clone();
        let mut state = state.lock().await;
        let now = self.clock.now();
        state.requests.retain(|_, known| known.expires > now);
        state.records.retain(|_, known| known.2 > now);
        if let Some(known) = state.requests.get(&batch_id) {
            ensure!(known.fingerprint == fingerprint, "batch payload conflict");
            return Ok(known.prepared.clone());
        }
        let mut charges = Vec::new();
        let mut records = Vec::new();
        let mut seen = std::collections::HashSet::new();
        macro_rules! collect {
            ($records:expr, $variant:ident, $amount:expr) => {
                for record in $records {
                    let identity = Contribution::$variant(record.uuid);
                    ensure!(seen.insert(identity.clone()), "duplicate contribution");
                    let mut logical = serde_json::to_value(&*record)?;
                    logical.as_object_mut().unwrap().remove("ts");
                    if let Some(props) = logical.get_mut("properties").and_then(|v| v.as_object_mut()) {
                        props.remove("$delivery_attempt");
                    }
                    let payload = Fingerprint::of(&serde_json::to_vec(&logical)?);
                    if let Some((known, ts, _)) = state.records.get(&identity) {
                        ensure!(*known == payload, "record payload conflict");
                        record.ts = *ts;
                    }
                    let amount = ($amount)(&*record);
                    charges.push(Charge::at(identity.clone(), payload, record.ts, amount));
                    let expires = state.records.get(&identity).map_or(
                        (record.ts.date_naive() + chrono::Days::new(3)).and_hms_opt(0, 0, 0).unwrap().and_utc(),
                        |known| known.2,
                    );
                    records.push((identity, (payload, record.ts, expires)));
                }
            };
        }
        collect!(&mut channels.events.events, Event, |_| Counters { events: 1, ..Counters::default() });
        collect!(&mut channels.network.records, Network, |r: &turmeric_protocol::ingested::IngestedNetworkRecord| Counters {
            network_bytes: [&r.request_body, &r.response_body].into_iter().flatten()
                .filter_map(|body| body.body.as_ref()).map(|body| body.len() as u64).sum(),
            ..Counters::default()
        });
        collect!(&mut channels.errors.records, Error, |r: &turmeric_protocol::ingested::IngestedErrorRecord| Counters {
            console: if r.kind == "console" { u64::from(r.count) } else { 0 },
            ..Counters::default()
        });
        collect!(&mut channels.vitals.records, Vital, |_| Counters::default());
        pipeline::outbound(&channels, max_payload)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        let decision = self.evaluator.admit(project, &ch_project, RequestId::Batch(batch_id.clone()), fingerprint, charges.clone()).await?;
        let prepared = Prepared { channels, decision, charges };
        state.records.extend(records);
        state.requests.insert(batch_id, Retained { fingerprint, prepared: prepared.clone(), expires: now + RETENTION });
        Ok(prepared)
    }

    /// Mark each channel independently. Before attempting publication, mark it
    /// Ambiguous: cancellation or a lost PubAck must never release its usage.
    /// DefiniteFailure is terminal and only valid for proven unattempted data.
    pub async fn finish(&self, project: Uuid, batch: &Prepared, channel: SubjectKind, outcome: Outcome) -> Result<()> {
        ensure!(batch.decision == Decision::Accepted, "batch was rejected");
        for charge in batch.charges.iter().filter(|charge| matches!(
            (&charge.identity, channel),
            (Contribution::Event(_), SubjectKind::Events)
                | (Contribution::Network(_), SubjectKind::Network)
                | (Contribution::Error(_), SubjectKind::Errors)
                | (Contribution::Vital(_), SubjectKind::Vitals)
        )) {
            self.evaluator.finish(project, &batch.channels.project_id, &charge.identity, charge.day, outcome).await?;
        }
        Ok(())
    }

    /// A retained acceptance cannot revive terminal, definitely unpublished data.
    pub async fn publishable(&self, project: Uuid, batch: &Prepared) -> bool {
        if batch.decision != Decision::Accepted { return false; }
        for charge in &batch.charges {
            if !self.evaluator.publishable(project, &batch.channels.project_id, &charge.identity, charge.day).await { return false; }
        }
        true
    }
}
