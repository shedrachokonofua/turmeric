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
use turmeric_protocol::bots;
use turmeric_protocol::usage::Contribution;
use turmeric_protocol::warnings::WarningReason;
use turmeric_protocol::{SubjectKind, wire::Batch};
use turmeric_token::Claims;
use uuid::Uuid;

use crate::{
    normalize::{Channels, RequestFacts},
    pipeline::{self, Validated},
    quota::{
        Charge, Clock, Counters, Decision, Evaluator, Fingerprint, Outcome, RETENTION, RequestId,
    },
    retention::{BatchRetained, Entry, Key, RecordRetained, Retained, Retention},
};

struct AdmitBatch<'a> {
    project: Uuid,
    ch_project: &'a str,
    input: Validated,
    facts: RequestFacts<'a>,
    received_at: DateTime<Utc>,
    max_payload: usize,
    fingerprint: Fingerprint,
    batch_id: String,
    probe: String,
    now: DateTime<Utc>,
}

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
    /// The batch-id spellings whose pre-scoping message ids this publication
    /// looks up, canonical first. Set for every attempt while the window is
    /// open: the shipped SDK replays an unload batch still at attempt 1, so
    /// the attempt says nothing about whether a pre-scoping copy exists. None
    /// once every channel of the acceptance is held under its scoped id, so a
    /// replay of a published acceptance looks up nothing.
    probe: Option<Vec<String>>,
    /// Every spelling the size preflight may probe, canonical first. Kept even
    /// for a published acceptance, whose dedupe probe is off but whose landed
    /// oversize channels still need the preflight.
    spellings: Vec<String>,
    /// Channels whose scoped header exceeds the NATS cap but whose pre-scoping
    /// copy the size preflight found stored. They are claimed and marked
    /// published without a scoped channel publish.
    landed: Vec<SubjectKind>,
    /// Oversize channels no probe could prove stored while the window was
    /// open. They are not published, and the request is answered `413` after
    /// every channel that can publish has its PubAck. Empty when nothing was
    /// refused.
    refused: Vec<SubjectKind>,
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

    /// The batch id normalization already parsed; warnings use it directly.
    pub fn batch_uuid(&self) -> uuid::Uuid {
        self.channels.batch_uuid
    }

    pub fn received_at(&self) -> DateTime<Utc> {
        self.received_at
    }

    /// The oversize channels this request refused. Non-empty means the batch
    /// is answered `413` even though the other channels published.
    pub fn refused(&self) -> &[SubjectKind] {
        &self.refused
    }
}

/// One preparation lock per `(project, ch_project)`.
type Projects = HashMap<(Uuid, String), Arc<Mutex<()>>>;

/// The shared pre-scoping probe: the JetStream context plus the slot `serve`
/// opens while the stream's duplicate window is live and closes after it.
type ProbeStream = Arc<std::sync::Mutex<Option<async_nats::jetstream::stream::Stream>>>;

struct LegacyProbe {
    js: async_nats::jetstream::Context,
    stream: ProbeStream,
}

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
    /// Installed by `serve`; also gates the prepare-time size preflight.
    legacy_probe: std::sync::Mutex<Option<LegacyProbe>>,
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

/// The batch-id spelling whose pre-scoping id is probed: this request's, and
/// the spelling the acceptance was first admitted under when one is retained.
/// Both name the same UUID; a duplicate collapses, so one channel stores at
/// most two markers.
///
/// Only the spellings a client actually sent are probed. A pre-upgrade channel
/// was stored under the spelling its own request carried, and the SDK retries
/// that batch verbatim, so the request spelling finds it. Guessing the other
/// forms stores a marker per channel for every fresh batch, and a marker lives
/// for the stream's max age (72 h) rather than the probe window (24 h): at the
/// sustained rate the runtime budget measures, that fills the JetStream volume.
///
/// Only colon-free spellings are probed. A marker id is `<spelling>:<channel>`,
/// and a spelling that carries a colon can equal another project's message id:
/// `urn:uuid:<V>:events` is exactly the warning id of project `urn`, batch `V`,
/// channel `events`, reason `events_rejected`, and `urn` is a legal project id.
/// `Uuid::parse_str` accepts that URN, so a request spelling with a colon is
/// not probed. A colon-free marker has fewer segments than a scoped id or a
/// warning id and never the `warnings` segment.
fn probe_spellings(admitted: Option<&str>, request: &str) -> Vec<String> {
    let mut spellings: Vec<String> = Vec::with_capacity(2);
    for spelling in admitted.into_iter().chain(std::iter::once(request)) {
        if spelling.contains(':') || Uuid::parse_str(spelling).is_err() {
            continue;
        }
        if !spellings.iter().any(|seen| seen.as_str() == spelling) {
            spellings.push(spelling.to_owned());
        }
    }
    spellings
}

/// The spellings the size preflight probes for a stored copy: the canonical
/// lowercase forms `parse_str` accepts without a colon (hyphenated, 32-hex,
/// braced) plus the uppercase hyphenated variant, beside the spellings the
/// request and the admission carried.
///
/// This is a bounded set, not a case enumeration: a copy stored under mixed
/// case or uppercase 32-hex is not found, and the caller must not treat a miss
/// as proof that nothing is stored. While the window is open that costs the
/// oversize channel, which is refused on its own after the batch's other
/// channels publish; it does not refuse them. The dedupe probe relies on the
/// two spellings a client sent, because a dedupe miss costs one metered
/// duplicate. These markers are stored only for an oversize channel, which
/// makes the cost negligible against the steady state. Colon-bearing forms
/// stay unprobed, for the reason [`probe_spellings`] states.
fn size_spellings(canonical: &str, sent: &[String]) -> Vec<String> {
    let mut spellings: Vec<String> = Vec::with_capacity(sent.len() + 4);
    let mut add = |spelling: String| {
        if spelling.contains(':') || Uuid::parse_str(&spelling).is_err() {
            return;
        }
        if !spellings.iter().any(|seen| seen.as_str() == spelling) {
            spellings.push(spelling);
        }
    };
    if let Ok(parsed) = Uuid::parse_str(canonical) {
        let hyphenated = parsed.hyphenated().to_string();
        add(hyphenated.clone());
        add(hyphenated.to_uppercase());
        add(parsed.simple().to_string());
        add(format!("{{{hyphenated}}}"));
    }
    for spelling in sent {
        add(spelling.clone());
    }
    spellings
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
            legacy_probe: std::sync::Mutex::new(None),
        }
    }

    /// Installs the shared pre-scoping probe. `serve` calls this once; the
    /// same slot the request path reads gates the prepare-time size preflight.
    pub fn set_legacy_probe(&self, js: async_nats::jetstream::Context, stream: ProbeStream) {
        *self.legacy_probe.lock().expect("legacy probe lock") = Some(LegacyProbe { js, stream });
    }

    /// The probe pair, or none once the slot has closed.
    fn probe_handle(
        &self,
    ) -> Option<(
        async_nats::jetstream::Context,
        async_nats::jetstream::stream::Stream,
    )> {
        let (js, stream) = {
            let guard = self.legacy_probe.lock().expect("legacy probe lock");
            let probe = guard.as_ref()?;
            (probe.js.clone(), Arc::clone(&probe.stream))
        };
        let stream = stream.lock().expect("legacy probe stream lock").clone()?;
        Some((js, stream))
    }

    /// Whether every non-empty channel fits the scoped header. `false` is a
    /// size miss the ladder can still degrade past; it stores nothing and
    /// claims no id. The projection that will be published is the one
    /// `preflight_sizes` probes.
    fn fits(channels: &Channels, max_payload: usize, spellings: &[String]) -> Result<bool> {
        let messages = match pipeline::outbound(channels, max_payload, spellings) {
            Ok(messages) => messages,
            Err(error) if error.error_key() == "payload_too_large" => return Ok(false),
            Err(error) => return Err(anyhow::anyhow!("{}", error.error_key())),
        };
        Ok(messages.iter().all(|message| {
            pipeline::check_publishable(message.payload.len(), &message.msg_id, max_payload).is_ok()
        }))
    }

    /// Probes every channel whose scoped id exceeds the NATS cap, once the
    /// caller has chosen the projection it will publish. Returns the channels
    /// a stored copy proves (`landed`) and the oversize channels no probe could
    /// prove (`refused`): a pre-scoping copy under a probed spelling, or the
    /// scoped copy of an earlier attempt whose serialization has since grown
    /// past the cap, is landed. A probe error stays an error: an unproven
    /// lookup is a retryable 503, never a terminal 413.
    ///
    /// With the lookup closed every oversize channel is refused: a fenced
    /// process never looks an id up.
    ///
    /// The scoped lookup only reads: a publish under the scoped id, however
    /// conditional, would claim it, and a claim turns a concurrent or later
    /// fitting publish of the same channel into a duplicate, losing it while
    /// answering success. The pre-scoping lookup still claims, because only
    /// the old id is claimed and this process never publishes under it again.
    /// The degradation ladder likewise checks a body-bearing projection with
    /// `fits` and never this probe, so a channel it strips is not looked up
    /// under its full-size serialization.
    async fn preflight_sizes(
        &self,
        ch_project: &str,
        messages: &[pipeline::Outbound],
        max_payload: usize,
        spellings: &[String],
        lookup: bool,
        scoped: bool,
    ) -> Result<(Vec<SubjectKind>, Vec<SubjectKind>)> {
        let mut landed = Vec::new();
        let mut refused = Vec::new();
        for message in messages {
            if pipeline::check_publishable(message.payload.len(), &message.msg_id, max_payload)
                .is_ok()
            {
                continue;
            }
            let probe = lookup.then(|| self.probe_handle()).flatten();
            let Some((js, stream)) = probe else {
                refused.push(message.kind);
                continue;
            };
            let subject = turmeric_protocol::ingest_subject(ch_project, message.kind);
            let mut found = false;
            for spelling in spellings {
                let id = pipeline::legacy_msg_id(spelling, message.kind);
                if pipeline::legacy_landed(&js, &stream, ch_project, &subject, &id).await? {
                    found = true;
                    break;
                }
            }
            if !found
                && scoped
                && pipeline::scoped_landed(&stream, &subject, &message.msg_id).await?
            {
                found = true;
            }
            if found {
                landed.push(message.kind);
            } else {
                refused.push(message.kind);
            }
        }
        Ok((landed, refused))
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
        // The spelling the client sent is not the identity: `parse_str` folds
        // hyphenated, 32-hex, braced and URN forms into one UUID, and the
        // published `Nats-Msg-Id` is built from that canonical form. Keying
        // retention and admission on the raw string would reserve a second
        // spelling as a new request while JetStream drops its channels.
        let batch_id = Uuid::parse_str(&input.batch.batch_id)
            .map_err(|_| anyhow::anyhow!("malformed_batch"))?
            .to_string();
        let probe = input.batch.batch_id.clone();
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
                    project,
                    input,
                    facts,
                    received_at,
                    max_payload,
                    Projection::Retained(retained),
                )
                .await
            }
            None => {
                let request = RequestId::Batch(batch_id.clone());
                match self
                    .evaluator
                    .retained_variant(project, &ch_project, &request, fingerprint)
                    .await
                {
                    Some((charges, decision)) => {
                        self.rebuild(
                            project,
                            input,
                            facts,
                            received_at,
                            max_payload,
                            Projection::Recovered { charges, decision },
                        )
                        .await
                    }
                    None => {
                        self.admit_new(AdmitBatch {
                            project,
                            ch_project: &ch_project,
                            input,
                            facts,
                            received_at,
                            max_payload,
                            fingerprint,
                            batch_id,
                            probe,
                            now,
                        })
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
    async fn admit_new(&self, req: AdmitBatch<'_>) -> Result<Prepared> {
        let AdmitBatch {
            project,
            ch_project,
            input,
            facts,
            received_at,
            max_payload,
            fingerprint,
            batch_id,
            probe,
            now,
        } = req;
        // Every request probes while the window is open. The shipped SDK
        // replays a batch that left the page on unload still at attempt 1
        // (delivery.ts mints it at 1; transport.ts increments only after a
        // retryable fetch outcome, which the sendBeacon path never gets), so
        // an attempt gate would store that replay a second time under the
        // scoped id.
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
        // The size check runs before any reservation, and on every projection
        // the ladder might publish: a body-bearing channel that does not fit
        // the scoped header can still fit once the body is stripped, and a
        // console channel the same way once it is dropped. This check stores
        // nothing. The probe runs once, on the projection the ladder settles,
        // so a marker can never claim the scoped id of a projection that is
        // then stripped and published.
        let probes = probe_spellings(None, &probe);
        let size = size_spellings(&batch_id, &probes);
        let mut sized = Self::fits(&channels, max_payload, &size)?;
        let mut decision = if sized {
            self.evaluator
                .admit(
                    project,
                    ch_project,
                    RequestId::Batch(batch_id.clone()),
                    fingerprint,
                    charges.clone(),
                )
                .await?
        } else {
            Decision::Rejected
        };
        if decision == Decision::Rejected
            && charges.iter().any(|charge| {
                matches!(&charge.identity, Contribution::Network(id) if !reserved_network.contains_key(id))
                    && charge.amount.network_bytes > 0
            })
        {
            reasons.push(WarningReason::NetworkBodiesRemoved);
            for record in &mut channels.network.records {
                if !reserved_network.contains_key(&record.uuid) {
                    record.request_body = None;
                    record.response_body = None;
                }
            }
            for charge in &mut charges {
                if matches!(&charge.identity, Contribution::Network(id) if !reserved_network.contains_key(id))
                {
                    charge.amount.network_bytes = 0;
                }
            }
            sized = Self::fits(&channels, max_payload, &size)?;
            if sized {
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
            sized = Self::fits(&channels, max_payload, &size)?;
            if sized {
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
        }
        // A settled projection that still does not fit is probed before it is
        // answered: a copy an earlier attempt stored counts as landed, and the
        // channels that fit publish. Nothing else is probed on admission, so
        // no marker can claim the scoped id of a projection this request does
        // not publish under. A projected rejection that fits publishes
        // nothing and is not probed: its retry keeps the retained 429 even
        // when a later attempt's serialization grows past the cap.
        //
        // An oversize channel no probe can prove is refused on its own: the
        // batch is admitted and the channels that fit publish, and the handler
        // answers 413 for the refused channel once their PubAcks land. A batch
        // with nothing publishable is still refused before any reservation.
        // With the lookup closed a fenced process refuses the whole batch, as
        // it must: it cannot tell a stored copy from a missing one.
        let mut landed = Vec::new();
        let mut refused = Vec::new();
        if decision == Decision::Rejected && !sized {
            let messages = pipeline::outbound(&channels, max_payload, &size)
                .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
            let open = self.probe_handle().is_some();
            let (found, denied) = self
                .preflight_sizes(ch_project, &messages, max_payload, &size, open, false)
                .await?;
            if !denied.is_empty() && (!open || denied.len() == messages.len()) {
                anyhow::bail!("payload_too_large");
            }
            landed = found;
            refused = denied;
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
            probe: Some(probes),
            spellings: size,
            landed,
            refused,
        };
        records.push(Entry {
            key: Key::batch(project, ch_project, &batch_id),
            value: Retained::Batch(BatchRetained {
                fingerprint,
                decision,
                charges: prepared.charges.clone(),
                reasons: prepared.reasons.clone(),
                received_at,
                published: false,
                probe_spelling: probe,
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
    async fn rebuild(
        &self,
        project: Uuid,
        input: Validated,
        facts: RequestFacts<'_>,
        received_at: DateTime<Utc>,
        max_payload: usize,
        projection: Projection,
    ) -> Result<Prepared> {
        let request = input.batch.batch_id.clone();
        // See `admit_new`: the probe is not gated on the attempt. The shipped
        // SDK replays an unload batch still at attempt 1, and a pre-scoping
        // copy stored for it must be found.
        let (charges, decision, reasons, received_at, wanted, admitted) = match projection {
            Projection::Retained(retained) => {
                // A retained acceptance published in full needs no lookup: every
                // channel is held under its scoped id. Otherwise the spelling it
                // was admitted under is probed beside the canonical and the
                // request's spelling.
                let wanted = !retained.published;
                (
                    retained.charges,
                    retained.decision,
                    Some(retained.reasons),
                    retained.received_at,
                    wanted,
                    Some(retained.probe_spelling),
                )
            }
            // Recovered after eviction: nothing records which spelling the
            // acceptance's pre-scoping copies used. The canonical and this
            // request's spelling are both probed, which covers a legacy copy
            // stored in either form.
            Projection::Recovered { charges, decision } => {
                (charges, decision, None, received_at, true, None)
            }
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
        let spellings = probe_spellings(admitted.as_deref(), &request);
        let probe = wanted.then(|| spellings.clone());
        // Only the adapter's own entry carries the first attempt's reasons.
        // A recovered projection re-derives them from what it drops.
        let reasons =
            reasons.unwrap_or_else(|| recovered_reasons(&channels, &charges, &measured, decision));
        let kept = apply_projection(&mut channels, &by_identity, &bodies, &measured)?;
        ensure!(
            kept == by_identity.len(),
            "retained batch cannot be rebuilt"
        );
        let size = size_spellings(&channels.events.batch_id, &spellings);
        let messages = pipeline::outbound(&channels, max_payload, &size)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
        // A rejected batch publishes nothing, so a retry whose serialization
        // has grown past the cap still returns the retained 429 and is never
        // probed.
        //
        // A channel whose PubAck was recorded is stored whatever its current
        // serialization, so it is landed without a probe: a partially
        // published acceptance still answers its retry, even after the probe
        // window has closed. The remaining oversize channels are probed, so a
        // copy stored under a pre-scoping id or under the scoped id of an
        // earlier attempt is landed instead of refused 413.
        //
        // A published acceptance stored every channel, so every one of them is
        // landed: the retry claims the scoped ids instead of publishing their
        // data again. That keeps a retry's 200 truthful: each channel has a
        // recorded PubAck, and the claim trusts neither a duplicate
        // acknowledgement nor a probe for data it does not publish.
        let mut landed = Vec::new();
        for message in &messages {
            if pipeline::check_publishable(message.payload.len(), &message.msg_id, max_payload)
                .is_ok()
            {
                continue;
            }
            let identities = channel_identities(&charges, message.kind);
            if self
                .evaluator
                .channel_stored(project, &channels.events.project_id, &identities)
                .await
            {
                landed.push(message.kind);
            }
        }
        let mut refused = Vec::new();
        if decision != Decision::Rejected && wanted {
            let open = self.probe_handle().is_some();
            let pending: Vec<_> = messages
                .iter()
                .filter(|message| !landed.contains(&message.kind))
                .cloned()
                .collect();
            let (mut found, denied) = self
                .preflight_sizes(
                    &channels.events.project_id,
                    &pending,
                    max_payload,
                    &size,
                    open,
                    true,
                )
                .await?;
            // A fenced process cannot prove a stored copy, so it keeps the
            // post-window answer: the whole retry is refused before anything
            // publishes.
            if !open && !denied.is_empty() {
                anyhow::bail!("payload_too_large");
            }
            landed.append(&mut found);
            refused = denied;
        } else if decision != Decision::Rejected {
            // The retained acceptance was published in full: every channel is
            // stored and landed.
            landed = messages.iter().map(|message| message.kind).collect();
        }
        Ok(Prepared {
            channels,
            decision,
            charges,
            reasons,
            received_at,
            probe,
            spellings: size,
            landed,
            refused,
        })
    }

    /// Serial publication with per-channel outcomes. Each non-empty channel is
    /// marked `Ambiguous` before submitting, so cancellation or a lost PubAck
    /// conservatively retains its usage, and `Published` after its PubAck.
    /// The next channel is submitted only after this PubAck: a missing stream
    /// is reported on the acknowledgement, so only this order leaves every
    /// later channel proven unattempted. A definite failure is terminal and
    /// rejects the whole retry.
    ///
    /// `legacy_stream` is the stream a retried batch's pre-scoping message ids
    /// are looked up in before publishing. The ingest process supplies it while
    /// a pre-scoping copy can still be in the duplicate window. `Prepared::probe`
    /// names the spellings those ids use, and is none once every channel of the
    /// acceptance is held under its scoped id.
    ///
    /// Every unheld channel of the acceptance is looked up in one wave before
    /// the serial data publications: the markers of all channels and spellings
    /// go out together, so the lookup costs one acknowledgement round trip
    /// instead of one per channel and spelling. Probes publish only on the
    /// migration subject, so they do not weaken the proven-unattempted order
    /// below; a wave failure leaves every data channel unattempted.
    pub async fn publish(
        &self,
        project: Uuid,
        batch: &Prepared,
        js: &async_nats::jetstream::Context,
        max_payload: usize,
        legacy_stream: Option<&async_nats::jetstream::stream::Stream>,
    ) -> Result<()> {
        let probe = batch.probe.as_deref().zip(legacy_stream);
        let messages = self.outbound(project, batch, max_payload).await?;
        let mut found = Vec::new();
        if let Some((spellings, stream)) = probe {
            let mut lookups = Vec::new();
            for message in &messages {
                if batch.landed.contains(&message.kind) || batch.refused.contains(&message.kind) {
                    continue;
                }
                let project_id = batch.channels.project_id.clone();
                let subject = turmeric_protocol::ingest_subject(&project_id, message.kind);
                let ids: Vec<String> = spellings
                    .iter()
                    .map(|spelling| pipeline::legacy_msg_id(spelling, message.kind))
                    .collect();
                let kind = message.kind;
                lookups.push(async move {
                    pipeline::probe_legacy(js, stream, &project_id, &subject, &ids)
                        .await
                        .map(|landed| (kind, landed))
                });
            }
            for result in futures_util::future::join_all(lookups).await {
                let (kind, landed) = result?;
                if landed {
                    found.push(kind);
                }
            }
        }
        for message in messages {
            if batch.refused.contains(&message.kind) {
                // No probe could prove this channel stored and its scoped
                // header cannot fit, so it is not published. Its reservation
                // keeps the outcome unset: the channel is neither proved
                // stored nor proved unattempted.
                continue;
            }
            if batch.landed.contains(&message.kind) || found.contains(&message.kind) {
                // The channel is already stored, under a pre-scoping id or
                // its scoped one, and cannot fit the scoped header in its
                // current serialization. Claiming its scoped id keeps a later
                // or concurrent publish from storing a second copy; the data
                // it deduplicates is proven stored above.
                pipeline::publish_marker(js, &batch.channels.project_id, &message.msg_id).await?;
                self.finish(project, batch, message.kind, Outcome::Published)
                    .await?;
                continue;
            }
            self.finish(project, batch, message.kind, Outcome::Ambiguous)
                .await?;
            pipeline::publish_scoped(
                js,
                turmeric_protocol::ingest_subject(&batch.channels.project_id, message.kind),
                &message,
                max_payload,
            )
            .await?;
            self.finish(project, batch, message.kind, Outcome::Published)
                .await?;
        }
        // A batch with a refused channel is not published in full: a retry
        // must probe again and repeat the refusal instead of being treated as
        // an acknowledged acceptance.
        if batch.refused.is_empty() {
            self.retention.mark_batch_published(&Key::batch(
                project,
                &batch.channels.project_id,
                batch.batch_id(),
            ));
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
        pipeline::outbound(&batch.channels, max_payload, &batch.spellings)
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
        let identities = channel_identities(&batch.charges, channel);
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

fn channel_identities(charges: &[Charge], channel: SubjectKind) -> Vec<(Contribution, NaiveDate)> {
    charges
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
    let channels =
        crate::pipeline::normalize_checked(batch, claims, RequestFacts::default(), epoch)
            .map_err(|error| anyhow::anyhow!("{}", error.error_key()))?;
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
            bots::BOT_PROPERTY,
            bots::RAW_USER_AGENT_PROPERTY,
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
            "batch_id": "6f1c3a9e-2b7d-4c1a-8e5f-0d9a7b3c2e14", "sent_at": at.to_rfc3339(), "attempt": 1,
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

    #[test]
    fn probed_spellings_are_the_ones_the_client_sent() {
        let canonical = "1b4e28ba-2fa1-11d2-883f-0016d3cca427";
        let simple = "1b4e28ba2fa111d2883f0016d3cca427";
        // A fresh canonical request probes only itself: guessing the other
        // forms would store a marker per channel for every batch.
        assert_eq!(probe_spellings(None, canonical), vec![canonical]);
        // A 32-hex request probes the form its pre-upgrade copy was stored under.
        assert_eq!(probe_spellings(None, simple), vec![simple]);
        // A colon-bearing request is not probed: its marker can name another
        // project's warning id. Braces carry no colon, so they are probed.
        assert!(probe_spellings(None, &format!("urn:uuid:{canonical}")).is_empty());
        assert_eq!(
            probe_spellings(None, &format!("{{{canonical}}}")),
            vec![format!("{{{canonical}}}")]
        );
        // A retained acceptance also probes the spelling it was admitted under,
        // and a repeat collapses.
        assert_eq!(
            probe_spellings(Some(simple), canonical),
            vec![simple, canonical]
        );
        assert_eq!(probe_spellings(Some(canonical), canonical), vec![canonical]);
        // A raw string carrying a project and a warning suffix must never be
        // probed: its marker would be named like another project's warning.
        let hostile = "victim:1b4e28ba-2fa1-11d2-883f-0016d3cca427:events:events_rejected";
        let spellings = probe_spellings(Some(hostile), hostile);
        assert!(spellings.is_empty());
    }

    #[test]
    fn size_probe_spellings_cover_the_canonical_forms() {
        let canonical = "1b4e28ba-2fa1-11d2-883f-0016d3cca427";
        let simple = "1b4e28ba2fa111d2883f0016d3cca427";
        let upper = canonical.to_uppercase();
        let braced = format!("{{{canonical}}}");
        // The canonical lowercase forms, plus the uppercase hyphenated
        // variant. Case variants beyond that are not generated on purpose:
        // the set is bounded, and a miss refuses only the oversize channel.
        let spellings = size_spellings(canonical, &[simple.to_owned()]);
        assert_eq!(spellings[0], canonical);
        for spelling in [&upper, &simple.to_owned(), &braced] {
            assert!(
                spellings.contains(spelling),
                "{spelling} is not probed: {spellings:?}"
            );
        }
        assert_eq!(
            spellings.iter().filter(|seen| *seen == canonical).count(),
            1,
            "a repeated spelling is probed once"
        );
        // The URN form stays unprobed: its marker can name project `urn`'s
        // warning id.
        let urn = format!("urn:uuid:{canonical}");
        let spellings = size_spellings(canonical, &[urn]);
        assert!(
            spellings.iter().all(|seen| !seen.contains(':')),
            "a colon-bearing spelling was probed: {spellings:?}"
        );
    }

    #[test]
    fn the_size_probe_does_not_enumerate_case_variants() {
        let canonical = "1b4e28ba-2fa1-11d2-883f-0016d3cca427";
        let upper = canonical.to_uppercase();
        let mixed = format!("{}{}", upper[..8].to_lowercase(), &upper[8..]);
        let upper_simple = canonical.replace('-', "").to_uppercase();
        let spellings = size_spellings(canonical, &[]);
        assert!(
            !spellings.contains(&mixed),
            "the probe is bounded; mixed case is not a probed form: {spellings:?}"
        );
        assert!(
            !spellings.contains(&upper_simple),
            "the probe is bounded; uppercase 32-hex is not a probed form: {spellings:?}"
        );
    }

    #[test]
    fn a_probe_id_cannot_name_a_warning_or_a_scoped_channel() {
        use turmeric_protocol::warnings::{IngestionWarning, WarningChannel};

        let batch = Uuid::parse_str("1b4e28ba-2fa1-11d2-883f-0016d3cca427").unwrap();
        let project = "victim";
        // The URN form is the one that collides: `urn:uuid:<V>:events` is the
        // warning id of project `urn`. It must not be probed at all.
        let urn = format!("urn:uuid:{batch}");
        let spellings = probe_spellings(Some(urn.as_str()), &urn);
        assert!(
            !spellings.iter().any(|seen| seen.contains(':')),
            "a colon-bearing spelling was probed: {spellings:?}"
        );
        let warnings: Vec<String> = [
            (WarningChannel::Events, WarningReason::EventsRejected),
            (WarningChannel::Network, WarningReason::NetworkBodiesRemoved),
            (WarningChannel::Console, WarningReason::ConsoleDropped),
            (WarningChannel::Replay, WarningReason::ReplayDisabled),
        ]
        .into_iter()
        .map(|(channel, reason)| {
            IngestionWarning {
                project_id: project.to_owned(),
                ts: Utc::now(),
                channel,
                reason,
                batch_id: batch,
            }
            .message_id()
        })
        .collect();
        let scoped: Vec<String> = [
            SubjectKind::Events,
            SubjectKind::Network,
            SubjectKind::Errors,
            SubjectKind::Vitals,
        ]
        .into_iter()
        .map(|kind| format!("{project}:{batch}:{}:v2", kind.as_str()))
        .collect();
        for spelling in &spellings {
            for kind in [
                SubjectKind::Events,
                SubjectKind::Network,
                SubjectKind::Errors,
                SubjectKind::Vitals,
            ] {
                let probe = crate::pipeline::legacy_msg_id(spelling, kind);
                assert!(
                    !warnings.iter().any(|id| id == &probe),
                    "{probe} claims a warning id"
                );
                assert!(
                    !scoped.iter().any(|id| id == &probe),
                    "{probe} claims a scoped id"
                );
            }
        }
    }
}
