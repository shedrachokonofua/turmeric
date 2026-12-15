//! Replay admission reserves an upper bound before conditional writes. Only
//! proven foreign asset ownership reduces it; any attempted write retains usage.
//! HTTP quota responses remain the endpoint integration's responsibility.
//!
//! Retained admission metadata lives in the process-wide byte-accounted
//! [`Retention`] budget shared with the batch adapter: a chunk keeps only its
//! logical fingerprint, decision, ordered charges and first-admission
//! timestamps for [`RETENTION`], never its accepted input, plaintext, parsed
//! events or assets. A matching retry supplies its own accepted input and
//! reuses the retained decision, charge day and timestamps. An expired or
//! evicted entry is a new admission: HEAD metadata and the evaluator's request
//! decisions still detect a changed payload, and never release an outstanding
//! reservation.
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex as StdMutex, Weak},
};

use anyhow::{Result, anyhow, bail, ensure};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use turmeric_objects::{ObjectMeta, Storage, replay};
use turmeric_protocol::replay::{KekLookup, SessionKey, seal_chunk};
use turmeric_protocol::replay_crypto::Kek;
use turmeric_protocol::usage::Contribution;
use uuid::Uuid;

use crate::{
    quota::{
        Charge, Clock, Counters, Decision, Evaluator, Fingerprint, Outcome, RETENTION, RequestId,
    },
    replay::AcceptedChunk,
    retention::{Entry, Key, ReplayRetained, Retained, Retention},
};

/// One HEAD read, object safe like [`crate::quota::ReadFuture`].
pub type HeadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ObjectMeta, turmeric_objects::Error>> + Send + 'a>>;

/// The HEAD reads replay admission needs before any conditional write.
/// Production passes [`Storage`]; tests answer absent keys without S3.
pub trait Head: Send + Sync {
    fn head<'a>(&'a self, key: &'a str) -> HeadFuture<'a>;
}

impl Head for Storage {
    fn head<'a>(&'a self, key: &'a str) -> HeadFuture<'a> {
        Box::pin(async move { Storage::head(self, key).await })
    }
}

/// Storage, encryption, and JetStream targets for [`Adapter::store_and_publish`].
pub struct ReplaySink<'a> {
    pub objects: &'a Storage,
    pub active: &'a Kek,
    pub lookup: &'a KekLookup,
    pub js: &'a async_nats::jetstream::Context,
    pub max_payload: usize,
}

struct AdmitChunk {
    project: Uuid,
    key: Key,
    chunk: AcceptedChunk,
    payload: Fingerprint,
    now: DateTime<Utc>,
    operation: Arc<Mutex<()>>,
}

#[derive(Clone)]
pub struct Prepared {
    /// This delivery's accepted input, with a matching retry's corrected
    /// timestamps and receipt time projected from its retained admission.
    chunk: AcceptedChunk,
    charge: Charge,
    decision: Decision,
    object_key: String,
    // Serializes retries, including publication, without blocking other chunks.
    operation: Arc<Mutex<()>>,
}
impl Prepared {
    pub fn chunk(&self) -> &AcceptedChunk {
        &self.chunk
    }
    pub fn decision(&self) -> Decision {
        self.decision
    }

    /// Answer a matching retry from retained metadata. The charge, decision and
    /// first-admission timestamps stay; payload, assets and request facts come
    /// from this delivery's accepted input.
    fn retained(
        chunk: AcceptedChunk,
        retained: ReplayRetained,
        operation: Arc<Mutex<()>>,
    ) -> Result<Self> {
        let mut charges = retained.charges.iter();
        let charge = charges
            .next()
            .cloned()
            .ok_or_else(|| anyhow!("retained replay has no charge"))?;
        ensure!(
            charges.next().is_none(),
            "retained replay has extra charges"
        );
        ensure!(
            charge.payload == retained.fingerprint,
            "retained replay fingerprint mismatch"
        );
        let object_key = match &charge.identity {
            Contribution::Replay(object_key) => object_key.clone(),
            _ => bail!("retained replay charge is not a chunk"),
        };
        Ok(Self {
            chunk: AcceptedChunk {
                first_ts: retained.first_ts,
                last_ts: retained.last_ts,
                received_at: retained.received_at,
                ..chunk
            },
            charge,
            decision: retained.decision,
            object_key,
            operation,
        })
    }
}

/// Bytes this request proved. `written` and `deduped` are zero when storage
/// failed before `store_chunk` returned; `accounted` is the settled reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stored {
    pub raw: u64,
    pub written: u64,
    pub deduped: u64,
    pub accounted: u64,
}

type Operations = HashMap<Key, Weak<Mutex<()>>>;

/// One session's admissions currently preparing.
#[derive(Default)]
struct InFlight {
    admissions: usize,
    /// A shred notice arrived while at least one admission was registered.
    /// The admission drops its own retained entry after inserting, so budget
    /// eviction of anything else cannot lose the shred.
    shredded: bool,
}

/// One registered admission. Dropping it deregisters the admission, whether
/// `prepare` returned or its future was dropped mid-flight, and drops the
/// session's retained entries when a notice flagged it. A cancelled admission
/// therefore leaves no registry state, so the registry stays bounded by live
/// admissions.
struct Admission<'a> {
    adapter: &'a Adapter,
    ch_project: String,
    session: String,
}

impl<'a> Admission<'a> {
    fn begin(adapter: &'a Adapter, ch_project: &str, session: &str) -> Self {
        adapter.begin_admission(ch_project, session);
        Self {
            adapter,
            ch_project: ch_project.to_owned(),
            session: session.to_owned(),
        }
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        let shredded = self
            .adapter
            .finish_admission(&self.ch_project, &self.session);
        if shredded {
            self.adapter.retention.evict_replay_session(
                &self.ch_project,
                &self.session,
                self.adapter.clock.now(),
            );
        }
    }
}

pub struct Adapter {
    evaluator: Arc<Evaluator>,
    clock: Arc<dyn Clock>,
    retention: Arc<Retention>,
    /// Publication locks for chunks with a live [`Prepared`]. This is
    /// coordination state, not retained metadata: a weak entry disappears on
    /// the next preparation once no `Prepared` uses it, so the map is bounded
    /// by in-flight chunks and a lock outlives the retained entry's eviction.
    operations: StdMutex<Operations>,
    /// Admissions currently preparing, per session. Also coordination state,
    /// bounded by live admissions: an entry exists only while an [`Admission`]
    /// is alive, and its drop removes the entry when the admission finishes or
    /// its future is cancelled, so notices cannot accumulate state. A shred
    /// sets `shredded` on the sessions registered at that moment (see
    /// [`Self::note_shredded`]). Ids only, never plaintext.
    inflight: StdMutex<HashMap<(String, String), InFlight>>,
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
            operations: StdMutex::new(HashMap::new()),
            inflight: StdMutex::new(HashMap::new()),
        }
    }

    /// Records a shred and drops whatever this process still retains for it.
    /// Called from the notice listener. The notice itself leaves no state:
    /// it only flags admissions that are already in flight, and that flag
    /// disappears when the last of them finishes.
    pub fn note_shredded(&self, ch_project: &str, session_id: &str, now: DateTime<Utc>) {
        // Hold the admission registry across the flag and the eviction. An
        // admission that inserts after the eviction cannot finish in between
        // (finishing needs this lock), so it sees the flag and drops its own
        // entry; one that finished earlier had its entry evicted. The flag is
        // coordination state, not budgeted metadata, so no eviction can lose
        // the shred.
        let mut in_flight = self
            .inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = (ch_project.to_owned(), session_id.to_owned());
        if let Some(entry) = in_flight.get_mut(&key) {
            entry.shredded = true;
        }
        self.retention
            .evict_replay_session(ch_project, session_id, now);
    }

    fn begin_admission(&self, ch_project: &str, session_id: &str) {
        let mut in_flight = self
            .inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        in_flight
            .entry((ch_project.to_owned(), session_id.to_owned()))
            .or_default()
            .admissions += 1;
    }

    /// Deregisters one admission and returns whether a notice arrived while
    /// it was in flight. Only [`Admission`]'s drop calls this; on `true` that
    /// drop evicts the session's retained entries, including the one this
    /// admission just inserted.
    fn finish_admission(&self, ch_project: &str, session_id: &str) -> bool {
        let mut in_flight = self
            .inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let key = (ch_project.to_owned(), session_id.to_owned());
        let Some(entry) = in_flight.get_mut(&key) else {
            return false;
        };
        entry.admissions -= 1;
        let shredded = entry.shredded;
        if entry.admissions == 0 {
            in_flight.remove(&key);
        }
        shredded
    }

    /// Admissions currently registered, for tests that must place a shred
    /// notice inside an in-flight admission.
    #[doc(hidden)]
    pub fn debug_inflight(&self) -> usize {
        self.inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .map(|entry| entry.admissions)
            .sum()
    }

    /// Input must come from `replay::accept`; authentication precedes all reads.
    /// A matching retry keeps the retained decision, ordered charges, charge
    /// day and timestamps while taking its payload and assets from `chunk`.
    pub async fn prepare(
        &self,
        project: Uuid,
        chunk: AcceptedChunk,
        objects: &impl Head,
    ) -> Result<Prepared> {
        // Registered before any I/O: a notice that arrives while this
        // admission is between its reads and its retained insert flags the
        // session. The guard deregisters on drop, so a dropped future (client
        // disconnect) releases the registration and applies the flagged
        // eviction, exactly as a finished admission does.
        let _admission = Admission::begin(self, &chunk.project_id, &chunk.session_id);
        self.prepare_chunk(project, chunk, objects).await
    }

    async fn prepare_chunk(
        &self,
        project: Uuid,
        chunk: AcceptedChunk,
        objects: &impl Head,
    ) -> Result<Prepared> {
        let payload = fingerprint(&chunk)?;
        let now = self.clock.now();
        let key = Key::replay(project, &chunk.project_id, chunk.chunk_id);
        let operation = self.operation(&key);
        let prepared = {
            // One admission per chunk at a time, so concurrent first retries
            // share the first retained decision instead of overwriting it.
            let _operation = operation.lock().await;
            if let Some(retained) = self.retention.replay(&key, now) {
                ensure!(retained.fingerprint == payload, "replay payload conflict");
                Prepared::retained(chunk, retained, operation.clone())?
            } else {
                self.admit_new(
                    AdmitChunk {
                        project,
                        key,
                        chunk,
                        payload,
                        now,
                        operation: operation.clone(),
                    },
                    objects,
                )
                .await?
            }
        };
        Ok(prepared)
    }

    /// The publication lock for `key`. The map only holds weak references, so
    /// an entry lives exactly as long as some `Prepared` for that chunk and the
    /// same lock serializes a retry that arrives after the retained entry was
    /// evicted.
    fn operation(&self, key: &Key) -> Arc<Mutex<()>> {
        let mut operations = self
            .operations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        operations.retain(|_, operation| operation.strong_count() > 0);
        if let Some(operation) = operations.get(key).and_then(Weak::upgrade) {
            return operation;
        }
        let operation = Arc::new(Mutex::new(()));
        operations.insert(key.clone(), Arc::downgrade(&operation));
        operation
    }

    /// A first admission, or a retry whose retained entry expired or was
    /// evicted. HEAD proves durable ownership; the evaluator keeps a changed
    /// payload a conflict and never releases an outstanding reservation.
    async fn admit_new(&self, req: AdmitChunk, objects: &impl Head) -> Result<Prepared> {
        let AdmitChunk {
            project,
            key,
            chunk,
            payload,
            now,
            operation,
        } = req;
        let object_key = replay::chunk_key(
            &chunk.project_id,
            &chunk.session_id,
            chunk.seq,
            &chunk.chunk_id.to_string(),
        )?;
        let mut bytes = chunk.plaintext.len() as u64 + 28;
        let mut recovered = false;
        match objects.head(&object_key).await {
            Ok(meta) => {
                ensure!(
                    meta.accounting_owner.as_deref() == Some(format!("{payload:?}").as_str()),
                    "durable replay payload conflict"
                );
                bytes = meta.size;
                recovered = true;
            }
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(error.into()),
        }
        for asset in chunk.dedupe.assets.values() {
            match objects.head(&asset.key).await {
                Ok(meta) if meta.accounting_owner.as_deref() == Some(&object_key) => {
                    bytes += meta.size;
                    recovered = true;
                }
                Ok(_) => {}
                Err(error) if error.is_not_found() => bytes += asset.bytes.len() as u64,
                Err(error) => return Err(error.into()),
            }
        }
        let mut charge = Charge::at(
            Contribution::Replay(object_key.clone()),
            payload,
            chunk.first_ts,
            Counters {
                replay_bytes: bytes,
                ..Counters::default()
            },
        );
        // An evicted retained entry can move `first_ts` to the next UTC day
        // when `sent_at` is restamped. The chunk already has a reservation;
        // keeping its day avoids charging the same chunk twice. The new byte
        // count is kept, and `admit` rejects growth beyond the reservation.
        if let Some(reserved) = self
            .evaluator
            .retained_reservation(project, &chunk.project_id, &charge.identity, payload)
            .await
        {
            charge.day = reserved.day;
            charge.retained_ts = reserved.retained_ts;
            charge.client_ts = reserved.client_ts;
        }
        let decision = self
            .evaluator
            .admit(
                project,
                &chunk.project_id,
                RequestId::Replay(chunk.chunk_id),
                payload,
                vec![charge.clone()],
            )
            .await?;
        let prepared = Prepared {
            chunk,
            charge,
            decision,
            object_key,
            operation,
        };
        if recovered && decision == Decision::Accepted {
            self.outcome(project, &prepared, Outcome::Ambiguous).await?;
        }
        self.retention.retain(
            vec![Entry {
                key,
                value: Retained::Replay(ReplayRetained {
                    fingerprint: payload,
                    decision,
                    charges: vec![prepared.charge.clone()],
                    first_ts: prepared.chunk.first_ts,
                    last_ts: prepared.chunk.last_ts,
                    received_at: prepared.chunk.received_at,
                }),
                expires: now + RETENTION,
            }],
            now,
        );
        Ok(prepared)
    }

    /// Only safe before any object write attempt. Terminal for this identity.
    pub async fn cancel(&self, project: Uuid, prepared: &Prepared) -> Result<()> {
        let _operation = prepared.operation.lock().await;
        self.outcome(project, prepared, Outcome::DefiniteFailure)
            .await
    }

    async fn outcome(&self, project: Uuid, prepared: &Prepared, outcome: Outcome) -> Result<()> {
        ensure!(prepared.decision == Decision::Accepted, "replay rejected");
        self.evaluator
            .finish(
                project,
                &prepared.chunk.project_id,
                &prepared.charge.identity,
                prepared.charge.day,
                outcome,
            )
            .await
    }

    /// A shredded first attempt proved no write was attempted; drop the
    /// reservation entirely rather than leaving a zero-residual entry.
    async fn release(&self, project: Uuid, prepared: &Prepared) -> Result<()> {
        ensure!(prepared.decision == Decision::Accepted, "replay rejected");
        self.evaluator
            .release(
                project,
                &prepared.chunk.project_id,
                &prepared.charge.identity,
                prepared.charge.day,
            )
            .await
    }

    /// Complete session/storage/index path. Mark uncertainty before the first
    /// write, so cancellation, partial assets and lost responses cannot release.
    pub async fn store_and_publish(
        &self,
        project: Uuid,
        prepared: &Prepared,
        sink: &ReplaySink<'_>,
    ) -> Result<Stored> {
        let &ReplaySink {
            objects,
            active,
            lookup,
            js,
            max_payload,
        } = sink;
        let _operation = prepared.operation.lock().await;
        let (proven, message) = self
            .store_locked(project, prepared, objects, active, lookup)
            .await?;
        let payload = serde_json::to_vec(&message)?;
        let published = if payload.len() > max_payload {
            Err(anyhow::anyhow!("replay index too large"))
        } else {
            use tracing::Instrument as _;

            let producer = turmeric_telemetry::nats::producer_span("replay_index");
            async move {
                let mut headers = async_nats::HeaderMap::new();
                let msg_id = prepared.chunk.chunk_id.to_string();
                headers.insert(async_nats::header::NATS_MESSAGE_ID, msg_id.as_str());
                let msg_id_framing = "NATS/1.0\r\n\r\nNats-Msg-Id: \r\n".len() + msg_id.len();
                let remaining = max_payload
                    .saturating_sub(payload.len())
                    .saturating_sub(msg_id_framing);
                turmeric_telemetry::nats::inject_headers_bounded(&mut headers, remaining);
                let result = match js
                    .publish_with_headers(
                        turmeric_protocol::ingest_subject(
                            &prepared.chunk.project_id,
                            turmeric_protocol::SubjectKind::ReplayIndex,
                        ),
                        headers,
                        payload.into(),
                    )
                    .await
                {
                    Ok(ack) => ack.await.map(|_| ()).map_err(anyhow::Error::from),
                    Err(error) => Err(error.into()),
                };
                if result.is_err() {
                    tracing::Span::current().record("otel.status_code", "ERROR");
                }
                result
            }
            .instrument(producer)
            .await
        };
        if let Err(error) = published {
            return Err(Proven {
                stored: proven,
                source: error,
            }
            .into());
        }
        self.outcome(project, prepared, Outcome::Published).await?;
        Ok(proven)
    }

    async fn store_locked(
        &self,
        project: Uuid,
        prepared: &Prepared,
        objects: &Storage,
        active: &Kek,
        lookup: &KekLookup,
    ) -> Result<(Stored, turmeric_protocol::replay_index::IngestedReplayIndex)> {
        ensure!(
            prepared.decision == Decision::Accepted,
            "replay not publishable"
        );
        // A previous attempt may already have published this chunk. The
        // shredded branch may release the reservation only when this store
        // attempt is the first one to reach storage.
        let prior = self
            .evaluator
            .reservation_outcome(
                project,
                &prepared.chunk.project_id,
                &prepared.charge.identity,
                prepared.charge.day,
            )
            .await;
        let chunk = &prepared.chunk;
        let SessionKey::Open { dek, key_ref } = replay::open_session(
            objects,
            &chunk.project_id,
            &chunk.session_id,
            active,
            lookup,
        )
        .await?
        else {
            // The tombstone precedes the key delete and the notice. A shred seen
            // here can postdate this admission's retained entry, which `admit_new`
            // inserted before any storage read; a notice that came before that
            // insert never flagged it. Drop the session's entries here.
            self.retention.evict_replay_session(
                &chunk.project_id,
                &chunk.session_id,
                self.clock.now(),
            );
            if matches!(prior, None | Some(Outcome::DefiniteFailure)) {
                // The tombstone precedes any object write, so this chunk was
                // never attempted: drop the reservation instead of leaving a
                // retained replay entry after `DefiniteFailure`. A retry
                // finds no reservation, admits again, sees the tombstone and
                // releases the new one.
                self.release(project, prepared).await?;
            }
            anyhow::bail!("session shredded")
        };
        // A chunk released as DefiniteFailure after an earlier shred stays
        // rejected by the evaluator. The tombstone above proves this attempt
        // is shredded too, so answer 410 instead of surfacing that terminal
        // outcome as a retryable 503.
        ensure!(
            self.evaluator
                .publishable(
                    project,
                    &prepared.chunk.project_id,
                    &prepared.charge.identity,
                    prepared.charge.day
                )
                .await,
            "replay not publishable"
        );
        // Mark the attempt only after the shred check and before the chunk
        // write: a shredded session proved no write was attempted, while a
        // cancellation after this point must keep the reservation.
        self.outcome(project, prepared, Outcome::Ambiguous).await?;
        let stored = store_chunk(objects, chunk, &prepared.object_key, &dek).await?;
        self.evaluator
            .settle_replay(
                project,
                &chunk.project_id,
                &prepared.charge,
                stored.accounted,
            )
            .await?;
        let proven = Stored {
            raw: if stored.chunk_written {
                chunk.raw_bytes
            } else {
                0
            },
            written: stored.written,
            deduped: stored.deduped,
            accounted: stored.accounted,
        };
        let message = crate::replay::index_message(
            chunk,
            &prepared.object_key,
            &key_ref,
            stored.bytes,
            stored.accounted,
        );
        Ok((proven, message))
    }
}

/// Storage already settled. The index was not confirmed, so the caller still
/// records the proven bytes and answers 503.
#[derive(Debug)]
pub struct Proven {
    pub stored: Stored,
    source: anyhow::Error,
}
impl std::fmt::Display for Proven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.source)
    }
}
impl std::error::Error for Proven {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

fn fingerprint(chunk: &AcceptedChunk) -> Result<Fingerprint> {
    Ok(Fingerprint::of(&serde_json::to_vec(&(
        &chunk.project_id,
        &chunk.session_id,
        chunk.seq,
        chunk.chunk_id,
        chunk.logical_first_ts,
        chunk.logical_last_ts,
        &chunk.plaintext,
    ))?))
}
pub(crate) struct StoredChunk {
    /// Ciphertext size, whether this request wrote it or a retry found it.
    pub(crate) bytes: u64,
    /// Stable attribution recovered from asset metadata on retry.
    pub(crate) accounted: u64,
    /// Ciphertext and asset bytes this request wrote.
    pub(crate) written: u64,
    /// Extracted asset bytes already present, including on a new chunk.
    pub(crate) deduped: u64,
    /// Whether this request wrote the chunk object.
    pub(crate) chunk_written: bool,
}

/// Writes each extracted asset once, then the sealed chunk once. A retry finds
/// both already there and writes nothing.
pub(crate) async fn store_chunk(
    objects: &turmeric_objects::Storage,
    chunk: &crate::replay::AcceptedChunk,
    object_key: &str,
    dek: &[u8; turmeric_protocol::replay_crypto::DEK_LEN],
) -> anyhow::Result<StoredChunk> {
    let owner = format!("{:?}", fingerprint(chunk)?);
    match objects.head(object_key).await {
        Ok(meta) => ensure!(
            meta.accounting_owner.as_deref() == Some(owner.as_str()),
            "durable replay payload conflict"
        ),
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(error.into()),
    }
    let mut deduped = 0u64;
    let mut asset_written = 0u64;
    let mut asset_accounted = 0u64;
    for asset in chunk.dedupe.assets.values() {
        match objects
            .put_if_absent_owned(
                &asset.key,
                Bytes::from(asset.bytes.clone()),
                Some("application/octet-stream"),
                Some(object_key),
            )
            .await?
        {
            turmeric_objects::PutOutcome::Created => {
                asset_written = asset_written.saturating_add(asset.bytes.len() as u64);
                asset_accounted = asset_accounted.saturating_add(asset.bytes.len() as u64);
            }
            turmeric_objects::PutOutcome::AlreadyExists => {
                deduped = deduped.saturating_add(asset.bytes.len() as u64);
                let meta = objects.head(&asset.key).await?;
                if meta.accounting_owner.as_deref() == Some(object_key) {
                    asset_accounted = asset_accounted.saturating_add(meta.size);
                }
            }
        }
    }
    let sealed = seal_chunk(dek, object_key, &chunk.plaintext)?;
    let mut bytes = sealed.len() as u64;
    let chunk_written = match objects
        .put_if_absent_owned(
            object_key,
            Bytes::from(sealed),
            Some("application/octet-stream"),
            Some(&owner),
        )
        .await?
    {
        turmeric_objects::PutOutcome::Created => bytes,
        turmeric_objects::PutOutcome::AlreadyExists => {
            let meta = objects.head(object_key).await?;
            ensure!(
                meta.accounting_owner.as_deref() == Some(owner.as_str()),
                "durable replay payload conflict"
            );
            bytes = meta.size;
            0
        }
    };
    Ok(StoredChunk {
        bytes,
        accounted: bytes.saturating_add(asset_accounted),
        written: chunk_written.saturating_add(asset_written),
        deduped: if chunk_written == 0 { 0 } else { deduped },
        chunk_written: chunk_written != 0,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;
    use crate::quota::Unlimited;
    use turmeric_telemetry::Metrics;

    struct Time(AtomicI64);

    impl Clock for Time {
        fn now(&self) -> DateTime<Utc> {
            DateTime::from_timestamp(self.0.load(Ordering::SeqCst), 0).unwrap()
        }
    }

    /// Every key is absent: the admission upper bound uses plaintext + 28.
    struct Absent;

    impl Head for Absent {
        fn head<'a>(&'a self, key: &'a str) -> HeadFuture<'a> {
            Box::pin(async move {
                Err(turmeric_objects::Error::NotFound {
                    target: key.to_owned(),
                })
            })
        }
    }

    struct Present(ObjectMeta);

    impl Head for Present {
        fn head<'a>(&'a self, _: &'a str) -> HeadFuture<'a> {
            let meta = self.0.clone();
            Box::pin(async move { Ok(meta) })
        }
    }

    /// Holds one HEAD call until released, so a shred can run while an
    /// admission is between its reads and its retained insert.
    struct Gated {
        entered: tokio::sync::mpsc::UnboundedSender<()>,
        release: Arc<tokio::sync::Notify>,
    }

    impl Head for Gated {
        fn head<'a>(&'a self, key: &'a str) -> HeadFuture<'a> {
            let entered = self.entered.clone();
            let release = self.release.clone();
            let key = key.to_owned();
            Box::pin(async move {
                let _ = entered.send(());
                release.notified().await;
                Err(turmeric_objects::Error::NotFound { target: key })
            })
        }
    }

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seconds, 0).unwrap()
    }

    fn chunk(
        id: Uuid,
        logical: DateTime<Utc>,
        corrected: DateTime<Utc>,
        received_at: DateTime<Utc>,
        plaintext: &str,
    ) -> AcceptedChunk {
        AcceptedChunk {
            project_id: "p".into(),
            session_id: "s".into(),
            distinct_id: String::new(),
            seq: 0,
            chunk_id: id,
            raw_bytes: plaintext.len() as u64,
            logical_first_ts: logical,
            logical_last_ts: logical,
            first_ts: corrected,
            last_ts: corrected,
            received_at,
            dedupe: turmeric_protocol::replay_assets::DedupeOutcome {
                events: serde_json::Value::Array(vec![]),
                assets: Default::default(),
                extracted_bytes: 0,
            },
            plaintext: plaintext.as_bytes().to_vec(),
        }
    }

    fn fixture(capacity: usize) -> (Arc<Time>, Arc<Retention>, Adapter) {
        let clock = Arc::new(Time(AtomicI64::new(at(0).timestamp())));
        let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
        let retention = Arc::new(Retention::new(capacity, Metrics::in_memory()));
        let adapter = Adapter::new(evaluator, clock.clone(), retention.clone());
        (clock, retention, adapter)
    }

    #[tokio::test]
    async fn matching_retries_keep_the_retained_decision_and_timestamps() {
        let (clock, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        let first = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(first.decision(), Decision::Accepted);
        // A retry restamps sent_at, so its own correction moves by a day. The
        // logical pair stays, so the retained admission answers it.
        clock.0.fetch_add(86_400, Ordering::SeqCst);
        let retry = adapter
            .prepare(
                project,
                chunk(
                    id,
                    logical,
                    logical + chrono::Duration::days(1),
                    at(1_001 + 86_400),
                    "a",
                ),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(retry.decision(), Decision::Accepted);
        assert_eq!(retry.chunk().first_ts, first.chunk().first_ts);
        assert_eq!(retry.chunk().last_ts, first.chunk().last_ts);
        assert_eq!(retry.chunk().received_at, first.chunk().received_at);
        assert!(
            retention
                .replay(&Key::replay(project, "p", id), clock.now())
                .is_some()
        );
    }

    #[tokio::test]
    async fn a_changed_payload_conflicts_while_retained_and_after_eviction() {
        let (_, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert!(
            adapter
                .prepare(
                    project,
                    chunk(id, logical, logical, at(1_002), "b"),
                    &Absent
                )
                .await
                .is_err()
        );
        // Eviction drops the adapter's copy; the evaluator's request decision
        // still names the admitted payload.
        retention.shrink(0, at(1_002));
        let error = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_003), "b"),
                &Absent,
            )
            .await
            .err()
            .expect("payload conflict");
        assert!(
            error.to_string().contains("request payload conflicts"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn durable_ownership_conflicts_on_a_changed_payload() {
        let (_, _, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        let owner = Fingerprint::of(b"another chunk");
        let present = Present(ObjectMeta {
            size: 10,
            etag: None,
            accounting_owner: Some(format!("{owner:?}")),
        });
        let error = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &present,
            )
            .await
            .err()
            .expect("durable conflict");
        assert!(
            error
                .to_string()
                .contains("durable replay payload conflict"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn entries_expire_and_a_retry_is_admitted_again() {
        let (clock, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        clock.0.fetch_add(RETENTION.num_seconds(), Ordering::SeqCst);
        let key = Key::replay(project, "p", id);
        assert!(retention.replay(&key, clock.now()).is_none());
        let retry_at = logical + chrono::Duration::hours(1);
        let retry = adapter
            .prepare(
                project,
                chunk(id, logical, retry_at, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(retry.chunk().first_ts, retry_at, "a new admission");
        assert_eq!(
            retention.replay(&key, clock.now()).unwrap().first_ts,
            retry_at
        );
    }

    #[tokio::test]
    async fn eviction_makes_a_retry_a_new_admission_without_releasing_the_reservation() {
        let (_, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        let key = Key::replay(project, "p", id);
        let retained = retention.replay(&key, at(1_001)).unwrap();
        retention.shrink(0, at(1_001));
        assert!(retention.replay(&key, at(1_001)).is_none());
        let retry_at = logical + chrono::Duration::hours(1);
        let retry = adapter
            .prepare(
                project,
                chunk(id, logical, retry_at, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(retry.chunk().first_ts, retry_at, "a new admission");
        // The first admission's reservation still exists: settlement is legal.
        adapter
            .evaluator
            .settle_replay(project, "p", &retained.charges[0], 0)
            .await
            .unwrap();
    }

    /// An evicted replay entry re-admits with a restamped `sent_at`. If that
    /// moves `first_ts` across UTC midnight, the chunk must keep its existing
    /// reservation day instead of reserving the same bytes on both days.
    #[tokio::test]
    async fn an_evicted_replay_retry_keeps_one_reservation_across_midnight() {
        let (clock, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical: DateTime<Utc> = "2026-10-27T23:59:00Z".parse().unwrap();
        let retry_ts: DateTime<Utc> = "2026-10-28T00:01:00Z".parse().unwrap();
        clock.0.store(logical.timestamp(), Ordering::SeqCst);
        let first = adapter
            .prepare(project, chunk(id, logical, logical, logical, "a"), &Absent)
            .await
            .unwrap();
        assert_eq!(first.decision(), Decision::Accepted);
        assert_eq!(adapter.evaluator.debug_reservations(project, "p").await, 1);
        retention.shrink(0, clock.now());
        let retry = adapter
            .prepare(
                project,
                chunk(id, logical, retry_ts, retry_ts, "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(retry.decision(), Decision::Accepted);
        assert_eq!(retry.chunk().first_ts, retry_ts, "a new admission");
        assert_eq!(
            adapter.evaluator.debug_reservations(project, "p").await,
            1,
            "the retry charged the same chunk on a second day"
        );
    }

    #[tokio::test]
    async fn publication_locks_survive_a_matching_retry_and_eviction() {
        let (clock, retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let id = Uuid::new_v4();
        let logical = at(1_000);
        let first = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        clock.0.fetch_add(1, Ordering::SeqCst);
        let retry = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&first.operation, &retry.operation),
            "a matching retry shares the publication lock"
        );
        // Eviction ends the retained entry, not an in-flight lock: the first
        // Prepared still holds it, and the next admission reuses it.
        retention.shrink(0, clock.now());
        let after = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first.operation, &after.operation));
        let old = Arc::downgrade(&first.operation);
        drop((first, retry, after));
        assert_eq!(old.strong_count(), 0);
        // Once every Prepared has dropped, the next admission starts fresh.
        let fresh = adapter
            .prepare(
                project,
                chunk(id, logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert!(!std::ptr::eq(old.as_ptr(), Arc::as_ptr(&fresh.operation)));
    }

    #[tokio::test]
    async fn retained_metadata_holds_no_plaintext() {
        let (_, retention, adapter) = fixture(1 << 20);
        let marker = "plaintext-marker-7c31";
        adapter
            .prepare(
                Uuid::new_v4(),
                chunk(Uuid::new_v4(), at(1_000), at(1_000), at(1_001), marker),
                &Absent,
            )
            .await
            .unwrap();
        let dump = retention.debug_entries().join("\n");
        assert!(dump.contains("ReplayRetained"));
        assert!(!dump.contains(marker), "retained payload escaped: {dump}");
        assert!(retention.retained_bytes() > 0);
        assert!(retention.retained_bytes() < 1 << 20);
    }

    #[tokio::test]
    async fn a_notice_during_prepare_drops_the_entry_when_the_budget_is_tight() {
        // One replay entry fits exactly; shred state inside the budget would
        // have been evicted by the entry's own insert before a re-check.
        // Admission registration is separate coordination state, so neither
        // the budget nor LRU order decides whether the shred is seen.
        let (_, warm_retention, warm_adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let logical = at(1_000);
        warm_adapter
            .prepare(
                project,
                chunk(Uuid::new_v4(), logical, logical, at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        let one_entry = warm_retention.retained_bytes();
        assert!(one_entry > 0);

        let (clock, retention, adapter) = fixture(one_entry);
        let adapter = Arc::new(adapter);
        let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        let head = Gated {
            entered,
            release: release.clone(),
        };
        let id = Uuid::new_v4();
        let uploading = {
            let adapter = Arc::clone(&adapter);
            let uploading = chunk(id, logical, logical, at(1_001), "a");
            tokio::spawn(async move { adapter.prepare(project, uploading, &head).await })
        };
        entered_rx.recv().await.expect("prepare reached HEAD");
        assert_eq!(adapter.debug_inflight(), 1);
        adapter.note_shredded("p", "s", clock.now());
        release.notify_one();
        let prepared = uploading.await.unwrap().unwrap();
        assert_eq!(prepared.decision(), Decision::Accepted);
        assert_eq!(prepared.chunk().chunk_id, id);
        assert!(
            retention
                .replay(&Key::replay(project, "p", id), clock.now())
                .is_none(),
            "the shredded session's retained entry survived"
        );
        assert_eq!(adapter.debug_inflight(), 0);
        assert_eq!(retention.retained_bytes(), 0);
    }

    /// A client disconnect drops the `prepare` future at its first suspension
    /// point. The registration has to go with that future, or each cancelled
    /// admission on a new session leaves an entry for the life of the process.
    #[tokio::test]
    async fn a_cancelled_admission_leaves_no_registry_state() {
        let (_, _, adapter) = fixture(1 << 20);
        let adapter = Arc::new(adapter);
        let project = Uuid::new_v4();
        for i in 0..50 {
            let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
            let head = Gated {
                entered,
                release: Arc::new(tokio::sync::Notify::new()),
            };
            let mut cancelled = chunk(Uuid::new_v4(), at(1_000), at(1_000), at(1_001), "a");
            cancelled.session_id = format!("s{i}");
            let task = {
                let adapter = Arc::clone(&adapter);
                tokio::spawn(async move { adapter.prepare(project, cancelled, &head).await })
            };
            entered_rx.recv().await.expect("prepare reached HEAD");
            assert_eq!(adapter.debug_inflight(), 1);
            task.abort();
            assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        }
        assert_eq!(adapter.debug_inflight(), 0);
    }

    #[tokio::test]
    async fn a_shred_flag_does_not_outlive_a_cancelled_admission() {
        let (clock, retention, adapter) = fixture(1 << 20);
        let adapter = Arc::new(adapter);
        let project = Uuid::new_v4();
        let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let head = Gated {
            entered,
            release: Arc::new(tokio::sync::Notify::new()),
        };
        let task = {
            let adapter = Arc::clone(&adapter);
            let uploading = chunk(Uuid::new_v4(), at(1_000), at(1_000), at(1_001), "a");
            tokio::spawn(async move { adapter.prepare(project, uploading, &head).await })
        };
        entered_rx.recv().await.expect("prepare reached HEAD");
        adapter.note_shredded("p", "s", clock.now());
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        assert_eq!(adapter.debug_inflight(), 0);

        // The notice flagged the admission that was in flight, and that one is
        // gone. A later admission for the same session is not flagged, so its
        // entry stays.
        let later = Uuid::new_v4();
        adapter
            .prepare(
                project,
                chunk(later, at(1_000), at(1_000), at(1_001), "b"),
                &Absent,
            )
            .await
            .unwrap();
        assert!(
            retention
                .replay(&Key::replay(project, "p", later), clock.now())
                .is_some(),
            "a flag from a cancelled admission reached a later one"
        );
        assert_eq!(adapter.debug_inflight(), 0);
    }

    #[test]
    fn shred_notices_leave_no_state_when_nothing_is_in_flight() {
        let (clock, retention, adapter) = fixture(1 << 20);
        for i in 0..1_000 {
            adapter.note_shredded("p", &format!("session-{i}"), clock.now());
        }
        assert_eq!(adapter.debug_inflight(), 0);
        assert_eq!(retention.retained_bytes(), 0);
    }
    /// The shred path released the residual with `DefiniteFailure` but kept
    /// the reservation until the retry window ends. Releasing
    /// the entry itself must leave no trace, whether it was still ambiguous
    /// or already proven failed.
    #[tokio::test]
    async fn releasing_a_shredded_first_attempt_drops_its_reservation() {
        let (_clock, _retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let prepared = adapter
            .prepare(
                project,
                chunk(Uuid::new_v4(), at(1_000), at(1_000), at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        assert_eq!(prepared.decision(), Decision::Accepted);
        assert_eq!(adapter.evaluator.debug_reservations(project, "p").await, 1);
        adapter.release(project, &prepared).await.unwrap();
        assert_eq!(adapter.evaluator.debug_reservations(project, "p").await, 0);
    }

    #[tokio::test]
    async fn releasing_a_definite_failure_drops_its_reservation() {
        let (_clock, _retention, adapter) = fixture(1 << 20);
        let project = Uuid::new_v4();
        let prepared = adapter
            .prepare(
                project,
                chunk(Uuid::new_v4(), at(1_000), at(1_000), at(1_001), "a"),
                &Absent,
            )
            .await
            .unwrap();
        adapter.cancel(project, &prepared).await.unwrap();
        assert_eq!(adapter.evaluator.debug_reservations(project, "p").await, 1);
        adapter.release(project, &prepared).await.unwrap();
        assert_eq!(adapter.evaluator.debug_reservations(project, "p").await, 0);
    }
}
