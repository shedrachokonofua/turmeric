//! Replay admission reserves an upper bound before conditional writes. Only
//! proven foreign asset ownership reduces it; any attempted write retains usage.
//! HTTP quota responses remain the endpoint integration's responsibility.
use std::{collections::HashMap, sync::Arc};

use anyhow::{Result, ensure};
use bytes::Bytes;
use tokio::sync::Mutex;
use turmeric_objects::Storage;
use turmeric_protocol::replay_crypto::Kek;
use turmeric_store::{
    replay::{self, KekLookup, SessionKey},
    usage::Contribution,
};
use uuid::Uuid;

use crate::{
    quota::{Charge, Counters, Decision, Evaluator, Fingerprint, Outcome, RequestId},
    replay::AcceptedChunk,
};

#[derive(Clone)]
pub struct Prepared {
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

type Requests = HashMap<(Uuid, Uuid), Prepared>;

pub struct Adapter {
    evaluator: Arc<Evaluator>,
    requests: Mutex<Requests>,
}
impl Adapter {
    pub fn new(evaluator: Arc<Evaluator>) -> Self {
        Self {
            evaluator,
            requests: Mutex::new(HashMap::new()),
        }
    }

    /// Input must come from `replay::accept`; authentication precedes all reads.
    /// Retain the first timestamps and decision, including rejected requests.
    pub async fn prepare(
        &self,
        project: Uuid,
        chunk: AcceptedChunk,
        objects: &Storage,
    ) -> Result<Prepared> {
        let payload = fingerprint(&chunk)?;
        let mut requests = self.requests.lock().await;
        if let Some(known) = requests.get(&(project, chunk.chunk_id)) {
            ensure!(
                known.charge.payload == payload && known.chunk.project_id == chunk.project_id,
                "replay payload conflict"
            );
            return Ok(known.clone());
        }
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
        let charge = Charge::at(
            Contribution::Replay(object_key.clone()),
            payload,
            chunk.first_ts,
            Counters {
                replay_bytes: bytes,
                ..Counters::default()
            },
        );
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
            operation: Arc::new(Mutex::new(())),
        };
        if recovered && decision == Decision::Accepted {
            self.outcome(project, &prepared, Outcome::Ambiguous).await?;
        }
        requests.insert((project, prepared.chunk.chunk_id), prepared.clone());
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

    #[allow(clippy::too_many_arguments)]
    /// Complete session/storage/index path. Mark uncertainty before the first
    /// write, so cancellation, partial assets and lost responses cannot release.
    pub async fn store_and_publish(
        &self,
        project: Uuid,
        prepared: &Prepared,
        objects: &Storage,
        active: &Kek,
        lookup: &KekLookup,
        js: &async_nats::jetstream::Context,
        max_payload: usize,
    ) -> Result<Stored> {
        let _operation = prepared.operation.lock().await;
        let (proven, message) = self
            .store_locked(project, prepared, objects, active, lookup)
            .await?;
        let payload = serde_json::to_vec(&message)?;
        let published = if payload.len() > max_payload {
            Err(anyhow::anyhow!("replay index too large"))
        } else {
            let mut headers = async_nats::HeaderMap::new();
            headers.insert(
                async_nats::header::NATS_MESSAGE_ID,
                prepared.chunk.chunk_id.to_string().as_str(),
            );
            match js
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
            }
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

    /// Storage after admission when no index can be published. Marks ambiguity
    /// before the first write and settles proven ownership. Cancellation is no
    /// longer possible; a later connected retry publishes the retained chunk.
    pub async fn store(
        &self,
        project: Uuid,
        prepared: &Prepared,
        objects: &Storage,
        active: &Kek,
        lookup: &KekLookup,
    ) -> Result<Stored> {
        let _operation = prepared.operation.lock().await;
        self.store_locked(project, prepared, objects, active, lookup)
            .await
            .map(|(stored, _)| stored)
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
            prepared.decision == Decision::Accepted
                && self
                    .evaluator
                    .publishable(
                        project,
                        &prepared.chunk.project_id,
                        &prepared.charge.identity,
                        prepared.charge.day
                    )
                    .await,
            "replay not publishable"
        );
        self.outcome(project, prepared, Outcome::Ambiguous).await?;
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
            anyhow::bail!("session shredded")
        };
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
    let sealed = turmeric_store::replay::seal_chunk(dek, object_key, &chunk.plaintext)?;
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
