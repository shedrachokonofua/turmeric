//! Acceptance rules for one replay chunk (`spec/replay.md`).
//!
//! The order matches the batch endpoint up to the session check: origin,
//! token, project, gunzip under the decompressed cap, JSON depth, typed parse,
//! session binding. After that the chunk is redacted, its assets are lifted
//! out, and what remains is sealed under the session DEK. The caller stores
//! the objects and publishes the index; this module decides what those are.

use std::io::Read;

use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::Value;
use turmeric_protocol::replay_assets::{self, DedupeOutcome};
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use turmeric_store::replay::{self, SessionKey};
use turmeric_token::TokenError;
use uuid::Uuid;

use crate::pipeline::{self, KeyLookup, Limits, Rejection};

/// Replay byte caps; JSON depth and body timeout use the batch settings.
#[derive(Debug, Clone)]
pub struct ReplayLimits {
    pub max_raw_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub asset_min_bytes: usize,
}

/// One chunk as the handler read it.
#[derive(Debug, Clone, Copy)]
pub struct ChunkRequest<'a> {
    pub token: &'a str,
    pub origin: &'a str,
    pub body: &'a [u8],
    pub gzipped: bool,
    pub received_at: DateTime<Utc>,
}

/// The chunk after every check, ready to store and publish.
#[derive(Debug, Clone)]
pub struct AcceptedChunk {
    pub project_id: String,
    pub session_id: String,
    pub seq: u64,
    pub chunk_id: Uuid,
    /// Decompressed JSON size before redaction and dedupe.
    pub raw_bytes: u64,
    pub first_ts: DateTime<Utc>,
    pub last_ts: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub dedupe: DedupeOutcome,
    /// The redacted, deduped events as JSON, the plaintext that gets sealed.
    pub plaintext: Vec<u8>,
}

/// Why a chunk was refused. Status codes and error keys match the batch
/// endpoint, plus `410 session_shredded` for a session whose key was deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkRejection {
    Batch(Rejection),
    /// The body is not the chunk object.
    Malformed,
    /// The session was shredded. The SDK drops the chunk.
    Shredded,
}

impl ChunkRejection {
    pub fn status(&self) -> u16 {
        match self {
            Self::Batch(rejection) => rejection.status(),
            Self::Malformed => 400,
            Self::Shredded => 410,
        }
    }

    pub fn error_key(&self) -> &'static str {
        match self {
            Self::Batch(rejection) => rejection.error_key(),
            Self::Malformed => "malformed_chunk",
            Self::Shredded => "session_shredded",
        }
    }
}

#[derive(Debug, Deserialize)]
struct RawChunk {
    session_id: String,
    seq: u64,
    chunk_id: Uuid,
    first_ts: DateTime<Utc>,
    last_ts: DateTime<Utc>,
    sent_at: DateTime<Utc>,
    events: Value,
}

/// Runs the acceptance rules. Storage and NATS happen after this returns.
pub fn accept(
    limits: &Limits,
    replay: &ReplayLimits,
    keys: &KeyLookup,
    request: ChunkRequest<'_>,
) -> Result<AcceptedChunk, ChunkRejection> {
    let ChunkRequest {
        token,
        origin,
        body,
        gzipped,
        received_at,
    } = request;
    if body.len() > replay.max_raw_bytes {
        return Err(reject(Rejection::BodyTooLarge));
    }
    if !limits
        .allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
    {
        return Err(reject(Rejection::OriginNotAllowed));
    }
    let claims = turmeric_token::verify(token, keys, received_at.timestamp(), Some(origin))
        .map_err(|error| reject(Rejection::Token(error)))?;
    if claims.project != limits.project_id {
        return Err(reject(Rejection::TokenProjectMismatch));
    }
    let json = if gzipped {
        gunzip(body, replay.max_decompressed_bytes)?
    } else {
        if body.len() > replay.max_decompressed_bytes {
            return Err(reject(Rejection::BodyTooLarge));
        }
        body.to_vec()
    };
    if pipeline::json_depth_exceeds(&json, limits.max_json_depth) {
        return Err(reject(Rejection::TooDeep));
    }
    let chunk: RawChunk = serde_json::from_slice(&json).map_err(|_| ChunkRejection::Malformed)?;
    if chunk.session_id != claims.session_id {
        return Err(reject(Rejection::SessionMismatch));
    }
    if chunk.last_ts < chunk.first_ts {
        return Err(ChunkRejection::Malformed);
    }
    if !chunk.events.as_array().is_some_and(|events| !events.is_empty()) {
        return Err(ChunkRejection::Malformed);
    }
    let _ = chunk.sent_at;
    let dedupe = replay_assets::dedupe(&limits.project_id, &chunk.events, replay.asset_min_bytes);
    let plaintext = serde_json::to_vec(&dedupe.events).map_err(|_| ChunkRejection::Malformed)?;
    Ok(AcceptedChunk {
        project_id: claims.project,
        session_id: chunk.session_id,
        seq: chunk.seq,
        chunk_id: chunk.chunk_id,
        raw_bytes: u64::try_from(json.len()).unwrap_or(u64::MAX),
        first_ts: chunk.first_ts,
        last_ts: chunk.last_ts,
        received_at,
        dedupe,
        plaintext,
    })
}

fn reject(rejection: Rejection) -> ChunkRejection {
    ChunkRejection::Batch(rejection)
}

fn gunzip(body: &[u8], cap: usize) -> Result<Vec<u8>, ChunkRejection> {
    let mut out = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    GzDecoder::new(body)
        .take(limit)
        .read_to_end(&mut out)
        .map_err(|_| reject(Rejection::BadGzip))?;
    if out.len() > cap {
        return Err(reject(Rejection::BodyTooLarge));
    }
    Ok(out)
}

/// The index message for one stored chunk. `stored_bytes` is the ciphertext
/// size; a retry that wrote nothing passes the size of the object already there.
pub fn index_message(chunk: &AcceptedChunk, object_key: &str, key_ref: &str, stored_bytes: u64) -> IngestedReplayIndex {
    IngestedReplayIndex {
        project_id: chunk.project_id.clone(),
        records: vec![ReplayChunk {
            session_id: chunk.session_id.clone(),
            seq: chunk.seq,
            object_key: object_key.to_owned(),
            first_ts: chunk.first_ts,
            last_ts: chunk.last_ts,
            bytes: stored_bytes,
            raw_bytes: chunk.raw_bytes,
            asset_refs: chunk.dedupe.assets.keys().cloned().collect(),
            key_ref: key_ref.to_owned(),
            received_at: chunk.received_at,
        }],
    }
}

/// Whether the session key says the chunk may be stored.
pub fn session_open(key: SessionKey) -> Result<SessionKey, ChunkRejection> {
    match key {
        SessionKey::Shredded => Err(ChunkRejection::Shredded),
        open => Ok(open),
    }
}

/// The trailing segment of the chunk object.
pub fn chunk_name(chunk: &AcceptedChunk) -> String {
    replay::chunk_name(chunk.seq, &chunk.chunk_id.to_string())
}

