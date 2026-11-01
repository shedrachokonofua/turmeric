//! Acceptance rules for one replay chunk (`spec/replay.md`).
//!
//! The order matches the batch endpoint up to the session check: origin,
//! token, project, gunzip under the decompressed cap, JSON depth, typed parse,
//! session binding. After that the chunk is redacted, its assets are lifted
//! out, and what remains is sealed under the session DEK. The caller stores
//! the objects and publishes the index; this module decides what those are.

use std::collections::HashMap;
use std::io::Read;
use std::sync::{LazyLock, Mutex};

use chrono::{DateTime, Utc};
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::Value;
use turmeric_protocol::replay_assets::{self, DedupeOutcome};
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use turmeric_store::replay::{self, SessionKey};
use uuid::Uuid;

use crate::normalize::{self, TS_HORIZON_SECS};
use crate::pipeline::{self, KeyLookup, Limits, ProjectIdentity, Rejection};

/// Session maximum age (`spec/edge.md`). A corrected span longer than this is
/// malformed even when both ends sit inside the 25 h horizon.
const SESSION_MAX_AGE_SECS: i64 = 24 * 3600;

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

/// First corrected timestamps for a chunk identity. The SDK restamps `sent_at`
/// on every send, so a later correction would move the charge day and the
/// fingerprint. A retry keeps this record.
#[derive(Clone)]
struct RetainedTimes {
    first_ts: DateTime<Utc>,
    last_ts: DateTime<Utc>,
    received_at: DateTime<Utc>,
    plaintext: Vec<u8>,
}

static RETAINED_TIMES: LazyLock<Mutex<HashMap<(String, Uuid), RetainedTimes>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// First corrected timestamps and sealed events of this chunk, if retained.
fn retained_chunk_times(project_id: &str, chunk_id: Uuid) -> Option<RetainedTimes> {
    RETAINED_TIMES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&(project_id.to_owned(), chunk_id))
        .cloned()
}

fn remember_times(project_id: &str, chunk_id: Uuid, times: RetainedTimes) {
    RETAINED_TIMES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry((project_id.to_owned(), chunk_id))
        .or_insert(times);
}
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
    project: &ProjectIdentity,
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
    if !project
        .allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
    {
        return Err(reject(Rejection::OriginNotAllowed));
    }
    let claims = turmeric_token::verify(token, keys, received_at.timestamp(), Some(origin))
        .map_err(|error| reject(Rejection::Token(error)))?;
    if claims.project != project.project_id {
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
    if !chunk
        .events
        .as_array()
        .is_some_and(|events| !events.is_empty())
    {
        return Err(ChunkRejection::Malformed);
    }
    let skew_ms = normalize::batch_skew_ms(received_at, chunk.sent_at);
    let horizon = chrono::Duration::seconds(TS_HORIZON_SECS);
    let dedupe = replay_assets::dedupe(&project.project_id, &chunk.events, replay.asset_min_bytes);
    let plaintext = serde_json::to_vec(&dedupe.events).map_err(|_| ChunkRejection::Malformed)?;
    let known = retained_chunk_times(&claims.project, chunk.chunk_id);
    let (first_ts, last_ts, received_at) = if let Some(retained) = known {
        // The SDK refreshes `sent_at` on every send of a retained chunk. The
        // first correction stays when the events still match: a later skew
        // must not move its charge day or reject it past the horizon. A
        // changed payload is corrected again, so prepare still conflicts.
        if retained.plaintext == plaintext {
            (retained.first_ts, retained.last_ts, retained.received_at)
        } else {
            let first_ts = normalize::corrected_ts(chunk.first_ts, skew_ms, received_at, horizon)
                .ok_or(ChunkRejection::Malformed)?;
            let last_ts = normalize::corrected_ts(chunk.last_ts, skew_ms, received_at, horizon)
                .ok_or(ChunkRejection::Malformed)?;
            (first_ts, last_ts, received_at)
        }
    } else {
        let first_ts = normalize::corrected_ts(chunk.first_ts, skew_ms, received_at, horizon)
            .ok_or(ChunkRejection::Malformed)?;
        let last_ts = normalize::corrected_ts(chunk.last_ts, skew_ms, received_at, horizon)
            .ok_or(ChunkRejection::Malformed)?;
        remember_times(
            &claims.project,
            chunk.chunk_id,
            RetainedTimes {
                first_ts,
                last_ts,
                received_at,
                plaintext: plaintext.clone(),
            },
        );
        (first_ts, last_ts, received_at)
    };
    if last_ts < first_ts || last_ts - first_ts > chrono::Duration::seconds(SESSION_MAX_AGE_SECS) {
        return Err(ChunkRejection::Malformed);
    }
    Ok(AcceptedChunk {
        project_id: claims.project,
        session_id: chunk.session_id,
        seq: chunk.seq,
        chunk_id: chunk.chunk_id,
        raw_bytes: u64::try_from(json.len()).unwrap_or(u64::MAX),
        first_ts,
        last_ts,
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
/// `bytes_stored` adds assets first stored on behalf of this chunk and stays
/// stable when a retry recovers the same chunk and assets.
pub fn index_message(
    chunk: &AcceptedChunk,
    object_key: &str,
    key_ref: &str,
    stored_bytes: u64,
    bytes_stored: u64,
) -> IngestedReplayIndex {
    IngestedReplayIndex {
        project_id: chunk.project_id.clone(),
        records: vec![ReplayChunk {
            session_id: chunk.session_id.clone(),
            seq: chunk.seq,
            object_key: object_key.to_owned(),
            first_ts: chunk.first_ts,
            last_ts: chunk.last_ts,
            bytes: stored_bytes,
            bytes_stored,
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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::io::Write;
    use turmeric_protocol::replay_assets::reinline;

    const ORIGIN: &str = "http://127.0.0.1:4173";
    const KEY: &[u8] = &[7u8; 32];
    const NOW: i64 = 1_792_454_400;

    fn limits() -> Limits {
        Limits {
            max_raw_bytes: 64,
            max_decompressed_bytes: 64,
            max_events_per_batch: 500,
            max_json_depth: 8,
        }
    }

    fn replay_limits() -> ReplayLimits {
        ReplayLimits {
            max_raw_bytes: 256,
            max_decompressed_bytes: 512,
            asset_min_bytes: 32,
        }
    }

    fn keys(kid: &str) -> Option<Vec<u8>> {
        (kid == "k1").then(|| KEY.to_vec())
    }

    fn token(session: &str) -> String {
        turmeric_token::mint(
            &turmeric_token::Claims {
                kid: "k1".into(),
                project: "dev".into(),
                origin: ORIGIN.into(),
                session_id: session.into(),
                user: None,
                iat: NOW - 10,
                exp: NOW + 3600,
            },
            KEY,
        )
    }

    fn received() -> DateTime<Utc> {
        Utc.timestamp_opt(NOW, 0).unwrap()
    }

    fn body(session: &str, events: Value) -> Vec<u8> {
        let stamp = "2026-10-20T12:00:00.000Z";
        serde_json::to_vec(&serde_json::json!({
            "session_id": session,
            "seq": 3,
            "chunk_id": "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e11",
            "first_ts": stamp,
            "last_ts": stamp,
            "sent_at": stamp,
            "events": events,
        }))
        .unwrap()
    }

    fn run(
        body: &[u8],
        gzipped: bool,
        replay: &ReplayLimits,
    ) -> Result<AcceptedChunk, ChunkRejection> {
        accept(
            &limits(),
            &ProjectIdentity {
                project_id: "dev".into(),
                allowed_origins: vec![ORIGIN.into()],
            },
            replay,
            &keys,
            ChunkRequest {
                token: &token("s1"),
                origin: ORIGIN,
                body,
                gzipped,
                received_at: received(),
            },
        )
    }

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(bytes).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn replay_raw_cap_is_independent_of_the_batch_cap() {
        let json = body("s1", serde_json::json!([{"type": 2}]));
        assert!(json.len() > limits().max_raw_bytes);
        assert!(json.len() <= replay_limits().max_raw_bytes);
        assert!(run(&json, false, &replay_limits()).is_ok());
        let mut tight = replay_limits();
        tight.max_raw_bytes = json.len() - 1;
        assert_eq!(
            run(&json, false, &tight).unwrap_err().error_key(),
            "body_too_large"
        );
    }

    #[test]
    fn decompressed_cap_rejects_an_inflated_gzip_body() {
        let json = body(
            "s1",
            serde_json::json!([{"type": 2, "text": "x".repeat(400)}]),
        );
        let packed = gzip(&json);
        assert!(packed.len() <= replay_limits().max_raw_bytes);
        assert!(json.len() > replay_limits().max_decompressed_bytes);
        assert_eq!(
            run(&packed, true, &replay_limits())
                .unwrap_err()
                .error_key(),
            "body_too_large"
        );
        assert_eq!(
            run(b"not-gzip", true, &replay_limits())
                .unwrap_err()
                .error_key(),
            "bad_gzip"
        );
    }

    #[test]
    fn origin_token_and_session_match_the_batch_rules() {
        let json = body("s1", serde_json::json!([{"type": 3}]));
        let err = accept(
            &limits(),
            &ProjectIdentity {
                project_id: "dev".into(),
                allowed_origins: vec![ORIGIN.into()],
            },
            &replay_limits(),
            &keys,
            ChunkRequest {
                token: &token("s1"),
                origin: "http://evil.test",
                body: &json,
                gzipped: false,
                received_at: received(),
            },
        )
        .unwrap_err();
        assert_eq!(err.error_key(), "origin_not_allowed");
        let other = body("other", serde_json::json!([{"type": 3}]));
        assert_eq!(
            run(&other, false, &replay_limits())
                .unwrap_err()
                .error_key(),
            "session_mismatch"
        );
        assert_eq!(
            run(b"{}", false, &replay_limits()).unwrap_err(),
            ChunkRejection::Malformed
        );
        assert_eq!(
            session_open(SessionKey::Shredded).unwrap_err(),
            ChunkRejection::Shredded
        );
    }

    #[test]
    fn redaction_and_dedupe_happen_before_the_plaintext_is_sealed() {
        let mut wide = replay_limits();
        wide.max_raw_bytes = 1024;
        wide.max_decompressed_bytes = 1024;
        let css = format!(".a{{color:red}} {}", "user@example.com ".repeat(8));
        let json = body(
            "s1",
            serde_json::json!([{"type": 2, "data": {"_cssText": css}}]),
        );
        let accepted = run(&json, false, &wide).unwrap();
        let events: Value = serde_json::from_slice(&accepted.plaintext).unwrap();
        let text = events.to_string();
        assert!(!text.contains("user@example.com"));
        assert!(!text.contains("_cssText"));
        let reference = events[0]["data"]["_cssRef"].as_str().unwrap();
        assert!(reference.starts_with("assets/dev/"));
        assert_eq!(accepted.dedupe.assets.len(), 1);
        assert_eq!(accepted.dedupe.assets.keys().next().unwrap(), reference);
        let asset = accepted.dedupe.assets.values().next().unwrap();
        assert!(
            !asset
                .bytes
                .windows(b"user@example.com".len())
                .any(|w| w == b"user@example.com")
        );
        let mut restored = events.clone();
        reinline(&mut restored, &|key| {
            accepted
                .dedupe
                .assets
                .get(key)
                .map(|asset| asset.bytes.clone())
        });
        assert!(!restored.to_string().contains("user@example.com"));
        let index = index_message(
            &accepted,
            "replay/dev/s1/00000003-id",
            "replay/dev/s1/key",
            40,
            40,
        );
        let record = &index.records[0];
        assert_eq!(record.asset_refs, vec![reference.to_owned()]);
        assert!(!record.asset_refs[0].contains('#'));
        assert_eq!(record.bytes, 40);
        assert_eq!(record.raw_bytes, json.len() as u64);
        assert_eq!(record.key_ref, "replay/dev/s1/key");
        assert_eq!(
            chunk_name(&accepted),
            format!("00000003-{}", accepted.chunk_id)
        );
    }

    #[test]
    fn replay_timestamps_are_skew_corrected_and_bounded() {
        let received_at = Utc.timestamp_opt(NOW, 0).unwrap();
        let stamp_fn = |ts: DateTime<Utc>| ts.to_rfc3339();

        let run_with = |id: &str,
                        first: DateTime<Utc>,
                        last: DateTime<Utc>,
                        sent: DateTime<Utc>,
                        at: DateTime<Utc>| {
            let raw = serde_json::json!({
                "session_id": "s1",
                "seq": 1,
                "chunk_id": id,
                "first_ts": stamp_fn(first),
                "last_ts": stamp_fn(last),
                "sent_at": stamp_fn(sent),
                "events": [{"type": 2}],
            });
            let body = serde_json::to_vec(&raw).unwrap();
            let minted = turmeric_token::mint(
                &turmeric_token::Claims {
                    kid: "k1".into(),
                    project: "dev".into(),
                    origin: ORIGIN.into(),
                    session_id: "s1".into(),
                    user: None,
                    iat: at.timestamp() - 10,
                    exp: at.timestamp() + 3600,
                },
                KEY,
            );
            accept(
                &limits(),
                &ProjectIdentity {
                    project_id: "dev".into(),
                    allowed_origins: vec![ORIGIN.into()],
                },
                &replay_limits(),
                &keys,
                ChunkRequest {
                    token: &minted,
                    origin: ORIGIN,
                    body: &body,
                    gzipped: false,
                    received_at: at,
                },
            )
        };

        // first_ts 30 days in the past -> ChunkRejection::Malformed
        let past_30d = received_at - chrono::Duration::days(30);
        let err = run_with(
            "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e01",
            past_30d,
            received_at,
            received_at,
            received_at,
        )
        .unwrap_err();
        assert_eq!(err, ChunkRejection::Malformed);

        // last_ts in 2100 -> clamped to received_at
        let year_2100 = Utc.with_ymd_and_hms(2100, 1, 1, 0, 0, 0).unwrap();
        let accepted = run_with(
            "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e02",
            received_at,
            year_2100,
            received_at,
            received_at,
        )
        .unwrap();
        assert_eq!(accepted.last_ts, received_at);
        assert_eq!(accepted.first_ts, received_at);

        // sent_at 10 s ahead -> both timestamps shifted by -10 s
        let sent_ahead = received_at + chrono::Duration::seconds(10);
        let t1 = received_at - chrono::Duration::seconds(50);
        let t2 = received_at - chrono::Duration::seconds(20);
        let accepted_skew = run_with(
            "0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e03",
            t1,
            t2,
            sent_ahead,
            received_at,
        )
        .unwrap();
        assert_eq!(accepted_skew.first_ts, t1 - chrono::Duration::seconds(10));
        assert_eq!(accepted_skew.last_ts, t2 - chrono::Duration::seconds(10));
        // A later send restamps sent_at. The first correction is retained.
        let later = received_at + chrono::Duration::hours(30);
        let retained =
            run_with("0f0d4a7e-6b1a-4e0e-9a55-2a5c8b1d9e03", t1, t2, later, later).unwrap();
        assert_eq!(retained.first_ts, accepted_skew.first_ts);
        assert_eq!(retained.last_ts, accepted_skew.last_ts);
        assert_eq!(retained.received_at, received_at);
    }
}
