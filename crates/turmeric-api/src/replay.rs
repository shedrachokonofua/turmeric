//! Authorised session replay (spec §8.2, `spec/replay.md` "Read path").
//!
//! `GET …/replay` lists `replay_index` for the session, decrypts each chunk
//! with [`turmeric_store::replay::load_chunk`], and re-inlines the assets that
//! chunk references before writing one NDJSON event. Assets are restored in
//! the API process: a tenant never receives a bucket credential or a presigned
//! URL. A missing sequence is named in `X-Replay-Gaps` and the stream
//! continues. A shredded session, a missing key, or an empty index is 404.
//!
//! `GET …/replay/assets/{hash}` serves one content-addressed object only when
//! this session's index references it. `DELETE …/replay` calls
//! [`turmeric_store::replay::shred_session`] (tombstone, then key delete) and
//! is idempotent. The DEK is unwrapped per request and never cached.

use std::collections::BTreeSet;
use std::convert::Infallible;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use clickhouse::Row;
use futures_util::Stream;
use serde::Deserialize;
use serde_json::Value;
use turmeric_objects::keys;
use turmeric_protocol::replay_assets::reinline;
use turmeric_protocol::replay_crypto::CryptoError;
use turmeric_store::replay::{self, ReplayError};

use crate::{AppState, Problem};

const GAPS_HEADER: &str = "x-replay-gaps";
const NDJSON: &str = "application/x-ndjson";

#[derive(Debug, Deserialize, Row)]
struct IndexRow {
    seq: u64,
    object_key: String,
    asset_refs: Vec<String>,
}

#[derive(Debug, Clone)]
struct ChunkRef {
    seq: u64,
    /// Trailing segment passed to [`replay::load_chunk`].
    chunk: String,
    asset_refs: Vec<String>,
}

/// `GET /api/v1/projects/{project}/sessions/{session_id}/replay`.
pub async fn stream(
    State(state): State<AppState>,
    Path((project, session_id)): Path<(String, String)>,
) -> Result<Response, Problem> {
    authorize(&state, &project)?;
    let rows = load_index(&state, &project, &session_id).await?;
    if rows.is_empty() {
        return Err(missing());
    }
    let chunks = chunk_refs(&rows)?;
    let gaps = gap_list(&chunks);
    // A shredded session fails before the first byte, so the body is a problem
    // document rather than a truncated NDJSON stream.
    let first = decrypt(&state, &project, &session_id, &chunks[0]).await?;
    let rest = chunks.into_iter().skip(1).collect::<Vec<_>>();
    let body = futures_util::stream::unfold(
        StreamCursor {
            state: state.clone(),
            project: project.clone(),
            session_id: session_id.clone(),
            pending: Some(first),
            rest: rest.into_iter(),
        },
        StreamCursor::next,
    );
    Ok(ndjson(body, &gaps))
}

/// `GET /api/v1/projects/{project}/sessions/{session_id}/replay/assets/{hash}`.
pub async fn asset(
    State(state): State<AppState>,
    Path((project, session_id, hash)): Path<(String, String, String)>,
) -> Result<Response, Problem> {
    authorize(&state, &project)?;
    let key = keys::asset_key(&project, &hash).map_err(|_| Problem::not_found())?;
    let rows = load_index(&state, &project, &session_id).await?;
    if rows.is_empty() || !referenced(&rows, &key) {
        return Err(Problem::not_found());
    }
    // The index can outlive a shred. Refuse the asset once the session key is
    // gone, the same closed failure as the event stream.
    ensure_readable(&state, &project, &session_id).await?;
    let bytes = state
        .objects
        .as_ref()
        .ok_or_else(replay_unconfigured)?
        .get(&key)
        .await
        .map_err(|error| {
            if error.is_not_found() {
                Problem::not_found()
            } else {
                tracing::error!(error = %error, "api: replay asset read failed");
                Problem::internal()
            }
        })?;
    Ok((
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        )],
        bytes,
    )
        .into_response())
}

/// `DELETE /api/v1/projects/{project}/sessions/{session_id}/replay`.
pub async fn shred(
    State(state): State<AppState>,
    Path((project, session_id)): Path<(String, String)>,
) -> Result<StatusCode, Problem> {
    authorize(&state, &project)?;
    let objects = state.objects.as_ref().ok_or_else(replay_unconfigured)?;
    replay::shred_session(objects, &project, &session_id)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay shred failed");
            map_replay(&error)
        })?;
    Ok(StatusCode::NO_CONTENT)
}

struct StreamCursor {
    state: AppState,
    project: String,
    session_id: String,
    pending: Option<Vec<Value>>,
    rest: std::vec::IntoIter<ChunkRef>,
}

impl StreamCursor {
    async fn next(mut self) -> Option<(Result<Bytes, Infallible>, Self)> {
        loop {
            if let Some(events) = self.pending.take() {
                let mut body = Vec::new();
                for event in events {
                    serde_json::to_writer(&mut body, &event).ok()?;
                    body.push(b'\n');
                }
                if body.is_empty() {
                    continue;
                }
                return Some((Ok(Bytes::from(body)), self));
            }
            let Some(chunk) = self.rest.next() else {
                return None;
            };
            match decrypt(&self.state, &self.project, &self.session_id, &chunk).await {
                Ok(events) => self.pending = Some(events),
                Err(problem) => {
                    tracing::error!(
                        status = problem.status_code().as_u16(),
                        detail = problem.detail(),
                        seq = chunk.seq,
                        "api: replay stream stopped"
                    );
                    return None;
                }
            }
        }
    }
}

fn authorize(state: &AppState, project: &str) -> Result<(), Problem> {
    if project == state.project_id.as_ref() {
        Ok(())
    } else {
        // The bearer token belongs to one configured project. A path for any
        // other project is the same refusal as a foreign token.
        Err(Problem::forbidden())
    }
}

async fn load_index(
    state: &AppState,
    project: &str,
    session_id: &str,
) -> Result<Vec<IndexRow>, Problem> {
    state
        .clickhouse
        .query(
            "SELECT seq, object_key, asset_refs FROM turmeric.replay_index \
             WHERE project_id = ? AND session_id = ? ORDER BY seq",
        )
        .bind(project)
        .bind(session_id)
        .fetch_all::<IndexRow>()
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay index query failed");
            Problem::internal()
        })
}

fn chunk_refs(rows: &[IndexRow]) -> Result<Vec<ChunkRef>, Problem> {
    rows.iter()
        .map(|row| {
            let chunk = row
                .object_key
                .rsplit_once('/')
                .map(|(_, name)| name)
                .filter(|name| !name.is_empty() && *name != replay::KEY_SEGMENT)
                .ok_or_else(|| {
                    tracing::error!(object_key = %row.object_key, "api: replay index key is not a chunk");
                    Problem::internal()
                })?;
            Ok(ChunkRef {
                seq: row.seq,
                chunk: chunk.to_owned(),
                asset_refs: row.asset_refs.clone(),
            })
        })
        .collect()
}

/// Inclusive runs of missing `seq`, starting from 0 through the last stored
/// sequence. Duplicate rows for one sequence are not a gap.
fn gap_list(chunks: &[ChunkRef]) -> Vec<(u64, u64)> {
    let mut present = BTreeSet::new();
    let mut last = 0u64;
    for chunk in chunks {
        present.insert(chunk.seq);
        last = last.max(chunk.seq);
    }
    let mut gaps = Vec::new();
    let mut seq = 0u64;
    while seq <= last {
        if present.contains(&seq) {
            seq += 1;
            continue;
        }
        let start = seq;
        while seq <= last && !present.contains(&seq) {
            seq += 1;
        }
        gaps.push((start, seq - 1));
    }
    gaps
}

fn gap_header(gaps: &[(u64, u64)]) -> String {
    gaps.iter()
        .map(|(start, end)| {
            if start == end {
                start.to_string()
            } else {
                format!("{start}-{end}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

async fn decrypt(
    state: &AppState,
    project: &str,
    session_id: &str,
    chunk: &ChunkRef,
) -> Result<Vec<Value>, Problem> {
    let objects = state.objects.as_ref().ok_or_else(replay_unconfigured)?;
    let lookup = state.kek_lookup.clone().ok_or_else(replay_unconfigured)?;
    let plaintext = replay::load_chunk(objects, project, session_id, &chunk.chunk, &lookup)
        .await
        .map_err(|error| {
            tracing::warn!(error = %error, seq = chunk.seq, "api: replay chunk load failed");
            map_replay(&error)
        })?;
    let Some(plaintext) = plaintext else {
        return Err(missing());
    };
    let mut events: Value = serde_json::from_slice(&plaintext).map_err(|error| {
        tracing::error!(error = %error, seq = chunk.seq, "api: replay chunk is not JSON");
        Problem::internal()
    })?;
    let loaded = preload(objects, &events, &chunk.asset_refs).await;
    restore(&mut events, &loaded);
    match events {
        Value::Array(items) => Ok(items),
        other => Ok(vec![other]),
    }
}

/// Confirms the session key still unwraps. A shredded or missing key is 404;
/// a storage failure stays an error. The unwrapped DEK is dropped here.
async fn ensure_readable(state: &AppState, project: &str, session_id: &str) -> Result<(), Problem> {
    let objects = state.objects.as_ref().ok_or_else(replay_unconfigured)?;
    let lookup = state.kek_lookup.clone().ok_or_else(replay_unconfigured)?;
    let key_ref = keys::replay_key(project, session_id, replay::KEY_SEGMENT).map_err(|_| {
        Problem::bad_request("session_id is not a valid replay session id")
    })?;
    let tombstone =
        keys::replay_key(project, session_id, replay::SHREDDED_SEGMENT).map_err(|_| {
            Problem::bad_request("session_id is not a valid replay session id")
        })?;
    match objects.head(&tombstone).await {
        Ok(_) => return Err(missing()),
        Err(error) if error.is_not_found() => {}
        Err(error) => {
            tracing::error!(error = %error, "api: replay tombstone check failed");
            return Err(Problem::internal());
        }
    }
    match objects.get(&key_ref).await {
        Ok(wrap) => {
            turmeric_protocol::replay_crypto::unwrap_dek(wrap.as_ref(), &**lookup).map_err(
                |error| {
                    tracing::warn!(error = %error, "api: replay key unwrap failed");
                    map_crypto(&error)
                },
            )?;
            Ok(())
        }
        Err(error) if error.is_not_found() => Err(missing()),
        Err(error) => {
            tracing::error!(error = %error, "api: replay key read failed");
            Err(Problem::internal())
        }
    }
}

fn referenced(rows: &[IndexRow], key: &str) -> bool {
    rows.iter()
        .any(|row| row.asset_refs.iter().any(|referent| referent == key))
}

fn missing() -> Problem {
    Problem::not_found_detail("replay not found")
}

fn replay_unconfigured() -> Problem {
    tracing::error!("api: replay storage is not configured");
    Problem::internal()
}

fn map_replay(error: &ReplayError) -> Problem {
    match error {
        ReplayError::Crypto(crypto) => map_crypto(crypto),
        ReplayError::Key(_) => Problem::bad_request("session_id is not a valid replay session id"),
        ReplayError::Object(_) => Problem::internal(),
    }
}

fn map_crypto(error: &CryptoError) -> Problem {
    match error {
        // Shredded marker, deleted key, or a ciphertext that no longer
        // authenticates: the session is not readable.
        CryptoError::Authentication | CryptoError::UnknownKid(_) => missing(),
        CryptoError::Malformed => Problem::internal(),
    }
}

fn ndjson<S>(stream: S, gaps: &[(u64, u64)]) -> Response
where
    S: Stream<Item = Result<Bytes, Infallible>> + Send + 'static,
{
    let mut response = Body::from_stream(stream).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(NDJSON));
    if !gaps.is_empty()
        && let Ok(value) = HeaderValue::from_str(&gap_header(gaps))
    {
        headers.insert(GAPS_HEADER, value);
    }
    response
}
/// Asset keys this chunk's index allows [`reinline`] to restore. Nested CSS
/// references are included with the stylesheet key; [`reinline`] restores
/// inner assets before the enclosing stylesheet in one pass.
fn allowed_keys(events: &Value, allowed: &BTreeSet<String>) -> Vec<String> {
    let mut found = Vec::new();
    walk_keys(events, allowed, &mut found);
    for key in allowed {
        if !found.iter().any(|have| have == key) {
            found.push(key.clone());
        }
    }
    found
}

fn walk_keys(value: &Value, allowed: &BTreeSet<String>, out: &mut Vec<String>) {
    match value {
        Value::Array(items) => {
            for item in items {
                walk_keys(item, allowed, out);
            }
        }
        Value::Object(map) => {
            if let Some(key) = map.get("_cssRef").and_then(Value::as_str) {
                push_key(out, allowed, key);
            }
            for child in map.values() {
                walk_keys(child, allowed, out);
            }
        }
        Value::String(text) => {
            let mut rest = text.as_str();
            while let Some(at) = rest.find("asset:assets/") {
                rest = &rest[at + "asset:".len()..];
                let Some(end) = rest.find('#') else {
                    break;
                };
                push_key(out, allowed, &rest[..end]);
                rest = &rest[end..];
            }
        }
        _ => {}
    }
}

fn push_key(out: &mut Vec<String>, allowed: &BTreeSet<String>, key: &str) {
    if allowed.contains(key) && !out.iter().any(|have| have == key) {
        out.push(key.to_owned());
    }
}

/// Fetches the assets one chunk is allowed to restore, before the synchronous
/// [`reinline`] pass. A missing object is left as a reference.
async fn preload(
    objects: &turmeric_objects::Storage,
    events: &Value,
    allowed: &[String],
) -> Vec<(String, Vec<u8>)> {
    let allowed: BTreeSet<String> = allowed.iter().cloned().collect();
    let mut loaded = Vec::new();
    for key in allowed_keys(events, &allowed) {
        match objects.get(&key).await {
            Ok(bytes) => loaded.push((key, bytes.to_vec())),
            Err(error) => {
                tracing::warn!(error = %error, key, "api: replay asset missing during reinline");
            }
        }
    }
    loaded
}

/// Restores `events` from bytes already fetched for this chunk.
///
/// [`reinline`] swaps `_cssRef` for `_cssText` before walking into that text,
/// so a font or image extracted from the stylesheet is still an `asset:`
/// reference after one pass. A second pass restores those now that the
/// stylesheet is plaintext. Assets the index does not name stay references.
fn restore(events: &mut Value, loaded: &[(String, Vec<u8>)]) {
    let lookup = |key: &str| {
        loaded
            .iter()
            .find(|(have, _)| have == key)
            .map(|(_, bytes)| bytes.clone())
    };
    reinline(events, &lookup);
    reinline(events, &lookup);
}

/// The lookup the API holds. `None` when this deployment stores no replay.
pub type KekLookup = replay::KekLookup;

/// Builds the lookup from the configured KEK map. Kids that are not 32 bytes
/// are ignored; config validation already rejected those at startup.
pub fn kek_lookup(keks: std::sync::Arc<std::collections::BTreeMap<String, Vec<u8>>>) -> KekLookup {
    std::sync::Arc::new(move |kid: &str| {
        keks.get(kid)
            .and_then(|key| key.as_slice().try_into().ok())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(seq: u64) -> ChunkRef {
        ChunkRef {
            seq,
            chunk: format!("{seq:08}-chunk"),
            asset_refs: Vec::new(),
        }
    }

    #[test]
    fn gaps_cover_a_hole_and_a_missing_zero() {
        assert_eq!(gap_list(&[chunk(0), chunk(1), chunk(2)]), Vec::new());
        assert_eq!(gap_list(&[chunk(0), chunk(2)]), vec![(1, 1)]);
        assert_eq!(gap_list(&[chunk(2), chunk(5)]), vec![(0, 1), (3, 4)]);
        assert_eq!(gap_header(&[(0, 1), (3, 3)]), "0-1,3");
    }

    #[test]
    fn a_foreign_project_is_forbidden() {
        let state = AppState {
            project_id: "dev".into(),
            api_token: "token".into(),
            clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
            edge: crate::EdgeSettings::default().into(),
            metrics: turmeric_telemetry::Metrics::in_memory(),
            objects: None,
            kek_lookup: None,
        };
        assert!(authorize(&state, "dev").is_ok());
        assert!(matches!(
            authorize(&state, "other").unwrap_err().status_code(),
            StatusCode::FORBIDDEN
        ));
    }

    #[test]
    fn an_unreferenced_key_is_not_restored() {
        let mut events = serde_json::json!([{
            "data": {"_cssRef": "assets/dev/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
        }]);
        restore(
            &mut events,
            &[(
                "assets/other/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                    .into(),
                b"body { color: red }".to_vec(),
            )],
        );
        assert!(events[0]["data"].get("_cssText").is_none());
        assert!(events[0]["data"].get("_cssRef").is_some());
    }

    #[test]
    fn index_refs_absent_from_the_plaintext_are_still_preloaded() {
        let hash = "a".repeat(64);
        let nested = "b".repeat(64);
        let key = format!("assets/dev/{hash}");
        let inner = format!("assets/dev/{nested}");
        let events = serde_json::json!([{
            "data": { "_cssRef": key }
        }]);
        let allowed = BTreeSet::from([key.clone(), inner.clone()]);
        assert_eq!(allowed_keys(&events, &allowed), vec![key, inner]);
    }

}
