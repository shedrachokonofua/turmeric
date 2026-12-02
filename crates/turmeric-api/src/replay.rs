//! Authorised session replay (spec §8.2, `spec/replay.md` "Read path").
//!
//! `GET …/replay` pages the capability's replay source for the session,
//! decrypts each chunk with [`turmeric_objects::replay::load_chunk`], and
//! re-inlines the assets that chunk references before writing one NDJSON
//! event. An unassigned subject reads `turmeric.replay_index`; the route
//! projects only the trailing chunk segment, never the session-bearing object
//! key. A restricted subject reads its surface definer view, which joins the
//! live per-session admission state: a session with at least one admitted
//! event and no excluded event is eligible. A session with no admitted rows
//! and a mixed session are the same closed 404 as an empty index. Assets are
//! restored in the API process: a tenant never receives a bucket credential
//! or a presigned URL. Missing runs are listed in `X-Replay-Gaps`, capped at
//! 64 runs; `X-Replay-Gaps-Truncated: true` says more exist. A shredded
//! session, a missing key, or an empty index is 404; a later chunk failure
//! becomes a body error so the client cannot mistake a short stream for a
//! complete replay.
//!
//! Authorization is the effective access current at each boundary: the
//! request start, every later chunk delivery and every page load. The route
//! re-authenticates the request's own bearer token, re-resolves the project
//! and effective access, compares the capability's descriptor, and rechecks
//! the row through the secured view before decrypting it. A restriction that
//! changes while the stream is open stops it before the next unauthorized
//! chunk; nothing caches an authorization or an unwrapped DEK past that
//! boundary. When the policy hides the session id, the replay projection
//! cannot honour the row view and the route fails closed with 403.
//!
//! `GET …/replay/assets/{hash}` serves one content-addressed object only when
//! this session's secured index references it, and revalidates the token,
//! project binding and authority after the object read. `DELETE …/replay`
//! calls [`turmeric_objects::replay::shred_session`] (tombstone, then key
//! delete), commits its audit row, and then publishes a bounded
//! [`turmeric_protocol::replay_shred::ReplayShredded`] so every ingest replica
//! drops that session's retained quota metadata. The route is idempotent. The
//! DEK is unwrapped per request and never cached. The notice names the session
//! only; plaintext stays out of it.

use std::collections::BTreeSet;
use std::io;

use axum::Extension;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use clickhouse::Row;
use futures_util::Stream;
use serde::Deserialize;
use serde_json::Value;
use turmeric_chaccess::ReadCapability;
use turmeric_control::{AuditDetails, Principal, Project, Role, Scope};
use turmeric_objects::keys;
use turmeric_objects::replay::{self, ReplayError};
use turmeric_protocol::replay_assets::reinline;
use turmeric_protocol::replay_crypto::CryptoError;
use turmeric_query::{ColumnSelector, EffectiveAccess};

use crate::{AppState, Problem};

const GAPS_HEADER: &str = "x-replay-gaps";
const GAPS_TRUNCATED_HEADER: &str = "x-replay-gaps-truncated";
/// Header runs are capped so a session with a hole after every chunk cannot
/// grow response preparation with the session. The next run signals the cut.
const GAP_RUN_LIMIT: usize = 64;
const PAGE_SIZE: usize = 64;
const NDJSON: &str = "application/x-ndjson";

#[derive(Debug, Deserialize, Row)]
struct IndexRow {
    seq: u64,
    /// The trailing object-key segment, projected by the secured view without
    /// the session-bearing prefix.
    chunk: String,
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
    headers: HeaderMap,
    principal: Option<Extension<Principal>>,
    Path((project, session_id)): Path<(String, String)>,
) -> Result<Response, Problem> {
    let credential = extract_credential(&headers).ok_or_else(Problem::unauthorized)?;
    let Some(project) = crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Viewer,
        Scope::ReplayRead,
    )
    .await?
    else {
        return Err(Problem::unauthorized());
    };
    let principal = principal
        .as_ref()
        .ok_or_else(Problem::unauthorized)?
        .0
        .clone();
    let reader = state.read_capability(&project, &principal).await?;
    refuse_hidden_session(&reader)?;
    let project_id = project.id;
    let project = project.ch_project_id;
    let rows = load_index(&reader, &project, &session_id, None).await?;
    let mut rows = rows.into_iter();
    let first_row = rows.next().ok_or_else(missing)?;
    let gaps = load_gaps(&reader, &project, &session_id).await?;
    let first = decrypt(&state, &project, &session_id, &chunk_ref(&first_row)).await?;
    let body = futures_util::stream::unfold(
        StreamCursor {
            state,
            project_id,
            credential,
            project,
            reader,
            session_id,
            pending: Some(first),
            after: Some((first_row.seq, first_row.chunk)),
            rows,
            failed: false,
            checked: false,
        },
        StreamCursor::next,
    );
    Ok(ndjson(body, gaps))
}

/// `GET /api/v1/projects/{project}/sessions/{session_id}/replay/assets/{hash}`.
pub async fn asset(
    State(state): State<AppState>,
    headers: HeaderMap,
    principal: Option<Extension<Principal>>,
    Path((project, session_id, hash)): Path<(String, String, String)>,
) -> Result<Response, Problem> {
    let credential = extract_credential(&headers).ok_or_else(Problem::unauthorized)?;
    let Some(project) = crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Viewer,
        Scope::ReplayRead,
    )
    .await?
    else {
        return Err(Problem::unauthorized());
    };
    let principal = principal
        .as_ref()
        .ok_or_else(Problem::unauthorized)?
        .0
        .clone();
    let reader = state.read_capability(&project, &principal).await?;
    refuse_hidden_session(&reader)?;
    let project_id = project.id;
    let project = project.ch_project_id;
    let key = keys::asset_key(&project, &hash).map_err(|_| Problem::not_found())?;
    #[derive(Deserialize, Row)]
    struct Match {
        found: u8,
    }
    let matched = reader
        .client()
        .query(&format!(
            "SELECT 1 AS found FROM {} WHERE project_id = ? \
         AND session_id = ? AND has(asset_refs, ?) LIMIT 1",
            reader.sources().replay
        ))
        .bind(&project)
        .bind(&session_id)
        .bind(&key)
        .fetch_optional::<Match>()
        .await
        .map_err(|_| Problem::internal())?;
    if !matched.is_some_and(|row| row.found == 1) {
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
    // The authority can change while the object bytes are read: this delivery
    // boundary re-checks it and discards them when it did.
    current_reader(&state, project_id, &project, &credential, &reader).await?;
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
    principal: Option<Extension<Principal>>,
    Path((project, session_id)): Path<(String, String)>,
) -> Result<StatusCode, Problem> {
    let resolved = crate::access::project(
        &state,
        principal.as_ref(),
        &project,
        Role::Member,
        Scope::ReplayShred,
    )
    .await?;
    let audit = crate::access::begin_audit(
        &state,
        resolved.as_ref(),
        principal.as_ref(),
        AuditDetails::ReplayShredded,
    )
    .await?;
    let objects = state.objects.as_ref().ok_or_else(replay_unconfigured)?;
    replay::shred_session(objects, &project, &session_id)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay shred failed");
            map_replay(&error)
        })?;
    // Commit the audit row before any NATS wait: the notice is best-effort,
    // and holding the audit transaction's row lock and pooled connection
    // across a disconnected NATS would block every other request on the
    // project and, eight requests in, the whole API.
    crate::access::commit_audit(audit).await?;
    // Tombstone and key delete already succeeded. A replica that misses the
    // notice keeps its entries until they expire, the same as an eviction.
    // Failing the route here would make a retry rewrite the tombstone while
    // the session is already unreadable, so a publish failure or timeout is
    // logged and the delete still returns success.
    if let Some(nats) = &state.nats {
        if let Err(error) = crate::replay_shred::publish(nats, &project, &session_id).await {
            tracing::error!(error = %error, "api: replay shred notice failed");
        }
    } else {
        tracing::error!("api: replay shred has no NATS client");
    }
    Ok(StatusCode::NO_CONTENT)
}

struct StreamCursor {
    state: AppState,
    project_id: uuid::Uuid,
    credential: ReplayCredential,
    reader: ReadCapability,
    project: String,
    session_id: String,
    pending: Option<Vec<Value>>,
    after: Option<(u64, String)>,
    rows: std::vec::IntoIter<IndexRow>,
    failed: bool,
    /// Set after a boundary has just re-resolved the authority (the request
    /// start and each page load). The first row after it reuses that
    /// resolution; every later row re-resolves again.
    checked: bool,
}

impl StreamCursor {
    async fn next(mut self) -> Option<(Result<Bytes, io::Error>, Self)> {
        if self.failed {
            return None;
        }
        let result = self.read_next().await;
        match result {
            Ok(Some(bytes)) => Some((Ok(bytes), self)),
            Ok(None) => None,
            Err(problem) => {
                self.failed = true;
                Some((Err(io::Error::other(problem.detail().to_owned())), self))
            }
        }
    }

    async fn read_next(&mut self) -> Result<Option<Bytes>, Problem> {
        let events = if let Some(pending) = self.pending.take() {
            pending
        } else {
            if self.rows.len() == 0 {
                self.reauthorize().await?;
                self.rows = load_index(
                    &self.reader,
                    &self.project,
                    &self.session_id,
                    self.after.as_ref(),
                )
                .await?
                .into_iter();
            }
            let Some(row) = self.rows.next() else {
                return Ok(None);
            };
            if !self.checked {
                self.reauthorize().await?;
            }
            self.checked = false;
            self.validate_row(&row).await?;
            let events = decrypt(
                &self.state,
                &self.project,
                &self.session_id,
                &chunk_ref(&row),
            )
            .await?;
            self.after = Some((row.seq, row.chunk));
            events
        };
        let mut body = Vec::new();
        for event in events {
            serde_json::to_writer(&mut body, &event).map_err(|_| Problem::internal())?;
            body.push(b'\n');
        }
        Ok(Some(Bytes::from(body)))
    }

    /// Rechecks that the row is still inside the secured view. A policy
    /// change that makes the session mixed after the index page was fetched
    /// removes this row before it can be decrypted.
    async fn validate_row(&self, row: &IndexRow) -> Result<(), Problem> {
        if !self.reader.is_restricted() {
            return Ok(());
        }
        #[derive(Deserialize, Row)]
        struct Found {
            found: u8,
        }
        let found = self
            .reader
            .client()
            .query(&format!(
                "SELECT 1 AS found FROM {} WHERE project_id = ? \
                 AND session_id = ? AND seq = ? AND chunk = ? LIMIT 1",
                self.reader.sources().replay
            ))
            .bind(&self.project)
            .bind(&self.session_id)
            .bind(row.seq)
            .bind(&row.chunk)
            .fetch_optional::<Found>()
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "api: replay row revalidation failed");
                Problem::internal()
            })?;
        if found.is_some_and(|row| row.found == 1) {
            Ok(())
        } else {
            Err(missing())
        }
    }

    /// Re-authenticates the request's own bearer token and replaces the reader
    /// when the current authority still admits this stream. A deleted actor,
    /// a revoked credential, a changed restriction or a newly hidden session
    /// id stops the stream after the chunks already delivered and before the
    /// next one is decrypted.
    async fn reauthorize(&mut self) -> Result<(), Problem> {
        self.reader = current_reader(
            &self.state,
            self.project_id,
            &self.project,
            &self.credential,
            &self.reader,
        )
        .await?;
        self.checked = true;
        Ok(())
    }
}

enum ReplayCredential {
    Bearer(String),
    OidcCookie(String),
}

fn extract_credential(headers: &HeaderMap) -> Option<ReplayCredential> {
    if let Some(token) = bearer(headers) {
        return Some(ReplayCredential::Bearer(token.to_owned()));
    }
    crate::workspace_http::extract_session_cookie(headers).map(ReplayCredential::OidcCookie)
}

/// Re-authenticates the request credential (bearer token or OIDC session cookie)
/// and preserves a closed 404 for a deleted/revoked actor.
async fn authenticate(
    state: &AppState,
    credential: &ReplayCredential,
) -> Result<Principal, Problem> {
    let result = match credential {
        ReplayCredential::Bearer(token) => state.control.authenticate(token).await,
        ReplayCredential::OidcCookie(cookie) => {
            state.control.authenticate_oidc_cookie(cookie).await
        }
    };
    result.map_err(|error| {
        if matches!(error, turmeric_control::Error::Unauthorized) {
            missing()
        } else {
            tracing::error!(error = %error, "api: replay reauthentication failed");
            Problem::internal()
        }
    })
}

async fn resolve_project(
    state: &AppState,
    project: &str,
    principal: &Principal,
    project_id: uuid::Uuid,
) -> Result<Project, Problem> {
    match state
        .control
        .resolve_ch_project(project, principal, Role::Viewer, Scope::ReplayRead)
        .await
    {
        Ok(resolved) if resolved.id == project_id => Ok(resolved),
        Ok(_) => Err(missing()),
        Err(turmeric_control::Error::Unauthorized | turmeric_control::Error::NotFound(_)) => {
            Err(missing())
        }
        Err(error) => {
            tracing::error!(error = %error, "api: replay project resolution failed");
            Err(Problem::internal())
        }
    }
}

async fn resolve_access(
    state: &AppState,
    principal: &Principal,
    project_id: uuid::Uuid,
) -> Result<EffectiveAccess, Problem> {
    state
        .control
        .resolve_effective_access(principal, project_id)
        .await
        .map_err(|error| match error {
            turmeric_control::Error::Unauthorized | turmeric_control::Error::NotFound(_) => {
                missing()
            }
            turmeric_control::Error::AccessUnavailable(_) => {
                Problem::restricted_reader_unavailable()
            }
            error => {
                tracing::error!(error = %error, "api: replay access resolution failed");
                Problem::internal()
            }
        })
}

/// The effective access current at a replay boundary, or `None` for a
/// platform token.
///
/// A platform token carries no access-policy binding (decision 22), so the
/// shared [`AppState::read_capability`] gives it the explicit no-policy
/// project reader and there is no effective-access row to resolve. The
/// authority that can change is the project-reader credential, re-read through
/// [`AppState::read_capability`] at the same boundary. Item 611 owns the spec
/// §15 denial in that shared method; this route adds no platform rule of its
/// own.
async fn current_access(
    state: &AppState,
    principal: &Principal,
    project_id: uuid::Uuid,
) -> Result<Option<EffectiveAccess>, Problem> {
    if principal.actor.access_subject().is_none() {
        return Ok(None);
    }
    resolve_access(state, principal, project_id).await.map(Some)
}

/// The reader that is current at a replay boundary.
///
/// Both delivery fences call this: each stream page before it is decrypted,
/// and the asset route after the object bytes were read. It re-authenticates
/// the request's own bearer token, re-resolves the project and the effective
/// access, rechecks the mounted credential and the restriction the reader was
/// issued under, and returns a freshly acquired capability that still admits
/// this session. Any difference is the same closed `404`, so a boundary can
/// never widen what the request started with and no authorization result
/// outlives the boundary that read it.
async fn current_reader(
    state: &AppState,
    project_id: uuid::Uuid,
    project: &str,
    credential: &ReplayCredential,
    reader: &ReadCapability,
) -> Result<ReadCapability, Problem> {
    let principal = authenticate(state, credential).await?;
    let resolved = resolve_project(state, project, &principal, project_id).await?;
    let access = current_access(state, &principal, project_id).await?;
    match &access {
        Some(access) => reader.check(access).map_err(|error| {
            tracing::warn!(error = %error, "api: replay capability is stale");
            missing()
        })?,
        None => reader.check_current().map_err(|error| {
            tracing::warn!(error = %error, "api: replay project credential was revoked");
            missing()
        })?,
    }
    let fresh = state.read_capability(&resolved, &principal).await?;
    if fresh.is_restricted() != reader.is_restricted() {
        return Err(missing());
    }
    refuse_hidden_session(&fresh)?;
    if let Some(access) = &access {
        fresh.check(access).map_err(|error| {
            tracing::warn!(error = %error, "api: replay capability was replaced");
            missing()
        })?;
    }
    Ok(fresh)
}

/// A replay response structurally needs the session id for routing and for
/// the index/asset queries. When the policy hides that column, the secured
/// view projects a typed NULL; the route cannot honour the row view and fails
/// closed rather than returning mixed or guessed session metadata.
fn refuse_hidden_session(reader: &ReadCapability) -> Result<(), Problem> {
    if reader.hides(ColumnSelector::EventsSessionId) {
        Err(Problem::restricted_operation())
    } else {
        Ok(())
    }
}

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
}

async fn load_index(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
    after: Option<&(u64, String)>,
) -> Result<Vec<IndexRow>, Problem> {
    let projection = if reader.is_restricted() {
        "seq, chunk, asset_refs"
    } else {
        "seq, arrayElement(splitByChar('/', object_key), -1) AS chunk, asset_refs"
    };
    let mut sql = format!(
        "SELECT {projection} FROM {} \
        WHERE project_id = ? AND session_id = ?",
        reader.sources().replay
    );
    if after.is_some() {
        sql.push_str(" AND (seq > ? OR (seq = ? AND chunk > ?))");
    }
    sql.push_str(" ORDER BY seq, chunk LIMIT ?");
    let mut query = reader.client().query(&sql).bind(project).bind(session_id);
    if let Some((seq, chunk)) = after {
        query = query.bind(seq).bind(seq).bind(chunk);
    }
    query
        .bind(PAGE_SIZE as u64)
        .fetch_all::<IndexRow>()
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay index query failed");
            Problem::internal()
        })
}

fn chunk_ref(row: &IndexRow) -> ChunkRef {
    ChunkRef {
        seq: row.seq,
        chunk: row.chunk.clone(),
        asset_refs: row.asset_refs.clone(),
    }
}

#[derive(Debug, Deserialize, Row)]
struct GapRow {
    first: u64,
    last: u64,
}

struct Gaps {
    runs: Vec<(u64, u64)>,
    truncated: bool,
}

/// Missing runs, computed from adjacent sorted sequences so a sparse or
/// adversarial `seq` costs one row, not one iteration per absent number.
/// At most [`GAP_RUN_LIMIT`] runs are materialised; the query asks for one
/// extra row to distinguish an exact list from a truncated one.
async fn load_gaps(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
) -> Result<Gaps, Problem> {
    let rows = reader
        .client()
        .query(&format!(
            "SELECT toUInt64(if(rn = 1, 0, prev + 1)) AS first, \
             toUInt64(seq - 1) AS last FROM ( \
             SELECT seq, lagInFrame(seq, 1, 0) OVER (ORDER BY seq) AS prev, \
             row_number() OVER (ORDER BY seq) AS rn \
             FROM {} WHERE project_id = ? AND session_id = ? \
             ) WHERE (rn = 1 AND seq > 0) OR (rn > 1 AND seq - prev > 1) \
             ORDER BY first LIMIT ?",
            reader.sources().replay
        ))
        .bind(project)
        .bind(session_id)
        .bind((GAP_RUN_LIMIT + 1) as u64)
        .fetch_all::<GapRow>()
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay gap query failed");
            Problem::internal()
        })?;
    let truncated = rows.len() > GAP_RUN_LIMIT;
    Ok(Gaps {
        runs: rows
            .into_iter()
            .take(GAP_RUN_LIMIT)
            .map(|row| (row.first, row.last))
            .collect(),
        truncated,
    })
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
    let loaded = preload(objects, &events, &chunk.asset_refs).await?;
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
    let key_ref = keys::replay_key(project, session_id, replay::KEY_SEGMENT)
        .map_err(|_| Problem::bad_request("session_id is not a valid replay session id"))?;
    let tombstone = keys::replay_key(project, session_id, replay::SHREDDED_SEGMENT)
        .map_err(|_| Problem::bad_request("session_id is not a valid replay session id"))?;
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
            turmeric_protocol::replay_crypto::unwrap_dek(wrap.as_ref(), &*lookup).map_err(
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

fn ndjson<S>(stream: S, gaps: Gaps) -> Response
where
    S: Stream<Item = Result<Bytes, io::Error>> + Send + 'static,
{
    let mut response = Body::from_stream(stream).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(NDJSON));
    if !gaps.runs.is_empty()
        && let Ok(value) = HeaderValue::from_str(&gap_header(&gaps.runs))
    {
        headers.insert(GAPS_HEADER, value);
    }
    if gaps.truncated {
        headers.insert(GAPS_TRUNCATED_HEADER, HeaderValue::from_static("true"));
    }
    response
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
/// [`reinline`] pass. Every indexed asset is required for a complete replay.
async fn preload(
    objects: &turmeric_objects::Storage,
    events: &Value,
    allowed: &[String],
) -> Result<Vec<(String, Vec<u8>)>, Problem> {
    let allowed: BTreeSet<String> = allowed.iter().cloned().collect();
    let mut loaded = Vec::new();
    for key in allowed_keys(events, &allowed) {
        let bytes = objects.get(&key).await.map_err(|error| {
            tracing::error!(error = %error, key, "api: required replay asset read failed");
            Problem::internal()
        })?;
        loaded.push((key, bytes.to_vec()));
    }
    Ok(loaded)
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

#[cfg(test)]
mod tests {
    use super::*;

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
