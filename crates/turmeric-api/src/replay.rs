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

/// Re-authenticates the request credential (bearer token, JWT, or OIDC session
/// cookie) and preserves a closed 404 for a deleted/revoked actor.
async fn authenticate(
    state: &AppState,
    credential: &ReplayCredential,
) -> Result<Principal, Problem> {
    match credential {
        ReplayCredential::Bearer(token) => {
            state.authenticate_bearer(token).await.map_err(|problem| {
                if matches!(
                    problem.status_code(),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ) {
                    missing()
                } else {
                    problem
                }
            })
        }
        ReplayCredential::OidcCookie(cookie) => state
            .control
            .authenticate_oidc_cookie(cookie)
            .await
            .map_err(|error| {
                if matches!(error, turmeric_control::Error::Unauthorized) {
                    missing()
                } else {
                    tracing::error!(error = %error, "api: replay reauthentication failed");
                    Problem::internal()
                }
            }),
    }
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
    project: &Project,
) -> Result<Option<EffectiveAccess>, Problem> {
    let scoped = principal.for_org(project.org_id).ok_or_else(missing)?;
    if scoped.actor.access_subject().is_none() {
        return Ok(None);
    }
    resolve_access(state, &scoped, project.id).await.map(Some)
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
    let access = current_access(state, &principal, &resolved).await?;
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

mod dom;
async fn load_index(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
    after: Option<&(u64, String)>,
) -> Result<Vec<IndexRow>, Problem> {
    load_window(reader, project, session_id, after, None).await
}
async fn load_window(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
    after: Option<&(u64, String)>,
    window: Option<&ReplayInspectParams>,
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
    let reverse = window.is_some_and(|p| p.at_ms.is_some());
    if let Some(p) = window {
        if let Some(start) = p.since_ms.filter(|_| !reverse) {
            sql.push_str(&format!(
                " AND last_ts >= fromUnixTimestamp64Milli({start})"
            ));
        }
        if let Some(end) = p.at_ms.or(p.until_ms) {
            sql.push_str(&format!(" AND first_ts <= fromUnixTimestamp64Milli({end})"));
        }
    }
    sql.push_str(if reverse {
        " ORDER BY seq DESC, chunk DESC LIMIT ?"
    } else {
        " ORDER BY seq, chunk LIMIT ?"
    });
    let mut query = reader.client().query(&sql).bind(project).bind(session_id);
    if let Some((seq, chunk)) = after {
        query = query.bind(seq).bind(seq).bind(chunk);
    }
    query
        .bind(window.map_or(PAGE_SIZE, |p| p.max_chunks.unwrap_or(8).clamp(1, 24)) as u64)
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

/// Options for MCP [`inspect_session_replay`].
#[derive(Debug, Default)]
pub(crate) struct ReplayInspectParams {
    pub mode: Option<String>,
    pub at_ms: Option<i64>,
    pub diff_only: bool,
    pub node_id: Option<i64>,
    pub selector: Option<String>,
    pub search_text: Option<String>,
    pub ancestor_levels: usize,
    pub max_depth: usize,
    pub chunk_seq: Option<u64>,
    pub since_ms: Option<i64>,
    pub until_ms: Option<i64>,
    pub max_chunks: Option<usize>,
    pub max_items: Option<usize>,
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Clone, Default)]
struct DomNodeInfo {
    tag: String,
    id: String,
    classes: String,
    role: String,
    href: String,
    input_type: String,
    placeholder: String,
    text: String,
}

impl DomNodeInfo {
    fn selector(&self) -> String {
        let mut out = if self.tag.is_empty() {
            "node".to_owned()
        } else {
            self.tag.clone()
        };
        if !self.id.is_empty() {
            out.push('#');
            out.push_str(&self.id);
        }
        if !self.classes.is_empty() {
            for cls in self.classes.split_whitespace().take(3) {
                out.push('.');
                out.push_str(cls);
            }
        }
        out
    }
}

fn collect_dom_nodes(
    node: &Value,
    nodes: &mut std::collections::HashMap<i64, DomNodeInfo>,
    outline: Option<&mut Vec<serde_json::Value>>,
    outline_budget: &mut usize,
) -> String {
    let mut outline = outline;
    let node_type = node.get("type").and_then(Value::as_i64).unwrap_or(0);
    let node_id = node.get("id").and_then(Value::as_i64);
    if node_type == 3 {
        let raw = node
            .get("textContent")
            .and_then(Value::as_str)
            .unwrap_or("");
        let trimmed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        return trimmed.chars().take(120).collect();
    }

    let tag = node
        .get("tagName")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    if matches!(
        tag.as_str(),
        "script" | "style" | "noscript" | "svg" | "path"
    ) {
        return String::new();
    }

    let attrs = node.get("attributes").and_then(Value::as_object);
    let attr = |k: &str| -> String {
        attrs
            .and_then(|m| m.get(k))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .chars()
            .take(80)
            .collect()
    };
    let mut info = DomNodeInfo {
        tag: tag.clone(),
        id: attr("id"),
        classes: attr("class"),
        role: attr("role"),
        href: attr("href"),
        input_type: attr("type"),
        placeholder: attr("placeholder"),
        text: String::new(),
    };

    let mut child_texts = Vec::new();
    if let Some(children) = node.get("childNodes").and_then(Value::as_array) {
        for child in children {
            let t = collect_dom_nodes(child, nodes, outline.as_deref_mut(), outline_budget);
            if !t.is_empty() && child_texts.len() < 6 {
                child_texts.push(t);
            }
        }
    }
    let combined_text = child_texts.join(" ");
    let (scrubbed_text, _) = crate::workspace_http::scrub_pii(&combined_text);
    info.text = scrubbed_text.chars().take(140).collect();

    let is_semantic = matches!(
        tag.as_str(),
        "h1" | "h2"
            | "h3"
            | "h4"
            | "button"
            | "a"
            | "input"
            | "textarea"
            | "select"
            | "form"
            | "nav"
            | "main"
            | "dialog"
    ) || matches!(
        info.role.as_str(),
        "alert" | "status" | "dialog" | "button" | "tab" | "tabpanel" | "navigation" | "banner"
    );

    if is_semantic
        && let Some(ref mut out) = outline
        && *outline_budget > 0
        && (!info.text.is_empty()
            || !info.placeholder.is_empty()
            || !info.id.is_empty()
            || !info.href.is_empty())
    {
        let mut item = serde_json::Map::new();
        item.insert("selector".to_owned(), Value::String(info.selector()));
        if !info.role.is_empty() {
            item.insert("role".to_owned(), Value::String(info.role.clone()));
        }
        if !info.text.is_empty() {
            item.insert("text".to_owned(), Value::String(info.text.clone()));
        }
        if !info.href.is_empty() {
            let (clean_href, _) = crate::workspace_http::scrub_pii(&info.href);
            item.insert("href".to_owned(), Value::String(clean_href));
        }
        if !info.input_type.is_empty() {
            item.insert(
                "input_type".to_owned(),
                Value::String(info.input_type.clone()),
            );
        }
        if !info.placeholder.is_empty() {
            let (clean_ph, _) = crate::workspace_http::scrub_pii(&info.placeholder);
            item.insert("placeholder".to_owned(), Value::String(clean_ph));
        }
        let val = Value::Object(item);
        let cost = val.to_string().len() + 2;
        if cost <= *outline_budget {
            *outline_budget = outline_budget.saturating_sub(cost);
            out.push(val);
        } else {
            *outline_budget = 0;
        }
    }

    let ret = info.text.clone();
    if let Some(id) = node_id
        && (!info.tag.is_empty() || !info.text.is_empty())
    {
        nodes.insert(id, info);
    }
    ret
}

async fn load_index_seq(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
    seq: u64,
) -> Result<Vec<IndexRow>, Problem> {
    let projection = if reader.is_restricted() {
        "seq, chunk, asset_refs"
    } else {
        "seq, arrayElement(splitByChar('/', object_key), -1) AS chunk, asset_refs"
    };
    let sql = format!(
        "SELECT {projection} FROM {} \
         WHERE project_id = ? AND session_id = ? AND seq = ? \
         ORDER BY chunk LIMIT 16",
        reader.sources().replay
    );
    reader
        .client()
        .query(&sql)
        .bind(project)
        .bind(session_id)
        .bind(seq)
        .fetch_all::<IndexRow>()
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay index seq query failed");
            Problem::internal()
        })
}

async fn count_index_chunks(
    reader: &turmeric_chaccess::ReadCapability,
    project: &str,
    session_id: &str,
) -> Result<u64, Problem> {
    #[derive(Deserialize, Row)]
    struct CountRow {
        cnt: u64,
    }
    let row = reader
        .client()
        .query(&format!(
            "SELECT count() AS cnt FROM {} WHERE project_id = ? AND session_id = ?",
            reader.sources().replay
        ))
        .bind(project)
        .bind(session_id)
        .fetch_optional::<CountRow>()
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "api: replay index count query failed");
            Problem::internal()
        })?;
    Ok(row.map_or(0, |r| r.cnt))
}

/// Decrypts and inspects a session's encrypted rrweb replay chunks through
/// [`ReadCapability`] (refusing hidden session IDs and revalidating access
/// before returning), producing a compact PII-scrubbed `summary`, `timeline`,
/// or `dom_snapshot` suitable for AI agents.
pub(crate) async fn inspect_session_replay(
    state: &AppState,
    principal: &Principal,
    project_id: uuid::Uuid,
    session_id: &str,
    params: &ReplayInspectParams,
) -> Result<Value, Problem> {
    let mode = params.mode.as_deref().unwrap_or("summary");
    if !matches!(mode, "summary" | "timeline" | "dom_snapshot") {
        return Err(Problem::bad_request(
            "mode must be one of: summary, timeline, dom_snapshot",
        ));
    }
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::ReplayRead)
        .await?;
    let reader = state.read_capability(&project, principal).await?;
    refuse_hidden_session(&reader)?;

    let total_chunks_indexed =
        count_index_chunks(&reader, &project.ch_project_id, session_id).await?;
    if total_chunks_indexed == 0 {
        return Err(missing());
    }
    let gaps = load_gaps(&reader, &project.ch_project_id, session_id).await?;
    let mut dom = dom::Tree::default();
    let max_items = params.max_items.unwrap_or(100).clamp(1, 300);
    let max_bytes = params
        .max_bytes
        .unwrap_or(32 * 1024)
        .clamp(1024, 128 * 1024);

    let selected_rows: Vec<IndexRow> = if let Some(target_seq) = params.chunk_seq {
        load_index_seq(&reader, &project.ch_project_id, session_id, target_seq).await?
    } else {
        let mut rows = load_window(
            &reader,
            &project.ch_project_id,
            session_id,
            None,
            Some(params),
        )
        .await?;
        if params.at_ms.is_some() {
            rows.reverse()
        }
        rows
    };
    if selected_rows.is_empty() {
        return Err(Problem::not_found_detail(
            "requested replay chunk_seq not found",
        ));
    }

    let mut nodes: std::collections::HashMap<i64, DomNodeInfo> = std::collections::HashMap::new();
    let mut urls: Vec<String> = Vec::new();
    let mut viewport: Option<(u64, u64)> = None;
    let mut first_ts: Option<i64> = None;
    let mut last_ts: Option<i64> = None;
    let mut total_rrweb_events: usize = 0;
    let mut full_snapshots: usize = 0;
    let mut clicks: usize = 0;
    let mut inputs: usize = 0;
    let mut scrolls: usize = 0;
    let mut mutations: usize = 0;
    let mut custom_events: usize = 0;
    let mut timeline: Vec<Value> = Vec::new();
    let mut timeline_bytes: usize = 0;
    let mut timeline_truncated = false;
    let mut latest_snapshot_ts: Option<i64> = None;
    let mut latest_outline: Vec<Value> = Vec::new();
    let mut chunks_inspected = Vec::new();

    for row in &selected_rows {
        let events = decrypt(state, &project.ch_project_id, session_id, &chunk_ref(row)).await?;
        chunks_inspected.push(row.seq);
        for ev in events {
            total_rrweb_events += 1;
            let ts = ev.get("timestamp").and_then(Value::as_i64).unwrap_or(0);
            if ts > 0 {
                first_ts = Some(first_ts.map_or(ts, |prev| prev.min(ts)));
                last_ts = Some(last_ts.map_or(ts, |prev| prev.max(ts)));
            }
            if params.at_ms.or(params.until_ms).is_some_and(|end| ts > end) {
                continue;
            }
            let in_window =
                params.since_ms.is_none_or(|s| ts >= s) && params.until_ms.is_none_or(|u| ts <= u);

            let ev_type = ev.get("type").and_then(Value::as_i64).unwrap_or(-1);
            let data = ev.get("data").unwrap_or(&Value::Null);

            let mut push_timeline = |entry: Value| {
                if mode != "timeline"
                    || !in_window
                    || (params.diff_only
                        && !entry["kind"]
                            .as_str()
                            .is_some_and(|v| v.starts_with("dom_")))
                {
                    return;
                }
                if timeline.len() >= max_items {
                    timeline_truncated = true;
                    return;
                }
                let size = entry.to_string().len() + 2;
                if timeline_bytes + size > max_bytes {
                    timeline_truncated = true;
                    return;
                }
                timeline_bytes += size;
                timeline.push(entry);
            };

            match ev_type {
                4 => {
                    // Meta
                    let href = data.get("href").and_then(Value::as_str).unwrap_or("");
                    let w = data.get("width").and_then(Value::as_u64).unwrap_or(0);
                    let h = data.get("height").and_then(Value::as_u64).unwrap_or(0);
                    if w > 0 && h > 0 {
                        viewport = Some((w, h));
                    }
                    if !href.is_empty() {
                        let (clean_href, _) = crate::workspace_http::scrub_pii(href);
                        if urls.last().map(String::as_str) != Some(clean_href.as_str()) {
                            urls.push(clean_href.clone());
                        }
                        push_timeline(serde_json::json!({
                            "ts": ts,
                            "kind": "meta",
                            "href": clean_href,
                            "viewport": { "width": w, "height": h },
                        }));
                    }
                }
                2 => {
                    // FullSnapshot
                    full_snapshots += 1;
                    nodes.clear();
                    dom.reset(&data["node"]);
                    dom.position(0,&serde_json::json!({"x":data["initialOffset"]["left"],"y":data["initialOffset"]["top"]}));
                    if let Some(root) = data.get("node") {
                        let mut outline = Vec::new();
                        let mut budget = max_bytes;
                        collect_dom_nodes(
                            root,
                            &mut nodes,
                            (mode == "dom_snapshot").then_some(&mut outline),
                            &mut budget,
                        );
                        if mode == "dom_snapshot" {
                            latest_snapshot_ts = Some(ts);
                            latest_outline = outline;
                        }
                    }
                    push_timeline(serde_json::json!({
                        "ts": ts,
                        "kind": "full_snapshot",
                        "nodes_indexed": nodes.len(),
                    }));
                }
                3 => {
                    // IncrementalSnapshot
                    let source = data.get("source").and_then(Value::as_i64).unwrap_or(-1);
                    match source {
                        0 => {
                            mutations += 1;
                            dom.apply(ts, data, &mut push_timeline);
                            if let Some(adds) = data.get("adds").and_then(Value::as_array) {
                                let mut sink_budget = 0;
                                for add in adds {
                                    if let Some(n) = add.get("node") {
                                        collect_dom_nodes(n, &mut nodes, None, &mut sink_budget);
                                    }
                                }
                            }
                            if let Some(texts) = data.get("texts").and_then(Value::as_array) {
                                for t in texts.iter().take(4) {
                                    let id = t.get("id").and_then(Value::as_i64).unwrap_or(0);
                                    let val = t.get("value").and_then(Value::as_str).unwrap_or("");
                                    let trimmed = val.trim();
                                    if !trimmed.is_empty() {
                                        let (clean, _) = crate::workspace_http::scrub_pii(trimmed);
                                        let snippet: String = clean.chars().take(120).collect();
                                        if let Some(info) = nodes.get_mut(&id) {
                                            info.text = snippet.clone();
                                        }
                                        push_timeline(serde_json::json!({
                                            "ts": ts,
                                            "kind": "dom_text",
                                            "node_id": id,
                                            "text": snippet,
                                        }));
                                    }
                                }
                            }
                        }
                        2 => {
                            // MouseInteraction
                            let interaction =
                                data.get("type").and_then(Value::as_i64).unwrap_or(-1);
                            let action = match interaction {
                                2 => Some("click"),
                                3 => Some("context_menu"),
                                4 => Some("dblclick"),
                                5 => Some("focus"),
                                6 => Some("blur"),
                                _ => None,
                            };
                            if let Some(action) = action {
                                if matches!(action, "click" | "dblclick" | "context_menu") {
                                    clicks += 1;
                                }
                                let id = data.get("id").and_then(Value::as_i64).unwrap_or(0);
                                let target = nodes.get(&id);
                                push_timeline(serde_json::json!({
                                    "ts": ts,
                                    "kind": action,
                                    "node_id": id,
                                    "selector": target.map(DomNodeInfo::selector),
                                    "text": target.map(|t| t.text.as_str()).filter(|s| !s.is_empty()),
                                    "x": data.get("x").and_then(Value::as_i64),
                                    "y": data.get("y").and_then(Value::as_i64),
                                }));
                            }
                        }
                        3 => {
                            scrolls += 1;
                            let id = data.get("id").and_then(Value::as_i64).unwrap_or(0);
                            dom.position(id, data);
                            push_timeline(serde_json::json!({
                                "ts": ts,
                                "kind": if params.diff_only{"dom_scroll"}else{"scroll"},
                                "node_id": id,
                                "x": data.get("x").and_then(Value::as_i64),
                                "y": data.get("y").and_then(Value::as_i64),
                            }));
                        }
                        4 => {
                            let w = data.get("width").and_then(Value::as_u64).unwrap_or(0);
                            let h = data.get("height").and_then(Value::as_u64).unwrap_or(0);
                            if w > 0 && h > 0 {
                                viewport = Some((w, h));
                            }
                            push_timeline(serde_json::json!({
                                "ts": ts,
                                "kind": "viewport_resize",
                                "width": w,
                                "height": h,
                            }));
                        }
                        5 => {
                            inputs += 1;
                            let id = data.get("id").and_then(Value::as_i64).unwrap_or(0);
                            let target = nodes.get(&id);
                            let state = dom.input(id, data);
                            let text_len = data
                                .get("text")
                                .and_then(Value::as_str)
                                .map(str::len)
                                .unwrap_or(0);
                            push_timeline(serde_json::json!({
                                "ts": ts,
                                "kind": if params.diff_only{"dom_input"}else{"input"},"state":state,
                                "node_id": id,
                                "selector": target.map(DomNodeInfo::selector),
                                "is_checked": data.get("isChecked").and_then(Value::as_bool),
                                "text_length": text_len,
                            }));
                        }
                        _ => {}
                    }
                }
                5 => {
                    custom_events += 1;
                    let tag = data.get("tag").and_then(Value::as_str).unwrap_or("");
                    let (clean_tag, _) = crate::workspace_http::scrub_pii(tag);
                    push_timeline(serde_json::json!({
                        "ts": ts,
                        "kind": "custom",
                        "tag": clean_tag,
                    }));
                }
                _ => {}
            }
        }
    }

    // Revalidate read capability before delivering decrypted replay insights.
    state.revalidate_read(&project, principal, &reader).await?;

    let mut out = serde_json::json!({
        "session_id": session_id,
        "mode": mode,
        "chunks_indexed": total_chunks_indexed,
        "chunks_inspected": chunks_inspected,
        "gaps": gaps.runs.iter().map(|(a, b)| serde_json::json!([a, b])).collect::<Vec<_>>(),
        "gaps_truncated": gaps.truncated,
        "first_ts_ms": first_ts,
        "last_ts_ms": last_ts,
        "viewport": viewport.map(|(w, h)| serde_json::json!({ "width": w, "height": h })),
        "urls": urls,
        "counts": {
            "rrweb_events": total_rrweb_events,
            "full_snapshots": full_snapshots,
            "clicks": clicks,
            "inputs": inputs,
            "scrolls": scrolls,
            "mutations": mutations,
            "custom": custom_events,
        },
    });

    if mode == "timeline" {
        out["timeline"] = Value::Array(timeline);
        out["truncated"] = Value::Bool(timeline_truncated);
    } else if mode == "dom_snapshot" {
        out["snapshot_ts_ms"] = serde_json::json!(latest_snapshot_ts);
        out["dom_elements"] = Value::Array(latest_outline);
        out["html"] = dom.html(params, max_bytes);
        out["scroll"] = dom.positions();
        out["controls"] = dom.semantic();
    }

    out["coverage"] = serde_json::json!({"missing_snapshot":full_snapshots==0,"partial":dom.partial||!gaps.runs.is_empty()||gaps.truncated,"limited":selected_rows.len()>=params.max_chunks.unwrap_or(8).clamp(1,24)});
    out["provenance"] = "observed".into();
    // Budget the full encoded response, including metadata and JSON escaping.
    if out.to_string().len() > max_bytes {
        out["truncated"] = true.into();
        out["controls"] = Value::Null;
        out["scroll"] = Value::Null;
        for field in [
            "urls",
            "dom_elements",
            "gaps",
            "chunks_inspected",
            "timeline",
        ] {
            let mut keep = out[field].as_array().map_or(0, Vec::len);
            while keep > 0 {
                keep /= 2;
                if let Some(items) = out[field].as_array_mut() {
                    items.truncate(keep)
                }
                if out.to_string().len() <= max_bytes {
                    return Ok(out);
                }
            }
        }
        while out.to_string().len() > max_bytes {
            let Some(html) = out["html"].as_str().filter(|v| !v.is_empty()) else {
                break;
            };
            out["html"] = html[..html.floor_char_boundary(html.len() / 2)].into();
        }
    }
    Ok(out)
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

    #[test]
    fn collect_dom_nodes_builds_selectors_and_scrubs_pii() {
        let root = serde_json::json!({
            "type": 2,
            "id": 1,
            "tagName": "main",
            "attributes": { "id": "app" },
            "childNodes": [
                {
                    "type": 2,
                    "id": 2,
                    "tagName": "button",
                    "attributes": { "id": "submit", "class": "btn primary" },
                    "childNodes": [
                        { "type": 3, "id": 3, "textContent": "Email alice@example.com now" }
                    ]
                }
            ]
        });
        let mut nodes = std::collections::HashMap::new();
        let mut outline = Vec::new();
        let mut budget = 4096;
        collect_dom_nodes(&root, &mut nodes, Some(&mut outline), &mut budget);
        let btn = nodes.get(&2).expect("button node indexed");
        assert_eq!(btn.selector(), "button#submit.btn.primary");
        assert!(
            !btn.text.contains("alice@example.com"),
            "PII leaked: {}",
            btn.text
        );
        assert!(
            outline
                .iter()
                .any(|item| item["selector"] == "button#submit.btn.primary")
        );
    }
}
